//! The guest, the orders for it and its restart allowance share the live lock.
//! Guest code can read the interrupt flags without taking that lock. Only these
//! transitions publish them. Teardown, wakeups and replies run outside the lock.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Victim {
    /// Still belongs to this instance even after its guest has been dropped.
    Instance(u64),
    /// No guest yet. A later order may replace this start.
    Start(u64),
}

type SwapCallback = Box<dyn FnOnce(Result<Duration, String>) + Send>;

/// One-shot reply for a queued swap. Always answers once, even if dropped.
pub(crate) struct SwapReply(Option<SwapCallback>);

impl SwapReply {
    pub(crate) fn new(done: impl FnOnce(Result<Duration, String>) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }

    pub(crate) fn ok(mut self, took: Duration) {
        if let Some(done) = self.0.take() {
            done(Ok(took));
        }
    }

    pub(crate) fn refuse(mut self, why: impl Into<String>) {
        if let Some(done) = self.0.take() {
            done(Err(why.into()));
        }
    }
}

impl Drop for SwapReply {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err("module unloaded".into()));
        }
    }
}

/// Linear reservation of `live.in_call = true` for the driver. Must be handed back to
/// `checkin_guest` or `teardown`; if a driver future is dropped mid-await, `Drop` releases it.
#[must_use = "a reserved guest must be torn down or checked in"]
pub(super) struct GuestHold {
    m: Arc<ModShared>,
    active: bool,
}

impl GuestHold {
    pub(super) fn new(m: Arc<ModShared>) -> Self {
        Self { m, active: true }
    }

    pub(super) fn disarm(mut self) {
        self.active = false;
    }
}

impl Drop for GuestHold {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let mut live = self.m.live.lock();
            if !live.killing && !live.tearing_down {
                live.in_call = false;
                self.m.live_cv.notify_all();
            }
            drop(live);
            self.m.live_notify.notify();
        }
    }
}

pub(super) enum KillAction {
    Done(VecDeque<Control>),
    Direct {
        guest: Box<dyn Guest>,
        inst_scope: ScopeId,
        refused: VecDeque<Control>,
    },
    Armed(VecDeque<Control>),
}

pub(super) enum DirectFinish {
    Unload,
    Publish(Option<ModStatus>),
    Done { wake: bool },
}

#[derive(Default)]
pub(crate) struct Lifecycle {
    pub(super) guest: Option<Box<dyn Guest>>,
    pub(super) inst_scope: ScopeId,
    pub(crate) in_call: bool,
    pub(super) killing: bool,
    direct_retry: bool,
    direct_published: Option<ModStatus>,
    pub(super) unloaded: bool,
    pub(crate) tearing_down: bool,
    pub(crate) unload_report: Option<UnloadReport>,
    queue: VecDeque<Control>,
    instance: u64,
    unheeded_counted: u64,
    kill: Option<Victim>,
    /// Charges since the last explicit restart or swap.
    pub(super) spent: u64,
    /// A replacement counts when it enters setup, not when it is scheduled.
    replacement: bool,
}

impl Lifecycle {
    pub(super) fn has_control(&self) -> bool {
        !self.queue.is_empty()
    }

    fn publish(&self, m: &ModShared) {
        let urgent = self
            .queue
            .iter()
            .any(|c| matches!(c, Control::Restart(_) | Control::Reclaim));
        m.ctl.preempt.store(urgent || self.unloaded, Ordering::SeqCst);
        m.ctl.kill.store(self.kill.is_some(), Ordering::SeqCst);
    }

    /// A new order can replace the start left by a kill. It cannot revive a killed guest.
    fn request(&mut self, m: &ModShared, control: Control) -> Option<Control> {
        if self.unloaded {
            return Some(control);
        }
        if matches!(self.kill, Some(Victim::Start(_))) {
            self.kill = None;
        }
        if matches!(self.queue.front(), Some(Control::Retry)) {
            self.queue.pop_front();
        }
        m.ctl.asked.fetch_add(1, Ordering::SeqCst);
        self.queue.push_back(control);
        self.publish(m);
        None
    }

    fn take_control(&mut self, m: &Arc<ModShared>) -> Option<(Control, Option<GuestHold>)> {
        if self.killing || self.kill.is_some() || self.unloaded {
            return None;
        }
        let c = self.queue.pop_front()?;
        // Reserve a guest for the driver before releasing the lock. A concurrent
        // kill can interrupt the handoff but cannot also take the guest.
        let hold = if self.guest.is_some() {
            self.in_call = true;
            Some(GuestHold::new(m.clone()))
        } else {
            None
        };
        match &c {
            Control::Restart(_) => {
                self.spent = 0;
                self.replacement = true;
                m.health.requested_restarts.fetch_add(1, Ordering::Relaxed);
            }
            Control::Reclaim | Control::Swap(..) => self.replacement = false,
            Control::Retry => {}
        }
        self.publish(m);
        Some((c, hold))
    }

    pub(super) fn swapped(&mut self) {
        self.spent = 0;
        self.replacement = false;
    }

    pub(super) fn charge(&mut self) {
        self.spent += 1;
        self.replacement = true;
    }

    fn ask_kill(&mut self, m: &ModShared) -> VecDeque<Control> {
        m.ctl.asked.fetch_add(1, Ordering::SeqCst);
        let old = std::mem::take(&mut self.queue);
        if self.kill.is_none() {
            if self.in_call || self.guest.is_some() {
                self.kill = Some(Victim::Instance(self.instance));
            } else if !matches!(
                m.status(),
                ModStatus::Stopped | ModStatus::Failed(_) | ModStatus::Unloaded
            ) {
                self.kill = Some(Victim::Start(self.instance + 1));
            }
        }
        self.publish(m);
        old
    }

    pub(super) fn kill(&mut self, m: &ModShared) -> KillAction {
        if self.unloaded || self.tearing_down {
            return KillAction::Done(VecDeque::new());
        }
        if self.killing {
            // A concurrent kill merges into the in-flight teardown unless a newer order was
            // queued in the meantime, in which case this kill overtakes and refuses it.
            if !self.queue.iter().any(|c| !matches!(c, Control::Retry)) {
                return KillAction::Done(VecDeque::new());
            }
            m.ctl.asked.fetch_add(1, Ordering::SeqCst);
            let old = std::mem::take(&mut self.queue);
            if self.direct_retry {
                self.kill = Some(Victim::Start(self.instance + 1));
            }
            self.publish(m);
            return KillAction::Done(old);
        }
        let refused = self.ask_kill(m);
        if !self.in_call
            && let Some(guest) = self.guest.take()
        {
            let retry = self.direct_kill(m);
            self.direct_retry = retry;
            self.direct_published = None;
            let inst_scope = std::mem::take(&mut self.inst_scope);
            KillAction::Direct {
                guest,
                inst_scope,
                refused,
            }
        } else {
            KillAction::Armed(refused)
        }
    }

    /// A second kill of the same guest, including during handoff, shares the charge.
    pub(super) fn carry_out_kill(&mut self, m: &ModShared) -> bool {
        if self.unloaded || self.killing || self.tearing_down {
            return false;
        }
        let Some(victim) = self.kill.take() else { return false };
        self.publish(m);
        if victim != Victim::Instance(self.instance) || self.unheeded_counted != self.instance {
            m.health.kills.fetch_add(1, Ordering::Relaxed);
        }
        self.charge();
        true
    }

    fn direct_kill(&mut self, m: &ModShared) -> bool {
        self.carry_out_kill(m);
        m.ctl.unheeded.store(0, Ordering::SeqCst);
        self.killing = true;
        self.in_call = true;
        let retry = self.spent <= u64::from(m.restart.lock().max);
        if retry {
            self.queue.push_back(Control::Retry);
        }
        retry
    }

    pub(super) fn finish_direct_kill(&mut self, m: &ModShared) -> DirectFinish {
        if self.unloaded {
            (self.in_call, self.killing, self.direct_retry, self.direct_published) = (false, false, false, None);
            self.tearing_down = true;
            m.live_cv.notify_all();
            return DirectFinish::Unload;
        }
        let wake = self.kill.is_some() || self.has_control();
        let target = if wake {
            ModStatus::Restarting
        } else {
            ModStatus::Stopped
        };
        if self.direct_published.as_ref() != Some(&target) {
            self.direct_published = Some(target.clone());
            let status = self.apply_transition(m, target);
            DirectFinish::Publish(status)
        } else {
            (self.in_call, self.killing, self.direct_retry, self.direct_published) = (false, false, false, None);
            m.live_cv.notify_all();
            DirectFinish::Done { wake }
        }
    }

    pub(super) fn guest_torn_down(&mut self, m: &ModShared) {
        m.ctl.unheeded.store(0, Ordering::SeqCst);
    }

    /// Choose the status before releasing the lock. Publish and notify slots afterwards.
    pub(super) fn transition(&mut self, m: &ModShared, status: ModStatus) -> Option<ModStatus> {
        if self.killing && status != ModStatus::Unloaded {
            return None;
        }
        self.apply_transition(m, status)
    }

    fn apply_transition(&mut self, m: &ModShared, mut status: ModStatus) -> Option<ModStatus> {
        if self.unloaded && status != ModStatus::Unloaded {
            return None;
        }
        if matches!(status, ModStatus::Stopped | ModStatus::Failed(_)) {
            if self.kill.is_some() || self.has_control() {
                status = ModStatus::Restarting;
            } else {
                self.replacement = false;
                self.publish(m);
            }
        }
        *m.status.lock() = status.clone();
        Some(status)
    }

    fn start_taken(&mut self, m: &Arc<ModShared>) -> Result<Option<GuestHold>, String> {
        if self.unloaded || self.tearing_down {
            return Err("module unloaded".into());
        }
        if self.killing {
            return Ok(None);
        }
        if self.kill.is_some() {
            return Err("killed by host".into());
        }
        self.in_call = true;
        self.instance += 1;
        m.ctl.instance.store(self.instance, Ordering::SeqCst);
        m.ctl.unheeded.store(0, Ordering::SeqCst);
        if std::mem::take(&mut self.replacement) {
            m.health.restarts.fetch_add(1, Ordering::Relaxed);
        }
        self.publish(m);
        Ok(Some(GuestHold::new(m.clone())))
    }

    pub(super) fn unload(&mut self, m: &ModShared, force: bool) -> VecDeque<Control> {
        self.unloaded = true;
        self.replacement = false;
        m.ctl.stop.store(true, Ordering::SeqCst);
        if force {
            self.kill = Some(Victim::Instance(self.instance));
        }
        m.ctl.asked.fetch_add(1, Ordering::SeqCst);
        let old = std::mem::take(&mut self.queue);
        self.publish(m);
        old
    }

    pub(super) fn unloaded(&mut self, m: &ModShared) {
        self.kill = None;
        self.in_call = false;
        self.killing = false;
        self.direct_retry = false;
        self.direct_published = None;
        self.tearing_down = false;
        self.unloaded = true;
        m.ctl.kill.store(false, Ordering::SeqCst);
        m.ctl.preempt.store(false, Ordering::SeqCst);
        m.ctl.stopping.store(false, Ordering::SeqCst);
        m.ctl.unheeded.store(0, Ordering::SeqCst);
    }

    pub(super) fn last_turn(&mut self, m: &ModShared, active: bool) {
        m.ctl.asked.fetch_add(1, Ordering::SeqCst);
        m.ctl.stopping.store(active, Ordering::SeqCst);
    }

    pub(super) fn unheeded(&mut self, m: &ModShared, asked: u64, instance: u64) {
        if self.in_call
            && !self.killing
            && self.kill.is_none()
            && self.instance == instance
            && m.ctl.asked.load(Ordering::SeqCst) == asked
            && m.is_asked()
            && m.ctl.unheeded.swap(instance, Ordering::SeqCst) != instance
        {
            self.unheeded_counted = instance;
            m.health.kills.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(super) fn refuse(controls: impl IntoIterator<Item = Control>, why: &str) {
    for c in controls {
        if let Control::Swap(_, done) = c {
            done.refuse(why);
        }
    }
}

impl ModShared {
    pub(super) fn is_killing(&self) -> bool {
        self.live.lock().killing
    }

    pub(super) fn has_control(&self) -> bool {
        self.live.lock().has_control()
    }

    pub(super) fn start_is_asked(&self) -> bool {
        let life = self.live.lock();
        life.kill.is_some() || life.has_control()
    }

    pub(super) fn take_kill(&self) -> bool {
        self.live.lock().carry_out_kill(self)
    }

    pub(super) fn is_asked(&self) -> bool {
        let c = &self.ctl;
        [&c.kill, &c.preempt, &c.stopping]
            .iter()
            .any(|a| a.load(Ordering::SeqCst))
    }

    pub(crate) fn control(&self, c: Control) {
        let urgent = matches!(c, Control::Restart(_) | Control::Reclaim);
        let refused = self.live.lock().request(self, c);
        if let Some(c) = refused {
            refuse([c], "module unloaded");
            return;
        }
        if urgent {
            self.ctl.resume();
        }
        self.dirty.mark(CONTROL);
        if urgent {
            self.interrupt_now();
            self.insist();
        }
    }

    pub(super) fn pop_control(self: &Arc<Self>) -> Option<(Control, Option<GuestHold>)> {
        let mut life = self.live.lock();
        let taken = life.take_control(self)?;
        let more = life.has_control();
        drop(life);
        if more {
            self.dirty.mark(CONTROL);
        }
        Some(taken)
    }

    pub(super) fn begin_instance(self: &Arc<Self>) -> Result<Option<GuestHold>, String> {
        let mut life = self.live.lock();
        let Some(hold) = life.start_taken(self)? else {
            return Ok(None);
        };
        let more = life.has_control();
        drop(life);
        if more {
            self.dirty.mark(CONTROL);
        }
        self.clear_urgent_stop();
        Ok(Some(hold))
    }

    pub(crate) fn force_unload(&self) {
        let mut life = self.live.lock();
        if life.unloaded && life.unload_report.is_none() {
            life.kill = Some(Victim::Instance(life.instance));
            life.publish(self);
        }
    }
}
