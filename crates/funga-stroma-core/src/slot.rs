//! Slots: host-owned, separate from occupants. A slot holds the key, the channel, the
//! mailbox and the last published state. A handle points at the slot and keeps nothing alive.
use crate::account::AccountRef;
use crate::chan::event::{EventChan, EventOverload, EventSub};
use crate::chan::request::{
    CallError, Envelope, HandingCell, MailCtl, Mailbox, Overload, Refusal, RefusalReason, ReplyRx, reply_pair,
    reply_pair_for,
};
use crate::chan::state::{Backing, Cause, CellHold, CellMutate, CellOps, Meta, Snapshot};
use crate::kind::{EventKind, RequestKind, StateKind};
use crate::notify::Notify;
use parking_lot::Mutex;
use std::any::Any;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

pub type SlotId = u64;
pub type ScopeId = u64;
pub type ActorId = u64;
pub type FamilyId = u64;

/// Small `Copy` handle identifier (16 bytes) referencing a slot inside a specific `System`.
/// Keeps neither the slot nor the runtime alive; stale IDs resolve to `CallError::Gone`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HandleId {
    pub sys: u64,
    pub slot: SlotId,
}

/// Small `Copy` handle identifier (16 bytes) referencing a scoped or global family inside a `System`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FamilyHandleId {
    pub sys: u64,
    pub fam: FamilyId,
}

/// Slot lifecycle status, including `Gone` (removed) and `WaitingForPermission` (the providing
/// module may not start yet).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Empty,
    Starting,
    Ready,
    Stopping,
    Stopped,
    Failed(String),
    Gone(String),
    WaitingForPermission(Vec<String>),
}
impl Status {
    pub fn is_live(&self) -> bool {
        matches!(self, Status::Ready | Status::Starting)
    }
    pub fn name(&self) -> &'static str {
        match self {
            Status::Empty => "empty",
            Status::Starting => "starting",
            Status::Ready => "ready",
            Status::Stopping => "stopping",
            Status::Stopped => "stopped",
            Status::Failed(_) => "failed",
            Status::Gone(_) => "gone",
            Status::WaitingForPermission(_) => "waiting-for-permission",
        }
    }
}
impl crate::kind::Codec for Status {
    const SHAPE_FP: u64 = crate::kind::fp_tag("stroma:Status:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Status::Empty => 0u8.encode(out),
            Status::Starting => 1u8.encode(out),
            Status::Ready => 2u8.encode(out),
            Status::Stopping => 3u8.encode(out),
            Status::Stopped => 4u8.encode(out),
            Status::Failed(s) => {
                5u8.encode(out);
                s.encode(out);
            }
            Status::Gone(s) => {
                6u8.encode(out);
                s.encode(out);
            }
            Status::WaitingForPermission(v) => {
                7u8.encode(out);
                v.encode(out);
            }
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        match self {
            Status::Empty | Status::Starting | Status::Ready | Status::Stopping | Status::Stopped => Some(1),
            Status::Failed(s) | Status::Gone(s) => 1usize.checked_add(s.encoded_len()?),
            Status::WaitingForPermission(v) => 1usize.checked_add(v.encoded_len()?),
        }
    }
    fn decode(r: &mut crate::kind::Reader<'_>) -> Result<Self, crate::kind::DecodeError> {
        match u8::decode(r)? {
            0 => Ok(Status::Empty),
            1 => Ok(Status::Starting),
            2 => Ok(Status::Ready),
            3 => Ok(Status::Stopping),
            4 => Ok(Status::Stopped),
            5 => Ok(Status::Failed(String::decode(r)?)),
            6 => Ok(Status::Gone(String::decode(r)?)),
            7 => Ok(Status::WaitingForPermission(Vec::<String>::decode(r)?)),
            t => Err(crate::kind::DecodeError(format!("unknown Status tag {t}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visibility {
    Exported,
    Private,
}

/// A slot's [`Status`] plus a lock-free copy of which variant it is, so the hot send path can see
/// that a target is still live without taking the status lock. The tag is written
/// only under the lock, by [`SlotCore::set_status`]; a reader that sees a dead tag takes the slow
/// path for the reason.
pub(crate) struct StatusCell {
    m: Mutex<Status>,
    tag: AtomicU8,
    ver: AtomicU64,
}

pub(crate) const TAG_EMPTY: u8 = 0;
pub(crate) const TAG_FAILED: u8 = 5;
pub(crate) const TAG_GONE: u8 = 6;

fn status_tag(s: &Status) -> u8 {
    match s {
        Status::Empty => TAG_EMPTY,
        Status::Starting => 1,
        Status::Ready => 2,
        Status::Stopping => 3,
        Status::Stopped => 4,
        Status::Failed(_) => TAG_FAILED,
        Status::Gone(_) => TAG_GONE,
        Status::WaitingForPermission(_) => 7,
    }
}

impl StatusCell {
    pub(crate) fn new(s: Status) -> Self {
        let tag = AtomicU8::new(status_tag(&s));
        StatusCell {
            m: Mutex::new(s),
            tag,
            ver: AtomicU64::new(1),
        }
    }
    /// Read access. Writes go through [`SlotCore::set_status`] so the tag stays in step.
    pub(crate) fn lock(&self) -> parking_lot::MutexGuard<'_, Status> {
        self.m.lock()
    }
    fn tag(&self) -> u8 {
        self.tag.load(Ordering::Acquire)
    }
}

pub type FailWaitingFn = Arc<dyn Fn(CallError, bool) + Send + Sync>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SlotQueueSnapshot {
    pub accepted: u64,
    pub drops_full: u64,
    pub dropped_oldest: u64,
    pub superseded: u64,
    pub max_depth: u64,
}

pub type SlotQueueStatsFn = Arc<dyn Fn() -> SlotQueueSnapshot + Send + Sync>;

#[derive(Default)]
pub struct SlotCallStats {
    pub calls: AtomicU64,
    pub answered: AtomicU64,
    pub failed: AtomicU64,
    pub timed_out: AtomicU64,
    pub inflight: AtomicU64,
    pub max_call_ns: AtomicU64,
    pub total_call_ns: AtomicU64,
    pub queue_stats: Mutex<Option<SlotQueueStatsFn>>,
}

impl SlotCallStats {
    pub fn attach_mailbox<Q: Send + 'static, R: Send + 'static>(&self, mb: &Arc<Mailbox<Q, R>>) {
        let mut g = self.queue_stats.lock();
        if g.is_none() {
            let m = mb.clone();
            *g = Some(Arc::new(move || {
                let crate::chan::request::MailStats {
                    accepted,
                    refused_full,
                    dropped_oldest,
                    superseded,
                    max_depth,
                } = &m.stats;
                SlotQueueSnapshot {
                    accepted: accepted.load(Ordering::Relaxed),
                    drops_full: refused_full.load(Ordering::Relaxed),
                    dropped_oldest: dropped_oldest.load(Ordering::Relaxed),
                    superseded: superseded.load(Ordering::Relaxed),
                    max_depth: max_depth.load(Ordering::Relaxed),
                }
            }));
        }
    }

    pub fn attach_event<E: Send + Sync + 'static>(&self, ch: &Arc<EventChan<E>>) {
        let mut g = self.queue_stats.lock();
        if g.is_none() {
            let c = ch.clone();
            *g = Some(Arc::new(move || SlotQueueSnapshot {
                accepted: c.emitted.load(Ordering::Relaxed),
                drops_full: c.rejected_full.load(Ordering::Relaxed),
                dropped_oldest: c.dropped_oldest.load(Ordering::Relaxed),
                superseded: 0,
                max_depth: c.max_depth.load(Ordering::Relaxed),
            }));
        }
    }

    pub fn queue_snapshot(&self) -> SlotQueueSnapshot {
        self.queue_stats
            .lock()
            .as_ref()
            .map_or_else(SlotQueueSnapshot::default, |f| f())
    }
}

/// Call-latency and outcome tracker for replying requests (`core/SlotFacts@1`).
pub struct SlotCallGuard {
    core: Arc<SlotCore>,
    started_ns: u64,
    finished: bool,
}

impl SlotCallGuard {
    pub fn begin(core: Arc<SlotCore>, started_ns: u64) -> Self {
        core.call_stats.calls.fetch_add(1, Ordering::Relaxed);
        core.call_stats.inflight.fetch_add(1, Ordering::Relaxed);
        Self {
            core,
            started_ns,
            finished: false,
        }
    }

    pub fn end_now_ns(&self, fallback: u64) -> u64 {
        self.core.sys.upgrade().map_or(fallback, |s| s.rt.now().0)
    }

    pub fn finish_now<R>(self, res: &Result<R, CallError>) {
        let end_ns = self.end_now_ns(self.started_ns);
        self.finish(end_ns, res);
    }

    pub fn finish<R>(mut self, end_ns: u64, res: &Result<R, CallError>) {
        self.finished = true;
        let dur_ns = end_ns.saturating_sub(self.started_ns);
        let st = &self.core.call_stats;
        st.inflight.fetch_sub(1, Ordering::Relaxed);
        st.total_call_ns.fetch_add(dur_ns, Ordering::Relaxed);
        st.max_call_ns.fetch_max(dur_ns, Ordering::Relaxed);
        match res {
            Ok(_) => {
                st.answered.fetch_add(1, Ordering::Relaxed);
            }
            Err(CallError::Deadline) => {
                st.timed_out.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                st.failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for SlotCallGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.core.call_stats.inflight.fetch_sub(1, Ordering::Relaxed);
            self.core.call_stats.failed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub struct SlotCore {
    pub id: SlotId,
    pub kind: Arc<str>,
    pub family_ns: Vec<u8>,
    pub key: Vec<u8>,
    pub shape: &'static str,
    /// Kind wire-shape fingerprint (`0` = unspecified, non-zero = checked at bind).
    pub shape_fp: AtomicU64,
    pub typed_key: Arc<dyn Any + Send + Sync>,
    /// Weak back-reference to the owning `Sys` for lowest-path ownership/write checks
    /// without forming an `Arc` cycle.
    pub(crate) sys: Weak<crate::system::Sys>,
    pub(crate) status: StatusCell,
    pub status_notify: Arc<Notify>,
    /// History of status changes, so a test can check the runtime did every transition.
    pub transitions: Mutex<Vec<Status>>,
    pub owner: Mutex<ScopeId>,
    /// Owning module (None = native / system).
    pub module: Mutex<Option<u32>>,
    pub visibility: Mutex<Visibility>,
    pub chan: Box<dyn Any + Send + Sync>,
    pub erased: Mutex<Option<Arc<dyn Any + Send + Sync>>>,
    pub producer: Mutex<Option<ActorId>>,
    pub account: Mutex<Option<AccountRef>>,
    pub created_at: crate::seam::Instant,
    /// True when this slot was created as a waiting placeholder by an importing module's granted
    /// lookup and may still be adopted by a real exporting module when it loads.
    pub placeholder: std::sync::atomic::AtomicBool,
    /// True when this slot is managed via a `FamilySlot` owned by a declaring plugin scope.
    pub(crate) family_managed: std::sync::atomic::AtomicBool,
    /// Number of equal-value publishes skipped as no-ops.
    pub noop_publishes: AtomicU64,
    /// Number of receiver decode failures observed on this slot.
    pub decode_failures: AtomicU64,
    /// Call count, call latency, and queue drop/depth metrics (`core/SlotFacts@1`).
    pub call_stats: SlotCallStats,
    /// For request slots: fail every waiting message (and close the mailbox if asked).
    pub fail_waiting: Mutex<Option<FailWaitingFn>>,
    /// For request slots: the mailbox, whatever its types. Marks it failed (`Some(reason)`) or revived
    /// (`None`) while `self.status` is held (leaf lock, `Mailbox::failed` only), and ends what was
    /// handed on to a slot nobody serves.
    pub(crate) mail: std::sync::OnceLock<Arc<dyn MailCtl>>,
}

impl SlotCore {
    /// `scope` declares that it reads this state, for as long as it lives (a provider may ask: [`crate::System::readers`]).
    /// Nobody but its owner reads a private one.
    pub fn read_by(&self, scope: ScopeId) {
        if scope != 0
            && self.shape == "state"
            && self.visibility() == Visibility::Exported
            && let Some(sys) = self.sys.upgrade()
        {
            crate::system::System(sys).hold_family(&self.kind, &self.family_ns, scope);
        }
    }
    pub fn status(&self) -> Status {
        self.status.lock().clone()
    }
    pub fn status_ver(&self) -> u64 {
        self.status.ver.load(Ordering::Acquire)
    }
    pub fn shape_fp(&self) -> u64 {
        self.shape_fp.load(Ordering::Acquire)
    }
    /// Verify `fp` matches this slot's wire-shape fingerprint, stamping it if currently unset (`0`).
    /// `fp == 0` is treated as unspecified and always accepted.
    pub fn check_or_set_shape_fp(&self, fp: u64) -> Result<(), (u64, u64)> {
        if fp == 0 {
            return Ok(());
        }
        match self
            .shape_fp
            .compare_exchange(0, fp, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Ok(()),
            Err(existing) if existing == fp => Ok(()),
            Err(existing) => Err((existing, fp)),
        }
    }
    pub fn decode_failures(&self) -> u64 {
        self.decode_failures.load(Ordering::Relaxed)
    }
    /// Record and log a receiver decode failure on this slot (never dropped silently).
    pub fn record_decode_failure(&self, detail: &str) {
        self.decode_failures.fetch_add(1, Ordering::Relaxed);
        if let Some(sys) = self.sys.upgrade() {
            crate::system::System(sys).log_decode_failure_on(self, detail);
        }
    }
    /// Attach a request mailbox's stats and status-lock failed-mark hook, syncing any `Failed`
    /// status already recorded before attachment.
    pub(crate) fn attach_mailbox<Q: Send + 'static, R: Send + 'static>(&self, mb: &Arc<Mailbox<Q, R>>) {
        self.call_stats.attach_mailbox(mb);
        if self.mail.get().is_none() {
            let g = self.status.lock();
            if self.mail.set(mb.clone()).is_ok()
                && let Status::Failed(r) = &*g
            {
                mb.set_failed(Some(r.clone()));
            }
        }
    }
    /// Set by the runtime only (module manager, actor runner, scope teardown).
    pub fn set_status(&self, s: Status) {
        {
            let mut g = self.status.lock();
            if *g == s {
                return;
            }
            if matches!(*g, Status::Gone(_)) {
                return;
            } // gone is final
            let was_failed = matches!(*g, Status::Failed(_));
            *g = s.clone();
            self.status.tag.store(status_tag(&s), Ordering::Release);
            self.status.ver.fetch_add(1, Ordering::Release);
            // A failed request slot marks its mailbox failed under the status lock, so a
            // concurrent Failed-then-revive interleaving cannot leave a live slot refusing.
            // `Gone` closes the mailbox on its own path (`fail_all(..., close=true)`), which clears
            // any stale `failed` mark.
            let mark = match &s {
                Status::Failed(r) => Some(Some(r.clone())),
                Status::Gone(_) => None,
                _ if was_failed => Some(None),
                _ => None,
            };
            if let Some(mark) = mark
                && self.shape == "request"
            {
                self.apply_mailbox_failed(mark);
            }
        }
        self.transitions.lock().push(s);
        self.status_notify.notify();
    }
    fn apply_mailbox_failed(&self, mark: Option<String>) {
        if let Some(mb) = self.mail() {
            mb.set_failed(mark);
        }
    }
    /// After a request was handed on to this slot: if its server has ended meanwhile, the asker is told.
    pub(crate) fn settle_handed_on(self: &Arc<Self>) {
        if (!self.is_alive() || self.is_unserved())
            && let Some(sys) = self.sys.upgrade()
        {
            crate::system::System(sys).settle_unserved(self);
        }
    }
    pub(crate) fn mail(&self) -> Option<Arc<dyn MailCtl>> {
        self.mail.get().cloned().or_else(|| {
            let mb = self
                .chan
                .downcast_ref::<Arc<Mailbox<crate::kind::Bytes, crate::kind::Bytes>>>()?;
            Some(mb.clone())
        })
    }
    /// Nobody serves this slot, and its module is not on its way back. A native actor goes on after a crash; once it has
    /// ended, nothing starts it again. A module between two instances (`System::module_is_between`) will serve
    /// what it served before; one that runs, or was stopped, has only the servers that are there.
    pub fn is_unserved(&self) -> bool {
        if self.producer.lock().is_some() {
            return false;
        }
        if self.placeholder.load(Ordering::Acquire) {
            return true;
        }
        let module = *self.module.lock();
        !module.is_some_and(|m| {
            self.sys
                .upgrade()
                .is_some_and(|s| s.modules_between.lock().contains(&m))
        })
    }
    /// Neither gone nor failed. Lock-free.
    pub(crate) fn is_alive(&self) -> bool {
        !matches!(self.status.tag(), TAG_FAILED | TAG_GONE)
    }
    pub fn is_gone(&self) -> bool {
        self.status.tag() == TAG_GONE
    }
    /// True when a call to this slot may go ahead without the slow checks: it is neither gone nor
    /// failed, and not empty (an empty slot may be another module's private one). Lock-free.
    pub fn callable_fast(&self) -> bool {
        !matches!(self.status.tag(), TAG_EMPTY | TAG_FAILED | TAG_GONE)
    }
    pub fn gone_reason(&self) -> Option<String> {
        match &*self.status.lock() {
            Status::Gone(r) => Some(r.clone()),
            _ => None,
        }
    }
    pub fn sys_key(&self) -> u64 {
        self.sys.upgrade().map(|s| s.sys_key()).unwrap_or(0)
    }
    /// Lowest-path single-writer / ownership check enforced directly on `SlotCore`.
    /// Every state write route (typed `StateSlot`, `StateOut`, `StateBridge`, `DynState`,
    /// `TableBridge`, `CheckedErasedState`) funnels through this check.
    pub fn check_write(&self, caller: ActorId) -> Result<(), CallError> {
        if let Some(reason) = self.gone_reason() {
            return Err(CallError::Gone(reason));
        }
        if let Some(arc) = self.sys.upgrade() {
            return crate::system::System(arc).check_state_writer(self, caller);
        }
        if self.is_family_managed() {
            return Err(CallError::Refused(Refusal::new(
                self.label(),
                "publish",
                RefusalReason::NotOwner,
                "family-managed state entries must be written through their owning `FamilySlot`",
            )));
        }
        let prod = *self.producer.lock();
        if caller != 0 {
            if prod == Some(caller) {
                return Ok(());
            }
            return Err(CallError::Refused(Refusal::new(
                self.label(),
                "publish",
                RefusalReason::NotOwner,
                "caller actor does not own this state slot",
            )));
        }
        Err(CallError::Refused(Refusal::new(
            self.label(),
            "publish",
            RefusalReason::NotOwner,
            "cannot publish to detached state slot without a registered producer",
        )))
    }
    /// Lowest-path producer check for a claimed [`StateOut`] handle (verifies the slot has not
    /// been removed, is not family-managed, and is still owned by `by`).
    pub fn check_producer_id(&self, by: ActorId) -> Result<(), CallError> {
        if let Some(reason) = self.gone_reason() {
            return Err(CallError::Gone(reason));
        }
        if self.is_family_managed() {
            return Err(CallError::Refused(Refusal::new(
                self.label(),
                "publish",
                RefusalReason::NotOwner,
                "family-managed state entries must be written through their owning `FamilySlot`",
            )));
        }
        if *self.producer.lock() == Some(by) {
            return Ok(());
        }
        Err(CallError::Refused(Refusal::new(
            self.label(),
            "publish",
            RefusalReason::NotOwner,
            format!(
                "state slot `{}` is no longer owned by producer actor {by}",
                self.label()
            ),
        )))
    }
    /// If the slot is in a terminal dead state (`Gone` or `Failed`), return the matching `CallError`
    /// immediately so calls never hang waiting for a dead producer.
    pub fn dead_call_error(&self) -> Option<CallError> {
        match &*self.status.lock() {
            Status::Gone(r) => Some(CallError::Gone(r.clone())),
            Status::Failed(r) => Some(CallError::Failed(r.clone())),
            _ => None,
        }
    }
    pub fn is_family_managed(&self) -> bool {
        self.family_managed.load(Ordering::Acquire)
    }
    /// Whether a live producer is ready (when false, readers see the last value marked stale).
    pub fn producer_live(&self) -> bool {
        matches!(*self.status.lock(), Status::Ready)
    }
    pub fn module(&self) -> Option<u32> {
        *self.module.lock()
    }
    pub fn visibility(&self) -> Visibility {
        *self.visibility.lock()
    }
    pub fn label(&self) -> String {
        format!("{}[{}]", self.kind, hex(&self.key))
    }
    pub fn noop_publishes(&self) -> u64 {
        self.noop_publishes.load(Ordering::Relaxed)
    }
}

/// A staged send's commit, given the runtime seam at commit (the stager holds no runtime handle,
/// and the commit reads the clock lazily only on rare drop/dead-letter paths).
pub type TimedCommit = Box<dyn FnOnce(&crate::seam::Rt) -> Result<(), CallError> + Send>;

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// Typed handles

pub type CellOf<T> = <<T as StateKind>::Backing as Backing>::Cell<T>;

/// Handle to a state slot. Clonable; keeps nothing alive (the slot belongs to its owner).
/// `cell` is `pub(crate)` so callers cannot bypass `SlotCore::check_write`.
pub struct StateRef<T: StateKind> {
    pub core: Arc<SlotCore>,
    pub(crate) cell: Arc<CellOf<T>>,
}
impl<T: StateKind> Clone for StateRef<T> {
    fn clone(&self) -> Self {
        StateRef {
            core: self.core.clone(),
            cell: self.cell.clone(),
        }
    }
}

/// A state read: the value plus whether a live producer stands behind it.
pub struct StateRead<L> {
    pub value: L,
    pub meta: Meta,
    pub live: bool,
}

impl<T: StateKind> StateRef<T> {
    /// Construct a typed `StateRef` if `core` holds a `CellOf<T>` channel.
    pub fn from_core(core: Arc<SlotCore>) -> Option<Self> {
        let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
        Some(StateRef { core, cell })
    }
    pub fn status(&self) -> Status {
        self.core.status()
    }
    /// Scoped look (works on every backing). `Err(Gone)` if the slot was removed.
    pub fn read<R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CallError> {
        if let Some(r) = self.core.gone_reason() {
            return Err(CallError::Gone(r));
        }
        Ok(self.cell.look().map(|(l, _)| f(&l)))
    }
    pub fn look(&self) -> Option<StateRead<<CellOf<T> as CellOps<T>>::Look<'_>>> {
        let live = self.core.producer_live();
        self.cell.look().map(|(value, meta)| StateRead { value, meta, live })
    }
    pub fn meta(&self) -> Option<Meta> {
        self.cell.meta()
    }
    /// The committed value itself, to keep: later commits put another in its place and leave this one as it is. `None` while empty,
    /// and always for a backing that keeps its value to itself.
    pub fn held(&self) -> Option<Arc<T>> {
        self.cell.held()
    }
    pub fn order_seq(&self) -> u64 {
        self.cell.order_seq()
    }
    pub fn add_order_seq_watcher(&self) {
        self.cell.add_order_seq_watcher();
    }
    pub fn remove_order_seq_watcher(&self) {
        self.cell.remove_order_seq_watcher();
    }
    pub fn notifier(&self) -> Arc<Notify> {
        self.cell.notifier().clone()
    }
    pub fn listener(&self) -> crate::notify::Listener {
        self.cell.notifier().listener_from(0)
    }
    pub fn id(&self) -> SlotId {
        self.core.id
    }
    /// Lowest-path ownership-checked conditional publish (equal publish is a no-op).
    pub fn publish_if_changed_checked(
        &self,
        v: T,
        cause: Option<Cause>,
        is_eq: impl FnOnce(&T, &T) -> bool,
    ) -> Result<bool, CallError> {
        self.core.check_write(crate::seam::current_actor())?;
        Ok(self.cell.put_if_changed_with(v, cause, is_eq))
    }
    /// Declaration-time one-shot initialization if empty (verifies no live producer owns the slot).
    pub fn init_once_seed(&self, init: impl FnOnce() -> T) -> Result<bool, CallError> {
        if let Some(sys) = self.core.sys.upgrade() {
            crate::system::System(sys).check_state_init(&self.core)?;
        }
        if let Some(snap) = self.core.chan.downcast_ref::<Arc<crate::chan::state::SnapCell<T>>>() {
            return Ok(snap.init_once(init));
        }
        if self.cell.meta().is_some() {
            return Ok(false);
        }
        self.cell.put(init(), None);
        Ok(true)
    }
    /// Lowest-path ownership-checked transaction staging for `WriteTxn`.
    pub fn stage_into_txn(
        &self,
        sys: &crate::system::System,
        txn: &mut crate::system::WriteTxn,
        val: Arc<T>,
        cause: Option<Cause>,
    ) -> Result<(), CallError>
    where
        T: crate::kind::Codec,
    {
        self.core.check_write(crate::seam::current_actor())?;
        sys.stage_state_typed::<T>(txn, self.core.clone(), self.cell.clone(), val, cause);
        Ok(())
    }
}
impl<T: StateKind> StateRef<T>
where
    CellOf<T>: CellHold<T>,
{
    pub fn snapshot(&self) -> Option<Snapshot<T>> {
        self.cell.snapshot()
    }
}

/// Producing end of a state slot (only one producer per slot; enforced at registration and
/// re-verified at the lowest write path on every write).
pub struct StateOut<T: StateKind> {
    pub r: StateRef<T>,
    pub(crate) by: ActorId,
}
impl<T: StateKind> Clone for StateOut<T> {
    fn clone(&self) -> Self {
        StateOut {
            r: self.r.clone(),
            by: self.by,
        }
    }
}
impl<T: StateKind> StateOut<T> {
    pub fn try_publish(&self, v: T) -> Result<(), CallError> {
        self.try_publish_caused(v, None)
    }
    pub fn try_publish_caused(&self, v: T, c: Option<Cause>) -> Result<(), CallError> {
        self.r.core.check_producer_id(self.by)?;
        if let Some(a) = &*self.r.core.account.lock() {
            let _ = a;
        }
        self.r.cell.put(v, c);
        Ok(())
    }
    pub fn publish(&self, v: T) {
        let _ = self.try_publish_caused(v, None);
    }
    pub fn publish_caused(&self, v: T, c: Option<Cause>) {
        let _ = self.try_publish_caused(v, c);
    }
    pub fn reader(&self) -> StateRef<T> {
        self.r.clone()
    }
}
impl<T: StateKind> StateOut<T>
where
    CellOf<T>: CellMutate<T>,
{
    pub fn try_modify_if(&self, f: impl FnOnce(&mut T) -> bool, c: Option<Cause>) -> Result<bool, CallError> {
        self.r.core.check_producer_id(self.by)?;
        Ok(self.r.cell.modify_if(f, c))
    }
    pub fn modify(&self, f: impl FnOnce(&mut T)) -> bool {
        self.try_modify_if(
            |v| {
                f(v);
                true
            },
            None,
        )
        .unwrap_or(false)
    }
    pub fn modify_if(&self, f: impl FnOnce(&mut T) -> bool) -> bool {
        self.try_modify_if(f, None).unwrap_or(false)
    }
    pub fn modify_caused(&self, f: impl FnOnce(&mut T) -> bool, c: Option<Cause>) -> bool {
        self.try_modify_if(f, c).unwrap_or(false)
    }
}

/// Handle to an event slot.
pub struct EventRef<T: EventKind> {
    pub core: Arc<SlotCore>,
    pub chan: Arc<EventChan<T>>,
}
impl<T: EventKind> Clone for EventRef<T> {
    fn clone(&self) -> Self {
        EventRef {
            core: self.core.clone(),
            chan: self.chan.clone(),
        }
    }
}
impl<T: EventKind> EventRef<T> {
    pub fn subscribe(&self, cap: usize, s: EventOverload) -> Result<EventSub<T>, CallError> {
        if let Some(r) = self.core.gone_reason() {
            return Err(CallError::Gone(r));
        }
        Ok(self.chan.subscribe(cap, s))
    }
    pub fn status(&self) -> Status {
        self.core.status()
    }
}
/// Producing end of an event slot.
pub struct EventOut<T: EventKind> {
    pub r: EventRef<T>,
}
impl<T: EventKind> Clone for EventOut<T> {
    fn clone(&self) -> Self {
        EventOut { r: self.r.clone() }
    }
}
impl<T: EventKind> EventOut<T> {
    pub fn emit(&self, v: T) -> crate::chan::event::EmitReport {
        self.r.chan.emit(v, None)
    }
    pub fn emit_caused(&self, v: T, c: Option<Cause>) -> crate::chan::event::EmitReport {
        self.r.chan.emit(v, c)
    }
}

/// Handle to a request slot (the mailbox). Anyone holding it can send; serving it is
/// registration (one server).
pub struct ReqRef<T: RequestKind> {
    pub core: Arc<SlotCore>,
    pub mb: Arc<Mailbox<T, T::Reply>>,
    pub rt: crate::seam::Rt,
    pub from: u32,
}
impl<T: RequestKind> Clone for ReqRef<T> {
    fn clone(&self) -> Self {
        ReqRef {
            core: self.core.clone(),
            mb: self.mb.clone(),
            rt: self.rt.clone(),
            from: self.from,
        }
    }
}

impl<T: RequestKind> ReqRef<T> {
    pub fn status(&self) -> Status {
        self.core.status()
    }
    /// Same handle, sending as another sender id (used for per-sender accounting).
    pub fn as_sender(&self, from: u32) -> Self {
        let mut r = self.clone();
        r.from = from;
        r
    }
    fn env(
        &self,
        msg: T,
        reply: Option<crate::chan::request::ReplyTx<T::Reply>>,
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Envelope<T, T::Reply> {
        Envelope {
            msg,
            reply,
            from: self.from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor: crate::seam::current_actor(),
            key,
            at: self.rt.now(),
            cause,
            bytes,
            seq: 0,
            passed: None,
        }
    }
    /// Send a request; the reply future resolves with the answer or the reason it was not handled.
    /// Messages to an empty slot wait in its mailbox.
    pub fn call(&self, msg: T) -> Result<ReplyRx<T::Reply>, CallError> {
        self.call_keyed(msg, None)
    }
    pub fn call_keyed(&self, msg: T, key: Option<u64>) -> Result<ReplyRx<T::Reply>, CallError> {
        self.call_for(msg, key, false)
    }
    /// Send a request whose asker will say when it is too late for it ([`crate::chan::request::until`]).
    pub fn call_limited(&self, msg: T) -> Result<ReplyRx<T::Reply>, CallError> {
        self.call_for(msg, None, true)
    }
    fn call_for(&self, msg: T, key: Option<u64>, limited: bool) -> Result<ReplyRx<T::Reply>, CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        let (tx, rx) = reply_pair_for(Some(self.mb.ledger.clone()), limited);
        match self
            .mb
            .try_send(self.env(msg, Some(tx), key, None, crate::account::cost::ENVELOPE))
        {
            Ok(()) => Ok(rx),
            Err((_, e)) => Err(e),
        }
    }
    /// Call and await, with an optional deadline (fails at its deadline if nothing answers).
    pub async fn ask(&self, msg: T, deadline: Option<std::time::Duration>) -> Result<T::Reply, CallError> {
        let t0 = self.rt.now().0;
        let rx = match self.call_for(msg, None, deadline.is_some()) {
            Ok(rx) => rx,
            Err(e) => {
                let g = SlotCallGuard::begin(self.core.clone(), t0);
                let res: Result<T::Reply, CallError> = Err(e);
                g.finish(t0, &res);
                return res;
            }
        };
        let guard = SlotCallGuard::begin(self.core.clone(), t0);
        let res = match deadline {
            None => rx.await,
            Some(d) => crate::chan::request::until(rx, self.rt.sleep(d))
                .await
                .unwrap_or(Err(CallError::Deadline)),
        };
        guard.finish(self.rt.now().0, &res);
        res
    }
    /// Waiting send ("wait" strategy from the sender's side).
    pub async fn call_wait(&self, msg: T) -> Result<T::Reply, CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        let (tx, rx) = reply_pair(Some(self.mb.ledger.clone()));
        self.mb
            .send_wait(self.env(msg, Some(tx), None, None, crate::account::cost::ENVELOPE))
            .await?;
        rx.await
    }
    /// One-way message that waits for a place in the mailbox. Fails with `Gone` if the target is
    /// gone or goes while the sender waits.
    pub async fn tell_wait(&self, msg: T) -> Result<(), CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        self.mb
            .send_wait(self.env(msg, None, None, None, crate::account::cost::ENVELOPE))
            .await
    }
    /// One-way message. A refusal is reported synchronously; a later drop is reported through the
    /// mailbox's per-sender counter and dead-letter log.
    pub fn tell(&self, msg: T) -> Result<(), CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        self.mb
            .try_send(self.env(msg, None, None, None, crate::account::cost::ENVELOPE))
            .map_err(|(_, e)| e)
    }
    pub fn tell_keyed(&self, msg: T, key: u64) -> Result<(), CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        self.mb
            .try_send(self.env(msg, None, Some(key), None, crate::account::cost::ENVELOPE))
            .map_err(|(_, e)| e)
    }
    /// Reserve a mailbox slot at send time for a staged one-way `tell` inside a `WriteTxn`.
    /// Returns a commit closure holding the [`crate::chan::request::MailPermit`]; dropping the
    /// closure on abort/panic/cancellation releases the slot immediately.
    pub fn reserve_tell(
        &self,
        sender_id: u64,
        msg: T,
    ) -> Result<Box<dyn FnOnce() -> Result<(), CallError> + Send>, CallError> {
        if let Some(e) = self.core.dead_call_error() {
            return Err(e);
        }
        let permit = self.mb.reserve_slot(sender_id)?;
        let from = self.from;
        let sender_mod_name = crate::seam::current_sender_mod_name();
        let sender_actor = crate::seam::current_actor();
        let rt = self.rt.clone();
        Ok(Box::new(move || {
            Mailbox::commit_reserved(
                permit,
                Envelope {
                    msg,
                    reply: None,
                    from,
                    sender_mod_name,
                    sender_actor,
                    key: None,
                    at: rt.now(),
                    cause: None,
                    bytes: crate::account::cost::ENVELOPE,
                    seq: 0,
                    passed: None,
                },
            )
        }))
    }
    /// Same reservation as [`ReqRef::reserve_tell`] for a mailbox reached through an actor's
    /// resolved targets ([`crate::turn::Turn`]), cloning only the mailbox the permit must hold.
    /// The commit closure reads the clock lazily only on rare drop/closed paths.
    pub fn reserve_tell_on(
        mb: &Arc<Mailbox<T, T::Reply>>,
        sender_id: u64,
        from: u32,
        msg: T,
    ) -> Result<TimedCommit, CallError> {
        let permit = mb.reserve_slot(sender_id)?;
        let sender_mod_name = crate::seam::current_sender_mod_name();
        let sender_actor = crate::seam::current_actor();
        Ok(Box::new(move |rt| {
            Mailbox::commit_reserved_lazy(
                permit,
                Envelope {
                    msg,
                    reply: None,
                    from,
                    sender_mod_name,
                    sender_actor,
                    key: None,
                    at: crate::seam::Instant(0),
                    cause: None,
                    bytes: crate::account::cost::ENVELOPE,
                    seq: 0,
                    passed: None,
                },
                rt,
            )
        }))
    }
    /// Take a place in `mb` for a request that is handed on. The commit puts it there together with what the
    /// runtime has left in `with`; if that is nothing, the place is free again and nothing was sent.
    pub fn reserve_hand_on(
        core: &Arc<SlotCore>,
        mb: &Arc<Mailbox<T, T::Reply>>,
        sender_id: u64,
        msg: T,
        with: Arc<HandingCell<T::Reply>>,
    ) -> Result<TimedCommit, CallError> {
        let send = crate::erased::hand_on_to(mb, sender_id, msg, crate::account::cost::ENVELOPE)?;
        let core = core.clone();
        Ok(Box::new(move |rt| {
            let Some(h) = with.lock().take() else { return Ok(()) };
            send(h, rt)?;
            core.settle_handed_on();
            Ok(())
        }))
    }
    /// How many of this sender's one-way messages were dropped after acceptance.
    pub fn my_dropped(&self) -> u64 {
        *self.mb.oneway_dropped.lock().get(&self.from).unwrap_or(&0)
    }
    pub fn depth(&self) -> usize {
        self.mb.depth()
    }
    pub fn set_overload(&self, s: Overload, cap: usize) {
        self.mb.set_strategy(s);
        self.mb.set_cap(cap);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod failed_mailbox_tests {
    use super::*;
    use crate::kind::Bytes;
    use crate::rt_test::test_rt;
    use crate::system::System;
    use std::collections::HashSet;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    fn byte_env(now: crate::seam::Instant) -> Envelope<Bytes, Bytes> {
        Envelope {
            msg: Bytes::from_slice(b"hi"),
            reply: None,
            from: 0,
            sender_mod_name: None,
            sender_actor: 0,
            key: None,
            at: now,
            cause: None,
            bytes: 2,
            seq: 0,
            passed: None,
        }
    }

    /// `SlotCore::set_status` must apply the mailbox failed-mark while holding `self.status`, so
    /// (a) an observer under `self.status` never sees status and `mb.failed` disagree, and
    /// (b) concurrent Failed / revive writers cannot leave a live slot refusing.
    #[test]
    fn status_and_mailbox_failed_mark_are_atomic_under_status_lock() {
        let (rt, _ex) = test_rt(601);
        let sys = System::new(rt.clone());
        let (core, _) = sys
            .dyn_slot_ns_fp(
                "test/StatusRaceReq@1",
                &[],
                "request",
                &[],
                0,
                sys.root,
                Visibility::Exported,
                false,
                false,
            )
            .expect("create dyn request slot");
        // Build the erased cache up front so we isolate status/mark lock atomicity.
        assert!(sys.erased(&core).is_some());
        let mb = core
            .chan
            .downcast_ref::<Arc<Mailbox<Bytes, Bytes>>>()
            .expect("byte mailbox")
            .clone();

        // (a) Direct lock-ordering check: while holding `core.status.lock()`, `Status::Failed`
        //     and `mb.failed.is_some_fast()` must always agree, and the observer must see both
        //     states (not pass by starvation).
        let start = Arc::new(Barrier::new(2));
        let done = Arc::new(AtomicBool::new(false));
        let mismatches = Arc::new(AtomicU64::new(0));
        let saw_failed = Arc::new(AtomicU64::new(0));
        let saw_live = Arc::new(AtomicU64::new(0));
        let core_w = core.clone();
        let start_w = start.clone();
        let done_w = done.clone();
        let sf_w = saw_failed.clone();
        let sl_w = saw_live.clone();
        let writer = std::thread::spawn(move || {
            start_w.wait();
            for i in 0..200_000u64 {
                core_w.set_status(Status::Failed(format!("fail-{i}")));
                core_w.set_status(Status::Ready);
                if i >= 4_000 && sf_w.load(Ordering::Relaxed) > 0 && sl_w.load(Ordering::Relaxed) > 0 {
                    break;
                }
            }
            done_w.store(true, Ordering::Release);
        });
        let core_r = core.clone();
        let mb_r = mb.clone();
        let start_r = start.clone();
        let done_r = done.clone();
        let mm_r = mismatches.clone();
        let sf_r = saw_failed.clone();
        let sl_r = saw_live.clone();
        let observer = std::thread::spawn(move || {
            start_r.wait();
            while !done_r.load(Ordering::Acquire) {
                let g = core_r.status.lock();
                let is_failed = matches!(*g, Status::Failed(_));
                let mb_marked = mb_r.failed.is_some_fast();
                if is_failed {
                    sf_r.fetch_add(1, Ordering::Relaxed);
                } else {
                    sl_r.fetch_add(1, Ordering::Relaxed);
                }
                if is_failed != mb_marked {
                    mm_r.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        writer.join().expect("writer");
        observer.join().expect("observer");
        assert!(
            saw_failed.load(Ordering::Relaxed) > 0 && saw_live.load(Ordering::Relaxed) > 0,
            "observer must see both Failed and non-Failed states (saw_failed={}, saw_live={})",
            saw_failed.load(Ordering::Relaxed),
            saw_live.load(Ordering::Relaxed),
        );
        assert_eq!(
            mismatches.load(Ordering::Relaxed),
            0,
            "observed status and mailbox failed-mark out of step under status lock"
        );

        // (b) Concurrent Failed vs. revive writers: once both finish a round, a Ready slot must
        //     accept pushes and a Failed slot must refuse with CallError::Failed.
        let b_start = Arc::new(Barrier::new(3));
        let b_end = Arc::new(Barrier::new(3));
        let rounds = 2_000usize;
        let c1 = core.clone();
        let bs1 = b_start.clone();
        let be1 = b_end.clone();
        let t_fail = std::thread::spawn(move || {
            for i in 0..rounds {
                bs1.wait();
                c1.set_status(Status::Failed(format!("race-{i}")));
                be1.wait();
            }
        });
        let c2 = core.clone();
        let bs2 = b_start.clone();
        let be2 = b_end.clone();
        let t_revive = std::thread::spawn(move || {
            for _ in 0..rounds {
                bs2.wait();
                c2.set_status(Status::Ready);
                be2.wait();
            }
        });
        for round in 0..rounds {
            core.set_status(Status::Starting);
            b_start.wait();
            b_end.wait();
            let st = core.status();
            let res = mb.try_send(byte_env(rt.now()));
            match st {
                Status::Ready => {
                    assert!(
                        res.is_ok(),
                        "round {round}: live Ready slot refused send: {:?}",
                        res.err().map(|(_, e)| e)
                    );
                    let _ = mb.try_recv();
                }
                Status::Failed(_) => {
                    assert!(
                        matches!(res, Err((_, CallError::Failed(_)))),
                        "round {round}: Failed slot accepted or gave wrong error"
                    );
                }
                other => panic!("unexpected status after race: {other:?}"),
            }
        }
        t_fail.join().expect("t_fail");
        t_revive.join().expect("t_revive");
    }

    /// `remove_slot_failed` must mark and close the mailbox even for a byte slot whose `erased`
    /// bridge was never cached, and `fail_all(Failed, close=true)` must close the mailbox
    /// (while `close=false` keeps revivable mailboxes open).
    #[test]
    fn remove_slot_failed_marks_and_closes_uncached_byte_mailbox() {
        let (rt, _ex) = test_rt(602);
        let sys = System::new(rt.clone());
        let sc = sys.new_scope(sys.root, "rollback-scope", None);
        let (core, created) = sys
            .dyn_slot_ns_fp(
                "test/RollbackByteReq@1",
                &[],
                "request",
                &[],
                0,
                sc,
                Visibility::Exported,
                false,
                false,
            )
            .expect("create dyn request slot");
        assert!(created);
        assert!(
            core.erased.lock().is_none(),
            "precondition: byte slot has no cached erased bridge"
        );
        let mb = core
            .chan
            .downcast_ref::<Arc<Mailbox<Bytes, Bytes>>>()
            .expect("byte mailbox")
            .clone();

        let reason = "native plugin init failed";
        sys.release_scope_resources_failed(sc, reason, &HashSet::new());

        // A caller holding a mailbox reference that passed dead_call_error() before the flip
        // must be refused at once with CallError::Failed and leave nothing queued.
        let late = mb.try_send(byte_env(rt.now()));
        match late {
            Err((_, CallError::Failed(ref msg))) if msg.contains(reason) => {}
            other => panic!(
                "late push to removed-failed byte slot was not refused with Failed({reason:?}): {:?}",
                other.err().map(|(_, e)| e)
            ),
        }
        assert_eq!(mb.depth(), 0);
        assert!(
            mb.closed.is_some_fast(),
            "remove_slot_failed must mark the mailbox closed"
        );

        // Direct Mailbox::fail_all check: close=true with Failed closes the mailbox;
        // close=false with Failed drains without permanently closing (revivable slots).
        let mb_close = Mailbox::<Bytes, Bytes>::new(4, Overload::TellSender, sys.ledger.clone());
        mb_close.fail_all(CallError::Failed("closed-by-fail".into()), true, rt.now());
        assert!(
            mb_close.closed.is_some_fast(),
            "fail_all(Failed, close=true) must set closed"
        );
        assert!(matches!(
            mb_close.try_send(byte_env(rt.now())),
            Err((_, CallError::Failed(ref m))) if m == "closed-by-fail"
        ));

        let mb_revivable = Mailbox::<Bytes, Bytes>::new(4, Overload::TellSender, sys.ledger.clone());
        mb_revivable.fail_all(CallError::Failed("temp-fail".into()), false, rt.now());
        assert!(
            !mb_revivable.closed.is_some_fast(),
            "fail_all(Failed, close=false) must not permanently close a revivable mailbox"
        );
        assert!(mb_revivable.try_send(byte_env(rt.now())).is_ok());

        // An existing permanent close reason (`Gone`) must not be overwritten by a later
        // `fail_all(Failed, close=true)`.
        let mb_gone = Mailbox::<Bytes, Bytes>::new(4, Overload::TellSender, sys.ledger.clone());
        mb_gone.fail_all(CallError::Gone("first-gone".into()), true, rt.now());
        mb_gone.fail_all(CallError::Failed("later-fail".into()), true, rt.now());
        assert!(matches!(
            mb_gone.try_send(byte_env(rt.now())),
            Err((_, CallError::Gone(ref m))) if m == "first-gone"
        ));
    }
}
