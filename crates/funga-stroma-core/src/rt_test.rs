//! Reproducible stepped test runtime provider: seeded task order, virtual clock,
//! explicit quiescence (`SettleOutcome::Settled` vs `BudgetExceeded`), and plain versioned
//! JSONL trace recording/parsing with no process-global mutable state.
//!
//! Single-threaded. Every step picks one ready task at random from a seeded generator.
//! `run_until_settled(budget)` wakes any timers already due (`deadline <= now`) and drives
//! ready tasks until quiescence or budget exhaustion without jumping virtual time past future
//! timers. Use `advance_by(dt, budget)` or `advance_to_next_timer(budget)` to move virtual time.
use crate::seam::{
    AwaitPoint, AwaitPointKind, BoxFut, CrashAction, Instant, Rt, Seam, SleepFut, SpawnRefused, TimerClass,
};
use parking_lot::Mutex;
use std::collections::{BinaryHeap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

const AWAIT_POINT_HISTORY_CAP: usize = 65_536;
/// Initial stepped wall-clock epoch (2023-11-14T22:13:20Z in ns), distinct from monotonic `1s`.
pub const DEFAULT_TEST_WALL_EPOCH_NS: i64 = 1_700_000_000_000_000_000;
const INITIAL_TEST_MONO_NS: u64 = 1_000_000_000;

/// Explicit quiescence outcome returned by stepped test runtime execution.
/// Reports whether any future timers (separated into one-shot vs periodic), unanswered
/// request replies, or refused timer waits remain visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettleOutcome {
    /// No task is ready and no timer is due at the current virtual clock.
    Settled {
        steps: u64,
        pending_timers: usize,
        pending_oneshot_timers: usize,
        pending_periodic_timers: usize,
        pending_replies: usize,
        refused_timer_waits: u64,
    },
    /// The step budget ran out while ready tasks or due timers still remained.
    BudgetExceeded {
        steps: u64,
        pending_timers: usize,
        pending_oneshot_timers: usize,
        pending_periodic_timers: usize,
        pending_replies: usize,
        refused_timer_waits: u64,
    },
}

impl SettleOutcome {
    pub fn is_settled(self) -> bool {
        matches!(self, SettleOutcome::Settled { .. })
    }
    pub fn steps(self) -> u64 {
        match self {
            SettleOutcome::Settled { steps, .. } | SettleOutcome::BudgetExceeded { steps, .. } => steps,
        }
    }
    pub fn pending_timers(self) -> usize {
        match self {
            SettleOutcome::Settled { pending_timers, .. } | SettleOutcome::BudgetExceeded { pending_timers, .. } => {
                pending_timers
            }
        }
    }
    pub fn pending_oneshot_timers(self) -> usize {
        match self {
            SettleOutcome::Settled {
                pending_oneshot_timers, ..
            }
            | SettleOutcome::BudgetExceeded {
                pending_oneshot_timers, ..
            } => pending_oneshot_timers,
        }
    }
    pub fn pending_periodic_timers(self) -> usize {
        match self {
            SettleOutcome::Settled {
                pending_periodic_timers,
                ..
            }
            | SettleOutcome::BudgetExceeded {
                pending_periodic_timers,
                ..
            } => pending_periodic_timers,
        }
    }
    pub fn pending_replies(self) -> usize {
        match self {
            SettleOutcome::Settled { pending_replies, .. } | SettleOutcome::BudgetExceeded { pending_replies, .. } => {
                pending_replies
            }
        }
    }
    /// Number of refused timer waits (awaiting `sleep`/`sleep_periodic` while holding
    /// uncommitted writes/sends/group state) observed on this runtime.
    pub fn refused_timer_waits(self) -> u64 {
        match self {
            SettleOutcome::Settled {
                refused_timer_waits, ..
            }
            | SettleOutcome::BudgetExceeded {
                refused_timer_waits, ..
            } => refused_timer_waits,
        }
    }
    pub fn has_pending_timers(self) -> bool {
        self.pending_timers() > 0
    }
    pub fn has_pending_oneshot_timers(self) -> bool {
        self.pending_oneshot_timers() > 0
    }
    pub fn has_pending_periodic_timers(self) -> bool {
        self.pending_periodic_timers() > 0
    }
    pub fn has_pending_replies(self) -> bool {
        self.pending_replies() > 0
    }
    pub fn has_refused_timer_waits(self) -> bool {
        self.refused_timer_waits() > 0
    }
    /// True when settled with no pending one-shot timers, no pending replies, and no
    /// refused timer waits (allowing background periodic loops such as `Setup::every` to remain scheduled).
    pub fn is_quiescent_except_periodic(self) -> bool {
        self.is_settled()
            && self.pending_oneshot_timers() == 0
            && self.pending_replies() == 0
            && self.refused_timer_waits() == 0
    }
}

/// Structured event recorded in a deterministic test trace (`{"v":1,...}` JSONL).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraceEvent {
    Step {
        step: u64,
        now_ns: u64,
        task_id: usize,
        task: String,
    },
    ClockAdvance {
        now_ns: u64,
        reason: String,
    },
    Custom {
        step: u64,
        now_ns: u64,
        kind: String,
        detail: String,
    },
}

struct PendingTimer {
    waker: Waker,
    class: TimerClass,
    deadline: u64,
}

type AwaitHookFn = Arc<dyn Fn(&AwaitPoint) -> CrashAction + Send + Sync>;

struct Shared {
    /// The ids of the tasks that may run, each once and in order.
    ready: Mutex<Vec<usize>>,
    incoming: Mutex<Vec<(String, BoxFut)>>,
    timers: Mutex<BinaryHeap<std::cmp::Reverse<(u64, u64)>>>, // (deadline, timer id)
    fired: Mutex<HashMap<u64, PendingTimer>>,
    now: AtomicU64,
    /// Offset added to monotonic `now` to yield wall-clock ns since Unix epoch.
    /// Shifting `wall_offset_ns` forward or backward jumps wall time without touching `now` or timers.
    wall_offset_ns: AtomicI64,
    timer_seq: AtomicU64,
    await_seq: AtomicU64,
    await_points: Mutex<Vec<AwaitPoint>>,
    await_hook: Mutex<Option<AwaitHookFn>>,
    injected_crashes: AtomicU64,
    /// Set under `incoming`'s lock: from then on no task is taken.
    closed: AtomicBool,
    /// All tasks are dropped, with what they captured.
    ended: AtomicBool,
    /// Somebody asked for the end while a step was running ([`TestExec::ask_end`]).
    end_asked: AtomicBool,
    /// The thread that runs a step now, or ends the runtime.
    stepping: Mutex<Option<std::thread::ThreadId>>,
}

pub struct TestRt {
    sh: Arc<Shared>,
}

impl Shared {
    fn set_ready(&self, id: usize) {
        let mut ready = self.ready.lock();
        if let Err(place) = ready.binary_search(&id) {
            ready.insert(place, id);
        }
    }
}

struct TaskWaker {
    id: usize,
    sh: Arc<Shared>,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.sh.set_ready(self.id);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.sh.set_ready(self.id);
    }
}

/// The executor half, owned by the test. Drives native & WASM tasks deterministically.
pub struct TestExec {
    rt: Rt,
    sh: Arc<Shared>,
    tasks: Vec<Option<(String, BoxFut)>>,
    /// Each task's own, made with its first step and the same from then on. Whoever keeps a waker compares it with the next
    /// one (`Waker::will_wake`) and wakes the old one if it is another: `async-io` does. With a new one for each poll a task
    /// that waits for a quiet pipe would wake itself for ever.
    wakers: Vec<Waker>,
    seed: u64,
    rng: u64,
    pub steps: u64,
    pub trace: Vec<usize>,
    pub events: Vec<TraceEvent>,
    pub record_trace: bool,
    ledger: Option<Arc<crate::chan::request::Ledger>>,
    sys_key: u64,
}

impl Drop for TestExec {
    fn drop(&mut self) {
        self.drop_tasks();
    }
}

fn drop_caught<T>(x: T) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(x)));
}

impl TestExec {
    /// Drop every task, run or not, with what it captured, and take no more.
    fn drop_tasks(&mut self) {
        // Break the cycle `System -> Rt -> TestRt -> Shared -> incoming/tasks/fired/await_hook`
        // (where unrun futures or hooks capture `System` / `local_with` state). Drain outside the
        // mutexes so dropping futures (e.g. `Sleep::drop` locking `fired`) cannot deadlock.
        let incoming = {
            let mut incoming = self.sh.incoming.lock();
            self.sh.closed.store(true, Ordering::Release);
            std::mem::take(&mut *incoming)
        };
        for t in std::mem::take(&mut self.tasks).into_iter().flatten().chain(incoming) {
            drop_caught(t);
        }
        let ready = std::mem::take(&mut *self.sh.ready.lock());
        let fired = std::mem::take(&mut *self.sh.fired.lock());
        let await_hook = self.sh.await_hook.lock().take();
        drop_caught((ready, fired, await_hook));
        self.sh.ended.store(true, Ordering::Release);
    }

    /// The runtime ends: its scopes first, so that a guard among the captures that asks something is told that nobody is there,
    /// then its tasks.
    pub fn end(&mut self) {
        if self.sh.closed.load(Ordering::Acquire) {
            return;
        }
        // What is dropped here may ask for the end too.
        *self.sh.stepping.lock() = Some(std::thread::current().id());
        if let Ok(sys) = crate::system::resolve_sys(self.sys_key) {
            sys.end();
        }
        self.drop_tasks();
        *self.sh.stepping.lock() = None;
    }

    /// End the executor in `exec`, now, or at the end of the step that runs: it may be that step that asks.
    pub fn ask_end(asker: &AskEnd, exec: &Mutex<TestExec>) {
        asker.0.end_asked.store(true, Ordering::Release);
        let me = std::thread::current().id();
        loop {
            if let Some(mut ex) = exec.try_lock() {
                return ex.end();
            }
            // In use by a step that asks itself: it ends when that is over. By another thread: that may have looked already.
            if asker.has_ended() || *asker.0.stepping.lock() == Some(me) {
                return;
            }
            std::thread::yield_now();
        }
    }

    pub fn end_asker(&self) -> AskEnd {
        AskEnd(self.sh.clone())
    }
}

/// For [`TestExec::ask_end`]: reaches the executor while it is in use.
#[derive(Clone)]
pub struct AskEnd(Arc<Shared>);

impl AskEnd {
    pub fn has_ended(&self) -> bool {
        self.0.ended.load(Ordering::Acquire)
    }
}

pub fn test_rt(seed: u64) -> (Rt, TestExec) {
    let sh = Arc::new(Shared {
        ready: Mutex::new(Vec::new()),
        incoming: Mutex::new(Vec::new()),
        timers: Mutex::new(BinaryHeap::new()),
        fired: Mutex::new(HashMap::new()),
        now: AtomicU64::new(INITIAL_TEST_MONO_NS),
        wall_offset_ns: AtomicI64::new(DEFAULT_TEST_WALL_EPOCH_NS - INITIAL_TEST_MONO_NS as i64),
        timer_seq: AtomicU64::new(0),
        await_seq: AtomicU64::new(0),
        await_points: Mutex::new(Vec::new()),
        await_hook: Mutex::new(None),
        injected_crashes: AtomicU64::new(0),
        closed: AtomicBool::new(false),
        ended: AtomicBool::new(false),
        end_asked: AtomicBool::new(false),
        stepping: Mutex::new(None),
    });
    let rt = Rt::new(TestRt { sh: sh.clone() });
    let exec = TestExec {
        rt: rt.clone(),
        sh,
        tasks: Vec::new(),
        wakers: Vec::new(),
        seed,
        rng: seed.wrapping_mul(0x9E3779B97F4A7C15) | 1,
        steps: 0,
        trace: Vec::new(),
        events: Vec::new(),
        record_trace: false,
        ledger: None,
        sys_key: 0,
    };
    (rt, exec)
}

impl Seam for TestRt {
    fn spawn(&self, name: &str, fut: BoxFut) {
        let _ = self.try_spawn(name, fut);
    }
    fn try_spawn(&self, name: &str, fut: BoxFut) -> Result<(), SpawnRefused> {
        let mut incoming = self.sh.incoming.lock();
        if self.sh.closed.load(Ordering::Acquire) {
            drop(incoming);
            return Err(SpawnRefused {
                reason: "the runtime has ended; nothing more can run on it".into(),
            });
        }
        incoming.push((name.to_string(), fut));
        Ok(())
    }
    fn sleep_until(&self, deadline: Instant) -> SleepFut {
        self.sleep_until_classed(deadline, TimerClass::OneShot)
    }
    fn sleep_until_classed(&self, deadline: Instant, class: TimerClass) -> SleepFut {
        let id = self.sh.timer_seq.fetch_add(1, Ordering::Relaxed);
        Box::pin(Sleep {
            sh: self.sh.clone(),
            deadline: deadline.0,
            id,
            class,
            registered: false,
        })
    }
    fn now(&self) -> Instant {
        Instant(self.sh.now.load(Ordering::Relaxed))
    }
    fn wall_now_ns(&self) -> i64 {
        let mono = i64::try_from(self.sh.now.load(Ordering::Relaxed)).unwrap_or(i64::MAX);
        self.sh.wall_offset_ns.load(Ordering::Relaxed).saturating_add(mono)
    }
    fn name(&self) -> &'static str {
        "test"
    }
    fn is_single_threaded(&self) -> bool {
        true
    }
    fn is_virtual_clock(&self) -> bool {
        true
    }
    fn on_await_point(
        &self,
        target: &str,
        actor_id: u64,
        await_index: u64,
        kind: AwaitPointKind,
        detail: &str,
    ) -> CrashAction {
        let seq = self.sh.await_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let pt = AwaitPoint {
            seq,
            target: target.to_string(),
            actor_id,
            await_index,
            kind,
            detail: detail.to_string(),
        };
        {
            let mut pts = self.sh.await_points.lock();
            if pts.len() < AWAIT_POINT_HISTORY_CAP {
                pts.push(pt.clone());
            }
        }
        let hook = self.sh.await_hook.lock().clone();
        match hook {
            Some(f) => {
                let action = f(&pt);
                if matches!(action, CrashAction::Crash(_)) {
                    self.sh.injected_crashes.fetch_add(1, Ordering::Relaxed);
                }
                action
            }
            None => CrashAction::Continue,
        }
    }
}

struct Sleep {
    sh: Arc<Shared>,
    deadline: u64,
    id: u64,
    class: TimerClass,
    registered: bool,
}

impl Future for Sleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // After the end only a drop guard polls: nothing would ever wake it.
        if self.sh.now.load(Ordering::Relaxed) >= self.deadline || self.sh.closed.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        self.sh.fired.lock().insert(
            self.id,
            PendingTimer {
                waker: cx.waker().clone(),
                class: self.class,
                deadline: self.deadline,
            },
        );
        if !self.registered {
            self.registered = true;
            let (d, id) = (self.deadline, self.id);
            self.sh.timers.lock().push(std::cmp::Reverse((d, id)));
        }
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        self.sh.fired.lock().remove(&self.id);
    }
}

impl TestExec {
    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn bind_system(&mut self, sys: &crate::system::System) {
        self.ledger = Some(sys.ledger.clone());
        self.sys_key = sys.sys_key();
    }

    /// Install a deterministic await-point crash-injection hook.
    pub fn set_await_hook(&self, hook: impl Fn(&AwaitPoint) -> CrashAction + Send + Sync + 'static) {
        *self.sh.await_hook.lock() = Some(Arc::new(hook));
    }

    /// Clear any installed await-point crash-injection hook.
    pub fn clear_await_hook(&self) {
        *self.sh.await_hook.lock() = None;
    }

    /// Return all await points observed so far on this stepped runtime.
    pub fn await_points(&self) -> Vec<AwaitPoint> {
        self.sh.await_points.lock().clone()
    }

    /// Clear the recorded await-point log and reset the await-point sequence counter.
    pub fn clear_await_points(&self) {
        self.sh.await_points.lock().clear();
        self.sh.await_seq.store(0, Ordering::Relaxed);
    }

    /// Total crashes injected via [`Self::set_await_hook`].
    pub fn injected_crashes(&self) -> u64 {
        self.sh.injected_crashes.load(Ordering::Relaxed)
    }

    fn pending_timer_counts(&self) -> (usize, usize, usize) {
        self.prune_cancelled_timers();
        let fired = self.sh.fired.lock();
        let mut oneshot = 0usize;
        let mut periodic = 0usize;
        for pt in fired.values() {
            match pt.class {
                TimerClass::OneShot => oneshot += 1,
                TimerClass::Periodic => periodic += 1,
            }
        }
        (oneshot + periodic, oneshot, periodic)
    }

    pub fn pending_timers(&self) -> usize {
        self.pending_timer_counts().0
    }

    pub fn pending_oneshot_timers(&self) -> usize {
        self.pending_timer_counts().1
    }

    pub fn pending_periodic_timers(&self) -> usize {
        self.pending_timer_counts().2
    }

    pub fn next_oneshot_timer_deadline(&self) -> Option<Instant> {
        self.prune_cancelled_timers();
        self.sh
            .fired
            .lock()
            .values()
            .filter(|pt| pt.class == TimerClass::OneShot)
            .map(|pt| pt.deadline)
            .min()
            .map(Instant)
    }

    pub fn next_periodic_timer_deadline(&self) -> Option<Instant> {
        self.prune_cancelled_timers();
        self.sh
            .fired
            .lock()
            .values()
            .filter(|pt| pt.class == TimerClass::Periodic)
            .map(|pt| pt.deadline)
            .min()
            .map(Instant)
    }

    pub fn pending_replies(&self) -> usize {
        self.ledger
            .as_ref()
            .map(|l| l.outstanding().max(0) as usize)
            .unwrap_or(0)
    }

    pub fn refused_timer_waits(&self) -> u64 {
        if self.sys_key == 0 {
            return 0;
        }
        crate::system::resolve_sys(self.sys_key)
            .map(|s| s.uncommitted_timer_wait_errors())
            .unwrap_or(0)
    }

    fn settled_outcome(&self, steps: u64) -> SettleOutcome {
        let (pending_timers, pending_oneshot_timers, pending_periodic_timers) = self.pending_timer_counts();
        SettleOutcome::Settled {
            steps,
            pending_timers,
            pending_oneshot_timers,
            pending_periodic_timers,
            pending_replies: self.pending_replies(),
            refused_timer_waits: self.refused_timer_waits(),
        }
    }

    fn budget_outcome(&self, steps: u64) -> SettleOutcome {
        let (pending_timers, pending_oneshot_timers, pending_periodic_timers) = self.pending_timer_counts();
        SettleOutcome::BudgetExceeded {
            steps,
            pending_timers,
            pending_oneshot_timers,
            pending_periodic_timers,
            pending_replies: self.pending_replies(),
            refused_timer_waits: self.refused_timer_waits(),
        }
    }

    fn next_rand(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }

    fn admit(&mut self) {
        let new: Vec<_> = std::mem::take(&mut *self.sh.incoming.lock());
        for t in new {
            let id = self.tasks.len();
            self.tasks.push(Some(t));
            self.sh.set_ready(id);
        }
    }

    fn prune_cancelled_timers(&self) {
        let mut timers = self.sh.timers.lock();
        let fired = self.sh.fired.lock();
        while let Some(&std::cmp::Reverse((_, id))) = timers.peek() {
            if fired.contains_key(&id) {
                break;
            }
            timers.pop();
        }
    }

    /// Next live (non-cancelled) timer deadline, if any.
    pub fn next_timer_deadline(&self) -> Option<Instant> {
        self.prune_cancelled_timers();
        self.sh.timers.lock().peek().map(|r| Instant(r.0.0))
    }

    /// Wake all live timers whose deadline is already `<= now`. Returns count woken.
    pub fn wake_due_timers(&mut self) -> usize {
        let now = self.sh.now.load(Ordering::Relaxed);
        let mut woken = 0usize;
        loop {
            let next_waker = {
                let mut timers = self.sh.timers.lock();
                let mut fired = self.sh.fired.lock();
                let mut found = None;
                while let Some(&std::cmp::Reverse((d, id))) = timers.peek() {
                    if d > now {
                        break;
                    }
                    timers.pop();
                    if let Some(pt) = fired.remove(&id) {
                        found = Some(pt.waker);
                        break;
                    }
                }
                found
            };
            match next_waker {
                Some(w) => {
                    w.wake();
                    woken += 1;
                }
                None => break,
            }
        }
        woken
    }

    /// True if any ready task, unadmitted incoming task, or already-due timer exists.
    pub fn has_pending_work(&mut self) -> bool {
        self.admit();
        self.wake_due_timers();
        !self.sh.ready.lock().is_empty()
    }

    /// Monotonically move the virtual clock forward to `t` (no-op if `t <= now`).
    pub fn set_now(&mut self, t: Instant) {
        let prev = self.sh.now.load(Ordering::Relaxed);
        if t.0 > prev {
            self.sh.now.store(t.0, Ordering::Relaxed);
            if self.record_trace {
                self.events.push(TraceEvent::ClockAdvance {
                    now_ns: t.0,
                    reason: "set_now".into(),
                });
            }
        }
    }

    /// Record a custom structured event into the deterministic JSONL trace.
    pub fn record_event(&mut self, kind: impl Into<String>, detail: impl Into<String>) {
        if self.record_trace {
            self.events.push(TraceEvent::Custom {
                step: self.steps,
                now_ns: self.sh.now.load(Ordering::Relaxed),
                kind: kind.into(),
                detail: detail.into(),
            });
        }
    }

    /// Run one ready task (chosen at random from the seeded RNG). Returns false if none was ready.
    pub fn step(&mut self) -> bool {
        self.admit();
        self.wake_due_timers();
        let rnd = self.next_rand();
        let id = {
            let sh = self.sh.clone();
            let mut r = sh.ready.lock();
            if r.is_empty() {
                return false;
            }
            let n = r.len() as u64;
            let pick = (rnd % n) as usize;
            r.remove(pick)
        };
        self.steps += 1;
        let now_ns = self.sh.now.load(Ordering::Relaxed);
        let task_name = self
            .tasks
            .get(id)
            .and_then(|t| t.as_ref().map(|(n, _)| n.clone()))
            .unwrap_or_default();
        if self.record_trace {
            self.trace.push(id);
            self.events.push(TraceEvent::Step {
                step: self.steps,
                now_ns,
                task_id: id,
                task: task_name,
            });
        }
        while self.wakers.len() <= id {
            let own = TaskWaker {
                id: self.wakers.len(),
                sh: self.sh.clone(),
            };
            self.wakers.push(Waker::from(Arc::new(own)));
        }
        let (Some(Some((_, fut))), Some(w)) = (self.tasks.get_mut(id), self.wakers.get(id)) else {
            return true;
        };
        let mut cx = Context::from_waker(w);
        let _rt_guard = crate::seam::enter_rt(self.rt.clone());
        let _sys_guard = (self.sys_key != 0).then(|| crate::seam::enter_sys(self.sys_key));
        *self.sh.stepping.lock() = Some(std::thread::current().id());
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fut.as_mut().poll(&mut cx).is_ready()));
        match done {
            Ok(true) | Err(_) => {
                if let Some(t) = self.tasks.get_mut(id).and_then(Option::take) {
                    drop_caught(t);
                }
            }
            Ok(false) => {}
        }
        *self.sh.stepping.lock() = None;
        if self.sh.end_asked.load(Ordering::Acquire) {
            self.end();
        }
        true
    }

    /// Step all ready tasks and due timers (`deadline <= now`) without advancing the virtual clock
    /// past future timers. Returns `Settled` or `BudgetExceeded` along with pending timer and reply counts.
    pub fn run_until_settled(&mut self, budget: u64) -> SettleOutcome {
        let start = self.steps;
        loop {
            if self.steps - start >= budget {
                return if self.has_pending_work() {
                    self.budget_outcome(self.steps - start)
                } else {
                    self.settled_outcome(self.steps - start)
                };
            }
            if self.step() {
                continue;
            }
            if self.has_pending_work() {
                continue;
            }
            return self.settled_outcome(self.steps - start);
        }
    }

    /// Run ready tasks without advancing the virtual clock (stops once settled or `max_steps`).
    pub fn run_ready(&mut self, max_steps: u64) -> u64 {
        self.run_until_settled(max_steps).steps()
    }

    /// Advance the virtual clock to the next live timer and wake all timers due at that instant.
    /// Returns false if no live timers remain.
    pub fn advance(&mut self) -> bool {
        self.prune_cancelled_timers();
        let next_deadline = self.sh.timers.lock().peek().map(|r| r.0.0);
        let Some(d) = next_deadline else {
            return false;
        };
        let now = self.sh.now.load(Ordering::Relaxed);
        if d > now {
            self.sh.now.store(d, Ordering::Relaxed);
            if self.record_trace {
                self.events.push(TraceEvent::ClockAdvance {
                    now_ns: d,
                    reason: "timer".into(),
                });
            }
        }
        self.wake_due_timers() > 0
    }

    /// Advance the virtual clock by `dt`, firing every intermediate timer in exact chronological
    /// order and settling ready tasks up to `budget` total steps.
    ///
    /// Even if a spinning task/module never settles within a slice, virtual time still advances
    /// across intermediate timers and reaches `now + dt` so deadlines and supervision fire cleanly.
    pub fn advance_by(&mut self, dt: Duration, budget: u64) -> SettleOutcome {
        let target = self.now().add(dt);
        let start = self.steps;
        // Reserve fair slices when `now < target` so a spinning task cannot starve clock progression.
        let slice_cap = (budget / 4).max(1);
        loop {
            let rem = budget.saturating_sub(self.steps - start);
            let now_before = self.now();
            let pre_budget = if now_before.0 < target.0 {
                rem.min(slice_cap)
            } else {
                rem
            };
            let _ = self.run_until_settled(pre_budget);
            match self.next_timer_deadline() {
                Some(d) if d.0 <= target.0 => {
                    self.advance();
                    if self.steps - start >= budget {
                        // Still guarantee virtual clock reaches `target` and wakes any due timers.
                        self.set_now(target);
                        self.wake_due_timers();
                        return if self.has_pending_work() {
                            self.budget_outcome(self.steps - start)
                        } else {
                            self.settled_outcome(self.steps - start)
                        };
                    }
                }
                _ => {
                    self.set_now(target);
                    self.wake_due_timers();
                    let rem2 = budget.saturating_sub(self.steps - start);
                    return match self.run_until_settled(rem2) {
                        SettleOutcome::Settled { .. } => self.settled_outcome(self.steps - start),
                        SettleOutcome::BudgetExceeded { .. } => self.budget_outcome(self.steps - start),
                    };
                }
            }
        }
    }

    /// Jump the virtual clock to the next pending timer (if any) and run until settled.
    /// Returns `(had_timer, outcome)`.
    pub fn advance_to_next_timer(&mut self, budget: u64) -> (bool, SettleOutcome) {
        let advanced = self.advance();
        let outcome = self.run_until_settled(budget);
        (advanced, outcome)
    }

    /// Run until no task is ready and no live timer is pending, or until `max_steps`.
    pub fn run_until_idle(&mut self, max_steps: u64) -> u64 {
        let start = self.steps;
        loop {
            if self.steps - start >= max_steps {
                break;
            }
            if self.step() {
                continue;
            }
            if self.has_pending_work() {
                continue;
            }
            if !self.advance() {
                break;
            }
        }
        self.steps - start
    }

    /// Run until the virtual clock reaches `deadline` (ns since start) or work runs out.
    pub fn run_until(&mut self, deadline: Instant, max_steps: u64) {
        let now = self.now();
        let dt = deadline.since(now);
        let _ = self.advance_by(dt, max_steps);
    }

    pub fn live_tasks(&self) -> Vec<String> {
        self.tasks.iter().flatten().map(|(n, _)| n.clone()).collect()
    }

    pub fn now(&self) -> Instant {
        Instant(self.sh.now.load(Ordering::Relaxed))
    }

    /// Current stepped wall-clock time as nanoseconds since the Unix epoch.
    pub fn wall_now_ns(&self) -> i64 {
        let mono = i64::try_from(self.sh.now.load(Ordering::Relaxed)).unwrap_or(i64::MAX);
        self.sh.wall_offset_ns.load(Ordering::Relaxed).saturating_add(mono)
    }

    /// Set the stepped wall-clock reading to `wall_ns` (nanoseconds since Unix epoch) without
    /// moving monotonic time or affecting any pending timers/timeouts.
    pub fn set_wall_now_ns(&mut self, wall_ns: i64) {
        let mono = i64::try_from(self.sh.now.load(Ordering::Relaxed)).unwrap_or(i64::MAX);
        self.sh
            .wall_offset_ns
            .store(wall_ns.saturating_sub(mono), Ordering::Relaxed);
        if self.record_trace {
            self.record_event("wall_clock", format!("set_wall_now_ns={wall_ns}"));
        }
    }

    /// Jump the stepped wall-clock reading forward (`delta_ns > 0`) or backward (`delta_ns < 0`)
    /// without moving monotonic time backwards or affecting any pending timers/timeouts.
    pub fn jump_wall_by_ns(&mut self, delta_ns: i64) {
        let _ = self
            .sh
            .wall_offset_ns
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_add(delta_ns))
            });
        if self.record_trace {
            self.record_event("wall_clock", format!("jump_wall_by_ns={delta_ns}"));
        }
    }

    /// Drive a future to completion on this executor (the future itself is polled from here).
    pub fn block_on<F: Future + Send + 'static>(&mut self, rt: &Rt, f: F) -> Option<F::Output>
    where
        F::Output: Send + 'static,
    {
        let slot = Arc::new(Mutex::new(None));
        let s2 = slot.clone();
        rt.spawn("block_on", async move {
            let v = f.await;
            *s2.lock() = Some(v);
        });
        for _ in 0..10_000_000u64 {
            if slot.lock().is_some() {
                break;
            }
            if self.step() {
                continue;
            }
            if self.has_pending_work() {
                continue;
            }
            if !self.advance() {
                break;
            }
        }
        slot.lock().take()
    }

    /// Serialize recorded trace events as plain, versioned JSONL (`{"v":1,...}`).
    pub fn trace_jsonl(&self) -> String {
        let mut out = String::new();
        for ev in &self.events {
            match ev {
                TraceEvent::Step {
                    step,
                    now_ns,
                    task_id,
                    task,
                } => {
                    out.push_str(&format!(
                        "{{\"v\":1,\"op\":\"step\",\"step\":{step},\"now_ns\":{now_ns},\"task_id\":{task_id},\"task\":\"{}\"}}\n",
                        json_escape(task)
                    ));
                }
                TraceEvent::ClockAdvance { now_ns, reason } => {
                    out.push_str(&format!(
                        "{{\"v\":1,\"op\":\"clock\",\"now_ns\":{now_ns},\"reason\":\"{}\"}}\n",
                        json_escape(reason)
                    ));
                }
                TraceEvent::Custom {
                    step,
                    now_ns,
                    kind,
                    detail,
                } => {
                    out.push_str(&format!(
                        "{{\"v\":1,\"op\":\"custom\",\"step\":{step},\"now_ns\":{now_ns},\"kind\":\"{}\",\"detail\":\"{}\"}}\n",
                        json_escape(kind),
                        json_escape(detail)
                    ));
                }
            }
        }
        out
    }

    /// Parse a versioned JSONL trace back into structured [`TraceEvent`] records.
    pub fn parse_trace_jsonl(input: &str) -> Result<Vec<TraceEvent>, String> {
        let mut out = Vec::new();
        for (line_no, raw) in input.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() {
                continue;
            }
            let ver = extract_u64(line, "\"v\":")
                .ok_or_else(|| format!("line {}: missing schema version `v`", line_no + 1))?;
            if ver != 1 {
                return Err(format!("line {}: unsupported trace schema version {ver}", line_no + 1));
            }
            let op = extract_str(line, "\"op\":").ok_or_else(|| format!("line {}: missing `op`", line_no + 1))?;
            match op.as_str() {
                "step" => {
                    let step = extract_u64(line, "\"step\":")
                        .ok_or_else(|| format!("line {}: missing `step`", line_no + 1))?;
                    let now_ns = extract_u64(line, "\"now_ns\":")
                        .ok_or_else(|| format!("line {}: missing `now_ns`", line_no + 1))?;
                    let task_id = extract_u64(line, "\"task_id\":")
                        .ok_or_else(|| format!("line {}: missing `task_id`", line_no + 1))?
                        as usize;
                    let task = extract_str(line, "\"task\":")
                        .ok_or_else(|| format!("line {}: missing `task`", line_no + 1))?;
                    out.push(TraceEvent::Step {
                        step,
                        now_ns,
                        task_id,
                        task,
                    });
                }
                "clock" => {
                    let now_ns = extract_u64(line, "\"now_ns\":")
                        .ok_or_else(|| format!("line {}: missing `now_ns`", line_no + 1))?;
                    let reason = extract_str(line, "\"reason\":")
                        .ok_or_else(|| format!("line {}: missing `reason`", line_no + 1))?;
                    out.push(TraceEvent::ClockAdvance { now_ns, reason });
                }
                "custom" => {
                    let step = extract_u64(line, "\"step\":")
                        .ok_or_else(|| format!("line {}: missing `step`", line_no + 1))?;
                    let now_ns = extract_u64(line, "\"now_ns\":")
                        .ok_or_else(|| format!("line {}: missing `now_ns`", line_no + 1))?;
                    let kind = extract_str(line, "\"kind\":")
                        .ok_or_else(|| format!("line {}: missing `kind`", line_no + 1))?;
                    let detail = extract_str(line, "\"detail\":")
                        .ok_or_else(|| format!("line {}: missing `detail`", line_no + 1))?;
                    out.push(TraceEvent::Custom {
                        step,
                        now_ns,
                        kind,
                        detail,
                    });
                }
                other => return Err(format!("line {}: unknown op `{other}`", line_no + 1)),
            }
        }
        Ok(out)
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn extract_u64(line: &str, key: &str) -> Option<u64> {
    let pos = line.find(key)? + key.len();
    let rest = line.get(pos..)?.trim_start();
    let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    rest.get(..end)?.parse::<u64>().ok()
}

fn extract_str(line: &str, key: &str) -> Option<String> {
    let pos = line.find(key)? + key.len();
    let rest = line.get(pos..)?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => return Some(out),
            '\\' => match chars.next()? {
                '\\' => out.push('\\'),
                '"' => out.push('"'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'u' => {
                    let mut hex = String::with_capacity(4);
                    for _ in 0..4 {
                        hex.push(chars.next()?);
                    }
                    let code = u32::from_str_radix(&hex, 16).ok()?;
                    out.push(char::from_u32(code)?);
                }
                other => out.push(other),
            },
            other => out.push(other),
        }
    }
    None
}
