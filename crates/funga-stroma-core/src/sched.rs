//! Custom scheduler on `async-task`, with separate worker classes.
//!
//! - Native workers run native actors. They never run module tasks: a task's class is fixed at
//!   spawn and each class has its own queues and threads.
//! - Module workers run module drivers (one task per module, so a module's share is per module,
//!   never per actor). Policies:
//!   - `Fifo`: per-worker queues, a woken task goes to the waking worker (affinity), steals only real
//!     backlogs (fairness off).
//!   - `Vrt`: per-module virtual runtime (CFS-like). A module's runtime advances by its measured run
//!     time divided by its weight; the runnable module with the least runtime runs next (one global
//!     heap). A module waking from idle is placed at `max(its runtime, min_runtime - wake_credit)`,
//!     so sleeping cannot bank credit beyond `wake_credit`. A running module is asked to yield at its
//!     next epoch check when a waiting module is more than `granularity` behind it or it has run a
//!     whole `slice` with others waiting. Affinity: a module woken by a module worker may go to that
//!     worker's slot instead of the heap if it is not ahead of the others by more than `granularity`.
//!   - `Drr`: deficit round robin over modules: a global FIFO of runnable modules, each turn adds a
//!     quantum (slice x weight) to the module's deficit, it runs (yielding at epoch checks) until the
//!     deficit is spent; a module that went idle loses its deficit. Waking modules join the tail.
//! - Main: one thread for tasks that must stay on one thread (for example a renderer's frame loop).
//! - Long: optional threads for actors that opted into long work (`funga_stroma::LongWork`), so a
//!   computation that never awaits cannot hold the shared native workers. Off by default.
//!
//! Native execution: `NativeCfg` selects how ready native tasks are queued. `Global` uses one shared
//! FIFO queue. `Steal` gives each native worker its own deque, a shared injector for wakes from
//! outside, stealing, and a searching/parking protocol (a worker with nothing to do first searches,
//! at most half of them at once, and the last searcher to give up re-checks every queue before it
//! sleeps, so a wake is never lost and no timeout is needed). `lifo` runs a task woken by a running
//! native task next on the same worker, from a slot other workers may steal. `external` runs native
//! tasks on another executor entirely. No timing constant is involved in any of these: the only
//! numbers are counts (see `GLOBAL_INTERVAL` and `MAX_LIFO_POLLS`).
//!
//! Timers: one timer thread (a heap of deadlines). The scheduler implements the core seam
//! (`Seam`), so native actors and every `rt.sleep` run on it with no external runtime.
use crate::seam::{BoxFut, Instant, Seam, SleepFut, SpawnRefused};
use crossbeam_deque::{Injector, Steal, Stealer, Worker as Deque};
use parking_lot::{Condvar, Mutex};
use std::cell::Cell;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Native,
    Module,
    Main,
    Long,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    Fifo,
    Vrt,
    Drr,
}
impl Policy {
    pub fn parse(s: &str) -> Policy {
        match s {
            "vrt" => Policy::Vrt,
            "drr" => Policy::Drr,
            _ => Policy::Fifo,
        }
    }
}

/// How ready native tasks are queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeQueue {
    /// One shared FIFO behind one lock; any free worker takes the next.
    Global,
    /// A deque per worker, an injector for wakes from outside, and work stealing.
    Steal,
}

/// An executor that native tasks can run on instead of this scheduler's native workers.
/// Implemented outside this crate (for example an adapter to another executor), so `funga-stroma-core` names no executor.
pub trait NativeExec: Send + Sync + 'static {
    /// Start a native task, or say why it cannot be placed (never dropped silently).
    fn spawn(&self, fut: BoxFut) -> Result<(), SpawnRefused>;
    /// Name for reports.
    fn name(&self) -> &'static str;
    /// Stop running native tasks and release the executor's threads. Must return in bounded time
    /// and must not panic when called from one of the executor's own threads.
    fn shutdown(&self);
}

/// Native execution settings.
#[derive(Clone)]
pub struct NativeCfg {
    pub queue: NativeQueue,
    /// A task woken by a running native task runs next on the same worker.
    pub lifo: bool,
    /// Per-poll time accounting on native polls (two clock reads and counters). Off by default.
    pub stats: bool,
    /// Threads for actors that opted into long work. 0: they run on the native workers.
    pub long_workers: usize,
    /// Run native tasks on this executor instead of our native workers.
    pub external: Option<Arc<dyn NativeExec>>,
    /// Steal mode: take queued work from a worker that is stuck in one poll, even when every worker
    /// is busy. "Stuck" is relative, not a time: it finished no poll while the observer finished
    /// `GLOBAL_INTERVAL` of its own. Without it, a task queued behind a long poll waits for that
    /// poll whenever no worker is idle.
    pub steal_stuck: bool,
}
impl Default for NativeCfg {
    fn default() -> Self {
        NativeCfg {
            queue: NativeQueue::Steal,
            lifo: false,
            stats: false,
            long_workers: 0,
            external: None,
            steal_stuck: true,
        }
    }
}
impl std::fmt::Debug for NativeCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeCfg")
            .field("queue", &self.queue)
            .field("lifo", &self.lifo)
            .field("stats", &self.stats)
            .field("long_workers", &self.long_workers)
            .field("external", &self.external.as_ref().map(|e| e.name()))
            .field("steal_stuck", &self.steal_stuck)
            .finish()
    }
}

/// Steal mode: check the injector before the local queue once every this many polls, so tasks woken
/// from outside cannot be starved by a worker that always has local work (Tokio uses the same idea).
/// Also the tolerance for a stuck worker (`steal_stuck`): no poll finished while the observer
/// finished this many. A count, not a time.
const GLOBAL_INTERVAL: u32 = 61;
/// Most polls in a row a worker takes from its wake-affinity slot before the slot's task goes to the
/// back of the local queue, so two tasks waking each other cannot starve the rest. A count (Tokio: 3).
const MAX_LIFO_POLLS: u32 = 3;

/// Error returned when a scheduler spawn or main-thread hook cannot be accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnError {
    /// No workers are configured for the requested class (e.g. `native = 0`, `module = 0`, or `main = false`).
    NoWorkers(Class),
    /// The native arrangement refused the task (for example, it has shut down).
    Refused(SpawnRefused),
    /// `spawn_main_local` or `set_main_wake` requires `main = true` and `main_external = true`.
    MainNotExternal,
    /// `spawn_main_local` was called from a thread other than the OS main thread.
    WrongMainThread,
}

impl std::fmt::Display for SpawnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpawnError::NoWorkers(c) => write!(f, "cannot spawn {c:?} task: no {c:?} workers configured"),
            SpawnError::MainNotExternal => write!(f, "operation requires main = true and main_external = true"),
            SpawnError::WrongMainThread => write!(f, "spawn_main_local called from a non-main thread"),
            SpawnError::Refused(r) => write!(f, "{r}"),
        }
    }
}

impl std::error::Error for SpawnError {}

#[derive(Debug, Clone)]
pub struct SchedCfg {
    pub native: usize,
    pub module: usize,
    pub main: bool,
    /// When `true` (and `main == true`), `Class::Main` is not given a stand-in worker thread;
    /// instead the host's OS main thread (e.g., `winit` event loop) drives it via `pump_main`
    /// and receives wakeups through `set_main_wake`.
    pub main_external: bool,
    pub policy: Policy,
    /// Vrt: how far behind a waiting module must be before the running one yields.
    pub granularity_ns: u64,
    /// Vrt: the most a waking module is placed behind the current minimum (bounded sleeper credit).
    pub wake_credit_ns: u64,
    /// Vrt: longest run with others waiting; Drr: the quantum per turn (x weight / 1024).
    pub slice_ns: u64,
    pub affinity: bool,
    /// Spin this long for work before parking (after running a task).
    pub spin_ns: u64,
    /// Vrt: when a module wakes and no module worker is idle, ask the engines to run their epoch
    /// checks now (an immediate epoch bump), so the running module that is over its share yields
    /// within microseconds instead of at its next tick.
    pub wake_preempt: bool,
    /// How native tasks are queued and run.
    pub native_cfg: NativeCfg,
}
impl Default for SchedCfg {
    fn default() -> Self {
        SchedCfg {
            native: 4,
            module: 4,
            main: true,
            main_external: false,
            policy: Policy::Vrt,
            granularity_ns: 200_000,
            wake_credit_ns: 1_000_000,
            slice_ns: 2_000_000,
            affinity: true,
            spin_ns: 0,
            wake_preempt: false,
            native_cfg: NativeCfg::default(),
        }
    }
}

/// Summary of one `Sched::pump_main` call on the OS main thread.
#[derive(Debug, Clone, Copy, Default)]
pub struct MainPumpStats {
    pub tasks_run: usize,
    pub elapsed_ns: u64,
    pub remaining: usize,
    pub hit_budget: bool,
}

/// The unit of fairness: one per module (or per native subsystem).
pub struct Group {
    pub id: u32,
    pub name: String,
    pub weight: AtomicU32,
    vr: AtomicU64,
    deficit: AtomicI64,
    /// 1-based per-victim preemption target ID (0 = engine-wide `preempt_hooks`).
    preempt_target: AtomicU32,
    /// Host-initiated urgent stop/unload priority flag.
    urgent_stop: AtomicBool,
    pub cpu_ns: AtomicU64,
    pub polls: AtomicU64,
    pub wakes: AtomicU64,
    enq_at: AtomicU64,
    /// Wake-to-run waits, log2 buckets of microseconds (bucket i: < 2^i us).
    pub wait_hist: [AtomicU64; 24],
    pub wait_max_ns: AtomicU64,
    pub wait_total_ns: AtomicU64,
    /// Called with each poll's run time (the host charges the module's CPU account with it).
    pub on_cpu: std::sync::OnceLock<Box<dyn Fn(u64) + Send + Sync>>,
}
impl Group {
    pub fn vruntime(&self) -> u64 {
        self.vr.load(Ordering::Relaxed)
    }
    pub fn set_preempt_target(&self, id: u32) {
        self.preempt_target.store(id, Ordering::Relaxed);
    }
    pub fn preempt_target(&self) -> u32 {
        self.preempt_target.load(Ordering::Relaxed)
    }
    pub fn set_urgent_stop(&self, urgent: bool) {
        self.urgent_stop.store(urgent, Ordering::SeqCst);
    }
    fn record_wait(&self, ns: u64) {
        let us = ns / 1000;
        let b = (64 - us.leading_zeros() as usize).min(23);
        if let Some(bucket) = self.wait_hist.get(b) {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
        self.wait_max_ns.fetch_max(ns, Ordering::Relaxed);
        self.wait_total_ns.fetch_add(ns, Ordering::Relaxed);
    }
    /// Cumulative wake-to-run scheduler wait (nanoseconds), including any currently queued wait.
    pub fn total_wait_ns(&self, now_ns: u64) -> u64 {
        let enq = self.enq_at.load(Ordering::Relaxed);
        let active = if enq != 0 { now_ns.saturating_sub(enq) } else { 0 };
        self.wait_total_ns.load(Ordering::Relaxed).saturating_add(active)
    }
    /// (p50, p99, max) of wake-to-run waits in us (bucket upper bounds; max exact).
    pub fn wait_pct(&self) -> (f64, f64, f64) {
        let h: Vec<u64> = self.wait_hist.iter().map(|x| x.load(Ordering::Relaxed)).collect();
        let n: u64 = h.iter().sum();
        if n == 0 {
            return (0.0, 0.0, 0.0);
        }
        let q = |p: f64| {
            let t = (n as f64 * p).ceil() as u64;
            let mut c = 0;
            for (i, x) in h.iter().enumerate() {
                c += x;
                if c >= t {
                    return (1u64 << i) as f64;
                }
            }
            (1u64 << 23) as f64
        };
        (
            q(0.5),
            q(0.99),
            self.wait_max_ns.load(Ordering::Relaxed) as f64 / 1000.0,
        )
    }

    /// Snapshot of every field on [`Group`]. Destructuring without `..` ensures any newly added
    /// field is explicitly included here or handled in metrics.
    pub fn counter_snapshot(&self) -> GroupCounterSnapshot {
        let Group {
            id,
            name,
            weight,
            vr,
            deficit,
            preempt_target,
            urgent_stop,
            cpu_ns,
            polls,
            wakes,
            enq_at,
            wait_hist,
            wait_max_ns,
            wait_total_ns,
            on_cpu,
        } = self;
        let mut hist = [0u64; 24];
        for (dst, src) in hist.iter_mut().zip(wait_hist.iter()) {
            *dst = src.load(Ordering::Relaxed);
        }
        GroupCounterSnapshot {
            id: *id,
            name: name.clone(),
            weight: weight.load(Ordering::Relaxed),
            vr: vr.load(Ordering::Relaxed),
            deficit: deficit.load(Ordering::Relaxed),
            preempt_target: preempt_target.load(Ordering::Relaxed),
            urgent_stop: urgent_stop.load(Ordering::Relaxed),
            cpu_ns: cpu_ns.load(Ordering::Relaxed),
            polls: polls.load(Ordering::Relaxed),
            wakes: wakes.load(Ordering::Relaxed),
            enq_at: enq_at.load(Ordering::Relaxed),
            wait_hist: hist,
            wait_max_ns: wait_max_ns.load(Ordering::Relaxed),
            wait_total_ns: wait_total_ns.load(Ordering::Relaxed),
            has_on_cpu: on_cpu.get().is_some(),
        }
    }
}

/// Field-by-field snapshot of [`Group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupCounterSnapshot {
    pub id: u32,
    pub name: String,
    pub weight: u32,
    pub vr: u64,
    pub deficit: i64,
    pub preempt_target: u32,
    pub urgent_stop: bool,
    pub cpu_ns: u64,
    pub polls: u64,
    pub wakes: u64,
    pub enq_at: u64,
    pub wait_hist: [u64; 24],
    pub wait_max_ns: u64,
    pub wait_total_ns: u64,
    pub has_on_cpu: bool,
}

pub struct Meta {
    class: Class,
    group: Option<Arc<Group>>,
    home: AtomicUsize,
}
type R = async_task::Runnable<Meta>;

/// 128-byte cache-line padding to prevent false sharing (including L2 adjacent-line prefetching).
#[repr(align(128))]
#[derive(Default)]
struct Pad<T>(T);

/// Hot per-worker counters: written only by the owning worker thread (plain load+add+store, no RMW).
#[repr(align(128))]
#[derive(Default)]
struct WorkerHot {
    run_start: AtomicU64,
    busy_ns: AtomicU64,
    polls: AtomicU64,
    wakes_local: AtomicU64,
    wakes_cross: AtomicU64,
    steals: AtomicU64,
    yield_asked: AtomicU64,
    yield_declined: AtomicU64,
    /// Native: times this worker went to sleep (each one costs a wake to undo).
    parks: AtomicU64,
    /// Native: polls taken from the wake-affinity slot.
    lifo_runs: AtomicU64,
}
impl WorkerHot {
    #[inline(always)]
    fn inc(a: &AtomicU64) {
        a.store(a.load(Ordering::Relaxed).wrapping_add(1), Ordering::Relaxed);
    }
    #[inline(always)]
    fn add(a: &AtomicU64, dt: u64) {
        a.store(a.load(Ordering::Relaxed).wrapping_add(dt), Ordering::Relaxed);
    }
}

/// Per-module-worker local affinity queue and vruntime view, isolated on its own 128-byte block.
#[repr(align(128))]
struct ModSlot {
    local: Mutex<VecDeque<(u64, R)>>,
    slot_len: AtomicUsize,
    local_min: AtomicU64,
    run_vr: AtomicU64,
    run_weight: AtomicU32,
    /// Preempt target id of the currently running module (1-based index into `preempt_targets`, or 0).
    run_preempt: AtomicU32,
    /// `run_start` timestamp already targeted by a wake-preempt (0 = none; prevents double-bumping
    /// a yielding or OS-descheduled worker on the same poll).
    preempted_rs: AtomicU64,
    /// Last timestamp (ns) this worker started a poll or ran an epoch check (detects OS-descheduled workers).
    last_active_ns: AtomicU64,
}

#[repr(align(128))]
struct Worker {
    class: Class,
    idx: usize,
    /// For `Class::Module`, this worker's index in `Inner::slots` (`usize::MAX` otherwise).
    slot: usize,
    /// For `Class::Native`, this worker's position in `Inner::native` (`usize::MAX` otherwise).
    npos: usize,
    /// Separated onto its own cache line so other cores checking `parked` never false-share with `hot`.
    parked: Pad<AtomicBool>,
    thread: std::sync::OnceLock<std::thread::Thread>,
    local: Pad<Mutex<VecDeque<R>>>,
    len: Pad<AtomicUsize>,
    hot: WorkerHot,
}

struct HeapE {
    key: u64,
    seq: u64,
    r: R,
}
impl PartialEq for HeapE {
    fn eq(&self, o: &Self) -> bool {
        self.key == o.key && self.seq == o.seq
    }
}
impl Eq for HeapE {}
impl PartialOrd for HeapE {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for HeapE {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (o.key, o.seq).cmp(&(self.key, self.seq))
    }
}

/// A slot is stealable by another worker only when its owner has been running a task for over
/// 100 us (the slot task is really waiting); otherwise affinity keeps it for the owner.
const SLOT_STEAL_NS: u64 = 100_000;
/// Most tasks a worker keeps for itself (affinity) before new wakes go to the shared queue.
const LOCAL_MAX: usize = 16;

/// Module-class queues for Vrt and Drr (one lock for global fairness).
struct ModQ {
    heap: BinaryHeap<HeapE>,
    fifo: VecDeque<R>,
    seq: u64,
}

/// Work that lies behind a busy worker is looked for this often, while there is any.
const LOOK_AGAIN: Duration = Duration::from_millis(1);
/// How often a worker that has woken looks in vain before it sleeps until it is woken. While modules wake each other on one
/// worker, work comes and goes in that worker's queue faster than anybody else can take it. With a lookout that stays at its
/// post that costs nothing; one that went to sleep each time would have to be woken for each message.
const LOOKS_IN_VAIN: u32 = 20;
/// Lock-free view of `mod_q` kept together on one dedicated cache line.
struct HeapView {
    heap_min: AtomicU64,
    shared_len: AtomicUsize,
}

#[derive(Default, Debug, Clone, Copy)]
pub struct StatsSnapshot {
    pub polls: u64,
    pub wakes_local: u64,
    pub wakes_cross: u64,
    pub steals: u64,
    pub yield_asked: u64,
    pub yield_declined: u64,
    pub guest_on_native: u64,
    pub preempts: u64,
    /// Native workers: sleeps, and polls taken from the wake-affinity slot.
    pub native_parks: u64,
    pub native_lifo_runs: u64,
    pub native_steals: u64,
}

/// Snapshot of scheduler worker and `ExtStats` counters.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedWorkerCounterSnapshot {
    pub active_workers_in_run: u64,
    pub busy_ns: u64,
    pub polls: u64,
    pub wakes_local: u64,
    pub wakes_cross: u64,
    pub steals: u64,
    pub yield_asked: u64,
    pub yield_declined: u64,
    pub parks: u64,
    pub lifo_runs: u64,
    pub guest_on_native: u64,
    pub preempts: u64,
    pub refused_spawns: u64,
}

/// One native worker's parts that others may touch (Steal mode and wake affinity).
#[repr(align(128))]
struct NShared {
    /// Wake-affinity slot: the task this worker's running task woke last. Others may steal it.
    lifo: AtomicPtr<()>,
    stealer: Option<Stealer<R>>,
    /// Polls this worker has finished (written by the owner only).
    progress: AtomicU64,
}
impl NShared {
    fn take_lifo(&self) -> Option<R> {
        if self.lifo.load(Ordering::Relaxed).is_null() {
            return None;
        }
        let p = self.lifo.swap(std::ptr::null_mut(), Ordering::AcqRel);
        // SAFETY: only pointers from `Runnable::into_raw` of this scheduler's runnables are stored
        // in `lifo`, and the swap hands each one to exactly one taker.
        NonNull::new(p).map(|nn| unsafe { R::from_raw(nn) })
    }
    fn put_lifo(&self, r: R) -> Option<R> {
        let p = self.lifo.swap(r.into_raw().as_ptr(), Ordering::AcqRel);
        // SAFETY: as in `take_lifo`.
        NonNull::new(p).map(|nn| unsafe { R::from_raw(nn) })
    }
    fn has_lifo(&self) -> bool {
        !self.lifo.load(Ordering::Acquire).is_null()
    }
}
impl Drop for NShared {
    fn drop(&mut self) {
        drop(self.take_lifo());
    }
}

/// Searching and sleeping native workers (Steal mode), after Tokio's `Idle`.
/// `state` packs the number of searching workers (low 16 bits) and of unparked workers (high bits).
struct Idle {
    state: AtomicUsize,
    sleepers: Mutex<Vec<usize>>,
    n: usize,
}
const UNPARK_ONE: usize = 1 << 16;
const SEARCH_MASK: usize = UNPARK_ONE - 1;
impl Idle {
    fn searching(st: usize) -> usize {
        st & SEARCH_MASK
    }
    fn unparked(st: usize) -> usize {
        st >> 16
    }
    fn should_wake(&self, st: usize) -> bool {
        Idle::searching(st) == 0 && Idle::unparked(st) < self.n
    }
}

/// Per-worker native queues and long-work queue (unused in `Global` mode).
struct NativeQ {
    injector: Pad<Injector<R>>,
    shared: Vec<NShared>,
    idle: Pad<Idle>,
    long_q: Pad<Mutex<VecDeque<R>>>,
    long_len: Pad<AtomicUsize>,
}

#[derive(Default)]
pub struct ExtStats {
    wakes_cross: Pad<AtomicU64>,
    guest_on_native: Pad<AtomicU64>,
    preempts: Pad<AtomicU64>,
    /// Tasks started through the infallible `Seam::spawn` that could not be placed (counted and
    /// reported in stats, never silent; actor starts use `try_spawn` instead).
    refused_spawns: Pad<AtomicU64>,
}

struct Timers {
    heap: Mutex<BinaryHeap<std::cmp::Reverse<(u64, u64)>>>,
    wakers: Mutex<HashMap<u64, Arc<TimerE>>>,
    cv: Condvar,
    seq: AtomicU64,
}
struct TimerE {
    done: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

type PreemptHookEntry = (usize, Arc<dyn Fn() + Send + Sync>);

pub struct Inner {
    pub cfg: SchedCfg,
    workers: Vec<Arc<Worker>>,
    native: Vec<usize>,
    module: Vec<usize>,
    main: Option<usize>,
    long: Vec<usize>,
    nq: NativeQ,
    native_q: Pad<Mutex<VecDeque<R>>>,
    native_len: Pad<AtomicUsize>,
    main_q: Pad<Mutex<VecDeque<R>>>,
    main_len: Pad<AtomicUsize>,
    main_wake_armed: Pad<AtomicBool>,
    main_wake: std::sync::OnceLock<Arc<dyn Fn() + Send + Sync>>,
    main_tid: std::sync::OnceLock<std::thread::ThreadId>,
    mod_q: Pad<Mutex<ModQ>>,
    /// Host-initiated urgent teardown lane: always polled before normal module work so an active
    /// unloading or killed module unwinds immediately regardless of vruntime skew or worker saturation.
    urgent_q: Pad<Mutex<VecDeque<R>>>,
    urgent_len: Pad<AtomicUsize>,
    /// Vrt/Drr lock-free view of `mod_q` (`heap_min` + `shared_len`), isolated from `mod_q` and `min_vr`.
    heap_view: Pad<HeapView>,
    /// Per-module-worker padded affinity queues and running vruntime state.
    slots: Vec<ModSlot>,
    min_vr: Pad<AtomicU64>,
    next: Pad<AtomicUsize>,
    timers: Timers,
    base: std::time::Instant,
    stop: Pad<AtomicBool>,
    /// Module workers with nothing to do that look every [`LOOK_AGAIN`] for work behind a busy one.
    /// Invariant: while something lies in a worker's own queue, there is a lookout, or no worker is
    /// idle. Whoever puts something there sees to it, and so does an idle worker that takes up work
    /// and with it leaves the post ([`Inner::post_lookout`] both times).
    lookouts: Pad<AtomicUsize>,
    groups: Mutex<Vec<Weak<Group>>>,
    weights: Mutex<HashMap<String, u32>>,
    next_group: AtomicU32,
    ext_stats: ExtStats,
    preempt_hooks: parking_lot::RwLock<Vec<PreemptHookEntry>>,
    preempt_targets: parking_lot::RwLock<Vec<PreemptHookEntry>>,
    last_preempt: Pad<AtomicU64>,
    /// Scheduler threads (workers and timer) still in their loop.
    live_threads: Pad<AtomicUsize>,
    /// Tasks currently alive on this scheduler (spawned and not yet finished or dropped).
    live_tasks: Pad<AtomicUsize>,
    /// Those of them that are not ours to drop: another executor's, and the main thread's with `main_external`.
    elsewhere: Pad<AtomicUsize>,
    live: Live,
    /// The worker threads, joined by the timer thread, and the timer thread, joined by whoever waits for the end.
    worker_joins: Mutex<Vec<std::thread::JoinHandle<()>>>,
    timer_join: Mutex<Option<std::thread::JoinHandle<()>>>,
    on_end: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    ended: Mutex<bool>,
    ended_cv: Condvar,
}

/// How to reach every task that lives, to drop those that wait when the scheduler ends: a task that waits is in no queue,
/// and nothing but its own waker leads to it.
struct Live {
    shards: Vec<Pad<Mutex<LiveShard>>>,
}
#[derive(Default)]
struct LiveShard {
    closed: bool,
    wakers: Vec<Option<Waker>>,
    free: Vec<usize>,
}

impl Live {
    fn new() -> Live {
        Live {
            shards: (0..16).map(|_| Pad(Mutex::new(LiveShard::default()))).collect(),
        }
    }
    fn shard(&self, n: usize) -> Option<&Mutex<LiveShard>> {
        self.shards.get(n % self.shards.len().max(1)).map(|p| &p.0)
    }
    /// A place for the waker of a task that is about to be made. `None`: the scheduler has ended.
    fn enter(&self, n: usize) -> Option<usize> {
        let mut sh = self.shard(n)?.lock();
        if sh.closed {
            return None;
        }
        Some(sh.free.pop().unwrap_or_else(|| {
            sh.wakers.push(None);
            sh.wakers.len() - 1
        }))
    }
    /// `false`: the scheduler ended since [`Self::enter`]; the task must not be started.
    fn put(&self, n: usize, at: usize, w: Waker) -> bool {
        let Some(sh) = self.shard(n) else { return false };
        let mut sh = sh.lock();
        if sh.closed {
            return false;
        }
        if let Some(e) = sh.wakers.get_mut(at) {
            *e = Some(w);
        }
        true
    }
    fn leave(&self, n: usize, at: usize) {
        let Some(sh) = self.shard(n) else { return };
        let w = {
            let mut sh = sh.lock();
            if sh.closed {
                return;
            }
            sh.free.push(at);
            sh.wakers.get_mut(at).and_then(Option::take)
        };
        drop(w);
    }
    fn close(&self) -> Vec<Waker> {
        self.shards
            .iter()
            .flat_map(|sh| {
                let mut sh = sh.0.lock();
                sh.closed = true;
                std::mem::take(&mut sh.wakers).into_iter().flatten()
            })
            .collect()
    }
}

/// Counts a task for as long as its future exists.
struct LiveTaskGuard {
    inner: Arc<Inner>,
    place: Option<(usize, usize)>,
}
impl Drop for LiveTaskGuard {
    fn drop(&mut self) {
        match self.place {
            Some((n, at)) => self.inner.live.leave(n, at),
            None => {
                self.inner.elsewhere.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.inner.live_tasks.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A task's future whose drop may panic. `async_task` ends the whole process then ("the destructor can panic"), and the drop
/// of a task runs what users captured.
struct DropCaught<F>(std::mem::ManuallyDrop<F>);
impl<F: Future> Future for DropCaught<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: the field is never moved out: this is the only access to it besides the drop in place below.
        unsafe { self.map_unchecked_mut(|s| &mut *s.0) }.poll(cx)
    }
}
impl<F> Drop for DropCaught<F> {
    fn drop(&mut self) {
        // SAFETY: dropped once, in place, here; nobody sees `self` afterwards.
        drop_caught_with(|| unsafe { std::mem::ManuallyDrop::drop(&mut self.0) });
    }
}

/// Drop what a user made. A panic in one drop must not keep the rest from being dropped.
fn drop_caught_with(f: impl FnOnce()) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
}

thread_local! {
    /// (worker index, class, module slot) of the current thread, if it is a worker.
    static CUR: Cell<(usize, u8, usize)> = const { Cell::new((usize::MAX, 255, usize::MAX)) };
    /// The task being run on this thread: its meta (to recognise a self-wake = yield) and start.
    static RUNNING: Cell<(*const Meta, u64)> = const { Cell::new((std::ptr::null(), 0)) };
    static CUR_SCHED: Cell<*const Inner> = const { Cell::new(std::ptr::null()) };
    /// Time up to which the running task's CPU has been charged (see `account_now`).
    static MARK: Cell<u64> = const { Cell::new(0) };
    /// Steal mode: this native worker's own deque, while its loop runs.
    static NLOCAL: Cell<*const Deque<R>> = const { Cell::new(std::ptr::null()) };
    /// Wake affinity: polls taken from the slot in a row on this worker.
    static LIFO_RUN: Cell<u32> = const { Cell::new(0) };
}

/// The current thread's worker class, if it is a worker of a scheduler of ours.
pub fn current_class() -> Option<Class> {
    CUR.with(|c| match c.get().1 {
        0 => Some(Class::Native),
        1 => Some(Class::Module),
        2 => Some(Class::Main),
        3 => Some(Class::Long),
        _ => None,
    })
}
pub fn on_module_worker() -> bool {
    current_class() == Some(Class::Module)
}
/// Count a guest call that started on a native worker (must stay 0).
pub fn note_guest_call() {
    if current_class() == Some(Class::Native) {
        CUR_SCHED.with(|s| {
            let p = s.get();
            if !p.is_null() {
                unsafe {
                    (*p).ext_stats.guest_on_native.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }
}

/// Charge the running module task's CPU up to now (called at epoch checks, so a module that never
/// yields still shows its CPU as it runs); the rest is charged when its poll ends.
pub fn account_now() {
    CUR_SCHED.with(|s| {
        let p = s.get();
        if p.is_null() {
            return;
        }
        let inner = unsafe { &*p };
        RUNNING.with(|rn| {
            let (m, _) = rn.get();
            if m.is_null() {
                return;
            }
            let meta = unsafe { &*m };
            let Some(g) = &meta.group else { return };
            let now = inner.now_ns();
            let dt = now.saturating_sub(MARK.with(|x| x.replace(now)));
            if dt > 0 {
                g.cpu_ns.fetch_add(dt, Ordering::Relaxed);
                if let Some(f) = g.on_cpu.get() {
                    f(dt);
                }
            }
        });
    })
}

/// Asked by the host at each epoch check inside a guest call on a module worker: should the
/// running module give the worker up now?
pub fn should_yield() -> bool {
    CUR_SCHED.with(|s| {
        let p = s.get();
        if p.is_null() {
            return true;
        }
        let inner = unsafe { &*p };
        // The scheduler ends, and this worker cannot before the poll does.
        if inner.stop.0.load(Ordering::Relaxed) {
            return true;
        }
        let (own, _, sl) = CUR.with(|c| c.get());
        if inner.urgent_len.0.load(Ordering::Acquire) > 0 {
            if let Some(wk) = inner.workers.get(own) {
                WorkerHot::inc(&wk.hot.yield_asked);
            }
            return true;
        }
        let r = match inner.cfg.policy {
            Policy::Fifo => true,
            Policy::Vrt => RUNNING.with(|rn| {
                let (m, start) = rn.get();
                if m.is_null() {
                    return true;
                }
                let meta = unsafe { &*m };
                let Some(g) = &meta.group else { return true };
                let now = inner.now_ns();
                let slot = inner.slots.get(sl);
                if let Some(s) = slot {
                    s.last_active_ns.store(now, Ordering::Relaxed);
                }
                let lmin = slot.map_or(u64::MAX, |s| s.local_min.load(Ordering::Acquire));
                let top = inner.heap_view.0.heap_min.load(Ordering::Acquire).min(lmin);
                if top == u64::MAX {
                    if let Some(s) = slot {
                        s.preempted_rs.store(0, Ordering::Release);
                    }
                    return false;
                }
                let el = now.saturating_sub(start);
                let mine = g.vr.load(Ordering::Relaxed) + el * 1024 / g.weight.load(Ordering::Relaxed).max(1) as u64;
                let y = mine > top.saturating_add(inner.cfg.granularity_ns) || el > inner.cfg.slice_ns;
                if !y && let Some(s) = slot {
                    s.preempted_rs.store(0, Ordering::Release);
                }
                y
            }),
            Policy::Drr => RUNNING.with(|rn| {
                let (m, start) = rn.get();
                if m.is_null() {
                    return true;
                }
                let meta = unsafe { &*m };
                let Some(g) = &meta.group else { return true };
                let slen = inner.slots.get(sl).map_or(0, |s| s.slot_len.load(Ordering::Acquire));
                if inner.heap_view.0.shared_len.load(Ordering::Acquire) == 0 && slen == 0 {
                    return false;
                }
                let el = inner.now_ns().saturating_sub(start) as i64;
                g.deficit.load(Ordering::Relaxed) - el <= 0
            }),
        };
        if let Some(wk) = inner.workers.get(own) {
            let h = &wk.hot;
            if r {
                WorkerHot::inc(&h.yield_asked)
            } else {
                WorkerHot::inc(&h.yield_declined)
            };
        }
        r
    })
}

#[derive(Clone)]
pub struct Sched(pub Arc<Inner>);

impl Sched {
    pub fn new(cfg: SchedCfg) -> Sched {
        let mut workers = vec![];
        let (mut native, mut module, mut main, mut long) = (vec![], vec![], None, vec![]);
        let mk = |class, idx, slot, npos| {
            Arc::new(Worker {
                class,
                idx,
                slot,
                npos,
                parked: Pad(AtomicBool::new(false)),
                thread: std::sync::OnceLock::new(),
                local: Pad(Mutex::new(VecDeque::new())),
                len: Pad(AtomicUsize::new(0)),
                hot: WorkerHot::default(),
            })
        };
        // With an external executor, native tasks never reach our native workers.
        let n_native = if cfg.native_cfg.external.is_some() {
            0
        } else {
            cfg.native
        };
        for p in 0..n_native {
            native.push(workers.len());
            workers.push(mk(Class::Native, workers.len(), usize::MAX, p));
        }
        for s in 0..cfg.module {
            module.push(workers.len());
            workers.push(mk(Class::Module, workers.len(), s, usize::MAX));
        }
        if cfg.main {
            main = Some(workers.len());
            workers.push(mk(Class::Main, workers.len(), usize::MAX, usize::MAX));
        }
        for _ in 0..cfg.native_cfg.long_workers {
            long.push(workers.len());
            workers.push(mk(Class::Long, workers.len(), usize::MAX, usize::MAX));
        }
        let steal = cfg.native_cfg.queue == NativeQueue::Steal;
        let mut deques: Vec<Option<Deque<R>>> = (0..n_native)
            .map(|_| if steal { Some(Deque::new_fifo()) } else { None })
            .collect();
        let nshared: Vec<NShared> = deques
            .iter()
            .map(|d| NShared {
                lifo: AtomicPtr::new(std::ptr::null_mut()),
                stealer: d.as_ref().map(|d| d.stealer()),
                progress: AtomicU64::new(0),
            })
            .collect();
        let nq = NativeQ {
            injector: Pad(Injector::new()),
            shared: nshared,
            idle: Pad(Idle {
                state: AtomicUsize::new(n_native << 16),
                sleepers: Mutex::new(Vec::with_capacity(n_native)),
                n: n_native,
            }),
            long_q: Pad(Mutex::new(VecDeque::new())),
            long_len: Pad(AtomicUsize::new(0)),
        };
        let nm = cfg.module;
        let slots = (0..nm)
            .map(|_| ModSlot {
                local: Mutex::new(VecDeque::new()),
                slot_len: AtomicUsize::new(0),
                local_min: AtomicU64::new(u64::MAX),
                run_vr: AtomicU64::new(u64::MAX),
                run_weight: AtomicU32::new(1024),
                run_preempt: AtomicU32::new(0),
                preempted_rs: AtomicU64::new(0),
                last_active_ns: AtomicU64::new(0),
            })
            .collect();
        let inner = Arc::new(Inner {
            cfg,
            workers,
            native,
            module,
            main,
            long,
            nq,
            native_q: Pad(Mutex::new(VecDeque::new())),
            native_len: Pad(AtomicUsize::new(0)),
            main_q: Pad(Mutex::new(VecDeque::new())),
            main_len: Pad(AtomicUsize::new(0)),
            main_wake_armed: Pad(AtomicBool::new(false)),
            main_wake: std::sync::OnceLock::new(),
            main_tid: std::sync::OnceLock::new(),
            mod_q: Pad(Mutex::new(ModQ {
                heap: BinaryHeap::new(),
                fifo: VecDeque::new(),
                seq: 0,
            })),
            urgent_q: Pad(Mutex::new(VecDeque::new())),
            urgent_len: Pad(AtomicUsize::new(0)),
            heap_view: Pad(HeapView {
                heap_min: AtomicU64::new(u64::MAX),
                shared_len: AtomicUsize::new(0),
            }),
            slots,
            min_vr: Pad(AtomicU64::new(0)),
            next: Pad(AtomicUsize::new(0)),
            timers: Timers {
                heap: Mutex::new(BinaryHeap::new()),
                wakers: Mutex::new(HashMap::new()),
                cv: Condvar::new(),
                seq: AtomicU64::new(0),
            },
            base: crate::seam::process_clock_origin(),
            stop: Pad(AtomicBool::new(false)),
            lookouts: Pad(AtomicUsize::new(0)),
            groups: Mutex::new(vec![]),
            weights: Mutex::new(HashMap::new()),
            next_group: AtomicU32::new(1),
            ext_stats: ExtStats::default(),
            preempt_hooks: parking_lot::RwLock::new(vec![]),
            preempt_targets: parking_lot::RwLock::new(vec![]),
            last_preempt: Pad(AtomicU64::new(0)),
            live_threads: Pad(AtomicUsize::new(0)),
            live_tasks: Pad(AtomicUsize::new(0)),
            elsewhere: Pad(AtomicUsize::new(0)),
            live: Live::new(),
            worker_joins: Mutex::new(vec![]),
            timer_join: Mutex::new(None),
            on_end: Mutex::new(vec![]),
            ended: Mutex::new(false),
            ended_cv: Condvar::new(),
        });
        #[cfg(debug_assertions)]
        const WORKER_STACK: usize = 8 << 20;
        #[cfg(not(debug_assertions))]
        const WORKER_STACK: usize = 4 << 20;
        for w in &inner.workers {
            if w.class == Class::Main && inner.cfg.main_external {
                continue;
            }
            let (i2, w2) = (inner.clone(), w.clone());
            let dq = if w.class == Class::Native {
                deques.get_mut(w.npos).and_then(Option::take)
            } else {
                None
            };
            let name = match w.class {
                Class::Native => format!("sched-native-{}", w.idx),
                Class::Module => format!("sched-module-{}", w.idx),
                Class::Main => "sched-main".into(),
                Class::Long => format!("sched-long-{}", w.idx),
            };
            inner.live_threads.0.fetch_add(1, Ordering::AcqRel);
            match std::thread::Builder::new()
                .name(name)
                .stack_size(WORKER_STACK)
                .spawn(move || {
                    let i3 = i2.clone();
                    i2.worker(w2, dq);
                    i3.live_threads.0.fetch_sub(1, Ordering::AcqRel);
                }) {
                Ok(h) => {
                    let _ = w.thread.set(h.thread().clone());
                    inner.worker_joins.lock().push(h);
                }
                Err(_) => {
                    inner.live_threads.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }
        {
            let i2 = inner.clone();
            inner.live_threads.0.fetch_add(1, Ordering::AcqRel);
            let started = std::thread::Builder::new().name("sched-timer".into()).spawn(move || {
                let lt = Arc::clone(&i2);
                i2.timer_loop();
                lt.wind_down();
                lt.live_threads.0.fetch_sub(1, Ordering::AcqRel);
                *lt.ended.lock() = true;
                lt.ended_cv.notify_all();
            });
            match started {
                Ok(h) => {
                    *inner.timer_join.lock() = Some(h);
                }
                Err(_) => {
                    inner.live_threads.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }
        Sched(inner)
    }
    pub fn rt(&self) -> crate::seam::Rt {
        crate::seam::Rt::new(SchedRt(self.0.clone()))
    }
    /// Aggregate per-worker padded counters and global rare counters.
    pub fn stats_snapshot(&self) -> StatsSnapshot {
        let mut s = StatsSnapshot {
            wakes_cross: self.0.ext_stats.wakes_cross.0.load(Ordering::Relaxed),
            guest_on_native: self.0.ext_stats.guest_on_native.0.load(Ordering::Relaxed),
            preempts: self.0.ext_stats.preempts.0.load(Ordering::Relaxed),
            ..Default::default()
        };
        for w in &self.0.workers {
            s.polls += w.hot.polls.load(Ordering::Relaxed);
            s.wakes_local += w.hot.wakes_local.load(Ordering::Relaxed);
            s.wakes_cross += w.hot.wakes_cross.load(Ordering::Relaxed);
            s.steals += w.hot.steals.load(Ordering::Relaxed);
            s.yield_asked += w.hot.yield_asked.load(Ordering::Relaxed);
            s.yield_declined += w.hot.yield_declined.load(Ordering::Relaxed);
            if w.class == Class::Native {
                s.native_parks += w.hot.parks.load(Ordering::Relaxed);
                s.native_lifo_runs += w.hot.lifo_runs.load(Ordering::Relaxed);
                s.native_steals += w.hot.steals.load(Ordering::Relaxed);
            }
        }
        s
    }
    /// Snapshot of all [`WorkerHot`] and [`ExtStats`] counters across every scheduler worker.
    pub fn worker_counter_snapshot(&self) -> SchedWorkerCounterSnapshot {
        let ExtStats {
            wakes_cross: ext_wakes_cross,
            guest_on_native,
            preempts,
            refused_spawns,
        } = &self.0.ext_stats;
        let mut out = SchedWorkerCounterSnapshot {
            active_workers_in_run: 0,
            busy_ns: 0,
            polls: 0,
            wakes_local: 0,
            wakes_cross: ext_wakes_cross.0.load(Ordering::Relaxed),
            steals: 0,
            yield_asked: 0,
            yield_declined: 0,
            parks: 0,
            lifo_runs: 0,
            guest_on_native: guest_on_native.0.load(Ordering::Relaxed),
            preempts: preempts.0.load(Ordering::Relaxed),
            refused_spawns: refused_spawns.0.load(Ordering::Relaxed),
        };
        for w in &self.0.workers {
            let WorkerHot {
                run_start,
                busy_ns,
                polls,
                wakes_local,
                wakes_cross,
                steals,
                yield_asked,
                yield_declined,
                parks,
                lifo_runs,
            } = &w.hot;
            if run_start.load(Ordering::Relaxed) != 0 {
                out.active_workers_in_run += 1;
            }
            out.busy_ns += busy_ns.load(Ordering::Relaxed);
            out.polls += polls.load(Ordering::Relaxed);
            out.wakes_local += wakes_local.load(Ordering::Relaxed);
            out.wakes_cross += wakes_cross.load(Ordering::Relaxed);
            out.steals += steals.load(Ordering::Relaxed);
            out.yield_asked += yield_asked.load(Ordering::Relaxed);
            out.yield_declined += yield_declined.load(Ordering::Relaxed);
            out.parks += parks.load(Ordering::Relaxed);
            out.lifo_runs += lifo_runs.load(Ordering::Relaxed);
        }
        out
    }
    /// Register how to make running guests reach their yield check now (engine-wide hook).
    pub fn add_preempt_hook(&self, id: usize, f: Arc<dyn Fn() + Send + Sync>) {
        let mut h = self.0.preempt_hooks.write();
        if !h.iter().any(|x| x.0 == id) {
            h.push((id, f));
        }
    }
    /// Register a per-victim preemption target (e.g. one sharded Wasmtime engine) and return its
    /// 1-based target ID (deduped by `key` with a shared-read fast path).
    pub fn register_preempt_target(&self, key: usize, f: Arc<dyn Fn() + Send + Sync>) -> u32 {
        {
            let ts = self.0.preempt_targets.read();
            if let Some(pos) = ts.iter().position(|x| x.0 == key) {
                return (pos + 1) as u32;
            }
        }
        let mut ts = self.0.preempt_targets.write();
        if let Some(pos) = ts.iter().position(|x| x.0 == key) {
            return (pos + 1) as u32;
        }
        ts.push((key, f));
        ts.len() as u32
    }
    pub fn set_weight(&self, name: &str, w: u32) {
        self.0.weights.lock().insert(name.into(), w.max(1));
    }
    pub fn group(&self, name: &str) -> Arc<Group> {
        let w = *self.0.weights.lock().get(name).unwrap_or(&1024);
        let g = Arc::new(Group {
            id: self.0.next_group.fetch_add(1, Ordering::Relaxed),
            name: name.into(),
            weight: AtomicU32::new(w),
            vr: AtomicU64::new(self.0.min_vr.0.load(Ordering::Relaxed)),
            deficit: AtomicI64::new(0),
            preempt_target: AtomicU32::new(0),
            urgent_stop: AtomicBool::new(false),
            cpu_ns: AtomicU64::new(0),
            polls: AtomicU64::new(0),
            wakes: AtomicU64::new(0),
            enq_at: AtomicU64::new(0),
            wait_hist: Default::default(),
            wait_max_ns: AtomicU64::new(0),
            wait_total_ns: AtomicU64::new(0),
            on_cpu: std::sync::OnceLock::new(),
        });
        // Prune dead entries only when the list doubles (pruning on every spawn made N loads O(N^2)).
        let mut gs = self.0.groups.lock();
        if gs.len().is_power_of_two() {
            gs.retain(|x| x.strong_count() > 0);
        }
        gs.push(Arc::downgrade(&g));
        g
    }
    pub fn groups(&self) -> Vec<Arc<Group>> {
        self.0.groups.lock().iter().filter_map(|w| w.upgrade()).collect()
    }

    /// Host-initiated urgent stop/unload promotion:
    /// 1. Marks `group` urgent so future schedules go straight into `urgent_q`.
    /// 2. Promotes any already-queued runnables of `group` out of `mod_q` / per-worker local queues
    ///    into `urgent_q` (bypassing stale vruntime keys and FIFO depth).
    /// 3. Wakes an idle module worker or immediately preempts all busy module workers so an active
    ///    unloading/killed module unwinds promptly even under worker saturation or without a periodic ticker.
    pub fn promote_urgent(&self, group: &Group) {
        group.urgent_stop.store(true, Ordering::SeqCst);
        group.vr.store(0, Ordering::Release);
        let gid = group.id;
        let mut moved: Vec<R> = Vec::new();
        {
            let mut q = self.0.mod_q.0.lock();
            if !q.heap.is_empty() {
                let mut kept = BinaryHeap::with_capacity(q.heap.len());
                while let Some(e) = q.heap.pop() {
                    if e.r.metadata().group.as_deref().is_some_and(|g| g.id == gid) {
                        moved.push(e.r);
                    } else {
                        kept.push(e);
                    }
                }
                q.heap = kept;
            }
            if !q.fifo.is_empty() {
                let mut kept = VecDeque::with_capacity(q.fifo.len());
                while let Some(r) = q.fifo.pop_front() {
                    if r.metadata().group.as_deref().is_some_and(|g| g.id == gid) {
                        moved.push(r);
                    } else {
                        kept.push_back(r);
                    }
                }
                q.fifo = kept;
            }
            self.0
                .heap_view
                .0
                .heap_min
                .store(q.heap.peek().map(|e| e.key).unwrap_or(u64::MAX), Ordering::Release);
            self.0
                .heap_view
                .0
                .shared_len
                .store(q.heap.len() + q.fifo.len(), Ordering::Release);
        }
        for s in &self.0.slots {
            if s.slot_len.load(Ordering::Acquire) == 0 {
                continue;
            }
            let mut l = s.local.lock();
            let mut kept = VecDeque::with_capacity(l.len());
            while let Some((k, r)) = l.pop_front() {
                if r.metadata().group.as_deref().is_some_and(|g| g.id == gid) {
                    moved.push(r);
                } else {
                    kept.push_back((k, r));
                }
            }
            *l = kept;
            s.slot_len.store(l.len(), Ordering::Release);
            s.local_min
                .store(l.iter().map(|x| x.0).min().unwrap_or(u64::MAX), Ordering::Release);
        }
        for &mi in &self.0.module {
            let Some(wk) = self.0.workers.get(mi) else {
                continue;
            };
            if wk.len.0.load(Ordering::Acquire) == 0 {
                continue;
            }
            let mut l = wk.local.0.lock();
            let mut kept = VecDeque::with_capacity(l.len());
            while let Some(r) = l.pop_front() {
                if r.metadata().group.as_deref().is_some_and(|g| g.id == gid) {
                    moved.push(r);
                } else {
                    kept.push_back(r);
                }
            }
            *l = kept;
            wk.len.0.store(l.len(), Ordering::Release);
        }
        // One worker for each: nobody else wakes for those that lie behind the first. At least one: a task of the group may
        // be on its way.
        let wanted = moved.len().max(1);
        if !moved.is_empty() {
            let mut uq = self.0.urgent_q.0.lock();
            for r in moved {
                uq.push_back(r);
            }
            self.0.urgent_len.0.store(uq.len(), Ordering::Release);
        }
        let all_woken = (0..wanted).all(|_| self.0.unpark_one(&self.0.module));
        if !all_woken {
            self.0.preempt_busy_module_workers();
        }
    }
    pub fn spawn(
        &self,
        class: Class,
        group: Option<Arc<Group>>,
        f: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), SpawnError> {
        if let Some(r) = self.place(class, group, f)? {
            r.schedule();
        }
        Ok(())
    }
    /// Make the task, for the caller to schedule. `None`: another executor has it. From here on it counts, and the scheduler
    /// does not end while it is in nobody's queue ([`Inner::wind_down`]).
    fn place(
        &self,
        class: Class,
        group: Option<Arc<Group>>,
        f: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Option<R>, SpawnError> {
        // Nothing is placed on a scheduler that has shut down.
        let shut_down = || {
            SpawnError::Refused(SpawnRefused {
                reason: "the scheduler has shut down; nothing more can run on it".into(),
            })
        };
        if self.0.stop.0.load(Ordering::Acquire) {
            return Err(shut_down());
        }
        // Long work with no long-work pool runs where native work runs (same behaviour, less
        // protection). Decided before the external executor check, so long work with no pool goes
        // to the external executor instead of being refused.
        let class = if class == Class::Long && self.0.long.is_empty() {
            Class::Native
        } else {
            class
        };
        let f = DropCaught(std::mem::ManuallyDrop::new(f));
        // External native executor: native tasks go to it as they are.
        if class == Class::Native
            && let Some(ext) = &self.0.cfg.native_cfg.external
        {
            self.0.live_tasks.0.fetch_add(1, Ordering::AcqRel);
            self.0.elsewhere.0.fetch_add(1, Ordering::AcqRel);
            let guard = LiveTaskGuard {
                inner: self.0.clone(),
                place: None,
            };
            return ext
                .spawn(Box::pin(async move {
                    let _g = guard;
                    f.await;
                }))
                .map(|()| None)
                .map_err(SpawnError::Refused);
        }
        let has_workers = match class {
            Class::Native => !self.0.native.is_empty(),
            Class::Module => !self.0.module.is_empty(),
            Class::Main => self.0.main.is_some(),
            Class::Long => !self.0.long.is_empty(),
        };
        if !has_workers {
            return Err(SpawnError::NoWorkers(class));
        }
        let home = self.0.next.0.fetch_add(1, Ordering::Relaxed);
        let weak = Arc::downgrade(&self.0);
        let place = if class == Class::Main && self.0.cfg.main_external {
            None
        } else {
            Some((home, self.0.live.enter(home).ok_or_else(shut_down)?))
        };
        self.0.live_tasks.0.fetch_add(1, Ordering::AcqRel);
        if place.is_none() {
            self.0.elsewhere.0.fetch_add(1, Ordering::AcqRel);
        }
        let guard = LiveTaskGuard {
            inner: self.0.clone(),
            place,
        };
        let (r, t) = async_task::Builder::new()
            .metadata(Meta {
                class,
                group,
                home: AtomicUsize::new(home),
            })
            .spawn(
                move |_: &Meta| async move {
                    let _g = guard;
                    f.await;
                },
                move |r: R| {
                    if let Some(i) = weak.upgrade() {
                        i.schedule(r)
                    }
                },
            );
        t.detach();
        if place.is_some_and(|(n, at)| !self.0.live.put(n, at, r.waker())) {
            return Err(shut_down());
        }
        Ok(Some(r))
    }
    /// A module driver: its own group, on the module workers.
    pub fn spawn_module(
        &self,
        name: &str,
        f: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Arc<Group>, SpawnError> {
        self.spawn_module_with_target(name, 0, f)
    }
    /// A module driver with an explicit per-victim preemption target ID (0 = engine-wide hooks).
    pub fn spawn_module_with_target(
        &self,
        name: &str,
        preempt_target: u32,
        f: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Arc<Group>, SpawnError> {
        let g = self.group(name);
        g.set_preempt_target(preempt_target);
        self.spawn(Class::Module, Some(g.clone()), f)?;
        Ok(g)
    }
    /// Fraction of time each module worker spent running tasks since start.
    pub fn module_busy_ns(&self) -> Vec<u64> {
        self.0
            .module
            .iter()
            .filter_map(|&i| self.0.workers.get(i).map(|w| w.hot.busy_ns.load(Ordering::Relaxed)))
            .collect()
    }

    /// Register the OS event-loop wakeup callback for `main_external = true`.
    /// If `Class::Main` tasks are already queued, fires once immediately.
    pub fn set_main_wake(&self, f: Arc<dyn Fn() + Send + Sync>) -> Result<(), SpawnError> {
        if !(self.0.cfg.main && self.0.cfg.main_external) {
            return Err(SpawnError::MainNotExternal);
        }
        let _ = self.0.main_wake.set(f);
        if self.0.main_len.0.load(Ordering::Acquire) > 0
            && !self.0.main_wake_armed.0.swap(true, Ordering::SeqCst)
            && let Some(cb) = self.0.main_wake.get()
        {
            cb();
        }
        Ok(())
    }

    /// Number of queued `Class::Main` tasks currently waiting to be pumped.
    pub fn main_pending(&self) -> usize {
        self.0.main_len.0.load(Ordering::Acquire)
    }

    /// Thread ID of the OS thread pumping `Class::Main` (set on first `pump_main` call).
    pub fn main_thread_id(&self) -> Option<std::thread::ThreadId> {
        self.0.main_tid.get().copied()
    }

    /// Spawn a `!Send` future pinned to the OS main thread (`Class::Main` with `main_external = true`).
    /// Must be called from the same OS main thread that drives `pump_main` and `drain_main_on_shutdown`.
    pub fn spawn_main_local(&self, f: impl Future<Output = ()> + 'static) -> Result<(), SpawnError> {
        if !(self.0.cfg.main && self.0.cfg.main_external) {
            return Err(SpawnError::MainNotExternal);
        }
        let tid = *self.0.main_tid.get_or_init(|| std::thread::current().id());
        if tid != std::thread::current().id() {
            return Err(SpawnError::WrongMainThread);
        }
        let home = self.0.next.0.fetch_add(1, Ordering::Relaxed);
        let weak = Arc::downgrade(&self.0);
        let (r, t) = async_task::Builder::new()
            .metadata(Meta {
                class: Class::Main,
                group: None,
                home: AtomicUsize::new(home),
            })
            .spawn_local(
                move |_: &Meta| f,
                move |r: R| {
                    if let Some(i) = weak.upgrade() {
                        i.schedule(r)
                    }
                },
            );
        t.detach();
        r.schedule();
        Ok(())
    }

    /// Drive `Class::Main` tasks on the calling OS main thread up to `budget`.
    /// Always runs at least one ready task if any is queued, then stops once `budget` is reached.
    pub fn pump_main(&self, budget: Duration) -> MainPumpStats {
        let Some(main_idx) = self.0.main else {
            return MainPumpStats::default();
        };
        if !self.0.cfg.main_external {
            eprintln!("[funga-stroma-core::sched] pump_main refused: requires main_external=true");
            return MainPumpStats::default();
        }
        let cur_tid = std::thread::current().id();
        let expected_tid = *self.0.main_tid.get_or_init(|| cur_tid);
        if expected_tid != cur_tid {
            eprintln!("[funga-stroma-core::sched] pump_main refused: called from non-main thread");
            return MainPumpStats::default();
        }

        struct TlsGuard {
            prev_cur: (usize, u8, usize),
            prev_sched: *const Inner,
        }
        impl Drop for TlsGuard {
            fn drop(&mut self) {
                CUR.with(|c| c.set(self.prev_cur));
                CUR_SCHED.with(|s| s.set(self.prev_sched));
            }
        }
        let Some(w) = self.0.workers.get(main_idx) else {
            return MainPumpStats::default();
        };
        let _guard = TlsGuard {
            prev_cur: CUR.with(|c| c.replace((w.idx, 2, usize::MAX))),
            prev_sched: CUR_SCHED.with(|s| s.replace(Arc::as_ptr(&self.0))),
        };

        self.0.main_wake_armed.0.store(false, Ordering::SeqCst);
        let t0 = std::time::Instant::now();
        let mut tasks_run = 0usize;
        let mut hit_budget = false;
        loop {
            if tasks_run > 0 && t0.elapsed() >= budget {
                hit_budget = self.0.main_len.0.load(Ordering::Acquire) > 0;
                break;
            }
            let r = {
                let mut q = self.0.main_q.0.lock();
                let r = q.pop_front();
                if r.is_some() {
                    self.0.main_len.0.fetch_sub(1, Ordering::Release);
                }
                r
            };
            let Some(r) = r else { break };
            self.0.run_task(w, r);
            tasks_run += 1;
        }
        MainPumpStats {
            tasks_run,
            elapsed_ns: t0.elapsed().as_nanos() as u64,
            remaining: self.0.main_len.0.load(Ordering::Acquire),
            hit_budget,
        }
    }

    /// Drop any remaining `Class::Main` runnables on the main thread during shutdown
    /// so `!Send` `spawn_main_local` tasks are always dropped on their home thread.
    pub fn drain_main_on_shutdown(&self) {
        let drained: Vec<R> = {
            let mut q = self.0.main_q.0.lock();
            self.0.main_len.0.store(0, Ordering::Release);
            q.drain(..).collect()
        };
        drop(drained);
    }

    /// End the scheduler. Returns at once, on any thread: every worker finishes the poll it is in (a guest is asked to stop) and
    /// begins no other. Then the timer thread, as the last one, joins the workers, runs what [`Self::on_end`] was given, and
    /// drops every task there still is, with what it captured. [`Self::wait_ended`] waits for that.
    ///
    /// With `main_external` the main queue is the main thread's own ([`Self::drain_main_on_shutdown`]).
    pub fn shutdown(&self) {
        self.0.stop.0.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        for w in &self.0.workers {
            if let Some(t) = w.thread.get() {
                t.unpark();
            }
        }
        // With the lock: a timer thread that has just looked at the flag is asleep by the time it is told.
        drop(self.0.timers.heap.lock());
        self.0.timers.cv.notify_all();
    }
    /// Run `f` on the timer thread when the scheduler ends: no task runs any more, and none is dropped yet. Not run if it has ended already.
    pub fn on_end(&self, f: impl FnOnce() + Send + 'static) {
        self.0.on_end.lock().push(Box::new(f));
    }
    /// Whether every thread of the scheduler has ended.
    pub fn has_ended(&self) -> bool {
        *self.0.ended.lock()
    }
    /// Wait until every thread of the scheduler has ended and is joined; `false` if that takes longer than `limit`. On one of
    /// those threads the answer is `false` at once: it would wait for itself.
    pub fn wait_ended(&self, limit: Duration) -> bool {
        if CUR_SCHED.with(|s| std::ptr::eq(s.get(), Arc::as_ptr(&self.0))) {
            return false;
        }
        let until = std::time::Instant::now().checked_add(limit);
        {
            let mut ended = self.0.ended.lock();
            while !*ended {
                match until {
                    Some(t) => {
                        if self.0.ended_cv.wait_until(&mut ended, t).timed_out() && !*ended {
                            return false;
                        }
                    }
                    None => self.0.ended_cv.wait(&mut ended),
                }
            }
        }
        // Nothing but its return is left for it to do.
        let mut j = self.0.timer_join.lock();
        if let Some(j) = j.take() {
            let _ = j.join();
        }
        true
    }
    /// Names of the threads this scheduler started that are still running their loop (for leak checks).
    pub fn live_threads(&self) -> usize {
        self.0.live_threads.0.load(Ordering::Acquire)
    }
    /// Number of tasks spawned on this scheduler that have not yet finished or been dropped.
    pub fn live_task_count(&self) -> usize {
        self.0.live_tasks.0.load(Ordering::Acquire)
    }
    /// Current monotonic scheduler timestamp in nanoseconds since the process clock origin
    /// ([`crate::seam::process_clock_origin`], shared by every native runtime of the process).
    pub fn now_ns(&self) -> u64 {
        self.0.now_ns()
    }
}

impl Inner {
    fn now_ns(&self) -> u64 {
        self.base.elapsed().as_nanos() as u64
    }

    /// The end, on the timer thread, which is the last one: see [`Sched::shutdown`].
    fn wind_down(&self) {
        CUR_SCHED.with(|s| s.set(self as *const Inner));
        let workers = std::mem::take(&mut *self.worker_joins.lock());
        for h in workers {
            while !h.is_finished() {
                // Again and again: a guest may have begun to run just after it was asked.
                self.preempt_busy_module_workers();
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = h.join();
        }
        // Before any task is dropped: a guard among its captures may still ask something of the runtime, and must be told that
        // there is nobody, not wait.
        loop {
            let hooks = std::mem::take(&mut *self.on_end.lock());
            if hooks.is_empty() {
                break;
            }
            for f in hooks {
                drop_caught_with(f);
            }
        }
        if let Some(ext) = &self.cfg.native_cfg.external {
            ext.shutdown();
        }
        // A task that waits comes into a queue when it is woken. The drop of one may wake others.
        for w in self.live.close() {
            drop_caught_with(move || w.wake());
        }
        // One that another thread is just starting or waking counts as scheduled and lies in no queue yet: until all are gone.
        // (Not dropped by who schedules it: that thread may hold a lock that a capture's drop needs.)
        loop {
            let queued = self.take_queued();
            if !queued.is_empty() {
                continue;
            }
            if self.live_tasks.0.load(Ordering::Acquire) <= self.elsewhere.0.load(Ordering::Acquire) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        CUR_SCHED.with(|s| s.set(std::ptr::null()));
    }

    fn is_last_thread(&self) -> bool {
        CUR_SCHED.with(|s| std::ptr::eq(s.get(), self as *const Inner)) && CUR.with(|c| c.get().0 == usize::MAX)
    }

    fn take_queued(&self) -> Vec<R> {
        let mut out: Vec<R> = vec![];
        loop {
            match self.nq.injector.0.steal() {
                Steal::Success(r) => out.push(r),
                Steal::Retry => {}
                Steal::Empty => break,
            }
        }
        out.extend(self.nq.shared.iter().filter_map(|s| s.take_lifo()));
        out.extend(self.native_q.0.lock().drain(..));
        out.extend(self.nq.long_q.0.lock().drain(..));
        out.extend(self.urgent_q.0.lock().drain(..));
        {
            let mut q = self.mod_q.0.lock();
            out.extend(q.heap.drain().map(|e| e.r));
            out.extend(q.fifo.drain(..));
        }
        for s in &self.slots {
            out.extend(s.local.lock().drain(..).map(|(_, r)| r));
        }
        for w in &self.workers {
            out.extend(w.local.0.lock().drain(..));
        }
        // Tasks there may be bound to the main thread.
        if !self.cfg.main_external {
            out.extend(self.main_q.0.lock().drain(..));
        }
        out
    }
    /// Claim and wake one parked worker from `ids`. The `SeqCst` fence pairs with the worker's
    /// `parked.store(true, SeqCst); fence(SeqCst); has()` to prevent StoreLoad missed wakeups,
    /// and the CAS clears `parked` so concurrent/rapid wakes cannot double-unpark the same worker.
    fn unpark_one(&self, ids: &[usize]) -> bool {
        std::sync::atomic::fence(Ordering::SeqCst);
        for &i in ids {
            let Some(w) = self.workers.get(i) else { continue };
            if w.parked.0.load(Ordering::Acquire)
                && w.parked
                    .0
                    .compare_exchange(true, false, Ordering::SeqCst, Ordering::Relaxed)
                    .is_ok()
            {
                if let Some(t) = w.thread.get() {
                    t.unpark();
                }
                return true;
            }
        }
        false
    }
    /// A worker that was `parked` is up again, whoever or whatever woke it, and looks for work next.
    ///
    /// It has to be a swap. With a plain store the reads that follow may be done before others see the store, and then a
    /// wake is lost: (1) an idle worker's time to look is over, and it reads that the shared queue is empty; (2) somebody
    /// pushes there, still sees it `parked`, claims it and unparks it; (3) it steals something long from a busy worker's own
    /// queue, and the unpark is used up; (4) the workers that sleep on are not woken, and what was pushed waits for a busy
    /// one. With the swap, either it comes after the claim, and then what was pushed before the claim is seen; or before,
    /// and then the claim fails and [`Self::unpark_one`] goes on to the next.
    fn risen(&self, w: &Worker) {
        w.parked.0.swap(false, Ordering::SeqCst);
    }
    #[inline(always)]
    fn me(&self) -> Option<(usize, Class, usize)> {
        let on_me = CUR_SCHED.with(|s| std::ptr::eq(s.get(), self as *const Inner));
        if !on_me {
            return None;
        }
        CUR.with(|c| {
            let (w, k, sl) = c.get();
            if w != usize::MAX {
                Some((
                    w,
                    match k {
                        0 => Class::Native,
                        1 => Class::Module,
                        _ => Class::Main,
                    },
                    sl,
                ))
            } else {
                None
            }
        })
    }
    #[inline(always)]
    fn note_wake_cross(&self, me_idx: Option<usize>) {
        if let Some(w) = me_idx.and_then(|idx| self.workers.get(idx)) {
            WorkerHot::inc(&w.hot.wakes_cross);
        } else {
            self.ext_stats.wakes_cross.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn schedule(&self, r: R) {
        match r.metadata().class {
            Class::Native => self.schedule_native(r),
            Class::Long => {
                self.nq.long_q.0.lock().push_back(r);
                self.nq.long_len.0.fetch_add(1, Ordering::Release);
                self.unpark_one(&self.long);
            }
            Class::Main => {
                self.main_q.0.lock().push_back(r);
                self.main_len.0.fetch_add(1, Ordering::SeqCst);
                if self.cfg.main_external {
                    if !self.main_wake_armed.0.swap(true, Ordering::SeqCst)
                        && let Some(cb) = self.main_wake.get()
                    {
                        cb();
                    }
                } else if let Some(i) = self.main
                    && let Some(wk) = self.workers.get(i)
                    && let Some(t) = wk.thread.get()
                {
                    t.unpark();
                }
            }
            Class::Module => self.schedule_module(r),
        }
    }

    // Native execution

    fn schedule_native(&self, r: R) {
        let nc = &self.cfg.native_cfg;
        // Global mode without wake affinity: one shared queue, wake one parked worker.
        if !nc.lifo && nc.queue != NativeQueue::Steal {
            return self.push_global(r);
        }
        let mine = self
            .me()
            .filter(|(_, c, _)| *c == Class::Native)
            .and_then(|(w, _, _)| self.workers.get(w))
            .map(|w| w.npos);
        let yielded = RUNNING.with(|rn| std::ptr::eq(rn.get().0, r.metadata()));
        let capped = LIFO_RUN.with(|c| c.get()) >= MAX_LIFO_POLLS;
        let affine = nc.lifo && !yielded && !capped;
        if nc.queue == NativeQueue::Steal {
            let dq = NLOCAL.with(|c| c.get());
            match mine {
                Some(pos) if !dq.is_null() => {
                    // SAFETY: `NLOCAL` points at this worker's own deque for as long as its loop runs,
                    // and `mine` says this thread is that worker, inside its loop.
                    let dq = unsafe { &*dq };
                    // Use the locality slot only when this worker has nothing else queued; an
                    // unconditional slot lets hot pairs jump queued work and hurts tail latency.
                    if affine
                        && dq.is_empty()
                        && let Some(sh) = self.nq.shared.get(pos)
                        && !sh.has_lifo()
                    {
                        match sh.put_lifo(r) {
                            // Someone must be awake to take it if this poll runs long (the
                            // idle-neighbour rule): a woken worker that finds nothing else takes
                            // the slot only on its last look before sleeping, by which time a
                            // short poll has already run it here.
                            None => {
                                self.notify_parked();
                                return;
                            }
                            Some(prev) => {
                                dq.push(prev);
                                self.notify_parked();
                                return;
                            }
                        }
                    }
                    dq.push(r);
                    // With wake affinity, a yield or a capped slot goes to the back of this worker's
                    // own queue so others queued here get a turn; it needs no helper (waking one
                    // makes the pair bounce). Real backlog still wakes a helper when the next poll
                    // starts. Without affinity, wake a helper.
                    if !(nc.lifo && (yielded || capped)) {
                        self.notify_parked();
                    }
                }
                _ => {
                    self.nq.injector.0.push(r);
                    self.notify_parked();
                }
            }
            return;
        }
        // Shared queue with wake affinity.
        if affine
            && let Some(pos) = mine
            && let Some(sh) = self.nq.shared.get(pos)
        {
            match sh.put_lifo(r) {
                None => {}
                Some(prev) => self.push_global(prev),
            }
            return;
        }
        self.push_global(r);
    }

    fn push_global(&self, r: R) {
        self.native_q.0.lock().push_back(r);
        self.native_len.0.fetch_add(1, Ordering::Release);
        self.unpark_one(&self.native);
    }

    fn pop_global(&self) -> Option<R> {
        if self.native_len.0.load(Ordering::Acquire) == 0 {
            return None;
        }
        let r = self.native_q.0.lock().pop_front();
        if r.is_some() {
            self.native_len.0.fetch_sub(1, Ordering::Release);
        }
        r
    }

    /// Run one native poll. Native workers keep no per-poll time accounting by default: the module
    /// pool's fairness and preemption read it, nothing reads it for native workers, and it costs
    /// two clock reads per poll. The poll count is kept.
    fn run_native(&self, w: &Worker, r: R) {
        if self.cfg.native_cfg.stats {
            return self.run_task(w, r);
        }
        struct RunningGuard;
        impl Drop for RunningGuard {
            fn drop(&mut self) {
                RUNNING.with(|rn| rn.set((std::ptr::null(), 0)));
            }
        }
        RUNNING.with(|rn| rn.set((r.metadata() as *const Meta, 0)));
        let _running = RunningGuard;
        r.run();
        WorkerHot::inc(&w.hot.polls);
    }

    fn note_lifo(w: &Worker, from_lifo: bool) {
        LIFO_RUN.with(|c| c.set(if from_lifo { c.get().saturating_add(1) } else { 0 }));
        if from_lifo {
            WorkerHot::inc(&w.hot.lifo_runs);
        }
    }

    /// Wake one sleeping native worker if nobody is searching and someone sleeps (Steal mode).
    fn notify_parked(&self) {
        let idle = &self.nq.idle.0;
        std::sync::atomic::fence(Ordering::SeqCst);
        if !idle.should_wake(idle.state.load(Ordering::SeqCst)) {
            return;
        }
        let pos = {
            let mut sl = idle.sleepers.lock();
            if !idle.should_wake(idle.state.load(Ordering::SeqCst)) {
                return;
            }
            let Some(pos) = sl.pop() else { return };
            // The woken worker starts out unparked and searching.
            idle.state.fetch_add(UNPARK_ONE | 1, Ordering::SeqCst);
            pos
        };
        if let Some(t) = self
            .native
            .get(pos)
            .and_then(|&i| self.workers.get(i))
            .and_then(|w| w.thread.get())
        {
            t.unpark();
        }
    }

    fn try_search(&self) -> bool {
        let idle = &self.nq.idle.0;
        let st = idle.state.load(Ordering::SeqCst);
        if 2 * Idle::searching(st) >= idle.n {
            return false;
        }
        idle.state.fetch_add(1, Ordering::SeqCst);
        true
    }

    fn stop_search(&self) {
        let prev = self.nq.idle.0.state.fetch_sub(1, Ordering::SeqCst);
        // The last searcher found work: let another worker look for more.
        if Idle::searching(prev) == 1 {
            self.notify_parked();
        }
    }

    /// Work an idle worker could take right now: the injector, any worker's queue, or any
    /// worker's locality slot (the idle-neighbour rule lets an idle worker take that too). It
    /// reports nothing an idle worker cannot take, so a worker that sees work and stays awake
    /// always finds it rather than spinning on slots it is not allowed to take.
    fn native_work_pending(&self) -> bool {
        !self.nq.injector.0.is_empty()
            || self
                .nq
                .shared
                .iter()
                .any(|sh| sh.has_lifo() || sh.stealer.as_ref().is_some_and(|st| !st.is_empty()))
    }

    fn steal_injector(&self, dq: &Deque<R>) -> Option<R> {
        loop {
            match self.nq.injector.0.steal_batch_and_pop(dq) {
                Steal::Success(r) => return Some(r),
                Steal::Empty => return None,
                Steal::Retry => std::hint::spin_loop(),
            }
        }
    }

    /// Steal from a random neighbour's queue. With `idle`, also take a neighbour's locality slot
    /// (the idle-neighbour rule): a worker that has nothing else to do may take work held back for
    /// locality. A worker that is merely searching does not, since that task is about to run on a
    /// warm core and taking it would make a pair bounce between workers.
    fn steal_others(&self, pos: usize, dq: &Deque<R>, rng: &mut u64, idle: bool) -> Option<R> {
        let n = self.nq.shared.len();
        if n < 2 {
            return None;
        }
        *rng ^= *rng << 13;
        *rng ^= *rng >> 7;
        *rng ^= *rng << 17;
        let start = (*rng % n as u64) as usize;
        for k in 0..n {
            let v = (start + k) % n;
            if v == pos {
                continue;
            }
            let Some(sh) = self.nq.shared.get(v) else { continue };
            if let Some(st) = &sh.stealer {
                loop {
                    match st.steal_batch_and_pop(dq) {
                        Steal::Success(r) => return Some(r),
                        Steal::Empty => break,
                        Steal::Retry => std::hint::spin_loop(),
                    }
                }
            }
        }
        if idle {
            for k in 0..n {
                let v = (start + k) % n;
                if v == pos {
                    continue;
                }
                if let Some(r) = self.nq.shared.get(v).and_then(|sh| sh.take_lifo()) {
                    return Some(r);
                }
            }
        }
        None
    }

    /// Take queued work from a worker that finished no poll since this worker's last check.
    fn steal_stuck(&self, pos: usize, dq: &Deque<R>, seen: &mut [u64]) -> Option<R> {
        let mut got = None;
        for (v, (sh, last)) in self.nq.shared.iter().zip(seen.iter_mut()).enumerate() {
            let p = sh.progress.load(Ordering::Relaxed);
            let stuck = p == *last;
            *last = p;
            if v == pos || !stuck || got.is_some() {
                continue;
            }
            if let Some(st) = &sh.stealer {
                loop {
                    match st.steal_batch_and_pop(dq) {
                        Steal::Success(r) => {
                            got = Some(r);
                            break;
                        }
                        Steal::Empty => break,
                        Steal::Retry => std::hint::spin_loop(),
                    }
                }
            }
            if got.is_none() {
                got = sh.take_lifo();
            }
        }
        got
    }

    /// The native worker loop: a queue per worker, an injector for wakes from outside, stealing,
    /// the stuck-worker test, and the idle-neighbour rule. Idle workers sleep (`park` with no
    /// timeout); they never spin.
    ///
    /// The stuck-worker test counts this worker's own finished polls, never loop turns: every
    /// `GLOBAL_INTERVAL` polls it finishes, it takes queued work from any neighbour that finished
    /// none since the last check (a count relative to the observer, with no time constant).
    /// When the neighbours are idle they finish nothing and observe nothing; then the
    /// idle-neighbour rule applies instead: an idle worker takes anything queued, and a worker
    /// about to run a poll with work queued behind it first wakes a sleeper to take it.
    fn native_steal_loop(&self, w: &Worker, dq: &Deque<R>) {
        NLOCAL.with(|c| c.set(dq as *const Deque<R>));
        let pos = w.npos;
        let lifo = self.cfg.native_cfg.lifo;
        let idle = &self.nq.idle.0;
        let mut searching = false;
        let mut rescue = false;
        let mut polls_since_check: u32 = 0;
        let mut rng: u64 = (pos as u64).wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let stuck_check = self.cfg.native_cfg.steal_stuck;
        let mut seen: Vec<u64> = vec![u64::MAX; self.nq.shared.len()];
        while !self.stop.0.load(Ordering::Relaxed) {
            let sh = self.nq.shared.get(pos);
            let mut from_lifo = false;
            let periodic = polls_since_check >= GLOBAL_INTERVAL;
            let mut task = None;
            if periodic {
                polls_since_check = 0;
                task = self.steal_injector(dq);
                if task.is_none()
                    && stuck_check
                    && let Some(r) = self.steal_stuck(pos, dq, &mut seen)
                {
                    WorkerHot::inc(&w.hot.steals);
                    task = Some(r);
                }
            }
            if task.is_none()
                && lifo
                && let Some(r) = sh.and_then(|s| s.take_lifo())
            {
                from_lifo = true;
                task = Some(r);
            }
            if task.is_none() {
                task = dq.pop();
            }
            if task.is_none() {
                task = self.steal_injector(dq);
            }
            if task.is_none() {
                if !searching {
                    searching = self.try_search();
                }
                if (searching || rescue)
                    && let Some(r) = self.steal_others(pos, dq, &mut rng, rescue)
                {
                    WorkerHot::inc(&w.hot.steals);
                    task = Some(r);
                }
            }
            rescue = false;
            if let Some(r) = task {
                if searching {
                    searching = false;
                    self.stop_search();
                }
                Self::note_lifo(w, from_lifo);
                // Work is waiting behind this poll: if the poll runs long, someone must be free to take it.
                if !dq.is_empty() || !self.nq.injector.0.is_empty() || sh.is_some_and(|s| s.has_lifo()) {
                    self.notify_parked();
                }
                self.run_native(w, r);
                if let Some(s) = sh {
                    s.progress
                        .store(s.progress.load(Ordering::Relaxed).wrapping_add(1), Ordering::Relaxed);
                }
                polls_since_check = polls_since_check.saturating_add(1);
                continue;
            }
            // Sleep. Every worker about to sleep re-checks every queue first (with the
            // idle-neighbour rule, so what it sees it can take), so a wake is never lost and a
            // task is never stranded behind a worker that is busy in one long poll.
            let last = {
                let mut sl = idle.sleepers.lock();
                let prev = idle
                    .state
                    .fetch_sub(UNPARK_ONE + usize::from(searching), Ordering::SeqCst);
                sl.push(pos);
                searching && Idle::searching(prev) == 1
            };
            searching = false;
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.native_work_pending() {
                // Take ourselves off the sleepers list and look again, as an idle worker.
                let mut sl = idle.sleepers.lock();
                if let Some(i) = sl.iter().position(|&p| p == pos) {
                    sl.swap_remove(i);
                    idle.state.fetch_add(UNPARK_ONE, Ordering::SeqCst);
                    drop(sl);
                    rescue = true;
                    continue;
                }
                // Someone already woke us: carry on as a woken (searching) worker.
                drop(sl);
                searching = true;
                continue;
            }
            let _ = last;
            WorkerHot::inc(&w.hot.parks);
            loop {
                if self.stop.0.load(Ordering::Acquire) {
                    break;
                }
                if !idle.sleepers.lock().contains(&pos) {
                    searching = true;
                    break;
                }
                std::thread::park();
            }
        }
        NLOCAL.with(|c| c.set(std::ptr::null()));
        // Dropped with all others, by the last thread ([`Self::wind_down`]).
        while let Some(r) = dq.pop() {
            self.nq.injector.0.push(r);
        }
    }

    /// Long-work pool loop. Parks without a timeout: the flag-fence-recheck protocol shared with
    /// `unpark_one` cannot lose a wake.
    fn long_loop(&self, w: &Worker) {
        while !self.stop.0.load(Ordering::Relaxed) {
            let r = if self.nq.long_len.0.load(Ordering::Acquire) > 0 {
                let r = self.nq.long_q.0.lock().pop_front();
                if r.is_some() {
                    self.nq.long_len.0.fetch_sub(1, Ordering::Release);
                }
                r
            } else {
                None
            };
            if let Some(r) = r {
                self.run_task(w, r);
                continue;
            }
            w.parked.0.store(true, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            if self.nq.long_len.0.load(Ordering::Acquire) == 0 && !self.stop.0.load(Ordering::Acquire) {
                std::thread::park();
            }
            self.risen(w);
        }
    }

    fn schedule_module(&self, r: R) {
        if r.metadata()
            .group
            .as_deref()
            .is_some_and(|g| g.urgent_stop.load(Ordering::Acquire))
        {
            {
                let mut uq = self.urgent_q.0.lock();
                uq.push_back(r);
                self.urgent_len.0.store(uq.len(), Ordering::Release);
            }
            let woke_idle = self.unpark_one(&self.module);
            if !woke_idle {
                self.preempt_busy_module_workers();
            }
            return;
        }
        let yielded = RUNNING.with(|rn| std::ptr::eq(rn.get().0, r.metadata()));
        let me_all = self.me();
        let me_idx = me_all.map(|(w, _, _)| w);
        let me_mod = me_all.filter(|(_, c, _)| *c == Class::Module).map(|(w, _, sl)| (w, sl));
        let now = self.now_ns();
        // Borrow `&Group` instead of cloning `Arc<Group>` on every wake (no refcount bounce).
        if !yielded && let Some(g) = r.metadata().group.as_deref() {
            g.enq_at.store(now, Ordering::Relaxed);
            g.wakes.fetch_add(1, Ordering::Relaxed);
        }
        match self.cfg.policy {
            Policy::Fifo => {
                let me = me_mod.map(|(w, _)| w);
                let target = match me {
                    Some(w) if self.cfg.affinity => {
                        r.metadata().home.store(w, Ordering::Relaxed);
                        Some(w)
                    }
                    _ if !self.module.is_empty() => self
                        .module
                        .get(r.metadata().home.load(Ordering::Relaxed) % self.module.len())
                        .copied(),
                    _ => None,
                };
                let Some(target) = target else { return };
                let Some(wk) = self.workers.get(target) else { return };
                if Some(target) == me {
                    WorkerHot::inc(&wk.hot.wakes_local);
                } else {
                    self.note_wake_cross(me_idx);
                }
                wk.local.0.lock().push_back(r);
                wk.len.0.fetch_add(1, Ordering::Release);
                std::sync::atomic::fence(Ordering::SeqCst);
                if wk.parked.0.load(Ordering::Acquire)
                    && wk
                        .parked
                        .0
                        .compare_exchange(true, false, Ordering::SeqCst, Ordering::Relaxed)
                        .is_ok()
                    && let Some(t) = wk.thread.get()
                {
                    t.unpark();
                } else {
                    self.post_lookout();
                }
            }
            Policy::Vrt => {
                let key = match r.metadata().group.as_deref() {
                    Some(g) if !yielded => {
                        // Bounded sleeper credit: never further behind than min_vr - wake_credit.
                        let floor = self
                            .min_vr
                            .0
                            .load(Ordering::Relaxed)
                            .saturating_sub(self.cfg.wake_credit_ns);
                        let v = g.vr.load(Ordering::Relaxed).max(floor);
                        g.vr.store(v, Ordering::Relaxed);
                        v
                    }
                    // A yield is scheduled from inside its own run, before the run is charged: add it.
                    Some(g) => {
                        g.vr.load(Ordering::Relaxed)
                            + RUNNING.with(|rn| now.saturating_sub(rn.get().1)) * 1024
                                / g.weight.load(Ordering::Relaxed).max(1) as u64
                    }
                    None => self.min_vr.0.load(Ordering::Relaxed),
                };
                // Affinity when it does not fight fairness: keep it on this worker unless it is more
                // than `granularity` ahead of the least-run waiting module elsewhere.
                let top = self.heap_view.0.heap_min.load(Ordering::Acquire);
                let not_behind = top == u64::MAX || key <= top.saturating_add(self.cfg.granularity_ns);
                if self.cfg.affinity
                    && not_behind
                    && let Some((w, sl)) = me_mod
                    && self
                        .slots
                        .get(sl)
                        .is_some_and(|s| s.slot_len.load(Ordering::Acquire) < LOCAL_MAX)
                {
                    self.push_local(sl, key, r);
                    self.post_lookout();
                    if let Some(wk) = self.workers.get(w) {
                        WorkerHot::inc(&wk.hot.wakes_local);
                    }
                    return;
                }
                {
                    let mut q = self.mod_q.0.lock();
                    let seq = q.seq;
                    q.seq = seq.wrapping_add(1);
                    q.heap.push(HeapE { key, seq, r });
                    self.heap_view
                        .0
                        .heap_min
                        .store(q.heap.peek().map(|e| e.key).unwrap_or(u64::MAX), Ordering::Release);
                    self.heap_view.0.shared_len.store(q.heap.len(), Ordering::Release);
                }
                self.note_wake_cross(me_idx);
                let woke_idle = self.unpark_one(&self.module);
                // Publish into `mod_q` and update `heap_min`/`shared_len` before bumping epochs so
                // any running guest that hits `should_yield()` immediately sees the waking module.
                if self.cfg.wake_preempt && !yielded && !woke_idle {
                    self.maybe_preempt(now, key);
                }
            }
            Policy::Drr => {
                let front = {
                    let g = r.metadata().group.as_deref();
                    if let Some(g) = g
                        && !yielded
                    {
                        g.deficit.store(0, Ordering::Relaxed);
                    }
                    yielded
                        && g.is_some_and(|g| {
                            g.deficit.load(Ordering::Relaxed) - RUNNING.with(|rn| now.saturating_sub(rn.get().1)) as i64
                                > 0
                        })
                };
                // Affinity only while nobody waits in the round robin.
                if self.cfg.affinity
                    && let Some((w, sl)) = me_mod
                    && self
                        .slots
                        .get(sl)
                        .is_some_and(|s| s.slot_len.load(Ordering::Acquire) < LOCAL_MAX)
                    && self.heap_view.0.shared_len.load(Ordering::Acquire) == 0
                {
                    self.push_local(sl, 0, r);
                    self.post_lookout();
                    if let Some(wk) = self.workers.get(w) {
                        WorkerHot::inc(&wk.hot.wakes_local);
                    }
                    return;
                }
                {
                    let mut q = self.mod_q.0.lock();
                    if front {
                        q.fifo.push_front(r);
                    } else {
                        q.fifo.push_back(r);
                    }
                    self.heap_view.0.shared_len.store(q.fifo.len(), Ordering::Release);
                }
                self.note_wake_cross(me_idx);
                self.unpark_one(&self.module);
            }
        }
    }
    /// Immediately bump the epoch of every currently running module worker (and any global
    /// preempt hooks) so busy spinning modules hit `on_tick` -> `should_yield()` within microseconds
    /// when an urgent teardown task is waiting.
    fn preempt_busy_module_workers(&self) {
        let mut bumped_any_target = false;
        let ts = self.preempt_targets.read();
        for sl in &self.slots {
            let tid = sl.run_preempt.load(Ordering::Acquire);
            if tid > 0
                && let Some((_, f)) = ts.get((tid - 1) as usize)
            {
                self.ext_stats.preempts.0.fetch_add(1, Ordering::Relaxed);
                f();
                bumped_any_target = true;
            }
        }
        drop(ts);
        let hooks = self.preempt_hooks.read();
        if !hooks.is_empty() || !bumped_any_target {
            for (_, f) in hooks.iter() {
                self.ext_stats.preempts.0.fetch_add(1, Ordering::Relaxed);
                f();
            }
        }
    }

    /// All module workers busy: bump only the single running victim furthest ahead in vruntime,
    /// skipping any worker already targeted for its current poll (`preempted_rs == rs`) and
    /// preferring actively on-CPU workers (`now - last_active_ns <= 1.5 ms`) over OS-descheduled ones.
    fn maybe_preempt(&self, now: u64, key: u64) {
        if self
            .module
            .iter()
            .any(|&i| self.workers.get(i).is_some_and(|w| w.parked.0.load(Ordering::Acquire)))
        {
            return;
        }
        let gap = 2 * self.cfg.granularity_ns;
        let thresh = key.saturating_add(gap);
        // (slot_idx, fresh_on_cpu, proj_vr, target_id, run_start)
        let mut best: Option<(usize, bool, u64, u32, u64)> = None;
        for (i, sl) in self.slots.iter().enumerate() {
            let v = sl.run_vr.load(Ordering::Acquire);
            if v == u64::MAX {
                continue;
            }
            let Some(&mi) = self.module.get(i) else { continue };
            let Some(wk) = self.workers.get(mi) else { continue };
            let rs = wk.hot.run_start.load(Ordering::Acquire);
            if rs == 0 {
                continue;
            }
            let wt = sl.run_weight.load(Ordering::Relaxed).max(1) as u64;
            let proj = v.saturating_add(now.saturating_sub(rs) * 1024 / wt);
            if proj <= thresh {
                continue;
            }
            let tid = sl.run_preempt.load(Ordering::Relaxed);
            if tid > 0 && sl.preempted_rs.load(Ordering::Acquire) == rs {
                continue;
            }
            let fresh = now.saturating_sub(sl.last_active_ns.load(Ordering::Relaxed)) <= 1_500_000;
            if best.is_none_or(|b| (fresh, proj) > (b.1, b.2)) {
                best = Some((i, fresh, proj, tid, rs));
            }
        }
        let Some((best_i, _, _, tid, rs)) = best else { return };
        if tid > 0 {
            let Some(sl) = self.slots.get(best_i) else { return };
            if sl.preempted_rs.swap(rs, Ordering::AcqRel) == rs {
                return;
            }
            self.ext_stats.preempts.0.fetch_add(1, Ordering::Relaxed);
            let ts = self.preempt_targets.read();
            if let Some((_, f)) = ts.get((tid - 1) as usize) {
                f();
            }
        } else {
            // Engine-wide fallback for tests using `add_preempt_hook`.
            let glast = self.last_preempt.0.load(Ordering::Relaxed);
            if now.saturating_sub(glast) < 10_000
                || self
                    .last_preempt
                    .0
                    .compare_exchange(glast, now, Ordering::AcqRel, Ordering::Relaxed)
                    .is_err()
            {
                return;
            }
            self.ext_stats.preempts.0.fetch_add(1, Ordering::Relaxed);
            for (_, f) in self.preempt_hooks.read().iter() {
                f();
            }
        }
    }
    fn push_local(&self, sl: usize, key: u64, r: R) {
        let Some(s) = self.slots.get(sl) else { return };
        let mut l = s.local.lock();
        l.push_back((key, r));
        s.slot_len.store(l.len(), Ordering::Release);
        s.local_min
            .store(l.iter().map(|x| x.0).min().unwrap_or(u64::MAX), Ordering::Release);
    }
    fn pop_local(&self, sl: usize, back: bool) -> Option<(u64, R)> {
        let s = self.slots.get(sl)?;
        let mut l = s.local.lock();
        let x = if back { l.pop_back() } else { l.pop_front() };
        s.slot_len.store(l.len(), Ordering::Release);
        s.local_min
            .store(l.iter().map(|x| x.0).min().unwrap_or(u64::MAX), Ordering::Release);
        x
    }
    fn pop_shared(&self) -> Option<(u64, R)> {
        if self.heap_view.0.shared_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut q = self.mod_q.0.lock();
        let x = match self.cfg.policy {
            Policy::Vrt => q.heap.pop().map(|e| (e.key, e.r)),
            _ => q.fifo.pop_front().map(|r| (0, r)),
        };
        self.heap_view
            .0
            .heap_min
            .store(q.heap.peek().map(|e| e.key).unwrap_or(u64::MAX), Ordering::Release);
        self.heap_view
            .0
            .shared_len
            .store(q.heap.len() + q.fifo.len(), Ordering::Release);
        x
    }

    fn pick_module(&self, w: &Worker) -> Option<R> {
        if self.urgent_len.0.load(Ordering::Acquire) > 0 {
            let popped = {
                let mut uq = self.urgent_q.0.lock();
                let x = uq.pop_front();
                self.urgent_len.0.store(uq.len(), Ordering::Release);
                x
            };
            if let Some(r) = popped {
                return Some(r);
            }
        }
        match self.cfg.policy {
            Policy::Fifo => {
                if w.len.0.load(Ordering::Acquire) > 0
                    && let Some(r) = w.local.0.lock().pop_front()
                {
                    w.len.0.fetch_sub(1, Ordering::Release);
                    return Some(r);
                }
                for &v in &self.module {
                    if v == w.idx {
                        continue;
                    }
                    let Some(o) = self.workers.get(v) else { continue };
                    let len = o.len.0.load(Ordering::Acquire);
                    if len == 0 {
                        continue;
                    }
                    let rs = o.hot.run_start.load(Ordering::Acquire);
                    if !(len >= 4 || (rs != 0 && self.now_ns().saturating_sub(rs) > 200_000)) {
                        continue;
                    }
                    if let Some(r) = o.local.0.lock().pop_back() {
                        o.len.0.fetch_sub(1, Ordering::Release);
                        r.metadata().home.store(w.idx, Ordering::Relaxed);
                        WorkerHot::inc(&w.hot.steals);
                        return Some(r);
                    }
                }
                None
            }
            Policy::Vrt | Policy::Drr => {
                let s = w.slot;
                let vrt = self.cfg.policy == Policy::Vrt;
                let slot = self.slots.get(s)?;
                let lf = slot.local_min.load(Ordering::Acquire);
                let top = self.heap_view.0.heap_min.load(Ordering::Acquire);
                let shared = self.heap_view.0.shared_len.load(Ordering::Acquire) > 0;
                // Vrt: the least runtime wins, with a granularity bias towards this worker's own.
                // Drr: the shared round robin first (others are waiting), then this worker's own.
                let local_first = slot.slot_len.load(Ordering::Acquire) > 0
                    && (if vrt {
                        !shared || lf <= top.saturating_add(self.cfg.granularity_ns)
                    } else {
                        !shared
                    });
                let got = if local_first { self.pop_local(s, false) } else { None }
                    .or_else(|| self.pop_shared())
                    .or_else(|| self.pop_local(s, false))
                    .or_else(|| {
                        for i in 0..self.slots.len() {
                            if i != s
                                && self.slot_stealable(i)
                                && let Some(x) = self.pop_local(i, true)
                            {
                                WorkerHot::inc(&w.hot.steals);
                                return Some(x);
                            }
                        }
                        None
                    });
                let (k, r) = got?;
                if vrt {
                    // Check-before-RMW with small hysteresis so `min_vr` stays in Shared cache state
                    // on most polls instead of bouncing an exclusive line across all workers.
                    let cur = self.min_vr.0.load(Ordering::Relaxed);
                    let slack = (self.cfg.granularity_ns / 4)
                        .min(self.cfg.wake_credit_ns / 16)
                        .min(10_000);
                    if k > cur.saturating_add(slack) {
                        self.min_vr.0.fetch_max(k, Ordering::Relaxed);
                    }
                } else if let Some(g) = &r.metadata().group
                    && g.deficit.load(Ordering::Relaxed) <= 0
                {
                    g.deficit.fetch_add(
                        (self.cfg.slice_ns * g.weight.load(Ordering::Relaxed) as u64 / 1024) as i64,
                        Ordering::Relaxed,
                    );
                }
                Some(r)
            }
        }
    }

    fn run_task(&self, w: &Worker, r: R) {
        let now = self.now_ns();
        let g = r.metadata().group.clone();
        if let Some(g) = &g {
            let e = g.enq_at.swap(0, Ordering::Relaxed);
            if e != 0 {
                g.record_wait(now.saturating_sub(e));
            }
        }
        let rs = now.max(1);
        w.hot.run_start.store(rs, Ordering::Release);
        let mod_slot = if w.class == Class::Module { Some(w.slot) } else { None };
        let vrt_slot = if w.class == Class::Module && self.cfg.policy == Policy::Vrt {
            Some(w.slot)
        } else {
            None
        };
        if let (Some(sl), Some(g)) = (mod_slot, &g)
            && let Some(ms) = self.slots.get(sl)
        {
            ms.run_preempt
                .store(g.preempt_target.load(Ordering::Relaxed), Ordering::Release);
            if vrt_slot.is_some() {
                ms.last_active_ns.store(rs, Ordering::Relaxed);
                ms.preempted_rs.store(0, Ordering::Relaxed);
                ms.run_weight
                    .store(g.weight.load(Ordering::Relaxed).max(1), Ordering::Relaxed);
                ms.run_vr.store(g.vr.load(Ordering::Relaxed), Ordering::Release);
            }
        }
        struct RunningGuard;
        impl Drop for RunningGuard {
            fn drop(&mut self) {
                RUNNING.with(|rn| rn.set((std::ptr::null(), 0)));
            }
        }
        RUNNING.with(|rn| rn.set((r.metadata() as *const Meta, now)));
        let _running_guard = RunningGuard;
        MARK.with(|x| x.set(now));
        r.run();
        drop(_running_guard);
        let dt = self.now_ns().saturating_sub(now);
        // Clear `run_vr` before `run_start` so `maybe_preempt` never observes a live `run_vr` with `run_start == 0`.
        if let Some(sl) = mod_slot
            && let Some(ms) = self.slots.get(sl)
        {
            if vrt_slot.is_some() {
                ms.run_vr.store(u64::MAX, Ordering::Release);
            }
            ms.run_preempt.store(0, Ordering::Release);
        }
        w.hot.run_start.store(0, Ordering::Release);
        WorkerHot::add(&w.hot.busy_ns, dt);
        WorkerHot::inc(&w.hot.polls);
        if let Some(g) = g {
            let rest = (now + dt).saturating_sub(MARK.with(|x| x.get()).max(now));
            if rest > 0 {
                g.cpu_ns.fetch_add(rest, Ordering::Relaxed);
                if let Some(f) = g.on_cpu.get() {
                    f(rest);
                }
            }
            g.polls.fetch_add(1, Ordering::Relaxed);
            match self.cfg.policy {
                Policy::Vrt => {
                    g.vr.fetch_add(
                        dt * 1024 / g.weight.load(Ordering::Relaxed).max(1) as u64,
                        Ordering::Relaxed,
                    );
                }
                Policy::Drr => {
                    g.deficit.fetch_sub(dt as i64, Ordering::Relaxed);
                }
                Policy::Fifo => {}
            }
        }
    }

    fn worker(self: Arc<Self>, w: Arc<Worker>, dq: Option<Deque<R>>) {
        struct CurSchedGuard;
        impl Drop for CurSchedGuard {
            fn drop(&mut self) {
                CUR_SCHED.with(|s| s.set(std::ptr::null()));
                CUR.with(|c| c.set((usize::MAX, 255, usize::MAX)));
            }
        }
        let _ = w.thread.set(std::thread::current());
        let k = match w.class {
            Class::Native => 0,
            Class::Module => 1,
            Class::Main => 2,
            Class::Long => 3,
        };
        CUR.with(|c| c.set((w.idx, k, w.slot)));
        CUR_SCHED.with(|s| s.set(Arc::as_ptr(&self)));
        let _sched_guard = CurSchedGuard;
        if let Some(dq) = &dq {
            return self.native_steal_loop(&w, dq);
        }
        if w.class == Class::Long {
            return self.long_loop(&w);
        }
        let native_lifo = w.class == Class::Native && self.cfg.native_cfg.lifo;
        let mut just_ran = false;
        // This worker has slept since it last ran something.
        let mut was_idle = false;
        // How often it still looks, with nothing to be found, before it sleeps for good ([`LOOKS_IN_VAIN`]).
        let mut looks = 0u32;
        while !self.stop.0.load(Ordering::Relaxed) {
            if native_lifo && let Some(r) = self.nq.shared.get(w.npos).and_then(|s| s.take_lifo()) {
                Self::note_lifo(&w, true);
                self.run_native(&w, r);
                continue;
            }
            let r = match w.class {
                Class::Native => self.pop_global(),
                Class::Long => None,
                Class::Main => {
                    let r = self.main_q.0.lock().pop_front();
                    if r.is_some() {
                        self.main_len.0.fetch_sub(1, Ordering::Release);
                    }
                    r
                }
                Class::Module => self.pick_module(&w),
            };
            if let Some(r) = r {
                if std::mem::take(&mut was_idle) && w.class == Class::Module {
                    // It may have been the lookout. Pairs with the fence in `post_lookout`: whoever put work there and
                    // still counted this one has it seen here.
                    std::sync::atomic::fence(Ordering::SeqCst);
                    if self.module_backlog() {
                        self.post_lookout();
                    }
                }
                if w.class == Class::Native {
                    if native_lifo {
                        Self::note_lifo(&w, false);
                    }
                    self.run_native(&w, r);
                } else {
                    self.run_task(&w, r);
                }
                just_ran = true;
                continue;
            }
            let has = || match w.class {
                Class::Native => self.native_len.0.load(Ordering::Acquire) > 0,
                Class::Main => !self.main_q.0.lock().is_empty(),
                Class::Module => self.has_module_work(&w),
                Class::Long => false,
            };
            if just_ran && self.cfg.spin_ns > 0 {
                just_ran = false;
                let t0 = std::time::Instant::now();
                let mut found = false;
                while (t0.elapsed().as_nanos() as u64) < self.cfg.spin_ns {
                    if has() {
                        found = true;
                        break;
                    }
                    std::hint::spin_loop();
                }
                if found {
                    continue;
                }
            }
            just_ran = false;
            was_idle = true;
            w.parked.0.store(true, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            if !has() && !self.stop.0.load(Ordering::Acquire) {
                match w.class {
                    // The flag-fence-recheck above and the `unpark` after each push cannot lose a wake, as in `long_loop`.
                    Class::Main | Class::Long => std::thread::park(),
                    Class::Module => {
                        // If something waits behind a busy worker, nobody says when it has waited long enough to be taken:
                        // somebody has to look. If nothing does, one is enough to see to what comes next.
                        let backlog = self.module_backlog();
                        if backlog {
                            looks = LOOKS_IN_VAIN;
                        }
                        if backlog || (looks > 0 && self.lookouts.0.load(Ordering::SeqCst) == 0) {
                            looks = looks.saturating_sub(1);
                            self.lookouts.0.fetch_add(1, Ordering::SeqCst);
                            std::thread::park_timeout(LOOK_AGAIN);
                            self.lookouts.0.fetch_sub(1, Ordering::SeqCst);
                        } else {
                            std::thread::park();
                            // Woken, perhaps to be the lookout for something that is gone by now.
                            looks = LOOKS_IN_VAIN;
                        }
                    }
                    Class::Native => std::thread::park_timeout(LOOK_AGAIN),
                }
            }
            self.risen(&w);
            if w.class == Class::Native {
                WorkerHot::inc(&w.hot.parks);
            }
        }
    }
    /// Whether any module worker has something in a queue of its own, taken or not.
    fn module_backlog(&self) -> bool {
        match self.cfg.policy {
            Policy::Fifo => self
                .module
                .iter()
                .any(|&i| self.workers.get(i).is_some_and(|w| w.len.0.load(Ordering::Acquire) > 0)),
            _ => self.slots.iter().any(|s| s.slot_len.load(Ordering::Acquire) > 0),
        }
    }
    /// After work was put behind a worker that may be busy: at least one that has nothing to do keeps looking.
    /// It pairs with a worker's `parked.store; fence; module_backlog()`: either the worker sees the work before it
    /// sleeps, or it is seen asleep here and woken; and a lookout counted here has yet to look again.
    fn post_lookout(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.lookouts.0.load(Ordering::SeqCst) == 0 {
            self.unpark_one(&self.module);
        }
    }
    fn has_module_work(&self, w: &Worker) -> bool {
        if self.urgent_len.0.load(Ordering::Acquire) > 0 {
            return true;
        }
        match self.cfg.policy {
            Policy::Fifo => {
                w.len.0.load(Ordering::Acquire) > 0
                    || self.module.iter().any(|&v| {
                        self.workers
                            .get(v)
                            .is_some_and(|wk| wk.len.0.load(Ordering::Acquire) >= 4)
                    })
            }
            _ => {
                let s = w.slot;
                self.heap_view.0.shared_len.load(Ordering::Acquire) > 0
                    || self
                        .slots
                        .get(s)
                        .is_some_and(|sl| sl.slot_len.load(Ordering::Acquire) > 0)
                    || (0..self.slots.len()).any(|i| i != s && self.slot_stealable(i))
            }
        }
    }
    /// Work conserving: another worker's local queue may be taken from when it holds a backlog
    /// (4+ tasks) or its owner has been running one task for over 100 us.
    fn slot_stealable(&self, slot: usize) -> bool {
        let Some(sl) = self.slots.get(slot) else { return false };
        let n = sl.slot_len.load(Ordering::Acquire);
        if n >= 4 {
            return true;
        }
        if n == 0 {
            return false;
        }
        let Some(&mi) = self.module.get(slot) else { return false };
        let Some(wk) = self.workers.get(mi) else { return false };
        let rs = wk.hot.run_start.load(Ordering::Acquire);
        rs != 0 && self.now_ns().saturating_sub(rs) > SLOT_STEAL_NS
    }

    /// Sleeps until the next timer is due, or for good if there is none: who sets an earlier one and who ends the scheduler wake
    /// it, both with the lock.
    fn timer_loop(self: Arc<Self>) {
        let mut g = self.timers.heap.lock();
        while !self.stop.0.load(Ordering::Relaxed) {
            let now = self.now_ns();
            let mut due = vec![];
            while let Some(std::cmp::Reverse((t, s))) = g.peek().copied() {
                if t <= now {
                    g.pop();
                    due.push(s);
                } else {
                    break;
                }
            }
            if !due.is_empty() {
                drop(g);
                let mut ws = self.timers.wakers.lock();
                let es: Vec<Arc<TimerE>> = due.iter().filter_map(|s| ws.remove(s)).collect();
                drop(ws);
                for e in es {
                    e.done.store(true, Ordering::Release);
                    if let Some(w) = e.waker.lock().take() {
                        w.wake();
                    }
                }
                g = self.timers.heap.lock();
                continue;
            }
            match g.peek().copied() {
                Some(std::cmp::Reverse((t, _))) => {
                    self.timers
                        .cv
                        .wait_for(&mut g, Duration::from_nanos(t.saturating_sub(now)));
                }
                None => self.timers.cv.wait(&mut g),
            }
        }
    }
    fn sleep_until(self: &Arc<Self>, d: Instant) -> SleepFut {
        struct S {
            inner: Arc<Inner>,
            at: u64,
            e: Option<Arc<TimerE>>,
        }
        impl Future for S {
            type Output = ();
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.inner.now_ns() >= self.at {
                    return Poll::Ready(());
                }
                // A drop guard on the timer thread, which is about to end: nothing would ever wake it.
                if self.inner.is_last_thread() {
                    return Poll::Ready(());
                }
                if let Some(e) = &self.e {
                    if e.done.load(Ordering::Acquire) {
                        return Poll::Ready(());
                    }
                    *e.waker.lock() = Some(cx.waker().clone());
                    if e.done.load(Ordering::Acquire) {
                        return Poll::Ready(());
                    }
                    return Poll::Pending;
                }
                let e = Arc::new(TimerE {
                    done: AtomicBool::new(false),
                    waker: Mutex::new(Some(cx.waker().clone())),
                });
                let s = self.inner.timers.seq.fetch_add(1, Ordering::Relaxed);
                self.inner.timers.wakers.lock().insert(s, e.clone());
                let earliest = {
                    let mut h = self.inner.timers.heap.lock();
                    let was = h.peek().map(|x| x.0.0);
                    h.push(std::cmp::Reverse((self.at, s)));
                    was.is_none_or(|w| self.at < w)
                };
                if earliest {
                    self.inner.timers.cv.notify_one();
                }
                self.e = Some(e);
                Poll::Pending
            }
        }
        Box::pin(S {
            inner: self.clone(),
            at: d.0,
            e: None,
        })
    }
}

fn refused(name: &str, e: SpawnError) -> SpawnRefused {
    SpawnRefused {
        reason: format!(
            "task `{name}` cannot be placed: {e}; configure native workers (`native_workers(n)` with n > 0) or another native arrangement"
        ),
    }
}

/// The core seam on this scheduler: native actors on the native class, timers on its timer thread.
pub struct SchedRt(pub Arc<Inner>);
impl Seam for SchedRt {
    fn spawn(&self, name: &str, fut: BoxFut) {
        if let Err(e) = self.try_spawn(name, fut) {
            // Reached only by callers that cannot take an error; actor starts use `try_spawn`.
            self.0.ext_stats.refused_spawns.0.fetch_add(1, Ordering::Relaxed);
            let _ = e;
        }
    }
    fn try_spawn(&self, name: &str, fut: BoxFut) -> Result<(), SpawnRefused> {
        Sched(self.0.clone())
            .spawn(Class::Native, None, fut)
            .map_err(|e| refused(name, e))
    }
    fn spawn_long(&self, name: &str, fut: BoxFut) -> Result<(), SpawnRefused> {
        Sched(self.0.clone())
            .spawn(Class::Long, None, fut)
            .map_err(|e| refused(name, e))
    }
    fn sleep_until(&self, d: Instant) -> SleepFut {
        self.0.sleep_until(d)
    }
    fn now(&self) -> Instant {
        Instant(self.0.now_ns())
    }
    fn name(&self) -> &'static str {
        "own-scheduler"
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// A thread that starts a task is held before the task lies in a queue, and the scheduler ends meanwhile.
    #[test]
    fn a_task_in_its_starters_hand_is_dropped_at_the_end() {
        for scheduled in [true, false] {
            let s = Sched::new(SchedCfg {
                native: 1,
                module: 0,
                main: false,
                ..SchedCfg::default()
            });
            let captured = Arc::new(());
            let c = captured.clone();
            let r = s.place(Class::Native, None, async move { drop(c) }).unwrap().unwrap();
            s.shutdown();
            assert!(
                !s.wait_ended(Duration::from_millis(100)),
                "it is not over: a task is left"
            );
            if scheduled {
                r.schedule()
            } else {
                drop(r)
            }
            assert!(s.wait_ended(Duration::from_secs(10)), "{} threads", s.live_threads());
            assert_eq!((Arc::strong_count(&captured), s.live_task_count()), (1, 0));
            let c = captured.clone();
            assert!(matches!(
                s.spawn(Class::Native, None, async move { drop(c) }),
                Err(SpawnError::Refused(_))
            ));
            assert_eq!(Arc::strong_count(&captured), 1);
        }
    }
}
