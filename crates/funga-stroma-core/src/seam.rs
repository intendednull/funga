//! The runtime seam: everything the core needs from whatever runs it.
//!
//! Exactly three operations: start a task, wake at a time, read the clock. The core never names
//! a thread or WASM. Providers: [`crate::rt_test::TestRt`] (seeded, virtual clock), `crate::sched`
//! (worker threads, native only), [`crate::rt_pinned::PinnedRt`] (every task pinned to one thread)
//! and `crate::rt_browser` (a page's main thread, feature `browser-rt`).
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

pub type BoxFut = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
pub type SleepFut = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Nanoseconds on the provider's clock. Virtual under the test provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Instant(pub u64);

impl Instant {
    pub fn saturating_add_duration(self, d: Duration) -> Instant {
        let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        Instant(self.0.saturating_add(ns))
    }
    #[allow(clippy::should_implement_trait)]
    pub fn add(self, d: Duration) -> Instant {
        self.saturating_add_duration(d)
    }
    pub fn since(self, earlier: Instant) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

impl std::ops::Add<Duration> for Instant {
    type Output = Instant;
    fn add(self, rhs: Duration) -> Instant {
        self.saturating_add_duration(rhs)
    }
}

/// Sealed host/driver-layer access to a `funga_stroma::Runtime`'s underlying `System`, `Rt`, and `Sched`.
/// Defined in `funga_stroma_core::seam` (never re-exported from `funga-stroma`), so crates depending only on `funga-stroma`
/// cannot name, import, or invoke these methods.
pub trait RuntimeHostAccess {
    fn host_system(&self) -> &crate::system::System;
    fn host_rt(&self) -> &Rt;
    #[cfg(not(target_arch = "wasm32"))]
    fn host_sched(&self) -> Option<&crate::sched::Sched>;
}

/// Classification of timers for stepped runtime quiescence reporting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimerClass {
    /// A one-shot delay, retry backoff, or deadline timer.
    OneShot,
    /// A repeating background loop timer (e.g. periodic anti-entropy or heartbeat).
    Periodic,
}

/// Kind of await boundary observed inside a stepped runtime (for crash injection).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AwaitPointKind {
    /// A native async handler suspended (`Poll::Pending`) at an `.await` point.
    TaskSuspend,
    /// A native async handler is about to resume polling after a prior `.await` suspension.
    TaskResume,
    /// A WASM module handler suspended (`STATUS_PENDING`) at an `.await` point (e.g. `ask` or `sleep`).
    ModuleAwaitSuspend,
    /// A WASM module handler is about to receive a reply and resume from an `.await` point.
    ModuleAwaitResume,
}

/// Metadata describing an await boundary offered to a stepped runtime's crash-injection hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwaitPoint {
    /// Monotonic 1-based sequence number of await points observed on this runtime.
    pub seq: u64,
    /// Name of the actor (native) or module (WASM) at this await boundary.
    pub target: String,
    /// Actor ID (native) or WASM actor/call ID.
    pub actor_id: u64,
    /// 1-based await index within this handler invocation or module run.
    pub await_index: u64,
    /// Whether this boundary is at suspend or resume, native or WASM.
    pub kind: AwaitPointKind,
    /// Extra diagnostic context (e.g. target kind name for WASM outbound call reply).
    pub detail: String,
}

/// Decision returned by a stepped runtime's await-point crash-injection hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrashAction {
    /// Continue normal execution.
    Continue,
    /// Inject an immediate crash at this await point with the given diagnostic reason.
    Crash(String),
}

pub trait Seam: Send + Sync + 'static {
    /// Start a task. `name` is for diagnostics only.
    fn spawn(&self, name: &str, fut: BoxFut);
    /// Start a task declared as long work (`funga_stroma::LongWork`). A provider with a
    /// separate place for long work runs it there; one without runs it like any other task (the
    /// same behaviour, less protected). Refuses only when the task cannot be placed at all.
    fn spawn_long(&self, name: &str, fut: BoxFut) -> Result<(), SpawnRefused> {
        self.try_spawn(name, fut)
    }
    /// Start a task, or say why it cannot be placed. Providers that can always place
    /// a task keep this default.
    fn try_spawn(&self, name: &str, fut: BoxFut) -> Result<(), SpawnRefused> {
        self.spawn(name, fut);
        Ok(())
    }
    /// A future that completes at (or after) `deadline`.
    fn sleep_until(&self, deadline: Instant) -> SleepFut;
    /// A future that completes at (or after) `deadline`, tagged with its [`TimerClass`].
    fn sleep_until_classed(&self, deadline: Instant, _class: TimerClass) -> SleepFut {
        self.sleep_until(deadline)
    }
    /// The current monotonic time (never goes backwards; drives timers and timeouts).
    fn now(&self) -> Instant;
    /// Current wall-clock time as nanoseconds since the Unix epoch (1970-01-01T00:00:00Z).
    /// Separate from monotonic [`Self::now`]: wall time may jump forward or backward without
    /// moving monotonic time backwards or affecting timers/timeouts.
    fn wall_now_ns(&self) -> i64 {
        #[cfg(not(target_arch = "wasm32"))]
        {
            system_wall_now_ns()
        }
        #[cfg(target_arch = "wasm32")]
        {
            i64::try_from(self.now().0).unwrap_or(i64::MAX)
        }
    }
    /// Provider name for reports.
    fn name(&self) -> &'static str;
    /// True if tasks run cooperatively on a single thread (blocking OS waits like `block_on` must be avoided).
    fn is_single_threaded(&self) -> bool {
        false
    }
    /// True if `now()` and timers advance on a deterministic virtual clock rather than wall time.
    fn is_virtual_clock(&self) -> bool {
        false
    }
    /// Notify the runtime of an await boundary (used by stepped `TestRt` for await-point
    /// crash injection; no-op on real runtimes).
    fn on_await_point(
        &self,
        _target: &str,
        _actor_id: u64,
        _await_index: u64,
        _kind: AwaitPointKind,
        _detail: &str,
    ) -> CrashAction {
        CrashAction::Continue
    }
}

/// A task that could not be placed anywhere (returned as an error to the caller, never dropped).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnRefused {
    /// What could not be started, and why, and what to do.
    pub reason: String,
}

impl std::fmt::Display for SpawnRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

/// Shared wall-clock offset and jump ledger attached to a runtime's [`Rt`].
#[derive(Default)]
pub struct ClockLedger {
    offset_ns: std::sync::atomic::AtomicI64,
    wall_jumps: std::sync::atomic::AtomicU64,
    last_jump_ns: std::sync::atomic::AtomicI64,
    last_jump_mono_ms: std::sync::atomic::AtomicU64,
    skew_seeded: std::sync::atomic::AtomicBool,
    last_raw_skew_ns: std::sync::atomic::AtomicI64,
    notify: Arc<crate::notify::Notify>,
}

impl std::fmt::Debug for ClockLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (jumps, last_ns, last_ms) = self.snapshot();
        f.debug_struct("ClockLedger")
            .field("offset_ns", &self.offset_ns())
            .field("wall_jumps", &jumps)
            .field("last_jump_ns", &last_ns)
            .field("last_jump_mono_ms", &last_ms)
            .finish()
    }
}

impl ClockLedger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            offset_ns: std::sync::atomic::AtomicI64::new(0),
            wall_jumps: std::sync::atomic::AtomicU64::new(0),
            last_jump_ns: std::sync::atomic::AtomicI64::new(0),
            last_jump_mono_ms: std::sync::atomic::AtomicU64::new(0),
            skew_seeded: std::sync::atomic::AtomicBool::new(false),
            last_raw_skew_ns: std::sync::atomic::AtomicI64::new(0),
            notify: crate::notify::Notify::new(),
        })
    }

    pub fn record_jump(&self, delta_ns: i64, mono_ns: u64) {
        use std::sync::atomic::Ordering;
        if delta_ns == 0 {
            return;
        }
        self.wall_jumps.fetch_add(1, Ordering::Relaxed);
        self.last_jump_ns.store(delta_ns, Ordering::Relaxed);
        self.last_jump_mono_ms.store(mono_ns / 1_000_000, Ordering::Relaxed);
        self.notify.notify();
    }

    pub fn snapshot(&self) -> (u64, i64, u64) {
        use std::sync::atomic::Ordering;
        (
            self.wall_jumps.load(Ordering::Relaxed),
            self.last_jump_ns.load(Ordering::Relaxed),
            self.last_jump_mono_ms.load(Ordering::Relaxed),
        )
    }

    pub fn offset_ns(&self) -> i64 {
        self.offset_ns.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn notify(&self) -> Arc<crate::notify::Notify> {
        self.notify.clone()
    }
}

/// Handle for shifting a real or stepped runtime's wall-clock offset in tests
/// (`RuntimeBuilder::with_wall_clock_handle`).
///
/// Shifts `wall_now_ns()` cleanly without moving monotonic `now_ns()` or disturbing timers and
/// deadlines, and records every jump in `core/ClockFacts@1`.
#[derive(Clone)]
pub struct WallClockHandle {
    ledger: Arc<ClockLedger>,
    rt_slot: Arc<std::sync::OnceLock<Rt>>,
}

impl std::fmt::Debug for WallClockHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WallClockHandle")
            .field("offset_ns", &self.offset_ns())
            .field("wall_jumps", &self.wall_jumps())
            .finish()
    }
}

impl WallClockHandle {
    pub fn pair() -> (Arc<ClockLedger>, Self) {
        let ledger = ClockLedger::new();
        let handle = Self {
            ledger: ledger.clone(),
            rt_slot: Arc::new(std::sync::OnceLock::new()),
        };
        (ledger, handle)
    }

    pub fn bind_rt(&self, rt: Rt) {
        let _ = self.rt_slot.set(rt);
    }

    fn current_mono_ns(&self) -> u64 {
        self.rt_slot.get().map_or(0, |rt| rt.now().0)
    }

    /// Shift the runtime's wall-clock reading by `delta_ns` nanoseconds (positive = forward,
    /// negative = backward).
    pub fn jump_by_ns(&self, delta_ns: i64) {
        use std::sync::atomic::Ordering;
        if delta_ns == 0 {
            return;
        }
        let _ = self
            .ledger
            .offset_ns
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_add(delta_ns))
            });
        self.ledger.record_jump(delta_ns, self.current_mono_ns());
    }

    /// Shift the runtime's wall-clock reading by `delta_ms` milliseconds.
    pub fn jump_by_ms(&self, delta_ms: i64) {
        self.jump_by_ns(delta_ms.saturating_mul(1_000_000));
    }

    /// Set the runtime's wall-clock offset to `offset_ns` nanoseconds relative to the host wall clock.
    pub fn set_offset_ns(&self, offset_ns: i64) {
        use std::sync::atomic::Ordering;
        let prev = self.ledger.offset_ns.swap(offset_ns, Ordering::Relaxed);
        let delta = offset_ns.saturating_sub(prev);
        if delta != 0 {
            self.ledger.record_jump(delta, self.current_mono_ns());
        }
    }

    pub fn offset_ns(&self) -> i64 {
        self.ledger.offset_ns()
    }

    pub fn wall_jumps(&self) -> u64 {
        self.ledger.snapshot().0
    }

    pub fn last_jump_ns(&self) -> i64 {
        self.ledger.snapshot().1
    }

    pub fn last_jump_mono_ms(&self) -> u64 {
        self.ledger.snapshot().2
    }
}

/// The origin of the process's monotonic clock. Every native runtime provider measures its
/// `now()` from this one origin, so readings are comparable across runtimes in a process and
/// a reading made with no runtime bound to the thread still uses the runtime's clock.
/// (Defined on `wasm32` too, where `std::time::Instant` is unavailable at run time, so the
/// pinned provider compiles there.)
pub fn process_clock_origin() -> std::time::Instant {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    *ORIGIN.get_or_init(std::time::Instant::now)
}

/// Nanoseconds since [`process_clock_origin`]: the monotonic clock of every native runtime.
#[cfg(not(target_arch = "wasm32"))]
pub fn process_clock_ns() -> u64 {
    u64::try_from(process_clock_origin().elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// The system's time of day in nanoseconds since the Unix epoch, as native runtimes read it
/// (before any per-runtime wall-clock shift).
#[cfg(not(target_arch = "wasm32"))]
pub fn system_wall_now_ns() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => {
            let ns = i64::try_from(e.duration().as_nanos()).unwrap_or(i64::MAX);
            ns.saturating_neg()
        }
    }
}

/// Cheap clonable handle to the provider.
#[derive(Clone)]
pub struct Rt(pub Arc<dyn Seam>, Arc<ClockLedger>);

thread_local! {
    static CURRENT_RT: std::cell::RefCell<Option<Rt>> = const { std::cell::RefCell::new(None) };
    static CURRENT_RT_REF: std::cell::Cell<*const Rt> = const { std::cell::Cell::new(std::ptr::null()) };
    static CURRENT_ACTOR: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CURRENT_SENDER_MOD_SET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CURRENT_SENDER_MOD_NAME: std::cell::RefCell<Option<Arc<str>>> =
        const { std::cell::RefCell::new(None) };
    static CURRENT_OWNER: std::cell::RefCell<Option<Arc<str>>> = const { std::cell::RefCell::new(None) };
    static CURRENT_SYS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CURRENT_SETUP_SCOPE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CURRENT_TXN_REF: std::cell::Cell<(u64, *const Arc<parking_lot::Mutex<crate::system::WriteTxn>>)> =
        const { std::cell::Cell::new((0, std::ptr::null())) };
    static CURRENT_TXN_SET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CURRENT_TXN: std::cell::RefCell<Option<(u64, Arc<parking_lot::Mutex<crate::system::WriteTxn>>)>> =
        const { std::cell::RefCell::new(None) };
    static FAMILY_WRITE_SLOT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(crate) struct FamilyWriteSlotGuard {
    prev: u64,
}

impl Drop for FamilyWriteSlotGuard {
    fn drop(&mut self) {
        FAMILY_WRITE_SLOT.with(|c| c.set(self.prev));
    }
}

/// Crate-private guard authorizing `apply_family_put_*_locked` (after verifying family writer
/// ownership) to update the exact managed-family slot `slot_id` through `ErasedState`.
pub(crate) fn enter_family_slot_write(slot_id: u64) -> FamilyWriteSlotGuard {
    let prev = FAMILY_WRITE_SLOT.with(|c| c.replace(slot_id));
    FamilyWriteSlotGuard { prev }
}

pub(crate) fn authorized_family_slot_write() -> u64 {
    FAMILY_WRITE_SLOT.with(|c| c.get())
}

pub struct RtGuard {
    prev: Option<Rt>,
    prev_ref: *const Rt,
}

impl Drop for RtGuard {
    fn drop(&mut self) {
        CURRENT_RT.with(|c| *c.borrow_mut() = self.prev.take());
        CURRENT_RT_REF.with(|c| c.set(self.prev_ref));
    }
}

/// Bind `rt` as the active runtime on this thread while polling a task (enables `funga_stroma::sleep` and `funga_stroma::now`).
/// Hides any runtime bound by reference further up the stack, so a nested runtime is never
/// shadowed by an outer one.
pub fn enter_rt(rt: Rt) -> RtGuard {
    let prev = CURRENT_RT.with(|c| c.borrow_mut().replace(rt));
    let prev_ref = CURRENT_RT_REF.with(|c| c.replace(std::ptr::null()));
    RtGuard { prev, prev_ref }
}

/// Binds a runtime by reference: the same as [`enter_rt`] without cloning the runtime's shared
/// handle, which every worker would otherwise write on every poll.
pub struct RtRefGuard<'a> {
    prev_ref: *const Rt,
    _rt: std::marker::PhantomData<&'a Rt>,
}

impl Drop for RtRefGuard<'_> {
    fn drop(&mut self) {
        CURRENT_RT_REF.with(|c| c.set(self.prev_ref));
    }
}

/// Bind `rt` by reference for the guard's lifetime. It takes precedence over anything bound
/// before it; anything bound after it (by either function) takes precedence over it.
pub fn enter_rt_ref(rt: &Rt) -> RtRefGuard<'_> {
    let prev_ref = CURRENT_RT_REF.with(|c| c.replace(rt as *const Rt));
    RtRefGuard {
        prev_ref,
        _rt: std::marker::PhantomData,
    }
}

/// Run `f` on the active runtime on this thread without cloning its handle.
pub fn with_current_rt<R>(f: impl FnOnce(&Rt) -> R) -> Option<R> {
    let p = CURRENT_RT_REF.with(|c| c.get());
    if !p.is_null() {
        // SAFETY: `p` was stored by `enter_rt_ref` from a `&'a Rt` whose `RtRefGuard<'a>` is
        // still alive on this thread. Guards restore the previous pointer when dropped, in
        // reverse order of creation, and `enter_rt` hides (and later restores) the pointer, so
        // a non-null pointer read here always belongs to a live borrow further up this stack.
        let rt = unsafe { &*p };
        return Some(f(rt));
    }
    CURRENT_RT.with(|c| c.borrow().as_ref().map(f))
}

/// Access the active runtime on this thread, if currently inside an actor task.
pub fn current_rt() -> Option<Rt> {
    with_current_rt(|rt| rt.clone())
}

pub struct SysGuard {
    prev: u64,
}

impl Drop for SysGuard {
    fn drop(&mut self) {
        CURRENT_SYS.with(|c| c.set(self.prev));
    }
}

/// Bind `sys_key` as the active `System` registry key on this thread (enforces cross-runtime handle refusal).
pub fn enter_sys(sys_key: u64) -> SysGuard {
    let prev = CURRENT_SYS.with(|c| c.replace(sys_key));
    SysGuard { prev }
}

/// Return the registry key of the active `System` on this thread, or `0` if outside a runtime context.
pub fn current_sys() -> u64 {
    CURRENT_SYS.with(|c| c.get())
}

pub struct SetupScopeGuard {
    prev: u64,
}

impl Drop for SetupScopeGuard {
    fn drop(&mut self) {
        CURRENT_SETUP_SCOPE.with(|c| c.set(self.prev));
    }
}

/// Bind `scope_id` while executing `Plugin::build` / `stroma_init` so declaration-time state
/// initialization on slots owned by that scope is distinguished from post-setup writes to
/// producerless slots.
pub fn enter_setup_scope(scope_id: u64) -> SetupScopeGuard {
    let prev = CURRENT_SETUP_SCOPE.with(|c| c.replace(scope_id));
    SetupScopeGuard { prev }
}

/// Return the active setup scope ID during `Plugin::build` / `stroma_init`, or `0` outside setup.
pub fn current_setup_scope() -> u64 {
    CURRENT_SETUP_SCOPE.with(|c| c.get())
}

pub struct ActorGuard {
    prev: u64,
}

impl Drop for ActorGuard {
    fn drop(&mut self) {
        CURRENT_ACTOR.with(|c| c.set(self.prev));
    }
}

/// Bind `actor_id` as the currently executing actor on this thread (for actor-derived sender identity).
pub fn enter_actor(actor_id: u64) -> ActorGuard {
    let prev = CURRENT_ACTOR.with(|c| c.replace(actor_id));
    ActorGuard { prev }
}

/// Return the ID of the currently executing actor on this thread, or `0` if outside an actor.
pub fn current_actor() -> u64 {
    CURRENT_ACTOR.with(|c| c.get())
}

pub struct SenderModNameGuard {
    prev: Option<Arc<str>>,
}

impl Drop for SenderModNameGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_SENDER_MOD_SET.with(|c| c.set(prev.is_some()));
        CURRENT_SENDER_MOD_NAME.with(|c| *c.borrow_mut() = prev);
    }
}

/// Bind the immutable loader-assigned module instance name on this thread while submitting
/// requests so every queued [`crate::chan::request::Envelope`] captures the authenticated sender
/// namespace at submission time (even if the sender later unloads before the mailbox drains).
pub fn enter_sender_mod_name(name: Option<Arc<str>>) -> SenderModNameGuard {
    CURRENT_SENDER_MOD_SET.with(|c| c.set(name.is_some()));
    let prev = CURRENT_SENDER_MOD_NAME.with(|c| std::mem::replace(&mut *c.borrow_mut(), name));
    SenderModNameGuard { prev }
}

pub struct OwnerGuard {
    prev: Option<Arc<str>>,
}

impl Drop for OwnerGuard {
    fn drop(&mut self) {
        CURRENT_OWNER.with(|c| *c.borrow_mut() = self.prev.take());
    }
}

/// While a task of a plugin that is bound to a module's grants runs, or is dropped: that module. For all that has no actor of
/// its own on the thread, or one that is gone already ([`crate::system::System::spawn_owned`]).
pub fn enter_owner(module: Option<Arc<str>>) -> OwnerGuard {
    OwnerGuard {
        prev: CURRENT_OWNER.with(|c| std::mem::replace(&mut *c.borrow_mut(), module)),
    }
}

pub fn current_owner() -> Option<Arc<str>> {
    CURRENT_OWNER.with(|c| c.borrow().clone())
}

/// The module in whose name what runs on this thread sends: the module it is, or the one whose grants bind its native plugin
/// (`bind_grants_module`). `None` for native code that is bound to none. Asked when something is sent, since later the sender
/// may be gone, and "nobody" is taken for trusted.
#[inline]
pub fn current_sender_mod_name() -> Option<Arc<str>> {
    if CURRENT_SENDER_MOD_SET.with(|c| c.get()) {
        return CURRENT_SENDER_MOD_NAME.with(|c| c.borrow().clone());
    }
    crate::system::sending_for_module()
}

pub struct TxnGuard {
    prev: Option<(u64, Arc<parking_lot::Mutex<crate::system::WriteTxn>>)>,
    prev_ref: (u64, *const Arc<parking_lot::Mutex<crate::system::WriteTxn>>),
    restore_cell: bool,
}

impl Drop for TxnGuard {
    fn drop(&mut self) {
        if self.restore_cell {
            let prev = self.prev.take();
            CURRENT_TXN_SET.with(|c| c.set(prev.is_some()));
            CURRENT_TXN.with(|c| *c.borrow_mut() = prev);
        }
        CURRENT_TXN_REF.with(|c| c.set(self.prev_ref));
    }
}

/// Bind an active handler [`crate::system::WriteTxn`] on this thread.
pub fn enter_txn(sys_key: u64, txn: Arc<parking_lot::Mutex<crate::system::WriteTxn>>) -> TxnGuard {
    let prev_ref = CURRENT_TXN_REF.with(|c| c.replace((0, std::ptr::null())));
    CURRENT_TXN_SET.with(|c| c.set(true));
    let prev = CURRENT_TXN.with(|c| c.borrow_mut().replace((sys_key, txn)));
    TxnGuard {
        prev,
        prev_ref,
        restore_cell: true,
    }
}

/// Binds a handler [`crate::system::WriteTxn`] by reference for the guard's lifetime without
/// cloning its `Arc` or touching a `RefCell` on the native hot path (matches [`enter_rt_ref`]).
pub struct TxnRefGuard<'a> {
    prev_ref: (u64, *const Arc<parking_lot::Mutex<crate::system::WriteTxn>>),
    _txn: std::marker::PhantomData<&'a Arc<parking_lot::Mutex<crate::system::WriteTxn>>>,
}

impl Drop for TxnRefGuard<'_> {
    fn drop(&mut self) {
        CURRENT_TXN_REF.with(|c| c.set(self.prev_ref));
    }
}

/// Bind `txn` by reference for `sys_key` for the guard's lifetime. Takes precedence over anything
/// bound before it; anything bound after it (by `enter_txn`, `enter_txn_ref`, or `suspend_txn`)
/// takes precedence over it.
#[inline]
pub fn enter_txn_ref(sys_key: u64, txn: &Arc<parking_lot::Mutex<crate::system::WriteTxn>>) -> TxnRefGuard<'_> {
    let prev_ref = CURRENT_TXN_REF.with(|c| c.replace((sys_key, txn as *const _)));
    TxnRefGuard {
        prev_ref,
        _txn: std::marker::PhantomData,
    }
}

/// Temporarily suspend any active [`crate::system::WriteTxn`] on this thread (internal to
/// `funga-stroma-core` for awaited calls and commit; external native plugins must use
/// [`publish_observability_outside_txn`]).
#[inline]
pub(crate) fn suspend_txn() -> TxnGuard {
    let prev_ref = CURRENT_TXN_REF.with(|c| c.replace((0, std::ptr::null())));
    let prev = if CURRENT_TXN_SET.with(|c| c.replace(false)) {
        CURRENT_TXN.with(|c| c.borrow_mut().take())
    } else {
        None
    };
    let restore_cell = prev.is_some();
    TxnGuard {
        prev,
        prev_ref,
        restore_cell,
    }
}

/// Publish a runtime or native-plugin operational count or timing immediately outside any active
/// handler [`crate::system::WriteTxn`].
///
/// What a handler writes, sends, and starts takes effect together when it finishes successfully,
/// and not at all if it fails. Operational counts and timings that the runtime or a native
/// plugin publishes about its own work (for example a storage plugin updating `store/Stats@1`
/// `inflight` / `ops`) are not handler writes: they take effect immediately and stay even if the
/// handler later fails, because the attempt happened.
///
/// - Host-only: lives on `funga_stroma_core::seam` (not re-exported on `funga-stroma` and absent
///   from WASM guest APIs).
/// - Facts only: only runtime and native-plugin counts and timings may use this call; nothing a
///   program decides from may be sent through it.
#[inline]
pub fn publish_observability_outside_txn<R>(f: impl FnOnce() -> R) -> R {
    let _susp = suspend_txn();
    f()
}

/// Access the active [`crate::system::WriteTxn`] for `sys_key` on this thread without cloning
/// its `Arc` when bound via [`enter_txn_ref`].
#[inline]
pub fn with_current_txn<R>(
    sys_key: u64,
    f: impl FnOnce(&parking_lot::Mutex<crate::system::WriteTxn>) -> R,
) -> Option<R> {
    let (k, p) = CURRENT_TXN_REF.with(|c| c.get());
    if !p.is_null() {
        if k == sys_key {
            // SAFETY: `p` was stored by `enter_txn_ref` from a `&'a Arc<Mutex<WriteTxn>>` whose
            // `TxnRefGuard<'a>` is still alive on this thread; guards restore in reverse order
            // and `enter_txn`/`suspend_txn` hide and restore `CURRENT_TXN_REF`.
            let txn = unsafe { &*p };
            return Some(f(txn));
        }
        return None;
    }
    if !CURRENT_TXN_SET.with(|c| c.get()) {
        return None;
    }
    let arc = CURRENT_TXN.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(k, t)| if *k == sys_key { Some(t.clone()) } else { None })
    })?;
    Some(f(&arc))
}

/// Access the active [`crate::system::WriteTxn`] for `sys_key` on this thread, if any.
pub fn current_txn(sys_key: u64) -> Option<Arc<parking_lot::Mutex<crate::system::WriteTxn>>> {
    let (k, p) = CURRENT_TXN_REF.with(|c| c.get());
    if !p.is_null() {
        if k == sys_key {
            // SAFETY: see `with_current_txn`.
            return Some(unsafe { (*p).clone() });
        }
        return None;
    }
    if !CURRENT_TXN_SET.with(|c| c.get()) {
        return None;
    }
    CURRENT_TXN.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|(k, t)| if *k == sys_key { Some(t.clone()) } else { None })
    })
}

impl Rt {
    pub fn new<S: Seam>(s: S) -> Rt {
        Rt(Arc::new(s), ClockLedger::new())
    }
    pub fn with_clock_ledger<S: Seam>(s: S, ledger: Arc<ClockLedger>) -> Rt {
        Rt(Arc::new(s), ledger)
    }
    pub fn attach_clock_ledger(&mut self, ledger: Arc<ClockLedger>) {
        self.1 = ledger;
    }
    pub fn clock_ledger(&self) -> &Arc<ClockLedger> {
        &self.1
    }
    pub fn clock_facts(&self) -> (u64, i64, u64) {
        self.1.snapshot()
    }
    pub fn clock_notify(&self) -> Arc<crate::notify::Notify> {
        self.1.notify()
    }
    pub fn record_wall_jump(&self, delta_ns: i64) {
        self.1.record_jump(delta_ns, self.now().0);
    }
    pub fn spawn<F: Future<Output = ()> + Send + 'static>(&self, name: &str, f: F) {
        let rt = self.clone();
        self.0.spawn(name, Box::pin(BoundFuture { rt, fut: Box::pin(f) }))
    }
    /// Start a task, or say why it cannot be placed (see [`Seam::try_spawn`]).
    pub fn try_spawn<F: Future<Output = ()> + Send + 'static>(&self, name: &str, f: F) -> Result<(), SpawnRefused> {
        let rt = self.clone();
        self.0.try_spawn(name, Box::pin(BoundFuture { rt, fut: Box::pin(f) }))
    }
    /// Start a task declared as long work (see [`Seam::spawn_long`]).
    pub fn spawn_long<F: Future<Output = ()> + Send + 'static>(&self, name: &str, f: F) -> Result<(), SpawnRefused> {
        let rt = self.clone();
        self.0.spawn_long(name, Box::pin(BoundFuture { rt, fut: Box::pin(f) }))
    }
    pub fn now(&self) -> Instant {
        self.0.now()
    }
    /// Current wall-clock time as nanoseconds since the Unix epoch (separate from monotonic `now`).
    pub fn wall_now_ns(&self) -> i64 {
        use std::sync::atomic::Ordering;
        let raw_wall = self.0.wall_now_ns();
        if !self.0.is_virtual_clock() {
            let mono_i64 = i64::try_from(self.0.now().0).unwrap_or(i64::MAX);
            let skew = raw_wall.saturating_sub(mono_i64);
            if !self.1.skew_seeded.swap(true, Ordering::Relaxed) {
                self.1.last_raw_skew_ns.store(skew, Ordering::Relaxed);
            } else {
                let prev = self.1.last_raw_skew_ns.load(Ordering::Relaxed);
                let diff = skew.saturating_sub(prev);
                if diff.unsigned_abs() >= 500_000_000 {
                    self.1.last_raw_skew_ns.store(skew, Ordering::Relaxed);
                    self.1.record_jump(diff, self.0.now().0);
                }
            }
        }
        raw_wall.saturating_add(self.1.offset_ns())
    }
    pub fn sleep_until(&self, t: Instant) -> SleepFut {
        self.0.sleep_until(t)
    }
    pub fn sleep_until_classed(&self, t: Instant, class: TimerClass) -> SleepFut {
        self.0.sleep_until_classed(t, class)
    }
    pub fn sleep(&self, d: Duration) -> SleepFut {
        self.0.sleep_until(self.now().add(d))
    }
    pub fn sleep_periodic(&self, d: Duration) -> SleepFut {
        self.0.sleep_until_classed(self.now().add(d), TimerClass::Periodic)
    }
    pub fn on_await_point(
        &self,
        target: &str,
        actor_id: u64,
        await_index: u64,
        kind: AwaitPointKind,
        detail: &str,
    ) -> CrashAction {
        self.0.on_await_point(target, actor_id, await_index, kind, detail)
    }
    pub fn name(&self) -> &'static str {
        self.0.name()
    }
    pub fn is_single_threaded(&self) -> bool {
        self.0.is_single_threaded()
    }
    pub fn is_virtual_clock(&self) -> bool {
        self.0.is_virtual_clock()
    }
}

struct BoundFuture<F> {
    rt: Rt,
    fut: Pin<Box<F>>,
}

impl<F> BoundFuture<F> {
    fn project(self: Pin<&mut Self>) -> (&Rt, &mut Pin<Box<F>>) {
        // `BoundFuture` is `Unpin` (its future is boxed), so this is a plain field split.
        let this = Pin::into_inner(self);
        (&this.rt, &mut this.fut)
    }
}

impl<F: Future> Future for BoundFuture<F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let this = self.as_mut().project();
        let _g = enter_rt_ref(this.0);
        this.1.as_mut().poll(cx)
    }
}

impl std::fmt::Debug for Rt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Rt({})", self.name())
    }
}

/// Per-instance counts of seam operations (zero process-global mutable state).
#[derive(Debug, Default)]
pub struct UsageCounters {
    pub spawn: std::sync::atomic::AtomicU64,
    pub sleep: std::sync::atomic::AtomicU64,
    pub now: std::sync::atomic::AtomicU64,
}

impl UsageCounters {
    pub fn snapshot(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.spawn.load(Relaxed),
            self.sleep.load(Relaxed),
            self.now.load(Relaxed),
        )
    }
}

/// Wraps any seam and counts its use into per-instance [`UsageCounters`].
pub struct Counted<S> {
    pub inner: S,
    pub counters: Arc<UsageCounters>,
}

impl<S> Counted<S> {
    pub fn new(inner: S) -> (Self, Arc<UsageCounters>) {
        let counters = Arc::new(UsageCounters::default());
        (
            Self {
                inner,
                counters: counters.clone(),
            },
            counters,
        )
    }
}

impl<S: Seam> Seam for Counted<S> {
    fn spawn(&self, name: &str, fut: BoxFut) {
        self.counters.spawn.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.spawn(name, fut);
    }
    fn sleep_until(&self, d: Instant) -> SleepFut {
        self.counters.sleep.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.sleep_until(d)
    }
    fn sleep_until_classed(&self, d: Instant, class: TimerClass) -> SleepFut {
        self.counters.sleep.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.sleep_until_classed(d, class)
    }
    fn now(&self) -> Instant {
        self.counters.now.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.now()
    }
    fn wall_now_ns(&self) -> i64 {
        self.inner.wall_now_ns()
    }
    fn name(&self) -> &'static str {
        self.inner.name()
    }
    fn is_single_threaded(&self) -> bool {
        self.inner.is_single_threaded()
    }
    fn is_virtual_clock(&self) -> bool {
        self.inner.is_virtual_clock()
    }
    fn on_await_point(
        &self,
        target: &str,
        actor_id: u64,
        await_index: u64,
        kind: AwaitPointKind,
        detail: &str,
    ) -> CrashAction {
        self.inner.on_await_point(target, actor_id, await_index, kind, detail)
    }
}

/// Run-time-free select of two futures, first wins; used by the core instead of a runtime macro.
pub enum Either<A, B> {
    Left(A),
    Right(B),
}

pub struct Select2<A, B> {
    pub a: A,
    pub b: B,
}
impl<A: Future + Unpin, B: Future + Unpin> Future for Select2<A, B> {
    type Output = Either<A::Output, B::Output>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        if let std::task::Poll::Ready(v) = Pin::new(&mut self.a).poll(cx) {
            return std::task::Poll::Ready(Either::Left(v));
        }
        if let std::task::Poll::Ready(v) = Pin::new(&mut self.b).poll(cx) {
            return std::task::Poll::Ready(Either::Right(v));
        }
        std::task::Poll::Pending
    }
}

/// Block the current OS thread on a future (used by drivers that own a thread, and by tests).
pub fn block_on<F: Future>(f: F) -> F::Output {
    use std::task::{Context, Poll, Wake, Waker};
    struct T(std::thread::Thread, std::sync::atomic::AtomicBool);
    impl Wake for T {
        fn wake(self: Arc<Self>) {
            self.1.store(true, std::sync::atomic::Ordering::Release);
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.1.store(true, std::sync::atomic::Ordering::Release);
            self.0.unpark();
        }
    }
    let t = Arc::new(T(std::thread::current(), std::sync::atomic::AtomicBool::new(false)));
    let w = Waker::from(t.clone());
    let mut cx = Context::from_waker(&w);
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
        while !t.1.swap(false, std::sync::atomic::Ordering::Acquire) {
            std::thread::park();
        }
    }
}

/// Yield once to the scheduler.
pub fn yield_now() -> impl Future<Output = ()> {
    struct Y(bool);
    impl Future for Y {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            if self.0 {
                std::task::Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }
    }
    Y(false)
}
