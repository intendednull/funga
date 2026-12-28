//! Wasmtime binding for this module interface: no WASM imports, `i32`-only exports
//! (`stroma2_alloc`, `stroma2_in_ptr`, `stroma2_enter`, `stroma2_out_ptr`, `stroma2_panic_ptr`,
//! `stroma2_panic_len`), Cranelift sync or async stores, epoch/fuel interruption, sharded wake
//! preemption, disjoint `Store<WtStoreData>` and `HostState` outbox borrowing, and `.strec` replay.
use crate::guest::{EnterOutcome, GFut, Guest, GuestErr, GuestFactory, HostState, HostStateGuard};
use funga_stroma::v2_wire::{MAX_RETAINED_WIRE_CAP, ModuleRecording};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use wasmtime::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interrupt {
    Epoch,
    Fuel,
    None,
}

#[derive(Debug, Clone, Copy)]
pub struct WtConfig {
    pub interrupt: Interrupt,
    /// Async store: the guest yields to the executor at every epoch tick / fuel interval.
    pub async_yield: bool,
    pub fuel_yield_interval: u64,
    /// Epoch ticks between yields/checks.
    pub ticks_per_check: u64,
    /// Background epoch ticker period (enabled by default with epoch interruption so a spinning
    /// guest is always stoppable). Ticks while a guest runs and sleeps otherwise.
    pub epoch_tick: Option<Duration>,
    /// Reserve 64 MiB of address space per linear memory instead of default 4 GiB.
    /// (Trades `guard_before_linear_memory(false)` + explicit bounds checks for low VA footprint.)
    pub small_mem: bool,
    /// Optional Wasmtime max WASM stack size in bytes (e.g. `512 * 1024` for untrusted plugins).
    pub max_wasm_stack: Option<usize>,
    /// Enable Cranelift parallel compilation (`false` for untrusted engines to prevent compile storms).
    pub parallel_compilation: bool,
    /// Optional finite fuel budget per fresh `stroma2_enter` turn (independent of `fuel_yield_interval` slices).
    pub max_fuel_per_turn: Option<u64>,
    /// Optional monotonic wall-time deadline per fresh `stroma2_enter` turn (checked in `on_tick`).
    pub max_wall_ms_per_turn: Option<u64>,
    /// Optional sliding-window per-instance fuel ceiling across turns (stops self-message/timer bursts).
    pub max_fuel_per_window: Option<u64>,
    /// Sliding window length in milliseconds for `max_fuel_per_window`.
    pub fuel_window_ms: u64,
    /// Hard upper bound on WASM table elements enforced by `ResourceLimiter::table_growing`.
    pub max_table_elements: usize,
    /// Hard upper bound on WASM tables enforced by `ResourceLimiter::tables`.
    pub max_tables: usize,
    /// Enable hardened untrusted engine profile: proposal disables, `OptLevel::SpeedAndSize`,
    /// `Inlining::No`, `table_lazy_init(true)`, `memory_init_cow(true)`, capped backtrace frames,
    /// `wasmparser` pre-compile gate, strict `stroma-decl`, and host-forced `memory_strict`.
    pub untrusted_profile: bool,
}

impl Default for WtConfig {
    fn default() -> Self {
        Self {
            interrupt: Interrupt::Epoch,
            async_yield: false,
            fuel_yield_interval: 10_000,
            ticks_per_check: 1,
            epoch_tick: Some(Duration::from_millis(1)),
            small_mem: false,
            max_wasm_stack: None,
            parallel_compilation: true,
            max_fuel_per_turn: None,
            max_wall_ms_per_turn: None,
            max_fuel_per_window: None,
            fuel_window_ms: 10_000,
            max_table_elements: 1 << 20,
            max_tables: 2,
            untrusted_profile: false,
        }
    }
}

impl WtConfig {
    /// Deterministic configuration for running unmodified WASM modules on a stepped `Runtime`.
    pub fn deterministic() -> Self {
        Self {
            interrupt: Interrupt::Fuel,
            async_yield: true,
            fuel_yield_interval: 10_000,
            ticks_per_check: 0,
            epoch_tick: None,
            small_mem: true,
            ..Self::default()
        }
    }

    /// Hardened configuration for a single shared `WtEngine` hosting untrusted plugins.
    ///
    /// Enables both async-yield finite fuel and monotonic wall-time epoch ticks (`10 ms` default),
    /// disables unnecessary WASM proposals, uses `small_mem: true`, disables parallel compilation
    /// and inlining, and enforces the `wasmparser` pre-compile gate and strict `stroma-decl`.
    pub fn untrusted_plugin() -> Self {
        Self {
            interrupt: Interrupt::Fuel,
            async_yield: true,
            fuel_yield_interval: 10_000,
            ticks_per_check: 1,
            epoch_tick: Some(Duration::from_millis(10)),
            small_mem: true,
            max_wasm_stack: Some(512 * 1024),
            parallel_compilation: false,
            max_fuel_per_turn: Some(10_000_000),
            max_wall_ms_per_turn: Some(5_000),
            max_fuel_per_window: Some(50_000_000),
            fuel_window_ms: 10_000,
            max_table_elements: 65_536,
            max_tables: 2,
            untrusted_profile: true,
        }
    }

    /// Configure the background epoch ticker period (e.g. `Some(Duration::from_millis(10))`).
    pub fn with_epoch_tick(mut self, tick: Option<Duration>) -> Self {
        self.epoch_tick = tick;
        self
    }

    /// Epoch interruption enabled with no periodic background ticker.
    pub fn without_ticker() -> Self {
        Self {
            epoch_tick: None,
            ..Self::default()
        }
    }

    /// Choose the matching `WtConfig` for either a real or stepped `funga_stroma::Runtime`.
    pub fn for_runtime(rt: &funga_stroma::Runtime) -> Self {
        if rt.is_stepped() {
            Self::deterministic()
        } else {
            Self {
                async_yield: true,
                ..Self::default()
            }
        }
    }

    #[inline]
    pub(crate) fn uses_epoch(&self) -> bool {
        self.interrupt == Interrupt::Epoch || self.max_wall_ms_per_turn.is_some()
    }

    #[inline]
    pub(crate) fn uses_fuel(&self) -> bool {
        self.interrupt == Interrupt::Fuel || self.max_fuel_per_turn.is_some() || self.max_fuel_per_window.is_some()
    }
}

pub(crate) const EPOCH_SHARDS: usize = 64;

pub(crate) struct WtStoreData {
    pub(crate) m: Option<Arc<crate::module::ModShared>>,
    pub(crate) in_stop: Arc<AtomicBool>,
    pub(crate) limiter_refused: Arc<AtomicU64>,
    pub(crate) max_table_elements: usize,
    pub(crate) max_tables: usize,
    pub(crate) turn_deadline_ns: u64,
    pub(crate) paused_accum_ns: Arc<AtomicU64>,
    pub(crate) last_cpu: u64,
    pub(crate) call_ticks: u64,
    pub(crate) call_wall: u64,
    pub(crate) tick_wall: u64,
    pub(crate) in_sync_leaf: bool,
    /// How often the engine has ticked, and how often it had when this guest looked last.
    ticks: Arc<AtomicU64>,
    seen_ticks: u64,
}

impl WtStoreData {
    fn for_module(
        m: Arc<crate::module::ModShared>,
        in_stop: Arc<AtomicBool>,
        limiter_refused: Arc<AtomicU64>,
        max_table_elements: usize,
        max_tables: usize,
        ticks: Arc<AtomicU64>,
    ) -> Self {
        Self {
            m: Some(m),
            in_stop,
            limiter_refused,
            max_table_elements,
            max_tables,
            turn_deadline_ns: 0,
            paused_accum_ns: Arc::new(AtomicU64::new(0)),
            last_cpu: 0,
            call_ticks: 0,
            call_wall: 0,
            tick_wall: 0,
            in_sync_leaf: false,
            seen_ticks: ticks.load(Ordering::Relaxed),
            ticks,
        }
    }

    fn standalone_with_limits(max_table_elements: usize, max_tables: usize) -> Self {
        Self {
            m: None,
            in_stop: Arc::new(AtomicBool::new(false)),
            limiter_refused: Arc::new(AtomicU64::new(0)),
            max_table_elements,
            max_tables,
            turn_deadline_ns: 0,
            paused_accum_ns: Arc::new(AtomicU64::new(0)),
            last_cpu: 0,
            call_ticks: 0,
            call_wall: 0,
            tick_wall: 0,
            in_sync_leaf: false,
            ticks: Arc::default(),
            seen_ticks: 0,
        }
    }

    fn record_refused(&self) {
        self.limiter_refused.fetch_add(1, Ordering::Relaxed);
        if let Some(m) = &self.m {
            m.account.inc_refused();
        }
    }

    fn call_begin(&mut self) {
        if let Some(m) = &self.m {
            let _ = m;
            funga_stroma_core::sched::note_guest_call();
        }
        self.seen_ticks = self.ticks.load(Ordering::Relaxed);
        self.call_ticks = 0;
        self.last_cpu = 0;
        self.call_wall = crate::opt::clock_ns().max(1);
        self.tick_wall = 0;
    }

    fn tick_cpu(&mut self) {
        let Some(m) = &self.m else {
            return;
        };
        if funga_stroma_core::sched::on_module_worker() {
            funga_stroma_core::sched::account_now();
            return;
        }
        if self.tick_wall != 0 && crate::opt::clock_ns().saturating_sub(self.tick_wall) < 200_000 {
            return;
        }
        let now = thread_cpu_ns();
        let add = if self.last_cpu == 0 {
            if self.call_wall != 0 {
                crate::opt::clock_ns().saturating_sub(self.call_wall)
            } else {
                0
            }
        } else {
            now.saturating_sub(self.last_cpu)
        };
        m.health.cpu_ns.fetch_add(add, Ordering::Relaxed);
        self.last_cpu = now;
        self.tick_wall = crate::opt::clock_ns().max(1);
    }

    fn tick_reset(&mut self) {
        self.last_cpu = thread_cpu_ns();
        self.tick_wall = crate::opt::clock_ns().max(1);
    }

    fn call_end(&mut self) {
        let Some(m) = &self.m else {
            return;
        };
        let since = m.health.queued_call_since_ns.swap(0, Ordering::Relaxed);
        if since != 0 {
            let now = m.sys.rt.now().0;
            m.health
                .total_call_slot_wait_ns
                .fetch_add(now.saturating_sub(since), Ordering::Relaxed);
        }
        if funga_stroma_core::sched::on_module_worker() {
            self.last_cpu = 0;
            self.call_wall = 0;
            self.tick_wall = 0;
            return;
        }
        let from = if self.tick_wall != 0 {
            self.tick_wall
        } else {
            self.call_wall
        };
        if from != 0 {
            m.health
                .cpu_ns
                .fetch_add(crate::opt::clock_ns().saturating_sub(from), Ordering::Relaxed);
        }
        self.last_cpu = 0;
        self.call_wall = 0;
        self.tick_wall = 0;
    }
}

impl ResourceLimiter for WtStoreData {
    fn instances(&self) -> usize {
        1
    }

    fn memories(&self) -> usize {
        1
    }

    fn tables(&self) -> usize {
        self.max_tables
    }

    fn memory_growing(&mut self, current: usize, desired: usize, _max: Option<usize>) -> Result<bool> {
        let Some(m) = &self.m else {
            return Ok(true);
        };
        let (Ok(cur), Ok(des)) = (i64::try_from(current), i64::try_from(desired)) else {
            self.record_refused();
            return Ok(false);
        };
        let Some(delta) = des.checked_sub(cur) else {
            self.record_refused();
            return Ok(false);
        };
        let ok = m.budget.reserve_guest(m, delta);
        if !ok {
            self.record_refused();
        }
        Ok(ok)
    }

    fn table_growing(&mut self, current: usize, desired: usize, _m: Option<usize>) -> Result<bool> {
        if desired > self.max_table_elements {
            self.record_refused();
            return Ok(false);
        }
        let Some(m) = &self.m else {
            return Ok(true);
        };
        let (Ok(cur), Ok(des)) = (i64::try_from(current), i64::try_from(desired)) else {
            self.record_refused();
            return Ok(false);
        };
        let Some(delta_elems) = des.checked_sub(cur) else {
            self.record_refused();
            return Ok(false);
        };
        let Some(delta_bytes) = delta_elems.checked_mul(8) else {
            self.record_refused();
            return Ok(false);
        };
        if delta_bytes > 0 {
            let ok = m.budget.reserve_guest(m, delta_bytes);
            if !ok {
                self.record_refused();
            }
            return Ok(ok);
        }
        Ok(true)
    }
}

pub(crate) struct EngineShard {
    pub(crate) engine: Engine,
    pub(crate) linker: Linker<WtStoreData>,
    pub(crate) preempt: Arc<dyn Fn() + Send + Sync>,
}

pub struct WtEngine {
    /// How often [`Self::tick_all`] was called.
    ticks: Arc<AtomicU64>,
    pub(crate) engine: Engine,
    pub cfg: WtConfig,
    pub(crate) linker: Linker<WtStoreData>,
    stack_pool: Option<Arc<StackPool>>,
    shards: Box<[std::sync::OnceLock<Arc<EngineShard>>]>,
    ticker: Option<Arc<Ticker>>,
    compile_count: AtomicU64,
}

/// How often the epoch thread ticks on after the last guest has left, before it sleeps. While calls come one after the other
/// it stays awake, and none of them has to wake it.
const TICKS_AFTER_THE_LAST: u32 = 20;

/// The epoch thread, which lets a guest be interrupted that never returns. It ticks while a guest is inside and sleeps
/// otherwise.
#[derive(Default)]
pub(crate) struct Ticker {
    /// The guests inside (low half), and how many have entered so far (high half, which may wrap). One word, as both change
    /// at each entry.
    entries: AtomicU64,
    /// The thread is about to sleep, or sleeps: whoever enters has to wake it.
    asleep: AtomicBool,
    stop: AtomicBool,
    ticks: AtomicU64,
    thread: std::sync::OnceLock<std::thread::Thread>,
}

impl Ticker {
    const ONE_IN: u64 = (1 << 32) | 1;

    fn is_somebody_inside(entries: u64) -> bool {
        entries as u32 != 0
    }

    /// Before a guest runs. Here and in [`Self::rest`] all is `SeqCst`: this writes `entries` and then reads `asleep`, the
    /// thread writes `asleep` and then reads `entries`, so that one of the two sees the other.
    fn enter(&self) {
        self.entries.fetch_add(Self::ONE_IN, Ordering::SeqCst);
        if self.asleep.load(Ordering::SeqCst) && self.asleep.swap(false, Ordering::SeqCst) {
            self.wake();
        }
    }
    fn leave(&self) {
        self.entries.fetch_sub(1, Ordering::SeqCst);
    }
    fn wake(&self) {
        if let Some(t) = self.thread.get() {
            t.unpark();
        }
    }
    fn end(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake();
    }

    /// Sleep until somebody enters, unless somebody has. The two hooks are for the test, which enters just there: before the
    /// thread says that it sleeps, and after it has seen nobody inside for the last time.
    fn rest(&self, before_saying: impl FnOnce(), before_sleeping: impl FnOnce()) {
        before_saying();
        self.asleep.store(true, Ordering::SeqCst);
        if !Self::is_somebody_inside(self.entries.load(Ordering::SeqCst)) && !self.stop.load(Ordering::SeqCst) {
            before_sleeping();
            std::thread::park();
        }
        self.asleep.store(false, Ordering::SeqCst);
    }

    /// `tick` says whether there still is an engine.
    fn run(&self, period: Duration, tick: impl Fn() -> bool) {
        let mut seen = self.entries.load(Ordering::SeqCst);
        let mut quiet = 0u32;
        while !self.stop.load(Ordering::SeqCst) {
            let now = self.entries.load(Ordering::SeqCst);
            // An entry that is over already counts as well.
            quiet = if Self::is_somebody_inside(now) || now != seen {
                0
            } else {
                quiet.saturating_add(1)
            };
            seen = now;
            if quiet > TICKS_AFTER_THE_LAST {
                self.rest(|| {}, || {});
                quiet = 0;
                continue;
            }
            std::thread::sleep(period);
            if !tick() {
                return;
            }
            self.ticks.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A guest's own way to the engine's [`Ticker`]: its count of references is this guest's alone, so that taking one at each
/// entry does not make all workers write to one place.
pub(crate) type TickerOfGuest = Arc<Arc<Ticker>>;

/// Held while a guest runs, also while it has yielded: until its call returns or is dropped.
struct Inside(Option<TickerOfGuest>);
impl Inside {
    fn new(t: Option<TickerOfGuest>) -> Inside {
        if let Some(t) = &t {
            t.enter();
        }
        Inside(t)
    }
}
impl Drop for Inside {
    fn drop(&mut self) {
        if let Some(t) = &self.0 {
            t.leave();
        }
    }
}

impl Drop for WtEngine {
    fn drop(&mut self) {
        if let Some(t) = &self.ticker {
            t.end();
        }
    }
}

fn make_config(cfg: WtConfig, stack_pool: Option<Arc<StackPool>>) -> Config {
    let mut c = Config::new();
    c.epoch_interruption(cfg.uses_epoch());
    c.consume_fuel(cfg.uses_fuel());
    c.parallel_compilation(cfg.parallel_compilation);
    if let Some(stack) = cfg.max_wasm_stack {
        c.max_wasm_stack(stack);
    }
    if cfg.untrusted_profile {
        c.cranelift_opt_level(OptLevel::SpeedAndSize);
        c.compiler_inlining(Inlining::No);
        c.table_lazy_init(true);
        c.memory_init_cow(true);
        c.wasm_backtrace_max_frames(std::num::NonZeroUsize::new(32));
        c.wasm_threads(false);
        c.wasm_shared_everything_threads(false);
        c.wasm_relaxed_simd(false);
        c.wasm_simd(false);
        c.wasm_memory64(false);
        c.wasm_multi_memory(false);
        c.wasm_gc(false);
        // `gc`, `function-references`, `exceptions`, and `component-model` Cargo features
        // are already disabled in `Cargo.toml`'s `wasmtime` dependency, so
        // `wasm_function_references`, `wasm_exceptions`, and `wasm_component_model` are compiled
        // out; we also avoid deprecated `wasm_legacy_exceptions`.
        c.wasm_tail_call(false);
        c.wasm_stack_switching(false);
        c.wasm_custom_page_sizes(false);
        c.wasm_wide_arithmetic(false);
    } else {
        c.cranelift_opt_level(OptLevel::Speed);
    }
    if let Some(pool) = stack_pool {
        c.with_host_stack(pool);
    }
    if cfg.small_mem {
        c.memory_reservation(64 << 20);
        c.memory_guard_size(64 << 10);
        c.memory_reservation_for_growth(16 << 20);
        c.guard_before_linear_memory(false);
    }
    c
}

impl WtEngine {
    pub(crate) fn try_shard(&self, idx: usize) -> Result<&Arc<EngineShard>, String> {
        let s = idx % EPOCH_SHARDS;
        let slot = self
            .shards
            .get(s)
            .ok_or_else(|| "invalid epoch shard index".to_string())?;
        if let Some(sh) = slot.get() {
            return Ok(sh);
        }
        let c = make_config(self.cfg, self.stack_pool.clone());
        let engine = Engine::new(&c).map_err(|e| format!("shard engine: {e}"))?;
        // This interface defines no host imports in `Linker`.
        let linker = Linker::new(&engine);
        let e2 = engine.clone();
        let preempt: Arc<dyn Fn() + Send + Sync> = Arc::new(move || e2.increment_epoch());
        let sh = Arc::new(EngineShard {
            engine,
            linker,
            preempt,
        });
        Ok(slot.get_or_init(|| sh))
    }

    pub fn tick_all(&self) {
        // Before the guests look.
        self.ticks.fetch_add(1, Ordering::Relaxed);
        self.engine.increment_epoch();
        for slot in self.shards.iter() {
            if let Some(sh) = slot.get() {
                sh.engine.increment_epoch();
            }
        }
    }

    /// How often the engine's own epoch thread has ticked ([`WtConfig::epoch_tick`]). It does so only while a guest runs and
    /// for a moment after.
    pub fn epoch_ticks(&self) -> u64 {
        self.ticker.as_ref().map_or(0, |t| t.ticks.load(Ordering::Relaxed))
    }

    fn ticker_of_guest(&self) -> Option<TickerOfGuest> {
        self.ticker.clone().map(Arc::new)
    }

    /// Total number of Cranelift module compilations performed on this engine.
    pub fn compile_count(&self) -> u64 {
        self.compile_count.load(Ordering::Relaxed)
    }

    /// Snapshot of all [`WtEngine`] counters.
    pub fn counter_snapshot(&self) -> WtEngineCounterSnapshot {
        let WtEngine {
            engine: _,
            cfg: _,
            linker: _,
            stack_pool: _,
            shards,
            ticker,
            ticks: _,
            compile_count,
        } = self;
        let initialized_shards = shards.iter().filter(|s| s.get().is_some()).count() as u64;
        WtEngineCounterSnapshot {
            compile_count: compile_count.load(Ordering::Relaxed),
            initialized_shards,
            has_ticker: ticker.is_some(),
        }
    }
}

/// Snapshot of all [`WtEngine`] counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WtEngineCounterSnapshot {
    pub compile_count: u64,
    pub initialized_shards: u64,
    pub has_ticker: bool,
}

pub fn try_engine(cfg: WtConfig) -> Result<Arc<WtEngine>, String> {
    let stack_pool = if crate::opt::get().fiberpool {
        Some(Arc::new(StackPool::default()))
    } else {
        None
    };
    let c = make_config(cfg, stack_pool.clone());
    let engine = Engine::new(&c).map_err(|e| format!("wasmtime engine: {e}"))?;
    // This interface defines no host imports in `Linker`.
    let linker = Linker::new(&engine);
    let shards = (0..EPOCH_SHARDS)
        .map(|_| std::sync::OnceLock::new())
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let ticker = (cfg.uses_epoch() && cfg.epoch_tick.is_some()).then(|| Arc::new(Ticker::default()));
    let wt = Arc::new(WtEngine {
        engine,
        cfg,
        linker,
        stack_pool,
        shards,
        ticker: ticker.clone(),
        ticks: Arc::default(),
        compile_count: AtomicU64::new(0),
    });
    if let (Some(period), Some(ticker)) = (cfg.epoch_tick, ticker) {
        let weak = Arc::downgrade(&wt);
        let t = ticker.clone();
        let started = std::thread::Builder::new().name("stroma-epoch".into()).spawn(move || {
            t.run(period, || match weak.upgrade() {
                Some(eng) => {
                    eng.tick_all();
                    true
                }
                None => false,
            })
        });
        if let Ok(h) = started {
            let _ = ticker.thread.set(h.thread().clone());
        }
    }
    Ok(wt)
}

pub fn engine(cfg: WtConfig) -> Result<Arc<WtEngine>, String> {
    try_engine(cfg)
}

#[derive(Default)]
pub(crate) struct StackPool {
    free: Arc<parking_lot::Mutex<Vec<(usize, usize)>>>,
}
struct PooledStack {
    base: usize,
    len: usize,
    pool: Arc<parking_lot::Mutex<Vec<(usize, usize)>>>,
}
const GUARD: usize = 64 << 10;

unsafe impl StackCreator for StackPool {
    fn new_stack(&self, size: usize, zeroed: bool) -> Result<Box<dyn StackMemory>, Error> {
        let page = 4096;
        let size = size.div_ceil(page) * page;
        let len = size + GUARD;
        let got = {
            let mut f = self.free.lock();
            f.iter().position(|x| x.1 == len).map(|i| f.swap_remove(i))
        };
        let base = match got {
            Some((b, _)) => {
                if zeroed {
                    unsafe {
                        std::ptr::write_bytes((b + GUARD) as *mut u8, 0, size);
                    }
                }
                b
            }
            None => unsafe {
                let p = libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                    -1,
                    0,
                );
                if p == libc::MAP_FAILED {
                    return Err(Error::msg("mmap fiber stack"));
                }
                libc::mprotect(p, GUARD, libc::PROT_NONE);
                p as usize
            },
        };
        Ok(Box::new(PooledStack {
            base,
            len,
            pool: self.free.clone(),
        }))
    }
}

unsafe impl StackMemory for PooledStack {
    fn top(&self) -> *mut u8 {
        (self.base + self.len) as *mut u8
    }
    fn range(&self) -> std::ops::Range<usize> {
        self.base + GUARD..self.base + self.len
    }
    fn guard_range(&self) -> std::ops::Range<*mut u8> {
        self.base as *mut u8..(self.base + GUARD) as *mut u8
    }
}

impl Drop for PooledStack {
    fn drop(&mut self) {
        self.pool.lock().push((self.base, self.len));
    }
}

pub fn ticker_wt(e: &Arc<WtEngine>, period: Duration) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let (e, s2) = (e.clone(), stop.clone());
    let _ = std::thread::Builder::new().name("epoch".into()).spawn(move || {
        while !s2.load(Ordering::Relaxed) {
            std::thread::sleep(period);
            e.tick_all();
        }
    });
    stop
}

pub fn thread_cpu_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

pub(crate) fn on_tick(data: &mut WtStoreData, async_: bool, tpc: u64) -> Result<UpdateDeadline> {
    let check_wall = |d: &WtStoreData| -> Result<()> {
        if d.turn_deadline_ns != 0 {
            let eff = d
                .turn_deadline_ns
                .saturating_add(d.paused_accum_ns.load(Ordering::Relaxed));
            if crate::opt::clock_ns() >= eff {
                return Err(Error::msg("wall-time limit exceeded"));
            }
        }
        Ok(())
    };
    let Some(m) = data.m.clone() else {
        check_wall(data)?;
        return Ok(UpdateDeadline::Continue(tpc));
    };
    if data.in_sync_leaf {
        if m.ctl.must_end() {
            return Err(Error::msg("killed by host"));
        }
        check_wall(data)?;
        return Ok(UpdateDeadline::Continue(tpc));
    }
    // An interrupt that somebody asked for, perhaps of another module on this engine, is no tick.
    let ticks = data.ticks.load(Ordering::Relaxed);
    let ticked = std::mem::replace(&mut data.seen_ticks, ticks) != ticks;
    m.health.ticks.fetch_add(u64::from(ticked), Ordering::Relaxed);
    data.tick_cpu();
    if m.ctl.must_end() {
        return Err(Error::msg("killed by host"));
    }
    if !data.in_stop.load(Ordering::Acquire) && m.ctl.preempt.load(Ordering::SeqCst) {
        return Err(Error::msg("killed by host: preempted for a control"));
    }
    check_wall(data)?;
    data.call_ticks = data.call_ticks.saturating_add(1);
    if m.ctl.pause.load(Ordering::SeqCst) {
        m.health.paused_now.store(true, Ordering::SeqCst);
        let pause_start = crate::opt::clock_ns();
        if async_ {
            let m2 = m.clone();
            let paused_accum = data.paused_accum_ns.clone();
            return Ok(UpdateDeadline::YieldCustom(
                tpc,
                Box::pin(async move {
                    while m2.ctl.pause.load(Ordering::SeqCst) && !m2.ctl.must_end() {
                        m2.sys.rt.sleep(Duration::from_millis(1)).await;
                    }
                    let elapsed = crate::opt::clock_ns().saturating_sub(pause_start);
                    paused_accum.fetch_add(elapsed, Ordering::Relaxed);
                    m2.health.paused_now.store(false, Ordering::SeqCst);
                }),
            ));
        }
        let mut g = m.ctl.pause_mx.lock();
        while m.ctl.pause.load(Ordering::SeqCst) && !m.ctl.must_end() {
            m.ctl.pause_cv.wait_for(g.inner(), Duration::from_millis(5));
        }
        let elapsed = crate::opt::clock_ns().saturating_sub(pause_start);
        data.paused_accum_ns.fetch_add(elapsed, Ordering::Relaxed);
        m.health.paused_now.store(false, Ordering::SeqCst);
        data.tick_reset();
        if m.ctl.must_end() {
            return Err(Error::msg("killed by host"));
        }
    }
    let th = m.ctl.throttle_pct.load(Ordering::Relaxed).min(95) as u64;
    if th > 0 && ticked {
        let sleep = Duration::from_micros(1000 * th / (100 - th));
        let sleep_ns = sleep.as_nanos().min(u64::MAX as u128) as u64;
        m.health.throttled_ns.fetch_add(sleep_ns, Ordering::Relaxed);
        data.paused_accum_ns.fetch_add(sleep_ns, Ordering::Relaxed);
        if async_ {
            let rt = m.sys.rt.clone();
            return Ok(UpdateDeadline::YieldCustom(
                tpc,
                Box::pin(async move { rt.sleep(sleep).await }),
            ));
        }
        std::thread::sleep(sleep);
        data.tick_reset();
    }
    if async_ && funga_stroma_core::sched::on_module_worker() && !funga_stroma_core::sched::should_yield() {
        return Ok(UpdateDeadline::Continue(tpc));
    }
    if async_ {
        Ok(UpdateDeadline::Yield(tpc))
    } else {
        Ok(UpdateDeadline::Continue(tpc))
    }
}

type ShardPreSlot = std::sync::OnceLock<Result<InstancePre<WtStoreData>, String>>;

pub(crate) struct WtFactory {
    pub(crate) e: Arc<WtEngine>,
    pub(crate) module: Module,
    pub(crate) pre: Result<InstancePre<WtStoreData>, String>,
    pub(crate) compile_ms: f64,
    serialized: std::sync::OnceLock<Result<Vec<u8>, String>>,
    shard_pres: Box<[ShardPreSlot]>,
}

impl WtFactory {
    pub(crate) fn compile(e: Arc<WtEngine>, bytes: &[u8]) -> Result<WtFactory, String> {
        // Validate module interface: refuse imports, unsupported formats, and `i64` exports.
        if e.cfg.untrusted_profile {
            let _ = crate::decl::validate_v2_wasm_untrusted(bytes, &crate::decl::WasmGateLimits::untrusted())?;
        } else {
            let _ = crate::decl::validate_v2_wasm(bytes)?;
        }
        let t0 = std::time::Instant::now();
        let module = Module::new(&e.engine, bytes).map_err(|x| x.to_string())?;
        e.compile_count.fetch_add(1, Ordering::Relaxed);
        let compile_ms = t0.elapsed().as_secs_f64() * 1e3;
        Self::from_module(e, module, compile_ms)
    }

    pub(crate) fn from_module(e: Arc<WtEngine>, module: Module, compile_ms: f64) -> Result<WtFactory, String> {
        let pre = e.linker.instantiate_pre(&module).map_err(|x| x.to_string());
        let shard_pres = (0..EPOCH_SHARDS)
            .map(|_| std::sync::OnceLock::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(WtFactory {
            e,
            module,
            pre,
            compile_ms,
            serialized: std::sync::OnceLock::new(),
            shard_pres,
        })
    }

    async fn instantiate_on_async(
        &self,
        engine: &Engine,
        pre: &Result<InstancePre<WtStoreData>, String>,
        st: HostState,
    ) -> Result<Box<dyn Guest>, String> {
        let cfg = self.e.cfg;
        let max_table_elements = st.m.caps.max_table_elements.min(cfg.max_table_elements);
        let store_data = WtStoreData::for_module(
            st.m.clone(),
            st.in_stop_flag.clone(),
            st.limiter_refused.clone(),
            max_table_elements,
            cfg.max_tables,
            self.e.ticks.clone(),
        );
        let mut store = Store::new(engine, store_data);
        store.limiter(|s| s as &mut dyn ResourceLimiter);
        if cfg.uses_epoch() {
            let tpc = cfg.ticks_per_check.max(1);
            store.set_epoch_deadline(tpc);
            let async_ = cfg.async_yield;
            store.epoch_deadline_callback(move |mut h| on_tick(h.data_mut(), async_, tpc));
        }
        let inst_now_ns = crate::opt::clock_ns();
        let inst_now_ms = inst_now_ns / 1_000_000;
        let inst_wall_ms = WtGuest::min_opt(cfg.max_wall_ms_per_turn, st.m.caps.max_wall_ms_per_turn);
        if let Some(ms) = inst_wall_ms {
            store.data_mut().paused_accum_ns.store(0, Ordering::Relaxed);
            store.data_mut().turn_deadline_ns = inst_now_ns.saturating_add(ms.saturating_mul(1_000_000));
        }
        let inst_turn_fuel = WtGuest::min_opt(cfg.max_fuel_per_turn, st.m.caps.max_fuel_per_turn);
        let (inst_win_cap, inst_win_ms) = match (cfg.max_fuel_per_window, st.m.caps.max_fuel_per_window) {
            (Some(a), Some(b)) => (Some(a.min(b)), cfg.fuel_window_ms.min(st.m.caps.fuel_window_ms)),
            (Some(a), None) => (Some(a), cfg.fuel_window_ms),
            (None, Some(b)) => (Some(b), st.m.caps.fuel_window_ms),
            (None, None) => (None, cfg.fuel_window_ms),
        };
        let inst_win_rem = inst_win_cap.map(|cap| st.m.remaining_window_fuel(inst_now_ms, cap, inst_win_ms));
        if inst_win_rem == Some(0) {
            return Err("built-in time limit (per-window CPU fuel exhausted during instantiation)".into());
        }
        let inst_budget = WtGuest::min_opt(inst_turn_fuel, inst_win_rem);
        if cfg.uses_fuel() {
            store
                .set_fuel(inst_budget.unwrap_or(u64::MAX))
                .map_err(|e| e.to_string())?;
            if cfg.async_yield && cfg.fuel_yield_interval > 0 {
                store
                    .fuel_async_yield_interval(Some(cfg.fuel_yield_interval))
                    .map_err(|e| e.to_string())?;
            }
        }
        let pre = pre.as_ref().map_err(Clone::clone)?;
        let ticker = self.e.ticker_of_guest();
        let inst_res = {
            let _inside = Inside::new(ticker.clone());
            if cfg.async_yield {
                pre.instantiate_async(&mut store).await
            } else {
                pre.instantiate(&mut store)
            }
        };
        store.data_mut().turn_deadline_ns = 0;
        if let Some(budget) = inst_budget
            && cfg.uses_fuel()
            && let Ok(remaining) = store.get_fuel()
        {
            let consumed = budget.saturating_sub(remaining);
            st.m.record_window_fuel(inst_now_ms, consumed, inst_win_ms);
        }
        let inst = inst_res.map_err(|e| {
            if store.data().limiter_refused.load(Ordering::Relaxed) > 0 {
                "module initial WASM memory exceeds budget".into()
            } else {
                map_err(e).to_string()
            }
        })?;
        let tpc = if cfg.uses_epoch() {
            cfg.ticks_per_check.max(1)
        } else {
            0
        };
        let fyi = if cfg.uses_fuel() { cfg.fuel_yield_interval } else { 0 };
        let mut g = WtGuest::new(st, store, inst, cfg, self.engine(), tpc, fyi)?;
        g.ticker = ticker;
        Ok(Box::new(g))
    }

    fn instantiate_on(
        &self,
        engine: &Engine,
        pre: &Result<InstancePre<WtStoreData>, String>,
        st: HostState,
    ) -> Result<Box<dyn Guest>, String> {
        funga_stroma_core::seam::block_on(self.instantiate_on_async(engine, pre, st))
    }
}

impl GuestFactory for WtFactory {
    fn engine(&self) -> &'static str {
        "wasmtime"
    }
    fn can_interrupt(&self) -> bool {
        let cfg = &self.e.cfg;
        // By fuel it stops now and then and is asked, or it runs out. Without either it has all that there is.
        let yields = cfg.async_yield && cfg.fuel_yield_interval > 0;
        let runs_out = cfg.max_fuel_per_turn.is_some() || cfg.max_fuel_per_window.is_some();
        cfg.uses_epoch() || (cfg.uses_fuel() && (yields || runs_out))
    }
    fn preempt_hook(&self) -> Option<(usize, Arc<dyn Fn() + Send + Sync>)> {
        if !self.e.cfg.uses_epoch() {
            return None;
        }
        let e = self.e.engine.clone();
        Some((Arc::as_ptr(&self.e) as usize, Arc::new(move || e.increment_epoch())))
    }
    fn preempt_target_for(&self, mod_id: u32) -> Option<(usize, Arc<dyn Fn() + Send + Sync>)> {
        if !self.e.cfg.uses_epoch() || !self.e.cfg.async_yield {
            return None;
        }
        let Ok(sh) = self.e.try_shard(mod_id as usize) else {
            return None;
        };
        Some((Arc::as_ptr(sh) as usize, sh.preempt.clone()))
    }
    fn instantiate(&self, st: HostState) -> Result<Box<dyn Guest>, String> {
        self.instantiate_on(&self.e.engine, &self.pre, st)
    }
    fn instantiate_sharded(&self, st: HostState, mod_id: u32) -> Result<Box<dyn Guest>, String> {
        funga_stroma_core::seam::block_on(self.instantiate_sharded_async(st, mod_id))
    }
    fn instantiate_async<'a>(&'a self, st: HostState) -> crate::guest::FactoryFut<'a> {
        Box::pin(async move { self.instantiate_on_async(&self.e.engine, &self.pre, st).await })
    }
    fn instantiate_sharded_async<'a>(&'a self, st: HostState, mod_id: u32) -> crate::guest::FactoryFut<'a> {
        Box::pin(async move {
            if !self.e.cfg.uses_epoch() || !self.e.cfg.async_yield {
                return self.instantiate_on_async(&self.e.engine, &self.pre, st).await;
            }
            let s = mod_id as usize % EPOCH_SHARDS;
            let sh = self.e.try_shard(s)?;
            let slot = self
                .shard_pres
                .get(s)
                .ok_or_else(|| "invalid epoch shard index".to_string())?;
            let pre = slot.get_or_init(|| {
                let bytes = self
                    .serialized
                    .get_or_init(|| self.module.serialize().map_err(|x| x.to_string()))
                    .as_ref()
                    .map_err(Clone::clone)?;
                let m = unsafe { Module::deserialize(&sh.engine, bytes) }.map_err(|x| x.to_string())?;
                sh.linker.instantiate_pre(&m).map_err(|x| x.to_string())
            });
            self.instantiate_on_async(&sh.engine, pre, st).await
        })
    }
    fn instantiate_bytes_async<'a>(
        &'a self,
        wasm_bytes: &'a [u8],
        st: HostState,
        mod_id: u32,
        use_shard: bool,
    ) -> crate::guest::FactoryFut<'a> {
        if wasm_bytes.is_empty() {
            return if use_shard {
                self.instantiate_sharded_async(st, mod_id)
            } else {
                self.instantiate_async(st)
            };
        }
        Box::pin(async move {
            if self.e.cfg.untrusted_profile {
                let _ = crate::decl::validate_v2_wasm_untrusted(wasm_bytes, &crate::decl::WasmGateLimits::untrusted())?;
            } else {
                let _ = crate::decl::validate_v2_wasm(wasm_bytes)?;
            }
            if use_shard && self.e.cfg.uses_epoch() && self.e.cfg.async_yield {
                let s = mod_id as usize % EPOCH_SHARDS;
                let sh = self.e.try_shard(s)?;
                let m = Module::new(&sh.engine, wasm_bytes).map_err(|x| x.to_string())?;
                self.e.compile_count.fetch_add(1, Ordering::Relaxed);
                let pre = sh.linker.instantiate_pre(&m).map_err(|x| x.to_string());
                self.instantiate_on_async(&sh.engine, &pre, st).await
            } else {
                let m = Module::new(&self.e.engine, wasm_bytes).map_err(|x| x.to_string())?;
                self.e.compile_count.fetch_add(1, Ordering::Relaxed);
                let pre = self.e.linker.instantiate_pre(&m).map_err(|x| x.to_string());
                self.instantiate_on_async(&self.e.engine, &pre, st).await
            }
        })
    }
}

pub(crate) fn map_err(e: Error) -> GuestErr {
    let s = format!("{e:#}");
    if e.downcast_ref::<Trap>() == Some(&Trap::OutOfFuel) {
        GuestErr::FuelExhausted(format!("built-in time limit (fuel exhausted): {s}"))
    } else if s.contains("wall-time limit") {
        GuestErr::WallTimeout(s)
    } else if s.contains("killed by host")
        || s.contains("built-in time limit")
        || e.downcast_ref::<Trap>() == Some(&Trap::Interrupt)
    {
        GuestErr::Interrupted(s)
    } else {
        GuestErr::Trap(s)
    }
}

async fn poll_killable<T>(
    m: Option<Arc<crate::module::ModShared>>,
    fut: impl std::future::Future<Output = Result<T>> + Send,
) -> Result<T> {
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(move |cx| {
        if let Some(ms) = &m
            && ms.ctl.must_end()
        {
            return std::task::Poll::Ready(Err(Error::msg("killed by host")));
        }
        fut.as_mut().poll(cx)
    })
    .await
}

// Wasmtime guest adapter (`i32`-only exports, no imports, disjoint `HostState`).

pub(crate) struct WtGuest {
    st: HostState,
    store: Store<WtStoreData>,
    mem: Memory,
    alloc: TypedFunc<i32, i32>,
    in_ptr: TypedFunc<(), i32>,
    enter: TypedFunc<(i32, i32), i32>,
    out_ptr: TypedFunc<(), i32>,
    panic_ptr: TypedFunc<(), i32>,
    panic_len: TypedFunc<(), i32>,
    cached_in_ptr: usize,
    cached_in_cap: usize,
    last_out_ptr: usize,
    last_out_len: usize,
    async_: bool,
    uses_fuel: bool,
    ticks_per_check: u64,
    fuel_yield_interval: u64,
    cfg_max_fuel_per_turn: Option<u64>,
    cfg_max_wall_ms_per_turn: Option<u64>,
    cfg_max_fuel_per_window: Option<u64>,
    cfg_fuel_window_ms: u64,
    active_turn_fuel: Option<u64>,
    engine: &'static str,
    ticker: Option<TickerOfGuest>,
}

impl WtGuest {
    fn new(
        st: HostState,
        mut store: Store<WtStoreData>,
        inst: Instance,
        cfg: WtConfig,
        engine: &'static str,
        ticks_per_check: u64,
        fuel_yield_interval: u64,
    ) -> Result<WtGuest, String> {
        let mem = inst
            .get_memory(&mut store, "memory")
            .ok_or_else(|| "export memory missing".to_string())?;
        let mem_max_pages = mem.ty(&store).maximum();
        *st.m.inst_mem_max_pages.lock() = mem_max_pages;
        let initial_bytes = mem.data_size(&store) as i64;
        let already_charged = st.m.account.guest();
        let delta = initial_bytes.saturating_sub(already_charged);
        if delta > 0 && !st.m.budget.reserve_guest(&st.m, delta) {
            st.limiter_refused.fetch_add(1, Ordering::Relaxed);
            st.m.account.inc_refused();
            return Err("module initial WASM memory exceeds budget".into());
        }
        let req1 = |store: &mut Store<WtStoreData>, name: &str| {
            inst.get_typed_func::<i32, i32>(&mut *store, name)
                .map_err(|e| format!("export {name}: {e}"))
        };
        let req0 = |store: &mut Store<WtStoreData>, name: &str| {
            inst.get_typed_func::<(), i32>(&mut *store, name)
                .map_err(|e| format!("export {name}: {e}"))
        };
        let alloc = req1(&mut store, "stroma2_alloc")?;
        let in_ptr = req0(&mut store, "stroma2_in_ptr")?;
        let enter = inst
            .get_typed_func::<(i32, i32), i32>(&mut store, "stroma2_enter")
            .map_err(|e| format!("export stroma2_enter: {e}"))?;
        let out_ptr = req0(&mut store, "stroma2_out_ptr")?;
        let panic_ptr = req0(&mut store, "stroma2_panic_ptr")?;
        let panic_len = req0(&mut store, "stroma2_panic_len")?;
        Ok(WtGuest {
            st,
            store,
            mem,
            alloc,
            in_ptr,
            enter,
            out_ptr,
            panic_ptr,
            panic_len,
            cached_in_ptr: 0,
            cached_in_cap: 0,
            last_out_ptr: 0,
            last_out_len: 0,
            async_: cfg.async_yield,
            uses_fuel: cfg.uses_fuel(),
            ticks_per_check,
            fuel_yield_interval,
            cfg_max_fuel_per_turn: cfg.max_fuel_per_turn,
            cfg_max_wall_ms_per_turn: cfg.max_wall_ms_per_turn,
            cfg_max_fuel_per_window: cfg.max_fuel_per_window,
            cfg_fuel_window_ms: cfg.fuel_window_ms,
            active_turn_fuel: None,
            engine,
            ticker: None,
        })
    }

    fn min_opt(a: Option<u64>, b: Option<u64>) -> Option<u64> {
        match (a, b) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (Some(x), None) => Some(x),
            (None, Some(y)) => Some(y),
            (None, None) => None,
        }
    }

    fn effective_window_limit(&self) -> (Option<u64>, u64) {
        let cap = Self::min_opt(self.cfg_max_fuel_per_window, self.st.m.caps.max_fuel_per_window);
        let win_ms = match (self.cfg_max_fuel_per_window, self.st.m.caps.max_fuel_per_window) {
            (Some(_), Some(_)) => self.cfg_fuel_window_ms.min(self.st.m.caps.fuel_window_ms),
            (Some(_), None) => self.cfg_fuel_window_ms,
            (None, Some(_)) => self.st.m.caps.fuel_window_ms,
            (None, None) => self.cfg_fuel_window_ms,
        };
        (cap, win_ms)
    }

    fn begin_turn_limits(&mut self) -> Result<(u64, u64), GuestErr> {
        let now_ns = crate::opt::clock_ns();
        let now_ms = now_ns / 1_000_000;
        let wall_ms = Self::min_opt(self.cfg_max_wall_ms_per_turn, self.st.m.caps.max_wall_ms_per_turn);
        {
            let d = self.store.data_mut();
            d.paused_accum_ns.store(0, Ordering::Relaxed);
            d.turn_deadline_ns = wall_ms.map_or(0, |ms| now_ns.saturating_add(ms.saturating_mul(1_000_000)));
        }
        if self.ticks_per_check > 0 {
            self.store.set_epoch_deadline(self.ticks_per_check);
        }
        let turn_fuel = Self::min_opt(self.cfg_max_fuel_per_turn, self.st.m.caps.max_fuel_per_turn);
        let (window_cap, window_ms) = self.effective_window_limit();
        let window_rem = window_cap.map(|cap| self.st.m.remaining_window_fuel(now_ms, cap, window_ms));
        if window_rem == Some(0) {
            self.store.data_mut().turn_deadline_ns = 0;
            return Err(GuestErr::FuelExhausted(
                "built-in time limit (per-window CPU fuel exhausted)".into(),
            ));
        }
        let effective_fuel = Self::min_opt(turn_fuel, window_rem);
        if self.uses_fuel {
            if let Some(budget) = effective_fuel {
                let _ = self.store.set_fuel(budget);
                self.active_turn_fuel = Some(budget);
            } else if self.async_ {
                let _ = self.store.set_fuel(u64::MAX);
                self.active_turn_fuel = None;
            } else {
                self.active_turn_fuel = None;
            }
        } else {
            self.active_turn_fuel = None;
        }
        Ok((now_ms, window_ms))
    }

    fn end_turn_limits(&mut self, started_ms: u64, window_ms: u64) {
        self.store.data_mut().turn_deadline_ns = 0;
        if let Some(budget) = self.active_turn_fuel.take()
            && self.uses_fuel
            && let Ok(remaining) = self.store.get_fuel()
        {
            let consumed = budget.saturating_sub(remaining);
            self.st.m.record_window_fuel(started_ms, consumed, window_ms);
        }
    }

    async fn call_func<P, R>(&mut self, f: TypedFunc<P, R>, args: P) -> Result<R, GuestErr>
    where
        P: WasmParams + Send + Sync + 'static,
        R: WasmResults + Send + Sync + 'static,
    {
        if self.st.m.ctl.must_end() {
            return Err(GuestErr::Interrupted("killed by host".into()));
        }
        if !self.st.in_stop && self.st.m.ctl.preempt.load(Ordering::SeqCst) {
            return Err(GuestErr::Interrupted("killed by host: preempted for a control".into()));
        }
        if !self.async_ && self.active_turn_fuel.is_none() && self.fuel_yield_interval > 0 {
            let _ = self.store.set_fuel(self.fuel_yield_interval);
        }
        let fuel_before = if self.fuel_yield_interval > 0 {
            self.store.get_fuel().ok()
        } else {
            None
        };
        self.store.data_mut().call_begin();
        let r = if self.async_ {
            let m = self.store.data().m.clone();
            poll_killable(m, f.call_async(&mut self.store, args)).await
        } else {
            f.call(&mut self.store, args)
        };
        self.store.data_mut().call_end();
        if let (Some(before), Ok(after)) = (fuel_before, self.store.get_fuel()) {
            let yields = before.saturating_sub(after) / self.fuel_yield_interval.max(1);
            if yields > 0 {
                self.st.m.health.ticks.fetch_add(yields, Ordering::Relaxed);
            }
        }
        r.map_err(map_err)
    }

    async fn read_guest_panic(&mut self) -> Option<String> {
        let ptr = self.call_func(self.panic_ptr.clone(), ()).await.ok()?;
        let len = self.call_func(self.panic_len.clone(), ()).await.ok()?;
        if ptr < 0 || len <= 0 {
            return None;
        }
        let start = ptr as usize;
        start.checked_add(len as usize)?;
        // Cut before it is copied: how long it is, the guest says.
        let end = start.checked_add((len as usize).min(crate::guest::MAX_TEXT_LEN))?;
        let bytes = self.mem.data(&self.store).get(start..end)?;
        Some(crate::module::cut_bytes(bytes))
    }
}

impl Guest for WtGuest {
    fn st(&mut self) -> HostStateGuard<'_> {
        HostStateGuard::Ref(&mut self.st)
    }

    fn enter<'a>(&'a mut self, entry_bytes: &'a [u8]) -> GFut<'a, EnterOutcome> {
        Box::pin(async move {
            self.last_out_ptr = 0;
            self.last_out_len = 0;
            // All that runs in a guest after its instantiation runs in here.
            let _inside = Inside::new(self.ticker.clone());
            let (turn_started_ms, window_ms) = self.begin_turn_limits()?;
            let res: Result<EnterOutcome, GuestErr> = async {
                let in_len = i32::try_from(entry_bytes.len())
                    .map_err(|_| GuestErr::Trap("entry buffer exceeds i32::MAX".into()))?;
                if entry_bytes.len() > self.cached_in_cap {
                    let want = entry_bytes.len().max(8192);
                    let want_i32 =
                        i32::try_from(want).map_err(|_| GuestErr::Trap("alloc size exceeds i32::MAX".into()))?;
                    let p = self.call_func(self.alloc.clone(), want_i32).await?;
                    if p < 0 {
                        return Err(GuestErr::Trap("stroma2_alloc returned negative pointer".into()));
                    }
                    let _ = self.in_ptr;
                    self.cached_in_ptr = p as usize;
                    self.cached_in_cap = want;
                }
                if !entry_bytes.is_empty() {
                    let end = self
                        .cached_in_ptr
                        .checked_add(entry_bytes.len())
                        .ok_or_else(|| GuestErr::Trap("ingress pointer overflow".into()))?;
                    self.mem
                        .data_mut(&mut self.store)
                        .get_mut(self.cached_in_ptr..end)
                        .ok_or_else(|| GuestErr::Trap("stroma2_alloc returned out-of-bounds slice".into()))?
                        .copy_from_slice(entry_bytes);
                }
                let ptr_i32 = i32::try_from(self.cached_in_ptr)
                    .map_err(|_| GuestErr::Trap("ingress pointer exceeds i32::MAX".into()))?;
                let rc = match self.call_func(self.enter.clone(), (ptr_i32, in_len)).await {
                    Ok(rc) => {
                        if self.cached_in_cap > funga_stroma::v2_wire::MAX_RETAINED_WIRE_CAP {
                            self.cached_in_cap = 0;
                        }
                        rc
                    }
                    Err(e) => {
                        self.cached_in_cap = 0;
                        return Err(e);
                    }
                };
                if entry_bytes.len() > MAX_RETAINED_WIRE_CAP {
                    self.cached_in_cap = 0;
                }
                if rc < 0 {
                    let panic_msg = self.read_guest_panic().await;
                    return Ok(EnterOutcome { rc, panic_msg });
                }
                let out_len = rc as usize;
                if out_len > 0 {
                    let op = if (self.async_ && self.uses_fuel)
                        || self.active_turn_fuel.is_some()
                        || self.store.data().turn_deadline_ns != 0
                        || self.st.m.ctl.pause.load(Ordering::Relaxed)
                        || self.st.m.ctl.throttle_pct.load(Ordering::Relaxed) > 0
                    {
                        self.call_func(self.out_ptr.clone(), ()).await?
                    } else {
                        if self.ticks_per_check > 0 {
                            self.store.set_epoch_deadline(self.ticks_per_check);
                        }
                        self.store.data_mut().in_sync_leaf = true;
                        let res = self.out_ptr.call(&mut self.store, ());
                        self.store.data_mut().in_sync_leaf = false;
                        res.map_err(map_err)?
                    };
                    if op < 0 {
                        return Err(GuestErr::Trap("stroma2_out_ptr returned negative pointer".into()));
                    }
                    let start = op as usize;
                    let end = start
                        .checked_add(out_len)
                        .ok_or_else(|| GuestErr::Trap("outbox pointer overflow".into()))?;
                    if self.mem.data(&self.store).get(start..end).is_none() {
                        return Err(GuestErr::Trap("outbox slice out of bounds".into()));
                    }
                    self.last_out_ptr = start;
                    self.last_out_len = out_len;
                }
                Ok(EnterOutcome { rc, panic_msg: None })
            }
            .await;
            self.end_turn_limits(turn_started_ms, window_ms);
            res
        })
    }

    fn st_and_outbox(&mut self) -> (HostStateGuard<'_>, &[u8]) {
        let end = self.last_out_ptr.saturating_add(self.last_out_len);
        let slice = self.mem.data(&self.store).get(self.last_out_ptr..end).unwrap_or(&[]);
        (HostStateGuard::Ref(&mut self.st), slice)
    }

    fn memory_bytes(&mut self) -> usize {
        self.mem.data_size(&self.store)
    }

    fn memory_max_pages(&self) -> Option<u64> {
        self.mem.ty(&self.store).maximum()
    }

    fn engine(&self) -> &'static str {
        self.engine
    }

    fn on_wake(&mut self) {
        if self.ticks_per_check > 0 {
            self.store.set_epoch_deadline(self.ticks_per_check);
        }
    }
}

/// Deterministically replay a `.strec` recording on Wasmtime, verifying interface version,
/// library version, module binary SHA-256, and byte-exact `Outbox` outputs on every recorded
/// entry while enforcing host-supplied `memory_strict` / `soft_bytes` limits.
pub fn replay_recording_with_limits(
    wasm_bytes: &[u8],
    rec_bytes: &[u8],
    engine: &Arc<WtEngine>,
    strict: bool,
    soft_bytes: u64,
) -> Result<Vec<Vec<u8>>, String> {
    let rec = ModuleRecording::from_bytes(rec_bytes)?;
    rec.verify_against_wasm(wasm_bytes)?;
    let parsed = if engine.cfg.untrusted_profile {
        crate::decl::read_v2_module_untrusted(wasm_bytes, &crate::decl::WasmGateLimits::untrusted())?
    } else {
        crate::decl::read_v2_module(wasm_bytes)?
    };
    let eff_strict = if engine.cfg.untrusted_profile { true } else { strict };
    let eff_soft = if engine.cfg.untrusted_profile {
        if soft_bytes == 0 {
            crate::decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
        } else {
            soft_bytes.min(crate::decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
        }
    } else {
        soft_bytes
    };
    let inst_bytes: std::borrow::Cow<'_, [u8]> = if eff_strict && eff_soft > 0 {
        std::borrow::Cow::Owned(crate::decl::cap_wasm_memory_max_bytes(wasm_bytes, eff_soft)?)
    } else {
        std::borrow::Cow::Borrowed(wasm_bytes)
    };
    let module = Module::new(&engine.engine, &inst_bytes).map_err(|e| e.to_string())?;
    let mut store = Store::new(
        &engine.engine,
        WtStoreData::standalone_with_limits(engine.cfg.max_table_elements, engine.cfg.max_tables),
    );
    store.limiter(|s| s as &mut dyn ResourceLimiter);
    if engine.cfg.uses_epoch() {
        let tpc = engine.cfg.ticks_per_check.max(1);
        store.set_epoch_deadline(tpc);
        let async_ = engine.cfg.async_yield;
        store.epoch_deadline_callback(move |mut h| on_tick(h.data_mut(), async_, tpc));
    }
    if engine.cfg.uses_fuel() {
        store
            .set_fuel(engine.cfg.max_fuel_per_turn.unwrap_or(u64::MAX))
            .map_err(|e| e.to_string())?;
        if engine.cfg.async_yield && engine.cfg.fuel_yield_interval > 0 {
            store
                .fuel_async_yield_interval(Some(engine.cfg.fuel_yield_interval))
                .map_err(|e| e.to_string())?;
        }
    }
    if let Some(ms) = engine.cfg.max_wall_ms_per_turn {
        let now_ns = crate::opt::clock_ns();
        store.data_mut().paused_accum_ns.store(0, Ordering::Relaxed);
        store.data_mut().turn_deadline_ns = now_ns.saturating_add(ms.saturating_mul(1_000_000));
    }
    let _inside = Inside::new(engine.ticker_of_guest());
    let inst = funga_stroma_core::seam::block_on(async {
        if engine.cfg.async_yield {
            engine.linker.instantiate_async(&mut store, &module).await
        } else {
            engine.linker.instantiate(&mut store, &module)
        }
    })
    .map_err(|e| map_err(e).to_string())?;
    store.data_mut().turn_deadline_ns = 0;
    let mem = inst
        .get_memory(&mut store, "memory")
        .ok_or_else(|| "export memory missing".to_string())?;
    let alloc = inst
        .get_typed_func::<i32, i32>(&mut store, "stroma2_alloc")
        .map_err(|e| e.to_string())?;
    let enter = inst
        .get_typed_func::<(i32, i32), i32>(&mut store, "stroma2_enter")
        .map_err(|e| e.to_string())?;
    let out_ptr = inst
        .get_typed_func::<(), i32>(&mut store, "stroma2_out_ptr")
        .map_err(|e| e.to_string())?;
    let _ = parsed;

    let mut outputs = Vec::with_capacity(rec.steps.len());
    for step in &rec.steps {
        if engine.cfg.uses_fuel() {
            let _ = store.set_fuel(engine.cfg.max_fuel_per_turn.unwrap_or(u64::MAX));
        }
        if let Some(ms) = engine.cfg.max_wall_ms_per_turn {
            let now_ns = crate::opt::clock_ns();
            store.data_mut().paused_accum_ns.store(0, Ordering::Relaxed);
            store.data_mut().turn_deadline_ns = now_ns.saturating_add(ms.saturating_mul(1_000_000));
            if engine.cfg.uses_epoch() {
                store.set_epoch_deadline(engine.cfg.ticks_per_check.max(1));
            }
        }
        let want = step.entry_bytes.len().max(8192);
        let want_i32 = i32::try_from(want).map_err(|_| "entry length overflow".to_string())?;
        let in_p = funga_stroma_core::seam::block_on(async {
            if engine.cfg.async_yield {
                alloc.call_async(&mut store, want_i32).await
            } else {
                alloc.call(&mut store, want_i32)
            }
        })
        .map_err(|e| format!("step {} stroma2_alloc: {e}", step.seq))?;
        if in_p < 0 {
            return Err(format!("step {} stroma2_alloc returned {in_p}", step.seq));
        }
        if !step.entry_bytes.is_empty() {
            let start = in_p as usize;
            let end = start
                .checked_add(step.entry_bytes.len())
                .ok_or_else(|| "entry slice overflow".to_string())?;
            mem.data_mut(&mut store)
                .get_mut(start..end)
                .ok_or_else(|| "entry slice out of bounds".to_string())?
                .copy_from_slice(&step.entry_bytes);
        }
        let len_i32 = i32::try_from(step.entry_bytes.len()).map_err(|_| "entry len overflow".to_string())?;
        let rc = funga_stroma_core::seam::block_on(async {
            if engine.cfg.async_yield {
                enter.call_async(&mut store, (in_p, len_i32)).await
            } else {
                enter.call(&mut store, (in_p, len_i32))
            }
        })
        .map_err(|e| format!("step {} stroma2_enter: {e}", step.seq))?;
        if rc != step.expected_rc {
            store.data_mut().turn_deadline_ns = 0;
            return Err(format!(
                "replay mismatch at step {}: expected rc {}, got {rc}",
                step.seq, step.expected_rc
            ));
        }
        let actual_out = if rc > 0 {
            let op = funga_stroma_core::seam::block_on(async {
                if engine.cfg.async_yield {
                    out_ptr.call_async(&mut store, ()).await
                } else {
                    out_ptr.call(&mut store, ())
                }
            })
            .map_err(|e| format!("step {} stroma2_out_ptr: {e}", step.seq))?;
            store.data_mut().turn_deadline_ns = 0;
            if op < 0 {
                return Err(format!("step {} negative out_ptr {op}", step.seq));
            }
            let start = op as usize;
            let end = start
                .checked_add(rc as usize)
                .ok_or_else(|| "outbox slice overflow".to_string())?;
            mem.data(&store)
                .get(start..end)
                .ok_or_else(|| "outbox slice out of bounds".to_string())?
                .to_vec()
        } else {
            store.data_mut().turn_deadline_ns = 0;
            Vec::new()
        };
        if actual_out != step.expected_outbox {
            return Err(format!(
                "replay outbox mismatch at step {} (expected {} bytes, got {} bytes)",
                step.seq,
                step.expected_outbox.len(),
                actual_out.len()
            ));
        }
        outputs.push(actual_out);
    }
    Ok(outputs)
}

/// Deterministically replay a `.strec` recording on Wasmtime.
/// On untrusted engines (`WtConfig::untrusted_plugin()`), host policy enforces `memory_strict = true`
/// capped at [`crate::decl::DEFAULT_UNTRUSTED_MEMORY_SOFT`] regardless of guest declaration.
pub fn replay_recording(wasm_bytes: &[u8], rec_bytes: &[u8], engine: &Arc<WtEngine>) -> Result<Vec<Vec<u8>>, String> {
    let parsed = if engine.cfg.untrusted_profile {
        crate::decl::read_v2_module_untrusted(wasm_bytes, &crate::decl::WasmGateLimits::untrusted())?
    } else {
        crate::decl::read_v2_module(wasm_bytes)?
    };
    let (strict, soft) = if engine.cfg.untrusted_profile {
        let cap = if parsed.decl.memory_soft() == 0 {
            crate::decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
        } else {
            parsed
                .decl
                .memory_soft()
                .min(crate::decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
        };
        (true, cap)
    } else {
        (parsed.decl.memory_strict(), parsed.decl.memory_soft())
    };
    replay_recording_with_limits(wasm_bytes, rec_bytes, engine, strict, soft)
}

#[cfg(test)]
mod ticker_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// Whoever enters while the thread falls asleep, at either of the two moments, is not left alone. Forced: the entry is
    /// made by the thread itself, just there.
    #[test]
    fn an_entry_while_the_thread_falls_asleep_keeps_it_awake() {
        for before_it_says_so in [true, false] {
            let t = Arc::new(Ticker::default());
            let (done, over) = std::sync::mpsc::channel();
            let t2 = t.clone();
            let h = std::thread::spawn(move || {
                let _ = t2.thread.set(std::thread::current());
                let enter = |now: bool| {
                    if now {
                        t2.enter()
                    }
                };
                t2.rest(|| enter(before_it_says_so), || enter(!before_it_says_so));
                done.send(()).unwrap();
            });
            assert!(
                over.recv_timeout(Duration::from_secs(10)).is_ok(),
                "it sleeps with a guest inside ({before_it_says_so})"
            );
            h.join().unwrap();
            assert!(!t.asleep.load(Ordering::SeqCst) && Ticker::is_somebody_inside(t.entries.load(Ordering::SeqCst)));
        }
    }

    /// It ticks while somebody is inside, sleeps when nobody is, wakes for the next, and ends when told to, also asleep.
    #[test]
    fn it_ticks_only_while_somebody_is_inside() {
        let t = Arc::new(Ticker::default());
        let t2 = t.clone();
        let h = std::thread::spawn(move || t2.run(Duration::from_millis(1), || true));
        t.thread.set(h.thread().clone()).unwrap();
        let until = |what: &str, done: &dyn Fn() -> bool| {
            let start = std::time::Instant::now();
            while !done() {
                assert!(start.elapsed() < Duration::from_secs(10), "waited for {what}");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let ticks = || t.ticks.load(Ordering::Relaxed);
        for _ in 0..3 {
            until("it to sleep", &|| t.asleep.load(Ordering::SeqCst));
            let at_rest = ticks();
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(ticks(), at_rest);
            t.enter();
            until("it to tick on and on", &|| {
                ticks() > at_rest + 2 * u64::from(TICKS_AFTER_THE_LAST)
            });
            t.leave();
        }
        until("it to sleep", &|| t.asleep.load(Ordering::SeqCst));
        t.end();
        h.join().unwrap();
    }
}
