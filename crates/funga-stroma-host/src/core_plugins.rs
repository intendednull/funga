//! Built-in core services registered through the public `funga_stroma::Plugin` trait.
//!
//! Every built-in service here (`TimePlugin`, `RandomPlugin`, `HealthPlugin`, `LogPlugin`,
//! `ModuleLoaderPlugin`, `SupervisionPlugin`, and the configurable bundle `CorePlugins`)
//! implements `funga_stroma::Plugin` using `Setup`'s public surface, and all published fact and
//! query wire types live in `funga_stroma::facts`.
pub use crate::module::LogBudget;
use crate::module::{Host, LogDropLedger, ReclaimRestart, log_ledger_for_sys};
pub use funga_stroma::facts::{
    ActorFactsEntry, ActorFactsReq, ActorFactsState, BindingFactEntry, BindingFactsReq, BindingFactsState, ClockFacts,
    CrashTraceReq, HealthPing, HealthState, LogDropCounts, LogEntry, LogHistory, ModuleFacts, ModuleFactsReq,
    ModuleFactsState, ModuleStatusReq, NowReq, PermissionRefusalEntry, RandomBytesReq, SlotFactsEntry, SlotFactsReq,
    SlotFactsState, SupervisionCmd, SupervisionState, TimeReq, WallNowReq,
};
use funga_stroma::{
    Batch, CallError, In, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, TimeReading, To,
    local_with, now_ns, time_now, wall_now_ns,
};
use funga_stroma_core::Readers;
use funga_stroma_core::seam::{ClockLedger, Either, Select2};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

fn spawn_notify_forwarder(
    sys: &funga_stroma_core::System,
    scope: funga_stroma_core::slot::ScopeId,
    name: &str,
    notify: Arc<funga_stroma_core::notify::Notify>,
    on_wake: impl Fn() + Send + 'static,
) {
    let rec = sys.new_actor(name, scope);
    if rec.stop.is_set() {
        sys.actor_finished(&rec, None);
        return;
    }
    let sys_c = sys.clone();
    let rec_c = rec.clone();
    // Register `listener` synchronously during `Plugin::build` before spawning the forwarder task
    // so an immediate post-mount event (e.g. `WallClockHandle::jump_by_ns` right after `CorePlugins`
    // mounts) cannot race ahead of the first task poll.
    let mut listener = notify.listener();
    let task_name = format!("aux-{name}");
    sys.rt.spawn(&task_name, async move {
        rec_c.running.store(true, Ordering::SeqCst);
        let mut stopw = rec_c.stop.wait();
        loop {
            if rec_c.stop.is_set() || sys_c.is_scope_closing(scope) {
                break;
            }
            let wait_f = std::pin::pin!(listener.changed());
            match (Select2 {
                a: &mut stopw,
                b: wait_f,
            })
            .await
            {
                Either::Left(()) => break,
                Either::Right(()) => {
                    if rec_c.stop.is_set() || sys_c.is_scope_closing(scope) {
                        break;
                    }
                    let _rg = funga_stroma_core::seam::enter_rt(sys_c.rt.clone());
                    let _sg = funga_stroma_core::seam::enter_sys(sys_c.sys_key());
                    on_wake();
                }
            }
        }
        rec_c.running.store(false, Ordering::SeqCst);
        sys_c.actor_finished(&rec_c, None);
    });
}

// TimePlugin (`core/Now@1`, `core/WallNow@1`, `core/Time@1`, `core/ClockFacts@1`)

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SyncClockFacts@1", key = (), reply = ())]
struct SyncClockFacts;

struct TimeGroupCtx {
    ledger: Arc<ClockLedger>,
    sync_queued: Arc<AtomicBool>,
}

fn refresh_clock_jumps(st: &mut ClockFacts, ledger: &ClockLedger) {
    let (wall_jumps, last_jump_ns, last_jump_mono_ms) = ledger.snapshot();
    st.wall_jumps = wall_jumps;
    st.last_jump_ns = last_jump_ns;
    st.last_jump_mono_ms = last_jump_mono_ms;
}

fn on_now(_req: In<NowReq>, st: &mut ClockFacts, ctx: Local<TimeGroupCtx>) -> Reply<u64> {
    st.time_queries = st.time_queries.saturating_add(1);
    refresh_clock_jumps(st, &ctx.ledger);
    Reply(now_ns())
}

fn on_wall_now(_req: In<WallNowReq>, st: &mut ClockFacts, ctx: Local<TimeGroupCtx>) -> Reply<i64> {
    st.time_queries = st.time_queries.saturating_add(1);
    refresh_clock_jumps(st, &ctx.ledger);
    Reply(wall_now_ns())
}

fn on_time(_req: In<TimeReq>, st: &mut ClockFacts, ctx: Local<TimeGroupCtx>) -> Reply<TimeReading> {
    st.time_queries = st.time_queries.saturating_add(1);
    refresh_clock_jumps(st, &ctx.ledger);
    Reply(time_now())
}

fn on_sync_clock_facts(_req: In<SyncClockFacts>, st: &mut ClockFacts, ctx: Local<TimeGroupCtx>) {
    ctx.sync_queued.store(false, Ordering::Release);
    refresh_clock_jumps(st, &ctx.ledger);
}

#[derive(Clone)]
pub struct TimeFace {
    pub now: To<NowReq>,
    pub wall_now: To<WallNowReq>,
    pub time: To<TimeReq>,
    pub clock_facts: Read<ClockFacts>,
    sync_send_failures: Arc<AtomicU64>,
}

impl TimeFace {
    /// Count of failed `SyncClockFacts` wakes that cleared `sync_queued` to retry.
    pub fn sync_send_failures(&self) -> u64 {
        self.sync_send_failures.load(Ordering::Relaxed)
    }
}

/// Core time service plugin (`core/Now@1`, `core/WallNow@1`, `core/Time@1`, `core/ClockFacts@1`),
/// implemented via public `funga_stroma::Plugin`.
#[derive(Default)]
pub struct TimePlugin;

impl Plugin for TimePlugin {
    type Face = TimeFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<TimeFace, SetupError> {
        let sys = funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys())
            .map_err(|e| SetupError::new("TimePlugin", e.to_string(), "mount TimePlugin inside an active runtime"))?;
        let scope = funga_stroma_core::seam::current_setup_scope();
        let ledger = sys.rt.clock_ledger().clone();
        let (wall_jumps, last_jump_ns, last_jump_mono_ms) = ledger.snapshot();
        let clock_facts = s.state_with(
            (),
            ClockFacts {
                wall_jumps,
                last_jump_ns,
                last_jump_mono_ms,
                time_queries: 0,
            },
        );
        let now = s.message::<NowReq>(());
        let wall_now = s.message::<WallNowReq>(());
        let time = s.message::<TimeReq>(());
        let sync_tx = s.private_message::<SyncClockFacts>(());
        let sync_queued = Arc::new(AtomicBool::new(false));
        let sync_send_failures = Arc::new(AtomicU64::new(0));
        let ledger_for_group = ledger.clone();
        let sq_for_group = sync_queued.clone();
        s.group(clock_facts)
            .local_with(move || TimeGroupCtx {
                ledger: ledger_for_group.clone(),
                sync_queued: sq_for_group.clone(),
            })
            .on(now, on_now)
            .on(wall_now, on_wall_now)
            .on(time, on_time)
            .on(sync_tx, on_sync_clock_facts);
        let sq_for_wake = sync_queued;
        let sf_for_wake = sync_send_failures.clone();
        spawn_notify_forwarder(&sys, scope, "time-clock-facts", ledger.notify(), move || {
            if !sq_for_wake.swap(true, Ordering::AcqRel) && sync_tx.try_send(SyncClockFacts).is_err() {
                sq_for_wake.store(false, Ordering::Release);
                sf_for_wake.fetch_add(1, Ordering::Relaxed);
            }
        });
        s.export("core/Now@1", now);
        s.export("core/WallNow@1", wall_now);
        s.export("core/Time@1", time);
        s.export("core/ClockFacts@1", clock_facts);
        Ok(TimeFace {
            now,
            wall_now,
            time,
            clock_facts: clock_facts.read_only(),
            sync_send_failures,
        })
    }
}

// RandomPlugin (`core/RandomBytes@1`)

const MAX_RANDOM_BYTES: usize = 4096;

/// Fill `buf` from the OS CSPRNG (`SYS_getrandom` on Linux, `/dev/urandom` fallback).
#[cfg(not(target_arch = "wasm32"))]
pub fn fill_os_csprng(buf: &mut [u8]) -> Result<(), String> {
    if buf.is_empty() {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        let mut off = 0usize;
        while off < buf.len() {
            let Some(slice) = buf.get_mut(off..) else {
                return Err("csprng slice offset out of range".into());
            };
            let n = unsafe { libc::syscall(libc::SYS_getrandom, slice.as_mut_ptr(), slice.len(), 0u32) };
            if n > 0 {
                off = off.saturating_add(n as usize);
            } else {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
        }
        if off == buf.len() {
            return Ok(());
        }
    }
    use std::io::Read as _;
    let mut f = std::fs::File::open("/dev/urandom").map_err(|e| format!("open /dev/urandom failed: {e}"))?;
    f.read_exact(buf)
        .map_err(|e| format!("read /dev/urandom failed: {e}"))?;
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
fn on_random(req: In<RandomBytesReq>) -> Result<Reply<Vec<u8>>, String> {
    let n = req.0 as usize;
    if n > MAX_RANDOM_BYTES {
        return Err(format!("requested {n} random bytes exceeds cap of {MAX_RANDOM_BYTES}"));
    }
    let mut out = vec![0u8; n];
    fill_os_csprng(&mut out)?;
    Ok(Reply(out))
}

#[derive(Clone)]
pub struct RandomFace {
    pub random_bytes: To<RandomBytesReq>,
}

/// Core CSPRNG service plugin (`core/RandomBytes@1`), implemented via public `funga_stroma::Plugin`.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub struct RandomPlugin;

#[cfg(not(target_arch = "wasm32"))]
impl Plugin for RandomPlugin {
    type Face = RandomFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RandomFace, SetupError> {
        let random_bytes = s.message::<RandomBytesReq>(());
        s.actor(on_random, (random_bytes,));
        s.export("core/RandomBytes@1", random_bytes);
        Ok(RandomFace { random_bytes })
    }
}

fn xorshift64_star(state: &mut u64) -> u64 {
    let mut x = *state;
    if x == 0 {
        x = 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    x.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

fn on_seeded_random(req: In<RandomBytesReq>, mut rng: Local<u64>) -> Result<Reply<Vec<u8>>, String> {
    let n = req.0 as usize;
    if n > MAX_RANDOM_BYTES {
        return Err(format!("requested {n} random bytes exceeds cap of {MAX_RANDOM_BYTES}"));
    }
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let word = xorshift64_star(&mut rng).to_le_bytes();
        let rem = n - out.len();
        let take = rem.min(8);
        if let Some(slice) = word.get(..take) {
            out.extend_from_slice(slice);
        }
    }
    Ok(Reply(out))
}

/// Deterministic seeded PRNG provider serving `core/RandomBytes@1`.
/// Substituting `SeededRandomPlugin::new(seed)` for `RandomPlugin` feeds deterministic bytes
/// to WASM modules requesting random bytes and to native callers via `RandomBytesReq`.
#[derive(Debug, Clone, Copy)]
pub struct SeededRandomPlugin {
    pub seed: u64,
}

impl SeededRandomPlugin {
    pub const fn new(seed: u64) -> Self {
        Self { seed }
    }
}

impl Plugin for SeededRandomPlugin {
    type Face = RandomFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RandomFace, SetupError> {
        let random_bytes = s.message::<RandomBytesReq>(());
        let init_seed = self.seed ^ 0x9E37_79B9_7F4A_7C15;
        let init_seed = if init_seed == 0 { 1 } else { init_seed };
        s.actor(on_seeded_random, (random_bytes, local_with(move || init_seed)));
        s.export("core/RandomBytes@1", random_bytes);
        Ok(RandomFace { random_bytes })
    }
}

// HealthPlugin (`core/Health@2`, `core/HealthPing@2`)

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/HealthTick@1", key = (), reply = ())]
struct HealthTick;

fn on_health_ping(_req: In<HealthPing>, st: &mut HealthState) -> Reply<HealthState> {
    let ns = now_ns();
    st.pings = st.pings.saturating_add(1);
    st.last_ping_ns = ns;
    st.uptime_ms = ns / 1_000_000;
    Reply(st.clone())
}

fn on_health_tick(_req: In<HealthTick>, st: &mut HealthState) {
    let mono_ms = now_ns() / 1_000_000;
    st.ticks = st.ticks.saturating_add(1);
    st.uptime_ms = mono_ms;
    st.last_tick_mono_ms = mono_ms;
}

#[derive(Clone)]
pub struct HealthFace {
    pub state: Read<HealthState>,
    pub ping: To<HealthPing>,
}

/// Core runtime health heartbeat plugin (`core/Health@2`, `core/HealthPing@2`), implemented via
/// public `funga_stroma::Plugin`.
///
/// On a real runtime it ticks only while somebody declared to read `core/Health@2` (an import, or an input of a handler):
/// a runtime at rest does nothing. `HealthPing` always answers with the state of this moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthPlugin {
    pub tick_interval: Duration,
}

impl Default for HealthPlugin {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(100),
        }
    }
}

impl HealthPlugin {
    pub const fn new() -> Self {
        Self {
            tick_interval: Duration::from_millis(100),
        }
    }

    pub const fn with_interval(tick_interval: Duration) -> Self {
        Self { tick_interval }
    }
}

/// Sends `tick` when the first reader comes and then every `period`, while there is one. Without readers it only waits.
async fn tick_while_read<M>(rt: funga_stroma_core::Rt, readers: Readers, period: Duration, to: To<M>, tick: M)
where
    M: funga_stroma::RequestKind + funga_stroma::Codec + Clone + Send + Sync + 'static,
    M::Reply: funga_stroma::Codec,
{
    let mut changed = readers.changed().listener();
    loop {
        while !readers.any() {
            changed.changed().await;
        }
        match to.try_send(tick.clone()) {
            Ok(()) | Err(CallError::Full | CallError::DroppedOldest | CallError::Superseded) => {}
            Err(_) => return,
        }
        rt.sleep_periodic(period).await;
    }
}

fn readers_of(sys: &funga_stroma_core::System, plugin: &'static str, slot: u64) -> Result<Readers, SetupError> {
    sys.readers(slot, funga_stroma_core::seam::current_setup_scope())
        .map_err(|e| SetupError::new(plugin, e.to_string(), "mount it as a plugin of its own"))
}

fn no_task(plugin: &'static str, e: &CallError) -> SetupError {
    SetupError::new(plugin, e.to_string(), "mount it on a runtime with native workers")
}

impl Plugin for HealthPlugin {
    type Face = HealthFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<HealthFace, SetupError> {
        let init_ms = now_ns() / 1_000_000;
        let state = s.state_with(
            (),
            HealthState {
                pings: 0,
                last_ping_ns: 0,
                ticks: 0,
                uptime_ms: init_ms,
                last_tick_mono_ms: 0,
            },
        );
        let ping = s.message::<HealthPing>(());
        let tick = s.private_message::<HealthTick>(());
        s.group(state).on(ping, on_health_ping).on(tick, on_health_tick);
        if self.tick_interval.is_zero() {
            // Only `HealthPing`.
        } else if s.is_stepped() {
            // `TimerClass::Periodic`: stepped `run_until_settled` settles cleanly while
            // `advance_by` advances `ticks`, `uptime_ms`, and `last_tick_mono_ms`.
            s.every(self.tick_interval, tick, HealthTick);
        } else {
            let sys = funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).map_err(|e| {
                SetupError::new(
                    "HealthPlugin",
                    e.to_string(),
                    "mount HealthPlugin inside an active runtime",
                )
            })?;
            let readers = readers_of(&sys, "HealthPlugin", state.slot_id())?;
            s.native_tasks()
                .spawn(
                    "health-tick",
                    tick_while_read(sys.rt.clone(), readers, self.tick_interval, tick, HealthTick),
                )
                .map_err(|e| no_task("HealthPlugin", &e))?;
        }
        s.export("core/Health@2", state);
        s.export("core/HealthPing@2", ping);
        Ok(HealthFace {
            state: state.read_only(),
            ping,
        })
    }
}

// LogPlugin (`core/Log@1`, `core/LogHistory@2`)

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SyncLogDrops@1", key = (), reply = ())]
struct SyncLogDrops;

struct LogGroupCtx {
    ledger: Arc<LogDropLedger>,
    sync_queued: Arc<AtomicBool>,
}

fn sync_log_drop_snapshot(history: &mut LogHistory, ledger: &LogDropLedger) {
    let (total_dropped_lines, total_dropped_bytes, dropped_by_module) = ledger.snapshot();
    history.total_dropped_lines = total_dropped_lines;
    history.total_dropped_bytes = total_dropped_bytes;
    history.dropped_by_module = dropped_by_module;
}

const LOG_HISTORY_TOTAL_CAP: usize = 1024;
const LOG_HISTORY_PER_MODULE_CAP: usize = 64;

fn evict_oldest_for_module(entries: &mut Vec<LogEntry>, module: &str) {
    if let Some(pos) = entries.iter().position(|e| e.module == module) {
        entries.remove(pos);
    }
}

fn evict_from_heaviest_module(entries: &mut Vec<LogEntry>) {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for e in entries.iter() {
        let c = counts.entry(e.module.as_str()).or_insert(0);
        *c = c.saturating_add(1);
    }
    if let Some((heaviest, _)) = counts.into_iter().max_by_key(|&(_, count)| count) {
        let victim = heaviest.to_string();
        evict_oldest_for_module(entries, &victim);
    }
}

fn on_log_entry(batch: Batch<LogEntry>, history: &mut LogHistory, ctx: Local<LogGroupCtx>) {
    for entry in batch {
        history.total_lines = history.total_lines.saturating_add(1);
        let mod_count = history.entries.iter().filter(|e| e.module == entry.module).count();
        if mod_count >= LOG_HISTORY_PER_MODULE_CAP {
            evict_oldest_for_module(&mut history.entries, &entry.module);
        }
        if history.entries.len() >= LOG_HISTORY_TOTAL_CAP {
            evict_from_heaviest_module(&mut history.entries);
        }
        history.entries.push(entry);
    }
    sync_log_drop_snapshot(history, &ctx.ledger);
}

fn on_sync_log_drops(_batch: Batch<SyncLogDrops>, history: &mut LogHistory, ctx: Local<LogGroupCtx>) {
    ctx.sync_queued.store(false, Ordering::Release);
    sync_log_drop_snapshot(history, &ctx.ledger);
}

#[derive(Clone)]
pub struct LogFace {
    pub log: To<LogEntry>,
    pub history: Read<LogHistory>,
    sync_send_failures: Arc<AtomicU64>,
}

impl LogFace {
    /// Count of failed `SyncLogDrops` wakes that cleared `sync_queued` to retry.
    pub fn sync_send_failures(&self) -> u64 {
        self.sync_send_failures.load(Ordering::Relaxed)
    }
}

/// Core log service plugin (`core/Log@1`, `core/LogHistory@2`), implemented via public `funga_stroma::Plugin`.
///
/// Logging requires no permission grant. Per-module line/byte rates are bounded by [`LogBudget`]
/// and dropped lines/bytes are published in `LogHistory` and `ModuleFacts`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogPlugin {
    pub budget: Option<LogBudget>,
}

impl LogPlugin {
    pub const fn new() -> Self {
        Self { budget: None }
    }

    pub const fn with_budget(budget: LogBudget) -> Self {
        Self { budget: Some(budget) }
    }
}

impl Plugin for LogPlugin {
    type Face = LogFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<LogFace, SetupError> {
        let sys = funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys())
            .map_err(|e| SetupError::new("LogPlugin", e.to_string(), "mount LogPlugin inside an active runtime"))?;
        let scope = funga_stroma_core::seam::current_setup_scope();
        let ledger = log_ledger_for_sys(sys.sys_key());
        if let Some(budget) = self.budget {
            ledger.set_budget(budget);
        }
        let (total_dropped_lines, total_dropped_bytes, dropped_by_module) = ledger.snapshot();
        let log = s.message::<LogEntry>(());
        let sync_drops = s.private_message::<SyncLogDrops>(());
        let history = s.state_with(
            (),
            LogHistory {
                entries: Vec::new(),
                total_lines: 0,
                total_dropped_lines,
                total_dropped_bytes,
                dropped_by_module,
            },
        );
        let sync_queued = Arc::new(AtomicBool::new(false));
        let sync_send_failures = Arc::new(AtomicU64::new(0));
        let ledger_for_group = ledger.clone();
        let sq_for_group = sync_queued.clone();
        s.group(history)
            .local_with(move || LogGroupCtx {
                ledger: ledger_for_group.clone(),
                sync_queued: sq_for_group.clone(),
            })
            .on(log, on_log_entry)
            .on(sync_drops, on_sync_log_drops);
        let sq_for_wake = sync_queued;
        let sf_for_wake = sync_send_failures.clone();
        spawn_notify_forwarder(&sys, scope, "log-drop-sync", ledger.notify.clone(), move || {
            if !sq_for_wake.swap(true, Ordering::AcqRel) && sync_drops.try_send(SyncLogDrops).is_err() {
                sq_for_wake.store(false, Ordering::Release);
                sf_for_wake.fetch_add(1, Ordering::Relaxed);
            }
        });
        s.export("core/Log@1", log);
        s.export("core/LogHistory@2", history);
        Ok(LogFace {
            log,
            history: history.read_only(),
            sync_send_failures,
        })
    }
}

// ModuleLoaderPlugin

/// RAII cleanup guard held in `ModuleLoaderPlugin`'s actor `Local`: removing `ModuleLoaderPlugin`
/// (or `CorePlugins`) automatically stops and unloads every module loaded through its `Host`.
struct LoaderCleanupGuard(Arc<Host>);

impl Drop for LoaderCleanupGuard {
    fn drop(&mut self) {
        let mods = self.0.registry.all();
        #[cfg(target_arch = "wasm32")]
        {
            for m in mods {
                self.0.unload_nowait(&m);
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if self.0.sys.rt.is_single_threaded() {
                for m in mods {
                    self.0.unload_nowait(&m);
                }
            } else {
                for m in mods {
                    let _ = self.0.unload(&m, std::time::Duration::from_secs(3));
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SyncBindingFacts@1", key = (), reply = ())]
struct SyncBindingFacts;

struct BindingFactsCtx {
    host: Arc<Host>,
    sync_queued: Arc<AtomicBool>,
}

fn on_sync_binding_facts(_batch: Batch<SyncBindingFacts>, st: &mut BindingFactsState, ctx: Local<BindingFactsCtx>) {
    ctx.sync_queued.store(false, Ordering::Release);
    *st = ctx.host.binding_facts();
}

fn on_binding_facts_req(
    _req: In<BindingFactsReq>,
    st: &mut BindingFactsState,
    ctx: Local<BindingFactsCtx>,
) -> Reply<BindingFactsState> {
    ctx.sync_queued.store(false, Ordering::Release);
    let snap = ctx.host.binding_facts();
    *st = snap.clone();
    Reply(snap)
}

fn on_module_status(req: In<ModuleStatusReq>, guard: Local<LoaderCleanupGuard>) -> Reply<String> {
    let status = match guard.0.registry.by_name(&req.0) {
        Some(m) => format!("{:?}", guard.0.status(&m)),
        None => "NotFound".into(),
    };
    Reply(status)
}

fn on_crash_trace(req: In<CrashTraceReq>, host: Local<Arc<Host>>) -> Reply<Option<String>> {
    let trace = host.registry.by_name(&req.0).and_then(|m| host.crash_trace(&m));
    Reply(trace)
}

fn on_module_facts(req: In<ModuleFactsReq>, host: Local<Arc<Host>>) -> Reply<Option<ModuleFacts>> {
    let facts = host.registry.by_name(&req.0).map(|m| host.module_facts(&m));
    Reply(facts)
}

#[derive(Clone)]
pub struct ModuleLoaderFace {
    pub host: Host,
    pub status: To<ModuleStatusReq>,
    pub crash_trace: To<CrashTraceReq>,
    pub facts: To<ModuleFactsReq>,
    pub binding_facts: Read<BindingFactsState>,
    pub binding_facts_req: To<BindingFactsReq>,
    binding_sync_failures: Arc<AtomicU64>,
}

impl ModuleLoaderFace {
    /// Count of failed `SyncBindingFacts` wakes that cleared `sync_queued` to retry.
    pub fn binding_sync_failures(&self) -> u64 {
        self.binding_sync_failures.load(Ordering::Relaxed)
    }
}

/// Core WASM module-loader plugin (`core/ModuleStatus@1` + `core/CrashTrace@1` +
/// `core/ModuleFactsReq@2` + `core/BindingFacts@1` + `core/BindingFactsReq@1` + `Host`),
/// implemented via public `funga_stroma::Plugin`.
pub struct ModuleLoaderPlugin {
    pub memory_budget: i64,
}

impl Default for ModuleLoaderPlugin {
    fn default() -> Self {
        Self {
            memory_budget: 64 << 20,
        }
    }
}

impl Plugin for ModuleLoaderPlugin {
    type Face = ModuleLoaderFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ModuleLoaderFace, SetupError> {
        let sys = funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).map_err(|e| {
            SetupError::new(
                "ModuleLoaderPlugin",
                e.to_string(),
                "mount ModuleLoaderPlugin inside an active runtime",
            )
        })?;
        let scope = funga_stroma_core::seam::current_setup_scope();
        let host = Host::new(sys.clone(), self.memory_budget);
        let host_arc = Arc::new(host.clone());
        let status = s.message::<ModuleStatusReq>(());
        let crash_trace = s.message::<CrashTraceReq>(());
        let facts = s.message::<ModuleFactsReq>(());
        let binding_facts = s.state_with((), host.binding_facts());
        let binding_facts_req = s.message::<BindingFactsReq>(());
        let sync_bindings = s.private_message::<SyncBindingFacts>(());
        let sync_queued = Arc::new(AtomicBool::new(false));
        let binding_sync_failures = Arc::new(AtomicU64::new(0));
        let h_bind = host_arc.clone();
        let sq_bind = sync_queued.clone();
        s.group(binding_facts)
            .local_with(move || BindingFactsCtx {
                host: h_bind.clone(),
                sync_queued: sq_bind.clone(),
            })
            .on(sync_bindings, on_sync_binding_facts)
            .on(binding_facts_req, on_binding_facts_req);
        let sq_wake = sync_queued;
        let sf_wake = binding_sync_failures.clone();
        spawn_notify_forwarder(
            &sys,
            scope,
            "loader-binding-facts",
            host_arc.registry.binding_notify.clone(),
            move || {
                if !sq_wake.swap(true, Ordering::AcqRel) && sync_bindings.try_send(SyncBindingFacts).is_err() {
                    sq_wake.store(false, Ordering::Release);
                    sf_wake.fetch_add(1, Ordering::Relaxed);
                }
            },
        );
        let h1 = host_arc.clone();
        s.actor(
            on_module_status,
            (status, local_with(move || LoaderCleanupGuard(h1.clone()))),
        );
        let h2 = host_arc.clone();
        s.actor(on_crash_trace, (crash_trace, local_with(move || h2.clone())));
        let h3 = host_arc;
        s.actor(on_module_facts, (facts, local_with(move || h3.clone())));
        s.export("core/ModuleStatus@1", status);
        s.export("core/CrashTrace@1", crash_trace);
        s.export("core/ModuleFactsReq@2", facts);
        s.export("core/BindingFacts@1", binding_facts);
        s.export("core/BindingFactsReq@1", binding_facts_req);
        Ok(ModuleLoaderFace {
            host,
            status,
            crash_trace,
            facts,
            binding_facts: binding_facts.read_only(),
            binding_facts_req,
            binding_sync_failures,
        })
    }
}

// SupervisionPlugin

/// Configuration for `SupervisionPlugin`.
///
/// The host does not automatically kill a callee for running long: callers enforce their own
/// deadlines via `ask_timeout` (`CallError::Deadline`), while `slow_call_threshold` is
/// observation-only (reported in `SupervisionState::slow_calls` without killing, counting as a
/// failure, or quarantining). Stopping or killing a module is always explicit via
/// `SupervisionCmd::Kill` or `host.kill`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisionConfig {
    /// Observation-only threshold above which an active guest call is reported in
    /// `SupervisionState::slow_calls` (does not kill the module or count as a failure).
    pub slow_call_threshold: Option<Duration>,
    /// Failure count (traps/crashes plus explicit `ReportFailure`, excluding requested restarts and
    /// slow calls) at which a module is quarantined until explicitly unquarantined.
    pub max_failures: u32,
    /// On real runtimes: how often facts are gathered while somebody reads them (slot and actor facts 50 times more seldom
    /// with more than 256 slots), and how often it looks while a call is slow. Without readers and slow calls nothing is
    /// done by the clock: a crash and the first of the calls give notice. Zero: nothing at all without a command. Stepped
    /// runtimes look only when told to, by `SupervisionCmd::Tick`.
    pub poll_interval: Duration,
}

impl Default for SupervisionConfig {
    fn default() -> Self {
        Self {
            slow_call_threshold: Some(Duration::from_secs(5)),
            max_failures: 3,
            poll_interval: Duration::from_millis(20),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/UpdateModuleFacts@2", key = (), reply = ())]
struct UpdateModuleFacts(ModuleFactsState);

fn on_update_module_facts(req: In<UpdateModuleFacts>) -> (Out<ModuleFactsState>, Reply<()>) {
    (Out(req.into_inner().0), Reply(()))
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/UpdateSlotFacts@1", key = (), reply = ())]
struct UpdateSlotFacts(SlotFactsState);

fn on_update_slot_facts(req: In<UpdateSlotFacts>) -> (Out<SlotFactsState>, Reply<()>) {
    (Out(req.into_inner().0), Reply(()))
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/UpdateActorFacts@1", key = (), reply = ())]
struct UpdateActorFacts(ActorFactsState);

fn on_update_actor_facts(req: In<UpdateActorFacts>) -> (Out<ActorFactsState>, Reply<()>) {
    (Out(req.into_inner().0), Reply(()))
}

/// Look after the modules, and gather the facts that are due. The answer: after how many nanoseconds to look again, or
/// `None` if there is no reason to unless notice is given.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SupervisionLook@1", key = (), reply = Option<u64>)]
struct Look;

/// What the supervision has done so far ([`SupervisionFace::work`]). While nothing happens and nobody reads, none grows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SupervisionWork {
    /// How often it looked at the modules, by itself or because of `SupervisionCmd::Tick`.
    pub looks: u64,
    /// How often it gathered one of the three kinds of facts.
    pub gatherings: u64,
    /// How often it sent one on to be written.
    pub writes: u64,
}

#[derive(Default)]
struct WorkCount {
    looks: AtomicU64,
    gatherings: AtomicU64,
    writes: AtomicU64,
}

/// One kind of facts, on a real runtime: who reads it, what was written last, and when it is gathered next.
#[derive(Clone)]
struct Published<S: funga_stroma::StateKind> {
    last: Read<S>,
    readers: Readers,
    due: Option<u64>,
}

impl<S: funga_stroma::StateKind + funga_stroma::Codec> Published<S> {
    /// Whether to gather now. The first reader does not wait for the next turn.
    fn is_due(&mut self, now: u64, every: Duration) -> bool {
        if !self.readers.any() {
            self.due = None;
            return false;
        }
        if self.due.is_some_and(|d| now < d) {
            return false;
        }
        self.due = Some(now.saturating_add(nanos(every)));
        true
    }
    fn differs(&self, differ: impl FnOnce(&S) -> bool) -> bool {
        self.last.read(differ).ok().flatten().unwrap_or(true)
    }
}

/// What the supervision looks at by itself, on a real runtime.
#[derive(Clone)]
struct Watched {
    modules: Published<ModuleFactsState>,
    slots: Published<SlotFactsState>,
    actors: Published<ActorFactsState>,
    scope: funga_stroma_core::slot::ScopeId,
}

struct SupRuntime {
    host: Host,
    cfg: SupervisionConfig,
    /// Last observed `traps` counter per module ID (never double-counts kills or requested restarts).
    seen_traps: HashMap<u32, u64>,
    work: Arc<WorkCount>,
    watched: Option<Watched>,
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

fn collect_module_facts(host: &Host) -> ModuleFactsState {
    let mut modules = BTreeMap::new();
    for m in host.registry.all() {
        modules.insert(m.name.clone(), m.facts());
    }
    ModuleFactsState { modules }
}

fn collect_actor_facts(host: &Host) -> ActorFactsState {
    let mut actors = BTreeMap::new();
    for af in host.sys.actor_facts() {
        let funga_stroma_core::ActorFacts {
            id,
            owner_module,
            name,
            runs,
            errors,
            crashes,
            restarts,
            skipped_missing_dep,
            failed_missing_dep,
            waited_missing_dep,
            stale_dropped,
            staged_suspensions,
            max_staged_suspensions,
            last_error,
        } = af;
        actors.insert(
            id,
            ActorFactsEntry {
                actor_id: id,
                owner_module,
                label: name,
                runs,
                errors,
                crashes,
                restarts,
                skipped_missing_dep,
                failed_missing_dep,
                waited_missing_dep,
                stale_dropped,
                staged_suspensions,
                max_staged_suspensions,
                last_error,
            },
        );
    }
    ActorFactsState { actors }
}

fn collect_slot_facts(host: &Host) -> SlotFactsState {
    let sys = &host.sys;
    let mut slots = BTreeMap::new();
    for d in sys.detailed_slot_facts() {
        let funga_stroma_core::system::DetailedSlotFacts {
            label,
            kind,
            key_hex,
            shape,
            status,
            owner_module,
            accepted,
            answered,
            failed,
            timed_out,
            drops_full,
            dropped_oldest,
            superseded,
            max_depth,
            decode_failures,
            noop_publishes,
            calls,
            inflight,
            max_call_ms,
            total_call_us,
        } = d;
        slots.insert(
            label,
            SlotFactsEntry {
                kind,
                key_hex,
                shape,
                status,
                owner_module,
                accepted,
                answered,
                failed,
                timed_out,
                drops_full,
                dropped_oldest,
                superseded,
                max_depth,
                decode_failures,
                noop_publishes,
                calls,
                inflight,
                max_call_ms,
                total_call_us,
            },
        );
    }
    SlotFactsState {
        slots,
        total_submitted: sys.ledger.submitted.load(Ordering::Relaxed),
        total_answered: sys.ledger.answered.load(Ordering::Relaxed),
        total_failed: sys.ledger.failed.load(Ordering::Relaxed),
        total_refused: sys.ledger.refused.load(Ordering::Relaxed),
        total_dropped: sys.ledger.dropped.load(Ordering::Relaxed),
        total_silent: sys.ledger.silent.load(Ordering::Relaxed),
        total_noop_publishes: sys.noop_publishes.load(Ordering::Relaxed),
        total_decode_failures: sys.total_decode_failures(),
        uncommitted_timer_wait_errors: sys.uncommitted_timer_wait_errors(),
        commit_send_failures: sys.commit_send_failures(),
        snapshot_held_bytes: sys.snapshot_held_bytes.load(Ordering::Relaxed) as u64,
        total_charged_host_bytes: sys.account_totals.host(),
        grant_checks: host.grants.checks(),
        grant_denials: host.grants.denials(),
        grant_version: host.grants.version(),
    }
}

async fn on_slot_facts_req(
    _req: In<SlotFactsReq>,
    host: Local<Host>,
    slot_facts_tx: To<UpdateSlotFacts>,
) -> Reply<SlotFactsState> {
    let snap = collect_slot_facts(&host);
    let _ = slot_facts_tx.ask(UpdateSlotFacts(snap.clone())).await;
    Reply(snap)
}

async fn on_actor_facts_req(
    _req: In<ActorFactsReq>,
    host: Local<Host>,
    actor_facts_tx: To<UpdateActorFacts>,
) -> Reply<ActorFactsState> {
    let snap = collect_actor_facts(&host);
    let _ = actor_facts_tx.ask(UpdateActorFacts(snap.clone())).await;
    Reply(snap)
}

fn quarantine_module(host: &Host, m: &Arc<crate::module::ModShared>, st: &mut SupervisionState) {
    if !st.quarantined.iter().any(|n| n == &m.name) {
        st.quarantined.push(m.name.clone());
    }
    m.restart.lock().reclaim = ReclaimRestart::StayStopped;
    host.reclaim(m);
}

/// Whether anything but what the supervision does itself makes the two differ. Its messages, its actors and its writes are in
/// the facts like all others; but if they counted here, each gathering would be a reason to write, for ever.
fn slot_facts_differ(a: &SlotFactsState, b: &SlotFactsState, own: &HashSet<String>) -> bool {
    fn others<'a>(
        s: &'a SlotFactsState,
        own: &'a HashSet<String>,
    ) -> impl Iterator<Item = (&'a String, &'a SlotFactsEntry)> {
        s.slots.iter().filter(move |(l, _)| !own.contains(*l))
    }
    let totals = |s: &SlotFactsState| {
        // Each request its own slots took is one submitted and one answered.
        let (requests, noops) = own
            .iter()
            .filter_map(|l| s.slots.get(l))
            .fold((0u64, 0u64), |(r, n), e| {
                (r.saturating_add(e.accepted), n.saturating_add(e.noop_publishes))
            });
        let SlotFactsState {
            slots: _,
            total_submitted,
            total_answered,
            total_failed,
            total_refused,
            total_dropped,
            total_silent,
            total_noop_publishes,
            total_decode_failures,
            uncommitted_timer_wait_errors,
            commit_send_failures,
            snapshot_held_bytes,
            total_charged_host_bytes,
            grant_checks,
            grant_denials,
            grant_version,
        } = s;
        (
            [
                total_submitted.saturating_sub(requests),
                total_answered.saturating_sub(requests),
                *total_failed,
                *total_refused,
                *total_dropped,
                *total_silent,
                total_noop_publishes.saturating_sub(noops),
                *total_decode_failures,
                *uncommitted_timer_wait_errors,
                *commit_send_failures,
                *snapshot_held_bytes,
                *grant_checks,
                *grant_denials,
                *grant_version,
            ],
            *total_charged_host_bytes,
        )
    };
    totals(a) != totals(b) || !others(a, own).eq(others(b, own))
}

fn actor_facts_differ(a: &ActorFactsState, b: &ActorFactsState, own: &HashSet<u64>) -> bool {
    fn others<'a>(s: &'a ActorFactsState, own: &'a HashSet<u64>) -> impl Iterator<Item = &'a ActorFactsEntry> {
        s.actors
            .iter()
            .filter(move |(id, _)| !own.contains(*id))
            .map(|(_, e)| e)
    }
    !others(a, own).eq(others(b, own))
}

/// When the call `m` is in, or waits for, began: `(queued, since)`; 0 if there is none.
fn call_since(m: &crate::module::ModShared) -> (bool, u64) {
    let queued = m.health.queued_call_since_ns.load(Ordering::SeqCst);
    if queued != 0 {
        return (true, queued);
    }
    let in_since = m.health.in_call_since_ns.load(Ordering::SeqCst);
    let out_since = m.health.outbound_call_since_ns.load(Ordering::SeqCst);
    (
        false,
        match (in_since, out_since) {
            (0, b) => b,
            (a, 0) => a,
            (a, b) => a.min(b),
        },
    )
}

impl SupRuntime {
    /// Look at every module: which calls are slow, who has crashed, and who has crashed too often. After how long to look
    /// again because of calls. `facts`: what each module's facts were just before it was judged.
    fn look_after_modules(
        &mut self,
        st: &mut SupervisionState,
        mut facts: Option<&mut BTreeMap<String, ModuleFacts>>,
    ) -> Option<u64> {
        self.work.looks.fetch_add(1, Ordering::Relaxed);
        let now = self.host.sys.rt.now().0;
        let threshold = self.cfg.slow_call_threshold.map(nanos);
        let mut slow = BTreeMap::new();
        let mut queued = BTreeMap::new();
        let mut oldest: Option<u64> = None;
        for m in self.host.registry.all() {
            if let Some(f) = facts.as_deref_mut() {
                f.insert(m.name.clone(), m.facts());
            }
            let (is_queued, since) = call_since(&m);
            if let Some(threshold) = threshold
                && since != 0
            {
                let elapsed = now.saturating_sub(since);
                if elapsed < threshold {
                    oldest = Some(oldest.map_or(since, |o| o.min(since)));
                } else {
                    // Observation only: never auto-kill or count as a failure.
                    let map = if is_queued { &mut queued } else { &mut slow };
                    map.insert(m.name.clone(), elapsed / 1_000_000);
                }
            }
            // Count only real crashes (`traps`), not requested restarts, slow calls, or kills.
            let cur_traps = m.health.traps.load(Ordering::Relaxed);
            let prev = self.seen_traps.insert(m.id, cur_traps).unwrap_or(0);
            let delta = cur_traps.saturating_sub(prev) as u32;
            if delta > 0 {
                let count = st.failures.entry(m.name.clone()).or_insert(0);
                *count = count.saturating_add(delta);
                if self.cfg.max_failures > 0 && *count >= self.cfg.max_failures {
                    quarantine_module(&self.host, &m, st);
                }
            }
        }
        let any_slow = !slow.is_empty() || !queued.is_empty();
        if st.slow_calls != slow {
            st.slow_calls = slow;
        }
        if st.queued_call_waits != queued {
            st.queued_call_waits = queued;
        }
        if any_slow {
            // How long it has taken goes on, and its end is seen.
            return Some(nanos(self.cfg.poll_interval));
        }
        Some(oldest?.saturating_add(threshold?).saturating_sub(now))
    }

    fn module_facts(&self) -> ModuleFactsState {
        self.work.gatherings.fetch_add(1, Ordering::Relaxed);
        collect_module_facts(&self.host)
    }
    fn slot_facts(&self) -> SlotFactsState {
        self.work.gatherings.fetch_add(1, Ordering::Relaxed);
        collect_slot_facts(&self.host)
    }
    fn actor_facts(&self) -> ActorFactsState {
        self.work.gatherings.fetch_add(1, Ordering::Relaxed);
        collect_actor_facts(&self.host)
    }

    fn write_modules(&self, to: &To<UpdateModuleFacts>, facts: ModuleFactsState) {
        self.work.writes.fetch_add(1, Ordering::Relaxed);
        let _ = to.try_send(UpdateModuleFacts(facts));
    }
    fn write_slots(&self, to: &To<UpdateSlotFacts>, facts: SlotFactsState) {
        self.work.writes.fetch_add(1, Ordering::Relaxed);
        let _ = to.try_send(UpdateSlotFacts(facts));
    }
    fn write_actors(&self, to: &To<UpdateActorFacts>, facts: ActorFactsState) {
        self.work.writes.fetch_add(1, Ordering::Relaxed);
        let _ = to.try_send(UpdateActorFacts(facts));
    }

    /// After a command: all facts, whoever reads them.
    fn publish_all(
        &self,
        facts_tx: &To<UpdateModuleFacts>,
        slot_facts_tx: &To<UpdateSlotFacts>,
        actor_facts_tx: &To<UpdateActorFacts>,
    ) {
        self.write_modules(facts_tx, self.module_facts());
        self.write_slots(slot_facts_tx, self.slot_facts());
        self.write_actors(actor_facts_tx, self.actor_facts());
    }
}

/// Its own look: what decides about modules, and then those facts that somebody reads and that are due, if they have changed.
fn on_look(
    _look: In<Look>,
    st: &mut SupervisionState,
    mut rt: Local<SupRuntime>,
    facts_tx: To<UpdateModuleFacts>,
    slot_facts_tx: To<UpdateSlotFacts>,
    actor_facts_tx: To<UpdateActorFacts>,
) -> Reply<Option<u64>> {
    let rt = &mut *rt;
    let registry = rt.host.registry.clone();
    if rt.cfg.slow_call_threshold.is_some() {
        // Before looking: a call that begins from here on is seen below, or it gives notice.
        registry.attention.calls_are_watched(false);
    }
    let mut next = rt.look_after_modules(st, None);
    if next.is_some() {
        registry.attention.calls_are_watched(true);
    }
    let Some(mut w) = rt.watched.take() else {
        return Reply(next);
    };
    let now = rt.host.sys.rt.now().0;
    let every = rt.cfg.poll_interval;
    if w.modules.is_due(now, every) {
        let facts = rt.module_facts();
        if w.modules.differs(|last| *last != facts) {
            rt.write_modules(&facts_tx, facts);
        }
    }
    // They take a walk through all slots and all actors.
    let seldom = every.saturating_mul(if rt.host.sys.live_slot_count() > 256 { 50 } else { 1 });
    let (slots_due, actors_due) = (w.slots.is_due(now, seldom), w.actors.is_due(now, seldom));
    if slots_due || actors_due {
        let (own_slots, own_actors) = rt.host.sys.facts_of_scope(w.scope);
        if slots_due {
            let facts = rt.slot_facts();
            if w.slots.differs(|last| slot_facts_differ(last, &facts, &own_slots)) {
                rt.write_slots(&slot_facts_tx, facts);
            }
        }
        if actors_due {
            let facts = rt.actor_facts();
            if w.actors.differs(|last| actor_facts_differ(last, &facts, &own_actors)) {
                rt.write_actors(&actor_facts_tx, facts);
            }
        }
    }
    for due in [w.modules.due, w.slots.due, w.actors.due].into_iter().flatten() {
        let wait = due.saturating_sub(now);
        next = Some(next.map_or(wait, |n| n.min(wait)));
    }
    rt.watched = Some(w);
    Reply(next)
}

/// Asks for a look when there is a reason to: a crash, a reader that comes or goes, or the time the last look named. A call
/// that begins while nobody looked after calls cannot be slow before the threshold has passed.
async fn supervise(host: Host, cfg: SupervisionConfig, readers: [Readers; 3], look: To<Look>) {
    let rt = host.sys.rt.clone();
    let mut looks_wanted: Vec<funga_stroma_core::notify::Listener> = vec![host.registry.attention.trapped.listener()];
    looks_wanted.extend(readers.iter().map(|r| r.changed().listener()));
    let mut call_began = host.registry.attention.call_began.listener();
    loop {
        let next = match look.ask(Look).await {
            Ok(next) => next.map(Duration::from_nanos),
            Err(CallError::Gone(_) | CallError::Stopped) => return,
            Err(_) => Some(cfg.poll_interval),
        };
        let mut at = next.map(|d| rt.now().add(d));
        let mut timer = at.map(|t| rt.sleep_until_classed(t, funga_stroma_core::TimerClass::Periodic));
        std::future::poll_fn(|cx| {
            // All of them, not up to the first: a listener that is not asked does not wake.
            let mut wanted = false;
            for l in &mut looks_wanted {
                wanted |= l.poll_changed(cx).is_ready();
            }
            if wanted {
                return std::task::Poll::Ready(());
            }
            while call_began.poll_changed(cx).is_ready() {
                if let Some(threshold) = cfg.slow_call_threshold {
                    let t = rt.now().add(threshold);
                    if at.is_none_or(|at| t < at) {
                        at = Some(t);
                        timer = Some(rt.sleep_until_classed(t, funga_stroma_core::TimerClass::Periodic));
                    }
                }
            }
            match timer.as_mut() {
                Some(t) => t.as_mut().poll(cx),
                None => std::task::Poll::Pending,
            }
        })
        .await;
    }
}

async fn on_supervision_cmd(
    req: In<SupervisionCmd>,
    st: &mut SupervisionState,
    mut rt: Local<SupRuntime>,
    facts_tx: To<UpdateModuleFacts>,
    slot_facts_tx: To<UpdateSlotFacts>,
    actor_facts_tx: To<UpdateActorFacts>,
) -> Reply<Result<SupervisionState, String>> {
    match req.into_inner() {
        SupervisionCmd::GetState => {
            let (mf, sf, af) = (rt.module_facts(), rt.slot_facts(), rt.actor_facts());
            rt.work.writes.fetch_add(3, Ordering::Relaxed);
            let _ = facts_tx.ask(UpdateModuleFacts(mf)).await;
            let _ = slot_facts_tx.ask(UpdateSlotFacts(sf)).await;
            let _ = actor_facts_tx.ask(UpdateActorFacts(af)).await;
            Reply(Ok(st.clone()))
        }
        SupervisionCmd::Tick => {
            let mut modules = BTreeMap::new();
            rt.work.gatherings.fetch_add(1, Ordering::Relaxed);
            let _ = rt.look_after_modules(st, Some(&mut modules));
            rt.write_modules(&facts_tx, ModuleFactsState { modules });
            rt.write_slots(&slot_facts_tx, rt.slot_facts());
            rt.write_actors(&actor_facts_tx, rt.actor_facts());
            Reply(Ok(st.clone()))
        }
        SupervisionCmd::Kill { module, reason: _ } => {
            let Some(m) = rt.host.registry.by_name(&module) else {
                return Reply(Err(format!("unknown module `{module}`")));
            };
            st.manual_kills = st.manual_kills.saturating_add(1);
            rt.host.kill(&m);
            rt.publish_all(&facts_tx, &slot_facts_tx, &actor_facts_tx);
            Reply(Ok(st.clone()))
        }
        SupervisionCmd::ReportFailure { module, reason: _ } => {
            let max_failures = rt.cfg.max_failures;
            let count = st.failures.entry(module.clone()).or_insert(0);
            *count = count.saturating_add(1);
            if max_failures > 0
                && *count >= max_failures
                && let Some(m) = rt.host.registry.by_name(&module)
            {
                quarantine_module(&rt.host, &m, st);
            }
            rt.publish_all(&facts_tx, &slot_facts_tx, &actor_facts_tx);
            Reply(Ok(st.clone()))
        }
        SupervisionCmd::Unquarantine { module } => {
            st.quarantined.retain(|n| n != &module);
            st.failures.insert(module.clone(), 0);
            if let Some(m) = rt.host.registry.by_name(&module) {
                let cur_traps = m.health.traps.load(Ordering::Relaxed);
                rt.seen_traps.insert(m.id, cur_traps);
                m.restart.lock().reclaim = ReclaimRestart::AsapWhenRoom;
                m.ctl.resume();
                rt.host.restart(&m, "unquarantined");
            }
            rt.publish_all(&facts_tx, &slot_facts_tx, &actor_facts_tx);
            Reply(Ok(st.clone()))
        }
    }
}

#[derive(Clone)]
pub struct SupervisionFace {
    pub state: Read<SupervisionState>,
    pub facts: Read<ModuleFactsState>,
    pub slot_facts: Read<SlotFactsState>,
    pub slot_facts_req: To<SlotFactsReq>,
    pub actor_facts: Read<ActorFactsState>,
    pub actor_facts_req: To<ActorFactsReq>,
    pub cmd: To<SupervisionCmd>,
    work: Arc<WorkCount>,
}

impl SupervisionFace {
    /// What the supervision has done so far.
    pub fn work(&self) -> SupervisionWork {
        SupervisionWork {
            looks: self.work.looks.load(Ordering::Relaxed),
            gatherings: self.work.gatherings.load(Ordering::Relaxed),
            writes: self.work.writes.load(Ordering::Relaxed),
        }
    }

    /// Refresh all published supervision snapshots (`core/ModuleFacts@2`, `core/SlotFacts@1`,
    /// and `core/ActorFacts@1`) immediately. For stepped runtimes, where nothing is gathered by itself, and for code that
    /// reads them through this face: `facts.get()` declares no reader, and without one they stay as they were written last.
    /// Returns a `'static` future suitable for `rt.block_on(...)`.
    pub fn refresh_facts(
        &self,
    ) -> impl std::future::Future<Output = Result<SupervisionState, funga_stroma::CallError>> + Send + 'static {
        let cmd = self.cmd;
        async move {
            let _ = cmd
                .ask(SupervisionCmd::Tick)
                .await?
                .map_err(funga_stroma::CallError::Failed)?;
            cmd.ask(SupervisionCmd::GetState)
                .await?
                .map_err(funga_stroma::CallError::Failed)
        }
    }
}

/// Default replaceable supervision policy plugin: reports slow calls, counts failures (excluding
/// requested restarts), publishes per-module facts (`core/ModuleFacts@2`), slot facts
/// (`core/SlotFacts@1`), and actor facts (`core/ActorFacts@1`), and quarantines/unquarantines
/// repeat-crashing modules via public `funga_stroma::Plugin`.
///
/// It does nothing while nothing happens. A crash is counted at once, a call that may become slow is looked at when it does,
/// and facts are gathered while somebody declared to read them (an import, or an input of a handler), each kind by itself,
/// and written if they changed. Its own slots and actors are in the facts, but a change of theirs alone is not written.
/// Whoever is woken by its own facts, as a module that watches `core/ModuleFacts@2` is, runs once per `poll_interval`.
pub struct SupervisionPlugin {
    pub host: Host,
    pub config: SupervisionConfig,
}

impl SupervisionPlugin {
    pub fn new(host: Host, config: SupervisionConfig) -> Self {
        Self { host, config }
    }
}

impl Plugin for SupervisionPlugin {
    type Face = SupervisionFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<SupervisionFace, SetupError> {
        let initial_mod_facts = collect_module_facts(&self.host);
        let initial_slot_facts = collect_slot_facts(&self.host);
        let initial_actor_facts = collect_actor_facts(&self.host);
        let state = s.state::<SupervisionState>(());
        let facts = s.state_with((), initial_mod_facts);
        let slot_facts = s.state_with((), initial_slot_facts);
        let actor_facts = s.state_with((), initial_actor_facts);
        let facts_tx = s.private_message::<UpdateModuleFacts>(());
        let slot_facts_tx = s.private_message::<UpdateSlotFacts>(());
        let actor_facts_tx = s.private_message::<UpdateActorFacts>(());
        let slot_facts_req = s.message::<SlotFactsReq>(());
        let actor_facts_req = s.message::<ActorFactsReq>(());
        let cmd = s.message::<SupervisionCmd>(());
        let work = Arc::new(WorkCount::default());
        let host = self.host;
        let by_itself = !s.is_stepped() && !self.config.poll_interval.is_zero();
        let look = by_itself.then(|| s.private_message::<Look>(()));
        let watched = if by_itself {
            Some(Watched {
                modules: Published {
                    last: facts.read_only(),
                    readers: readers_of(&host.sys, "SupervisionPlugin", facts.slot_id())?,
                    due: None,
                },
                slots: Published {
                    last: slot_facts.read_only(),
                    readers: readers_of(&host.sys, "SupervisionPlugin", slot_facts.slot_id())?,
                    due: None,
                },
                actors: Published {
                    last: actor_facts.read_only(),
                    readers: readers_of(&host.sys, "SupervisionPlugin", actor_facts.slot_id())?,
                    due: None,
                },
                scope: funga_stroma_core::seam::current_setup_scope(),
            })
        } else {
            None
        };
        let task = watched.as_ref().zip(look).map(|(w, look)| {
            let readers = [
                w.modules.readers.clone(),
                w.slots.readers.clone(),
                w.actors.readers.clone(),
            ];
            supervise(host.clone(), self.config.clone(), readers, look)
        });
        let host_for_slots = host.clone();
        let host_for_actors = host.clone();
        let cfg = self.config;
        s.actor_to(on_update_module_facts, (facts_tx,), facts);
        s.actor_to(on_update_slot_facts, (slot_facts_tx,), slot_facts);
        s.actor_to(on_update_actor_facts, (actor_facts_tx,), actor_facts);
        s.actor(
            on_slot_facts_req,
            (
                slot_facts_req,
                local_with(move || host_for_slots.clone()),
                slot_facts_tx,
            ),
        );
        s.actor(
            on_actor_facts_req,
            (
                actor_facts_req,
                local_with(move || host_for_actors.clone()),
                actor_facts_tx,
            ),
        );
        let work2 = work.clone();
        let decides = s
            .group(state)
            .local_with(move || SupRuntime {
                host: host.clone(),
                cfg: cfg.clone(),
                seen_traps: HashMap::new(),
                work: work2.clone(),
                watched: watched.clone(),
            })
            .on_with(cmd, on_supervision_cmd, (facts_tx, slot_facts_tx, actor_facts_tx));
        match look {
            Some(look) => decides
                .on_with(look, on_look, (facts_tx, slot_facts_tx, actor_facts_tx))
                .finish(),
            None => decides.finish(),
        };
        if let Some(task) = task {
            s.native_tasks()
                .spawn("supervision", task)
                .map_err(|e| no_task("SupervisionPlugin", &e))?;
        }
        s.export("core/Supervision@2", state);
        s.export("core/ModuleFacts@2", facts);
        s.export("core/SlotFacts@1", slot_facts);
        s.export("core/SlotFactsReq@1", slot_facts_req);
        s.export("core/ActorFacts@1", actor_facts);
        s.export("core/ActorFactsReq@1", actor_facts_req);
        s.export("core/SupervisionCmd@2", cmd);
        Ok(SupervisionFace {
            state: state.read_only(),
            facts: facts.read_only(),
            slot_facts: slot_facts.read_only(),
            slot_facts_req,
            actor_facts: actor_facts.read_only(),
            actor_facts_req,
            cmd,
            work,
        })
    }
}

// CorePlugins

/// Returned face from `CorePlugins`. Disabled plugins leave their corresponding field `None`.
#[derive(Clone)]
pub struct CoreFace {
    pub time: Option<TimeFace>,
    pub random: Option<RandomFace>,
    pub log: Option<LogFace>,
    pub health: Option<HealthFace>,
    pub loader: Option<ModuleLoaderFace>,
    pub supervision: Option<SupervisionFace>,
}

/// Configurable set of core plugins, mounted with `.add(CorePlugins::default(), ())`.
///
/// Every plugin inside `CorePlugins` uses the public `funga_stroma::Plugin` trait. Individual
/// plugins can be disabled (e.g. `CorePlugins::default().without_random()`, `.without_supervision()`)
/// or replaced with a deterministic provider (e.g. `.with_seeded_random(seed)`).
#[derive(Debug, Clone)]
pub struct CorePlugins {
    pub memory_budget: i64,
    pub enable_time: bool,
    pub enable_random: bool,
    pub random_seed: Option<u64>,
    pub enable_log: bool,
    pub log_budget: Option<LogBudget>,
    pub enable_health: bool,
    pub health_interval: Duration,
    pub enable_loader: bool,
    pub enable_supervision: bool,
    pub supervision_config: SupervisionConfig,
}

impl Default for CorePlugins {
    fn default() -> Self {
        Self {
            memory_budget: 64 << 20,
            enable_time: true,
            enable_random: true,
            random_seed: None,
            enable_log: true,
            log_budget: None,
            enable_health: true,
            health_interval: Duration::from_millis(100),
            enable_loader: true,
            enable_supervision: true,
            supervision_config: SupervisionConfig::default(),
        }
    }
}

impl CorePlugins {
    pub fn memory_budget(mut self, bytes: i64) -> Self {
        self.memory_budget = bytes;
        self
    }
    pub fn without_time(mut self) -> Self {
        self.enable_time = false;
        self
    }
    pub fn without_random(mut self) -> Self {
        self.enable_random = false;
        self.random_seed = None;
        self
    }
    /// Substitute `SeededRandomPlugin::new(seed)` for `RandomPlugin`.
    pub fn with_seeded_random(mut self, seed: u64) -> Self {
        self.enable_random = true;
        self.random_seed = Some(seed);
        self
    }
    pub fn without_log(mut self) -> Self {
        self.enable_log = false;
        self
    }
    /// Configure the per-module logging budget enforced across all modules on this runtime.
    pub fn with_log_budget(mut self, budget: LogBudget) -> Self {
        self.enable_log = true;
        self.log_budget = Some(budget);
        self
    }
    pub fn without_health(mut self) -> Self {
        self.enable_health = false;
        self
    }
    /// Configure the periodic heartbeat interval for `HealthPlugin` (`core/Health@2`).
    pub fn with_health_interval(mut self, interval: Duration) -> Self {
        self.enable_health = true;
        self.health_interval = interval;
        self
    }
    pub fn without_loader(mut self) -> Self {
        self.enable_loader = false;
        self.enable_supervision = false;
        self
    }
    pub fn without_supervision(mut self) -> Self {
        self.enable_supervision = false;
        self
    }
    pub fn with_supervision(mut self, config: SupervisionConfig) -> Self {
        self.enable_supervision = true;
        self.supervision_config = config;
        self
    }
}

impl Plugin for CorePlugins {
    type Face = CoreFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<CoreFace, SetupError> {
        let time = if self.enable_time {
            Some(s.add(TimePlugin, ())?)
        } else {
            None
        };
        let random = if self.enable_random {
            match self.random_seed {
                Some(seed) => Some(s.add(SeededRandomPlugin::new(seed), ())?),
                #[cfg(not(target_arch = "wasm32"))]
                None => Some(s.add(RandomPlugin, ())?),
                #[cfg(target_arch = "wasm32")]
                None => {
                    return Err(SetupError::new(
                        "CorePlugins",
                        "OS CSPRNG RandomPlugin is unavailable on wasm32",
                        "configure CorePlugins::default().without_random() and mount a host-provided core/RandomBytes@1 plugin (e.g. Web Crypto), or call .with_seeded_random(seed)",
                    ));
                }
            }
        } else {
            None
        };
        let log = if self.enable_log {
            Some(s.add(
                LogPlugin {
                    budget: self.log_budget,
                },
                (),
            )?)
        } else {
            if let Some(budget) = self.log_budget
                && let Ok(sys) = funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys())
            {
                log_ledger_for_sys(sys.sys_key()).set_budget(budget);
            }
            None
        };
        let health = if self.enable_health {
            Some(s.add(HealthPlugin::with_interval(self.health_interval), ())?)
        } else {
            None
        };
        let loader = if self.enable_loader {
            Some(s.add(
                ModuleLoaderPlugin {
                    memory_budget: self.memory_budget,
                },
                (),
            )?)
        } else {
            None
        };
        let supervision = if self.enable_supervision {
            if let Some(ref l) = loader {
                Some(s.add(SupervisionPlugin::new(l.host.clone(), self.supervision_config), ())?)
            } else {
                None
            }
        } else {
            None
        };
        Ok(CoreFace {
            time,
            random,
            log,
            health,
            loader,
            supervision,
        })
    }
}
