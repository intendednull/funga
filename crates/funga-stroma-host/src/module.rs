//! The `funga-stroma` module driver: owns a WASM instance, checks permissions before guest code runs,
//! creates & tracks exported slots (including wildcard keyed exports), drives every guest actor
//! (single trigger, multi-Watch, ordered handler group, `for_every_key` family watcher, async
//! calls & timers), and preserves structured `CallError` / `Refusal` across the boundary.
use crate::decl::{self, DeclDiff, ModuleDecl};
pub use crate::decl::{resolve_decl_for_module, resolve_kind_for_module};
pub use crate::guest::Boundary;
use crate::guest::*;
use crate::perm::{Ask, Dir, Grants};
use crate::proxy::Broker;
pub use funga_stroma::facts::ModuleFacts;
use funga_stroma_core::account::{Account, AccountRef};
use funga_stroma_core::erased::{Erased, ErasedEnvelope, ErasedRecv, ErasedReq, ReplyBody};
use funga_stroma_core::notify::Notify;
use funga_stroma_core::slot::{ScopeId, SlotCore, Status, Visibility};
use funga_stroma_core::{CallError, Codec, Refusal, RefusalReason, System};
use parking_lot::{Condvar, Mutex, RwLock};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

// Budget
/// Snapshot of all fields in host-wide [`Budget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub hard: i64,
    pub used: i64,
    pub pressure_at: i64,
    pub refusals: u64,
    pub peak: i64,
}

/// Host memory budget (private fields; read-only getters only).
///
/// All check-and-update transitions (`reserve`, `reserve_guest`, `release`, `release_all_guest`,
/// and `charge_unbounded`) are serialized through a leaf mutex `gate` so concurrent calls on
/// the same module cannot overshoot `memory_soft` or `hard` or underflow below `0`.
pub struct Budget {
    pub(crate) hard: i64,
    pub(crate) used: AtomicI64,
    pub(crate) gate: Mutex<()>,
    pub(crate) pressure_at: i64,
    pub(crate) refusals: AtomicU64,
    pub(crate) peak: AtomicI64,
}
impl Budget {
    pub(crate) fn new(hard: i64) -> Arc<Budget> {
        Arc::new(Budget {
            hard,
            used: AtomicI64::new(0),
            gate: Mutex::new(()),
            pressure_at: hard / 100 * 85,
            refusals: AtomicU64::new(0),
            peak: AtomicI64::new(0),
        })
    }
    pub fn hard(&self) -> i64 {
        self.hard
    }
    pub fn used(&self) -> i64 {
        self.used.load(Ordering::Relaxed)
    }
    pub fn pressure_at(&self) -> i64 {
        self.pressure_at
    }
    pub fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }
    pub fn peak(&self) -> i64 {
        self.peak.load(Ordering::Relaxed)
    }
    /// Snapshot of all host-wide [`Budget`] counters.
    pub fn snapshot(&self) -> BudgetSnapshot {
        let Budget {
            hard,
            used,
            gate: _,
            pressure_at,
            refusals,
            peak,
        } = self;
        BudgetSnapshot {
            hard: *hard,
            used: used.load(Ordering::Relaxed),
            pressure_at: *pressure_at,
            refusals: refusals.load(Ordering::Relaxed),
            peak: peak.load(Ordering::Relaxed),
        }
    }
    fn check_locked(&self, strict: bool, soft_raw: u64, m: &ModShared, n: i64) -> Result<(), ()> {
        if n <= 0 {
            return Ok(());
        }
        if strict {
            let soft_cap = i64::try_from(soft_raw).unwrap_or(i64::MAX);
            let next_mod = match m.account.total().checked_add(n) {
                Some(v) => v,
                None => {
                    self.refusals.fetch_add(1, Ordering::Relaxed);
                    return Err(());
                }
            };
            if next_mod > soft_cap {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
        }
        let next_global = match self.used.load(Ordering::Relaxed).checked_add(n) {
            Some(v) => v,
            None => {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
        };
        if next_global > self.hard {
            self.refusals.fetch_add(1, Ordering::Relaxed);
            return Err(());
        }
        Ok(())
    }
    pub(crate) fn check(&self, m: &ModShared, n: i64) -> Result<(), ()> {
        if n <= 0 {
            return Ok(());
        }
        let d = m.decl.read();
        let (strict, soft) = (d.memory_strict(), d.memory_soft());
        drop(d);
        let _g = self.gate.lock();
        self.check_locked(strict, soft, m, n)
    }
    pub(crate) fn reserve(&self, m: &ModShared, n: i64) -> Result<(), ()> {
        if n == 0 {
            return Ok(());
        }
        if n < 0 {
            self.release(m, n.saturating_neg());
            return Ok(());
        }
        let d = m.decl.read();
        let (strict, soft) = (d.memory_strict(), d.memory_soft());
        drop(d);
        let _g = self.gate.lock();
        self.check_locked(strict, soft, m, n)?;
        let cur = self.used.load(Ordering::Relaxed);
        let u = cur.checked_add(n).ok_or_else(|| {
            self.refusals.fetch_add(1, Ordering::Relaxed);
        })?;
        self.used.store(u, Ordering::Relaxed);
        self.peak.fetch_max(u, Ordering::Relaxed);
        m.account.charge(n);
        Ok(())
    }
    pub(crate) fn release(&self, m: &ModShared, n: i64) {
        if n <= 0 {
            return;
        }
        let _g = self.gate.lock();
        let cur = self.used.load(Ordering::Relaxed).max(0);
        let next = cur.saturating_sub(n).max(0);
        self.used.store(next, Ordering::Relaxed);
        let _ = m.account.uncharge_checked(n);
    }
    pub(crate) fn reserve_guest(&self, m: &ModShared, n: i64) -> bool {
        if n == 0 {
            return true;
        }
        if n > 0 {
            let d = m.decl.read();
            let (strict, soft) = (d.memory_strict(), d.memory_soft());
            drop(d);
            let _g = self.gate.lock();
            if self.check_locked(strict, soft, m, n).is_err() {
                return false;
            }
            let cur = self.used.load(Ordering::Relaxed);
            let Some(u) = cur.checked_add(n) else {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                return false;
            };
            if m.account.add_guest_checked(n).is_none() {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            self.used.store(u, Ordering::Relaxed);
            self.peak.fetch_max(u, Ordering::Relaxed);
            true
        } else {
            let _g = self.gate.lock();
            let applied = m.account.add_guest_checked(n).unwrap_or(0);
            if applied < 0 {
                let sub = applied.saturating_neg();
                let cur = self.used.load(Ordering::Relaxed).max(0);
                self.used.store(cur.saturating_sub(sub).max(0), Ordering::Relaxed);
            }
            true
        }
    }
    /// Atomically zero the module's guest-memory charge and subtract it from the global budget.
    pub(crate) fn release_all_guest(&self, m: &ModShared) {
        let _g = self.gate.lock();
        let guest_mem = m.account.guest();
        m.account.reset_guest();
        if guest_mem > 0 {
            let cur = self.used.load(Ordering::Relaxed).max(0);
            self.used.store(cur.saturating_sub(guest_mem).max(0), Ordering::Relaxed);
        }
    }
    /// Record an already-accepted post-admission host charge under the budget leaf lock.
    pub(crate) fn charge_unbounded(&self, m: &ModShared, n: i64) {
        if n <= 0 {
            return;
        }
        let _g = self.gate.lock();
        let cur = self.used.load(Ordering::Relaxed);
        let u = cur.saturating_add(n);
        self.used.store(u, Ordering::Relaxed);
        self.peak.fetch_max(u, Ordering::Relaxed);
        m.account.charge(n);
    }
    pub fn under_pressure(&self) -> bool {
        self.used.load(Ordering::Relaxed) > self.pressure_at
    }
}

/// Host-configurable per-module logging budget of lines and bytes per period.
///
/// Every module may log without a permission grant; lines or bytes exceeding the active period
/// budget are dropped before buffering and counted in `ModuleFacts` and `LogHistory`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogBudget {
    pub max_lines: u32,
    pub max_bytes: u64,
    pub period: Duration,
}

impl LogBudget {
    /// Construct a validated [`LogBudget`], refusing zero or >584-year overflow periods cleanly.
    pub fn new(max_lines: u32, max_bytes: u64, period: Duration) -> Result<Self, String> {
        let ns = period.as_nanos();
        if ns == 0 {
            return Err("LogBudget period must be non-zero".into());
        }
        if ns > u64::MAX as u128 {
            return Err("LogBudget period exceeds maximum representable nanosecond window".into());
        }
        Ok(Self {
            max_lines,
            max_bytes,
            period,
        })
    }

    #[inline]
    pub(crate) fn period_ns(&self) -> u64 {
        (self.period.as_nanos().min(u64::MAX as u128) as u64).max(1)
    }
}

impl Default for LogBudget {
    fn default() -> Self {
        Self {
            max_lines: 256,
            max_bytes: 65_536,
            period: Duration::from_secs(1),
        }
    }
}

#[derive(Default)]
pub(crate) struct ModLogWindow {
    entries: VecDeque<(u64, usize)>,
    bytes: u64,
}

/// Runtime-scoped ledger sharing the active [`LogBudget`] and per-module drop counts between
/// [`Host`] and `LogPlugin`.
pub(crate) struct LogDropLedger {
    pub(crate) budget: RwLock<LogBudget>,
    pub(crate) by_module: Mutex<BTreeMap<String, funga_stroma::facts::LogDropCounts>>,
    pub(crate) total_dropped_lines: AtomicU64,
    pub(crate) total_dropped_bytes: AtomicU64,
    pub(crate) notify: Arc<Notify>,
}

impl Default for LogDropLedger {
    fn default() -> Self {
        Self {
            budget: RwLock::new(LogBudget::default()),
            by_module: Mutex::new(BTreeMap::new()),
            total_dropped_lines: AtomicU64::new(0),
            total_dropped_bytes: AtomicU64::new(0),
            notify: Notify::new(),
        }
    }
}

impl LogDropLedger {
    pub(crate) fn set_budget(&self, b: LogBudget) {
        *self.budget.write() = b;
    }

    pub(crate) fn budget(&self) -> LogBudget {
        *self.budget.read()
    }

    pub(crate) fn record_drops(&self, module: &str, lines: u64, bytes: u64) {
        if lines == 0 {
            return;
        }
        self.total_dropped_lines.fetch_add(lines, Ordering::Relaxed);
        self.total_dropped_bytes.fetch_add(bytes, Ordering::Relaxed);
        {
            let mut g = self.by_module.lock();
            let entry = g.entry(module.to_string()).or_default();
            entry.dropped_lines = entry.dropped_lines.saturating_add(lines);
            entry.dropped_bytes = entry.dropped_bytes.saturating_add(bytes);
        }
        self.notify.notify();
    }

    pub(crate) fn snapshot(&self) -> (u64, u64, BTreeMap<String, funga_stroma::facts::LogDropCounts>) {
        let LogDropLedger {
            budget: _,
            by_module,
            total_dropped_lines,
            total_dropped_bytes,
            notify: _,
        } = self;
        (
            total_dropped_lines.load(Ordering::Relaxed),
            total_dropped_bytes.load(Ordering::Relaxed),
            by_module.lock().clone(),
        )
    }
}

pub(crate) fn log_ledger_for_sys(sys_key: u64) -> Arc<LogDropLedger> {
    static MAP: OnceLock<Mutex<HashMap<u64, Weak<LogDropLedger>>>> = OnceLock::new();
    let mx = MAP.get_or_init(|| Mutex::new(HashMap::new()));
    let mut g = mx.lock();
    if g.len() >= 64 {
        g.retain(|_, w| w.strong_count() > 0);
    }
    if let Some(existing) = g.get(&sys_key).and_then(Weak::upgrade) {
        return existing;
    }
    let arc = Arc::new(LogDropLedger::default());
    g.insert(sys_key, Arc::downgrade(&arc));
    arc
}

#[inline]
fn clamp_seen_ver(v: u64) -> u64 {
    if v == 0 {
        1
    } else if v == u64::MAX {
        u64::MAX - 1
    } else {
        v
    }
}

// Control and health
/// Internal module control flags (mutated only via [`Host`] operations).
#[derive(Default)]
pub struct Ctl {
    pub(crate) pause: AtomicBool,
    pub(crate) kill: AtomicBool,
    pub(crate) throttle_pct: AtomicU32,
    pub(crate) stop: AtomicBool,
    pub(crate) preempt: AtomicBool,
    pub(crate) pause_mx: Mutex<()>,
    pub(crate) pause_cv: Condvar,
    pub(crate) no_handoff: AtomicBool,
}
impl Ctl {
    pub(crate) fn resume(&self) {
        self.pause.store(false, Ordering::SeqCst);
        let _g = self.pause_mx.lock();
        self.pause_cv.notify_all();
    }
    pub fn is_paused(&self) -> bool {
        self.pause.load(Ordering::Relaxed)
    }
    pub fn throttle_pct(&self) -> u32 {
        self.throttle_pct.load(Ordering::Relaxed)
    }
}

/// Internal per-module health counters (read via [`ModHealthSnapshot`]).
#[derive(Default, Debug)]
pub struct ModHealth {
    pub(crate) runs: AtomicU64,
    pub(crate) traps: AtomicU64,
    pub(crate) errors: AtomicU64,
    pub(crate) restarts: AtomicU64,
    pub(crate) requested_restarts: AtomicU64,
    pub(crate) kills: AtomicU64,
    pub(crate) limit_kills: AtomicU64,
    pub(crate) cpu_ns: AtomicU64,
    /// Non-zero timestamp (runtime clock ns) while this module is executing inside a guest
    /// call; `0` when idle or queued waiting for an engine call slot.
    pub(crate) in_call_since_ns: AtomicU64,
    /// Non-zero timestamp (runtime clock ns) while a guest call is queued waiting for an engine
    /// execution slot (for example in a browser host); kept separate from `in_call_since_ns`.
    pub(crate) queued_call_since_ns: AtomicU64,
    /// Cumulative nanoseconds spent waiting for an engine execution slot.
    pub(crate) total_call_slot_wait_ns: AtomicU64,
    /// Total number of guest calls that waited for an engine execution slot.
    pub(crate) call_slot_waits: AtomicU64,
    pub(crate) face_denials: AtomicU64,
    pub(crate) missing_dep_waits: AtomicU64,
    pub(crate) ticks: AtomicU64,
    pub(crate) throttled_ns: AtomicU64,
    pub(crate) paused_now: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    /// Full diagnostic crash trace (Wasmtime backtrace and guest log tail). Never exposed in
    /// cross-module `CallError::Crashed`; accessible only via `Host::crash_trace` or the
    /// explicit-grant service `core/CrashTrace@1`.
    pub(crate) last_crash_trace: Mutex<Option<String>>,
    pub(crate) empty_exports_after_ready: Mutex<Vec<String>>,
    /// Number of currently live slot handles held by this module instance.
    pub(crate) live_handles: AtomicUsize,
    /// Current count of active handler suspensions while holding staged writes/sends.
    pub(crate) staged_suspensions: AtomicU64,
    /// Peak `staged_suspensions` observed for this module.
    pub(crate) max_staged_suspensions: AtomicU64,
    /// Cumulative nanoseconds spent inside active WASM guest calls.
    pub(crate) total_in_call_ns: AtomicU64,
    /// Non-zero timestamp (runtime clock ns) while awaiting at least one outbound call reply.
    pub(crate) outbound_call_since_ns: AtomicU64,
    /// Cumulative nanoseconds spent awaiting completed/cancelled outbound call replies.
    pub(crate) total_outbound_call_ns: AtomicU64,
    /// Active outbound call target description (`"call:<kind>"`) while waiting on a call.
    pub(crate) waiting_on_call: Mutex<Option<String>>,
    /// `0` until first failure, else `now_ns.saturating_add(1)` of the module's first failure.
    pub(crate) first_failure_ns_plus1: AtomicU64,
    /// Per-module structured permission refusal counters.
    pub(crate) perm_no_grant: AtomicU64,
    pub(crate) perm_revoked: AtomicU64,
    pub(crate) perm_rate_limited: AtomicU64,
    pub(crate) recent_refusals: Mutex<VecDeque<funga_stroma::facts::PermissionRefusalEntry>>,
    /// Per-module log budget drop counters.
    pub(crate) log_dropped_lines: AtomicU64,
    pub(crate) log_dropped_bytes: AtomicU64,
    /// Reader-attributed decode failures observed inside this module.
    pub(crate) decode_failures: AtomicU64,
    /// Timers armed and fired by this module.
    pub(crate) timers_armed: AtomicU64,
    pub(crate) timers_fired: AtomicU64,
}

/// Read-only snapshot of a module's health counters.
#[derive(Debug, Clone, Default)]
pub struct ModHealthSnapshot {
    pub runs: u64,
    pub traps: u64,
    pub errors: u64,
    pub restarts: u64,
    pub requested_restarts: u64,
    pub kills: u64,
    pub limit_kills: u64,
    pub cpu_ns: u64,
    pub in_call_since_ns: u64,
    pub queued_call_since_ns: u64,
    pub total_call_slot_wait_ns: u64,
    pub call_slot_waits: u64,
    pub face_denials: u64,
    pub missing_dep_waits: u64,
    pub ticks: u64,
    pub throttled_ns: u64,
    pub paused_now: bool,
    pub last_error: Option<String>,
    pub empty_exports_after_ready: Vec<String>,
    pub live_handles: usize,
    pub staged_suspensions: u64,
    pub max_staged_suspensions: u64,
    /// Guest linear memory bytes currently in use by this module.
    pub guest_bytes: u64,
    /// Host-side memory bytes charged to this module (slots, families, handles, queues).
    pub host_bytes: i64,
    /// Total memory in use by this module (`guest_bytes + host_bytes.max(0)`).
    pub memory_bytes: u64,
}

impl ModHealth {
    pub fn snapshot(&self) -> ModHealthSnapshot {
        self.snapshot_with_account(None)
    }

    pub(crate) fn snapshot_with_account(&self, acct: Option<&Account>) -> ModHealthSnapshot {
        let (guest_bytes, host_bytes, memory_bytes) = match acct {
            Some(a) => {
                let g = a.guest();
                let h = a.host();
                (g.max(0) as u64, h, g.saturating_add(h).max(0) as u64)
            }
            None => (0, 0, 0),
        };
        ModHealthSnapshot {
            runs: self.runs.load(Ordering::Relaxed),
            traps: self.traps.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            restarts: self.restarts.load(Ordering::Relaxed),
            requested_restarts: self.requested_restarts.load(Ordering::Relaxed),
            kills: self.kills.load(Ordering::Relaxed),
            limit_kills: self.limit_kills.load(Ordering::Relaxed),
            cpu_ns: self.cpu_ns.load(Ordering::Relaxed),
            in_call_since_ns: self.in_call_since_ns.load(Ordering::Relaxed),
            queued_call_since_ns: self.queued_call_since_ns.load(Ordering::Relaxed),
            total_call_slot_wait_ns: self.total_call_slot_wait_ns.load(Ordering::Relaxed),
            call_slot_waits: self.call_slot_waits.load(Ordering::Relaxed),
            face_denials: self.face_denials.load(Ordering::Relaxed),
            missing_dep_waits: self.missing_dep_waits.load(Ordering::Relaxed),
            ticks: self.ticks.load(Ordering::Relaxed),
            throttled_ns: self.throttled_ns.load(Ordering::Relaxed),
            paused_now: self.paused_now.load(Ordering::Relaxed),
            last_error: self.last_error.lock().clone(),
            empty_exports_after_ready: self.empty_exports_after_ready.lock().clone(),
            live_handles: self.live_handles.load(Ordering::Relaxed),
            staged_suspensions: self.staged_suspensions.load(Ordering::Relaxed),
            max_staged_suspensions: self.max_staged_suspensions.load(Ordering::Relaxed),
            guest_bytes,
            host_bytes,
            memory_bytes,
        }
    }
}

/// Read-only snapshot of a module's memory accounting.
#[derive(Debug, Clone, Default)]
pub struct AccountSnapshot {
    id: u32,
    name: String,
    host_bytes: i64,
    host_peak: i64,
    guest_bytes: i64,
    objects: u64,
    refused: u64,
}

impl AccountSnapshot {
    pub(crate) fn from_account(a: &Account) -> Self {
        Self {
            id: a.id(),
            name: a.name().to_string(),
            host_bytes: a.host(),
            host_peak: a.host_peak(),
            guest_bytes: a.guest(),
            objects: a.objects(),
            refused: a.refused(),
        }
    }
    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn host(&self) -> i64 {
        self.host_bytes
    }
    pub fn host_peak(&self) -> i64 {
        self.host_peak
    }
    pub fn guest(&self) -> i64 {
        self.guest_bytes
    }
    pub fn total(&self) -> i64 {
        self.guest_bytes + self.host_bytes
    }
    pub fn objects(&self) -> u64 {
        self.objects
    }
    pub fn refused(&self) -> u64 {
        self.refused
    }
}

/// Sanitize a guest trap/interrupt error before delivering `CallError::Crashed` across module
/// boundaries so Wasmtime backtraces, internal symbols, and guest logs are never leaked.
pub(crate) fn sanitize_guest_err(e: &GuestErr) -> String {
    match e {
        GuestErr::Trap(_) => "module trapped".to_string(),
        GuestErr::FuelExhausted(_) => "module call exceeded fuel limit".to_string(),
        GuestErr::WallTimeout(_) => "module call exceeded wall-time limit".to_string(),
        GuestErr::Interrupted(s) => {
            if s.contains("built-in time limit") {
                "module call exceeded time limit".to_string()
            } else {
                "module interrupted".to_string()
            }
        }
        #[cfg(feature = "custom-engine")]
        GuestErr::Link(_) => "module link error".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModStatus {
    Loading,
    WaitingForPermission(Vec<String>),
    Starting,
    Running,
    Paused,
    Restarting,
    Reclaimed,
    Failed(String),
    Stopped,
    Unloaded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReclaimRestart {
    AsapWhenRoom,
    WhenNeeded,
    StayStopped,
}

#[derive(Debug, Clone, Copy)]
pub struct ModRestart {
    pub max: u32,
    pub base: Duration,
    pub max_delay: Duration,
    pub reclaim: ReclaimRestart,
    /// When `false` (default), `FuelExhausted` / `WallTimeout` limit traps transition directly to
    /// `ModStatus::Failed(...)` without burning restart budget. Explicit `Control::Restart` resets
    /// the crash counter.
    pub restart_on_limit: bool,
}
impl Default for ModRestart {
    fn default() -> Self {
        ModRestart {
            max: 5,
            base: Duration::from_millis(5),
            max_delay: Duration::from_millis(500),
            reclaim: ReclaimRestart::AsapWhenRoom,
            restart_on_limit: false,
        }
    }
}

/// Per-module host resource & rate caps enforced by `HostState` and `WtGuest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModuleCaps {
    pub max_actors: usize,
    pub max_handles: usize,
    pub max_family_handles: usize,
    pub max_patterns: usize,
    pub max_windows: usize,
    pub max_declared_targets_per_actor: usize,
    pub max_named_timers: usize,
    pub max_outbound_calls: usize,
    pub min_timer_delay_ms: u64,
    pub max_random_calls_per_sec: u32,
    pub max_random_bytes_per_sec: u64,
    pub max_fuel_per_turn: Option<u64>,
    pub max_wall_ms_per_turn: Option<u64>,
    pub max_fuel_per_window: Option<u64>,
    pub fuel_window_ms: u64,
    pub max_table_elements: usize,
    /// When `false`, guest-supplied `Note*` telemetry counts (`NoteLogDropped`, `NotePermRefusal`,
    /// `NoteSendFull`, `NoteBudgetRefusal`) are ignored completely so only host-observed truth is
    /// recorded. When `true`, they are still safely clamped to prevent counter saturation or hangs.
    pub trust_guest_telemetry: bool,
}

impl Default for ModuleCaps {
    fn default() -> Self {
        Self {
            max_actors: 4_096,
            max_handles: 16_384,
            max_family_handles: 4_096,
            max_patterns: 1_024,
            max_windows: 1_024,
            max_declared_targets_per_actor: 1_024,
            max_named_timers: 4_096,
            max_outbound_calls: 4_096,
            min_timer_delay_ms: 0,
            max_random_calls_per_sec: u32::MAX,
            max_random_bytes_per_sec: u64::MAX,
            max_fuel_per_turn: None,
            max_wall_ms_per_turn: None,
            max_fuel_per_window: None,
            fuel_window_ms: 10_000,
            max_table_elements: 1 << 20,
            trust_guest_telemetry: true,
        }
    }
}

impl ModuleCaps {
    /// Strict sandbox preset for untrusted modules (`OP_RAW_PROBE` off, `min_timer_delay_ms = 100`,
    /// sliding-window CPU ceiling, `table_elements <= 65_536`, guest `Note*` telemetry ignored).
    pub const fn untrusted() -> Self {
        Self {
            max_actors: 64,
            max_handles: 256,
            max_family_handles: 64,
            max_patterns: 32,
            max_windows: 32,
            max_declared_targets_per_actor: 64,
            max_named_timers: 64,
            max_outbound_calls: 64,
            min_timer_delay_ms: 100,
            max_random_calls_per_sec: 64,
            max_random_bytes_per_sec: 65_536,
            max_fuel_per_turn: Some(10_000_000),
            max_wall_ms_per_turn: Some(5_000),
            max_fuel_per_window: Some(50_000_000),
            fuel_window_ms: 10_000,
            max_table_elements: 65_536,
            trust_guest_telemetry: false,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
const MAX_FUEL_WINDOW_BUCKETS: u64 = 100;

/// Fixed time-bucket sliding fuel ledger that coalesces all turns sharing a time bucket so
/// unexpired fuel is never evicted regardless of turn rate.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub(crate) struct ModFuelWindow {
    buckets: VecDeque<(u64, u64)>,
    total: u64,
    bucket_ms: u64,
}

// Dirty queue
pub(crate) const REPLIES: u32 = u32::MAX - 1;
pub(crate) const CONTROL: u32 = u32::MAX - 2;
pub(crate) const GRANTS_CHANGED: u32 = u32::MAX - 3;

#[derive(Default)]
pub(crate) struct DirtyQ {
    q: Mutex<(VecDeque<u32>, funga_stroma_core::SwSet<u32>)>,
    waker: Mutex<Option<Waker>>,
    pub(crate) marks: AtomicU64,
}
impl DirtyQ {
    pub(crate) fn mark(&self, a: u32) {
        self.marks.fetch_add(1, Ordering::Relaxed);
        {
            let mut g = self.q.lock();
            if g.1.insert(a) {
                g.0.push_back(a);
            }
        }
        if let Some(w) = self.waker.lock().clone() {
            w.wake();
        }
    }
    pub(crate) fn pop(&self) -> Option<u32> {
        let mut g = self.q.lock();
        let a = g.0.pop_front()?;
        g.1.remove(&a);
        Some(a)
    }
    pub(crate) fn poll_next(&self, cx: &mut Context<'_>) -> Poll<u32> {
        if let Some(a) = self.pop() {
            return Poll::Ready(a);
        }
        *self.waker.lock() = Some(cx.waker().clone());
        if let Some(a) = self.pop() {
            return Poll::Ready(a);
        }
        Poll::Pending
    }
    pub(crate) fn len(&self) -> usize {
        self.q.lock().0.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
struct ActorWaker {
    q: Arc<DirtyQ>,
    a: u32,
}
impl Wake for ActorWaker {
    fn wake(self: Arc<Self>) {
        self.q.mark(self.a)
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.q.mark(self.a)
    }
}
pub(crate) fn actor_waker(q: &Arc<DirtyQ>, a: u32) -> Waker {
    Waker::from(Arc::new(ActorWaker { q: q.clone(), a }))
}

// Registry of modules

/// How modules tell the supervision that there is something to see to, so that it has nothing to do while nothing happens.
#[derive(Default)]
pub(crate) struct Attention {
    /// Nobody looks after long calls just now: whoever begins one has to say so ([`Self::calls_are_watched`]).
    calls_unwatched: AtomicBool,
    /// A call began while nobody looked after them.
    pub(crate) call_began: Arc<Notify>,
    pub(crate) trapped: Arc<Notify>,
}
impl Attention {
    /// `false` before looking at all calls and finding none: from then on the next to begin gives notice. All of these are
    /// `SeqCst`, here and in [`ModShared::call_begins`], and that is what makes it sure: a call writes when it began and
    /// then reads this; the watcher writes this and then reads the calls. One of the two sees the other.
    pub(crate) fn calls_are_watched(&self, watched: bool) {
        self.calls_unwatched.store(!watched, Ordering::SeqCst);
    }
}

pub struct ModRegistry {
    pub(crate) mods: RwLock<HashMap<u32, Arc<ModShared>>>,
    next: AtomicU32,
    pub(crate) native: OnceAcct,
    pub(crate) names: RwLock<HashMap<String, u32>>,
    pub(crate) binding_notify: Arc<Notify>,
    pub(crate) attention: Attention,
}
impl Default for ModRegistry {
    fn default() -> Self {
        Self {
            mods: RwLock::new(HashMap::new()),
            next: AtomicU32::new(0),
            native: OnceAcct::default(),
            names: RwLock::new(HashMap::new()),
            binding_notify: Notify::new(),
            attention: Attention::default(),
        }
    }
}
#[derive(Default)]
pub(crate) struct OnceAcct(pub(crate) std::sync::OnceLock<AccountRef>);
impl ModRegistry {
    pub(crate) fn new_with_totals(totals: Arc<funga_stroma_core::account::AccountTotals>) -> Arc<ModRegistry> {
        let r = ModRegistry {
            next: AtomicU32::new(1),
            ..Default::default()
        };
        let _ = r.native.0.set(Account::new_with_totals(0, "native", totals));
        Arc::new(r)
    }
    pub(crate) fn next_id(&self) -> u32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }
    pub fn get(&self, id: u32) -> Option<Arc<ModShared>> {
        self.mods.read().get(&id).cloned()
    }
    pub fn by_name(&self, n: &str) -> Option<Arc<ModShared>> {
        if crate::opt::get().nameidx {
            let id = *self.names.read().get(n)?;
            return self.get(id);
        }
        self.mods.read().values().find(|m| m.name == n).cloned()
    }
    pub(crate) fn insert(&self, m: Arc<ModShared>) {
        let has_bindings = !m.import_bindings.is_empty();
        self.names.write().insert(m.name.clone(), m.id);
        self.mods.write().insert(m.id, m);
        if has_bindings {
            self.binding_notify.notify();
        }
    }
    pub(crate) fn remove(&self, id: u32) {
        if let Some(m) = self.mods.write().remove(&id) {
            let has_bindings = !m.import_bindings.is_empty();
            let mut n = self.names.write();
            if n.get(&m.name) == Some(&id) {
                n.remove(&m.name);
            }
            drop(n);
            if has_bindings {
                self.binding_notify.notify();
            }
        }
    }
    pub fn all(&self) -> Vec<Arc<ModShared>> {
        let mut v: Vec<_> = self.mods.read().values().cloned().collect();
        v.sort_by_key(|m| m.id);
        v
    }
}

pub(crate) fn install_charge(reg: &Arc<ModRegistry>, r: &Arc<dyn ErasedReq>) {
    let reg2 = Arc::downgrade(reg);
    r.set_charge(Arc::new(move |from: u32, n: i64| {
        if n == 0 {
            return;
        }
        let Some(reg) = reg2.upgrade() else { return };
        if let Some(m) = reg.get(from) {
            if n > 0 {
                m.budget.charge_unbounded(&m, n);
            } else {
                m.budget.release(&m, -n);
            }
        }
    }));
}

// Shared module record
/// Host-owned live guest instance container enabling host-direct `unload` and `kill` without
/// waiting for a module worker turn when the module is not inside a WASM call.
#[derive(Default)]
pub(crate) struct LiveInstance {
    pub(crate) guest: Option<Box<dyn Guest>>,
    pub(crate) inst_scope: ScopeId,
    pub(crate) in_call: bool,
    pub(crate) unloaded: bool,
    pub(crate) tearing_down: bool,
    pub(crate) unload_report: Option<UnloadReport>,
}

pub(crate) struct HostNamedTimerEntry {
    pub(crate) generation: u64,
    pub(crate) cancel: Arc<funga_stroma_core::notify::Flag>,
    pub(crate) charge: i64,
}

/// Shared per-module host record (private fields; read-only getters and snapshots only).
pub struct ModShared {
    pub(crate) id: u32,
    pub(crate) name: String,
    pub(crate) name_arc: Arc<str>,
    pub(crate) sys: System,
    pub(crate) account: AccountRef,
    pub(crate) grants: Arc<Grants>,
    pub(crate) budget: Arc<Budget>,
    pub(crate) broker: Arc<Broker>,
    pub(crate) registry: Arc<ModRegistry>,
    pub(crate) log_drops: Arc<LogDropLedger>,
    pub(crate) log_budget_override: Option<LogBudget>,
    pub(crate) log_window: Mutex<ModLogWindow>,
    /// The instance's `for_each_in`s, and those of the last instance while the next one starts: the children
    /// they had yet to mount are still coming then.
    pub(crate) mounters: Mutex<Vec<std::sync::Weak<funga_stroma_core::coming::MounterGuard>>>,
    pub(crate) kept_mounters: Mutex<Vec<Arc<funga_stroma_core::coming::MounterGuard>>>,
    /// Some exports were not served at the start and may be yet ([`Self::fail_unserved_exports`]).
    pub(crate) exports_undecided: AtomicBool,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fuel_window: Mutex<ModFuelWindow>,
    pub(crate) allow_raw_probe: bool,
    pub(crate) caps: ModuleCaps,
    pub(crate) decl: RwLock<ModuleDecl>,
    pub(crate) strict_override: Option<bool>,
    pub(crate) soft_override: Option<u64>,
    pub(crate) inst_mem_max_pages: Mutex<Option<u64>>,
    pub(crate) wasm_sha256: RwLock<String>,
    pub(crate) wasm_bytes_for_inst: RwLock<Arc<[u8]>>,
    /// Load-time import bindings (`requested_kind -> (target_kind, shape, fp)`).
    pub(crate) import_bindings: HashMap<String, (String, String, u64)>,
    /// True when the loaded `.wasm` exports `stroma2_uses_plain_clock`.
    pub(crate) uses_plain_clock: AtomicBool,
    /// Optional deterministic `.strec` recording buffer.
    pub(crate) recording: Mutex<Option<funga_stroma::v2_wire::ModuleRecording>>,
    pub(crate) host_named_timers: Mutex<HashMap<String, HostNamedTimerEntry>>,
    pub(crate) fired_named_timer_keys: Mutex<VecDeque<String>>,
    pub(crate) host_named_timer_gen: AtomicU64,
    pub(crate) scope: ScopeId,
    pub(crate) ctl: Ctl,
    pub(crate) health: ModHealth,
    pub(crate) dirty: Arc<DirtyQ>,
    pub(crate) status: Mutex<ModStatus>,
    pub(crate) ending: Mutex<Option<funga_stroma_core::ActorEnding>>,
    pub(crate) ever_ready: AtomicBool,
    /// True when the current instance was started via in-place restart, swap, or reclaim.
    pub(crate) restarted_in_place: AtomicBool,
    pub(crate) decl_diffs: Mutex<Vec<DeclDiff>>,
    pub(crate) status_notify: Arc<Notify>,
    pub(crate) exports: Mutex<Vec<Arc<SlotCore>>>,
    pub(crate) controls: Mutex<VecDeque<Control>>,
    pub(crate) restart: Mutex<ModRestart>,
    pub(crate) missing: Mutex<funga_stroma_core::func::MissingDep>,
    pub(crate) boundary: Arc<Boundary>,
    pub(crate) engine_name: Mutex<&'static str>,
    pub(crate) instance_gen: AtomicU64,
    pub(crate) last_swap_ns: AtomicU64,
    /// Host-owned live WASM instance slot. Leaf lock — never hold while calling `System` or `drop(guest)`.
    pub(crate) live: Mutex<LiveInstance>,
    pub(crate) live_cv: Condvar,
    pub(crate) live_notify: Arc<Notify>,
    /// True while `Driver::run` is parked in its idle poll with no pending grants, lifecycle, or
    /// dirty-actor work.
    pub(crate) driver_parked: AtomicBool,
    /// Direct host interrupt hook (bumps this module's Wasmtime epoch immediately on
    /// `stop`/`restart`/`unload`/`kill` even if no periodic ticker has fired).
    pub(crate) interrupt_fn: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Persistent per-slot charged bytes for module-owned state slots surviving restart/swap.
    pub(crate) published_charged: Mutex<HashMap<u64, i64>>,
    /// Persistent per-entry charged bytes for module-owned family/log entries surviving restart/swap.
    pub(crate) family_charged: Mutex<HashMap<u64, HashMap<funga_stroma_core::Bytes, i64>>>,
    /// Persistent per-slot creation charges for module-scoped slots (exported, private state, and
    /// waiting placeholders) surviving restart/swap and released only on slot removal or unload.
    pub(crate) slot_charged: Mutex<HashMap<u64, i64>>,
    /// Persistent per-family-index creation charges for writable families claimed by this module
    /// (survives restart/swap and drains on unload; pruned from `System::families` by `remove_scope`).
    pub(crate) owned_families: Mutex<HashMap<u64, i64>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) sched_group: Mutex<Option<Arc<funga_stroma_core::sched::Group>>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) sched: Mutex<Option<funga_stroma_core::sched::Sched>>,
}
impl ModShared {
    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    /// A call began at `at`; `since` is where that is kept (one of [`ModHealth`]'s `..._since_ns`).
    pub(crate) fn call_begins(&self, since: &AtomicU64, at: u64) {
        let a = &self.registry.attention;
        since.store(at, Ordering::SeqCst);
        if a.calls_unwatched.load(Ordering::SeqCst) && a.calls_unwatched.swap(false, Ordering::SeqCst) {
            a.call_began.notify();
        }
    }
    /// One more crash. The supervision counts by what this counter has grown, so that no crash is lost if it looks once for two.
    pub(crate) fn count_trap(&self) {
        self.health.traps.fetch_add(1, Ordering::Relaxed);
        self.registry.attention.trapped.notify();
    }
    pub fn status(&self) -> ModStatus {
        self.status.lock().clone()
    }
    pub fn ending(&self) -> Option<funga_stroma_core::ActorEnding> {
        self.ending.lock().clone()
    }
    pub fn decl(&self) -> ModuleDecl {
        self.decl.read().clone()
    }
    pub fn decl_diffs(&self) -> Vec<DeclDiff> {
        self.decl_diffs.lock().clone()
    }
    pub fn account(&self) -> AccountSnapshot {
        AccountSnapshot::from_account(&self.account)
    }
    pub fn health(&self) -> ModHealthSnapshot {
        self.health.snapshot_with_account(Some(&self.account))
    }
    /// True while the module's driver currently holds the live guest instance checked out
    /// (`live.in_call`). While true, `Host::kill` takes its armed/interrupt path rather than
    /// tearing down synchronously on the caller.
    pub fn instance_held(&self) -> bool {
        self.live.lock().in_call
    }
    /// True when the module is `Running`, its guest instance is checked in (not held by a turn),
    /// its dirty queue is empty, and its driver loop is parked waiting for new work (so
    /// `Host::kill` takes the host-direct path unless new work arrives).
    pub fn is_idle(&self) -> bool {
        if !matches!(*self.status.lock(), ModStatus::Running) {
            return false;
        }
        if !self.driver_parked.load(Ordering::Acquire) || !self.dirty.is_empty() {
            return false;
        }
        let live = self.live.lock();
        !live.in_call && live.guest.is_some() && !live.unloaded && !live.tearing_down
    }
    /// Declared WASM linear-memory maximum pages (`None` when unbounded, `Some(max_pages)` when
    /// bounded) observed on the most recently instantiated guest module.
    pub fn instantiated_memory_max_pages(&self) -> Option<u64> {
        *self.inst_mem_max_pages.lock()
    }
    /// Resolve `declared_kind` through this module's load-time `LoadOpts::bind_import` table.
    pub(crate) fn resolve_imported_kind(&self, declared_kind: &str) -> String {
        self.import_bindings
            .get(declared_kind)
            .map(|(target, _, _)| target.clone())
            .unwrap_or_else(|| declared_kind.to_string())
    }
    pub(crate) fn import_binding_map(&self) -> HashMap<String, String> {
        self.import_bindings
            .iter()
            .map(|(req, (tgt, _, _))| (req.clone(), tgt.clone()))
            .collect()
    }
    pub(crate) fn set_wasm_sha256_str(&self, sha_hex: String, wasm_bytes: &[u8]) {
        let digest = decl::sha256_bytes(wasm_bytes);
        *self.wasm_sha256.write() = sha_hex;
        if let Some(rec) = self.recording.lock().as_mut() {
            rec.wasm_sha256 = digest;
        }
    }
    pub(crate) fn apply_load_overrides(&self, d: &mut ModuleDecl) {
        funga_stroma_wire::__apply_load_overrides(d, self.strict_override, self.soft_override);
    }
    pub(crate) fn note_failure_now(&self) {
        let now_plus1 = self.sys.rt.now().0.saturating_add(1).max(1);
        let _ = self
            .health
            .first_failure_ns_plus1
            .compare_exchange(0, now_plus1, Ordering::Relaxed, Ordering::Relaxed);
    }
    pub(crate) fn record_perm_refusal(&self, r: &Refusal) {
        match r.reason {
            RefusalReason::NoGrant => {
                self.health.perm_no_grant.fetch_add(1, Ordering::Relaxed);
            }
            RefusalReason::Revoked => {
                self.health.perm_revoked.fetch_add(1, Ordering::Relaxed);
            }
            RefusalReason::RateLimited => {
                self.health.perm_rate_limited.fetch_add(1, Ordering::Relaxed);
            }
            RefusalReason::NotOwner
            | RefusalReason::PrivateSlot
            | RefusalReason::ShapeFingerprintMismatch
            | RefusalReason::UndeclaredSendTarget => {
                return;
            }
        }
        let at_mono_ms = self.sys.rt.now().0 / 1_000_000;
        let mut ring = self.health.recent_refusals.lock();
        if ring.len() >= 16 {
            ring.pop_front();
        }
        let reason = match r.reason {
            RefusalReason::NoGrant => funga_stroma::RefusalReason::NoGrant,
            RefusalReason::Revoked => funga_stroma::RefusalReason::Revoked,
            RefusalReason::RateLimited => funga_stroma::RefusalReason::RateLimited,
            RefusalReason::NotOwner => funga_stroma::RefusalReason::NotOwner,
            RefusalReason::PrivateSlot => funga_stroma::RefusalReason::PrivateSlot,
            RefusalReason::ShapeFingerprintMismatch => funga_stroma::RefusalReason::ShapeFingerprintMismatch,
            RefusalReason::UndeclaredSendTarget => funga_stroma::RefusalReason::UndeclaredSendTarget,
        };
        ring.push_back(funga_stroma::facts::PermissionRefusalEntry {
            kind: r.target.clone(),
            direction: r.direction.clone(),
            reason,
            at_mono_ms,
        });
    }
    pub(crate) fn active_log_budget(&self) -> LogBudget {
        self.log_budget_override.unwrap_or_else(|| self.log_drops.budget())
    }
    #[cfg(not(target_arch = "wasm32"))]
    fn fuel_bucket_ms(window_ms: u64) -> u64 {
        window_ms.div_ceil(MAX_FUEL_WINDOW_BUCKETS).max(100)
    }
    #[cfg(not(target_arch = "wasm32"))]
    fn evict_expired_fuel_buckets(win: &mut ModFuelWindow, now_ms: u64, window_ms: u64) {
        if window_ms == 0 {
            return;
        }
        let width = win.bucket_ms.max(Self::fuel_bucket_ms(window_ms));
        let expire_after = window_ms.saturating_add(width);
        while let Some(&(ts_ms, _)) = win.buckets.front() {
            if now_ms.saturating_sub(ts_ms) >= expire_after {
                if let Some((_, old)) = win.buckets.pop_front() {
                    win.total = win.total.saturating_sub(old);
                }
            } else {
                break;
            }
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn remaining_window_fuel(&self, now_ms: u64, cap: u64, window_ms: u64) -> u64 {
        let mut win = self.fuel_window.lock();
        Self::evict_expired_fuel_buckets(&mut win, now_ms, window_ms);
        cap.saturating_sub(win.total)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn record_window_fuel(&self, now_ms: u64, consumed: u64, window_ms: u64) {
        if consumed == 0 {
            return;
        }
        let mut win = self.fuel_window.lock();
        let req_width = Self::fuel_bucket_ms(window_ms);
        if win.bucket_ms == 0 {
            win.bucket_ms = req_width;
        } else if req_width > win.bucket_ms {
            // Re-coalesce existing buckets into the wider width without dropping any fuel.
            let old = std::mem::take(&mut win.buckets);
            win.bucket_ms = req_width;
            for (ts, fuel) in old {
                let start = (ts / req_width) * req_width;
                if let Some(last) = win.buckets.back_mut()
                    && last.0 == start
                {
                    last.1 = last.1.saturating_add(fuel);
                } else {
                    win.buckets.push_back((start, fuel));
                }
            }
        }
        Self::evict_expired_fuel_buckets(&mut win, now_ms, window_ms);
        let width = win.bucket_ms;
        let start = (now_ms / width) * width;
        if let Some(existing) = win.buckets.iter_mut().rev().find(|b| b.0 == start) {
            existing.1 = existing.1.saturating_add(consumed);
        } else if let Some(pos) = win.buckets.iter().position(|b| b.0 > start) {
            win.buckets.insert(pos, (start, consumed));
        } else {
            win.buckets.push_back((start, consumed));
        }
        win.total = win.total.saturating_add(consumed);
    }
    pub(crate) fn try_consume_log_budget(&self, byte_len: usize) -> bool {
        let budget = self.active_log_budget();
        let period_ns = budget.period_ns();
        let now_ns = self.sys.rt.now().0;
        let b64 = byte_len as u64;
        let over = {
            let mut win = self.log_window.lock();
            while let Some(&(ts, _)) = win.entries.front() {
                if now_ns.saturating_sub(ts) >= period_ns {
                    if let Some((_, old_len)) = win.entries.pop_front() {
                        win.bytes = win.bytes.saturating_sub(old_len as u64);
                    }
                } else {
                    break;
                }
            }
            if budget.max_lines == 0
                || (win.entries.len() as u64) >= (budget.max_lines as u64)
                || win.bytes.saturating_add(b64) > budget.max_bytes
            {
                true
            } else {
                win.entries.push_back((now_ns, byte_len));
                win.bytes = win.bytes.saturating_add(b64);
                false
            }
        };
        if over {
            self.record_dropped_logs(1, b64);
            false
        } else {
            true
        }
    }
    pub(crate) fn remaining_log_budget(&self) -> (u32, u64) {
        let budget = self.active_log_budget();
        let period_ns = budget.period_ns();
        let now_ns = self.sys.rt.now().0;
        let mut win = self.log_window.lock();
        while let Some(&(ts, _)) = win.entries.front() {
            if now_ns.saturating_sub(ts) >= period_ns {
                if let Some((_, old_len)) = win.entries.pop_front() {
                    win.bytes = win.bytes.saturating_sub(old_len as u64);
                }
            } else {
                break;
            }
        }
        let rem_lines = (budget.max_lines as u64)
            .saturating_sub(win.entries.len() as u64)
            .min(u32::MAX as u64) as u32;
        let rem_bytes = budget.max_bytes.saturating_sub(win.bytes);
        (rem_lines, rem_bytes)
    }
    pub(crate) fn record_dropped_logs(&self, lines: u64, bytes: u64) {
        if lines == 0 {
            return;
        }
        self.health.log_dropped_lines.fetch_add(lines, Ordering::Relaxed);
        self.health.log_dropped_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.log_drops.record_drops(&self.name, lines, bytes);
    }
    pub(crate) fn arm_host_named_timer(
        self: &Arc<Self>,
        key: String,
        deadline: funga_stroma_core::seam::Instant,
        target_core: Arc<SlotCore>,
        sender_actor: u64,
        msg: Vec<u8>,
        charge: i64,
    ) -> Result<(), CallError> {
        let generation = self
            .host_named_timer_gen
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            .max(1);
        let cancel = funga_stroma_core::notify::Flag::new();
        let old = {
            let mut timers = self.host_named_timers.lock();
            if !timers.contains_key(&key) && timers.len() >= self.caps.max_named_timers {
                self.budget.release(self, charge);
                self.account.inc_refused();
                return Err(CallError::Full);
            }
            timers.insert(
                key.clone(),
                HostNamedTimerEntry {
                    generation,
                    cancel: cancel.clone(),
                    charge,
                },
            )
        };
        self.health.timers_armed.fetch_add(1, Ordering::Relaxed);
        self.fired_named_timer_keys.lock().retain(|k| k != &key);
        if let Some(prev) = old {
            prev.cancel.set();
            self.budget.release(self, prev.charge);
        }
        let m = Arc::clone(self);
        let rt = self.sys.rt.clone();
        let task_name = format!("stroma-mod-after-{}", self.name);
        rt.clone().spawn(&task_name, async move {
            let mut cancel_fut = cancel.wait();
            let mut sleep_fut = rt.sleep_until_classed(deadline, funga_stroma_core::TimerClass::OneShot);
            match (funga_stroma_core::seam::Select2 {
                a: &mut cancel_fut,
                b: &mut sleep_fut,
            })
            .await
            {
                funga_stroma_core::seam::Either::Left(()) => return,
                funga_stroma_core::seam::Either::Right(()) => {}
            }
            let still_live = {
                let mut g = m.host_named_timers.lock();
                if g.get(&key).is_some_and(|e| e.generation == generation) {
                    g.remove(&key);
                    true
                } else {
                    false
                }
            };
            if !still_live {
                return;
            }
            if m.caps.max_named_timers > 0 {
                let mut fired = m.fired_named_timer_keys.lock();
                if !fired.iter().any(|k| k == &key) {
                    while fired.len() >= m.caps.max_named_timers {
                        fired.pop_front();
                    }
                    fired.push_back(key.clone());
                }
            }
            m.budget.release(&m, charge);
            m.health.timers_fired.fetch_add(1, Ordering::Relaxed);
            // If this timer targets a slot owned by `m` while `m` is restarting in place
            // (`Host::restart` or crash-restart), wait until `m` finishes starting so private and
            // exported slots recreated during `stroma_init` receive the firing.
            if target_core.module() == Some(m.id) {
                let mut sl = m.status_notify.listener();
                while matches!(
                    m.status(),
                    ModStatus::Loading | ModStatus::Starting | ModStatus::Restarting
                ) {
                    if m.is_unloaded() || cancel.is_set() {
                        return;
                    }
                    let mut c_wait = cancel.wait();
                    match (funga_stroma_core::seam::Select2 {
                        a: sl.changed(),
                        b: &mut c_wait,
                    })
                    .await
                    {
                        funga_stroma_core::seam::Either::Left(()) => {}
                        funga_stroma_core::seam::Either::Right(()) => return,
                    }
                }
            }
            if m.is_unloaded() || cancel.is_set() {
                return;
            }
            let live_core = if !target_core.is_gone() {
                Some(target_core)
            } else {
                m.sys
                    .lookup_ns(&target_core.kind, &target_core.family_ns, &target_core.key)
                    .filter(|c| !c.is_gone())
            };
            let Some(core) = live_core else {
                return;
            };
            let is_own = core.module() == Some(m.id) && !core.placeholder.load(Ordering::SeqCst);
            if !is_own
                && let Err(ref r) = m
                    .grants
                    .allowed_key_ns(&m.name, &core.kind, &core.key, Dir::Call, rt.now().0)
            {
                m.record_perm_refusal(r);
                return;
            }
            if let Some(Erased::Req(req)) = m.sys.erased(&core) {
                let env_charge = (msg.len() as i64).saturating_add(funga_stroma_core::account::cost::ENVELOPE);
                if m.budget.check(&m, env_charge).is_err() {
                    m.account.inc_refused();
                    return;
                }
                let _actor_guard = funga_stroma_core::seam::enter_actor(sender_actor);
                let _mod_ns_guard = funga_stroma_core::seam::enter_sender_mod_name(Some(m.name_arc.clone()));
                let _ = req.send(&msg, m.id, false, None, None, rt.now(), env_charge);
            }
        });
        Ok(())
    }
    pub(crate) fn cancel_host_named_timer(&self, key: &str) -> bool {
        self.fired_named_timer_keys.lock().retain(|k| k != key);
        if let Some(old) = self.host_named_timers.lock().remove(key) {
            old.cancel.set();
            self.budget.release(self, old.charge);
            true
        } else {
            false
        }
    }
    pub(crate) fn cancel_all_host_named_timers(&self) {
        self.fired_named_timer_keys.lock().clear();
        let drained: Vec<HostNamedTimerEntry> = self.host_named_timers.lock().drain().map(|(_, e)| e).collect();
        for e in drained {
            e.cancel.set();
            self.budget.release(self, e.charge);
        }
    }
    pub(crate) fn take_timer_sync(&self) -> Option<(Vec<String>, Vec<String>)> {
        let mut g = self.fired_named_timer_keys.lock();
        if g.is_empty() {
            None
        } else {
            Some((Vec::new(), g.drain(..).collect()))
        }
    }
    /// Snapshot of all per-module facts.
    pub fn facts(&self) -> ModuleFacts {
        let h = self.health();
        let a = self.account();
        let b = self.boundary();
        let st = self.status();
        let now_ns = self.sys.rt.now().0;
        let ModHealth {
            runs: _,
            traps: _,
            errors: _,
            restarts: _,
            requested_restarts: _,
            kills: _,
            limit_kills: _,
            cpu_ns: _,
            in_call_since_ns: _,
            queued_call_since_ns: _,
            total_call_slot_wait_ns: _,
            call_slot_waits: _,
            face_denials: _,
            missing_dep_waits: _,
            ticks: _,
            throttled_ns: _,
            paused_now: _,
            last_error: _,
            last_crash_trace: _,
            empty_exports_after_ready: _,
            live_handles: _,
            staged_suspensions: _,
            max_staged_suspensions: _,
            total_in_call_ns,
            outbound_call_since_ns,
            total_outbound_call_ns,
            waiting_on_call,
            first_failure_ns_plus1,
            perm_no_grant,
            perm_revoked,
            perm_rate_limited,
            recent_refusals,
            log_dropped_lines,
            log_dropped_bytes,
            decode_failures,
            timers_armed,
            timers_fired,
        } = &self.health;
        let ModHealthSnapshot {
            runs,
            traps,
            errors,
            restarts,
            requested_restarts,
            kills,
            limit_kills,
            cpu_ns,
            in_call_since_ns,
            queued_call_since_ns,
            total_call_slot_wait_ns,
            call_slot_waits,
            face_denials,
            missing_dep_waits,
            ticks,
            throttled_ns,
            paused_now,
            last_error,
            empty_exports_after_ready: _,
            live_handles,
            staged_suspensions,
            max_staged_suspensions,
            guest_bytes,
            host_bytes,
            memory_bytes,
        } = h;
        let AccountSnapshot {
            id: _,
            name: _,
            host_bytes: _,
            host_peak,
            guest_bytes: _,
            objects,
            refused,
        } = a;
        let BoundarySnapshot {
            bytes_in,
            bytes_out,
            calls_in,
            calls_out,
            dep_sends,
            dep_skips,
            host_copy_bytes,
            family_abi_calls,
        } = b;
        let active_in_call_ns = if in_call_since_ns != 0 {
            now_ns.saturating_sub(in_call_since_ns)
        } else {
            0
        };
        let out_since = outbound_call_since_ns.load(Ordering::Relaxed);
        let active_out_call_ns = if out_since != 0 {
            now_ns.saturating_sub(out_since)
        } else {
            0
        };
        let in_call_ns = total_in_call_ns
            .load(Ordering::Relaxed)
            .saturating_add(active_in_call_ns)
            .saturating_add(
                total_outbound_call_ns
                    .load(Ordering::Relaxed)
                    .saturating_add(active_out_call_ns),
            );
        let active_queued_ns = if queued_call_since_ns != 0 {
            now_ns.saturating_sub(queued_call_since_ns)
        } else {
            0
        };
        let sched_wait_ns = {
            #[cfg(not(target_arch = "wasm32"))]
            {
                let sched_opt = self.sched.lock().clone();
                let grp_opt = self.sched_group.lock().clone();
                match (sched_opt, grp_opt) {
                    (Some(s), Some(g)) => g.total_wait_ns(s.now_ns()),
                    _ => 0,
                }
            }
            #[cfg(target_arch = "wasm32")]
            {
                0
            }
        };
        let waiting_turn_ns = total_call_slot_wait_ns
            .saturating_add(active_queued_ns)
            .saturating_add(sched_wait_ns);
        let waiting_on = match &st {
            ModStatus::WaitingForPermission(missing) => Some(format!("permission:{}", missing.join(","))),
            _ => {
                if let Some(call_t) = waiting_on_call.lock().clone() {
                    Some(call_t)
                } else if queued_call_since_ns != 0 {
                    Some("call_slot".to_string())
                } else {
                    None
                }
            }
        };
        let first_failure_at_ms = match first_failure_ns_plus1.load(Ordering::Relaxed) {
            0 => None,
            v => Some((v - 1) / 1_000_000),
        };
        let declared_version = self.decl.read().version().to_string();
        let wasm_sha256 = self.wasm_sha256.read().clone();
        ModuleFacts {
            id: self.id,
            name: self.name.clone(),
            wasm_sha256,
            declared_version,
            status: format!("{st:?}"),
            instance_gen: self.instance_gen(),
            first_failure_at_ms,
            last_error,
            runs,
            traps,
            errors,
            restarts,
            requested_restarts,
            kills,
            limit_kills,
            cpu_ns,
            throttled_ns,
            paused_now,
            in_call_ms: in_call_ns / 1_000_000,
            waiting_turn_ms: waiting_turn_ns / 1_000_000,
            call_slot_waits,
            missing_dep_waits,
            waiting_on,
            live_handles: live_handles as u64,
            guest_bytes,
            host_bytes,
            memory_bytes,
            host_peak_bytes: host_peak,
            objects,
            memory_refused: refused,
            perm_no_grant: perm_no_grant.load(Ordering::Relaxed),
            perm_revoked: perm_revoked.load(Ordering::Relaxed),
            perm_rate_limited: perm_rate_limited.load(Ordering::Relaxed),
            recent_refusals: recent_refusals.lock().iter().cloned().collect(),
            log_dropped_lines: log_dropped_lines.load(Ordering::Relaxed),
            log_dropped_bytes: log_dropped_bytes.load(Ordering::Relaxed),
            decode_failures: decode_failures.load(Ordering::Relaxed),
            face_denials,
            staged_suspensions,
            max_staged_suspensions,
            timers_armed: timers_armed.load(Ordering::Relaxed),
            timers_fired: timers_fired.load(Ordering::Relaxed),
            ticks,
            bytes_in,
            bytes_out,
            calls_in,
            calls_out,
            dep_sends,
            dep_skips,
            host_copy_bytes,
            family_abi_calls,
        }
    }
    pub fn was_restarted(&self) -> bool {
        self.restarted_in_place.load(Ordering::Acquire)
    }
    pub(crate) fn is_unloaded(&self) -> bool {
        self.live.lock().unloaded
    }
    pub fn boundary(&self) -> BoundarySnapshot {
        self.boundary.snapshot()
    }
    pub fn instance_gen(&self) -> u64 {
        self.instance_gen.load(Ordering::Relaxed)
    }
    pub fn engine_name(&self) -> &'static str {
        *self.engine_name.lock()
    }
    pub fn is_paused(&self) -> bool {
        self.ctl.is_paused()
    }
    pub fn throttle_pct(&self) -> u32 {
        self.ctl.throttle_pct()
    }
    pub fn last_swap_ns(&self) -> u64 {
        self.last_swap_ns.load(Ordering::Relaxed)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sched_weight(&self) -> u32 {
        self.sched_group
            .lock()
            .as_ref()
            .map(|g| g.weight.load(Ordering::Relaxed))
            .unwrap_or(1024)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sched_group_counter_snapshot(&self) -> Option<funga_stroma_core::sched::GroupCounterSnapshot> {
        self.sched_group.lock().as_ref().map(|g| g.counter_snapshot())
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub fn sched_worker_counter_snapshot(&self) -> Option<funga_stroma_core::sched::SchedWorkerCounterSnapshot> {
        self.sched.lock().as_ref().map(|s| s.worker_counter_snapshot())
    }
    pub(crate) fn set_ending(&self, e: funga_stroma_core::ActorEnding) {
        *self.ending.lock() = Some(e);
    }
    /// Trigger the engine interrupt hook (e.g. `Engine::increment_epoch`) without waiting
    /// for a periodic epoch tick.
    pub(crate) fn interrupt_now(&self) {
        let f = self.interrupt_fn.lock().clone();
        if let Some(f) = f {
            f();
        }
    }
    /// Urgent host-initiated stop/unload preemption: bumps this module's interrupt hook and
    /// promotes its scheduler group into the urgent lane while preempting busy module workers,
    /// so active modules unwind promptly even under worker saturation or vruntime skew.
    pub(crate) fn preempt_for_stop(&self) {
        self.interrupt_now();
        #[cfg(not(target_arch = "wasm32"))]
        {
            let sched = self.sched.lock().clone();
            let group = self.sched_group.lock().clone();
            if let (Some(s), Some(g)) = (sched, group) {
                s.promote_urgent(&g);
            }
        }
    }
    /// Clear urgent-stop priority when starting or restarting a live instance.
    pub(crate) fn clear_urgent_stop(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = self.sched_group.lock().as_ref() {
            g.set_urgent_stop(false);
        }
    }
    /// Mark an exported slot `Status::Failed(reason)` and fail every request already queued on it
    /// with `CallError::Failed(reason)`, matching `System::release_scope_resources_failed`.
    pub(crate) fn fail_slot_and_drain(sys: &System, e: &Arc<SlotCore>, reason: &str) {
        if e.is_gone() {
            return;
        }
        e.set_status(Status::Failed(reason.to_string()));
        let fw = e.fail_waiting.lock().clone();
        if let Some(f) = fw {
            f(CallError::Failed(reason.to_string()), false);
        }
        match sys.erased(e) {
            Some(Erased::Req(r)) => {
                r.drain_fail(CallError::Failed(reason.to_string()), sys.rt.now());
                r.notifier().notify();
            }
            Some(Erased::State(st)) => st.notifier().notify(),
            _ => {}
        }
    }

    /// After a start: what is exported and not served fails, with everything that waits there. Not a member that
    /// a `for_each_in` of this instance has yet to mount (after a restart in place that is every one of
    /// them, with its queue): that is decided when the `for_each_in` has been through its family.
    pub(crate) fn fail_unserved_exports(&self) {
        let exports: Vec<Arc<SlotCore>> = self.exports.lock().clone();
        let mut undecided = false;
        for e in exports
            .iter()
            .filter(|e| e.shape == "request" && e.producer.lock().is_none())
        {
            if self.sys.module_brings(&self.name, e) {
                undecided = true;
            } else {
                Self::fail_slot_and_drain(&self.sys, e, "declared but not served after ready");
            }
        }
        self.exports_undecided.store(undecided, Ordering::Release);
    }

    pub(crate) fn fail_exports_and_drain(&self, reason: &str) {
        let exports: Vec<Arc<SlotCore>> = self.exports.lock().clone();
        for e in &exports {
            Self::fail_slot_and_drain(&self.sys, e, reason);
        }
    }

    pub(crate) fn note_mounter(
        &self,
        fam: Arc<funga_stroma_core::system::FamilyIdx>,
    ) -> Arc<funga_stroma_core::coming::MounterGuard> {
        let guard = Arc::new(self.sys.note_mounter(fam, Some(self.name_arc.clone())));
        let mut all = self.mounters.lock();
        all.retain(|w| w.strong_count() > 0);
        all.push(Arc::downgrade(&guard));
        guard
    }
    pub(crate) fn set_status(&self, s: ModStatus) {
        let failed_reason = match &s {
            ModStatus::Stopped | ModStatus::Unloaded => {
                self.set_ending(funga_stroma_core::ActorEnding::Stopped("stopped".into()));
                None
            }
            ModStatus::Reclaimed => {
                self.set_ending(funga_stroma_core::ActorEnding::Reclaimed);
                None
            }
            ModStatus::Failed(why) => {
                if !self.ever_ready.load(Ordering::SeqCst) {
                    self.set_ending(funga_stroma_core::ActorEnding::NeverStarted(why.clone()));
                } else {
                    self.set_ending(funga_stroma_core::ActorEnding::Crashed(why.clone()));
                }
                Some(why.clone())
            }
            ModStatus::Running => {
                self.ever_ready.store(true, Ordering::SeqCst);
                *self.ending.lock() = None;
                None
            }
            _ => None,
        };
        // Whether it has an instance, or will not have one unless somebody starts it: stopped, or reclaimed and told to stay so.
        let settled = match &s {
            ModStatus::Running | ModStatus::Failed(_) | ModStatus::Stopped | ModStatus::Unloaded => true,
            ModStatus::Reclaimed => self.restart.lock().reclaim == ReclaimRestart::StayStopped,
            _ => false,
        };
        let starts = matches!(
            s,
            ModStatus::Loading | ModStatus::Starting | ModStatus::Restarting | ModStatus::WaitingForPermission(_)
        );
        *self.status.lock() = s;
        if starts {
            self.sys.module_is_between(self.id);
        }
        if let Some(ref why) = failed_reason {
            self.fail_exports_and_drain(why);
        }
        if settled {
            let kept = std::mem::take(&mut *self.kept_mounters.lock());
            drop(kept);
            let exports = self.exports.lock().clone();
            self.sys.module_is_settled(self.id, &exports);
        }
        self.status_notify.notify();
    }
    pub(crate) fn control(&self, c: Control) {
        self.controls.lock().push_back(c);
        self.dirty.mark(CONTROL);
    }
    /// Enqueue a control and arm `preempt` atomically under `self.controls.lock()` before marking
    /// `CONTROL` dirty or calling `interrupt_now()`. Guarantees both:
    /// 1. An immediately interrupted worker never sees `controls.is_empty()` (no false crash).
    /// 2. A worker that pops this control cannot be hit by a late `preempt = true` store while
    ///    running the replacement instance's `stroma_init`.
    pub(crate) fn control_now(&self, c: Control) {
        {
            let mut q = self.controls.lock();
            q.push_back(c);
            self.ctl.preempt.store(true, Ordering::SeqCst);
            self.ctl.resume();
        }
        self.dirty.mark(CONTROL);
        self.interrupt_now();
    }
    pub(crate) fn pop_control(&self) -> Option<Control> {
        let mut q = self.controls.lock();
        let c = q.pop_front();
        if q.is_empty() {
            if !self.ctl.stop.load(Ordering::SeqCst) {
                self.ctl.preempt.store(false, Ordering::SeqCst);
            }
        } else {
            self.dirty.mark(CONTROL);
        }
        c
    }
    pub(crate) fn clear_preempt_if_idle(&self) {
        let q = self.controls.lock();
        if q.is_empty() && !self.ctl.stop.load(Ordering::SeqCst) {
            self.ctl.preempt.store(false, Ordering::SeqCst);
        } else if !q.is_empty() {
            self.dirty.mark(CONTROL);
        }
    }
}

/// Which clock measured a duration reported in [`UnloadReport`] or [`SwapReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClockKind {
    /// Real monotonic / host wall clock (real OS runtime or browser `performance.now()`).
    #[default]
    Wall,
    /// Deterministic stepped virtual clock (`funga_stroma::Runtime::stepped`).
    Virtual,
}

pub(crate) fn rt_clock_kind(rt: &funga_stroma_core::Rt) -> ClockKind {
    if rt.is_virtual_clock() {
        ClockKind::Virtual
    } else {
        ClockKind::Wall
    }
}

pub(crate) struct SwapPayload {
    pub(crate) factory: Arc<dyn GuestFactory>,
    pub(crate) decl: Box<ModuleDecl>,
    pub(crate) imports: Vec<String>,
    pub(crate) uses_plain_clock: bool,
    pub(crate) wasm_sha256: String,
    pub(crate) wasm_bytes_for_inst: Arc<[u8]>,
}

pub(crate) enum Control {
    Swap(SwapPayload, Arc<dyn Fn(Result<Duration, String>) + Send + Sync>),
    Restart(String),
    RestartAfterDirectKill(String),
    Reclaim,
}

#[derive(Debug, Clone, Default)]
pub struct UnloadReport {
    pub took: Duration,
    /// Which clock measured `took` (`ClockKind::Virtual` on stepped runtimes, `ClockKind::Wall` on real/browser runtimes).
    pub clock: ClockKind,
    pub slots_left: Vec<String>,
    pub actors_left: usize,
}

/// Compile time and clock kind passed to `funga_stroma_host::engine::swap_with_factory_async`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SwapCompile {
    pub duration: Duration,
    pub clock: ClockKind,
}

impl SwapCompile {
    pub const fn wall(duration: Duration) -> Self {
        Self {
            duration,
            clock: ClockKind::Wall,
        }
    }
    pub const fn virtual_clock(duration: Duration) -> Self {
        Self {
            duration,
            clock: ClockKind::Virtual,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SwapReport {
    pub compile: Duration,
    /// Which clock measured `compile` (`ClockKind::Wall` for real Cranelift / browser compilation).
    pub compile_clock: ClockKind,
    pub gap: Duration,
    /// Which clock measured `gap` (`ClockKind::Virtual` on stepped runtimes, `ClockKind::Wall` on real/browser runtimes).
    pub gap_clock: ClockKind,
}

// Loading
#[derive(Clone)]
pub struct LoadOpts {
    pub restart: ModRestart,
    pub missing: funga_stroma_core::func::MissingDep,
    pub name: Option<String>,
    pub strict: Option<bool>,
    pub soft: Option<u64>,
    /// Load-time import bindings (`(requested_kind, target_kind)`), applied at load only.
    pub bindings: Vec<(String, String)>,
    /// Enable deterministic `.strec` `Entry`/`Outbox` recording from the initial `Init` entry.
    pub record: bool,
    /// Permit `OP_RAW_PROBE = 38` host probes (default `false`; tests opt in via [`LoadOpts::with_raw_probe`]).
    pub allow_raw_probe: bool,
    /// Per-module host resource and CPU/rate limits.
    pub caps: ModuleCaps,
    /// Optional per-module [`LogBudget`] overriding the runtime-global default.
    pub log_budget: Option<LogBudget>,
}
impl Default for LoadOpts {
    fn default() -> Self {
        LoadOpts {
            restart: ModRestart::default(),
            missing: funga_stroma_core::func::MissingDep::Wait,
            name: None,
            strict: None,
            soft: None,
            bindings: Vec::new(),
            record: false,
            allow_raw_probe: false,
            caps: ModuleCaps::default(),
            log_budget: None,
        }
    }
}
impl LoadOpts {
    /// Strict sandbox preset for untrusted modules: `memory_strict = true`, `16 MiB` soft cap,
    /// `allow_raw_probe = false`, `restart.max = 0`, `restart_on_limit = false`,
    /// [`ModuleCaps::untrusted`], and default per-module [`LogBudget`].
    pub fn untrusted(name: impl Into<String>) -> Self {
        Self {
            restart: ModRestart {
                max: 0,
                restart_on_limit: false,
                ..Default::default()
            },
            missing: funga_stroma_core::func::MissingDep::Wait,
            name: Some(name.into()),
            strict: Some(true),
            soft: Some(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT),
            bindings: Vec::new(),
            record: false,
            allow_raw_probe: false,
            caps: ModuleCaps::untrusted(),
            log_budget: Some(LogBudget::default()),
        }
    }

    /// Permit `OP_RAW_PROBE = 38` (for tests only; never untrusted code).
    pub fn with_raw_probe(mut self) -> Self {
        self.allow_raw_probe = true;
        self
    }

    /// Override per-module host resource & CPU/rate caps.
    pub fn with_caps(mut self, caps: ModuleCaps) -> Self {
        self.caps = caps;
        self
    }

    /// Override this module's [`LogBudget`] independently of the runtime-global budget.
    pub fn with_log_budget(mut self, budget: LogBudget) -> Self {
        self.log_budget = Some(budget);
        self
    }

    /// Bind a declared import `requested_kind` to `target_kind` at load.
    ///
    /// Validated against shape and `64`-bit wire fingerprint before instantiation; the consumer
    /// module is never told of the rebinding, and both ends are published on `core/BindingFacts@1`.
    pub fn bind_import(mut self, requested_kind: impl Into<String>, target_kind: impl Into<String>) -> Self {
        self.bindings.push((requested_kind.into(), target_kind.into()));
        self
    }

    /// Enable deterministic `.strec` boundary recording on this module from initial `Init`.
    pub fn with_recording(mut self) -> Self {
        self.record = true;
        self
    }
}

pub(crate) mod sealed {
    use super::ModShared;
    pub trait Sealed {
        fn mod_shared(&self) -> &ModShared;
    }
}

/// Sealed module handle accepted by [`Host`] lifecycle & diagnostic methods without exposing
/// `ModShared` from opaque custom-engine handles ([`EngineMod`]).
pub trait ModHandle: sealed::Sealed {}

impl sealed::Sealed for ModShared {
    fn mod_shared(&self) -> &ModShared {
        self
    }
}
impl ModHandle for ModShared {}

impl sealed::Sealed for Arc<ModShared> {
    fn mod_shared(&self) -> &ModShared {
        self
    }
}
impl ModHandle for Arc<ModShared> {}

/// Opaque handle to a module loaded through the sealed custom-engine surface
/// (`funga_stroma_host::engine::load_with_factory`).
///
/// Never exposes `Arc<ModShared>`, `System`, or mutable host fields — provides only read-only
/// diagnostics and passes directly into [`Host`] management operations and
/// `funga_stroma_host::engine::swap_with_factory_async`.
#[cfg(feature = "custom-engine")]
#[derive(Clone)]
pub struct EngineMod {
    pub(crate) m: Arc<ModShared>,
}

#[cfg(feature = "custom-engine")]
impl sealed::Sealed for EngineMod {
    fn mod_shared(&self) -> &ModShared {
        &self.m
    }
}

#[cfg(feature = "custom-engine")]
impl ModHandle for EngineMod {}

#[cfg(feature = "custom-engine")]
impl EngineMod {
    pub fn id(&self) -> u32 {
        self.m.id()
    }
    pub fn name(&self) -> &str {
        self.m.name()
    }
    pub fn status(&self) -> ModStatus {
        self.m.status()
    }
    pub fn ending(&self) -> Option<funga_stroma_core::ActorEnding> {
        self.m.ending()
    }
    pub fn decl(&self) -> ModuleDecl {
        self.m.decl()
    }
    pub fn decl_diffs(&self) -> Vec<DeclDiff> {
        self.m.decl_diffs()
    }
    pub fn account(&self) -> AccountSnapshot {
        self.m.account()
    }
    pub fn health(&self) -> ModHealthSnapshot {
        self.m.health()
    }
    pub fn facts(&self) -> ModuleFacts {
        self.m.facts()
    }
    pub fn was_restarted(&self) -> bool {
        self.m.was_restarted()
    }
    pub fn boundary(&self) -> BoundarySnapshot {
        self.m.boundary()
    }
    pub fn instance_gen(&self) -> u64 {
        self.m.instance_gen()
    }
    pub fn engine_name(&self) -> &'static str {
        self.m.engine_name()
    }
    pub fn is_paused(&self) -> bool {
        self.m.is_paused()
    }
    pub fn throttle_pct(&self) -> u32 {
        self.m.throttle_pct()
    }
    pub fn last_swap_ns(&self) -> u64 {
        self.m.last_swap_ns()
    }
    pub fn instantiated_memory_max_pages(&self) -> Option<u64> {
        self.m.instantiated_memory_max_pages()
    }
}

/// Engine-neutral module host handle (private fields; does not implement `RuntimeHostAccess`,
/// so holding `Host` / `ModuleLoaderFace` does not yield `System` or `Rt`).
#[derive(Clone)]
pub struct Host {
    pub(crate) sys: System,
    pub(crate) grants: Arc<Grants>,
    pub(crate) budget: Arc<Budget>,
    pub(crate) broker: Arc<Broker>,
    pub(crate) registry: Arc<ModRegistry>,
    pub(crate) log_drops: Arc<LogDropLedger>,
}

impl Host {
    /// Read-only access to the host's permission grant & policy manager (`Grants` has zero public
    /// mutable fields; policy and grants change only through its named operations).
    pub fn grants(&self) -> &Grants {
        &self.grants
    }

    /// Read-only access to the host memory budget (`Budget` has zero public mutable fields).
    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    /// Read-only access to the loaded-module registry.
    pub fn registry(&self) -> &ModRegistry {
        &self.registry
    }

    /// Configure the per-module logging budget (lines and bytes per period).
    pub fn set_log_budget(&self, budget: LogBudget) {
        self.log_drops.set_budget(budget);
    }

    /// Return the currently configured per-module logging budget.
    pub fn log_budget(&self) -> LogBudget {
        self.log_drops.budget()
    }

    /// Read-only diagnostics helper: `(label, status)` for all live slots in this runtime.
    pub fn all_slot_labels(&self) -> Vec<(String, String)> {
        self.sys.all_slot_labels()
    }

    /// Read-only diagnostics helper: labels of all live slots currently owned by module `m`.
    pub fn slots_of_module(&self, m: &impl ModHandle) -> Vec<String> {
        self.sys.slots_of_module(m.mod_shared().id)
    }

    /// Read-only diagnostics helper: number of live host slot handles held by module `m`.
    pub fn live_handle_count(&self, m: &impl ModHandle) -> usize {
        m.mod_shared().health.live_handles.load(Ordering::Relaxed)
    }

    /// Pause execution of module `m` (named management operation).
    pub fn pause(&self, m: &impl ModHandle) {
        let ms = m.mod_shared();
        ms.ctl.pause.store(true, Ordering::SeqCst);
        ms.health.paused_now.store(true, Ordering::SeqCst);
        ms.interrupt_now();
    }

    /// Resume a paused module `m` (named management operation).
    pub fn resume(&self, m: &impl ModHandle) {
        let ms = m.mod_shared();
        ms.health.paused_now.store(false, Ordering::SeqCst);
        ms.ctl.resume();
    }

    /// Set CPU throttle percentage (`0..=95`) for module `m` (named management operation).
    pub fn set_throttle_pct(&self, m: &impl ModHandle, pct: u32) {
        m.mod_shared().ctl.throttle_pct.store(pct.min(95), Ordering::Relaxed);
    }

    /// Update the missing-dependency policy for module `m`.
    pub fn set_missing_dep(&self, m: &impl ModHandle, mode: funga_stroma_core::func::MissingDep) {
        *m.mod_shared().missing.lock() = mode;
    }

    /// Update the crash-restart policy for module `m`.
    pub fn set_restart_policy(&self, m: &impl ModHandle, pol: ModRestart) {
        *m.mod_shared().restart.lock() = pol;
    }

    /// Toggle whether `modthread` fast handoff is disabled for module `m`.
    pub fn set_no_handoff(&self, m: &impl ModHandle, no_handoff: bool) {
        m.mod_shared().ctl.no_handoff.store(no_handoff, Ordering::Relaxed);
    }

    /// Read-only health snapshot for module `m`.
    pub fn health(&self, m: &impl ModHandle) -> ModHealthSnapshot {
        m.mod_shared().health()
    }

    /// True while module `m`'s driver currently holds its live guest instance checked out.
    pub fn instance_held(&self, m: &impl ModHandle) -> bool {
        m.mod_shared().instance_held()
    }

    /// True when module `m` is `Running`, its guest instance is checked in, its dirty queue is
    /// empty, and its driver loop is parked waiting for new work.
    pub fn is_idle(&self, m: &impl ModHandle) -> bool {
        m.mod_shared().is_idle()
    }

    /// Read-only memory account snapshot for module `m`.
    pub fn account(&self, m: &impl ModHandle) -> AccountSnapshot {
        m.mod_shared().account()
    }

    /// Read-only full facts snapshot for module `m` including guest/host/total memory in use.
    pub fn module_facts(&self, m: &impl ModHandle) -> ModuleFacts {
        m.mod_shared().facts()
    }

    /// Read-only facts snapshots for every currently loaded module on this host.
    pub fn all_module_facts(&self) -> Vec<ModuleFacts> {
        self.registry.all().into_iter().map(|m| m.facts()).collect()
    }

    /// Snapshot of all active `LoadOpts::bind_import` loader bindings across loaded modules
    /// (published on `core/BindingFacts@1`).
    pub fn binding_facts(&self) -> funga_stroma::facts::BindingFactsState {
        let all_mods = self.registry.all();
        let mut items = Vec::new();
        for m in &all_mods {
            for (req_kind, (target_kind, shape, fp)) in &m.import_bindings {
                let target_owner = self
                    .sys
                    .lookup(target_kind, &[])
                    .filter(|c| !c.is_gone() && !c.placeholder.load(Ordering::SeqCst))
                    .and_then(|c| match c.module() {
                        Some(id) => self.registry.get(id).map(|om| om.name.clone()),
                        None => Some("native".to_string()),
                    })
                    .or_else(|| {
                        all_mods
                            .iter()
                            .find(|om| {
                                om.id != m.id && om.decl.read().exports().iter().any(|e| e.export() == target_kind)
                            })
                            .map(|om| om.name.clone())
                    });
                items.push(funga_stroma::facts::BindingFactEntry {
                    importer_module: m.name.clone(),
                    declared_kind: req_kind.clone(),
                    declared_key_hex: String::new(),
                    direction: "*".to_string(),
                    target_kind: target_kind.clone(),
                    target_key_hex: String::new(),
                    target_owner_module: target_owner,
                    shape: shape.clone(),
                    fingerprint: *fp,
                });
            }
        }
        items.sort_by(|a, b| (&a.importer_module, &a.declared_kind).cmp(&(&b.importer_module, &b.declared_kind)));
        funga_stroma::facts::BindingFactsState { bindings: items }
    }

    /// Start (or reset) deterministic `.strec` `Entry`/`Outbox` recording on `m`.
    pub fn start_recording(&self, m: &impl ModHandle) {
        let ms = m.mod_shared();
        let sha_str = ms.wasm_sha256.read().clone();
        let raw = unhex(&sha_str);
        let digest = if let Some(src) = raw.get(..32) {
            let mut out = [0u8; 32];
            out.copy_from_slice(src);
            out
        } else {
            let inst_bytes = ms.wasm_bytes_for_inst.read().clone();
            decl::sha256_bytes(&inst_bytes)
        };
        *ms.recording.lock() = Some(funga_stroma::v2_wire::ModuleRecording::from_sha256(digest));
    }

    /// Stop deterministic `.strec` recording on `m` and return the captured [`funga_stroma::v2_wire::ModuleRecording`].
    pub fn stop_recording(&self, m: &impl ModHandle) -> Option<funga_stroma::v2_wire::ModuleRecording> {
        m.mod_shared().recording.lock().take()
    }

    /// Alias of [`Host::stop_recording`].
    pub fn take_recording(&self, m: &impl ModHandle) -> Option<funga_stroma::v2_wire::ModuleRecording> {
        self.stop_recording(m)
    }

    #[doc(hidden)]
    pub fn __set_inject_apply_alloc_for_test(on: bool) {
        crate::guest::__set_inject_apply_alloc_for_test(on);
    }
}

pub fn resolve_export_key(spec_key: &str, mod_name: &str) -> Vec<u8> {
    if spec_key == "$name" {
        <String as funga_stroma_core::Key>::encode_key(&mod_name.to_string())
    } else if spec_key.is_empty() {
        Vec::new()
    } else {
        unhex(spec_key)
    }
}

pub fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2)
        .filter_map(|i| s.get(2 * i..2 * i + 2).and_then(|sub| u8::from_str_radix(sub, 16).ok()))
        .collect()
}

/// Check whether a provider plugin is currently live for `kind` (zero-backdoor check via the
/// public slot registry: any `funga_stroma::Plugin` serving `kind` satisfies this check).
pub(crate) fn has_live_provider(sys: &System, kind: &str) -> bool {
    let Some(c) = sys.lookup(kind, &[]) else {
        return false;
    };
    if c.is_gone() {
        return false;
    }
    c.producer
        .lock()
        .is_some_and(|aid| sys.actors.lock().get(&aid).is_some_and(|a| !a.done.is_set()))
}

/// Maps known host or WASI import names to the core service provider kind they require.
///
/// Modules on this interface have no WebAssembly imports; this mapping is used by
/// declaration-versus-import checks when an import list is supplied directly:
/// - `stroma.call_timeout` maps to `None` (request deadlines need no clock grant).
/// - `stroma.log` and `wasi_snapshot_preview1.fd_write` map to `None` (logging is governed by
///   per-module `LogBudget`, not a permission grant).
pub fn required_provider_for_import(imp: &str) -> Option<&'static str> {
    match imp {
        "stroma.random_bytes" | "wasi_snapshot_preview1.random_get" => Some("core/RandomBytes@1"),
        "stroma.now"
        | "stroma.try_now"
        | "stroma.wall_now"
        | "stroma.try_wall_now"
        | "stroma.sleep"
        | "stroma.sleep_periodic"
        | "stroma.named_timer_arm"
        | "wasi_snapshot_preview1.clock_time_get" => Some("core/Now@1"),
        _ => None,
    }
}

/// Kind prefixes reserved to native runtime plugins: never exportable by WASM modules.
pub const RESERVED_NATIVE_PREFIXES: &[&str] = &["core", "store", "sys"];

/// Shared protocol/native prefixes that no WASM module may claim as its own module name
/// (exporting kinds under these prefixes always requires an explicit host grant, never self-naming).
pub const RESERVED_SHARED_PREFIXES: &[&str] = &["ui", "net"];

/// Native UI plugin kinds reserved to native plugins (never exportable by WASM modules).
pub const RESERVED_NATIVE_UI_KINDS: &[&str] = &["ui/RawInput@1", "ui/WindowInfo@1", "ui/HostControl@1"];

/// Validate an authoritative module name (`LoadOpts.name` or header suggestion):
/// - non-empty ASCII slug (`[A-Za-z0-9][A-Za-z0-9_-]*`, rejecting `""`, `*`, `/`, `$`, whitespace)
/// - cannot match any reserved native (`core`, `store`, `sys`) or shared (`ui`, `net`) prefix
pub fn validate_module_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("invalid module name: module name must not be empty".into());
    }
    let bytes = name.as_bytes();
    if bytes.first().is_none_or(|b| !b.is_ascii_alphanumeric())
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
    {
        return Err(format!(
            "invalid module name `{name}`: must start with an ASCII letter/digit and contain only ASCII letters, digits, `-`, or `_`"
        ));
    }
    if RESERVED_NATIVE_PREFIXES.contains(&name) || RESERVED_SHARED_PREFIXES.contains(&name) {
        return Err(format!(
            "module name `{name}` is reserved for native/shared protocol prefixes and cannot be assigned to a WASM module"
        ));
    }
    Ok(())
}

/// Kind-name ownership rule:
/// - Every exported kind must use `<prefix>/<Name>` format.
/// - Reserved native plugin prefixes (`core/`, `store/`, `sys/`) and native UI kinds
///   (`ui/RawInput@1`, `ui/WindowInfo@1`, `ui/HostControl@1`) are never exportable by a WASM module.
/// - Shared prefixes (`ui/`, `net/`) always require an explicit host grant (`Dir::Publish`/`Serve`/`Emit`).
/// - A WASM module may export freely under its own `<module_name>/...` prefix.
/// - Offering any other prefix is refused unless explicitly granted by the host.
pub fn check_export_kind_allowed(grants: &Grants, module: &str, kind: &str, shape: &str) -> Result<(), Refusal> {
    let export_dir = match shape {
        "state" => Dir::Publish,
        "event" => Dir::Emit,
        _ => Dir::Serve,
    };
    let Some((prefix, _rest)) = kind.split_once('/') else {
        return Err(Refusal::new(
            kind,
            export_dir.name(),
            RefusalReason::NotOwner,
            format!("kind `{kind}` must use `<module>/<Name>@<version>` format matching module `{module}`"),
        ));
    };
    if RESERVED_NATIVE_PREFIXES.contains(&prefix) || RESERVED_NATIVE_UI_KINDS.contains(&kind) {
        return Err(Refusal::new(
            kind,
            export_dir.name(),
            RefusalReason::NotOwner,
            format!(
                "kind prefix `{prefix}/` is reserved to native plugins and cannot be exported by WASM module `{module}`"
            ),
        ));
    }
    if !RESERVED_SHARED_PREFIXES.contains(&prefix) && prefix == module {
        return Ok(());
    }
    if grants.is_granted(module, kind, export_dir) {
        return Ok(());
    }
    Err(Refusal::new(
        kind,
        export_dir.name(),
        RefusalReason::NotOwner,
        format!(
            "module `{module}` may only export kinds under `{module}/...` (cannot export `{kind}` without an explicit `{}` grant)",
            export_dir.name()
        ),
    ))
}

fn is_core_provider_kind(kind: &str) -> bool {
    kind.starts_with("core/")
}

struct HostPermHook {
    rt: funga_stroma_core::Rt,
    grants: Arc<Grants>,
    registry: Weak<ModRegistry>,
}

impl funga_stroma_core::system::SystemPermCheck for HostPermHook {
    fn check(&self, module: &str, kind: &str, key_bytes: &[u8], dir: &str) -> Result<(), Refusal> {
        let Some(d) = Dir::parse(dir) else {
            return Err(Refusal::new(
                kind,
                dir,
                RefusalReason::NoGrant,
                "unknown permission direction",
            ));
        };
        let now_ns = self.rt.now().0;
        let res = if d == Dir::Service {
            self.grants.allowed_ns(module, kind, d, now_ns)
        } else {
            self.grants.allowed_key_ns(module, kind, key_bytes, d, now_ns)
        };
        if let Err(ref r) = res
            && let Some(reg) = self.registry.upgrade()
            && let Some(m) = reg.by_name(module)
        {
            m.record_perm_refusal(r);
        }
        res
    }

    fn check_family_any(&self, module: &str, kind: &str, dir: &str) -> Result<(), Refusal> {
        let Some(d) = Dir::parse(dir) else {
            return Err(Refusal::new(
                kind,
                dir,
                RefusalReason::NoGrant,
                "unknown permission direction",
            ));
        };
        let now_ns = self.rt.now().0;
        let res = if self.grants.is_granted(module, kind, d) {
            self.grants.allowed_ns(module, kind, d, now_ns)
        } else {
            self.grants.check_any_key_grant(module, kind, &[d])
        };
        if let Err(ref r) = res
            && let Some(reg) = self.registry.upgrade()
            && let Some(m) = reg.by_name(module)
        {
            m.record_perm_refusal(r);
        }
        res
    }

    fn has_grant(&self, module: &str, kind: &str, key_bytes: &[u8], dir: &str) -> bool {
        let Some(d) = Dir::parse(dir) else {
            return false;
        };
        if d == Dir::Service {
            self.grants.is_granted(module, kind, d)
        } else {
            self.grants.is_granted_key(module, kind, key_bytes, d)
        }
    }

    fn has_family_grant(&self, module: &str, kind: &str, dir: &str) -> bool {
        let Some(d) = Dir::parse(dir) else {
            return false;
        };
        self.grants.has_any_key_grant(module, kind, d)
    }

    fn has_any_grant_for_kind(&self, module: &str, kind: &str, dir: &str) -> bool {
        let Some(d) = Dir::parse(dir) else {
            return false;
        };
        if d == Dir::Service {
            self.grants.is_granted(module, kind, d)
        } else {
            self.grants.has_any_key_grant(module, kind, d)
        }
    }

    fn on_module_unloaded(&self, module: &str) {
        self.grants.purge_module_instance(module);
    }

    fn on_module_load_failed(&self, module: &str) {
        self.grants.reset_module_rate_counts(module);
    }

    fn notify(&self) -> Arc<Notify> {
        self.grants.notify.clone()
    }
}

impl Host {
    pub fn new(sys: System, budget: i64) -> Host {
        crate::opt::apply_process();
        let grants = Grants::new(Arc::new(crate::perm::DefaultPolicy {
            safe_services: vec!["core/Now@1".into(), "core/RandomBytes@1".into()],
        }));
        let registry = ModRegistry::new_with_totals(sys.account_totals.clone());
        let sys_key = sys.sys_key();
        let log_drops = log_ledger_for_sys(sys_key);
        sys.set_perm_hook(Arc::new(HostPermHook {
            rt: sys.rt.clone(),
            grants: grants.clone(),
            registry: Arc::downgrade(&registry),
        }));
        Host {
            sys,
            grants,
            budget: Budget::new(budget),
            broker: Broker::new(),
            registry,
            log_drops,
        }
    }

    /// Return a module's current lifecycle status.
    pub fn status(&self, m: &impl ModHandle) -> ModStatus {
        m.mod_shared().status()
    }

    /// Return a module's termination outcome (`Stopped`, `Crashed`, `Reclaimed`, `NeverStarted`).
    pub fn ending(&self, m: &impl ModHandle) -> Option<funga_stroma_core::ActorEnding> {
        m.mod_shared().ending()
    }

    /// Return any structured declared-vs-actual mismatches found after `stroma_init`.
    pub fn decl_diffs(&self, m: &impl ModHandle) -> Vec<DeclDiff> {
        m.mod_shared().decl_diffs()
    }

    /// Return the internal diagnostic crash trace for `m`, if any (never exposed in
    /// cross-module `CallError::Crashed`).
    pub fn crash_trace(&self, m: &impl ModHandle) -> Option<String> {
        m.mod_shared().health.last_crash_trace.lock().clone()
    }

    /// Control whether this host honours `export_open` declarations.
    pub fn set_honour_open(&self, honour: bool) {
        self.grants.set_honour_open(honour);
    }

    /// Refuse to honour `export_open` declarations on this host.
    pub fn refuse_open_exports(&self) {
        self.grants.refuse_open_exports();
    }

    /// Whether this host currently honours `export_open` declarations.
    pub fn honour_open(&self) -> bool {
        self.grants.honour_open()
    }

    /// Receiver decode failures recorded on live slots of `kind`.
    pub fn slot_decode_failures(&self, kind: &str) -> u64 {
        self.sys.slot_decode_failures(kind)
    }

    /// Return a [`crate::proxy::ConnCounterSnapshot`] for an unattached proxy [`crate::proxy::Conn`].
    pub fn unattached_conn_counter_snapshot(&self) -> crate::proxy::ConnCounterSnapshot {
        crate::proxy::Conn::unattached_counter_snapshot(self.sys.clone())
    }

    /// Number of uncommitted-timer-wait errors on this runtime (`funga_stroma::sleep` or `funga_stroma::sleep_periodic`).
    pub fn uncommitted_timer_wait_errors(&self) -> u64 {
        self.sys.uncommitted_timer_wait_errors()
    }

    /// Alias of [`Host::uncommitted_timer_wait_errors`].
    pub fn uncommitted_periodic_wait_errors(&self) -> u64 {
        self.sys.uncommitted_periodic_wait_errors()
    }

    /// Number of staged one-way sends that failed at commit time (e.g. target gone mid-handler).
    pub fn commit_send_failures(&self) -> u64 {
        self.sys.commit_send_failures()
    }

    /// Current active suspensions while holding staged effects for module `m`.
    pub fn module_staged_suspensions(&self, m: &impl ModHandle) -> u64 {
        m.mod_shared().health.staged_suspensions.load(Ordering::Relaxed)
    }

    /// Peak suspensions while holding staged effects observed for module `m`.
    pub fn module_max_staged_suspensions(&self, m: &impl ModHandle) -> u64 {
        m.mod_shared().health.max_staged_suspensions.load(Ordering::Relaxed)
    }

    pub(crate) fn prepare_decl(
        &self,
        name_hint: &str,
        mut d: ModuleDecl,
        opts: LoadOpts,
    ) -> Result<Arc<ModShared>, String> {
        let name = opts.name.clone().unwrap_or_else(|| {
            if d.module().is_empty() {
                name_hint.to_string()
            } else {
                d.module().to_string()
            }
        });
        // Validate module name (non-empty ASCII slug, never a reserved native/shared prefix).
        validate_module_name(&name)?;
        // Resolve `$module/` against the loaded name.
        resolve_decl_for_module(&mut d, &name);
        funga_stroma_wire::__apply_load_overrides(&mut d, opts.strict, opts.soft);
        if self.registry.by_name(&name).is_some() {
            return Err(format!("module {name} already loaded"));
        }

        // Validate `opts.bindings` (applied at load only) before mutating host state.
        let mut import_bindings: HashMap<String, (String, String, u64)> = HashMap::new();
        let mut binding_map: HashMap<String, String> = HashMap::new();
        if !opts.bindings.is_empty() {
            let derived = d.derived_needs();
            let all_mods = self.registry.all();
            for (req_raw, target) in &opts.bindings {
                let requested = resolve_kind_for_module(req_raw, &name);
                if import_bindings.contains_key(&requested) {
                    return Err(format!(
                        "bind_import: duplicate binding for requested import `{requested}`"
                    ));
                }
                if d.exports().iter().any(|e| e.export() == requested) {
                    return Err(format!(
                        "bind_import: cannot rebind module `{name}`'s own export `{requested}`"
                    ));
                }
                Grants::validate_grant_target(&name, target)?;
                if requested == *target {
                    return Err(format!(
                        "bind_import: self-binding `{requested}` -> `{target}` is invalid"
                    ));
                }
                if let Some((tp, _)) = target.split_once('/')
                    && !RESERVED_SHARED_PREFIXES.contains(&tp)
                    && tp == name
                {
                    return Err(format!(
                        "bind_import: module `{name}` cannot bind import `{requested}` to its own prefix `{target}`"
                    ));
                }
                let matched_needs: Vec<_> = derived
                    .iter()
                    .filter(|n| n.need() == requested && n.pattern().is_none())
                    .collect();
                let Some(first_need) = matched_needs.first() else {
                    return Err(format!(
                        "bind_import: `{requested}` is not a declared non-pattern import of module `{name}`"
                    ));
                };
                if first_need.dir() == "service" || first_need.shape() == "service" {
                    return Err(format!("bind_import: core service `{requested}` cannot be rebound"));
                }
                let req_shape = first_need.shape().to_string();
                let req_slot_shape = if req_shape == "family" {
                    "state"
                } else {
                    req_shape.as_str()
                };
                let req_fp = matched_needs.iter().map(|n| n.fp_u64()).find(|&f| f != 0).unwrap_or(0);
                if req_fp == 0 {
                    return Err(format!(
                        "ShapeFingerprintMismatch: bind_import `{requested}` requires a non-zero shape fingerprint on the declared need"
                    ));
                }

                // Validate against any live slot or family under `target`:
                if let Some(live_slot) = self.sys.lookup(target, &[])
                    && !live_slot.is_gone()
                    && live_slot.shape != req_slot_shape
                {
                    return Err(format!(
                        "ShapeFingerprintMismatch: bind_import `{requested}` (shape `{req_shape}`) cannot bind to `{target}` (live shape `{}`)",
                        live_slot.shape
                    ));
                }
                self.sys
                    .check_kind_shape_fp(target, &[], req_fp)
                    .map_err(|e| format!("ShapeFingerprintMismatch: {e}"))?;
                if req_shape == "family" {
                    self.sys
                        .check_kind_shape_fp(target, &[0xFD], req_fp)
                        .map_err(|e| format!("ShapeFingerprintMismatch: {e}"))?;
                }
                // Also validate against any already-loaded module's declared export of `target`:
                for om in &all_mods {
                    for exp in om.decl.read().exports() {
                        if exp.export() == target {
                            let exp_is_fam = exp.table() || exp.key() == "*";
                            if req_shape == "family" && !exp_is_fam {
                                return Err(format!(
                                    "ShapeFingerprintMismatch: bind_import `{requested}` expects a family export, but `{target}` on `{}` is a singleton `{}`",
                                    om.name,
                                    exp.shape()
                                ));
                            }
                            if exp.shape() != req_slot_shape {
                                return Err(format!(
                                    "ShapeFingerprintMismatch: bind_import `{requested}` expects shape `{req_slot_shape}`, but `{target}` on `{}` has shape `{}`",
                                    om.name,
                                    exp.shape()
                                ));
                            }
                            let exp_fp = exp.fp_u64();
                            if exp_fp == 0 {
                                return Err(format!(
                                    "ShapeFingerprintMismatch: bind_import `{requested}` -> `{target}` requires a non-zero shape fingerprint on `{}`'s declared export",
                                    om.name
                                ));
                            }
                            if req_fp != exp_fp {
                                return Err(format!(
                                    "ShapeFingerprintMismatch: bind_import `{requested}` (fp 0x{req_fp:016x}) does not match `{target}` on `{}` (fp 0x{exp_fp:016x})",
                                    om.name
                                ));
                            }
                        }
                    }
                }

                binding_map.insert(requested.clone(), target.clone());
                import_bindings.insert(requested, (target.clone(), req_shape, req_fp));
            }
        }

        // Start every freshly loaded instance with zero leftover rate-limit counts while
        // preserving pre-load grants installed for `name` before `load` (grants end at `unload`).
        self.grants.reset_module_rate_counts(&name);
        // Register declared rate ceilings (including rebound targets) and refuse any pre-load grant that loosens them.
        self.grants
            .register_and_verify_ceilings_with_bindings(&name, &d, &binding_map)?;
        let id = self.registry.next_id();
        let scope = self.sys.new_module_scope(self.sys.root, &name, id);
        let initial_recording = if opts.record {
            Some(funga_stroma::v2_wire::ModuleRecording::from_sha256([0u8; 32]))
        } else {
            None
        };
        let m = Arc::new(ModShared {
            id,
            name: name.clone(),
            name_arc: Arc::from(name.as_str()),
            sys: self.sys.clone(),
            account: Account::new_with_totals(id, &name, self.sys.account_totals.clone()),
            grants: self.grants.clone(),
            budget: self.budget.clone(),
            broker: self.broker.clone(),
            registry: self.registry.clone(),
            log_drops: self.log_drops.clone(),
            log_budget_override: opts.log_budget,
            log_window: Mutex::new(ModLogWindow::default()),
            mounters: Default::default(),
            kept_mounters: Default::default(),
            exports_undecided: AtomicBool::new(false),
            #[cfg(not(target_arch = "wasm32"))]
            fuel_window: Mutex::new(ModFuelWindow::default()),
            allow_raw_probe: opts.allow_raw_probe,
            caps: opts.caps,
            decl: RwLock::new(d.clone()),
            strict_override: opts.strict,
            soft_override: opts.soft,
            inst_mem_max_pages: Mutex::new(None),
            wasm_sha256: RwLock::new(String::new()),
            wasm_bytes_for_inst: RwLock::new(Arc::from(&[][..])),
            import_bindings,
            uses_plain_clock: AtomicBool::new(false),
            recording: Mutex::new(initial_recording),
            host_named_timers: Mutex::new(HashMap::new()),
            fired_named_timer_keys: Mutex::new(VecDeque::new()),
            host_named_timer_gen: AtomicU64::new(0),
            scope,
            ctl: Ctl::default(),
            health: ModHealth::default(),
            dirty: Arc::new(DirtyQ::default()),
            status: Mutex::new(ModStatus::Loading),
            ending: Mutex::new(None),
            ever_ready: AtomicBool::new(false),
            restarted_in_place: AtomicBool::new(false),
            decl_diffs: Mutex::new(Vec::new()),
            status_notify: Notify::new(),
            exports: Mutex::new(vec![]),
            controls: Mutex::new(VecDeque::new()),
            restart: Mutex::new(opts.restart),
            missing: Mutex::new(opts.missing),
            boundary: Arc::new(Boundary::default()),
            engine_name: Mutex::new("?"),
            instance_gen: AtomicU64::new(0),
            last_swap_ns: AtomicU64::new(0),
            live: Mutex::new(LiveInstance::default()),
            live_cv: Condvar::new(),
            live_notify: Notify::new(),
            driver_parked: AtomicBool::new(false),
            interrupt_fn: Mutex::new(None),
            published_charged: Mutex::new(HashMap::new()),
            family_charged: Mutex::new(HashMap::new()),
            slot_charged: Mutex::new(HashMap::new()),
            owned_families: Mutex::new(HashMap::new()),
            #[cfg(not(target_arch = "wasm32"))]
            sched_group: Mutex::new(None),
            #[cfg(not(target_arch = "wasm32"))]
            sched: Mutex::new(None),
        });
        // It has slots before it has an instance.
        m.sys.module_is_between(m.id);
        self.registry.insert(m.clone());
        if let Err(e) = self.create_exports(&m, &d) {
            self.rollback_prepared(&m, &e);
            return Err(e);
        }
        self.sys.module_lifecycle_notify.notify();
        Ok(m)
    }

    /// Roll back a prepared module whose export creation or batch partner failed before launch,
    /// leaving no slots, families, scopes, registry entries, or budget charges.
    pub(crate) fn rollback_prepared(&self, m: &Arc<ModShared>, reason: &str) {
        {
            let mut ex = m.exports.lock();
            for s in ex.drain(..) {
                self.sys.remove_slot(&s, reason);
            }
        }
        self.sys.remove_scope_slots_except(m.scope, &HashSet::new(), reason);
        self.sys.prune_scope_owned_families(m.scope);
        self.sys.module_is_settled(m.id, &[]);
        m.cancel_all_host_named_timers();
        drain_persistent_charges(m);
        // Reset rate-limit counts only and preserve pre-load grants so they survive a failed load
        // and attach to the next successful load.
        self.grants.reset_module_rate_counts(&m.name);
        self.sys.unregister_module_name(m.id);
        self.registry.remove(m.id);
        self.sys.remove_scope(m.scope);
        self.sys.module_lifecycle_notify.notify();
    }

    /// Validate that every declared export (excluding ungranted optional exports) and declared need
    /// in `d` matches the wire-shape fingerprint of any live slot/family in this runtime.
    pub(crate) fn check_decl_shape_fps(&self, m: &ModShared, d: &ModuleDecl) -> Result<(), String> {
        let mod_name = &m.name;
        for e in d.exports() {
            if e.optional() && check_export_kind_allowed(&self.grants, mod_name, e.export(), e.shape()).is_err() {
                continue;
            }
            let fp = e.fp_u64();
            if fp != 0 {
                self.sys.check_kind_shape_fp(e.export(), &[], fp)?;
                if e.table() {
                    self.sys.check_kind_shape_fp(e.export(), &[0xFD], fp)?;
                }
            }
            // Also verify against any loaded consumer that bound an import to `e.export()`.
            // `fp == 0` on a bound target fails closed.
            for other in self.registry.all() {
                if other.id == m.id {
                    continue;
                }
                for (req_k, (tgt_k, _, bound_fp)) in &other.import_bindings {
                    if tgt_k == e.export() && (fp == 0 || *bound_fp == 0 || *bound_fp != fp) {
                        return Err(format!(
                            "ShapeFingerprintMismatch: export `{}` (fp 0x{fp:016x}) conflicts with bound import `{req_k}` on `{}` (fp 0x{bound_fp:016x})",
                            e.export(),
                            other.name
                        ));
                    }
                }
            }
        }
        for n in d.derived_needs() {
            let fp = n.fp_u64();
            if fp != 0 {
                if n.pattern().is_some() {
                    for o in self.registry.all() {
                        let candidate = format!("{}/{}", o.name, n.kind_tail());
                        if n.covers_kind(&candidate) {
                            self.sys.check_kind_shape_fp(&candidate, &[], fp)?;
                            if n.shape() == "family" {
                                self.sys.check_kind_shape_fp(&candidate, &[0xFD], fp)?;
                            }
                        }
                    }
                } else {
                    let eff_need = m.resolve_imported_kind(n.need());
                    self.sys.check_kind_shape_fp(&eff_need, &[], fp)?;
                    if n.shape() == "family" {
                        self.sys.check_kind_shape_fp(&eff_need, &[0xFD], fp)?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn create_exports(&self, m: &Arc<ModShared>, d: &ModuleDecl) -> Result<(), String> {
        // Verify kind shape fingerprints for all declared exports and needs before mutating.
        self.check_decl_shape_fps(m, d)?;
        // Validate kind-name ownership (for static and wildcard exports) and live slot ownership
        // before creating or adopting any slot. Optional exports without a grant are skipped.
        for e in d.exports() {
            if let Err(refusal) = check_export_kind_allowed(&self.grants, &m.name, e.export(), e.shape()) {
                if e.optional() {
                    continue;
                }
                return Err(refusal.to_string());
            }
            if e.key() == "*" {
                continue;
            }
            let key = resolve_export_key(e.key(), &m.name);
            if let Some(c) = self.sys.lookup(e.export(), &key) {
                match c.module() {
                    Some(other)
                        if other != m.id
                            && self.registry.get(other).is_some()
                            && !c.placeholder.load(Ordering::SeqCst) =>
                    {
                        return Err(format!("{} is already exported by module {other}", e.export()));
                    }
                    None if !c.placeholder.load(Ordering::SeqCst) => {
                        return Err(format!(
                            "{} is owned by a live native service and cannot be adopted by module `{}`",
                            e.export(),
                            m.name
                        ));
                    }
                    _ => {}
                }
            }
        }
        let mut ex = m.exports.lock();
        for e in d.exports() {
            if e.optional() && check_export_kind_allowed(&self.grants, &m.name, e.export(), e.shape()).is_err() {
                continue;
            }
            let fp = e.fp_u64();
            if e.key() == "*" {
                if fp != 0 {
                    self.sys.check_kind_shape_fp(e.export(), &[], fp)?;
                }
                continue; // wildcard keyed-family exports created on demand via imp_slot & tracked in m.exports
            }
            let key = resolve_export_key(e.key(), &m.name);
            let (c, created) = self
                .sys
                .dyn_slot_ns_fp(
                    e.export(),
                    &[],
                    e.shape(),
                    &key,
                    fp,
                    m.scope,
                    Visibility::Exported,
                    e.table(),
                    false,
                )
                .map_err(|x| format!("export {}: {x}", e.export()))?;
            if !created {
                match c.module() {
                    Some(other) if other == m.id => {
                        c.placeholder.store(false, Ordering::SeqCst);
                    }
                    Some(other) => {
                        let claimed = c
                            .placeholder
                            .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok();
                        if !claimed && self.registry.get(other).is_some() {
                            return Err(format!("{} is already exported by module {other}", e.export()));
                        }
                        self.sys.adopt(&c, m.scope, Visibility::Exported);
                        c.placeholder.store(false, Ordering::SeqCst);
                    }
                    None => {
                        let claimed = c
                            .placeholder
                            .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok();
                        if !claimed {
                            return Err(format!(
                                "{} is owned by a live native service and cannot be adopted by module `{}`",
                                e.export(),
                                m.name
                            ));
                        }
                        self.sys.adopt(&c, m.scope, Visibility::Exported);
                    }
                }
            }
            if let Some(Erased::Req(r)) = self.sys.erased(&c) {
                install_charge(&self.registry, &r);
            }
            if !ex.iter().any(|x| Arc::ptr_eq(x, &c)) {
                ex.push(c);
            }
        }
        Ok(())
    }

    /// Declared-vs-actual check for service imports and plain-clock usage.
    pub fn check_undeclared_service_imports(&self, m: &ModShared, actual_imports: &[String]) -> Vec<DeclDiff> {
        let derived = m.decl.read().derived_needs();
        let mut diffs = Vec::new();
        let mut seen = Vec::new();
        let has_required_clock = derived
            .iter()
            .any(|n| n.need() == "core/Now@1" && n.dir() == "service" && n.required());
        let has_any_clock = derived.iter().any(|n| n.need() == "core/Now@1" && n.dir() == "service");
        if m.uses_plain_clock.load(Ordering::Acquire) {
            if !has_any_clock {
                seen.push("core/Now@1");
                diffs.push(DeclDiff::UndeclaredNeed {
                    kind: "core/Now@1".to_string(),
                    shape: "service".to_string(),
                    dir: "service".to_string(),
                });
            } else if !has_required_clock {
                diffs.push(DeclDiff::PlainClockOnOptionalNeed {
                    import: "stroma.now / stroma.wall_now (stroma2_uses_plain_clock)".to_string(),
                    kind: "core/Now@1".to_string(),
                });
            }
        }
        for imp in actual_imports {
            if let Some(provider_kind) = required_provider_for_import(imp)
                && !seen.contains(&provider_kind)
            {
                seen.push(provider_kind);
                let declared = derived
                    .iter()
                    .any(|n| n.need() == provider_kind && n.dir() == "service");
                if !declared {
                    diffs.push(DeclDiff::UndeclaredNeed {
                        kind: provider_kind.to_string(),
                        shape: "service".to_string(),
                        dir: "service".to_string(),
                    });
                }
            }
            if matches!(imp.as_str(), "stroma.now" | "stroma.wall_now") && has_any_clock && !has_required_clock {
                diffs.push(DeclDiff::PlainClockOnOptionalNeed {
                    import: imp.clone(),
                    kind: "core/Now@1".to_string(),
                });
            }
        }
        diffs
    }

    /// Check whether every core provider plugin declared as a `required` need in `m.decl` is
    /// currently live. Optional service needs (`required == false`) never block start even if
    /// their provider plugin is absent.
    pub fn check_missing_providers(&self, m: &ModShared, _actual_imports: &[String]) -> Vec<String> {
        let mut missing = Vec::new();
        let d = m.decl.read().clone();
        for n in d.derived_needs() {
            let eff_need = m.resolve_imported_kind(n.need());
            if n.required() && is_core_provider_kind(&eff_need) && !has_live_provider(&self.sys, &eff_need) {
                let msg = match self.sys.existing_exports_hint(&eff_need) {
                    Some(hint) => format!("{eff_need} (declared required need; {hint})"),
                    None => format!("{eff_need} (declared required need)"),
                };
                if !missing.contains(&msg) {
                    missing.push(msg);
                }
            }
        }
        missing
    }

    /// Build permission prompts and resolve required grants from `custom "stroma-decl"` declarations
    /// alone, refusing any non-empty WASM import list.
    pub fn check_permissions(&self, m: &ModShared, actual_imports: &[String]) -> Vec<String> {
        let d = m.decl.read().clone();
        let mut missing = vec![];
        for imp in actual_imports {
            missing.push(format!("this interface forbids WASM imports: {imp}"));
        }
        let all_mods = self.registry.all();
        let mut asks: Vec<Ask> = Vec::new();
        let mut required_patterns: Vec<(String, String, Dir, String)> = Vec::new();
        for n in d.derived_needs() {
            let Some(dir) = Dir::parse(n.dir()) else {
                continue;
            };
            if matches!(dir, Dir::Serve | Dir::Publish | Dir::Emit) {
                continue;
            }
            if n.need() == "core/Log@1" {
                continue;
            }
            if let Some(pat) = n.pattern() {
                let tail = n.kind_tail();
                for o in &all_mods {
                    if o.id == m.id || !funga_stroma_wire::matches_instance_pattern(pat, &o.name) {
                        continue;
                    }
                    let concrete_kind = format!("{}/{tail}", o.name);
                    let exports_it = o.decl.read().exports().iter().any(|e| e.export() == concrete_kind);
                    if !exports_it {
                        continue;
                    }
                    let open_by_decl = o
                        .decl
                        .read()
                        .exports()
                        .iter()
                        .any(|e| e.export() == concrete_kind && e.open());
                    let open = self.grants.honour_open() && open_by_decl && matches!(dir, Dir::Read | Dir::Subscribe);
                    asks.push(Ask {
                        module: m.name.clone(),
                        kind: concrete_kind,
                        dir,
                        required: false,
                        open,
                        owner: Some(o.name.clone()),
                    });
                }
                if n.required() {
                    required_patterns.push((pat.to_string(), tail.to_string(), dir, n.need().to_string()));
                }
                continue;
            }
            let eff_kind = m.resolve_imported_kind(n.need());
            let owner = self
                .sys
                .lookup(&eff_kind, &[])
                .filter(|c| !c.placeholder.load(Ordering::SeqCst))
                .and_then(|c| c.module())
                .and_then(|id| self.registry.get(id))
                .map(|o| o.name.clone());
            let open_by_decl = match &owner {
                Some(o) => self
                    .registry
                    .by_name(o)
                    .map(|o| {
                        o.decl
                            .read()
                            .exports()
                            .iter()
                            .any(|e| e.export() == eff_kind && e.open())
                    })
                    .unwrap_or(false),
                None => all_mods.iter().filter(|o| o.id != m.id).any(|o| {
                    o.decl
                        .read()
                        .exports()
                        .iter()
                        .any(|e| e.export() == eff_kind && e.open())
                }),
            };
            let open = self.grants.honour_open() && open_by_decl && matches!(dir, Dir::Read | Dir::Subscribe);
            asks.push(Ask {
                module: m.name.clone(),
                kind: eff_kind,
                dir,
                required: n.required(),
                open,
                owner,
            });
        }
        missing.extend(self.grants.resolve(&asks));
        for (pat, tail, dir, raw_need) in required_patterns {
            if self
                .grants
                .granted_pattern_instances(&m.name, &pat, &tail, dir)
                .is_empty()
            {
                missing.push(format!("{} {}", dir.name(), raw_need));
            }
        }
        missing
    }

    pub fn reclaim(&self, m: &impl ModHandle) {
        m.mod_shared().control_now(Control::Reclaim);
    }

    pub fn restart(&self, m: &impl ModHandle, why: &str) {
        m.mod_shared().control_now(Control::Restart(why.into()));
    }

    /// Host-direct kill: when the module is not inside a WASM call, tears down the live instance
    /// immediately on the caller without scheduling the module or its worker; when inside a WASM
    /// call, interrupts the engine immediately.
    pub fn kill(&self, m: &impl ModHandle) {
        let m = m.mod_shared();
        let taken = {
            let mut live = m.live.lock();
            if live.unloaded || live.tearing_down {
                return;
            }
            if !live.in_call && live.guest.is_some() {
                let g = live.guest.take();
                let sc = std::mem::replace(&mut live.inst_scope, 0);
                Some((g, sc))
            } else {
                None
            }
        };
        if let Some((guest, inst_scope)) = taken {
            m.health.kills.fetch_add(1, Ordering::Relaxed);
            teardown_guest_instance_sync(m, guest, inst_scope, true, "killed by host", false);
            let pol = *m.restart.lock();
            if pol.max == 0 {
                m.ctl.kill.store(true, Ordering::SeqCst);
                m.set_status(ModStatus::Stopped);
            } else {
                m.set_status(ModStatus::Restarting);
                m.control(Control::RestartAfterDirectKill("killed by host".into()));
            }
            return;
        }
        m.ctl.kill.store(true, Ordering::SeqCst);
        m.ctl.resume();
        m.preempt_for_stop();
        m.dirty.mark(CONTROL);
    }

    /// Host-direct unload helper:
    /// - If the module is not inside a WASM call (`!live.in_call`), tears down the instance,
    ///   slots, scopes, charges, and registry entry synchronously on the caller without scheduling
    ///   the module or its worker, returning `Some(UnloadReport)`.
    /// - If a guest call is in flight (`live.in_call`), marks `unloaded = true`, arms
    ///   `stop + preempt` (and `kill` if `arm_kill`), fires `preempt_for_stop()` / `interrupt_now()`,
    ///   and returns `None` so the caller awaits `live_cv` / `live_notify` while the interrupted call unwinds.
    pub(crate) fn unload_direct_or_arm(m: &ModShared, arm_kill: bool) -> Option<UnloadReport> {
        let taken = {
            let mut live = m.live.lock();
            if let Some(rep) = live.unload_report.clone() {
                return Some(rep);
            }
            live.unloaded = true;
            m.ctl.stop.store(true, Ordering::SeqCst);
            m.ctl.preempt.store(true, Ordering::SeqCst);
            if arm_kill {
                m.ctl.kill.store(true, Ordering::SeqCst);
            }
            m.ctl.resume();
            if !live.in_call && !live.tearing_down {
                live.tearing_down = true;
                let g = live.guest.take();
                let sc = std::mem::replace(&mut live.inst_scope, 0);
                Some((g, sc))
            } else {
                None
            }
        };
        if let Some((guest, inst_scope)) = taken {
            return Some(finish_unload_sync(m, guest, inst_scope));
        }
        if arm_kill {
            m.preempt_for_stop();
        } else {
            m.interrupt_now();
        }
        m.dirty.mark(CONTROL);
        None
    }

    /// Non-blocking unload initiation (safe on single-threaded stepped and `wasm32` runtimes).
    /// Tears down directly on the caller when idle.
    pub fn unload_nowait(&self, m: &impl ModHandle) {
        let m = m.mod_shared();
        let _ = Self::unload_direct_or_arm(m, true);
    }

    /// Check whether `m` is ready for direct unload completion on the caller (either already
    /// finished with a report, or idle with `!in_call && !tearing_down`). Prevents any deadlock if
    /// the driver exits between setting `in_call = false` and noticing `live.unloaded`.
    pub(crate) fn try_complete_unload_now(m: &ModShared) -> Option<UnloadReport> {
        let taken = {
            let mut live = m.live.lock();
            if let Some(rep) = live.unload_report.clone() {
                return Some(rep);
            }
            if !live.in_call && !live.tearing_down {
                live.tearing_down = true;
                let g = live.guest.take();
                let sc = std::mem::replace(&mut live.inst_scope, 0);
                Some((g, sc))
            } else {
                None
            }
        };
        taken.map(|(g, sc)| finish_unload_sync(m, g, sc))
    }

    /// Async unload (safe on single-threaded stepped and `wasm32` runtimes without blocking OS threads).
    /// Needs no turn of the module or any module worker when the module is idle.
    pub async fn unload_async(&self, m: &impl ModHandle) -> Result<UnloadReport, String> {
        let m = m.mod_shared();
        if let Some(rep) = Self::unload_direct_or_arm(m, true) {
            return Ok(rep);
        }
        let mut listener = m.live_notify.listener();
        loop {
            if let Some(rep) = Self::try_complete_unload_now(m) {
                return Ok(rep);
            }
            m.ctl.kill.store(true, Ordering::SeqCst);
            m.preempt_for_stop();
            listener.changed().await;
        }
    }

    /// Cooperative-then-forceful async unload usable on all runtimes (including `wasm32` browser
    /// hosts): when the module is idle, finishes immediately on the host with no module turns;
    /// when a call is in flight, allows up to `grace` before arming `kill` and invoking the
    /// interrupt hook.
    pub async fn unload_graceful_async(&self, m: &impl ModHandle, grace: Duration) -> Result<UnloadReport, String> {
        let m = m.mod_shared();
        if let Some(rep) = Self::unload_direct_or_arm(m, false) {
            return Ok(rep);
        }
        let mut listener = m.live_notify.listener();
        if !grace.is_zero() {
            let mut timer = self.sys.rt.sleep(grace);
            loop {
                if let Some(rep) = Self::try_complete_unload_now(m) {
                    return Ok(rep);
                }
                match (funga_stroma_core::seam::Select2 {
                    a: listener.changed(),
                    b: &mut timer,
                })
                .await
                {
                    funga_stroma_core::seam::Either::Left(()) => {}
                    funga_stroma_core::seam::Either::Right(()) => break,
                }
            }
        }
        m.ctl.preempt.store(true, Ordering::SeqCst);
        m.ctl.kill.store(true, Ordering::SeqCst);
        m.preempt_for_stop();
        loop {
            if let Some(rep) = Self::try_complete_unload_now(m) {
                return Ok(rep);
            }
            m.preempt_for_stop();
            listener.changed().await;
        }
    }

    /// Async status waiter usable on all runtimes (real, stepped, and `wasm32` browser hosts).
    /// Waits on `m.status_notify` bounded by `timeout` on the runtime clock.
    pub async fn wait_status_async(
        &self,
        m: &impl ModHandle,
        pred: impl Fn(&ModStatus) -> bool,
        timeout: Duration,
    ) -> Result<ModStatus, ModStatus> {
        let m = m.mod_shared();
        let s = m.status();
        if pred(&s) {
            return Ok(s);
        }
        let mut listener = m.status_notify.listener();
        let mut timer = self.sys.rt.sleep(timeout);
        loop {
            let s = m.status();
            if pred(&s) {
                return Ok(s);
            }
            match (funga_stroma_core::seam::Select2 {
                a: listener.changed(),
                b: &mut timer,
            })
            .await
            {
                funga_stroma_core::seam::Either::Left(()) => {}
                funga_stroma_core::seam::Either::Right(()) => {
                    let s = m.status();
                    return if pred(&s) { Ok(s) } else { Err(s) };
                }
            }
        }
    }

    pub(crate) async fn swap_with_async(
        &self,
        m: &Arc<ModShared>,
        payload: SwapPayload,
        compile: Duration,
        compile_clock: ClockKind,
    ) -> Result<SwapReport, String> {
        let gap_clock = rt_clock_kind(&self.sys.rt);
        let (tx, rx) = funga_stroma_core::chan::request::reply_pair::<Result<Duration, String>>(None);
        let tx = Arc::new(parking_lot::Mutex::new(Some(tx)));
        m.control(Control::Swap(
            payload,
            Arc::new(move |r| {
                if let Some(t) = tx.lock().take() {
                    t.send(Ok(r));
                }
            }),
        ));
        let gap = rx.await.map_err(|e| e.to_string())??;
        Ok(SwapReport {
            compile,
            compile_clock,
            gap,
            gap_clock,
        })
    }
}

pub(crate) fn drain_persistent_charges(m: &ModShared) {
    let pubd: i64 = m.published_charged.lock().drain().map(|(_, v)| v).sum();
    let famd: i64 = m
        .family_charged
        .lock()
        .drain()
        .map(|(_, bucket)| bucket.values().copied().sum::<i64>())
        .sum();
    let slotd: i64 = m.slot_charged.lock().drain().map(|(_, v)| v).sum();
    let fami: i64 = m.owned_families.lock().drain().map(|(_, v)| v).sum();
    m.budget.release(m, pubd + famd + slotd + fami);
}

/// Synchronously tear down a module's live guest instance and instance scope directly on the host
/// without executing any guest turn.
pub(crate) fn teardown_guest_instance_sync(
    m: &ModShared,
    guest: Option<Box<dyn Guest>>,
    inst_scope: ScopeId,
    crash: bool,
    reason: &str,
    remove_exported: bool,
) {
    if !remove_exported {
        // Before its servers end: they come back, unless the status says otherwise next.
        m.sys.module_is_between(m.id);
        let live: Vec<_> = m.mounters.lock().iter().filter_map(std::sync::Weak::upgrade).collect();
        m.kept_mounters.lock().extend(live);
    }
    if let Some(mut g) = guest {
        {
            let mut st = g.st();
            st.abort_all_txns();
            m.health.in_call_since_ns.store(0, Ordering::Relaxed);
            st.clear_call_slot_wait();
            m.health.live_handles.store(0, Ordering::Relaxed);
            m.health.staged_suspensions.store(0, Ordering::Relaxed);
            st.clear_outbound();
            let err = if crash {
                CallError::Crashed(reason.into())
            } else {
                CallError::Stopped
            };
            for (_, p) in st.pending.drain() {
                p.finish(Err(err.clone()));
            }
            st.release_all();
            for slot in st.actors.values_mut() {
                let a = slot;
                if a.alive {
                    a.alive = false;
                    m.account.dec_objects();
                    m.sys.actor_finished(&a.rec, None);
                }
                for p in a.rec.produces.lock().iter() {
                    m.sys.release(p, a.rec.id);
                }
                for f in a.rec.produces_families.lock().iter() {
                    m.sys.release_family_writer(f, a.rec.id);
                }
            }
            for p in st.pass_actor.produces.lock().iter() {
                m.sys.release(p, st.pass_actor.id);
            }
            st.pass_claimed.clear();
            m.sys.actor_finished(&st.pass_actor, None);
            m.sys.reclaim_actor(&st.pass_actor);
            m.budget.release_all_guest(m);
        }
        drop(g);
    }
    if inst_scope != 0 {
        let _ = m.sys.stop_scope_sync(inst_scope, false, reason);
    }
    {
        let mut ex = m.exports.lock();
        for e in ex.iter() {
            if remove_exported {
                m.sys.remove_slot(e, reason);
            } else if !e.is_gone() {
                e.set_status(Status::Stopped);
            }
        }
        if remove_exported {
            ex.clear();
        }
    }
    if remove_exported {
        drain_persistent_charges(m);
    }
    while let Some(x) = m.dirty.pop() {
        if x == CONTROL && !m.controls.lock().is_empty() {
            m.dirty.mark(CONTROL);
            break;
        }
    }
}

/// Complete synchronous unload of module `m` on the host, storing the `UnloadReport` and
/// waking all sync/async unload waiters.
pub(crate) fn finish_unload_sync(m: &ModShared, guest: Option<Box<dyn Guest>>, inst_scope: ScopeId) -> UnloadReport {
    let t0 = m.sys.rt.now();
    let clock = rt_clock_kind(&m.sys.rt);
    m.cancel_all_host_named_timers();
    teardown_guest_instance_sync(m, guest, inst_scope, false, "module unloaded", true);
    let r = m.sys.stop_scope_sync(m.scope, true, "module unloaded");
    m.grants.purge_module_instance(&m.name);
    m.sys.unregister_module_name(m.id);
    m.sys.clear_module_diagnostics(m.id, &m.name);
    m.set_status(ModStatus::Unloaded);
    m.registry.remove(m.id);
    m.sys.module_lifecycle_notify.notify();
    let took = Duration::from_nanos(m.sys.rt.now().0.saturating_sub(t0.0));
    let rep = UnloadReport {
        took,
        clock,
        slots_left: m.sys.slots_of_module(m.id),
        actors_left: r.timed_out.len(),
    };
    {
        let mut live = m.live.lock();
        live.in_call = false;
        live.tearing_down = false;
        live.unloaded = true;
        live.unload_report = Some(rep.clone());
        m.live_cv.notify_all();
    }
    m.live_notify.notify();
    m.dirty.mark(CONTROL);
    rep
}

/// Shared module lifecycle coroutine driven by both native `Host::launch` (`manager.rs`) and
/// external engines (`funga_stroma_host::engine::load_with_factory`).
pub(crate) async fn run_module_driver(
    host: Host,
    m: Arc<ModShared>,
    factory: Arc<dyn GuestFactory>,
    imports: Vec<String>,
    use_shard: bool,
) {
    if m.is_unloaded() {
        return;
    }
    let svc_diffs = host.check_undeclared_service_imports(&m, &imports);
    if !svc_diffs.is_empty() {
        let summary = svc_diffs.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
        let why = format!("declared-vs-actual mismatch: {summary}");
        *m.decl_diffs.lock() = svc_diffs;
        m.health.face_denials.fetch_add(1, Ordering::Relaxed);
        m.note_failure_now();
        m.set_status(ModStatus::Failed(why.clone()));
        for e in m.exports.lock().iter() {
            e.set_status(Status::Failed(why.clone()));
        }
        *m.health.last_error.lock() = Some(why);
        let d = Driver::new_sharded(m.clone(), factory, imports, use_shard);
        d.run().await;
        return;
    }
    let missing_providers = host.check_missing_providers(&m, &imports);
    if !missing_providers.is_empty() {
        let why = format!("missing required provider plugin(s): {}", missing_providers.join(", "));
        m.note_failure_now();
        m.set_status(ModStatus::Failed(why.clone()));
        for e in m.exports.lock().iter() {
            e.set_status(Status::Failed(why.clone()));
        }
        *m.health.last_error.lock() = Some(why);
        let d = Driver::new_sharded(m.clone(), factory, imports, use_shard);
        d.run().await;
        return;
    }
    let mut d = Driver::new_sharded(m.clone(), factory, imports, use_shard);
    if !d.wait_until_required_permissions_restored(true).await {
        return;
    }
    if m.is_unloaded() {
        return;
    }
    d.run().await;
}

#[cfg(feature = "custom-engine")]
pub(crate) fn load_with_factory_inner(
    rt: &funga_stroma::Runtime,
    host: &Host,
    cap: &funga_stroma::EngineCap,
    wasm_bytes: &[u8],
    factory: Arc<dyn GuestFactory>,
    opts: LoadOpts,
) -> Result<EngineMod, String> {
    use funga_stroma_core::seam::RuntimeHostAccess;
    let host_key = host.sys.sys_key();
    if rt.host_system().sys_key() != host_key {
        return Err("engine::load_with_factory: Runtime and Host belong to different runtimes".into());
    }
    if !cap.__matches_sys_key(host_key) {
        return Err("engine::load_with_factory: EngineCap belongs to a different runtime".into());
    }
    let parsed = decl::read_v2_module_for_host(wasm_bytes)?;
    let uses_plain_clock = parsed.binary.uses_plain_clock;
    let parsed_decl = parsed.decl;
    let sha = decl::sha256_hex(wasm_bytes);
    let m = host.prepare_decl("module", parsed_decl, opts)?;
    m.uses_plain_clock.store(uses_plain_clock, Ordering::Release);
    let (strict, soft) = {
        let d = m.decl.read();
        (d.memory_strict(), d.memory_soft())
    };
    let inst_bytes: Arc<[u8]> = if strict && soft > 0 {
        match decl::cap_wasm_memory_max_bytes(wasm_bytes, soft) {
            Ok(capped) => Arc::from(capped),
            Err(e) => {
                host.rollback_prepared(&m, &e);
                return Err(e);
            }
        }
    } else {
        Arc::from(wasm_bytes)
    };
    m.set_wasm_sha256_str(sha, wasm_bytes);
    *m.wasm_bytes_for_inst.write() = inst_bytes;
    if let Some((_, hook)) = factory.preempt_hook() {
        *m.interrupt_fn.lock() = Some(hook);
    }
    let host_cloned = host.clone();
    let m_task = m.clone();
    let task_name = format!("mod-{}", m.name);
    rt.host_rt().spawn(&task_name, async move {
        run_module_driver(host_cloned, m_task, factory, Vec::new(), false).await;
    });
    Ok(EngineMod { m })
}

#[cfg(feature = "custom-engine")]
pub(crate) async fn replay_recording_with_factory_inner(
    rt: &funga_stroma::Runtime,
    host: &Host,
    cap: &funga_stroma::EngineCap,
    wasm_bytes: &[u8],
    rec_bytes: &[u8],
    factory: Arc<dyn GuestFactory>,
) -> Result<Vec<Vec<u8>>, String> {
    use funga_stroma_core::seam::RuntimeHostAccess;
    let host_key = host.sys.sys_key();
    if rt.host_system().sys_key() != host_key {
        return Err("engine::replay_recording_with_factory: Runtime and Host belong to different runtimes".into());
    }
    if !cap.__matches_sys_key(host_key) {
        return Err("engine::replay_recording_with_factory: EngineCap belongs to a different runtime".into());
    }
    let rec = funga_stroma::v2_wire::ModuleRecording::from_bytes(rec_bytes)?;
    rec.verify_against_wasm(wasm_bytes)?;
    let parsed = decl::read_v2_module(wasm_bytes)?;
    let inst_bytes: std::borrow::Cow<'_, [u8]> = if parsed.decl.memory_strict() && parsed.decl.memory_soft() > 0 {
        std::borrow::Cow::Owned(decl::cap_wasm_memory_max_bytes(wasm_bytes, parsed.decl.memory_soft())?)
    } else {
        std::borrow::Cow::Borrowed(wasm_bytes)
    };
    let tmp_name = format!("strec-replay-{}", host.registry.next_id());
    let tmp_mod = host.prepare_decl(
        "replay",
        parsed.decl,
        LoadOpts {
            name: Some(tmp_name),
            ..Default::default()
        },
    )?;
    let tmp_scope = host.sys.new_scope(tmp_mod.scope, "replay-inst", Some(tmp_mod.id));
    let st = HostState::new(tmp_mod.clone(), tmp_scope);
    let inst_res = factory
        .instantiate_bytes_async(&inst_bytes, st, tmp_mod.id, false)
        .await;
    let mut guest = match inst_res {
        Ok(g) => g,
        Err(e) => {
            let _ = host.sys.stop_scope_sync(tmp_scope, false, "replay failed");
            host.rollback_prepared(&tmp_mod, "replay failed");
            return Err(e);
        }
    };
    let mut outputs = Vec::with_capacity(rec.steps.len());
    let mut err_out: Option<String> = None;
    for step in &rec.steps {
        let outcome = match guest.enter(&step.entry_bytes).await {
            Ok(o) => o,
            Err(e) => {
                err_out = Some(format!("step {} enter failed: {e}", step.seq));
                break;
            }
        };
        if outcome.rc != step.expected_rc {
            err_out = Some(format!(
                "replay mismatch at step {}: expected rc {}, got {}",
                step.seq, step.expected_rc, outcome.rc
            ));
            break;
        }
        let actual_out = if outcome.rc > 0 {
            guest.st_and_outbox().1.to_vec()
        } else {
            Vec::new()
        };
        if actual_out != step.expected_outbox {
            err_out = Some(format!(
                "replay outbox mismatch at step {} (expected {} bytes, got {} bytes)",
                step.seq,
                step.expected_outbox.len(),
                actual_out.len()
            ));
            break;
        }
        outputs.push(actual_out);
    }
    drop(guest);
    let _ = host.sys.stop_scope_sync(tmp_scope, false, "replay complete");
    host.rollback_prepared(&tmp_mod, "replay complete");
    match err_out {
        Some(e) => Err(e),
        None => Ok(outputs),
    }
}

#[cfg(feature = "custom-engine")]
pub(crate) async fn swap_with_factory_inner(
    rt: &funga_stroma::Runtime,
    host: &Host,
    cap: &funga_stroma::EngineCap,
    m: &EngineMod,
    wasm_bytes: &[u8],
    factory: Arc<dyn GuestFactory>,
    compile: SwapCompile,
) -> Result<SwapReport, String> {
    use funga_stroma_core::seam::RuntimeHostAccess;
    let host_key = host.sys.sys_key();
    if rt.host_system().sys_key() != host_key {
        return Err("engine::swap_with_factory_async: Runtime and Host belong to different runtimes".into());
    }
    if !cap.__matches_sys_key(host_key) {
        return Err("engine::swap_with_factory_async: EngineCap belongs to a different runtime".into());
    }
    let m = &m.m;
    let parsed = decl::read_v2_module_for_host(wasm_bytes)?;
    let uses_plain_clock = parsed.binary.uses_plain_clock;
    let sha = decl::sha256_hex(wasm_bytes);
    let mut new_decl = parsed.decl;
    resolve_decl_for_module(&mut new_decl, &m.name);
    m.apply_load_overrides(&mut new_decl);
    for e in new_decl.exports() {
        if let Err(refusal) = check_export_kind_allowed(&host.grants, &m.name, e.export(), e.shape()) {
            if e.optional() {
                continue;
            }
            return Err(format!("swap refused: {refusal}"));
        }
    }
    host.check_decl_shape_fps(m, &new_decl)
        .map_err(|e| format!("swap refused: {e}"))?;
    let inst_bytes: Arc<[u8]> = if new_decl.memory_strict() && new_decl.memory_soft() > 0 {
        Arc::from(decl::cap_wasm_memory_max_bytes(wasm_bytes, new_decl.memory_soft())?)
    } else {
        Arc::from(wasm_bytes)
    };
    let binding_map = m.import_binding_map();
    let prev_plain_clock = m.uses_plain_clock.swap(uses_plain_clock, Ordering::AcqRel);
    let old = std::mem::replace(&mut *m.decl.write(), new_decl.clone());
    if let Err(e) = host
        .grants
        .register_and_verify_ceilings_with_bindings(&m.name, &new_decl, &binding_map)
    {
        let _ = host
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &binding_map);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        *m.decl.write() = old;
        return Err(format!("swap refused: {e}"));
    }
    let svc_diffs = host.check_undeclared_service_imports(m, &[]);
    if !svc_diffs.is_empty() {
        let _ = host
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &binding_map);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        *m.decl.write() = old;
        let summary = svc_diffs.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
        return Err(format!("swap refused, declared-vs-actual mismatch: {summary}"));
    }
    let missing_providers = host.check_missing_providers(m, &[]);
    if !missing_providers.is_empty() {
        let _ = host
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &binding_map);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        *m.decl.write() = old;
        return Err(format!(
            "swap refused, missing required provider plugin(s): {}",
            missing_providers.join(", ")
        ));
    }
    let missing = host.check_permissions(m, &[]);
    if !missing.is_empty() && !matches!(m.status(), ModStatus::WaitingForPermission(_)) {
        let _ = host
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &binding_map);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        *m.decl.write() = old;
        return Err(format!("swap refused, waiting for permission: {missing:?}"));
    }
    let _ = host
        .grants
        .register_and_verify_ceilings_with_bindings(&m.name, &old, &binding_map);
    m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
    *m.decl.write() = old;
    host.swap_with_async(
        m,
        SwapPayload {
            factory,
            decl: Box::new(new_decl),
            imports: Vec::new(),
            uses_plain_clock,
            wasm_sha256: sha,
            wasm_bytes_for_inst: inst_bytes,
        },
        compile.duration,
        compile.clock,
    )
    .await
}

// Driver
pub(crate) struct Driver {
    pub(crate) m: Arc<ModShared>,
    pub(crate) factory: Arc<dyn GuestFactory>,
    pub(crate) guest: Option<Box<dyn Guest>>,
    pub(crate) inst_scope: ScopeId,
    crashes: u32,
    ever_ready: bool,
    /// Set whenever a WASM guest call returned `Err` (trap or async epoch interrupt), so
    /// `teardown` never invokes `EntryBody::Stop` on a guest instance whose Rust `RefCell` or
    /// allocator state was unwound mid-call.
    guest_corrupted: bool,
    trap_counted_in_call: bool,
    await_index: u64,
    pub(crate) imports: Vec<String>,
    pub(crate) use_shard: bool,
    entry_buf: Vec<u8>,
}

pub(crate) const BATCH: usize = 64;

enum Item {
    State(funga_stroma_core::Bytes, u32),
    OptStateAbsent(u32),
    MultiState(u32),
    Event(funga_stroma_core::Bytes, u32),
    EventBatch(Vec<Vec<u8>>, u32),
    Missed(u64, u32),
    Req(ErasedEnvelope, u32),
    ReqBatch(Vec<ErasedEnvelope>, u32),
    Family(Vec<u8>),
    Break,
}

enum Checkout {
    Ready,
    NoGuest,
    Unloaded,
}

impl Driver {
    pub(crate) fn new_sharded(
        m: Arc<ModShared>,
        factory: Arc<dyn GuestFactory>,
        imports: Vec<String>,
        use_shard: bool,
    ) -> Driver {
        Driver {
            m,
            factory,
            guest: None,
            inst_scope: 0,
            crashes: 0,
            ever_ready: false,
            guest_corrupted: false,
            trap_counted_in_call: false,
            await_index: 0,
            imports,
            use_shard,
            entry_buf: Vec::with_capacity(512),
        }
    }

    fn checkout_guest(&mut self) -> Checkout {
        let mut live = self.m.live.lock();
        if live.unloaded || live.tearing_down {
            return Checkout::Unloaded;
        }
        if self.guest.is_some() {
            live.in_call = true;
            return Checkout::Ready;
        }
        if let Some(g) = live.guest.take() {
            live.in_call = true;
            self.guest = Some(g);
            self.inst_scope = live.inst_scope;
            Checkout::Ready
        } else {
            Checkout::NoGuest
        }
    }

    /// Return the checked-out guest instance back to `ModShared::live`, or immediately run
    /// synchronous unload finalization if `Host::unload*` arrived while the call was in flight.
    /// Returns `true` when the module has been unloaded and `Driver::run` must exit.
    fn checkin_guest(&mut self) -> bool {
        let unload_work = {
            let mut live = self.m.live.lock();
            if live.unloaded {
                live.in_call = false;
                let need_finish = live.unload_report.is_none() && !live.tearing_down;
                if need_finish {
                    live.tearing_down = true;
                }
                let g = self.guest.take().or_else(|| live.guest.take());
                let live_sc = std::mem::replace(&mut live.inst_scope, 0);
                let sc = if self.inst_scope != 0 {
                    std::mem::replace(&mut self.inst_scope, 0)
                } else {
                    live_sc
                };
                Some((need_finish, g, sc))
            } else {
                if let Some(g) = self.guest.take() {
                    live.guest = Some(g);
                }
                live.inst_scope = self.inst_scope;
                live.in_call = false;
                self.m.live_cv.notify_all();
                None
            }
        };
        if let Some((need_finish, g, sc)) = unload_work {
            if need_finish {
                let _ = finish_unload_sync(&self.m, g, sc);
            } else {
                drop(g);
            }
            return true;
        }
        self.m.live_notify.notify();
        false
    }

    /// Declared-vs-actual check: compare the module's declared export and needs lists
    /// against what `Init` actually opened. Private internal slots (`s.private_*`) and
    /// optional exports (`e.optional`) are excluded.
    fn check_declared_vs_actual(m: &ModShared, st: &HostState) -> Vec<DeclDiff> {
        let d = m.decl.read().clone();
        let mut diffs = Vec::new();
        for (kind, shape) in &st.undeclared_exports {
            diffs.push(DeclDiff::UndeclaredExport {
                kind: kind.clone(),
                shape: shape.clone(),
            });
        }
        for e in d.exports() {
            if e.dynamic() || e.key() == "*" || e.optional() {
                continue;
            }
            let expected_key = resolve_export_key(e.key(), &m.name);
            let opened = st
                .opened_exports
                .contains(&(e.export().to_string(), e.shape().to_string(), expected_key));
            if !opened {
                diffs.push(DeclDiff::DeclaredExportNeverOpened {
                    kind: e.export().to_string(),
                    shape: e.shape().to_string(),
                    key: e.key().to_string(),
                });
            }
        }
        for (kind, shape, dir) in &st.undeclared_needs {
            diffs.push(DeclDiff::UndeclaredNeed {
                kind: kind.clone(),
                shape: shape.clone(),
                dir: dir.clone(),
            });
        }
        for n in d.derived_needs() {
            if !n.required() || n.pattern().is_some() {
                continue;
            }
            if matches!(n.dir(), "service" | "serve" | "publish" | "emit") {
                continue;
            }
            let opened = st.opened_needs.contains(&(n.need().to_string(), n.dir().to_string()));
            if !opened {
                diffs.push(DeclDiff::DeclaredNeedNeverOpened {
                    kind: n.need().to_string(),
                    shape: n.shape().to_string(),
                    dir: n.dir().to_string(),
                });
            }
        }
        diffs
    }

    /// If an initial start (`!self.ever_ready`) fails during instantiation or `Init`,
    /// scrub every runtime object created under `self.m.scope` during the failed attempt while
    /// keeping static declared export records in `Status::Failed`.
    fn cleanup_failed_initial_start(&mut self, static_export_ids: &HashSet<u64>, reason: &str) {
        if self.ever_ready {
            return;
        }
        {
            let mut ex = self.m.exports.lock();
            ex.retain(|e| {
                if static_export_ids.contains(&e.id) {
                    ModShared::fail_slot_and_drain(&self.m.sys, e, reason);
                    true
                } else {
                    self.m.sys.remove_slot(e, reason);
                    false
                }
            });
        }
        self.m
            .sys
            .remove_scope_slots_except(self.m.scope, static_export_ids, reason);
        self.m.sys.prune_scope_owned_families(self.m.scope);
        drain_persistent_charges(&self.m);
    }

    /// Invoke `Guest::enter` with `entry_bytes`, record into `.strec` if active, and atomically
    /// validate and apply the returned `Outbox`.
    async fn enter_and_apply(
        &mut self,
        entry_bytes: &[u8],
        ctx: EntryContext,
        on_after_enter: impl FnOnce(),
    ) -> Result<(), GuestErr> {
        let entry_len = entry_bytes.len() as u64;
        self.m.boundary.bytes_in.fetch_add(entry_len, Ordering::Relaxed);
        self.m.boundary.host_copy_bytes.fetch_add(entry_len, Ordering::Relaxed);
        let t0 = self.m.sys.rt.now().0.max(1);
        self.m.call_begins(&self.m.health.in_call_since_ns, t0);
        let enter_res = {
            let Some(g) = self.guest.as_mut() else {
                self.m.health.in_call_since_ns.store(0, Ordering::Relaxed);
                self.m.health.queued_call_since_ns.store(0, Ordering::Relaxed);
                on_after_enter();
                return Ok(());
            };
            g.enter(entry_bytes).await
        };
        on_after_enter();
        self.m.health.in_call_since_ns.store(0, Ordering::Relaxed);
        self.m
            .health
            .total_in_call_ns
            .fetch_add(self.m.sys.rt.now().0.saturating_sub(t0), Ordering::Relaxed);
        if let Some(st) = self.st_opt() {
            st.clear_call_slot_wait();
        } else {
            self.m.health.queued_call_since_ns.store(0, Ordering::Relaxed);
        }

        let outcome = match enter_res {
            Ok(out) => out,
            Err(e) => {
                if let Some(mut st) = self.st_opt() {
                    st.cur_actor = None;
                    st.cur_trigger_core = None;
                    st.abort_all_txns();
                }
                return Err(e);
            }
        };

        let Some(g) = self.guest.as_mut() else {
            return Ok(());
        };
        if let Some(rec) = self.m.recording.lock().as_mut() {
            let (_, outbox_slice) = g.st_and_outbox();
            rec.push_step(entry_bytes.to_vec(), outcome.rc, outbox_slice.to_vec());
        }

        if outcome.rc < 0 {
            let mut st = g.st();
            st.release_entry_send_places(false);
            if ctx == EntryContext::Init && outcome.rc == funga_stroma::v2_wire::ENTER_ERR_SETUP {
                st.abort_init_turn();
                st.setup_error = Some(outcome.panic_msg.unwrap_or_else(|| "module setup failed".to_string()));
                return Ok(());
            }
            st.cur_actor = None;
            st.cur_trigger_core = None;
            st.abort_all_txns();
            return Err(GuestErr::Trap(
                outcome
                    .panic_msg
                    .unwrap_or_else(|| format!("stroma2_enter failed with rc {}", outcome.rc)),
            ));
        }

        let (apply_res, refused_pub_handles) = {
            let (mut st, outbox_slice) = g.st_and_outbox();
            let res = st.apply_outbox(outbox_slice, ctx);
            let mut pub_handles = Vec::new();
            if res.is_err()
                && let Ok(mut it) = funga_stroma::v2_wire::OutboxIter::new(outbox_slice)
            {
                while let Ok(Some(op)) = it.next_op() {
                    if let funga_stroma::v2_wire::OpRef::Publish { handle, .. } = op {
                        pub_handles.push(handle);
                    }
                }
            }
            (res, pub_handles)
        };
        if let Err(BatchRefusal { err, affected_actor }) = apply_res {
            let mut st = g.st();
            for h in refused_pub_handles {
                st.dirty_resync_handles.insert(h);
            }
            st.release_entry_send_places(false);
            if ctx == EntryContext::Init {
                st.abort_init_turn();
                st.setup_error = Some(err.to_string());
                return Ok(());
            }
            // Batch write refusal fails the whole handler (no partial visibility; caller receives
            // `Err(err)`, logged and counted).
            let err_text = format!("outbox batch write refused: {err}");
            self.m.health.errors.fetch_add(1, Ordering::Relaxed);
            self.m.note_failure_now();
            *self.m.health.last_error.lock() = Some(err_text.clone());
            if let Some(aid) = affected_actor {
                st.abort_pending_turn(aid);
                let out_cids: Vec<u64> = st
                    .outbound
                    .iter()
                    .filter_map(|(&cid, oe)| (oe.owner_actor() == Some(aid)).then_some(cid))
                    .collect();
                for cid in out_cids {
                    st.remove_outbound(cid);
                }
                if !st.pending_cancelled_actors.contains(&aid) {
                    st.pending_cancelled_actors.push(aid);
                }
                if let Some(ga) = st.actor_by_idx(aid) {
                    ga.rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    *ga.rec.health.last_error.lock() = Some(err_text.clone());
                }
            }
            if st.logs.len() >= 32 {
                st.logs.remove(0);
            }
            st.logs.push(err_text);
            if let EntryContext::RunActor { token, .. } = ctx
                && token != 0
                && let Some(p) = st.pending.remove(&token)
            {
                p.finish(Err(err));
            } else if let Some(aid) = affected_actor {
                let pend_toks: Vec<u64> = st
                    .pending
                    .iter()
                    .filter_map(|(&tok, p)| (p.owner_actor() == Some(aid)).then_some(tok))
                    .collect();
                for tok in pend_toks {
                    if let Some(p) = st.pending.remove(&tok) {
                        p.finish(Err(err.clone()));
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn start(&mut self) -> Result<(), String> {
        {
            let mut live = self.m.live.lock();
            if live.unloaded || live.tearing_down {
                return Err("module unloaded".into());
            }
            live.in_call = true;
            self.m.clear_preempt_if_idle();
            if !self.m.ctl.stop.load(Ordering::SeqCst) {
                self.m.ctl.kill.store(false, Ordering::SeqCst);
                self.m.clear_urgent_stop();
            }
        }
        self.guest_corrupted = false;
        self.m.set_status(ModStatus::Starting);
        let static_export_ids: HashSet<u64> = {
            let ex = self.m.exports.lock();
            for e in ex.iter() {
                if !matches!(e.status(), Status::Ready) {
                    e.set_status(Status::Starting);
                }
            }
            ex.iter().map(|e| e.id).collect()
        };
        let inst_scope = self.m.sys.new_scope(self.m.scope, "instance", Some(self.m.id));
        self.m
            .sys
            .set_scope_restarted(inst_scope, self.m.restarted_in_place.load(Ordering::Acquire));
        self.inst_scope = inst_scope;
        self.m.live.lock().inst_scope = inst_scope;
        let st = HostState::new(self.m.clone(), self.inst_scope);
        let inst_bytes = self.m.wasm_bytes_for_inst.read().clone();
        let bytes_max_pages = if inst_bytes.is_empty() {
            None
        } else {
            decl::wasm_memory_max_pages(&inst_bytes)
                .ok()
                .and_then(|pages| pages.into_iter().flatten().next())
        };
        let inst_res = self
            .factory
            .instantiate_bytes_async(&inst_bytes, st, self.m.id, self.use_shard)
            .await;
        let mut g = match inst_res {
            Ok(g) => g,
            Err(e) => {
                self.m.note_failure_now();
                self.m.budget.release_all_guest(&self.m);
                let _ = self.m.sys.stop_scope_sync(self.inst_scope, false, &e);
                self.inst_scope = 0;
                self.cleanup_failed_initial_start(&static_export_ids, &e);
                let _ = self.checkin_guest();
                return Err(e);
            }
        };
        *self.m.inst_mem_max_pages.lock() = g.memory_max_pages().or(bytes_max_pages);
        if let Some(hook) = g.interrupt_hook() {
            *self.m.interrupt_fn.lock() = Some(hook);
        }
        if self.m.is_unloaded() {
            self.guest = Some(g);
            let _ = self.checkin_guest();
            return Err("module unloaded".into());
        }
        *self.m.engine_name.lock() = g.engine();
        self.await_index = 0;
        self.m.instance_gen.fetch_add(1, Ordering::SeqCst);

        let mut init_buf = Vec::with_capacity(256);
        g.st().build_init_entry().encode_into(&mut init_buf);
        self.guest = Some(g);

        if let Err(e) = self.enter_and_apply(&init_buf, EntryContext::Init, || {}).await {
            self.guest_corrupted = true;
            let tail = self
                .st_opt()
                .map(|mut st| {
                    st.abort_init_turn();
                    st.logs.iter().rev().take(5).cloned().collect::<Vec<_>>().join(" | ")
                })
                .unwrap_or_default();
            let full_msg = format!("init failed: {e}; guest log: {tail}");
            *self.m.health.last_crash_trace.lock() = Some(full_msg.clone());
            if self.m.is_unloaded() {
                let _ = self.checkin_guest();
                return Err("module unloaded".into());
            }
            let is_limit = matches!(e, GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_))
                || matches!(e, GuestErr::Interrupted(ref s) if s.contains("built-in time limit"));
            let was_killed = matches!(
                e,
                GuestErr::Interrupted(_) | GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_)
            ) && (self.m.ctl.kill.load(Ordering::SeqCst) || is_limit);
            if was_killed {
                self.m.health.kills.fetch_add(1, Ordering::Relaxed);
            } else if !matches!(
                e,
                GuestErr::Interrupted(_) | GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_)
            ) && !self.m.ctl.preempt.load(Ordering::SeqCst)
                && !self.m.ctl.stop.load(Ordering::SeqCst)
            {
                self.m.count_trap();
            }
            if is_limit {
                self.m.health.limit_kills.fetch_add(1, Ordering::Relaxed);
            }
            self.teardown(true, &sanitize_guest_err(&e), false).await;
            self.cleanup_failed_initial_start(&static_export_ids, &full_msg);
            self.m.clear_urgent_stop();
            let _ = self.checkin_guest();
            return Err(full_msg);
        }

        // Drain any synchronous/immediate init round-trips (`owner_actor == None`, e.g.
        // `OP_RAW_PROBE` / `OP_RANDOM_BYTES` / `OP_FAMILY_READ` during `Init`) before committing
        // `PendingTurn(0)` so a trap or `halt_failed` on the reply continuation aborts `Init`
        // atomically without leaking published state.
        for _ in 0..8 {
            if self.m.is_unloaded() {
                break;
            }
            let should_drain = self.st_opt().is_some_and(|st| {
                st.halted_failed.is_none()
                    && st.setup_error.is_none()
                    && st
                        .outbound
                        .values()
                        .any(|e| e.owner_actor().is_none() && matches!(e, OutEntry::Immediate { .. }))
            });
            if !should_drain {
                break;
            }
            if let Err(e) = self.process_replies().await {
                self.guest_corrupted = true;
                let tail = self
                    .st_opt()
                    .map(|mut st| {
                        st.in_init = false;
                        st.abort_init_turn();
                        st.logs.iter().rev().take(5).cloned().collect::<Vec<_>>().join(" | ")
                    })
                    .unwrap_or_default();
                let full_msg = format!("init failed: {e}; guest log: {tail}");
                *self.m.health.last_crash_trace.lock() = Some(full_msg.clone());
                if self.m.is_unloaded() {
                    let _ = self.checkin_guest();
                    return Err("module unloaded".into());
                }
                let is_limit = matches!(e, GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_))
                    || matches!(e, GuestErr::Interrupted(ref s) if s.contains("built-in time limit"));
                let was_killed = matches!(
                    e,
                    GuestErr::Interrupted(_) | GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_)
                ) && (self.m.ctl.kill.load(Ordering::SeqCst) || is_limit);
                if was_killed {
                    self.m.health.kills.fetch_add(1, Ordering::Relaxed);
                } else if !matches!(
                    e,
                    GuestErr::Interrupted(_) | GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_)
                ) && !self.m.ctl.preempt.load(Ordering::SeqCst)
                    && !self.m.ctl.stop.load(Ordering::SeqCst)
                    && !std::mem::replace(&mut self.trap_counted_in_call, false)
                {
                    self.m.count_trap();
                }
                if is_limit {
                    self.m.health.limit_kills.fetch_add(1, Ordering::Relaxed);
                }
                self.teardown(true, &sanitize_guest_err(&e), false).await;
                self.cleanup_failed_initial_start(&static_export_ids, &full_msg);
                self.m.clear_urgent_stop();
                let _ = self.checkin_guest();
                return Err(full_msg);
            }
        }

        if let Some(mut st) = self.st_opt() {
            st.in_init = false;
        }
        if self.m.is_unloaded() {
            if let Some(mut st) = self.st_opt() {
                st.abort_init_turn();
            }
            let _ = self.checkin_guest();
            return Err("module unloaded".into());
        }
        let halted_opt = self.st_opt().and_then(|mut st| st.take_halted_failed());
        if let Some(halted) = halted_opt {
            if let Some(mut st) = self.st_opt() {
                st.abort_init_turn();
            }
            self.teardown(false, &halted, false).await;
            self.cleanup_failed_initial_start(&static_export_ids, &halted);
            for e in self.m.exports.lock().iter() {
                e.set_status(Status::Failed(halted.clone()));
            }
            let _ = self.checkin_guest();
            return Err(halted);
        }
        let setup_err_opt = self.st_opt().and_then(|st| st.setup_error.clone());
        if let Some(setup_err) = setup_err_opt {
            if let Some(mut st) = self.st_opt() {
                st.abort_init_turn();
            }
            self.teardown(false, &setup_err, false).await;
            self.cleanup_failed_initial_start(&static_export_ids, &setup_err);
            for e in self.m.exports.lock().iter() {
                e.set_status(Status::Failed(setup_err.clone()));
            }
            let _ = self.checkin_guest();
            return Err(setup_err);
        }
        let diffs = self
            .st_opt()
            .map(|st| Self::check_declared_vs_actual(&st.m, &st))
            .unwrap_or_default();
        if !diffs.is_empty() {
            if let Some(mut st) = self.st_opt() {
                st.abort_init_turn();
            }
            *self.m.decl_diffs.lock() = diffs.clone();
            let summary = diffs.iter().map(|d| d.to_string()).collect::<Vec<_>>().join("; ");
            let msg = format!("declared-vs-actual mismatch: {summary}");
            self.teardown(false, &msg, false).await;
            self.cleanup_failed_initial_start(&static_export_ids, &msg);
            for e in self.m.exports.lock().iter() {
                e.set_status(Status::Failed(msg.clone()));
            }
            let _ = self.checkin_guest();
            return Err(msg);
        }

        // Start succeeded; commit everything staged during `Init` atomically.
        if let Some(mut st) = self.st_opt() {
            st.commit_init_turn();
        }
        *self.m.decl_diffs.lock() = Vec::new();
        self.after_call().await;
        let empty: Vec<String> = self
            .m
            .exports
            .lock()
            .iter()
            .filter(|e| e.shape == "request" && e.producer.lock().is_none())
            .map(|e| e.label())
            .collect();
        self.m.fail_unserved_exports();
        for e in self.m.exports.lock().iter() {
            if e.shape != "request" && e.status() == Status::Starting {
                e.set_status(Status::Ready);
            }
        }
        *self.m.health.empty_exports_after_ready.lock() = empty;
        self.ever_ready = true;
        if self.checkin_guest() {
            return Err("module unloaded".into());
        }
        self.m.set_status(ModStatus::Running);
        Ok(())
    }

    fn st_opt(&mut self) -> Option<HostStateGuard<'_>> {
        self.guest.as_mut().map(|g| g.st())
    }

    fn arm_new(&mut self) {
        let new: Vec<u32> = match self.st_opt() {
            Some(mut st) => std::mem::take(&mut st.new_actors),
            None => return,
        };
        for a_idx in new {
            self.m.dirty.mark(a_idx);
        }
    }

    fn sync_guest_bytes(&mut self) {
        if let Some(g) = self.guest.as_mut() {
            let gb = i64::try_from(g.memory_bytes()).unwrap_or(i64::MAX);
            if gb > 0 {
                let cur = self.m.account.guest();
                let delta = gb.saturating_sub(cur);
                if delta > 0 {
                    let u = self.m.budget.used.fetch_add(delta, Ordering::Relaxed) + delta;
                    self.m.budget.peak.fetch_max(u, Ordering::Relaxed);
                    self.m.account.add_guest(delta);
                }
            }
        }
    }

    async fn after_call(&mut self) {
        self.sync_guest_bytes();
        let (comps, cur_trig, already_reported) = match self.st_opt() {
            Some(mut st) => (
                st.take_completions(),
                st.cur_trigger_core.clone(),
                st.reported_decode_fail_this_call,
            ),
            None => return,
        };
        for (tok, status, data) in comps {
            let mut decoded_err: Option<String> = None;
            if status != STATUS_OK && status != STATUS_ONEWAY_OK {
                self.m.health.errors.fetch_add(1, Ordering::Relaxed);
                self.m.note_failure_now();
                let msg = if status == STATUS_CALL_ERR {
                    match CallError::from_bytes(&data) {
                        Ok(CallError::Decode(d)) => {
                            decoded_err = Some(d.clone());
                            CallError::Decode(d).to_string()
                        }
                        Ok(e) => e.to_string(),
                        Err(_) => String::from_utf8_lossy(&data).to_string(),
                    }
                } else {
                    String::from_utf8_lossy(&data).to_string()
                };
                *self.m.health.last_error.lock() = Some(msg);
            }
            let pending_opt = if tok != 0 {
                self.st_opt().and_then(|mut st| st.pending.remove(&tok))
            } else {
                None
            };
            if let Some(pending) = pending_opt {
                if let Some(ref detail) = decoded_err
                    && let Some(tc) = pending.trigger_core()
                {
                    if !already_reported {
                        self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
                    }
                    self.m.sys.record_decode_failure(tc, detail);
                }
                pending.finish(status_result(status, data).map(ReplyBody::V));
            } else if let Some(ref detail) = decoded_err
                && let Some(ref tc) = cur_trig
            {
                if !already_reported {
                    self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
                }
                self.m.sys.record_decode_failure(tc, detail);
            }
        }
        self.arm_new();
        if self.st_opt().is_some_and(|st| !st.outbound.is_empty()) {
            self.m.dirty.mark(REPLIES);
        }
    }

    async fn teardown(&mut self, crash: bool, reason: &str, remove_exported: bool) {
        if self.guest.is_none() {
            let mut live = self.m.live.lock();
            if let Some(g) = live.guest.take() {
                self.guest = Some(g);
                self.inst_scope = std::mem::replace(&mut live.inst_scope, 0);
                live.in_call = true;
            } else if live.inst_scope != 0 && self.inst_scope == 0 {
                self.inst_scope = std::mem::replace(&mut live.inst_scope, 0);
            }
        }
        if self.guest.is_some()
            && !crash
            && !self.guest_corrupted
            && !self.m.ctl.kill.load(Ordering::Acquire)
            && !self.m.ctl.stop.load(Ordering::Acquire)
        {
            let mut stop_buf = Vec::with_capacity(64);
            let was_restarted = self.m.restarted_in_place.load(Ordering::Acquire);
            if let Some(mut st) = self.st_opt() {
                st.set_in_stop(true);
                let (clock, clock_refusal) = st.compute_entry_clock(false);
                let budget = st.compute_wire_budget();
                let entry = funga_stroma::v2_wire::Entry {
                    header: funga_stroma::v2_wire::EntryHeader {
                        was_restarted,
                        clock,
                        clock_refusal,
                        budget,
                        slot_updates: Vec::new(),
                        window_updates: Vec::new(),
                        pattern_updates: Vec::new(),
                        send_places: Vec::new(),
                        timer_sync: None,
                    },
                    body: funga_stroma::v2_wire::EntryBody::Stop,
                };
                entry.encode_into(&mut stop_buf);
            }
            let _ = self.enter_and_apply(&stop_buf, EntryContext::Stop, || {}).await;
            if let Some(mut st) = self.st_opt() {
                st.set_in_stop(false);
                let comps = st.take_completions();
                for (tok, s, d) in comps {
                    if let Some(p) = st.pending.remove(&tok) {
                        p.finish(status_result(s, d).map(ReplyBody::V));
                    }
                }
            }
        }
        if let Some(g) = self.guest.take() {
            self.guest_corrupted = false;
            let inst_scope = std::mem::replace(&mut self.inst_scope, 0);
            teardown_guest_instance_sync(&self.m, Some(g), inst_scope, crash, reason, remove_exported);
        } else {
            self.guest_corrupted = false;
            let inst_scope = std::mem::replace(&mut self.inst_scope, 0);
            teardown_guest_instance_sync(&self.m, None, inst_scope, crash, reason, remove_exported);
        }
        let _ = self.checkin_guest();
    }

    async fn restart_requested(&mut self, reason: String) -> bool {
        self.m.set_status(ModStatus::Restarting);
        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
        self.m.health.requested_restarts.fetch_add(1, Ordering::Relaxed);
        self.teardown(false, &reason, false).await;
        if self.m.is_unloaded() {
            return false;
        }
        if self.m.ctl.stop.load(Ordering::SeqCst) {
            self.m.set_status(ModStatus::Stopped);
            return false;
        }
        self.m.ctl.kill.store(false, Ordering::SeqCst);
        self.m.clear_preempt_if_idle();
        self.m.restarted_in_place.store(true, Ordering::Release);
        match self.start().await {
            Ok(()) => true,
            Err(e) => {
                if !self.m.is_unloaded() {
                    self.m.set_status(ModStatus::Failed(e));
                }
                false
            }
        }
    }

    async fn restart_after_crash(&mut self, reason: String) -> bool {
        self.m.set_status(ModStatus::Restarting);
        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
        self.teardown(true, &reason, false).await;
        if self.m.is_unloaded() {
            return false;
        }
        self.finish_crash_restart_backoff(reason).await
    }

    async fn finish_crash_restart_backoff(&mut self, reason: String) -> bool {
        let pol = *self.m.restart.lock();
        self.crashes += 1;
        if self.crashes > pol.max {
            let why = format!("gave up after {} crashes: {reason}", self.crashes - 1);
            for e in self.m.exports.lock().iter() {
                e.set_status(Status::Failed(why.clone()));
                if let Some(Erased::Req(r)) = self.m.sys.erased(e) {
                    for env in r.try_recv_all() {
                        if let Some(reply) = env.reply {
                            reply(Err(CallError::Failed(why.clone())));
                        }
                    }
                }
            }
            self.m.set_status(ModStatus::Failed(why));
            return false;
        }
        self.m.set_status(ModStatus::Restarting);
        self.m.ctl.kill.store(false, Ordering::SeqCst);
        self.m.ctl.preempt.store(false, Ordering::SeqCst);
        let d = (pol.base * 2u32.saturating_pow(self.crashes - 1)).min(pol.max_delay);
        let mut sleep_fut = self.m.sys.rt.sleep(d);
        enum BackoffEnd {
            Elapsed,
            Control,
            Killed,
            Unloaded,
        }
        let outcome = std::future::poll_fn(|cx| {
            if self.m.is_unloaded() {
                return Poll::Ready(BackoffEnd::Unloaded);
            }
            if self.m.ctl.stop.load(Ordering::SeqCst) || !self.m.controls.lock().is_empty() {
                return Poll::Ready(BackoffEnd::Control);
            }
            if self.m.ctl.kill.load(Ordering::SeqCst) {
                return Poll::Ready(BackoffEnd::Killed);
            }
            if sleep_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(BackoffEnd::Elapsed);
            }
            if self.m.dirty.poll_next(cx).is_ready() {
                if self.m.is_unloaded() {
                    return Poll::Ready(BackoffEnd::Unloaded);
                }
                if !self.m.controls.lock().is_empty() || self.m.ctl.stop.load(Ordering::SeqCst) {
                    if !self.m.controls.lock().is_empty() {
                        self.m.dirty.mark(CONTROL);
                    }
                    return Poll::Ready(BackoffEnd::Control);
                }
                if self.m.ctl.kill.load(Ordering::SeqCst) {
                    return Poll::Ready(BackoffEnd::Killed);
                }
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        })
        .await;
        match outcome {
            BackoffEnd::Unloaded => false,
            BackoffEnd::Control => {
                if !self.m.controls.lock().is_empty() {
                    self.m.dirty.mark(CONTROL);
                }
                true
            }
            BackoffEnd::Killed => {
                self.m.set_status(ModStatus::Stopped);
                false
            }
            BackoffEnd::Elapsed => {
                self.m.restarted_in_place.store(true, Ordering::Release);
                match self.start().await {
                    Ok(()) => true,
                    Err(e) => {
                        if !self.m.is_unloaded() {
                            self.m.set_status(ModStatus::Failed(e));
                        }
                        false
                    }
                }
            }
        }
    }

    fn host_view(&self) -> Host {
        Host {
            sys: self.m.sys.clone(),
            grants: self.m.grants.clone(),
            budget: self.m.budget.clone(),
            broker: self.m.broker.clone(),
            registry: self.m.registry.clone(),
            log_drops: self.m.log_drops.clone(),
        }
    }

    fn mark_all_actors_dirty(&mut self) {
        let idxs: Vec<u32> = if let Some(st) = self.st_opt() {
            st.actors.values().filter(|a| a.alive).map(|a| a.idx).collect()
        } else {
            let mut live = self.m.live.lock();
            match live.guest.as_mut() {
                Some(g) => g.st().actors.values().filter(|a| a.alive).map(|a| a.idx).collect(),
                None => return,
            }
        };
        for idx in idxs {
            self.m.dirty.mark(idx);
        }
    }

    async fn execute_swap(
        &mut self,
        payload: SwapPayload,
        done: Arc<dyn Fn(Result<Duration, String>) + Send + Sync>,
    ) -> bool {
        let SwapPayload {
            factory,
            mut decl,
            imports,
            uses_plain_clock,
            wasm_sha256,
            wasm_bytes_for_inst,
        } = payload;
        let t0 = self.m.sys.rt.now();
        resolve_decl_for_module(&mut decl, &self.m.name);
        self.m.apply_load_overrides(&mut decl);
        self.teardown(false, "swapped", false).await;
        if self.m.is_unloaded() {
            done(Err("module unloaded".into()));
            return false;
        }
        let prev_decl = self.m.decl.read().clone();
        let prev_sha = self.m.wasm_sha256.read().clone();
        let prev_inst_bytes = self.m.wasm_bytes_for_inst.read().clone();
        let prev_factory = self.factory.clone();
        let prev_imports = self.imports.clone();
        let prev_plain_clock = self.m.uses_plain_clock.swap(uses_plain_clock, Ordering::AcqRel);
        let binding_map = self.m.import_binding_map();
        let host = self.host_view();
        if let Err(e) = self
            .m
            .grants
            .register_and_verify_ceilings_with_bindings(&self.m.name, &decl, &binding_map)
        {
            self.m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
            done(Err(e));
            return false;
        }
        if let Err(e) = host.create_exports(&self.m, &decl) {
            let _ = self
                .m
                .grants
                .register_and_verify_ceilings_with_bindings(&self.m.name, &prev_decl, &binding_map);
            self.m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
            done(Err(e));
            return false;
        }
        *self.m.decl.write() = (*decl).clone();
        *self.m.wasm_bytes_for_inst.write() = wasm_bytes_for_inst;
        self.factory = factory;
        self.imports = imports;
        self.m.sys.module_lifecycle_notify.notify();
        let missing = host.check_permissions(&self.m, &self.imports);
        if !missing.is_empty() {
            *self.m.wasm_sha256.write() = wasm_sha256;
            self.crashes = 0;
            if self.ever_ready {
                self.m.restarted_in_place.store(true, Ordering::Release);
            }
            self.m.set_status(ModStatus::WaitingForPermission(missing.clone()));
            for e in self.m.exports.lock().iter() {
                if !e.is_gone() {
                    e.set_status(Status::WaitingForPermission(missing.clone()));
                }
            }
            let took = Duration::from_nanos(self.m.sys.rt.now().0.saturating_sub(t0.0));
            self.m.last_swap_ns.store(took.as_nanos() as u64, Ordering::Relaxed);
            done(Ok(took));
            return false;
        }
        self.crashes = 0;
        if self.ever_ready {
            self.m.restarted_in_place.store(true, Ordering::Release);
        }
        let r = self.start().await;
        let took = Duration::from_nanos(self.m.sys.rt.now().0.saturating_sub(t0.0));
        match r {
            Ok(()) => {
                *self.m.wasm_sha256.write() = wasm_sha256;
                self.m.last_swap_ns.store(took.as_nanos() as u64, Ordering::Relaxed);
                done(Ok(took));
                true
            }
            Err(e) => {
                let _ =
                    self.m
                        .grants
                        .register_and_verify_ceilings_with_bindings(&self.m.name, &prev_decl, &binding_map);
                self.m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
                *self.m.decl.write() = prev_decl;
                *self.m.wasm_sha256.write() = prev_sha;
                *self.m.wasm_bytes_for_inst.write() = prev_inst_bytes;
                self.factory = prev_factory;
                self.imports = prev_imports;
                self.m.sys.module_lifecycle_notify.notify();
                if !self.m.is_unloaded() {
                    self.m.note_failure_now();
                    *self.m.health.last_error.lock() = Some(e.clone());
                    self.m.set_status(ModStatus::Failed(e.clone()));
                }
                done(Err(e));
                false
            }
        }
    }

    async fn handle_reclaim(&mut self) -> bool {
        self.teardown(false, "reclaimed", false).await;
        if self.m.is_unloaded() {
            let _ = self.checkin_guest();
            return false;
        }
        self.m.set_status(ModStatus::Reclaimed);
        let kind = self.m.restart.lock().reclaim;
        match kind {
            ReclaimRestart::StayStopped => self.wait_failed().await,
            ReclaimRestart::AsapWhenRoom => {
                loop {
                    if self.m.is_unloaded() || self.m.ctl.stop.load(Ordering::SeqCst) {
                        return false;
                    }
                    if !self.m.controls.lock().is_empty() {
                        return Box::pin(self.wait_until_required_permissions_restored(!self.ever_ready)).await;
                    }
                    if self.m.budget.under_pressure() {
                        self.m.sys.rt.sleep(Duration::from_millis(5)).await;
                        continue;
                    }
                    let host = self.host_view();
                    if !host.check_permissions(&self.m, &self.imports).is_empty() {
                        let mut gl = host.grants.notify.listener();
                        let mut ml = self.m.sys.module_lifecycle_notify.listener();
                        let v = host.grants.version.load(Ordering::SeqCst);
                        std::future::poll_fn(|cx| {
                            if host.grants.version.load(Ordering::SeqCst) != v
                                || self.m.is_unloaded()
                                || self.m.ctl.stop.load(Ordering::SeqCst)
                                || !self.m.controls.lock().is_empty()
                            {
                                return Poll::Ready(());
                            }
                            if gl.poll_changed(cx).is_ready() || ml.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                            while let Poll::Ready(x) = self.m.dirty.poll_next(cx) {
                                if x == CONTROL && !self.m.controls.lock().is_empty() {
                                    return Poll::Ready(());
                                }
                                if host.grants.version.load(Ordering::SeqCst) != v
                                    || self.m.is_unloaded()
                                    || self.m.ctl.stop.load(Ordering::SeqCst)
                                {
                                    return Poll::Ready(());
                                }
                            }
                            Poll::Pending
                        })
                        .await;
                        continue;
                    }
                    break;
                }
                if self.m.is_unloaded() || self.m.ctl.stop.load(Ordering::SeqCst) {
                    return false;
                }
                if self.ever_ready {
                    self.m.restarted_in_place.store(true, Ordering::Release);
                }
                if let Err(e) = self.start().await {
                    if self.m.is_unloaded() {
                        return false;
                    }
                    self.m.set_status(ModStatus::Failed(e));
                    return self.wait_failed().await;
                }
                true
            }
            ReclaimRestart::WhenNeeded => {
                let reqs: Vec<Arc<dyn ErasedReq>> = self
                    .m
                    .exports
                    .lock()
                    .iter()
                    .filter_map(|e| match self.m.sys.erased(e) {
                        Some(Erased::Req(r)) => Some(r),
                        _ => None,
                    })
                    .collect();
                let mut ls: Vec<_> = reqs.iter().map(|r| r.notifier().listener()).collect();
                loop {
                    if self.m.is_unloaded() {
                        return false;
                    }
                    if reqs.iter().any(|r| r.depth() > 0) {
                        break;
                    }
                    if self.m.ctl.stop.load(Ordering::SeqCst) {
                        break;
                    }
                    if !self.m.controls.lock().is_empty() {
                        break;
                    }
                    let w = std::future::poll_fn(|cx| {
                        if self.m.is_unloaded() || !self.m.controls.lock().is_empty() {
                            return Poll::Ready(());
                        }
                        for l in ls.iter_mut() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        while let Poll::Ready(x) = self.m.dirty.poll_next(cx) {
                            if x == CONTROL && !self.m.controls.lock().is_empty() {
                                return Poll::Ready(());
                            }
                            if reqs.iter().any(|r| r.depth() > 0) || self.m.is_unloaded() {
                                return Poll::Ready(());
                            }
                        }
                        Poll::Pending
                    });
                    w.await;
                    if self.m.is_unloaded() {
                        return false;
                    }
                    if !self.m.controls.lock().is_empty() {
                        break;
                    }
                }
                if self.m.is_unloaded() {
                    return false;
                }
                if !self.m.controls.lock().is_empty() {
                    self.m.dirty.mark(CONTROL);
                    return true;
                }
                if !self.host_view().check_permissions(&self.m, &self.imports).is_empty() {
                    return Box::pin(self.wait_until_required_permissions_restored(!self.ever_ready)).await;
                }
                if self.ever_ready {
                    self.m.restarted_in_place.store(true, Ordering::Release);
                }
                if let Err(e) = self.start().await {
                    if self.m.is_unloaded() {
                        return false;
                    }
                    self.m.set_status(ModStatus::Failed(e));
                    return self.wait_failed().await;
                }
                true
            }
        }
    }

    async fn wait_until_required_permissions_restored(&mut self, is_initial: bool) -> bool {
        let host = self.host_view();
        let initial_missing = host.check_permissions(&self.m, &self.imports);
        if initial_missing.is_empty() {
            if is_initial && let Err(e) = self.start().await {
                if self.m.is_unloaded() {
                    return false;
                }
                if self.m.ctl.kill.load(Ordering::SeqCst) && self.m.restart.lock().max == 0 {
                    self.m.set_status(ModStatus::Stopped);
                } else {
                    self.m.note_failure_now();
                    self.m.set_status(ModStatus::Failed(e.clone()));
                    *self.m.health.last_error.lock() = Some(e);
                }
                return self.wait_failed().await;
            }
            return !self.m.is_unloaded();
        }
        if !is_initial {
            self.teardown(false, "waiting for permission", false).await;
        }
        if self.m.is_unloaded() {
            return false;
        }
        loop {
            if self.m.is_unloaded() {
                return false;
            }
            if self.m.ctl.kill.load(Ordering::SeqCst) {
                self.m.health.kills.fetch_add(1, Ordering::Relaxed);
                if self.m.restart.lock().max == 0 {
                    self.m.set_status(ModStatus::Stopped);
                    return self.wait_failed().await;
                }
                self.m.ctl.kill.store(false, Ordering::SeqCst);
            }
            if self.m.ctl.stop.load(Ordering::SeqCst) {
                if !self.m.is_unloaded() {
                    self.m.set_status(ModStatus::Stopped);
                }
                return false;
            }
            while let Some(c) = self.m.pop_control() {
                match c {
                    Control::Restart(_why) => {
                        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
                        self.m.health.requested_restarts.fetch_add(1, Ordering::Relaxed);
                        self.crashes = 0;
                        if self.ever_ready {
                            self.m.restarted_in_place.store(true, Ordering::Release);
                        }
                    }
                    Control::RestartAfterDirectKill(_why) => {
                        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
                    }
                    Control::Reclaim => {
                        return self.handle_reclaim().await;
                    }
                    Control::Swap(payload, done) => {
                        if self.execute_swap(payload, done).await {
                            return true;
                        }
                        if self.m.is_unloaded() {
                            return false;
                        }
                        if matches!(self.m.status(), ModStatus::Failed(_)) {
                            return self.wait_failed().await;
                        }
                    }
                }
            }
            let missing = host.check_permissions(&self.m, &self.imports);
            if missing.is_empty() {
                break;
            }
            self.m.set_status(ModStatus::WaitingForPermission(missing.clone()));
            for e in self.m.exports.lock().iter() {
                if !e.is_gone() {
                    e.set_status(Status::WaitingForPermission(missing.clone()));
                }
            }
            let mut gl = host.grants.notify.listener();
            let mut ml = self.m.sys.module_lifecycle_notify.listener();
            let v = host.grants.version.load(Ordering::SeqCst);
            std::future::poll_fn(|cx| {
                if host.grants.version.load(Ordering::SeqCst) != v
                    || self.m.is_unloaded()
                    || self.m.ctl.stop.load(Ordering::SeqCst)
                    || self.m.ctl.kill.load(Ordering::SeqCst)
                    || !self.m.controls.lock().is_empty()
                {
                    return Poll::Ready(());
                }
                if gl.poll_changed(cx).is_ready() || ml.poll_changed(cx).is_ready() {
                    return Poll::Ready(());
                }
                while let Poll::Ready(x) = self.m.dirty.poll_next(cx) {
                    if x == CONTROL && !self.m.controls.lock().is_empty() {
                        return Poll::Ready(());
                    }
                    if host.grants.version.load(Ordering::SeqCst) != v
                        || self.m.is_unloaded()
                        || self.m.ctl.stop.load(Ordering::SeqCst)
                        || self.m.ctl.kill.load(Ordering::SeqCst)
                    {
                        return Poll::Ready(());
                    }
                }
                Poll::Pending
            })
            .await;
        }
        if self.m.is_unloaded() || self.m.ctl.stop.load(Ordering::SeqCst) {
            return false;
        }
        if self.ever_ready {
            self.m.restarted_in_place.store(true, Ordering::Release);
        }
        match self.start().await {
            Ok(()) => true,
            Err(e) => {
                if !self.m.is_unloaded() {
                    self.m.note_failure_now();
                    *self.m.health.last_error.lock() = Some(e.clone());
                    self.m.set_status(ModStatus::Failed(e));
                }
                self.wait_failed().await
            }
        }
    }

    pub async fn run(mut self) {
        let mut grants_listener = self.m.grants.notify.listener_from(0);
        let mut mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener_from(0);
        let cur_gv0 = self.m.grants.version.load(Ordering::SeqCst);
        let mut seen_grants_ver = self.st_opt().map_or(cur_gv0, |st| st.seen_grants_ver);
        loop {
            if self.m.is_unloaded() {
                let _ = self.checkin_guest();
                return;
            }
            let cur_gv = self.m.grants.version.load(Ordering::SeqCst);
            if cur_gv != seen_grants_ver && matches!(self.m.status(), ModStatus::Running) {
                seen_grants_ver = cur_gv;
                if !self.host_view().check_permissions(&self.m, &self.imports).is_empty() {
                    if !self.wait_until_required_permissions_restored(false).await {
                        let _ = self.checkin_guest();
                        return;
                    }
                    grants_listener = self.m.grants.notify.listener();
                    mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener();
                    seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                    continue;
                }
                self.mark_all_actors_dirty();
            }
            let mut slept = false;
            let next = std::future::poll_fn(|cx| {
                if self.m.is_unloaded() {
                    self.m.driver_parked.store(false, Ordering::Release);
                    return Poll::Ready(CONTROL);
                }
                let gl_ready = grants_listener.poll_changed(cx).is_ready();
                let ml_ready = mod_lifecycle_listener.poll_changed(cx).is_ready();
                if self.m.grants.version.load(Ordering::SeqCst) != seen_grants_ver || gl_ready || ml_ready {
                    self.m.driver_parked.store(false, Ordering::Release);
                    return Poll::Ready(GRANTS_CHANGED);
                }
                let p = self.m.dirty.poll_next(cx);
                if p.is_pending() {
                    slept = true;
                    self.m.driver_parked.store(true, Ordering::Release);
                } else {
                    self.m.driver_parked.store(false, Ordering::Release);
                }
                p
            })
            .await;
            if self.m.is_unloaded() {
                let _ = self.checkin_guest();
                return;
            }
            if next == GRANTS_CHANGED {
                seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                if matches!(self.m.status(), ModStatus::Running) {
                    if !self.host_view().check_permissions(&self.m, &self.imports).is_empty() {
                        if !self.wait_until_required_permissions_restored(false).await {
                            let _ = self.checkin_guest();
                            return;
                        }
                        grants_listener = self.m.grants.notify.listener();
                        mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener();
                        seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                    } else {
                        self.mark_all_actors_dirty();
                    }
                }
                continue;
            }
            if next == CONTROL {
                let c = self.m.pop_control();
                match c {
                    None => {}
                    Some(Control::Restart(why)) => {
                        if !self.host_view().check_permissions(&self.m, &self.imports).is_empty() {
                            self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
                            self.m.health.requested_restarts.fetch_add(1, Ordering::Relaxed);
                            self.crashes = 0;
                            if !self.wait_until_required_permissions_restored(!self.ever_ready).await {
                                let _ = self.checkin_guest();
                                return;
                            }
                            grants_listener = self.m.grants.notify.listener();
                            mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener();
                            seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                        } else if !self.restart_requested(why).await && !self.wait_failed().await {
                            return;
                        }
                    }
                    Some(Control::RestartAfterDirectKill(why)) => {
                        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
                        if !self.finish_crash_restart_backoff(why).await && !self.wait_failed().await {
                            return;
                        }
                    }
                    Some(Control::Reclaim) => {
                        if !self.handle_reclaim().await {
                            return;
                        }
                        grants_listener = self.m.grants.notify.listener();
                        mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener();
                        seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                    }
                    Some(Control::Swap(payload, done)) => {
                        if !self.execute_swap(payload, done).await {
                            if self.m.is_unloaded() {
                                return;
                            }
                            if matches!(self.m.status(), ModStatus::WaitingForPermission(_)) {
                                if !self.wait_until_required_permissions_restored(!self.ever_ready).await {
                                    let _ = self.checkin_guest();
                                    return;
                                }
                            } else if !self.wait_failed().await {
                                return;
                            }
                        }
                        grants_listener = self.m.grants.notify.listener();
                        mod_lifecycle_listener = self.m.sys.module_lifecycle_notify.listener();
                        seen_grants_ver = self.m.grants.version.load(Ordering::SeqCst);
                    }
                }
                continue;
            }
            if self.m.ctl.pause.load(Ordering::SeqCst) {
                self.m.dirty.mark(next);
                self.m.sys.rt.sleep(Duration::from_millis(2)).await;
                continue;
            }
            match self.checkout_guest() {
                Checkout::Unloaded => return,
                Checkout::NoGuest => continue,
                Checkout::Ready => {
                    if slept && let Some(g) = self.guest.as_mut() {
                        g.on_wake();
                    }
                }
            }
            self.trap_counted_in_call = false;
            let r = if next == REPLIES {
                self.process_replies().await
            } else {
                self.process_actor(next).await
            };
            if self.m.is_unloaded() {
                if r.is_err()
                    && let Some(p) = self.st_opt().and_then(|mut s| {
                        let tok = s.run_token;
                        s.pending.remove(&tok)
                    })
                {
                    p.finish(Err(CallError::Crashed("interrupted by host".into())));
                }
                let _ = self.checkin_guest();
                return;
            }
            if let Some(halted) = self.st_opt().and_then(|mut st| st.take_halted_failed()) {
                self.m.note_failure_now();
                self.teardown(false, &halted, false).await;
                if self.m.is_unloaded() {
                    let _ = self.checkin_guest();
                    return;
                }
                self.m.fail_exports_and_drain(&halted);
                *self.m.health.last_error.lock() = Some(halted.clone());
                self.m.set_status(ModStatus::Failed(halted));
                if !self.wait_failed().await {
                    return;
                }
                continue;
            }
            if let Err(e) = r {
                self.guest_corrupted = true;
                self.m.note_failure_now();
                let (was_preempt, queued) = {
                    let q = self.m.controls.lock();
                    let p = self.m.ctl.preempt.load(Ordering::SeqCst);
                    let has_q = !q.is_empty();
                    if !has_q && !self.m.ctl.stop.load(Ordering::SeqCst) {
                        self.m.ctl.preempt.store(false, Ordering::SeqCst);
                    }
                    (p, has_q)
                };
                if was_preempt || self.m.ctl.stop.load(Ordering::SeqCst) {
                    if let Some(p) = self.st_opt().and_then(|mut s| {
                        let tok = s.run_token;
                        s.pending.remove(&tok)
                    }) {
                        p.finish(Err(CallError::Crashed("interrupted by host".into())));
                    }
                    if self.checkin_guest() {
                        return;
                    }
                    if !queued && !self.m.ctl.stop.load(Ordering::SeqCst) {
                        if !self
                            .restart_after_crash("interrupted with no control pending".into())
                            .await
                            && !self.wait_failed().await
                        {
                            return;
                        }
                    } else {
                        self.m.dirty.mark(CONTROL);
                    }
                    continue;
                }
                let full_why = e.to_string();
                {
                    let mut trace = self.m.health.last_crash_trace.lock();
                    if trace.is_none() {
                        *trace = Some(full_why.clone());
                    }
                }
                if self.m.health.last_error.lock().is_none() {
                    *self.m.health.last_error.lock() = Some(full_why);
                }
                let sanitized = sanitize_guest_err(&e);
                let is_limit = matches!(e, GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_))
                    || matches!(e, GuestErr::Interrupted(ref s) if s.contains("built-in time limit"));
                if matches!(
                    e,
                    GuestErr::Interrupted(_) | GuestErr::FuelExhausted(_) | GuestErr::WallTimeout(_)
                ) {
                    self.m.health.kills.fetch_add(1, Ordering::Relaxed);
                    if is_limit {
                        self.m.health.limit_kills.fetch_add(1, Ordering::Relaxed);
                        if !self.m.restart.lock().restart_on_limit {
                            self.teardown(true, &sanitized, false).await;
                            self.m.clear_urgent_stop();
                            if !self.m.is_unloaded() {
                                self.m.fail_exports_and_drain(&sanitized);
                                self.m.set_status(ModStatus::Failed(sanitized));
                            }
                            if !self.wait_failed().await {
                                return;
                            }
                            continue;
                        }
                    }
                    if self.m.ctl.kill.load(Ordering::SeqCst) && self.m.restart.lock().max == 0 {
                        self.teardown(true, &sanitized, false).await;
                        self.m.clear_urgent_stop();
                        if !self.m.is_unloaded() {
                            self.m.set_status(ModStatus::Stopped);
                        }
                        if !self.wait_failed().await {
                            return;
                        }
                        continue;
                    }
                } else if !std::mem::replace(&mut self.trap_counted_in_call, false) {
                    self.m.count_trap();
                }
                self.m.clear_urgent_stop();
                if !self.restart_after_crash(sanitized).await && !self.wait_failed().await {
                    return;
                }
                continue;
            }
            if self.checkin_guest() {
                return;
            }
            if self.m.sys.rt.is_single_threaded() && !self.m.sys.rt.is_virtual_clock() && !self.m.dirty.is_empty() {
                let mut yielded = false;
                std::future::poll_fn(|cx| {
                    if yielded {
                        Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
            }
        }
    }

    async fn wait_failed(&mut self) -> bool {
        loop {
            if self.m.is_unloaded() {
                return false;
            }
            if self.m.controls.lock().is_empty() {
                let next = std::future::poll_fn(|cx| {
                    if self.m.is_unloaded() {
                        return Poll::Ready(CONTROL);
                    }
                    self.m.dirty.poll_next(cx)
                })
                .await;
                if self.m.is_unloaded() {
                    return false;
                }
                if next != CONTROL && self.m.controls.lock().is_empty() {
                    continue;
                }
            }
            let c = self.m.pop_control();
            match c {
                Some(Control::Restart(_)) => {
                    self.crashes = 0;
                    if !self.host_view().check_permissions(&self.m, &self.imports).is_empty() {
                        self.m.health.restarts.fetch_add(1, Ordering::Relaxed);
                        self.m.health.requested_restarts.fetch_add(1, Ordering::Relaxed);
                        return Box::pin(self.wait_until_required_permissions_restored(!self.ever_ready)).await;
                    }
                    if self.ever_ready {
                        self.m.restarted_in_place.store(true, Ordering::Release);
                    }
                    match self.start().await {
                        Ok(()) => return true,
                        Err(e) => {
                            if self.m.is_unloaded() {
                                return false;
                            }
                            if !self.ever_ready {
                                self.m
                                    .set_ending(funga_stroma_core::ActorEnding::NeverStarted(e.clone()));
                            }
                            self.m.set_status(ModStatus::Failed(e));
                        }
                    }
                }
                Some(Control::Swap(payload, done)) => {
                    self.m.controls.lock().push_front(Control::Swap(payload, done));
                    self.m.dirty.mark(CONTROL);
                    return true;
                }
                _ => {}
            }
        }
    }

    async fn process_replies(&mut self) -> Result<(), GuestErr> {
        struct ReplyChargeGuard {
            m: Arc<ModShared>,
            bytes: i64,
        }
        impl Drop for ReplyChargeGuard {
            fn drop(&mut self) {
                if self.bytes > 0 {
                    self.m.budget.release(&self.m, self.bytes);
                }
            }
        }

        let w = actor_waker(&self.m.dirty, REPLIES);
        let Some(mut ids) = self
            .st_opt()
            .map(|st| st.outbound.keys().copied().collect::<Vec<u64>>())
        else {
            return Ok(());
        };
        ids.sort_unstable();

        let mut ready: std::collections::VecDeque<(Option<u32>, funga_stroma::v2_wire::AsyncReply, ReplyChargeGuard)> =
            std::collections::VecDeque::new();
        {
            let mut cx = Context::from_waker(&w);
            for id in ids {
                let Some(g) = self.guest.as_mut() else { return Ok(()) };
                let mut st = g.st();
                enum OutDone {
                    Call(u64, Result<funga_stroma_core::Bytes, CallError>, Option<u32>),
                    Sleep(u64, Option<u32>),
                }
                let done = match st.outbound.get_mut(&id) {
                    Some(OutEntry::Immediate { owner_actor, .. }) => {
                        let owner = *owner_actor;
                        if let Some((OutEntry::Immediate { reply, .. }, ch)) = st.take_outbound_transfer_charge(id) {
                            ready.push_back((
                                owner,
                                reply,
                                ReplyChargeGuard {
                                    m: self.m.clone(),
                                    bytes: ch,
                                },
                            ));
                        }
                        None
                    }
                    Some(OutEntry::Call {
                        rx,
                        deadline,
                        owner_actor,
                        ..
                    }) => {
                        let owner = *owner_actor;
                        match std::pin::Pin::new(&mut *rx).poll(&mut cx) {
                            Poll::Ready(r) => Some(OutDone::Call(id, r, owner)),
                            Poll::Pending => {
                                if let Some(dl) = deadline.as_mut()
                                    && dl.as_mut().poll(&mut cx).is_ready()
                                {
                                    // Too late, unless the answer has come this moment.
                                    let late = if funga_stroma_core::chan::request::Awaited::expire(rx) {
                                        Poll::Pending
                                    } else {
                                        std::pin::Pin::new(rx).poll(&mut cx)
                                    };
                                    let r = match late {
                                        Poll::Ready(r) => r,
                                        Poll::Pending => Err(CallError::Deadline),
                                    };
                                    Some(OutDone::Call(id, r, owner))
                                } else {
                                    None
                                }
                            }
                        }
                    }
                    Some(OutEntry::Sleep { fut, owner_actor, .. }) => {
                        let owner = *owner_actor;
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(()) => Some(OutDone::Sleep(id, owner)),
                            Poll::Pending => None,
                        }
                    }
                    None => None,
                };
                match done {
                    Some(OutDone::Call(cid, res, owner)) => {
                        let (_, req_ch) = st.take_outbound_transfer_charge(cid).unwrap_or((
                            OutEntry::Immediate {
                                reply: funga_stroma::v2_wire::AsyncReply::Call {
                                    call_id: cid,
                                    status: STATUS_OK,
                                    payload: Vec::new(),
                                },
                                owner_actor: owner,
                                charge: 0,
                            },
                            0,
                        ));
                        let req_guard = ReplyChargeGuard {
                            m: self.m.clone(),
                            bytes: req_ch,
                        };
                        let (rep, rep_guard) = match res {
                            Ok(b) => {
                                let payload = b.to_vec();
                                let extra = (payload.capacity() as i64).saturating_sub(req_guard.bytes);
                                if extra > 0 && self.m.budget.reserve(&self.m, extra).is_err() {
                                    self.m.account.inc_refused();
                                    drop(req_guard);
                                    (
                                        funga_stroma::v2_wire::AsyncReply::Call {
                                            call_id: cid,
                                            status: STATUS_CALL_ERR,
                                            payload: CallError::OutOfMemory.to_bytes(),
                                        },
                                        ReplyChargeGuard {
                                            m: self.m.clone(),
                                            bytes: 0,
                                        },
                                    )
                                } else {
                                    let held = if extra > 0 {
                                        let total = req_guard.bytes + extra;
                                        std::mem::forget(req_guard);
                                        ReplyChargeGuard {
                                            m: self.m.clone(),
                                            bytes: total,
                                        }
                                    } else {
                                        req_guard
                                    };
                                    (
                                        funga_stroma::v2_wire::AsyncReply::Call {
                                            call_id: cid,
                                            status: STATUS_OK,
                                            payload,
                                        },
                                        held,
                                    )
                                }
                            }
                            Err(ce) => {
                                drop(req_guard);
                                (
                                    funga_stroma::v2_wire::AsyncReply::Call {
                                        call_id: cid,
                                        status: STATUS_CALL_ERR,
                                        payload: ce.to_bytes(),
                                    },
                                    ReplyChargeGuard {
                                        m: self.m.clone(),
                                        bytes: 0,
                                    },
                                )
                            }
                        };
                        ready.push_back((owner, rep, rep_guard));
                    }
                    Some(OutDone::Sleep(cid, owner)) => {
                        st.remove_outbound(cid);
                        self.m.health.timers_fired.fetch_add(1, Ordering::Relaxed);
                        ready.push_back((
                            owner,
                            funga_stroma::v2_wire::AsyncReply::Call {
                                call_id: cid,
                                status: STATUS_OK,
                                payload: Vec::new(),
                            },
                            ReplyChargeGuard {
                                m: self.m.clone(),
                                bytes: 0,
                            },
                        ));
                    }
                    None => {}
                }
            }
        }

        // Deliver each ready reply batch grouped by `owner_actor` so active-turn send places
        // and `ModuleAwaitResume` / `ModuleAwaitSuspend` hooks align 1-for-1.
        while let Some((owner_actor, first_rep, first_guard)) = ready.pop_front() {
            let mut batch_replies = vec![first_rep];
            let mut batch_guards = vec![first_guard];
            while ready
                .front()
                .is_some_and(|(next_owner, _, _)| *next_owner == owner_actor)
            {
                if let Some((_, next_rep, next_guard)) = ready.pop_front() {
                    batch_replies.push(next_rep);
                    batch_guards.push(next_guard);
                }
            }

            // Await-point crash injection: fire `ModuleAwaitResume` before delivering reply.
            self.await_index = self.await_index.saturating_add(1);
            if let funga_stroma_core::CrashAction::Crash(reason) = self.m.sys.rt.on_await_point(
                &self.m.name,
                u64::from(owner_actor.unwrap_or(0)),
                self.await_index,
                funga_stroma_core::AwaitPointKind::ModuleAwaitResume,
                "",
            ) {
                if let Some(mut st) = self.st_opt() {
                    st.abort_all_txns();
                }
                return Err(GuestErr::Trap(format!("injected await-point crash: {reason}")));
            }

            let outbound_before: HashSet<u64> = self
                .st_opt()
                .map(|st| st.outbound.keys().copied().collect())
                .unwrap_or_default();

            self.entry_buf.clear();
            {
                let Some(g) = self.guest.as_mut() else { return Ok(()) };
                let mut st = g.st();
                st.cur_actor = owner_actor;
                st.cur_trigger_core = None;
                let slot_updates = st.collect_dirty_slot_updates();
                let mut window_updates = Vec::new();
                let mut pattern_updates = Vec::new();
                if let Some(aid) = owner_actor
                    && let Some(ga) = st.actor_by_idx(aid)
                {
                    let wins = ga.windows.clone();
                    let pats = ga.patterns.clone();
                    for (wid, _) in wins {
                        if let Some(wu) = st.eval_window_update(wid, false) {
                            window_updates.push(wu);
                        }
                    }
                    for (pid, _) in pats {
                        if let Some(pu) = st.eval_pattern_update(pid, false) {
                            pattern_updates.push(pu);
                        }
                    }
                }
                let send_places = st.reserve_entry_send_places(owner_actor);
                let (clock, clock_refusal) = st.compute_entry_clock_for_turn(owner_actor, true);
                let budget = st.compute_wire_budget();
                let cancelled_actors = std::mem::take(&mut st.pending_cancelled_actors);
                let entry = funga_stroma::v2_wire::Entry {
                    header: funga_stroma::v2_wire::EntryHeader {
                        was_restarted: self.m.restarted_in_place.load(Ordering::Acquire),
                        clock,
                        clock_refusal,
                        budget,
                        slot_updates,
                        window_updates,
                        pattern_updates,
                        send_places,
                        timer_sync: self.m.take_timer_sync(),
                    },
                    body: funga_stroma::v2_wire::EntryBody::DeliverReplies(
                        funga_stroma::v2_wire::DeliverRepliesEntry {
                            replies: batch_replies,
                            cancelled_actors,
                        },
                    ),
                };
                entry.encode_into(&mut self.entry_buf);
            }

            self.m.boundary.calls_in.fetch_add(1, Ordering::Relaxed);
            let buf = std::mem::take(&mut self.entry_buf);
            let call_res = self
                .enter_and_apply(&buf, EntryContext::DeliverReplies { owner_actor }, move || {
                    drop(batch_guards)
                })
                .await;
            self.entry_buf = if buf.capacity() > funga_stroma::v2_wire::MAX_RETAINED_WIRE_CAP {
                Vec::new()
            } else {
                buf
            };
            if let Some(mut st) = self.st_opt() {
                st.cur_actor = None;
            }
            if let Err(e) = call_res {
                let sanitized = sanitize_guest_err(&e);
                let (tail, to_finish) = if let Some(mut st) = self.st_opt() {
                    st.abort_all_txns();
                    let mut fin = Vec::new();
                    if let Some(aid) = owner_actor {
                        let pend_toks: Vec<u64> = st
                            .pending
                            .iter()
                            .filter_map(|(&tok, p)| (p.owner_actor() == Some(aid)).then_some(tok))
                            .collect();
                        for tok in pend_toks {
                            if let Some(p) = st.pending.remove(&tok) {
                                fin.push(p);
                            }
                        }
                    }
                    let tail = st.logs.iter().rev().take(3).cloned().collect::<Vec<_>>().join(" | ");
                    (tail, fin)
                } else {
                    (String::new(), Vec::new())
                };
                let full_trace = if tail.is_empty() {
                    e.to_string()
                } else {
                    format!("{e}; guest log: {tail}")
                };
                *self.m.health.last_crash_trace.lock() = Some(full_trace.clone());
                *self.m.health.last_error.lock() = Some(full_trace);
                if !matches!(e, GuestErr::Interrupted(_))
                    && !self.m.ctl.preempt.load(Ordering::SeqCst)
                    && !self.m.ctl.stop.load(Ordering::SeqCst)
                {
                    self.m.count_trap();
                    self.trap_counted_in_call = true;
                }
                for p in to_finish {
                    p.finish(Err(CallError::Crashed(sanitized.clone())));
                }
                return Err(e);
            }

            self.after_call().await;
            if let Some(aid) = owner_actor
                && self.st_opt().is_some_and(|st| {
                    !st.pending_turns.contains_key(&aid) && !st.outbound.values().any(|e| e.owner_actor() == Some(aid))
                })
            {
                self.m.dirty.mark(aid);
            }

            // If resuming this async task armed a new `.await` suspension, fire `ModuleAwaitSuspend`.
            let armed_new_wait = self.st_opt().is_some_and(|st| {
                st.outbound
                    .iter()
                    .any(|(cid, e)| e.owner_actor() == owner_actor && !outbound_before.contains(cid))
            });
            if armed_new_wait {
                self.await_index = self.await_index.saturating_add(1);
                if let funga_stroma_core::CrashAction::Crash(reason) = self.m.sys.rt.on_await_point(
                    &self.m.name,
                    u64::from(owner_actor.unwrap_or(0)),
                    self.await_index,
                    funga_stroma_core::AwaitPointKind::ModuleAwaitSuspend,
                    "",
                ) {
                    if let Some(mut st) = self.st_opt() {
                        st.abort_all_txns();
                    }
                    return Err(GuestErr::Trap(format!("injected await-point crash: {reason}")));
                }
            }

            if self.st_opt().is_some_and(|st| st.halted_failed.is_some()) {
                break;
            }
        }
        Ok(())
    }

    fn rebind_actor_imports(&mut self, a_idx: u32, cx: &mut Context<'_>) {
        let acct = self.m.account.clone();
        let Some(mut st) = self.st_opt() else { return };
        let (trig_handles, dep_handles): (Vec<u32>, Vec<u32>) = {
            let Some(ga) = st.actor_by_idx_mut(a_idx) else { return };
            let mut th = Vec::new();
            match &mut ga.trig {
                Trig::State { handle, rebirth, .. } | Trig::Event { handle, rebirth, .. } => {
                    if let Some(rb) = rebirth.as_mut() {
                        let _ = rb.poll_changed(cx);
                    }
                    th.push(*handle);
                }
                Trig::MultiState(ws) => {
                    for w in ws.iter_mut() {
                        if let WatchTrig::State { handle, rebirth, .. } = w {
                            if let Some(rb) = rebirth.as_mut() {
                                let _ = rb.poll_changed(cx);
                            }
                            th.push(*handle);
                        }
                    }
                }
                Trig::Group { members, .. } => {
                    for m in members.iter_mut() {
                        match m {
                            GroupMemberTrig::Event { handle, rebirth, .. }
                            | GroupMemberTrig::State { handle, rebirth, .. } => {
                                if let Some(rb) = rebirth.as_mut() {
                                    let _ = rb.poll_changed(cx);
                                }
                                th.push(*handle);
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
            let mut dh = Vec::new();
            for d in ga.deps.iter_mut() {
                if d.optional {
                    continue;
                }
                if let Some(rb) = d.rebirth.as_mut() {
                    let _ = rb.poll_changed(cx);
                }
                dh.push(d.handle);
            }
            (th, dh)
        };
        for h in trig_handles.iter().copied().chain(dep_handles.iter().copied()) {
            let _ = st.try_rebind_handle(h);
        }
        let mut updates: HashMap<u32, (u64, Erased)> = HashMap::new();
        for h in trig_handles.into_iter().chain(dep_handles) {
            if let Some(hd) = st.handle(h) {
                updates.insert(h, (hd.core.id, hd.erased.clone()));
            }
        }
        let Some(ga) = st.actor_by_idx_mut(a_idx) else { return };
        match &mut ga.trig {
            Trig::State {
                handle,
                core_id,
                s,
                seen,
                listener,
                ..
            } => {
                if let Some((new_id, Erased::State(new_s))) = updates.get(handle)
                    && *new_id != *core_id
                {
                    *core_id = *new_id;
                    *s = new_s.clone();
                    *seen = 0;
                    *listener = new_s.notifier().listener_from(0);
                }
            }
            Trig::MultiState(ws) => {
                for w in ws.iter_mut() {
                    if let WatchTrig::State {
                        handle,
                        core_id,
                        s,
                        seen,
                        listener,
                        ..
                    } = w
                        && let Some((new_id, Erased::State(new_s))) = updates.get(handle)
                        && *new_id != *core_id
                    {
                        *core_id = *new_id;
                        *s = new_s.clone();
                        *seen = 0;
                        *listener = new_s.notifier().listener_from(0);
                    }
                }
            }
            Trig::Event {
                handle,
                core_id,
                sub,
                listener,
                ..
            } => {
                if let Some((new_id, Erased::Event(new_e))) = updates.get(handle)
                    && *new_id != *core_id
                {
                    let new_sub = new_e.subscribe(
                        256,
                        funga_stroma_core::chan::event::EventOverload::DropOldest,
                        Some(acct.clone()),
                        funga_stroma_core::account::cost::EVENT_ITEM as usize,
                    );
                    *listener = new_sub.notifier().listener_from(0);
                    *sub = new_sub;
                    *core_id = *new_id;
                }
            }
            Trig::Group { members, order_seq } => {
                for m in members.iter_mut() {
                    match m {
                        GroupMemberTrig::Event {
                            handle,
                            core_id,
                            sub,
                            listener,
                            ..
                        } => {
                            if let Some((new_id, Erased::Event(new_e))) = updates.get(handle)
                                && *new_id != *core_id
                            {
                                let new_sub = new_e.subscribe(
                                    256,
                                    funga_stroma_core::chan::event::EventOverload::DropOldest,
                                    Some(acct.clone()),
                                    funga_stroma_core::account::cost::EVENT_ITEM as usize,
                                );
                                new_sub.attach_order_seq(order_seq.clone());
                                *listener = new_sub.notifier().listener_from(0);
                                *sub = new_sub;
                                *core_id = *new_id;
                            }
                        }
                        GroupMemberTrig::State {
                            handle,
                            core_id,
                            s,
                            seen,
                            listener,
                            ..
                        } => {
                            if let Some((new_id, Erased::State(new_s))) = updates.get(handle)
                                && *new_id != *core_id
                            {
                                *core_id = *new_id;
                                *listener = new_s.notifier().listener_from(0);
                                *s = OrderSeqWatcherGuard::new(new_s.clone());
                                *seen = 0;
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        let mut stale_dep_listeners = Vec::new();
        for d in ga.deps.iter_mut() {
            if !d.optional
                && let Some((new_id, _)) = updates.get(&d.handle)
                && *new_id != d.core_id
            {
                d.core_id = *new_id;
                d.seen = 0;
                stale_dep_listeners.push(d.handle);
            }
        }
        for h in stale_dep_listeners {
            ga.dep_listeners.remove(&h);
        }
    }

    fn sync_actor_optional_bindings(&mut self, a_idx: u32, cx: &mut Context<'_>) {
        let mod_name = self.m.name.clone();
        let mid = self.m.id;
        let grants = self.m.grants.clone();
        let sys = self.m.sys.clone();
        let mod_scope = self.m.scope;
        let has_state_grant = |kind: &str, key_bytes: &[u8]| -> bool {
            if kind.is_empty() {
                return false;
            }
            if kind.split_once('/').is_some_and(|(p, _)| p == mod_name)
                && !RESERVED_SHARED_PREFIXES
                    .iter()
                    .any(|&rp| kind.starts_with(&format!("{rp}/")))
            {
                return true;
            }
            if sys
                .lookup(kind, key_bytes)
                .is_some_and(|c| c.module() == Some(mid) && !c.placeholder.load(Ordering::SeqCst))
            {
                return true;
            }
            grants.is_granted_key(&mod_name, kind, key_bytes, Dir::Read)
        };
        let has_family_grant = |kind: &str| -> bool {
            if kind.is_empty() {
                return false;
            }
            if kind.split_once('/').is_some_and(|(p, _)| p == mod_name)
                && !RESERVED_SHARED_PREFIXES
                    .iter()
                    .any(|&rp| kind.starts_with(&format!("{rp}/")))
            {
                return true;
            }
            grants.has_any_key_grant(&mod_name, kind, Dir::Read)
        };
        let Some(mut st) = self.st_opt() else { return };

        // Pre-compute current window fingerprints & pattern instance sets for `a_idx` without holding `&mut GActor`.
        let (win_ids, pat_ids): (Vec<u32>, Vec<u32>) = match st.actor_by_idx(a_idx) {
            Some(ga) => {
                let mut wids = Vec::new();
                let mut pids = Vec::new();
                match &ga.trig {
                    Trig::MultiState(ws) => {
                        for w in ws {
                            match w {
                                WatchTrig::Window { window_id, .. } => wids.push(*window_id),
                                WatchTrig::Pattern { pattern_id, .. } => pids.push(*pattern_id),
                                _ => {}
                            }
                        }
                    }
                    Trig::Group { members, .. } => {
                        for m in members {
                            match m {
                                GroupMemberTrig::Window { window_id, .. } => wids.push(*window_id),
                                GroupMemberTrig::Pattern { pattern_id, .. } => {
                                    pids.push(*pattern_id);
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
                (wids, pids)
            }
            None => return,
        };
        let mut win_fps = HashMap::new();
        for wid in win_ids {
            let (fl, sl, replaced) = st.window_listeners(wid);
            win_fps.insert(wid, (st.peek_window_fingerprint(wid), fl, sl, replaced));
        }
        let mut pat_insts: HashMap<u32, Vec<String>> = HashMap::new();
        for pid in pat_ids {
            pat_insts.insert(pid, st.peek_pattern_instances(pid));
        }

        let mut resync_handles: Vec<u32> = Vec::new();
        let Some(ga) = st.actor_by_idx_mut(a_idx) else { return };
        match &mut ga.trig {
            Trig::MultiState(ws) => {
                for w in ws.iter_mut() {
                    match w {
                        WatchTrig::OptState {
                            handle,
                            kind,
                            key_bytes,
                            core_id,
                            s,
                            listener,
                            rebirth,
                            ..
                        } => {
                            if !has_state_grant(kind, key_bytes) {
                                if *core_id != 0 && *handle != 0 {
                                    resync_handles.push(*handle);
                                }
                                *core_id = 0;
                                *s = None;
                                *listener = None;
                                *rebirth = None;
                            } else {
                                if let Some(rb) = rebirth.as_mut() {
                                    let _ = rb.poll_changed(cx);
                                }
                                match sys.lookup(kind, key_bytes).filter(|c| !c.is_gone()) {
                                    Some(core) => {
                                        if (*core_id != core.id || s.is_none())
                                            && let Some(Erased::State(st_er)) = sys.erased(&core)
                                        {
                                            *core_id = core.id;
                                            *listener = Some(st_er.notifier().listener_from(0));
                                            *s = Some(st_er);
                                            if *handle != 0 {
                                                resync_handles.push(*handle);
                                            }
                                            if core.visibility() == Visibility::Exported && core.module() != Some(mid) {
                                                *rebirth = Some(
                                                    sys.slot_rebirth_notify(kind, &core.family_ns, key_bytes)
                                                        .listener_from(0),
                                                );
                                            }
                                        }
                                    }
                                    None => {
                                        if *core_id != 0 && *handle != 0 {
                                            resync_handles.push(*handle);
                                        }
                                        *core_id = 0;
                                        *s = None;
                                        *listener = None;
                                        if rebirth.is_none() {
                                            *rebirth =
                                                Some(sys.slot_rebirth_notify(kind, &[], key_bytes).listener_from(0));
                                        }
                                        if let Some(rb) = rebirth.as_mut() {
                                            let _ = rb.poll_changed(cx);
                                        }
                                    }
                                }
                            }
                        }
                        WatchTrig::OptFamily {
                            kind,
                            ns,
                            fam,
                            listener,
                            ..
                        } => {
                            if !has_family_grant(kind) {
                                *fam = None;
                                *listener = None;
                            } else if fam.is_none() {
                                let f = sys.hold_family(kind, ns, mod_scope);
                                *listener = Some(f.change_notify.listener_from(0));
                                *fam = Some(f);
                            }
                        }
                        WatchTrig::Window {
                            window_id,
                            fam_listener,
                            spec_listener,
                            cur_fp,
                            ..
                        } => {
                            if let Some((fp, fl, sl, replaced)) = win_fps.remove(window_id) {
                                *cur_fp = fp;
                                if fam_listener.is_none() || replaced {
                                    *fam_listener = fl;
                                }
                                if spec_listener.is_none() {
                                    *spec_listener = sl;
                                }
                            }
                        }
                        WatchTrig::Pattern {
                            pattern_id,
                            cur_instances,
                            ..
                        } => {
                            if let Some(insts) = pat_insts.remove(pattern_id) {
                                *cur_instances = insts;
                            }
                        }
                        _ => {}
                    }
                }
            }
            Trig::Group { members, order_seq } => {
                for m in members.iter_mut() {
                    match m {
                        GroupMemberTrig::OptState {
                            handle,
                            kind,
                            key_bytes,
                            core_id,
                            s,
                            seen,
                            absent_order_seq,
                            listener,
                            rebirth,
                            ..
                        } => {
                            if !has_state_grant(kind, key_bytes) {
                                if *core_id != 0 && *handle != 0 {
                                    resync_handles.push(*handle);
                                }
                                *core_id = 0;
                                *s = None;
                                *listener = None;
                                *rebirth = None;
                                if *seen != u64::MAX && *absent_order_seq == 0 {
                                    *absent_order_seq = order_seq.fetch_add(1, Ordering::Relaxed).max(1);
                                }
                            } else {
                                if let Some(rb) = rebirth.as_mut() {
                                    let _ = rb.poll_changed(cx);
                                }
                                match sys.lookup(kind, key_bytes).filter(|c| !c.is_gone()) {
                                    Some(core) => {
                                        if (*core_id != core.id || s.is_none())
                                            && let Some(Erased::State(st_er)) = sys.erased(&core)
                                        {
                                            *core_id = core.id;
                                            *listener = Some(st_er.notifier().listener_from(0));
                                            *s = Some(OrderSeqWatcherGuard::new(st_er));
                                            if *handle != 0 {
                                                resync_handles.push(*handle);
                                            }
                                            *absent_order_seq = order_seq.fetch_add(1, Ordering::Relaxed).max(1);
                                            if core.visibility() == Visibility::Exported && core.module() != Some(mid) {
                                                *rebirth = Some(
                                                    sys.slot_rebirth_notify(kind, &core.family_ns, key_bytes)
                                                        .listener_from(0),
                                                );
                                            }
                                        }
                                    }
                                    None => {
                                        if *core_id != 0 && *handle != 0 {
                                            resync_handles.push(*handle);
                                        }
                                        *core_id = 0;
                                        *s = None;
                                        *absent_order_seq = 0;
                                        *listener = None;
                                        if rebirth.is_none() {
                                            *rebirth =
                                                Some(sys.slot_rebirth_notify(kind, &[], key_bytes).listener_from(0));
                                        }
                                        if let Some(rb) = rebirth.as_mut() {
                                            let _ = rb.poll_changed(cx);
                                        }
                                    }
                                }
                            }
                        }
                        GroupMemberTrig::Window {
                            window_id,
                            fam_listener,
                            spec_listener,
                            last_fp,
                            cur_fp,
                            pending_order_seq,
                            ..
                        } => {
                            if let Some((fp, fl, sl, replaced)) = win_fps.remove(window_id) {
                                *cur_fp = fp;
                                if fam_listener.is_none() || replaced {
                                    *fam_listener = fl;
                                }
                                if spec_listener.is_none() {
                                    *spec_listener = sl;
                                }
                                if fp != *last_fp && *pending_order_seq == 0 {
                                    *pending_order_seq = order_seq.fetch_add(1, Ordering::Relaxed).max(1);
                                }
                            }
                        }
                        GroupMemberTrig::Pattern {
                            pattern_id,
                            last_instances,
                            cur_instances,
                            pending_order_seq,
                            ..
                        } => {
                            if let Some(insts) = pat_insts.remove(pattern_id) {
                                if last_instances.as_ref() != Some(&insts) && *pending_order_seq == 0 {
                                    *pending_order_seq = order_seq.fetch_add(1, Ordering::Relaxed).max(1);
                                }
                                *cur_instances = insts;
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        for d in ga.deps.iter_mut() {
            if !d.optional {
                continue;
            }
            if d.is_family {
                d.core_id = u64::from(has_family_grant(&d.kind));
                continue;
            }
            if !has_state_grant(&d.kind, &d.key_bytes) {
                d.core_id = 0;
            } else {
                if let Some(rb) = d.rebirth.as_mut() {
                    let _ = rb.poll_changed(cx);
                }
                match sys.lookup(&d.kind, &d.key_bytes).filter(|c| !c.is_gone()) {
                    Some(core) => {
                        if d.core_id != core.id {
                            d.core_id = core.id;
                            d.seen = 0;
                        }
                    }
                    None => {
                        d.core_id = 0;
                        if d.rebirth.is_none() && !d.kind.is_empty() {
                            d.rebirth = Some(sys.slot_rebirth_notify(&d.kind, &[], &d.key_bytes).listener_from(0));
                        }
                        if let Some(rb) = d.rebirth.as_mut() {
                            let _ = rb.poll_changed(cx);
                        }
                    }
                }
            }
        }
        for h in resync_handles {
            let _ = st.try_rebind_handle(h);
            st.dirty_resync_handles.insert(h);
        }
    }

    fn deps_ready(&mut self, a_idx: u32, cx: &mut Context<'_>) -> bool {
        self.rebind_actor_imports(a_idx, cx);
        let Some(mut st) = self.st_opt() else { return true };
        let req_handles: Vec<u32> = match st.actor_by_idx(a_idx) {
            Some(ga) => ga
                .deps
                .iter()
                .filter(|d| !d.optional && d.dep_idx != u32::MAX)
                .map(|d| d.handle)
                .collect(),
            None => return true,
        };
        for h in req_handles {
            let Some(hd) = st.handle(h) else { continue };
            let has = match (&hd.conn, &hd.erased) {
                (Some(c), _) => c.latest().is_some(),
                (None, Erased::State(s)) => s.meta().is_some(),
                _ => true,
            };
            if !has && let Erased::State(s) = &hd.erased {
                let n = s.notifier();
                if let Some(ga) = st.actor_by_idx_mut(a_idx) {
                    let l = ga.dep_listeners.entry(h).or_insert_with(|| n.listener_from(0));
                    let _ = l.poll_changed(cx);
                }
                return false;
            }
        }
        true
    }

    async fn process_actor(&mut self, a_idx: u32) -> Result<(), GuestErr> {
        let dirty = self.m.dirty.clone();
        let Some(w) = self.st_opt().and_then(|mut st| {
            st.actor_by_idx_mut(a_idx)
                .map(|ga| ga.waker.get_or_insert_with(|| actor_waker(&dirty, a_idx)).clone())
        }) else {
            return Ok(());
        };
        let mid = self.m.id;
        let sys = self.m.sys.clone();
        let start_grants_ver = self.m.grants.version.load(Ordering::Acquire);
        let single_rt = self.m.sys.rt.is_single_threaded() && !self.m.sys.rt.is_virtual_clock();
        let max_batch = if single_rt { 4 } else { BATCH };
        let batch_t0 = if single_rt { self.m.sys.rt.now().0 } else { 0 };
        for step_i in 0..max_batch {
            if self.m.is_unloaded() || self.m.ctl.stop.load(Ordering::Acquire) {
                return Ok(());
            }
            if single_rt && step_i > 0 && self.m.sys.rt.now().0.saturating_sub(batch_t0) >= 500_000 {
                self.m.dirty.mark(a_idx);
                return Ok(());
            }
            if self.m.grants.version.load(Ordering::Acquire) != start_grants_ver {
                self.m.dirty.mark(a_idx);
                return Ok(());
            }
            if self.m.ctl.pause.load(Ordering::SeqCst) || self.guest.is_none() {
                self.m.dirty.mark(a_idx);
                return Ok(());
            }
            if self.st_opt().is_some_and(|st| {
                st.pending_turns.contains_key(&a_idx) || st.outbound.values().any(|e| e.owner_actor() == Some(a_idx))
            }) {
                return Ok(());
            }
            let missing_mode = *self.m.missing.lock();
            let item = {
                let mut cx = Context::from_waker(&w);
                self.rebind_actor_imports(a_idx, &mut cx);
                self.sync_actor_optional_bindings(a_idx, &mut cx);
                if missing_mode == funga_stroma_core::func::MissingDep::Wait && !self.deps_ready(a_idx, &mut cx) {
                    self.m.health.missing_dep_waits.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                let Some(mut st) = self.st_opt() else { return Ok(()) };
                let Some(ga) = st.actor_by_idx_mut(a_idx) else {
                    return Ok(());
                };
                if !ga.alive {
                    return Ok(());
                }
                poll_item(ga, mid, &sys, &mut cx)
            };
            let Some(item) = item else { return Ok(()) };
            self.run_one(a_idx, item).await?;
            if self.st_opt().is_some_and(|st| st.halted_failed.is_some()) {
                return Ok(());
            }
        }
        self.m.dirty.mark(a_idx);
        Ok(())
    }

    async fn run_one(&mut self, a_idx: u32, item: Item) -> Result<(), GuestErr> {
        let missing_mode = *self.m.missing.lock();
        let is_single_state = matches!(&item, Item::State(_, _));
        let item_member: u32 = match &item {
            Item::State(_, m)
            | Item::OptStateAbsent(m)
            | Item::MultiState(m)
            | Item::Event(_, m)
            | Item::EventBatch(_, m)
            | Item::Missed(_, m)
            | Item::Req(_, m)
            | Item::ReqBatch(_, m) => *m,
            _ => 0,
        };
        type OptDepMeta = (bool, u64, u64, bool);
        type DepSpecRow = (usize, u32, u32, bool, OptDepMeta);
        type RunOneActorInfo = (
            u32,
            Vec<DepSpecRow>,
            Vec<(u32, Dir)>,
            Vec<u32>,
            Option<Arc<SlotCore>>,
            Vec<(u32, bool)>,
            Vec<(u32, bool)>,
        );
        let sys_for_trig = self.m.sys.clone();
        let actor_info: Option<RunOneActorInfo> = self.st_opt().and_then(|st| {
            let ga = st.actor_by_idx(a_idx)?;
            let ds = ga
                .deps
                .iter()
                .enumerate()
                .map(|(i, d)| {
                    (
                        i,
                        d.handle,
                        d.dep_idx,
                        d.optional,
                        (d.is_family, d.core_id, d.seen, d.delivered_absent),
                    )
                })
                .collect();
            let th = match &ga.trig {
                Trig::State { handle, .. } | Trig::Conn { handle, .. } => vec![(*handle, Dir::Read)],
                Trig::MultiState(ws) => ws
                    .iter()
                    .filter_map(|w| match w {
                        WatchTrig::State { handle, .. } => Some((*handle, Dir::Read)),
                        WatchTrig::Window { window_id, .. } => st
                            .windows
                            .get(window_id)
                            .filter(|r| !r.optional && !r.own && r.fh == 0)
                            .map(|_| (0u32, Dir::Read))
                            .filter(|(h, _)| *h != 0),
                        _ => None,
                    })
                    .collect(),
                Trig::Event { handle, .. } => vec![(*handle, Dir::Subscribe)],
                Trig::Group { members, .. } => members
                    .iter()
                    .filter_map(|m| match m {
                        GroupMemberTrig::Event { handle, member_idx, .. } if *member_idx == item_member => {
                            Some((*handle, Dir::Subscribe))
                        }
                        GroupMemberTrig::State { handle, member_idx, .. } if *member_idx == item_member => {
                            Some((*handle, Dir::Read))
                        }
                        _ => None,
                    })
                    .collect(),
                Trig::Req { .. } | Trig::Family { .. } | Trig::WatchFamily { .. } | Trig::None => Vec::new(),
            };
            let fam_trigs = match &ga.trig {
                Trig::WatchFamily { fh, .. } => vec![*fh],
                Trig::MultiState(ws) => ws
                    .iter()
                    .filter_map(|w| match w {
                        WatchTrig::Family { fh, .. } => Some(*fh),
                        WatchTrig::Window { window_id, .. } => st
                            .windows
                            .get(window_id)
                            .filter(|r| !r.optional && r.fh != 0)
                            .map(|r| r.fh),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            };
            let trig_core = match &ga.trig {
                Trig::State { handle, .. }
                | Trig::Conn { handle, .. }
                | Trig::Event { handle, .. }
                | Trig::Req { handle, .. } => st.handle(*handle).map(|hd| hd.core.clone()),
                Trig::Group { members, .. } => members.iter().find_map(|m| match m {
                    GroupMemberTrig::Req { handle, member_idx, .. }
                    | GroupMemberTrig::Event { handle, member_idx, .. }
                    | GroupMemberTrig::State { handle, member_idx, .. }
                        if *member_idx == item_member =>
                    {
                        st.handle(*handle).map(|hd| hd.core.clone())
                    }
                    GroupMemberTrig::OptState {
                        core_id, member_idx, ..
                    } if *member_idx == item_member && *core_id != 0 => sys_for_trig.slot_by_id(*core_id).ok(),
                    _ => None,
                }),
                Trig::MultiState(ws) => ws.iter().find_map(|w| match w {
                    WatchTrig::State { handle, dep_idx, .. } if *dep_idx == item_member => {
                        st.handle(*handle).map(|hd| hd.core.clone())
                    }
                    WatchTrig::OptState { core_id, dep_idx, .. } if *dep_idx == item_member && *core_id != 0 => {
                        sys_for_trig.slot_by_id(*core_id).ok()
                    }
                    _ => None,
                }),
                Trig::Family { .. } | Trig::WatchFamily { .. } | Trig::None => None,
            };
            Some((
                ga.id,
                ds,
                th,
                fam_trigs,
                trig_core,
                ga.windows.clone(),
                ga.patterns.clone(),
            ))
        });
        let ga_id_opt = actor_info.as_ref().map(|x| x.0);
        let trig_core_opt = actor_info.as_ref().and_then(|x| x.4.clone());

        type DispatchedItem = (
            u8,
            u32,
            u64,
            Vec<u8>,
            Vec<funga_stroma::v2_wire::WireBatchItem>,
            Option<PendingReply>,
            u64,
            u32,
            Option<Arc<str>>,
            Option<String>,
        );
        let ledger = self.m.sys.ledger.clone();
        let (
            tag,
            member,
            missed,
            mut payload_bytes,
            batch_items,
            pending_reply,
            sender_actor,
            sender_mod,
            sender_mod_name,
            sender_mod_err,
        ): DispatchedItem = match item {
            Item::State(b, m) => (
                funga_stroma::v2_wire::RUN_TAG_WATCH,
                m,
                0,
                b.to_vec(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::OptStateAbsent(m) => (
                funga_stroma::v2_wire::RUN_TAG_WATCH_REVOKED,
                m,
                0,
                Vec::new(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::MultiState(m) => (
                funga_stroma::v2_wire::RUN_TAG_WATCH,
                m,
                0,
                Vec::new(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::Event(b, m) => (
                funga_stroma::v2_wire::RUN_TAG_EVENT,
                m,
                0,
                b.to_vec(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::EventBatch(bs, m) => (
                funga_stroma::v2_wire::RUN_TAG_BATCH_EVENT,
                m,
                0,
                Vec::new(),
                bs.into_iter()
                    .map(|b| funga_stroma::v2_wire::WireBatchItem {
                        payload: b,
                        sender_mod_name: None,
                        sender_actor: 0,
                        token: 0,
                    })
                    .collect(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::Missed(n, m) => (
                funga_stroma::v2_wire::RUN_TAG_EVENT,
                m,
                n,
                Vec::new(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::Break => (
                funga_stroma::v2_wire::RUN_TAG_WATCH_REVOKED,
                0,
                0,
                Vec::new(),
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::Family(bytes) => (
                funga_stroma::v2_wire::RUN_TAG_FAMILY,
                0,
                0,
                bytes,
                Vec::new(),
                None,
                0,
                0,
                None,
                None,
            ),
            Item::Req(env, m) => {
                let sa = env.sender_actor;
                let sm = env.from;
                let smn = env.sender_mod_name;
                match env.reply {
                    Some(r) => (
                        funga_stroma::v2_wire::RUN_TAG_MSG,
                        m,
                        0,
                        env.msg.to_vec(),
                        Vec::new(),
                        Some(PendingReply::One {
                            reply: Some(r),
                            owner_actor: ga_id_opt,
                            trigger_core: trig_core_opt.clone(),
                        }),
                        sa,
                        sm,
                        smn,
                        None,
                    ),
                    None => (
                        funga_stroma::v2_wire::RUN_TAG_ONEWAY,
                        m,
                        0,
                        env.msg.to_vec(),
                        Vec::new(),
                        Some(PendingReply::OneWay {
                            settlement: OneWaySettlement::new(ledger, 1),
                            owner_actor: ga_id_opt,
                            trigger_core: trig_core_opt.clone(),
                        }),
                        sa,
                        sm,
                        smn,
                        None,
                    ),
                }
            }
            Item::ReqBatch(envs, m) => {
                let (sa, sm, smn, sme) = match self
                    .m
                    .sys
                    .resolve_batch_sender(envs.iter().map(|e| (e.from, e.sender_mod_name.clone(), e.sender_actor)))
                {
                    Ok((m_id, m_name, actor)) => (actor, m_id, m_name, None),
                    Err(err) => (0, 0, None, Some(err)),
                };
                let mut items: Vec<funga_stroma::v2_wire::WireBatchItem> = Vec::with_capacity(envs.len());
                let mut replies = Vec::new();
                let mut oneway_count = 0u64;
                for env in envs {
                    let sender_module = env
                        .sender_mod_name
                        .as_ref()
                        .map(ToString::to_string)
                        .or_else(|| self.m.sys.sender_module_name(env.from, env.sender_actor));
                    items.push(funga_stroma::v2_wire::WireBatchItem {
                        payload: env.msg.to_vec(),
                        sender_mod_name: sender_module,
                        sender_actor: env.sender_actor,
                        token: 0,
                    });
                    match env.reply {
                        Some(r) => replies.push(r),
                        None => oneway_count += 1,
                    }
                }
                let pending = if replies.is_empty() {
                    if oneway_count > 0 {
                        Some(PendingReply::OneWay {
                            settlement: OneWaySettlement::new(ledger, oneway_count),
                            owner_actor: ga_id_opt,
                            trigger_core: trig_core_opt.clone(),
                        })
                    } else {
                        None
                    }
                } else {
                    Some(PendingReply::Many {
                        replies,
                        oneway: OneWaySettlement::new(ledger, oneway_count),
                        owner_actor: ga_id_opt,
                        trigger_core: trig_core_opt.clone(),
                    })
                };
                (
                    funga_stroma::v2_wire::RUN_TAG_BATCH_MSG,
                    m,
                    0,
                    Vec::new(),
                    items,
                    pending,
                    sa,
                    sm,
                    smn,
                    sme,
                )
            }
        };

        let Some((ga_id, dep_specs, trig_handles, fam_trigs, trigger_core, actor_wins, actor_pats)) = actor_info else {
            return Ok(());
        };

        // 1. Live permission check (revocation takes effect immediately).
        let mut denied: Option<Refusal> = None;
        let m_shared = self.m.clone();
        if let Some(mut st) = self.st_opt() {
            for (h, dir) in trig_handles.iter().copied() {
                if let Err(r) = st.check_handle(h, dir) {
                    denied = Some(r);
                    break;
                }
            }
            if denied.is_none() {
                for fh in fam_trigs.iter().copied() {
                    if let Some(fe) = st.family_handle(fh)
                        && !fe.own
                        && let Err(mut r) =
                            m_shared
                                .grants
                                .check_any_key_grant(&m_shared.name, &fe.fam.kind, &[Dir::Read])
                    {
                        m_shared
                            .sys
                            .enrich_refusal_with_exports(&m_shared.name, &mut r, &fe.fam.kind, None);
                        m_shared.record_perm_refusal(&r);
                        denied = Some(r);
                        break;
                    }
                }
            }
            if denied.is_none() {
                for &(_, h, dep_idx, optional, _) in &dep_specs {
                    if optional || dep_idx == u32::MAX {
                        continue;
                    }
                    if let Err(r) = st.check_handle(h, Dir::Read) {
                        denied = Some(r);
                        break;
                    }
                }
            }
        }
        if let Some(refusal) = denied {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            if let Some(p) = pending_reply {
                p.finish(Err(CallError::Refused(refusal)));
            }
            return Ok(());
        }

        // 2. Capture Watch, Dep, and Window inputs under one short `commit_read_guard()`.
        let mut deps_missing = false;
        let mut deps_missing_detail: Option<String> = None;
        let mut dep_slot_updates: Vec<funga_stroma::v2_wire::SlotUpdate> = Vec::new();
        let mut dep_seen_updates: Vec<(usize, u64, bool)> = Vec::new();
        let mut window_updates: Vec<funga_stroma::v2_wire::WindowUpdate> = Vec::new();
        let mut pattern_updates: Vec<funga_stroma::v2_wire::PatternUpdate> = Vec::new();
        {
            let _rg = m_shared.sys.commit_read_guard();
            if is_single_state
                && let Some(ref tc) = trigger_core
                && let Some(Erased::State(s)) = m_shared.sys.erased(tc)
                && let Some((meta, b)) = s.latest()
            {
                if let Some(mut st) = self.st_opt()
                    && let Some(ga) = st.actor_by_idx_mut(a_idx)
                {
                    match &mut ga.trig {
                        Trig::State { seen, .. } => {
                            *seen = meta.version;
                        }
                        Trig::Group { members, .. } => {
                            for gm in members.iter_mut() {
                                match gm {
                                    GroupMemberTrig::State { seen, member_idx, .. } if *member_idx == item_member => {
                                        *seen = meta.version;
                                    }
                                    GroupMemberTrig::OptState { seen, member_idx, .. }
                                        if *member_idx == item_member =>
                                    {
                                        *seen = clamp_seen_ver(meta.version);
                                    }
                                    _ => {}
                                }
                            }
                        }
                        _ => {}
                    }
                }
                payload_bytes = b.to_vec();
            }

            let Some(mut st) = self.st_opt() else { return Ok(()) };
            for (i, h, dep_idx, optional, (is_family, opt_core_id, seen, delivered_absent)) in dep_specs {
                if dep_idx == u32::MAX {
                    continue;
                }
                if optional {
                    if is_family {
                        if opt_core_id == 0 {
                            if !delivered_absent {
                                dep_seen_updates.push((i, u64::MAX, true));
                            }
                        } else if delivered_absent || seen == 0 {
                            dep_seen_updates.push((i, 1, false));
                        }
                    } else if opt_core_id != 0
                        && let Ok(core) = m_shared.sys.slot_by_id(opt_core_id)
                        && let Some(Erased::State(st_er)) = m_shared.sys.erased(&core)
                        && let Some((meta, bytes)) = st_er.latest()
                    {
                        let v = clamp_seen_ver(meta.version);
                        if v != seen || delivered_absent {
                            if h != 0 {
                                if let Some(hmut) = st.handle_mut(h) {
                                    hmut.last_pushed_ver = meta.version;
                                    hmut.last_pushed_revoked = false;
                                    hmut.last_pushed_granted = true;
                                }
                                dep_slot_updates.push(funga_stroma::v2_wire::SlotUpdate::Value {
                                    handle: h,
                                    version: v,
                                    status: core.status(),
                                    bytes: bytes.to_vec(),
                                });
                            }
                            m_shared.boundary.dep_sends.fetch_add(1, Ordering::Relaxed);
                            dep_seen_updates.push((i, v, false));
                        } else {
                            m_shared.boundary.dep_skips.fetch_add(1, Ordering::Relaxed);
                        }
                    } else if !delivered_absent {
                        if h != 0 {
                            let decl_kind = st.handle(h).map(|hd| hd.declared_kind.clone()).unwrap_or_default();
                            if let Some(hmut) = st.handle_mut(h) {
                                hmut.last_pushed_ver = 0;
                                hmut.last_pushed_revoked = true;
                                hmut.last_pushed_granted = false;
                            }
                            dep_slot_updates.push(funga_stroma::v2_wire::SlotUpdate::StatusOnly {
                                handle: h,
                                revoked: true,
                                status: Status::WaitingForPermission(vec![decl_kind]),
                            });
                        }
                        dep_seen_updates.push((i, u64::MAX, true));
                    }
                    continue;
                }

                let hd = st.handle(h).cloned();
                let hd_kind_opt = hd.as_ref().map(|x| x.kind.clone());
                let hd_status = hd.as_ref().map_or(Status::Ready, |x| x.core.status());
                let latest = hd.and_then(|hd| match (&hd.conn, &hd.erased) {
                    (Some(c), _) => c.latest(),
                    (None, Erased::State(s)) => s.latest(),
                    _ => None,
                });
                match latest {
                    None => {
                        deps_missing = true;
                        if deps_missing_detail.is_none()
                            && let Some(kind_name) = hd_kind_opt
                        {
                            let hint = m_shared
                                .sys
                                .existing_exports_hint_for_module(Some(&m_shared.name), &kind_name, "read")
                                .map(|s| format!(" ({s})"))
                                .unwrap_or_default();
                            deps_missing_detail = Some(format!("dependency `{kind_name}` empty{hint}"));
                        }
                    }
                    Some((meta, bytes)) => {
                        if meta.version != seen {
                            if let Some(hmut) = st.handle_mut(h) {
                                hmut.last_pushed_ver = meta.version;
                                hmut.last_pushed_revoked = false;
                                hmut.last_pushed_granted = true;
                            }
                            dep_slot_updates.push(funga_stroma::v2_wire::SlotUpdate::Value {
                                handle: h,
                                version: meta.version,
                                status: hd_status,
                                bytes: bytes.to_vec(),
                            });
                            m_shared.boundary.dep_sends.fetch_add(1, Ordering::Relaxed);
                            dep_seen_updates.push((i, meta.version, false));
                        } else {
                            m_shared.boundary.dep_skips.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }

            for (wid, _) in actor_wins {
                if let Some(wu) = st.eval_window_update(wid, false) {
                    window_updates.push(wu);
                }
            }
            for (pid, _) in actor_pats {
                if let Some(pu) = st.eval_pattern_update(pid, false) {
                    pattern_updates.push(pu);
                }
            }
        }

        if deps_missing {
            match missing_mode {
                funga_stroma_core::func::MissingDep::Fail => {
                    if let Some(p) = pending_reply {
                        let msg = deps_missing_detail.unwrap_or_else(|| "dependency empty".to_string());
                        p.finish(Err(CallError::DependencyMissing(msg)));
                    }
                    return Ok(());
                }
                funga_stroma_core::func::MissingDep::Skip => {
                    drop(pending_reply);
                    return Ok(());
                }
                _ => {}
            }
        }

        if !dep_seen_updates.is_empty()
            && let Some(mut st) = self.st_opt()
            && let Some(ga) = st.actor_by_idx_mut(a_idx)
        {
            for (i, ver, absent) in dep_seen_updates {
                if let Some(d) = ga.deps.get_mut(i) {
                    d.seen = ver;
                    d.delivered_absent = absent;
                }
            }
        }

        let (auth_sender_mod_name, auth_sender_mod_err): (Option<Arc<str>>, Option<String>) =
            if let Some(err) = sender_mod_err {
                (None, Some(err))
            } else {
                match self
                    .m
                    .sys
                    .resolve_single_sender(sender_mod, sender_mod_name, sender_actor)
                {
                    Ok((_, name)) => (name, None),
                    Err(err) => (None, Some(err)),
                }
            };

        let has_pending = pending_reply.is_some();
        self.entry_buf.clear();
        let token = {
            let Some(g) = self.guest.as_mut() else { return Ok(()) };
            let mut st = g.st();
            let tok = if has_pending {
                let t = st.next_token;
                st.next_token += 1;
                t
            } else {
                0
            };
            if let Some(p) = pending_reply {
                st.pending.insert(tok, p);
            }
            st.run_token = tok;
            st.cur_actor = Some(ga_id);
            st.cur_trigger_core = trigger_core.clone();

            let mut slot_updates = st.collect_dirty_slot_updates();
            if !dep_slot_updates.is_empty() {
                dep_slot_updates.extend(slot_updates);
                slot_updates = dep_slot_updates;
            }
            let send_places = st.reserve_entry_send_places(Some(ga_id));
            let (clock, clock_refusal) = st.compute_entry_clock_for_turn(Some(ga_id), false);
            let budget = st.compute_wire_budget();
            let was_restarted = self.m.restarted_in_place.load(Ordering::Acquire);
            let timer_sync = self.m.take_timer_sync();

            if slot_updates.is_empty()
                && window_updates.is_empty()
                && pattern_updates.is_empty()
                && auth_sender_mod_err.is_none()
                && batch_items.is_empty()
                && timer_sync.is_none()
            {
                funga_stroma::v2_wire::Entry::encode_fast_run_actor(
                    &mut self.entry_buf,
                    &funga_stroma::v2_wire::FastRunActor {
                        was_restarted,
                        clock,
                        clock_refusal,
                        budget,
                        send_places: &send_places,
                        actor_id: ga_id,
                        tag,
                        member_idx: member,
                        token: tok,
                        missed,
                        sender_actor,
                        sender_mod_name: auth_sender_mod_name.as_deref(),
                        payload: &payload_bytes,
                    },
                );
            } else {
                let entry = funga_stroma::v2_wire::Entry {
                    header: funga_stroma::v2_wire::EntryHeader {
                        was_restarted,
                        clock,
                        clock_refusal,
                        budget,
                        slot_updates,
                        window_updates,
                        pattern_updates,
                        send_places,
                        timer_sync,
                    },
                    body: funga_stroma::v2_wire::EntryBody::RunActor(funga_stroma::v2_wire::RunActorEntry {
                        actor_id: ga_id,
                        tag,
                        member_idx: member,
                        token: tok,
                        missed,
                        sender_actor,
                        sender_mod_name: auth_sender_mod_name.map(|s| s.to_string()),
                        sender_mod_err: auth_sender_mod_err,
                        payload: payload_bytes,
                        batch_items,
                    }),
                };
                entry.encode_into(&mut self.entry_buf);
            }
            tok
        };

        self.m.health.runs.fetch_add(1, Ordering::Relaxed);
        self.m.boundary.calls_in.fetch_add(1, Ordering::Relaxed);

        let buf = std::mem::take(&mut self.entry_buf);
        let call_res = self
            .enter_and_apply(&buf, EntryContext::RunActor { actor_id: ga_id, token }, || {})
            .await;
        self.entry_buf = buf;

        if let Err(e) = call_res {
            let sanitized = sanitize_guest_err(&e);
            let (tail, fin_p) = if let Some(mut st) = self.st_opt() {
                st.cur_actor = None;
                st.cur_trigger_core = None;
                st.abort_all_txns();
                let tail = st.logs.iter().rev().take(3).cloned().collect::<Vec<_>>().join(" | ");
                let p = st.pending.remove(&token);
                (tail, p)
            } else {
                (String::new(), None)
            };
            let full_trace = if tail.is_empty() {
                e.to_string()
            } else {
                format!("{e}; guest log: {tail}")
            };
            *self.m.health.last_crash_trace.lock() = Some(full_trace.clone());
            *self.m.health.last_error.lock() = Some(full_trace);
            if !matches!(e, GuestErr::Interrupted(_))
                && !self.m.ctl.preempt.load(Ordering::SeqCst)
                && !self.m.ctl.stop.load(Ordering::SeqCst)
            {
                self.m.count_trap();
                self.trap_counted_in_call = true;
            }
            if let Some(p) = fin_p {
                p.finish(Err(CallError::Crashed(sanitized)));
            }
            return Err(e);
        }

        self.after_call().await;
        if let Some(mut st) = self.st_opt() {
            st.cur_actor = None;
            st.cur_trigger_core = None;
            let _ = std::mem::take(&mut st.stopped_actors);
        }

        let actor_waiting = self.st_opt().is_some_and(|st| {
            st.pending_turns.contains_key(&ga_id) || st.outbound.values().any(|e| e.owner_actor() == Some(ga_id))
        });
        if actor_waiting {
            self.await_index = self.await_index.saturating_add(1);
            if let funga_stroma_core::CrashAction::Crash(reason) = self.m.sys.rt.on_await_point(
                &self.m.name,
                u64::from(ga_id),
                self.await_index,
                funga_stroma_core::AwaitPointKind::ModuleAwaitSuspend,
                "",
            ) {
                if let Some(mut st) = self.st_opt() {
                    st.abort_all_txns();
                }
                return Err(GuestErr::Trap(format!("injected await-point crash: {reason}")));
            }
        } else if token != 0
            && let Some(mut st) = self.st_opt()
            && let Some(p) = st.pending.remove(&token)
        {
            p.finish(Ok(ReplyBody::V(Vec::new())));
        }
        Ok(())
    }
}

fn status_result(status: u8, data: Vec<u8>) -> Result<Vec<u8>, CallError> {
    match status {
        STATUS_OK | STATUS_ONEWAY_OK => Ok(data),
        STATUS_CALL_ERR => Err(CallError::from_bytes(&data)
            .unwrap_or_else(|_| CallError::Failed(String::from_utf8_lossy(&data).into_owned()))),
        _ => Err(CallError::Failed(String::from_utf8_lossy(&data).to_string())),
    }
}

fn poll_item(ga: &mut GActor, mod_id: u32, sys: &System, cx: &mut Context<'_>) -> Option<Item> {
    loop {
        match &mut ga.trig {
            Trig::None => return None,
            Trig::State {
                s,
                seen,
                listener,
                member_idx,
                ..
            } => {
                if let Some(m) = s.meta()
                    && m.version != *seen
                {
                    *seen = m.version;
                    if let Some((_, b)) = s.latest() {
                        return Some(Item::State(b, *member_idx));
                    }
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => return None,
                }
            }
            Trig::WatchFamily {
                fam,
                seen_seq,
                listener,
                member_idx,
                ..
            } => {
                let cur = fam.current_change_seq();
                if cur != *seen_seq {
                    *seen_seq = cur;
                    return Some(Item::MultiState(*member_idx));
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => return None,
                }
            }
            Trig::MultiState(ws) => {
                let mut changed_idx: Option<u32> = None;
                for w in ws.iter_mut() {
                    match w {
                        WatchTrig::State { s, seen, dep_idx, .. } => {
                            if let Some(m) = s.meta()
                                && m.version != *seen
                            {
                                *seen = m.version;
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                        WatchTrig::OptState { s, seen, dep_idx, .. } => {
                            let eff = match s.as_ref().and_then(|st| st.meta()) {
                                Some(m) => clamp_seen_ver(m.version),
                                None => u64::MAX,
                            };
                            if eff != *seen {
                                *seen = eff;
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                        WatchTrig::Family {
                            fam, seen_seq, dep_idx, ..
                        } => {
                            let cur = fam.current_change_seq();
                            if cur != *seen_seq {
                                *seen_seq = cur;
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                        WatchTrig::OptFamily {
                            fam, seen_seq, dep_idx, ..
                        } => {
                            let eff = match fam.as_ref() {
                                Some(f) => f.current_change_seq().saturating_add(1).min(u64::MAX - 1),
                                None => u64::MAX,
                            };
                            if eff != *seen_seq {
                                *seen_seq = eff;
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                        WatchTrig::Window {
                            last_fp,
                            cur_fp,
                            dep_idx,
                            ..
                        } => {
                            if *cur_fp != *last_fp {
                                *last_fp = *cur_fp;
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                        WatchTrig::Pattern {
                            last_instances,
                            cur_instances,
                            dep_idx,
                            ..
                        } => {
                            if last_instances.as_ref() != Some(cur_instances) {
                                *last_instances = Some(cur_instances.clone());
                                if changed_idx.is_none() {
                                    changed_idx = Some(*dep_idx);
                                }
                            }
                        }
                    }
                }
                if let Some(idx) = changed_idx {
                    return Some(Item::MultiState(idx));
                }
                let mut any_ready = false;
                for w in ws.iter_mut() {
                    match w {
                        WatchTrig::State { listener, .. } | WatchTrig::Family { listener, .. } => {
                            if listener.poll_changed(cx).is_ready() {
                                any_ready = true;
                            }
                        }
                        WatchTrig::OptState { listener, rebirth, .. } => {
                            if let Some(l) = listener.as_mut()
                                && l.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                            if let Some(rb) = rebirth.as_mut()
                                && rb.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                        }
                        WatchTrig::OptFamily { listener, .. } => {
                            if let Some(l) = listener.as_mut()
                                && l.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                        }
                        WatchTrig::Window {
                            fam_listener,
                            spec_listener,
                            ..
                        } => {
                            if let Some(l) = fam_listener.as_mut()
                                && l.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                            if let Some(sl) = spec_listener.as_mut()
                                && sl.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                        }
                        WatchTrig::Pattern { .. } => {}
                    }
                }
                if any_ready {
                    continue;
                }
                return None;
            }
            Trig::Event {
                sub,
                listener,
                is_batch,
                ..
            } => {
                if *is_batch {
                    let mut batch = Vec::new();
                    while let Some(ev) = sub.try_recv() {
                        match ev {
                            ErasedRecv::Event(b, _) => batch.push(b.to_vec()),
                            ErasedRecv::Missed(n) => {
                                if batch.is_empty() {
                                    return Some(Item::Missed(n, 0));
                                }
                                break;
                            }
                        }
                    }
                    if !batch.is_empty() {
                        return Some(Item::EventBatch(batch, 0));
                    }
                } else if let Some(ev) = sub.try_recv() {
                    return match ev {
                        ErasedRecv::Event(b, _) => Some(Item::Event(b, 0)),
                        ErasedRecv::Missed(n) => Some(Item::Missed(n, 0)),
                    };
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => return None,
                }
            }
            Trig::Req {
                r,
                listener,
                is_batch,
                member_idx,
                ..
            } => {
                if *is_batch {
                    let all = r.try_recv_all();
                    if !all.is_empty() {
                        return Some(Item::ReqBatch(all, *member_idx));
                    }
                } else if let Some(env) = r.try_recv() {
                    return Some(Item::Req(env, *member_idx));
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => return None,
                }
            }
            Trig::Group { members, .. } => {
                let mut best: Option<(usize, u64)> = None;
                for (i, m) in members.iter().enumerate() {
                    let seq_opt = match m {
                        GroupMemberTrig::Req { r, .. } => r.peek_seq(),
                        GroupMemberTrig::Event { sub, .. } => sub.peek_order_seq(),
                        GroupMemberTrig::State { s, seen, .. } => {
                            s.meta().and_then(|meta| (meta.version != *seen).then(|| s.order_seq()))
                        }
                        GroupMemberTrig::OptState {
                            s,
                            seen,
                            absent_order_seq,
                            ..
                        } => {
                            if let Some(st) = s.as_ref() {
                                st.meta().and_then(|meta| {
                                    let v = clamp_seen_ver(meta.version);
                                    (v != *seen).then(|| st.order_seq().max(*absent_order_seq))
                                })
                            } else if *seen != u64::MAX && *absent_order_seq != 0 {
                                Some(*absent_order_seq)
                            } else {
                                None
                            }
                        }
                        GroupMemberTrig::Window {
                            last_fp,
                            cur_fp,
                            pending_order_seq,
                            ..
                        } => (*cur_fp != *last_fp && *pending_order_seq != 0).then_some(*pending_order_seq),
                        GroupMemberTrig::Pattern {
                            last_instances,
                            cur_instances,
                            pending_order_seq,
                            ..
                        } => (last_instances.as_ref() != Some(cur_instances) && *pending_order_seq != 0)
                            .then_some(*pending_order_seq),
                    };
                    if let Some(seq) = seq_opt
                        && best.is_none_or(|(_, bs)| seq < bs)
                    {
                        best = Some((i, seq));
                    }
                }
                if let Some((i, seq)) = best
                    && let Some(m) = members.get_mut(i)
                {
                    match m {
                        GroupMemberTrig::Req {
                            r,
                            is_batch,
                            member_idx,
                            ..
                        } => {
                            if *is_batch {
                                let all = r.try_recv_all();
                                if !all.is_empty() {
                                    return Some(Item::ReqBatch(all, *member_idx));
                                }
                                // The limits of all of them ended this moment: other members may have something, and
                                // nothing may wake us for it. (No test: this moment lies between `peek_seq` and
                                // `try_recv_all`, two calls in a row that nothing outside can come between at will.)
                                continue;
                            } else if let Some(env) = r.try_start_if_seq(seq) {
                                return Some(Item::Req(env, *member_idx));
                            } else {
                                // Its limit ended this moment: look again which member is first.
                                continue;
                            }
                        }
                        GroupMemberTrig::Event {
                            sub,
                            is_batch,
                            member_idx,
                            ..
                        } => {
                            if *is_batch {
                                let mut batch = Vec::new();
                                while let Some(ev) = sub.try_recv() {
                                    match ev {
                                        ErasedRecv::Event(b, _) => batch.push(b.to_vec()),
                                        ErasedRecv::Missed(n) => {
                                            if batch.is_empty() {
                                                return Some(Item::Missed(n, *member_idx));
                                            }
                                            break;
                                        }
                                    }
                                }
                                if !batch.is_empty() {
                                    return Some(Item::EventBatch(batch, *member_idx));
                                }
                            } else if let Some(ev) = sub.try_recv() {
                                return match ev {
                                    ErasedRecv::Event(b, _) => Some(Item::Event(b, *member_idx)),
                                    ErasedRecv::Missed(n) => Some(Item::Missed(n, *member_idx)),
                                };
                            }
                        }
                        GroupMemberTrig::State {
                            s, seen, member_idx, ..
                        } => {
                            if let Some((meta, b)) = s.latest()
                                && meta.version != *seen
                            {
                                *seen = meta.version;
                                return Some(Item::State(b, *member_idx));
                            }
                        }
                        GroupMemberTrig::OptState {
                            s,
                            seen,
                            absent_order_seq,
                            member_idx,
                            ..
                        } => {
                            if let Some(st) = s.as_ref() {
                                if let Some((meta, b)) = st.latest() {
                                    let v = clamp_seen_ver(meta.version);
                                    if v != *seen {
                                        *seen = v;
                                        *absent_order_seq = 0;
                                        return Some(Item::State(b, *member_idx));
                                    }
                                }
                            } else if *seen != u64::MAX {
                                *seen = u64::MAX;
                                *absent_order_seq = 0;
                                return Some(Item::OptStateAbsent(*member_idx));
                            }
                        }
                        GroupMemberTrig::Window {
                            last_fp,
                            cur_fp,
                            pending_order_seq,
                            member_idx,
                            ..
                        } => {
                            if *cur_fp != *last_fp {
                                *last_fp = *cur_fp;
                                *pending_order_seq = 0;
                                return Some(Item::MultiState(*member_idx));
                            }
                        }
                        GroupMemberTrig::Pattern {
                            last_instances,
                            cur_instances,
                            pending_order_seq,
                            member_idx,
                            ..
                        } => {
                            if last_instances.as_ref() != Some(cur_instances) {
                                *last_instances = Some(cur_instances.clone());
                                *pending_order_seq = 0;
                                return Some(Item::MultiState(*member_idx));
                            }
                        }
                    }
                }
                let mut any_ready = false;
                for m in members.iter_mut() {
                    match m {
                        GroupMemberTrig::Req { listener, .. }
                        | GroupMemberTrig::Event { listener, .. }
                        | GroupMemberTrig::State { listener, .. } => {
                            if listener.poll_changed(cx).is_ready() {
                                any_ready = true;
                            }
                        }
                        GroupMemberTrig::OptState { listener, rebirth, .. } => {
                            if let Some(l) = listener.as_mut()
                                && l.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                            if let Some(rb) = rebirth.as_mut()
                                && rb.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                        }
                        GroupMemberTrig::Window {
                            fam_listener,
                            spec_listener,
                            ..
                        } => {
                            if let Some(l) = fam_listener.as_mut()
                                && l.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                            if let Some(sl) = spec_listener.as_mut()
                                && sl.poll_changed(cx).is_ready()
                            {
                                any_ready = true;
                            }
                        }
                        GroupMemberTrig::Pattern { .. } => {}
                    }
                }
                if any_ready {
                    continue;
                }
                return None;
            }
            Trig::Family {
                kind,
                fam,
                listener,
                seen_keys,
                seen_at,
                coming,
                module,
                told,
                ..
            } => {
                // Polled again, the guest has been through the keys it was given last.
                if !*told && let Some(keys) = seen_keys.as_ref() {
                    *told = true;
                    coming.dealt_with_all(keys, *seen_at);
                    if module.exports_undecided.load(Ordering::Acquire) {
                        module.fail_unserved_exports();
                    }
                }
                let at = coming.keys_seq();
                let mut rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = match fam {
                    Some(f) => {
                        let _cg = sys.commit_read_guard();
                        let members: Vec<(Vec<u8>, Arc<SlotCore>)> = f
                            .keys
                            .lock()
                            .iter()
                            .filter_map(|(kb, core)| {
                                if core.is_gone() {
                                    return None;
                                }
                                if core.visibility() == Visibility::Private && core.module() != Some(mod_id) {
                                    return None;
                                }
                                Some((kb.clone(), core.clone()))
                            })
                            .collect();
                        members
                            .into_iter()
                            .map(|(kb, core)| {
                                let val_opt = core
                                    .chan
                                    .downcast_ref::<Arc<funga_stroma_core::chan::state::ByteSnapCell>>()
                                    .and_then(|cell| cell.latest().map(|(_, b)| b.to_vec()))
                                    .or_else(|| match sys.erased(&core) {
                                        Some(Erased::State(st)) => st.latest().map(|(_, b)| b.to_vec()),
                                        _ => None,
                                    });
                                (kb, val_opt)
                            })
                            .collect()
                    }
                    None => sys
                        .family_keys_raw(kind, Some(mod_id))
                        .into_iter()
                        .map(|k| (k, None))
                        .collect(),
                };
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                let keys: Vec<Vec<u8>> = rows.iter().map(|(kb, _)| kb.clone()).collect();
                if seen_keys.as_ref() != Some(&keys) {
                    let encoded = rows.to_bytes();
                    // The guest removes the children of the others now.
                    coming.goes_through(&keys.iter().cloned().collect());
                    *seen_keys = Some(keys);
                    *seen_at = at;
                    *told = false;
                    return Some(Item::Family(encoded));
                }
                // A row that came and went between two looks is not coming any more.
                if *seen_at != at {
                    *seen_at = at;
                    coming.went_through(at);
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => return None,
                }
            }
            Trig::Conn {
                c,
                seen,
                seen_gen,
                listener,
                ..
            } => {
                let g = c.generation.load(Ordering::SeqCst);
                let b = c.breaks.load(Ordering::SeqCst);
                if b > *seen_gen {
                    *seen_gen = b;
                    return Some(Item::Break);
                }
                if let Some((m, bytes)) = c.latest()
                    && m.version != *seen
                {
                    *seen = m.version;
                    return Some(Item::State(bytes, 0));
                }
                match listener.poll_changed(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => {
                        if ga.inner_gen != g {
                            ga.inner_listener = None;
                            ga.inner_gen = g;
                        }
                        if ga.inner_listener.is_none()
                            && let Some(s) = c.slot()
                            && let Some(Erased::State(es)) = c.sys.erased(&s)
                        {
                            ga.inner_listener = Some(es.notifier().listener());
                        }
                        if let Some(il) = ga.inner_listener.as_mut()
                            && il.poll_changed(cx).is_ready()
                        {
                            continue;
                        }
                        return None;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod sandbox_unit_tests {
    use super::*;

    fn test_host_and_mod(hard: i64, soft: u64, strict: bool) -> (Host, Arc<ModShared>) {
        use funga_stroma_core::seam::RuntimeHostAccess;
        let app = funga_stroma::Runtime::stepped(77);
        let sys = System::new(app.host_rt().clone());
        let host = Host::new(sys, hard);
        let decl = decl::parse(&format!(
            r#"{{"module":"bud","format":2,"entry":"stroma2_enter","memory_strict":{strict},"memory_soft":{soft}}}"#
        ))
        .expect("decl parse");
        let m = host
            .prepare_decl(
                "bud",
                decl,
                LoadOpts::untrusted("bud").with_caps(ModuleCaps::untrusted()),
            )
            .expect("prepare_decl");
        // Keep exact soft/strict from test parameters rather than LoadOpts::untrusted defaults.
        *m.decl.write() = decl::parse(&format!(
            r#"{{"module":"bud","format":2,"entry":"stroma2_enter","memory_strict":{strict},"memory_soft":{soft}}}"#
        ))
        .expect("decl parse");
        (host, m)
    }

    #[test]
    fn budget_reserve_and_reserve_guest_never_overshoot_under_concurrency() {
        let (host, m) = test_host_and_mod(10_000, 8_000, true);
        let b = host.budget.clone();
        let threads = 8usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));
        let mut handles = Vec::new();
        for tid in 0..threads {
            let b = b.clone();
            let m = m.clone();
            let bar = barrier.clone();
            handles.push(std::thread::spawn(move || {
                bar.wait();
                for _ in 0..500 {
                    if tid % 2 == 0 {
                        if b.reserve(&m, 500).is_ok() {
                            assert!(m.account().total() <= 8_000, "soft overshoot: {}", m.account().total());
                            assert!(b.used() <= 10_000, "hard overshoot: {}", b.used());
                            std::thread::yield_now();
                            b.release(&m, 500);
                        }
                    } else if b.reserve_guest(&m, 500) {
                        assert!(
                            m.account().total() <= 8_000,
                            "guest soft overshoot: {}",
                            m.account().total()
                        );
                        assert!(b.used() <= 10_000, "guest hard overshoot: {}", b.used());
                        std::thread::yield_now();
                        assert!(b.reserve_guest(&m, -500));
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("thread join");
        }
        assert_eq!(m.account().total(), 0);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn budget_handles_u64_max_soft_and_release_underflow() {
        let (host, m) = test_host_and_mod(10_000, u64::MAX, true);
        let b = host.budget();
        // `u64::MAX` must not wrap negative as `i64`.
        assert!(b.reserve(&m, 1_000).is_ok());
        assert!(b.reserve_guest(&m, 2_000));
        assert_eq!(b.used(), 3_000);
        assert_eq!(m.account().host(), 1_000);
        assert_eq!(m.account().guest(), 2_000);

        // Over-releasing must clamp cleanly at 0 (never negative).
        b.release(&m, 50_000);
        assert_eq!(m.account().host(), 0);
        assert_eq!(b.used(), 0);

        // `release_all_guest` zeroes guest safely without going negative.
        b.release_all_guest(&m);
        assert_eq!(m.account().guest(), 0);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn fired_named_timer_keys_is_bounded_and_deduplicated() {
        let (_host, m) = test_host_and_mod(10_000_000, 10_000_000, true);
        let cap = m.caps.max_named_timers;
        {
            let mut fired = m.fired_named_timer_keys.lock();
            for i in 0..(cap * 3) {
                let key = format!("t-{i}");
                if !fired.iter().any(|k| k == &key) {
                    while fired.len() >= cap {
                        fired.pop_front();
                    }
                    fired.push_back(key);
                }
            }
        }
        assert!(m.fired_named_timer_keys.lock().len() <= cap);
        let taken = m.take_timer_sync().expect("timer sync");
        assert_eq!(taken.1.len(), cap);
        assert!(m.fired_named_timer_keys.lock().is_empty());
    }

    #[test]
    fn fuel_window_does_not_evict_unexpired_entries_after_1024_turns() {
        let (_host, m) = test_host_and_mod(10_000_000, 10_000_000, true);
        let cap = 50_000_000u64;
        let window_ms = 10_000u64;
        // Simulate 1_500 rapid turns of 40_000 fuel each (= 60_000_000 total) inside a single 10s window.
        for i in 0..1_500u64 {
            let now_ms = 1_000 + (i % 500);
            m.record_window_fuel(now_ms, 40_000, window_ms);
        }
        let rem = m.remaining_window_fuel(1_500, cap, window_ms);
        assert_eq!(
            rem, 0,
            "60M unexpired fuel across 1_500 turns in 10s window must exhaust 50M cap (remaining={rem})"
        );
        // After the full window expires (+ bucket rounding margin), fuel recovers cleanly.
        let rem_after = m.remaining_window_fuel(1_500 + window_ms + 1_000, cap, window_ms);
        assert_eq!(rem_after, cap);
    }

    #[test]
    fn cycling_open_and_drop_handles_does_not_grow_gen_maps() {
        let (_host, m) = test_host_and_mod(10_000_000, 10_000_000, true);
        let mut st = HostState::new(m.clone(), m.scope);
        for cycle in 1..=2_500u32 {
            let mut ow = funga_stroma::v2_wire::OutboxWriter::new();
            let wid = 10_000 + cycle;
            ow.write_open_slot(&funga_stroma::v2_wire::OpenSlotOp {
                handle: wid,
                kind: "bud/S@1",
                shape: 0,
                ns: &[],
                key: &[],
                flags: 1,
                shape_fp: 0,
            });
            ow.write_drop_handle(wid);
            let _ = st.apply_outbox(ow.finish(), EntryContext::Init);
        }
        assert!(
            st.handle_gens.len() <= m.caps.max_handles,
            "handle_gens leaked unboundedly across cycled wire IDs: len={}",
            st.handle_gens.len()
        );
    }

    #[test]
    fn host_window_around_ignores_unrelated_key_and_cleans_sub() {
        use funga_stroma::Codec as _;
        use funga_stroma_core::Key as _;
        let (host, m) = test_host_and_mod(10_000_000, 10_000_000, true);
        let ns = vec![funga_stroma_core::system::MANAGED_FAMILY_NS_TAG];
        let fam = m.sys.family_scoped("ext/Row@1", &ns);
        let writer = m.sys.new_actor("ext-writer", m.sys.root);
        m.sys.claim_family_owner(&fam, m.sys.root).expect("claim owner");
        m.sys.claim_family_writer(&fam, writer.id).expect("claim writer");
        let ka = "a".to_string().encode_key();
        let kb = "b".to_string().encode_key();
        m.sys
            .family_put_raw(&fam, writer.id, ka.clone(), &1u64.to_bytes())
            .expect("put a");
        m.sys
            .family_put_raw(&fam, writer.id, kb.clone(), &1u64.to_bytes())
            .expect("put b");
        host.grants().grant("bud", "ext/Row@1", Dir::Read, None, "test");

        let mut st = HostState::new(m.clone(), m.scope);
        let mut ow = funga_stroma::v2_wire::OutboxWriter::new();
        ow.write_open_slot(&funga_stroma::v2_wire::OpenSlotOp {
            handle: 1,
            kind: "bud/WindowSpec@1",
            shape: 0,
            ns: &[],
            key: &[],
            flags: 1,
            shape_fp: 0,
        });
        let spec_bytes = funga_stroma::WindowSpec::around("a".to_string(), 0, 0).to_bytes();
        ow.write_publish_raw(0, 1, false, &spec_bytes);
        ow.write_register_window(&funga_stroma::v2_wire::RegisterWindowOp {
            window_id: 1,
            fh: 0,
            kind: "ext/Row@1",
            mode: funga_stroma::v2_wire::WINDOW_MODE_AROUND,
            limit: 1,
            spec_slot_handle: 1,
            optional: false,
            range: Default::default(),
        });
        st.apply_outbox(ow.finish(), EntryContext::Init).expect("init outbox");
        st.commit_init_turn();
        st.in_init = false;

        let (fl_opt, _sl_opt, _replaced) = st.window_listeners(1);
        let mut fl = fl_opt.expect("fam listener");
        let init_u = st.eval_window_update(1, false).expect("init update");
        assert!(init_u.granted, "expected granted window");
        assert_eq!(init_u.rows, vec![(ka.clone(), 1u64.to_bytes())]);
        let fp0 = st.peek_window_fingerprint(1);
        fl.mark_seen();
        assert_eq!(fam.range_sub_count(), 1);

        // Unrelated key B changes must not wake listener, change fingerprint, or emit update.
        for v in 2..=5u64 {
            m.sys
                .family_put_raw(&fam, writer.id, kb.clone(), &v.to_bytes())
                .expect("put b");
        }
        assert!(!fl.has_changed(), "key B must not wake window around A");
        assert_eq!(st.peek_window_fingerprint(1), fp0, "fingerprint must not move on key B");
        assert!(st.eval_window_update(1, false).is_none(), "no update on key B");

        // In-range key A change must wake listener, change fingerprint, and emit update.
        m.sys
            .family_put_raw(&fam, writer.id, ka.clone(), &9u64.to_bytes())
            .expect("put a");
        assert!(fl.has_changed(), "key A must wake window around A");
        assert_ne!(st.peek_window_fingerprint(1), fp0);
        let u2 = st.eval_window_update(1, false).expect("update on key A");
        assert_eq!(u2.rows, vec![(ka, 9u64.to_bytes())]);

        // Dropping HostState unregisters the range subscription immediately.
        drop(fl);
        drop(st);
        assert_eq!(fam.range_sub_count(), 0, "HostState drop must remove range sub");
    }
}
