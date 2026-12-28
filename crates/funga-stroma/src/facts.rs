//! Published runtime, module, slot, log, clock, health, and supervision fact and query wire types.
//!
//! Lives in `funga-stroma` so native plugins and `wasm32-unknown-unknown` guest modules import
//! the same wire types (`use funga_stroma::facts::*;`) without duplicating struct definitions.
use crate::{Codec, Message, RefusalReason, State, TimeReading};
use std::collections::BTreeMap;

// Time & Clock (`core/Now@1`, `core/WallNow@1`, `core/Time@1`, `core/ClockFacts@1`)

/// Request the runtime's current monotonic timestamp in nanoseconds (`core/Now@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/Now@1", key = (), reply = u64)]
pub struct NowReq;

/// Request the runtime's current wall-clock timestamp in nanoseconds since Unix epoch (`core/WallNow@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/WallNow@1", key = (), reply = i64)]
pub struct WallNowReq;

/// Request both monotonic and wall-clock readings together (`core/Time@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/Time@1", key = (), reply = TimeReading)]
pub struct TimeReq;

/// Published clock jump and time-service facts (`core/ClockFacts@1`).
///
/// Persists in host state so a diagnostic module loaded after a wall-clock jump still observes
/// `wall_jumps`, `last_jump_ns`, and `last_jump_mono_ms`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/ClockFacts@1", key = ())]
pub struct ClockFacts {
    /// Total number of wall-clock jumps observed or injected since runtime start.
    pub wall_jumps: u64,
    /// Signed magnitude (nanoseconds) of the most recent wall-clock jump.
    pub last_jump_ns: i64,
    /// Monotonic runtime timestamp (milliseconds) when the most recent wall-clock jump occurred.
    pub last_jump_mono_ms: u64,
    /// Total explicit `NowReq` / `WallNowReq` / `TimeReq` queries served by `TimePlugin`.
    pub time_queries: u64,
}

// Randomness (`core/RandomBytes@1`)

/// Request up to 4096 cryptographically random bytes (`core/RandomBytes@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/RandomBytes@1", key = (), reply = Vec<u8>)]
pub struct RandomBytesReq(pub u32);

// Health (`core/Health@2`, `core/HealthPing@2`)

/// Published runtime health and heartbeat state (`core/Health@2`).
///
/// On a real runtime it beats only while somebody declared to read it, so the first value a new reader sees can be old; the
/// next comes at once. Ask with [`HealthPing`] to know about this moment.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/Health@2", key = ())]
pub struct HealthState {
    /// Explicit `HealthPing` requests answered.
    pub pings: u64,
    /// Monotonic timestamp (ns) of the last `HealthPing`.
    pub last_ping_ns: u64,
    /// Heartbeats so far, each `HealthPlugin::tick_interval` after the last, counted only while somebody reads this state
    /// (on a stepped runtime always). That it grows is a sign of life; it is no measure of time.
    pub ticks: u64,
    /// Monotonic runtime uptime (ms) at the latest tick or ping.
    pub uptime_ms: u64,
    /// Monotonic timestamp (ms) of the latest heartbeat tick.
    pub last_tick_mono_ms: u64,
}

/// Explicit health ping request (`core/HealthPing@2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/HealthPing@2", key = (), reply = HealthState)]
pub struct HealthPing;

// Logging (`core/Log@1`, `core/LogHistory@2`)

/// Log entry message (`core/Log@1`). Logging requires no permission grant.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/Log@1", key = (), reply = ())]
pub struct LogEntry {
    pub module: String,
    pub message: String,
}

/// Per-module dropped log lines and bytes recorded when a module exceeds its logging budget.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub struct LogDropCounts {
    pub dropped_lines: u64,
    pub dropped_bytes: u64,
}

/// Recent log entries and per-module budget drop counters captured by `LogPlugin` (`core/LogHistory@2`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/LogHistory@2", key = ())]
pub struct LogHistory {
    pub entries: Vec<LogEntry>,
    pub total_lines: u64,
    pub total_dropped_lines: u64,
    pub total_dropped_bytes: u64,
    pub dropped_by_module: BTreeMap<String, LogDropCounts>,
}

// Per-Module Facts (`core/ModuleFacts@2`)

/// Bounded ring entry recording a recent permission refusal on a module.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct PermissionRefusalEntry {
    pub kind: String,
    pub direction: String,
    pub reason: RefusalReason,
    pub at_mono_ms: u64,
}

/// Published per-module health, memory, permission, timer, boundary, and wait facts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct ModuleFacts {
    pub id: u32,
    pub name: String,
    /// Lowercase 64-character hex SHA-256 of the loaded WASM binary (empty for synthetic/non-binary loads).
    pub wasm_sha256: String,
    /// Module version string from `#[funga_stroma::module(..., version = "...")]` / `custom "stroma-decl"`.
    pub declared_version: String,
    pub status: String,
    pub instance_gen: u64,
    /// Monotonic timestamp (ms) of the module's first trap, handler error, or setup failure since load.
    pub first_failure_at_ms: Option<u64>,
    pub last_error: Option<String>,
    pub runs: u64,
    pub traps: u64,
    pub errors: u64,
    pub restarts: u64,
    pub requested_restarts: u64,
    pub kills: u64,
    pub limit_kills: u64,
    pub cpu_ns: u64,
    pub throttled_ns: u64,
    pub paused_now: bool,
    /// Time (ms) spent inside guest calls or awaiting outbound calls.
    pub in_call_ms: u64,
    /// Time (ms) spent queued waiting for a scheduler/engine turn.
    pub waiting_turn_ms: u64,
    pub call_slot_waits: u64,
    pub missing_dep_waits: u64,
    /// What this module is currently waiting on (e.g. `"call:store/Get@1"`, `"permission:..."`, `"dep:..."`, `"call_slot"`).
    pub waiting_on: Option<String>,
    pub live_handles: u64,
    pub guest_bytes: u64,
    pub host_bytes: i64,
    pub memory_bytes: u64,
    pub host_peak_bytes: i64,
    pub objects: u64,
    /// Allocations refused by the module or host memory budget.
    pub memory_refused: u64,
    /// Permission refusals by reason.
    pub perm_no_grant: u64,
    pub perm_revoked: u64,
    pub perm_rate_limited: u64,
    /// Bounded ring of the most recent permission refusals for this module.
    pub recent_refusals: Vec<PermissionRefusalEntry>,
    /// Per-module log lines and bytes dropped by the host logging budget.
    pub log_dropped_lines: u64,
    pub log_dropped_bytes: u64,
    /// Undecodable messages/states and shape/face denials attributed to this reading/importing module.
    pub decode_failures: u64,
    pub face_denials: u64,
    /// Handlers suspending while holding uncommitted staged writes/sends.
    pub staged_suspensions: u64,
    pub max_staged_suspensions: u64,
    /// Timers armed and fired by this module.
    pub timers_armed: u64,
    pub timers_fired: u64,
    pub ticks: u64,
    /// Boundary traffic counters (`Boundary`).
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub calls_in: u64,
    pub calls_out: u64,
    pub dep_sends: u64,
    pub dep_skips: u64,
    pub host_copy_bytes: u64,
    pub family_abi_calls: u64,
}

/// Published per-module facts table (`core/ModuleFacts@2`).
///
/// Gathered while somebody declared to read it. The first value a new reader sees can be old; a new one is gathered at once.
/// Who must know about this moment asks: [`ModuleFactsReq`].
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/ModuleFacts@2", key = ())]
pub struct ModuleFactsState {
    pub modules: BTreeMap<String, ModuleFacts>,
}

/// Query a module's lifecycle status string by name (`core/ModuleStatus@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/ModuleStatus@1", key = (), reply = String)]
pub struct ModuleStatusReq(pub String);

/// Diagnostic request for a module's full crash trace (`core/CrashTrace@1`; requires explicit `Call` grant).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/CrashTrace@1", key = (), reply = Option<String>)]
pub struct CrashTraceReq(pub String);

/// Query a single module's [`ModuleFacts`] by name (`core/ModuleFactsReq@2`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/ModuleFactsReq@2", key = (), reply = Option<ModuleFacts>)]
pub struct ModuleFactsReq(pub String);

// All-Slot Facts (`core/SlotFacts@1`)

/// Published operational and call-latency counters for a single slot (native plugin or WASM module).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct SlotFactsEntry {
    pub kind: String,
    pub key_hex: String,
    pub shape: String,
    pub status: String,
    pub owner_module: Option<String>,
    pub accepted: u64,
    pub answered: u64,
    pub failed: u64,
    pub timed_out: u64,
    pub drops_full: u64,
    pub dropped_oldest: u64,
    pub superseded: u64,
    pub max_depth: u64,
    pub decode_failures: u64,
    pub noop_publishes: u64,
    pub calls: u64,
    pub inflight: u64,
    pub max_call_ms: u64,
    pub total_call_us: u64,
}

/// Published slot & runtime-wide health counters (`core/SlotFacts@1`; covers native plugins + WASM modules).
///
/// Gathered while somebody declared to read it. The first value a new reader sees can be old; a new one is gathered at once.
/// Who must know about this moment asks: [`SlotFactsReq`].
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/SlotFacts@1", key = ())]
pub struct SlotFactsState {
    pub slots: BTreeMap<String, SlotFactsEntry>,
    pub total_submitted: u64,
    pub total_answered: u64,
    pub total_failed: u64,
    pub total_refused: u64,
    pub total_dropped: u64,
    pub total_silent: u64,
    pub total_noop_publishes: u64,
    pub total_decode_failures: u64,
    pub uncommitted_timer_wait_errors: u64,
    pub commit_send_failures: u64,
    pub snapshot_held_bytes: u64,
    pub total_charged_host_bytes: i64,
    pub grant_checks: u64,
    pub grant_denials: u64,
    pub grant_version: u64,
}

/// Explicit request to refresh and return [`SlotFactsState`] immediately (`core/SlotFactsReq@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/SlotFactsReq@1", key = (), reply = SlotFactsState)]
pub struct SlotFactsReq;

// Per-Actor Facts (`core/ActorFacts@1`)

/// Published operational and health counters for a single runtime actor (native plugin or WASM module).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct ActorFactsEntry {
    pub actor_id: u64,
    pub owner_module: Option<String>,
    pub label: String,
    pub runs: u64,
    pub errors: u64,
    pub crashes: u64,
    pub restarts: u64,
    pub skipped_missing_dep: u64,
    pub failed_missing_dep: u64,
    pub waited_missing_dep: u64,
    pub stale_dropped: u64,
    pub staged_suspensions: u64,
    pub max_staged_suspensions: u64,
    pub last_error: Option<String>,
}

/// Published per-actor health counters (`core/ActorFacts@1`; covers native plugins and WASM modules).
///
/// Gathered while somebody declared to read it. The first value a new reader sees can be old; a new one is gathered at once.
/// Who must know about this moment asks: [`ActorFactsReq`].
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/ActorFacts@1", key = ())]
pub struct ActorFactsState {
    pub actors: BTreeMap<u64, ActorFactsEntry>,
}

/// Explicit request to refresh and return [`ActorFactsState`] immediately (`core/ActorFactsReq@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/ActorFactsReq@1", key = (), reply = ActorFactsState)]
pub struct ActorFactsReq;

// Supervision (`core/Supervision@2`, `core/SupervisionCmd@2`)

/// Published supervision state (`core/Supervision@2`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/Supervision@2", key = ())]
pub struct SupervisionState {
    pub failures: BTreeMap<String, u32>,
    pub quarantined: Vec<String>,
    /// Modules observed running inside a guest call longer than `slow_call_threshold`
    /// (name -> elapsed in-call ms). Observational only.
    pub slow_calls: BTreeMap<String, u64>,
    /// Modules observed queued waiting for an engine call slot longer than `slow_call_threshold`
    /// (name -> elapsed queued ms).
    pub queued_call_waits: BTreeMap<String, u64>,
    /// Count of manual kills issued via `SupervisionCmd::Kill`.
    pub manual_kills: u64,
}

/// Supervision control commands (`core/SupervisionCmd@2`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/SupervisionCmd@2", key = (), reply = Result<SupervisionState, String>)]
pub enum SupervisionCmd {
    Tick,
    Kill { module: String, reason: String },
    ReportFailure { module: String, reason: String },
    Unquarantine { module: String },
    GetState,
}

// Store Operational Facts (`store/Stats@1`)

/// Operational and latency statistics published by a storage plugin (`store/Stats@1`).
///
/// Keyed by the storage plugin mount key (e.g. `"main"` or `()`) so slow or failing store
/// operations are visible to diagnostic modules.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "store/Stats@1")]
pub struct StoreStats {
    pub ops: u64,
    pub puts: u64,
    pub gets: u64,
    pub batches: u64,
    pub deletes: u64,
    pub lists: u64,
    pub scans: u64,
    pub errors: u64,
    pub fulls: u64,
    /// Post-commit sync or backing cleanup warnings reported by the storage plugin.
    pub unconfirmed_syncs: u64,
    pub max_op_ms: u64,
    pub total_op_us: u64,
    pub inflight: u64,
}

// Loader Import Bindings (`core/BindingFacts@1`, `core/BindingFactsReq@1`)

/// One active loader import binding (`core/BindingFacts@1`), recording both ends:
/// - Importer end: `(importer_module, declared_kind, declared_key_hex, direction)`
/// - Target end: `(target_kind, target_key_hex, target_owner_module)`
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct BindingFactEntry {
    /// Loaded module instance whose import was rebound at load (`LoadOpts::bind_import`).
    pub importer_module: String,
    /// Kind name as declared in the importer's `"stroma-decl"` (e.g. `"net/Out@1"`).
    pub declared_kind: String,
    /// Hex-encoded `SortEncode` key declared by the importer (`""` for wildcard/all keys).
    pub declared_key_hex: String,
    /// Bound direction (`"*"`, `"call"`, `"read"`, `"subscribe"`, etc.).
    pub direction: String,
    /// Target kind name in the runtime after loader rebinding (e.g. `"recorder:net/Out@1"`).
    pub target_kind: String,
    /// Hex-encoded `SortEncode` target key after loader rebinding (`""` if unchanged/passthrough).
    pub target_key_hex: String,
    /// Loaded module instance currently owning/serving the target end, if any (`None` if native/unowned).
    pub target_owner_module: Option<String>,
    /// Slot/family shape (`"state"`, `"request"`, `"event"`, `"family"`).
    pub shape: String,
    /// Verified 64-bit `KIND_FP` wire-shape fingerprint (`0` if unspecified).
    pub fingerprint: u64,
}

/// Published loader import-binding facts (`core/BindingFacts@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/BindingFacts@1", key = ())]
pub struct BindingFactsState {
    pub bindings: Vec<BindingFactEntry>,
}

/// Explicit request to refresh and return [`BindingFactsState`] immediately (`core/BindingFactsReq@1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "core/BindingFactsReq@1", key = (), reply = BindingFactsState)]
pub struct BindingFactsReq;
