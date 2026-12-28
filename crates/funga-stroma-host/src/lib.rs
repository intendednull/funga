//! Loads WebAssembly modules into a [`funga_stroma`] runtime while it runs, with Wasmtime as the engine.
//!
//! ```ignore
//! let host = Host::attach(&rt)?;
//! host.grants().allow_state::<Bonus>("counter", "host")?;
//! let counter = host.load_file("example_counter.wasm").name("counter").start(Duration::from_secs(10))?;
//! let total = rt.block_on(counter.ask(Step(5)))??;
//! ```
//!
//! A module begins with limits on memory, work, time and logging, and with no permission; see [`Host::attach`]. How to write one, and
//! the whole of this example, is in the guide of `funga-stroma`, in the chapter on modules.
//!
//! **Load only modules you trust for now.** Permissions and limits are there and are being hardened; until this note is gone, don't
//! rely on them against a module written to break them.
//!
//! Where things are:
//! - [`attach`]: the short way in, as above.
//! - [`module`], [`manager`], [`perm`], [`wt`]: the same in full: hosts, options and limits, loading and swapping, permissions and
//!   policies, the engine and its settings.
//! - [`decl`]: what a module says of itself, read without running it.
//! - [`core_plugins`]: the plugins that serve modules: clock, random, log, health, facts, supervision.
//!
//! On `wasm32`, for a host in a browser, there is no Wasmtime, and `attach`, `manager` and `wt` are missing. With the feature
//! `custom-engine` an engine of your own takes its place, through the module `engine`.
pub mod decl;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod gate;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod guest;
pub(crate) mod locks;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub mod module;
pub mod native;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod opt;
pub mod perm;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod proxy;

#[cfg(not(target_arch = "wasm32"))]
pub mod attach;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub mod core_plugins;
#[cfg(not(target_arch = "wasm32"))]
pub mod manager;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod modthread;
#[cfg(not(target_arch = "wasm32"))]
pub mod wt;

#[cfg(not(target_arch = "wasm32"))]
pub use attach::{Grant, Grants, Host, HostBuilder, HostError, Loaded, LoadedAt, ModuleLoad, ModuleSource};
pub use decl::{
    DEFAULT_UNTRUSTED_MEMORY_SOFT, DeclDiff, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS, ModuleBinaryInfo,
    WasmGateLimits, cap_wasm_memory_max_bytes, sha256_hex,
};
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub use guest::BoundarySnapshot;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub use module::{
    AccountSnapshot, BudgetSnapshot, ClockKind, LogBudget, ModHandle, ModHealthSnapshot, ModuleCaps, ModuleFacts,
    SwapCompile, SwapReport,
};
pub use perm::{MAX_RATE_LIMIT_CALLS, RateLimit};
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub use proxy::ConnCounterSnapshot;
#[cfg(not(target_arch = "wasm32"))]
pub use wt::{WtEngineCounterSnapshot, replay_recording, replay_recording_with_limits};

/// Sealed embedding surface for plugging in a non-Wasmtime WASM engine
/// (no WASM imports, no `i64` exports).
///
/// Enabling `custom-engine` does not widen what ordinary plugins can reach:
/// - `HostState` has no public fields or methods (never exposes `System` or `ModShared`).
/// - [`EngineState::open`], [`load_with_factory`], and [`swap_with_factory_async`] require a
///   [`funga_stroma::EngineCap`] minted once alongside the `Runtime`
///   (`Runtime::from_seam_with_engine`, `Runtime::stepped_with_engine`, or
///   `RuntimeBuilder::build_with_engine`); it is `!Copy`, `!Clone`, runtime-bound, and has no
///   public constructor.
/// - [`load_with_factory`] returns an opaque [`EngineMod`] handle rather than `Arc<ModShared>`.
/// - [`load_with_factory`] and [`swap_with_factory_async`] read declarations and validate the
///   module binary directly from `wasm_bytes` via [`crate::decl::read_v2_module`], so callers cannot
///   supply custom import lists or declarations.
#[cfg(feature = "custom-engine")]
pub mod engine {
    use crate::module::{Host, LoadOpts, SwapCompile, SwapReport};
    use std::sync::Arc;

    pub use crate::guest::{
        EngineState, EnterOutcome, FactoryFut, GFut, Guest, GuestErr, GuestFactory, HostState, HostStateGuard,
        MAX_KEY_LEN, MAX_KIND_LEN, MAX_LOG_LEN, MAX_PAYLOAD_LEN, MAX_RANDOM_LEN, MAX_SPEC_LEN, MAX_WIRE_ID,
        STATUS_CALL_ERR, STATUS_OK, STATUS_ONEWAY_OK,
    };
    pub use crate::module::{ClockKind, EngineMod, SwapCompile as EngineSwapCompile, SwapReport as EngineSwapReport};

    /// Load a WASM module onto `host` using an external [`GuestFactory`].
    ///
    /// Requires the `&funga_stroma::Runtime` matching `host` and its `&funga_stroma::EngineCap`.
    /// Returns an opaque [`EngineMod`] handle rather than `Arc<ModShared>`.
    /// Declarations and WASM imports are extracted from `wasm_bytes` via
    /// [`crate::decl::read_module`], matching the native Wasmtime loader.
    pub fn load_with_factory(
        rt: &funga_stroma::Runtime,
        host: &Host,
        cap: &funga_stroma::EngineCap,
        wasm_bytes: &[u8],
        factory: Arc<dyn GuestFactory>,
        opts: LoadOpts,
    ) -> Result<EngineMod, String> {
        crate::module::load_with_factory_inner(rt, host, cap, wasm_bytes, factory, opts)
    }

    /// Hot-swap a running WASM module on `host` using an external [`GuestFactory`].
    ///
    /// Requires the `&funga_stroma::Runtime` matching `host` and its `&funga_stroma::EngineCap`.
    /// Declarations and WASM imports are extracted from `wasm_bytes` via
    /// [`crate::decl::read_module`] and verified against slot ownership, provider liveness, and
    /// grants before stopping the running instance.
    pub async fn swap_with_factory_async(
        rt: &funga_stroma::Runtime,
        host: &Host,
        cap: &funga_stroma::EngineCap,
        m: &EngineMod,
        wasm_bytes: &[u8],
        factory: Arc<dyn GuestFactory>,
        compile: SwapCompile,
    ) -> Result<SwapReport, String> {
        crate::module::swap_with_factory_inner(rt, host, cap, m, wasm_bytes, factory, compile).await
    }

    /// Deterministically replay a `.strec` recording on an external [`GuestFactory`],
    /// verifying interface version, library version, module binary SHA-256, and byte-exact `Outbox`
    /// outputs on every recorded entry.
    pub async fn replay_recording_with_factory(
        rt: &funga_stroma::Runtime,
        host: &Host,
        cap: &funga_stroma::EngineCap,
        wasm_bytes: &[u8],
        rec_bytes: &[u8],
        factory: Arc<dyn GuestFactory>,
    ) -> Result<Vec<Vec<u8>>, String> {
        crate::module::replay_recording_with_factory_inner(rt, host, cap, wasm_bytes, rec_bytes, factory).await
    }
}

#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub use core_plugins::{
    ActorFactsEntry, ActorFactsReq, ActorFactsState, BindingFactEntry, BindingFactsReq, BindingFactsState, ClockFacts,
    CoreFace, CorePlugins, CrashTraceReq, HealthFace, HealthPing, HealthPlugin, HealthState, LogDropCounts, LogEntry,
    LogFace, LogHistory, LogPlugin, ModuleFactsReq, ModuleFactsState, ModuleLoaderFace, ModuleLoaderPlugin,
    ModuleStatusReq, NowReq, PermissionRefusalEntry, RandomBytesReq, RandomFace, SeededRandomPlugin, SlotFactsEntry,
    SlotFactsReq, SlotFactsState, SupervisionCmd, SupervisionConfig, SupervisionFace, SupervisionPlugin,
    SupervisionState, TimeFace, TimePlugin, TimeReq, WallNowReq,
};
#[cfg(not(target_arch = "wasm32"))]
pub use core_plugins::{RandomPlugin, fill_os_csprng};
