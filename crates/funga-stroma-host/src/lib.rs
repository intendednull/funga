//! `funga-stroma-host` — Engine-neutral WASM module host, lifecycle manager, and `CorePlugins`.
//!
//! Layout:
//! - No UI, window, renderer, input, storage, or network dependencies.
//! - The engine-neutral core (`decl`, `perm`, `guest`, `proxy`, `module`, `native`, `opt`,
//!   `core_plugins`) compiles on both native targets and `wasm32-unknown-unknown`.
//! - The Wasmtime engine (`wt`) and OS-thread scheduling (`manager`, `modthread`) compile on
//!   native targets (`#[cfg(not(target_arch = "wasm32"))]`).
//! - External engines (such as a browser Worker/SAB host) plug in through the sealed [`engine`]
//!   surface (feature `custom-engine` + `funga_stroma::EngineCap`), which does not expose
//!   `System` or `ModShared` and does not widen what ordinary plugins can reach.
pub mod decl;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod guest;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub mod module;
pub mod native;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod opt;
pub mod perm;
#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub(crate) mod proxy;

#[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
pub mod core_plugins;
#[cfg(not(target_arch = "wasm32"))]
pub mod manager;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod modthread;
#[cfg(not(target_arch = "wasm32"))]
pub mod wt;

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
