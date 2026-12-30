//! `funga-stroma` — actor library for native and WASM guest targets (`wasm32-unknown-unknown`).
//!
//! Application, plugin, component, and view code uses the same types, derives, traits, and
//! handler signatures on both native and WASM.
//!
//! New to Stroma? Start with the [`guide`].
extern crate self as funga_stroma;

pub mod codec;
pub mod decl;
pub mod facts;
#[cfg(all(feature = "faults", any(not(target_arch = "wasm32"), feature = "host")))]
pub mod faults;
#[cfg(any(doc, doctest))]
pub mod guide;
pub mod handler;
pub mod handles;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod owner;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use owner::WatchOwner;
pub mod params;
pub mod pass;
pub mod plugin;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub mod post;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use post::{Post, PostFacts};
#[doc(hidden)]
pub mod v2_wire;

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
mod clock_mark;
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
pub mod guest_rt;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub(crate) mod native_rt;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod pass_order;
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
mod state_check;

// Re-export derive macros and module attribute macro.
pub use funga_stroma_macros::{Codec, Event, Face, Inputs, Key, Message, State, module};

// Public API re-exports.
pub use codec::{
    BoundedEncoder, Bytes, CallError, Cause, Codec, DecodeError, EventKind, EventShape, FamilyChange, FamilyChangeKind,
    InKind, IntoKey, Key, KeyType, Kind, Meta, MovedData, Reader, Refusal, RefusalReason, RequestKind, RequestShape,
    ShapeTag, SharedBacking, SnapshotBacking, SortDecode, SortEncode, StateData, StateKind, StateOut, StateShape,
    Status, TimeReading,
};
#[doc(hidden)]
pub use codec::{
    FP_OFFSET, FP_PRIME, fp_combine_1, fp_combine_2, fp_finish, fp_kind, fp_mix_bytes, fp_mix_str, fp_mix_u8,
    fp_mix_u64, fp_tag,
};
pub use facts::{
    ActorFactsEntry, ActorFactsReq, ActorFactsState, BindingFactEntry, BindingFactsReq, BindingFactsState, ClockFacts,
    CrashTraceReq, HealthPing, HealthState, LogDropCounts, LogEntry, LogHistory, ModuleFacts, ModuleFactsReq,
    ModuleFactsState, ModuleStatusReq, NowReq, PermissionRefusalEntry, RandomBytesReq, SlotFactsEntry, SlotFactsReq,
    SlotFactsState, SupervisionCmd, SupervisionState, TimeReq, WallNowReq,
};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use funga_stroma_core::FamilyChanges;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use funga_stroma_core::chan::request::QueueLimits;
pub use funga_stroma_wire::Queue;
pub use handler::{
    GroupHandler, GroupTrigger, Handler, IntoWiring, LocalGroupHandler, PairGroupHandler, PairLocalGroupHandler,
};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use handles::RangeWatch;
pub use handles::{
    ActorRef, AskFut, Emit, EventRead, Exportable, Face, FaceField, FamFut, FamilyDelta, FamilyHandle,
    FamilyRangeResult, FamilyRead, FamilySlot, GrantedInstancesHandle, LogRead, LogSlot, OwnerId, PluginHandle, Read,
    SendFut, StateSlot, To, ToFamily, WindowHandle, WindowSpec, prefix,
};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use params::Declined;
pub use params::{
    Asker, Batch, BatchItem, BundleField, Config, Ctx, Dep, GrantedInstances, GrantedInstancesDep, HandedOn,
    HandlerErr, In, IntoHandlerError, Local, LocalInit, Opt, OptWatch, OptWatchFamily, OptWindow, OptWindowDep, Out,
    Param, ParamMeta, ParamWire, Reply, Ret, Watch, WatchFamily, Window, WindowDep, local, local_default, local_with,
};
#[doc(hidden)]
pub use params::{IsLocal, NotLocal};
pub use pass::{ChainTuple, PassMode};
pub use plugin::{
    DeclineTarget, EntryRet, GroupBuilder, GroupSlots, KeyedPlugins, LocalGroupBuilder, LongWork, MemberFamily,
    PairGroupBuilder, PairLocalGroupBuilder, Plugin, Setup, SetupError, qualify_kind,
};

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use codec::{EventOverload, EventRecv, Overload};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use funga_stroma_core::rt_test::{SettleOutcome, TraceEvent};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use funga_stroma_core::seam::{AwaitPoint, AwaitPointKind, CrashAction, Instant, TimerClass, WallClockHandle};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use funga_stroma_core::{
    ActorEnding, ActorFacts, DEFAULT_STAGED_TELL_SENDER_SHARE_PCT, DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT, SlotFacts,
};
#[cfg(feature = "host")]
pub use native_rt::EngineCap;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use native_rt::{
    CrashRestartMode, CrashSweepEntry, CrashSweepReport, DeclineCounts, NativeTasks, Runtime, RuntimeApp, RuntimeEnd,
    RuntimeSnapshot, SnapshotBuilder, TestRuntime, crash_sweep_await_points, one_shot_crash_hook,
};
#[cfg(not(target_arch = "wasm32"))]
pub use native_rt::{NativeArrangement, RuntimeBuilder};

/// Parse a plain, versioned JSONL trace (`{"v":1,...}`) emitted by [`TestRuntime::trace_jsonl`].
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub fn parse_trace_jsonl(input: &str) -> Result<Vec<TraceEvent>, String> {
    funga_stroma_core::rt_test::TestExec::parse_trace_jsonl(input)
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
pub use guest_rt::{GuestAccounting, guest_accounting, module_name, spawn_guest_task};

/// Hidden entry hook called by `#[funga_stroma::module(...)]`.
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
#[doc(hidden)]
pub fn __guest_set_entry(f: fn(&mut Setup) -> Result<(), SetupError>, stop: Option<fn()>) {
    guest_rt::set_entry(f, stop);
}

/// Async sleep usable inside any `async fn` handler on both host (virtual clock in stepped
/// `Runtime`, real timer in real/browser `Runtime`) and WASM guest (host-scheduled timer).
/// Returns `Err` if clock or sleep access is refused.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub fn sleep(
    d: std::time::Duration,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), CallError>> + Send + 'static>> {
    native_rt::sleep_native(d)
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
pub fn sleep(d: std::time::Duration) -> guest_rt::SleepFut {
    guest_rt::sleep_guest(d)
}

/// Async periodic timer sleep.
/// Behaves like [`sleep`] in real runtimes, while stepped `Runtime::run_until_settled` reports
/// periodic timers separately from one-shot timers (`pending_periodic_timers` vs
/// `pending_oneshot_timers`) so modules with periodic loops settle cleanly.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub fn sleep_periodic(
    d: std::time::Duration,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), CallError>> + Send + 'static>> {
    native_rt::sleep_periodic_native(d)
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
pub fn sleep_periodic(d: std::time::Duration) -> guest_rt::SleepFut {
    guest_rt::sleep_periodic_guest(d)
}

/// Schedule a named one-shot delayed message delivery via one-way `target.tell` after `delay`.
///
/// Arming the same `key` again replaces and cancels any earlier pending timer with that `key`,
/// preventing re-arm buildup and supporting debounce. Use [`cancel_timer`] to cancel a pending
/// timer by `key`.
///
/// Works on both host and `wasm32` guest and is safe inside any handler. When called inside an
/// active handler `WriteTxn`, the arm or replacement is staged and takes effect only if the
/// handler finishes with `Ok` (leaving any earlier live timer untouched on `Err`, panic, trap,
/// or crash). Uses `TimerClass::OneShot` so stepped runtimes report it in
/// `SettleOutcome::pending_oneshot_timers`.
pub fn after<M>(key: &str, delay: std::time::Duration, target: To<M>, msg: M) -> Result<(), CallError>
where
    M: RequestKind + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::after_native(key, delay, target, msg)
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::after_guest(key, delay, target, msg)
    }
}

/// Run `f` when this handler's work commits: for handing data to something outside slots (a
/// task queue, lock, or channel) that would otherwise observe it even if the handler failed.
///
/// - When: once, after the handler's writes and sends take effect and before its caller gets a
///   reply; multiple callbacks run in call order. Not called if the handler errors, crashes,
///   declines, or stops before commit (then `f` is dropped). In `build`, runs when `build`'s
///   writes commit. Outside a handler (a native task, a test, or another `f`), runs immediately
///   before `at_commit` returns.
/// - How: on the committing thread, with no lock held. It delays the actor, so keep it short
///   and non-blocking.
/// - Limits: the handler is over, so actions here are not atomic. Writing to a state or family
///   is refused (`RefusalReason::NotOwner`). A send goes out immediately under the plugin's
///   grants, and a full queue returns `Full` (send in the handler instead). A panic undoes
///   nothing and does not stop later callbacks; it is counted and logged with
///   `Runtime::commit_send_failures`.
///
/// Native only. In a WASM guest module it always returns an error and drops `f`; send a message
/// instead.
pub fn at_commit(f: impl FnOnce() + Send + 'static) -> Result<(), CallError> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::at_commit_native(f);
        Ok(())
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        drop(f);
        Err(CallError::Failed(
            "a module cannot do something at the commit: everything it can reach is a slot, so send a message, which goes with the commit".into(),
        ))
    }
}

/// Cancel a pending named handler timer previously armed with [`after`] under `key`.
///
/// Returns `Ok(true)` if a pending timer with `key` was armed and will be cancelled (staged if
/// called inside an active handler `WriteTxn`, so an `Err`/rollback leaves the earlier timer
/// intact), or `Ok(false)` if no timer with `key` was live.
pub fn cancel_timer(key: &str) -> Result<bool, CallError> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::cancel_timer_native(key)
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::cancel_timer_guest(key)
    }
}

/// Transition the current module cleanly into a halted `Failed(reason)` state without triggering
/// a crash-restart loop (for example, on corrupt or version-mismatched stored data during
/// persistence restore). On host plugins, logs the fatal diagnostic reason.
pub fn halt_failed(reason: &str) {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::halt_failed_native(reason);
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::halt_failed_guest(reason);
    }
}

/// Current monotonic runtime clock in nanoseconds (never goes backwards; virtual time in stepped `Runtime`).
#[inline(always)]
pub fn now_ns() -> u64 {
    monotonic_now_ns()
}

/// Monotonic clock reading in nanoseconds (never goes backwards; drives timers and timeouts).
#[inline(always)]
pub fn monotonic_now_ns() -> u64 {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::now_native_ns()
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::now_ns()
    }
}

/// Fallible current monotonic runtime clock in nanoseconds (returns `Err(CallError::Refused)` if clock
/// access is refused on WASM guest, or `Err(CallError::Gone)` if called outside a runtime on host).
pub fn try_now_ns() -> Result<u64, CallError> {
    try_monotonic_now_ns()
}

/// Fallible monotonic clock reading in nanoseconds.
pub fn try_monotonic_now_ns() -> Result<u64, CallError> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::try_now_native_ns()
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::try_now_ns()
    }
}

/// Wall-clock reading (time of day) in nanoseconds since the Unix epoch.
/// Separate from [`monotonic_now_ns`]: may jump forward or backward without moving monotonic time
/// backwards or affecting timers/timeouts.
#[inline(always)]
pub fn wall_now_ns() -> i64 {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::wall_now_native_ns()
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::wall_now_ns()
    }
}

/// Fallible wall-clock reading in nanoseconds since the Unix epoch.
pub fn try_wall_now_ns() -> Result<i64, CallError> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::try_wall_now_native_ns()
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::try_wall_now_ns()
    }
}

/// Wall-clock reading (time of day) in whole milliseconds since the Unix epoch.
#[inline(always)]
pub fn wall_now_ms() -> i64 {
    wall_now_ns().div_euclid(1_000_000)
}

/// Fallible wall-clock reading in whole milliseconds since the Unix epoch.
pub fn try_wall_now_ms() -> Result<i64, CallError> {
    Ok(try_wall_now_ns()?.div_euclid(1_000_000))
}

/// Combined reading of monotonic time and wall time.
#[inline(always)]
pub fn time_now() -> TimeReading {
    TimeReading {
        monotonic_ns: monotonic_now_ns(),
        wall_ns: wall_now_ns(),
    }
}

/// Fallible combined reading of monotonic time and wall time.
pub fn try_time_now() -> Result<TimeReading, CallError> {
    Ok(TimeReading {
        monotonic_ns: try_monotonic_now_ns()?,
        wall_ns: try_wall_now_ns()?,
    })
}

/// Returns `true` if this module/plugin instance was just restarted in place with host-owned state
/// preserved (e.g. crash restart, `host.restart`, `swap`, or `reclaim`), and `false` on cold load.
pub fn was_restarted() -> bool {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::was_restarted_native()
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::was_restarted()
    }
}

/// Async request for `len` random bytes from `core/RandomBytes@1` (safe in real, browser, and
/// single-threaded stepped host runtimes as well as WASM guests).
pub fn random_bytes_async(len: usize) -> AskFut<Vec<u8>> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::random_bytes_native_async(len)
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::random_bytes_guest_async(len)
    }
}

/// Awaited dynamic-kind one-way send: reserves its mailbox place at the `.await` and delivers at
/// commit with the rest of the handler's writes.
pub fn send_dynamic_slot_async(kind: impl Into<String>, key_bytes: Vec<u8>, msg_bytes: Vec<u8>) -> SendFut {
    let kind = kind.into();
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::send_dynamic_slot_native_async(kind, key_bytes, msg_bytes)
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::send_dynamic_slot_async(&kind, &key_bytes, &msg_bytes)
    }
}

/// In an `impl StateKind` by hand: two values are the same if they are equal (`==`), so that a state that comes back different from
/// what was written is found. `#[derive(State)]` sees to it itself.
///
/// ```ignore
/// impl funga_stroma::StateKind for Theme {
///     type Backing = funga_stroma::SnapshotBacking;
///     funga_stroma::compared_by_eq!();
/// }
/// ```
#[macro_export]
macro_rules! compared_by_eq {
    () => {
        fn same_as(&self, other: &Self) -> ::core::option::Option<bool> {
            ::core::option::Option::Some(self == other)
        }
    };
}

/// In an `impl StateKind` by hand: a handler gets a clone of the committed value to work on, and not one read back from bytes.
/// `#[derive(State)]` sees to it itself.
///
/// ```ignore
/// impl funga_stroma::StateKind for Theme {
///     type Backing = funga_stroma::SnapshotBacking;
///     funga_stroma::compared_by_eq!();
///     funga_stroma::copied_by_clone!();
/// }
/// ```
#[macro_export]
macro_rules! copied_by_clone {
    () => {
        fn copied(&self) -> ::core::option::Option<Self> {
            ::core::option::Option::Some(::core::clone::Clone::clone(self))
        }
    };
}

/// For `#[derive(State)]`: `==` and `clone()` if the type has them, and otherwise `None`. A method for the pair itself comes before one for a
/// reference to it, and the first is there only if the type has `==`.
#[doc(hidden)]
pub mod __same {
    pub struct Pair<'a, T>(pub &'a T, pub &'a T);
    pub trait WithEq {
        fn same(&self) -> Option<bool>;
    }
    impl<T: PartialEq> WithEq for Pair<'_, T> {
        fn same(&self) -> Option<bool> {
            Some(self.0 == self.1)
        }
    }
    pub struct One<'a, T>(pub &'a T);
    pub trait WithClone<T> {
        fn copied(&self) -> Option<T>;
    }
    impl<T: Clone> WithClone<T> for One<'_, T> {
        fn copied(&self) -> Option<T> {
            Some(self.0.clone())
        }
    }
    pub trait WithoutClone<T> {
        fn copied(&self) -> Option<T>;
    }
    impl<T> WithoutClone<T> for &One<'_, T> {
        fn copied(&self) -> Option<T> {
            None
        }
    }
    pub trait WithoutEq {
        fn same(&self) -> Option<bool>;
    }
    impl<T> WithoutEq for &Pair<'_, T> {
        fn same(&self) -> Option<bool> {
            None
        }
    }
}

/// Emit a diagnostic log message (routed through `LogPlugin` / `core/Log@1` on host when mounted;
/// bounded by the host log budget on a WASM guest).
pub fn log(msg: &str) {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        native_rt::log_native(msg);
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        guest_rt::log_str(msg);
    }
}

/// The example of the readme, as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct Readme;
