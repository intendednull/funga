//! `Plugin`, `Setup`, `GroupBuilder`, `KeyedPlugins`, and `SetupError`.
use crate::codec::{Codec, EventKind, IntoKey, Key, Kind, RequestKind, ShapeTag, StateData, StateKind};
use crate::handler::{
    BoxFuture, GroupHandler, GroupResult, GroupState, GroupTrigger, Handler, IntoWiring, LocalGroupHandler,
    PairGroupHandler, PairGroupState, PairLocalGroupHandler,
};
use crate::handles::{
    ActorRef, Emit, EventRead, Exportable, Face, FamilyRead, FamilySlot, GrantedInstancesHandle, LogRead, LogSlot,
    PluginHandle, Read, StateSlot, To, ToFamily, WindowHandle, WindowSpec,
};
use crate::params::{
    GroupLocalState, GroupTriggerShape, OutSlotWire, ParamMeta, ParamWire, Ret, RunInput, StagedLookup,
};
use crate::pass::{ChainTuple, PassMode};
use crate::v2_wire::{RawKeyRange, WINDOW_MODE_AROUND, WINDOW_MODE_HEAD, WINDOW_MODE_TAIL};
use std::collections::BTreeMap;

/// Structured error reported when plugin setup or module wiring fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetupError {
    pub what: String,
    pub reason: String,
    pub fix: String,
}

impl SetupError {
    pub fn new(what: impl Into<String>, reason: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            what: what.into(),
            reason: reason.into(),
            fix: fix.into(),
        }
    }
}

impl std::fmt::Display for SetupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "setup failed on `{}` ({}): {}", self.what, self.reason, self.fix)
    }
}

impl std::error::Error for SetupError {}

/// Resolve a kind name against a loader-assigned module `instance` name.
///
/// - Relative own-kinds (`"Count@1"`, no `'/'`) become `"<instance>/Count@1"`.
/// - `"$module/Count@1"` becomes `"<instance>/Count@1"`.
/// - Explicitly prefixed kinds (`"other/Count@1"`) have their prefix replaced with `instance`.
pub fn qualify_kind(instance: &str, kind: &str) -> String {
    if let Some(rest) = kind.strip_prefix("$module/") {
        format!("{instance}/{rest}")
    } else if let Some((_, rest)) = kind.split_once('/') {
        format!("{instance}/{rest}")
    } else {
        format!("{instance}/{kind}")
    }
}

/// Reusable setup unit: declares slots, wires handlers and groups,
/// and returns its public `Face` of handles (or a structured [`SetupError`]). Identical on native and WASM.
pub trait Plugin: Sized {
    type Face;
    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError>;
}

/// Return type adapter for `#[funga_stroma::module]` entry functions: accepts either `()` or `Result<(), SetupError>`.
pub trait EntryRet {
    fn into_entry_result(self) -> Result<(), SetupError>;
}

impl EntryRet for () {
    fn into_entry_result(self) -> Result<(), SetupError> {
        Ok(())
    }
}

impl EntryRet for Result<(), SetupError> {
    fn into_entry_result(self) -> Result<(), SetupError> {
        self
    }
}

type GroupIsReadyFn = Box<dyn Fn(&dyn StagedLookup) -> bool + Send>;
type GroupDeliverFn = Box<dyn FnMut(u32, u64, &[u8]) + Send>;
pub(crate) type GroupSyncRunFn<St> =
    Box<dyn FnMut(&mut St, &mut RunInput, &dyn StagedLookup) -> GroupResult + Send>;
pub(crate) type GroupAsyncRunFn<St> =
    Box<dyn FnMut(St, &mut RunInput, &dyn StagedLookup) -> BoxFuture<'static, (St, GroupResult)> + Send>;

/// Type-erased handler group member stored in `GroupBuilder` / `PairGroupBuilder` before spawning.
#[allow(dead_code)]
pub(crate) struct ErasedGroupMember<St: Send + 'static, Looks: Copy + Send + Sync + 'static = bool> {
    pub kind: &'static str,
    pub msg_slot_id: u64,
    pub trigger_intern: u32,
    pub window_id: u32,
    pub pattern_id: u32,
    pub is_event: bool,
    pub is_state: bool,
    pub is_batch: bool,
    pub is_optional: bool,
    pub is_async: bool,
    /// Borrow-only flags (`bool` for one state, `(bool, bool)` for two states).
    pub looks_only: Looks,
    pub extra_metas: Vec<ParamMeta>,
    /// Targets this handler may decline its input on while they are full (`.declines_on(&target)`).
    pub declines_on: Vec<u64>,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub native_reg: Box<dyn Fn(&mut crate::native_rt::NativeParamReg) + Send>,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub native_mb: Option<crate::native_rt::ErasedGroupMailbox>,
    pub is_ready: GroupIsReadyFn,
    pub deliver_bytes: GroupDeliverFn,
    pub reset: Box<dyn FnMut() + Send>,
    pub run: GroupSyncRunFn<St>,
    pub run_async: GroupAsyncRunFn<St>,
}

/// Declares that everything the wrapped plugin starts may compute for long without awaiting.
///
/// `s.add(LongWork(Crunch { .. }), "crunch")?` builds `Crunch` as usual. On a native runtime with
/// a long-work pool (`RuntimeBuilder::long_work_workers(n)`), its actors, and those of the plugins
/// it adds, run on that pool, so they cannot hold up the shared native workers. With no pool, on
/// the stepped runtime, and inside a module, they run like any other actor: the same code and the
/// same behaviour, only less protected. Watch-driven handlers that run inside the in-module pass
/// stay in the pass. Long work that cannot be placed anywhere is an error from `add`, never
/// dropped.
pub struct LongWork<P>(pub P);

impl<P: Plugin> Plugin for LongWork<P> {
    type Face = P::Face;
    fn build(self, key: Key, s: &mut Setup) -> Result<P::Face, SetupError> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        s.imp.set_long_work(true);
        self.0.build(key, s)
    }
}

/// Setup context passed to `Plugin::build` and module `entry(s: &mut Setup)`.
pub struct Setup {
    pub(crate) pass_mode: PassMode,
    pub(crate) errors: Vec<SetupError>,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) imp: crate::native_rt::NativeSetupInner,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) imp: crate::guest_rt::GuestSetupInner,
}

impl Setup {
    /// Disable the default in-module synchronous pass for this setup (useful for testing).
    pub fn without_pass(&mut self) -> &mut Self {
        self.pass_mode = PassMode::Disabled;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.set_pass_mode(PassMode::Disabled);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.set_pass_mode(PassMode::Disabled);
        self
    }

    pub fn pass_mode(&self) -> PassMode {
        self.pass_mode
    }

    #[allow(dead_code)]
    pub(crate) fn record_error(&mut self, err: SetupError) {
        self.errors.push(err);
    }

    pub fn errors(&self) -> &[SetupError] {
        &self.errors
    }

    /// Declare a host-owned state slot initialized once with `S::default()` on first creation.
    /// After a hot-swap or restart, preserves what the host holds without overwriting.
    pub fn state<S: StateKind + Codec + StateData + Default>(&mut self, key: impl IntoKey<S::Key>) -> StateSlot<S> {
        self.state_with(key, S::default())
    }

    /// Declare a host-owned state slot initialized once with `initial` on first creation (no `Default` required).
    /// After a hot-swap or restart, preserves what the host holds without overwriting.
    pub fn state_with<S: StateKind + Codec + StateData>(
        &mut self,
        key: impl IntoKey<S::Key>,
        initial: S,
    ) -> StateSlot<S> {
        let k = key.into_key();
        let prev_errs = self.errors.len();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let slot = self.imp.state::<S>(k, false, &mut self.errors);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let slot = self.imp.state::<S>(k, false, &mut self.errors);
        if self.errors.len() == prev_errs
            && let Err(e) = slot.init_once(|| initial)
        {
            self.errors.push(SetupError::new(
                S::NAME,
                e.to_string(),
                "ensure state slot is owned and within memory budget",
            ));
        }
        slot
    }

    /// Declare a private state slot initialized once with `S::default()`.
    pub fn private_state<S: StateKind + Codec + StateData + Default>(
        &mut self,
        key: impl IntoKey<S::Key>,
    ) -> StateSlot<S> {
        self.private_state_with(key, S::default())
    }

    /// Declare a private state slot initialized once with `initial` (no `Default` required).
    pub fn private_state_with<S: StateKind + Codec + StateData>(
        &mut self,
        key: impl IntoKey<S::Key>,
        initial: S,
    ) -> StateSlot<S> {
        let k = key.into_key();
        let prev_errs = self.errors.len();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let slot = self.imp.state::<S>(k, true, &mut self.errors);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let slot = self.imp.state::<S>(k, true, &mut self.errors);
        if self.errors.len() == prev_errs
            && let Err(e) = slot.init_once(|| initial)
        {
            self.errors.push(SetupError::new(
                S::NAME,
                e.to_string(),
                "ensure private state slot is within memory budget",
            ));
        }
        slot
    }

    /// Declare a request slot using [`RequestKind::QUEUE`]. Without a kind default
    /// this permits 64 messages of up to 8 MiB each. A kind may set its default with
    /// `#[message(queue = Queue { places: 128, bytes: 131072 })]`.
    /// Use [`Self::message_with`] to override its limits.
    pub fn message<M: RequestKind + Codec>(&mut self, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        self.message_with::<M>(key, M::QUEUE)
    }

    /// Declare a request slot with a fixed share of the byte budget per place.
    /// Zero-sized places, conflicting declarations and resizing a busy import fail setup.
    /// The current guest interface only supports the default limits.
    pub fn message_with<M: RequestKind + Codec>(&mut self, key: impl IntoKey<M::Key>, queue: crate::Queue) -> To<M>
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.message::<M>(key.into_key(), false, queue, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if queue != crate::Queue::DEFAULT || M::MOVED {
                self.errors.push(SetupError::new(
                    M::NAME,
                    "a module needs a wire message and default queue limits",
                    "use a native receiver for custom queues or moved fields",
                ));
            }
            self.imp.message::<M>(key.into_key(), false, &mut self.errors)
        }
    }

    /// Declare a scoped request slot using [`RequestKind::QUEUE`].
    /// Use [`Self::message_in_with`] to override its limits.
    pub fn message_in<M: RequestKind + Codec>(&mut self, scope: impl Into<Key>, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        self.message_in_with::<M>(scope, key, M::QUEUE)
    }

    /// Declare a scoped request slot with a fixed share of the byte budget per place.
    /// Zero-sized places, conflicting declarations and resizing a busy import fail setup.
    /// The current guest interface only supports the default limits.
    pub fn message_in_with<M: RequestKind + Codec>(
        &mut self,
        scope: impl Into<Key>,
        key: impl IntoKey<M::Key>,
        queue: crate::Queue,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp
                .message_in::<M>(&scope, key.into_key(), false, queue, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if queue != crate::Queue::DEFAULT || M::MOVED {
                self.errors.push(SetupError::new(
                    M::NAME,
                    "a module needs a wire message and default queue limits",
                    "use a native receiver for custom queues or moved fields",
                ));
            }
            self.imp
                .message_in::<M>(&scope, key.into_key(), false, &mut self.errors)
        }
    }

    /// Declare a private request slot using [`RequestKind::QUEUE`].
    /// Use [`Self::private_message_with`] to override its limits.
    pub fn private_message<M: RequestKind + Codec>(&mut self, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        self.private_message_with::<M>(key, M::QUEUE)
    }

    /// Declare a private request slot with a fixed share of the byte budget per place.
    /// Zero-sized places, conflicting declarations and resizing a busy import fail setup.
    /// The current guest interface only supports the default limits.
    pub fn private_message_with<M: RequestKind + Codec>(
        &mut self,
        key: impl IntoKey<M::Key>,
        queue: crate::Queue,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.message::<M>(key.into_key(), true, queue, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if queue != crate::Queue::DEFAULT || M::MOVED {
                self.errors.push(SetupError::new(
                    M::NAME,
                    "a module needs a wire message and default queue limits",
                    "use a native receiver for custom queues or moved fields",
                ));
            }
            self.imp.message::<M>(key.into_key(), true, &mut self.errors)
        }
    }

    /// Declare an event slot owned by this plugin.
    pub fn event<E: EventKind + Codec>(&mut self, key: impl IntoKey<E::Key>) -> Emit<E> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.event::<E>(k, false, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.event::<E>(k, false, &mut self.errors)
        }
    }

    /// Declare a private event slot.
    pub fn private_event<E: EventKind + Codec>(&mut self, key: impl IntoKey<E::Key>) -> Emit<E> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.event::<E>(k, true, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.event::<E>(k, true, &mut self.errors)
        }
    }

    /// Declare an optional exported state slot initialized with `S::default()` if granted.
    /// Returns `None` without recording a `SetupError` when the export is not granted to this module.
    pub fn optional_state<S: StateKind + Codec + StateData + Default>(
        &mut self,
        key: impl IntoKey<S::Key>,
    ) -> Option<StateSlot<S>> {
        self.optional_state_with(key, S::default())
    }

    /// Declare an optional exported state slot initialized with `initial` if granted.
    /// Returns `None` without recording a `SetupError` when the export is not granted to this module.
    pub fn optional_state_with<S: StateKind + Codec + StateData>(
        &mut self,
        key: impl IntoKey<S::Key>,
        initial: S,
    ) -> Option<StateSlot<S>> {
        let k = key.into_key();
        let prev_errs = self.errors.len();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let slot = self.imp.optional_state::<S>(k, &mut self.errors)?;
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let slot = self.imp.optional_state::<S>(k, &mut self.errors)?;
        if self.errors.len() == prev_errs
            && let Err(e) = slot.init_once(|| initial)
        {
            self.errors.push(SetupError::new(
                S::NAME,
                e.to_string(),
                "ensure optional state slot is owned and within memory budget",
            ));
        }
        Some(slot)
    }

    /// Declare an optional exported message / request slot.
    /// Returns `None` cleanly when this optional export was not granted to the module.
    pub fn optional_message<M: RequestKind + Codec>(&mut self, key: impl IntoKey<M::Key>) -> Option<To<M>>
    where
        M::Reply: Codec,
    {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.optional_message::<M>(k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.optional_message::<M>(k, &mut self.errors)
        }
    }

    /// Declare an optional exported event slot.
    /// Returns `None` cleanly when this optional export was not granted to the module.
    pub fn optional_event<E: EventKind + Codec>(&mut self, key: impl IntoKey<E::Key>) -> Option<Emit<E>> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.optional_event::<E>(k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.optional_event::<E>(k, &mut self.errors)
        }
    }

    /// Declare an optional exported writable family slot.
    /// Returns `None` cleanly when this optional export was not granted to the module.
    pub fn optional_family_slot<S: StateKind + Codec + StateData>(
        &mut self,
        scope: impl Into<Key>,
    ) -> Option<FamilySlot<S>> {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.optional_family_slot::<S>(&scope, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.optional_family_slot::<S>(&scope, &mut self.errors)
        }
    }

    /// Open a read-only handle to an external/granted state slot.
    pub fn import_state<S: StateKind + Codec>(&mut self, key: impl IntoKey<S::Key>) -> Read<S> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_state::<S>(k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_state::<S>(k, &mut self.errors)
        }
    }

    /// Open a call/send handle to an external/granted request slot.
    pub fn import_message<M: RequestKind + Codec>(&mut self, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_message::<M>(k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_message::<M>(k, &mut self.errors)
        }
    }

    /// Open a subscribe handle to an external/granted event slot.
    pub fn import_event<E: EventKind + Codec>(&mut self, key: impl IntoKey<E::Key>) -> EventRead<E> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_event::<E>(k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_event::<E>(k, &mut self.errors)
        }
    }

    /// Open a read-only handle to a state slot exported by loader-named `instance`.
    ///
    /// Resolves relative own-kinds (`"Count@1"` -> `"<instance>/Count@1"`), `"$module/Count@1"`,
    /// or replaces an existing prefix with `instance`.
    pub fn import_state_from<S: StateKind + Codec>(&mut self, instance: &str, key: impl IntoKey<S::Key>) -> Read<S> {
        let k = key.into_key();
        let kind = qualify_kind(instance, S::NAME);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_state_as::<S>(&kind, k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_state_as::<S>(&kind, k, &mut self.errors)
        }
    }

    /// Open a send handle to a message slot exported by loader-named `instance`.
    pub fn import_message_from<M: RequestKind + Codec>(&mut self, instance: &str, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        let k = key.into_key();
        let kind = qualify_kind(instance, M::NAME);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_message_as::<M>(&kind, k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_message_as::<M>(&kind, k, &mut self.errors)
        }
    }

    /// Open a subscribe handle to an event slot exported by loader-named `instance`.
    pub fn import_event_from<E: EventKind + Codec>(
        &mut self,
        instance: &str,
        key: impl IntoKey<E::Key>,
    ) -> EventRead<E> {
        let k = key.into_key();
        let kind = qualify_kind(instance, E::NAME);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.import_event_as::<E>(&kind, k, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.import_event_as::<E>(&kind, k, &mut self.errors)
        }
    }

    /// Import a read-only handle to an unscoped managed family exported by loader-named `instance`.
    pub fn import_family_from<S: StateKind + Codec>(&mut self, instance: &str) -> FamilyRead<S> {
        self.import_family_in_from::<S>(instance, Key::unit())
    }

    /// Import a read-only handle to a scoped managed family exported by loader-named `instance`.
    pub fn import_family_in_from<S: StateKind + Codec>(
        &mut self,
        instance: &str,
        scope: impl Into<Key>,
    ) -> FamilyRead<S> {
        let scope = scope.into();
        let kind = qualify_kind(instance, S::NAME);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.family_in_as::<S>(&kind, &scope, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.family_in_as::<S>(&kind, &scope, &mut self.errors)
        }
    }

    /// Obtain a read-only handle to the unscoped ordered keyed family of ordinary state slots of kind `S`.
    pub fn family<S: StateKind + Codec>(&mut self) -> FamilyRead<S> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.family_global::<S>(&mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.family_global::<S>(&mut self.errors)
        }
    }

    /// Obtain a read-only handle to a managed scoped ordered keyed family of state slots of kind `S`.
    pub fn family_in<S: StateKind + Codec>(&mut self, scope: impl Into<Key>) -> FamilyRead<S> {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.family_in::<S>(&scope, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.family_in::<S>(&scope, &mut self.errors)
        }
    }

    /// Declare a writable ordered keyed family owned by this plugin (`scope = ()` for global or `&key`
    /// to isolate sibling plugin instances).
    ///
    /// Lives in a disjoint managed-family namespace so it can never alias ordinary/group/private slots.
    /// Pass the returned `FamilySlot<S>` directly to a single writer actor inside this plugin to `put`
    /// and `remove` by key, and hand out `fam.read_only()` in your `Face`.
    pub fn family_slot<S: StateKind + Codec + StateData>(&mut self, scope: impl Into<Key>) -> FamilySlot<S> {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.family_slot::<S>(&scope, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.family_slot::<S>(&scope, &mut self.errors)
        }
    }

    /// Import a read-only handle to an external/granted unscoped managed family of kind `S`.
    pub fn import_family<S: StateKind + Codec>(&mut self) -> FamilyRead<S> {
        self.import_family_in::<S>(Key::unit())
    }

    /// Import a read-only handle to a scoped managed family of kind `S`.
    pub fn import_family_in<S: StateKind + Codec>(&mut self, scope: impl Into<Key>) -> FamilyRead<S> {
        self.family_in::<S>(scope)
    }

    /// Bind this native plugin's scope to host `Grants` under `module_name`, so native
    /// tests and gated native plugins enforce the same live grant, revocation, and rate-limit rules
    /// as WASM modules. No-op inside WASM guests (which are always bound to their loader instance).
    ///
    /// It holds for all the plugin does and mounts: handlers, timers, native tasks (their `funga_stroma::sleep` needs the clock's grant
    /// too), and what its captures do when they are dropped. All of it is sent in `module_name`'s name.
    pub fn bind_grants_module(&mut self, module_name: &str) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.bind_grants_module(module_name);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let _ = module_name;
    }

    /// Mark need `K` as `optional` in this plugin setup: binding a plain required
    /// `Watch<K>`, `Dep<K>`, or `WatchFamily<K>` to `K` becomes a [`SetupError`]; handlers must
    /// use [`crate::Opt`], [`crate::OptWatch`], or [`crate::OptWatchFamily`].
    pub fn declare_optional_need<K: Kind>(&mut self) {
        self.imp.mark_optional_need(K::NAME);
    }

    /// Mark instance-qualified need `<instance>/<K>` as `optional` in this plugin setup.
    pub fn declare_optional_need_from<K: Kind>(&mut self, instance: &str) {
        let kind = qualify_kind(instance, K::NAME);
        self.imp.mark_optional_need(&kind);
    }

    #[doc(hidden)]
    pub fn __mark_optional_need_str(&mut self, kind: &str) {
        self.imp.mark_optional_need(kind);
    }

    /// Import a read-only handle to an optional external state slot.
    /// Marks `S` as an optional need so binding a required `Watch<S>` / `Dep<S>` fails setup;
    /// wire the returned `Read<S>` into [`crate::OptWatch`] or [`crate::Opt`].
    pub fn import_optional_state<S: StateKind + Codec>(&mut self, key: impl IntoKey<S::Key>) -> Read<S> {
        self.declare_optional_need::<S>();
        self.import_state::<S>(key)
    }

    /// Import a read-only handle to an optional state slot exported by loader-named `instance`.
    pub fn import_optional_state_from<S: StateKind + Codec>(
        &mut self,
        instance: &str,
        key: impl IntoKey<S::Key>,
    ) -> Read<S> {
        self.declare_optional_need_from::<S>(instance);
        self.import_state_from::<S>(instance, key)
    }

    /// Import a read-only handle to an optional unscoped managed family.
    /// Wire the returned `FamilyRead<S>` into [`crate::OptWatchFamily`].
    pub fn import_optional_family<S: StateKind + Codec>(&mut self) -> FamilyRead<S> {
        self.declare_optional_need::<S>();
        self.import_family::<S>()
    }

    /// Import a read-only handle to an optional scoped managed family.
    pub fn import_optional_family_in<S: StateKind + Codec>(&mut self, scope: impl Into<Key>) -> FamilyRead<S> {
        self.declare_optional_need::<S>();
        self.import_family_in::<S>(scope)
    }

    /// Import a read-only handle to an optional unscoped managed family exported by `instance`.
    pub fn import_optional_family_from<S: StateKind + Codec>(&mut self, instance: &str) -> FamilyRead<S> {
        self.declare_optional_need_from::<S>(instance);
        self.import_family_from::<S>(instance)
    }

    /// Import a read-only handle to an optional scoped managed family exported by `instance`.
    pub fn import_optional_family_in_from<S: StateKind + Codec>(
        &mut self,
        instance: &str,
        scope: impl Into<Key>,
    ) -> FamilyRead<S> {
        self.declare_optional_need_from::<S>(instance);
        self.import_family_in_from::<S>(instance, scope)
    }

    /// Obtain a keyed message handle (`ToFamily<M>`) addressing unscoped slots of kind `M` by key.
    pub fn to_family<M: RequestKind + Codec>(&mut self) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.to_family_global::<M>()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.to_family_global::<M>()
        }
    }

    /// Obtain a keyed message handle (`ToFamily<M>`) scoped to `scope` (matches [`Setup::message_in`]).
    pub fn to_family_in<M: RequestKind + Codec>(&mut self, scope: impl Into<Key>) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.to_family_in::<M>(&scope)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.to_family_in::<M>(&scope)
        }
    }

    /// Obtain a monotonic host-keyed log writer for `S` (`S::Key = u64`).
    pub fn log<S: StateKind<Key = u64> + Codec + StateData>(&mut self) -> LogSlot<S> {
        self.log_in::<S>(Key::unit())
    }

    /// Obtain a scoped monotonic host-keyed log writer for `S` (`S::Key = u64`).
    pub fn log_in<S: StateKind<Key = u64> + Codec + StateData>(&mut self, scope: impl Into<Key>) -> LogSlot<S> {
        let scope = scope.into();
        let family = self.family_slot::<S>(scope.clone());
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.init_log_seq_from_seed(family.fh, S::NAME, &scope);
        LogSlot { family }
    }

    /// Obtain a read-only handle to a monotonic host-keyed log for `S` (`S::Key = u64`).
    pub fn import_log<S: StateKind<Key = u64> + Codec>(&mut self) -> LogRead<S> {
        LogRead {
            family: self.family_in::<S>(Key::unit()),
        }
    }

    /// Declare an additional synchronous `To<M>` send target on `actor` at setup.
    ///
    /// Use when `actor` holds a `To<M>` inside `Config<T>` or `Face` rather than as a direct `To<M>`
    /// handler parameter. For handles arriving dynamically after setup, await `to.try_send_dynamic(msg).await`.
    pub fn declare_send_target<M: RequestKind + Codec>(&mut self, actor: ActorRef, target: &To<M>)
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.declare_send_target(actor, target.slot_id());
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.declare_send_target(actor, target.raw, target.intern);
    }

    /// Declare a bounded reactive tail window (`last limit` rows in `S::Key: Ord` order) delivered
    /// with the handler's entry without `.await`.
    pub fn window_tail<S: StateKind + Codec>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        limit: usize,
    ) -> WindowHandle<S> {
        self.window(fam.into(), WINDOW_MODE_TAIL, limit, RawKeyRange::ALL)
    }

    /// Declare a bounded reactive head window (`first limit` rows in `S::Key: Ord` order) delivered
    /// with the handler's entry without `.await`.
    pub fn window_head<S: StateKind + Codec>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        limit: usize,
    ) -> WindowHandle<S> {
        self.window(fam.into(), WINDOW_MODE_HEAD, limit, RawKeyRange::ALL)
    }

    /// [`Self::window_tail`] of the rows whose keys are in `range` only: the newest `limit` rows of one owner
    /// (`s.window_tail_in(rows, funga_stroma::prefix("agent-7/"), 50)`). See [`WindowSpec::within`] for what that means, and for a range
    /// that changes.
    pub fn window_tail_in<S: StateKind + Codec>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        range: impl std::ops::RangeBounds<S::Key>,
        limit: usize,
    ) -> WindowHandle<S> {
        self.window(fam.into(), WINDOW_MODE_TAIL, limit, RawKeyRange::of(&range))
    }

    /// [`Self::window_head`] of the rows whose keys are in `range` only ([`WindowSpec::within`]).
    pub fn window_head_in<S: StateKind + Codec>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        range: impl std::ops::RangeBounds<S::Key>,
        limit: usize,
    ) -> WindowHandle<S> {
        self.window(fam.into(), WINDOW_MODE_HEAD, limit, RawKeyRange::of(&range))
    }

    fn window<S: StateKind + Codec>(
        &mut self,
        fam: FamilyRead<S>,
        mode: u8,
        limit: usize,
        range: RawKeyRange,
    ) -> WindowHandle<S> {
        let lim = limit.min(u32::MAX as usize) as u32;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.register_window::<S>(fam, mode, lim, range, None)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.register_window::<S>(fam, mode, lim, 0, range)
        }
    }

    /// Declare a cursor-driven bounded reactive window over `fam` controlled by state slot `cursor_slot`
    /// (`StateSlot<WindowSpec<S::Key>>` or any `#[derive(State)]` wrapper implementing
    /// `AsRef<WindowSpec<S::Key>>`).
    pub fn window_around<S, C, W>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        cursor_slot: W,
        default_limit: usize,
    ) -> WindowHandle<S>
    where
        S: StateKind + Codec,
        C: StateKind + Codec + AsRef<WindowSpec<S::Key>>,
        W: ParamWire<Read<C>>,
    {
        let fam = fam.into();
        let cursor_read: Read<C> = cursor_slot.into_param_wiring();
        let lim = default_limit.min(u32::MAX as usize) as u32;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let cursor_notify = cursor_read.resolve_any().ok().map(|(_, res)| res.notifier());
            let read_cursor: crate::native_rt::NativeCursorFn =
                std::sync::Arc::new(move || cursor_read.get().ok().flatten().map(|c| c.as_ref().to_raw_spec()));
            self.imp.register_window::<S>(
                fam,
                WINDOW_MODE_AROUND,
                lim,
                RawKeyRange::ALL,
                Some((cursor_notify, read_cursor)),
            )
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp
                .register_window::<S>(fam, WINDOW_MODE_AROUND, lim, cursor_read.raw, RawKeyRange::ALL)
        }
    }

    /// Subscribe to the live sorted list of granted and loaded module instance names matching
    /// multi-instance pattern `pattern` (e.g. `"room-*"`) for kind `K`.
    pub fn granted_instances<K: Kind>(&mut self, pattern: &str) -> GrantedInstancesHandle<K> {
        let dir = match <K::Shape as ShapeTag>::TAG {
            "request" => "call",
            "event" => "subscribe",
            _ => "read",
        };
        self.granted_instances_dir::<K>(pattern, dir)
    }

    /// Subscribe to the live sorted list of granted & loaded module instance names matching
    /// `pattern` for kind `K` and explicit grant direction `dir` (`"read"`, `"call"`, `"subscribe"`, `"emit"`).
    pub fn granted_instances_dir<K: Kind>(&mut self, pattern: &str, dir: &str) -> GrantedInstancesHandle<K> {
        let valid_pat = pattern
            .strip_suffix('*')
            .is_some_and(|pfx| !pfx.is_empty() && !pfx.contains('*'));
        if !valid_pat {
            self.errors.push(SetupError::new(
                K::NAME,
                format!("invalid instance pattern `{pattern}`: must be `<non-empty-prefix>*`"),
                "pass a prefix pattern ending in a single `*` such as `\"room-*\"`",
            ));
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.register_pattern::<K>(pattern, dir)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.register_pattern::<K>(pattern, dir)
        }
    }

    /// Start a handler group owning one host state `StateSlot<S>` or a pair `(StateSlot<A>, StateSlot<B>)`
    /// (states already hold their initial values from declaration).
    ///
    /// A two-state group commits changes to both states together in one turn, preserves both across
    /// handler crashes and restarts, and lets each handler borrow either state read-only (`&A` / `&B`)
    /// so hot paths skip copying and never wake watchers of the untouched state. Pair a public state
    /// with `s.private_state(...)` to keep private bookkeeping beside public facts.
    ///
    /// ```
    /// use funga_stroma::{In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To};
    ///
    /// #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    /// #[state(name = "pair_doc/Public@1", key = ())]
    /// struct Public { count: u64 }
    ///
    /// #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    /// #[state(name = "pair_doc/Private@1", key = ())]
    /// struct Private { next_id: u64 }
    ///
    /// #[derive(Debug, Clone, Message)]
    /// #[message(name = "pair_doc/Add@1", key = (), reply = u64)]
    /// struct Add;
    ///
    /// #[derive(Debug, Clone, Message)]
    /// #[message(name = "pair_doc/Peek@1", key = (), reply = (u64, u64))]
    /// struct Peek;
    ///
    /// fn on_add(_: In<Add>, pub_st: &mut Public, priv_st: &mut Private) -> Reply<u64> {
    ///     priv_st.next_id += 1;
    ///     pub_st.count += 1;
    ///     Reply(priv_st.next_id)
    /// }
    ///
    /// fn on_peek(_: In<Peek>, pub_st: &Public, priv_st: &Private) -> Reply<(u64, u64)> {
    ///     Reply((pub_st.count, priv_st.next_id))
    /// }
    ///
    /// struct Demo;
    /// impl Plugin for Demo {
    ///     type Face = (To<Add>, To<Peek>, Read<Public>);
    ///     fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
    ///         let public = s.state::<Public>(());
    ///         let private = s.private_state::<Private>(());
    ///         let add = s.message::<Add>(());
    ///         let peek = s.message::<Peek>(());
    ///         s.group((public, private)).on(add, on_add).on(peek, on_peek);
    ///         Ok((add, peek, public.read_only()))
    ///     }
    /// }
    ///
    /// let rt = Runtime::stepped(1);
    /// let (_h, (add, peek, public)) = rt.add(Demo, ())?;
    /// assert_eq!(rt.block_on(add.ask(Add))??, 1);
    /// assert_eq!(rt.block_on(peek.ask(Peek))??, (1, 1));
    /// assert_eq!(public.get()?, Some(Public { count: 1 }));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn group<G: GroupSlots>(&mut self, slots: G) -> G::Builder<'_> {
        slots.build_group(self)
    }

    /// Pass every message of `from` on to `to`, as `map` makes it (`None`: it ends here). Nothing is lost and
    /// nothing waits in vain: while `to` is full the message stays first in `from`'s queue, in order, so the
    /// sender meets the full queue, as if it sent to `to` itself (handler decline).
    ///
    /// `map` runs again each time the message is offered again, so it only computes: what it did besides would be done twice.
    ///
    /// For one member of a family, `to` is `to_family.target(key)?`. Two forwarders that feed each other
    /// are refused as declining groups are. A handler that does more than change the message is a group's
    /// handler with [`GroupBuilder::declines_on`]. Native plugins only.
    ///
    /// ```ignore
    /// s.forward(&frames, &outbox.target(conn)?, |f: Frame| Some(Outbound::Frame(f)));
    /// ```
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn forward<M, T>(
        &mut self,
        from: &To<M>,
        to: &To<T>,
        map: impl Fn(M) -> Option<T> + Send + Sync + 'static,
    ) -> ActorRef
    where
        M: RequestKind<Reply = ()> + crate::codec::InKind + Clone,
        T: RequestKind + Codec,
        T::Reply: Codec,
    {
        let state = self.private_state::<Forwarding>(from.slot_id());
        let map: ForwardMap<M, T> = std::sync::Arc::new(map);
        self.group(state)
            .on_with(*from, forward_one::<M, T>, (*to, map))
            .declines_on(to)
            .spawn_now()
    }

    /// A [`Post`](crate::Post) to `to`, for handlers of this plugin that must get a message there and can neither wait nor decline. At most `max`
    /// messages wait in it. Choose thousands: reaching the limit is a fault, which `send` then says, and not a state.
    ///
    /// For one member of a family, `to` is `to_family.target(key)?`. Native plugins only.
    ///
    /// ```ignore
    /// let orders = s.post(&dial, 4_096);
    /// s.actor(on_retry, (retry, orders)); // fn on_retry(m: In<Retry>, orders: Config<Post<Dial>>) { orders.send(Dial(..))? }
    /// ```
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn post<M: RequestKind + Codec + Send + 'static>(
        &self,
        to: &To<M>,
        max: usize,
    ) -> Result<crate::Post<M>, SetupError> {
        self.imp.open_post(*to, max).map_err(|e| {
            SetupError::new(
                "post",
                format!("{}: {e}", M::NAME),
                "give the runtime native workers, and `to` a slot of its own",
            )
        })
    }

    /// Register a sync or async actor handler whose return value needs no state output slot
    /// (`()`, `Reply<R>`, `Result<Reply<R>, E>`).
    pub fn actor<M: 'static, W, WM, F>(&mut self, f: F, wiring: W) -> ActorRef
    where
        F: Handler<M>,
        F::Ret: Ret<OutSlot = ()>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.actor_to(f, wiring, ())
    }

    /// Register a sync or async actor handler whose return value publishes to `out`
    /// (`-> Out<S>`, `-> (Out<S>, Reply<R>)`, `-> Option<Out<S>>`, `-> Result<Out<S>, E>`).
    pub fn actor_to<M: 'static, W, WM, F, OW>(&mut self, f: F, wiring: W, out: OW) -> ActorRef
    where
        F: Handler<M>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
        OW: OutSlotWire<<F::Ret as Ret>::OutSlot>,
    {
        if <F::Ret as Ret>::REPLY_IS_RESULT && <F::Ret as Ret>::HAS_APP_ERR {
            self.errors.push(SetupError::new(
                "actor_handler",
                "handler whose message reply is `Result<T, E>` returns an outer application error (`Result<Reply<Result<T, E>>, String/&str>`)",
                "return `Reply<Result<T, E>>` (or `Result<Reply<Result<T, E>>, CallError>` for transport errors) so application failures stay in the reply instead of aborting the handler",
            ));
            return ActorRef { id: 0, pass_node: None };
        }
        let w = wiring.into_wiring();
        let out_slot = out.into_out_slot();
        if F::IS_ASYNC {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            {
                self.imp.spawn_async(f, w, out_slot, &mut self.errors)
            }
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            {
                self.imp.spawn_async(f, w, out_slot, &mut self.errors)
            }
        } else {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            {
                self.imp.spawn_sync(f, w, out_slot, &mut self.errors)
            }
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            {
                self.imp.spawn_sync(f, w, out_slot, &mut self.errors)
            }
        }
    }

    /// Schedule a periodic timer that delivers `msg` to `target` every `period`.
    ///
    /// Each tick is delivered as an ordinary one-way message so the receiving handler returns and
    /// commits its staged state writes, family updates, and one-way sends atomically every period.
    /// Uses [`TimerClass::Periodic`](crate::TimerClass::Periodic) so stepped
    /// runtimes settle cleanly (`SettleOutcome::is_quiescent_except_periodic()`), and cancels
    /// automatically when this plugin/scope is removed.
    pub fn every<M>(&mut self, period: std::time::Duration, target: To<M>, msg: M) -> ActorRef
    where
        M: RequestKind + Codec + Clone + Send + Sync + 'static,
        M::Reply: Codec,
    {
        if period.is_zero() {
            self.errors.push(SetupError::new(
                M::NAME,
                "periodic timer period must be non-zero",
                "pass a non-zero Duration to Setup::every(period, target, msg)",
            ));
            return ActorRef { id: 0, pass_node: None };
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.every(period, target, msg, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.every(period, target, msg, &mut self.errors)
        }
    }

    /// Schedule a scope-owned one-shot timer that delivers `msg` to `target` once after `delay`.
    ///
    /// Uses [`TimerClass::OneShot`](crate::TimerClass::OneShot) so stepped runtimes track it in
    /// `SettleOutcome::pending_oneshot_timers`, delivers `msg` outside any `WriteTxn` to an
    /// ordinary returning handler, and cancels automatically if this plugin/scope is removed before
    /// `delay` elapses. From inside a handler, call [`crate::after`] instead (which stages the
    /// timer atomically with the handler's `WriteTxn`).
    pub fn after<M>(&mut self, delay: std::time::Duration, target: To<M>, msg: M) -> Result<ActorRef, SetupError>
    where
        M: RequestKind + Codec + Send + Sync + 'static,
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.after(delay, target, msg)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.after(delay, target, msg)
        }
    }

    /// Declare explicit non-data execution ordering within this module's synchronous pass (`s.chain((a, b, c))`).
    pub fn chain(&mut self, actors: impl ChainTuple) {
        let list = actors.into_actors();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.add_chain(&list);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.add_chain(&list);
    }

    /// Add a nested plugin owned by this setup (torn down automatically when this plugin is removed).
    /// Returns `Result<P::Face, SetupError>` so callers propagate setup errors with `?`.
    pub fn add<P: Plugin>(&mut self, plugin: P, key: impl Into<Key>) -> Result<P::Face, SetupError> {
        let (handle, face) = self.mount(plugin, key)?;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.own_child(handle);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.own_child(handle);
        Ok(face)
    }

    /// Mount a child plugin and return `Result<(PluginHandle, P::Face), SetupError>` so the caller controls teardown explicitly.
    pub fn mount<P: Plugin>(&mut self, plugin: P, key: impl Into<Key>) -> Result<(PluginHandle, P::Face), SetupError> {
        let key = key.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.mount_child(plugin, key, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.mount_child(plugin, key, &mut self.errors)
        }
    }

    /// Export a handle by value on this module's public face (e.g. `s.export("demo/Total@1", total.value)`).
    pub fn export<H: Exportable>(&mut self, name: &str, handle: H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp
            .record_export(name, handle.kind_name(), handle.shape_name(), handle.slot_id());
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp
            .record_export(name, handle.kind_name(), handle.shape_name(), handle.slot_id());
    }

    /// Record a read-only family export on this module's public face (used by `#[derive(Face)]`).
    pub fn export_family(&mut self, name: &'static str, family_id: u64) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.imp.record_export(name, name, "family", family_id);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.imp.record_export(name, name, "family", family_id);
    }

    /// Export an entire typed `#[derive(Face)]` bundle under `key`.
    pub fn export_face<F: Face>(&mut self, key: impl Into<Key>, face: &F) {
        let k = key.into();
        face.export_into(self, &k);
    }

    /// Import a host/provider API face using its default key (e.g. `let store = s.import::<store::Api>();`).
    pub fn import<A: Face>(&mut self) -> A {
        let k = A::default_key();
        A::from_import(self, &k)
    }

    /// Import a typed cross-module plugin/component face under `key` (e.g. `s.import_face::<CounterFace>("remote/badge")`).
    pub fn import_face<F: Face>(&mut self, key: impl Into<Key>) -> F {
        let k = key.into();
        F::from_import(self, &k)
    }

    /// Dynamic per-key setup scoped to a specific family handle (`fam: FamilyRead<S>`).
    ///
    /// Watches key presence in `fam`: runs `build_one(item_key, item_read, s)` when a key appears,
    /// and tears down that child's scope when the key disappears — keeping sibling plugins strictly
    /// isolated.
    ///
    /// Because the watcher observes snapshots of key membership, removing a key and inserting a new
    /// row under the same key before the watcher samples is not observed as a replacement: the
    /// existing child stays mounted and sees a state update on `item_read`. When a reusable name
    /// can refer to distinct runs (such as restarted processes, sessions, or jobs), key the watched
    /// family by a monotonic run id (for example `u64`) and map names to the current id, or remove
    /// the key and wait for teardown before inserting it again.
    pub fn for_each_in<S: StateKind + Codec>(
        &mut self,
        fam: impl Into<FamilyRead<S>>,
        build_one: impl FnMut(S::Key, Read<S>, &mut Setup) -> Result<(), SetupError> + Send + 'static,
    ) -> ActorRef
    where
        S::Key: Ord,
    {
        let fam = fam.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.for_each_in::<S>(fam, build_one, &mut self.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.imp.for_each_in::<S>(fam, build_one, &mut self.errors)
        }
    }

    /// Dynamic per-key setup across all unscoped slots of kind `K`.
    /// For sibling-isolated per-item children, prefer [`Setup::for_each_in`] on a scoped family handle.
    pub fn for_every_key<K: Kind>(&mut self, build_one: impl FnMut(K::Key, &mut Setup) + Send + 'static) -> ActorRef {
        self.imp.for_every_key::<K>(build_one, &mut self.errors)
    }

    /// Returns `true` when running on a deterministic stepped runtime (`Runtime::stepped`),
    /// `false` on real multi-threaded runtimes and WASM guests.
    pub fn is_stepped(&self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.is_stepped()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            false
        }
    }

    /// A spawner for native tasks owned by this plugin (native hosts only): the I/O pumps of a
    /// provider plugin. See [`crate::NativeTasks`]. Handlers stay small functions that return;
    /// a task is for waiting on the outside world (a socket, a process) and handing what it gets
    /// to handlers as messages.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn native_tasks(&self) -> crate::NativeTasks {
        self.imp.native_tasks()
    }

    /// Returns `true` if this module instance was just restarted in place with its host-owned
    /// state preserved (e.g. crash restart, `host.restart`, `swap`, or `reclaim`), and `false`
    /// on cold load.
    pub fn was_restarted(&self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.imp.was_restarted()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::was_restarted()
        }
    }
}

// GroupBuilder<'a, S>, LocalGroupBuilder<'a, S, L>, PairGroupBuilder<'a, A, B>, PairLocalGroupBuilder<'a, A, B, L>

mod sealed {
    pub trait Sealed {}
    impl<S: crate::codec::StateKind> Sealed for crate::handles::StateSlot<S> {}
    impl<A: crate::codec::StateKind, B: crate::codec::StateKind> Sealed
        for (crate::handles::StateSlot<A>, crate::handles::StateSlot<B>)
    {
    }
}

/// State slot argument accepted by [`Setup::group`]: either one `StateSlot<S>` or a pair
/// `(StateSlot<A>, StateSlot<B>)`.
#[diagnostic::on_unimplemented(
    message = "`Setup::group` accepts one `StateSlot<S>` or a pair `(StateSlot<A>, StateSlot<B>)`",
    label = "expected `StateSlot<S>` or `(StateSlot<A>, StateSlot<B>)`"
)]
pub trait GroupSlots: sealed::Sealed {
    type Builder<'a>;
    fn build_group(self, setup: &mut Setup) -> Self::Builder<'_>;
}

impl<S: StateKind + Codec + StateData> GroupSlots for StateSlot<S> {
    type Builder<'a> = GroupBuilder<'a, S>;
    fn build_group(self, setup: &mut Setup) -> GroupBuilder<'_, S> {
        GroupBuilder {
            setup: Some(setup),
            slot: self,
            members: Vec::new(),
            extra_send_targets: Vec::new(),
            spawned: false,
        }
    }
}

impl<A: StateKind + Codec + StateData, B: StateKind + Codec + StateData> GroupSlots for (StateSlot<A>, StateSlot<B>) {
    type Builder<'a> = PairGroupBuilder<'a, A, B>;
    fn build_group(self, setup: &mut Setup) -> PairGroupBuilder<'_, A, B> {
        PairGroupBuilder {
            setup: Some(setup),
            slots: self,
            members: Vec::new(),
            extra_send_targets: Vec::new(),
            spawned: false,
        }
    }
}

/// Builder for a handler group whose state is the host-owned slot.
///
/// Accepts both messages (`To<M>`) and events (`EventRead<E>` / `Emit<E>`) in one serialized
/// order, and optionally carries one group-scoped private `Local<L>` shared by all handlers in
/// the group via [`.local_default::<L>()`](Self::local_default) / [`.local_with(f)`](Self::local_with).
///
/// Spawns automatically on drop (so `s.group(count).on(inc, on_inc).on(set, on_set);` needs no
/// trailing `.spawn()`), or call `.finish()` to obtain an [`ActorRef`] for `s.chain(...)`.
pub struct GroupBuilder<'a, S: StateKind + Codec> {
    setup: Option<&'a mut Setup>,
    slot: StateSlot<S>,
    members: Vec<ErasedGroupMember<GroupState<S>>>,
    extra_send_targets: Vec<(u64, u32)>,
    spawned: bool,
}

impl<'a, S: StateKind + Codec> GroupBuilder<'a, S> {
    /// Declare an additional synchronous `To<M>` send target shared by handlers in this group.
    pub fn declare_send_target<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.extra_send_targets.push((target.slot_id(), 0));
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.extra_send_targets.push((target.raw, target.intern));
        self
    }

    /// Attach one group-scoped `Local<L>` value initialized via `Default::default()`.
    /// Shared sequentially by every handler in this group and rebuilt fresh on instantiation and restart.
    pub fn local_default<L: Default + Send + 'static>(self) -> LocalGroupBuilder<'a, S, L> {
        self.local_with(L::default)
    }

    /// Attach one group-scoped `Local<L>` value initialized via factory `make`.
    /// Shared sequentially by every handler in this group and rebuilt fresh on instantiation and restart.
    pub fn local_with<L: Send + 'static>(
        mut self,
        make: impl Fn() -> L + Send + 'static,
    ) -> LocalGroupBuilder<'a, S, L> {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slot = self.slot;
        let setup = self.setup.take();
        LocalGroupBuilder {
            setup,
            slot,
            local: GroupLocalState::new(Box::new(make)),
            members,
            extra_send_targets,
            spawned: false,
        }
    }

    /// Attach one group-scoped `Local<L>` value initialized from a clonable seed `value`.
    pub fn local<L: Clone + Send + 'static>(self, value: L) -> LocalGroupBuilder<'a, S, L> {
        self.local_with(move || value.clone())
    }

    /// Register a sync or async handler for message `To<M>`, event `EventRead<E>`/`Emit<E>`, or
    /// state `Read<T>`/`StateSlot<T>` taking `(In<K> | Batch<K> | Watch<K>, &mut S)` (or with
    /// trailing `Ctx` without any `()` placeholder), or `&S` in place of `&mut S` if it only reads the state ([`GroupHandler`]).
    ///
    /// A state (`Watch<K>`) member receives the latest value in the group's single serialized order,
    /// may skip intermediate values (coalescing), and does not run in the synchronous pass.
    pub fn on<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: GroupHandler<S, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_with(trigger, f, ())
    }

    /// Register a sync or async handler for message `To<M>`, event `EventRead<E>`/`Emit<E>`, or
    /// state `Read<T>`/`StateSlot<T>` with additional passive parameters (`Dep`, `Opt`, `To`,
    /// `Emit`, `Read`, `FamilyRead`, `FamilySlot`, `ToFamily`, `Config`, `Ctx`, or passive
    /// `Inputs` bundle).
    ///
    /// Note: per-handler `Local<T>` is rejected with a `SetupError`; declare group-scoped local state
    /// once via `.local_default::<L>()` or `.local_with(f)` on the group.
    pub fn on_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: GroupHandler<S, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if F::RESULT_REPLY_APP_ERR {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "group handler whose message reply is `Result<T, E>` returns an outer application error (`Result<Reply<Result<T, E>>, String/&str>`)",
                    "return `Reply<Result<T, E>>` (or `Result<Reply<Result<T, E>>, CallError>` for transport errors) so application failures stay in the reply",
                ));
            }
            return self;
        }
        let msg_slot_id = trigger.trigger_slot_id();
        let trigger_intern = trigger.trigger_intern();
        let window_id = trigger.trigger_window_id();
        let pattern_id = trigger.trigger_pattern_id();
        let (st, extra_metas) = F::init(extra.into_wiring());

        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let native_mb = trigger.into_native_group_source(if T::IS_STATE || window_id != 0 {
            F::IS_OPTIONAL
        } else {
            F::IS_BATCH
        });

        let shared = std::sync::Arc::new(std::sync::Mutex::new((f, st)));
        let s1 = shared.clone();
        let s2 = shared.clone();
        let s3 = shared.clone();
        let s4 = shared.clone();
        let s_async = shared.clone();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let s5 = shared.clone();

        self.members.push(ErasedGroupMember {
            kind: T::Kind::NAME,
            msg_slot_id,
            trigger_intern,
            window_id,
            pattern_id,
            is_event: T::IS_EVENT,
            is_state: T::IS_STATE,
            is_batch: F::IS_BATCH,
            is_optional: F::IS_OPTIONAL,
            is_async: F::IS_ASYNC,
            looks_only: F::LOOKS_ONLY,
            extra_metas,
            declines_on: Vec::new(),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_reg: Box::new(move |reg| {
                let g = s5.lock().unwrap_or_else(|e| e.into_inner());
                F::register_native(&g.1, reg);
            }),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_mb,
            is_ready: Box::new(move |staged| {
                let g = s1.lock().unwrap_or_else(|e| e.into_inner());
                F::is_ready(&g.1, staged)
            }),
            deliver_bytes: Box::new(move |idx, ver, bytes| {
                let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
                F::deliver_bytes(&mut g.1, idx, ver, bytes);
            }),
            reset: Box::new(move || {
                let mut g = s3.lock().unwrap_or_else(|e| e.into_inner());
                F::reset(&mut g.1);
            }),
            run: Box::new(move |state, input, staged| {
                let mut g = s4.lock().unwrap_or_else(|e| e.into_inner());
                let (ref mut func, ref mut pst) = *g;
                func.run(state, pst, input, staged)
            }),
            run_async: Box::new(move |state, input, staged| F::call_async(s_async.clone(), state, input, staged)),
        });
        self
    }

    /// The handler just added may decline its input while `target` is full:
    /// it returns `target.send_or_decline(msg)?`'s decline, is rolled back, and its
    /// input stays first in its queue until `target` has room, so the producer's waiting send
    /// waits. Repeat for each target. Message handlers (`In<M>`) only.
    pub fn declines_on<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        const FIX: &str = "write `.on_with(msg, handler, ..).declines_on(&target)` for a handler taking `In<M>`";
        let slot = target.slot_id();
        let why = match self.members.last_mut() {
            // The module group loop has no decline, so a module that asks for one is
            // told so at setup rather than meeting `Full` at run time.
            _ if cfg!(all(target_arch = "wasm32", not(feature = "host"))) => Some((
                "a module (WASM guest) handler cannot decline yet; only native plugin handlers can",
                "keep what did not fit in state and retry it from a named timer, or move the relay into a native plugin",
            )),
            None => Some((
                "`declines_on` comes after the `.on`/`.on_with` of the handler that declines",
                FIX,
            )),
            Some(m) if m.is_event || m.is_state || m.is_batch || m.window_id != 0 || m.pattern_id != 0 => Some((
                "only a message handler (`In<M>`) can decline; a `Batch`, event, state, window or pattern handler cannot",
                FIX,
            )),
            Some(m) => {
                if !m.declines_on.contains(&slot) {
                    m.declines_on.push(slot);
                }
                None
            }
        };
        if let (Some((why, fix)), Some(setup)) = (why, self.setup.as_mut()) {
            setup.errors.push(SetupError::new(M::NAME, why, fix));
        }
        self
    }

    fn spawn_now(&mut self) -> ActorRef {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slot = self.slot;
        let Some(setup) = self.setup.as_mut() else {
            return ActorRef { id: 0, pass_node: None };
        };
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            setup
                .imp
                .spawn_group(slot, members, extra_send_targets, None, &mut setup.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            setup
                .imp
                .spawn_group(slot, members, extra_send_targets, None, &mut setup.errors)
        }
    }

    /// Register an optional-state handler (`OptWatch<K>`) in this group.
    pub fn on_opt_state<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: GroupHandler<S, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_opt_state_with(trigger, f, ())
    }

    /// Register an optional-state handler (`OptWatch<K>`) with extra passive parameters.
    pub fn on_opt_state_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: GroupHandler<S, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if !F::IS_OPTIONAL {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "`on_opt_state` requires an `OptWatch<S>` handler parameter (got plain `Watch<S>`)",
                    "change the first handler parameter from `Watch<S>` to `OptWatch<S>`",
                ));
            }
            return self;
        }
        self.on_with(trigger, f, extra)
    }

    /// Explicitly finish building this group and return its [`ActorRef`] (e.g. for `s.chain(...)`).
    pub fn finish(mut self) -> ActorRef {
        self.spawn_now()
    }
}

impl<S: StateKind + Codec> Drop for GroupBuilder<'_, S> {
    fn drop(&mut self) {
        if !self.spawned {
            let _ = self.spawn_now();
        }
    }
}

/// The state of a [`Setup::forward`] group: a group must have one, a forwarder needs none.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
#[derive(Debug, Clone, Default, PartialEq, Eq, crate::State)]
#[state(name = "core/Forwarding@1", key = u64)]
struct Forwarding;

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
type ForwardMap<M, T> = std::sync::Arc<dyn Fn(M) -> Option<T> + Send + Sync>;

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
fn forward_one<M, T>(
    m: crate::params::In<M>,
    _: &Forwarding,
    to: To<T>,
    map: crate::params::Config<ForwardMap<M, T>>,
) -> Result<(), crate::params::HandlerErr>
where
    M: RequestKind<Reply = ()> + crate::codec::InKind + Clone,
    T: RequestKind + Codec,
    T::Reply: Codec,
{
    match map(m.into_inner()) {
        Some(out) => to.send_or_decline(out),
        None => Ok(()),
    }
}

/// Handler group builder carrying one group-scoped private `Local<L>` shared by all handlers in
/// the group and rebuilt on every instantiation and crash/restart.
pub struct LocalGroupBuilder<'a, S: StateKind + Codec, L: Send + 'static> {
    setup: Option<&'a mut Setup>,
    slot: StateSlot<S>,
    local: GroupLocalState<L>,
    members: Vec<ErasedGroupMember<GroupState<S>>>,
    extra_send_targets: Vec<(u64, u32)>,
    spawned: bool,
}

impl<'a, S: StateKind + Codec, L: Send + 'static> LocalGroupBuilder<'a, S, L> {
    /// Declare an additional synchronous `To<M>` send target shared by handlers in this group.
    pub fn declare_send_target<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.extra_send_targets.push((target.slot_id(), 0));
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.extra_send_targets.push((target.raw, target.intern));
        self
    }

    /// Register a sync or async handler taking `(In<K> | Batch<K> | Watch<K>, &mut S, Local<L>)`
    /// (with optional trailing `Ctx`), or a handler in the same group that does not take `Local<L>`
    /// (`(In<K> | Batch<K> | Watch<K>, &mut S)`).
    pub fn on<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: LocalGroupHandler<S, L, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_with(trigger, f, ())
    }

    /// Register a sync or async handler with extra passive parameters (and optional `Local<L>` 3rd param).
    pub fn on_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: LocalGroupHandler<S, L, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if F::RESULT_REPLY_APP_ERR {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "group handler whose message reply is `Result<T, E>` returns an outer application error (`Result<Reply<Result<T, E>>, String/&str>`)",
                    "return `Reply<Result<T, E>>` (or `Result<Reply<Result<T, E>>, CallError>` for transport errors) so application failures stay in the reply",
                ));
            }
            return self;
        }
        let msg_slot_id = trigger.trigger_slot_id();
        let trigger_intern = trigger.trigger_intern();
        let window_id = trigger.trigger_window_id();
        let pattern_id = trigger.trigger_pattern_id();
        let (st, extra_metas) = F::init(extra.into_wiring());

        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let native_mb = trigger.into_native_group_source(if T::IS_STATE || window_id != 0 {
            F::IS_OPTIONAL
        } else {
            F::IS_BATCH
        });

        let shared = std::sync::Arc::new(std::sync::Mutex::new((f, st)));
        let s1 = shared.clone();
        let s2 = shared.clone();
        let s3 = shared.clone();
        let s4 = shared.clone();
        let s_async = shared.clone();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let s5 = shared.clone();
        let loc_sync = self.local.clone();
        let loc_async = self.local.clone();

        self.members.push(ErasedGroupMember {
            kind: T::Kind::NAME,
            msg_slot_id,
            trigger_intern,
            window_id,
            pattern_id,
            is_event: T::IS_EVENT,
            is_state: T::IS_STATE,
            is_batch: F::IS_BATCH,
            is_optional: F::IS_OPTIONAL,
            is_async: F::IS_ASYNC,
            looks_only: F::LOOKS_ONLY,
            extra_metas,
            declines_on: Vec::new(),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_reg: Box::new(move |reg| {
                let g = s5.lock().unwrap_or_else(|e| e.into_inner());
                F::register_native(&g.1, reg);
            }),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_mb,
            is_ready: Box::new(move |staged| {
                let g = s1.lock().unwrap_or_else(|e| e.into_inner());
                F::is_ready(&g.1, staged)
            }),
            deliver_bytes: Box::new(move |idx, ver, bytes| {
                let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
                F::deliver_bytes(&mut g.1, idx, ver, bytes);
            }),
            reset: Box::new(move || {
                let mut g = s3.lock().unwrap_or_else(|e| e.into_inner());
                F::reset(&mut g.1);
            }),
            run: Box::new(move |state, input, staged| {
                let mut g = s4.lock().unwrap_or_else(|e| e.into_inner());
                let (ref mut func, ref mut pst) = *g;
                func.run_local(state, &loc_sync, pst, input, staged)
            }),
            run_async: Box::new(move |state, input, staged| {
                F::call_local_async(s_async.clone(), state, loc_async.clone(), input, staged)
            }),
        });
        self
    }

    /// The handler just added may decline its input while `target` is full:
    /// it returns `target.send_or_decline(msg)?`'s decline, is rolled back, and its
    /// input stays first in its queue until `target` has room, so the producer's waiting send
    /// waits. Repeat for each target. Message handlers (`In<M>`) only.
    pub fn declines_on<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        const FIX: &str = "write `.on_with(msg, handler, ..).declines_on(&target)` for a handler taking `In<M>`";
        let slot = target.slot_id();
        let why = match self.members.last_mut() {
            // The module group loop has no decline, so a module that asks for one is
            // told so at setup rather than meeting `Full` at run time.
            _ if cfg!(all(target_arch = "wasm32", not(feature = "host"))) => Some((
                "a module (WASM guest) handler cannot decline yet; only native plugin handlers can",
                "keep what did not fit in state and retry it from a named timer, or move the relay into a native plugin",
            )),
            None => Some((
                "`declines_on` comes after the `.on`/`.on_with` of the handler that declines",
                FIX,
            )),
            Some(m) if m.is_event || m.is_state || m.is_batch || m.window_id != 0 || m.pattern_id != 0 => Some((
                "only a message handler (`In<M>`) can decline; a `Batch`, event, state, window or pattern handler cannot",
                FIX,
            )),
            Some(m) => {
                if !m.declines_on.contains(&slot) {
                    m.declines_on.push(slot);
                }
                None
            }
        };
        if let (Some((why, fix)), Some(setup)) = (why, self.setup.as_mut()) {
            setup.errors.push(SetupError::new(M::NAME, why, fix));
        }
        self
    }

    fn spawn_now(&mut self) -> ActorRef {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slot = self.slot;
        let loc = self.local.clone();
        let local_reset: Box<dyn Fn() + Send + Sync> = Box::new(move || loc.reset());
        let Some(setup) = self.setup.as_mut() else {
            return ActorRef { id: 0, pass_node: None };
        };
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            setup
                .imp
                .spawn_group(slot, members, extra_send_targets, Some(local_reset), &mut setup.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            setup
                .imp
                .spawn_group(slot, members, extra_send_targets, Some(local_reset), &mut setup.errors)
        }
    }

    /// Register an optional-state handler (`OptWatch<K>`) in this local-state group.
    pub fn on_opt_state<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: LocalGroupHandler<S, L, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_opt_state_with(trigger, f, ())
    }

    /// Register an optional-state handler (`OptWatch<K>`) with extra passive parameters.
    pub fn on_opt_state_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: LocalGroupHandler<S, L, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if !F::IS_OPTIONAL {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "`on_opt_state` requires an `OptWatch<S>` handler parameter (got plain `Watch<S>`)",
                    "change the first handler parameter from `Watch<S>` to `OptWatch<S>`",
                ));
            }
            return self;
        }
        self.on_with(trigger, f, extra)
    }

    /// Explicitly finish building this group and return its [`ActorRef`] (e.g. for `s.chain(...)`).
    pub fn finish(mut self) -> ActorRef {
        self.spawn_now()
    }
}

impl<S: StateKind + Codec, L: Send + 'static> Drop for LocalGroupBuilder<'_, S, L> {
    fn drop(&mut self) {
        if !self.spawned {
            let _ = self.spawn_now();
        }
    }
}

/// Builder for a handler group owning two host-owned state slots (`s.group((a, b))`).
///
/// Both states change in the same commit, both survive handler crashes and restarts, and handlers
/// may borrow either state read-only (`&A` / `&B`) to avoid copying or waking watchers of that
/// slot. Passing the same slot twice fails setup with a [`SetupError`].
pub struct PairGroupBuilder<'a, A: StateKind + Codec, B: StateKind + Codec> {
    setup: Option<&'a mut Setup>,
    slots: (StateSlot<A>, StateSlot<B>),
    members: Vec<ErasedGroupMember<PairGroupState<A, B>, (bool, bool)>>,
    extra_send_targets: Vec<(u64, u32)>,
    spawned: bool,
}

impl<'a, A: StateKind + Codec, B: StateKind + Codec> PairGroupBuilder<'a, A, B> {
    /// Declare an additional synchronous `To<M>` send target shared by handlers in this group.
    pub fn declare_send_target<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.extra_send_targets.push((target.slot_id(), 0));
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.extra_send_targets.push((target.raw, target.intern));
        self
    }

    /// Attach one group-scoped `Local<L>` value initialized via `Default::default()`.
    pub fn local_default<L: Default + Send + 'static>(self) -> PairLocalGroupBuilder<'a, A, B, L> {
        self.local_with(L::default)
    }

    /// Attach one group-scoped `Local<L>` value initialized via factory `make`.
    pub fn local_with<L: Send + 'static>(
        mut self,
        make: impl Fn() -> L + Send + 'static,
    ) -> PairLocalGroupBuilder<'a, A, B, L> {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slots = self.slots;
        let setup = self.setup.take();
        PairLocalGroupBuilder {
            setup,
            slots,
            local: GroupLocalState::new(Box::new(make)),
            members,
            extra_send_targets,
            spawned: false,
        }
    }

    /// Attach one group-scoped `Local<L>` value initialized from a clonable seed `value`.
    pub fn local<L: Clone + Send + 'static>(self, value: L) -> PairLocalGroupBuilder<'a, A, B, L> {
        self.local_with(move || value.clone())
    }

    /// Register a sync or async handler taking `(In<K> | Batch<K> | Watch<K>, &A | &mut A, &B | &mut B)`.
    pub fn on<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairGroupHandler<A, B, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_with(trigger, f, ())
    }

    /// Register a sync or async handler with extra passive parameters.
    pub fn on_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairGroupHandler<A, B, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if F::RESULT_REPLY_APP_ERR {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "group handler whose message reply is `Result<T, E>` returns an outer application error (`Result<Reply<Result<T, E>>, String/&str>`)",
                    "return `Reply<Result<T, E>>` (or `Result<Reply<Result<T, E>>, CallError>` for transport errors) so application failures stay in the reply",
                ));
            }
            return self;
        }
        let msg_slot_id = trigger.trigger_slot_id();
        let trigger_intern = trigger.trigger_intern();
        let window_id = trigger.trigger_window_id();
        let pattern_id = trigger.trigger_pattern_id();
        let (st, extra_metas) = F::init(extra.into_wiring());

        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let native_mb = trigger.into_native_group_source(if T::IS_STATE || window_id != 0 {
            F::IS_OPTIONAL
        } else {
            F::IS_BATCH
        });

        let shared = std::sync::Arc::new(std::sync::Mutex::new((f, st)));
        let s1 = shared.clone();
        let s2 = shared.clone();
        let s3 = shared.clone();
        let s4 = shared.clone();
        let s_async = shared.clone();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let s5 = shared.clone();

        self.members.push(ErasedGroupMember {
            kind: T::Kind::NAME,
            msg_slot_id,
            trigger_intern,
            window_id,
            pattern_id,
            is_event: T::IS_EVENT,
            is_state: T::IS_STATE,
            is_batch: F::IS_BATCH,
            is_optional: F::IS_OPTIONAL,
            is_async: F::IS_ASYNC,
            looks_only: (F::LOOKS_ONLY_A, F::LOOKS_ONLY_B),
            extra_metas,
            declines_on: Vec::new(),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_reg: Box::new(move |reg| {
                let g = s5.lock().unwrap_or_else(|e| e.into_inner());
                F::register_native(&g.1, reg);
            }),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_mb,
            is_ready: Box::new(move |staged| {
                let g = s1.lock().unwrap_or_else(|e| e.into_inner());
                F::is_ready(&g.1, staged)
            }),
            deliver_bytes: Box::new(move |idx, ver, bytes| {
                let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
                F::deliver_bytes(&mut g.1, idx, ver, bytes);
            }),
            reset: Box::new(move || {
                let mut g = s3.lock().unwrap_or_else(|e| e.into_inner());
                F::reset(&mut g.1);
            }),
            run: Box::new(move |state, input, staged| {
                let mut g = s4.lock().unwrap_or_else(|e| e.into_inner());
                let (ref mut func, ref mut pst) = *g;
                func.run(state, pst, input, staged)
            }),
            run_async: Box::new(move |state, input, staged| F::call_async(s_async.clone(), state, input, staged)),
        });
        self
    }

    /// See [`GroupBuilder::declines_on`].
    pub fn declines_on<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        const FIX: &str = "write `.on_with(msg, handler, ..).declines_on(&target)` for a handler taking `In<M>`";
        let slot = target.slot_id();
        let why = match self.members.last_mut() {
            _ if cfg!(all(target_arch = "wasm32", not(feature = "host"))) => Some((
                "a module (WASM guest) handler cannot decline yet; only native plugin handlers can",
                "keep what did not fit in state and retry it from a named timer, or move the relay into a native plugin",
            )),
            None => Some((
                "`declines_on` comes after the `.on`/`.on_with` of the handler that declines",
                FIX,
            )),
            Some(m) if m.is_event || m.is_state || m.is_batch || m.window_id != 0 || m.pattern_id != 0 => Some((
                "only a message handler (`In<M>`) can decline; a `Batch`, event, state, window or pattern handler cannot",
                FIX,
            )),
            Some(m) => {
                if !m.declines_on.contains(&slot) {
                    m.declines_on.push(slot);
                }
                None
            }
        };
        if let (Some((why, fix)), Some(setup)) = (why, self.setup.as_mut()) {
            setup.errors.push(SetupError::new(M::NAME, why, fix));
        }
        self
    }

    /// Register an optional-state handler (`OptWatch<K>`) in this group.
    pub fn on_opt_state<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairGroupHandler<A, B, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_opt_state_with(trigger, f, ())
    }

    /// Register an optional-state handler (`OptWatch<K>`) with extra passive parameters.
    pub fn on_opt_state_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairGroupHandler<A, B, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if !F::IS_OPTIONAL {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "`on_opt_state` requires an `OptWatch<S>` handler parameter (got plain `Watch<S>`)",
                    "change the first handler parameter from `Watch<S>` to `OptWatch<S>`",
                ));
            }
            return self;
        }
        self.on_with(trigger, f, extra)
    }

    fn spawn_now(&mut self) -> ActorRef {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slots = self.slots;
        let Some(setup) = self.setup.as_mut() else {
            return ActorRef { id: 0, pass_node: None };
        };
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            setup
                .imp
                .spawn_pair_group(slots, members, extra_send_targets, None, &mut setup.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            setup
                .imp
                .spawn_pair_group(slots, members, extra_send_targets, None, &mut setup.errors)
        }
    }

    /// Explicitly finish building this group and return its [`ActorRef`] (e.g. for `s.chain(...)`).
    pub fn finish(mut self) -> ActorRef {
        self.spawn_now()
    }
}

impl<A: StateKind + Codec, B: StateKind + Codec> Drop for PairGroupBuilder<'_, A, B> {
    fn drop(&mut self) {
        if !self.spawned {
            let _ = self.spawn_now();
        }
    }
}

/// Two-state handler group builder carrying one group-scoped `Local<L>`.
pub struct PairLocalGroupBuilder<'a, A: StateKind + Codec, B: StateKind + Codec, L: Send + 'static> {
    setup: Option<&'a mut Setup>,
    slots: (StateSlot<A>, StateSlot<B>),
    local: GroupLocalState<L>,
    members: Vec<ErasedGroupMember<PairGroupState<A, B>, (bool, bool)>>,
    extra_send_targets: Vec<(u64, u32)>,
    spawned: bool,
}

impl<'a, A: StateKind + Codec, B: StateKind + Codec, L: Send + 'static> PairLocalGroupBuilder<'a, A, B, L> {
    /// Declare an additional synchronous `To<M>` send target shared by handlers in this group.
    pub fn declare_send_target<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.extra_send_targets.push((target.slot_id(), 0));
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.extra_send_targets.push((target.raw, target.intern));
        self
    }

    /// Register a sync or async handler taking `(In<K> | Batch<K> | Watch<K>, &A | &mut A, &B | &mut B, Local<L>)`
    /// or omitting `Local<L>`.
    pub fn on<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairLocalGroupHandler<A, B, L, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_with(trigger, f, ())
    }

    /// Register a sync or async handler with extra passive parameters (and optional `Local<L>`).
    pub fn on_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairLocalGroupHandler<A, B, L, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if F::RESULT_REPLY_APP_ERR {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "group handler whose message reply is `Result<T, E>` returns an outer application error (`Result<Reply<Result<T, E>>, String/&str>`)",
                    "return `Reply<Result<T, E>>` (or `Result<Reply<Result<T, E>>, CallError>` for transport errors) so application failures stay in the reply",
                ));
            }
            return self;
        }
        let msg_slot_id = trigger.trigger_slot_id();
        let trigger_intern = trigger.trigger_intern();
        let window_id = trigger.trigger_window_id();
        let pattern_id = trigger.trigger_pattern_id();
        let (st, extra_metas) = F::init(extra.into_wiring());

        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let native_mb = trigger.into_native_group_source(if T::IS_STATE || window_id != 0 {
            F::IS_OPTIONAL
        } else {
            F::IS_BATCH
        });

        let shared = std::sync::Arc::new(std::sync::Mutex::new((f, st)));
        let s1 = shared.clone();
        let s2 = shared.clone();
        let s3 = shared.clone();
        let s4 = shared.clone();
        let s_async = shared.clone();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let s5 = shared.clone();
        let loc_sync = self.local.clone();
        let loc_async = self.local.clone();

        self.members.push(ErasedGroupMember {
            kind: T::Kind::NAME,
            msg_slot_id,
            trigger_intern,
            window_id,
            pattern_id,
            is_event: T::IS_EVENT,
            is_state: T::IS_STATE,
            is_batch: F::IS_BATCH,
            is_optional: F::IS_OPTIONAL,
            is_async: F::IS_ASYNC,
            looks_only: (F::LOOKS_ONLY_A, F::LOOKS_ONLY_B),
            extra_metas,
            declines_on: Vec::new(),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_reg: Box::new(move |reg| {
                let g = s5.lock().unwrap_or_else(|e| e.into_inner());
                F::register_native(&g.1, reg);
            }),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            native_mb,
            is_ready: Box::new(move |staged| {
                let g = s1.lock().unwrap_or_else(|e| e.into_inner());
                F::is_ready(&g.1, staged)
            }),
            deliver_bytes: Box::new(move |idx, ver, bytes| {
                let mut g = s2.lock().unwrap_or_else(|e| e.into_inner());
                F::deliver_bytes(&mut g.1, idx, ver, bytes);
            }),
            reset: Box::new(move || {
                let mut g = s3.lock().unwrap_or_else(|e| e.into_inner());
                F::reset(&mut g.1);
            }),
            run: Box::new(move |state, input, staged| {
                let mut g = s4.lock().unwrap_or_else(|e| e.into_inner());
                let (ref mut func, ref mut pst) = *g;
                func.run_local(state, &loc_sync, pst, input, staged)
            }),
            run_async: Box::new(move |state, input, staged| {
                F::call_local_async(s_async.clone(), state, loc_async.clone(), input, staged)
            }),
        });
        self
    }

    /// See [`GroupBuilder::declines_on`].
    pub fn declines_on<M: RequestKind + Codec>(mut self, target: &To<M>) -> Self
    where
        M::Reply: Codec,
    {
        const FIX: &str = "write `.on_with(msg, handler, ..).declines_on(&target)` for a handler taking `In<M>`";
        let slot = target.slot_id();
        let why = match self.members.last_mut() {
            _ if cfg!(all(target_arch = "wasm32", not(feature = "host"))) => Some((
                "a module (WASM guest) handler cannot decline yet; only native plugin handlers can",
                "keep what did not fit in state and retry it from a named timer, or move the relay into a native plugin",
            )),
            None => Some((
                "`declines_on` comes after the `.on`/`.on_with` of the handler that declines",
                FIX,
            )),
            Some(m) if m.is_event || m.is_state || m.is_batch || m.window_id != 0 || m.pattern_id != 0 => Some((
                "only a message handler (`In<M>`) can decline; a `Batch`, event, state, window or pattern handler cannot",
                FIX,
            )),
            Some(m) => {
                if !m.declines_on.contains(&slot) {
                    m.declines_on.push(slot);
                }
                None
            }
        };
        if let (Some((why, fix)), Some(setup)) = (why, self.setup.as_mut()) {
            setup.errors.push(SetupError::new(M::NAME, why, fix));
        }
        self
    }

    /// Register an optional-state handler (`OptWatch<K>`) in this local-state group.
    pub fn on_opt_state<T, Marker, WM, F>(self, trigger: T, f: F) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairLocalGroupHandler<A, B, L, T::Kind, Marker>,
        (): IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.on_opt_state_with(trigger, f, ())
    }

    /// Register an optional-state handler (`OptWatch<K>`) with extra passive parameters.
    pub fn on_opt_state_with<T, Marker, W, WM, F>(mut self, trigger: T, f: F, extra: W) -> Self
    where
        T: GroupTrigger,
        T::Kind: StateKind,
        <T::Kind as Kind>::Shape: GroupTriggerShape<T::Kind>,
        F: PairLocalGroupHandler<A, B, L, T::Kind, Marker>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        if !F::IS_OPTIONAL {
            if let Some(setup) = self.setup.as_mut() {
                setup.errors.push(SetupError::new(
                    T::Kind::NAME,
                    "`on_opt_state` requires an `OptWatch<S>` handler parameter (got plain `Watch<S>`)",
                    "change the first handler parameter from `Watch<S>` to `OptWatch<S>`",
                ));
            }
            return self;
        }
        self.on_with(trigger, f, extra)
    }

    fn spawn_now(&mut self) -> ActorRef {
        self.spawned = true;
        let members = std::mem::take(&mut self.members);
        let extra_send_targets = std::mem::take(&mut self.extra_send_targets);
        let slots = self.slots;
        let loc = self.local.clone();
        let local_reset: Box<dyn Fn() + Send + Sync> = Box::new(move || loc.reset());
        let Some(setup) = self.setup.as_mut() else {
            return ActorRef { id: 0, pass_node: None };
        };
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            setup
                .imp
                .spawn_pair_group(slots, members, extra_send_targets, Some(local_reset), &mut setup.errors)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            setup
                .imp
                .spawn_pair_group(slots, members, extra_send_targets, Some(local_reset), &mut setup.errors)
        }
    }

    /// Explicitly finish building this group and return its [`ActorRef`] (e.g. for `s.chain(...)`).
    pub fn finish(mut self) -> ActorRef {
        self.spawn_now()
    }
}

impl<A: StateKind + Codec, B: StateKind + Codec, L: Send + 'static> Drop for PairLocalGroupBuilder<'_, A, B, L> {
    fn drop(&mut self) {
        if !self.spawned {
            let _ = self.spawn_now();
        }
    }
}

// KeyedPlugins<K, F>

/// Runtime keyed plugin table: reconciles mounted child plugins against a dynamic key list,
/// calling `PluginHandle::remove()` automatically whenever a key disappears.
pub struct KeyedPlugins<K: Ord + Clone, F> {
    entries: BTreeMap<K, (PluginHandle, F)>,
}

impl<K: Ord + Clone, F> Default for KeyedPlugins<K, F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord + Clone, F> KeyedPlugins<K, F> {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn get(&self, k: &K) -> Option<&F> {
        self.entries.get(k).map(|(_, f)| f)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&K, &F)> {
        self.entries.iter().map(|(k, (_, f))| (k, f))
    }
    pub fn insert(&mut self, key: K, handle: PluginHandle, face: F) {
        if let Some((old, _)) = self.entries.insert(key, (handle, face)) {
            old.remove();
        }
    }
    pub fn remove(&mut self, key: &K) -> bool {
        if let Some((h, _)) = self.entries.remove(key) {
            h.remove();
            true
        } else {
            false
        }
    }
    pub fn sync(&mut self, desired_keys: &[K], mut make: impl FnMut(&K) -> (PluginHandle, F)) {
        let gone: Vec<K> = self
            .entries
            .keys()
            .filter(|k| !desired_keys.contains(k))
            .cloned()
            .collect();
        for k in gone {
            self.remove(&k);
        }
        for k in desired_keys {
            if !self.entries.contains_key(k) {
                let (h, f) = make(k);
                self.entries.insert(k.clone(), (h, f));
            }
        }
    }
    pub fn clear(&mut self) {
        let old = std::mem::take(&mut self.entries);
        for (_, (h, _)) in old {
            h.remove();
        }
    }
}

impl<K: Ord + Clone, F> Drop for KeyedPlugins<K, F> {
    fn drop(&mut self) {
        self.clear();
    }
}
