//! Handler parameter types (`In`, `Batch`, `Watch`, `Dep`, `Opt`, `To`, `Emit`, `Read`, `Local`, `Ctx`),
//! named-field `#[derive(Inputs)]` bundle traits (`BundleField`), return types (`Out`, `Reply`,
//! `(Out<S>, Reply<R>)`, `Option`, `Result`), and compile-time trigger exclusivity (`In`/`Batch` vs `Watch`).
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
use crate::codec::KeyType;
use crate::codec::{
    CallError, Codec, DecodeError, EventKind, EventShape, InKind, IntoKey, Key, Kind, Meta, RequestKind, RequestShape,
    ShapeTag, StateKind, StateOut, StateShape,
};
use crate::handles::{
    Emit, EventRead, FamilyRead, FamilySlot, GrantedInstancesHandle, LogRead, LogSlot, Read, StateSlot, To, ToFamily,
    WindowHandle,
};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
#[doc(hidden)]
pub use crate::native_rt::NativeParamReg;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
use funga_stroma_core::chan::request::Passed;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

// Compile-time trigger exclusivity

/// Parameter trigger classification.
pub trait ParamMode {}

/// Message/event trigger (`In<M>` or `Batch<M>`) carrying the declared expected reply type.
/// Exactly one per handler; mutually exclusive with `Watch<S>`.
#[doc(hidden)]
pub struct MsgTrigger<Expected = ()>(PhantomData<fn() -> Expected>);
/// Reactive state trigger (`Watch<S>` or an `Inputs` bundle containing a `Watch<S>`).
#[doc(hidden)]
pub struct StateTrigger;
/// Non-triggering parameter (`Dep<S>`, `Opt<S>`, `To<M>`, `Emit<E>`, `Read<S>`, `Local<T>`, `Ctx`, or passive `Inputs` bundle).
#[doc(hidden)]
pub struct Passive;

impl<Expected> ParamMode for MsgTrigger<Expected> {}
impl ParamMode for StateTrigger {}
impl ParamMode for Passive {}

/// Accumulated trigger state across a handler's parameter list.
#[doc(hidden)]
pub struct NoTrigger;
#[doc(hidden)]
pub struct HasMsg<Expected = ()>(PhantomData<fn() -> Expected>);
#[doc(hidden)]
pub struct HasWatch;

#[diagnostic::on_unimplemented(
    message = "invalid handler trigger combination: a handler cannot mix `In`/`Batch` with `Watch`, or take more than one `In`/`Batch`",
    label = "conflicting trigger parameters on handler",
    note = "a handler must take either one `In<M>` / `Batch<M>` or one-or-more `Watch<S>` parameters (never both)",
    note = "to read a state without reacting to it, use `Dep<S>` instead of `Watch<S>`; to handle multiple message types on one state, use `s.group(state).on(...).on(...)`"
)]
pub trait CombineMode<Next: ParamMode> {
    type Out;
}

impl CombineMode<Passive> for NoTrigger {
    type Out = NoTrigger;
}
impl<Expected> CombineMode<MsgTrigger<Expected>> for NoTrigger {
    type Out = HasMsg<Expected>;
}
impl CombineMode<StateTrigger> for NoTrigger {
    type Out = HasWatch;
}

impl<Expected> CombineMode<Passive> for HasMsg<Expected> {
    type Out = HasMsg<Expected>;
}
// Intentionally not implemented:
// - `CombineMode<StateTrigger> for HasMsg<E>`  (rejects In<M> + Watch<S> / watching Inputs bundle)
// - `CombineMode<MsgTrigger<E2>> for HasMsg<E1>` (rejects two In<M>)

impl CombineMode<Passive> for HasWatch {
    type Out = HasWatch;
}
impl CombineMode<StateTrigger> for HasWatch {
    type Out = HasWatch;
}
// Intentionally not implemented:
// - `CombineMode<MsgTrigger<E>> for HasWatch`  (rejects Watch<S> / watching Inputs bundle + In<M>)

#[diagnostic::on_unimplemented(
    message = "handler trigger or reply type mismatch (returned reply `{ActualReply}` does not match the message's declared `reply = ...`, or handler has no trigger parameter)",
    label = "reply type mismatch or missing `In<M>`, `Batch<M>`, or `Watch<S>` trigger",
    note = "if the message declares `#[message(reply = Result<T, E>)]`, return `Reply<Result<T, E>>` (e.g. `Reply(Ok(v))` or `Reply(Err(e))`) instead of `Result<Reply<T>, E>` — returning `Err` as a handler error does not match `Reply = Result<T, E>`",
    note = "every actor handler must declare at least one `In<M>`, `Batch<M>`, or `Watch<S>` parameter (directly or inside a `#[derive(Inputs)]` bundle)"
)]
pub trait ValidTrigger<ActualReply = ()> {
    const IS_WATCH: bool;
}
impl<Expected> ValidTrigger<Expected> for HasMsg<Expected> {
    const IS_WATCH: bool = false;
}
impl ValidTrigger<()> for HasWatch {
    const IS_WATCH: bool = true;
}

/// Inductive left-to-right fold over a nested parameter tuple `(P0, (P1, ... ()))`.
#[doc(hidden)]
pub trait FoldModes<List> {
    type Out;
}
impl<Acc> FoldModes<()> for Acc {
    type Out = Acc;
}
impl<Acc, H: Param, T> FoldModes<(H, T)> for Acc
where
    Acc: CombineMode<H::Mode>,
    <Acc as CombineMode<H::Mode>>::Out: FoldModes<T>,
{
    type Out = <<Acc as CombineMode<H::Mode>>::Out as FoldModes<T>>::Out;
}

// Input bundle (`#[derive(Inputs)]`) traits

#[doc(hidden)]
pub trait BundleFieldMode: ParamMode {}
impl BundleFieldMode for Passive {}
impl BundleFieldMode for StateTrigger {}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "could not combine trigger modes across `#[derive(Inputs)]` fields",
    label = "check earlier field error — every `Inputs` field must be `Watch<S>`, `Dep<S>`, `Opt<S>`, `Read<S>`, `To<M>`, `Emit<E>`, or a nested `Inputs` bundle"
)]
pub trait CombineBundleMode<Rhs: BundleFieldMode> {
    type Out: BundleFieldMode;
}
impl CombineBundleMode<Passive> for Passive {
    type Out = Passive;
}
impl CombineBundleMode<StateTrigger> for Passive {
    type Out = StateTrigger;
}
impl CombineBundleMode<Passive> for StateTrigger {
    type Out = StateTrigger;
}
impl CombineBundleMode<StateTrigger> for StateTrigger {
    type Out = StateTrigger;
}

/// Implemented by every parameter type allowed as a field in a `#[derive(Inputs)]` bundle.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a field in a `#[derive(Inputs)]` bundle",
    label = "unsupported `Inputs` bundle field type",
    note = "an `Inputs` bundle may contain `Watch<S>`, `Dep<S>`, `Opt<S>`, `Read<S>`, `To<M>`, `Emit<E>`, or nested `Inputs` bundles",
    note = "pass `In<M>`, `Batch<M>`, `Local<T>`, or `Ctx` as separate handler parameters outside the bundle"
)]
pub trait BundleField: Param {
    type FieldMode: BundleFieldMode;
    type FieldWiring: Copy + Send + 'static;
    fn field_to_wiring(w: Self::FieldWiring) -> Self::Wiring;
}

// MsgTriggerShape (`In`/`Batch` reject `State`)

/// Marker for group event handlers (`EventKind`), which have no reply and must return `()` or `Result<(), E>`.
#[doc(hidden)]
pub struct GroupNoReply;

#[diagnostic::on_unimplemented(
    message = "`In<{M}>` / `Batch<{M}>` only accepts Message or Event types, not State",
    label = "cannot use `In` or `Batch` on a State type",
    note = "use `Watch<{M}>` to re-run when a state changes, or `Dep<{M}>` to read a state without reacting"
)]
pub trait MsgTriggerShape<M: Kind>: ShapeTag + Sized {
    const IS_EVENT: bool;
    /// Expected reply type for standalone `s.actor` / `s.actor_to` handlers.
    type ExpectedReply: Send + 'static;
    /// Expected reply type for `s.group` handlers (`M::Reply` for messages, `GroupNoReply` for events).
    type GroupExpectedReply: Send + 'static;
}

impl<M: RequestKind> MsgTriggerShape<M> for RequestShape {
    const IS_EVENT: bool = false;
    type ExpectedReply = M::Reply;
    type GroupExpectedReply = M::Reply;
}
impl<E: EventKind> MsgTriggerShape<E> for EventShape {
    const IS_EVENT: bool = true;
    type ExpectedReply = ();
    type GroupExpectedReply = GroupNoReply;
}

/// Shape trait for triggers accepted by `s.group(state).on(...)` (messages, events, and states).
#[diagnostic::on_unimplemented(
    message = "unsupported handler-group trigger kind `{K}`",
    label = "not a Message, Event, or State kind"
)]
pub trait GroupTriggerShape<K: Kind>: ShapeTag + Sized {
    /// Expected reply type for `s.group` handlers (`M::Reply` for messages, `GroupNoReply` for events and states).
    type GroupExpectedReply: Send + 'static;
}

impl<M: RequestKind> GroupTriggerShape<M> for RequestShape {
    type GroupExpectedReply = M::Reply;
}
impl<E: EventKind> GroupTriggerShape<E> for EventShape {
    type GroupExpectedReply = GroupNoReply;
}
impl<S: StateKind> GroupTriggerShape<S> for StateShape {
    type GroupExpectedReply = GroupNoReply;
}

#[doc(hidden)]
pub struct WatchOnlyShape;
impl ShapeTag for WatchOnlyShape {
    const TAG: &'static str = "watch";
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    const ID: u32 = 99;
}
impl<K: Kind<Shape = WatchOnlyShape>> GroupTriggerShape<K> for WatchOnlyShape {
    type GroupExpectedReply = GroupNoReply;
}

#[doc(hidden)]
pub struct WindowTriggerKind<S: StateKind>(PhantomData<fn() -> S>);
impl<S: StateKind> Kind for WindowTriggerKind<S> {
    const NAME: &'static str = S::NAME;
    type Key = S::Key;
    type Shape = WatchOnlyShape;
}

#[doc(hidden)]
pub struct PatternTriggerKind<K: Kind>(PhantomData<fn() -> K>);
impl<K: Kind> Kind for PatternTriggerKind<K> {
    const NAME: &'static str = K::NAME;
    type Key = K::Key;
    type Shape = WatchOnlyShape;
}

// In<M>

/// The single message or event currently being handled.
///
/// Its inner field is private so user structs with a field named `value` (e.g. `SaveReq { key, value }`)
/// are not shadowed. Access fields via `Deref` (`req.value`) or take ownership with `.into_inner()`.
pub struct In<M: Kind>
where
    M::Shape: MsgTriggerShape<M>,
{
    inner: M,
    missed: u64,
    sender_actor: u64,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    ask: Ask,
}

impl<M: Kind> In<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    /// `inner` as `input` brought it (its asker is taken out of `input`).
    pub(crate) fn new(inner: M, missed: u64, input: &mut RunInput) -> Self {
        Self {
            inner,
            missed,
            sender_actor: input.sender_actor,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            ask: std::mem::take(&mut input.ask),
        }
    }

    /// Borrow the underlying message or event value.
    pub fn value(&self) -> &M {
        &self.inner
    }

    /// Consume `In<M>` and move out the underlying message or event value.
    pub fn into_inner(self) -> M {
        self.inner
    }

    /// Number of prior events dropped before this one under `EventOverload::DropOldest` (0 for messages).
    pub fn missed(&self) -> u64 {
        self.missed
    }

    /// Actor ID of the sender, derived from the sending actor's context (`0` if sent from outside an actor).
    pub fn sender_actor(&self) -> u64 {
        self.sender_actor
    }

    /// Whether the asker still waits. False once it has crashed or stopped, or its time limit is over
    /// ([`crate::To::ask_timeout`]): long work can end here. Always true for a one-way message, which is
    /// sent for what it does. Native only.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn is_wanted(&self) -> bool {
        self.ask.is_wanted()
    }
}

impl<M: RequestKind> In<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    /// The message, and the one who waits for its answer: what [`crate::ToFamily::hand_on`] needs.
    pub fn into_parts(self) -> (M, Asker<M::Reply>) {
        let asker = Asker {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            kind: M::NAME,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            sender_actor: self.sender_actor,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            ask: self.ask,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            on_gone: None,
            _r: PhantomData,
        };
        (self.inner, asker)
    }
}

/// What the runtime knows about the request a handler runs on: the slot it came to, who waits, and the
/// way it came if it was handed on.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
#[derive(Clone, Default)]
pub(crate) struct Ask {
    pub(crate) slot: u64,
    pub(crate) watch: Option<funga_stroma_core::chan::request::AskWatch>,
    pub(crate) passed: Option<Arc<Passed>>,
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl Ask {
    /// Whether both are the same request.
    pub(crate) fn is(&self, other: &Ask) -> bool {
        let same_asker = match (&self.watch, &other.watch) {
            (Some(a), Some(b)) => a.is(b),
            (None, None) => true,
            _ => false,
        };
        let same_way = match (&self.passed, &other.passed) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        self.slot == other.slot && same_asker && same_way
    }
    fn is_wanted(&self) -> bool {
        self.watch.as_ref().is_none_or(|w| w.is_wanted())
    }
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub(crate) type OnGone<R> = Box<dyn FnOnce() -> R + Send + 'static>;

/// The one who waits for an answer of type `R` ([`In::into_parts`]). Giving it to `hand_on` gives the duty to
/// answer to another actor. It cannot be copied, so one request goes to one member. It is only a token: the
/// runtime keeps the reply itself while the handler runs, so losing this loses nothing, and what the
/// handler returns is what counts.
#[must_use = "hand the request on with it, or answer: `HandedOn::answer(value)`"]
pub struct Asker<R> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) kind: &'static str,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) sender_actor: u64,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) ask: Ask,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) on_gone: Option<OnGone<R>>,
    pub(crate) _r: PhantomData<fn() -> R>,
}

impl<R> Asker<R> {
    /// See [`In::is_wanted`].
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn is_wanted(&self) -> bool {
        self.ask.is_wanted()
    }

    /// Answer with `fallback()` instead of [`CallError::Gone`] if the target of `hand_on` does not
    /// exist, never mounts, or is removed before answering. It runs only after the route
    /// commits, on the thread settling the reply. Keep it short and nonblocking. If the
    /// caller has already stopped waiting when the reply is settled, it is skipped.
    ///
    /// Every other outcome (an answer, `Full`, `Deadline`, `Failed`, `Crashed`, `Refused`) passes
    /// through unchanged and drops `fallback` unused. If the routing handler rolls back, `fallback`
    /// is dropped unused. If `fallback` panics, the asker receives `CallError::Crashed` and the
    /// settling thread is unaffected. Calling `if_gone` again replaces an earlier fallback.
    ///
    /// ```
    /// use funga_stroma::{HandedOn, HandlerErr, In, Key, Message, Plugin, Runtime, Setup, SetupError, To, ToFamily};
    ///
    /// #[derive(Debug, Clone, Message)]
    /// #[message(name = "if_gone_doc/Ask@1", key = (), reply = Result<u32, String>)]
    /// struct Ask(String);
    ///
    /// #[derive(Debug, Clone, Message)]
    /// #[message(name = "if_gone_doc/Work@1", key = String, reply = Result<u32, String>)]
    /// struct Work;
    ///
    /// fn route(m: In<Ask>, workers: ToFamily<Work>) -> Result<HandedOn<Result<u32, String>>, HandlerErr> {
    ///     let (Ask(name), asker) = m.into_parts();
    ///     let closed = name.clone();
    ///     let asker = asker.if_gone(move || Err(format!("{closed} is closed")));
    ///     workers.hand_on(name, Work, asker)
    /// }
    ///
    /// struct Desk;
    /// impl Plugin for Desk {
    ///     type Face = To<Ask>;
    ///     fn build(self, _: Key, s: &mut Setup) -> Result<To<Ask>, SetupError> {
    ///         let ask = s.message::<Ask>(());
    ///         let workers = s.to_family::<Work>();
    ///         s.actor(route, (ask, workers));
    ///         Ok(ask)
    ///     }
    /// }
    ///
    /// let rt = Runtime::stepped(1);
    /// let (_h, ask) = rt.add(Desk, ())?;
    /// assert_eq!(rt.block_on(ask.ask(Ask("missing".into())))??, Err("missing is closed".into()));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[allow(unused_mut)]
    pub fn if_gone(mut self, fallback: impl FnOnce() -> R + Send + 'static) -> Self {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.on_gone = Some(Box::new(fallback));
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = fallback;
        }
        self
    }
}

/// What a handler returns that handed its request on ([`crate::ToFamily::hand_on`]): the asker gets the answer of the
/// one it was handed to. Returned from the handler it takes effect with everything else the handler did;
/// dropped, nothing was handed on.
#[must_use = "return it from the handler: dropped, the request is not handed on"]
pub struct HandedOn<R>(pub(crate) Handed<R>);

pub(crate) enum Handed<R> {
    Answer(R),
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    Missing(Ask, String, OnGone<R>),
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    On(
        Arc<funga_stroma_core::chan::request::HandingCell<R>>,
        Ask,
        Option<OnGone<R>>,
    ),
}

impl<R> HandedOn<R> {
    /// Answer here after all, in a handler that hands on only some of its requests.
    pub fn answer(value: R) -> Self {
        HandedOn(Handed::Answer(value))
    }
}

/// A handler's reply value that says "handed on": the group or actor loop puts the reply there before it commits.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub(crate) struct HandedOnMark(pub(crate) Arc<dyn crate::native_rt::TakesReply>, pub(crate) Ask);

/// Keep the original asker for validation before commit and the fallback for reply delivery afterwards.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub(crate) struct MissingReply(pub Ask, pub String, pub Box<dyn std::any::Any + Send>);

impl<R: Codec + Send + 'static> Handed<R> {
    /// Only a module's host reads the bytes, and a module cannot hand on.
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Handed::Answer(v) => v.to_bytes(),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            Handed::On(..) | Handed::Missing(..) => Vec::new(),
        }
    }
    fn into_any(self) -> Box<dyn std::any::Any + Send> {
        match self {
            Handed::Answer(v) => Box::new(v),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            Handed::Missing(ask, why, fallback) => Box::new(MissingReply(ask, why, Box::new(fallback))),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            Handed::On(cell, ask, None) => Box::new(HandedOnMark(cell, ask)),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            Handed::On(cell, ask, Some(on_gone)) => Box::new(HandedOnMark(
                Arc::new(crate::native_rt::HandTargetWithGone::new(cell, on_gone)),
                ask,
            )),
        }
    }
}

impl<M: Kind> Deref for In<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    type Target = M;
    fn deref(&self) -> &M {
        &self.inner
    }
}

impl<M: Kind + std::fmt::Debug> std::fmt::Debug for In<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("In").field(&self.inner).finish()
    }
}

// Batch<M> and BatchItem<M>

/// One item in a [`Batch<M>`] paired with its host-authenticated sender metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchItem<M> {
    pub value: M,
    /// Authenticated loader instance name of the sending WASM module (or gated native module),
    /// or `None` for root/native callers or event batches.
    pub sender_module: Option<Arc<str>>,
    /// Sending actor ID (`0` if sent from outside an actor or for event batches).
    pub sender_actor: u64,
}

impl<M> BatchItem<M> {
    /// Borrow the message value.
    pub fn value(&self) -> &M {
        &self.value
    }
    /// Authenticated sender module name (`None` for native/root callers or events).
    pub fn sender_module_name(&self) -> Option<&str> {
        self.sender_module.as_deref()
    }
    /// Consume this item and return its inner message payload.
    pub fn into_inner(self) -> M {
        self.value
    }
}

/// Every waiting message of type `M`, drained as one batch (`for m in msgs { .. }`).
/// In a handler group, state is published once after the batch handler finishes.
pub struct Batch<M: Kind>
where
    M::Shape: MsgTriggerShape<M>,
{
    items: Vec<M>,
    senders: Vec<(Option<Arc<str>>, u64)>,
}

impl<M: Kind> Batch<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    pub(crate) fn new_with_senders(items: Vec<M>, mut senders: Vec<(Option<Arc<str>>, u64)>) -> Self {
        if senders.len() < items.len() {
            senders.resize(items.len(), (None, 0));
        } else {
            senders.truncate(items.len());
        }
        Self { items, senders }
    }
    pub fn len(&self) -> usize {
        self.items.len()
    }
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    pub fn iter(&self) -> std::slice::Iter<'_, M> {
        self.items.iter()
    }
    pub fn into_vec(self) -> Vec<M> {
        self.items
    }
    /// Consume this batch and return each item paired with its authenticated sender.
    pub fn into_items_with_sender(self) -> Vec<BatchItem<M>> {
        self.items
            .into_iter()
            .zip(self.senders)
            .map(|(value, (sender_module, sender_actor))| BatchItem {
                value,
                sender_module,
                sender_actor,
            })
            .collect()
    }
    /// Clone each item paired with its authenticated sender.
    pub fn items_with_sender(&self) -> Vec<BatchItem<M>>
    where
        M: Clone,
    {
        self.items
            .iter()
            .cloned()
            .zip(self.senders.iter().cloned())
            .map(|(value, (sender_module, sender_actor))| BatchItem {
                value,
                sender_module,
                sender_actor,
            })
            .collect()
    }
    /// Iterate over `(&M, sender_module, sender_actor)` without cloning.
    pub fn iter_with_sender(&self) -> impl ExactSizeIterator<Item = (&M, Option<&str>, u64)> {
        self.items
            .iter()
            .zip(self.senders.iter())
            .map(|(v, (smod, sact))| (v, smod.as_deref(), *sact))
    }
    /// Iterate over `(sender_module, sender_actor)` for each item in FIFO order.
    pub fn iter_senders(&self) -> impl ExactSizeIterator<Item = (Option<&str>, u64)> {
        self.senders.iter().map(|(smod, sact)| (smod.as_deref(), *sact))
    }
    /// Look up `(sender_module, sender_actor)` for the item at `index`.
    pub fn sender_at(&self, index: usize) -> Option<(Option<&str>, u64)> {
        self.senders.get(index).map(|(smod, sact)| (smod.as_deref(), *sact))
    }
}

impl<M: Kind> IntoIterator for Batch<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    type Item = M;
    type IntoIter = std::vec::IntoIter<M>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.into_iter()
    }
}

impl<'a, M: Kind> IntoIterator for &'a Batch<M>
where
    M::Shape: MsgTriggerShape<M>,
{
    type Item = &'a M;
    type IntoIter = std::slice::Iter<'a, M>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

// Watch<S>

/// A state whose change re-runs the handler.
/// A handler may take any number of `Watch<S>` parameters (never combined with `In<M>` / `Batch<M>`).
///
/// Has no public fields, and its only inherent receiver method is `.value()` (matching `In<M>`,
/// `Dep<S>`, `Opt<S>`, `OptWatch<S>`, and `BatchItem<M>`). Use associated functions
/// `Watch::meta(&w)`, `Watch::version(&w)`, `Watch::is_live(&w)`, and `Watch::into_arc(w)` for
/// slot metadata without shadowing methods on `S`.
pub struct Watch<S: StateKind> {
    inner: Arc<S>,
    meta: Meta,
    live: bool,
}

impl<S: StateKind> Clone for Watch<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            meta: self.meta,
            live: self.live,
        }
    }
}

impl<S: StateKind> Watch<S> {
    pub(crate) fn new(inner: Arc<S>, meta: Meta, live: bool) -> Self {
        Self { inner, meta, live }
    }
    /// Borrow the underlying state value.
    pub fn value(&self) -> &S {
        &self.inner
    }
    pub fn meta(this: &Self) -> Meta {
        this.meta
    }
    pub fn version(this: &Self) -> u64 {
        this.meta.version
    }
    pub fn is_live(this: &Self) -> bool {
        this.live
    }
    pub fn into_arc(this: Self) -> Arc<S> {
        this.inner
    }
}

impl<S: StateKind> Deref for Watch<S> {
    type Target = S;
    fn deref(&self) -> &S {
        &self.inner
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for Watch<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Watch").field(&*self.inner).finish()
    }
}

// Dep<S> and Opt<S>

/// A state that is only read — changing it runs nothing.
///
/// Owned snapshot (`Arc<S>`), so it carries no lifetime parameter and can be held across `.await`
/// in `async fn` handlers (zero-copy on native; cached on WASM).
pub struct Dep<S: StateKind> {
    inner: Arc<S>,
    meta: Meta,
    live: bool,
}

impl<S: StateKind> Clone for Dep<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            meta: self.meta,
            live: self.live,
        }
    }
}

impl<S: StateKind> Dep<S> {
    pub(crate) fn new(inner: Arc<S>, meta: Meta, live: bool) -> Self {
        Self { inner, meta, live }
    }
    /// Borrow the underlying state value.
    pub fn value(&self) -> &S {
        &self.inner
    }
    pub fn meta(this: &Self) -> Meta {
        this.meta
    }
    pub fn version(this: &Self) -> u64 {
        this.meta.version
    }
    pub fn is_live(this: &Self) -> bool {
        this.live
    }
    pub fn into_arc(this: Self) -> Arc<S> {
        this.inner
    }
}

impl<S: StateKind> Deref for Dep<S> {
    type Target = S;
    fn deref(&self) -> &S {
        &self.inner
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for Dep<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Dep").field(&*self.inner).finish()
    }
}

/// Optional read-only state dependency: `None` while the state slot has no value yet or when an
/// optional permission grant is absent or revoked.
pub struct Opt<S: StateKind>(Option<Dep<S>>);

impl<S: StateKind> Clone for Opt<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: StateKind> Opt<S> {
    pub(crate) fn new(v: Option<Dep<S>>) -> Self {
        Self(v)
    }
    pub fn as_ref(&self) -> Option<&S> {
        self.0.as_deref()
    }
    pub fn value(&self) -> Option<&S> {
        self.0.as_deref()
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
    pub fn into_inner(self) -> Option<Dep<S>> {
        self.0
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for Opt<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Opt").field(&self.0).finish()
    }
}

impl<S: StateKind> Deref for Opt<S> {
    type Target = Option<Dep<S>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Optional reactive state watch: re-runs the handler when `S` changes while granted,
/// is `None` while ungranted or empty without blocking sibling inputs, and runs once with
/// `None` if an optional grant is revoked while running.
pub struct OptWatch<S: StateKind>(Option<Watch<S>>);

impl<S: StateKind> Clone for OptWatch<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: StateKind> OptWatch<S> {
    pub(crate) fn new(v: Option<Watch<S>>) -> Self {
        Self(v)
    }
    pub fn as_ref(&self) -> Option<&S> {
        self.0.as_deref()
    }
    pub fn value(&self) -> Option<&S> {
        self.0.as_deref()
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
    pub fn into_inner(self) -> Option<Watch<S>> {
        self.0
    }
}

impl<S: StateKind> Deref for OptWatch<S> {
    type Target = Option<Watch<S>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for OptWatch<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OptWatch").field(&self.0).finish()
    }
}

// Local<T>

/// Where an actor's `Local<T>` lives between handler runs: a box the actor owns,
/// lent to the running handler by moving one pointer out and back, with no lock and no copy of
/// the value. Empty (null) while a handler holds it.
pub(crate) struct LocalCell<T> {
    ptr: std::sync::atomic::AtomicPtr<T>,
    // Auto traits as for `Mutex<T>`: `Send` and `Sync` exactly when `T: Send`.
    _owns: PhantomData<std::sync::Mutex<T>>,
}

impl<T> LocalCell<T> {
    pub(crate) fn new(v: T) -> Arc<Self> {
        Arc::new(Self {
            ptr: std::sync::atomic::AtomicPtr::new(Box::into_raw(Box::new(v))),
            _owns: PhantomData,
        })
    }

    pub(crate) fn acquire(self: &Arc<Self>) -> Result<Local<T>, HandlerErr> {
        let p = self
            .ptr
            .swap(std::ptr::null_mut(), std::sync::atomic::Ordering::Acquire);
        if p.is_null() {
            return Err(HandlerErr::Call(CallError::Failed(
                "Local<T> is already borrowed (do not leak a Local<T> outside its handler)".into(),
            )));
        }
        // SAFETY: a non-null pointer in the cell always came from `Box::into_raw` (in `new` or
        // in `Local::drop`) and the swap above took sole ownership of it.
        let b = unsafe { Box::from_raw(p) };
        Ok(Local {
            val: std::mem::ManuallyDrop::new(b),
            cell: Arc::clone(self),
        })
    }

    fn put_back(&self, b: Box<T>) {
        let old = self.ptr.swap(Box::into_raw(b), std::sync::atomic::Ordering::Release);
        if !old.is_null() {
            // SAFETY: as in `acquire`; the cell owned this box and the swap took it back.
            drop(unsafe { Box::from_raw(old) });
        }
    }

    /// Replace the stored value with a fresh value (used on group crash/restart).
    pub(crate) fn reset_with(&self, v: T) {
        self.put_back(Box::new(v));
    }
}

/// Shared per-group private state cell owned once by a handler group and rebuilt on instantiation
/// and crash/restart.
#[doc(hidden)]
pub struct GroupLocalState<L: Send + 'static> {
    cell: Arc<LocalCell<L>>,
    make: Arc<std::sync::Mutex<Box<dyn Fn() -> L + Send + 'static>>>,
}

impl<L: Send + 'static> Clone for GroupLocalState<L> {
    fn clone(&self) -> Self {
        Self {
            cell: Arc::clone(&self.cell),
            make: Arc::clone(&self.make),
        }
    }
}

impl<L: Send + 'static> GroupLocalState<L> {
    pub(crate) fn new(make: Box<dyn Fn() -> L + Send + 'static>) -> Self {
        let init = (make)();
        Self {
            cell: LocalCell::new(init),
            make: Arc::new(std::sync::Mutex::new(make)),
        }
    }
    pub(crate) fn acquire(&self) -> Result<Local<L>, HandlerErr> {
        self.cell.acquire()
    }
    pub(crate) fn reset(&self) {
        let fresh = {
            let g = self.make.lock().unwrap_or_else(|e| e.into_inner());
            (g)()
        };
        self.cell.reset_with(fresh);
    }
}

impl<T> Drop for LocalCell<T> {
    fn drop(&mut self) {
        let p = self
            .ptr
            .swap(std::ptr::null_mut(), std::sync::atomic::Ordering::Acquire);
        if !p.is_null() {
            // SAFETY: as in `acquire`; this is the last owner of the cell.
            drop(unsafe { Box::from_raw(p) });
        }
    }
}

/// Private per-actor state that does not survive a swap or crash.
///
/// Carries no lifetime parameter and is `Send` when `T: Send` (and `Sync` only when `T: Send + Sync`,
/// so `Local<Cell<u32>>` is `Send` and `!Sync`), so `mut x: Local<T>` works
/// identically in sync `fn` and `async fn` handlers across `.await` on native and WASM.
/// Do not use `Local<T>` to mirror host-owned state; use `s.group(state_slot)` instead.
pub struct Local<T> {
    val: std::mem::ManuallyDrop<Box<T>>,
    cell: Arc<LocalCell<T>>,
}

impl<T> Deref for Local<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.val
    }
}

impl<T> DerefMut for Local<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.val
    }
}

impl<T> Drop for Local<T> {
    fn drop(&mut self) {
        // SAFETY: `self.val` is initialized at construction and taken exactly once here in Drop.
        let v = unsafe { std::mem::ManuallyDrop::take(&mut self.val) };
        self.cell.put_back(v);
    }
}

/// Initializer wrapper passed when wiring a `Local<T>` parameter.
pub struct LocalInit<T>(pub(crate) Box<dyn Fn() -> T + Send + 'static>);

/// Create a `Local<T>` initializer from a clonable initial value (re-invoked after crash reset).
pub fn local<T: Clone + Send + 'static>(v: T) -> LocalInit<T> {
    LocalInit(Box::new(move || v.clone()))
}

/// Create a `Local<T>` initializer from a factory closure (works for non-`Clone` types).
pub fn local_with<T: Send + 'static>(f: impl Fn() -> T + Send + 'static) -> LocalInit<T> {
    LocalInit(Box::new(f))
}

/// Create a `Local<T>` initializer using `Default::default()`.
pub fn local_default<T: Default + Send + 'static>() -> LocalInit<T> {
    LocalInit(Box::new(T::default))
}

// Config<T> (read-only setup value)

/// Read-only configuration input wired directly with a plain value `T` in `Plugin::build`
/// (no `Local` + `Clone` boilerplate), rebuilt fresh on swap.
///
/// Implements `Deref<Target = T>` (no `DerefMut`), `Clone`, and `Send + Sync`.
pub struct Config<T: Send + Sync + 'static> {
    inner: Arc<T>,
}

impl<T: Send + Sync + 'static> Clone for Config<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Send + Sync + 'static> Config<T> {
    pub fn new(value: T) -> Self {
        Self { inner: Arc::new(value) }
    }
    pub fn into_arc(this: Self) -> Arc<T> {
        this.inner
    }
}

impl<T: Send + Sync + 'static> Deref for Config<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T: Send + Sync + std::fmt::Debug + 'static> std::fmt::Debug for Config<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Config").field(&*self.inner).finish()
    }
}

// WatchFamily<S>

/// Reactive family trigger parameter: re-runs the handler whenever any entry in this scoped or
/// global family is inserted, updated, or removed.
///
/// Derefs to `FamilyRead<S>` so `async fn` handlers call `.len().await`, `.get(&k).await`,
/// `.range_limited(..).await`, and `.child_key(&k)` directly.
pub struct WatchFamily<S: StateKind> {
    family: FamilyRead<S>,
}

impl<S: StateKind> Copy for WatchFamily<S> {}
impl<S: StateKind> Clone for WatchFamily<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: StateKind> WatchFamily<S> {
    pub fn family(this: &Self) -> FamilyRead<S> {
        this.family
    }
}

impl<S: StateKind> Deref for WatchFamily<S> {
    type Target = FamilyRead<S>;
    fn deref(&self) -> &FamilyRead<S> {
        &self.family
    }
}

impl<S: StateKind> std::fmt::Debug for WatchFamily<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WatchFamily<{}#{}>", S::NAME, self.family.family_id())
    }
}

/// Optional reactive family trigger: re-runs the handler when entries in `S` change
/// while granted, evaluates to `None` when the optional grant is absent, and runs once with
/// `None` if the optional grant is revoked while running without freezing sibling watches.
pub struct OptWatchFamily<S: StateKind> {
    family: Option<FamilyRead<S>>,
}

impl<S: StateKind> Copy for OptWatchFamily<S> {}
impl<S: StateKind> Clone for OptWatchFamily<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: StateKind> OptWatchFamily<S> {
    pub(crate) fn new(family: Option<FamilyRead<S>>) -> Self {
        Self { family }
    }
    pub fn as_ref(&self) -> Option<&FamilyRead<S>> {
        self.family.as_ref()
    }
    pub fn family(&self) -> Option<FamilyRead<S>> {
        self.family
    }
    pub fn is_some(&self) -> bool {
        self.family.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.family.is_none()
    }
    pub fn into_inner(self) -> Option<FamilyRead<S>> {
        self.family
    }
}

impl<S: StateKind> Deref for OptWatchFamily<S> {
    type Target = Option<FamilyRead<S>>;
    fn deref(&self) -> &Self::Target {
        &self.family
    }
}

impl<S: StateKind> std::fmt::Debug for OptWatchFamily<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.family {
            Some(fam) => write!(f, "OptWatchFamily(Some<{}#{}>)", S::NAME, fam.family_id()),
            None => write!(f, "OptWatchFamily(None<{}>)", S::NAME),
        }
    }
}

// Window<S>, OptWindow<S>, WindowDep<S>, OptWindowDep<S>

/// Declared bounded family window delivered with the handler's entry.
///
/// Re-runs the handler whenever the bounded slice changes (either because the watched family
/// changed inside/affecting the window or because the cursor state slot in `s.window_around` changed).
/// Requires no `.await` points and holds no full-family copy in guest linear memory.
pub struct Window<S: StateKind> {
    rows: Arc<Vec<(S::Key, S)>>,
    total_len: usize,
    change_seq: u64,
    family: FamilyRead<S>,
}

impl<S: StateKind> Clone for Window<S> {
    fn clone(&self) -> Self {
        Self {
            rows: Arc::clone(&self.rows),
            total_len: self.total_len,
            change_seq: self.change_seq,
            family: self.family,
        }
    }
}

impl<S: StateKind> Window<S> {
    pub(crate) fn new(rows: Arc<Vec<(S::Key, S)>>, total_len: usize, change_seq: u64, family: FamilyRead<S>) -> Self {
        Self {
            rows,
            total_len,
            change_seq,
            family,
        }
    }

    pub fn rows(&self) -> &[(S::Key, S)] {
        &self.rows
    }

    pub fn value(&self) -> &[(S::Key, S)] {
        &self.rows
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Total number of live entries in the underlying family at the moment this window was captured.
    pub fn total_family_len(&self) -> usize {
        self.total_len
    }

    /// Monotonic family `change_seq` at the moment this window was captured.
    pub fn change_seq(&self) -> u64 {
        self.change_seq
    }

    pub fn family(&self) -> FamilyRead<S> {
        self.family
    }

    pub fn child_key(&self, item_key: &S::Key) -> Key {
        self.family.child_key(item_key)
    }

    pub fn iter(&self) -> std::slice::Iter<'_, (S::Key, S)> {
        self.rows.iter()
    }

    pub fn into_vec(self) -> Vec<(S::Key, S)>
    where
        S::Key: Clone,
        S: Clone,
    {
        match Arc::try_unwrap(self.rows) {
            Ok(v) => v,
            Err(arc) => (*arc).clone(),
        }
    }

    /// Binary-search for `key` within this delivered window slice in O(log W).
    pub fn get(&self, key: &S::Key) -> Option<&S>
    where
        S::Key: Ord,
    {
        self.rows
            .binary_search_by(|(k, _)| k.cmp(key))
            .ok()
            .and_then(|idx| self.rows.get(idx).map(|(_, v)| v))
    }
}

impl<S: StateKind> Deref for Window<S> {
    type Target = [(S::Key, S)];
    fn deref(&self) -> &[(S::Key, S)] {
        &self.rows
    }
}

impl<'a, S: StateKind> IntoIterator for &'a Window<S> {
    type Item = &'a (S::Key, S);
    type IntoIter = std::slice::Iter<'a, (S::Key, S)>;
    fn into_iter(self) -> Self::IntoIter {
        self.rows.iter()
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for Window<S>
where
    S::Key: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Window")
            .field("rows", &self.rows)
            .field("total_len", &self.total_len)
            .field("change_seq", &self.change_seq)
            .finish()
    }
}

/// Optional reactive bounded family window:
/// `None` when an optional family grant is absent, and runs once with `None` upon revocation.
pub struct OptWindow<S: StateKind>(Option<Window<S>>);

impl<S: StateKind> Clone for OptWindow<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: StateKind> OptWindow<S> {
    pub(crate) fn new(w: Option<Window<S>>) -> Self {
        Self(w)
    }
    pub fn as_ref(&self) -> Option<&Window<S>> {
        self.0.as_ref()
    }
    pub fn value(&self) -> Option<&[(S::Key, S)]> {
        self.0.as_ref().map(Window::rows)
    }
    pub fn rows(&self) -> &[(S::Key, S)] {
        self.0.as_ref().map_or(&[], Window::rows)
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
    pub fn into_inner(self) -> Option<Window<S>> {
        self.0
    }
}

impl<S: StateKind> Deref for OptWindow<S> {
    type Target = Option<Window<S>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for OptWindow<S>
where
    S::Key: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OptWindow").field(&self.0).finish()
    }
}

/// Passive bounded family window dependency (`Mode = Passive`): delivered with the handler's entry
/// without re-running the handler when the family changes (composable with `In<M>` / `Batch<M>`).
pub struct WindowDep<S: StateKind>(Window<S>);

impl<S: StateKind> Clone for WindowDep<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: StateKind> WindowDep<S> {
    pub(crate) fn new(w: Window<S>) -> Self {
        Self(w)
    }
    pub fn value(&self) -> &[(S::Key, S)] {
        self.0.rows()
    }
    pub fn into_window(self) -> Window<S> {
        self.0
    }
}

impl<S: StateKind> Deref for WindowDep<S> {
    type Target = Window<S>;
    fn deref(&self) -> &Window<S> {
        &self.0
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for WindowDep<S>
where
    S::Key: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("WindowDep").field(&self.0).finish()
    }
}

/// Optional passive bounded family window dependency (`Mode = Passive`; `None` when ungranted).
pub struct OptWindowDep<S: StateKind>(Option<Window<S>>);

impl<S: StateKind> Clone for OptWindowDep<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: StateKind> OptWindowDep<S> {
    pub(crate) fn new(w: Option<Window<S>>) -> Self {
        Self(w)
    }
    pub fn as_ref(&self) -> Option<&Window<S>> {
        self.0.as_ref()
    }
    pub fn value(&self) -> Option<&[(S::Key, S)]> {
        self.0.as_ref().map(Window::rows)
    }
    pub fn rows(&self) -> &[(S::Key, S)] {
        self.0.as_ref().map_or(&[], Window::rows)
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
    pub fn into_inner(self) -> Option<Window<S>> {
        self.0
    }
}

impl<S: StateKind> Deref for OptWindowDep<S> {
    type Target = Option<Window<S>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<S: StateKind + std::fmt::Debug> std::fmt::Debug for OptWindowDep<S>
where
    S::Key: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OptWindowDep").field(&self.0).finish()
    }
}

// GrantedInstances<K> and GrantedInstancesDep<K>

/// Live reactive input holding the sorted list of module instance names currently granted and live
/// for a multi-instance pattern need (`<prefix>*`).
///
/// Re-runs the handler as matching instances appear, unload, or have their grants added or revoked.
pub struct GrantedInstances<K: Kind> {
    instances: Arc<Vec<String>>,
    _t: PhantomData<fn() -> K>,
}

impl<K: Kind> Clone for GrantedInstances<K> {
    fn clone(&self) -> Self {
        Self {
            instances: Arc::clone(&self.instances),
            _t: PhantomData,
        }
    }
}

impl<K: Kind> GrantedInstances<K> {
    pub(crate) fn new(instances: Arc<Vec<String>>) -> Self {
        Self {
            instances,
            _t: PhantomData,
        }
    }
    pub fn instances(&self) -> &[String] {
        &self.instances
    }
    pub fn value(&self) -> &[String] {
        &self.instances
    }
    pub fn len(&self) -> usize {
        self.instances.len()
    }
    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }
    pub fn contains(&self, instance: &str) -> bool {
        self.instances.iter().any(|s| s == instance)
    }
    pub fn iter(&self) -> std::slice::Iter<'_, String> {
        self.instances.iter()
    }
}

impl<K: Kind> Deref for GrantedInstances<K> {
    type Target = [String];
    fn deref(&self) -> &[String] {
        &self.instances
    }
}

impl<'a, K: Kind> IntoIterator for &'a GrantedInstances<K> {
    type Item = &'a String;
    type IntoIter = std::slice::Iter<'a, String>;
    fn into_iter(self) -> Self::IntoIter {
        self.instances.iter()
    }
}

impl<K: Kind> std::fmt::Debug for GrantedInstances<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("GrantedInstances").field(&self.instances).finish()
    }
}

/// Passive snapshot of currently granted and live module instance names for a `<prefix>*` pattern need
/// (`Mode = Passive`, composable with `In<M>` / `Batch<M>`).
pub struct GrantedInstancesDep<K: Kind>(GrantedInstances<K>);

impl<K: Kind> Clone for GrantedInstancesDep<K> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<K: Kind> GrantedInstancesDep<K> {
    pub(crate) fn new(instances: Arc<Vec<String>>) -> Self {
        Self(GrantedInstances::new(instances))
    }
    pub fn instances(&self) -> &[String] {
        self.0.instances()
    }
    pub fn value(&self) -> &[String] {
        self.0.value()
    }
}

impl<K: Kind> Deref for GrantedInstancesDep<K> {
    type Target = GrantedInstances<K>;
    fn deref(&self) -> &GrantedInstances<K> {
        &self.0
    }
}

impl<K: Kind> std::fmt::Debug for GrantedInstancesDep<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("GrantedInstancesDep").field(&self.0.instances).finish()
    }
}

// Ctx (escape hatch)

/// Actor runtime context escape hatch: stop a child actor, mount runtime plugins, read clock/log,
/// open dynamic pattern-granted instance handles, and query the host-authenticated calling module name.
#[derive(Clone)]
pub struct Ctx {
    pub(crate) actor_id: u64,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) sys: funga_stroma_core::System,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) scope: funga_stroma_core::slot::ScopeId,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) sender_mod: u32,
    pub(crate) sender_mod_name: Option<Arc<str>>,
    pub(crate) sender_mod_err: Option<Arc<str>>,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) sender_actor: u64,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) passed: Option<Arc<Passed>>,
}

impl Ctx {
    pub fn actor_id(&self) -> u64 {
        self.actor_id
    }

    /// Loader instance name of the calling WASM module (or module-scoped actor),
    /// captured by the host at request submission time (even if the sender later unloads
    /// before the mailbox drains), or `None` for root/native callers, non-request triggers, or
    /// mixed-sender `Batch<M>` invocations. A native plugin under `bind_grants_module` is named
    /// as the module whose grants bind it.
    pub fn sender_module_name(&self) -> Option<String> {
        if self.sender_mod_err.is_some() {
            return None;
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Some(name) = &self.sender_mod_name {
                return Some(name.to_string());
            }
            self.sys.sender_module_name(self.sender_mod, self.sender_actor)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.sender_mod_name.as_deref().map(str::to_string)
        }
    }

    /// Fail-closed variant of [`Self::sender_module_name`].
    pub fn try_sender_module_name(&self) -> Result<Option<String>, String> {
        if let Some(err) = &self.sender_mod_err {
            return Err(err.to_string());
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Some(name) = &self.sender_mod_name {
                return Ok(Some(name.to_string()));
            }
            if self.sender_mod != 0 {
                return match self.sys.module_name_by_id(self.sender_mod) {
                    Some(name) => Ok(Some(name)),
                    None => Err(format!(
                        "authenticated sender module namespace unavailable for unloaded module id {}",
                        self.sender_mod
                    )),
                };
            }
            Ok(self.sys.actor_acts_for(self.sender_actor))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            Ok(self.sender_mod_name.as_deref().map(str::to_string))
        }
    }

    /// The module that asked first, for a request that was handed on ([`crate::ToFamily::hand_on`]); otherwise the
    /// sender, as [`Self::try_sender_module_name`]. For logs, and for refusing more. Not for granting
    /// anything: the message was written by the sender, who may have put into it what the first asker
    /// never asked for. An error is a refusal, never "nobody". Native only.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn try_asker_module_name(&self) -> Result<Option<String>, String> {
        let Some(first) = self.passed.as_ref().map(|p| p.first()) else {
            return self.try_sender_module_name();
        };
        match &first.sender_mod_name {
            Some(name) => Ok(Some(name.to_string())),
            None if first.from != 0 => self.sys.module_name_by_id(first.from).map(Some).ok_or_else(|| {
                format!(
                    "the module that asked first (id {}) is unloaded and its name is not known",
                    first.from
                )
            }),
            // It was in no module when it was asked about, or nobody looked in time. If it is gone by now, that cannot be
            // told apart any more.
            None if first.sender_actor != 0 && self.sys.actor_rec(first.sender_actor).is_none() => {
                Err("who asked first is gone, and it is not known whether it was in a module".into())
            }
            None => Ok(self.sys.actor_acts_for(first.sender_actor)),
        }
    }

    /// The message kinds a request went through before it was handed on to this one, the first asker's first.
    /// Empty if it came straight from its asker. Native only.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn handed_on_through(&self) -> Vec<String> {
        let mut way: Vec<String> = self
            .passed
            .iter()
            .flat_map(|p| p.steps())
            .map(|s| s.kind.to_string())
            .collect();
        way.reverse();
        way
    }

    /// Monotonic clock reading in nanoseconds (never goes backwards; drives timers and timeouts).
    #[inline(always)]
    pub fn now_ns(&self) -> u64 {
        self.monotonic_now_ns()
    }

    /// Explicit monotonic clock reading in nanoseconds.
    #[inline(always)]
    pub fn monotonic_now_ns(&self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.sys.rt.now().0
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::now_ns()
        }
    }

    /// Fallible monotonic clock reading in nanoseconds.
    pub fn try_now_ns(&self) -> Result<u64, CallError> {
        self.try_monotonic_now_ns()
    }

    /// Fallible monotonic clock reading in nanoseconds.
    pub fn try_monotonic_now_ns(&self) -> Result<u64, CallError> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.sys.check_current_service("core/Now@1")?;
            Ok(self.sys.rt.now().0)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::try_now_ns()
        }
    }

    /// Wall-clock reading (time of day) in nanoseconds since the Unix epoch.
    #[inline(always)]
    pub fn wall_now_ns(&self) -> i64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.sys.rt.wall_now_ns()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::wall_now_ns()
        }
    }

    /// Fallible wall-clock reading in nanoseconds since the Unix epoch.
    pub fn try_wall_now_ns(&self) -> Result<i64, CallError> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.sys.check_current_service("core/Now@1")?;
            Ok(self.sys.rt.wall_now_ns())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::try_wall_now_ns()
        }
    }

    /// Wall-clock reading in whole milliseconds since the Unix epoch.
    #[inline(always)]
    pub fn wall_now_ms(&self) -> i64 {
        self.wall_now_ns().div_euclid(1_000_000)
    }

    /// Fallible wall-clock reading in whole milliseconds since the Unix epoch.
    pub fn try_wall_now_ms(&self) -> Result<i64, CallError> {
        self.try_wall_now_ns().map(|ns| ns.div_euclid(1_000_000))
    }

    /// Combined reading of monotonic and wall-clock time.
    #[inline(always)]
    pub fn time_now(&self) -> crate::codec::TimeReading {
        crate::codec::TimeReading {
            monotonic_ns: self.monotonic_now_ns(),
            wall_ns: self.wall_now_ns(),
        }
    }

    /// Fallible combined reading of monotonic and wall-clock time.
    pub fn try_time_now(&self) -> Result<crate::codec::TimeReading, CallError> {
        Ok(crate::codec::TimeReading {
            monotonic_ns: self.try_monotonic_now_ns()?,
            wall_ns: self.try_wall_now_ns()?,
        })
    }

    /// Returns `true` if this module/plugin was restarted in place (keeping host-owned state)
    /// rather than started cold.
    pub fn was_restarted(&self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.sys.scope_was_restarted(self.scope)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::was_restarted()
        }
    }

    /// Async request for random bytes from `core/RandomBytes@1`.
    pub fn random_bytes_async(&self, len: usize) -> crate::handles::AskFut<Vec<u8>> {
        crate::random_bytes_async(len)
    }

    pub fn log(&self, msg: &str) {
        crate::log(msg);
    }

    /// Open a handle to a message/request slot exported by a dynamically discovered `instance`
    /// (for example from [`GrantedInstances`]; use `to.try_send_dynamic(msg).await` or `to.ask(msg).await`).
    pub fn import_message_from<M: RequestKind + Codec>(&self, instance: &str, key: impl IntoKey<M::Key>) -> To<M>
    where
        M::Reply: Codec,
    {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let kind = crate::plugin::qualify_kind(instance, M::NAME);
            match self.sys.import_request_core_as::<M>(&kind, &[], k) {
                Ok(core) => To {
                    id: self.sys.handle_id(&core),
                    _t: PhantomData,
                },
                Err(_) => To {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                },
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::ctx_import_message_from::<M>(instance, k)
        }
    }

    /// Open a read-only handle to an unscoped managed family exported by dynamically discovered `instance`.
    pub fn import_family_from<S: StateKind + Codec>(&self, instance: &str) -> FamilyRead<S> {
        self.import_family_in_from::<S>(instance, Key::unit())
    }

    /// Open a read-only handle to a scoped managed family exported by dynamically discovered `instance`.
    pub fn import_family_in_from<S: StateKind + Codec>(&self, instance: &str, scope: impl Into<Key>) -> FamilyRead<S> {
        let scope = scope.into();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let kind = crate::plugin::qualify_kind(instance, S::NAME);
            let ns = funga_stroma_core::system::managed_family_ns(&scope.to_wire_bytes());
            match self.sys.hold_family_fp(&kind, &ns, S::KIND_FP, self.scope) {
                Ok(fam) => FamilyRead {
                    id: funga_stroma_core::FamilyHandleId {
                        sys: self.sys.sys_key(),
                        fam: fam.id,
                    },
                    _t: PhantomData,
                },
                Err(_) => FamilyRead {
                    id: funga_stroma_core::FamilyHandleId { sys: 0, fam: 0 },
                    _t: PhantomData,
                },
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::ctx_import_family_in_from::<S>(instance, &scope)
        }
    }

    /// Stop an actor spawned inside this module (enforces stop-before-reclaim).
    pub fn stop(&self, actor: crate::handles::ActorRef) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Some(rec) = self.sys.actor_rec(actor.id) {
                rec.stop.set();
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::stop_actor_ref(actor);
        }
    }

    /// Mount a plugin dynamically at runtime from inside a handler.
    /// Caller owns the returned `PluginHandle` and removes it when done.
    pub fn mount<P: crate::plugin::Plugin>(
        &self,
        plugin: P,
        key: impl Into<crate::codec::Key>,
    ) -> Result<(crate::handles::PluginHandle, P::Face), crate::plugin::SetupError> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            crate::native_rt::mount_in_scope(self.sys.clone(), self.scope, plugin, key.into())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::mount_plugin_runtime(plugin, key.into())
        }
    }
}

// Out<T>, Reply<R>, and Ret

/// Output state return type annotation (`-> Out<Total>`, `-> Out<View>`).
///
/// Transparent type alias paired with the [`Out()`] constructor function so both
/// `fn f(...) -> Out<Total> { Total(1) }` and `fn f(...) -> Out<Total> { Out(Total(1)) }` compile.
pub type Out<T> = T;

/// Optional value wrapper constructor matching `Out<T>` (identity function).
#[allow(non_snake_case)]
#[inline]
pub fn Out<T>(value: T) -> Out<T> {
    value
}

/// Reply returned by a request handler (`-> Reply<R>` or `-> (Out<S>, Reply<R>)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply<R>(pub R);

/// Structured error produced by a handler returning `Result<T, E>`.
#[derive(Debug, Clone)]
pub enum HandlerErr {
    /// Structured `CallError` (preserved across native and WASM boundaries).
    Call(CallError),
    /// Plain application error text.
    Text(String),
    /// The handler declines its input while a named target is full:
    /// made by [`crate::To::send_or_decline`]. A group that declared the target for this handler
    /// (`.declines_on(&target)`) keeps the input first in its queue and offers it again when the
    /// target has room; anywhere else the input is answered `Full`. Native hosts only: a module
    /// (WASM guest) handler cannot decline yet.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    Declined(Declined),
}

/// What a declining handler needs: the full target and how many places it must find there.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
#[derive(Clone)]
pub struct Declined {
    pub(crate) target: u64,
    /// Non-zero when declining on a [`crate::ToFamily`]: matched if `.declines_on(&fam)` was declared.
    pub(crate) family: u64,
    pub(crate) label: String,
    pub(crate) need: usize,
    /// The actor that consumes the target (its slot's producer), if known.
    pub(crate) consumer: Option<u64>,
    /// Declined by [`crate::To::hand_on`]: a handler that did not declare the target simply gets `Full`.
    pub(crate) handing: bool,
    pub(crate) room: std::sync::Arc<dyn funga_stroma_core::chan::request::RoomWatch>,
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl std::fmt::Debug for Declined {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Declined({} needs {} place(s))", self.label, self.need)
    }
}

impl HandlerErr {
    pub fn into_call_error(self) -> CallError {
        match self {
            HandlerErr::Call(e) => e,
            HandlerErr::Text(s) => CallError::Failed(s),
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            HandlerErr::Declined(_) => CallError::Full,
        }
    }
}

impl From<CallError> for HandlerErr {
    fn from(e: CallError) -> Self {
        HandlerErr::Call(e)
    }
}

impl IntoHandlerError for HandlerErr {
    const IS_APP_ERR: bool = false;
    fn into_handler_error(self) -> HandlerErr {
        self
    }
}

/// Conversion into `HandlerErr` that preserves structured `CallError` (e.g. `CallError::Refused`)
/// without stringifying it, while still accepting `String`, `&'static str`, and `DecodeError`.
pub trait IntoHandlerError: Send + 'static {
    /// True for application-level errors (`String`, `&'static str`) rather than transport/decode errors
    /// (`CallError`, `DecodeError`), used to catch returning an application error as a handler error
    /// when a message already declares `Reply = Result<T, E>`.
    const IS_APP_ERR: bool = true;
    fn into_handler_error(self) -> HandlerErr;
}

impl IntoHandlerError for CallError {
    const IS_APP_ERR: bool = false;
    fn into_handler_error(self) -> HandlerErr {
        HandlerErr::Call(self)
    }
}
impl IntoHandlerError for String {
    const IS_APP_ERR: bool = true;
    fn into_handler_error(self) -> HandlerErr {
        HandlerErr::Text(self)
    }
}
impl IntoHandlerError for &'static str {
    const IS_APP_ERR: bool = true;
    fn into_handler_error(self) -> HandlerErr {
        HandlerErr::Text(self.to_string())
    }
}
impl IntoHandlerError for DecodeError {
    const IS_APP_ERR: bool = false;
    fn into_handler_error(self) -> HandlerErr {
        HandlerErr::Call(CallError::Decode(self.0))
    }
}

/// Normalized outcome of executing a handler (state publish bytes + optional reply bytes, or error).
pub enum RetOutcome {
    Ok {
        /// Encoded state payload to publish (if this return type produces a state).
        state_out: Option<Vec<u8>>,
        /// Typed state value boxed as `Any` (zero-decode path for native).
        state_any: Option<Box<dyn std::any::Any + Send + Sync>>,
        /// Encoded reply payload (if this return type carries a `Reply<R>`).
        reply_out: Option<Vec<u8>>,
        /// Typed reply value boxed as `Any` (zero-decode path for native).
        reply_any: Option<Box<dyn std::any::Any + Send>>,
    },
    Err(HandlerErr),
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
#[doc(hidden)]
pub trait OutSlotBound: crate::native_rt::IntoNativeOutSlot {}
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl<T: crate::native_rt::IntoNativeOutSlot> OutSlotBound for T {}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
#[doc(hidden)]
pub trait OutSlotBound {}
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
impl<T> OutSlotBound for T {}

/// Return value trait for standalone handlers (`s.actor` / `s.actor_to`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid actor handler return type",
    label = "unsupported handler return type",
    note = "a handler may return `()`, `Out<S>` (where `S: State`), `Reply<R>`, `(Out<S>, Reply<R>)`, or `Option<...>` / `Result<..., E>` wrapping any of those"
)]
pub trait Ret: Send + 'static {
    /// State slot handle type required when wiring this return value (`()` if none).
    type OutSlot: OutSlotBound;
    /// Expected `RequestKind::Reply` type if this returns `Reply<R>` (or `()` if none).
    type ReplyType: Send + 'static;
    const HAS_STATE_OUT: bool;
    const STATE_KIND: &'static str;
    const HAS_REPLY: bool;
    /// True if `ReplyType` is `Result<T, E>`.
    const REPLY_IS_RESULT: bool = false;
    /// True if this return type can fail with an application-level handler error (`String`/`&str`).
    const HAS_APP_ERR: bool = false;

    fn out_slot_id(out: &Self::OutSlot) -> Option<u64>;
    fn finish(self) -> RetOutcome;
}

impl Ret for () {
    type OutSlot = ();
    type ReplyType = ();
    const HAS_STATE_OUT: bool = false;
    const STATE_KIND: &'static str = "";
    const HAS_REPLY: bool = false;
    fn out_slot_id(_: &()) -> Option<u64> {
        None
    }
    fn finish(self) -> RetOutcome {
        RetOutcome::Ok {
            state_out: None,
            state_any: None,
            reply_out: Some(Vec::new()),
            reply_any: Some(Box::new(())),
        }
    }
}

impl<R: Codec + Send + 'static> Ret for Reply<R> {
    type OutSlot = ();
    type ReplyType = R;
    const HAS_STATE_OUT: bool = false;
    const STATE_KIND: &'static str = "";
    const HAS_REPLY: bool = true;
    const REPLY_IS_RESULT: bool = R::IS_RESULT_REPLY;
    fn out_slot_id(_: &()) -> Option<u64> {
        None
    }
    fn finish(self) -> RetOutcome {
        let bytes = self.0.to_bytes();
        RetOutcome::Ok {
            state_out: None,
            state_any: None,
            reply_out: Some(bytes),
            reply_any: Some(Box::new(self.0)),
        }
    }
}

impl<R: Codec + Send + 'static> Ret for HandedOn<R> {
    type OutSlot = ();
    type ReplyType = R;
    const HAS_STATE_OUT: bool = false;
    const STATE_KIND: &'static str = "";
    const HAS_REPLY: bool = true;
    const REPLY_IS_RESULT: bool = R::IS_RESULT_REPLY;
    fn out_slot_id(_: &()) -> Option<u64> {
        None
    }
    fn finish(self) -> RetOutcome {
        RetOutcome::Ok {
            state_out: None,
            state_any: None,
            reply_out: Some(self.0.to_bytes()),
            reply_any: Some(self.0.into_any()),
        }
    }
}

impl<S: StateOut> Ret for S {
    type OutSlot = StateSlot<S>;
    type ReplyType = ();
    const HAS_STATE_OUT: bool = true;
    const STATE_KIND: &'static str = S::NAME;
    const HAS_REPLY: bool = false;
    fn out_slot_id(out: &StateSlot<S>) -> Option<u64> {
        Some(out.slot_id())
    }
    fn finish(self) -> RetOutcome {
        // Natively where it is written (`funga_stroma_core::state_check`).
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        crate::state_check::check_state(&self);
        let bytes = self.to_bytes();
        RetOutcome::Ok {
            state_out: Some(bytes),
            state_any: Some(Box::new(self)),
            reply_out: Some(Vec::new()),
            reply_any: Some(Box::new(())),
        }
    }
}

impl<S: StateOut, R: Codec + Send + 'static> Ret for (S, Reply<R>) {
    type OutSlot = StateSlot<S>;
    type ReplyType = R;
    const HAS_STATE_OUT: bool = true;
    const STATE_KIND: &'static str = S::NAME;
    const HAS_REPLY: bool = true;
    const REPLY_IS_RESULT: bool = R::IS_RESULT_REPLY;
    fn out_slot_id(out: &StateSlot<S>) -> Option<u64> {
        Some(out.slot_id())
    }
    fn finish(self) -> RetOutcome {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        crate::state_check::check_state(&self.0);
        let sbytes = self.0.to_bytes();
        let rbytes = self.1.0.to_bytes();
        RetOutcome::Ok {
            state_out: Some(sbytes),
            state_any: Some(Box::new(self.0)),
            reply_out: Some(rbytes),
            reply_any: Some(Box::new(self.1.0)),
        }
    }
}

impl<T: Ret> Ret for Option<T> {
    type OutSlot = T::OutSlot;
    type ReplyType = T::ReplyType;
    const HAS_STATE_OUT: bool = T::HAS_STATE_OUT;
    const STATE_KIND: &'static str = T::STATE_KIND;
    const HAS_REPLY: bool = T::HAS_REPLY;
    const REPLY_IS_RESULT: bool = T::REPLY_IS_RESULT;
    const HAS_APP_ERR: bool = T::HAS_APP_ERR;
    fn out_slot_id(out: &Self::OutSlot) -> Option<u64> {
        T::out_slot_id(out)
    }
    fn finish(self) -> RetOutcome {
        match self {
            Some(v) => v.finish(),
            None => RetOutcome::Ok {
                state_out: None,
                state_any: None,
                reply_out: None,
                reply_any: None,
            },
        }
    }
}

impl<T: Ret, E: IntoHandlerError> Ret for Result<T, E> {
    type OutSlot = T::OutSlot;
    type ReplyType = T::ReplyType;
    const HAS_STATE_OUT: bool = T::HAS_STATE_OUT;
    const STATE_KIND: &'static str = T::STATE_KIND;
    const HAS_REPLY: bool = T::HAS_REPLY;
    const REPLY_IS_RESULT: bool = T::REPLY_IS_RESULT;
    const HAS_APP_ERR: bool = T::HAS_APP_ERR || E::IS_APP_ERR;
    fn out_slot_id(out: &Self::OutSlot) -> Option<u64> {
        T::out_slot_id(out)
    }
    fn finish(self) -> RetOutcome {
        match self {
            Ok(v) => v.finish(),
            Err(e) => RetOutcome::Err(e.into_handler_error()),
        }
    }
}

/// Return value trait for handler group `.on(...)` callbacks (the group itself owns & publishes state `S`).
pub type GroupFinishTuple = (bool /* should_publish */, Vec<u8>, Box<dyn std::any::Any + Send>);

#[diagnostic::on_unimplemented(
    message = "`{Self}` does not match the message's reply type `{ExpectedReply}`",
    label = "group handler return type mismatch",
    note = "return `()` for a message with no reply, `Reply<{ExpectedReply}>`, or `Result<..., E>`"
)]
pub trait GroupRet<ExpectedReply: Send + 'static>: Send + 'static {
    const REPLY_IS_RESULT: bool = false;
    const HAS_APP_ERR: bool = false;
    fn finish_group(self) -> Result<GroupFinishTuple, HandlerErr>;
}

impl GroupRet<()> for () {
    fn finish_group(self) -> Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr> {
        Ok((true, Vec::new(), Box::new(())))
    }
}

impl GroupRet<GroupNoReply> for () {
    fn finish_group(self) -> Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr> {
        Ok((true, Vec::new(), Box::new(())))
    }
}

impl<R: Codec + Send + 'static> GroupRet<R> for Reply<R> {
    const REPLY_IS_RESULT: bool = R::IS_RESULT_REPLY;
    fn finish_group(self) -> Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr> {
        let bytes = self.0.to_bytes();
        Ok((true, bytes, Box::new(self.0)))
    }
}

impl<R: Codec + Send + 'static> GroupRet<R> for HandedOn<R> {
    const REPLY_IS_RESULT: bool = R::IS_RESULT_REPLY;
    fn finish_group(self) -> Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr> {
        Ok((true, self.0.to_bytes(), self.0.into_any()))
    }
}

impl<R: Send + 'static, T: GroupRet<R>, E: IntoHandlerError> GroupRet<R> for Result<T, E> {
    const REPLY_IS_RESULT: bool = T::REPLY_IS_RESULT;
    const HAS_APP_ERR: bool = T::HAS_APP_ERR || E::IS_APP_ERR;
    fn finish_group(self) -> Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr> {
        match self {
            Ok(v) => v.finish_group(),
            Err(e) => Err(e.into_handler_error()),
        }
    }
}

// Parameter wiring trait `Param`

/// Runtime parameter descriptor collected during `Setup` (drives both native actors, PassEngine, and WASM `SpawnSpec`).
#[derive(Debug, Clone)]
pub enum ParamMeta {
    MsgIn {
        kind: &'static str,
        shape: &'static str,
        slot_id: u64,
        is_batch: bool,
        intern: u32,
    },
    Watch {
        kind: &'static str,
        slot_id: u64,
        optional: bool,
        intern: u32,
    },
    WatchFamily {
        kind: &'static str,
        family_id: u64,
        optional: bool,
        intern: u32,
    },
    Window {
        kind: &'static str,
        window_id: u32,
        is_watch: bool,
        optional: bool,
        intern: u32,
    },
    GrantedInstances {
        kind: &'static str,
        pattern_id: u32,
        is_watch: bool,
    },
    Dep {
        kind: &'static str,
        slot_id: u64,
        optional: bool,
        intern: u32,
    },
    To {
        kind: &'static str,
        slot_id: u64,
    },
    Emit {
        kind: &'static str,
        slot_id: u64,
    },
    Read {
        kind: &'static str,
        slot_id: u64,
    },
    Family {
        kind: &'static str,
        family_id: u64,
        writable: bool,
    },
    Config,
    Local,
    Ctx,
}

/// Staged state lookup passed into parameter fetching during an in-module pass.
pub trait StagedLookup {
    fn get_staged_any(&self, slot_id: u64) -> Option<&(dyn std::any::Any + Send + Sync)>;
    fn get_staged_bytes(&self, slot_id: u64) -> Option<&[u8]>;
}

pub struct NoStaged;
impl StagedLookup for NoStaged {
    fn get_staged_any(&self, _slot_id: u64) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn get_staged_bytes(&self, _slot_id: u64) -> Option<&[u8]> {
        None
    }
}

/// Per-invocation trigger payload carrier passed to `Param::fetch`.
pub struct RunInput {
    pub msg_bytes: Vec<u8>,
    pub msg_any: Option<Box<dyn std::any::Any + Send>>,
    pub batch_bytes: Vec<Vec<u8>>,
    pub batch_any: Vec<Box<dyn std::any::Any + Send>>,
    pub batch_senders: Vec<(Option<Arc<str>>, u64)>,
    pub missed: u64,
    pub sender_actor: u64,
    pub state_ver: u64,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) ask: Ask,
    pub ctx: Ctx,
}

/// Marker tag indicating a handler parameter is not `Local<T>` (used to disambiguate
/// `LocalGroupBuilder` handlers taking the group's `Local<L>` vs handlers without it).
#[doc(hidden)]
pub struct NotLocal;

/// Marker tag indicating a handler parameter is `Local<T>`.
#[doc(hidden)]
pub struct IsLocal;

/// Uniform parameter abstraction across all handler parameter types (`In`, `Batch`, `Watch`, `Dep`,
/// `Opt`, `To`, `Emit`, `Read`, `Local`, `Ctx`, and `#[derive(Inputs)]` bundles).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid actor handler parameter",
    label = "unsupported handler parameter type",
    note = "valid handler parameters are `In<M>`, `Batch<M>`, `Watch<S>`, `Dep<S>`, `Opt<S>`, `To<M>`, `Emit<E>`, `Read<S>`, `Local<T>`, `Ctx`, or a `#[derive(Inputs)]` struct"
)]
pub trait Param: Sized + 'static {
    type Mode: ParamMode;
    #[doc(hidden)]
    type LocalTag;
    type Wiring;
    type State: Send + 'static;

    /// Number of flat `ParamMeta` entries contributed by this parameter (1 for leaf parameters; sum of fields for `#[derive(Inputs)]` bundles).
    const META_COUNT: u32 = 1;

    /// Whether fetching this parameter reads host-owned state, so a handler taking it must fetch
    /// under the runtime's commit read guard to see one consistent commit. True unless a
    /// parameter is known to read none (a handler that reads no state takes no runtime-wide lock).
    const READS_STATE: bool = true;

    /// Convert wiring into per-actor state and append metadata entries to `metas`.
    fn init(w: Self::Wiring, metas: &mut Vec<ParamMeta>) -> Self::State;

    /// Whether all required state dependencies currently have a value (either staged or in host slot).
    fn is_ready(_st: &Self::State, _staged: &dyn StagedLookup) -> bool {
        true
    }

    /// Deliver an updated byte snapshot from the host (WASM dependency cache).
    fn deliver_bytes(_st: &mut Self::State, _local_idx: u32, _ver: u64, _bytes: &[u8]) {}

    /// Fetch the parameter value for one invocation.
    fn fetch(st: &mut Self::State, input: &mut RunInput, staged: &dyn StagedLookup) -> Result<Self, HandlerErr>;

    /// Reset private state after a crash.
    fn reset(_st: &mut Self::State) {}

    /// Register native state listeners / triggers for this parameter (used by native runner).
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(_st: &Self::State, _reg: &mut crate::native_rt::NativeParamReg) {}
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
type InSourceRegFn = Arc<dyn Fn(&mut crate::native_rt::NativeParamReg, bool) + Send + Sync>;

// ---- Unified InSource<T> for both Message (RequestKind) and Event (EventKind)
pub struct InSource<T: InKind> {
    pub(crate) slot_id: u64,
    pub(crate) intern: u32,
    pub(crate) is_event: bool,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) register_fn: InSourceRegFn,
    pub(crate) _m: PhantomData<fn() -> T>,
}

impl<T: InKind> InSource<T> {
    pub fn from_req(to: To<T>) -> Self
    where
        T: RequestKind,
        T::Reply: Codec,
    {
        let slot_id = to.slot_id();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let intern = 0;
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let intern = to.intern;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let register_fn = {
            Arc::new(
                move |reg: &mut crate::native_rt::NativeParamReg, is_batch: bool| match to.resolve_any() {
                    Ok((sys, crate::handles::imp::ResolvedReq::Typed(r))) => {
                        let _ = sys;
                        reg.set_req_trigger(r, is_batch);
                    }
                    Ok((sys, crate::handles::imp::ResolvedReq::Erased(core, er))) => {
                        reg.set_erased_req_trigger::<T>(sys, core, er, is_batch);
                    }
                    Err(e) => reg.add_error_dir(T::NAME, "serve", e),
                },
            )
        };
        Self {
            slot_id,
            intern,
            is_event: false,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            register_fn,
            _m: PhantomData,
        }
    }

    pub fn from_event(ev: EventRead<T>) -> Self
    where
        T: EventKind,
    {
        let slot_id = ev.slot_id();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let intern = 0;
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let intern = ev.intern;
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let register_fn = {
            Arc::new(
                move |reg: &mut crate::native_rt::NativeParamReg, is_batch: bool| match ev.resolve_any() {
                    Ok((sys, crate::handles::imp::ResolvedEvent::Typed(r))) => {
                        reg.set_event_trigger(sys, ev, r, is_batch);
                    }
                    Ok((sys, crate::handles::imp::ResolvedEvent::Erased(core, er))) => {
                        reg.set_erased_event_trigger::<T>(sys, ev, core, er, is_batch);
                    }
                    Err(e) => reg.add_error_dir(T::NAME, "subscribe", e),
                },
            )
        };
        Self {
            slot_id,
            intern,
            is_event: true,
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            register_fn,
            _m: PhantomData,
        }
    }
}

// Param impl for In<T> (RequestKind or EventKind)
impl<T: InKind> Param for In<T>
where
    T::Shape: MsgTriggerShape<T>,
{
    const READS_STATE: bool = false;
    type Mode = MsgTrigger<<T::Shape as MsgTriggerShape<T>>::ExpectedReply>;
    type LocalTag = NotLocal;
    type Wiring = InSource<T>;
    type State = InSource<T>;

    fn init(w: InSource<T>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::MsgIn {
            kind: T::NAME,
            shape: if w.is_event { "event" } else { "request" },
            slot_id: w.slot_id,
            is_batch: false,
            intern: w.intern,
        });
        w
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        let missed = if st.is_event { input.missed } else { 0 };
        if let Some(any) = input.msg_any.take() {
            let m = *any
                .downcast::<T>()
                .map_err(|_| HandlerErr::Call(CallError::Decode(format!("native In<{}> type mismatch", T::NAME))))?;
            return Ok(In::new(m, missed, input));
        }
        let m = T::from_bytes(&input.msg_bytes)
            .map_err(|e| HandlerErr::Call(CallError::Decode(format!("decode In<{}> failed: {}", T::NAME, e.0))))?;
        Ok(In::new(m, missed, input))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        (st.register_fn)(reg, false);
    }
}

// Param impl for Batch<T> (RequestKind or EventKind)
impl<T: InKind> Param for Batch<T>
where
    T::Shape: MsgTriggerShape<T>,
{
    const READS_STATE: bool = false;
    type Mode = MsgTrigger<()>;
    type LocalTag = NotLocal;
    type Wiring = InSource<T>;
    type State = InSource<T>;

    fn init(w: InSource<T>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::MsgIn {
            kind: T::NAME,
            shape: if w.is_event { "event" } else { "request" },
            slot_id: w.slot_id,
            is_batch: true,
            intern: w.intern,
        });
        w
    }

    fn fetch(_st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        let senders = std::mem::take(&mut input.batch_senders);
        if !input.batch_any.is_empty() {
            let mut items = Vec::with_capacity(input.batch_any.len());
            for a in std::mem::take(&mut input.batch_any) {
                let m = *a.downcast::<T>().map_err(|_| {
                    HandlerErr::Call(CallError::Decode(format!("native Batch<{}> type mismatch", T::NAME)))
                })?;
                items.push(m);
            }
            return Ok(Batch::new_with_senders(items, senders));
        }
        let mut items = Vec::with_capacity(input.batch_bytes.len());
        for b in std::mem::take(&mut input.batch_bytes) {
            let m = T::from_bytes(&b)
                .map_err(|e| HandlerErr::Call(CallError::Decode(format!("decode Batch<{}>: {}", T::NAME, e.0))))?;
            items.push(m);
        }
        Ok(Batch::new_with_senders(items, senders))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        (st.register_fn)(reg, true);
    }
}

#[inline]
fn read_intern_or_zero<S: StateKind>(r: Read<S>) -> u32 {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        let _ = r;
        0
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        r.intern
    }
}

#[inline]
fn family_intern_or_zero<S: StateKind>(f: FamilyRead<S>) -> u32 {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    {
        let _ = f;
        0
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    {
        f.intern
    }
}

// ---- Shared state reader helper for Watch<S>, OptWatch<S>, Dep<S>, Opt<S>
pub struct StateParamState<S: StateKind> {
    pub(crate) read: Read<S>,
    pub(crate) cached: Option<(Arc<S>, Meta)>,
    pub(crate) revoked_absent: bool,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) delivered_by_host: bool,
}

impl<S: StateKind + Codec> StateParamState<S> {
    fn new(read: Read<S>) -> Self {
        Self {
            read,
            cached: None,
            revoked_absent: false,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            delivered_by_host: false,
        }
    }

    fn deliver_host_bytes(&mut self, ver: u64, bytes: &[u8]) {
        if ver == u64::MAX {
            self.cached = None;
            self.revoked_absent = true;
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            {
                self.delivered_by_host = true;
            }
            return;
        }
        self.revoked_absent = false;
        match S::from_bytes(bytes) {
            Ok(v) => {
                let meta = Meta {
                    version: ver,
                    at: Default::default(),
                    cause: None,
                };
                self.cached = Some((Arc::new(v), meta));
                #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
                {
                    self.delivered_by_host = true;
                }
            }
            Err(e) => {
                self.record_decode_fail(&e.0);
            }
        }
    }

    fn has_value(&self, staged: &dyn StagedLookup) -> bool {
        if self.revoked_absent {
            return false;
        }
        let sid = self.read.slot_id();
        if sid != 0 && (staged.get_staged_any(sid).is_some() || staged.get_staged_bytes(sid).is_some()) {
            return true;
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let Ok((sys, res)) = self.read.resolve_any() else {
                return false;
            };
            if !sys.has_current_perm_slot(res.core(), "read") {
                return false;
            }
            res.meta().is_some()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if self.delivered_by_host && self.cached.is_some() {
                return true;
            }
            crate::guest_rt::slot_has_value(self.read.raw, self.read.intern)
        }
    }

    fn fetch_arc(&mut self, staged: &dyn StagedLookup) -> Option<(Arc<S>, Meta, bool)> {
        if self.revoked_absent {
            return None;
        }
        let sid = self.read.slot_id();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if sid != 0
                && let Some(any) = staged.get_staged_any(sid)
            {
                let arc = any.downcast_ref::<Arc<S>>()?.clone();
                let meta = Meta {
                    version: self.read.meta().map(|m| m.version + 1).unwrap_or(1),
                    at: funga_stroma_core::Instant(0),
                    cause: None,
                };
                return Some((arc, meta, true));
            }
            let (sys, res) = self.read.resolve_any().ok()?;
            if !sys.has_current_perm_slot(res.core(), "read") {
                return None;
            }
            sys.check_current_perm_slot(res.core(), "read").ok()?;
            match res {
                crate::handles::imp::ResolvedState::Typed(r) => {
                    let live = r.core.producer_live();
                    // Zero-copy snapshot when backing is SnapshotB; codec copy if SharedB.
                    if let Some(snap) = r
                        .core
                        .chan
                        .downcast_ref::<Arc<funga_stroma_core::chan::state::SnapCell<S>>>()
                    {
                        use funga_stroma_core::chan::state::CellHold;
                        let s = snap.snapshot()?;
                        return Some((s.value, s.meta, live));
                    }
                    let sr = r.look()?;
                    let v = funga_stroma_core::kind::copy_of(&*sr.value).ok()?;
                    Some((Arc::new(v), sr.meta, live))
                }
                crate::handles::imp::ResolvedState::Erased(core, st) => {
                    let live = core.producer_live();
                    let (meta, bytes) = st.latest()?;
                    match S::from_bytes(&bytes) {
                        Ok(v) => Some((Arc::new(v), meta, live)),
                        Err(e) => {
                            core.record_decode_failure(&e.0);
                            None
                        }
                    }
                }
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if sid != 0
                && let Some(b) = staged.get_staged_bytes(sid)
            {
                let v = match S::from_bytes(b) {
                    Ok(v) => v,
                    Err(e) => {
                        crate::guest_rt::decode_fail_raw(self.read.raw, &e.0);
                        return None;
                    }
                };
                let ver = self.cached.as_ref().map(|(_, m)| m.version + 1).unwrap_or(1);
                let meta = Meta {
                    version: ver,
                    at: crate::codec::Instant(0),
                    cause: None,
                };
                let arc = Arc::new(v);
                self.cached = Some((arc.clone(), meta));
                return Some((arc, meta, true));
            }
            let h = crate::guest_rt::resolve_handle(self.read.raw, self.read.intern).ok()?;
            self.read.raw = h;
            if !crate::guest_rt::slot_has_value(h, self.read.intern) {
                self.cached = None;
                return None;
            }
            if self.delivered_by_host
                && let Some((arc, meta)) = &self.cached
            {
                return Some((arc.clone(), *meta, true));
            }
            if let Ok(Some(v)) = crate::guest_rt::read_slot_typed::<S>(h, self.read.intern) {
                let ver = crate::guest_rt::slot_version(h);
                let meta = Meta {
                    version: ver.max(1),
                    at: crate::codec::Instant(0),
                    cause: None,
                };
                let arc = Arc::new(v);
                self.cached = Some((arc.clone(), meta));
                return Some((arc, meta, true));
            }
            None
        }
    }

    fn record_decode_fail(&self, detail: &str) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Ok((_, res)) = self.read.resolve_any() {
                res.core().record_decode_failure(detail);
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let h = crate::guest_rt::resolve_handle(self.read.raw, self.read.intern).unwrap_or(self.read.raw);
            crate::guest_rt::decode_fail_raw(h, detail);
        }
    }
}

// ---- Param + BundleField impl for Watch<S>
impl<S: StateKind + Codec> Param for Watch<S> {
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = Read<S>;
    type State = StateParamState<S>;

    fn init(w: Read<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Watch {
            kind: S::NAME,
            slot_id: w.slot_id(),
            optional: false,
            intern: read_intern_or_zero(w),
        });
        StateParamState::new(w)
    }

    fn is_ready(st: &Self::State, staged: &dyn StagedLookup) -> bool {
        st.has_value(staged)
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, bytes: &[u8]) {
        st.deliver_host_bytes(ver, bytes);
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        let (arc, meta, live) = st.fetch_arc(staged).ok_or_else(|| {
            HandlerErr::Call(CallError::DependencyMissing(format!("Watch<{}> has no value", S::NAME)))
        })?;
        Ok(Watch::new(arc, meta, live))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match st.read.resolve_any() {
            Ok((sys, res)) => {
                res.core().read_by(reg.scope);
                reg.add_watch_any(sys, st.read, res, false)
            }
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for Watch<S> {
    type FieldMode = StateTrigger;
    type FieldWiring = Read<S>;
    fn field_to_wiring(w: Read<S>) -> Read<S> {
        w
    }
}

// Param + BundleField impl for OptWatch<S>
impl<S: StateKind + Codec> Param for OptWatch<S> {
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = Read<S>;
    type State = StateParamState<S>;

    fn init(w: Read<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Watch {
            kind: S::NAME,
            slot_id: w.slot_id(),
            optional: true,
            intern: read_intern_or_zero(w),
        });
        StateParamState::new(w)
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, bytes: &[u8]) {
        st.deliver_host_bytes(ver, bytes);
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(OptWatch::new(
            st.fetch_arc(staged)
                .map(|(arc, meta, live)| Watch::new(arc, meta, live)),
        ))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match st.read.resolve_any() {
            Ok((sys, res)) => {
                res.core().read_by(reg.scope);
                reg.add_watch_any(sys, st.read, res, true)
            }
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for OptWatch<S> {
    type FieldMode = StateTrigger;
    type FieldWiring = Read<S>;
    fn field_to_wiring(w: Read<S>) -> Read<S> {
        w
    }
}

// Param + BundleField impl for WatchFamily<S> and OptWatchFamily<S>
impl<S: StateKind + Codec> Param for WatchFamily<S> {
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = FamilyRead<S>;
    type State = FamilyRead<S>;

    fn init(w: FamilyRead<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::WatchFamily {
            kind: S::NAME,
            family_id: w.family_id(),
            optional: false,
            intern: family_intern_or_zero(w),
        });
        w
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(WatchFamily { family: *st })
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match funga_stroma_core::system::resolve_family_handle(st.id) {
            Ok((sys, fam)) => reg.add_watch_family(sys, fam, false),
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for WatchFamily<S> {
    type FieldMode = StateTrigger;
    type FieldWiring = FamilyRead<S>;
    fn field_to_wiring(w: FamilyRead<S>) -> FamilyRead<S> {
        w
    }
}

pub struct OptFamilyParamState<S: StateKind> {
    pub(crate) family: FamilyRead<S>,
    pub(crate) revoked_absent: bool,
}

impl<S: StateKind + Codec> Param for OptWatchFamily<S> {
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = FamilyRead<S>;
    type State = OptFamilyParamState<S>;

    fn init(w: FamilyRead<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::WatchFamily {
            kind: S::NAME,
            family_id: w.family_id(),
            optional: true,
            intern: family_intern_or_zero(w),
        });
        OptFamilyParamState {
            family: w,
            revoked_absent: false,
        }
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, _bytes: &[u8]) {
        st.revoked_absent = ver == u64::MAX;
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        if st.revoked_absent || input.state_ver == u64::MAX {
            return Ok(OptWatchFamily::new(None));
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let Ok((sys, fam)) = funga_stroma_core::system::resolve_family_handle(st.family.id) else {
                return Ok(OptWatchFamily::new(None));
            };
            if !sys.has_current_perm_family(&fam, "read") {
                return Ok(OptWatchFamily::new(None));
            }
            if sys.check_current_perm_family(&fam, "read").is_err() {
                return Ok(OptWatchFamily::new(None));
            }
            Ok(OptWatchFamily::new(Some(st.family)))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            match crate::guest_rt::resolve_family_handle(st.family.fh, st.family.intern) {
                Ok(fh) => {
                    st.family.fh = fh;
                    if !crate::guest_rt::is_family_granted(fh) {
                        return Ok(OptWatchFamily::new(None));
                    }
                    Ok(OptWatchFamily::new(Some(st.family)))
                }
                Err(_) => Ok(OptWatchFamily::new(None)),
            }
        }
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match funga_stroma_core::system::resolve_family_handle(st.family.id) {
            Ok((sys, fam)) => reg.add_watch_family(sys, fam, true),
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for OptWatchFamily<S> {
    type FieldMode = StateTrigger;
    type FieldWiring = FamilyRead<S>;
    fn field_to_wiring(w: FamilyRead<S>) -> FamilyRead<S> {
        w
    }
}

// Param + BundleField impl for Window<S>, OptWindow<S>, WindowDep<S>, OptWindowDep<S>

pub struct WindowParamState<S: StateKind> {
    pub(crate) handle: WindowHandle<S>,
    pub(crate) revoked_absent: bool,
}

impl<S: StateKind + Codec> WindowParamState<S>
where
    S::Key: Ord,
{
    pub(crate) fn fetch_window(&mut self, input: &RunInput) -> Result<Option<Window<S>>, HandlerErr> {
        if self.revoked_absent || input.state_ver == u64::MAX {
            return Ok(None);
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            crate::native_rt::eval_native_window::<S>(self.handle)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let wd = crate::guest_rt::window_data(self.handle.window_id);
            if !wd.granted {
                return Ok(None);
            }
            let mut out = Vec::with_capacity(wd.rows.len());
            for (kb, vb) in wd.rows.iter() {
                let k = S::Key::decode_key(kb).map_err(|e| {
                    crate::guest_rt::decode_fail_family_raw(self.handle.family.fh, &e.0);
                    HandlerErr::Call(CallError::Decode(e.0))
                })?;
                let v = S::from_bytes(vb).map_err(|e| {
                    crate::guest_rt::decode_fail_family_raw(self.handle.family.fh, &e.0);
                    HandlerErr::Call(CallError::Decode(e.0))
                })?;
                out.push((k, v));
            }
            Ok(Some(Window::new(
                Arc::new(out),
                wd.total_len as usize,
                wd.change_seq,
                self.handle.family,
            )))
        }
    }
}

impl<S: StateKind + Codec> Param for Window<S>
where
    S::Key: Ord,
{
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = WindowHandle<S>;
    type State = WindowParamState<S>;

    fn init(w: WindowHandle<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Window {
            kind: S::NAME,
            window_id: w.window_id,
            is_watch: true,
            optional: false,
            intern: family_intern_or_zero(w.family),
        });
        WindowParamState {
            handle: w,
            revoked_absent: false,
        }
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, _bytes: &[u8]) {
        st.revoked_absent = ver == u64::MAX;
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        st.fetch_window(input)?.ok_or_else(|| {
            HandlerErr::Call(CallError::DependencyMissing(format!(
                "Window<{}> is ungranted",
                S::NAME
            )))
        })
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_window(st.handle.window_id, st.handle.family.id, S::NAME, true, false);
    }
}

impl<S: StateKind + Codec> BundleField for Window<S>
where
    S::Key: Ord,
{
    type FieldMode = StateTrigger;
    type FieldWiring = WindowHandle<S>;
    fn field_to_wiring(w: WindowHandle<S>) -> WindowHandle<S> {
        w
    }
}

impl<S: StateKind + Codec> Param for OptWindow<S>
where
    S::Key: Ord,
{
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = WindowHandle<S>;
    type State = WindowParamState<S>;

    fn init(w: WindowHandle<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Window {
            kind: S::NAME,
            window_id: w.window_id,
            is_watch: true,
            optional: true,
            intern: family_intern_or_zero(w.family),
        });
        WindowParamState {
            handle: w,
            revoked_absent: false,
        }
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, _bytes: &[u8]) {
        st.revoked_absent = ver == u64::MAX;
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(OptWindow::new(st.fetch_window(input)?))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_window(st.handle.window_id, st.handle.family.id, S::NAME, true, true);
    }
}

impl<S: StateKind + Codec> BundleField for OptWindow<S>
where
    S::Key: Ord,
{
    type FieldMode = StateTrigger;
    type FieldWiring = WindowHandle<S>;
    fn field_to_wiring(w: WindowHandle<S>) -> WindowHandle<S> {
        w
    }
}

impl<S: StateKind + Codec> Param for WindowDep<S>
where
    S::Key: Ord,
{
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = WindowHandle<S>;
    type State = WindowParamState<S>;

    fn init(w: WindowHandle<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Window {
            kind: S::NAME,
            window_id: w.window_id,
            is_watch: false,
            optional: false,
            intern: family_intern_or_zero(w.family),
        });
        WindowParamState {
            handle: w,
            revoked_absent: false,
        }
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, _bytes: &[u8]) {
        st.revoked_absent = ver == u64::MAX;
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        st.fetch_window(input)?.map(WindowDep::new).ok_or_else(|| {
            HandlerErr::Call(CallError::DependencyMissing(format!(
                "WindowDep<{}> is ungranted",
                S::NAME
            )))
        })
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_window(st.handle.window_id, st.handle.family.id, S::NAME, false, false);
    }
}

impl<S: StateKind + Codec> BundleField for WindowDep<S>
where
    S::Key: Ord,
{
    type FieldMode = Passive;
    type FieldWiring = WindowHandle<S>;
    fn field_to_wiring(w: WindowHandle<S>) -> WindowHandle<S> {
        w
    }
}

impl<S: StateKind + Codec> Param for OptWindowDep<S>
where
    S::Key: Ord,
{
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = WindowHandle<S>;
    type State = WindowParamState<S>;

    fn init(w: WindowHandle<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Window {
            kind: S::NAME,
            window_id: w.window_id,
            is_watch: false,
            optional: true,
            intern: family_intern_or_zero(w.family),
        });
        WindowParamState {
            handle: w,
            revoked_absent: false,
        }
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, _bytes: &[u8]) {
        st.revoked_absent = ver == u64::MAX;
    }

    fn fetch(st: &mut Self::State, input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(OptWindowDep::new(st.fetch_window(input)?))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_window(st.handle.window_id, st.handle.family.id, S::NAME, false, true);
    }
}

impl<S: StateKind + Codec> BundleField for OptWindowDep<S>
where
    S::Key: Ord,
{
    type FieldMode = Passive;
    type FieldWiring = WindowHandle<S>;
    fn field_to_wiring(w: WindowHandle<S>) -> WindowHandle<S> {
        w
    }
}

// Param + BundleField impl for GrantedInstances<K> and GrantedInstancesDep<K>

pub struct GrantedInstancesParamState<K: Kind> {
    pub(crate) handle: GrantedInstancesHandle<K>,
}

impl<K: Kind> GrantedInstancesParamState<K> {
    pub(crate) fn fetch_instances(&self) -> Arc<Vec<String>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            crate::native_rt::eval_native_pattern(self.handle.pattern_id)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::pattern_data(self.handle.pattern_id).instances
        }
    }
}

impl<K: Kind> Param for GrantedInstances<K> {
    const READS_STATE: bool = false;
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = GrantedInstancesHandle<K>;
    type State = GrantedInstancesParamState<K>;

    fn init(w: GrantedInstancesHandle<K>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::GrantedInstances {
            kind: K::NAME,
            pattern_id: w.pattern_id,
            is_watch: true,
        });
        GrantedInstancesParamState { handle: w }
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(GrantedInstances::new(st.fetch_instances()))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_pattern(st.handle.pattern_id, K::NAME, true);
    }
}

impl<K: Kind> BundleField for GrantedInstances<K> {
    type FieldMode = StateTrigger;
    type FieldWiring = GrantedInstancesHandle<K>;
    fn field_to_wiring(w: GrantedInstancesHandle<K>) -> GrantedInstancesHandle<K> {
        w
    }
}

impl<K: Kind> Param for GrantedInstancesDep<K> {
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = GrantedInstancesHandle<K>;
    type State = GrantedInstancesParamState<K>;

    fn init(w: GrantedInstancesHandle<K>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::GrantedInstances {
            kind: K::NAME,
            pattern_id: w.pattern_id,
            is_watch: false,
        });
        GrantedInstancesParamState { handle: w }
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(GrantedInstancesDep::new(st.fetch_instances()))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        reg.add_pattern(st.handle.pattern_id, K::NAME, false);
    }
}

impl<K: Kind> BundleField for GrantedInstancesDep<K> {
    type FieldMode = Passive;
    type FieldWiring = GrantedInstancesHandle<K>;
    fn field_to_wiring(w: GrantedInstancesHandle<K>) -> GrantedInstancesHandle<K> {
        w
    }
}

// ---- Param + BundleField impl for Dep<S>
impl<S: StateKind + Codec> Param for Dep<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = Read<S>;
    type State = StateParamState<S>;

    fn init(w: Read<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Dep {
            kind: S::NAME,
            slot_id: w.slot_id(),
            optional: false,
            intern: read_intern_or_zero(w),
        });
        StateParamState::new(w)
    }

    fn is_ready(st: &Self::State, staged: &dyn StagedLookup) -> bool {
        st.has_value(staged)
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, bytes: &[u8]) {
        st.deliver_host_bytes(ver, bytes);
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        let (arc, meta, live) = st
            .fetch_arc(staged)
            .ok_or_else(|| HandlerErr::Call(CallError::DependencyMissing(format!("Dep<{}> has no value", S::NAME))))?;
        Ok(Dep::new(arc, meta, live))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match st.read.resolve_any() {
            Ok((_, res)) => {
                res.core().read_by(reg.scope);
                reg.add_dep(res.core().clone(), res.notifier(), false)
            }
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for Dep<S> {
    type FieldMode = Passive;
    type FieldWiring = Read<S>;
    fn field_to_wiring(w: Read<S>) -> Read<S> {
        w
    }
}

// ---- Param + BundleField impl for Opt<S>
impl<S: StateKind + Codec> Param for Opt<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = Read<S>;
    type State = StateParamState<S>;

    fn init(w: Read<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Dep {
            kind: S::NAME,
            slot_id: w.slot_id(),
            optional: true,
            intern: read_intern_or_zero(w),
        });
        StateParamState::new(w)
    }

    fn deliver_bytes(st: &mut Self::State, _local_idx: u32, ver: u64, bytes: &[u8]) {
        st.deliver_host_bytes(ver, bytes);
    }

    fn fetch(st: &mut Self::State, _input: &mut RunInput, staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(Opt::new(
            st.fetch_arc(staged).map(|(arc, meta, live)| Dep::new(arc, meta, live)),
        ))
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match st.read.resolve_any() {
            Ok((_, res)) => {
                res.core().read_by(reg.scope);
                reg.add_dep(res.core().clone(), res.notifier(), true)
            }
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for Opt<S> {
    type FieldMode = Passive;
    type FieldWiring = Read<S>;
    fn field_to_wiring(w: Read<S>) -> Read<S> {
        w
    }
}

// ---- Param + BundleField impl for To<M>, Emit<E>, Read<S>
impl<M: RequestKind + Codec> Param for To<M>
where
    M::Reply: Codec,
{
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = To<M>;
    type State = To<M>;
    fn init(w: To<M>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::To {
            kind: M::NAME,
            slot_id: w.slot_id(),
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        if let Err(e) = funga_stroma_core::system::resolve_follow_handle(st.id) {
            reg.add_error_dir(M::NAME, "call", e);
        }
    }
}

impl<M: RequestKind + Codec> BundleField for To<M>
where
    M::Reply: Codec,
{
    type FieldMode = Passive;
    type FieldWiring = To<M>;
    fn field_to_wiring(w: To<M>) -> To<M> {
        w
    }
}

impl<E: EventKind + Codec> Param for Emit<E> {
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = Emit<E>;
    type State = Emit<E>;
    fn init(w: Emit<E>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Emit {
            kind: E::NAME,
            slot_id: w.slot_id(),
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        if let Err(e) = funga_stroma_core::system::resolve_handle(st.id) {
            reg.add_error_dir(E::NAME, "emit", e);
        }
    }
}

impl<E: EventKind + Codec> BundleField for Emit<E> {
    type FieldMode = Passive;
    type FieldWiring = Emit<E>;
    fn field_to_wiring(w: Emit<E>) -> Emit<E> {
        w
    }
}

impl<S: StateKind + Codec> Param for Read<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = Read<S>;
    type State = Read<S>;
    fn init(w: Read<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Read {
            kind: S::NAME,
            slot_id: w.slot_id(),
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match funga_stroma_core::system::resolve_follow_handle(st.id) {
            Ok((_, core)) => core.read_by(reg.scope),
            Err(e) => reg.add_error(S::NAME, e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for Read<S> {
    type FieldMode = Passive;
    type FieldWiring = Read<S>;
    fn field_to_wiring(w: Read<S>) -> Read<S> {
        w
    }
}

// Param + BundleField impl for FamilyRead<S>, FamilySlot<S>, ToFamily<M>, LogRead<S>, LogSlot<S>
impl<S: StateKind + Codec> Param for FamilyRead<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = FamilyRead<S>;
    type State = FamilyRead<S>;
    fn init(w: FamilyRead<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Family {
            kind: S::NAME,
            family_id: w.family_id(),
            writable: false,
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        if let Err(e) = funga_stroma_core::system::resolve_family_handle(st.id) {
            reg.add_error(S::NAME, e);
        }
    }
}

impl<S: StateKind + Codec> BundleField for FamilyRead<S> {
    type FieldMode = Passive;
    type FieldWiring = FamilyRead<S>;
    fn field_to_wiring(w: FamilyRead<S>) -> FamilyRead<S> {
        w
    }
}

impl<S: StateKind + Codec> Param for FamilySlot<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = FamilySlot<S>;
    type State = FamilySlot<S>;
    fn init(w: FamilySlot<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Family {
            kind: S::NAME,
            family_id: w.family_id(),
            writable: true,
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match funga_stroma_core::system::resolve_family_handle(st.id) {
            Ok(_) => reg.add_family_write(S::NAME, st.id),
            Err(e) => reg.add_error_dir(S::NAME, "publish", e),
        }
    }
}

impl<S: StateKind + Codec> BundleField for FamilySlot<S> {
    type FieldMode = Passive;
    type FieldWiring = FamilySlot<S>;
    fn field_to_wiring(w: FamilySlot<S>) -> FamilySlot<S> {
        w
    }
}

impl<M: RequestKind + Codec> Param for ToFamily<M>
where
    M::Reply: Codec,
{
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = ToFamily<M>;
    type State = ToFamily<M>;
    fn init(w: ToFamily<M>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Family {
            kind: M::NAME,
            family_id: w.family_id(),
            writable: false,
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        if let Err(e) = funga_stroma_core::system::resolve_family_handle(st.id) {
            reg.add_error_dir(M::NAME, "call", e);
        }
    }
}

impl<M: RequestKind + Codec> BundleField for ToFamily<M>
where
    M::Reply: Codec,
{
    type FieldMode = Passive;
    type FieldWiring = ToFamily<M>;
    fn field_to_wiring(w: ToFamily<M>) -> ToFamily<M> {
        w
    }
}

impl<S: StateKind<Key = u64> + Codec> Param for LogRead<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = LogRead<S>;
    type State = LogRead<S>;
    fn init(w: LogRead<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Family {
            kind: S::NAME,
            family_id: w.family.family_id(),
            writable: false,
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
}

impl<S: StateKind<Key = u64> + Codec> BundleField for LogRead<S> {
    type FieldMode = Passive;
    type FieldWiring = LogRead<S>;
    fn field_to_wiring(w: LogRead<S>) -> LogRead<S> {
        w
    }
}

impl<S: StateKind<Key = u64> + Codec> Param for LogSlot<S> {
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = LogSlot<S>;
    type State = LogSlot<S>;
    fn init(w: LogSlot<S>, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Family {
            kind: S::NAME,
            family_id: w.family.family_id(),
            writable: true,
        });
        w
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(*st)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::State, reg: &mut crate::native_rt::NativeParamReg) {
        match funga_stroma_core::system::resolve_family_handle(st.family.id) {
            Ok(_) => reg.add_family_write(S::NAME, st.family.id),
            Err(e) => reg.add_error_dir(S::NAME, "publish", e),
        }
    }
}

impl<S: StateKind<Key = u64> + Codec> BundleField for LogSlot<S> {
    type FieldMode = Passive;
    type FieldWiring = LogSlot<S>;
    fn field_to_wiring(w: LogSlot<S>) -> LogSlot<S> {
        w
    }
}

// Param impl for Config<T> (read-only setup value, no Clone needed)
impl<T: Send + Sync + 'static> Param for Config<T> {
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = T;
    type State = Arc<T>;
    fn init(w: T, metas: &mut Vec<ParamMeta>) -> Self::State {
        metas.push(ParamMeta::Config);
        Arc::new(w)
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(Config { inner: Arc::clone(st) })
    }
}

// Param impl for Local<T>, Ctx (not BundleField)
pub struct LocalParamState<T> {
    cell: Arc<LocalCell<T>>,
    init: Box<dyn Fn() -> T + Send + 'static>,
}

impl<T: Send + 'static> Param for Local<T> {
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = IsLocal;
    type Wiring = LocalInit<T>;
    type State = LocalParamState<T>;
    fn init(w: LocalInit<T>, metas: &mut Vec<ParamMeta>) -> Self::State {
        let v = (w.0)();
        metas.push(ParamMeta::Local);
        LocalParamState {
            cell: LocalCell::new(v),
            init: w.0,
        }
    }
    fn fetch(st: &mut Self::State, _input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        st.cell.acquire()
    }
    fn reset(st: &mut Self::State) {
        st.cell = LocalCell::new((st.init)());
    }
}

impl Param for Ctx {
    const READS_STATE: bool = false;
    type Mode = Passive;
    type LocalTag = NotLocal;
    type Wiring = ();
    type State = ();
    fn init(_: (), metas: &mut Vec<ParamMeta>) {
        metas.push(ParamMeta::Ctx);
    }
    fn fetch(_: &mut (), input: &mut RunInput, _staged: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        Ok(input.ctx.clone())
    }
}

// By-value wiring conversions

/// Converts a by-value handle or initializer into the wiring required by parameter `P`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be wired into handler parameter `{P}`",
    label = "handle or initializer does not match this parameter",
    note = "handles are small `Copy` IDs — pass them by value (e.g. `(count, inc)` without `&`), and match the slot kind to the parameter type"
)]
pub trait ParamWire<P: Param> {
    fn into_param_wiring(self) -> P::Wiring;
}

impl<M: RequestKind + InKind> ParamWire<In<M>> for To<M>
where
    M::Shape: MsgTriggerShape<M>,
    M::Reply: Codec,
{
    fn into_param_wiring(self) -> InSource<M> {
        InSource::from_req(self)
    }
}
impl<E: EventKind + InKind> ParamWire<In<E>> for EventRead<E>
where
    E::Shape: MsgTriggerShape<E>,
{
    fn into_param_wiring(self) -> InSource<E> {
        InSource::from_event(self)
    }
}
impl<E: EventKind + InKind> ParamWire<In<E>> for Emit<E>
where
    E::Shape: MsgTriggerShape<E>,
{
    fn into_param_wiring(self) -> InSource<E> {
        InSource::from_event(self.read_only())
    }
}
impl<M: RequestKind + InKind> ParamWire<Batch<M>> for To<M>
where
    M::Shape: MsgTriggerShape<M>,
    M::Reply: Codec,
{
    fn into_param_wiring(self) -> InSource<M> {
        InSource::from_req(self)
    }
}
impl<E: EventKind + InKind> ParamWire<Batch<E>> for EventRead<E>
where
    E::Shape: MsgTriggerShape<E>,
{
    fn into_param_wiring(self) -> InSource<E> {
        InSource::from_event(self)
    }
}
impl<E: EventKind + InKind> ParamWire<Batch<E>> for Emit<E>
where
    E::Shape: MsgTriggerShape<E>,
{
    fn into_param_wiring(self) -> InSource<E> {
        InSource::from_event(self.read_only())
    }
}
impl<S: StateKind + Codec> ParamWire<Watch<S>> for Read<S> {
    fn into_param_wiring(self) -> Read<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<Watch<S>> for StateSlot<S> {
    fn into_param_wiring(self) -> Read<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<OptWatch<S>> for Read<S> {
    fn into_param_wiring(self) -> Read<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<OptWatch<S>> for StateSlot<S> {
    fn into_param_wiring(self) -> Read<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<Dep<S>> for Read<S> {
    fn into_param_wiring(self) -> Read<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<Dep<S>> for StateSlot<S> {
    fn into_param_wiring(self) -> Read<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<Opt<S>> for Read<S> {
    fn into_param_wiring(self) -> Read<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<Opt<S>> for StateSlot<S> {
    fn into_param_wiring(self) -> Read<S> {
        self.read_only()
    }
}
impl<M: RequestKind + Codec> ParamWire<To<M>> for To<M>
where
    M::Reply: Codec,
{
    fn into_param_wiring(self) -> To<M> {
        self
    }
}
impl<E: EventKind + Codec> ParamWire<Emit<E>> for Emit<E> {
    fn into_param_wiring(self) -> Emit<E> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<Read<S>> for Read<S> {
    fn into_param_wiring(self) -> Read<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<Read<S>> for StateSlot<S> {
    fn into_param_wiring(self) -> Read<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<FamilyRead<S>> for FamilyRead<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<FamilyRead<S>> for FamilySlot<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<FamilySlot<S>> for FamilySlot<S> {
    fn into_param_wiring(self) -> FamilySlot<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<WatchFamily<S>> for FamilyRead<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<WatchFamily<S>> for FamilySlot<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<OptWatchFamily<S>> for FamilyRead<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<OptWatchFamily<S>> for FamilySlot<S> {
    fn into_param_wiring(self) -> FamilyRead<S> {
        self.read_only()
    }
}
impl<S: StateKind + Codec> ParamWire<Window<S>> for WindowHandle<S>
where
    S::Key: Ord,
{
    fn into_param_wiring(self) -> WindowHandle<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<OptWindow<S>> for WindowHandle<S>
where
    S::Key: Ord,
{
    fn into_param_wiring(self) -> WindowHandle<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<WindowDep<S>> for WindowHandle<S>
where
    S::Key: Ord,
{
    fn into_param_wiring(self) -> WindowHandle<S> {
        self
    }
}
impl<S: StateKind + Codec> ParamWire<OptWindowDep<S>> for WindowHandle<S>
where
    S::Key: Ord,
{
    fn into_param_wiring(self) -> WindowHandle<S> {
        self
    }
}
impl<K: Kind> ParamWire<GrantedInstances<K>> for GrantedInstancesHandle<K> {
    fn into_param_wiring(self) -> GrantedInstancesHandle<K> {
        self
    }
}
impl<K: Kind> ParamWire<GrantedInstancesDep<K>> for GrantedInstancesHandle<K> {
    fn into_param_wiring(self) -> GrantedInstancesHandle<K> {
        self
    }
}
impl<M: RequestKind + Codec> ParamWire<ToFamily<M>> for ToFamily<M>
where
    M::Reply: Codec,
{
    fn into_param_wiring(self) -> ToFamily<M> {
        self
    }
}
impl<S: StateKind<Key = u64> + Codec> ParamWire<LogRead<S>> for LogRead<S> {
    fn into_param_wiring(self) -> LogRead<S> {
        self
    }
}
impl<S: StateKind<Key = u64> + Codec> ParamWire<LogRead<S>> for LogSlot<S> {
    fn into_param_wiring(self) -> LogRead<S> {
        self.read_only()
    }
}
impl<S: StateKind<Key = u64> + Codec> ParamWire<LogSlot<S>> for LogSlot<S> {
    fn into_param_wiring(self) -> LogSlot<S> {
        self
    }
}
impl<T: Send + Sync + 'static> ParamWire<Config<T>> for T {
    fn into_param_wiring(self) -> T {
        self
    }
}
impl<T: Send + 'static> ParamWire<Local<T>> for LocalInit<T> {
    fn into_param_wiring(self) -> LocalInit<T> {
        self
    }
}
impl ParamWire<Ctx> for () {
    fn into_param_wiring(self) {}
}

/// Output slot wiring conversion (`()` or by-value `StateSlot<S>`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as the output state slot here (expected `{Target}`)",
    label = "output slot must be a writable `StateSlot<S>` passed by value, not a `Read<S>` or mismatched state kind",
    note = "pass the `StateSlot<S>` returned by `s.state::<S>(...)` / `s.state_with::<S>(...)` by value"
)]
pub trait OutSlotWire<Target> {
    fn into_out_slot(self) -> Target;
}
impl OutSlotWire<()> for () {
    fn into_out_slot(self) {}
}
impl<S: StateKind> OutSlotWire<StateSlot<S>> for StateSlot<S> {
    fn into_out_slot(self) -> StateSlot<S> {
        self
    }
}
