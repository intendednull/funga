//! Handler trait (`Handler`) accepting both sync `fn` and `async fn` through `s.actor` and
//! `s.actor_to`, plus handler-group callbacks (`GroupHandler`).
//!
//! Wiring tuples (`IntoWiring`) accept `Copy` handles by value or a named-field
//! `#[derive(Inputs)]` `<Name>Wiring` struct directly with no parameter-count cap.
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
use crate::codec::KeyType;
use crate::codec::{CallError, Codec, EventKind, InKind, Kind, Meta, RequestKind, StateKind};
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
use crate::handles::FamilyRead;
use crate::handles::{Emit, EventRead, GrantedInstancesHandle, Read, StateSlot, To, WindowHandle};
use crate::params::{
    Batch, Ctx, FoldModes, GrantedInstances, GroupLocalState, GroupRet, GroupTriggerShape, HandlerErr, In, IsLocal,
    Local, MsgTriggerShape, NoTrigger, NotLocal, OptWatch, OptWindow, Param, ParamMeta, ParamWire, Passive,
    PatternTriggerKind, Ret, RetOutcome, RunInput, StagedLookup, ValidTrigger, Watch, Window, WindowTriggerKind,
};
use std::future::Future;
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type GroupResult = Result<(bool, Vec<u8>, Box<dyn std::any::Any + Send>), HandlerErr>;
pub type GroupAsyncFut<S> = BoxFuture<'static, (GroupState<S>, GroupResult)>;
pub type PairGroupState<A, B> = (GroupState<A>, GroupState<B>);
pub type PairGroupAsyncFut<A, B> = BoxFuture<'static, (PairGroupState<A, B>, GroupResult)>;

/// The state as a run of a group's handler has it: its own copy, to work on, or the committed value itself, for one that takes `&S`.
#[doc(hidden)]
pub enum GroupState<S> {
    Own(S),
    Held(Arc<S>),
}
impl<S> GroupState<S> {
    fn look(&self) -> Result<&S, HandlerErr> {
        match self {
            GroupState::Own(s) => Ok(s),
            GroupState::Held(s) => Ok(s),
        }
    }
    /// The runtime gives a handler that takes `&mut S` a copy of its own.
    fn own(&mut self) -> Result<&mut S, HandlerErr> {
        match self {
            GroupState::Own(s) => Ok(s),
            GroupState::Held(_) => Err(HandlerErr::Text(
                "the runtime gave a handler that takes `&mut S` no copy of the state".into(),
            )),
        }
    }
}

/// Internal disambiguation markers for sync vs async `Handler` / `GroupHandler` impls.
#[doc(hidden)]
pub struct IsSync;
#[doc(hidden)]
pub struct IsAsync;

/// Internal wiring shape disambiguation markers for `IntoWiring`.
#[doc(hidden)]
pub struct WireTuple;
#[doc(hidden)]
pub struct WireSingle;
#[doc(hidden)]
pub struct WireOmitCtx;
#[doc(hidden)]
pub struct WireSingleOmitCtx;
#[doc(hidden)]
pub struct WireOmitLeadingCtx;
#[doc(hidden)]
pub struct WireSingleOmitLeadingCtx;
#[doc(hidden)]
pub struct WireOmitMidCtx;

/// Converts a user-supplied wiring value, tuple, or `#[derive(Inputs)]` `<Name>Wiring` struct into
/// the wiring required by a handler's parameter list.
///
/// Supports:
/// - Single-parameter wiring without unary `(x,)` tuples (`s.actor(h, msg)`),
/// - Omitting `()` placeholders for `Ctx` (`s.actor(h, (msg, read))` for `fn h(In<M>, Read<S>, Ctx)`),
/// - Full explicit tuples (`(msg,)`, `(msg, ())`, `(a, b, c)`).
#[diagnostic::on_unimplemented(
    message = "wiring `{Self}` does not match the handler's parameter list",
    label = "wiring tuple/struct does not match handler parameters",
    note = "check that the number, order, and handle kinds match the handler's parameters (pass `Copy` handles by value without `&`; `Ctx` needs no `()` placeholder)"
)]
pub trait IntoWiring<Params, Wiring, M = WireTuple> {
    fn into_wiring(self) -> Wiring;
}

impl IntoWiring<(), (), WireTuple> for () {
    fn into_wiring(self) {}
}

/// Bare single-parameter wiring without unary `(x,)` tuple.
impl<P0, W0> IntoWiring<(P0,), (P0::Wiring,), WireSingle> for W0
where
    P0: Param,
    W0: ParamWire<P0>,
{
    fn into_wiring(self) -> (P0::Wiring,) {
        (self.into_param_wiring(),)
    }
}

/// Bare single-parameter wiring when handler also takes trailing `Ctx` (`fn h(P0, Ctx)`).
impl<P0, W0> IntoWiring<(P0, Ctx), (P0::Wiring, ()), WireSingleOmitCtx> for W0
where
    P0: Param,
    W0: ParamWire<P0>,
{
    fn into_wiring(self) -> (P0::Wiring, ()) {
        (self.into_param_wiring(), ())
    }
}

/// Bare single-parameter wiring when handler takes leading `Ctx` (`fn h(Ctx, P0)`).
impl<P0, W0> IntoWiring<(Ctx, P0), ((), P0::Wiring), WireSingleOmitLeadingCtx> for W0
where
    P0: Param,
    W0: ParamWire<P0>,
{
    fn into_wiring(self) -> ((), P0::Wiring) {
        ((), self.into_param_wiring())
    }
}

/// 2-tuple wiring when handler takes middle `Ctx` (`fn h(P0, Ctx, P1)`).
impl<P0, W0, P1, W1> IntoWiring<(P0, Ctx, P1), (P0::Wiring, (), P1::Wiring), WireOmitMidCtx> for (W0, W1)
where
    P0: Param,
    W0: ParamWire<P0>,
    P1: Param,
    W1: ParamWire<P1>,
{
    fn into_wiring(self) -> (P0::Wiring, (), P1::Wiring) {
        (self.0.into_param_wiring(), (), self.1.into_param_wiring())
    }
}

// Sync and async Handler

#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid actor handler function",
    label = "cannot be registered as an actor handler",
    note = "pass a `fn` or `async fn` taking either one `In<M>`/`Batch<M>` or one-or-more `Watch<S>` parameters (or a `#[derive(Inputs)]` bundle), never mixing `In`/`Batch` with `Watch`",
    note = "allowed non-triggering parameters: `Dep<S>`, `Opt<S>`, `To<M>`, `Emit<E>`, `Read<S>`, `Local<T>`, `Ctx`; allowed returns: `()`, `Out<S>`, `Reply<R>`, `(Out<S>, Reply<R>)`, `Option<...>`, `Result<..., E>`"
)]
pub trait Handler<Marker>: Send + 'static {
    type Ret: Ret;
    type Params: 'static;
    type Wiring: 'static;
    type St: Send + 'static;
    const IS_WATCH: bool;
    const IS_ASYNC: bool;
    /// True when any parameter reads state (`Watch`, `Dep`, `Opt`, `Read`, `FamilyRead`, etc.);
    /// stateless-read message/event handlers skip readiness/dep-permission polling on every turn.
    const READS_STATE: bool = true;

    fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>);
    fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool;
    fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset(st: &mut Self::St);
    fn run_sync(&mut self, st: &mut Self::St, input: &mut RunInput, staged: &dyn StagedLookup) -> RetOutcome;
    fn call_async(
        &mut self,
        st: &mut Self::St,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> BoxFuture<'static, RetOutcome>;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg);
}

// Handler group member

/// Trigger accepted by `GroupBuilder::on` / `on_with` and `LocalGroupBuilder::on` / `on_with`:
/// a message handle (`To<M>`), an event handle (`EventRead<E>` / `Emit<E>`), a state handle
/// (`Read<S>` / `StateSlot<S>`), a bounded family window handle (`WindowHandle<S>`), or a live
/// pattern-grant watcher (`GrantedInstancesHandle<K>`).
pub trait GroupTrigger {
    type Kind: Kind;
    const IS_EVENT: bool = false;
    const IS_STATE: bool = false;
    fn trigger_slot_id(&self) -> u64;
    fn trigger_intern(&self) -> u32 {
        0
    }
    fn trigger_window_id(&self) -> u32 {
        0
    }
    fn trigger_pattern_id(&self) -> u32 {
        0
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox>;
}

impl<M> GroupTrigger for To<M>
where
    M: RequestKind + InKind,
    M::Reply: Codec,
{
    type Kind = M;
    const IS_EVENT: bool = false;
    const IS_STATE: bool = false;
    fn trigger_slot_id(&self) -> u64 {
        self.slot_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        self.resolve_any().ok().map(|(sys, r)| match r {
            crate::handles::imp::ResolvedReq::Typed(tr) => crate::native_rt::ErasedGroupMailbox::new(tr, is_batch),
            crate::handles::imp::ResolvedReq::Erased(core, er) => {
                crate::native_rt::ErasedGroupMailbox::new_erased::<M>(sys, core, er, is_batch)
            }
        })
    }
}

impl<E> GroupTrigger for EventRead<E>
where
    E: EventKind + InKind,
{
    type Kind = E;
    const IS_EVENT: bool = true;
    const IS_STATE: bool = false;
    fn trigger_slot_id(&self) -> u64 {
        self.slot_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        self.resolve_any().ok().map(|(sys, r)| match r {
            crate::handles::imp::ResolvedEvent::Typed(tr) => {
                crate::native_rt::ErasedGroupMailbox::new_event(sys, self, tr, is_batch)
            }
            crate::handles::imp::ResolvedEvent::Erased(core, er) => {
                crate::native_rt::ErasedGroupMailbox::new_erased_event::<E>(sys, self, core, er, is_batch)
            }
        })
    }
}

impl<E> GroupTrigger for Emit<E>
where
    E: EventKind + InKind,
{
    type Kind = E;
    const IS_EVENT: bool = true;
    const IS_STATE: bool = false;
    fn trigger_slot_id(&self) -> u64 {
        self.slot_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        self.read_only().into_native_group_source(is_batch)
    }
}

impl<S> GroupTrigger for Read<S>
where
    S: StateKind + Codec,
{
    type Kind = S;
    const IS_EVENT: bool = false;
    const IS_STATE: bool = true;
    fn trigger_slot_id(&self) -> u64 {
        self.slot_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_optional_state: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        self.resolve_any().ok().map(|(sys, r)| match r {
            crate::handles::imp::ResolvedState::Typed(tr) => {
                crate::native_rt::ErasedGroupMailbox::new_state(sys, self, tr, is_optional_state)
            }
            crate::handles::imp::ResolvedState::Erased(core, es) => {
                crate::native_rt::ErasedGroupMailbox::new_erased_state::<S>(sys, self, core, es, is_optional_state)
            }
        })
    }
}

impl<S> GroupTrigger for StateSlot<S>
where
    S: StateKind + Codec,
{
    type Kind = S;
    const IS_EVENT: bool = false;
    const IS_STATE: bool = true;
    fn trigger_slot_id(&self) -> u64 {
        self.slot_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        self.read_only().into_native_group_source(is_batch)
    }
}

impl<S> GroupTrigger for WindowHandle<S>
where
    S: StateKind + Codec,
    S::Key: Ord,
{
    type Kind = WindowTriggerKind<S>;
    fn trigger_slot_id(&self) -> u64 {
        self.family.family_id()
    }
    fn trigger_intern(&self) -> u32 {
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.family.intern
        }
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            0
        }
    }
    fn trigger_window_id(&self) -> u32 {
        self.window_id
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, is_optional: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        crate::native_rt::ErasedGroupMailbox::new_window::<S>(self, is_optional)
    }
}

impl<K: Kind> GroupTrigger for GrantedInstancesHandle<K> {
    type Kind = PatternTriggerKind<K>;
    fn trigger_slot_id(&self) -> u64 {
        0
    }
    fn trigger_pattern_id(&self) -> u32 {
        self.pattern_id
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn into_native_group_source(self, _is_batch: bool) -> Option<crate::native_rt::ErasedGroupMailbox> {
        crate::native_rt::ErasedGroupMailbox::new_pattern(self.pattern_id, K::NAME)
    }
}

/// First parameter of a handler group `.on(trig, fn)` callback: `In<M>` or `Batch<M>` for
/// messages and events, or `Watch<S>` / `OptWatch<S>` for coalescing state triggers.
pub trait GroupMsgParam<K: Kind>: Sized + 'static
where
    K::Shape: GroupTriggerShape<K>,
{
    const IS_BATCH: bool;
    const IS_OPTIONAL: bool = false;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr>;
}

impl<M: InKind> GroupMsgParam<M> for In<M>
where
    M::Shape: MsgTriggerShape<M> + GroupTriggerShape<M>,
{
    const IS_BATCH: bool = false;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        let missed = if M::IS_EVENT { input.missed } else { 0 };
        if let Some(any) = input.msg_any.take() {
            let m = *any.downcast::<M>().map_err(|_| {
                HandlerErr::Call(CallError::Decode(format!("native group In<{}> type mismatch", M::NAME)))
            })?;
            return Ok(In::new(m, missed, input));
        }
        let m = M::from_bytes(&input.msg_bytes)
            .map_err(|e| HandlerErr::Call(CallError::Decode(format!("decode group In<{}>: {}", M::NAME, e.0))))?;
        Ok(In::new(m, missed, input))
    }
}

impl<M: InKind> GroupMsgParam<M> for Batch<M>
where
    M::Shape: MsgTriggerShape<M> + GroupTriggerShape<M>,
{
    const IS_BATCH: bool = true;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        let senders = std::mem::take(&mut input.batch_senders);
        if !input.batch_any.is_empty() {
            let mut items = Vec::with_capacity(input.batch_any.len());
            for a in std::mem::take(&mut input.batch_any) {
                let m = *a.downcast::<M>().map_err(|_| {
                    HandlerErr::Call(CallError::Decode(format!(
                        "native group Batch<{}> type mismatch",
                        M::NAME
                    )))
                })?;
                items.push(m);
            }
            return Ok(Batch::new_with_senders(items, senders));
        }
        let mut items = Vec::with_capacity(input.batch_bytes.len());
        for b in std::mem::take(&mut input.batch_bytes) {
            let m = M::from_bytes(&b).map_err(|e| {
                HandlerErr::Call(CallError::Decode(format!("decode group Batch<{}>: {}", M::NAME, e.0)))
            })?;
            items.push(m);
        }
        Ok(Batch::new_with_senders(items, senders))
    }
}

impl<S: StateKind + Codec> GroupMsgParam<S> for Watch<S> {
    const IS_BATCH: bool = false;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        if let Some(any) = input.msg_any.take() {
            let (arc, meta, live) = *any.downcast::<(Arc<S>, Meta, bool)>().map_err(|_| {
                HandlerErr::Call(CallError::Decode(format!(
                    "native group Watch<{}> type mismatch",
                    S::NAME
                )))
            })?;
            return Ok(Watch::new(arc, meta, live));
        }
        let v = S::from_bytes(&input.msg_bytes)
            .map_err(|e| HandlerErr::Call(CallError::Decode(format!("decode group Watch<{}>: {}", S::NAME, e.0))))?;
        let meta = Meta {
            version: input.state_ver.max(1),
            at: Default::default(),
            cause: None,
        };
        Ok(Watch::new(Arc::new(v), meta, true))
    }
}

impl<S: StateKind + Codec> GroupMsgParam<S> for OptWatch<S> {
    const IS_BATCH: bool = false;
    const IS_OPTIONAL: bool = true;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        if input.state_ver == u64::MAX {
            return Ok(OptWatch::new(None));
        }
        if let Some(any) = input.msg_any.take() {
            if let Ok(opt) = any.downcast::<Option<(Arc<S>, Meta, bool)>>() {
                return Ok(OptWatch::new(
                    (*opt).map(|(arc, meta, live)| Watch::new(arc, meta, live)),
                ));
            }
            return Err(HandlerErr::Call(CallError::Decode(format!(
                "native group OptWatch<{}> type mismatch",
                S::NAME
            ))));
        }
        if input.msg_bytes.is_empty() && input.state_ver == 0 {
            return Ok(OptWatch::new(None));
        }
        let v = S::from_bytes(&input.msg_bytes).map_err(|e| {
            HandlerErr::Call(CallError::Decode(format!(
                "decode group OptWatch<{}>: {}",
                S::NAME,
                e.0
            )))
        })?;
        let meta = Meta {
            version: input.state_ver.max(1),
            at: Default::default(),
            cause: None,
        };
        Ok(OptWatch::new(Some(Watch::new(Arc::new(v), meta, true))))
    }
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
fn extract_guest_window_group<S: StateKind + Codec>(input: &mut RunInput) -> Result<Option<Window<S>>, HandlerErr> {
    if input.state_ver == u64::MAX {
        return Ok(None);
    }
    let Some(any) = input.msg_any.take() else {
        return Err(HandlerErr::Call(CallError::Decode(format!(
            "guest group Window<{}> missing window descriptor",
            S::NAME
        ))));
    };
    let (wid, fh, intern) = *any.downcast::<(u32, u64, u32)>().map_err(|_| {
        HandlerErr::Call(CallError::Decode(format!(
            "guest group Window<{}> descriptor mismatch",
            S::NAME
        )))
    })?;
    let wd = crate::guest_rt::window_data(wid);
    if !wd.granted {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(wd.rows.len());
    for (kb, vb) in wd.rows.iter() {
        let k = S::Key::decode_key(kb).map_err(|e| {
            crate::guest_rt::decode_fail_family_raw(fh, &e.0);
            HandlerErr::Call(CallError::Decode(e.0))
        })?;
        let v = S::from_bytes(vb).map_err(|e| {
            crate::guest_rt::decode_fail_family_raw(fh, &e.0);
            HandlerErr::Call(CallError::Decode(e.0))
        })?;
        out.push((k, v));
    }
    Ok(Some(Window::new(
        Arc::new(out),
        wd.total_len as usize,
        wd.change_seq,
        FamilyRead {
            fh,
            intern,
            _t: PhantomData,
        },
    )))
}

impl<S: StateKind + Codec> GroupMsgParam<WindowTriggerKind<S>> for Window<S> {
    const IS_BATCH: bool = false;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Some(any) = input.msg_any.take() {
                let opt = *any.downcast::<Option<Window<S>>>().map_err(|_| {
                    HandlerErr::Call(CallError::Decode(format!(
                        "native group Window<{}> type mismatch",
                        S::NAME
                    )))
                })?;
                return opt.ok_or_else(|| {
                    HandlerErr::Call(CallError::DependencyMissing(format!(
                        "Window<{}> is ungranted",
                        S::NAME
                    )))
                });
            }
            Err(HandlerErr::Call(CallError::Decode(format!(
                "native group Window<{}> missing window payload",
                S::NAME
            ))))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            extract_guest_window_group::<S>(input)?.ok_or_else(|| {
                HandlerErr::Call(CallError::DependencyMissing(format!(
                    "Window<{}> is ungranted",
                    S::NAME
                )))
            })
        }
    }
}

impl<S: StateKind + Codec> GroupMsgParam<WindowTriggerKind<S>> for OptWindow<S> {
    const IS_BATCH: bool = false;
    const IS_OPTIONAL: bool = true;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if input.state_ver == u64::MAX {
                return Ok(OptWindow::new(None));
            }
            if let Some(any) = input.msg_any.take() {
                let opt = *any.downcast::<Option<Window<S>>>().map_err(|_| {
                    HandlerErr::Call(CallError::Decode(format!(
                        "native group OptWindow<{}> type mismatch",
                        S::NAME
                    )))
                })?;
                return Ok(OptWindow::new(opt));
            }
            Ok(OptWindow::new(None))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            Ok(OptWindow::new(extract_guest_window_group::<S>(input)?))
        }
    }
}

impl<K: Kind> GroupMsgParam<PatternTriggerKind<K>> for GrantedInstances<K> {
    const IS_BATCH: bool = false;
    fn extract(input: &mut RunInput) -> Result<Self, HandlerErr> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            if let Some(any) = input.msg_any.take() {
                let insts = *any.downcast::<Arc<Vec<String>>>().map_err(|_| {
                    HandlerErr::Call(CallError::Decode(format!(
                        "native group GrantedInstances<{}> type mismatch",
                        K::NAME
                    )))
                })?;
                return Ok(GrantedInstances::new(insts));
            }
            Ok(GrantedInstances::new(Arc::new(Vec::new())))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if let Some(any) = input.msg_any.take()
                && let Ok(pid) = any.downcast::<u32>()
            {
                return Ok(GrantedInstances::new(crate::guest_rt::pattern_data(*pid).instances));
            }
            Ok(GrantedInstances::new(Arc::new(Vec::new())))
        }
    }
}

/// A synchronous or asynchronous handler in a handler group
/// (`fn(In<M> | Batch<M> | Watch<T>, &mut S, ...passive params) -> () | Reply<R> | Result<...>`
/// or `async fn(...) -> ...`), accepting messages, events, and states in the group's single
/// serialized order.
///
/// A handler that only reads the group's state takes `&S` in place of `&mut S`. It sees the last
/// committed value itself: nothing is copied for it, and nothing is compared or written after it.
/// An async one holds the value it began with for its whole run; no other handler of the group
/// runs meanwhile, so that is also the newest.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid handler-group callback for input `{M}` and state `{S}`",
    label = "invalid group handler signature",
    note = "group handlers take `(In<M>, &mut S)`, `(Batch<M>, &mut S)`, or `(Watch<T>, &mut S)`, or `&S` if they only read the state (sync `fn` or `async fn`), optionally followed by passive parameters (`Dep`, `Opt`, `To`, `Emit`, `Read`, `FamilyRead`, `FamilySlot`, `ToFamily`, `Config`, `Ctx`, or a passive `Inputs` bundle)",
    note = "for shared group-local private state, declare `.local_default::<L>()` / `.local_with(f)` on the group and take `Local<L>` as the 3rd parameter; event and `Watch` handlers must return `()` or `Result<(), E>`"
)]
pub trait GroupHandler<S: Send + Sync + 'static, M: Kind, Marker>: Send + 'static
where
    M::Shape: GroupTriggerShape<M>,
{
    type Params: 'static;
    type Wiring: 'static;
    type St: Send + 'static;
    const IS_BATCH: bool;
    const IS_OPTIONAL: bool;
    const IS_ASYNC: bool;
    /// True if the handler's reply is `Result<T, E>` and it also returns an outer application error
    /// (`String` or `&'static str`).
    const RESULT_REPLY_APP_ERR: bool;
    /// It takes `&S`: it gets the committed value itself, and nothing is compared or written after it.
    const LOOKS_ONLY: bool;

    fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>);
    fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool;
    fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset(st: &mut Self::St);
    fn run(
        &mut self,
        state: &mut GroupState<S>,
        st: &mut Self::St,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupResult;
    fn call_async(
        shared: Arc<Mutex<(Self, Self::St)>>,
        state: GroupState<S>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupAsyncFut<S>
    where
        Self: Sized;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg);
}

/// Handler callback for a [`crate::LocalGroupBuilder`] carrying group-scoped `Local<L>`.
/// Accepts handlers taking `(In<M> | Batch<M> | Watch<T>, &mut S, Local<L>, ...extra)` or handlers
/// in the same group that do not need `Local<L>` (`(In<M> | Batch<M> | Watch<T>, &mut S, ...extra)`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid group handler callback for input `{M}`, state `{S}`, and group-local `{L}`",
    label = "invalid group-local handler signature",
    note = "handlers in a `.local_*` group take `(In<M> | Batch<M> | Watch<T>, &mut S, Local<L>, ...passive)` or `(In<M> | Batch<M> | Watch<T>, &mut S, ...passive)` (sync `fn` or `async fn`)"
)]
pub trait LocalGroupHandler<S: Send + Sync + 'static, L: Send + 'static, M: Kind, Marker>: Send + 'static
where
    M::Shape: GroupTriggerShape<M>,
{
    type Params: 'static;
    type Wiring: 'static;
    type St: Send + 'static;
    const IS_BATCH: bool;
    const IS_OPTIONAL: bool;
    const IS_ASYNC: bool;
    /// True if the handler's reply is `Result<T, E>` and it also returns an outer application error
    /// (`String` or `&'static str`).
    const RESULT_REPLY_APP_ERR: bool;
    /// It takes `&S`: it gets the committed value itself, and nothing is compared or written after it.
    const LOOKS_ONLY: bool;

    fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>);
    fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool;
    fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset(st: &mut Self::St);
    fn run_local(
        &mut self,
        state: &mut GroupState<S>,
        local: &GroupLocalState<L>,
        st: &mut Self::St,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupResult;
    fn call_local_async(
        shared: Arc<Mutex<(Self, Self::St)>>,
        state: GroupState<S>,
        local: GroupLocalState<L>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupAsyncFut<S>
    where
        Self: Sized;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg);
}

/// Dispatches the first extra parameter `P0` of a [`LocalGroupHandler`] via `P0::LocalTag`
/// (`IsLocal` when `P0 = Local<L>`, `NotLocal` for every other passive [`Param`]).
/// Having one [`LocalGroupHandler`] impl per arity eliminates candidate overlap in Rust's trait solver.
#[doc(hidden)]
pub trait GroupFirstTail<P0: Param<Mode = Passive>, L: Send + 'static, Tail: 'static, TailW: 'static> {
    type Params: 'static;
    type Wiring: 'static;
    type FirstSt: Send + 'static;
    const FIRST_META_COUNT: u32;
    const FIRST_READS_STATE: bool;

    fn init_split(w: Self::Wiring, metas: &mut Vec<ParamMeta>) -> (Self::FirstSt, TailW);
    fn is_ready_first(st: &Self::FirstSt, staged: &dyn StagedLookup) -> bool;
    fn deliver_first(st: &mut Self::FirstSt, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset_first(st: &mut Self::FirstSt);
    fn fetch_first(
        st: &mut Self::FirstSt,
        local: &GroupLocalState<L>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> Result<P0, HandlerErr>;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native_first(st: &Self::FirstSt, reg: &mut crate::native_rt::NativeParamReg);
}

impl<L: Send + 'static, Tail: 'static, TailW: 'static> GroupFirstTail<Local<L>, L, Tail, TailW> for IsLocal {
    type Params = Tail;
    type Wiring = TailW;
    type FirstSt = ();
    const FIRST_META_COUNT: u32 = 0;
    const FIRST_READS_STATE: bool = false;

    fn init_split(w: TailW, _metas: &mut Vec<ParamMeta>) -> ((), TailW) {
        ((), w)
    }
    fn is_ready_first(_: &(), _: &dyn StagedLookup) -> bool {
        true
    }
    fn deliver_first(_: &mut (), _: u32, _: u64, _: &[u8]) {}
    fn reset_first(_: &mut ()) {}
    fn fetch_first(
        _: &mut (),
        local: &GroupLocalState<L>,
        _: &mut RunInput,
        _: &dyn StagedLookup,
    ) -> Result<Local<L>, HandlerErr> {
        local.acquire()
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native_first(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
}

impl<P0: Param<Mode = Passive>, L: Send + 'static> GroupFirstTail<P0, L, (), ()> for NotLocal {
    type Params = (P0,);
    type Wiring = (P0::Wiring,);
    type FirstSt = P0::State;
    const FIRST_META_COUNT: u32 = P0::META_COUNT;
    const FIRST_READS_STATE: bool = P0::READS_STATE;

    fn init_split((w0,): (P0::Wiring,), metas: &mut Vec<ParamMeta>) -> (P0::State, ()) {
        (P0::init(w0, metas), ())
    }
    fn is_ready_first(st: &P0::State, staged: &dyn StagedLookup) -> bool {
        P0::is_ready(st, staged)
    }
    fn deliver_first(st: &mut P0::State, dep_idx: u32, ver: u64, bytes: &[u8]) {
        P0::deliver_bytes(st, dep_idx, ver, bytes);
    }
    fn reset_first(st: &mut P0::State) {
        P0::reset(st);
    }
    fn fetch_first(
        st: &mut P0::State,
        _local: &GroupLocalState<L>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> Result<P0, HandlerErr> {
        P0::fetch(st, input, staged)
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native_first(st: &P0::State, reg: &mut crate::native_rt::NativeParamReg) {
        P0::register_native(st, reg);
    }
}

macro_rules! impl_not_local_tail {
    ($($p:ident : $w:ident),+) => {
        #[allow(non_snake_case)]
        impl<P0: Param<Mode = Passive>, L: Send + 'static, $($p: 'static, $w: 'static),+>
            GroupFirstTail<P0, L, ($($p,)+), ($($w,)+)> for NotLocal
        {
            type Params = (P0, $($p,)+);
            type Wiring = (P0::Wiring, $($w,)+);
            type FirstSt = P0::State;
            const FIRST_META_COUNT: u32 = P0::META_COUNT;
            const FIRST_READS_STATE: bool = P0::READS_STATE;

            fn init_split(
                (w0, $($w,)+): (P0::Wiring, $($w,)+),
                metas: &mut Vec<ParamMeta>,
            ) -> (P0::State, ($($w,)+)) {
                (P0::init(w0, metas), ($($w,)+))
            }
            fn is_ready_first(st: &P0::State, staged: &dyn StagedLookup) -> bool {
                P0::is_ready(st, staged)
            }
            fn deliver_first(st: &mut P0::State, dep_idx: u32, ver: u64, bytes: &[u8]) {
                P0::deliver_bytes(st, dep_idx, ver, bytes);
            }
            fn reset_first(st: &mut P0::State) {
                P0::reset(st);
            }
            fn fetch_first(
                st: &mut P0::State,
                _local: &GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> Result<P0, HandlerErr> {
                P0::fetch(st, input, staged)
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native_first(st: &P0::State, reg: &mut crate::native_rt::NativeParamReg) {
                P0::register_native(st, reg);
            }
        }
    };
}

impl_not_local_tail!(P1: W1);
impl_not_local_tail!(P1: W1, P2: W2);
impl_not_local_tail!(P1: W1, P2: W2, P3: W3);
impl_not_local_tail!(P1: W1, P2: W2, P3: W3, P4: W4);
impl_not_local_tail!(P1: W1, P2: W2, P3: W3, P4: W4, P5: W5);
impl_not_local_tail!(P1: W1, P2: W2, P3: W3, P4: W4, P5: W5, P6: W6);

// Arity macro expansions

/// Helper to turn a flat list of param types into a nested cons-tuple `(P0, (P1, ()))`.
macro_rules! nest_params {
    ($p:ident) => {
        ($p, ())
    };
    ($h:ident, $($t:ident),+) => {
        ($h, nest_params!($($t),+))
    };
}

macro_rules! impl_handlers {
    ($($p:ident : $w:ident),+) => {
        #[allow(non_snake_case)]
        impl<$($p, $w),+> IntoWiring<($($p,)+), ($($p::Wiring,)+), WireTuple> for ($($w,)+)
        where
            $($p: Param, $w: ParamWire<$p>,)+
        {
            fn into_wiring(self) -> ($($p::Wiring,)+) {
                let ($($w,)+) = self;
                ($($w.into_param_wiring(),)+)
            }
        }

        #[allow(non_snake_case)]
        impl<$($p, $w),+> IntoWiring<($($p,)+ Ctx), ($($p::Wiring,)+ ()), WireOmitCtx> for ($($w,)+)
        where
            $($p: Param, $w: ParamWire<$p>,)+
        {
            fn into_wiring(self) -> ($($p::Wiring,)+ ()) {
                let ($($w,)+) = self;
                ($($w.into_param_wiring(),)+ ())
            }
        }

        #[allow(non_snake_case)]
        impl<$($p, $w),+> IntoWiring<(Ctx, $($p,)+), ((), $($p::Wiring,)+), WireOmitLeadingCtx> for ($($w,)+)
        where
            $($p: Param, $w: ParamWire<$p>,)+
        {
            fn into_wiring(self) -> ((), $($p::Wiring,)+) {
                let ($($w,)+) = self;
                ((), $($w.into_param_wiring(),)+)
            }
        }

        // Sync Handler implementation: marker `(IsSync, fn(P0, ...) -> R)`
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<F, R, $($p),+> Handler<(IsSync, fn($($p,)+) -> R)> for F
        where
            F: FnMut($($p,)+) -> R + Send + 'static,
            R: Ret,
            $($p: Param,)+
            NoTrigger: FoldModes<nest_params!($($p),+)>,
            <NoTrigger as FoldModes<nest_params!($($p),+)>>::Out: ValidTrigger<R::ReplyType>,
        {
            type Ret = R;
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_WATCH: bool = <<NoTrigger as FoldModes<nest_params!($($p),+)>>::Out as ValidTrigger<R::ReplyType>>::IS_WATCH;
            const IS_ASYNC: bool = false;
            const READS_STATE: bool = false $(|| <$p as Param>::READS_STATE)+;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run_sync(&mut self, st: &mut Self::St, input: &mut RunInput, staged: &dyn StagedLookup) -> RetOutcome {
                let ($($p,)+) = st;
                let fetched = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ { funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok() } else { None };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    ($(match $p::fetch($p, input, staged) {
                        Ok(v) => v,
                        Err(e) => return RetOutcome::Err(e),
                    },)+)
                };
                let ($($p,)+) = fetched;
                let r = (self)($($p,)+);
                r.finish()
            }

            fn call_async(&mut self, st: &mut Self::St, input: &mut RunInput, staged: &dyn StagedLookup) -> BoxFuture<'static, RetOutcome> {
                let out = self.run_sync(st, input, staged);
                Box::pin(async move { out })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }

        // Async Handler implementation: marker `(IsAsync, fn(P0, ...) -> R)`
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<F, Fut, R, $($p),+> Handler<(IsAsync, fn($($p,)+) -> R)> for F
        where
            F: FnMut($($p,)+) -> Fut + Send + 'static,
            Fut: Future<Output = R> + Send + 'static,
            R: Ret,
            $($p: Param,)+
            NoTrigger: FoldModes<nest_params!($($p),+)>,
            <NoTrigger as FoldModes<nest_params!($($p),+)>>::Out: ValidTrigger<R::ReplyType>,
        {
            type Ret = R;
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_WATCH: bool = <<NoTrigger as FoldModes<nest_params!($($p),+)>>::Out as ValidTrigger<R::ReplyType>>::IS_WATCH;
            const IS_ASYNC: bool = true;
            const READS_STATE: bool = false $(|| <$p as Param>::READS_STATE)+;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run_sync(&mut self, _st: &mut Self::St, _input: &mut RunInput, _staged: &dyn StagedLookup) -> RetOutcome {
                RetOutcome::Err(HandlerErr::Text("async handler cannot be invoked synchronously".into()))
            }

            fn call_async(&mut self, st: &mut Self::St, input: &mut RunInput, staged: &dyn StagedLookup) -> BoxFuture<'static, RetOutcome> {
                let ($($p,)+) = st;
                let fetched = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ { funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok() } else { None };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    ($(match $p::fetch($p, input, staged) {
                        Ok(v) => v,
                        Err(e) => return Box::pin(async move { RetOutcome::Err(e) }),
                    },)+)
                };
                let ($($p,)+) = fetched;
                let fut = (self)($($p,)+);
                Box::pin(async move { fut.await.finish() })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }
    };
}

impl_handlers!(P0: W0);
impl_handlers!(P0: W0, P1: W1);
impl_handlers!(P0: W0, P1: W1, P2: W2);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4, P5: W5);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4, P5: W5, P6: W6);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4, P5: W5, P6: W6, P7: W7);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4, P5: W5, P6: W6, P7: W7, P8: W8);
impl_handlers!(P0: W0, P1: W1, P2: W2, P3: W3, P4: W4, P5: W5, P6: W6, P7: W7, P8: W8, P9: W9);

// ---- Sync + Async GroupHandler for 1..=6 extra passive params:
// `fn(In<M> | Batch<M>, & $($m)? S, P0, ...) -> R` and `async fn(In<M> | Batch<M>, & $($m)? S, P0, ...) -> R`
macro_rules! impl_group_extra {
    ([$($m:tt)?] $take:ident $looks:literal; $trait_name:ident; $($p:ident),+) => {
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<S, M, MsgP, F, R, $($p),+> GroupHandler<S, M, (IsSync, fn(MsgP, & $($m)? S, $($p,)+) -> R)> for F
        where
            S: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($m)? S, $($p,)+) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            $($p: Param<Mode = Passive>,)+
        {
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_BATCH: bool = MsgP::IS_BATCH;
    const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run(
                &mut self,
                state: &mut GroupState<S>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let ($($p,)+) = st;
                let fetched = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ { funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok() } else { None };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    ($($p::fetch($p, input, staged)?,)+)
                };
                let ($($p,)+) = fetched;
                (self)(msg, state.$take()?, $($p,)+).finish_group()
            }

            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    func.run(&mut state, pst, input, staged)
                };
                Box::pin(async move { (state, res) })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }

        #[doc(hidden)]
        #[allow(non_snake_case, clippy::too_many_arguments)]
        pub trait $trait_name<'a, S: 'a, MsgP, R, $($p),+> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_group_async(&mut self, msg: MsgP, state: &'a $($m)? S, $($p: $p),+) -> Self::Fut;
        }

        #[allow(non_snake_case, clippy::too_many_arguments)]
        impl<'a, S: 'a, MsgP, R, F, Fut, $($p),+> $trait_name<'a, S, MsgP, R, $($p),+> for F
        where
            F: FnMut(MsgP, &'a $($m)? S, $($p),+) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_group_async(&mut self, msg: MsgP, state: &'a $($m)? S, $($p: $p),+) -> Fut {
                (self)(msg, state, $($p),+)
            }
        }

        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<S, M, MsgP, F, R, $($p),+> GroupHandler<S, M, (IsAsync, fn(MsgP, & $($m)? S, $($p,)+) -> R)> for F
        where
            S: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $trait_name<'a, S, MsgP, R, $($p),+> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            $($p: Param<Mode = Passive> + Send + 'static,)+
        {
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_BATCH: bool = MsgP::IS_BATCH;
    const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run(
                &mut self,
                _state: &mut GroupState<S>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }

            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let fetched = (|| -> Result<(MsgP, ($($p,)+)), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let ($($p,)+) = &mut g.1;
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ { funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok() } else { None };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let vals = ($($p::fetch($p, input, staged)?,)+);
                    Ok((msg, vals))
                })();
                let (msg, ($($p,)+)) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match state.$take() {
                                    Ok(state) => g.0.call_group_async(msg, state, $($p),+),
                                    Err(e) => return (state, Err(e)),
                                }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }
    };
}

impl_group_extra!([mut] own false; AsyncGroupFn1; P0);
impl_group_extra!([] look true; AsyncGroupLook1; P0);
impl_group_extra!([mut] own false; AsyncGroupFn2; P0, P1);
impl_group_extra!([] look true; AsyncGroupLook2; P0, P1);
impl_group_extra!([mut] own false; AsyncGroupFn3; P0, P1, P2);
impl_group_extra!([] look true; AsyncGroupLook3; P0, P1, P2);
impl_group_extra!([mut] own false; AsyncGroupFn4; P0, P1, P2, P3);
impl_group_extra!([] look true; AsyncGroupLook4; P0, P1, P2, P3);
impl_group_extra!([mut] own false; AsyncGroupFn5; P0, P1, P2, P3, P4);
impl_group_extra!([] look true; AsyncGroupLook5; P0, P1, P2, P3, P4);
impl_group_extra!([mut] own false; AsyncGroupFn6; P0, P1, P2, P3, P4, P5);
impl_group_extra!([] look true; AsyncGroupLook6; P0, P1, P2, P3, P4, P5);

/// The handlers whose number of parameters is written out: for `&mut S`, and once more for `&S`.
macro_rules! impl_group_fixed {
    ([$($m:tt)?] $take:ident $looks:literal; $fn0:ident $fn1:ident $fn7:ident) => {
        // ---- Sync GroupHandler for 0 extra passive params: `fn(In<M> | Batch<M>, & $($m)? S) -> R`
        impl<S, M, MsgP, F, R> GroupHandler<S, M, (IsSync, fn(MsgP, & $($m)? S) -> R)> for F
        where
            S: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($m)? S) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run(
                &mut self,
                state: &mut GroupState<S>,
                _: &mut (),
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                (self)(msg, state.$take()?).finish_group()
            }
            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    func.run(&mut state, pst, input, staged)
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        // ---- Async GroupHandler for 0 extra passive params: `async fn(In<M> | Batch<M>, & $($m)? S) -> R`
        #[doc(hidden)]
        pub trait $fn0<'a, S: 'a, MsgP, R> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_group_async(&mut self, msg: MsgP, state: &'a $($m)? S) -> Self::Fut;
        }

        impl<'a, S: 'a, MsgP, R, F, Fut> $fn0<'a, S, MsgP, R> for F
        where
            F: FnMut(MsgP, &'a $($m)? S) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_group_async(&mut self, msg: MsgP, state: &'a $($m)? S) -> Fut {
                (self)(msg, state)
            }
        }

        #[allow(unused_mut)]
        impl<S, M, MsgP, F, R> GroupHandler<S, M, (IsAsync, fn(MsgP, & $($m)? S) -> R)> for F
        where
            S: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn0<'a, S, MsgP, R> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run(
                &mut self,
                _state: &mut GroupState<S>,
                _: &mut (),
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let msg = match MsgP::extract(input) {
                    Ok(m) => m,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match state.$take() {
                                            Ok(state) => g.0.call_group_async(msg, state),
                                            Err(e) => return (state, Err(e)),
                                        }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        /// Async 7-extra-param helper so `LocalGroupHandler` supports `Local<L>` + up to 6 passive params.
        #[doc(hidden)]
        #[allow(non_snake_case, clippy::too_many_arguments)]
        pub trait $fn7<'a, S: 'a, MsgP, R, P0, P1, P2, P3, P4, P5, P6> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_group_async(
                &mut self,
                msg: MsgP,
                state: &'a $($m)? S,
                P0: P0,
                P1: P1,
                P2: P2,
                P3: P3,
                P4: P4,
                P5: P5,
                P6: P6,
            ) -> Self::Fut;
        }

        #[allow(non_snake_case, clippy::too_many_arguments)]
        impl<'a, S: 'a, MsgP, R, F, Fut, P0, P1, P2, P3, P4, P5, P6>
            $fn7<'a, S, MsgP, R, P0, P1, P2, P3, P4, P5, P6> for F
        where
            F: FnMut(MsgP, &'a $($m)? S, P0, P1, P2, P3, P4, P5, P6) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_group_async(
                &mut self,
                msg: MsgP,
                state: &'a $($m)? S,
                P0: P0,
                P1: P1,
                P2: P2,
                P3: P3,
                P4: P4,
                P5: P5,
                P6: P6,
            ) -> Fut {
                (self)(msg, state, P0, P1, P2, P3, P4, P5, P6)
            }
        }

        // ---- Sync + Async LocalGroupHandler for 0 extra params: `fn(In<M> | Batch<M>, & $($m)? S) -> R`
        impl<S, L, M, MsgP, F, R> LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($m)? S) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run_local(
                &mut self,
                state: &mut GroupState<S>,
                _local: &GroupLocalState<L>,
                _: &mut (),
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                (self)(msg, state.$take()?).finish_group()
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        #[allow(unused_mut)]
        impl<S, L, M, MsgP, F, R> LocalGroupHandler<S, L, M, (IsAsync, fn(MsgP, & $($m)? S) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn0<'a, S, MsgP, R> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run_local(
                &mut self,
                _state: &mut GroupState<S>,
                _local: &GroupLocalState<L>,
                _: &mut (),
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                _local: GroupLocalState<L>,
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let msg = match MsgP::extract(input) {
                    Ok(m) => m,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match state.$take() {
                                            Ok(state) => g.0.call_group_async(msg, state),
                                            Err(e) => return (state, Err(e)),
                                        }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        // ---- Sync + Async LocalGroupHandler for 1 extra param `P0` (`Local<L>` or passive `Param`)
        impl<S, L, M, MsgP, F, R, P0> LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S, P0) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($m)? S, P0) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive>,
            P0::LocalTag: GroupFirstTail<P0, L, (), ()>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Wiring;
            type St = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FirstSt;
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ()) = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::init_split(w, &mut metas);
                (st0, metas)
            }
            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::is_ready_first(st, staged)
            }
            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                if dep_idx < <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_META_COUNT {
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::deliver_first(st, dep_idx, ver, bytes);
                }
            }
            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::reset_first(st);
            }
            fn run_local(
                &mut self,
                state: &mut GroupState<S>,
                local: &GroupLocalState<L>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let p0 = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_READS_STATE {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::fetch_first(st, local, input, staged)?
                };
                (self)(msg, state.$take()?, p0).finish_group()
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S, P0) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::register_native_first(st, reg);
            }
        }

        #[allow(unused_mut)]
        impl<S, L, M, MsgP, F, R, P0> LocalGroupHandler<S, L, M, (IsAsync, fn(MsgP, & $($m)? S, P0) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn1<'a, S, MsgP, R, P0> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive> + Send + 'static,
            P0::LocalTag: GroupFirstTail<P0, L, (), ()>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Wiring;
            type St = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FirstSt;
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ()) = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::init_split(w, &mut metas);
                (st0, metas)
            }
            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::is_ready_first(st, staged)
            }
            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                if dep_idx < <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_META_COUNT {
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::deliver_first(st, dep_idx, ver, bytes);
                }
            }
            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::reset_first(st);
            }
            fn run_local(
                &mut self,
                _state: &mut GroupState<S>,
                _local: &GroupLocalState<L>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let fetched = (|| -> Result<(MsgP, P0), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_READS_STATE {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::fetch_first(
                        &mut g.1, &local, input, staged,
                    )?;
                    Ok((msg, p0))
                })();
                let (msg, p0) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match state.$take() {
                                            Ok(state) => g.0.call_group_async(msg, state, p0),
                                            Err(e) => return (state, Err(e)),
                                        }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::register_native_first(st, reg);
            }
        }
    };
}
impl_group_fixed!([mut] own false; AsyncGroupFn0 AsyncGroupFn1 AsyncGroupFn7);
impl_group_fixed!([] look true; AsyncGroupLook0 AsyncGroupLook1 AsyncGroupLook7);

// ---- Sync + Async LocalGroupHandler for 2..=7 extra params `(P0, P1, ...)` where `P0` may be
// `Local<L>` or any passive `Param`.
macro_rules! impl_local_group_tail {
    ([$($m:tt)?] $take:ident $looks:literal; $trait_name:ident; $($p:ident),+) => {
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<S, L, M, MsgP, F, R, P0, $($p),+>
            LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S, P0, $($p,)+) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($m)? S, P0, $($p,)+) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive>,
            $($p: Param<Mode = Passive>,)+
            P0::LocalTag: GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Wiring;
            type St = (
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FirstSt,
                ($($p::State,)+),
            );
            const IS_BATCH: bool = MsgP::IS_BATCH;
    const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ($($p,)+)) =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::init_split(
                        w,
                        &mut metas,
                    );
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                ((st0, ($($p,)+)), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                if !<P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::is_ready_first(
                    &st.0, staged,
                ) {
                    return false;
                }
                let ($($p,)+) = &st.1;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let cnt0 =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_META_COUNT;
                if dep_idx < cnt0 {
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::deliver_first(
                        &mut st.0, dep_idx, ver, bytes,
                    );
                    return;
                }
                let mut base = cnt0;
                let ($($p,)+) = &mut st.1;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::reset_first(
                    &mut st.0,
                );
                let ($($p,)+) = &mut st.1;
                $( $p::reset($p); )+
            }

            fn run_local(
                &mut self,
                state: &mut GroupState<S>,
                local: &GroupLocalState<L>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let (p0, ($($p,)+)) = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_READS_STATE
                        $(|| <$p as Param>::READS_STATE)+
                    {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 =
                        <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::fetch_first(
                            &mut st.0, local, input, staged,
                        )?;
                    let ($($p,)+) = &mut st.1;
                    let rest = ($($p::fetch($p, input, staged)?,)+);
                    (p0, rest)
                };
                (self)(msg, state.$take()?, p0, $($p,)+).finish_group()
            }

            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as LocalGroupHandler<S, L, M, (IsSync, fn(MsgP, & $($m)? S, P0, $($p,)+) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::register_native_first(
                    &st.0, reg,
                );
                let ($($p,)+) = &st.1;
                $( $p::register_native($p, reg); )+
            }
        }

        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<S, L, M, MsgP, F, R, P0, $($p),+>
            LocalGroupHandler<S, L, M, (IsAsync, fn(MsgP, & $($m)? S, P0, $($p,)+) -> R)> for F
        where
            S: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $trait_name<'a, S, MsgP, R, P0, $($p),+> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive> + Send + 'static,
            $($p: Param<Mode = Passive> + Send + 'static,)+
            P0::LocalTag: GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Wiring;
            type St = (
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FirstSt,
                ($($p::State,)+),
            );
            const IS_BATCH: bool = MsgP::IS_BATCH;
    const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY: bool = $looks;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ($($p,)+)) =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::init_split(
                        w,
                        &mut metas,
                    );
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                ((st0, ($($p,)+)), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                if !<P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::is_ready_first(
                    &st.0, staged,
                ) {
                    return false;
                }
                let ($($p,)+) = &st.1;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let cnt0 =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_META_COUNT;
                if dep_idx < cnt0 {
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::deliver_first(
                        &mut st.0, dep_idx, ver, bytes,
                    );
                    return;
                }
                let mut base = cnt0;
                let ($($p,)+) = &mut st.1;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::reset_first(
                    &mut st.0,
                );
                let ($($p,)+) = &mut st.1;
                $( $p::reset($p); )+
            }

            fn run_local(
                &mut self,
                _state: &mut GroupState<S>,
                _local: &GroupLocalState<L>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }

            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: GroupState<S>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupAsyncFut<S> {
                let fetched = (|| -> Result<(MsgP, P0, ($($p,)+)), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_READS_STATE
                        $(|| <$p as Param>::READS_STATE)+
                    {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 =
                        <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::fetch_first(
                            &mut g.1.0, &local, input, staged,
                        )?;
                    let ($($p,)+) = &mut g.1.1;
                    let rest = ($($p::fetch($p, input, staged)?,)+);
                    Ok((msg, p0, rest))
                })();
                let (msg, p0, ($($p,)+)) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match state.$take() {
                                    Ok(state) => g.0.call_group_async(msg, state, p0, $($p),+),
                                    Err(e) => return (state, Err(e)),
                                }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::register_native_first(
                    &st.0, reg,
                );
                let ($($p,)+) = &st.1;
                $( $p::register_native($p, reg); )+
            }
        }
    };
}

impl_local_group_tail!([mut] own false; AsyncGroupFn2; P1);
impl_local_group_tail!([] look true; AsyncGroupLook2; P1);
impl_local_group_tail!([mut] own false; AsyncGroupFn3; P1, P2);
impl_local_group_tail!([] look true; AsyncGroupLook3; P1, P2);
impl_local_group_tail!([mut] own false; AsyncGroupFn4; P1, P2, P3);
impl_local_group_tail!([] look true; AsyncGroupLook4; P1, P2, P3);
impl_local_group_tail!([mut] own false; AsyncGroupFn5; P1, P2, P3, P4);
impl_local_group_tail!([] look true; AsyncGroupLook5; P1, P2, P3, P4);
impl_local_group_tail!([mut] own false; AsyncGroupFn6; P1, P2, P3, P4, P5);
impl_local_group_tail!([] look true; AsyncGroupLook6; P1, P2, P3, P4, P5);
impl_local_group_tail!([mut] own false; AsyncGroupFn7; P1, P2, P3, P4, P5, P6);
impl_local_group_tail!([] look true; AsyncGroupLook7; P1, P2, P3, P4, P5, P6);

// ---- Two-state handler groups (`s.group((a, b))`)

/// Handler callback for a two-state handler group (`s.group((a, b))`), taking any borrow
/// combination `(&A, &B)`, `(&mut A, &B)`, `(&A, &mut B)`, or `(&mut A, &mut B)` (sync or async).
/// Borrowing `&A` or `&B` skips copying, comparing, and publishing that state slot.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid two-state group handler callback for input `{M}` and states `({A}, {B})`",
    label = "invalid two-state group handler signature",
    note = "two-state group handlers take `(In<M> | Batch<M> | Watch<T>, &A | &mut A, &B | &mut B, ...passive)` (sync `fn` or `async fn`)",
    note = "for shared group-local private data, declare `.local_default::<L>()` / `.local_with(f)` on the group and take `Local<L>` as the 4th parameter"
)]
pub trait PairGroupHandler<A: Send + Sync + 'static, B: Send + Sync + 'static, M: Kind, Marker>:
    Send + 'static
where
    M::Shape: GroupTriggerShape<M>,
{
    type Params: 'static;
    type Wiring: 'static;
    type St: Send + 'static;
    const IS_BATCH: bool;
    const IS_OPTIONAL: bool;
    const IS_ASYNC: bool;
    const RESULT_REPLY_APP_ERR: bool;
    const LOOKS_ONLY_A: bool;
    const LOOKS_ONLY_B: bool;

    fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>);
    fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool;
    fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset(st: &mut Self::St);
    fn run(
        &mut self,
        state: &mut PairGroupState<A, B>,
        st: &mut Self::St,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupResult;
    fn call_async(
        shared: Arc<Mutex<(Self, Self::St)>>,
        state: PairGroupState<A, B>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> PairGroupAsyncFut<A, B>
    where
        Self: Sized;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg);
}

/// Handler callback for a two-state group carrying group-scoped `Local<L>`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid two-state group handler callback for input `{M}`, states `({A}, {B})`, and group-local `{L}`",
    label = "invalid two-state local group handler signature",
    note = "handlers in a two-state `.local_*` group take `(In<M> | Batch<M> | Watch<T>, &A | &mut A, &B | &mut B, Local<L>, ...passive)` or omit `Local<L>`"
)]
pub trait PairLocalGroupHandler<
    A: Send + Sync + 'static,
    B: Send + Sync + 'static,
    L: Send + 'static,
    M: Kind,
    Marker,
>: Send + 'static
where
    M::Shape: GroupTriggerShape<M>,
{
    type Params: 'static;
    type Wiring: 'static;
    type St: Send + 'static;
    const IS_BATCH: bool;
    const IS_OPTIONAL: bool;
    const IS_ASYNC: bool;
    const RESULT_REPLY_APP_ERR: bool;
    const LOOKS_ONLY_A: bool;
    const LOOKS_ONLY_B: bool;

    fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>);
    fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool;
    fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]);
    fn reset(st: &mut Self::St);
    fn run_local(
        &mut self,
        state: &mut PairGroupState<A, B>,
        local: &GroupLocalState<L>,
        st: &mut Self::St,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> GroupResult;
    fn call_local_async(
        shared: Arc<Mutex<(Self, Self::St)>>,
        state: PairGroupState<A, B>,
        local: GroupLocalState<L>,
        input: &mut RunInput,
        staged: &dyn StagedLookup,
    ) -> PairGroupAsyncFut<A, B>
    where
        Self: Sized;

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg);
}

macro_rules! impl_pair_group_extra {
    ([$($ma:tt)?] $take_a:ident $looks_a:literal, [$($mb:tt)?] $take_b:ident $looks_b:literal; $trait_name:ident; $($p:ident),+) => {
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<A, B, M, MsgP, F, R, $($p),+>
            PairGroupHandler<A, B, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B, $($p,)+) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($ma)? A, & $($mb)? B, $($p,)+) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            $($p: Param<Mode = Passive>,)+
        {
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run(
                &mut self,
                state: &mut PairGroupState<A, B>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let ($($p,)+) = st;
                let fetched = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    ($($p::fetch($p, input, staged)?,)+)
                };
                let ($($p,)+) = fetched;
                (self)(msg, state.0.$take_a()?, state.1.$take_b()?, $($p,)+).finish_group()
            }

            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    func.run(&mut state, pst, input, staged)
                };
                Box::pin(async move { (state, res) })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }

        #[doc(hidden)]
        #[allow(non_snake_case, clippy::too_many_arguments)]
        pub trait $trait_name<'a, A: 'a, B: 'a, MsgP, R, $($p),+> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_pair_group_async(&mut self, msg: MsgP, a: &'a $($ma)? A, b: &'a $($mb)? B, $($p: $p),+) -> Self::Fut;
        }

        #[allow(non_snake_case, clippy::too_many_arguments)]
        impl<'a, A: 'a, B: 'a, MsgP, R, F, Fut, $($p),+> $trait_name<'a, A, B, MsgP, R, $($p),+> for F
        where
            F: FnMut(MsgP, &'a $($ma)? A, &'a $($mb)? B, $($p),+) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_pair_group_async(&mut self, msg: MsgP, a: &'a $($ma)? A, b: &'a $($mb)? B, $($p: $p),+) -> Fut {
                (self)(msg, a, b, $($p),+)
            }
        }

        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<A, B, M, MsgP, F, R, $($p),+>
            PairGroupHandler<A, B, M, (IsAsync, fn(MsgP, & $($ma)? A, & $($mb)? B, $($p,)+) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $trait_name<'a, A, B, MsgP, R, $($p),+> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            $($p: Param<Mode = Passive> + Send + 'static,)+
        {
            type Params = ($($p,)+);
            type Wiring = ($($p::Wiring,)+);
            type St = ($($p::State,)+);
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let ($($p,)+) = w;
                let mut metas = Vec::new();
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                (($($p,)+), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                let ($($p,)+) = st;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let ($($p,)+) = st;
                let mut base = 0u32;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                let ($($p,)+) = st;
                $( $p::reset($p); )+
            }

            fn run(
                &mut self,
                _state: &mut PairGroupState<A, B>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }

            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let fetched = (|| -> Result<(MsgP, ($($p,)+)), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let ($($p,)+) = &mut g.1;
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if false $(|| <$p as Param>::READS_STATE)+ {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let vals = ($($p::fetch($p, input, staged)?,)+);
                    Ok((msg, vals))
                })();
                let (msg, ($($p,)+)) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match (state.0.$take_a(), state.1.$take_b()) {
                                (Ok(a), Ok(b)) => g.0.call_pair_group_async(msg, a, b, $($p),+),
                                (Err(e), _) | (_, Err(e)) => return (state, Err(e)),
                            }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                let ($($p,)+) = st;
                $( $p::register_native($p, reg); )+
            }
        }
    };
}

macro_rules! impl_pair_group_fixed {
    ([$($ma:tt)?] $take_a:ident $looks_a:literal, [$($mb:tt)?] $take_b:ident $looks_b:literal; $fn0:ident $fn1:ident $fn7:ident) => {
        // ---- Sync PairGroupHandler for 0 extra params
        impl<A, B, M, MsgP, F, R>
            PairGroupHandler<A, B, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($ma)? A, & $($mb)? B) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run(
                &mut self,
                state: &mut PairGroupState<A, B>,
                _: &mut (),
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                (self)(msg, state.0.$take_a()?, state.1.$take_b()?).finish_group()
            }
            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    func.run(&mut state, pst, input, staged)
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        // ---- Async PairGroupHandler for 0 extra params
        #[doc(hidden)]
        pub trait $fn0<'a, A: 'a, B: 'a, MsgP, R> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_pair_group_async(&mut self, msg: MsgP, a: &'a $($ma)? A, b: &'a $($mb)? B) -> Self::Fut;
        }

        impl<'a, A: 'a, B: 'a, MsgP, R, F, Fut> $fn0<'a, A, B, MsgP, R> for F
        where
            F: FnMut(MsgP, &'a $($ma)? A, &'a $($mb)? B) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_pair_group_async(&mut self, msg: MsgP, a: &'a $($ma)? A, b: &'a $($mb)? B) -> Fut {
                (self)(msg, a, b)
            }
        }

        #[allow(unused_mut)]
        impl<A, B, M, MsgP, F, R>
            PairGroupHandler<A, B, M, (IsAsync, fn(MsgP, & $($ma)? A, & $($mb)? B) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn0<'a, A, B, MsgP, R> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run(
                &mut self,
                _state: &mut PairGroupState<A, B>,
                _: &mut (),
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let msg = match MsgP::extract(input) {
                    Ok(m) => m,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match (state.0.$take_a(), state.1.$take_b()) {
                                (Ok(a), Ok(b)) => g.0.call_pair_group_async(msg, a, b),
                                (Err(e), _) | (_, Err(e)) => return (state, Err(e)),
                            }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        #[doc(hidden)]
        #[allow(non_snake_case, clippy::too_many_arguments)]
        pub trait $fn7<'a, A: 'a, B: 'a, MsgP, R, P0, P1, P2, P3, P4, P5, P6> {
            type Fut: Future<Output = R> + Send + 'a;
            fn call_pair_group_async(
                &mut self,
                msg: MsgP,
                a: &'a $($ma)? A,
                b: &'a $($mb)? B,
                P0: P0,
                P1: P1,
                P2: P2,
                P3: P3,
                P4: P4,
                P5: P5,
                P6: P6,
            ) -> Self::Fut;
        }

        #[allow(non_snake_case, clippy::too_many_arguments)]
        impl<'a, A: 'a, B: 'a, MsgP, R, F, Fut, P0, P1, P2, P3, P4, P5, P6>
            $fn7<'a, A, B, MsgP, R, P0, P1, P2, P3, P4, P5, P6> for F
        where
            F: FnMut(MsgP, &'a $($ma)? A, &'a $($mb)? B, P0, P1, P2, P3, P4, P5, P6) -> Fut,
            Fut: Future<Output = R> + Send + 'a,
        {
            type Fut = Fut;
            fn call_pair_group_async(
                &mut self,
                msg: MsgP,
                a: &'a $($ma)? A,
                b: &'a $($mb)? B,
                P0: P0,
                P1: P1,
                P2: P2,
                P3: P3,
                P4: P4,
                P5: P5,
                P6: P6,
            ) -> Fut {
                (self)(msg, a, b, P0, P1, P2, P3, P4, P5, P6)
            }
        }

        // ---- Sync + Async PairLocalGroupHandler for 0 extra params
        impl<A, B, L, M, MsgP, F, R>
            PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($ma)? A, & $($mb)? B) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run_local(
                &mut self,
                state: &mut PairGroupState<A, B>,
                _local: &GroupLocalState<L>,
                _: &mut (),
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                (self)(msg, state.0.$take_a()?, state.1.$take_b()?).finish_group()
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        #[allow(unused_mut)]
        impl<A, B, L, M, MsgP, F, R>
            PairLocalGroupHandler<A, B, L, M, (IsAsync, fn(MsgP, & $($ma)? A, & $($mb)? B) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn0<'a, A, B, MsgP, R> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
        {
            type Params = ();
            type Wiring = ();
            type St = ();
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(_: ()) -> ((), Vec<ParamMeta>) { ((), Vec::new()) }
            fn is_ready(_: &(), _: &dyn StagedLookup) -> bool { true }
            fn deliver_bytes(_: &mut (), _: u32, _: u64, _: &[u8]) {}
            fn reset(_: &mut ()) {}
            fn run_local(
                &mut self,
                _state: &mut PairGroupState<A, B>,
                _local: &GroupLocalState<L>,
                _: &mut (),
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                _local: GroupLocalState<L>,
                input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let msg = match MsgP::extract(input) {
                    Ok(m) => m,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match (state.0.$take_a(), state.1.$take_b()) {
                                (Ok(a), Ok(b)) => g.0.call_pair_group_async(msg, a, b),
                                (Err(e), _) | (_, Err(e)) => return (state, Err(e)),
                            }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(_: &(), _: &mut crate::native_rt::NativeParamReg) {}
        }

        // ---- Sync + Async PairLocalGroupHandler for 1 extra param `P0`
        impl<A, B, L, M, MsgP, F, R, P0>
            PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($ma)? A, & $($mb)? B, P0) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive>,
            P0::LocalTag: GroupFirstTail<P0, L, (), ()>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Wiring;
            type St = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FirstSt;
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ()) = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::init_split(w, &mut metas);
                (st0, metas)
            }
            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::is_ready_first(st, staged)
            }
            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                if dep_idx < <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_META_COUNT {
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::deliver_first(st, dep_idx, ver, bytes);
                }
            }
            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::reset_first(st);
            }
            fn run_local(
                &mut self,
                state: &mut PairGroupState<A, B>,
                local: &GroupLocalState<L>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let p0 = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_READS_STATE {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::fetch_first(st, local, input, staged)?
                };
                (self)(msg, state.0.$take_a()?, state.1.$take_b()?, p0).finish_group()
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::register_native_first(st, reg);
            }
        }

        #[allow(unused_mut)]
        impl<A, B, L, M, MsgP, F, R, P0>
            PairLocalGroupHandler<A, B, L, M, (IsAsync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $fn1<'a, A, B, MsgP, R, P0> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive> + Send + 'static,
            P0::LocalTag: GroupFirstTail<P0, L, (), ()>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::Wiring;
            type St = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FirstSt;
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ()) = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::init_split(w, &mut metas);
                (st0, metas)
            }
            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::is_ready_first(st, staged)
            }
            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                if dep_idx < <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_META_COUNT {
                    <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::deliver_first(st, dep_idx, ver, bytes);
                }
            }
            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::reset_first(st);
            }
            fn run_local(
                &mut self,
                _state: &mut PairGroupState<A, B>,
                _local: &GroupLocalState<L>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }
            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let fetched = (|| -> Result<(MsgP, P0), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::FIRST_READS_STATE {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 = <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::fetch_first(
                        &mut g.1, &local, input, staged,
                    )?;
                    Ok((msg, p0))
                })();
                let (msg, p0) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match (state.0.$take_a(), state.1.$take_b()) {
                                (Ok(a), Ok(b)) => g.0.call_pair_group_async(msg, a, b, p0),
                                (Err(e), _) | (_, Err(e)) => return (state, Err(e)),
                            }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, (), ()>>::register_native_first(st, reg);
            }
        }
    };
}

macro_rules! impl_pair_local_group_tail {
    ([$($ma:tt)?] $take_a:ident $looks_a:literal, [$($mb:tt)?] $take_b:ident $looks_b:literal; $trait_name:ident; $($p:ident),+) => {
        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<A, B, L, M, MsgP, F, R, P0, $($p),+>
            PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0, $($p,)+) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M>,
            F: FnMut(MsgP, & $($ma)? A, & $($mb)? B, P0, $($p,)+) -> R + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive>,
            $($p: Param<Mode = Passive>,)+
            P0::LocalTag: GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Wiring;
            type St = (
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FirstSt,
                ($($p::State,)+),
            );
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = false;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ($($p,)+)) =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::init_split(
                        w,
                        &mut metas,
                    );
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                ((st0, ($($p,)+)), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                if !<P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::is_ready_first(
                    &st.0, staged,
                ) {
                    return false;
                }
                let ($($p,)+) = &st.1;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let cnt0 =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_META_COUNT;
                if dep_idx < cnt0 {
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::deliver_first(
                        &mut st.0, dep_idx, ver, bytes,
                    );
                    return;
                }
                let mut base = cnt0;
                let ($($p,)+) = &mut st.1;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::reset_first(
                    &mut st.0,
                );
                let ($($p,)+) = &mut st.1;
                $( $p::reset($p); )+
            }

            fn run_local(
                &mut self,
                state: &mut PairGroupState<A, B>,
                local: &GroupLocalState<L>,
                st: &mut Self::St,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> GroupResult {
                let msg = MsgP::extract(input)?;
                let (p0, ($($p,)+)) = {
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_READS_STATE
                        $(|| <$p as Param>::READS_STATE)+
                    {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 =
                        <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::fetch_first(
                            &mut st.0, local, input, staged,
                        )?;
                    let ($($p,)+) = &mut st.1;
                    let rest = ($($p::fetch($p, input, staged)?,)+);
                    (p0, rest)
                };
                (self)(msg, state.0.$take_a()?, state.1.$take_b()?, p0, $($p,)+).finish_group()
            }

            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let res = {
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    let (ref mut func, ref mut pst) = *g;
                    <Self as PairLocalGroupHandler<A, B, L, M, (IsSync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0, $($p,)+) -> R)>>::run_local(
                        func, &mut state, &local, pst, input, staged,
                    )
                };
                Box::pin(async move { (state, res) })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::register_native_first(
                    &st.0, reg,
                );
                let ($($p,)+) = &st.1;
                $( $p::register_native($p, reg); )+
            }
        }

        #[allow(non_snake_case, unused_variables, unused_mut, clippy::too_many_arguments)]
        impl<A, B, L, M, MsgP, F, R, P0, $($p),+>
            PairLocalGroupHandler<A, B, L, M, (IsAsync, fn(MsgP, & $($ma)? A, & $($mb)? B, P0, $($p,)+) -> R)> for F
        where
            A: Send + Sync + 'static,
            B: Send + Sync + 'static,
            L: Send + 'static,
            M: Kind,
            M::Shape: GroupTriggerShape<M>,
            MsgP: GroupMsgParam<M> + Send + 'static,
            F: for<'a> $trait_name<'a, A, B, MsgP, R, P0, $($p),+> + Send + 'static,
            R: GroupRet<<M::Shape as GroupTriggerShape<M>>::GroupExpectedReply>,
            P0: Param<Mode = Passive> + Send + 'static,
            $($p: Param<Mode = Passive> + Send + 'static,)+
            P0::LocalTag: GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>,
        {
            type Params = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Params;
            type Wiring = <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::Wiring;
            type St = (
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FirstSt,
                ($($p::State,)+),
            );
            const IS_BATCH: bool = MsgP::IS_BATCH;
            const IS_OPTIONAL: bool = MsgP::IS_OPTIONAL;
            const IS_ASYNC: bool = true;
            const RESULT_REPLY_APP_ERR: bool = R::REPLY_IS_RESULT && R::HAS_APP_ERR;
            const LOOKS_ONLY_A: bool = $looks_a;
            const LOOKS_ONLY_B: bool = $looks_b;

            fn init(w: Self::Wiring) -> (Self::St, Vec<ParamMeta>) {
                let mut metas = Vec::new();
                let (st0, ($($p,)+)) =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::init_split(
                        w,
                        &mut metas,
                    );
                $(
                    let $p = $p::init($p, &mut metas);
                )+
                ((st0, ($($p,)+)), metas)
            }

            fn is_ready(st: &Self::St, staged: &dyn StagedLookup) -> bool {
                if !<P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::is_ready_first(
                    &st.0, staged,
                ) {
                    return false;
                }
                let ($($p,)+) = &st.1;
                true $( && $p::is_ready($p, staged) )+
            }

            fn deliver_bytes(st: &mut Self::St, dep_idx: u32, ver: u64, bytes: &[u8]) {
                let cnt0 =
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_META_COUNT;
                if dep_idx < cnt0 {
                    <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::deliver_first(
                        &mut st.0, dep_idx, ver, bytes,
                    );
                    return;
                }
                let mut base = cnt0;
                let ($($p,)+) = &mut st.1;
                $(
                    let cnt = $p::META_COUNT;
                    if dep_idx >= base && dep_idx < base + cnt {
                        $p::deliver_bytes($p, dep_idx - base, ver, bytes);
                        return;
                    }
                    base += cnt;
                )+
                let _ = (base, ver, bytes);
            }

            fn reset(st: &mut Self::St) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::reset_first(
                    &mut st.0,
                );
                let ($($p,)+) = &mut st.1;
                $( $p::reset($p); )+
            }

            fn run_local(
                &mut self,
                _state: &mut PairGroupState<A, B>,
                _local: &GroupLocalState<L>,
                _st: &mut Self::St,
                _input: &mut RunInput,
                _staged: &dyn StagedLookup,
            ) -> GroupResult {
                Err(HandlerErr::Text("async group handler cannot be invoked synchronously".into()))
            }

            fn call_local_async(
                shared: Arc<Mutex<(Self, Self::St)>>,
                mut state: PairGroupState<A, B>,
                local: GroupLocalState<L>,
                input: &mut RunInput,
                staged: &dyn StagedLookup,
            ) -> PairGroupAsyncFut<A, B> {
                let fetched = (|| -> Result<(MsgP, P0, ($($p,)+)), HandlerErr> {
                    let msg = MsgP::extract(input)?;
                    let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _sys_opt = if <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::FIRST_READS_STATE
                        $(|| <$p as Param>::READS_STATE)+
                    {
                        funga_stroma_core::system::resolve_sys(funga_stroma_core::seam::current_sys()).ok()
                    } else {
                        None
                    };
                    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
                    let _rg = _sys_opt.as_ref().map(|s| s.commit_read_guard());
                    let p0 =
                        <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::fetch_first(
                            &mut g.1.0, &local, input, staged,
                        )?;
                    let ($($p,)+) = &mut g.1.1;
                    let rest = ($($p::fetch($p, input, staged)?,)+);
                    Ok((msg, p0, rest))
                })();
                let (msg, p0, ($($p,)+)) = match fetched {
                    Ok(v) => v,
                    Err(e) => return Box::pin(async move { (state, Err(e)) }),
                };
                Box::pin(async move {
                    let res = {
                        let fut = {
                            let mut g = shared.lock().unwrap_or_else(|e| e.into_inner());
                            match (state.0.$take_a(), state.1.$take_b()) {
                                (Ok(a), Ok(b)) => g.0.call_pair_group_async(msg, a, b, p0, $($p),+),
                                (Err(e), _) | (_, Err(e)) => return (state, Err(e)),
                            }
                        };
                        fut.await
                    };
                    (state, res.finish_group())
                })
            }

            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            fn register_native(st: &Self::St, reg: &mut crate::native_rt::NativeParamReg) {
                <P0::LocalTag as GroupFirstTail<P0, L, ($($p,)+), ($($p::Wiring,)+)>>::register_native_first(
                    &st.0, reg,
                );
                let ($($p,)+) = &st.1;
                $( $p::register_native($p, reg); )+
            }
        }
    };
}

macro_rules! impl_pair_group_mode {
    ([$($ma:tt)?] $take_a:ident $looks_a:literal, [$($mb:tt)?] $take_b:ident $looks_b:literal;
     $f0:ident $f1:ident $f2:ident $f3:ident $f4:ident $f5:ident $f6:ident $f7:ident) => {
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f1; P0);
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f2; P0, P1);
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f3; P0, P1, P2);
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f4; P0, P1, P2, P3);
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f5; P0, P1, P2, P3, P4);
        impl_pair_group_extra!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f6; P0, P1, P2, P3, P4, P5);
        impl_pair_group_fixed!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f0 $f1 $f7);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f2; P1);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f3; P1, P2);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f4; P1, P2, P3);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f5; P1, P2, P3, P4);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f6; Q1, Q2, Q3, Q4, Q5);
        impl_pair_local_group_tail!([$($ma)?] $take_a $looks_a, [$($mb)?] $take_b $looks_b; $f7; Q1, Q2, Q3, Q4, Q5, Q6);
    };
}

impl_pair_group_mode!([mut] own false, [mut] own false;
    AsyncPairMM0 AsyncPairMM1 AsyncPairMM2 AsyncPairMM3 AsyncPairMM4 AsyncPairMM5 AsyncPairMM6 AsyncPairMM7);
impl_pair_group_mode!([mut] own false, [] look true;
    AsyncPairMR0 AsyncPairMR1 AsyncPairMR2 AsyncPairMR3 AsyncPairMR4 AsyncPairMR5 AsyncPairMR6 AsyncPairMR7);
impl_pair_group_mode!([] look true, [mut] own false;
    AsyncPairRM0 AsyncPairRM1 AsyncPairRM2 AsyncPairRM3 AsyncPairRM4 AsyncPairRM5 AsyncPairRM6 AsyncPairRM7);
impl_pair_group_mode!([] look true, [] look true;
    AsyncPairRR0 AsyncPairRR1 AsyncPairRR2 AsyncPairRR3 AsyncPairRR4 AsyncPairRR5 AsyncPairRR6 AsyncPairRR7);
