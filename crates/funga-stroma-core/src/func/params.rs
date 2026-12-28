//! Parameter kinds.
use super::decl::ParamDecl;
use super::{CallCx, InitCx, Outcome};
use crate::chan::event::{EventItem, EventOverload, EventRecv, EventSub};
use crate::chan::request::{CallError, Mailbox, ReplyRx, ReplyTx};
use crate::chan::state::{Cause, CellHold, CellMutate, CellOps, Meta, Snapshot};
use crate::kind::{EventKind, EventShape, Kind, RequestKind, RequestShape, ShapeTag, StateKind, StateShape};
use crate::notify::Listener;
use crate::slot::{CellOf, EventRef, ReqRef, StateRef};
use crate::system::Family;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::task::{Context, Poll};

/// One parameter of an actor function.
pub trait Param {
    /// What setup code passes for this parameter at spawn.
    type Wiring;
    /// Per-actor state built from the wiring.
    type State: Send + 'static;
    /// What the function receives on each call.
    type Item<'a>;
    const DECL: ParamDecl;
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String>;
    fn fetch<'a>(st: &'a mut Self::State, cx: &'a CallCx<'_>) -> Option<Self::Item<'a>>;
    /// Has the dependency a value?
    fn ready(_st: &Self::State) -> bool {
        true
    }
    /// Poll a dependency's change listener so the runner wakes when it gets a value.
    fn poll_dep(_st: &mut Self::State, _cx: &mut Context<'_>) {}
    /// Throw away private state after a crash (it may be half-updated).
    fn reset(_st: &mut Self::State) {}
}

pub enum TriggerPoll<E> {
    Event(E),
    Closed(String),
}

/// A parameter that makes the function run. Always the first parameter.
pub trait Trigger: Param {
    type Event: Send + 'static;
    /// Something owned that can complete the trigger later (the reply of a request).
    type Pending: Send + 'static;
    fn poll_event(st: &mut Self::State, cx: &mut Context<'_>) -> Poll<TriggerPoll<Self::Event>>;
    /// Put the event where `fetch` finds it; return its cause.
    fn stash(st: &mut Self::State, ev: Self::Event, origin: u64) -> Option<Cause>;
    fn take_pending(st: &mut Self::State) -> Self::Pending;
    /// The trigger could not be handled (crash, missing dependency).
    fn fail(p: Self::Pending, why: CallError);
}

/// How a trigger completes with the function's return value `R`.
pub trait Completes<R>: Trigger {
    type OutWiring;
    type OutState: Clone + Send + Sync + 'static;
    const OUT_DECL: Option<ParamDecl>;
    fn init_out(w: Self::OutWiring, cx: &mut InitCx) -> Result<Self::OutState, String>;
    fn complete(p: Self::Pending, out: &Self::OutState, r: R, cause: Option<Cause>) -> Outcome;
}

// In<T>

/// The trigger. For a state: a snapshot of the new value. For an event: the event (shared by
/// reference) plus how many were missed before it. For a request: the request, moved.
pub struct In<T: Kind>
where
    T::Shape: InShape<T>,
{
    pub(crate) val: <T::Shape as InShape<T>>::Val,
    pub cause: Option<Cause>,
    pub missed: u64,
}

pub trait InShape<T: Kind>: ShapeTag + Sized {
    type Wiring;
    type State: Send + 'static;
    type Val: Send + 'static;
    type Pending: Send + 'static;
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String>;
    fn poll_event(st: &mut Self::State, cx: &mut Context<'_>) -> Poll<TriggerPoll<Self::Val>>;
    fn stash(st: &mut Self::State, v: Self::Val);
    fn cause_of(v: &Self::Val, origin: u64, st: &Self::State) -> Option<Cause>;
    fn take(st: &mut Self::State) -> Option<(Self::Val, u64)>;
    fn take_pending(st: &mut Self::State) -> Self::Pending;
    fn fail(p: Self::Pending, why: CallError);
    fn get(v: &Self::Val) -> &T;
}

impl<T: Kind> Deref for In<T>
where
    T::Shape: InShape<T>,
{
    type Target = T;
    fn deref(&self) -> &T {
        <T::Shape as InShape<T>>::get(&self.val)
    }
}
impl<T: Kind> In<T>
where
    T::Shape: InShape<T>,
{
    pub fn into_inner(self) -> <T::Shape as InShape<T>>::Val {
        self.val
    }
}

impl<T: Kind> Param for In<T>
where
    T::Shape: InShape<T>,
{
    type Wiring = <T::Shape as InShape<T>>::Wiring;
    type State = <T::Shape as InShape<T>>::State;
    type Item<'a> = In<T>;
    const DECL: ParamDecl = ParamDecl {
        role: "in",
        kind: T::NAME,
        shape: <T::Shape as ShapeTag>::TAG,
    };
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String> {
        <T::Shape as InShape<T>>::init(w, cx)
    }
    fn fetch<'a>(st: &'a mut Self::State, cx: &'a CallCx<'_>) -> Option<In<T>> {
        let (val, missed) = <T::Shape as InShape<T>>::take(st)?;
        Some(In {
            val,
            cause: cx.cause,
            missed,
        })
    }
}
impl<T: Kind> Trigger for In<T>
where
    T::Shape: InShape<T>,
{
    type Event = <T::Shape as InShape<T>>::Val;
    type Pending = <T::Shape as InShape<T>>::Pending;
    fn poll_event(st: &mut Self::State, cx: &mut Context<'_>) -> Poll<TriggerPoll<Self::Event>> {
        <T::Shape as InShape<T>>::poll_event(st, cx)
    }
    fn stash(st: &mut Self::State, ev: Self::Event, origin: u64) -> Option<Cause> {
        let c = <T::Shape as InShape<T>>::cause_of(&ev, origin, st);
        <T::Shape as InShape<T>>::stash(st, ev);
        c
    }
    fn take_pending(st: &mut Self::State) -> Self::Pending {
        <T::Shape as InShape<T>>::take_pending(st)
    }
    fn fail(p: Self::Pending, why: CallError) {
        <T::Shape as InShape<T>>::fail(p, why)
    }
}

// State trigger
pub struct StateTrig<T: StateKind> {
    pub r: StateRef<T>,
    l: Listener,
    cur: Option<Snapshot<T>>,
}
impl<T: StateKind> InShape<T> for StateShape
where
    CellOf<T>: CellHold<T>,
{
    type Wiring = StateRef<T>;
    type State = StateTrig<T>;
    type Val = Snapshot<T>;
    type Pending = ();
    fn init(w: StateRef<T>, _cx: &mut InitCx) -> Result<StateTrig<T>, String> {
        let l = w.listener();
        Ok(StateTrig { r: w, l, cur: None })
    }
    fn poll_event(st: &mut StateTrig<T>, cx: &mut Context<'_>) -> Poll<TriggerPoll<Snapshot<T>>> {
        loop {
            if let Some(r) = st.r.core.gone_reason() {
                return Poll::Ready(TriggerPoll::Closed(r));
            }
            match st.l.poll_changed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(()) => {
                    if let Some(s) = st.r.snapshot() {
                        return Poll::Ready(TriggerPoll::Event(s));
                    }
                }
            }
        }
    }
    fn stash(st: &mut StateTrig<T>, v: Snapshot<T>) {
        st.cur = Some(v);
    }
    fn cause_of(v: &Snapshot<T>, _origin: u64, st: &StateTrig<T>) -> Option<Cause> {
        // A value with no cause is a root input: it is its own cause (slot id, version).
        Some(v.meta.cause.unwrap_or(Cause {
            origin: st.r.core.id,
            version: v.meta.version,
        }))
    }
    fn take(st: &mut StateTrig<T>) -> Option<(Snapshot<T>, u64)> {
        Some((st.cur.take()?, 0))
    }
    fn take_pending(_st: &mut StateTrig<T>) {}
    fn fail(_p: (), _why: CallError) {}
    fn get(v: &Snapshot<T>) -> &T {
        v
    }
}

// Event trigger
pub struct EventTrig<T: EventKind> {
    pub sub: EventSub<T>,
    cur: Option<EventItem<T>>,
    missed: u64,
    missed_total: u64,
}
/// Event subscription settings, chosen by the subscriber.
pub struct Sub<T: EventKind> {
    pub r: EventRef<T>,
    pub cap: usize,
    pub strategy: EventOverload,
}
impl<T: EventKind> From<EventRef<T>> for Sub<T> {
    fn from(r: EventRef<T>) -> Self {
        Sub {
            r,
            cap: 256,
            strategy: EventOverload::DropOldest,
        }
    }
}
impl<T: EventKind> EventRef<T> {
    /// Subscribe with an explicit buffer size and overload strategy.
    pub fn buffer(&self, cap: usize, strategy: EventOverload) -> Sub<T> {
        Sub {
            r: self.clone(),
            cap,
            strategy,
        }
    }
    pub fn sub(&self) -> Sub<T> {
        self.clone().into()
    }
}
impl<T: EventKind> InShape<T> for EventShape {
    type Wiring = Sub<T>;
    type State = EventTrig<T>;
    type Val = EventVal<T>;
    type Pending = ();
    fn init(w: Sub<T>, _cx: &mut InitCx) -> Result<EventTrig<T>, String> {
        let sub = w.r.chan.subscribe(w.cap, w.strategy);
        Ok(EventTrig {
            sub,
            cur: None,
            missed: 0,
            missed_total: 0,
        })
    }
    fn poll_event(st: &mut EventTrig<T>, cx: &mut Context<'_>) -> Poll<TriggerPoll<EventVal<T>>> {
        loop {
            match st.sub.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(EventRecv::Missed(n)) => {
                    st.missed += n;
                    st.missed_total += n;
                }
                Poll::Ready(EventRecv::Event(it)) => {
                    let m = std::mem::take(&mut st.missed);
                    return Poll::Ready(TriggerPoll::Event(EventVal { item: it, missed: m }));
                }
            }
        }
    }
    fn stash(st: &mut EventTrig<T>, v: EventVal<T>) {
        st.missed = v.missed;
        st.cur = Some(v.item);
    }
    fn cause_of(v: &EventVal<T>, origin: u64, _st: &EventTrig<T>) -> Option<Cause> {
        Some(v.item.cause.unwrap_or(Cause {
            origin: origin ^ 0x8000_0000_0000_0000,
            version: v.item.seq,
        }))
    }
    fn take(st: &mut EventTrig<T>) -> Option<(EventVal<T>, u64)> {
        let m = std::mem::take(&mut st.missed);
        Some((
            EventVal {
                item: st.cur.take()?,
                missed: m,
            },
            m,
        ))
    }
    fn take_pending(_st: &mut EventTrig<T>) {}
    fn fail(_p: (), _why: CallError) {}
    fn get(v: &EventVal<T>) -> &T {
        &v.item.value
    }
}
pub struct EventVal<T> {
    pub item: EventItem<T>,
    pub missed: u64,
}
impl<T> EventVal<T> {
    pub fn arc(&self) -> &Arc<T> {
        &self.item.value
    }
}

// Request trigger
pub struct ReqTrig<T: RequestKind> {
    pub mb: Arc<Mailbox<T, T::Reply>>,
    l: Listener,
    cur: Option<T>,
    reply: Option<ReplyTx<T::Reply>>,
    cause: Option<Cause>,
    ledger: Arc<crate::chan::request::Ledger>,
}
/// What completes a request: its reply, or for a one-way message the ledger entry.
pub struct ReqPending<R> {
    pub reply: Option<ReplyTx<R>>,
    pub ledger: Arc<crate::chan::request::Ledger>,
}
impl<T: RequestKind> InShape<T> for RequestShape {
    type Wiring = ReqRef<T>;
    type State = ReqTrig<T>;
    type Val = T;
    type Pending = ReqPending<T::Reply>;
    fn init(w: ReqRef<T>, cx: &mut InitCx) -> Result<ReqTrig<T>, String> {
        cx.sys.claim(&w.core, cx.actor.id)?;
        cx.produces.push(w.core.clone());
        let l = w.mb.listener();
        let ledger = w.mb.ledger.clone();
        Ok(ReqTrig {
            mb: w.mb.clone(),
            l,
            cur: None,
            reply: None,
            cause: None,
            ledger,
        })
    }
    fn poll_event(st: &mut ReqTrig<T>, cx: &mut Context<'_>) -> Poll<TriggerPoll<T>> {
        loop {
            if let Some(e) = st.mb.try_recv() {
                st.reply = e.reply;
                st.cause = e.cause;
                return Poll::Ready(TriggerPoll::Event(e.msg));
            }
            match st.l.poll_changed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(()) => continue,
            }
        }
    }
    fn stash(st: &mut ReqTrig<T>, v: T) {
        st.cur = Some(v);
    }
    fn cause_of(_v: &T, _origin: u64, st: &ReqTrig<T>) -> Option<Cause> {
        st.cause
    }
    fn take(st: &mut ReqTrig<T>) -> Option<(T, u64)> {
        Some((st.cur.take()?, 0))
    }
    fn take_pending(st: &mut ReqTrig<T>) -> ReqPending<T::Reply> {
        ReqPending {
            reply: st.reply.take(),
            ledger: st.ledger.clone(),
        }
    }
    fn fail(p: ReqPending<T::Reply>, why: CallError) {
        match p.reply {
            Some(tx) => tx.send(Err(why)),
            None => {
                p.ledger.failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    fn get(v: &T) -> &T {
        v
    }
}

/// Completing a request: the return value is the reply.
pub trait ReqCompletes<T: RequestKind, R> {
    fn complete(p: ReqPending<T::Reply>, r: R) -> Outcome;
}

impl<T: Kind, R> Completes<R> for In<T>
where
    T::Shape: InShape<T> + ShapeCompletes<T, R>,
{
    type OutWiring = <T::Shape as ShapeCompletes<T, R>>::OutWiring;
    type OutState = <T::Shape as ShapeCompletes<T, R>>::OutState;
    const OUT_DECL: Option<ParamDecl> = <T::Shape as ShapeCompletes<T, R>>::OUT_DECL;
    fn init_out(w: Self::OutWiring, cx: &mut InitCx) -> Result<Self::OutState, String> {
        <T::Shape as ShapeCompletes<T, R>>::init_out(w, cx)
    }
    fn complete(p: Self::Pending, out: &Self::OutState, r: R, cause: Option<Cause>) -> Outcome {
        <T::Shape as ShapeCompletes<T, R>>::complete(p, out, r, cause)
    }
}

pub trait ShapeCompletes<T: Kind, R>: InShape<T> {
    type OutWiring;
    type OutState: Clone + Send + Sync + 'static;
    const OUT_DECL: Option<ParamDecl>;
    fn init_out(w: Self::OutWiring, cx: &mut InitCx) -> Result<Self::OutState, String>;
    fn complete(p: Self::Pending, out: &Self::OutState, r: R, cause: Option<Cause>) -> Outcome;
}
impl<T: RequestKind> ShapeCompletes<T, T::Reply> for RequestShape {
    type OutWiring = ();
    type OutState = ();
    const OUT_DECL: Option<ParamDecl> = None;
    fn init_out(_: (), _: &mut InitCx) -> Result<(), String> {
        Ok(())
    }
    fn complete(p: ReqPending<T::Reply>, _: &(), r: T::Reply, _c: Option<Cause>) -> Outcome {
        match p.reply {
            Some(tx) => tx.send(Ok(r)),
            None => {
                p.ledger.answered.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        Outcome::ok()
    }
}
impl<T: StateKind, R: Output> ShapeCompletes<T, R> for StateShape
where
    CellOf<T>: CellHold<T>,
{
    type OutWiring = R::Wiring;
    type OutState = R::State;
    const OUT_DECL: Option<ParamDecl> = R::DECL;
    fn init_out(w: R::Wiring, cx: &mut InitCx) -> Result<R::State, String> {
        R::init(w, cx)
    }
    fn complete(_p: (), out: &R::State, r: R, cause: Option<Cause>) -> Outcome {
        r.deliver(out, cause)
    }
}
impl<T: EventKind, R: Output> ShapeCompletes<T, R> for EventShape {
    type OutWiring = R::Wiring;
    type OutState = R::State;
    const OUT_DECL: Option<ParamDecl> = R::DECL;
    fn init_out(w: R::Wiring, cx: &mut InitCx) -> Result<R::State, String> {
        R::init(w, cx)
    }
    fn complete(_p: (), out: &R::State, r: R, cause: Option<Cause>) -> Outcome {
        r.deliver(out, cause)
    }
}

// Outputs by return value

/// A return value that is published. `()` publishes nothing; a state kind is published to the
/// wired state slot; an event kind is emitted; `Option` publishes only `Some`; `Result` counts
/// an `Err` in health and publishes nothing; a pair publishes both.
pub trait Output: Send + 'static {
    type Wiring;
    type State: Clone + Send + Sync + 'static;
    const DECL: Option<ParamDecl>;
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String>;
    fn deliver(self, st: &Self::State, cause: Option<Cause>) -> Outcome;
}
impl Output for () {
    type Wiring = ();
    type State = ();
    const DECL: Option<ParamDecl> = None;
    fn init(_: (), _: &mut InitCx) -> Result<(), String> {
        Ok(())
    }
    fn deliver(self, _: &(), _: Option<Cause>) -> Outcome {
        Outcome::ok()
    }
}
impl<T: Kind> Output for T
where
    T::Shape: OutShape<T>,
{
    type Wiring = <T::Shape as OutShape<T>>::Wiring;
    type State = <T::Shape as OutShape<T>>::Handle;
    const DECL: Option<ParamDecl> = Some(ParamDecl {
        role: "out",
        kind: T::NAME,
        shape: <T::Shape as ShapeTag>::TAG,
    });
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String> {
        <T::Shape as OutShape<T>>::init(w, cx)
    }
    fn deliver(self, st: &Self::State, cause: Option<Cause>) -> Outcome {
        <T::Shape as OutShape<T>>::put(st, self, cause);
        Outcome::ok()
    }
}
impl<T: Output> Output for Option<T> {
    type Wiring = T::Wiring;
    type State = T::State;
    const DECL: Option<ParamDecl> = T::DECL;
    fn init(w: T::Wiring, cx: &mut InitCx) -> Result<T::State, String> {
        T::init(w, cx)
    }
    fn deliver(self, st: &T::State, c: Option<Cause>) -> Outcome {
        match self {
            Some(v) => v.deliver(st, c),
            None => Outcome::ok(),
        }
    }
}
impl<T: Output, E: std::fmt::Display + Send + 'static> Output for Result<T, E> {
    type Wiring = T::Wiring;
    type State = T::State;
    const DECL: Option<ParamDecl> = T::DECL;
    fn init(w: T::Wiring, cx: &mut InitCx) -> Result<T::State, String> {
        T::init(w, cx)
    }
    fn deliver(self, st: &T::State, c: Option<Cause>) -> Outcome {
        match self {
            Ok(v) => v.deliver(st, c),
            Err(e) => Outcome::err(e.to_string()),
        }
    }
}
impl<A: Output, B: Output> Output for (A, B) {
    type Wiring = (A::Wiring, B::Wiring);
    type State = (A::State, B::State);
    const DECL: Option<ParamDecl> = A::DECL;
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String> {
        Ok((A::init(w.0, cx)?, B::init(w.1, cx)?))
    }
    fn deliver(self, st: &Self::State, c: Option<Cause>) -> Outcome {
        let a = self.0.deliver(&st.0, c);
        let b = self.1.deliver(&st.1, c);
        if a.error.is_some() { a } else { b }
    }
}

/// How a kind is produced.
pub trait OutShape<T: Kind>: ShapeTag + Sized {
    type Wiring;
    type Handle: Clone + Send + Sync + 'static;
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::Handle, String>;
    fn put(h: &Self::Handle, v: T, cause: Option<Cause>);
}
impl<T: StateKind> OutShape<T> for StateShape {
    type Wiring = StateRef<T>;
    type Handle = StateRef<T>;
    fn init(w: StateRef<T>, cx: &mut InitCx) -> Result<StateRef<T>, String> {
        cx.sys.claim(&w.core, cx.actor.id)?;
        cx.produces.push(w.core.clone());
        Ok(w)
    }
    fn put(h: &StateRef<T>, v: T, cause: Option<Cause>) {
        h.cell.put(v, cause)
    }
}
impl<T: EventKind> OutShape<T> for EventShape {
    type Wiring = EventRef<T>;
    type Handle = EventRef<T>;
    // Any number of emitters per event slot; one producer per state slot.
    fn init(w: EventRef<T>, _cx: &mut InitCx) -> Result<EventRef<T>, String> {
        Ok(w)
    }
    fn put(h: &EventRef<T>, v: T, cause: Option<Cause>) {
        h.chan.emit(v, cause);
    }
}
/// A request kind as an output: a one-way message to the wired mailbox.
impl<T: RequestKind> OutShape<T> for RequestShape {
    type Wiring = ReqRef<T>;
    type Handle = ReqRef<T>;
    fn init(w: ReqRef<T>, cx: &mut InitCx) -> Result<ReqRef<T>, String> {
        Ok(w.as_sender(cx.actor.module.unwrap_or(0)))
    }
    fn put(h: &ReqRef<T>, v: T, _cause: Option<Cause>) {
        let _ = h.try_send(v);
    }
}

// Out<T> parameter

/// Output as a parameter: publish/modify a state, emit an event, or send a request.
pub struct Out<'a, T: Kind>
where
    T::Shape: OutShape<T>,
{
    pub h: &'a <T::Shape as OutShape<T>>::Handle,
    pub cause: Option<Cause>,
}
impl<'x, T: Kind> Param for Out<'x, T>
where
    T::Shape: OutShape<T>,
{
    type Wiring = <T::Shape as OutShape<T>>::Wiring;
    type State = <T::Shape as OutShape<T>>::Handle;
    type Item<'a> = Out<'a, T>;
    const DECL: ParamDecl = ParamDecl {
        role: "out",
        kind: T::NAME,
        shape: <T::Shape as ShapeTag>::TAG,
    };
    fn init(w: Self::Wiring, cx: &mut InitCx) -> Result<Self::State, String> {
        <T::Shape as OutShape<T>>::init(w, cx)
    }
    fn fetch<'a>(st: &'a mut Self::State, cx: &'a CallCx<'_>) -> Option<Out<'a, T>> {
        Some(Out { h: st, cause: cx.cause })
    }
}
impl<T: StateKind> Out<'_, T> {
    pub fn publish(&self, v: T) {
        self.h.cell.put(v, self.cause)
    }
}
impl<T: StateKind> Out<'_, T>
where
    CellOf<T>: CellMutate<T>,
{
    /// Change the state in place (large states: no whole-value copy).
    pub fn modify(&self, f: impl FnOnce(&mut T)) -> bool {
        self.h.cell.modify_if(
            |v| {
                f(v);
                true
            },
            self.cause,
        )
    }
    pub fn modify_if(&self, f: impl FnOnce(&mut T) -> bool) -> bool {
        self.h.cell.modify_if(f, self.cause)
    }
}
impl<T: StateKind> Out<'_, T>
where
    T: Clone,
    CellOf<T>: CellMutate<T>,
{
    pub fn modify_or_init(&self, init: impl FnOnce() -> T, f: impl FnOnce(&mut T)) {
        if self.h.cell.meta().is_none() {
            let mut v = init();
            f(&mut v);
            self.h.cell.put(v, self.cause);
        } else {
            self.h.cell.modify_if(
                |v| {
                    f(v);
                    true
                },
                self.cause,
            );
        }
    }
}
impl<T: EventKind> Out<'_, T> {
    pub fn emit(&self, v: T) -> crate::chan::event::EmitReport {
        self.h.chan.emit(v, self.cause)
    }
}
impl<T: RequestKind> Out<'_, T> {
    /// Attempt immediate admission and report a full queue to the caller.
    pub fn try_send(&self, v: T) -> Result<(), CallError> {
        self.h.try_send(v)
    }
    pub fn call(&self, v: T) -> Result<ReplyRx<T::Reply>, CallError> {
        self.h.call(v)
    }
    pub fn handle(&self) -> ReqRef<T> {
        self.h.clone()
    }
}

// Dependencies

/// Read the latest value of a state without being run by it. In a synchronous function this is
/// a scoped look: no copy on any backing. Default behaviour when the state is still empty: the
/// function waits (its trigger stays queued) until a value arrives. See `MissingDep`.
pub struct Dep<'a, T: StateKind> {
    pub look: <CellOf<T> as CellOps<T>>::Look<'a>,
    pub meta: Meta,
    pub live: bool,
}
impl<T: StateKind> Deref for Dep<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.look
    }
}

pub struct DepState<T: StateKind> {
    pub r: StateRef<T>,
    l: Listener,
}
impl<'x, T: StateKind> Param for Dep<'x, T> {
    type Wiring = StateRef<T>;
    type State = DepState<T>;
    type Item<'a> = Dep<'a, T>;
    const DECL: ParamDecl = ParamDecl {
        role: "dep",
        kind: T::NAME,
        shape: "state",
    };
    fn init(w: StateRef<T>, _cx: &mut InitCx) -> Result<DepState<T>, String> {
        let l = w.listener();
        Ok(DepState { r: w, l })
    }
    fn fetch<'a>(st: &'a mut DepState<T>, _cx: &'a CallCx<'_>) -> Option<Dep<'a, T>> {
        let live = st.r.core.producer_live();
        let (look, meta) = st.r.cell.look()?;
        Some(Dep { look, meta, live })
    }
    fn ready(st: &DepState<T>) -> bool {
        st.r.cell.meta().is_some()
    }
    fn poll_dep(st: &mut DepState<T>, cx: &mut Context<'_>) {
        let _ = st.l.poll_changed(cx);
    }
}

/// Optional dependency: the function runs with `None` while the state is empty.
pub struct Opt<'a, T: StateKind>(pub Option<Dep<'a, T>>);
impl<'a, T: StateKind> Deref for Opt<'a, T> {
    type Target = Option<Dep<'a, T>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl<'x, T: StateKind> Param for Opt<'x, T> {
    type Wiring = StateRef<T>;
    type State = DepState<T>;
    type Item<'a> = Opt<'a, T>;
    const DECL: ParamDecl = ParamDecl {
        role: "opt",
        kind: T::NAME,
        shape: "state",
    };
    fn init(w: StateRef<T>, _cx: &mut InitCx) -> Result<DepState<T>, String> {
        let l = w.listener();
        Ok(DepState { r: w, l })
    }
    fn fetch<'a>(st: &'a mut DepState<T>, _cx: &'a CallCx<'_>) -> Option<Opt<'a, T>> {
        let live = st.r.core.producer_live();
        Some(Opt(st.r.cell.look().map(|(look, meta)| Dep { look, meta, live })))
    }
}

/// An owned snapshot that can be kept across a wait. Only compiles for Snapshot-backed states
/// (a Shared-backed state cannot be held; the compiler says so).
pub struct Hold<T: StateKind>(pub(crate) Snapshot<T>)
where
    CellOf<T>: CellHold<T>;
impl<T: StateKind> Hold<T>
where
    CellOf<T>: CellHold<T>,
{
    pub fn snapshot(&self) -> &Snapshot<T> {
        &self.0
    }
}
impl<T: StateKind> Deref for Hold<T>
where
    CellOf<T>: CellHold<T>,
{
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}
impl<T: StateKind> Param for Hold<T>
where
    CellOf<T>: CellHold<T>,
{
    type Wiring = StateRef<T>;
    type State = DepState<T>;
    type Item<'a> = Hold<T>;
    const DECL: ParamDecl = ParamDecl {
        role: "hold",
        kind: T::NAME,
        shape: "state",
    };
    fn init(w: StateRef<T>, _cx: &mut InitCx) -> Result<DepState<T>, String> {
        let l = w.listener();
        Ok(DepState { r: w, l })
    }
    fn fetch<'a>(st: &'a mut DepState<T>, _cx: &'a CallCx<'_>) -> Option<Hold<T>> {
        Some(Hold(st.r.snapshot()?))
    }
    fn ready(st: &DepState<T>) -> bool {
        st.r.cell.meta().is_some()
    }
    fn poll_dep(st: &mut DepState<T>, cx: &mut Context<'_>) {
        let _ = st.l.poll_changed(cx);
    }
}

// Private memory

/// Private memory of this actor (lives in the actor's task). Rebuilt after a crash.
pub struct Local<'a, S>(pub(crate) &'a mut S);
impl<S> Deref for Local<'_, S> {
    type Target = S;
    fn deref(&self) -> &S {
        self.0
    }
}
impl<S> DerefMut for Local<'_, S> {
    fn deref_mut(&mut self) -> &mut S {
        self.0
    }
}

pub struct LocalInit<S>(pub Box<dyn Fn() -> S + Send>);
/// Initial value for a `Local` parameter.
pub fn local<S: Clone + Send + 'static>(v: S) -> LocalInit<S> {
    LocalInit(Box::new(move || v.clone()))
}
pub fn local_with<S>(f: impl Fn() -> S + Send + 'static) -> LocalInit<S> {
    LocalInit(Box::new(f))
}
pub fn local_default<S: Default + 'static>() -> LocalInit<S> {
    LocalInit(Box::new(S::default))
}

pub struct LocalState<S> {
    pub v: S,
    init: Box<dyn Fn() -> S + Send>,
}
impl<'x, S: Send + 'static> Param for Local<'x, S> {
    type Wiring = LocalInit<S>;
    type State = LocalState<S>;
    type Item<'a> = Local<'a, S>;
    const DECL: ParamDecl = ParamDecl {
        role: "local",
        kind: "",
        shape: "",
    };
    fn init(w: LocalInit<S>, _cx: &mut InitCx) -> Result<LocalState<S>, String> {
        Ok(LocalState { v: (w.0)(), init: w.0 })
    }
    fn fetch<'a>(st: &'a mut LocalState<S>, _cx: &'a CallCx<'_>) -> Option<Local<'a, S>> {
        Some(Local(&mut st.v))
    }
    fn reset(st: &mut LocalState<S>) {
        st.v = (st.init)();
    }
}

// Keyed reads

/// Read any key of a keyed state kind in the function body.
pub struct Lookup<'a, T: StateKind> {
    pub fam: &'a Family<T>,
}
impl<T: StateKind> Lookup<'_, T> {
    pub fn get<R>(&self, k: &T::Key, f: impl FnOnce(&T) -> R) -> Option<R> {
        self.fam.get(k).and_then(|r| r.read(f).ok().flatten())
    }
    pub fn keys(&self) -> Vec<T::Key> {
        self.fam.keys()
    }
    /// Read all live keys at once.
    pub fn all<R>(&self, mut f: impl FnMut(&T::Key, &T) -> R) -> Vec<R> {
        let mut out = vec![];
        for k in self.fam.keys() {
            if let Some(r) = self.fam.get(&k)
                && let Ok(Some(v)) = r.read(|v| f(&k, v))
            {
                out.push(v);
            }
        }
        out
    }
}
impl<'x, T: StateKind> Param for Lookup<'x, T> {
    type Wiring = Family<T>;
    type State = Family<T>;
    type Item<'a> = Lookup<'a, T>;
    const DECL: ParamDecl = ParamDecl {
        role: "lookup",
        kind: T::NAME,
        shape: "state",
    };
    fn init(w: Family<T>, _cx: &mut InitCx) -> Result<Family<T>, String> {
        Ok(w)
    }
    fn fetch<'a>(st: &'a mut Family<T>, _cx: &'a CallCx<'_>) -> Option<Lookup<'a, T>> {
        Some(Lookup { fam: st })
    }
}

/// The actor's own key (for per-key actors that look things up by it).
pub struct MyKey<'a, K>(pub(crate) &'a K);
impl<K> Deref for MyKey<'_, K> {
    type Target = K;
    fn deref(&self) -> &K {
        self.0
    }
}
impl<'x, K: Send + 'static> Param for MyKey<'x, K> {
    type Wiring = K;
    type State = K;
    type Item<'a> = MyKey<'a, K>;
    const DECL: ParamDecl = ParamDecl {
        role: "key",
        kind: "",
        shape: "",
    };
    fn init(w: K, _cx: &mut InitCx) -> Result<K, String> {
        Ok(w)
    }
    fn fetch<'a>(st: &'a mut K, _cx: &'a CallCx<'_>) -> Option<MyKey<'a, K>> {
        Some(MyKey(st))
    }
}

/// Escape hatch: the actor's context (spawn children it owns, its id, the system).
pub struct Ctx<'a> {
    pub sys: &'a crate::system::System,
    pub actor: &'a crate::system::ActorRec,
    pub cause: Option<Cause>,
}
impl Ctx<'_> {
    /// A builder for a child owned by this actor (stops when this actor stops).
    pub fn child(&self, name: &str) -> super::build::ActorBuilder {
        self.sys.actor(name).scope(self.actor.own_scope)
    }
    /// A child owned by this actor's own owner scope (outlives this actor, not its module).
    pub fn sibling(&self, name: &str) -> super::build::ActorBuilder {
        self.sys.actor(name).scope(self.actor.scope)
    }
    /// Where this actor is told that one of its children gave up.
    pub fn child_failures(&self) -> Option<EventRef<crate::system::ChildFailed>> {
        self.sys.failures_of(self.actor.own_scope)
    }
}
impl Param for Ctx<'_> {
    type Wiring = ();
    type State = ();
    type Item<'a> = Ctx<'a>;
    const DECL: ParamDecl = ParamDecl {
        role: "ctx",
        kind: "",
        shape: "",
    };
    fn init(_: (), _cx: &mut InitCx) -> Result<(), String> {
        Ok(())
    }
    fn fetch<'a>(_: &'a mut (), cx: &'a CallCx<'_>) -> Option<Ctx<'a>> {
        Some(Ctx {
            sys: cx.sys,
            actor: cx.actor,
            cause: cx.cause,
        })
    }
}

/// A trigger that fires on every change of a state without carrying its value (for Shared
/// backings, whose values cannot be held; read it with `Dep`).
pub struct Changed<T: StateKind>(pub Meta, std::marker::PhantomData<T>);
pub struct ChangedTrig<T: StateKind> {
    r: StateRef<T>,
    l: Listener,
    cur: Option<Meta>,
}
impl<T: StateKind> Param for Changed<T> {
    type Wiring = StateRef<T>;
    type State = ChangedTrig<T>;
    type Item<'a> = Changed<T>;
    const DECL: ParamDecl = ParamDecl {
        role: "in",
        kind: T::NAME,
        shape: "state",
    };
    fn init(w: StateRef<T>, _cx: &mut InitCx) -> Result<ChangedTrig<T>, String> {
        let l = w.listener();
        Ok(ChangedTrig { r: w, l, cur: None })
    }
    fn fetch<'a>(st: &'a mut ChangedTrig<T>, _cx: &'a CallCx<'_>) -> Option<Changed<T>> {
        Some(Changed(st.cur.take()?, std::marker::PhantomData))
    }
}
impl<T: StateKind> Trigger for Changed<T> {
    type Event = Meta;
    type Pending = ();
    fn poll_event(st: &mut ChangedTrig<T>, cx: &mut Context<'_>) -> Poll<TriggerPoll<Meta>> {
        loop {
            if let Some(r) = st.r.core.gone_reason() {
                return Poll::Ready(TriggerPoll::Closed(r));
            }
            match st.l.poll_changed(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(()) => {
                    if let Some(m) = st.r.meta() {
                        return Poll::Ready(TriggerPoll::Event(m));
                    }
                }
            }
        }
    }
    fn stash(st: &mut ChangedTrig<T>, ev: Meta, _origin: u64) -> Option<Cause> {
        st.cur = Some(ev);
        Some(ev.cause.unwrap_or(Cause {
            origin: st.r.core.id,
            version: ev.version,
        }))
    }
    fn take_pending(_st: &mut ChangedTrig<T>) {}
    fn fail(_p: (), _why: CallError) {}
}
impl<T: StateKind, R: Output> Completes<R> for Changed<T> {
    type OutWiring = R::Wiring;
    type OutState = R::State;
    const OUT_DECL: Option<ParamDecl> = R::DECL;
    fn init_out(w: R::Wiring, cx: &mut InitCx) -> Result<R::State, String> {
        R::init(w, cx)
    }
    fn complete(_p: (), out: &R::State, r: R, cause: Option<Cause>) -> Outcome {
        r.deliver(out, cause)
    }
}
