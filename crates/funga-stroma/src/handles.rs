//! `Copy` slot handles (`StateSlot`, `Read`, `To`, `Emit`, `EventRead`),
//! ordered keyed family and monotonic log handles (`FamilyHandle`, `RangeWatch`, `LogSlot`, `LogRead`),
//! declared family windows and pattern handles (`WindowSpec`, `WindowHandle`, `GrantedInstancesHandle`),
//! `ActorRef`, `PluginHandle`, and `Face` / `FaceField` traits for typed cross-module wiring.
use crate::codec::{
    CallError, Codec, DecodeError, EventKind, IntoKey, Key, KeyType, Kind, Meta, Reader, RequestKind, ShapeTag,
    SnapshotBacking, SortEncode, StateData, StateKind, StateOut, StateShape, Status,
};
use crate::decl::{ExportDecl, NeedDecl};
#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
use crate::decl::{
    FAMILY_BOUND_EXCLUDED, FAMILY_BOUND_INCLUDED, FAMILY_BOUND_UNBOUNDED, FAMILY_RANGE_DESCENDING,
    FAMILY_RANGE_FROM_END, FAMILY_RANGE_KEYS_ONLY, FamilyRangeQuery,
};
use crate::params::{Asker, HandedOn, HandlerErr};
use crate::v2_wire::{RawKeyRange, RawWindowSpec, WINDOW_MODE_AROUND, WINDOW_MODE_HEAD, WINDOW_MODE_TAIL};
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
use funga_stroma_core::FamilyChanges;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

// Futures (`FamFut`, `SendFut`, `AskFut`)

/// Result type for awaited keyed-family value range queries.
pub type FamilyRangeResult<S> = Result<Vec<(<S as Kind>::Key, S)>, CallError>;

/// Future returned by every awaited read on [`FamilyRead`], [`FamilySlot`], [`LogRead`], and [`LogSlot`].
/// Never completes synchronously on poll #1 on any host, including native.
pub struct FamFut<T> {
    inner: Pin<Box<dyn Future<Output = T> + Send + 'static>>,
}

impl<T> Unpin for FamFut<T> {}

impl<T> FamFut<T> {
    pub(crate) fn from_boxed(inner: Pin<Box<dyn Future<Output = T> + Send + 'static>>) -> Self {
        Self { inner }
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn yield_once(f: impl FnOnce() -> T + Send + 'static) -> Self
    where
        T: 'static,
    {
        Self {
            inner: Box::pin(async move {
                imp::YieldOnce::new().await;
                f()
            }),
        }
    }
}

impl<T> Future for FamFut<T> {
    type Output = T;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        self.inner.as_mut().poll(cx)
    }
}

/// An attempt to send through a dynamic module binding. It may need a host
/// round trip to make the attempt. It never waits for space.
pub struct SendFut {
    pub(crate) inner: imp::SendFutInner,
}

impl Unpin for SendFut {}

impl Future for SendFut {
    type Output = Result<(), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
        self.inner.poll_inner(cx)
    }
}

// Handle internals

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub(crate) mod imp {
    use super::*;
    use funga_stroma_core::System;
    use funga_stroma_core::chan::event::EventChan;
    use funga_stroma_core::chan::request::Mailbox;
    use funga_stroma_core::coming::Member;
    use funga_stroma_core::erased::{Erased, ErasedEvent, ErasedReq, ErasedState};
    pub use funga_stroma_core::slot::{EventRef, FamilyHandleId, HandleId, ReqRef, SlotCore, StateRef};
    use std::sync::Arc;

    pub(crate) struct YieldOnce {
        yielded: bool,
    }

    impl YieldOnce {
        pub(crate) const fn new() -> Self {
            Self { yielded: false }
        }
    }

    impl Future for YieldOnce {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.yielded {
                Poll::Ready(())
            } else {
                self.yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    pub(crate) enum SendFutInner {
        Native(Pin<Box<dyn Future<Output = Result<(), CallError>> + Send + 'static>>),
    }

    impl SendFutInner {
        pub(crate) fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
            match self {
                SendFutInner::Native(f) => f.as_mut().poll(cx),
            }
        }
    }

    pub(crate) enum ResolvedState<S: StateKind> {
        Typed(StateRef<S>),
        Erased(Arc<SlotCore>, Arc<dyn ErasedState>),
    }

    impl<M: RequestKind> ResolvedReq<M> {
        fn core(&self) -> &Arc<SlotCore> {
            match self {
                ResolvedReq::Typed(r) => &r.core,
                ResolvedReq::Erased(c, _) => c,
            }
        }
    }

    impl<S: StateKind> ResolvedState<S> {
        pub(crate) fn core(&self) -> &Arc<SlotCore> {
            match self {
                ResolvedState::Typed(r) => &r.core,
                ResolvedState::Erased(c, _) => c,
            }
        }
        pub(crate) fn meta(&self) -> Option<Meta> {
            match self {
                ResolvedState::Typed(r) => r.meta(),
                ResolvedState::Erased(_, e) => e.meta(),
            }
        }
        pub(crate) fn notifier(&self) -> Arc<funga_stroma_core::notify::Notify> {
            match self {
                ResolvedState::Typed(r) => r.notifier(),
                ResolvedState::Erased(_, e) => e.notifier(),
            }
        }
    }

    pub(crate) enum ResolvedReq<M: RequestKind> {
        Typed(ReqRef<M>),
        Erased(Arc<SlotCore>, Arc<dyn ErasedReq>),
    }

    pub(crate) enum ResolvedEvent<E: EventKind> {
        Typed(EventRef<E>),
        Erased(Arc<SlotCore>, Arc<dyn ErasedEvent>),
    }

    pub(crate) fn resolve_state_any<S: StateKind>(id: HandleId) -> Result<(System, ResolvedState<S>), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_handle(id)?;
        resolve_state_core::<S>(sys, core)
    }

    pub(crate) fn resolve_state_follow<S: StateKind>(id: HandleId) -> Result<(System, ResolvedState<S>), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(id)?;
        resolve_state_core::<S>(sys, core)
    }

    fn resolve_state_core<S: StateKind>(
        sys: System,
        core: Arc<SlotCore>,
    ) -> Result<(System, ResolvedState<S>), CallError> {
        if let Some(sr) = StateRef::<S>::from_core(core.clone()) {
            return Ok((sys, ResolvedState::Typed(sr)));
        }
        if let Some(Erased::State(st)) = sys.erased(&core) {
            return Ok((sys, ResolvedState::Erased(core, st)));
        }
        Err(CallError::InvalidHandle)
    }

    pub(crate) fn resolve_req_follow<M: RequestKind + Codec>(
        id: HandleId,
    ) -> Result<(System, ResolvedReq<M>), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(id)?;
        resolve_request::<M>(sys, core)
    }

    fn resolve_request<M: RequestKind + Codec>(
        sys: System,
        core: Arc<SlotCore>,
    ) -> Result<(System, ResolvedReq<M>), CallError> {
        if let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<M, M::Reply>>>().cloned() {
            let rt = sys.rt.clone();
            return Ok((sys, ResolvedReq::Typed(ReqRef { core, mb, rt, from: 0 })));
        }
        if M::MOVED {
            return Err(CallError::Failed(format!(
                "{} carries moved fields and needs a typed native slot",
                M::NAME
            )));
        }
        if let Some(Erased::Req(req)) = sys.erased(&core) {
            return Ok((sys, ResolvedReq::Erased(core, req)));
        }
        Err(CallError::InvalidHandle)
    }

    /// A waited call made inside a handler marks the handler's run: a run
    /// that has asked something may no longer decline, since running it again would ask again.
    #[inline]
    pub(crate) fn note_waited_call(sys_key: u64) {
        funga_stroma_core::seam::with_current_txn(sys_key, |t| t.lock().note_waited_call());
    }

    /// A call or send of the running handler was answered `Full` by `target`.
    pub(crate) fn note_if_full(sys: &System, target: &Arc<SlotCore>, e: &CallError) {
        if matches!(e, CallError::Full) {
            funga_stroma_core::seam::with_current_txn(sys.sys_key(), |t| t.lock().note_answered_full(target));
        }
    }

    /// [`To::has_room`].
    pub(crate) fn has_room_req<M: RequestKind + Codec>(id: HandleId) -> bool {
        let Ok((sys, r)) = resolve_req_follow::<M>(id) else {
            return false;
        };
        let room: Option<Arc<dyn funga_stroma_core::chan::request::RoomWatch>> = match &r {
            ResolvedReq::Typed(tr) => Some(tr.mb.clone()),
            ResolvedReq::Erased(_, er) => er.room(),
        };
        let sender = match funga_stroma_core::seam::current_actor() {
            0 => funga_stroma_core::seam::current_txn(sys.sys_key()).map_or(0, |t| t.lock().actor_id),
            a => a,
        };
        room.is_some_and(|w| matches!(w.room_for(sender, 1), Ok(true)))
    }

    /// [`To::send_or_decline`]: send as [`To::try_send`] does; when the target is full, end the
    /// handler with a decline the group can park.
    pub(crate) fn send_or_decline_req<M: RequestKind + Codec>(id: HandleId, msg: M) -> Result<(), HandlerErr> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(id).map_err(HandlerErr::Call)?;
        send_or_decline_on_core::<M>(&sys, core, 0, msg, Some(id))
    }

    fn send_or_decline_on_core<M: RequestKind + Codec>(
        sys: &System,
        core: Arc<SlotCore>,
        family: u64,
        msg: M,
        fast_id: Option<HandleId>,
    ) -> Result<(), HandlerErr> {
        let (_, r) = resolve_request::<M>(sys.clone(), core.clone()).map_err(HandlerErr::Call)?;
        let room: Option<Arc<dyn funga_stroma_core::chan::request::RoomWatch>> = match &r {
            ResolvedReq::Typed(tr) => Some(tr.mb.clone()),
            ResolvedReq::Erased(_, er) => er.room(),
        };
        let from = HandlerSend::now(sys);
        if !from.behind_parked(&core, family) {
            let sent = match fast_id {
                Some(id) => match send_from_turn(id, msg) {
                    Ok(done) => done,
                    Err(msg) => send_on_core::<M>(sys, core.clone(), msg),
                },
                None => send_on_core::<M>(sys, core.clone(), msg),
            };
            match sent {
                Err(CallError::Full) => {}
                done => return done.map_err(HandlerErr::Call),
            }
        }
        Err(from.decline_core(sys, &core, family, room, false))
    }

    /// [`ToFamily::send_or_decline`]: live members use the shared core path; a member that is still
    /// being mounted declines and is woken when it appears or turns out not to come.
    pub(crate) fn send_or_decline_member<M: RequestKind + Codec>(
        id: FamilyHandleId,
        kb: Vec<u8>,
        msg: M,
    ) -> Result<(), HandlerErr> {
        let (sys, fam, member) = family_live_or_coming::<M>(id, &kb)?;
        match member {
            Member::Live(core) => send_or_decline_on_core::<M>(&sys, core, fam.id, msg, None),
            Member::Staged => {
                sys.record_decline_refused(format!(
                    "declining on `{}` would roll back its own put. Commit the row first or hand on",
                    fam.kind
                ));
                Err(HandlerErr::Call(CallError::Full))
            }
            Member::Mounting(_) => {
                let from = HandlerSend::now(&sys);
                let target_id = sys.lookup_ns(&fam.kind, &fam.ns, &kb).map_or(fam.id, |c| c.id);
                let room = sys.coming_room_watch(fam.kind.clone(), fam.ns.clone(), kb);
                Err(from.decline(
                    &sys,
                    target_id,
                    fam.id,
                    fam.kind.to_string(),
                    None,
                    None,
                    Some(room),
                    false,
                ))
            }
        }
    }

    /// Who sends from the handler that runs now, and in which transaction.
    struct HandlerSend {
        txn: Option<Arc<parking_lot::Mutex<funga_stroma_core::WriteTxn>>>,
        sender_id: u64,
    }

    impl HandlerSend {
        fn now(sys: &System) -> Self {
            let txn = funga_stroma_core::seam::current_txn(sys.sys_key());
            let sender_id = match funga_stroma_core::seam::current_actor() {
                0 => txn.as_ref().map_or(0, |t| t.lock().actor_id),
                caller => caller,
            };
            HandlerSend { txn, sender_id }
        }
        /// An earlier input of this group is parked on `core` (or its family): it goes first.
        fn behind_parked(&self, core: &SlotCore, family: u64) -> bool {
            self.txn.as_ref().is_some_and(|t| {
                let g = t.lock();
                g.is_declined_target(core.id) || (family != 0 && g.is_declined_target(family))
            })
        }
        fn decline_core(
            &self,
            sys: &System,
            core: &Arc<SlotCore>,
            family: u64,
            room: Option<Arc<dyn funga_stroma_core::chan::request::RoomWatch>>,
            handing: bool,
        ) -> HandlerErr {
            self.decline(
                sys,
                core.id,
                family,
                core.label(),
                *core.producer.lock(),
                Some(core),
                room,
                handing,
            )
        }
        /// Target is full (or still coming): the decline the group can park, or `Full` where declining cannot be.
        /// `handing`: for a request handed on, which is not a mistake where no decline was declared.
        #[allow(clippy::too_many_arguments)]
        fn decline(
            &self,
            sys: &System,
            target: u64,
            family: u64,
            label: String,
            consumer: Option<u64>,
            note_core: Option<&Arc<SlotCore>>,
            room: Option<Arc<dyn funga_stroma_core::chan::request::RoomWatch>>,
            handing: bool,
        ) -> HandlerErr {
            let Some(txn) = &self.txn else {
                return HandlerErr::Call(CallError::Full);
            };
            // Told of only if the handler goes on all the same, or its input is lost.
            if let Some(core) = note_core {
                txn.lock().note_answered_full(core);
            }
            let refused = |why: String| {
                if !handing {
                    sys.record_decline_refused(why);
                }
                HandlerErr::Call(CallError::Full)
            };
            if txn.lock().made_waited_call() {
                return refused(format!(
                    "a handler declined on `{label}` after a waited call in the same run; answered Full, \
                     since running it again would make the call again (decide in one handler, act in the next)"
                ));
            }
            let Some(room) = room else {
                return refused(format!(
                    "`{label}` cannot report room, so a handler cannot wait on it; answered Full"
                ));
            };
            let need = room.held_by(self.sender_id).saturating_add(1);
            HandlerErr::Declined(crate::params::Declined {
                target,
                family,
                label,
                need,
                consumer,
                handing,
                room,
            })
        }
    }

    fn answer_if_gone<R>(error: CallError, asker: Asker<R>) -> Result<HandedOn<R>, HandlerErr> {
        match (error, asker.on_gone) {
            (CallError::Gone(why), Some(fallback)) => {
                Ok(HandedOn(crate::params::Handed::Missing(asker.ask, why, fallback)))
            }
            (error, _) => Err(error.into()),
        }
    }

    /// [`To::hand_on`].
    pub(crate) fn hand_on_slot<M: RequestKind + Codec>(
        id: HandleId,
        msg: M,
        asker: Asker<M::Reply>,
    ) -> Result<HandedOn<M::Reply>, HandlerErr>
    where
        M::Reply: Codec,
    {
        if funga_stroma_core::seam::current_txn(id.sys).is_none() {
            return Err(HandlerErr::Text(
                "a request can only be handed on by its handler, while it runs".into(),
            ));
        }
        let (sys, r) = match resolve_req_follow::<M>(id) {
            Ok(v) => v,
            Err(e) => return answer_if_gone(e, asker),
        };
        let fam = {
            let core = r.core();
            sys.lookup_family_scoped(&core.kind, &core.family_ns)
                .map_or(0, |f| f.id)
        };
        hand_on::<M>(&sys, r, fam, msg, asker, true)
    }

    /// Runs a staged `hand_on` commit, or on rollback releases the reservation first and then
    /// settles/removes any unused transient placeholder.
    struct CommitOrSettle {
        commit: Option<funga_stroma_core::slot::TimedCommit>,
        sys: System,
        core: Arc<SlotCore>,
    }
    impl Drop for CommitOrSettle {
        fn drop(&mut self) {
            if let Some(c) = self.commit.take() {
                drop(c);
                self.sys.settle_unserved(&self.core);
            }
        }
    }

    fn verify_family_slot<M: RequestKind + Codec>(core: &SlotCore) -> Result<(), CallError> {
        if core.shape != "request" {
            return Err(CallError::Failed(format!(
                "{} is a {} slot, not request",
                core.kind, core.shape
            )));
        }
        core.check_or_set_shape_fp(M::KIND_FP)
            .map_err(|(e, i)| CallError::Failed(System::format_shape_fp_mismatch(&core.kind, e, i)))
    }

    /// Resolve a family member on the fast path (`fam.keys`), or check permissions and whether one
    /// is coming.
    fn family_live_or_coming<M: RequestKind + Codec>(
        id: FamilyHandleId,
        kb: &[u8],
    ) -> Result<(System, Arc<funga_stroma_core::system::FamilyIdx>, Member), CallError> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(id)?;
        let fast = if sys.children_leaving() == 0 {
            fam.keys.lock().get(kb).cloned()
        } else {
            None
        };
        if let Some(core) = fast
            && core.is_live_member()
        {
            verify_family_slot::<M>(&core)?;
            return Ok((sys, fam, Member::Live(core)));
        }
        let txn = funga_stroma_core::seam::current_txn(sys.sys_key());
        let staged = |f| txn.as_ref().is_some_and(|t| t.lock().has_staged_family_key(f, kb));
        let there = sys.lookup_live_ns(&fam.kind, &fam.ns, kb);
        sys.check_current_perm_at(&fam.kind, kb, there.as_deref(), "call")?;
        M::QUEUE.validate().map_err(CallError::Failed)?;
        sys.check_kind_shape_fp(&fam.kind, &fam.ns, M::KIND_FP)
            .map_err(CallError::Failed)?;
        sys.make_way(&fam.kind, &fam, kb, &staged);
        let core = sys.lookup_or_coming(&fam.kind, &fam.ns, kb, &staged)?;
        if let Member::Live(c) = &core {
            verify_family_slot::<M>(c)?;
        }
        Ok((sys, fam, core))
    }

    /// [`ToFamily::target`]: during setup, imports a scope-owned handle; outside setup, resolves a
    /// live member without creating a placeholder (`Full` if coming, `Gone` otherwise).
    pub(crate) fn target_member<M: RequestKind + Codec>(id: FamilyHandleId, key: M::Key) -> Result<To<M>, CallError>
    where
        M::Reply: Codec,
    {
        let kb = key.encode_key();
        let setup_scope = funga_stroma_core::seam::current_setup_scope();
        if setup_scope != 0 {
            let (sys, fam) = funga_stroma_core::system::resolve_family_handle(id)?;
            let core = sys
                .import_request_core_with::<M>(M::NAME, &fam.ns, key, setup_scope, false)
                .map_err(CallError::Failed)?;
            return Ok(To {
                id: sys.handle_id(&core),
                _t: PhantomData,
            });
        }
        let (sys, _, core) = family_live_or_coming::<M>(id, &kb)?;
        match core {
            Member::Live(c) => Ok(To {
                id: sys.handle_id(&c),
                _t: PhantomData,
            }),
            _ => Err(CallError::Full),
        }
    }

    /// [`ToFamily::try_send`]: fast path on a live member, `Full` if coming, `Gone` otherwise.
    pub(crate) fn try_send_member<M: RequestKind + Codec>(
        id: FamilyHandleId,
        kb: &[u8],
        msg: M,
    ) -> Result<(), CallError> {
        let (sys, _, core) = family_live_or_coming::<M>(id, kb)?;
        match core {
            Member::Live(c) => send_on_core::<M>(&sys, c, msg),
            _ => Err(CallError::Full),
        }
    }

    /// [`ToFamily::hand_on`].
    pub(crate) fn hand_on_member<M: RequestKind + Codec>(
        id: FamilyHandleId,
        key: M::Key,
        msg: M,
        asker: Asker<M::Reply>,
    ) -> Result<HandedOn<M::Reply>, HandlerErr>
    where
        M::Reply: Codec,
    {
        if funga_stroma_core::seam::current_txn(id.sys).is_none() {
            return Err(HandlerErr::Text(
                "a request can only be handed on by its handler, while it runs".into(),
            ));
        }
        let (sys, fam) = match funga_stroma_core::system::resolve_family_handle(id) {
            Ok(v) => v,
            Err(e) => return answer_if_gone(e, asker),
        };
        let kb = key.encode_key();
        let there = sys.lookup_ns(&fam.kind, &fam.ns, &kb);
        let txn = funga_stroma_core::seam::current_txn(sys.sys_key());
        let staged = |f| txn.as_ref().is_some_and(|t| t.lock().has_staged_family_key(f, &kb));
        // First whether the handler may ask at all: whether there is such a member is an answer too.
        sys.check_current_perm_at(&fam.kind, &kb, there.as_deref(), "call")?;
        sys.make_way(&fam.kind, &fam, &kb, &staged);
        let live = fam.keys.lock().get(&kb).cloned().filter(|c| !c.is_unserved());
        let core = if let Some(c) = live {
            verify_family_slot::<M>(&c)?;
            c
        } else {
            // Asked before the transient placeholder is made, which would otherwise leak on unknown keys.
            if let Err(e) = may_hand_on(&sys, &fam.kind, fam.id, &kb, &|| {
                sys.lookup_ns(&fam.kind, &fam.ns, &kb).is_some_and(|c| !c.is_unserved())
            }) {
                return answer_if_gone(e, asker);
            }
            sys.import_request_core_with::<M>(M::NAME, &fam.ns, key, sys.root, true)
                .map_err(CallError::Failed)?
        };
        let res = match resolve_request::<M>(sys.clone(), core.clone()) {
            Ok((_, r)) => hand_on::<M>(&sys, r, fam.id, msg, asker, false),
            Err(e) => answer_if_gone(e, asker),
        };
        // A missing member with a fallback returns Ok without reserving a mailbox.
        if !matches!(res, Ok(HandedOn(crate::params::Handed::On(..)))) {
            sys.settle_unserved(&core);
        }
        res
    }

    fn may_hand_on(sys: &System, kind: &str, fam: u64, key: &[u8], served: &dyn Fn() -> bool) -> Result<(), CallError> {
        let txn = funga_stroma_core::seam::current_txn(sys.sys_key());
        sys.may_hand_on(kind, fam, key, served, &|f| {
            txn.as_ref().is_some_and(|t| t.lock().has_staged_family_key(f, key))
        })
    }

    /// Stage `msg` for the target, in the handler's transaction, together with a place for the asker's reply.
    /// The loop that runs the handler puts the reply there if the handler returns what this returns.
    fn hand_on<M: RequestKind + Codec>(
        sys: &System,
        r: ResolvedReq<M>,
        fam: u64,
        msg: M,
        asker: Asker<M::Reply>,
        may_decline: bool,
    ) -> Result<HandedOn<M::Reply>, HandlerErr>
    where
        M::Reply: Codec,
    {
        let core = r.core().clone();
        let from = HandlerSend::now(sys);
        let Some(txn) = &from.txn else {
            return Err(HandlerErr::Text(
                "a request can only be handed on by its handler, while it runs".into(),
            ));
        };
        sys.check_current_perm_slot(&core, "call")?;
        if let Some(e) = sys.call_target_error(&core, funga_stroma_core::seam::current_actor()) {
            return answer_if_gone(e, asker);
        }
        if let Err(e) = may_hand_on(sys, &core.kind, fam, &core.key, &|| !core.is_unserved()) {
            return answer_if_gone(e, asker);
        }
        refuse_circle(&core, &asker)?;

        let cell = Arc::new(funga_stroma_core::chan::request::HandingCell::<M::Reply>::new(None));
        let room: Option<Arc<dyn funga_stroma_core::chan::request::RoomWatch>> = match &r {
            ResolvedReq::Typed(tr) => Some(tr.mb.clone()),
            ResolvedReq::Erased(_, er) => er.room(),
        };
        let staged = if from.behind_parked(&core, 0) {
            Err(CallError::Full)
        } else {
            match r {
                ResolvedReq::Typed(tr) => {
                    ReqRef::<M>::reserve_hand_on(&core, &tr.mb, from.sender_id, msg, cell.clone())
                }
                ResolvedReq::Erased(core, er) => {
                    let cell = cell.clone();
                    // The member answers in bytes.
                    let take = move || {
                        let h = cell.lock().take()?;
                        let reply = h.reply.map(|tx| {
                            tx.through(move |b: funga_stroma_core::Bytes| {
                                <M::Reply as Codec>::from_bytes(&b).map_err(|e| {
                                    core.record_decode_failure(&e.0);
                                    CallError::Decode(e.0)
                                })
                            })
                        });
                        Some(funga_stroma_core::chan::request::Handing {
                            reply,
                            passed: h.passed,
                        })
                    };
                    er.reserve_hand_on(
                        from.sender_id,
                        funga_stroma_core::Bytes::new(msg.to_bytes()),
                        Box::new(take),
                    )
                }
            }
        };
        match staged {
            Ok(commit) => {
                let commit: funga_stroma_core::slot::TimedCommit =
                    if core.placeholder.load(std::sync::atomic::Ordering::Acquire) {
                        let mut wrap = CommitOrSettle {
                            commit: Some(commit),
                            sys: sys.clone(),
                            core: core.clone(),
                        };
                        Box::new(move |rt| match wrap.commit.take() {
                            Some(c) => c(rt),
                            None => Ok(()),
                        })
                    } else {
                        commit
                    };
                txn.lock().stage_send_at(core, from.sender_id, 0, commit);
                Ok(HandedOn(crate::params::Handed::On(cell, asker.ask, asker.on_gone)))
            }
            Err(CallError::Full) if may_decline => Err(from.decline_core(sys, &core, 0, room, true)),
            Err(e) => answer_if_gone(e, asker),
        }
    }

    /// A request never comes to the same slot twice, nor to the actor that waits for its answer (which takes
    /// nothing while it waits): both would leave its asker waiting for ever.
    fn refuse_circle<R>(core: &SlotCore, asker: &Asker<R>) -> Result<(), CallError> {
        let steps = || asker.ask.passed.iter().flat_map(|p| p.steps());
        let first = asker
            .ask
            .passed
            .as_ref()
            .map_or(asker.sender_actor, |p| p.first().sender_actor);
        let why = if asker.ask.slot == core.id || steps().any(|s| s.slot == core.id) {
            "it has been there before"
        } else if asker.ask.watch.is_some() && asker.is_wanted() && first != 0 && *core.producer.lock() == Some(first) {
            "it is served by the actor that waits for this answer"
        } else if steps().count().saturating_add(1) >= funga_stroma_core::chan::request::MAX_HANDED_ON {
            "it has been handed on too often"
        } else {
            return Ok(());
        };
        let mut way: Vec<&str> = steps().map(|s| &*s.kind).collect();
        way.reverse();
        way.extend([asker.kind, &*core.kind]);
        Err(CallError::Failed(format!(
            "a request is not handed on to `{}`: {why} (its way: {}). Answer it here",
            core.label(),
            way.join(" -> ")
        )))
    }

    /// One-way send from inside a native handler to a target its actor has already resolved.
    /// Same checks, reservation caps, and commit-at-handler-end as the ordinary path, without
    /// resolving the handle again. `Err(msg)` hands the message back for the ordinary path (no
    /// turn bound, target not resolvable or not live, erased mailbox, or no transaction).
    pub(crate) fn send_from_turn<M: RequestKind + Codec>(id: HandleId, msg: M) -> Result<Result<(), CallError>, M> {
        let mut msg = Some(msg);
        let done = funga_stroma_core::turn::with_current(id.sys, |turn| {
            if turn.sys().has_gated_scopes.load(std::sync::atomic::Ordering::Relaxed) {
                return None;
            }
            turn.with_target(id.slot, |core| {
                let mb = core.chan.downcast_ref::<Arc<Mailbox<M, M::Reply>>>()?;
                funga_stroma_core::seam::with_current_txn(turn.sys_key(), |txn_lock| {
                    let caller = funga_stroma_core::seam::current_actor();
                    let sender_id = if caller != 0 { caller } else { txn_lock.lock().actor_id };
                    let m = msg.take()?;
                    Some(match ReqRef::<M>::reserve_tell_on(mb, sender_id, 0, m) {
                        Ok(commit) => {
                            txn_lock.lock().stage_send_at(core.clone(), sender_id, 0, commit);
                            Ok(())
                        }
                        Err(e) => {
                            if matches!(e, CallError::Full) {
                                txn_lock.lock().note_answered_full(core);
                            }
                            Err(e)
                        }
                    })
                })
                .flatten()
            })
            .flatten()
        })
        .flatten();
        match (done, msg) {
            (Some(r), _) => Ok(r),
            (None, Some(m)) => Err(m),
            (None, None) => Ok(Err(CallError::InvalidHandle)),
        }
    }

    pub(crate) fn task_only() -> Result<(), CallError> {
        use funga_stroma_core::seam::{current_sys, current_txn};
        if current_txn(current_sys()).is_some() {
            return Err(CallError::Failed(
                "a handler cannot wait for room: use try_send or send_or_decline for a message, ask for a request"
                    .into(),
            ));
        }
        Ok(())
    }

    pub(crate) enum Destination {
        Named(HandleId),
        Family(FamilyHandleId, Vec<u8>),
    }

    // Resolve exactly once per wait. A replacement with the same name must not
    // inherit a pending admission or an answer owed by the previous generation.
    pub(super) async fn task_target<M: RequestKind + Codec>(
        target: Destination,
    ) -> Result<(System, ResolvedReq<M>), CallError> {
        task_only()?;
        let (sys, r) = match target {
            Destination::Named(id) => resolve_req_follow::<M>(id)?,
            Destination::Family(fid, kb) => {
                let (sys, fam) = funga_stroma_core::system::resolve_family_handle(fid)?;
                M::QUEUE.validate().map_err(CallError::Failed)?;
                sys.check_kind_shape_fp(&fam.kind, &fam.ns, M::KIND_FP)
                    .map_err(CallError::Failed)?;
                let there = sys.lookup_live_ns(&fam.kind, &fam.ns, &kb);
                sys.check_current_perm_at(&fam.kind, &kb, there.as_deref(), "call")?;
                sys.make_way(&fam.kind, &fam, &kb, &|_| false);
                let core = sys.wait_for_family_member(&fam.kind, &fam.ns, &kb, None).await?;
                verify_family_slot::<M>(&core)?;
                resolve_request::<M>(sys, core)?
            }
        };
        let core = r.core();
        sys.check_current_perm_slot(core, "call")?;
        if let Some(e) = sys.call_target_error(core, funga_stroma_core::seam::current_actor()) {
            return Err(e);
        }
        Ok((sys, r))
    }

    pub(crate) async fn send_wait<M: RequestKind + Codec>(target: Destination, msg: M) -> Result<(), CallError> {
        let (sys, r) = task_target::<M>(target).await?;
        match r {
            ResolvedReq::Typed(tr) => tr.tell_wait(msg).await,
            ResolvedReq::Erased(_, er) => {
                er.send_wait(funga_stroma_core::Bytes::new(msg.to_bytes()), false, sys.rt.clone())
                    .await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn start_ask<M: RequestKind + Codec>(
        target: Destination,
        msg: M,
    ) -> Result<AskFut<M::Reply>, CallError>
    where
        M::Reply: Codec,
    {
        let (sys, r) = task_target::<M>(target).await?;
        let inner = match r {
            ResolvedReq::Typed(tr) => {
                let rx = tr.start_ask(msg).await?;
                let guard = funga_stroma_core::slot::SlotCallGuard::begin(tr.core, sys.rt.now().0);
                AskFutInner::Typed(rx, Some(guard))
            }
            ResolvedReq::Erased(core, er) => {
                let rx = er
                    .send_wait(funga_stroma_core::Bytes::new(msg.to_bytes()), true, sys.rt.clone())
                    .await?
                    .ok_or(CallError::NoReply)?;
                AskFutInner::Pending(Box::pin(async move {
                    let bytes = rx.await?;
                    M::Reply::from_bytes(&bytes).map_err(|e| {
                        core.record_decode_failure(&e.0);
                        CallError::Decode(e.0)
                    })
                }))
            }
        };
        Ok(AskFut { inner })
    }

    pub(crate) fn reserve_or_tell_req<M: RequestKind + Codec>(id: HandleId, msg: M) -> Result<(), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(id)?;
        send_on_core::<M>(&sys, core, msg)
    }

    fn send_on_core<M: RequestKind + Codec>(sys: &System, core: Arc<SlotCore>, msg: M) -> Result<(), CallError> {
        let (_, r) = resolve_request::<M>(sys.clone(), core)?;
        let caller = funga_stroma_core::seam::current_actor();
        let core = r.core();
        sys.check_current_perm_slot(core, "call")?;
        if let Some(e) = sys.call_target_error(core, caller) {
            return Err(e);
        }
        let txn = funga_stroma_core::seam::current_txn(sys.sys_key());
        match (r, txn) {
            (ResolvedReq::Typed(tr), Some(txn_arc)) => {
                let sender_id = if caller != 0 { caller } else { txn_arc.lock().actor_id };
                let commit_fn = tr.reserve_tell(sender_id, msg).inspect_err(|e| {
                    if matches!(e, CallError::Full) {
                        txn_arc.lock().note_answered_full(&tr.core);
                    }
                })?;
                txn_arc.lock().stage_send(tr.core.label(), sender_id, 0, commit_fn);
                Ok(())
            }
            (ResolvedReq::Typed(tr), None) => tr.try_send(msg),
            (ResolvedReq::Erased(core, er), Some(txn_arc)) => {
                let sender_id = if caller != 0 { caller } else { txn_arc.lock().actor_id };
                let staged = er
                    .reserve_send(
                        sender_id,
                        caller,
                        0,
                        funga_stroma_core::Bytes::new(msg.to_bytes()),
                        None,
                        None,
                        funga_stroma_core::account::cost::ENVELOPE,
                    )
                    .inspect_err(|e| {
                        if matches!(e, CallError::Full) {
                            txn_arc.lock().note_answered_full(&core);
                        }
                    })?;
                let sys2 = sys.clone();
                txn_arc.lock().stage_send(
                    core.label(),
                    sender_id,
                    0,
                    Box::new(move || staged.commit(sys2.rt.now())),
                );
                Ok(())
            }
            (ResolvedReq::Erased(_, er), None) => {
                let _ = er.send(
                    &msg.to_bytes(),
                    0,
                    false,
                    None,
                    None,
                    sys.rt.now(),
                    funga_stroma_core::account::cost::ENVELOPE,
                )?;
                Ok(())
            }
        }
    }

    /// Unified ask implementation shared by [`To::ask`], [`To::ask_timeout`], [`To::ask_timeout_still_do`],
    /// and their [`ToFamily`] counterparts.
    pub(crate) fn ask_on_core<M: RequestKind + Codec>(
        sys: &System,
        core: Arc<SlotCore>,
        msg: M,
        limit: Option<(Duration, bool)>,
    ) -> AskFut<M::Reply>
    where
        M::Reply: Codec,
    {
        let caller = funga_stroma_core::seam::current_actor();
        let ready_err = |e| AskFut {
            inner: AskFutInner::Ready(Some(Err(e))),
        };
        let r = match resolve_request::<M>(sys.clone(), core) {
            Ok((_, r)) => r,
            Err(e) => return ready_err(e),
        };
        if let Err(e) = sys.check_current_perm_slot(r.core(), "call") {
            return ready_err(e);
        }
        if let Some(e) = sys.call_target_error(r.core(), caller) {
            return ready_err(e);
        }
        match r {
            ResolvedReq::Typed(r) => {
                let t0 = sys.rt.now().0;
                let rx = match limit {
                    Some((_, false)) => r.call_limited(msg),
                    _ => r.call(msg),
                };
                match rx {
                    Ok(rx) => {
                        let guard = funga_stroma_core::slot::SlotCallGuard::begin(r.core.clone(), t0);
                        match limit {
                            None => AskFut {
                                inner: AskFutInner::Typed(rx, Some(guard)),
                            },
                            Some((deadline, _)) => {
                                let rt = sys.rt.clone();
                                AskFut {
                                    inner: AskFutInner::Pending(Box::pin(async move {
                                        let res = funga_stroma_core::chan::request::until(rx, rt.sleep(deadline))
                                            .await
                                            .unwrap_or(Err(CallError::Deadline));
                                        guard.finish(rt.now().0, &res);
                                        res
                                    })),
                                }
                            }
                        }
                    }
                    Err(e) => {
                        note_if_full(sys, &r.core, &e);
                        let guard = funga_stroma_core::slot::SlotCallGuard::begin(r.core.clone(), t0);
                        let res: Result<M::Reply, CallError> = Err(e);
                        guard.finish(t0, &res);
                        AskFut {
                            inner: AskFutInner::Ready(Some(res)),
                        }
                    }
                }
            }
            ResolvedReq::Erased(core, er) => {
                let want = match limit {
                    Some((_, false)) => funga_stroma_core::erased::Want::AnswerInTime,
                    _ => funga_stroma_core::erased::Want::Answer,
                };
                match er.send_for(
                    &msg.to_bytes(),
                    0,
                    want,
                    None,
                    None,
                    sys.rt.now(),
                    funga_stroma_core::account::cost::ENVELOPE,
                ) {
                    Ok(Some(rx)) => {
                        let rt = sys.rt.clone();
                        AskFut {
                            inner: AskFutInner::Pending(Box::pin(async move {
                                let got = match limit {
                                    None => Some(rx.await),
                                    Some((deadline, _)) => {
                                        funga_stroma_core::chan::request::until(rx, rt.sleep(deadline)).await
                                    }
                                };
                                match got {
                                    Some(Ok(bytes)) => M::Reply::from_bytes(&bytes).map_err(|e| {
                                        core.record_decode_failure(&e.0);
                                        CallError::Decode(e.0)
                                    }),
                                    Some(Err(e)) => Err(e),
                                    None => {
                                        core.call_stats
                                            .timed_out
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        core.call_stats
                                            .failed
                                            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                                        Err(CallError::Deadline)
                                    }
                                }
                            })),
                        }
                    }
                    Ok(None) => ready_err(CallError::NoReply),
                    Err(e) => {
                        note_if_full(sys, &core, &e);
                        ready_err(e)
                    }
                }
            }
        }
    }

    pub(crate) fn ask_slot<M: RequestKind + Codec>(
        id: HandleId,
        msg: M,
        limit: Option<(Duration, bool)>,
    ) -> AskFut<M::Reply>
    where
        M::Reply: Codec,
    {
        note_waited_call(id.sys);
        match funga_stroma_core::system::resolve_follow_handle(id) {
            Ok((sys, core)) => ask_on_core::<M>(&sys, core, msg, limit),
            Err(e) => AskFut {
                inner: AskFutInner::Ready(Some(Err(e))),
            },
        }
    }

    pub(crate) fn ask_member<M: RequestKind + Codec>(
        id: FamilyHandleId,
        kb: Vec<u8>,
        msg: M,
        limit: Option<(Duration, bool)>,
    ) -> AskFut<M::Reply>
    where
        M::Reply: Codec,
    {
        note_waited_call(id.sys);
        let ready_err = |e| AskFut {
            inner: AskFutInner::Ready(Some(Err(e))),
        };
        let (sys, fam, core) = match family_live_or_coming::<M>(id, &kb) {
            Ok(v) => v,
            Err(e) => return ready_err(e),
        };
        let row = match core {
            Member::Live(core) => return ask_on_core::<M>(&sys, core, msg, limit),
            Member::Mounting(row) => row,
            Member::Staged => return ready_err(CallError::Full),
        };
        // Coming: in a handler, answer `Full` at once (like a full mailbox); in a task, wait for
        // the member to mount (bounded by `deadline` when timed) before sending.
        if funga_stroma_core::seam::current_txn(sys.sys_key()).is_some() {
            return ready_err(CallError::Full);
        }
        AskFut {
            inner: AskFutInner::Pending(Box::pin(async move {
                let start = sys.rt.now();
                let core = match limit {
                    Some((deadline, _)) => {
                        let wait = std::pin::pin!(sys.wait_for_family_member(&fam.kind, &fam.ns, &kb, Some(row)));
                        match (funga_stroma_core::seam::Select2 {
                            a: wait,
                            b: sys.rt.sleep(deadline),
                        })
                        .await
                        {
                            funga_stroma_core::seam::Either::Left(res) => res?,
                            funga_stroma_core::seam::Either::Right(()) => return Err(CallError::Deadline),
                        }
                    }
                    None => sys.wait_for_family_member(&fam.kind, &fam.ns, &kb, Some(row)).await?,
                };
                verify_family_slot::<M>(&core)?;
                let rem = limit.map(|(d, still_do)| (d.saturating_sub(sys.rt.now().since(start)), still_do));
                ask_on_core::<M>(&sys, core, msg, rem).await
            })),
        }
    }

    pub(crate) fn resolve_event_any<E: EventKind>(id: HandleId) -> Result<(System, ResolvedEvent<E>), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_handle(id)?;
        resolve_event_core::<E>(sys, core)
    }

    pub(crate) fn resolve_event_follow<E: EventKind>(id: HandleId) -> Result<(System, ResolvedEvent<E>), CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(id)?;
        resolve_event_core::<E>(sys, core)
    }

    fn resolve_event_core<E: EventKind>(
        sys: System,
        core: Arc<SlotCore>,
    ) -> Result<(System, ResolvedEvent<E>), CallError> {
        if let Some(chan) = core.chan.downcast_ref::<Arc<EventChan<E>>>().cloned() {
            return Ok((sys, ResolvedEvent::Typed(EventRef { core, chan })));
        }
        if let Some(Erased::Event(ev)) = sys.erased(&core) {
            return Ok((sys, ResolvedEvent::Erased(core, ev)));
        }
        Err(CallError::InvalidHandle)
    }

    pub(crate) fn effective_import_status(sys: &System, core: &SlotCore) -> Status {
        let st = core.status();
        if matches!(st, Status::Empty)
            && core.family_ns.is_empty()
            && sys.has_foreign_private_slot(
                &core.kind,
                core.shape,
                &core.key,
                funga_stroma_core::seam::current_actor(),
            )
        {
            return Status::Failed(format!("private slot `{}` cannot be imported externally", core.kind));
        }
        st
    }

    pub struct AskFut<R: Send + 'static> {
        pub(crate) inner: AskFutInner<R>,
    }

    pub(crate) enum AskFutInner<R: Send + 'static> {
        Ready(Option<Result<R, CallError>>),
        Typed(
            funga_stroma_core::chan::request::ReplyRx<R>,
            Option<funga_stroma_core::slot::SlotCallGuard>,
        ),
        Pending(Pin<Box<dyn Future<Output = Result<R, CallError>> + Send + 'static>>),
    }

    impl<R: Send + 'static> Unpin for AskFut<R> {}

    impl<R: Send + 'static> Future for AskFut<R> {
        type Output = Result<R, CallError>;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match &mut self.inner {
                AskFutInner::Ready(opt) => Poll::Ready(
                    opt.take()
                        .unwrap_or_else(|| Err(CallError::Failed("AskFut polled after completion".into()))),
                ),
                AskFutInner::Typed(rx, guard) => match Pin::new(rx).poll(cx) {
                    Poll::Ready(res) => {
                        if let Some(g) = guard.take() {
                            g.finish_now(&res);
                        }
                        Poll::Ready(res)
                    }
                    Poll::Pending => Poll::Pending,
                },
                AskFutInner::Pending(fut) => fut.as_mut().poll(cx),
            }
        }
    }
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
pub(crate) mod imp {
    use super::*;

    pub(crate) enum SendFutInner {
        Guest(crate::guest_rt::GuestSendFut),
        Moved,
    }

    impl SendFutInner {
        pub(crate) fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
            match self {
                SendFutInner::Guest(f) => Pin::new(f).poll(cx),
                SendFutInner::Moved => Poll::Ready(Err(moved_error())),
            }
        }
    }

    pub(crate) fn moved_error() -> CallError {
        CallError::Failed("moved fields can only travel between typed native handlers".into())
    }

    pub(crate) struct PlainAsk<R: Codec + Send + 'static> {
        pub(crate) target: crate::guest_rt::GuestAskTarget,
        pub(crate) msg: Option<Vec<u8>>,
        pub(crate) limit: Option<crate::v2_wire::CallLimit>,
        pub(crate) call_id: u64,
        pub(crate) _t: PhantomData<fn() -> R>,
    }

    impl<R: Codec + Send + 'static> PlainAsk<R> {
        fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Result<R, CallError>> {
            crate::guest_rt::poll_ask(&mut self.target, &mut self.msg, self.limit, &mut self.call_id, cx)
        }
    }

    pub(crate) fn guest_ask<M: RequestKind + Codec>(
        target: crate::guest_rt::GuestAskTarget,
        msg: M,
        limit: Option<(Duration, bool)>,
    ) -> AskFut<M::Reply>
    where
        M::Reply: Codec,
    {
        if M::MOVED {
            return AskFut {
                inner: AskFutInner::Ready(Some(Err(moved_error()))),
            };
        }
        let limit = limit.map(|(deadline, still_do)| {
            let ms = if deadline.is_zero() {
                0
            } else {
                let whole = deadline.as_millis();
                let rounded = if !deadline.subsec_nanos().is_multiple_of(1_000_000) {
                    whole.saturating_add(1)
                } else {
                    whole
                };
                rounded.min(u64::MAX as u128) as u64
            };
            crate::v2_wire::CallLimit { ms, still_do }
        });
        AskFut {
            inner: AskFutInner::Plain(PlainAsk {
                target,
                msg: Some(msg.to_bytes()),
                limit,
                call_id: 0,
                _t: PhantomData,
            }),
        }
    }

    impl<R: Codec + Send + 'static> Drop for PlainAsk<R> {
        fn drop(&mut self) {
            if self.call_id != 0 {
                crate::guest_rt::cancel_waiter(self.call_id);
            }
        }
    }

    pub(crate) enum AskFutInner<R: Codec + Send + 'static> {
        Ready(Option<Result<R, CallError>>),
        Plain(PlainAsk<R>),
        Boxed(Pin<Box<dyn Future<Output = Result<R, CallError>> + Send + 'static>>),
    }

    pub struct AskFut<R: Codec + Send + 'static> {
        pub(crate) inner: AskFutInner<R>,
    }

    impl<R: Codec + Send + 'static> Unpin for AskFut<R> {}

    impl<R: Codec + Send + 'static> Future for AskFut<R> {
        type Output = Result<R, CallError>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let me = self.get_mut();
            match &mut me.inner {
                AskFutInner::Ready(opt) => Poll::Ready(
                    opt.take()
                        .unwrap_or_else(|| Err(CallError::Failed("AskFut polled after completion".into()))),
                ),
                AskFutInner::Plain(a) => a.poll_inner(cx),
                AskFutInner::Boxed(f) => f.as_mut().poll(cx),
            }
        }
    }
}

pub use imp::AskFut;

// StateSlot<S> & Read<S>

/// `Copy` writable and readable handle to a host-owned state slot.
/// Returned by `s.state::<S>(key)` / `s.state_with::<S>(key, initial)`.
/// Hand out `slot.read_only()` in your plugin's `Face` to expose read-only access.
pub struct StateSlot<S: StateKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::HandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) raw: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> S>,
}

impl<S: StateKind> Copy for StateSlot<S> {}
impl<S: StateKind> Clone for StateSlot<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind> PartialEq for StateSlot<S> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw == other.raw && self.intern == other.intern
        }
    }
}
impl<S: StateKind> Eq for StateSlot<S> {}
impl<S: StateKind> std::hash::Hash for StateSlot<S> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<S: StateKind> std::fmt::Debug for StateSlot<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StateSlot<{}#{}>", S::NAME, self.slot_id())
    }
}

impl<S: StateKind> From<StateSlot<S>> for Read<S> {
    fn from(slot: StateSlot<S>) -> Self {
        slot.read_only()
    }
}

impl<S: StateKind> StateSlot<S> {
    /// Downgrade to a read-only handle to place in a plugin `Face`.
    pub fn read_only(self) -> Read<S> {
        Read {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            id: self.id,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            raw: self.raw,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            intern: self.intern,
            _t: PhantomData,
        }
    }

    pub fn key_bytes(self) -> Vec<u8> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            funga_stroma_core::system::resolve_handle(self.id)
                .map(|(_, core)| core.key.clone())
                .unwrap_or_default()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::intern_key_bytes(self.intern)
        }
    }

    pub fn slot_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.slot
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw
        }
    }

    pub fn status(self) -> Status {
        self.read_only().status()
    }

    pub fn meta(self) -> Option<Meta> {
        self.read_only().meta()
    }

    /// Publish a new state value directly into the host-owned slot.
    /// Enforces host single-writer ownership at write time and treats equal values as no-ops.
    pub fn publish(self, value: S) -> Result<(), CallError>
    where
        S: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, res) = imp::resolve_state_any::<S>(self.id)?;
            let core = res.core().clone();
            sys.check_state_writer(&core, funga_stroma_core::seam::current_actor())?;
            match &res {
                imp::ResolvedState::Typed(r) => sys.check_write(r, &value)?,
                imp::ResolvedState::Erased(..) => sys.check_state(Some(&core), &value)?,
            }
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                let mut txn = txn_arc.lock();
                match res {
                    imp::ResolvedState::Typed(r) => {
                        r.stage_into_txn(&sys, &mut txn, std::sync::Arc::new(value), None)?;
                    }
                    imp::ResolvedState::Erased(_, st) => {
                        sys.stage_state_erased(&mut txn, core, st, value.to_bytes(), None);
                    }
                }
                return Ok(());
            }
            let changed = match res {
                imp::ResolvedState::Typed(r) => {
                    r.publish_if_changed_checked(value, None, funga_stroma_core::kind::unchanged)?
                }
                imp::ResolvedState::Erased(_, st) => st
                    .publish_if_changed(&value.to_bytes(), None)
                    .map_err(|e| CallError::Decode(e.0))?,
            };
            if !changed {
                sys.record_noop_publish(&core);
            }
            if matches!(core.status(), Status::Empty | Status::Starting) {
                core.set_status(Status::Ready);
            }
            Ok(())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::publish_typed(self.raw, self.intern, &value)
        }
    }

    /// Atomically initialize this slot once if it is currently empty.
    /// Returns `Ok(true)` if initialized, `Ok(false)` if it already had a value (e.g. after swap/restart).
    pub fn init_once(self, init: impl FnOnce() -> S) -> Result<bool, CallError>
    where
        S: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, res) = imp::resolve_state_any::<S>(self.id)?;
            let core = res.core().clone();
            sys.check_state_init(&core)?;
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                if res.meta().is_some() {
                    return Ok(false);
                }
                if txn_arc.lock().has_staged_state(core.id) {
                    return Ok(false);
                }
                let value = init();
                sys.check_state(Some(&core), &value)?;
                let mut txn = txn_arc.lock();
                match res {
                    imp::ResolvedState::Typed(r) => {
                        r.stage_into_txn(&sys, &mut txn, std::sync::Arc::new(value), None)?;
                    }
                    imp::ResolvedState::Erased(_, st) => {
                        sys.stage_state_erased(&mut txn, core, st, value.to_bytes(), None);
                    }
                }
                return Ok(true);
            }
            let value = if res.meta().is_none() {
                let value = init();
                sys.check_state(Some(&core), &value)?;
                Some(value)
            } else {
                None
            };
            let inserted = match (res, value) {
                (_, None) => false,
                (imp::ResolvedState::Typed(r), Some(v)) => r.init_once_seed(|| v)?,
                (imp::ResolvedState::Erased(_, st), Some(v)) => {
                    if st.meta().is_some() {
                        false
                    } else {
                        st.init_once(&v.to_bytes()).map_err(|e| CallError::Decode(e.0))?
                    }
                }
            };
            if matches!(core.status(), Status::Empty | Status::Starting) {
                core.set_status(Status::Ready);
            }
            Ok(inserted)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::init_state_typed(self.raw, self.intern, init)
        }
    }

    /// Read the latest published value (cloned/decoded). Returns `None` while empty.
    pub fn get(self) -> Result<Option<S>, CallError>
    where
        S: Codec,
    {
        self.read_only().get()
    }

    /// Scoped read of the latest published value.
    pub fn read<R>(self, f: impl FnOnce(&S) -> R) -> Result<Option<R>, CallError>
    where
        S: Codec,
    {
        self.read_only().read(f)
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn resolve_any(self) -> Result<(funga_stroma_core::System, imp::ResolvedState<S>), CallError> {
        imp::resolve_state_any::<S>(self.id)
    }
}

/// `Copy` read-only handle to a host-owned state slot (e.g. `pub count: Read<Count>`).
pub struct Read<S: StateKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::HandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) raw: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> S>,
}

impl<S: StateKind> Copy for Read<S> {}
impl<S: StateKind> Clone for Read<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind> PartialEq for Read<S> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw == other.raw && self.intern == other.intern
        }
    }
}
impl<S: StateKind> Eq for Read<S> {}
impl<S: StateKind> std::hash::Hash for Read<S> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<S: StateKind> std::fmt::Debug for Read<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Read<{}#{}>", S::NAME, self.slot_id())
    }
}

/// Tells the owner of a state or a family from every other one before and after it, also if they have the same name: see
/// [`Read::owner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OwnerId(pub(crate) u64);

impl<S: StateKind> Read<S> {
    /// Who has this state now, or `None` while nobody has: for a plugin that keeps something about a state that is not its own.
    ///
    /// A handle follows the name of a state. If its owner is removed and one of that name is added, or a module is unloaded and
    /// loaded again, the handle goes on, but the state begins with its first value, and this is another. It stays the same while
    /// the state does: over a restart in place and a swap.
    ///
    /// A host plugin sees the owner from successful setup until removal begins. Use `WatchOwner` to follow changes.
    /// A module is told this only of what it owns itself, and `None` of all else.
    pub fn owner(self) -> Option<OwnerId> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            crate::owner::Source::State(self.id).owner()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::owns_state(self.raw, self.intern).then_some(OwnerId(0))
        }
    }

    pub fn key_bytes(self) -> Vec<u8> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            funga_stroma_core::system::resolve_follow_handle(self.id)
                .map(|(_, core)| core.key.clone())
                .unwrap_or_default()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::intern_key_bytes(self.intern)
        }
    }

    pub fn slot_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.slot
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw
        }
    }

    pub fn status(self) -> Status {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            match funga_stroma_core::system::resolve_follow_handle(self.id) {
                Ok((sys, core)) => imp::effective_import_status(&sys, &core),
                Err(CallError::Failed(r)) => Status::Failed(r),
                Err(CallError::Gone(r)) => Status::Gone(r),
                Err(_) => Status::Gone("invalid handle".into()),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::slot_status(self.raw, self.intern)
        }
    }

    pub fn meta(self) -> Option<Meta> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::resolve_state_follow::<S>(self.id).ok().and_then(|(_, r)| r.meta())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            None
        }
    }

    /// Read the latest published state value. Returns `Ok(None)` if not yet published, or `Err(CallError::Gone(_))` if stale.
    pub fn get(self) -> Result<Option<S>, CallError>
    where
        S: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, r) = imp::resolve_state_follow::<S>(self.id)?;
            sys.check_current_perm_slot(r.core(), "read")?;
            let core_id = r.core().id;
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                let txn = txn_arc.lock();
                if let Some(arc_v) = txn.staged_state_typed::<S>(core_id) {
                    return funga_stroma_core::kind::copy_of(&*arc_v)
                        .map(Some)
                        .map_err(|e| CallError::Decode(e.0));
                }
                if let Some(bytes) = txn.staged_state_bytes(core_id) {
                    return S::from_bytes(&bytes).map(Some).map_err(|e| CallError::Decode(e.0));
                }
            }
            match r {
                imp::ResolvedState::Typed(tr) => match tr.read(funga_stroma_core::kind::copy_of)? {
                    None => Ok(None),
                    Some(Ok(v)) => Ok(Some(v)),
                    Some(Err(e)) => Err(CallError::Decode(e.0)),
                },
                imp::ResolvedState::Erased(core, st) => {
                    if let Some(reason) = core.gone_reason() {
                        return Err(CallError::Gone(reason));
                    }
                    match st.latest() {
                        None => Ok(None),
                        Some((_, bytes)) => S::from_bytes(&bytes).map(Some).map_err(|e| {
                            core.record_decode_failure(&e.0);
                            CallError::Decode(e.0)
                        }),
                    }
                }
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::read_slot_typed(self.raw, self.intern)
        }
    }

    /// Scoped read of the latest published value.
    pub fn read<R>(self, f: impl FnOnce(&S) -> R) -> Result<Option<R>, CallError>
    where
        S: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, r) = imp::resolve_state_follow::<S>(self.id)?;
            sys.check_current_perm_slot(r.core(), "read")?;
            let core_id = r.core().id;
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                let staged = {
                    let txn = txn_arc.lock();
                    let typed = txn.staged_state_typed::<S>(core_id);
                    let bytes = if typed.is_none() {
                        txn.staged_state_bytes(core_id)
                    } else {
                        None
                    };
                    (typed, bytes)
                };
                if let Some(arc_v) = staged.0 {
                    return Ok(Some(f(&arc_v)));
                }
                if let Some(bytes) = staged.1 {
                    let v = S::from_bytes(&bytes).map_err(|e| CallError::Decode(e.0))?;
                    return Ok(Some(f(&v)));
                }
            }
            match r {
                imp::ResolvedState::Typed(tr) => tr.read(f),
                imp::ResolvedState::Erased(core, st) => {
                    if let Some(reason) = core.gone_reason() {
                        return Err(CallError::Gone(reason));
                    }
                    match st.latest() {
                        None => Ok(None),
                        Some((_, bytes)) => {
                            let v = S::from_bytes(&bytes).map_err(|e| {
                                core.record_decode_failure(&e.0);
                                CallError::Decode(e.0)
                            })?;
                            Ok(Some(f(&v)))
                        }
                    }
                }
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            match self.get()? {
                None => Ok(None),
                Some(v) => Ok(Some(f(&v))),
            }
        }
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn resolve_any(self) -> Result<(funga_stroma_core::System, imp::ResolvedState<S>), CallError> {
        imp::resolve_state_follow::<S>(self.id)
    }

    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub fn raw_handle(self) -> u64 {
        self.raw
    }
}

// To<M>

/// `Copy` handle to send messages or requests of type `M` (e.g. `To<Inc>`).
/// Sender identity is derived automatically from the currently running actor's context.
pub struct To<M: RequestKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::HandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) raw: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> M>,
}

impl<M: RequestKind> Copy for To<M> {}
impl<M: RequestKind> Clone for To<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M: RequestKind> PartialEq for To<M> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw == other.raw && self.intern == other.intern
        }
    }
}
impl<M: RequestKind> Eq for To<M> {}
impl<M: RequestKind> std::hash::Hash for To<M> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<M: RequestKind> std::fmt::Debug for To<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "To<{}#{}>", M::NAME, self.slot_id())
    }
}

impl<M: RequestKind> To<M> {
    pub fn key_bytes(self) -> Vec<u8> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            funga_stroma_core::system::resolve_follow_handle(self.id)
                .map(|(_, core)| core.key.clone())
                .unwrap_or_default()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::intern_key_bytes(self.intern)
        }
    }

    pub fn slot_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.slot
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw
        }
    }

    pub fn status(self) -> Status {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            match funga_stroma_core::system::resolve_follow_handle(self.id) {
                Ok((sys, core)) => imp::effective_import_status(&sys, &core),
                Err(CallError::Failed(r)) => Status::Failed(r),
                Err(CallError::Gone(r)) => Status::Gone(r),
                Err(_) => Status::Gone("invalid handle".into()),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::slot_status(self.raw, self.intern)
        }
    }

    /// Configured size and staged sender and total shares for the current target.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn queue_limits(self) -> Result<crate::QueueLimits, CallError> {
        let (sys, core) = funga_stroma_core::system::resolve_follow_handle(self.id)?;
        sys.check_current_perm_slot(&core, "call")?;
        core.queue_limits().ok_or(CallError::InvalidHandle)
    }

    /// Take a place now or return the refusal immediately. A handler enqueues at commit.
    /// `Full` is temporary. `TooLarge` means the message cannot fit even in an empty queue.
    /// Removal after a reservation can still prevent delivery.
    ///
    /// On WASM, consumes one pre-reserved active-turn send place on a declared target
    /// (`To<M>` handler parameter or `s.declare_send_target(actor, &to)` at setup), returning
    /// `Err(CallError::Full)` immediately when places are exhausted and `RefusalReason::UndeclaredSendTarget`
    /// if the target was not declared at setup. On native, takes its place at the send under the per-sender and total reservation shares.
    pub fn try_send(self, msg: M) -> Result<(), CallError>
    where
        M: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let msg = match imp::send_from_turn(self.id, msg) {
                Ok(done) => return done,
                Err(msg) => msg,
            };
            imp::reserve_or_tell_req::<M>(self.id, msg)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if M::MOVED {
                return Err(imp::moved_error());
            }
            crate::guest_rt::tell_typed(self.raw, self.intern, &msg)
        }
    }

    /// Send from a handler, or decline the handler's input while this target is full.
    /// On `Full` the handler ends with [`HandlerErr::Declined`]: return it
    /// with `?`. A group that declared this target for the handler (`.declines_on(&target)`) then
    /// rolls the handler back, keeps its input first in its queue and offers it again when the
    /// target has room. Every other refusal is an ordinary error. A run that made a waited call
    /// (an `ask`) first is answered `Full` instead: run again, it would ask again. In a module
    /// (WASM guest) this is [`To::try_send`] with the error wrapped: guests cannot decline yet.
    pub fn send_or_decline(self, msg: M) -> Result<(), HandlerErr>
    where
        M: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::send_or_decline_req::<M>(self.id, msg)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.try_send(msg).map_err(HandlerErr::Call)
        }
    }

    /// Hand the request being handled on to this slot, and with it the duty to answer
    /// ([`In::into_parts`](crate::In::into_parts)): return what this returns, and the asker gets the answer of whoever serves this slot,
    /// or the error it ends with. The handler is free as soon as it returns.
    ///
    /// It takes effect with everything else the handler did, or not at all. The grant checked and the sender the
    /// other one sees are this handler's, as with any send; [`crate::Ctx::try_asker_module_name`] names the first asker.
    /// Errors: `Gone` if nobody serves the slot and nobody is on the way (a module that restarts, or was reclaimed and will be
    /// started again when there is room, is; the asker's own limit covers how long), `Full` if it has no room (the handler
    /// declines instead if it said `.declines_on(&target)`), `Failed` for a request that would go in a circle.
    /// In a module (WASM guest) it is always an error: guests cannot hand on yet.
    pub fn hand_on(self, msg: M, asker: Asker<M::Reply>) -> Result<HandedOn<M::Reply>, HandlerErr>
    where
        M: Codec,
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::hand_on_slot::<M>(self.id, msg, asker)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = (msg, asker);
            Err(HandlerErr::Text(
                "a module cannot hand a request on yet: ask the member and answer with what it says, or put this handler in a native plugin".into(),
            ))
        }
    }

    /// An advisory check of the queue and reservation shares. It reserves nothing and
    /// does not check a payload. A competing sender can take the place immediately.
    /// Use [`Self::start_ask`] in a task to wait and submit a request in one operation.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn has_room(self) -> bool
    where
        M: Codec,
    {
        imp::has_room_req::<M>(self.id)
    }

    /// In a native task, wait for space, then enqueue. Cancel before admission by dropping
    /// the future. Removal wakes waiters with `Gone`. Success does not mean the handler ran.
    /// Handlers and guest code must use [`Self::try_send`] or [`Self::send_or_decline`].
    pub async fn send(self, msg: M) -> Result<(), CallError>
    where
        M: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::send_wait(imp::Destination::Named(self.id), msg).await
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = msg;
            Err(CallError::Failed(
                "a module cannot wait for room: use try_send or try_send_dynamic".into(),
            ))
        }
    }

    /// In a native task, wait for space and enqueue a request. The returned future
    /// waits for the answer separately. Dropping it does not undo admission.
    /// Handlers and guests use [`Self::ask`], which can return `Full`.
    pub async fn start_ask(self, msg: M) -> Result<AskFut<M::Reply>, CallError>
    where
        M: Codec,
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::start_ask::<M>(imp::Destination::Named(self.id), msg).await
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = msg;
            Err(CallError::Failed("a module cannot wait for room: use ask".into()))
        }
    }

    /// Ask the host for immediate admission to a dynamically resolved target.
    /// In a guest this crosses the module boundary. Like [`Self::try_send`], it
    /// returns `Full` without waiting for capacity and a handler sends at commit.
    pub fn try_send_dynamic(self, msg: M) -> SendFut
    where
        M: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            SendFut {
                inner: imp::SendFutInner::Native(Box::pin(async move { self.try_send(msg) })),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if M::MOVED {
                return SendFut {
                    inner: imp::SendFutInner::Moved,
                };
            }
            crate::guest_rt::send_async_handle_guest(self.raw, self.intern, &msg)
        }
    }

    /// Start a request immediately and return its answer future. Admission can fail with
    /// `Full` or `TooLarge`. An ask goes out even if the calling handler later rolls back.
    pub fn ask(self, msg: M) -> AskFut<M::Reply>
    where
        M: Codec,
        M::Reply: Codec,
    {
        self.ask_with_limit(msg, None)
    }

    /// Send a request and await its reply until `deadline` is over, then get `Err(CallError::Deadline)`: too late,
    /// so not done. A request that still waits in a queue then, here or where it was handed on to, is
    /// taken out and never started; one that has been started goes on (its handler can look at
    /// [`crate::In::is_wanted`]). For what must happen all the same (close, stop, save), use
    /// [`Self::ask_timeout_still_do`]. Needs no `core/Now@1` clock grant on WASM.
    pub fn ask_timeout(self, msg: M, deadline: Duration) -> AskFut<M::Reply>
    where
        M: Codec,
        M::Reply: Codec,
    {
        self.ask_with_limit(msg, Some((deadline, false)))
    }

    /// As [`Self::ask_timeout`], but only the waiting ends at the limit: the request is still done when its turn
    /// comes. For work that ends or saves something, where the answer matters less than that it happens.
    pub fn ask_timeout_still_do(self, msg: M, deadline: Duration) -> AskFut<M::Reply>
    where
        M: Codec,
        M::Reply: Codec,
    {
        self.ask_with_limit(msg, Some((deadline, true)))
    }

    fn ask_with_limit(self, msg: M, limit: Option<(Duration, bool)>) -> AskFut<M::Reply>
    where
        M: Codec,
        M::Reply: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::ask_slot::<M>(self.id, msg, limit)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            imp::guest_ask::<M>(crate::guest_rt::ask_target::<M>(self.raw, self.intern), msg, limit)
        }
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn resolve_any(self) -> Result<(funga_stroma_core::System, imp::ResolvedReq<M>), CallError>
    where
        M: Codec,
    {
        imp::resolve_req_follow::<M>(self.id)
    }

    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub fn raw_handle(self) -> u64 {
        self.raw
    }
}

// Emit<E> & EventRead<E>

/// `Copy` handle to emit events on an event slot (e.g. `Emit<E>`).
pub struct Emit<E: EventKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::HandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) raw: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> E>,
}

impl<E: EventKind> Copy for Emit<E> {}
impl<E: EventKind> Clone for Emit<E> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<E: EventKind> PartialEq for Emit<E> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw == other.raw && self.intern == other.intern
        }
    }
}
impl<E: EventKind> Eq for Emit<E> {}
impl<E: EventKind> std::hash::Hash for Emit<E> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<E: EventKind> std::fmt::Debug for Emit<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Emit<{}#{}>", E::NAME, self.slot_id())
    }
}

impl<E: EventKind> From<Emit<E>> for EventRead<E> {
    fn from(e: Emit<E>) -> Self {
        e.read_only()
    }
}

impl<E: EventKind> Emit<E> {
    pub fn emit(self, ev: E) -> Result<(), CallError>
    where
        E: Codec,
    {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, r) = imp::resolve_event_any::<E>(self.id)?;
            let caller = funga_stroma_core::seam::current_actor();
            match r {
                imp::ResolvedEvent::Typed(tr) => {
                    if let Some(reason) = tr.core.gone_reason() {
                        return Err(CallError::Gone(reason));
                    }
                    if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                        let sender_id = if caller != 0 { caller } else { txn_arc.lock().actor_id };
                        let target = tr.core.label();
                        txn_arc.lock().stage_send(
                            target,
                            sender_id,
                            0,
                            Box::new(move || {
                                if let Some(reason) = tr.core.gone_reason() {
                                    return Err(CallError::Gone(reason));
                                }
                                tr.chan.emit(ev, None);
                                Ok(())
                            }),
                        );
                        return Ok(());
                    }
                    tr.chan.emit(ev, None);
                    Ok(())
                }
                imp::ResolvedEvent::Erased(core, ev_er) => {
                    if let Some(reason) = core.gone_reason() {
                        return Err(CallError::Gone(reason));
                    }
                    let payload = ev.to_bytes();
                    if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                        let sender_id = if caller != 0 { caller } else { txn_arc.lock().actor_id };
                        let target = core.label();
                        txn_arc.lock().stage_send(
                            target,
                            sender_id,
                            0,
                            Box::new(move || {
                                if let Some(reason) = core.gone_reason() {
                                    return Err(CallError::Gone(reason));
                                }
                                ev_er
                                    .emit(&payload, None)
                                    .map(|_| ())
                                    .map_err(|e| CallError::Decode(e.0))
                            }),
                        );
                        return Ok(());
                    }
                    ev_er.emit(&payload, None).map_err(|e| CallError::Decode(e.0))?;
                    Ok(())
                }
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::emit_typed(self.raw, self.intern, &ev)
        }
    }

    pub fn read_only(self) -> EventRead<E> {
        EventRead {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            id: self.id,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            raw: self.raw,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            intern: self.intern,
            _t: PhantomData,
        }
    }

    pub fn key_bytes(self) -> Vec<u8> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            funga_stroma_core::system::resolve_handle(self.id)
                .map(|(_, core)| core.key.clone())
                .unwrap_or_default()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::intern_key_bytes(self.intern)
        }
    }

    pub fn slot_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.slot
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw
        }
    }
}

/// Compact `Copy` subscribe-only handle to an event slot.
pub struct EventRead<E: EventKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::HandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) raw: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> E>,
}

impl<E: EventKind> Copy for EventRead<E> {}
impl<E: EventKind> Clone for EventRead<E> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<E: EventKind> PartialEq for EventRead<E> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw == other.raw && self.intern == other.intern
        }
    }
}
impl<E: EventKind> Eq for EventRead<E> {}
impl<E: EventKind> std::hash::Hash for EventRead<E> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<E: EventKind> std::fmt::Debug for EventRead<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EventRead<{}#{}>", E::NAME, self.slot_id())
    }
}

impl<E: EventKind> EventRead<E> {
    pub fn key_bytes(self) -> Vec<u8> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            funga_stroma_core::system::resolve_follow_handle(self.id)
                .map(|(_, core)| core.key.clone())
                .unwrap_or_default()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::intern_key_bytes(self.intern)
        }
    }

    pub fn slot_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.slot
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.raw
        }
    }

    pub fn status(self) -> Status {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            match funga_stroma_core::system::resolve_follow_handle(self.id) {
                Ok((sys, core)) => imp::effective_import_status(&sys, &core),
                Err(CallError::Failed(r)) => Status::Failed(r),
                Err(CallError::Gone(r)) => Status::Gone(r),
                Err(_) => Status::Gone("invalid handle".into()),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::slot_status(self.raw, self.intern)
        }
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn resolve_any(self) -> Result<(funga_stroma_core::System, imp::ResolvedEvent<E>), CallError> {
        imp::resolve_event_follow::<E>(self.id)
    }
}

// Ordered keyed family, FamilySlot, ToFamily, and Log

/// Alias for [`FamilyRead<S>`].
pub type FamilyHandle<S> = FamilyRead<S>;

/// Delta scan batch `(latest_seq, overflowed, changes)` returned by [`FamilyRead::changes_since`].
pub type FamilyDelta<S> = (u64, bool, Vec<(<S as crate::codec::Kind>::Key, Option<S>)>);

/// `Copy` read-only handle to a scoped or global ordered keyed family of state slots of kind `S`.
///
/// No mid-handler reads return synchronously on any host:
/// declare a [`crate::Window`] / [`crate::WindowDep`] input via `s.window_tail` / `s.window_head` / `s.window_around`
/// when the rows needed are known before the handler runs, or `.await` [`FamilyRead::get`],
/// [`FamilyRead::range_limited`], [`FamilyRead::keys_limited`], or [`FamilyRead::changes_since`] in an `async fn` handler.
pub struct FamilyRead<S: StateKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::FamilyHandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) fh: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> S>,
}

impl<S: StateKind> Copy for FamilyRead<S> {}
impl<S: StateKind> Clone for FamilyRead<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind> PartialEq for FamilyRead<S> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh == other.fh && self.intern == other.intern
        }
    }
}
impl<S: StateKind> Eq for FamilyRead<S> {}
impl<S: StateKind> std::hash::Hash for FamilyRead<S> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<S: StateKind> std::fmt::Debug for FamilyRead<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FamilyRead<{}#{}>", S::NAME, self.family_id())
    }
}

impl<S: StateKind> FamilyRead<S> {
    pub fn family_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.fam
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh
        }
    }

    /// Derive a strictly isolated child component/view key for `item_key` inside this family.
    pub fn child_key(self, item_key: &S::Key) -> Key {
        let item = Key::from_typed(item_key);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        let ns = funga_stroma_core::system::resolve_family_handle(self.id)
            .map(|(_, fam)| fam.ns.clone())
            .unwrap_or_default();
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        let ns = crate::guest_rt::intern_ns_bytes(self.intern);
        if ns.is_empty() {
            item
        } else {
            let scope_wire = ns.strip_prefix(&[0xFD]).unwrap_or(&ns);
            Key::from_wire_bytes(scope_wire).child(item.to_string())
        }
    }
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
fn encode_range_query<K: KeyType>(
    bounds: &impl RangeBounds<K>,
    limit: usize,
    reverse: bool,
    include_values: bool,
) -> FamilyRangeQuery {
    let (start_kind, start_sk) = match bounds.start_bound() {
        Bound::Unbounded => (FAMILY_BOUND_UNBOUNDED, Vec::new()),
        Bound::Included(k) => (FAMILY_BOUND_INCLUDED, k.encode_sort_key()),
        Bound::Excluded(k) => (FAMILY_BOUND_EXCLUDED, k.encode_sort_key()),
    };
    let (end_kind, end_sk) = match bounds.end_bound() {
        Bound::Unbounded => (FAMILY_BOUND_UNBOUNDED, Vec::new()),
        Bound::Included(k) => (FAMILY_BOUND_INCLUDED, k.encode_sort_key()),
        Bound::Excluded(k) => (FAMILY_BOUND_EXCLUDED, k.encode_sort_key()),
    };
    let mut flags = 0u32;
    if reverse {
        flags |= FAMILY_RANGE_FROM_END | FAMILY_RANGE_DESCENDING;
    }
    if !include_values {
        flags |= FAMILY_RANGE_KEYS_ONLY;
    }
    FamilyRangeQuery {
        start_kind,
        start_sk,
        end_kind,
        end_sk,
        limit: limit.min(u32::MAX as usize) as u32,
        flags,
    }
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
fn clone_bounds<K: Clone>(bounds: &impl RangeBounds<K>) -> (Bound<K>, Bound<K>) {
    (bounds.start_bound().cloned(), bounds.end_bound().cloned())
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl<S: StateKind + Codec> FamilyRead<S> {
    pub(crate) fn sync_try_len_internal(self) -> Result<usize, CallError> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        sys.check_current_perm_family(&fam, "read")?;
        if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
            let txn = txn_arc.lock();
            Ok(sys.family_len(&fam, Some(&txn)))
        } else {
            Ok(sys.family_len(&fam, None))
        }
    }

    pub(crate) fn sync_try_get_internal(self, k: &S::Key) -> Result<Option<S>, CallError> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        sys.check_current_perm_family(&fam, "read")?;
        if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
            let kb = k.encode_key();
            if let Some(staged) = txn_arc.lock().staged_family_get(fam.id, &kb) {
                return match staged {
                    None => Ok(None),
                    Some((bytes, _)) => S::from_bytes(&bytes).map(Some).map_err(|e| CallError::Decode(e.0)),
                };
            }
        }
        let _rg = sys.commit_read_guard();
        match sys.family_of_idx::<S>(fam).get_core(k) {
            Some(core) => {
                let rd = Read::<S> {
                    id: sys.handle_id(&core),
                    _t: PhantomData,
                };
                rd.get()
            }
            None => Ok(None),
        }
    }
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl<S: StateKind + Codec> FamilyRead<S>
where
    S::Key: Ord,
{
    pub(crate) fn sync_slot_handle_internal(self, key: &S::Key) -> Option<Read<S>> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id).ok()?;
        sys.check_current_perm_family(&fam, "read").ok()?;
        let core = sys.family_of_idx::<S>(fam).get_core(key)?;
        Some(Read {
            id: sys.handle_id(&core),
            _t: PhantomData,
        })
    }

    pub(crate) fn sync_try_keys_limited_internal<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
    ) -> Result<Vec<S::Key>, CallError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        sys.check_current_perm_family(&fam, "read")?;
        let staged_entries = funga_stroma_core::seam::current_txn(sys.sys_key())
            .map(|t| t.lock().staged_family_entries(fam.id))
            .unwrap_or_default();
        if staged_entries.is_empty() {
            let fetch_cap = if sys.has_current_perm_slot_filter() {
                usize::MAX
            } else {
                limit
            };
            return Ok(sys
                .family_of_idx::<S>(fam)
                .range_limited_cores(bounds, fetch_cap)
                .into_iter()
                .filter(|(_, core)| sys.has_current_perm_slot(core, "read"))
                .take(limit)
                .map(|(k, _)| k)
                .collect());
        }
        let mut staged_removes = 0usize;
        let mut staged_in_bounds: Vec<(S::Key, bool)> = Vec::new();
        for (kb, opt) in staged_entries {
            if let Ok(k) = S::Key::decode_key(&kb)
                && bounds.contains(&k)
            {
                if opt.is_none() {
                    staged_removes = staged_removes.saturating_add(1);
                }
                staged_in_bounds.push((k, opt.is_some()));
            }
        }
        let fetch_limit = if sys.has_current_perm_slot_filter() {
            usize::MAX
        } else {
            limit.saturating_add(staged_removes)
        };
        let (lo, hi) = clone_bounds(&bounds);
        let mut set: std::collections::BTreeSet<S::Key> = sys
            .family_of_idx::<S>(fam)
            .range_limited_cores((lo, hi), fetch_limit)
            .into_iter()
            .filter(|(_, core)| sys.has_current_perm_slot(core, "read"))
            .map(|(k, _)| k)
            .collect();
        for (k, present) in staged_in_bounds {
            if present {
                set.insert(k);
            } else {
                set.remove(&k);
            }
        }
        Ok(set.into_iter().take(limit).collect())
    }

    pub(crate) fn sync_try_range_values_dir_internal<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
        reverse: bool,
    ) -> Result<Vec<(S::Key, S)>, CallError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        sys.check_current_perm_family(&fam, "read")?;
        let _rg = sys.commit_read_guard();
        let staged_entries = funga_stroma_core::seam::current_txn(sys.sys_key())
            .map(|t| t.lock().staged_family_entries(fam.id))
            .unwrap_or_default();
        if staged_entries.is_empty() {
            let fetch_cap = if sys.has_current_perm_slot_filter() {
                usize::MAX
            } else {
                limit
            };
            let cores = if reverse {
                sys.family_of_idx::<S>(fam).range_rev_cores(bounds, fetch_cap)
            } else {
                sys.family_of_idx::<S>(fam).range_limited_cores(bounds, fetch_cap)
            };
            let mut out = Vec::with_capacity(cores.len().min(limit));
            for (k, core) in cores {
                if out.len() >= limit {
                    break;
                }
                let rd = Read::<S> {
                    id: sys.handle_id(&core),
                    _t: PhantomData,
                };
                match rd.get() {
                    Ok(Some(v)) => out.push((k, v)),
                    Ok(None) | Err(CallError::Refused(_)) => {}
                    Err(e) => return Err(e),
                }
            }
            return Ok(out);
        }
        let mut staged_removes = 0usize;
        let mut staged_in_bounds: Vec<(S::Key, Option<Vec<u8>>)> = Vec::new();
        for (kb, opt) in staged_entries {
            if let Ok(k) = S::Key::decode_key(&kb)
                && bounds.contains(&k)
            {
                if opt.is_none() {
                    staged_removes = staged_removes.saturating_add(1);
                }
                staged_in_bounds.push((k, opt.map(|(b, _)| b.to_vec())));
            }
        }
        let fetch_limit = if sys.has_current_perm_slot_filter() {
            usize::MAX
        } else {
            limit.saturating_add(staged_removes)
        };
        let (lo, hi) = clone_bounds(&bounds);
        let cores = if reverse {
            sys.family_of_idx::<S>(fam).range_rev_cores((lo, hi), fetch_limit)
        } else {
            sys.family_of_idx::<S>(fam).range_limited_cores((lo, hi), fetch_limit)
        };
        let mut map: std::collections::BTreeMap<S::Key, S> = std::collections::BTreeMap::new();
        for (k, core) in cores {
            let rd = Read::<S> {
                id: sys.handle_id(&core),
                _t: PhantomData,
            };
            match rd.get() {
                Ok(Some(v)) => {
                    map.insert(k, v);
                }
                Ok(None) | Err(CallError::Refused(_)) => {}
                Err(e) => return Err(e),
            }
        }
        for (k, opt) in staged_in_bounds {
            match opt {
                None => {
                    map.remove(&k);
                }
                Some(bytes) => {
                    let v = S::from_bytes(&bytes).map_err(|e| CallError::Decode(e.0))?;
                    map.insert(k, v);
                }
            }
        }
        let out = if reverse {
            map.into_iter().rev().take(limit).collect()
        } else {
            map.into_iter().take(limit).collect()
        };
        Ok(out)
    }

    pub(crate) fn sync_changes_since_internal(self, since_seq: u64, limit: usize) -> Result<FamilyDelta<S>, CallError> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        sys.check_current_perm_family(&fam, "read")?;
        let _rg = sys.commit_read_guard();
        let (latest_seq, overflowed, raw_changes) = fam.changes_since_raw(since_seq, limit);
        if overflowed {
            return Ok((latest_seq, true, Vec::new()));
        }
        let mut seen: std::collections::BTreeMap<Vec<u8>, funga_stroma_core::system::FamilyChangeKind> =
            std::collections::BTreeMap::new();
        for (_seq, kind, kb) in raw_changes {
            seen.insert(kb, kind);
        }
        let fam_typed = sys.family_of_idx::<S>(fam);
        let mut out = Vec::with_capacity(seen.len());
        for (kb, kind) in seen {
            let k = S::Key::decode_key(&kb).map_err(|e| CallError::Decode(e.0))?;
            match kind {
                funga_stroma_core::system::FamilyChangeKind::Removed => out.push((k, None)),
                funga_stroma_core::system::FamilyChangeKind::Inserted
                | funga_stroma_core::system::FamilyChangeKind::Updated => match fam_typed.get_core(&k) {
                    Some(core) => {
                        let rd = Read::<S> {
                            id: sys.handle_id(&core),
                            _t: PhantomData,
                        };
                        out.push((k, rd.get()?));
                    }
                    None => out.push((k, None)),
                },
            }
        }
        Ok((latest_seq, false, out))
    }
}

impl<S: StateKind + Codec> FamilyRead<S>
where
    S::Key: Ord,
{
    /// Awaited live member count (never completes synchronously on poll #1).
    pub fn len(self) -> FamFut<usize> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || self.sync_try_len_internal().unwrap_or(0))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let fut = crate::guest_rt::family_try_len_guest(self.fh, self.intern);
            FamFut::from_boxed(Box::pin(async move { fut.await.unwrap_or(0) }))
        }
    }

    /// Awaited fallible live member count.
    pub fn try_len(self) -> FamFut<Result<usize, CallError>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || self.sync_try_len_internal())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::family_try_len_guest(self.fh, self.intern)
        }
    }

    /// Awaited emptiness check.
    pub fn is_empty(self) -> FamFut<bool> {
        let fut = self.len();
        FamFut::from_boxed(Box::pin(async move { fut.await == 0 }))
    }

    /// Awaited point lookup returning the decoded value for `key` (`None` if absent).
    pub fn get(self, key: impl IntoKey<S::Key>) -> FamFut<Option<S>> {
        let fut = self.try_get(key);
        FamFut::from_boxed(Box::pin(async move { fut.await.ok().flatten() }))
    }

    /// Awaited fallible point lookup returning the decoded value for `key`.
    pub fn try_get(self, key: impl IntoKey<S::Key>) -> FamFut<Result<Option<S>, CallError>> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || self.sync_try_get_internal(&k))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::family_try_get_guest::<S>(self.fh, self.intern, k.encode_key())
        }
    }

    /// Awaited bounded key scan returning up to `limit` keys in ascending `S::Key: Ord` order.
    pub fn keys_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<S::Key>> {
        let fut = self.try_keys_limited(bounds, limit);
        FamFut::from_boxed(Box::pin(async move { fut.await.unwrap_or_default() }))
    }

    /// Awaited fallible bounded key scan returning up to `limit` keys in ascending `S::Key: Ord` order.
    pub fn try_keys_limited<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
    ) -> FamFut<Result<Vec<S::Key>, CallError>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (lo, hi) = clone_bounds(&bounds);
            FamFut::yield_once(move || self.sync_try_keys_limited_internal((lo, hi), limit))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let q = encode_range_query(&bounds, limit, false, false);
            crate::guest_rt::family_try_keys_guest::<S>(self.fh, self.intern, q)
        }
    }

    /// Awaited bounded ascending range read returning up to `limit` `(key, value)` pairs.
    pub fn range_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        let fut = self.try_range_limited(bounds, limit);
        FamFut::from_boxed(Box::pin(async move { fut.await.unwrap_or_default() }))
    }

    /// Awaited fallible bounded ascending range read returning up to `limit` `(key, value)` pairs.
    pub fn try_range_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (lo, hi) = clone_bounds(&bounds);
            FamFut::yield_once(move || self.sync_try_range_values_dir_internal((lo, hi), limit, false))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let q = encode_range_query(&bounds, limit, false, true);
            crate::guest_rt::family_try_range_values_guest::<S>(self.fh, self.intern, q, false)
        }
    }

    /// Awaited bounded descending range read returning up to `limit` `(key, value)` pairs.
    pub fn range_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        let fut = self.try_range_rev(bounds, limit);
        FamFut::from_boxed(Box::pin(async move { fut.await.unwrap_or_default() }))
    }

    /// Awaited fallible bounded descending range read returning up to `limit` `(key, value)` pairs.
    pub fn try_range_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (lo, hi) = clone_bounds(&bounds);
            FamFut::yield_once(move || self.sync_try_range_values_dir_internal((lo, hi), limit, true))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let q = encode_range_query(&bounds, limit, true, true);
            crate::guest_rt::family_try_range_values_guest::<S>(self.fh, self.intern, q, false)
        }
    }

    /// Awaited bounded ascending range read strictly after `after`.
    pub fn range_after(self, after: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.range_limited((Bound::Excluded(after.clone()), Bound::Unbounded), limit)
    }

    /// Awaited fallible bounded ascending range read strictly after `after`.
    pub fn try_range_after(self, after: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.try_range_limited((Bound::Excluded(after.clone()), Bound::Unbounded), limit)
    }

    /// Awaited bounded range read strictly before `before`, returned in ascending `S::Key: Ord` order.
    pub fn range_before(self, before: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        let fut = self.try_range_before(before, limit);
        FamFut::from_boxed(Box::pin(async move { fut.await.unwrap_or_default() }))
    }

    /// Awaited fallible bounded range read strictly before `before`, returned in ascending `S::Key: Ord` order.
    pub fn try_range_before(self, before: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let b = before.clone();
            FamFut::yield_once(move || {
                let mut out =
                    self.sync_try_range_values_dir_internal((Bound::Unbounded, Bound::Excluded(b)), limit, true)?;
                out.reverse();
                Ok(out)
            })
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let q = encode_range_query(&(Bound::Unbounded, Bound::Excluded(before.clone())), limit, true, true);
            crate::guest_rt::family_try_range_values_guest::<S>(self.fh, self.intern, q, true)
        }
    }

    /// Alias of [`FamilyRead::range_limited`].
    pub fn range_values_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.range_limited(bounds, limit)
    }

    /// Alias of [`FamilyRead::try_range_limited`].
    pub fn try_range_values_limited<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
    ) -> FamFut<FamilyRangeResult<S>> {
        self.try_range_limited(bounds, limit)
    }

    /// Alias of [`FamilyRead::range_after`].
    pub fn range_values_after(self, after: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.range_after(after, limit)
    }

    /// Alias of [`FamilyRead::try_range_after`].
    pub fn try_range_values_after(self, after: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.try_range_after(after, limit)
    }

    /// Alias of [`FamilyRead::range_rev`].
    pub fn range_values_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.range_rev(bounds, limit)
    }

    /// Alias of [`FamilyRead::try_range_rev`].
    pub fn try_range_values_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.try_range_rev(bounds, limit)
    }

    /// Alias of [`FamilyRead::range_before`].
    pub fn range_values_before(self, before: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.range_before(before, limit)
    }

    /// Alias of [`FamilyRead::try_range_before`].
    pub fn try_range_values_before(self, before: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.try_range_before(before, limit)
    }

    /// Awaited delta scan returning `(latest_seq, overflowed, changes)` with sequence `> since_seq`.
    ///
    /// `overflowed`: the family has had more changes since then than it keeps (4,096), so that `changes` is not all of them, and
    /// the reader starts afresh. A module that may read only some rows has numbers of its own, by the changes of those, and hears
    /// nothing of the others, with one exception: it is also told to look again after about a thousand changes anywhere in the
    /// family. So it does learn that so many were made. Where even that must not be known, give each reader a family of its own.
    pub fn changes_since(self, since_seq: u64, limit: usize) -> FamFut<Result<FamilyDelta<S>, CallError>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || self.sync_changes_since_internal(since_seq, limit))
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::family_changes_since_guest::<S>(self.fh, self.intern, since_seq, limit)
        }
    }

    /// Who has this family now, as [`Read::owner`] says it of a state. It is `None` from the moment on in which its owner begins to
    /// end, before the first of the members goes: whoever finds members gone and then the same owner knows that it removed them.
    pub fn owner(self) -> Option<OwnerId> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            crate::owner::Source::Family(self.id).owner()
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::owns_family(self.fh, self.intern).then_some(OwnerId(0))
        }
    }

    /// Awaited monotonic family change sequence.
    pub fn try_change_seq(self) -> FamFut<Result<u64, CallError>> {
        let fut = self.changes_since(u64::MAX, 0);
        FamFut::from_boxed(Box::pin(async move { fut.await.map(|(seq, _, _)| seq) }))
    }

    /// Watch all insertions (including late mid-range inserts), updates, and removals inside `bounds`.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn watch_range<R: RangeBounds<S::Key>>(self, bounds: R) -> Result<RangeWatch<S>, CallError> {
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
        let inner = sys.family_of_idx::<S>(fam).watch_range(bounds);
        Ok(RangeWatch { family: self, inner })
    }
}

/// `Copy` writable handle to an ordered keyed family of state slots owned by the declaring plugin.
///
/// On WASM, holds no copy of family rows in guest linear memory (`put` and `remove`
/// stream directly onto the outbox wire). All read queries delegate to [`FamilyRead`] and return
/// [`FamFut`].
pub struct FamilySlot<S: StateKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::FamilyHandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) fh: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> S>,
}

impl<S: StateKind> Copy for FamilySlot<S> {}
impl<S: StateKind> Clone for FamilySlot<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind> PartialEq for FamilySlot<S> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh == other.fh && self.intern == other.intern
        }
    }
}
impl<S: StateKind> Eq for FamilySlot<S> {}
impl<S: StateKind> std::hash::Hash for FamilySlot<S> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<S: StateKind> std::fmt::Debug for FamilySlot<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FamilySlot<{}#{}>", S::NAME, self.family_id())
    }
}

impl<S: StateKind> From<FamilySlot<S>> for FamilyRead<S> {
    fn from(slot: FamilySlot<S>) -> Self {
        slot.read_only()
    }
}

impl<S: StateKind> FamilySlot<S> {
    /// Downgrade to a read-only [`FamilyRead<S>`] to place in a plugin `Face`.
    pub fn read_only(self) -> FamilyRead<S> {
        FamilyRead {
            #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
            id: self.id,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            fh: self.fh,
            #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
            intern: self.intern,
            _t: PhantomData,
        }
    }

    pub fn family_id(self) -> u64 {
        self.read_only().family_id()
    }

    pub fn child_key(self, item_key: &S::Key) -> Key {
        self.read_only().child_key(item_key)
    }

    /// Atomically stage an insert or update for `key` in this family (no guest row copy, no warm allocations).
    pub fn put(self, key: impl IntoKey<S::Key>, value: S) -> Result<(), CallError>
    where
        S: Codec + StateData,
        S::Key: SortEncode,
    {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
            sys.family_put_state::<S>(&fam, funga_stroma_core::seam::current_actor(), k, value)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::family_put_typed::<S>(self.fh, self.intern, &k, &value)
        }
    }

    /// Atomically stage removal of `key` from this family (staged write only;
    /// performs no synchronous membership read).
    pub fn remove(self, key: impl IntoKey<S::Key>) -> Result<(), CallError>
    where
        S::Key: SortEncode,
    {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let kb = k.encode_key();
            let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.id)?;
            let _ = sys.family_remove_raw(&fam, funga_stroma_core::seam::current_actor(), &kb)?;
            Ok(())
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::family_remove_typed::<S>(self.fh, self.intern, &k)
        }
    }
}

impl<S: StateKind + Codec> FamilySlot<S>
where
    S::Key: Ord,
{
    pub fn len(self) -> FamFut<usize> {
        self.read_only().len()
    }
    pub fn try_len(self) -> FamFut<Result<usize, CallError>> {
        self.read_only().try_len()
    }
    pub fn is_empty(self) -> FamFut<bool> {
        self.read_only().is_empty()
    }
    pub fn get(self, key: impl IntoKey<S::Key>) -> FamFut<Option<S>> {
        self.read_only().get(key)
    }
    pub fn try_get(self, key: impl IntoKey<S::Key>) -> FamFut<Result<Option<S>, CallError>> {
        self.read_only().try_get(key)
    }
    pub fn keys_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<S::Key>> {
        self.read_only().keys_limited(bounds, limit)
    }
    pub fn try_keys_limited<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
    ) -> FamFut<Result<Vec<S::Key>, CallError>> {
        self.read_only().try_keys_limited(bounds, limit)
    }
    pub fn range_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_limited(bounds, limit)
    }
    pub fn try_range_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_limited(bounds, limit)
    }
    pub fn range_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_rev(bounds, limit)
    }
    pub fn try_range_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_rev(bounds, limit)
    }
    pub fn range_after(self, after: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_after(after, limit)
    }
    pub fn try_range_after(self, after: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_after(after, limit)
    }
    pub fn range_before(self, before: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_before(before, limit)
    }
    pub fn try_range_before(self, before: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_before(before, limit)
    }
    pub fn range_values_limited<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_values_limited(bounds, limit)
    }
    pub fn try_range_values_limited<R: RangeBounds<S::Key>>(
        self,
        bounds: R,
        limit: usize,
    ) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_values_limited(bounds, limit)
    }
    pub fn range_values_after(self, after: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_values_after(after, limit)
    }
    pub fn try_range_values_after(self, after: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_values_after(after, limit)
    }
    pub fn range_values_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_values_rev(bounds, limit)
    }
    pub fn try_range_values_rev<R: RangeBounds<S::Key>>(self, bounds: R, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_values_rev(bounds, limit)
    }
    pub fn range_values_before(self, before: &S::Key, limit: usize) -> FamFut<Vec<(S::Key, S)>> {
        self.read_only().range_values_before(before, limit)
    }
    pub fn try_range_values_before(self, before: &S::Key, limit: usize) -> FamFut<FamilyRangeResult<S>> {
        self.read_only().try_range_values_before(before, limit)
    }
    /// Awaited delta scan returning `(latest_seq, overflowed, changes)` with sequence `> since_seq`.
    ///
    /// `overflowed`: the family has had more changes since then than it keeps (4,096), so that `changes` is not all of them, and
    /// the reader starts afresh. A module that may read only some rows has numbers of its own, by the changes of those, and hears
    /// nothing of the others, with one exception: it is also told to look again after about a thousand changes anywhere in the
    /// family. So it does learn that so many were made. Where even that must not be known, give each reader a family of its own.
    pub fn changes_since(self, since_seq: u64, limit: usize) -> FamFut<Result<FamilyDelta<S>, CallError>> {
        self.read_only().changes_since(since_seq, limit)
    }
    pub fn try_change_seq(self) -> FamFut<Result<u64, CallError>> {
        self.read_only().try_change_seq()
    }
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn watch_range<R: RangeBounds<S::Key>>(self, bounds: R) -> Result<RangeWatch<S>, CallError> {
        self.read_only().watch_range(bounds)
    }
}

/// `Copy` keyed message handle (`ToFamily<M>`):
/// send or ask messages of kind `M` addressed by key so state stores plain keys, never `To<M>` handles.
///
/// Use [`ToFamily::try_send`] for immediate admission or [`ToFamily::send`] to wait in a task.
pub struct ToFamily<M: RequestKind> {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) id: imp::FamilyHandleId,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) fh: u64,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) intern: u32,
    pub(crate) _t: PhantomData<fn() -> M>,
}

impl<M: RequestKind> Copy for ToFamily<M> {}
impl<M: RequestKind> Clone for ToFamily<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M: RequestKind> PartialEq for ToFamily<M> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id == other.id
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh == other.fh && self.intern == other.intern
        }
    }
}
impl<M: RequestKind> Eq for ToFamily<M> {}
impl<M: RequestKind> std::hash::Hash for ToFamily<M> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.id.hash(state);
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh.hash(state);
            self.intern.hash(state);
        }
    }
}
impl<M: RequestKind> std::fmt::Debug for ToFamily<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ToFamily<{}#{}>", M::NAME, self.family_id())
    }
}

impl<M: RequestKind> ToFamily<M> {
    pub fn family_id(self) -> u64 {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            self.id.fam
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.fh
        }
    }
}

impl<M: RequestKind + Codec> ToFamily<M>
where
    M::Reply: Codec,
{
    /// Wait in a native task until this member has a server. This reserves no room.
    /// An absent key or removal while mounting returns `Gone`. The next send can
    /// still fail if the queue fills or the server goes away.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub async fn wait_for_member(self, key: impl IntoKey<M::Key>) -> Result<(), CallError> {
        imp::task_target::<M>(imp::Destination::Family(self.id, key.into_key().encode_key()))
            .await
            .map(|_| ())
    }

    /// Resolve the `To<M>` for `key`. Outside setup (`build()` / `stroma_init`), this never creates
    /// a placeholder slot: it returns `Ok(to)` for a live member, `Err(Full)` while the member is
    /// still being mounted, and `Err(Gone)` if nobody serves or is about to serve `key`.
    /// During setup, a missing member imports a scope-owned handle cleaned up when the scope ends.
    /// In a Wasm guest this is a lazy handle. Only the host knows membership, so the awaited
    /// `ask` or `try_send_dynamic` reports `Full` or `Gone`. Prefer calling the family directly
    /// for unbounded key sets, since the guest interns each distinct handle until restart.
    pub fn target(self, key: impl IntoKey<M::Key>) -> Result<To<M>, CallError> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::target_member::<M>(self.id, k)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let intern = crate::guest_rt::intern_target::<M>(self.intern, k.encode_key());
            Ok(To {
                raw: 0,
                intern,
                _t: PhantomData,
            })
        }
    }

    /// Try the selected member immediately. A member that is still coming answers `Full`; a key
    /// nobody serves or is about to serve answers `Gone` without leaving a slot behind.
    /// For a guest binding without a reserved place, use [`Self::try_send_dynamic`].
    pub fn try_send(self, key: impl IntoKey<M::Key>, msg: M) -> Result<(), CallError> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::try_send_member::<M>(self.id, &k.encode_key(), msg)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if M::MOVED {
                return Err(imp::moved_error());
            }
            drop((k, msg));
            Err(CallError::Refused(crate::Refusal::new(
                M::NAME,
                "call",
                crate::RefusalReason::UndeclaredSendTarget,
                "use try_send_dynamic(key, msg).await for a guest family",
            )))
        }
    }

    /// Decline on a member whose [`To`] or [`ToFamily`] was listed in `declines_on`.
    /// A member that is still being mounted declines like a full mailbox and wakes when it appears
    /// or turns out not to come; a key nobody serves or is about to serve answers `Gone`.
    /// A decline blocks the input kind, so independent streams should wait in independent tasks.
    pub fn send_or_decline(self, key: impl IntoKey<M::Key>, msg: M) -> Result<(), HandlerErr> {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::send_or_decline_member::<M>(self.id, k.encode_key(), msg)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            self.try_send(k, msg).map_err(HandlerErr::Call)
        }
    }

    /// Wait in a native task for a coming member and for space in its queue. A handler must use
    /// [`Self::try_send`] or [`Self::send_or_decline`]. Fails `Gone` when nobody serves or comes.
    pub async fn send(self, key: impl IntoKey<M::Key>, msg: M) -> Result<(), CallError> {
        let kb = key.into_key().encode_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::task_only()?;
            imp::send_wait(imp::Destination::Family(self.id, kb), msg).await
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = (kb, msg);
            Err(CallError::Failed(
                "a module cannot wait for room: use try_send or try_send_dynamic".into(),
            ))
        }
    }

    /// Wait for a member being mounted and for space in its queue. Return the answer
    /// future at admission. A member that goes away or fails to mount gives `Gone`.
    pub async fn start_ask(self, key: impl IntoKey<M::Key>, msg: M) -> Result<AskFut<M::Reply>, CallError> {
        let kb = key.into_key().encode_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::task_only()?;
            imp::start_ask::<M>(imp::Destination::Family(self.id, kb), msg).await
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = (kb, msg);
            Err(CallError::Failed("a module cannot wait for room: use ask".into()))
        }
    }

    /// Attempt immediate admission by key through the host. Returns `Full` while the member is
    /// coming or full, and `Gone` if nobody serves or is about to serve `key`.
    pub fn try_send_dynamic(self, key: impl IntoKey<M::Key>, msg: M) -> SendFut {
        let k = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            SendFut {
                inner: imp::SendFutInner::Native(Box::pin(async move { self.try_send(k, msg) })),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            if M::MOVED {
                return SendFut {
                    inner: imp::SendFutInner::Moved,
                };
            }
            crate::guest_rt::send_async_family_guest::<M>(self.fh, self.intern, &k, &msg)
        }
    }

    /// Hand the request being handled on to the member `key` ([`To::hand_on`]): one address in front of many, and
    /// none of them holds up the others. `Gone` at once if there is no such member; one that is still being
    /// mounted by a `for_each_in` is waited for without leaving a slot behind if it never comes. What waits at a
    /// member that is removed is `Gone`, also if its row comes back; asked after that, it waits for the new one
    /// (a module's child that is taken down while its row is already back may still answer `Gone`). A full member
    /// is `Full`, never a decline: that would hold up the requests for all the others.
    pub fn hand_on(
        self,
        key: impl IntoKey<M::Key>,
        msg: M,
        asker: Asker<M::Reply>,
    ) -> Result<HandedOn<M::Reply>, HandlerErr> {
        let key = key.into_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::hand_on_member::<M>(self.id, key, msg, asker)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let _ = key;
            let _ = (msg, asker);
            Err(HandlerErr::Text(
                "a module cannot hand a request on yet: ask the member and answer with what it says, or put this handler in a native plugin".into(),
            ))
        }
    }

    /// Start a request to `key`. In a native task, waits if the member is still coming; in a
    /// handler or guest, answers `Full` like a full mailbox. A key nobody serves or is about to
    /// serve answers `Gone` without leaving a slot behind.
    pub fn ask(self, key: impl IntoKey<M::Key>, msg: M) -> AskFut<M::Reply> {
        self.ask_with_limit(key, msg, None)
    }

    /// [`To::ask_timeout`] to `key`.
    pub fn ask_timeout(self, key: impl IntoKey<M::Key>, msg: M, deadline: Duration) -> AskFut<M::Reply> {
        self.ask_with_limit(key, msg, Some((deadline, false)))
    }

    /// [`To::ask_timeout_still_do`] to `key`.
    pub fn ask_timeout_still_do(self, key: impl IntoKey<M::Key>, msg: M, deadline: Duration) -> AskFut<M::Reply> {
        self.ask_with_limit(key, msg, Some((deadline, true)))
    }

    fn ask_with_limit(self, key: impl IntoKey<M::Key>, msg: M, limit: Option<(Duration, bool)>) -> AskFut<M::Reply> {
        let kb = key.into_key().encode_key();
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            imp::ask_member::<M>(self.id, kb, msg, limit)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            imp::guest_ask::<M>(
                crate::guest_rt::GuestAskTarget::Family {
                    fh: self.fh,
                    intern: self.intern,
                    kind: M::NAME,
                    key: kb,
                },
                msg,
                limit,
            )
        }
    }
}

/// Live range watcher over an ordered keyed family.
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub struct RangeWatch<S: StateKind>
where
    S::Key: Ord,
{
    family: FamilyRead<S>,
    inner: funga_stroma_core::system::FamilyRangeWatch<S>,
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl<S: StateKind + Codec> RangeWatch<S>
where
    S::Key: Ord,
{
    /// Drain all in-range changes observed since the last poll without blocking.
    pub fn try_recv(&mut self) -> FamilyChanges<S::Key> {
        self.inner.try_recv()
    }

    /// Wait asynchronously until one or more keys inside the watched range are inserted, updated, or removed, or until the
    /// watcher fell so far behind that it cannot know ([`FamilyChanges::missed`]: look at all of the range).
    pub async fn next(&mut self) -> FamilyChanges<S::Key> {
        self.inner.next().await
    }

    /// Read all live `(key, value)` pairs currently inside the watched range in ascending `S::Key: Ord` order.
    pub fn snapshot(&self) -> Vec<(S::Key, S)> {
        let (lo, hi) = self.inner.bounds();
        self.family
            .sync_try_range_values_dir_internal((lo, hi), usize::MAX, false)
            .unwrap_or_default()
    }
}

/// Monotonic host-keyed log writer (`S::Key = u64`).
/// Each `append(value)` stages `value` under the next monotonic `u64` key; retention trimming
/// (`trim_before` and `retain_last`) awaits the bounded key scan.
pub struct LogSlot<S: StateKind<Key = u64>> {
    pub(crate) family: FamilySlot<S>,
}

impl<S: StateKind<Key = u64>> Copy for LogSlot<S> {}
impl<S: StateKind<Key = u64>> Clone for LogSlot<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind<Key = u64>> std::fmt::Debug for LogSlot<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LogSlot<{}>", S::NAME)
    }
}

impl<S: StateKind<Key = u64>> From<LogSlot<S>> for LogRead<S> {
    fn from(slot: LogSlot<S>) -> Self {
        slot.read_only()
    }
}

impl<S: StateKind<Key = u64>> LogSlot<S> {
    pub fn read_only(self) -> LogRead<S> {
        LogRead {
            family: self.family.read_only(),
        }
    }
}

impl<S: StateKind<Key = u64> + Codec + StateData> LogSlot<S> {
    /// Append `value` and return its host-assigned key. The first key is 1.
    /// Each subsequent append takes the next key.
    pub fn append(self, value: S) -> Result<u64, CallError> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.family.id)?;
            let caller = funga_stroma_core::seam::current_actor();
            let owner = sys.check_family_writer(&fam, caller)?;
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
                sys.check_state(None, &value)?;
                let mut txn = txn_arc.lock();
                let seq = txn.alloc_log_key(&fam);
                sys.stage_family_put_typed::<S>(&mut txn, fam, owner, seq, value);
                return Ok(seq);
            }
            let seq = fam.alloc_log_key();
            sys.family_put_state::<S>(&fam, caller, seq, value)?;
            Ok(seq)
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            crate::guest_rt::check_family_writer_guest(self.family.fh)?;
            let seq = crate::guest_rt::next_log_key(self.family.fh, S::NAME);
            self.family.put(seq, value)?;
            Ok(seq)
        }
    }

    /// Awaited retention trim removing all log entries with sequence `< keep_from_seq`.
    /// Always enforces writer ownership even when the log is empty.
    pub fn trim_before(self, keep_from_seq: u64) -> FamFut<Result<usize, CallError>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || {
                let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.family.id)?;
                let caller = funga_stroma_core::seam::current_actor();
                sys.check_family_writer(&fam, caller)?;
                let keys = self
                    .family
                    .read_only()
                    .sync_try_keys_limited_internal(..keep_from_seq, usize::MAX)?;
                let mut removed = 0usize;
                for seq in keys {
                    self.family.remove(seq)?;
                    removed += 1;
                }
                Ok(removed)
            })
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let owner_check = crate::guest_rt::check_family_writer_guest(self.family.fh);
            let fam = self.family;
            FamFut::from_boxed(Box::pin(async move {
                if let Err(e) = owner_check {
                    // Preserve single-poll pending guarantee even on immediate ownership refusal.
                    let _ = fam.read_only().try_keys_limited(0..0, 0).await;
                    return Err(e);
                }
                let keys = fam.try_keys_limited(..keep_from_seq, usize::MAX).await?;
                let mut removed = 0usize;
                for seq in keys {
                    fam.remove(seq)?;
                    removed += 1;
                }
                Ok(removed)
            }))
        }
    }

    /// Awaited retention trim keeping at most the newest `max_entries` log entries.
    /// Always enforces writer ownership even when `len <= max_entries`.
    pub fn retain_last(self, max_entries: usize) -> FamFut<Result<usize, CallError>> {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        {
            FamFut::yield_once(move || {
                let (sys, fam) = funga_stroma_core::system::resolve_family_handle(self.family.id)?;
                let caller = funga_stroma_core::seam::current_actor();
                sys.check_family_writer(&fam, caller)?;
                let keys = self.family.read_only().sync_try_keys_limited_internal(.., usize::MAX)?;
                if keys.len() <= max_entries {
                    return Ok(0);
                }
                let drop_count = keys.len() - max_entries;
                let mut removed = 0usize;
                for &seq in keys.iter().take(drop_count) {
                    self.family.remove(seq)?;
                    removed += 1;
                }
                Ok(removed)
            })
        }
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        {
            let owner_check = crate::guest_rt::check_family_writer_guest(self.family.fh);
            let fam = self.family;
            FamFut::from_boxed(Box::pin(async move {
                if let Err(e) = owner_check {
                    let _ = fam.read_only().try_keys_limited(0..0, 0).await;
                    return Err(e);
                }
                let keys = fam.try_keys_limited(.., usize::MAX).await?;
                if keys.len() <= max_entries {
                    return Ok(0);
                }
                let drop_count = keys.len() - max_entries;
                let mut removed = 0usize;
                for &seq in keys.iter().take(drop_count) {
                    fam.remove(seq)?;
                    removed += 1;
                }
                Ok(removed)
            }))
        }
    }
}

/// Read-only view of a monotonic host-keyed log (`S::Key = u64`).
/// All read methods return [`FamFut`].
pub struct LogRead<S: StateKind<Key = u64>> {
    pub(crate) family: FamilyRead<S>,
}

impl<S: StateKind<Key = u64>> Copy for LogRead<S> {}
impl<S: StateKind<Key = u64>> Clone for LogRead<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind<Key = u64>> std::fmt::Debug for LogRead<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LogRead<{}>", S::NAME)
    }
}

impl<S: StateKind<Key = u64> + Codec> LogRead<S> {
    pub fn family(self) -> FamilyRead<S> {
        self.family
    }

    pub fn get(self, seq: u64) -> FamFut<Option<S>> {
        self.family.get(seq)
    }

    pub fn try_get(self, seq: u64) -> FamFut<Result<Option<S>, CallError>> {
        self.family.try_get(seq)
    }

    pub fn len(self) -> FamFut<usize> {
        self.family.len()
    }

    pub fn try_len(self) -> FamFut<Result<usize, CallError>> {
        self.family.try_len()
    }

    pub fn is_empty(self) -> FamFut<bool> {
        self.family.is_empty()
    }

    pub fn range_limited<R: RangeBounds<u64>>(self, bounds: R, limit: usize) -> FamFut<Vec<(u64, S)>> {
        self.family.range_limited(bounds, limit)
    }

    pub fn try_range_limited<R: RangeBounds<u64>>(
        self,
        bounds: R,
        limit: usize,
    ) -> FamFut<Result<Vec<(u64, S)>, CallError>> {
        self.family.try_range_limited(bounds, limit)
    }

    pub fn range_rev<R: RangeBounds<u64>>(self, bounds: R, limit: usize) -> FamFut<Vec<(u64, S)>> {
        self.family.range_rev(bounds, limit)
    }

    pub fn range_after(self, after_seq: u64, limit: usize) -> FamFut<Vec<(u64, S)>> {
        self.family.range_after(&after_seq, limit)
    }

    pub fn range_before(self, before_seq: u64, limit: usize) -> FamFut<Vec<(u64, S)>> {
        self.family.range_before(&before_seq, limit)
    }

    pub fn from_limited(self, start_seq: u64, limit: usize) -> FamFut<Vec<(u64, S)>> {
        self.family.range_limited(start_seq.., limit)
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn watch_from(self, start_seq: u64) -> Result<RangeWatch<S>, CallError> {
        self.family.watch_range(start_seq..)
    }
}

// WindowSpec<K>, WindowHandle<S>, and GrantedInstancesHandle<K>

/// State-positioned cursor specification for [`crate::Setup::window_around`].
///
/// Encodes its anchor key as length-prefixed `SortEncode` bytes (`RawWindowSpec`) so any
/// host can position a bounded window over `FamilyIdx` in O(log N) without guest row caches.
/// Implements `StateKind` (`"$module/WindowSpec@1"`, `Key = Key`) so it can be used directly with
/// `s.private_state::<WindowSpec<K>>("cursor")` or wrapped inside a domain `#[derive(State)]` newtype.
///
/// Made with [`Self::tail`], [`Self::head`] or [`Self::around`], and kept to a part of the family with [`Self::within`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WindowSpec<K: KeyType> {
    pub mode: u8,
    pub anchor: Option<K>,
    pub before: u32,
    pub after: u32,
    pub limit: u32,
    /// The keys the window looks at ([`Self::within`]).
    pub range: (Bound<K>, Bound<K>),
}

impl<K: KeyType> Default for WindowSpec<K> {
    fn default() -> Self {
        Self::tail(64)
    }
}

impl<K: KeyType> AsRef<WindowSpec<K>> for WindowSpec<K> {
    fn as_ref(&self) -> &WindowSpec<K> {
        self
    }
}

impl<K: KeyType> WindowSpec<K> {
    /// Latest `limit` entries of the family in ascending `K: Ord` order.
    pub const fn tail(limit: u32) -> Self {
        Self {
            mode: WINDOW_MODE_TAIL,
            anchor: None,
            before: 0,
            after: 0,
            limit,
            range: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    /// Earliest `limit` entries of the family in ascending `K: Ord` order.
    pub const fn head(limit: u32) -> Self {
        Self {
            mode: WINDOW_MODE_HEAD,
            anchor: None,
            before: 0,
            after: 0,
            limit,
            range: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    /// Up to `before` entries `< anchor`, the entry at `anchor` (if present), and up to `after`
    /// entries `> anchor`, returned in ascending `K: Ord` order. Without an entry at `anchor` there is one row less, not one of
    /// the next instead.
    pub fn around(anchor: K, before: u32, after: u32) -> Self {
        Self {
            mode: WINDOW_MODE_AROUND,
            anchor: Some(anchor),
            before,
            after,
            limit: before.saturating_add(after).saturating_add(1),
            range: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    /// Only of the rows whose keys are in `range`: "the newest `n` rows of one owner". A row outside it is never in the window,
    /// also when there are fewer rows than the limit, and does not wake it. A range that is empty, or ends before it begins,
    /// gives an empty window.
    ///
    /// For the keys that begin with a text see [`prefix`]; for composite keys give the first and the last,
    /// `(owner, 0)..=(owner, u64::MAX)`.
    ///
    /// [`crate::Window::total_family_len`] stays the length of the whole family. To know whether the range holds more rows
    /// than you show, ask for one row more than that.
    #[must_use]
    pub fn within(mut self, range: impl RangeBounds<K>) -> Self {
        self.range = (range.start_bound().cloned(), range.end_bound().cloned());
        self
    }

    pub(crate) fn to_raw_spec(&self) -> RawWindowSpec {
        RawWindowSpec {
            range: RawKeyRange::of(&self.range),
            // Around nothing is what it is without a cursor: the end of the family.
            mode: if self.mode == WINDOW_MODE_AROUND && self.anchor.is_none() {
                WINDOW_MODE_TAIL
            } else {
                self.mode
            },
            anchor_key_bytes: self.anchor.as_ref().map_or_else(Vec::new, K::encode_key),
            before: self.before,
            after: self.after,
            limit: self.limit,
        }
    }
}

impl<K: KeyType> Codec for WindowSpec<K> {
    fn encoded_len(&self) -> Option<usize> {
        self.to_raw_spec().encoded_len()
    }

    fn encode(&self, out: &mut Vec<u8>) {
        self.to_raw_spec().encode(out);
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let raw = RawWindowSpec::decode(r)?;
        let anchor = if raw.anchor_key_bytes.is_empty() && raw.mode != WINDOW_MODE_AROUND {
            None
        } else if raw.mode == WINDOW_MODE_AROUND {
            Some(K::decode_key(&raw.anchor_key_bytes)?)
        } else {
            None
        };
        Ok(Self {
            mode: raw.mode,
            anchor,
            before: raw.before,
            after: raw.after,
            limit: raw.limit,
            range: raw.range.typed()?,
        })
    }
}

/// The range of all `String` keys that begin with `text`, for [`WindowSpec::within`], `s.window_tail_in` and the `range_*` reads.
///
/// Give the separator with it: `agent-7` is also the beginning of `agent-70`.
///
/// ```
/// let rows = funga_stroma::prefix("agent-7/");
/// assert!(std::ops::RangeBounds::contains(&rows, &"agent-7/12".to_string()));
/// assert!(!std::ops::RangeBounds::contains(&rows, &"agent-70/1".to_string()));
/// ```
pub fn prefix(text: impl Into<String>) -> (Bound<String>, Bound<String>) {
    let text = text.into();
    let mut end = text.clone();
    // The first text behind all of them: the last character that has a next one is raised, and what follows it goes.
    while let Some(c) = end.pop() {
        if let Some(next) = ((c as u32).saturating_add(1)..=char::MAX as u32).find_map(char::from_u32) {
            end.push(next);
            return (Bound::Included(text), Bound::Excluded(end));
        }
    }
    (Bound::Included(text), Bound::Unbounded)
}

impl<K: KeyType> StateData for WindowSpec<K> {}

impl<K: KeyType> Kind for WindowSpec<K> {
    const NAME: &'static str = "$module/WindowSpec@1";
    type Key = Key;
    type Shape = StateShape;
    const KIND_FP: u64 = 0x5749_4E53_5045_4301;
    const PAYLOAD_TYPE: &'static str = "WindowSpec";
    const KEY_TYPE: &'static str = "Key";
}

impl<K: KeyType> StateKind for WindowSpec<K> {
    type Backing = SnapshotBacking;
    /// Whether they mean the same rows: around nothing is written as what it is, the end of the family.
    fn same_as(&self, other: &Self) -> Option<bool> {
        Some(self.to_raw_spec() == other.to_raw_spec())
    }
    fn copied(&self) -> Option<Self> {
        Some(self.clone())
    }
}

impl<K: KeyType> StateOut for WindowSpec<K> {}

/// `Copy` setup handle to a declared bounded family window (`s.window_tail`, `s.window_head`,
/// `s.window_around`).
///
/// Wire by value into [`crate::Window`], [`crate::OptWindow`], [`crate::WindowDep`],
/// [`crate::OptWindowDep`], or `s.group(state).on(win, ...)`.
pub struct WindowHandle<S: StateKind> {
    pub(crate) window_id: u32,
    pub(crate) family: FamilyRead<S>,
}

impl<S: StateKind> Copy for WindowHandle<S> {}
impl<S: StateKind> Clone for WindowHandle<S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: StateKind> std::fmt::Debug for WindowHandle<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WindowHandle<{}#{}>", S::NAME, self.window_id)
    }
}

impl<S: StateKind> WindowHandle<S> {
    pub fn window_id(self) -> u32 {
        self.window_id
    }
    pub fn family(self) -> FamilyRead<S> {
        self.family
    }
}

/// `Copy` setup handle to a live multi-instance pattern grant watcher,
/// returned by [`crate::Setup::granted_instances`].
///
/// Wire by value into [`crate::GrantedInstances`], [`crate::GrantedInstancesDep`], or
/// `s.group(state).on(pat, ...)`.
pub struct GrantedInstancesHandle<K: Kind> {
    pub(crate) pattern_id: u32,
    pub(crate) _t: PhantomData<fn() -> K>,
}

impl<K: Kind> Copy for GrantedInstancesHandle<K> {}
impl<K: Kind> Clone for GrantedInstancesHandle<K> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<K: Kind> std::fmt::Debug for GrantedInstancesHandle<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GrantedInstancesHandle<{}#{}>", K::NAME, self.pattern_id)
    }
}

impl<K: Kind> GrantedInstancesHandle<K> {
    pub fn pattern_id(self) -> u32 {
        self.pattern_id
    }
}

// ActorRef & PluginHandle

/// Opaque handle to a registered actor/handler (used with `s.chain((a, b, c))`,
/// `s.declare_send_target(a, &to)`, or `ctx.stop(a)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActorRef {
    pub(crate) id: u64,
    pub(crate) pass_node: Option<u64>,
}

impl ActorRef {
    pub fn id(self) -> u64 {
        self.id
    }
}

/// Owned teardown handle for a mounted plugin instance.
pub struct PluginHandle {
    pub(crate) label: String,
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) inner: crate::native_rt::NativePluginHandleInner,
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    pub(crate) inner: crate::guest_rt::GuestPluginHandleInner,
}

impl PluginHandle {
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Current lifecycle status of this plugin (`Running`, `Stopping`, `Stopped`, or `Failed(reason)`).
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub fn status(&self) -> crate::codec::Status {
        self.inner.status()
    }

    /// Tear down this plugin and everything it owns (children -> actors -> pass nodes -> slots).
    pub fn remove(self) {
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        self.inner.remove();
        #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
        self.inner.remove();
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub async fn remove_async(self) {
        self.inner.remove_async().await;
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn rollback_sync_failed(&mut self, reason: &str) {
        self.inner.rollback_sync_failed(reason);
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    pub(crate) fn rollback_and_remove_failed(self, reason: &str) {
        self.inner.rollback_and_remove_failed(reason);
    }
}

// Face & FaceField

/// A typed bundle of slot handles exposed by a plugin or imported across a module boundary
/// (`s.import::<Api>()`, `s.import_face::<CounterFace>("remote/badge")`).
/// Derive with `#[derive(Face)]`.
pub trait Face: Sized {
    const NEEDS: &'static [NeedDecl];
    const EXPORTS: &'static [ExportDecl];
    fn default_key() -> Key {
        Key::unit()
    }
    fn from_import(s: &mut crate::plugin::Setup, key: &Key) -> Self;
    fn export_into(&self, s: &mut crate::plugin::Setup, key: &Key);
}

/// Implemented by every handle type that can appear as a field in a `#[derive(Face)]` struct.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be placed in a `#[derive(Face)]` struct",
    label = "unsupported `Face` field type (writable collection handles are private to their declaring plugin)",
    note = "a `Face` exposes read/call/subscribe capabilities (`Read<S>`, `To<M>`, `EventRead<E>`, `FamilyRead<S>`, `ToFamily<M>`, or `LogRead<S>`)",
    note = "if this field is `FamilySlot<S>` or `LogSlot<S>`, expose `slot.read_only()` (`FamilyRead<S>` / `LogRead<S>`) instead and accept commands via `To<Cmd>`",
    note = "if this field is a nested `Face`, flatten only the needed read/call handles directly into this `Face`",
    note = "if this field is optional (`Option<...>`), use a no-op actor or a separate `Face` instead"
)]
pub trait FaceField: Sized {
    const KIND: &'static str;
    const SHAPE: &'static str;
    const IMPORT_DIR: &'static str;
    const KEY_IS_UNIT: bool;
    /// Compile-time structural wire-shape fingerprint for this field's kind.
    const SHAPE_FP: u64 = 0;
    const PAYLOAD_TYPE: &'static str = "";
    const KEY_TYPE: &'static str = "";
    const REPLY_TYPE: &'static str = "";
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self;
    fn export_field(&self, s: &mut crate::plugin::Setup, key: &Key);
}

impl<S: StateKind + Codec> FaceField for Read<S>
where
    Key: crate::codec::IntoKey<S::Key>,
{
    const KIND: &'static str = S::NAME;
    const SHAPE: &'static str = S::Shape::TAG;
    const IMPORT_DIR: &'static str = "read";
    const KEY_IS_UNIT: bool = S::Key::IS_UNIT;
    const SHAPE_FP: u64 = S::KIND_FP;
    const PAYLOAD_TYPE: &'static str = S::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = S::KEY_TYPE;
    const REPLY_TYPE: &'static str = S::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.import_state::<S>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export(S::NAME, *self);
    }
}

impl<S: StateKind + Codec + StateData + Default> FaceField for StateSlot<S>
where
    Key: crate::codec::IntoKey<S::Key>,
{
    const KIND: &'static str = S::NAME;
    const SHAPE: &'static str = S::Shape::TAG;
    const IMPORT_DIR: &'static str = "read";
    const KEY_IS_UNIT: bool = S::Key::IS_UNIT;
    const SHAPE_FP: u64 = S::KIND_FP;
    const PAYLOAD_TYPE: &'static str = S::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = S::KEY_TYPE;
    const REPLY_TYPE: &'static str = S::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.state::<S>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export(S::NAME, self.read_only());
    }
}

impl<M: RequestKind + Codec> FaceField for To<M>
where
    M::Reply: Codec,
    Key: crate::codec::IntoKey<M::Key>,
{
    const KIND: &'static str = M::NAME;
    const SHAPE: &'static str = M::Shape::TAG;
    const IMPORT_DIR: &'static str = "call";
    const KEY_IS_UNIT: bool = M::Key::IS_UNIT;
    const SHAPE_FP: u64 = M::KIND_FP;
    const PAYLOAD_TYPE: &'static str = M::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = M::KEY_TYPE;
    const REPLY_TYPE: &'static str = M::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.import_message::<M>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export(M::NAME, *self);
    }
}

impl<E: EventKind + Codec> FaceField for Emit<E>
where
    Key: crate::codec::IntoKey<E::Key>,
{
    const KIND: &'static str = E::NAME;
    const SHAPE: &'static str = E::Shape::TAG;
    const IMPORT_DIR: &'static str = "emit";
    const KEY_IS_UNIT: bool = E::Key::IS_UNIT;
    const SHAPE_FP: u64 = E::KIND_FP;
    const PAYLOAD_TYPE: &'static str = E::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = E::KEY_TYPE;
    const REPLY_TYPE: &'static str = E::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.event::<E>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export(E::NAME, self.read_only());
    }
}

impl<E: EventKind + Codec> FaceField for EventRead<E>
where
    Key: crate::codec::IntoKey<E::Key>,
{
    const KIND: &'static str = E::NAME;
    const SHAPE: &'static str = E::Shape::TAG;
    const IMPORT_DIR: &'static str = "subscribe";
    const KEY_IS_UNIT: bool = E::Key::IS_UNIT;
    const SHAPE_FP: u64 = E::KIND_FP;
    const PAYLOAD_TYPE: &'static str = E::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = E::KEY_TYPE;
    const REPLY_TYPE: &'static str = E::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.import_event::<E>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export(E::NAME, *self);
    }
}

/// A plugin `Face` can carry a family read-only (`FamilyRead<S>`).
impl<S: StateKind + Codec> FaceField for FamilyRead<S> {
    const KIND: &'static str = S::NAME;
    const SHAPE: &'static str = S::Shape::TAG;
    const IMPORT_DIR: &'static str = "read";
    const KEY_IS_UNIT: bool = false;
    const SHAPE_FP: u64 = S::KIND_FP;
    const PAYLOAD_TYPE: &'static str = S::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = S::KEY_TYPE;
    const REPLY_TYPE: &'static str = S::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.import_family_in::<S>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export_family(S::NAME, self.family_id());
    }
}

/// A plugin `Face` can carry a keyed message target (`ToFamily<M>`).
impl<M: RequestKind + Codec> FaceField for ToFamily<M>
where
    M::Reply: Codec,
{
    const KIND: &'static str = M::NAME;
    const SHAPE: &'static str = M::Shape::TAG;
    const IMPORT_DIR: &'static str = "call";
    const KEY_IS_UNIT: bool = false;
    const SHAPE_FP: u64 = M::KIND_FP;
    const PAYLOAD_TYPE: &'static str = M::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = M::KEY_TYPE;
    const REPLY_TYPE: &'static str = M::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        s.to_family_in::<M>(key.clone())
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export_family(M::NAME, self.family_id());
    }
}

/// A plugin `Face` can carry a monotonic log read-only (`LogRead<S>`).
impl<S: StateKind<Key = u64> + Codec> FaceField for LogRead<S> {
    const KIND: &'static str = S::NAME;
    const SHAPE: &'static str = S::Shape::TAG;
    const IMPORT_DIR: &'static str = "read";
    const KEY_IS_UNIT: bool = false;
    const SHAPE_FP: u64 = S::KIND_FP;
    const PAYLOAD_TYPE: &'static str = S::PAYLOAD_TYPE;
    const KEY_TYPE: &'static str = S::KEY_TYPE;
    const REPLY_TYPE: &'static str = S::REPLY_TYPE;
    fn import_field(s: &mut crate::plugin::Setup, key: &Key) -> Self {
        LogRead {
            family: s.import_family_in::<S>(key.clone()),
        }
    }
    fn export_field(&self, s: &mut crate::plugin::Setup, _key: &Key) {
        s.export_family(S::NAME, self.family.family_id());
    }
}

/// Marker trait for handles passed by value to `s.export("name", handle)`.
pub trait Exportable: Copy {
    fn kind_name(self) -> &'static str;
    fn shape_name(self) -> &'static str;
    fn slot_id(self) -> u64;
}

impl<S: StateKind> Exportable for Read<S> {
    fn kind_name(self) -> &'static str {
        S::NAME
    }
    fn shape_name(self) -> &'static str {
        "state"
    }
    fn slot_id(self) -> u64 {
        Read::slot_id(self)
    }
}
impl<S: StateKind> Exportable for StateSlot<S> {
    fn kind_name(self) -> &'static str {
        S::NAME
    }
    fn shape_name(self) -> &'static str {
        "state"
    }
    fn slot_id(self) -> u64 {
        StateSlot::slot_id(self)
    }
}
impl<M: RequestKind> Exportable for To<M> {
    fn kind_name(self) -> &'static str {
        M::NAME
    }
    fn shape_name(self) -> &'static str {
        "request"
    }
    fn slot_id(self) -> u64 {
        To::slot_id(self)
    }
}
impl<E: EventKind> Exportable for EventRead<E> {
    fn kind_name(self) -> &'static str {
        E::NAME
    }
    fn shape_name(self) -> &'static str {
        "event"
    }
    fn slot_id(self) -> u64 {
        EventRead::slot_id(self)
    }
}
impl<E: EventKind> Exportable for Emit<E> {
    fn kind_name(self) -> &'static str {
        E::NAME
    }
    fn shape_name(self) -> &'static str {
        "event"
    }
    fn slot_id(self) -> u64 {
        Emit::slot_id(self)
    }
}
