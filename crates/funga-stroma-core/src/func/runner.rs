//! The library-owned actor loop: calls the actor's code one trigger at a time, handles crashes,
//! restarts with increasing delays, gives up and tells the owner.
use super::fns::*;
use super::params::{Completes, Param, Trigger, TriggerPoll};
use super::{CallCx, Outcome};
use crate::chan::request::CallError;
use crate::chan::state::Cause;
use crate::notify::FlagWait;
use crate::seam::{Either, Select2};
use crate::slot::Status;
use crate::system::{ActorHealth, ActorRec, System};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

/// What a function does when a dependency has no value yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingDep {
    /// Default: leave the trigger queued and run when the dependency arrives. Nothing lost.
    Wait,
    /// Take the trigger and fail it visibly (a request gets `DependencyMissing`; counted in health).
    Fail,
    /// Take the trigger and silently skip.
    Skip,
}

/// Overlap setting for async functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overlap {
    /// One call at a time (required when the function borrows private state across a wait).
    Queue,
    /// Calls run concurrently; results land in completion order (an older one can overwrite).
    Concurrent,
    /// Calls run concurrently; a result older than one already delivered is dropped.
    NewestWins,
}

/// Restart setting, per actor.
#[derive(Debug, Clone, Copy)]
pub enum Restart {
    Never,
    /// Restart on a crash after `base * 2^n` (capped at `max_delay`); give up after `max` crashes
    /// without `reset_after` of quiet in between.
    OnFailure {
        max: u32,
        base: Duration,
        max_delay: Duration,
        reset_after: Duration,
    },
}
impl Restart {
    pub fn default_on_failure() -> Restart {
        Restart::OnFailure {
            max: 5,
            base: Duration::from_millis(10),
            max_delay: Duration::from_secs(1),
            reset_after: Duration::from_secs(5),
        }
    }
}

pub enum Polled {
    Ready,
    Closed(String),
}
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One function inside an actor (a single-function actor has one; a group has several).
pub trait Member<S>: Send {
    fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled>;
    fn is_async(&self) -> bool;
    fn run_sync(&mut self, s: &mut S, cx: &CallCx<'_>) -> Outcome;
    fn run_async<'a>(&'a mut self, s: &'a mut S, cx: &'a CallCx<'a>) -> BoxFuture<'a, Outcome>;
    fn fail_current(&mut self, why: CallError);
    fn reset(&mut self);
    fn cause(&self) -> Option<Cause>;
}

/// Shared readiness/trigger logic for every member kind.
#[allow(clippy::too_many_arguments)]
fn poll_common<T: Trigger, X>(
    st: &mut X,
    trig: fn(&mut X) -> &mut T::State,
    ready: fn(&X) -> bool,
    poll_deps: fn(&mut X, &mut Context<'_>),
    pending: &mut Option<T::Pending>,
    cause: &mut Option<Cause>,
    origin: u64,
    cx: &mut Context<'_>,
    mode: MissingDep,
    h: &ActorHealth,
) -> Poll<Polled> {
    loop {
        if mode == MissingDep::Wait && !ready(st) {
            poll_deps(st, cx);
            if !ready(st) {
                h.waited_missing_dep.fetch_add(1, Ordering::Relaxed);
                return Poll::Pending;
            }
        }
        match T::poll_event(trig(st), cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(TriggerPoll::Closed(r)) => return Poll::Ready(Polled::Closed(r)),
            Poll::Ready(TriggerPoll::Event(ev)) => {
                *cause = T::stash(trig(st), ev, origin);
                let p = T::take_pending(trig(st));
                if !ready(st) {
                    match mode {
                        MissingDep::Fail => {
                            h.failed_missing_dep.fetch_add(1, Ordering::Relaxed);
                            T::fail(p, CallError::DependencyMissing("dependency has no value yet".into()));
                            continue;
                        }
                        MissingDep::Skip => {
                            h.skipped_missing_dep.fetch_add(1, Ordering::Relaxed);
                            drop(p);
                            continue;
                        }
                        MissingDep::Wait => {}
                    }
                }
                *pending = Some(p);
                return Poll::Ready(Polled::Ready);
            }
        }
    }
}

// Sync single function
pub struct SyncMember<F: ActorFn<M>, M>
where
    F::Trig: Completes<F::Ret>,
{
    pub f: F,
    pub st: F::St,
    pub out: <F::Trig as Completes<F::Ret>>::OutState,
    pub pending: Option<<F::Trig as Trigger>::Pending>,
    pub cause: Option<Cause>,
    pub origin: u64,
    pub _m: PhantomData<fn() -> M>,
}
impl<F: ActorFn<M>, M> Member<()> for SyncMember<F, M>
where
    F::Trig: Completes<F::Ret>,
{
    fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled> {
        poll_common::<F::Trig, F::St>(
            &mut self.st,
            F::trig,
            F::ready,
            F::poll_deps,
            &mut self.pending,
            &mut self.cause,
            self.origin,
            cx,
            mode,
            h,
        )
    }
    fn is_async(&self) -> bool {
        false
    }
    fn run_sync(&mut self, _s: &mut (), cx: &CallCx<'_>) -> Outcome {
        let Some(r) = self.f.run(&mut self.st, cx) else {
            if let Some(p) = self.pending.take() {
                <F::Trig as Trigger>::fail(p, CallError::DependencyMissing("dependency unavailable".into()));
            }
            return Outcome::err("dependency unavailable".into());
        };
        let Some(p) = self.pending.take() else {
            return Outcome::err("internal: missing pending trigger".into());
        };
        <F::Trig as Completes<F::Ret>>::complete(p, &self.out, r, self.cause)
    }
    fn run_async<'a>(&'a mut self, _: &'a mut (), _: &'a CallCx<'a>) -> BoxFuture<'a, Outcome> {
        Box::pin(async { Outcome::err("internal: sync member invoked async".into()) })
    }
    fn fail_current(&mut self, why: CallError) {
        if let Some(p) = self.pending.take() {
            <F::Trig as Trigger>::fail(p, why)
        }
    }
    fn reset(&mut self) {
        F::reset(&mut self.st)
    }
    fn cause(&self) -> Option<Cause> {
        self.cause
    }
}

// Async single function (queued)
pub struct AsyncMember<F: AsyncShape<M>, M>
where
    F::Trig: Completes<F::Ret>,
{
    pub f: F,
    pub st: F::St,
    pub out: <F::Trig as Completes<F::Ret>>::OutState,
    pub pending: Option<<F::Trig as Trigger>::Pending>,
    pub cause: Option<Cause>,
    pub origin: u64,
    pub _m: PhantomData<fn() -> M>,
}
impl<F, M> Member<()> for AsyncMember<F, M>
where
    F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M>,
    F::Trig: Completes<F::Ret>,
{
    fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled> {
        poll_common::<F::Trig, F::St>(
            &mut self.st,
            F::trig,
            F::ready,
            F::poll_deps,
            &mut self.pending,
            &mut self.cause,
            self.origin,
            cx,
            mode,
            h,
        )
    }
    fn is_async(&self) -> bool {
        true
    }
    fn run_sync(&mut self, _: &mut (), _: &CallCx<'_>) -> Outcome {
        Outcome::err("internal: async member invoked sync".into())
    }
    fn run_async<'a>(&'a mut self, _s: &'a mut (), cx: &'a CallCx<'a>) -> BoxFuture<'a, Outcome> {
        let AsyncMember {
            f,
            st,
            out,
            pending,
            cause,
            ..
        } = self;
        let cause = *cause;
        Box::pin(async move {
            let Some(fut) = <F as AsyncActorFnAt<'a, M>>::call_at(f, st, cx) else {
                if let Some(p) = pending.take() {
                    <F::Trig as Trigger>::fail(p, CallError::DependencyMissing("dependency unavailable".into()));
                }
                return Outcome::err("dependency unavailable".into());
            };
            let r = fut.await;
            let Some(p) = pending.take() else {
                return Outcome::err("internal: missing pending trigger".into());
            };
            <F::Trig as Completes<F::Ret>>::complete(p, out, r, cause)
        })
    }
    fn fail_current(&mut self, why: CallError) {
        if let Some(p) = self.pending.take() {
            <F::Trig as Trigger>::fail(p, why)
        }
    }
    fn reset(&mut self) {
        F::reset(&mut self.st)
    }
    fn cause(&self) -> Option<Cause> {
        self.cause
    }
}

// Group members
pub struct GroupMember<S, F: GroupFn<S, M>, M>
where
    F::Trig: Completes<F::Ret>,
{
    pub f: F,
    pub st: F::St,
    pub out: <F::Trig as Completes<F::Ret>>::OutState,
    pub pending: Option<<F::Trig as Trigger>::Pending>,
    pub cause: Option<Cause>,
    pub origin: u64,
    pub _m: PhantomData<fn(S) -> M>,
}
impl<S: Send, F: GroupFn<S, M>, M> Member<S> for GroupMember<S, F, M>
where
    F::Trig: Completes<F::Ret>,
{
    fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled> {
        poll_common::<F::Trig, F::St>(
            &mut self.st,
            F::trig,
            F::ready,
            F::poll_deps,
            &mut self.pending,
            &mut self.cause,
            self.origin,
            cx,
            mode,
            h,
        )
    }
    fn is_async(&self) -> bool {
        false
    }
    fn run_sync(&mut self, s: &mut S, cx: &CallCx<'_>) -> Outcome {
        let Some(r) = self.f.run(s, &mut self.st, cx) else {
            if let Some(p) = self.pending.take() {
                <F::Trig as Trigger>::fail(p, CallError::DependencyMissing("dependency unavailable".into()));
            }
            return Outcome::err("dependency unavailable".into());
        };
        let Some(p) = self.pending.take() else {
            return Outcome::err("internal: missing pending trigger".into());
        };
        <F::Trig as Completes<F::Ret>>::complete(p, &self.out, r, self.cause)
    }
    fn run_async<'a>(&'a mut self, _: &'a mut S, _: &'a CallCx<'a>) -> BoxFuture<'a, Outcome> {
        Box::pin(async { Outcome::err("internal: sync member invoked async".into()) })
    }
    fn fail_current(&mut self, why: CallError) {
        if let Some(p) = self.pending.take() {
            <F::Trig as Trigger>::fail(p, why)
        }
    }
    fn reset(&mut self) {
        F::reset(&mut self.st)
    }
    fn cause(&self) -> Option<Cause> {
        self.cause
    }
}

pub struct AsyncGroupMember<S, F: AsyncGroupShape<S, M>, M>
where
    F::Trig: Completes<F::Ret>,
{
    pub f: F,
    pub st: F::St,
    pub out: <F::Trig as Completes<F::Ret>>::OutState,
    pub pending: Option<<F::Trig as Trigger>::Pending>,
    pub cause: Option<Cause>,
    pub origin: u64,
    pub _m: PhantomData<fn(S) -> M>,
}
impl<S: Send + 'static, F, M> Member<S> for AsyncGroupMember<S, F, M>
where
    F: AsyncGroupShape<S, M> + for<'a> AsyncGroupFnAt<'a, S, M>,
    F::Trig: Completes<F::Ret>,
{
    fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled> {
        poll_common::<F::Trig, F::St>(
            &mut self.st,
            F::trig,
            F::ready,
            F::poll_deps,
            &mut self.pending,
            &mut self.cause,
            self.origin,
            cx,
            mode,
            h,
        )
    }
    fn is_async(&self) -> bool {
        true
    }
    fn run_sync(&mut self, _: &mut S, _: &CallCx<'_>) -> Outcome {
        Outcome::err("internal: async member invoked sync".into())
    }
    fn run_async<'a>(&'a mut self, s: &'a mut S, cx: &'a CallCx<'a>) -> BoxFuture<'a, Outcome> {
        let AsyncGroupMember {
            f,
            st,
            out,
            pending,
            cause,
            ..
        } = self;
        let cause = *cause;
        Box::pin(async move {
            let Some(fut) = <F as AsyncGroupFnAt<'a, S, M>>::call_at(f, s, st, cx) else {
                if let Some(p) = pending.take() {
                    <F::Trig as Trigger>::fail(p, CallError::DependencyMissing("dependency unavailable".into()));
                }
                return Outcome::err("dependency unavailable".into());
            };
            let r = fut.await;
            let Some(p) = pending.take() else {
                return Outcome::err("internal: missing pending trigger".into());
            };
            <F::Trig as Completes<F::Ret>>::complete(p, out, r, cause)
        })
    }
    fn fail_current(&mut self, why: CallError) {
        if let Some(p) = self.pending.take() {
            <F::Trig as Trigger>::fail(p, why)
        }
    }
    fn reset(&mut self) {
        F::reset(&mut self.st)
    }
    fn cause(&self) -> Option<Cause> {
        self.cause
    }
}

// Overlapping async calls
pub struct OverlapMember<F: AsyncShape<M>, M>
where
    F::Trig: Completes<F::Ret>,
{
    pub f: F,
    pub st: F::St,
    pub out: <F::Trig as Completes<F::Ret>>::OutState,
    pub pending: Option<<F::Trig as Trigger>::Pending>,
    pub cause: Option<Cause>,
    pub origin: u64,
    pub newest_wins: bool,
    pub started: Arc<AtomicU64>,
    pub delivered: Arc<AtomicU64>,
    pub _m: PhantomData<fn() -> M>,
}
impl<F, M, Fut> OverlapMember<F, M>
where
    F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M, Fut = Fut>,
    Fut: Future<Output = F::Ret> + Send + 'static,
    F::Trig: Completes<F::Ret>,
{
    /// Start one call as its own task. The future cannot borrow the actor (it is `'static`).
    pub fn start(
        &mut self,
        cx: &CallCx<'_>,
        rec: Arc<ActorRec>,
    ) -> Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>> {
        let seq = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        let p = self.pending.take()?;
        // The call borrows nothing for longer than this statement: Fut is 'static.
        let fut_opt: Option<Fut> = unsafe {
            let cx2: &CallCx<'static> = std::mem::transmute(cx);
            let f: &'static mut F = &mut *(&mut self.f as *mut F);
            let st: &'static mut F::St = &mut *(&mut self.st as *mut F::St);
            <F as AsyncActorFnAt<'static, M>>::call_at(f, st, cx2)
        };
        let Some(fut) = fut_opt else {
            <F::Trig as Trigger>::fail(p, CallError::DependencyMissing("dependency unavailable".into()));
            return None;
        };
        let out = self.out.clone();
        let cause = self.cause;
        let nw = self.newest_wins;
        let delivered = self.delivered.clone();
        Some(Box::pin(async move {
            let r = fut.await;
            if nw {
                let prev = delivered.fetch_max(seq, Ordering::SeqCst);
                if prev > seq {
                    rec.health.stale_dropped.fetch_add(1, Ordering::Relaxed);
                    <F::Trig as Trigger>::fail(p, CallError::Superseded);
                    return;
                }
            }
            let o = <F::Trig as Completes<F::Ret>>::complete(p, &out, r, cause);
            if let Some(e) = o.error {
                rec.health.errors.fetch_add(1, Ordering::Relaxed);
                *rec.health.last_error.lock() = Some(e);
            }
        }))
    }
    pub fn poll_trigger(&mut self, cx: &mut Context<'_>, mode: MissingDep, h: &ActorHealth) -> Poll<Polled> {
        poll_common::<F::Trig, F::St>(
            &mut self.st,
            F::trig,
            F::ready,
            F::poll_deps,
            &mut self.pending,
            &mut self.cause,
            self.origin,
            cx,
            mode,
            h,
        )
    }
}

struct BoundActorFuture<F> {
    actor_id: u64,
    fut: F,
}
impl<F: Future + Unpin> Future for BoundActorFuture<F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _ag = crate::seam::enter_actor(self.actor_id);
        Pin::new(&mut self.fut).poll(cx)
    }
}

// catch_unwind for futures
pub struct CatchUnwind<F>(pub F);
impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, String>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(e) => Poll::Ready(Err(panic_msg(&e))),
        }
    }
}
pub fn panic_msg(e: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = e.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = e.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic".into()
    }
}

pub struct RunOpts {
    pub restart: Restart,
    pub missing: MissingDep,
}

/// Wait for stop or for a member to be ready.
enum Next {
    Stop,
    Ready(usize),
    Closed(String),
}

/// The actor task.
pub async fn run_actor<S: Send + 'static>(
    sys: System,
    rec: Arc<ActorRec>,
    mut members: Vec<Box<dyn Member<S>>>,
    init: Box<dyn Fn() -> S + Send>,
    opts: RunOpts,
) {
    let mut s = init();
    rec.running.store(true, Ordering::SeqCst);
    for p in rec.produces.lock().iter() {
        p.set_status(Status::Ready);
    }
    let mut stopw: FlagWait = rec.stop.wait();
    let mut crashes: u32 = 0;
    let mut last_crash = sys.rt.now();
    let mut rr = 0usize;
    let failed: Option<String> = 'outer: loop {
        let n = members.len();
        let next = {
            let members = &mut members;
            let rec2 = rec.clone();
            let mode = opts.missing;
            let pick = std::future::poll_fn(move |cx| {
                for k in 0..n {
                    let i = (rr + k) % n;
                    if let Some(m) = members.get_mut(i) {
                        match m.poll_trigger(cx, mode, &rec2.health) {
                            Poll::Ready(Polled::Ready) => {
                                rr = i + 1;
                                return Poll::Ready(Next::Ready(i));
                            }
                            Poll::Ready(Polled::Closed(r)) => return Poll::Ready(Next::Closed(r)),
                            Poll::Pending => {}
                        }
                    }
                }
                Poll::Pending
            });
            let pick = std::pin::pin!(pick);
            match (Select2 { a: &mut stopw, b: pick }).await {
                Either::Left(()) => Next::Stop,
                Either::Right(n) => n,
            }
        };
        let i = match next {
            Next::Stop => break None,
            Next::Closed(r) => break Some(format!("trigger source gone: {r}")),
            Next::Ready(i) => i,
        };
        rec.health.runs.fetch_add(1, Ordering::Relaxed);
        let Some(member) = members.get_mut(i) else { continue };
        let cause = member.cause();
        let res: Result<Outcome, String> = {
            let cx = CallCx {
                sys: &sys,
                actor: &rec,
                cause,
                now: sys.rt.now(),
            };
            if member.is_async() {
                let fut = member.run_async(&mut s, &cx);
                let fut = BoundActorFuture { actor_id: rec.id, fut };
                match (Select2 {
                    a: &mut stopw,
                    b: CatchUnwind(fut),
                })
                .await
                {
                    Either::Left(()) => {
                        member.fail_current(CallError::Stopped);
                        break 'outer None;
                    }
                    Either::Right(r) => r,
                }
            } else {
                let _ag = crate::seam::enter_actor(rec.id);
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| member.run_sync(&mut s, &cx)))
                    .map_err(|e| panic_msg(&e))
            }
        };
        match res {
            Ok(o) => {
                if let Some(e) = o.error {
                    rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    *rec.health.last_error.lock() = Some(e);
                }
            }
            Err(msg) => {
                rec.health.crashes.fetch_add(1, Ordering::Relaxed);
                *rec.health.last_error.lock() = Some(format!("crash: {msg}"));
                // The request in flight is reported failed and is not delivered again.
                if let Some(m) = members.get_mut(i) {
                    m.fail_current(CallError::Crashed(msg.clone()));
                }
                // Private state may be half-updated: throw it away and rebuild it.
                s = init();
                for m in members.iter_mut() {
                    m.reset();
                }
                match opts.restart {
                    Restart::Never => break Some(format!("crashed: {msg}")),
                    Restart::OnFailure {
                        max,
                        base,
                        max_delay,
                        reset_after,
                    } => {
                        let now = sys.rt.now();
                        if now.since(last_crash) > reset_after {
                            crashes = 0;
                        }
                        last_crash = now;
                        crashes += 1;
                        if crashes > max {
                            break Some(format!("gave up after {} crashes: {msg}", crashes - 1));
                        }
                        for p in rec.produces.lock().iter() {
                            p.set_status(Status::Starting);
                        }
                        let delay = (base * 2u32.saturating_pow(crashes - 1)).min(max_delay);
                        let sl = sys.rt.sleep(delay);
                        if let Either::Left(()) = (Select2 { a: &mut stopw, b: sl }).await {
                            break None;
                        }
                        rec.health.restarts.fetch_add(1, Ordering::Relaxed);
                        for p in rec.produces.lock().iter() {
                            p.set_status(Status::Ready);
                        }
                    }
                }
            }
        }
    };
    rec.running.store(false, Ordering::SeqCst);
    sys.actor_finished(&rec, failed);
}

/// Task for an actor whose async calls overlap.
pub async fn run_overlap<F, M, Fut>(sys: System, rec: Arc<ActorRec>, mut m: OverlapMember<F, M>, opts: RunOpts)
where
    F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M, Fut = Fut>,
    Fut: Future<Output = F::Ret> + Send + 'static,
    F::Trig: Completes<F::Ret>,
{
    rec.running.store(true, Ordering::SeqCst);
    for p in rec.produces.lock().iter() {
        p.set_status(Status::Ready);
    }
    let mut stopw = rec.stop.wait();
    let failed = loop {
        let next = {
            let m = &mut m;
            let rec2 = rec.clone();
            let pick = std::future::poll_fn(move |cx| match m.poll_trigger(cx, opts.missing, &rec2.health) {
                Poll::Ready(Polled::Ready) => Poll::Ready(Next::Ready(0)),
                Poll::Ready(Polled::Closed(r)) => Poll::Ready(Next::Closed(r)),
                Poll::Pending => Poll::Pending,
            });
            let pick = std::pin::pin!(pick);
            match (Select2 { a: &mut stopw, b: pick }).await {
                Either::Left(()) => Next::Stop,
                Either::Right(n) => n,
            }
        };
        match next {
            Next::Stop => break None,
            Next::Closed(r) => break Some(r),
            Next::Ready(_) => {
                rec.health.runs.fetch_add(1, Ordering::Relaxed);
                let cx = CallCx {
                    sys: &sys,
                    actor: &rec,
                    cause: m.cause,
                    now: sys.rt.now(),
                };
                if let Some(task) = m.start(&cx, rec.clone()) {
                    sys.spawn(&rec.name, task);
                }
            }
        }
    };
    rec.running.store(false, Ordering::SeqCst);
    sys.actor_finished(&rec, failed);
}

#[allow(unused)]
fn _assert_param<P: Param>() {}
