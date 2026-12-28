//! Spawning: the explicit base and helpers built on it.
use super::InitCx;
use super::decl::ActorDecl;
use super::fns::*;
use super::params::Completes;
use super::runner::*;
use crate::kind::Kind;
use crate::slot::{ActorId, ScopeId, Status};
use crate::system::{ActorRec, Family, StopReport, System};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct ActorBuilder {
    sys: System,
    name: String,
    scope: ScopeId,
    restart: Restart,
    missing: MissingDep,
    overlap: Overlap,
}

#[derive(Clone)]
pub struct ActorHandle {
    pub id: ActorId,
    pub rec: Arc<ActorRec>,
    pub decl: Vec<ActorDecl>,
    sys: System,
}

impl ActorHandle {
    /// Stop this actor and everything it owns (bounded).
    pub async fn stop(&self) -> StopReport {
        let r = self.sys.stop_scope(self.rec.own_scope, true, "owner stopped").await;
        for s in self.rec.produces.lock().iter() {
            if !s.is_gone() {
                s.set_status(Status::Stopping);
            }
        }
        self.rec.stop.set();
        let deadline = self.sys.rt.now().add(self.sys.stop_timeout);
        while !self.rec.done.is_set() && self.sys.rt.now() < deadline {
            let _ = crate::seam::Select2 {
                a: self.rec.done.wait(),
                b: self.sys.rt.sleep(std::time::Duration::from_millis(2)),
            }
            .await;
        }
        r
    }
    pub fn health(&self) -> &crate::system::ActorHealth {
        &self.rec.health
    }
    pub fn is_done(&self) -> bool {
        self.rec.done.is_set()
    }
    #[allow(clippy::misnamed_getters)]
    pub fn scope(&self) -> ScopeId {
        self.rec.own_scope
    }
}

impl System {
    /// Start describing an actor. Defaults: owned by the system scope, restart on failure with
    /// increasing delays, wait for missing dependencies, queued async calls.
    pub fn actor(&self, name: &str) -> ActorBuilder {
        ActorBuilder {
            sys: self.clone(),
            name: name.into(),
            scope: self.root,
            restart: Restart::default_on_failure(),
            missing: MissingDep::Wait,
            overlap: Overlap::Queue,
        }
    }
}

impl ActorBuilder {
    pub fn scope(mut self, s: ScopeId) -> Self {
        self.scope = s;
        self
    }
    pub fn restart(mut self, r: Restart) -> Self {
        self.restart = r;
        self
    }
    pub fn missing(mut self, m: MissingDep) -> Self {
        self.missing = m;
        self
    }
    pub fn overlap(mut self, o: Overlap) -> Self {
        self.overlap = o;
        self
    }

    fn begin(&self) -> Arc<ActorRec> {
        self.sys.new_actor(&self.name, self.scope)
    }
    fn finish(
        self,
        rec: Arc<ActorRec>,
        cx_produces: Vec<Arc<crate::slot::SlotCore>>,
        decl: ActorDecl,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> ActorHandle {
        for p in &cx_produces {
            p.set_status(Status::Starting);
        }
        *rec.produces.lock() = cx_produces;
        self.sys.decls.lock().insert(rec.id, vec![decl.clone()]);
        self.sys.spawn(&self.name, task);
        ActorHandle {
            id: rec.id,
            rec,
            decl: vec![decl],
            sys: self.sys,
        }
    }
    fn fail(&self, rec: &Arc<ActorRec>, e: String) -> String {
        self.sys.actor_finished(rec, None);
        self.sys.actors.lock().remove(&rec.id);
        e
    }

    /// Spawn a synchronous function whose return value needs no wiring (a request reply, `()`).
    pub fn spawn<M: 'static, F>(self, f: F, w: F::Wiring) -> Result<ActorHandle, String>
    where
        F: ActorFn<M>,
        F::Trig: Completes<F::Ret, OutWiring = ()>,
    {
        self.spawn_to(f, w, ())
    }

    /// Spawn a synchronous function, wiring its return value to `out`.
    pub fn spawn_to<M: 'static, F>(
        self,
        f: F,
        w: F::Wiring,
        out: <F::Trig as Completes<F::Ret>>::OutWiring,
    ) -> Result<ActorHandle, String>
    where
        F: ActorFn<M>,
        F::Trig: Completes<F::Ret>,
    {
        let rec = self.begin();
        let mut cx = InitCx {
            sys: &self.sys,
            actor: &rec,
            produces: vec![],
        };
        let st = match F::init(w, &mut cx) {
            Ok(s) => s,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let out = match <F::Trig as Completes<F::Ret>>::init_out(out, &mut cx) {
            Ok(o) => o,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let produces = cx.produces;
        let decl = ActorDecl {
            name: self.name.clone(),
            params: F::PARAMS.to_vec(),
            output: <F::Trig as Completes<F::Ret>>::OUT_DECL,
            is_async: false,
        };
        let m: Box<dyn Member<()>> = Box::new(SyncMember::<F, M> {
            f,
            st,
            out,
            pending: None,
            cause: None,
            origin: rec.id,
            _m: PhantomData,
        });
        let task = run_actor(
            self.sys.clone(),
            rec.clone(),
            vec![m],
            Box::new(|| ()),
            RunOpts {
                restart: self.restart,
                missing: self.missing,
            },
        );
        Ok(self.finish(rec, produces, decl, task))
    }

    pub fn spawn_async<M: 'static, F>(self, f: F, w: <F as AsyncShape<M>>::Wiring) -> Result<ActorHandle, String>
    where
        F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M>,
        F::Trig: Completes<F::Ret, OutWiring = ()>,
    {
        self.spawn_async_to(f, w, ())
    }

    /// Spawn an async function. Calls are queued (one at a time): this is what lets a function
    /// borrow its private state across a wait.
    pub fn spawn_async_to<M: 'static, F>(
        self,
        f: F,
        w: <F as AsyncShape<M>>::Wiring,
        out: <F::Trig as Completes<F::Ret>>::OutWiring,
    ) -> Result<ActorHandle, String>
    where
        F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M>,
        F::Trig: Completes<F::Ret>,
    {
        let rec = self.begin();
        let mut cx = InitCx {
            sys: &self.sys,
            actor: &rec,
            produces: vec![],
        };
        let st = match F::init(w, &mut cx) {
            Ok(s) => s,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let out = match <F::Trig as Completes<F::Ret>>::init_out(out, &mut cx) {
            Ok(o) => o,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let produces = cx.produces;
        let decl = ActorDecl {
            name: self.name.clone(),
            params: F::PARAMS.to_vec(),
            output: <F::Trig as Completes<F::Ret>>::OUT_DECL,
            is_async: true,
        };
        let m: Box<dyn Member<()>> = Box::new(AsyncMember::<F, M> {
            f,
            st,
            out,
            pending: None,
            cause: None,
            origin: rec.id,
            _m: PhantomData,
        });
        let task = run_actor(
            self.sys.clone(),
            rec.clone(),
            vec![m],
            Box::new(|| ()),
            RunOpts {
                restart: self.restart,
                missing: self.missing,
            },
        );
        Ok(self.finish(rec, produces, decl, task))
    }

    /// Spawn an async function whose calls overlap (`Overlap::Concurrent` or `NewestWins`). Only
    /// compiles for functions whose future borrows nothing (owned parameters only).
    pub fn spawn_overlapping<M: 'static, F, Fut>(
        self,
        f: F,
        w: <F as AsyncShape<M>>::Wiring,
        out: <F::Trig as Completes<F::Ret>>::OutWiring,
    ) -> Result<ActorHandle, String>
    where
        F: AsyncShape<M> + for<'a> AsyncActorFnAt<'a, M, Fut = Fut>,
        Fut: std::future::Future<Output = F::Ret> + Send + 'static,
        F::Trig: Completes<F::Ret>,
    {
        let rec = self.begin();
        let mut cx = InitCx {
            sys: &self.sys,
            actor: &rec,
            produces: vec![],
        };
        let st = match F::init(w, &mut cx) {
            Ok(s) => s,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let out = match <F::Trig as Completes<F::Ret>>::init_out(out, &mut cx) {
            Ok(o) => o,
            Err(e) => return Err(self.fail(&rec, e)),
        };
        let produces = cx.produces;
        let decl = ActorDecl {
            name: self.name.clone(),
            params: F::PARAMS.to_vec(),
            output: <F::Trig as Completes<F::Ret>>::OUT_DECL,
            is_async: true,
        };
        let m = OverlapMember::<F, M> {
            f,
            st,
            out,
            pending: None,
            cause: None,
            origin: rec.id,
            newest_wins: self.overlap == Overlap::NewestWins,
            started: Arc::new(AtomicU64::new(0)),
            delivered: Arc::new(AtomicU64::new(0)),
            _m: PhantomData,
        };
        let task = run_overlap(
            self.sys.clone(),
            rec.clone(),
            m,
            RunOpts {
                restart: self.restart,
                missing: self.missing,
            },
        );
        Ok(self.finish(rec, produces, decl, task))
    }

    /// Several functions sharing one `&mut S`, run one at a time.
    pub fn group<S: Send + 'static>(self, init: impl Fn() -> S + Send + 'static) -> GroupBuilder<S> {
        let rec = self.begin();
        GroupBuilder {
            b: self,
            rec,
            init: Box::new(init),
            members: vec![],
            produces: vec![],
            decls: vec![],
            err: None,
        }
    }

    /// Escape hatch: an actor that owns its own async loop.
    pub fn own_loop<Fut>(self, f: impl FnOnce(LoopCx) -> Fut) -> ActorHandle
    where
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let rec = self.begin();
        let lcx = LoopCx {
            sys: self.sys.clone(),
            rec: rec.clone(),
        };
        let fut = f(lcx);
        let sys = self.sys.clone();
        let rec2 = rec.clone();
        let task = async move {
            rec2.running.store(true, Ordering::SeqCst);
            // The loop is the actor's own, but stopping is not optional: a stop request ends it.
            let mut stopw = rec2.stop.wait();
            let r = match (crate::seam::Select2 {
                a: &mut stopw,
                b: CatchUnwind(Box::pin(fut)),
            })
            .await
            {
                crate::seam::Either::Left(()) => Ok(Ok(())),
                crate::seam::Either::Right(r) => r,
            };
            let failed = match r {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(e),
                Err(p) => Some(format!("crashed: {p}")),
            };
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, failed);
        };
        let decl = ActorDecl {
            name: self.name.clone(),
            params: vec![],
            output: None,
            is_async: true,
        };
        self.finish(rec, vec![], decl, task)
    }
}

/// Context for an own-loop actor.
pub struct LoopCx {
    pub sys: System,
    pub rec: Arc<ActorRec>,
}
impl LoopCx {
    pub fn stop_requested(&self) -> crate::notify::FlagWait {
        self.rec.stop.wait()
    }
    pub fn is_stopping(&self) -> bool {
        self.rec.stop.is_set()
    }
    pub fn child(&self, name: &str) -> ActorBuilder {
        self.sys.actor(name).scope(self.rec.own_scope)
    }
    pub fn produces(&self, s: Arc<crate::slot::SlotCore>) {
        s.set_status(Status::Ready);
        self.rec.produces.lock().push(s);
    }
}

pub struct GroupBuilder<S: Send + 'static> {
    b: ActorBuilder,
    rec: Arc<ActorRec>,
    init: Box<dyn Fn() -> S + Send>,
    members: Vec<Box<dyn Member<S>>>,
    produces: Vec<Arc<crate::slot::SlotCore>>,
    decls: Vec<ActorDecl>,
    err: Option<String>,
}
impl<S: Send + 'static> GroupBuilder<S> {
    pub fn on<M: 'static, F>(self, f: F, w: F::Wiring) -> Self
    where
        F: GroupFn<S, M>,
        F::Trig: Completes<F::Ret, OutWiring = ()>,
    {
        self.on_to(f, w, ())
    }
    pub fn on_to<M: 'static, F>(mut self, f: F, w: F::Wiring, out: <F::Trig as Completes<F::Ret>>::OutWiring) -> Self
    where
        F: GroupFn<S, M>,
        F::Trig: Completes<F::Ret>,
    {
        if self.err.is_some() {
            return self;
        }
        let mut cx = InitCx {
            sys: &self.b.sys,
            actor: &self.rec,
            produces: std::mem::take(&mut self.produces),
        };
        let r = F::init(w, &mut cx).and_then(|st| Ok((st, <F::Trig as Completes<F::Ret>>::init_out(out, &mut cx)?)));
        self.produces = cx.produces;
        match r {
            Err(e) => self.err = Some(e),
            Ok((st, out)) => {
                self.decls.push(ActorDecl {
                    name: format!("{}.{}", self.b.name, self.members.len()),
                    params: F::PARAMS.to_vec(),
                    output: <F::Trig as Completes<F::Ret>>::OUT_DECL,
                    is_async: false,
                });
                self.members.push(Box::new(GroupMember::<S, F, M> {
                    f,
                    st,
                    out,
                    pending: None,
                    cause: None,
                    origin: self.rec.id,
                    _m: PhantomData,
                }));
            }
        }
        self
    }
    pub fn on_async<M: 'static, F>(self, f: F, w: <F as AsyncGroupShape<S, M>>::Wiring) -> Self
    where
        F: AsyncGroupShape<S, M> + for<'a> AsyncGroupFnAt<'a, S, M>,
        F::Trig: Completes<F::Ret, OutWiring = ()>,
    {
        self.on_async_to(f, w, ())
    }
    pub fn on_async_to<M: 'static, F>(
        mut self,
        f: F,
        w: <F as AsyncGroupShape<S, M>>::Wiring,
        out: <F::Trig as Completes<F::Ret>>::OutWiring,
    ) -> Self
    where
        F: AsyncGroupShape<S, M> + for<'a> AsyncGroupFnAt<'a, S, M>,
        F::Trig: Completes<F::Ret>,
    {
        if self.err.is_some() {
            return self;
        }
        let mut cx = InitCx {
            sys: &self.b.sys,
            actor: &self.rec,
            produces: std::mem::take(&mut self.produces),
        };
        let r = F::init(w, &mut cx).and_then(|st| Ok((st, <F::Trig as Completes<F::Ret>>::init_out(out, &mut cx)?)));
        self.produces = cx.produces;
        match r {
            Err(e) => self.err = Some(e),
            Ok((st, out)) => {
                self.decls.push(ActorDecl {
                    name: format!("{}.{}", self.b.name, self.members.len()),
                    params: F::PARAMS.to_vec(),
                    output: <F::Trig as Completes<F::Ret>>::OUT_DECL,
                    is_async: true,
                });
                self.members.push(Box::new(AsyncGroupMember::<S, F, M> {
                    f,
                    st,
                    out,
                    pending: None,
                    cause: None,
                    origin: self.rec.id,
                    _m: PhantomData,
                }));
            }
        }
        self
    }
    pub fn spawn(self) -> Result<ActorHandle, String> {
        if let Some(e) = self.err {
            return Err(self.b.fail(&self.rec, e));
        }
        let GroupBuilder {
            b,
            rec,
            init,
            members,
            produces,
            decls,
            ..
        } = self;
        let task = run_actor(
            b.sys.clone(),
            rec.clone(),
            members,
            init,
            RunOpts {
                restart: b.restart,
                missing: b.missing,
            },
        );
        for p in &produces {
            p.set_status(Status::Starting);
        }
        *rec.produces.lock() = produces;
        b.sys.decls.lock().insert(rec.id, decls.clone());
        b.sys.spawn(&b.name, task);
        Ok(ActorHandle {
            id: rec.id,
            rec,
            decl: decls,
            sys: b.sys,
        })
    }
}

// Helpers built on the explicit base

impl System {
    /// Per-key helper: an ordinary actor that watches the keys of a kind and, for each key that
    /// appears, calls `spawn_one` — which is ordinary explicit wiring written by the author. The
    /// helper owns what it spawns and stops a key's actor when the key goes.
    pub fn for_every_key<T: Kind>(
        &self,
        name: &str,
        fam: Family<T>,
        mut spawn_one: impl FnMut(&System, &T::Key, ScopeId) -> Result<ActorHandle, String> + Send + 'static,
    ) -> ActorHandle
    where
        T::Key: Ord,
    {
        self.actor(name).own_loop(move |lcx| async move {
            let mut running: std::collections::BTreeMap<T::Key, (ScopeId, ActorHandle)> = Default::default();
            let mut l = fam.listener();
            let mut stopw = lcx.stop_requested();
            loop {
                let keys: std::collections::BTreeSet<T::Key> = fam.keys().into_iter().collect();
                for k in &keys {
                    if !running.contains_key(k) {
                        let sc = lcx.sys.new_scope(lcx.rec.own_scope, "per-key", None);
                        match spawn_one(&lcx.sys, k, sc) {
                            Ok(h) => {
                                running.insert(k.clone(), (sc, h));
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
                let gone: Vec<T::Key> = running.keys().filter(|k| !keys.contains(*k)).cloned().collect();
                for k in gone {
                    if let Some((sc, _)) = running.remove(&k) {
                        lcx.sys.stop_scope(sc, true, "key removed").await;
                    }
                }
                if let crate::seam::Either::Left(()) = (crate::seam::Select2 {
                    a: &mut stopw,
                    b: l.changed(),
                })
                .await
                {
                    return Ok(());
                }
            }
        })
    }

    /// Declarations of every function actor currently registered (what a native-only system
    /// uses in place of a module declaration).
    pub fn declarations(&self) -> Vec<ActorDecl> {
        let mut v: Vec<_> = self.decls.lock().values().flat_map(|d| d.clone()).collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }
}
