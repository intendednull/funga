//! Atomic handler writes (state, family, log, one-way sends, and events), concurrent
//! zero-torn-read snapshots, and native await-point crash sweeps.
use funga_stroma::{
    AwaitPointKind, CallError, CrashAction, Emit, Event, FamilyRead, FamilySlot, In, Key, Local, LogRead, LogSlot,
    Message, Out, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To, local_default,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-nat/St@1", key = ())]
struct AtomSt {
    n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-nat/Fam@1", key = String)]
struct AtomFam {
    n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-nat/Log@1", key = u64)]
struct AtomLog {
    n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Event)]
#[event(name = "atom-nat/Ev@1", key = ())]
struct AtomEv(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "atom-nat/SinkMsg@1", key = (), reply = ())]
struct SinkMsg(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "atom-nat/SlowAsk@1", key = (), reply = u64)]
struct SlowAsk(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "atom-nat/SyncOp@1", key = (), reply = Result<u64, CallError>)]
enum SyncOp {
    Commit { n: u64, remove_key: Option<String> },
    FailErr { n: u64, remove_key: Option<String> },
    Panic { n: u64, remove_key: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "atom-nat/AsyncOp@1", key = (), reply = Result<u64, CallError>)]
enum AsyncOp {
    Commit { n: u64 },
    FailAfterAwait { n: u64 },
    PanicAfterAwait { n: u64 },
}

fn on_sync_op(
    msg: In<SyncOp>,
    st: &mut AtomSt,
    fam: FamilySlot<AtomFam>,
    log: LogSlot<AtomLog>,
    sink: To<SinkMsg>,
    ev: Emit<AtomEv>,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match msg.into_inner() {
        SyncOp::Commit { n, remove_key } => {
            st.n = n;
            fam.put("v", AtomFam { n })?;
            if let Some(rk) = remove_key {
                fam.remove(&rk)?;
            }
            let _ = log.append(AtomLog { n })?;
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            Ok(Reply(Ok(n)))
        }
        SyncOp::FailErr { n, remove_key } => {
            st.n = n;
            fam.put("v", AtomFam { n })?;
            if let Some(rk) = remove_key {
                fam.remove(&rk)?;
            }
            let _ = log.append(AtomLog { n })?;
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            Err(CallError::Failed("deliberate-native-sync-err".into()))
        }
        SyncOp::Panic { n, remove_key } => {
            st.n = n;
            let _ = fam.put("v", AtomFam { n });
            if let Some(rk) = remove_key {
                let _ = fam.remove(&rk);
            }
            let _ = log.append(AtomLog { n });
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            panic!("deliberate-native-sync-panic");
        }
    }
}

async fn on_async_op(
    msg: In<AsyncOp>,
    st: &mut AtomSt,
    fam: FamilySlot<AtomFam>,
    log: LogSlot<AtomLog>,
    sink: To<SinkMsg>,
    ev: Emit<AtomEv>,
    slow: To<SlowAsk>,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match msg.into_inner() {
        AsyncOp::Commit { n } => {
            fam.put("v", AtomFam { n })?;
            let _ = log.append(AtomLog { n })?;
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            let got = slow.ask(SlowAsk(n)).await?;
            st.n = got;
            Ok(Reply(Ok(got)))
        }
        AsyncOp::FailAfterAwait { n } => {
            fam.put("v", AtomFam { n })?;
            let _ = log.append(AtomLog { n })?;
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            let _ = slow.ask(SlowAsk(n)).await?;
            st.n = n;
            Err(CallError::Failed("deliberate-native-async-err".into()))
        }
        AsyncOp::PanicAfterAwait { n } => {
            let _ = fam.put("v", AtomFam { n });
            let _ = log.append(AtomLog { n });
            let _ = sink.try_send(SinkMsg(n));
            let _ = ev.emit(AtomEv(n));
            let _ = slow.ask(SlowAsk(n)).await;
            st.n = n;
            panic!("deliberate-native-async-panic");
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-nat/SinkLog@1", key = ())]
struct SinkLog(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-nat/EvLog@1", key = ())]
struct EvLog(Vec<u64>);

struct AtomFace {
    st: Read<AtomSt>,
    fam: FamilyRead<AtomFam>,
    log: LogRead<AtomLog>,
    sync_op: To<SyncOp>,
    async_op: To<AsyncOp>,
    sink_log: Read<SinkLog>,
    ev_log: Read<EvLog>,
    slow_hits: Arc<AtomicU64>,
}

struct AtomPlugin {
    slow_hits: Arc<AtomicU64>,
}

impl Plugin for AtomPlugin {
    type Face = AtomFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<AtomFace, SetupError> {
        let st = s.state_with((), AtomSt { n: 0 });
        let fam = s.family_slot::<AtomFam>(());
        let log = s.log::<AtomLog>();
        let ev = s.event::<AtomEv>(());
        let sink = s.message::<SinkMsg>(());
        let slow = s.message::<SlowAsk>(());
        let sync_op = s.message::<SyncOp>(());
        let async_op = s.message::<AsyncOp>(());
        let sink_log = s.state_with((), SinkLog::default());
        let ev_log = s.state_with((), EvLog::default());

        s.group(st)
            .on_with(sync_op, on_sync_op, (fam, log, sink, ev))
            .on_with(async_op, on_async_op, (fam, log, sink, ev, slow))
            .finish();

        s.group(sink_log)
            .on(sink, |m: In<SinkMsg>, acc: &mut SinkLog| {
                acc.0.push(m.0);
            })
            .finish();

        s.actor_to(
            |m: In<AtomEv>, mut acc: Local<EvLog>| -> Out<EvLog> {
                acc.0.push(m.0);
                Out(acc.clone())
            },
            (ev.read_only(), local_default::<EvLog>()),
            ev_log,
        );

        let hits = self.slow_hits.clone();
        s.actor(
            move |m: In<SlowAsk>| -> Reply<u64> {
                hits.fetch_add(1, Ordering::SeqCst);
                Reply(m.0)
            },
            slow,
        );

        Ok(AtomFace {
            st: st.read_only(),
            fam: fam.read_only(),
            log: log.read_only(),
            sync_op,
            async_op,
            sink_log: sink_log.read_only(),
            ev_log: ev_log.read_only(),
            slow_hits: self.slow_hits,
        })
    }
}

#[test]
fn native_handler_writes_commit_together_and_roll_back_on_error_and_panic() {
    let rt = Runtime::stepped(301);
    let hits = Arc::new(AtomicU64::new(0));
    let (h, f) = rt.add(AtomPlugin { slow_hits: hits }, ()).expect("AtomPlugin");

    // Seed initial committed state, family entry, log entry, tell, and emit.
    let r = rt
        .block_on(f.sync_op.ask(SyncOp::Commit {
            n: 10,
            remove_key: None,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r, 10);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 10 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 10 }));
    assert_eq!(rt.log_entries(f.log).len(), 1);
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // Sync error after all five writes commits nothing.
    let err = rt
        .block_on(f.sync_op.ask(SyncOp::FailErr {
            n: 99,
            remove_key: Some("v".into()),
        }))
        .unwrap();
    assert!(matches!(err, Err(CallError::Failed(_))), "expected Failed, got {err:?}");
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 10 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 10 }));
    assert_eq!(rt.log_entries(f.log).len(), 1);
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // Sync panic after all five writes commits nothing.
    let perr = rt
        .block_on(f.sync_op.ask(SyncOp::Panic {
            n: 88,
            remove_key: Some("v".into()),
        }))
        .unwrap();
    assert!(
        matches!(perr, Err(CallError::Crashed(_))),
        "expected Crashed, got {perr:?}"
    );
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 10 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 10 }));
    assert_eq!(rt.log_entries(f.log).len(), 1);
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // Async error after awaited ask: ask ran immediately, staged writes roll back.
    let aerr = rt.block_on(f.async_op.ask(AsyncOp::FailAfterAwait { n: 77 })).unwrap();
    assert!(
        matches!(aerr, Err(CallError::Failed(_))),
        "expected Failed, got {aerr:?}"
    );
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.slow_hits.load(Ordering::SeqCst), 1);
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 10 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 10 }));
    assert_eq!(rt.log_entries(f.log).len(), 1);
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // Async panic after awaited ask: ask ran immediately, staged writes roll back.
    let aperr = rt.block_on(f.async_op.ask(AsyncOp::PanicAfterAwait { n: 66 })).unwrap();
    assert!(
        matches!(aperr, Err(CallError::Crashed(_))),
        "expected Crashed, got {aperr:?}"
    );
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.slow_hits.load(Ordering::SeqCst), 2);
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 10 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 10 }));
    assert_eq!(rt.log_entries(f.log).len(), 1);
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // Follow-up async commit succeeds and keeps log sequence numbers contiguous.
    let ok = rt
        .block_on(f.async_op.ask(AsyncOp::Commit { n: 20 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ok, 20);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(f.st.get().unwrap(), Some(AtomSt { n: 20 }));
    assert_eq!(rt.family_get(f.fam, "v"), Some(AtomFam { n: 20 }));
    assert_eq!(
        rt.log_entries(f.log),
        vec![(1, AtomLog { n: 10 }), (2, AtomLog { n: 20 })]
    );
    assert_eq!(f.sink_log.get().unwrap(), Some(SinkLog(vec![10, 20])));
    assert_eq!(f.ev_log.get().unwrap(), Some(EvLog(vec![10, 20])));

    rt.remove(h);
    rt.shutdown();
}

#[test]
fn native_group_commits_never_produce_torn_reads_across_threads() {
    let rt = Runtime::builder().native_workers(4).module_workers(0).build();

    // Atomic native commits: 2,500 updates with 3 concurrent readers observe zero torn pairs.
    {
        let hits = Arc::new(AtomicU64::new(0));
        let (h, f) = rt.add(AtomPlugin { slow_hits: hits }, ()).expect("AtomPlugin");
        let _ = rt
            .block_on(f.sync_op.ask(SyncOp::Commit { n: 1, remove_key: None }))
            .unwrap()
            .unwrap()
            .unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let torn = Arc::new(AtomicU64::new(0));
        let obs = Arc::new(AtomicU64::new(0));
        let start = Arc::new(Barrier::new(4));

        let mut readers = Vec::new();
        for _ in 0..3 {
            let rt_r = rt.clone();
            let st_r = f.st;
            let fam_r = f.fam;
            let done_r = done.clone();
            let torn_r = torn.clone();
            let obs_r = obs.clone();
            let bar = start.clone();
            readers.push(std::thread::spawn(move || {
                bar.wait();
                while !done_r.load(Ordering::Acquire) {
                    let snap = rt_r.snapshot().state(st_r).family(fam_r).capture();
                    let s_n = snap.get(st_r).map(|v| v.n).unwrap_or(0);
                    let f_n = snap.family_get(fam_r, "v").map(|v| v.n);
                    obs_r.fetch_add(1, Ordering::Relaxed);
                    if f_n != Some(s_n) {
                        torn_r.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }

        start.wait();
        for k in 2..=2_500u64 {
            let got = rt
                .block_on(f.sync_op.ask(SyncOp::Commit { n: k, remove_key: None }))
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(got, k);
        }
        done.store(true, Ordering::Release);
        for th in readers {
            th.join().expect("reader thread");
        }
        assert!(obs.load(Ordering::Relaxed) >= 500, "readers did not run concurrently");
        assert_eq!(torn.load(Ordering::Relaxed), 0, "atomic commits produced torn reads");
        rt.remove(h);
    }

    // Negative control: splitting state and family writes across two actors produces torn pairs.
    {
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "atom-neg/St@1", key = ())]
        struct NegSt(u64);
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "atom-neg/Fam@1", key = String)]
        struct NegFam(u64);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "atom-neg/SetSt@1", key = (), reply = ())]
        struct NegSetSt(u64);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "atom-neg/SetFam@1", key = (), reply = ())]
        struct NegSetFam(u64);

        struct NegPlugin;
        struct NegFace {
            st: Read<NegSt>,
            fam: FamilyRead<NegFam>,
            set_st: To<NegSetSt>,
            set_fam: To<NegSetFam>,
        }
        impl Plugin for NegPlugin {
            type Face = NegFace;
            fn build(self, _k: Key, s: &mut Setup) -> Result<NegFace, SetupError> {
                let st = s.state_with((), NegSt(1));
                let fam = s.family_slot::<NegFam>(());
                let set_st = s.message::<NegSetSt>(());
                let set_fam = s.message::<NegSetFam>(());
                s.group(st)
                    .on(set_st, |m: In<NegSetSt>, v: &mut NegSt| {
                        v.0 = m.0;
                    })
                    .finish();
                s.actor(
                    |m: In<NegSetFam>, f: FamilySlot<NegFam>| {
                        let _ = f.put("v", NegFam(m.0));
                    },
                    (set_fam, fam),
                );
                Ok(NegFace {
                    st: st.read_only(),
                    fam: fam.read_only(),
                    set_st,
                    set_fam,
                })
            }
        }

        let (h_neg, neg) = rt.add(NegPlugin, ()).expect("NegPlugin");
        rt.block_on(neg.set_fam.ask(NegSetFam(1))).unwrap().unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let torn_control = Arc::new(AtomicU64::new(0));
        let start = Arc::new(Barrier::new(4));

        let mut readers = Vec::new();
        for _ in 0..3 {
            let rt_r = rt.clone();
            let st_r = neg.st;
            let fam_r = neg.fam;
            let done_r = done.clone();
            let torn_r = torn_control.clone();
            let bar = start.clone();
            readers.push(std::thread::spawn(move || {
                bar.wait();
                while !done_r.load(Ordering::Acquire) {
                    let snap = rt_r.snapshot().state(st_r).family(fam_r).capture();
                    let s_n = snap.get(st_r).map(|v| v.0).unwrap_or(0);
                    let f_n = snap.family_get(fam_r, "v").map(|v| v.0);
                    if f_n != Some(s_n) {
                        torn_r.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }

        start.wait();
        for k in 2..=1_000u64 {
            rt.block_on(neg.set_st.ask(NegSetSt(k))).unwrap().unwrap();
            rt.block_on(neg.set_fam.ask(NegSetFam(k))).unwrap().unwrap();
        }
        done.store(true, Ordering::Release);
        for th in readers {
            th.join().expect("neg reader");
        }
        assert!(
            torn_control.load(Ordering::Relaxed) > 0,
            "negative control failed to detect torn reads when state and family commit separately"
        );
        rt.remove(h_neg);
    }

    rt.shutdown();
}

#[test]
fn native_await_point_crash_sweep_catches_emit_before_persist() {
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash-nat/Out@1", key = (), reply = ())]
    struct CrashOut {
        id: u64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash-nat/Put@1", key = (), reply = ())]
    struct RecordPut {
        id: u64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash-nat/Cmd@1", key = (), reply = Result<u64, CallError>)]
    enum CrashCmd {
        BuggyEmitThenPersist { id: u64 },
        SafePersistThenEmit { id: u64 },
    }

    struct CrashPlugin {
        emitted: Arc<parking_lot::Mutex<BTreeSet<u64>>>,
        persisted: Arc<parking_lot::Mutex<BTreeSet<u64>>>,
    }
    impl Plugin for CrashPlugin {
        type Face = To<CrashCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<CrashCmd>, SetupError> {
            let out = s.message::<CrashOut>(());
            let emitted = self.emitted;
            s.actor(
                move |m: In<CrashOut>| -> Reply<()> {
                    emitted.lock().insert(m.id);
                    Reply(())
                },
                out,
            );
            let put = s.message::<RecordPut>(());
            let persisted = self.persisted;
            s.actor(
                move |m: In<RecordPut>| -> Reply<()> {
                    persisted.lock().insert(m.id);
                    Reply(())
                },
                put,
            );
            let cmd = s.message::<CrashCmd>(());
            s.actor(
                |m: In<CrashCmd>, out: To<CrashOut>, put: To<RecordPut>| async move {
                    match m.into_inner() {
                        CrashCmd::BuggyEmitThenPersist { id } => {
                            let _ = out.ask(CrashOut { id }).await;
                            let _ = put.ask(RecordPut { id }).await;
                            Reply(Ok::<u64, CallError>(id))
                        }
                        CrashCmd::SafePersistThenEmit { id } => {
                            let _ = put.ask(RecordPut { id }).await;
                            let _ = out.ask(CrashOut { id }).await;
                            Reply(Ok::<u64, CallError>(id))
                        }
                    }
                },
                (cmd, out, put),
            );
            Ok(cmd)
        }
    }

    let run_sweep = |buggy: bool| -> (usize, usize) {
        let rt0 = Runtime::stepped(310);
        let em0 = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let per0 = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let (_hp, cmd0) = rt0
            .add(
                CrashPlugin {
                    emitted: em0,
                    persisted: per0,
                },
                (),
            )
            .expect("crash");
        let _ = rt0.run_until_settled(1_000);
        rt0.clear_await_points();
        let req = if buggy {
            CrashCmd::BuggyEmitThenPersist { id: 1 }
        } else {
            CrashCmd::SafePersistThenEmit { id: 1 }
        };
        let _ = rt0.block_on(cmd0.ask(req)).unwrap();
        let pts: Vec<_> = rt0
            .await_points()
            .into_iter()
            .filter(|p| p.kind == AwaitPointKind::TaskSuspend || p.kind == AwaitPointKind::TaskResume)
            .collect();
        assert!(pts.len() >= 2, "expected multiple await points: {pts:?}");
        rt0.shutdown();

        let mut violations = 0usize;
        for pt in &pts {
            let target_actor = pt.actor_id;
            let target_await = pt.await_index;
            let target_kind = pt.kind;

            let rt = Runtime::stepped(310);
            let em = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
            let per = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
            let (_hp, cmd) = rt
                .add(
                    CrashPlugin {
                        emitted: em.clone(),
                        persisted: per.clone(),
                    },
                    (),
                )
                .expect("crash");
            let _ = rt.run_until_settled(1_000);

            rt.set_await_hook(move |ap| {
                if ap.actor_id == target_actor && ap.await_index == target_await && ap.kind == target_kind {
                    CrashAction::Crash("injected-await-crash".into())
                } else {
                    CrashAction::Continue
                }
            });

            let req = if buggy {
                CrashCmd::BuggyEmitThenPersist { id: 1 }
            } else {
                CrashCmd::SafePersistThenEmit { id: 1 }
            };
            let _ = rt.block_on(cmd.ask(req));
            let _ = rt.run_until_settled(1_000);

            if em.lock().contains(&1) && !per.lock().contains(&1) {
                violations += 1;
            }
            rt.shutdown();
        }
        (pts.len(), violations)
    };

    let (buggy_pts, buggy_violations) = run_sweep(true);
    assert!(
        buggy_violations >= 1,
        "await-point crash sweep must catch emit-before-persist (swept {buggy_pts} points)"
    );
    let (safe_pts, safe_violations) = run_sweep(false);
    assert_eq!(
        safe_violations, 0,
        "persist-before-emit must survive every await point (swept {safe_pts} points)"
    );
}
