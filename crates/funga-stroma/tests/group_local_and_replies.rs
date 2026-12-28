//! Setup-time rejection of outer `Result<Reply<Result<T, E>>, E2>`, group-scoped `Local` sharing
//! and crash reset, per-handler `Local` rejection on groups, and periodic vs one-shot timer classes.
use funga_stroma::{
    CallError, Emit, Event, EventRead, In, Inputs, Key, Local, Message, Plugin, Read, Reply, Runtime, SettleOutcome,
    Setup, SetupError, State, To, Watch, local_default,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[test]
fn result_reply_outer_error_is_rejected_at_setup() {
    #[derive(Debug, Clone, Default, State)]
    #[state(name = "res-rep/St@1", key = String)]
    struct St(u32);

    #[derive(Debug, Clone, Copy, Message)]
    #[message(name = "res-rep/Op@1", key = String, reply = Result<u32, String>)]
    struct ResOp(u32);

    // Positive twin: Reply<Result<u32, String>> and Result<Reply<Result<u32, String>>, CallError>.
    struct GoodResPlugin;
    impl Plugin for GoodResPlugin {
        type Face = (To<ResOp>, To<ResOp>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let st = s.state::<St>("ok");
            let op_sync = s.message::<ResOp>("sync");
            let op_async = s.message::<ResOp>("async");
            s.group(st)
                .on(op_sync, |m: In<ResOp>, s: &mut St| -> Reply<Result<u32, String>> {
                    if m.0 == 0 {
                        Reply(Err("zero".into()))
                    } else {
                        s.0 += m.0;
                        Reply(Ok(s.0))
                    }
                });
            async fn good_async_res(m: In<ResOp>) -> Result<Reply<Result<u32, String>>, CallError> {
                if m.0 == 0 {
                    Ok(Reply(Err("async-zero".into())))
                } else {
                    Ok(Reply(Ok(m.0 * 10)))
                }
            }
            s.actor(good_async_res, op_async);
            Ok((op_sync, op_async))
        }
    }

    let rt = Runtime::stepped(5019);
    let (h_ok, (op_sync, op_async)) = rt.add(GoodResPlugin, "ok").expect("GoodResPlugin");
    assert_eq!(rt.block_on(op_sync.ask(ResOp(0))).unwrap().unwrap(), Err("zero".into()));
    assert_eq!(rt.block_on(op_sync.ask(ResOp(5))).unwrap().unwrap(), Ok(5));
    assert_eq!(
        rt.block_on(op_async.ask(ResOp(0))).unwrap().unwrap(),
        Err("async-zero".into())
    );
    assert_eq!(rt.block_on(op_async.ask(ResOp(3))).unwrap().unwrap(), Ok(30));
    rt.remove(h_ok);

    // Outer Result<Reply<Result<T, E>>, String> is rejected at setup on both actor and group.
    struct OuterErrorPlugin;
    impl Plugin for OuterErrorPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let op = s.message::<ResOp>("bad-actor");
            s.actor(
                |m: In<ResOp>| -> Result<Reply<Result<u32, String>>, String> {
                    if m.0 == 0 {
                        Err("escaped-as-handler-err".into())
                    } else {
                        Ok(Reply(Ok(m.0)))
                    }
                },
                op,
            );
            Ok(())
        }
    }
    let err_a = rt
        .add(OuterErrorPlugin, "bad-a")
        .err()
        .expect("actor returning outer Result<Reply<Result<T, E>>, String> must fail setup");
    assert!(err_a.to_string().contains("Result<T, E>"), "got: {err_a}");

    struct BadGroupResPlugin;
    impl Plugin for BadGroupResPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state::<St>("g");
            let op = s.message::<ResOp>("bad-group");
            s.group(st).on(
                op,
                |m: In<ResOp>, _s: &mut St| -> Result<Reply<Result<u32, String>>, &'static str> {
                    if m.0 == 0 {
                        Err("escaped-group-err")
                    } else {
                        Ok(Reply(Ok(m.0)))
                    }
                },
            );
            Ok(())
        }
    }
    let err_g = rt
        .add(BadGroupResPlugin, "bad-g")
        .err()
        .expect("group returning outer Result<Reply<Result<T, E>>, &str> must fail setup");
    assert!(err_g.to_string().contains("Result<T, E>"), "got: {err_g}");
    rt.shutdown();
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "grp-loc/HydrateState@1", key = ())]
struct HydrateState {
    persisted_writes: u32,
    last_val: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "grp-loc/HydrateCmd@1", key = (), reply = (bool, String))]
struct HydrateCmd(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "grp-loc/ReadHydrated@1", key = (), reply = (bool, String, u32))]
struct ReadHydratedCmd;

#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "grp-loc/HydrateEv@1", key = ())]
struct HydrateEv(String);

#[derive(Default)]
struct HydrateCache {
    hydrated: bool,
    cached_tag: String,
    local_hits: u32,
}

#[test]
fn group_scoped_local_is_shared_across_handlers_and_resets_on_crash() {
    struct HydEvSrc;
    impl Plugin for HydEvSrc {
        type Face = Emit<HydrateEv>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Emit<HydrateEv>, SetupError> {
            Ok(s.event::<HydrateEv>(()))
        }
    }

    struct HydrationPlugin {
        hydrate_ev: EventRead<HydrateEv>,
    }
    struct HydrationFace {
        hydrate: To<HydrateCmd>,
        read: To<ReadHydratedCmd>,
    }
    impl Plugin for HydrationPlugin {
        type Face = HydrationFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<HydrationFace, SetupError> {
            let state = s.state::<HydrateState>(());
            let hydrate = s.message::<HydrateCmd>(());
            let read = s.message::<ReadHydratedCmd>(());
            s.group(state)
                .local_default::<HydrateCache>()
                .on(
                    hydrate,
                    |m: In<HydrateCmd>,
                     st: &mut HydrateState,
                     mut cache: Local<HydrateCache>|
                     -> Reply<(bool, String)> {
                        let val = m.into_inner().0;
                        let was = cache.hydrated;
                        cache.hydrated = true;
                        cache.cached_tag = val.clone();
                        cache.local_hits = cache.local_hits.saturating_add(1);
                        st.persisted_writes = st.persisted_writes.saturating_add(1);
                        st.last_val = val;
                        Reply((was, cache.cached_tag.clone()))
                    },
                )
                .on(
                    read,
                    |_m: In<ReadHydratedCmd>,
                     _st: &mut HydrateState,
                     mut cache: Local<HydrateCache>|
                     -> Reply<(bool, String, u32)> {
                        cache.local_hits = cache.local_hits.saturating_add(1);
                        Reply((cache.hydrated, cache.cached_tag.clone(), cache.local_hits))
                    },
                )
                .on(
                    self.hydrate_ev,
                    |ev: In<HydrateEv>, st: &mut HydrateState, mut cache: Local<HydrateCache>| {
                        let val = ev.into_inner().0;
                        cache.hydrated = true;
                        cache.cached_tag = val.clone();
                        cache.local_hits = cache.local_hits.saturating_add(1);
                        st.last_val = val;
                    },
                );
            Ok(HydrationFace { hydrate, read })
        }
    }

    // Message, read, and event handlers share one group-scoped Local.
    {
        let rt = Runtime::stepped(5022);
        let (h_ev, ev_tx) = rt.add(HydEvSrc, "hev").expect("HydEvSrc");
        let (h_hyd, hf) = rt
            .add(
                HydrationPlugin {
                    hydrate_ev: ev_tx.read_only(),
                },
                "hyd",
            )
            .expect("HydrationPlugin");

        assert_eq!(
            rt.block_on(hf.read.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (false, "".into(), 1)
        );
        assert_eq!(
            rt.block_on(hf.hydrate.ask(HydrateCmd("room-ready".into())))
                .unwrap()
                .unwrap(),
            (false, "room-ready".into())
        );
        assert_eq!(
            rt.block_on(hf.read.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (true, "room-ready".into(), 3)
        );
        ev_tx.emit(HydrateEv("from-event".into())).unwrap();
        let _ = rt.run_until_settled(2_000);
        assert_eq!(
            rt.block_on(hf.read.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (true, "from-event".into(), 5)
        );
        rt.remove(h_hyd);
        rt.remove(h_ev);
        rt.shutdown();
    }

    // Async handlers with #[derive(Inputs)] deps and a mixed non-Local handler in one group.
    {
        #[derive(Debug, Clone, Default, State)]
        #[state(name = "grp-loc/AsyncSt@1", key = ())]
        struct AsyncSt(u32);
        #[derive(Debug, Clone, Copy, Message)]
        #[message(name = "grp-loc/AsyncHyd@1", key = (), reply = (bool, u32))]
        struct AsyncHyd(u32);
        #[derive(Debug, Clone, Copy, Message)]
        #[message(name = "grp-loc/AsyncNoLoc@1", key = (), reply = u32)]
        struct AsyncNoLoc(u32);
        #[derive(Debug, Clone, Copy, Message)]
        #[message(name = "grp-loc/Echo@1", key = (), reply = u32)]
        struct Echo(u32);
        #[derive(Default)]
        struct AsyncCache {
            hydrated: bool,
            sum: u32,
        }
        #[derive(Inputs)]
        struct AsyncDeps {
            echo: To<Echo>,
        }
        async fn on_hyd(
            m: In<AsyncHyd>,
            st: &mut AsyncSt,
            mut cache: Local<AsyncCache>,
            deps: AsyncDeps,
        ) -> Result<Reply<(bool, u32)>, CallError> {
            let v = deps.echo.ask(Echo(m.0)).await?;
            let was = cache.hydrated;
            cache.hydrated = true;
            cache.sum += v;
            st.0 += v;
            Ok(Reply((was, cache.sum)))
        }
        async fn on_no_loc(m: In<AsyncNoLoc>, st: &mut AsyncSt, deps: AsyncDeps) -> Result<Reply<u32>, CallError> {
            let v = deps.echo.ask(Echo(m.0)).await?;
            st.0 += v;
            Ok(Reply(st.0))
        }
        struct AsyncGrpPlugin;
        impl Plugin for AsyncGrpPlugin {
            type Face = (To<AsyncHyd>, To<AsyncNoLoc>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let st = s.state::<AsyncSt>(());
                let hyd = s.message::<AsyncHyd>(());
                let noloc = s.message::<AsyncNoLoc>(());
                let echo = s.message::<Echo>(());
                s.actor(|m: In<Echo>| -> Reply<u32> { Reply(m.0 * 2) }, echo);
                let deps = AsyncDepsWiring { echo };
                s.group(st)
                    .local_default::<AsyncCache>()
                    .on_with(hyd, on_hyd, deps)
                    .on_with(noloc, on_no_loc, deps);
                Ok((hyd, noloc))
            }
        }
        let rt = Runtime::stepped(5027);
        let (h, (hyd, noloc)) = rt.add(AsyncGrpPlugin, "ag").expect("AsyncGrpPlugin");
        assert_eq!(rt.block_on(hyd.ask(AsyncHyd(3))).unwrap().unwrap(), (false, 6));
        assert_eq!(rt.block_on(hyd.ask(AsyncHyd(4))).unwrap().unwrap(), (true, 14));
        assert_eq!(rt.block_on(noloc.ask(AsyncNoLoc(5))).unwrap().unwrap(), 24);
        rt.remove(h);
        rt.shutdown();
    }

    // A crash resets the group-scoped Local while preserving committed State.
    {
        #[derive(Debug, Clone, Default, State)]
        #[state(name = "grp-loc/CrashSt@1", key = ())]
        struct CrashSt(u32);
        #[derive(Debug, Clone, Copy, Message)]
        #[message(name = "grp-loc/SetOrCrash@1", key = (), reply = u32)]
        struct SetOrCrash(bool);
        #[derive(Debug, Clone, Copy, Message)]
        #[message(name = "grp-loc/ReadLoc@1", key = (), reply = u32)]
        struct ReadLoc;

        struct CrashGrpPlugin;
        impl Plugin for CrashGrpPlugin {
            type Face = (To<SetOrCrash>, To<ReadLoc>, Read<CrashSt>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let st = s.state::<CrashSt>(());
                let m1 = s.message::<SetOrCrash>(());
                let m2 = s.message::<ReadLoc>(());
                s.group(st)
                    .local_default::<u32>()
                    .on(
                        m1,
                        |m: In<SetOrCrash>, s: &mut CrashSt, mut loc: Local<u32>| -> Reply<u32> {
                            if m.0 {
                                panic!("intentional-group-crash");
                            }
                            s.0 += 1;
                            *loc += 10;
                            Reply(*loc)
                        },
                    )
                    .on(m2, |_: In<ReadLoc>, _: &mut CrashSt, loc: Local<u32>| -> Reply<u32> {
                        Reply(*loc)
                    });
                Ok((m1, m2, st.read_only()))
            }
        }
        let rt = Runtime::stepped(5023);
        let (h_cg, (m1, m2, st_r)) = rt.add(CrashGrpPlugin, "cg").expect("CrashGrpPlugin");
        assert_eq!(rt.block_on(m1.ask(SetOrCrash(false))).unwrap().unwrap(), 10);
        assert_eq!(rt.block_on(m2.ask(ReadLoc)).unwrap().unwrap(), 10);
        let crash_res = rt.block_on(m1.ask(SetOrCrash(true))).unwrap();
        assert!(matches!(crash_res, Err(CallError::Crashed(_))));
        assert_eq!(st_r.get().unwrap().unwrap().0, 1);
        assert_eq!(rt.block_on(m2.ask(ReadLoc)).unwrap().unwrap(), 0);
        rt.remove(h_cg);
        rt.shutdown();
    }
}

#[test]
fn per_handler_local_on_group_is_rejected_at_setup() {
    struct BadPerHandlerLocal;
    impl Plugin for BadPerHandlerLocal {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state::<HydrateState>(());
            let cmd = s.message::<HydrateCmd>(());
            s.group(st).on_with(
                cmd,
                |m: In<HydrateCmd>, st: &mut HydrateState, mut n: Local<u32>| -> Reply<(bool, String)> {
                    *n += 1;
                    st.last_val = m.into_inner().0;
                    Reply((true, st.last_val.clone()))
                },
                (local_default::<u32>(),),
            );
            Ok(())
        }
    }
    let rt = Runtime::stepped(5025);
    let err = rt
        .add(BadPerHandlerLocal, "bad-loc")
        .err()
        .expect("per-handler Local on group must fail setup");
    let msg = err.to_string();
    assert!(
        msg.contains("local_default") || msg.contains("local_with"),
        "got: {msg}"
    );
    rt.shutdown();

    struct BadExtraLocal;
    impl Plugin for BadExtraLocal {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state::<HydrateState>(());
            let cmd = s.message::<HydrateCmd>(());
            s.group(st).local_default::<u32>().on_with(
                cmd,
                |m: In<HydrateCmd>,
                 st: &mut HydrateState,
                 _g: Local<u32>,
                 mut extra: Local<u64>|
                 -> Reply<(bool, String)> {
                    *extra += 1;
                    st.last_val = m.into_inner().0;
                    Reply((true, st.last_val.clone()))
                },
                (local_default::<u64>(),),
            );
            Ok(())
        }
    }
    let rt2 = Runtime::stepped(5026);
    let err2 = rt2
        .add(BadExtraLocal, "bad-loc2")
        .err()
        .expect("extra per-handler Local on .local_default group must fail setup");
    let msg2 = err2.to_string();
    assert!(
        msg2.contains("local_default") || msg2.contains("local_with"),
        "got: {msg2}"
    );
    rt2.shutdown();
}

#[test]
fn periodic_and_oneshot_timers_report_separately_in_stepped_settle() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "tm-cls/On@1", key = ())]
    struct PeriodicOn(bool);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "tm-cls/Kick@1", key = (), reply = ())]
    struct KickOneShot;

    struct TimerPlugin {
        periodic_ticks: Arc<AtomicU64>,
        oneshot_ticks: Arc<AtomicU64>,
    }
    impl Plugin for TimerPlugin {
        type Face = To<KickOneShot>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<KickOneShot>, SetupError> {
            let on = s.state_with((), PeriodicOn(true));
            let ko = s.message::<KickOneShot>(());
            let pt = self.periodic_ticks;
            s.actor(
                move |_on: Watch<PeriodicOn>| {
                    let pt = pt.clone();
                    async move {
                        loop {
                            if funga_stroma::sleep_periodic(Duration::from_millis(100)).await.is_err() {
                                break;
                            }
                            pt.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                },
                on.read_only(),
            );
            let ot = self.oneshot_ticks;
            s.actor(
                move |_m: In<KickOneShot>| {
                    let ot = ot.clone();
                    async move {
                        if funga_stroma::sleep(Duration::from_millis(250)).await.is_ok() {
                            ot.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                },
                ko,
            );
            Ok(ko)
        }
    }

    let rt = Runtime::stepped(312);
    let pt = Arc::new(AtomicU64::new(0));
    let ot = Arc::new(AtomicU64::new(0));
    let (h, kick_o) = rt
        .add(
            TimerPlugin {
                periodic_ticks: pt.clone(),
                oneshot_ticks: ot.clone(),
            },
            (),
        )
        .expect("TimerPlugin");

    let _ = kick_o.try_send(KickOneShot);

    let o0 = rt.run_until_settled(1_000);
    assert!(
        matches!(
            o0,
            SettleOutcome::Settled {
                pending_oneshot_timers: 1,
                pending_periodic_timers: 1,
                pending_timers: 2,
                ..
            }
        ),
        "initial settle must separate 1 one-shot and 1 periodic timer: {o0:?}"
    );
    assert!(!o0.is_quiescent_except_periodic());

    let o1 = rt.advance_by(Duration::from_millis(300), 5_000);
    assert_eq!(ot.load(Ordering::SeqCst), 1);
    assert_eq!(pt.load(Ordering::SeqCst), 3);
    assert!(
        matches!(
            o1,
            SettleOutcome::Settled {
                pending_oneshot_timers: 0,
                pending_periodic_timers: 1,
                pending_timers: 1,
                pending_replies: 0,
                ..
            }
        ),
        "after one-shot fires, only periodic timer remains: {o1:?}"
    );
    assert!(o1.is_quiescent_except_periodic());

    rt.remove(h);
    rt.shutdown();
}
