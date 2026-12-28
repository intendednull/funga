//! Module periodic vs one-shot timers, `Setup::every` atomic ticks, refusal of timer waits with
//! uncommitted writes, `Setup::after` / `funga_stroma::after`, `staged_suspensions`, and
//! monotonic vs wall clock jumps.
use funga_stroma::{
    CallError, Emit, Event, FamilyRead, FamilySlot, In, Key, Message, Plugin, Read, Reply, Runtime, SettleOutcome,
    Setup, SetupError, State, To, Watch,
};
use funga_stroma_host::core_plugins::{CorePlugins, TimeReq, WallNowReq};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status};
use module_tests::wasm;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use test_data_types::TimeCmd;
use test_ops_types::{HostileAttackCmd, HostileHoldReq, HostileSinkMsg, TimerCmd, TimerTicks};
use test_timers::{
    AfterFiredState, BadGroupLoopCmd, BadLoopItem, BadMsgLoopCmd, BadOneShotGroupCmd, MountAfterSubCmd, PeriodicWorkEv,
    PeriodicWorkItem, PeriodicWorkPing, PeriodicWorkState, TriggerBadWatchCmd,
};

#[test]
fn module_periodic_and_oneshot_timers_report_separately_in_stepped_settle() {
    let rt = Runtime::stepped(313);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    host.grants().grant("ops-tm", "core/Now@1", Dir::Service, None, "test");
    for (k, d) in [
        ("atomic-ext/Ping@1", Dir::Call),
        ("atomic-ext/Slow@1", Dir::Call),
        ("crash-ext/Out@1", Dir::Call),
        ("crash-ext/RecordPut@1", Dir::Call),
        ("net/Send@1", Dir::Call),
        ("net/Recv@1", Dir::Subscribe),
    ] {
        host.grants().grant("ops-tm", k, d, None, "test");
    }

    struct WasmTimerCli;
    impl Plugin for WasmTimerCli {
        type Face = (To<TimerCmd>, Read<TimerTicks>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((
                s.import_message_from::<TimerCmd>("ops-tm", ()),
                s.import_state_from::<TimerTicks>("ops-tm", ()),
            ))
        }
    }
    let (h_cli, (cmd, ticks)) = rt.add(WasmTimerCli, ()).expect("WasmTimerCli");

    let loaded = host
        .load(&wasm("test-runtime-ops"), &eng, &arr, load_opts("ops-tm"))
        .expect("load ops-tm");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    rt.block_on(cmd.ask(TimerCmd::StartPeriodic { period_ms: 100 }))
        .unwrap()
        .unwrap();
    rt.block_on(cmd.ask(TimerCmd::StartOneShot { delay_ms: 250 }))
        .unwrap()
        .unwrap();
    let o0 = rt.run_until_settled(5_000);
    assert!(
        matches!(
            o0,
            SettleOutcome::Settled {
                pending_oneshot_timers,
                pending_periodic_timers,
                ..
            } if pending_oneshot_timers >= 1 && pending_periodic_timers >= 1
        ),
        "initial settle must show both oneshot and periodic timers: {o0:?}"
    );

    let o1 = rt.advance_by(Duration::from_millis(320), 10_000);
    let t = ticks.get().unwrap().expect("TimerTicks");
    assert_eq!(t.oneshot, 1, "one-shot timer must fire once: {t:?}");
    assert!(t.periodic >= 2, "periodic timer must tick repeatedly: {t:?}");
    assert!(
        matches!(
            o1,
            SettleOutcome::Settled {
                pending_oneshot_timers: 0,
                pending_periodic_timers,
                ..
            } if pending_periodic_timers >= 1
        ),
        "after one-shot finishes, only periodic timers should remain: {o1:?}"
    );
    assert!(o1.is_quiescent_except_periodic());

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "every-nat/Tick@1", key = (), reply = ())]
struct NatPeriodicTick;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "every-nat/WorkState@1", key = ())]
struct NatPeriodicWorkState {
    ticks: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "every-nat/WorkItem@1", key = String)]
struct NatPeriodicWorkItem {
    tick: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Event)]
#[event(name = "every-nat/WorkEv@1", key = ())]
struct NatPeriodicWorkEv {
    tick: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "every-nat/BadMsg@1", key = (), reply = Result<(), CallError>)]
struct NatBadMsgLoop;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "every-nat/BadGroup@1", key = (), reply = Result<(), CallError>)]
struct NatBadGroupLoop;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "every-nat/WatchTrig@1", key = ())]
struct NatWatchTrig(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "every-nat/WatchTrigCmd@1", key = (), reply = ())]
struct NatWatchTrigCmd(u64);

#[test]
fn setup_every_commits_periodically_and_uncommitted_periodic_waits_fail() {
    let rt = Runtime::stepped(1308);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let _ = rt.run_until_settled(5_000);
    let base_periodic = rt.pending_periodic_timers();
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Zero-duration Setup::every fails setup cleanly.
    struct ZeroEveryPlugin;
    impl Plugin for ZeroEveryPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let t = s.private_message::<NatPeriodicTick>(());
            s.every(Duration::ZERO, t, NatPeriodicTick);
            Ok(())
        }
    }
    assert!(rt.add(ZeroEveryPlugin, "zero-every").is_err());

    let nat_pings = Arc::new(parking_lot::Mutex::new(Vec::<u64>::new()));
    let wasm_pings = Arc::new(parking_lot::Mutex::new(Vec::<u64>::new()));
    let watch_err_seen = Arc::new(parking_lot::Mutex::new(None::<String>));

    // Part A: native Setup::every and all 3 looping handler refusals (message, group, watch).
    struct NatPeriodicPlugin {
        pings: Arc<parking_lot::Mutex<Vec<u64>>>,
        watch_err: Arc<parking_lot::Mutex<Option<String>>>,
    }
    struct NatPeriodicFace {
        work_st: Read<NatPeriodicWorkState>,
        work_fam: FamilyRead<NatPeriodicWorkItem>,
        bad_msg: To<NatBadMsgLoop>,
        bad_group: To<NatBadGroupLoop>,
        watch_cmd: To<NatWatchTrigCmd>,
    }
    impl Plugin for NatPeriodicPlugin {
        type Face = NatPeriodicFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NatPeriodicFace, SetupError> {
            let work_st = s.state_with((), NatPeriodicWorkState::default());
            let work_fam = s.family_slot::<NatPeriodicWorkItem>(());
            let work_ev = s.event::<NatPeriodicWorkEv>(());
            let tick = s.private_message::<NatPeriodicTick>(());
            let bad_group = s.message::<NatBadGroupLoop>(());

            let ping_slot = s.private_message::<PeriodicWorkPing>(());
            let pings = self.pings;
            s.actor(
                move |m: In<PeriodicWorkPing>| {
                    pings.lock().push(m.tick);
                },
                ping_slot,
            );

            async fn nat_bad_group_handler(
                _m: In<NatBadGroupLoop>,
                st: &mut NatPeriodicWorkState,
            ) -> Result<Reply<Result<(), CallError>>, CallError> {
                st.ticks += 999;
                funga_stroma::sleep_periodic(Duration::from_millis(50)).await?;
                Ok(Reply(Ok(())))
            }

            s.group(work_st)
                .on_with(
                    tick,
                    |_m: In<NatPeriodicTick>,
                     st: &mut NatPeriodicWorkState,
                     fam: FamilySlot<NatPeriodicWorkItem>,
                     ev: Emit<NatPeriodicWorkEv>,
                     p: To<PeriodicWorkPing>| {
                        st.ticks += 1;
                        let n = st.ticks;
                        let _ = fam.put(format!("n{n}"), NatPeriodicWorkItem { tick: n });
                        let _ = ev.emit(NatPeriodicWorkEv { tick: n });
                        let _ = p.try_send(PeriodicWorkPing { tick: n });
                    },
                    (work_fam, work_ev, ping_slot),
                )
                .on(bad_group, nat_bad_group_handler)
                .finish();

            s.every(Duration::from_millis(50), tick, NatPeriodicTick);

            let bad_fam = s.family_slot::<BadLoopItem>("nat-bad");
            let bad_msg = s.message::<NatBadMsgLoop>(());
            s.actor(
                |_m: In<NatBadMsgLoop>, fam: FamilySlot<BadLoopItem>, p: To<PeriodicWorkPing>| async move {
                    let _ = fam.put("bad".to_string(), BadLoopItem { tick: 777 });
                    let _ = p.try_send(PeriodicWorkPing { tick: 777 });
                    funga_stroma::sleep_periodic(Duration::from_millis(50)).await?;
                    Ok::<Reply<Result<(), CallError>>, CallError>(Reply(Ok(())))
                },
                (bad_msg, bad_fam, ping_slot),
            );

            let watch_trig = s.private_state_with((), NatWatchTrig(0));
            let watch_cmd = s.message::<NatWatchTrigCmd>(());
            s.group(watch_trig)
                .on(
                    watch_cmd,
                    |m: In<NatWatchTrigCmd>, st: &mut NatWatchTrig| -> Reply<()> {
                        st.0 = m.0;
                        Reply(())
                    },
                )
                .finish();
            let we = self.watch_err;
            s.actor(
                move |w: Watch<NatWatchTrig>, p: To<PeriodicWorkPing>, ev: Emit<NatPeriodicWorkEv>| {
                    let we = we.clone();
                    async move {
                        if w.0 == 0 {
                            return Ok::<(), CallError>(());
                        }
                        let _ = p.try_send(PeriodicWorkPing { tick: 888 });
                        let _ = ev.emit(NatPeriodicWorkEv { tick: 888 });
                        if let Err(e) = funga_stroma::sleep_periodic(Duration::from_millis(50)).await {
                            *we.lock() = Some(e.to_string());
                            return Err(e);
                        }
                        Ok(())
                    }
                },
                (watch_trig.read_only(), ping_slot, work_ev),
            );

            Ok(NatPeriodicFace {
                work_st: work_st.read_only(),
                work_fam: work_fam.read_only(),
                bad_msg,
                bad_group,
                watch_cmd,
            })
        }
    }

    let (h_nat, nf) = rt
        .add(
            NatPeriodicPlugin {
                pings: nat_pings.clone(),
                watch_err: watch_err_seen.clone(),
            },
            "nat-every",
        )
        .expect("NatPeriodicPlugin");

    let s0 = rt.run_until_settled(5_000);
    assert!(s0.is_quiescent_except_periodic(), "got {s0:?}");
    assert_eq!(rt.pending_oneshot_timers(), 0);
    assert!(rt.pending_periodic_timers() >= 1);
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 0);

    for expected in 1..=3u64 {
        let out = rt.advance_by(Duration::from_millis(50), 5_000);
        assert!(out.is_quiescent_except_periodic(), "period {expected}: {out:?}");
        assert_eq!(
            nf.work_st.get().unwrap(),
            Some(NatPeriodicWorkState { ticks: expected })
        );
        assert_eq!(
            rt.family_get(nf.work_fam, format!("n{expected}")),
            Some(NatPeriodicWorkItem { tick: expected })
        );
        assert_eq!(*nat_pings.lock(), (1..=expected).collect::<Vec<_>>());
    }
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 0);

    let bad_msg_res = rt.block_on(nf.bad_msg.ask(NatBadMsgLoop)).unwrap();
    assert!(matches!(
        bad_msg_res,
        Err(CallError::Failed(ref s)) if s.contains("uncommitted") && s.contains("Setup::every")
    ));
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 1);
    assert!(!nat_pings.lock().contains(&777));

    let bad_grp_res = rt.block_on(nf.bad_group.ask(NatBadGroupLoop)).unwrap();
    assert!(matches!(
        bad_grp_res,
        Err(CallError::Failed(ref s)) if s.contains("uncommitted group state")
    ));
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 2);
    assert_eq!(nf.work_st.get().unwrap(), Some(NatPeriodicWorkState { ticks: 3 }));

    rt.block_on(nf.watch_cmd.ask(NatWatchTrigCmd(1))).unwrap().unwrap();
    let _ = rt.run_until_settled(5_000);
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 3);
    assert!(
        watch_err_seen
            .lock()
            .as_deref()
            .is_some_and(|s| s.contains("uncommitted"))
    );
    assert!(!nat_pings.lock().contains(&888));

    rt.remove(h_nat);
    let _ = rt.run_until_settled(5_000);
    assert_eq!(rt.pending_periodic_timers(), base_periodic);

    // Part B: module Setup::every and all 3 looping handler refusals using test-timers.
    struct WasmPingSink {
        pings: Arc<parking_lot::Mutex<Vec<u64>>>,
    }
    impl Plugin for WasmPingSink {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let p = s.message::<PeriodicWorkPing>(());
            let pings = self.pings;
            s.actor(
                move |m: In<PeriodicWorkPing>| {
                    pings.lock().push(m.tick);
                },
                p,
            );
            Ok(())
        }
    }
    let (h_sink, ()) = rt
        .add(
            WasmPingSink {
                pings: wasm_pings.clone(),
            },
            "wasm-ping-sink",
        )
        .expect("WasmPingSink");

    host.grants()
        .grant("timers-every", "timers-ext/Ping@1", Dir::Call, None, "test");

    let loaded = host
        .load(&wasm("test-timers"), &eng, &arr, load_opts("timers-every"))
        .expect("load timers-every");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let ws0 = rt.run_until_settled(5_000);
    assert!(
        matches!(
            ws0,
            SettleOutcome::Settled {
                pending_oneshot_timers: 0,
                pending_replies: 0,
                refused_timer_waits: 3,
                ..
            }
        ) && !ws0.is_quiescent_except_periodic(),
        "got {ws0:?}"
    );
    assert_eq!(rt.pending_oneshot_timers(), 0);
    assert!(rt.pending_periodic_timers() >= 1);

    let wasm_evs: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    struct WasmPeriodicCli {
        evs: Arc<parking_lot::Mutex<Vec<u64>>>,
    }
    struct WasmPeriodicCliFace {
        work_st: Read<PeriodicWorkState>,
        work_fam: FamilyRead<PeriodicWorkItem>,
        bad_msg: To<BadMsgLoopCmd>,
        bad_group: To<BadGroupLoopCmd>,
        trig_watch: To<TriggerBadWatchCmd>,
    }
    impl Plugin for WasmPeriodicCli {
        type Face = WasmPeriodicCliFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<WasmPeriodicCliFace, SetupError> {
            let ev_rd = s.import_event_from::<PeriodicWorkEv>("timers-every", ());
            let evs = self.evs;
            s.actor(
                move |e: In<PeriodicWorkEv>| {
                    evs.lock().push(e.tick);
                },
                ev_rd,
            );
            Ok(WasmPeriodicCliFace {
                work_st: s.import_state_from::<PeriodicWorkState>("timers-every", ()),
                work_fam: s.import_family_from::<PeriodicWorkItem>("timers-every"),
                bad_msg: s.import_message_from::<BadMsgLoopCmd>("timers-every", ()),
                bad_group: s.import_message_from::<BadGroupLoopCmd>("timers-every", ()),
                trig_watch: s.import_message_from::<TriggerBadWatchCmd>("timers-every", ()),
            })
        }
    }
    let (h_wcli, wcli) = rt
        .add(WasmPeriodicCli { evs: wasm_evs.clone() }, "wcli")
        .expect("WasmPeriodicCli");

    let base_ticks = wcli.work_st.get().unwrap().map(|s| s.ticks).unwrap_or(0);
    for step in 1..=3u64 {
        let out = rt.advance_by(Duration::from_millis(50), 5_000);
        assert!(matches!(
            out,
            SettleOutcome::Settled {
                pending_oneshot_timers: 0,
                pending_replies: 0,
                refused_timer_waits: 3,
                ..
            }
        ));
        let expected = base_ticks + step;
        assert_eq!(wcli.work_st.get().unwrap(), Some(PeriodicWorkState { ticks: expected }));
        assert_eq!(
            rt.family_get(wcli.work_fam, format!("t{expected}")),
            Some(PeriodicWorkItem { tick: expected })
        );
    }
    let ticks_before_attacks = wcli.work_st.get().unwrap().unwrap().ticks;
    assert!(wasm_pings.lock().len() >= 3 && wasm_pings.lock().contains(&ticks_before_attacks));
    assert!(wasm_evs.lock().len() >= 3 && wasm_evs.lock().contains(&ticks_before_attacks));
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 3);

    let w_bad_msg = rt.block_on(wcli.bad_msg.ask(BadMsgLoopCmd)).unwrap();
    assert!(matches!(
        w_bad_msg,
        Err(CallError::Failed(ref s)) if s.contains("uncommitted") && s.contains("Setup::every")
    ));
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 4);
    assert_eq!(host.uncommitted_periodic_wait_errors(), 4);
    assert!(!wasm_pings.lock().contains(&777));

    let w_bad_grp = rt.block_on(wcli.bad_group.ask(BadGroupLoopCmd)).unwrap();
    assert!(matches!(
        w_bad_grp,
        Err(CallError::Failed(ref s)) if s.contains("uncommitted group state")
    ));
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 5);
    assert_eq!(
        wcli.work_st.get().unwrap(),
        Some(PeriodicWorkState {
            ticks: ticks_before_attacks
        })
    );

    rt.block_on(wcli.trig_watch.ask(TriggerBadWatchCmd(1)))
        .unwrap()
        .unwrap();
    let _ = rt.run_until_settled(5_000);
    assert_eq!(rt.uncommitted_periodic_wait_errors(), 6);
    assert!(!wasm_pings.lock().contains(&888));
    assert!(!wasm_evs.lock().contains(&888));

    let _ = rt.run_until_settled(5_000);
    let logs = rt.uncommitted_periodic_wait_logs();
    assert_eq!(logs.len(), 6, "logs={logs:?}");
    let log_hist = core
        .log
        .as_ref()
        .expect("LogPlugin")
        .history
        .get()
        .unwrap()
        .unwrap_or_default();
    let in_core_log = log_hist
        .entries
        .iter()
        .filter(|e| e.message.contains("uncommitted") && e.message.contains("Setup::every"))
        .count();
    assert_eq!(in_core_log, 6, "entries={:?}", log_hist.entries);

    host.unload_nowait(&loaded.m);
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    assert_eq!(rt.pending_periodic_timers(), base_periodic);

    rt.remove(h_wcli);
    rt.remove(h_sink);
    rt.remove(h_core);
    let _ = rt.run_until_settled(1_000);
    assert_eq!(rt.pending_periodic_timers(), 0);
    rt.shutdown();
}

#[test]
fn oneshot_sleep_with_staged_writes_fails_while_after_and_asks_work() {
    let rt = Runtime::stepped(1616);
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let sink_got: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    struct SinkPlugin {
        got: Arc<parking_lot::Mutex<Vec<u64>>>,
    }
    struct SinkFace {
        sink: To<HostileSinkMsg>,
        hold: To<HostileHoldReq>,
    }
    impl Plugin for SinkPlugin {
        type Face = SinkFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<SinkFace, SetupError> {
            let sink = s.message::<HostileSinkMsg>(());
            let hold = s.message::<HostileHoldReq>(());
            let got = self.got;
            s.actor(
                move |m: In<HostileSinkMsg>| {
                    got.lock().push(m.0);
                },
                sink,
            );
            s.actor(|m: In<HostileHoldReq>| -> Reply<u64> { Reply(m.0 + 1) }, hold);
            s.after(Duration::from_millis(30), sink, HostileSinkMsg(111))?;
            Ok(SinkFace { sink, hold })
        }
    }
    let (h_sink, sink_face) = rt.add(SinkPlugin { got: sink_got.clone() }, ()).expect("SinkPlugin");

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "after-nat/St@1", key = ())]
    struct NatSt(u64);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/BadGroupSleep@1", key = (), reply = ())]
    struct BadGroupSleep;
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/BadMsgSleep@1", key = (), reply = ())]
    struct BadMsgSleep;
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/CleanSleep@1", key = (), reply = u64)]
    struct CleanSleep;
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/NatAfter@1", key = (), reply = ())]
    struct NatAfter {
        delay_ms: u64,
        tag: u64,
        fail: bool,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/SendAskAsk@1", key = (), reply = u64)]
    struct SendAskAsk(u32);

    struct NatFace {
        st: Read<NatSt>,
        bad_group: To<BadGroupSleep>,
        bad_msg: To<BadMsgSleep>,
        clean_sleep: To<CleanSleep>,
        nat_after: To<NatAfter>,
        send_ask_ask: To<SendAskAsk>,
    }
    struct NatPlugin {
        sink: To<HostileSinkMsg>,
        hold: To<HostileHoldReq>,
    }
    impl Plugin for NatPlugin {
        type Face = NatFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NatFace, SetupError> {
            let st = s.state_with((), NatSt(0));
            let bad_group = s.message::<BadGroupSleep>(());
            let bad_msg = s.message::<BadMsgSleep>(());
            let clean_sleep = s.message::<CleanSleep>(());
            let nat_after = s.message::<NatAfter>(());
            let send_ask_ask = s.message::<SendAskAsk>(());
            async fn on_bad_group(_m: In<BadGroupSleep>, st: &mut NatSt) -> Result<Reply<()>, CallError> {
                st.0 += 1;
                funga_stroma::sleep(Duration::from_millis(10)).await?;
                Ok(Reply(()))
            }
            s.group(st).on(bad_group, on_bad_group).finish();
            s.actor(
                |_m: In<BadMsgSleep>, sink: To<HostileSinkMsg>| async move {
                    sink.try_send(HostileSinkMsg(9999))?;
                    funga_stroma::sleep(Duration::from_millis(10)).await?;
                    Ok::<_, CallError>(Reply(()))
                },
                (bad_msg, self.sink),
            );
            s.actor(
                |_m: In<CleanSleep>| async move {
                    funga_stroma::sleep(Duration::from_millis(10)).await?;
                    Ok::<_, CallError>(Reply(42u64))
                },
                clean_sleep,
            );
            s.actor(
                |m: In<NatAfter>, sink: To<HostileSinkMsg>| -> Result<Reply<()>, CallError> {
                    funga_stroma::after(
                        &format!("nat-after-{}", m.tag),
                        Duration::from_millis(m.delay_ms),
                        sink,
                        HostileSinkMsg(m.tag),
                    )?;
                    if m.fail {
                        return Err(CallError::Failed("rollback-after".into()));
                    }
                    Ok(Reply(()))
                },
                (nat_after, self.sink),
            );
            s.actor(
                |m: In<SendAskAsk>, sink: To<HostileSinkMsg>, hold: To<HostileHoldReq>| async move {
                    sink.try_send(HostileSinkMsg(7000))?;
                    let mut sum = 0u64;
                    for i in 0..m.0 {
                        sum += hold.ask(HostileHoldReq(u64::from(i))).await?;
                    }
                    Ok::<_, CallError>(Reply(sum))
                },
                (send_ask_ask, self.sink, self.hold),
            );
            Ok(NatFace {
                st: st.read_only(),
                bad_group,
                bad_msg,
                clean_sleep,
                nat_after,
                send_ask_ask,
            })
        }
    }

    let (h_nat, nat) = rt
        .add(
            NatPlugin {
                sink: sink_face.sink,
                hold: sink_face.hold,
            },
            (),
        )
        .expect("NatPlugin");

    // 1. Native Setup::after fires at 30ms.
    let _ = rt.run_until_settled(1_000);
    assert_eq!(rt.pending_oneshot_timers(), 1);
    let _ = rt.advance_by(Duration::from_millis(30), 5_000);
    assert_eq!(rt.pending_oneshot_timers(), 0);
    assert!(sink_got.lock().contains(&111));

    // 2. Native one-shot sleep with staged writes fails and rolls back.
    let e0 = rt.uncommitted_timer_wait_errors();
    let r_grp = rt.block_on(nat.bad_group.ask(BadGroupSleep)).unwrap();
    assert!(matches!(r_grp, Err(CallError::Failed(ref s)) if s.contains("uncommitted")));
    assert_eq!(rt.uncommitted_timer_wait_errors(), e0 + 1);
    assert_eq!(nat.st.get().unwrap(), Some(NatSt(0)));

    let r_msg = rt.block_on(nat.bad_msg.ask(BadMsgSleep)).unwrap();
    assert!(matches!(r_msg, Err(CallError::Failed(ref s)) if s.contains("uncommitted")));
    assert_eq!(rt.uncommitted_timer_wait_errors(), e0 + 2);
    assert!(!sink_got.lock().contains(&9999));

    // 3. Clean sleep with nothing staged succeeds.
    assert_eq!(rt.block_on(nat.clean_sleep.ask(CleanSleep)).unwrap().unwrap(), 42);
    assert_eq!(rt.uncommitted_timer_wait_errors(), e0 + 2);

    // 4. Native funga_stroma::after commits on Ok and rolls back on Err.
    rt.block_on(nat.nat_after.ask(NatAfter {
        delay_ms: 25,
        tag: 222,
        fail: false,
    }))
    .unwrap()
    .unwrap();
    assert!(
        rt.block_on(nat.nat_after.ask(NatAfter {
            delay_ms: 25,
            tag: 223,
            fail: true,
        }))
        .unwrap()
        .is_err()
    );
    let _ = rt.advance_by(Duration::from_millis(30), 5_000);
    assert!(sink_got.lock().contains(&222));
    assert!(!sink_got.lock().contains(&223));

    // 5. Native send + multiple asks increments staged_suspensions and resets to 0 on return.
    assert_eq!(rt.block_on(nat.send_ask_ask.ask(SendAskAsk(3))).unwrap().unwrap(), 6);
    assert!(rt.max_staged_suspensions() >= 3);
    assert!(rt.actor_facts().iter().all(|a| a.staged_suspensions == 0));

    // Live monotonic staged_suspensions observation while suspended inside an ask loop.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/SlowHold@1", key = (), reply = u64)]
    struct SlowHold(u64);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-nat/SlowAskLoop@1", key = (), reply = u64)]
    struct SlowAskLoop(u32);
    struct SlowAskPlugin {
        sink: To<HostileSinkMsg>,
    }
    impl Plugin for SlowAskPlugin {
        type Face = To<SlowAskLoop>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SlowAskLoop>, SetupError> {
            let slow_hold = s.message::<SlowHold>(());
            let slow_loop = s.message::<SlowAskLoop>(());
            s.actor(
                |m: In<SlowHold>| async move {
                    funga_stroma::sleep(Duration::from_millis(5)).await?;
                    Ok::<_, CallError>(Reply(m.0 + 1))
                },
                slow_hold,
            );
            s.actor(
                |m: In<SlowAskLoop>, sink: To<HostileSinkMsg>, sh: To<SlowHold>| async move {
                    sink.try_send(HostileSinkMsg(7002))?;
                    let mut sum = 0u64;
                    for i in 0..m.0 {
                        sum += sh.ask(SlowHold(u64::from(i))).await?;
                    }
                    Ok::<_, CallError>(Reply(sum))
                },
                (slow_loop, self.sink, slow_hold),
            );
            Ok(slow_loop)
        }
    }
    let (h_slow, slow_loop) = rt
        .add(SlowAskPlugin { sink: sink_face.sink }, ())
        .expect("SlowAskPlugin");
    let slow_done = Arc::new(AtomicU64::new(0));
    let slow_done2 = slow_done.clone();
    rt.spawn_background("slow-ask-loop", async move {
        if let Ok(v) = slow_loop.ask(SlowAskLoop(3)).await {
            slow_done2.store(v, Ordering::Release);
        }
    });
    let live_max = |r: &Runtime| -> u64 { r.actor_facts().iter().map(|a| a.staged_suspensions).max().unwrap_or(0) };
    let _ = rt.run_until_settled(2_000);
    let s1 = live_max(&rt);
    let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    let s2 = live_max(&rt);
    let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    let s3 = live_max(&rt);
    let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    let s4 = live_max(&rt);
    assert!(
        s1 >= 1 && s2 > s1 && s3 > s2 && s4 == 0,
        "s1={s1} s2={s2} s3={s3} s4={s4}"
    );
    assert_eq!(slow_done.load(Ordering::Acquire), 6);
    rt.remove(h_slow);

    // 6. Module one-shot sleep refusal, Setup::after, funga_stroma::after, and SendThenAsks.
    host.grants()
        .grant("tm-oneshot", "timers-ext/Ping@1", Dir::Call, None, "test");
    host.grants()
        .grant("hostile-tm", "hostile-sink/Sink@1", Dir::Call, None, "test");
    host.grants()
        .grant("hostile-tm", "hostile-sink/Hold@1", Dir::Call, None, "test");
    let m_per = host
        .load(&wasm("test-timers"), &eng, &arr, load_opts("tm-oneshot"))
        .expect("load tm-oneshot");
    let m_host = host
        .load(&wasm("test-hostile"), &eng, &arr, load_opts("hostile-tm"))
        .expect("load hostile-tm");
    assert_eq!(
        step_until_status(&rt, &m_per.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    assert_eq!(
        step_until_status(&rt, &m_host.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct WasmAfterCli;
    struct WasmAfterFace {
        bad_os_grp: To<BadOneShotGroupCmd>,
        mount_after: To<MountAfterSubCmd>,
        after_st: Read<AfterFiredState>,
        work_st: Read<PeriodicWorkState>,
        attack: To<HostileAttackCmd>,
    }
    impl Plugin for WasmAfterCli {
        type Face = WasmAfterFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<WasmAfterFace, SetupError> {
            Ok(WasmAfterFace {
                bad_os_grp: s.import_message_from::<BadOneShotGroupCmd>("tm-oneshot", ()),
                mount_after: s.import_message_from::<MountAfterSubCmd>("tm-oneshot", ()),
                after_st: s.import_state_from::<AfterFiredState>("tm-oneshot", ()),
                work_st: s.import_state_from::<PeriodicWorkState>("tm-oneshot", ()),
                attack: s.import_message_from::<HostileAttackCmd>("hostile-tm", ()),
            })
        }
    }
    let (h_wcli, wcli) = rt.add(WasmAfterCli, ()).expect("WasmAfterCli");

    let ticks0 = wcli.work_st.get().unwrap().unwrap().ticks;
    let e_before_w = rt.uncommitted_timer_wait_errors();
    let r_wgrp = rt.block_on(wcli.bad_os_grp.ask(BadOneShotGroupCmd)).unwrap();
    assert!(matches!(r_wgrp, Err(CallError::Failed(ref s)) if s.contains("uncommitted")));
    assert_eq!(rt.uncommitted_timer_wait_errors(), e_before_w + 1);
    assert_eq!(wcli.work_st.get().unwrap().unwrap().ticks, ticks0);

    let r_wmsg = rt
        .block_on(
            wcli.attack
                .ask(HostileAttackCmd::OneShotSleepWithStagedTell { ms: 20, tag: 8888 }),
        )
        .unwrap();
    assert!(matches!(r_wmsg, Err(CallError::Failed(ref s)) if s.contains("uncommitted")));
    assert_eq!(rt.uncommitted_timer_wait_errors(), e_before_w + 2);
    assert!(!sink_got.lock().contains(&8888));

    let r_wclean = rt
        .block_on(wcli.attack.ask(HostileAttackCmd::OneShotSleepClean { ms: 10 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r_wclean, "slept-clean");
    assert_eq!(rt.uncommitted_timer_wait_errors(), e_before_w + 2);

    rt.block_on(wcli.mount_after.ask(MountAfterSubCmd { delay_ms: 20, tag: 77 }))
        .unwrap()
        .unwrap()
        .unwrap();
    rt.block_on(wcli.attack.ask(HostileAttackCmd::AfterTest {
        delay_ms: 20,
        tag: 333,
        fail: false,
    }))
    .unwrap()
    .unwrap()
    .unwrap();
    assert!(
        rt.block_on(wcli.attack.ask(HostileAttackCmd::AfterTest {
            delay_ms: 20,
            tag: 334,
            fail: true,
        }))
        .unwrap()
        .is_err()
    );
    let _ = rt.advance_by(Duration::from_millis(25), 10_000);
    assert_eq!(
        wcli.after_st.get().unwrap(),
        Some(AfterFiredState { count: 1, last_tag: 77 })
    );
    assert!(sink_got.lock().contains(&333));
    assert!(!sink_got.lock().contains(&334));

    let r_asks = rt
        .block_on(wcli.attack.ask(HostileAttackCmd::SendThenAsks { asks: 4, tag: 7001 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r_asks, "asks:4,sum:10");
    assert!(host.module_max_staged_suspensions(&m_host.m) >= 4);
    assert_eq!(host.module_staged_suspensions(&m_host.m), 0);
    assert!(rt.uncommitted_timer_wait_logs().len() >= 4);

    host.unload_nowait(&m_host.m);
    host.unload_nowait(&m_per.m);
    assert_eq!(
        step_until_status(&rt, &m_host.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    assert_eq!(
        step_until_status(&rt, &m_per.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    rt.remove(h_wcli);
    rt.remove(h_nat);
    rt.remove(h_sink);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn monotonic_clock_and_timers_ignore_wall_clock_jumps() {
    let rt = Runtime::stepped(5008);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let time_face = core.time.as_ref().expect("TimeFace");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    host.grants().grant("dp-time", "core/Now@1", Dir::Service, None, "test");
    let loaded = host
        .load(&wasm("test-data-path"), &eng, &arr, load_opts("dp-time"))
        .expect("load dp-time");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct TimeCli;
    impl Plugin for TimeCli {
        type Face = To<TimeCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<TimeCmd>, SetupError> {
            Ok(s.import_message_from::<TimeCmd>("dp-time", ()))
        }
    }
    let (h_cli, cli) = rt.add(TimeCli, "t-cli").expect("TimeCli");

    let base_wall: i64 = 1_767_225_600_000_000_000;
    rt.set_wall_now_ns(base_wall);
    let _ = rt.advance_by(Duration::from_millis(100), 2_000);

    let t0 = rt.block_on(cli.ask(TimeCmd::ReadBoth)).unwrap().unwrap().unwrap();
    let tr0 = rt.block_on(time_face.time.ask(TimeReq)).unwrap().unwrap();
    let w0 = rt.block_on(time_face.wall_now.ask(WallNowReq)).unwrap().unwrap();
    assert_eq!(t0.mono_ns, tr0.monotonic_ns);
    assert_eq!(t0.wall_ns, w0);
    assert_eq!(t0.wall_ns, base_wall + 100_000_000);

    // Jump wall clock backward by 1 hour: wall moves backward, monotonic does not.
    let hour_ns: i64 = 3_600_000_000_000;
    rt.jump_wall_by_ns(-hour_ns);
    let t1 = rt.block_on(cli.ask(TimeCmd::ReadBoth)).unwrap().unwrap().unwrap();
    assert!(t1.wall_ns < t0.wall_ns);
    assert_eq!(t1.wall_ns, t0.wall_ns - hour_ns);
    assert!(t1.mono_ns >= t0.mono_ns);

    // Start a 50ms monotonic sleep, then jump wall clock forward by +1 day: sleep stays pending.
    let mut sleep_fut = Box::pin(cli.ask(TimeCmd::SleepMs(50)));
    let _ = rt.run_until_settled(2_000);
    let day_ns: i64 = 86_400_000_000_000;
    rt.jump_wall_by_ns(day_ns);
    let _ = rt.run_until_settled(2_000);

    let noop_waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(noop_waker);
    assert!(sleep_fut.as_mut().poll(&mut cx).is_pending());

    let _ = rt.advance_by(Duration::from_millis(40), 2_000);
    assert!(sleep_fut.as_mut().poll(&mut cx).is_pending());

    let _ = rt.advance_by(Duration::from_millis(15), 2_000);
    let t2 = rt.block_on(sleep_fut).unwrap().unwrap().unwrap();
    assert!(t2.mono_ns >= t1.mono_ns + 50_000_000);
    assert!(t2.wall_ns >= t1.wall_ns + day_ns);

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}
