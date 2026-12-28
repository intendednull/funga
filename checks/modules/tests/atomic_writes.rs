//! Module atomic handler writes, rollback on error and trap, concurrent zero-torn-read snapshots,
//! and staged guest task rollback.
use funga_stroma::{
    CallError, FamilyRead, In, Key, Local, Out, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To,
    local_default,
};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status, wait_real_status};
use module_tests::wasm;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use test_ops_types::{
    AtomicCmd, AtomicItem, AtomicNotify, AtomicPing, AtomicReadPair, AtomicSlow, AtomicState, AtomicSyncCmd,
    FamTestCmd, HostileAttackCmd, HostileSinkMsg,
};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-mod/SinkLog@1", key = ())]
struct SinkLog(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "atom-mod/EvLog@1", key = ())]
struct EvLog(Vec<u64>);

struct ExtPingSlowFace {
    pings: Read<SinkLog>,
    ev_log: Read<EvLog>,
    slow_hits: Arc<AtomicU64>,
    atomic_st: Read<AtomicState>,
    atomic_fam: FamilyRead<AtomicItem>,
    atomic_cmd: To<AtomicCmd>,
    atomic_sync_cmd: To<AtomicSyncCmd>,
    atomic_read_pair: To<AtomicReadPair>,
    fam_cmd: To<FamTestCmd>,
}

struct ExtPingSlowPlugin {
    mod_name: String,
    slow_hits: Arc<AtomicU64>,
}

impl Plugin for ExtPingSlowPlugin {
    type Face = ExtPingSlowFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<ExtPingSlowFace, SetupError> {
        let ping = s.message::<AtomicPing>(());
        let slow = s.message::<AtomicSlow>(());
        let pings = s.state_with((), SinkLog::default());
        s.group(pings)
            .on(ping, |m: In<AtomicPing>, acc: &mut SinkLog| {
                acc.0.push(m.n);
            })
            .finish();
        let hits = self.slow_hits.clone();
        s.actor(
            move |m: In<AtomicSlow>| -> Reply<u64> {
                hits.fetch_add(1, Ordering::SeqCst);
                Reply(m.v)
            },
            slow,
        );

        let notify = s.import_event_from::<AtomicNotify>(&self.mod_name, ());
        let ev_log = s.state_with((), EvLog::default());
        s.actor_to(
            |m: In<AtomicNotify>, mut acc: Local<EvLog>| -> Out<EvLog> {
                acc.0.push(m.n);
                Out(acc.clone())
            },
            (notify, local_default::<EvLog>()),
            ev_log,
        );

        let atomic_st = s.import_state_from::<AtomicState>(&self.mod_name, ());
        let atomic_fam = s.import_family_from::<AtomicItem>(&self.mod_name);
        let atomic_cmd = s.import_message_from::<AtomicCmd>(&self.mod_name, ());
        let atomic_sync_cmd = s.import_message_from::<AtomicSyncCmd>(&self.mod_name, ());
        let atomic_read_pair = s.import_message_from::<AtomicReadPair>(&self.mod_name, ());
        let fam_cmd = s.import_message_from::<FamTestCmd>(&self.mod_name, ());

        Ok(ExtPingSlowFace {
            pings: pings.read_only(),
            ev_log: ev_log.read_only(),
            slow_hits: self.slow_hits,
            atomic_st,
            atomic_fam,
            atomic_cmd,
            atomic_sync_cmd,
            atomic_read_pair,
            fam_cmd,
        })
    }
}

fn grant_runtime_ops(host: &funga_stroma_host::module::Host, name: &str) {
    for (k, d) in [
        ("atomic-ext/Ping@1", Dir::Call),
        ("atomic-ext/Slow@1", Dir::Call),
        ("crash-ext/Out@1", Dir::Call),
        ("crash-ext/RecordPut@1", Dir::Call),
        ("net/Send@1", Dir::Call),
        ("net/Recv@1", Dir::Subscribe),
    ] {
        host.grants().grant(name, k, d, None, "test");
    }
}

#[test]
fn module_handler_writes_roll_back_on_error_and_trap() {
    let rt = Runtime::stepped(308);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    grant_runtime_ops(&host, "ops-a");

    let hits = Arc::new(AtomicU64::new(0));
    let (h_ext, ext) = rt
        .add(
            ExtPingSlowPlugin {
                mod_name: "ops-a".into(),
                slow_hits: hits,
            },
            (),
        )
        .expect("ExtPingSlowPlugin");

    let bytes = wasm("test-runtime-ops");
    let mut opts = load_opts("ops-a");
    opts.restart = ModRestart {
        max: 10,
        base: Duration::from_millis(10),
        max_delay: Duration::from_millis(50),
        ..Default::default()
    };
    let loaded = host.load(&bytes, &eng, &arr, opts).expect("load ops-a");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    // 1. Sync commit delivers state, family, ping, and notify together.
    let r = rt
        .block_on(ext.atomic_sync_cmd.ask(AtomicSyncCmd::Commit {
            n: 10,
            remove_key: None,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r, 10);
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(10));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(10));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // 2. Sync error rolls back all writes, tells, and emits.
    let e = rt
        .block_on(ext.atomic_sync_cmd.ask(AtomicSyncCmd::Fail { n: 99 }))
        .unwrap();
    assert!(matches!(e, Err(CallError::Failed(_))), "expected Failed, got {e:?}");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(10));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(10));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // 3. Sync trap rolls back all writes and restarts cleanly.
    let e = rt
        .block_on(ext.atomic_sync_cmd.ask(AtomicSyncCmd::Trap { n: 88 }))
        .unwrap();
    assert!(matches!(e, Err(CallError::Crashed(_))), "expected Crashed, got {e:?}");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(10));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(10));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // 4. Async error after awaited ask: ask ran immediately, staged writes roll back.
    let e = rt
        .block_on(ext.atomic_cmd.ask(AtomicCmd::AsyncFailAfterAwait { n: 77 }))
        .unwrap();
    assert!(matches!(e, Err(CallError::Failed(_))), "expected Failed, got {e:?}");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.slow_hits.load(Ordering::SeqCst), 1);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(10));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(10));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // 5. Async trap after awaited ask: ask ran immediately, staged writes roll back.
    let e = rt
        .block_on(ext.atomic_cmd.ask(AtomicCmd::AsyncTrapAfterAwait { n: 66 }))
        .unwrap();
    assert!(matches!(e, Err(CallError::Crashed(_))), "expected Crashed, got {e:?}");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.slow_hits.load(Ordering::SeqCst), 2);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(10));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(10));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10])));

    // 6. Async commit succeeds after earlier rollbacks and traps.
    let ok = rt
        .block_on(ext.atomic_cmd.ask(AtomicCmd::AsyncCommit { n: 25 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ok, 25);
    let _ = rt.run_until_settled(5_000);
    assert_eq!(ext.atomic_st.get().unwrap().map(|s| s.n), Some(25));
    assert_eq!(rt.family_get(ext.atomic_fam, "v").map(|v| v.n), Some(25));
    assert_eq!(ext.pings.get().unwrap(), Some(SinkLog(vec![10, 25])));
    assert_eq!(ext.ev_log.get().unwrap(), Some(EvLog(vec![10, 25])));

    // 7. Bundle handler error rolls back both FamilySlot and LogSlot writes.
    let c0 = rt
        .block_on(ext.fam_cmd.ask(FamTestCmd::ReadBundleCounts))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(c0, 0);
    let ferr = rt
        .block_on(ext.fam_cmd.ask(FamTestCmd::FailAfterBundleWrite {
            key: "ghost".into(),
            msg: "ghost-log".into(),
        }))
        .unwrap();
    assert!(matches!(ferr, Err(CallError::Failed(_))));
    let c1 = rt
        .block_on(ext.fam_cmd.ask(FamTestCmd::ReadBundleCounts))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(c1, 0, "failed bundle handler must roll back family and log writes");

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_ext);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn module_group_commits_never_produce_torn_reads_across_threads() {
    let rt = Runtime::builder().native_workers(4).module_workers(2).build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    grant_runtime_ops(&host, "ops-mt");

    let hits = Arc::new(AtomicU64::new(0));
    let (h_ext, ext) = rt
        .add(
            ExtPingSlowPlugin {
                mod_name: "ops-mt".into(),
                slow_hits: hits,
            },
            (),
        )
        .expect("ExtPingSlowPlugin");

    let bytes = wasm("test-runtime-ops");
    let loaded = host.load(&bytes, &eng, &arr, load_opts("ops-mt")).expect("load ops-mt");
    assert_eq!(
        wait_real_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10)),
        ModStatus::Running
    );

    let _ = rt
        .block_on(
            ext.atomic_sync_cmd
                .ask(AtomicSyncCmd::Commit { n: 1, remove_key: None }),
        )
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
        let st_r = ext.atomic_st;
        let fam_r = ext.atomic_fam;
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
    for k in 2..=1_000u64 {
        let got = rt
            .block_on(
                ext.atomic_sync_cmd
                    .ask(AtomicSyncCmd::Commit { n: k, remove_key: None }),
            )
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(got, k);
        if k % 100 == 0 {
            let (ws, wf) = rt.block_on(ext.atomic_read_pair.ask(AtomicReadPair)).unwrap().unwrap();
            assert_eq!(wf, Some(ws), "module reader saw inconsistent state and family pair");
        }
    }
    done.store(true, Ordering::Release);
    for th in readers {
        th.join().expect("reader thread");
    }
    assert!(obs.load(Ordering::Relaxed) >= 500, "readers did not run concurrently");
    assert_eq!(torn.load(Ordering::Relaxed), 0, "module commits produced torn reads");

    let _ = host.unload(&loaded.m, Duration::from_secs(10));
    rt.remove(h_ext);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn spawned_guest_task_is_staged_and_discarded_on_error_or_trap() {
    let rt = Runtime::stepped(1717);
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let sink_got: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    struct SinkPlugin(Arc<parking_lot::Mutex<Vec<u64>>>);
    impl Plugin for SinkPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let m = s.message::<HostileSinkMsg>(());
            let got = self.0;
            s.actor(
                move |msg: In<HostileSinkMsg>| {
                    got.lock().push(msg.0);
                },
                m,
            );
            Ok(())
        }
    }
    let (h_sink, ()) = rt.add(SinkPlugin(sink_got.clone()), ()).expect("SinkPlugin");

    host.grants()
        .grant("task-stage", "hostile-sink/Sink@1", Dir::Call, None, "test");
    let bytes = wasm("test-hostile");
    let loaded = host.load(&bytes, &eng, &arr, load_opts("task-stage")).expect("load");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct TaskCli;
    impl Plugin for TaskCli {
        type Face = To<HostileAttackCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<HostileAttackCmd>("task-stage", ()))
        }
    }
    let (h_cli, cli) = rt.add(TaskCli, ()).expect("TaskCli");

    // Returning Err discards both the spawned guest task and staged tell.
    let r_err = rt
        .block_on(cli.ask(HostileAttackCmd::SpawnTaskThenFail { tag: 500, trap: false }))
        .unwrap();
    assert!(r_err.is_err());
    let _ = rt.advance_by(Duration::from_millis(50), 5_000);
    assert!(
        sink_got.lock().is_empty(),
        "spawned task or staged tell escaped failed handler: {:?}",
        *sink_got.lock()
    );

    // Trapping discards both the spawned guest task and staged tell.
    let r_trap = rt
        .block_on(cli.ask(HostileAttackCmd::SpawnTaskThenFail { tag: 600, trap: true }))
        .unwrap();
    assert!(matches!(r_trap, Err(CallError::Crashed(_))));
    let _ = rt.advance_by(Duration::from_millis(50), 5_000);
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    assert!(
        sink_got.lock().is_empty(),
        "spawned task escaped trapped handler: {:?}",
        *sink_got.lock()
    );

    // Positive control: returning Ok runs the spawned task and delivers 700.
    let r_ok = rt
        .block_on(cli.ask(HostileAttackCmd::SpawnTaskThenOk { tag: 700 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r_ok, "spawned:700");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(*sink_got.lock(), vec![700]);

    host.unload_nowait(&loaded.m);
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    rt.remove(h_cli);
    rt.remove(h_sink);
    rt.remove(h_core);
    rt.shutdown();
}
