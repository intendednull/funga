//! WebAssembly module calls, families, async groups, equal-publish no-op, state survival across
//! restart and swap, single-writer enforcement, setup mistakes, `Config<T>`, and deadlines.

use funga_stroma::{
    ActorEnding, CallError, FamilyRead, In, Key, Message, Plugin, Read, RefusalReason, Reply, Runtime, Setup,
    SetupError, To,
};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::wasm;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
use test_runtime_types::{
    AsyncIncReq, AsyncState, BumpBothReq, DerivedState, EchoReq, EqSetReq, ExtPeerVal, ExtSlowReq, FamCmd, FamSummary,
    Item, PeerStatusReq, PubState, ReadBothReq, ReadCfgReq, RuntimeTestFace, SlowReq, SmuggleState, SmuggleStealReq,
    SmuggleWriteReq, SysCmd, TrapReq,
};

// Native plugin calls a WebAssembly module with typed imports across load order, swap, and trap

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "nat-client/ProxyEcho@1", key = (), reply = u32)]
struct NativeProxyEcho(u32);

async fn native_proxy_echo(m: In<NativeProxyEcho>, wasm_echo: To<EchoReq>) -> Result<Reply<u32>, CallError> {
    let v = wasm_echo.ask(EchoReq(m.0)).await?;
    Ok(Reply(v))
}

struct NativeClientPlugin;

struct NativeClientFace {
    face: RuntimeTestFace,
    slow: To<SlowReq>,
    trap: To<TrapReq>,
    derived: Read<DerivedState>,
    call_via_actor: To<NativeProxyEcho>,
}

impl Plugin for NativeClientPlugin {
    type Face = NativeClientFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<NativeClientFace, SetupError> {
        let face = s.import_face::<RuntimeTestFace>(());
        let slow = s.import_message::<SlowReq>(());
        let trap = s.import_message::<TrapReq>(());
        let derived = s.import_state::<DerivedState>(());
        let call_via_actor = s.message::<NativeProxyEcho>(());
        s.actor(native_proxy_echo, (call_via_actor, face.echo));
        Ok(NativeClientFace {
            face,
            slow,
            trap,
            derived,
            call_via_actor,
        })
    }
}

#[test]
fn native_plugin_calls_module_across_load_order_swap_and_trap() {
    // Order A: WebAssembly module loaded first, native plugin mounted second.
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let v1_bytes = wasm("test-runtime-v1");
        let v2_bytes = wasm("test-runtime-v2");

        let loaded = host
            .load(
                &v1_bytes,
                &eng,
                &arr,
                LoadOpts {
                    restart: ModRestart {
                        max: 5,
                        base: Duration::from_millis(10),
                        max_delay: Duration::from_millis(50),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .expect("load v1");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("v1 running");

        let (h_nat, nat) = rt.add(NativeClientPlugin, ()).expect("mount NativeClientPlugin");

        assert_eq!(rt.block_on(nat.face.echo.ask(EchoReq(5))).unwrap().unwrap(), 6);
        assert_eq!(
            rt.block_on(nat.call_via_actor.ask(NativeProxyEcho(10)))
                .unwrap()
                .unwrap(),
            11
        );
        assert_eq!(nat.face.pub_state.get().unwrap(), Some(PubState { val: 0, tag: 1 }));
        assert_eq!(nat.derived.get().unwrap(), Some(DerivedState { computed: 7, runs: 1 }));

        let to_res = rt
            .block_on(nat.slow.ask_timeout(SlowReq(400), Duration::from_millis(25)))
            .unwrap();
        assert_eq!(to_res, Err(CallError::Deadline));

        // Live v1 -> v2 swap: the same native handles now invoke v2.
        let staged_v2 = host.stage(&v2_bytes, &eng).expect("stage v2");
        host.swap_staged(&loaded.m, staged_v2).expect("swap v1->v2");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("v2 running");

        assert_eq!(rt.block_on(nat.face.echo.ask(EchoReq(5))).unwrap().unwrap(), 105);
        assert_eq!(
            rt.block_on(nat.call_via_actor.ask(NativeProxyEcho(10)))
                .unwrap()
                .unwrap(),
            110
        );

        // Guest trap and automatic recovery: caller receives Crashed, then the same handle works again.
        let trap_res = rt.block_on(nat.trap.ask(TrapReq)).unwrap();
        assert!(
            matches!(trap_res, Err(CallError::Crashed(_))),
            "expected Crashed, got {trap_res:?}"
        );

        let dl = Instant::now() + Duration::from_secs(10);
        while loaded.m.health().restarts == 0 || host.status(&loaded.m) != ModStatus::Running {
            assert!(Instant::now() < dl, "module did not recover from trap");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(rt.block_on(nat.face.echo.ask(EchoReq(7))).unwrap().unwrap(), 107);

        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
        assert!(rep.slots_left.is_empty());
        rt.remove(h_nat);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }

    // Order B: native plugin mounted first, WebAssembly module loaded second.
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let (h_nat, nat) = rt.add(NativeClientPlugin, ()).expect("mount NativeClientPlugin first");
        assert_eq!(nat.face.pub_state.get().unwrap(), None);

        let v1_bytes = wasm("test-runtime-v1");
        let loaded = host.load(&v1_bytes, &eng, &arr, LoadOpts::default()).expect("load v1");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("running");

        assert_eq!(rt.block_on(nat.face.echo.ask(EchoReq(9))).unwrap().unwrap(), 10);
        assert_eq!(
            rt.block_on(nat.call_via_actor.ask(NativeProxyEcho(20)))
                .unwrap()
                .unwrap(),
            21
        );
        assert_eq!(nat.face.pub_state.get().unwrap(), Some(PubState { val: 0, tag: 1 }));

        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
        assert!(rep.slots_left.is_empty());
        rt.remove(h_nat);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }
}

// Module FamilySlot, WatchFamily, and native read-only FamilyRead on Face

#[test]
fn module_family_slot_watch_and_native_family_read() {
    let rt = Runtime::stepped(202);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    struct FamReaderPlugin;
    struct FamReaderFace {
        cmd: To<FamCmd>,
        summary: Read<FamSummary>,
        items: FamilyRead<Item>,
    }
    impl Plugin for FamReaderPlugin {
        type Face = FamReaderFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<FamReaderFace, SetupError> {
            let face = s.import_face::<RuntimeTestFace>(());
            Ok(FamReaderFace {
                cmd: s.import_message::<FamCmd>(()),
                summary: s.import_state::<FamSummary>(()),
                items: face.items,
            })
        }
    }
    let (h_r, rf) = rt.add(FamReaderPlugin, ()).expect("FamReaderPlugin");

    assert_eq!(
        rt.block_on(rf.cmd.ask(FamCmd::Put("b".into(), "beta".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "ok"
    );
    assert_eq!(
        rt.block_on(rf.cmd.ask(FamCmd::Put("a".into(), "alpha".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "ok"
    );
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(
        rt.block_on(rf.cmd.ask(FamCmd::List)).unwrap().unwrap().unwrap(),
        "a=alpha,b=beta"
    );
    assert_eq!(rt.family_keys(rf.items), vec!["a".to_string(), "b".to_string()]);
    let sum = rf.summary.get().unwrap().expect("summary");
    assert_eq!(sum.count, 2);
    assert_eq!(sum.joined, "a=alpha,b=beta");

    assert_eq!(
        rt.block_on(rf.cmd.ask(FamCmd::Remove("a".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "removed"
    );
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(rt.family_keys(rf.items), vec!["b".to_string()]);
    assert_eq!(rf.summary.get().unwrap().unwrap().joined, "b=beta");

    let u = rt
        .block_on({
            let h = host.clone();
            let m = loaded.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_r);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Module async group serializes bursts and leaves state unchanged on mid-wait trap

#[test]
fn module_async_group_serializes_and_rolls_back_on_mid_wait_trap() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                restart: ModRestart {
                    max: 5,
                    base: Duration::from_millis(10),
                    max_delay: Duration::from_millis(50),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    struct WasmAgClient;
    struct WasmAgFace {
        st: Read<AsyncState>,
        inc: To<AsyncIncReq>,
    }
    impl Plugin for WasmAgClient {
        type Face = WasmAgFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<WasmAgFace, SetupError> {
            Ok(WasmAgFace {
                st: s.import_state::<AsyncState>(()),
                inc: s.import_message::<AsyncIncReq>(()),
            })
        }
    }
    let (h_c, cf) = rt.add(WasmAgClient, ()).expect("WasmAgClient");

    let bar = Arc::new(Barrier::new(8));
    let mut jhs = Vec::new();
    for _ in 0..8 {
        let inc = cf.inc;
        let bar_c = bar.clone();
        let rt_c = rt.clone();
        jhs.push(std::thread::spawn(move || {
            bar_c.wait();
            rt_c.block_on(inc.ask(AsyncIncReq {
                delta: 1,
                sleep_ms: 5,
                trap_mid_wait: false,
            }))
            .unwrap()
            .unwrap()
        }));
    }
    let mut reps: Vec<u32> = jhs.into_iter().map(|j| j.join().unwrap()).collect();
    reps.sort();
    assert_eq!(reps, (1..=8).collect::<Vec<u32>>());
    assert_eq!(cf.st.get().unwrap().unwrap().val, 8);

    // Mid-wait trap after mutating state and awaiting leaves host-owned state at 8.
    let trap_res = rt
        .block_on(cf.inc.ask(AsyncIncReq {
            delta: 999,
            sleep_ms: 10,
            trap_mid_wait: true,
        }))
        .unwrap();
    assert!(
        matches!(trap_res, Err(CallError::Crashed(_))),
        "expected Crashed, got {trap_res:?}"
    );

    let dl = Instant::now() + Duration::from_secs(10);
    while loaded.m.health().restarts == 0 || host.status(&loaded.m) != ModStatus::Running {
        assert!(Instant::now() < dl, "module did not restart after mid-wait trap");
        std::thread::sleep(Duration::from_millis(5));
    }
    let after_trap = cf.st.get().unwrap().unwrap();
    assert_eq!(after_trap.val, 8);
    assert_eq!(after_trap.log.len(), 8);

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    rt.remove(h_c);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Module equal publish skips version bump and Watch wake

#[test]
fn module_equal_publish_is_a_noop() {
    let rt = Runtime::stepped(405);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    struct EqClient;
    struct EqFace {
        pub_st: Read<PubState>,
        derived: Read<DerivedState>,
        eq_set: To<EqSetReq>,
    }
    impl Plugin for EqClient {
        type Face = EqFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<EqFace, SetupError> {
            Ok(EqFace {
                pub_st: s.import_state::<PubState>(()),
                derived: s.import_state::<DerivedState>(()),
                eq_set: s.import_message::<EqSetReq>(()),
            })
        }
    }
    let (h_c, cf) = rt.add(EqClient, ()).expect("EqClient");

    let v0 = cf.pub_st.meta().unwrap().version;
    assert_eq!(cf.derived.get().unwrap(), Some(DerivedState { computed: 7, runs: 1 }));
    let noop0 = rt.noop_publishes();

    for _ in 0..5 {
        assert_eq!(rt.block_on(cf.eq_set.ask(EqSetReq(0))).unwrap().unwrap(), 0);
    }
    assert!(rt.run_until_settled(1_000).is_settled());
    assert_eq!(cf.pub_st.meta().unwrap().version, v0);
    assert_eq!(cf.derived.get().unwrap().unwrap().runs, 1);
    assert!(rt.noop_publishes() >= noop0 + 5);

    assert_eq!(rt.block_on(cf.eq_set.ask(EqSetReq(5))).unwrap().unwrap(), 5);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(cf.pub_st.meta().unwrap().version > v0);
    assert_eq!(cf.derived.get().unwrap(), Some(DerivedState { computed: 57, runs: 2 }));

    let u = rt
        .block_on({
            let h = host.clone();
            let m = loaded.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_c);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Private and exported module state survive restart, crash recovery, and live swap

#[test]
fn module_private_and_exported_state_survive_restart_crash_and_swap() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let v1 = wasm("test-runtime-v1");
    let v2 = wasm("test-runtime-v2");
    let loaded = host
        .load(
            &v1,
            &eng,
            &arr,
            LoadOpts {
                restart: ModRestart {
                    max: 5,
                    base: Duration::from_millis(10),
                    max_delay: Duration::from_millis(50),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load v1");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    struct BothClient;
    struct BothFace {
        bump: To<BumpBothReq>,
        read: To<ReadBothReq>,
        echo: To<EchoReq>,
        trap: To<TrapReq>,
    }
    impl Plugin for BothClient {
        type Face = BothFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<BothFace, SetupError> {
            Ok(BothFace {
                bump: s.import_message::<BumpBothReq>(()),
                read: s.import_message::<ReadBothReq>(()),
                echo: s.import_message::<EchoReq>(()),
                trap: s.import_message::<TrapReq>(()),
            })
        }
    }
    let (h_c, bf) = rt.add(BothClient, ()).expect("BothClient");

    assert_eq!(rt.block_on(bf.read.ask(ReadBothReq)).unwrap().unwrap(), (0, 10));
    assert_eq!(rt.block_on(bf.bump.ask(BumpBothReq(5))).unwrap().unwrap(), (5, 15));

    // Requested restart preserves both exported and private state.
    let prev_gen = loaded.m.instance_gen();
    host.restart(&loaded.m, "test-restart");
    let dl = Instant::now() + Duration::from_secs(10);
    while loaded.m.instance_gen() <= prev_gen || host.status(&loaded.m) != ModStatus::Running {
        assert!(Instant::now() < dl, "restart did not complete");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(rt.block_on(bf.read.ask(ReadBothReq)).unwrap().unwrap(), (5, 15));

    // Crash auto-restart preserves both exported and private state.
    let prev_r = loaded.m.health().restarts;
    let _ = rt.block_on(bf.trap.ask(TrapReq)).unwrap();
    let dl2 = Instant::now() + Duration::from_secs(10);
    while loaded.m.health().restarts <= prev_r || host.status(&loaded.m) != ModStatus::Running {
        assert!(Instant::now() < dl2, "crash restart did not complete");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(rt.block_on(bf.read.ask(ReadBothReq)).unwrap().unwrap(), (5, 15));

    // Live v1 -> v2 swap preserves both exported and private state.
    let staged_v2 = host.stage(&v2, &eng).expect("stage v2");
    host.swap_staged(&loaded.m, staged_v2).expect("swap v1->v2");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("v2 running");
    assert_eq!(rt.block_on(bf.echo.ask(EchoReq(1))).unwrap().unwrap(), 101);
    assert_eq!(rt.block_on(bf.read.ask(ReadBothReq)).unwrap().unwrap(), (5, 15));
    assert_eq!(rt.block_on(bf.bump.ask(BumpBothReq(3))).unwrap().unwrap(), (8, 18));

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty(), "unload leaked slots: {:?}", rep.slots_left);

    rt.remove(h_c);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Host-enforced single-writer closes Local<StateSlot> smuggling in modules

#[test]
fn module_single_writer_refuses_smuggled_state_slot() {
    let rt = Runtime::stepped(606);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    struct SwClient;
    struct SwFace {
        write: To<SmuggleWriteReq>,
        steal: To<SmuggleStealReq>,
        smuggle_st: Read<SmuggleState>,
        pub_st: Read<PubState>,
    }
    impl Plugin for SwClient {
        type Face = SwFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<SwFace, SetupError> {
            Ok(SwFace {
                write: s.import_message::<SmuggleWriteReq>(()),
                steal: s.import_message::<SmuggleStealReq>(()),
                smuggle_st: s.import_state::<SmuggleState>(()),
                pub_st: s.import_state::<PubState>(()),
            })
        }
    }
    let (h_c, cf) = rt.add(SwClient, ()).expect("SwClient");

    let r1 = rt.block_on(cf.write.ask(SmuggleWriteReq(99))).unwrap().unwrap();
    assert!(matches!(r1, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner));
    assert_eq!(cf.smuggle_st.get().unwrap(), Some(SmuggleState(42)));

    let r2 = rt.block_on(cf.steal.ask(SmuggleStealReq(99))).unwrap().unwrap();
    assert!(matches!(r2, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner));
    assert_eq!(cf.pub_st.get().unwrap().unwrap().val, 0);

    let u = rt
        .block_on({
            let h = host.clone();
            let m = loaded.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_c);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Module setup mistakes end as NeverStarted matching native errors, and wasm32 reports real Status

#[test]
fn module_setup_mistakes_match_native_and_report_real_status() {
    let rt = Runtime::stepped(808);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Dual-writer actors end as NeverStarted with the same producer error as native.
    let dual_wasm = wasm("test-dual-writer");
    let m_dual = host
        .load(&dual_wasm, &eng, &arr, LoadOpts::default())
        .expect("load dual");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert!(matches!(host.status(&m_dual.m), ModStatus::Failed(_)));
    let ending = host.ending(&m_dual.m).expect("ending");
    assert!(
        matches!(&ending, ActorEnding::NeverStarted(msg) if msg.contains("already has a producer")),
        "dual-writer module must end as NeverStarted, got {ending:?}"
    );
    let _ = rt.block_on({
        let h = host.clone();
        let m = m_dual.m.clone();
        async move { h.unload_async(&m).await }
    });

    // Dual-writer pass nodes end as NeverStarted with the same producer error.
    let dual_pass_wasm = wasm("test-dual-pass");
    let m_dp = host
        .load(&dual_pass_wasm, &eng, &arr, LoadOpts::default())
        .expect("load dual pass");
    assert!(rt.run_until_settled(5_000).is_settled());
    let ending_dp = host.ending(&m_dp.m).expect("ending");
    assert!(
        matches!(&ending_dp, ActorEnding::NeverStarted(msg) if msg.contains("already has a producer")),
        "dual-pass module must end as NeverStarted, got {ending_dp:?}"
    );
    let _ = rt.block_on({
        let h = host.clone();
        let m = m_dp.m.clone();
        async move { h.unload_async(&m).await }
    });

    // SetupError returned from module entry ends as NeverStarted with its message.
    let err_wasm = wasm("test-setup-err");
    let m_err = host
        .load(&err_wasm, &eng, &arr, LoadOpts::default())
        .expect("load setup-err");
    assert!(rt.run_until_settled(5_000).is_settled());
    let ending_err = host.ending(&m_err.m).expect("ending");
    assert!(
        matches!(&ending_err, ActorEnding::NeverStarted(msg) if msg.contains("invalid startup configuration")),
        "setup error must end as NeverStarted, got {ending_err:?}"
    );
    let _ = rt.block_on({
        let h = host.clone();
        let m = m_err.m.clone();
        async move { h.unload_async(&m).await }
    });

    // Real Status on wasm32 (Empty -> Ready -> Gone) and derived state ready on start.
    host.grants()
        .grant("rt-test", "ext/Peer@1", Dir::Read, None, "status-test");
    let bytes = wasm("test-runtime-v1");
    let m_rt = host
        .load(&bytes, &eng, &arr, LoadOpts::default())
        .expect("load rt-test");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&m_rt.m), ModStatus::Running);

    struct StatusClient;
    struct StatusFace {
        peer_status: To<PeerStatusReq>,
        derived: Read<DerivedState>,
    }
    impl Plugin for StatusClient {
        type Face = StatusFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<StatusFace, SetupError> {
            Ok(StatusFace {
                peer_status: s.import_message::<PeerStatusReq>(()),
                derived: s.import_state::<DerivedState>(()),
            })
        }
    }
    let (h_sc, sc) = rt.add(StatusClient, ()).expect("StatusClient");

    assert_eq!(sc.derived.get().unwrap(), Some(DerivedState { computed: 7, runs: 1 }));
    assert_eq!(
        rt.block_on(sc.peer_status.ask(PeerStatusReq)).unwrap().unwrap(),
        "Empty"
    );

    struct PeerProvider;
    impl Plugin for PeerProvider {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _ = s.state_with((), ExtPeerVal(123));
            Ok(())
        }
    }
    let (h_peer, ()) = rt.add(PeerProvider, ()).expect("PeerProvider");
    assert_eq!(
        rt.block_on(sc.peer_status.ask(PeerStatusReq)).unwrap().unwrap(),
        "Ready"
    );

    rt.remove(h_peer);
    let st_gone = rt.block_on(sc.peer_status.ask(PeerStatusReq)).unwrap().unwrap();
    assert!(
        st_gone.starts_with("Gone("),
        "unloaded provider must report Gone(...), got {st_gone}"
    );

    let u = rt
        .block_on({
            let h = host.clone();
            let m = m_rt.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_sc);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Module Config<T> is rebuilt on swap

#[test]
fn module_config_input_is_rebuilt_on_swap() {
    let rt = Runtime::stepped(909);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let v1 = wasm("test-runtime-v1");
    let v2 = wasm("test-runtime-v2");
    let loaded = host.load(&v1, &eng, &arr, LoadOpts::default()).expect("load v1");
    assert!(rt.run_until_settled(5_000).is_settled());

    struct CfgClient;
    impl Plugin for CfgClient {
        type Face = To<ReadCfgReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<ReadCfgReq>, SetupError> {
            Ok(s.import_message::<ReadCfgReq>(()))
        }
    }
    let (h_c, read_cfg) = rt.add(CfgClient, ()).expect("CfgClient");
    assert_eq!(rt.block_on(read_cfg.ask(ReadCfgReq)).unwrap().unwrap(), "rt-cfg-v1:v1");

    let staged = host.stage(&v2, &eng).expect("stage v2");
    rt.block_on({
        let h = host.clone();
        let m = loaded.m.clone();
        async move { h.swap_staged_async(&m, staged).await }
    })
    .unwrap()
    .expect("swap v1->v2");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(rt.block_on(read_cfg.ask(ReadCfgReq)).unwrap().unwrap(), "rt-cfg-v2:v2");

    let u = rt
        .block_on({
            let h = host.clone();
            let m = loaded.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_c);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Deadlines need no clock grant, while revoked clock/provider calls fail visibly

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "deadline-only/CallWithTimeout@1", key = (), reply = Result<u64, CallError>)]
struct CallWithTimeoutWire {
    payload: u64,
    timeout_ms: u64,
}

struct SlowExtProvider;
async fn on_ext_slow(m: In<ExtSlowReq>) -> Result<Reply<u64>, CallError> {
    funga_stroma::sleep(Duration::from_millis(500)).await?;
    Ok(Reply(m.0 + 1))
}
impl Plugin for SlowExtProvider {
    type Face = ();
    fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
        let m = s.message::<ExtSlowReq>(());
        s.actor(on_ext_slow, m);
        Ok(())
    }
}

#[test]
fn module_deadline_needs_no_clock_grant_and_revoked_services_fail_visibly() {
    // Part A: module without TimePlugin and without core/Now@1 grant receives Deadline.
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt.add(CorePlugins::default().without_time(), ()).expect("CorePlugins");
        let (h_slow, ()) = rt.add(SlowExtProvider, ()).expect("SlowExtProvider");
        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("deadline-only", "ext/Slow@1", Dir::Call, None, "test");
        let bytes = wasm("test-deadline-only");
        let loaded = host
            .load(&bytes, &eng, &arr, LoadOpts::default())
            .expect("load deadline-only");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("running without TimePlugin");

        struct DlClient;
        impl Plugin for DlClient {
            type Face = To<CallWithTimeoutWire>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<To<CallWithTimeoutWire>, SetupError> {
                Ok(s.import_message::<CallWithTimeoutWire>(()))
            }
        }
        let (h_c, call_to) = rt.add(DlClient, ()).expect("DlClient");

        let res = rt
            .block_on(call_to.ask(CallWithTimeoutWire {
                payload: 7,
                timeout_ms: 25,
            }))
            .unwrap()
            .unwrap();
        assert_eq!(res, Err(CallError::Deadline));

        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
        assert!(rep.slots_left.is_empty());
        rt.remove(h_c);
        rt.remove(h_slow);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }

    // Part B: revoked core/Now@1 refuses sleep and try_now_ns cleanly, while ask_timeout still works.
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let (h_slow, ()) = rt.add(SlowExtProvider, ()).expect("SlowExtProvider");
        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        host.grants().grant("rt-test", "ext/Slow@1", Dir::Call, None, "test");
        let bytes = wasm("test-runtime-v1");
        let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("running");

        struct SysClient;
        impl Plugin for SysClient {
            type Face = To<SysCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<To<SysCmd>, SetupError> {
                Ok(s.import_message::<SysCmd>(()))
            }
        }
        let (h_c, sys_cmd) = rt.add(SysClient, ()).expect("SysClient");

        assert!(host.grants().revoke("rt-test", "core/Now@1", Dir::Service));

        let sleep_res = rt.block_on(sys_cmd.ask(SysCmd::TrySleep(5))).unwrap().unwrap();
        assert!(matches!(&sleep_res, Err(CallError::Refused(r)) if r.target == "core/Now@1"));

        let now_res = rt.block_on(sys_cmd.ask(SysCmd::TryNow)).unwrap().unwrap();
        assert!(matches!(&now_res, Err(CallError::Refused(r)) if r.target == "core/Now@1"));

        let to_res = rt
            .block_on(sys_cmd.ask(SysCmd::AskExtTimeout {
                payload: 1,
                timeout_ms: 25,
            }))
            .unwrap()
            .unwrap();
        assert_eq!(to_res, Err(CallError::Deadline));

        assert!(host.grants().revoke("rt-test", "ext/Slow@1", Dir::Call));
        let prov_ref = rt
            .block_on(sys_cmd.ask(SysCmd::AskExtTimeout {
                payload: 1,
                timeout_ms: 25,
            }))
            .unwrap()
            .unwrap();
        assert!(matches!(&prov_ref, Err(CallError::Refused(r)) if r.target == "ext/Slow@1"));

        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
        assert!(rep.slots_left.is_empty());
        rt.remove(h_c);
        rt.remove(h_slow);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }
}

// Huge ask_timeout deadline does not wrap across native -> module calls

#[test]
fn module_huge_ask_timeout_deadline_does_not_wrap() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    struct SlowCli;
    impl Plugin for SlowCli {
        type Face = To<SlowReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SlowReq>, SetupError> {
            Ok(s.import_message::<SlowReq>(()))
        }
    }
    let (h_wc, wasm_slow) = rt.add(SlowCli, ()).expect("SlowCli");
    let huge_wrap = Duration::from_millis(18_446_744_073_710);
    let r_wasm = rt.block_on(wasm_slow.ask_timeout(SlowReq(30), huge_wrap)).unwrap();
    assert!(
        r_wasm.is_ok(),
        "huge native->module ask_timeout must not wrap: {r_wasm:?}"
    );

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    rt.remove(h_wc);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}
