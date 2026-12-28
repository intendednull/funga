//! Interrupts, supervision, unified stepped/real assembly, per-key grants, authoritative senders,
//! sanitized crashes, cross-module isolation, random bytes, stepped spinning clock, and host erased publish.

use funga_stroma::{
    ActorEnding, CallError, Codec, Config, Ctx, FamilyRead, In, Key, KeyType, Message, Plugin, Read, RefusalReason,
    Reply, Runtime, SettleOutcome, Setup, SetupError, State, StateSlot, To,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::{
    CorePlugins, CrashTraceReq, SupervisionCmd, SupervisionConfig, SupervisionState,
};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::synthetic::build_spinner_wasm;
use module_tests::wasm;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use test_runtime_types::{
    BumpBothReq, EchoReq, ExtWhoReq, FamCmd, IsolationCmd, Item, PrivIncReq, PrivState, PubState, ReadBothReq,
    RuntimeTestFace, SharedSecret, SpinReq, SysCmd, TrapReq,
};

struct SpinAndTrapClient;
struct SpinAndTrapFace {
    spin: To<SpinReq>,
    trap: To<TrapReq>,
}
impl Plugin for SpinAndTrapClient {
    type Face = SpinAndTrapFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<SpinAndTrapFace, SetupError> {
        Ok(SpinAndTrapFace {
            spin: s.import_message::<SpinReq>(()),
            trap: s.import_message::<TrapReq>(()),
        })
    }
}

// Interrupts: default ticker and direct restart/unload without a ticker

#[test]
fn default_ticker_and_direct_interrupts_stop_spinning_modules() {
    // Part A: unconfigured WtConfig::default() stops a spinning module promptly without a manual ticker.
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::default()).expect("default engine");
        let arr = Arrangement::for_runtime(&rt);

        let spin_wasm = build_spinner_wasm("spin-default");
        let loaded = host
            .load(&spin_wasm, &eng, &arr, LoadOpts::default())
            .expect("load spinner");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Starting), Duration::from_secs(10))
            .expect("spinner entered init loop");
        std::thread::sleep(Duration::from_millis(20));

        let t0 = Instant::now();
        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload spinner");
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "default ticker must interrupt spinner promptly"
        );
        assert!(rep.slots_left.is_empty());

        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }

    // Part B: direct interrupt on restart and unload even with WtConfig::without_ticker().
    {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = rt
            .add(CorePlugins::default().without_supervision(), ())
            .expect("CorePlugins");
        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::without_ticker()).expect("no-ticker engine");
        let arr = Arrangement::for_runtime(&rt);

        let bytes = wasm("test-runtime-v1");
        let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
        host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("running");

        let (h_cli, cli) = rt.add(SpinAndTrapClient, ()).expect("SpinAndTrapClient");
        cli.spin.try_send(SpinReq).unwrap();
        let dl = Instant::now() + Duration::from_secs(10);
        while loaded.m.health().in_call_since_ns == 0 {
            assert!(Instant::now() < dl, "spinner never entered guest call");
            std::thread::sleep(Duration::from_millis(2));
        }

        let prev_gen = loaded.m.instance_gen();
        host.restart(&loaded.m, "direct-restart-no-ticker");
        let dl2 = Instant::now() + Duration::from_secs(10);
        while loaded.m.instance_gen() <= prev_gen || host.status(&loaded.m) != ModStatus::Running {
            assert!(
                Instant::now() < dl2,
                "direct restart failed to interrupt spinner without ticker"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        cli.spin.try_send(SpinReq).unwrap();
        let dl3 = Instant::now() + Duration::from_secs(10);
        while loaded.m.health().in_call_since_ns == 0 {
            assert!(Instant::now() < dl3);
            std::thread::sleep(Duration::from_millis(2));
        }
        let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("direct unload");
        assert!(rep.slots_left.is_empty());

        rt.remove(h_cli);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }
}

// Requested restarts never count toward crash limit, and unload interrupts backoff promptly

#[test]
fn requested_restarts_never_hit_crash_limit_and_unload_interrupts_backoff() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                restart: ModRestart {
                    max: 2,
                    base: Duration::from_secs(5),
                    max_delay: Duration::from_secs(5),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    for i in 1..=6u64 {
        let g0 = loaded.m.instance_gen();
        host.restart(&loaded.m, &format!("planned-{i}"));
        let dl = Instant::now() + Duration::from_secs(10);
        while loaded.m.instance_gen() <= g0 || host.status(&loaded.m) != ModStatus::Running {
            assert!(
                Instant::now() < dl,
                "requested restart #{i} failed: {:?}",
                host.status(&loaded.m)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(loaded.m.health().requested_restarts, 6);
    assert_eq!(loaded.m.health().traps, 0);

    // Trigger a crash into 5s backoff and unload immediately: unload must not wait out backoff.
    let (h_tcli, tcli) = rt.add(SpinAndTrapClient, ()).expect("SpinAndTrapClient");
    let _ = tcli.trap.try_send(TrapReq);
    host.wait_status(
        &loaded.m,
        |s| matches!(s, ModStatus::Restarting),
        Duration::from_secs(10),
    )
    .expect("entered Restarting backoff");

    let t_kill = Instant::now();
    let rep = host
        .unload(&loaded.m, Duration::from_secs(10))
        .expect("unload during backoff");
    assert!(
        t_kill.elapsed() < Duration::from_secs(3),
        "unload during 5s backoff must interrupt backoff promptly (took {:?})",
        t_kill.elapsed()
    );
    assert!(rep.slots_left.is_empty());

    rt.remove(h_tcli);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Supervision observes slow calls without auto-killing, counts crashes once, quarantines, and can be replaced

#[test]
fn supervision_observes_slow_calls_quarantines_crashes_and_is_replaceable() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let sup_cfg = SupervisionConfig {
        slow_call_threshold: Some(Duration::from_millis(40)),
        max_failures: 2,
        poll_interval: Duration::from_millis(15),
    };
    let (h_core, core) = rt
        .add(CorePlugins::default().with_supervision(sup_cfg), ())
        .expect("CorePlugins with supervision");
    let host = core.loader.as_ref().unwrap().host.clone();
    let sup = core.supervision.as_ref().expect("SupervisionFace").clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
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
                    max_delay: Duration::from_millis(30),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let (h_cli, cli) = rt.add(SpinAndTrapClient, ()).expect("SpinAndTrapClient");

    // 1. Slow call hits caller deadline; supervision observes it in slow_calls and does not kill it.
    let call_res = rt
        .block_on(cli.spin.ask_timeout(SpinReq, Duration::from_millis(80)))
        .unwrap();
    assert_eq!(call_res, Err(CallError::Deadline));

    let dl_obs = Instant::now() + Duration::from_secs(10);
    while sup
        .state
        .get()
        .unwrap()
        .unwrap_or_default()
        .slow_calls
        .get("rt-test")
        .copied()
        .unwrap_or(0)
        == 0
    {
        assert!(Instant::now() < dl_obs, "SupervisionPlugin never observed slow call");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(80));
    let st_obs = sup.state.get().unwrap().unwrap_or_default();
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    assert_eq!(loaded.m.health().traps, 0);
    assert_eq!(loaded.m.health().kills, 0);
    assert_eq!(st_obs.failures.get("rt-test").copied().unwrap_or(0), 0);
    assert_eq!(st_obs.manual_kills, 0);
    assert!(st_obs.quarantined.is_empty());

    // 2. Explicit SupervisionCmd::Kill stops the spinner and increments manual_kills.
    let gen_before_kill = loaded.m.instance_gen();
    let st_killed = rt
        .block_on(sup.cmd.ask(SupervisionCmd::Kill {
            module: "rt-test".into(),
            reason: "requested stop".into(),
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(st_killed.manual_kills, 1);
    let dl_rec = Instant::now() + Duration::from_secs(10);
    while loaded.m.instance_gen() <= gen_before_kill || host.status(&loaded.m) != ModStatus::Running {
        assert!(Instant::now() < dl_rec, "module did not recover after explicit Kill");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(loaded.m.health().kills, 1);
    assert_eq!(loaded.m.health().traps, 0);

    // 3. A real trap increments failures exactly once.
    let _ = rt.block_on(cli.trap.ask(TrapReq)).unwrap();
    let dl_t1 = Instant::now() + Duration::from_secs(10);
    while sup
        .state
        .get()
        .unwrap()
        .unwrap_or_default()
        .failures
        .get("rt-test")
        .copied()
        .unwrap_or(0)
        == 0
    {
        assert!(Instant::now() < dl_t1, "SupervisionPlugin never counted trap");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(60));
    let st_after_one_trap = sup.state.get().unwrap().unwrap_or_default();
    assert_eq!(st_after_one_trap.failures.get("rt-test").copied().unwrap_or(0), 1);
    assert!(st_after_one_trap.quarantined.is_empty());

    // 4. Second failure reaches max_failures == 2 and quarantines the module.
    let st_q = rt
        .block_on(sup.cmd.ask(SupervisionCmd::ReportFailure {
            module: "rt-test".into(),
            reason: "second failure".into(),
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(st_q.quarantined.iter().any(|m| m == "rt-test"));
    host.wait_status(
        &loaded.m,
        |s| matches!(s, ModStatus::Reclaimed),
        Duration::from_secs(10),
    )
    .expect("quarantined module set aside as Reclaimed");

    // 5. Unquarantine restores it to Running.
    let st_unq = rt
        .block_on(sup.cmd.ask(SupervisionCmd::Unquarantine {
            module: "rt-test".into(),
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(st_unq.quarantined.is_empty());
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("unquarantined module Running again");

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    rt.remove(h_cli);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());

    // 6. `.without_supervision()` allows mounting a replacement supervision plugin.
    struct CustomSupPlugin;
    fn on_custom_sup(_m: In<SupervisionCmd>) -> Reply<Result<SupervisionState, String>> {
        Reply(Ok(SupervisionState {
            manual_kills: 777,
            ..Default::default()
        }))
    }
    impl Plugin for CustomSupPlugin {
        type Face = To<SupervisionCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SupervisionCmd>, SetupError> {
            let cmd = s.message::<SupervisionCmd>(());
            s.actor(on_custom_sup, cmd);
            Ok(cmd)
        }
    }
    let (h_c2, core2) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins without supervision");
    assert!(core2.supervision.is_none());
    let (h_cust, cust_cmd) = rt.add(CustomSupPlugin, ()).expect("mount CustomSupPlugin");
    let custom_st = rt
        .block_on(cust_cmd.ask(SupervisionCmd::GetState))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(custom_st.manual_kills, 777);
    rt.remove(h_cust);
    rt.remove(h_c2);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// One assembly function works on both stepped and real runtimes with per-key grants, senders, and crash traces

#[test]
fn unified_assembly_runs_stepped_and_real_with_per_key_grants_and_sanitized_crashes() {
    struct ExtProviderPlugin {
        seen_caller: Arc<parking_lot::Mutex<u64>>,
    }
    fn on_ext_who(m: In<ExtWhoReq>, seen: Config<Arc<parking_lot::Mutex<u64>>>) -> Reply<u64> {
        let sa = m.sender_actor();
        *seen.lock() = sa;
        Reply(sa)
    }
    impl Plugin for ExtProviderPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _a = s.state_with("a".to_string(), SharedSecret("alpha-secret".into()));
            let _b = s.state_with("b".to_string(), SharedSecret("beta-secret".into()));
            let who = s.message::<ExtWhoReq>(());
            s.actor(on_ext_who, (who, self.seen_caller));
            Ok(())
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "nat-who/AskWasmWho@1", key = (), reply = String)]
    struct AskWasmWho;

    async fn nat_ask_wasm_who(_: In<AskWasmWho>, sys_cmd: To<SysCmd>) -> Result<Reply<String>, CallError> {
        let r = sys_cmd.ask(SysCmd::MySenderActor).await??;
        Ok(Reply(r))
    }

    struct UnifiedClient;
    struct UnifiedFace {
        sys_cmd: To<SysCmd>,
        trap: To<TrapReq>,
        ask_wasm_who: To<AskWasmWho>,
        who_actor_id: u64,
    }
    impl Plugin for UnifiedClient {
        type Face = UnifiedFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<UnifiedFace, SetupError> {
            let sys_cmd = s.import_message::<SysCmd>(());
            let trap = s.import_message::<TrapReq>(());
            let ask_wasm_who = s.message::<AskWasmWho>(());
            let aref = s.actor(nat_ask_wasm_who, (ask_wasm_who, sys_cmd));
            Ok(UnifiedFace {
                sys_cmd,
                trap,
                ask_wasm_who,
                who_actor_id: aref.id(),
            })
        }
    }

    fn run_unified_assembly(rt: &Runtime) {
        let seen_caller = Arc::new(parking_lot::Mutex::new(0u64));
        let (h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(999).without_supervision(), ())
            .expect("CorePlugins");
        let (h_ext, ()) = rt
            .add(
                ExtProviderPlugin {
                    seen_caller: seen_caller.clone(),
                },
                (),
            )
            .expect("ExtProviderPlugin");

        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::for_runtime(rt)).expect("engine");
        let arr = Arrangement::for_runtime(rt);

        host.grants()
            .grant_key_typed("rt-test", "shared/Secret@1", &"a".to_string(), Dir::Read, None, "key-a");
        host.grants().grant("rt-test", "ext/Who@1", Dir::Call, None, "who");

        let bytes = wasm("test-runtime-v1");
        let loaded = host
            .load(
                &bytes,
                &eng,
                &arr,
                LoadOpts {
                    restart: ModRestart {
                        max: 3,
                        base: Duration::from_millis(5),
                        max_delay: Duration::from_millis(20),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .expect("load");
        if rt.is_stepped() {
            assert!(rt.run_until_settled(5_000).is_settled());
            assert_eq!(host.status(&loaded.m), ModStatus::Running);
        } else {
            host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
                .expect("running");
        }

        let (h_cli, cli) = rt.add(UnifiedClient, ()).expect("UnifiedClient");

        // Per-key grants: "a" succeeds, "b" is refused, listing returns only "a".
        assert_eq!(
            rt.block_on(cli.sys_cmd.ask(SysCmd::ReadSecretKey("a".into())))
                .unwrap()
                .unwrap()
                .unwrap(),
            "alpha-secret"
        );
        let b_res = rt
            .block_on(cli.sys_cmd.ask(SysCmd::ReadSecretKey("b".into())))
            .unwrap()
            .unwrap();
        assert!(matches!(b_res, Err(CallError::Refused(_))));
        assert_eq!(
            rt.block_on(cli.sys_cmd.ask(SysCmd::ListSecretKeys))
                .unwrap()
                .unwrap()
                .unwrap(),
            "a"
        );

        // Authoritative sender_actor in both directions.
        let seen_in_wasm = rt.block_on(cli.ask_wasm_who.ask(AskWasmWho)).unwrap().unwrap();
        assert_eq!(seen_in_wasm, cli.who_actor_id.to_string());
        let wasm_sender_str = rt
            .block_on(cli.sys_cmd.ask(SysCmd::CallNativeWho))
            .unwrap()
            .unwrap()
            .unwrap();
        let wasm_sender_id: u64 = wasm_sender_str.parse().expect("u64 actor id");
        assert_ne!(wasm_sender_id, 0);
        assert_eq!(*seen_caller.lock(), wasm_sender_id);

        // Sanitized crash outcome and diagnostic grant core/CrashTrace@1.
        let trap_res = rt.block_on(cli.trap.ask(TrapReq)).unwrap();
        match &trap_res {
            Err(CallError::Crashed(msg)) => {
                assert_eq!(msg, "module trapped");
                assert!(!msg.contains("backtrace") && !msg.contains("wasm::") && !msg.contains("unreachable"));
            }
            other => panic!("expected sanitized CallError::Crashed, got {other:?}"),
        }
        if rt.is_stepped() {
            assert!(rt.advance_by(Duration::from_millis(50), 5_000).is_settled());
            assert_eq!(host.status(&loaded.m), ModStatus::Running);
        } else {
            let dl = Instant::now() + Duration::from_secs(10);
            while loaded.m.health().restarts == 0 || host.status(&loaded.m) != ModStatus::Running {
                assert!(Instant::now() < dl);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        let full_trace = host.crash_trace(&loaded.m).expect("host.crash_trace holds full trace");
        assert!(!full_trace.is_empty());
        let nat_trace = rt
            .block_on(
                core.loader
                    .as_ref()
                    .unwrap()
                    .crash_trace
                    .ask(CrashTraceReq("rt-test".into())),
            )
            .unwrap()
            .unwrap();
        assert_eq!(nat_trace.as_deref(), Some(full_trace.as_str()));

        let ungranted_trace = rt
            .block_on(cli.sys_cmd.ask(SysCmd::AskCrashTrace("rt-test".into())))
            .unwrap()
            .unwrap();
        assert!(matches!(ungranted_trace, Err(CallError::Refused(_))));

        host.grants()
            .grant("rt-test", "core/CrashTrace@1", Dir::Call, None, "diag");
        let granted_trace = rt
            .block_on(cli.sys_cmd.ask(SysCmd::AskCrashTrace("rt-test".into())))
            .unwrap()
            .unwrap()
            .expect("granted CrashTrace succeeds");
        assert_eq!(granted_trace, full_trace);

        let rep = if rt.is_stepped() {
            rt.block_on({
                let h = host.clone();
                let m = loaded.m.clone();
                async move { h.unload_async(&m).await }
            })
            .unwrap()
            .unwrap()
        } else {
            host.unload(&loaded.m, Duration::from_secs(10)).expect("unload")
        };
        assert!(rep.slots_left.is_empty());
        rt.remove(h_cli);
        rt.remove(h_ext);
        rt.remove(h_core);
        if rt.is_stepped() {
            assert!(rt.run_until_settled(2_000).is_settled());
        }
        assert!(rt.check_invariants().is_empty());
    }

    let rt_stepped = Runtime::stepped(1102);
    run_unified_assembly(&rt_stepped);

    let rt_real = Runtime::builder().native_workers(2).module_workers(2).build();
    run_unified_assembly(&rt_real);
    rt_real.shutdown();
}

// Library crates never read process-environment configuration

#[test]
fn library_crates_never_read_process_env_config() {
    let crates_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates");
    for dir in [
        "funga-stroma-core/src",
        "funga-stroma/src",
        "funga-stroma-host/src",
        "funga-stroma-wire/src",
        "funga-stroma-macros/src",
    ] {
        let base = crates_root.join(dir);
        let mut stack = vec![base];
        while let Some(p) = stack.pop() {
            for entry in std::fs::read_dir(&p).expect("read_dir") {
                let ep = entry.expect("entry").path();
                if ep.is_dir() {
                    stack.push(ep);
                } else if ep.extension().is_some_and(|e| e == "rs") {
                    let src = std::fs::read_to_string(&ep).expect("read .rs");
                    // `sweep` drives tests and is not in a program's build. It takes the run to repeat
                    // from the variable that a failed run prints.
                    if ep.ends_with("funga-stroma/src/faults.rs") {
                        assert_eq!(
                            src.matches("std::env::var(\"STROMA_REPLAY\")").count(),
                            src.matches("std::env::var").count()
                        );
                        continue;
                    }
                    assert!(
                        !src.contains("std::env::var"),
                        "forbidden process-env config read found in {}",
                        ep.display()
                    );
                }
            }
        }
    }
}

// Native funga_stroma::log routes to LogPlugin

#[test]
fn native_log_routes_to_log_plugin() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "log-route/Ping@1", key = (), reply = u64)]
    struct LogPing(u32);

    fn on_ping(m: In<LogPing>, ctx: Ctx) -> Reply<u64> {
        funga_stroma::log(&format!("native-log-ping:{}", m.0));
        Reply(ctx.actor_id())
    }

    struct LogPingPlugin;
    impl Plugin for LogPingPlugin {
        type Face = To<LogPing>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<LogPing>, SetupError> {
            let ping = s.message::<LogPing>(());
            s.actor(on_ping, ping);
            Ok(ping)
        }
    }

    let rt = Runtime::stepped(1201);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_p, ping) = rt.add(LogPingPlugin, ()).expect("LogPingPlugin");

    let aid = rt.block_on(ping.ask(LogPing(42))).unwrap().unwrap();
    assert_ne!(aid, 0);
    assert!(rt.run_until_settled(1_000).is_settled());
    let logs = core.log.as_ref().unwrap().history.get().unwrap().unwrap().entries;
    assert!(logs.iter().any(|e| e.message == "native-log-ping:42"));

    rt.remove(h_p);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Guest random_bytes is deterministic when seeded and refused without a grant

#[test]
fn module_random_bytes_is_deterministic_when_seeded_and_refused_without_grant() {
    let run_rng = |seed: u64| -> (String, Result<String, CallError>) {
        let rt = Runtime::stepped(1202);
        let (h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(seed), ())
            .expect("CorePlugins");
        let host = core.loader.as_ref().unwrap().host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let bytes = wasm("test-runtime-v1");
        let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
        assert!(rt.run_until_settled(5_000).is_settled());

        struct RngCli;
        impl Plugin for RngCli {
            type Face = To<SysCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<To<SysCmd>, SetupError> {
                Ok(s.import_message::<SysCmd>(()))
            }
        }
        let (hc, cmd) = rt.add(RngCli, ()).expect("RngCli");
        let hex = rt.block_on(cmd.ask(SysCmd::RandomHex(16))).unwrap().unwrap().unwrap();
        assert_eq!(hex.len(), 32);

        assert!(host.grants().revoke("rt-test", "core/RandomBytes@1", Dir::Service));
        let denied = rt.block_on(cmd.ask(SysCmd::RandomHex(16))).unwrap().unwrap();

        let u = rt
            .block_on({
                let h = host.clone();
                let m = loaded.m.clone();
                async move { h.unload_async(&m).await }
            })
            .unwrap()
            .unwrap();
        assert!(u.slots_left.is_empty());
        rt.remove(hc);
        rt.remove(h_core);
        assert!(rt.run_until_settled(1_000).is_settled());
        assert!(rt.check_invariants().is_empty());
        (hex, denied)
    };
    let (h1, d1) = run_rng(555);
    let (h2, _) = run_rng(555);
    let (h3, _) = run_rng(777);
    assert_eq!(h1, h2);
    assert_ne!(h1, h3);
    assert!(matches!(d1, Err(CallError::Refused(ref r)) if r.target == "core/RandomBytes@1"));
}

// Stepped advance_by advances the clock and fires timers even while a module spins

#[test]
fn stepped_clock_advances_and_fires_timers_while_a_module_spins() {
    let rt = Runtime::stepped(1203);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host.load(&bytes, &eng, &arr, LoadOpts::default()).expect("load");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let ticks = Arc::new(parking_lot::Mutex::new(Vec::<u64>::new()));
    let t_c = ticks.clone();
    rt.spawn_background("timer-check", async move {
        let _ = funga_stroma::sleep(Duration::from_millis(10)).await;
        t_c.lock().push(funga_stroma::now_ns());
        let _ = funga_stroma::sleep(Duration::from_millis(15)).await;
        t_c.lock().push(funga_stroma::now_ns());
    });
    let s0 = rt.run_until_settled(200);
    assert!(matches!(s0, SettleOutcome::Settled { pending_oneshot_timers, .. } if pending_oneshot_timers >= 1));

    let (h_cli, cli) = rt.add(SpinAndTrapClient, ()).expect("SpinAndTrapClient");
    let spin_to = cli.spin;
    rt.spawn_background("spin-ask", async move {
        let _ = spin_to.ask(SpinReq).await;
    });

    let t_start = rt.now().0;
    let out = rt.advance_by(Duration::from_millis(30), 200);
    assert_eq!(rt.now().0, t_start + 30_000_000);
    assert!(matches!(out, SettleOutcome::BudgetExceeded { pending_replies, .. } if pending_replies >= 1));
    assert_eq!(ticks.lock().clone(), vec![t_start + 10_000_000, t_start + 25_000_000]);

    let u = rt
        .block_on({
            let h = host.clone();
            let m = loaded.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u.slots_left.is_empty());
    rt.remove(h_cli);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Grantless module cannot corrupt foreign or private state, even with 0xFF-leading keys

#[test]
fn hostile_module_cannot_corrupt_foreign_or_private_state_with_0xff_keys() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "iso-tgt/Target@1", key = ())]
    struct IsoTargetState(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "iso-tgt/Set@1", key = (), reply = u32)]
    struct IsoSetTarget(u32);

    fn on_set(m: In<IsoSetTarget>, st: &mut IsoTargetState) -> Reply<u32> {
        st.0 = m.0;
        Reply(st.0)
    }

    struct IsoTargetPlugin;
    impl Plugin for IsoTargetPlugin {
        type Face = Read<IsoTargetState>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Read<IsoTargetState>, SetupError> {
            let st = s.state_with((), IsoTargetState(42));
            let set = s.message::<IsoSetTarget>(());
            s.group(st).on(set, on_set);
            Ok(st.read_only())
        }
    }

    let rt = Runtime::stepped(9002);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let (h_tgt, tgt_rd) = rt.add(IsoTargetPlugin, ()).expect("IsoTargetPlugin");
    let rt_wasm = wasm("test-runtime-v1");
    let rt_mod = host
        .load(&rt_wasm, &eng, &arr, LoadOpts::default())
        .expect("load rt-test");
    let iso_wasm = wasm("test-family-isolation");
    let iso_mod = host
        .load(&iso_wasm, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load family-iso");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&rt_mod.m), ModStatus::Running);
    assert_eq!(host.status(&iso_mod.m), ModStatus::Running);

    struct IsoCliPlugin;
    struct IsoCliFace {
        pub_rd: Read<PubState>,
        bump: To<BumpBothReq>,
        read_both: To<ReadBothReq>,
        fam_cmd: To<FamCmd>,
        items: FamilyRead<Item>,
        iso_cmd: To<IsolationCmd>,
    }
    impl Plugin for IsoCliPlugin {
        type Face = IsoCliFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<IsoCliFace, SetupError> {
            let face = s.import_face::<RuntimeTestFace>(());
            Ok(IsoCliFace {
                pub_rd: s.import_state::<PubState>(()),
                bump: s.import_message::<BumpBothReq>(()),
                read_both: s.import_message::<ReadBothReq>(()),
                fam_cmd: s.import_message::<FamCmd>(()),
                items: face.items,
                iso_cmd: s.import_message::<IsolationCmd>(()),
            })
        }
    }
    let (h_cli, cli) = rt.add(IsoCliPlugin, ()).expect("IsoCliPlugin");

    assert_eq!(rt.block_on(cli.bump.ask(BumpBothReq(11))).unwrap().unwrap(), (11, 21));
    assert_eq!(
        rt.block_on(cli.fam_cmd.ask(FamCmd::Put("k1".into(), "safe".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "ok"
    );

    // 255-byte and 511-byte String keys (whose length prefix starts with 0xFF) work in managed families.
    let k255 = "w".repeat(255);
    let k511 = "z".repeat(511);
    assert_eq!(
        rt.block_on(cli.fam_cmd.ask(FamCmd::Put(k255.clone(), "wasm255".into())))
            .unwrap()
            .unwrap(),
        Ok("ok".into())
    );
    assert_eq!(
        rt.block_on(cli.fam_cmd.ask(FamCmd::Put(k511.clone(), "wasm511".into())))
            .unwrap()
            .unwrap(),
        Ok("ok".into())
    );
    assert_eq!(rt.family_get(cli.items, k255.as_str()), Some(Item("wasm255".into())));
    assert_eq!(rt.family_get(cli.items, k511.as_str()), Some(Item("wasm511".into())));

    let ask_iso = |cmd: IsolationCmd| -> String { rt.block_on(cli.iso_cmd.ask(cmd)).unwrap().unwrap() };

    let r1 = ask_iso(IsolationCmd::Overwrite {
        kind: "rt-test/PubState@1".into(),
        bytes: PubState { val: 999, tag: 9 }.to_bytes(),
    });
    assert!(
        r1.contains("Refused"),
        "Overwrite on rt-test/PubState@1 must be refused: {r1}"
    );
    let r1m = ask_iso(IsolationCmd::OverwriteManaged {
        kind: "rt-test/PubState@1".into(),
        scope: vec![],
        key: vec![],
        bytes: PubState { val: 999, tag: 9 }.to_bytes(),
    });
    assert!(
        r1m.contains("Refused"),
        "OverwriteManaged on rt-test/PubState@1 must be refused: {r1m}"
    );

    let r2 = ask_iso(IsolationCmd::OverwriteManaged {
        kind: "rt-test/Item@1".into(),
        scope: vec![],
        key: "k1".to_string().encode_key(),
        bytes: Item("corrupt".into()).to_bytes(),
    });
    assert!(
        r2.contains("Refused"),
        "OverwriteManaged on rt-test/Item@1 must be refused: {r2}"
    );
    let r2rm = ask_iso(IsolationCmd::RemoveManaged {
        kind: "rt-test/Item@1".into(),
        scope: vec![],
        key: "k1".to_string().encode_key(),
    });
    assert!(
        r2rm.contains("Refused"),
        "RemoveManaged on rt-test/Item@1 must be refused: {r2rm}"
    );

    let r3 = ask_iso(IsolationCmd::Overwrite {
        kind: "iso-tgt/Target@1".into(),
        bytes: IsoTargetState(999).to_bytes(),
    });
    assert!(
        r3.contains("Refused"),
        "Overwrite on native iso-tgt/Target@1 must be refused: {r3}"
    );
    let r3rm = ask_iso(IsolationCmd::Remove {
        kind: "iso-tgt/Target@1".into(),
    });
    assert!(
        r3rm.contains("Refused"),
        "Remove on native iso-tgt/Target@1 must be refused: {r3rm}"
    );

    let r4 = ask_iso(IsolationCmd::ReadPriv {
        kind: "rt-test/PrivState@1".into(),
    });
    assert_eq!(r4, "found=[]");
    let r5 = ask_iso(IsolationCmd::WritePriv {
        kind: "rt-test/PrivState@1".into(),
        bytes: PrivState(999).to_bytes(),
    });
    assert_eq!(r5, "[]");

    let r6 = ask_iso(IsolationCmd::PublishViaFamilyHandle {
        kind: "rt-test/PubState@1".into(),
        bytes: PubState { val: 888, tag: 8 }.to_bytes(),
    });
    assert!(r6.contains("w_open=Refused") && (r6.contains("ro_open=Refused") || r6.contains("ro_slot_open=Refused")));
    let r7 = ask_iso(IsolationCmd::PublishViaFamilyHandle {
        kind: "iso-tgt/Target@1".into(),
        bytes: IsoTargetState(888).to_bytes(),
    });
    assert!(r7.contains("w_open=Refused") && (r7.contains("ro_open=Refused") || r7.contains("ro_slot_open=Refused")));

    assert_eq!(cli.pub_rd.get().unwrap().unwrap().val, 11);
    assert_eq!(rt.block_on(cli.read_both.ask(ReadBothReq)).unwrap().unwrap(), (11, 21));
    assert_eq!(rt.family_get(cli.items, "k1"), Some(Item("safe".into())));
    assert_eq!(tgt_rd.get().unwrap(), Some(IsoTargetState(42)));

    let u1 = rt
        .block_on({
            let h = host.clone();
            let m = iso_mod.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u1.slots_left.is_empty());
    let u2 = rt
        .block_on({
            let h = host.clone();
            let m = rt_mod.m.clone();
            async move { h.unload_async(&m).await }
        })
        .unwrap()
        .unwrap();
    assert!(u2.slots_left.is_empty());
    rt.remove(h_cli);
    rt.remove(h_tgt);
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Restarting a NeverStarted module repeatedly does not stick and unloads cleanly

#[test]
fn never_started_module_restarts_cleanly_and_unloads() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bad_wasm = wasm("test-setup-err");
    let loaded = host
        .load(&bad_wasm, &eng, &arr, LoadOpts::default())
        .expect("load setup-err");
    host.wait_status(
        &loaded.m,
        |s| matches!(s, ModStatus::Failed(_)),
        Duration::from_secs(10),
    )
    .expect("initial Failed status");
    assert!(matches!(host.ending(&loaded.m), Some(ActorEnding::NeverStarted(_))));

    for round in 1..=2 {
        host.restart(&loaded.m, &format!("retry-{round}"));
        std::thread::sleep(Duration::from_millis(40));
        host.wait_status(
            &loaded.m,
            |s| matches!(s, ModStatus::Failed(_)),
            Duration::from_secs(10),
        )
        .unwrap_or_else(|st| panic!("restart #{round} stuck at {st:?} instead of Failed"));
        assert!(matches!(host.ending(&loaded.m), Some(ActorEnding::NeverStarted(_))));
    }

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    assert_eq!(host.status(&loaded.m), ModStatus::Unloaded);

    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Asking a module's private message, or a Failed / Gone module, fails immediately without hanging

#[test]
fn asking_private_failed_or_gone_module_targets_fails_immediately() {
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bytes = wasm("test-runtime-v1");
    let loaded = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                restart: ModRestart {
                    max: 1,
                    base: Duration::from_millis(5),
                    max_delay: Duration::from_millis(5),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load");
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    struct TargetCli;
    struct TargetFace {
        echo: To<EchoReq>,
        trap: To<TrapReq>,
        priv_inc: To<PrivIncReq>,
        read_both: To<ReadBothReq>,
        iso_cmd: To<IsolationCmd>,
    }
    impl Plugin for TargetCli {
        type Face = TargetFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<TargetFace, SetupError> {
            Ok(TargetFace {
                echo: s.import_message::<EchoReq>(()),
                trap: s.import_message::<TrapReq>(()),
                priv_inc: s.import_message_from::<PrivIncReq>("rt-test", ()),
                read_both: s.import_message::<ReadBothReq>(()),
                iso_cmd: s.import_message::<IsolationCmd>(()),
            })
        }
    }
    let (h_cli, cli) = rt.add(TargetCli, ()).expect("TargetCli");
    let (echo, trap, priv_inc) = (cli.echo, cli.trap, cli.priv_inc);

    // Calling a running module's private message fails immediately with PrivateSlot.
    let (tx_p, rx_p) = std::sync::mpsc::channel();
    let rt_p = rt.clone();
    std::thread::spawn(move || {
        let _ = tx_p.send(rt_p.block_on(priv_inc.ask(PrivIncReq(7))).unwrap());
    });
    let res_priv = rx_p
        .recv_timeout(Duration::from_secs(10))
        .expect("ask to private message hung");
    assert!(matches!(res_priv, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::PrivateSlot));

    let res_priv_to = rt
        .block_on(priv_inc.ask_timeout(PrivIncReq(7), Duration::from_secs(60)))
        .unwrap();
    assert!(matches!(res_priv_to, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::PrivateSlot));

    let res_priv_send = priv_inc.try_send(PrivIncReq(7));
    assert!(matches!(res_priv_send, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::PrivateSlot));

    // Cross-module call to a private message fails with PrivateSlot even with Dir::Call granted.
    host.grants()
        .grant("family-iso", "rt-test/PrivInc@1", Dir::Call, None, "priv-test");
    let iso_wasm = wasm("test-family-isolation");
    let iso_mod = host
        .load(&iso_wasm, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load family-iso");
    host.wait_status(&iso_mod.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("family-iso running");
    let wasm_priv_res = rt
        .block_on(cli.iso_cmd.ask(IsolationCmd::CallPrivate {
            kind: "rt-test/PrivInc@1".into(),
            bytes: PrivIncReq(7).to_bytes(),
        }))
        .unwrap()
        .unwrap();
    assert!(wasm_priv_res.contains("PrivateSlot"), "got: {wasm_priv_res}");
    let rep_iso = host
        .unload(&iso_mod.m, Duration::from_secs(10))
        .expect("unload family-iso");
    assert!(rep_iso.slots_left.is_empty());
    assert_eq!(rt.block_on(cli.read_both.ask(ReadBothReq)).unwrap().unwrap(), (0, 10));

    // Exhaust restart budget (max: 1 -> 2 traps => terminal ModStatus::Failed).
    for _ in 0..2 {
        let _ = rt.block_on(trap.ask(TrapReq));
        std::thread::sleep(Duration::from_millis(30));
    }
    host.wait_status(
        &loaded.m,
        |s| matches!(s, ModStatus::Failed(_)),
        Duration::from_secs(10),
    )
    .expect("entered terminal Failed");

    let (tx_f, rx_f) = std::sync::mpsc::channel();
    let rt_f = rt.clone();
    std::thread::spawn(move || {
        let _ = tx_f.send(rt_f.block_on(echo.ask(EchoReq(1))).unwrap());
    });
    let res_failed = rx_f
        .recv_timeout(Duration::from_secs(10))
        .expect("ask to Failed target hung");
    assert!(matches!(res_failed, Err(CallError::Failed(_))));

    let rep = host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    let (tx_g, rx_g) = std::sync::mpsc::channel();
    let rt_g = rt.clone();
    std::thread::spawn(move || {
        let _ = tx_g.send(rt_g.block_on(echo.ask(EchoReq(2))).unwrap());
    });
    let res_gone = rx_g
        .recv_timeout(Duration::from_secs(10))
        .expect("ask to Gone target hung");
    assert!(matches!(res_gone, Err(CallError::Gone(_))));

    rt.remove(h_cli);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Host erased state publish refuses a group-owned slot

#[test]
fn host_erased_state_publish_refuses_group_owned_slot() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "erased-pub/Counter@1", key = ())]
    struct GroupCounter(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "erased-pub/Inc@1", key = (), reply = u32)]
    struct GroupInc;

    fn on_inc(_: In<GroupInc>, st: &mut GroupCounter) -> Reply<u32> {
        st.0 += 1;
        Reply(st.0)
    }

    struct GroupPlugin;
    impl Plugin for GroupPlugin {
        type Face = (StateSlot<GroupCounter>, To<GroupInc>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let st = s.state::<GroupCounter>(());
            let inc = s.message::<GroupInc>(());
            s.group(st).on(inc, on_inc);
            Ok((st, inc))
        }
    }

    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let (h_core, _core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let (h_p, (st, inc)) = rt.add(GroupPlugin, ()).expect("GroupPlugin");

    assert_eq!(rt.block_on(inc.ask(GroupInc)).unwrap().unwrap(), 1);
    assert!(st.publish(GroupCounter(100)).is_err());

    let erased = funga_stroma_host::native::state(rt.host_system(), "erased-pub/Counter@1", &[]).expect("erased state");
    assert!(erased.publish(&GroupCounter(555).to_bytes(), None).is_err());
    assert!(erased.publish_if_changed(&GroupCounter(555).to_bytes(), None).is_err());
    assert!(erased.init_once(&GroupCounter(555).to_bytes()).is_err());
    assert_eq!(st.get().unwrap(), Some(GroupCounter(1)));
    assert_eq!(rt.block_on(inc.ask(GroupInc)).unwrap().unwrap(), 2);

    rt.remove(h_p);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}
