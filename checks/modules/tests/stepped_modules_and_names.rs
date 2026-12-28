//! Stepped WebAssembly modules, loader-assigned module names, multi-runtime lockstep network
//! simulation with deterministic replay, declared-vs-actual startup checks, 14-input module
//! bundles, reserved prefix refusal, and concurrent module/dynamic-export startup races.
use funga_stroma::{
    ActorEnding, CallError, Codec, Emit, Event, Key, Message, Plugin, Runtime, SettleOutcome, Setup, SetupError, State,
    StateSlot, TestRuntime, To, TraceEvent, parse_trace_jsonl,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::Visibility;
use funga_stroma_host::core_plugins::{CoreFace, CorePlugins};
use funga_stroma_host::decl::DeclDiff;
use funga_stroma_host::manager::{Arrangement, Loaded, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModShared, ModStatus, UnloadReport};
use funga_stroma_host::native;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine, ticker_wt};
use module_tests::synthetic::{build_hijack_wasm, build_opening_wasm, build_strictly_opening_wasm};
use module_tests::test_net::TestNetworkHub;
use module_tests::wasm;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier, OnceLock};
use std::time::Duration;
use test_peer::{BundleSum, PeerCmd, PeerState};

fn peer_staged() -> &'static StagedModule {
    static STAGED: OnceLock<StagedModule> = OnceLock::new();
    STAGED.get_or_init(|| {
        let eng = wt_engine(WtConfig::deterministic()).expect("deterministic wasmtime engine");
        StagedModule::compile(&wasm("test-peer"), &eng).expect("compile test-peer")
    })
}

fn ask_peer_stepped(rt: &mut TestRuntime, kind: &str, cmd: &PeerCmd) -> Result<String, CallError> {
    let req = native::req(rt.host_system(), kind, &[]).expect("peer req slot");
    let rx = req
        .send(&cmd.to_bytes(), 0, true, None, None, rt.host_system().rt.now(), 0)
        .expect("send peer cmd")
        .expect("reply rx");
    let bytes = rt.block_on(rx).expect("stepped ask did not complete")?;
    Ok(String::from_bytes(&bytes).expect("decode String reply"))
}

fn read_peer_state(rt: &TestRuntime, kind: &str) -> PeerState {
    let slot = native::state(rt.host_system(), kind, &[]).expect("peer state slot");
    let (_, bytes) = slot.latest().expect("peer state present");
    PeerState::from_bytes(&bytes).expect("decode PeerState")
}

fn read_bundle_sum(rt: &TestRuntime, kind: &str) -> BundleSum {
    let slot = native::state(rt.host_system(), kind, &[]).expect("bundle sum slot");
    let (_, bytes) = slot.latest().expect("bundle sum present");
    BundleSum::from_bytes(&bytes).expect("decode BundleSum")
}

fn setup_stepped_peer_rt(
    rt_seed: u64,
    rng_seed: u64,
    hub: Option<&TestNetworkHub>,
    peer_name: &str,
) -> (
    TestRuntime,
    funga_stroma::PluginHandle,
    CoreFace,
    Option<funga_stroma::PluginHandle>,
    Arrangement,
    Loaded,
) {
    let rt = TestRuntime::new(rt_seed);
    rt.enable_trace(true);
    let (h_core, core) = rt
        .add(CorePlugins::default().with_seeded_random(rng_seed), ())
        .expect("mount CorePlugins with SeededRandomPlugin");
    let h_net = hub.map(|h| rt.add(h.plugin_for(peer_name), ()).expect("mount TestNetworkPlugin").0);
    let host = &core.loader.as_ref().expect("ModuleLoaderPlugin").host;
    host.grants()
        .grant(peer_name, "net/Send@1", Dir::Call, None, "net-test");
    host.grants()
        .grant(peer_name, "net/Recv@1", Dir::Subscribe, None, "net-test");

    let arr = Arrangement::for_runtime(&rt);
    let loaded = host
        .load_staged(
            peer_staged(),
            &arr,
            LoadOpts {
                name: Some(peer_name.into()),
                restart: ModRestart {
                    max: 0,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load peer on stepped runtime");

    let settled = rt.run_until_settled(5_000);
    assert!(
        settled.is_settled(),
        "peer `{peer_name}` failed to settle at startup: {settled:?}, status={:?}, diffs={:?}",
        host.status(&loaded.m),
        host.decl_diffs(&loaded.m)
    );
    assert_eq!(
        host.status(&loaded.m),
        ModStatus::Running,
        "peer `{peer_name}` not Running: status={:?}, diffs={:?}",
        host.status(&loaded.m),
        host.decl_diffs(&loaded.m)
    );
    assert!(host.decl_diffs(&loaded.m).is_empty());
    (rt, h_core, core, h_net, arr, loaded)
}

fn unload_stepped(rt: &mut TestRuntime, host: &Host, m: &Arc<ModShared>) -> UnloadReport {
    let h = host.clone();
    let m = m.clone();
    rt.block_on(async move { h.unload_async(&m).await })
        .expect("unload_async completed")
        .expect("unload_async ok")
}

#[test]
fn stepped_runtime_serves_random_and_log_deterministically() {
    let run_once = |rng_seed: u64| -> (String, String, Vec<(String, String)>, u64) {
        let (mut rt, h_core, core, _h_net, _arr, loaded) = setup_stepped_peer_rt(101, rng_seed, None, "alpha");
        let host = core.loader.as_ref().unwrap().host.clone();
        let log_history = core.log.as_ref().unwrap().history;

        let r1 = ask_peer_stepped(&mut rt, "alpha/Cmd@1", &PeerCmd::DrawRandom(16)).expect("DrawRandom 1");
        let r2 = ask_peer_stepped(&mut rt, "alpha/Cmd@1", &PeerCmd::DrawRandom(16)).expect("DrawRandom 2");
        assert_eq!(r1.len(), 32, "16 random bytes = 32 hex chars");
        assert_eq!(r2.len(), 32);
        assert_ne!(r1, r2, "consecutive seeded draws advance PRNG state");

        let _ = ask_peer_stepped(
            &mut rt,
            "alpha/Cmd@1",
            &PeerCmd::WriteLog("hello-from-stroma-log".into()),
        )
        .expect("WriteLog");
        let _ = ask_peer_stepped(
            &mut rt,
            "alpha/Cmd@1",
            &PeerCmd::WriteStdout("hello-from-stdout\n".into()),
        )
        .expect("WriteStdout");
        assert!(rt.run_until_settled(2_000).is_settled());

        let entries: Vec<(String, String)> = log_history
            .get()
            .unwrap()
            .unwrap()
            .entries
            .into_iter()
            .map(|e| (e.module, e.message))
            .collect();

        let t0 = rt.now().0;
        let sleep_rep = ask_peer_stepped(&mut rt, "alpha/Cmd@1", &PeerCmd::SleepAndStamp(25)).expect("SleepAndStamp");
        let t1 = rt.now().0;
        assert_eq!(
            sleep_rep,
            format!("{t0}->{t1}"),
            "exact virtual sleep start->end timestamps"
        );
        assert_eq!(t1 - t0, 25_000_000, "virtual clock advanced 25ms");

        let unload = unload_stepped(&mut rt, &host, &loaded.m);
        assert!(unload.slots_left.is_empty());
        rt.remove(h_core);
        assert!(rt.run_until_settled(1_000).is_settled());
        assert!(rt.check_invariants().is_empty());
        (r1, r2, entries, t1 - t0)
    };

    let (a1, a2, logs_a, dt_a) = run_once(12345);
    let (b1, b2, logs_b, dt_b) = run_once(12345);
    let (c1, _c2, _logs_c, _dt_c) = run_once(99999);

    assert_eq!(a1, b1, "same seed yields identical random output");
    assert_eq!(a2, b2, "same seed yields identical second random draw");
    assert_ne!(a1, c1, "different seed yields different random output");
    assert_eq!(dt_a, dt_b);
    assert_eq!(logs_a, logs_b);
    assert!(
        logs_a
            .iter()
            .any(|(m, msg)| m == "alpha" && msg == "hello-from-stroma-log"),
        "LogPlugin receives log entries: {logs_a:?}"
    );
    assert!(
        logs_a.iter().any(|(m, msg)| m == "alpha" && msg == "hello-from-stdout"),
        "LogPlugin receives stdout log entries: {logs_a:?}"
    );
}

#[test]
fn loader_assigned_names_isolate_duplicate_module_binaries() {
    let mut rt = TestRuntime::new(202);
    let (h_core, core) = rt
        .add(CorePlugins::default().with_seeded_random(7), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let m_alpha = host
        .load_staged(
            peer_staged(),
            &arr,
            LoadOpts {
                name: Some("alpha".into()),
                ..Default::default()
            },
        )
        .expect("load as alpha");
    let m_beta = host
        .load_staged(
            peer_staged(),
            &arr,
            LoadOpts {
                name: Some("beta".into()),
                ..Default::default()
            },
        )
        .expect("load as beta");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&m_alpha.m), ModStatus::Running);
    assert_eq!(host.status(&m_beta.m), ModStatus::Running);

    assert_eq!(
        ask_peer_stepped(&mut rt, "alpha/Cmd@1", &PeerCmd::WhoAmI).unwrap(),
        "alpha"
    );
    assert_eq!(
        ask_peer_stepped(&mut rt, "beta/Cmd@1", &PeerCmd::WhoAmI).unwrap(),
        "beta"
    );
    assert_eq!(read_peer_state(&rt, "alpha/State@1").loaded_name, "alpha");
    assert_eq!(read_peer_state(&rt, "beta/State@1").loaded_name, "beta");

    let r_alpha = ask_peer_stepped(&mut rt, "alpha/Cmd@1", &PeerCmd::DrawRandom(8)).unwrap();
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(read_peer_state(&rt, "alpha/State@1").last_random_hex, r_alpha);
    assert_eq!(read_peer_state(&rt, "beta/State@1").last_random_hex, "");

    // A module hardcoding `dia/*` exports fails prefix ownership under loader name `other`.
    let dia_wasm = wasm("test-diamond");
    let err = match host.load(
        &dia_wasm,
        &eng,
        &arr,
        LoadOpts {
            name: Some("other".into()),
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("hardcoded dia/* exports must be refused when loaded under name `other`"),
        Err(e) => e,
    };
    assert!(
        err.contains("other/") && err.contains("dia/"),
        "error must explain prefix ownership under loader-assigned name `other`: {err}"
    );

    let r1 = unload_stepped(&mut rt, &host, &m_alpha.m);
    let r2 = unload_stepped(&mut rt, &host, &m_beta.m);
    assert!(r1.slots_left.is_empty() && r2.slots_left.is_empty());
    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

struct LockstepResult {
    state_a: PeerState,
    state_relay: PeerState,
    state_b: PeerState,
    nonces: Vec<String>,
    trace_a: String,
    trace_relay: String,
    trace_b: String,
}

fn run_lockstep_scenario(seed: u64) -> LockstepResult {
    let hub = TestNetworkHub::new();

    let (mut rt_a, h_core_a, core_a, h_net_a, _aa, mod_a) =
        setup_stepped_peer_rt(seed.wrapping_add(1), seed.wrapping_add(11), Some(&hub), "client-a");
    let (mut rt_r, h_core_r, core_r, h_net_r, _ar, mod_r) =
        setup_stepped_peer_rt(seed.wrapping_add(2), seed.wrapping_add(22), Some(&hub), "relay");
    let (mut rt_b, h_core_b, core_b, h_net_b, _ab, mod_b) =
        setup_stepped_peer_rt(seed.wrapping_add(3), seed.wrapping_add(33), Some(&hub), "client-b");

    // Advance relay's virtual clock independently by 50ms.
    let base_t = rt_r.now().0;
    assert_eq!(rt_a.now().0, base_t);
    assert_eq!(rt_b.now().0, base_t);
    assert!(rt_r.advance_by(Duration::from_millis(50), 2_000).is_settled());
    assert_eq!(rt_r.now().0, base_t + 50_000_000);
    assert_eq!(rt_a.now().0, base_t);
    assert_eq!(rt_b.now().0, base_t);

    let mut nonces = Vec::new();
    for msg in ["FWD:client-b:msg1", "FWD:client-b:msg2", "FWD:client-b:msg3"] {
        rt_a.record_event("net.send_cmd", msg);
        let nonce = ask_peer_stepped(
            &mut rt_a,
            "client-a/Cmd@1",
            &PeerCmd::SendFrame {
                to: "relay".into(),
                body: msg.into(),
            },
        )
        .expect("SendFrame");
        nonces.push(nonce);
        assert!(rt_a.run_until_settled(2_000).is_settled());
    }

    let held = hub.in_flight();
    assert_eq!(held.len(), 3, "all 3 frames held in TestNetworkHub");
    let id1 = held[0].id;
    let id2 = held[1].id;
    let id3 = held[2].id;

    // Drop frame 2, duplicate frame 1, and reorder frame 3 before frame 1.
    assert!(hub.drop_id(id2).is_some());
    assert!(hub.duplicate_id(id1).is_some());
    assert!(hub.swap_in_flight(0, 1));
    assert_eq!(hub.in_flight_len(), 3);
    assert_eq!(hub.in_flight()[0].id, id3);

    for step_idx in 0..3u64 {
        let f = hub.deliver_next().expect("frame").expect("delivered to relay");
        rt_r.record_event("net.deliver", format!("id={} from={}", f.id, f.from));
        let out = rt_r.run_until_settled(5_000);
        assert!(out.is_settled(), "relay step {step_idx} did not settle: {out:?}");
        assert!(rt_r.advance_by(Duration::from_millis(10), 2_000).is_settled());
    }

    assert_eq!(hub.in_flight_len(), 3, "relay queued 3 forwarded frames for client-b");
    for _ in 0..3 {
        let f = hub.deliver_next().expect("fwd frame").expect("delivered to client-b");
        rt_b.record_event("net.deliver", format!("id={} from={}", f.id, f.from));
        assert!(rt_b.run_until_settled(5_000).is_settled());
    }
    assert_eq!(hub.in_flight_len(), 0);

    let state_a = read_peer_state(&rt_a, "client-a/State@1");
    let state_relay = read_peer_state(&rt_r, "relay/State@1");
    let state_b = read_peer_state(&rt_b, "client-b/State@1");

    assert_eq!(state_relay.forwarded, 3);
    assert_eq!(state_b.received.len(), 3);
    assert_eq!(
        state_b.received[0],
        format!("relay:FROM:client-a:msg3#{}@{}", nonces[2], base_t + 50_000_000)
    );
    assert_eq!(
        state_b.received[1],
        format!("relay:FROM:client-a:msg1#{}@{}", nonces[0], base_t + 60_000_000)
    );
    assert_eq!(
        state_b.received[2],
        format!("relay:FROM:client-a:msg1#{}@{}", nonces[0], base_t + 70_000_000)
    );

    let trace_a = rt_a.trace_jsonl();
    let trace_relay = rt_r.trace_jsonl();
    let trace_b = rt_b.trace_jsonl();

    for (rt, h_core, core, h_net, loaded) in [
        (&mut rt_a, h_core_a, core_a, h_net_a, mod_a),
        (&mut rt_r, h_core_r, core_r, h_net_r, mod_r),
        (&mut rt_b, h_core_b, core_b, h_net_b, mod_b),
    ] {
        let host = core.loader.as_ref().unwrap().host.clone();
        let u = unload_stepped(rt, &host, &loaded.m);
        assert!(u.slots_left.is_empty());
        if let Some(hn) = h_net {
            rt.remove(hn);
        }
        rt.remove(h_core);
        assert!(rt.run_until_settled(2_000).is_settled());
        assert!(rt.check_invariants().is_empty());
    }

    LockstepResult {
        state_a,
        state_relay,
        state_b,
        nonces,
        trace_a,
        trace_relay,
        trace_b,
    }
}

#[test]
fn multi_runtime_lockstep_network_simulation_replays_deterministically() {
    let run1 = run_lockstep_scenario(20261122);
    let run2 = run_lockstep_scenario(20261122);

    assert_eq!(run1.state_a, run2.state_a);
    assert_eq!(run1.state_relay, run2.state_relay);
    assert_eq!(run1.state_b, run2.state_b);
    assert_eq!(run1.nonces, run2.nonces, "seeded nonces replay bit-for-bit");
    assert_eq!(run1.trace_a, run2.trace_a, "client-a trace replays identically");
    assert_eq!(run1.trace_relay, run2.trace_relay, "relay trace replays identically");
    assert_eq!(run1.trace_b, run2.trace_b, "client-b trace replays identically");

    for trace in [&run1.trace_a, &run1.trace_relay, &run1.trace_b] {
        assert!(!trace.is_empty());
        for line in trace.lines() {
            assert!(
                line.starts_with("{\"v\":1,"),
                "trace line missing version header: {line}"
            );
        }
        let parsed = parse_trace_jsonl(trace).expect("parse_trace_jsonl");
        assert!(parsed.iter().any(|e| matches!(e, TraceEvent::Step { .. })));
        assert!(parsed.iter().any(|e| matches!(e, TraceEvent::Custom { .. })));
    }
    let parsed_relay = parse_trace_jsonl(&run1.trace_relay).unwrap();
    assert!(
        parsed_relay
            .iter()
            .any(|e| matches!(e, TraceEvent::ClockAdvance { .. })),
        "relay trace records ClockAdvance events"
    );

    // Infinite spin on a stepped runtime hits SettleOutcome::BudgetExceeded cleanly.
    let (mut rt_spin, h_core, core, _hn, _a, mod_spin) = setup_stepped_peer_rt(55, 55, None, "spinner");
    let host = core.loader.as_ref().unwrap().host.clone();
    let req = native::req(rt_spin.host_system(), "spinner/Cmd@1", &[]).unwrap();
    let _rx = req
        .send(
            &PeerCmd::SpinForever.to_bytes(),
            0,
            true,
            None,
            None,
            rt_spin.host_system().rt.now(),
            0,
        )
        .unwrap()
        .unwrap();
    let outcome = rt_spin.run_until_settled(25);
    assert!(
        matches!(outcome, SettleOutcome::BudgetExceeded { steps: 25, .. }),
        "fuel-driven spinning module hits BudgetExceeded without hanging: {outcome:?}"
    );
    let unload = unload_stepped(&mut rt_spin, &host, &mod_spin.m);
    assert!(unload.slots_left.is_empty());
    rt_spin.remove(h_core);
    assert!(rt_spin.run_until_settled(1_000).is_settled());
    assert!(rt_spin.check_invariants().is_empty());
}

#[test]
fn declared_vs_actual_check_catches_all_four_mismatch_kinds() {
    let mut rt = TestRuntime::new(404);
    let (h_core, core) = rt.add(CorePlugins::default().with_seeded_random(1), ()).expect("core");
    let host = core.loader.as_ref().unwrap().host.clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // 1. Positive case: declared export, declared required need, and undeclared private slot.
    host.grants().grant("okmod", "ext/Cfg@1", Dir::Read, None, "decl-test");
    let decl_ok = concat!(
        "{\"module\":\"okmod\"}\n",
        "{\"export\":\"okmod/Out@1\",\"shape\":\"state\",\"key\":\"\",\"open\":true}\n",
        "{\"need\":\"ext/Cfg@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}\n",
    );
    let wasm_ok = build_opening_wasm(
        decl_ok,
        &[
            ("okmod/Out@1", 0, b"", 8),
            ("ext/Cfg@1", 0, b"", 0),
            ("okmod/Secret@1", 0, b"", 1),
        ],
    );
    let m_ok = host
        .load(&wasm_ok, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load okmod");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&m_ok.m), ModStatus::Running);
    assert!(host.decl_diffs(&m_ok.m).is_empty());
    let u_ok = unload_stepped(&mut rt, &host, &m_ok.m);
    assert!(u_ok.slots_left.is_empty());

    // 2. UndeclaredExport.
    let wasm_unexp = build_opening_wasm("{\"module\":\"bad1\"}\n", &[("bad1/Extra@1", 0, b"", 8)]);
    let m1 = host
        .load(&wasm_unexp, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load bad1");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert!(matches!(host.status(&m1.m), ModStatus::Failed(_)));
    assert!(matches!(host.ending(&m1.m), Some(ActorEnding::NeverStarted(_))));
    assert!(
        host.decl_diffs(&m1.m).contains(&DeclDiff::UndeclaredExport {
            kind: "bad1/Extra@1".into(),
            shape: "state".into(),
        }),
        "expected UndeclaredExport, got {:?}",
        host.decl_diffs(&m1.m)
    );
    let _ = unload_stepped(&mut rt, &host, &m1.m);

    // 3. DeclaredExportNeverOpened (even if opened privately).
    let decl_miss_exp = concat!(
        "{\"module\":\"bad2\"}\n",
        "{\"export\":\"bad2/Promised@1\",\"shape\":\"state\",\"key\":\"\",\"open\":true}\n",
    );
    let wasm_miss_exp = build_opening_wasm(decl_miss_exp, &[("bad2/Promised@1", 0, b"", 1)]);
    let m2 = host
        .load(&wasm_miss_exp, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load bad2");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert!(matches!(host.status(&m2.m), ModStatus::Failed(_)));
    assert!(matches!(host.ending(&m2.m), Some(ActorEnding::NeverStarted(_))));
    assert!(
        host.decl_diffs(&m2.m).contains(&DeclDiff::DeclaredExportNeverOpened {
            kind: "bad2/Promised@1".into(),
            shape: "state".into(),
            key: String::new(),
        }),
        "expected DeclaredExportNeverOpened, got {:?}",
        host.decl_diffs(&m2.m)
    );
    let _ = unload_stepped(&mut rt, &host, &m2.m);

    // 4. UndeclaredNeed (even if granted).
    host.grants()
        .grant("bad3", "ext/Hidden@1", Dir::Read, None, "decl-test");
    let wasm_unneed = build_opening_wasm("{\"module\":\"bad3\"}\n", &[("ext/Hidden@1", 0, b"", 0)]);
    let m3 = host
        .load(&wasm_unneed, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load bad3");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert!(matches!(host.status(&m3.m), ModStatus::Failed(_)));
    assert!(matches!(host.ending(&m3.m), Some(ActorEnding::NeverStarted(_))));
    assert!(
        host.decl_diffs(&m3.m).contains(&DeclDiff::UndeclaredNeed {
            kind: "ext/Hidden@1".into(),
            shape: "state".into(),
            dir: "read".into(),
        }),
        "expected UndeclaredNeed, got {:?}",
        host.decl_diffs(&m3.m)
    );
    let _ = unload_stepped(&mut rt, &host, &m3.m);

    // 5. DeclaredNeedNeverOpened.
    host.grants()
        .grant("bad4", "ext/Unused@1", Dir::Read, None, "decl-test");
    let decl_miss_need = concat!(
        "{\"module\":\"bad4\"}\n",
        "{\"need\":\"ext/Unused@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}\n",
    );
    let wasm_miss_need = build_opening_wasm(decl_miss_need, &[]);
    let m4 = host
        .load(&wasm_miss_need, &eng, &arr, LoadOpts::default())
        .expect("load bad4");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert!(matches!(host.status(&m4.m), ModStatus::Failed(_)));
    assert!(matches!(host.ending(&m4.m), Some(ActorEnding::NeverStarted(_))));
    assert!(
        host.decl_diffs(&m4.m).contains(&DeclDiff::DeclaredNeedNeverOpened {
            kind: "ext/Unused@1".into(),
            shape: "state".into(),
            dir: "read".into(),
        }),
        "expected DeclaredNeedNeverOpened, got {:?}",
        host.decl_diffs(&m4.m)
    );
    let _ = unload_stepped(&mut rt, &host, &m4.m);

    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn module_input_bundle_supports_fourteen_named_fields() {
    let (mut rt_w, h_core, core, _hn, _a, loaded) = setup_stepped_peer_rt(506, 506, None, "bundle-wasm");
    let host = core.loader.as_ref().unwrap().host.clone();

    let s0 = read_bundle_sum(&rt_w, "bundle-wasm/BundleSum@1");
    assert_eq!(s0, BundleSum { total: 14, runs: 1 });

    // Input 10 is a Dep: updating it does not trigger sum_fourteen.
    assert_eq!(
        ask_peer_stepped(&mut rt_w, "bundle-wasm/Cmd@1", &PeerCmd::SetBundleInput(10, 100)).unwrap(),
        "set:10=100"
    );
    assert!(rt_w.run_until_settled(2_000).is_settled());
    assert_eq!(
        read_bundle_sum(&rt_w, "bundle-wasm/BundleSum@1"),
        BundleSum { total: 14, runs: 1 },
        "module Inputs bundle Dep change must not trigger"
    );

    // Input 0 is a Watch: triggers once and reads the updated Dep (100).
    assert_eq!(
        ask_peer_stepped(&mut rt_w, "bundle-wasm/Cmd@1", &PeerCmd::SetBundleInput(0, 11)).unwrap(),
        "set:0=11"
    );
    assert!(rt_w.run_until_settled(2_000).is_settled());
    assert_eq!(
        read_bundle_sum(&rt_w, "bundle-wasm/BundleSum@1"),
        BundleSum {
            total: 14 - 1 + 100 - 1 + 11,
            runs: 2
        },
        "module 14-input bundle triggers on Watch and reads updated Dep"
    );

    let u = unload_stepped(&mut rt_w, &host, &loaded.m);
    assert!(u.slots_left.is_empty());
    rt_w.remove(h_core);
    assert!(rt_w.run_until_settled(1_000).is_settled());
    assert!(rt_w.check_invariants().is_empty());
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "rogue/State@1", key = ())]
struct RogueState(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rogue/Req@1", key = (), reply = u32)]
struct RogueReq(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "rogue/Ev@1", key = ())]
struct RogueEv(u32);

struct NativeTakeState;
impl Plugin for NativeTakeState {
    type Face = StateSlot<RogueState>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<StateSlot<RogueState>, SetupError> {
        Ok(s.state::<RogueState>(()))
    }
}

struct NativeTakeStateWith;
impl Plugin for NativeTakeStateWith {
    type Face = StateSlot<RogueState>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<StateSlot<RogueState>, SetupError> {
        Ok(s.state_with((), RogueState(99)))
    }
}

struct NativeTakeMsg;
impl Plugin for NativeTakeMsg {
    type Face = To<RogueReq>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<RogueReq>, SetupError> {
        Ok(s.message::<RogueReq>(()))
    }
}

struct NativeTakeEvent;
impl Plugin for NativeTakeEvent {
    type Face = Emit<RogueEv>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Emit<RogueEv>, SetupError> {
        Ok(s.event::<RogueEv>(()))
    }
}

struct NativePrivateState;
impl Plugin for NativePrivateState {
    type Face = StateSlot<RogueState>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<StateSlot<RogueState>, SetupError> {
        Ok(s.private_state::<RogueState>(()))
    }
}

#[test]
fn reserved_prefixes_and_invalid_module_names_are_refused() {
    let mut rt = TestRuntime::new(1010);
    let (h_core, core) = rt
        .add(CorePlugins::default().with_seeded_random(1010), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // 1. Self-named "ui" exporting ui/DisplayList@1 is refused.
    let hijack_ui = build_hijack_wasm("ui", "ui/DisplayList@1", "");
    assert!(
        host.load(&hijack_ui, &eng, &arr, LoadOpts::default()).is_err(),
        "self-named header `ui` exporting ui/DisplayList@1 must be refused"
    );
    assert!(
        host.load(
            &hijack_ui,
            &eng,
            &arr,
            LoadOpts {
                name: Some("ui".into()),
                ..Default::default()
            }
        )
        .is_err(),
        "explicit opts.name `ui` must be refused"
    );
    assert!(rt.host_system().lookup("ui/DisplayList@1", &[]).is_none());

    // 2. Self-named "net" exporting net/Recv@1 is refused.
    let hijack_net = build_hijack_wasm("net", "net/Recv@1", "");
    assert!(
        host.load(&hijack_net, &eng, &arr, LoadOpts::default()).is_err(),
        "self-named header `net` exporting net/Recv@1 must be refused"
    );
    assert!(
        host.load(
            &hijack_net,
            &eng,
            &arr,
            LoadOpts {
                name: Some("net".into()),
                ..Default::default()
            }
        )
        .is_err(),
        "explicit opts.name `net` must be refused"
    );
    assert!(rt.host_system().lookup("net/Recv@1", &[]).is_none());

    // 3. Invalid and reserved module names are rejected in both LoadOpts.name and stroma-decl.
    let benign_wasm = build_opening_wasm("{\"module\":\"benign\"}\n", &[]);
    let bad_names = [
        "",
        "*",
        "a/b",
        "$bad",
        "has space",
        "-leading",
        "core",
        "store",
        "sys",
        "ui",
        "net",
    ];
    for &bad in &bad_names {
        let res_opt = host.load(
            &benign_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some(bad.into()),
                ..Default::default()
            },
        );
        assert!(
            res_opt.is_err(),
            "invalid/reserved LoadOpts.name `{bad}` must be refused"
        );
        let hdr = format!("{{\"module\":\"{bad}\"}}\n");
        let bad_hdr_wasm = build_opening_wasm(&hdr, &[]);
        let res_hdr = host.load(&bad_hdr_wasm, &eng, &arr, LoadOpts::default());
        assert!(
            res_hdr.is_err(),
            "invalid/reserved header module name `{bad}` must be refused"
        );
    }

    // 4. Native Setup refuses exported slots already owned by a live module.
    let rogue_decl = concat!(
        "{\"module\":\"rogue\"}\n",
        "{\"export\":\"rogue/State@1\",\"shape\":\"state\",\"key\":\"\",\"open\":true}\n",
        "{\"export\":\"rogue/Req@1\",\"shape\":\"request\",\"key\":\"\",\"open\":true}\n",
        "{\"export\":\"rogue/Ev@1\",\"shape\":\"event\",\"key\":\"\",\"open\":true}\n",
    );
    let rogue_wasm = build_strictly_opening_wasm(
        rogue_decl,
        &[
            ("rogue/State@1", 0, b"", 8),
            ("rogue/Req@1", 2, b"", 8),
            ("rogue/Ev@1", 1, b"", 8),
        ],
    );
    let rogue = host
        .load(&rogue_wasm, &eng, &arr, LoadOpts::default())
        .expect("load rogue");
    assert!(rt.run_until_settled(5_000).is_settled());
    assert_eq!(host.status(&rogue.m), ModStatus::Running);

    assert!(rt.add(NativeTakeState, ()).is_err());
    assert!(rt.add(NativeTakeStateWith, ()).is_err());
    assert!(rt.add(NativeTakeMsg, ()).is_err());
    assert!(rt.add(NativeTakeEvent, ()).is_err());

    let rogue_slot = rt
        .host_system()
        .lookup("rogue/State@1", &[])
        .expect("rogue/State@1 still exists");
    assert_eq!(rogue_slot.module(), Some(rogue.m.id()));
    assert!(
        native::state(rt.host_system(), "rogue/State@1", &[])
            .unwrap()
            .latest()
            .is_none(),
        "failed Setup::state_with must not write initial value into module-owned slot"
    );

    // Private native slot on the same type still succeeds.
    let (h_priv, _) = rt.add(NativePrivateState, ()).expect("private_state succeeds");
    rt.remove(h_priv);

    // After rogue unloads, native Setup::state succeeds.
    let rep = unload_stepped(&mut rt, &host, &rogue.m);
    assert!(rep.slots_left.is_empty());
    let (h_after, _) = rt
        .add(NativeTakeState, ())
        .expect("Setup::state succeeds after rogue unloads");
    rt.remove(h_after);

    rt.remove(h_core);
    assert!(rt.run_until_settled(1_000).is_settled());
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn concurrent_module_startup_has_no_ownership_race() {
    const N: usize = 24;
    let app = Runtime::builder().native_workers(2).module_workers(4).build();
    let (h_core, core) = app
        .add(CorePlugins::default().memory_budget(128 << 20), ())
        .expect("CorePlugins");
    let host = core.loader.expect("ModuleLoaderPlugin").host;
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        ..Default::default()
    })
    .expect("wasmtime engine");
    let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
    let arr = Arrangement::for_runtime(&app);

    let mut wasms = Vec::with_capacity(N);
    for i in 0..N {
        let me = format!("node-{i}");
        let prev_kind = format!("node-{}/Out@1", (i + N - 1) % N);
        let next_kind = format!("node-{}/Out@1", (i + 1) % N);
        let my_kind = format!("node-{i}/Out@1");
        host.grants().grant(&me, &prev_kind, Dir::Read, None, "ring-test");
        host.grants().grant(&me, &next_kind, Dir::Read, None, "ring-test");

        let decl = format!(
            "{{\"module\":\"{me}\"}}\n\
             {{\"export\":\"{my_kind}\",\"shape\":\"state\",\"key\":\"\",\"open\":true}}\n\
             {{\"need\":\"{prev_kind}\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}}\n\
             {{\"need\":\"{next_kind}\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}}\n"
        );
        let bytes = if i % 2 == 0 {
            build_strictly_opening_wasm(
                &decl,
                &[(&prev_kind, 0, b"", 0), (&my_kind, 0, b"", 8), (&next_kind, 0, b"", 0)],
            )
        } else {
            build_strictly_opening_wasm(
                &decl,
                &[(&next_kind, 0, b"", 0), (&prev_kind, 0, b"", 0), (&my_kind, 0, b"", 8)],
            )
        };
        wasms.push((me, my_kind, bytes));
    }

    let mut loaded = Vec::with_capacity(N);
    for (me, my_kind, bytes) in wasms.into_iter().rev() {
        let m = host
            .load(
                &bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some(me.clone()),
                    restart: ModRestart {
                        max: 0,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("load {me} failed: {e}"));
        loaded.push((me, my_kind, m));
    }

    for (me, my_kind, lm) in &loaded {
        host.wait_status(&lm.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(15))
            .unwrap_or_else(|e| {
                panic!(
                    "startup race failure on {me}: {e:?} (status={:?}, diffs={:?}, traps={})",
                    host.status(&lm.m),
                    host.decl_diffs(&lm.m),
                    lm.m.health().traps
                )
            });
        assert_eq!(lm.m.health().traps, 0);
        assert_eq!(lm.m.health().face_denials, 0);
        assert!(host.decl_diffs(&lm.m).is_empty());

        let core_slot = app.host_system().lookup(my_kind, &[]).expect("exported slot exists");
        assert_eq!(
            core_slot.module(),
            Some(lm.m.id()),
            "slot {my_kind} must be owned by {me} (id={}), got {:?}",
            lm.m.id(),
            core_slot.module()
        );
        assert!(
            !core_slot.placeholder.load(Ordering::SeqCst),
            "slot {my_kind} still marked placeholder=true after exporter started"
        );
    }

    for (_, _, lm) in &loaded {
        let rep = host.unload(&lm.m, Duration::from_secs(10)).expect("unload");
        assert!(rep.slots_left.is_empty(), "leaked slots: {:?}", rep.slots_left);
    }
    h_core.remove();
    stop_ticker.store(true, Ordering::Relaxed);
    assert!(app.check_invariants().is_empty());
    app.shutdown();
}

#[test]
fn concurrent_dynamic_export_preserves_owner_and_placeholder_flag() {
    const KEYS: usize = 300;
    const IMPORTERS: usize = 5;
    const ROUNDS: usize = 5;

    let app = Runtime::builder().native_workers(2).module_workers(6).build();
    let (h_core, core) = app
        .add(CorePlugins::default().memory_budget(128 << 20), ())
        .expect("CorePlugins");
    let host = core.loader.expect("ModuleLoaderPlugin").host;
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        ..Default::default()
    })
    .expect("wasmtime engine");
    let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
    let arr = Arrangement::for_runtime(&app);

    for round in 0..ROUNDS {
        let exp_name = format!("dyn-exp-{round}");
        let dyn_kind = format!("{exp_name}/Dyn@1");

        let exp_decl = format!(
            "{{\"module\":\"{exp_name}\"}}\n\
             {{\"export\":\"{dyn_kind}\",\"shape\":\"state\",\"key\":\"*\",\"open\":true,\"dynamic\":true}}\n"
        );
        let key_bytes: Vec<Vec<u8>> = (0..KEYS).map(|i| format!("k{i:03}").into_bytes()).collect();
        let exp_opens: Vec<(&str, u8, &[u8], u8)> = key_bytes
            .iter()
            .map(|kb| (dyn_kind.as_str(), 0u8, kb.as_slice(), 8u8))
            .collect();
        let exp_wasm = Arc::new(build_strictly_opening_wasm(&exp_decl, &exp_opens));

        let mut imp_specs = Vec::with_capacity(IMPORTERS);
        for j in 0..IMPORTERS {
            let imp_name = format!("dyn-imp-{round}-{j}");
            host.grants().grant(&imp_name, &dyn_kind, Dir::Read, None, "dyn-test");
            let imp_decl = format!(
                "{{\"module\":\"{imp_name}\"}}\n\
                 {{\"need\":\"{dyn_kind}\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}}\n"
            );
            let imp_opens: Vec<(&str, u8, &[u8], u8)> = key_bytes
                .iter()
                .map(|kb| (dyn_kind.as_str(), 0u8, kb.as_slice(), 0u8))
                .collect();
            let imp_wasm = Arc::new(build_strictly_opening_wasm(&imp_decl, &imp_opens));
            imp_specs.push((imp_name, imp_wasm));
        }

        let bar = Arc::new(Barrier::new(IMPORTERS + 2));
        let mut load_threads = Vec::with_capacity(IMPORTERS + 1);

        {
            let host_c = host.clone();
            let eng_c = eng.clone();
            let arr_c = arr.clone();
            let bar_c = bar.clone();
            let name_c = exp_name.clone();
            let wasm_c = exp_wasm.clone();
            load_threads.push(std::thread::spawn(move || {
                bar_c.wait();
                let m = host_c
                    .load(
                        &wasm_c,
                        &eng_c,
                        &arr_c,
                        LoadOpts {
                            name: Some(name_c.clone()),
                            restart: ModRestart {
                                max: 0,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    )
                    .unwrap_or_else(|e| panic!("load {name_c}: {e}"));
                (true, name_c, m)
            }));
        }
        for (imp_name, imp_wasm) in imp_specs {
            let host_c = host.clone();
            let eng_c = eng.clone();
            let arr_c = arr.clone();
            let bar_c = bar.clone();
            load_threads.push(std::thread::spawn(move || {
                bar_c.wait();
                let m = host_c
                    .load(
                        &imp_wasm,
                        &eng_c,
                        &arr_c,
                        LoadOpts {
                            name: Some(imp_name.clone()),
                            restart: ModRestart {
                                max: 0,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    )
                    .unwrap_or_else(|e| panic!("load {imp_name}: {e}"));
                (false, imp_name, m)
            }));
        }

        bar.wait();

        let mut exp_m_opt = None;
        let mut imps = Vec::with_capacity(IMPORTERS);
        for th in load_threads {
            let (is_exp, name, m) = th.join().expect("loader thread joined");
            if is_exp {
                exp_m_opt = Some(m);
            } else {
                imps.push((name, m));
            }
        }
        let exp_m = exp_m_opt.expect("exporter loaded");

        host.wait_status(&exp_m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(15))
            .unwrap_or_else(|e| {
                panic!(
                    "dynamic exporter {exp_name} failed: {e:?} (status={:?}, diffs={:?})",
                    host.status(&exp_m.m),
                    host.decl_diffs(&exp_m.m)
                )
            });
        assert_eq!(exp_m.m.health().traps, 0);
        assert_eq!(exp_m.m.health().face_denials, 0);
        assert!(host.decl_diffs(&exp_m.m).is_empty());

        for (imp_name, lm) in &imps {
            host.wait_status(&lm.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(15))
                .unwrap_or_else(|e| {
                    panic!(
                        "dynamic importer {imp_name} failed: {e:?} (status={:?}, diffs={:?})",
                        host.status(&lm.m),
                        host.decl_diffs(&lm.m)
                    )
                });
            assert_eq!(lm.m.health().traps, 0);
            assert_eq!(lm.m.health().face_denials, 0);
            assert!(host.decl_diffs(&lm.m).is_empty());
        }

        for (i, kb) in key_bytes.iter().enumerate() {
            let slot = app
                .host_system()
                .lookup(&dyn_kind, kb)
                .unwrap_or_else(|| panic!("dynamic key k{i:03} missing on round {round}"));
            assert_eq!(
                slot.module(),
                Some(exp_m.m.id()),
                "round {round} key k{i:03}: expected owner {} ({exp_name}), got {:?}",
                exp_m.m.id(),
                slot.module()
            );
            assert!(
                !slot.placeholder.load(Ordering::SeqCst),
                "round {round} key k{i:03} had placeholder clobbered back to true"
            );
        }

        for (_, lm) in &imps {
            let rep = host.unload(&lm.m, Duration::from_secs(10)).expect("unload imp");
            assert!(rep.slots_left.is_empty(), "imp left slots: {:?}", rep.slots_left);
        }
        let rep = host.unload(&exp_m.m, Duration::from_secs(10)).expect("unload exp");
        assert!(rep.slots_left.is_empty(), "exp left slots: {:?}", rep.slots_left);
    }

    // Race native::try_state against concurrent non-placeholder dyn_slot_ext.
    {
        const NKEYS: usize = 500;
        let bar = Arc::new(Barrier::new(2));
        let sys_w = app.host_system().clone();
        let bar_w = bar.clone();
        let exp_th = std::thread::spawn(move || {
            bar_w.wait();
            for i in 0..NKEYS {
                let kb = format!("nk{i:03}");
                let (c, _) = sys_w
                    .dyn_slot_ext(
                        "nat-race/Val@1",
                        "state",
                        kb.as_bytes(),
                        sys_w.root,
                        Visibility::Exported,
                        false,
                        false,
                    )
                    .expect("dyn_slot_ext");
                c.placeholder.store(false, Ordering::SeqCst);
            }
        });
        bar.wait();
        for i in 0..NKEYS {
            let kb = format!("nk{i:03}");
            let _ = native::try_state(app.host_system(), "nat-race/Val@1", kb.as_bytes());
        }
        exp_th.join().expect("exp_th");
        for i in 0..NKEYS {
            let kb = format!("nk{i:03}");
            let slot = app
                .host_system()
                .lookup("nat-race/Val@1", kb.as_bytes())
                .expect("nk exists");
            assert!(
                !slot.placeholder.load(Ordering::SeqCst),
                "native::try_state clobbered placeholder=true on key {kb}"
            );
        }
    }

    h_core.remove();
    stop_ticker.store(true, Ordering::Relaxed);
    assert!(app.check_invariants().is_empty());
    app.shutdown();
}
