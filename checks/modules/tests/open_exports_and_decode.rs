//! Open-export boundaries, host `refuse_open_exports` (pre-load and post-load revocation),
//! and native + module receiver decode-failure counting and logging.
use funga_stroma::{CallError, Codec, In, Key, Plugin, Read, RefusalReason, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status};
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use test_ops_types::{
    DecDriveCmd, DecEvFull, DecHostStateFull, DecMsgFull, DecStateFull, OpenProbeCmd, OpenProbeReport, WasmRecvCmd,
};

struct ProbeCli(String);
impl Plugin for ProbeCli {
    type Face = To<OpenProbeCmd>;
    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(s.import_message_from::<OpenProbeCmd>(&self.0, ()))
    }
}

#[test]
fn open_exports_require_explicit_marker_and_host_can_refuse_open() {
    let rt = Runtime::stepped(1015);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    assert!(host.honour_open(), "default host honours explicit open read-only kinds");
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let exp_wasm = wasm("test-exporter-v1");
    let hostile_wasm = wasm("test-hostile");

    let m_exp = host
        .load(&exp_wasm, &eng, &arr, load_opts("rebind-exp"))
        .expect("load rebind-exp");
    assert_eq!(
        step_until_status(&rt, &m_exp.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);

    // Phase A (default host, honour_open == true): zero-grant hostile module gets only the
    // explicitly export_open read-only state. Ordinary exports, dynamic families, and commands
    // listed in export_open are all refused.
    let m_hostile_a = host
        .load(&hostile_wasm, &eng, &arr, load_opts("hostile-a"))
        .expect("load hostile-a");
    assert_eq!(
        step_until_status(&rt, &m_hostile_a.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_pa, probe_a) = rt.add(ProbeCli("hostile-a".into()), "pa").expect("ProbeCli a");
    let rep_a: OpenProbeReport = rt.block_on(probe_a.ask(OpenProbeCmd)).unwrap().unwrap();

    assert_eq!(
        rep_a.allowed,
        vec!["rebind-exp/OpenVal@1".to_string()],
        "zero-grant module must read only open read-only state: allowed={:?}, refused={:?}",
        rep_a.allowed,
        rep_a.refused
    );
    assert!(
        rep_a.dyn_keys.is_empty(),
        "export_dynamic must not imply open: {:?}",
        rep_a.dyn_keys
    );
    assert_eq!(rep_a.refused.len(), 6, "refused={:?}", rep_a.refused);
    assert!(
        rep_a.refused.iter().any(|x| x == "rebind-exp/OpenCmd@1"),
        "commands must never be open even when listed in export_open"
    );
    assert!(
        rep_a.refused.iter().any(|x| x == "rebind-exp/DynItem@1[row/1]")
            && rep_a.refused.iter().any(|x| x == "rebind-exp/DynItem@1[family]")
    );

    // Phase B (host.refuse_open_exports()): zero-grant module gets nothing.
    host.refuse_open_exports();
    assert!(!host.honour_open());
    let m_hostile_b = host
        .load(&hostile_wasm, &eng, &arr, load_opts("hostile-b"))
        .expect("load hostile-b");
    assert_eq!(
        step_until_status(&rt, &m_hostile_b.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_pb, probe_b) = rt.add(ProbeCli("hostile-b".into()), "pb").expect("ProbeCli b");
    let rep_b: OpenProbeReport = rt.block_on(probe_b.ask(OpenProbeCmd)).unwrap().unwrap();

    assert!(rep_b.allowed.is_empty(), "got {:?}", rep_b.allowed);
    assert_eq!(rep_b.refused.len(), 7);
    assert!(rep_b.refused.iter().any(|x| x == "rebind-exp/OpenVal@1"));
    assert!(rep_b.dyn_keys.is_empty());

    // Phase C (positive control): module with explicit grants succeeds on all 7 probes.
    for (k, d) in [
        ("rebind-exp/OpenVal@1", Dir::Read),
        ("rebind-exp/Val@1", Dir::Read),
        ("rebind-exp/Call@1", Dir::Call),
        ("rebind-exp/Bump@1", Dir::Call),
        ("rebind-exp/OpenCmd@1", Dir::Call),
        ("rebind-exp/DynItem@1", Dir::Read),
    ] {
        host.grants().grant("friendly", k, d, None, "test");
    }
    let m_friendly = host
        .load(&hostile_wasm, &eng, &arr, load_opts("friendly"))
        .expect("load friendly");
    assert_eq!(
        step_until_status(&rt, &m_friendly.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_pf, probe_f) = rt.add(ProbeCli("friendly".into()), "pf").expect("ProbeCli f");
    let rep_f: OpenProbeReport = rt.block_on(probe_f.ask(OpenProbeCmd)).unwrap().unwrap();
    assert!(rep_f.refused.is_empty(), "refused={:?}", rep_f.refused);
    assert_eq!(rep_f.allowed.len(), 7);
    assert_eq!(rep_f.dyn_keys.len(), 3);

    for m in [&m_friendly.m, &m_hostile_b.m, &m_hostile_a.m, &m_exp.m] {
        host.unload_nowait(m);
    }
    let _ = rt.run_until_settled(5_000);
    rt.remove(h_pf);
    rt.remove(h_pb);
    rt.remove(h_pa);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn refuse_open_exports_post_load_revokes_existing_modules_immediately() {
    let rt = Runtime::stepped(1818);
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let m_exp = host
        .load(&wasm("test-exporter-v1"), &eng, &arr, load_opts("rebind-exp"))
        .expect("load rebind-exp");
    assert_eq!(
        step_until_status(&rt, &m_exp.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);

    // Load hostile module under default honour_open == true plus one explicit grant.
    host.grants()
        .grant("post-hostile", "rebind-exp/Val@1", Dir::Read, None, "explicit");
    let m_h = host
        .load(&wasm("test-hostile"), &eng, &arr, load_opts("post-hostile"))
        .expect("load post-hostile");
    assert_eq!(
        step_until_status(&rt, &m_h.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    let (h_cli, cli) = rt.add(ProbeCli("post-hostile".into()), "cli").expect("ProbeCli");

    // Before post-load toggle: both open state and explicit grant succeed.
    let rep1: OpenProbeReport = rt.block_on(cli.ask(OpenProbeCmd)).unwrap().unwrap();
    assert!(rep1.allowed.contains(&"rebind-exp/OpenVal@1".to_string()));
    assert!(rep1.allowed.contains(&"rebind-exp/Val@1".to_string()));

    // Refusing open exports revokes open-derived grants immediately without reloading.
    host.refuse_open_exports();

    assert!(
        matches!(
            host.grants().check_grant("post-hostile", "rebind-exp/OpenVal@1", Dir::Read),
            Err(r) if r.reason == RefusalReason::Revoked
        ),
        "open-derived grant must become Revoked immediately"
    );

    let rep2: OpenProbeReport = rt.block_on(cli.ask(OpenProbeCmd)).unwrap().unwrap();
    assert!(
        !rep2.allowed.contains(&"rebind-exp/OpenVal@1".to_string()),
        "open-derived state stayed readable after refuse_open_exports: {:?}",
        rep2.allowed
    );
    assert!(
        rep2.allowed.contains(&"rebind-exp/Val@1".to_string()),
        "explicit grants must survive refuse_open_exports: {:?}",
        rep2.allowed
    );

    for m in [&m_h.m, &m_exp.m] {
        host.unload_nowait(m);
        assert_eq!(
            step_until_status(&rt, m, |s| matches!(s, ModStatus::Unloaded)),
            ModStatus::Unloaded
        );
    }
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}

/// Spoof command sharing `WasmRecvCmd::KIND_FP` while sending 1-byte truncated payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WrongShapeWasmCmd(u8);

impl Codec for WrongShapeWasmCmd {
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }
    const SHAPE_FP: u64 = <WasmRecvCmd as Codec>::SHAPE_FP;
    fn encode(&self, w: &mut Vec<u8>) {
        self.0.encode(w);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Ok(Self(u8::decode(r)?))
    }
}
impl funga_stroma::Kind for WrongShapeWasmCmd {
    const NAME: &'static str = "hostile-dec/WasmCmd@1";
    const KIND_FP: u64 = <WasmRecvCmd as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl funga_stroma::RequestKind for WrongShapeWasmCmd {
    type Reply = String;
}

/// Spoof state sharing `DecHostStateFull::KIND_FP` while publishing 1-byte truncated payloads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WrongShapeHostState(u8);

impl Codec for WrongShapeHostState {
    const SHAPE_FP: u64 = <DecHostStateFull as Codec>::SHAPE_FP;
    fn encode(&self, w: &mut Vec<u8>) {
        self.0.encode(w);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Ok(Self(u8::decode(r)?))
    }
}
impl funga_stroma::Kind for WrongShapeHostState {
    const NAME: &'static str = "dec/HostState@1";
    const KIND_FP: u64 = <DecHostStateFull as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl funga_stroma::StateKind for WrongShapeHostState {
    type Backing = funga_stroma::SnapshotBacking;
}
impl funga_stroma::StateData for WrongShapeHostState {}
impl funga_stroma::StateOut for WrongShapeHostState {}

#[test]
fn receiver_decode_failures_are_counted_and_logged_natively_and_in_module() {
    let rt = Runtime::stepped(1213);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let hostile_wasm = wasm("test-hostile");

    let valid_rx = Arc::new(AtomicU64::new(0));
    let valid_rx2 = valid_rx.clone();

    struct NativeCmdHostPlugin {
        valid_rx: Arc<AtomicU64>,
    }
    impl Plugin for NativeCmdHostPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let cmd = s.message::<DecMsgFull>(());
            let cnt = self.valid_rx;
            s.actor(
                move |m: In<DecMsgFull>| -> Reply<()> {
                    cnt.fetch_add(m.mark, Ordering::Relaxed);
                    Reply(())
                },
                cmd,
            );
            let _bad_host_state = s.state_with((), WrongShapeHostState(0x7F));
            Ok(())
        }
    }

    let (h_nat_host, ()) = rt
        .add(NativeCmdHostPlugin { valid_rx: valid_rx2 }, "nat-host")
        .expect("NativeCmdHostPlugin");

    host.grants().grant("hostile-dec", "dec/Cmd@1", Dir::Call, None, "test");
    host.grants()
        .grant("hostile-dec", "dec/HostState@1", Dir::Read, None, "test");

    let loaded = host
        .load(&hostile_wasm, &eng, &arr, load_opts("hostile-dec"))
        .expect("load hostile-dec");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);

    struct NativeSubPlugin;
    struct NativeSubFace {
        bad_state_r: Read<DecStateFull>,
    }
    impl Plugin for NativeSubPlugin {
        type Face = NativeSubFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NativeSubFace, SetupError> {
            let bad_state_r = s.import_state_from::<DecStateFull>("hostile-dec", ());
            let bad_ev_r = s.import_event_from::<DecEvFull>("hostile-dec", ());
            s.actor(|_ev: In<DecEvFull>| {}, bad_ev_r);
            Ok(NativeSubFace { bad_state_r })
        }
    }
    let (h_nat, nat_face) = rt.add(NativeSubPlugin, "nat-sub").expect("NativeSubPlugin");

    struct DecClientPlugin;
    struct DecClientFace {
        drive: To<DecDriveCmd>,
        bad_wasm_cmd: To<WrongShapeWasmCmd>,
        good_wasm_cmd: To<WasmRecvCmd>,
    }
    impl Plugin for DecClientPlugin {
        type Face = DecClientFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<DecClientFace, SetupError> {
            Ok(DecClientFace {
                drive: s.import_message_from::<DecDriveCmd>("hostile-dec", ()),
                bad_wasm_cmd: s.import_message::<WrongShapeWasmCmd>(()),
                good_wasm_cmd: s.import_message_from::<WasmRecvCmd>("hostile-dec", ()),
            })
        }
    }
    let (h_cli, cli) = rt.add(DecClientPlugin, "dec-cli").expect("DecClientPlugin");

    // Part A: module -> native wrong-shape tell and ask.
    assert_eq!(rt.slot_decode_failures("dec/Cmd@1"), 0);
    let r_tell = rt
        .block_on(cli.drive.ask(DecDriveCmd::TellOldShape(42)))
        .unwrap()
        .unwrap();
    assert!(matches!(r_tell, Err(CallError::Decode(_))), "got {r_tell:?}");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(rt.slot_decode_failures("dec/Cmd@1"), 1);

    let r_ask = rt
        .block_on(cli.drive.ask(DecDriveCmd::AskOldShape(7)))
        .unwrap()
        .unwrap();
    assert!(matches!(r_ask, Err(CallError::Decode(_))), "got {r_ask:?}");
    assert_eq!(rt.slot_decode_failures("dec/Cmd@1"), 2);
    assert_eq!(host.slot_decode_failures("dec/Cmd@1"), 2);

    // Valid follow-up traffic still delivers cleanly.
    let r_ok = rt
        .block_on(cli.drive.ask(DecDriveCmd::TellNewShape(3, 99)))
        .unwrap()
        .unwrap();
    assert!(r_ok.is_ok());
    let _ = rt.run_until_settled(5_000);
    assert_eq!(valid_rx.load(Ordering::Relaxed), 99);

    // Part B: module -> native wrong-shape state and event.
    let _ = rt
        .block_on(cli.drive.ask(DecDriveCmd::PublishShortState(11)))
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = rt.run_until_settled(5_000);
    assert!(matches!(nat_face.bad_state_r.get(), Err(CallError::Decode(_))));
    assert!(rt.slot_decode_failures("hostile-dec/BadState@1") >= 1);

    let _ = rt
        .block_on(cli.drive.ask(DecDriveCmd::EmitShortEv(22)))
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = rt.run_until_settled(5_000);
    assert!(rt.slot_decode_failures("hostile-dec/BadEv@1") >= 1);

    // Part C: native -> module wrong-shape request (tell and ask) and state.
    cli.bad_wasm_cmd
        .try_send(WrongShapeWasmCmd(5))
        .expect("tell bad wasm cmd");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(rt.slot_decode_failures("hostile-dec/WasmCmd@1"), 1);

    let bad_ask = rt.block_on(cli.bad_wasm_cmd.ask(WrongShapeWasmCmd(6))).unwrap();
    assert!(matches!(bad_ask, Err(CallError::Decode(_))), "got {bad_ask:?}");
    assert_eq!(rt.slot_decode_failures("hostile-dec/WasmCmd@1"), 2);

    let good_reply = rt
        .block_on(cli.good_wasm_cmd.ask(WasmRecvCmd { a: 7, b: "hi".into() }))
        .unwrap()
        .unwrap();
    assert_eq!(good_reply, "ok:7:hi");

    let read_bad_host_st = rt.block_on(cli.drive.ask(DecDriveCmd::ReadHostState)).unwrap().unwrap();
    assert!(
        matches!(read_bad_host_st, Err(CallError::Decode(_))),
        "got {read_bad_host_st:?}"
    );
    assert!(rt.slot_decode_failures("dec/HostState@1") >= 1);

    // Part D: slot_facts, total_decode_failures, decode_failure_logs, and core/Log@1 all report the kinds.
    let _ = rt.run_until_settled(5_000);
    assert!(rt.total_decode_failures() >= 7);

    let facts = rt.slot_facts();
    let expected_kinds = [
        "dec/Cmd@1",
        "hostile-dec/BadState@1",
        "hostile-dec/BadEv@1",
        "hostile-dec/WasmCmd@1",
        "dec/HostState@1",
    ];
    for kind in expected_kinds {
        assert!(
            facts.iter().any(|f| f.kind == kind && f.decode_failures >= 1),
            "slot_facts missing decode_failures for `{kind}`: {facts:?}"
        );
    }

    let rt_logs = rt.decode_failure_logs();
    let log_hist = core
        .log
        .as_ref()
        .expect("LogPlugin")
        .history
        .get()
        .unwrap()
        .unwrap_or_default();
    for kind in expected_kinds {
        assert!(rt_logs.iter().any(|l| l.contains(kind)), "logs={rt_logs:?}");
        assert!(
            log_hist.entries.iter().any(|e| e.message.contains(kind)),
            "core log missing `{kind}`: {:?}",
            log_hist.entries
        );
    }

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_nat);
    rt.remove(h_nat_host);
    rt.remove(h_core);
    rt.shutdown();
}
