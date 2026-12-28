//! Deterministic execution replay, pattern-scoped instance grants, zero-rebuild loader import
//! bindings, and strict WebAssembly memory-cap enforcement across load, restart, swap, and reclaim.

use funga_stroma::{Key, Plugin, Setup, SetupError, To};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::{BindingFactsState, CorePlugins, ModuleFactsState};
use funga_stroma_host::decl::sha256_hex;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus, ReclaimRestart};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, replay_recording, try_engine};
use module_tests::wasm;
use std::time::Duration;
use test_abi_types::{
    NetStats, ObservedRooms, RecorderTranscript, RoomCmd, RoomReply, StrictMemCmd, StrictMemReply, SuiteCmd, SuiteReply,
};

const W_I32: u8 = 0x7f;

fn push_leb_u32(out: &mut Vec<u8>, mut v: u32) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn push_wasm_name(out: &mut Vec<u8>, s: &str) {
    push_leb_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

fn push_wasm_section(wasm_buf: &mut Vec<u8>, id: u8, body: &[u8]) {
    wasm_buf.push(id);
    push_leb_u32(wasm_buf, body.len() as u32);
    wasm_buf.extend_from_slice(body);
}

/// Build a minimal spec-valid v2 `.wasm` module with the given `stroma-decl` JSONL section.
/// `stroma2_enter` returns an empty 8-byte `Outbox` (`STO2\0\0\0\0`).
fn minimal_v2_wasm_with_decl(decl_jsonl: &str) -> Vec<u8> {
    let mut out = b"\0asm\x01\x00\x00\x00".to_vec();

    let mut ty = Vec::new();
    push_leb_u32(&mut ty, 3);
    ty.extend_from_slice(&[0x60, 1, W_I32, 1, W_I32]);
    ty.extend_from_slice(&[0x60, 0, 1, W_I32]);
    ty.extend_from_slice(&[0x60, 2, W_I32, W_I32, 1, W_I32]);
    push_wasm_section(&mut out, 1, &ty);

    push_wasm_section(&mut out, 3, &[6u8, 0, 1, 2, 1, 1, 1]);
    push_wasm_section(&mut out, 5, &[1, 0x00, 1]);

    let mut exp = Vec::new();
    push_leb_u32(&mut exp, 7);
    for (name, kind, idx) in [
        ("memory", 0x02u8, 0u32),
        ("stroma2_alloc", 0x00, 0),
        ("stroma2_in_ptr", 0x00, 1),
        ("stroma2_enter", 0x00, 2),
        ("stroma2_out_ptr", 0x00, 3),
        ("stroma2_panic_ptr", 0x00, 4),
        ("stroma2_panic_len", 0x00, 5),
    ] {
        push_wasm_name(&mut exp, name);
        exp.push(kind);
        push_leb_u32(&mut exp, idx);
    }
    push_wasm_section(&mut out, 7, &exp);

    let mut code = Vec::new();
    push_leb_u32(&mut code, 6);
    let f_512 = [0x00u8, 0x41, 0x80, 0x04, 0x0b];
    let f_enter = [0x00u8, 0x41, 0x08, 0x0b];
    let f_256 = [0x00u8, 0x41, 0x80, 0x02, 0x0b];
    let f_zero = [0x00u8, 0x41, 0x00, 0x0b];
    for fb in [
        &f_512[..],
        &f_512[..],
        &f_enter[..],
        &f_256[..],
        &f_zero[..],
        &f_zero[..],
    ] {
        push_leb_u32(&mut code, fb.len() as u32);
        code.extend_from_slice(fb);
    }
    push_wasm_section(&mut out, 10, &code);

    let mut data = Vec::new();
    push_leb_u32(&mut data, 1);
    data.push(0x00);
    data.extend_from_slice(&[0x41, 0x80, 0x02, 0x0b]);
    push_leb_u32(&mut data, 8);
    data.extend_from_slice(b"STO2\x00\x00\x00\x00");
    push_wasm_section(&mut out, 11, &data);

    out = funga_stroma_host::decl::append_custom_section(&out, "stroma-decl", decl_jsonl.as_bytes());
    wasmparser::Validator::new()
        .validate_all(&out)
        .expect("minimal v2 wasm must be valid");
    out
}

#[test]
fn deterministic_replay_500_entries_and_tamper_refusals() {
    struct ReplayDriver;
    impl Plugin for ReplayDriver {
        type Face = To<SuiteCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<SuiteCmd>("abi-suite", ()))
        }
    }

    let rt = funga_stroma::Runtime::stepped(2311);
    let host = Host::new(rt.host_system().clone(), 32 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, cli) = rt.add(ReplayDriver, "drv").expect("drv");
    let eng_rec = try_engine(WtConfig::without_ticker()).expect("wt rec");
    let arr = Arrangement::for_runtime(&rt);
    let suite_wasm = wasm("test-abi-suite");
    let m = host
        .load(
            &suite_wasm,
            &eng_rec,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                record: true,
                ..Default::default()
            },
        )
        .expect("load");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    for step in 0..260u64 {
        let rep = rt
            .block_on(cli.ask(SuiteCmd::ReplayStep(step)))
            .expect("block")
            .expect("ask")
            .expect("replay step");
        assert!(matches!(rep, SuiteReply::ReplayAcc(_)));
    }
    let rec = host.take_recording(&m.m).expect("recording active");
    assert!(
        rec.steps.len() >= 500,
        "expected >= 500 recorded Entry/Outbox steps, got {}",
        rec.steps.len()
    );
    let rec_bytes = rec.to_bytes();

    // Replay on a fresh `WtEngine`: must match every step byte-for-byte.
    let eng_replay = try_engine(WtConfig::without_ticker()).expect("wt replay");
    let replayed = replay_recording(&suite_wasm, &rec_bytes, &eng_replay)
        .expect("500+ entry deterministic replay must match byte-for-byte");
    assert_eq!(replayed.len(), rec.steps.len());

    // Tamper checks:
    // (a) Mismatched `.wasm` binary SHA-256.
    let other_wasm = wasm("test-strict-mem");
    let sha_err =
        replay_recording(&other_wasm, &rec_bytes, &eng_replay).expect_err("mismatched wasm sha256 must be refused");
    assert!(sha_err.contains("SHA-256"), "got: {sha_err}");

    // (b) Tampered `interface_version` (`rec_bytes[8..12]`).
    let mut bad_ifv = rec_bytes.clone();
    bad_ifv[8..12].copy_from_slice(&99u32.to_le_bytes());
    let ifv_err =
        replay_recording(&suite_wasm, &bad_ifv, &eng_replay).expect_err("tampered interface_version must be refused");
    assert!(
        ifv_err.contains("interface 99") && ifv_err.contains("interface 2"),
        "got: {ifv_err}"
    );

    // (c) Tampered `library_version`.
    let mut bad_lib = rec.clone();
    bad_lib.library_version = "0.0.0-tampered".into();
    let lib_err = replay_recording(&suite_wasm, &bad_lib.to_bytes(), &eng_replay)
        .expect_err("tampered library_version must be refused");
    assert!(lib_err.contains("library version"), "got: {lib_err}");

    // (d) 1-bit flip inside a recorded `Outbox` payload.
    let mut bad_out = rec;
    bad_out.steps[10].expected_outbox[0] ^= 0x01;
    let out_err = replay_recording(&suite_wasm, &bad_out.to_bytes(), &eng_replay)
        .expect_err("1-bit flip in expected outbox must fail replay");
    assert!(out_err.contains("mismatch"), "got: {out_err}");

    // Also record and replay 500+ steps on `test-strict-mem` in memory.
    struct StrictDrv;
    impl Plugin for StrictDrv {
        type Face = To<StrictMemCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<StrictMemCmd>("strict-mem", ()))
        }
    }
    let rt2 = funga_stroma::Runtime::stepped(23112);
    let host2 = Host::new(rt2.host_system().clone(), 16 << 20);
    let (_, scli) = rt2.add(StrictDrv, "sdrv").expect("sdrv");
    let arr2 = Arrangement::for_runtime(&rt2);
    let ms = host2
        .load(
            &other_wasm,
            &eng_rec,
            &arr2,
            LoadOpts {
                name: Some("strict-mem".into()),
                record: true,
                ..Default::default()
            },
        )
        .expect("load strict-mem");
    let _ = rt2.run_until_settled(2_000);
    for step_i in 0..170u64 {
        let p = rt2
            .block_on(scli.ask(StrictMemCmd::CurrentPages))
            .expect("b")
            .expect("p");
        assert!(matches!(p, StrictMemReply::CurrentPages(pg) if pg <= 32));
        let a = rt2
            .block_on(scli.ask(StrictMemCmd::AllocWithin(4_096)))
            .expect("b")
            .expect("a");
        assert_eq!(a, StrictMemReply::AllocatedBytes(4_096 * (step_i + 1)));
        let g = rt2
            .block_on(scli.ask(StrictMemCmd::TryGrowPages(16)))
            .expect("b")
            .expect("g");
        assert_eq!(g, StrictMemReply::GrowPrevPages(-1));
    }
    let strict_rec = host2.take_recording(&ms.m).expect("strict-mem recording");
    assert!(strict_rec.steps.len() >= 500);
    let replayed_strict =
        replay_recording(&other_wasm, &strict_rec.to_bytes(), &eng_replay).expect("strict-mem replay");
    assert_eq!(replayed_strict.len(), strict_rec.steps.len());
}

#[test]
fn granted_instances_pattern_live_updates_and_boundary() {
    let room_inst_decl = concat!(
        r#"{"format":2,"module":"room-inst","version":"0.1.0"}"#,
        "\n",
        r#"{"export":"$module/RoomTopic@1","shape":"state","key":"","open":false,"optional":true}"#,
        "\n",
        r#"{"export":"$module/RoomTopicPush@1","shape":"request","key":"","open":false,"optional":true}"#
    );
    let room_inst_wasm = minimal_v2_wasm_with_decl(room_inst_decl);

    struct ObsReader;
    #[derive(Clone)]
    struct ObsFace {
        rooms: funga_stroma::Read<ObservedRooms>,
        cmd: To<SuiteCmd>,
    }
    impl Plugin for ObsReader {
        type Face = ObsFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(ObsFace {
                rooms: s.import_state_from::<ObservedRooms>("abi-suite", ()),
                cmd: s.import_message_from::<SuiteCmd>("abi-suite", ()),
            })
        }
    }

    let rt = funga_stroma::Runtime::stepped(23120);
    let host = Host::new(rt.host_system().clone(), 32 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt.add(ObsReader, "obs-reader").expect("obs-reader");
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);

    for inst_name in ["room-alpha", "room-beta", "room-gamma", "lobby-1"] {
        let _ = host
            .load(
                &room_inst_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some(inst_name.into()),
                    ..Default::default()
                },
            )
            .expect("load room inst");
    }
    let suite_wasm = wasm("test-abi-suite");
    let m = host
        .load(
            &suite_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);
    assert_eq!(
        face.rooms.get().expect("ok").expect("init").instances,
        Vec::<String>::new()
    );

    // Grant `room-beta`, `room-alpha`, and out-of-pattern `lobby-1`.
    for inst in ["room-beta", "room-alpha", "lobby-1"] {
        host.grants()
            .grant("abi-suite", &format!("{inst}/RoomTopic@1"), Dir::Read, None, "test");
    }
    let _ = rt.run_until_settled(3_000);
    assert_eq!(
        face.rooms.get().expect("ok").expect("two").instances,
        vec!["room-alpha".to_string(), "room-beta".to_string()],
        "GrantedInstances must deliver sorted `room-*` instances and exclude `lobby-1`"
    );

    // Live grant `room-gamma`, then revoke `room-beta`.
    host.grants()
        .grant("abi-suite", "room-gamma/RoomTopic@1", Dir::Read, None, "test");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(
        face.rooms.get().expect("ok").expect("three").instances,
        vec![
            "room-alpha".to_string(),
            "room-beta".to_string(),
            "room-gamma".to_string()
        ]
    );

    host.grants().revoke("abi-suite", "room-beta/RoomTopic@1", Dir::Read);
    let _ = rt.run_until_settled(3_000);
    assert_eq!(
        face.rooms.get().expect("ok").expect("after revoke").instances,
        vec!["room-alpha".to_string(), "room-gamma".to_string()]
    );

    // Even if `lobby-1/RoomTopicPush@1` is granted, `abi-suite` only declared `room-*`, so
    // opening an out-of-pattern instance must be refused with `NoGrant`.
    host.grants()
        .grant("abi-suite", "lobby-1/RoomTopicPush@1", Dir::Call, None, "test");
    let lobby_err = rt
        .block_on(face.cmd.ask(SuiteCmd::DynamicInstanceSend {
            instance: "lobby-1".into(),
            text: "illegal".into(),
        }))
        .expect("block")
        .expect("ask")
        .expect_err("dynamic send outside declared `room-*` pattern must be refused");
    assert!(
        matches!(
            lobby_err,
            funga_stroma::CallError::Refused(ref r) if r.reason == funga_stroma::RefusalReason::NoGrant
        ),
        "expected NoGrant refusal for lobby-1, got {lobby_err:?}"
    );
}

#[test]
fn loader_binding_shape_mismatch_facts_and_zero_rebuild_recorder() {
    let room_wasm = wasm("test-room-family");
    let net_wasm = wasm("test-bind-target");
    let rec_wasm = wasm("test-bind-recorder");
    let room_sha_before = sha256_hex(&room_wasm);
    let net_sha_before = sha256_hex(&net_wasm);

    // Run 1: Direct `room` -> `net-mod` without `recorder`.
    {
        struct DirectObs;
        #[derive(Clone)]
        struct DirectFace {
            room_cmd: To<RoomCmd>,
            net_stats: funga_stroma::Read<NetStats>,
        }
        impl Plugin for DirectObs {
            type Face = DirectFace;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok(DirectFace {
                    room_cmd: s.import_message_from::<RoomCmd>("room", ()),
                    net_stats: s.import_state_from::<NetStats>("net-mod", ()),
                })
            }
        }
        let rt = funga_stroma::Runtime::stepped(23130);
        let host = Host::new(rt.host_system().clone(), 32 << 20);
        host.grants().grant("net-mod", "net/Send@1", Dir::Serve, None, "test");
        host.grants().grant("net-mod", "net/Recv@1", Dir::Emit, None, "test");
        host.grants().grant("room", "net/Send@1", Dir::Call, None, "test");
        host.grants().grant("room", "net/Recv@1", Dir::Subscribe, None, "test");
        let (_, face) = rt.add(DirectObs, "obs").expect("obs");
        let eng = try_engine(WtConfig::deterministic()).expect("wt");
        let arr = Arrangement::for_runtime(&rt);
        let m_net = host
            .load(
                &net_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("net-mod".into()),
                    ..Default::default()
                },
            )
            .expect("load net");
        let m_room = host
            .load(
                &room_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("room".into()),
                    ..Default::default()
                },
            )
            .expect("load room");
        let _ = rt.run_until_settled(3_000);
        assert_eq!(host.status(&m_net.m), ModStatus::Running);
        assert_eq!(host.status(&m_room.m), ModStatus::Running);

        for (seq, text) in [(1u64, "hello"), (2, "world")] {
            let r = rt
                .block_on(face.room_cmd.ask(RoomCmd::SendChat {
                    peer: "bob".into(),
                    seq,
                    text: text.into(),
                }))
                .expect("b")
                .expect("ask")
                .expect("send");
            assert!(matches!(r, RoomReply::Delivered { .. }));
        }
        let _ = rt.run_until_settled(3_000);
        let st = face.net_stats.get().expect("ok").expect("stats");
        assert_eq!(st.received_frames, 2);
        assert_eq!(st.frames.last().expect("last").1, b"world".to_vec());
    }

    // Run 2: Interpose `recorder` between the exact same `room` and `net-mod` bytes.
    {
        struct InterposedObs;
        #[derive(Clone)]
        struct InterposedFace {
            room_cmd: To<RoomCmd>,
            net_stats: funga_stroma::Read<NetStats>,
            transcript: funga_stroma::Read<RecorderTranscript>,
            binding_facts: funga_stroma::Read<BindingFactsState>,
            mod_facts: funga_stroma::Read<ModuleFactsState>,
        }
        impl Plugin for InterposedObs {
            type Face = InterposedFace;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok(InterposedFace {
                    room_cmd: s.import_message_from::<RoomCmd>("room", ()),
                    net_stats: s.import_state_from::<NetStats>("net-mod", ()),
                    transcript: s.import_state_from::<RecorderTranscript>("recorder", ()),
                    binding_facts: s.import_state::<BindingFactsState>(()),
                    mod_facts: s.import_state::<ModuleFactsState>(()),
                })
            }
        }
        let rt = funga_stroma::Runtime::stepped(23131);
        let (_, core) = rt
            .add(
                CorePlugins::default().memory_budget(32 << 20).with_seeded_random(23131),
                "core",
            )
            .expect("core");
        let sup_cmd = core.supervision.expect("supervision").cmd;
        let host: Host = core.loader.expect("loader").host;
        host.grants().grant("net-mod", "net/Send@1", Dir::Serve, None, "test");
        host.grants().grant("net-mod", "net/Recv@1", Dir::Emit, None, "test");
        host.grants().grant("recorder", "net/Send@1", Dir::Call, None, "test");
        // `room` is granted the rebound target `recorder/Send@1`, not `net/Send@1`.
        host.grants().grant("room", "recorder/Send@1", Dir::Call, None, "test");
        host.grants().grant("room", "net/Recv@1", Dir::Subscribe, None, "test");

        let (_, face) = rt.add(InterposedObs, "obs").expect("obs");
        let eng = try_engine(WtConfig::deterministic()).expect("wt");
        let arr = Arrangement::for_runtime(&rt);

        let _m_net = host
            .load(
                &net_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("net-mod".into()),
                    ..Default::default()
                },
            )
            .expect("load net");
        let _m_rec = host
            .load(
                &rec_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("recorder".into()),
                    ..Default::default()
                },
            )
            .expect("load recorder");
        let _ = rt.run_until_settled(3_000);

        // (a) Mismatched shape fingerprint is refused at load.
        let bad_opts = LoadOpts {
            name: Some("room".into()),
            ..Default::default()
        }
        .bind_import("net/Send@1", "recorder/WrongSend@1");
        let bad_err = host
            .load(&room_wasm, &eng, &arr, bad_opts)
            .err()
            .expect("mismatched fingerprint binding must be refused at load");
        assert!(
            bad_err.contains("ShapeFingerprintMismatch"),
            "expected ShapeFingerprintMismatch, got: {bad_err}"
        );
        assert!(host.registry().by_name("room").is_none());

        // (b) Consumer WASM whose declared need has `fp == 0` fails closed on `bind_import`.
        let zero_fp_consumer_decl = concat!(
            r#"{"format":2,"module":"zero-cons","version":"0.1.0"}"#,
            "\n",
            r#"{"need":"net/Send@1","shape":"request","dir":"call","required":true}"#
        );
        let zero_fp_consumer_wasm = minimal_v2_wasm_with_decl(zero_fp_consumer_decl);
        let zero_cons_err = host
            .load(
                &zero_fp_consumer_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("zero-cons".into()),
                    ..Default::default()
                }
                .bind_import("net/Send@1", "recorder/Send@1"),
            )
            .err()
            .expect("bind_import with fp == 0 on consumer need must fail closed");
        assert!(
            zero_cons_err.contains("ShapeFingerprintMismatch"),
            "expected ShapeFingerprintMismatch for fp==0 consumer need, got: {zero_cons_err}"
        );
        assert!(host.registry().by_name("zero-cons").is_none());

        // (c) Exporter WASM whose declared export has `fp == 0` fails closed as a bind target.
        let zero_fp_exporter_decl = concat!(
            r#"{"format":2,"module":"zero-exp","version":"0.1.0"}"#,
            "\n",
            r#"{"export":"$module/Send@1","shape":"request","key":"","open":true,"optional":false}"#
        );
        let zero_fp_exporter_wasm = minimal_v2_wasm_with_decl(zero_fp_exporter_decl);
        let m_zero_exp = host
            .load(
                &zero_fp_exporter_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("zero-exp".into()),
                    ..Default::default()
                },
            )
            .expect("load zero-exp standalone");
        let zero_exp_err = host
            .load(
                &room_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("room".into()),
                    ..Default::default()
                }
                .bind_import("net/Send@1", "zero-exp/Send@1"),
            )
            .err()
            .expect("bind_import targeting fp == 0 exporter must fail closed");
        assert!(
            zero_exp_err.contains("ShapeFingerprintMismatch"),
            "expected ShapeFingerprintMismatch for fp==0 target export, got: {zero_exp_err}"
        );
        assert!(host.registry().by_name("room").is_none());
        let _ = host.unload(&m_zero_exp.m, Duration::from_millis(50));
        let _ = rt.run_until_settled(1_000);

        // (d) Matching binding interposes `recorder` with zero rebuild of `room` or `net-mod`.
        assert_eq!(sha256_hex(&room_wasm), room_sha_before);
        assert_eq!(sha256_hex(&net_wasm), net_sha_before);
        let ok_opts = LoadOpts {
            name: Some("room".into()),
            ..Default::default()
        }
        .bind_import("net/Send@1", "recorder/Send@1");
        let m_room = host
            .load(&room_wasm, &eng, &arr, ok_opts)
            .expect("load interposed room");
        let _ = rt.run_until_settled(3_000);
        assert_eq!(host.status(&m_room.m), ModStatus::Running);

        for (seq, text) in [(1u64, "hello"), (2, "world"), (3, "interposed")] {
            let _ = rt
                .block_on(face.room_cmd.ask(RoomCmd::SendChat {
                    peer: "bob".into(),
                    seq,
                    text: text.into(),
                }))
                .expect("b")
                .expect("ask")
                .expect("send");
        }
        let _ = rt.run_until_settled(3_000);

        let tr = face.transcript.get().expect("ok").expect("transcript");
        assert_eq!(tr.recorded_frames.len(), 3);
        assert_eq!(tr.recorded_frames[0].2, b"hello".to_vec());
        assert_eq!(tr.recorded_frames[1].2, b"world".to_vec());
        assert_eq!(tr.recorded_frames[2].2, b"interposed".to_vec());

        let ns = face.net_stats.get().expect("ok").expect("net stats");
        assert_eq!(ns.received_frames, 3);
        assert_eq!(ns.frames.last().expect("last").1, b"interposed".to_vec());

        let bf = face.binding_facts.get().expect("ok").expect("binding facts");
        assert_eq!(bf.bindings.len(), 1);
        assert_eq!(bf.bindings[0].importer_module, "room");
        assert_eq!(bf.bindings[0].declared_kind, "net/Send@1");
        assert_eq!(bf.bindings[0].target_kind, "recorder/Send@1");
        assert_eq!(bf.bindings[0].target_owner_module.as_deref(), Some("recorder"));
        assert_ne!(bf.bindings[0].fingerprint, 0);

        let _ = rt
            .block_on(sup_cmd.ask(funga_stroma::SupervisionCmd::Tick))
            .expect("block")
            .expect("sup tick");
        let _ = rt.run_until_settled(1_000);
        let mf = face.mod_facts.get().expect("ok").expect("mod facts");
        assert_eq!(mf.modules.len(), 3);
    }
}

#[test]
fn strict_2mib_memory_grow_refused_across_lifecycle() {
    struct StrictCaller;
    impl Plugin for StrictCaller {
        type Face = To<StrictMemCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<StrictMemCmd>("strict-mem", ()))
        }
    }

    let rt = funga_stroma::Runtime::stepped(2314);
    let host = Host::new(rt.host_system().clone(), 32 << 20);
    let (_, cli) = rt.add(StrictCaller, "cli").expect("cli");
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let strict_wasm = wasm("test-strict-mem");

    let m = host
        .load(
            &strict_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("strict-mem".into()),
                restart: ModRestart {
                    max: 5,
                    base: Duration::from_millis(5),
                    max_delay: Duration::from_millis(50),
                    reclaim: ReclaimRestart::WhenNeeded,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load strict-mem");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);
    assert_eq!(m.m.instantiated_memory_max_pages(), Some(32));

    let check_strict_cap = |phase: &str| {
        assert_eq!(
            m.m.instantiated_memory_max_pages(),
            Some(32),
            "{phase}: instantiated WASM memory max must be capped at 32 pages (2 MiB)"
        );
        let within = rt
            .block_on(cli.ask(StrictMemCmd::AllocWithin(65_536)))
            .expect("block")
            .unwrap_or_else(|e| panic!("{phase}: AllocWithin failed: {e:?}"));
        assert_eq!(within, StrictMemReply::AllocatedBytes(65_536));
        let grow = rt
            .block_on(cli.ask(StrictMemCmd::TryGrowPages(32)))
            .expect("block")
            .unwrap_or_else(|e| panic!("{phase}: TryGrowPages trapped instead of -1: {e:?}"));
        assert_eq!(
            grow,
            StrictMemReply::GrowPrevPages(-1),
            "{phase}: memory.grow past 2 MiB (32 pages) must return -1"
        );
        assert_eq!(host.status(&m.m), ModStatus::Running);
    };

    // 1. Initial load.
    check_strict_cap("initial-load");

    // 2. Crash and automatic supervisor restart.
    let crash_res = rt.block_on(cli.ask(StrictMemCmd::CrashNow)).expect("block");
    assert!(crash_res.is_err(), "CrashNow must trap the active instance");
    let _ = rt.run_until_settled(5_000);
    while rt.pending_oneshot_timers() > 0 {
        let _ = rt.advance();
        let _ = rt.run_until_settled(5_000);
    }
    assert_eq!(host.status(&m.m), ModStatus::Running);
    assert!(host.module_facts(&m.m).restarts >= 1);
    check_strict_cap("after-crash-restart");

    // 3a. `swap_async` with a copy widened to 256 pages (16 MiB) must re-cap back to 32 pages.
    let widened_wasm =
        funga_stroma_host::cap_wasm_memory_max_bytes(&strict_wasm, 16 << 20).expect("widen to 256 pages");
    assert_eq!(
        funga_stroma_host::decl::wasm_memory_max_pages(&widened_wasm).expect("pages"),
        vec![Some(256)]
    );
    {
        let h = host.clone();
        let mm = m.m.clone();
        let w = widened_wasm.clone();
        let e = eng.clone();
        rt.block_on(async move { h.swap_async(&mm, &w, &e).await })
            .expect("block")
            .expect("swap_async");
    }
    let _ = rt.run_until_settled(3_000);
    check_strict_cap("after-swap-bytes-from-256p");

    // 3b. Precompiled `swap_staged_async`.
    let staged = host.stage(&widened_wasm, &eng).expect("stage");
    {
        let h = host.clone();
        let mm = m.m.clone();
        rt.block_on(async move { h.swap_staged_async(&mm, staged).await })
            .expect("block")
            .expect("swap_staged_async");
    }
    let _ = rt.run_until_settled(3_000);
    check_strict_cap("after-precompiled-swap");

    // 4. `host.reclaim` + wake on demand (`WhenNeeded`).
    host.reclaim(&m.m);
    let _ = rt.run_until_settled(3_000);
    assert_eq!(host.status(&m.m), ModStatus::Reclaimed);
    check_strict_cap("after-reclaim-and-wake");
}
