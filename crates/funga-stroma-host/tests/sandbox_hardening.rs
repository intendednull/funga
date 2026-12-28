//! Tests for WASM sandbox hardening.
use funga_stroma::v2_wire::{
    MAX_RAW_PROBE_BATCH, MAX_RAW_PROBE_DEPTH, ModuleRecording, OpenSlotOp, OutboxWriter, RawProbeReq, RecordedStep,
    RegisterWindowOp,
};
use funga_stroma::{Codec, Read, Runtime, To};
use funga_stroma_host::core_plugins::{CorePlugins, LogEntry, LogHistory};
use funga_stroma_host::decl::{append_custom_section, scan_core_wasm};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{LoadOpts, LogBudget, ModRestart, ModStatus, ModuleCaps};
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine, replay_recording_with_limits};
use std::sync::{Arc, Barrier};
use std::time::Duration;

fn minimal_v2_wasm(decl_jsonl: &str, body_wat: &str, extra_wat: &str) -> Vec<u8> {
    let wat = format!(
        r#"(module
            (memory (export "memory") 1)
            {extra_wat}
            (global $bump (mut i32) (i32.const 16384))
            (func (export "stroma2_alloc") (param i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (local.get $p) (local.get 0)))
                (local.get $p)
            )
            (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
            (func (export "stroma2_enter") (param i32 i32) (result i32)
                {body_wat}
            )
            (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
        )"#
    );
    let raw = wat::parse_str(&wat).expect("valid wat");
    append_custom_section(&raw, "stroma-decl", decl_jsonl.as_bytes())
}

fn wasm_emitting_outbox_once(decl_jsonl: &str, outbox_bytes: &[u8], extra_wat: &str) -> Vec<u8> {
    let hex: String = outbox_bytes.iter().map(|b| format!("\\{b:02x}")).collect();
    let data = format!(
        r#"(data (i32.const 0) "{hex}")
           (global $sent (mut i32) (i32.const 0))"#
    );
    let body = format!(
        r#"(if (result i32) (i32.eqz (global.get $sent))
              (then (global.set $sent (i32.const 1)) (i32.const {}))
              (else (i32.const 0)))"#,
        outbox_bytes.len()
    );
    minimal_v2_wasm(decl_jsonl, &body, &format!("{data}\n{extra_wat}"))
}

#[test]
fn raw_probe_batch_depth_and_count_are_rejected() {
    let mut req = RawProbeReq::Batch(Vec::new());
    for _ in 0..=MAX_RAW_PROBE_DEPTH + 2 {
        req = RawProbeReq::Batch(vec![req]);
    }
    let bytes = req.to_bytes();
    assert!(
        RawProbeReq::from_bytes(&bytes).is_err(),
        "deeply nested RawProbeReq::Batch must be rejected on decode"
    );

    let too_many = RawProbeReq::Batch(vec![RawProbeReq::ReadSlot { raw: 1 }; MAX_RAW_PROBE_BATCH + 1]);
    assert!(
        RawProbeReq::from_bytes(&too_many.to_bytes()).is_err(),
        "oversized RawProbeReq::Batch count must be rejected on decode"
    );
}

#[test]
fn allow_raw_probe_defaults_false_and_refuses_op_raw_probe() {
    assert!(!LoadOpts::default().allow_raw_probe);
    assert!(!LoadOpts::untrusted("m").allow_raw_probe);

    let mut ow = OutboxWriter::new();
    ow.write_raw_probe(0, 42, &RawProbeReq::ReadSlot { raw: 1 });
    let outbox = ow.finish();
    let decl = r#"{"module":"rp","format":2,"entry":"stroma2_enter"}"#;
    let wasm = wasm_emitting_outbox_once(decl, outbox, "");

    let rt = Runtime::stepped(10);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("rp"))
        .expect("load rp");
    let _ = rt.run_until_settled(2_000);
    let facts = loader.host.module_facts(&loaded.m);
    assert!(
        facts.face_denials >= 1,
        "OP_RAW_PROBE must be refused with face_denials >= 1 when allow_raw_probe == false"
    );
    assert!(facts.perm_no_grant >= 1, "OP_RAW_PROBE refusal must record NoGrant");
}

#[test]
fn sparse_wire_id_causes_zero_sparse_vec_oom_and_declare_send_target_validates() {
    let mut ow = OutboxWriter::new();
    ow.write_register_pattern(1 << 20, "peer-*", "S@1", 0, "read");
    ow.write_register_window(&RegisterWindowOp {
        window_id: 1 << 20,
        fh: 0,
        kind: "peer/F@1",
        mode: 0,
        limit: 8,
        spec_slot_handle: 0,
        optional: true,
        range: Default::default(),
    });
    let outbox = ow.finish();
    let decl = r#"{"module":"sp","format":2,"entry":"stroma2_enter"}"#;
    let wasm = wasm_emitting_outbox_once(decl, outbox, "");

    let rt = Runtime::stepped(11);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("sp"))
        .expect("load sp");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(loader.host.status(&loaded.m), ModStatus::Running);
    assert!(
        loaded.m.account().host() < 64 * 1024,
        "sparse wire IDs (1<<20) must not allocate megabytes (got {})",
        loaded.m.account().host()
    );

    // Invalid DeclareSendTarget handle must fail Init cleanly.
    let mut ow2 = OutboxWriter::new();
    ow2.write_declare_send_target(0, 999_999);
    let wasm2 = wasm_emitting_outbox_once(
        r#"{"module":"dt","format":2,"entry":"stroma2_enter"}"#,
        ow2.finish(),
        "",
    );
    let loaded2 = loader
        .host
        .load(&wasm2, &eng, &arr, LoadOpts::untrusted("dt"))
        .expect("load dt");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(loader.host.status(&loaded2.m), ModStatus::Failed(_)),
        "DeclareSendTarget with nonexistent handle must fail, got {:?}",
        loader.host.status(&loaded2.m)
    );
}

#[test]
fn min_timer_delay_ms_refuses_zero_ms_timer() {
    let mut ow = OutboxWriter::new();
    ow.write_named_timer_arm(0, false, "spin-timer", 0, 1, &());
    let outbox = ow.finish();
    let wasm = wasm_emitting_outbox_once(r#"{"module":"tm","format":2,"entry":"stroma2_enter"}"#, outbox, "");

    let rt = Runtime::stepped(12);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("tm"))
        .expect("load tm");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(loader.host.status(&loaded.m), ModStatus::Failed(_)),
        "0 ms named timer must be refused under untrusted min_timer_delay_ms = 100, got {:?}",
        loader.host.status(&loaded.m)
    );
}

#[test]
fn forged_note_telemetry_ignored_for_untrusted() {
    let mut ow = OutboxWriter::new();
    ow.write_note_log_dropped(u64::MAX, u64::MAX);
    ow.write_note_budget_refusal(1_000_000);
    ow.write_note_perm_refusal("fake/K@1", "call", funga_stroma::RefusalReason::NoGrant);
    ow.write_note_send_full(1, 1_000_000);
    let outbox = ow.finish();
    let wasm = wasm_emitting_outbox_once(r#"{"module":"fg","format":2,"entry":"stroma2_enter"}"#, outbox, "");

    let rt = Runtime::stepped(13);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("fg"))
        .expect("load fg");
    let _ = rt.run_until_settled(2_000);
    let facts = loader.host.module_facts(&loaded.m);
    assert_eq!(facts.log_dropped_lines, 0, "forged NoteLogDropped must be ignored");
    assert_eq!(facts.log_dropped_bytes, 0, "forged NoteLogDropped must be ignored");
    assert_eq!(facts.perm_no_grant, 0, "forged NotePermRefusal must be ignored");
    assert_eq!(facts.memory_refused, 0, "forged NoteBudgetRefusal must be ignored");
}

#[test]
fn per_module_log_budget_and_log_history_isolation() {
    let rt = Runtime::stepped(14);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core plugins");
    let log_face = core.log.expect("log face");
    let loader = core.loader.expect("loader");
    let log_to: To<LogEntry> = log_face.log;
    let history: Read<LogHistory> = log_face.history;

    let _ = rt.block_on(log_to.send_async(LogEntry {
        module: "quiet".into(),
        message: "canary-line".into(),
    }));
    for i in 0..1_100u32 {
        let _ = rt.block_on(log_to.send_async(LogEntry {
            module: "noisy".into(),
            message: format!("spam-{i}"),
        }));
    }
    let _ = rt.run_until_settled(5_000);
    let h = history.get().expect("read history").expect("history present");
    assert!(
        h.entries
            .iter()
            .any(|e| e.module == "quiet" && e.message == "canary-line"),
        "noisy module must not evict quiet sibling's LogHistory entry"
    );

    // Per-module LogBudget override: 2 lines/sec on "tl" only.
    let mut ow = OutboxWriter::new();
    for i in 0..5 {
        ow.write_log(&format!("line-{i}"));
    }
    let wasm = wasm_emitting_outbox_once(r#"{"module":"tl","format":2,"entry":"stroma2_enter"}"#, ow.finish(), "");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let opts =
        LoadOpts::untrusted("tl").with_log_budget(LogBudget::new(2, 4096, Duration::from_secs(1)).expect("budget"));
    let loaded = loader.host.load(&wasm, &eng, &arr, opts).expect("load tl");
    let _ = rt.run_until_settled(2_000);
    let facts = loader.host.module_facts(&loaded.m);
    assert_eq!(facts.log_dropped_lines, 3, "5 lines under 2-line budget must drop 3");
}

#[test]
fn async_fuel_exhaustion_halts_without_restart_burn() {
    let decl = r#"{"module":"cpu","format":2,"entry":"stroma2_enter","memory_strict":true,"memory_soft":1048576}"#;
    let spin_body = r#"(loop $l (br $l)) (i32.const 0)"#;
    let wasm = minimal_v2_wasm(decl, spin_body, "");

    let mut cfg = WtConfig::untrusted_plugin();
    cfg.max_fuel_per_turn = Some(50_000);
    cfg.fuel_yield_interval = 5_000;
    cfg.max_wall_ms_per_turn = Some(10_000);
    cfg.max_fuel_per_window = None;
    let eng = wt_engine(cfg).expect("engine");

    let rt = Runtime::stepped(20);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);

    let mut opts = LoadOpts::untrusted("cpu");
    // Even if `restart.max = 5`, `restart_on_limit = false` must halt immediately.
    opts.restart = ModRestart {
        max: 5,
        restart_on_limit: false,
        ..Default::default()
    };
    let loaded = loader.host.load(&wasm, &eng, &arr, opts).expect("load cpu");
    let _ = rt.run_until_settled(5_000);
    let st = loader.host.status(&loaded.m);
    assert!(
        matches!(st, ModStatus::Failed(ref s) if s.contains("fuel")),
        "expected Failed(fuel...), got {st:?}"
    );
    let h = loaded.m.health();
    assert_eq!(h.limit_kills, 1, "must stop on first fuel exhaustion");
    assert_eq!(h.restarts, 0, "must not burn restart budget on fuel limit");
}

#[test]
fn wall_timeout_halts_without_restart_burn() {
    let decl = r#"{"module":"wt","format":2,"entry":"stroma2_enter","memory_strict":true,"memory_soft":1048576}"#;
    let spin_body = r#"(loop $l (br $l)) (i32.const 0)"#;
    let wasm = minimal_v2_wasm(decl, spin_body, "");

    let mut cfg = WtConfig::untrusted_plugin().with_epoch_tick(Some(Duration::from_millis(5)));
    cfg.max_fuel_per_turn = Some(u64::MAX / 2);
    cfg.max_fuel_per_window = None;
    cfg.max_wall_ms_per_turn = Some(40);
    let eng = wt_engine(cfg).expect("engine");

    let rt = Runtime::builder().module_workers(2).build();
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);

    let mut caps = ModuleCaps::untrusted();
    caps.max_fuel_per_turn = None;
    caps.max_fuel_per_window = None;
    caps.max_wall_ms_per_turn = Some(40);
    let mut opts = LoadOpts::untrusted("wt").with_caps(caps);
    opts.restart = ModRestart {
        max: 5,
        restart_on_limit: false,
        ..Default::default()
    };
    let loaded = loader.host.load(&wasm, &eng, &arr, opts).expect("load wt");
    let st = loader
        .host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Failed(_)), Duration::from_secs(5))
        .expect("waited for wall timeout");
    assert!(
        matches!(st, ModStatus::Failed(ref s) if s.contains("wall timeout") || s.contains("wall-time")),
        "expected Failed(wall timeout...), got {st:?}"
    );
    let h = loaded.m.health();
    assert_eq!(h.limit_kills, 1);
    assert_eq!(h.restarts, 0);
}

#[test]
fn sliding_window_fuel_stops_multi_turn_burst() {
    // Each turn consumes ~a few hundred fuel; window allows only 2_000 fuel total across turns.
    let decl = r#"{"module":"sw","format":2,"entry":"stroma2_enter","memory_strict":true,"memory_soft":1048576}"#;
    let burn_body = r#"(local $i i32)
        (loop $l
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br_if $l (i32.lt_u (local.get $i) (i32.const 400)))
        )
        (i32.const 0)"#;
    let wasm = minimal_v2_wasm(decl, burn_body, "");

    let mut cfg = WtConfig::deterministic();
    cfg.max_fuel_per_turn = Some(100_000);
    cfg.max_fuel_per_window = Some(2_000);
    cfg.fuel_window_ms = 60_000;
    let eng = wt_engine(cfg).expect("engine");

    let rt = Runtime::stepped(21);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);
    let mut caps = ModuleCaps::untrusted();
    caps.max_fuel_per_turn = Some(100_000);
    caps.max_fuel_per_window = Some(2_000);
    caps.fuel_window_ms = 60_000;
    caps.max_wall_ms_per_turn = None;

    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("sw").with_caps(caps))
        .expect("load sw");
    let _ = rt.run_until_settled(2_000);
    // Init already burned >= 2_000 fuel or close; trigger a restart or second turn if still running.
    if loader.host.status(&loaded.m) == ModStatus::Running {
        loader.host.restart(&loaded.m, "turn2");
        let _ = rt.run_until_settled(2_000);
    }
    let st = loader.host.status(&loaded.m);
    assert!(
        matches!(st, ModStatus::Failed(ref s) if s.contains("fuel")),
        "sliding window fuel ceiling must halt burst module, got {st:?}"
    );
}

#[test]
fn shared_untrusted_engine_compile_with_limits_zero_recompile_and_replay() {
    let decl = r#"{"module":"mc","format":2,"entry":"stroma2_enter","memory_strict":false,"memory_soft":67108864}"#;
    let wasm = minimal_v2_wasm(decl, "(i32.const 0)", "");
    let eng = wt_engine(WtConfig::untrusted_plugin()).expect("untrusted engine");

    // Host forces strict 1 MiB at pre-compile time despite guest `memory_strict: false`.
    let staged = StagedModule::compile_with_limits(&wasm, &eng, true, 1 << 20).expect("compile");
    assert!(staged.compiled_strict());
    assert_eq!(staged.compiled_soft(), 1 << 20);
    assert_eq!(eng.compile_count(), 1);

    let rt = Runtime::builder().module_workers(2).build();
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);

    let mut opts_a = LoadOpts::untrusted("mc-a");
    opts_a.soft = Some(1 << 20);
    let mut opts_b = LoadOpts::untrusted("mc-b");
    opts_b.soft = Some(1 << 20);
    let a = loader.host.load_staged(&staged, &arr, opts_a).expect("load a");
    let b = loader.host.load_staged(&staged, &arr, opts_b).expect("load b");
    let _ = loader
        .host
        .wait_status(&a.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5))
        .expect("a running");
    let _ = loader
        .host
        .wait_status(&b.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5))
        .expect("b running");
    assert_eq!(
        a.m.instantiated_memory_max_pages(),
        Some(16),
        "strict 1 MiB host policy must cap memory to 16 pages"
    );
    assert_eq!(b.m.instantiated_memory_max_pages(), Some(16));
    assert_eq!(
        eng.compile_count(),
        1,
        "shared untrusted engine must not recompile on load_staged when limits match"
    );

    // Verify replay_recording_with_limits runs under untrusted engine policy.
    let mut rec = ModuleRecording::new(&wasm);
    rec.steps.push(RecordedStep {
        seq: 0,
        entry_bytes: Vec::new(),
        expected_rc: 0,
        expected_outbox: Vec::new(),
    });
    let rec_bytes = rec.to_bytes();
    let outs = replay_recording_with_limits(&wasm, &rec_bytes, &eng, false, 0)
        .expect("replay succeeds under forced untrusted limits");
    assert_eq!(outs, vec![Vec::<u8>::new()]);
}

#[test]
fn scan_core_wasm_does_not_clone_arbitrary_custom_sections() {
    let decl = r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#;
    let base = minimal_v2_wasm(decl, "(i32.const 0)", "");
    let base_custom = scan_core_wasm(&base).expect("base scan").total_custom_section_bytes;
    let blob = vec![0xABu8; 64 * 1024];
    let with_junk = append_custom_section(&base, "junk-section", &blob);
    let scan = scan_core_wasm(&with_junk).expect("scan succeeds");
    assert!(
        !scan.custom_sections.iter().any(|(n, _)| n == "junk-section"),
        "scan_core_wasm must not clone non-decl custom sections"
    );
    assert_eq!(
        scan.total_custom_section_bytes,
        base_custom + "junk-section".len() + blob.len()
    );
}

#[test]
fn resource_limiter_caps_table_growth_and_disables_unneeded_proposals() {
    let eng = wt_engine(WtConfig::untrusted_plugin()).expect("untrusted engine");

    // Disabled proposal: SIMD v128.const must be rejected at compile time.
    let simd_wat = r#"(module
        (memory (export "memory") 1)
        (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 0))
        (func (export "stroma2_in_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_enter") (param i32 i32) (result i32)
            (drop (v128.const i32x4 0 0 0 0))
            (i32.const 0))
        (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_len") (result i32) (i32.const 0))
    )"#;
    let simd_wasm = append_custom_section(
        &wat::parse_str(simd_wat).expect("simd wat"),
        "stroma-decl",
        br#"{"module":"sd","format":2,"entry":"stroma2_enter"}"#,
    );
    assert!(
        StagedModule::compile(&simd_wasm, &eng).is_err(),
        "SIMD proposal must be rejected on untrusted engine"
    );

    // Table growth past 65_536 elements must fail (`table.grow` returns -1) and count refused.
    let decl = r#"{"module":"tb","format":2,"entry":"stroma2_enter","memory_strict":true,"memory_soft":16777216}"#;
    let grow_body = r#"(if (i32.ne (table.grow $t (ref.null func) (i32.const 70000)) (i32.const -1))
            (then (unreachable)))
        (i32.const 0)"#;
    let wasm = minimal_v2_wasm(decl, grow_body, "(table $t 1 funcref)");
    let rt = Runtime::builder().module_workers(1).build();
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);
    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("tb"))
        .expect("load tb");
    let st = loader
        .host
        .wait_status(
            &loaded.m,
            |s| matches!(s, ModStatus::Running | ModStatus::Failed(_)),
            Duration::from_secs(5),
        )
        .expect("settled");
    assert_eq!(st, ModStatus::Running, "table.grow > 65536 must return -1, not succeed");
    assert!(
        loaded.m.account().refused() >= 1,
        "ResourceLimiter must record table growth refusal"
    );
}

#[test]
fn random_bytes_rate_limit_and_outbound_cap_enforced() {
    let mut ow = OutboxWriter::new();
    for i in 1..=70u64 {
        ow.write_random_bytes(0, i, 16);
    }
    let wasm = wasm_emitting_outbox_once(r#"{"module":"rb","format":2,"entry":"stroma2_enter"}"#, ow.finish(), "");

    let rt = Runtime::stepped(30);
    let (_, core) = rt.add(CorePlugins::default().with_seeded_random(7), ()).expect("core");
    let loader = core.loader.expect("loader");
    loader.host.grants().grant(
        "rb",
        "core/RandomBytes@1",
        funga_stroma_host::perm::Dir::Service,
        None,
        "test",
    );
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut caps = ModuleCaps::untrusted();
    caps.max_random_calls_per_sec = 4;
    caps.max_outbound_calls = 64;
    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("rb").with_caps(caps))
        .expect("load rb");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(loader.host.status(&loaded.m), ModStatus::Failed(_)),
        "exceeding max_outbound_calls (70 > 64) must fail batch, got {:?}",
        loader.host.status(&loaded.m)
    );

    // Within outbound cap (10 <= 64) but exceeding random rate limit (10 > 4):
    let mut ow2 = OutboxWriter::new();
    for i in 1..=10u64 {
        ow2.write_random_bytes(0, i, 16);
    }
    let wasm2 = wasm_emitting_outbox_once(
        r#"{"module":"rr","format":2,"entry":"stroma2_enter"}"#,
        ow2.finish(),
        "",
    );
    loader.host.grants().grant(
        "rr",
        "core/RandomBytes@1",
        funga_stroma_host::perm::Dir::Service,
        None,
        "test",
    );
    let loaded2 = loader
        .host
        .load(&wasm2, &eng, &arr, LoadOpts::untrusted("rr").with_caps(caps))
        .expect("load rr");
    let _ = rt.run_until_settled(2_000);
    let facts2 = loader.host.module_facts(&loaded2.m);
    assert!(
        facts2.perm_rate_limited >= 6,
        "random_bytes rate limit must refuse 6 of 10 calls (got {})",
        facts2.perm_rate_limited
    );
}

#[test]
fn caps_enforce_max_handles_and_max_named_timers() {
    let mut ow = OutboxWriter::new();
    for i in 1..=30u32 {
        ow.write_open_slot(&OpenSlotOp {
            handle: i,
            kind: "mh/S@1",
            shape: 0,
            ns: &[],
            key: &[],
            flags: 1,
            shape_fp: 0,
        });
    }
    let wasm = wasm_emitting_outbox_once(r#"{"module":"mh","format":2,"entry":"stroma2_enter"}"#, ow.finish(), "");
    let rt = Runtime::stepped(31);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut caps = ModuleCaps::untrusted();
    caps.max_handles = 10;
    let loaded = loader
        .host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("mh").with_caps(caps))
        .expect("load mh");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(loader.host.status(&loaded.m), ModStatus::Failed(_)),
        "opening 30 handles under max_handles=10 must fail, got {:?}",
        loader.host.status(&loaded.m)
    );

    // Also verify `max_named_timers` rejects new timer keys beyond cap.
    let mut ow_t = OutboxWriter::new();
    ow_t.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "mt/T@1",
        shape: 2,
        ns: &[],
        key: &[],
        flags: 1,
        shape_fp: 0,
    });
    for i in 0..5 {
        ow_t.write_named_timer_arm(0, false, &format!("k-{i}"), 200, 1, &());
    }
    let wasm_t = wasm_emitting_outbox_once(
        r#"{"module":"mt","format":2,"entry":"stroma2_enter"}"#,
        ow_t.finish(),
        "",
    );
    let mut caps_t = ModuleCaps::untrusted();
    caps_t.max_named_timers = 2;
    let loaded_t = loader
        .host
        .load(&wasm_t, &eng, &arr, LoadOpts::untrusted("mt").with_caps(caps_t))
        .expect("load mt");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(loader.host.status(&loaded_t.m), ModStatus::Failed(_)),
        "arming 5 named timers under max_named_timers=2 must fail batch, got {:?}",
        loader.host.status(&loaded_t.m)
    );
    assert!(
        loaded_t.m.account().refused() >= 1,
        "expected >= 1 refused named timer beyond cap 2, got {}",
        loaded_t.m.account().refused()
    );
    let _ = (Arc::new(()), Barrier::new(1), Interrupt::Epoch);
}

#[test]
fn start_section_is_rejected_and_instantiation_is_fuel_bounded() {
    let decl = r#"{"module":"st","format":2,"entry":"stroma2_enter"}"#;
    let start_spin = minimal_v2_wasm(decl, "(i32.const 0)", "(func $boot (loop $l (br $l))) (start $boot)");
    let untrusted_eng = wt_engine(WtConfig::untrusted_plugin()).expect("untrusted engine");
    assert!(
        StagedModule::compile(&start_spin, &untrusted_eng).is_err(),
        "WASM (start) section must be rejected on untrusted engine"
    );

    // Even when `untrusted_profile == false` (so start section reaches Wasmtime), instantiation
    // must still honor finite turn fuel instead of `u64::MAX`.
    let mut cfg = WtConfig::deterministic();
    cfg.max_fuel_per_turn = Some(25_000);
    cfg.max_fuel_per_window = None;
    cfg.max_wall_ms_per_turn = None;
    let eng = wt_engine(cfg).expect("fuel engine");
    let rt = Runtime::stepped(40);
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);
    let mut caps = ModuleCaps::untrusted();
    caps.max_fuel_per_turn = Some(25_000);
    caps.max_fuel_per_window = None;
    caps.max_wall_ms_per_turn = None;
    let loaded = loader
        .host
        .load(&start_spin, &eng, &arr, LoadOpts::untrusted("st").with_caps(caps))
        .expect("load st");
    let _ = rt.run_until_settled(2_000);
    let st = loader.host.status(&loaded.m);
    assert!(
        matches!(st, ModStatus::Failed(ref msg) if msg.contains("fuel")),
        "instantiation (start $boot) must trap on fuel limit, got {st:?}"
    );
}

#[cfg(target_os = "linux")]
fn count_epoch_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|e| e.ok())
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|name| name.trim() == "stroma-epoch")
        .count()
}

#[test]
#[cfg(target_os = "linux")] // counts them in /proc
fn shared_engine_spawns_at_most_one_epoch_thread() {
    // It counts the threads of the whole process, and the other tests here start engines of their own at the
    // same time: so it runs in a process of its own.
    const ALONE: &str = "STROMA_EPOCH_THREADS_ALONE";
    const THIS: &str = "shared_engine_spawns_at_most_one_epoch_thread";
    if std::env::var_os(ALONE).is_none() {
        let exe = std::env::current_exe().expect("test binary");
        let out = std::process::Command::new(exe)
            .args(["--exact", THIS, "--nocapture"])
            .env(ALONE, "1")
            .output()
            .expect("run alone");
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && said.contains("1 passed"),
            "{said}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let before = count_epoch_threads();
    let eng = wt_engine(WtConfig::untrusted_plugin()).expect("shared engine");
    // Give the ticker thread a moment to set its name.
    std::thread::sleep(Duration::from_millis(25));
    let with_eng = count_epoch_threads();
    assert!(
        with_eng >= 1,
        "shared untrusted WtEngine must spawn its stroma-epoch thread (before={before}, with_eng={with_eng})"
    );
    let decl = r#"{"module":"sh","format":2,"entry":"stroma2_enter"}"#;
    let wasm = minimal_v2_wasm(decl, "(i32.const 0)", "");
    let rt = Runtime::builder().module_workers(2).build();
    let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let loader = core.loader.expect("loader");
    let arr = Arrangement::for_runtime(&rt);
    let staged = StagedModule::compile(&wasm, &eng).expect("compile");
    let a = loader
        .host
        .load_staged(&staged, &arr, LoadOpts::untrusted("sh-a"))
        .expect("a");
    let b = loader
        .host
        .load_staged(&staged, &arr, LoadOpts::untrusted("sh-b"))
        .expect("b");
    let _ = loader
        .host
        .wait_status(&a.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5));
    let _ = loader
        .host
        .wait_status(&b.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5));
    let epoch_after = count_epoch_threads();
    assert!(
        epoch_after <= with_eng,
        "loading multiple modules on shared WtEngine must add 0 epoch threads (with_eng={with_eng}, after={epoch_after})"
    );
}
