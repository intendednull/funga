//! Unified module reader, swap/unload clock kinds, failed start cleanup,
//! module named timers, loud refused timer waits, and failed module init rollback.

use funga_stroma::{
    CallError, Codec, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, Status, To, Watch,
};
use funga_stroma_host::ClockKind;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::{MAX_WASM_IMPORT_NAME_LEN, extract, extract_imports, read_module};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_unload, step_until_status, wait_real_status};
use module_tests::synthetic::{
    FailedInitMode, build_failed_init_publish_wasm, build_minimal_v2_wasm_with_decl, build_opening_wasm,
};
use module_tests::{wasm, wasm_dir};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use test_timers::{
    AbortNamedTimerCmd, CancelSyncTimerCmd, PeriodicWorkPing, SetSyncIntervalCmd, StartOldLoopCmd, SyncFiredState,
};

fn put_uleb(out: &mut Vec<u8>, mut v: u64) {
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

fn build_raw_import_module(body: &[u8]) -> Vec<u8> {
    let mut m = b"\0asm\x01\x00\x00\x00".to_vec();
    m.push(2);
    put_uleb(&mut m, body.len() as u64);
    m.extend_from_slice(body);
    m
}

// Unified module reader across all built modules and malformed import sections

#[test]
fn unified_module_reader_accepts_all_built_modules_and_rejects_malformed_imports() {
    let dir = wasm_dir();
    let entries: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("read wasm dir {}: {e}", dir.display()))
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("wasm"))
        .collect();
    assert!(
        entries.len() >= 10,
        "expected >= 10 built .wasm binaries in {}, got {}",
        dir.display(),
        entries.len()
    );

    let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
    for (idx, path) in entries.iter().enumerate() {
        let bytes = std::fs::read(path).expect("read wasm");
        let info = read_module(&bytes).unwrap_or_else(|e| panic!("read_module failed on {}: {e}", path.display()));
        let decl_only = extract(&bytes).unwrap_or_else(|e| panic!("extract failed on {}: {e}", path.display()));
        let imps_only =
            extract_imports(&bytes).unwrap_or_else(|e| panic!("extract_imports failed on {}: {e}", path.display()));
        assert_eq!(info.declaration, decl_only, "decl parity on {}", path.display());
        assert_eq!(info.imports, imps_only, "import parity on {}", path.display());
        assert!(
            info.imports.is_empty(),
            "built module {} must have zero WASM imports, got {:?}",
            path.display(),
            info.imports
        );
        if idx < 3 {
            let staged = StagedModule::compile(&bytes, &eng)
                .unwrap_or_else(|e| panic!("StagedModule::compile failed on {}: {e}", path.display()));
            assert_eq!(staged.imports(), info.imports.as_slice());
            assert_eq!(staged.compile_clock(), ClockKind::Wall);
        }
    }

    // Malformed import sections must all fail closed.
    let trailing = build_raw_import_module(b"\x01\x02ab\x05ready\x00\x00\xff");
    assert!(extract_imports(&trailing).is_err());

    let mut big_name = vec![1u8];
    let over = MAX_WASM_IMPORT_NAME_LEN + 1;
    put_uleb(&mut big_name, over as u64);
    big_name.extend(std::iter::repeat_n(b'x', over));
    big_name.extend_from_slice(b"\x01f\x00\x00");
    assert!(extract_imports(&build_raw_import_module(&big_name)).is_err());

    let mut dup = build_raw_import_module(b"\x01\x02ab\x05ready\x00\x00");
    dup.extend_from_slice(b"\x02\x0b\x01\x02ab\x05ready\x00\x00");
    assert!(extract_imports(&dup).is_err());

    let shared_ht = build_raw_import_module(b"\x02\x01a\x01b\x03\x63\x65\x70\x00\x01c\x01d\x00\x00");
    assert!(extract_imports(&shared_ht).is_err());
}

// SwapReport and UnloadReport carry explicit ClockKind on stepped and real runtimes

#[test]
fn swap_and_unload_reports_carry_explicit_clock_kinds() {
    let v1 = wasm("test-runtime-v1");
    let v2 = wasm("test-runtime-v2");

    // Stepped runtime: Virtual clock for gap and unload, Wall clock for Cranelift compile.
    {
        let rt = Runtime::stepped(11);
        let (h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(1).without_supervision(), ())
            .expect("CorePlugins stepped");
        let host = core.loader.expect("loader").host;
        let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
        let arr = Arrangement::for_runtime(&rt);

        let st_v1 = StagedModule::compile(&v1, &eng).expect("stage v1");
        let st_v2 = StagedModule::compile(&v2, &eng).expect("stage v2");
        assert_eq!(st_v1.compile_clock(), ClockKind::Wall);
        assert_eq!(st_v2.compile_clock(), ClockKind::Wall);

        let loaded = host.load_staged(&st_v1, &arr, LoadOpts::default()).expect("load v1");
        let st = step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running));
        assert!(matches!(st, ModStatus::Running), "got {st:?}");

        let host_c = host.clone();
        let m_c = loaded.m.clone();
        let st_v2_c = st_v2.clone();
        let swap_res: Arc<parking_lot::Mutex<Option<Result<funga_stroma_host::SwapReport, String>>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let swap_res_c = swap_res.clone();
        rt.spawn_background("stepped-swap", async move {
            let r = host_c.swap_staged_async(&m_c, st_v2_c).await;
            *swap_res_c.lock() = Some(r);
        });
        for _ in 0..200 {
            if swap_res.lock().is_some() {
                break;
            }
            let _ = rt.run_until_settled(2_000);
            let _ = rt.advance_by(Duration::from_millis(5), 2_000);
        }
        let report = swap_res.lock().take().expect("swap completed").expect("swap ok");
        assert_eq!(report.compile_clock, ClockKind::Wall);
        assert_eq!(report.gap_clock, ClockKind::Virtual);

        let ur = step_unload(&rt, &host, &loaded.m);
        assert_eq!(ur.clock, ClockKind::Virtual);
        assert!(ur.slots_left.is_empty() && ur.actors_left == 0);

        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
    }

    // Real runtime: Wall clock for compile, gap, and unload.
    {
        let app = Runtime::builder().native_workers(1).module_workers(1).build();
        let (h_core, core) = app
            .add(CorePlugins::default().without_supervision(), ())
            .expect("CorePlugins real");
        let host = core.loader.expect("loader").host;
        let eng = wt_engine(WtConfig::for_runtime(&app)).expect("wt engine");
        let arr = Arrangement::for_runtime(&app);

        let loaded = host.load(&v1, &eng, &arr, LoadOpts::default()).expect("load real v1");
        let st = wait_real_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10));
        assert!(matches!(st, ModStatus::Running), "got {st:?}");

        let report = host.swap(&loaded.m, &v2, &eng).expect("swap real");
        assert_eq!(report.compile_clock, ClockKind::Wall);
        assert_eq!(report.gap_clock, ClockKind::Wall);

        let ur = app
            .block_on({
                let host_u = host.clone();
                let m_u = loaded.m.clone();
                async move { host_u.unload_graceful_async(&m_u, Duration::from_secs(10)).await }
            })
            .expect("block_on unload")
            .expect("unload real");
        assert_eq!(ur.clock, ClockKind::Wall);
        assert!(ur.slots_left.is_empty() && ur.actors_left == 0);

        app.remove(h_core);
        assert!(app.check_invariants().is_empty());
    }
}

// Failed start leaves no slots, actors, handles, or budget behind

#[test]
fn failed_module_start_leaves_no_slots_actors_or_budget_behind() {
    let rt = Runtime::stepped(19);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(16 << 20)
                .with_seeded_random(9)
                .without_supervision(),
            (),
        )
        .expect("CorePlugins");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    let anchor_decl = "{\"module\":\"anchor\"}\n{\"export\":\"anchor/Anchor@1\",\"shape\":\"state\"}\n";
    let anchor_wasm = build_opening_wasm(anchor_decl, &[("anchor/Anchor@1", 0, b"", 4)]);
    let anchor = host
        .load(&anchor_wasm, &eng, &arr, load_opts("anchor"))
        .expect("load anchor");
    let st = step_until_status(&rt, &anchor.m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "anchor got {st:?}");

    let snap_baseline = || {
        (
            rt.live_slot_count(),
            rt.live_scope_count(),
            rt.live_family_count(),
            rt.live_actor_count(),
            host.budget().used(),
            host.registry().all().len(),
        )
    };
    let base = snap_baseline();

    // 1. Synchronous load colliding on second export rolls back first export.
    host.grants()
        .grant("partial-fail", "anchor/Anchor@1", Dir::Publish, None, "test");
    let colliding_decl = concat!(
        "{\"module\":\"partial-fail\"}\n",
        "{\"export\":\"partial-fail/ShouldVanish@1\",\"shape\":\"state\"}\n",
        "{\"export\":\"anchor/Anchor@1\",\"shape\":\"state\"}\n",
    );
    let colliding_wasm = build_minimal_v2_wasm_with_decl(colliding_decl);
    assert!(
        host.load(&colliding_wasm, &eng, &arr, load_opts("partial-fail"))
            .is_err()
    );
    assert_eq!(snap_baseline(), base);
    assert!(!rt.slot_facts().iter().any(|s| s.kind == "partial-fail/ShouldVanish@1"));
    assert!(rt.check_invariants().is_empty());

    // 2. load_batch rolls back earlier valid module when a later module fails validation.
    let batch_ok_decl = "{\"module\":\"batch-ok\"}\n{\"export\":\"batch-ok/BatchOne@1\",\"shape\":\"state\"}\n";
    let batch_ok_wasm = build_opening_wasm(batch_ok_decl, &[("batch-ok/BatchOne@1", 0, b"", 4)]);
    let batch_bad_decl = "{\"module\":\"batch-bad\"}\n{\"export\":\"core/Hijack@1\",\"shape\":\"state\"}\n";
    let batch_bad_wasm = build_minimal_v2_wasm_with_decl(batch_bad_decl);
    let batch_err = host.load_batch(
        vec![
            (batch_ok_wasm, eng.clone(), load_opts("batch-ok")),
            (batch_bad_wasm, eng.clone(), load_opts("batch-bad")),
        ],
        &arr,
    );
    assert!(batch_err.is_err());
    assert_eq!(snap_baseline(), base);
    assert!(!rt.slot_facts().iter().any(|s| s.kind == "batch-ok/BatchOne@1"));
    assert!(rt.check_invariants().is_empty());

    // 3. Failed async init releases memory charges, private slots, and handles immediately.
    let init_fail_decl = concat!(
        "{\"module\":\"init-fail-priv\"}\n",
        "{\"export\":\"init-fail-priv/NeverOpened@1\",\"shape\":\"state\"}\n",
    );
    let init_fail_wasm = build_opening_wasm(init_fail_decl, &[("init-fail-priv/PrivLeak@1", 0, b"", 0)]);
    let loaded_fail = host
        .load(
            &init_fail_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("init-fail-priv".into()),
                restart: ModRestart {
                    max: 0,
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("sync load ok before async init failure");
    let st_fail = step_until_status(&rt, &loaded_fail.m, |s| matches!(s, ModStatus::Failed(_)));
    assert!(matches!(st_fail, ModStatus::Failed(_)), "got {st_fail:?}");
    assert_eq!(loaded_fail.m.account().total(), 0);
    assert_eq!(host.budget().used(), base.4);
    assert_eq!(host.live_handle_count(&loaded_fail.m), 0);
    assert!(!rt.slot_facts().iter().any(|s| s.kind == "init-fail-priv/PrivLeak@1"));
    assert!(rt.check_invariants().is_empty());

    // SetupError module also leaves zero budget/handles/slots.
    let setup_err_wasm = wasm("test-setup-err");
    let loaded_se = host
        .load(
            &setup_err_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("se-fail".into()),
                restart: ModRestart {
                    max: 0,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .expect("load setup-err");
    let st_se = step_until_status(&rt, &loaded_se.m, |s| matches!(s, ModStatus::Failed(_)));
    assert!(matches!(st_se, ModStatus::Failed(_)), "got {st_se:?}");
    assert_eq!(loaded_se.m.account().total(), 0);
    assert_eq!(host.budget().used(), base.4);
    assert!(rt.check_invariants().is_empty());

    let _ = step_unload(&rt, &host, &loaded_fail.m);
    let _ = step_unload(&rt, &host, &loaded_se.m);
    assert_eq!(snap_baseline(), base);

    // 4. Module unloaded while WaitingForPermission returns cleanly to baseline.
    let wait_decl = concat!(
        "{\"module\":\"wait-perm-mod\"}\n",
        "{\"need\":\"anchor/Anchor@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true}\n",
    );
    let wait_wasm = build_minimal_v2_wasm_with_decl(wait_decl);
    let loaded_wait = host
        .load(&wait_wasm, &eng, &arr, load_opts("wait-perm-mod"))
        .expect("load wait-perm-mod");
    let st_w = step_until_status(&rt, &loaded_wait.m, |s| matches!(s, ModStatus::WaitingForPermission(_)));
    assert!(matches!(st_w, ModStatus::WaitingForPermission(_)), "got {st_w:?}");
    let ur = step_unload(&rt, &host, &loaded_wait.m);
    assert_eq!(ur.clock, ClockKind::Virtual);
    assert_eq!(snap_baseline(), base);

    let _ = step_unload(&rt, &host, &anchor.m);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Module named timers: 100 interval changes keep 1 timer, aborted arm rolls back, cancel drops to 0

#[test]
fn module_named_timers_replace_roll_back_and_cancel() {
    let rt = Runtime::stepped(102);
    let (h_core, core) = rt
        .add(CorePlugins::default().with_seeded_random(102).without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    let periodic_wasm = wasm("test-timers");
    let loaded = host
        .load(&periodic_wasm, &eng, &arr, load_opts("timers"))
        .expect("load timers");
    let st = step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "got {st:?}");

    struct WasmNtBridge;
    struct WasmNtFace {
        set_iv: To<SetSyncIntervalCmd>,
        cancel: To<CancelSyncTimerCmd>,
        abort_arm: To<AbortNamedTimerCmd>,
        fired: Read<SyncFiredState>,
    }
    impl Plugin for WasmNtBridge {
        type Face = WasmNtFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(WasmNtFace {
                set_iv: s.import_message_from::<SetSyncIntervalCmd>("timers", ()),
                cancel: s.import_message_from::<CancelSyncTimerCmd>("timers", ()),
                abort_arm: s.import_message_from::<AbortNamedTimerCmd>("timers", ()),
                fired: s.import_state_from::<SyncFiredState>("timers", ()),
            })
        }
    }
    let (h_br, f) = rt.add(WasmNtBridge, ()).expect("WasmNtBridge");
    let s0 = rt.run_until_settled(2_000);
    assert_eq!(s0.pending_oneshot_timers(), 0);

    for i in 1..=100u64 {
        let ms = if i == 100 { 250 } else { 100 + (i % 7) * 50 };
        rt.block_on(f.set_iv.ask(SetSyncIntervalCmd {
            interval_ms: ms,
            seq: i,
        }))
        .expect("block_on set_iv")
        .expect("set_iv reply");
        let s = rt.run_until_settled(4_000);
        assert_eq!(
            s.pending_oneshot_timers(),
            1,
            "module update #{i}: expected 1 live named timer, got {}",
            s.pending_oneshot_timers()
        );
    }

    let s_before = rt.advance_by(Duration::from_millis(200), 10_000);
    assert_eq!(s_before.pending_oneshot_timers(), 1);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(SyncFiredState { ticks: 0, last_seq: 0 })
    );

    let s_fire = rt.advance_by(Duration::from_millis(60), 10_000);
    assert_eq!(s_fire.pending_oneshot_timers(), 1);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(SyncFiredState {
            ticks: 1,
            last_seq: 100
        })
    );

    let ab = rt
        .block_on(f.abort_arm.ask(AbortNamedTimerCmd { delay_ms: 10, seq: 999 }))
        .expect("block_on abort_arm");
    assert!(ab.is_err());
    let s_ab = rt.advance_by(Duration::from_millis(30), 10_000);
    assert_eq!(s_ab.pending_oneshot_timers(), 1);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(SyncFiredState {
            ticks: 1,
            last_seq: 100
        })
    );

    let c1 = rt.block_on(f.cancel.ask(CancelSyncTimerCmd)).unwrap().unwrap().unwrap();
    assert!(c1);
    let c2 = rt.block_on(f.cancel.ask(CancelSyncTimerCmd)).unwrap().unwrap().unwrap();
    assert!(!c2);
    let s_c = rt.advance_by(Duration::from_secs(1), 20_000);
    assert_eq!(s_c.pending_oneshot_timers(), 0);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(SyncFiredState {
            ticks: 1,
            last_seq: 100
        })
    );

    rt.remove(h_br);
    let _ = step_unload(&rt, &host, &loaded.m);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Refused timer waits inside handlers with uncommitted sends fail visibly within two periods

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "oldloop/Start@1", key = (), reply = Result<(), CallError>)]
struct NativeOldLoopStart(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "oldloop/Sink@1", key = (), reply = ())]
struct NativeOldLoopSink(u64);

fn on_native_old_loop_sink(_m: In<NativeOldLoopSink>) {}

async fn on_old_loop(
    m: In<NativeOldLoopStart>,
    sink: To<NativeOldLoopSink>,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    let period = Duration::from_millis(m.0.max(1));
    let mut i = 1u64;
    loop {
        let _ = sink.try_send(NativeOldLoopSink(i));
        funga_stroma::sleep_periodic(period).await?;
        i = i.saturating_add(1);
    }
}

struct NativeOldLoopPlugin;
impl Plugin for NativeOldLoopPlugin {
    type Face = To<NativeOldLoopStart>;
    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let sink = s.message::<NativeOldLoopSink>(());
        s.actor(on_native_old_loop_sink, sink);
        let start = s.message::<NativeOldLoopStart>(());
        s.actor(on_old_loop, (start, sink));
        Ok(start)
    }
}

#[test]
fn old_periodic_sleep_loop_fails_visibly_natively_and_in_a_module() {
    // Part A: native plugin
    {
        let rt = Runtime::stepped(201);
        let (h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(201).without_supervision(), ())
            .expect("CorePlugins");
        let log_hist = core.log.expect("LogPlugin").history;
        let (h_p, start_to) = rt.add(NativeOldLoopPlugin, ()).expect("NativeOldLoopPlugin");
        let s_init = rt.run_until_settled(2_000);
        assert_eq!(s_init.refused_timer_waits(), 0);
        assert!(!s_init.has_refused_timer_waits());

        let _ = start_to.try_send(NativeOldLoopStart(50));
        let s_after = rt.advance_by(Duration::from_millis(100), 4_000);

        assert!(s_after.refused_timer_waits() > 0 && s_after.has_refused_timer_waits());
        assert!(!s_after.is_quiescent_except_periodic());

        let diag_logs = rt.uncommitted_timer_wait_logs();
        assert!(
            diag_logs
                .iter()
                .any(|l| l.contains("NativeOldLoopPlugin") && l.contains("on_old_loop")),
            "got {diag_logs:?}"
        );
        let core_logs = log_hist.get().expect("log history").unwrap_or_default();
        assert!(
            core_logs
                .entries
                .iter()
                .any(|e| { e.message.contains("NativeOldLoopPlugin") && e.message.contains("on_old_loop") })
        );

        let bad_actor = rt
            .actor_facts()
            .into_iter()
            .find(|a| a.name.contains("on_old_loop"))
            .expect("native old-loop actor");
        assert!(bad_actor.errors > 0 && bad_actor.last_error.is_some());

        rt.remove(h_p);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
    }

    // Part B: WebAssembly module (test-timers)
    {
        let rt = Runtime::stepped(202);
        let (h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(202).without_supervision(), ())
            .expect("CorePlugins");
        let log_hist = core.log.expect("LogPlugin").history;
        let host = core.loader.expect("loader").host;
        let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
        let arr = Arrangement::for_runtime(&rt);

        struct PingSinkPlugin;
        impl Plugin for PingSinkPlugin {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                let p = s.message::<PeriodicWorkPing>(());
                s.actor(|_m: In<PeriodicWorkPing>| {}, p);
                Ok(())
            }
        }
        let (h_sink, ()) = rt.add(PingSinkPlugin, ()).expect("PingSinkPlugin");
        host.grants()
            .grant("timers", "timers-ext/Ping@1", Dir::Call, None, "old-loop-test");

        let periodic_wasm = wasm("test-timers");
        let loaded = host
            .load(&periodic_wasm, &eng, &arr, load_opts("timers"))
            .expect("load timers");
        let st = step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running));
        assert!(matches!(st, ModStatus::Running), "got {st:?}");

        struct StartLoopBridge;
        impl Plugin for StartLoopBridge {
            type Face = To<StartOldLoopCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok(s.import_message_from::<StartOldLoopCmd>("timers", ()))
            }
        }
        let (h_br, start_cmd) = rt.add(StartLoopBridge, ()).expect("StartLoopBridge");

        let _ = start_cmd.try_send(StartOldLoopCmd { period_ms: 50 });
        let s_after = rt.advance_by(Duration::from_millis(100), 10_000);

        assert!(s_after.refused_timer_waits() > 0 && s_after.has_refused_timer_waits());
        assert!(!s_after.is_quiescent_except_periodic());

        let diag_logs = rt.uncommitted_timer_wait_logs();
        assert!(
            diag_logs
                .iter()
                .any(|l| l.contains("timers") && l.contains("on_old_loop")),
            "got {diag_logs:?}"
        );
        let core_logs = log_hist.get().expect("log history").unwrap_or_default();
        assert!(
            core_logs
                .entries
                .iter()
                .any(|e| e.message.contains("timers") && e.message.contains("on_old_loop"))
        );

        let mh = loaded.m.health();
        assert!(mh.errors > 0 && mh.last_error.is_some());
        let bad_actor = rt
            .actor_facts()
            .into_iter()
            .find(|a| a.name.contains("on_old_loop"))
            .expect("module old-loop actor");
        assert!(bad_actor.errors > 0 && bad_actor.last_error.is_some());

        rt.remove(h_br);
        let _ = step_unload(&rt, &host, &loaded.m);
        rt.remove(h_sink);
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
    }
}

// Failed module init hides staged publishes and marks the exported slot Failed

#[test]
fn failed_module_init_hides_staged_publishes_and_marks_slot_failed() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "fi-mod/WasmVal@1", key = ())]
    struct FailedInitWasmVal(u64);

    let rt = Runtime::stepped(402);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(16 << 20)
                .with_seeded_random(402)
                .without_supervision(),
            (),
        )
        .expect("CorePlugins");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    let watch_hits = Arc::new(AtomicUsize::new(0));
    let watch_vals: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    struct WasmWatcherPlugin {
        hits: Arc<AtomicUsize>,
        vals: Arc<parking_lot::Mutex<Vec<u64>>>,
    }
    impl Plugin for WasmWatcherPlugin {
        type Face = Read<FailedInitWasmVal>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rd = s.import_state::<FailedInitWasmVal>(());
            let hits = self.hits;
            let vals = self.vals;
            s.actor(
                move |v: Watch<FailedInitWasmVal>| {
                    hits.fetch_add(1, Ordering::SeqCst);
                    vals.lock().push(v.0);
                },
                rd,
            );
            Ok(rd)
        }
    }
    let decl = concat!(
        "{\"module\":\"fi-mod\"}\n",
        "{\"export\":\"fi-mod/WasmVal@1\",\"shape\":\"state\",\"open\":true}\n",
    );

    for (label, mode, poisoned_val) in [
        ("trap", FailedInitMode::InitStateThenTrap, 111u64),
        ("nested-txn-trap", FailedInitMode::NestedTxnCommitThenTrap, 222u64),
        ("setup-error", FailedInitMode::InitStateThenSetupError, 333u64),
    ] {
        let (h_watch, rd) = rt
            .add(
                WasmWatcherPlugin {
                    hits: watch_hits.clone(),
                    vals: watch_vals.clone(),
                },
                (),
            )
            .expect("WasmWatcherPlugin");
        let _ = rt.run_until_settled(2_000);

        let payload = FailedInitWasmVal(poisoned_val).to_bytes();
        let bytes = build_failed_init_publish_wasm(decl, "fi-mod/WasmVal@1", &payload, mode);
        let loaded = host
            .load(
                &bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("fi-mod".into()),
                    restart: ModRestart {
                        max: 0,
                        ..Default::default()
                    },
                    allow_raw_probe: true,
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("load failed-init wasm ({label}): {e}"));
        let st = step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Failed(_)));
        assert!(matches!(st, ModStatus::Failed(_)), "{label}: got {st:?}");
        let _ = rt.run_until_settled(2_000);

        assert!(
            matches!(rd.status(), Status::Failed(_)),
            "{label}: got {:?}",
            rd.status()
        );
        assert_eq!(
            rd.get().expect("get"),
            None,
            "{label}: exposed poisoned value {poisoned_val}"
        );
        assert_eq!(watch_hits.load(Ordering::SeqCst), 0, "{label}: watcher fired");
        assert_eq!(loaded.m.account().total(), 0);
        assert!(rt.check_invariants().is_empty());

        let _ = step_unload(&rt, &host, &loaded.m);
        rt.remove(h_watch);
        let _ = rt.run_until_settled(2_000);
    }

    // Healthy control publishes on commit and wakes the watcher once with 42.
    let ok_payload = FailedInitWasmVal(42).to_bytes();
    let ok_wasm = build_failed_init_publish_wasm(
        decl,
        "fi-mod/WasmVal@1",
        &ok_payload,
        FailedInitMode::InitStateThenReady,
    );
    let (h_watch2, rd2) = rt
        .add(
            WasmWatcherPlugin {
                hits: watch_hits.clone(),
                vals: watch_vals.clone(),
            },
            (),
        )
        .expect("WasmWatcherPlugin 2");
    let _ = rt.run_until_settled(2_000);
    let loaded_ok = host
        .load(&ok_wasm, &eng, &arr, load_opts("fi-mod"))
        .expect("load healthy");
    let st_ok = step_until_status(&rt, &loaded_ok.m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st_ok, ModStatus::Running), "got {st_ok:?}");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(rd2.status(), Status::Ready);
    assert_eq!(rd2.get().expect("healthy read"), Some(FailedInitWasmVal(42)));
    assert_eq!(*watch_vals.lock(), vec![42]);

    let _ = step_unload(&rt, &host, &loaded_ok.m);
    rt.remove(h_watch2);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}
