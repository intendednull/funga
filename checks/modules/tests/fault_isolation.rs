//! Module fault isolation: crash auto-restart and hot-swap under load, spinning-module fairness,
//! hostile WebAssembly binary rejection, lookup flood accounting, core slot hijack refusal,
//! one-way tell settlement on trap/spin/unload, ask_timeout deadlines, and native-vs-module pool
//! isolation.
use funga_stroma::codec::Codec;
use funga_stroma::{
    ActorEnding, CallError, Config, In, Key, Message, Plugin, Runtime, Setup, SetupError, SortEncode, To,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::{CorePlugins, NowReq};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::native;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine, ticker_wt};
use module_tests::real::TestHostEnv;
use module_tests::synthetic::{
    build_deeply_nested_component, build_hijack_wasm, build_runtime_hijack_wasm, build_spinner_wasm,
};
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use test_contract::ContractCmd;

fn enc_str(s: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(s.len() + 1);
    SortEncode::encode_sort(s, &mut b);
    b
}

fn wait_until(what: &str, bound: Duration, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < bound, "timed out after {bound:?} waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn module_crash_recovers_state_and_hotswap_under_load_loses_nothing() {
    let env = TestHostEnv::new(64 << 20, false);
    let bytes = wasm("test-contract");
    let loaded = env
        .host
        .load(
            &bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                restart: ModRestart {
                    max: 5,
                    base: Duration::from_millis(5),
                    max_delay: Duration::from_millis(50),
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load ctl");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();
    let inc = native::req(&env.sys, "ctl/FaultInc@1", &[]).unwrap();
    let count_slot = native::state(&env.sys, "ctl/FaultCount@1", &[]).unwrap();

    for expected in 1..=3u32 {
        let rep =
            native::ask_blocking(&inc, &env.sys, &1u32.to_bytes(), Duration::from_secs(10)).expect("inc before crash");
        assert_eq!(u32::from_bytes(&rep).unwrap(), expected);
    }
    assert_eq!(u32::from_bytes(&count_slot.latest().expect("count slot").1).unwrap(), 3);

    // 1. Trigger a WebAssembly trap and verify automatic restart preserves host-owned state.
    let trap_err = native::ask_blocking(
        &cmd,
        &env.sys,
        &ContractCmd::IntentionalTrap.to_bytes(),
        Duration::from_secs(10),
    )
    .expect_err("IntentionalTrap must fail with Crashed");
    assert!(
        matches!(trap_err, CallError::Crashed(_)),
        "expected CallError::Crashed, got {trap_err:?}"
    );

    wait_until("module auto-restart after trap", Duration::from_secs(10), || {
        loaded.m.health().restarts > 0 && env.host.status(&loaded.m) == ModStatus::Running
    });
    assert!(loaded.m.health().traps >= 1);
    assert!(loaded.m.health().restarts >= 1);

    let rep4 = native::ask_blocking(&inc, &env.sys, &1u32.to_bytes(), Duration::from_secs(10))
        .expect("inc after crash restart");
    assert_eq!(u32::from_bytes(&rep4).unwrap(), 4);

    // 2. Hot-swap under active load: requests either succeed or return Stopped/Crashed cleanly.
    let staged = env.host.stage(&bytes, &env.engine).expect("stage swap");
    let stop_load = Arc::new(AtomicBool::new(false));
    let stop_clone = stop_load.clone();
    let completed = Arc::new(AtomicU32::new(0));
    let completed_clone = completed.clone();
    let inc2 = inc.clone();
    let sys2 = env.sys.clone();
    let loader_thread = std::thread::spawn(move || {
        let mut ok_count = 0u32;
        let mut transient_err = 0u32;
        for _ in 0..20 {
            match native::ask_blocking(&inc2, &sys2, &1u32.to_bytes(), Duration::from_secs(10)) {
                Ok(_) => {
                    ok_count += 1;
                    completed_clone.fetch_add(1, Ordering::Relaxed);
                }
                Err(CallError::Stopped | CallError::Crashed(_)) => {
                    transient_err += 1;
                }
                Err(other) => panic!("unexpected error during hot-swap under load: {other:?}"),
            }
            if stop_clone.load(Ordering::Relaxed) {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        (ok_count, transient_err)
    });

    wait_until("load thread to start", Duration::from_secs(10), || {
        completed.load(Ordering::Relaxed) >= 1
    });
    let swap_rep = env.host.swap_staged(&loaded.m, staged).expect("swap_staged under load");
    assert_eq!(swap_rep.compile, Duration::ZERO);

    let (ok_count, _transient) = loader_thread.join().expect("load thread joined");
    stop_load.store(true, Ordering::Relaxed);
    assert!(ok_count >= 1, "at least one request completed across swap");

    let (_, final_bytes) = count_slot.latest().expect("final count");
    let final_val = u32::from_bytes(&final_bytes).unwrap();
    assert_eq!(
        final_val,
        4 + ok_count,
        "host-owned FaultCount must equal 4 + completed increments ({ok_count}), got {final_val}"
    );

    let rep = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty(), "slots leaked: {:?}", rep.slots_left);
}

#[test]
fn spinning_module_does_not_starve_native_or_quiet_module() {
    // Run 4 spinning modules on 2 module workers so all module workers are saturated.
    let app = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = app.add(CorePlugins::default(), ()).expect("CorePlugins");
    let time_face = core.time.expect("TimePlugin enabled");
    let loader = core.loader.expect("ModuleLoaderPlugin enabled");
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        ..Default::default()
    })
    .expect("wasmtime engine");
    let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
    let arr = Arrangement::for_runtime(&app);

    let quiet_bytes = wasm("test-diamond");
    let quiet = loader
        .host
        .load(&quiet_bytes, &eng, &arr, LoadOpts::default())
        .expect("load quiet victim");
    loader
        .host
        .wait_status(&quiet.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("quiet victim running");

    let mut spinners = Vec::new();
    for i in 0..4usize {
        let name = format!("spinner-{i}");
        let spin_bytes = build_spinner_wasm(&name);
        let sp = loader
            .host
            .load(
                &spin_bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some(name),
                    ..Default::default()
                },
            )
            .expect("load spinner");
        spinners.push(sp);
    }

    wait_until("all 4 spinners to hit epoch ticks", Duration::from_secs(10), || {
        spinners.iter().all(|sp| sp.m.health().ticks > 0)
    });

    // 1. Native TimePlugin keeps answering despite 4 spinning modules.
    let t0 = Instant::now();
    for _ in 0..5 {
        let ns = app
            .block_on(time_face.now.ask(NowReq))
            .expect("rt")
            .expect("TimePlugin must answer under 4 spinners");
        assert!(ns > 0);
    }
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "native TimePlugin starved by 4 spinners: {:?}",
        t0.elapsed()
    );

    // 2. Quiet module stays responsive across 20 requests even with 4 spinners on 2 workers.
    let quiet_set = native::req(app.host_system(), "dia/SetX@1", &enc_str("pass")).unwrap();
    let mut latencies = Vec::with_capacity(20);
    for v in 1..=20u32 {
        let rt0 = Instant::now();
        let rep = native::ask_blocking(&quiet_set, app.host_system(), &v.to_bytes(), Duration::from_secs(10))
            .expect("quiet module stays responsive under 4 spinners on 2 workers");
        latencies.push(rt0.elapsed());
        assert_eq!(u32::from_bytes(&rep).unwrap(), v);
    }
    latencies.sort();
    let p95 = latencies[18];
    let max_lat = latencies[19];
    assert!(
        max_lat < Duration::from_secs(2),
        "quiet module tail latency too high under 4 spinners on 2 workers: p95={p95:?} max={max_lat:?}"
    );

    // 3. Unload interrupts and removes all spinners and the quiet module cleanly.
    let unload_t0 = Instant::now();
    for sp in &spinners {
        let rep = loader
            .host
            .unload(&sp.m, Duration::from_secs(10))
            .expect("unload spinner");
        assert!(rep.slots_left.is_empty(), "spinner left slots: {:?}", rep.slots_left);
    }
    assert!(
        unload_t0.elapsed() < Duration::from_secs(10),
        "unloading 4 spinners took too long: {:?}",
        unload_t0.elapsed()
    );
    let rep_quiet = loader
        .host
        .unload(&quiet.m, Duration::from_secs(10))
        .expect("unload quiet");
    assert!(rep_quiet.slots_left.is_empty());
    h_core.remove();
    assert!(app.check_invariants().is_empty());
    stop_ticker.store(true, Ordering::Relaxed);
    app.shutdown();
}

#[test]
fn hostile_wasm_bytes_never_panic_on_load() {
    let env = TestHostEnv::new(32 << 20, false);
    let hostile_cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("short_magic", b"\0asm".to_vec()),
        ("wrong_magic", b"NOTWASM\x01\x00\x00\x00".to_vec()),
        ("valid_header_no_decl", b"\0asm\x01\x00\x00\x00".to_vec()),
        (
            "truncated_section_len",
            vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00, 0x80, 0x80, 0x80],
        ),
        (
            "overflow_leb_section_size",
            vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                0x7f,
            ],
        ),
        (
            "overlong_11_byte_leb",
            vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
                0x80, 0x80, 0x00,
            ],
        ),
        (
            "overflow_10th_byte_leb",
            vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                0xff, 0x02,
            ],
        ),
        ("deeply_nested_component_100k", build_deeply_nested_component(100_000)),
        (
            "bad_utf8_custom_section_name",
            vec![
                0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x00, 0x04, 0x02, 0xff, 0xfe, 0x00,
            ],
        ),
        (
            "valid_decl_invalid_wasm_body",
            funga_stroma_host::decl::append_custom_section(
                b"\0asm\x01\x00\x00\x00\x01\x05\xff\xff\xff\xff\xff",
                "stroma-decl",
                br#"{"module":"evil"}"#,
            ),
        ),
        (
            "malformed_json_in_decl",
            funga_stroma_host::decl::append_custom_section(
                b"\0asm\x01\x00\x00\x00",
                "stroma-decl",
                b"{{{not valid json at all!!!",
            ),
        ),
    ];

    for (label, bad_bytes) in &hostile_cases {
        let load_res = env.host.load(
            bad_bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                name: Some(format!("hostile-{label}")),
                ..Default::default()
            },
        );
        assert!(load_res.is_err(), "hostile WASM case '{label}' must return Err, not Ok");
        let stage_res = env.host.stage(bad_bytes, &env.engine);
        assert!(
            stage_res.is_err(),
            "Host::stage on hostile WASM case '{label}' must return Err, not Ok"
        );
    }
    assert!(env.sys.check_invariants().is_empty());
}

#[test]
fn ungranted_lookup_flood_allocates_nothing_and_granted_reclaims_all() {
    let env = TestHostEnv::new(64 << 20, false);
    let slots_before_load = env.sys.all_slot_labels().len();

    let bytes = wasm("test-contract");
    let loaded = env
        .host
        .load(&bytes, &env.engine, &env.arr, LoadOpts::default().with_raw_probe())
        .expect("load ctl");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();

    // 1. Ungranted lookup flood allocates no slots, bytes, or objects.
    let slots_pre_ungranted = env.sys.all_slot_labels().len();
    let host_bytes_pre = loaded.m.account().host();
    let objects_pre = loaded.m.account().objects();

    let rep1 = native::ask_blocking(
        &cmd,
        &env.sys,
        &ContractCmd::UngrantedLookupFlood(300).to_bytes(),
        Duration::from_secs(10),
    )
    .expect("UngrantedLookupFlood rpc ok");
    assert_eq!(String::from_bytes(&rep1).unwrap(), "refused=300/300");

    assert_eq!(
        env.sys.all_slot_labels().len(),
        slots_pre_ungranted,
        "ungranted lookups must allocate no slots"
    );
    assert_eq!(
        loaded.m.account().host(),
        host_bytes_pre,
        "ungranted lookups must charge no host bytes"
    );
    assert_eq!(
        loaded.m.account().objects(),
        objects_pre,
        "ungranted lookups must allocate no host objects"
    );

    // 2. Granted lookup flood creates module-owned placeholders that unload removes completely.
    env.host
        .grants()
        .grant("ctl", "granted/Flood@1", Dir::Read, None, "flood-test");
    let rep2 = native::ask_blocking(
        &cmd,
        &env.sys,
        &ContractCmd::GrantedLookupFlood(100).to_bytes(),
        Duration::from_secs(10),
    )
    .expect("GrantedLookupFlood rpc ok");
    assert_eq!(String::from_bytes(&rep2).unwrap(), "opened=100/100");

    let slots_after_granted = env.sys.all_slot_labels().len();
    assert_eq!(
        slots_after_granted,
        slots_pre_ungranted + 100,
        "granted lookups on missing slots create 100 placeholder slots"
    );
    let mod_slots_during = env.sys.slots_of_module(loaded.m.id()).len();
    assert!(
        mod_slots_during >= 100,
        "all 100 placeholder slots must be owned by module (got {mod_slots_during})"
    );
    assert!(
        loaded.m.account().host() > host_bytes_pre,
        "granted lookup placeholders must be accounted to module host budget"
    );

    let unload_rep = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(
        unload_rep.slots_left.is_empty(),
        "granted lookup placeholders leaked after unload: {:?}",
        unload_rep.slots_left
    );
    assert_eq!(
        loaded.m.account().host(),
        0,
        "module host memory not returned to 0 after unload (got {})",
        loaded.m.account().host()
    );
    let remaining: Vec<(String, String)> = env
        .sys
        .all_slot_labels()
        .into_iter()
        .filter(|(label, _)| label.contains("granted/Flood@1") || label.contains("ungranted/Flood@1"))
        .collect();
    assert!(
        remaining.is_empty(),
        "lookup flood slots remained after unload: {remaining:?}"
    );
    assert!(
        env.sys.all_slot_labels().len() <= slots_before_load + 1,
        "unexpected leftover slots: {:?}",
        env.sys.all_slot_labels()
    );
    assert!(env.sys.check_invariants().is_empty());
}

#[test]
fn ungranted_module_cannot_hijack_core_slots() {
    let app = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = app.add(CorePlugins::default(), ()).expect("CorePlugins");
    let time_face = core.time.expect("TimePlugin");
    let loader = core.loader.expect("ModuleLoaderPlugin");
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        ..Default::default()
    })
    .expect("wasmtime engine");
    let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
    let arr = Arrangement::for_runtime(&app);

    let now_slot = app
        .host_system()
        .lookup("core/Now@1", &[])
        .expect("TimePlugin slot exists");
    assert_eq!(now_slot.module(), None, "core/Now@1 starts owned by native");
    assert!(app.block_on(time_face.now.ask(NowReq)).is_ok());

    // Static and wildcard exports under reserved native or foreign prefixes are refused at load.
    let forbidden_kinds = [
        "core/Now@1",
        "core/NotYetCreated@1",
        "store/NotYetCreated@1",
        "sys/NotYetCreated@1",
        "ui/RawInput@1",
        "ui/NotYetCreated@1",
        "victim/Data@1",
    ];
    for (idx, &kind) in forbidden_kinds.iter().enumerate() {
        for (mode_tag, export_key) in [("static", ""), ("wc", "*")] {
            let mod_name = format!("hijack-{mode_tag}-{idx}");
            let wasm = build_hijack_wasm(&mod_name, kind, export_key);
            let err = loader.host.load(&wasm, &eng, &arr, LoadOpts::default());
            assert!(
                err.is_err(),
                "module `{mod_name}` exporting `{kind}` (key={export_key:?}) must be refused at load"
            );
            assert!(
                loader.host.registry().by_name(&mod_name).is_none(),
                "failed load of `{mod_name}` must not leave module in registry"
            );
            if kind != "core/Now@1" {
                assert!(
                    app.host_system().lookup(kind, &[]).is_none(),
                    "refused export `{kind}` created a slot"
                );
            }
        }
    }
    assert_eq!(now_slot.module(), None, "core/Now@1 remains native-owned");

    // Reserved native prefixes remain unexportable even if granted Serve.
    for (idx, &reserved_kind) in [
        "core/NotYetCreated@1",
        "store/NotYetCreated@1",
        "sys/NotYetCreated@1",
        "ui/RawInput@1",
    ]
    .iter()
    .enumerate()
    {
        let mod_name = format!("hijack-reserved-grant-{idx}");
        loader
            .host
            .grants()
            .grant(&mod_name, reserved_kind, Dir::Serve, None, "test");
        let wasm = build_hijack_wasm(&mod_name, reserved_kind, "");
        assert!(
            loader.host.load(&wasm, &eng, &arr, LoadOpts::default()).is_err(),
            "reserved native kind `{reserved_kind}` must never be exportable by a module"
        );
    }

    // Runtime attempt to declare forbidden kinds without listing them fails startup checks.
    let rt_hijack = build_runtime_hijack_wasm("hijack-rt", &forbidden_kinds);
    let loaded = loader
        .host
        .load(&rt_hijack, &eng, &arr, LoadOpts::default().with_raw_probe())
        .expect("load runtime hijack module");
    loader
        .host
        .wait_status(
            &loaded.m,
            |s| matches!(s, ModStatus::Failed(_)),
            Duration::from_secs(10),
        )
        .expect("hijack-rt must fail declared-vs-actual check after init");
    assert!(
        matches!(loader.host.ending(&loaded.m), Some(ActorEnding::NeverStarted(_))),
        "expected NeverStarted, got {:?}",
        loader.host.ending(&loaded.m)
    );
    assert!(
        !loader.host.decl_diffs(&loaded.m).is_empty(),
        "declared-vs-actual check must report DeclDiff entries"
    );

    let expected_denials = (forbidden_kinds.len() * 2) as u64;
    assert!(
        loaded.m.health().face_denials >= expected_denials,
        "expected >= {expected_denials} face_denials, got {}",
        loaded.m.health().face_denials
    );
    for &kind in &forbidden_kinds {
        if kind != "core/Now@1" {
            assert!(
                app.host_system().lookup(kind, &[]).is_none(),
                "runtime open created slot for `{kind}`"
            );
        }
    }
    assert_eq!(
        now_slot.module(),
        None,
        "core/Now@1 was adopted by module {:?}",
        now_slot.module()
    );

    let rep = loader
        .host
        .unload(&loaded.m, Duration::from_secs(10))
        .expect("unload hijack-rt");
    assert!(rep.slots_left.is_empty());
    assert!(!now_slot.is_gone(), "unloading hijack removed core/Now@1");
    let ns_after = app
        .block_on(time_face.now.ask(NowReq))
        .expect("rt")
        .expect("TimePlugin keeps answering after hijack unload");
    assert!(ns_after > 0);

    h_core.remove();
    assert!(app.check_invariants().is_empty());
    stop_ticker.store(true, Ordering::Relaxed);
    app.shutdown();
}

#[test]
fn one_way_tell_settles_on_trap_spin_and_unload() {
    let env = TestHostEnv::new(64 << 20, false);
    let bytes = wasm("test-contract");
    let loaded = env
        .host
        .load(
            &bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                restart: ModRestart {
                    max: 5,
                    base: Duration::from_millis(5),
                    max_delay: Duration::from_millis(50),
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load ctl");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();
    let failed_before = env.sys.ledger.failed.load(Ordering::Relaxed);

    // 1. One-way tell that traps.
    cmd.send(
        &ContractCmd::IntentionalTrap.to_bytes(),
        0,
        false,
        None,
        None,
        env.sys.rt.now(),
        0,
    )
    .expect("send one-way trap");

    wait_until("module recovery after one-way trap", Duration::from_secs(10), || {
        loaded.m.health().restarts > 0 && env.host.status(&loaded.m) == ModStatus::Running
    });
    assert_eq!(env.sys.ledger.outstanding(), 0, "one-way trap must settle ledger");
    assert!(
        env.sys.ledger.failed.load(Ordering::Relaxed) > failed_before,
        "one-way trap must increment ledger.failed (got {} vs baseline {failed_before})",
        env.sys.ledger.failed.load(Ordering::Relaxed)
    );

    // 2. One-way tell that spins forever, interrupted by unload.
    let ticks_before = loaded.m.health().ticks;
    cmd.send(
        &ContractCmd::SpinForever.to_bytes(),
        0,
        false,
        None,
        None,
        env.sys.rt.now(),
        0,
    )
    .expect("send one-way spin");

    wait_until("spinner to start ticking", Duration::from_secs(10), || {
        loaded.m.health().ticks > ticks_before
    });
    let rep = env
        .host
        .unload(&loaded.m, Duration::from_secs(10))
        .expect("unload spinning mod");
    assert!(rep.slots_left.is_empty());

    assert_eq!(
        env.sys.ledger.outstanding(),
        0,
        "one-way spin and unload must settle ledger"
    );
    assert!(
        env.sys.ledger.failed.load(Ordering::Relaxed) >= failed_before + 2,
        "one-way spin and unload must increment ledger.failed (got {} vs baseline {failed_before})",
        env.sys.ledger.failed.load(Ordering::Relaxed)
    );
    assert!(env.sys.check_invariants().is_empty());
}

#[test]
fn module_ask_timeout_returns_deadline_error() {
    let env = TestHostEnv::new(64 << 20, false);
    let _slow_backend = native::req(&env.sys, "ctl/SlowBackend@1", &[]).unwrap();

    let bytes = wasm("test-contract");
    let loaded = env
        .host
        .load(&bytes, &env.engine, &env.arr, LoadOpts::default().with_raw_probe())
        .expect("load ctl");
    env.host
        .grants()
        .grant("ctl", "ctl/SlowBackend@1", Dir::Call, None, "test");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let slow_timeout = native::req(&env.sys, "ctl/SlowTimeout@1", &[]).unwrap();
    let t0 = Instant::now();
    let res = native::ask_blocking(&slow_timeout, &env.sys, &40u64.to_bytes(), Duration::from_secs(10));
    let elapsed = t0.elapsed();
    assert_eq!(
        res,
        Err(CallError::Deadline),
        "module To::ask_timeout returns CallError::Deadline (got {res:?})"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "ask_timeout(40ms) should finish well before outer guard, took {elapsed:?}"
    );

    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();
    let acct = String::from_bytes(
        &native::ask_blocking(
            &cmd,
            &env.sys,
            &ContractCmd::Accounting.to_bytes(),
            Duration::from_secs(10),
        )
        .expect("accounting"),
    )
    .unwrap();
    assert!(
        acct.contains("tasks=0 waiters=0 replies=0"),
        "ask_timeout must not leak guest tasks, waiters, or replies: {acct}"
    );

    let rep = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(rep.slots_left.is_empty());
    _slow_backend.drain_fail(CallError::Gone("test done".into()), env.sys.rt.now());
    assert!(env.sys.check_invariants().is_empty());
}

#[derive(Debug, Clone, Message)]
#[message(name = "pool/Ping@1")]
struct PoolPing(u64);
#[derive(Debug, Clone, Message)]
#[message(name = "pool/Pong@1")]
struct PoolPong(u64);

#[derive(Default)]
struct PairCounters {
    round_trips: AtomicU64,
    stop: AtomicBool,
}

fn on_pool_ping(m: In<PoolPing>, back: To<PoolPong>) {
    let _ = back.try_send(PoolPong(m.0));
}
fn on_pool_pong(m: In<PoolPong>, ping: To<PoolPing>, c: Config<Arc<PairCounters>>) {
    c.round_trips.fetch_add(1, Ordering::Relaxed);
    if !c.stop.load(Ordering::Relaxed) {
        let _ = ping.try_send(PoolPing(m.0.wrapping_add(1)));
    }
}

struct PoolPairs(usize, Arc<PairCounters>);
impl Plugin for PoolPairs {
    type Face = Vec<To<PoolPong>>;
    fn build(self, key: Key, s: &mut Setup) -> Result<Vec<To<PoolPong>>, SetupError> {
        let mut kick = Vec::new();
        for i in 0..self.0 {
            let k = format!("pp{key}/{i}");
            let ping = s.private_message::<PoolPing>(k.as_str());
            let pong = s.private_message::<PoolPong>(k.as_str());
            s.actor(on_pool_ping, (ping, pong));
            s.actor(on_pool_pong, (pong, ping, self.1.clone()));
            kick.push(pong);
        }
        Ok(kick)
    }
}

#[test]
fn native_load_stays_off_guest_pool_and_spinners_never_starve_native() {
    let app = Runtime::builder().native_workers(4).module_workers(2).build();
    let (h_core, core) = app.add(CorePlugins::default(), ()).expect("CorePlugins");
    let loader = core.loader.expect("loader");
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        ..Default::default()
    })
    .expect("engine");
    let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
    let arr = Arrangement::for_runtime(&app);

    let mut spinners = Vec::new();
    for i in 0..4usize {
        let name = format!("pool-spinner-{i}");
        let bytes = build_spinner_wasm(&name);
        spinners.push(
            loader
                .host
                .load(
                    &bytes,
                    &eng,
                    &arr,
                    LoadOpts {
                        name: Some(name),
                        ..Default::default()
                    },
                )
                .expect("spinner"),
        );
    }
    wait_until("spinners running", Duration::from_secs(10), || {
        spinners.iter().all(|s| s.m.health().ticks > 0)
    });

    let c = Arc::new(PairCounters::default());
    let (h_pp, kick) = app.add(PoolPairs(64, c.clone()), "p").expect("pairs");
    for k in &kick {
        k.try_send(PoolPong(0)).expect("kick");
    }
    wait_until(
        "native pairs beside 4 spinners on 2 module workers",
        Duration::from_secs(20),
        || c.round_trips.load(Ordering::Relaxed) > 50_000,
    );
    let guest_on_native = app
        .host_sched()
        .map(|s| s.stats_snapshot().guest_on_native)
        .unwrap_or(u64::MAX);
    assert_eq!(guest_on_native, 0, "guest code ran on a native worker");

    c.stop.store(true, Ordering::Relaxed);
    for sp in &spinners {
        let rep = loader
            .host
            .unload(&sp.m, Duration::from_secs(10))
            .expect("unload spinner");
        assert!(rep.slots_left.is_empty());
    }
    stop_ticker.store(true, Ordering::Relaxed);
    app.remove(h_pp);
    h_core.remove();
    app.shutdown();
}
