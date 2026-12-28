//! Headless `CorePlugins` assembly, random and time provider enforcement on module imports,
//! OS CSPRNG bounds, the four distinct actor/module endings, and derived module declarations.
use funga_stroma::codec::Codec;
use funga_stroma::{ActorEnding, CallError, Runtime, SortEncode};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::{CorePlugins, HealthPing, ModuleStatusReq, NowReq, RandomBytesReq};
use funga_stroma_host::decl::{extract, parse};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus, ReclaimRestart};
use funga_stroma_host::native;
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine, ticker_wt};
use module_tests::real::TestHostEnv;
use module_tests::synthetic::{build_random_user_wasm, build_time_user_wasm};
use module_tests::wasm;
use std::sync::atomic::Ordering;
use std::time::Duration;
use test_contract::ContractCmd;

fn enc_str(s: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(s.len() + 1);
    SortEncode::encode_sort(s, &mut b);
    b
}

#[test]
fn headless_runtime_without_random_refuses_random_and_runs_module() {
    let app = Runtime::builder().native_workers(2).module_workers(2).build();

    let (h_core, core) = app
        .add(CorePlugins::default().without_random(), ())
        .expect("CorePlugins without random");

    assert!(core.random.is_none(), "RandomPlugin must be absent when disabled");

    let time_face = core.time.expect("TimePlugin");
    let t1 = app.block_on(time_face.now.ask(NowReq)).expect("rt").expect("NowReq 1");
    std::thread::sleep(Duration::from_millis(2));
    let t2 = app.block_on(time_face.now.ask(NowReq)).expect("rt").expect("NowReq 2");
    assert!(t2 > t1, "TimePlugin returns monotonic timestamps ({t1} -> {t2})");

    let health_face = core.health.expect("HealthPlugin");
    let h_reply = app
        .block_on(health_face.ping.ask(HealthPing))
        .expect("rt")
        .expect("HealthPing");
    assert_eq!(h_reply.pings, 1, "HealthPlugin reports ping count via host-owned state");
    assert!(h_reply.last_ping_ns > 0);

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

    // With RandomPlugin omitted, a module needing core/RandomBytes@1 fails with NeverStarted.
    let rand_user_bytes = build_random_user_wasm("needs-random");
    let rand_mod = loader
        .host
        .load(
            &rand_user_bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("needs-random".into()),
                ..Default::default()
            },
        )
        .expect("load returns handle while launch checks providers");
    let rand_status = loader
        .host
        .wait_status(
            &rand_mod.m,
            |s| matches!(s, ModStatus::Failed(_)),
            Duration::from_secs(10),
        )
        .expect("module needing random bytes fails when RandomPlugin is omitted");
    assert!(
        matches!(rand_status, ModStatus::Failed(ref msg) if msg.contains("core/RandomBytes@1")),
        "expected missing core/RandomBytes@1 failure, got {rand_status:?}"
    );
    assert!(
        matches!(loader.host.ending(&rand_mod.m), Some(ActorEnding::NeverStarted(_))),
        "expected ActorEnding::NeverStarted, got {:?}",
        loader.host.ending(&rand_mod.m)
    );
    let rand_unload = loader
        .host
        .unload(&rand_mod.m, Duration::from_secs(10))
        .expect("unload failed mod");
    assert!(rand_unload.slots_left.is_empty());

    // A module that does not need randomness runs cleanly headless.
    let dia_wasm = wasm("test-diamond");
    let loaded = loader
        .host
        .load(&dia_wasm, &eng, &arr, LoadOpts::default())
        .expect("load WASM module on headless runtime");
    loader
        .host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let st = app
        .block_on(loader.status.ask(ModuleStatusReq("dia".into())))
        .expect("rt")
        .expect("ModuleStatusReq");
    assert_eq!(st, "Running");

    let set_pass = native::req(app.host_system(), "dia/SetX@1", &enc_str("pass")).unwrap();
    let rep = native::ask_blocking(&set_pass, app.host_system(), &7u32.to_bytes(), Duration::from_secs(10))
        .expect("call WASM module");
    assert_eq!(u32::from_bytes(&rep).unwrap(), 7);

    // Removing CorePlugins automatically stops and unloads every live module loaded by it.
    h_core.remove();
    assert_eq!(
        loader.host.status(&loaded.m),
        ModStatus::Unloaded,
        "removing CorePlugins stops and unloads all live modules"
    );
    assert!(
        matches!(loader.host.ending(&loaded.m), Some(ActorEnding::Stopped(_))),
        "unloaded module ending must be Stopped, got {:?}",
        loader.host.ending(&loaded.m)
    );
    assert!(
        loader.host.slots_of_module(&loaded.m).is_empty(),
        "removing ModuleLoaderPlugin reclaims all slots owned by its modules"
    );
    stop_ticker.store(true, Ordering::Relaxed);
    assert!(app.check_invariants().is_empty());
    app.shutdown();
}

#[test]
fn random_and_time_providers_control_module_service_needs() {
    // 1. With RandomPlugin present, a module requesting random bytes reaches Running.
    {
        let app = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = app.add(CorePlugins::default(), ()).expect("CorePlugins");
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

        let rand_user_bytes = build_random_user_wasm("has-random");
        let loaded = loader
            .host
            .load(
                &rand_user_bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("has-random".into()),
                    ..Default::default()
                },
            )
            .expect("load has-random");
        loader
            .host
            .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
            .expect("with RandomPlugin present, random module reaches Running");

        h_core.remove();
        assert_eq!(loader.host.status(&loaded.m), ModStatus::Unloaded);
        stop_ticker.store(true, Ordering::Relaxed);
        assert!(app.check_invariants().is_empty());
        app.shutdown();
    }

    // 2. With TimePlugin omitted, a module needing core/Now@1 fails with NeverStarted.
    {
        let app = Runtime::builder().native_workers(2).module_workers(2).build();
        let (h_core, core) = app
            .add(CorePlugins::default().without_time(), ())
            .expect("CorePlugins without_time");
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

        let time_user_bytes = build_time_user_wasm("needs-time");
        let loaded = loader
            .host
            .load(&time_user_bytes, &eng, &arr, LoadOpts::default())
            .expect("load needs-time");
        let st = loader
            .host
            .wait_status(
                &loaded.m,
                |s| matches!(s, ModStatus::Failed(_)),
                Duration::from_secs(10),
            )
            .expect("module needing clock fails when TimePlugin is omitted");
        assert!(
            matches!(st, ModStatus::Failed(ref msg) if msg.contains("core/Now@1")),
            "expected missing core/Now@1 failure, got {st:?}"
        );
        assert!(
            matches!(loader.host.ending(&loaded.m), Some(ActorEnding::NeverStarted(_))),
            "expected ActorEnding::NeverStarted, got {:?}",
            loader.host.ending(&loaded.m)
        );
        h_core.remove();
        stop_ticker.store(true, Ordering::Relaxed);
        assert!(app.check_invariants().is_empty());
        app.shutdown();
    }
}

#[test]
fn core_random_plugin_returns_random_bytes_and_bounds_size() {
    let app = Runtime::builder().native_workers(2).module_workers(0).build();
    let (h_core, core) = app
        .add(CorePlugins::default().without_loader(), ())
        .expect("CorePlugins");
    let rand_face = core.random.expect("RandomPlugin");

    let a = app
        .block_on(rand_face.random_bytes.ask(RandomBytesReq(32)))
        .expect("rt")
        .expect("random 32 bytes A");
    let b = app
        .block_on(rand_face.random_bytes.ask(RandomBytesReq(32)))
        .expect("rt")
        .expect("random 32 bytes B");
    assert_eq!(a.len(), 32);
    assert_eq!(b.len(), 32);
    assert_ne!(a, b, "OS CSPRNG produces distinct 256-bit outputs");
    assert!(a.iter().any(|&x| x != 0), "CSPRNG output should not be all zeros");

    let too_big = app
        .block_on(rand_face.random_bytes.ask(RandomBytesReq(100_000)))
        .expect("rt")
        .expect_err("oversized random request must fail cleanly");
    assert!(matches!(too_big, CallError::Failed(_)));

    h_core.remove();
    app.shutdown();
}

#[test]
fn module_endings_report_stopped_crashed_reclaimed_and_never_started() {
    let env = TestHostEnv::new(64 << 20, false);
    let bytes = wasm("test-contract");

    // 1. Stopped (deliberate unload).
    let m_stop = env
        .host
        .load(&bytes, &env.engine, &env.arr, LoadOpts::default().with_raw_probe())
        .expect("load ctl (stop case)");
    env.host
        .wait_status(&m_stop.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");
    let _ = env.host.unload(&m_stop.m, Duration::from_secs(10)).expect("unload");
    assert!(
        matches!(env.host.ending(&m_stop.m), Some(ActorEnding::Stopped(_))),
        "expected ActorEnding::Stopped, got {:?}",
        env.host.ending(&m_stop.m)
    );

    // 2. Reclaimed (host memory-pressure reclaim with StayStopped).
    let m_reclaim = env
        .host
        .load(
            &bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                restart: ModRestart {
                    reclaim: ReclaimRestart::StayStopped,
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load ctl (reclaim case)");
    env.host
        .wait_status(
            &m_reclaim.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        )
        .expect("running");
    env.host.reclaim(&m_reclaim.m);
    env.host
        .wait_status(
            &m_reclaim.m,
            |s| matches!(s, ModStatus::Reclaimed),
            Duration::from_secs(10),
        )
        .expect("reclaimed");
    assert_eq!(
        env.host.ending(&m_reclaim.m),
        Some(ActorEnding::Reclaimed),
        "expected ActorEnding::Reclaimed"
    );
    let _ = env
        .host
        .unload(&m_reclaim.m, Duration::from_secs(10))
        .expect("unload reclaimed");

    // 3. Crashed (trap with max restarts = 0).
    let m_crash = env
        .host
        .load(
            &bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                restart: ModRestart {
                    max: 0,
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load ctl (crash case)");
    env.host
        .wait_status(&m_crash.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");
    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();
    let _ = native::ask_blocking(
        &cmd,
        &env.sys,
        &ContractCmd::IntentionalTrap.to_bytes(),
        Duration::from_secs(10),
    );
    env.host
        .wait_status(
            &m_crash.m,
            |s| matches!(s, ModStatus::Failed(_)),
            Duration::from_secs(10),
        )
        .expect("failed");
    assert!(
        matches!(env.host.ending(&m_crash.m), Some(ActorEnding::Crashed(_))),
        "expected ActorEnding::Crashed, got {:?}",
        env.host.ending(&m_crash.m)
    );
    let _ = env
        .host
        .unload(&m_crash.m, Duration::from_secs(10))
        .expect("unload crashed");

    // 4. NeverStarted (actor fails setup/claim).
    let rec = env.sys.new_actor("never-started-actor", env.sys.root);
    rec.set_ending(ActorEnding::NeverStarted("duplicate state producer claim".into()));
    assert!(matches!(rec.ending(), Some(ActorEnding::NeverStarted(_))));
    env.sys.reclaim_actor(&rec);

    let all = [
        ActorEnding::Stopped("ok".into()),
        ActorEnding::Crashed("trap".into()),
        ActorEnding::Reclaimed,
        ActorEnding::NeverStarted("setup".into()),
    ];
    for i in 0..all.len() {
        for j in (i + 1)..all.len() {
            assert_ne!(all[i], all[j]);
        }
    }
}

#[test]
fn derived_declarations_exclude_private_slots_and_version_kinds() {
    for mod_name in [
        "clock",
        "make-call",
        "read-state",
        "use-timer",
        "watch-family",
        "test-diamond",
        "test-contract",
        "test-peer",
        "test-group-service",
        "test-group-caller",
        "test-scoped-timers",
    ] {
        let bytes = wasm(mod_name);
        let raw_decl = extract(&bytes).unwrap_or_else(|e| panic!("{mod_name}: extract failed: {e}"));
        let parsed = parse(&raw_decl).unwrap_or_else(|e| panic!("{mod_name}: parse failed: {e}"));

        let uses_relative_own_kinds = matches!(mod_name, "test-group-service" | "test-group-caller");
        for ex in parsed.exports() {
            assert!(
                ex.export().contains('@') && (uses_relative_own_kinds || ex.export().contains('/')),
                "{mod_name}: export '{}' missing expected versioned kind format",
                ex.export()
            );
        }
        for need in parsed.needs() {
            assert!(
                need.need().contains('/') && need.need().contains('@'),
                "{mod_name}: need '{}' missing module/Name@version format",
                need.need()
            );
        }

        if mod_name == "test-contract" {
            assert!(
                !parsed.needs().iter().any(|n| n.need().contains("PrivSecret")),
                "private slot PrivSecret leaked into needs: {:?}",
                parsed.needs()
            );
            assert!(
                !parsed.exports().iter().any(|e| e.export().contains("PrivSecret")),
                "private slot PrivSecret leaked into exports: {:?}",
                parsed.exports()
            );
        }
    }
}
