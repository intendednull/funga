//! Module await-point crash sweeps, `was_restarted` + two-restart crash sweeps,
//! and stopping idle or active modules under saturated worker pools.
use funga_stroma::{
    AwaitPointKind, CrashAction, CrashRestartMode, In, Key, Plugin, Read, Reply, Runtime, Setup, SetupError, To,
    crash_sweep_await_points,
};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, Loaded, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status, wait_real_status};
use module_tests::synthetic::build_spinner_wasm;
use module_tests::wasm;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use test_data_types::{BootInfo, RestartQuery, SpinCmd, SweepCmd, SweepEv, SweepRecordPut};
use test_ops_types::{CrashCmd, CrashOut, CrashRecordPut};

#[test]
fn module_await_point_crash_sweep_catches_emit_before_persist() {
    let ops_wasm = wasm("test-runtime-ops");
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let staged = StagedModule::compile(&ops_wasm, &eng).expect("stage");

    struct CrashHarness {
        emitted: Arc<Mutex<BTreeSet<u64>>>,
        records: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    }
    struct CrashFace {
        cmd: To<CrashCmd>,
    }
    impl Plugin for CrashHarness {
        type Face = CrashFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<CrashFace, SetupError> {
            let out = s.message::<CrashOut>(());
            let em = self.emitted;
            s.actor(
                move |m: In<CrashOut>| -> Reply<()> {
                    em.lock().insert(m.id);
                    Reply(())
                },
                out,
            );
            let put = s.message::<CrashRecordPut>(());
            let recs = self.records;
            s.actor(
                move |m: In<CrashRecordPut>| -> Reply<()> {
                    let m = m.into_inner();
                    recs.lock().insert(m.key, m.val);
                    Reply(())
                },
                put,
            );
            let cmd = s.import_message_from::<CrashCmd>("mod-crash", ());
            Ok(CrashFace { cmd })
        }
    }

    let run_sweep = |buggy: bool| -> (usize, usize) {
        let setup_one = || {
            let rt = Runtime::stepped(311);
            let (_hc, core) = rt.add(CorePlugins::default(), ()).expect("core");
            let host = core.loader.as_ref().expect("loader").host.clone();
            let arr = Arrangement::for_runtime(&rt);
            let em = Arc::new(Mutex::new(BTreeSet::new()));
            let recs = Arc::new(Mutex::new(BTreeMap::new()));
            let (_hh, face) = rt
                .add(
                    CrashHarness {
                        emitted: em.clone(),
                        records: recs.clone(),
                    },
                    (),
                )
                .expect("harness");

            for (k, d) in [
                ("atomic-ext/Ping@1", Dir::Call),
                ("atomic-ext/Slow@1", Dir::Call),
                ("crash-ext/Out@1", Dir::Call),
                ("crash-ext/RecordPut@1", Dir::Call),
                ("net/Send@1", Dir::Call),
                ("net/Recv@1", Dir::Subscribe),
            ] {
                host.grants().grant("mod-crash", k, d, None, "test");
            }

            let loaded = host
                .load_staged(&staged, &arr, load_opts("mod-crash"))
                .expect("load_staged");
            assert_eq!(
                step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
                ModStatus::Running
            );
            (rt, host, recs, em, face, loaded)
        };

        let (rt0, host0, _r0, _em0, f0, l0) = setup_one();
        rt0.clear_await_points();
        let req = if buggy {
            CrashCmd::BuggyEmitThenPersist { id: 7 }
        } else {
            CrashCmd::SafePersistThenEmit { id: 7 }
        };
        let _ = rt0.block_on(f0.cmd.ask(req)).unwrap();
        let pts: Vec<_> = rt0
            .await_points()
            .into_iter()
            .filter(|p| {
                p.target == "mod-crash"
                    && matches!(
                        p.kind,
                        AwaitPointKind::ModuleAwaitSuspend | AwaitPointKind::ModuleAwaitResume
                    )
            })
            .collect();
        assert!(pts.len() >= 2, "must observe module await points: {pts:?}");
        host0.unload_nowait(&l0.m);
        let _ = rt0.run_until_settled(2_000);
        rt0.shutdown();

        let mut violations = 0usize;
        for pt in &pts {
            let target_await = pt.await_index;
            let target_kind = pt.kind;
            let (rt, host, recs, em, f, loaded) = setup_one();
            rt.clear_await_points();
            rt.set_await_hook(move |ap| {
                if ap.target == "mod-crash" && ap.await_index == target_await && ap.kind == target_kind {
                    CrashAction::Crash("injected-module-await-crash".into())
                } else {
                    CrashAction::Continue
                }
            });
            let req = if buggy {
                CrashCmd::BuggyEmitThenPersist { id: 7 }
            } else {
                CrashCmd::SafePersistThenEmit { id: 7 }
            };
            let _ = rt.block_on(f.cmd.ask(req));
            let _ = rt.run_until_settled(2_000);

            let emitted = em.lock().contains(&7);
            let persisted = recs.lock().contains_key("record/7");
            if emitted && !persisted {
                violations += 1;
            }
            host.unload_nowait(&loaded.m);
            let _ = rt.run_until_settled(2_000);
            rt.shutdown();
        }
        (pts.len(), violations)
    };

    let (wb_pts, wb_violations) = run_sweep(true);
    assert!(
        wb_violations >= 1,
        "await-point crash sweep should catch BuggyEmitThenPersist (swept {wb_pts} pts, violations={wb_violations})"
    );
    let (ws_pts, ws_violations) = run_sweep(false);
    assert_eq!(
        ws_violations, 0,
        "SafePersistThenEmit must survive every await point cleanly (swept {ws_pts} pts)"
    );
}

#[test]
fn was_restarted_and_two_restart_crash_sweep_work_in_module() {
    let data_wasm = wasm("test-data-path");

    // Part A: was_restarted is false on cold load, true on restart and swap, false on fresh load.
    {
        let rt = Runtime::stepped(5020);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let loaded = host
            .load(&data_wasm, &eng, &arr, load_opts("rst-mod"))
            .expect("load rst-mod");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        struct RstCli;
        impl Plugin for RstCli {
            type Face = (To<RestartQuery>, Read<BootInfo>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message_from::<RestartQuery>("rst-mod", ()),
                    s.import_state_from::<BootInfo>("rst-mod", ()),
                ))
            }
        }
        let (h_cli, (rq, boot_r)) = rt.add(RstCli, "rst-cli").expect("RstCli");

        assert!(!loaded.m.was_restarted());
        let (s_rst, c_rst, boots) = rt.block_on(rq.ask(RestartQuery)).unwrap().unwrap();
        assert_eq!((s_rst, c_rst, boots), (false, false, 1));
        assert!(!boot_r.get().unwrap().unwrap().setup_was_restarted);

        host.restart(&loaded.m, "test-restart");
        let _ = rt.run_until_settled(5_000);
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
        assert!(loaded.m.was_restarted());
        let (s_rst2, c_rst2, boots2) = rt.block_on(rq.ask(RestartQuery)).unwrap().unwrap();
        assert_eq!((s_rst2, c_rst2, boots2), (true, true, 2));

        let staged = host.stage(&data_wasm, &eng).expect("stage");
        let h_sw = host.clone();
        let m_sw = loaded.m.clone();
        rt.block_on(async move { h_sw.swap_staged_async(&m_sw, staged).await })
            .unwrap()
            .expect("swap");
        let (s_rst3, c_rst3, boots3) = rt.block_on(rq.ask(RestartQuery)).unwrap().unwrap();
        assert_eq!((s_rst3, c_rst3, boots3), (true, true, 3));

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        let cold2 = host
            .load(&data_wasm, &eng, &arr, load_opts("rst-mod"))
            .expect("cold reload");
        assert_eq!(
            step_until_status(&rt, &cold2.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
        assert!(!cold2.m.was_restarted());
        let (s_rst4, c_rst4, boots4) = rt.block_on(rq.ask(RestartQuery)).unwrap().unwrap();
        assert_eq!((s_rst4, c_rst4, boots4), (false, false, 1));

        host.unload_nowait(&cold2.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Part B: two-restart await-point crash-sweep helper (ModRestart and ColdRestart).
    {
        let shared_eng = wt_engine(WtConfig::deterministic()).expect("shared engine");
        let shared_staged = Arc::new(StagedModule::compile(&data_wasm, &shared_eng).expect("precompile"));

        struct SweepHarness {
            rt: Runtime,
            host: Host,
            arr: Arrangement,
            loaded: Loaded,
            cmd: To<SweepCmd>,
            emitted: Arc<Mutex<Vec<u64>>>,
            records: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
            staged: Arc<StagedModule>,
        }

        let make_harness = |staged: Arc<StagedModule>| -> SweepHarness {
            let rt = Runtime::stepped(5021);
            let (_, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
            let host = core.loader.as_ref().expect("loader").host.clone();
            let arr = Arrangement::for_runtime(&rt);
            host.grants()
                .grant("swp-mod", "sweep-ext/RecordPut@1", Dir::Call, None, "test");
            host.grants().grant("swp-mod", "core/Now@1", Dir::Call, None, "test");

            let records = Arc::new(Mutex::new(BTreeMap::new()));
            let emitted = Arc::new(Mutex::new(Vec::new()));
            struct SwpCli {
                emitted: Arc<Mutex<Vec<u64>>>,
                records: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
            }
            impl Plugin for SwpCli {
                type Face = To<SweepCmd>;
                fn build(self, _k: Key, s: &mut Setup) -> Result<To<SweepCmd>, SetupError> {
                    let put = s.message::<SweepRecordPut>(());
                    let recs = self.records;
                    s.actor(
                        move |m: In<SweepRecordPut>| -> Reply<()> {
                            let m = m.into_inner();
                            recs.lock().insert(m.key, m.val);
                            Reply(())
                        },
                        put,
                    );
                    let ev = s.import_event_from::<SweepEv>("swp-mod", ());
                    let em = self.emitted;
                    s.actor(
                        move |e: In<SweepEv>| {
                            em.lock().push(e.0);
                        },
                        ev,
                    );
                    Ok(s.import_message_from::<SweepCmd>("swp-mod", ()))
                }
            }
            let (_, cmd) = rt
                .add(
                    SwpCli {
                        emitted: emitted.clone(),
                        records: records.clone(),
                    },
                    "swp-cli",
                )
                .expect("SwpCli");

            let loaded = host
                .load_staged(&staged, &arr, load_opts("swp-mod"))
                .expect("load swp-mod");
            assert_eq!(
                step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
                ModStatus::Running
            );

            SweepHarness {
                rt,
                host,
                arr,
                loaded,
                cmd,
                emitted,
                records,
                staged,
            }
        };

        let run_sweep = |buggy: bool| -> (usize, Vec<CrashRestartMode>) {
            let violations = Arc::new(Mutex::new(Vec::<CrashRestartMode>::new()));
            let v_c = violations.clone();
            let staged_d = shared_staged.clone();
            let staged_r = shared_staged.clone();
            let rep = crash_sweep_await_points::<String, _, _>(
                "swp-mod",
                move || {
                    let h = make_harness(staged_d.clone());
                    h.rt.clear_await_points();
                    let req = if buggy {
                        SweepCmd::BuggyEmitThenWrite { id: 77 }
                    } else {
                        SweepCmd::SafeWriteThenEmit { id: 77 }
                    };
                    let _ = h.rt.block_on(h.cmd.ask_timeout(req, Duration::from_secs(5)));
                    let _ = h.rt.run_until_settled(2_000);
                    let pts = h.rt.await_points();
                    h.host.unload_nowait(&h.loaded.m);
                    let _ = h.rt.run_until_settled(2_000);
                    h.rt.shutdown();
                    Ok(pts)
                },
                move |mode, _idx, hook, _fired| {
                    let mut h = make_harness(staged_r.clone());
                    h.rt.clear_await_points();
                    h.rt.set_await_hook(move |ap| hook(ap));
                    let req = if buggy {
                        SweepCmd::BuggyEmitThenWrite { id: 77 }
                    } else {
                        SweepCmd::SafeWriteThenEmit { id: 77 }
                    };
                    let _ = h.rt.block_on(h.cmd.ask_timeout(req, Duration::from_secs(5)));
                    let _ = h.rt.run_until_settled(2_000);
                    match mode {
                        CrashRestartMode::ModRestart => {
                            assert_eq!(
                                step_until_status(&h.rt, &h.loaded.m, |s| matches!(s, ModStatus::Running)),
                                ModStatus::Running
                            );
                        }
                        CrashRestartMode::ColdRestart => {
                            h.host.unload_nowait(&h.loaded.m);
                            let _ = h.rt.run_until_settled(2_000);
                            h.host
                                .grants()
                                .grant("swp-mod", "sweep-ext/RecordPut@1", Dir::Call, None, "test");
                            h.host.grants().grant("swp-mod", "core/Now@1", Dir::Call, None, "test");
                            h.loaded = h
                                .host
                                .load_staged(&h.staged, &h.arr, load_opts("swp-mod"))
                                .expect("cold reload");
                            assert_eq!(
                                step_until_status(&h.rt, &h.loaded.m, |s| matches!(s, ModStatus::Running)),
                                ModStatus::Running
                            );
                        }
                    }
                    let was_emitted = h.emitted.lock().contains(&77) || h.records.lock().contains_key("sweep/audit/77");
                    let was_stored = h.records.lock().contains_key("sweep/77");
                    if was_emitted && !was_stored {
                        v_c.lock().push(mode);
                    }
                    h.host.unload_nowait(&h.loaded.m);
                    let _ = h.rt.run_until_settled(2_000);
                    h.rt.shutdown();
                    Ok(())
                },
            )
            .expect("crash_sweep_await_points");
            assert!(
                rep.all_crashed(),
                "every discovered await point must fire in both ModRestart and ColdRestart: {rep:?}"
            );
            assert!(
                rep.entries.iter().any(|e| e.mode == CrashRestartMode::ModRestart)
                    && rep.entries.iter().any(|e| e.mode == CrashRestartMode::ColdRestart)
            );
            let vs = violations.lock().clone();
            (rep.discovered_indices.len(), vs)
        };

        let (safe_pts, safe_viol) = run_sweep(false);
        assert!(safe_pts >= 1, "must discover await points on SafeWriteThenEmit");
        assert!(
            safe_viol.is_empty(),
            "SafeWriteThenEmit must survive every await point under both restart modes: {safe_viol:?}"
        );

        let (buggy_pts, buggy_viol) = run_sweep(true);
        assert!(buggy_pts >= 1);
        assert!(
            buggy_viol.contains(&CrashRestartMode::ModRestart),
            "BuggyEmitThenWrite must be caught under ModRestart"
        );
        assert!(
            buggy_viol.contains(&CrashRestartMode::ColdRestart),
            "BuggyEmitThenWrite must be caught under ColdRestart"
        );
    }
}

#[test]
fn stopping_idle_and_active_modules_needs_no_turn_under_saturated_workers() {
    let data_wasm = wasm("test-data-path");

    // Part A: idle victim unload and kill while all module workers are saturated by infinite spinners.
    for (label, mod_workers, spinner_count) in [
        ("all-workers-busy-2w", 2usize, 2usize),
        ("single-module-worker-1w", 1usize, 1usize),
    ] {
        for test_kill in [false, true] {
            let rt = Runtime::builder().native_workers(2).module_workers(mod_workers).build();
            let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
            let host = core.loader.as_ref().expect("loader").host.clone();
            let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
            let arr = Arrangement::for_runtime(&rt);

            let mut spinners = Vec::new();
            for i in 0..spinner_count {
                let name = format!("spin-{i}");
                let m = host
                    .load(&data_wasm, &eng, &arr, load_opts(&name))
                    .expect("load spinner");
                assert_eq!(
                    wait_real_status(&m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
                    ModStatus::Running
                );
                spinners.push((name, m));
            }

            let victim_name = if test_kill { "victim-kill" } else { "victim-unload" };
            let victim = host
                .load(
                    &data_wasm,
                    &eng,
                    &arr,
                    if test_kill {
                        LoadOpts {
                            name: Some(victim_name.into()),
                            restart: ModRestart {
                                max: 0,
                                ..Default::default()
                            },
                            ..Default::default()
                        }
                    } else {
                        load_opts(victim_name)
                    },
                )
                .expect("load idle victim");
            assert_eq!(
                wait_real_status(&victim.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5),),
                ModStatus::Running
            );

            struct SpinCli(Vec<String>);
            impl Plugin for SpinCli {
                type Face = Vec<To<SpinCmd>>;
                fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                    Ok(self.0.iter().map(|n| s.import_message_from::<SpinCmd>(n, ())).collect())
                }
            }
            let names: Vec<String> = spinners.iter().map(|(n, _)| n.clone()).collect();
            let (h_scli, spin_txs) = rt.add(SpinCli(names), "scli").expect("SpinCli");

            let idle_dl = Instant::now() + Duration::from_secs(5);
            while !host.is_idle(&victim.m) {
                assert!(
                    Instant::now() < idle_dl,
                    "[{label}] {victim_name} did not settle idle: status={:?}, held={}, idle={}",
                    host.status(&victim.m),
                    host.instance_held(&victim.m),
                    host.is_idle(&victim.m),
                );
                std::thread::sleep(Duration::from_millis(2));
            }

            let before_ticks: Vec<u64> = spinners.iter().map(|(_, m)| m.m.health().ticks).collect();
            for tx in &spin_txs {
                tx.try_send(SpinCmd).expect("send spin");
            }
            let dl = Instant::now() + Duration::from_secs(5);
            while spinners
                .iter()
                .zip(&before_ticks)
                .any(|((_, m), &b)| m.m.health().ticks <= b)
            {
                assert!(Instant::now() < dl, "[{label}] spinners did not saturate workers");
                std::thread::sleep(Duration::from_millis(2));
            }
            assert!(
                spinners.iter().all(|(_, m)| host.instance_held(&m.m)),
                "[{label}] spinning modules should report instance_held() == true"
            );

            assert!(
                !host.instance_held(&victim.m),
                "[{label}] idle {victim_name} unexpectedly held its instance before host-direct stop"
            );
            if test_kill {
                let tk0 = Instant::now();
                host.kill(&victim.m);
                let kill_ms = tk0.elapsed().as_millis();
                assert!(
                    kill_ms < 1_000,
                    "[{label}] host-direct kill must not wait for busy module workers: took {kill_ms}ms"
                );
                assert_eq!(host.status(&victim.m), ModStatus::Stopped);
                let _ = host.unload(&victim.m, Duration::from_secs(5)).expect("unload killed");
            } else {
                let t0 = Instant::now();
                let rep = host
                    .unload(&victim.m, Duration::from_secs(5))
                    .expect("unload idle victim while all module workers are spinning");
                let unload_ms = t0.elapsed().as_millis();
                assert!(
                    unload_ms < 1_000,
                    "[{label}] host-direct unload must not wait for busy module workers: took {unload_ms}ms"
                );
                assert!(rep.slots_left.is_empty());
                assert_eq!(rep.actors_left, 0);
                assert_eq!(host.status(&victim.m), ModStatus::Unloaded);
                assert_eq!(victim.m.account().total(), 0);
            }

            for (_, sp) in &spinners {
                let sp_rep = host.unload(&sp.m, Duration::from_secs(5)).expect("unload spinner");
                assert!(sp_rep.slots_left.is_empty());
                assert_eq!(sp_rep.actors_left, 0);
            }
            rt.remove(h_scli);
            rt.remove(h_core);
            assert!(rt.check_invariants().is_empty());
            rt.shutdown();
        }
    }

    // Part B: active spinning victims under 2-worker and 1-worker saturation, with and without ticker.
    for (label, mod_workers, use_ticker) in [
        ("active-2w-ticker", 2usize, true),
        ("active-1w-no-ticker", 1usize, false),
        ("active-2w-no-ticker", 2usize, false),
    ] {
        let rt = Runtime::builder().native_workers(2).module_workers(mod_workers).build();
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let cfg = if use_ticker {
            WtConfig {
                async_yield: true,
                ..WtConfig::default()
            }
        } else {
            WtConfig {
                async_yield: true,
                ..WtConfig::without_ticker()
            }
        };
        let eng = wt_engine(cfg).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let spin_unload_bytes = build_spinner_wasm("act-unload");
        let spin_kill_bytes = build_spinner_wasm("act-kill");
        let active_unload = host
            .load(
                &spin_unload_bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("act-unload".into()),
                    restart: ModRestart {
                        max: 0,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .expect("load active unload victim");
        let active_kill = host
            .load(
                &spin_kill_bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("act-kill".into()),
                    restart: ModRestart {
                        max: 0,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .expect("load active kill victim");
        let enter_dl = Instant::now() + Duration::from_secs(5);
        while !host.instance_held(&active_unload.m) {
            assert!(
                Instant::now() < enter_dl,
                "[{label}] active_unload never entered init loop"
            );
            std::thread::sleep(Duration::from_millis(2));
        }

        let mut peers = Vec::new();
        for i in 0..3usize {
            let name = format!("act-peer-{i}");
            let b = build_spinner_wasm(&name);
            peers.push(
                host.load(
                    &b,
                    &eng,
                    &arr,
                    LoadOpts {
                        name: Some(name),
                        restart: ModRestart {
                            max: 0,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .expect("load peer spinner"),
            );
        }

        let tu0 = Instant::now();
        let rep = host
            .unload(&active_unload.m, Duration::from_secs(5))
            .expect("active spinning victim must unload promptly under saturation");
        let u_ms = tu0.elapsed().as_millis();
        assert!(
            u_ms < 2_000,
            "[{label}] active-victim unload took {u_ms}ms (should unwind promptly via preemption)"
        );
        assert!(rep.slots_left.is_empty());
        assert_eq!(rep.actors_left, 0);
        assert_eq!(host.status(&active_unload.m), ModStatus::Unloaded);
        assert_eq!(active_unload.m.account().total(), 0);

        let tk0 = Instant::now();
        host.kill(&active_kill.m);
        let st_k = wait_real_status(
            &active_kill.m,
            |s| matches!(s, ModStatus::Stopped | ModStatus::Failed(_)),
            Duration::from_secs(5),
        );
        let k_ms = tk0.elapsed().as_millis();
        assert!(
            k_ms < 2_000,
            "[{label}] active-victim kill took {k_ms}ms (should stop promptly via preemption)"
        );
        assert_eq!(st_k, ModStatus::Stopped);

        let _ = host
            .unload(&active_kill.m, Duration::from_secs(5))
            .expect("unload killed active");
        for p in &peers {
            let pr = host.unload(&p.m, Duration::from_secs(5)).expect("unload peer spinner");
            assert!(pr.slots_left.is_empty());
            assert_eq!(pr.actors_left, 0);
        }
        rt.remove(h_core);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }
}
