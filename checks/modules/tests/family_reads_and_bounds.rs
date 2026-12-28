//! Module family read handle stability, proportional range/len reads, pre-allocation range
//! budget enforcement, sparse per-key grants with rate accounting, and output Vec capacity bounds.
use funga_stroma::{
    CallError, FamilyRead, FamilySlot, In, Key, Message, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError, To,
};
use funga_stroma_host::RateLimit;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status};
use module_tests::wasm;
use test_data_types::{DataRow, FamCmd, FamReply};
use test_ops_types::FamTestCmd;

#[test]
fn module_family_reads_do_not_leak_handles() {
    let rt = Runtime::stepped(320);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    for (k, d) in [
        ("atomic-ext/Ping@1", Dir::Call),
        ("atomic-ext/Slow@1", Dir::Call),
        ("crash-ext/Out@1", Dir::Call),
        ("crash-ext/RecordPut@1", Dir::Call),
        ("net/Send@1", Dir::Call),
        ("net/Recv@1", Dir::Subscribe),
    ] {
        host.grants().grant("ops-fam", k, d, None, "test");
    }

    struct FamCli;
    impl Plugin for FamCli {
        type Face = To<FamTestCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FamTestCmd>, SetupError> {
            Ok(s.import_message_from::<FamTestCmd>("ops-fam", ()))
        }
    }
    let (h_cli, fam_cmd) = rt.add(FamCli, ()).expect("FamCli");

    let ops_wasm = wasm("test-runtime-ops");
    let loaded = host.load(&ops_wasm, &eng, &arr, load_opts("ops-fam")).expect("load");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    let s0 = rt
        .block_on(fam_cmd.ask(FamTestCmd::SeedAndReadLoop { keys: 32, loops: 200 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(s0 > 0);
    let h_base = host.live_handle_count(&loaded.m);

    let s1 = rt
        .block_on(fam_cmd.ask(FamTestCmd::ReadLoopOnly {
            key: "k0005".into(),
            loops: 5_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(s1, 5_000 * 6);
    let s2 = rt
        .block_on(fam_cmd.ask(FamTestCmd::SeedAndReadLoop { keys: 32, loops: 3_000 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(s2 > 0);

    let h_after = host.live_handle_count(&loaded.m);
    assert_eq!(
        h_after, h_base,
        "8,000+ module FamilyRead calls must not leak host handles (before={h_base}, after={h_after})"
    );

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn bounded_family_range_and_len_cost_is_proportional_natively_and_in_module() {
    #[derive(Clone, Message)]
    #[message(name = "fam-prop/SeedRows@1", key = (), reply = ())]
    struct SeedRows {
        count: u64,
        body_len: usize,
    }

    struct RowOwnerPlugin;
    impl Plugin for RowOwnerPlugin {
        type Face = (FamilyRead<DataRow>, To<SeedRows>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let fam = s.family_slot::<DataRow>(());
            let seed = s.message::<SeedRows>(());
            s.actor(
                |m: In<SeedRows>, fam: FamilySlot<DataRow>| -> Reply<()> {
                    let body = "r".repeat(m.body_len);
                    for i in 0..m.count {
                        let _ = fam.put(
                            i,
                            DataRow {
                                seq: i,
                                body: format!("{i:05}:{body}"),
                            },
                        );
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok((fam.read_only(), seed))
        }
    }

    let rt = Runtime::stepped(5001);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_rows, (fam_r, seed_tx)) = rt.add(RowOwnerPlugin, "rows").expect("RowOwnerPlugin");

    rt.block_on(seed_tx.ask(SeedRows {
        count: 10_000,
        body_len: 32,
    }))
    .unwrap()
    .unwrap();
    let _ = rt.run_until_settled(2_000);

    // 1. Native FamilyRead checks.
    assert_eq!(rt.block_on(fam_r.len()).unwrap(), 10_000);
    assert_eq!(rt.block_on(fam_r.try_len()).unwrap().unwrap(), 10_000);
    let after12 = rt.block_on(fam_r.range_values_after(&4_999, 12)).unwrap();
    assert_eq!(after12.len(), 12);
    assert_eq!(
        after12.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
        (5_000..5_012).collect::<Vec<_>>()
    );
    let before12 = rt.block_on(fam_r.range_values_before(&5_012, 12)).unwrap();
    assert_eq!(
        before12.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
        (5_000..5_012).collect::<Vec<_>>()
    );
    let rev12 = rt.block_on(fam_r.range_values_rev(5_000..=5_011, 12)).unwrap();
    assert_eq!(
        rev12.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
        (5_000..=5_011).rev().collect::<Vec<_>>()
    );
    assert_eq!(rt.block_on(fam_r.range_values_after(&4_999, 0)).unwrap(), vec![]);

    // 2. Module reading 12 rows of the 10,000-member family in one host call with proportional bytes.
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let data_wasm = wasm("test-data-path");

    host.grants().grant("data-fam", "data/Row@1", Dir::Read, None, "test");
    let loaded = host
        .load(&data_wasm, &eng, &arr, load_opts("data-fam"))
        .expect("load data-fam");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct FamCli(String);
    impl Plugin for FamCli {
        type Face = To<FamCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FamCmd>, SetupError> {
            Ok(s.import_message_from::<FamCmd>(&self.0, ()))
        }
    }
    let (h_cli, cli) = rt.add(FamCli("data-fam".into()), "fam-cli").expect("FamCli");

    let b0 = loaded.m.boundary().bytes_out;
    let len_rep = rt.block_on(cli.ask(FamCmd::Len)).unwrap().unwrap().unwrap();
    let b1 = loaded.m.boundary().bytes_out;
    assert_eq!(len_rep, FamReply::Len(10_000));
    assert!(
        b1 - b0 < 256,
        "family_len must copy zero keys (bytes_out delta={})",
        b1 - b0
    );

    let one = rt.block_on(cli.ask(FamCmd::Get(7_777))).unwrap().unwrap().unwrap();
    assert!(matches!(one, FamReply::One(Some(ref r)) if r.seq == 7_777));

    let b2 = loaded.m.boundary().bytes_out;
    let rows_after = rt
        .block_on(cli.ask(FamCmd::RangeAfter {
            after: 4_999,
            limit: 12,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    let b3 = loaded.m.boundary().bytes_out;
    match rows_after {
        FamReply::Rows(rows) => {
            assert_eq!(rows.len(), 12);
            assert_eq!(
                rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                (5_000..5_012).collect::<Vec<_>>()
            );
        }
        other => panic!("expected Rows, got {other:?}"),
    }
    assert!(
        b3 - b2 < 4_096,
        "12-row range read should cost proportional to 12 rows (bytes_out={})",
        b3 - b2
    );

    let rows_before = rt
        .block_on(cli.ask(FamCmd::RangeBefore {
            before: 5_012,
            limit: 12,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        rows_before,
        FamReply::Rows(ref rs) if rs.iter().map(|(k, _)| *k).collect::<Vec<_>>() == (5_000..5_012).collect::<Vec<_>>()
    ));
    let rows_rev = rt
        .block_on(cli.ask(FamCmd::RangeRev {
            start: 5_000,
            end: 5_011,
            limit: 12,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        rows_rev,
        FamReply::Rows(ref rs) if rs.iter().map(|(k, _)| *k).collect::<Vec<_>>() == (5_000..=5_011).rev().collect::<Vec<_>>()
    ));

    // 3. Strict cap refuses unbounded 10,000-row read with OutOfMemory while allowing 12-row read.
    let base_used = loaded.m.account().total().max(0) as u64;
    host.grants()
        .grant("data-fam-tight", "data/Row@1", Dir::Read, None, "test");
    let tight = host
        .load(
            &data_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("data-fam-tight".into()),
                strict: Some(true),
                soft: Some(base_used.saturating_add(128 * 1024)),
                ..Default::default()
            },
        )
        .expect("load data-fam-tight");
    assert_eq!(
        step_until_status(&rt, &tight.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_tcli, tcli) = rt.add(FamCli("data-fam-tight".into()), "tcli").expect("TightCli");

    let ok12 = rt
        .block_on(tcli.ask(FamCmd::RangeAfter { after: 0, limit: 12 }))
        .unwrap()
        .unwrap();
    assert!(matches!(ok12, Ok(FamReply::Rows(ref rs)) if rs.len() == 12));

    let oom_all = rt
        .block_on(tcli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 9_999,
            limit: 10_000,
        }))
        .unwrap()
        .unwrap();
    assert!(
        matches!(oom_all, Err(CallError::OutOfMemory)),
        "reading 10,000 rows under tight cap should refuse with OutOfMemory, got {oom_all:?}"
    );

    host.unload_nowait(&tight.m);
    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_tcli);
    rt.remove(h_cli);
    rt.remove(h_rows);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn range_budget_is_enforced_before_allocation_with_bounded_peak() {
    #[derive(Clone, Message)]
    #[message(name = "fam-peak/Seed@1", key = (), reply = ())]
    struct PeakSeed;

    struct PeakOwner;
    impl Plugin for PeakOwner {
        type Face = To<PeakSeed>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<PeakSeed>, SetupError> {
            let fam = s.family_slot::<DataRow>(());
            let seed = s.message::<PeakSeed>(());
            s.actor(
                |_m: In<PeakSeed>, fam: FamilySlot<DataRow>| -> Reply<()> {
                    let body = "B".repeat(1024);
                    for i in 0u64..1_000 {
                        let _ = fam.put(
                            i,
                            DataRow {
                                seq: i,
                                body: body.clone(),
                            },
                        );
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok(seed)
        }
    }

    let rt = Runtime::stepped(5030);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_own, seed_tx) = rt.add(PeakOwner, "peak-own").expect("PeakOwner");
    rt.block_on(seed_tx.ask(PeakSeed)).unwrap().unwrap();

    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let data_wasm = wasm("test-data-path");

    host.grants().grant("peak-tight", "data/Row@1", Dir::Read, None, "test");
    let probe = host
        .load(&data_wasm, &eng, &arr, load_opts("peak-tight"))
        .expect("load peak-tight");
    assert_eq!(
        step_until_status(&rt, &probe.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let base_total = probe.m.account().total() as u64;
    host.unload_nowait(&probe.m);
    let _ = rt.run_until_settled(2_000);
    host.grants().grant("peak-tight", "data/Row@1", Dir::Read, None, "test");

    let headroom: u64 = 8 * 1024;
    let loaded = host
        .load(
            &data_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("peak-tight".into()),
                strict: Some(true),
                soft: Some(base_total + headroom),
                ..Default::default()
            },
        )
        .expect("load tight peak-tight");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct PeakCli;
    impl Plugin for PeakCli {
        type Face = To<FamCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FamCmd>, SetupError> {
            Ok(s.import_message_from::<FamCmd>("peak-tight", ()))
        }
    }
    let (h_cli, cli) = rt.add(PeakCli, "peak-cli").expect("PeakCli");

    let host_before = loaded.m.account().host();
    let peak_before = loaded.m.account().host_peak();
    let refused_before = loaded.m.account().refused();

    let res_fwd = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 999,
            limit: 1_000,
        }))
        .unwrap()
        .unwrap();
    assert!(
        matches!(res_fwd, Err(CallError::OutOfMemory)),
        "forward over-budget read must fail: {res_fwd:?}"
    );

    let res_rev = rt
        .block_on(cli.ask(FamCmd::RangeBefore {
            before: 1_000,
            limit: 1_000,
        }))
        .unwrap()
        .unwrap();
    assert!(
        matches!(res_rev, Err(CallError::OutOfMemory)),
        "reverse over-budget read must fail: {res_rev:?}"
    );

    let host_after = loaded.m.account().host();
    let peak_after = loaded.m.account().host_peak();
    let refused_after = loaded.m.account().refused();

    assert!(refused_after >= refused_before + 2, "both refusals must be recorded");
    assert_eq!(
        host_after, host_before,
        "temporary range allocations must release fully on refusal (before={host_before}, after={host_after})"
    );
    assert!(
        peak_after.saturating_sub(peak_before) <= headroom as i64 + 4096,
        "peak charged host memory should stay within budget headroom, delta={}",
        peak_after.saturating_sub(peak_before)
    );

    let ok2 = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 999,
            limit: 2,
        }))
        .unwrap()
        .unwrap()
        .expect("2-row range within budget must succeed");
    assert!(matches!(ok2, FamReply::Rows(ref v) if v.len() == 2));

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_own);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn sparse_per_key_grants_filter_beyond_window_and_enforce_rate_limits() {
    #[derive(Clone, Message)]
    #[message(name = "fam-sparse/Seed@1", key = (), reply = ())]
    struct SparseSeed;

    struct SparseOwner;
    impl Plugin for SparseOwner {
        type Face = To<SparseSeed>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SparseSeed>, SetupError> {
            let fam = s.family_slot::<DataRow>(());
            let seed = s.message::<SparseSeed>(());
            s.actor(
                |_m: In<SparseSeed>, fam: FamilySlot<DataRow>| -> Reply<()> {
                    let body = "K".repeat(256);
                    for i in 0u64..500 {
                        let _ = fam.put(
                            i,
                            DataRow {
                                seq: i,
                                body: body.clone(),
                            },
                        );
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok(seed)
        }
    }

    let rt = Runtime::stepped(5031);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_own, seed_tx) = rt.add(SparseOwner, "sparse-own").expect("SparseOwner");
    rt.block_on(seed_tx.ask(SparseSeed)).unwrap().unwrap();

    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let data_wasm = wasm("test-data-path");

    let grant_sparse = || {
        host.grants().grant_key_typed(
            "sparse-narrow",
            "data/Row@1",
            &350u64,
            Dir::Read,
            Some(RateLimit::per_sec(2)),
            "test",
        );
        host.grants()
            .grant_key_typed("sparse-narrow", "data/Row@1", &420u64, Dir::Read, None, "test");
    };
    grant_sparse();

    let probe = host
        .load(&data_wasm, &eng, &arr, load_opts("sparse-narrow"))
        .expect("probe sparse-narrow");
    assert_eq!(
        step_until_status(&rt, &probe.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let base_total = probe.m.account().total() as u64;
    host.unload_nowait(&probe.m);
    let _ = rt.run_until_settled(2_000);
    grant_sparse();

    let loaded = host
        .load(
            &data_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("sparse-narrow".into()),
                strict: Some(true),
                soft: Some(base_total + 8 * 1024),
                ..Default::default()
            },
        )
        .expect("load sparse-narrow");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct SparseCli;
    impl Plugin for SparseCli {
        type Face = To<FamCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FamCmd>, SetupError> {
            Ok(s.import_message_from::<FamCmd>("sparse-narrow", ()))
        }
    }
    let (h_cli, cli) = rt.add(SparseCli, "sparse-cli").expect("SparseCli");

    let r1 = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 499,
            limit: 1,
        }))
        .unwrap()
        .unwrap()
        .expect("sparse granted key 350 with limit=1 must succeed");
    match r1 {
        FamReply::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0, 350);
        }
        other => panic!("expected Rows([350]), got {other:?}"),
    }

    let r2 = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 499,
            limit: 2,
        }))
        .unwrap()
        .unwrap()
        .expect("sparse granted keys [350, 420] must succeed");
    match r2 {
        FamReply::Rows(rows) => {
            let ks: Vec<u64> = rows.into_iter().map(|(k, _)| k).collect();
            assert_eq!(ks, vec![350, 420]);
        }
        other => panic!("expected Rows([350, 420]), got {other:?}"),
    }

    let r3 = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 499,
            limit: 1,
        }))
        .unwrap()
        .unwrap();
    assert!(
        matches!(r3, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::RateLimited),
        "per-key range scan must enforce rate limit, got {r3:?}"
    );

    let r4 = rt
        .block_on(cli.ask(FamCmd::RangeBefore { before: 500, limit: 1 }))
        .unwrap()
        .unwrap()
        .expect("reverse query hitting unthrottled key 420 must succeed");
    match r4 {
        FamReply::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0, 420);
        }
        other => panic!("expected Rows([420]), got {other:?}"),
    }

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_own);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn module_range_read_enforces_actual_vec_capacity_bounds() {
    #[derive(Clone, Message)]
    #[message(name = "fam-cap/Seed@1", key = (), reply = ())]
    struct CapSeed;

    struct CapOwner;
    impl Plugin for CapOwner {
        type Face = To<CapSeed>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<CapSeed>, SetupError> {
            let fam = s.family_slot::<DataRow>(());
            let seed = s.message::<CapSeed>(());
            s.actor(
                |_m: In<CapSeed>, fam: FamilySlot<DataRow>| -> Reply<()> {
                    let body = "C".repeat(240);
                    for i in 0u64..40 {
                        let _ = fam.put(
                            i,
                            DataRow {
                                seq: i,
                                body: body.clone(),
                            },
                        );
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok(seed)
        }
    }

    let rt = Runtime::stepped(5042);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_own, seed_tx) = rt.add(CapOwner, "cap-own").expect("CapOwner");
    rt.block_on(seed_tx.ask(CapSeed)).unwrap().unwrap();

    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let data_wasm = wasm("test-data-path");
    host.grants().grant("cap-mod", "data/Row@1", Dir::Read, None, "test");

    let probe = host
        .load(&data_wasm, &eng, &arr, load_opts("cap-mod"))
        .expect("probe cap-mod");
    assert_eq!(
        step_until_status(&rt, &probe.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let base_total = probe.m.account().total() as u64;
    host.unload_nowait(&probe.m);
    let _ = rt.run_until_settled(2_000);
    host.grants().grant("cap-mod", "data/Row@1", Dir::Read, None, "test");

    let headroom: u64 = 7_500;
    let loaded = host
        .load(
            &data_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("cap-mod".into()),
                strict: Some(true),
                soft: Some(base_total + headroom),
                ..Default::default()
            },
        )
        .expect("load cap-mod");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct CapCli;
    impl Plugin for CapCli {
        type Face = To<FamCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FamCmd>, SetupError> {
            Ok(s.import_message_from::<FamCmd>("cap-mod", ()))
        }
    }
    let (h_cli, cli) = rt.add(CapCli, "cap-cli").expect("CapCli");

    let host_before = loaded.m.account().host();
    let fwd = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 39,
            limit: 20,
        }))
        .unwrap()
        .unwrap()
        .expect("20-row forward read should fit 7.5 KiB headroom");
    assert!(matches!(fwd, FamReply::Rows(ref v) if v.len() == 20));
    let peak_after_fwd = loaded.m.account().host_peak();
    assert!(
        peak_after_fwd >= host_before + 5_300,
        "host_peak should record actual output Vec capacity (before={host_before}, peak={peak_after_fwd})"
    );
    assert_eq!(
        loaded.m.account().host(),
        host_before,
        "temporary output Vec capacity must release after guest copy completes"
    );

    let over = rt
        .block_on(cli.ask(FamCmd::RangeAsc {
            start: 0,
            end: 39,
            limit: 28,
        }))
        .unwrap()
        .unwrap();
    assert!(
        matches!(over, Err(CallError::OutOfMemory)),
        "28-row read must refuse under strict 7.5 KiB headroom, got {over:?}"
    );
    assert!(
        loaded.m.account().host_peak() <= host_before + headroom as i64,
        "peak host bytes must never exceed strict headroom during refused read (before={host_before}, peak={}, headroom={headroom})",
        loaded.m.account().host_peak()
    );
    assert_eq!(
        loaded.m.account().host(),
        host_before,
        "all temporary capacities must release after refusal"
    );

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_own);
    rt.remove(h_core);
    rt.shutdown();
}
