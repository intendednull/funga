//! Optional exports, bind-time kind shape fingerprint checks in all four directions,
//! mixed event+message handler groups, and module group-scoped `Local` lifecycle.
use funga_stroma::{CallError, Emit, In, Key, Plugin, Read, RefusalReason, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status};
use module_tests::wasm;
use test_data_types::{
    GroupMixEv, GroupMixLog, GroupMixMsg, HydrateCmd, HydrateEv, HydrateState, MixedGroupPlugin, OptExtraCmd,
    OptExtraState, OptStatusCmd, ReadHydratedCmd, ShapeBadMsg, ShapeBadState, ShapeGoodMsg, ShapeGoodState,
};

#[test]
fn optional_exports_start_ungranted_refuse_forced_open_and_serve_when_granted() {
    let opt_wasm = wasm("test-optional-export");

    // Part A: ungranted -> starts cleanly, optional exports stay None, forced raw open refused.
    {
        let rt = Runtime::stepped(5011);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        let loaded = host
            .load(&opt_wasm, &eng, &arr, load_opts("opt-none"))
            .expect("module with ungranted optional exports should load cleanly");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        struct OptCli;
        impl Plugin for OptCli {
            type Face = To<OptStatusCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<To<OptStatusCmd>, SetupError> {
                Ok(s.import_message_from::<OptStatusCmd>("opt-none", ()))
            }
        }
        let (h_cli, cli) = rt.add(OptCli, "opt-cli").expect("OptCli");
        let rep = rt
            .block_on(cli.ask(OptStatusCmd {
                force_open_ungranted: true,
            }))
            .unwrap()
            .unwrap();
        assert!(!rep.extra_state_granted);
        assert!(!rep.extra_cmd_granted);
        assert!(
            matches!(
                rep.forced_err,
                Some(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            ),
            "forcing non-optional open of ungranted optional export must fail with Refused(NotOwner), got {:?}",
            rep.forced_err
        );

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Part B: granted -> optional exports are created and served.
    {
        let rt = Runtime::stepped(5012);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("opt-yes", "opt-exp/ExtraState@1", Dir::Publish, None, "test");
        host.grants()
            .grant("opt-yes", "opt-exp/ExtraCmd@1", Dir::Serve, None, "test");

        let loaded = host
            .load(&opt_wasm, &eng, &arr, load_opts("opt-yes"))
            .expect("load opt-yes");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        struct GrantedCli;
        impl Plugin for GrantedCli {
            type Face = (To<OptStatusCmd>, Read<OptExtraState>, To<OptExtraCmd>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message_from::<OptStatusCmd>("opt-yes", ()),
                    s.import_state::<OptExtraState>(()),
                    s.import_message::<OptExtraCmd>(()),
                ))
            }
        }
        let (h_cli, (status_tx, extra_st, extra_cmd)) = rt.add(GrantedCli, "g-cli").expect("GrantedCli");
        let rep = rt
            .block_on(status_tx.ask(OptStatusCmd {
                force_open_ungranted: false,
            }))
            .unwrap()
            .unwrap();
        assert!(rep.extra_state_granted);
        assert!(rep.extra_cmd_granted);
        assert_eq!(
            extra_st.get().unwrap(),
            Some(OptExtraState {
                tag: "optional-live".into(),
            })
        );
        assert_eq!(
            rt.block_on(extra_cmd.ask(OptExtraCmd("hello".into())))
                .unwrap()
                .unwrap(),
            "opt-ok:hello"
        );

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_core);
        rt.shutdown();
    }
}

#[test]
fn kind_shape_fingerprint_mismatch_is_refused_in_all_four_directions() {
    assert_ne!(<ShapeGoodMsg as funga_stroma::Kind>::KIND_FP, 0);
    assert_ne!(<ShapeBadMsg as funga_stroma::Kind>::KIND_FP, 0);
    assert_ne!(
        <ShapeGoodMsg as funga_stroma::Kind>::KIND_FP,
        <ShapeBadMsg as funga_stroma::Kind>::KIND_FP
    );
    assert_ne!(
        <ShapeGoodState as funga_stroma::Kind>::KIND_FP,
        <ShapeBadState as funga_stroma::Kind>::KIND_FP
    );

    let bad_imp_wasm = wasm("test-shape-bad-importer");
    let bad_exp_wasm = wasm("test-shape-bad-exporter");
    let good_wasm = wasm("test-data-path");

    let shared_eng = wt_engine(WtConfig::deterministic()).expect("shared deterministic engine");
    let staged_bad_imp = StagedModule::compile(&bad_imp_wasm, &shared_eng).expect("stage bad-imp");
    let staged_bad_exp = StagedModule::compile(&bad_exp_wasm, &shared_eng).expect("stage bad-exp");
    let staged_good = StagedModule::compile(&good_wasm, &shared_eng).expect("stage good");

    let assert_fp_err = |label: &str, msg: &str| {
        let lower = msg.to_lowercase();
        assert!(
            msg.contains("shape-fp/SharedMsg@1") || msg.contains("shape-fp/SharedState@1"),
            "[{label}] error should name the mismatched kind, got: {msg}"
        );
        assert!(
            lower.contains("version") || lower.contains("@2") || lower.contains("bump"),
            "[{label}] error should instruct caller to change the kind version, got: {msg}"
        );
    };

    // Direction 1: native exports Good -> module tries to import Bad -> refused at bind.
    {
        struct NativeGoodExp;
        impl Plugin for NativeGoodExp {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                let msg = s.message::<ShapeGoodMsg>(());
                let st = s.state_with((), ShapeGoodState { x: 1, y: "ok".into() });
                s.actor(|m: In<ShapeGoodMsg>| -> Reply<u64> { Reply(m.a) }, msg);
                s.export("shape-fp/SharedMsg@1", msg);
                s.export("shape-fp/SharedState@1", st);
                Ok(())
            }
        }
        let rt = Runtime::stepped(5014);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let (h_exp, ()) = rt.add(NativeGoodExp, "nat-exp").expect("NativeGoodExp");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("bad-imp", "shape-fp/SharedMsg@1", Dir::Call, None, "test");
        host.grants()
            .grant("bad-imp", "shape-fp/SharedState@1", Dir::Read, None, "test");

        let err = host
            .load(&bad_imp_wasm, &shared_eng, &arr, load_opts("bad-imp"))
            .err()
            .expect("native->module mismatched shape must be refused at bind");
        assert_fp_err("native->module", &err);
        rt.remove(h_exp);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Direction 2: module exports Bad -> native tries to import Good -> refused at bind.
    {
        struct NativeGoodImp;
        impl Plugin for NativeGoodImp {
            type Face = (To<ShapeGoodMsg>, Read<ShapeGoodState>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message::<ShapeGoodMsg>(()),
                    s.import_state::<ShapeGoodState>(()),
                ))
            }
        }
        let rt = Runtime::stepped(5015);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("bad-exp", "shape-fp/SharedMsg@1", Dir::Serve, None, "test");
        host.grants()
            .grant("bad-exp", "shape-fp/SharedState@1", Dir::Publish, None, "test");

        let loaded = host
            .load_staged(&staged_bad_exp, &arr, load_opts("bad-exp"))
            .expect("load bad-exp");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        let err = rt
            .add(NativeGoodImp, "nat-imp")
            .err()
            .expect("module->native mismatched shape must be refused at bind");
        assert_fp_err("module->native", &err.to_string());

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Direction 3: module A exports Good -> module B tries to import Bad -> refused at bind.
    {
        let rt = Runtime::stepped(5016);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("mod-good", "shape-fp/SharedMsg@1", Dir::Serve, None, "test");
        host.grants()
            .grant("mod-good", "shape-fp/SharedState@1", Dir::Publish, None, "test");
        host.grants()
            .grant("mod-bad-imp", "shape-fp/SharedMsg@1", Dir::Call, None, "test");
        host.grants()
            .grant("mod-bad-imp", "shape-fp/SharedState@1", Dir::Read, None, "test");

        let mod_good = host
            .load_staged(&staged_good, &arr, load_opts("mod-good"))
            .expect("load mod-good");
        assert_eq!(
            step_until_status(&rt, &mod_good.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        let err = host
            .load_staged(&staged_bad_imp, &arr, load_opts("mod-bad-imp"))
            .err()
            .expect("module->module exp-then-imp mismatched shape must be refused at bind");
        assert_fp_err("module->module", &err);

        host.unload_nowait(&mod_good.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Direction 4: module B (bad importer) loads first -> module A tries to export Good -> refused.
    {
        let rt = Runtime::stepped(5017);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("mod-bad-first", "shape-fp/SharedMsg@1", Dir::Call, None, "test");
        host.grants()
            .grant("mod-bad-first", "shape-fp/SharedState@1", Dir::Read, None, "test");
        host.grants()
            .grant("mod-good-second", "shape-fp/SharedMsg@1", Dir::Serve, None, "test");
        host.grants()
            .grant("mod-good-second", "shape-fp/SharedState@1", Dir::Publish, None, "test");

        let mod_bad = host
            .load_staged(&staged_bad_imp, &arr, load_opts("mod-bad-first"))
            .expect("load mod-bad-first");
        assert_eq!(
            step_until_status(&rt, &mod_bad.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        let err = host
            .load_staged(&staged_good, &arr, load_opts("mod-good-second"))
            .err()
            .expect("module->module imp-then-exp mismatched shape must be refused at bind");
        assert_fp_err("module->module reverse", &err);

        host.unload_nowait(&mod_bad.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Positive check: native <-> module with matching shapes binds and runs cleanly.
    {
        struct GoodCli;
        impl Plugin for GoodCli {
            type Face = (To<ShapeGoodMsg>, Read<ShapeGoodState>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message::<ShapeGoodMsg>(()),
                    s.import_state::<ShapeGoodState>(()),
                ))
            }
        }
        let rt = Runtime::stepped(5018);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let arr = Arrangement::for_runtime(&rt);

        host.grants()
            .grant("mod-good-ok", "shape-fp/SharedMsg@1", Dir::Serve, None, "test");
        host.grants()
            .grant("mod-good-ok", "shape-fp/SharedState@1", Dir::Publish, None, "test");
        let loaded = host
            .load_staged(&staged_good, &arr, load_opts("mod-good-ok"))
            .expect("load mod-good-ok");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
        let (h_cli, (msg_tx, st_r)) = rt.add(GoodCli, "good-cli").expect("matching shapes must bind");
        assert_eq!(
            rt.block_on(msg_tx.ask(ShapeGoodMsg { a: 10, b: "abc".into() }))
                .unwrap()
                .unwrap(),
            13
        );
        assert_eq!(
            st_r.get().unwrap(),
            Some(ShapeGoodState {
                x: 42,
                y: "good".into()
            })
        );

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_core);
        rt.shutdown();
    }
}

#[test]
fn handler_group_events_and_messages_run_in_arrival_order_native_and_module() {
    struct EvSrcPlugin;
    impl Plugin for EvSrcPlugin {
        type Face = Emit<GroupMixEv>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Emit<GroupMixEv>, SetupError> {
            let ev = s.event::<GroupMixEv>(());
            s.export("grp-mix/Ev@1", ev);
            Ok(ev)
        }
    }

    // Native handler group accepting both messages and events in single arrival order.
    {
        let rt = Runtime::stepped(5009);
        let (h_ev, ev_tx) = rt.add(EvSrcPlugin, "ev").expect("EvSrcPlugin");
        let (h_g, gf) = rt
            .add(MixedGroupPlugin { ev: ev_tx.read_only() }, "grp")
            .expect("MixedGroupPlugin");
        let _ = rt.run_until_settled(2_000);

        gf.msg.try_send(GroupMixMsg { seq: 1 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 2 }).unwrap();
        gf.msg.try_send(GroupMixMsg { seq: 3 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 4 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 5 }).unwrap();
        gf.msg.try_send(GroupMixMsg { seq: 6 }).unwrap();
        let _ = rt.run_until_settled(5_000);

        let log = gf.log.get().unwrap().unwrap();
        assert_eq!(log.entries, vec!["msg:1", "ev:2", "msg:3", "ev:4", "ev:5", "msg:6"]);
        rt.remove(h_g);
        rt.remove(h_ev);
        rt.shutdown();
    }

    // Module handler group accepting both messages and events in single arrival order.
    {
        let rt = Runtime::stepped(5010);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let (h_ev, ev_tx) = rt.add(EvSrcPlugin, "ev").expect("EvSrcPlugin");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);
        let data_wasm = wasm("test-data-path");

        host.grants()
            .grant("mix-mod", "grp-mix/Ev@1", Dir::Subscribe, None, "test");
        let loaded = host
            .load(&data_wasm, &eng, &arr, load_opts("mix-mod"))
            .expect("load mix-mod");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
        let _ = rt.run_until_settled(2_000);

        struct MixCli;
        impl Plugin for MixCli {
            type Face = (To<GroupMixMsg>, Read<GroupMixLog>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message_from::<GroupMixMsg>("mix-mod", ()),
                    s.import_state_from::<GroupMixLog>("mix-mod", ()),
                ))
            }
        }
        let (h_cli, (msg_tx, log_r)) = rt.add(MixCli, "mix-cli").expect("MixCli");

        msg_tx.try_send(GroupMixMsg { seq: 1 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 2 }).unwrap();
        msg_tx.try_send(GroupMixMsg { seq: 3 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 4 }).unwrap();
        ev_tx.emit(GroupMixEv { seq: 5 }).unwrap();
        msg_tx.try_send(GroupMixMsg { seq: 6 }).unwrap();
        let _ = rt.run_until_settled(5_000);

        let log = log_r.get().unwrap().unwrap();
        assert_eq!(log.entries, vec!["msg:1", "ev:2", "msg:3", "ev:4", "ev:5", "msg:6"]);

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_ev);
        rt.remove(h_core);
        rt.shutdown();
    }
}

#[test]
fn module_group_scoped_local_resets_on_restart_and_per_handler_local_is_rejected() {
    struct HydEvSrc;
    impl Plugin for HydEvSrc {
        type Face = Emit<HydrateEv>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Emit<HydrateEv>, SetupError> {
            let ev = s.event::<HydrateEv>(());
            s.export("hyd/Ev@1", ev);
            Ok(ev)
        }
    }

    // Module group-scoped Local is shared across handlers and resets on restart while host state survives.
    {
        let rt = Runtime::stepped(5024);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let (h_ev, ev_tx) = rt.add(HydEvSrc, "hev").expect("HydEvSrc");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);
        let data_wasm = wasm("test-data-path");

        host.grants().grant("hyd-mod", "hyd/Ev@1", Dir::Subscribe, None, "test");
        let loaded = host
            .load(&data_wasm, &eng, &arr, load_opts("hyd-mod"))
            .expect("load hyd-mod");
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );

        struct HydCli;
        impl Plugin for HydCli {
            type Face = (To<HydrateCmd>, To<ReadHydratedCmd>, Read<HydrateState>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok((
                    s.import_message_from::<HydrateCmd>("hyd-mod", ()),
                    s.import_message_from::<ReadHydratedCmd>("hyd-mod", ()),
                    s.import_state_from::<HydrateState>("hyd-mod", ()),
                ))
            }
        }
        let (h_cli, (hyd_tx, rd_tx, st_r)) = rt.add(HydCli, "h-cli").expect("HydCli");

        assert_eq!(
            rt.block_on(rd_tx.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (false, "".into(), 1)
        );
        assert_eq!(
            rt.block_on(hyd_tx.ask(HydrateCmd("mod-hydrated".into())))
                .unwrap()
                .unwrap(),
            (false, "mod-hydrated".into())
        );
        assert_eq!(
            rt.block_on(rd_tx.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (true, "mod-hydrated".into(), 3)
        );
        ev_tx.emit(HydrateEv("mod-ev".into())).unwrap();
        let _ = rt.run_until_settled(5_000);
        assert_eq!(
            rt.block_on(rd_tx.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (true, "mod-ev".into(), 5)
        );

        host.restart(&loaded.m, "reset-local");
        let _ = rt.run_until_settled(5_000);
        assert_eq!(
            step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
        assert_eq!(st_r.get().unwrap().unwrap().persisted_writes, 1);
        assert_eq!(
            rt.block_on(rd_tx.ask(ReadHydratedCmd)).unwrap().unwrap(),
            (false, "".into(), 1),
            "module group-scoped Local must reset on restart while host state survives"
        );

        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_cli);
        rt.remove(h_ev);
        rt.remove(h_core);
        rt.shutdown();
    }

    // Per-handler Local on a group handler fails module setup with an instructional error.
    {
        let rt = Runtime::stepped(5025);
        let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
        let arr = Arrangement::for_runtime(&rt);
        let bad_loc_wasm = wasm("test-group-local-bad");
        let loaded = host
            .load(&bad_loc_wasm, &eng, &arr, load_opts("loc-bad"))
            .expect("load loc-bad");
        let st = step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Failed(_)));
        match st {
            ModStatus::Failed(ref why) => {
                assert!(
                    why.contains("local_default") || why.contains("local_with"),
                    "per-handler Local SetupError should instruct author to declare it on group: {why}"
                );
            }
            other => panic!("per-handler Local on group must fail setup, got {other:?}"),
        }
        host.unload_nowait(&loaded.m);
        let _ = rt.run_until_settled(2_000);
        rt.remove(h_core);
        rt.shutdown();
    }
}
