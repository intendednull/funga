//! Compiled-module reuse (`Host::load_staged`), exporter-rebirth auto-rebinding, relative
//! own-kinds with instance-named imports, network frame classes, and lowest-path write checks.
use funga_stroma::{
    CallError, Codec, In, Key, Plugin, Read, RefusalReason, Runtime, Setup, SetupError, State, To, Watch, qualify_kind,
};
use funga_stroma_core::erased::Erased;
use funga_stroma_core::slot::Visibility;
use funga_stroma_core::system::System;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status, wait_real_status};
use module_tests::test_net::{FrameClass, LinkState, TestNetworkHub, TestNetworkPlugin};
use module_tests::wasm;
use std::sync::Arc;
use std::time::Duration;
use test_ops_types::{
    ExpBump, ExpCall, ExpEv, ExpState, ImpCmd, NetRecvLog, NetTestCmd, RelClientCmd, RelCount, RelInc,
};

fn grant_runtime_ops(h: &funga_stroma_host::module::Host, name: &str) {
    for (k, d) in [
        ("atomic-ext/Ping@1", Dir::Call),
        ("atomic-ext/Slow@1", Dir::Call),
        ("crash-ext/Out@1", Dir::Call),
        ("crash-ext/RecordPut@1", Dir::Call),
        ("net/Send@1", Dir::Call),
        ("net/Recv@1", Dir::Subscribe),
    ] {
        h.grants().grant(name, k, d, None, "test");
    }
}

#[test]
fn load_staged_reuses_compiled_module_across_instances_and_runtimes() {
    let bytes = wasm("test-runtime-ops");
    let eng = wt_engine(WtConfig::default()).expect("engine");
    assert_eq!(eng.compile_count(), 0);

    let staged = StagedModule::compile(&bytes, &eng).expect("StagedModule::compile");
    assert_eq!(eng.compile_count(), 1, "must compile exactly once");

    let rt1 = Runtime::builder().native_workers(2).module_workers(2).build();
    let rt2 = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_c1, c1) = rt1.add(CorePlugins::default(), ()).expect("c1");
    let (h_c2, c2) = rt2.add(CorePlugins::default(), ()).expect("c2");
    let host1 = c1.loader.as_ref().expect("l1").host.clone();
    let host2 = c2.loader.as_ref().expect("l2").host.clone();
    let arr1 = Arrangement::for_runtime(&rt1);
    let arr2 = Arrangement::for_runtime(&rt2);

    grant_runtime_ops(&host1, "s1");
    grant_runtime_ops(&host1, "s2");
    grant_runtime_ops(&host2, "s3");
    grant_runtime_ops(&host2, "s4");

    let l1 = host1.load_staged(&staged, &arr1, load_opts("s1")).expect("s1");
    let l2 = host1.load_staged(&staged, &arr1, load_opts("s2")).expect("s2");
    let staged_clone = staged.clone();
    let l3 = host2.load_staged(&staged_clone, &arr2, load_opts("s3")).expect("s3");
    let l4 = host2.load_staged(&staged_clone, &arr2, load_opts("s4")).expect("s4");

    assert_eq!(eng.compile_count(), 1, "load_staged must not recompile");
    assert_eq!(l1.compile_ms, 0.0);
    assert_eq!(l2.compile_ms, 0.0);
    assert_eq!(l3.compile_ms, 0.0);
    assert_eq!(l4.compile_ms, 0.0);

    for l in [&l1, &l2, &l3, &l4] {
        assert_eq!(
            wait_real_status(&l.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10)),
            ModStatus::Running
        );
    }

    struct RelPairCli {
        a: String,
        b: String,
    }
    impl Plugin for RelPairCli {
        type Face = (To<RelInc>, To<RelInc>, Read<RelCount>, Read<RelCount>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((
                s.import_message_from::<RelInc>(&self.a, ()),
                s.import_message_from::<RelInc>(&self.b, ()),
                s.import_state_from::<RelCount>(&self.a, ()),
                s.import_state_from::<RelCount>(&self.b, ()),
            ))
        }
    }

    let (h_p1, (s1_inc, s2_inc, s1_r, s2_r)) = rt1
        .add(
            RelPairCli {
                a: "s1".into(),
                b: "s2".into(),
            },
            (),
        )
        .expect("p1");
    let (h_p2, (s3_inc, s4_inc, s3_r, s4_r)) = rt2
        .add(
            RelPairCli {
                a: "s3".into(),
                b: "s4".into(),
            },
            (),
        )
        .expect("p2");

    assert_eq!(rt1.block_on(s1_inc.ask(RelInc(11))).unwrap().unwrap(), 11);
    assert_eq!(rt1.block_on(s2_inc.ask(RelInc(22))).unwrap().unwrap(), 22);
    assert_eq!(rt2.block_on(s3_inc.ask(RelInc(33))).unwrap().unwrap(), 33);
    assert_eq!(rt2.block_on(s4_inc.ask(RelInc(44))).unwrap().unwrap(), 44);
    assert_eq!(s1_r.get().unwrap(), Some(RelCount(11)));
    assert_eq!(s2_r.get().unwrap(), Some(RelCount(22)));
    assert_eq!(s3_r.get().unwrap(), Some(RelCount(33)));
    assert_eq!(s4_r.get().unwrap(), Some(RelCount(44)));

    // Unloading one instance leaves sibling instances untouched.
    let _ = host1.unload(&l1.m, Duration::from_secs(10));
    assert_eq!(rt1.block_on(s2_inc.ask(RelInc(5))).unwrap().unwrap(), 27);
    assert_eq!(rt2.block_on(s3_inc.ask(RelInc(7))).unwrap().unwrap(), 40);
    assert_eq!(eng.compile_count(), 1);

    let _ = host1.unload(&l2.m, Duration::from_secs(10));
    let _ = host2.unload(&l3.m, Duration::from_secs(10));
    let _ = host2.unload(&l4.m, Duration::from_secs(10));
    rt1.remove(h_p1);
    rt1.remove(h_c1);
    rt1.shutdown();
    rt2.remove(h_p2);
    rt2.remove(h_c2);
    rt2.shutdown();
}

#[test]
fn imports_follow_reborn_exporter_name_natively_and_in_module() {
    let rt = Runtime::stepped(350);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let v1_wasm = wasm("test-exporter-v1");
    let v2_wasm = wasm("test-exporter-v2");
    let imp_wasm = wasm("test-importer");

    host.grants()
        .grant("rebind-imp", "rebind-exp/Val@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rebind-exp/Call@1", Dir::Call, None, "test");
    host.grants()
        .grant("rebind-imp", "rebind-exp/Ev@1", Dir::Subscribe, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-a/RelCount@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-b/RelCount@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-a/RelInc@1", Dir::Call, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-b/RelInc@1", Dir::Call, None, "test");

    let exp1 = host
        .load(&v1_wasm, &eng, &arr, load_opts("rebind-exp"))
        .expect("load exp v1");
    assert_eq!(
        step_until_status(&rt, &exp1.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct NatImporter {
        watched: Arc<parking_lot::Mutex<Vec<(u32, u64)>>>,
        events: Arc<parking_lot::Mutex<Vec<String>>>,
    }
    struct NatImporterFace {
        exp_call: To<ExpCall>,
        exp_bump: To<ExpBump>,
        exp_read: Read<ExpState>,
        imp_cmd: To<ImpCmd>,
    }
    impl Plugin for NatImporter {
        type Face = NatImporterFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NatImporterFace, SetupError> {
            let exp_call = s.import_message::<ExpCall>(());
            let exp_bump = s.import_message::<ExpBump>(());
            let exp_read = s.import_state::<ExpState>(());
            let exp_ev = s.import_event::<ExpEv>(());
            let imp_cmd = s.import_message::<ImpCmd>(());

            let w = self.watched;
            s.actor(
                move |v: Watch<ExpState>| {
                    w.lock().push((v.ver, v.n));
                },
                exp_read,
            );
            let e = self.events;
            s.actor(
                move |ev: In<ExpEv>| {
                    e.lock().push(ev.into_inner().0);
                },
                exp_ev,
            );
            Ok(NatImporterFace {
                exp_call,
                exp_bump,
                exp_read,
                imp_cmd,
            })
        }
    }

    let nat_w = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let nat_e = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (h_nat, nat) = rt
        .add(
            NatImporter {
                watched: nat_w.clone(),
                events: nat_e.clone(),
            },
            (),
        )
        .expect("NatImporter");

    let imp = host
        .load(&imp_wasm, &eng, &arr, load_opts("rebind-imp"))
        .expect("load rebind-imp");
    assert_eq!(
        step_until_status(&rt, &imp.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);

    // Phase 1 (v1 live).
    assert_eq!(
        rt.block_on(nat.exp_call.ask(ExpCall("hi".into()))).unwrap().unwrap(),
        "v1:hi"
    );
    assert_eq!(
        rt.block_on(nat.imp_cmd.ask(ImpCmd::CallExp("hi".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "v1:hi"
    );
    assert_eq!(rt.block_on(nat.exp_bump.ask(ExpBump(5))).unwrap().unwrap(), 5);
    let _ = rt.run_until_settled(5_000);
    assert_eq!(nat.exp_read.get().unwrap(), Some(ExpState { ver: 1, n: 5 }));
    assert!(nat_w.lock().contains(&(1, 5)));
    assert!(nat_e.lock().contains(&"v1:5".to_string()));
    let sum1 = rt.block_on(nat.imp_cmd.ask(ImpCmd::Summary)).unwrap().unwrap().unwrap();
    assert!(sum1.contains("v1:5"), "summary: {sum1}");

    // Phase 2 (unload v1): calls fail cleanly with Gone.
    host.unload_nowait(&exp1.m);
    assert_eq!(
        step_until_status(&rt, &exp1.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    assert!(matches!(
        rt.block_on(nat.exp_call.ask(ExpCall("down".into()))).unwrap(),
        Err(CallError::Gone(_))
    ));
    assert!(matches!(
        rt.block_on(nat.imp_cmd.ask(ImpCmd::CallExp("down".into())))
            .unwrap()
            .unwrap(),
        Err(CallError::Gone(_))
    ));

    // Phase 3 (load v2 under the same name): native and module importers auto-rebind without restart.
    let exp2 = host
        .load(&v2_wasm, &eng, &arr, load_opts("rebind-exp"))
        .expect("load exp v2");
    assert_eq!(
        step_until_status(&rt, &exp2.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let _ = rt.run_until_settled(5_000);

    assert_eq!(
        rt.block_on(nat.exp_call.ask(ExpCall("back".into()))).unwrap().unwrap(),
        "v2:back"
    );
    assert_eq!(nat.exp_read.get().unwrap(), Some(ExpState { ver: 2, n: 0 }));
    assert_eq!(
        rt.block_on(nat.imp_cmd.ask(ImpCmd::CallExp("back".into())))
            .unwrap()
            .unwrap()
            .unwrap(),
        "v2:back"
    );
    assert_eq!(
        rt.block_on(nat.imp_cmd.ask(ImpCmd::ReadExp)).unwrap().unwrap().unwrap(),
        "v2:0"
    );

    assert_eq!(rt.block_on(nat.exp_bump.ask(ExpBump(9))).unwrap().unwrap(), 9);
    let _ = rt.run_until_settled(5_000);
    assert!(nat_w.lock().contains(&(2, 9)));
    assert!(nat_e.lock().contains(&"v2:9".to_string()));
    let sum2 = rt.block_on(nat.imp_cmd.ask(ImpCmd::Summary)).unwrap().unwrap().unwrap();
    assert!(
        sum2.contains("w=[") && sum2.contains("v2:9") && sum2.contains("e=[v1:5,v2:9]"),
        "summary: {sum2}"
    );

    host.unload_nowait(&imp.m);
    host.unload_nowait(&exp2.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_nat);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn relative_own_kinds_and_instance_named_imports_isolate_instances() {
    assert_eq!(qualify_kind("inst-a", "RelCount@1"), "inst-a/RelCount@1");
    assert_eq!(qualify_kind("inst-a", "$module/Val@1"), "inst-a/Val@1");
    assert_eq!(qualify_kind("inst-b", "old/Val@1"), "inst-b/Val@1");

    let rt = Runtime::stepped(360);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let guest_wasm = wasm("test-runtime-ops");
    let imp_wasm = wasm("test-importer");
    let staged = StagedModule::compile(&guest_wasm, &eng).expect("stage");

    grant_runtime_ops(&host, "rel-a");
    grant_runtime_ops(&host, "rel-b");
    host.grants()
        .grant("rebind-imp", "rebind-exp/Val@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rebind-exp/Call@1", Dir::Call, None, "test");
    host.grants()
        .grant("rebind-imp", "rebind-exp/Ev@1", Dir::Subscribe, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-a/RelCount@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-b/RelCount@1", Dir::Read, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-a/RelInc@1", Dir::Call, None, "test");
    host.grants()
        .grant("rebind-imp", "rel-b/RelInc@1", Dir::Call, None, "test");

    let la = host.load_staged(&staged, &arr, load_opts("rel-a")).expect("rel-a");
    let lb = host.load_staged(&staged, &arr, load_opts("rel-b")).expect("rel-b");
    let limp = host
        .load(&imp_wasm, &eng, &arr, load_opts("rebind-imp"))
        .expect("rebind-imp");
    for l in [&la, &lb, &limp] {
        assert_eq!(
            step_until_status(&rt, &l.m, |s| matches!(s, ModStatus::Running)),
            ModStatus::Running
        );
    }

    let a_slots = host.slots_of_module(&la.m);
    let b_slots = host.slots_of_module(&lb.m);
    assert!(a_slots.iter().any(|s| s.contains("rel-a/RelCount@1")), "{a_slots:?}");
    assert!(b_slots.iter().any(|s| s.contains("rel-b/RelCount@1")), "{b_slots:?}");

    struct NatRelCli;
    impl Plugin for NatRelCli {
        type Face = (To<RelClientCmd>, Read<RelCount>, Read<RelCount>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((
                s.import_message::<RelClientCmd>(()),
                s.import_state_from::<RelCount>("rel-a", ()),
                s.import_state_from::<RelCount>("rel-b", ()),
            ))
        }
    }
    let (h_cli, (rel_cmd, nat_a, nat_b)) = rt.add(NatRelCli, ()).expect("NatRelCli");

    let (a1, b1) = rt
        .block_on(rel_cmd.ask(RelClientCmd::BumpBoth(3)))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((a1, b1), (3, 30));
    let (a2, b2) = rt
        .block_on(rel_cmd.ask(RelClientCmd::ReadBoth))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((a2, b2), (3, 30));
    assert_eq!(nat_a.get().unwrap(), Some(RelCount(3)));
    assert_eq!(nat_b.get().unwrap(), Some(RelCount(30)));

    host.unload_nowait(&limp.m);
    host.unload_nowait(&la.m);
    host.unload_nowait(&lb.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn network_frame_classes_drop_disposable_and_track_link_state() {
    let hub = TestNetworkHub::new();

    let rt_a = Runtime::stepped(330);
    let rt_b = Runtime::stepped(331);
    let (hc_a, c_a) = rt_a.add(CorePlugins::default(), ()).expect("c_a");
    let (hc_b, c_b) = rt_b.add(CorePlugins::default(), ()).expect("c_b");
    let (hn_a, _nf_a) = rt_a
        .add(
            TestNetworkPlugin {
                endpoint: "peer-a".into(),
                hub: hub.clone(),
            },
            (),
        )
        .expect("net_a");
    let (hn_b, _nf_b) = rt_b
        .add(
            TestNetworkPlugin {
                endpoint: "peer-b".into(),
                hub: hub.clone(),
            },
            (),
        )
        .expect("net_b");

    let host_a = c_a.loader.as_ref().expect("la").host.clone();
    let host_b = c_b.loader.as_ref().expect("lb").host.clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("eng");
    let bytes = wasm("test-runtime-ops");
    let staged = StagedModule::compile(&bytes, &eng).expect("stage");

    grant_runtime_ops(&host_a, "peer-a");
    grant_runtime_ops(&host_b, "peer-b");

    struct NetCli {
        name: String,
    }
    impl Plugin for NetCli {
        type Face = (To<NetTestCmd>, Read<NetRecvLog>, Read<LinkState>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((
                s.import_message_from::<NetTestCmd>(&self.name, ()),
                s.import_state_from::<NetRecvLog>(&self.name, ()),
                s.import_state::<LinkState>(()),
            ))
        }
    }

    let (hp_a, (cmd_a, _log_a, link_a)) = rt_a.add(NetCli { name: "peer-a".into() }, ()).expect("cli_a");
    let (hp_b, (_cmd_b, log_b, _link_b)) = rt_b.add(NetCli { name: "peer-b".into() }, ()).expect("cli_b");

    let la = host_a
        .load_staged(&staged, &Arrangement::for_runtime(&rt_a), load_opts("peer-a"))
        .expect("load peer-a");
    let lb = host_b
        .load_staged(&staged, &Arrangement::for_runtime(&rt_b), load_opts("peer-b"))
        .expect("load peer-b");
    assert_eq!(
        step_until_status(&rt_a, &la.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    assert_eq!(
        step_until_status(&rt_b, &lb.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    for (tag, payload) in [
        (0u8, b"durable-1".to_vec()),
        (1u8, b"disposable-1".to_vec()),
        (2u8, b"bulk-1".to_vec()),
    ] {
        rt_a.block_on(cmd_a.ask(NetTestCmd {
            to: "peer-b".into(),
            class_tag: tag,
            payload,
        }))
        .unwrap()
        .unwrap();
    }
    let _ = rt_a.run_until_settled(2_000);

    assert_eq!(hub.count_by_class(FrameClass::Durable), 1);
    assert_eq!(hub.count_by_class(FrameClass::Disposable), 1);
    assert_eq!(hub.count_by_class(FrameClass::Bulk), 1);

    let dropped = hub.drop_disposable();
    assert_eq!(dropped.len(), 1);
    assert_eq!(hub.count_by_class(FrameClass::Disposable), 0);
    assert_eq!(hub.count_by_class(FrameClass::Durable), 1);
    assert_eq!(hub.count_by_class(FrameClass::Bulk), 1);

    let delivered = hub.deliver_all().expect("deliver_all");
    assert_eq!(delivered.len(), 2);
    let _ = rt_b.run_until_settled(2_000);

    let rec = log_b.get().unwrap().expect("NetRecvLog");
    assert_eq!(
        rec.frames,
        vec![
            ("peer-a".into(), 0, b"durable-1".to_vec()),
            ("peer-a".into(), 2, b"bulk-1".to_vec()),
        ]
    );

    assert_eq!(
        link_a.get().unwrap(),
        Some(LinkState {
            connected: true,
            epoch: 1
        })
    );
    hub.disconnect("peer-a");
    let _ = rt_a.run_until_settled(1_000);
    assert_eq!(
        link_a.get().unwrap(),
        Some(LinkState {
            connected: false,
            epoch: 2
        })
    );
    hub.reconnect("peer-a");
    let _ = rt_a.run_until_settled(1_000);
    assert_eq!(
        link_a.get().unwrap(),
        Some(LinkState {
            connected: true,
            epoch: 3
        })
    );

    host_a.unload_nowait(&la.m);
    host_b.unload_nowait(&lb.m);
    let _ = rt_a.run_until_settled(2_000);
    let _ = rt_b.run_until_settled(2_000);
    rt_a.remove(hp_a);
    rt_a.remove(hn_a);
    rt_a.remove(hc_a);
    rt_a.shutdown();
    rt_b.remove(hp_b);
    rt_b.remove(hn_b);
    rt_b.remove(hc_b);
    rt_b.shutdown();
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "low-chk/Owned@1", key = ())]
struct LowOwned(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "low-chk/Unclaimed@1", key = ())]
struct LowUnclaimed(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "low-chk/Priv@1", key = ())]
struct LowPriv(u64);

#[test]
fn lowest_path_write_checks_refuse_unauthorized_and_producerless_writes() {
    let (rt_core, _exec) = funga_stroma_core::rt_test::test_rt(340);
    let sys = System::new(rt_core);

    // 1. Owned typed slot (claimed by actor 101).
    let owned_core = sys
        .declare_state_core::<LowOwned>(sys.root, Visibility::Exported, &[], ())
        .expect("declare owned");
    let owned_ref = sys.state_in::<LowOwned>(sys.root, Visibility::Exported, ());
    let out_a = sys.produce_state(&owned_ref, 101).expect("claim 101");
    {
        let _ag = funga_stroma_core::seam::enter_actor(101);
        out_a.publish(LowOwned(10));
    }

    // 2. Producerless slot seeded during setup, now outside setup.
    let unclaimed_core = sys
        .declare_state_core::<LowUnclaimed>(sys.root, Visibility::Exported, &[], ())
        .expect("declare unclaimed");
    {
        let _ssg = funga_stroma_core::seam::enter_setup_scope(sys.root);
        let Some(Erased::State(es)) = sys.erased(&unclaimed_core) else {
            panic!("missing erased state");
        };
        assert!(es.init_once(&LowUnclaimed(5).to_bytes()).is_ok());
    }

    // 3. Raw-bytes slot claimed by actor 202.
    let (dyn_core, _) = sys
        .dyn_slot_ext(
            "low-chk/Dyn@1",
            "state",
            &[],
            sys.root,
            Visibility::Exported,
            false,
            false,
        )
        .expect("dyn slot");
    *dyn_core.producer.lock() = Some(202);
    {
        let _ag = funga_stroma_core::seam::enter_actor(202);
        let Some(Erased::State(ds)) = sys.erased(&dyn_core) else {
            panic!("missing dyn erased");
        };
        assert!(ds.publish(&7u64.to_bytes(), None).is_ok());
    }

    // 4. Managed family owned by a registered writer actor.
    let fam_actor = sys.new_actor("fam-writer", sys.root).id;
    let fam = sys.family_scoped("low-chk/Fam@1", &[funga_stroma_core::system::MANAGED_FAMILY_NS_TAG]);
    assert!(sys.claim_family_owner(&fam, sys.root).is_ok());
    assert!(sys.claim_family_writer(&fam, fam_actor).is_ok());
    assert!(
        sys.family_put_raw(&fam, fam_actor, b"k1".to_vec(), &1u64.to_bytes())
            .is_ok()
    );

    // Every write route must refuse both external callers (0) and wrong actors (999).
    for rogue_actor in [0u64, 999u64] {
        let _ag = funga_stroma_core::seam::enter_actor(rogue_actor);

        let Some(Erased::State(owned_es)) = sys.erased(&owned_core) else {
            panic!("owned erased");
        };
        assert!(owned_es.publish(&LowOwned(666).to_bytes(), None).is_err());
        assert!(owned_es.publish_if_changed(&LowOwned(666).to_bytes(), None).is_err());
        assert!(owned_es.publish_quiet(&LowOwned(666).to_bytes(), None).is_err());
        assert!(owned_es.init_once(&LowOwned(666).to_bytes()).is_err());
        assert!(
            owned_es
                .publish_quiet_committed(&LowOwned(666).to_bytes(), None)
                .is_err()
        );

        let Some(Erased::State(uncl_es)) = sys.erased(&unclaimed_core) else {
            panic!("unclaimed erased");
        };
        assert!(uncl_es.publish(&LowUnclaimed(666).to_bytes(), None).is_err());
        assert!(uncl_es.publish_if_changed(&LowUnclaimed(666).to_bytes(), None).is_err());
        assert!(uncl_es.publish_quiet(&LowUnclaimed(666).to_bytes(), None).is_err());
        assert!(uncl_es.init_once(&LowUnclaimed(666).to_bytes()).is_err());
        assert!(
            uncl_es
                .publish_quiet_committed(&LowUnclaimed(666).to_bytes(), None)
                .is_err()
        );

        let Some(Erased::State(dyn_es)) = sys.erased(&dyn_core) else {
            panic!("dyn erased");
        };
        assert!(dyn_es.publish(&666u64.to_bytes(), None).is_err());
        assert!(dyn_es.publish_if_changed(&666u64.to_bytes(), None).is_err());
        assert!(dyn_es.publish_quiet(&666u64.to_bytes(), None).is_err());
        assert!(dyn_es.init_once(&666u64.to_bytes()).is_err());
        assert!(dyn_es.publish_quiet_committed(&666u64.to_bytes(), None).is_err());

        let checked_owned = funga_stroma_host::native::state(&sys, "low-chk/Owned@1", &[]).expect("checked owned");
        assert!(checked_owned.publish(&LowOwned(666).to_bytes(), None).is_err());
        assert!(
            checked_owned
                .publish_if_changed(&LowOwned(666).to_bytes(), None)
                .is_err()
        );
        assert!(checked_owned.publish_quiet(&LowOwned(666).to_bytes(), None).is_err());
        assert!(checked_owned.init_once(&LowOwned(666).to_bytes()).is_err());
        assert!(
            checked_owned
                .publish_quiet_committed(&LowOwned(666).to_bytes(), None)
                .is_err()
        );

        let checked_uncl = funga_stroma_host::native::state(&sys, "low-chk/Unclaimed@1", &[]).expect("checked uncl");
        assert!(checked_uncl.publish(&LowUnclaimed(666).to_bytes(), None).is_err());
        assert!(
            checked_uncl
                .publish_quiet_committed(&LowUnclaimed(666).to_bytes(), None)
                .is_err()
        );

        assert!(matches!(
            sys.family_put_raw(&fam, rogue_actor, b"k1".to_vec(), &666u64.to_bytes()),
            Err(CallError::Refused(r)) if r.reason == RefusalReason::NotOwner
        ));
        assert!(matches!(
            sys.family_remove_raw(&fam, rogue_actor, b"k1"),
            Err(CallError::Refused(r)) if r.reason == RefusalReason::NotOwner
        ));
    }

    assert_eq!(owned_ref.read(|v| v.clone()).unwrap(), Some(LowOwned(10)));
    let Some(Erased::State(uncl_es)) = sys.erased(&unclaimed_core) else {
        panic!("missing unclaimed erased");
    };
    assert_eq!(
        LowUnclaimed::from_bytes(&uncl_es.latest().unwrap().1).unwrap(),
        LowUnclaimed(5)
    );
    let Some(Erased::State(dyn_es)) = sys.erased(&dyn_core) else {
        panic!("missing dyn erased");
    };
    assert_eq!(u64::from_bytes(&dyn_es.latest().unwrap().1).unwrap(), 7);
    assert!(sys.family_lookup_core_at(&fam, b"k1").is_some());

    // Native import of another plugin's private slot stays isolated.
    let rt = Runtime::stepped(341);
    struct PrivOwner;
    impl Plugin for PrivOwner {
        type Face = Read<LowPriv>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Read<LowPriv>, SetupError> {
            let p = s.private_state_with((), LowPriv(42));
            Ok(p.read_only())
        }
    }
    struct PrivProbe;
    impl Plugin for PrivProbe {
        type Face = Read<LowPriv>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Read<LowPriv>, SetupError> {
            Ok(s.import_state::<LowPriv>(()))
        }
    }
    let (h1, priv_owner_r) = rt.add(PrivOwner, ()).expect("PrivOwner");
    let (h2, probe_r) = rt.add(PrivProbe, ()).expect("PrivProbe");
    assert_eq!(priv_owner_r.get().unwrap(), Some(LowPriv(42)));
    assert_eq!(probe_r.get().unwrap(), None);
    rt.remove(h2);
    rt.remove(h1);
    rt.shutdown();
}
