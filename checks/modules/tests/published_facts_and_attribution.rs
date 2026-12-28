//! Published facts counter-coverage verification via a blind WebAssembly diagnostic module,
//! slow-provider vs victim attribution, `WallClockHandle` post-event diagnosis, and
//! reader-attributed decode and shape-mismatch failures.

use funga_stroma::facts::{
    ActorFactsEntry, ActorFactsState, ClockFacts, HealthPing, HealthState, LogDropCounts, LogEntry, LogHistory,
    ModuleFacts, ModuleFactsReq, ModuleFactsState, NowReq, PermissionRefusalEntry, SlotFactsEntry, SlotFactsReq,
    SlotFactsState, SupervisionCmd, SupervisionState, TimeReq, WallNowReq,
};
use funga_stroma::{
    CallError, In, Key, Message, Overload, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError, State, To,
};
use funga_stroma_core::func::{Dep as CoreDep, In as CoreIn, MissingDep, Overlap, Restart};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::BoundarySnapshot;
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionConfig};
use funga_stroma_host::decl::sha256_hex;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LogBudget, ModHealthSnapshot, ModRestart, ModStatus};
use funga_stroma_host::perm::{Dir, RateLimit, UserOnlyPolicy};
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine};
use module_tests::fake_store::FakeStorePlugin;
use module_tests::perm_harness::{
    ExtClientPlugin, ExtFeedsPlugin, ExtStateReaderPlugin, SetCorruptBytes, SetReqFeed, ShapeMismatchProvider,
    SteppedHostHarness, ask_guest, ask_guest_app, grant_diag_reads, grant_perm_guest_base, load_opts, wait_mod_real,
    wait_mod_stepped,
};
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant as StdInstant};
use test_perm_types::{
    CorruptTargetState, DiagInspectReq, DiagSnapshot, LogFloodCmd, LogFloodMultiCmd, LogFloodProgress, MixBatchHold,
    MixBatchMsg, OptBackendCall, PartialRevokePlugin, PermGuestCmd, PermGuestReply, PermReqCmd, ReqBackendPing,
    ReqFeedState, ShapeMismatchHostState, SiblingEv, StorePut,
};

#[test]
fn published_facts_counter_coverage_and_wasm_wire_types() {
    let budget = LogBudget::new(8, 32_768, Duration::from_secs(60)).unwrap();
    let h = SteppedHostHarness::with_log_budget(707, Some(budget));
    let sys = h.rt.host_system().clone();

    let diag_wasm = wasm("test-facts-diag");
    grant_diag_reads(h.host.grants(), "facts-diag");
    let loaded_diag = h
        .host
        .load(&diag_wasm, &h.engine, &h.arr, load_opts("facts-diag"))
        .expect("load facts-diag");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded_diag.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hd, diag_client) =
        h.rt.add(
            ExtClientPlugin::<DiagInspectReq>(std::marker::PhantomData),
            "facts-diag",
        )
        .expect("diag client");

    // 0) Load `"dep-wait-mod"` before `ReqFeedState` is populated so a WASM actor records `missing_dep_waits >= 1`.
    let guest_wasm = wasm("test-perm-guest");
    let expected_sha = sha256_hex(&guest_wasm);
    assert_eq!(expected_sha.len(), 64);

    let empty_rf_scope = sys.new_scope(sys.root, "empty-rf", None);
    let _ = sys
        .dyn_slot_ext(
            "ext/ReqFeed@1",
            "state",
            &[],
            empty_rf_scope,
            funga_stroma_core::slot::Visibility::Exported,
            false,
            false,
        )
        .expect("declare unpopulated ext/ReqFeed@1");
    grant_perm_guest_base(h.host.grants(), "dep-wait-mod");
    h.host
        .grants()
        .grant_kind::<SiblingEv>("dep-wait-mod", Dir::Subscribe, None, "test")
        .unwrap();
    let m_dep_wait = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("dep-wait-mod"))
        .expect("load dep-wait-mod");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_dep_wait.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    struct DirectMixWake;
    impl Plugin for DirectMixWake {
        type Face = To<MixBatchMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<MixBatchMsg>, SetupError> {
            Ok(s.import_message::<MixBatchMsg>(()))
        }
    }
    let (h_dmix, dmix_to) = h.rt.add(DirectMixWake, ()).expect("DirectMixWake");
    dmix_to.try_send(MixBatchMsg { tag: "wake".into() }).unwrap();
    h.settle();
    assert!(m_dep_wait.m.health().missing_dep_waits >= 1);
    h.refresh_facts();
    let dep_wait_modules =
        h.rt.block_on(diag_client.ask(DiagInspectReq))
            .expect("block_on")
            .expect("diag transport")
            .expect("diag inner")
            .module_facts
            .modules;
    h_dmix.remove();
    let _ = h.host.unload(&m_dep_wait.m, Duration::from_millis(20));
    sys.remove_scope(empty_rf_scope);
    h.settle();

    let (_hf, feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    let inflight_entered = Arc::new(AtomicBool::new(false));
    let release_inflight = funga_stroma_core::notify::Notify::new();
    let (_hstore, store_face) =
        h.rt.add(
            FakeStorePlugin::with_hold("hold-inflight", inflight_entered.clone(), release_inflight.clone()),
            "main",
        )
        .expect("FakeStorePlugin");

    h.host
        .grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Subscribe, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<OptBackendCall>("perm-guest", Dir::Call, Some(RateLimit::per_min(1)), "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<CorruptTargetState>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<ShapeMismatchHostState>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant("perm-guest", "core/Now@1", Dir::Service, None, "test");
    h.host
        .grants()
        .grant_kind::<StorePut>("perm-guest", Dir::Call, None, "test")
        .unwrap();

    let mut opts = load_opts("perm-guest");
    opts.restart = ModRestart {
        max: 4,
        base: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
        ..Default::default()
    };
    let loaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, opts)
        .expect("load perm-guest");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hcmd, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
            .expect("cmd");

    // 1) Host-side inbound decode failure increments `ModuleFacts.decode_failures` 0 -> 1.
    assert_eq!(h.host.module_facts(&loaded.m).decode_failures, 0);
    let raw_cmd = funga_stroma_host::native::req(&sys, "perm-guest/Cmd@1", &[]).expect("raw perm-guest/Cmd@1");
    let bad_in_res = {
        let raw_c = raw_cmd;
        let sys_c = sys.clone();
        h.rt.block_on(async move { funga_stroma_host::native::ask(&raw_c, &sys_c, &[0xFF, 0xFE, 0xFD]).await })
            .expect("block_on raw ask")
    };
    assert!(matches!(bad_in_res, Err(CallError::Decode(_))));
    h.settle();
    assert_eq!(h.host.module_facts(&loaded.m).decode_failures, 1);

    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::CallStorePut {
            key: "k1".into(),
            val: b"v1".to_vec(),
        },
    )
    .unwrap();
    let store_put_hold = store_face.put;

    // 2) Permission refusals (`perm_rate_limited`, `perm_no_grant`, `perm_revoked`).
    let _ = h.rt.advance_by(Duration::from_millis(10), 2_000);
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 2 }).unwrap();
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::TryRandomImmediate { len: 8 });
    h.host
        .grants()
        .revoke_kind::<OptBackendCall>("perm-guest", Dir::Call)
        .unwrap();
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap();

    // 3) Log budget drops.
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::FloodLogs {
            lines: 60,
            byte_len: 256,
        },
    )
    .unwrap();

    // 4) Reader-attributed `decode_failures` + `face_denials`.
    let (_hshape, ()) =
        h.rt.add(ShapeMismatchProvider, "shape-prov")
            .expect("mount ShapeMismatchProvider");
    let _ = feeds.set_corrupt.try_send(SetCorruptBytes(vec![0xFF, 0xFF, 0xFF]));
    h.settle();
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::ReadCorruptState);
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::OpenMismatchedShape);

    // 5) No-op publish, timers armed & fired, `staged_suspensions`, and handler `Result::Err`.
    let _ = feeds.set_req_feed.try_send(SetReqFeed(10));
    h.settle();
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ArmNamedTimer {
            key: "t1".into(),
            delay_ms: 10,
            tag: "fired".into(),
        },
    )
    .unwrap();
    let _ = h.rt.advance_by(Duration::from_millis(20), 4_000);
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::StageTellThenSleep { ms: 5 });

    {
        let (_hmh, mix_hold_cmd) =
            h.rt.add(ExtClientPlugin::<MixBatchHold>(std::marker::PhantomData), "perm-guest")
                .unwrap();
        h.host.grants().revoke("perm-guest", "core/Now@1", Dir::Service);
        let hold_err = h.rt.block_on(mix_hold_cmd.ask(MixBatchHold(10))).unwrap();
        assert!(hold_err.is_err());
        h.host
            .grants()
            .grant("perm-guest", "core/Now@1", Dir::Service, None, "test");
        h.settle();
    }

    // 6) Trap + requested restart.
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::CrashNow);
    let _ = wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 40);
    h.host.restart(&loaded.m, "manual restart check");
    let _ = wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 40);

    // 7) Wall-clock jump + `TimePlugin` + `HealthPlugin`.
    let _ = h.rt.advance_by(Duration::from_millis(15), 2_000);
    h.rt.jump_wall_by_ms(5_000);
    let _ = h.rt.block_on(h.now_req.ask(NowReq)).unwrap().unwrap();
    let _ = h.rt.block_on(h.wall_now_req.ask(WallNowReq)).unwrap().unwrap();
    let _ = h.rt.block_on(h.time_req.ask(TimeReq)).unwrap().unwrap();
    let _ = h.rt.advance_by(Duration::from_millis(120), 4_000);
    let _ = h.rt.block_on(h.health_ping.ask(HealthPing)).unwrap().unwrap();

    // 8) Exercise family ABI calls twice (`dep_sends >= 1` and `dep_skips >= 1`).
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ExerciseAuthorHelpers {
            rows: vec![("a".into(), 1), ("b".into(), 2)],
        },
    )
    .unwrap();
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ExerciseAuthorHelpers {
            rows: vec![("c".into(), 3)],
        },
    )
    .unwrap();

    // 9) Per-slot & ledger counters (`drops_full`, `dropped_oldest`, `superseded`, `timed_out`, `failed`, `silent`, `commit_send_failures`).
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/FullDrop@1", key = (), reply = ())]
    struct FullDropMsg(u32);
    struct FullDropPlugin;
    impl Plugin for FullDropPlugin {
        type Face = To<FullDropMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let to = s.message::<FullDropMsg>(());
            s.actor(
                |m: In<FullDropMsg>| {
                    let _ = m.value();
                },
                to,
            );
            s.export("facts_cov/FullDrop@1", to);
            Ok(to)
        }
    }
    let (_hdrop, drop_to) = h.rt.add(FullDropPlugin, "full-drop").unwrap();
    let mut saw_full = false;
    for i in 0..300u32 {
        if matches!(drop_to.try_send(FullDropMsg(i)), Err(CallError::Full)) {
            saw_full = true;
            break;
        }
    }
    assert!(saw_full);
    h.settle();

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/DropOldest@1", key = (), reply = ())]
    struct DropOldMsg(u32);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/Supersede@1", key = (), reply = ())]
    struct SupersedeMsg(u64, u32);
    let do_req = sys.request::<DropOldMsg>(());
    do_req.set_overload(Overload::DropOldest, 2);
    let _a_do = sys
        .actor("drop-oldest-act")
        .spawn(|_m: CoreIn<DropOldMsg>| {}, (do_req.clone(),))
        .unwrap();
    for i in 0..5u32 {
        let _ = do_req.try_send(DropOldMsg(i));
    }
    sys.ledger.tell_dropped.store(false, Ordering::Relaxed);
    for i in 10..15u32 {
        let _ = do_req.try_send(DropOldMsg(i));
    }
    sys.ledger.tell_dropped.store(true, Ordering::Relaxed);
    h.settle();

    let sup_req = sys.request::<SupersedeMsg>(());
    sup_req.set_overload(Overload::NewestPerKey, 4);
    let _a_sup = sys
        .actor("supersede-act")
        .spawn(|_m: CoreIn<SupersedeMsg>| {}, (sup_req.clone(),))
        .unwrap();
    let _ = sup_req.tell_keyed(SupersedeMsg(7, 1), 7);
    let _ = sup_req.tell_keyed(SupersedeMsg(7, 2), 7);
    h.settle();

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/SlowTimeout@1", key = (), reply = u32)]
    struct SlowTimeoutReq;
    struct SlowTimeoutPlugin;
    impl Plugin for SlowTimeoutPlugin {
        type Face = To<SlowTimeoutReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let q = s.message::<SlowTimeoutReq>(());
            s.actor(
                |_m: In<SlowTimeoutReq>| async move {
                    let _ = funga_stroma::sleep(Duration::from_millis(60)).await;
                    Reply(1u32)
                },
                q,
            );
            s.export("facts_cov/SlowTimeout@1", q);
            Ok(q)
        }
    }
    let (_hst, slow_to) = h.rt.add(SlowTimeoutPlugin, "slow-timeout").unwrap();
    let to_done = Arc::new(parking_lot::Mutex::new(None));
    let to_done_c = to_done.clone();
    h.rt.spawn_background("timeout-caller", async move {
        let r = slow_to.ask_timeout(SlowTimeoutReq, Duration::from_millis(5)).await;
        *to_done_c.lock() = Some(r);
    });
    let _ = h.rt.advance_by(Duration::from_millis(70), 4_000);
    assert_eq!(*to_done.lock(), Some(Err(CallError::Deadline)));

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/Ephemeral@1", key = (), reply = ())]
    struct EphemeralMsg;
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_cov/StageToGone@1", key = (), reply = ())]
    struct StageToGoneCmd;
    struct EphemeralTarget;
    impl Plugin for EphemeralTarget {
        type Face = To<EphemeralMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let m = s.message::<EphemeralMsg>(());
            s.actor(|_m: In<EphemeralMsg>| {}, m);
            Ok(m)
        }
    }
    let (h_eph, eph_to) = h.rt.add(EphemeralTarget, "eph").unwrap();
    let stage_entered = Arc::new(AtomicBool::new(false));
    let stage_release = funga_stroma_core::notify::Notify::new();
    {
        let se = stage_entered.clone();
        let sr = stage_release.clone();
        struct StagerPlugin {
            eph: To<EphemeralMsg>,
            entered: Arc<AtomicBool>,
            rel: Arc<funga_stroma_core::notify::Notify>,
        }
        impl Plugin for StagerPlugin {
            type Face = To<StageToGoneCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let cmd = s.message::<StageToGoneCmd>(());
                let eph = self.eph;
                let entered = self.entered;
                let rel = self.rel;
                s.actor(
                    move |_m: In<StageToGoneCmd>| {
                        let entered = entered.clone();
                        let rel = rel.clone();
                        async move {
                            let _ = eph.try_send(EphemeralMsg);
                            let mut l = rel.listener();
                            entered.store(true, Ordering::SeqCst);
                            l.changed().await;
                            Reply(())
                        }
                    },
                    cmd,
                );
                Ok(cmd)
            }
        }
        let (_hstg, stg_cmd) =
            h.rt.add(
                StagerPlugin {
                    eph: eph_to,
                    entered: se,
                    rel: sr,
                },
                "stager",
            )
            .unwrap();
        h.rt.spawn_background("run-stager", async move {
            let _ = stg_cmd.ask(StageToGoneCmd).await;
        });
        h.settle();
        assert!(stage_entered.load(Ordering::SeqCst));
        h_eph.remove();
        h.settle();
        stage_release.notify();
        h.settle();
    }

    // 10) Native `ActorFacts` coverage.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Event)]
    #[event(name = "facts_act/CrashTrig@1", key = ())]
    struct NatCrashTrig(u8);
    let crash_ev = sys.event::<NatCrashTrig>(());
    let crash_actor = sys
        .actor("native-crash-looper")
        .restart(Restart::OnFailure {
            max: 4,
            base: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
            reset_after: Duration::from_secs(60),
        })
        .spawn(
            |m: CoreIn<NatCrashTrig>| -> Result<(), String> {
                match m.0 {
                    0 => Ok(()),
                    1 => Err("native handler app error".into()),
                    _ => panic!("deliberate native plugin crash for ActorFacts"),
                }
            },
            (crash_ev.sub(),),
        )
        .unwrap();
    crash_ev.chan.emit(NatCrashTrig(0), None);
    h.settle();
    crash_ev.chan.emit(NatCrashTrig(1), None);
    h.settle();
    crash_ev.chan.emit(NatCrashTrig(2), None);
    let _ = h.rt.advance_by(Duration::from_millis(5), 2_000);
    crash_ev.chan.emit(NatCrashTrig(3), None);
    let _ = h.rt.advance_by(Duration::from_millis(10), 2_000);

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "facts_act/UnsetDep@1", key = ())]
    struct UnsetDepState(u64);
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "facts_act/WaitDep@1", key = ())]
    struct WaitDepState(u64);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Event)]
    #[event(name = "facts_act/SetWaitDep@1", key = ())]
    struct SetWaitDepEv(u64);
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "facts_act/DepPing@1", key = String, reply = u64)]
    struct DepPingMsg;

    let unset_dep = sys.state::<UnsetDepState>(());
    let skip_req = sys.request::<DepPingMsg>("skip".into());
    let _a_skip = sys
        .actor("native-skip-dep")
        .missing(MissingDep::Skip)
        .spawn(
            |_m: CoreIn<DepPingMsg>, d: CoreDep<UnsetDepState>| d.0,
            (skip_req.clone(), unset_dep.clone()),
        )
        .unwrap();
    let _ = skip_req.try_send(DepPingMsg);
    h.settle();

    let fail_req = sys.request::<DepPingMsg>("fail".into());
    let _a_fail = sys
        .actor("native-fail-dep")
        .missing(MissingDep::Fail)
        .spawn(
            |_m: CoreIn<DepPingMsg>, d: CoreDep<UnsetDepState>| d.0,
            (fail_req.clone(), unset_dep),
        )
        .unwrap();
    let fail_dep_res = {
        let fail_c = fail_req.clone();
        h.rt.block_on(async move { fail_c.ask(DepPingMsg, None).await })
            .unwrap()
    };
    assert!(matches!(fail_dep_res, Err(CallError::DependencyMissing(_))));

    let wait_dep = sys.state::<WaitDepState>(());
    let set_wd_ev = sys.event::<SetWaitDepEv>(());
    let _a_wd_pub = sys
        .actor("native-wait-dep-pub")
        .spawn_to(
            |m: CoreIn<SetWaitDepEv>| WaitDepState(m.0),
            (set_wd_ev.sub(),),
            wait_dep.clone(),
        )
        .unwrap();
    let wait_req = sys.request::<DepPingMsg>("wait".into());
    let _a_wait = sys
        .actor("native-wait-dep")
        .missing(MissingDep::Wait)
        .spawn(
            |_m: CoreIn<DepPingMsg>, d: CoreDep<WaitDepState>| d.0,
            (wait_req.clone(), wait_dep),
        )
        .unwrap();
    let _ = wait_req.try_send(DepPingMsg);
    h.settle();
    set_wd_ev.chan.emit(SetWaitDepEv(9), None);
    h.settle();

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "facts_act/NewestWins@1", key = (), reply = u64)]
    struct NwMsg(u64);
    let nw_req = sys.request::<NwMsg>(());
    let rt_for_nw = sys.rt.clone();
    let _a_nw = sys
        .actor("native-newest-wins")
        .overlap(Overlap::NewestWins)
        .spawn_overlapping(
            move |m: CoreIn<NwMsg>| {
                let delay = m.0;
                let rt = rt_for_nw.clone();
                async move {
                    rt.sleep(Duration::from_millis(delay)).await;
                    delay
                }
            },
            (nw_req.clone(),),
            (),
        )
        .unwrap();
    let nw_slow = nw_req.clone();
    let nw_fast = nw_req;
    h.rt.spawn_background("nw-1", async move {
        let _ = nw_slow.ask(NwMsg(40), None).await;
    });
    h.settle();
    h.rt.spawn_background("nw-2", async move {
        let _ = nw_fast.ask(NwMsg(2), None).await;
    });
    let _ = h.rt.advance_by(Duration::from_millis(50), 4_000);

    grant_perm_guest_base(h.host.grants(), "nat-owned");
    h.host
        .grants()
        .grant_kind::<SiblingEv>("nat-owned", Dir::Subscribe, None, "test")
        .unwrap();
    let (_hno, _no_face) =
        h.rt.add(
            PartialRevokePlugin {
                grants_module: Some("nat-owned".into()),
            },
            "nat-owned",
        )
        .unwrap();

    // 11) Additional `ModuleFacts` + `SupervisionState` coverage.
    let flood_wasm = wasm("test-log-flood");
    let fuel_engine = wt_engine(WtConfig {
        interrupt: Interrupt::Fuel,
        async_yield: false,
        fuel_yield_interval: 200_000,
        ticks_per_check: 0,
        epoch_tick: None,
        small_mem: true,
        ..Default::default()
    })
    .expect("non-async fuel engine");
    let m_fuel = h
        .host
        .load(&flood_wasm, &fuel_engine, &h.arr, load_opts("fuel-victim"))
        .expect("load fuel-victim");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_fuel.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hfc, fuel_cmd) =
        h.rt.add(
            ExtClientPlugin::<LogFloodMultiCmd>(std::marker::PhantomData),
            "fuel-victim",
        )
        .unwrap();
    let _ =
        h.rt.block_on(fuel_cmd.ask(LogFloodMultiCmd {
            chunks: 1,
            lines_per_chunk: 0,
            byte_len: 0,
            spin_iters_per_chunk: 5_000_000,
        }))
        .unwrap();
    h.settle();
    assert!(m_fuel.m.health().kills >= 1 && m_fuel.m.health().limit_kills >= 1);

    let m_tight_base = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, load_opts("tight-base"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_tight_base.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let base_used = m_tight_base.m.account().total().max(0) as u64;
    let _ = h.host.unload(&m_tight_base.m, Duration::from_millis(20));
    h.settle();

    let mut tight_opts = load_opts("tight-mem-mod");
    tight_opts.strict = Some(true);
    tight_opts.soft = Some(base_used.saturating_add(1024));
    let m_tight = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, tight_opts)
        .expect("load tight-mem-mod");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_tight.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_htc, tight_cmd) =
        h.rt.add(
            ExtClientPlugin::<LogFloodCmd>(std::marker::PhantomData),
            "tight-mem-mod",
        )
        .unwrap();
    let _ = h.rt.block_on(tight_cmd.ask(LogFloodCmd {
        lines: 1,
        byte_len: 2048,
        via_stdout: false,
    }));
    let _ = h.rt.block_on(tight_cmd.ask(LogFloodCmd {
        lines: 1,
        byte_len: 8192,
        via_stdout: false,
    }));
    h.settle();
    assert!(m_tight.m.account().refused() >= 1);

    let m_kill_target = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, load_opts("kill-victim"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(
            &h.rt,
            &h.host,
            &m_kill_target.m,
            |s| matches!(s, ModStatus::Running),
            30
        ),
        ModStatus::Running
    );
    let _ =
        h.rt.block_on(h.sup_cmd.ask(SupervisionCmd::Kill {
            module: "kill-victim".into(),
            reason: "manual kill".into(),
        }))
        .unwrap()
        .unwrap();
    let m_quar = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, load_opts("quarantine-victim"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_quar.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    for _ in 0..5 {
        let _ =
            h.rt.block_on(h.sup_cmd.ask(SupervisionCmd::ReportFailure {
                module: "quarantine-victim".into(),
                reason: "repeated crash".into(),
            }))
            .unwrap()
            .unwrap();
    }

    let m_paused = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, load_opts("paused-mod"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_paused.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    h.host.pause(&m_paused.m);

    let req_wasm = wasm("test-perm-req");
    h.host
        .grants()
        .grant("slow-req-mod", "core/Now@1", Dir::Service, None, "test");
    h.host
        .grants()
        .grant("slow-req-mod", "core/RandomBytes@1", Dir::Service, None, "test");
    h.host
        .grants()
        .grant_kind::<ReqBackendPing>("slow-req-mod", Dir::Call, None, "test")
        .unwrap();
    let m_slow_req = h
        .host
        .load(&req_wasm, &h.engine, &h.arr, load_opts("slow-req-mod"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_slow_req.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hsrc, slow_req_cmd) =
        h.rt.add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "slow-req-mod")
            .unwrap();
    h.rt.spawn_background("hold-slow-wasm-call", async move {
        let _ = slow_req_cmd.ask(PermReqCmd::PingBackend(999_999)).await;
    });
    h.rt.spawn_background("hold-store-inflight", async move {
        let _ = store_put_hold
            .ask(StorePut {
                key: "hold-inflight".into(),
                val: b"live".to_vec(),
            })
            .await;
    });
    let cmd_hold = cmd;
    h.rt.spawn_background("hold-staged-suspension", async move {
        let _ = cmd_hold.ask(PermGuestCmd::StageTellThenSleep { ms: 200 }).await;
    });
    h.settle();
    assert!(inflight_entered.load(Ordering::SeqCst));
    let _ = h.rt.advance_by(Duration::from_millis(35), 4_000);
    let _held_runtime_snap = h.rt.snapshot().state(h.log_history).capture();
    assert!(_held_runtime_snap.held_bytes() > 0);

    h.refresh_facts();

    let snap: DiagSnapshot =
        h.rt.block_on(diag_client.ask(DiagInspectReq))
            .expect("block_on")
            .expect("diag transport")
            .expect("diag inner");

    drop(_held_runtime_snap);
    release_inflight.notify();
    h.host.resume(&m_paused.m);
    let _ = h.rt.advance_by(Duration::from_millis(220), 6_000);

    let queried_mf =
        h.rt.block_on(h.module_facts_req.ask(ModuleFactsReq("perm-guest".into())))
            .expect("block_on")
            .expect("ModuleFactsReq")
            .expect("Some(ModuleFacts)");
    assert_eq!(queried_mf.wasm_sha256, expected_sha);

    // Exhaustive destructuring without `..` so adding any field fails compilation until handled.
    let funga_stroma_core::system::ActorHealth {
        runs: raw_ah_runs,
        errors: raw_ah_errors,
        crashes: raw_ah_crashes,
        restarts: raw_ah_restarts,
        skipped_missing_dep: raw_ah_skip,
        failed_missing_dep: raw_ah_fail,
        waited_missing_dep: raw_ah_wait,
        stale_dropped: raw_ah_stale,
        staged_suspensions: raw_ah_staged,
        max_staged_suspensions: raw_ah_max_staged,
        last_error: raw_ah_last_err,
    } = crash_actor.health();
    assert!(
        raw_ah_runs.load(Ordering::Relaxed) >= 4
            && raw_ah_errors.load(Ordering::Relaxed) >= 1
            && raw_ah_crashes.load(Ordering::Relaxed) >= 2
            && raw_ah_restarts.load(Ordering::Relaxed) >= 2
            && raw_ah_last_err.lock().is_some()
    );
    let _ = (
        raw_ah_skip.load(Ordering::Relaxed),
        raw_ah_fail.load(Ordering::Relaxed),
        raw_ah_wait.load(Ordering::Relaxed),
        raw_ah_stale.load(Ordering::Relaxed),
        raw_ah_staged.load(Ordering::Relaxed),
        raw_ah_max_staged.load(Ordering::Relaxed),
    );

    for af_core in h.rt.actor_facts() {
        let funga_stroma::ActorFacts {
            id,
            owner_module,
            name,
            runs,
            errors,
            crashes,
            restarts,
            skipped_missing_dep,
            failed_missing_dep,
            waited_missing_dep,
            stale_dropped,
            staged_suspensions,
            max_staged_suspensions,
            last_error,
        } = af_core;
        assert!(id > 0 && !name.is_empty());
        let _ = (
            owner_module,
            runs,
            errors,
            crashes,
            restarts,
            skipped_missing_dep,
            failed_missing_dep,
            waited_missing_dep,
            stale_dropped,
            staged_suspensions,
            max_staged_suspensions,
            last_error,
        );
    }

    for sf_core in h.rt.slot_facts() {
        let funga_stroma::SlotFacts {
            kind,
            key_len,
            shape,
            decode_failures,
            noop_publishes,
        } = sf_core;
        assert!(!kind.is_empty() && !shape.is_empty());
        let _ = (key_len, decode_failures, noop_publishes);
    }

    let ModHealthSnapshot {
        runs: mh_runs,
        traps: mh_traps,
        errors: mh_errors,
        restarts: mh_restarts,
        requested_restarts: mh_req_restarts,
        kills: mh_kills,
        limit_kills: mh_limit_kills,
        cpu_ns: mh_cpu_ns,
        throttled_ns: mh_throttled_ns,
        paused_now: mh_paused_now,
        in_call_since_ns: mh_in_call_since_ns,
        queued_call_since_ns: mh_queued_since_ns,
        total_call_slot_wait_ns: mh_total_qwait_ns,
        call_slot_waits: mh_call_slot_waits,
        missing_dep_waits: mh_missing_dep_waits,
        face_denials: mh_face_denials,
        ticks: mh_ticks,
        empty_exports_after_ready: mh_empty_exports,
        live_handles: mh_live_handles,
        guest_bytes: mh_guest_bytes,
        host_bytes: mh_host_bytes,
        memory_bytes: mh_memory_bytes,
        staged_suspensions: mh_staged_susp,
        max_staged_suspensions: mh_max_staged_susp,
        last_error: mh_last_err,
    } = loaded.m.health();
    let _ = (
        mh_runs,
        mh_traps,
        mh_errors,
        mh_restarts,
        mh_req_restarts,
        mh_kills,
        mh_limit_kills,
        mh_cpu_ns,
        mh_throttled_ns,
        mh_paused_now,
        mh_in_call_since_ns,
        mh_queued_since_ns,
        mh_total_qwait_ns,
        mh_call_slot_waits,
        mh_missing_dep_waits,
        mh_face_denials,
        mh_ticks,
        mh_empty_exports,
        mh_live_handles,
        mh_guest_bytes,
        mh_host_bytes,
        mh_memory_bytes,
        mh_staged_susp,
        mh_max_staged_susp,
        mh_last_err,
    );

    let BoundarySnapshot {
        bytes_in: bnd_bytes_in,
        bytes_out: bnd_bytes_out,
        calls_in: bnd_calls_in,
        calls_out: bnd_calls_out,
        dep_sends: bnd_dep_sends,
        dep_skips: bnd_dep_skips,
        host_copy_bytes: bnd_host_copy_bytes,
        family_abi_calls: bnd_fam_abi_calls,
    } = loaded.m.boundary();
    assert!(
        bnd_bytes_in > 0
            && bnd_bytes_out > 0
            && bnd_calls_in > 0
            && bnd_calls_out > 0
            && bnd_dep_sends > 0
            && bnd_dep_skips > 0
            && bnd_host_copy_bytes > 0
            && bnd_fam_abi_calls > 0
    );

    let DiagSnapshot {
        module_facts: ModuleFactsState { modules },
        slot_facts:
            SlotFactsState {
                slots,
                total_submitted,
                total_answered,
                total_failed,
                total_refused,
                total_dropped,
                total_silent,
                total_noop_publishes,
                total_decode_failures,
                uncommitted_timer_wait_errors,
                commit_send_failures,
                snapshot_held_bytes,
                total_charged_host_bytes,
                grant_checks,
                grant_denials,
                grant_version,
            },
        actor_facts: ActorFactsState { actors },
        clock_facts:
            ClockFacts {
                wall_jumps,
                last_jump_ns,
                last_jump_mono_ms,
                time_queries,
            },
        log_history:
            LogHistory {
                entries: log_entries,
                total_lines,
                total_dropped_lines,
                total_dropped_bytes,
                dropped_by_module,
            },
        health:
            HealthState {
                pings,
                last_ping_ns,
                ticks: health_ticks,
                uptime_ms,
                last_tick_mono_ms,
            },
        supervision:
            SupervisionState {
                failures,
                quarantined,
                slow_calls,
                queued_call_waits,
                manual_kills,
            },
        store_stats: _store_stats,
    } = snap;

    assert!(wall_jumps >= 1);
    assert_eq!(last_jump_ns, 5_000_000_000);
    assert!(last_jump_mono_ms > 0);
    assert!(time_queries >= 3);

    assert!(pings >= 1);
    assert!(last_ping_ns > 0);
    assert!(health_ticks >= 2);
    assert!(uptime_ms > 0);
    assert!(last_tick_mono_ms > 0);

    assert!(!log_entries.is_empty());
    for le in &log_entries {
        let LogEntry { module, message } = le;
        assert!(!module.is_empty() && !message.is_empty());
    }
    assert!(total_lines > 0);
    assert!(total_dropped_lines >= 12);
    assert!(total_dropped_bytes > 0);
    let LogDropCounts {
        dropped_lines: guest_drop_lines,
        dropped_bytes: guest_drop_bytes,
    } = *dropped_by_module
        .get("perm-guest")
        .expect("dropped_by_module[perm-guest]");
    assert!(guest_drop_lines >= 12 && guest_drop_bytes > 0);

    assert!(failures.get("perm-guest").copied().unwrap_or(0) >= 1);
    assert!(quarantined.contains(&"quarantine-victim".to_string()));
    assert!(slow_calls.get("slow-req-mod").copied().unwrap_or(0) >= 25);
    assert!(manual_kills >= 1);
    let _ = &queued_call_waits;

    assert!(total_submitted > 0);
    assert!(total_answered > 0);
    assert!(total_failed > 0);
    assert!(total_refused > 0);
    assert!(total_dropped > 0);
    assert!(total_silent > 0);
    assert!(total_noop_publishes > 0);
    assert!(total_decode_failures > 0);
    assert!(uncommitted_timer_wait_errors > 0);
    assert!(commit_send_failures > 0);
    assert!(snapshot_held_bytes > 0);
    assert!(total_charged_host_bytes > 0);
    assert!(grant_checks > 0);
    assert!(grant_denials > 0);
    assert!(grant_version > 0);

    let (
        mut any_key_hex,
        mut any_mod_slot,
        mut any_nat_slot,
        mut sum_acc,
        mut sum_ans,
        mut sum_fail,
        mut sum_to,
        mut sum_full,
        mut sum_do,
        mut sum_sup,
        mut max_d,
        mut sum_dec,
        mut sum_noop,
        mut sum_calls,
        mut sum_inf,
        mut max_cms,
        mut sum_cus,
    ) = (
        false, false, false, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64,
    );
    for sfe in slots.values() {
        let SlotFactsEntry {
            kind,
            key_hex,
            shape,
            status,
            owner_module,
            accepted,
            answered,
            failed,
            timed_out,
            drops_full,
            dropped_oldest,
            superseded,
            max_depth,
            decode_failures,
            noop_publishes,
            calls,
            inflight,
            max_call_ms,
            total_call_us,
        } = sfe;
        assert!(!kind.is_empty() && !shape.is_empty() && !status.is_empty());
        any_key_hex |= !key_hex.is_empty();
        any_mod_slot |= owner_module.is_some();
        any_nat_slot |= owner_module.is_none();
        sum_acc = sum_acc.saturating_add(*accepted);
        sum_ans = sum_ans.saturating_add(*answered);
        sum_fail = sum_fail.saturating_add(*failed);
        sum_to = sum_to.saturating_add(*timed_out);
        sum_full = sum_full.saturating_add(*drops_full);
        sum_do = sum_do.saturating_add(*dropped_oldest);
        sum_sup = sum_sup.saturating_add(*superseded);
        max_d = max_d.max(*max_depth);
        sum_dec = sum_dec.saturating_add(*decode_failures);
        sum_noop = sum_noop.saturating_add(*noop_publishes);
        sum_calls = sum_calls.saturating_add(*calls);
        sum_inf = sum_inf.saturating_add(*inflight);
        max_cms = max_cms.max(*max_call_ms);
        sum_cus = sum_cus.saturating_add(*total_call_us);
    }
    assert!(
        any_key_hex
            && any_mod_slot
            && any_nat_slot
            && sum_acc > 0
            && sum_ans > 0
            && sum_fail > 0
            && sum_to > 0
            && sum_full > 0
            && sum_do > 0
            && sum_sup > 0
            && max_d > 0
            && sum_dec > 0
            && sum_noop > 0
            && sum_calls > 0
            && sum_inf > 0
            && max_cms > 0
            && sum_cus > 0,
        "every SlotFactsEntry counter must be driven > 0"
    );

    let (
        mut act_mod_some,
        mut act_mod_none,
        mut act_runs,
        mut act_errs,
        mut act_crashes,
        mut act_restarts,
        mut act_skip,
        mut act_fail,
        mut act_wait,
        mut act_stale,
        mut act_staged,
        mut act_max_staged,
        mut act_last_err,
        mut saw_native_crash_loop,
    ) = (
        false, false, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, false, false,
    );
    for afe in actors.values() {
        let ActorFactsEntry {
            actor_id,
            owner_module,
            label,
            runs,
            errors,
            crashes,
            restarts,
            skipped_missing_dep,
            failed_missing_dep,
            waited_missing_dep,
            stale_dropped,
            staged_suspensions,
            max_staged_suspensions,
            last_error,
        } = afe;
        assert!(*actor_id > 0 && !label.is_empty());
        act_mod_some |= owner_module.is_some();
        act_mod_none |= owner_module.is_none();
        if owner_module.is_none() && label.contains("native-crash-looper") && *crashes >= 2 {
            saw_native_crash_loop = true;
        }
        act_runs = act_runs.saturating_add(*runs);
        act_errs = act_errs.saturating_add(*errors);
        act_crashes = act_crashes.saturating_add(*crashes);
        act_restarts = act_restarts.saturating_add(*restarts);
        act_skip = act_skip.saturating_add(*skipped_missing_dep);
        act_fail = act_fail.saturating_add(*failed_missing_dep);
        act_wait = act_wait.saturating_add(*waited_missing_dep);
        act_stale = act_stale.saturating_add(*stale_dropped);
        act_staged = act_staged.saturating_add(*staged_suspensions);
        act_max_staged = act_max_staged.max(*max_staged_suspensions);
        act_last_err |= last_error.is_some();
    }
    assert!(saw_native_crash_loop);
    assert!(
        act_mod_some
            && act_mod_none
            && act_runs > 0
            && act_errs > 0
            && act_crashes >= 2
            && act_restarts >= 2
            && act_skip > 0
            && act_fail > 0
            && act_wait > 0
            && act_stale > 0
            && act_staged > 0
            && act_max_staged > 0
            && act_last_err
    );

    // Real-clock leg for wall/CPU-measured counters (`cpu_ns`, `throttled_ns`, `waiting_turn_ms`).
    let (real_modules, waiter_grp_snap, worker_sched_snap, wt_eng_snap, host_budget_snap, unattached_conn_snap) = {
        let r_app = Runtime::builder()
            .native_workers(2)
            .module_workers(1)
            .main_external(false)
            .build();
        let (_hrc, r_core) = r_app
            .add(
                CorePlugins::default()
                    .memory_budget(64 << 20)
                    .with_supervision(SupervisionConfig {
                        slow_call_threshold: Some(Duration::from_millis(20)),
                        max_failures: 5,
                        poll_interval: Duration::from_millis(10),
                    }),
                (),
            )
            .unwrap();
        let r_loader = r_core.loader.unwrap();
        let r_sup = r_core.supervision.unwrap();
        let r_host = r_loader.host;
        r_host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hrf, _rfeeds) = r_app.add(ExtFeedsPlugin, ()).unwrap();
        let r_eng = wt_engine(WtConfig {
            interrupt: Interrupt::Epoch,
            async_yield: true,
            ticks_per_check: 4,
            epoch_tick: Some(Duration::from_millis(10)),
            ..Default::default()
        })
        .unwrap();
        let r_arr = Arrangement::for_runtime(&r_app);
        grant_diag_reads(r_host.grants(), "real-diag");
        let m_hog = r_host.load(&flood_wasm, &r_eng, &r_arr, load_opts("cpu-hog")).unwrap();
        let m_waiter = r_host
            .load(&flood_wasm, &r_eng, &r_arr, load_opts("turn-waiter"))
            .unwrap();
        let m_rdiag = r_host.load(&diag_wasm, &r_eng, &r_arr, load_opts("real-diag")).unwrap();
        for m in [&m_hog.m, &m_waiter.m, &m_rdiag.m] {
            assert_eq!(
                wait_mod_real(&r_host, m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10)),
                ModStatus::Running
            );
        }
        r_host.set_throttle_pct(&m_hog.m, 50);
        let (_hhog, hog_cmd) = r_app
            .add(ExtClientPlugin::<LogFloodMultiCmd>(std::marker::PhantomData), "cpu-hog")
            .unwrap();
        let (_hhog_p, hog_prog) = r_app
            .add(
                ExtStateReaderPlugin::<LogFloodProgress>(std::marker::PhantomData),
                "cpu-hog",
            )
            .unwrap();
        let (_hwt, waiter_cmd) = r_app
            .add(ExtClientPlugin::<LogFloodCmd>(std::marker::PhantomData), "turn-waiter")
            .unwrap();
        let (_hrd, rdiag_client) = r_app
            .add(ExtClientPlugin::<DiagInspectReq>(std::marker::PhantomData), "real-diag")
            .unwrap();
        let (tx_done, rx_done) = std::sync::mpsc::channel();
        let _ = r_app
            .block_on(hog_cmd.ask(LogFloodMultiCmd {
                chunks: 2,
                lines_per_chunk: 0,
                byte_len: 0,
                spin_iters_per_chunk: 40_000_000,
            }))
            .unwrap();
        std::thread::sleep(Duration::from_millis(1));
        r_app.spawn_background("waiter-ping", async move {
            let _ = waiter_cmd
                .ask(LogFloodCmd {
                    lines: 1,
                    byte_len: 16,
                    via_stdout: false,
                })
                .await;
            let _ = tx_done.send(());
        });
        rx_done.recv_timeout(Duration::from_secs(10)).unwrap();
        let dl_hog = StdInstant::now() + Duration::from_secs(10);
        while !hog_prog.get().ok().flatten().is_some_and(|p| p.finished) {
            assert!(StdInstant::now() < dl_hog, "cpu-hog spin did not finish");
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = r_app.block_on(r_sup.refresh_facts());
        let waiter_grp_snap = m_waiter.m.sched_group_counter_snapshot().unwrap();
        let worker_sched_snap = m_hog.m.sched_worker_counter_snapshot().unwrap();
        let wt_eng_snap = r_eng.counter_snapshot();
        let host_budget_snap = r_host.budget().snapshot();
        let unattached_conn_snap = r_host.unattached_conn_counter_snapshot();
        let r_snap: DiagSnapshot = r_app
            .block_on(rdiag_client.ask(DiagInspectReq))
            .unwrap()
            .unwrap()
            .unwrap();
        (
            r_snap.module_facts.modules,
            waiter_grp_snap,
            worker_sched_snap,
            wt_eng_snap,
            host_budget_snap,
            unattached_conn_snap,
        )
    };

    let mf_guest = modules.get("perm-guest").expect("ModuleFacts[perm-guest]");
    assert_eq!(mf_guest.name, "perm-guest");
    assert_eq!(mf_guest.wasm_sha256, expected_sha);
    assert_eq!(mf_guest.declared_version, "7.1.0");

    let (
        mut mf_any_first_fail,
        mut mf_any_last_err,
        mut mf_runs,
        mut mf_traps,
        mut mf_errs,
        mut mf_restarts,
        mut mf_req_restarts,
        mut mf_kills,
        mut mf_limit_kills,
        mut mf_cpu_ns,
        mut mf_throttled_ns,
        mut mf_any_paused,
        mut mf_in_call_ms,
        mut mf_waiting_turn_ms,
        mut mf_missing_dep_waits,
        mut mf_any_waiting_on,
        mut mf_live_handles,
        mut mf_guest_bytes,
        mut mf_host_bytes,
        mut mf_mem_bytes,
        mut mf_host_peak,
        mut mf_objects,
        mut mf_mem_refused,
        mut mf_no_grant,
        mut mf_revoked,
        mut mf_rate_lim,
        mut mf_refusals,
        mut mf_log_drop_l,
        mut mf_log_drop_b,
        mut mf_dec_fail,
        mut mf_face_den,
        mut mf_staged_susp,
        mut mf_max_staged_susp,
        mut mf_t_armed,
        mut mf_t_fired,
        mut mf_ticks,
        mut mf_b_in,
        mut mf_b_out,
        mut mf_c_in,
        mut mf_c_out,
        mut mf_dep_sends,
        mut mf_dep_skips,
        mut mf_copy_b,
        mut mf_fam_abi,
    ) = (
        false, false, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, false, 0u64, 0u64, 0u64, false, 0u64, 0u64,
        0i64, 0u64, 0i64, 0u64, 0u64, 0u64, 0u64, 0u64, 0usize, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64,
        0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64,
    );

    for m_entry in modules
        .values()
        .chain(dep_wait_modules.values())
        .chain(real_modules.values())
    {
        let ModuleFacts {
            id,
            name,
            wasm_sha256,
            declared_version,
            status,
            instance_gen,
            first_failure_at_ms,
            last_error,
            runs,
            traps,
            errors,
            restarts,
            requested_restarts,
            kills,
            limit_kills,
            cpu_ns,
            throttled_ns,
            paused_now,
            in_call_ms,
            waiting_turn_ms,
            call_slot_waits,
            missing_dep_waits,
            waiting_on,
            live_handles,
            guest_bytes,
            host_bytes,
            memory_bytes,
            host_peak_bytes,
            objects,
            memory_refused,
            perm_no_grant,
            perm_revoked,
            perm_rate_limited,
            recent_refusals,
            log_dropped_lines,
            log_dropped_bytes,
            decode_failures,
            face_denials,
            staged_suspensions,
            max_staged_suspensions,
            timers_armed,
            timers_fired,
            ticks,
            bytes_in,
            bytes_out,
            calls_in,
            calls_out,
            dep_sends,
            dep_skips,
            host_copy_bytes,
            family_abi_calls,
        } = m_entry;
        assert!(*id > 0 && !name.is_empty() && wasm_sha256.len() == 64 && !status.is_empty());
        assert!(!declared_version.is_empty() && *instance_gen > 0);
        let _ = call_slot_waits;
        for pr in recent_refusals {
            let PermissionRefusalEntry {
                kind,
                direction,
                reason,
                at_mono_ms,
            } = pr;
            assert!(!kind.is_empty() && !direction.is_empty() && *at_mono_ms > 0);
            let _ = reason;
        }
        mf_any_first_fail |= first_failure_at_ms.is_some();
        mf_any_last_err |= last_error.is_some();
        mf_runs = mf_runs.saturating_add(*runs);
        mf_traps = mf_traps.saturating_add(*traps);
        mf_errs = mf_errs.saturating_add(*errors);
        mf_restarts = mf_restarts.saturating_add(*restarts);
        mf_req_restarts = mf_req_restarts.saturating_add(*requested_restarts);
        mf_kills = mf_kills.saturating_add(*kills);
        mf_limit_kills = mf_limit_kills.saturating_add(*limit_kills);
        mf_cpu_ns = mf_cpu_ns.saturating_add(*cpu_ns);
        mf_throttled_ns = mf_throttled_ns.saturating_add(*throttled_ns);
        mf_any_paused |= *paused_now;
        mf_in_call_ms = mf_in_call_ms.max(*in_call_ms);
        mf_waiting_turn_ms = mf_waiting_turn_ms.max(*waiting_turn_ms);
        mf_missing_dep_waits = mf_missing_dep_waits.saturating_add(*missing_dep_waits);
        mf_any_waiting_on |= waiting_on.is_some();
        mf_live_handles = mf_live_handles.max(*live_handles);
        mf_guest_bytes = mf_guest_bytes.max(*guest_bytes);
        mf_host_bytes = mf_host_bytes.max(*host_bytes);
        mf_mem_bytes = mf_mem_bytes.max(*memory_bytes);
        mf_host_peak = mf_host_peak.max(*host_peak_bytes);
        mf_objects = mf_objects.max(*objects);
        mf_mem_refused = mf_mem_refused.saturating_add(*memory_refused);
        mf_no_grant = mf_no_grant.saturating_add(*perm_no_grant);
        mf_revoked = mf_revoked.saturating_add(*perm_revoked);
        mf_rate_lim = mf_rate_lim.saturating_add(*perm_rate_limited);
        mf_refusals = mf_refusals.saturating_add(recent_refusals.len());
        mf_log_drop_l = mf_log_drop_l.saturating_add(*log_dropped_lines);
        mf_log_drop_b = mf_log_drop_b.saturating_add(*log_dropped_bytes);
        mf_dec_fail = mf_dec_fail.saturating_add(*decode_failures);
        mf_face_den = mf_face_den.saturating_add(*face_denials);
        mf_staged_susp = mf_staged_susp.saturating_add(*staged_suspensions);
        mf_max_staged_susp = mf_max_staged_susp.max(*max_staged_suspensions);
        mf_t_armed = mf_t_armed.saturating_add(*timers_armed);
        mf_t_fired = mf_t_fired.saturating_add(*timers_fired);
        mf_ticks = mf_ticks.saturating_add(*ticks);
        mf_b_in = mf_b_in.saturating_add(*bytes_in);
        mf_b_out = mf_b_out.saturating_add(*bytes_out);
        mf_c_in = mf_c_in.saturating_add(*calls_in);
        mf_c_out = mf_c_out.saturating_add(*calls_out);
        mf_dep_sends = mf_dep_sends.saturating_add(*dep_sends);
        mf_dep_skips = mf_dep_skips.saturating_add(*dep_skips);
        mf_copy_b = mf_copy_b.saturating_add(*host_copy_bytes);
        mf_fam_abi = mf_fam_abi.saturating_add(*family_abi_calls);
    }
    assert!(
        mf_any_first_fail
            && mf_any_last_err
            && mf_runs > 0
            && mf_traps > 0
            && mf_errs > 0
            && mf_restarts > 0
            && mf_req_restarts > 0
            && mf_kills > 0
            && mf_limit_kills > 0
            && mf_cpu_ns > 0
            && mf_throttled_ns > 0
            && mf_any_paused
            && mf_in_call_ms > 0
            && mf_waiting_turn_ms > 0
            && mf_missing_dep_waits > 0
            && mf_any_waiting_on
            && mf_live_handles > 0
            && mf_guest_bytes > 0
            && mf_host_bytes > 0
            && mf_mem_bytes > 0
            && mf_host_peak > 0
            && mf_objects > 0
            && mf_mem_refused > 0
            && mf_no_grant > 0
            && mf_revoked > 0
            && mf_rate_lim > 0
            && mf_refusals >= 3
            && mf_log_drop_l > 0
            && mf_log_drop_b > 0
            && mf_dec_fail >= 2
            && mf_face_den > 0
            && mf_staged_susp > 0
            && mf_max_staged_susp > 0
            && mf_t_armed > 0
            && mf_t_fired > 0
            && mf_ticks > 0
            && mf_b_in > 0
            && mf_b_out > 0
            && mf_c_in > 0
            && mf_c_out > 0
            && mf_dep_sends > 0
            && mf_dep_skips > 0
            && mf_copy_b > 0
            && mf_fam_abi > 0,
        "every published ModuleFacts field must be driven > 0"
    );

    // Compile-checked internal counter exclusion list (zero `..`).
    {
        let funga_stroma_core::sched::GroupCounterSnapshot {
            id: grp_id,
            name: grp_name,
            weight: grp_weight,
            vr: grp_vr,
            deficit: grp_deficit,
            preempt_target: grp_preempt_target,
            urgent_stop: grp_urgent_stop,
            cpu_ns: grp_cpu_ns,
            polls: grp_polls,
            wakes: grp_wakes,
            enq_at: grp_enq_at,
            wait_hist: grp_wait_hist,
            wait_max_ns: grp_wait_max_ns,
            wait_total_ns: grp_wait_total_ns,
            has_on_cpu: grp_has_on_cpu,
        } = waiter_grp_snap;
        assert!(
            grp_id > 0
                && grp_name == "turn-waiter"
                && grp_weight > 0
                && grp_polls > 0
                && grp_wakes > 0
                && grp_wait_max_ns > 0
                && grp_wait_total_ns > 0
                && grp_wait_hist.iter().sum::<u64>() > 0
                && grp_has_on_cpu
        );
        let _ = (
            grp_vr,
            grp_deficit,
            grp_preempt_target,
            grp_urgent_stop,
            grp_cpu_ns,
            grp_enq_at,
        );

        let funga_stroma_core::sched::SchedWorkerCounterSnapshot {
            active_workers_in_run,
            busy_ns,
            polls: sched_polls,
            wakes_local,
            wakes_cross,
            steals,
            yield_asked,
            yield_declined,
            parks,
            lifo_runs,
            guest_on_native,
            preempts,
            refused_spawns,
        } = worker_sched_snap;
        assert!(sched_polls > 0 && busy_ns > 0);
        let _ = (
            active_workers_in_run,
            wakes_local,
            wakes_cross,
            steals,
            yield_asked,
            yield_declined,
            parks,
            lifo_runs,
            guest_on_native,
            preempts,
            refused_spawns,
        );

        let funga_stroma_host::BudgetSnapshot {
            hard: b_hard,
            used: b_used,
            pressure_at: b_pressure_at,
            refusals: b_refusals,
            peak: b_peak,
        } = host_budget_snap;
        assert!(b_hard > 0 && b_pressure_at > 0 && b_used >= 0 && b_peak > 0);
        let _ = b_refusals;

        let ev_chan = funga_stroma_core::chan::event::EventChan::<u32>::new();
        let ev_sub = ev_chan.subscribe(1, funga_stroma_core::chan::event::EventOverload::DropOldest);
        let _ = ev_chan.emit(1, None);
        let _ = ev_chan.emit(2, None);
        let funga_stroma_core::chan::event::EventSubStatsSnapshot {
            id: sub_id,
            cap: sub_cap,
            strategy: sub_strategy,
            queued: sub_queued,
            missed: sub_missed,
            rejected: sub_rejected,
            closed: sub_closed,
            has_account: sub_has_account,
            item_bytes: sub_item_bytes,
        } = ev_sub.stats_snapshot();
        assert!(sub_id == 0 && sub_cap == 1 && sub_queued == 1 && sub_missed == 1 && sub_rejected == 0 && !sub_closed);
        let _ = (sub_strategy, sub_has_account, sub_item_bytes);

        let funga_stroma_host::ConnCounterSnapshot {
            has_current,
            breaks,
            generation,
        } = unattached_conn_snap;
        assert!(!has_current && breaks == 0 && generation == 0);

        let ledger = funga_stroma_core::chan::request::Ledger::new();
        let _ = ledger.next_send_seq();
        let funga_stroma_core::chan::request::LedgerSnapshot {
            submitted,
            answered,
            failed,
            refused,
            dropped,
            silent,
            send_seq,
            tell_dropped,
        } = ledger.snapshot();
        assert!(send_seq >= 2 && tell_dropped && silent == 0);
        let _ = (submitted, answered, failed, refused, dropped);

        let usage = funga_stroma_core::seam::UsageCounters::default();
        let funga_stroma_core::seam::UsageCounters {
            spawn: u_spawn,
            sleep: u_sleep,
            now: u_now,
        } = usage;
        assert_eq!(
            (
                u_spawn.load(Ordering::Relaxed),
                u_sleep.load(Ordering::Relaxed),
                u_now.load(Ordering::Relaxed),
            ),
            (0, 0, 0)
        );

        let funga_stroma_host::WtEngineCounterSnapshot {
            compile_count,
            initialized_shards,
            has_ticker,
        } = wt_eng_snap;
        assert!(compile_count >= 2 && has_ticker);
        let _ = initialized_shards;
    }
}

#[test]
fn slow_provider_vs_victim_attribution() {
    let app = Runtime::builder()
        .native_workers(2)
        .module_workers(2)
        .main_external(false)
        .build();
    let (_hc, core) = app
        .add(
            CorePlugins::default()
                .memory_budget(64 << 20)
                .with_supervision(SupervisionConfig {
                    slow_call_threshold: Some(Duration::from_millis(20)),
                    max_failures: 5,
                    poll_interval: Duration::from_millis(10),
                }),
            (),
        )
        .expect("CorePlugins");
    let loader = core.loader.expect("loader");
    let sup = core.supervision.expect("supervision");
    let host = loader.host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));

    let entered = Arc::new(AtomicBool::new(false));
    let can_finish = Arc::new(AtomicBool::new(false));
    let (_hs, _sf) = app
        .add(
            FakeStorePlugin::with_slow_delay(Duration::from_millis(55), entered.clone(), can_finish.clone()),
            "main",
        )
        .expect("slow FakeStorePlugin");
    let (_hf, _feeds) = app.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");

    host.grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    host.grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Subscribe, None, "test")
        .unwrap();
    host.grants()
        .grant_kind::<StorePut>("perm-guest", Dir::Call, None, "test")
        .unwrap();
    grant_diag_reads(host.grants(), "facts-diag");

    let engine = wt_engine(WtConfig::default()).expect("WtEngine");
    let arr = Arrangement::for_runtime(&app);
    let guest_wasm = wasm("test-perm-guest");
    let diag_wasm = wasm("test-facts-diag");

    let loaded_guest = host
        .load(&guest_wasm, &engine, &arr, load_opts("perm-guest"))
        .expect("load perm-guest");
    let loaded_diag = host
        .load(&diag_wasm, &engine, &arr, load_opts("facts-diag"))
        .expect("load facts-diag");
    assert_eq!(
        wait_mod_real(
            &host,
            &loaded_guest.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        ),
        ModStatus::Running
    );
    assert_eq!(
        wait_mod_real(
            &host,
            &loaded_diag.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        ),
        ModStatus::Running
    );

    let (_hcmd, cmd) = app
        .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
        .expect("guest cmd");
    let (_hd, diag_client) = app
        .add(
            ExtClientPlugin::<DiagInspectReq>(std::marker::PhantomData),
            "facts-diag",
        )
        .expect("diag client");

    let cmd_bg = cmd;
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    app.spawn_background("slow-put-caller", async move {
        let r = cmd_bg
            .ask(PermGuestCmd::CallStorePut {
                key: "slow-k".into(),
                val: b"payload".to_vec(),
            })
            .await;
        let _ = done_tx.send(r);
    });

    let dl = StdInstant::now() + Duration::from_secs(10);
    while !entered.load(Ordering::SeqCst) {
        assert!(StdInstant::now() < dl, "timed out waiting for slow put entry");
        std::thread::sleep(Duration::from_millis(2));
    }
    std::thread::sleep(Duration::from_millis(25));
    let _ = app.block_on(sup.cmd.ask(SupervisionCmd::GetState));

    let mid_snap: DiagSnapshot = app
        .block_on(diag_client.ask(DiagInspectReq))
        .expect("block_on")
        .expect("mid diag outer")
        .expect("mid diag inner");
    let mid_mf = mid_snap
        .module_facts
        .modules
        .get("perm-guest")
        .expect("mid ModuleFacts[perm-guest]");
    assert!(
        mid_mf.waiting_on.as_deref().is_some_and(|w| w.contains("store/Put@2")),
        "mid-call victim ModuleFacts.waiting_on must point at store/Put@2, got {:?}",
        mid_mf.waiting_on
    );
    assert!(
        mid_mf.in_call_ms >= 15,
        "mid-call victim in_call_ms must reflect waited call (>= 15 ms), got {}",
        mid_mf.in_call_ms
    );
    assert!(
        mid_mf.waiting_turn_ms < 25,
        "victim waiting on slow provider must not report high worker-queue waiting_turn_ms, got {}",
        mid_mf.waiting_turn_ms
    );

    can_finish.store(true, Ordering::SeqCst);
    let put_res = done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("slow put finished")
        .expect("transport")
        .expect("inner");
    assert_eq!(put_res, PermGuestReply::Ack);

    let _ = app.block_on(sup.cmd.ask(SupervisionCmd::GetState));
    let _ = app.block_on(sup.slot_facts_req.ask(SlotFactsReq));
    let post_snap: DiagSnapshot = app
        .block_on(diag_client.ask(DiagInspectReq))
        .expect("block_on")
        .expect("post diag outer")
        .expect("post diag inner");
    let put_slot = post_snap
        .slot_facts
        .slots
        .values()
        .find(|s| s.kind == "store/Put@2")
        .expect("SlotFacts[store/Put@2]");
    assert!(
        put_slot.max_call_ms >= 50,
        "SlotFacts[store/Put@2].max_call_ms must be >= 50 ms, got {}",
        put_slot.max_call_ms
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/TinyQueue@1", key = (), reply = ())]
struct TinyQueueMsg(u32);

#[test]
fn wall_clock_handle_post_event_diag_and_reader_attributed_failures() {
    let (builder, wall_handle) = Runtime::builder()
        .native_workers(2)
        .module_workers(2)
        .main_external(false)
        .with_wall_clock_handle();
    let app = builder.build();

    let (_hc, core) = app
        .add(
            CorePlugins::default()
                .memory_budget(64 << 20)
                .with_supervision(SupervisionConfig::default()),
            (),
        )
        .expect("CorePlugins");
    let loader = core.loader.expect("loader");
    let sup = core.supervision.expect("supervision");
    let host = loader.host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));

    let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
    let hold_rx_mx = Arc::new(parking_lot::Mutex::new(hold_rx));
    struct TinyPlugin(Arc<parking_lot::Mutex<std::sync::mpsc::Receiver<()>>>);
    impl Plugin for TinyPlugin {
        type Face = To<TinyQueueMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<TinyQueueMsg>, SetupError> {
            let rx = self.0;
            let q = s.message::<TinyQueueMsg>(());
            s.actor(
                move |_m: In<TinyQueueMsg>| {
                    let _ = rx.lock().recv_timeout(Duration::from_millis(150));
                },
                q,
            );
            Ok(q)
        }
    }
    let (_ht, tiny_q) = app.add(TinyPlugin(hold_rx_mx), ()).expect("TinyPlugin");
    let mut saw_full = false;
    for i in 0..320u32 {
        if matches!(tiny_q.try_send(TinyQueueMsg(i)), Err(CallError::Full)) {
            saw_full = true;
            break;
        }
    }
    assert!(saw_full, "bounded mailbox must reject with CallError::Full");
    for _ in 0..320 {
        let _ = hold_tx.send(());
    }

    // Event 1: Jump wall clock on real multi-threaded runtime via `WallClockHandle`.
    let wall_before = app.wall_now_ns();
    wall_handle.jump_by_ns(3_600_000_000_000);
    let wall_after = app.wall_now_ns();
    assert!(wall_after - wall_before >= 3_500_000_000_000);
    assert_eq!(wall_handle.wall_jumps(), 1);

    // Event 2 & 3: Reader-attributed `decode_failures` and `face_denials`.
    let (_hf, feeds) = app.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    let _ = app
        .block_on(feeds.set_corrupt.ask(SetCorruptBytes(vec![0xDE, 0xAD])))
        .unwrap();

    grant_perm_guest_base(host.grants(), "reader-mod");
    host.grants()
        .grant_kind::<CorruptTargetState>("reader-mod", Dir::Read, None, "test")
        .unwrap();
    host.grants()
        .grant_kind::<ShapeMismatchHostState>("reader-mod", Dir::Read, None, "test")
        .unwrap();

    let engine = wt_engine(WtConfig::default()).expect("WtEngine");
    let arr = Arrangement::for_runtime(&app);
    let guest_wasm = wasm("test-perm-guest");
    let loaded_reader = host
        .load(&guest_wasm, &engine, &arr, load_opts("reader-mod"))
        .expect("load reader-mod");
    assert_eq!(
        wait_mod_real(
            &host,
            &loaded_reader.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        ),
        ModStatus::Running
    );
    let (_hshape, ()) = app
        .add(ShapeMismatchProvider, "shape-prov")
        .expect("mount ShapeMismatchProvider");
    let (_hrc, reader_cmd) = app
        .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "reader-mod")
        .expect("reader cmd");
    let dec_res = ask_guest_app(&app, &reader_cmd, PermGuestCmd::ReadCorruptState);
    assert!(matches!(dec_res, Err(CallError::Decode(_))));
    let shape_res = ask_guest_app(&app, &reader_cmd, PermGuestCmd::OpenMismatchedShape);
    assert!(matches!(
        shape_res,
        Err(CallError::Refused(r)) if r.reason == RefusalReason::ShapeFingerprintMismatch
    ));

    // Load diagnostic module AFTER all three events have already happened.
    let diag_wasm = wasm("test-facts-diag");
    grant_diag_reads(host.grants(), "late-diag");
    let loaded_diag = host
        .load(&diag_wasm, &engine, &arr, load_opts("late-diag"))
        .expect("load late-diag");
    assert_eq!(
        wait_mod_real(
            &host,
            &loaded_diag.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        ),
        ModStatus::Running
    );
    let _ = app.block_on(sup.cmd.ask(SupervisionCmd::GetState));
    let _ = app.block_on(sup.slot_facts_req.ask(SlotFactsReq));
    std::thread::sleep(Duration::from_millis(20));

    let (_hd, diag_client) = app
        .add(ExtClientPlugin::<DiagInspectReq>(std::marker::PhantomData), "late-diag")
        .expect("late-diag client");
    let snap: DiagSnapshot = app
        .block_on(diag_client.ask(DiagInspectReq))
        .expect("block_on")
        .expect("late diag outer")
        .expect("late diag inner");

    assert!(snap.clock_facts.wall_jumps >= 1 && snap.clock_facts.last_jump_ns == 3_600_000_000_000);
    assert!(
        snap.slot_facts
            .slots
            .values()
            .any(|s| s.kind == "ext/TinyQueue@1" && s.drops_full >= 1)
    );
    let reader_mf = snap
        .module_facts
        .modules
        .get("reader-mod")
        .expect("ModuleFacts[reader-mod]");
    assert!(reader_mf.decode_failures >= 1);
    assert!(reader_mf.face_denials >= 1);
    let diag_mf = snap
        .module_facts
        .modules
        .get("late-diag")
        .expect("ModuleFacts[late-diag]");
    assert_eq!(diag_mf.decode_failures, 0);
    assert_eq!(diag_mf.face_denials, 0);
}
