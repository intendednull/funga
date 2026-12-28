//! Mixed-sender batch items, named timer survival across restarts and cancellation on unload,
//! immediate timer refusal without a clock grant, unknown ABI flags and revoked family ops,
//! missing-import key hints, strict WASM memory caps across swaps, author helpers, and
//! watcher-gated `order_seq` ordering on exporter rebirth and late attach.

use funga_stroma::{
    Batch, CallError, Ctx, FamilySlot, In, Key, Message, OptWatch, Plugin, Read, RefusalReason, Reply, Runtime, Setup,
    SetupError, State, StateSlot, To, Watch,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::decl::{cap_wasm_memory_max_bytes, read_module, sha256_hex, wasm_memory_max_pages};
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::module::{ModRestart, ModStatus};
use funga_stroma_host::perm::{Dir, UserOnlyPolicy};
use module_tests::fake_store::FakeStorePlugin;
use module_tests::perm_harness::{
    ExtClientPlugin, ExtFeedsPlugin, ExtStateReaderPlugin, SteppedHostHarness, ask_guest, ask_guest_app,
    grant_perm_guest_base, load_opts, swap_staged_blocking, wait_mod_real, wait_mod_stepped,
};
use module_tests::real::TestHostEnv;
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant as StdInstant};
use test_perm_types::{
    GuestTimerState, MixBatchHold, MixBatchMsg, MixBatchState, OptFamRow, OptFeedState, PermGuestCmd, PermGuestReply,
    PermReqCmd, RecordedBatch, ReqBackendPing, ReqFeedState, SiblingEv, StoreGet,
};

#[test]
fn mixed_sender_batch_items_native_stepped_and_wasmtime() {
    let h = SteppedHostHarness::new(710);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    for req_caller in ["caller-a", "caller-b"] {
        h.host
            .grants()
            .grant(req_caller, "core/Now@1", Dir::Service, None, "test");
        h.host
            .grants()
            .grant(req_caller, "core/RandomBytes@1", Dir::Service, None, "test");
        h.host
            .grants()
            .grant_kind::<ReqBackendPing>(req_caller, Dir::Call, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<MixBatchMsg>(req_caller, Dir::Call, None, "test")
            .unwrap();
    }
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
        .grant("perm-guest", "core/Now@1", Dir::Service, None, "test");

    let guest_wasm = wasm("test-perm-guest");
    let req_wasm = wasm("test-perm-req");
    let m_guest = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("perm-guest"))
        .unwrap();
    let m_a = h
        .host
        .load(&req_wasm, &h.engine, &h.arr, load_opts("caller-a"))
        .unwrap();
    let m_b = h
        .host
        .load(&req_wasm, &h.engine, &h.arr, load_opts("caller-b"))
        .unwrap();
    for m in [&m_guest.m, &m_a.m, &m_b.m] {
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
    }

    let (_hh, hold_to) =
        h.rt.add(ExtClientPlugin::<MixBatchHold>(std::marker::PhantomData), "perm-guest")
            .unwrap();
    let (_hm, nat_mix_to) =
        h.rt.add(
            {
                struct DirectMixClient;
                impl Plugin for DirectMixClient {
                    type Face = To<MixBatchMsg>;
                    fn build(self, _k: Key, s: &mut Setup) -> Result<To<MixBatchMsg>, SetupError> {
                        Ok(s.import_message::<MixBatchMsg>(()))
                    }
                }
                DirectMixClient
            },
            (),
        )
        .unwrap();
    let (_ha, cmd_a) =
        h.rt.add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "caller-a")
            .unwrap();
    let (_hb, cmd_b) =
        h.rt.add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "caller-b")
            .unwrap();
    let (_hs, mix_state) =
        h.rt.add(
            ExtStateReaderPlugin::<MixBatchState>(std::marker::PhantomData),
            "perm-guest",
        )
        .unwrap();

    // Hold the group busy for 80ms while `caller-a`, native host, and `caller-b` enqueue into one batch.
    let hold_bg = hold_to;
    h.rt.spawn_background("hold-mix-group", async move {
        let _ = hold_bg.ask(MixBatchHold(80)).await;
    });
    h.settle();
    let cmd_a_bg = cmd_a;
    let cmd_b_bg = cmd_b;
    h.rt.spawn_background("send-a", async move {
        let _ = cmd_a_bg.ask(PermReqCmd::SendMixBatch(vec!["from-a".into()])).await;
    });
    h.settle();
    nat_mix_to
        .try_send(MixBatchMsg {
            tag: "from-native".into(),
        })
        .expect("native tell");
    h.rt.spawn_background("send-b", async move {
        let _ = cmd_b_bg.ask(PermReqCmd::SendMixBatch(vec!["from-b".into()])).await;
    });
    h.settle();

    let _ = h.rt.advance_by(Duration::from_millis(100), 10_000);
    h.settle();

    let recorded = mix_state.get().unwrap().expect("MixBatchState");
    let mixed: &RecordedBatch = recorded
        .batches
        .iter()
        .find(|b| b.items.len() == 3)
        .unwrap_or_else(|| panic!("expected 3-item coalesced mixed batch, got {recorded:?}"));
    assert_eq!(
        mixed.ctx_sender, None,
        "Ctx::sender_module_name() must return None on mixed batch"
    );
    assert!(
        mixed.ctx_try_sender.is_err(),
        "Ctx::try_sender_module_name() must fail closed on mixed batch"
    );
    assert_eq!(mixed.items[0].sender_module.as_deref(), Some("caller-a"));
    assert_eq!(mixed.items[0].tag, "from-a");
    assert_eq!(mixed.items[1].sender_module, None);
    assert_eq!(mixed.items[1].tag, "from-native");
    assert_eq!(mixed.items[2].sender_module.as_deref(), Some("caller-b"));
    assert_eq!(mixed.items[2].tag, "from-b");

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "nat/BatchCheck@1", key = (), reply = ())]
    struct NatCheck(String);
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "nat/BatchOut@1", key = ())]
    struct NatOut(Vec<(Option<String>, String)>);

    struct NatBatchPlugin;
    impl Plugin for NatBatchPlugin {
        type Face = (To<NatCheck>, Read<NatOut>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let p = s.message::<NatCheck>(());
            let st = s.state::<NatOut>(());
            s.group(st).on(p, |b: Batch<NatCheck>, out: &mut NatOut, _ctx: Ctx| {
                let senders: Vec<(Option<&str>, u64)> = b.iter_senders().collect();
                assert_eq!(senders.len(), b.len());
                for (msg, sender_mod, _actor) in b.iter_with_sender() {
                    out.0.push((sender_mod.map(str::to_owned), msg.0.clone()));
                }
            });
            Ok((p, st.read_only()))
        }
    }
    let (_hnb, (np_to, np_out)) = h.rt.add(NatBatchPlugin, ()).unwrap();
    np_to.try_send(NatCheck("x".into())).unwrap();
    np_to.try_send(NatCheck("y".into())).unwrap();
    h.settle();
    assert_eq!(
        np_out.get().unwrap().unwrap().0,
        vec![(None, "x".into()), (None, "y".into())]
    );

    // Real-mode multi-origin native `Batch<MixBatchMsg>` receiver leg.
    {
        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hrf, _rfeeds) = env.app.add(ExtFeedsPlugin, ()).unwrap();
        for rc in ["real-caller-a", "real-caller-b"] {
            env.host.grants().grant(rc, "core/Now@1", Dir::Service, None, "test");
            env.host
                .grants()
                .grant(rc, "core/RandomBytes@1", Dir::Service, None, "test");
            env.host
                .grants()
                .grant_kind::<ReqBackendPing>(rc, Dir::Call, None, "test")
                .unwrap();
            env.host
                .grants()
                .grant_kind::<MixBatchMsg>(rc, Dir::Call, None, "test")
                .unwrap();
        }
        let hold_entered = Arc::new(AtomicBool::new(false));
        let hold_rel = funga_stroma_core::notify::Notify::new();
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "nat/RealMixOut@1", key = ())]
        struct RealMixOut(Vec<(Option<String>, String)>);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "nat/RealMixHold@1", key = (), reply = ())]
        struct RealMixHold;
        struct RealNatMixPlugin {
            entered: Arc<AtomicBool>,
            rel: Arc<funga_stroma_core::notify::Notify>,
        }
        impl Plugin for RealNatMixPlugin {
            type Face = (To<RealMixHold>, To<MixBatchMsg>, Read<RealMixOut>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let hold = s.private_message::<RealMixHold>(());
                let msg = s.message::<MixBatchMsg>(());
                let st = s.state::<RealMixOut>(());
                let ent = self.entered;
                let rel = self.rel;
                s.group(st)
                    .on(hold, move |_m: In<RealMixHold>, _st: &mut RealMixOut| {
                        let ent = ent.clone();
                        let rel = rel.clone();
                        async move {
                            let mut l = rel.listener();
                            ent.store(true, Ordering::SeqCst);
                            l.changed().await;
                            Reply(())
                        }
                    })
                    .on(msg, |b: Batch<MixBatchMsg>, out: &mut RealMixOut, ctx: Ctx| {
                        if b.len() > 1 {
                            assert_eq!(ctx.sender_module_name(), None);
                            assert!(ctx.try_sender_module_name().is_err());
                        }
                        for (m, sm, _aid) in b.iter_with_sender() {
                            out.0.push((sm.map(str::to_owned), m.tag.clone()));
                        }
                    });
                s.export("perm-guest/MixBatch@1", msg);
                Ok((hold, msg, st.read_only()))
            }
        }
        let (_hrm, (rm_hold, rm_msg, rm_out)) = env
            .app
            .add(
                RealNatMixPlugin {
                    entered: hold_entered.clone(),
                    rel: hold_rel.clone(),
                },
                "real-nat-mix",
            )
            .unwrap();
        let r_a = env
            .host
            .load(&req_wasm, &env.engine, &env.arr, load_opts("real-caller-a"))
            .unwrap();
        let r_b = env
            .host
            .load(&req_wasm, &env.engine, &env.arr, load_opts("real-caller-b"))
            .unwrap();
        for m in [&r_a.m, &r_b.m] {
            assert_eq!(
                wait_mod_real(
                    &env.host,
                    m,
                    |s| matches!(s, ModStatus::Running),
                    Duration::from_secs(10)
                ),
                ModStatus::Running
            );
        }
        let (_hca, r_cmd_a) = env
            .app
            .add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "real-caller-a")
            .unwrap();
        let (_hcb, r_cmd_b) = env
            .app
            .add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "real-caller-b")
            .unwrap();
        env.app.spawn_background("hold-real-nat-mix", async move {
            let _ = rm_hold.ask(RealMixHold).await;
        });
        let dl = StdInstant::now() + Duration::from_secs(10);
        while !hold_entered.load(Ordering::SeqCst) {
            assert!(StdInstant::now() < dl);
            std::thread::sleep(Duration::from_millis(2));
        }
        let _ = env
            .app
            .block_on(r_cmd_a.ask(PermReqCmd::SendMixBatch(vec!["ra".into()])))
            .unwrap();
        rm_msg.try_send(MixBatchMsg { tag: "rnat".into() }).unwrap();
        let _ = env
            .app
            .block_on(r_cmd_b.ask(PermReqCmd::SendMixBatch(vec!["rb".into()])))
            .unwrap();
        hold_rel.notify();
        let dl2 = StdInstant::now() + Duration::from_secs(10);
        loop {
            if let Ok(Some(v)) = rm_out.get()
                && v.0.len() == 3
            {
                assert_eq!(
                    v.0,
                    vec![
                        (Some("real-caller-a".into()), "ra".into()),
                        (None, "rnat".into()),
                        (Some("real-caller-b".into()), "rb".into()),
                    ]
                );
                break;
            }
            assert!(StdInstant::now() < dl2, "timed out waiting for RealMixOut");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[test]
fn named_timers_survive_host_restart_and_crash_restart_and_cancel_on_unload() {
    let h = SteppedHostHarness::new(711);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    grant_perm_guest_base(h.host.grants(), "timer-mod");
    h.host
        .grants()
        .grant("timer-mod", "core/Now@1", Dir::Service, None, "test");

    let guest_wasm = wasm("test-perm-guest");
    let mut opts = load_opts("timer-mod");
    opts.restart = ModRestart {
        max: 4,
        base: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
        ..Default::default()
    };
    let loaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, opts)
        .expect("load timer-mod");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );

    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "timer-mod")
            .unwrap();
    let (_ht, timer_st) =
        h.rt.add(
            ExtStateReaderPlugin::<GuestTimerState>(std::marker::PhantomData),
            "timer-mod",
        )
        .unwrap();

    // 1. `Host::restart`: remaining deadline preserved across restart.
    let t_start_ms = h.rt.now().0 / 1_000_000;
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ArmNamedTimer {
            key: "t-restart".into(),
            delay_ms: 100,
            tag: "after-host-restart".into(),
        },
    )
    .unwrap();
    let _ = h.rt.advance_by(Duration::from_millis(40), 4_000);
    assert!(timer_st.get().unwrap().unwrap().fires.is_empty());

    h.host.restart(&loaded.m, "in-place-restart");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let now_after_restart_ms = h.rt.now().0 / 1_000_000;
    let elapsed_so_far = now_after_restart_ms.saturating_sub(t_start_ms);
    if elapsed_so_far < 85 {
        let _ = h.rt.advance_by(Duration::from_millis(85 - elapsed_so_far), 4_000);
        assert!(
            timer_st.get().unwrap().unwrap().fires.is_empty(),
            "named timer must not fire before remaining deadline (~100ms total)"
        );
    }
    let _ = h.rt.advance_by(Duration::from_millis(25), 4_000);
    let ts1 = timer_st.get().unwrap().unwrap();
    assert_eq!(ts1.fires.len(), 1);
    assert_eq!(ts1.fires[0].0, "after-host-restart");
    assert!(
        ts1.fires[0].1 >= t_start_ms + 95 && ts1.fires[0].1 <= t_start_ms + 120,
        "remaining time preserved across Host::restart (armed at {t_start_ms}ms, fired at {}ms)",
        ts1.fires[0].1
    );
    assert!(ts1.restarts_observed >= 1);

    // 2. Crash-restart preserves pending named timer.
    let t2_start_ms = h.rt.now().0 / 1_000_000;
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ArmNamedTimer {
            key: "t-crash".into(),
            delay_ms: 100,
            tag: "after-crash-restart".into(),
        },
    )
    .unwrap();
    let _ = h.rt.advance_by(Duration::from_millis(35), 4_000);
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::CrashNow);
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 40),
        ModStatus::Running
    );
    let _ = h.rt.advance_by(Duration::from_millis(75), 4_000);
    let ts2 = timer_st.get().unwrap().unwrap();
    assert!(
        ts2.fires
            .iter()
            .any(|(tag, at)| tag == "after-crash-restart" && *at >= t2_start_ms + 95),
        "named timer must survive crash-restart with remaining deadline preserved: {ts2:?}"
    );

    // 3. Per-sub-plugin timer key isolation.
    let _ = ask_guest(&h.rt, &cmd, PermGuestCmd::ArmIsolatedSubTimers { delay_ms: 40 }).unwrap();
    let _ = h.rt.advance_by(Duration::from_millis(50), 4_000);
    let ts3 = timer_st.get().unwrap().unwrap();
    assert!(
        !ts3.fires.iter().any(|(tag, _)| tag == "sub-a"),
        "cancelled sub-a timer must not fire: {ts3:?}"
    );
    assert!(
        ts3.fires.iter().any(|(tag, _)| tag == "sub-b"),
        "sibling sub-b timer with identical key must still fire: {ts3:?}"
    );

    // 4. `Host::unload` cancels pending named timers cleanly with zero post-unload fires.
    let fires_before_unload = h.host.module_facts(&loaded.m).timers_fired;
    let _ = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ArmNamedTimer {
            key: "t-unload".into(),
            delay_ms: 40,
            tag: "must-never-fire".into(),
        },
    )
    .unwrap();
    let _ = h.host.unload(&loaded.m, Duration::from_millis(50));
    h.settle();
    let sys_after_unload = h.rt.host_system();
    let dropped_after_unload = sys_after_unload.ledger.dropped.load(Ordering::Relaxed);
    let failed_after_unload = sys_after_unload.ledger.failed.load(Ordering::Relaxed);
    let _ = h.rt.advance_by(Duration::from_millis(100), 4_000);
    h.settle();
    assert_eq!(h.host.module_facts(&loaded.m).timers_fired, fires_before_unload);
    assert_eq!(
        sys_after_unload.ledger.dropped.load(Ordering::Relaxed),
        dropped_after_unload
    );
    assert_eq!(
        sys_after_unload.ledger.failed.load(Ordering::Relaxed),
        failed_after_unload
    );
    assert!(
        sys_after_unload
            .detailed_slot_facts()
            .iter()
            .all(|sf| !sf.kind.starts_with("timer-mod/"))
    );
}

#[test]
fn immediate_sync_refusal_of_all_timer_forms_without_clock_grant() {
    let h = SteppedHostHarness::new(712);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    grant_perm_guest_base(h.host.grants(), "no-clock");

    let guest_wasm = wasm("test-perm-guest");
    let loaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("no-clock"))
        .expect("load no-clock");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "no-clock")
            .unwrap();

    for check in [
        PermGuestCmd::ArmNamedTimer {
            key: "k".into(),
            delay_ms: 50,
            tag: "t".into(),
        },
        PermGuestCmd::TrySleepImmediate { ms: 50 },
        PermGuestCmd::TryPeriodicImmediate { ms: 50 },
    ] {
        let res = ask_guest(&h.rt, &cmd, check.clone());
        assert!(
            matches!(res, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NoGrant),
            "(NoGrant): {check:?} must fail immediately with Refused(NoGrant), got {res:?}"
        );
    }
    for every in [false, true] {
        let res = ask_guest(&h.rt, &cmd, PermGuestCmd::TryMountSetupTimer { every, ms: 50 }).unwrap();
        match res {
            PermGuestReply::Text(msg) => assert!(
                msg.contains("core/Now@1") || msg.contains("NoGrant") || msg.contains("refused"),
                "setup timer (every={every}) must fail setup without clock grant, got {msg}"
            ),
            other => panic!("expected SetupError text for setup timer (every={every}), got {other:?}"),
        }
    }

    h.host
        .grants()
        .grant("no-clock", "core/Now@1", Dir::Service, None, "test");
    h.host.grants().revoke("no-clock", "core/Now@1", Dir::Service);
    for check in [
        PermGuestCmd::ArmNamedTimer {
            key: "k".into(),
            delay_ms: 50,
            tag: "t".into(),
        },
        PermGuestCmd::TrySleepImmediate { ms: 50 },
        PermGuestCmd::TryPeriodicImmediate { ms: 50 },
    ] {
        let res = ask_guest(&h.rt, &cmd, check.clone());
        assert!(
            matches!(res, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::Revoked),
            "(Revoked): {check:?} must fail immediately with Refused(Revoked), got {res:?}"
        );
    }
}

#[test]
fn unknown_abi_flags_foreign_private_and_revoked_family_ops() {
    let h = SteppedHostHarness::new(713);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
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
        .grant_kind::<OptFamRow>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<OptFamRow>("perm-guest", Dir::Subscribe, None, "test")
        .unwrap();

    let guest_wasm = wasm("test-perm-guest");
    let loaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("perm-guest"))
        .expect("load perm-guest");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
            .unwrap();

    let bad_slot_flags = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::CheckRawSlotFlags {
            kind: "$module/Tmp@1".into(),
            shape: 0,
            flags: 0x8000,
        },
    );
    assert!(bad_slot_flags.is_err(), "unknown slot_fp flag bit must be refused");

    let foreign_priv = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::CheckRawSlotFlags {
            kind: "other-mod/Secret@1".into(),
            shape: 0,
            flags: 1,
        },
    );
    assert!(
        foreign_priv.is_err(),
        "private slot claiming foreign module namespace must be refused: {foreign_priv:?}"
    );

    let bad_fam_flags = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::CheckRawFamilyOpenFlags {
            kind: "ext/OptFamRow@1".into(),
            flags: 0x4000,
        },
    );
    assert!(
        bad_fam_flags.is_err(),
        "unknown family_open_fp flag bit must be refused"
    );

    let bad_range_flags = ask_guest(&h.rt, &cmd, PermGuestCmd::CheckRawRangeFlags { flags: 0x100 });
    assert!(
        bad_range_flags.is_err(),
        "unknown FamilyRangeQuery flag bit must be refused"
    );

    h.host
        .grants()
        .revoke_kind::<OptFamRow>("perm-guest", Dir::Read)
        .unwrap();
    h.host
        .grants()
        .revoke_kind::<OptFamRow>("perm-guest", Dir::Subscribe)
        .unwrap();
    h.settle();

    let rev_res = ask_guest(&h.rt, &cmd, PermGuestCmd::CheckRevokedFamilyOps).unwrap();
    match rev_res {
        PermGuestReply::RevokedFamily(rep) => {
            assert_eq!(rep.len_err, Some(RefusalReason::Revoked), "family_len: {rep:?}");
            assert_eq!(rep.range_err, Some(RefusalReason::Revoked), "family_range: {rep:?}");
            assert_eq!(rep.changes_err, Some(RefusalReason::Revoked), "family_changes: {rep:?}");
            assert_eq!(rep.list_err, Some(RefusalReason::Revoked), "family_list: {rep:?}");
            assert_eq!(rep.keys_err, Some(RefusalReason::Revoked), "family_keys: {rep:?}");
            assert_eq!(rep.open_fp_err, Some(RefusalReason::Revoked), "family_open_fp: {rep:?}");
            assert_eq!(rep.spawn_err, Some(RefusalReason::Revoked), "spawn(FAMILY): {rep:?}");
        }
        other => panic!("expected PermGuestReply::RevokedFamily, got {other:?}"),
    }
}

#[test]
fn missing_import_hint_and_strict_wasm_memory_cap_across_swaps() {
    let h = SteppedHostHarness::new(714);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");

    // 1. Missing-import diagnostic lists granted key `"main"` while never leaking ungranted `"secret-tenant-42"`.
    let (_hs_main, _) = h.rt.add(FakeStorePlugin::memory(), "main").expect("main fake store");
    let (_hs_secret, _) =
        h.rt.add(FakeStorePlugin::memory(), "secret-tenant-42")
            .expect("foreign tenant fake store");
    let host_full_hint =
        h.rt.host_system()
            .existing_exports_hint("store/Get@1")
            .expect("host hint");
    assert!(
        host_full_hint.contains("main") && host_full_hint.contains("secret-tenant-42"),
        "host-side existing_exports_hint must see all registered keys: {host_full_hint}"
    );

    grant_perm_guest_base(h.host.grants(), "perm-guest");
    h.host
        .grants()
        .grant_kind_key::<StoreGet>("perm-guest", &"main".into(), Dir::Call, None, "test")
        .unwrap();
    let guest_wasm = wasm("test-perm-guest");
    let loaded_guest = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("perm-guest"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded_guest.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
            .unwrap();
    let hint_reply = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::CheckMissingImportHint {
            key: "wrong-store-key".into(),
        },
    )
    .unwrap();
    match hint_reply {
        PermGuestReply::Text(msg) => {
            assert!(
                msg.contains("main"),
                "missing-import diagnostic must list granted key `main`, got: {msg}"
            );
            assert!(
                !msg.contains("secret-tenant-42"),
                "missing-import diagnostic must not leak ungranted foreign key `secret-tenant-42`: {msg}"
            );
        }
        other => panic!("expected PermGuestReply::Text, got {other:?}"),
    }

    // 2. Strict memory cap preserved across `load`, `swap_staged_async`, `Host::swap`, `Host::swap_staged`,
    //    plus metadata rollback on failed swap.
    let _ = h.host.unload(&loaded_guest.m, Duration::from_millis(50));
    h.settle();
    assert_eq!(
        wasm_memory_max_pages(&guest_wasm).expect("parse raw guest memory max"),
        vec![None],
        "raw test-perm-guest must have unbounded WASM memory section"
    );
    let capped_wasm = cap_wasm_memory_max_bytes(&guest_wasm, 2 * 1024 * 1024).expect("cap 2 MiB");
    assert!(read_module(&capped_wasm).is_ok());
    assert_eq!(
        wasm_memory_max_pages(&capped_wasm).expect("parse capped guest memory max"),
        vec![Some(32)]
    );

    grant_perm_guest_base(h.host.grants(), "strict-guest");
    let mut strict_opts = load_opts("strict-guest");
    strict_opts.strict = Some(true);
    strict_opts.soft = Some(2 * 1024 * 1024);
    let loaded_strict = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, strict_opts)
        .expect("load strict-guest");
    assert_eq!(
        wait_mod_stepped(
            &h.rt,
            &h.host,
            &loaded_strict.m,
            |s| matches!(s, ModStatus::Running),
            30
        ),
        ModStatus::Running
    );
    assert_eq!(loaded_strict.m.instantiated_memory_max_pages(), Some(32));
    let (_hsc, strict_cmd) =
        h.rt.add(
            ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData),
            "strict-guest",
        )
        .unwrap();
    let assert_strict_grow_capped = |rt: &Runtime, c: &To<PermGuestCmd>, ctx_label: &str| {
        let grow_res = ask_guest(rt, c, PermGuestCmd::GrowMemoryPages { delta_pages: 64 }).unwrap();
        match grow_res {
            PermGuestReply::MemoryGrow {
                prev_pages,
                current_pages,
            } => {
                assert_eq!(
                    prev_pages, -1,
                    "({ctx_label}): memory.grow(64) beyond strict 32-page cap must fail (-1), got {prev_pages}"
                );
                assert!(
                    current_pages <= 32,
                    "({ctx_label}): linear memory size must remain <= 32 pages, got {current_pages}"
                );
            }
            other => panic!("expected PermGuestReply::MemoryGrow ({ctx_label}), got {other:?}"),
        }
    };
    assert_strict_grow_capped(&h.rt, &strict_cmd, "initial load");

    let staged_unbounded = StagedModule::compile(&guest_wasm, &h.engine).expect("compile unbounded staged");
    swap_staged_blocking(&h.rt, &h.host, &loaded_strict.m, staged_unbounded)
        .expect("swap_staged_async unbounded into strict-guest");
    h.settle();
    assert_eq!(loaded_strict.m.instantiated_memory_max_pages(), Some(32));
    assert_strict_grow_capped(&h.rt, &strict_cmd, "after swap_staged_async");

    // Failed swap must not overwrite `wasm_sha256` or `declared_version`.
    let _ = h.host.unload(&loaded_strict.m, Duration::from_millis(50));
    h.settle();
    let expected_guest_sha = sha256_hex(&guest_wasm);
    let bad_opt_wasm = wasm("test-bad-opt");
    for dir in [Dir::Read, Dir::Subscribe] {
        h.host
            .grants()
            .grant_kind::<ReqFeedState>("bad-opt-watch", dir, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<OptFeedState>("bad-opt-watch", dir, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<OptFamRow>("bad-opt-watch", dir, None, "test")
            .unwrap();
    }
    h.host
        .grants()
        .grant("bad-opt-watch", "perm-guest/MixBatch@1", Dir::Serve, None, "test");
    h.host
        .grants()
        .grant("bad-opt-watch", "bad-opt/BadTrig@1", Dir::Serve, None, "test");
    let m_meta = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("bad-opt-watch"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &m_meta.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let staged_bad = StagedModule::compile(&bad_opt_wasm, &h.engine).unwrap();
    let failed_swap = swap_staged_blocking(&h.rt, &h.host, &m_meta.m, staged_bad);
    assert!(failed_swap.is_err(), "swapping broken setup binary must fail");
    let mf_after_bad_swap = h.host.module_facts(&m_meta.m);
    assert_eq!(mf_after_bad_swap.wasm_sha256, expected_guest_sha);
    assert_eq!(mf_after_bad_swap.declared_version, "7.1.0");

    // Synchronous `Host::swap` and `Host::swap_staged` on real-clock Wasmtime.
    {
        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hrf, _rfeeds) = env.app.add(ExtFeedsPlugin, ()).unwrap();
        grant_perm_guest_base(env.host.grants(), "strict-real");
        let mut r_opts = load_opts("strict-real");
        r_opts.strict = Some(true);
        r_opts.soft = Some(2 * 1024 * 1024);
        let r_strict = env.host.load(&guest_wasm, &env.engine, &env.arr, r_opts).unwrap();
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r_strict.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            ),
            ModStatus::Running
        );
        assert_eq!(r_strict.m.instantiated_memory_max_pages(), Some(32));
        let (_hrc, r_cmd) = env
            .app
            .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "strict-real")
            .unwrap();

        env.host
            .swap(&r_strict.m, &guest_wasm, &env.engine)
            .expect("sync Host::swap unbounded into strict-real");
        assert_eq!(r_strict.m.instantiated_memory_max_pages(), Some(32));
        match ask_guest_app(&env.app, &r_cmd, PermGuestCmd::GrowMemoryPages { delta_pages: 64 }).unwrap() {
            PermGuestReply::MemoryGrow {
                prev_pages,
                current_pages,
            } => {
                assert_eq!(prev_pages, -1);
                assert!(current_pages <= 32);
            }
            other => panic!("unexpected reply after Host::swap: {other:?}"),
        }

        let r_staged = StagedModule::compile(&guest_wasm, &env.engine).unwrap();
        env.host
            .swap_staged(&r_strict.m, r_staged)
            .expect("sync Host::swap_staged unbounded into strict-real");
        assert_eq!(r_strict.m.instantiated_memory_max_pages(), Some(32));
        match ask_guest_app(&env.app, &r_cmd, PermGuestCmd::GrowMemoryPages { delta_pages: 64 }).unwrap() {
            PermGuestReply::MemoryGrow {
                prev_pages,
                current_pages,
            } => {
                assert_eq!(prev_pages, -1);
                assert!(current_pages <= 32);
            }
            other => panic!("unexpected reply after Host::swap_staged: {other:?}"),
        }
    }
}

#[test]
fn author_helpers_and_ungranted_optional_examples() {
    let h = SteppedHostHarness::new(715);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    h.host
        .grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Read, None, "test")
        .unwrap();
    h.host
        .grants()
        .grant_kind::<ReqFeedState>("perm-guest", Dir::Subscribe, None, "test")
        .unwrap();
    let guest_wasm = wasm("test-perm-guest");
    let loaded_guest = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("perm-guest"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded_guest.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
            .unwrap();
    let helper_res = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::ExerciseAuthorHelpers {
            rows: vec![("z".into(), 9), ("a".into(), 3), ("m".into(), 5)],
        },
    )
    .unwrap();
    assert_eq!(
        helper_res,
        PermGuestReply::AuthorHelpers {
            in_val_count: 3,
            dep_val: 77,
            all_vals: vec![("a".into(), 3), ("m".into(), 5), ("z".into(), 9)],
            entry_keys: vec!["a".into(), "m".into(), "z".into()],
        }
    );

    // Optional grants omitted for `read-state` and `watch-family` WASM examples (complements `both_ways.rs`).
    {
        use example_read_state::{DashboardSummary, SensorReading};

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "sensor/Reading@1", key = ())]
        struct HostSensorReading {
            celsius_milli: i64,
        }
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "bonus/Offset@1", key = ())]
        struct HostBonusOffset {
            delta_milli: i64,
        }
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "sensor/SetReading@1", key = (), reply = ())]
        struct SetSensor(i64);

        let (_hsens, set_sensor) =
            h.rt.add(
                {
                    struct SensorP;
                    impl Plugin for SensorP {
                        type Face = To<SetSensor>;
                        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                            let st = s.state_with((), HostSensorReading { celsius_milli: 21_500 });
                            let set = s.private_message::<SetSensor>(());
                            s.group(st).on(set, |m: In<SetSensor>, v: &mut HostSensorReading| {
                                v.celsius_milli = m.value().0;
                            });
                            Ok(set)
                        }
                    }
                    SensorP
                },
                "sensor",
            )
            .unwrap();
        let (_hbon, _bonus_slot) =
            h.rt.add(
                {
                    struct BonusP;
                    impl Plugin for BonusP {
                        type Face = StateSlot<HostBonusOffset>;
                        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                            Ok(s.state_with((), HostBonusOffset { delta_milli: 500 }))
                        }
                    }
                    BonusP
                },
                "bonus",
            )
            .unwrap();

        h.host
            .grants()
            .grant_module::<SensorReading>("wasm-read-state", "sensor", Dir::Read, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_module::<SensorReading>("wasm-read-state", "sensor", Dir::Subscribe, None, "test")
            .unwrap();
        let rs_wasm = wasm("read-state");
        let m_rs = h
            .host
            .load(&rs_wasm, &h.engine, &h.arr, load_opts("wasm-read-state"))
            .unwrap();
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &m_rs.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.settle();
        let (_hrs, wasm_sum_rd) =
            h.rt.add(
                ExtStateReaderPlugin::<DashboardSummary>(std::marker::PhantomData),
                "wasm-read-state",
            )
            .unwrap();
        let sum_wasm = wasm_sum_rd.get().unwrap().unwrap();
        assert_eq!(sum_wasm.effective_milli, 21_500);
        assert!(!sum_wasm.bonus_active);
        let _ = set_sensor.try_send(SetSensor(25_000));
        h.settle();
        assert_eq!(wasm_sum_rd.get().unwrap().unwrap().effective_milli, 25_000);
    }

    {
        use example_watch_family::{PeerPresence, RosterView};

        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "peers/Presence@1", key = String)]
        struct HostPeerPresence {
            online: bool,
        }
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "tags/Badge@1", key = String)]
        struct HostTagBadge {
            label: String,
        }
        #[derive(Debug, Clone, PartialEq, Eq, Message)]
        #[message(name = "peers/PutPeer@1", key = (), reply = ())]
        struct PutPeer(String, bool);

        let (_hp, put_peer) =
            h.rt.add(
                {
                    struct PeersP;
                    impl Plugin for PeersP {
                        type Face = To<PutPeer>;
                        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                            let f = s.family_slot::<HostPeerPresence>(());
                            let _ = f.put("alice", HostPeerPresence { online: true });
                            let _ = f.put("bob", HostPeerPresence { online: false });
                            let put = s.private_message::<PutPeer>(());
                            s.actor(
                                |m: In<PutPeer>, fam: FamilySlot<HostPeerPresence>| {
                                    let PutPeer(id, online) = m.into_inner();
                                    let _ = fam.put(id, HostPeerPresence { online });
                                },
                                (put, f),
                            );
                            Ok(put)
                        }
                    }
                    PeersP
                },
                "peers",
            )
            .unwrap();
        let (_htag, _tags_fam) =
            h.rt.add(
                {
                    struct TagsP;
                    impl Plugin for TagsP {
                        type Face = FamilySlot<HostTagBadge>;
                        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                            let f = s.family_slot::<HostTagBadge>(());
                            let _ = f.put("alice", HostTagBadge { label: "vip".into() });
                            Ok(f)
                        }
                    }
                    TagsP
                },
                "tags",
            )
            .unwrap();

        h.host
            .grants()
            .grant_module::<PeerPresence>("wasm-watch-fam", "peers", Dir::Read, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_module::<PeerPresence>("wasm-watch-fam", "peers", Dir::Subscribe, None, "test")
            .unwrap();
        let wf_wasm = wasm("watch-family");
        let m_wf = h
            .host
            .load(&wf_wasm, &h.engine, &h.arr, load_opts("wasm-watch-fam"))
            .unwrap();
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &m_wf.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.settle();
        let (_hwf, wasm_roster) =
            h.rt.add(
                ExtStateReaderPlugin::<RosterView>(std::marker::PhantomData),
                "wasm-watch-fam",
            )
            .unwrap();
        let _ = put_peer.try_send(PutPeer("carol".into(), true));
        h.settle();
        let r_wasm = wasm_roster.get().unwrap().unwrap();
        assert_eq!(r_wasm.online_peers, vec!["alice".to_string(), "carol".to_string()]);
        assert!(!r_wasm.tags_granted);
    }
}

#[test]
fn watcher_gated_order_seq_late_attach_exporter_rebirth_and_table_bridge() {
    // 1. `TableBridge` and `CheckedErasedState` forwarding of `add/remove_order_seq_watcher`.
    {
        use funga_stroma_core::chan::table::{Table, TableBridge};
        use funga_stroma_core::erased::{ErasedState, ErasedTable};

        let h = SteppedHostHarness::new(781);
        let sys = h.rt.host_system().clone();

        let t_cell = Arc::new(
            <funga_stroma_core::chan::state::SharedCell<Table<funga_stroma::Bytes>> as funga_stroma_core::chan::state::CellOps<
                Table<funga_stroma::Bytes>,
            >>::new(sys.rt.clone(), 0),
        );
        funga_stroma_core::chan::state::CellOps::set_mvcc(&*t_cell, sys.mvcc.clone());
        funga_stroma_core::chan::state::CellOps::put(&*t_cell, Table::new(), None);
        let bridge = TableBridge::new(t_cell, std::sync::Weak::new());
        ErasedTable::upsert(&bridge, b"k1", b"v1", None).expect("unwatched table upsert");
        assert_eq!(ErasedState::order_seq(&bridge), 0);

        ErasedState::add_order_seq_watcher(&bridge);
        let seq_after_attach = ErasedState::order_seq(&bridge);
        assert!(seq_after_attach > 0);

        ErasedTable::upsert(&bridge, b"k2", b"v2", None).expect("watched table upsert");
        let seq_after_write = ErasedState::order_seq(&bridge);
        assert!(seq_after_write > seq_after_attach);

        ErasedState::remove_order_seq_watcher(&bridge);
        ErasedTable::upsert(&bridge, b"k3", b"v3", None).expect("post-detach table upsert");
        assert_eq!(ErasedState::order_seq(&bridge), seq_after_write);

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "rebirth/CheckedState@1", key = ())]
        struct CheckedVal(u64);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/SetCheckedState@1", key = (), reply = ())]
        struct SetCheckedVal(u64);
        struct CheckedPub;
        impl Plugin for CheckedPub {
            type Face = To<SetCheckedVal>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let st = s.state::<CheckedVal>(());
                let set = s.private_message::<SetCheckedVal>(());
                s.group(st).on(set, |m: In<SetCheckedVal>, v: &mut CheckedVal| {
                    v.0 = m.value().0;
                });
                s.export("rebirth/CheckedState@1", st);
                Ok(set)
            }
        }
        let (_hc, set_checked) = h.rt.add(CheckedPub, "checked-pub").unwrap();
        let erased_st = funga_stroma_host::native::state(&sys, "rebirth/CheckedState@1", &[]).expect("state");
        set_checked.try_send(SetCheckedVal(42)).unwrap();
        h.settle();
        assert_eq!(erased_st.order_seq(), 0);
        erased_st.add_order_seq_watcher();
        let cs1 = erased_st.order_seq();
        assert!(cs1 > 0);
        set_checked.try_send(SetCheckedVal(99)).unwrap();
        h.settle();
        let cs2 = erased_st.order_seq();
        assert!(cs2 > cs1);
        erased_st.remove_order_seq_watcher();
        set_checked.try_send(SetCheckedVal(123)).unwrap();
        h.settle();
        assert_eq!(erased_st.order_seq(), cs2);
    }

    // 2. Deterministic stepped exporter-rebirth group-watch ordering (native + WASM watchers).
    {
        let h = SteppedHostHarness::new(782);
        struct ReqExporter(u64);
        impl Plugin for ReqExporter {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                let st = s.state_with((), ReqFeedState(self.0));
                s.export("ext/ReqFeed@1", st);
                let ev = s.event::<SiblingEv>(());
                s.export("ext/SiblingEv@1", ev);
                Ok(())
            }
        }
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "rebirth/NatLog@1", key = ())]
        struct NatLog(Vec<String>);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/NatHold@1", key = (), reply = ())]
        struct NatHold(u64);
        #[derive(Debug, Clone, PartialEq, Eq, Message)]
        #[message(name = "rebirth/NatMsg@1", key = (), reply = ())]
        struct NatMsg(String);

        struct NatWatcher;
        impl Plugin for NatWatcher {
            type Face = (To<NatHold>, To<NatMsg>, Read<NatLog>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let rf = s.import_state::<ReqFeedState>(());
                let hold = s.message::<NatHold>(());
                let msg = s.message::<NatMsg>(());
                let log = s.state::<NatLog>(());
                s.group(log)
                    .on(rf, |w: Watch<ReqFeedState>, l: &mut NatLog| {
                        l.0.push(format!("cfg:{}", w.value().0));
                    })
                    .on(hold, |m: In<NatHold>, l: &mut NatLog| {
                        let ms = m.value().0;
                        l.0.push("msg:hold".into());
                        async move {
                            let _ = funga_stroma::sleep(Duration::from_millis(ms)).await;
                            Reply(())
                        }
                    })
                    .on(msg, |m: In<NatMsg>, l: &mut NatLog| {
                        l.0.push(format!("msg:{}", m.value().0));
                    });
                Ok((hold, msg, log.read_only()))
            }
        }

        let (h_exp1, ()) = h.rt.add(ReqExporter(1), "exp-v1").unwrap();
        let (_hnw, (nat_hold, nat_msg, nat_log)) = h.rt.add(NatWatcher, "nat-w").unwrap();

        grant_perm_guest_base(h.host.grants(), "rebirth-wasm-watcher");
        h.host
            .grants()
            .grant_kind::<SiblingEv>("rebirth-wasm-watcher", Dir::Subscribe, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant("rebirth-wasm-watcher", "core/Now@1", Dir::Service, None, "test");
        let guest_wasm = wasm("test-perm-guest");
        let m_wasm_w = h
            .host
            .load(&guest_wasm, &h.engine, &h.arr, load_opts("rebirth-wasm-watcher"))
            .unwrap();
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &m_wasm_w.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.settle();

        let (_hwh, wasm_hold) =
            h.rt.add(
                ExtClientPlugin::<MixBatchHold>(std::marker::PhantomData),
                "rebirth-wasm-watcher",
            )
            .unwrap();
        let (_hwm, wasm_msg) =
            h.rt.add(
                {
                    struct DirectMixImp;
                    impl Plugin for DirectMixImp {
                        type Face = To<MixBatchMsg>;
                        fn build(self, _k: Key, s: &mut Setup) -> Result<To<MixBatchMsg>, SetupError> {
                            Ok(s.import_message::<MixBatchMsg>(()))
                        }
                    }
                    DirectMixImp
                },
                (),
            )
            .unwrap();
        let (_hws, wasm_st) =
            h.rt.add(
                ExtStateReaderPlugin::<MixBatchState>(std::marker::PhantomData),
                "rebirth-wasm-watcher",
            )
            .unwrap();

        assert_eq!(nat_log.get().unwrap().unwrap().0, vec!["cfg:1".to_string()]);
        let wasm_tags_0: Vec<String> = wasm_st
            .get()
            .unwrap()
            .unwrap()
            .batches
            .iter()
            .flat_map(|b| b.items.iter().map(|i| i.tag.clone()))
            .collect();
        assert_eq!(wasm_tags_0, vec!["cfg:1".to_string()]);

        h.rt.spawn_background("nat-hold", async move {
            let _ = nat_hold.ask(NatHold(50)).await;
        });
        h.rt.spawn_background("wasm-hold", async move {
            let _ = wasm_hold.ask(MixBatchHold(50)).await;
        });
        h.settle();

        nat_msg.try_send(NatMsg("m1".into())).unwrap();
        wasm_msg.try_send(MixBatchMsg { tag: "msg:m1".into() }).unwrap();
        h.settle();

        h_exp1.remove();
        h.settle();
        let (_h_exp2, ()) = h.rt.add(ReqExporter(2), "exp-v2").unwrap();
        h.settle();

        let _ = h.rt.advance_by(Duration::from_millis(70), 8_000);
        h.settle();

        let expected_order = vec![
            "cfg:1".to_string(),
            "msg:hold".to_string(),
            "msg:m1".to_string(),
            "cfg:2".to_string(),
        ];
        assert_eq!(nat_log.get().unwrap().unwrap().0, expected_order);
        let wasm_tags_final: Vec<String> = wasm_st
            .get()
            .unwrap()
            .unwrap()
            .batches
            .iter()
            .flat_map(|b| b.items.iter().map(|i| i.tag.clone()))
            .collect();
        assert_eq!(wasm_tags_final, expected_order);
    }

    // 3. Multi-round concurrent multi-threaded late-attach stress (`SnapshotBacking` + `SharedBacking`).
    {
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "rebirth/SnapLate@1", key = ())]
        struct SnapLateState(u64);

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "rebirth/SharedLate@1", key = (), backing = Shared)]
        struct SharedLateState(u64);

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/SetSnap@1", key = (), reply = ())]
        struct SetSnap(u64);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/SetShared@1", key = (), reply = ())]
        struct SetShared(u64);
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/StressHold@1", key = (), reply = ())]
        struct StressHold;
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "rebirth/StressMsg@1", key = (), reply = ())]
        struct StressMsg(u32);
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "rebirth/StressOut@1", key = ())]
        struct StressOut(Vec<String>);

        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));

        struct LateFeeds;
        impl Plugin for LateFeeds {
            type Face = (To<SetSnap>, To<SetShared>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let sn = s.state::<SnapLateState>(());
                let set_sn = s.private_message::<SetSnap>(());
                s.group(sn).on(set_sn, |m: In<SetSnap>, st: &mut SnapLateState| {
                    st.0 = m.value().0;
                    Reply(())
                });
                let sh = s.state::<SharedLateState>(());
                let set_sh = s.private_message::<SetShared>(());
                s.group(sh).on(set_sh, |m: In<SetShared>, st: &mut SharedLateState| {
                    st.0 = m.value().0;
                    Reply(())
                });
                s.export("rebirth/SnapLate@1", sn);
                s.export("rebirth/SharedLate@1", sh);
                Ok((set_sn, set_sh))
            }
        }
        let (_hlf, (set_snap, set_shared)) = env.app.add(LateFeeds, ()).unwrap();

        for round in 0..40u32 {
            let use_shared = round % 2 == 1;
            let mod_tag = format!("late-att-{round}");
            let base_v = u64::from(round + 1) * 100;
            if use_shared {
                let _ = env.app.block_on(set_shared.ask(SetShared(base_v))).unwrap();
            } else {
                let _ = env.app.block_on(set_snap.ask(SetSnap(base_v))).unwrap();
            }

            let entered = Arc::new(AtomicBool::new(false));
            let rel = funga_stroma_core::notify::Notify::new();
            struct LateWatcherPlugin {
                mod_tag: String,
                use_shared: bool,
                entered: Arc<AtomicBool>,
                rel: Arc<funga_stroma_core::notify::Notify>,
            }
            impl Plugin for LateWatcherPlugin {
                type Face = (To<StressHold>, To<StressMsg>, Read<StressOut>);
                fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                    s.bind_grants_module(&self.mod_tag);
                    let hold = s.private_message::<StressHold>(());
                    let msg = s.private_message::<StressMsg>(());
                    let out = s.state::<StressOut>(());
                    let ent = self.entered;
                    let rel = self.rel;
                    if self.use_shared {
                        let opt = s.import_optional_state::<SharedLateState>(());
                        s.group(out)
                            .on_opt_state(opt, |w: OptWatch<SharedLateState>, o: &mut StressOut| {
                                if let Some(v) = w.as_ref() {
                                    o.0.push(format!("st:{}", v.0));
                                }
                            })
                            .on(hold, move |_m: In<StressHold>, _o: &mut StressOut| {
                                let ent = ent.clone();
                                let rel = rel.clone();
                                async move {
                                    let mut l = rel.listener();
                                    ent.store(true, Ordering::SeqCst);
                                    l.changed().await;
                                    Reply(())
                                }
                            })
                            .on(msg, |m: In<StressMsg>, o: &mut StressOut| {
                                o.0.push(format!("m:{}", m.value().0));
                            });
                    } else {
                        let opt = s.import_optional_state::<SnapLateState>(());
                        s.group(out)
                            .on_opt_state(opt, |w: OptWatch<SnapLateState>, o: &mut StressOut| {
                                if let Some(v) = w.as_ref() {
                                    o.0.push(format!("st:{}", v.0));
                                }
                            })
                            .on(hold, move |_m: In<StressHold>, _o: &mut StressOut| {
                                let ent = ent.clone();
                                let rel = rel.clone();
                                async move {
                                    let mut l = rel.listener();
                                    ent.store(true, Ordering::SeqCst);
                                    l.changed().await;
                                    Reply(())
                                }
                            })
                            .on(msg, |m: In<StressMsg>, o: &mut StressOut| {
                                o.0.push(format!("m:{}", m.value().0));
                            });
                    }
                    Ok((hold, msg, out.read_only()))
                }
            }

            let (h_lw, (lw_hold, lw_msg, lw_out)) = env
                .app
                .add(
                    LateWatcherPlugin {
                        mod_tag: mod_tag.clone(),
                        use_shared,
                        entered: entered.clone(),
                        rel: rel.clone(),
                    },
                    format!("lw-{round}"),
                )
                .unwrap();

            env.app.spawn_background("hold-late-stress", async move {
                let _ = lw_hold.ask(StressHold).await;
            });
            let dl = StdInstant::now() + Duration::from_secs(10);
            while !entered.load(Ordering::SeqCst) {
                assert!(StdInstant::now() < dl);
                std::thread::sleep(Duration::from_micros(200));
            }

            for i in 0..16u32 {
                lw_msg.try_send(StressMsg(i)).unwrap();
            }

            let kind_str = if use_shared {
                "rebirth/SharedLate@1"
            } else {
                "rebirth/SnapLate@1"
            };
            env.host.grants().grant(&mod_tag, kind_str, Dir::Read, None, "test");
            env.host
                .grants()
                .grant(&mod_tag, kind_str, Dir::Subscribe, None, "test");
            let set_sn_c = set_snap;
            let set_sh_c = set_shared;
            env.app.spawn_background("concurrent-writer", async move {
                if use_shared {
                    let _ = set_sh_c.try_send(SetShared(base_v + 1));
                } else {
                    let _ = set_sn_c.try_send(SetSnap(base_v + 1));
                }
            });

            rel.notify();

            let dl2 = StdInstant::now() + Duration::from_secs(10);
            loop {
                if let Ok(Some(v)) = lw_out.get()
                    && v.0.len() >= 17
                {
                    let first_st_pos =
                        v.0.iter()
                            .position(|s| s.starts_with("st:"))
                            .expect("st:* delivered after late grant");
                    assert!(
                        first_st_pos >= 16,
                        "concurrency violation in round {round} (shared={use_shared}): unwatched state jumped ahead of pre-existing messages: {:?}",
                        v.0
                    );
                    for (idx, item) in v.0.iter().take(16).enumerate() {
                        assert_eq!(item, &format!("m:{idx}"));
                    }
                    break;
                }
                assert!(
                    StdInstant::now() < dl2,
                    "timed out waiting for late-attach round {round}"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            h_lw.remove();
        }
    }
}
