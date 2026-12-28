//! Permissions, live pause/resume on required revocation, partial optional revocation,
//! setup refusal for required inputs on optional needs, undeclared service import refusal,
//! per-module log rate budgets, and sliding-window rate limits.

use funga_stroma::{
    ActorEnding, CallError, Dep, In, Key, Plugin, Read, RefusalReason, Reply, SettleOutcome, Setup, SetupError, Status,
    Watch, WatchFamily,
};
use funga_stroma_host::decl::read_module;
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::module::{LogBudget, ModStatus};
use funga_stroma_host::perm::{Dir, Grants, MAX_RATE_LIMIT_CALLS, RateLimit, UserOnlyPolicy};
use module_tests::perm_harness::{
    ExtClientPlugin, ExtFeedsPlugin, ExtStateReaderPlugin, PutOptFam, SetOptFeed, SetReqFeed, SteppedHostHarness,
    ask_guest, ask_guest_app, grant_perm_guest_base, load_opts, swap_staged_app_blocking, swap_staged_blocking,
    wait_mod_real, wait_mod_stepped,
};
use module_tests::real::TestHostEnv;
use module_tests::synthetic::{build_undeclared_random_user_wasm, build_undeclared_time_user_wasm};
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant as StdInstant};
use test_perm_types::{
    BurstReport, GroupOptObs, LogFloodCmd, OptBackendCall, OptFamRow, OptFeedState, PartialRevokeObs,
    PartialRevokePlugin, PermGuestCmd, PermGuestReply, PermReqCmd, PermReqState, ReqBackendPing, ReqFeedState,
    SiblingEv, SiblingPing,
};

#[test]
fn required_start_gate_and_live_revoke_pause_resume() {
    let h = SteppedHostHarness::new(701);
    let (_hf, feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    let req_wasm = wasm("test-perm-req");

    // 1. Load with zero required grants -> holds in `WaitingForPermission` without running.
    let loaded = h
        .host
        .load(&req_wasm, &h.engine, &h.arr, load_opts("perm-req"))
        .expect("load perm-req");
    let st0 = wait_mod_stepped(
        &h.rt,
        &h.host,
        &loaded.m,
        |s| matches!(s, ModStatus::WaitingForPermission(_)),
        20,
    );
    match &st0 {
        ModStatus::WaitingForPermission(missing) => {
            assert!(
                missing.iter().any(|x| x.contains("core/Now@1")),
                "missing should list core/Now@1: {missing:?}"
            );
            assert!(
                missing.iter().any(|x| x.contains("core/RandomBytes@1")),
                "missing should list core/RandomBytes@1: {missing:?}"
            );
            assert!(
                missing.iter().any(|x| x.contains("ext/BackendPing@1")),
                "missing should list ext/BackendPing@1: {missing:?}"
            );
            assert!(
                !missing.iter().any(|x| x.contains("MixBatch")),
                "optional need must not block start: {missing:?}"
            );
        }
        other => panic!("expected WaitingForPermission before grants, got {other:?}"),
    }
    assert_eq!(loaded.m.health().runs, 0, "0 guest runs while waiting for permission");
    let mf_wait = h.host.module_facts(&loaded.m);
    assert!(
        mf_wait
            .waiting_on
            .as_deref()
            .is_some_and(|w| w.starts_with("permission:")),
        "ModuleFacts.waiting_on must report missing permission: {:?}",
        mf_wait.waiting_on
    );

    let (_hc, req_cmd) =
        h.rt.add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), "perm-req")
            .expect("client");
    let (_hs, req_state) =
        h.rt.add(
            ExtStateReaderPlugin::<PermReqState>(std::marker::PhantomData),
            "perm-req",
        )
        .expect("state reader");
    assert!(
        matches!(req_cmd.status(), Status::WaitingForPermission(_)),
        "exported slot must report Status::WaitingForPermission: {:?}",
        req_cmd.status()
    );

    // 2. Grant all 3 required needs (leaving optional MixBatchMsg ungranted) -> starts Running.
    h.host
        .grants()
        .grant("perm-req", "core/Now@1", Dir::Service, None, "test");
    h.host
        .grants()
        .grant("perm-req", "core/RandomBytes@1", Dir::Service, None, "test");
    h.host
        .grants()
        .grant_kind::<ReqBackendPing>("perm-req", Dir::Call, None, "test")
        .expect("grant BackendPing");
    let st_run = wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30);
    assert_eq!(st_run, ModStatus::Running);

    let r1 =
        h.rt.block_on(req_cmd.ask(PermReqCmd::PingBackend(42)))
            .expect("block_on")
            .expect("transport ok")
            .expect("handler ok");
    h.settle();
    assert_eq!(r1, 1042);
    assert_eq!(feeds.backend_runs.load(Ordering::SeqCst), 1);
    let s_after_1 = req_state.get().expect("read PermReqState").expect("present");
    assert_eq!(s_after_1.runs, 1);
    assert_eq!(s_after_1.last_reply, 1042);
    assert_eq!(s_after_1.last_rand_len, 8);

    let ungranted_opt =
        h.rt.block_on(req_cmd.ask(PermReqCmd::SendMixBatch(vec!["a".into()])))
            .expect("block_on")
            .expect("transport ok");
    match ungranted_opt {
        Err(CallError::Refused(r)) => assert_eq!(r.reason, RefusalReason::NoGrant),
        other => panic!("expected Refused(NoGrant) on ungranted optional call, got {other:?}"),
    }

    // 3. Revoke required grant mid-traffic -> transitions to WaitingForPermission.
    h.host
        .grants()
        .revoke_kind::<ReqBackendPing>("perm-req", Dir::Call)
        .expect("revoke BackendPing");
    let st_paused = wait_mod_stepped(
        &h.rt,
        &h.host,
        &loaded.m,
        |s| matches!(s, ModStatus::WaitingForPermission(_)),
        30,
    );
    assert!(
        matches!(st_paused, ModStatus::WaitingForPermission(_)),
        "revoking required grant must transition module to WaitingForPermission, got {st_paused:?}"
    );
    assert!(
        matches!(req_cmd.status(), Status::WaitingForPermission(_)),
        "exported slot must report Status::WaitingForPermission during live revoke: {:?}",
        req_cmd.status()
    );

    let runs_at_pause = loaded.m.health().runs;
    let req_cmd_bg = req_cmd;
    let paused_done = Arc::new(parking_lot::Mutex::new(None));
    let paused_done_c = paused_done.clone();
    h.rt.spawn_background("paused-check", async move {
        let r = req_cmd_bg
            .ask_timeout(PermReqCmd::PingBackend(77), Duration::from_millis(20))
            .await;
        *paused_done_c.lock() = Some(r);
    });
    let _ = h.rt.advance_by(Duration::from_millis(30), 4_000);
    let paused_res = paused_done.lock().take().expect("paused ask_timeout settled");
    assert!(
        paused_res.is_err(),
        "calls while paused in WaitingForPermission must not succeed: {paused_res:?}"
    );
    assert_eq!(
        loaded.m.health().runs,
        runs_at_pause,
        "0 guest runs must occur while paused in WaitingForPermission"
    );
    assert_eq!(feeds.backend_runs.load(Ordering::SeqCst), 1);

    // Queue 5 in-flight asks while paused; all 5 must complete once re-granted.
    type QueuedReplies = Arc<parking_lot::Mutex<Vec<(u64, Result<Result<u64, CallError>, CallError>)>>>;
    let queued_replies: QueuedReplies = Arc::new(parking_lot::Mutex::new(Vec::new()));
    for idx in 1..=5u64 {
        let req_cmd_q = req_cmd;
        let qr = queued_replies.clone();
        h.rt.spawn_background("queued-while-paused", async move {
            let r = req_cmd_q.ask(PermReqCmd::PingBackend(200 + idx)).await;
            qr.lock().push((idx, r));
        });
    }
    h.settle();
    assert!(
        queued_replies.lock().is_empty(),
        "0 queued in-flight asks may complete while paused in WaitingForPermission"
    );
    assert_eq!(loaded.m.health().runs, runs_at_pause);

    // 4. Restore required grant -> resumes Running and drains queued calls.
    h.host
        .grants()
        .grant_kind::<ReqBackendPing>("perm-req", Dir::Call, None, "test")
        .expect("re-grant BackendPing");
    let st_resumed = wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30);
    assert_eq!(st_resumed, ModStatus::Running);
    h.settle();

    {
        let mut qr = queued_replies.lock();
        assert_eq!(qr.len(), 5, "all 5 queued in-flight asks must complete on re-grant");
        qr.sort_by_key(|(idx, _)| *idx);
        for (pos, (idx, res)) in qr.iter().enumerate() {
            let exp_idx = (pos as u64) + 1;
            assert_eq!(*idx, exp_idx);
            assert_eq!(res, &Ok(Ok(1200 + exp_idx)));
        }
    }

    let r2 =
        h.rt.block_on(req_cmd.ask(PermReqCmd::PingBackend(99)))
            .expect("block_on")
            .expect("resumed transport ok")
            .expect("resumed handler ok");
    h.settle();
    assert_eq!(r2, 1099);
    assert!(feeds.backend_runs.load(Ordering::SeqCst) >= 7);
}

#[test]
fn waiting_for_permission_lifecycle_restart_reclaim_swap_no_busyspin() {
    let req_wasm = wasm("test-perm-req");
    let flood_wasm = wasm("test-log-flood");

    // Leg 1: Deterministic stepped runtime (`SettleOutcome::Settled` verifies zero busy-spin).
    {
        let h = SteppedHostHarness::new(791);
        let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
        let staged_req = StagedModule::compile(&req_wasm, &h.engine).expect("compile req");
        let staged_flood = StagedModule::compile(&flood_wasm, &h.engine).expect("compile flood");

        // 1a) Initial cold wait: `restart` and `reclaim` settle without spinning.
        let m_init = h
            .host
            .load(&req_wasm, &h.engine, &h.arr, load_opts("wfp-init"))
            .expect("load wfp-init");
        assert!(matches!(
            wait_mod_stepped(
                &h.rt,
                &h.host,
                &m_init.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                20,
            ),
            ModStatus::WaitingForPermission(_)
        ));
        h.host.restart(&m_init.m, "restart-while-initial-waiting");
        let out_restart_init = h.rt.run_until_settled(2_000);
        assert!(
            matches!(out_restart_init, SettleOutcome::Settled { .. }),
            "Host::restart during initial WaitingForPermission must not busy-spin: {out_restart_init:?}"
        );
        assert!(matches!(h.host.status(&m_init.m), ModStatus::WaitingForPermission(_)));
        assert_eq!(m_init.m.health().requested_restarts, 1);
        assert_eq!(m_init.m.health().runs, 0);

        h.host.reclaim(&m_init.m);
        let out_reclaim_init = h.rt.run_until_settled(2_000);
        assert!(
            matches!(out_reclaim_init, SettleOutcome::Settled { .. }),
            "Host::reclaim during initial WaitingForPermission must not busy-spin: {out_reclaim_init:?}"
        );
        assert_eq!(h.host.status(&m_init.m), ModStatus::Reclaimed);

        // 1b) Initial cold wait: swap to ungranted stays parked; swap to zero-grant enters Running.
        let m_swap = h
            .host
            .load(&req_wasm, &h.engine, &h.arr, load_opts("wfp-swap-init"))
            .expect("load wfp-swap-init");
        assert!(matches!(
            wait_mod_stepped(
                &h.rt,
                &h.host,
                &m_swap.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                20,
            ),
            ModStatus::WaitingForPermission(_)
        ));
        let swap1 = swap_staged_blocking(&h.rt, &h.host, &m_swap.m, staged_req.clone());
        assert!(
            swap1.is_ok(),
            "swap while in WaitingForPermission must succeed: {swap1:?}"
        );
        assert!(matches!(h.rt.run_until_settled(2_000), SettleOutcome::Settled { .. }));
        assert!(matches!(h.host.status(&m_swap.m), ModStatus::WaitingForPermission(_)));

        let swap2 = swap_staged_blocking(&h.rt, &h.host, &m_swap.m, staged_flood);
        assert!(swap2.is_ok(), "swap to satisfied binary must succeed: {swap2:?}");
        assert!(matches!(h.rt.run_until_settled(2_000), SettleOutcome::Settled { .. }));
        assert_eq!(h.host.status(&m_swap.m), ModStatus::Running);

        // 1c) Post-live-revoke wait: `restart`, `swap_staged_async`, and `reclaim`.
        h.host
            .grants()
            .grant("wfp-live", "core/Now@1", Dir::Service, None, "test");
        h.host
            .grants()
            .grant("wfp-live", "core/RandomBytes@1", Dir::Service, None, "test");
        h.host
            .grants()
            .grant_kind::<ReqBackendPing>("wfp-live", Dir::Call, None, "test")
            .unwrap();
        let m_live = h
            .host
            .load(&req_wasm, &h.engine, &h.arr, load_opts("wfp-live"))
            .expect("load wfp-live");
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &m_live.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.host
            .grants()
            .revoke_kind::<ReqBackendPing>("wfp-live", Dir::Call)
            .unwrap();
        assert!(matches!(
            wait_mod_stepped(
                &h.rt,
                &h.host,
                &m_live.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                20,
            ),
            ModStatus::WaitingForPermission(_)
        ));

        h.host.restart(&m_live.m, "restart-while-revoke-waiting");
        let out_restart_live = h.rt.run_until_settled(2_000);
        assert!(
            matches!(out_restart_live, SettleOutcome::Settled { .. }),
            "Host::restart during post-revoke WaitingForPermission must not busy-spin: {out_restart_live:?}"
        );
        assert!(matches!(h.host.status(&m_live.m), ModStatus::WaitingForPermission(_)));
        assert_eq!(m_live.m.health().requested_restarts, 1);

        let swap_live = swap_staged_blocking(&h.rt, &h.host, &m_live.m, staged_req);
        assert!(
            swap_live.is_ok(),
            "swap during post-revoke WaitingForPermission: {swap_live:?}"
        );
        assert!(matches!(h.rt.run_until_settled(2_000), SettleOutcome::Settled { .. }));
        assert!(matches!(h.host.status(&m_live.m), ModStatus::WaitingForPermission(_)));

        h.host
            .grants()
            .grant_kind::<ReqBackendPing>("wfp-live", Dir::Call, None, "test")
            .unwrap();
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &m_live.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.host
            .grants()
            .revoke_kind::<ReqBackendPing>("wfp-live", Dir::Call)
            .unwrap();
        assert!(matches!(
            wait_mod_stepped(
                &h.rt,
                &h.host,
                &m_live.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                20,
            ),
            ModStatus::WaitingForPermission(_)
        ));
        h.host.reclaim(&m_live.m);
        let out_reclaim_live = h.rt.run_until_settled(2_000);
        assert!(
            matches!(out_reclaim_live, SettleOutcome::Settled { .. }),
            "Host::reclaim during post-revoke WaitingForPermission must not busy-spin: {out_reclaim_live:?}"
        );
        assert_eq!(h.host.status(&m_live.m), ModStatus::Reclaimed);
    }

    // Leg 2: Multi-threaded real-clock Wasmtime.
    {
        let env = TestHostEnv::new(32 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hf, _feeds) = env.app.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
        let staged_req = StagedModule::compile(&req_wasm, &env.engine).unwrap();
        let staged_flood = StagedModule::compile(&flood_wasm, &env.engine).unwrap();

        let m_real = env
            .host
            .load(&req_wasm, &env.engine, &env.arr, load_opts("wfp-real"))
            .unwrap();
        assert!(matches!(
            wait_mod_real(
                &env.host,
                &m_real.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                Duration::from_secs(10),
            ),
            ModStatus::WaitingForPermission(_)
        ));
        env.host.restart(&m_real.m, "real-restart-wait");
        std::thread::sleep(Duration::from_millis(25));
        assert!(matches!(env.host.status(&m_real.m), ModStatus::WaitingForPermission(_)));
        assert_eq!(m_real.m.health().requested_restarts, 1);

        swap_staged_app_blocking(&env.app, &env.host, &m_real.m, staged_req).expect("real swap while waiting");
        assert!(matches!(env.host.status(&m_real.m), ModStatus::WaitingForPermission(_)));
        swap_staged_app_blocking(&env.app, &env.host, &m_real.m, staged_flood).expect("real swap to satisfied binary");
        assert_eq!(
            wait_mod_real(
                &env.host,
                &m_real.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            ),
            ModStatus::Running
        );

        env.host
            .grants()
            .grant("wfp-real-live", "core/Now@1", Dir::Service, None, "test");
        env.host
            .grants()
            .grant("wfp-real-live", "core/RandomBytes@1", Dir::Service, None, "test");
        env.host
            .grants()
            .grant_kind::<ReqBackendPing>("wfp-real-live", Dir::Call, None, "test")
            .unwrap();
        let m_rl = env
            .host
            .load(&req_wasm, &env.engine, &env.arr, load_opts("wfp-real-live"))
            .unwrap();
        assert_eq!(
            wait_mod_real(
                &env.host,
                &m_rl.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            ),
            ModStatus::Running
        );
        env.host
            .grants()
            .revoke_kind::<ReqBackendPing>("wfp-real-live", Dir::Call)
            .unwrap();
        assert!(matches!(
            wait_mod_real(
                &env.host,
                &m_rl.m,
                |s| matches!(s, ModStatus::WaitingForPermission(_)),
                Duration::from_secs(10),
            ),
            ModStatus::WaitingForPermission(_)
        ));
        env.host.restart(&m_rl.m, "real-revoke-restart");
        std::thread::sleep(Duration::from_millis(25));
        assert!(matches!(env.host.status(&m_rl.m), ModStatus::WaitingForPermission(_)));
        env.host.reclaim(&m_rl.m);
        assert_eq!(
            wait_mod_real(
                &env.host,
                &m_rl.m,
                |s| matches!(s, ModStatus::Reclaimed),
                Duration::from_secs(10),
            ),
            ModStatus::Reclaimed
        );
    }
}

#[test]
fn optional_partial_revocation_native_stepped_and_wasmtime() {
    // Part A: Stepped Wasmtime + stepped native.
    {
        let h = SteppedHostHarness::new(702);
        let (_hf, feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");

        for target_mod in ["nat-partial", "perm-guest"] {
            h.host
                .grants()
                .grant_kind::<ReqFeedState>(target_mod, Dir::Read, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<ReqFeedState>(target_mod, Dir::Subscribe, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<OptFeedState>(target_mod, Dir::Read, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<OptFeedState>(target_mod, Dir::Subscribe, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<OptFamRow>(target_mod, Dir::Read, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<OptFamRow>(target_mod, Dir::Subscribe, None, "test")
                .unwrap();
            h.host
                .grants()
                .grant_kind::<SiblingEv>(target_mod, Dir::Subscribe, None, "test")
                .unwrap();
        }

        let (_h_nat, nat_face) =
            h.rt.add(
                PartialRevokePlugin {
                    grants_module: Some("nat-partial".into()),
                },
                "nat-partial",
            )
            .expect("mount PartialRevokePlugin");

        let guest_wasm = wasm("test-perm-guest");
        let loaded = h
            .host
            .load(&guest_wasm, &h.engine, &h.arr, load_opts("perm-guest"))
            .expect("load perm-guest");
        assert_eq!(
            wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );
        h.settle();

        let (_ha, wasm_actor_obs) =
            h.rt.add(
                ExtStateReaderPlugin::<PartialRevokeObs>(std::marker::PhantomData),
                "perm-guest",
            )
            .expect("wasm PartialRevokeObs");
        let (_hg, wasm_group_obs) =
            h.rt.add(
                ExtStateReaderPlugin::<GroupOptObs>(std::marker::PhantomData),
                "perm-guest",
            )
            .expect("wasm GroupOptObs");
        let (_hp, wasm_ping) =
            h.rt.add(ExtClientPlugin::<SiblingPing>(std::marker::PhantomData), "perm-guest")
                .expect("wasm SiblingPing");
        let (_hcmd, wasm_cmd) =
            h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "perm-guest")
                .expect("wasm PermGuestCmd");

        let burst0 = ask_guest(&h.rt, &wasm_cmd, PermGuestCmd::BurstOptCalls { count: 2 }).unwrap();
        assert_eq!(
            burst0,
            PermGuestReply::Burst(BurstReport {
                no_grant: 2,
                ..Default::default()
            })
        );

        let w0 = wasm_actor_obs.get().unwrap().expect("initial wasm obs");
        let n0 = nat_face.actor_obs.get().unwrap().expect("initial nat obs");
        assert_eq!(w0.opt_state_history.last().copied().flatten(), Some(100));
        assert_eq!(n0.opt_state_history.last().copied().flatten(), Some(100));
        assert!(w0.opt_fam_history.last().and_then(|x| x.as_ref()).is_some());
        assert!(n0.opt_fam_history.last().and_then(|x| x.as_ref()).is_some());

        for target_mod in ["nat-partial", "perm-guest"] {
            h.host
                .grants()
                .revoke_kind::<OptFeedState>(target_mod, Dir::Read)
                .unwrap();
            h.host
                .grants()
                .revoke_kind::<OptFeedState>(target_mod, Dir::Subscribe)
                .unwrap();
            h.host.grants().revoke_kind::<OptFamRow>(target_mod, Dir::Read).unwrap();
            h.host
                .grants()
                .revoke_kind::<OptFamRow>(target_mod, Dir::Subscribe)
                .unwrap();
        }
        h.settle();

        assert_eq!(h.host.status(&loaded.m), ModStatus::Running);

        let w_after_rev = wasm_actor_obs.get().unwrap().unwrap();
        let n_after_rev = nat_face.actor_obs.get().unwrap().unwrap();
        let wg_after_rev = wasm_group_obs.get().unwrap().unwrap();
        let ng_after_rev = nat_face.group_obs.get().unwrap().unwrap();

        assert_eq!(w_after_rev.opt_state_history.last(), Some(&None));
        assert_eq!(w_after_rev.opt_fam_history.last(), Some(&None));
        assert_eq!(n_after_rev.opt_state_history.last(), Some(&None));
        assert_eq!(n_after_rev.opt_fam_history.last(), Some(&None));
        assert_eq!(wg_after_rev.opt_history.last(), Some(&None));
        assert_eq!(ng_after_rev.opt_history.last(), Some(&None));

        for step in 1..=5u64 {
            let _ = feeds.set_opt_feed.try_send(SetOptFeed(200 + step));
            let _ = feeds.put_opt_fam.try_send(PutOptFam(format!("r-extra-{step}"), step));
            h.settle();
        }
        assert_eq!(
            wasm_actor_obs.get().unwrap().unwrap().actor_runs,
            w_after_rev.actor_runs
        );
        assert_eq!(
            nat_face.actor_obs.get().unwrap().unwrap().actor_runs,
            n_after_rev.actor_runs
        );
        assert_eq!(wasm_group_obs.get().unwrap().unwrap().opt_runs, wg_after_rev.opt_runs);
        assert_eq!(
            nat_face.group_obs.get().unwrap().unwrap().opt_runs,
            ng_after_rev.opt_runs
        );

        for i in 1..=3u64 {
            let _ = feeds.set_req_feed.try_send(SetReqFeed(50 + i));
            let _ = feeds.sib_ev.emit(SiblingEv(format!("ev-{i}")));
            let wp = h.rt.block_on(wasm_ping.ask(SiblingPing)).unwrap().unwrap();
            let np = h.rt.block_on(nat_face.sibling_ping.ask(SiblingPing)).unwrap().unwrap();
            assert_eq!(wp, i as u32);
            assert_eq!(np, i as u32);
            h.settle();
        }

        let w_final = wasm_actor_obs.get().unwrap().unwrap();
        let n_final = nat_face.actor_obs.get().unwrap().unwrap();
        assert_eq!(w_final.last_req, 53);
        assert_eq!(n_final.last_req, 53);
        assert!(w_final.actor_runs >= w_after_rev.actor_runs + 3);
        assert!(n_final.actor_runs >= n_after_rev.actor_runs + 3);
        assert_eq!(w_final.opt_dep_last, None);
        assert_eq!(n_final.opt_dep_last, None);

        let wg_final = wasm_group_obs.get().unwrap().unwrap();
        let ng_final = nat_face.group_obs.get().unwrap().unwrap();
        assert_eq!(
            wg_final.opt_history.iter().filter(|x| x.is_none()).count(),
            1,
            "WASM OptWatch must deliver exact 1 None on revocation: {wg_final:?}"
        );
        assert_eq!(
            ng_final.opt_history.iter().filter(|x| x.is_none()).count(),
            1,
            "Native OptWatch must deliver exact 1 None on revocation: {ng_final:?}"
        );
        assert_eq!(wg_final.sibling_events, vec!["ev-1", "ev-2", "ev-3"]);
        assert_eq!(ng_final.sibling_events, vec!["ev-1", "ev-2", "ev-3"]);
        assert_eq!(wg_final.sibling_pings, 3);
        assert_eq!(ng_final.sibling_pings, 3);
    }

    // Part B: Multi-threaded real runtime + real-clock Wasmtime.
    {
        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hf, feeds) = env.app.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
        for target_mod in ["real-nat", "real-wasm"] {
            for (kind_fn, dir) in [
                ("ext/ReqFeed@1", Dir::Read),
                ("ext/ReqFeed@1", Dir::Subscribe),
                ("ext/OptFeed@1", Dir::Read),
                ("ext/OptFeed@1", Dir::Subscribe),
                ("ext/OptFamRow@1", Dir::Read),
                ("ext/OptFamRow@1", Dir::Subscribe),
                ("ext/SiblingEv@1", Dir::Subscribe),
            ] {
                env.host.grants().grant(target_mod, kind_fn, dir, None, "test");
            }
        }
        env.host
            .grants()
            .grant("real-wasm", "perm-guest/MixBatch@1", Dir::Serve, None, "test");
        let (_hn, face) = env
            .app
            .add(
                PartialRevokePlugin {
                    grants_module: Some("real-nat".into()),
                },
                "real-nat",
            )
            .expect("mount real PartialRevokePlugin");

        let guest_wasm = wasm("test-perm-guest");
        let r_wasm = env
            .host
            .load(&guest_wasm, &env.engine, &env.arr, load_opts("real-wasm"))
            .expect("load real-wasm");
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r_wasm.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            ),
            ModStatus::Running
        );
        let (_hwa, r_wasm_obs) = env
            .app
            .add(
                ExtStateReaderPlugin::<PartialRevokeObs>(std::marker::PhantomData),
                "real-wasm",
            )
            .unwrap();
        let (_hwg, r_wasm_grp) = env
            .app
            .add(
                ExtStateReaderPlugin::<GroupOptObs>(std::marker::PhantomData),
                "real-wasm",
            )
            .unwrap();

        let wait_obs = |rd: &Read<PartialRevokeObs>, pred: &dyn Fn(&PartialRevokeObs) -> bool| -> PartialRevokeObs {
            let dl = StdInstant::now() + Duration::from_secs(10);
            loop {
                if let Ok(Some(v)) = rd.get()
                    && pred(&v)
                {
                    return v;
                }
                if StdInstant::now() >= dl {
                    panic!("timed out waiting for real PartialRevokeObs");
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        };

        let _ = wait_obs(&face.actor_obs, &|o| {
            o.last_req == 10 && o.opt_state_history.last() == Some(&Some(100))
        });
        let _ = wait_obs(&r_wasm_obs, &|o| {
            o.last_req == 10 && o.opt_state_history.last() == Some(&Some(100))
        });

        for target_mod in ["real-nat", "real-wasm"] {
            env.host.grants().revoke(target_mod, "ext/OptFeed@1", Dir::Read);
            env.host.grants().revoke(target_mod, "ext/OptFeed@1", Dir::Subscribe);
            env.host.grants().revoke(target_mod, "ext/OptFamRow@1", Dir::Read);
            env.host.grants().revoke(target_mod, "ext/OptFamRow@1", Dir::Subscribe);
        }

        let after_rev = wait_obs(&face.actor_obs, &|o| {
            o.opt_state_history.last() == Some(&None) && o.opt_fam_history.last() == Some(&None)
        });
        let wasm_after_rev = wait_obs(&r_wasm_obs, &|o| {
            o.opt_state_history.last() == Some(&None) && o.opt_fam_history.last() == Some(&None)
        });
        assert_eq!(env.host.status(&r_wasm.m), ModStatus::Running);

        for s in 1..=3u64 {
            let _ = feeds.set_opt_feed.try_send(SetOptFeed(500 + s));
            std::thread::sleep(Duration::from_millis(8));
        }
        for i in 1..=3u64 {
            let _ = feeds.set_req_feed.try_send(SetReqFeed(900 + i));
            let _ = wait_obs(&face.actor_obs, &|o| o.last_req == 900 + i);
            let _ = wait_obs(&r_wasm_obs, &|o| o.last_req == 900 + i);
        }
        let final_obs = face.actor_obs.get().unwrap().unwrap();
        let wasm_final_obs = r_wasm_obs.get().unwrap().unwrap();
        assert!(final_obs.actor_runs >= after_rev.actor_runs + 3);
        assert!(wasm_final_obs.actor_runs >= wasm_after_rev.actor_runs + 3);
        assert_eq!(
            face.group_obs
                .get()
                .unwrap()
                .unwrap()
                .opt_history
                .iter()
                .filter(|x| x.is_none())
                .count(),
            1
        );
        assert_eq!(
            r_wasm_grp
                .get()
                .unwrap()
                .unwrap()
                .opt_history
                .iter()
                .filter(|x| x.is_none())
                .count(),
            1
        );
    }
}

#[test]
fn plain_required_input_bound_to_optional_need_fails_setup() {
    let h = SteppedHostHarness::new(703);
    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");

    struct BadNativeWatch;
    impl Plugin for BadNativeWatch {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let opt_st = s.import_optional_state::<OptFeedState>(());
            s.actor(|_w: Watch<OptFeedState>| {}, opt_st);
            Ok(())
        }
    }
    let err_watch =
        h.rt.add(BadNativeWatch, "bad-watch")
            .err()
            .expect("plain Watch<S> on optional state need must fail setup");
    assert!(
        err_watch.to_string().contains("optional") || err_watch.to_string().contains("OptWatch"),
        "SetupError must explain optional mismatch: {err_watch}"
    );

    struct BadNativeDep;
    impl Plugin for BadNativeDep {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let opt_st = s.import_optional_state::<OptFeedState>(());
            let trig = s.private_message::<SiblingPing>(());
            s.actor(|_m: In<SiblingPing>, _d: Dep<OptFeedState>| Reply(0u32), (trig, opt_st));
            Ok(())
        }
    }
    let err_dep =
        h.rt.add(BadNativeDep, "bad-dep")
            .err()
            .expect("plain Dep<S> on optional state need must fail setup");
    assert!(
        err_dep.to_string().contains("optional") || err_dep.to_string().contains("Opt"),
        "SetupError must explain optional Dep mismatch: {err_dep}"
    );

    struct BadNativeFam;
    impl Plugin for BadNativeFam {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let opt_fam = s.import_optional_family::<OptFamRow>();
            s.actor(|_wf: WatchFamily<OptFamRow>| {}, opt_fam);
            Ok(())
        }
    }
    let err_fam =
        h.rt.add(BadNativeFam, "bad-fam")
            .err()
            .expect("plain WatchFamily<S> on optional family need must fail setup");
    assert!(
        err_fam.to_string().contains("optional") || err_fam.to_string().contains("OptWatchFamily"),
        "SetupError must explain optional WatchFamily mismatch: {err_fam}"
    );

    let bad_wasm = wasm("test-bad-opt");
    for (mod_name, expected_sub) in [
        ("bad-opt-watch", "OptWatch"),
        ("bad-opt-dep", "Opt"),
        ("bad-opt-family", "OptWatchFamily"),
    ] {
        h.host
            .grants()
            .grant_kind::<OptFeedState>(mod_name, Dir::Read, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<OptFeedState>(mod_name, Dir::Subscribe, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<OptFamRow>(mod_name, Dir::Read, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant_kind::<OptFamRow>(mod_name, Dir::Subscribe, None, "test")
            .unwrap();
        h.host
            .grants()
            .grant(mod_name, "bad-opt/BadTrig@1", Dir::Serve, None, "test");

        let loaded_bad = h
            .host
            .load(&bad_wasm, &h.engine, &h.arr, load_opts(mod_name))
            .expect("load bad-opt binary");
        let st_bad = wait_mod_stepped(&h.rt, &h.host, &loaded_bad.m, |s| matches!(s, ModStatus::Failed(_)), 30);
        match &st_bad {
            ModStatus::Failed(reason) => assert!(
                reason.contains("optional") || reason.contains(expected_sub),
                "({mod_name}): expected optional/{expected_sub} diagnostic, got: {reason}"
            ),
            other => panic!("test-bad-opt ({mod_name}) must fail setup closed, got {other:?}"),
        }
        assert!(
            matches!(h.host.ending(&loaded_bad.m), Some(ActorEnding::NeverStarted(_))),
            "ending for {mod_name} must be NeverStarted, got {:?}",
            h.host.ending(&loaded_bad.m)
        );
    }
}

#[test]
fn macro_emitted_service_needs_and_undeclared_import_rejection() {
    let req_bytes = wasm("test-perm-req");
    let req_info = read_module(&req_bytes).expect("read_module perm-req");
    let req_decl = funga_stroma_host::decl::parse(&req_info.declaration).expect("parse perm-req decl");
    assert_eq!(req_decl.version(), "2.4.6");
    assert!(
        req_decl
            .needs()
            .iter()
            .any(|n| n.need() == "core/Now@1" && n.shape() == "service" && n.required()),
        "perm-req decl must declare required core/Now@1 service need"
    );
    assert!(
        req_decl
            .needs()
            .iter()
            .any(|n| n.need() == "core/RandomBytes@1" && n.shape() == "service" && n.required()),
        "perm-req decl must declare required core/RandomBytes@1 service need"
    );

    let guest_bytes = wasm("test-perm-guest");
    let guest_info = read_module(&guest_bytes).expect("read_module perm-guest");
    let guest_decl = funga_stroma_host::decl::parse(&guest_info.declaration).expect("parse perm-guest decl");
    assert_eq!(guest_decl.version(), "7.1.0");
    assert!(
        guest_decl
            .needs()
            .iter()
            .any(|n| n.need() == "core/Now@1" && n.shape() == "service" && !n.required()),
        "perm-guest decl must declare optional core/Now@1 service need"
    );
    assert!(
        guest_decl
            .needs()
            .iter()
            .any(|n| n.need() == "core/RandomBytes@1" && n.shape() == "service" && !n.required()),
        "perm-guest decl must declare optional core/RandomBytes@1 service need"
    );
    assert!(
        !req_decl.needs().iter().any(|n| n.need() == "core/Log@1")
            && !guest_decl.needs().iter().any(|n| n.need() == "core/Log@1"),
        "core/Log@1 must never appear in permission needs"
    );

    let h = SteppedHostHarness::new(704);
    let smuggled_clock = build_undeclared_time_user_wasm("smuggle-clock");
    let m_clock = h
        .host
        .load(&smuggled_clock, &h.engine, &h.arr, load_opts("smuggle-clock"))
        .expect("load smuggle-clock binary");
    let st_clock = wait_mod_stepped(&h.rt, &h.host, &m_clock.m, |s| matches!(s, ModStatus::Failed(_)), 30);
    match &st_clock {
        ModStatus::Failed(reason) => assert!(
            reason.contains("core/Now@1") || reason.contains("undeclared"),
            "unexpected failure reason for undeclared clock use: {reason}"
        ),
        other => panic!("expected ModStatus::Failed for undeclared clock use, got {other:?}"),
    }
    assert!(matches!(h.host.ending(&m_clock.m), Some(ActorEnding::NeverStarted(_))));
    assert!(
        h.host.grants().prompts().is_empty(),
        "Host must not synthesize permission prompts from undeclared WASM imports"
    );

    let smuggled_rand = build_undeclared_random_user_wasm("smuggle-rand");
    let m_rand = h
        .host
        .load(&smuggled_rand, &h.engine, &h.arr, load_opts("smuggle-rand"))
        .expect("load smuggle-rand binary");
    let st_rand = wait_mod_stepped(&h.rt, &h.host, &m_rand.m, |s| matches!(s, ModStatus::Failed(_)), 30);
    match &st_rand {
        ModStatus::Failed(reason) => assert!(
            reason.contains("core/RandomBytes@1") || reason.contains("undeclared"),
            "unexpected failure reason for undeclared random_bytes: {reason}"
        ),
        other => panic!("expected ModStatus::Failed for undeclared random_bytes, got {other:?}"),
    }
    assert!(matches!(h.host.ending(&m_rand.m), Some(ActorEnding::NeverStarted(_))));
    assert!(h.host.grants().prompts().is_empty());
}

#[test]
fn logging_is_not_a_permission_and_per_module_log_budget() {
    assert!(LogBudget::new(10, 1024, Duration::ZERO).is_err());

    let budget = LogBudget::new(16, 65_536, Duration::from_secs(60)).expect("valid LogBudget");
    let h = SteppedHostHarness::with_log_budget(705, Some(budget));
    assert_eq!(h.host.log_budget(), budget);

    let flood_wasm = wasm("test-log-flood");
    let loaded = h
        .host
        .load(&flood_wasm, &h.engine, &h.arr, load_opts("log-flood"))
        .expect("load log-flood with zero grants");
    assert!(
        h.host.grants().prompts().is_empty(),
        "logging module must produce 0 permission prompts"
    );
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );

    let (_hc, flood_cmd) =
        h.rt.add(ExtClientPlugin::<LogFloodCmd>(std::marker::PhantomData), "log-flood")
            .expect("flood client");

    let sent1 =
        h.rt.block_on(flood_cmd.ask(LogFloodCmd {
            lines: 200,
            byte_len: 1024,
            via_stdout: false,
        }))
        .unwrap()
        .expect("flood log");
    assert_eq!(sent1, 200);
    h.settle();

    let mf1 = h.host.module_facts(&loaded.m);
    assert_eq!(mf1.log_dropped_lines, 184);
    assert_eq!(mf1.log_dropped_bytes, 184 * 1024);

    let sent2 =
        h.rt.block_on(flood_cmd.ask(LogFloodCmd {
            lines: 50,
            byte_len: 512,
            via_stdout: true,
        }))
        .unwrap()
        .expect("flood log 2");
    assert_eq!(sent2, 50);
    h.settle();

    let mf2 = h.host.module_facts(&loaded.m);
    assert_eq!(mf2.log_dropped_lines, 184 + 50);
    assert!(mf2.log_dropped_bytes >= 184 * 1024 + 50 * 512);

    let hist = h.log_history.get().expect("read LogHistory").expect("present");
    assert_eq!(hist.entries.len(), 16, "only the 16 in-budget lines are buffered");
    assert_eq!(hist.total_dropped_lines, 234);
    let mod_drops = hist
        .dropped_by_module
        .get("log-flood")
        .copied()
        .expect("dropped_by_module[log-flood]");
    assert_eq!(mod_drops.dropped_lines, 234);

    let _ = h.rt.advance_by(Duration::from_secs(61), 4_000);
    let _ =
        h.rt.block_on(flood_cmd.ask(LogFloodCmd {
            lines: 10,
            byte_len: 128,
            via_stdout: false,
        }))
        .unwrap()
        .expect("post-window log");
    h.settle();
    let mf3 = h.host.module_facts(&loaded.m);
    assert_eq!(mf3.log_dropped_lines, 234, "0 new drops after period window reset");
    assert_eq!(
        h.log_history.get().unwrap().unwrap().entries.len(),
        26,
        "10 new lines accepted in fresh period"
    );

    // Byte-cap binding check: `max_lines = 1_000` high while `max_bytes = 4_096` binds.
    let byte_budget = LogBudget::new(1_000, 4_096, Duration::from_secs(60)).unwrap();
    let hb = SteppedHostHarness::with_log_budget(755, Some(byte_budget));
    let m_b = hb
        .host
        .load(&flood_wasm, &hb.engine, &hb.arr, load_opts("byte-cap-mod"))
        .unwrap();
    assert_eq!(
        wait_mod_stepped(&hb.rt, &hb.host, &m_b.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hbc, b_cmd) = hb
        .rt
        .add(ExtClientPlugin::<LogFloodCmd>(std::marker::PhantomData), "byte-cap-mod")
        .unwrap();
    let _ = hb
        .rt
        .block_on(b_cmd.ask(LogFloodCmd {
            lines: 10,
            byte_len: 1_024,
            via_stdout: false,
        }))
        .unwrap()
        .unwrap();
    hb.settle();
    let mfb = hb.host.module_facts(&m_b.m);
    assert_eq!(mfb.log_dropped_lines, 6, "4 x 1024 B fit in 4096 B cap; 6 must drop");
    assert_eq!(mfb.log_dropped_bytes, 6 * 1_024);
    assert_eq!(hb.log_history.get().unwrap().unwrap().entries.len(), 4);
}

#[test]
fn sliding_window_rate_limits_and_explicit_target_naming() {
    assert!(RateLimit::new(0, Duration::from_secs(1)).is_err());
    assert!(RateLimit::new(5, Duration::ZERO).is_err());
    assert!(RateLimit::new(5, Duration::MAX).is_err());
    let rl_sub = RateLimit::new(3, Duration::from_millis(250)).expect("250ms RateLimit");
    assert_eq!(rl_sub.max_calls(), 3);
    assert_eq!(rl_sub.period(), Duration::from_millis(250));
    assert_eq!(RateLimit::per_sec(4).period(), Duration::from_secs(1));
    assert_eq!(RateLimit::per_min(4).period(), Duration::from_secs(60));
    assert_eq!(RateLimit::per_hour(4).period(), Duration::from_secs(3600));
    assert_eq!(RateLimit::per_sec(0).max_calls(), 0);
    assert_eq!(RateLimit::per_min(0).max_calls(), 0);
    assert_eq!(RateLimit::per_hour(0).max_calls(), 0);

    let h = SteppedHostHarness::new(706);
    for (bad_mod, bad_kind) in [
        ("", "ext/OptCall@1"),
        ("m a", "ext/OptCall@1"),
        ("perm-guest", ""),
        ("perm-guest", "*"),
        ("perm-guest", "ext/*"),
        ("perm-guest", "ext/NoVer"),
        ("perm-guest", "ext/Empty@"),
        ("perm-guest", "a/b/c@1"),
        ("perm-guest", "ext/Sp @1"),
    ] {
        assert!(
            h.host
                .grants()
                .try_grant(bad_mod, bad_kind, Dir::Call, None, "test")
                .is_err(),
            "try_grant({bad_mod:?}, {bad_kind:?}) must fail validation"
        );
    }
    assert!(Grants::qualify_module_kind::<SiblingPing>("bad mod").is_err());

    // Exact per-call sliding-window ceiling enforcement up to `MAX_RATE_LIMIT_CALLS = 1024`.
    assert_eq!(MAX_RATE_LIMIT_CALLS, 1_024);
    assert_eq!(funga_stroma_host::MAX_RATE_LIMIT_CALLS, 1_024);
    assert!(
        RateLimit::new(MAX_RATE_LIMIT_CALLS, Duration::from_secs(3600)).is_ok(),
        "max_calls == MAX_RATE_LIMIT_CALLS (1024) must succeed"
    );
    for over in [MAX_RATE_LIMIT_CALLS + 1, 2_000, 5_000, 100_000, u32::MAX] {
        let err = RateLimit::new(over, Duration::from_secs(1))
            .expect_err("RateLimit::new above MAX_RATE_LIMIT_CALLS must return Err");
        assert!(
            err.contains("MAX_RATE_LIMIT_CALLS") && err.contains("1024"),
            "error must cite MAX_RATE_LIMIT_CALLS (1024): {err}"
        );
        assert!(RateLimit::per_sec(over).validate().is_err());
        assert!(RateLimit::per_min(over).validate().is_err());
        assert!(RateLimit::per_hour(over).validate().is_err());
    }
    assert!(RateLimit::per_sec(0).validate().is_ok());
    assert!(RateLimit::per_hour(MAX_RATE_LIMIT_CALLS).validate().is_ok());

    {
        let g_reject = Grants::new(Arc::new(UserOnlyPolicy));
        let k_str = "k1".to_string();
        for over in [1_025u32, 2_000, u32::MAX] {
            let rl = RateLimit::per_hour(over);
            assert!(
                g_reject
                    .try_grant("m-over", "ext/OptCall@1", Dir::Call, Some(rl), "test")
                    .is_err()
            );
            assert!(
                g_reject
                    .try_grant_key("m-over", "ext/OptCall@1", b"k1", Dir::Call, Some(rl), "test")
                    .is_err()
            );
            assert!(
                g_reject
                    .try_grant_key_typed("m-over", "ext/OptCall@1", &k_str, Dir::Call, Some(rl), "test")
                    .is_err()
            );
            assert!(
                g_reject
                    .try_grant_typed::<OptBackendCall>("m-over", Dir::Call, Some(rl), "test")
                    .is_err()
            );
            assert!(
                g_reject
                    .grant_kind::<OptBackendCall>("m-over", Dir::Call, Some(rl), "test")
                    .is_err()
            );
            assert!(
                g_reject
                    .grant_module::<SiblingPing>("m-over", "exp", Dir::Call, Some(rl), "test")
                    .is_err()
            );
            g_reject.grant("m-over", "ext/OptCall@1", Dir::Call, Some(rl), "test");
            g_reject.grant_key("m-over", "ext/OptCall@1", b"k1", Dir::Call, Some(rl), "test");
            g_reject.grant_key_typed("m-over", "ext/OptCall@1", &k_str, Dir::Call, Some(rl), "test");
        }
        assert!(
            g_reject.list().is_empty(),
            "0 grants may be installed for over-ceiling RateLimit: {:?}",
            g_reject.list()
        );
        assert!(!g_reject.is_granted("m-over", "ext/OptCall@1", Dir::Call));
        assert!(!g_reject.has_any_key_grant("m-over", "ext/OptCall@1", Dir::Call));
        assert_eq!(g_reject.rate_window_allocated_bytes(), 0);
        assert_eq!(g_reject.max_rate_window_buckets(), 0);
        let denied = g_reject.allowed_ns("m-over", "ext/OptCall@1", Dir::Call, 1_000_000);
        assert!(matches!(denied, Err(ref r) if r.reason == RefusalReason::NoGrant));
    }

    // Exact nanosecond boundary replay at `MAX_RATE_LIMIT_CALLS` (1,024 per hour).
    {
        let g_exact = Grants::new(Arc::new(UserOnlyPolicy));
        let rl_1024 = RateLimit::new(MAX_RATE_LIMIT_CALLS, Duration::from_secs(3600)).expect("1024/hr");
        let period_ns = rl_1024.period_ns();
        let t0: u64 = 10_000_000_000;
        g_exact
            .try_grant("m-1024", "ext/OptCall@1", Dir::Call, Some(rl_1024), "test")
            .expect("install 1024/hr grant");
        let mut ts = Vec::with_capacity(MAX_RATE_LIMIT_CALLS as usize);
        for i in 0..u64::from(MAX_RATE_LIMIT_CALLS) {
            let t_i = t0 + i * 488_000;
            ts.push(t_i);
            assert!(g_exact.allowed_ns("m-1024", "ext/OptCall@1", Dir::Call, t_i).is_ok());
        }
        assert_eq!(g_exact.max_rate_window_buckets(), 1_024);
        assert!(
            g_exact.rate_window_allocated_bytes() <= 16 * 1024,
            "1024-entry deque must stay <= 16 KiB, got {} B",
            g_exact.rate_window_allocated_bytes()
        );
        let early = g_exact.allowed_ns("m-1024", "ext/OptCall@1", Dir::Call, t0 + period_ns - 1);
        assert!(matches!(early, Err(ref r) if r.reason == RefusalReason::RateLimited));
        let mut admitted_replay = 0u32;
        for &t_i in &ts {
            if g_exact
                .allowed_ns("m-1024", "ext/OptCall@1", Dir::Call, t_i + period_ns)
                .is_ok()
            {
                admitted_replay += 1;
            }
        }
        assert_eq!(admitted_replay, MAX_RATE_LIMIT_CALLS);
        let extra_after_replay = g_exact.allowed_ns("m-1024", "ext/OptCall@1", Dir::Call, ts[ts.len() - 1] + period_ns);
        assert!(matches!(extra_after_replay, Err(ref r) if r.reason == RefusalReason::RateLimited));
    }

    let (_hf, _feeds) = h.rt.add(ExtFeedsPlugin, ()).expect("ExtFeedsPlugin");
    grant_perm_guest_base(h.host.grants(), "worker");
    h.host
        .grants()
        .grant_kind::<OptBackendCall>(
            "worker",
            Dir::Call,
            Some(RateLimit::new(4, Duration::from_secs(1)).unwrap()),
            "test",
        )
        .unwrap();

    let guest_wasm = wasm("test-perm-guest");
    let loaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("worker"))
        .expect("load worker");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    let (_hc, cmd) =
        h.rt.add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "worker")
            .expect("worker cmd");

    // Boundary-straddling burst across 1,000 ms allows 0 in the second burst.
    h.rt.set_now(funga_stroma::Instant(990_000_000));
    let b1 = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 4 }).unwrap();
    assert_eq!(
        b1,
        PermGuestReply::Burst(BurstReport {
            allowed: 4,
            ..Default::default()
        })
    );

    let _ = h.rt.advance_by(Duration::from_millis(20), 2_000);
    let b2 = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 4 }).unwrap();
    assert_eq!(
        b2,
        PermGuestReply::Burst(BurstReport {
            allowed: 0,
            rate_limited: 4,
            ..Default::default()
        })
    );

    let _ = h.rt.advance_by(Duration::from_millis(981), 2_000);
    let b3 = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 4 }).unwrap();
    assert_eq!(
        b3,
        PermGuestReply::Burst(BurstReport {
            allowed: 4,
            ..Default::default()
        })
    );

    // End-to-end WASM guest replay at `MAX_RATE_LIMIT_CALLS` (1,024 / 1s).
    let _ = h.rt.advance_by(Duration::from_secs(2), 2_000);
    h.host
        .grants()
        .grant_kind::<OptBackendCall>(
            "worker",
            Dir::Call,
            Some(RateLimit::new(MAX_RATE_LIMIT_CALLS, Duration::from_secs(1)).unwrap()),
            "test",
        )
        .unwrap();
    let wasm_1024_a = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::BurstOptCalls {
            count: MAX_RATE_LIMIT_CALLS,
        },
    )
    .unwrap();
    assert_eq!(
        wasm_1024_a,
        PermGuestReply::Burst(BurstReport {
            allowed: MAX_RATE_LIMIT_CALLS,
            ..Default::default()
        })
    );
    let _ = h.rt.advance_by(Duration::from_millis(999), 2_000);
    let wasm_1024_early = ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap();
    assert_eq!(
        wasm_1024_early,
        PermGuestReply::Burst(BurstReport {
            rate_limited: 1,
            ..Default::default()
        })
    );
    let _ = h.rt.advance_by(Duration::from_millis(1), 2_000);
    let wasm_1024_b = ask_guest(
        &h.rt,
        &cmd,
        PermGuestCmd::BurstOptCalls {
            count: MAX_RATE_LIMIT_CALLS,
        },
    )
    .unwrap();
    assert_eq!(
        wasm_1024_b,
        PermGuestReply::Burst(BurstReport {
            allowed: MAX_RATE_LIMIT_CALLS,
            ..Default::default()
        })
    );

    // Full 60s rolling window.
    let _ = h.rt.advance_by(Duration::from_secs(61), 2_000);
    h.host
        .grants()
        .grant_kind::<OptBackendCall>("worker", Dir::Call, Some(RateLimit::per_min(2)), "test")
        .unwrap();
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            allowed: 1,
            ..Default::default()
        })
    );
    let _ = h.rt.advance_by(Duration::from_secs(20), 2_000);
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            allowed: 1,
            ..Default::default()
        })
    );
    let _ = h.rt.advance_by(Duration::from_secs(39), 2_000);
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            rate_limited: 1,
            ..Default::default()
        })
    );
    let _ = h.rt.advance_by(Duration::from_secs(2), 2_000);
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 2 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            allowed: 1,
            rate_limited: 1,
            ..Default::default()
        })
    );

    // Unload ends all grants and rate counts.
    let _ = h.host.unload(&loaded.m, Duration::from_millis(50));
    h.settle();
    assert!(
        h.host
            .load(&guest_wasm, &h.engine, &h.arr, load_opts("worker"))
            .is_err()
    );
    h.host
        .grants()
        .grant("worker", "perm-guest/MixBatch@1", Dir::Serve, None, "test");
    let reloaded = h
        .host
        .load(&guest_wasm, &h.engine, &h.arr, load_opts("worker"))
        .expect("reload worker under same name");
    assert!(matches!(
        wait_mod_stepped(
            &h.rt,
            &h.host,
            &reloaded.m,
            |s| matches!(s, ModStatus::WaitingForPermission(_)),
            30,
        ),
        ModStatus::WaitingForPermission(_)
    ));
    grant_perm_guest_base(h.host.grants(), "worker");
    assert_eq!(
        wait_mod_stepped(&h.rt, &h.host, &reloaded.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            no_grant: 1,
            ..Default::default()
        })
    );
    h.host
        .grants()
        .grant_kind::<OptBackendCall>("worker", Dir::Call, Some(RateLimit::per_min(2)), "test")
        .unwrap();
    assert_eq!(
        ask_guest(&h.rt, &cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            allowed: 2,
            rate_limited: 1,
            ..Default::default()
        })
    );

    // Real-clock Wasmtime check (2 per 200 ms window).
    let env = TestHostEnv::new(32 << 20, false);
    env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
    let (_hrf, _rfeeds) = env.app.add(ExtFeedsPlugin, ()).expect("real ExtFeedsPlugin");
    grant_perm_guest_base(env.host.grants(), "real-worker");
    env.host
        .grants()
        .grant_kind::<OptBackendCall>(
            "real-worker",
            Dir::Call,
            Some(RateLimit::new(2, Duration::from_millis(200)).unwrap()),
            "test",
        )
        .unwrap();
    let r_loaded = env
        .host
        .load(&guest_wasm, &env.engine, &env.arr, load_opts("real-worker"))
        .expect("load real-worker");
    assert_eq!(
        wait_mod_real(
            &env.host,
            &r_loaded.m,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10),
        ),
        ModStatus::Running
    );
    let (_hrc, r_cmd) = env
        .app
        .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "real-worker")
        .expect("real client");
    let rb1 = ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 4 }).unwrap();
    assert_eq!(
        rb1,
        PermGuestReply::Burst(BurstReport {
            allowed: 2,
            rate_limited: 2,
            ..Default::default()
        })
    );
    std::thread::sleep(Duration::from_millis(220));
    let rb2 = ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap();
    assert_eq!(
        rb2,
        PermGuestReply::Burst(BurstReport {
            allowed: 2,
            rate_limited: 1,
            ..Default::default()
        })
    );
}
