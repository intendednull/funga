//! WebAssembly module contracts: in-module pass diamond and chain ordering, stopping a suspended
//! async guest actor, generation-tagged handle and actor ID reuse, payload budget rejection before
//! copy, wildcard keyed export restart on demand, cross-type group ordering with batching, and
//! staged hot-swap permission checks.
use funga_stroma::{CallError, Codec, SortEncode};
use funga_stroma_core::erased::Erased;
use funga_stroma_core::slot::Visibility;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus, ReclaimRestart};
use funga_stroma_host::native;
use funga_stroma_host::perm::Dir;
use module_tests::real::TestHostEnv;
use module_tests::wasm;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use test_contract::{ContractCmd, OrderLog};
use test_diamond::JoinOut;

fn enc_str(s: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(s.len() + 1);
    SortEncode::encode_sort(s, &mut b);
    b
}

#[test]
fn module_pass_diamond_chain_and_opt_out_control() {
    let env = TestHostEnv::new(64 << 20, false);
    let bytes = wasm("test-diamond");
    let loaded = env
        .host
        .load(&bytes, &env.engine, &env.arr, LoadOpts::default())
        .expect("load diamond");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let set_pass = native::req(&env.sys, "dia/SetX@1", &enc_str("pass")).unwrap();
    let join_pass = native::state(&env.sys, "dia/Join@1", &enc_str("pass")).unwrap();
    let get_chain = native::req(&env.sys, "dia/GetChain@1", &[]).unwrap();

    for v in 1..=5u32 {
        let rep = native::ask_blocking(&set_pass, &env.sys, &v.to_bytes(), Duration::from_secs(10)).expect("set pass");
        assert_eq!(u32::from_bytes(&rep).unwrap(), v);
        let (_, jb) = join_pass.latest().expect("join pass published synchronously in pass");
        let j = JoinOut::from_bytes(&jb).unwrap();
        assert_eq!(j.a2, v * 10 + 1);
        assert_eq!(j.b, v * 10 + 1);
        assert_eq!(j.mismatches, 0, "module pass sees no mismatches");
        assert_eq!(j.runs, v + 1, "module pass runs join once per input after initial pass");
    }
    let chain_bytes = native::ask_blocking(&get_chain, &env.sys, &[], Duration::from_secs(10)).expect("get chain");
    let chain = Vec::<u32>::from_bytes(&chain_bytes).unwrap();
    assert_eq!(chain, vec![1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3]);

    // Negative control ("nopass") inside the same module.
    let set_bad = native::req(&env.sys, "dia/SetX@1", &enc_str("nopass")).unwrap();
    let join_bad = native::state(&env.sys, "dia/Join@1", &enc_str("nopass")).unwrap();
    for v in 1..=5u32 {
        let _ = native::ask_blocking(&set_bad, &env.sys, &v.to_bytes(), Duration::from_secs(10)).expect("set nopass");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some((_, jb)) = join_bad.latest() {
                let j = JoinOut::from_bytes(&jb).unwrap();
                if j.a2 == v * 10 + 1 && j.b == v * 10 + 1 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "nopass timed out at v={v}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    let (_, jb) = join_bad.latest().unwrap();
    let j = JoinOut::from_bytes(&jb).unwrap();
    assert!(
        j.mismatches > 0 && j.runs > 5,
        "module negative control without pass should observe mismatches and extra runs; got {j:?}"
    );

    let _ = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
}

#[test]
fn module_stop_before_reclaim_aba_budget_wildcard_and_group() {
    let env = TestHostEnv::new(64 << 20, false);

    // Start a controllable native `ctl/SlowBackend@1` responder that holds replies until released.
    let held_replies: Arc<Mutex<Vec<(u64, funga_stroma_core::erased::ReplyFn)>>> = Arc::new(Mutex::new(Vec::new()));
    let backend_core = env
        .sys
        .dyn_slot(
            "ctl/SlowBackend@1",
            "request",
            &[],
            env.sys.root,
            Visibility::Exported,
            false,
        )
        .unwrap();
    let backend_req = match env.sys.erased(&backend_core).unwrap() {
        Erased::Req(r) => r,
        _ => unreachable!(),
    };
    {
        let held = held_replies.clone();
        let req = backend_req.clone();
        let core = backend_core.clone();
        env.sys.actor("slow-backend").own_loop(move |lcx| async move {
            lcx.sys.claim(&core, lcx.rec.id)?;
            lcx.produces(core);
            let mut l = req.notifier().listener_from(0);
            loop {
                while let Some(env) = req.try_recv() {
                    let v = u64::from_bytes(&env.msg).unwrap_or(0);
                    if let Some(r) = env.reply {
                        held.lock().unwrap().push((v, r));
                    }
                }
                std::future::poll_fn(|cx| {
                    if l.poll_changed(cx).is_ready() {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                })
                .await;
            }
        });
    }

    let bytes = wasm("test-contract");
    env.host
        .grants()
        .grant("ctl", "ctl/SlowBackend@1", Dir::Call, None, "test");
    let loaded = env
        .host
        .load(
            &bytes,
            &env.engine,
            &env.arr,
            LoadOpts {
                restart: ModRestart {
                    reclaim: ReclaimRestart::WhenNeeded,
                    ..Default::default()
                },
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load contract guest");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    let cmd = native::req(&env.sys, "ctl/Cmd@1", &[]).unwrap();
    let run_cmd = |c: ContractCmd| -> String {
        let rep = native::ask_blocking(&cmd, &env.sys, &c.to_bytes(), Duration::from_secs(10)).expect("cmd ask");
        String::from_bytes(&rep).unwrap()
    };

    let acct_base = run_cmd(ContractCmd::Accounting);
    assert!(
        acct_base.contains("tasks=0 waiters=0 replies=0"),
        "base accounting: {acct_base}"
    );
    assert!(acct_base.contains("self_stopping=0"));

    // 1. Stop a suspended async guest actor mid-await before reclaim.
    assert_eq!(run_cmd(ContractCmd::SpawnSlow("w1".into())), "spawned:w1");
    let slow_req = native::req(&env.sys, "ctl/SlowReq@1", &enc_str("w1")).unwrap();
    let rx_slow = slow_req
        .send(&100u64.to_bytes(), 0, true, None, None, env.sys.rt.now(), 0)
        .unwrap()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while held_replies.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "slow_worker did not call SlowBackend");
        std::thread::sleep(Duration::from_millis(2));
    }

    assert_eq!(run_cmd(ContractCmd::StopSlow("w1".into())), "stopped:w1");

    let res = native::block_on_timeout(rx_slow, Duration::from_secs(10)).expect("rx_slow completed");
    assert_eq!(
        res,
        Err(CallError::Stopped),
        "stopped suspended async worker returns CallError::Stopped"
    );

    // Release the late backend reply after the actor was stopped and reclaimed.
    for (v, r) in held_replies.lock().unwrap().drain(..) {
        r(Ok((v * 2).to_bytes().into()));
    }
    let acct_after = run_cmd(ContractCmd::Accounting);
    assert_eq!(
        loaded.m.health().traps,
        0,
        "no traps after late reply to stopped async actor"
    );
    assert_eq!(
        acct_after, acct_base,
        "guest accounting returns to baseline after stop-while-suspended"
    );

    // Spawn a fresh worker on the same key and verify it completes end to end.
    assert_eq!(run_cmd(ContractCmd::SpawnSlow("w1".into())), "spawned:w1");
    let slow_req2 = native::req(&env.sys, "ctl/SlowReq@1", &enc_str("w1")).unwrap();
    let rx_slow2 = slow_req2
        .send(&41u64.to_bytes(), 0, true, None, None, env.sys.rt.now(), 0)
        .unwrap()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while held_replies.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
    for (v, r) in held_replies.lock().unwrap().drain(..) {
        r(Ok(v.to_bytes().into()));
    }
    let got2 = native::block_on_timeout(rx_slow2, Duration::from_secs(10))
        .unwrap()
        .expect("ok2");
    assert_eq!(u64::from_bytes(&got2).unwrap(), 42);
    assert_eq!(run_cmd(ContractCmd::StopSlow("w1".into())), "stopped:w1");
    assert_eq!(run_cmd(ContractCmd::Accounting), acct_base);

    // 2. Generation-tagged slot handle and actor ID reuse checks.
    assert_eq!(run_cmd(ContractCmd::TestAba), "ABA_OK");

    // 3. Pre-copy payload budget and bounds checks reject oversized buffers before copying.
    let copy_before = loaded.m.boundary().host_copy_bytes;
    let pub_rep = run_cmd(ContractCmd::OversizedPublish(10_000_000));
    assert!(
        pub_rep.contains("OutOfMemory"),
        "oversized publish returns OutOfMemory: {pub_rep}"
    );
    let call_rep = run_cmd(ContractCmd::OversizedCall(10_000_000));
    assert!(
        call_rep.contains("OutOfMemory"),
        "oversized call returns OutOfMemory: {call_rep}"
    );
    let fd_rep = run_cmd(ContractCmd::OversizedFdWrite(200));
    assert!(
        fd_rep.contains("fd_write_rc=28"),
        "oversized iovecs returns EINVAL(28): {fd_rep}"
    );
    let copy_after = loaded.m.boundary().host_copy_bytes;
    assert!(
        copy_after - copy_before < 4096,
        "pre-copy budget check failed: copied {} bytes instead of rejecting before copy",
        copy_after - copy_before
    );

    // 4. Module group cross-type ordering and Batch<M>.
    let pa = native::req(&env.sys, "ctl/PushA@1", &[]).unwrap();
    let pb = native::req(&env.sys, "ctl/PushB@1", &[]).unwrap();
    let pbatch = native::req(&env.sys, "ctl/PushBatch@1", &[]).unwrap();
    let ord_log = native::state(&env.sys, "ctl/OrderLog@1", &[]).unwrap();
    env.host.pause(&loaded.m);
    pa.send(&1u32.to_bytes(), 0, false, None, None, env.sys.rt.now(), 0)
        .unwrap();
    pb.send(&2u32.to_bytes(), 0, false, None, None, env.sys.rt.now(), 0)
        .unwrap();
    pa.send(&3u32.to_bytes(), 0, false, None, None, env.sys.rt.now(), 0)
        .unwrap();
    pb.send(&4u32.to_bytes(), 0, false, None, None, env.sys.rt.now(), 0)
        .unwrap();
    env.host.resume(&loaded.m);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((_, b)) = ord_log.latest() {
            let log = OrderLog::from_bytes(&b).unwrap();
            if log.items.len() == 4 {
                assert_eq!(log.items, vec!["A:1", "B:2", "A:3", "B:4"]);
                break;
            }
        }
        assert!(Instant::now() < deadline, "module group order timed out");
        std::thread::sleep(Duration::from_millis(2));
    }
    env.host.pause(&loaded.m);
    for v in 20..23u32 {
        pbatch
            .send(&v.to_bytes(), 0, false, None, None, env.sys.rt.now(), 0)
            .unwrap();
    }
    env.host.resume(&loaded.m);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((_, b)) = ord_log.latest() {
            let log = OrderLog::from_bytes(&b).unwrap();
            if log.items.len() == 7 {
                assert_eq!(log.batch_calls, 1);
                assert_eq!(log.items[4..], ["BATCH:20", "BATCH:21", "BATCH:22"]);
                break;
            }
        }
        assert!(Instant::now() < deadline, "module group batch timed out");
        std::thread::sleep(Duration::from_millis(2));
    }

    // 5. Wildcard keyed export wakes a reclaimed module on demand and keeps its state.
    let wc_ping = native::req(&env.sys, "ctl/WcPing@1", &enc_str("alpha")).unwrap();
    let r1 = native::ask_blocking(&wc_ping, &env.sys, &5u32.to_bytes(), Duration::from_secs(10)).expect("ping1");
    assert_eq!(u32::from_bytes(&r1).unwrap(), 5);

    env.host.reclaim(&loaded.m);
    env.host
        .wait_status(
            &loaded.m,
            |s| matches!(s, ModStatus::Reclaimed),
            Duration::from_secs(10),
        )
        .expect("reclaimed");
    assert_eq!(env.host.status(&loaded.m), ModStatus::Reclaimed);

    let r2 = native::ask_blocking(&wc_ping, &env.sys, &7u32.to_bytes(), Duration::from_secs(10))
        .expect("ping2 after reclaim");
    assert_eq!(
        u32::from_bytes(&r2).unwrap(),
        12,
        "wildcard export wakes ReclaimRestart::WhenNeeded and preserves state"
    );
    assert_eq!(env.host.status(&loaded.m), ModStatus::Running);

    let rep = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert!(
        rep.slots_left.is_empty(),
        "clean unload left slots: {:?}",
        rep.slots_left
    );
}

#[test]
fn module_staged_swap_checks_permissions_before_stopping_running_instance() {
    let env = TestHostEnv::new(64 << 20, false);
    let bytes_v1 = wasm("test-diamond");
    let loaded = env
        .host
        .load(&bytes_v1, &env.engine, &env.arr, LoadOpts::default())
        .expect("load");
    env.host
        .wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .expect("running");

    // Pre-compiling via stage() pays compile time outside swap_staged().
    let staged = env.host.stage(&bytes_v1, &env.engine).expect("stage");
    assert!(staged.compile_duration() > Duration::ZERO);
    let rep = env.host.swap_staged(&loaded.m, staged).expect("swap_staged");
    assert_eq!(rep.compile, Duration::ZERO, "swap_staged excludes compile latency");
    assert_eq!(env.host.status(&loaded.m), ModStatus::Running);

    // Swapping to a module with an ungranted required need is refused before stopping the running instance.
    let bad_bytes = funga_stroma_host::decl::append_custom_section(
        &bytes_v1,
        "stroma-decl",
        b"{\"need\":\"secret/Forbidden@1\",\"shape\":\"request\",\"dir\":\"call\",\"required\":true}\n",
    );
    let bad_staged = env.host.stage(&bad_bytes, &env.engine).expect("stage bad");
    let gen_before = loaded.m.instance_gen();
    let err = env
        .host
        .swap_staged(&loaded.m, bad_staged)
        .expect_err("ungranted swap must be refused");
    assert!(err.contains("waiting for permission"), "unexpected error: {err}");
    assert_eq!(
        loaded.m.instance_gen(),
        gen_before,
        "refused swap must not stop the running instance"
    );

    let _ = env.host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
}
