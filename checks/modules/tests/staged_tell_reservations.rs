//! Staged `tell` mailbox reservations: per-sender share bound, combined total-share cap across
//! colluding senders, rollback release, and commit-time gone-target logging.
use funga_stroma::{CallError, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, wait_real_status};
use module_tests::wasm;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use test_ops_types::{HostileAttackCmd, HostileHoldReq, HostileSinkMsg};

fn parse_kv_u32(s: &str, key: &str) -> u32 {
    for part in s.split(',') {
        if let Some(rest) = part.strip_prefix(&format!("{key}:")) {
            return rest.parse().unwrap_or(0);
        }
    }
    0
}

#[test]
fn staged_tell_reservations_enforce_sender_share_rollback_and_gone_log() {
    let rt = Runtime::builder()
        .native_workers(4)
        .module_workers(2)
        .staged_tell_sender_share_pct(25)
        .build();
    assert_eq!(rt.staged_tell_sender_share_pct(), 25);

    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let sink_got: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let sink_popped = Arc::new(AtomicU64::new(0));
    let sink_gate = Arc::new(AtomicBool::new(true));
    let hold_gate = Arc::new(AtomicBool::new(true));
    let hold_entered = Arc::new(AtomicBool::new(false));

    struct SinkPlugin {
        got: Arc<parking_lot::Mutex<Vec<u64>>>,
        sink_popped: Arc<AtomicU64>,
        sink_gate: Arc<AtomicBool>,
        hold_gate: Arc<AtomicBool>,
        hold_entered: Arc<AtomicBool>,
    }
    struct SinkFace {
        sink: To<HostileSinkMsg>,
        hold: To<HostileHoldReq>,
    }
    impl Plugin for SinkPlugin {
        type Face = SinkFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<SinkFace, SetupError> {
            let sink = s.message::<HostileSinkMsg>(());
            let hold = s.message::<HostileHoldReq>(());
            let got = self.got;
            let sp = self.sink_popped;
            let sg = self.sink_gate;
            s.actor(
                move |m: In<HostileSinkMsg>| {
                    sp.fetch_add(1, Ordering::AcqRel);
                    while !sg.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    got.lock().push(m.0);
                },
                sink,
            );
            let hg = self.hold_gate;
            let he = self.hold_entered;
            s.actor(
                move |m: In<HostileHoldReq>| -> Reply<u64> {
                    he.store(true, Ordering::Release);
                    while !hg.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Reply(m.0)
                },
                hold,
            );
            Ok(SinkFace { sink, hold })
        }
    }

    let (h_sink, sink_face) = rt
        .add(
            SinkPlugin {
                got: sink_got.clone(),
                sink_popped: sink_popped.clone(),
                sink_gate: sink_gate.clone(),
                hold_gate: hold_gate.clone(),
                hold_entered: hold_entered.clone(),
            },
            (),
        )
        .expect("SinkPlugin");
    let wait_prime_popped = |prev: u64| {
        let dl = Instant::now() + Duration::from_secs(10);
        while sink_popped.load(Ordering::Acquire) <= prev {
            assert!(Instant::now() < dl, "sink actor did not pop prime message");
            std::thread::sleep(Duration::from_millis(2));
        }
    };

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "resv-test/NatBurst@1", reply = (u32, u32))]
    struct NatBurstCmd {
        count: u32,
        tag_base: u64,
    }
    struct NatBurstPlugin {
        sink: To<HostileSinkMsg>,
    }
    impl Plugin for NatBurstPlugin {
        type Face = To<NatBurstCmd>;
        fn build(self, k: Key, s: &mut Setup) -> Result<To<NatBurstCmd>, SetupError> {
            let cmd = s.message::<NatBurstCmd>(k);
            s.actor(
                |m: In<NatBurstCmd>, sink: To<HostileSinkMsg>| -> Reply<(u32, u32)> {
                    let mut ok = 0u32;
                    let mut full = 0u32;
                    for i in 0..m.count {
                        match sink.try_send(HostileSinkMsg(m.tag_base + u64::from(i))) {
                            Ok(()) => ok += 1,
                            Err(CallError::Full) => full += 1,
                            Err(_) => {}
                        }
                    }
                    Reply((ok, full))
                },
                (cmd, self.sink),
            );
            Ok(cmd)
        }
    }

    let (h_nb, nat_burst) = rt
        .add(NatBurstPlugin { sink: sink_face.sink }, "honest-1")
        .expect("NatBurstPlugin 1");
    let (h_nb2, nat_burst2) = rt
        .add(NatBurstPlugin { sink: sink_face.sink }, "honest-2")
        .expect("NatBurstPlugin 2");

    host.grants()
        .grant("resv-wasm", "hostile-sink/Sink@1", Dir::Call, None, "test");
    host.grants()
        .grant("resv-wasm", "hostile-sink/Hold@1", Dir::Call, None, "test");
    let loaded = host
        .load(&wasm("test-hostile"), &eng, &arr, load_opts("resv-wasm"))
        .expect("load resv-wasm");
    assert_eq!(
        wait_real_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10)),
        ModStatus::Running
    );

    struct AttackCli(String);
    impl Plugin for AttackCli {
        type Face = To<HostileAttackCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<HostileAttackCmd>(&self.0, ()))
        }
    }
    let (h_ac, attack_to) = rt.add(AttackCli("resv-wasm".into()), "ac").expect("AttackCli");

    // Subtest A: busy 64-slot target reports Full beyond 25% share (16 slots) and delivers all ok tells.
    let p0 = sink_popped.load(Ordering::Acquire);
    sink_gate.store(false, Ordering::Release);
    sink_face.sink.try_send(HostileSinkMsg(1)).expect("prime");
    wait_prime_popped(p0);

    let (nat_ok, nat_full) = rt
        .block_on(nat_burst.ask(NatBurstCmd {
            count: 200,
            tag_base: 10_000,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(nat_ok, 16);
    assert_eq!(nat_full, 184);
    sink_gate.store(true, Ordering::Release);
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < 1 + nat_ok as usize {
        assert!(Instant::now() < dl, "native staged tells did not drain");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink_got.lock().len(), 1 + nat_ok as usize);
    sink_got.lock().clear();

    let p1 = sink_popped.load(Ordering::Acquire);
    sink_gate.store(false, Ordering::Release);
    sink_face.sink.try_send(HostileSinkMsg(2)).expect("prime2");
    wait_prime_popped(p1);

    let wasm_res = rt
        .block_on(attack_to.ask(HostileAttackCmd::TellBurst {
            count: 200,
            tag_base: 20_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    let wasm_ok = parse_kv_u32(&wasm_res, "ok");
    let wasm_full = parse_kv_u32(&wasm_res, "full");
    assert_eq!(wasm_ok, 16, "got {wasm_res}");
    assert_eq!(wasm_full, 184, "got {wasm_res}");
    sink_gate.store(true, Ordering::Release);
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < 1 + wasm_ok as usize {
        assert!(Instant::now() < dl, "module staged tells did not drain");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink_got.lock().len(), 1 + wasm_ok as usize);
    sink_got.lock().clear();

    // Subtest B: stalled module holding its 25% share cannot starve honest native senders.
    let p2 = sink_popped.load(Ordering::Acquire);
    sink_gate.store(false, Ordering::Release);
    hold_gate.store(false, Ordering::Release);
    hold_entered.store(false, Ordering::Release);
    sink_face.sink.try_send(HostileSinkMsg(3)).expect("prime3");
    wait_prime_popped(p2);

    let rt_att = rt.clone();
    let att_to = attack_to;
    let att_jh = std::thread::spawn(move || {
        rt_att
            .block_on(att_to.ask(HostileAttackCmd::TellReserveAndHold {
                count: 200,
                tag_base: 30_000,
            }))
            .unwrap()
            .unwrap()
            .unwrap()
    });
    let dl = Instant::now() + Duration::from_secs(10);
    while !hold_entered.load(Ordering::Acquire) {
        assert!(Instant::now() < dl, "attacker did not reach Hold");
        std::thread::sleep(Duration::from_millis(2));
    }

    let (h1_ok, h1_full) = rt
        .block_on(nat_burst.ask(NatBurstCmd {
            count: 16,
            tag_base: 40_000,
        }))
        .unwrap()
        .unwrap();
    let (h2_ok, h2_full) = rt
        .block_on(nat_burst2.ask(NatBurstCmd {
            count: 16,
            tag_base: 50_000,
        }))
        .unwrap()
        .unwrap();
    assert_eq!((h1_ok, h1_full), (16, 0));
    assert_eq!((h2_ok, h2_full), (16, 0));

    hold_gate.store(true, Ordering::Release);
    let att_rep = att_jh.join().expect("attacker join");
    assert_eq!(parse_kv_u32(&att_rep, "ok"), 16, "got {att_rep}");
    sink_gate.store(true, Ordering::Release);
    let expected = 1 + 16 + 16 + 16;
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < expected {
        assert!(Instant::now() < dl, "starvation drain timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
    sink_got.lock().clear();

    // Subtest C: error rollback releases reservations immediately.
    let p3 = sink_popped.load(Ordering::Acquire);
    sink_gate.store(false, Ordering::Release);
    sink_face.sink.try_send(HostileSinkMsg(4)).expect("prime4");
    wait_prime_popped(p3);

    let fail_res = rt
        .block_on(attack_to.ask(HostileAttackCmd::TellReserveThenFail {
            count: 16,
            tag_base: 60_000,
        }))
        .unwrap();
    assert!(fail_res.is_err());
    let after_rb = rt
        .block_on(attack_to.ask(HostileAttackCmd::TellBurst {
            count: 16,
            tag_base: 70_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        (parse_kv_u32(&after_rb, "ok"), parse_kv_u32(&after_rb, "full")),
        (16, 0),
        "rollback did not release reservations: {after_rb}"
    );
    sink_gate.store(true, Ordering::Release);
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < 1 + 16 {
        assert!(Instant::now() < dl);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!sink_got.lock().iter().any(|&v| (60_000..60_020).contains(&v)));

    // Subtest D: target removed between reserve and commit is counted and logged.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "resv-test/TmpTarget@1", key = (), reply = ())]
    struct TmpTargetMsg(u64);
    struct TmpTargetPlugin;
    impl Plugin for TmpTargetPlugin {
        type Face = To<TmpTargetMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<TmpTargetMsg>, SetupError> {
            let m = s.message::<TmpTargetMsg>(());
            s.actor(|_m: In<TmpTargetMsg>| {}, m);
            Ok(m)
        }
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "resv-test/SendThenHold@1", key = (), reply = ())]
    struct SendThenHold;
    struct GoneCommitSender {
        target: To<TmpTargetMsg>,
        hold: To<HostileHoldReq>,
    }
    impl Plugin for GoneCommitSender {
        type Face = To<SendThenHold>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SendThenHold>, SetupError> {
            let cmd = s.message::<SendThenHold>(());
            s.actor(
                |_m: In<SendThenHold>, t: To<TmpTargetMsg>, h: To<HostileHoldReq>| async move {
                    t.try_send(TmpTargetMsg(999))?;
                    let _ = h.ask(HostileHoldReq(999)).await?;
                    Ok::<_, CallError>(Reply(()))
                },
                (cmd, self.target, self.hold),
            );
            Ok(cmd)
        }
    }

    let (h_tmp, tmp_to) = rt.add(TmpTargetPlugin, ()).expect("TmpTargetPlugin");
    let (h_gcs, gcs_to) = rt
        .add(
            GoneCommitSender {
                target: tmp_to,
                hold: sink_face.hold,
            },
            (),
        )
        .expect("GoneCommitSender");
    let csf0 = rt.commit_send_failures();
    hold_gate.store(false, Ordering::Release);
    hold_entered.store(false, Ordering::Release);
    let rt_gcs = rt.clone();
    let gcs_jh = std::thread::spawn(move || rt_gcs.block_on(gcs_to.ask(SendThenHold)).unwrap().unwrap());
    let dl = Instant::now() + Duration::from_secs(10);
    while !hold_entered.load(Ordering::Acquire) {
        assert!(Instant::now() < dl, "GoneCommitSender did not reach Hold");
        std::thread::sleep(Duration::from_millis(2));
    }
    rt.remove(h_tmp);
    hold_gate.store(true, Ordering::Release);
    gcs_jh.join().expect("gcs join");
    let dl = Instant::now() + Duration::from_secs(10);
    while rt.commit_send_failures() <= csf0 {
        assert!(Instant::now() < dl, "commit_send_failures did not increment");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(host.commit_send_failures() > csf0);
    let csf_logs = rt.commit_send_failure_logs();
    assert!(csf_logs.iter().any(|l| l.contains("TmpTarget@1")), "logs={csf_logs:?}");
    let dl = Instant::now() + Duration::from_secs(10);
    loop {
        let log_hist = core.log.as_ref().unwrap().history.get().unwrap().unwrap_or_default();
        if log_hist
            .entries
            .iter()
            .any(|e| e.message.contains("TmpTarget@1") && e.message.contains("commit"))
        {
            break;
        }
        assert!(
            Instant::now() < dl,
            "core/Log@1 did not record commit-time send failure: {:?}",
            log_hist.entries
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    let _ = host.unload(&loaded.m, Duration::from_secs(10));
    rt.remove(h_gcs);
    rt.remove(h_ac);
    rt.remove(h_nb2);
    rt.remove(h_nb);
    rt.remove(h_sink);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn colluding_senders_cap_combined_reservations_without_starving_honest_sender() {
    let rt = Runtime::builder().native_workers(4).module_workers(4).build();
    assert_eq!(rt.staged_tell_sender_share_pct(), 25);
    assert_eq!(rt.staged_tell_total_share_pct(), 50);

    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let sink_got: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let sink_popped = Arc::new(AtomicU64::new(0));
    let sink_gate = Arc::new(AtomicBool::new(true));
    let hold_gate = Arc::new(AtomicBool::new(false));
    let hold_entered = Arc::new(AtomicU64::new(0));

    struct ColSinkPlugin {
        got: Arc<parking_lot::Mutex<Vec<u64>>>,
        sink_popped: Arc<AtomicU64>,
        sink_gate: Arc<AtomicBool>,
        hold_gate: Arc<AtomicBool>,
        hold_entered: Arc<AtomicU64>,
    }
    impl Plugin for ColSinkPlugin {
        type Face = To<HostileSinkMsg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<HostileSinkMsg>, SetupError> {
            let sink = s.message::<HostileSinkMsg>(());
            let hold = s.message::<HostileHoldReq>(());
            let got = self.got;
            let sp = self.sink_popped;
            let sg = self.sink_gate;
            s.actor(
                move |m: In<HostileSinkMsg>| {
                    sp.fetch_add(1, Ordering::AcqRel);
                    while !sg.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    got.lock().push(m.0);
                },
                sink,
            );
            let hg = self.hold_gate;
            let he = self.hold_entered;
            s.actor(
                move |m: In<HostileHoldReq>| {
                    let hg2 = hg.clone();
                    let he2 = he.clone();
                    async move {
                        he2.fetch_add(1, Ordering::AcqRel);
                        while !hg2.load(Ordering::Acquire) {
                            let _ = funga_stroma::sleep(Duration::from_millis(5)).await;
                        }
                        Reply(m.0)
                    }
                },
                hold,
            );
            Ok(sink)
        }
    }
    let (h_sink, sink_to) = rt
        .add(
            ColSinkPlugin {
                got: sink_got.clone(),
                sink_popped: sink_popped.clone(),
                sink_gate: sink_gate.clone(),
                hold_gate: hold_gate.clone(),
                hold_entered: hold_entered.clone(),
            },
            (),
        )
        .expect("ColSinkPlugin");

    let staged = StagedModule::compile(&wasm("test-hostile"), &eng).expect("compile hostile");
    let mut loaded_mods = Vec::new();
    let mut cli_handles = Vec::new();
    let mut attack_tos = Vec::new();

    struct ColCli(String);
    impl Plugin for ColCli {
        type Face = To<HostileAttackCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<HostileAttackCmd>(&self.0, ()))
        }
    }

    for i in 1..=4u32 {
        let name = format!("col-{i}");
        host.grants()
            .grant(&name, "hostile-sink/Sink@1", Dir::Call, None, "test");
        host.grants()
            .grant(&name, "hostile-sink/Hold@1", Dir::Call, None, "test");
        let l = host
            .load_staged(&staged, &arr, load_opts(&name))
            .expect("load colluder");
        assert_eq!(
            wait_real_status(&l.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10)),
            ModStatus::Running
        );
        let (hc, to) = rt.add(ColCli(name.clone()), name).expect("ColCli");
        loaded_mods.push(l);
        cli_handles.push(hc);
        attack_tos.push(to);
    }

    let mut jhs = Vec::new();
    for (idx, to) in attack_tos.iter().copied().enumerate() {
        let rt_c = rt.clone();
        jhs.push(std::thread::spawn(move || {
            rt_c.block_on(to.ask(HostileAttackCmd::TellReserveAndHold {
                count: 64,
                tag_base: (idx as u64 + 1) * 10_000,
            }))
            .unwrap()
            .unwrap()
            .unwrap()
        }));
    }

    let dl = Instant::now() + Duration::from_secs(10);
    while hold_entered.load(Ordering::Acquire) == 0
        || !loaded_mods.iter().all(|l| {
            host.module_facts(&l.m)
                .waiting_on
                .as_deref()
                .is_some_and(|w| w.contains("hostile-sink/Hold@1"))
        })
    {
        assert!(Instant::now() < dl, "all 4 colluders did not reach Hold");
        std::thread::sleep(Duration::from_millis(2));
    }

    // Honest direct sender delivers 40/40 while consumer drains.
    let mut honest_ok_drain = 0u32;
    let dl_drain = Instant::now() + Duration::from_secs(10);
    for i in 0..40u64 {
        if i < 32 {
            if sink_to.try_send(HostileSinkMsg(80_000 + i)).is_ok() {
                honest_ok_drain += 1;
            }
        } else {
            loop {
                match sink_to.try_send(HostileSinkMsg(80_000 + i)) {
                    Ok(()) => {
                        honest_ok_drain += 1;
                        break;
                    }
                    Err(CallError::Full) if Instant::now() < dl_drain => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        }
    }
    assert_eq!(honest_ok_drain, 40);
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < 40 {
        assert!(Instant::now() < dl);
        std::thread::sleep(Duration::from_millis(5));
    }

    // Even with consumer paused, 50% unreserved headroom accepts 32 immediate honest tells.
    sink_gate.store(false, Ordering::Release);
    sink_to.try_send(HostileSinkMsg(89_999)).expect("prime paused consumer");
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_popped.load(Ordering::Acquire) < 41 {
        assert!(Instant::now() < dl);
        std::thread::sleep(Duration::from_millis(2));
    }
    let mut honest_ok_paused = 0u32;
    for i in 0..32u64 {
        if sink_to.try_send(HostileSinkMsg(90_000 + i)).is_ok() {
            honest_ok_paused += 1;
        }
    }
    assert_eq!(honest_ok_paused, 32);
    sink_gate.store(true, Ordering::Release);

    // Releasing hold commits all 32 reserved tells across the 4 colluders.
    hold_gate.store(true, Ordering::Release);
    let mut total_col_ok = 0u32;
    let mut total_col_full = 0u32;
    for jh in jhs {
        let rep = jh.join().expect("colluder join");
        let ok = parse_kv_u32(&rep, "ok");
        let full = parse_kv_u32(&rep, "full");
        assert!(ok <= 16, "single colluder exceeded 25% share: {rep}");
        total_col_ok += ok;
        total_col_full += full;
    }
    assert_eq!(total_col_ok, 32, "combined reservations must cap at 50% (32)");
    assert_eq!(total_col_full, 4 * 64 - 32);

    let expected_total = 40 + 1 + 32 + total_col_ok as usize;
    let dl = Instant::now() + Duration::from_secs(10);
    while sink_got.lock().len() < expected_total {
        assert!(Instant::now() < dl);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink_got.lock().len(), expected_total);

    for l in loaded_mods {
        let _ = host.unload(&l.m, Duration::from_secs(10));
    }
    for hc in cli_handles {
        rt.remove(hc);
    }
    rt.remove(h_sink);
    rt.remove(h_core);
    rt.shutdown();
}
