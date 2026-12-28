//! End-to-end WebAssembly module ABI runtime tests: lazy family reads and live windows,
//! zero own-family copy and room-scale memory bounds, active-turn send places and undeclared
//! target refusal, atomic batch rollback, ingress buffer resizing, and external watches.

use funga_stroma::{FamilyRead, FamilySlot, In, Key, Message, Plugin, Reply, Setup, SetupError, To, WindowSpec};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, try_engine};
use module_tests::wasm;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use test_abi_types::{
    AsyncSendRollbackMsg, BatchEv, BatchRow, BatchState, DeliveredRow, ExtWatchSink, ExtWatchState, Idle16Ping,
    Idle64Ping, IdleTargetMsg, KeyedChildMsg, RoomCmd, RoomReply, SetupDeclSink, SinkMsg, StageBatchMsg, SuiteCmd,
    SuiteReply, UndeclSink, ViewportView, WinObserved, WinRow,
};

#[test]
fn family_read_first_poll_always_pending_and_windows_live() {
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "abi_suite/WinSeedCmd@1", reply = ())]
    struct WinSeedCmd(i64, String);

    struct WinProvider;
    #[derive(Clone)]
    struct WinProviderFace {
        seed: To<WinSeedCmd>,
        fam: FamilyRead<WinRow>,
        suite_cmd: To<SuiteCmd>,
        win_obs: funga_stroma::Read<WinObserved>,
    }
    impl Plugin for WinProvider {
        type Face = WinProviderFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let fam = s.family_slot::<WinRow>(());
            let fam_ro = fam.read_only();
            let seed = s.message::<WinSeedCmd>(());
            s.actor(
                |m: In<WinSeedCmd>, f: FamilySlot<WinRow>| -> Reply<()> {
                    let WinSeedCmd(k, label) = m.into_inner();
                    let _ = f.put(k, WinRow { label });
                    Reply(())
                },
                (seed, fam),
            );
            Ok(WinProviderFace {
                seed,
                fam: fam_ro,
                suite_cmd: s.import_message_from::<SuiteCmd>("abi-suite", ()),
                win_obs: s.import_state_from::<WinObserved>("abi-suite", ()),
            })
        }
    }

    let rt = funga_stroma::Runtime::stepped(2305);
    let host = Host::new(rt.host_system().clone(), 32 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/WinRow@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt.add(WinProvider, "win-prov").expect("prov");

    for k in [-10i64, -5, 0, 5, 10, 20] {
        rt.block_on(face.seed.ask(WinSeedCmd(k, format!("r{k}"))))
            .expect("block")
            .expect("seed");
    }

    // Native single-poll check: even though `-5` is in host RAM, poll 1 of `get`, `len`, and
    // `range_limited` yields `Poll::Pending`.
    {
        let mut cx = Context::from_waker(Waker::noop());
        let mut fut_get = pin!(face.fam.get(-5));
        assert!(
            matches!(fut_get.as_mut().poll(&mut cx), Poll::Pending),
            "native FamilyRead::get poll 1 must yield Poll::Pending"
        );
        let mut fut_len = pin!(face.fam.len());
        assert!(
            matches!(fut_len.as_mut().poll(&mut cx), Poll::Pending),
            "native FamilyRead::len poll 1 must yield Poll::Pending"
        );
        let mut fut_rng = pin!(face.fam.range_limited(.., 4));
        assert!(
            matches!(fut_rng.as_mut().poll(&mut cx), Poll::Pending),
            "native FamilyRead::range_limited poll 1 must yield Poll::Pending"
        );
    }

    // WebAssembly single-poll check plus live `tail`, `head`, `around`, and revocation.
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let suite_wasm = wasm("test-abi-suite");
    let m = host
        .load(
            &suite_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    let single_rep = rt
        .block_on(face.suite_cmd.ask(SuiteCmd::SinglePollFamilyGet(-5)))
        .expect("block")
        .expect("ask")
        .expect("SinglePollFamilyGet");
    assert_eq!(
        single_rep,
        SuiteReply::SinglePollWasPending {
            first_poll_pending: true,
            awaited_val: Some(WinRow { label: "r-5".into() }),
        },
        "WASM FamilyRead::get poll 1 must be Poll::Pending and resolve when awaited"
    );

    let obs0 = face.win_obs.get().expect("ok").expect("obs0");
    assert_eq!(obs0.tail_keys, vec![5, 10, 20]);
    assert_eq!(obs0.head_keys, vec![-10, -5]);
    assert_eq!(obs0.around_keys, vec![5, 10, 20]);
    assert_eq!(obs0.total_len, 6);

    let _ = rt
        .block_on(
            face.suite_cmd
                .ask(SuiteCmd::SetWindowCursor(WindowSpec::around(0, 1, 1))),
        )
        .expect("block")
        .expect("ask")
        .expect("set cursor");
    let _ = rt.run_until_settled(3_000);
    let obs1 = face.win_obs.get().expect("ok").expect("obs1");
    assert_eq!(obs1.around_keys, vec![-5, 0, 5]);

    host.grants().revoke("abi-suite", "abi_suite/WinRow@1", Dir::Read);
    let _ = rt.run_until_settled(3_000);
    let obs_rev = face.win_obs.get().expect("ok").expect("obs_rev");
    assert!(obs_rev.tail_keys.is_empty() && obs_rev.head_keys.is_empty() && obs_rev.around_keys.is_empty());
    assert_eq!(obs_rev.total_len, 0);
}

#[test]
fn zero_own_family_copy_and_room_10k_under_memory_limit() {
    // Part A: `test-abi-suite` (4 MiB strict) writes 160 x 8 KiB (1.31 MiB) rows into its own
    // `FamilySlot` without growing guest linear memory, then hits `CallError::OutOfMemory` cleanly
    // when exceeding the 4 MiB strict module budget.
    {
        struct SuiteCaller;
        impl Plugin for SuiteCaller {
            type Face = To<SuiteCmd>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok(s.import_message_from::<SuiteCmd>("abi-suite", ()))
            }
        }
        let rt = funga_stroma::Runtime::stepped(2306);
        let host = Host::new(rt.host_system().clone(), 16 << 20);
        host.grants()
            .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
        host.grants()
            .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
        let (_, cli) = rt.add(SuiteCaller, "caller").expect("caller");
        let eng = try_engine(WtConfig::without_ticker()).expect("wt");
        let arr = Arrangement::for_runtime(&rt);
        let bytes = wasm("test-abi-suite");
        let m = host
            .load(
                &bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("abi-suite".into()),
                    ..Default::default()
                },
            )
            .expect("load");
        let _ = rt.run_until_settled(3_000);

        let mut warmup_gbytes = 0u64;
        for batch in 0..10u64 {
            let rep = rt
                .block_on(cli.ask(SuiteCmd::FloodBigRows {
                    start: batch * 16,
                    count: 16,
                    row_bytes: 8_192,
                }))
                .expect("block")
                .expect("ask")
                .expect("160 x 8 KiB rows fit in 4 MiB strict module without guest retention");
            let SuiteReply::GuestMemBytes(gbytes) = rep else {
                panic!("unexpected reply: {rep:?}");
            };
            if batch == 1 {
                warmup_gbytes = gbytes;
            }
            assert!(
                gbytes <= (5 << 19),
                "guest linear memory must not retain own-family rows (got {gbytes} B after batch {batch})"
            );
            if batch >= 2 {
                assert_eq!(
                    gbytes, warmup_gbytes,
                    "zero linear-memory growth across >1 MiB of own-family writes"
                );
            }
        }
        assert!(host.module_facts(&m.m).host_bytes >= 1_300_000);

        let mut saw_oom = false;
        for extra in 0..15u64 {
            let res = rt
                .block_on(cli.ask(SuiteCmd::FloodBigRows {
                    start: 10_000 + extra * 16,
                    count: 16,
                    row_bytes: 8_192,
                }))
                .expect("block")
                .expect("ask");
            if res == Err(funga_stroma::CallError::OutOfMemory) {
                saw_oom = true;
                break;
            }
            assert!(res.is_ok(), "unexpected error before OutOfMemory: {res:?}");
        }
        assert!(saw_oom, "exceeding 4 MiB strict module budget must return OutOfMemory");
        assert_eq!(host.status(&m.m), ModStatus::Running);
    }

    // Part B: 10,000 room messages (~220 B payload each across two host-owned families, a 10,000-entry
    // dedup set, and a live 20-row window) keep WASM linear memory <= 2.65 MiB (2,778,726 B).
    {
        struct RoomCaller;
        #[derive(Clone)]
        struct RoomCallerFace {
            cmd: To<RoomCmd>,
            view: funga_stroma::Read<ViewportView>,
        }
        impl Plugin for RoomCaller {
            type Face = RoomCallerFace;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                Ok(RoomCallerFace {
                    cmd: s.import_message_from::<RoomCmd>("room-family", ()),
                    view: s.import_state_from::<ViewportView>("room-family", ()),
                })
            }
        }
        let rt = funga_stroma::Runtime::stepped(2361);
        let host = Host::new(rt.host_system().clone(), 96 << 20);
        let (_, face) = rt.add(RoomCaller, "room-cli").expect("room-cli");
        let eng = try_engine(WtConfig::without_ticker()).expect("wt");
        let arr = Arrangement::for_runtime(&rt);
        let room_wasm = wasm("test-room-family");
        let m = host
            .load(
                &room_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("room-family".into()),
                    ..Default::default()
                },
            )
            .expect("load room-family");
        let _ = rt.run_until_settled(3_000);
        assert_eq!(host.status(&m.m), ModStatus::Running);

        for b in 0..40u64 {
            let rep = rt
                .block_on(face.cmd.ask(RoomCmd::DeliverBatch {
                    start_seq: b * 250 + 1,
                    count: 250,
                    pad_len: 170,
                    broadcast_net: false,
                }))
                .expect("block")
                .expect("ask")
                .expect("deliver batch");
            assert_eq!(
                rep,
                RoomReply::Delivered {
                    total_ids: ((b + 1) * 250) as u32,
                }
            );
        }
        let _ = rt.run_until_settled(5_000);

        let facts = host.module_facts(&m.m);
        assert!(
            facts.guest_bytes <= 2_778_726,
            "room WASM linear memory at 10,000 messages must be <= 2.65 MiB (2,778,726 B), got {} B",
            facts.guest_bytes
        );

        let view = face.view.get().expect("ok").expect("view");
        assert_eq!(view.total_family_len, 10_000);
        assert_eq!(view.rows.len(), 20);
        assert!(view.rows.last().expect("last").starts_with("10000:alice:"));

        // Read-your-own-writes before commit and after commit.
        let custom_id = [0xEEu8; 32];
        let ryow = rt
            .block_on(face.cmd.ask(RoomCmd::PutAndReadOwn {
                id: custom_id,
                seq: 10_001,
                text: "in-turn-own-write".into(),
            }))
            .expect("block")
            .expect("ask")
            .expect("ryow");
        let expected_ev = DeliveredRow {
            sender: "self".into(),
            seq: 10_001,
            lamport: 10_001,
            text: "in-turn-own-write".into(),
        };
        assert_eq!(
            ryow,
            RoomReply::ReadYourOwnWrites {
                before_commit: Some(expected_ev.clone()),
            }
        );
        let after_commit = rt
            .block_on(face.cmd.ask(RoomCmd::GetDelivered(custom_id)))
            .expect("block")
            .expect("ask")
            .expect("get after commit");
        assert_eq!(after_commit, RoomReply::Found(Some(expected_ev)));
    }
}

#[test]
fn active_turn_send_places_undeclared_refusal_and_keyed_async() {
    #[derive(Clone)]
    struct SinkCounters {
        decl_rx: Arc<AtomicU64>,
        setup_decl_rx: Arc<AtomicU64>,
        undecl_rx: Arc<AtomicU64>,
        child_rx: Arc<AtomicU64>,
        hold_sink: Arc<AtomicBool>,
    }

    struct SinkHarness(SinkCounters);
    #[derive(Clone)]
    struct SinkFace {
        cmd: To<SuiteCmd>,
        rb_cmd: To<AsyncSendRollbackMsg>,
        idle16: To<Idle16Ping>,
        idle64: To<Idle64Ping>,
    }
    impl Plugin for SinkHarness {
        type Face = SinkFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let c = self.0;
            let sink_mb = s.message::<SinkMsg>(());
            let c1 = c.clone();
            s.actor(
                move |_m: In<SinkMsg>| {
                    let c1 = c1.clone();
                    async move {
                        if c1.hold_sink.load(Ordering::Acquire) {
                            let _ = funga_stroma::sleep(Duration::from_millis(500)).await;
                        }
                        c1.decl_rx.fetch_add(1, Ordering::Relaxed);
                        Reply(())
                    }
                },
                sink_mb,
            );

            let setup_mb = s.message::<SetupDeclSink>(());
            let c2 = c.clone();
            s.actor(
                move |_m: In<SetupDeclSink>| {
                    c2.setup_decl_rx.fetch_add(1, Ordering::Relaxed);
                    Reply(())
                },
                setup_mb,
            );

            let undecl_mb = s.message::<UndeclSink>(());
            let c3 = c.clone();
            s.actor(
                move |_m: In<UndeclSink>| {
                    c3.undecl_rx.fetch_add(1, Ordering::Relaxed);
                    Reply(())
                },
                undecl_mb,
            );

            for child_k in 0..16u32 {
                let ch_mb = s.message::<KeyedChildMsg>(child_k);
                let c4 = c.clone();
                s.actor(
                    move |_m: In<KeyedChildMsg>| {
                        let c4 = c4.clone();
                        async move {
                            if c4.hold_sink.load(Ordering::Acquire) {
                                let _ = funga_stroma::sleep(Duration::from_millis(500)).await;
                            }
                            c4.child_rx.fetch_add(1, Ordering::Relaxed);
                            Reply(())
                        }
                    },
                    ch_mb,
                );
            }

            for idx in (0..16u32).chain(100..164u32) {
                let im = s.message::<IdleTargetMsg>(idx);
                s.actor(|_m: In<IdleTargetMsg>| Reply(()), im);
            }
            for idle_idx in 0..1_000u32 {
                let trig = s.private_message::<IdleTargetMsg>(idle_idx + 10_000);
                s.actor(|_m: In<IdleTargetMsg>, _sink: To<SinkMsg>| Reply(()), (trig, sink_mb));
            }

            Ok(SinkFace {
                cmd: s.import_message_from::<SuiteCmd>("abi-suite", ()),
                rb_cmd: s.import_message_from::<AsyncSendRollbackMsg>("abi-suite", ()),
                idle16: s.import_message_from::<Idle16Ping>("abi-suite", ()),
                idle64: s.import_message_from::<Idle64Ping>("abi-suite", ()),
            })
        }
    }

    let counters = SinkCounters {
        decl_rx: Arc::new(AtomicU64::new(0)),
        setup_decl_rx: Arc::new(AtomicU64::new(0)),
        undecl_rx: Arc::new(AtomicU64::new(0)),
        child_rx: Arc::new(AtomicU64::new(0)),
        hold_sink: Arc::new(AtomicBool::new(false)),
    };
    let rt = funga_stroma::Runtime::stepped(2307);
    let host = Host::new(rt.host_system().clone(), 64 << 20);
    for kind in [
        "abi_suite/SinkMsg@1",
        "abi_suite/SetupDeclSink@1",
        "abi_suite/UndeclSink@1",
        "abi_suite/KeyedChild@1",
        "abi_suite/IdleTarget@1",
    ] {
        host.grants().grant("abi-suite", kind, Dir::Call, None, "test");
    }
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt.add(SinkHarness(counters.clone()), "sinks").expect("sinks");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-abi-suite");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                soft: Some(16 << 20),
                strict: Some(false),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    // Spawn 1,000 quiet WASM actors declaring `To<SinkMsg>`: idle actors hold 0 places.
    let actors_before_quiet = rt.live_actor_count();
    for batch_idx in 0..4u32 {
        let sp = rt
            .block_on(face.cmd.ask(SuiteCmd::SpawnQuietDeclaredSenders {
                start: batch_idx * 250,
                count: 250,
            }))
            .expect("block")
            .expect("ask")
            .expect("spawn 250 quiet WASM senders");
        assert_eq!(sp, SuiteReply::OkCount(250));
        let _ = rt.run_until_settled(5_000);
    }
    let actors_after_quiet = rt.live_actor_count();
    assert!(
        actors_after_quiet >= actors_before_quiet + 1_000,
        "expected >= 1,000 live WASM actors spawned, got before={actors_before_quiet} after={actors_after_quiet}"
    );

    // Adaptive send-place window ramps 4 -> 8 -> 16 (25% of 64-slot mailbox), then 17 hits Full.
    let r4 = rt
        .block_on(face.cmd.ask(SuiteCmd::BurstDeclaredSend(4)))
        .expect("block")
        .expect("ask")
        .expect("turn 1 burst of 4");
    assert_eq!(r4, SuiteReply::OkCount(4));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.decl_rx.load(Ordering::Relaxed), 4);

    let r8 = rt
        .block_on(face.cmd.ask(SuiteCmd::BurstDeclaredSend(8)))
        .expect("block")
        .expect("ask")
        .expect("turn 2 burst of 8");
    assert_eq!(r8, SuiteReply::OkCount(8));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.decl_rx.load(Ordering::Relaxed), 12);

    let r16 = rt
        .block_on(face.cmd.ask(SuiteCmd::BurstDeclaredSend(16)))
        .expect("block")
        .expect("ask")
        .expect("turn 3 burst of 16");
    assert_eq!(r16, SuiteReply::OkCount(16));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.decl_rx.load(Ordering::Relaxed), 28);

    let r17_full = rt
        .block_on(face.cmd.ask(SuiteCmd::BurstDeclaredSend(17)))
        .expect("block")
        .expect("ask");
    assert_eq!(
        r17_full,
        Err(funga_stroma::CallError::Full),
        "17th send on 64-cap target (25% share = 16) must fail with Full at the send"
    );

    // Sync send on undeclared handle fails with `UndeclaredSendTarget`; setup-declared succeeds.
    let undecl_err = rt
        .block_on(face.cmd.ask(SuiteCmd::TrySyncUndeclaredSend(42)))
        .expect("block")
        .expect("ask")
        .expect_err("sync send on undeclared handle must be refused");
    assert!(
        matches!(
            undecl_err,
            funga_stroma::CallError::Refused(ref r) if r.reason == funga_stroma::RefusalReason::UndeclaredSendTarget
        ),
        "expected UndeclaredSendTarget, got {undecl_err:?}"
    );
    assert_eq!(counters.undecl_rx.load(Ordering::Relaxed), 0);

    let setup_ok = rt
        .block_on(face.cmd.ask(SuiteCmd::BurstSetupDeclaredSend(4)))
        .expect("block")
        .expect("ask")
        .expect("setup-declared send");
    assert_eq!(setup_ok, SuiteReply::OkCount(4));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.setup_decl_rx.load(Ordering::Relaxed), 4);

    // `try_send_dynamic` reserves at `.await`, rolls back on error, and commits on success.
    let async_rb = rt
        .block_on(face.rb_cmd.ask(AsyncSendRollbackMsg {
            count: 3,
            keyed: false,
            fail_after: true,
        }))
        .expect("block");
    assert!(async_rb.is_err());
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        counters.undecl_rx.load(Ordering::Relaxed),
        0,
        "aborted turn must release try_send_dynamic reservations with 0 delivered messages"
    );

    let async_ok = rt
        .block_on(face.cmd.ask(SuiteCmd::TryAsyncUndeclaredSend {
            count: 3,
            fail_after: false,
        }))
        .expect("block")
        .expect("ask")
        .expect("try_send_dynamic commit");
    assert_eq!(async_ok, SuiteReply::OkCount(3));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.undecl_rx.load(Ordering::Relaxed), 3);

    // `ToFamily::try_send_dynamic` rollback, commit, and per-sender cap enforcement.
    let keyed_rb = rt
        .block_on(face.rb_cmd.ask(AsyncSendRollbackMsg {
            count: 4,
            keyed: true,
            fail_after: true,
        }))
        .expect("block");
    assert!(keyed_rb.is_err());
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.child_rx.load(Ordering::Relaxed), 0);

    let keyed_ok = rt
        .block_on(face.cmd.ask(SuiteCmd::KeyedSendAsync {
            keys: vec![0, 1, 2, 3],
            fail_after: false,
        }))
        .expect("block")
        .expect("ask")
        .expect("keyed try_send_dynamic");
    assert_eq!(keyed_ok, SuiteReply::OkCount(4));
    let _ = rt.run_until_settled(2_000);
    assert_eq!(counters.child_rx.load(Ordering::Relaxed), 4);

    let keyed_full = rt
        .block_on(face.cmd.ask(SuiteCmd::KeyedSendAsync {
            keys: vec![0; 17],
            fail_after: false,
        }))
        .expect("block")
        .expect("ask");
    assert_eq!(keyed_full, Err(funga_stroma::CallError::Full));

    // Exercise 16-target, 64-target, and 16-child keyed turns to verify multi-target reservation paths.
    for i in 0..50u64 {
        assert_eq!(
            rt.block_on(face.idle16.ask(Idle16Ping(i))).expect("b").expect("16"),
            i + 16
        );
        assert_eq!(
            rt.block_on(face.idle64.ask(Idle64Ping(i))).expect("b").expect("64"),
            i + 64
        );
    }
    let keys16: Vec<u32> = (0..16u32).collect();
    for _ in 0..10u32 {
        let rep = rt
            .block_on(face.cmd.ask(SuiteCmd::KeyedSendAsync {
                keys: keys16.clone(),
                fail_after: false,
            }))
            .expect("b")
            .expect("k")
            .expect("ok");
        assert_eq!(rep, SuiteReply::OkCount(16));
        let _ = rt.run_until_settled(500);
    }
}

#[test]
fn outbox_batch_write_refusal_is_atomic_on_guest_and_host() {
    struct BatchObs {
        evs: Arc<AtomicU64>,
        sinks: Arc<AtomicU64>,
    }
    #[derive(Clone)]
    struct BatchFace {
        cmd: To<SuiteCmd>,
        stage: To<StageBatchMsg>,
        st: funga_stroma::Read<BatchState>,
        fam: FamilyRead<BatchRow>,
    }
    impl Plugin for BatchObs {
        type Face = BatchFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let ev_in = s.import_event_from::<BatchEv>("abi-suite", ());
            let evs = self.evs;
            s.actor(
                move |_e: In<BatchEv>| {
                    evs.fetch_add(1, Ordering::Relaxed);
                },
                ev_in,
            );
            let sink = s.message::<SinkMsg>(());
            let sinks = self.sinks;
            s.actor(
                move |_m: In<SinkMsg>| {
                    sinks.fetch_add(1, Ordering::Relaxed);
                    Reply(())
                },
                sink,
            );
            Ok(BatchFace {
                cmd: s.import_message_from::<SuiteCmd>("abi-suite", ()),
                stage: s.import_message_from::<StageBatchMsg>("abi-suite", ()),
                st: s.import_state_from::<BatchState>("abi-suite", ()),
                fam: s.import_family_from::<BatchRow>("abi-suite"),
            })
        }
    }

    let evs = Arc::new(AtomicU64::new(0));
    let sinks = Arc::new(AtomicU64::new(0));
    let rt = funga_stroma::Runtime::stepped(2308);
    let strict_cap: u64 = 4_194_304;
    let host = Host::new(rt.host_system().clone(), 16 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/SinkMsg@1", Dir::Call, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt
        .add(
            BatchObs {
                evs: evs.clone(),
                sinks: sinks.clone(),
            },
            "obs",
        )
        .expect("obs");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-abi-suite");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                ..Default::default()
            },
        )
        .expect("load");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);
    assert_eq!(face.st.get().expect("ok"), Some(BatchState { val: 7 }));

    // Warm guest outbox/heap with a 55 KiB row, then fill 32 KiB rows until remaining strict
    // budget is under 48 KiB so a 55 KiB `StageBatchMsg` fails in host apply without growing
    // WASM linear memory, while leaving room for a 64 B subsequent batch.
    let _ = rt
        .block_on(face.cmd.ask(SuiteCmd::FloodBigRows {
            start: 0,
            count: 1,
            row_bytes: 55_000,
        }))
        .expect("block")
        .expect("ask")
        .expect("warm 55 KiB");
    let mut pre_idx = 1u64;
    loop {
        let f = host.module_facts(&m.m);
        let used = f.guest_bytes.saturating_add(f.host_bytes.max(0) as u64);
        if strict_cap.saturating_sub(used) < 48_000 {
            break;
        }
        let _ = rt
            .block_on(face.cmd.ask(SuiteCmd::FloodBigRows {
                start: pre_idx,
                count: 1,
                row_bytes: 32_768,
            }))
            .expect("block")
            .expect("ask")
            .expect("pre-fill 32 KiB");
        pre_idx += 1;
    }

    let err = rt
        .block_on(face.stage.ask(StageBatchMsg {
            state_val: 999,
            emit_val: 88,
            send_val: 77,
            fam_key: 1,
            fam_bytes: 55_000,
        }))
        .expect("block")
        .expect_err("oversized batch must fail");
    assert_eq!(err, funga_stroma::CallError::OutOfMemory);
    let _ = rt.run_until_settled(2_000);

    // Zero partial visibility on host and inside guest `StateSlot`.
    assert_eq!(face.st.get().expect("ok"), Some(BatchState { val: 7 }));
    assert_eq!(evs.load(Ordering::Relaxed), 0);
    assert_eq!(sinks.load(Ordering::Relaxed), 0);
    assert_eq!(
        rt.block_on(face.fam.len()).expect("block"),
        0,
        "no family row may be committed on refused batch"
    );
    let guest_view = rt
        .block_on(face.cmd.ask(SuiteCmd::ReadBatchStateAndLocal))
        .expect("block")
        .expect("ask")
        .expect("guest view");
    assert_eq!(
        guest_view,
        SuiteReply::StateAndLocal {
            state_val: Some(7),
            local_runs: 1,
        }
    );
    let facts = host.module_facts(&m.m);
    assert!(facts.errors >= 1 && facts.memory_refused >= 1);

    // Subsequent batch within budget commits all 4 operations atomically.
    let ok_n = rt
        .block_on(face.stage.ask(StageBatchMsg {
            state_val: 42,
            emit_val: 88,
            send_val: 77,
            fam_key: 1,
            fam_bytes: 64,
        }))
        .expect("block")
        .expect("commit");
    assert_eq!(ok_n, 4);
    let _ = rt.run_until_settled(2_000);
    assert_eq!(face.st.get().expect("ok"), Some(BatchState { val: 42 }));
    assert_eq!(evs.load(Ordering::Relaxed), 1);
    assert_eq!(sinks.load(Ordering::Relaxed), 1);
    assert_eq!(rt.block_on(face.fam.len()).expect("block"), 1);
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Growing entries in `(32 KiB, 64 KiB]` followed by a small entry must not leave the host
/// writing through a stale cached ingress pointer into live guest heap allocations.
#[test]
fn ingress_growing_32k_to_64k_preserves_live_heap() {
    struct SuiteCaller;
    impl Plugin for SuiteCaller {
        type Face = To<SuiteCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<SuiteCmd>("abi-suite", ()))
        }
    }

    let rt = funga_stroma::Runtime::stepped(2321);
    let host = Host::new(rt.host_system().clone(), 64 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt.add(SuiteCaller, "caller").expect("caller");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-abi-suite");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                soft: Some(16 << 20),
                strict: Some(false),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    let steps: [(usize, u32); 5] = [
        (40 * 1024, 0),
        (50 * 1024, 78_000),
        (60 * 1024, 0),
        (61_747, 120_000),
        (100, 0),
    ];
    let mut held_payloads = 0u32;
    let mut held_big = 0u32;
    for (seq, &(size, hold_bytes)) in steps.iter().enumerate() {
        let payload: Vec<u8> = (0..size)
            .map(|i| (i as u8).wrapping_mul(37).wrapping_add(seq as u8))
            .collect();
        let expected = fnv1a(&payload);
        let rep = rt
            .block_on(face.ask(SuiteCmd::HoldLargeIngress {
                seq: seq as u32,
                payload,
                hold_bytes,
            }))
            .expect("block")
            .expect("ask")
            .expect("HoldLargeIngress must echo a clean checksum");
        assert_eq!(
            rep,
            SuiteReply::EchoChecksum {
                checksum: expected,
                len: size as u32,
            },
            "entry seq {seq} ({size} B) must arrive intact"
        );
        held_payloads += 1;
        if hold_bytes > 0 {
            held_big += 2;
        }
        let _ = rt.run_until_settled(2_000);
    }

    let rep = rt
        .block_on(face.ask(SuiteCmd::VerifyHeldIngress))
        .expect("block")
        .expect("ask")
        .expect("VerifyHeldIngress must succeed");
    match rep {
        SuiteReply::HeldIntegrity { ok, bad, total } => {
            assert_eq!(
                bad, 0,
                "host ingress writes must never corrupt live guest heap (ok={ok}, bad={bad})"
            );
            assert_eq!(ok, total, "every held allocation must verify");
            assert_eq!(total, held_payloads + held_big);
        }
        other => panic!("unexpected VerifyHeldIngress reply: {other:?}"),
    }
    host.unload_nowait(&m.m);
    let _ = rt.run_until_settled(2_000);
    rt.shutdown();
}

/// An oversized retained ingress buffer (as left after an early decode error on a > 64 KiB entry)
/// must be replaced by the next small `stroma2_alloc` so subsequent small entries cannot corrupt
/// live guest heap allocations.
#[test]
fn ingress_oversized_retained_buffer_repairs_on_small_alloc() {
    struct SuiteCaller;
    impl Plugin for SuiteCaller {
        type Face = To<SuiteCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<SuiteCmd>("abi-suite", ()))
        }
    }

    let rt = funga_stroma::Runtime::stepped(2323);
    let host = Host::new(rt.host_system().clone(), 64 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt.add(SuiteCaller, "caller").expect("caller");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-abi-suite");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                soft: Some(16 << 20),
                strict: Some(false),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    let rep = rt
        .block_on(face.ask(SuiteCmd::SimulateDecodeErrIngressState {
            payload: vec![0xEE; 70_000],
            big_bytes: 70_000,
        }))
        .expect("block")
        .expect("ask")
        .expect("simulate decode-error ingress state");
    match rep {
        SuiteReply::IngressRepair {
            big_ptr,
            small_ptr,
            in_ptr,
            replaced,
            payload_len,
        } => {
            assert_eq!(payload_len, 70_000, "entry must exceed 64 KiB");
            assert!(
                replaced,
                "stroma2_alloc(8192) after an oversized retained buffer must replace it \
                 (big={big_ptr:#x}, small={small_ptr:#x})"
            );
            assert_eq!(small_ptr, in_ptr, "stroma2_in_ptr must report the repaired buffer");
        }
        other => panic!("unexpected SimulateDecodeErrIngressState reply: {other:?}"),
    }
    let _ = rt.run_until_settled(2_000);

    let hold = rt
        .block_on(face.ask(SuiteCmd::HoldLargeIngress {
            seq: 6,
            payload: vec![0x11; 100],
            hold_bytes: 70_000,
        }))
        .expect("block")
        .expect("ask")
        .expect("hold after decode-error state");
    assert!(matches!(hold, SuiteReply::EchoChecksum { len: 100, .. }));
    let _ = rt.run_until_settled(2_000);

    let small = rt
        .block_on(face.ask(SuiteCmd::HoldLargeIngress {
            seq: 7,
            payload: vec![0x22; 100],
            hold_bytes: 0,
        }))
        .expect("block")
        .expect("ask")
        .expect("small entry after decode-error state");
    assert!(matches!(small, SuiteReply::EchoChecksum { len: 100, .. }));
    let _ = rt.run_until_settled(2_000);

    let rep = rt
        .block_on(face.ask(SuiteCmd::VerifyHeldIngress))
        .expect("block")
        .expect("ask")
        .expect("verify after decode-error state");
    match rep {
        SuiteReply::HeldIntegrity { ok, bad, total } => {
            assert_eq!(
                bad, 0,
                "small ingress entries must never corrupt live guest heap (ok={ok}, bad={bad})"
            );
            assert_eq!(ok, total, "every held allocation must verify");
            assert_eq!(total, 4, "two payloads + one big Vec + one String");
        }
        other => panic!("unexpected VerifyHeldIngress reply: {other:?}"),
    }
    host.unload_nowait(&m.m);
    let _ = rt.run_until_settled(2_000);
    rt.shutdown();
}

/// A synchronous `Watch` pass-node actor watching external state inside a WebAssembly module
/// must be able to `.try_send()` to its declared `To<M>` target without hitting `UndeclaredSendTarget`.
#[test]
fn external_watch_sync_actor_sends_to_declared_target() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "abi_suite/ExtWatchBump@1", key = (), reply = ())]
    struct ExtWatchBump(u64);

    struct ExtWatchProvider {
        epochs: Arc<Mutex<Vec<u64>>>,
    }
    #[derive(Clone)]
    struct ExtWatchFace {
        bump: To<ExtWatchBump>,
        cmd: To<SuiteCmd>,
    }
    impl Plugin for ExtWatchProvider {
        type Face = ExtWatchFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let ext_state = s.state_with((), ExtWatchState { epoch: 0 });
            let bump = s.message::<ExtWatchBump>(());
            let sink = s.message::<ExtWatchSink>(());
            let epochs = self.epochs;
            s.actor(
                move |m: In<ExtWatchSink>| {
                    epochs.lock().unwrap_or_else(|e| e.into_inner()).push(m.into_inner().0);
                    Reply(())
                },
                sink,
            );
            s.group(ext_state)
                .on(bump, |m: In<ExtWatchBump>, st: &mut ExtWatchState| -> Reply<()> {
                    st.epoch = m.into_inner().0;
                    Reply(())
                })
                .finish();
            Ok(ExtWatchFace {
                bump,
                cmd: s.import_message_from::<SuiteCmd>("abi-suite", ()),
            })
        }
    }

    let epochs = Arc::new(Mutex::new(Vec::new()));
    let rt = funga_stroma::Runtime::stepped(2322);
    let host = Host::new(rt.host_system().clone(), 64 << 20);
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchState@1", Dir::Read, None, "test");
    host.grants()
        .grant("abi-suite", "abi_suite/ExtWatchSink@1", Dir::Call, None, "test");
    let (_, face) = rt
        .add(ExtWatchProvider { epochs: epochs.clone() }, "ext-watch-provider")
        .expect("provider");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-abi-suite");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("abi-suite".into()),
                soft: Some(16 << 20),
                strict: Some(false),
                ..Default::default()
            },
        )
        .expect("load abi-suite");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    for epoch in 1..=3u64 {
        rt.block_on(face.bump.ask(ExtWatchBump(epoch)))
            .expect("block")
            .expect("bump");
        let _ = rt.run_until_settled(2_000);
    }
    let rep = rt
        .block_on(face.cmd.ask(SuiteCmd::ReadExtWatchOutcome))
        .expect("block")
        .expect("ask")
        .expect("read external-watch outcome");
    match rep {
        SuiteReply::ExtWatchOutcome {
            delivered,
            refused,
            last_epoch,
        } => {
            assert_eq!(
                refused, 0,
                "every .try_send() from a sync external Watch actor must be declared (got refused={refused})"
            );
            assert!(delivered >= 3, "expected >= 3 delivered sends, got {delivered}");
            assert_eq!(last_epoch, 3, "bridge must observe the final external epoch");
        }
        other => panic!("unexpected ReadExtWatchOutcome reply: {other:?}"),
    }

    let seen = epochs.lock().unwrap_or_else(|e| e.into_inner()).clone();
    assert!(
        [1u64, 2, 3].iter().all(|e| seen.contains(e)),
        "sync external Watch actor's declared To<M> sink must receive every epoch, got {seen:?}"
    );
    host.unload_nowait(&m.m);
    let _ = rt.run_until_settled(2_000);
    rt.shutdown();
}
