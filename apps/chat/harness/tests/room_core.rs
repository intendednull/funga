//! Core room verification suite:
//! - Protocol and ordering tests on compiled `chat_room.wasm` and headless `chat-relay`
//! - Five deliberate-failure tests (crash, relay restart, hot-swap, slow peer, partition)
//! - Grant-gated capability and debug-state read enforcement
//! - Periodic anti-entropy timer and stepped `pending_timers` observation
//! - Real multi-threaded `Runtime` smoke test using the same `chat_room.wasm`
//! - JSONL driver command and reset coverage

use chat_harness::client::{
    ClientOptions, RoomMemStore, assemble_client, load_room_wasm_bytes, load_snoop_wasm_bytes, sha256_hex,
};
use chat_harness::{DriverSession, RealCluster, SteppedCluster};
use chat_proto::{
    CmdOutcome, Envelope, Event, EventBody, EventHdr, EventId, EventKind, FrameBody, FrameClass, MAX_EVENTS_PER_FRAME,
    NetLinkState, NetRecvFrame, NetSendOutcome, PeerStatus, PersistedLogEntry, RoomCmd, RoomConfig, log_entry_key,
};
use chat_relay::{RelayAttach, RelayConfig, RelayDeliver, RelayFace, RelayForwardOutcome, RelayInbound, RelayPlugin};
use funga_stroma::{In, Key, Plugin, Read, Runtime, Setup, SetupError, State};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_trametes::encode_tagged;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

fn wasm() -> Arc<Vec<u8>> {
    static ROOM_WASM: OnceLock<Arc<Vec<u8>>> = OnceLock::new();
    ROOM_WASM
        .get_or_init(|| Arc::new(load_room_wasm_bytes().expect("chat_room.wasm must be built before running tests")))
        .clone()
}

fn room_cfg(room_id: &str, peer_id: &str, genesis: Vec<String>, peers: Vec<String>) -> RoomConfig {
    RoomConfig {
        room_id: room_id.to_string(),
        peer_id: peer_id.to_string(),
        genesis,
        peers,
        ..RoomConfig::default()
    }
}

#[test]
fn test_reply_held_until_parent_and_bad_reply_refused() {
    let w = wasm();
    let cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into()],
        vec!["A".into(), "B".into()],
        101,
    )
    .expect("cluster init");

    // Bad reply targets refused locally (unknown id, non-text event)
    let bad = cluster
        .send("main", "A", "orphan", Some(EventId::new("A", 99)))
        .expect("send");
    assert!(matches!(bad, CmdOutcome::Refused { .. }));

    // Invite C -> reply to invite must be refused!
    let inv_out = cluster.invite("main", "A", "C").expect("invite");
    let inv_id = match inv_out {
        CmdOutcome::Recorded { id, mem_gen: 1, .. } => id,
        other => panic!("expected recorded invite gen 1, got {other:?}"),
    };
    let reply_to_inv = cluster.send("main", "A", "bad", Some(inv_id)).expect("send");
    assert!(matches!(reply_to_inv, CmdOutcome::Refused { .. }));

    // A sends parent text (seq=2), then reply text (seq=3)
    let p_id = match cluster.send("main", "A", "parent", None).expect("parent") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded parent, got {other:?}"),
    };
    let r_id = match cluster.send("main", "A", "reply", Some(p_id.clone())).expect("reply") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded reply, got {other:?}"),
    };

    // Deliver only the reply (seq=3) to B before parent (seq=2) and invite (seq=1).
    let frames = cluster.net_list();
    let reply_fid = frames
        .iter()
        .find(|f| {
            f.envelope.dst == "B"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::Events { ref evs, .. })
                    if evs.iter().any(|e| e.id() == r_id)
                )
        })
        .expect("reply frame to B")
        .fid;
    assert!(cluster.net_deliver(reply_fid, false).expect("deliver reply"));

    let snap1 = cluster.snap().expect("snap1");
    assert!(snap1.peers["B"].shown.is_empty(), "reply must not show before parent");
    assert_eq!(snap1.peers["B"].debug.held_count, 1, "reply must be held");

    // Deliver parent (seq=2); still held because seq=1 (invite) is missing.
    let parent_fid = cluster
        .net_list()
        .iter()
        .find(|f| {
            f.envelope.dst == "B"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::Events { ref evs, .. })
                    if evs.iter().any(|e| e.id() == p_id)
                )
        })
        .expect("parent frame to B")
        .fid;
    assert!(cluster.net_deliver(parent_fid, false).expect("deliver parent"));
    let snap2 = cluster.snap().expect("snap2");
    assert!(snap2.peers["B"].shown.is_empty(), "gap at seq=1 still blocks seq=2,3");
    assert_eq!(snap2.peers["B"].debug.held_count, 2);

    // Deliver invite (seq=1); both parent and reply drain immediately in canonical order.
    let inv_fid = cluster
        .net_list()
        .iter()
        .find(|f| f.envelope.dst == "B")
        .expect("invite frame to B")
        .fid;
    assert!(cluster.net_deliver(inv_fid, false).expect("deliver inv"));
    let snap3 = cluster.snap().expect("snap3");
    assert_eq!(snap3.peers["B"].debug.held_count, 0);
    assert_eq!(snap3.peers["B"].shown.len(), 2);
    assert_eq!(snap3.peers["B"].shown[0].id, p_id);
    assert_eq!(snap3.peers["B"].shown[1].id, r_id);
    assert_eq!(snap3.peers["B"].shown[1].reply, Some(p_id));

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn test_order_determinism_duplicates_and_no_flip() {
    let w = wasm();
    let cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into(), "D".into()],
        vec!["A".into(), "B".into(), "C".into(), "D".into()],
        202,
    )
    .expect("init");

    // A and B send concurrently with equal lam=1
    let _ = cluster.send("main", "A", "a1", None).expect("a1");
    let _ = cluster.send("main", "B", "b1", None).expect("b1");

    // Deliver to C in order (A then B) with duplicates; deliver to D in order (B then A) with duplicates!
    let frames = cluster.net_list();
    let to_c_a = frames
        .iter()
        .find(|f| f.envelope.src == "A" && f.envelope.dst == "C")
        .unwrap()
        .fid;
    let to_c_b = frames
        .iter()
        .find(|f| f.envelope.src == "B" && f.envelope.dst == "C")
        .unwrap()
        .fid;
    let to_d_a = frames
        .iter()
        .find(|f| f.envelope.src == "A" && f.envelope.dst == "D")
        .unwrap()
        .fid;
    let to_d_b = frames
        .iter()
        .find(|f| f.envelope.src == "B" && f.envelope.dst == "D")
        .unwrap()
        .fid;

    // Duplicate delivery on C (A, A-dup, B, B-dup)
    assert!(cluster.net_deliver(to_c_a, true).expect("c_a"));
    let dup_c_a = cluster.net_list().last().unwrap().fid;
    assert!(cluster.net_deliver(dup_c_a, false).expect("c_a_dup"));
    assert!(cluster.net_deliver(to_c_b, true).expect("c_b"));
    let dup_c_b = cluster.net_list().last().unwrap().fid;
    assert!(cluster.net_deliver(dup_c_b, false).expect("c_b_dup"));

    // Reverse order on D (B then A) inserts A before B (mid-history insert).
    assert!(cluster.net_deliver(to_d_b, false).expect("d_b"));
    let mid_snap = cluster.snap().expect("mid snap");
    assert_eq!(mid_snap.peers["D"].shown.len(), 1);
    assert_eq!(mid_snap.peers["D"].shown[0].text, "b1");

    assert!(cluster.net_deliver(to_d_a, false).expect("d_a"));
    let final_snap = cluster.snap().expect("final snap");
    assert_eq!(
        final_snap.peers["C"].shown, final_snap.peers["D"].shown,
        "same event set must produce identical order"
    );
    assert_eq!(final_snap.peers["C"].shown.len(), 2, "no duplicate shown entries");
    assert_eq!(final_snap.peers["C"].shown[0].text, "a1");
    assert_eq!(final_snap.peers["C"].shown[1].text, "b1");

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn test_membership_floating_leave_stale_invite_rejoin_and_rogue_inject() {
    let w = wasm();
    let cluster =
        SteppedCluster::new(w, vec!["A".into(), "B".into(), "C".into()], vec!["A".into()], 303).expect("init");

    // Non-member B cannot send
    assert!(matches!(
        cluster.send("main", "B", "nope", None).expect("send"),
        CmdOutcome::Refused { .. }
    ));

    // A invites B (gen=1) and sends text.
    let inv_b_first = match cluster.invite("main", "A", "B").expect("first invite for B") {
        CmdOutcome::Recorded { id, mem_gen: 1, .. } => id,
        other => panic!("expected inv gen 1, got {other:?}"),
    };
    let _ = cluster.send("main", "A", "welcome", None).expect("welcome");

    // Settle: B is pending (not joined yet), so B's shown remains empty.
    cluster.settle(2).expect("settle 1");
    let s1 = cluster.snap().expect("s1");
    assert_eq!(s1.peers["B"].roster["B"], PeerStatus::P);
    assert!(
        s1.peers["B"].shown.is_empty(),
        "invited peer must show nothing before joining"
    );

    // B joins, catches up, and sees "welcome".
    assert!(matches!(
        cluster.join("main", "B", inv_b_first.clone()).expect("join B"),
        CmdOutcome::Recorded { .. }
    ));
    cluster.settle(3).expect("settle 2");
    let s2 = cluster.snap().expect("s2");
    assert_eq!(s2.peers["B"].roster["B"], PeerStatus::J);
    assert_eq!(s2.peers["A"].roster["B"], PeerStatus::J);
    assert_eq!(s2.peers["A"].shown, s2.peers["B"].shown);
    assert_eq!(s2.peers["B"].shown.len(), 1);

    // B invites C (gen=1), C joins; then A and B both invite nobody; B leaves (gen=1)
    let inv_c1 = match cluster.invite("main", "B", "C").expect("inv C") {
        CmdOutcome::Recorded { id, mem_gen: 1, .. } => id,
        other => panic!("expected inv C gen 1, got {other:?}"),
    };
    cluster.settle(2).expect("settle C inv");
    assert!(matches!(
        cluster.join("main", "C", inv_c1).expect("join C"),
        CmdOutcome::Recorded { .. }
    ));
    cluster.settle(3).expect("settle C join");

    // B leaves (gen=1); drop B's live leave frame to C so C only learns via left-peer catch-up carve-out!
    let leave_b = cluster.leave("main", "B").expect("leave B");
    assert!(matches!(leave_b, CmdOutcome::Recorded { mem_gen: 1, .. }));
    for f in cluster.net_list() {
        if f.envelope.src == "B" && f.envelope.dst == "C" {
            cluster.net_drop(f.fid).expect("drop live leave to C");
        }
    }

    // B executes adversarial post-leave text injection.
    let rogue = cluster
        .inject_post_leave("main", "B", "rogue-after-leave")
        .expect("inject_post_leave");
    assert!(matches!(rogue, CmdOutcome::Recorded { .. }));

    // A sends a post-leave message after learning B left.
    cluster.settle(3).expect("settle after leave + rogue");
    let _ = cluster.send("main", "A", "after-b-left", None).expect("after leave");
    let s3 = cluster.snap().expect("s3");
    // A already knew B was left before sending "after-b-left", so wire_log must have no
    // Events frame from A->B carrying "after-b-left".
    for wf in &s3.wire_log {
        if wf.envelope.src == "A"
            && wf.envelope.dst == "B"
            && let Ok(FrameBody::Events { evs, .. }) = wf.envelope.unpack_body()
        {
            assert!(
                evs.iter().all(|e| e.body_text() != Some("after-b-left")),
                "A sent post-leave message to left peer B"
            );
        }
    }
    // B sends a catch-up Advert to A while A knows B is left; A must not serve Events to B.
    cluster.catchup("main", "B", "A").expect("catchup B->A");
    let adv_b_to_a = cluster
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.src == "B"
                && f.envelope.dst == "A"
                && matches!(f.envelope.unpack_body(), Ok(FrameBody::Advert { .. }))
        })
        .expect("B->A advert")
        .fid;
    assert!(cluster.net_deliver(adv_b_to_a, false).expect("deliver B->A advert"));
    for f in cluster.net_list() {
        if f.envelope.src == "A" && f.envelope.dst == "B" {
            assert!(
                !matches!(f.envelope.unpack_body(), Ok(FrameBody::Events { .. })),
                "A served Events frame to left peer B during catch-up"
            );
        }
    }
    cluster.settle(3).expect("settle final before rejoin");
    let s4 = cluster.snap().expect("s4");
    assert_eq!(s4.peers["A"].roster["B"], PeerStatus::L);
    assert_eq!(
        s4.peers["C"].roster["B"],
        PeerStatus::L,
        "left peer leave propagated to C via advert"
    );
    assert_eq!(s4.peers["B"].shown.len(), 1, "B's shown stayed frozen after leaving");
    for p in ["A", "B", "C"] {
        assert!(
            s4.peers[p].shown.iter().all(|e| e.text != "rogue-after-leave"),
            "peer {p} showed post-leave injected text"
        );
    }

    // Stale gen=1 invite cannot revive B, but gen=2 invite allows B to rejoin.
    assert!(matches!(
        cluster.join("main", "B", inv_b_first).expect("stale join"),
        CmdOutcome::Refused { .. }
    ));
    let inv_b_second = match cluster.invite("main", "A", "B").expect("inv B gen 2") {
        CmdOutcome::Recorded { id, mem_gen: 2, .. } => id,
        other => panic!("expected inv B gen 2, got {other:?}"),
    };
    cluster.settle(2).expect("settle second invite for B");
    assert!(matches!(
        cluster.join("main", "B", inv_b_second).expect("rejoin B"),
        CmdOutcome::Recorded { .. }
    ));
    cluster.settle(4).expect("settle after rejoin");
    let s_rejoin = cluster.snap().expect("s_rejoin");
    assert_eq!(s_rejoin.peers["B"].roster["B"], PeerStatus::J);
    assert_eq!(s_rejoin.peers["A"].shown, s_rejoin.peers["B"].shown);
    assert_eq!(s_rejoin.peers["A"].shown, s_rejoin.peers["C"].shown);
    assert_eq!(s_rejoin.peers["A"].shown.len(), 2);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn test_relay_stateless_spoof_check_and_disp_pressure() {
    struct TestRelay(RelayConfig);
    impl Plugin for TestRelay {
        type Face = RelayFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
            let scope = key.child("deliver");
            for conn in [1u64, 2u64] {
                let dst = s.message_in::<RelayDeliver>(&scope, conn);
                s.actor(|_: In<RelayDeliver>| {}, dst);
            }
            let deliver = s.to_family_in::<RelayDeliver>(&scope);
            s.add(
                RelayPlugin {
                    config: self.0,
                    deliver,
                },
                key.child("relay"),
            )
        }
    }

    let rt = Runtime::stepped(404);
    let (relay_handle, face) = rt
        .add(
            TestRelay(RelayConfig {
                drop_disp_under_pressure: true,
            }),
            "test-relay",
        )
        .expect("mount test relay");

    rt.block_on(face.attach.ask(RelayAttach {
        conn: 1,
        room: "r1".into(),
        peer: "A".into(),
    }))
    .unwrap()
    .unwrap();
    rt.block_on(face.attach.ask(RelayAttach {
        conn: 2,
        room: "r1".into(),
        peer: "B".into(),
    }))
    .unwrap()
    .unwrap();

    // 1. Spoofed src != bound peer -> DroppedSpoofedSrc
    let spoofed = Envelope {
        v: 1,
        room: "r1".into(),
        dst: "B".into(),
        src: "C".into(),
        class: FrameClass::Rel,
        sealed_body: vec![1, 2, 3], // opaque ciphertext-like bytes — relay never decodes!
    };
    let out1 = rt
        .block_on(face.inbound.ask(RelayInbound {
            conn: 1,
            envelope: spoofed,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(out1, RelayForwardOutcome::DroppedSpoofedSrc);

    // 2. Bad protocol version -> DroppedBadVersion
    let bad_v = Envelope {
        v: 99,
        room: "r1".into(),
        dst: "B".into(),
        src: "A".into(),
        class: FrameClass::Rel,
        sealed_body: vec![],
    };
    let out2 = rt
        .block_on(face.inbound.ask(RelayInbound {
            conn: 1,
            envelope: bad_v,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(out2, RelayForwardOutcome::DroppedBadVersion);

    // 3. Disposable frame under pressure -> DroppedDispPressure.
    let disp = Envelope {
        v: 1,
        room: "r1".into(),
        dst: "B".into(),
        src: "A".into(),
        class: FrameClass::Disp,
        sealed_body: vec![9, 9],
    };
    let out3 = rt
        .block_on(face.inbound.ask(RelayInbound {
            conn: 1,
            envelope: disp,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(out3, RelayForwardOutcome::DroppedDispPressure);

    // 4. Disconnected destination -> DroppedDstDisconnected
    let to_c = Envelope {
        v: 1,
        room: "r1".into(),
        dst: "C".into(),
        src: "A".into(),
        class: FrameClass::Rel,
        sealed_body: vec![4, 5],
    };
    let out4 = rt
        .block_on(face.inbound.ask(RelayInbound {
            conn: 1,
            envelope: to_c,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(out4, RelayForwardOutcome::DroppedDstDisconnected);

    // 5. Valid Rel frame with opaque body -> Forwarded without decoding sealed_body!
    let valid = Envelope {
        v: 1,
        room: "r1".into(),
        dst: "B".into(),
        src: "A".into(),
        class: FrameClass::Rel,
        sealed_body: vec![0xDE, 0xAD, 0xBE, 0xEF],
    };
    let out5 = rt
        .block_on(face.inbound.ask(RelayInbound {
            conn: 1,
            envelope: valid,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(out5, RelayForwardOutcome::Forwarded);

    let st = face.counters.get().unwrap().unwrap();
    assert_eq!(st.forwarded, 1);
    assert_eq!(st.dropped_spoofed, 1);
    assert_eq!(st.dropped_bad_version, 1);
    assert_eq!(st.dropped_disp_pressure, 1);
    assert_eq!(st.dropped_disconnected, 1);

    rt.remove(relay_handle);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

#[test]
fn test_grant_gated_room_capability_enforcement() {
    let w = wasm();
    // Without required explicit grants, `chat_room.wasm` must wait in WaitingForPermission.
    let rt = Runtime::stepped(505);
    let asm = assemble_client(
        &rt,
        &w,
        ClientOptions {
            config: room_cfg("main", "A", vec!["A".into()], vec!["A".into()]),
            initial_link: NetLinkState {
                connected: true,
                epoch: 1,
            },
            store: RoomMemStore::new(),
            sink: Arc::new(|_| NetSendOutcome::Accepted),
            rel_cap: Arc::new(|_| true),
            bulk_cap: Arc::new(|_| true),
            random_seed: Some(505),
            grant_required_caps: false,
            engine: None,
            staged: None,
        },
    )
    .expect("assemble_client loads module handle");
    let _ = rt.run_until_settled(10_000);
    let status = asm.host.status(&asm.loaded.m);
    assert!(
        matches!(status, ModStatus::WaitingForPermission(_)),
        "ungranted room module must wait for permission, got: {status:?}"
    );
    rt.shutdown();
}

#[test]
fn test_anti_entropy_periodic_timer_and_stepped_pending_timers() {
    let w = wasm();
    let mut cluster = SteppedCluster::with_anti_entropy_ms(
        w,
        vec!["A".into(), "B".into()],
        vec!["A".into(), "B".into()],
        606,
        5_000,
    )
    .expect("init");

    // Verify stepped SettleOutcome reports pending_timers == 2 (1 core HealthPlugin periodic tick
    // from CorePlugins + 1 named room `funga_stroma::after("anti_entropy")`) and pending_replies == 0.
    const BASE_CORE_TIMERS: usize = 1;
    let outcomes = cluster.step_all_quiescent().expect("quiesce");
    for (name, out) in &outcomes {
        assert!(out.is_settled());
        assert_eq!(out.pending_replies(), 0);
        assert_eq!(
            out.pending_timers(),
            BASE_CORE_TIMERS + 1,
            "client `{name}` should have 1 core HealthPlugin timer + 1 pending named anti_entropy timer"
        );
    }

    // A sends a message, and the network silently drops the frame while neither peer disconnects.
    let _ = cluster.send("main", "A", "dropped-live", None).expect("send");
    for f in cluster.net_list() {
        cluster.net_drop(f.fid).expect("drop");
    }
    assert!(cluster.net_list().is_empty());
    assert!(cluster.snap().expect("s0").peers["B"].shown.is_empty());

    // Advance virtual clocks by 1 period (5s): tick count == 1 on both A and B, pending_timers stays 2.
    let adv1 = cluster
        .advance_all_clocks(Duration::from_secs(5))
        .expect("advance 5s (1x)");
    for (name, out) in &adv1 {
        assert_eq!(
            out.pending_timers(),
            BASE_CORE_TIMERS + 1,
            "after 1x period `{name}` keeps exact timer count"
        );
    }
    let in_flight = cluster.net_list();
    assert!(
        !in_flight.is_empty(),
        "advancing 5s must emit periodic anti-entropy Advert frames"
    );

    // Deliver all resulting anti-entropy frames (no manual catchup call needed!)
    while let Some(f) = cluster.net_list().first().cloned() {
        let _ = cluster.net_deliver(f.fid, false).expect("deliver");
    }

    let snap1 = cluster.snap().expect("snap1");
    assert_eq!(snap1.peers["B"].shown.len(), 1);
    assert_eq!(snap1.peers["B"].shown[0].text, "dropped-live");
    assert_eq!(snap1.peers["A"].debug.anti_entropy_ticks, 1, "exact 1x tick count on A");
    assert_eq!(snap1.peers["B"].debug.anti_entropy_ticks, 1, "exact 1x tick count on B");

    // Reconnect / relay_restart (link epoch bump) must not multiply the named `anti_entropy` timer chain.
    cluster.relay_restart().expect("relay_restart mid-timer");
    let after_rr = cluster.step_all_quiescent().expect("quiesce after relay_restart");
    for (name, out) in &after_rr {
        assert_eq!(
            out.pending_timers(),
            BASE_CORE_TIMERS + 1,
            "named timer re-arm on `{name}` must replace existing timer (never multiply)"
        );
    }

    // Real re-arm-while-live path #1 (`ConfigUpdated`): change anti_entropy_ms on A while live!
    let mut updated_a_cfg = cluster.current_room_config("main", "A").expect("current A config");
    updated_a_cfg.anti_entropy_ms = 5_000;
    cluster
        .update_room_config("main", "A", updated_a_cfg)
        .expect("ConfigUpdated re-arm on A");
    let after_cfg = cluster.step_all_quiescent().expect("quiesce after ConfigUpdated");
    for (name, out) in &after_cfg {
        assert_eq!(
            out.pending_timers(),
            BASE_CORE_TIMERS + 1,
            "ConfigUpdated re-arm on `{name}` must replace existing named timer (never multiply)"
        );
    }

    // Advance 2 more periods (to 3x total) and 2 more periods (to 5x total) -> exact ticks == 3, then 5!
    for expected in [2u64, 3, 4, 5] {
        let adv = cluster.advance_all_clocks(Duration::from_secs(5)).expect("advance 5s");
        for (name, out) in &adv {
            assert_eq!(
                out.pending_timers(),
                BASE_CORE_TIMERS + 1,
                "tick {expected}: `{name}` must still have exact timer count"
            );
        }
        // Drain emitted adverts
        while let Some(f) = cluster.net_list().first().cloned() {
            let _ = cluster.net_deliver(f.fid, false).expect("deliver");
        }
        if expected == 3 || expected == 5 {
            let snap = cluster.snap().expect("snap");
            assert_eq!(
                snap.peers["A"].debug.anti_entropy_ticks, expected,
                "A anti_entropy_ticks must equal exact count {expected} (neither stopped nor multiplied)"
            );
            assert_eq!(
                snap.peers["B"].debug.anti_entropy_ticks, expected,
                "B anti_entropy_ticks must equal exact count {expected} (neither stopped nor multiplied)"
            );
            assert_eq!(snap.peers["A"].debug.timer_errors, 0);
            assert_eq!(snap.peers["B"].debug.timer_errors, 0);
        }
    }

    // Leave cancels B's named `anti_entropy` timer cleanly via `funga_stroma::cancel_timer("anti_entropy")`!
    let _ = cluster.leave("main", "B").expect("B leave");
    let post_leave = cluster.step_all_quiescent().expect("quiesce post-leave");
    for (name, out) in &post_leave {
        if name == "B" {
            assert_eq!(
                out.pending_timers(),
                BASE_CORE_TIMERS,
                "cancel_timer must leave 0 room timers (only core HealthPlugin timer) on left peer B"
            );
        } else {
            assert_eq!(out.pending_timers(), BASE_CORE_TIMERS + 1, "A keeps 1 room timer");
        }
    }
    let _ = cluster
        .advance_all_clocks(Duration::from_secs(10))
        .expect("advance 2 more periods");
    let snap_end = cluster.snap().expect("snap_end");
    assert_eq!(snap_end.peers["A"].debug.anti_entropy_ticks, 7, "A kept ticking (+2)");
    assert_eq!(
        snap_end.peers["B"].debug.anti_entropy_ticks, 5,
        "B stopped ticking after cancel_timer"
    );
    assert_eq!(snap_end.peers["A"].debug.timer_errors, 0);
    assert_eq!(snap_end.peers["B"].debug.timer_errors, 0);

    // Real re-arm-while-live path #2 (`Join`): deliver B's Leave to A, re-invite B (gen 2), B joins -> re-arms named timer cleanly!
    cluster.settle(2).expect("deliver B leave to A");
    let inv_b2 = match cluster.invite("main", "A", "B").expect("re-invite B") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded re-invite, got {other:?}"),
    };
    cluster.settle(2).expect("deliver re-invite");
    assert!(matches!(
        cluster.join("main", "B", inv_b2).expect("B rejoin"),
        CmdOutcome::Recorded { .. }
    ));
    let post_join = cluster.step_all_quiescent().expect("quiesce post-join");
    for (name, out) in &post_join {
        assert_eq!(
            out.pending_timers(),
            BASE_CORE_TIMERS + 1,
            "Join re-arm on `{name}` must have exact 1 pending named room timer"
        );
    }
    let _ = cluster
        .advance_all_clocks(Duration::from_secs(5))
        .expect("advance 1 period post-join");
    let snap_rejoin = cluster.snap().expect("snap_rejoin");
    assert_eq!(snap_rejoin.peers["A"].debug.anti_entropy_ticks, 8);
    assert_eq!(
        snap_rejoin.peers["B"].debug.anti_entropy_ticks, 6,
        "B resumed ticking at exact +1 after Join"
    );
    assert_eq!(snap_rejoin.peers["B"].debug.timer_errors, 0);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn test_two_families_sync_and_multi_frame_pagination() {
    let w = wasm();
    let mut cluster =
        SteppedCluster::new(w, vec!["A".into(), "B".into()], vec!["A".into(), "B".into()], 707).expect("init");

    // Disconnect B and send 40 messages (> MAX_EVENTS_PER_FRAME = 32) on A
    cluster.disconnect("B", None).expect("disc B");
    let count = MAX_EVENTS_PER_FRAME + 8;
    for i in 1..=count {
        let _ = cluster.send("main", "A", &format!("msg-{i}"), None).expect("send");
    }
    // Reconnect B and settle -> catch-up must paginate with `more = true` and converge all 40!
    cluster.reconnect("B", None).expect("reconn B");
    cluster.settle(3).expect("settle");

    let snap = cluster.snap().expect("snap");
    assert_eq!(snap.peers["A"].shown.len(), count);
    assert_eq!(snap.peers["B"].shown, snap.peers["A"].shown);
    assert_eq!(snap.peers["A"].delivered_family_count, count);
    assert_eq!(snap.peers["B"].delivered_family_count, count);
    // 2 family writes per text event (1 delivered + 1 shown)
    assert_eq!(snap.peers["A"].debug.family_sync_writes, (count as u64) * 2);
    assert_eq!(snap.peers["B"].debug.family_sync_writes, (count as u64) * 2);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn deliberate_failure_1_client_crash_and_restart_mid_catchup() {
    let w = wasm();
    let mut cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into()],
        vec!["A".into(), "B".into(), "C".into()],
        1001,
    )
    .expect("init");

    // A sends msg 1 and msg 2
    let a1 = match cluster.send("main", "A", "a-1", None).expect("a1") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    let a2 = match cluster.send("main", "A", "a-2", None).expect("a2") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    // B sends b-1 (persisted next_seq becomes 2)
    let b1 = match cluster.send("main", "B", "b-1", None).expect("b1") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    assert_eq!(b1, EventId::new("B", 1));

    // Deliver only a-2 to B (skipping a-1) so B holds a-2 in its volatile held buffer.
    let a2_to_b = cluster
        .net_list()
        .iter()
        .find(|f| {
            f.envelope.dst == "B"
                && matches!(f.envelope.unpack_body(), Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == a2))
        })
        .unwrap()
        .fid;
    assert!(cluster.net_deliver(a2_to_b, false).expect("deliver a2"));
    let pre_crash = cluster.snap().expect("pre_crash");
    assert_eq!(pre_crash.peers["B"].debug.held_count, 1, "B holds a-2 before crash");
    assert_eq!(pre_crash.peers["B"].debug.next_seq, 2);

    // Drop a-1 to B so B must repair via catch-up after crash.
    for f in cluster.net_list() {
        if f.envelope.dst == "B"
            && matches!(f.envelope.unpack_body(), Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == a1))
        {
            cluster.net_drop(f.fid).expect("drop a1");
        }
    }

    // Crash and restart B mid-catch-up.
    cluster.crash_restart("B").expect("crash_restart B");
    let post_crash = cluster.snap().expect("post_crash");
    assert_eq!(
        post_crash.peers["B"].debug.held_count, 0,
        "volatile held cleared on crash"
    );
    assert_eq!(
        post_crash.peers["B"].debug.next_seq, 2,
        "persisted next_seq survives crash"
    );
    assert_eq!(post_crash.peers["B"].shown.len(), 1, "persisted own b-1 restored");
    assert_eq!(post_crash.peers["B"].shown[0].id, b1);

    // B sends again after crash and must get seq=2 without reusing seq=1.
    let b2 = match cluster.send("main", "B", "b-2-post-crash", None).expect("b2") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    assert_eq!(b2, EventId::new("B", 2), "no seq reuse after crash");

    // Settle -> missed a-1 and dropped-from-held a-2 are both repaired, and b-1/b-2 reach everyone!
    cluster.settle(4).expect("settle");
    let final_snap = cluster.snap().expect("final_snap");
    assert_eq!(final_snap.peers["A"].shown.len(), 4);
    assert_eq!(final_snap.peers["A"].shown, final_snap.peers["B"].shown);
    assert_eq!(final_snap.peers["A"].shown, final_snap.peers["C"].shown);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn deliberate_failure_2_relay_restart_under_active_traffic() {
    let w = wasm();
    let mut cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into()],
        vec!["A".into(), "B".into(), "C".into()],
        1002,
    )
    .expect("init");

    // Generate active in-flight traffic from all 3 peers
    let _ = cluster.send("main", "A", "from-a-1", None).expect("a1");
    let _ = cluster.send("main", "B", "from-b-1", None).expect("b1");
    let _ = cluster.send("main", "C", "from-c-1", None).expect("c1");
    assert!(cluster.net_list().len() >= 6, "frames in flight before relay restart");

    // Deliver just one frame before restart
    let first_fid = cluster.net_list()[0].fid;
    assert!(cluster.net_deliver(first_fid, false).expect("deliver one"));

    // Restart the headless relay runtime under active traffic.
    cluster.relay_restart().expect("relay_restart");

    // Connected peers automatically emitted post-restart catch-up adverts.
    assert!(
        cluster
            .net_list()
            .iter()
            .all(|f| matches!(f.envelope.unpack_body(), Ok(FrameBody::Advert { .. }))),
        "all pre-restart event frames were dropped; only fresh reconnect adverts remain"
    );

    // Deliver all adverts and catch-up frames; all three peers converge cleanly.
    cluster.settle(3).expect("settle");
    let snap = cluster.snap().expect("snap");
    assert_eq!(snap.peers["A"].shown.len(), 3);
    assert_eq!(snap.peers["A"].shown, snap.peers["B"].shown);
    assert_eq!(snap.peers["A"].shown, snap.peers["C"].shown);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn deliberate_failure_3_live_module_hot_swap_under_traffic() {
    let w = wasm();
    let mut cluster =
        SteppedCluster::new(w, vec!["A".into(), "B".into()], vec!["A".into(), "B".into()], 1003).expect("init");

    let a1 = match cluster.send("main", "A", "before-swap-1", None).expect("a1") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    let a2 = match cluster
        .send("main", "A", "before-swap-2", Some(a1.clone()))
        .expect("a2")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };

    // Deliver only a2 to B so B has a held message in host-owned state before swap.
    let a2_fid = cluster
        .net_list()
        .iter()
        .find(|f| {
            f.envelope.dst == "B"
                && matches!(f.envelope.unpack_body(), Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == a2))
        })
        .unwrap()
        .fid;
    assert!(cluster.net_deliver(a2_fid, false).expect("deliver a2"));
    assert_eq!(cluster.snap().expect("pre").peers["B"].debug.held_count, 1);

    // Hot-swap both A and B while a1 is still in flight and a2 is held.
    cluster.swap_module("A").expect("swap A");
    cluster.swap_module("B").expect("swap B");

    let mid = cluster.snap().expect("after swap");
    assert_eq!(
        mid.peers["A"].debug.next_seq, 3,
        "next_seq preserved across live hot-swap"
    );
    assert_eq!(
        mid.peers["A"].shown.len(),
        2,
        "shown family preserved across live hot-swap"
    );
    assert_eq!(
        mid.peers["B"].debug.held_count, 1,
        "host-owned held state preserved across live hot-swap"
    );

    // Send another message from A post-swap -> next_seq continues cleanly at 3!
    let a3 = match cluster.send("main", "A", "after-swap-3", None).expect("a3") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    assert_eq!(a3, EventId::new("A", 3));

    // Deliver remaining frames & settle -> 0 lost messages!
    cluster.settle(3).expect("settle");
    let final_snap = cluster.snap().expect("final");
    assert_eq!(final_snap.peers["A"].shown.len(), 3);
    assert_eq!(final_snap.peers["A"].shown, final_snap.peers["B"].shown);
    assert_eq!(final_snap.peers["B"].debug.held_count, 0);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn deliberate_failure_4_slow_client_converges_without_blocking_peers() {
    let w = wasm();
    let cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into(), "D".into()],
        vec!["A".into(), "B".into(), "C".into()],
        1004,
    )
    .expect("init");

    // Helper: deliver only frames not addressed to slow client C.
    let deliver_fast_only = |c: &SteppedCluster| {
        for _ in 0..200 {
            let next = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst != "C" && f.envelope.src != "C");
            match next {
                Some(f) => {
                    let _ = c.net_deliver(f.fid, false).expect("deliver fast");
                }
                None => break,
            }
        }
    };

    // Fast peers A and B exchange messages, invite D, and D joins and replies while C receives nothing.
    let m1 = match cluster.send("main", "A", "fast-1", None).expect("m1") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    deliver_fast_only(&cluster);
    let _ = cluster.send("main", "B", "fast-reply", Some(m1)).expect("m2");
    let inv_d = match cluster.invite("main", "A", "D").expect("inv D") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    deliver_fast_only(&cluster);
    let _ = cluster.join("main", "D", inv_d).expect("join D");
    deliver_fast_only(&cluster);
    let _ = cluster.send("main", "D", "hello-from-d", None).expect("d msg");
    deliver_fast_only(&cluster);

    // Fast peers A, B, D are unblocked and already have all 3 messages while slow C has 0!
    let mid = cluster.snap().expect("mid");
    assert_eq!(mid.peers["A"].shown.len(), 3);
    assert_eq!(mid.peers["B"].shown, mid.peers["A"].shown);
    assert_eq!(mid.peers["D"].shown, mid.peers["A"].shown);
    assert!(
        mid.peers["C"].shown.is_empty(),
        "slow client C has not received frames yet"
    );

    // Now let slow client C catch up completely!
    cluster.settle(4).expect("settle slow C");
    let final_snap = cluster.snap().expect("final");
    assert_eq!(final_snap.peers["C"].shown, final_snap.peers["A"].shown);
    assert_eq!(final_snap.peers["C"].roster, final_snap.peers["A"].roster);
    assert_eq!(final_snap.peers["C"].roster["D"], PeerStatus::J);

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn deliberate_failure_5_partitioned_concurrent_sends_mid_history_insert() {
    let w = wasm();
    let mut cluster =
        SteppedCluster::new(w, vec!["A".into(), "B".into()], vec!["A".into(), "B".into()], 1005).expect("init");

    // Partition B from A
    cluster.disconnect("B", None).expect("disc B");

    // Both A and B send 3 messages concurrently while partitioned (identical lam = 1, 2, 3)!
    for i in 1..=3 {
        let _ = cluster.send("main", "A", &format!("a-{i}"), None).expect("a send");
        let _ = cluster.send("main", "B", &format!("b-{i}"), None).expect("b send");
    }

    // Snapshot pre-merge orders
    let pre = cluster.snap().expect("pre");
    assert_eq!(pre.peers["A"].shown.len(), 3);
    assert_eq!(pre.peers["B"].shown.len(), 3);

    // Reconnect and merge: each incoming message inserts in the middle of the receiver's `shown`
    // family (lam 1, 2, 3 interleaved with existing lam 1, 2, 3).
    cluster.reconnect("B", None).expect("reconn B");

    // Deliver one frame at a time and check that relative order of already-shown messages never flips.
    let mut prev_a: Vec<EventId> = pre.peers["A"].shown.iter().map(|e| e.id.clone()).collect();
    let mut prev_b: Vec<EventId> = pre.peers["B"].shown.iter().map(|e| e.id.clone()).collect();

    for _ in 0..3 {
        cluster.catchup("main", "A", "B").expect("catchup AB");
        while let Some(f) = cluster.net_list().first().cloned() {
            let _ = cluster.net_deliver(f.fid, false).expect("deliver");
            let s = cluster.snap().expect("step snap");
            let cur_a: Vec<EventId> = s.peers["A"].shown.iter().map(|e| e.id.clone()).collect();
            let cur_b: Vec<EventId> = s.peers["B"].shown.iter().map(|e| e.id.clone()).collect();
            assert_relative_order_preserved(&prev_a, &cur_a);
            assert_relative_order_preserved(&prev_b, &cur_b);
            prev_a = cur_a;
            prev_b = cur_b;
        }
    }

    let final_snap = cluster.snap().expect("final");
    assert_eq!(final_snap.peers["A"].shown, final_snap.peers["B"].shown);
    let texts: Vec<&str> = final_snap.peers["A"].shown.iter().map(|e| e.text.as_str()).collect();
    assert_eq!(
        texts,
        vec!["a-1", "b-1", "a-2", "b-2", "a-3", "b-3"],
        "canonical (lam, peerIdBytewise, seq) order with mid-history inserts!"
    );

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

fn assert_relative_order_preserved(before: &[EventId], after: &[EventId]) {
    let mut prev_pos: Option<usize> = None;
    for id in before {
        let pos = after
            .iter()
            .position(|x| x == id)
            .expect("previously shown message must remain shown");
        if let Some(p) = prev_pos {
            assert!(pos > p, "relative order flipped between {before:?} and {after:?}");
        }
        prev_pos = Some(pos);
    }
}

#[test]
fn real_multithreaded_runtime_smoke_same_wasm_and_assemble() {
    let w = wasm();
    // Same `chat_room.wasm` and shared `assemble_client` / `assemble_relay`
    // running on multi-threaded runtimes.
    let cluster = RealCluster::start(&w, vec!["A".into(), "B".into(), "C".into()], vec!["A".into()], 80)
        .expect("start real cluster");

    let m1 = match cluster.send("A", "hello-real-world", None).expect("A send") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded, got {other:?}"),
    };
    let inv_b = match cluster.invite("A", "B").expect("A invite B") {
        CmdOutcome::Recorded { id, mem_gen: 1, .. } => id,
        other => panic!("expected invite B, got {other:?}"),
    };

    // Wait for B to observe Pending invitation over the real threaded relay!
    cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["B"].roster.get("B") == Some(&PeerStatus::P)
        })
        .expect("B becomes P");

    assert!(matches!(
        cluster.join("B", inv_b).expect("B join"),
        CmdOutcome::Recorded { .. }
    ));

    // Wait for B to catch up and see A's message m1
    cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["B"].shown.iter().any(|e| e.id == m1)
        })
        .expect("B sees m1");

    // B replies to m1 and invites C
    let _ = cluster.send("B", "reply-from-b", Some(m1.clone())).expect("B reply");
    let inv_c = match cluster.invite("B", "C").expect("B invite C") {
        CmdOutcome::Recorded { id, mem_gen: 1, .. } => id,
        other => panic!("expected invite C, got {other:?}"),
    };

    cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["C"].roster.get("C") == Some(&PeerStatus::P)
        })
        .expect("C becomes P");
    assert!(matches!(
        cluster.join("C", inv_c).expect("C join"),
        CmdOutcome::Recorded { .. }
    ));

    // Wait for A, B, C to converge on both messages
    cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["A"].shown.len() == 2
                && snaps["B"].shown == snaps["A"].shown
                && snaps["C"].shown == snaps["A"].shown
                && snaps["A"].roster.get("C") == Some(&PeerStatus::J)
        })
        .expect("A, B, C converge");

    // B leaves; A and C continue exchanging messages; B stays frozen at 2 shown messages!
    assert!(matches!(
        cluster.leave("B").expect("B leave"),
        CmdOutcome::Recorded { mem_gen: 1, .. }
    ));
    cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["A"].roster.get("B") == Some(&PeerStatus::L) && snaps["C"].roster.get("B") == Some(&PeerStatus::L)
        })
        .expect("A and C learn B left");

    let _ = cluster.send("C", "after-b-left-real", None).expect("C send");
    let final_snaps = cluster
        .wait_until(Duration::from_secs(5), |snaps| {
            snaps["A"].shown.len() == 3 && snaps["C"].shown == snaps["A"].shown
        })
        .expect("A and C converge post-leave");

    assert_eq!(
        final_snaps["B"].shown.len(),
        2,
        "on multi-threaded runtime, B stays frozen after leaving"
    );
    assert_eq!(final_snaps["A"].roster["B"], PeerStatus::L);

    cluster.shutdown();
}

#[test]
fn jsonl_driver_session_all_16_commands_and_reset() {
    let w = load_room_wasm_bytes().expect("load wasm");
    let mut sess = DriverSession::new(w);

    let call = |s: &mut DriverSession, req: &str| -> serde_json::Value {
        let resp = s.handle_line(req);
        serde_json::from_str(&resp).expect("valid JSON response")
    };

    // 1. init (reports SHA-256 of loaded chat_room.wasm)
    let expected_sha = sha256_hex(&load_room_wasm_bytes().expect("load wasm"));
    let r = call(
        &mut sess,
        r#"{"op":"init","peers":["A","B","C"],"genesis":["A"],"seed":42}"#,
    );
    assert_eq!(r["ok"], true);
    assert_eq!(r["wasm_sha256"], expected_sha);

    // 2. send
    let r = call(&mut sess, r#"{"op":"send","peer":"A","text":"hello","reply":null}"#);
    assert_eq!(r["ok"], true);
    assert_eq!(r["outcome"], "recorded");
    assert_eq!(r["id"], serde_json::json!(["A", 1]));
    assert!(r.get("gen").is_none());

    // 3. invite
    let r = call(&mut sess, r#"{"op":"invite","peer":"A","tgt":"B"}"#);
    assert_eq!(r["outcome"], "recorded");
    assert_eq!(r["id"], serde_json::json!(["A", 2]));
    assert_eq!(r["gen"], 1);

    // 12. net_list
    let nl = call(&mut sess, r#"{"op":"net_list"}"#);
    assert_eq!(nl["ok"], true);
    let frames = nl["frames"].as_array().unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0]["fid"], 1);
    assert_eq!(frames[0]["src"], "A");
    assert_eq!(frames[0]["dst"], "B");
    assert_eq!(frames[0]["class"], "rel");
    assert_eq!(frames[0]["kind"], "Events");
    assert_eq!(frames[0]["evs"][0]["kind"], "invite");
    assert_eq!(frames[0]["evs"][0]["gen"], 1);
    assert_eq!(frames[0]["vc"], serde_json::Value::Null);
    assert_eq!(frames[0]["back"], false);

    // 13. net_deliver (with dup=true)
    let r = call(&mut sess, r#"{"op":"net_deliver","fid":1,"dup":true}"#);
    assert_eq!(r, serde_json::json!({"ok": true, "delivered": true}));

    // 14. net_drop (drop the duplicated copy fid=2)
    let r = call(&mut sess, r#"{"op":"net_drop","fid":2}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 4. join
    let r = call(&mut sess, r#"{"op":"join","peer":"B","inv":["A",2]}"#);
    assert_eq!(r["outcome"], "recorded");
    assert_eq!(r["id"], serde_json::json!(["B", 1]));

    // 15. settle
    let r = call(&mut sess, r#"{"op":"settle","rounds":4}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 10. swap_module
    let r = call(&mut sess, r#"{"op":"swap_module","peer":"A"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 7. disconnect / reconnect
    let r = call(&mut sess, r#"{"op":"disconnect","peer":"B"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));
    let r = call(&mut sess, r#"{"op":"reconnect","peer":"B"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 8. crash_restart
    let r = call(&mut sess, r#"{"op":"crash_restart","peer":"B"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 9. relay_restart
    let r = call(&mut sess, r#"{"op":"relay_restart"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));

    // 11. catchup
    let r = call(&mut sess, r#"{"op":"catchup","peer":"A","target":"B"}"#);
    assert_eq!(r, serde_json::json!({"ok": true}));
    let _ = call(&mut sess, r#"{"op":"settle","rounds":2}"#);

    // 5. leave + 6. inject_post_leave
    let r = call(&mut sess, r#"{"op":"leave","peer":"B"}"#);
    assert_eq!(r["outcome"], "recorded");
    assert_eq!(r["gen"], 1);
    let r = call(&mut sess, r#"{"op":"inject_post_leave","peer":"B","text":"rogue"}"#);
    assert_eq!(r["outcome"], "recorded");
    let _ = call(&mut sess, r#"{"op":"settle","rounds":2}"#);

    // 16. snap
    let snap = call(&mut sess, r#"{"op":"snap"}"#);
    assert_eq!(snap["ok"], true);
    assert_eq!(snap["peers"]["A"]["connected"], true);
    assert_eq!(snap["peers"]["A"]["roster"]["B"], "L");
    assert_eq!(snap["peers"]["A"]["shown"].as_array().unwrap().len(), 1);
    assert_eq!(snap["peers"]["A"]["shown"][0]["id"], serde_json::json!(["A", 1]));
    assert_eq!(snap["peers"]["A"]["shown"][0]["text"], "hello");
    assert_eq!(snap["peers"]["B"]["debug"]["leaves"]["B"], 1);
    assert!(!snap["wire_log"].as_array().unwrap().is_empty());

    // Second snap immediately -> wire_log delta is empty!
    let snap2 = call(&mut sess, r#"{"op":"snap"}"#);
    assert!(snap2["wire_log"].as_array().unwrap().is_empty());

    // Sequential `init` reset resets all state and `fid` back to 1!
    let r = call(
        &mut sess,
        r#"{"op":"init","peers":["A","B"],"genesis":["A","B"],"seed":99}"#,
    );
    assert_eq!(r["ok"], true);
    assert_eq!(r["wasm_sha256"], expected_sha);
    let _ = call(&mut sess, r#"{"op":"send","peer":"A","text":"fresh","reply":null}"#);
    let nl2 = call(&mut sess, r#"{"op":"net_list"}"#);
    assert_eq!(nl2["frames"][0]["fid"], 1, "fid counter must reset to 1 on re-init");

    sess.shutdown();
}

#[test]
fn test_corrupt_store_blob_refuses_boot_and_preserves_seq() {
    let w = wasm();
    let boot = |store: &RoomMemStore, wire: Arc<Mutex<Vec<Envelope>>>, restart: bool| {
        let rt = Runtime::stepped(909);
        let wire_cb = wire.clone();
        let mut cfg = room_cfg("r", "A", vec!["A".into(), "B".into()], vec!["A".into(), "B".into()]);
        cfg.is_restart = restart;
        cfg.anti_entropy_ms = 0;
        let asm = assemble_client(
            &rt,
            &w,
            ClientOptions {
                config: cfg,
                initial_link: NetLinkState {
                    connected: true,
                    epoch: 1,
                },
                store: store.clone(),
                sink: Arc::new(move |e| {
                    wire_cb.lock().unwrap().push(e);
                    NetSendOutcome::Accepted
                }),
                rel_cap: Arc::new(|_| true),
                bulk_cap: Arc::new(|_| true),
                random_seed: Some(909),
                grant_required_caps: true,
                engine: None,
                staged: None,
            },
        )
        .expect("room module loads");
        let _ = rt.run_until_settled(10_000);
        let _ = rt.block_on(asm.reader.cmd.ask(RoomCmd::SyncReady));
        let _ = rt.run_until_settled(10_000);
        (rt, asm)
    };
    let ask_cmd = |rt: &Runtime, asm: &chat_harness::ClientAssembly, cmd: RoomCmd| -> CmdOutcome {
        let out = rt
            .block_on(asm.reader.cmd.ask(cmd))
            .expect("block_on")
            .expect("cmd rpc");
        let _ = rt.run_until_settled(10_000);
        out
    };

    // Case 1: Truncated per-entry versioned stored blob halts boot and never reissues (A,1).
    let store = RoomMemStore::new();
    let wire = Arc::new(Mutex::new(Vec::new()));
    let (rt, asm) = boot(&store, wire.clone(), false);
    for (idx, txt) in ["one", "two", "three"].iter().enumerate() {
        let out = ask_cmd(
            &rt,
            &asm,
            RoomCmd::Send {
                text: (*txt).to_string(),
                reply: None,
            },
        );
        assert_eq!(
            out,
            CmdOutcome::Recorded {
                id: EventId::new("A", (idx + 1) as u64),
                mem_gen: 0,
                root: None,
                n_chunks: None,
            }
        );
    }
    drop(asm);
    rt.shutdown();

    let key = log_entry_key(&EventId::new("A", 1));
    let mut truncated = store.get(&key).expect("entry persisted");
    truncated.truncate(truncated.len().saturating_sub(1));
    store.put_raw_untracked(&key, truncated.clone());
    let pre_restart_wire_len = wire.lock().unwrap().len();

    let (rt, asm) = boot(&store, wire.clone(), true);
    // With `halt_on_corrupt: true` (default), unreadable stored state halts the module as Failed.
    let mod_status = asm.host.status(&asm.loaded.m);
    assert!(
        matches!(mod_status, ModStatus::Failed(ref why) if (why.contains("can't be read") || why.contains("corrupt store")) && why.contains(&key)),
        "corrupt store must halt module in ModStatus::Failed naming key, got: {mod_status:?}"
    );
    assert!(rt.family_values(asm.reader.shown).is_empty());

    // Every mutating or network command must fail with CallError::Failed.
    for cmd in [
        RoomCmd::Send {
            text: "after-restart".into(),
            reply: None,
        },
        RoomCmd::Invite { tgt: "C".into() },
        RoomCmd::Leave,
        RoomCmd::Catchup { target: "B".into() },
    ] {
        let res = rt.block_on(asm.reader.cmd.ask(cmd)).expect("block_on");
        assert!(
            res.is_err(),
            "command on halted corrupt-store module must fail loudly, got: {res:?}"
        );
    }

    // No post-restart wire frames, no overwrite of stored bytes, and (A,1) never reissued.
    assert_eq!(
        wire.lock().unwrap().len(),
        pre_restart_wire_len,
        "corrupt-store room must emit zero frames on restart or refused commands"
    );
    assert_eq!(
        store.peek(&key).as_deref(),
        Some(truncated.as_slice()),
        "corrupt stored blob must not be overwritten"
    );
    let texts_for_a1: Vec<String> = wire
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.dst == "B")
        .filter_map(|e| match e.unpack_body() {
            Ok(FrameBody::Events { evs, .. }) => Some(evs),
            _ => None,
        })
        .flatten()
        .filter(|e| e.hdr.sender == "A" && e.hdr.seq == 1)
        .filter_map(|e| e.body_text().map(str::to_string))
        .collect();
    assert_eq!(
        texts_for_a1,
        vec!["one".to_string()],
        "id (A,1) must never be reissued after corrupt-store restart"
    );
    drop(asm);
    rt.shutdown();

    // Case 2: Valid versioned envelope with an incompatible schema version also halts cleanly.
    let bad_ver_bytes = encode_tagged("chatstore/LogEntry", 99, &PersistedLogEntry::default());
    let store2 = RoomMemStore::new();
    store2.put_raw_untracked(&key, bad_ver_bytes.clone());
    let wire2 = Arc::new(Mutex::new(Vec::new()));
    let (rt2, asm2) = boot(&store2, wire2.clone(), true);
    let status2 = asm2.host.status(&asm2.loaded.m);
    assert!(
        matches!(status2, ModStatus::Failed(ref why) if why.contains("has version 99") && why.contains(&key)),
        "incompatible schema version must halt module Failed naming version and key, got: {status2:?}"
    );
    assert_eq!(
        store2.peek(&key).as_deref(),
        Some(bad_ver_bytes.as_slice()),
        "version-mismatched stored blob must not be overwritten"
    );
    let out2 = rt2
        .block_on(asm2.reader.cmd.ask(RoomCmd::Send {
            text: "wrong-schema".into(),
            reply: None,
        }))
        .expect("block_on");
    assert!(
        out2.is_err(),
        "send on halted corrupt-store module must error, got: {out2:?}"
    );
    assert!(wire2.lock().unwrap().is_empty());
    drop(asm2);
    rt2.shutdown();
}

#[test]
fn test_cross_sender_reply_held_until_parent_arrives() {
    let w = wasm();
    let cluster = SteppedCluster::new(
        w,
        vec!["A".into(), "B".into(), "C".into()],
        vec!["A".into(), "B".into(), "C".into()],
        910,
    )
    .expect("cluster init");

    // 1. A sends parent (A, 1).
    let parent_id = match cluster.send("main", "A", "cross-parent", None).expect("A send") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded parent, got {other:?}"),
    };
    assert_eq!(parent_id, EventId::new("A", 1));

    // 2. Deliver (A, 1) only to B (leaving (A, 1) to C in flight).
    let parent_to_b = cluster
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.dst == "B"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == parent_id)
                )
        })
        .expect("parent frame to B")
        .fid;
    assert!(cluster.net_deliver(parent_to_b, false).expect("deliver parent to B"));

    // 3. B replies to (A, 1) with (B, 1). B's own causal prefix is already satisfied on C,
    //    so only the cross-sender reply-parent rule can hold (B, 1).
    let reply_id = match cluster
        .send("main", "B", "cross-reply", Some(parent_id.clone()))
        .expect("B reply")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected recorded reply, got {other:?}"),
    };
    assert_eq!(reply_id, EventId::new("B", 1));

    // 4. Deliver B's reply (B, 1) to C before A's parent (A, 1).
    let reply_to_c = cluster
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.dst == "C"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == reply_id)
                )
        })
        .expect("reply frame to C")
        .fid;
    assert!(cluster.net_deliver(reply_to_c, false).expect("deliver reply to C"));

    let mid = cluster.snap().expect("mid snap");
    assert!(
        mid.peers["C"].shown.is_empty(),
        "C must not display cross-sender reply (B,1) before parent (A,1) arrives"
    );
    assert_eq!(mid.peers["C"].debug.held_count, 1, "C must hold (B,1)");

    // 5. Now deliver A's parent (A, 1) to C -> both drain, parent displayed above reply!
    let parent_to_c = cluster
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.dst == "C"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::Events { ref evs, .. }) if evs.iter().any(|e| e.id() == parent_id)
                )
        })
        .expect("parent frame to C")
        .fid;
    assert!(cluster.net_deliver(parent_to_c, false).expect("deliver parent to C"));

    let after = cluster.snap().expect("after snap");
    assert_eq!(after.peers["C"].debug.held_count, 0);
    assert_eq!(after.peers["C"].shown.len(), 2);
    assert_eq!(after.peers["C"].shown[0].id, parent_id);
    assert_eq!(after.peers["C"].shown[1].id, reply_id);
    assert_eq!(after.peers["C"].shown[1].reply, Some(parent_id));

    assert!(cluster.check_all_invariants().is_empty());
    cluster.shutdown();
}

#[test]
fn test_sha256_nist_vectors() {
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "snoop/Mirror@1", key = ())]
struct SnoopMirror {
    seen: bool,
    next_seq: u64,
    delivered_count: u64,
}

struct SnoopMirrorReader;

impl Plugin for SnoopMirrorReader {
    type Face = Read<SnoopMirror>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Read<SnoopMirror>, SetupError> {
        Ok(s.import_state_from::<SnoopMirror>("snoop", ()))
    }
}

#[test]
fn test_grant_gated_debug_snapshot_read_side_enforcement() {
    let room_wasm = wasm();
    let snoop_wasm = load_snoop_wasm_bytes().expect("chat_snoop.wasm must be built with guests");

    let run_snoop = |grant_read: bool| {
        let rt = Runtime::stepped(911);
        let asm = assemble_client(
            &rt,
            &room_wasm,
            ClientOptions {
                config: room_cfg("main", "A", vec!["A".into()], vec!["A".into()]),
                initial_link: NetLinkState {
                    connected: true,
                    epoch: 1,
                },
                store: RoomMemStore::new(),
                sink: Arc::new(|_| NetSendOutcome::Accepted),
                rel_cap: Arc::new(|_| true),
                bulk_cap: Arc::new(|_| true),
                random_seed: Some(911),
                grant_required_caps: true,
                engine: None,
                staged: None,
            },
        )
        .expect("room loads");
        let _ = rt.run_until_settled(10_000);
        let _ = rt.block_on(asm.reader.cmd.ask(RoomCmd::SyncReady));
        let _ = rt.run_until_settled(10_000);
        let (_h, mirror) = rt.add(SnoopMirrorReader, ()).expect("mirror reader");
        if grant_read {
            asm.host
                .grants()
                .grant("snoop", "room-main/DebugRoomState@1", Dir::Read, None, "test-grant");
        }
        let arr = Arrangement::for_runtime(&rt);
        let loaded = asm
            .host
            .load(
                &snoop_wasm,
                &asm.engine,
                &arr,
                LoadOpts {
                    name: Some("snoop".to_string()),
                    ..Default::default()
                },
            )
            .expect("snoop loads into host");
        let _ = rt.run_until_settled(10_000);
        let status = asm.host.status(&loaded.m);
        let before_send = mirror.get().expect("mirror get");

        if grant_read {
            let _ = rt
                .block_on(asm.reader.cmd.ask(RoomCmd::Send {
                    text: "ping".into(),
                    reply: None,
                }))
                .expect("block_on")
                .expect("send");
            let _ = rt.run_until_settled(10_000);
        }
        let after_send = mirror.get().expect("mirror get after");
        rt.shutdown();
        (status, before_send, after_send)
    };

    // 1. Without Dir::Read grant: snoop must be held in WaitingForPermission and read nothing.
    let (status_denied, mirror_denied, _) = run_snoop(false);
    assert!(
        matches!(status_denied, ModStatus::WaitingForPermission(_)),
        "ungranted reader of room-main/DebugRoomState@1 must wait for permission, got: {status_denied:?}"
    );
    assert!(
        mirror_denied.as_ref().is_none_or(|m| !m.seen),
        "ungranted reader must never observe room-main/DebugRoomState@1, got: {mirror_denied:?}"
    );

    // 2. With Dir::Read grant: snoop runs and observes initial & updated debug state.
    let (status_ok, mirror_before, mirror_after) = run_snoop(true);
    assert_eq!(status_ok, ModStatus::Running, "granted snoop must run");
    assert_eq!(
        mirror_before,
        Some(SnoopMirror {
            seen: true,
            next_seq: 1,
            delivered_count: 0,
        })
    );
    assert_eq!(
        mirror_after,
        Some(SnoopMirror {
            seen: true,
            next_seq: 2,
            delivered_count: 1,
        })
    );
}

#[test]
fn test_absent_body_ordered_and_counted_never_shown() {
    let w = wasm();
    let rt = Runtime::stepped(912);
    let outbound = Arc::new(Mutex::new(Vec::<Envelope>::new()));
    let out_cb = outbound.clone();
    let asm = assemble_client(
        &rt,
        &w,
        ClientOptions {
            config: room_cfg(
                "r",
                "B",
                vec!["A".into(), "B".into(), "C".into()],
                vec!["A".into(), "B".into(), "C".into()],
            ),
            initial_link: NetLinkState {
                connected: true,
                epoch: 1,
            },
            store: RoomMemStore::new(),
            sink: Arc::new(move |e| {
                out_cb.lock().unwrap().push(e);
                NetSendOutcome::Accepted
            }),
            rel_cap: Arc::new(|_| true),
            bulk_cap: Arc::new(|_| true),
            random_seed: Some(912),
            grant_required_caps: true,
            engine: None,
            staged: None,
        },
    )
    .expect("room loads");
    let _ = rt.run_until_settled(10_000);
    let _ = rt.block_on(asm.reader.cmd.ask(RoomCmd::SyncReady));
    let _ = rt.run_until_settled(10_000);

    // Deliver a header-only Text event (A, 1) with body: None and non-empty body_hash and sig.
    let header_only = Event {
        hdr: EventHdr {
            kind: EventKind::Text,
            sender: "A".into(),
            seq: 1,
            lam: 1,
            reply: None,
            tgt: None,
            mem_gen: 0,
            att: false,
            imn: 0,
            pl: 0,
            pn: 0,
            card: None,
            ka: None,
        },
        body: None,
        body_hash: vec![0xAA; 32],
        sig: vec![0xBB; 64],
        proof: Vec::new(),
        nb: true,
    };
    let env1 = Envelope::pack(
        "r",
        "A",
        "B",
        &FrameBody::Events {
            evs: vec![header_only.clone()],
            more: false,
        },
    );
    assert!(asm.net.recv_emit.emit(NetRecvFrame::from_envelope(env1)).is_ok());
    let _ = rt.run_until_settled(10_000);

    // Ordered, persisted, delivered, and counted in vc, but never displayed in `shown`.
    let dbg1 = asm.reader.debug.get().expect("dbg").expect("present");
    assert_eq!(dbg1.delivered_count, 1);
    assert_eq!(dbg1.held_count, 0);
    assert_eq!(dbg1.vc.get("A"), Some(&1));
    assert_eq!(rt.family_values(asm.reader.delivered).len(), 1);
    assert!(
        rt.family_values(asm.reader.shown).is_empty(),
        "absent-body text event must never appear in shown"
    );

    // Replying locally to an absent-body event must be refused (not shown).
    let bad_reply = rt
        .block_on(asm.reader.cmd.ask(RoomCmd::Send {
            text: "cannot-reply".into(),
            reply: Some(EventId::new("A", 1)),
        }))
        .expect("block_on")
        .expect("rpc");
    assert!(matches!(bad_reply, CmdOutcome::Refused { .. }));

    // Deliver (A, 2) with a present body -> causal prefix (A, 1) is satisfied, so (A, 2) delivers & shows!
    let present = Event {
        hdr: EventHdr {
            kind: EventKind::Text,
            sender: "A".into(),
            seq: 2,
            lam: 2,
            reply: None,
            tgt: None,
            mem_gen: 0,
            att: false,
            imn: 0,
            pl: 0,
            pn: 0,
            card: None,
            ka: None,
        },
        body: Some(EventBody {
            text: "visible-after-absent".into(),
            attachment: None,
            salt: Vec::new(),
        }),
        body_hash: vec![0xCC; 32],
        sig: vec![0xDD; 64],
        proof: Vec::new(),
        nb: false,
    };
    let env2 = Envelope::pack(
        "r",
        "A",
        "B",
        &FrameBody::Events {
            evs: vec![present.clone()],
            more: false,
        },
    );
    assert!(asm.net.recv_emit.emit(NetRecvFrame::from_envelope(env2)).is_ok());
    let _ = rt.run_until_settled(10_000);

    let dbg2 = asm.reader.debug.get().expect("dbg2").expect("present");
    assert_eq!(dbg2.delivered_count, 2);
    assert_eq!(dbg2.vc.get("A"), Some(&2));
    let shown = rt.family_values(asm.reader.shown);
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].1.id, EventId::new("A", 2));
    assert_eq!(shown[0].1.text, "visible-after-absent");

    // Catch-up: C sends empty Advert -> B serves both (A, 1) (header-only) and (A, 2).
    outbound.lock().unwrap().clear();
    let adv = Envelope::pack(
        "r",
        "C",
        "B",
        &FrameBody::Advert {
            vc: BTreeMap::new(),
            back: true,
            inc: 0,
            ctr: 0,
            need_body: Vec::new(),
        },
    );
    assert!(asm.net.recv_emit.emit(NetRecvFrame::from_envelope(adv)).is_ok());
    let _ = rt.run_until_settled(10_000);

    let served: Vec<Event> = outbound
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.dst == "C")
        .filter_map(|e| match e.unpack_body() {
            Ok(FrameBody::Events { evs, .. }) => Some(evs),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(served, vec![header_only, present]);

    rt.shutdown();
}

#[test]
fn test_catchup_splits_large_events_by_bytes_even_when_count_unlimited() {
    let w = wasm();
    let rt = Runtime::stepped(412);
    let store = RoomMemStore::new();
    let outbound: Arc<Mutex<Vec<Envelope>>> = Arc::new(Mutex::new(Vec::new()));
    let out_cb = outbound.clone();
    let mut cfg = room_cfg("r", "A", vec!["A".into(), "B".into()], vec!["A".into(), "B".into()]);
    // Unlimited events per frame by count: only the 3 MiB byte bound should split catch-up.
    cfg.max_events_per_frame = 0;

    let asm = assemble_client(
        &rt,
        &w,
        ClientOptions {
            config: cfg.clone(),
            initial_link: NetLinkState {
                connected: true,
                epoch: 1,
            },
            store: store.clone(),
            sink: Arc::new(move |e| {
                out_cb.lock().unwrap().push(e);
                NetSendOutcome::Accepted
            }),
            rel_cap: Arc::new(|_| true),
            bulk_cap: Arc::new(|_| true),
            random_seed: Some(412),
            grant_required_caps: true,
            engine: None,
            staged: None,
        },
    )
    .expect("room loads");
    let _ = rt.run_until_settled(10_000);
    let _ = rt.block_on(asm.reader.cmd.ask(RoomCmd::SyncReady));
    let _ = rt.run_until_settled(10_000);

    // Send 60 x 60 KiB texts (~3.6 MiB total > 3 MiB catch-up payload cap).
    let big_text = "m".repeat(60 * 1024);
    for _ in 0..60 {
        let out = rt
            .block_on(asm.reader.cmd.ask(RoomCmd::Send {
                text: big_text.clone(),
                reply: None,
            }))
            .expect("block_on")
            .expect("rpc");
        assert!(matches!(out, CmdOutcome::Recorded { .. }));
        let _ = rt.run_until_settled(10_000);
    }

    // Inject an empty Advert from B -> A must reply with >= 2 byte-bounded Events frames,
    // each <= MAX_FRAME_BYTES, covering all 60 events with accurate `more` flags.
    outbound.lock().unwrap().clear();
    let adv = Envelope::pack(
        "r",
        "B",
        "A",
        &FrameBody::Advert {
            vc: BTreeMap::new(),
            back: true,
            inc: 0,
            ctr: 0,
            need_body: Vec::new(),
        },
    );
    assert!(asm.net.recv_emit.emit(NetRecvFrame::from_envelope(adv)).is_ok());
    let _ = rt.run_until_settled(20_000);

    let mut events_frames: Vec<(usize, bool, usize)> = Vec::new();
    let mut total_events = 0usize;
    for env in outbound.lock().unwrap().iter() {
        if env.dst == "B"
            && let Ok(FrameBody::Events { evs, more }) = env.unpack_body()
        {
            assert!(
                env.sealed_body.len() <= chat_proto::MAX_FRAME_BYTES,
                "catch-up frame {} bytes exceeded MAX_FRAME_BYTES",
                env.sealed_body.len()
            );
            total_events += evs.len();
            events_frames.push((evs.len(), more, env.sealed_body.len()));
        }
    }
    assert!(
        events_frames.len() >= 2,
        "expected >= 2 byte-bounded Events frames for 3.6 MiB catch-up, got {events_frames:?}"
    );
    assert_eq!(total_events, 60);
    assert!(events_frames[0].1, "first catch-up frame must set more=true");
    assert!(
        !events_frames.last().unwrap().1,
        "last catch-up frame must set more=false"
    );
    rt.shutdown();

    // Cold restart from the same durable store (60 x 60 KiB rows across 2 `HYDRATE_PAGE = 32`
    // scan pages) restores all 60 texts cleanly under the 8 MiB message limit.
    let rt2 = Runtime::stepped(413);
    let asm2 = assemble_client(
        &rt2,
        &w,
        ClientOptions {
            config: cfg,
            initial_link: NetLinkState {
                connected: true,
                epoch: 2,
            },
            store,
            sink: Arc::new(|_| NetSendOutcome::Accepted),
            rel_cap: Arc::new(|_| true),
            bulk_cap: Arc::new(|_| true),
            random_seed: Some(413),
            grant_required_caps: true,
            engine: None,
            staged: None,
        },
    )
    .expect("cold restart room loads");
    let _ = rt2.run_until_settled(20_000);
    let _ = rt2.block_on(asm2.reader.cmd.ask(RoomCmd::SyncReady));
    let _ = rt2.run_until_settled(20_000);
    let dbg2 = asm2.reader.debug.get().expect("dbg2").expect("present");
    assert_eq!(dbg2.delivered_count, 60);
    assert_eq!(rt2.family_values(asm2.reader.shown).len(), 60);
    rt2.shutdown();
}
