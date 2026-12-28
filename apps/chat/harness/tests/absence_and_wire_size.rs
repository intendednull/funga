//! Stepped absence audit (`pending_body` upgrade with zero unread delta)
//! and encrypted fan-out frame count and wire-size scaling at 2, 10, and 50 members.

use chat_harness::{
    ClusterConfig, EncryptedClusterOpts, SendAttachmentArgs, SteppedCluster, load_crypto_wasm_bytes,
    load_room_wasm_bytes, shared_stepped_engine, stage_cached,
};
use chat_proto::{CmdOutcome, EventKind, PeerStatus};
use std::sync::Arc;

fn real_cluster(peers: &[&str], genesis: &[&str], seed: u64, cfg: ClusterConfig) -> SteppedCluster {
    let room_wasm = Arc::new(load_room_wasm_bytes().expect("build chat_room.wasm first"));
    let crypto_wasm = Arc::new(load_crypto_wasm_bytes().expect("build chat_crypto.wasm first"));
    let engine = shared_stepped_engine().expect("wt engine");
    let staged_room = stage_cached(&engine, &room_wasm).expect("stage room");
    let staged_crypto = stage_cached(&engine, &crypto_wasm).expect("stage crypto");
    SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
        room_wasm,
        crypto_wasm,
        peers: peers.iter().map(|s| (*s).to_string()).collect(),
        genesis: genesis.iter().map(|s| (*s).to_string()).collect(),
        seed,
        cfg,
        engine: Some(engine),
        staged_room: Some(staged_room),
        staged_crypto: Some(staged_crypto),
    })
    .expect("init encrypted cluster")
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || needle.len() > haystack.len() {
        return false;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// Stepped in-memory store and exported-slot absence audit, plus non-absence
/// `pending_body` to `present` upgrade without incrementing `unread`.
#[test]
fn test_stepped_absence_audit_and_pending_body_upgrade() {
    let cfg = ClusterConfig {
        chunk_min: 16,
        chunk_max: 65_536,
        adv_min_ms: 500,
        intro_min_ms: 500,
        ..ClusterConfig::encrypted_default(false)
    };
    let mut c = real_cluster(&["A", "B", "C"], &["A", "B"], 6201, cfg);
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().expect("A");
    let b = ids.get(1).cloned().expect("B");
    let cp = ids.get(2).cloned().expect("C");
    let r1 = c.main_room_id().to_string();

    // 1. Invite & join C, send one visible pre-leave message, then C leaves!
    let inv1 = match c.invite(&r1, &a, &cp).expect("inv1") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.settle(4).expect("settle inv1");
    assert!(matches!(
        c.join(&r1, &cp, inv1).expect("join1"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle join1");
    c.send(&r1, &a, "VISIBLE_BEFORE_LEAVE_0001", None)
        .expect("send pre-leave");
    c.settle(3).expect("settle pre-leave");

    assert!(matches!(
        c.leave(&r1, &cp).expect("leave C"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle leave");

    // 2. While C is away, A sends secret text, a secret reply, and a secret attachment.
    let m_away_txt = "ABSENCE_SECRET_TEXT_9911";
    let m_away_rep = "ABSENCE_SECRET_REPLY_8822";
    let m_away_att = "ABSENCE_SECRET_ATT_7733";
    let m_away_bin = b"ABSENCE_ATT_RAW_BYTES_6644_SECRET_PAYLOAD_0123456789ABCDEF";
    let away_id1 = match c.send(&r1, &a, m_away_txt, None).expect("away txt") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    let _away_id2 = c.send(&r1, &a, m_away_rep, Some(away_id1.clone())).expect("away reply");
    let mut att_bytes = Vec::with_capacity(128);
    att_bytes.extend_from_slice(m_away_bin);
    att_bytes.resize(128, 0x5c);
    let away_att_id = match c
        .send_attachment(
            &r1,
            &a,
            SendAttachmentArgs {
                text: m_away_att.into(),
                reply: None,
                data: att_bytes,
                chunk_size: 64,
                name: "ABSENCE_SECRET_FILE.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("away att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.pull_all().expect("pull");
    c.settle(4).expect("settle while away");

    // 3. Re-invite C, C rejoins, and A sends a post-rejoin reply pointing at `away_id1`!
    let inv2 = match c.invite(&r1, &a, &cp).expect("inv2") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.settle(4).expect("settle inv2");
    assert!(matches!(
        c.join(&r1, &cp, inv2).expect("rejoin C"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(5).expect("settle rejoin");
    assert_eq!(c.snap().expect("snap").peers[&cp].roster.get(&cp), Some(&PeerStatus::J));

    let post_reply_text = "POST_REJOIN_REPLY_TO_AWAY_PARENT";
    c.send(&r1, &a, post_reply_text, Some(away_id1.clone()))
        .expect("post rejoin reply");
    c.advance_mono(None, 2_000).expect("mono");
    c.settle(5).expect("settle post rejoin");

    // 4. Raw in-memory store scan across C's room store and crypto store.
    let secret_markers: &[&[u8]] = &[
        m_away_txt.as_bytes(),
        m_away_rep.as_bytes(),
        m_away_att.as_bytes(),
        b"ABSENCE_SECRET_FILE.bin",
        b"ABSENCE_ATT_RAW_BYTES_6644",
    ];
    let c_room_store = c.peer_store(&r1, &cp).expect("C room store");
    let c_crypto_store = c.peer_crypto_store(&cp).expect("C crypto store");
    for (store_name, rows) in [
        ("room-mem-store", c_room_store.scan_prefix("")),
        ("crypto-mem-store", c_crypto_store.scan_prefix("")),
    ] {
        for (k, v) in rows {
            for marker in secret_markers {
                assert!(
                    !contains_bytes(k.as_bytes(), marker) && !contains_bytes(&v, marker),
                    "absence marker leaked into C's {store_name} key={k}"
                );
            }
            assert!(
                !k.starts_with(&format!("att/{}/{}/", away_att_id.sender, away_att_id.seq)),
                "absence attachment chunk stored on C: {k}"
            );
        }
    }

    // 5. Inspect every exported slot and family on C.
    let c_host = c.peer_host(&cp).expect("C host");
    let c_room = c_host.rooms.get(&r1).expect("C mounted room");
    let c_delivered = c_host.rt.family_values(c_room.reader.delivered);
    for (_, de) in &c_delivered {
        // Absence Text events in Delivered must have body == None and no key_ref/descriptor.
        if de.event.hdr.kind == EventKind::Text && (de.event.id() == away_id1 || de.event.id() == away_att_id) {
            assert!(
                de.event.body.is_none(),
                "Delivered family leaked body for absence event {:?}",
                de.event.id()
            );
        }
        // Delivered events must have key_ref scrubbed.
        if let Some(ref b) = de.event.body
            && let Some(ref att) = b.attachment
        {
            assert!(att.key_ref.is_empty(), "key_ref leaked via Delivered family");
        }
    }
    let c_shown = c_host.rt.family_values(c_room.reader.shown);
    let mut saw_placeholder_reply = false;
    for (_, se) in &c_shown {
        for marker in secret_markers {
            assert!(
                !contains_bytes(se.text.as_bytes(), marker),
                "absence text leaked via Shown family: {}",
                se.text
            );
        }
        if let Some(ref att) = se.att {
            assert!(
                !att.name.contains("ABSENCE_SECRET"),
                "absence attachment descriptor leaked via Shown"
            );
        }
        if se.text == post_reply_text {
            assert_eq!(
                se.reply,
                Some(away_id1.clone()),
                "post-rejoin reply must point to away parent id"
            );
            saw_placeholder_reply = true;
        }
    }
    assert!(
        saw_placeholder_reply,
        "C must see post-rejoin reply referencing away parent"
    );
    let c_att_view = c_room.reader.att.get().ok().flatten().unwrap_or_default();
    assert!(
        !c_att_view.statuses.contains_key(&away_att_id),
        "absence attachment appeared in AttView"
    );
    let c_dbg = c_room.reader.debug.get().ok().flatten().unwrap_or_default();
    assert!(
        !c_dbg.have.iter().any(|(id, _)| id == &away_att_id),
        "absence attachment appeared in DebugRoomState.have"
    );
    let c_cpub = format!("{:?}", c.peer_public_info(&cp));
    let c_cdbg = format!("{:?}", c.peer_crypto_debug(&cp));
    for marker in secret_markers {
        let s = std::str::from_utf8(marker).expect("utf8");
        assert!(!c_cpub.contains(s), "absence marker in CryptoPublicInfo");
        assert!(!c_cdbg.contains(s), "absence marker in CryptoDebugState");
    }

    // 6. Non-absence `pending_body` -> `present` upgrade without incrementing `unread`.
    // Put C away and disconnect B while A sends `m_pend`. Rejoin C so C receives `m_pend`
    // header-only; disconnect A and reconnect B so B catches up header-only from C. Because B
    // was joined when `m_pend` was sent, B records it as `pending_body` (unread += 1) and lists
    // it in `need_body`. Reconnecting A supplies the body and upgrades B to `present` with 0
    // unread delta.
    c.mark_read(&r1, &b).expect("mark read B");
    assert_eq!(c.snap().expect("s").peers[&b].unread, 0);

    assert!(matches!(
        c.leave(&r1, &cp).expect("C leave 2"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle C leave 2");
    c.disconnect(&b, Some(&r1)).expect("disconnect B");

    let m_pend = match c
        .send(&r1, &a, "PENDING_BODY_UPGRADE_SECRET_42", None)
        .expect("A sends m_pend while B disconnected & C away")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    let inv3 = match c.invite(&r1, &a, &cp).expect("inv3") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.settle(4).expect("settle inv3");
    assert!(matches!(
        c.join(&r1, &cp, inv3).expect("C rejoin 2"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle C rejoin 2");

    // Disconnect A, reconnect B so B only talks to C and receives `m_pend` as `pending_body`.
    c.disconnect(&a, Some(&r1)).expect("disconnect A");
    c.reconnect(&b, Some(&r1)).expect("reconnect B");
    c.advance_mono(None, 2_000).expect("mono");
    c.settle(5).expect("B catches up from C (header-only m_pend)");

    let snap_pend = c.snap().expect("snap pending");
    let b_pend_row = snap_pend.peers[&b]
        .shown
        .iter()
        .find(|e| e.id == m_pend)
        .expect("B must show m_pend as pending_body");
    assert_eq!(
        b_pend_row.display_state,
        chat_proto::ShownDisplayState::PendingBody,
        "m_pend on B must be pending_body before A reconnects"
    );
    let unread_before_upgrade = snap_pend.peers[&b].unread;
    assert!(
        unread_before_upgrade >= 1,
        "unread must have incremented when header arrived"
    );

    // Reconnect A so A answers B's `need_body` and upgrades `pending_body` -> `present`.
    c.reconnect(&a, Some(&r1)).expect("reconnect A");
    c.advance_mono(None, 2_000).expect("mono");
    c.settle(5).expect("B upgrades pending_body from A");

    let snap_up = c.snap().expect("snap upgraded");
    let b_up_row = snap_up.peers[&b]
        .shown
        .iter()
        .find(|e| e.id == m_pend)
        .expect("m_pend upgraded on B");
    assert_eq!(
        b_up_row.display_state,
        chat_proto::ShownDisplayState::Present,
        "m_pend must upgrade to present"
    );
    assert_eq!(b_up_row.text, "PENDING_BODY_UPGRADE_SECRET_42");
    assert_eq!(
        snap_up.peers[&b].unread, unread_before_upgrade,
        "pending_body -> present upgrade must not increment unread: before={unread_before_upgrade} after={}",
        snap_up.peers[&b].unread
    );

    c.shutdown();
}

/// Encrypted WASM sealing fan-out frame count and wire bytes at 2, 10, and 50 members
/// (RFC 9180 HPKE and RFC 8032 Ed25519 inside `chat_crypto.wasm` beside `chat_room.wasm`).
#[test]
fn test_sealing_fanout_frames_and_wire_bytes_2_10_50_members() {
    let room_wasm = Arc::new(load_room_wasm_bytes().expect("build chat_room.wasm first"));
    let crypto_wasm = Arc::new(load_crypto_wasm_bytes().expect("build chat_crypto.wasm first"));
    let engine = shared_stepped_engine().expect("wt engine");
    let staged_room = stage_cached(&engine, &room_wasm).expect("stage room");
    let staged_crypto = stage_cached(&engine, &crypto_wasm).expect("stage crypto");

    let payload_100b = "X".repeat(100);

    for &n_members in &[2usize, 10, 50] {
        let labels: Vec<String> = (0..n_members).map(|i| format!("M{i:02}")).collect();
        let cfg = ClusterConfig {
            qr: 256,
            adv_min_ms: 60_000,
            intro_min_ms: 60_000,
            ..ClusterConfig::encrypted_default(false)
        };
        let c = SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
            room_wasm: room_wasm.clone(),
            crypto_wasm: crypto_wasm.clone(),
            peers: labels.clone(),
            genesis: labels,
            seed: 6300 + n_members as u64,
            cfg,
            engine: Some(engine.clone()),
            staged_room: Some(staged_room.clone()),
            staged_crypto: Some(staged_crypto.clone()),
        })
        .expect("init fanout cluster");
        let r1 = c.main_room_id().to_string();
        let sender = c.peer_ids().first().cloned().expect("sender");

        // Warmup one send and discard its queued frames.
        let _ = c.send(&r1, &sender, &payload_100b, None).expect("warmup");
        for f in c.net_list() {
            let _ = c.net_drop(f.fid);
        }
        c.clear_sent_history();

        let out = c.send(&r1, &sender, &payload_100b, None).expect("measured send");
        assert!(matches!(out, CmdOutcome::Recorded { .. }));

        let frames = c.sent_wire_frames();
        let frames_per_msg = frames.len();
        let wire_bytes_per_msg: usize = frames
            .iter()
            .map(|f| {
                // Wire envelope size: v(1) + room(32) + src(32) + dst(32) + class(1) + payload.
                98 + f.envelope.sealed_body.len()
            })
            .sum();
        let bytes_per_recip = wire_bytes_per_msg / (n_members - 1);

        assert_eq!(
            frames_per_msg,
            n_members - 1,
            "expected one sealed frame per other member (N={n_members})"
        );
        assert!(
            (350..=650).contains(&bytes_per_recip),
            "wire bytes/recipient {bytes_per_recip} outside expected 350..=650 B for 100 B text"
        );

        c.shutdown();
    }
}
