//! Active hostile relay and hostile member verification suite against
//! real RFC 9180 HPKE, RFC 8032 Ed25519, RFC 8439 ChaCha20-Poly1305, BLAKE3, and
//! RFC 8949 CBOR `chat_crypto.wasm` and `chat_room.wasm` (no symbolic shortcuts).

use chat_crypto_core::cbor::CborVal;
use chat_crypto_core::primitives::{ed25519_keypair_from_seed, hex_decode_32, hex_encode, hpke_derive_keypair};
use chat_crypto_core::wire::{
    CLASS_REL, FORM_INTRODUCTION, FORM_KEYANNOUNCE, FORM_SEALED, KIND_INVITE, KIND_JOIN, KIND_TEXT, RealEventHdr,
    RealIntroduction, RealKeyAnnounce, SignedBareEvent, WIRE_VERSION, empty_body_hash, pack_aad_98,
    pack_introduction_payload, pack_key_announce_payload, seal_wire_frame, sign_event,
};
use chat_harness::{
    ClusterConfig, EncryptedClusterOpts, SendAttachmentArgs, SteppedCluster, load_crypto_wasm_bytes,
    load_room_wasm_bytes,
};
use chat_proto::{AttDisplayState, CmdOutcome, Envelope, FrameClass, PROTOCOL_VERSION, PeerStatus, RoomDebugCmd};
use std::sync::{Arc, OnceLock};

fn encrypted_cluster(peers: &[&str], genesis: &[&str], seed: u64, cfg: ClusterConfig) -> SteppedCluster {
    static ROOM_WASM: OnceLock<Arc<Vec<u8>>> = OnceLock::new();
    static CRYPTO_WASM: OnceLock<Arc<Vec<u8>>> = OnceLock::new();
    let room_wasm = ROOM_WASM
        .get_or_init(|| Arc::new(load_room_wasm_bytes().expect("build chat_room.wasm first")))
        .clone();
    let crypto_wasm = CRYPTO_WASM
        .get_or_init(|| Arc::new(load_crypto_wasm_bytes().expect("build chat_crypto.wasm first")))
        .clone();
    SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
        room_wasm,
        crypto_wasm,
        peers: peers.iter().map(|s| (*s).to_string()).collect(),
        genesis: genesis.iter().map(|s| (*s).to_string()).collect(),
        seed,
        cfg,
        engine: None,
        staged_room: None,
        staged_crypto: None,
    })
    .expect("init encrypted cluster")
}

fn encrypted_cfg() -> ClusterConfig {
    ClusterConfig {
        chunk_min: 16,
        chunk_max: 65_536,
        adv_min_ms: 1_000,
        intro_min_ms: 1_000,
        verify_max: 128,
        ..ClusterConfig::encrypted_default(false)
    }
}

/// Crafts a real RFC 9180 HPKE-sealed wire frame to `dst_enc` signed by `signer_sk`, claiming `src`.
#[allow(clippy::too_many_arguments)]
fn craft_real_sealed_envelope(
    room_hex: &str,
    src_hex: &str,
    dst_hex: &str,
    class: FrameClass,
    signer_sk: &[u8; 32],
    dst_enc: &[u8; 32],
    kind: &str,
    body_cbor: CborVal,
    ephem_ikm: [u8; 32],
) -> Envelope {
    let room_32 = hex_decode_32(room_hex).expect("room hex");
    let src_32 = hex_decode_32(src_hex).expect("src hex");
    let dst_32 = hex_decode_32(dst_hex).expect("dst hex");
    let class_u8 = match class {
        FrameClass::Rel => 0,
        FrameClass::Disp => 1,
        FrameClass::Bulk => 2,
    };
    let aad = pack_aad_98(WIRE_VERSION, &room_32, &src_32, &dst_32, class_u8);
    let (_enc, payload) =
        seal_wire_frame(signer_sk, &aad, dst_enc, kind, body_cbor, ephem_ikm).expect("seal forged frame");
    Envelope {
        v: PROTOCOL_VERSION,
        room: room_hex.to_string(),
        src: src_hex.to_string(),
        dst: dst_hex.to_string(),
        class,
        sealed_body: payload,
    }
}

/// Active hostile relay executing wire attacks against real `chat_crypto.wasm` and
/// `chat_room.wasm` clients.
#[test]
fn test_hostile_relay_all_wire_attacks_real_crypto() {
    let mut c = encrypted_cluster(&["A", "B", "C"], &["A", "B", "C"], 6101, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().expect("peer A");
    let b = ids.get(1).cloned().expect("peer B");
    let c_peer = ids.get(2).cloned().expect("peer C");
    let r1 = c.main_room_id().to_string();

    // Open a second 64-hex room for genuine cross-room `re-room` attack.
    let r2 = c
        .compute_real_room_id([0x22u8; 32], &[a.clone(), b.clone(), c_peer.clone()])
        .expect("compute second room id");
    c.open_room(
        r2.clone(),
        vec![a.clone(), b.clone(), c_peer.clone()],
        vec![a.clone(), b.clone(), c_peer.clone()],
    )
    .expect("open second room");
    c.settle(3).expect("initial settle");

    // Helper to read B's crypto counters in room 1 and room 2.
    let counters_of = |cluster: &SteppedCluster, room: &str, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.counters.get(room).copied())
            .unwrap_or_default()
    };

    // 1. DROP + anti-entropy recovery
    c.send(&r1, &a, "msg-dropped-then-recovered", None).expect("send m1");
    let to_b_fids: Vec<u64> = c
        .net_list()
        .into_iter()
        .filter(|f| f.envelope.room == r1 && f.envelope.src == a && f.envelope.dst == b)
        .map(|f| f.fid)
        .collect();
    assert!(!to_b_fids.is_empty(), "expected sealed Events frame A->B");
    for fid in to_b_fids {
        c.net_drop(fid).expect("drop A->B");
    }
    // Deliver to C, then advance mono + settle so anti-entropy recovers B!
    c.settle(4).expect("settle recovery");
    let snap = c.snap().expect("snap after drop recovery");
    assert!(
        snap.peers[&b]
            .shown
            .iter()
            .any(|e| e.text == "msg-dropped-then-recovered"),
        "anti-entropy must recover dropped message on B"
    );

    // 2. REPEAT + REORDER
    c.send(&r1, &a, "order-1", None).expect("order-1");
    let f_ord1 = c
        .net_list()
        .into_iter()
        .find(|f| f.envelope.room == r1 && f.envelope.src == a && f.envelope.dst == b)
        .expect("f_ord1")
        .fid;
    c.send(&r1, &a, "order-2", None).expect("order-2");
    let f_ord2 = c
        .net_list()
        .into_iter()
        .rfind(|f| f.envelope.room == r1 && f.envelope.src == a && f.envelope.dst == b)
        .expect("f_ord2")
        .fid;
    // Deliver order-2 before order-1, and deliver order-2 twice (repeat).
    let f_ord2_dup = c.replay_frame(f_ord2).expect("replay").expect("dup fid");
    assert!(c.net_deliver(f_ord2, false).expect("del ord2"));
    assert!(c.net_deliver(f_ord2_dup, false).expect("del ord2 dup"));
    assert!(c.net_deliver(f_ord1, false).expect("del ord1"));
    c.settle(3).expect("settle reorder");
    let snap = c.snap().expect("snap reorder");
    let b_texts: Vec<&str> = snap.peers[&b].shown.iter().map(|e| e.text.as_str()).collect();
    let a_texts: Vec<&str> = snap.peers[&a].shown.iter().map(|e| e.text.as_str()).collect();
    assert_eq!(
        b_texts, a_texts,
        "reordered + repeated frames must converge in identical order with 0 duplicates"
    );

    // 3. Re-room (move sealed frame from room 1 to room 2 -> AAD mismatch -> undecryptable).
    c.send(&r1, &a, "cross-room-target", None).expect("send cross");
    let f_cross = c
        .net_list()
        .into_iter()
        .find(|f| f.envelope.room == r1 && f.envelope.src == a && f.envelope.dst == b)
        .expect("f_cross")
        .fid;
    let f_cross_clone = c.replay_frame(f_cross).expect("clone").expect("clone fid");
    assert!(c.mutate_frame(f_cross_clone, "re-room").expect("re-room"));
    let before_r2_undec = counters_of(&c, &r2, &b).undecryptable;
    assert!(c.net_deliver(f_cross_clone, false).expect("deliver re-room"));
    let after_r2_undec = counters_of(&c, &r2, &b).undecryptable;
    assert_eq!(
        after_r2_undec,
        before_r2_undec + 1,
        "re-room must fail 98-byte AAD check and bump undecryptable in room 2"
    );
    let snap = c.snap().expect("snap r2");
    assert!(
        snap.rooms[&r2].peers[&b].shown.is_empty(),
        "re-roomed message must never appear in room 2"
    );

    // 4. Re-class (Rel -> Disp -> AAD mismatch -> undecryptable).
    let f_reclass = c.replay_frame(f_cross).expect("clone2").expect("fid");
    assert!(c.mutate_frame(f_reclass, "re-class").expect("re-class"));
    let before = counters_of(&c, &r1, &b).undecryptable;
    assert!(c.net_deliver(f_reclass, false).expect("del re-class"));
    assert_eq!(
        counters_of(&c, &r1, &b).undecryptable,
        before + 1,
        "re-class must fail AAD check and bump undecryptable"
    );

    // 5. Re-address (dst B -> dst C -> HPKE/AAD mismatch -> undecryptable on C).
    let f_readdr = c.replay_frame(f_cross).expect("clone3").expect("fid");
    assert!(c.mutate_frame(f_readdr, "re-address").expect("re-address"));
    let before_c = counters_of(&c, &r1, &c_peer).undecryptable;
    assert!(c.net_deliver(f_readdr, false).expect("del re-addr"));
    assert_eq!(
        counters_of(&c, &r1, &c_peer).undecryptable,
        before_c + 1,
        "re-address must fail HPKE/AAD on C and bump undecryptable"
    );

    // 6. flip-ct, flip-enc, truncate each bump undecryptable.
    for mode in ["flip-ct", "flip-enc", "truncate"] {
        let f_mut = c.replay_frame(f_cross).expect("clone mut").expect("fid");
        assert!(c.mutate_frame(f_mut, mode).expect("mutate"));
        let before_u = counters_of(&c, &r1, &b).undecryptable;
        assert!(c.net_deliver(f_mut, false).expect("deliver mut"));
        assert_eq!(
            counters_of(&c, &r1, &b).undecryptable,
            before_u + 1,
            "{mode} must fail HPKE open and bump undecryptable"
        );
    }

    // 7. Bad version (`v = 2`) and bad form (`0x7f`).
    let f_badv = c.replay_frame(f_cross).expect("clone v").expect("fid");
    assert!(c.mutate_frame(f_badv, "flip-v").expect("flip-v"));
    let before_bv = counters_of(&c, &r1, &b).bad_version;
    assert!(c.net_deliver(f_badv, false).expect("deliver bad-v"));
    let bad_form_fid = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: a.clone(),
        dst: b.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![0x7f, 0x01, 0x02],
    });
    assert!(c.net_deliver(bad_form_fid, false).expect("deliver bad-form"));
    assert_eq!(
        counters_of(&c, &r1, &b).bad_version,
        before_bv + 2,
        "flip-v and bad-form must bump bad_version"
    );

    // 8. Misrouted: wrong-dst delivered straight to B's crypto module and unknown valid 64-hex room.
    let before_mis = counters_of(&c, &r1, &b).misrouted;
    let unknown_room = "aa".repeat(32);
    let f_unk_room = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: unknown_room,
        src: a.clone(),
        dst: b.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0x00],
    });
    assert!(c.net_deliver(f_unk_room, false).expect("del unk room"));
    // Wrong-dst frame injected directly to B (bypassing net router) via crypto WireRecvRaw.
    let wrong_dst_env = Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: a.clone(),
        dst: c_peer.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0x00],
    };
    {
        let host_b = c.peer_host(&b).expect("host B");
        let crypto_b = host_b.crypto.as_ref().expect("crypto B");
        let _ = crypto_b
            .wire
            .recv_emit
            .emit(chat_proto::WireRecvRaw { env: wrong_dst_env });
        let _ = host_b.rt.run_until_settled(250_000);
    }
    assert!(
        counters_of(&c, &r1, &b).misrouted > before_mis,
        "wrong-dst must bump misrouted on room 1"
    );

    // 9. Bad frame signature: real HPKE-sealed to B's enc_pk, signed with attacker's Ed25519 key while claiming src=A.
    let b_enc = c.peer_public_info(&b).expect("B pub").current_ka.enc;
    let (atk_sk, _atk_pk) = ed25519_keypair_from_seed([0x99u8; 32]);
    let forged_sig_env = craft_real_sealed_envelope(
        &r1,
        &a,
        &b,
        FrameClass::Rel,
        &atk_sk,
        &b_enc,
        "events",
        CborVal::Array(vec![CborVal::Array(vec![]), CborVal::Bool(false)]),
        [0x55u8; 32],
    );
    let before_bfs = counters_of(&c, &r1, &b).bad_frame_sig;
    let f_bfs = c.inject_raw_envelope(forged_sig_env);
    assert!(c.net_deliver(f_bfs, false).expect("del forged sig"));
    assert_eq!(
        counters_of(&c, &r1, &b).bad_frame_sig,
        before_bfs + 1,
        "HPKE-valid frame with wrong Ed25519 inner signature must bump bad_frame_sig"
    );

    c.settle(3).expect("clean settle");

    // 10. Advert replay and ADV_MIN rate limit.
    c.advance_mono(None, 2_500).expect("advance mono");
    c.catchup(&r1, &a, &b).expect("A catchup");
    let adv_fid = c
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.room == r1
                && f.envelope.src == a
                && f.envelope.dst == b
                && f.envelope.class == FrameClass::Rel
                && f.envelope.sealed_body.first() == Some(&FORM_SEALED)
        })
        .expect("real sealed Advert A->B")
        .fid;
    let adv_replay_fid = c.replay_frame(adv_fid).expect("replay adv").expect("fid");
    let before_rep = counters_of(&c, &r1, &b).replayed_advert;
    assert!(c.net_deliver(adv_fid, false).expect("del adv 1"));
    assert!(c.net_deliver(adv_replay_fid, false).expect("del adv replay"));
    assert_eq!(
        counters_of(&c, &r1, &b).replayed_advert,
        before_rep + 1,
        "replayed sealed Advert must bump replayed_advert"
    );
    // ADV_MIN rate limit: A sends a fresh advert within 1000ms (at +100ms); B accepts the counter
    // but emits no response frames.
    c.settle(2).expect("drain");
    c.advance_mono(None, 100).expect("+100ms < adv_min_ms");
    c.catchup(&r1, &a, &b).expect("A 2nd catchup within adv_min");
    let adv2_fid = c
        .net_list()
        .into_iter()
        .find(|f| f.envelope.room == r1 && f.envelope.src == a && f.envelope.dst == b)
        .expect("adv2")
        .fid;
    let before_net_len = c.net_list().len();
    assert!(c.net_deliver(adv2_fid, false).expect("del adv2"));
    assert_eq!(
        c.net_list().len(),
        before_net_len - 1,
        "ADV_MIN: 2nd advert within adv_min_ms must elicit 0 response frames from B"
    );

    // 11. KeyAnnounce rollback, withhold-and-release, and old-key deletion.
    let a_ka_epoch0 = c.peer_public_info(&a).expect("A pub").current_ka;
    assert_eq!(a_ka_epoch0.epoch, 0);
    // Rotate A: 0 -> 1, settle so B learns epoch 1.
    let ep1 = c.rotate_key(&a, false).expect("rotate A -> 1");
    assert_eq!(ep1, 1);
    c.settle(3).expect("settle epoch 1");
    assert_eq!(
        c.peer_crypto_debug(&b).and_then(|d| d
            .kn
            .get(&r1)
            .and_then(|m| m.iter().find(|(p, _, _)| p == &a).map(|(_, ep, _)| *ep))),
        Some(1),
        "B must learn A epoch 1"
    );
    // Replay A's genuine signed epoch-0 KeyAnnounce; rollback must be ignored.
    let a_ka0_bytes = {
        let owner = hex_decode_32(&a_ka_epoch0.owner).expect("owner");
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&a_ka_epoch0.sig);
        pack_key_announce_payload(&RealKeyAnnounce {
            owner,
            epoch: 0,
            enc: a_ka_epoch0.enc,
            sig,
        })
    };
    let rb_fid = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: a.clone(),
        dst: b.clone(),
        class: FrameClass::Rel,
        sealed_body: a_ka0_bytes,
    });
    assert!(c.net_deliver(rb_fid, false).expect("del rollback KA"));
    assert_eq!(
        c.peer_crypto_debug(&b).and_then(|d| d
            .kn
            .get(&r1)
            .and_then(|m| m.iter().find(|(p, _, _)| p == &a).map(|(_, ep, _)| *ep))),
        Some(1),
        "KeyAnnounce rollback to epoch 0 must be ignored"
    );

    // Withhold-and-release: rotate A to epoch 2, hold A->B KeyAnnounce, let B send a message sealed
    // under A's old epoch-1 key (A rejects it as `undecryptable` because the old key is deleted),
    // then release epoch-2 KA and verify recovery.
    let ep2 = c.rotate_key(&a, false).expect("rotate A -> 2");
    assert_eq!(ep2, 2);
    let held_ka_fid = c
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.room == r1
                && f.envelope.src == a
                && f.envelope.dst == b
                && f.envelope.sealed_body.first() == Some(&FORM_KEYANNOUNCE)
        })
        .expect("epoch-2 KA A->B")
        .fid;
    c.send(&r1, &b, "sealed-under-stale-epoch1", None)
        .expect("B sends under stale epoch 1");
    let stale_msg_fid = c
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.room == r1
                && f.envelope.src == b
                && f.envelope.dst == a
                && f.envelope.sealed_body.first() == Some(&FORM_SEALED)
        })
        .expect("stale B->A msg")
        .fid;
    let before_a_undec = counters_of(&c, &r1, &a).undecryptable;
    assert!(c.net_deliver(stale_msg_fid, false).expect("del stale to A"));
    assert_eq!(
        counters_of(&c, &r1, &a).undecryptable,
        before_a_undec + 1,
        "A must not decrypt frame sealed to deleted epoch-1 key"
    );
    // Release withheld epoch-2 KA and settle so B updates to epoch 2 and anti-entropy delivers.
    assert!(c.net_deliver(held_ka_fid, false).expect("release epoch-2 KA"));
    c.advance_mono(None, 2_500).expect("advance mono");
    c.settle(5).expect("settle after release");
    let snap = c.snap().expect("snap after release");
    assert!(
        snap.peers[&a]
            .shown
            .iter()
            .any(|e| e.text == "sealed-under-stale-epoch1"),
        "after releasing epoch-2 KA, anti-entropy must re-seal and deliver B's message to A"
    );

    // 12. Same-epoch key equivocation: A signs a conflicting real X25519 key at current epoch 2.
    let (_fake_sk, fake_pk) = hpke_derive_keypair(&[0xeeu8; 32]);
    let before_eq = counters_of(&c, &r1, &b).key_equivocation;
    c.equivocate_key(&r1, &a, fake_pk).expect("equivocate A");
    c.settle(2).expect("deliver equivocation");
    assert_eq!(
        counters_of(&c, &r1, &b).key_equivocation,
        before_eq + 1,
        "same-epoch conflicting KeyAnnounce must bump key_equivocation"
    );
    let b_pub = c.peer_public_info(&b).expect("B pub");
    assert!(
        b_pub.key_equivocation_peers.get(&r1).is_some_and(|v| v.contains(&a)),
        "B must surface equivocating peer A in CryptoPublicInfo.key_equivocation_peers"
    );
    // B must not switch to `fake_pk`; B's subsequent message to A must still decrypt.
    c.send(&r1, &b, "still-using-original-key", None)
        .expect("B sends after equivocation");
    c.settle(3).expect("settle post-equivocation");
    let snap = c.snap().expect("snap post-eq");
    assert!(
        snap.peers[&a]
            .shown
            .iter()
            .any(|e| e.text == "still-using-original-key"),
        "B must keep original key (never switch on equivocation) so A still decrypts"
    );

    // 13. INTRO_MIN rate limit: flood Introduction frames within 1000ms -> intro_rate_limited.
    let (str_sk, str_pk) = ed25519_keypair_from_seed([0x77u8; 32]);
    let (_str_esk, str_epk) = hpke_derive_keypair(&[0x78u8; 32]);
    let str_ka = RealKeyAnnounce::sign(&str_sk, str_pk, 0, str_epk);
    let intro_bytes = pack_introduction_payload(&RealIntroduction::sign(&str_sk, str_ka, true, Vec::new()));
    let before_irl = counters_of(&c, &r1, &b).intro_rate_limited;
    c.advance_mono(None, 2_000).expect("advance past intro_min");
    for _ in 0..132 {
        let fid = c.inject_raw_envelope(Envelope {
            v: PROTOCOL_VERSION,
            room: r1.clone(),
            src: hex_encode(&str_pk),
            dst: b.clone(),
            class: FrameClass::Rel,
            sealed_body: intro_bytes.clone(),
        });
        assert!(c.net_deliver(fid, false).expect("del intro"));
    }
    assert!(
        counters_of(&c, &r1, &b).intro_rate_limited >= before_irl + 2,
        "flooding Introductions beyond verify_max within 1000ms must bump intro_rate_limited"
    );

    c.shutdown();
}

/// Hostile member attacks against real `chat_crypto.wasm` and `chat_room.wasm`:
/// malformed sealed frames, forged unrooted invite/Introduction chain, stranger text/leave,
/// bad event sig, away body stripped, away request refused, second leave refused, and bad-key
/// attachment -> `unreadable` with chunk deletion and quota release.
#[test]
fn test_hostile_member_and_bad_attachment_real_crypto() {
    let c = encrypted_cluster(&["A", "B", "C"], &["A", "B"], 6102, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().expect("peer A");
    let b = ids.get(1).cloned().expect("peer B");
    let c_peer = ids.get(2).cloned().expect("peer C");
    let r1 = c.main_room_id().to_string();
    let r1_32 = hex_decode_32(&r1).expect("r1 32");

    let counters_of = |cluster: &SteppedCluster, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.counters.get(&r1).copied())
            .unwrap_or_default()
    };

    // 1. Malformed sealed payload (garbage after FORM_SEALED) -> undecryptable
    let before_u = counters_of(&c, &a).undecryptable;
    let garb = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: b.clone(),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0xde, 0xad, 0xbe, 0xef, 0x01],
    });
    assert!(c.net_deliver(garb, false).expect("del garbage"));
    assert_eq!(counters_of(&c, &a).undecryptable, before_u + 1);

    // 2. Forged unrooted Introduction (real Ed25519-signed chain rooted at STRANGER, not a founder!)
    let (str_sk, str_pk) = ed25519_keypair_from_seed([0x31u8; 32]);
    let (_str_esk, str_epk) = hpke_derive_keypair(&[0x32u8; 32]);
    let (vic_sk, vic_pk) = ed25519_keypair_from_seed([0x33u8; 32]);
    let (_vic_esk, vic_epk) = hpke_derive_keypair(&[0x34u8; 32]);
    let vic_ka = RealKeyAnnounce::sign(&vic_sk, vic_pk, 0, vic_epk);

    let inv_hdr = RealEventHdr {
        kind: KIND_INVITE,
        sender: str_pk,
        seq: 1,
        lam: 1,
        reply: None,
        tgt: Some(vic_pk),
        mem_gen: 1,
        att: false,
        imn: 1,
        pl: 0,
        pn: 0,
        card: Some(vic_ka.clone()),
        ka: None,
    };
    let inv_sig = sign_event(&str_sk, &r1_32, &inv_hdr, &empty_body_hash());
    let join_hdr = RealEventHdr {
        kind: KIND_JOIN,
        sender: vic_pk,
        seq: 1,
        lam: 2,
        reply: Some((str_pk, 1)),
        tgt: None,
        mem_gen: 1,
        att: false,
        imn: 0,
        pl: 0,
        pn: 0,
        card: None,
        ka: Some(vic_ka.clone()),
    };
    let join_sig = sign_event(&vic_sk, &r1_32, &join_hdr, &empty_body_hash());
    let forged_intro = pack_introduction_payload(&RealIntroduction::sign(
        &vic_sk,
        vic_ka.clone(),
        true,
        vec![
            SignedBareEvent {
                hdr: inv_hdr.clone(),
                sig: inv_sig,
            },
            SignedBareEvent {
                hdr: join_hdr,
                sig: join_sig,
            },
        ],
    ));
    c.advance_mono(None, 2_000).expect("advance past intro_min");
    let before_bp = counters_of(&c, &a).bad_proof;
    let fid_intro = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: hex_encode(&vic_pk),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: forged_intro,
    });
    assert!(c.net_deliver(fid_intro, false).expect("del forged intro"));
    assert_eq!(
        counters_of(&c, &a).bad_proof,
        before_bp + 1,
        "unrooted Introduction must fail founder-rooted proof walk and bump bad_proof"
    );
    let a_kn = c
        .peer_crypto_debug(&a)
        .and_then(|d| d.kn.get(&r1).cloned())
        .unwrap_or_default();
    assert!(
        !a_kn.iter().any(|(p, _, _)| p == &hex_encode(&vic_pk)),
        "unrooted peer must never enter kn"
    );
    let _ = (str_epk, FORM_INTRODUCTION, CLASS_REL);

    // 3. Stranger Text event sealed properly to A's real X25519 key with valid Ed25519 signatures
    //    must be refused because sender is not a member (`bad_proof`).
    let a_enc = c.peer_public_info(&a).expect("A pub").current_ka.enc;
    let str_txt_hdr = RealEventHdr {
        kind: KIND_TEXT,
        sender: str_pk,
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
    };
    let str_txt_sig = sign_event(&str_sk, &r1_32, &str_txt_hdr, &empty_body_hash());
    let ev_cbor = CborVal::Array(vec![
        str_txt_hdr.to_cbor(),
        CborVal::Bool(true),
        CborVal::Bytes(empty_body_hash().to_vec()),
        CborVal::Bytes(str_txt_sig.to_vec()),
        CborVal::Array(vec![]),
    ]);
    let str_env = craft_real_sealed_envelope(
        &r1,
        &hex_encode(&str_pk),
        &a,
        FrameClass::Rel,
        &str_sk,
        &a_enc,
        "events",
        CborVal::Array(vec![CborVal::Array(vec![ev_cbor]), CborVal::Bool(false)]),
        [0x61u8; 32],
    );
    let before_bp2 = counters_of(&c, &a).bad_proof;
    let f_str = c.inject_raw_envelope(str_env);
    assert!(c.net_deliver(f_str, false).expect("del stranger text"));
    assert!(
        counters_of(&c, &a).bad_proof > before_bp2,
        "stranger text event must be rejected with bad_proof"
    );
    assert!(
        c.snap().expect("snap").peers[&a].shown.is_empty(),
        "stranger text must never be shown"
    );

    // 4. Forged bad event signature inside valid HPKE frame from real peer -> bad_event_sig!
    let mut bad_sig = str_txt_sig;
    if let Some(first) = bad_sig.first_mut() {
        *first ^= 0xff;
    }
    let bad_ev_cbor = CborVal::Array(vec![
        str_txt_hdr.to_cbor(),
        CborVal::Bool(true),
        CborVal::Bytes(empty_body_hash().to_vec()),
        CborVal::Bytes(bad_sig.to_vec()),
        CborVal::Array(vec![]),
    ]);
    let bad_ev_env = craft_real_sealed_envelope(
        &r1,
        &hex_encode(&str_pk),
        &a,
        FrameClass::Rel,
        &str_sk,
        &a_enc,
        "events",
        CborVal::Array(vec![CborVal::Array(vec![bad_ev_cbor]), CborVal::Bool(false)]),
        [0x62u8; 32],
    );
    let before_bes = counters_of(&c, &a).bad_event_sig;
    let f_bes = c.inject_raw_envelope(bad_ev_env);
    assert!(c.net_deliver(f_bes, false).expect("del bad event sig"));
    assert_eq!(
        counters_of(&c, &a).bad_event_sig,
        before_bes + 1,
        "corrupted event signature must bump bad_event_sig"
    );

    // 5. Invite C -> C joins -> C leaves -> A sends secret text & secret att -> C rejoins
    let inv1 = match c.invite(&r1, &a, &c_peer).expect("invite C") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded invite, got {other:?}"),
    };
    c.settle(4).expect("settle inv1");
    assert!(matches!(
        c.join(&r1, &c_peer, inv1).expect("join C"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle join1");
    assert!(matches!(
        c.leave(&r1, &c_peer).expect("leave C"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(4).expect("settle leave1");

    // 6. Second leave in same membership generation -> bad_proof on A!
    let before_sl_bp = counters_of(&c, &a).bad_proof;
    let _ = c.second_leave(&r1, &c_peer).expect("second leave");
    c.settle(3).expect("settle second leave");
    assert!(
        counters_of(&c, &a).bad_proof > before_sl_bp,
        "second leave in same generation must bump bad_proof on A"
    );

    // Send secret text + secret attachment while C is away
    let away_txt_id = match c
        .send(&r1, &a, "AWAY-HOSTILE-SECRET-TEXT", None)
        .expect("send away txt")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    let away_att_id = match c
        .send_attachment(
            &r1,
            &a,
            SendAttachmentArgs {
                text: "AWAY-HOSTILE-SECRET-ATT".into(),
                reply: None,
                data: vec![0x42u8; 128],
                chunk_size: 64,
                name: "away.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send away att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.settle(4).expect("settle while C away");

    // Re-invite C -> C rejoins
    let inv2 = match c.invite(&r1, &a, &c_peer).expect("reinvite C") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    c.settle(4).expect("settle inv2");
    assert!(matches!(
        c.join(&r1, &c_peer, inv2).expect("rejoin C"),
        CmdOutcome::Recorded { .. }
    ));
    c.settle(5).expect("settle rejoin");
    assert_eq!(
        c.snap().expect("snap").peers[&c_peer].roster.get(&c_peer),
        Some(&PeerStatus::J)
    );

    // 7a. Hostile holder A sends away body to C -> C strips body (`body_stripped` +1)!
    let before_bs = counters_of(&c, &c_peer).body_stripped;
    let fid_sab = c
        .send_away_body(&r1, &a, &c_peer, away_txt_id.clone())
        .expect("send_away_body")
        .expect("away body frame");
    assert!(c.net_deliver(fid_sab, false).expect("del away body"));
    assert_eq!(
        counters_of(&c, &c_peer).body_stripped,
        before_bs + 1,
        "hostile body sent for absence event must bump body_stripped on C"
    );
    assert!(
        !c.snap().expect("snap").peers[&c_peer]
            .shown
            .iter()
            .any(|e| e.text.contains("AWAY-HOSTILE-SECRET")),
        "stripped away body must never appear in C's shown"
    );

    // 7b. Hostile C requests away body (`need_body`) -> A refuses (`away_refused` +1)!
    c.advance_mono(None, 2_500).expect("advance mono");
    let before_ar = counters_of(&c, &a).away_refused;
    let _ = c
        .request_away_body(&r1, &c_peer, away_txt_id)
        .expect("request_away_body");
    c.settle(3).expect("settle away req");
    assert!(
        counters_of(&c, &a).away_refused > before_ar,
        "away need_body request must be refused and bump away_refused on A"
    );

    // 7c. Hostile A pushes away chunk to C -> C rejects!
    let _ = c.serve_away_chunk(&r1, &a, &c_peer, away_att_id.clone(), 0);
    c.settle(2).expect("settle away chunk");
    assert_eq!(
        c.att_fetch(&r1, &c_peer, away_att_id).expect("att fetch"),
        None,
        "C must never store or fetch an absence attachment"
    );

    // 8. Bad-key sealed attachment (`SendAttachmentBad`): Merkle matches, ChaCha20-Poly1305 fails ->
    //    `unreadable`, `att_unreadable` +1, stored chunks deleted, quota released back to pre-bad level.
    let used_before_bad = c
        .peer_host(&b)
        .expect("host B")
        .rooms
        .get(&r1)
        .expect("room r1 on B")
        .reader
        .att
        .get()
        .ok()
        .flatten()
        .unwrap_or_default()
        .used;
    let before_unr = counters_of(&c, &b).att_unreadable;
    let bad_att_id = match c
        .room_debug_cmd(
            &r1,
            &a,
            RoomDebugCmd::SendAttachmentBad {
                text: "corrupt-key-att".into(),
                reply: None,
                data: vec![0x7au8; 160],
                chunk_size: 80,
                name: "badkey.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("SendAttBad")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded SendAttBad, got {other:?}"),
    };
    c.pull_all().expect("pull");
    c.settle(5).expect("settle bad att");

    let snap = c.snap().expect("snap bad att");
    let b_att = snap.peers[&b]
        .shown
        .iter()
        .find(|e| e.id == bad_att_id)
        .and_then(|e| e.att.as_ref())
        .expect("bad att shown on B");
    assert_eq!(
        b_att.state,
        AttDisplayState::Unreadable,
        "bad-key attachment must transition to Unreadable on B"
    );
    assert_eq!(
        counters_of(&c, &b).att_unreadable,
        before_unr + 1,
        "bad-key attachment must bump att_unreadable on B"
    );
    // Verify all stored chunks for `bad_att_id` were deleted from B's store and quota was released.
    let b_store = c.peer_store(&r1, &b).expect("B store");
    let leftover_chunks = b_store.list_prefix(&format!("att/{}/{}/", bad_att_id.sender, bad_att_id.seq));
    assert!(
        leftover_chunks.is_empty(),
        "unreadable attachment must delete all stored chunks on B, found {leftover_chunks:?}"
    );
    let used_after_bad = c
        .peer_host(&b)
        .expect("host B")
        .rooms
        .get(&r1)
        .expect("room r1 on B")
        .reader
        .att
        .get()
        .ok()
        .flatten()
        .unwrap_or_default()
        .used;
    assert_eq!(
        used_after_bad, used_before_bad,
        "unreadable attachment must release quota back to pre-bad level (no permanent quota DoS)"
    );

    c.shutdown();
}

fn ensure(cond: bool, msg: impl Into<String>) -> Result<(), String> {
    if cond { Ok(()) } else { Err(msg.into()) }
}

fn ensure_eq<T: PartialEq + std::fmt::Debug>(got: &T, want: &T, msg: &str) -> Result<(), String> {
    if got == want {
        Ok(())
    } else {
        Err(format!("{msg}: got {got:?}, expected {want:?}"))
    }
}

/// Flipping `Introduction.ask` on the wire (either `false -> true` or `true -> false`) must
/// fail Ed25519 signature verification (`bad_frame_sig`), learn 0 keys, and emit 0 reply frames.
#[test]
fn test_tampered_introduction_ask_fails_signature_real_crypto() -> Result<(), String> {
    let c = encrypted_cluster(&["A", "B", "C"], &["A", "B"], 6201, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let c_peer = ids.get(2).cloned().ok_or("missing peer C")?;
    let r1 = c.main_room_id().to_string();

    let counters_of = |cluster: &SteppedCluster, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.counters.get(&r1).copied())
            .unwrap_or_default()
    };

    // Case 1: Real emitted Introduction (`ask = false`) triggered by an undecryptable frame from B -> A.
    // A answers with a real signed `Introduction(ask=false)` to B; relay flips `ask` -> `true`.
    let a_pub = c.peer_public_info(&a).ok_or("missing A pub")?;
    let b_before_bfs = counters_of(&c, &b).bad_frame_sig;
    let garbage_fid = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: b.clone(),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0x11, 0x22, 0x33, 0x44],
    });
    ensure(c.net_deliver(garbage_fid, false)?, "deliver garbage frame")?;

    let intro_fid = c
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.src == a
                && f.envelope.dst == b
                && f.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION)
        })
        .map(|f| f.fid)
        .ok_or("expected real signed Introduction from A to B after undecryptable frame")?;

    // Relay tampers with `ask` (`false -> true`) using `mutate_frame("flip-ask")`.
    ensure(c.mutate_frame(intro_fid, "flip-ask")?, "mutate flip-ask")?;
    let inflight_before = c.net_list().len();
    ensure(c.net_deliver(intro_fid, false)?, "deliver tampered intro")?;
    ensure_eq(
        &counters_of(&c, &b).bad_frame_sig,
        &b_before_bfs.saturating_add(1),
        "flipping ask false->true on real Introduction must fail signature with bad_frame_sig",
    )?;
    ensure_eq(
        &c.net_list().len(),
        &inflight_before.saturating_sub(1),
        "tampered Introduction(ask=true) must not trigger any reply frame from B",
    )?;

    // Case 2: Craft a fresh signed Introduction with `ask = true` from a new keypair and flip to `false`.
    let (s_sk, s_pk) = ed25519_keypair_from_seed([0x91u8; 32]);
    let (_s_esk, s_epk) = hpke_derive_keypair(&[0x92u8; 32]);
    let s_ka = RealKeyAnnounce::sign(&s_sk, s_pk, 0, s_epk);
    let mut tampered = RealIntroduction::sign(&s_sk, s_ka, true, Vec::new());
    tampered.ask = false; // flip true -> false without re-signing
    let c_before_bfs = counters_of(&c, &c_peer).bad_frame_sig;
    let fid2 = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: hex_encode(&s_pk),
        dst: c_peer.clone(),
        class: FrameClass::Rel,
        sealed_body: pack_introduction_payload(&tampered),
    });
    ensure(c.net_deliver(fid2, false)?, "deliver tampered intro 2")?;
    ensure_eq(
        &counters_of(&c, &c_peer).bad_frame_sig,
        &c_before_bfs.saturating_add(1),
        "flipping ask true->false on real Introduction must fail signature with bad_frame_sig",
    )?;
    let c_kn = c
        .peer_crypto_debug(&c_peer)
        .and_then(|d| d.kn.get(&r1).cloned())
        .unwrap_or_default();
    ensure(
        !c_kn.iter().any(|(p, _, _)| p == &hex_encode(&s_pk)),
        "tampered Introduction must never insert owner into kn",
    )?;
    let _ = a_pub;

    c.shutdown();
    Ok(())
}

/// `Introduction` send throttle (`INTRO_MIN`) and verification budget (`VERIFY_MAX`) are one
/// global client-wide state shared across all rooms, never per-room budgets.
#[test]
fn test_global_client_wide_introduction_send_and_verify_limits() -> Result<(), String> {
    let mut cfg = encrypted_cfg();
    cfg.verify_max = 2; // 2 cost-1 Introductions per 1000 ms across all rooms.
    cfg.intro_min_ms = 1_000;
    let mut c = encrypted_cluster(&["A", "B"], &["A", "B"], 6202, cfg);
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let r1 = c.main_room_id().to_string();
    let r2 = "22".repeat(32);
    c.open_room(r2.clone(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()])?;

    // Part 1: Global send throttle (`INTRO_MIN`):
    let count_intros_from_a = |cluster: &SteppedCluster| {
        cluster
            .net_list()
            .into_iter()
            .filter(|f| f.envelope.src == a && f.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION))
            .count()
    };
    let before_intros = count_intros_from_a(&c);
    let g1 = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r1.clone(),
        src: b.clone(),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0xaa, 0xbb, 0xcc, 0xdd],
    });
    ensure(c.net_deliver(g1, false)?, "deliver g1")?;
    ensure_eq(
        &count_intros_from_a(&c),
        &before_intros.saturating_add(1),
        "first undecryptable frame in r1 should trigger 1 Introduction from A",
    )?;

    let g2 = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r2.clone(),
        src: b.clone(),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0xaa, 0xbb, 0xcc, 0xde],
    });
    ensure(c.net_deliver(g2, false)?, "deliver g2")?;
    ensure_eq(
        &count_intros_from_a(&c),
        &before_intros.saturating_add(1),
        "second undecryptable frame in r2 within INTRO_MIN must share A's global send throttle",
    )?;

    // Advancing past INTRO_MIN lifts the global send throttle so r2 can now send an Introduction.
    c.advance_mono(None, 1_500)?;
    let g3 = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r2.clone(),
        src: b.clone(),
        dst: a.clone(),
        class: FrameClass::Rel,
        sealed_body: vec![FORM_SEALED, 0xaa, 0xbb, 0xcc, 0xdf],
    });
    ensure(c.net_deliver(g3, false)?, "deliver g3")?;
    ensure_eq(
        &count_intros_from_a(&c),
        &before_intros.saturating_add(2),
        "after advancing past INTRO_MIN, A should emit an Introduction in r2",
    )?;

    // Part 2: Global verification budget (`VERIFY_MAX = 2`):
    let (s_sk, s_pk) = ed25519_keypair_from_seed([0x61u8; 32]);
    let (_s_esk, s_epk) = hpke_derive_keypair(&[0x62u8; 32]);
    let s_ka = RealKeyAnnounce::sign(&s_sk, s_pk, 0, s_epk);
    let intro_wire = pack_introduction_payload(&RealIntroduction::sign(&s_sk, s_ka, false, Vec::new()));

    c.advance_mono(None, 2_000)?;
    for _ in 0..2 {
        let fid = c.inject_raw_envelope(Envelope {
            v: PROTOCOL_VERSION,
            room: r1.clone(),
            src: hex_encode(&s_pk),
            dst: b.clone(),
            class: FrameClass::Rel,
            sealed_body: intro_wire.clone(),
        });
        ensure(c.net_deliver(fid, false)?, "deliver intro in r1")?;
    }
    let r2_irl_before = c
        .peer_crypto_debug(&b)
        .and_then(|d| d.counters.get(&r2).map(|x| x.intro_rate_limited))
        .unwrap_or(0);
    let fid_r2 = c.inject_raw_envelope(Envelope {
        v: PROTOCOL_VERSION,
        room: r2.clone(),
        src: hex_encode(&s_pk),
        dst: b.clone(),
        class: FrameClass::Rel,
        sealed_body: intro_wire,
    });
    ensure(c.net_deliver(fid_r2, false)?, "deliver intro in r2")?;
    let r2_irl_after = c
        .peer_crypto_debug(&b)
        .and_then(|d| d.counters.get(&r2).map(|x| x.intro_rate_limited))
        .unwrap_or(0);
    ensure_eq(
        &r2_irl_after,
        &r2_irl_before.saturating_add(1),
        "exhausting VERIFY_MAX in r1 must rate-limit the next Introduction in r2 immediately",
    )?;

    c.shutdown();
    Ok(())
}

/// `CryptoConfig::default().key_announce_period_ms == 60_000` uses `TimerClass::Periodic`
/// (`Setup::every`), settles cleanly in stepped tests, emits periodic `KeyAnnounce` frames
/// every 60 s in virtual time, and survives `ModRestart`.
#[test]
fn test_periodic_key_announce_default_60s_stepped_virtual_time() -> Result<(), String> {
    ensure_eq(
        &chat_proto::CryptoConfig::default().key_announce_period_ms,
        &60_000,
        "CryptoConfig::default().key_announce_period_ms must be 60_000 ms",
    )?;
    let cfg = ClusterConfig::encrypted_default(false);
    ensure_eq(&cfg.key_announce_period_ms, &60_000, "real encrypted period")?;
    ensure_eq(
        &ClusterConfig::encrypted_default(true).key_announce_period_ms,
        &0,
        "symbolic encrypted period",
    )?;

    let c = encrypted_cluster(&["A", "B"], &["A", "B"], 6203, cfg);
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;

    // Initial settle must be quiescent except periodic timers (0 pending one-shots).
    let settled = c.step_all_quiescent()?;
    for (pid, outcome) in &settled {
        ensure(
            outcome.is_settled() && outcome.is_quiescent_except_periodic(),
            format!("peer {pid} must settle cleanly with TimerClass::Periodic: {outcome:?}"),
        )?;
    }

    let count_ka = |cluster: &SteppedCluster, src: &str, dst: &str| {
        cluster
            .sent_wire_frames()
            .into_iter()
            .filter(|f| {
                f.envelope.src == src
                    && f.envelope.dst == dst
                    && f.envelope.sealed_body.first().copied() == Some(FORM_KEYANNOUNCE)
            })
            .count()
    };

    // Advancing 59 s must not fire the 60 s periodic KeyAnnounce yet.
    let ka_ab_0 = count_ka(&c, &a, &b);
    let ka_ba_0 = count_ka(&c, &b, &a);
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(59))?;
    ensure_eq(&count_ka(&c, &a, &b), &ka_ab_0, "no KA before 60 s (A->B)")?;
    ensure_eq(&count_ka(&c, &b, &a), &ka_ba_0, "no KA before 60 s (B->A)")?;

    // Advancing 1 more second (reaching 60 s) fires periodic KeyAnnounce on both peers.
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(1))?;
    ensure_eq(
        &count_ka(&c, &a, &b),
        &ka_ab_0.saturating_add(1),
        "A must emit periodic KeyAnnounce at 60 s virtual time",
    )?;
    ensure_eq(
        &count_ka(&c, &b, &a),
        &ka_ba_0.saturating_add(1),
        "B must emit periodic KeyAnnounce at 60 s virtual time",
    )?;

    // Advancing another 60 s fires a second periodic KeyAnnounce automatically.
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(60))?;
    ensure_eq(
        &count_ka(&c, &a, &b),
        &ka_ab_0.saturating_add(2),
        "A must emit second periodic KeyAnnounce at 120 s virtual time",
    )?;
    ensure_eq(
        &count_ka(&c, &b, &a),
        &ka_ba_0.saturating_add(2),
        "B must emit second periodic KeyAnnounce at 120 s virtual time",
    )?;

    // ModRestart verification: crash peer A's `crypto` module in-place via an await hook,
    // allow Stroma's `ModRestart` to re-instantiate `crypto`, verify `restarts >= 1` and clean
    // periodic quiescence, then prove periodic `KeyAnnounce` re-arms and fires again
    // 60 s (and 120 s) after `crypto` restarts.
    let r1 = c.main_room_id().to_string();
    let restarts_before = c
        .peer_host(&a)
        .and_then(|h| h.crypto.as_ref())
        .map_or(0, |m| m.loaded.m.facts().restarts);
    let hit = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hit_cb = hit.clone();
    {
        let rt_a = c.peer_runtime(&a).ok_or("missing peer A runtime")?;
        rt_a.set_await_hook(move |pt: &funga_stroma::AwaitPoint| {
            if pt.target == "crypto" && !hit_cb.swap(true, std::sync::atomic::Ordering::SeqCst) {
                funga_stroma::CrashAction::Crash("periodic-ka-modrestart-test".to_string())
            } else {
                funga_stroma::CrashAction::Continue
            }
        });
    }
    let _ = c.send(&r1, &a, "trigger-crypto-modrestart", None);
    ensure(
        hit.load(std::sync::atomic::Ordering::SeqCst),
        "expected ModRestart crash hook on peer A crypto to fire",
    )?;
    if let Some(rt_a) = c.peer_runtime(&a) {
        rt_a.clear_await_hook();
    }
    // Advance 500 ms so Stroma's ModRestart (10 ms base backoff) re-instantiates `crypto`
    // and runs `CryptoBoot@1` -> `ensure_hydrated` (which re-mounts `PeriodicKeyAnnouncePlugin`).
    let _ = c.advance_all_clocks(std::time::Duration::from_millis(500))?;
    let settled_after = c.step_all_quiescent()?;
    for (pid, outcome) in &settled_after {
        ensure(
            outcome.is_settled() && outcome.is_quiescent_except_periodic(),
            format!("peer {pid} must settle cleanly after ModRestart: {outcome:?}"),
        )?;
    }
    let restarts_after = c
        .peer_host(&a)
        .and_then(|h| h.crypto.as_ref())
        .map_or(0, |m| m.loaded.m.facts().restarts);
    ensure(
        restarts_after >= restarts_before.saturating_add(1),
        format!(
            "expected peer A crypto ModRestart count to increment: before={restarts_before}, after={restarts_after}"
        ),
    )?;

    let ka_ab_post_restart = count_ka(&c, &a, &b);
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(59))?;
    ensure_eq(
        &count_ka(&c, &a, &b),
        &ka_ab_post_restart,
        "re-armed periodic KeyAnnounce on A must not fire prematurely before 60 s post-ModRestart",
    )?;
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(1))?;
    ensure_eq(
        &count_ka(&c, &a, &b),
        &ka_ab_post_restart.saturating_add(1),
        "A must emit re-armed periodic KeyAnnounce 60 s after crypto ModRestart",
    )?;
    let _ = c.advance_all_clocks(std::time::Duration::from_secs(60))?;
    ensure_eq(
        &count_ka(&c, &a, &b),
        &ka_ab_post_restart.saturating_add(2),
        "A must continue emitting periodic KeyAnnounce 120 s after crypto ModRestart",
    )?;

    c.shutdown();
    Ok(())
}

/// Peer-wide `enc_epoch`: rotating A's encryption key advances one peer-wide `enc_epoch`
/// observed across all existing rooms and any new room opened after rotation.
#[test]
fn test_peer_wide_enc_epoch_across_multiple_rooms() -> Result<(), String> {
    let mut c = encrypted_cluster(&["A", "B"], &["A", "B"], 6204, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let r1 = c.main_room_id().to_string();
    let r2 = "33".repeat(32);
    c.open_room(r2.clone(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()])?;

    // Rotate A's key once -> peer-wide epoch becomes 1 across both r1 and r2.
    let ep1 = c.rotate_key(&a, false)?;
    ensure_eq(&ep1, &1, "ep1")?;
    c.settle(4)?;

    let a_pub = c.peer_public_info(&a).ok_or("missing A public_info")?;
    ensure_eq(&a_pub.enc_epoch, &1, "a_pub enc_epoch")?;

    let b_dbg = c.peer_crypto_debug(&b).ok_or("missing B crypto debug")?;
    let b_kn_r1 = b_dbg
        .kn
        .get(&r1)
        .and_then(|v| v.iter().find(|(p, _, _)| p == &a).map(|(_, e, enc)| (*e, *enc)));
    let b_kn_r2 = b_dbg
        .kn
        .get(&r2)
        .and_then(|v| v.iter().find(|(p, _, _)| p == &a).map(|(_, e, enc)| (*e, *enc)));
    ensure_eq(
        &b_kn_r1,
        &Some((1, a_pub.enc_pk)),
        "B kn[r1][A] must match peer-wide epoch 1",
    )?;
    ensure_eq(
        &b_kn_r2,
        &Some((1, a_pub.enc_pk)),
        "B kn[r2][A] must match peer-wide epoch 1",
    )?;

    // Open a third room r3 after rotation; A still uses its shared peer-wide epoch 1.
    let r3 = "44".repeat(32);
    c.open_room(r3.clone(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()])?;
    c.advance_mono(None, 2_000)?;
    let _ = c.send(&r3, &b, "hello-r3-post-rotate", None)?;
    c.settle(6)?;
    let _ = c.send(&r3, &a, "reply-r3-post-rotate", None)?;
    c.settle(6)?;

    // Verify B upgraded kn[r3][A] to A's shared peer-wide epoch 1 and both messages converged!
    let b_dbg_after = c.peer_crypto_debug(&b).ok_or("missing B crypto debug after r3")?;
    let b_kn_r3 = b_dbg_after
        .kn
        .get(&r3)
        .and_then(|v| v.iter().find(|(p, _, _)| p == &a).map(|(_, e, enc)| (*e, *enc)));
    ensure_eq(
        &b_kn_r3,
        &Some((1, a_pub.enc_pk)),
        "B kn[r3][A] in room opened after rotation must converge to A's shared peer-wide epoch 1",
    )?;
    let snap = c.snap()?;
    let r3_snap = snap.rooms.get(&r3).ok_or("missing r3 in snap")?;
    let a_r3 = r3_snap.peers.get(&a).ok_or("missing A in r3")?;
    let b_r3 = r3_snap.peers.get(&b).ok_or("missing B in r3")?;
    ensure(
        a_r3.shown.iter().any(|e| e.text == "hello-r3-post-rotate"),
        "A r3 missing hello-r3-post-rotate",
    )?;
    ensure(
        b_r3.shown.iter().any(|e| e.text == "reply-r3-post-rotate"),
        "B r3 missing reply-r3-post-rotate",
    )?;

    c.shutdown();
    Ok(())
}

/// Mirror of `chat-crypto`'s `PersistedIdentity` (`chatcrypto/Identity@1`) used to inspect real
/// secret key bytes in the stranger-Introduction secrecy test.
#[derive(Debug, Clone, Default, PartialEq, Eq, funga_stroma::State)]
#[state(name = "chatcrypto/Identity@1", key = ())]
struct TestCryptoIdentity {
    peer_id: chat_proto::PeerId,
    sign_sk: [u8; 32],
    sign_pk: [u8; 32],
    enc_epoch: u64,
    enc_sk: [u8; 32],
    enc_pk: [u8; 32],
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

/// Toward a disconnected peer (or when the sender itself is disconnected), catch-up looks up
/// nothing, leaves `no_key` and `intro_last` unchanged, and emits zero frames.
#[test]
fn test_disconnected_catchup_counts_nothing_and_sends_no_intro() -> Result<(), String> {
    let mut c = encrypted_cluster(&["A", "B", "C"], &["A", "B"], 9091, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let c_peer = ids.get(2).cloned().ok_or("missing peer C")?;
    let r1 = c.main_room_id().to_string();

    // Drain initial boot wire_log without running settle (which sends catch-up adverts to connected C).
    let _ = c.snap()?;

    let no_key_of = |cluster: &SteppedCluster, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.counters.get(&r1).map(|cs| cs.no_key))
            .unwrap_or(0)
    };
    let intro_last_of = |cluster: &SteppedCluster, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.intro_last.get(&r1).copied())
            .unwrap_or(-1_000_000)
    };

    // Case 1: Disconnect C; Catchup A->C.
    c.disconnect(&c_peer, None)?;
    let _ = c.snap()?;
    let _ = c.catchup(&r1, &a, &c_peer)?;
    let snap1 = c.snap()?;
    ensure_eq(
        &no_key_of(&c, &a),
        &0,
        "Disconnect C; Catchup A->C must not increment no_key",
    )?;
    ensure_eq(
        &intro_last_of(&c, &a),
        &-1_000_000,
        "Disconnect C; Catchup A->C must not stamp intro_last",
    )?;
    ensure(
        snap1.wire_log.is_empty(),
        format!(
            "Disconnect C; Catchup A->C must emit 0 frames (wire_log={})",
            snap1.wire_log.len()
        ),
    )?;

    // Case 2: Reconnect C, disconnect sender A; Catchup A->C must likewise emit nothing / count nothing.
    c.reconnect(&c_peer, None)?;
    c.disconnect(&a, None)?;
    let no_key_before_case2 = no_key_of(&c, &a);
    let intro_last_before_case2 = intro_last_of(&c, &a);
    let _ = c.snap()?;
    let _ = c.catchup(&r1, &a, &c_peer)?;
    let snap2 = c.snap()?;
    ensure_eq(
        &no_key_of(&c, &a),
        &no_key_before_case2,
        "Disconnect A; Catchup A->C must not increment no_key",
    )?;
    ensure_eq(
        &intro_last_of(&c, &a),
        &intro_last_before_case2,
        "Disconnect A; Catchup A->C must not stamp intro_last",
    )?;
    ensure(
        snap2.wire_log.is_empty(),
        format!(
            "Disconnect A; Catchup A->C must emit 0 frames (wire_log={})",
            snap2.wire_log.len()
        ),
    )?;

    c.shutdown();
    Ok(())
}

/// Connected stranger Introduction secrecy and `INTRO_MIN` rate limiting:
/// (a) When a connected non-member (stranger) receives an `Introduction` from a member via
///     `Catchup` (both a founder with an empty proof chain and an invited member with a non-empty
///     membership proof chain), the decoded `Introduction` frame carries only the sender's public
///     keys (`KeyAnnounce`) and membership proof chain — no secret key bytes (`sign_sk`/`enc_sk`),
///     no room text/messages, and no attachment plaintext or `key_ref` (`ak`) — and after delivery
///     the stranger's shown history remains empty with zero room content.
/// (b) Repeated `Catchup` attempts toward connected strangers stay strictly inside the global
///     `INTRO_MIN` rate limit (verified by counting actual `Introduction` wire frames during a
///     burst within `INTRO_MIN` and after advancing the monotonic clock past `INTRO_MIN`).
#[test]
fn test_connected_stranger_introduction_no_secrets_and_intro_min() -> Result<(), String> {
    let mut cfg = encrypted_cfg();
    cfg.intro_min_ms = 1_000;
    let c = encrypted_cluster(&["A", "B", "C", "D"], &["A"], 9092, cfg);
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let c_stranger = ids.get(2).cloned().ok_or("missing stranger C")?;
    let d_stranger = ids.get(3).cloned().ok_or("missing stranger D")?;
    let r1 = c.main_room_id().to_string();

    // Admit B via A (so B has a non-empty founder-rooted membership proof chain) while leaving C
    // and D as connected non-member strangers unknown to both A and B.
    let inv_id = match c.invite(&r1, &a, &b)? {
        CmdOutcome::Recorded { id, .. } => id,
        other => return Err(format!("invite A->B failed: {other:?}")),
    };
    c.settle(3)?;
    let _ = c.join(&r1, &b, inv_id)?;
    c.settle(4)?;

    // Send real secret room content + a real sealed attachment before introducing strangers.
    let secret_text = "TOP-SECRET-ROOM-TEXT-9918273";
    let att_caption = "a caption that only members may read";
    let secret_att_bytes = b"PRIVATE-ATTACHMENT-BYTES-XYZ-777".repeat(4);
    let secret_att_name = "secret-doc.bin";
    let _ = c.send(&r1, &a, secret_text, None)?;
    let att_ev_id = match c.send_attachment(
        &r1,
        &a,
        SendAttachmentArgs {
            text: att_caption.to_string(),
            reply: None,
            data: secret_att_bytes.clone(),
            chunk_size: 64,
            name: secret_att_name.to_string(),
            mime: "application/octet-stream".to_string(),
        },
    )? {
        CmdOutcome::Recorded { id, .. } => id,
        other => return Err(format!("send_attachment failed: {other:?}")),
    };
    c.settle(4)?;

    // Extract A's and B's actual secret keys (`sign_sk`, `enc_sk`) from their crypto stores and
    // the real attachment `key_ref` (`ak`) from A's room store so we can prove byte-level absence.
    let read_identity = |peer: &str| -> Result<TestCryptoIdentity, String> {
        let st = c
            .peer_crypto_store(peer)
            .ok_or_else(|| format!("missing crypto store for {peer}"))?;
        let raw = st
            .get("id")
            .ok_or_else(|| format!("missing crypto identity record for {peer}"))?;
        funga_trametes::decode_versioned::<TestCryptoIdentity>("id", &raw)
            .map_err(|e| format!("decode crypto identity for {peer}: {e}"))
    };
    let a_id = read_identity(&a)?;
    let b_id = read_identity(&b)?;

    let a_room_store = c.peer_store(&r1, &a).ok_or("missing A room store")?;
    let att_log_key = format!("log/{}/{:020}", att_ev_id.sender, att_ev_id.seq);
    let att_log_raw = a_room_store
        .get(&att_log_key)
        .ok_or("missing attachment event in A room store")?;
    let att_entry: chat_proto::PersistedLogEntry = funga_trametes::decode_versioned(&att_log_key, &att_log_raw)
        .map_err(|e| format!("decode att log entry: {e}"))?;
    let att_ev = att_entry.into_event();
    let att_key_ref_hex = att_ev
        .body
        .as_ref()
        .and_then(|b| b.attachment.as_ref())
        .map(|d| d.key_ref.clone())
        .filter(|s| !s.is_empty())
        .ok_or("missing real attachment key_ref (ak) in A room store")?;
    let att_key_ref = hex_decode_32(&att_key_ref_hex).map_err(str::to_string)?;

    // Drain prior wire_log and ensure monotonic clock is cleanly past any prior INTRO_MIN window.
    c.advance_mono(None, 2_000)?;
    let _ = c.snap()?;

    // (a) Trigger Catchup from founder A -> connected stranger C and from invited member B -> C.
    let _ = c.catchup(&r1, &a, &c_stranger)?;
    let _ = c.catchup(&r1, &b, &c_stranger)?;

    let frames_to_c: Vec<Envelope> = c
        .net_list()
        .into_iter()
        .filter(|f| f.envelope.dst == c_stranger && (f.envelope.src == a || f.envelope.src == b))
        .map(|f| f.envelope)
        .collect();
    ensure_eq(
        &frames_to_c.len(),
        &2,
        "expected exactly 1 Introduction from founder A and 1 from invited member B to stranger C",
    )?;

    let att_prefix = secret_att_bytes.get(..32).unwrap_or(&secret_att_bytes);
    for env in &frames_to_c {
        let raw = &env.sealed_body;
        ensure_eq(
            &raw.first().copied(),
            &Some(FORM_INTRODUCTION),
            "only unsealed Introduction (0x02) may be emitted toward an unknown connected peer",
        )?;
        let cbor_tail = raw.get(1..).ok_or("empty introduction body")?;
        let val =
            chat_crypto_core::cbor::decode_cbor(cbor_tail).map_err(|e| format!("decode Introduction CBOR: {e:?}"))?;
        let intro = RealIntroduction::from_cbor(&val).map_err(|e| format!("parse RealIntroduction: {e:?}"))?;
        ensure_eq(
            &pack_introduction_payload(&intro),
            raw,
            "Introduction wire bytes must round-trip strictly to [ka, ask, proof, sig] with zero extra fields",
        )?;
        ensure(intro.verify_sig(), "Introduction signature must verify")?;
        ensure_eq(
            &hex_encode(&intro.ka.owner),
            &env.src,
            "Introduction ka.owner must match envelope src",
        )?;
        if env.src == a {
            ensure(
                intro.proof.is_empty(),
                "founder A Introduction must have empty proof chain",
            )?;
        } else {
            ensure(
                !intro.proof.is_empty(),
                "invited member B Introduction must carry its membership proof chain",
            )?;
            for link in &intro.proof {
                ensure(
                    link.hdr.kind == KIND_INVITE || link.hdr.kind == KIND_JOIN,
                    format!(
                        "Introduction proof may only carry invite/join headers, found kind={}",
                        link.hdr.kind
                    ),
                )?;
                ensure(
                    link.hdr.kind != KIND_TEXT,
                    "Introduction proof must never carry text events",
                )?;
            }
        }
        let forbidden: &[(&str, &[u8])] = &[
            ("A.sign_sk", &a_id.sign_sk),
            ("A.enc_sk", &a_id.enc_sk),
            ("B.sign_sk", &b_id.sign_sk),
            ("B.enc_sk", &b_id.enc_sk),
            ("attachment key_ref (ak)", &att_key_ref),
            ("attachment key_ref hex", att_key_ref_hex.as_bytes()),
            ("room secret text", secret_text.as_bytes()),
            ("attachment caption", att_caption.as_bytes()),
            ("attachment plaintext", att_prefix),
            ("attachment filename", secret_att_name.as_bytes()),
        ];
        for &(label, needle) in forbidden {
            ensure(
                !contains_subslice(raw, needle),
                format!("Introduction wire frame leaked `{label}`!"),
            )?;
        }
    }

    // Deliver the Introduction frames to stranger C and settle: C must receive zero room content
    // and its shown history must remain empty.
    c.settle(3)?;
    let snap_after_intro = c.snap()?;
    let c_snap = snap_after_intro
        .peers
        .get(&c_stranger)
        .ok_or("missing stranger C snap")?;
    ensure(
        c_snap.shown.is_empty(),
        format!(
            "stranger C shown history must remain empty after Introduction, got {:?}",
            c_snap.shown
        ),
    )?;
    let c_att_count = c
        .peer_host(&c_stranger)
        .and_then(|h| h.rooms.get(&r1))
        .and_then(|rm| rm.reader.att.get().ok().flatten())
        .map_or(0, |v| v.statuses.len());
    let c_delivered_count = c
        .peer_host(&c_stranger)
        .and_then(|h| h.rooms.get(&r1).map(|rm| h.rt.family_len(rm.reader.delivered)))
        .unwrap_or(0);
    ensure_eq(
        &c_delivered_count,
        &0,
        "stranger C Delivered@1 family must remain empty (0 entries) after Introduction",
    )?;
    ensure(
        c_snap.debug.stored_bodies.is_empty() && c_att_count == 0,
        format!(
            "stranger C must hold 0 room bodies and 0 attachments (bodies={}, atts={c_att_count})",
            c_snap.debug.stored_bodies.len(),
        ),
    )?;
    ensure_eq(
        &c_snap.roster.get(&c_stranger).copied(),
        &Some(PeerStatus::N),
        "stranger C must remain non-member (N)",
    )?;

    // (b) Global `INTRO_MIN` (1_000 ms) rate limit across repeated Catchup bursts toward connected
    //     strangers C and D: count actual `Introduction` wire frames emitted by A, including exact
    //     boundary checks at `t0 + 999 ms` (suppressed) and `t0 + 1_000 ms` (allowed).
    c.advance_mono(None, 2_000)?;
    let _ = c.snap()?;

    let a_no_key_before = c
        .peer_crypto_debug(&a)
        .and_then(|d| d.counters.get(&r1).map(|cs| cs.no_key))
        .unwrap_or(0);

    // Burst 1: 6 Catchup attempts (A->C / A->D alternating) at t0, t0+100, ..., t0+500 (< 1_000 ms).
    let burst1_targets = [
        &c_stranger,
        &d_stranger,
        &c_stranger,
        &d_stranger,
        &c_stranger,
        &d_stranger,
    ];
    for (i, tgt) in burst1_targets.iter().enumerate() {
        if i > 0 {
            c.advance_mono(None, 100)?;
        }
        let _ = c.catchup(&r1, &a, tgt)?;
    }
    let snap_b1 = c.snap()?;
    let b1_intros = snap_b1
        .wire_log
        .iter()
        .filter(|f| f.envelope.src == a && f.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION))
        .count();
    let a_no_key_after_b1 = c
        .peer_crypto_debug(&a)
        .and_then(|d| d.counters.get(&r1).map(|cs| cs.no_key))
        .unwrap_or(0);
    ensure_eq(
        &b1_intros,
        &1,
        "Burst 1 (6 Catchups within 500ms < INTRO_MIN=1000ms) must emit strictly 1 Introduction wire frame",
    )?;
    ensure_eq(
        &a_no_key_after_b1,
        &a_no_key_before.saturating_add(6),
        "each of the 6 Catchups toward unknown connected strangers must count no_key",
    )?;

    // Exact INTRO_MIN boundary check 1: advance +499 ms to `t0 + 999 ms` (1 ms before limit expires);
    // must still be suppressed (0 Introduction frames emitted).
    c.advance_mono(None, 499)?;
    let _ = c.catchup(&r1, &a, &d_stranger)?;
    let snap_999 = c.snap()?;
    let intros_at_999 = snap_999
        .wire_log
        .iter()
        .filter(|f| f.envelope.src == a && f.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION))
        .count();
    ensure_eq(
        &intros_at_999,
        &0,
        "Catchup at exact boundary t0 + 999 ms (< INTRO_MIN=1000 ms) must emit 0 Introduction frames",
    )?;

    // Exact INTRO_MIN boundary check 2: advance +1 ms to `t0 + 1_000 ms` (exact INTRO_MIN);
    // must emit strictly 1 Introduction wire frame, and 2 more attempts within 200 ms emit 0 more.
    c.advance_mono(None, 1)?;
    for (i, tgt) in [&d_stranger, &c_stranger, &d_stranger].iter().enumerate() {
        if i > 0 {
            c.advance_mono(None, 100)?;
        }
        let _ = c.catchup(&r1, &a, tgt)?;
    }
    let snap_b2 = c.snap()?;
    let b2_intros = snap_b2
        .wire_log
        .iter()
        .filter(|f| f.envelope.src == a && f.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION))
        .count();
    ensure_eq(
        &b2_intros,
        &1,
        "Burst 2 starting at exact boundary t0 + 1000 ms must emit strictly 1 additional Introduction wire frame",
    )?;

    c.shutdown();
    Ok(())
}

/// If streaming hydration hits a corrupt `log/` entry at cold boot after decoding earlier pages
/// into `Delivered@1`, `latch_corrupt` must clear `Delivered@1`, `Shown@1`, `max_lam`, and
/// `max_text_seq` so the corrupt room exposes zero delivered rows and zero `stored_bodies`.
#[test]
fn test_corrupt_last_log_key_at_cold_boot_clears_delivered_and_stored_bodies() -> Result<(), String> {
    let mut cfg = encrypted_cfg();
    cfg.halt_on_corrupt = false;
    let mut c = encrypted_cluster(&["A", "B"], &["A", "B"], 6209, cfg);
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let r1 = c.main_room_id().to_string();

    for i in 1..=4 {
        let out = c.room_cmd(
            &r1,
            &a,
            chat_proto::RoomCmd::Send {
                text: format!("corrupt-check-msg-{i}"),
                reply: None,
            },
        )?;
        ensure(
            matches!(out, CmdOutcome::Recorded { .. }),
            format!("A send #{i} must record, got {out:?}"),
        )?;
    }
    c.settle(3)?;

    let before_snap = c.snap()?;
    let b_before = before_snap.peers.get(&b).ok_or("missing B snap before")?;
    ensure_eq(&b_before.shown.len(), &4, "B must show all 4 texts before corruption")?;
    ensure_eq(
        &b_before.debug.stored_bodies.len(),
        &4,
        "B must have 4 stored_bodies before corruption",
    )?;

    // Corrupt B's lexicographically last `log/` key so earlier rows decode into `Delivered@1`
    // before hydration hits the corrupt record.
    let b_store = c.peer_store(&r1, &b).ok_or("missing B store")?;
    let log_keys = b_store.list_prefix("log/");
    ensure(log_keys.len() >= 4, "expected >= 4 persisted log/ keys on B")?;
    let last_key = log_keys.last().cloned().ok_or("missing last log/ key on B")?;
    b_store.put_raw_untracked(&last_key, vec![0xff, 0x00, 0xde, 0xad]);

    c.crash_restart(&b)?;

    let after_snap = c.snap()?;
    let b_after = after_snap.peers.get(&b).ok_or("missing B snap after")?;
    ensure(
        b_after.debug.store_corrupt.is_some(),
        "B must latch store_corrupt after cold boot hits corrupt last log/ key",
    )?;
    ensure_eq(
        &b_after.shown.len(),
        &0,
        "B shown must be empty after corrupt cold boot",
    )?;
    let b_delivered_len = c
        .peer_host(&b)
        .and_then(|h| h.rooms.get(&r1).map(|rm| h.rt.family_len(rm.reader.delivered)))
        .unwrap_or(usize::MAX);
    ensure_eq(
        &b_delivered_len,
        &0,
        "B Delivered@1 family must be empty (0 rows) after corrupt cold boot",
    )?;
    ensure_eq(
        &b_after.debug.stored_bodies.len(),
        &0,
        "B debug.stored_bodies must be empty after corrupt cold boot",
    )?;
    ensure_eq(
        &b_after.debug.display.len(),
        &0,
        "B debug.display must be empty after corrupt cold boot",
    )?;

    c.shutdown();
    Ok(())
}

/// When a stripped-while-held away text is evicted by `MAX_HELD_BYTES` (`512 KiB`) and later
/// re-arrives header-only and drains, `body_stripped` must remain `0` (eviction clears the
/// held `stripped_away` flag).
#[test]
fn test_evicted_stripped_held_away_event_causes_zero_spurious_body_stripped() -> Result<(), String> {
    let mut c = encrypted_cluster(&["A", "B", "C"], &["A", "B", "C"], 6210, encrypted_cfg());
    let ids = c.peer_ids().to_vec();
    let a = ids.first().cloned().ok_or("missing peer A")?;
    let b = ids.get(1).cloned().ok_or("missing peer B")?;
    let c_peer = ids.get(2).cloned().ok_or("missing peer C")?;
    let r1 = c.main_room_id().to_string();

    let body_stripped_of = |cluster: &SteppedCluster, peer: &str| {
        cluster
            .peer_crypto_debug(peer)
            .and_then(|d| d.counters.get(&r1).map(|cs| cs.body_stripped))
            .unwrap_or(0)
    };

    // 1. C leaves (`gen 1` -> `L`), and A and B learn C's leave.
    ensure(
        matches!(
            c.room_cmd(&r1, &c_peer, chat_proto::RoomCmd::Leave)?,
            CmdOutcome::Recorded { .. }
        ),
        "C leave must record",
    )?;
    c.settle(2)?;

    // 2. While C is away, disconnect C so A's 12 away texts stay off C's log (`vc[A] == 0` at C).
    c.disconnect(&c_peer, Some(&r1))?;
    let mut away_ids = Vec::new();
    for i in 1..=12 {
        let out = c.room_cmd(
            &r1,
            &a,
            chat_proto::RoomCmd::Send {
                text: format!("evict-away-secret-{i}"),
                reply: None,
            },
        )?;
        let CmdOutcome::Recorded { id, .. } = out else {
            return Err(format!("A away send #{i} must record, got {out:?}"));
        };
        away_ids.push(id);
    }
    let victim_id = away_ids.last().cloned().ok_or("missing victim away id")?;
    ensure_eq(&victim_id.seq, &12, "victim away event must be (A, 12)")?;

    // 3. A invites C back (`gen 2`, seq 13); deliver only the invite to C (leaving `(A, 1..=12)`
    //    undelivered so `vc[A] == 0` at C), then C joins (`gen 2`).
    c.reconnect(&c_peer, Some(&r1))?;
    // Drop any queued frames from reconnect so no Advert delivers `(A, 1..=12)`.
    for f in c.net_list() {
        let _ = c.net_drop(f.fid);
    }
    let inv_id = match c.room_cmd(&r1, &a, chat_proto::RoomCmd::Invite { tgt: c_peer.clone() })? {
        CmdOutcome::Recorded { id, .. } => id,
        other => return Err(format!("A invite C must record, got {other:?}")),
    };
    // Deliver A's invite frame to both C and B (so B admits C's rejoin too) and drop others.
    for f in c.net_list() {
        if f.envelope.src == a && (f.envelope.dst == c_peer || f.envelope.dst == b) {
            let _ = c.net_deliver(f.fid, false)?;
        } else {
            let _ = c.net_drop(f.fid);
        }
    }
    ensure(
        matches!(
            c.room_cmd(&r1, &c_peer, chat_proto::RoomCmd::Join { inv: inv_id })?,
            CmdOutcome::Recorded { .. }
        ),
        "C rejoin must record",
    )?;
    // Deliver C's join to A and B, dropping adverts/catchup frames so `(A, 1..=12)` stay off C.
    for f in c.net_list() {
        if f.envelope.src == c_peer && (f.envelope.dst == a || f.envelope.dst == b) {
            let _ = c.net_deliver(f.fid, false)?;
        } else {
            let _ = c.net_drop(f.fid);
        }
    }
    // Drain any queued adverts from reconnect/join without delivering them.
    for f in c.net_list() {
        let _ = c.net_drop(f.fid);
    }
    let b_sees_c = c.snap()?.peers.get(&b).and_then(|p| p.roster.get(&c_peer).copied());
    ensure_eq(
        &b_sees_c,
        &Some(PeerStatus::J),
        "B must see C as joined (J) before sending 60 KiB non-away texts",
    )?;

    // 4. SendAwayBody A -> C for `(A, 12)` while `(A, 1..=11)` are missing (`vc[A] == 0` at C):
    //    C strips the away body before holding and holds `(A, 12)` with `stripped_away = true`.
    let away_fid = c
        .send_away_body(&r1, &a, &c_peer, victim_id.clone())?
        .ok_or("expected SendAwayBody fid")?;
    ensure(c.net_deliver(away_fid, false)?, "deliver SendAwayBody (A, 12)")?;
    ensure_eq(
        &body_stripped_of(&c, &c_peer),
        &0,
        "body_stripped must still be 0 while (A, 12) is held out-of-order",
    )?;
    let held_after_away = c.snap()?.peers.get(&c_peer).map_or(0, |p| p.debug.held_count);
    ensure_eq(
        &held_after_away,
        &1,
        "C must hold (A, 12) out-of-order after SendAwayBody",
    )?;

    // 5. Force `MAX_HELD_BYTES` (512 KiB) eviction of `(A, 12)` (gap = 12) using 9 non-away 60 KiB
    //    texts from B (`(B, 2..=10)`, max gap = 10 < 12) while withholding `(B, 1)` so `vc[B] == 0`.
    let _ = c.room_cmd(
        &r1,
        &b,
        chat_proto::RoomCmd::Send {
            text: "evict-gap-head".to_string(),
            reply: None,
        },
    )?;
    // Drop `(B, 1)` live frame to C so `vc[B]` remains 0 at C.
    for f in c.net_list() {
        let _ = c.net_drop(f.fid);
    }
    let big_body = "x".repeat(60_000);
    for _ in 2..=10 {
        let out = c.room_cmd(
            &r1,
            &b,
            chat_proto::RoomCmd::Send {
                text: big_body.clone(),
                reply: None,
            },
        )?;
        ensure(
            matches!(out, CmdOutcome::Recorded { .. }),
            format!("B 60 KiB send must record, got {out:?}"),
        )?;
        for f in c.net_list() {
            if f.envelope.src == b && f.envelope.dst == c_peer {
                let _ = c.net_deliver(f.fid, false)?;
            } else {
                let _ = c.net_drop(f.fid);
            }
        }
    }
    let held_after_evict = c.snap()?.peers.get(&c_peer).map_or(0, |p| p.debug.held_count);
    ensure(
        held_after_evict >= 8,
        format!("expected >= 8 held 60 KiB frames on C after hitting 512 KiB bound, got {held_after_evict}"),
    )?;

    // 6. Deliver `(A, 1..=11)` header-only first and verify `(A, 12)` did not drain from `st.held`
    //    (proving `evict_held_to_bound` actually evicted `(A, 12)`).
    for id in away_ids.iter().take(11) {
        let fid = c
            .send_header_only(&r1, &a, &c_peer, id.clone())?
            .ok_or("expected SendHeaderOnly fid for 1..=11")?;
        ensure(c.net_deliver(fid, false)?, "deliver header-only away event 1..=11")?;
    }
    let mid_snap = c.snap()?;
    let c_mid = mid_snap.peers.get(&c_peer).ok_or("missing C mid snap")?;
    ensure(
        !c_mid.debug.held_header_only.iter().any(|row| row.id == victim_id),
        "non-vacuity: (A, 12) must have been evicted from st.held before re-sending it header-only",
    )?;

    // 7. Re-deliver `(A, 12)` header-only (`SendHeaderOnly`): because `(A, 12)` was evicted
    //    (clearing `stripped_away`), draining the header-only arrival leaves `body_stripped == 0`.
    let victim_hdr_fid = c
        .send_header_only(&r1, &a, &c_peer, victim_id.clone())?
        .ok_or("expected SendHeaderOnly fid for (A, 12)")?;
    ensure(c.net_deliver(victim_hdr_fid, false)?, "deliver header-only (A, 12)")?;
    let final_snap = c.snap()?;
    let c_final = final_snap.peers.get(&c_peer).ok_or("missing C final snap")?;
    ensure(
        c_final
            .debug
            .held_header_only
            .iter()
            .any(|row| row.id == victim_id && row.own_absence),
        "re-arrived header-only (A, 12) must deliver into C's own-absence held_header_only",
    )?;
    ensure_eq(
        &body_stripped_of(&c, &c_peer),
        &0,
        "evicted stripped-while-held away event re-arriving header-only must not spuriously bump body_stripped",
    )?;

    c.shutdown();
    Ok(())
}

/// Unreadable persisted state in `chat-crypto` (`id` and `sc`) must halt the module via
/// `funga-trametes`'s versioned-decode halt path and never overwrite the stored bytes.
#[test]
fn test_corrupt_crypto_store_halts_without_overwriting() -> Result<(), String> {
    use chat_harness::{
        CryptoMountOpts, PeerHost, RoomMemStore, load_crypto_wasm_bytes, load_room_wasm_bytes, shared_stepped_engine,
        stage_cached,
    };
    use chat_proto::{CryptoCmd, CryptoConfig, NetSendOutcome};
    use funga_stroma::Runtime;
    use funga_stroma_host::module::ModStatus;

    let room_wasm = load_room_wasm_bytes()?;
    let crypto_wasm = load_crypto_wasm_bytes()?;
    let eng = shared_stepped_engine()?;
    let staged_room = stage_cached(&eng, &room_wasm)?;
    let staged_crypto = stage_cached(&eng, &crypto_wasm)?;

    let boot_crypto = |store: &RoomMemStore, seed: u64, is_restart: bool| -> Result<(PeerHost, ModStatus), String> {
        let rt = Runtime::stepped(seed);
        let mut peer = PeerHost::new(rt, eng.clone(), staged_room.clone(), Some(seed))?;
        peer.mount_crypto(CryptoMountOpts {
            staged_crypto: staged_crypto.clone(),
            config: CryptoConfig {
                is_restart,
                halt_on_corrupt: true,
                ..CryptoConfig::default()
            },
            store: store.clone(),
            sink: Arc::new(|_| NetSendOutcome::Accepted),
            rel_cap: Arc::new(|_, _| true),
            bulk_cap: Arc::new(|_, _| true),
        })?;
        let _ = peer.rt.run_until_settled(5_000);
        if let Some(mc) = peer.crypto.as_ref() {
            let _ = peer.rt.block_on(mc.reader.cmd.ask(CryptoCmd::SyncReady));
            let _ = peer.rt.run_until_settled(5_000);
        }
        let status = peer
            .crypto
            .as_ref()
            .map(|mc| peer.host.status(&mc.loaded.m))
            .ok_or_else(|| "missing crypto module".to_string())?;
        Ok((peer, status))
    };

    // Case 1: Corrupt identity key `"id"` halts `"crypto"` and leaves bytes untouched.
    let store = RoomMemStore::new();
    let (peer0, status0) = boot_crypto(&store, 7701, false)?;
    ensure_eq(&status0, &ModStatus::Running, "initial crypto boot must run")?;
    let valid_id = store.peek("id").ok_or("expected persisted crypto identity")?;
    peer0.shutdown();

    let bad_id = b"CORRUPT-CRYPTO-ID".to_vec();
    store.put_raw_untracked("id", bad_id.clone());
    let (peer1, status1) = boot_crypto(&store, 7702, true)?;
    ensure(
        matches!(status1, ModStatus::Failed(ref why) if why.contains("can't be read") && why.contains("`id`")),
        format!("corrupt crypto `id` must halt as Failed naming `id`, got {status1:?}"),
    )?;
    ensure_eq(
        &store.peek("id"),
        &Some(bad_id),
        "corrupt crypto `id` bytes must not be overwritten",
    )?;
    peer1.shutdown();

    // Case 2: Valid `"id"` with corrupt `"sc"` (`sealed_count`) also halts without overwriting.
    let store2 = RoomMemStore::new();
    store2.put_raw_untracked("id", valid_id);
    let bad_sc = b"CORRUPT-SEALED-COUNT".to_vec();
    store2.put_raw_untracked("sc", bad_sc.clone());
    let (peer2, status2) = boot_crypto(&store2, 7703, true)?;
    ensure(
        matches!(status2, ModStatus::Failed(ref why) if why.contains("can't be read") && why.contains("`sc`")),
        format!("corrupt crypto `sc` must halt as Failed naming `sc`, got {status2:?}"),
    )?;
    ensure_eq(
        &store2.peek("sc"),
        &Some(bad_sc),
        "corrupt crypto `sc` bytes must not be overwritten",
    )?;
    peer2.shutdown();
    Ok(())
}

/// `chat-recorder` interposes room-to-crypto calls via `LoadOpts::bind_import` without rebuilding
/// either module, and binding a mismatched shape (`recorder/WrongRoomSend@1`) is refused at load.
#[test]
fn test_recorder_interposition_and_wrong_shape_rejection() -> Result<(), String> {
    use chat_harness::{
        CryptoMountOpts, PeerHost, RoomMemStore, load_crypto_wasm_bytes, load_recorder_wasm_bytes,
        load_room_wasm_bytes, shared_stepped_engine, stage_cached,
    };
    use chat_proto::{
        CmdOutcome, CryptoCmd, CryptoCmdOutcome, CryptoConfig, NetLinkState, NetSendOutcome, PeerId, RoomCmd,
        RoomConfig,
    };
    use funga_stroma::{Codec, Key, Kind, Plugin, Read, Runtime, Setup, SetupError, State, To};
    use funga_stroma_host::manager::Arrangement;
    use funga_stroma_host::module::{LoadOpts, ModStatus};
    use funga_stroma_host::perm::Dir;
    use funga_trametes::{Delete, Get, List, Put, Scan};

    #[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
    struct RecordedSendEntry {
        dst: PeerId,
        body_tag: String,
        payload_bytes: u64,
        stamp_advert_ctr: bool,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
    struct RecordedBridgeEntry {
        op_tag: String,
        payload_bytes: u64,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "Transcript@1", key = ())]
    struct RecorderTranscript {
        send_calls: u64,
        bridge_calls: u64,
        sends: Vec<RecordedSendEntry>,
        bridges: Vec<RecordedBridgeEntry>,
    }

    struct InterposeHarness {
        cfg: RoomConfig,
        link: NetLinkState,
    }

    #[derive(Clone)]
    struct InterposeFace {
        cmd: To<RoomCmd>,
        transcript: Read<RecorderTranscript>,
    }

    impl Plugin for InterposeHarness {
        type Face = InterposeFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let inst = "room-main";
            let cfg_slot = s.state_with::<RoomConfig>(inst, self.cfg);
            let link_slot = s.state_with::<NetLinkState>(inst, self.link);
            s.export(RoomConfig::NAME, cfg_slot);
            s.export(NetLinkState::NAME, link_slot);
            Ok(InterposeFace {
                cmd: s.import_message_from::<RoomCmd>(inst, ()),
                transcript: s.import_state_from::<RecorderTranscript>("recorder", ()),
            })
        }
    }

    let room_wasm = load_room_wasm_bytes()?;
    let crypto_wasm = load_crypto_wasm_bytes()?;
    let recorder_wasm = load_recorder_wasm_bytes()?;
    let eng = shared_stepped_engine()?;
    let staged_room = stage_cached(&eng, &room_wasm)?;
    let staged_crypto = stage_cached(&eng, &crypto_wasm)?;
    let staged_recorder = stage_cached(&eng, &recorder_wasm)?;

    let rt = Runtime::stepped(7711);
    let mut peer = PeerHost::new(rt, eng, staged_room.clone(), Some(7711))?;
    let crypto_store = RoomMemStore::new();
    peer.mount_crypto(CryptoMountOpts {
        staged_crypto,
        config: CryptoConfig::default(),
        store: crypto_store,
        sink: Arc::new(|_| NetSendOutcome::Accepted),
        rel_cap: Arc::new(|_, _| true),
        bulk_cap: Arc::new(|_, _| true),
    })?;
    let _ = peer.rt.run_until_settled(5_000);

    let (self_id, self_ka) = {
        let mc = peer.crypto.as_ref().ok_or("missing crypto")?;
        let out = peer
            .rt
            .block_on(mc.reader.cmd.ask(CryptoCmd::SyncReady))
            .map_err(|e| format!("block_on SyncReady: {e}"))?
            .map_err(|e| format!("SyncReady rpc: {e}"))?;
        match out {
            CryptoCmdOutcome::Identity { peer_id, ka } => (peer_id, ka),
            other => return Err(format!("unexpected SyncReady outcome: {other:?}")),
        }
    };

    let (b_sk, b_pk) = ed25519_keypair_from_seed([0x22; 32]);
    let (_, b_enc) = hpke_derive_keypair(&[0x23; 32]);
    let b_ka_real = RealKeyAnnounce::sign(&b_sk, b_pk, 0, b_enc);
    let b_ka = chat_proto::KeyAnnounce {
        owner: hex_encode(&b_ka_real.owner),
        epoch: b_ka_real.epoch,
        enc: b_ka_real.enc,
        sig: b_ka_real.sig.to_vec(),
    };
    let room_id = hex_encode(&[0x33; 32]);
    let inst = "room-main".to_string();

    {
        let mc = peer.crypto.as_ref().ok_or("missing crypto")?;
        let reg = peer
            .rt
            .block_on(mc.reader.cmd.ask(CryptoCmd::RegisterRoom {
                room_id: room_id.clone(),
                inst: inst.clone(),
                founders: vec![self_ka, b_ka.clone()],
                peers: vec![self_id.clone(), b_ka.owner.clone()],
            }))
            .map_err(|e| format!("block_on RegisterRoom: {e}"))?
            .map_err(|e| format!("RegisterRoom rpc: {e}"))?;
        ensure_eq(&reg, &CryptoCmdOutcome::Ok, "RegisterRoom must succeed")?;
        let upd = peer
            .rt
            .block_on(mc.reader.cmd.ask(CryptoCmd::UpdateLink {
                room_id: room_id.clone(),
                connected: true,
            }))
            .map_err(|e| format!("block_on UpdateLink: {e}"))?
            .map_err(|e| format!("UpdateLink rpc: {e}"))?;
        ensure_eq(&upd, &CryptoCmdOutcome::Ok, "UpdateLink must succeed")?;
        let _ = peer.rt.run_until_settled(5_000);
    }

    let g = peer.host.grants();
    g.grant_key_typed("recorder", "crypto/RoomSend@1", &inst, Dir::Call, None, "test");
    g.grant_key_typed("recorder", "crypto/RoomBridge@1", &inst, Dir::Call, None, "test");
    g.grant("recorder", "core/Log@1", Dir::Service, None, "test");

    let arr = Arrangement::for_runtime(&peer.rt);
    let loaded_rec = peer.host.load_staged(
        &staged_recorder,
        &arr,
        LoadOpts {
            name: Some("recorder".into()),
            ..Default::default()
        },
    )?;
    let _ = peer.rt.run_until_settled(5_000);
    ensure_eq(
        &peer.host.status(&loaded_rec.m),
        &ModStatus::Running,
        "recorder module must run",
    )?;

    // Mount room store and host config/link slots for `"room-main"`.
    let room_store = RoomMemStore::new();
    let cfg = RoomConfig {
        room_id: room_id.clone(),
        peer_id: self_id.clone(),
        genesis: vec![self_id.clone(), b_ka.owner.clone()],
        peers: vec![self_id, b_ka.owner],
        encrypted_mode: true,
        extended_features: false,
        ..RoomConfig::default()
    };
    let (_h, iface) = peer
        .rt
        .add(
            InterposeHarness {
                cfg,
                link: NetLinkState {
                    connected: true,
                    epoch: 1,
                },
            },
            "interpose-harness",
        )
        .map_err(|e| format!("add InterposeHarness: {e}"))?;

    // (a) Binding to mismatched shape `recorder/WrongRoomSend@1` must be refused at load.
    let bad_opts = LoadOpts {
        name: Some(inst.clone()),
        ..Default::default()
    }
    .bind_import("crypto/RoomSend@1", "recorder/WrongRoomSend@1");
    let bad_err = peer
        .host
        .load_staged(&staged_room, &arr, bad_opts)
        .err()
        .ok_or("mismatched WrongRoomSend@1 bind_import must be refused")?;
    ensure(
        bad_err.to_lowercase().contains("fingerprint") || bad_err.contains("ShapeFingerprintMismatch"),
        format!("expected shape fingerprint mismatch error, got: {bad_err}"),
    )?;

    // (b) Interpose `recorder` between `room-main` and `crypto` for RoomSend@1 and RoomBridge@1.
    let main_key = Key::from("main");
    let g = peer.host.grants();
    g.grant_key_typed(&inst, Put::NAME, &main_key, Dir::Call, None, "test");
    g.grant_key_typed(&inst, Get::NAME, &main_key, Dir::Call, None, "test");
    g.grant_key_typed(&inst, Delete::NAME, &main_key, Dir::Call, None, "test");
    g.grant_key_typed(&inst, List::NAME, &main_key, Dir::Call, None, "test");
    g.grant_key_typed(&inst, Scan::NAME, &main_key, Dir::Call, None, "test");
    g.grant_key_typed(&inst, "recorder/RoomSend@1", &inst, Dir::Call, None, "test");
    g.grant_key_typed(&inst, "recorder/RoomBridge@1", &inst, Dir::Call, None, "test");
    g.grant_key_typed(&inst, "crypto/RoomCheckRelCap@1", &inst, Dir::Call, None, "test");
    g.grant_key_typed(&inst, "crypto/RoomCheckBulkCap@1", &inst, Dir::Call, None, "test");
    g.grant_key_typed(&inst, "crypto/PlainIn@1", &inst, Dir::Subscribe, None, "test");
    g.grant_key_typed(&inst, NetLinkState::NAME, &inst, Dir::Read, None, "test");
    g.grant_key_typed(&inst, RoomConfig::NAME, &inst, Dir::Read, None, "test");
    g.grant(&inst, "core/Now@1", Dir::Service, None, "test");
    g.grant(&inst, "core/Log@1", Dir::Service, None, "test");
    peer.register_room_store(&inst, room_store);

    let good_opts = LoadOpts {
        name: Some(inst),
        ..Default::default()
    }
    .bind_import("crypto/RoomSend@1", "recorder/RoomSend@1")
    .bind_import("crypto/RoomBridge@1", "recorder/RoomBridge@1");
    let loaded_room = peer.host.load_staged(&staged_room, &arr, good_opts)?;
    let _ = peer.rt.run_until_settled(5_000);
    ensure_eq(
        &peer.host.status(&loaded_room.m),
        &ModStatus::Running,
        "interposed room-main must run",
    )?;

    let _ = peer
        .rt
        .block_on(iface.cmd.ask(RoomCmd::SyncReady))
        .map_err(|e| format!("block_on room SyncReady: {e}"))?
        .map_err(|e| format!("room SyncReady rpc: {e}"))?;
    let _ = peer.rt.run_until_settled(5_000);

    let out = peer
        .rt
        .block_on(iface.cmd.ask(RoomCmd::Send {
            text: "recorded-interposition-message".into(),
            reply: None,
        }))
        .map_err(|e| format!("block_on Send: {e}"))?
        .map_err(|e| format!("Send rpc: {e}"))?;
    let _ = peer.rt.run_until_settled(5_000);
    ensure(
        matches!(out, CmdOutcome::Recorded { .. }),
        format!("interposed send must record, got {out:?}"),
    )?;

    let transcript = iface.transcript.get().ok().flatten().unwrap_or_default();
    ensure(
        transcript.bridge_calls > 0 && transcript.bridges.iter().any(|b| b.op_tag == "SignOwnEvent"),
        format!("recorder must observe RoomBridge SignOwnEvent calls, got {transcript:?}"),
    )?;
    ensure(
        transcript.send_calls > 0 && transcript.sends.iter().any(|s| s.body_tag == "Events"),
        format!("recorder must observe RoomSend Events calls, got {transcript:?}"),
    )?;

    peer.shutdown();
    Ok(())
}
