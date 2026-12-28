//! Extended room verification suite: attachments, presence, clocks, multi-room isolation,
//! await-point crash injection, and per-entry linear persistence.

use chat_harness::{
    ClientOptions, ClusterConfig, InjectChunkArgs, InjectClaimArgs, RoomMemStore, SendAttachmentArgs, SteppedCluster,
    assemble_client, load_room_wasm_bytes, load_snoop_wasm_bytes, sweep_seeds,
};
use chat_proto::{
    AttDisplayState, AttRefuseReason, CmdOutcome, EventId, FrameBody, NetLinkState, NetSendOutcome, PeerStatus,
    PresenceState, RefuseCode, RoomCmd, RoomConfig, chunk_entry_key,
};
use funga_stroma::{
    AwaitPoint, CrashAction, CrashRestartMode, Key, Plugin, Read, Runtime, Setup, SetupError, State,
    crash_sweep_await_points,
};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

fn wasm() -> Arc<Vec<u8>> {
    static ROOM_WASM: OnceLock<Arc<Vec<u8>>> = OnceLock::new();
    ROOM_WASM
        .get_or_init(|| Arc::new(load_room_wasm_bytes().expect("chat_room.wasm must be built before running tests")))
        .clone()
}

fn extended_cluster(peers: &[&str], genesis: &[&str], seed: u64, cfg: ClusterConfig) -> SteppedCluster {
    SteppedCluster::with_config(
        wasm(),
        peers.iter().map(|s| (*s).to_string()).collect(),
        genesis.iter().map(|s| (*s).to_string()).collect(),
        seed,
        cfg,
        None,
        None,
    )
    .expect("init extended cluster")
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

/// Await-point crash injection (`rt.set_await_hook`) mid-send and mid-attachment transfer:
/// verifies no lost chunks, no torn state, no sequence reuse, and clean recovery.
#[test]
fn test_await_point_crash_injection_mid_send_and_mid_transfer() {
    let cfg = ClusterConfig {
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    };
    let mut cluster = extended_cluster(&["A", "B"], &["A", "B"], 501, cfg);

    // Record baseline message before crash injection.
    let m1 = cluster.send("main", "A", "before-crash", None).expect("send m1");
    assert!(matches!(m1, CmdOutcome::Recorded { .. }));
    cluster.settle(2).expect("settle m1");

    // Part A: Inject a crash at an await point on A during Send.
    let fired = Arc::new(AtomicBool::new(false));
    let seen_points = Arc::new(AtomicUsize::new(0));
    {
        let f_clone = fired.clone();
        let s_clone = seen_points.clone();
        let rt_a = cluster.peer_runtime("A").expect("rt A");
        rt_a.set_await_hook(move |_ap: &AwaitPoint| {
            let idx = s_clone.fetch_add(1, Ordering::SeqCst);
            if idx == 1 && !f_clone.swap(true, Ordering::SeqCst) {
                CrashAction::Crash("injected-mid-send-await".into())
            } else {
                CrashAction::Continue
            }
        });
    }
    // Attempt send while await-point hook triggers crash on A.
    let _ = cluster.send("main", "A", "mid-crash-send", None);
    let hit_count = seen_points.load(Ordering::SeqCst);
    assert!(
        hit_count >= 1,
        "await hook must observe real guest await points (saw {hit_count})"
    );
    if let Some(rt_a) = cluster.peer_runtime("A") {
        rt_a.clear_await_hook();
    }

    // Crash-restart A cleanly from persisted per-entry store and verify clean recovery and no seq reuse.
    cluster.crash_restart("A").expect("crash restart A");
    cluster.settle(2).expect("settle after A crash");
    let after_a = cluster
        .send("main", "A", "after-crash-send", None)
        .expect("send after crash");
    let after_id = match after_a {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded after A crash recovery, got {other:?}"),
    };
    assert!(after_id.seq >= 2, "next_seq must never regress after await-point crash");
    cluster.settle(2).expect("settle post-A-crash");
    let snap_a = cluster.snap().expect("snap A");
    assert_eq!(snap_a.peers["A"].shown.len(), snap_a.peers["B"].shown.len());

    // Part B: Inject a crash at an await point on B mid-attachment transfer.
    let payload: Vec<u8> = (0u32..1024).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "binary".into(),
                reply: None,
                data: payload.clone(),
                chunk_size: 64,
                name: "bin.dat".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded attachment, got {other:?}"),
    };
    cluster.pull_all().expect("pull 0");

    // Deliver the text event, have-checks, Have, and first 4 chunks so B persists 4 verified chunks.
    let mut delivered_chunks = 0usize;
    while delivered_chunks < 4 {
        let frames = cluster.net_list();
        let Some(f) = frames.first() else { break };
        let is_chunk = matches!(f.envelope.unpack_body(), Ok(FrameBody::Chunk { .. }));
        let _ = cluster.net_deliver(f.fid, false).expect("deliver");
        cluster.pull_all().expect("pull");
        if is_chunk {
            delivered_chunks += 1;
        }
    }
    let before_crash_k = cluster.snap().expect("snap mid").peers["B"]
        .shown
        .iter()
        .find(|e| e.id == att_id)
        .and_then(|e| e.att.as_ref())
        .map_or(0, |a| a.k);
    assert!(
        before_crash_k >= 4,
        "B must hold at least 4 verified chunks before await-point crash (got {before_crash_k})"
    );

    // Arm await-point crash hook on B and deliver the next Chunk frame.
    let b_fired = Arc::new(AtomicBool::new(false));
    {
        let bf = b_fired.clone();
        let rt_b = cluster.peer_runtime("B").expect("rt B");
        rt_b.set_await_hook(move |_ap: &AwaitPoint| {
            if !bf.swap(true, Ordering::SeqCst) {
                CrashAction::Crash("injected-mid-chunk-await".into())
            } else {
                CrashAction::Continue
            }
        });
    }
    if let Some(next_chunk) = cluster
        .net_list()
        .into_iter()
        .find(|f| f.envelope.dst == "B" && matches!(f.envelope.unpack_body(), Ok(FrameBody::Chunk { .. })))
    {
        let _ = cluster.net_deliver(next_chunk.fid, false);
    }
    if let Some(rt_b) = cluster.peer_runtime("B") {
        rt_b.clear_await_hook();
    }

    // Restart B: verified chunk count k must never decrease and download must finish cleanly.
    cluster.crash_restart("B").expect("crash restart B");
    let after_restart_k = cluster.snap().expect("snap post-restart").peers["B"]
        .shown
        .iter()
        .find(|e| e.id == att_id)
        .and_then(|e| e.att.as_ref())
        .map_or(0, |a| a.k);
    assert!(
        after_restart_k >= before_crash_k,
        "crash at await point lost chunks: before={before_crash_k}, after={after_restart_k}"
    );

    // Re-pull and settle: B finishes downloading remaining chunks and matches payload byte-for-byte.
    cluster.pull_all().expect("pull after restart");
    cluster.settle(3).expect("settle recovery");
    let fetched = cluster
        .att_fetch("main", "B", att_id.clone())
        .expect("fetch")
        .expect("attachment must complete after await-point crash recovery");
    assert_eq!(fetched, payload);
    cluster.shutdown();
}

/// Holder leave mid-transfer and partial stateless holders completing via stored Merkle proofs.
#[test]
fn test_holder_leave_mid_transfer_and_partial_holder_handoff() {
    let cfg = ClusterConfig {
        w: 8,
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    };
    let cluster = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 502, cfg);

    // 8 chunks x 64 B = 512 B (fits inside W = 8 so both B and C receive all 8 chunks in flight).
    let payload: Vec<u8> = (0u32..512).map(|i| ((i * 17 + 3) & 0xFF) as u8).collect();
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "handoff".into(),
                reply: None,
                data: payload.clone(),
                chunk_size: 64,
                name: "handoff.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded, got {other:?}"),
    };

    // Deliver text event, have-checks, Have, and ChunkReqs; split Chunk deliveries so B only gets 0..4
    // and C only gets 4..8, dropping the opposite halves.
    for _ in 0..80 {
        let frames = cluster.net_list();
        if frames.is_empty() {
            break;
        }
        for f in frames {
            match f.envelope.unpack_body() {
                Ok(FrameBody::Chunk { i, .. }) => {
                    if (f.envelope.dst == "B" && i < 4) || (f.envelope.dst == "C" && i >= 4) {
                        let _ = cluster.net_deliver(f.fid, false).expect("deliver half");
                    } else {
                        cluster.net_drop(f.fid).expect("drop opposite half");
                    }
                }
                _ => {
                    let _ = cluster.net_deliver(f.fid, false).expect("deliver ctrl");
                }
            }
        }
        cluster.pull_all().expect("pull");
        let snap = cluster.snap().expect("snap");
        let b_have: Vec<u32> = snap.peers["B"]
            .debug
            .have
            .iter()
            .find(|(id, _)| id == &att_id)
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        let c_have: Vec<u32> = snap.peers["C"]
            .debug
            .have
            .iter()
            .find(|(id, _)| id == &att_id)
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        if b_have == vec![0, 1, 2, 3] && c_have == vec![4, 5, 6, 7] {
            break;
        }
    }

    // Confirm strictly disjoint partial holdings before original sender A leaves.
    let mid = cluster.snap().expect("mid snap");
    let b_have = mid.peers["B"]
        .debug
        .have
        .iter()
        .find(|(id, _)| id == &att_id)
        .map(|(_, v)| v.clone())
        .unwrap_or_default();
    let c_have = mid.peers["C"]
        .debug
        .have
        .iter()
        .find(|(id, _)| id == &att_id)
        .map(|(_, v)| v.clone())
        .unwrap_or_default();
    assert_eq!(b_have, vec![0, 1, 2, 3], "B must hold lower half only before A leaves");
    assert_eq!(c_have, vec![4, 5, 6, 7], "C must hold upper half only before A leaves");

    // Original sender A leaves while neither B nor C has all 8 chunks alone.
    let _ = cluster.leave("main", "A").expect("A leaves");
    cluster.pull_all().expect("pull after A leave");
    cluster.settle(3).expect("settle");
    cluster.advance_mono(None, 200_000).expect("advance past timeout");
    cluster.pull_all().expect("pull after timeout");
    cluster.settle(3).expect("settle final");

    // Both B and C complete 8/8 byte-exact by exchanging verified chunks with proofs.
    assert_eq!(
        cluster.att_fetch("main", "B", att_id.clone()).expect("fetch B"),
        Some(payload.clone())
    );
    assert_eq!(cluster.att_fetch("main", "C", att_id).expect("fetch C"), Some(payload));
    cluster.shutdown();
}

/// Relay restart mid-transfer clears outstanding requests and queried holders before adverts.
#[test]
fn test_relay_restart_mid_transfer_recovery() {
    let cfg = ClusterConfig {
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    };
    let mut cluster = extended_cluster(&["A", "B"], &["A", "B"], 503, cfg);
    let payload: Vec<u8> = (0u32..512).map(|i| (i & 0xFF) as u8).collect();
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "relay-restart".into(),
                reply: None,
                data: payload.clone(),
                chunk_size: 64,
                name: "rr.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded, got {other:?}"),
    };
    // Deliver Events frame to B so B queries holders and requests chunks.
    for f in cluster.net_list() {
        let _ = cluster.net_deliver(f.fid, false).expect("deliver");
    }
    cluster.pull_all().expect("pull");
    assert!(!cluster.net_list().is_empty());

    // Restart relay while ChunkReq/Chunk frames are in flight.
    cluster.relay_restart().expect("relay restart");
    let snap_mid = cluster.snap().expect("snap mid");
    assert!(
        snap_mid.peers["B"].debug.outstanding.is_empty(),
        "relay_restart must clear outstanding requests before adverts"
    );

    cluster.pull_all().expect("pull post relay restart");
    cluster.settle(3).expect("settle");
    assert_eq!(cluster.att_fetch("main", "B", att_id).expect("fetch B"), Some(payload));
    cluster.shutdown();
}

/// All 6 bad-chunk corruption modes, unsolicited chunk rejection, and persistence across restart.
#[test]
fn test_all_6_bad_chunk_modes_and_unsolicited_chunks() {
    let cfg = ClusterConfig {
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    };
    let mut cluster = extended_cluster(&["A", "B"], &["A", "B"], 504, cfg);
    let payload: Vec<u8> = (0u32..512).map(|i| ((i * 13 + 5) & 0xFF) as u8).collect();
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "corrupt-test".into(),
                reply: None,
                data: payload.clone(),
                chunk_size: 64,
                name: "bad.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded, got {other:?}"),
    };

    // Deliver text event to B so B requests chunks 0..7.
    for f in cluster.net_list() {
        let _ = cluster.net_deliver(f.fid, false).expect("deliver");
    }
    cluster.pull_all().expect("pull");
    // Deliver B's ChunkReq frames to A so A emits Chunk 0..7.
    for f in cluster.net_list() {
        if f.envelope.dst == "A" {
            let _ = cluster.net_deliver(f.fid, false).expect("deliver to A");
        }
    }

    let chunk_fids: Vec<u64> = cluster
        .net_list()
        .into_iter()
        .filter(|f| f.envelope.dst == "B" && matches!(f.envelope.unpack_body(), Ok(FrameBody::Chunk { .. })))
        .map(|f| f.fid)
        .collect();
    assert!(chunk_fids.len() >= 6, "need at least 6 chunks in flight");

    // Corrupt 6 in-flight chunks with all 6 distinct modes.
    let modes = ["flip", "truncate", "extend", "index", "past_end", "proof"];
    for (mode, &fid) in modes.iter().zip(chunk_fids.iter()) {
        cluster.inject_bad_chunk(fid, mode).expect("corrupt chunk");
        let _ = cluster.net_deliver(fid, false).expect("deliver bad");
    }

    // Also inject an unsolicited chunk from A (chunk index 999 not requested).
    let unsol_fid = cluster
        .inject_chunk(InjectChunkArgs {
            room: "main".into(),
            src: "A".into(),
            dst: "B".into(),
            att: att_id.clone(),
            i: 999,
            data: vec![0x42; 64],
            proof: Vec::new(),
        })
        .expect("inject unsolicited")
        .expect("fid");
    let _ = cluster.net_deliver(unsol_fid, false).expect("deliver unsol");

    let snap1 = cluster.snap().expect("snap1");
    let bad_from_a = snap1.peers["B"].bad_chunks.get("A").copied().unwrap_or(0);
    assert!(
        bad_from_a >= 5,
        "flip/truncate/extend/index/proof must increment bad_chunks[A] (got {bad_from_a})"
    );
    assert!(
        snap1.peers["B"].unsolicited >= 2,
        "past_end and unsolicited chunk must increment unsolicited (got {})",
        snap1.peers["B"].unsolicited
    );
    let held_k = snap1.peers["B"]
        .shown
        .iter()
        .find(|e| e.id == att_id)
        .and_then(|e| e.att.as_ref())
        .map_or(99, |a| a.k);
    assert_eq!(held_k, 0, "no corrupted or unsolicited chunks may be stored");

    // Crash-restart B: bad_chunks persists while unsolicited resets to 0.
    cluster.crash_restart("B").expect("restart B");
    let snap2 = cluster.snap().expect("snap2");
    assert_eq!(
        snap2.peers["B"].bad_chunks.get("A").copied().unwrap_or(0),
        bad_from_a,
        "bad_chunks must survive crash-restart"
    );
    assert_eq!(
        snap2.peers["B"].unsolicited, 0,
        "unsolicited is volatile and resets to 0 on restart"
    );

    // Clean retry downloads all 8 chunks byte-exact.
    cluster.pull_all().expect("pull");
    cluster.settle(3).expect("settle");
    assert_eq!(cluster.att_fetch("main", "B", att_id).expect("fetch B"), Some(payload));
    cluster.shutdown();
}

/// Monotonic vs wall clock backward jump, persisted `inc`, heartbeat keeping typing active,
/// and text delivery clearing typing.
#[test]
fn test_presence_clocks_backward_jump_and_typing_rules() {
    // Case A: Monotonic clock ignores wall-clock backward jump completely.
    let mono_cluster = extended_cluster(&["A", "B"], &["A", "B"], 505, ClusterConfig::extended_default());
    let _ = mono_cluster.set_typing("main", "A", true).expect("typing on");
    mono_cluster.settle(1).expect("deliver typing");
    assert_eq!(mono_cluster.snap().expect("s").peers["B"].typing, vec!["A"]);
    assert_eq!(
        mono_cluster.snap().expect("s").peers["B"].present.get("A"),
        Some(&PresenceState::Online)
    );

    // Routine online/away heartbeat keeps typing active.
    let _ = mono_cluster
        .set_presence("main", "A", PresenceState::Away)
        .expect("away heartbeat");
    mono_cluster.settle(1).expect("deliver away");
    let s_hb = mono_cluster.snap().expect("s_hb");
    assert_eq!(s_hb.peers["B"].present.get("A"), Some(&PresenceState::Away));
    assert_eq!(
        s_hb.peers["B"].typing,
        vec!["A"],
        "routine online/away heartbeat must keep typing active"
    );

    // Backward wall-clock jump on a monotonic host changes nothing.
    mono_cluster.clock_jump_wall("B", -30_000).expect("wall jump");
    mono_cluster.sweep_peer("B").expect("sweep");
    assert_eq!(
        mono_cluster.snap().expect("s").peers["B"].present.get("A"),
        Some(&PresenceState::Away)
    );

    // Sending a text with seq >= mark clears typing on delivery.
    let _ = mono_cluster.send("main", "A", "done typing", None).expect("send");
    mono_cluster.settle(1).expect("deliver text");
    assert!(mono_cluster.snap().expect("s").peers["B"].typing.is_empty());
    mono_cluster.shutdown();

    // Case B: Wall-clock host fails closed on backward clock jump, and `inc` persists across restart.
    let mut wall_cfg = ClusterConfig::extended_default();
    wall_cfg.granted_clock_wall = true;
    let mut wall_cluster = extended_cluster(&["A", "B"], &["A", "B"], 506, wall_cfg);
    let _ = wall_cluster
        .set_presence("main", "A", PresenceState::Online)
        .expect("online");
    wall_cluster.settle(1).expect("deliver");
    assert_eq!(
        wall_cluster.snap().expect("s").peers["B"].present.get("A"),
        Some(&PresenceState::Online)
    );

    // Backward jump without a clock read immediately hides presence.
    wall_cluster.clock_jump_wall("B", -10_000).expect("wall jump back");
    assert!(
        wall_cluster.snap().expect("s").peers["B"].present.is_empty(),
        "wall jump with no clock read must hide presence"
    );
    // Clock read (sweep) sees `now < lastRead` and clears heard and typing fail-closed.
    wall_cluster.sweep_peer("B").expect("sweep");
    assert!(wall_cluster.snap().expect("s").peers["B"].present.is_empty());

    // Restarting A increments `inc` from 1 to 2 and persists it.
    assert_eq!(wall_cluster.snap().expect("s").peers["A"].debug.inc, 1);
    wall_cluster.crash_restart("A").expect("restart A");
    assert_eq!(wall_cluster.snap().expect("s").peers["A"].debug.inc, 2);
    wall_cluster.shutdown();
}

/// 100 GiB hostile claim, malformed claim, quota override vs non-overridable size limit, and storage full.
#[test]
fn test_100gib_hostile_claim_storage_full_and_quota_override() {
    let mut cfg = ClusterConfig::extended_default();
    cfg.att_limit = 4096;
    cfg.room_quota = 300;
    cfg.chunk_min = 16;
    let cluster = extended_cluster(&["A", "B"], &["A", "B"], 507, cfg);

    let mem_before = cluster.snap().expect("s0").peers["B"].charged_bytes;
    // Rogue member injects a 100 GiB hostile claim.
    let claim_id = match cluster
        .inject_att_claim(
            "main",
            "A",
            InjectClaimArgs {
                text: "100gib".into(),
                size: 107_374_182_400,
                chunk_size: 65_536,
                n_chunks: 1_638_400,
                root: [0u8; 32],
            },
        )
        .expect("inject claim")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded claim, got {other:?}"),
    };
    cluster.settle(2).expect("settle claim");

    let snap_b = cluster.snap().expect("s1").peers["B"].clone();
    let att_state = snap_b
        .shown
        .iter()
        .find(|e| e.id == claim_id)
        .and_then(|e| e.att.as_ref())
        .expect("claim shown");
    assert_eq!(att_state.state, AttDisplayState::Refused);
    assert_eq!(att_state.reason, Some(AttRefuseReason::TooLarge));
    assert_eq!(att_state.k, 0);
    let mem_delta = snap_b.charged_bytes.saturating_sub(mem_before);
    assert!(
        mem_delta < 16_384,
        "100 GiB hostile claim must not allocate proportional memory (delta={mem_delta} B >= 16 KiB)"
    );

    // Explicit user `request_attachment` must not override `too_large`.
    let req_res = cluster
        .request_attachment("main", "B", claim_id)
        .expect("req too_large");
    assert_eq!(req_res, Some(AttDisplayState::Refused));

    // Quota refusal -> explicit user override -> storage-full clean failure.
    // Raise A's quota so A can send a 512-byte file while B still has quota = 300.
    cluster.att_quota_set("main", "A", 10_000).expect("A quota");
    let data = vec![0x5Au8; 512];
    let q_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "over-b-quota".into(),
                reply: None,
                data: data.clone(),
                chunk_size: 64,
                name: "q.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send over-quota")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded, got {other:?}"),
    };
    cluster.settle(2).expect("settle");
    let b_q = cluster.snap().expect("sq").peers["B"]
        .shown
        .iter()
        .find(|e| e.id == q_id)
        .and_then(|e| e.att.as_ref())
        .cloned()
        .expect("q shown");
    assert_eq!(b_q.state, AttDisplayState::Refused);
    assert_eq!(b_q.reason, Some(AttRefuseReason::Quota));

    // Cap B's backing store so chunk writes hit storage full cleanly after quota override.
    let b_store = cluster.peer_store("main", "B").expect("B store");
    let used_now = b_store.accounting().total_stored_bytes;
    b_store.set_cap(Some(used_now.saturating_add(400)));

    // Explicit `request_attachment` overrides `quota` -> Pending, then chunk writes fail cleanly on full disk.
    let req_q = cluster
        .request_attachment("main", "B", q_id.clone())
        .expect("override quota");
    assert_eq!(req_q, Some(AttDisplayState::Pending));
    cluster.pull_all().expect("pull");
    cluster.settle(2).expect("settle storage full");
    assert!(
        cluster.att_fetch("main", "B", q_id.clone()).expect("fetch").is_none(),
        "storage-full must not falsely mark attachment complete"
    );

    // Lift storage cap; retry succeeds cleanly without corruption.
    b_store.set_cap(None);
    cluster.advance_mono(Some("B"), 30_000).expect("advance");
    cluster.pull_all().expect("pull retry");
    cluster.settle(3).expect("settle retry");
    assert_eq!(cluster.att_fetch("main", "B", q_id).expect("fetch ok"), Some(data));
    cluster.shutdown();
}

/// Multi-room isolation, persisted `unread`, misroute drop, and `invitations_for_me` deduplication.
#[test]
fn test_multi_room_isolation_unread_and_invitations() {
    let mut cluster = extended_cluster(&["A", "B", "C"], &["A", "B"], 508, ClusterConfig::extended_default());
    cluster
        .open_room(
            "room-2".into(),
            vec!["A".into(), "B".into()],
            vec!["A".into(), "B".into()],
        )
        .expect("open room-2");

    // Overlapping event ids `(A, 1)` in both `main` and `room-2`.
    let _ = cluster.send("main", "A", "in-main", None).expect("send main");
    let _ = cluster.send("room-2", "A", "in-room-2", None).expect("send room-2");

    // Misroute a `main` frame to B's `room-2` instance; it must drop with no state change in room-2.
    let main_fid = cluster
        .net_list()
        .into_iter()
        .find(|f| f.envelope.room == "main" && f.envelope.dst == "B")
        .map(|f| f.fid)
        .expect("main fid");
    let delivered = cluster.net_misroute(main_fid, "room-2").expect("misroute");
    assert!(delivered);
    let snap_mis = cluster.snap().expect("snap misroute");
    assert!(
        snap_mis.rooms["room-2"].peers["B"].shown.is_empty(),
        "misrouted main frame must not appear in room-2"
    );

    // Settle both rooms -> B has unread == 1 in main and unread == 1 in room-2.
    cluster.settle(2).expect("settle both");
    let snap1 = cluster.snap().expect("s1");
    assert_eq!(snap1.peers["B"].unread, 1);
    assert_eq!(snap1.rooms["room-2"].peers["B"].unread, 1);

    // mark_read on room-2 clears only room-2's unread; main's unread persists across crash-restart.
    cluster.mark_read("room-2", "B").expect("mark_read room-2");
    cluster.crash_restart("B").expect("crash restart B");
    let snap2 = cluster.snap().expect("s2");
    assert_eq!(snap2.peers["B"].unread, 1, "main unread must persist across restart");
    assert_eq!(
        snap2.rooms["room-2"].peers["B"].unread, 0,
        "room-2 mark_read must persist"
    );

    // Both A and B invite C concurrently (gen 1) before B leaves;
    // once C joins using A's invite, both vanish from `pending_invites`.
    let inv_a = match cluster.invite("main", "A", "C").expect("A invites C") {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("expected Recorded invite A, got {other:?}"),
    };
    let _ = cluster.invite("main", "B", "C").expect("B invites C concurrently");
    cluster.settle(2).expect("settle invites");
    let snap_inv = cluster.snap().expect("snap inv");
    assert_eq!(
        snap_inv.peers["C"].pending_invites.len(),
        2,
        "C must see both gen-1 invitations before joining"
    );
    let _ = cluster.join("main", "C", inv_a).expect("C joins");
    let snap_joined = cluster.snap().expect("snap joined");
    assert_eq!(snap_joined.peers["C"].roster.get("C"), Some(&PeerStatus::J));
    assert!(
        snap_joined.peers["C"].pending_invites.is_empty(),
        "joining with one gen-1 invite must drop all gen-1 invitations from invitations_for_me"
    );

    // Own leave resets unread to 0.
    let _ = cluster.leave("main", "B").expect("B leaves main");
    assert_eq!(cluster.snap().expect("s3").peers["B"].unread, 0);
    cluster.shutdown();
}

/// Zero-grant room refused cleanly and read-side grant enforcement on `room-main/DebugRoomState@1`
/// via `chat_snoop.wasm`.
#[test]
fn test_zero_grant_room_refused_and_snoop_read_gating() {
    let room_wasm = wasm();
    let snoop_wasm = load_snoop_wasm_bytes().expect("chat_snoop.wasm must be built");

    // Part A: Loading `chat_room.wasm` with no host grants must fail or stay WaitingForPermission.
    let rt0 = Runtime::stepped(509);
    let asm0 = assemble_client(
        &rt0,
        &room_wasm,
        ClientOptions {
            config: RoomConfig {
                room_id: "main".into(),
                peer_id: "A".into(),
                genesis: vec!["A".into()],
                peers: vec!["A".into()],
                ..RoomConfig::default()
            },
            initial_link: NetLinkState {
                connected: true,
                epoch: 1,
            },
            store: RoomMemStore::new(),
            sink: Arc::new(|_| NetSendOutcome::Accepted),
            rel_cap: Arc::new(|_| true),
            bulk_cap: Arc::new(|_| true),
            random_seed: Some(509),
            grant_required_caps: false,
            engine: None,
            staged: None,
        },
    );
    if let Ok(a) = asm0 {
        let _ = rt0.run_until_settled(50_000);
        assert!(
            !matches!(a.loaded.m.status(), ModStatus::Running),
            "zero-grant room must not reach Running (got {:?})",
            a.loaded.m.status()
        );
    }
    rt0.shutdown();

    // Part B: `chat_snoop.wasm` without Dir::Read on `room-main/DebugRoomState@1` is refused; with grant, succeeds.
    for grant_read in [false, true] {
        let rt = Runtime::stepped(510);
        let asm = assemble_client(
            &rt,
            &room_wasm,
            ClientOptions {
                config: RoomConfig {
                    room_id: "main".into(),
                    peer_id: "A".into(),
                    genesis: vec!["A".into()],
                    peers: vec!["A".into()],
                    ..RoomConfig::default()
                },
                initial_link: NetLinkState {
                    connected: true,
                    epoch: 1,
                },
                store: RoomMemStore::new(),
                sink: Arc::new(|_| NetSendOutcome::Accepted),
                rel_cap: Arc::new(|_| true),
                bulk_cap: Arc::new(|_| true),
                random_seed: Some(510),
                grant_required_caps: true,
                engine: None,
                staged: None,
            },
        )
        .expect("room loads");
        let _ = rt.run_until_settled(50_000);
        let _ = rt
            .block_on(asm.reader.cmd.ask(RoomCmd::Send {
                text: "secret".into(),
                reply: None,
            }))
            .expect("send");
        let (_h, mirror) = rt.add(SnoopMirrorReader, ()).expect("mirror reader");
        if grant_read {
            asm.host
                .grants()
                .grant("snoop", "room-main/DebugRoomState@1", Dir::Read, None, "test");
        }
        let arr = Arrangement::for_runtime(&rt);
        let snoop = asm
            .host
            .load(
                &snoop_wasm,
                &asm.engine,
                &arr,
                LoadOpts {
                    name: Some("snoop".into()),
                    ..Default::default()
                },
            )
            .expect("snoop load");
        let _ = rt.run_until_settled(50_000);
        if grant_read {
            assert!(matches!(snoop.m.status(), ModStatus::Running));
            let val = mirror.get().expect("read").expect("some");
            assert!(val.seen);
            assert_eq!(val.next_seq, 2);
            assert_eq!(val.delivered_count, 1);
        } else {
            assert!(
                matches!(snoop.m.status(), ModStatus::WaitingForPermission(_)),
                "snoop without Dir::Read grant must stay WaitingForPermission, got {:?}",
                snoop.m.status()
            );
        }
        rt.shutdown();
    }
}

/// 10,000-send linear per-entry persistence check:
/// verifies O(1) writes per send (`log_writes == 10_000`), bounded `max_write_bytes <= 512`,
/// `write_bytes(#10000) <= write_bytes(#1) + 16`, and total stored bytes <= 3.5x raw event bytes.
#[test]
fn test_linear_10000_send_per_entry_persistence() {
    let cluster = extended_cluster(&["A"], &["A"], 511, ClusterConfig::extended_default());
    let store = cluster.peer_store("main", "A").expect("store");
    let total_sends: u64 = 10_000;
    let mut write_bytes_1 = 0u64;
    let mut write_bytes_10000 = 0u64;
    let mut raw_event_bytes = 0u64;

    for i in 1..=total_sends {
        let prev_total = store.accounting().total_stored_bytes;
        let msg = format!("entry-msg-{i}");
        // Raw logical event fields: sender + text + hdr counters (~48 B + text.len()).
        raw_event_bytes = raw_event_bytes.saturating_add(48 + msg.len() as u64);
        let out = cluster.send("main", "A", &msg, None).expect("send");
        assert!(matches!(out, CmdOutcome::Recorded { .. }));
        let delta_bytes = store.accounting().total_stored_bytes.saturating_sub(prev_total);
        if i == 1 {
            write_bytes_1 = delta_bytes;
        }
        if i == total_sends {
            write_bytes_10000 = delta_bytes;
        }
    }

    let snap = cluster.snap().expect("snap");
    let st = snap.peers["A"].storage;
    let bytes_amp = st.total_stored_bytes as f64 / raw_event_bytes.max(1) as f64;

    assert_eq!(
        st.log_writes, total_sends,
        "10,000 sends must produce 10,000 per-entry log writes (no rewrites)"
    );
    assert!(
        st.max_write_bytes <= 512,
        "max_write_bytes ({}) must stay <= 512 B",
        st.max_write_bytes
    );
    assert!(
        write_bytes_10000 <= write_bytes_1 + 16,
        "write(#10000)={write_bytes_10000} must be <= write(#1)={write_bytes_1} + 16"
    );
    assert!(
        bytes_amp <= 3.5,
        "storage amplification {bytes_amp:.2}x must stay <= 3.5x"
    );
    assert_eq!(snap.peers["A"].debug.delivered_count, total_sends);
    cluster.shutdown();
}

fn recover_peer(cluster: &mut SteppedCluster, peer: &str, mode: CrashRestartMode) {
    if let Some(rt) = cluster.peer_runtime(peer) {
        rt.clear_await_hook();
    }
    match mode {
        CrashRestartMode::ModRestart => {
            // Let Stroma's own ModRestart (base 10ms, max 3) re-instantiate keeping host state.
            let _ = cluster.advance_all_clocks(Duration::from_millis(500));
            let _ = cluster.step_all_quiescent();
        }
        CrashRestartMode::ColdRestart => {
            cluster.crash_restart(peer).expect("cold fresh-runtime crash_restart");
        }
    }
}

fn assert_all_joined_converged_no_conflicts(cluster: &SteppedCluster, label: &str) {
    let snap = cluster.snap().expect("snap");
    let mut by_id: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut joined_shown: Option<(String, Vec<String>)> = None;
    for (peer, ps) in &snap.peers {
        for e in &ps.shown {
            by_id
                .entry(format!("{}#{}", e.id.sender, e.id.seq))
                .or_default()
                .insert(peer.clone(), e.text.clone());
        }
        if ps.roster.get(peer) == Some(&PeerStatus::J) {
            let sig: Vec<String> = ps
                .shown
                .iter()
                .map(|e| format!("{}#{}={}", e.id.sender, e.id.seq, e.text))
                .collect();
            if let Some((ref first_p, ref first_sig)) = joined_shown {
                assert_eq!(
                    &sig, first_sig,
                    "{label}: joined peer `{peer}` diverged from `{first_p}`"
                );
            } else {
                joined_shown = Some((peer.clone(), sig));
            }
        }
    }
    for (id, map) in &by_id {
        let mut texts: Vec<&String> = map.values().collect();
        texts.dedup();
        assert_eq!(
            texts.len(),
            1,
            "{label}: equivocation on {id}: peers saw conflicting texts {map:?}"
        );
    }
}

/// Two-restart await-sweep across all awaiting handlers (`Send`, `Invite`, `Join`, `Leave`,
/// `SendAttachment`, `SetPresence`, `SetTyping`, `MarkRead`, `InboundEvents`, `InboundChunk`,
/// `RequestAttachment`, `SetQuota`) using `funga_stroma::crash_sweep_await_points` under both
/// in-process `ModRestart` and fresh-runtime `ColdRestart`.
#[test]
fn test_two_restart_await_sweep_all_awaiting_handlers() {
    for seed_round in 0..sweep_seeds() {
        run_two_restart_await_sweep_all_awaiting_handlers((seed_round as u64).wrapping_mul(1000));
    }
}

fn run_two_restart_await_sweep_all_awaiting_handlers(seed_off: u64) {
    std::thread::scope(|s| {
        let g1 = s.spawn(|| sweep_handlers_group_1(seed_off));
        let g2 = s.spawn(|| sweep_handlers_group_2(seed_off));
        let g3 = s.spawn(|| sweep_handlers_group_3(seed_off));
        let g4 = s.spawn(|| sweep_handlers_group_4(seed_off));
        g1.join().expect("sweep group 1 panicked");
        g2.join().expect("sweep group 2 panicked");
        g3.join().expect("sweep group 3 panicked");
        g4.join().expect("sweep group 4 panicked");
    });
}

fn small_extended_cfg() -> ClusterConfig {
    ClusterConfig {
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    }
}

fn sweep_handlers_group_1(seed_off: u64) {
    let small_cfg = small_extended_cfg;

    // 1. Send
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 901 + seed_off, small_cfg());
            c0.send("main", "A", "warm", None).expect("warm");
            c0.settle(2).expect("settle");
            c0.peer_runtime("A").expect("peer rt").clear_await_points();
            let _ = c0.send("main", "A", "count", None);
            let pts = c0.peer_runtime("A").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 901 + seed_off, small_cfg());
            c.send("main", "A", "warm", None).expect("warm");
            c.settle(2).expect("settle");
            c.peer_runtime("A").expect("peer rt").set_await_hook(hook);
            let r1 = c.send("main", "A", "FIRST-text", None);
            assert!(fired.load(Ordering::SeqCst), "Send[{mode:?}/{k}] crash must fire");
            if r1.is_err() {
                let leaked_wire = c.net_list().iter().any(|f| {
                    matches!(
                        f.envelope.unpack_body(),
                        Ok(FrameBody::Events { ref evs, .. })
                        if evs.iter().any(|e| e.body_text() == Some("FIRST-text"))
                    )
                });
                assert!(
                    !leaked_wire,
                    "Send[{mode:?}/{k}]: false error after delivery; FIRST-text reached wire before error"
                );
            }
            recover_peer(&mut c, "A", mode);
            let r2 = c.send("main", "A", "SECOND-text", None).expect("r2 send");
            assert!(matches!(r2, CmdOutcome::Recorded { .. }));
            c.pull_all().expect("pull");
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("Send[{mode:?}/{k}]"));
            if r1.is_ok() {
                let s = c.snap().expect("snap");
                assert!(
                    s.peers["B"].shown.iter().any(|e| e.text == "FIRST-text"),
                    "Send[{mode:?}/{k}]: Recorded FIRST-text was lost"
                );
            }
            c.shutdown();
            Ok(())
        },
    )
    .expect("Send sweep");
    assert!(
        rep.discovered_indices.len() >= 4,
        "Send must expose await points (got {})",
        rep.discovered_indices.len()
    );
    assert!(rep.all_crashed(), "Send sweep must fire every await point");

    // 2. Invite
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B", "C"], &["A", "B"], 902 + seed_off, small_cfg());
            c0.peer_runtime("A").expect("peer rt").clear_await_points();
            let _ = c0.invite("main", "A", "C");
            let pts = c0.peer_runtime("A").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B", "C"], &["A", "B"], 902 + seed_off, small_cfg());
            c.peer_runtime("A").expect("peer rt").set_await_hook(hook);
            let r1 = c.invite("main", "A", "C");
            assert!(fired.load(Ordering::SeqCst));
            if r1.is_err() {
                assert!(c.net_list().is_empty(), "Invite[{mode:?}/{k}]: frame sent before error");
            }
            recover_peer(&mut c, "A", mode);
            let _ = c.send("main", "A", "after-invite", None).expect("send");
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("Invite[{mode:?}/{k}]"));
            let s = c.snap().expect("snap");
            assert_eq!(s.peers["A"].roster, s.peers["B"].roster);
            c.shutdown();
            Ok(())
        },
    )
    .expect("Invite sweep");
    assert!(rep.discovered_indices.len() >= 4 && rep.all_crashed());

    // 3. Join
    let setup_join = || {
        let c = extended_cluster(&["A", "B", "C"], &["A", "B"], 903 + seed_off, small_cfg());
        let inv = match c.invite("main", "A", "C").expect("inv") {
            CmdOutcome::Recorded { id, .. } => id,
            other => panic!("{other:?}"),
        };
        c.settle(2).expect("settle");
        (c, inv)
    };
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, inv0) = setup_join();
            c0.peer_runtime("C").expect("peer rt").clear_await_points();
            let _ = c0.join("main", "C", inv0);
            let pts = c0.peer_runtime("C").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, inv) = setup_join();
            c.peer_runtime("C").expect("peer rt").set_await_hook(hook);
            let r1 = c.join("main", "C", inv.clone());
            assert!(fired.load(Ordering::SeqCst));
            if r1.is_err() {
                assert!(c.net_list().is_empty(), "Join[{mode:?}/{k}]: frame sent before error");
            }
            recover_peer(&mut c, "C", mode);
            let _ = c.join("main", "C", inv);
            let c_send = c.send("main", "C", "hello-after-join", None).expect("c send");
            assert!(matches!(c_send, CmdOutcome::Recorded { .. }));
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("Join[{mode:?}/{k}]"));
            c.shutdown();
            Ok(())
        },
    )
    .expect("Join sweep");
    assert!(rep.discovered_indices.len() >= 4 && rep.all_crashed());
}

fn sweep_handlers_group_2(seed_off: u64) {
    let small_cfg = small_extended_cfg;

    // 4. Leave
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 904 + seed_off, small_cfg());
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.leave("main", "B");
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 904 + seed_off, small_cfg());
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let r1 = c.leave("main", "B");
            assert!(fired.load(Ordering::SeqCst));
            if r1.is_err() {
                assert!(c.net_list().is_empty(), "Leave[{mode:?}/{k}]: frame sent before error");
            }
            recover_peer(&mut c, "B", mode);
            let _ = c.send("main", "A", "after-b-leave", None).expect("a send");
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("Leave[{mode:?}/{k}]"));
            let s = c.snap().expect("snap");
            assert_eq!(s.peers["A"].roster, s.peers["C"].roster);
            c.shutdown();
            Ok(())
        },
    )
    .expect("Leave sweep");
    assert!(rep.discovered_indices.len() >= 4 && rep.all_crashed());

    // 5. SendAttachment
    let payload = vec![0xABu8; 192]; // 3 chunks x 64 B
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B"], &["A", "B"], 905 + seed_off, small_cfg());
            c0.peer_runtime("A").expect("peer rt").clear_await_points();
            let _ = c0.send_attachment(
                "main",
                "A",
                SendAttachmentArgs {
                    text: "att-1".into(),
                    reply: None,
                    data: payload.clone(),
                    chunk_size: 64,
                    name: "a.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            );
            let pts = c0.peer_runtime("A").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B"], &["A", "B"], 905 + seed_off, small_cfg());
            c.peer_runtime("A").expect("peer rt").set_await_hook(hook);
            let r1 = c.send_attachment(
                "main",
                "A",
                SendAttachmentArgs {
                    text: "att-1".into(),
                    reply: None,
                    data: payload.clone(),
                    chunk_size: 64,
                    name: "a.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            );
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "A", mode);
            let r2 = c.send("main", "A", "after-att", None).expect("r2");
            assert!(matches!(r2, CmdOutcome::Recorded { .. }));
            c.pull_all().expect("pull");
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("SendAttachment[{mode:?}/{k}]"));
            let s = c.snap().expect("snap");
            if let Some(att_entry) = s.peers["B"].shown.iter().find(|e| e.text == "att-1") {
                let fetched = c.att_fetch("main", "B", att_entry.id.clone()).expect("fetch");
                assert_eq!(
                    fetched,
                    Some(payload.clone()),
                    "SendAttachment[{mode:?}/{k}]: committed attachment must download byte-exact"
                );
            } else {
                assert!(
                    r1.is_err(),
                    "SendAttachment[{mode:?}/{k}]: Recorded attachment missing on B"
                );
            }
            c.shutdown();
            Ok(())
        },
    )
    .expect("SendAttachment sweep");
    assert!(rep.discovered_indices.len() >= 6 && rep.all_crashed());
}

fn sweep_handlers_group_3(seed_off: u64) {
    let small_cfg = small_extended_cfg;

    // 6. SetPresence and SetTyping
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B"], &["A", "B"], 906 + seed_off, small_cfg());
            c0.peer_runtime("A").expect("peer rt").clear_await_points();
            let _ = c0.set_presence("main", "A", PresenceState::Online);
            let pts = c0.peer_runtime("A").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B"], &["A", "B"], 906 + seed_off, small_cfg());
            c.peer_runtime("A").expect("peer rt").set_await_hook(hook);
            let _ = c.set_presence("main", "A", PresenceState::Online);
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "A", mode);
            let _ = c.set_presence("main", "A", PresenceState::Away).expect("away");
            c.settle(2).expect("settle");
            assert_eq!(
                c.snap().expect("s").peers["B"].present.get("A"),
                Some(&PresenceState::Away),
                "SetPresence[{mode:?}/{k}]: final Away must be accepted (no (inc,ctr) regression)"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("SetPresence sweep");
    assert!(rep.all_crashed());

    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = extended_cluster(&["A", "B"], &["A", "B"], 907 + seed_off, small_cfg());
            c0.peer_runtime("A").expect("peer rt").clear_await_points();
            let _ = c0.set_typing("main", "A", true);
            let pts = c0.peer_runtime("A").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = extended_cluster(&["A", "B"], &["A", "B"], 907 + seed_off, small_cfg());
            c.peer_runtime("A").expect("peer rt").set_await_hook(hook);
            let _ = c.set_typing("main", "A", true);
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "A", mode);
            let _ = c.set_typing("main", "A", true).expect("typing retry");
            c.settle(2).expect("settle");
            assert_eq!(
                c.snap().expect("s").peers["B"].typing,
                vec!["A".to_string()],
                "SetTyping[{mode:?}/{k}]: typing must converge cleanly"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("SetTyping sweep");
    assert!(rep.all_crashed());

    // 7. MarkRead
    let setup_unread = || {
        let c = extended_cluster(&["A", "B"], &["A", "B"], 908 + seed_off, small_cfg());
        c.send("main", "A", "msg-for-b", None).expect("send");
        c.settle(2).expect("settle");
        assert_eq!(c.snap().expect("s").peers["B"].unread, 1);
        c
    };
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = setup_unread();
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.mark_read("main", "B");
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = setup_unread();
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let _ = c.mark_read("main", "B");
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "B", mode);
            c.mark_read("main", "B").expect("mark_read retry");
            assert_eq!(
                c.snap().expect("s").peers["B"].unread,
                0,
                "MarkRead[{mode:?}/{k}]: unread must be 0"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("MarkRead sweep");
    assert!(rep.all_crashed());

    // 8. InboundEvents
    let setup_inbound = || {
        let c = extended_cluster(&["A", "B"], &["A", "B"], 909 + seed_off, small_cfg());
        c.send("main", "A", "inbound-ev", None).expect("send");
        let fid = c.net_list().first().expect("frame").fid;
        (c, fid)
    };
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, fid0) = setup_inbound();
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.net_deliver(fid0, false);
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, fid) = setup_inbound();
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let _ = c.net_deliver(fid, false);
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "B", mode);
            c.settle(4).expect("settle");
            assert_all_joined_converged_no_conflicts(&c, &format!("InboundEvents[{mode:?}/{k}]"));
            c.shutdown();
            Ok(())
        },
    )
    .expect("InboundEvents sweep");
    assert!(rep.all_crashed());
}

fn sweep_handlers_group_4(seed_off: u64) {
    let small_cfg = small_extended_cfg;

    // 9. InboundChunk
    let setup_chunk = || {
        let c = extended_cluster(&["A", "B"], &["A", "B"], 910 + seed_off, small_cfg());
        let att_id = match c
            .send_attachment(
                "main",
                "A",
                SendAttachmentArgs {
                    text: "chunk-sweep".into(),
                    reply: None,
                    data: vec![0x33u8; 128],
                    chunk_size: 64,
                    name: "c.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            )
            .expect("send att")
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => panic!("{other:?}"),
        };
        let mut chunk_fid = None;
        for _ in 0..30 {
            c.pull_all().expect("pull");
            if let Some(f) = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst == "B" && matches!(f.envelope.unpack_body(), Ok(FrameBody::Chunk { .. })))
            {
                chunk_fid = Some(f.fid);
                break;
            }
            if let Some(f) = c.net_list().first().cloned() {
                let _ = c.net_deliver(f.fid, false);
            }
        }
        (c, att_id, chunk_fid.expect("chunk in flight"))
    };
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, cfid0) = setup_chunk();
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.net_deliver(cfid0, false);
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, att_id, cfid) = setup_chunk();
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let _ = c.net_deliver(cfid, false);
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "B", mode);
            c.advance_mono(Some("B"), 30_000).expect("advance");
            c.pull_all().expect("pull");
            c.settle(4).expect("settle");
            assert_eq!(
                c.att_fetch("main", "B", att_id).expect("fetch"),
                Some(vec![0x33u8; 128]),
                "InboundChunk[{mode:?}/{k}]: attachment must complete cleanly"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("InboundChunk sweep");
    assert!(rep.all_crashed());

    // 10. RequestAttachment and SetQuota
    let setup_quota = || {
        let mut cfg = small_cfg();
        cfg.room_quota = 64;
        let c = extended_cluster(&["A", "B"], &["A", "B"], 911 + seed_off, cfg);
        c.att_quota_set("main", "A", 1024).expect("A quota");
        let att_id = match c
            .send_attachment(
                "main",
                "A",
                SendAttachmentArgs {
                    text: "over-q".into(),
                    reply: None,
                    data: vec![0x77u8; 128],
                    chunk_size: 64,
                    name: "q.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            )
            .expect("send att")
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => panic!("{other:?}"),
        };
        c.settle(2).expect("settle");
        (c, att_id)
    };
    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, qid0) = setup_quota();
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.request_attachment("main", "B", qid0);
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, qid) = setup_quota();
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let _ = c.request_attachment("main", "B", qid.clone());
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "B", mode);
            let _ = c.request_attachment("main", "B", qid.clone()).expect("req retry");
            c.pull_all().expect("pull");
            c.settle(4).expect("settle");
            assert_eq!(
                c.att_fetch("main", "B", qid).expect("fetch"),
                Some(vec![0x77u8; 128]),
                "RequestAttachment[{mode:?}/{k}]: must complete cleanly"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("RequestAttachment sweep");
    assert!(rep.all_crashed());

    let rep = crash_sweep_await_points(
        "room-main",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _) = setup_quota();
            c0.peer_runtime("B").expect("peer rt").clear_await_points();
            let _ = c0.att_quota_set("main", "B", 1024);
            let pts = c0.peer_runtime("B").expect("peer rt").await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, qid) = setup_quota();
            c.peer_runtime("B").expect("peer rt").set_await_hook(hook);
            let _ = c.att_quota_set("main", "B", 1024);
            assert!(fired.load(Ordering::SeqCst));
            recover_peer(&mut c, "B", mode);
            c.att_quota_set("main", "B", 1024).expect("quota retry");
            c.pull_all().expect("pull");
            c.settle(4).expect("settle");
            assert_eq!(
                c.att_fetch("main", "B", qid).expect("fetch"),
                Some(vec![0x77u8; 128]),
                "SetQuota[{mode:?}/{k}]: must complete cleanly"
            );
            c.shutdown();
            Ok(())
        },
    )
    .expect("SetQuota sweep");
    assert!(rep.all_crashed());
}

/// Malformed `ChunkReq`: duplicate indices and > W indices are dropped before membership,
/// shown-state, or storage checks with zero storage reads, incrementing volatile `bad_reqs[src]`.
#[test]
fn test_malformed_chunkreq_zero_reads() {
    let cfg = ClusterConfig {
        w: 8,
        chunk_min: 16,
        ..ClusterConfig::extended_default()
    };
    let mut cluster = extended_cluster(&["A", "B", "C"], &["A", "B"], 520, cfg);
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "two-chunks".into(),
                reply: None,
                data: vec![0x42u8; 128],
                chunk_size: 64,
                name: "x.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    cluster.settle(3).expect("settle");
    let _ = cluster.snap().expect("drain wire_log");

    let a_store = cluster.peer_store("main", "A").expect("A store");
    let before = a_store.accounting();

    // 1. Duplicate index [0, 0] from joined member B.
    let f1 = cluster
        .inject_chunkreq("main", "B", "A", att_id.clone(), vec![0, 0])
        .expect("inj1")
        .expect("fid1");
    assert!(cluster.net_deliver(f1, false).expect("del1"));

    // 2. Over-W indices [0..9] (9 > W=8) from joined member B.
    let f2 = cluster
        .inject_chunkreq("main", "B", "A", att_id.clone(), (0..9).collect())
        .expect("inj2")
        .expect("fid2");
    assert!(cluster.net_deliver(f2, false).expect("del2"));

    // 3. Duplicate index [0, 0] from non-member C (malformed check fires before membership check).
    let f3 = cluster
        .inject_chunkreq("main", "C", "A", EventId::new("X", 99), vec![0, 0])
        .expect("inj3")
        .expect("fid3");
    assert!(cluster.net_deliver(f3, false).expect("del3"));

    let after = a_store.accounting();
    assert_eq!(
        after.gets - before.gets,
        0,
        "malformed ChunkReq must perform zero storage reads"
    );
    assert_eq!(
        after.chunk_gets - before.chunk_gets,
        0,
        "malformed ChunkReq must perform zero chunk reads"
    );
    assert!(
        cluster.net_list().is_empty(),
        "malformed ChunkReq must emit zero response frames"
    );
    let snap = cluster.snap().expect("snap");
    assert_eq!(snap.peers["A"].bad_reqs.get("B"), Some(&2));
    assert_eq!(snap.peers["A"].bad_reqs.get("C"), Some(&1));

    // Volatile: crash_restart clears bad_reqs.
    cluster.crash_restart("A").expect("restart A");
    let snap_post = cluster.snap().expect("snap post");
    assert!(
        snap_post.peers["A"].bad_reqs.is_empty(),
        "bad_reqs is volatile and must clear on restart"
    );
    cluster.shutdown();
}

/// `chunk_min` and `n_max` attachment admission rules.
#[test]
fn test_chunk_min_and_n_max_admission() {
    let cfg = ClusterConfig {
        att_limit: 4096,
        chunk_min: 16,
        chunk_max: 64,
        n_max: 128,
        room_quota: 10_000,
        ..ClusterConfig::extended_default()
    };
    let cluster = extended_cluster(&["A", "B"], &["A", "B"], 521, cfg);

    // (a) Single small chunk (size=10, chunk_size=10, n=1 < chunk_min=16) is valid.
    let ok_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "tiny-single".into(),
                reply: None,
                data: vec![0x11u8; 10],
                chunk_size: 10,
                name: "tiny.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send tiny")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("single small chunk must succeed, got {other:?}"),
    };
    cluster.pull_all().expect("pull");
    cluster.settle(3).expect("settle");
    assert_eq!(
        cluster.att_fetch("main", "B", ok_id).expect("fetch"),
        Some(vec![0x11u8; 10])
    );

    // (b) Multi-chunk below chunk_min (size=24, chunk_size=12, n=2): local refused TooLarge, claim -> Malformed.
    let bad_local_min = cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "bad-min".into(),
                reply: None,
                data: vec![0x22u8; 24],
                chunk_size: 12,
                name: "bad.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send bad min");
    assert!(matches!(
        bad_local_min,
        CmdOutcome::Refused {
            code: RefuseCode::TooLarge,
            ..
        }
    ));
    let claim_min = match cluster
        .inject_att_claim(
            "main",
            "A",
            InjectClaimArgs {
                text: "claim-min".into(),
                size: 24,
                chunk_size: 12,
                n_chunks: 2,
                root: [0u8; 32],
            },
        )
        .expect("claim min")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };

    // (c) Exceeds n_max within att_limit (size=2064, chunk_size=16, n=129 > n_max=128):
    //     local refused TooLarge, claim -> Malformed.
    let bad_local_nmax = cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "bad-nmax".into(),
                reply: None,
                data: vec![0x33u8; 2064],
                chunk_size: 16,
                name: "many.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send bad nmax");
    assert!(matches!(
        bad_local_nmax,
        CmdOutcome::Refused {
            code: RefuseCode::TooLarge,
            ..
        }
    ));
    let claim_nmax = match cluster
        .inject_att_claim(
            "main",
            "A",
            InjectClaimArgs {
                text: "claim-nmax".into(),
                size: 2064,
                chunk_size: 16,
                n_chunks: 129,
                root: [0u8; 32],
            },
        )
        .expect("claim nmax")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };

    // (d) 100 GiB in valid chunks (chunk_size=64 >= chunk_min): `too_large` precedes `n_max`.
    let claim_100g = match cluster
        .inject_att_claim(
            "main",
            "A",
            InjectClaimArgs {
                text: "claim-100g".into(),
                size: 107_374_182_400,
                chunk_size: 64,
                n_chunks: 1_677_721_600,
                root: [0u8; 32],
            },
        )
        .expect("claim 100g")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };

    cluster.settle(2).expect("settle claims");
    let snap = cluster.snap().expect("snap");
    let reason_of = |id: &EventId| {
        snap.peers["B"]
            .shown
            .iter()
            .find(|e| &e.id == id)
            .and_then(|e| e.att.as_ref())
            .and_then(|a| a.reason)
    };
    assert_eq!(reason_of(&claim_min), Some(AttRefuseReason::Malformed));
    assert_eq!(reason_of(&claim_nmax), Some(AttRefuseReason::Malformed));
    assert_eq!(reason_of(&claim_100g), Some(AttRefuseReason::TooLarge));
    cluster.shutdown();
}

/// Full `bulk` queue pre-check: chunks refused by a full `bulk` queue cost zero storage reads.
#[test]
fn test_full_bulk_queue_zero_storage_reads() {
    let cfg = ClusterConfig {
        qb: 1,
        chunk_min: 16,
        chunk_max: 64,
        ..ClusterConfig::extended_default()
    };
    let cluster = extended_cluster(&["A", "B"], &["A", "B"], 522, cfg);
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "four-chunks".into(),
                reply: None,
                data: vec![0x55u8; 256], // 4 chunks x 64 B
                chunk_size: 64,
                name: "four.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    // Deliver Events frame to B so B sends have-check and ChunkReq([0,1,2,3]).
    for f in cluster.net_list() {
        let _ = cluster.net_deliver(f.fid, false).expect("del ev");
    }
    cluster.pull_all().expect("pull B");

    let req_fid = cluster
        .net_list()
        .into_iter()
        .find(|f| {
            f.envelope.dst == "A"
                && matches!(
                    f.envelope.unpack_body(),
                    Ok(FrameBody::ChunkReq { ref idx, .. }) if idx.len() == 4
                )
        })
        .expect("4-chunk ChunkReq to A")
        .fid;

    let a_store = cluster.peer_store("main", "A").expect("A store");
    let before = a_store.accounting();
    assert!(cluster.net_deliver(req_fid, false).expect("deliver req to A"));
    let after = a_store.accounting();

    assert_eq!(
        after.chunk_gets - before.chunk_gets,
        1,
        "with qb=1 and 4 requested chunks, only chunk 0 may be read from storage (got {})",
        after.chunk_gets - before.chunk_gets
    );
    let snap = cluster.snap().expect("snap");
    let ab_link = snap
        .links
        .iter()
        .find(|l| l.room == "main" && l.src == "A" && l.dst == "B")
        .expect("A->B link");
    assert_eq!(ab_link.bulk.sent, 1);
    assert_eq!(ab_link.bulk.refused, 3);
    let _ = att_id;
    cluster.shutdown();
}

/// A corrupt stored chunk record latches corrupt and halts the module (`ModStatus::Failed`)
/// rather than silently skipping it.
#[test]
fn test_corrupt_stored_chunk_latches_and_halts_module() {
    let cfg = ClusterConfig {
        chunk_min: 16,
        chunk_max: 64,
        halt_on_corrupt: true,
        ..ClusterConfig::extended_default()
    };
    let cluster = extended_cluster(&["A", "B", "C"], &["A", "B", "C"], 523, cfg);
    let att_id = match cluster
        .send_attachment(
            "main",
            "A",
            SendAttachmentArgs {
                text: "corrupt-chunk".into(),
                reply: None,
                data: vec![0x99u8; 64],
                chunk_size: 64,
                name: "k.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
        .expect("send att")
    {
        CmdOutcome::Recorded { id, .. } => id,
        other => panic!("{other:?}"),
    };
    cluster.pull_all().expect("pull");
    cluster.settle(3).expect("settle");

    // Corrupt chunk 0 on disk in B's store.
    let b_store = cluster.peer_store("main", "B").expect("B store");
    let ckey = chunk_entry_key(&att_id, 0);
    b_store.put_raw_untracked(&ckey, vec![0xFF, 0x00, 0xDE, 0xAD]);

    // C asks B for chunk 0; B must latch corrupt and transition to ModStatus::Failed.
    let req_fid = cluster
        .inject_chunkreq("main", "C", "B", att_id, vec![0])
        .expect("inj")
        .expect("fid");
    let _ = cluster.net_deliver(req_fid, false);

    let b_status = cluster.peer_room_status("main", "B");
    assert!(
        matches!(
            b_status,
            Some(ModStatus::Failed(ref why))
                if (why.contains("can't be read") || why.contains("corrupt persisted chunk"))
                    && why.contains(&ckey)
        ),
        "corrupt stored chunk must halt module as Failed naming key, got {b_status:?}"
    );
    assert_eq!(
        b_store.peek(&ckey).as_deref(),
        Some([0xFF, 0x00, 0xDE, 0xAD].as_slice()),
        "corrupt stored chunk must not be overwritten"
    );
    assert!(
        cluster.net_list().is_empty(),
        "halted corrupt module must emit zero chunk frames"
    );
    cluster.shutdown();
}
