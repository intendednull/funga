//! Exhaustive await-point crash sweeps across `"crypto"` and `"room-*"`
//! (`funga_stroma::crash_sweep_await_points`) under both `ModRestart` (in-process keeping host
//! state) and `ColdRestart` (cold reload from persistent store), asserting zero HPKE `enc`
//! reuse, zero `(ak, nonce)` reuse, strictly monotonic advert `(inc, ctr)`, atomic key
//! rotation old-secret deletion, orphan chunk cleanup under the `"chunk/"` prefix,
//! zero torn state, and post-recovery send/receive/catch-up convergence.

use chat_crypto_core::primitives::{att_chunk_nonce, att_open_chunk, hex_decode_32};
use chat_crypto_core::wire::FORM_SEALED;
use chat_harness::{
    ClusterConfig, EncryptedClusterOpts, RoomMemStore, SendAttachmentArgs, SteppedCluster, load_crypto_wasm_bytes,
    load_room_wasm_bytes, room_instance_name, shared_stepped_engine, stage_cached, sweep_seeds,
};
use chat_proto::{
    AttDisplayState, AttachmentDesc, CHUNK_PREFIX, CmdOutcome, Event, EventBody, EventHdr, EventId, EventKind,
    LOG_PREFIX, PeerStatus, PersistedChunk, PersistedLogEntry, PresenceState, RoomDebugCmd, chunk_entry_key,
    log_entry_key, parse_chunk_entry_key,
};
use funga_stroma::{AwaitPoint, CrashRestartMode, crash_sweep_await_points};
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::wt::WtEngine;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

fn ensure(cond: bool, msg: impl Into<String>) -> Result<(), String> {
    if cond { Ok(()) } else { Err(msg.into()) }
}

fn ensure_eq<T: PartialEq + std::fmt::Debug>(left: &T, right: &T, ctx: &str) -> Result<(), String> {
    if left == right {
        Ok(())
    } else {
        Err(format!("{ctx}: left={left:?} != right={right:?}"))
    }
}

fn peer_at(cluster: &SteppedCluster, idx: usize, name: &str) -> Result<String, String> {
    cluster
        .peer_ids()
        .get(idx)
        .cloned()
        .ok_or_else(|| format!("missing peer {name} at index {idx}"))
}

fn peer_rt<'a>(cluster: &'a SteppedCluster, peer: &str) -> Result<&'a funga_stroma::Runtime, String> {
    cluster
        .peer_runtime(peer)
        .ok_or_else(|| format!("missing runtime for peer `{peer}`"))
}

#[derive(Clone)]
struct SharedStages {
    engine: Arc<WtEngine>,
    room_wasm: Arc<Vec<u8>>,
    crypto_wasm: Arc<Vec<u8>>,
    staged_room: StagedModule,
    staged_crypto: StagedModule,
}

impl SharedStages {
    fn load() -> Result<Self, String> {
        static STAGES: OnceLock<Result<SharedStages, String>> = OnceLock::new();
        STAGES
            .get_or_init(|| {
                let room_wasm =
                    Arc::new(load_room_wasm_bytes().map_err(|e| format!("build chat_room.wasm first: {e}"))?);
                let crypto_wasm =
                    Arc::new(load_crypto_wasm_bytes().map_err(|e| format!("build chat_crypto.wasm first: {e}"))?);
                let engine = shared_stepped_engine()?;
                let staged_room = stage_cached(&engine, &room_wasm)?;
                let staged_crypto = stage_cached(&engine, &crypto_wasm)?;
                Ok(Self {
                    engine,
                    room_wasm,
                    crypto_wasm,
                    staged_room,
                    staged_crypto,
                })
            })
            .clone()
    }

    fn cluster(
        &self,
        peers: &[&str],
        genesis: &[&str],
        seed: u64,
        cfg: ClusterConfig,
    ) -> Result<SteppedCluster, String> {
        SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
            room_wasm: self.room_wasm.clone(),
            crypto_wasm: self.crypto_wasm.clone(),
            peers: peers.iter().map(|s| (*s).to_string()).collect(),
            genesis: genesis.iter().map(|s| (*s).to_string()).collect(),
            seed,
            cfg,
            engine: Some(self.engine.clone()),
            staged_room: Some(self.staged_room.clone()),
            staged_crypto: Some(self.staged_crypto.clone()),
        })
        .map_err(|e| format!("init encrypted cluster failed: {e}"))
    }
}

fn encrypted_small_cfg() -> ClusterConfig {
    ClusterConfig {
        chunk_min: 16,
        chunk_max: 65_536,
        adv_min_ms: 500,
        intro_min_ms: 500,
        ..ClusterConfig::encrypted_default(false)
    }
}

fn recover_encrypted_peer(cluster: &mut SteppedCluster, peer: &str, mode: CrashRestartMode) -> Result<(), String> {
    if let Some(rt) = cluster.peer_runtime(peer) {
        rt.clear_await_hook();
    }
    match mode {
        CrashRestartMode::ModRestart => {
            // Let Stroma's own ModRestart (10ms base backoff) re-instantiate keeping host state.
            let _ = cluster.advance_all_clocks(Duration::from_millis(500));
            let _ = cluster.step_all_quiescent();
            Ok(())
        }
        CrashRestartMode::ColdRestart => cluster
            .crash_restart(peer)
            .map_err(|e| format!("cold fresh-runtime crash_restart failed: {e}")),
    }
}

/// Decoded store snapshot for chunk-orphan and committed-chunk verification.
#[derive(Debug, Clone)]
struct ChunkStoreAudit {
    committed_atts: BTreeMap<EventId, AttachmentDesc>,
    chunk_entries: Vec<(EventId, u32)>,
}

/// Decoded pre-recovery staged chunk entry under `CHUNK_PREFIX` (`"chunk/"`).
#[derive(Debug, Clone)]
struct StagedChunk {
    att_id: EventId,
    idx: u32,
    bytes: Vec<u8>,
}

/// Audits a peer's room store under `"chunk/"` (`CHUNK_PREFIX`) and `"log/"` (`LOG_PREFIX`).
///
/// Rejects:
/// - corrupt persisted `"log/"` entries,
/// - malformed `"chunk/"` keys,
/// - any `"chunk/"` entry whose attachment is in `unreadable_atts`,
/// - any `"chunk/"` entry with no matching committed attachment in `"log/"` (orphan), or
/// - any `"chunk/"` entry with `idx >= desc.n_chunks`.
fn audit_store_chunks(
    store: &RoomMemStore,
    unreadable_atts: &BTreeSet<EventId>,
    label: &str,
) -> Result<ChunkStoreAudit, String> {
    let mut committed_atts: BTreeMap<EventId, AttachmentDesc> = BTreeMap::new();
    for (key, raw) in store.scan_prefix(LOG_PREFIX) {
        let entry = funga_trametes::decode_versioned::<PersistedLogEntry>(&key, &raw)
            .map_err(|e| format!("{label}: failed to decode persisted log entry `{key}`: {e}"))?;
        let ev = entry.into_event();
        if let Some(desc) = ev.attachment_desc() {
            committed_atts.insert(ev.id(), desc.clone());
        }
    }

    let mut chunk_entries: Vec<(EventId, u32)> = Vec::new();
    for key in store.list_prefix(CHUNK_PREFIX) {
        let Some((att_id, idx)) = parse_chunk_entry_key(CHUNK_PREFIX, &key) else {
            return Err(format!("{label}: malformed `{CHUNK_PREFIX}` key in store: `{key}`"));
        };
        if unreadable_atts.contains(&att_id) {
            return Err(format!(
                "{label}: unreadable attachment {att_id:?} still has stored chunk `{key}`"
            ));
        }
        let Some(desc) = committed_atts.get(&att_id) else {
            return Err(format!(
                "{label}: orphan chunk `{key}` left in store with no committed log entry for {att_id:?}"
            ));
        };
        if u64::from(idx) >= desc.n_chunks {
            return Err(format!(
                "{label}: out-of-range chunk `{key}` (idx={idx} >= n_chunks={})",
                desc.n_chunks
            ));
        }
        chunk_entries.push((att_id, idx));
    }

    Ok(ChunkStoreAudit {
        committed_atts,
        chunk_entries,
    })
}

fn scan_staged_chunks(store: &RoomMemStore, label: &str) -> Result<Vec<StagedChunk>, String> {
    let mut out = Vec::new();
    for (key, raw) in store.scan_prefix(CHUNK_PREFIX) {
        let Some((att_id, idx)) = parse_chunk_entry_key(CHUNK_PREFIX, &key) else {
            return Err(format!("{label}: malformed staged `{CHUNK_PREFIX}` key `{key}`"));
        };
        let chunk = funga_trametes::decode_versioned::<PersistedChunk>(&key, &raw)
            .map_err(|e| format!("{label}: failed to decode staged chunk `{key}`: {e}"))?;
        out.push(StagedChunk {
            att_id,
            idx,
            bytes: chunk.bytes,
        });
    }
    Ok(out)
}

/// Owner identity for `AttKeyNonceAudit`: separates uncommitted pre-crash attachment attempts
/// from committed `EventId`s even when a retry reuses the same `(sender, seq)`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum AttOwner {
    Committed(EventId),
    UncommittedPreCrash(EventId),
}

type AkNonceKey = ([u8; 32], [u8; 12]);
type AkNonceVal = (AttOwner, Vec<u8>);

/// Tracks attachment encryption keys (`ak` decoded from `AttachmentDesc.key_ref`) and
/// `(ak, nonce)` pairs (`nonce = 0x00000000 || u64be(idx)`) across attachments and crashed-and-
/// retried sends to guarantee zero `ak` reuse and zero `(ak, nonce)` reuse for distinct chunks.
#[derive(Debug, Default)]
struct AttKeyNonceAudit {
    ak_owner: BTreeMap<[u8; 32], AttOwner>,
    ak_nonce_to_ct: BTreeMap<AkNonceKey, AkNonceVal>,
}

impl AttKeyNonceAudit {
    fn record_ak(&mut self, ak: [u8; 32], owner: AttOwner, label: &str) -> Result<(), String> {
        if let Some(prev) = self.ak_owner.get(&ak) {
            if prev != &owner {
                return Err(format!(
                    "{label}: attachment key `ak` (`key_ref`) reused across distinct attachments {prev:?} and {owner:?}"
                ));
            }
        } else {
            self.ak_owner.insert(ak, owner);
        }
        Ok(())
    }

    fn record_chunk_nonce(
        &mut self,
        ak: [u8; 32],
        idx: u32,
        owner: AttOwner,
        ciphertext: Vec<u8>,
        label: &str,
    ) -> Result<(), String> {
        let nonce = att_chunk_nonce(u64::from(idx));
        if let Some((prev_owner, prev_ct)) = self.ak_nonce_to_ct.get(&(ak, nonce)) {
            if prev_owner != &owner || prev_ct != &ciphertext {
                return Err(format!(
                    "{label}: `(ak, nonce)` reused for distinct chunk (idx={idx}, prev={prev_owner:?}, cur={owner:?})"
                ));
            }
        } else {
            self.ak_nonce_to_ct.insert((ak, nonce), (owner, ciphertext));
        }
        Ok(())
    }

    /// Record pre-recovery staged chunks from an uncommitted crashed `SendAttachment` attempt.
    fn record_uncommitted_pre_crash(
        &mut self,
        ak: [u8; 32],
        staged: &[StagedChunk],
        label: &str,
    ) -> Result<(), String> {
        for ch in staged {
            let owner = AttOwner::UncommittedPreCrash(ch.att_id.clone());
            self.record_ak(ak, owner.clone(), label)?;
            self.record_chunk_nonce(ak, ch.idx, owner, ch.bytes.clone(), label)?;
        }
        Ok(())
    }

    /// Audit all committed attachments and their stored `"chunk/"` ciphertexts in `store`.
    fn audit_store(
        &mut self,
        store: &RoomMemStore,
        unreadable_atts: &BTreeSet<EventId>,
        label: &str,
    ) -> Result<ChunkStoreAudit, String> {
        let audit = audit_store_chunks(store, unreadable_atts, label)?;
        let mut att_aks: BTreeMap<EventId, [u8; 32]> = BTreeMap::new();
        for (att_id, desc) in &audit.committed_atts {
            let ak = hex_decode_32(&desc.key_ref).map_err(|e| {
                format!(
                    "{label}: committed attachment {att_id:?} has invalid `key_ref` (`{}`): {e}",
                    desc.key_ref
                )
            })?;
            self.record_ak(ak, AttOwner::Committed(att_id.clone()), label)?;
            att_aks.insert(att_id.clone(), ak);
        }

        for (key, raw) in store.scan_prefix(CHUNK_PREFIX) {
            let Some((att_id, idx)) = parse_chunk_entry_key(CHUNK_PREFIX, &key) else {
                return Err(format!("{label}: malformed `{CHUNK_PREFIX}` key `{key}`"));
            };
            let ak = att_aks
                .get(&att_id)
                .copied()
                .ok_or_else(|| format!("{label}: chunk `{key}` missing committed `key_ref` for {att_id:?}"))?;
            let chunk = funga_trametes::decode_versioned::<PersistedChunk>(&key, &raw)
                .map_err(|e| format!("{label}: failed to decode chunk `{key}`: {e}"))?;
            self.record_chunk_nonce(ak, idx, AttOwner::Committed(att_id), chunk.bytes, label)?;
        }

        Ok(audit)
    }

    fn distinct_ak_count(&self) -> usize {
        self.ak_owner.len()
    }

    fn distinct_ak_nonce_count(&self) -> usize {
        self.ak_nonce_to_ct.len()
    }
}

/// Inspects every `FORM_SEALED` wire frame ever sent in the cluster and asserts zero HPKE `enc`
/// reuse across distinct ciphertexts, zero `store_corrupt`, and zero `replayed_advert` from
/// honest traffic.
fn assert_crypto_safety_and_convergence(cluster: &SteppedCluster, label: &str) -> Result<(), String> {
    let mut enc_to_ct: BTreeMap<[u8; 32], Vec<u8>> = BTreeMap::new();
    let mut sealed_frames = 0usize;
    for f in cluster.sent_wire_frames() {
        let body = &f.envelope.sealed_body;
        if body.first() == Some(&FORM_SEALED)
            && let Some(enc_slice) = body.get(1..33)
            && let Some(ct_slice) = body.get(33..)
        {
            let mut enc = [0u8; 32];
            enc.copy_from_slice(enc_slice);
            let ct = ct_slice.to_vec();
            sealed_frames = sealed_frames.saturating_add(1);
            if let Some(prev_ct) = enc_to_ct.get(&enc) {
                ensure_eq(
                    prev_ct,
                    &ct,
                    &format!("{label}: HPKE ephemeral `enc` reused with different ciphertext"),
                )?;
            } else {
                enc_to_ct.insert(enc, ct);
            }
        }
    }
    ensure(
        sealed_frames > 0,
        format!("{label}: expected at least 1 real FORM_SEALED wire frame"),
    )?;

    let snap = cluster.snap().map_err(|e| format!("{label}: snap failed: {e}"))?;
    let mut by_id: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut joined_sig: Option<(String, Vec<String>)> = None;

    for (peer, ps) in &snap.peers {
        ensure(
            ps.debug.store_corrupt.is_none(),
            format!(
                "{label}: peer {peer} latched store_corrupt: {:?}",
                ps.debug.store_corrupt
            ),
        )?;
        if let Some(ref c) = ps.crypto {
            ensure_eq(
                &c.counters.replayed_advert,
                &0,
                &format!("{label}: advert (inc, ctr) monotonicity violated on {peer}"),
            )?;
        }
        for e in &ps.shown {
            if !e.text.is_empty() {
                by_id
                    .entry(format!("{}#{}", e.id.sender, e.id.seq))
                    .or_default()
                    .insert(peer.clone(), e.text.clone());
            }
        }
        if ps.roster.get(peer) == Some(&PeerStatus::J) {
            let sig: Vec<String> = ps
                .shown
                .iter()
                .map(|e| format!("{}#{}={}", e.id.sender, e.id.seq, e.text))
                .collect();
            if let Some((ref first_p, ref first_s)) = joined_sig {
                ensure_eq(
                    &sig,
                    first_s,
                    &format!("{label}: joined peer {peer} diverged from {first_p}"),
                )?;
            } else {
                joined_sig = Some((peer.clone(), sig));
            }
        }
    }
    for (id, map) in &by_id {
        let mut texts: Vec<&String> = map.values().collect();
        texts.dedup();
        ensure_eq(&texts.len(), &1, &format!("{label}: equivocation on {id}: {map:?}"))?;
    }
    Ok(())
}

/// Post-recovery check: both the crashed peer and a healthy peer send fresh messages,
/// run anti-entropy catch-up, and converge cleanly with zero crypto safety violations.
fn extended_post_recovery_verify(
    cluster: &mut SteppedCluster,
    room: &str,
    peer_crashed: &str,
    peer_other: &str,
    label: &str,
) -> Result<(), String> {
    cluster
        .advance_mono(None, 2_000)
        .map_err(|e| format!("{label}: advance mono failed: {e}"))?;
    let _ = cluster.send(room, peer_crashed, &format!("post-crashed-{label}"), None);
    let r_other = cluster
        .send(room, peer_other, &format!("post-other-{label}"), None)
        .map_err(|e| format!("{label}: other peer post-recovery send failed: {e}"))?;
    ensure(
        matches!(r_other, CmdOutcome::Recorded { .. }),
        format!("{label}: healthy peer post-recovery send must succeed, got {r_other:?}"),
    )?;
    cluster.pull_all().map_err(|e| format!("{label}: pull failed: {e}"))?;
    cluster
        .advance_mono(None, 2_000)
        .map_err(|e| format!("{label}: advance mono 2 failed: {e}"))?;
    cluster
        .settle(5)
        .map_err(|e| format!("{label}: settle post-recovery failed: {e}"))?;
    assert_crypto_safety_and_convergence(cluster, label)
}

/// Sweeps every await point of `"crypto"` handlers under both `ModRestart` and `ColdRestart`:
/// 1. `RotateKey` (atomic old-secret deletion)
/// 2. `CryptoRoomSend` (HPKE sealing and durable `sealed_count` -> zero `enc` reuse)
/// 3. `WireRecvRaw(KeyAnnounce)` (durable `kn` update)
/// 4. `WireRecvRaw(Advert)` (durable `adv_seen` monotonicity)
/// 5. `WireRecvRaw(Events)` (HPKE open, Ed25519 verify, and plain delivery)
#[test]
fn test_crypto_module_await_sweeps_both_restarts() -> Result<(), String> {
    let stages = SharedStages::load()?;
    for seed_round in 0..sweep_seeds() {
        run_crypto_module_await_sweeps_both_restarts(&stages, (seed_round as u64).wrapping_mul(1000))?;
    }
    Ok(())
}

fn run_crypto_module_await_sweeps_both_restarts(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    // 1. Crypto::RotateKey (atomic old-secret deletion)
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7001 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.rotate_key(&a, false);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7001 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            // Capture a frame sealed by B to A's epoch-0 key before rotation.
            c.send(&r1, &b, "sealed-to-epoch0", None)
                .map_err(|e| format!("b send e0 failed: {e}"))?;
            let old_e0_fid = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst == a && f.envelope.sealed_body.first() == Some(&FORM_SEALED))
                .ok_or_else(|| "missing epoch-0 frame".to_string())?
                .fid;
            c.net_drop(old_e0_fid).map_err(|e| format!("drop orig failed: {e}"))?;

            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.rotate_key(&a, false);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("RotateKey[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &a, mode)?;

            let cur_ep = c
                .peer_public_info(&a)
                .ok_or_else(|| "missing A public_info".to_string())?
                .enc_epoch;
            if cur_ep == 0 {
                // Crashed before durable write -> rotate cleanly now.
                let ep1 = c
                    .rotate_key(&a, false)
                    .map_err(|e| format!("retry rotate failed: {e}"))?;
                ensure_eq(&ep1, &1, "retry rotate epoch")?;
            } else {
                ensure_eq(&cur_ep, &1, "post-crash rotated epoch")?;
            }
            // Epoch-0 key must be permanently gone; frame sealed to epoch 0 must fail.
            let old_e0_copy = c
                .replay_frame(old_e0_fid)
                .map_err(|e| format!("replay epoch-0 frame after recovery failed: {e}"))?
                .ok_or_else(|| "missing replay fid".to_string())?;
            let undec_before = c
                .peer_crypto_debug(&a)
                .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
                .unwrap_or(0);
            let delivered = c
                .net_deliver(old_e0_copy, false)
                .map_err(|e| format!("deliver old epoch-0 frame failed: {e}"))?;
            ensure(delivered, "old epoch-0 frame must be delivered to A")?;
            let undec_after = c
                .peer_crypto_debug(&a)
                .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
                .unwrap_or(0);
            ensure_eq(
                &undec_after,
                &undec_before.saturating_add(1),
                &format!("RotateKey[{mode:?}/{k}]: old epoch-0 secret key must be deleted"),
            )?;

            // Broadcast epoch 1 and verify bidirectional encrypted messaging.
            c.settle(4).map_err(|e| format!("settle KA failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RotateKey-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Crypto RotateKey sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Crypto RotateKey sweep must discover await points and crash all",
    )?;

    // 2. Crypto::RoomSend (HPKE seal and durable sealed_count)
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7002 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.send(&r1, &a, "crypto-send-check", None);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7002 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.send(&r1, &a, "crypto-send-crash", None);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("CryptoSend[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("CryptoSend-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Crypto RoomSend sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Crypto RoomSend sweep must discover await points and crash all",
    )?;

    // 3. Crypto::WireRecvRaw(KeyAnnounce) (durable kn write)
    let setup_ka = || -> Result<(SteppedCluster, String, String, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7003 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let _ = c.rotate_key(&a, false).map_err(|e| format!("rotate A failed: {e}"))?;
        let fid = c
            .net_list()
            .into_iter()
            .find(|f| f.envelope.dst == b)
            .ok_or_else(|| "missing KA frame".to_string())?
            .fid;
        Ok((c, a, b, fid))
    };
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, fid) = setup_ka()?;
            peer_rt(&c0, &b)?.clear_await_points();
            let _ = c0.net_deliver(fid, false);
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, a, b, fid) = setup_ka()?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.net_deliver(fid, false);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("CryptoRecvKA[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &b, mode)?;
            // Re-broadcast KA if crashed before durable write, then verify encrypted convergence.
            let _ = c.rotate_key(&a, false).map_err(|e| format!("A rotate 2 failed: {e}"))?;
            c.settle(4).map_err(|e| format!("settle failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &format!("CryptoRecvKA-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Crypto WireRecvRaw(KA) sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Crypto WireRecvRaw(KA) sweep must discover await points and crash all",
    )?;

    // 4. Crypto::WireRecvRaw(Advert) (durable adv_seen monotonic counter)
    let setup_adv = || -> Result<(SteppedCluster, String, String, String, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7004 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        c.advance_mono(None, 2_000).map_err(|e| format!("mono failed: {e}"))?;
        c.catchup(&r1, &a, &b).map_err(|e| format!("A catchup failed: {e}"))?;
        let fid = c
            .net_list()
            .into_iter()
            .find(|f| f.envelope.dst == b && f.envelope.sealed_body.first() == Some(&FORM_SEALED))
            .ok_or_else(|| "missing Advert frame".to_string())?
            .fid;
        Ok((c, a, b, r1, fid))
    };
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, _, fid) = setup_adv()?;
            peer_rt(&c0, &b)?.clear_await_points();
            let _ = c0.net_deliver(fid, false);
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, a, b, r1, fid) = setup_adv()?;
            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.net_deliver(fid, false);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("CryptoRecvAdv[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &b, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &format!("CryptoRecvAdv-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Crypto WireRecvRaw(Advert) sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Crypto WireRecvRaw(Advert) sweep must discover await points and crash all",
    )?;

    // 5. Crypto::WireRecvRaw(Events)
    let setup_ev = || -> Result<(SteppedCluster, String, String, String, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7005 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        c.send(&r1, &a, "inbound-sealed-ev", None)
            .map_err(|e| format!("send failed: {e}"))?;
        let fid = c
            .net_list()
            .into_iter()
            .find(|f| f.envelope.dst == b)
            .ok_or_else(|| "missing ev frame".to_string())?
            .fid;
        Ok((c, a, b, r1, fid))
    };
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, _, fid) = setup_ev()?;
            peer_rt(&c0, &b)?.clear_await_points();
            let _ = c0.net_deliver(fid, false);
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let (mut c, a, b, r1, fid) = setup_ev()?;
            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.net_deliver(fid, false);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("CryptoRecvEv[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &b, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &format!("CryptoRecvEv-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Crypto WireRecvRaw(Events) sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Crypto WireRecvRaw(Events) sweep must discover await points and crash all",
    )?;
    Ok(())
}

/// Sweeps every await point of `"room-*"` handlers (log, membership, sealed attachment, presence,
/// unreadable cleanup) with real `chat_crypto.wasm` active under both `ModRestart` and
/// `ColdRestart`, asserting zero HPKE `enc` reuse, zero `(ak, nonce)` reuse, orphan chunk
/// cleanup under `"chunk/"`, and post-recovery convergence.
#[test]
fn test_room_module_await_sweeps_encrypted_both_restarts() -> Result<(), String> {
    let stages = SharedStages::load()?;
    for seed_round in 0..sweep_seeds() {
        let seed_off = (seed_round as u64).wrapping_mul(1000);
        let s1 = stages.clone();
        let s2 = stages.clone();
        let (r1, r2) = std::thread::scope(|s| {
            let h1 = s.spawn(move || run_room_sweeps_group_a(&s1, seed_off));
            let h2 = s.spawn(move || run_room_sweeps_group_b(&s2, seed_off));
            (
                h1.join()
                    .unwrap_or_else(|_| Err("room sweeps group A panicked".to_string())),
                h2.join()
                    .unwrap_or_else(|_| Err("room sweeps group B panicked".to_string())),
            )
        });
        r1?;
        r2?;
    }
    Ok(())
}

fn room_inst_for(stages: &SharedStages, peers: &[&str], genesis: &[&str], seed: u64) -> Result<String, String> {
    let tmp = stages.cluster(peers, genesis, seed, encrypted_small_cfg())?;
    let inst = room_instance_name(tmp.main_room_id());
    tmp.shutdown();
    Ok(inst)
}

fn run_room_sweeps_group_a(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    // 1. Room::Send (with real Ed25519 sign and HPKE seal)
    let inst1 = room_inst_for(stages, &["A", "B"], &["A", "B"], 7101 + seed_off)?;
    let rep = crash_sweep_await_points(
        &inst1,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7101 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.send(&r1, &a, "enc-room-send", None);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7101 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.send(&r1, &a, "enc-room-send", None);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("RoomSend[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RoomSend-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room Send sweep failed: {e}"))?;
    ensure(
        rep.discovered_indices.len() >= 4 && rep.all_crashed(),
        "Room Send sweep must discover >= 4 await points and crash all",
    )?;

    // 2. Room::Invite and Leave
    let inst2 = room_inst_for(stages, &["A", "B", "C"], &["A", "B"], 7102 + seed_off)?;
    let rep = crash_sweep_await_points(
        &inst2,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B", "C"], &["A", "B"], 7102 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            let cp = peer_at(&c0, 2, "C")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.invite(&r1, &a, &cp);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = stages.cluster(&["A", "B", "C"], &["A", "B"], 7102 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let cp = peer_at(&c, 2, "C")?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.invite(&r1, &a, &cp);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("RoomInvite[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RoomInvite-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room Invite sweep failed: {e}"))?;
    ensure(
        rep.discovered_indices.len() >= 4 && rep.all_crashed(),
        "Room Invite sweep must discover >= 4 await points and crash all",
    )?;

    let inst3 = room_inst_for(stages, &["A", "B", "C"], &["A", "B", "C"], 7103 + seed_off)?;
    let rep = crash_sweep_await_points(
        &inst3,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(
                &["A", "B", "C"],
                &["A", "B", "C"],
                7103 + seed_off,
                encrypted_small_cfg(),
            )?;
            let cp = peer_at(&c0, 2, "C")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &cp)?.clear_await_points();
            let _ = c0.leave(&r1, &cp);
            let pts = peer_rt(&c0, &cp)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let mut c = stages.cluster(
                &["A", "B", "C"],
                &["A", "B", "C"],
                7103 + seed_off,
                encrypted_small_cfg(),
            )?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let cp = peer_at(&c, 2, "C")?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &cp)?.set_await_hook(hook);
            let _ = c.leave(&r1, &cp);
            ensure(
                fired.load(Ordering::SeqCst),
                format!("RoomLeave[{mode:?}/{k}] must fire"),
            )?;
            recover_encrypted_peer(&mut c, &cp, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RoomLeave-{mode:?}-{k}"))?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room Leave sweep failed: {e}"))?;
    ensure(
        rep.discovered_indices.len() >= 4 && rep.all_crashed(),
        "Room Leave sweep must discover >= 4 await points and crash all",
    )?;
    Ok(())
}

fn run_room_sweeps_group_b(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    // 3. Room::SendAttachment (fresh `ak`, `(ak, nonce)` non-reuse, and `chunk/` orphan cleanup)
    // Stored `chunk_size = 64` -> `plain_piece = 64 - 16 = 48` B/chunk:
    // `att1` (192 B plain) = 4 chunks (48 B plain + 16 B tag = 64 B stored each),
    // `att2` (128 B plain) = 3 chunks (48 + 48 + 32 B plain).
    let payload = vec![0x5au8; 192];
    const ATT1_PLAIN_PIECE: usize = 48;
    const ATT1_CHUNKS: usize = 4;
    const ATT2_CHUNKS: usize = 3;
    let inst4 = room_inst_for(stages, &["A", "B"], &["A", "B"], 7104 + seed_off)?;
    let baseline_att1_ak: Arc<Mutex<Option<[u8; 32]>>> = Arc::new(Mutex::new(None));
    let cleaned_staged_orphan_runs = Arc::new(AtomicUsize::new(0));
    let committed_att1_runs = Arc::new(AtomicUsize::new(0));
    let verified_distinct_retry_runs = Arc::new(AtomicUsize::new(0));

    let baseline_ak_disc = baseline_att1_ak.clone();
    let baseline_ak_run = baseline_att1_ak.clone();
    let cleaned_cnt = cleaned_staged_orphan_runs.clone();
    let committed_cnt = committed_att1_runs.clone();
    let distinct_retry_cnt = verified_distinct_retry_runs.clone();

    let rep = crash_sweep_await_points(
        &inst4,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7104 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.send_attachment(
                &r1,
                &a,
                SendAttachmentArgs {
                    text: "enc-att-sweep".into(),
                    reply: None,
                    data: payload.clone(),
                    chunk_size: 64,
                    name: "enc.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            );
            let a_store = c0
                .peer_store(&r1, &a)
                .ok_or_else(|| "discovery A store missing".to_string())?;
            let disc_audit = audit_store_chunks(&a_store, &BTreeSet::new(), "SendAtt-discovery")?;
            ensure_eq(
                &disc_audit.committed_atts.len(),
                &1,
                "SendAtt discovery must commit att1",
            )?;
            ensure_eq(
                &disc_audit.chunk_entries.len(),
                &ATT1_CHUNKS,
                "SendAtt discovery must persist 4 `chunk/` entries",
            )?;
            let desc1 = disc_audit
                .committed_atts
                .values()
                .next()
                .ok_or_else(|| "missing discovery att1 desc".to_string())?;
            let ak1 = hex_decode_32(&desc1.key_ref).map_err(|e| format!("discovery att1 invalid key_ref: {e}"))?;
            if let Ok(mut guard) = baseline_ak_disc.lock() {
                *guard = Some(ak1);
            } else {
                return Err("baseline_att1_ak mutex poisoned".to_string());
            }
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("SendAttachment[{mode:?}/{k}]");
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7104 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            let room_bytes = hex_decode_32(&r1).map_err(|e| format!("{run_label}: invalid room id hex: {e}"))?;
            let base_ak1 = baseline_ak_run
                .lock()
                .map_err(|_| format!("{run_label}: baseline_att1_ak mutex poisoned"))?
                .ok_or_else(|| format!("{run_label}: baseline_att1_ak not populated"))?;

            peer_rt(&c, &a)?.set_await_hook(hook);
            let r1_out = c.send_attachment(
                &r1,
                &a,
                SendAttachmentArgs {
                    text: "enc-att-sweep".into(),
                    reply: None,
                    data: payload.clone(),
                    chunk_size: 64,
                    name: "enc.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            );
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;

            // Snapshot any pre-recovery staged `"chunk/"` entries before boot cleanup runs.
            let a_store_pre = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A pre-recovery store missing"))?;
            let pre_crash_chunks = scan_staged_chunks(&a_store_pre, &format!("{run_label}-pre"))?;

            recover_encrypted_peer(&mut c, &a, mode)?;

            // Audit under `"chunk/"`: if the first attachment did not commit to log, all staged
            // `"chunk/"` entries must be deleted on boot (zero orphans); if it did commit, all
            // entries must be present and valid.
            let s_post_rec = c
                .snap()
                .map_err(|e| format!("{run_label}: snap post rec failed: {e}"))?;
            let first_committed = s_post_rec
                .peers
                .get(&a)
                .ok_or_else(|| format!("{run_label}: missing peer A in snap"))?
                .shown
                .iter()
                .any(|e| e.text == "enc-att-sweep");
            let a_store_post_rec = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A post-recovery store missing"))?;
            let post_rec_audit =
                audit_store_chunks(&a_store_post_rec, &BTreeSet::new(), &format!("{run_label}-post-rec"))?;
            let mut key_nonce_audit = AttKeyNonceAudit::default();

            if !first_committed {
                ensure(
                    r1_out.is_err(),
                    format!("{run_label}: Recorded attachment missing on A"),
                )?;
                ensure(
                    post_rec_audit.committed_atts.is_empty(),
                    format!(
                        "{run_label}: uncommitted crash left committed att(s) in log: {:?}",
                        post_rec_audit.committed_atts.keys().collect::<Vec<_>>()
                    ),
                )?;
                ensure(
                    post_rec_audit.chunk_entries.is_empty(),
                    format!(
                        "{run_label}: orphan `{CHUNK_PREFIX}` entries left after uncommitted crash: {:?}",
                        post_rec_audit.chunk_entries
                    ),
                )?;
                if !pre_crash_chunks.is_empty() {
                    // Non-vacuity: verify the crashed run staged `"chunk/"` entries sealed
                    // under `base_ak1`, and boot cleanup deleted them all.
                    for ch in &pre_crash_chunks {
                        let opened = att_open_chunk(
                            &base_ak1,
                            &room_bytes,
                            u64::from(ch.idx),
                            ATT1_CHUNKS as u64,
                            &ch.bytes,
                        )
                        .map_err(|e| {
                            format!(
                                "{run_label}: pre-crash staged chunk idx={} failed open under baseline ak1: {e}",
                                ch.idx
                            )
                        })?;
                        ensure_eq(
                            &opened,
                            &vec![0x5au8; ATT1_PLAIN_PIECE],
                            &format!("{run_label}: pre-crash chunk plaintext mismatch"),
                        )?;
                    }
                    key_nonce_audit.record_uncommitted_pre_crash(
                        base_ak1,
                        &pre_crash_chunks,
                        &format!("{run_label}-pre-crash"),
                    )?;
                    cleaned_cnt.fetch_add(1, Ordering::SeqCst);
                }
            } else {
                ensure_eq(
                    &post_rec_audit.committed_atts.len(),
                    &1,
                    &format!("{run_label}: committed att1 must appear in log/"),
                )?;
                ensure_eq(
                    &post_rec_audit.chunk_entries.len(),
                    &ATT1_CHUNKS,
                    &format!("{run_label}: committed att1 must retain all {ATT1_CHUNKS} `{CHUNK_PREFIX}` entries"),
                )?;
                committed_cnt.fetch_add(1, Ordering::SeqCst);
            }

            // Send a second attachment after recovery; must use fresh `ak` and complete on B.
            let payload2 = vec![0xa5u8; 128];
            let att2_id = match c
                .send_attachment(
                    &r1,
                    &a,
                    SendAttachmentArgs {
                        text: "enc-att-post-recovery".into(),
                        reply: None,
                        data: payload2.clone(),
                        chunk_size: 64,
                        name: "enc-2.bin".into(),
                        mime: "application/octet-stream".into(),
                    },
                )
                .map_err(|e| format!("{run_label}: send att2 failed: {e}"))?
            {
                CmdOutcome::Recorded { id, .. } => id,
                other => {
                    return Err(format!("{run_label}: unexpected send att2 outcome: {other:?}"));
                }
            };
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RoomSendAtt-{mode:?}-{k}"))?;
            let fetched_att2 = c
                .att_fetch(&r1, &b, att2_id.clone())
                .map_err(|e| format!("{run_label}: fetch att2 failed: {e}"))?;
            ensure_eq(
                &fetched_att2,
                &Some(payload2),
                &format!("{run_label}: post-recovery sealed attachment must decrypt byte-exact on B"),
            )?;

            // Audit `"chunk/"` entries and `(ak, nonce)` / `key_ref` non-reuse across A and B
            // (including against pre-crash uncommitted `att1`).
            let expected_atts = if first_committed { 2usize } else { 1usize };
            let expected_chunks = if first_committed {
                ATT1_CHUNKS.saturating_add(ATT2_CHUNKS)
            } else {
                ATT2_CHUNKS
            };
            let a_store_final = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: final A store missing"))?;
            let b_store_final = c
                .peer_store(&r1, &b)
                .ok_or_else(|| format!("{run_label}: final B store missing"))?;
            let a_final_audit =
                key_nonce_audit.audit_store(&a_store_final, &BTreeSet::new(), &format!("{run_label}-A-final"))?;
            let b_final_audit =
                key_nonce_audit.audit_store(&b_store_final, &BTreeSet::new(), &format!("{run_label}-B-final"))?;
            ensure_eq(
                &a_final_audit.committed_atts.len(),
                &expected_atts,
                &format!("{run_label}: A final committed attachment count"),
            )?;
            ensure_eq(
                &a_final_audit.chunk_entries.len(),
                &expected_chunks,
                &format!("{run_label}: A final `{CHUNK_PREFIX}` entry count"),
            )?;
            ensure_eq(
                &b_final_audit.committed_atts.len(),
                &expected_atts,
                &format!("{run_label}: B final committed attachment count"),
            )?;
            ensure_eq(
                &b_final_audit.chunk_entries.len(),
                &expected_chunks,
                &format!("{run_label}: B final `{CHUNK_PREFIX}` entry count"),
            )?;

            let att2_desc = a_final_audit
                .committed_atts
                .get(&att2_id)
                .ok_or_else(|| format!("{run_label}: att2 missing from A committed_atts"))?;
            let att2_ak =
                hex_decode_32(&att2_desc.key_ref).map_err(|e| format!("{run_label}: att2 invalid key_ref: {e}"))?;

            if !first_committed && !pre_crash_chunks.is_empty() {
                // Direct cryptographic check: retried att2's `ak` must not decrypt crashed att1 chunks.
                ensure(
                    att2_ak != base_ak1,
                    format!("{run_label}: retried att2 reused crashed att1's `ak`"),
                )?;
                for ch in &pre_crash_chunks {
                    ensure(
                        att_open_chunk(&att2_ak, &room_bytes, u64::from(ch.idx), ATT1_CHUNKS as u64, &ch.bytes)
                            .is_err(),
                        format!(
                            "{run_label}: retried att2 `ak` decrypted pre-crash chunk idx={}",
                            ch.idx
                        ),
                    )?;
                }
                ensure(
                    key_nonce_audit.distinct_ak_count() >= 2,
                    format!("{run_label}: expected >= 2 distinct `ak`s (pre-crash att1 + att2)"),
                )?;
                distinct_retry_cnt.fetch_add(1, Ordering::SeqCst);
            } else if !first_committed && mode == CrashRestartMode::ColdRestart {
                // ColdRestart advances RNG seed so retried att2 also draws a fresh `ak` != base_ak1.
                ensure(
                    att2_ak != base_ak1,
                    format!("{run_label}: ColdRestart retried att2 reused baseline `ak1`"),
                )?;
                distinct_retry_cnt.fetch_add(1, Ordering::SeqCst);
            } else if first_committed {
                ensure_eq(
                    &key_nonce_audit.distinct_ak_count(),
                    &2,
                    &format!("{run_label}: committed att1 and att2 must have 2 distinct `ak`s"),
                )?;
                ensure_eq(
                    &key_nonce_audit.distinct_ak_nonce_count(),
                    &ATT1_CHUNKS.saturating_add(ATT2_CHUNKS),
                    &format!(
                        "{run_label}: committed att1+att2 must have {} distinct `(ak, nonce)` pairs",
                        ATT1_CHUNKS.saturating_add(ATT2_CHUNKS)
                    ),
                )?;
                distinct_retry_cnt.fetch_add(1, Ordering::SeqCst);
            }

            if first_committed {
                let s = c.snap().map_err(|e| format!("{run_label}: snap failed: {e}"))?;
                let e1 = s
                    .peers
                    .get(&b)
                    .ok_or_else(|| format!("{run_label}: missing B in snap"))?
                    .shown
                    .iter()
                    .find(|e| e.text == "enc-att-sweep")
                    .ok_or_else(|| format!("{run_label}: committed att1 missing on B"))?;
                let fetched_att1 = c
                    .att_fetch(&r1, &b, e1.id.clone())
                    .map_err(|e| format!("{run_label}: fetch att1 failed: {e}"))?;
                ensure_eq(
                    &fetched_att1,
                    &Some(payload.clone()),
                    &format!("{run_label}: committed att1 must decrypt byte-exact on B"),
                )?;
            }
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room SendAttachment sweep failed: {e}"))?;
    ensure(
        rep.discovered_indices.len() >= 6 && rep.all_crashed(),
        "Room SendAttachment sweep must discover >= 6 await points and crash all",
    )?;
    let n_cleaned = cleaned_staged_orphan_runs.load(Ordering::SeqCst);
    let n_committed = committed_att1_runs.load(Ordering::SeqCst);
    let n_distinct_retry = verified_distinct_retry_runs.load(Ordering::SeqCst);
    ensure(
        n_cleaned > 0,
        "non-vacuity: expected > 0 uncommitted SendAttachment crash runs with pre-crash `chunk/` entries cleaned on boot",
    )?;
    ensure(
        n_committed > 0,
        "non-vacuity: expected > 0 post-commit SendAttachment crash runs retaining `chunk/` entries",
    )?;
    ensure(
        n_distinct_retry > 0,
        "non-vacuity: expected > 0 SendAttachment crash-and-retry runs verifying distinct `ak` / `(ak, nonce)`",
    )?;

    // 4. Room::InboundChunk (sealed chunk decrypt, Merkle verify, and persist)
    let inst5 = room_inst_for(stages, &["A", "B"], &["A", "B"], 7105 + seed_off)?;
    let setup_chunk = || -> Result<(SteppedCluster, String, String, String, EventId, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7105 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        let att_id = match c
            .send_attachment(
                &r1,
                &a,
                SendAttachmentArgs {
                    text: "enc-in-chunk".into(),
                    reply: None,
                    data: vec![0x3cu8; 128],
                    chunk_size: 64,
                    name: "ic.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            )
            .map_err(|e| format!("send att failed: {e}"))?
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => return Err(format!("unexpected send att outcome: {other:?}")),
        };
        let mut chunk_fid = None;
        for _ in 0..40 {
            c.pull_all().map_err(|e| format!("pull failed: {e}"))?;
            if let Some(f) = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst == b && f.envelope.class == chat_proto::FrameClass::Bulk)
            {
                chunk_fid = Some(f.fid);
                break;
            }
            if let Some(f) = c.net_list().first().cloned() {
                let _ = c.net_deliver(f.fid, false);
            }
        }
        let fid = chunk_fid.ok_or_else(|| "missing bulk chunk frame to B".to_string())?;
        Ok((c, a, b, r1, att_id, fid))
    };
    let rep = crash_sweep_await_points(
        &inst5,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, _, _, cfid) = setup_chunk()?;
            peer_rt(&c0, &b)?.clear_await_points();
            let _ = c0.net_deliver(cfid, false);
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("InboundChunk[{mode:?}/{k}]");
            let (mut c, a, b, r1, att_id, cfid) = setup_chunk()?;
            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.net_deliver(cfid, false);
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            recover_encrypted_peer(&mut c, &b, mode)?;
            c.advance_mono(None, 30_000)
                .map_err(|e| format!("{run_label}: advance past timeout failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &format!("RoomInChunk-{mode:?}-{k}"))?;
            let fetched = c
                .att_fetch(&r1, &b, att_id)
                .map_err(|e| format!("{run_label}: fetch failed: {e}"))?;
            ensure_eq(
                &fetched,
                &Some(vec![0x3cu8; 128]),
                &format!("{run_label}: sealed attachment must complete & decrypt byte-exact"),
            )?;

            // Both A and B have 3 `"chunk/"` entries (128 B / 48 B plain), zero orphans, matching `(ak, nonce)`.
            let mut key_nonce_audit = AttKeyNonceAudit::default();
            let a_store = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A store missing"))?;
            let b_store = c
                .peer_store(&r1, &b)
                .ok_or_else(|| format!("{run_label}: B store missing"))?;
            let a_audit = key_nonce_audit.audit_store(&a_store, &BTreeSet::new(), &format!("{run_label}-A"))?;
            let b_audit = key_nonce_audit.audit_store(&b_store, &BTreeSet::new(), &format!("{run_label}-B"))?;
            ensure_eq(&a_audit.chunk_entries.len(), &3, &format!("{run_label}: A chunk count"))?;
            ensure_eq(&b_audit.chunk_entries.len(), &3, &format!("{run_label}: B chunk count"))?;
            ensure_eq(
                &key_nonce_audit.distinct_ak_count(),
                &1,
                &format!("{run_label}: shared att ak count"),
            )?;
            ensure_eq(
                &key_nonce_audit.distinct_ak_nonce_count(),
                &3,
                &format!("{run_label}: (ak, nonce) count"),
            )?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room InboundChunk sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Room InboundChunk sweep must discover await points and crash all",
    )?;

    // 5. Room::UnreadableCleanup (bad-key attachment -> unreadable, `chunk/` deletion, quota release)
    let inst6 = room_inst_for(stages, &["A", "B"], &["A", "B"], 7106 + seed_off)?;
    let setup_bad_att = || -> Result<(SteppedCluster, String, String, String, EventId, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7106 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        let bad_id = match c
            .room_debug_cmd(
                &r1,
                &a,
                RoomDebugCmd::SendAttachmentBad {
                    text: "sweep-bad-att".into(),
                    reply: None,
                    data: vec![0x88u8; 64],
                    chunk_size: 64,
                    name: "bad.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            )
            .map_err(|e| format!("SendAttBad failed: {e}"))?
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => return Err(format!("unexpected SendAttBad outcome: {other:?}")),
        };
        let mut bulk_fid = None;
        for _ in 0..40 {
            c.pull_all().map_err(|e| format!("pull failed: {e}"))?;
            if let Some(f) = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst == b && f.envelope.class == chat_proto::FrameClass::Bulk)
            {
                bulk_fid = Some(f.fid);
                break;
            }
            if let Some(f) = c.net_list().first().cloned() {
                let _ = c.net_deliver(f.fid, false);
            }
        }
        let fid = bulk_fid.ok_or_else(|| "missing bad bulk chunk".to_string())?;
        Ok((c, a, b, r1, bad_id, fid))
    };
    let rep = crash_sweep_await_points(
        &inst6,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, _, _, cfid) = setup_bad_att()?;
            peer_rt(&c0, &b)?.clear_await_points();
            let _ = c0.net_deliver(cfid, false);
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("RoomBadAtt[{mode:?}/{k}]");
            let (mut c, a, b, r1, bad_id, cfid) = setup_bad_att()?;
            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.net_deliver(cfid, false);
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            recover_encrypted_peer(&mut c, &b, mode)?;
            c.advance_mono(None, 30_000)
                .map_err(|e| format!("{run_label}: advance failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &format!("RoomBadAtt-{mode:?}-{k}"))?;
            let s = c.snap().map_err(|e| format!("{run_label}: snap failed: {e}"))?;
            let att = s
                .peers
                .get(&b)
                .ok_or_else(|| format!("{run_label}: missing B in snap"))?
                .shown
                .iter()
                .find(|e| e.id == bad_id)
                .and_then(|e| e.att.as_ref())
                .ok_or_else(|| format!("{run_label}: bad att not shown"))?;
            ensure_eq(
                &att.state,
                &AttDisplayState::Unreadable,
                &format!("{run_label}: bad att state"),
            )?;
            let b_used = c
                .peer_host(&b)
                .ok_or_else(|| format!("{run_label}: host B missing"))?
                .rooms
                .get(&r1)
                .ok_or_else(|| format!("{run_label}: room r1 missing on B"))?
                .reader
                .att
                .get()
                .ok()
                .flatten()
                .unwrap_or_default()
                .used;
            ensure_eq(&b_used, &0, &format!("{run_label}: B quota used after unreadable"))?;

            // Verify zero `"chunk/"` entries remain on B for the unreadable attachment,
            // while sender A retains its 2 staged `"chunk/"` entries (64 B / 48 B plain).
            let mut unreadable = BTreeSet::new();
            unreadable.insert(bad_id);
            let b_store = c
                .peer_store(&r1, &b)
                .ok_or_else(|| format!("{run_label}: B store missing"))?;
            let b_audit = audit_store_chunks(&b_store, &unreadable, &format!("{run_label}-B"))?;
            ensure(
                b_audit.chunk_entries.is_empty(),
                format!(
                    "{run_label}: unreadable attachment left `{CHUNK_PREFIX}` entries on B: {:?}",
                    b_audit.chunk_entries
                ),
            )?;
            let a_store = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A store missing"))?;
            let a_audit = audit_store_chunks(&a_store, &BTreeSet::new(), &format!("{run_label}-A"))?;
            ensure_eq(
                &a_audit.chunk_entries.len(),
                &2,
                &format!("{run_label}: sender A should still hold 2 `{CHUNK_PREFIX}` entries"),
            )?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room UnreadableCleanup sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Room UnreadableCleanup sweep must discover await points and crash all",
    )?;

    // 6. Room::SetPresence (sealed disp frames)
    let inst7 = room_inst_for(stages, &["A", "B"], &["A", "B"], 7107 + seed_off)?;
    let rep = crash_sweep_await_points(
        &inst7,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7107 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            let r1 = c0.main_room_id().to_string();
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.set_presence(&r1, &a, PresenceState::Online);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("RoomPres[{mode:?}/{k}]");
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7107 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.set_presence(&r1, &a, PresenceState::Online);
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            let _ = c
                .set_presence(&r1, &a, PresenceState::Away)
                .map_err(|e| format!("{run_label}: set Away failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &format!("RoomPres-{mode:?}-{k}"))?;
            let snap = c.snap().map_err(|e| format!("{run_label}: snap failed: {e}"))?;
            let b_pres = snap
                .peers
                .get(&b)
                .ok_or_else(|| format!("{run_label}: missing B in snap"))?
                .present
                .get(&a)
                .copied();
            ensure_eq(
                &b_pres,
                &Some(PresenceState::Away),
                &format!("{run_label}: B presence of A"),
            )?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room SetPresence sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "Room SetPresence sweep must discover await points and crash all",
    )?;
    Ok(())
}

fn synthetic_att_log_event(sender: &str, seq: u64, n_chunks: u64, key_ref: &str) -> (EventId, PersistedLogEntry) {
    let id = EventId::new(sender, seq);
    let ev = Event {
        hdr: EventHdr {
            kind: EventKind::Text,
            sender: sender.to_string(),
            seq,
            lam: seq,
            att: true,
            ..EventHdr::default()
        },
        body: Some(EventBody {
            salt: vec![0x11u8; 32],
            text: format!("att-{seq}"),
            attachment: Some(AttachmentDesc {
                root: [0x22u8; 32],
                size: n_chunks.saturating_mul(80),
                n_chunks,
                chunk_size: 80,
                name: format!("f-{seq}.bin"),
                mime: "application/octet-stream".to_string(),
                key_ref: key_ref.to_string(),
            }),
        }),
        ..Event::default()
    };
    let rec = PersistedLogEntry::from_event(ev, Some(seq.saturating_add(1)));
    (id, rec)
}

fn put_synthetic_chunk(store: &RoomMemStore, id: &EventId, idx: u32, ct: Vec<u8>) -> String {
    let key = chunk_entry_key(id, idx);
    let raw = funga_trametes::encode_versioned(&PersistedChunk {
        bytes: ct,
        proof: Vec::new(),
    });
    store.put(&key, raw);
    key
}

/// Negative-control check for `audit_store_chunks`:
/// verifies the `"chunk/"` audit passes on a clean store and fails when violated by:
/// 1. a planted uncommitted orphan `"chunk/"` key,
/// 2. an out-of-range `"chunk/"` index (`idx >= n_chunks`),
/// 3. a leftover `"chunk/"` entry for an unreadable attachment, or
/// 4. a malformed `"chunk/"` key.
#[test]
fn test_negative_control_orphan_and_unreadable_chunk_audit_fails() -> Result<(), String> {
    let store = RoomMemStore::new();
    let ak1 = "11".repeat(32);
    let (att1_id, rec1) = synthetic_att_log_event("peerA", 1, 2, &ak1);
    store.put(&log_entry_key(&att1_id), funga_trametes::encode_versioned(&rec1));
    put_synthetic_chunk(&store, &att1_id, 0, vec![0xa1u8; 80]);
    put_synthetic_chunk(&store, &att1_id, 1, vec![0xa2u8; 80]);

    // Positive control: clean committed attachment with 2 `"chunk/"` entries passes.
    let clean = audit_store_chunks(&store, &BTreeSet::new(), "neg-chunk-clean")?;
    ensure_eq(&clean.committed_atts.len(), &1, "clean committed count")?;
    ensure_eq(&clean.chunk_entries.len(), &2, "clean chunk count")?;

    // Case 1: uncommitted orphan `"chunk/"` entry (no matching `log/` entry).
    let orphan_id = EventId::new("peerA", 99);
    let orphan_key = put_synthetic_chunk(&store, &orphan_id, 0, vec![0xeeu8; 80]);
    let res_orphan = audit_store_chunks(&store, &BTreeSet::new(), "neg-chunk-orphan");
    let err_orphan = res_orphan
        .err()
        .ok_or_else(|| "negative control failed: planted orphan `chunk/` key was not caught".to_string())?;
    ensure(
        err_orphan.contains("orphan chunk"),
        format!("unexpected orphan error: {err_orphan}"),
    )?;
    store.delete(&orphan_key);

    // Case 2: out-of-range `"chunk/"` index (`idx == n_chunks`).
    let oor_key = put_synthetic_chunk(&store, &att1_id, 2, vec![0xefu8; 80]);
    let res_oor = audit_store_chunks(&store, &BTreeSet::new(), "neg-chunk-oor");
    let err_oor = res_oor
        .err()
        .ok_or_else(|| "negative control failed: out-of-range `chunk/` index was not caught".to_string())?;
    ensure(
        err_oor.contains("out-of-range"),
        format!("unexpected out-of-range error: {err_oor}"),
    )?;
    store.delete(&oor_key);

    // Case 3: unreadable attachment still has `"chunk/"` entries on disk.
    let mut unreadable = BTreeSet::new();
    unreadable.insert(att1_id);
    let res_unreadable = audit_store_chunks(&store, &unreadable, "neg-chunk-unreadable");
    let err_unreadable = res_unreadable
        .err()
        .ok_or_else(|| "negative control failed: unreadable attachment `chunk/` entry was not caught".to_string())?;
    ensure(
        err_unreadable.contains("unreadable"),
        format!("unexpected unreadable error: {err_unreadable}"),
    )?;

    // Case 4: malformed `"chunk/"` key.
    store.put("chunk/malformed-key", vec![1, 2, 3]);
    let res_malformed = audit_store_chunks(&store, &BTreeSet::new(), "neg-chunk-malformed");
    let err_malformed = res_malformed
        .err()
        .ok_or_else(|| "negative control failed: malformed `chunk/` key was not caught".to_string())?;
    ensure(
        err_malformed.contains("malformed"),
        format!("unexpected malformed error: {err_malformed}"),
    )?;

    Ok(())
}

/// Negative-control check for `AttKeyNonceAudit`:
/// verifies the `(ak, nonce)` / `key_ref` audit passes on distinct keys and fails when:
/// 1. two distinct committed attachments reuse the same `key_ref` (`ak`),
/// 2. a retried attachment reuses the same `(ak, nonce)` as a crashed uncommitted pre-crash chunk
///    with a different ciphertext, or
/// 3. an attachment has an empty / non-32-byte `key_ref`.
#[test]
fn test_negative_control_duplicate_ak_and_nonce_reuse_audit_fails() -> Result<(), String> {
    let ak1_hex = "aa".repeat(32);
    let ak2_hex = "bb".repeat(32);
    let ak1 = hex_decode_32(&ak1_hex).map_err(|e| e.to_string())?;

    // Positive control: two distinct attachments with distinct 32-byte `ak`s pass.
    let clean_store = RoomMemStore::new();
    let (id1, rec1) = synthetic_att_log_event("peerA", 1, 2, &ak1_hex);
    let (id2, rec2) = synthetic_att_log_event("peerA", 2, 2, &ak2_hex);
    clean_store.put(&log_entry_key(&id1), funga_trametes::encode_versioned(&rec1));
    clean_store.put(&log_entry_key(&id2), funga_trametes::encode_versioned(&rec2));
    put_synthetic_chunk(&clean_store, &id1, 0, vec![0x10u8; 80]);
    put_synthetic_chunk(&clean_store, &id1, 1, vec![0x11u8; 80]);
    put_synthetic_chunk(&clean_store, &id2, 0, vec![0x20u8; 80]);
    put_synthetic_chunk(&clean_store, &id2, 1, vec![0x21u8; 80]);

    let mut clean_audit = AttKeyNonceAudit::default();
    clean_audit.audit_store(&clean_store, &BTreeSet::new(), "neg-ak-clean")?;
    ensure_eq(&clean_audit.distinct_ak_count(), &2, "clean distinct ak count")?;
    ensure_eq(
        &clean_audit.distinct_ak_nonce_count(),
        &4,
        "clean distinct (ak, nonce) count",
    )?;

    // Case 1: duplicate `key_ref` (`ak`) across two distinct committed attachments.
    let dup_ak_store = RoomMemStore::new();
    let (dup1, dup_rec1) = synthetic_att_log_event("peerA", 1, 1, &ak1_hex);
    let (dup2, dup_rec2) = synthetic_att_log_event("peerA", 2, 1, &ak1_hex);
    dup_ak_store.put(&log_entry_key(&dup1), funga_trametes::encode_versioned(&dup_rec1));
    dup_ak_store.put(&log_entry_key(&dup2), funga_trametes::encode_versioned(&dup_rec2));
    put_synthetic_chunk(&dup_ak_store, &dup1, 0, vec![0x30u8; 80]);
    put_synthetic_chunk(&dup_ak_store, &dup2, 0, vec![0x31u8; 80]);

    let mut dup_ak_audit = AttKeyNonceAudit::default();
    let res_dup_ak = dup_ak_audit.audit_store(&dup_ak_store, &BTreeSet::new(), "neg-ak-dup");
    let err_dup_ak = res_dup_ak
        .err()
        .ok_or_else(|| "negative control failed: duplicate `key_ref` (`ak`) was not caught".to_string())?;
    ensure(
        err_dup_ak.contains("reused"),
        format!("unexpected dup-ak error: {err_dup_ak}"),
    )?;

    // Case 2: crashed pre-recovery chunk + post-recovery retry reusing `(ak1, nonce(0))`
    // even when the retry gets the exact same EventId `peerA#1`.
    let retry_store = RoomMemStore::new();
    let (retry_id, retry_rec) = synthetic_att_log_event("peerA", 1, 1, &ak1_hex);
    retry_store.put(&log_entry_key(&retry_id), funga_trametes::encode_versioned(&retry_rec));
    put_synthetic_chunk(&retry_store, &retry_id, 0, vec![0x42u8; 80]);

    let mut retry_audit = AttKeyNonceAudit::default();
    retry_audit.record_uncommitted_pre_crash(
        ak1,
        &[StagedChunk {
            att_id: EventId::new("peerA", 1),
            idx: 0,
            bytes: vec![0x41u8; 80],
        }],
        "neg-ak-pre-crash",
    )?;
    let res_retry_ak = retry_audit.audit_store(&retry_store, &BTreeSet::new(), "neg-ak-retry");
    let err_retry_ak = res_retry_ak
        .err()
        .ok_or_else(|| "negative control failed: crashed-then-retried `ak` reuse was not caught".to_string())?;
    ensure(
        err_retry_ak.contains("reused"),
        format!("unexpected retry-ak error: {err_retry_ak}"),
    )?;

    // Direct `(ak, nonce)` ciphertext collision check on the same owner.
    let mut nonce_audit = AttKeyNonceAudit::default();
    nonce_audit.record_chunk_nonce(
        ak1,
        0,
        AttOwner::Committed(EventId::new("peerA", 1)),
        vec![0x51u8; 80],
        "neg-ak-nonce-1",
    )?;
    let res_nonce_reuse = nonce_audit.record_chunk_nonce(
        ak1,
        0,
        AttOwner::Committed(EventId::new("peerA", 1)),
        vec![0x52u8; 80],
        "neg-ak-nonce-2",
    );
    let err_nonce_reuse = res_nonce_reuse
        .err()
        .ok_or_else(|| "negative control failed: `(ak, nonce)` ciphertext collision was not caught".to_string())?;
    ensure(
        err_nonce_reuse.contains("(ak, nonce)"),
        format!("unexpected nonce-reuse error: {err_nonce_reuse}"),
    )?;

    // Case 3: empty/invalid `key_ref`.
    let bad_kr_store = RoomMemStore::new();
    let (bad_id, bad_rec) = synthetic_att_log_event("peerA", 1, 1, "");
    bad_kr_store.put(&log_entry_key(&bad_id), funga_trametes::encode_versioned(&bad_rec));
    put_synthetic_chunk(&bad_kr_store, &bad_id, 0, vec![0x60u8; 80]);
    let mut bad_kr_audit = AttKeyNonceAudit::default();
    let res_bad_kr = bad_kr_audit.audit_store(&bad_kr_store, &BTreeSet::new(), "neg-ak-empty-kr");
    let err_bad_kr = res_bad_kr
        .err()
        .ok_or_else(|| "negative control failed: empty `key_ref` was not caught".to_string())?;
    ensure(
        err_bad_kr.contains("invalid `key_ref`"),
        format!("unexpected empty key_ref error: {err_bad_kr}"),
    )?;

    Ok(())
}

/// Exercises `RotateKey { crash_after_decide: true }` (crash between key-rotation decide and
/// broadcast act) under both `ModRestart` and `ColdRestart`, plus await-point sweep over the
/// decide handler itself, verifying:
/// - decide commits epoch 1 and deletes epoch 0 atomically without emitting `KeyAnnounce`,
/// - after crash and restart (`ModRestart` and `ColdRestart`), epoch 0 remains permanently dead
///   (`undecryptable`), zero HPKE `enc` reuse occurs, and B learns epoch 1 and converges.
#[test]
fn test_rotate_key_crash_after_decide_mod_and_cold_restart() -> Result<(), String> {
    let stages = SharedStages::load()?;
    for seed_round in 0..sweep_seeds() {
        run_rotate_key_crash_after_decide(&stages, (seed_round as u64).wrapping_mul(1000))?;
    }
    Ok(())
}

fn run_rotate_key_crash_after_decide(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    // A. Direct crash_after_decide = true between decide and act, followed by ModRestart and ColdRestart.
    for mode in [CrashRestartMode::ModRestart, CrashRestartMode::ColdRestart] {
        let label = format!("CrashAfterDecide-{mode:?}");
        let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7201 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();

        // Capture a frame sealed by B to A's epoch-0 key before rotation.
        c.send(&r1, &b, "pre-rotate-e0", None)
            .map_err(|e| format!("{label}: B send e0 failed: {e}"))?;
        let old_e0_fid = c
            .net_list()
            .into_iter()
            .find(|f| f.envelope.dst == a && f.envelope.sealed_body.first() == Some(&FORM_SEALED))
            .ok_or_else(|| format!("{label}: missing epoch-0 frame"))?
            .fid;
        c.net_drop(old_e0_fid)
            .map_err(|e| format!("{label}: drop orig e0 frame failed: {e}"))?;

        let ka_before = c
            .sent_wire_frames()
            .into_iter()
            .filter(|f| {
                f.envelope.src == a && f.envelope.sealed_body.first() == Some(&chat_crypto_core::wire::FORM_KEYANNOUNCE)
            })
            .count();

        // Decide commits epoch 1 and deletes old sk, then stops before broadcast.
        let ep1 = c
            .rotate_key(&a, true)
            .map_err(|e| format!("{label}: rotate_key(crash_after_decide=true) failed: {e}"))?;
        ensure_eq(&ep1, &1, &format!("{label}: rotate_key epoch"))?;

        let ka_after_decide = c
            .sent_wire_frames()
            .into_iter()
            .filter(|f| {
                f.envelope.src == a && f.envelope.sealed_body.first() == Some(&chat_crypto_core::wire::FORM_KEYANNOUNCE)
            })
            .count();
        ensure_eq(
            &ka_after_decide,
            &ka_before,
            &format!("{label}: crash_after_decide=true must not emit KeyAnnounce before crash"),
        )?;

        // Simulate the crash right after decide.
        match mode {
            CrashRestartMode::ModRestart => {
                // Force an in-place crash of `"crypto"` on its next await point, then recover via ModRestart.
                let hit = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let hit_cb = hit.clone();
                peer_rt(&c, &a)?.set_await_hook(move |pt: &AwaitPoint| {
                    if pt.target == "crypto" && !hit_cb.swap(true, Ordering::SeqCst) {
                        funga_stroma::CrashAction::Crash("rotate-crash-after-decide".to_string())
                    } else {
                        funga_stroma::CrashAction::Continue
                    }
                });
                let _ = c.send(&r1, &a, "trigger-crypto-crash-after-decide", None);
                ensure(
                    hit.load(Ordering::SeqCst),
                    format!("{label}: expected ModRestart crash hook on crypto to fire"),
                )?;
                recover_encrypted_peer(&mut c, &a, CrashRestartMode::ModRestart)?;
            }
            CrashRestartMode::ColdRestart => {
                recover_encrypted_peer(&mut c, &a, CrashRestartMode::ColdRestart)?;
            }
        }

        // Verify epoch 1 persisted across restart and epoch-0 key is permanently gone.
        let cur_ep = c
            .peer_public_info(&a)
            .ok_or_else(|| format!("{label}: missing A public_info after restart"))?
            .enc_epoch;
        ensure_eq(&cur_ep, &1, &format!("{label}: A enc_epoch after restart"))?;

        let old_e0_copy = c
            .replay_frame(old_e0_fid)
            .map_err(|e| format!("{label}: replay e0 failed: {e}"))?
            .ok_or_else(|| format!("{label}: missing e0 replay fid"))?;
        let undec_before = c
            .peer_crypto_debug(&a)
            .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
            .unwrap_or(0);
        ensure(
            c.net_deliver(old_e0_copy, false)
                .map_err(|e| format!("{label}: deliver e0 failed: {e}"))?,
            format!("{label}: old e0 frame must be delivered"),
        )?;
        let undec_after = c
            .peer_crypto_debug(&a)
            .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
            .unwrap_or(0);
        ensure_eq(
            &undec_after,
            &undec_before.saturating_add(1),
            &format!("{label}: old epoch-0 key must remain permanently deleted after restart"),
        )?;

        // Because A never broadcast epoch 1 before crashing, B still has epoch 0 until A answers
        // the undecryptable frame with a signed Introduction(epoch=1) (or ColdRestart lifecycle KA).
        // Settle and verify full post-recovery convergence and zero HPKE enc reuse.
        c.advance_mono(None, 2_000)
            .map_err(|e| format!("{label}: advance mono failed: {e}"))?;
        c.settle(6).map_err(|e| format!("{label}: settle failed: {e}"))?;
        extended_post_recovery_verify(&mut c, &r1, &a, &b, &label)?;

        let b_kn_a = c.peer_crypto_debug(&b).and_then(|d| {
            d.kn.get(&r1)
                .and_then(|v| v.iter().find(|(p, _, _)| p == &a).map(|(_, e, _)| *e))
        });
        ensure_eq(
            &b_kn_a,
            &Some(1),
            &format!("{label}: B must converge to A's epoch 1 after crash_after_decide recovery"),
        )?;
        c.shutdown();
    }

    // B. Await-point crash sweep over decide (`rotate_key(&a, true)`) under both restart modes.
    let rep = crash_sweep_await_points(
        "crypto",
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7202 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c0, 0, "A")?;
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.rotate_key(&a, true);
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let label = format!("RotateDecideSweep[{mode:?}/{k}]");
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7202 + seed_off, encrypted_small_cfg())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();

            c.send(&r1, &b, "sweep-pre-rotate-e0", None)
                .map_err(|e| format!("{label}: B send failed: {e}"))?;
            let old_e0_fid = c
                .net_list()
                .into_iter()
                .find(|f| f.envelope.dst == a && f.envelope.sealed_body.first() == Some(&FORM_SEALED))
                .ok_or_else(|| format!("{label}: missing e0 frame"))?
                .fid;
            c.net_drop(old_e0_fid)
                .map_err(|e| format!("{label}: drop e0 failed: {e}"))?;

            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.rotate_key(&a, true);
            ensure(fired.load(Ordering::SeqCst), format!("{label} must fire"))?;
            recover_encrypted_peer(&mut c, &a, mode)?;

            let cur_ep = c
                .peer_public_info(&a)
                .ok_or_else(|| format!("{label}: missing A pub"))?
                .enc_epoch;
            if cur_ep == 0 {
                let ep1 = c
                    .rotate_key(&a, true)
                    .map_err(|e| format!("{label}: retry rotate failed: {e}"))?;
                ensure_eq(&ep1, &1, &format!("{label}: retry epoch"))?;
            } else {
                ensure_eq(&cur_ep, &1, &format!("{label}: post-crash epoch"))?;
            }
            let old_e0_copy = c
                .replay_frame(old_e0_fid)
                .map_err(|e| format!("{label}: replay e0 failed: {e}"))?
                .ok_or_else(|| format!("{label}: missing replay fid"))?;
            let undec_before = c
                .peer_crypto_debug(&a)
                .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
                .unwrap_or(0);
            ensure(
                c.net_deliver(old_e0_copy, false)
                    .map_err(|e| format!("{label}: deliver e0 failed: {e}"))?,
                format!("{label}: deliver e0"),
            )?;
            let undec_after = c
                .peer_crypto_debug(&a)
                .and_then(|d| d.counters.get(&r1).map(|x| x.undecryptable))
                .unwrap_or(0);
            ensure_eq(
                &undec_after,
                &undec_before.saturating_add(1),
                &format!("{label}: epoch-0 secret must be dead"),
            )?;
            c.advance_mono(None, 2_000)
                .map_err(|e| format!("{label}: advance mono failed: {e}"))?;
            c.settle(6).map_err(|e| format!("{label}: settle failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &label)?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("RotateKey(crash_after_decide=true) sweep failed: {e}"))?;
    ensure(
        !rep.discovered_indices.is_empty() && rep.all_crashed(),
        "RotateKey(crash_after_decide=true) sweep must discover await points and crash all",
    )?;
    Ok(())
}

/// Exhaustive await-point crash sweeps over the streaming file-attachment transfer path
/// (`RoomCmd::SendAttachmentFromFile` two-pass `FileIo@2` read/seal/persist and
/// `RoomCmd::SaveAttachmentToFile` streaming decrypt/write/finish) under both `ModRestart` and
/// `ColdRestart`, verifying:
/// - zero orphan `"chunk/"` entries left behind on mid-transfer crashes,
/// - zero `ak` / `(ak, nonce)` reuse across crashed-and-retried streaming sends,
/// - zero HPKE `enc` reuse and byte-exact streaming delivery and save on peer B.
#[test]
fn test_streaming_file_attachment_crash_sweep() -> Result<(), String> {
    let stages = SharedStages::load()?;
    for seed_round in 0..sweep_seeds() {
        run_streaming_file_attachment_crash_sweep(&stages, (seed_round as u64).wrapping_mul(1000))?;
    }
    Ok(())
}

fn run_streaming_file_attachment_crash_sweep(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    let mut cfg = encrypted_small_cfg();
    cfg.enable_mem_file_io = true;

    let file1_bytes: Vec<u8> = (0u8..120).map(|i| i.wrapping_mul(13).wrapping_add(5)).collect();
    let file2_bytes: Vec<u8> = (0u8..90).map(|i| i.wrapping_mul(17).wrapping_add(11)).collect();
    const FILE1_CHUNKS: usize = 3; // 120B plain / 48B plain-piece (64B stored) = 3 chunks
    const FILE2_CHUNKS: usize = 2; // 90B plain / 48B plain-piece (64B stored) = 2 chunks

    // Baseline clean streaming send to discover room instance name and baseline `ak1`.
    let (inst_name, base_ak1) = {
        let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7210 + seed_off, cfg.clone())?;
        let a = peer_at(&c0, 0, "A")?;
        let r1 = c0.main_room_id().to_string();
        let inst = room_instance_name(&r1);
        let a_io = c0
            .peer_file_io(&r1, &a)
            .ok_or_else(|| "missing MemFileIo for A".to_string())?;
        a_io.queue_pick(
            "tok-file1",
            "stream1.bin",
            "application/octet-stream",
            file1_bytes.clone(),
        );
        let att1_id = match c0
            .send_attachment_from_file(&r1, &a, "stream-file1".into(), None, 64, "tok-file1".into())
            .map_err(|e| format!("baseline SendAttachmentFromFile failed: {e}"))?
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => return Err(format!("baseline SendAttachmentFromFile unexpected: {other:?}")),
        };
        let a_store = c0
            .peer_store(&r1, &a)
            .ok_or_else(|| "baseline A store missing".to_string())?;
        let audit = audit_store_chunks(&a_store, &BTreeSet::new(), "stream-baseline")?;
        ensure_eq(&audit.chunk_entries.len(), &FILE1_CHUNKS, "baseline chunk count")?;
        let desc = audit
            .committed_atts
            .get(&att1_id)
            .ok_or_else(|| "baseline file1 missing from committed_atts".to_string())?;
        let ak1 = hex_decode_32(&desc.key_ref).map_err(|e| format!("baseline file1 invalid key_ref: {e}"))?;
        c0.shutdown();
        (inst, ak1)
    };

    // 1. Sweep `RoomCmd::SendAttachmentFromFile` (two-pass streaming read/encrypt/persist)
    let cleaned_staged_runs = Arc::new(AtomicUsize::new(0));
    let committed_file1_runs = Arc::new(AtomicUsize::new(0));
    let distinct_retry_runs = Arc::new(AtomicUsize::new(0));

    let cleaned_cb = cleaned_staged_runs.clone();
    let committed_cb = committed_file1_runs.clone();
    let retry_cb = distinct_retry_runs.clone();

    let send_rep = crash_sweep_await_points(
        &inst_name,
        || -> Result<Vec<AwaitPoint>, String> {
            let c0 = stages.cluster(&["A", "B"], &["A", "B"], 7210 + seed_off, cfg.clone())?;
            let a = peer_at(&c0, 0, "A")?;
            let r1 = c0.main_room_id().to_string();
            let a_io = c0
                .peer_file_io(&r1, &a)
                .ok_or_else(|| "discovery missing MemFileIo".to_string())?;
            a_io.queue_pick(
                "tok-file1",
                "stream1.bin",
                "application/octet-stream",
                file1_bytes.clone(),
            );
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.send_attachment_from_file(&r1, &a, "stream-file1".into(), None, 64, "tok-file1".into());
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("StreamSend[{mode:?}/{k}]");
            let mut c = stages.cluster(&["A", "B"], &["A", "B"], 7210 + seed_off, cfg.clone())?;
            let a = peer_at(&c, 0, "A")?;
            let b = peer_at(&c, 1, "B")?;
            let r1 = c.main_room_id().to_string();
            let room_bytes = hex_decode_32(&r1).map_err(|e| format!("{run_label}: invalid room hex: {e}"))?;
            let a_io = c
                .peer_file_io(&r1, &a)
                .ok_or_else(|| format!("{run_label}: missing MemFileIo for A"))?;
            a_io.queue_pick(
                "tok-file1",
                "stream1.bin",
                "application/octet-stream",
                file1_bytes.clone(),
            );

            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.send_attachment_from_file(&r1, &a, "stream-file1".into(), None, 64, "tok-file1".into());
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;

            // Capture any staged pre-crash chunks before recovery sweeps orphans.
            let a_store_pre = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A store missing pre-recovery"))?;
            let pre_crash_chunks = scan_staged_chunks(&a_store_pre, &format!("{run_label}-pre"))?;

            recover_encrypted_peer(&mut c, &a, mode)?;

            // After recovery (including any in-flight host `StorePlugin` `Put` already queued
            // before a `ModRestart` trap), zero uncommitted orphan `"chunk/"` entries may remain.
            let a_store_post = c
                .peer_store(&r1, &a)
                .ok_or_else(|| format!("{run_label}: A store missing post-recovery"))?;
            let post_audit = audit_store_chunks(&a_store_post, &BTreeSet::new(), &format!("{run_label}-post"))?;
            let first_committed = a_store_post
                .scan_prefix(LOG_PREFIX)
                .into_iter()
                .filter_map(|(key, raw)| funga_trametes::decode_versioned::<PersistedLogEntry>(&key, &raw).ok())
                .any(|rec| {
                    let ev = rec.into_event();
                    ev.body.as_ref().is_some_and(|b| b.text == "stream-file1")
                });
            let mut key_nonce_audit = AttKeyNonceAudit::default();
            if !first_committed {
                if !pre_crash_chunks.is_empty() {
                    key_nonce_audit.record_uncommitted_pre_crash(
                        base_ak1,
                        &pre_crash_chunks,
                        &format!("{run_label}-pre"),
                    )?;
                }
                ensure(
                    post_audit.chunk_entries.is_empty(),
                    format!(
                        "{run_label}: uncommitted streaming send left orphan `{CHUNK_PREFIX}` entries: {:?}",
                        post_audit.chunk_entries
                    ),
                )?;
                if !pre_crash_chunks.is_empty() {
                    cleaned_cb.fetch_add(1, Ordering::SeqCst);
                }
            } else {
                ensure_eq(
                    &post_audit.chunk_entries.len(),
                    &FILE1_CHUNKS,
                    &format!("{run_label}: committed file1 chunk count"),
                )?;
                committed_cb.fetch_add(1, Ordering::SeqCst);
            }

            // Retry / send a second streaming file attachment after recovery.
            let a_io_post = c
                .peer_file_io(&r1, &a)
                .ok_or_else(|| format!("{run_label}: missing MemFileIo after recovery"))?;
            a_io_post.queue_pick(
                "tok-file2",
                "stream2.bin",
                "application/octet-stream",
                file2_bytes.clone(),
            );
            let att2_id = match c
                .send_attachment_from_file(&r1, &a, "stream-file2".into(), None, 64, "tok-file2".into())
                .map_err(|e| format!("{run_label}: post-recovery SendAttachmentFromFile failed: {e}"))?
            {
                CmdOutcome::Recorded { id, .. } => id,
                other => {
                    return Err(format!(
                        "{run_label}: post-recovery SendAttachmentFromFile unexpected: {other:?}"
                    ));
                }
            };
            c.pull_all().map_err(|e| format!("{run_label}: pull_all failed: {e}"))?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &run_label)?;

            // Verify B receives, decrypts, and streams file2 to disk via `SaveAttachmentToFile` byte-exact.
            let b_io = c
                .peer_file_io(&r1, &b)
                .ok_or_else(|| format!("{run_label}: missing MemFileIo for B"))?;
            b_io.queue_save("save-file2");
            let save_out = c
                .save_attachment_to_file(&r1, &b, att2_id.clone(), "save-file2".into())
                .map_err(|e| format!("{run_label}: B SaveAttachmentToFile failed: {e}"))?;
            ensure(
                matches!(
                    save_out,
                    CmdOutcome::SaveDone(ref r) if r.bytes_written == file2_bytes.len() as u64
                ),
                format!("{run_label}: B SaveAttachmentToFile returned {save_out:?}"),
            )?;
            let saves = b_io.committed_saves();
            let saved_file2 = saves
                .iter()
                .find(|(name, _)| name == "stream2.bin")
                .map(|(_, bytes)| bytes);
            ensure_eq(
                &saved_file2,
                &Some(&file2_bytes),
                &format!("{run_label}: B streamed saved file2 bytes"),
            )?;

            // Audit final stores on A and B for zero orphans and zero `(ak, nonce)` reuse.
            let a_final_audit =
                key_nonce_audit.audit_store(&a_store_post, &BTreeSet::new(), &format!("{run_label}-A-final"))?;
            let b_store = c
                .peer_store(&r1, &b)
                .ok_or_else(|| format!("{run_label}: B store missing"))?;
            let b_final_audit = audit_store_chunks(&b_store, &BTreeSet::new(), &format!("{run_label}-B-final"))?;
            let expected_atts = if first_committed { 2 } else { 1 };
            let expected_chunks = if first_committed {
                FILE1_CHUNKS.saturating_add(FILE2_CHUNKS)
            } else {
                FILE2_CHUNKS
            };
            ensure_eq(
                &a_final_audit.committed_atts.len(),
                &expected_atts,
                &format!("{run_label}: A atts"),
            )?;
            ensure_eq(
                &a_final_audit.chunk_entries.len(),
                &expected_chunks,
                &format!("{run_label}: A chunks"),
            )?;
            ensure_eq(
                &b_final_audit.committed_atts.len(),
                &expected_atts,
                &format!("{run_label}: B atts"),
            )?;
            ensure_eq(
                &b_final_audit.chunk_entries.len(),
                &expected_chunks,
                &format!("{run_label}: B chunks"),
            )?;

            let att2_desc = a_final_audit
                .committed_atts
                .get(&att2_id)
                .ok_or_else(|| format!("{run_label}: att2 missing from A committed_atts"))?;
            let att2_ak =
                hex_decode_32(&att2_desc.key_ref).map_err(|e| format!("{run_label}: att2 invalid key_ref: {e}"))?;

            if !first_committed && !pre_crash_chunks.is_empty() {
                ensure(
                    att2_ak != base_ak1,
                    format!("{run_label}: retried stream file2 reused crashed file1's `ak`"),
                )?;
                for ch in &pre_crash_chunks {
                    ensure(
                        att_open_chunk(&att2_ak, &room_bytes, u64::from(ch.idx), FILE1_CHUNKS as u64, &ch.bytes)
                            .is_err(),
                        format!("{run_label}: retried file2 `ak` opened pre-crash chunk idx={}", ch.idx),
                    )?;
                }
                retry_cb.fetch_add(1, Ordering::SeqCst);
            } else if first_committed {
                ensure_eq(
                    &key_nonce_audit.distinct_ak_count(),
                    &2,
                    &format!("{run_label}: 2 distinct aks"),
                )?;
                retry_cb.fetch_add(1, Ordering::SeqCst);
            }
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("streaming SendAttachmentFromFile crash sweep failed: {e}"))?;
    ensure(
        send_rep.discovered_indices.len() >= 10 && send_rep.all_crashed(),
        format!(
            "streaming SendAttachmentFromFile sweep must discover >= 10 await points and crash all (got {})",
            send_rep.discovered_indices.len()
        ),
    )?;
    ensure(
        cleaned_staged_runs.load(Ordering::SeqCst) > 0,
        "streaming non-vacuity: expected > 0 mid-streaming crash runs with staged `chunk/` entries cleaned on boot",
    )?;
    ensure(
        committed_file1_runs.load(Ordering::SeqCst) > 0,
        "streaming non-vacuity: expected > 0 post-commit streaming crash runs",
    )?;
    ensure(
        distinct_retry_runs.load(Ordering::SeqCst) > 0,
        "streaming non-vacuity: expected > 0 distinct-ak retry verification runs",
    )?;

    // 2. Sweep `RoomCmd::SaveAttachmentToFile` on receiver B (streaming decrypt and save)
    let setup_for_save = || -> Result<(SteppedCluster, String, String, String, EventId), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7210 + seed_off, cfg.clone())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        let a_io = c
            .peer_file_io(&r1, &a)
            .ok_or_else(|| "save setup missing A MemFileIo".to_string())?;
        a_io.queue_pick(
            "tok-save-src",
            "download.bin",
            "application/octet-stream",
            file1_bytes.clone(),
        );
        let att_id = match c
            .send_attachment_from_file(&r1, &a, "save-src".into(), None, 64, "tok-save-src".into())
            .map_err(|e| format!("save setup send failed: {e}"))?
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => return Err(format!("save setup send unexpected: {other:?}")),
        };
        c.settle(6).map_err(|e| format!("save setup settle1 failed: {e}"))?;
        c.pull_all().map_err(|e| format!("save setup pull failed: {e}"))?;
        c.settle(6).map_err(|e| format!("save setup settle2 failed: {e}"))?;
        Ok((c, a, b, r1, att_id))
    };

    let save_rep = crash_sweep_await_points(
        &inst_name,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, _, b, r1, att_id) = setup_for_save()?;
            let b_io = c0
                .peer_file_io(&r1, &b)
                .ok_or_else(|| "save discovery missing B MemFileIo".to_string())?;
            b_io.queue_save("tok-save-1");
            peer_rt(&c0, &b)?.clear_await_points();
            let disc_out = c0
                .save_attachment_to_file(&r1, &b, att_id, "tok-save-1".into())
                .map_err(|e| format!("save discovery failed: {e}"))?;
            ensure(
                matches!(disc_out, CmdOutcome::SaveDone(_)),
                format!("save discovery returned {disc_out:?}"),
            )?;
            let pts = peer_rt(&c0, &b)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("StreamSave[{mode:?}/{k}]");
            let (mut c, a, b, r1, att_id) = setup_for_save()?;
            let b_io = c
                .peer_file_io(&r1, &b)
                .ok_or_else(|| format!("{run_label}: missing B MemFileIo"))?;
            b_io.queue_save("tok-save-1");

            peer_rt(&c, &b)?.set_await_hook(hook);
            let _ = c.save_attachment_to_file(&r1, &b, att_id.clone(), "tok-save-1".into());
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;

            recover_encrypted_peer(&mut c, &b, mode)?;

            // Retry save after recovery with a fresh save token; must produce byte-exact plaintext.
            b_io.queue_save("tok-save-retry");
            let out = c
                .save_attachment_to_file(&r1, &b, att_id, "tok-save-retry".into())
                .map_err(|e| format!("{run_label}: retry save failed: {e}"))?;
            ensure(
                matches!(
                    out,
                    CmdOutcome::SaveDone(ref r) if r.bytes_written == file1_bytes.len() as u64
                ),
                format!("{run_label}: retry save returned {out:?}"),
            )?;
            let saves = b_io.committed_saves();
            ensure(
                !saves.is_empty(),
                format!("{run_label}: expected committed save after retry"),
            )?;
            for (name, bytes) in &saves {
                ensure_eq(name, &"download.bin".to_string(), &format!("{run_label}: saved name"))?;
                ensure_eq(
                    bytes,
                    &file1_bytes,
                    &format!("{run_label}: saved bytes must never be truncated or corrupt"),
                )?;
            }
            let b_store = c
                .peer_store(&r1, &b)
                .ok_or_else(|| format!("{run_label}: B store missing"))?;
            let b_audit = audit_store_chunks(&b_store, &BTreeSet::new(), &format!("{run_label}-B"))?;
            ensure_eq(
                &b_audit.chunk_entries.len(),
                &FILE1_CHUNKS,
                &format!("{run_label}: B chunks intact"),
            )?;
            extended_post_recovery_verify(&mut c, &r1, &b, &a, &run_label)?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("streaming SaveAttachmentToFile crash sweep failed: {e}"))?;
    ensure(
        save_rep.discovered_indices.len() >= 4 && save_rep.all_crashed(),
        format!(
            "streaming SaveAttachmentToFile sweep must discover >= 4 await points and crash all (got {})",
            save_rep.discovered_indices.len()
        ),
    )?;
    Ok(())
}

/// Reachability check and two-restart await-point crash sweeps for `chat_room` async family-read,
/// re-hydration, advert catch-up, and corrupt-store clearing paths:
/// 1. `ModRestart` re-hydration (`!is_cold_boot`): verifies `RoomCoreState` survives in-place
///    `ModRestart` while `Local<LogCache>` resets, triggering `load_existing_delivered_ids` and
///    `load_existing_shown_ids` plus pass-2 `store_scan` with zero redundant `family_sync_writes`
///    and `family_abi_calls` delta >= 2; crashes at every await point under both restart modes.
/// 2. `InboundAdvert` catch-up (`prefetch_advert_events`): crashes at every await point of an
///    `InboundAdvert` reply turn under both restart modes and verifies convergence.
/// 3. Corrupt-store `latch_corrupt`: injects a corrupt `log/` record, verifies `latch_corrupt`
///    runs both `delivered_fam` and `shown_fam` clearing paging loops, crashes at every await
///    point under both restart modes, and verifies deterministic re-latch with zero leaked rows.
#[test]
fn test_room_rehydration_advert_and_corrupt_sweeps_both_restarts() -> Result<(), String> {
    let stages = SharedStages::load()?;
    for seed_round in 0..sweep_seeds() {
        run_room_rehydration_advert_and_corrupt_sweeps(&stages, (seed_round as u64).wrapping_mul(1000))?;
    }
    Ok(())
}

fn run_room_rehydration_advert_and_corrupt_sweeps(stages: &SharedStages, seed_off: u64) -> Result<(), String> {
    let room_facts_of = |c: &SteppedCluster, peer: &str, room_id: &str| -> Result<(u64, u64), String> {
        let ph = c.peer_host(peer).ok_or_else(|| format!("missing peer_host `{peer}`"))?;
        let rm = ph
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("missing room `{room_id}` on `{peer}`"))?;
        let facts = ph.host.module_facts(&rm.loaded.m);
        Ok((facts.instance_gen, facts.family_abi_calls))
    };

    let trigger_in_place_restart = |c: &SteppedCluster, peer: &str, room_id: &str, why: &str| -> Result<(), String> {
        let ph = c.peer_host(peer).ok_or_else(|| format!("missing peer_host `{peer}`"))?;
        let rm = ph
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("missing room `{room_id}` on `{peer}`"))?;
        // `Control::Restart` restarts immediately with 0 backoff delay; avoiding a 500ms clock
        // advance here ensures a crash inside re-hydration stops at its 10ms crash backoff so
        // `ColdRestart` recovers directly from the crashed state rather than post-ModRestart.
        ph.host.restart(&rm.loaded.m, why);
        c.step_all_quiescent()
            .map_err(|e| format!("step quiescent for restart `{why}` failed: {e}"))?;
        Ok(())
    };

    // 1. ModRestart re-hydration (`!is_cold_boot` check and full await sweep)
    let rehyd_payload = vec![0x7au8; 96];
    let setup_hydrated = || -> Result<(SteppedCluster, String, String, String, EventId), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7201 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        let _ = c
            .send(&r1, &a, "rehyd-msg-1", None)
            .map_err(|e| format!("send rehyd-msg-1 failed: {e}"))?;
        let _ = c
            .send(&r1, &a, "rehyd-msg-2", None)
            .map_err(|e| format!("send rehyd-msg-2 failed: {e}"))?;
        let att_id = match c
            .send_attachment(
                &r1,
                &a,
                SendAttachmentArgs {
                    text: "rehyd-att".into(),
                    reply: None,
                    data: rehyd_payload.clone(),
                    chunk_size: 64,
                    name: "rehyd.bin".into(),
                    mime: "application/octet-stream".into(),
                },
            )
            .map_err(|e| format!("send rehyd-att failed: {e}"))?
        {
            CmdOutcome::Recorded { id, .. } => id,
            other => return Err(format!("unexpected rehyd-att outcome: {other:?}")),
        };
        c.settle(30)
            .map_err(|e| format!("settle hydrated cluster failed: {e}"))?;
        Ok((c, a, b, r1, att_id))
    };

    let inst_rehyd = {
        let tmp = stages.cluster(&["A", "B"], &["A", "B"], 7201 + seed_off, encrypted_small_cfg())?;
        let inst = room_instance_name(tmp.main_room_id());
        tmp.shutdown();
        inst
    };

    let rehyd_rep = crash_sweep_await_points(
        &inst_rehyd,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, a, _, r1, _) = setup_hydrated()?;
            let snap_before = c0.snap().map_err(|e| format!("snap before ModRestart: {e}"))?;
            let writes_before = snap_before
                .peers
                .get(&a)
                .ok_or_else(|| "missing peer A before ModRestart".to_string())?
                .debug
                .family_sync_writes;
            let (gen_before, fam_before) = room_facts_of(&c0, &a, &r1)?;
            ensure(
                writes_before >= 4,
                format!("expected >= 4 committed family_sync_writes before ModRestart, got {writes_before}"),
            )?;

            peer_rt(&c0, &a)?.clear_await_points();
            trigger_in_place_restart(&c0, &a, &r1, "rehyd-discovery")?;

            let (gen_after, fam_after) = room_facts_of(&c0, &a, &r1)?;
            let snap_after = c0.snap().map_err(|e| format!("snap after ModRestart: {e}"))?;
            let writes_after = snap_after
                .peers
                .get(&a)
                .ok_or_else(|| "missing peer A after ModRestart".to_string())?
                .debug
                .family_sync_writes;

            ensure(
                gen_after > gen_before,
                format!("ModRestart did not advance instance_gen ({gen_before} -> {gen_after})"),
            )?;
            let fam_delta = fam_after.saturating_sub(fam_before);
            let sync_delta = writes_after.saturating_sub(writes_before);
            // Non-vacuous check that `!is_cold_boot` ran on ModRestart:
            // `load_existing_delivered_ids` + `load_existing_shown_ids` issue >= 2 family ABI calls
            // with 0 redundant `Delivered@1`/`Shown@1` rewrites (`family_sync_writes` unchanged).
            ensure(
                fam_delta >= 2,
                format!(
                    "expected >= 2 family_abi_calls on ModRestart re-hydration (load_existing_delivered_ids + load_existing_shown_ids), got delta={fam_delta}"
                ),
            )?;
            ensure_eq(
                &sync_delta,
                &0,
                "ModRestart re-hydration must perform 0 redundant family_sync_writes via !is_cold_boot snapshot",
            )?;

            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("RoomModRestartRehyd[{mode:?}/{k}]");
            let (mut c, a, b, r1, att_id) = setup_hydrated()?;
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = trigger_in_place_restart(&c, &a, &r1, "rehyd-crash");
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &run_label)?;
            let fetched = c
                .att_fetch(&r1, &b, att_id)
                .map_err(|e| format!("{run_label}: fetch att failed: {e}"))?;
            ensure_eq(
                &fetched,
                &Some(rehyd_payload.clone()),
                &format!("{run_label}: attachment must remain byte-exact after re-hydration crash"),
            )?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room ModRestart Re-hydration sweep failed: {e}"))?;
    ensure(
        rehyd_rep.discovered_indices.len() >= 6 && rehyd_rep.all_crashed(),
        format!(
            "Room ModRestart Re-hydration sweep must discover >= 6 await points and crash all (got {})",
            rehyd_rep.discovered_indices.len()
        ),
    )?;

    // 2. InboundAdvert catch-up (`prefetch_advert_events`)
    let inst_adv = {
        let tmp = stages.cluster(&["A", "B"], &["A", "B"], 7202 + seed_off, encrypted_small_cfg())?;
        let inst = room_instance_name(tmp.main_room_id());
        tmp.shutdown();
        inst
    };
    let setup_advert = || -> Result<(SteppedCluster, String, String, String, u64), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7202 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let b = peer_at(&c, 1, "B")?;
        let r1 = c.main_room_id().to_string();
        let _ = c
            .send(&r1, &a, "adv-base", None)
            .map_err(|e| format!("send adv-base failed: {e}"))?;
        c.settle(20).map_err(|e| format!("settle adv-base failed: {e}"))?;

        // Advance stepped clock past `adv_min_ms` (500ms) so A's crypto does not rate-limit B's catchup Advert.
        c.advance_all_clocks(Duration::from_millis(1_000))
            .map_err(|e| format!("advance past adv_min_ms failed: {e}"))?;
        c.step_all_quiescent()
            .map_err(|e| format!("step after adv_min_ms advance failed: {e}"))?;

        // Send 2 messages on A and drop all in-flight frames so B lags behind A with an empty wire queue.
        let _ = c
            .send(&r1, &a, "adv-missing-1", None)
            .map_err(|e| format!("send adv-missing-1 failed: {e}"))?;
        let _ = c
            .send(&r1, &a, "adv-missing-2", None)
            .map_err(|e| format!("send adv-missing-2 failed: {e}"))?;
        c.pull_all().map_err(|e| format!("pull after A sends failed: {e}"))?;
        for f in c.net_list() {
            let _ = c.net_drop(f.fid);
        }

        // B triggers explicit catchup Advert to A.
        let _ = c
            .catchup(&r1, &b, &a)
            .map_err(|e| format!("catchup B->A failed: {e}"))?;
        c.pull_all().map_err(|e| format!("pull after catchup failed: {e}"))?;
        let adv_fid = c
            .net_list()
            .into_iter()
            .find(|f| f.envelope.src == b && f.envelope.dst == a)
            .ok_or_else(|| "missing catchup Advert frame from B to A".to_string())?
            .fid;
        Ok((c, a, b, r1, adv_fid))
    };

    let adv_rep = crash_sweep_await_points(
        &inst_adv,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, a, _, r1, adv_fid) = setup_advert()?;
            let (_, fam_before) = room_facts_of(&c0, &a, &r1)?;
            peer_rt(&c0, &a)?.clear_await_points();
            let _ = c0.net_deliver(adv_fid, false);
            let (_, fam_after) = room_facts_of(&c0, &a, &r1)?;
            let delta = fam_after.saturating_sub(fam_before);
            ensure(
                delta >= 1,
                format!("expected InboundAdvert prefetch_advert_events to issue >= 1 family_abi_calls, got {delta}"),
            )?;
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("RoomInboundAdvert[{mode:?}/{k}]");
            let (mut c, a, b, r1, adv_fid) = setup_advert()?;
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = c.net_deliver(adv_fid, false);
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            recover_encrypted_peer(&mut c, &a, mode)?;
            let _ = c.catchup(&r1, &b, &a);
            extended_post_recovery_verify(&mut c, &r1, &a, &b, &run_label)?;
            let snap = c.snap().map_err(|e| format!("{run_label}: snap failed: {e}"))?;
            let b_shown: Vec<&str> = snap
                .peers
                .get(&b)
                .ok_or_else(|| format!("{run_label}: missing B in snap"))?
                .shown
                .iter()
                .map(|e| e.text.as_str())
                .collect();
            ensure(
                b_shown.contains(&"adv-missing-1") && b_shown.contains(&"adv-missing-2"),
                format!("{run_label}: B did not catch up missing events after recovery: {b_shown:?}"),
            )?;
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room InboundAdvert sweep failed: {e}"))?;
    ensure(
        !adv_rep.discovered_indices.is_empty() && adv_rep.all_crashed(),
        "Room InboundAdvert sweep must discover await points and crash all",
    )?;

    // 3. Corrupt-store `latch_corrupt`
    let inst_corrupt = {
        let tmp = stages.cluster(&["A", "B"], &["A", "B"], 7203 + seed_off, encrypted_small_cfg())?;
        let inst = room_instance_name(tmp.main_room_id());
        tmp.shutdown();
        inst
    };
    let setup_corrupt_store = || -> Result<(SteppedCluster, String, String), String> {
        let c = stages.cluster(&["A", "B"], &["A", "B"], 7203 + seed_off, encrypted_small_cfg())?;
        let a = peer_at(&c, 0, "A")?;
        let r1 = c.main_room_id().to_string();
        let _ = c
            .send(&r1, &a, "before-corrupt-row", None)
            .map_err(|e| format!("send before-corrupt-row failed: {e}"))?;
        c.settle(20).map_err(|e| format!("settle before-corrupt failed: {e}"))?;
        let a_store = c
            .peer_store(&r1, &a)
            .ok_or_else(|| "missing A store for corrupt injection".to_string())?;
        let corrupt_key = log_entry_key(&EventId::new(&a, 99));
        let ok = a_store.put(&corrupt_key, b"CORRUPT-SWEEP-PAYLOAD".to_vec());
        ensure(ok, "injecting corrupt log entry into RoomMemStore failed")?;
        Ok((c, a, r1))
    };

    let corrupt_rep = crash_sweep_await_points(
        &inst_corrupt,
        || -> Result<Vec<AwaitPoint>, String> {
            let (c0, a, r1) = setup_corrupt_store()?;
            let (_, fam_before) = room_facts_of(&c0, &a, &r1)?;
            peer_rt(&c0, &a)?.clear_await_points();
            trigger_in_place_restart(&c0, &a, &r1, "corrupt-discovery")?;
            let (_, fam_after) = room_facts_of(&c0, &a, &r1)?;
            let delta = fam_after.saturating_sub(fam_before);
            // 2 calls from `!is_cold_boot` snapshots + 2 calls from `latch_corrupt` clearing loops.
            ensure(
                delta >= 4,
                format!(
                    "expected >= 4 family_abi_calls on corrupt ModRestart (2 snapshot + 2 latch_corrupt clear loops), got {delta}"
                ),
            )?;
            let snap = c0.snap().map_err(|e| format!("snap after corrupt boot: {e}"))?;
            let pa = snap
                .peers
                .get(&a)
                .ok_or_else(|| "missing peer A after corrupt boot".to_string())?;
            ensure(
                pa.debug.store_corrupt.is_some() && pa.shown.is_empty(),
                format!(
                    "corrupt boot must latch store_corrupt and clear Shown@1: corrupt={:?}, shown_len={}",
                    pa.debug.store_corrupt,
                    pa.shown.len()
                ),
            )?;
            let pts = peer_rt(&c0, &a)?.await_points();
            c0.shutdown();
            Ok(pts)
        },
        |mode, k, hook, fired| {
            let run_label = format!("RoomLatchCorrupt[{mode:?}/{k}]");
            let (mut c, a, r1) = setup_corrupt_store()?;
            peer_rt(&c, &a)?.set_await_hook(hook);
            let _ = trigger_in_place_restart(&c, &a, &r1, "corrupt-crash");
            ensure(fired.load(Ordering::SeqCst), format!("{run_label} must fire"))?;
            match mode {
                CrashRestartMode::ModRestart => {
                    recover_encrypted_peer(&mut c, &a, mode)?;
                    let snap = c.snap().map_err(|e| format!("{run_label}: snap failed: {e}"))?;
                    let pa = snap
                        .peers
                        .get(&a)
                        .ok_or_else(|| format!("{run_label}: missing A in snap"))?;
                    ensure(
                        pa.debug.store_corrupt.is_some(),
                        format!("{run_label}: peer A failed to deterministically re-latch store_corrupt"),
                    )?;
                    ensure(
                        pa.shown.is_empty(),
                        format!(
                            "{run_label}: corrupt peer A leaked {} Shown@1 rows after recovery",
                            pa.shown.len()
                        ),
                    )?;
                }
                CrashRestartMode::ColdRestart => {
                    if let Some(rt) = c.peer_runtime(&a) {
                        rt.clear_await_hook();
                    }
                    // With `halt_on_corrupt=true`, ColdRestart must deterministically hit the
                    // corrupt `log/` entry, run `latch_corrupt`, and halt fail-closed as `Failed`.
                    match c.crash_restart(&a) {
                        Ok(()) => {
                            return Err(format!(
                                "{run_label}: ColdRestart with corrupt store unexpectedly reached Running"
                            ));
                        }
                        Err(msg) => {
                            ensure(
                                msg.contains("Failed(\"corrupt store entry"),
                                format!(
                                    "{run_label}: ColdRestart must halt with Failed(\"corrupt store entry...\"), got: {msg}"
                                ),
                            )?;
                        }
                    }
                }
            }
            c.shutdown();
            Ok(())
        },
    )
    .map_err(|e| format!("Room LatchCorrupt sweep failed: {e}"))?;
    ensure(
        corrupt_rep.discovered_indices.len() >= 6 && corrupt_rep.all_crashed(),
        format!(
            "Room LatchCorrupt sweep must discover >= 6 await points and crash all (got {})",
            corrupt_rep.discovered_indices.len()
        ),
    )?;
    Ok(())
}
