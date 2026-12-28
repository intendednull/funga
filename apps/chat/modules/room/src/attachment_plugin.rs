//! Face-only `AttachmentPlugin` (`chat-room`): owns 50 MiB chunked BLAKE3 Merkle attachment
//! admission, lazy chunk storage, `W = 8` credit-window pulling with stateless holder serving and
//! exponential backoff, and streaming per-room keyed `FileIo@2` send/save handles (no WASI, no
//! ambient filesystem access).
//!
//! Crash-restart idempotency (decide in one handler, act in the next):
//! - No `booted` guard in host state: uses `Local<AttCache>::hydrated` so both cold fresh-runtime
//!   boot and in-place restart reconcile `quota`, `att_status`, `bad_chunks`, and lazy `chunk/` keys
//!   against durable storage.
//! - `OnShownAtts`, `SetQuota`, `InboundChunk`, `InboundChunkReq` (probes), and `Pull` commit
//!   decisions into host state and outboxes first, then `AttActCmd::Flush` performs at most one
//!   external await (`store/Put` or `net_send`) per handler turn so crashes never roll back
//!   admission decisions, `bad_chunks`, `outstanding` clearing, or `probed` flags.
//! - `FileIo@2` uses per-instance keyed grants (`key = String`), single-use command-bound tokens,
//!   opaque handles, `SaveAbort` on every post-open failure, and Pass-2 leaf-hash re-verification
//!   against Pass-1 leaves to detect mid-send file mutation.

use crate::log_plugin::ShownAttInfo;
use crate::logic;
use chat_proto::blake3::{
    build_attachment_tree_in_memory, build_merkle_levels, expected_chunk_len, leaf_hash, proof_from_levels, root_hash,
    verify_chunk_proof,
};
use chat_proto::{
    AttAdmissionStatus, AttDisplayState, AttRefuseReason, AttachmentDesc, AttachmentView, CHUNK_PREFIX,
    CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA, CryptoBridgeResp, CryptoRoomBridge, CryptoRoomCheckBulkCap, CryptoRoomSend,
    Envelope, EventId, FileChooseReq, FileCloseReq, FileReadSliceReq, FileSaveAbortReq, FileSaveFinishReq,
    FileSaveOpenReq, FileSaveWriteReq, FrameBody, MAX_FRAME_BYTES, META_ATT_STATUS_PREFIX, META_BAD_PREFIX,
    META_QUOTA_KEY, MUTANT_DOUBLE_PROBE, MUTANT_STORE_UNVERIFIED, NetCheckBulkCap, NetSendFrame, NetSendOutcome,
    PeerId, PeerStatus, PersistedAttStatus, PersistedBadCount, PersistedChunk, PersistedQuota, PickedFileMeta,
    RefusalCounter, RefuseCode, RoomConfig, RoomId, SaveReceipt, ShownAttState, ShownKey, chunk_entry_key,
    meta_att_status_key, meta_bad_key, parse_att_status_key, parse_chunk_entry_key,
};
use funga_stroma::{
    CallError, Codec, In, Inputs, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, State, To, Watch,
};
use funga_trametes::{
    Delete, Get, List, Put, Scan, decode_versioned, decode_versioned_or_halt, encode_versioned, read_versioned,
    read_versioned_soft,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

// Plugin-internal types

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
struct OutstandingEntry {
    req_id: u64,
    deadline_ms: i64,
}

/// Idempotent durable storage write queued by a Decide handler and drained 1-per-turn by `AttActCmd`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum AttPersistItem {
    AttStatus {
        att: EventId,
        status: AttAdmissionStatus,
    },
    Quota(u64),
    BadCount {
        holder: PeerId,
        count: u64,
    },
    Chunk {
        att: EventId,
        idx: u32,
        bytes: Vec<u8>,
        proof: Vec<[u8; 32]>,
    },
    DeleteChunk {
        att: EventId,
        idx: u32,
    },
}

/// Active multi-step pull plan executed one probe/request turn at a time inside `AttActCmd`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct ActivePull {
    now_ms: i64,
    roster: BTreeMap<PeerId, PeerStatus>,
    peers: Vec<PeerId>,
    att_queue: Vec<EventId>,
    cur_probed_done: bool,
    cur_given: Option<Vec<(PeerId, Vec<u32>)>>,
}

/// Snapshot of attachment diagnostic fields for `DebugRoomState`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "AttDebugSnap@2", key = ())]
pub struct AttDebugSnap {
    pub outstanding: Vec<(EventId, u32, PeerId)>,
    pub have: Vec<(EventId, Vec<u32>)>,
    pub att_status: Vec<(EventId, AttAdmissionStatus)>,
    pub unreadable_atts: Vec<EventId>,
    pub quota: u64,
    pub bad_chunks: BTreeMap<PeerId, u64>,
    pub unsolicited: u64,
    pub bad_reqs: BTreeMap<PeerId, u64>,
    pub store_corrupt: Option<String>,
}

/// Host-owned internal state of `AttachmentPlugin` (chunk payloads live strictly in `funga_trametes`
/// under `chunk/` keys and are loaded one chunk at a time on demand).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "AttInternal@2", key = ())]
struct AttInternalState {
    room_id: RoomId,
    self_id: PeerId,
    extended_features: bool,
    encrypted_mode: bool,
    halt_on_corrupt: bool,
    use_wall_clock: bool,
    w: u32,
    chunk_max: u64,
    chunk_min: u64,
    n_max: u64,
    att_limit: u64,
    req_timeout_ms: i64,
    req_timeout_max_ms: i64,
    mutant_code: u8,
    crypto_mutant_code: u8,
    /// Shown attachments in `ShownKey` order.
    shown_atts: BTreeMap<ShownKey, EventId>,
    /// Sender and immutable descriptor for each shown attachment.
    descs: BTreeMap<EventId, (PeerId, AttachmentDesc)>,
    /// Persisted admission decision per decided attachment.
    att_status: BTreeMap<EventId, AttAdmissionStatus>,
    /// Persisted room quota in bytes.
    quota: u64,
    /// Sum of sizes of all `Admitted` attachments.
    used: u64,
    /// Verified chunk indices currently held in storage per attachment.
    have: BTreeMap<EventId, BTreeSet<u32>>,
    /// Persisted bad-chunk counts per holder.
    bad_chunks: BTreeMap<PeerId, u64>,
    // ---- Volatile transfer state (cleared on cold restart; preserved across ModRestart / hot-swap) ----
    unsolicited: u64,
    bad_reqs: BTreeMap<PeerId, u64>,
    next_req_id: u64,
    outstanding: BTreeMap<(EventId, u32, PeerId), OutstandingEntry>,
    req_answered: BTreeMap<u64, bool>,
    hint: BTreeMap<EventId, BTreeMap<PeerId, BTreeSet<u32>>>,
    fails: BTreeMap<PeerId, u32>,
    probed: BTreeSet<EventId>,
    // ---- Decide -> Act outboxes ----
    persist_outbox: Vec<AttPersistItem>,
    wire_outbox: Vec<Envelope>,
    active_pull: Option<ActivePull>,
    store_corrupt: Option<String>,
    last_storage_error: Option<String>,
}

/// Group-scoped hydration marker; resets to `false` on cold boot and in-place restart.
#[derive(Default)]
struct AttCache {
    hydrated: bool,
}

/// Commands accepted by `AttachmentPlugin` from `RoomCoordinator` (strictly private to this module).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "AttCmd@2", key = (), reply = AttReply)]
pub enum AttCmd {
    /// Restore the canonical shown-attachment index from `RoomLogPlugin` in one or more
    /// byte-bounded portions (`first` clears/hydrates; `last` runs orphan cleanup and admission).
    Boot {
        room_id: RoomId,
        self_id: PeerId,
        restored_shown_atts: Vec<ShownAttInfo>,
        first: bool,
        last: bool,
    },
    OnShownAtts {
        atts: Vec<ShownAttInfo>,
    },
    /// Validate size, chunk geometry (`chunk_min`, `chunk_max`, `n_max`), and quota before `queue_full`.
    CheckCreateLimits {
        size: u64,
        chunk_size: u64,
    },
    /// Compute Merkle tree, persist all chunks & admission for an in-memory outgoing attachment.
    StoreOwnAttachment {
        id: EventId,
        data: Vec<u8>,
        chunk_size: u64,
        name: String,
        mime: String,
        bad_key: bool,
    },
    /// Roll back in-memory own-attachment reservation if the subsequent log commit was refused.
    RollbackPendingOwn {
        id: EventId,
        size: u64,
    },
    /// Redeem a single-use host-minted file pick token (`fileio/Choose@2`).
    ChooseFile {
        token: String,
    },
    /// Release an opaque caller-bound file handle (`fileio/Close@2`).
    CloseFile {
        handle: String,
    },
    /// Stream a chosen file in two 64 KiB passes without buffering in RAM, re-verifying Pass-2
    /// leaf hashes against Pass-1 leaves and persisting all verified chunks with proofs.
    StoreOwnAttachmentFromFile {
        id: EventId,
        meta: PickedFileMeta,
        chunk_size: u64,
    },
    /// Stream a complete verified attachment out through a single-use staged `fileio/Save*@2` handle,
    /// calling `SaveAbort` on every post-open failure so zero partial files are left behind.
    SaveAttachmentToFile {
        id: EventId,
        save_token: String,
    },
    /// Assemble and return all verified bytes of a complete attachment (debug `AttFetch` only).
    FetchBytes {
        id: EventId,
    },
    /// Explicit user request overriding `refused (quota)` (never overrides `too_large` / `malformed`).
    RequestAttachment {
        id: EventId,
    },
    /// Explicit one-shot `Have` probe.
    HaveProbe {
        id: EventId,
        holder: PeerId,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
    },
    /// Update persisted room quota and promote `refused (quota)` attachments in shown order.
    SetQuota {
        quota: u64,
    },
    /// Start per-attachment probe and credit-window chunk pull (executed via `AttActCmd`).
    Pull {
        connected: bool,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        peers: Vec<PeerId>,
    },
    /// Serve an inbound `ChunkReq` frame statelessly (shape check first, bulk cap before storage read).
    InboundChunkReq {
        src: PeerId,
        att: EventId,
        idx: Vec<u32>,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        is_away_for_src: bool,
    },
    /// Record an inbound `Have` hint frame.
    InboundHave {
        src: PeerId,
        att: EventId,
        have: Vec<u32>,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        is_away_for_src: bool,
    },
    /// Hostile test command: serve a chunk even for an away attachment.
    DebugServeAwayChunk {
        to: PeerId,
        att: EventId,
        i: u32,
    },
    /// Verify an inbound `Chunk` frame synchronously and enqueue durable write to `persist_outbox`.
    InboundChunk {
        src: PeerId,
        att: EventId,
        i: u32,
        data: Vec<u8>,
        proof: Vec<[u8; 32]>,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
    },
    /// Run request expiry and stuck-attachment `probed` reset at a clock read.
    OnClockRead {
        now_ms: i64,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        peers: Vec<PeerId>,
    },
    OnPeersLeft {
        peers: Vec<PeerId>,
    },
    OnSelfLeft,
    OnDisconnect,
    OnReconnect,
    OnRelayRestart,
}

/// One-way follow-up action message draining `persist_outbox`, `wire_outbox`, and `active_pull`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "AttActCmd@1", key = (), reply = ())]
pub enum AttActCmd {
    Flush,
}

/// One-way delta notifications pushed from Coordinator after log commits (zero post-commit await!).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "AttDelta@1", key = (), reply = ())]
pub enum AttDelta {
    OnShownAtts(Vec<ShownAttInfo>),
    OnPeersLeft(Vec<PeerId>),
    OnSelfLeft,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct AttReply {
    pub ok: bool,
    pub refuse_code: Option<RefuseCode>,
    pub refuse_reason: Option<String>,
    pub desc: Option<AttachmentDesc>,
    pub picked_file: Option<PickedFileMeta>,
    pub display_state: Option<AttDisplayState>,
    pub sent_bool: bool,
    pub bytes_opt: Option<Vec<u8>>,
    pub save_receipt: Option<SaveReceipt>,
    pub store_corrupt: Option<String>,
}

#[derive(Inputs)]
struct AttDeps {
    cfg: Read<RoomConfig>,
    store_put: To<Put>,
    store_get: To<Get>,
    store_delete: To<Delete>,
    store_list: To<List>,
    store_scan: To<Scan>,
    net_send: To<NetSendFrame>,
    net_check_bulk_cap: To<NetCheckBulkCap>,
    crypto_send: To<CryptoRoomSend>,
    crypto_check_bulk_cap: To<CryptoRoomCheckBulkCap>,
    crypto_bridge: To<CryptoRoomBridge>,
    file_choose: To<FileChooseReq>,
    file_read_slice: To<FileReadSliceReq>,
    file_close: To<FileCloseReq>,
    file_save_open: To<FileSaveOpenReq>,
    file_save_write: To<FileSaveWriteReq>,
    file_save_finish: To<FileSaveFinishReq>,
    file_save_abort: To<FileSaveAbortReq>,
    act_cmd: To<AttActCmd>,
}

/// Public face of `AttachmentPlugin` (handles only).
#[derive(Clone)]
pub struct AttFace {
    pub cmd: To<AttCmd>,
    pub act: To<AttActCmd>,
    pub delta: To<AttDelta>,
    pub view: Read<AttachmentView>,
    pub debug: Read<AttDebugSnap>,
}

/// Face-only `AttachmentPlugin` constructor.
pub struct AttachmentPlugin {
    pub cfg: Read<RoomConfig>,
    pub store_put: To<Put>,
    pub store_get: To<Get>,
    pub store_delete: To<Delete>,
    pub store_list: To<List>,
    pub store_scan: To<Scan>,
    pub net_send: To<NetSendFrame>,
    pub net_check_bulk_cap: To<NetCheckBulkCap>,
    pub crypto_send: To<CryptoRoomSend>,
    pub crypto_check_bulk_cap: To<CryptoRoomCheckBulkCap>,
    pub crypto_bridge: To<CryptoRoomBridge>,
    pub file_choose: To<FileChooseReq>,
    pub file_read_slice: To<FileReadSliceReq>,
    pub file_close: To<FileCloseReq>,
    pub file_save_open: To<FileSaveOpenReq>,
    pub file_save_write: To<FileSaveWriteReq>,
    pub file_save_finish: To<FileSaveFinishReq>,
    pub file_save_abort: To<FileSaveAbortReq>,
}

impl Plugin for AttachmentPlugin {
    type Face = AttFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let state = s.private_state::<AttInternalState>(());
        let view = s.state::<AttachmentView>(());
        let debug_snap = s.private_state::<AttDebugSnap>(());
        let cmd = s.private_message::<AttCmd>(());
        let act = s.private_message::<AttActCmd>(());
        let delta = s.private_message::<AttDelta>(());

        let deps = AttDepsWiring {
            cfg: self.cfg,
            store_put: self.store_put,
            store_get: self.store_get,
            store_delete: self.store_delete,
            store_list: self.store_list,
            store_scan: self.store_scan,
            net_send: self.net_send,
            net_check_bulk_cap: self.net_check_bulk_cap,
            crypto_send: self.crypto_send,
            crypto_check_bulk_cap: self.crypto_check_bulk_cap,
            crypto_bridge: self.crypto_bridge,
            file_choose: self.file_choose,
            file_read_slice: self.file_read_slice,
            file_close: self.file_close,
            file_save_open: self.file_save_open,
            file_save_write: self.file_save_write,
            file_save_finish: self.file_save_finish,
            file_save_abort: self.file_save_abort,
            act_cmd: act,
        };

        s.group(state)
            .local_default::<AttCache>()
            .on_with(cmd, on_att_cmd, deps)
            .on_with(act, on_att_act, deps)
            .on_with(delta, on_att_delta, deps);
        s.actor_to(derive_att_view, state.read_only(), view);
        s.actor_to(derive_att_debug, state.read_only(), debug_snap);

        Ok(AttFace {
            cmd,
            act,
            delta,
            view: view.read_only(),
            debug: debug_snap.read_only(),
        })
    }
}

// Derived views

fn is_complete_held(desc: &AttachmentDesc, held: Option<&BTreeSet<u32>>) -> bool {
    if desc.n_chunks == 0 {
        return false;
    }
    let Some(set) = held else {
        return false;
    };
    let in_range = set.iter().filter(|&&idx| u64::from(idx) < desc.n_chunks).count() as u64;
    in_range == desc.n_chunks
}

fn display_state_for(
    st: &AttInternalState,
    att: &EventId,
    desc: &AttachmentDesc,
) -> (AttDisplayState, u64, Option<AttRefuseReason>) {
    match st.att_status.get(att).copied() {
        Some(AttAdmissionStatus::Admitted) => {
            let held = st.have.get(att);
            let k = held.map_or(0, |s| s.len() as u64);
            if is_complete_held(desc, held) {
                (AttDisplayState::Complete, k, None)
            } else {
                (AttDisplayState::Pending, k, None)
            }
        }
        Some(AttAdmissionStatus::Quota) => (AttDisplayState::Refused, 0, Some(AttRefuseReason::Quota)),
        Some(AttAdmissionStatus::TooLarge) => (AttDisplayState::Refused, 0, Some(AttRefuseReason::TooLarge)),
        Some(AttAdmissionStatus::Malformed) => (AttDisplayState::Refused, 0, Some(AttRefuseReason::Malformed)),
        Some(AttAdmissionStatus::Unreadable) => (AttDisplayState::Unreadable, 0, None),
        None => (AttDisplayState::Pending, 0, None),
    }
}

fn derive_att_view(st: Watch<AttInternalState>) -> Out<AttachmentView> {
    let mut statuses = BTreeMap::new();
    for (att, (_, desc)) in &st.descs {
        let (state, k, reason) = display_state_for(&st, att, desc);
        statuses.insert(
            att.clone(),
            ShownAttState {
                root: desc.root,
                size: desc.size,
                n_chunks: desc.n_chunks,
                chunk_size: desc.chunk_size,
                name: desc.name.clone(),
                mime: desc.mime.clone(),
                state,
                k,
                reason,
            },
        );
    }
    AttachmentView {
        statuses,
        quota: st.quota,
        used: st.used,
        bad_chunks: st.bad_chunks.clone(),
        unsolicited: st.unsolicited,
        bad_reqs: st.bad_reqs.clone(),
        last_storage_error: st.last_storage_error.clone(),
    }
}

fn derive_att_debug(st: Watch<AttInternalState>) -> Out<AttDebugSnap> {
    let outstanding = st.outstanding.keys().cloned().collect();
    let have = st
        .have
        .iter()
        .filter(|(_, set)| !set.is_empty())
        .map(|(att, set)| (att.clone(), set.iter().copied().collect()))
        .collect();
    let att_status = st
        .att_status
        .iter()
        .map(|(att, &status)| (att.clone(), status))
        .collect();
    let unreadable_atts = st
        .att_status
        .iter()
        .filter(|(_, status)| **status == AttAdmissionStatus::Unreadable)
        .map(|(att, _)| att.clone())
        .collect();
    AttDebugSnap {
        outstanding,
        have,
        att_status,
        unreadable_atts,
        quota: st.quota,
        bad_chunks: st.bad_chunks.clone(),
        unsolicited: st.unsolicited,
        bad_reqs: st.bad_reqs.clone(),
        store_corrupt: st.store_corrupt.clone(),
    }
}

// Helpers

fn req_timeout_for(base_ms: i64, max_ms: i64, fails: u32) -> i64 {
    let base = u64::try_from(base_ms.max(0)).unwrap_or(0);
    let max_v = u64::try_from(max_ms.max(0)).unwrap_or(0);
    let shift = fails.min(30);
    let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    let scaled = base.saturating_mul(factor).min(max_v);
    i64::try_from(scaled).unwrap_or(i64::MAX)
}

fn has_queued_chunk(st: &AttInternalState, att: &EventId, idx: u32) -> bool {
    st.persist_outbox.iter().any(|item| {
        matches!(
            item,
            AttPersistItem::Chunk { att: a, idx: i, .. } if a == att && *i == idx
        )
    })
}

fn is_held_or_queued(st: &AttInternalState, att: &EventId, idx: u32) -> bool {
    st.have.get(att).is_some_and(|s| s.contains(&idx)) || has_queued_chunk(st, att, idx)
}

fn is_complete_held_or_queued(st: &AttInternalState, att: &EventId, desc: &AttachmentDesc) -> bool {
    if desc.n_chunks == 0 {
        return false;
    }
    if is_complete_held(desc, st.have.get(att)) {
        return true;
    }
    // Only scan queued chunks when `persist_outbox` actually holds chunks for `att`.
    let mut queued: BTreeSet<u32> = BTreeSet::new();
    for item in &st.persist_outbox {
        if let AttPersistItem::Chunk { att: a, idx, .. } = item
            && a == att
            && u64::from(*idx) < desc.n_chunks
        {
            queued.insert(*idx);
        }
    }
    if queued.is_empty() {
        return false;
    }
    if let Some(held) = st.have.get(att) {
        for &idx in held {
            if u64::from(idx) < desc.n_chunks {
                queued.insert(idx);
            }
        }
    }
    (queued.len() as u64) == desc.n_chunks
}

fn is_pullable(st: &AttInternalState, att: &EventId) -> bool {
    if st.att_status.get(att) != Some(&AttAdmissionStatus::Admitted) {
        return false;
    }
    let Some((_, desc)) = st.descs.get(att) else {
        return false;
    };
    !is_complete_held_or_queued(st, att, desc)
}

fn has_candidate_holder(
    st: &AttInternalState,
    att: &EventId,
    sender: &str,
    i: u32,
    roster: &BTreeMap<PeerId, PeerStatus>,
    peers: &[PeerId],
) -> bool {
    peers.iter().any(|h| {
        h != &st.self_id
            && roster.get(h).copied().unwrap_or(PeerStatus::N) == PeerStatus::J
            && (h == sender || st.hint.get(att).and_then(|m| m.get(h)).is_some_and(|s| s.contains(&i)))
    })
}

fn arm_att_act_retry(deps: &AttDeps) {
    let _ = funga_stroma::after(
        "att_act_retry",
        Duration::from_millis(20),
        deps.act_cmd,
        AttActCmd::Flush,
    );
}

fn trigger_act_flush(st: &AttInternalState, deps: &AttDeps) {
    if !st.persist_outbox.is_empty() || !st.wire_outbox.is_empty() || st.active_pull.is_some() {
        match deps.act_cmd.try_send(AttActCmd::Flush) {
            Ok(()) => {}
            Err(CallError::Full) => arm_att_act_retry(deps),
            Err(e) => {
                funga_stroma::log(&format!(
                    "chat-room/att({}): AttActCmd::Flush try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }
}

fn latch_corrupt(st: &mut AttInternalState, reason: String) {
    st.store_corrupt = Some(reason.clone());
    st.persist_outbox.clear();
    st.wire_outbox.clear();
    st.active_pull = None;
    if st.halt_on_corrupt {
        funga_stroma::halt_failed(&reason);
    }
}

async fn persist_att_status(deps: &AttDeps, att: &EventId, status: AttAdmissionStatus) -> Result<bool, CallError> {
    let key = meta_att_status_key(att);
    let bytes = encode_versioned(&PersistedAttStatus { status });
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

async fn persist_quota(deps: &AttDeps, quota: u64) -> Result<bool, CallError> {
    let key = META_QUOTA_KEY.to_string();
    let bytes = encode_versioned(&PersistedQuota { quota });
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

async fn persist_bad_count(deps: &AttDeps, holder: &str, count: u64) -> Result<bool, CallError> {
    let key = meta_bad_key(holder);
    let bytes = encode_versioned(&PersistedBadCount { count });
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

async fn persist_chunk(
    deps: &AttDeps,
    att: &EventId,
    idx: u32,
    bytes: Vec<u8>,
    proof: Vec<[u8; 32]>,
) -> Result<bool, CallError> {
    let key = chunk_entry_key(att, idx);
    let rec = PersistedChunk { bytes, proof };
    let raw = encode_versioned(&rec);
    Ok(deps.store_put.ask(Put { key, val: raw }).await?.is_stored())
}

fn gc_req_answered(st: &mut AttInternalState) {
    let live_ids: BTreeSet<u64> = st.outstanding.values().map(|e| e.req_id).collect();
    st.req_answered.retain(|id, _| live_ids.contains(id));
}

fn sealed_attachment_geometry(plain_size: u64, stored_chunk_size: u64) -> Option<(u64, u64, u64)> {
    if plain_size < 1 || stored_chunk_size < 17 {
        return None;
    }
    let plain_piece = stored_chunk_size.saturating_sub(16);
    let n_chunks = plain_size.div_ceil(plain_piece);
    let tag_total = n_chunks.checked_mul(16)?;
    let stored_size = plain_size.checked_add(tag_total)?;
    Some((plain_piece, n_chunks, stored_size))
}

fn decide_admission_for_mode(st: &AttInternalState, desc: &AttachmentDesc) -> AttAdmissionStatus {
    if st.encrypted_mode {
        logic::decide_att_admission_sealed(
            desc,
            st.chunk_min,
            st.chunk_max,
            st.n_max,
            st.att_limit,
            st.used,
            st.quota,
        )
    } else {
        logic::decide_att_admission(
            desc,
            st.chunk_min,
            st.chunk_max,
            st.n_max,
            st.att_limit,
            st.used,
            st.quota,
        )
    }
}

fn recompute_used(st: &mut AttInternalState) {
    let mut used = 0u64;
    for (att, (_, desc)) in &st.descs {
        let status = st.att_status.get(att).copied();
        let charge = status == Some(AttAdmissionStatus::Admitted)
            || (status == Some(AttAdmissionStatus::Unreadable)
                && st.crypto_mutant_code == CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA);
        if charge {
            used = used.saturating_add(desc.size);
        }
    }
    st.used = used;
}

/// Apply newly shown attachments synchronously ("decide in one handler") and queue durable
/// admission status writes to `st.persist_outbox`.
fn apply_shown_atts_sync(st: &mut AttInternalState, deps: &AttDeps, atts: Vec<ShownAttInfo>) {
    for info in atts {
        st.shown_atts.insert(info.shown_key, info.id.clone());
        st.descs.insert(info.id.clone(), (info.sender, info.desc.clone()));
        if st.att_status.contains_key(&info.id) {
            continue;
        }
        let dec = decide_admission_for_mode(st, &info.desc);
        if dec == AttAdmissionStatus::Admitted {
            st.used = st.used.saturating_add(info.desc.size);
        }
        st.att_status.insert(info.id.clone(), dec);
        if st.extended_features {
            st.persist_outbox.push(AttPersistItem::AttStatus {
                att: info.id,
                status: dec,
            });
        }
    }
    trigger_act_flush(st, deps);
}

fn apply_peers_left_sync(st: &mut AttInternalState, peers: &[PeerId]) {
    if !peers.is_empty() {
        let left_set: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
        st.outstanding.retain(|(_, _, h), _| !left_set.contains(h.as_str()));
        gc_req_answered(st);
        for hmap in st.hint.values_mut() {
            hmap.retain(|h, _| !left_set.contains(h.as_str()));
        }
        st.probed.clear();
        st.active_pull = None;
    }
}

fn apply_self_left_sync(st: &mut AttInternalState) {
    st.outstanding.clear();
    st.req_answered.clear();
    st.hint.clear();
    st.probed.clear();
    st.active_pull = None;
}

/// Hydrate `AttCache` and reconcile durable attachment metadata and lazy chunk keys on both cold
/// fresh-runtime boot and in-place restart (no `booted` guard in host state).
async fn ensure_hydrated(
    st: &mut AttInternalState,
    deps: &AttDeps,
    cache: &mut AttCache,
    boot_identity: Option<(RoomId, PeerId)>,
) -> Result<(), CallError> {
    if cache.hydrated && boot_identity.is_none() {
        return Ok(());
    }

    let is_cold_boot = st.self_id.is_empty();
    let cfg = deps.cfg.get()?.unwrap_or_default();
    if let Some((room_id, self_id)) = boot_identity {
        st.room_id = room_id;
        st.self_id = self_id;
    } else if is_cold_boot && !cfg.peer_id.is_empty() {
        st.room_id = cfg.room_id.clone();
        st.self_id = cfg.peer_id.clone();
    }
    st.extended_features = cfg.extended_features;
    st.encrypted_mode = cfg.encrypted_mode;
    st.halt_on_corrupt = cfg.halt_on_corrupt;
    st.use_wall_clock = cfg.use_wall_clock;
    st.w = cfg.w;
    st.chunk_max = cfg.chunk_max;
    st.chunk_min = cfg.chunk_min;
    st.n_max = cfg.n_max;
    st.att_limit = cfg.att_limit;
    st.req_timeout_ms = cfg.req_timeout_ms;
    st.req_timeout_max_ms = cfg.req_timeout_max_ms;
    st.mutant_code = cfg.mutant_code;
    st.crypto_mutant_code = cfg.crypto_mutant_code;

    if let Some(reason) = st.store_corrupt.clone() {
        if st.halt_on_corrupt {
            funga_stroma::halt_failed(&reason);
        }
        cache.hydrated = true;
        return Ok(());
    }

    if is_cold_boot {
        // Reset volatile state on cold boot / crash-restart.
        st.unsolicited = 0;
        st.bad_reqs.clear();
        st.next_req_id = 1;
        st.outstanding.clear();
        st.req_answered.clear();
        st.hint.clear();
        st.fails.clear();
        st.probed.clear();
        st.last_storage_error = None;
        st.shown_atts.clear();
        st.descs.clear();
        st.att_status.clear();
        st.have.clear();
        st.bad_chunks.clear();
        st.persist_outbox.clear();
        st.wire_outbox.clear();
        st.active_pull = None;
        st.quota = cfg.room_quota;
        st.used = 0;
    }

    if !cache.hydrated && st.extended_features && !st.self_id.is_empty() {
        // 1. Restore persisted quota (default-halt via `funga_trametes::read_versioned`)
        let qkey = META_QUOTA_KEY;
        let qres = if st.halt_on_corrupt {
            read_versioned::<PersistedQuota>(deps.store_get, qkey).await
        } else {
            read_versioned_soft::<PersistedQuota>(deps.store_get, qkey).await
        };
        match qres {
            Ok(Some(rec)) => {
                st.quota = rec.quota;
            }
            Ok(None) => {
                if is_cold_boot {
                    st.quota = cfg.room_quota;
                }
            }
            Err(err) => {
                latch_corrupt(st, format!("corrupt store entry at `{qkey}`: {err}"));
                cache.hydrated = true;
                return Ok(());
            }
        }
        for item in &st.persist_outbox {
            if let AttPersistItem::Quota(q) = item {
                st.quota = *q;
            }
        }

        // 2. Restore persisted attachment admission decisions (disk authoritative + un-flushed outbox)
        const META_SCAN_PAGE: u32 = 256;
        let apfx = META_ATT_STATUS_PREFIX;
        let arows = match crate::store_scan_prefix_all(deps.store_scan, apfx, META_SCAN_PAGE).await? {
            Ok(rows) => rows,
            Err(err) => {
                latch_corrupt(st, format!("corrupt store scan at `{apfx}`: {err}"));
                cache.hydrated = true;
                return Ok(());
            }
        };
        let mut disk_status: BTreeMap<EventId, AttAdmissionStatus> = BTreeMap::new();
        for (k, raw) in arows {
            let Some(att_id) = parse_att_status_key(apfx, &k) else {
                continue;
            };
            let dec = if st.halt_on_corrupt {
                decode_versioned_or_halt::<PersistedAttStatus>(&k, &raw)
            } else {
                decode_versioned::<PersistedAttStatus>(&k, &raw)
            };
            match dec {
                Ok(rec) => {
                    disk_status.insert(att_id, rec.status);
                }
                Err(err) => {
                    latch_corrupt(st, format!("corrupt store entry at `{k}`: {err}"));
                    cache.hydrated = true;
                    return Ok(());
                }
            }
        }
        st.att_status = disk_status;
        for item in &st.persist_outbox {
            if let AttPersistItem::AttStatus { att, status } = item {
                st.att_status.insert(att.clone(), *status);
            }
        }

        // 3. Restore persisted bad_chunks counters
        let bpfx = META_BAD_PREFIX;
        let brows = match crate::store_scan_prefix_all(deps.store_scan, bpfx, META_SCAN_PAGE).await? {
            Ok(rows) => rows,
            Err(err) => {
                latch_corrupt(st, format!("corrupt store scan at `{bpfx}`: {err}"));
                cache.hydrated = true;
                return Ok(());
            }
        };
        for (k, raw) in brows {
            let Some(holder) = k.strip_prefix(bpfx) else {
                continue;
            };
            let dec = if st.halt_on_corrupt {
                decode_versioned_or_halt::<PersistedBadCount>(&k, &raw)
            } else {
                decode_versioned::<PersistedBadCount>(&k, &raw)
            };
            match dec {
                Ok(rec) if rec.count > 0 => {
                    let entry = st.bad_chunks.entry(holder.to_string()).or_insert(0);
                    *entry = (*entry).max(rec.count);
                }
                Ok(_) => {}
                Err(err) => {
                    latch_corrupt(st, format!("corrupt store entry at `{k}`: {err}"));
                    cache.hydrated = true;
                    return Ok(());
                }
            }
        }

        // 4. Lazy chunk index restore: list keys only without reading chunk bytes on boot.
        let cpfx = CHUNK_PREFIX;
        let ckeys = match crate::store_list_prefix_all(deps.store_list, cpfx).await? {
            Ok(keys) => keys,
            Err(err) => {
                latch_corrupt(st, format!("corrupt store list at `{cpfx}`: {err}"));
                cache.hydrated = true;
                return Ok(());
            }
        };
        if is_cold_boot {
            st.have.clear();
        }
        for k in ckeys {
            if let Some((att_id, idx)) = parse_chunk_entry_key(cpfx, &k) {
                st.have.entry(att_id).or_default().insert(idx);
            }
        }
    }

    cache.hydrated = true;
    trigger_act_flush(st, deps);
    Ok(())
}

/// Compute chunk assignments `(holder, indices ascending)` in `peers` order for one attachment
/// under the current `w - |outstanding|` credit budget.
fn plan_chunks_for_att(
    st: &AttInternalState,
    att: &EventId,
    roster: &BTreeMap<PeerId, PeerStatus>,
    peers: &[PeerId],
) -> Vec<(PeerId, Vec<u32>)> {
    let mut budget = (st.w as usize).saturating_sub(st.outstanding.len());
    if budget == 0 {
        return Vec::new();
    }
    let Some((sender, desc)) = st.descs.get(att) else {
        return Vec::new();
    };
    let Ok(n_u32) = u32::try_from(desc.n_chunks) else {
        return Vec::new();
    };

    let mut given: BTreeMap<PeerId, Vec<u32>> = BTreeMap::new();
    for i in 0..n_u32 {
        if budget == 0 {
            break;
        }
        if is_held_or_queued(st, att, i) {
            continue;
        }
        if st.outstanding.keys().any(|(a, idx, _)| a == att && *idx == i) {
            continue;
        }

        // Pick candidate `h` minimizing `(fails[h], given[h].len(), peer_order)`
        let mut best: Option<((u32, usize, usize), PeerId)> = None;
        for (peer_idx, h) in peers.iter().enumerate() {
            if h == &st.self_id || roster.get(h).copied().unwrap_or(PeerStatus::N) != PeerStatus::J {
                continue;
            }
            let is_candidate = h == sender || st.hint.get(att).and_then(|m| m.get(h)).is_some_and(|s| s.contains(&i));
            if !is_candidate {
                continue;
            }
            let key = (
                st.fails.get(h).copied().unwrap_or(0),
                given.get(h).map_or(0, Vec::len),
                peer_idx,
            );
            let take = match &best {
                None => true,
                Some((bk, _)) => key < *bk,
            };
            if take {
                best = Some((key, h.clone()));
            }
        }

        if let Some((_, best_h)) = best {
            given.entry(best_h).or_default().push(i);
            budget = budget.saturating_sub(1);
        }
    }

    let mut ordered = Vec::new();
    for h in peers {
        if let Some(indices) = given.remove(h)
            && !indices.is_empty()
        {
            ordered.push((h.clone(), indices));
        }
    }
    ordered
}

// Handler 1: commands

async fn on_att_cmd(
    msg: In<AttCmd>,
    st: &mut AttInternalState,
    mut cache: Local<AttCache>,
    deps: AttDeps,
) -> Result<Reply<AttReply>, CallError> {
    let cmd = msg.into_inner();

    if let AttCmd::Boot {
        room_id,
        self_id,
        restored_shown_atts,
        first,
        last,
    } = cmd
    {
        ensure_hydrated(
            st,
            &deps,
            &mut cache,
            if first { Some((room_id, self_id)) } else { None },
        )
        .await?;
        if let Some(ref reason) = st.store_corrupt {
            return Ok(Reply(AttReply {
                ok: false,
                store_corrupt: Some(reason.clone()),
                ..AttReply::default()
            }));
        }

        // Rebuild canonical shown attachment index from authoritative `RoomLogPlugin` log across
        // byte-bounded `{ first, last }` portions.
        if first {
            st.shown_atts.clear();
            st.descs.clear();
        }
        for info in &restored_shown_atts {
            st.shown_atts.insert(info.shown_key.clone(), info.id.clone());
            st.descs
                .insert(info.id.clone(), (info.sender.clone(), info.desc.clone()));
        }

        if !last {
            return Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }));
        }

        // Final portion: discard any orphan `att_status` or `have` keys that belong to an
        // uncommitted pre-crash `SendAttachment` (never committed to durable `log/`), and clip
        // chunk indices to `n_chunks`. In encrypted mode, also delete orphan chunks and resume
        // chunk cleanup for any attachment persisted as `Unreadable`.
        let live_descs = st.descs.clone();
        st.att_status.retain(|att, _| live_descs.contains_key(att));
        let mut cleanup_chunks: Vec<(EventId, u32)> = Vec::new();
        st.have.retain(|att, indices| {
            let is_unreadable = st.att_status.get(att) == Some(&AttAdmissionStatus::Unreadable);
            let Some((_, desc)) = live_descs.get(att) else {
                if st.encrypted_mode {
                    for &idx in indices.iter() {
                        cleanup_chunks.push((att.clone(), idx));
                    }
                }
                return false;
            };
            if is_unreadable {
                if st.encrypted_mode {
                    for &idx in indices.iter() {
                        cleanup_chunks.push((att.clone(), idx));
                    }
                }
                return false;
            }
            indices.retain(|&idx| {
                let keep = u64::from(idx) < desc.n_chunks;
                if !keep && st.encrypted_mode {
                    cleanup_chunks.push((att.clone(), idx));
                }
                keep
            });
            !indices.is_empty()
        });
        for (att, idx) in cleanup_chunks {
            st.persist_outbox.push(AttPersistItem::DeleteChunk { att, idx });
        }

        recompute_used(st);

        // Decide any shown attachment that lacked a persisted decision (e.g. crash right after log
        // write), in canonical `shown_key` order across all restored portions.
        let shown_ids: Vec<EventId> = st.shown_atts.values().cloned().collect();
        for att_id in shown_ids {
            if !st.att_status.contains_key(&att_id)
                && let Some((_, desc)) = st.descs.get(&att_id).cloned()
            {
                let dec = decide_admission_for_mode(st, &desc);
                if dec == AttAdmissionStatus::Admitted {
                    st.used = st.used.saturating_add(desc.size);
                }
                st.att_status.insert(att_id.clone(), dec);
                if st.extended_features {
                    st.persist_outbox.push(AttPersistItem::AttStatus {
                        att: att_id,
                        status: dec,
                    });
                }
            }
        }
        trigger_act_flush(st, &deps);

        return Ok(Reply(AttReply {
            ok: true,
            ..AttReply::default()
        }));
    }

    ensure_hydrated(st, &deps, &mut cache, None).await?;
    if let Some(ref reason) = st.store_corrupt {
        return Ok(Reply(AttReply {
            ok: false,
            refuse_code: Some(RefuseCode::Other),
            refuse_reason: Some(reason.clone()),
            store_corrupt: Some(reason.clone()),
            ..AttReply::default()
        }));
    }

    match cmd {
        AttCmd::Boot { .. } => Ok(Reply(AttReply {
            ok: true,
            ..AttReply::default()
        })),

        AttCmd::OnShownAtts { atts } => {
            apply_shown_atts_sync(st, &deps, atts);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::CheckCreateLimits { size, chunk_size } => {
            if st.encrypted_mode {
                let Some((_, n_chunks, stored_size)) = sealed_attachment_geometry(size, chunk_size) else {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some(format!(
                            "sealed attachment plain_size={size} stored_chunk_size={chunk_size} invalid (need >= 1 plain byte and chunk_size >= 17)"
                        )),
                        ..AttReply::default()
                    }));
                };
                if chunk_size > st.chunk_max
                    || stored_size > st.att_limit
                    || n_chunks > st.n_max
                    || (n_chunks > 1 && chunk_size < st.chunk_min)
                {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some(format!(
                            "sealed attachment stored_size={stored_size} chunk_size={chunk_size} n_chunks={n_chunks} violates limits (att_limit={}, chunk_min={}, chunk_max={}, n_max={})",
                            st.att_limit, st.chunk_min, st.chunk_max, st.n_max
                        )),
                        ..AttReply::default()
                    }));
                }
                if st.used.saturating_add(stored_size) > st.quota {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Quota),
                        refuse_reason: Some(format!(
                            "sealed attachment stored_size={stored_size} exceeds remaining room quota (used={}, quota={})",
                            st.used, st.quota
                        )),
                        ..AttReply::default()
                    }));
                }
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            let n_chunks = if chunk_size == 0 { 0 } else { size.div_ceil(chunk_size) };
            // Local send limits: too_large if size < 1, chunk_size < 1, chunk_size > chunk_max,
            // size > att_limit, n_chunks > n_max, or (n_chunks > 1 && chunk_size < chunk_min).
            if size < 1
                || chunk_size < 1
                || chunk_size > st.chunk_max
                || size > st.att_limit
                || n_chunks > st.n_max
                || (n_chunks > 1 && chunk_size < st.chunk_min)
            {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some(format!(
                        "attachment size={size} chunk_size={chunk_size} n_chunks={n_chunks} violates limits (att_limit={}, chunk_min={}, chunk_max={}, n_max={})",
                        st.att_limit, st.chunk_min, st.chunk_max, st.n_max
                    )),
                    ..AttReply::default()
                }));
            }
            if st.used.saturating_add(size) > st.quota {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::Quota),
                    refuse_reason: Some(format!(
                        "attachment size={size} exceeds remaining room quota (used={}, quota={})",
                        st.used, st.quota
                    )),
                    ..AttReply::default()
                }));
            }
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::StoreOwnAttachment {
            id,
            data,
            chunk_size,
            name,
            mime,
            bad_key,
        } => {
            if st.encrypted_mode {
                let plain_size = data.len() as u64;
                let Some((plain_piece, n_chunks, stored_size)) = sealed_attachment_geometry(plain_size, chunk_size)
                else {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("empty attachment or stored chunk_size < 17".into()),
                        ..AttReply::default()
                    }));
                };
                let (Ok(piece_usize), Ok(n_usize)) = (usize::try_from(plain_piece), usize::try_from(n_chunks)) else {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("chunk geometry out of range".into()),
                        ..AttReply::default()
                    }));
                };
                let ak = match deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::DrawAttKey { seq: id.seq })
                    .await?
                {
                    CryptoBridgeResp::AttKey(ak) => ak,
                    CryptoBridgeResp::NoRand => {
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some("randomness unavailable (no_rand)".into()),
                            ..AttReply::default()
                        }));
                    }
                    other => {
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("failed to draw attachment key: {other:?}")),
                            ..AttReply::default()
                        }));
                    }
                };
                let mut sealed_chunks: Vec<Vec<u8>> = Vec::with_capacity(n_usize);
                let mut leaves: Vec<[u8; 32]> = Vec::with_capacity(n_usize);
                for (idx, piece) in data.chunks(piece_usize).enumerate() {
                    let sealed = match deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::SealAttChunk {
                            ak: ak.clone(),
                            idx: idx as u64,
                            n_chunks,
                            plaintext: piece.to_vec(),
                            bad_key,
                        })
                        .await?
                    {
                        CryptoBridgeResp::Bytes(b) => b,
                        other => {
                            return Ok(Reply(AttReply {
                                ok: false,
                                refuse_code: Some(RefuseCode::Other),
                                refuse_reason: Some(format!("failed to seal attachment chunk {idx}: {other:?}")),
                                ..AttReply::default()
                            }));
                        }
                    };
                    leaves.push(leaf_hash(&sealed));
                    sealed_chunks.push(sealed);
                }
                let Some((tree_root, levels)) = build_merkle_levels(leaves) else {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("empty attachment".into()),
                        ..AttReply::default()
                    }));
                };
                let root = root_hash(stored_size, &tree_root);
                let mut written_indices = BTreeSet::new();
                for (idx, stored_bytes) in sealed_chunks.into_iter().enumerate() {
                    let Ok(idx_u32) = u32::try_from(idx) else {
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::TooLarge),
                            refuse_reason: Some("chunk count overflows u32".into()),
                            ..AttReply::default()
                        }));
                    };
                    let proof = proof_from_levels(&levels, idx);
                    let ok = persist_chunk(&deps, &id, idx_u32, stored_bytes, proof).await?;
                    if !ok {
                        let msg = format!("storage full while persisting own chunk {idx_u32}");
                        st.last_storage_error = Some(msg.clone());
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::StorageFull),
                            refuse_reason: Some(msg),
                            ..AttReply::default()
                        }));
                    }
                    written_indices.insert(idx_u32);
                }
                let status_ok = persist_att_status(&deps, &id, AttAdmissionStatus::Admitted).await?;
                if !status_ok {
                    let msg = "storage full while persisting own attachment admission".to_string();
                    st.last_storage_error = Some(msg.clone());
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::StorageFull),
                        refuse_reason: Some(msg),
                        ..AttReply::default()
                    }));
                }
                st.last_storage_error = None;
                st.att_status.insert(id.clone(), AttAdmissionStatus::Admitted);
                st.have.insert(id, written_indices);
                st.used = st.used.saturating_add(stored_size);

                let desc = AttachmentDesc {
                    root,
                    size: stored_size,
                    n_chunks,
                    chunk_size,
                    name,
                    mime,
                    key_ref: ak,
                };
                return Ok(Reply(AttReply {
                    ok: true,
                    desc: Some(desc),
                    ..AttReply::default()
                }));
            }

            let size = data.len() as u64;
            let Ok(cs_usize) = usize::try_from(chunk_size) else {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some("chunk_size out of range".into()),
                    ..AttReply::default()
                }));
            };
            let Some((root, entries)) = build_attachment_tree_in_memory(&data, cs_usize) else {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some("empty attachment or zero chunk_size".into()),
                    ..AttReply::default()
                }));
            };
            let n_chunks = entries.len() as u64;
            let mut written_indices = BTreeSet::new();
            for (idx, (chunk_bytes, proof)) in entries.into_iter().enumerate() {
                let Ok(idx_u32) = u32::try_from(idx) else {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("chunk count overflows u32".into()),
                        ..AttReply::default()
                    }));
                };
                let ok = persist_chunk(&deps, &id, idx_u32, chunk_bytes, proof).await?;
                if !ok {
                    let msg = format!("storage full while persisting own chunk {idx_u32}");
                    st.last_storage_error = Some(msg.clone());
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::StorageFull),
                        refuse_reason: Some(msg),
                        ..AttReply::default()
                    }));
                }
                written_indices.insert(idx_u32);
            }
            let status_ok = persist_att_status(&deps, &id, AttAdmissionStatus::Admitted).await?;
            if !status_ok {
                let msg = "storage full while persisting own attachment admission".to_string();
                st.last_storage_error = Some(msg.clone());
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::StorageFull),
                    refuse_reason: Some(msg),
                    ..AttReply::default()
                }));
            }
            st.last_storage_error = None;
            st.att_status.insert(id.clone(), AttAdmissionStatus::Admitted);
            st.have.insert(id, written_indices);
            st.used = st.used.saturating_add(size);

            let desc = AttachmentDesc {
                root,
                size,
                n_chunks,
                chunk_size,
                name,
                mime,
                key_ref: String::new(),
            };
            Ok(Reply(AttReply {
                ok: true,
                desc: Some(desc),
                ..AttReply::default()
            }))
        }

        AttCmd::RollbackPendingOwn { id, size } => {
            if st.att_status.remove(&id) == Some(AttAdmissionStatus::Admitted) {
                st.used = st.used.saturating_sub(size);
            }
            if let Some(held) = st.have.remove(&id)
                && st.encrypted_mode
            {
                for idx in held {
                    st.persist_outbox
                        .push(AttPersistItem::DeleteChunk { att: id.clone(), idx });
                }
                trigger_act_flush(st, &deps);
            }
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::ChooseFile { token } => match deps.file_choose.ask(FileChooseReq { token }).await {
            Ok(Ok(meta_opt)) => Ok(Reply(AttReply {
                ok: true,
                picked_file: meta_opt,
                ..AttReply::default()
            })),
            Ok(Err(err)) => Ok(Reply(AttReply {
                ok: false,
                refuse_code: Some(RefuseCode::Other),
                refuse_reason: Some(err),
                ..AttReply::default()
            })),
            Err(err) => Ok(Reply(AttReply {
                ok: false,
                refuse_code: Some(RefuseCode::Other),
                refuse_reason: Some(format!("file chooser unavailable: {err:?}")),
                ..AttReply::default()
            })),
        },

        AttCmd::CloseFile { handle } => {
            let _ = deps.file_close.ask(FileCloseReq { handle }).await;
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::StoreOwnAttachmentFromFile { id, meta, chunk_size } => {
            let plain_size = meta.size;
            let handle = meta.handle;
            let (read_piece_size, n_chunks, stored_size, att_key) = if st.encrypted_mode {
                let Some((plain_piece, n_c, s_size)) = sealed_attachment_geometry(plain_size, chunk_size) else {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("invalid sealed file chunk geometry".into()),
                        ..AttReply::default()
                    }));
                };
                let ak = match deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::DrawAttKey { seq: id.seq })
                    .await?
                {
                    CryptoBridgeResp::AttKey(ak) => ak,
                    CryptoBridgeResp::NoRand => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some("randomness unavailable (no_rand)".into()),
                            ..AttReply::default()
                        }));
                    }
                    other => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("draw att key failed: {other:?}")),
                            ..AttReply::default()
                        }));
                    }
                };
                (plain_piece, n_c, s_size, Some(ak))
            } else {
                let n_c = plain_size.div_ceil(chunk_size);
                (chunk_size, n_c, plain_size, None)
            };

            let Ok(n_usize) = usize::try_from(n_chunks) else {
                let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some("n_chunks out of range".into()),
                    ..AttReply::default()
                }));
            };

            // Pass 1 (streaming): read 64 KiB chunks, seal if encrypted, compute leaf hashes only (~25 KiB for 50 MiB).
            let mut leaves = Vec::with_capacity(n_usize);
            for i in 0..n_chunks {
                let Some(want_len) = expected_chunk_len(plain_size, read_piece_size, n_chunks, i) else {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("invalid chunk geometry".into()),
                        ..AttReply::default()
                    }));
                };
                let Ok(len_u32) = u32::try_from(want_len) else {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("chunk length overflows u32".into()),
                        ..AttReply::default()
                    }));
                };
                let offset = i.saturating_mul(read_piece_size);
                let plain_bytes = match deps
                    .file_read_slice
                    .ask(FileReadSliceReq {
                        handle: handle.clone(),
                        offset,
                        len: len_u32,
                    })
                    .await
                {
                    Ok(Ok(b)) if b.len() == want_len => b,
                    Ok(Ok(b)) => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!(
                                "short file read at chunk {i}: expected {want_len}, got {}",
                                b.len()
                            )),
                            ..AttReply::default()
                        }));
                    }
                    Ok(Err(err)) => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(err),
                            ..AttReply::default()
                        }));
                    }
                    Err(err) => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("file read failed: {err:?}")),
                            ..AttReply::default()
                        }));
                    }
                };
                let stored_bytes = if let Some(ref ak) = att_key {
                    match deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::SealAttChunk {
                            ak: ak.clone(),
                            idx: i,
                            n_chunks,
                            plaintext: plain_bytes,
                            bad_key: false,
                        })
                        .await?
                    {
                        CryptoBridgeResp::Bytes(b) => b,
                        other => {
                            let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                            return Ok(Reply(AttReply {
                                ok: false,
                                refuse_code: Some(RefuseCode::Other),
                                refuse_reason: Some(format!("pass-1 seal failed at chunk {i}: {other:?}")),
                                ..AttReply::default()
                            }));
                        }
                    }
                } else {
                    plain_bytes
                };
                leaves.push(leaf_hash(&stored_bytes));
            }

            let Some((tree_root, levels)) = build_merkle_levels(leaves) else {
                let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some("empty file".into()),
                    ..AttReply::default()
                }));
            };
            let root = root_hash(stored_size, &tree_root);

            // Pass 2 (streaming): re-read each chunk, seal if encrypted, re-verify leaf hash against
            // Pass-1 (`levels[0][i]`, catching mid-send native file modification), attach proof, persist.
            let mut written_indices = BTreeSet::new();
            for i in 0..n_chunks {
                let Some(want_len) = expected_chunk_len(plain_size, read_piece_size, n_chunks, i) else {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("invalid chunk geometry on pass 2".into()),
                        ..AttReply::default()
                    }));
                };
                let (Ok(len_u32), Ok(idx_u32), Ok(idx_usize)) =
                    (u32::try_from(want_len), u32::try_from(i), usize::try_from(i))
                else {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::TooLarge),
                        refuse_reason: Some("chunk index overflows u32 on pass 2".into()),
                        ..AttReply::default()
                    }));
                };
                let offset = i.saturating_mul(read_piece_size);
                let plain_bytes = match deps
                    .file_read_slice
                    .ask(FileReadSliceReq {
                        handle: handle.clone(),
                        offset,
                        len: len_u32,
                    })
                    .await
                {
                    Ok(Ok(b)) if b.len() == want_len => b,
                    other => {
                        let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("pass-2 read failed at chunk {i}: {other:?}")),
                            ..AttReply::default()
                        }));
                    }
                };
                let stored_bytes = if let Some(ref ak) = att_key {
                    match deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::SealAttChunk {
                            ak: ak.clone(),
                            idx: i,
                            n_chunks,
                            plaintext: plain_bytes,
                            bad_key: false,
                        })
                        .await?
                    {
                        CryptoBridgeResp::Bytes(b) => b,
                        other => {
                            let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                            return Ok(Reply(AttReply {
                                ok: false,
                                refuse_code: Some(RefuseCode::Other),
                                refuse_reason: Some(format!("pass-2 seal failed at chunk {i}: {other:?}")),
                                ..AttReply::default()
                            }));
                        }
                    }
                } else {
                    plain_bytes
                };
                let expected_leaf = levels.first().and_then(|l| l.get(idx_usize)).copied();
                if expected_leaf != Some(leaf_hash(&stored_bytes)) {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(format!(
                            "file modified mid-send at chunk {i}: pass-2 leaf hash mismatch"
                        )),
                        ..AttReply::default()
                    }));
                }
                let proof = proof_from_levels(&levels, idx_usize);
                let ok = persist_chunk(&deps, &id, idx_u32, stored_bytes, proof).await?;
                if !ok {
                    let _ = deps.file_close.ask(FileCloseReq { handle }).await;
                    let msg = format!("storage full while persisting streamed chunk {idx_u32}");
                    st.last_storage_error = Some(msg.clone());
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::StorageFull),
                        refuse_reason: Some(msg),
                        ..AttReply::default()
                    }));
                }
                written_indices.insert(idx_u32);
            }

            let _ = deps.file_close.ask(FileCloseReq { handle }).await;

            let status_ok = persist_att_status(&deps, &id, AttAdmissionStatus::Admitted).await?;
            if !status_ok {
                let msg = "storage full while persisting attachment admission".to_string();
                st.last_storage_error = Some(msg.clone());
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::StorageFull),
                    refuse_reason: Some(msg),
                    ..AttReply::default()
                }));
            }

            st.last_storage_error = None;
            st.att_status.insert(id.clone(), AttAdmissionStatus::Admitted);
            st.have.insert(id, written_indices);
            st.used = st.used.saturating_add(stored_size);

            let desc = AttachmentDesc {
                root,
                size: stored_size,
                n_chunks,
                chunk_size,
                name: meta.name,
                mime: meta.mime,
                key_ref: att_key.unwrap_or_default(),
            };
            Ok(Reply(AttReply {
                ok: true,
                desc: Some(desc),
                ..AttReply::default()
            }))
        }

        AttCmd::SaveAttachmentToFile { id, save_token } => {
            let Some((_, desc)) = st.descs.get(&id).cloned() else {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::Other),
                    refuse_reason: Some("attachment not found".into()),
                    ..AttReply::default()
                }));
            };
            if !is_complete_held(&desc, st.have.get(&id)) {
                return Ok(Reply(AttReply {
                    ok: false,
                    refuse_code: Some(RefuseCode::Other),
                    refuse_reason: Some("attachment is not complete".into()),
                    ..AttReply::default()
                }));
            }
            let (plain_total_size, write_piece_stride) = if st.encrypted_mode {
                (
                    desc.size.saturating_sub(desc.n_chunks.saturating_mul(16)),
                    desc.chunk_size.saturating_sub(16),
                )
            } else {
                (desc.size, desc.chunk_size)
            };
            let handle = match deps
                .file_save_open
                .ask(FileSaveOpenReq {
                    token: save_token,
                    name: desc.name.clone(),
                    mime: desc.mime.clone(),
                    total_size: plain_total_size,
                })
                .await
            {
                Ok(Ok(h)) => h,
                Ok(Err(err)) => {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(err),
                        ..AttReply::default()
                    }));
                }
                Err(err) => {
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(format!("file save handle unavailable: {err:?}")),
                        ..AttReply::default()
                    }));
                }
            };

            for i in 0..desc.n_chunks {
                let Ok(idx_u32) = u32::try_from(i) else {
                    let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some("chunk index overflows u32".into()),
                        ..AttReply::default()
                    }));
                };
                let key = chunk_entry_key(&id, idx_u32);
                let chunk_res = if st.halt_on_corrupt {
                    read_versioned::<PersistedChunk>(deps.store_get, key.clone()).await
                } else {
                    read_versioned_soft::<PersistedChunk>(deps.store_get, key.clone()).await
                };
                let chunk = match chunk_res {
                    Ok(Some(c)) => c,
                    Ok(None) => {
                        let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("missing persisted chunk {idx_u32}")),
                            ..AttReply::default()
                        }));
                    }
                    Err(err) => {
                        let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                        let reason = format!("corrupt persisted chunk at `{key}`: {err}");
                        latch_corrupt(st, reason.clone());
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(reason.clone()),
                            store_corrupt: Some(reason),
                            ..AttReply::default()
                        }));
                    }
                };
                if !verify_chunk_proof(
                    &desc.root,
                    desc.size,
                    desc.chunk_size,
                    desc.n_chunks,
                    i,
                    &chunk.bytes,
                    &chunk.proof,
                ) {
                    let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(format!("chunk {idx_u32} failed Merkle re-verification")),
                        ..AttReply::default()
                    }));
                }
                let out_bytes = if st.encrypted_mode {
                    match deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::OpenAttChunk {
                            ak: desc.key_ref.clone(),
                            idx: i,
                            n_chunks: desc.n_chunks,
                            stored: chunk.bytes,
                        })
                        .await?
                    {
                        CryptoBridgeResp::Bytes(pt) => pt,
                        other => {
                            let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                            return Ok(Reply(AttReply {
                                ok: false,
                                refuse_code: Some(RefuseCode::Other),
                                refuse_reason: Some(format!("chunk {idx_u32} failed AEAD open: {other:?}")),
                                ..AttReply::default()
                            }));
                        }
                    }
                } else {
                    chunk.bytes
                };
                let offset = i.saturating_mul(write_piece_stride);
                match deps
                    .file_save_write
                    .ask(FileSaveWriteReq {
                        handle: handle.clone(),
                        offset,
                        data: out_bytes,
                    })
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(err),
                            ..AttReply::default()
                        }));
                    }
                    Err(err) => {
                        let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                        return Ok(Reply(AttReply {
                            ok: false,
                            refuse_code: Some(RefuseCode::Other),
                            refuse_reason: Some(format!("save write failed: {err:?}")),
                            ..AttReply::default()
                        }));
                    }
                }
            }

            match deps
                .file_save_finish
                .ask(FileSaveFinishReq { handle: handle.clone() })
                .await
            {
                Ok(Ok(receipt)) => Ok(Reply(AttReply {
                    ok: true,
                    save_receipt: Some(receipt),
                    ..AttReply::default()
                })),
                Ok(Err(err)) => {
                    let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                    Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(err),
                        ..AttReply::default()
                    }))
                }
                Err(err) => {
                    let _ = deps.file_save_abort.ask(FileSaveAbortReq { handle }).await;
                    Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::Other),
                        refuse_reason: Some(format!("save finish failed: {err:?}")),
                        ..AttReply::default()
                    }))
                }
            }
        }

        AttCmd::FetchBytes { id } => {
            let Some((_, desc)) = st.descs.get(&id).cloned() else {
                return Ok(Reply(AttReply {
                    ok: true,
                    bytes_opt: None,
                    ..AttReply::default()
                }));
            };
            if !is_complete_held(&desc, st.have.get(&id)) {
                return Ok(Reply(AttReply {
                    ok: true,
                    bytes_opt: None,
                    ..AttReply::default()
                }));
            }
            if desc.size > MAX_FRAME_BYTES as u64 {
                return Ok(Reply(AttReply {
                    ok: false,
                    bytes_opt: None,
                    refuse_code: Some(RefuseCode::TooLarge),
                    refuse_reason: Some(format!(
                        "attachment size {} exceeds FetchBytes single-message limit ({MAX_FRAME_BYTES}); use SaveAttachmentToFile",
                        desc.size
                    )),
                    ..AttReply::default()
                }));
            }
            let Ok(cap) = usize::try_from(desc.size) else {
                return Ok(Reply(AttReply {
                    ok: true,
                    bytes_opt: None,
                    ..AttReply::default()
                }));
            };
            let mut out = Vec::with_capacity(cap);
            for i in 0..desc.n_chunks {
                let Ok(idx_u32) = u32::try_from(i) else {
                    return Ok(Reply(AttReply {
                        ok: true,
                        bytes_opt: None,
                        ..AttReply::default()
                    }));
                };
                let key = chunk_entry_key(&id, idx_u32);
                let chunk_res = if st.halt_on_corrupt {
                    read_versioned::<PersistedChunk>(deps.store_get, key.clone()).await
                } else {
                    read_versioned_soft::<PersistedChunk>(deps.store_get, key.clone()).await
                };
                let chunk = match chunk_res {
                    Ok(Some(c)) => c,
                    Ok(None) => {
                        return Ok(Reply(AttReply {
                            ok: true,
                            bytes_opt: None,
                            ..AttReply::default()
                        }));
                    }
                    Err(err) => {
                        let reason = format!("corrupt persisted chunk at `{key}`: {err}");
                        latch_corrupt(st, reason.clone());
                        return Ok(Reply(AttReply {
                            ok: false,
                            bytes_opt: None,
                            store_corrupt: Some(reason),
                            ..AttReply::default()
                        }));
                    }
                };
                if st.encrypted_mode {
                    match deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::OpenAttChunk {
                            ak: desc.key_ref.clone(),
                            idx: i,
                            n_chunks: desc.n_chunks,
                            stored: chunk.bytes,
                        })
                        .await?
                    {
                        CryptoBridgeResp::Bytes(pt) => out.extend_from_slice(&pt),
                        _ => {
                            return Ok(Reply(AttReply {
                                ok: true,
                                bytes_opt: None,
                                ..AttReply::default()
                            }));
                        }
                    }
                } else {
                    out.extend_from_slice(&chunk.bytes);
                }
            }
            Ok(Reply(AttReply {
                ok: true,
                bytes_opt: Some(out),
                ..AttReply::default()
            }))
        }

        AttCmd::RequestAttachment { id } => {
            let Some((_, desc)) = st.descs.get(&id).cloned() else {
                return Ok(Reply(AttReply {
                    ok: true,
                    display_state: None,
                    ..AttReply::default()
                }));
            };
            // Explicit user request overrides `refused (quota)` only; never overrides size/malformed.
            // Single idempotent `store/Put` with no follow-up awaits: if a crash happens on resume,
            // `ensure_hydrated` reads `Admitted` back from `meta/att/` under both in-place and cold restart.
            if st.att_status.get(&id) == Some(&AttAdmissionStatus::Quota) {
                let ok = persist_att_status(&deps, &id, AttAdmissionStatus::Admitted).await?;
                if !ok {
                    let msg = "storage full while admitting requested attachment".to_string();
                    st.last_storage_error = Some(msg.clone());
                    let (ds, _, _) = display_state_for(st, &id, &desc);
                    return Ok(Reply(AttReply {
                        ok: false,
                        refuse_code: Some(RefuseCode::StorageFull),
                        refuse_reason: Some(msg),
                        display_state: Some(ds),
                        ..AttReply::default()
                    }));
                }
                st.att_status.insert(id.clone(), AttAdmissionStatus::Admitted);
                st.used = st.used.saturating_add(desc.size);
                st.probed.remove(&id);
            }
            let (ds, _, _) = display_state_for(st, &id, &desc);
            Ok(Reply(AttReply {
                ok: true,
                display_state: Some(ds),
                ..AttReply::default()
            }))
        }

        AttCmd::HaveProbe {
            id,
            holder,
            my_status,
            roster,
        } => {
            // Allowed for any shown attachment-declaring message (including refused); does not touch `probed`.
            // Stateless single `net_send`: no state mutation before or after.
            let allowed = st.extended_features
                && my_status == PeerStatus::J
                && holder != st.self_id
                && roster.get(&holder).copied().unwrap_or(PeerStatus::N) == PeerStatus::J
                && st.descs.contains_key(&id);
            if !allowed {
                return Ok(Reply(AttReply {
                    ok: true,
                    sent_bool: false,
                    ..AttReply::default()
                }));
            }
            let body = FrameBody::ChunkReq {
                att: id,
                idx: Vec::new(),
            };
            let env = Envelope::pack(&st.room_id, &st.self_id, &holder, &body);
            let outcome =
                crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
            Ok(Reply(AttReply {
                ok: true,
                sent_bool: outcome == NetSendOutcome::Accepted,
                ..AttReply::default()
            }))
        }

        AttCmd::SetQuota { quota } => {
            // Decide in one handler (no awaits), persist via `AttActCmd::Flush`.
            st.quota = quota;
            if st.extended_features {
                st.persist_outbox.push(AttPersistItem::Quota(quota));
            }
            // Promote `refused (quota)` in shown order while `used + size <= quota`.
            let ordered_ids: Vec<EventId> = st.shown_atts.values().cloned().collect();
            for att in ordered_ids {
                if st.att_status.get(&att) != Some(&AttAdmissionStatus::Quota) {
                    continue;
                }
                let Some((_, desc)) = st.descs.get(&att).cloned() else {
                    continue;
                };
                if st.used.saturating_add(desc.size) <= st.quota {
                    st.att_status.insert(att.clone(), AttAdmissionStatus::Admitted);
                    st.used = st.used.saturating_add(desc.size);
                    if st.extended_features {
                        st.persist_outbox.push(AttPersistItem::AttStatus {
                            att,
                            status: AttAdmissionStatus::Admitted,
                        });
                    }
                }
            }
            trigger_act_flush(st, &deps);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::Pull {
            connected,
            my_status,
            roster,
            peers,
        } => {
            if !st.extended_features || !connected || my_status != PeerStatus::J || st.last_storage_error.is_some() {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            let pullable: Vec<EventId> = st
                .shown_atts
                .values()
                .filter(|att| is_pullable(st, att))
                .cloned()
                .collect();
            if pullable.is_empty() {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            // Current clock reading (does not run presence/typing sweep).
            let now_ms = crate::read_clock_ms(st.use_wall_clock)?;

            st.active_pull = Some(ActivePull {
                now_ms,
                roster,
                peers,
                att_queue: pullable,
                cur_probed_done: false,
                cur_given: None,
            });
            trigger_act_flush(st, &deps);

            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::InboundChunkReq {
            src,
            att,
            idx,
            my_status,
            roster,
            is_away_for_src,
        } => {
            if !st.extended_features {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            // Check shape first, before membership, shown, or storage:
            // Non-empty `idx` must list distinct indices and at most `w` of them.
            if !idx.is_empty() {
                let mut seen = BTreeSet::new();
                let over_w = idx.len() > (st.w as usize);
                let has_dup = idx.iter().any(|&i| !seen.insert(i));
                if over_w || has_dup {
                    let entry = st.bad_reqs.entry(src).or_insert(0);
                    *entry = entry.saturating_add(1);
                    return Ok(Reply(AttReply {
                        ok: true,
                        ..AttReply::default()
                    }));
                }
            }

            // Membership and shown checks.
            if my_status != PeerStatus::J
                || src == st.self_id
                || roster.get(&src).copied().unwrap_or(PeerStatus::N) != PeerStatus::J
                || !st.descs.contains_key(&att)
            {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            // Encrypted mode: away refusal after shape and membership checks, before any read or frame.
            if st.encrypted_mode && is_away_for_src {
                let _ = deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::RecordCounter {
                        counter: RefusalCounter::AwayRefused,
                    })
                    .await?;
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            if idx.is_empty() {
                // Probe: enqueue `Have` only if holding at least one verified chunk (no awaits).
                if let Some(held) = st.have.get(&att)
                    && !held.is_empty()
                {
                    let body = FrameBody::Have {
                        att,
                        have: held.iter().copied().collect(),
                    };
                    st.wire_outbox
                        .push(Envelope::pack(&st.room_id, &st.self_id, &src, &body));
                    trigger_act_flush(st, &deps);
                }
            } else {
                // Stateless holder serving: check bulk queue room before reading storage.
                for i in idx {
                    if !st.have.get(&att).is_some_and(|s| s.contains(&i)) {
                        continue;
                    }
                    let has_room = crate::check_bulk_cap(
                        st.encrypted_mode,
                        deps.net_check_bulk_cap,
                        deps.crypto_check_bulk_cap,
                        src.clone(),
                    )
                    .await?;
                    if !has_room {
                        // Full bulk queue (refused += 1 on host) or disconnected: 0 storage reads!
                        continue;
                    }
                    let key = chunk_entry_key(&att, i);
                    let chunk_res = if st.halt_on_corrupt {
                        read_versioned::<PersistedChunk>(deps.store_get, key.clone()).await
                    } else {
                        read_versioned_soft::<PersistedChunk>(deps.store_get, key.clone()).await
                    };
                    let chunk = match chunk_res {
                        Ok(Some(c)) => c,
                        Ok(None) => continue,
                        Err(err) => {
                            // Corrupt stored chunk must latch corrupt and halt rather than silently skipping.
                            let reason = format!("corrupt persisted chunk at `{key}`: {err}");
                            latch_corrupt(st, reason.clone());
                            return Ok(Reply(AttReply {
                                ok: false,
                                store_corrupt: Some(reason),
                                ..AttReply::default()
                            }));
                        }
                    };
                    let body = FrameBody::Chunk {
                        att: att.clone(),
                        i,
                        data: chunk.bytes,
                        proof: chunk.proof,
                    };
                    let env = Envelope::pack(&st.room_id, &st.self_id, &src, &body);
                    let _ =
                        crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
                }
            }
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::InboundHave {
            src,
            att,
            have,
            my_status,
            roster,
            is_away_for_src,
        } => {
            // Accepted only if both peers are joined and the message is shown.
            if !st.extended_features
                || my_status != PeerStatus::J
                || roster.get(&src).copied().unwrap_or(PeerStatus::N) != PeerStatus::J
            {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }
            let Some((_, desc)) = st.descs.get(&att) else {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            };
            if st.encrypted_mode && is_away_for_src {
                let _ = deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::RecordCounter {
                        counter: RefusalCounter::AwayRefused,
                    })
                    .await?;
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }
            let filtered: BTreeSet<u32> = have.into_iter().filter(|&i| u64::from(i) < desc.n_chunks).collect();
            st.hint.entry(att).or_default().insert(src, filtered);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::DebugServeAwayChunk { to, att, i } => {
            if !st.encrypted_mode {
                return Ok(Reply(AttReply {
                    ok: true,
                    sent_bool: false,
                    ..AttReply::default()
                }));
            }
            let (data, proof) = if st.have.get(&att).is_some_and(|s| s.contains(&i)) {
                let key = chunk_entry_key(&att, i);
                let chunk_res = if st.halt_on_corrupt {
                    read_versioned::<PersistedChunk>(deps.store_get, key.clone()).await
                } else {
                    read_versioned_soft::<PersistedChunk>(deps.store_get, key.clone()).await
                };
                match chunk_res {
                    Ok(Some(chunk)) => (chunk.bytes, chunk.proof),
                    _ => (vec![0u8; 17], Vec::new()),
                }
            } else {
                (vec![0u8; 17], Vec::new())
            };
            let body = FrameBody::Chunk { att, i, data, proof };
            let env = Envelope::pack(&st.room_id, &st.self_id, &to, &body);
            let outcome =
                crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
            Ok(Reply(AttReply {
                ok: true,
                sent_bool: outcome == NetSendOutcome::Accepted,
                ..AttReply::default()
            }))
        }

        AttCmd::InboundChunk {
            src,
            att,
            i,
            data,
            proof,
            my_status,
            roster,
        } => {
            if !st.extended_features {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }
            // Receiving rules in order:
            // 1. Ignore if receiver is not J; drop if receiver does not consider sender J.
            if my_status != PeerStatus::J || roster.get(&src).copied().unwrap_or(PeerStatus::N) != PeerStatus::J {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }
            // 2. Drop if `(att, i, src)` is not outstanding (`unsolicited += 1`).
            //    Otherwise remove entry, mark request answered, and reset `fails[src] = 0`.
            let key_tuple = (att.clone(), i, src.clone());
            let Some(entry) = st.outstanding.remove(&key_tuple) else {
                st.unsolicited = st.unsolicited.saturating_add(1);
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            };
            st.req_answered.insert(entry.req_id, true);
            gc_req_answered(st);
            st.fails.insert(src.clone(), 0);

            // 3. Verify index, exact length, and BLAKE3 Merkle proof before storing.
            let desc_opt = st.descs.get(&att).cloned();
            let verified = if st.mutant_code == MUTANT_STORE_UNVERIFIED {
                true
            } else if let Some((_, ref desc)) = desc_opt {
                verify_chunk_proof(
                    &desc.root,
                    desc.size,
                    desc.chunk_size,
                    desc.n_chunks,
                    u64::from(i),
                    &data,
                    &proof,
                )
            } else {
                false
            };

            if !verified {
                let new_cnt = st.bad_chunks.get(&src).copied().unwrap_or(0).saturating_add(1);
                st.bad_chunks.insert(src.clone(), new_cnt);
                st.persist_outbox.push(AttPersistItem::BadCount {
                    holder: src,
                    count: new_cnt,
                });
                trigger_act_flush(st, &deps);
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }

            // 3b. In encrypted mode, verify AEAD open second:
            // A chunk that verifies to `root` and fails AEAD open transitions the attachment to
            // terminal `unreadable` (not bad_chunks), counts `att_unreadable`, persists terminal
            // state, clears outstanding requests, deletes stored chunks, and releases quota.
            if st.encrypted_mode
                && let Some((_, ref desc)) = desc_opt
            {
                let open_resp = deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::OpenAttChunk {
                        ak: desc.key_ref.clone(),
                        idx: u64::from(i),
                        n_chunks: desc.n_chunks,
                        stored: data.clone(),
                    })
                    .await?;
                if matches!(open_resp, CryptoBridgeResp::BadChunkMac | CryptoBridgeResp::Err(_)) {
                    let _ = deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::RecordCounter {
                            counter: RefusalCounter::AttUnreadable,
                        })
                        .await?;
                    if st.att_status.get(&att) == Some(&AttAdmissionStatus::Admitted)
                        && st.crypto_mutant_code != CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA
                    {
                        st.used = st.used.saturating_sub(desc.size);
                    }
                    st.att_status.insert(att.clone(), AttAdmissionStatus::Unreadable);
                    st.outstanding.retain(|(a, _, _), _| a != &att);
                    gc_req_answered(st);
                    st.probed.remove(&att);
                    st.active_pull = None;
                    st.persist_outbox
                        .retain(|item| !matches!(item, AttPersistItem::Chunk { att: a, .. } if a == &att));
                    st.persist_outbox.push(AttPersistItem::AttStatus {
                        att: att.clone(),
                        status: AttAdmissionStatus::Unreadable,
                    });
                    if let Some(held_indices) = st.have.remove(&att) {
                        for idx_del in held_indices {
                            st.persist_outbox.push(AttPersistItem::DeleteChunk {
                                att: att.clone(),
                                idx: idx_del,
                            });
                        }
                    }
                    trigger_act_flush(st, &deps);
                    return Ok(Reply(AttReply {
                        ok: true,
                        ..AttReply::default()
                    }));
                }
            }

            // 4. Queue verified chunk with its proof for idempotent `AttActCmd::Flush`.
            st.persist_outbox.push(AttPersistItem::Chunk {
                att,
                idx: i,
                bytes: data,
                proof,
            });
            trigger_act_flush(st, &deps);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::OnClockRead {
            now_ms,
            my_status,
            roster,
            peers,
        } => {
            if !st.extended_features {
                return Ok(Reply(AttReply {
                    ok: true,
                    ..AttReply::default()
                }));
            }
            // Retry attachment pulls after a storage-full pause on the next clock tick.
            st.last_storage_error = None;
            // Expire entries with `deadline <= now`.
            let mut expired_keys = Vec::new();
            let mut expired_reqs: BTreeMap<u64, PeerId> = BTreeMap::new();
            let mut expired_atts: BTreeSet<EventId> = BTreeSet::new();
            for ((att, i, h), entry) in &st.outstanding {
                if entry.deadline_ms <= now_ms {
                    expired_keys.push((att.clone(), *i, h.clone()));
                    expired_reqs.insert(entry.req_id, h.clone());
                    expired_atts.insert(att.clone());
                }
            }
            for k in expired_keys {
                st.outstanding.remove(&k);
            }
            for (req_id, h) in expired_reqs {
                let answered = st.req_answered.get(&req_id).copied().unwrap_or(false);
                if !answered {
                    let next_f = st.fails.get(&h).copied().unwrap_or(0).saturating_add(1);
                    st.fails.insert(h, next_f);
                }
            }
            gc_req_answered(st);
            for att in expired_atts {
                st.probed.remove(&att);
            }

            // After expiry, reset `probed` for any pullable attachment that has a missing,
            // non-outstanding chunk with no candidate holder.
            if my_status == PeerStatus::J {
                let pullable: Vec<EventId> = st
                    .shown_atts
                    .values()
                    .filter(|att| is_pullable(st, att))
                    .cloned()
                    .collect();
                for att in pullable {
                    let Some((sender, desc)) = st.descs.get(&att) else {
                        continue;
                    };
                    let Ok(n_u32) = u32::try_from(desc.n_chunks) else {
                        continue;
                    };
                    let mut stuck = false;
                    for i in 0..n_u32 {
                        if is_held_or_queued(st, &att, i) {
                            continue;
                        }
                        if st.outstanding.keys().any(|(a, idx, _)| a == &att && *idx == i) {
                            continue;
                        }
                        if !has_candidate_holder(st, &att, sender, i, &roster, &peers) {
                            stuck = true;
                            break;
                        }
                    }
                    if stuck {
                        st.probed.remove(&att);
                    }
                }
            }

            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::OnPeersLeft { peers } => {
            apply_peers_left_sync(st, &peers);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::OnSelfLeft => {
            apply_self_left_sync(st);
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::OnDisconnect | AttCmd::OnRelayRestart => {
            st.outstanding.clear();
            st.req_answered.clear();
            st.probed.clear();
            st.active_pull = None;
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }

        AttCmd::OnReconnect => {
            st.probed.clear();
            Ok(Reply(AttReply {
                ok: true,
                ..AttReply::default()
            }))
        }
    }
}

// Handler 2: one-way deltas

async fn on_att_delta(
    msg: In<AttDelta>,
    st: &mut AttInternalState,
    mut cache: Local<AttCache>,
    deps: AttDeps,
) -> Result<(), CallError> {
    ensure_hydrated(st, &deps, &mut cache, None).await?;
    if st.store_corrupt.is_some() {
        return Ok(());
    }
    match msg.into_inner() {
        AttDelta::OnShownAtts(atts) => apply_shown_atts_sync(st, &deps, atts),
        AttDelta::OnPeersLeft(peers) => apply_peers_left_sync(st, &peers),
        AttDelta::OnSelfLeft => apply_self_left_sync(st),
    }
    Ok(())
}

// Handler 3: act (idempotent outbox and pull)

async fn on_att_act(
    _msg: In<AttActCmd>,
    st: &mut AttInternalState,
    mut cache: Local<AttCache>,
    deps: AttDeps,
) -> Result<(), CallError> {
    ensure_hydrated(st, &deps, &mut cache, None).await?;
    if st.store_corrupt.is_some() {
        return Ok(());
    }

    // 1. Drain `persist_outbox` one idempotent `store/Put@1` per turn.
    //    On transient `CallError::Full`, keep the item in `persist_outbox` and retry.
    if let Some(front) = st.persist_outbox.first().cloned() {
        match front {
            AttPersistItem::AttStatus { att, status } => match persist_att_status(&deps, &att, status).await {
                Ok(true) => {
                    if !st.persist_outbox.is_empty() {
                        st.persist_outbox.remove(0);
                    }
                    st.last_storage_error = None;
                    trigger_act_flush(st, &deps);
                }
                Ok(false) => {
                    st.last_storage_error = Some(format!(
                        "storage full while persisting admission status for ({}, {})",
                        att.sender, att.seq
                    ));
                }
                Err(CallError::Full) => arm_att_act_retry(&deps),
                Err(e) => return Err(e),
            },
            AttPersistItem::Quota(q) => match persist_quota(&deps, q).await {
                Ok(true) => {
                    if !st.persist_outbox.is_empty() {
                        st.persist_outbox.remove(0);
                    }
                    st.last_storage_error = None;
                    trigger_act_flush(st, &deps);
                }
                Ok(false) => {
                    st.last_storage_error = Some("storage full while persisting room quota".to_string());
                }
                Err(CallError::Full) => arm_att_act_retry(&deps),
                Err(e) => return Err(e),
            },
            AttPersistItem::BadCount { holder, count } => match persist_bad_count(&deps, &holder, count).await {
                Ok(true) => {
                    if !st.persist_outbox.is_empty() {
                        st.persist_outbox.remove(0);
                    }
                    st.last_storage_error = None;
                    trigger_act_flush(st, &deps);
                }
                Ok(false) => {
                    st.last_storage_error = Some(format!("storage full while persisting bad_chunks for {holder}"));
                }
                Err(CallError::Full) => arm_att_act_retry(&deps),
                Err(e) => return Err(e),
            },
            AttPersistItem::Chunk { att, idx, bytes, proof } => {
                match persist_chunk(&deps, &att, idx, bytes, proof).await {
                    Ok(ok) => {
                        if !st.persist_outbox.is_empty() {
                            st.persist_outbox.remove(0);
                        }
                        if ok {
                            st.last_storage_error = None;
                            st.have.entry(att).or_default().insert(idx);
                        } else {
                            st.last_storage_error = Some(format!(
                                "storage full while storing chunk {idx} of ({}, {})",
                                att.sender, att.seq
                            ));
                        }
                        trigger_act_flush(st, &deps);
                    }
                    Err(CallError::Full) => arm_att_act_retry(&deps),
                    Err(e) => return Err(e),
                }
            }
            AttPersistItem::DeleteChunk { att, idx } => {
                let key = chunk_entry_key(&att, idx);
                match deps.store_delete.ask(Delete { key }).await {
                    Err(CallError::Full) => arm_att_act_retry(&deps),
                    _ => {
                        if !st.persist_outbox.is_empty() {
                            st.persist_outbox.remove(0);
                        }
                        trigger_act_flush(st, &deps);
                    }
                }
            }
        }
        return Ok(());
    }

    // 2. Drain `wire_outbox` one idempotent `net_send` per turn.
    if let Some(env) = st.wire_outbox.first().cloned() {
        match crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await {
            Ok(_) => {
                if !st.wire_outbox.is_empty() {
                    st.wire_outbox.remove(0);
                }
                trigger_act_flush(st, &deps);
            }
            Err(CallError::Full) => arm_att_act_retry(&deps),
            Err(e) => return Err(e),
        }
        return Ok(());
    }

    // 3. Advance `active_pull` one step per turn.
    if let Some(mut active) = st.active_pull.take() {
        while let Some(att) = active.att_queue.first().cloned() {
            if !active.cur_probed_done {
                if !st.probed.contains(&att) {
                    let probe_body = FrameBody::ChunkReq {
                        att: att.clone(),
                        idx: Vec::new(),
                    };
                    for peer in &active.peers {
                        if peer == &st.self_id
                            || active.roster.get(peer).copied().unwrap_or(PeerStatus::N) != PeerStatus::J
                        {
                            continue;
                        }
                        st.wire_outbox
                            .push(Envelope::pack(&st.room_id, &st.self_id, peer, &probe_body));
                        if st.mutant_code == MUTANT_DOUBLE_PROBE {
                            st.wire_outbox
                                .push(Envelope::pack(&st.room_id, &st.self_id, peer, &probe_body));
                        }
                    }
                    st.probed.insert(att);
                }
                active.cur_probed_done = true;
                st.active_pull = Some(active);
                trigger_act_flush(st, &deps);
                return Ok(());
            }

            if active.cur_given.is_none() {
                let given = plan_chunks_for_att(st, &att, &active.roster, &active.peers);
                active.cur_given = Some(given);
            }

            let next_req = active.cur_given.as_ref().and_then(|list| list.first().cloned());

            if let Some((h, indices)) = next_req {
                let req_body = FrameBody::ChunkReq {
                    att: att.clone(),
                    idx: indices.clone(),
                };
                let env = Envelope::pack(&st.room_id, &st.self_id, &h, &req_body);
                let outcome = match crate::send_room_frame(
                    st.encrypted_mode,
                    deps.net_send,
                    deps.crypto_send,
                    env,
                    false,
                )
                .await
                {
                    Ok(o) => o,
                    Err(CallError::Full) => {
                        st.active_pull = Some(active);
                        arm_att_act_retry(&deps);
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                };
                if outcome != NetSendOutcome::RefusedQueueFull {
                    let req_id = st.next_req_id;
                    st.next_req_id = st.next_req_id.saturating_add(1);
                    st.req_answered.insert(req_id, false);
                    let fails_h = st.fails.get(&h).copied().unwrap_or(0);
                    let deadline_ms = active.now_ms.saturating_add(req_timeout_for(
                        st.req_timeout_ms,
                        st.req_timeout_max_ms,
                        fails_h,
                    ));
                    for i in indices {
                        st.outstanding
                            .insert((att.clone(), i, h.clone()), OutstandingEntry { req_id, deadline_ms });
                    }
                }
                if let Some(ref mut list) = active.cur_given
                    && !list.is_empty()
                {
                    list.remove(0);
                }
                st.active_pull = Some(active);
                trigger_act_flush(st, &deps);
                return Ok(());
            }

            // Done with this attachment; advance to the next pullable attachment.
            active.att_queue.remove(0);
            active.cur_probed_done = false;
            active.cur_given = None;
        }
    }

    Ok(())
}
