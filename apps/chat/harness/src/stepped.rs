//! Multi-room deterministic stepped cluster (`SteppedCluster`) for in-process testing
//! and JSONL driver execution.
//!
//! Runs compiled `chat_room.wasm` (and optionally `chat_crypto.wasm`) inside isolated Stroma
//! stepped `Runtime::stepped` instances with:
//! - deterministic `init` peer order and `open_room` room order,
//! - per-link `(room, src, dst)` three-class bounded FIFO queues (`rel`, `disp`, `bulk`),
//! - per-peer monotonic and wall clocks,
//! - per-instance `RoomMemStore` with write accounting and lazy chunk key listing,
//! - runtime memory accounting (`host.account(&m).total()`), and
//! - `StagedModule` reuse across peers, rooms, restarts, and hot-swaps.

use crate::client::{
    CryptoMountOpts, MemFileIo, NetSetLink, PeerHost, RoomMemStore, RoomMountOpts, SetRoomConfig, StorageAccounting,
    room_instance_name, shared_stepped_engine, stage_cached,
};
use chat_crypto_core::cbor::decode_cbor;
use chat_crypto_core::primitives::blake3_hash;
use chat_crypto_core::symbolic::{
    SymEventHdr, SymKeyAnnounce, sym_bh, sym_body_canon, sym_empty_bh, sym_enc, sym_event_sig, sym_intro_sig,
    sym_ka_sig, sym_salt, sym_seal,
};
use chat_crypto_core::wire::{
    FORM_INTRODUCTION, RealIntroduction, RealKeyAnnounce, compute_room_id, pack_introduction_payload,
};
use chat_proto::blake3::{hex_decode_32, hex_encode};
use chat_proto::sym_wire::SymWirePayload;
use chat_proto::{
    AttDisplayState, BareSignedEvent, CRYPTO_MUTANT_NONE, CmdOutcome, CryptoCmd, CryptoCmdOutcome, CryptoConfig,
    CryptoDebugState, CryptoMicrobenchResult, CryptoPublicInfo, DEFAULT_ADV_MIN_MS, DEFAULT_ATT_LIMIT,
    DEFAULT_CHUNK_MAX, DEFAULT_CHUNK_MIN, DEFAULT_INTRO_MIN_MS, DEFAULT_KEY_ANNOUNCE_PERIOD_MS, DEFAULT_N_MAX,
    DEFAULT_PRESENCE_TTL_MS, DEFAULT_PROOF_MAX, DEFAULT_REQ_TIMEOUT_MAX_MS, DEFAULT_REQ_TIMEOUT_MS, DEFAULT_ROOM_QUOTA,
    DEFAULT_TYPING_TTL_MS, DEFAULT_VERIFY_MAX, DEFAULT_W, DebugRoomState, DisplayRow, Envelope, Event, EventBody,
    EventHdr, EventId, EventKind, FrameBody, FrameClass, KatCheckResult, KeyAnnounce, MAX_EVENTS_PER_FRAME,
    MUTANT_NONE, NetLinkState, NetRecvFrame, NetSendOutcome, PeerId, PeerStatus, PendingInvitation, PresenceState,
    RefusalCounters, RoomCmd, RoomConfig, RoomDebugCmd, RoomId, ShownEntry, WireRecvRaw,
};
use funga_stroma::{Codec, Runtime, SettleOutcome};
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::wt::WtEngine;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

const STEP_BUDGET: u64 = 250_000;

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub extended_features: bool,
    pub encrypted_mode: bool,
    pub symbolic_crypto: bool,
    pub w: u32,
    pub chunk_max: u64,
    pub chunk_min: u64,
    pub n_max: u64,
    pub att_limit: u64,
    pub room_quota: u64,
    pub presence_ttl_ms: i64,
    pub typing_ttl_ms: i64,
    pub sweep_ms: u64,
    pub req_timeout_ms: i64,
    pub req_timeout_max_ms: i64,
    pub qr: usize,
    pub qd: usize,
    pub qb: usize,
    pub granted_clock_wall: bool,
    pub anti_entropy_ms: u64,
    pub max_events_per_frame: u32,
    pub halt_on_corrupt: bool,
    pub mutant_code: u8,
    pub adv_min_ms: i64,
    pub intro_min_ms: i64,
    pub verify_max: u64,
    pub proof_max: u32,
    pub key_announce_period_ms: u64,
    pub crypto_mutant_code: u8,
    pub enable_mem_file_io: bool,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            extended_features: false,
            encrypted_mode: false,
            symbolic_crypto: false,
            w: DEFAULT_W,
            chunk_max: DEFAULT_CHUNK_MAX,
            chunk_min: DEFAULT_CHUNK_MIN,
            n_max: DEFAULT_N_MAX,
            att_limit: DEFAULT_ATT_LIMIT,
            room_quota: DEFAULT_ROOM_QUOTA,
            presence_ttl_ms: DEFAULT_PRESENCE_TTL_MS,
            typing_ttl_ms: DEFAULT_TYPING_TTL_MS,
            sweep_ms: 1_000,
            req_timeout_ms: DEFAULT_REQ_TIMEOUT_MS,
            req_timeout_max_ms: DEFAULT_REQ_TIMEOUT_MAX_MS,
            qr: 64,
            qd: 16,
            qb: 32,
            granted_clock_wall: false,
            anti_entropy_ms: 0,
            max_events_per_frame: MAX_EVENTS_PER_FRAME as u32,
            halt_on_corrupt: true,
            mutant_code: MUTANT_NONE,
            adv_min_ms: DEFAULT_ADV_MIN_MS,
            intro_min_ms: DEFAULT_INTRO_MIN_MS,
            verify_max: DEFAULT_VERIFY_MAX,
            proof_max: DEFAULT_PROOF_MAX,
            key_announce_period_ms: DEFAULT_KEY_ANNOUNCE_PERIOD_MS,
            crypto_mutant_code: CRYPTO_MUTANT_NONE,
            enable_mem_file_io: false,
        }
    }
}

impl ClusterConfig {
    pub fn extended_default() -> Self {
        Self {
            extended_features: true,
            max_events_per_frame: 0, // Single Events frame per advert.
            ..Self::default()
        }
    }

    pub fn encrypted_default(symbolic: bool) -> Self {
        Self {
            extended_features: true,
            encrypted_mode: true,
            symbolic_crypto: symbolic,
            max_events_per_frame: 0,
            // Autonomous key-announce timers stay off in symbolic mode; real-crypto mode
            // uses the default 60 s periodic KeyAnnounce interval.
            key_announce_period_ms: if symbolic { 0 } else { DEFAULT_KEY_ANNOUNCE_PERIOD_MS },
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FrameOrigin {
    #[default]
    Client,
    Relay,
}

impl FrameOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Relay => "relay",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlightFrame {
    pub fid: u64,
    pub envelope: Envelope,
    pub is_dup: bool,
    pub origin: FrameOrigin,
    pub t: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClassCounter {
    pub sent: u64,
    pub dropped: u64,
    pub refused: u64,
    pub queued: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkSnap {
    pub room: RoomId,
    pub src: PeerId,
    pub dst: PeerId,
    pub rel: ClassCounter,
    pub disp: ClassCounter,
    pub bulk: ClassCounter,
}

#[derive(Debug, Clone)]
pub struct InjectKeyAnnounceArgs<'a> {
    pub room: &'a str,
    pub src: &'a str,
    pub dst: &'a str,
    pub owner: &'a str,
    pub epoch: u64,
    pub enc_opt: Option<[u8; 32]>,
    pub sig_valid: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AwayAuditResult {
    pub away_body_ids: Vec<EventId>,
    pub stored_bodies: Vec<EventId>,
    pub display: Vec<DisplayRow>,
}

#[derive(Default)]
struct LinkCounters {
    rel_sent: u64,
    rel_dropped: u64,
    rel_refused: u64,
    disp_sent: u64,
    disp_dropped: u64,
    disp_refused: u64,
    bulk_sent: u64,
    bulk_dropped: u64,
    bulk_refused: u64,
}

struct NetState {
    next_fid: u64,
    in_flight: BTreeMap<u64, InFlightFrame>,
    sent_history: BTreeMap<u64, InFlightFrame>,
    wire_log: Vec<InFlightFrame>,
    links: BTreeMap<(RoomId, PeerId, PeerId), LinkCounters>,
    connected: BTreeMap<(RoomId, PeerId), bool>,
    extended_features: bool,
    qr: usize,
    qd: usize,
    qb: usize,
}

impl NetState {
    fn new(extended_features: bool, qr: usize, qd: usize, qb: usize) -> Self {
        Self {
            next_fid: 1,
            in_flight: BTreeMap::new(),
            sent_history: BTreeMap::new(),
            wire_log: Vec::new(),
            links: BTreeMap::new(),
            connected: BTreeMap::new(),
            extended_features,
            qr: qr.max(1),
            qd: qd.max(1),
            qb: qb.max(1),
        }
    }

    fn is_connected(&self, room: &str, peer: &str) -> bool {
        self.connected
            .get(&(room.to_string(), peer.to_string()))
            .copied()
            .unwrap_or(false)
    }

    fn is_connected_any_room(&self, peer: &str) -> bool {
        self.connected.iter().any(|((_, p), &c)| p == peer && c)
    }

    fn queued_count(&self, room: &str, src: &str, dst: &str, class: FrameClass) -> usize {
        self.in_flight
            .values()
            .filter(|f| {
                f.envelope.room == room && f.envelope.src == src && f.envelope.dst == dst && f.envelope.class == class
            })
            .count()
    }

    fn check_rel_cap(&self, room: &str, src: &str, targets: &[PeerId]) -> bool {
        if !self.extended_features || !self.is_connected(room, src) {
            return true;
        }
        for dst in targets {
            if self.is_connected(room, dst) && self.queued_count(room, src, dst, FrameClass::Rel) >= self.qr {
                return false;
            }
        }
        true
    }

    /// Pre-checks bulk queue space before a holder reads a chunk from storage.
    /// When both peers are connected and the bulk queue is full, increments `bulk.refused`
    /// and returns `false` so the stateless holder performs no storage reads.
    fn check_bulk_cap(&mut self, room: &str, src: &str, dst: &str) -> bool {
        if src == dst || !self.is_connected(room, src) || !self.is_connected(room, dst) {
            return false;
        }
        if self.extended_features && self.queued_count(room, src, dst, FrameClass::Bulk) >= self.qb {
            let key = (room.to_string(), src.to_string(), dst.to_string());
            let lc = self.links.entry(key).or_default();
            lc.bulk_refused = lc.bulk_refused.saturating_add(1);
            return false;
        }
        true
    }

    /// Hands a frame to link `(room, src, dst)` under the three-class queue rules:
    /// `rel` and `bulk` refuse when full; `disp` drops oldest queued frames to make room.
    /// Returns `(outcome, Option<fid>)`.
    fn hand_over(&mut self, envelope: Envelope) -> (NetSendOutcome, Option<u64>) {
        if envelope.src == envelope.dst
            || !self.is_connected(&envelope.room, &envelope.src)
            || !self.is_connected(&envelope.room, &envelope.dst)
        {
            return (NetSendOutcome::Disconnected, None);
        }
        let room = envelope.room.clone();
        let src = envelope.src.clone();
        let dst = envelope.dst.clone();
        let class = envelope.class;

        let queued = self.queued_count(&room, &src, &dst, class);
        let key = (room.clone(), src.clone(), dst.clone());

        if self.extended_features {
            match class {
                FrameClass::Rel => {
                    if queued >= self.qr {
                        let lc = self.links.entry(key).or_default();
                        lc.rel_refused = lc.rel_refused.saturating_add(1);
                        return (NetSendOutcome::RefusedQueueFull, None);
                    }
                }
                FrameClass::Disp => {
                    let mut q = queued;
                    while q >= self.qd {
                        let oldest_fid = self
                            .in_flight
                            .iter()
                            .find(|(_, f)| {
                                f.envelope.room == room
                                    && f.envelope.src == src
                                    && f.envelope.dst == dst
                                    && f.envelope.class == FrameClass::Disp
                            })
                            .map(|(&fid, _)| fid);
                        let Some(drop_fid) = oldest_fid else {
                            break;
                        };
                        self.in_flight.remove(&drop_fid);
                        let lc = self.links.entry(key.clone()).or_default();
                        lc.disp_dropped = lc.disp_dropped.saturating_add(1);
                        q = q.saturating_sub(1);
                    }
                }
                FrameClass::Bulk => {
                    if queued >= self.qb {
                        let lc = self.links.entry(key).or_default();
                        lc.bulk_refused = lc.bulk_refused.saturating_add(1);
                        return (NetSendOutcome::RefusedQueueFull, None);
                    }
                }
            }
        }

        let fid = self.next_fid;
        self.next_fid = self.next_fid.saturating_add(1);
        let t = i64::try_from(fid).unwrap_or(i64::MAX);
        let frame = InFlightFrame {
            fid,
            envelope,
            is_dup: false,
            origin: FrameOrigin::Client,
            t,
        };
        let lc = self.links.entry(key).or_default();
        match class {
            FrameClass::Rel => lc.rel_sent = lc.rel_sent.saturating_add(1),
            FrameClass::Disp => lc.disp_sent = lc.disp_sent.saturating_add(1),
            FrameClass::Bulk => lc.bulk_sent = lc.bulk_sent.saturating_add(1),
        }
        self.sent_history.insert(fid, frame.clone());
        self.wire_log.push(frame.clone());
        self.in_flight.insert(fid, frame);
        (NetSendOutcome::Accepted, Some(fid))
    }

    /// Injects a relay-origin frame (from `replay_frame`, `inject_*`), bypassing client queue and connection checks.
    fn inject_relay(&mut self, envelope: Envelope) -> u64 {
        let fid = self.next_fid;
        self.next_fid = self.next_fid.saturating_add(1);
        let t = i64::try_from(fid).unwrap_or(i64::MAX);
        let frame = InFlightFrame {
            fid,
            envelope,
            is_dup: false,
            origin: FrameOrigin::Relay,
            t,
        };
        self.sent_history.insert(fid, frame.clone());
        self.wire_log.push(frame.clone());
        self.in_flight.insert(fid, frame);
        fid
    }

    fn drop_to_peer_in_room(&mut self, room: &str, peer: &str) {
        self.in_flight
            .retain(|_, f| !(f.envelope.room == room && f.envelope.dst == peer));
    }

    fn drop_to_peer_all_rooms(&mut self, peer: &str) {
        self.in_flight.retain(|_, f| f.envelope.dst != peer);
    }

    fn links_snapshot(&self) -> Vec<LinkSnap> {
        let mut keys: BTreeSet<(RoomId, PeerId, PeerId)> = self.links.keys().cloned().collect();
        for f in self.in_flight.values() {
            keys.insert((f.envelope.room.clone(), f.envelope.src.clone(), f.envelope.dst.clone()));
        }
        let mut out = Vec::new();
        for (room, src, dst) in keys {
            let lc = self.links.get(&(room.clone(), src.clone(), dst.clone()));
            let rel = ClassCounter {
                sent: lc.map_or(0, |c| c.rel_sent),
                dropped: lc.map_or(0, |c| c.rel_dropped),
                refused: lc.map_or(0, |c| c.rel_refused),
                queued: self.queued_count(&room, &src, &dst, FrameClass::Rel) as u64,
            };
            let disp = ClassCounter {
                sent: lc.map_or(0, |c| c.disp_sent),
                dropped: lc.map_or(0, |c| c.disp_dropped),
                refused: lc.map_or(0, |c| c.disp_refused),
                queued: self.queued_count(&room, &src, &dst, FrameClass::Disp) as u64,
            };
            let bulk = ClassCounter {
                sent: lc.map_or(0, |c| c.bulk_sent),
                dropped: lc.map_or(0, |c| c.bulk_dropped),
                refused: lc.map_or(0, |c| c.bulk_refused),
                queued: self.queued_count(&room, &src, &dst, FrameClass::Bulk) as u64,
            };
            let non_zero = [rel, disp, bulk]
                .iter()
                .any(|c| c.sent > 0 || c.dropped > 0 || c.refused > 0 || c.queued > 0);
            if non_zero {
                out.push(LinkSnap {
                    room,
                    src,
                    dst,
                    rel,
                    disp,
                    bulk,
                });
            }
        }
        out
    }
}

/// Per-room cryptographic snapshot read from the sibling `"crypto"` WASM module.
#[derive(Debug, Clone, Default)]
pub struct PeerCryptoSnap {
    pub enc_epoch: u64,
    pub known_peers: Vec<(PeerId, u64, [u8; 32])>,
    pub adv_seen: Vec<(PeerId, u64, u64)>,
    pub adv_answered: Vec<(PeerId, i64)>,
    pub counters: RefusalCounters,
    pub key_equivocations: u64,
    pub key_equivocation_peers: Vec<PeerId>,
    pub intro_last: i64,
    pub verify_window_start: i64,
    pub verify_units_used: u64,
    pub sealed_count: u64,
}

#[derive(Debug, Clone)]
pub struct PeerSnap {
    pub connected: bool,
    pub shown: Vec<ShownEntry>,
    pub roster: BTreeMap<PeerId, PeerStatus>,
    pub pending_invites: Vec<PendingInvitation>,
    pub unread: u64,
    pub present: BTreeMap<PeerId, PresenceState>,
    pub typing: Vec<PeerId>,
    pub bad_chunks: BTreeMap<PeerId, u64>,
    pub unsolicited: u64,
    pub bad_reqs: BTreeMap<PeerId, u64>,
    pub charged_bytes: u64,
    pub storage: StorageAccounting,
    pub debug: DebugRoomState,
    pub delivered_family_count: usize,
    pub crypto: Option<PeerCryptoSnap>,
}

#[derive(Debug, Clone)]
pub struct RoomSnap {
    pub peers: BTreeMap<PeerId, PeerSnap>,
}

#[derive(Debug, Clone)]
pub struct ClusterSnap {
    pub peers: BTreeMap<PeerId, PeerSnap>,
    pub rooms: BTreeMap<RoomId, RoomSnap>,
    pub wire_log: Vec<InFlightFrame>,
    pub links: Vec<LinkSnap>,
    pub peer_enc_epochs: BTreeMap<PeerId, u64>,
}

struct RoomMeta {
    room_id: RoomId,
    peers: Vec<PeerId>,
    genesis: Vec<PeerId>,
    founder_kas: Vec<KeyAnnounce>,
}

struct SteppedPeer {
    seed: u64,
    mono_origin_ms: i64,
    initial_epoch0_ka: Option<KeyAnnounce>,
    host: PeerHost,
    crypto_store: RoomMemStore,
    stores: BTreeMap<RoomId, RoomMemStore>,
    file_ios: BTreeMap<RoomId, MemFileIo>,
    link_epochs: BTreeMap<RoomId, u64>,
}

/// Arguments for [`SteppedCluster::send_attachment`].
pub struct SendAttachmentArgs {
    pub text: String,
    pub reply: Option<EventId>,
    pub data: Vec<u8>,
    pub chunk_size: u64,
    pub name: String,
    pub mime: String,
}

/// Arguments for [`SteppedCluster::inject_att_claim`].
pub struct InjectClaimArgs {
    pub text: String,
    pub size: u64,
    pub chunk_size: u64,
    pub n_chunks: u64,
    pub root: [u8; 32],
}

/// Arguments for [`SteppedCluster::inject_chunk`].
pub struct InjectChunkArgs {
    pub room: RoomId,
    pub src: PeerId,
    pub dst: PeerId,
    pub att: EventId,
    pub i: u32,
    pub data: Vec<u8>,
    pub proof: Vec<[u8; 32]>,
}

pub struct SteppedCluster {
    pub cfg: ClusterConfig,
    engine: Arc<WtEngine>,
    staged: StagedModule,
    staged_crypto: Option<StagedModule>,
    peer_order: Vec<PeerId>,
    room_order: Vec<RoomId>,
    rooms: BTreeMap<RoomId, RoomMeta>,
    peers: BTreeMap<PeerId, SteppedPeer>,
    // outside the runtime: deterministic in-memory network simulator owned by the test cluster across peer runtimes
    net: Arc<Mutex<NetState>>,
    // outside the runtime: deterministic test-cluster counter shared across peer runtimes
    relay_enc_ctr: Arc<Mutex<u64>>,
    base_seed: u64,
}

/// Arguments for [`SteppedCluster::with_encrypted_opts`].
pub struct EncryptedClusterOpts {
    pub room_wasm: Arc<Vec<u8>>,
    pub crypto_wasm: Arc<Vec<u8>>,
    pub peers: Vec<PeerId>,
    pub genesis: Vec<PeerId>,
    pub seed: u64,
    pub cfg: ClusterConfig,
    pub engine: Option<Arc<WtEngine>>,
    pub staged_room: Option<StagedModule>,
    pub staged_crypto: Option<StagedModule>,
}

struct BuildClusterOpts {
    room_wasm: Arc<Vec<u8>>,
    crypto_wasm: Option<Arc<Vec<u8>>>,
    peers: Vec<PeerId>,
    genesis: Vec<PeerId>,
    seed: u64,
    cfg: ClusterConfig,
    engine: Option<Arc<WtEngine>>,
    staged_room: Option<StagedModule>,
    staged_crypto: Option<StagedModule>,
}

impl SteppedCluster {
    /// Convenience constructor with default configuration (core room features only).
    pub fn new(wasm_bytes: Arc<Vec<u8>>, peers: Vec<PeerId>, genesis: Vec<PeerId>, seed: u64) -> Result<Self, String> {
        Self::with_config(wasm_bytes, peers, genesis, seed, ClusterConfig::default(), None, None)
    }

    /// Convenience constructor with the periodic anti-entropy timer enabled.
    pub fn with_anti_entropy_ms(
        wasm_bytes: Arc<Vec<u8>>,
        peers: Vec<PeerId>,
        genesis: Vec<PeerId>,
        seed: u64,
        anti_entropy_ms: u64,
    ) -> Result<Self, String> {
        let cfg = ClusterConfig {
            anti_entropy_ms,
            ..ClusterConfig::default()
        };
        Self::with_config(wasm_bytes, peers, genesis, seed, cfg, None, None)
    }

    /// Full unencrypted cluster constructor reusing an optional pre-compiled `StagedModule`.
    pub fn with_config(
        wasm_bytes: Arc<Vec<u8>>,
        peers: Vec<PeerId>,
        genesis: Vec<PeerId>,
        seed: u64,
        cfg: ClusterConfig,
        engine_opt: Option<Arc<WtEngine>>,
        staged_opt: Option<StagedModule>,
    ) -> Result<Self, String> {
        Self::build_internal(BuildClusterOpts {
            room_wasm: wasm_bytes,
            crypto_wasm: None,
            peers,
            genesis,
            seed,
            cfg,
            engine: engine_opt,
            staged_room: staged_opt,
            staged_crypto: None,
        })
    }

    /// Encrypted cluster constructor mounting sibling `chat_crypto.wasm` (or symbolic
    /// `chat_crypto_sym.wasm`) beside `chat_room.wasm` through exported module faces.
    pub fn with_encrypted_opts(opts: EncryptedClusterOpts) -> Result<Self, String> {
        Self::build_internal(BuildClusterOpts {
            room_wasm: opts.room_wasm,
            crypto_wasm: Some(opts.crypto_wasm),
            peers: opts.peers,
            genesis: opts.genesis,
            seed: opts.seed,
            cfg: opts.cfg,
            engine: opts.engine,
            staged_room: opts.staged_room,
            staged_crypto: opts.staged_crypto,
        })
    }

    fn build_internal(opts: BuildClusterOpts) -> Result<Self, String> {
        let BuildClusterOpts {
            room_wasm: wasm_bytes,
            crypto_wasm: crypto_wasm_opt,
            peers,
            genesis,
            seed,
            cfg,
            engine: engine_opt,
            staged_room: staged_opt,
            staged_crypto: staged_crypto_opt,
        } = opts;
        let engine = match engine_opt {
            Some(e) => e,
            None => shared_stepped_engine()?,
        };
        let staged = match staged_opt {
            Some(s) => s,
            None => stage_cached(&engine, &wasm_bytes)?,
        };
        let staged_crypto = if cfg.encrypted_mode {
            match staged_crypto_opt {
                Some(sc) => Some(sc),
                None => {
                    let bytes = crypto_wasm_opt
                        .ok_or_else(|| "encrypted mode requires `crypto_wasm` or `staged_crypto`".to_string())?;
                    Some(stage_cached(&engine, &bytes)?)
                }
            }
        } else {
            None
        };
        // outside the runtime: deterministic in-memory network simulator owned by the test cluster across peer runtimes
        let net = Arc::new(Mutex::new(NetState::new(cfg.extended_features, cfg.qr, cfg.qd, cfg.qb)));

        let mut raw_peer_labels = Vec::new();
        for p in peers {
            if !raw_peer_labels.contains(&p) {
                raw_peer_labels.push(p);
            }
        }

        let mut peer_order = Vec::new();
        let mut label_to_pid: BTreeMap<String, PeerId> = BTreeMap::new();
        let mut peer_map = BTreeMap::new();
        let mut all_initial_kas: Vec<KeyAnnounce> = Vec::new();

        for (idx, label) in raw_peer_labels.iter().enumerate() {
            let pseed = seed.wrapping_add((idx as u64).wrapping_mul(997)).wrapping_add(17);
            let rt = Runtime::stepped(pseed);
            let mono_origin_ms = i64::try_from(rt.monotonic_now_ns() / 1_000_000).unwrap_or(0);
            rt.set_wall_now_ms(0);
            let mut host = PeerHost::new(rt, engine.clone(), staged.clone(), Some(pseed))?;
            let crypto_store = RoomMemStore::new();

            let actual_pid = if let Some(ref sc) = staged_crypto {
                let net_sink = net.clone();
                let sink = Arc::new(move |env: Envelope| net_sink.lock().hand_over(env).0);

                // outside the runtime: test cluster captures each peer's derived identity for network cap callbacks
                let pid_slot: Arc<Mutex<String>> = Arc::new(Mutex::new(label.clone()));
                let net_cap = net.clone();
                let pid_cap = pid_slot.clone();
                let rel_cap = Arc::new(move |room: &str, targets: &[PeerId]| {
                    let src = pid_cap.lock().clone();
                    net_cap.lock().check_rel_cap(room, &src, targets)
                });
                let net_bcap = net.clone();
                let pid_bcap = pid_slot.clone();
                let bulk_cap = Arc::new(move |room: &str, dst: &str| {
                    let src = pid_bcap.lock().clone();
                    net_bcap.lock().check_bulk_cap(room, &src, dst)
                });

                let crypto_cfg = CryptoConfig {
                    peer_id: if cfg.symbolic_crypto {
                        label.clone()
                    } else {
                        String::new()
                    },
                    is_restart: false,
                    use_wall_clock: cfg.granted_clock_wall,
                    mono_origin_ms,
                    adv_min_ms: cfg.adv_min_ms,
                    intro_min_ms: cfg.intro_min_ms,
                    verify_max: cfg.verify_max,
                    proof_max: cfg.proof_max,
                    key_announce_period_ms: cfg.key_announce_period_ms,
                    halt_on_corrupt: cfg.halt_on_corrupt,
                    mutant_code: cfg.crypto_mutant_code,
                };
                host.mount_crypto(CryptoMountOpts {
                    staged_crypto: sc.clone(),
                    config: crypto_cfg,
                    store: crypto_store.clone(),
                    sink,
                    rel_cap,
                    bulk_cap,
                })?;
                let _ = host.rt.run_until_settled(STEP_BUDGET);
                let crypto = host
                    .crypto
                    .as_ref()
                    .ok_or_else(|| "missing mounted crypto".to_string())?;
                if !matches!(crypto.loaded.m.status(), ModStatus::Running) {
                    let diffs = host.host.decl_diffs(&crypto.loaded.m);
                    return Err(format!(
                        "crypto on peer `{label}` failed to reach Running: status={:?} decl_diffs={diffs:?}",
                        crypto.loaded.m.status()
                    ));
                }
                let out = host
                    .rt
                    .block_on(crypto.reader.cmd.ask(CryptoCmd::SyncReady))
                    .map_err(|e| format!("crypto SyncReady stepped error: {e}"))?
                    .map_err(|e| format!("crypto SyncReady RPC error: {e}"))?;
                let _ = host.rt.run_until_settled(STEP_BUDGET);
                let (pid, ka) = match out {
                    CryptoCmdOutcome::Identity { peer_id, ka } => (peer_id, ka),
                    other => {
                        return Err(format!("crypto SyncReady returned unexpected outcome: {other:?}"));
                    }
                };
                *pid_slot.lock() = pid.clone();
                all_initial_kas.push(ka.clone());
                (pid, Some(ka))
            } else {
                (label.clone(), None)
            };

            let (actual_pid, initial_epoch0_ka) = actual_pid;
            label_to_pid.insert(label.clone(), actual_pid.clone());
            peer_order.push(actual_pid.clone());
            peer_map.insert(
                actual_pid,
                SteppedPeer {
                    seed: pseed,
                    mono_origin_ms,
                    initial_epoch0_ka,
                    host,
                    crypto_store,
                    stores: BTreeMap::new(),
                    file_ios: BTreeMap::new(),
                    link_epochs: BTreeMap::new(),
                },
            );
        }

        // In real-crypto mode, register out-of-band contact cards (without mutating `kn`)
        // so inviters know invitees' real X25519 pubkeys when crafting `invite.card`.
        if cfg.encrypted_mode && !cfg.symbolic_crypto {
            for sp in peer_map.values() {
                if let Some(ref crypto) = sp.host.crypto {
                    for ka in &all_initial_kas {
                        let _ = sp
                            .host
                            .rt
                            .block_on(crypto.reader.cmd.ask(CryptoCmd::RegisterContactCard { ka: ka.clone() }));
                        let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                    }
                }
            }
        }

        let mapped_genesis: Vec<PeerId> = genesis
            .into_iter()
            .map(|g| label_to_pid.get(&g).cloned().unwrap_or(g))
            .collect();

        let mut cluster = Self {
            cfg,
            engine,
            staged,
            staged_crypto,
            peer_order: peer_order.clone(),
            room_order: Vec::new(),
            rooms: BTreeMap::new(),
            peers: peer_map,
            net,
            // outside the runtime: deterministic test-cluster counter shared across peer runtimes
            relay_enc_ctr: Arc::new(Mutex::new(1)),
            base_seed: seed,
        };

        let init_room_id = if cluster.cfg.encrypted_mode && !cluster.cfg.symbolic_crypto {
            let nonce = blake3_hash(&seed.to_le_bytes());
            cluster.compute_real_room_id(nonce, &mapped_genesis)?
        } else {
            "main".to_string()
        };
        cluster.open_room(init_room_id, peer_order, mapped_genesis)?;
        Ok(cluster)
    }

    pub fn main_room_id(&self) -> &str {
        self.room_order.first().map(String::as_str).unwrap_or("main")
    }

    pub fn compute_real_room_id(&self, nonce: [u8; 32], genesis: &[PeerId]) -> Result<RoomId, String> {
        let mut rkas = Vec::with_capacity(genesis.len());
        for f in genesis {
            let ka = self
                .peers
                .get(f)
                .and_then(|sp| sp.initial_epoch0_ka.as_ref())
                .ok_or_else(|| format!("founder `{f}` missing epoch-0 KeyAnnounce"))?;
            let owner = hex_decode_32(&ka.owner).map_err(|e| format!("invalid founder owner hex: {e}"))?;
            if ka.sig.len() != 64 {
                return Err(format!("invalid founder sig len {}", ka.sig.len()));
            }
            let mut sig = [0u8; 64];
            sig.copy_from_slice(&ka.sig);
            rkas.push(RealKeyAnnounce {
                owner,
                epoch: ka.epoch,
                enc: ka.enc,
                sig,
            });
        }
        rkas.sort_by_key(|k| k.owner);
        let id = compute_room_id(&nonce, &rkas).map_err(|e| e.to_string())?;
        Ok(hex_encode(&id))
    }

    pub fn peer_ids(&self) -> &[PeerId] {
        &self.peer_order
    }

    pub fn room_ids(&self) -> &[RoomId] {
        &self.room_order
    }

    pub fn peer_crypto_store(&self, peer: &str) -> Option<RoomMemStore> {
        self.peers.get(peer).map(|p| p.crypto_store.clone())
    }

    pub fn peer_crypto_status(&self, peer: &str) -> Option<ModStatus> {
        self.peers
            .get(peer)
            .and_then(|p| p.host.crypto.as_ref())
            .map(|c| c.loaded.m.status())
    }

    pub fn peer_crypto_charged_bytes(&self, peer: &str) -> u64 {
        self.peers
            .get(peer)
            .and_then(|p| {
                p.host
                    .crypto
                    .as_ref()
                    .map(|c| u64::try_from(p.host.host.account(&c.loaded.m).total()).unwrap_or(0))
            })
            .unwrap_or(0)
    }

    pub fn peer_public_info(&self, peer: &str) -> Option<CryptoPublicInfo> {
        self.peers
            .get(peer)
            .and_then(|p| p.host.crypto.as_ref())
            .and_then(|c| c.reader.public_info.get().ok().flatten())
    }

    pub fn peer_crypto_debug(&self, peer: &str) -> Option<CryptoDebugState> {
        self.peers
            .get(peer)
            .and_then(|p| p.host.crypto.as_ref())
            .and_then(|c| c.reader.debug.get().ok().flatten())
    }

    pub fn peer_host(&self, peer: &str) -> Option<&PeerHost> {
        self.peers.get(peer).map(|p| &p.host)
    }

    pub fn inject_raw_envelope(&self, env: Envelope) -> u64 {
        self.net.lock().inject_relay(env)
    }

    pub fn sent_wire_frames(&self) -> Vec<InFlightFrame> {
        self.net.lock().sent_history.values().cloned().collect()
    }

    pub fn clear_sent_history(&self) {
        self.net.lock().sent_history.clear();
    }

    pub fn staged_crypto(&self) -> Option<StagedModule> {
        self.staged_crypto.clone()
    }

    pub fn engine(&self) -> Arc<WtEngine> {
        self.engine.clone()
    }

    pub fn staged(&self) -> StagedModule {
        self.staged.clone()
    }

    pub fn peer_store(&self, room_id: &str, peer: &str) -> Option<RoomMemStore> {
        self.peers.get(peer).and_then(|p| p.stores.get(room_id)).cloned()
    }

    pub fn peer_runtime(&self, peer: &str) -> Option<&Runtime> {
        self.peers.get(peer).map(|p| &p.host.rt)
    }

    pub fn peer_room_status(&self, room_id: &str, peer: &str) -> Option<ModStatus> {
        self.peers
            .get(peer)
            .and_then(|p| p.host.rooms.get(room_id))
            .map(|r| r.loaded.m.status())
    }

    pub fn peer_room_charged_breakdown(&self, room_id: &str, peer: &str) -> (u64, u64) {
        self.peers
            .get(peer)
            .map_or((0, 0), |p| p.host.charged_breakdown(room_id))
    }

    pub fn update_room_config(&self, room_id: &str, peer: &str, cfg: RoomConfig) -> Result<(), String> {
        let sp = self.peers.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        let mounted = sp
            .host
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("peer `{peer}` is not in room `{room_id}`"))?;
        let ask = mounted.net.set_config.ask(SetRoomConfig(cfg));
        sp.host
            .rt
            .block_on(ask)
            .map_err(|e| format!("update_room_config stepped error: {e}"))?
            .map_err(|e| format!("update_room_config RPC error: {e}"))?;
        let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
        Ok(())
    }

    pub fn current_room_config(&self, room_id: &str, peer: &str) -> Option<RoomConfig> {
        self.peers
            .get(peer)
            .and_then(|p| p.host.rooms.get(room_id))
            .and_then(|m| m.net.config.get().ok().flatten())
    }

    fn make_room_config(&self, meta: &RoomMeta, peer_id: &str, is_restart: bool) -> RoomConfig {
        RoomConfig {
            room_id: meta.room_id.clone(),
            peer_id: peer_id.to_string(),
            genesis: meta.genesis.clone(),
            peers: meta.peers.clone(),
            is_restart,
            anti_entropy_ms: self.cfg.anti_entropy_ms,
            sweep_ms: 0, // Stepped harness drives clock reads explicitly via advance_mono / sweep
            presence_heartbeat_ms: 0,
            w: self.cfg.w,
            chunk_max: self.cfg.chunk_max,
            chunk_min: self.cfg.chunk_min,
            n_max: self.cfg.n_max,
            att_limit: self.cfg.att_limit,
            room_quota: self.cfg.room_quota,
            presence_ttl_ms: self.cfg.presence_ttl_ms,
            typing_ttl_ms: self.cfg.typing_ttl_ms,
            req_timeout_ms: self.cfg.req_timeout_ms,
            req_timeout_max_ms: self.cfg.req_timeout_max_ms,
            max_events_per_frame: self.cfg.max_events_per_frame,
            extended_features: self.cfg.extended_features,
            encrypted_mode: self.cfg.encrypted_mode,
            auto_pull: false, // Stepped harness drives canonical pull_all() after every command
            halt_on_corrupt: self.cfg.halt_on_corrupt,
            use_wall_clock: self.cfg.granted_clock_wall,
            mutant_code: self.cfg.mutant_code,
            adv_min_ms: self.cfg.adv_min_ms,
            intro_min_ms: self.cfg.intro_min_ms,
            verify_max: self.cfg.verify_max,
            proof_max: self.cfg.proof_max,
            crypto_mutant_code: self.cfg.crypto_mutant_code,
        }
    }

    pub fn crypto_cmd(&self, peer_id: &str, cmd: CryptoCmd) -> Result<CryptoCmdOutcome, String> {
        let peer = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("unknown peer `{peer_id}`"))?;
        let crypto = peer
            .host
            .crypto
            .as_ref()
            .ok_or_else(|| format!("peer `{peer_id}` has no crypto module mounted"))?;
        let ask = crypto.reader.cmd.ask(cmd);
        let outcome = peer
            .host
            .rt
            .block_on(ask)
            .map_err(|e| format!("crypto_cmd({peer_id}) stepped error: {e}"))?
            .map_err(|e| format!("crypto_cmd({peer_id}) RPC error: {e}"))?;
        let _ = peer.host.rt.run_until_settled(STEP_BUDGET);
        Ok(outcome)
    }

    fn mount_room_on_peer(&mut self, room_id: &str, peer_id: &str, is_restart: bool) -> Result<(), String> {
        let meta = self
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("unknown room `{room_id}`"))?;
        let room_cfg = self.make_room_config(meta, peer_id, is_restart);
        let founders_ka = meta.founder_kas.clone();
        let meta_peers = meta.peers.clone();
        let connected = self.net.lock().is_connected(room_id, peer_id);

        if self.cfg.encrypted_mode {
            let inst = room_instance_name(room_id);
            let _ = self.crypto_cmd(
                peer_id,
                CryptoCmd::RegisterRoom {
                    room_id: room_id.to_string(),
                    inst,
                    founders: founders_ka,
                    peers: meta_peers,
                },
            )?;
            let _ = self.crypto_cmd(
                peer_id,
                CryptoCmd::UpdateLink {
                    room_id: room_id.to_string(),
                    connected,
                },
            )?;
        }

        let peer = self
            .peers
            .get_mut(peer_id)
            .ok_or_else(|| format!("unknown peer `{peer_id}`"))?;
        let store = peer.stores.entry(room_id.to_string()).or_default().clone();
        let epoch = *peer.link_epochs.entry(room_id.to_string()).or_insert(1);

        let net_sink = self.net.clone();
        let sink = Arc::new(move |env: Envelope| net_sink.lock().hand_over(env).0);

        let net_cap = self.net.clone();
        let cap_room = room_id.to_string();
        let cap_src = peer_id.to_string();
        let rel_cap = Arc::new(move |targets: &[PeerId]| net_cap.lock().check_rel_cap(&cap_room, &cap_src, targets));

        let net_bcap = self.net.clone();
        let bcap_room = room_id.to_string();
        let bcap_src = peer_id.to_string();
        let bulk_cap = Arc::new(move |dst: &str| net_bcap.lock().check_bulk_cap(&bcap_room, &bcap_src, dst));

        let file_io = if self.cfg.enable_mem_file_io {
            Some(peer.file_ios.entry(room_id.to_string()).or_default().clone())
        } else {
            None
        };

        peer.host.mount_room(RoomMountOpts {
            config: room_cfg,
            initial_link: NetLinkState { connected, epoch },
            store,
            sink,
            rel_cap,
            bulk_cap,
            grant_required_caps: true,
            file_io,
        })?;

        let _ = peer.host.rt.run_until_settled(STEP_BUDGET);
        let status = peer.host.rooms.get(room_id).map(|r| r.loaded.m.status());
        if !matches!(status, Some(ModStatus::Running)) {
            let diffs = peer
                .host
                .rooms
                .get(room_id)
                .map(|r| peer.host.host.decl_diffs(&r.loaded.m))
                .unwrap_or_default();
            return Err(format!(
                "room `{room_id}` on peer `{peer_id}` failed to reach Running: status={status:?} decl_diffs={diffs:?}"
            ));
        }

        // Synchronize boot completion before returning
        let _ = self.room_cmd(room_id, peer_id, RoomCmd::SyncReady)?;
        Ok(())
    }

    /// Opens a new room and mounts it on each listed peer.
    pub fn open_room(&mut self, room_id: RoomId, peers: Vec<PeerId>, genesis: Vec<PeerId>) -> Result<(), String> {
        if self.rooms.contains_key(&room_id) {
            return Err(format!("room `{room_id}` already exists"));
        }
        let mut dedup_peers = Vec::new();
        for p in peers {
            if !self.peers.contains_key(&p) {
                return Err(format!("open_room `{room_id}` references unknown peer `{p}`"));
            }
            if !dedup_peers.contains(&p) {
                dedup_peers.push(p);
            }
        }
        let mut founder_kas = Vec::new();
        if self.cfg.encrypted_mode {
            // Creation data carries each founder's epoch-0 `KeyAnnounce` card.
            for f in &genesis {
                if let Some(sp) = self.peers.get(f)
                    && let Some(ref ka0) = sp.initial_epoch0_ka
                {
                    founder_kas.push(ka0.clone());
                }
            }
        }
        for p in &dedup_peers {
            self.net.lock().connected.insert((room_id.clone(), p.clone()), true);
        }
        self.room_order.push(room_id.clone());
        self.rooms.insert(
            room_id.clone(),
            RoomMeta {
                room_id: room_id.clone(),
                peers: dedup_peers.clone(),
                genesis,
                founder_kas,
            },
        );
        for p in dedup_peers {
            self.mount_room_on_peer(&room_id, &p, false)?;
        }
        Ok(())
    }

    /// Send a synchronous `RoomCmd` to `(room_id, peer_id)` and drive its stepped runtime to quiescence.
    pub fn room_cmd(&self, room_id: &str, peer_id: &str, cmd: RoomCmd) -> Result<CmdOutcome, String> {
        let peer = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("unknown peer `{peer_id}`"))?;
        let mounted = peer
            .host
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("peer `{peer_id}` is not in room `{room_id}`"))?;
        let ask = mounted.reader.cmd.ask(cmd);
        let outcome = peer
            .host
            .rt
            .block_on(ask)
            .map_err(|e| format!("room_cmd({room_id}, {peer_id}) stepped error: {e}"))?
            .map_err(|e| format!("room_cmd({room_id}, {peer_id}) RPC error: {e}"))?;
        let _ = peer.host.rt.run_until_settled(STEP_BUDGET);
        Ok(outcome)
    }

    /// Send a grant-gated `RoomDebugCmd` (`DebugCmd@1`) to `(room_id, peer_id)`.
    pub fn room_debug_cmd(&self, room_id: &str, peer_id: &str, cmd: RoomDebugCmd) -> Result<CmdOutcome, String> {
        let peer = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("unknown peer `{peer_id}`"))?;
        let mounted = peer
            .host
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("peer `{peer_id}` is not in room `{room_id}`"))?;
        let ask = mounted.reader.debug_cmd.ask(cmd);
        let outcome = peer
            .host
            .rt
            .block_on(ask)
            .map_err(|e| format!("room_debug_cmd({room_id}, {peer_id}) stepped error: {e}"))?
            .map_err(|e| format!("room_debug_cmd({room_id}, {peer_id}) RPC error: {e}"))?;
        let _ = peer.host.rt.run_until_settled(STEP_BUDGET);
        Ok(outcome)
    }

    pub fn step_all_quiescent(&self) -> Result<Vec<(String, SettleOutcome)>, String> {
        let mut out = Vec::new();
        for pid in &self.peer_order {
            if let Some(peer) = self.peers.get(pid) {
                let s = peer.host.rt.run_until_settled(STEP_BUDGET);
                if !s.is_settled() {
                    return Err(format!("peer `{pid}` did not settle: {s:?}"));
                }
                out.push((pid.clone(), s));
            }
        }
        Ok(out)
    }

    /// Advances Stroma's stepped virtual runtime clock on all peers (for `funga_stroma::after("anti_entropy")` timers).
    pub fn advance_all_clocks(&self, dt: Duration) -> Result<Vec<(String, SettleOutcome)>, String> {
        let mut out = Vec::new();
        for pid in &self.peer_order {
            if let Some(peer) = self.peers.get(pid) {
                let s = peer.host.rt.advance_by(dt, STEP_BUDGET);
                if !s.is_settled() {
                    return Err(format!("peer `{pid}` did not settle after advance_by: {s:?}"));
                }
                out.push((pid.clone(), s));
            }
        }
        Ok(out)
    }

    // User commands

    pub fn send(&self, room_id: &str, peer: &str, text: &str, reply: Option<EventId>) -> Result<CmdOutcome, String> {
        self.room_cmd(
            room_id,
            peer,
            RoomCmd::Send {
                text: text.to_string(),
                reply,
            },
        )
    }

    pub fn invite(&self, room_id: &str, peer: &str, tgt: &str) -> Result<CmdOutcome, String> {
        self.room_cmd(room_id, peer, RoomCmd::Invite { tgt: tgt.to_string() })
    }

    pub fn join(&self, room_id: &str, peer: &str, inv: EventId) -> Result<CmdOutcome, String> {
        self.room_cmd(room_id, peer, RoomCmd::Join { inv })
    }

    pub fn leave(&self, room_id: &str, peer: &str) -> Result<CmdOutcome, String> {
        self.room_cmd(room_id, peer, RoomCmd::Leave)
    }

    pub fn inject_post_leave(&self, room_id: &str, peer: &str, text: &str) -> Result<CmdOutcome, String> {
        self.room_debug_cmd(room_id, peer, RoomDebugCmd::InjectPostLeave { text: text.to_string() })
    }

    pub fn catchup(&self, room_id: &str, peer: &str, target: &str) -> Result<CmdOutcome, String> {
        // A catch-up acts only when both ends are connected and distinct; toward a disconnected
        // peer nothing is looked up, counted, or sent.
        let both_connected = peer != target && {
            let net = self.net.lock();
            net.is_connected(room_id, peer) && net.is_connected(room_id, target)
        };
        if !both_connected {
            return Ok(CmdOutcome::Ok);
        }
        self.room_cmd(
            room_id,
            peer,
            RoomCmd::Catchup {
                target: target.to_string(),
            },
        )
    }

    pub fn mark_read(&self, room_id: &str, peer: &str) -> Result<(), String> {
        let _ = self.room_cmd(room_id, peer, RoomCmd::MarkRead)?;
        Ok(())
    }

    pub fn set_presence(&self, room_id: &str, peer: &str, state: PresenceState) -> Result<u64, String> {
        match self.room_cmd(room_id, peer, RoomCmd::SetPresence { state })? {
            CmdOutcome::SentCount(n) => Ok(n),
            _ => Ok(0),
        }
    }

    pub fn set_typing(&self, room_id: &str, peer: &str, on: bool) -> Result<u64, String> {
        match self.room_cmd(room_id, peer, RoomCmd::SetTyping { on })? {
            CmdOutcome::SentCount(n) => Ok(n),
            _ => Ok(0),
        }
    }

    pub fn send_attachment(&self, room_id: &str, peer: &str, req: SendAttachmentArgs) -> Result<CmdOutcome, String> {
        self.room_cmd(
            room_id,
            peer,
            RoomCmd::SendAttachment {
                text: req.text,
                reply: req.reply,
                data: req.data,
                chunk_size: req.chunk_size,
                name: req.name,
                mime: req.mime,
            },
        )
    }

    pub fn peer_file_io(&self, room_id: &str, peer: &str) -> Option<MemFileIo> {
        self.peers.get(peer).and_then(|p| p.file_ios.get(room_id).cloned())
    }

    pub fn send_attachment_from_file(
        &self,
        room_id: &str,
        peer: &str,
        text: String,
        reply: Option<EventId>,
        chunk_size: u64,
        pick_token: String,
    ) -> Result<CmdOutcome, String> {
        self.room_cmd(
            room_id,
            peer,
            RoomCmd::SendAttachmentFromFile {
                text,
                reply,
                chunk_size,
                pick_token,
            },
        )
    }

    pub fn save_attachment_to_file(
        &self,
        room_id: &str,
        peer: &str,
        id: EventId,
        save_token: String,
    ) -> Result<CmdOutcome, String> {
        self.room_cmd(room_id, peer, RoomCmd::SaveAttachmentToFile { id, save_token })
    }

    pub fn inject_att_claim(&self, room_id: &str, peer: &str, req: InjectClaimArgs) -> Result<CmdOutcome, String> {
        self.room_debug_cmd(
            room_id,
            peer,
            RoomDebugCmd::InjectAttClaim {
                text: req.text,
                size: req.size,
                chunk_size: req.chunk_size,
                n_chunks: req.n_chunks,
                root: req.root,
            },
        )
    }

    pub fn request_attachment(
        &self,
        room_id: &str,
        peer: &str,
        id: EventId,
    ) -> Result<Option<AttDisplayState>, String> {
        match self.room_cmd(room_id, peer, RoomCmd::RequestAttachment { id })? {
            CmdOutcome::AttState(s) => Ok(s),
            CmdOutcome::Refused { reason, .. } => Err(reason),
            _ => Ok(None),
        }
    }

    pub fn have_check(&self, room_id: &str, peer: &str, id: EventId, holder: &str) -> Result<bool, String> {
        match self.room_cmd(
            room_id,
            peer,
            RoomCmd::HaveProbe {
                id,
                holder: holder.to_string(),
            },
        )? {
            CmdOutcome::SentBool(b) => Ok(b),
            _ => Ok(false),
        }
    }

    pub fn att_quota_set(&self, room_id: &str, peer: &str, quota: u64) -> Result<(), String> {
        let _ = self.room_cmd(room_id, peer, RoomCmd::AttQuotaSet { quota })?;
        Ok(())
    }

    pub fn att_fetch(&self, room_id: &str, peer: &str, id: EventId) -> Result<Option<Vec<u8>>, String> {
        match self.room_debug_cmd(room_id, peer, RoomDebugCmd::AttFetch { id })? {
            CmdOutcome::BytesOpt(b) => Ok(b),
            CmdOutcome::Refused { reason, .. } => Err(reason),
            _ => Ok(None),
        }
    }

    // Clocks

    pub fn advance_mono(&self, target_peer: Option<&str>, ms: i64) -> Result<(), String> {
        let affected: Vec<PeerId> = match target_peer {
            Some(p) => {
                if !self.peers.contains_key(p) {
                    return Err(format!("unknown peer `{p}`"));
                }
                vec![p.to_string()]
            }
            None => self.peer_order.clone(),
        };
        for p in &affected {
            if let Some(sp) = self.peers.get(p) {
                let dt = Duration::from_millis(u64::try_from(ms.max(0)).unwrap_or(0));
                let _ = sp.host.rt.advance_by(dt, STEP_BUDGET);
            }
        }
        // Sweep rooms in opening order and peers in init order.
        for room_id in &self.room_order {
            let Some(meta) = self.rooms.get(room_id) else {
                continue;
            };
            for p in &meta.peers {
                if affected.contains(p) {
                    let _ = self.room_cmd(room_id, p, RoomCmd::Sweep)?;
                }
            }
        }
        Ok(())
    }

    pub fn clock_jump_wall(&self, peer: &str, delta_ms: i64) -> Result<(), String> {
        let sp = self.peers.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        sp.host.rt.jump_wall_by_ms(delta_ms);
        // Wall-clock jumps do not trigger a clock read.
        Ok(())
    }

    pub fn sweep_peer(&self, peer: &str) -> Result<(), String> {
        if !self.peers.contains_key(peer) {
            return Err(format!("unknown peer `{peer}`"));
        }
        for room_id in &self.room_order {
            if self
                .rooms
                .get(room_id)
                .is_some_and(|m| m.peers.iter().any(|p| p == peer))
            {
                let _ = self.room_cmd(room_id, peer, RoomCmd::Sweep)?;
            }
        }
        Ok(())
    }

    // ---- Connectivity, Restarts, & Hot-Swap ----

    fn rooms_for_peer(&self, peer: &str, opt_room: Option<&str>) -> Result<Vec<RoomId>, String> {
        if !self.peers.contains_key(peer) {
            return Err(format!("unknown peer `{peer}`"));
        }
        match opt_room {
            Some(r) => {
                let Some(meta) = self.rooms.get(r) else {
                    return Err(format!("unknown room `{r}`"));
                };
                if !meta.peers.iter().any(|p| p == peer) {
                    return Err(format!("peer `{peer}` is not in room `{r}`"));
                }
                Ok(vec![r.to_string()])
            }
            None => Ok(self
                .room_order
                .iter()
                .filter(|r| self.rooms.get(*r).is_some_and(|m| m.peers.iter().any(|p| p == peer)))
                .cloned()
                .collect()),
        }
    }

    pub fn disconnect(&mut self, peer: &str, opt_room: Option<&str>) -> Result<(), String> {
        let target_rooms = self.rooms_for_peer(peer, opt_room)?;
        for room_id in target_rooms {
            {
                let mut net = self.net.lock();
                net.connected.insert((room_id.clone(), peer.to_string()), false);
                net.drop_to_peer_in_room(&room_id, peer);
            }
            if self.cfg.encrypted_mode {
                let _ = self.crypto_cmd(
                    peer,
                    CryptoCmd::UpdateLink {
                        room_id: room_id.clone(),
                        connected: false,
                    },
                )?;
            }
            if let Some(sp) = self.peers.get(peer)
                && let Some(mounted) = sp.host.rooms.get(&room_id)
            {
                let epoch = sp.link_epochs.get(&room_id).copied().unwrap_or(1);
                let ask = mounted.net.set_link.ask(NetSetLink(NetLinkState {
                    connected: false,
                    epoch,
                }));
                let _ = sp.host.rt.block_on(ask);
                let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
            }
        }
        Ok(())
    }

    pub fn reconnect(&mut self, peer: &str, opt_room: Option<&str>) -> Result<(), String> {
        let target_rooms = self.rooms_for_peer(peer, opt_room)?;
        for room_id in target_rooms {
            let was_connected = {
                let mut net = self.net.lock();
                let prev = net.is_connected(&room_id, peer);
                net.connected.insert((room_id.clone(), peer.to_string()), true);
                prev
            };
            if self.cfg.encrypted_mode {
                let _ = self.crypto_cmd(
                    peer,
                    CryptoCmd::UpdateLink {
                        room_id: room_id.clone(),
                        connected: true,
                    },
                )?;
            }
            if !was_connected {
                if let Some(sp) = self.peers.get(peer)
                    && let Some(mounted) = sp.host.rooms.get(&room_id)
                {
                    let epoch = sp.link_epochs.get(&room_id).copied().unwrap_or(1);
                    let ask = mounted
                        .net
                        .set_link
                        .ask(NetSetLink(NetLinkState { connected: true, epoch }));
                    let _ = sp.host.rt.block_on(ask);
                    let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                }
            } else {
                // Emit reconnect announcements/adverts and reset queried holders even on idempotent reconnect.
                let _ = self.room_cmd(&room_id, peer, RoomCmd::OnReconnect)?;
            }
        }
        Ok(())
    }

    pub fn crash_restart(&mut self, peer: &str) -> Result<(), String> {
        let target_rooms = self.rooms_for_peer(peer, None)?;
        self.net.lock().drop_to_peer_all_rooms(peer);

        let old = self
            .peers
            .remove(peer)
            .ok_or_else(|| format!("unknown peer `{peer}`"))?;
        let new_seed = old.seed.wrapping_add(1_009);
        let mono_origin_ms = old.mono_origin_ms;
        let initial_epoch0_ka = old.initial_epoch0_ka;
        let prev_mono_ns = old.host.rt.monotonic_now_ns();
        let prev_wall_ns = old.host.rt.wall_now_ns();
        let crypto_store = old.crypto_store;
        let stores = old.stores;
        let file_ios = old.file_ios;
        let link_epochs = old.link_epochs;
        old.host.shutdown();

        let rt = Runtime::stepped(new_seed);
        let start_mono = rt.monotonic_now_ns();
        if prev_mono_ns > start_mono {
            let _ = rt.advance_by(Duration::from_nanos(prev_mono_ns - start_mono), STEP_BUDGET);
        }
        rt.set_wall_now_ns(prev_wall_ns);
        let mut host = PeerHost::new(rt, self.engine.clone(), self.staged.clone(), Some(new_seed))?;

        if let Some(ref sc) = self.staged_crypto {
            let net_sink = self.net.clone();
            let sink = Arc::new(move |env: Envelope| net_sink.lock().hand_over(env).0);
            let net_cap = self.net.clone();
            let src_cap = peer.to_string();
            let rel_cap =
                Arc::new(move |room: &str, targets: &[PeerId]| net_cap.lock().check_rel_cap(room, &src_cap, targets));
            let net_bcap = self.net.clone();
            let src_bcap = peer.to_string();
            let bulk_cap = Arc::new(move |room: &str, dst: &str| net_bcap.lock().check_bulk_cap(room, &src_bcap, dst));
            let crypto_cfg = CryptoConfig {
                peer_id: if self.cfg.symbolic_crypto {
                    peer.to_string()
                } else {
                    String::new()
                },
                is_restart: true,
                use_wall_clock: self.cfg.granted_clock_wall,
                mono_origin_ms,
                adv_min_ms: self.cfg.adv_min_ms,
                intro_min_ms: self.cfg.intro_min_ms,
                verify_max: self.cfg.verify_max,
                proof_max: self.cfg.proof_max,
                key_announce_period_ms: self.cfg.key_announce_period_ms,
                halt_on_corrupt: self.cfg.halt_on_corrupt,
                mutant_code: self.cfg.crypto_mutant_code,
            };
            host.mount_crypto(CryptoMountOpts {
                staged_crypto: sc.clone(),
                config: crypto_cfg,
                store: crypto_store.clone(),
                sink,
                rel_cap,
                bulk_cap,
            })?;
            let _ = host.rt.run_until_settled(STEP_BUDGET);
            let crypto = host
                .crypto
                .as_ref()
                .ok_or_else(|| "missing mounted crypto after restart".to_string())?;
            let _ = host
                .rt
                .block_on(crypto.reader.cmd.ask(CryptoCmd::SyncReady))
                .map_err(|e| format!("crypto restart SyncReady stepped error: {e}"))?
                .map_err(|e| format!("crypto restart SyncReady RPC error: {e}"))?;
            let _ = host.rt.run_until_settled(STEP_BUDGET);
        }

        // Re-register real contact cards if non-symbolic
        let other_kas: Vec<KeyAnnounce> = if self.cfg.encrypted_mode && !self.cfg.symbolic_crypto {
            self.peers
                .values()
                .filter_map(|sp| {
                    sp.host
                        .crypto
                        .as_ref()
                        .and_then(|c| c.reader.public_info.get().ok().flatten())
                        .map(|pi| pi.current_ka)
                })
                .collect()
        } else {
            Vec::new()
        };
        if !other_kas.is_empty()
            && let Some(ref crypto) = host.crypto
        {
            for ka in other_kas {
                let _ = host
                    .rt
                    .block_on(crypto.reader.cmd.ask(CryptoCmd::RegisterContactCard { ka }));
                let _ = host.rt.run_until_settled(STEP_BUDGET);
            }
        }

        self.peers.insert(
            peer.to_string(),
            SteppedPeer {
                seed: new_seed,
                mono_origin_ms,
                initial_epoch0_ka,
                host,
                crypto_store,
                stores,
                file_ios,
                link_epochs,
            },
        );

        for room_id in target_rooms {
            self.mount_room_on_peer(&room_id, peer, true)?;
        }
        Ok(())
    }

    pub fn relay_restart(&mut self) -> Result<(), String> {
        self.net.lock().in_flight.clear();
        let order = self.room_order.clone();
        for room_id in order {
            let peers = self.rooms.get(&room_id).map(|m| m.peers.clone()).unwrap_or_default();
            for p in peers {
                let connected = self.net.lock().is_connected(&room_id, &p);
                if !connected {
                    continue;
                }
                if let Some(sp) = self.peers.get_mut(&p) {
                    let epoch_entry = sp.link_epochs.entry(room_id.clone()).or_insert(1);
                    *epoch_entry = epoch_entry.saturating_add(1);
                    let next_epoch = *epoch_entry;
                    if let Some(mounted) = sp.host.rooms.get(&room_id) {
                        let ask = mounted.net.set_link.ask(NetSetLink(NetLinkState {
                            connected: true,
                            epoch: next_epoch,
                        }));
                        let _ = sp.host.rt.block_on(ask);
                        let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn swap_module(&mut self, peer: &str) -> Result<(), String> {
        let target_rooms = self.rooms_for_peer(peer, None)?;
        let sp = self.peers.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        if let (Some(crypto), Some(sc)) = (&sp.host.crypto, &self.staged_crypto) {
            let host = sp.host.host.clone();
            let m = crypto.loaded.m.clone();
            let stg = sc.clone();
            sp.host
                .rt
                .block_on(async move { host.swap_staged_async(&m, stg).await })
                .map_err(|e| format!("swap_module({peer}, crypto) block_on failed: {e}"))?
                .map_err(|e| format!("swap_module({peer}, crypto) failed: {e}"))?;
            let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
            let _ = self.crypto_cmd(peer, CryptoCmd::SyncReady)?;
        }
        let sp = self.peers.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        for room_id in target_rooms {
            if let Some(mounted) = sp.host.rooms.get(&room_id) {
                let host = sp.host.host.clone();
                let m = mounted.loaded.m.clone();
                let stg = self.staged.clone();
                sp.host
                    .rt
                    .block_on(async move { host.swap_staged_async(&m, stg).await })
                    .map_err(|e| format!("swap_module({peer}, {room_id}) block_on failed: {e}"))?
                    .map_err(|e| format!("swap_module({peer}, {room_id}) failed: {e}"))?;
                let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                let _ = self.room_cmd(&room_id, peer, RoomCmd::SyncReady)?;
            }
        }
        Ok(())
    }

    // ---- Network Delivery, Adversarial Network, Pull, & Settle ----

    pub fn net_list(&self) -> Vec<InFlightFrame> {
        self.net.lock().in_flight.values().cloned().collect()
    }

    pub fn peer_enc_epochs(&self) -> BTreeMap<PeerId, u64> {
        let mut out = BTreeMap::new();
        for (pid, sp) in &self.peers {
            if let Some(ref crypto) = sp.host.crypto
                && let Some(pi) = crypto.reader.public_info.get().ok().flatten()
            {
                out.insert(pid.clone(), pi.enc_epoch);
            }
        }
        out
    }

    pub fn net_deliver(&self, fid: u64, dup: bool) -> Result<bool, String> {
        let frame = {
            let mut net = self.net.lock();
            if dup {
                let Some(orig) = net.in_flight.get(&fid).cloned() else {
                    return Err(format!("unknown fid {fid}"));
                };
                // Leave a duplicate copy in flight with a new fid (omitted from wire_log).
                let dup_fid = net.next_fid;
                net.next_fid = net.next_fid.saturating_add(1);
                net.in_flight.insert(
                    dup_fid,
                    InFlightFrame {
                        fid: dup_fid,
                        envelope: orig.envelope.clone(),
                        is_dup: true,
                        origin: orig.origin,
                        t: orig.t,
                    },
                );
                net.in_flight.remove(&fid);
                orig
            } else {
                let Some(orig) = net.in_flight.remove(&fid) else {
                    return Err(format!("unknown fid {fid}"));
                };
                orig
            }
        };

        let room = frame.envelope.room.clone();
        let dst = frame.envelope.dst.clone();
        if self.cfg.encrypted_mode {
            let connected = {
                let net = self.net.lock();
                if self.rooms.contains_key(&room) {
                    net.is_connected(&room, &dst)
                } else {
                    net.is_connected_any_room(&dst)
                }
            };
            if !connected {
                return Ok(false);
            }
            if let Some(sp) = self.peers.get(&dst)
                && let Some(ref crypto) = sp.host.crypto
            {
                let _ = crypto.wire.recv_emit.emit(WireRecvRaw { env: frame.envelope });
                let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                return Ok(true);
            }
            return Ok(false);
        }

        if !self.net.lock().is_connected(&room, &dst) {
            return Ok(false);
        }
        if let Some(sp) = self.peers.get(&dst)
            && let Some(mounted) = sp.host.rooms.get(&room)
        {
            let _ = mounted.net.recv_emit.emit(NetRecvFrame::from_envelope(frame.envelope));
            let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
            return Ok(true);
        }
        Ok(false)
    }

    pub fn net_drop(&self, fid: u64) -> Result<(), String> {
        let removed = self.net.lock().in_flight.remove(&fid);
        if removed.is_none() {
            return Err(format!("unknown fid {fid}"));
        }
        Ok(())
    }

    pub fn net_pump(&self, room: &str, src: &str, dst: &str) -> Result<(Option<u64>, bool), String> {
        let picked_fid = {
            let net = self.net.lock();
            [FrameClass::Rel, FrameClass::Disp, FrameClass::Bulk]
                .into_iter()
                .find_map(|class| {
                    net.in_flight
                        .iter()
                        .find(|(_, f)| {
                            f.envelope.room == room
                                && f.envelope.src == src
                                && f.envelope.dst == dst
                                && f.envelope.class == class
                        })
                        .map(|(&fid, _)| fid)
                })
        };
        let Some(fid) = picked_fid else {
            return Ok((None, false));
        };
        let delivered = self.net_deliver(fid, false)?;
        Ok((Some(fid), delivered))
    }

    pub fn net_misroute(&self, fid: u64, target_room: &str) -> Result<bool, String> {
        let mut frame = {
            let mut net = self.net.lock();
            net.in_flight.remove(&fid).ok_or_else(|| format!("unknown fid {fid}"))?
        };
        let dst = frame.envelope.dst.clone();
        if !self.net.lock().is_connected(target_room, &dst) {
            return Ok(false);
        }
        if self.cfg.encrypted_mode {
            // In encrypted mode, moving a frame to another room mutates `envelope.room`,
            // which the AAD check rejects as `undecryptable`.
            frame.envelope.room = target_room.to_string();
            if let Some(sp) = self.peers.get(&dst)
                && let Some(ref crypto) = sp.host.crypto
            {
                let _ = crypto.wire.recv_emit.emit(WireRecvRaw { env: frame.envelope });
                let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
                return Ok(true);
            }
            return Ok(false);
        }
        if let Some(sp) = self.peers.get(&dst)
            && let Some(mounted) = sp.host.rooms.get(target_room)
        {
            // Keep `frame.envelope.room` intact so the room module rejects the misrouted frame.
            let _ = mounted.net.recv_emit.emit(NetRecvFrame::from_envelope(frame.envelope));
            let _ = sp.host.rt.run_until_settled(STEP_BUDGET);
            return Ok(true);
        }
        Ok(false)
    }

    fn next_relay_ctr(&self) -> u64 {
        let mut ctr = self.relay_enc_ctr.lock();
        let c = *ctr;
        *ctr = ctr.saturating_add(1);
        c.saturating_add(1_000_000)
    }

    fn seal_sym_for_test(&self, room: &str, src: &str, dst: &str, body: FrameBody, sig_ok: bool) -> Envelope {
        let class = body.frame_class();
        let kind = match body {
            FrameBody::Events { .. } => "Events",
            FrameBody::Advert { .. } => "Advert",
            FrameBody::Presence { .. } => "Presence",
            FrameBody::ChunkReq { .. } => "ChunkReq",
            FrameBody::Have { .. } => "Have",
            FrameBody::Chunk { .. } => "Chunk",
        }
        .to_string();
        let dst_epoch = self.peer_enc_epochs().get(dst).copied().unwrap_or(0);
        let ctr = self.next_relay_ctr();
        let plain_bytes = body.to_bytes();
        let (enc_hex, ct_hex) = sym_seal(src, dst, dst_epoch, ctr, &plain_bytes);
        let enc = hex_decode_32(&enc_hex).unwrap_or([0u8; 32]);
        let ct_hash = hex_decode_32(&ct_hex).unwrap_or([0u8; 32]);
        let payload = SymWirePayload::Sealed {
            sealed_epoch: dst_epoch,
            enc,
            ct_hash,
            orig_v: chat_proto::PROTOCOL_VERSION,
            orig_room: room.to_string(),
            orig_src: src.to_string(),
            orig_dst: dst.to_string(),
            orig_class: class,
            kind,
            inner_body: body,
            frame_sig: if sig_ok { vec![0xaa; 32] } else { vec![0xbb; 32] },
            corrupted: false,
            sig_ok_override: Some(sig_ok),
            mutant_leak: String::new(),
        };
        Envelope {
            v: chat_proto::PROTOCOL_VERSION,
            room: room.to_string(),
            src: src.to_string(),
            dst: dst.to_string(),
            class,
            sealed_body: payload.to_bytes(),
        }
    }

    pub fn inject_bad_chunk(&self, fid: u64, mode: &str) -> Result<(), String> {
        let mut net = self.net.lock();
        let Some(frame) = net.in_flight.get_mut(&fid) else {
            return Err(format!("unknown fid {fid}"));
        };
        if self.cfg.encrypted_mode && self.cfg.symbolic_crypto {
            let Ok(mut payload) = SymWirePayload::from_bytes(&frame.envelope.sealed_body) else {
                return Err(format!("fid {fid} is not a decodable symbolic frame"));
            };
            let SymWirePayload::Sealed {
                ref mut inner_body,
                ref mut sig_ok_override,
                ..
            } = payload
            else {
                return Err(format!("fid {fid} is not a sealed frame"));
            };
            let FrameBody::Chunk {
                ref mut i,
                ref mut data,
                ref mut proof,
                ..
            } = *inner_body
            else {
                return Err(format!("fid {fid} is not a Chunk frame"));
            };
            mutate_chunk_fields(mode, i, data, proof)?;
            *sig_ok_override = Some(true);
            frame.envelope.sealed_body = payload.to_bytes();
            return Ok(());
        }
        let Ok(FrameBody::Chunk {
            att,
            mut i,
            mut data,
            mut proof,
        }) = frame.envelope.unpack_body()
        else {
            return Err(format!("fid {fid} is not a Chunk frame"));
        };
        mutate_chunk_fields(mode, &mut i, &mut data, &mut proof)?;
        let body = FrameBody::Chunk { att, i, data, proof };
        frame.envelope = Envelope::pack(&frame.envelope.room, &frame.envelope.src, &frame.envelope.dst, &body);
        Ok(())
    }

    pub fn inject_chunk(&self, args: InjectChunkArgs) -> Result<Option<u64>, String> {
        let body = FrameBody::Chunk {
            att: args.att,
            i: args.i,
            data: args.data,
            proof: args.proof,
        };
        let env = if self.cfg.encrypted_mode && self.cfg.symbolic_crypto {
            self.seal_sym_for_test(&args.room, &args.src, &args.dst, body, true)
        } else {
            Envelope::pack(&args.room, &args.src, &args.dst, &body)
        };
        let (_, fid) = self.net.lock().hand_over(env);
        Ok(fid)
    }

    pub fn inject_chunkreq(
        &self,
        room: &str,
        src: &str,
        dst: &str,
        att: EventId,
        idx: Vec<u32>,
    ) -> Result<Option<u64>, String> {
        let body = FrameBody::ChunkReq { att, idx };
        let env = if self.cfg.encrypted_mode && self.cfg.symbolic_crypto {
            self.seal_sym_for_test(room, src, dst, body, true)
        } else {
            Envelope::pack(room, src, dst, &body)
        };
        let (_, fid) = self.net.lock().hand_over(env);
        Ok(fid)
    }

    // Key management, relay attacks, and hostile member commands

    pub fn rotate_key(&self, peer: &str, crash_after_decide: bool) -> Result<u64, String> {
        let mut targets_by_room = Vec::new();
        for room_id in &self.room_order {
            if let Some(meta) = self.rooms.get(room_id)
                && meta.peers.iter().any(|p| p == peer)
            {
                let peers_ord: Vec<PeerId> = meta
                    .peers
                    .iter()
                    .filter(|p| p.as_str() != peer && self.net.lock().is_connected(room_id, p))
                    .cloned()
                    .collect();
                targets_by_room.push((room_id.clone(), peers_ord));
            }
        }
        match self.crypto_cmd(
            peer,
            CryptoCmd::RotateKey {
                crash_after_decide,
                targets_by_room,
            },
        )? {
            CryptoCmdOutcome::Epoch(e) => Ok(e),
            CryptoCmdOutcome::Err(e) => Err(e),
            other => Err(format!("unexpected RotateKey outcome: {other:?}")),
        }
    }

    pub fn equivocate_key(&self, room: &str, peer: &str, fake_enc: [u8; 32]) -> Result<(), String> {
        if !self.net.lock().is_connected(room, peer) {
            return Ok(());
        }
        let meta = self.rooms.get(room).ok_or_else(|| format!("unknown room `{room}`"))?;
        let targets: Vec<PeerId> = meta
            .peers
            .iter()
            .filter(|p| p.as_str() != peer && self.net.lock().is_connected(room, p))
            .cloned()
            .collect();
        let _ = self.crypto_cmd(
            peer,
            CryptoCmd::EquivocateKey {
                room_id: room.to_string(),
                fake_enc,
                targets,
            },
        )?;
        Ok(())
    }

    pub fn inject_keyannounce(&self, args: InjectKeyAnnounceArgs<'_>) -> Result<u64, String> {
        let InjectKeyAnnounceArgs {
            room,
            src,
            dst,
            owner,
            epoch,
            enc_opt,
            sig_valid,
        } = args;
        let enc = match enc_opt {
            Some(e) => e,
            None => {
                let h = sym_enc(owner, epoch);
                hex_decode_32(&h).unwrap_or([0u8; 32])
            }
        };
        let enc_hex = hex_encode(&enc);
        let sig = if sig_valid {
            let s = sym_ka_sig(owner, epoch, &enc_hex);
            hex_decode_32(&s).unwrap_or([0u8; 32]).to_vec()
        } else {
            vec![0xba; 32]
        };
        let payload = SymWirePayload::KeyAnnounce {
            ka: KeyAnnounce {
                owner: owner.to_string(),
                epoch,
                enc,
                sig,
            },
            malformed: false,
        };
        let env = Envelope {
            v: chat_proto::PROTOCOL_VERSION,
            room: room.to_string(),
            src: src.to_string(),
            dst: dst.to_string(),
            class: FrameClass::Rel,
            sealed_body: payload.to_bytes(),
        };
        Ok(self.net.lock().inject_relay(env))
    }

    pub fn mutate_frame(&self, fid: u64, mode: &str) -> Result<bool, String> {
        let mut net = self.net.lock();
        let Some(orig_frame) = net.in_flight.get(&fid).cloned() else {
            return Ok(false);
        };
        let mut frame = orig_frame;
        frame.origin = FrameOrigin::Relay;

        match mode {
            "flip-ct" => {
                if self.cfg.symbolic_crypto {
                    if let Ok(mut payload) = SymWirePayload::from_bytes(&frame.envelope.sealed_body) {
                        if let SymWirePayload::Sealed {
                            ref mut corrupted,
                            ref mut ct_hash,
                            ..
                        } = payload
                        {
                            *corrupted = true;
                            if let Some(b) = ct_hash.first_mut() {
                                *b ^= 0x01;
                            }
                        }
                        frame.envelope.sealed_body = payload.to_bytes();
                    }
                } else if let Some(last) = frame.envelope.sealed_body.last_mut() {
                    *last ^= 0x01;
                }
            }
            "flip-enc" => {
                if self.cfg.symbolic_crypto {
                    if let Ok(mut payload) = SymWirePayload::from_bytes(&frame.envelope.sealed_body) {
                        if let SymWirePayload::Sealed {
                            ref mut corrupted,
                            ref mut enc,
                            ..
                        } = payload
                        {
                            *corrupted = true;
                            if let Some(b) = enc.first_mut() {
                                *b ^= 0x01;
                            }
                        }
                        frame.envelope.sealed_body = payload.to_bytes();
                    }
                } else if let Some(b) = frame.envelope.sealed_body.get_mut(1) {
                    *b ^= 0x01;
                }
            }
            "re-address" => {
                let room = frame.envelope.room.clone();
                let cur_dst = frame.envelope.dst.clone();
                let cur_src = frame.envelope.src.clone();
                if let Some(meta) = self.rooms.get(&room) {
                    let alt = meta
                        .peers
                        .iter()
                        .find(|p| p.as_str() != cur_dst && p.as_str() != cur_src && net.is_connected(&room, p))
                        .or_else(|| {
                            meta.peers
                                .iter()
                                .find(|p| p.as_str() != cur_dst && net.is_connected(&room, p))
                        })
                        .cloned();
                    if let Some(new_dst) = alt {
                        frame.envelope.dst = new_dst;
                    }
                }
            }
            "re-room" => {
                let cur_room = frame.envelope.room.clone();
                let alt = self
                    .room_order
                    .iter()
                    .find(|r| r.as_str() != cur_room)
                    .cloned()
                    .unwrap_or_else(|| {
                        if self.cfg.encrypted_mode && !self.cfg.symbolic_crypto {
                            "ff".repeat(32)
                        } else {
                            "main".to_string()
                        }
                    });
                frame.envelope.room = alt;
            }
            "re-class" => {
                frame.envelope.class = match frame.envelope.class {
                    FrameClass::Rel => FrameClass::Disp,
                    FrameClass::Disp => FrameClass::Bulk,
                    FrameClass::Bulk => FrameClass::Rel,
                };
            }
            "flip-v" => {
                frame.envelope.v = 2;
            }
            "flip-ask" => {
                if self.cfg.symbolic_crypto {
                    if let Ok(mut payload) = SymWirePayload::from_bytes(&frame.envelope.sealed_body) {
                        if let SymWirePayload::Introduction { ref mut ask, .. } = payload {
                            *ask = !*ask;
                        }
                        frame.envelope.sealed_body = payload.to_bytes();
                    }
                } else if frame.envelope.sealed_body.first().copied() == Some(FORM_INTRODUCTION)
                    && let Some(rest) = frame.envelope.sealed_body.get(1..)
                    && let Ok(val) = decode_cbor(rest)
                    && let Ok(mut ri) = RealIntroduction::from_cbor(&val)
                {
                    ri.ask = !ri.ask;
                    frame.envelope.sealed_body = pack_introduction_payload(&ri);
                }
            }
            "truncate" => {
                if self.cfg.symbolic_crypto {
                    if let Ok(mut payload) = SymWirePayload::from_bytes(&frame.envelope.sealed_body) {
                        match payload {
                            SymWirePayload::Sealed { ref mut corrupted, .. } => *corrupted = true,
                            SymWirePayload::KeyAnnounce { ref mut malformed, .. } => *malformed = true,
                            SymWirePayload::Introduction { ref mut malformed, .. } => *malformed = true,
                            SymWirePayload::BadForm { .. } => {}
                        }
                        frame.envelope.sealed_body = payload.to_bytes();
                    }
                } else {
                    let _ = frame.envelope.sealed_body.pop();
                }
            }
            other => return Err(format!("unknown mutate_frame mode `{other}`")),
        }

        net.in_flight.insert(fid, frame.clone());
        net.sent_history.insert(fid, frame.clone());
        for w in &mut net.wire_log {
            if w.fid == fid {
                *w = frame.clone();
            }
        }
        Ok(true)
    }

    pub fn replay_frame(&self, fid: u64) -> Result<Option<u64>, String> {
        let mut net = self.net.lock();
        let Some(orig) = net.in_flight.get(&fid).or_else(|| net.sent_history.get(&fid)).cloned() else {
            return Ok(None);
        };
        let new_fid = net.inject_relay(orig.envelope);
        Ok(Some(new_fid))
    }

    pub fn inject_sealed(&self, room: &str, src: &str, dst: &str, kind: &str) -> Result<u64, String> {
        let body = match kind {
            "Events" | "events" => FrameBody::Events {
                evs: Vec::new(),
                more: false,
            },
            "Advert" | "advert" => FrameBody::Advert {
                vc: BTreeMap::new(),
                back: false,
                inc: 1,
                ctr: 1,
                need_body: Vec::new(),
            },
            "Presence" | "presence" => FrameBody::Presence {
                inc: 1,
                ctr: 1,
                state: PresenceState::Online,
                typing: None,
            },
            "ChunkReq" | "chunkreq" => FrameBody::ChunkReq {
                att: EventId::new(src, 1),
                idx: Vec::new(),
            },
            "Have" | "have" => FrameBody::Have {
                att: EventId::new(src, 1),
                have: Vec::new(),
            },
            "Chunk" | "chunk" => FrameBody::Chunk {
                att: EventId::new(src, 1),
                i: 0,
                data: Vec::new(),
                proof: Vec::new(),
            },
            other => return Err(format!("unknown inject_sealed kind `{other}`")),
        };
        let env = self.seal_sym_for_test(room, src, dst, body, false);
        Ok(self.net.lock().inject_relay(env))
    }

    pub fn inject_introduction(
        &self,
        room: &str,
        src: &str,
        dst: &str,
        owner: &str,
        proof_shape: &str,
        ask: bool,
    ) -> Result<u64, String> {
        let owner_ka = if let Some(sp) = self.peers.get(owner)
            && let Some(ref crypto) = sp.host.crypto
            && let Some(pi) = crypto.reader.public_info.get().ok().flatten()
        {
            pi.current_ka
        } else {
            let enc_hex = sym_enc(owner, 0);
            let enc = hex_decode_32(&enc_hex).unwrap_or([0u8; 32]);
            let sig_hex = sym_ka_sig(owner, 0, &enc_hex);
            let sig = hex_decode_32(&sig_hex).unwrap_or([0u8; 32]).to_vec();
            KeyAnnounce {
                owner: owner.to_string(),
                epoch: 0,
                enc,
                sig,
            }
        };

        let make_bare = |hdr: EventHdr| -> BareSignedEvent {
            let sh = SymEventHdr {
                kind: hdr.kind.as_str().to_string(),
                sender: hdr.sender.clone(),
                seq: hdr.seq,
                lam: hdr.lam,
                reply: hdr.reply.as_ref().map(|r| (r.sender.clone(), r.seq)),
                tgt: hdr.tgt.clone(),
                mem_gen: hdr.mem_gen,
                has_att: hdr.att,
                imn: hdr.imn,
                pl: hdr.pl,
                pn: hdr.pn,
                card: hdr.card.as_ref().map(|k| SymKeyAnnounce {
                    owner: k.owner.clone(),
                    epoch: k.epoch,
                    enc: hex_encode(&k.enc),
                    sig: hex_encode(&k.sig),
                }),
                ka: hdr.ka.as_ref().map(|k| SymKeyAnnounce {
                    owner: k.owner.clone(),
                    epoch: k.epoch,
                    enc: hex_encode(&k.enc),
                    sig: hex_encode(&k.sig),
                }),
            };
            let sig_hex = sym_event_sig(room, &sh, &sym_empty_bh());
            let sig = hex_decode_32(&sig_hex).unwrap_or([0u8; 32]).to_vec();
            BareSignedEvent { hdr, sig }
        };

        let make_stranger_chain = || -> Vec<BareSignedEvent> {
            let inv = make_bare(EventHdr {
                kind: EventKind::Invite,
                sender: "STRANGER_ROOT".to_string(),
                seq: 1,
                lam: 1,
                reply: None,
                tgt: Some(owner.to_string()),
                mem_gen: 1,
                att: false,
                imn: 1,
                pl: 0,
                pn: 0,
                card: Some(owner_ka.clone()),
                ka: None,
            });
            let jn = make_bare(EventHdr {
                kind: EventKind::Join,
                sender: owner.to_string(),
                seq: 1,
                lam: 2,
                reply: Some(EventId::new("STRANGER_ROOT", 1)),
                tgt: None,
                mem_gen: 1,
                att: false,
                imn: 0,
                pl: 0,
                pn: 0,
                card: None,
                ka: Some(owner_ka.clone()),
            });
            vec![inv, jn]
        };

        // Try to read owner's real admission proof from owner's delivered log when available
        let real_chain = |owner_id: &str| -> Vec<BareSignedEvent> {
            let Some(sp) = self.peers.get(owner_id) else {
                return Vec::new();
            };
            let Some(mounted) = sp.host.rooms.get(room) else {
                return Vec::new();
            };
            let latest_join = sp
                .host
                .rt
                .family_values(mounted.reader.delivered)
                .into_iter()
                .map(|(_, de)| de.event)
                .filter(|e| e.hdr.sender == owner_id && e.hdr.kind == EventKind::Join)
                .max_by_key(|e| e.hdr.seq);
            match latest_join {
                Some(jn) => {
                    let mut c = jn.proof;
                    c.push(BareSignedEvent {
                        hdr: jn.hdr,
                        sig: jn.sig,
                    });
                    c
                }
                None => Vec::new(),
            }
        };

        let proof = match proof_shape {
            "empty" => Vec::new(),
            "stranger" => make_stranger_chain(),
            "valid" => real_chain(owner),
            "truncated" => {
                let mut c = real_chain(owner);
                if c.is_empty() {
                    c = make_stranger_chain();
                }
                if !c.is_empty() {
                    c.remove(0);
                }
                c
            }
            "reordered" => {
                let mut c = real_chain(owner);
                if c.len() < 2 {
                    c = make_stranger_chain();
                }
                c.reverse();
                c
            }
            other => return Err(format!("unknown inject_introduction proof `{other}`")),
        };

        let intro_sig_hex = sym_intro_sig(&owner_ka.owner, owner_ka.epoch, &hex_encode(&owner_ka.enc), ask);
        let intro_sig = hex_decode_32(&intro_sig_hex).map_or_else(|_| Vec::new(), |b| b.to_vec());
        let payload = SymWirePayload::Introduction {
            ka: owner_ka,
            ask,
            proof,
            sig: intro_sig,
            malformed: false,
        };
        let env = Envelope {
            v: chat_proto::PROTOCOL_VERSION,
            room: room.to_string(),
            src: src.to_string(),
            dst: dst.to_string(),
            class: FrameClass::Rel,
            sealed_body: payload.to_bytes(),
        };
        Ok(self.net.lock().inject_relay(env))
    }

    pub fn inject_event(&self, room: &str, src: &str, dst: &str, kind: EventKind, text: &str) -> Result<u64, String> {
        let seq = self
            .peers
            .get(src)
            .and_then(|sp| sp.host.rooms.get(room))
            .and_then(|m| m.reader.debug.get().ok().flatten())
            .map_or(1, |d| d.next_seq.max(1));
        let hdr = EventHdr {
            kind,
            sender: src.to_string(),
            seq,
            lam: 1,
            reply: None,
            tgt: None,
            mem_gen: if kind == EventKind::Leave { 1 } else { 0 },
            att: false,
            imn: 0,
            pl: 0,
            pn: 0,
            card: None,
            ka: None,
        };
        let (body, bh_hex) = if kind == EventKind::Text {
            let salt_hex = sym_salt(room, src, seq);
            let salt = hex_decode_32(&salt_hex).unwrap_or([0u8; 32]).to_vec();
            let b = EventBody {
                salt,
                text: text.to_string(),
                attachment: None,
            };
            let canon = sym_body_canon(Some(&salt_hex), text, None);
            (Some(b), sym_bh(&canon))
        } else {
            (None, sym_empty_bh())
        };
        let sh = SymEventHdr {
            kind: hdr.kind.as_str().to_string(),
            sender: hdr.sender.clone(),
            seq: hdr.seq,
            lam: hdr.lam,
            reply: None,
            tgt: None,
            mem_gen: hdr.mem_gen,
            has_att: false,
            imn: 0,
            pl: 0,
            pn: 0,
            card: None,
            ka: None,
        };
        let sig_hex = sym_event_sig(room, &sh, &bh_hex);
        let ev = Event {
            hdr,
            body,
            body_hash: hex_decode_32(&bh_hex).unwrap_or([0u8; 32]).to_vec(),
            sig: hex_decode_32(&sig_hex).unwrap_or([0u8; 32]).to_vec(),
            proof: Vec::new(),
            nb: false,
        };
        let frame_body = FrameBody::Events {
            evs: vec![ev],
            more: false,
        };
        let env = self.seal_sym_for_test(room, src, dst, frame_body, true);
        Ok(self.net.lock().inject_relay(env))
    }

    pub fn second_leave(&self, room_id: &str, peer: &str) -> Result<CmdOutcome, String> {
        self.room_debug_cmd(room_id, peer, RoomDebugCmd::SecondLeave)
    }

    pub fn request_away_body(&self, room_id: &str, peer: &str, id: EventId) -> Result<u64, String> {
        match self.room_debug_cmd(room_id, peer, RoomDebugCmd::RequestAwayBody { id })? {
            CmdOutcome::SentCount(n) => Ok(n),
            _ => Ok(0),
        }
    }

    pub fn send_away_body(&self, room_id: &str, holder: &str, to: &str, id: EventId) -> Result<Option<u64>, String> {
        let before = self.net.lock().next_fid;
        let _ = self.room_debug_cmd(room_id, holder, RoomDebugCmd::SendAwayBody { to: to.to_string(), id })?;
        let net = self.net.lock();
        let fid = net.in_flight.keys().rev().find(|&&f| f >= before).copied();
        Ok(fid)
    }

    pub fn serve_away_chunk(
        &self,
        room_id: &str,
        holder: &str,
        to: &str,
        att: EventId,
        i: u32,
    ) -> Result<Option<u64>, String> {
        let before = self.net.lock().next_fid;
        let _ = self.room_debug_cmd(
            room_id,
            holder,
            RoomDebugCmd::ServeAwayChunk {
                to: to.to_string(),
                att,
                i,
            },
        )?;
        let net = self.net.lock();
        let fid = net.in_flight.keys().rev().find(|&&f| f >= before).copied();
        Ok(fid)
    }

    pub fn send_header_only(&self, room_id: &str, holder: &str, to: &str, id: EventId) -> Result<Option<u64>, String> {
        let before = self.net.lock().next_fid;
        let _ = self.room_debug_cmd(room_id, holder, RoomDebugCmd::SendHeaderOnly { to: to.to_string(), id })?;
        let net = self.net.lock();
        let fid = net.in_flight.keys().rev().find(|&&f| f >= before).copied();
        Ok(fid)
    }

    pub fn send_attachment_bad(
        &self,
        room_id: &str,
        peer: &str,
        req: SendAttachmentArgs,
    ) -> Result<CmdOutcome, String> {
        self.room_debug_cmd(
            room_id,
            peer,
            RoomDebugCmd::SendAttachmentBad {
                text: req.text,
                reply: req.reply,
                data: req.data,
                chunk_size: req.chunk_size,
                name: req.name,
                mime: req.mime,
            },
        )
    }

    pub fn audit_away(&self, room_id: &str, peer: &str) -> Result<AwayAuditResult, String> {
        let ps = self.peer_snap(room_id, peer)?;
        Ok(AwayAuditResult {
            away_body_ids: ps.debug.away_body_ids,
            stored_bodies: ps.debug.stored_bodies,
            display: ps.debug.display,
        })
    }

    pub fn run_crypto_kats(&self, peer: &str) -> Result<(bool, Vec<KatCheckResult>), String> {
        match self.crypto_cmd(peer, CryptoCmd::RunKats)? {
            CryptoCmdOutcome::KatReport { all_passed, checks } => Ok((all_passed, checks)),
            other => Err(format!("unexpected RunKats outcome: {other:?}")),
        }
    }

    pub fn run_crypto_microbench(&self, peer: &str, iters: u32) -> Result<CryptoMicrobenchResult, String> {
        match self.crypto_cmd(peer, CryptoCmd::Microbench { iters })? {
            CryptoCmdOutcome::Microbench(r) => Ok(r),
            other => Err(format!("unexpected Microbench outcome: {other:?}")),
        }
    }

    /// Runs `RoomCmd::Pull` across all rooms (opening order) and peers (`init` order).
    pub fn pull_all(&self) -> Result<(), String> {
        if !self.cfg.extended_features {
            return Ok(());
        }
        for room_id in &self.room_order {
            let Some(meta) = self.rooms.get(room_id) else {
                continue;
            };
            for peer in &meta.peers {
                if self.net.lock().is_connected(room_id, peer) {
                    let _ = self.room_cmd(room_id, peer, RoomCmd::Pull)?;
                }
            }
        }
        Ok(())
    }

    fn drain_all_in_flight(&self) -> Result<(), String> {
        let mut guard: usize = 0;
        while guard < 10_000 {
            let next_fid = self.net.lock().in_flight.keys().next().copied();
            let Some(fid) = next_fid else {
                break;
            };
            let _ = self.net_deliver(fid, false)?;
            if self.cfg.extended_features {
                self.pull_all()?;
            }
            guard = guard.saturating_add(1);
        }
        Ok(())
    }

    pub fn settle(&self, rounds: usize) -> Result<(), String> {
        self.drain_all_in_flight()?;
        for _ in 0..rounds {
            if self.cfg.encrypted_mode {
                let dt = self.cfg.adv_min_ms.max(self.cfg.intro_min_ms).saturating_add(10);
                self.advance_mono(None, dt)?;
            }
            for room_id in &self.room_order {
                let Some(meta) = self.rooms.get(room_id) else {
                    continue;
                };
                for peer in &meta.peers {
                    if !self.net.lock().is_connected(room_id, peer) {
                        continue;
                    }
                    // Only connected peers that are `J` in their own roster initiate settle
                    // catch-up adverts to every other connected peer.
                    let is_joined = self
                        .peers
                        .get(peer)
                        .and_then(|sp| sp.host.rooms.get(room_id))
                        .and_then(|m| m.reader.roster.get().ok().flatten())
                        .and_then(|r| r.statuses.get(peer).copied())
                        == Some(PeerStatus::J);
                    if !is_joined {
                        continue;
                    }
                    for target in &meta.peers {
                        if target != peer && self.net.lock().is_connected(room_id, target) {
                            let _ = self.room_cmd(room_id, peer, RoomCmd::Catchup { target: target.clone() })?;
                            self.drain_all_in_flight()?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    // Snapshot (read-only; does not read the clock)

    fn peer_snap(&self, room_id: &str, peer_id: &str) -> Result<PeerSnap, String> {
        let sp = self
            .peers
            .get(peer_id)
            .ok_or_else(|| format!("unknown peer `{peer_id}`"))?;
        let mounted = sp
            .host
            .rooms
            .get(room_id)
            .ok_or_else(|| format!("peer `{peer_id}` missing room `{room_id}`"))?;

        let connected = self.net.lock().is_connected(room_id, peer_id);
        let roster = mounted
            .reader
            .roster
            .get()
            .ok()
            .flatten()
            .map(|r| r.statuses)
            .unwrap_or_default();
        let pending_invites = mounted
            .reader
            .invitations_for_me
            .get()
            .ok()
            .flatten()
            .map(|inv| inv.pending)
            .unwrap_or_default();
        let unread = mounted.reader.unread.get().ok().flatten().map(|u| u.count).unwrap_or(0);
        let pres_view = mounted.reader.presence.get().ok().flatten().unwrap_or_default();
        let att_view = mounted.reader.att.get().ok().flatten().unwrap_or_default();
        let mut debug = mounted.reader.debug.get().ok().flatten().unwrap_or_default();

        // Show presence/typing only when `last_read_ms` matches the current clock reading.
        let cur_reading_ms = if self.cfg.granted_clock_wall {
            sp.host.rt.wall_now_ms()
        } else {
            i64::try_from(sp.host.rt.monotonic_now_ns() / 1_000_000).unwrap_or(i64::MAX)
        };
        let (present, typing) = if pres_view.last_read_ms == cur_reading_ms {
            (pres_view.present, pres_view.typing)
        } else {
            (BTreeMap::new(), Vec::new())
        };

        // Merge live AttachmentView statuses onto immutable ShownEntry items
        let shown_pairs: Vec<(chat_proto::ShownKey, ShownEntry)> = sp
            .host
            .rt
            .family_values(mounted.reader.shown)
            .into_iter()
            .map(|(sk, mut entry)| {
                if let Some(live_att) = att_view.statuses.get(&entry.id) {
                    entry.att = Some(live_att.clone());
                }
                (sk, entry)
            })
            .collect();

        let delivered_family_count = sp.host.rt.family_len(mounted.reader.delivered);
        if self.cfg.encrypted_mode
            && debug.stored_bodies.is_empty()
            && debug.display.is_empty()
            && (delivered_family_count > 0 || !debug.held_header_only.is_empty())
        {
            let delivered_pairs = sp.host.rt.family_values(mounted.reader.delivered);
            let (stored_bodies, display) =
                chat_proto::derive_debug_display_views(&delivered_pairs, &shown_pairs, &debug.held_header_only);
            debug.stored_bodies = stored_bodies;
            debug.display = display;
        }

        let shown: Vec<ShownEntry> = shown_pairs.into_iter().map(|(_, entry)| entry).collect();

        let charged_bytes = sp.host.charged_bytes(room_id);
        let storage = mounted.store.accounting();

        let crypto = if let Some(ref c) = sp.host.crypto {
            let cd = c.reader.debug.get().ok().flatten().unwrap_or_default();
            let cp = c.reader.public_info.get().ok().flatten().unwrap_or_default();
            let (verify_window_start, verify_units_used) = cd.verify.get(room_id).copied().unwrap_or((0, 0));
            Some(PeerCryptoSnap {
                enc_epoch: cd.enc_epoch,
                known_peers: cd.kn.get(room_id).cloned().unwrap_or_default(),
                adv_seen: cd.adv_seen.get(room_id).cloned().unwrap_or_default(),
                adv_answered: cd.adv_answered.get(room_id).cloned().unwrap_or_default(),
                counters: cd.counters.get(room_id).copied().unwrap_or_default(),
                key_equivocations: cp.key_equivocations.get(room_id).copied().unwrap_or(0),
                key_equivocation_peers: cp.key_equivocation_peers.get(room_id).cloned().unwrap_or_default(),
                intro_last: cd.intro_last.get(room_id).copied().unwrap_or(-1_000_000),
                verify_window_start,
                verify_units_used,
                sealed_count: cd.sealed_count.get(room_id).copied().unwrap_or(0),
            })
        } else {
            None
        };

        Ok(PeerSnap {
            connected,
            shown,
            roster,
            pending_invites,
            unread,
            present,
            typing,
            bad_chunks: att_view.bad_chunks,
            unsolicited: att_view.unsolicited,
            bad_reqs: att_view.bad_reqs,
            charged_bytes,
            storage,
            debug,
            delivered_family_count,
            crypto,
        })
    }

    pub fn snap(&self) -> Result<ClusterSnap, String> {
        let mut main_peers = BTreeMap::new();
        let mut other_rooms = BTreeMap::new();

        for room_id in &self.room_order {
            let Some(meta) = self.rooms.get(room_id) else {
                continue;
            };
            let mut rpeers = BTreeMap::new();
            for p in &meta.peers {
                rpeers.insert(p.clone(), self.peer_snap(room_id, p)?);
            }
            if self.room_order.first().map(String::as_str) == Some(room_id.as_str()) {
                main_peers = rpeers;
            } else {
                other_rooms.insert(room_id.clone(), RoomSnap { peers: rpeers });
            }
        }

        let (wire_log, links) = {
            let mut net = self.net.lock();
            let drained = std::mem::take(&mut net.wire_log);
            let links = net.links_snapshot();
            (drained, links)
        };
        let peer_enc_epochs = self.peer_enc_epochs();

        Ok(ClusterSnap {
            peers: main_peers,
            rooms: other_rooms,
            wire_log,
            links,
            peer_enc_epochs,
        })
    }

    /// Basic invariant check ensuring no peer latched `store_corrupt`.
    pub fn check_all_invariants(&self) -> Vec<String> {
        let mut errs = Vec::new();
        let Ok(snap) = self.snap() else {
            return vec!["snap failed".into()];
        };
        for (p, ps) in &snap.peers {
            if let Some(ref c) = ps.debug.store_corrupt {
                errs.push(format!("peer {p} latched store_corrupt: {c}"));
            }
        }
        errs
    }

    pub fn shutdown(self) {
        let _ = self.base_seed;
        for (_, p) in self.peers {
            p.host.shutdown();
        }
    }
}

fn mutate_chunk_fields(mode: &str, i: &mut u32, data: &mut Vec<u8>, proof: &mut Vec<[u8; 32]>) -> Result<(), String> {
    match mode {
        "flip" => {
            if let Some(first) = data.first_mut() {
                *first ^= 0x01;
            }
        }
        "truncate" => {
            let _ = data.pop();
        }
        "extend" => {
            data.push(0x00);
        }
        "index" => {
            *i = i.saturating_add(1);
        }
        "past_end" => {
            *i = 1_000_000;
        }
        "proof" => {
            if let Some(first_hash) = proof.first_mut() {
                if let Some(first_byte) = first_hash.first_mut() {
                    *first_byte ^= 0x01;
                }
            } else {
                proof.push([0u8; 32]);
            }
        }
        other => return Err(format!("unknown bad_chunk mode `{other}`")),
    }
    Ok(())
}
