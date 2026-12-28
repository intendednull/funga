//! `chat-proto` — shared wire, state, message, network, file-I/O, BLAKE3 Merkle tree, and
//! diagnostic types for the encrypted group chat, compiled identically on native targets and
//! `wasm32-unknown-unknown`.
//!
//! No UI dependencies, no Wasmtime, no `serde`.

pub mod blake3;
pub mod crypto;
#[cfg(feature = "symbolic-wire")]
pub mod sym_wire;

pub use crypto::{
    BareSignedEvent, CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM, CRYPTO_MUTANT_ACCEPT_OLD_KEY,
    CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT, CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE, CRYPTO_MUTANT_ADMIT_STRANGER_EVENT,
    CRYPTO_MUTANT_EXTRA_INTRO_FLOOD, CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA, CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY,
    CRYPTO_MUTANT_NONE, CRYPTO_MUTANT_SEND_AWAY_BODY, CRYPTO_MUTANT_STORE_AWAY_BODY,
    CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION, CryptoBridgeResp, CryptoCmd, CryptoCmdOutcome, CryptoConfig,
    CryptoDebugState, CryptoMicrobenchResult, CryptoPlainIn, CryptoPublicInfo, CryptoRoomBridge,
    CryptoRoomCheckBulkCap, CryptoRoomCheckRelCap, CryptoRoomSend, DEFAULT_ADV_MIN_MS, DEFAULT_INTRO_MIN_MS,
    DEFAULT_KEY_ANNOUNCE_PERIOD_MS, DEFAULT_PROOF_MAX, DEFAULT_VERIFY_MAX, DisplayRow, EventCryptoCheck,
    HeldHeaderOnlyRow, KatCheckResult, KeyAnnounce, RefusalCounter, RefusalCounters, ShownContentState,
    ShownDisplayState, ShownParentState, WireCheckBulkCap, WireCheckRelCap, WireRecvRaw, WireSendRaw,
};

use funga_stroma::{Codec, DecodeError, Event, Key, Message, Queue, State};
use std::collections::BTreeMap;

/// Current wire protocol version (1).
pub const PROTOCOL_VERSION: u16 = 1;

/// Default maximum events carried in one `FrameBody::Events` frame.
pub const MAX_EVENTS_PER_FRAME: usize = 32;

/// Maximum UTF-8 byte length of a text message body.
pub const MAX_TEXT_BYTES: usize = 65_536;

/// Soft byte bound on the volatile out-of-order `held` buffer; when exceeded, events with the
/// largest sequence gaps are dropped and refetched by catch-up.
pub const MAX_HELD_BYTES: usize = 512 * 1024;

// Default room limits, TTLs, queue capacities, and attachment bounds.
pub const DEFAULT_W: u32 = 8;
pub const DEFAULT_CHUNK_MAX: u64 = 65_536;
pub const DEFAULT_CHUNK_MIN: u64 = 4_096;
pub const DEFAULT_N_MAX: u64 = 65_536;
pub const DEFAULT_ATT_LIMIT: u64 = 268_435_456; // 256 MiB
pub const DEFAULT_ROOM_QUOTA: u64 = 1_073_741_824; // 1 GiB
pub const DEFAULT_PRESENCE_TTL_MS: i64 = 45_000;
pub const DEFAULT_TYPING_TTL_MS: i64 = 5_000;
pub const DEFAULT_SWEEP_MS: u64 = 1_000;
pub const DEFAULT_REQ_TIMEOUT_MS: i64 = 20_000;
pub const DEFAULT_REQ_TIMEOUT_MAX_MS: i64 = 160_000;
pub const DEFAULT_QR: usize = 64;
pub const DEFAULT_QD: usize = 16;
pub const DEFAULT_QB: usize = 32;
pub const DEFAULT_CHARGE_CONST: u64 = 65_536;
pub const DEFAULT_LOG_ENTRY_MAX: usize = 4_096;
/// Largest wire frame payload accepted by the protocol (`4 MiB`: covers a full `Events` frame of
/// `MAX_EVENTS_PER_FRAME` x `MAX_TEXT_BYTES` plus headers, proofs, and HPKE/CBOR overhead).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Largest chunk, file-slice, or crypto-bridge message (`DEFAULT_CHUNK_MAX` + 64 KiB headroom for
/// Merkle proofs, AEAD tags, headers, and metadata).
pub const MAX_CHUNK_MSG_BYTES: usize = (DEFAULT_CHUNK_MAX as usize) + 64 * 1024;
/// Explicit queue limits for frame-carrying native slots (`DEFAULT_QR` places x `MAX_FRAME_BYTES`).
pub const FRAME_QUEUE: Queue = Queue {
    places: DEFAULT_QR,
    bytes: DEFAULT_QR * MAX_FRAME_BYTES,
};
/// Explicit queue limits for chunk/file-slice native slots (`DEFAULT_QB` places x `MAX_CHUNK_MSG_BYTES`).
pub const CHUNK_QUEUE: Queue = Queue {
    places: DEFAULT_QB,
    bytes: DEFAULT_QB * MAX_CHUNK_MSG_BYTES,
};
/// Per-instance cap on concurrently open file saves and reads.
pub const MAX_OPEN_SAVES_PER_ROOM: usize = 4;
pub const MAX_OPEN_READS_PER_ROOM: usize = 8;

/// Fault codes that tests switch on by configuration to check room invariants (0 = none).
pub const MUTANT_NONE: u8 = 0;
pub const MUTANT_DOUBLE_PROBE: u8 = 1;
pub const MUTANT_STORE_UNVERIFIED: u8 = 2;
pub const MUTANT_PRES_TO_LEFT: u8 = 3;
pub const MUTANT_UNREAD_OWN: u8 = 4;
pub const MUTANT_PENDING_STALE: u8 = 5;
pub const MUTANT_REWRITE_LOG: u8 = 6;

/// Stable unique peer identifier (32-byte Ed25519 public key when encrypted), ordered bytewise.
pub type PeerId = String;

/// Room identifier (BLAKE3 hash over a random 32-byte nonce and the sorted founder key announcements when encrypted).
pub type RoomId = String;

/// Loader-assigned room module instance name for a `RoomId` (`room-<room_id>`).
pub fn room_instance_name(room_id: &str) -> String {
    format!("room-{room_id}")
}

// Core identifiers and keys

/// Unique event identity `(sender, seq)`, ordered ascending (oldest first per sender).
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
pub struct EventId {
    pub sender: PeerId,
    pub seq: u64,
}

impl EventId {
    pub fn new(sender: impl Into<PeerId>, seq: u64) -> Self {
        Self {
            sender: sender.into(),
            seq,
        }
    }
}

/// Total-order display key for shown messages: `(lam, sender bytewise, seq)`.
/// Used directly as the ordered key of the `Shown@1` family.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
pub struct ShownKey {
    pub lam: u64,
    pub sender: PeerId,
    pub seq: u64,
}

impl ShownKey {
    pub fn new(lam: u64, sender: impl Into<PeerId>, seq: u64) -> Self {
        Self {
            lam,
            sender: sender.into(),
            seq,
        }
    }
}

// Wire types

/// Frame delivery class read by the relay for queueing and drop policy (`rel` > `disp` > `bulk`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Codec)]
pub enum FrameClass {
    #[default]
    Rel,
    Bulk,
    Disp,
}

impl FrameClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            FrameClass::Rel => "rel",
            FrameClass::Bulk => "bulk",
            FrameClass::Disp => "disp",
        }
    }
}

/// Kind of a sequenced room event.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Codec)]
pub enum EventKind {
    #[default]
    Text,
    Invite,
    Join,
    Leave,
}

impl EventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            EventKind::Text => "text",
            EventKind::Invite => "invite",
            EventKind::Join => "join",
            EventKind::Leave => "leave",
        }
    }
}

/// Derived membership status of a peer, computed solely from delivered events:
/// `J` joined, `P` pending invitation for current membership number, `L` left, `N` never invited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Codec)]
pub enum PeerStatus {
    J,
    P,
    L,
    #[default]
    N,
}

impl PeerStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            PeerStatus::J => "J",
            PeerStatus::P => "P",
            PeerStatus::L => "L",
            PeerStatus::N => "N",
        }
    }
}

/// Attachment descriptor carried inside a text event body.
/// Sizes, chunk counts, and `root` are over stored bytes (sealed bytes when encryption is enabled).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct AttachmentDesc {
    pub root: [u8; 32],
    pub size: u64,
    pub n_chunks: u64,
    pub chunk_size: u64,
    pub name: String,
    pub mime: String,
    /// Per-attachment 32-byte AEAD key (hex-encoded) when encryption is enabled; empty otherwise.
    pub key_ref: String,
}

impl AttachmentDesc {
    /// Checks `size >= 1`, `1 <= chunk_size <= chunk_max`, and `n_chunks == ceil(size / chunk_size)`.
    pub fn is_well_formed(&self, chunk_max: u64) -> bool {
        if self.size < 1 || self.chunk_size < 1 || self.chunk_size > chunk_max {
            return false;
        }
        self.n_chunks == self.size.div_ceil(self.chunk_size)
    }

    /// Well-formedness check for sealed attachments: each stored chunk includes a 16-byte AEAD
    /// tag plus at least 1 plaintext byte, so `size >= 17`, `chunk_size >= 17`, and the last
    /// chunk's stored length `size - (n_chunks - 1) * chunk_size >= 17`.
    pub fn is_well_formed_sealed(&self, chunk_max: u64) -> bool {
        if self.size < 17 || self.chunk_size < 17 || self.chunk_size > chunk_max {
            return false;
        }
        if self.n_chunks < 1 || self.n_chunks != self.size.div_ceil(self.chunk_size) {
            return false;
        }
        let prefix_bytes = self.n_chunks.saturating_sub(1).saturating_mul(self.chunk_size);
        let last_len = self.size.saturating_sub(prefix_bytes);
        last_len >= 17
    }
}

/// Signed, ordered event header.
/// - `mem_gen`: wire `gen` field (named `mem_gen` because `gen` is reserved in Rust 2024); target
///   membership number on `invite`, ended membership number on `leave`, 0 otherwise.
/// - `imn`: inviter's own membership number on `invite` (0 otherwise).
/// - `pl`, `pn`: Lamport time and sequence number of the joiner's previous leave on a rejoin
///   (`mem_gen >= 2`); both 0 on a first join or other kinds.
/// - `card`: invitee's `KeyAnnounce` on `invite`.
/// - `ka`: joiner's `KeyAnnounce` on `join`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct EventHdr {
    pub kind: EventKind,
    pub sender: PeerId,
    pub seq: u64,
    pub lam: u64,
    pub reply: Option<EventId>,
    pub tgt: Option<PeerId>,
    pub mem_gen: u64,
    pub att: bool,
    pub imn: u64,
    pub pl: u64,
    pub pn: u64,
    pub card: Option<KeyAnnounce>,
    pub ka: Option<KeyAnnounce>,
}

/// Event body read only by the user interface; ordering and membership read only `EventHdr`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct EventBody {
    /// Random 32-byte salt on encrypted text events so identical short texts produce distinct body hashes.
    pub salt: Vec<u8>,
    pub text: String,
    pub attachment: Option<AttachmentDesc>,
}

/// Room event with optional body (absent for header-only events), body hash, signature, and proof.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct Event {
    pub hdr: EventHdr,
    pub body: Option<EventBody>,
    pub body_hash: Vec<u8>,
    pub sig: Vec<u8>,
    /// Founder-rooted membership proof chain stored alongside `invite` and `join` events.
    pub proof: Vec<BareSignedEvent>,
    /// Explicit wire flag indicating a header-only (bodiless) text event.
    pub nb: bool,
}

impl Event {
    pub fn id(&self) -> EventId {
        EventId {
            sender: self.hdr.sender.clone(),
            seq: self.hdr.seq,
        }
    }

    pub fn shown_key(&self) -> ShownKey {
        ShownKey {
            lam: self.hdr.lam,
            sender: self.hdr.sender.clone(),
            seq: self.hdr.seq,
        }
    }

    pub fn body_text(&self) -> Option<&str> {
        self.body.as_ref().map(|b| b.text.as_str())
    }

    pub fn attachment_desc(&self) -> Option<&AttachmentDesc> {
        if !self.hdr.att {
            return None;
        }
        self.body.as_ref()?.attachment.as_ref()
    }

    pub fn approx_bytes(&self) -> usize {
        let body_len = self.body.as_ref().map_or(0, |b| {
            b.text.len().saturating_add(b.attachment.as_ref().map_or(0, |a| {
                a.name
                    .len()
                    .saturating_add(a.mime.len())
                    .saturating_add(a.key_ref.len())
                    .saturating_add(64)
            }))
        });
        self.hdr
            .sender
            .len()
            .saturating_add(body_len)
            .saturating_add(self.body_hash.len())
            .saturating_add(self.sig.len())
            .saturating_add(96)
    }
}

/// Disposable presence state (`online`, `away`, or `offline`); never persisted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum PresenceState {
    #[default]
    Online,
    Away,
    Offline,
}

impl PresenceState {
    pub const fn as_str(self) -> &'static str {
        match self {
            PresenceState::Online => "online",
            PresenceState::Away => "away",
            PresenceState::Offline => "offline",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "online" => Some(PresenceState::Online),
            "away" => Some(PresenceState::Away),
            "offline" => Some(PresenceState::Offline),
            _ => None,
        }
    }
}

/// Typing payload inside a `Presence` frame; `mark` is the sender's `next_seq` when typing began.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub struct TypingInfo {
    pub on: bool,
    pub mark: u64,
}

/// Frame body carried inside `Envelope::sealed_body` (sealed when encryption is enabled).
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum FrameBody {
    Events {
        evs: Vec<Event>,
        more: bool,
    },
    Advert {
        vc: BTreeMap<PeerId, u64>,
        back: bool,
        /// Durable per-start incarnation counter shared with presence (0 when unencrypted).
        inc: u64,
        /// Volatile per-start monotonic advert counter including back-adverts (0 when unencrypted).
        ctr: u64,
        /// Ids of header-only text events the sender is entitled to receive bodies for.
        need_body: Vec<EventId>,
    },
    /// Disposable presence/typing frame (`FrameClass::Disp`, never consumes `seq` or alters the log).
    Presence {
        inc: u64,
        ctr: u64,
        state: PresenceState,
        typing: Option<TypingInfo>,
    },
    /// Attachment chunk request (receiver credit, at most `W` distinct indices) or empty probe (`FrameClass::Rel`).
    ChunkReq {
        att: EventId,
        idx: Vec<u32>,
    },
    /// Holder bitmap of verified chunks answered to an empty `ChunkReq` probe (`FrameClass::Rel`).
    Have {
        att: EventId,
        have: Vec<u32>,
    },
    /// Attachment chunk payload and Merkle proof (`FrameClass::Bulk`).
    Chunk {
        att: EventId,
        i: u32,
        data: Vec<u8>,
        proof: Vec<[u8; 32]>,
    },
}

impl FrameBody {
    pub const fn frame_class(&self) -> FrameClass {
        match self {
            FrameBody::Events { .. }
            | FrameBody::Advert { .. }
            | FrameBody::ChunkReq { .. }
            | FrameBody::Have { .. } => FrameClass::Rel,
            FrameBody::Chunk { .. } => FrameClass::Bulk,
            FrameBody::Presence { .. } => FrameClass::Disp,
        }
    }

    pub const fn kind_name(&self) -> &'static str {
        match self {
            FrameBody::Events { .. } => "Events",
            FrameBody::Advert { .. } => "Advert",
            FrameBody::Presence { .. } => "Presence",
            FrameBody::ChunkReq { .. } => "ChunkReq",
            FrameBody::Have { .. } => "Have",
            FrameBody::Chunk { .. } => "Chunk",
        }
    }
}

/// Outer frame envelope read by the stateless relay; bound as AEAD associated data when sealed.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct Envelope {
    pub v: u16,
    pub room: RoomId,
    pub dst: PeerId,
    pub src: PeerId,
    pub class: FrameClass,
    pub sealed_body: Vec<u8>,
}

impl Envelope {
    pub fn pack(room: impl Into<RoomId>, src: impl Into<PeerId>, dst: impl Into<PeerId>, body: &FrameBody) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            room: room.into(),
            dst: dst.into(),
            src: src.into(),
            class: body.frame_class(),
            sealed_body: body.to_bytes(),
        }
    }

    pub fn unpack_body(&self) -> Result<FrameBody, DecodeError> {
        FrameBody::from_bytes(&self.sealed_body)
    }
}

// Granted network provider (per-instance keyed)

/// Result of handing an outbound frame to the granted network provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum NetSendOutcome {
    /// Frame was accepted into the link queue (or handed to the wire).
    #[default]
    Accepted,
    /// Either source or destination was disconnected; frame was not created.
    Disconnected,
    /// The frame's class queue was at capacity (`rel` or `bulk`); frame was refused and not created.
    RefusedQueueFull,
}

/// Outbound frame request to the granted network provider (`net/SendFrame@1`, keyed by instance name).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "net/SendFrame@1", key = String, reply = NetSendOutcome, queue = FRAME_QUEUE)]
pub struct NetSendFrame {
    pub v: u16,
    pub room: RoomId,
    pub src: PeerId,
    pub dst: PeerId,
    pub class: FrameClass,
    pub sealed_body: Vec<u8>,
}

impl NetSendFrame {
    pub fn from_envelope(env: Envelope) -> Self {
        Self {
            v: env.v,
            room: env.room,
            src: env.src,
            dst: env.dst,
            class: env.class,
            sealed_body: env.sealed_body,
        }
    }

    pub fn into_envelope(self) -> Envelope {
        Envelope {
            v: self.v,
            room: self.room,
            dst: self.dst,
            src: self.src,
            class: self.class,
            sealed_body: self.sealed_body,
        }
    }
}

/// Pre-check whether every connected destination in `targets` has room in its `rel` queue
/// (`net/CheckRelCap@1`, keyed by instance name), so a user request hitting a full `rel` queue
/// is refused before recording or persisting.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "net/CheckRelCap@1", key = String, reply = bool)]
pub struct NetCheckRelCap {
    pub targets: Vec<PeerId>,
}

/// Pre-check whether the link to `target` has room in its `bulk` queue before reading a chunk
/// from storage (`net/CheckBulkCap@1`, keyed by instance name). When both peers are connected
/// and the link's `bulk` queue is full, the provider counts the refusal and returns `false` so
/// the stateless holder performs no storage reads.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "net/CheckBulkCap@1", key = String, reply = bool)]
pub struct NetCheckBulkCap {
    pub target: PeerId,
}

/// Inbound frame event from the granted network provider (`net/RecvFrame@1`, keyed by instance name).
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "net/RecvFrame@1", key = String)]
pub struct NetRecvFrame {
    pub v: u16,
    pub room: RoomId,
    pub src: PeerId,
    pub dst: PeerId,
    pub class: FrameClass,
    pub sealed_body: Vec<u8>,
}

impl NetRecvFrame {
    pub fn from_envelope(env: Envelope) -> Self {
        Self {
            v: env.v,
            room: env.room,
            src: env.src,
            dst: env.dst,
            class: env.class,
            sealed_body: env.sealed_body,
        }
    }

    pub fn into_envelope(self) -> Envelope {
        Envelope {
            v: self.v,
            room: self.room,
            dst: self.dst,
            src: self.src,
            class: self.class,
            sealed_body: self.sealed_body,
        }
    }
}

/// Relay connection status published by the granted network provider (`net/LinkState@1`, keyed by instance name).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "net/LinkState@1", key = String)]
pub struct NetLinkState {
    pub connected: bool,
    pub epoch: u64,
}

/// Per-room network transport counters, per-`FrameClass` traffic/drops, and queue depths
/// (`net/Stats@1`, keyed by room instance name matching `net/LinkState@1`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "net/Stats@1", key = String)]
pub struct NetStats {
    pub sent_frames: u64,
    pub recv_frames: u64,
    pub sent_bytes: u64,
    pub recv_bytes: u64,
    pub rel_sent: u64,
    pub disp_sent: u64,
    pub bulk_sent: u64,
    pub rel_recv: u64,
    pub disp_recv: u64,
    pub bulk_recv: u64,
    pub rel_dropped: u64,
    pub disp_dropped: u64,
    pub bulk_dropped: u64,
    pub dropped_offline: u64,
    pub rel_queue_len: u64,
    pub disp_queue_len: u64,
    pub bulk_queue_len: u64,
    pub rel_queue_cap: u64,
    pub disp_queue_cap: u64,
    pub bulk_queue_cap: u64,
    pub connects: u64,
    pub disconnects: u64,
}

// Granted file choose / save provider (per-instance keyed, opaque handles)

/// Opaque metadata for a user-chosen file handle bound strictly to one room instance
/// (guest never sees a filesystem path or sequential numeric id).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct PickedFileMeta {
    pub handle: String,
    pub name: String,
    pub mime: String,
    pub size: u64,
}

/// Redeem a host-minted, single-use, instance-bound file pick token (`fileio/Choose@2`, keyed by instance name).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/Choose@2", key = String, reply = Result<Option<PickedFileMeta>, String>)]
pub struct FileChooseReq {
    pub token: String,
}

/// Read a bounded slice (`len <= CHUNK_MAX`) from an opaque caller-bound file handle (`fileio/ReadSlice@2`, keyed by instance name).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/ReadSlice@2", key = String, reply = Result<Vec<u8>, String>)]
pub struct FileReadSliceReq {
    pub handle: String,
    pub offset: u64,
    pub len: u32,
}

/// Release an opaque caller-bound file handle (`fileio/Close@2`, keyed by instance name).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/Close@2", key = String, reply = ())]
pub struct FileCloseReq {
    pub handle: String,
}

/// Redeem a host-minted, single-use, instance-bound save token and open a staged save handle
/// (`fileio/SaveOpen@2`, keyed by instance name). Writes go to a temporary/staged target until
/// `SaveFinish` commits; `SaveAbort` discards all staged bytes with zero partial file left behind.
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/SaveOpen@2", key = String, reply = Result<String, String>)]
pub struct FileSaveOpenReq {
    pub token: String,
    pub name: String,
    pub mime: String,
    pub total_size: u64,
}

/// Write a bounded verified chunk (`data.len() <= CHUNK_MAX`) to an opaque caller-bound save handle (`fileio/SaveWrite@2`, keyed by instance name).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/SaveWrite@2", key = String, reply = Result<(), String>, queue = CHUNK_QUEUE)]
pub struct FileSaveWriteReq {
    pub handle: String,
    pub offset: u64,
    pub data: Vec<u8>,
}

/// Verified receipt returned when a granted file save commits cleanly.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct SaveReceipt {
    pub bytes_written: u64,
    pub sha256_hex: String,
}

/// Commit and close an opaque caller-bound save handle (`fileio/SaveFinish@2`, keyed by instance name).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/SaveFinish@2", key = String, reply = Result<SaveReceipt, String>)]
pub struct FileSaveFinishReq {
    pub handle: String,
}

/// Abort and clean up an opaque caller-bound save handle (`fileio/SaveAbort@2`, keyed by instance name),
/// ensuring zero truncated/partial files or leaked descriptors remain on error.
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "fileio/SaveAbort@2", key = String, reply = Result<(), String>)]
pub struct FileSaveAbortReq {
    pub handle: String,
}

// Host-provided room config (per-instance keyed)

/// Room instance configuration published by the host runtime (`hostcfg/RoomConfig@1`, keyed by instance name).
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "hostcfg/RoomConfig@1", key = String)]
pub struct RoomConfig {
    pub room_id: RoomId,
    pub peer_id: PeerId,
    pub genesis: Vec<PeerId>,
    /// Initial room peers in deterministic order.
    pub peers: Vec<PeerId>,
    pub is_restart: bool,
    /// Periodic anti-entropy interval in milliseconds (`0` disables timer).
    pub anti_entropy_ms: u64,
    /// Periodic clock sweep interval in milliseconds (`0` disables timer).
    pub sweep_ms: u64,
    /// Periodic presence heartbeat interval in milliseconds (`0` disables timer).
    pub presence_heartbeat_ms: u64,
    /// Receiver outstanding chunk credit window `W` (default `8`).
    pub w: u32,
    /// Maximum chunk payload size `CHUNK_MAX` (default `65536`).
    pub chunk_max: u64,
    /// Minimum chunk payload size `CHUNK_MIN` for multi-chunk attachments (default `4096`).
    pub chunk_min: u64,
    /// Maximum number of chunks `N_MAX` in one attachment (default `65536`).
    pub n_max: u64,
    /// Per-attachment byte limit `ATT_LIMIT` (default `256 MiB`).
    pub att_limit: u64,
    /// Per-room attachment byte quota `ROOM_QUOTA` (default `1 GiB`).
    pub room_quota: u64,
    /// Presence TTL in ms (`PRESENCE_TTL`, default `45000`).
    pub presence_ttl_ms: i64,
    /// Typing TTL in ms (`TYPING_TTL`, default `5000`).
    pub typing_ttl_ms: i64,
    /// Base chunk request timeout in ms (default `20000`).
    pub req_timeout_ms: i64,
    /// Maximum exponential-backoff chunk request timeout in ms (default `160000`).
    pub req_timeout_max_ms: i64,
    /// Max events per `Events` catch-up frame (`0` = single frame, `32` = paginated).
    pub max_events_per_frame: u32,
    /// Enables presence, typing, attachments, and unread tracking; when `false`, only core
    /// messaging and membership run.
    pub extended_features: bool,
    /// When `true` (live clients), attachment pulls run automatically after events, chunks,
    /// `Have`, reconnect, and sweeps. When `false` (stepped test driver), pulls run only on
    /// explicit `RoomCmd::Pull`.
    pub auto_pull: bool,
    /// When `true`, corrupt storage calls `funga_stroma::halt_failed(...)` in addition to latching `store_corrupt`.
    pub halt_on_corrupt: bool,
    /// When `true`, presence and request timeouts read the host wall clock
    /// (`funga_stroma::try_wall_now_ms`) instead of the monotonic clock (`funga_stroma::try_now_ns`)
    /// so fail-closed backward clock-jump tests can step the wall clock directly.
    pub use_wall_clock: bool,
    /// Test-only room fault code (`MUTANT_NONE` in normal operation).
    pub mutant_code: u8,
    /// Enables end-to-end encryption, signatures, membership proofs, and away-period stripping via `"crypto"`.
    pub encrypted_mode: bool,
    /// Minimum interval between answered adverts per peer in ms (default `1000`).
    pub adv_min_ms: i64,
    /// Global minimum interval between sent `Introduction` frames in ms (default `1000`).
    pub intro_min_ms: i64,
    /// Global `Introduction` verification budget per 1000 ms window (default `1024`).
    pub verify_max: u64,
    /// Maximum membership proof chain length (default `256`).
    pub proof_max: u32,
    /// Test-only crypto/encryption fault code (`CRYPTO_MUTANT_NONE` in normal operation).
    pub crypto_mutant_code: u8,
}

impl Default for RoomConfig {
    fn default() -> Self {
        Self {
            room_id: String::new(),
            peer_id: String::new(),
            genesis: Vec::new(),
            peers: Vec::new(),
            is_restart: false,
            anti_entropy_ms: 0,
            sweep_ms: 0,
            presence_heartbeat_ms: 0,
            w: DEFAULT_W,
            chunk_max: DEFAULT_CHUNK_MAX,
            chunk_min: DEFAULT_CHUNK_MIN,
            n_max: DEFAULT_N_MAX,
            att_limit: DEFAULT_ATT_LIMIT,
            room_quota: DEFAULT_ROOM_QUOTA,
            presence_ttl_ms: DEFAULT_PRESENCE_TTL_MS,
            typing_ttl_ms: DEFAULT_TYPING_TTL_MS,
            req_timeout_ms: DEFAULT_REQ_TIMEOUT_MS,
            req_timeout_max_ms: DEFAULT_REQ_TIMEOUT_MAX_MS,
            max_events_per_frame: MAX_EVENTS_PER_FRAME as u32,
            extended_features: true,
            auto_pull: true,
            halt_on_corrupt: true,
            use_wall_clock: false,
            mutant_code: MUTANT_NONE,
            encrypted_mode: false,
            adv_min_ms: DEFAULT_ADV_MIN_MS,
            intro_min_ms: DEFAULT_INTRO_MIN_MS,
            verify_max: DEFAULT_VERIFY_MAX,
            proof_max: DEFAULT_PROOF_MAX,
            crypto_mutant_code: CRYPTO_MUTANT_NONE,
        }
    }
}

// Room module public relative own-kinds

/// Persisted per-attachment admission decision, decided once on delivery and never revoked on replay.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Codec)]
pub enum AttAdmissionStatus {
    #[default]
    Admitted,
    Quota,
    TooLarge,
    Malformed,
    /// Terminal state when a chunk verifies against the Merkle root but fails AEAD open.
    Unreadable,
}

impl AttAdmissionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            AttAdmissionStatus::Admitted => "admitted",
            AttAdmissionStatus::Quota => "quota",
            AttAdmissionStatus::TooLarge => "too_large",
            AttAdmissionStatus::Malformed => "malformed",
            AttAdmissionStatus::Unreadable => "unreadable",
        }
    }
}

/// User-visible attachment display state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum AttDisplayState {
    #[default]
    Pending,
    Complete,
    Refused,
    Unreadable,
}

impl AttDisplayState {
    pub const fn as_str(self) -> &'static str {
        match self {
            AttDisplayState::Pending => "pending",
            AttDisplayState::Complete => "complete",
            AttDisplayState::Refused => "refused",
            AttDisplayState::Unreadable => "unreadable",
        }
    }
}

/// User-visible attachment refusal reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum AttRefuseReason {
    TooLarge,
    Quota,
    Malformed,
}

impl AttRefuseReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            AttRefuseReason::TooLarge => "too_large",
            AttRefuseReason::Quota => "quota",
            AttRefuseReason::Malformed => "malformed",
        }
    }
}

/// Attachment summary shown alongside a displayed text message.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct ShownAttState {
    pub root: [u8; 32],
    pub size: u64,
    pub n_chunks: u64,
    pub chunk_size: u64,
    pub name: String,
    pub mime: String,
    pub state: AttDisplayState,
    pub k: u64,
    pub reason: Option<AttRefuseReason>,
}

/// Entry in the `delivered` ordered keyed family (instance-relative `Delivered@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Delivered@1", key = EventId)]
pub struct DeliveredEvent {
    pub event: Event,
}

/// Entry in the `shown` ordered keyed family (instance-relative `Shown@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Shown@1", key = ShownKey)]
pub struct ShownEntry {
    pub id: EventId,
    pub lam: u64,
    pub text: String,
    pub reply: Option<EventId>,
    pub att: Option<ShownAttState>,
    /// Whether the text body is held (`"present"`) or still awaited (`"pending"`).
    pub content: ShownContentState,
    /// Reply parent state (`"none"`, `"shown"`, or `"placeholder"` for an away-period parent).
    pub parent: ShownParentState,
    /// Display state (`"present"` or `"pending_body"`).
    pub display_state: ShownDisplayState,
}

impl ShownEntry {
    /// Convert a text event with a body into a `ShownEntry`.
    pub fn from_event(e: &Event, att: Option<ShownAttState>) -> Option<Self> {
        let body = e.body.as_ref()?;
        let parent = if e.hdr.reply.is_some() {
            ShownParentState::Shown
        } else {
            ShownParentState::None
        };
        Some(Self {
            id: e.id(),
            lam: e.hdr.lam,
            text: body.text.clone(),
            reply: e.hdr.reply.clone(),
            att,
            content: ShownContentState::Present,
            parent,
            display_state: ShownDisplayState::Present,
        })
    }

    /// Construct a `ShownEntry` for either a `present` or `pending_body` eligible text with an
    /// explicit parent state.
    pub fn from_event_with_parent(e: &Event, att: Option<ShownAttState>, parent: ShownParentState) -> Self {
        match &e.body {
            Some(body) => Self {
                id: e.id(),
                lam: e.hdr.lam,
                text: body.text.clone(),
                reply: e.hdr.reply.clone(),
                att,
                content: ShownContentState::Present,
                parent,
                display_state: ShownDisplayState::Present,
            },
            None => Self {
                id: e.id(),
                lam: e.hdr.lam,
                text: String::new(),
                reply: e.hdr.reply.clone(),
                att: None,
                content: ShownContentState::Pending,
                parent,
                display_state: ShownDisplayState::PendingBody,
            },
        }
    }
}

/// Derived roster state (instance-relative `Roster@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Roster@1", key = ())]
pub struct RoomRoster {
    pub statuses: BTreeMap<PeerId, PeerStatus>,
}

/// One pending invitation entry exported by the room module.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Codec)]
pub struct PendingInvitation {
    pub id: EventId,
    pub inviter: PeerId,
    pub mem_gen: u64,
}

/// Read-only list of invitations addressed to the local client for its current membership number;
/// once any join uses an invitation for that number, all invitations for that number are dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "InvitationsForMe@1", key = ())]
pub struct InvitationsForMe {
    pub pending: Vec<PendingInvitation>,
}

/// Persisted unread message count for this room instance; reads `0` whenever the client is not joined (`J`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "Unread@1", key = ())]
pub struct UnreadCount {
    pub count: u64,
}

/// Exported volatile presence and typing view (`PresenceView@1`).
/// `last_read_ms` lets callers check whether a clock jump occurred without running a sweep.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "PresenceView@1", key = ())]
pub struct PresenceView {
    pub last_read_ms: i64,
    pub present: BTreeMap<PeerId, PresenceState>,
    pub typing: Vec<PeerId>,
    pub my_state: PresenceState,
}

/// Exported attachment summary view (`AttView@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "AttView@1", key = ())]
pub struct AttachmentView {
    pub statuses: BTreeMap<EventId, ShownAttState>,
    pub quota: u64,
    pub used: u64,
    pub bad_chunks: BTreeMap<PeerId, u64>,
    pub unsolicited: u64,
    pub bad_reqs: BTreeMap<PeerId, u64>,
    pub last_storage_error: Option<String>,
}

/// Machine-readable refusal code for room commands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum RefuseCode {
    NotMember,
    BadReply,
    BadTarget,
    NoInvitation,
    NotLeft,
    QueueFull,
    TooLarge,
    Quota,
    StorageFull,
    #[default]
    Other,
}

impl RefuseCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            RefuseCode::NotMember => "not_member",
            RefuseCode::BadReply => "bad_reply",
            RefuseCode::BadTarget => "bad_target",
            RefuseCode::NoInvitation => "no_invitation",
            RefuseCode::NotLeft => "not_left",
            RefuseCode::QueueFull => "queue_full",
            RefuseCode::TooLarge => "too_large",
            RefuseCode::Quota => "quota",
            RefuseCode::StorageFull => "storage_full",
            RefuseCode::Other => "not_member",
        }
    }
}

/// Local outcome of a room command request.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum CmdOutcome {
    Recorded {
        id: EventId,
        mem_gen: u64,
        root: Option<[u8; 32]>,
        n_chunks: Option<u64>,
    },
    Refused {
        code: RefuseCode,
        reason: String,
    },
    SentCount(u64),
    SentBool(bool),
    AttState(Option<AttDisplayState>),
    BytesOpt(Option<Vec<u8>>),
    SaveDone(SaveReceipt),
    Ok,
}

/// Production commands accepted by a room module instance (instance-relative `Cmd@1`, granted explicitly).
/// Test-injection commands live in the separate grant-gated [`RoomDebugCmd`] (`DebugCmd@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "Cmd@1", key = (), reply = CmdOutcome)]
pub enum RoomCmd {
    Send {
        text: String,
        reply: Option<EventId>,
    },
    Invite {
        tgt: PeerId,
    },
    Join {
        inv: EventId,
    },
    Leave,
    Catchup {
        target: PeerId,
    },
    CatchupAll,
    SyncReady,
    MarkRead,
    SetPresence {
        state: PresenceState,
    },
    SetTyping {
        on: bool,
    },
    Sweep,
    SendAttachment {
        text: String,
        reply: Option<EventId>,
        data: Vec<u8>,
        chunk_size: u64,
        name: String,
        mime: String,
    },
    SendAttachmentFromFile {
        text: String,
        reply: Option<EventId>,
        chunk_size: u64,
        pick_token: String,
    },
    SaveAttachmentToFile {
        id: EventId,
        save_token: String,
    },
    RequestAttachment {
        id: EventId,
    },
    HaveProbe {
        id: EventId,
        holder: PeerId,
    },
    AttQuotaSet {
        quota: u64,
    },
    Pull,
    OnDisconnect,
    OnReconnect,
    OnRelayRestart,
}

/// Separate grant-gated debug and test-injection commands (`DebugCmd@1`, non-open).
/// Never granted to production UI modules; granted explicitly only by test harnesses.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "DebugCmd@1", key = (), reply = CmdOutcome)]
pub enum RoomDebugCmd {
    InjectPostLeave {
        text: String,
    },
    InjectAttClaim {
        text: String,
        size: u64,
        chunk_size: u64,
        n_chunks: u64,
        root: [u8; 32],
    },
    AttFetch {
        id: EventId,
    },
    // Hostile-member and differential test commands
    SecondLeave,
    RequestAwayBody {
        id: EventId,
    },
    SendAwayBody {
        to: PeerId,
        id: EventId,
    },
    ServeAwayChunk {
        to: PeerId,
        att: EventId,
        i: u32,
    },
    SendHeaderOnly {
        to: PeerId,
        id: EventId,
    },
    SendAttachmentBad {
        text: String,
        reply: Option<EventId>,
        data: Vec<u8>,
        chunk_size: u64,
        name: String,
        mime: String,
    },
}

// Grant-gated debug snapshot

/// Grant-gated diagnostic snapshot (instance-relative `DebugRoomState@1`, non-open).
/// Contains no plaintext and no secret keys.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "DebugRoomState@1", key = ())]
pub struct DebugRoomState {
    pub next_seq: u64,
    pub delivered_count: u64,
    pub held_count: u64,
    pub vc: BTreeMap<PeerId, u64>,
    pub leaves: BTreeMap<PeerId, u64>,
    pub family_sync_writes: u64,
    pub anti_entropy_ticks: u64,
    pub timer_errors: u64,
    pub store_corrupt: Option<String>,
    pub inc: u64,
    pub outstanding: Vec<(EventId, u32, PeerId)>,
    pub have: Vec<(EventId, Vec<u32>)>,
    pub att_status: Vec<(EventId, AttAdmissionStatus)>,
    pub quota: u64,
    pub bad_chunks: BTreeMap<PeerId, u64>,
    pub unsolicited: u64,
    pub bad_reqs: BTreeMap<PeerId, u64>,
    pub unread: u64,
    pub held_header_only: Vec<HeldHeaderOnlyRow>,
    pub need_body: Vec<EventId>,
    pub unreadable_atts: Vec<EventId>,
    pub stored_bodies: Vec<EventId>,
    pub away_body_ids: Vec<EventId>,
    pub display: Vec<DisplayRow>,
}

/// Reconstruct `stored_bodies` and `ShownKey`-ordered `display` rows on the host from the
/// exported `Delivered@1` and `Shown@1` families plus `DebugRoomState::held_header_only`.
/// Keeping these per-message tables out of the room module's serialized `State` slots keeps
/// guest RAM O(1) in message count.
#[must_use]
pub fn derive_debug_display_views(
    delivered: &[(EventId, DeliveredEvent)],
    shown: &[(ShownKey, ShownEntry)],
    held_header_only: &[HeldHeaderOnlyRow],
) -> (Vec<EventId>, Vec<DisplayRow>) {
    let mut stored_set: std::collections::BTreeSet<EventId> = std::collections::BTreeSet::new();
    for (id, de) in delivered {
        if de.event.hdr.kind == EventKind::Text && de.event.body.is_some() {
            stored_set.insert(id.clone());
        }
    }
    let stored_bodies: Vec<EventId> = stored_set.into_iter().collect();

    if held_header_only.is_empty() {
        let display: Vec<DisplayRow> = shown
            .iter()
            .map(|(_, entry)| DisplayRow {
                id: entry.id.clone(),
                display_state: entry.display_state,
                shown: true,
                parent: entry.parent,
            })
            .collect();
        return (stored_bodies, display);
    }

    let away_ids: std::collections::BTreeSet<&EventId> = held_header_only.iter().map(|h| &h.id).collect();
    let mut rows: Vec<(ShownKey, DisplayRow)> = Vec::with_capacity(shown.len().saturating_add(held_header_only.len()));
    for (sk, entry) in shown {
        rows.push((
            sk.clone(),
            DisplayRow {
                id: entry.id.clone(),
                display_state: entry.display_state,
                shown: true,
                parent: entry.parent,
            },
        ));
    }
    for (id, de) in delivered {
        if away_ids.contains(id) {
            let parent = match &de.event.hdr.reply {
                None => ShownParentState::None,
                Some(pid) if away_ids.contains(pid) => ShownParentState::Placeholder,
                Some(_) => ShownParentState::Shown,
            };
            rows.push((
                de.event.shown_key(),
                DisplayRow {
                    id: id.clone(),
                    display_state: ShownDisplayState::Away,
                    shown: false,
                    parent,
                },
            ));
        }
    }
    rows.sort_by(|(a, _), (b, _)| a.cmp(b));
    let display: Vec<DisplayRow> = rows.into_iter().map(|(_, r)| r).collect();
    (stored_bodies, display)
}

// Versioned per-entry storage records (`chatstore/*@1`)

/// Compact optional extension payload for [`PersistedLogEntry`] so plain text events avoid
/// membership and proof serialization overhead.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum PersistedEventExtra {
    /// Text event carrying encryption metadata (signature, salt, body hash, header-only flag) or an attachment descriptor.
    Text {
        att: bool,
        salt: Vec<u8>,
        attachment: Option<AttachmentDesc>,
        body_hash: Vec<u8>,
        sig: Vec<u8>,
        nb: bool,
    },
    /// Membership event (`Invite`/`Join`/`Leave`) or any event with membership/proof headers.
    Full(Box<Event>),
}

/// One persisted log entry (one write per event; an own event stores `own_next_seq` atomically in the same write).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/LogEntry@1", key = ())]
pub struct PersistedLogEntry {
    pub own_next_seq: Option<u64>,
    pub sender: PeerId,
    pub seq: u64,
    pub lam: u64,
    pub reply: Option<EventId>,
    pub text: Option<String>,
    pub extra: Option<PersistedEventExtra>,
}

impl PersistedLogEntry {
    pub fn from_event(ev: Event, own_next_seq: Option<u64>) -> Self {
        let is_plain_text_hdr = ev.hdr.kind == EventKind::Text
            && ev.hdr.tgt.is_none()
            && ev.hdr.mem_gen == 0
            && ev.hdr.imn == 0
            && ev.hdr.pl == 0
            && ev.hdr.pn == 0
            && ev.hdr.card.is_none()
            && ev.hdr.ka.is_none()
            && ev.proof.is_empty();
        if !is_plain_text_hdr {
            return Self {
                own_next_seq,
                sender: String::new(),
                seq: 0,
                lam: 0,
                reply: None,
                text: None,
                extra: Some(PersistedEventExtra::Full(Box::new(ev))),
            };
        }
        let sender = ev.hdr.sender;
        let seq = ev.hdr.seq;
        let lam = ev.hdr.lam;
        let reply = ev.hdr.reply;
        let att = ev.hdr.att;
        match ev.body {
            Some(body)
                if !att
                    && body.salt.is_empty()
                    && body.attachment.is_none()
                    && ev.body_hash.is_empty()
                    && ev.sig.is_empty()
                    && !ev.nb =>
            {
                Self {
                    own_next_seq,
                    sender,
                    seq,
                    lam,
                    reply,
                    text: Some(body.text),
                    extra: None,
                }
            }
            Some(body) => Self {
                own_next_seq,
                sender,
                seq,
                lam,
                reply,
                text: Some(body.text),
                extra: Some(PersistedEventExtra::Text {
                    att,
                    salt: body.salt,
                    attachment: body.attachment,
                    body_hash: ev.body_hash,
                    sig: ev.sig,
                    nb: ev.nb,
                }),
            },
            None => Self {
                own_next_seq,
                sender,
                seq,
                lam,
                reply,
                text: None,
                extra: Some(PersistedEventExtra::Text {
                    att,
                    salt: Vec::new(),
                    attachment: None,
                    body_hash: ev.body_hash,
                    sig: ev.sig,
                    nb: ev.nb,
                }),
            },
        }
    }

    pub fn into_event(self) -> Event {
        match self.extra {
            Some(PersistedEventExtra::Full(ev)) => *ev,
            None => Event {
                hdr: EventHdr {
                    kind: EventKind::Text,
                    sender: self.sender,
                    seq: self.seq,
                    lam: self.lam,
                    reply: self.reply,
                    tgt: None,
                    mem_gen: 0,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: self.text.map(|text| EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: None,
                }),
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            },
            Some(PersistedEventExtra::Text {
                att,
                salt,
                attachment,
                body_hash,
                sig,
                nb,
            }) => Event {
                hdr: EventHdr {
                    kind: EventKind::Text,
                    sender: self.sender,
                    seq: self.seq,
                    lam: self.lam,
                    reply: self.reply,
                    tgt: None,
                    mem_gen: 0,
                    att,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: self.text.map(|text| EventBody { salt, text, attachment }),
                body_hash,
                sig,
                proof: Vec::new(),
                nb,
            },
        }
    }
}

/// One persisted verified attachment chunk stored with its Merkle proof so partial holders can serve it.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/Chunk@1", key = ())]
pub struct PersistedChunk {
    pub bytes: Vec<u8>,
    pub proof: Vec<[u8; 32]>,
}

/// Persisted start incarnation counter shared by presence and adverts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/Inc@1", key = ())]
pub struct PersistedInc {
    pub inc: u64,
}

/// Persisted room unread counter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/Unread@1", key = ())]
pub struct PersistedUnread {
    pub unread: u64,
}

/// Persisted room attachment quota.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/Quota@1", key = ())]
pub struct PersistedQuota {
    pub quota: u64,
}

/// Persisted per-holder bad-chunk counter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/BadCount@1", key = ())]
pub struct PersistedBadCount {
    pub count: u64,
}

/// Persisted per-attachment admission decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatstore/AttStatus@1", key = ())]
pub struct PersistedAttStatus {
    pub status: AttAdmissionStatus,
}

// Instance-relative per-entry storage keys.
// The host storage plugin enforces the `{instance}\0` namespace boundary.
pub const LOG_PREFIX: &str = "log/";
pub const CHUNK_PREFIX: &str = "chunk/";
pub const META_INC_KEY: &str = "meta/inc";
pub const META_UNREAD_KEY: &str = "meta/unread";
pub const META_QUOTA_KEY: &str = "meta/quota";
pub const META_BAD_PREFIX: &str = "meta/bad/";
pub const META_ATT_STATUS_PREFIX: &str = "meta/att/";

pub fn log_entry_key(id: &EventId) -> String {
    format!("{LOG_PREFIX}{}/{:020}", id.sender, id.seq)
}

pub fn chunk_entry_key(att: &EventId, idx: u32) -> String {
    format!("{CHUNK_PREFIX}{}/{:020}/{idx:010}", att.sender, att.seq)
}

/// Parse `(att_id, chunk_idx)` back from a chunk key produced by [`chunk_entry_key`].
pub fn parse_chunk_entry_key(prefix: &str, key: &str) -> Option<(EventId, u32)> {
    let rest = key.strip_prefix(prefix)?;
    let (sender_and_seq, idx_str) = rest.rsplit_once('/')?;
    let (sender, seq_str) = sender_and_seq.rsplit_once('/')?;
    if sender.is_empty() {
        return None;
    }
    let seq = seq_str.parse::<u64>().ok()?;
    let idx = idx_str.parse::<u32>().ok()?;
    Some((EventId::new(sender, seq), idx))
}

pub fn meta_bad_key(holder: &str) -> String {
    format!("{META_BAD_PREFIX}{holder}")
}

pub fn meta_att_status_key(att: &EventId) -> String {
    format!("{META_ATT_STATUS_PREFIX}{}/{:020}", att.sender, att.seq)
}

pub fn parse_att_status_key(prefix: &str, key: &str) -> Option<EventId> {
    let rest = key.strip_prefix(prefix)?;
    let (sender, seq_str) = rest.rsplit_once('/')?;
    if sender.is_empty() {
        return None;
    }
    let seq = seq_str.parse::<u64>().ok()?;
    Some(EventId::new(sender, seq))
}

/// Return whether a storage key (logical or host-namespaced `"{inst}\0..."`) is a log entry key.
pub fn is_log_entry_key(key: &str) -> bool {
    let logical = key.split_once('\0').map_or(key, |(_, rest)| rest);
    logical.starts_with(LOG_PREFIX)
}

pub fn is_chunk_entry_key(key: &str) -> bool {
    let logical = key.split_once('\0').map_or(key, |(_, rest)| rest);
    logical.starts_with(CHUNK_PREFIX)
}
