//! Exported contract between host wire transport, the peer crypto module, and per-room modules.
//!
//! Private keys and unshown plaintext never cross `PublicInfo@1` or `DebugState@1`.

use crate::{
    Envelope, Event, EventBody, EventHdr, EventId, EventKind, FRAME_QUEUE, FrameBody, NetSendOutcome, PeerId, RoomId,
};
use funga_stroma::{Codec, Event as EventDerive, Message, State};
use std::collections::BTreeMap;

// Defaults and fault injection codes

pub const DEFAULT_ADV_MIN_MS: i64 = 1_000;
pub const DEFAULT_INTRO_MIN_MS: i64 = 1_000;
pub const DEFAULT_VERIFY_MAX: u64 = 1_024;
pub const DEFAULT_PROOF_MAX: u32 = 256;
pub const DEFAULT_KEY_ANNOUNCE_PERIOD_MS: u64 = 60_000;

/// Fault codes that tests switch on by configuration to check crypto and membership defenses (0 = none).
pub const CRYPTO_MUTANT_NONE: u8 = 0;
pub const CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY: u8 = 1;
pub const CRYPTO_MUTANT_SEND_AWAY_BODY: u8 = 2;
pub const CRYPTO_MUTANT_STORE_AWAY_BODY: u8 = 3;
pub const CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM: u8 = 4;
pub const CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT: u8 = 5;
pub const CRYPTO_MUTANT_ACCEPT_OLD_KEY: u8 = 6;
pub const CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION: u8 = 7;
pub const CRYPTO_MUTANT_ADMIT_STRANGER_EVENT: u8 = 8;
pub const CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE: u8 = 9;
pub const CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA: u8 = 10;
pub const CRYPTO_MUTANT_EXTRA_INTRO_FLOOD: u8 = 11;

// Wire and crypto records

/// Signed encryption-key announcement: `[owner, epoch, enc (32-byte X25519 public key), sig]`.
/// Valid across all rooms for `owner`; receivers record only strictly greater epochs and count
/// a different key at the recorded epoch as equivocation.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Codec)]
pub struct KeyAnnounce {
    pub owner: PeerId,
    pub epoch: u64,
    pub enc: [u8; 32],
    pub sig: Vec<u8>,
}

/// Bare signed event `(hdr, sig)` carried in membership proof chains and `Introduction` frames.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct BareSignedEvent {
    pub hdr: EventHdr,
    pub sig: Vec<u8>,
}

/// Volatile per-room refusal counters (reset to zero on restart).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum RefusalCounter {
    BadVersion,
    Misrouted,
    Undecryptable,
    BadFrameSig,
    BadEventSig,
    BadProof,
    IntroRateLimited,
    KeyEquivocation,
    AttUnreadable,
    ReplayedAdvert,
    AdvertRateLimited,
    AwayRefused,
    BodyStripped,
    NoKey,
    NoRand,
}

/// Volatile table of the 15 per-room refusal counters (reset to zero on restart).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub struct RefusalCounters {
    pub undecryptable: u64,
    pub bad_frame_sig: u64,
    pub bad_event_sig: u64,
    pub replayed_advert: u64,
    pub advert_rate_limited: u64,
    pub bad_proof: u64,
    pub intro_rate_limited: u64,
    pub key_equivocation: u64,
    pub att_unreadable: u64,
    pub away_refused: u64,
    pub body_stripped: u64,
    pub misrouted: u64,
    pub bad_version: u64,
    pub no_key: u64,
    pub no_rand: u64,
}

impl RefusalCounters {
    pub fn bump(&mut self, c: RefusalCounter) {
        match c {
            RefusalCounter::Undecryptable => self.undecryptable = self.undecryptable.saturating_add(1),
            RefusalCounter::BadFrameSig => self.bad_frame_sig = self.bad_frame_sig.saturating_add(1),
            RefusalCounter::BadEventSig => self.bad_event_sig = self.bad_event_sig.saturating_add(1),
            RefusalCounter::ReplayedAdvert => self.replayed_advert = self.replayed_advert.saturating_add(1),
            RefusalCounter::AdvertRateLimited => self.advert_rate_limited = self.advert_rate_limited.saturating_add(1),
            RefusalCounter::BadProof => self.bad_proof = self.bad_proof.saturating_add(1),
            RefusalCounter::IntroRateLimited => self.intro_rate_limited = self.intro_rate_limited.saturating_add(1),
            RefusalCounter::KeyEquivocation => self.key_equivocation = self.key_equivocation.saturating_add(1),
            RefusalCounter::AttUnreadable => self.att_unreadable = self.att_unreadable.saturating_add(1),
            RefusalCounter::AwayRefused => self.away_refused = self.away_refused.saturating_add(1),
            RefusalCounter::BodyStripped => self.body_stripped = self.body_stripped.saturating_add(1),
            RefusalCounter::Misrouted => self.misrouted = self.misrouted.saturating_add(1),
            RefusalCounter::BadVersion => self.bad_version = self.bad_version.saturating_add(1),
            RefusalCounter::NoKey => self.no_key = self.no_key.saturating_add(1),
            RefusalCounter::NoRand => self.no_rand = self.no_rand.saturating_add(1),
        }
    }
}

// Display states (header and body are held separately; away-period texts are never shown)

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum ShownContentState {
    #[default]
    Present,
    Pending,
}

impl ShownContentState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Pending => "pending",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum ShownDisplayState {
    #[default]
    Present,
    PendingBody,
    Away,
}

impl ShownDisplayState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::PendingBody => "pending_body",
            Self::Away => "away",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum ShownParentState {
    #[default]
    None,
    Shown,
    Placeholder,
}

impl ShownParentState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Shown => "shown",
            Self::Placeholder => "placeholder",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct HeldHeaderOnlyRow {
    pub id: EventId,
    pub own_absence: bool,
    pub display_state: ShownDisplayState,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct DisplayRow {
    pub id: EventId,
    pub display_state: ShownDisplayState,
    pub shown: bool,
    pub parent: ShownParentState,
}

// Host <-> crypto raw wire transport (granted only to `"crypto"`)

/// Raw outbound wire frame handed from `"crypto"` to the host transport (`wire/SendRaw@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "wire/SendRaw@1", key = (), reply = NetSendOutcome, queue = FRAME_QUEUE)]
pub struct WireSendRaw {
    pub env: Envelope,
}

/// Raw `rel` queue capacity pre-check (`wire/CheckRelCap@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "wire/CheckRelCap@1", key = (), reply = bool)]
pub struct WireCheckRelCap {
    pub room: RoomId,
    pub targets: Vec<PeerId>,
}

/// Raw `bulk` queue capacity pre-check (`wire/CheckBulkCap@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "wire/CheckBulkCap@1", key = (), reply = bool)]
pub struct WireCheckBulkCap {
    pub room: RoomId,
    pub target: PeerId,
}

/// Raw inbound wire frame event emitted by the host transport to `"crypto"` (`wire/RecvRaw@1`).
#[derive(Debug, Clone, PartialEq, Eq, EventDerive)]
#[event(name = "wire/RecvRaw@1", key = ())]
pub struct WireRecvRaw {
    pub env: Envelope,
}

// Host <-> crypto config, control, and exports

/// Host-provided configuration for the per-peer `"crypto"` WASM module (`hostcfg/CryptoConfig@1`).
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "hostcfg/CryptoConfig@1", key = ())]
pub struct CryptoConfig {
    /// Peer ID label in symbolic test mode, or empty in real mode (derived from the Ed25519 public key).
    pub peer_id: PeerId,
    pub is_restart: bool,
    pub use_wall_clock: bool,
    /// Optional monotonic-clock origin offset in ms (0 on real hosts; initial stepped reading in tests).
    pub mono_origin_ms: i64,
    pub adv_min_ms: i64,
    pub intro_min_ms: i64,
    pub verify_max: u64,
    pub proof_max: u32,
    pub key_announce_period_ms: u64,
    pub halt_on_corrupt: bool,
    /// Test-only fault code (`CRYPTO_MUTANT_NONE` in normal operation).
    pub mutant_code: u8,
}

impl Default for CryptoConfig {
    fn default() -> Self {
        Self {
            peer_id: String::new(),
            is_restart: false,
            use_wall_clock: false,
            mono_origin_ms: 0,
            adv_min_ms: DEFAULT_ADV_MIN_MS,
            intro_min_ms: DEFAULT_INTRO_MIN_MS,
            verify_max: DEFAULT_VERIFY_MAX,
            proof_max: DEFAULT_PROOF_MAX,
            key_announce_period_ms: DEFAULT_KEY_ANNOUNCE_PERIOD_MS,
            halt_on_corrupt: true,
            mutant_code: CRYPTO_MUTANT_NONE,
        }
    }
}

/// One KAT check entry returned by `CryptoCmd::RunKats`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct KatCheckResult {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

/// Microbenchmark timings (nanoseconds per operation) returned by `CryptoCmd::Microbench`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct CryptoMicrobenchResult {
    pub iters: u32,
    pub hpke_seal_ns: u64,
    pub hpke_open_ns: u64,
    pub ed25519_sign_ns: u64,
    pub ed25519_verify_ns: u64,
    pub aead_64k_seal_ns: u64,
    pub aead_64k_open_ns: u64,
    pub blake3_64k_ns: u64,
}

/// Reply to `CryptoCmd`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum CryptoCmdOutcome {
    Ok,
    Epoch(u64),
    Identity {
        peer_id: PeerId,
        ka: KeyAnnounce,
    },
    KatReport {
        all_passed: bool,
        checks: Vec<KatCheckResult>,
    },
    Microbench(CryptoMicrobenchResult),
    Err(String),
}

/// Control commands on `"crypto"` (instance-relative `Cmd@1` -> `"crypto/Cmd@1"`, granted explicitly).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "Cmd@1", key = (), reply = CryptoCmdOutcome)]
pub enum CryptoCmd {
    SyncReady,
    /// Mount per-room endpoints for `(room_id, inst)` and seed durable known keys (`kn`) with founders only.
    RegisterRoom {
        room_id: RoomId,
        inst: String,
        founders: Vec<KeyAnnounce>,
        peers: Vec<PeerId>,
    },
    /// Register an out-of-band contact card for `ka.owner` (used only when creating an invite;
    /// never seeds known keys directly).
    RegisterContactCard {
        ka: KeyAnnounce,
    },
    /// Update connection state for a room.
    UpdateLink {
        room_id: RoomId,
        connected: bool,
    },
    /// Replace the peer-wide X25519 key: handler 1 writes `(epoch + 1, new_sk)` and deletes the old key
    /// atomically; handler 2 broadcasts `KeyAnnounce` and `Advert` to connected known peers unless `crash_after_decide` is set.
    RotateKey {
        crash_after_decide: bool,
        /// Optional room -> connected peer ordering for deterministic broadcast in stepped tests.
        targets_by_room: Vec<(RoomId, Vec<PeerId>)>,
    },
    /// Emit bare `KeyAnnounce` (and optionally an immediate `Advert`) to each peer in `targets`
    /// whose key is known in `room_id` (used on join, reconnect, and restart).
    BroadcastLifecycle {
        room_id: RoomId,
        targets: Vec<PeerId>,
        include_advert: bool,
    },
    /// Test command: emit a validly signed `KeyAnnounce` at the current epoch with `fake_enc`.
    EquivocateKey {
        room_id: RoomId,
        fake_enc: [u8; 32],
        targets: Vec<PeerId>,
    },
    /// Test command: emit a signed `text` or `leave` event directly sealed to `dst`.
    InjectSignedEvent {
        room_id: RoomId,
        dst: PeerId,
        kind: EventKind,
        text: String,
    },
    /// Test command: push a raw wire envelope as if received from the wire.
    DeliverRaw {
        env: Envelope,
    },
    /// Run RFC known-answer tests (HPKE RFC 9180, Ed25519 RFC 8032, ChaCha20-Poly1305 RFC 8439, BLAKE3, CBOR RFC 8949) inside WASM.
    RunKats,
    /// Run an in-WASM crypto primitive microbenchmark.
    Microbench {
        iters: u32,
    },
    /// Simulate randomness grant failure to test `no_rand` refusals.
    SetFailRand {
        fail: bool,
    },
}

/// Public identity and UI-visible key-equivocation info exported by `"crypto"` (`PublicInfo@1`).
/// Contains no secret keys and no plaintext.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "PublicInfo@1", key = ())]
pub struct CryptoPublicInfo {
    pub peer_id: PeerId,
    pub enc_epoch: u64,
    pub enc_pk: [u8; 32],
    pub current_ka: KeyAnnounce,
    pub key_equivocation_peers: BTreeMap<RoomId, Vec<PeerId>>,
    pub key_equivocations: BTreeMap<RoomId, u64>,
}

/// Grant-gated diagnostic snapshot exported by `"crypto"` (`DebugState@1`, non-open).
/// Contains no secret keys and no plaintext.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "DebugState@1", key = ())]
pub struct CryptoDebugState {
    pub peer_id: PeerId,
    pub enc_epoch: u64,
    pub kn: BTreeMap<RoomId, Vec<(PeerId, u64, [u8; 32])>>,
    pub adv_seen: BTreeMap<RoomId, Vec<(PeerId, u64, u64)>>,
    pub adv_answered: BTreeMap<RoomId, Vec<(PeerId, i64)>>,
    pub counters: BTreeMap<RoomId, RefusalCounters>,
    pub key_equivocation_peers: BTreeMap<RoomId, Vec<PeerId>>,
    pub intro_last: BTreeMap<RoomId, i64>,
    pub verify: BTreeMap<RoomId, (i64, u64)>,
    pub sealed_count: BTreeMap<RoomId, u64>,
    pub store_corrupt: Option<String>,
}

// Crypto <-> room per-room faces (key = inst)

/// Pre-verified cryptographic checks attached to each event in an incoming `FrameBody::Events`
/// so `room` enforces admission in order: signature, non-member filter, duplicate/upgrade,
/// proof and card/key check, founder-rooted sender check, active-membership leave check, readiness.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub struct EventCryptoCheck {
    /// True if `nb == true` on a non-text event (counts `bad_frame_sig`).
    pub nb_bad_kind: bool,
    /// True if `event.sig` verified under `event.hdr.sender` over `(room, hdr, bh)`.
    pub sig_ok: bool,
    /// True if `proof` passed the founder-rooted admission chain walk (for `invite`/`join`).
    pub proof_ok: bool,
    /// True if `card` (on `invite`) or `ka` (on `join`) matched its owner and verified.
    pub card_ka_ok: bool,
    /// True if this event arrived in a verified `Introduction` (reuses its completed signature and proof checks).
    pub from_verified_intro: bool,
}

/// Decrypted, authenticated inbound frame delivered from `"crypto"` to `room-<id>` (`PlainIn@1`, key = `inst`).
#[derive(Debug, Clone, PartialEq, Eq, EventDerive)]
#[event(name = "PlainIn@1", key = String)]
pub struct CryptoPlainIn {
    pub src: PeerId,
    pub body: FrameBody,
    pub event_checks: Vec<EventCryptoCheck>,
    pub is_intro_links: bool,
}

/// Plaintext outbound frame sent by `room-<id>` to `"crypto"` for sealing & wire transmission
/// (`RoomSend@1`, key = `inst`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "RoomSend@1", key = String, reply = NetSendOutcome)]
pub struct CryptoRoomSend {
    pub dst: PeerId,
    pub body: FrameBody,
    /// When true (only for `FrameBody::Advert`), `"crypto"` stamps `ctr` monotonically (`1, 2, ...`).
    pub stamp_advert_ctr: bool,
}

/// Per-room `rel` queue capacity pre-check proxied through `"crypto"` (`RoomCheckRelCap@1`, key = `inst`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "RoomCheckRelCap@1", key = String, reply = bool)]
pub struct CryptoRoomCheckRelCap {
    pub targets: Vec<PeerId>,
}

/// Per-room `bulk` queue capacity pre-check proxied through `"crypto"` (`RoomCheckBulkCap@1`, key = `inst`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "RoomCheckBulkCap@1", key = String, reply = bool)]
pub struct CryptoRoomCheckBulkCap {
    pub target: PeerId,
}

/// Crypto operations requested by `room-<id>` through `"crypto"` (`RoomBridge@1`, key = `inst`).
/// Private keys never cross this boundary.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "RoomBridge@1", key = String, reply = CryptoBridgeResp)]
pub enum CryptoRoomBridge {
    /// Draw a 32-byte salt (for text), attach `ka`/`card` as needed, and compute `bh` and `sig`.
    SignOwnEvent {
        hdr: Box<EventHdr>,
        body: Option<Box<EventBody>>,
    },
    /// Compute the body hash to verify upgrading a header-only text event with its body.
    ComputeBodyHash { body: Box<EventBody> },
    /// Draw a fresh 32-byte per-attachment key `ak` (hex-encoded) from granted randomness.
    DrawAttKey { seq: u64 },
    /// AEAD-seal one attachment plaintext chunk under `ak` (ChaCha20-Poly1305 bound to room, index, and count).
    SealAttChunk {
        ak: String,
        idx: u64,
        n_chunks: u64,
        plaintext: Vec<u8>,
        bad_key: bool,
    },
    /// Open one stored attachment chunk under `ak`; returns `BadChunkMac` on AEAD tag mismatch.
    OpenAttChunk {
        ak: String,
        idx: u64,
        n_chunks: u64,
        stored: Vec<u8>,
    },
    /// Update room metadata needed by `"crypto"` for `Introduction` frames and post-rotation adverts.
    SyncRoomMeta {
        my_admission_proof: Vec<BareSignedEvent>,
        vc: BTreeMap<PeerId, u64>,
        need_body: Vec<EventId>,
        inc: u64,
        is_member_or_left: bool,
    },
    /// Apply the key-epoch rule when `room` admits an `invite` (`card`) or `join` (`ka`).
    LearnPeerKey { ka: KeyAnnounce },
    /// Increment one of the 15 volatile refusal counters in `"crypto"`.
    RecordCounter { counter: RefusalCounter },
    /// Trigger lifecycle `KeyAnnounce` and optional `Advert` broadcast after local join, reconnect, or restart.
    EmitLifecycleAnnounce { targets: Vec<PeerId>, include_advert: bool },
}

/// Reply to [`CryptoRoomBridge`].
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum CryptoBridgeResp {
    Ok,
    SignedEvent { event: Box<Event> },
    BodyHash(Vec<u8>),
    AttKey(String),
    Bytes(Vec<u8>),
    BadChunkMac,
    NoRand,
    Err(String),
}
