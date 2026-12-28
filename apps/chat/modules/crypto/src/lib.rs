//! `chat-crypto` — separate end-to-end encryption WebAssembly module (`wasm32-unknown-unknown`)
//! sitting between the room instances and the host raw wire transport, reached only through
//! exported faces.
//!
//! Security and composition properties:
//! - Owns the peer's Ed25519 signing secret key, current X25519 encryption secret key, and
//!   `enc_epoch` in private state (`Visibility::Private`) and the host-enforced `"crypto\0*"`
//!   storage namespace (`funga_trametes::StorePlugin`). Private keys never cross any exported face.
//! - Uses published cryptographic libraries (`chat-crypto-core`: RFC 9180 HPKE Base, RFC 8032
//!   Ed25519 `verify_strict`, RFC 8439 ChaCha20-Poly1305, BLAKE3, RFC 8949 deterministic CBOR).
//! - Uses Stroma's granted `core/RandomBytes@1` service only (no WASI, no ambient RNG).
//! - Dynamically mounts per-room keyed endpoints (`export_dynamic` + `ctx.mount`) isolated per
//!   room instance via host `grant_key_typed`.

pub mod suite;

use crate::suite::{
    ParsedInbound, SealArgs, compute_body_hash, derive_next_enc_key, draw_att_key, generate_identity, open_att_chunk,
    pack_introduction_wire, pack_key_announce_wire, parse_and_open_inbound, seal_att_chunk, seal_frame,
    sign_key_announce, sign_own_event, verify_event_proof, verify_event_sig, verify_intro_proof, verify_intro_sig,
    verify_key_announce,
};
use chat_crypto_core::kat::run_all_kats;
use chat_crypto_core::primitives::{
    DOM_FRAME, aead_open, aead_seal, blake3_hash, ed25519_keypair_from_seed, ed25519_sign, ed25519_verify_strict,
    hpke_derive_keypair, hpke_open_base, hpke_seal_base,
};
use chat_proto::{
    BareSignedEvent, CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT, CRYPTO_MUTANT_EXTRA_INTRO_FLOOD,
    CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION, CryptoBridgeResp, CryptoCmd, CryptoCmdOutcome, CryptoConfig,
    CryptoDebugState, CryptoMicrobenchResult, CryptoPlainIn, CryptoPublicInfo, CryptoRoomBridge,
    CryptoRoomCheckBulkCap, CryptoRoomCheckRelCap, CryptoRoomSend, Envelope, Event, EventBody, EventCryptoCheck,
    EventHdr, EventId, EventKind, FrameBody, FrameClass, KatCheckResult, KeyAnnounce, NetSendOutcome, PROTOCOL_VERSION,
    PeerId, RefusalCounter, RefusalCounters, RoomId, WireCheckBulkCap, WireCheckRelCap, WireRecvRaw, WireSendRaw,
};
use funga_stroma::{
    CallError, Codec, Config, Ctx, Emit, In, Inputs, Key, Local, Message, Out, Plugin, PluginHandle, Read, Reply,
    Setup, SetupError, State, To, Watch,
};
use funga_trametes::{
    Get, KeyQuery, Put, PutOutcome, Scan, decode_versioned, decode_versioned_or_halt, encode_versioned, read_versioned,
    read_versioned_soft,
};
use std::collections::BTreeMap;
use std::time::Duration;
use zeroize::Zeroize;

// Durable storage keys and records (scoped to `"crypto\0*"`)

const KEY_IDENTITY: &str = "id";
const KEY_SEALED_COUNT: &str = "sc";
const PREFIX_RSC: &str = "rsc/";
const PREFIX_KN: &str = "kn/";
const PREFIX_ADV: &str = "adv/";
const PREFIX_EQ: &str = "eq/";

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chatcrypto/Identity@1", key = ())]
struct PersistedIdentity {
    peer_id: PeerId,
    sign_sk: [u8; 32],
    sign_pk: [u8; 32],
    enc_epoch: u64,
    enc_sk: [u8; 32],
    enc_pk: [u8; 32],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatcrypto/SealedCount@1", key = ())]
struct PersistedSealedCount {
    count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatcrypto/KnEntry@1", key = ())]
struct PersistedKnEntry {
    epoch: u64,
    enc: [u8; 32],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "chatcrypto/AdvSeen@1", key = ())]
struct PersistedAdvSeen {
    inc: u64,
    ctr: u64,
    answered_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chatcrypto/Equivocations@1", key = ())]
struct PersistedEquivocations {
    count: u64,
    peers: Vec<PeerId>,
}

#[cfg(feature = "symbolic-wire")]
fn rsc_key(room: &str) -> String {
    format!("{PREFIX_RSC}{room}")
}

fn kn_key(room: &str, peer: &str) -> String {
    format!("{PREFIX_KN}{room}/{peer}")
}

fn adv_key(room: &str, peer: &str) -> String {
    format!("{PREFIX_ADV}{room}/{peer}")
}

fn eq_key(room: &str) -> String {
    format!("{PREFIX_EQ}{room}")
}

fn parse_two_part_key<'a>(prefix: &str, key: &'a str) -> Option<(&'a str, &'a str)> {
    let rest = key.strip_prefix(prefix)?;
    rest.split_once('/')
}

// Private host-owned crypto state (never exported)

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
struct CryptoRoomState {
    inst: String,
    founders: Vec<PeerId>,
    peers: Vec<PeerId>,
    connected: bool,
    /// Durable per-room known peers: `peer -> (greatest_epoch, enc)`. Founders only initially.
    kn: BTreeMap<PeerId, (u64, [u8; 32])>,
    /// Durable greatest accepted advert `(inc, ctr)` per sender.
    adv_seen: BTreeMap<PeerId, (u64, u64)>,
    /// Volatile last advert answer clock reading per sender (used for rate limiting).
    adv_answered: BTreeMap<PeerId, i64>,
    /// Volatile outbound advert counter (`1, 2, ...` per room incarnation).
    adv_ctr: u64,
    /// Room's durable incarnation counter mirrored from room boot.
    inc: u64,
    /// Cached admission chain `C(me, g)` supplied by `room` for autonomous `Introduction`s.
    my_admission_proof: Vec<BareSignedEvent>,
    /// Cached `vc` and `need_body` mirrored from `room` for `RotateKey` and lifecycle adverts.
    vc: BTreeMap<PeerId, u64>,
    need_body: Vec<EventId>,
    /// Volatile 15-field refusal counter table.
    counters: RefusalCounters,
    /// Durable count of detected same-epoch key equivocations.
    key_equivocations: u64,
    /// Durable list of peers caught equivocating on a same-epoch key.
    key_equivocation_peers: Vec<PeerId>,
    /// Durable per-room sealed frame counter.
    sealed_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "CryptoCoreState@1", key = ())]
struct CryptoCoreState {
    hydrated: bool,
    peer_id: PeerId,
    sign_sk: [u8; 32],
    sign_pk: [u8; 32],
    enc_epoch: u64,
    enc_sk: [u8; 32],
    enc_pk: [u8; 32],
    current_ka: KeyAnnounce,
    /// Durable monotonic sealed frame count across restarts.
    sealed_count: u64,
    /// Volatile client-wide Introduction send rate limiter (`-1_000_000` if none sent).
    intro_last: i64,
    /// Volatile client-wide Introduction verification window.
    verify_window_start: i64,
    verify_units_used: u64,
    /// Out-of-band contact cards registered for inviting new contacts (never pre-populates `kn`).
    contact_cards: BTreeMap<PeerId, KeyAnnounce>,
    rooms: BTreeMap<RoomId, CryptoRoomState>,
    /// Config snapshot
    use_wall_clock: bool,
    mono_origin_ms: i64,
    adv_min_ms: i64,
    intro_min_ms: i64,
    verify_max: u64,
    proof_max: u32,
    key_announce_period_ms: u64,
    halt_on_corrupt: bool,
    mutant_code: u8,
    fail_rand: bool,
    store_corrupt: Option<String>,
}

impl Default for CryptoCoreState {
    fn default() -> Self {
        Self {
            hydrated: false,
            peer_id: String::new(),
            sign_sk: [0u8; 32],
            sign_pk: [0u8; 32],
            enc_epoch: 0,
            enc_sk: [0u8; 32],
            enc_pk: [0u8; 32],
            current_ka: KeyAnnounce::default(),
            sealed_count: 0,
            intro_last: -1_000_000,
            verify_window_start: 0,
            verify_units_used: 0,
            contact_cards: BTreeMap::new(),
            rooms: BTreeMap::new(),
            use_wall_clock: false,
            mono_origin_ms: 0,
            adv_min_ms: 0,
            intro_min_ms: 0,
            verify_max: 0,
            proof_max: 0,
            key_announce_period_ms: 0,
            halt_on_corrupt: false,
            mutant_code: 0,
            fail_rand: false,
            store_corrupt: None,
        }
    }
}

#[derive(Default)]
struct CryptoLocalCache {
    booted: bool,
    plain_emits: BTreeMap<RoomId, Emit<CryptoPlainIn>>,
    room_handles: BTreeMap<RoomId, PluginHandle>,
    key_announce_handle: Option<PluginHandle>,
}

struct PeriodicKeyAnnouncePlugin {
    period: Duration,
    act_self: To<CryptoActCmd>,
}

impl Plugin for PeriodicKeyAnnouncePlugin {
    type Face = ();

    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.every(self.period, self.act_self, CryptoActCmd::PeriodicKeyAnnounce);
        Ok(())
    }
}

// Internal messages

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "CryptoBoot@1", key = (), reply = ())]
struct CryptoBootMsg;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoAct@1", key = (), reply = ())]
enum CryptoActCmd {
    BroadcastAfterRotate {
        targets_by_room: Vec<(RoomId, Vec<PeerId>)>,
    },
    PeriodicKeyAnnounce,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum PreparedSend {
    Immediate(NetSendOutcome),
    Send {
        room_id: RoomId,
        env: Envelope,
        count_sealed: bool,
    },
    SendIntro {
        room_id: RoomId,
        env: Envelope,
        now: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum BridgeFwdOut {
    Ready(CryptoBridgeResp),
    RunLifecycle {
        room_id: RoomId,
        targets: Vec<PeerId>,
        include_advert: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoRoomSendFwd@1", key = (), reply = PreparedSend)]
struct RoomSendFwd {
    room_id: RoomId,
    req: CryptoRoomSend,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoRoomBridgeFwd@1", key = (), reply = BridgeFwdOut)]
struct RoomBridgeFwd {
    room_id: RoomId,
    req: CryptoRoomBridge,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoLifecycleRun@1", key = (), reply = ())]
struct LifecycleRun {
    rooms: Vec<(RoomId, Vec<PeerId>, bool)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoPrepareLifecycleStep@1", key = (), reply = Option<Envelope>)]
enum PrepareLifecycleStep {
    KeyAnnounce { room_id: RoomId, dst: PeerId },
    Advert { room_id: RoomId, dst: PeerId },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CryptoNoteAccepted@1", key = (), reply = ())]
enum NoteAccepted {
    Sealed { room_id: RoomId },
    Intro { room_id: RoomId, now: i64 },
}

// Dynamically mounted per-room endpoint plugin (`ctx.mount`)

struct RoomEndpointPlugin {
    room_id: RoomId,
    inst: String,
    to_send_fwd: To<RoomSendFwd>,
    to_bridge_fwd: To<RoomBridgeFwd>,
    wire_send: To<WireSendRaw>,
    wire_rel_cap: To<WireCheckRelCap>,
    wire_bulk_cap: To<WireCheckBulkCap>,
    lifecycle_run: To<LifecycleRun>,
    note_accepted: To<NoteAccepted>,
}

async fn ep_on_send(
    msg: In<CryptoRoomSend>,
    room_id: Config<RoomId>,
    fwd: To<RoomSendFwd>,
    wire_send: To<WireSendRaw>,
    note_accepted: To<NoteAccepted>,
) -> Result<Reply<NetSendOutcome>, CallError> {
    // Decide in `on_room_send_fwd`, committing `adv_ctr` and `sealed_count` in host state;
    // send here (outside the `CryptoCoreState` group) so a restart during `wire_send` cannot
    // roll back an already-transmitted advert counter.
    let prep = fwd
        .ask(RoomSendFwd {
            room_id: room_id.to_string(),
            req: msg.into_inner(),
        })
        .await?;
    let out = match prep {
        PreparedSend::Immediate(o) => o,
        PreparedSend::Send {
            room_id: rid,
            env,
            count_sealed,
        } => {
            let res = wire_send.ask(WireSendRaw { env }).await?;
            if res == NetSendOutcome::Accepted && count_sealed {
                #[cfg(feature = "symbolic-wire")]
                {
                    let _ = note_accepted.ask(NoteAccepted::Sealed { room_id: rid }).await;
                }
                #[cfg(not(feature = "symbolic-wire"))]
                {
                    let _ = (rid, &note_accepted);
                }
            }
            res
        }
        PreparedSend::SendIntro { room_id: rid, env, now } => {
            if let Ok(NetSendOutcome::Accepted) = wire_send.ask(WireSendRaw { env }).await {
                let _ = note_accepted.ask(NoteAccepted::Intro { room_id: rid, now }).await;
            }
            NetSendOutcome::Accepted
        }
    };
    Ok(Reply(out))
}

async fn ep_on_bridge(
    msg: In<CryptoRoomBridge>,
    room_id: Config<RoomId>,
    fwd: To<RoomBridgeFwd>,
    lifecycle_run: To<LifecycleRun>,
) -> Result<Reply<CryptoBridgeResp>, CallError> {
    let req = msg.into_inner();
    // Fast-path stateless attachment and body-hash crypto directly on the room endpoint actor
    // (avoids an extra 64 KiB IPC serialization copy and `CryptoCoreState` contention).
    match req {
        CryptoRoomBridge::ComputeBodyHash { body } => Ok(Reply(match compute_body_hash(&body) {
            Ok(bh) => CryptoBridgeResp::BodyHash(bh),
            Err(e) => CryptoBridgeResp::Err(e.to_string()),
        })),
        CryptoRoomBridge::SealAttChunk {
            ak,
            idx,
            n_chunks,
            plaintext,
            bad_key,
        } => Ok(Reply(
            match seal_att_chunk(&ak, &room_id, idx, n_chunks, &plaintext, bad_key) {
                Ok(ct) => CryptoBridgeResp::Bytes(ct),
                Err(e) => CryptoBridgeResp::Err(e.to_string()),
            },
        )),
        CryptoRoomBridge::OpenAttChunk {
            ak,
            idx,
            n_chunks,
            stored,
        } => Ok(Reply(match open_att_chunk(&ak, &room_id, idx, n_chunks, &stored) {
            Ok(pt) => CryptoBridgeResp::Bytes(pt),
            Err(_) => CryptoBridgeResp::BadChunkMac,
        })),
        other => {
            match fwd
                .ask(RoomBridgeFwd {
                    room_id: room_id.to_string(),
                    req: other,
                })
                .await?
            {
                BridgeFwdOut::Ready(out) => Ok(Reply(out)),
                BridgeFwdOut::RunLifecycle {
                    room_id: rid,
                    targets,
                    include_advert,
                } => {
                    lifecycle_run
                        .ask(LifecycleRun {
                            rooms: vec![(rid, targets, include_advert)],
                        })
                        .await?;
                    Ok(Reply(CryptoBridgeResp::Ok))
                }
            }
        }
    }
}

async fn ep_on_rel_cap(
    msg: In<CryptoRoomCheckRelCap>,
    room_id: Config<RoomId>,
    wire_cap: To<WireCheckRelCap>,
) -> Result<Reply<bool>, CallError> {
    let ok = wire_cap
        .ask(WireCheckRelCap {
            room: room_id.to_string(),
            targets: msg.into_inner().targets,
        })
        .await?;
    Ok(Reply(ok))
}

async fn ep_on_bulk_cap(
    msg: In<CryptoRoomCheckBulkCap>,
    room_id: Config<RoomId>,
    wire_cap: To<WireCheckBulkCap>,
) -> Result<Reply<bool>, CallError> {
    let ok = wire_cap
        .ask(WireCheckBulkCap {
            room: room_id.to_string(),
            target: msg.into_inner().target,
        })
        .await?;
    Ok(Reply(ok))
}

impl Plugin for RoomEndpointPlugin {
    type Face = Emit<CryptoPlainIn>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Emit<CryptoPlainIn>, SetupError> {
        let send_slot = s.message::<CryptoRoomSend>(self.inst.as_str());
        let rel_slot = s.message::<CryptoRoomCheckRelCap>(self.inst.as_str());
        let bulk_slot = s.message::<CryptoRoomCheckBulkCap>(self.inst.as_str());
        let bridge_slot = s.message::<CryptoRoomBridge>(self.inst.as_str());
        let plain_in = s.event::<CryptoPlainIn>(self.inst.as_str());

        s.actor(
            ep_on_send,
            (
                send_slot,
                self.room_id.clone(),
                self.to_send_fwd,
                self.wire_send,
                self.note_accepted,
            ),
        );
        s.actor(
            ep_on_bridge,
            (
                bridge_slot,
                self.room_id.clone(),
                self.to_bridge_fwd,
                self.lifecycle_run,
            ),
        );
        s.actor(ep_on_rel_cap, (rel_slot, self.room_id.clone(), self.wire_rel_cap));
        s.actor(ep_on_bulk_cap, (bulk_slot, self.room_id, self.wire_bulk_cap));
        Ok(plain_in)
    }
}

// Wiring inputs

#[derive(Inputs)]
struct CryptoDeps {
    cfg: Read<CryptoConfig>,
    store_put: To<Put>,
    store_get: To<Get>,
    store_scan: To<Scan>,
    wire_send: To<WireSendRaw>,
    wire_rel_cap: To<WireCheckRelCap>,
    wire_bulk_cap: To<WireCheckBulkCap>,
    act_self: To<CryptoActCmd>,
    send_fwd_self: To<RoomSendFwd>,
    bridge_fwd_self: To<RoomBridgeFwd>,
    lifecycle_run: To<LifecycleRun>,
    note_accepted: To<NoteAccepted>,
}

// Helpers

fn read_clock_ms(use_wall: bool, mono_origin_ms: i64) -> i64 {
    if use_wall {
        funga_stroma::try_wall_now_ms().unwrap_or(0)
    } else {
        funga_stroma::try_now_ns()
            .ok()
            .and_then(|ns| i64::try_from(ns / 1_000_000).ok())
            .map_or(0, |ms| ms.saturating_sub(mono_origin_ms))
    }
}

async fn draw_rand_32(fail_rand: bool) -> Result<[u8; 32], ()> {
    if fail_rand {
        return Err(());
    }
    let bytes = funga_stroma::random_bytes_async(32).await.map_err(|_| ())?;
    if bytes.len() != 32 {
        return Err(());
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

async fn store_put_versioned<S: funga_stroma::StateKind + Codec>(
    store_put: To<Put>,
    key: String,
    val: &S,
) -> Result<(), String> {
    let encoded = encode_versioned(val);
    match store_put.ask(Put { key, val: encoded }).await {
        Ok(PutOutcome::Stored) => Ok(()),
        Ok(PutOutcome::Full) => Err("crypto store full".to_string()),
        Ok(PutOutcome::Error(e)) => Err(e),
        Err(e) => Err(format!("crypto store put call failed: {e}")),
    }
}

async fn store_scan_prefix_all(scan: To<Scan>, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
    // Keep each `Scan` reply comfortably below the 8 MiB single-message limit even if an `eq/`
    // equivocation entry lists many peers.
    const PAGE: u32 = 64;
    let mut query = KeyQuery::prefix(prefix);
    let mut all = Vec::new();
    loop {
        let batch = scan
            .ask(Scan {
                query: query.clone(),
                limit: PAGE,
            })
            .await
            .map_err(|e| format!("crypto store scan failed: {e}"))?
            .map_err(|e| format!("crypto store scan error: {e}"))?;
        let n = batch.len();
        let last = batch.last().map(|(k, _)| k.clone());
        all.extend(batch);
        if n < PAGE as usize {
            break;
        }
        if let Some(lk) = last {
            query = query.after(&lk);
        } else {
            break;
        }
    }
    Ok(all)
}

fn bump_room_counter(st: &mut CryptoCoreState, room_id: &str, c: RefusalCounter) {
    if let Some(rs) = st.rooms.get_mut(room_id) {
        rs.counters.bump(c);
    } else if let Some(rs) = st.rooms.values_mut().next() {
        rs.counters.bump(c);
    }
}

fn mount_room_endpoint(
    room_id: &RoomId,
    inst: &str,
    cache: &mut CryptoLocalCache,
    deps: &CryptoDeps,
    ctx: &Ctx,
) -> Result<(), String> {
    if cache.plain_emits.contains_key(room_id) {
        return Ok(());
    }
    let ep = RoomEndpointPlugin {
        room_id: room_id.clone(),
        inst: inst.to_string(),
        to_send_fwd: deps.send_fwd_self,
        to_bridge_fwd: deps.bridge_fwd_self,
        wire_send: deps.wire_send,
        wire_rel_cap: deps.wire_rel_cap,
        wire_bulk_cap: deps.wire_bulk_cap,
        lifecycle_run: deps.lifecycle_run,
        note_accepted: deps.note_accepted,
    };
    let (h, emit) = ctx
        .mount(ep, inst)
        .map_err(|e| format!("mounting crypto room endpoint `{inst}` failed: {e}"))?;
    cache.plain_emits.insert(room_id.clone(), emit);
    cache.room_handles.insert(room_id.clone(), h);
    Ok(())
}

// Derived public and debug exports (no secrets, no plaintext)

fn derive_public_info(st: Watch<CryptoCoreState>) -> Out<CryptoPublicInfo> {
    let mut eq_peers = BTreeMap::new();
    let mut eq_counts = BTreeMap::new();
    for (rid, rs) in &st.rooms {
        eq_peers.insert(rid.clone(), rs.key_equivocation_peers.clone());
        eq_counts.insert(rid.clone(), rs.key_equivocations);
    }
    CryptoPublicInfo {
        peer_id: st.peer_id.clone(),
        enc_epoch: st.enc_epoch,
        enc_pk: st.enc_pk,
        current_ka: st.current_ka.clone(),
        key_equivocation_peers: eq_peers,
        key_equivocations: eq_counts,
    }
}

fn derive_debug_state(st: Watch<CryptoCoreState>) -> Out<CryptoDebugState> {
    let mut kn = BTreeMap::new();
    let mut adv_seen = BTreeMap::new();
    let mut adv_answered = BTreeMap::new();
    let mut counters = BTreeMap::new();
    let mut eq_peers = BTreeMap::new();
    let mut intro_last = BTreeMap::new();
    let mut verify = BTreeMap::new();
    let mut sealed_count = BTreeMap::new();
    for (rid, rs) in &st.rooms {
        kn.insert(
            rid.clone(),
            rs.kn.iter().map(|(p, &(e, enc))| (p.clone(), e, enc)).collect(),
        );
        adv_seen.insert(
            rid.clone(),
            rs.adv_seen.iter().map(|(p, &(i, c))| (p.clone(), i, c)).collect(),
        );
        adv_answered.insert(
            rid.clone(),
            rs.adv_answered.iter().map(|(p, &t)| (p.clone(), t)).collect(),
        );
        counters.insert(rid.clone(), rs.counters);
        eq_peers.insert(rid.clone(), rs.key_equivocation_peers.clone());
        intro_last.insert(rid.clone(), st.intro_last);
        verify.insert(rid.clone(), (st.verify_window_start, st.verify_units_used));
        sealed_count.insert(rid.clone(), rs.sealed_count);
    }
    CryptoDebugState {
        peer_id: st.peer_id.clone(),
        enc_epoch: st.enc_epoch,
        kn,
        adv_seen,
        adv_answered,
        counters,
        key_equivocation_peers: eq_peers,
        intro_last,
        verify,
        sealed_count,
        store_corrupt: st.store_corrupt.clone(),
    }
}

// Hydration and boot

async fn ensure_hydrated(
    st: &mut CryptoCoreState,
    cache: &mut CryptoLocalCache,
    deps: &CryptoDeps,
    ctx: &Ctx,
) -> Result<(), String> {
    if cache.booted {
        return Ok(());
    }
    let cfg = deps.cfg.get().ok().flatten().unwrap_or_default();
    st.use_wall_clock = cfg.use_wall_clock;
    st.mono_origin_ms = cfg.mono_origin_ms;
    st.adv_min_ms = cfg.adv_min_ms;
    st.intro_min_ms = cfg.intro_min_ms;
    st.verify_max = cfg.verify_max;
    st.proof_max = cfg.proof_max;
    st.key_announce_period_ms = cfg.key_announce_period_ms;
    st.halt_on_corrupt = cfg.halt_on_corrupt;
    st.mutant_code = cfg.mutant_code;

    let boot_now = read_clock_ms(st.use_wall_clock, st.mono_origin_ms);

    // 1. Load or generate durable identity
    let raw_id = if st.halt_on_corrupt {
        read_versioned::<PersistedIdentity>(deps.store_get, KEY_IDENTITY).await
    } else {
        read_versioned_soft::<PersistedIdentity>(deps.store_get, KEY_IDENTITY).await
    }
    .map_err(|e| format!("corrupt crypto identity: {e}"))?;

    match raw_id {
        Some(pid) => {
            st.peer_id = pid.peer_id;
            st.sign_sk = pid.sign_sk;
            st.sign_pk = pid.sign_pk;
            st.enc_epoch = pid.enc_epoch;
            st.enc_sk = pid.enc_sk;
            st.enc_pk = pid.enc_pk;
        }
        None => {
            let r_sign = draw_rand_32(st.fail_rand)
                .await
                .map_err(|()| "randomness grant failed during identity creation".to_string())?;
            let r_enc = draw_rand_32(st.fail_rand)
                .await
                .map_err(|()| "randomness grant failed during enc key creation".to_string())?;
            let keys = generate_identity(&cfg.peer_id, r_sign, r_enc);
            let rec = PersistedIdentity {
                peer_id: keys.peer_id.clone(),
                sign_sk: keys.sign_sk,
                sign_pk: keys.sign_pk,
                enc_epoch: 0,
                enc_sk: keys.enc_sk,
                enc_pk: keys.enc_pk,
            };
            store_put_versioned(deps.store_put, KEY_IDENTITY.to_string(), &rec).await?;
            st.peer_id = rec.peer_id;
            st.sign_sk = rec.sign_sk;
            st.sign_pk = rec.sign_pk;
            st.enc_epoch = rec.enc_epoch;
            st.enc_sk = rec.enc_sk;
            st.enc_pk = rec.enc_pk;
        }
    }

    st.current_ka = sign_key_announce(&st.sign_sk, &st.peer_id, st.enc_epoch, st.enc_pk)
        .map_err(|e| format!("signing own KeyAnnounce failed: {e}"))?;

    // 2. Load durable monotonic sealed_count (global + per-room)
    let sc_opt = if st.halt_on_corrupt {
        read_versioned::<PersistedSealedCount>(deps.store_get, KEY_SEALED_COUNT).await
    } else {
        read_versioned_soft::<PersistedSealedCount>(deps.store_get, KEY_SEALED_COUNT).await
    }
    .map_err(|e| format!("corrupt sealed_count entry: {e}"))?;
    if let Some(sc) = sc_opt {
        st.sealed_count = st.sealed_count.max(sc.count);
    }
    let rsc_rows = store_scan_prefix_all(deps.store_scan, PREFIX_RSC).await?;
    for (k, v) in rsc_rows {
        let Some(rid) = k.strip_prefix(PREFIX_RSC) else {
            continue;
        };
        let sc: PersistedSealedCount = if st.halt_on_corrupt {
            decode_versioned_or_halt::<PersistedSealedCount>(&k, &v)
                .map_err(|e| format!("corrupt room sealed_count entry: {e}"))?
        } else {
            decode_versioned::<PersistedSealedCount>(&k, &v)
                .map_err(|e| format!("corrupt room sealed_count entry: {e}"))?
        };
        let rs = st.rooms.entry(rid.to_string()).or_default();
        rs.sealed_count = rs.sealed_count.max(sc.count);
    }

    // 3. Reload durable `kn/` and `adv/` entries
    let kn_rows = store_scan_prefix_all(deps.store_scan, PREFIX_KN).await?;
    for (k, v) in kn_rows {
        let Some((rid, peer)) = parse_two_part_key(PREFIX_KN, &k) else {
            continue;
        };
        let entry: PersistedKnEntry = if st.halt_on_corrupt {
            decode_versioned_or_halt::<PersistedKnEntry>(&k, &v).map_err(|e| format!("corrupt kn entry: {e}"))?
        } else {
            decode_versioned::<PersistedKnEntry>(&k, &v).map_err(|e| format!("corrupt kn entry: {e}"))?
        };
        let rs = st.rooms.entry(rid.to_string()).or_default();
        let cur = rs.kn.get(peer).copied();
        if cur.is_none_or(|(ce, _)| entry.epoch > ce) {
            rs.kn.insert(peer.to_string(), (entry.epoch, entry.enc));
        }
    }

    let adv_rows = store_scan_prefix_all(deps.store_scan, PREFIX_ADV).await?;
    for (k, v) in adv_rows {
        let Some((rid, peer)) = parse_two_part_key(PREFIX_ADV, &k) else {
            continue;
        };
        let entry: PersistedAdvSeen = if st.halt_on_corrupt {
            decode_versioned_or_halt::<PersistedAdvSeen>(&k, &v).map_err(|e| format!("corrupt adv_seen entry: {e}"))?
        } else {
            decode_versioned::<PersistedAdvSeen>(&k, &v).map_err(|e| format!("corrupt adv_seen entry: {e}"))?
        };
        let rs = st.rooms.entry(rid.to_string()).or_default();
        rs.adv_seen.insert(peer.to_string(), (entry.inc, entry.ctr));
        if let Some(ans_ms) = entry.answered_ms {
            rs.adv_answered.insert(peer.to_string(), ans_ms);
        }
    }

    let eq_rows = store_scan_prefix_all(deps.store_scan, PREFIX_EQ).await?;
    for (k, v) in eq_rows {
        let Some(rid) = k.strip_prefix(PREFIX_EQ) else {
            continue;
        };
        let entry: PersistedEquivocations = if st.halt_on_corrupt {
            decode_versioned_or_halt::<PersistedEquivocations>(&k, &v).map_err(|e| format!("corrupt eq entry: {e}"))?
        } else {
            decode_versioned::<PersistedEquivocations>(&k, &v).map_err(|e| format!("corrupt eq entry: {e}"))?
        };
        let rs = st.rooms.entry(rid.to_string()).or_default();
        rs.key_equivocations = rs.key_equivocations.max(entry.count);
        for p in entry.peers {
            if !rs.key_equivocation_peers.contains(&p) {
                rs.key_equivocation_peers.push(p);
            }
        }
        rs.key_equivocation_peers.sort();
    }

    // Both in-place and cold restarts clear volatile rows after loading durable rows.
    // Introduction rate limit (`intro_last`) and verification budget (`verify_*`) are shared
    // client-wide across all rooms. Preserve `rs.adv_ctr` across an in-place restart of `"crypto"`
    // alone because sibling `room-*` did not bump its durable `inc`; `rs.adv_ctr` resets to 0 only
    // when `inc` advances in `SyncRoomMeta`.
    st.intro_last = -1_000_000;
    st.verify_window_start = boot_now;
    st.verify_units_used = 0;
    for rs in st.rooms.values_mut() {
        rs.counters = RefusalCounters::default();
    }

    // 4. On restart, re-mount every previously registered room endpoint so provisional handles rebind.
    let existing_rooms: Vec<(RoomId, String)> = st
        .rooms
        .iter()
        .filter(|(_, rs)| !rs.inst.is_empty())
        .map(|(rid, rs)| (rid.clone(), rs.inst.clone()))
        .collect();
    for (rid, inst) in existing_rooms {
        mount_room_endpoint(&rid, &inst, cache, deps, ctx)?;
    }

    // 5. Mount periodic `KeyAnnounce` timer with `Setup::every` so stepped runtimes settle cleanly
    // without pending one-shots.
    if st.key_announce_period_ms > 0 && cache.key_announce_handle.is_none() {
        let plugin = PeriodicKeyAnnouncePlugin {
            period: Duration::from_millis(st.key_announce_period_ms),
            act_self: deps.act_self,
        };
        let (h, ()) = ctx
            .mount(plugin, "key_announce")
            .map_err(|e| format!("mounting periodic key_announce timer failed: {e}"))?;
        cache.key_announce_handle = Some(h);
    }

    st.hydrated = true;
    cache.booted = true;
    Ok(())
}

// Protocol helpers

/// Apply the epoch rule for an already signature-verified `KeyAnnounce`: accept strictly greater
/// epochs, keep the first key and record equivocation on a differing same-epoch key.
/// When `allow_insert_unknown` is true (verified `Introduction`, `invite.card`, `join.ka`),
/// an unknown peer is inserted into `kn`; when false (bare `KeyAnnounce`), unknown peers are ignored.
async fn apply_verified_ka(
    st: &mut CryptoCoreState,
    room_id: &str,
    ka: &KeyAnnounce,
    allow_insert_unknown: bool,
    deps: &CryptoDeps,
) -> Result<(), String> {
    let existing = st.rooms.get(room_id).and_then(|rs| rs.kn.get(&ka.owner).copied());
    match existing {
        None => {
            if !allow_insert_unknown {
                return Ok(());
            }
            let rec = PersistedKnEntry {
                epoch: ka.epoch,
                enc: ka.enc,
            };
            store_put_versioned(deps.store_put, kn_key(room_id, &ka.owner), &rec).await?;
            if let Some(rs) = st.rooms.get_mut(room_id) {
                rs.kn.insert(ka.owner.clone(), (ka.epoch, ka.enc));
            }
        }
        Some((cur_epoch, cur_enc)) => {
            if ka.epoch > cur_epoch {
                let rec = PersistedKnEntry {
                    epoch: ka.epoch,
                    enc: ka.enc,
                };
                store_put_versioned(deps.store_put, kn_key(room_id, &ka.owner), &rec).await?;
                if let Some(rs) = st.rooms.get_mut(room_id) {
                    rs.kn.insert(ka.owner.clone(), (ka.epoch, ka.enc));
                }
            } else if ka.epoch == cur_epoch && ka.enc != cur_enc {
                // Same-epoch key equivocation: keep the first key, count it, and durably record the owner.
                let mut persist_rec: Option<PersistedEquivocations> = None;
                if let Some(rs) = st.rooms.get_mut(room_id) {
                    rs.counters.bump(RefusalCounter::KeyEquivocation);
                    rs.key_equivocations = rs.key_equivocations.saturating_add(1);
                    if !rs.key_equivocation_peers.contains(&ka.owner) {
                        rs.key_equivocation_peers.push(ka.owner.clone());
                        rs.key_equivocation_peers.sort();
                    }
                    persist_rec = Some(PersistedEquivocations {
                        count: rs.key_equivocations,
                        peers: rs.key_equivocation_peers.clone(),
                    });
                    if st.mutant_code == CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION {
                        rs.kn.insert(ka.owner.clone(), (ka.epoch, ka.enc));
                    }
                }
                if let Some(rec) = persist_rec {
                    store_put_versioned(deps.store_put, eq_key(room_id), &rec).await?;
                }
            }
        }
    }
    Ok(())
}

/// Send our own `Introduction` to `dst` under the global `intro_min_ms` rate limit.
/// Suppressed introductions are dropped silently without incrementing any refusal counter.
async fn try_send_introduction(st: &mut CryptoCoreState, room_id: &str, dst: &str, ask: bool, deps: &CryptoDeps) {
    let proof = st
        .rooms
        .get(room_id)
        .map(|rs| rs.my_admission_proof.clone())
        .unwrap_or_default();
    let now = read_clock_ms(st.use_wall_clock, st.mono_origin_ms);
    if st.mutant_code != CRYPTO_MUTANT_EXTRA_INTRO_FLOOD && now.saturating_sub(st.intro_last) < st.intro_min_ms {
        return;
    }
    let Ok(payload) = pack_introduction_wire(&st.sign_sk, &st.current_ka, ask, &proof) else {
        return;
    };
    let env = Envelope {
        v: PROTOCOL_VERSION,
        room: room_id.to_string(),
        dst: dst.to_string(),
        src: st.peer_id.clone(),
        class: FrameClass::Rel,
        sealed_body: payload,
    };
    if let Ok(NetSendOutcome::Accepted) = deps.wire_send.ask(WireSendRaw { env }).await {
        st.intro_last = now;
    }
}

/// Decide step for sealing a frame: validates `kn`, stamps monotonic `adv_ctr`,
/// advances `sealed_count`, and seals the `Envelope` in memory so `CryptoCoreState` commits
/// before any outbound `wire_send.ask(...)` runs (preventing counter rollback on restart).
async fn prepare_seal(
    st: &mut CryptoCoreState,
    room_id: &str,
    dst: &str,
    mut body: FrameBody,
    stamp_advert_ctr: bool,
    deps: &CryptoDeps,
) -> PreparedSend {
    let known_entry = st.rooms.get(room_id).and_then(|rs| rs.kn.get(dst).copied());
    let Some((dst_epoch, dst_enc)) = known_entry else {
        bump_room_counter(st, room_id, RefusalCounter::NoKey);
        let proof = st
            .rooms
            .get(room_id)
            .map(|rs| rs.my_admission_proof.clone())
            .unwrap_or_default();
        let now = read_clock_ms(st.use_wall_clock, st.mono_origin_ms);
        if st.mutant_code != CRYPTO_MUTANT_EXTRA_INTRO_FLOOD && now.saturating_sub(st.intro_last) < st.intro_min_ms {
            return PreparedSend::Immediate(NetSendOutcome::Accepted);
        }
        let Ok(payload) = pack_introduction_wire(&st.sign_sk, &st.current_ka, false, &proof) else {
            return PreparedSend::Immediate(NetSendOutcome::Accepted);
        };
        let env = Envelope {
            v: PROTOCOL_VERSION,
            room: room_id.to_string(),
            dst: dst.to_string(),
            src: st.peer_id.clone(),
            class: FrameClass::Rel,
            sealed_body: payload,
        };
        return PreparedSend::SendIntro {
            room_id: room_id.to_string(),
            env,
            now,
        };
    };

    if stamp_advert_ctr
        && let FrameBody::Advert {
            ref mut inc,
            ref mut ctr,
            ..
        } = body
        && let Some(rs) = st.rooms.get_mut(room_id)
    {
        rs.adv_ctr = rs.adv_ctr.saturating_add(1);
        // Ensure stale pre-ModRestart wire_outbox Adverts never stamp a new rs.adv_ctr under an older inc.
        *inc = (*inc).max(rs.inc).max(1);
        *ctr = rs.adv_ctr;
    }

    let Ok(ephem_ikm) = draw_rand_32(st.fail_rand).await else {
        bump_room_counter(st, room_id, RefusalCounter::NoRand);
        return PreparedSend::Immediate(NetSendOutcome::Disconnected);
    };

    let next_sc = st.sealed_count.saturating_add(1);
    #[cfg(feature = "symbolic-wire")]
    {
        if store_put_versioned(
            deps.store_put,
            KEY_SEALED_COUNT.to_string(),
            &PersistedSealedCount { count: next_sc },
        )
        .await
        .is_err()
        {
            return PreparedSend::Immediate(NetSendOutcome::Disconnected);
        }
    }
    #[cfg(not(feature = "symbolic-wire"))]
    {
        let _ = deps;
    }
    st.sealed_count = next_sc;

    let Ok(env) = seal_frame(SealArgs {
        src_sk: &st.sign_sk,
        room: room_id,
        src: &st.peer_id,
        dst,
        dst_epoch,
        dst_enc: &dst_enc,
        sealed_ctr: next_sc,
        body: &body,
        ephem_ikm,
        mutant_code: st.mutant_code,
    }) else {
        return PreparedSend::Immediate(NetSendOutcome::Disconnected);
    };

    #[cfg(not(feature = "symbolic-wire"))]
    if let Some(rs) = st.rooms.get_mut(room_id) {
        rs.sealed_count = rs.sealed_count.saturating_add(1);
    }

    PreparedSend::Send {
        room_id: room_id.to_string(),
        env,
        count_sealed: true,
    }
}

/// Stateless actor (outside `CryptoCoreState` group) driving lifecycle `KeyAnnounce` and
/// `Advert` pairs one recipient at a time so each `Advert` commits `adv_ctr` before
/// `wire_send.ask(...)` transmits it.
async fn on_lifecycle_runner(
    msg: In<LifecycleRun>,
    prep: To<PrepareLifecycleStep>,
    wire_send: To<WireSendRaw>,
    note_accepted: To<NoteAccepted>,
    lifecycle_self: To<LifecycleRun>,
) -> Reply<()> {
    let mut retry_rooms: Vec<(RoomId, Vec<PeerId>, bool)> = Vec::new();
    for (room_id, targets, include_advert) in msg.into_inner().rooms {
        let mut retry_targets: Vec<PeerId> = Vec::new();
        for dst in targets {
            let ka_env = match prep
                .ask(PrepareLifecycleStep::KeyAnnounce {
                    room_id: room_id.clone(),
                    dst: dst.clone(),
                })
                .await
            {
                Ok(Some(env)) => env,
                Ok(None) => continue,
                Err(CallError::Full) => {
                    retry_targets.push(dst);
                    continue;
                }
                Err(_) => continue,
            };
            let res = wire_send.ask(WireSendRaw { env: ka_env }).await;
            if matches!(res, Err(CallError::Full)) {
                retry_targets.push(dst);
                continue;
            }
            if include_advert && matches!(res, Ok(NetSendOutcome::Accepted)) {
                let adv_env = match prep
                    .ask(PrepareLifecycleStep::Advert {
                        room_id: room_id.clone(),
                        dst: dst.clone(),
                    })
                    .await
                {
                    Ok(Some(env)) => env,
                    Ok(None) => continue,
                    Err(CallError::Full) => {
                        retry_targets.push(dst);
                        continue;
                    }
                    Err(_) => continue,
                };
                let out = wire_send.ask(WireSendRaw { env: adv_env }).await;
                if matches!(out, Err(CallError::Full)) {
                    retry_targets.push(dst);
                    continue;
                }
                if matches!(out, Ok(NetSendOutcome::Accepted)) {
                    #[cfg(feature = "symbolic-wire")]
                    {
                        let _ = note_accepted
                            .ask(NoteAccepted::Sealed {
                                room_id: room_id.clone(),
                            })
                            .await;
                    }
                    #[cfg(not(feature = "symbolic-wire"))]
                    {
                        let _ = &note_accepted;
                    }
                }
            }
        }
        if !retry_targets.is_empty() {
            retry_rooms.push((room_id, retry_targets, include_advert));
        }
    }
    if !retry_rooms.is_empty() {
        let _ = funga_stroma::after(
            "crypto_lifecycle_retry",
            Duration::from_millis(20),
            lifecycle_self,
            LifecycleRun { rooms: retry_rooms },
        );
    }
    Reply(())
}

// Inbound wire pipeline

async fn handle_inbound_envelope(
    env: Envelope,
    st: &mut CryptoCoreState,
    cache: &mut CryptoLocalCache,
    deps: &CryptoDeps,
) {
    let known_rooms: Vec<RoomId> = st.rooms.keys().cloned().collect();
    let parsed = parse_and_open_inbound(
        &env,
        &st.peer_id,
        st.enc_epoch,
        &st.enc_sk,
        &known_rooms,
        st.mutant_code,
    );

    match parsed {
        ParsedInbound::BadVersion => {
            bump_room_counter(st, &env.room, RefusalCounter::BadVersion);
        }
        ParsedInbound::Misrouted => {
            bump_room_counter(st, &env.room, RefusalCounter::Misrouted);
        }
        ParsedInbound::BadFrameSig => {
            bump_room_counter(st, &env.room, RefusalCounter::BadFrameSig);
        }
        ParsedInbound::Undecryptable => {
            bump_room_counter(st, &env.room, RefusalCounter::Undecryptable);
            // Answer an unopenable frame with our own Introduction (ask=false) under the global limit.
            try_send_introduction(st, &env.room, &env.src, false, deps).await;
        }
        ParsedInbound::KeyAnnounce(ka) => {
            if ka.owner != env.src || !verify_key_announce(&ka) {
                bump_room_counter(st, &env.room, RefusalCounter::BadFrameSig);
                return;
            }
            let _ = apply_verified_ka(st, &env.room, &ka, false, deps).await;
        }
        ParsedInbound::Introduction { ka, ask, proof, sig } => {
            if ka.owner != env.src {
                bump_room_counter(st, &env.room, RefusalCounter::BadFrameSig);
                return;
            }
            if proof.len() > st.proof_max as usize {
                bump_room_counter(st, &env.room, RefusalCounter::BadProof);
                return;
            }
            // Charge the global client-wide verification budget before cryptographic verification.
            let now = read_clock_ms(st.use_wall_clock, st.mono_origin_ms);
            let cost = 1u64.saturating_add((proof.len() as u64).saturating_mul(2));
            let verify_max = st.verify_max;
            if now.saturating_sub(st.verify_window_start) >= 1_000 {
                st.verify_window_start = now;
                st.verify_units_used = 0;
            }
            if st.verify_units_used.saturating_add(cost) > verify_max {
                bump_room_counter(st, &env.room, RefusalCounter::IntroRateLimited);
                return;
            }
            st.verify_units_used = st.verify_units_used.saturating_add(cost);

            if !verify_key_announce(&ka) || !verify_intro_sig(&ka, ask, &sig) {
                bump_room_counter(st, &env.room, RefusalCounter::BadFrameSig);
                return;
            }
            let founders = st
                .rooms
                .get(&env.room)
                .map(|rs| rs.founders.clone())
                .unwrap_or_default();
            if !verify_intro_proof(&env.room, &founders, &ka.owner, &proof, st.proof_max as usize) {
                bump_room_counter(st, &env.room, RefusalCounter::BadProof);
                return;
            }

            let was_unknown = st.rooms.get(&env.room).is_none_or(|rs| !rs.kn.contains_key(&ka.owner));

            if apply_verified_ka(st, &env.room, &ka, true, deps).await.is_err() {
                return;
            }

            // Build signed link events in key order `(lam, sender, seq)` with their proof prefix.
            if !proof.is_empty()
                && let Some(emit) = cache.plain_emits.get(&env.room).copied()
            {
                let mut indexed_events: Vec<((u64, PeerId, u64), Event)> = Vec::with_capacity(proof.len());
                for (i, link) in proof.iter().enumerate() {
                    let prefix = proof.get(0..i).map_or_else(Vec::new, |s| s.to_vec());
                    let ev = Event {
                        hdr: link.hdr.clone(),
                        body: None,
                        body_hash: Vec::new(),
                        sig: link.sig.clone(),
                        proof: prefix,
                        nb: false,
                    };
                    indexed_events.push(((link.hdr.lam, link.hdr.sender.clone(), link.hdr.seq), ev));
                }
                indexed_events.sort_by(|a, b| a.0.cmp(&b.0));
                let evs: Vec<Event> = indexed_events.into_iter().map(|(_, e)| e).collect();
                let checks: Vec<EventCryptoCheck> = evs
                    .iter()
                    .map(|_| EventCryptoCheck {
                        nb_bad_kind: false,
                        sig_ok: true,
                        proof_ok: true,
                        card_ka_ok: true,
                        from_verified_intro: true,
                    })
                    .collect();
                let _ = emit.emit(CryptoPlainIn {
                    src: env.src.clone(),
                    body: FrameBody::Events { evs, more: false },
                    event_checks: checks,
                    is_intro_links: true,
                });
            }

            // Answer with our own Introduction (ask=false) iff the owner was unknown or `ask` was true.
            if was_unknown || ask || st.mutant_code == CRYPTO_MUTANT_EXTRA_INTRO_FLOOD {
                try_send_introduction(st, &env.room, &ka.owner, false, deps).await;
            }
        }
        ParsedInbound::Opened { body } => match body {
            FrameBody::Events { evs, more } => {
                let founders = st
                    .rooms
                    .get(&env.room)
                    .map(|rs| rs.founders.clone())
                    .unwrap_or_default();
                let proof_max = st.proof_max as usize;
                let mut kept_evs = Vec::with_capacity(evs.len());
                let mut checks = Vec::with_capacity(evs.len());
                for ev in evs {
                    // `nb == true` on non-text counts as `bad_frame_sig`; bad signature counts as `bad_event_sig`.
                    if ev.nb && ev.hdr.kind != EventKind::Text {
                        bump_room_counter(st, &env.room, RefusalCounter::BadFrameSig);
                        continue;
                    }
                    if !verify_event_sig(&env.room, &ev) {
                        bump_room_counter(st, &env.room, RefusalCounter::BadEventSig);
                        continue;
                    }
                    let (proof_ok, card_ka_ok) = match ev.hdr.kind {
                        EventKind::Invite => {
                            let ck = match (&ev.hdr.tgt, &ev.hdr.card) {
                                (Some(tgt), Some(c)) => &c.owner == tgt && verify_key_announce(c),
                                _ => false,
                            };
                            let po = ck && verify_event_proof(&env.room, &founders, &ev, proof_max);
                            (po, ck)
                        }
                        EventKind::Join => {
                            let ck = match &ev.hdr.ka {
                                Some(k) => k.owner == ev.hdr.sender && verify_key_announce(k),
                                None => false,
                            };
                            let po = ck && verify_event_proof(&env.room, &founders, &ev, proof_max);
                            (po, ck)
                        }
                        EventKind::Text | EventKind::Leave => (true, true),
                    };
                    kept_evs.push(ev);
                    checks.push(EventCryptoCheck {
                        nb_bad_kind: false,
                        sig_ok: true,
                        proof_ok,
                        card_ka_ok,
                        from_verified_intro: false,
                    });
                }
                if !kept_evs.is_empty()
                    && let Some(emit) = cache.plain_emits.get(&env.room).copied()
                {
                    let _ = emit.emit(CryptoPlainIn {
                        src: env.src,
                        body: FrameBody::Events { evs: kept_evs, more },
                        event_checks: checks,
                        is_intro_links: false,
                    });
                }
            }
            FrameBody::Advert {
                vc,
                back,
                inc,
                ctr,
                need_body,
            } => {
                // Inbound advert checks: require known sender, strictly increasing (inc, ctr), and rate limit.
                let is_known = st.rooms.get(&env.room).is_some_and(|rs| rs.kn.contains_key(&env.src));
                if !is_known {
                    // Unknown sender: answer with Introduction(ask=true), keep no state, stop.
                    try_send_introduction(st, &env.room, &env.src, true, deps).await;
                    return;
                }
                let prev = st
                    .rooms
                    .get(&env.room)
                    .and_then(|rs| rs.adv_seen.get(&env.src).copied())
                    .unwrap_or((0, 0));
                if st.mutant_code != CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT && (inc, ctr) <= prev {
                    // Replay: count replayed_advert and stop without reading the log or replying.
                    bump_room_counter(st, &env.room, RefusalCounter::ReplayedAdvert);
                    return;
                }
                let now = read_clock_ms(st.use_wall_clock, st.mono_origin_ms);
                let rate_limited = st
                    .rooms
                    .get(&env.room)
                    .and_then(|rs| rs.adv_answered.get(&env.src).copied())
                    .is_some_and(|last| now.saturating_sub(last) < st.adv_min_ms);
                if rate_limited {
                    // Rate-limited: count advert_rate_limited without recording adv_seen.
                    bump_room_counter(st, &env.room, RefusalCounter::AdvertRateLimited);
                    return;
                }
                // Durably persist adv_seen[r] := (inc, ctr) before emitting to the room.
                let rec = PersistedAdvSeen {
                    inc,
                    ctr,
                    answered_ms: Some(now),
                };
                if store_put_versioned(deps.store_put, adv_key(&env.room, &env.src), &rec)
                    .await
                    .is_err()
                {
                    return;
                }
                if let Some(rs) = st.rooms.get_mut(&env.room) {
                    rs.adv_seen.insert(env.src.clone(), (inc, ctr));
                    rs.adv_answered.insert(env.src.clone(), now);
                }
                // Forward to the room module to build and send the reply.
                if let Some(emit) = cache.plain_emits.get(&env.room).copied() {
                    let _ = emit.emit(CryptoPlainIn {
                        src: env.src,
                        body: FrameBody::Advert {
                            vc,
                            back,
                            inc,
                            ctr,
                            need_body,
                        },
                        event_checks: Vec::new(),
                        is_intro_links: false,
                    });
                }
            }
            other => {
                if let Some(emit) = cache.plain_emits.get(&env.room).copied() {
                    let _ = emit.emit(CryptoPlainIn {
                        src: env.src,
                        body: other,
                        event_checks: Vec::new(),
                        is_intro_links: false,
                    });
                }
            }
        },
    }
}

// In-WASM microbenchmark

fn run_in_wasm_microbench(iters: u32) -> CryptoMicrobenchResult {
    let n = iters.max(1);
    let (sk_sign, pk_sign) = ed25519_keypair_from_seed([0x11u8; 32]);
    let (sk_enc, pk_enc) = hpke_derive_keypair(&[0x22u8; 32]);
    let info = DOM_FRAME;
    let aad = [0x33u8; 98];
    let pt_small = [0x44u8; 100];
    let msg_128 = [0x55u8; 128];
    let aead_key = [0x66u8; 32];
    let aead_nonce = [0x00u8; 12];
    let aead_aad = [0x77u8; 59];
    let chunk_plain = vec![0x88u8; 65_520];

    let mut enc_sample = [0u8; 32];
    let mut ct_sample = Vec::new();
    let t0 = funga_stroma::try_now_ns().unwrap_or(0);
    for i in 0..n {
        let mut seed = [0x99u8; 32];
        let ib = i.to_le_bytes();
        if let Some(head) = seed.get_mut(0..4) {
            head.copy_from_slice(&ib);
        }
        if let Ok((e, c)) = hpke_seal_base(&pk_enc, info, &aad, &pt_small, seed) {
            enc_sample = e;
            ct_sample = c;
        }
    }
    let hpke_seal_ns = funga_stroma::try_now_ns().unwrap_or(t0).saturating_sub(t0) / u64::from(n);

    let t1 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        let _ = hpke_open_base(&sk_enc, &enc_sample, info, &aad, &ct_sample);
    }
    let hpke_open_ns = funga_stroma::try_now_ns().unwrap_or(t1).saturating_sub(t1) / u64::from(n);

    let mut sig_sample = [0u8; 64];
    let t2 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        sig_sample = ed25519_sign(&sk_sign, &msg_128);
    }
    let ed25519_sign_ns = funga_stroma::try_now_ns().unwrap_or(t2).saturating_sub(t2) / u64::from(n);

    let t3 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        let _ = ed25519_verify_strict(&pk_sign, &msg_128, &sig_sample);
    }
    let ed25519_verify_ns = funga_stroma::try_now_ns().unwrap_or(t3).saturating_sub(t3) / u64::from(n);

    let mut chunk_ct = Vec::new();
    let t4 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        if let Ok(c) = aead_seal(&aead_key, &aead_nonce, &aead_aad, &chunk_plain) {
            chunk_ct = c;
        }
    }
    let aead_64k_seal_ns = funga_stroma::try_now_ns().unwrap_or(t4).saturating_sub(t4) / u64::from(n);

    let t5 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        let _ = aead_open(&aead_key, &aead_nonce, &aead_aad, &chunk_ct);
    }
    let aead_64k_open_ns = funga_stroma::try_now_ns().unwrap_or(t5).saturating_sub(t5) / u64::from(n);

    let t6 = funga_stroma::try_now_ns().unwrap_or(0);
    for _ in 0..n {
        let _ = blake3_hash(&chunk_ct);
    }
    let blake3_64k_ns = funga_stroma::try_now_ns().unwrap_or(t6).saturating_sub(t6) / u64::from(n);

    CryptoMicrobenchResult {
        iters: n,
        hpke_seal_ns,
        hpke_open_ns,
        ed25519_sign_ns,
        ed25519_verify_ns,
        aead_64k_seal_ns,
        aead_64k_open_ns,
        blake3_64k_ns,
    }
}

// Group handlers

async fn on_boot(
    _msg: In<CryptoBootMsg>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<()> {
    if let Err(e) = ensure_hydrated(st, &mut cache, &deps, &ctx).await {
        st.store_corrupt = Some(e);
    }
    Reply(())
}

async fn on_crypto_cmd(
    msg: In<CryptoCmd>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<CryptoCmdOutcome> {
    if let Err(e) = ensure_hydrated(st, &mut cache, &deps, &ctx).await {
        st.store_corrupt = Some(e.clone());
        return Reply(CryptoCmdOutcome::Err(e));
    }
    if let Some(ref err) = st.store_corrupt {
        return Reply(CryptoCmdOutcome::Err(err.clone()));
    }

    match msg.into_inner() {
        CryptoCmd::SyncReady => Reply(CryptoCmdOutcome::Identity {
            peer_id: st.peer_id.clone(),
            ka: st.current_ka.clone(),
        }),
        CryptoCmd::RegisterRoom {
            room_id,
            inst,
            founders,
            peers,
        } => {
            if let Err(e) = mount_room_endpoint(&room_id, &inst, &mut cache, &deps, &ctx) {
                return Reply(CryptoCmdOutcome::Err(e));
            }
            let founder_ids: Vec<PeerId> = founders.iter().map(|f| f.owner.clone()).collect();
            {
                let rs = st.rooms.entry(room_id.clone()).or_default();
                rs.inst = inst;
                rs.founders = founder_ids;
                rs.peers = peers;
                rs.connected = true;
            }
            // Founders are known by definition; only founders are seeded into `kn`.
            for fka in &founders {
                if verify_key_announce(fka) {
                    let already = st.rooms.get(&room_id).is_some_and(|rs| rs.kn.contains_key(&fka.owner));
                    if !already {
                        let rec = PersistedKnEntry {
                            epoch: fka.epoch,
                            enc: fka.enc,
                        };
                        if let Err(e) = store_put_versioned(deps.store_put, kn_key(&room_id, &fka.owner), &rec).await {
                            return Reply(CryptoCmdOutcome::Err(e));
                        }
                        if let Some(rs) = st.rooms.get_mut(&room_id) {
                            rs.kn.insert(fka.owner.clone(), (fka.epoch, fka.enc));
                        }
                    }
                }
            }
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::RegisterContactCard { ka } => {
            if verify_key_announce(&ka) {
                st.contact_cards.insert(ka.owner.clone(), ka);
                Reply(CryptoCmdOutcome::Ok)
            } else {
                Reply(CryptoCmdOutcome::Err("invalid contact card signature".to_string()))
            }
        }
        CryptoCmd::UpdateLink { room_id, connected } => {
            if let Some(rs) = st.rooms.get_mut(&room_id) {
                rs.connected = connected;
            }
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::RotateKey {
            crash_after_decide,
            targets_by_room,
        } => {
            // Decide step: draw 32 random bytes, derive new X25519 pair, bump epoch, and write
            // `(epoch + 1, new_sk)` while overwriting the old secret in one atomic store write.
            let Ok(r_enc) = draw_rand_32(st.fail_rand).await else {
                if let Some(rid) = st.rooms.keys().next().cloned() {
                    bump_room_counter(st, &rid, RefusalCounter::NoRand);
                }
                return Reply(CryptoCmdOutcome::Err("no_rand".to_string()));
            };
            let next_epoch = st.enc_epoch.saturating_add(1);
            let (new_sk, new_pk) = derive_next_enc_key(&st.peer_id, next_epoch, r_enc);
            let Ok(new_ka) = sign_key_announce(&st.sign_sk, &st.peer_id, next_epoch, new_pk) else {
                return Reply(CryptoCmdOutcome::Err("signing rotated KeyAnnounce failed".to_string()));
            };
            let rec = PersistedIdentity {
                peer_id: st.peer_id.clone(),
                sign_sk: st.sign_sk,
                sign_pk: st.sign_pk,
                enc_epoch: next_epoch,
                enc_sk: new_sk,
                enc_pk: new_pk,
            };
            if let Err(e) = store_put_versioned(deps.store_put, KEY_IDENTITY.to_string(), &rec).await {
                return Reply(CryptoCmdOutcome::Err(e));
            }
            // Zeroize old secret key in RAM immediately; old epoch is dead from this instant!
            st.enc_sk.zeroize();
            st.enc_epoch = next_epoch;
            st.enc_sk = new_sk;
            st.enc_pk = new_pk;
            st.current_ka = new_ka;

            if !crash_after_decide {
                // Broadcast in a separate handler after the new key is committed.
                let act_msg = CryptoActCmd::BroadcastAfterRotate { targets_by_room };
                if let Err(CallError::Full) = deps.act_self.try_send(act_msg.clone()) {
                    let _ = funga_stroma::after(
                        "crypto_rotate_bcast_retry",
                        Duration::from_millis(20),
                        deps.act_self,
                        act_msg,
                    );
                }
            }
            Reply(CryptoCmdOutcome::Epoch(next_epoch))
        }
        CryptoCmd::BroadcastLifecycle {
            room_id,
            targets,
            include_advert,
        } => {
            let run = LifecycleRun {
                rooms: vec![(room_id, targets, include_advert)],
            };
            if let Err(CallError::Full) = deps.lifecycle_run.try_send(run.clone()) {
                let _ = funga_stroma::after(
                    "crypto_lifecycle_retry",
                    Duration::from_millis(20),
                    deps.lifecycle_run,
                    run,
                );
            }
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::EquivocateKey {
            room_id,
            fake_enc,
            targets,
        } => {
            let Ok(fake_ka) = sign_key_announce(&st.sign_sk, &st.peer_id, st.enc_epoch, fake_enc) else {
                return Reply(CryptoCmdOutcome::Err("signing equivocation failed".to_string()));
            };
            let Ok(payload) = pack_key_announce_wire(&fake_ka) else {
                return Reply(CryptoCmdOutcome::Err("packing equivocation failed".to_string()));
            };
            for dst in targets {
                let known = st
                    .rooms
                    .get(&room_id)
                    .is_some_and(|rs| rs.connected && rs.kn.contains_key(&dst));
                if dst == st.peer_id || !known {
                    continue;
                }
                let env = Envelope {
                    v: PROTOCOL_VERSION,
                    room: room_id.clone(),
                    dst,
                    src: st.peer_id.clone(),
                    class: FrameClass::Rel,
                    sealed_body: payload.clone(),
                };
                let _ = deps.wire_send.ask(WireSendRaw { env }).await;
            }
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::InjectSignedEvent {
            room_id,
            dst,
            kind,
            text,
        } => {
            let hdr = EventHdr {
                kind,
                sender: st.peer_id.clone(),
                seq: 1,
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
            let body = if kind == EventKind::Text {
                Some(EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: None,
                })
            } else {
                None
            };
            let rand_salt = draw_rand_32(st.fail_rand).await.ok();
            let Ok(ev) = sign_own_event(&room_id, &st.sign_sk, hdr, body, rand_salt) else {
                return Reply(CryptoCmdOutcome::Err("signing injected event failed".to_string()));
            };
            let fb = FrameBody::Events {
                evs: vec![ev],
                more: false,
            };
            match prepare_seal(st, &room_id, &dst, fb, false, &deps).await {
                PreparedSend::Send { env, .. } => {
                    let _ = deps.wire_send.ask(WireSendRaw { env }).await;
                }
                PreparedSend::SendIntro { env, now, .. } => {
                    if let Ok(NetSendOutcome::Accepted) = deps.wire_send.ask(WireSendRaw { env }).await {
                        st.intro_last = now;
                    }
                }
                PreparedSend::Immediate(_) => {}
            }
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::DeliverRaw { env } => {
            handle_inbound_envelope(env, st, &mut cache, &deps).await;
            Reply(CryptoCmdOutcome::Ok)
        }
        CryptoCmd::RunKats => {
            let rep = run_all_kats();
            let checks = rep
                .checks
                .into_iter()
                .map(|c| KatCheckResult {
                    name: c.name,
                    passed: c.passed,
                    detail: c.detail,
                })
                .collect();
            Reply(CryptoCmdOutcome::KatReport {
                all_passed: rep.all_passed,
                checks,
            })
        }
        CryptoCmd::Microbench { iters } => Reply(CryptoCmdOutcome::Microbench(run_in_wasm_microbench(iters))),
        CryptoCmd::SetFailRand { fail } => {
            st.fail_rand = fail;
            Reply(CryptoCmdOutcome::Ok)
        }
    }
}

async fn on_crypto_act(
    msg: In<CryptoActCmd>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<()> {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() {
        return Reply(());
    }
    match msg.into_inner() {
        CryptoActCmd::BroadcastAfterRotate { targets_by_room } => {
            let rooms: Vec<(RoomId, Vec<PeerId>, bool)> = if targets_by_room.is_empty() {
                st.rooms
                    .iter()
                    .filter(|(_, rs)| rs.connected)
                    .map(|(rid, rs)| {
                        let peers = if rs.peers.is_empty() {
                            rs.kn.keys().cloned().collect()
                        } else {
                            rs.peers.clone()
                        };
                        (rid.clone(), peers, true)
                    })
                    .collect()
            } else {
                targets_by_room
                    .into_iter()
                    .map(|(rid, peers)| (rid, peers, true))
                    .collect()
            };
            if !rooms.is_empty() {
                let run = LifecycleRun { rooms };
                if let Err(CallError::Full) = deps.lifecycle_run.try_send(run.clone()) {
                    let _ = funga_stroma::after(
                        "crypto_rotate_lifecycle_retry",
                        Duration::from_millis(20),
                        deps.lifecycle_run,
                        run,
                    );
                }
            }
        }
        CryptoActCmd::PeriodicKeyAnnounce => {
            let rooms: Vec<(RoomId, Vec<PeerId>, bool)> = st
                .rooms
                .iter()
                .filter(|(_, rs)| rs.connected)
                .map(|(rid, rs)| {
                    let peers = if rs.peers.is_empty() {
                        rs.kn.keys().cloned().collect()
                    } else {
                        rs.peers.clone()
                    };
                    (rid.clone(), peers, false)
                })
                .collect();
            if !rooms.is_empty() {
                let run = LifecycleRun { rooms };
                if let Err(CallError::Full) = deps.lifecycle_run.try_send(run.clone()) {
                    let _ = funga_stroma::after(
                        "crypto_periodic_ka_retry",
                        Duration::from_millis(20),
                        deps.lifecycle_run,
                        run,
                    );
                }
            }
        }
    }
    Reply(())
}

async fn on_prepare_lifecycle_step(
    msg: In<PrepareLifecycleStep>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<Option<Envelope>> {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() || st.store_corrupt.is_some() {
        return Reply(None);
    }
    match msg.into_inner() {
        PrepareLifecycleStep::KeyAnnounce { room_id, dst } => {
            let known = st.rooms.get(&room_id).is_some_and(|rs| rs.kn.contains_key(&dst));
            if dst == st.peer_id || !known {
                return Reply(None);
            }
            let Ok(ka_payload) = pack_key_announce_wire(&st.current_ka) else {
                return Reply(None);
            };
            Reply(Some(Envelope {
                v: PROTOCOL_VERSION,
                room: room_id,
                dst,
                src: st.peer_id.clone(),
                class: FrameClass::Rel,
                sealed_body: ka_payload,
            }))
        }
        PrepareLifecycleStep::Advert { room_id, dst } => {
            let Some((vc, need_body, inc)) = st
                .rooms
                .get(&room_id)
                .map(|rs| (rs.vc.clone(), rs.need_body.clone(), rs.inc.max(1)))
            else {
                return Reply(None);
            };
            let adv = FrameBody::Advert {
                vc,
                back: false,
                inc,
                ctr: 0,
                need_body,
            };
            match prepare_seal(st, &room_id, &dst, adv, true, &deps).await {
                PreparedSend::Send { env, .. } => Reply(Some(env)),
                _ => Reply(None),
            }
        }
    }
}

async fn on_note_accepted(
    msg: In<NoteAccepted>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<()> {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() {
        return Reply(());
    }
    match msg.into_inner() {
        NoteAccepted::Sealed { room_id } => {
            #[cfg(feature = "symbolic-wire")]
            if let Some(rs) = st.rooms.get_mut(&room_id) {
                rs.sealed_count = rs.sealed_count.saturating_add(1);
                let rsc = rs.sealed_count;
                let _ =
                    store_put_versioned(deps.store_put, rsc_key(&room_id), &PersistedSealedCount { count: rsc }).await;
            }
            #[cfg(not(feature = "symbolic-wire"))]
            {
                let _ = room_id;
            }
        }
        NoteAccepted::Intro { room_id: _, now } => {
            st.intro_last = now;
        }
    }
    Reply(())
}

async fn on_wire_recv(
    ev: In<WireRecvRaw>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() {
        return;
    }
    if st.store_corrupt.is_some() {
        return;
    }
    handle_inbound_envelope(ev.into_inner().env, st, &mut cache, &deps).await;
}

async fn on_room_send_fwd(
    msg: In<RoomSendFwd>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<PreparedSend> {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() || st.store_corrupt.is_some() {
        return Reply(PreparedSend::Immediate(NetSendOutcome::Disconnected));
    }
    let RoomSendFwd { room_id, req } = msg.into_inner();
    let prep = prepare_seal(st, &room_id, &req.dst, req.body, req.stamp_advert_ctr, &deps).await;
    Reply(prep)
}

fn lookup_invite_card(st: &CryptoCoreState, room_id: &str, tgt: &str) -> Option<KeyAnnounce> {
    if let Some(c) = st.contact_cards.get(tgt) {
        return Some(c.clone());
    }
    #[cfg(feature = "symbolic-wire")]
    {
        let ep = st
            .rooms
            .get(room_id)
            .and_then(|rs| rs.kn.get(tgt).map(|(e, _)| *e))
            .unwrap_or(0);
        Some(crate::suite::default_contact_card(tgt, ep))
    }
    #[cfg(not(feature = "symbolic-wire"))]
    {
        let _ = room_id;
        None
    }
}

async fn on_room_bridge_fwd(
    msg: In<RoomBridgeFwd>,
    st: &mut CryptoCoreState,
    mut cache: Local<CryptoLocalCache>,
    deps: CryptoDeps,
    ctx: Ctx,
) -> Reply<BridgeFwdOut> {
    if ensure_hydrated(st, &mut cache, &deps, &ctx).await.is_err() || st.store_corrupt.is_some() {
        return Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Err(
            "crypto not ready".to_string(),
        )));
    }
    let RoomBridgeFwd { room_id, req } = msg.into_inner();
    match req {
        CryptoRoomBridge::SignOwnEvent { mut hdr, body } => {
            if hdr.kind == EventKind::Join && hdr.ka.is_none() {
                hdr.ka = Some(st.current_ka.clone());
            }
            if hdr.kind == EventKind::Invite
                && hdr.card.is_none()
                && let Some(ref tgt) = hdr.tgt
            {
                // Populate invite.hdr.card from a registered contact card (or known key in symbolic mode).
                let card_opt = lookup_invite_card(st, &room_id, tgt);
                if let Some(c) = card_opt {
                    hdr.card = Some(c);
                } else {
                    return Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Err(
                        "missing out-of-band contact card for invite target".to_string(),
                    )));
                }
            }
            let rand_salt = if hdr.kind == EventKind::Text {
                match draw_rand_32(st.fail_rand).await {
                    Ok(s) => Some(s),
                    Err(()) => {
                        bump_room_counter(st, &room_id, RefusalCounter::NoRand);
                        return Reply(BridgeFwdOut::Ready(CryptoBridgeResp::NoRand));
                    }
                }
            } else {
                None
            };
            match sign_own_event(&room_id, &st.sign_sk, *hdr, body.map(|b| *b), rand_salt) {
                Ok(event) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::SignedEvent {
                    event: Box::new(event),
                })),
                Err(e) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Err(e.to_string()))),
            }
        }
        CryptoRoomBridge::ComputeBodyHash { body } => match compute_body_hash(&body) {
            Ok(bh) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::BodyHash(bh))),
            Err(e) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Err(e.to_string()))),
        },
        CryptoRoomBridge::DrawAttKey { seq } => match draw_rand_32(st.fail_rand).await {
            Ok(r) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::AttKey(draw_att_key(
                &st.peer_id,
                seq,
                r,
            )))),
            Err(()) => {
                bump_room_counter(st, &room_id, RefusalCounter::NoRand);
                Reply(BridgeFwdOut::Ready(CryptoBridgeResp::NoRand))
            }
        },
        CryptoRoomBridge::SealAttChunk {
            ak,
            idx,
            n_chunks,
            plaintext,
            bad_key,
        } => match seal_att_chunk(&ak, &room_id, idx, n_chunks, &plaintext, bad_key) {
            Ok(ct) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Bytes(ct))),
            Err(e) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Err(e.to_string()))),
        },
        CryptoRoomBridge::OpenAttChunk {
            ak,
            idx,
            n_chunks,
            stored,
        } => match open_att_chunk(&ak, &room_id, idx, n_chunks, &stored) {
            Ok(pt) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Bytes(pt))),
            Err(_) => Reply(BridgeFwdOut::Ready(CryptoBridgeResp::BadChunkMac)),
        },
        CryptoRoomBridge::SyncRoomMeta {
            my_admission_proof,
            vc,
            need_body,
            inc,
            is_member_or_left: _,
        } => {
            if let Some(rs) = st.rooms.get_mut(&room_id) {
                rs.my_admission_proof = my_admission_proof;
                rs.vc = vc;
                rs.need_body = need_body;
                if inc > rs.inc {
                    rs.inc = inc;
                    rs.adv_ctr = 0;
                }
            }
            Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Ok))
        }
        CryptoRoomBridge::LearnPeerKey { ka } => {
            if ka.owner != st.peer_id && verify_key_announce(&ka) {
                let _ = apply_verified_ka(st, &room_id, &ka, true, &deps).await;
            }
            Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Ok))
        }
        CryptoRoomBridge::RecordCounter { counter } => {
            bump_room_counter(st, &room_id, counter);
            Reply(BridgeFwdOut::Ready(CryptoBridgeResp::Ok))
        }
        CryptoRoomBridge::EmitLifecycleAnnounce {
            targets,
            include_advert,
        } => Reply(BridgeFwdOut::RunLifecycle {
            room_id,
            targets,
            include_advert,
        }),
    }
}

// Module entry point

#[funga_stroma::module(
    "crypto",
    description = "End-to-end encryption identity, HPKE/AEAD sealing, and signing module",
    memory_soft = 8388608,
    exports = [
        CryptoCmd,
        CryptoPublicInfo,
        CryptoDebugState,
    ],
    export_dynamic = [
        CryptoRoomSend,
        CryptoRoomCheckRelCap,
        CryptoRoomCheckBulkCap,
        CryptoRoomBridge,
        CryptoPlainIn,
    ],
    needs = [
        read(CryptoConfig),
        call(Put),
        call(Get),
        call(Scan),
        call(WireSendRaw),
        call(WireCheckRelCap),
        call(WireCheckBulkCap),
        sub(WireRecvRaw),
        opt_clock,
        opt_random,
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    if s.was_restarted() {
        funga_stroma::log(
            "chat-crypto: restarted in place (reloading durable keys/kn/adv_seen, clearing volatile rows)",
        );
    }

    let cfg = s.import_state::<CryptoConfig>(());
    let store_put = s.import_message::<Put>("main");
    let store_get = s.import_message::<Get>("main");
    let store_scan = s.import_message::<Scan>("main");
    let wire_send = s.import_message::<WireSendRaw>(());
    let wire_rel_cap = s.import_message::<WireCheckRelCap>(());
    let wire_bulk_cap = s.import_message::<WireCheckBulkCap>(());
    let wire_recv = s.import_event::<WireRecvRaw>(());

    // Private core state (never exported: private keys live only here and in the `"crypto\0*"` store).
    let core = s.private_state::<CryptoCoreState>(());
    let pub_info = s.state::<CryptoPublicInfo>(());
    let dbg_state = s.state::<CryptoDebugState>(());

    let cmd = s.message::<CryptoCmd>(());
    let boot_msg = s.private_message::<CryptoBootMsg>(());
    let act_msg = s.private_message::<CryptoActCmd>(());
    let send_fwd = s.private_message::<RoomSendFwd>(());
    let bridge_fwd = s.private_message::<RoomBridgeFwd>(());
    let lifecycle_run = s.private_message::<LifecycleRun>(());
    let prep_lifecycle = s.private_message::<PrepareLifecycleStep>(());
    let note_accepted = s.private_message::<NoteAccepted>(());

    s.actor_to(derive_public_info, core.read_only(), pub_info);
    s.actor_to(derive_debug_state, core.read_only(), dbg_state);
    s.actor(
        on_lifecycle_runner,
        (lifecycle_run, prep_lifecycle, wire_send, note_accepted, lifecycle_run),
    );

    let deps = CryptoDepsWiring {
        cfg,
        store_put,
        store_get,
        store_scan,
        wire_send,
        wire_rel_cap,
        wire_bulk_cap,
        act_self: act_msg,
        send_fwd_self: send_fwd,
        bridge_fwd_self: bridge_fwd,
        lifecycle_run,
        note_accepted,
    };

    s.group(core)
        .local_default::<CryptoLocalCache>()
        .on_with(boot_msg, on_boot, deps)
        .on_with(cmd, on_crypto_cmd, deps)
        .on_with(act_msg, on_crypto_act, deps)
        .on_with(wire_recv, on_wire_recv, deps)
        .on_with(send_fwd, on_room_send_fwd, deps)
        .on_with(bridge_fwd, on_room_bridge_fwd, deps)
        .on_with(prep_lifecycle, on_prepare_lifecycle_step, deps)
        .on_with(note_accepted, on_note_accepted, deps);

    if let Err(CallError::Full) = boot_msg.try_send(CryptoBootMsg) {
        let _ = funga_stroma::after("crypto_boot_retry", Duration::from_millis(20), boot_msg, CryptoBootMsg);
    }
    Ok(())
}
