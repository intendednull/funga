//! JSONL command driver for [`SteppedCluster`].
//!
//! One long-lived `chat-driver` process handles sequential `init` resets (reusing a single
//! `WtEngine` and compiled `StagedModule` across schedules without recompiling) without
//! panicking on malformed inputs or protocol refusals.

use crate::client::{load_crypto_sym_wasm_bytes, sha256_hex};
use crate::stepped::{
    ClassCounter, ClusterConfig, ClusterSnap, EncryptedClusterOpts, InFlightFrame, InjectChunkArgs, InjectClaimArgs,
    InjectKeyAnnounceArgs, LinkSnap, PeerCryptoSnap, PeerSnap, SendAttachmentArgs, SteppedCluster,
};
use chat_proto::blake3::{hex_decode, hex_decode_32, hex_encode};
use chat_proto::sym_wire::SymWirePayload;
use chat_proto::{
    AttAdmissionStatus, AttachmentDesc, BareSignedEvent, CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM,
    CRYPTO_MUTANT_ACCEPT_OLD_KEY, CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT, CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE,
    CRYPTO_MUTANT_ADMIT_STRANGER_EVENT, CRYPTO_MUTANT_EXTRA_INTRO_FLOOD, CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA,
    CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY, CRYPTO_MUTANT_NONE, CRYPTO_MUTANT_SEND_AWAY_BODY, CRYPTO_MUTANT_STORE_AWAY_BODY,
    CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION, CmdOutcome, DisplayRow, Event, EventId, EventKind, FrameBody, KeyAnnounce,
    MUTANT_DOUBLE_PROBE, MUTANT_NONE, MUTANT_PENDING_STALE, MUTANT_PRES_TO_LEFT, MUTANT_REWRITE_LOG,
    MUTANT_STORE_UNVERIFIED, MUTANT_UNREAD_OWN, PeerId, PresenceState, RefusalCounters, RoomId, ShownAttState,
    ShownEntry,
};
use funga_stroma::Codec;
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub fn parse_mutant_name(name: &str) -> Result<u8, String> {
    match name {
        "" | "none" | "clean" => Ok(MUTANT_NONE),
        "double-have" | "have-flood" => Ok(MUTANT_DOUBLE_PROBE),
        "pres-to-left" => Ok(MUTANT_PRES_TO_LEFT),
        "store-unverified" => Ok(MUTANT_STORE_UNVERIFIED),
        "pending-stale" => Ok(MUTANT_PENDING_STALE),
        "unread-own" => Ok(MUTANT_UNREAD_OWN),
        "rewrite-log" => Ok(MUTANT_REWRITE_LOG),
        other => Err(format!("unknown room mutant `{other}`")),
    }
}

pub fn parse_crypto_mutant_name(name: &str) -> Result<u8, String> {
    match name {
        "" | "none" | "clean" => Ok(CRYPTO_MUTANT_NONE),
        "leak-plaintext-body" => Ok(CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY),
        "send-away-body" => Ok(CRYPTO_MUTANT_SEND_AWAY_BODY),
        "store-away-body" => Ok(CRYPTO_MUTANT_STORE_AWAY_BODY),
        "accept-bad-aad-room" => Ok(CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM),
        "accept-replayed-advert" => Ok(CRYPTO_MUTANT_ACCEPT_REPLAYED_ADVERT),
        "accept-old-key" => Ok(CRYPTO_MUTANT_ACCEPT_OLD_KEY),
        "switch-on-equivocation" => Ok(CRYPTO_MUTANT_SWITCH_ON_EQUIVOCATION),
        "admit-stranger-event" => Ok(CRYPTO_MUTANT_ADMIT_STRANGER_EVENT),
        "accept-second-leave" => Ok(CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE),
        "keep-unreadable-quota" => Ok(CRYPTO_MUTANT_KEEP_UNREADABLE_QUOTA),
        "extra-intro-flood" => Ok(CRYPTO_MUTANT_EXTRA_INTRO_FLOOD),
        other => Err(format!("unknown crypto mutant `{other}`")),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct InitConfigJson {
    pub w: Option<u32>,
    pub chunk_max: Option<u64>,
    pub chunk_min: Option<u64>,
    pub n_max: Option<u64>,
    pub att_limit: Option<u64>,
    pub room_quota: Option<u64>,
    pub presence_ttl_ms: Option<i64>,
    pub typing_ttl_ms: Option<i64>,
    pub sweep_ms: Option<u64>,
    pub req_timeout_ms: Option<i64>,
    pub req_timeout_max_ms: Option<i64>,
    pub qr: Option<usize>,
    pub qd: Option<usize>,
    pub qb: Option<usize>,
    pub granted_clock: Option<String>,
    pub charge_const: Option<u64>,
    pub log_entry_max: Option<u64>,
    pub adv_min_ms: Option<i64>,
    pub intro_min_ms: Option<i64>,
    pub verify_max: Option<u64>,
    pub proof_max: Option<u32>,
}

fn default_main_room() -> RoomId {
    "main".to_string()
}

fn default_valid_sig() -> String {
    "valid".to_string()
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DriverCommand {
    Init {
        peers: Vec<PeerId>,
        genesis: Vec<PeerId>,
        seed: u64,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        config: Option<Box<InitConfigJson>>,
    },
    Send {
        peer: PeerId,
        text: String,
        #[serde(default)]
        reply: Option<(PeerId, u64)>,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    Invite {
        peer: PeerId,
        tgt: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    Join {
        peer: PeerId,
        inv: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    Leave {
        peer: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectPostLeave {
        peer: PeerId,
        text: String,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    Disconnect {
        peer: PeerId,
        #[serde(default)]
        room: Option<RoomId>,
    },
    Reconnect {
        peer: PeerId,
        #[serde(default)]
        room: Option<RoomId>,
    },
    CrashRestart {
        peer: PeerId,
    },
    RelayRestart,
    SwapModule {
        peer: PeerId,
    },
    Catchup {
        peer: PeerId,
        target: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    NetList,
    NetDeliver {
        fid: u64,
        #[serde(default)]
        dup: bool,
    },
    NetDrop {
        fid: u64,
    },
    Settle {
        rounds: usize,
    },
    Snap,
    // Extended room commands
    AdvanceMono {
        #[serde(default)]
        peer: Option<PeerId>,
        ms: i64,
    },
    ClockJumpWall {
        peer: PeerId,
        ms: i64,
    },
    Sweep {
        peer: PeerId,
    },
    SetPresence {
        peer: PeerId,
        state: String,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    SetTyping {
        peer: PeerId,
        on: bool,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    SendAttachment {
        peer: PeerId,
        text: String,
        #[serde(default)]
        reply: Option<(PeerId, u64)>,
        data: String,
        chunk_size: u64,
        #[serde(default)]
        name: String,
        #[serde(default)]
        mime: String,
        #[serde(default)]
        bad_key: bool,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectAttClaim {
        peer: PeerId,
        text: String,
        size: u64,
        chunk_size: u64,
        #[serde(default)]
        n_chunks: Option<u64>,
        #[serde(default)]
        root: Option<String>,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    RequestAttachment {
        peer: PeerId,
        id: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    HaveCheck {
        peer: PeerId,
        id: (PeerId, u64),
        holder: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    AttQuotaSet {
        peer: PeerId,
        quota: u64,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    AttFetch {
        peer: PeerId,
        id: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectBadChunk {
        fid: u64,
        mode: String,
    },
    InjectChunk {
        src: PeerId,
        dst: PeerId,
        att: (PeerId, u64),
        i: u32,
        data: String,
        #[serde(default)]
        proof: Vec<String>,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectChunkreq {
        src: PeerId,
        dst: PeerId,
        att: (PeerId, u64),
        #[serde(default)]
        idx: Vec<u32>,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    NetPump {
        src: PeerId,
        dst: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    NetMisroute {
        fid: u64,
        room: RoomId,
    },
    OpenRoom {
        room: RoomId,
        peers: Vec<PeerId>,
        genesis: Vec<PeerId>,
    },
    MarkRead {
        peer: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    // Encrypted mode commands
    RotateKey {
        peer: PeerId,
        #[serde(default)]
        crash: bool,
    },
    EquivocateKey {
        peer: PeerId,
        enc: String,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectKeyannounce {
        src: PeerId,
        dst: PeerId,
        owner: PeerId,
        epoch: u64,
        #[serde(default)]
        enc: Option<String>,
        #[serde(default = "default_valid_sig")]
        sig: String,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    MutateFrame {
        fid: u64,
        mode: String,
    },
    ReplayFrame {
        fid: u64,
    },
    InjectSealed {
        src: PeerId,
        dst: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
        kind: String,
    },
    InjectIntroduction {
        src: PeerId,
        dst: PeerId,
        owner: PeerId,
        proof: String,
        #[serde(default)]
        ask: bool,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    InjectEvent {
        src: PeerId,
        dst: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
        kind: String,
        #[serde(default)]
        text: String,
    },
    SecondLeave {
        peer: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    RequestAwayBody {
        peer: PeerId,
        id: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    SendAwayBody {
        holder: PeerId,
        to: PeerId,
        id: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    ServeAwayChunk {
        holder: PeerId,
        to: PeerId,
        att: (PeerId, u64),
        i: u32,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    SendHeaderOnly {
        holder: PeerId,
        to: PeerId,
        id: (PeerId, u64),
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    SendAttachmentBad {
        peer: PeerId,
        text: String,
        #[serde(default)]
        reply: Option<(PeerId, u64)>,
        data: String,
        chunk_size: u64,
        #[serde(default)]
        name: String,
        #[serde(default)]
        mime: String,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
    AuditAway {
        peer: PeerId,
        #[serde(default = "default_main_room")]
        room: RoomId,
    },
}

#[derive(Debug, Serialize)]
struct AttDescJson {
    root: String,
    size: u64,
    n_chunks: u64,
    chunk_size: u64,
    name: String,
    mime: String,
    key_ref: String,
}

impl AttDescJson {
    fn from_desc(d: &AttachmentDesc) -> Self {
        Self {
            root: hex_encode(&d.root),
            size: d.size,
            n_chunks: d.n_chunks,
            chunk_size: d.chunk_size,
            name: d.name.clone(),
            mime: d.mime.clone(),
            key_ref: d.key_ref.clone(),
        }
    }
}

fn ka_json(ka: &KeyAnnounce) -> Value {
    json!({
        "owner": ka.owner,
        "epoch": ka.epoch,
        "enc": hex_encode(&ka.enc),
        "sig": hex_encode(&ka.sig),
    })
}

fn bare_event_json(b: &BareSignedEvent) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("id".into(), json!([b.hdr.sender, b.hdr.seq]));
    obj.insert("kind".into(), json!(b.hdr.kind.as_str()));
    obj.insert("sender".into(), json!(b.hdr.sender));
    obj.insert("seq".into(), json!(b.hdr.seq));
    obj.insert("lam".into(), json!(b.hdr.lam));
    obj.insert("text".into(), json!(""));
    obj.insert(
        "reply".into(),
        match &b.hdr.reply {
            Some(r) => json!([r.sender, r.seq]),
            None => Value::Null,
        },
    );
    obj.insert(
        "tgt".into(),
        match &b.hdr.tgt {
            Some(t) => json!(t),
            None => Value::Null,
        },
    );
    obj.insert("gen".into(), json!(b.hdr.mem_gen));
    obj.insert("att".into(), Value::Null);
    obj.insert("has_att".into(), json!(false));
    if b.hdr.kind == EventKind::Invite {
        obj.insert("imn".into(), json!(b.hdr.imn));
    }
    if b.hdr.kind == EventKind::Join {
        obj.insert("pl".into(), json!(b.hdr.pl));
        obj.insert("pn".into(), json!(b.hdr.pn));
    }
    if let Some(ref c) = b.hdr.card {
        obj.insert("card".into(), ka_json(c));
    }
    if let Some(ref k) = b.hdr.ka {
        obj.insert("ka".into(), ka_json(k));
    }
    obj.insert("sig".into(), json!(hex_encode(&b.sig)));
    Value::Object(obj)
}

fn relay_proof_link_json(b: &BareSignedEvent) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("sender".into(), json!(b.hdr.sender));
    obj.insert("seq".into(), json!(b.hdr.seq));
    obj.insert("kind".into(), json!(b.hdr.kind.as_str()));
    obj.insert("gen".into(), json!(b.hdr.mem_gen));
    obj.insert("lam".into(), json!(b.hdr.lam));
    obj.insert(
        "tgt".into(),
        match &b.hdr.tgt {
            Some(t) => json!(t),
            None => Value::Null,
        },
    );
    if let Some(ref c) = b.hdr.card {
        obj.insert("card".into(), json!({ "owner": c.owner, "epoch": c.epoch }));
    }
    if let Some(ref k) = b.hdr.ka {
        obj.insert("ka".into(), json!({ "owner": k.owner, "epoch": k.epoch }));
    }
    Value::Object(obj)
}

fn event_summary_json(e: &Event, extended: bool, encrypted: bool) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("id".into(), json!([e.hdr.sender, e.hdr.seq]));
    obj.insert("kind".into(), json!(e.hdr.kind.as_str()));
    obj.insert("sender".into(), json!(e.hdr.sender));
    obj.insert("seq".into(), json!(e.hdr.seq));
    obj.insert("lam".into(), json!(e.hdr.lam));
    if let Some(ref b) = e.body {
        obj.insert("text".into(), json!(b.text));
        if encrypted && !b.salt.is_empty() {
            obj.insert("salt".into(), json!(hex_encode(&b.salt)));
        }
    } else if e.hdr.kind != EventKind::Text && !e.nb {
        // Non-text events carry an empty `text` string; omitting `text` marks a
        // header-only event (`nb: true`).
        obj.insert("text".into(), json!(""));
    }
    obj.insert(
        "reply".into(),
        match &e.hdr.reply {
            Some(r) => json!([r.sender, r.seq]),
            None => Value::Null,
        },
    );
    obj.insert(
        "tgt".into(),
        match &e.hdr.tgt {
            Some(t) => json!(t),
            None => Value::Null,
        },
    );
    obj.insert("gen".into(), json!(e.hdr.mem_gen));
    if extended {
        let att_val = match e.attachment_desc() {
            Some(d) => serde_json::to_value(AttDescJson::from_desc(d)).unwrap_or(Value::Null),
            None => Value::Null,
        };
        obj.insert("att".into(), att_val);
    }
    if encrypted {
        obj.insert("has_att".into(), json!(e.hdr.att));
        if e.nb {
            obj.insert("nb".into(), json!(true));
            if !e.body_hash.is_empty() {
                obj.insert("bh".into(), json!(hex_encode(&e.body_hash)));
            }
        }
        if !e.sig.is_empty() {
            obj.insert("sig".into(), json!(hex_encode(&e.sig)));
        }
        if e.hdr.kind == EventKind::Invite {
            obj.insert("imn".into(), json!(e.hdr.imn));
        }
        if e.hdr.kind == EventKind::Join {
            obj.insert("pl".into(), json!(e.hdr.pl));
            obj.insert("pn".into(), json!(e.hdr.pn));
        }
        if let Some(ref c) = e.hdr.card {
            obj.insert("card".into(), ka_json(c));
        }
        if let Some(ref k) = e.hdr.ka {
            obj.insert("ka".into(), ka_json(k));
        }
        if !e.proof.is_empty() {
            obj.insert(
                "proof".into(),
                Value::Array(e.proof.iter().map(bare_event_json).collect()),
            );
        }
    }
    Value::Object(obj)
}

fn fill_opened_body_json(obj: &mut serde_json::Map<String, Value>, body: &FrameBody, extended: bool, encrypted: bool) {
    match body {
        FrameBody::Events { evs, .. } => {
            obj.insert("kind".into(), json!("Events"));
            obj.insert(
                "evs".into(),
                Value::Array(evs.iter().map(|e| event_summary_json(e, extended, encrypted)).collect()),
            );
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
        }
        FrameBody::Advert {
            vc,
            back,
            inc,
            ctr,
            need_body,
        } => {
            obj.insert("kind".into(), json!("Advert"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), json!(vc));
            obj.insert("back".into(), json!(back));
            if encrypted {
                obj.insert("inc".into(), json!(inc));
                obj.insert("ctr".into(), json!(ctr));
                let nb: Vec<Value> = need_body.iter().map(|id| json!([id.sender, id.seq])).collect();
                obj.insert("need_body".into(), Value::Array(nb));
            }
        }
        FrameBody::Presence {
            inc,
            ctr,
            state,
            typing,
        } => {
            obj.insert("kind".into(), json!("Presence"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
            obj.insert("inc".into(), json!(inc));
            obj.insert("ctr".into(), json!(ctr));
            obj.insert("state".into(), json!(state.as_str()));
            obj.insert(
                "typing".into(),
                match typing {
                    Some(t) => json!({ "on": t.on, "mark": t.mark }),
                    None => Value::Null,
                },
            );
        }
        FrameBody::ChunkReq { att, idx } => {
            obj.insert("kind".into(), json!("ChunkReq"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
            obj.insert("att".into(), json!([att.sender, att.seq]));
            obj.insert("idx".into(), json!(idx));
        }
        FrameBody::Have { att, have } => {
            obj.insert("kind".into(), json!("Have"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
            obj.insert("att".into(), json!([att.sender, att.seq]));
            obj.insert("have".into(), json!(have));
        }
        FrameBody::Chunk { att, i, data, proof } => {
            obj.insert("kind".into(), json!("Chunk"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
            obj.insert("att".into(), json!([att.sender, att.seq]));
            obj.insert("i".into(), json!(i));
            obj.insert("data".into(), json!(hex_encode(data)));
            let proof_hex: Vec<String> = proof.iter().map(|h| hex_encode(h)).collect();
            obj.insert("proof".into(), json!(proof_hex));
        }
    }
}

fn wire_frame_json(
    f: &InFlightFrame,
    extended: bool,
    encrypted: bool,
    peer_enc_epochs: &BTreeMap<PeerId, u64>,
) -> Value {
    let env = &f.envelope;
    let mut obj = serde_json::Map::new();
    obj.insert("fid".into(), json!(f.fid));
    if extended || encrypted {
        obj.insert("room".into(), json!(env.room));
    }
    obj.insert("src".into(), json!(env.src));
    obj.insert("dst".into(), json!(env.dst));
    obj.insert("class".into(), json!(env.class.as_str()));

    if encrypted {
        let size = env.sealed_body.len() as u64;
        obj.insert("v".into(), json!(env.v));
        obj.insert("size".into(), json!(size));
        obj.insert("t".into(), json!(f.t));
        obj.insert("origin".into(), json!(f.origin.as_str()));

        if let Ok(payload) = SymWirePayload::from_bytes(&env.sealed_body) {
            let form = payload.form_str();
            obj.insert("form".into(), json!(form));

            let mut relay_obj = serde_json::Map::new();
            relay_obj.insert("v".into(), json!(env.v));
            relay_obj.insert("room".into(), json!(env.room));
            relay_obj.insert("from".into(), json!(env.src));
            relay_obj.insert("to".into(), json!(env.dst));
            relay_obj.insert("class".into(), json!(env.class.as_str()));
            relay_obj.insert("form".into(), json!(form));
            relay_obj.insert("size".into(), json!(size));
            relay_obj.insert("t".into(), json!(f.t));

            match payload {
                SymWirePayload::KeyAnnounce { ka, malformed } => {
                    relay_obj.insert("owner".into(), json!(ka.owner));
                    relay_obj.insert("epoch".into(), json!(ka.epoch));
                    relay_obj.insert("enc".into(), json!(hex_encode(&ka.enc)));
                    obj.insert("relay".into(), Value::Object(relay_obj));
                    obj.insert("opened".into(), json!(!malformed));
                    obj.insert("kind".into(), json!("KeyAnnounce"));
                    obj.insert("ka".into(), ka_json(&ka));
                    obj.insert("evs".into(), json!([]));
                    obj.insert("vc".into(), Value::Null);
                    obj.insert("back".into(), json!(false));
                }
                SymWirePayload::Introduction {
                    ka,
                    ask,
                    proof,
                    sig,
                    malformed,
                } => {
                    relay_obj.insert("owner".into(), json!(ka.owner));
                    relay_obj.insert("epoch".into(), json!(ka.epoch));
                    relay_obj.insert("enc".into(), json!(hex_encode(&ka.enc)));
                    relay_obj.insert("ask".into(), json!(ask));
                    relay_obj.insert(
                        "proof".into(),
                        Value::Array(proof.iter().map(relay_proof_link_json).collect()),
                    );
                    obj.insert("relay".into(), Value::Object(relay_obj));
                    obj.insert("opened".into(), json!(!malformed));
                    obj.insert("kind".into(), json!("Introduction"));
                    obj.insert("ka".into(), ka_json(&ka));
                    obj.insert("ask".into(), json!(ask));
                    obj.insert(
                        "proof".into(),
                        Value::Array(proof.iter().map(bare_event_json).collect()),
                    );
                    obj.insert("sig".into(), json!(hex_encode(&sig)));
                    obj.insert("evs".into(), json!([]));
                    obj.insert("vc".into(), Value::Null);
                    obj.insert("back".into(), json!(false));
                }
                SymWirePayload::Sealed {
                    sealed_epoch,
                    enc,
                    orig_v,
                    orig_room,
                    orig_src,
                    orig_dst,
                    orig_class,
                    inner_body,
                    corrupted,
                    sig_ok_override,
                    mutant_leak,
                    ..
                } => {
                    if !mutant_leak.is_empty() {
                        relay_obj.insert("leaked_body".into(), json!(mutant_leak));
                    }
                    obj.insert("relay".into(), Value::Object(relay_obj));
                    obj.insert("enc".into(), json!(hex_encode(&enc)));
                    obj.insert("sealed_epoch".into(), json!(sealed_epoch));

                    let aad_matches = env.v == orig_v
                        && env.room == orig_room
                        && env.src == orig_src
                        && env.dst == orig_dst
                        && env.class == orig_class;
                    let opened = !corrupted && aad_matches && peer_enc_epochs.get(&env.dst) == Some(&sealed_epoch);
                    obj.insert("opened".into(), json!(opened));
                    if opened {
                        obj.insert("sig_ok".into(), json!(sig_ok_override.unwrap_or(true)));
                    }
                    fill_opened_body_json(&mut obj, &inner_body, extended, encrypted);
                }
                SymWirePayload::BadForm { .. } => {
                    obj.insert("relay".into(), Value::Object(relay_obj));
                    obj.insert("opened".into(), json!(false));
                }
            }
        } else {
            obj.insert("form".into(), json!("sealed"));
            obj.insert("opened".into(), json!(false));
            obj.insert(
                "relay".into(),
                json!({
                    "v": env.v,
                    "room": env.room,
                    "from": env.src,
                    "to": env.dst,
                    "class": env.class.as_str(),
                    "form": "sealed",
                    "size": size,
                    "t": f.t,
                }),
            );
        }
        return Value::Object(obj);
    }

    match env.unpack_body() {
        Ok(body) => fill_opened_body_json(&mut obj, &body, extended, false),
        Err(_) => {
            obj.insert("kind".into(), json!("Undecodable"));
            obj.insert("evs".into(), json!([]));
            obj.insert("vc".into(), Value::Null);
            obj.insert("back".into(), json!(false));
        }
    }
    Value::Object(obj)
}

fn shown_att_json(a: &ShownAttState) -> Value {
    json!({
        "root": hex_encode(&a.root),
        "size": a.size,
        "n_chunks": a.n_chunks,
        "chunk_size": a.chunk_size,
        "state": a.state.as_str(),
        "k": a.k,
        "reason": a.reason.map(|r| r.as_str()),
    })
}

fn shown_entry_json(e: &ShownEntry, extended: bool, encrypted: bool) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("id".into(), json!([e.id.sender, e.id.seq]));
    obj.insert("lam".into(), json!(e.lam));
    obj.insert("text".into(), json!(e.text));
    obj.insert(
        "reply".into(),
        match &e.reply {
            Some(r) => json!([r.sender, r.seq]),
            None => Value::Null,
        },
    );
    if extended {
        obj.insert(
            "att".into(),
            match &e.att {
                Some(a) => shown_att_json(a),
                None => Value::Null,
            },
        );
    }
    if encrypted {
        obj.insert("content".into(), json!(e.content.as_str()));
        obj.insert("parent".into(), json!(e.parent.as_str()));
        obj.insert("display_state".into(), json!(e.display_state.as_str()));
    }
    Value::Object(obj)
}

fn counters_json(c: RefusalCounters) -> Value {
    json!({
        "undecryptable": c.undecryptable,
        "bad_frame_sig": c.bad_frame_sig,
        "bad_event_sig": c.bad_event_sig,
        "replayed_advert": c.replayed_advert,
        "advert_rate_limited": c.advert_rate_limited,
        "bad_proof": c.bad_proof,
        "intro_rate_limited": c.intro_rate_limited,
        "key_equivocation": c.key_equivocation,
        "att_unreadable": c.att_unreadable,
        "away_refused": c.away_refused,
        "body_stripped": c.body_stripped,
        "misrouted": c.misrouted,
        "bad_version": c.bad_version,
        "no_key": c.no_key,
        "no_rand": c.no_rand,
    })
}

fn display_row_json(r: &DisplayRow) -> Value {
    json!({
        "id": [r.id.sender, r.id.seq],
        "display_state": r.display_state.as_str(),
        "shown": r.shown,
        "parent": r.parent.as_str(),
    })
}

fn peer_snap_json(ps: &PeerSnap, extended: bool, encrypted: bool) -> Value {
    let roster: BTreeMap<String, &'static str> = ps.roster.iter().map(|(k, v)| (k.clone(), v.as_str())).collect();
    let shown: Vec<Value> = ps
        .shown
        .iter()
        .map(|e| shown_entry_json(e, extended, encrypted))
        .collect();

    let mut debug_obj = serde_json::Map::new();
    debug_obj.insert("next_seq".into(), json!(ps.debug.next_seq));
    debug_obj.insert("delivered_count".into(), json!(ps.debug.delivered_count));
    debug_obj.insert("held_count".into(), json!(ps.debug.held_count));
    debug_obj.insert("vc".into(), json!(ps.debug.vc));
    debug_obj.insert("leaves".into(), json!(ps.debug.leaves));

    if extended {
        debug_obj.insert("inc".into(), json!(ps.debug.inc));
        let outstanding: Vec<Value> = ps
            .debug
            .outstanding
            .iter()
            .map(|(att, i, h)| json!([[att.sender, att.seq], i, h]))
            .collect();
        debug_obj.insert("outstanding".into(), Value::Array(outstanding));
        let have: Vec<Value> = ps
            .debug
            .have
            .iter()
            .map(|(att, idxs)| json!([[att.sender, att.seq], idxs]))
            .collect();
        debug_obj.insert("have".into(), Value::Array(have));
        let att_status: Vec<Value> = ps
            .debug
            .att_status
            .iter()
            .map(|(att, st)| {
                let s = match st {
                    AttAdmissionStatus::Unreadable => "admitted",
                    other => other.as_str(),
                };
                json!([[att.sender, att.seq], s])
            })
            .collect();
        debug_obj.insert("att_status".into(), Value::Array(att_status));
        debug_obj.insert("quota".into(), json!(ps.debug.quota));
    }

    let default_cs = PeerCryptoSnap::default();
    let cs = ps.crypto.as_ref().unwrap_or(&default_cs);
    let kn_json: Vec<Value> = cs
        .known_peers
        .iter()
        .map(|(p, ep, enc)| json!([p, [ep, hex_encode(enc)]]))
        .collect();
    let adv_seen_json: Vec<Value> = cs.adv_seen.iter().map(|(p, inc, ctr)| json!([p, [inc, ctr]])).collect();

    if encrypted {
        debug_obj.insert("kn".into(), Value::Array(kn_json.clone()));
        debug_obj.insert("adv_seen".into(), Value::Array(adv_seen_json.clone()));
        debug_obj.insert("enc_epoch".into(), json!(cs.enc_epoch));
        debug_obj.insert("intro_last".into(), json!(cs.intro_last));
        debug_obj.insert("verify".into(), json!([cs.verify_window_start, cs.verify_units_used]));
        let adv_ans: Vec<Value> = cs.adv_answered.iter().map(|(p, t)| json!([p, t])).collect();
        debug_obj.insert("adv_answered".into(), Value::Array(adv_ans));
        debug_obj.insert("sealed_count".into(), json!(cs.sealed_count));
    }

    let mut obj = serde_json::Map::new();
    obj.insert("connected".into(), json!(ps.connected));
    obj.insert("shown".into(), Value::Array(shown));
    obj.insert("roster".into(), json!(roster));
    obj.insert("debug".into(), Value::Object(debug_obj));

    if extended {
        let pending_invites: Vec<Value> = ps
            .pending_invites
            .iter()
            .map(|inv| {
                json!({
                    "id": [inv.id.sender, inv.id.seq],
                    "inviter": inv.inviter,
                    "gen": inv.mem_gen,
                })
            })
            .collect();
        let present: BTreeMap<String, &'static str> = ps.present.iter().map(|(k, v)| (k.clone(), v.as_str())).collect();
        obj.insert("pending_invites".into(), Value::Array(pending_invites));
        obj.insert("unread".into(), json!(ps.unread));
        obj.insert("present".into(), json!(present));
        obj.insert("typing".into(), json!(ps.typing));
        obj.insert("bad_chunks".into(), json!(ps.bad_chunks));
        obj.insert("unsolicited".into(), json!(ps.unsolicited));
        let bad_reqs: BTreeMap<&String, u64> = ps
            .bad_reqs
            .iter()
            .filter(|&(_, &v)| v > 0)
            .map(|(k, &v)| (k, v))
            .collect();
        obj.insert("bad_reqs".into(), json!(bad_reqs));
        obj.insert("charged_bytes".into(), json!(ps.charged_bytes));
        obj.insert(
            "storage".into(),
            json!({
                "log_writes": ps.storage.log_writes,
                "chunk_writes": ps.storage.chunk_writes,
                "max_write_bytes": ps.storage.max_write_bytes,
            }),
        );
    }

    if encrypted {
        obj.insert("counters".into(), counters_json(cs.counters));
        obj.insert("enc_epoch".into(), json!(cs.enc_epoch));
        obj.insert("known_peers".into(), Value::Array(kn_json));
        obj.insert("adv_seen".into(), Value::Array(adv_seen_json));
        let hho: Vec<Value> = ps
            .debug
            .held_header_only
            .iter()
            .map(|r| {
                json!({
                    "id": [r.id.sender, r.id.seq],
                    "own_absence": r.own_absence,
                    "display_state": r.display_state.as_str(),
                })
            })
            .collect();
        obj.insert("held_header_only".into(), Value::Array(hho));
        obj.insert("key_equivocations".into(), json!(cs.key_equivocations));
        obj.insert("key_equivocation_peers".into(), json!(cs.key_equivocation_peers));
        let nb: Vec<Value> = ps.debug.need_body.iter().map(|id| json!([id.sender, id.seq])).collect();
        obj.insert("need_body".into(), Value::Array(nb));
        let unrd: Vec<Value> = ps
            .debug
            .unreadable_atts
            .iter()
            .map(|id| json!([id.sender, id.seq]))
            .collect();
        obj.insert("unreadable_atts".into(), Value::Array(unrd));
        let sb: Vec<Value> = ps
            .debug
            .stored_bodies
            .iter()
            .map(|id| json!([id.sender, id.seq]))
            .collect();
        obj.insert("stored_bodies".into(), Value::Array(sb));
        let ab: Vec<Value> = ps
            .debug
            .away_body_ids
            .iter()
            .map(|id| json!([id.sender, id.seq]))
            .collect();
        obj.insert("away_body_ids".into(), Value::Array(ab));
        let disp: Vec<Value> = ps.debug.display.iter().map(display_row_json).collect();
        obj.insert("display".into(), Value::Array(disp));
    }

    Value::Object(obj)
}

fn class_counter_json(c: ClassCounter) -> Value {
    json!({
        "sent": c.sent,
        "dropped": c.dropped,
        "refused": c.refused,
        "queued": c.queued,
    })
}

fn link_snap_json(l: &LinkSnap) -> Value {
    json!({
        "room": l.room,
        "src": l.src,
        "dst": l.dst,
        "rel": class_counter_json(l.rel),
        "disp": class_counter_json(l.disp),
        "bulk": class_counter_json(l.bulk),
    })
}

fn cluster_snap_json(s: &ClusterSnap, extended: bool, encrypted: bool) -> Value {
    let mut main_peers = serde_json::Map::new();
    for (p, ps) in &s.peers {
        main_peers.insert(p.clone(), peer_snap_json(ps, extended, encrypted));
    }
    let wire_log: Vec<Value> = s
        .wire_log
        .iter()
        .map(|f| wire_frame_json(f, extended, encrypted, &s.peer_enc_epochs))
        .collect();

    let mut obj = serde_json::Map::new();
    obj.insert("ok".into(), json!(true));
    obj.insert("peers".into(), Value::Object(main_peers));
    obj.insert("wire_log".into(), Value::Array(wire_log));

    if extended {
        let mut rooms_obj = serde_json::Map::new();
        for (room_id, rsnap) in &s.rooms {
            let mut rpeers = serde_json::Map::new();
            for (p, ps) in &rsnap.peers {
                rpeers.insert(p.clone(), peer_snap_json(ps, extended, encrypted));
            }
            rooms_obj.insert(room_id.clone(), json!({ "peers": Value::Object(rpeers) }));
        }
        obj.insert("rooms".into(), Value::Object(rooms_obj));
        let links: Vec<Value> = s.links.iter().map(link_snap_json).collect();
        obj.insert("links".into(), Value::Array(links));
    }

    Value::Object(obj)
}

fn outcome_json(out: CmdOutcome, extended: bool, include_gen: bool, is_att: bool) -> Value {
    match out {
        CmdOutcome::Recorded {
            id,
            mem_gen,
            root,
            n_chunks,
        } => {
            let mut obj = serde_json::Map::new();
            obj.insert("ok".into(), json!(true));
            obj.insert("outcome".into(), json!("recorded"));
            obj.insert("id".into(), json!([id.sender, id.seq]));
            if include_gen {
                obj.insert("gen".into(), json!(mem_gen));
            }
            if is_att {
                obj.insert("root".into(), json!(hex_encode(&root.unwrap_or([0u8; 32]))));
                obj.insert("n_chunks".into(), json!(n_chunks.unwrap_or(0)));
            }
            Value::Object(obj)
        }
        CmdOutcome::Refused { code, reason } => {
            let mut obj = serde_json::Map::new();
            obj.insert("ok".into(), json!(true));
            obj.insert("outcome".into(), json!("refused"));
            if extended {
                obj.insert("code".into(), json!(code.as_str()));
            }
            obj.insert("reason".into(), json!(reason));
            Value::Object(obj)
        }
        CmdOutcome::SentCount(n) => json!({ "ok": true, "sent": n }),
        CmdOutcome::SentBool(b) => json!({ "ok": true, "sent": b }),
        CmdOutcome::AttState(s) => json!({ "ok": true, "state": s.map(|v| v.as_str()) }),
        CmdOutcome::BytesOpt(b) => json!({ "ok": true, "data": b.map(|v| hex_encode(&v)) }),
        CmdOutcome::SaveDone(r) => json!({
            "ok": true,
            "bytes_written": r.bytes_written,
            "sha256_hex": r.sha256_hex,
        }),
        CmdOutcome::Ok => json!({ "ok": true }),
    }
}

fn err_json(msg: impl Into<String>) -> String {
    json!({ "ok": false, "error": msg.into() }).to_string()
}

pub struct DriverSession {
    wasm_bytes: Arc<Vec<u8>>,
    crypto_sym_wasm: Option<Arc<Vec<u8>>>,
    wasm_sha256: String,
    mutant_code: u8,
    crypto_mutant_code: u8,
    engine: Option<Arc<WtEngine>>,
    staged: Option<StagedModule>,
    staged_crypto: Option<StagedModule>,
    cluster: Option<SteppedCluster>,
}

impl DriverSession {
    pub fn new(wasm_bytes: Vec<u8>) -> Self {
        Self::with_mutant(wasm_bytes, MUTANT_NONE)
    }

    pub fn with_mutant(wasm_bytes: Vec<u8>, mutant_code: u8) -> Self {
        Self::with_encrypted_crypto(wasm_bytes, None, mutant_code, CRYPTO_MUTANT_NONE)
    }

    pub fn with_encrypted_crypto(
        wasm_bytes: Vec<u8>,
        crypto_sym_wasm: Option<Vec<u8>>,
        mutant_code: u8,
        crypto_mutant_code: u8,
    ) -> Self {
        let sha = sha256_hex(&wasm_bytes);
        Self {
            wasm_bytes: Arc::new(wasm_bytes),
            crypto_sym_wasm: crypto_sym_wasm.map(Arc::new),
            wasm_sha256: sha,
            mutant_code,
            crypto_mutant_code,
            engine: None,
            staged: None,
            staged_crypto: None,
            cluster: None,
        }
    }

    pub fn wasm_sha256(&self) -> &str {
        &self.wasm_sha256
    }

    pub fn cluster(&self) -> Option<&SteppedCluster> {
        self.cluster.as_ref()
    }

    pub fn shared_engine(&mut self) -> Result<Arc<WtEngine>, String> {
        self.ensure_compiled().map(|(e, _)| e)
    }

    pub fn shutdown(&mut self) {
        if let Some(c) = self.cluster.take() {
            c.shutdown();
        }
    }

    fn ensure_compiled(&mut self) -> Result<(Arc<WtEngine>, StagedModule), String> {
        if let (Some(e), Some(s)) = (&self.engine, &self.staged) {
            return Ok((e.clone(), s.clone()));
        }
        let eng = wt_engine(WtConfig::deterministic())?;
        let stg = StagedModule::compile(&self.wasm_bytes, &eng)?;
        self.engine = Some(eng.clone());
        self.staged = Some(stg.clone());
        Ok((eng, stg))
    }

    fn ensure_crypto_compiled(&mut self) -> Result<(Arc<Vec<u8>>, StagedModule), String> {
        let (eng, _) = self.ensure_compiled()?;
        if self.crypto_sym_wasm.is_none() {
            let bytes = load_crypto_sym_wasm_bytes()?;
            self.crypto_sym_wasm = Some(Arc::new(bytes));
        }
        let bytes = self
            .crypto_sym_wasm
            .as_ref()
            .cloned()
            .ok_or_else(|| "missing symbolic crypto wasm".to_string())?;
        if let Some(ref sc) = self.staged_crypto {
            return Ok((bytes, sc.clone()));
        }
        let sc = StagedModule::compile(&bytes, &eng)?;
        self.staged_crypto = Some(sc.clone());
        Ok((bytes, sc))
    }

    pub fn handle_line(&mut self, line: &str) -> String {
        let cmd: DriverCommand = match serde_json::from_str(line) {
            Ok(c) => c,
            Err(e) => return err_json(format!("invalid jsonl command: {e}")),
        };
        match self.dispatch(cmd) {
            Ok((val, run_pull)) => {
                if run_pull
                    && let Some(ref c) = self.cluster
                    && c.cfg.extended_features
                    && let Err(e) = c.pull_all()
                {
                    return err_json(format!("post-command pull failed: {e}"));
                }
                val.to_string()
            }
            Err(e) => err_json(e),
        }
    }

    /// Executes one command, returning `(response_json, should_run_post_pull)`.
    /// Read-only commands (`snap`, `net_list`, `att_fetch`) and `ok: false` errors
    /// do not trigger post-command `pull`.
    fn dispatch(&mut self, cmd: DriverCommand) -> Result<(Value, bool), String> {
        match cmd {
            DriverCommand::Init {
                peers,
                genesis,
                seed,
                mode,
                config,
            } => {
                if let Some(old) = self.cluster.take() {
                    old.shutdown();
                }
                let (extended_features, encrypted_mode) = match mode.as_deref() {
                    None | Some("core") => (false, false),
                    Some("extended") => (true, false),
                    Some("encrypted") => (true, true),
                    Some(other) => return Err(format!("unknown init mode `{other}`")),
                };
                let mut cfg = if encrypted_mode {
                    ClusterConfig::encrypted_default(true)
                } else if extended_features {
                    ClusterConfig::extended_default()
                } else {
                    ClusterConfig::default()
                };
                cfg.mutant_code = self.mutant_code;
                cfg.crypto_mutant_code = self.crypto_mutant_code;
                if let Some(jc) = config {
                    if let Some(v) = jc.w {
                        cfg.w = v;
                    }
                    if let Some(v) = jc.chunk_max {
                        cfg.chunk_max = v;
                    }
                    if let Some(v) = jc.chunk_min {
                        cfg.chunk_min = v;
                    }
                    if let Some(v) = jc.n_max {
                        cfg.n_max = v;
                    }
                    if let Some(v) = jc.att_limit {
                        cfg.att_limit = v;
                    }
                    if let Some(v) = jc.room_quota {
                        cfg.room_quota = v;
                    }
                    if let Some(v) = jc.presence_ttl_ms {
                        cfg.presence_ttl_ms = v;
                    }
                    if let Some(v) = jc.typing_ttl_ms {
                        cfg.typing_ttl_ms = v;
                    }
                    if let Some(v) = jc.sweep_ms {
                        cfg.sweep_ms = v;
                    }
                    if let Some(v) = jc.req_timeout_ms {
                        cfg.req_timeout_ms = v;
                    }
                    if let Some(v) = jc.req_timeout_max_ms {
                        cfg.req_timeout_max_ms = v;
                    }
                    if let Some(v) = jc.qr {
                        if v < 1 {
                            return Err("config.qr must be >= 1".into());
                        }
                        cfg.qr = v;
                    }
                    if let Some(v) = jc.qd {
                        if v < 1 {
                            return Err("config.qd must be >= 1".into());
                        }
                        cfg.qd = v;
                    }
                    if let Some(v) = jc.qb {
                        if v < 1 {
                            return Err("config.qb must be >= 1".into());
                        }
                        cfg.qb = v;
                    }
                    if let Some(ref gc) = jc.granted_clock {
                        match gc.as_str() {
                            "mono" => cfg.granted_clock_wall = false,
                            "wall" => cfg.granted_clock_wall = true,
                            other => return Err(format!("unknown granted_clock `{other}`")),
                        }
                    }
                    if let Some(v) = jc.adv_min_ms {
                        cfg.adv_min_ms = v;
                    }
                    if let Some(v) = jc.intro_min_ms {
                        cfg.intro_min_ms = v;
                    }
                    if let Some(v) = jc.verify_max {
                        cfg.verify_max = v;
                    }
                    if let Some(v) = jc.proof_max {
                        cfg.proof_max = v;
                    }
                    let _ = (jc.charge_const, jc.log_entry_max);
                }

                let (eng, stg) = self.ensure_compiled()?;
                let cluster = if encrypted_mode {
                    let (crypto_bytes, sc) = self.ensure_crypto_compiled()?;
                    SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
                        room_wasm: self.wasm_bytes.clone(),
                        crypto_wasm: crypto_bytes,
                        peers,
                        genesis,
                        seed,
                        cfg,
                        engine: Some(eng),
                        staged_room: Some(stg),
                        staged_crypto: Some(sc),
                    })?
                } else {
                    SteppedCluster::with_config(
                        self.wasm_bytes.clone(),
                        peers,
                        genesis,
                        seed,
                        cfg,
                        Some(eng),
                        Some(stg),
                    )?
                };
                self.cluster = Some(cluster);
                Ok((json!({ "ok": true, "wasm_sha256": self.wasm_sha256 }), false))
            }

            DriverCommand::Send {
                peer,
                text,
                reply,
                room,
            } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let r = reply.map(|(s, seq)| EventId::new(s, seq));
                let out = c.send(&room, &peer, &text, r)?;
                Ok((outcome_json(out, extended, false, false), true))
            }

            DriverCommand::Invite { peer, tgt, room } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.invite(&room, &peer, &tgt)?;
                Ok((outcome_json(out, extended, true, false), true))
            }

            DriverCommand::Join { peer, inv, room } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.join(&room, &peer, EventId::new(inv.0, inv.1))?;
                Ok((outcome_json(out, extended, false, false), true))
            }

            DriverCommand::Leave { peer, room } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.leave(&room, &peer)?;
                Ok((outcome_json(out, extended, true, false), true))
            }

            DriverCommand::InjectPostLeave { peer, text, room } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.inject_post_leave(&room, &peer, &text)?;
                Ok((outcome_json(out, extended, false, false), true))
            }

            DriverCommand::Disconnect { peer, room } => {
                let c = self.cluster_mut()?;
                c.disconnect(&peer, room.as_deref())?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::Reconnect { peer, room } => {
                let c = self.cluster_mut()?;
                c.reconnect(&peer, room.as_deref())?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::CrashRestart { peer } => {
                let c = self.cluster_mut()?;
                c.crash_restart(&peer)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::RelayRestart => {
                let c = self.cluster_mut()?;
                c.relay_restart()?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::SwapModule { peer } => {
                let c = self.cluster_mut()?;
                c.swap_module(&peer)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::Catchup { peer, target, room } => {
                let c = self.cluster_ref()?;
                let _ = c.catchup(&room, &peer, &target)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::NetList => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let encrypted = c.cfg.encrypted_mode;
                let epochs = c.peer_enc_epochs();
                let frames: Vec<Value> = c
                    .net_list()
                    .iter()
                    .map(|f| wire_frame_json(f, extended, encrypted, &epochs))
                    .collect();
                Ok((json!({ "ok": true, "frames": frames }), false))
            }

            DriverCommand::NetDeliver { fid, dup } => {
                let c = self.cluster_ref()?;
                let delivered = c.net_deliver(fid, dup)?;
                Ok((json!({ "ok": true, "delivered": delivered }), true))
            }

            DriverCommand::NetDrop { fid } => {
                let c = self.cluster_ref()?;
                c.net_drop(fid)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::Settle { rounds } => {
                let c = self.cluster_ref()?;
                c.settle(rounds)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::Snap => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let encrypted = c.cfg.encrypted_mode;
                let snap = c.snap()?;
                Ok((cluster_snap_json(&snap, extended, encrypted), false))
            }

            // Extended room commands
            DriverCommand::AdvanceMono { peer, ms } => {
                if ms < 0 {
                    return Err(format!("advance_mono requires ms >= 0, got {ms}"));
                }
                let c = self.cluster_ref()?;
                c.advance_mono(peer.as_deref(), ms)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::ClockJumpWall { peer, ms } => {
                let c = self.cluster_ref()?;
                c.clock_jump_wall(&peer, ms)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::Sweep { peer } => {
                let c = self.cluster_ref()?;
                c.sweep_peer(&peer)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::SetPresence { peer, state, room } => {
                let Some(ps) = PresenceState::parse_str(&state) else {
                    return Err(format!("invalid presence state `{state}`"));
                };
                let c = self.cluster_ref()?;
                let sent = c.set_presence(&room, &peer, ps)?;
                Ok((json!({ "ok": true, "sent": sent }), true))
            }

            DriverCommand::SetTyping { peer, on, room } => {
                let c = self.cluster_ref()?;
                let sent = c.set_typing(&room, &peer, on)?;
                Ok((json!({ "ok": true, "sent": sent }), true))
            }

            DriverCommand::SendAttachment {
                peer,
                text,
                reply,
                data,
                chunk_size,
                name,
                mime,
                bad_key,
                room,
            } => {
                let raw = hex_decode(&data)?;
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let encrypted = c.cfg.encrypted_mode;
                let effective_chunk_size = if encrypted && chunk_size > 0 {
                    chunk_size.saturating_add(16)
                } else {
                    chunk_size
                };
                let r = reply.map(|(s, seq)| EventId::new(s, seq));
                let args = SendAttachmentArgs {
                    text,
                    reply: r,
                    data: raw,
                    chunk_size: effective_chunk_size,
                    name,
                    mime,
                };
                let out = if bad_key && encrypted {
                    c.send_attachment_bad(&room, &peer, args)?
                } else {
                    c.send_attachment(&room, &peer, args)?
                };
                Ok((outcome_json(out, extended, false, true), true))
            }

            DriverCommand::InjectAttClaim {
                peer,
                text,
                size,
                chunk_size,
                n_chunks,
                root,
                room,
            } => {
                let n = match n_chunks {
                    Some(v) => v,
                    None if chunk_size == 0 => 0,
                    None => size.div_ceil(chunk_size),
                };
                let root_arr = match root {
                    Some(h) => hex_decode_32(&h)?,
                    None => [0u8; 32],
                };
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.inject_att_claim(
                    &room,
                    &peer,
                    InjectClaimArgs {
                        text,
                        size,
                        chunk_size,
                        n_chunks: n,
                        root: root_arr,
                    },
                )?;
                Ok((outcome_json(out, extended, false, false), true))
            }

            DriverCommand::RequestAttachment { peer, id, room } => {
                let c = self.cluster_ref()?;
                let st = c.request_attachment(&room, &peer, EventId::new(id.0, id.1))?;
                Ok((json!({ "ok": true, "state": st.map(|v| v.as_str()) }), true))
            }

            DriverCommand::HaveCheck { peer, id, holder, room } => {
                let c = self.cluster_ref()?;
                let sent = c.have_check(&room, &peer, EventId::new(id.0, id.1), &holder)?;
                Ok((json!({ "ok": true, "sent": sent }), true))
            }

            DriverCommand::AttQuotaSet { peer, quota, room } => {
                let c = self.cluster_ref()?;
                c.att_quota_set(&room, &peer, quota)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::AttFetch { peer, id, room } => {
                let c = self.cluster_ref()?;
                let bytes = c.att_fetch(&room, &peer, EventId::new(id.0, id.1))?;
                Ok((json!({ "ok": true, "data": bytes.map(|b| hex_encode(&b)) }), false))
            }

            DriverCommand::InjectBadChunk { fid, mode } => {
                let c = self.cluster_ref()?;
                c.inject_bad_chunk(fid, &mode)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::InjectChunk {
                src,
                dst,
                att,
                i,
                data,
                proof,
                room,
            } => {
                let raw = hex_decode(&data)?;
                let mut proof_hashes = Vec::with_capacity(proof.len());
                for p in &proof {
                    proof_hashes.push(hex_decode_32(p)?);
                }
                let c = self.cluster_ref()?;
                let fid = c.inject_chunk(InjectChunkArgs {
                    room,
                    src,
                    dst,
                    att: EventId::new(att.0, att.1),
                    i,
                    data: raw,
                    proof: proof_hashes,
                })?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::InjectChunkreq {
                src,
                dst,
                att,
                idx,
                room,
            } => {
                let c = self.cluster_ref()?;
                let fid = c.inject_chunkreq(&room, &src, &dst, EventId::new(att.0, att.1), idx)?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::NetPump { src, dst, room } => {
                let c = self.cluster_ref()?;
                let (fid, delivered) = c.net_pump(&room, &src, &dst)?;
                Ok((json!({ "ok": true, "fid": fid, "delivered": delivered }), true))
            }

            DriverCommand::NetMisroute { fid, room } => {
                let c = self.cluster_ref()?;
                let delivered = c.net_misroute(fid, &room)?;
                Ok((json!({ "ok": true, "delivered": delivered }), true))
            }

            DriverCommand::OpenRoom { room, peers, genesis } => {
                let c = self.cluster_mut()?;
                c.open_room(room, peers, genesis)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::MarkRead { peer, room } => {
                let c = self.cluster_ref()?;
                c.mark_read(&room, &peer)?;
                Ok((json!({ "ok": true }), true))
            }

            // Encrypted mode commands
            DriverCommand::RotateKey { peer, crash } => {
                let c = self.cluster_ref()?;
                let epoch = c.rotate_key(&peer, crash)?;
                Ok((json!({ "ok": true, "epoch": epoch }), true))
            }

            DriverCommand::EquivocateKey { peer, enc, room } => {
                let fake_enc = hex_decode_32(&enc)?;
                let c = self.cluster_ref()?;
                c.equivocate_key(&room, &peer, fake_enc)?;
                Ok((json!({ "ok": true }), true))
            }

            DriverCommand::InjectKeyannounce {
                src,
                dst,
                owner,
                epoch,
                enc,
                sig,
                room,
            } => {
                let enc_opt = match enc {
                    Some(h) => Some(hex_decode_32(&h)?),
                    None => None,
                };
                let sig_valid = sig == "valid";
                let c = self.cluster_ref()?;
                let fid = c.inject_keyannounce(InjectKeyAnnounceArgs {
                    room: &room,
                    src: &src,
                    dst: &dst,
                    owner: &owner,
                    epoch,
                    enc_opt,
                    sig_valid,
                })?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::MutateFrame { fid, mode } => {
                let c = self.cluster_ref()?;
                let ok = c.mutate_frame(fid, &mode)?;
                if ok {
                    Ok((json!({ "ok": true, "fid": fid }), false))
                } else {
                    Ok((json!({ "ok": false }), false))
                }
            }

            DriverCommand::ReplayFrame { fid } => {
                let c = self.cluster_ref()?;
                match c.replay_frame(fid)? {
                    Some(new_fid) => Ok((json!({ "ok": true, "fid": new_fid }), false)),
                    None => Ok((json!({ "ok": false }), false)),
                }
            }

            DriverCommand::InjectSealed { src, dst, room, kind } => {
                let c = self.cluster_ref()?;
                let fid = c.inject_sealed(&room, &src, &dst, &kind)?;
                Ok((json!({ "ok": true, "fid": fid }), false))
            }

            DriverCommand::InjectIntroduction {
                src,
                dst,
                owner,
                proof,
                ask,
                room,
            } => {
                let c = self.cluster_ref()?;
                let fid = c.inject_introduction(&room, &src, &dst, &owner, &proof, ask)?;
                Ok((json!({ "ok": true, "fid": fid }), false))
            }

            DriverCommand::InjectEvent {
                src,
                dst,
                room,
                kind,
                text,
            } => {
                let ev_kind = match kind.as_str() {
                    "text" => EventKind::Text,
                    "leave" => EventKind::Leave,
                    other => return Err(format!("unsupported inject_event kind `{other}`")),
                };
                let c = self.cluster_ref()?;
                let fid = c.inject_event(&room, &src, &dst, ev_kind, &text)?;
                Ok((json!({ "ok": true, "fid": fid }), false))
            }

            DriverCommand::SecondLeave { peer, room } => {
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let out = c.second_leave(&room, &peer)?;
                Ok((outcome_json(out, extended, true, false), true))
            }

            DriverCommand::RequestAwayBody { peer, id, room } => {
                let c = self.cluster_ref()?;
                let sent = c.request_away_body(&room, &peer, EventId::new(id.0, id.1))?;
                Ok((json!({ "ok": true, "sent": sent }), true))
            }

            DriverCommand::SendAwayBody { holder, to, id, room } => {
                let c = self.cluster_ref()?;
                let fid = c.send_away_body(&room, &holder, &to, EventId::new(id.0, id.1))?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::ServeAwayChunk {
                holder,
                to,
                att,
                i,
                room,
            } => {
                let c = self.cluster_ref()?;
                let fid = c.serve_away_chunk(&room, &holder, &to, EventId::new(att.0, att.1), i)?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::SendHeaderOnly { holder, to, id, room } => {
                let c = self.cluster_ref()?;
                let fid = c.send_header_only(&room, &holder, &to, EventId::new(id.0, id.1))?;
                Ok((json!({ "ok": true, "fid": fid }), true))
            }

            DriverCommand::SendAttachmentBad {
                peer,
                text,
                reply,
                data,
                chunk_size,
                name,
                mime,
                room,
            } => {
                let raw = hex_decode(&data)?;
                let c = self.cluster_ref()?;
                let extended = c.cfg.extended_features;
                let effective_chunk_size = if chunk_size > 0 {
                    chunk_size.saturating_add(16)
                } else {
                    0
                };
                let r = reply.map(|(s, seq)| EventId::new(s, seq));
                let out = c.send_attachment_bad(
                    &room,
                    &peer,
                    SendAttachmentArgs {
                        text,
                        reply: r,
                        data: raw,
                        chunk_size: effective_chunk_size,
                        name,
                        mime,
                    },
                )?;
                Ok((outcome_json(out, extended, false, true), true))
            }

            DriverCommand::AuditAway { peer, room } => {
                let c = self.cluster_ref()?;
                let audit = c.audit_away(&room, &peer)?;
                let away_json: Vec<Value> = audit
                    .away_body_ids
                    .iter()
                    .map(|id| json!([id.sender, id.seq]))
                    .collect();
                let stored_json: Vec<Value> = audit
                    .stored_bodies
                    .iter()
                    .map(|id| json!([id.sender, id.seq]))
                    .collect();
                let disp_json: Vec<Value> = audit.display.iter().map(display_row_json).collect();
                Ok((
                    json!({
                        "ok": true,
                        "away_body_ids": away_json,
                        "stored_bodies": stored_json,
                        "display": disp_json,
                    }),
                    false,
                ))
            }
        }
    }

    fn cluster_ref(&self) -> Result<&SteppedCluster, String> {
        self.cluster
            .as_ref()
            .ok_or_else(|| "cluster not initialized; call `init` first".to_string())
    }

    fn cluster_mut(&mut self) -> Result<&mut SteppedCluster, String> {
        self.cluster
            .as_mut()
            .ok_or_else(|| "cluster not initialized; call `init` first".to_string())
    }
}
