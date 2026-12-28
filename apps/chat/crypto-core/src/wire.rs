//! Deterministic CBOR schemas, 98-byte wire envelope AAD, frame sealing and opening,
//! event signing and verification, and founder-rooted proof walks.

use crate::cbor::{CborError, CborVal, decode_cbor, encode_cbor};
use crate::primitives::{
    CryptoErr, DOM_EVENT, DOM_FRAME, DOM_INTRO, DOM_KEYANN, body_hash_cbor, ed25519_sign, ed25519_verify_strict,
    hpke_open_base, hpke_seal_base, room_id_from_creation_cbor,
};
use std::collections::BTreeSet;

pub const WIRE_VERSION: u8 = 1;
pub const AAD_LEN: usize = 98;

pub const FORM_KEYANNOUNCE: u8 = 0x00;
pub const FORM_SEALED: u8 = 0x01;
pub const FORM_INTRODUCTION: u8 = 0x02;

pub const CLASS_REL: u8 = 0;
pub const CLASS_DISP: u8 = 1;
pub const CLASS_BULK: u8 = 2;

pub const KIND_TEXT: u64 = 0;
pub const KIND_INVITE: u64 = 1;
pub const KIND_JOIN: u64 = 2;
pub const KIND_LEAVE: u64 = 3;

pub const DEFAULT_PROOF_MAX: usize = 256;

// 98-byte envelope AAD

/// Pack the 98-byte envelope AAD: `v(1) || room(32) || src(32) || dst(32) || class(1)`.
pub fn pack_aad_98(v: u8, room: &[u8; 32], src: &[u8; 32], dst: &[u8; 32], class: u8) -> [u8; AAD_LEN] {
    let mut aad = [0u8; AAD_LEN];
    if let Some(slot) = aad.get_mut(0) {
        *slot = v;
    }
    if let Some(s) = aad.get_mut(1..33) {
        s.copy_from_slice(room);
    }
    if let Some(s) = aad.get_mut(33..65) {
        s.copy_from_slice(src);
    }
    if let Some(s) = aad.get_mut(65..97) {
        s.copy_from_slice(dst);
    }
    if let Some(slot) = aad.get_mut(97) {
        *slot = class;
    }
    aad
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvelopeAad {
    pub v: u8,
    pub room: [u8; 32],
    pub src: [u8; 32],
    pub dst: [u8; 32],
    pub class: u8,
}

/// Unpack a 98-byte envelope AAD into [`EnvelopeAad`].
pub fn unpack_aad_98(aad: &[u8]) -> Option<EnvelopeAad> {
    if aad.len() != AAD_LEN {
        return None;
    }
    let v = *aad.first()?;
    let class = *aad.get(97)?;
    let mut room = [0u8; 32];
    let mut src = [0u8; 32];
    let mut dst = [0u8; 32];
    room.copy_from_slice(aad.get(1..33)?);
    src.copy_from_slice(aad.get(33..65)?);
    dst.copy_from_slice(aad.get(65..97)?);
    Some(EnvelopeAad {
        v,
        room,
        src,
        dst,
        class,
    })
}

/// Expected wire class byte for each sealed frame `kind` string.
pub fn expected_class_for_kind(kind: &str) -> Option<u8> {
    match kind {
        "events" | "advert" | "chunkreq" | "have" => Some(CLASS_REL),
        "presence" => Some(CLASS_DISP),
        "chunk" => Some(CLASS_BULK),
        _ => None,
    }
}

// Wire records

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealKeyAnnounce {
    pub owner: [u8; 32],
    pub epoch: u64,
    pub enc: [u8; 32],
    pub sig: [u8; 64],
}

impl RealKeyAnnounce {
    pub fn to_cbor_unsigned(owner: &[u8; 32], epoch: u64, enc: &[u8; 32]) -> Vec<u8> {
        encode_cbor(&CborVal::Array(vec![
            CborVal::Bytes(owner.to_vec()),
            CborVal::Uint(epoch),
            CborVal::Bytes(enc.to_vec()),
        ]))
    }

    pub fn sign(sk: &[u8; 32], owner: [u8; 32], epoch: u64, enc: [u8; 32]) -> Self {
        let mut msg = Vec::with_capacity(DOM_KEYANN.len().saturating_add(80));
        msg.extend_from_slice(DOM_KEYANN);
        msg.extend_from_slice(&Self::to_cbor_unsigned(&owner, epoch, &enc));
        let sig = ed25519_sign(sk, &msg);
        Self { owner, epoch, enc, sig }
    }

    pub fn verify(&self) -> bool {
        let mut msg = Vec::with_capacity(DOM_KEYANN.len().saturating_add(80));
        msg.extend_from_slice(DOM_KEYANN);
        msg.extend_from_slice(&Self::to_cbor_unsigned(&self.owner, self.epoch, &self.enc));
        ed25519_verify_strict(&self.owner, &msg, &self.sig)
    }

    pub fn to_cbor(&self) -> CborVal {
        CborVal::Array(vec![
            CborVal::Bytes(self.owner.to_vec()),
            CborVal::Uint(self.epoch),
            CborVal::Bytes(self.enc.to_vec()),
            CborVal::Bytes(self.sig.to_vec()),
        ])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(4)?;
        let owner = a.first().ok_or(CborError::Truncated)?.as_bstr32()?;
        let epoch = a.get(1).ok_or(CborError::Truncated)?.as_u64()?;
        let enc = a.get(2).ok_or(CborError::Truncated)?.as_bstr32()?;
        let sig = a.get(3).ok_or(CborError::Truncated)?.as_bstr64()?;
        Ok(Self { owner, epoch, enc, sig })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealEventHdr {
    pub kind: u64,
    pub sender: [u8; 32],
    pub seq: u64,
    pub lam: u64,
    pub reply: Option<([u8; 32], u64)>,
    pub tgt: Option<[u8; 32]>,
    pub mem_gen: u64,
    pub att: bool,
    pub imn: u64,
    pub pl: u64,
    pub pn: u64,
    pub card: Option<RealKeyAnnounce>,
    pub ka: Option<RealKeyAnnounce>,
}

impl RealEventHdr {
    pub fn to_cbor(&self) -> CborVal {
        let reply_val = match self.reply {
            Some((s, q)) => CborVal::Array(vec![CborVal::Bytes(s.to_vec()), CborVal::Uint(q)]),
            None => CborVal::Null,
        };
        let tgt_val = match self.tgt {
            Some(t) => CborVal::Bytes(t.to_vec()),
            None => CborVal::Null,
        };
        let card_val = match &self.card {
            Some(c) => c.to_cbor(),
            None => CborVal::Null,
        };
        let ka_val = match &self.ka {
            Some(k) => k.to_cbor(),
            None => CborVal::Null,
        };
        CborVal::Array(vec![
            CborVal::Uint(self.kind),
            CborVal::Bytes(self.sender.to_vec()),
            CborVal::Uint(self.seq),
            CborVal::Uint(self.lam),
            reply_val,
            tgt_val,
            CborVal::Uint(self.mem_gen),
            CborVal::Bool(self.att),
            CborVal::Uint(self.imn),
            CborVal::Uint(self.pl),
            CborVal::Uint(self.pn),
            card_val,
            ka_val,
        ])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(13)?;
        let kind = a.first().ok_or(CborError::Truncated)?.as_u64()?;
        if kind > KIND_LEAVE {
            return Err(CborError::TypeMismatch("invalid event kind"));
        }
        let sender = a.get(1).ok_or(CborError::Truncated)?.as_bstr32()?;
        let seq = a.get(2).ok_or(CborError::Truncated)?.as_u64()?;
        let lam = a.get(3).ok_or(CborError::Truncated)?.as_u64()?;
        if seq == 0 || lam == 0 {
            return Err(CborError::TypeMismatch("seq and lam must be >= 1"));
        }
        let reply_v = a.get(4).ok_or(CborError::Truncated)?;
        let reply = if reply_v.is_null() {
            None
        } else {
            let ra = reply_v.as_array_exact(2)?;
            let rs = ra.first().ok_or(CborError::Truncated)?.as_bstr32()?;
            let rq = ra.get(1).ok_or(CborError::Truncated)?.as_u64()?;
            Some((rs, rq))
        };
        let tgt_v = a.get(5).ok_or(CborError::Truncated)?;
        let tgt = if tgt_v.is_null() {
            None
        } else {
            Some(tgt_v.as_bstr32()?)
        };
        let mem_gen = a.get(6).ok_or(CborError::Truncated)?.as_u64()?;
        let att = a.get(7).ok_or(CborError::Truncated)?.as_bool()?;
        let imn = a.get(8).ok_or(CborError::Truncated)?.as_u64()?;
        let pl = a.get(9).ok_or(CborError::Truncated)?.as_u64()?;
        let pn = a.get(10).ok_or(CborError::Truncated)?.as_u64()?;
        let card_v = a.get(11).ok_or(CborError::Truncated)?;
        let card = if card_v.is_null() {
            None
        } else {
            Some(RealKeyAnnounce::from_cbor(card_v)?)
        };
        let ka_v = a.get(12).ok_or(CborError::Truncated)?;
        let ka = if ka_v.is_null() {
            None
        } else {
            Some(RealKeyAnnounce::from_cbor(ka_v)?)
        };
        Ok(Self {
            kind,
            sender,
            seq,
            lam,
            reply,
            tgt,
            mem_gen,
            att,
            imn,
            pl,
            pn,
            card,
            ka,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealAttDescriptor {
    pub root: [u8; 32],
    pub size: u64,
    pub n_chunks: u64,
    pub chunk_size: u64,
    pub name: String,
    pub mime: String,
    pub key_ref: [u8; 32],
}

impl RealAttDescriptor {
    pub fn to_cbor(&self) -> CborVal {
        CborVal::Array(vec![
            CborVal::Bytes(self.root.to_vec()),
            CborVal::Uint(self.size),
            CborVal::Uint(self.n_chunks),
            CborVal::Uint(self.chunk_size),
            CborVal::Text(self.name.clone()),
            CborVal::Text(self.mime.clone()),
            CborVal::Bytes(self.key_ref.to_vec()),
        ])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(7)?;
        Ok(Self {
            root: a.first().ok_or(CborError::Truncated)?.as_bstr32()?,
            size: a.get(1).ok_or(CborError::Truncated)?.as_u64()?,
            n_chunks: a.get(2).ok_or(CborError::Truncated)?.as_u64()?,
            chunk_size: a.get(3).ok_or(CborError::Truncated)?.as_u64()?,
            name: a.get(4).ok_or(CborError::Truncated)?.as_str()?.to_string(),
            mime: a.get(5).ok_or(CborError::Truncated)?.as_str()?.to_string(),
            key_ref: a.get(6).ok_or(CborError::Truncated)?.as_bstr32()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealTextBody {
    pub salt: [u8; 32],
    pub text: String,
    pub descriptor: Option<RealAttDescriptor>,
}

impl RealTextBody {
    pub fn to_cbor(&self) -> CborVal {
        let desc_val = match &self.descriptor {
            Some(d) => d.to_cbor(),
            None => CborVal::Null,
        };
        CborVal::Array(vec![
            CborVal::Bytes(self.salt.to_vec()),
            CborVal::Text(self.text.clone()),
            desc_val,
        ])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(3)?;
        let salt = a.first().ok_or(CborError::Truncated)?.as_bstr32()?;
        let text = a.get(1).ok_or(CborError::Truncated)?.as_str()?.to_string();
        let desc_v = a.get(2).ok_or(CborError::Truncated)?;
        let descriptor = if desc_v.is_null() {
            None
        } else {
            Some(RealAttDescriptor::from_cbor(desc_v)?)
        };
        Ok(Self { salt, text, descriptor })
    }

    pub fn body_hash(&self) -> [u8; 32] {
        body_hash_cbor(&encode_cbor(&self.to_cbor()))
    }
}

/// Constant body hash for non-text events (`body = []`).
pub fn empty_body_hash() -> [u8; 32] {
    body_hash_cbor(&encode_cbor(&CborVal::Array(Vec::new())))
}

/// Compute `RoomId = BLAKE3(0x04 || cbor([room_nonce, founders]))`.
/// `founders` must be sorted bytewise by `owner`, have no duplicates, and all have `epoch == 0`.
pub fn compute_room_id(room_nonce: &[u8; 32], founders: &[RealKeyAnnounce]) -> Result<[u8; 32], &'static str> {
    if founders.is_empty() {
        return Err("founders list cannot be empty");
    }
    let mut prev: Option<&[u8; 32]> = None;
    let mut founder_vals = Vec::with_capacity(founders.len());
    for f in founders {
        if f.epoch != 0 {
            return Err("founder creation key announcement must have epoch 0");
        }
        if let Some(p) = prev
            && &f.owner <= p
        {
            return Err("founders must be strictly sorted bytewise by owner without duplicates");
        }
        prev = Some(&f.owner);
        founder_vals.push(f.to_cbor());
    }
    let creation = CborVal::Array(vec![CborVal::Bytes(room_nonce.to_vec()), CborVal::Array(founder_vals)]);
    Ok(room_id_from_creation_cbor(&encode_cbor(&creation)))
}

// Event signing and verification

pub fn event_sign_bytes(room: &[u8; 32], hdr: &RealEventHdr, bh: &[u8; 32]) -> Vec<u8> {
    let hdr_cbor = encode_cbor(&hdr.to_cbor());
    let mut out = Vec::with_capacity(
        DOM_EVENT
            .len()
            .saturating_add(32)
            .saturating_add(hdr_cbor.len())
            .saturating_add(32),
    );
    out.extend_from_slice(DOM_EVENT);
    out.extend_from_slice(room);
    out.extend_from_slice(&hdr_cbor);
    out.extend_from_slice(bh);
    out
}

pub fn sign_event(sk: &[u8; 32], room: &[u8; 32], hdr: &RealEventHdr, bh: &[u8; 32]) -> [u8; 64] {
    let tbs = event_sign_bytes(room, hdr, bh);
    ed25519_sign(sk, &tbs)
}

pub fn verify_event_sig(room: &[u8; 32], hdr: &RealEventHdr, bh: &[u8; 32], sig: &[u8; 64]) -> bool {
    let tbs = event_sign_bytes(room, hdr, bh);
    ed25519_verify_strict(&hdr.sender, &tbs, sig)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedBareEvent {
    pub hdr: RealEventHdr,
    pub sig: [u8; 64],
}

impl SignedBareEvent {
    pub fn to_cbor(&self) -> CborVal {
        CborVal::Array(vec![self.hdr.to_cbor(), CborVal::Bytes(self.sig.to_vec())])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(2)?;
        let hdr = RealEventHdr::from_cbor(a.first().ok_or(CborError::Truncated)?)?;
        let sig = a.get(1).ok_or(CborError::Truncated)?.as_bstr64()?;
        Ok(Self { hdr, sig })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealIntroduction {
    pub ka: RealKeyAnnounce,
    pub ask: bool,
    pub proof: Vec<SignedBareEvent>,
    pub sig: [u8; 64],
}

impl RealIntroduction {
    pub fn to_cbor_unsigned(ka: &RealKeyAnnounce, ask: bool) -> Vec<u8> {
        encode_cbor(&CborVal::Array(vec![ka.to_cbor(), CborVal::Bool(ask)]))
    }

    pub fn sign(sk: &[u8; 32], ka: RealKeyAnnounce, ask: bool, proof: Vec<SignedBareEvent>) -> Self {
        let unsigned = Self::to_cbor_unsigned(&ka, ask);
        let mut msg = Vec::with_capacity(DOM_INTRO.len().saturating_add(unsigned.len()));
        msg.extend_from_slice(DOM_INTRO);
        msg.extend_from_slice(&unsigned);
        let sig = ed25519_sign(sk, &msg);
        Self { ka, ask, proof, sig }
    }

    pub fn verify_sig(&self) -> bool {
        let unsigned = Self::to_cbor_unsigned(&self.ka, self.ask);
        let mut msg = Vec::with_capacity(DOM_INTRO.len().saturating_add(unsigned.len()));
        msg.extend_from_slice(DOM_INTRO);
        msg.extend_from_slice(&unsigned);
        ed25519_verify_strict(&self.ka.owner, &msg, &self.sig)
    }

    pub fn to_cbor(&self) -> CborVal {
        let proof_vals: Vec<CborVal> = self.proof.iter().map(SignedBareEvent::to_cbor).collect();
        CborVal::Array(vec![
            self.ka.to_cbor(),
            CborVal::Bool(self.ask),
            CborVal::Array(proof_vals),
            CborVal::Bytes(self.sig.to_vec()),
        ])
    }

    pub fn from_cbor(v: &CborVal) -> Result<Self, CborError> {
        let a = v.as_array_exact(4)?;
        let ka = RealKeyAnnounce::from_cbor(a.first().ok_or(CborError::Truncated)?)?;
        let ask = a.get(1).ok_or(CborError::Truncated)?.as_bool()?;
        let p_arr = a.get(2).ok_or(CborError::Truncated)?.as_array()?;
        let mut proof = Vec::with_capacity(p_arr.len());
        for item in p_arr {
            proof.push(SignedBareEvent::from_cbor(item)?);
        }
        let sig = a.get(3).ok_or(CborError::Truncated)?.as_bstr64()?;
        Ok(Self { ka, ask, proof, sig })
    }
}

// Frame sealing and opening

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameOpenErr {
    Undecryptable,
    BadFrameSig,
}

fn frame_tbs(aad: &[u8; AAD_LEN], kind: &str, body: &CborVal) -> Vec<u8> {
    let kb = encode_cbor(&CborVal::Array(vec![CborVal::Text(kind.to_string()), body.clone()]));
    let mut out = Vec::with_capacity(DOM_FRAME.len().saturating_add(AAD_LEN).saturating_add(kb.len()));
    out.extend_from_slice(DOM_FRAME);
    out.extend_from_slice(aad);
    out.extend_from_slice(&kb);
    out
}

/// Seal a frame:
/// - `sig = Ed25519(src_sk, "chat/frame/v1" || aad_98 || cbor([kind, body]))`
/// - `plain = cbor([kind, body, sig])`
/// - `(enc, ct) = HPKE.SealBase(dst_enc_pk, info="chat/frame/v1", aad=aad_98, pt=plain)`
///
/// Returns `(enc, wire_payload)` where `wire_payload = 0x01 || enc || ct`.
pub fn seal_wire_frame(
    src_sk: &[u8; 32],
    aad: &[u8; AAD_LEN],
    dst_enc_pk: &[u8; 32],
    kind: &str,
    body: CborVal,
    ephem_ikm: [u8; 32],
) -> Result<([u8; 32], Vec<u8>), CryptoErr> {
    let tbs = frame_tbs(aad, kind, &body);
    let sig = ed25519_sign(src_sk, &tbs);
    let plain = encode_cbor(&CborVal::Array(vec![
        CborVal::Text(kind.to_string()),
        body,
        CborVal::Bytes(sig.to_vec()),
    ]));
    let (enc, ct) = hpke_seal_base(dst_enc_pk, DOM_FRAME, aad, &plain, ephem_ikm)?;
    let mut payload = Vec::with_capacity(1usize.saturating_add(32).saturating_add(ct.len()));
    payload.push(FORM_SEALED);
    payload.extend_from_slice(&enc);
    payload.extend_from_slice(&ct);
    Ok((enc, payload))
}

/// Encode an unsealed `KeyAnnounce` wire payload (`0x00 || cbor(ka)`).
pub fn pack_key_announce_payload(ka: &RealKeyAnnounce) -> Vec<u8> {
    let cbor = encode_cbor(&ka.to_cbor());
    let mut out = Vec::with_capacity(1usize.saturating_add(cbor.len()));
    out.push(FORM_KEYANNOUNCE);
    out.extend_from_slice(&cbor);
    out
}

/// Encode an unsealed `Introduction` wire payload (`0x02 || cbor([ka, ask, proof, sig])`).
pub fn pack_introduction_payload(intro: &RealIntroduction) -> Vec<u8> {
    let cbor = encode_cbor(&intro.to_cbor());
    let mut out = Vec::with_capacity(1usize.saturating_add(cbor.len()));
    out.push(FORM_INTRODUCTION);
    out.extend_from_slice(&cbor);
    out
}

/// Open and authenticate a sealed frame.
/// `rest` is the slice after the `0x01` form byte (`enc(32) || ct`).
/// Returns `Ok((kind, body))` on decryption and signature verification, `Err(Undecryptable)` on
/// HPKE open failure, or `Err(BadFrameSig)` on CBOR parse, class mismatch, or signature failure.
pub fn open_wire_frame(
    dst_enc_sk: &[u8; 32],
    aad: &[u8; AAD_LEN],
    src_pk: &[u8; 32],
    class: u8,
    rest: &[u8],
) -> Result<(String, CborVal), FrameOpenErr> {
    if rest.len() < 32usize.saturating_add(16) {
        return Err(FrameOpenErr::Undecryptable);
    }
    let mut enc = [0u8; 32];
    let Some(enc_slice) = rest.get(0..32) else {
        return Err(FrameOpenErr::Undecryptable);
    };
    enc.copy_from_slice(enc_slice);
    let Some(ct) = rest.get(32..) else {
        return Err(FrameOpenErr::Undecryptable);
    };
    let plain_bytes = hpke_open_base(dst_enc_sk, &enc, DOM_FRAME, aad, ct).map_err(|_| FrameOpenErr::Undecryptable)?;

    // Decode [kind, body, sig], verify class matches kind, verify inner Ed25519 signature.
    let val = decode_cbor(&plain_bytes).map_err(|_| FrameOpenErr::BadFrameSig)?;
    let arr = val.as_array_exact(3).map_err(|_| FrameOpenErr::BadFrameSig)?;
    let kind = arr
        .first()
        .ok_or(FrameOpenErr::BadFrameSig)?
        .as_str()
        .map_err(|_| FrameOpenErr::BadFrameSig)?
        .to_string();
    let expected_class = expected_class_for_kind(&kind).ok_or(FrameOpenErr::BadFrameSig)?;
    if expected_class != class {
        return Err(FrameOpenErr::BadFrameSig);
    }
    let body = arr.get(1).ok_or(FrameOpenErr::BadFrameSig)?.clone();
    let sig = arr
        .get(2)
        .ok_or(FrameOpenErr::BadFrameSig)?
        .as_bstr64()
        .map_err(|_| FrameOpenErr::BadFrameSig)?;
    let tbs = frame_tbs(aad, &kind, &body);
    if !ed25519_verify_strict(src_pk, &tbs, &sig) {
        return Err(FrameOpenErr::BadFrameSig);
    }
    Ok((kind, body))
}

// Proof walk verification

/// Pure proof-walk verification for an `invite` or `join` event.
/// Checks `len(proof) <= proof_max`, every link's event signature, `card`/`ka` ownership and
/// signature, founder-rooted admission chain, and the event's own `card`/`ka` and inviter link.
pub fn verify_event_proof_real(
    room: &[u8; 32],
    founders: &[[u8; 32]],
    ev: &RealEventHdr,
    proof: &[SignedBareEvent],
    proof_max: usize,
) -> bool {
    if proof.len() > proof_max {
        return false;
    }
    let empty_bh = empty_body_hash();
    let mut admitted: BTreeSet<([u8; 32], u64)> = BTreeSet::new();
    for f in founders {
        admitted.insert((*f, 1));
    }

    let body_links: &[SignedBareEvent] = match ev.kind {
        KIND_INVITE => proof,
        KIND_JOIN => {
            if proof.is_empty() {
                return false;
            }
            let Some(prefix) = proof.get(0..proof.len().saturating_sub(1)) else {
                return false;
            };
            prefix
        }
        _ => return false,
    };

    if !body_links.len().is_multiple_of(2) {
        return false;
    }
    let pairs = body_links.len() / 2;
    for k in 0..pairs {
        let Some(inv) = body_links.get(k.saturating_mul(2)) else {
            return false;
        };
        let Some(jn) = body_links.get(k.saturating_mul(2).saturating_add(1)) else {
            return false;
        };
        if inv.hdr.kind != KIND_INVITE || jn.hdr.kind != KIND_JOIN {
            return false;
        }
        if !verify_event_sig(room, &inv.hdr, &empty_bh, &inv.sig)
            || !verify_event_sig(room, &jn.hdr, &empty_bh, &jn.sig)
        {
            return false;
        }
        let Some(inv_tgt) = inv.hdr.tgt else {
            return false;
        };
        let Some(ref card) = inv.hdr.card else {
            return false;
        };
        let Some(ref ka) = jn.hdr.ka else {
            return false;
        };
        if card.owner != inv_tgt || !card.verify() {
            return false;
        }
        if ka.owner != jn.hdr.sender || !ka.verify() {
            return false;
        }
        if !admitted.contains(&(inv.hdr.sender, inv.hdr.imn)) {
            return false;
        }
        if jn.hdr.sender != inv_tgt
            || jn.hdr.reply != Some((inv.hdr.sender, inv.hdr.seq))
            || inv.hdr.mem_gen < 1
            || inv.hdr.sender == inv_tgt
        {
            return false;
        }
        admitted.insert((jn.hdr.sender, inv.hdr.mem_gen));
    }

    match ev.kind {
        KIND_INVITE => {
            let Some(ev_tgt) = ev.tgt else {
                return false;
            };
            let Some(ref card) = ev.card else {
                return false;
            };
            if ev.sender == ev_tgt || ev.mem_gen < 1 {
                return false;
            }
            if card.owner != ev_tgt || !card.verify() {
                return false;
            }
            admitted.contains(&(ev.sender, ev.imn))
        }
        KIND_JOIN => {
            let Some(last_inv) = proof.last() else {
                return false;
            };
            let Some(ref ev_ka) = ev.ka else {
                return false;
            };
            if ev_ka.owner != ev.sender || !ev_ka.verify() {
                return false;
            }
            if last_inv.hdr.kind != KIND_INVITE {
                return false;
            }
            if !verify_event_sig(room, &last_inv.hdr, &empty_bh, &last_inv.sig) {
                return false;
            }
            let Some(inv_tgt) = last_inv.hdr.tgt else {
                return false;
            };
            let Some(ref card) = last_inv.hdr.card else {
                return false;
            };
            if card.owner != inv_tgt || !card.verify() {
                return false;
            }
            if inv_tgt != ev.sender
                || ev.reply != Some((last_inv.hdr.sender, last_inv.hdr.seq))
                || last_inv.hdr.sender == inv_tgt
                || last_inv.hdr.mem_gen < 1
            {
                return false;
            }
            admitted.contains(&(last_inv.hdr.sender, last_inv.hdr.imn))
        }
        _ => false,
    }
}

/// Pure proof-walk verification for an `Introduction`.
/// Requires exact chain shape: empty chain iff `owner` is a founder; otherwise even number of
/// `(inv, jn)` links where each successive inviter equals the preceding joiner at that join's
/// accepted membership number, and the terminal join belongs to `owner`.
pub fn verify_intro_proof_real(
    room: &[u8; 32],
    founders: &[[u8; 32]],
    owner: &[u8; 32],
    proof: &[SignedBareEvent],
    proof_max: usize,
) -> bool {
    if proof.len() > proof_max || !proof.len().is_multiple_of(2) {
        return false;
    }
    if proof.is_empty() {
        return founders.contains(owner);
    }
    let empty_bh = empty_body_hash();
    let pairs = proof.len() / 2;
    let mut prev_joiner: Option<([u8; 32], u64)> = None;

    for k in 0..pairs {
        let Some(inv) = proof.get(k.saturating_mul(2)) else {
            return false;
        };
        let Some(jn) = proof.get(k.saturating_mul(2).saturating_add(1)) else {
            return false;
        };
        if inv.hdr.kind != KIND_INVITE || jn.hdr.kind != KIND_JOIN {
            return false;
        }
        if !verify_event_sig(room, &inv.hdr, &empty_bh, &inv.sig)
            || !verify_event_sig(room, &jn.hdr, &empty_bh, &jn.sig)
        {
            return false;
        }
        let Some(inv_tgt) = inv.hdr.tgt else {
            return false;
        };
        let Some(ref card) = inv.hdr.card else {
            return false;
        };
        let Some(ref ka) = jn.hdr.ka else {
            return false;
        };
        if card.owner != inv_tgt || !card.verify() {
            return false;
        }
        if ka.owner != jn.hdr.sender || !ka.verify() {
            return false;
        }
        if inv.hdr.mem_gen < 1 || inv.hdr.sender == inv_tgt {
            return false;
        }
        if jn.hdr.sender != inv_tgt || jn.hdr.reply != Some((inv.hdr.sender, inv.hdr.seq)) {
            return false;
        }
        match prev_joiner {
            None => {
                if inv.hdr.imn != 1 || !founders.contains(&inv.hdr.sender) {
                    return false;
                }
            }
            Some((pj, pgen)) => {
                if inv.hdr.sender != pj || inv.hdr.imn != pgen {
                    return false;
                }
            }
        }
        prev_joiner = Some((jn.hdr.sender, inv.hdr.mem_gen));
    }

    matches!(prev_joiner, Some((last_peer, _)) if &last_peer == owner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::{ed25519_keypair_from_seed, hpke_derive_keypair};

    #[test]
    fn introduction_ask_flag_is_signed_and_tamper_evident() -> Result<(), String> {
        let (sk, pk) = ed25519_keypair_from_seed([0x42; 32]);
        let (_enc_sk, enc_pk) = hpke_derive_keypair(&[0x43; 32]);
        let ka = RealKeyAnnounce::sign(&sk, pk, 0, enc_pk);
        if !ka.verify() {
            return Err("ka.verify failed".to_string());
        }

        let intro = RealIntroduction::sign(&sk, ka.clone(), false, Vec::new());
        if !intro.verify_sig() {
            return Err("intro.verify_sig failed".to_string());
        }

        // Round-trip CBOR preserves validity.
        let wire = pack_introduction_payload(&intro);
        if wire.first().copied() != Some(FORM_INTRODUCTION) {
            return Err("missing FORM_INTRODUCTION prefix".to_string());
        }
        let val = decode_cbor(wire.get(1..).unwrap_or(&[])).map_err(|e| format!("{e:?}"))?;
        let parsed = RealIntroduction::from_cbor(&val).map_err(|e| format!("{e:?}"))?;
        if parsed != intro || !parsed.verify_sig() {
            return Err("round-tripped Introduction mismatch or failed sig".to_string());
        }

        // Flipping `ask` breaks signature verification.
        let mut flipped = parsed;
        flipped.ask = !flipped.ask;
        if flipped.verify_sig() {
            return Err("flipped ask=true unexpectedly verified".to_string());
        }

        // Signing with `ask = true` also verifies, and flipping to `false` fails.
        let mut intro_true = RealIntroduction::sign(&sk, ka, true, Vec::new());
        if !intro_true.verify_sig() {
            return Err("intro(ask=true).verify_sig failed".to_string());
        }
        intro_true.ask = false;
        if intro_true.verify_sig() {
            return Err("flipped ask=false unexpectedly verified".to_string());
        }
        Ok(())
    }
}
