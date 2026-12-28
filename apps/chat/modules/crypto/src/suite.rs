//! Cryptographic suite abstraction for `chat-crypto`.
//!
//! - Default build: real RFC 9180 HPKE Base, RFC 8032 Ed25519 (`verify_strict`),
//!   RFC 8439 ChaCha20-Poly1305, BLAKE3, and RFC 8949 deterministic CBOR.
//! - Test-only `symbolic-wire` feature: readable stand-in for the cipher used by stepped tests.

use chat_proto::{BareSignedEvent, FrameBody, KeyAnnounce, PeerId};

#[derive(Debug, Clone)]
pub struct IdentityKeys {
    pub peer_id: PeerId,
    pub sign_sk: [u8; 32],
    pub sign_pk: [u8; 32],
    pub enc_sk: [u8; 32],
    pub enc_pk: [u8; 32],
}

#[derive(Debug, Clone)]
pub enum ParsedInbound {
    BadVersion,
    Misrouted,
    BadFrameSig,
    Undecryptable,
    KeyAnnounce(KeyAnnounce),
    Introduction {
        ka: KeyAnnounce,
        ask: bool,
        proof: Vec<BareSignedEvent>,
        sig: Vec<u8>,
    },
    Opened {
        body: FrameBody,
    },
}

pub struct SealArgs<'a> {
    pub src_sk: &'a [u8; 32],
    pub room: &'a str,
    pub src: &'a str,
    pub dst: &'a str,
    pub dst_epoch: u64,
    pub dst_enc: &'a [u8; 32],
    pub sealed_ctr: u64,
    pub body: &'a FrameBody,
    pub ephem_ikm: [u8; 32],
    pub mutant_code: u8,
}

// Production real-crypto suite

#[cfg(not(feature = "symbolic-wire"))]
mod imp {
    use super::{IdentityKeys, ParsedInbound, SealArgs};
    use chat_crypto_core::cbor::{CborError, CborVal, decode_cbor, encode_cbor};
    use chat_crypto_core::primitives::{
        att_open_chunk, att_seal_chunk, ed25519_keypair_from_seed, hex_decode_32, hex_encode, hpke_derive_keypair,
    };
    use chat_crypto_core::wire::{
        CLASS_BULK, CLASS_DISP, CLASS_REL, FORM_INTRODUCTION, FORM_KEYANNOUNCE, FORM_SEALED, FrameOpenErr, KIND_INVITE,
        KIND_JOIN, KIND_LEAVE, KIND_TEXT, RealAttDescriptor, RealEventHdr, RealIntroduction, RealKeyAnnounce,
        RealTextBody, SignedBareEvent, WIRE_VERSION, empty_body_hash, open_wire_frame, pack_aad_98,
        pack_introduction_payload, pack_key_announce_payload, seal_wire_frame, sign_event, verify_event_proof_real,
        verify_event_sig as core_verify_event_sig, verify_intro_proof_real,
    };
    use chat_proto::{
        AttachmentDesc, BareSignedEvent, CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM, Envelope, Event, EventBody, EventHdr,
        EventId, EventKind, FrameBody, FrameClass, KeyAnnounce, PROTOCOL_VERSION, PeerId, PresenceState, RoomId,
        TypingInfo,
    };
    use std::collections::BTreeMap;

    fn class_to_u8(c: FrameClass) -> u8 {
        match c {
            FrameClass::Rel => CLASS_REL,
            FrameClass::Disp => CLASS_DISP,
            FrameClass::Bulk => CLASS_BULK,
        }
    }

    fn kind_to_u64(k: EventKind) -> u64 {
        match k {
            EventKind::Text => KIND_TEXT,
            EventKind::Invite => KIND_INVITE,
            EventKind::Join => KIND_JOIN,
            EventKind::Leave => KIND_LEAVE,
        }
    }

    fn u64_to_kind(k: u64) -> Option<EventKind> {
        match k {
            KIND_TEXT => Some(EventKind::Text),
            KIND_INVITE => Some(EventKind::Invite),
            KIND_JOIN => Some(EventKind::Join),
            KIND_LEAVE => Some(EventKind::Leave),
            _ => None,
        }
    }

    fn to_real_ka(ka: &KeyAnnounce) -> Result<RealKeyAnnounce, &'static str> {
        let owner = hex_decode_32(&ka.owner)?;
        if ka.sig.len() != 64 {
            return Err("key announce sig must be 64 bytes");
        }
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&ka.sig);
        Ok(RealKeyAnnounce {
            owner,
            epoch: ka.epoch,
            enc: ka.enc,
            sig,
        })
    }

    fn from_real_ka(ka: &RealKeyAnnounce) -> KeyAnnounce {
        KeyAnnounce {
            owner: hex_encode(&ka.owner),
            epoch: ka.epoch,
            enc: ka.enc,
            sig: ka.sig.to_vec(),
        }
    }

    fn to_real_hdr(h: &EventHdr) -> Result<RealEventHdr, &'static str> {
        let sender = hex_decode_32(&h.sender)?;
        let reply = match &h.reply {
            Some(r) => Some((hex_decode_32(&r.sender)?, r.seq)),
            None => None,
        };
        let tgt = match &h.tgt {
            Some(t) => Some(hex_decode_32(t)?),
            None => None,
        };
        let card = match &h.card {
            Some(c) => Some(to_real_ka(c)?),
            None => None,
        };
        let ka = match &h.ka {
            Some(k) => Some(to_real_ka(k)?),
            None => None,
        };
        Ok(RealEventHdr {
            kind: kind_to_u64(h.kind),
            sender,
            seq: h.seq,
            lam: h.lam,
            reply,
            tgt,
            mem_gen: h.mem_gen,
            att: h.att,
            imn: h.imn,
            pl: h.pl,
            pn: h.pn,
            card,
            ka,
        })
    }

    fn from_real_hdr(h: &RealEventHdr) -> Result<EventHdr, CborError> {
        let kind = u64_to_kind(h.kind).ok_or(CborError::TypeMismatch("event kind"))?;
        Ok(EventHdr {
            kind,
            sender: hex_encode(&h.sender),
            seq: h.seq,
            lam: h.lam,
            reply: h.reply.map(|(s, q)| EventId::new(hex_encode(&s), q)),
            tgt: h.tgt.map(|t| hex_encode(&t)),
            mem_gen: h.mem_gen,
            att: h.att,
            imn: h.imn,
            pl: h.pl,
            pn: h.pn,
            card: h.card.as_ref().map(from_real_ka),
            ka: h.ka.as_ref().map(from_real_ka),
        })
    }

    fn to_real_text_body(b: &EventBody) -> Result<RealTextBody, &'static str> {
        if b.salt.len() != 32 {
            return Err("text body salt must be 32 bytes");
        }
        let mut salt = [0u8; 32];
        salt.copy_from_slice(&b.salt);
        let descriptor = match &b.attachment {
            Some(a) => Some(RealAttDescriptor {
                root: a.root,
                size: a.size,
                n_chunks: a.n_chunks,
                chunk_size: a.chunk_size,
                name: a.name.clone(),
                mime: a.mime.clone(),
                key_ref: hex_decode_32(&a.key_ref)?,
            }),
            None => None,
        };
        Ok(RealTextBody {
            salt,
            text: b.text.clone(),
            descriptor,
        })
    }

    fn from_real_text_body(b: &RealTextBody) -> EventBody {
        EventBody {
            salt: b.salt.to_vec(),
            text: b.text.clone(),
            attachment: b.descriptor.as_ref().map(|d| AttachmentDesc {
                root: d.root,
                size: d.size,
                n_chunks: d.n_chunks,
                chunk_size: d.chunk_size,
                name: d.name.clone(),
                mime: d.mime.clone(),
                key_ref: hex_encode(&d.key_ref),
            }),
        }
    }

    fn to_signed_bare(b: &BareSignedEvent) -> Result<SignedBareEvent, &'static str> {
        let hdr = to_real_hdr(&b.hdr)?;
        if b.sig.len() != 64 {
            return Err("bare event sig must be 64 bytes");
        }
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&b.sig);
        Ok(SignedBareEvent { hdr, sig })
    }

    fn from_signed_bare(b: &SignedBareEvent) -> Result<BareSignedEvent, CborError> {
        Ok(BareSignedEvent {
            hdr: from_real_hdr(&b.hdr)?,
            sig: b.sig.to_vec(),
        })
    }

    fn encode_have_bitset(indices: &[u32]) -> Vec<u8> {
        let Some(&max_idx) = indices.iter().max() else {
            return Vec::new();
        };
        let n_bytes = (max_idx as usize / 8).saturating_add(1);
        let mut out = vec![0u8; n_bytes];
        for &idx in indices {
            let byte_i = (idx as usize) / 8;
            let bit_i = (idx as usize) % 8;
            if let Some(slot) = out.get_mut(byte_i) {
                *slot |= 1u8 << bit_i;
            }
        }
        out
    }

    fn decode_have_bitset(bytes: &[u8]) -> Vec<u32> {
        let mut out = Vec::new();
        for (byte_i, &b) in bytes.iter().enumerate() {
            if b == 0 {
                continue;
            }
            for bit_i in 0..8usize {
                if (b & (1u8 << bit_i)) != 0 {
                    let idx = byte_i.saturating_mul(8).saturating_add(bit_i);
                    if let Ok(u) = u32::try_from(idx) {
                        out.push(u);
                    }
                }
            }
        }
        out
    }

    fn frame_body_to_cbor(body: &FrameBody) -> Result<(&'static str, CborVal), &'static str> {
        match body {
            FrameBody::Events { evs, more } => {
                let mut ev_vals = Vec::with_capacity(evs.len());
                for ev in evs {
                    let rhdr = to_real_hdr(&ev.hdr)?;
                    let content = if ev.nb {
                        if ev.body_hash.len() != 32 {
                            return Err("nb event missing 32-byte bh");
                        }
                        CborVal::Bytes(ev.body_hash.clone())
                    } else if ev.hdr.kind == EventKind::Text {
                        let b = ev.body.as_ref().ok_or("full text event missing body")?;
                        to_real_text_body(b)?.to_cbor()
                    } else {
                        CborVal::Array(Vec::new())
                    };
                    if ev.sig.len() != 64 {
                        return Err("event sig must be 64 bytes");
                    }
                    let mut p_vals = Vec::with_capacity(ev.proof.len());
                    for p in &ev.proof {
                        p_vals.push(to_signed_bare(p)?.to_cbor());
                    }
                    ev_vals.push(CborVal::Array(vec![
                        rhdr.to_cbor(),
                        CborVal::Bool(ev.nb),
                        content,
                        CborVal::Bytes(ev.sig.clone()),
                        CborVal::Array(p_vals),
                    ]));
                }
                Ok((
                    "events",
                    CborVal::Array(vec![CborVal::Array(ev_vals), CborVal::Bool(*more)]),
                ))
            }
            FrameBody::Advert {
                vc,
                back,
                inc,
                ctr,
                need_body,
            } => {
                let mut vc_vals = Vec::new();
                for (p, &k) in vc {
                    if k >= 1 {
                        vc_vals.push(CborVal::Array(vec![
                            CborVal::Bytes(hex_decode_32(p)?.to_vec()),
                            CborVal::Uint(k),
                        ]));
                    }
                }
                let mut nb_vals = Vec::with_capacity(need_body.len());
                for id in need_body {
                    nb_vals.push(CborVal::Array(vec![
                        CborVal::Bytes(hex_decode_32(&id.sender)?.to_vec()),
                        CborVal::Uint(id.seq),
                    ]));
                }
                Ok((
                    "advert",
                    CborVal::Array(vec![
                        CborVal::Array(vc_vals),
                        CborVal::Bool(*back),
                        CborVal::Uint(*inc),
                        CborVal::Uint(*ctr),
                        CborVal::Array(nb_vals),
                    ]),
                ))
            }
            FrameBody::Presence {
                inc,
                ctr,
                state,
                typing,
            } => {
                let st_u = match state {
                    PresenceState::Online => 0u64,
                    PresenceState::Away => 1u64,
                    PresenceState::Offline => 2u64,
                };
                let typ_val = match typing {
                    Some(t) => CborVal::Array(vec![CborVal::Bool(t.on), CborVal::Uint(t.mark)]),
                    None => CborVal::Null,
                };
                Ok((
                    "presence",
                    CborVal::Array(vec![
                        CborVal::Uint(*inc),
                        CborVal::Uint(*ctr),
                        CborVal::Uint(st_u),
                        typ_val,
                    ]),
                ))
            }
            FrameBody::ChunkReq { att, idx } => {
                let att_val = CborVal::Array(vec![
                    CborVal::Bytes(hex_decode_32(&att.sender)?.to_vec()),
                    CborVal::Uint(att.seq),
                ]);
                let idx_vals: Vec<CborVal> = idx.iter().map(|&i| CborVal::Uint(u64::from(i))).collect();
                Ok(("chunkreq", CborVal::Array(vec![att_val, CborVal::Array(idx_vals)])))
            }
            FrameBody::Have { att, have } => {
                let att_val = CborVal::Array(vec![
                    CborVal::Bytes(hex_decode_32(&att.sender)?.to_vec()),
                    CborVal::Uint(att.seq),
                ]);
                let bitset = encode_have_bitset(have);
                Ok(("have", CborVal::Array(vec![att_val, CborVal::Bytes(bitset)])))
            }
            FrameBody::Chunk { att, i, data, proof } => {
                let att_val = CborVal::Array(vec![
                    CborVal::Bytes(hex_decode_32(&att.sender)?.to_vec()),
                    CborVal::Uint(att.seq),
                ]);
                let p_vals: Vec<CborVal> = proof.iter().map(|h| CborVal::Bytes(h.to_vec())).collect();
                Ok((
                    "chunk",
                    CborVal::Array(vec![
                        att_val,
                        CborVal::Uint(u64::from(*i)),
                        CborVal::Bytes(data.clone()),
                        CborVal::Array(p_vals),
                    ]),
                ))
            }
        }
    }

    fn decode_event_id_cbor(v: &CborVal) -> Result<EventId, CborError> {
        let a = v.as_array_exact(2)?;
        let s = a.first().ok_or(CborError::Truncated)?.as_bstr32()?;
        let q = a.get(1).ok_or(CborError::Truncated)?.as_u64()?;
        Ok(EventId::new(hex_encode(&s), q))
    }

    fn cbor_to_frame_body(kind: &str, body: &CborVal) -> Result<FrameBody, CborError> {
        match kind {
            "events" => {
                let a = body.as_array_exact(2)?;
                let ev_arr = a.first().ok_or(CborError::Truncated)?.as_array()?;
                let more = a.get(1).ok_or(CborError::Truncated)?.as_bool()?;
                let mut evs = Vec::with_capacity(ev_arr.len());
                for item in ev_arr {
                    let ea = item.as_array_exact(5)?;
                    let rhdr = RealEventHdr::from_cbor(ea.first().ok_or(CborError::Truncated)?)?;
                    let hdr = from_real_hdr(&rhdr)?;
                    let nb = ea.get(1).ok_or(CborError::Truncated)?.as_bool()?;
                    let content = ea.get(2).ok_or(CborError::Truncated)?;
                    let sig = ea.get(3).ok_or(CborError::Truncated)?.as_bstr64()?;
                    let proof_arr = ea.get(4).ok_or(CborError::Truncated)?.as_array()?;
                    let mut proof = Vec::with_capacity(proof_arr.len());
                    for p in proof_arr {
                        proof.push(from_signed_bare(&SignedBareEvent::from_cbor(p)?)?);
                    }
                    let (ev_body, bh) = if nb {
                        let bh32 = content.as_bstr32()?;
                        (None, bh32.to_vec())
                    } else if hdr.kind == EventKind::Text {
                        let tb = RealTextBody::from_cbor(content)?;
                        let bh32 = tb.body_hash();
                        (Some(from_real_text_body(&tb)), bh32.to_vec())
                    } else {
                        let empty = content.as_array_exact(0)?;
                        let _ = empty;
                        (None, empty_body_hash().to_vec())
                    };
                    evs.push(Event {
                        hdr,
                        body: ev_body,
                        body_hash: bh,
                        sig: sig.to_vec(),
                        proof,
                        nb,
                    });
                }
                Ok(FrameBody::Events { evs, more })
            }
            "advert" => {
                let a = body.as_array_exact(5)?;
                let vc_arr = a.first().ok_or(CborError::Truncated)?.as_array()?;
                let mut vc = BTreeMap::new();
                let mut prev_p: Option<[u8; 32]> = None;
                for item in vc_arr {
                    let pair = item.as_array_exact(2)?;
                    let p = pair.first().ok_or(CborError::Truncated)?.as_bstr32()?;
                    let k = pair.get(1).ok_or(CborError::Truncated)?.as_u64()?;
                    if k == 0 {
                        return Err(CborError::TypeMismatch("vc entry k must be >= 1"));
                    }
                    if let Some(pp) = prev_p
                        && p <= pp
                    {
                        return Err(CborError::TypeMismatch("vc not strictly sorted"));
                    }
                    prev_p = Some(p);
                    vc.insert(hex_encode(&p), k);
                }
                let back = a.get(1).ok_or(CborError::Truncated)?.as_bool()?;
                let inc = a.get(2).ok_or(CborError::Truncated)?.as_u64()?;
                let ctr = a.get(3).ok_or(CborError::Truncated)?.as_u64()?;
                let nb_arr = a.get(4).ok_or(CborError::Truncated)?.as_array()?;
                let mut need_body = Vec::with_capacity(nb_arr.len());
                let mut prev_nb: Option<([u8; 32], u64)> = None;
                for item in nb_arr {
                    let pair = item.as_array_exact(2)?;
                    let s = pair.first().ok_or(CborError::Truncated)?.as_bstr32()?;
                    let q = pair.get(1).ok_or(CborError::Truncated)?.as_u64()?;
                    if let Some(pnb) = prev_nb
                        && (s, q) <= pnb
                    {
                        return Err(CborError::TypeMismatch("need_body not strictly sorted"));
                    }
                    prev_nb = Some((s, q));
                    need_body.push(EventId::new(hex_encode(&s), q));
                }
                Ok(FrameBody::Advert {
                    vc,
                    back,
                    inc,
                    ctr,
                    need_body,
                })
            }
            "presence" => {
                let a = body.as_array_exact(4)?;
                let inc = a.first().ok_or(CborError::Truncated)?.as_u64()?;
                let ctr = a.get(1).ok_or(CborError::Truncated)?.as_u64()?;
                let st_u = a.get(2).ok_or(CborError::Truncated)?.as_u64()?;
                let state = match st_u {
                    0 => PresenceState::Online,
                    1 => PresenceState::Away,
                    2 => PresenceState::Offline,
                    _ => return Err(CborError::TypeMismatch("invalid presence state")),
                };
                let typ_v = a.get(3).ok_or(CborError::Truncated)?;
                let typing = if typ_v.is_null() {
                    None
                } else {
                    let ta = typ_v.as_array_exact(2)?;
                    Some(TypingInfo {
                        on: ta.first().ok_or(CborError::Truncated)?.as_bool()?,
                        mark: ta.get(1).ok_or(CborError::Truncated)?.as_u64()?,
                    })
                };
                Ok(FrameBody::Presence {
                    inc,
                    ctr,
                    state,
                    typing,
                })
            }
            "chunkreq" => {
                let a = body.as_array_exact(2)?;
                let att = decode_event_id_cbor(a.first().ok_or(CborError::Truncated)?)?;
                let idx_arr = a.get(1).ok_or(CborError::Truncated)?.as_array()?;
                let mut idx = Vec::with_capacity(idx_arr.len());
                for item in idx_arr {
                    let u = item.as_u64()?;
                    let i = u32::try_from(u).map_err(|_| CborError::TooLarge)?;
                    idx.push(i);
                }
                Ok(FrameBody::ChunkReq { att, idx })
            }
            "have" => {
                let a = body.as_array_exact(2)?;
                let att = decode_event_id_cbor(a.first().ok_or(CborError::Truncated)?)?;
                let bits = a.get(1).ok_or(CborError::Truncated)?.as_bytes()?;
                Ok(FrameBody::Have {
                    att,
                    have: decode_have_bitset(bits),
                })
            }
            "chunk" => {
                let a = body.as_array_exact(4)?;
                let att = decode_event_id_cbor(a.first().ok_or(CborError::Truncated)?)?;
                let i_u64 = a.get(1).ok_or(CborError::Truncated)?.as_u64()?;
                let i = u32::try_from(i_u64).map_err(|_| CborError::TooLarge)?;
                let data = a.get(2).ok_or(CborError::Truncated)?.as_bytes()?.to_vec();
                let p_arr = a.get(3).ok_or(CborError::Truncated)?.as_array()?;
                let mut proof = Vec::with_capacity(p_arr.len());
                for item in p_arr {
                    proof.push(item.as_bstr32()?);
                }
                Ok(FrameBody::Chunk { att, i, data, proof })
            }
            _ => Err(CborError::TypeMismatch("unknown frame kind")),
        }
    }

    pub fn generate_identity(_peer_label: &str, rand_sign: [u8; 32], rand_enc: [u8; 32]) -> IdentityKeys {
        let (sign_sk, sign_pk) = ed25519_keypair_from_seed(rand_sign);
        let (enc_sk, enc_pk) = hpke_derive_keypair(&rand_enc);
        IdentityKeys {
            peer_id: hex_encode(&sign_pk),
            sign_sk,
            sign_pk,
            enc_sk,
            enc_pk,
        }
    }

    pub fn derive_next_enc_key(_peer_id: &str, _next_epoch: u64, rand_enc: [u8; 32]) -> ([u8; 32], [u8; 32]) {
        hpke_derive_keypair(&rand_enc)
    }

    pub fn sign_key_announce(
        sign_sk: &[u8; 32],
        owner: &str,
        epoch: u64,
        enc_pk: [u8; 32],
    ) -> Result<KeyAnnounce, &'static str> {
        let owner_32 = hex_decode_32(owner)?;
        let rka = RealKeyAnnounce::sign(sign_sk, owner_32, epoch, enc_pk);
        Ok(from_real_ka(&rka))
    }

    pub fn verify_key_announce(ka: &KeyAnnounce) -> bool {
        let Ok(rka) = to_real_ka(ka) else {
            return false;
        };
        rka.verify()
    }

    pub fn compute_body_hash(body: &EventBody) -> Result<Vec<u8>, &'static str> {
        let tb = to_real_text_body(body)?;
        Ok(tb.body_hash().to_vec())
    }

    pub fn sign_own_event(
        room: &str,
        sign_sk: &[u8; 32],
        hdr: EventHdr,
        mut body: Option<EventBody>,
        rand_salt: Option<[u8; 32]>,
    ) -> Result<Event, &'static str> {
        let room_32 = hex_decode_32(room)?;
        let rhdr = to_real_hdr(&hdr)?;
        let bh = if hdr.kind == EventKind::Text {
            let b = body.as_mut().ok_or("text event missing body")?;
            if b.salt.is_empty() {
                let s = rand_salt.ok_or("missing random salt")?;
                b.salt = s.to_vec();
            }
            to_real_text_body(b)?.body_hash()
        } else {
            empty_body_hash()
        };
        let sig = sign_event(sign_sk, &room_32, &rhdr, &bh);
        Ok(Event {
            hdr,
            body,
            body_hash: bh.to_vec(),
            sig: sig.to_vec(),
            proof: Vec::new(),
            nb: false,
        })
    }

    pub fn verify_event_sig(room: &str, ev: &Event) -> bool {
        let Ok(room_32) = hex_decode_32(room) else {
            return false;
        };
        let Ok(rhdr) = to_real_hdr(&ev.hdr) else {
            return false;
        };
        if ev.sig.len() != 64 {
            return false;
        }
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&ev.sig);
        let bh = if ev.nb {
            if ev.body_hash.len() != 32 {
                return false;
            }
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&ev.body_hash);
            arr
        } else if ev.hdr.kind == EventKind::Text {
            let Some(ref b) = ev.body else {
                return false;
            };
            let Ok(tb) = to_real_text_body(b) else {
                return false;
            };
            let computed = tb.body_hash();
            if !ev.body_hash.is_empty() && ev.body_hash.as_slice() != computed.as_slice() {
                return false;
            }
            computed
        } else {
            empty_body_hash()
        };
        core_verify_event_sig(&room_32, &rhdr, &bh, &sig)
    }

    pub fn verify_event_proof(room: &str, founders: &[PeerId], ev: &Event, proof_max: usize) -> bool {
        let Ok(room_32) = hex_decode_32(room) else {
            return false;
        };
        let Ok(rhdr) = to_real_hdr(&ev.hdr) else {
            return false;
        };
        let mut f32 = Vec::with_capacity(founders.len());
        for f in founders {
            let Ok(b) = hex_decode_32(f) else {
                return false;
            };
            f32.push(b);
        }
        let mut proof = Vec::with_capacity(ev.proof.len());
        for p in &ev.proof {
            let Ok(sb) = to_signed_bare(p) else {
                return false;
            };
            proof.push(sb);
        }
        verify_event_proof_real(&room_32, &f32, &rhdr, &proof, proof_max)
    }

    pub fn verify_intro_proof(
        room: &str,
        founders: &[PeerId],
        owner: &str,
        proof: &[BareSignedEvent],
        proof_max: usize,
    ) -> bool {
        let Ok(room_32) = hex_decode_32(room) else {
            return false;
        };
        let Ok(owner_32) = hex_decode_32(owner) else {
            return false;
        };
        let mut f32 = Vec::with_capacity(founders.len());
        for f in founders {
            let Ok(b) = hex_decode_32(f) else {
                return false;
            };
            f32.push(b);
        }
        let mut rproof = Vec::with_capacity(proof.len());
        for p in proof {
            let Ok(sb) = to_signed_bare(p) else {
                return false;
            };
            rproof.push(sb);
        }
        verify_intro_proof_real(&room_32, &f32, &owner_32, &rproof, proof_max)
    }

    pub fn pack_key_announce_wire(ka: &KeyAnnounce) -> Result<Vec<u8>, &'static str> {
        let rka = to_real_ka(ka)?;
        Ok(pack_key_announce_payload(&rka))
    }

    pub fn pack_introduction_wire(
        sign_sk: &[u8; 32],
        ka: &KeyAnnounce,
        ask: bool,
        proof: &[BareSignedEvent],
    ) -> Result<Vec<u8>, &'static str> {
        let rka = to_real_ka(ka)?;
        let mut rproof = Vec::with_capacity(proof.len());
        for p in proof {
            rproof.push(to_signed_bare(p)?);
        }
        Ok(pack_introduction_payload(&RealIntroduction::sign(
            sign_sk, rka, ask, rproof,
        )))
    }

    pub fn verify_intro_sig(ka: &KeyAnnounce, ask: bool, sig: &[u8]) -> bool {
        let Ok(rka) = to_real_ka(ka) else {
            return false;
        };
        if sig.len() != 64 {
            return false;
        }
        let mut sig_arr = [0u8; 64];
        sig_arr.copy_from_slice(sig);
        let ri = RealIntroduction {
            ka: rka,
            ask,
            proof: Vec::new(),
            sig: sig_arr,
        };
        ri.verify_sig()
    }

    pub fn seal_frame(args: SealArgs<'_>) -> Result<Envelope, &'static str> {
        let room_32 = hex_decode_32(args.room)?;
        let src_32 = hex_decode_32(args.src)?;
        let dst_32 = hex_decode_32(args.dst)?;
        let class = args.body.frame_class();
        let aad = pack_aad_98(WIRE_VERSION, &room_32, &src_32, &dst_32, class_to_u8(class));
        let (kind_str, body_cbor) = frame_body_to_cbor(args.body)?;
        let (_enc, payload) = seal_wire_frame(args.src_sk, &aad, args.dst_enc, kind_str, body_cbor, args.ephem_ikm)
            .map_err(|_| "HPKE seal failed")?;
        Ok(Envelope {
            v: PROTOCOL_VERSION,
            room: args.room.to_string(),
            dst: args.dst.to_string(),
            src: args.src.to_string(),
            class,
            sealed_body: payload,
        })
    }

    pub fn parse_and_open_inbound(
        env: &Envelope,
        my_peer: &str,
        _my_enc_epoch: u64,
        my_enc_sk: &[u8; 32],
        known_rooms: &[RoomId],
        mutant_code: u8,
    ) -> ParsedInbound {
        // Check protocol version, 32-byte envelope fields, form byte, and unsealed class.
        if env.v != PROTOCOL_VERSION {
            return ParsedInbound::BadVersion;
        }
        let Ok(room_32) = hex_decode_32(&env.room) else {
            return ParsedInbound::BadVersion;
        };
        let Ok(src_32) = hex_decode_32(&env.src) else {
            return ParsedInbound::BadVersion;
        };
        let Ok(dst_32) = hex_decode_32(&env.dst) else {
            return ParsedInbound::BadVersion;
        };
        let Some(&form) = env.sealed_body.first() else {
            return ParsedInbound::BadVersion;
        };
        if form != FORM_KEYANNOUNCE && form != FORM_SEALED && form != FORM_INTRODUCTION {
            return ParsedInbound::BadVersion;
        }
        let Some(rest) = env.sealed_body.get(1..) else {
            return ParsedInbound::BadVersion;
        };

        // Destination must be this peer.
        if env.dst != my_peer {
            return ParsedInbound::Misrouted;
        }
        // Room must be one this client runs.
        if !known_rooms.iter().any(|r| r == &env.room) {
            return ParsedInbound::Misrouted;
        }

        // Unsealed KeyAnnounce or Introduction.
        if form == FORM_KEYANNOUNCE {
            if env.class != FrameClass::Rel {
                return ParsedInbound::BadVersion;
            }
            let Ok(v) = decode_cbor(rest) else {
                return ParsedInbound::BadFrameSig;
            };
            let Ok(rka) = RealKeyAnnounce::from_cbor(&v) else {
                return ParsedInbound::BadFrameSig;
            };
            return ParsedInbound::KeyAnnounce(from_real_ka(&rka));
        }
        if form == FORM_INTRODUCTION {
            if env.class != FrameClass::Rel {
                return ParsedInbound::BadVersion;
            }
            let Ok(v) = decode_cbor(rest) else {
                return ParsedInbound::BadFrameSig;
            };
            let Ok(ri) = RealIntroduction::from_cbor(&v) else {
                return ParsedInbound::BadFrameSig;
            };
            let mut proof = Vec::with_capacity(ri.proof.len());
            for sb in &ri.proof {
                let Ok(b) = from_signed_bare(sb) else {
                    return ParsedInbound::BadFrameSig;
                };
                proof.push(b);
            }
            return ParsedInbound::Introduction {
                ka: from_real_ka(&ri.ka),
                ask: ri.ask,
                proof,
                sig: ri.sig.to_vec(),
            };
        }

        // Sealed frame: HPKE open followed by inner CBOR, class, and Ed25519 signature check.
        let cls_u8 = class_to_u8(env.class);
        let aad = pack_aad_98(WIRE_VERSION, &room_32, &src_32, &dst_32, cls_u8);
        let opened = match open_wire_frame(my_enc_sk, &aad, &src_32, cls_u8, rest) {
            Ok(v) => v,
            Err(FrameOpenErr::Undecryptable) => {
                let _ = mutant_code == CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM;
                return ParsedInbound::Undecryptable;
            }
            Err(FrameOpenErr::BadFrameSig) => return ParsedInbound::BadFrameSig,
        };
        let Ok(body) = cbor_to_frame_body(&opened.0, &opened.1) else {
            return ParsedInbound::BadFrameSig;
        };
        let _ = encode_cbor;
        ParsedInbound::Opened { body }
    }

    pub fn draw_att_key(_peer: &str, _seq: u64, rand_bytes: [u8; 32]) -> String {
        hex_encode(&rand_bytes)
    }

    pub fn seal_att_chunk(
        ak: &str,
        room: &str,
        i: u64,
        n_chunks: u64,
        plaintext: &[u8],
        bad_key: bool,
    ) -> Result<Vec<u8>, &'static str> {
        let mut ak_32 = hex_decode_32(ak)?;
        if bad_key && let Some(first) = ak_32.first_mut() {
            *first ^= 0xff;
        }
        let room_32 = hex_decode_32(room)?;
        att_seal_chunk(&ak_32, &room_32, i, n_chunks, plaintext).map_err(|_| "att seal failed")
    }

    pub fn open_att_chunk(ak: &str, room: &str, i: u64, n_chunks: u64, stored: &[u8]) -> Result<Vec<u8>, &'static str> {
        let ak_32 = hex_decode_32(ak)?;
        let room_32 = hex_decode_32(room)?;
        att_open_chunk(&ak_32, &room_32, i, n_chunks, stored).map_err(|_| "att open failed")
    }
}

// Test-only symbolic suite

#[cfg(feature = "symbolic-wire")]
mod imp {
    use super::{IdentityKeys, ParsedInbound, SealArgs};
    use chat_crypto_core::primitives::{hex_decode_32, hex_encode};
    use chat_crypto_core::symbolic::{
        SymAttDesc, SymEventHdr, SymKeyAnnounce, sym_ak, sym_bh, sym_body_canon, sym_empty_bh, sym_enc, sym_event_sig,
        sym_frame_sig, sym_intro_sig, sym_make_ka, sym_open_chunk, sym_salt, sym_seal, sym_stored_chunk, sym_verify_ka,
    };
    use chat_proto::sym_wire::SymWirePayload;
    use chat_proto::{
        BareSignedEvent, CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM, CRYPTO_MUTANT_ACCEPT_OLD_KEY,
        CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY, Envelope, Event, EventBody, EventHdr, EventKind, FrameBody, FrameClass,
        KeyAnnounce, PROTOCOL_VERSION, PeerId, RoomId,
    };
    use funga_stroma::Codec;
    use std::collections::BTreeSet;

    fn ka_to_sym(ka: &KeyAnnounce) -> SymKeyAnnounce {
        SymKeyAnnounce {
            owner: ka.owner.clone(),
            epoch: ka.epoch,
            enc: hex_encode(&ka.enc),
            sig: hex_encode(&ka.sig),
        }
    }

    fn hdr_to_sym(h: &EventHdr) -> SymEventHdr {
        SymEventHdr {
            kind: h.kind.as_str().to_string(),
            sender: h.sender.clone(),
            seq: h.seq,
            lam: h.lam,
            reply: h.reply.as_ref().map(|r| (r.sender.clone(), r.seq)),
            tgt: h.tgt.clone(),
            mem_gen: h.mem_gen,
            has_att: h.att,
            imn: h.imn,
            pl: h.pl,
            pn: h.pn,
            card: h.card.as_ref().map(ka_to_sym),
            ka: h.ka.as_ref().map(ka_to_sym),
        }
    }

    fn body_to_canon(b: &EventBody) -> String {
        let salt_hex = if b.salt.is_empty() {
            None
        } else {
            Some(hex_encode(&b.salt))
        };
        let desc = b.attachment.as_ref().map(|a| SymAttDesc {
            root: hex_encode(&a.root),
            size: a.size,
            n_chunks: a.n_chunks,
            chunk_size: a.chunk_size,
            name: a.name.clone(),
            mime: a.mime.clone(),
            key_ref: a.key_ref.clone(),
        });
        sym_body_canon(salt_hex.as_deref(), &b.text, desc.as_ref())
    }

    fn expected_class(kind: &str) -> Option<FrameClass> {
        match kind {
            "Events" | "events" | "Advert" | "advert" | "ChunkReq" | "chunkreq" | "Have" | "have" => {
                Some(FrameClass::Rel)
            }
            "Presence" | "presence" => Some(FrameClass::Disp),
            "Chunk" | "chunk" => Some(FrameClass::Bulk),
            _ => None,
        }
    }

    fn sym_aad(v: u16, room: &str, src: &str, dst: &str, class: FrameClass) -> Vec<u8> {
        format!("{v}|{room}|{src}|{dst}|{}", class.as_str()).into_bytes()
    }

    pub fn generate_identity(peer_label: &str, _rand_sign: [u8; 32], _rand_enc: [u8; 32]) -> IdentityKeys {
        let enc_hex = sym_enc(peer_label, 0);
        let enc_pk = hex_decode_32(&enc_hex).unwrap_or([0u8; 32]);
        IdentityKeys {
            peer_id: peer_label.to_string(),
            sign_sk: [0u8; 32],
            sign_pk: [0u8; 32],
            enc_sk: enc_pk,
            enc_pk,
        }
    }

    pub fn derive_next_enc_key(peer_id: &str, next_epoch: u64, _rand_enc: [u8; 32]) -> ([u8; 32], [u8; 32]) {
        let enc_hex = sym_enc(peer_id, next_epoch);
        let enc_pk = hex_decode_32(&enc_hex).unwrap_or([0u8; 32]);
        (enc_pk, enc_pk)
    }

    pub fn sign_key_announce(
        _sign_sk: &[u8; 32],
        owner: &str,
        epoch: u64,
        enc_pk: [u8; 32],
    ) -> Result<KeyAnnounce, &'static str> {
        let enc_hex = hex_encode(&enc_pk);
        let sig_hex = chat_crypto_core::symbolic::sym_ka_sig(owner, epoch, &enc_hex);
        let sig = hex_decode_32(&sig_hex)?.to_vec();
        Ok(KeyAnnounce {
            owner: owner.to_string(),
            epoch,
            enc: enc_pk,
            sig,
        })
    }

    pub fn verify_key_announce(ka: &KeyAnnounce) -> bool {
        if ka.sig.len() != 32 {
            return false;
        }
        sym_verify_ka(&ka_to_sym(ka))
    }

    pub fn compute_body_hash(body: &EventBody) -> Result<Vec<u8>, &'static str> {
        let canon = body_to_canon(body);
        let bh_hex = sym_bh(&canon);
        Ok(hex_decode_32(&bh_hex)?.to_vec())
    }

    pub fn sign_own_event(
        room: &str,
        _sign_sk: &[u8; 32],
        hdr: EventHdr,
        mut body: Option<EventBody>,
        _rand_salt: Option<[u8; 32]>,
    ) -> Result<Event, &'static str> {
        let bh_hex = if hdr.kind == EventKind::Text {
            let b = body.as_mut().ok_or("text event missing body")?;
            if b.salt.is_empty() {
                let s_hex = sym_salt(room, &hdr.sender, hdr.seq);
                b.salt = hex_decode_32(&s_hex)?.to_vec();
            }
            sym_bh(&body_to_canon(b))
        } else {
            sym_empty_bh()
        };
        let sh = hdr_to_sym(&hdr);
        let sig_hex = sym_event_sig(room, &sh, &bh_hex);
        let bh = hex_decode_32(&bh_hex)?.to_vec();
        let sig = hex_decode_32(&sig_hex)?.to_vec();
        Ok(Event {
            hdr,
            body,
            body_hash: bh,
            sig,
            proof: Vec::new(),
            nb: false,
        })
    }

    pub fn verify_event_sig(room: &str, ev: &Event) -> bool {
        if ev.sig.len() != 32 {
            return false;
        }
        let bh_hex = if ev.nb {
            if ev.body_hash.len() != 32 {
                return false;
            }
            hex_encode(&ev.body_hash)
        } else if ev.hdr.kind == EventKind::Text {
            let Some(ref b) = ev.body else {
                return false;
            };
            let computed = sym_bh(&body_to_canon(b));
            if !ev.body_hash.is_empty() && hex_encode(&ev.body_hash) != computed {
                return false;
            }
            computed
        } else {
            sym_empty_bh()
        };
        let sh = hdr_to_sym(&ev.hdr);
        let expected = sym_event_sig(room, &sh, &bh_hex);
        hex_encode(&ev.sig) == expected
    }

    fn verify_bare_sig(room: &str, b: &BareSignedEvent) -> bool {
        if b.sig.len() != 32 {
            return false;
        }
        let sh = hdr_to_sym(&b.hdr);
        let expected = sym_event_sig(room, &sh, &sym_empty_bh());
        hex_encode(&b.sig) == expected
    }

    pub fn verify_event_proof(room: &str, founders: &[PeerId], ev: &Event, proof_max: usize) -> bool {
        if ev.proof.len() > proof_max {
            return false;
        }
        let mut admitted: BTreeSet<(String, u64)> = BTreeSet::new();
        for f in founders {
            admitted.insert((f.clone(), 1));
        }
        let body_links: &[BareSignedEvent] = match ev.hdr.kind {
            EventKind::Invite => &ev.proof,
            EventKind::Join => {
                if ev.proof.is_empty() {
                    return false;
                }
                let Some(p) = ev.proof.get(0..ev.proof.len().saturating_sub(1)) else {
                    return false;
                };
                p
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
            if inv.hdr.kind != EventKind::Invite || jn.hdr.kind != EventKind::Join {
                return false;
            }
            if !verify_bare_sig(room, inv) || !verify_bare_sig(room, jn) {
                return false;
            }
            let Some(ref inv_tgt) = inv.hdr.tgt else {
                return false;
            };
            let Some(ref card) = inv.hdr.card else {
                return false;
            };
            let Some(ref ka) = jn.hdr.ka else {
                return false;
            };
            if &card.owner != inv_tgt || !verify_key_announce(card) {
                return false;
            }
            if ka.owner != jn.hdr.sender || !verify_key_announce(ka) {
                return false;
            }
            if !admitted.contains(&(inv.hdr.sender.clone(), inv.hdr.imn)) {
                return false;
            }
            if &jn.hdr.sender != inv_tgt
                || jn.hdr.reply.as_ref() != Some(&chat_proto::EventId::new(&inv.hdr.sender, inv.hdr.seq))
                || inv.hdr.mem_gen < 1
                || &inv.hdr.sender == inv_tgt
            {
                return false;
            }
            admitted.insert((jn.hdr.sender.clone(), inv.hdr.mem_gen));
        }
        match ev.hdr.kind {
            EventKind::Invite => {
                let Some(ref ev_tgt) = ev.hdr.tgt else {
                    return false;
                };
                let Some(ref card) = ev.hdr.card else {
                    return false;
                };
                if &ev.hdr.sender == ev_tgt || ev.hdr.mem_gen < 1 {
                    return false;
                }
                if &card.owner != ev_tgt || !verify_key_announce(card) {
                    return false;
                }
                admitted.contains(&(ev.hdr.sender.clone(), ev.hdr.imn))
            }
            EventKind::Join => {
                let Some(last_inv) = ev.proof.last() else {
                    return false;
                };
                let Some(ref ev_ka) = ev.hdr.ka else {
                    return false;
                };
                if ev_ka.owner != ev.hdr.sender || !verify_key_announce(ev_ka) {
                    return false;
                }
                if last_inv.hdr.kind != EventKind::Invite || !verify_bare_sig(room, last_inv) {
                    return false;
                }
                let Some(ref inv_tgt) = last_inv.hdr.tgt else {
                    return false;
                };
                let Some(ref card) = last_inv.hdr.card else {
                    return false;
                };
                if &card.owner != inv_tgt || !verify_key_announce(card) {
                    return false;
                }
                if inv_tgt != &ev.hdr.sender
                    || ev.hdr.reply.as_ref() != Some(&chat_proto::EventId::new(&last_inv.hdr.sender, last_inv.hdr.seq))
                    || &last_inv.hdr.sender == inv_tgt
                    || last_inv.hdr.mem_gen < 1
                {
                    return false;
                }
                admitted.contains(&(last_inv.hdr.sender.clone(), last_inv.hdr.imn))
            }
            _ => false,
        }
    }

    pub fn verify_intro_proof(
        room: &str,
        founders: &[PeerId],
        owner: &str,
        proof: &[BareSignedEvent],
        proof_max: usize,
    ) -> bool {
        if proof.len() > proof_max || !proof.len().is_multiple_of(2) {
            return false;
        }
        if proof.is_empty() {
            return founders.iter().any(|f| f == owner);
        }
        let pairs = proof.len() / 2;
        let mut prev_joiner: Option<(String, u64)> = None;
        for k in 0..pairs {
            let Some(inv) = proof.get(k.saturating_mul(2)) else {
                return false;
            };
            let Some(jn) = proof.get(k.saturating_mul(2).saturating_add(1)) else {
                return false;
            };
            if inv.hdr.kind != EventKind::Invite || jn.hdr.kind != EventKind::Join {
                return false;
            }
            if !verify_bare_sig(room, inv) || !verify_bare_sig(room, jn) {
                return false;
            }
            let Some(ref inv_tgt) = inv.hdr.tgt else {
                return false;
            };
            let Some(ref card) = inv.hdr.card else {
                return false;
            };
            let Some(ref ka) = jn.hdr.ka else {
                return false;
            };
            if &card.owner != inv_tgt || !verify_key_announce(card) {
                return false;
            }
            if ka.owner != jn.hdr.sender || !verify_key_announce(ka) {
                return false;
            }
            if inv.hdr.mem_gen < 1 || &inv.hdr.sender == inv_tgt {
                return false;
            }
            if &jn.hdr.sender != inv_tgt
                || jn.hdr.reply.as_ref() != Some(&chat_proto::EventId::new(&inv.hdr.sender, inv.hdr.seq))
            {
                return false;
            }
            match prev_joiner {
                None => {
                    if inv.hdr.imn != 1 || !founders.iter().any(|f| f == &inv.hdr.sender) {
                        return false;
                    }
                }
                Some((ref pj, pgen)) => {
                    if &inv.hdr.sender != pj || inv.hdr.imn != pgen {
                        return false;
                    }
                }
            }
            prev_joiner = Some((jn.hdr.sender.clone(), inv.hdr.mem_gen));
        }
        matches!(prev_joiner, Some((ref last, _)) if last == owner)
    }

    pub fn pack_key_announce_wire(ka: &KeyAnnounce) -> Result<Vec<u8>, &'static str> {
        Ok(SymWirePayload::KeyAnnounce {
            ka: ka.clone(),
            malformed: false,
        }
        .to_bytes())
    }

    pub fn pack_introduction_wire(
        _sign_sk: &[u8; 32],
        ka: &KeyAnnounce,
        ask: bool,
        proof: &[BareSignedEvent],
    ) -> Result<Vec<u8>, &'static str> {
        let enc_hex = hex_encode(&ka.enc);
        let sig_hex = sym_intro_sig(&ka.owner, ka.epoch, &enc_hex, ask);
        let sig = hex_decode_32(&sig_hex)?.to_vec();
        Ok(SymWirePayload::Introduction {
            ka: ka.clone(),
            ask,
            proof: proof.to_vec(),
            sig,
            malformed: false,
        }
        .to_bytes())
    }

    pub fn verify_intro_sig(ka: &KeyAnnounce, ask: bool, sig: &[u8]) -> bool {
        if sig.len() != 32 {
            return false;
        }
        let enc_hex = hex_encode(&ka.enc);
        let expected = sym_intro_sig(&ka.owner, ka.epoch, &enc_hex, ask);
        hex_encode(sig) == expected
    }

    pub fn default_contact_card(owner: &str, epoch: u64) -> KeyAnnounce {
        let sk = sym_make_ka(owner, epoch);
        KeyAnnounce {
            owner: sk.owner,
            epoch: sk.epoch,
            enc: hex_decode_32(&sk.enc).unwrap_or([0u8; 32]),
            sig: hex_decode_32(&sk.sig).map_or_else(|_| Vec::new(), |b| b.to_vec()),
        }
    }

    pub fn seal_frame(args: SealArgs<'_>) -> Result<Envelope, &'static str> {
        let class = args.body.frame_class();
        let kind = args.body.kind_name().to_string();
        let body_bytes = args.body.to_bytes();
        let aad = sym_aad(PROTOCOL_VERSION, args.room, args.src, args.dst, class);
        let sig_hex = sym_frame_sig(args.src, &kind, &body_bytes, &aad);
        let frame_sig = hex_decode_32(&sig_hex)?.to_vec();
        let (enc_hex, ct_hex) = sym_seal(args.src, args.dst, args.dst_epoch, args.sealed_ctr, &body_bytes);
        let enc = hex_decode_32(&enc_hex)?;
        let ct_hash = hex_decode_32(&ct_hex)?;

        let mut mutant_leak = String::new();
        if args.mutant_code == CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY
            && let FrameBody::Events { evs, .. } = args.body
            && let Some(txt) = evs.iter().find_map(|e| e.body.as_ref().map(|b| b.text.clone()))
        {
            mutant_leak = txt;
        }

        let payload = SymWirePayload::Sealed {
            sealed_epoch: args.dst_epoch,
            enc,
            ct_hash,
            orig_v: PROTOCOL_VERSION,
            orig_room: args.room.to_string(),
            orig_src: args.src.to_string(),
            orig_dst: args.dst.to_string(),
            orig_class: class,
            kind,
            inner_body: args.body.clone(),
            frame_sig,
            corrupted: false,
            sig_ok_override: None,
            mutant_leak,
        };
        Ok(Envelope {
            v: PROTOCOL_VERSION,
            room: args.room.to_string(),
            dst: args.dst.to_string(),
            src: args.src.to_string(),
            class,
            sealed_body: payload.to_bytes(),
        })
    }

    pub fn parse_and_open_inbound(
        env: &Envelope,
        my_peer: &str,
        my_enc_epoch: u64,
        _my_enc_sk: &[u8; 32],
        known_rooms: &[RoomId],
        mutant_code: u8,
    ) -> ParsedInbound {
        // Check protocol version and payload framing.
        if env.v != PROTOCOL_VERSION {
            return ParsedInbound::BadVersion;
        }
        let Ok(payload) = SymWirePayload::from_bytes(&env.sealed_body) else {
            return ParsedInbound::BadVersion;
        };
        if matches!(payload, SymWirePayload::BadForm { .. }) {
            return ParsedInbound::BadVersion;
        }

        // Destination must be this peer.
        if env.dst != my_peer {
            return ParsedInbound::Misrouted;
        }
        // Room must be one this client runs.
        if !known_rooms.iter().any(|r| r == &env.room) {
            return ParsedInbound::Misrouted;
        }

        match payload {
            SymWirePayload::KeyAnnounce { ka, malformed } => {
                if env.class != FrameClass::Rel {
                    return ParsedInbound::BadVersion;
                }
                if malformed {
                    return ParsedInbound::BadFrameSig;
                }
                ParsedInbound::KeyAnnounce(ka)
            }
            SymWirePayload::Introduction {
                ka,
                ask,
                proof,
                sig,
                malformed,
            } => {
                if env.class != FrameClass::Rel {
                    return ParsedInbound::BadVersion;
                }
                if malformed {
                    return ParsedInbound::BadFrameSig;
                }
                ParsedInbound::Introduction { ka, ask, proof, sig }
            }
            SymWirePayload::Sealed {
                sealed_epoch,
                orig_v,
                orig_room,
                orig_src,
                orig_dst,
                orig_class,
                kind,
                inner_body,
                frame_sig,
                corrupted,
                sig_ok_override,
                ..
            } => {
                // Check epoch, AAD binding, and integrity.
                let epoch_ok = sealed_epoch == my_enc_epoch || mutant_code == CRYPTO_MUTANT_ACCEPT_OLD_KEY;
                let room_ok = orig_room == env.room || mutant_code == CRYPTO_MUTANT_ACCEPT_BAD_AAD_ROOM;
                let aad_ok =
                    orig_v == env.v && room_ok && orig_src == env.src && orig_dst == env.dst && orig_class == env.class;
                if corrupted || !epoch_ok || !aad_ok {
                    return ParsedInbound::Undecryptable;
                }
                // Check frame class match and inner signature.
                let Some(exp_cls) = expected_class(&kind) else {
                    return ParsedInbound::BadFrameSig;
                };
                if exp_cls != env.class {
                    return ParsedInbound::BadFrameSig;
                }
                if sig_ok_override == Some(false) {
                    return ParsedInbound::BadFrameSig;
                }
                if sig_ok_override != Some(true) {
                    let body_bytes = inner_body.to_bytes();
                    let aad = sym_aad(orig_v, &orig_room, &orig_src, &orig_dst, orig_class);
                    let expected_sig = sym_frame_sig(&env.src, &kind, &body_bytes, &aad);
                    if hex_encode(&frame_sig) != expected_sig {
                        return ParsedInbound::BadFrameSig;
                    }
                }
                ParsedInbound::Opened { body: inner_body }
            }
            SymWirePayload::BadForm { .. } => ParsedInbound::BadVersion,
        }
    }

    pub fn draw_att_key(peer: &str, seq: u64, _rand_bytes: [u8; 32]) -> String {
        sym_ak(peer, seq)
    }

    pub fn seal_att_chunk(
        ak: &str,
        room: &str,
        i: u64,
        n_chunks: u64,
        plaintext: &[u8],
        bad_key: bool,
    ) -> Result<Vec<u8>, &'static str> {
        let use_ak = if bad_key {
            format!("{ak}-wrong-key")
        } else {
            ak.to_string()
        };
        Ok(sym_stored_chunk(&use_ak, room, i, n_chunks, plaintext))
    }

    pub fn open_att_chunk(ak: &str, room: &str, i: u64, n_chunks: u64, stored: &[u8]) -> Result<Vec<u8>, &'static str> {
        sym_open_chunk(ak, room, i, n_chunks, stored).ok_or("att tag mismatch")
    }
}

pub use imp::*;
