//! Test-only readable stand-in for the cryptographic suite.
//!
//! Compiled only under `#[cfg(feature = "symbolic-wire")]`, never into production modules or clients.

use crate::primitives::{blake3_hash, hex_encode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymKeyAnnounce {
    pub owner: String,
    pub epoch: u64,
    pub enc: String,
    pub sig: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymAttDesc {
    pub root: String,
    pub size: u64,
    pub n_chunks: u64,
    pub chunk_size: u64,
    pub name: String,
    pub mime: String,
    pub key_ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymEventHdr {
    pub kind: String,
    pub sender: String,
    pub seq: u64,
    pub lam: u64,
    pub reply: Option<(String, u64)>,
    pub tgt: Option<String>,
    pub mem_gen: u64,
    pub has_att: bool,
    pub imn: u64,
    pub pl: u64,
    pub pn: u64,
    pub card: Option<SymKeyAnnounce>,
    pub ka: Option<SymKeyAnnounce>,
}

fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_ka_json(out: &mut String, ka: &SymKeyAnnounce) {
    out.push('[');
    push_json_str(out, &ka.owner);
    out.push(',');
    out.push_str(&ka.epoch.to_string());
    out.push(',');
    push_json_str(out, &ka.enc);
    out.push(',');
    push_json_str(out, &ka.sig);
    out.push(']');
}

/// Compact UTF-8 JSON array `[kind,sender,seq,lam,reply,tgt,gen,has_att,imn,pl,pn,card,ka]`.
pub fn sym_hdr_canon(h: &SymEventHdr) -> String {
    let mut out = String::new();
    out.push('[');
    push_json_str(&mut out, &h.kind);
    out.push(',');
    push_json_str(&mut out, &h.sender);
    out.push(',');
    out.push_str(&h.seq.to_string());
    out.push(',');
    out.push_str(&h.lam.to_string());
    out.push(',');
    match &h.reply {
        Some((s, q)) => {
            out.push('[');
            push_json_str(&mut out, s);
            out.push(',');
            out.push_str(&q.to_string());
            out.push(']');
        }
        None => out.push_str("null"),
    }
    out.push(',');
    match &h.tgt {
        Some(t) => push_json_str(&mut out, t),
        None => out.push_str("null"),
    }
    out.push(',');
    out.push_str(&h.mem_gen.to_string());
    out.push(',');
    out.push_str(if h.has_att { "true" } else { "false" });
    out.push(',');
    out.push_str(&h.imn.to_string());
    out.push(',');
    out.push_str(&h.pl.to_string());
    out.push(',');
    out.push_str(&h.pn.to_string());
    out.push(',');
    match &h.card {
        Some(c) => push_ka_json(&mut out, c),
        None => out.push_str("null"),
    }
    out.push(',');
    match &h.ka {
        Some(k) => push_ka_json(&mut out, k),
        None => out.push_str("null"),
    }
    out.push(']');
    out
}

/// Compact UTF-8 JSON array `[salt,text,descriptor]`.
pub fn sym_body_canon(salt: Option<&str>, text: &str, desc: Option<&SymAttDesc>) -> String {
    let mut out = String::new();
    out.push('[');
    match salt {
        Some(s) => push_json_str(&mut out, s),
        None => out.push_str("null"),
    }
    out.push(',');
    push_json_str(&mut out, text);
    out.push(',');
    match desc {
        Some(d) => {
            out.push('[');
            push_json_str(&mut out, &d.root);
            out.push(',');
            out.push_str(&d.size.to_string());
            out.push(',');
            out.push_str(&d.n_chunks.to_string());
            out.push(',');
            out.push_str(&d.chunk_size.to_string());
            out.push(',');
            push_json_str(&mut out, &d.name);
            out.push(',');
            push_json_str(&mut out, &d.mime);
            out.push(',');
            push_json_str(&mut out, &d.key_ref);
            out.push(']');
        }
        None => out.push_str("null"),
    }
    out.push(']');
    out
}

pub fn sym_enc(peer: &str, epoch: u64) -> String {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/enc/v1");
    buf.extend_from_slice(peer.as_bytes());
    buf.extend_from_slice(&epoch.to_be_bytes());
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_sig(peer: &str, dom: &str, msg: &[u8]) -> String {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/sig/v1");
    buf.extend_from_slice(peer.as_bytes());
    buf.extend_from_slice(dom.as_bytes());
    buf.extend_from_slice(msg);
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_ka_sig(owner: &str, epoch: u64, enc: &str) -> String {
    let mut msg = Vec::new();
    msg.extend_from_slice(owner.as_bytes());
    msg.extend_from_slice(&epoch.to_be_bytes());
    msg.extend_from_slice(enc.as_bytes());
    sym_sig(owner, "chat/keyann/v1", &msg)
}

pub fn sym_make_ka(owner: &str, epoch: u64) -> SymKeyAnnounce {
    let enc = sym_enc(owner, epoch);
    let sig = sym_ka_sig(owner, epoch, &enc);
    SymKeyAnnounce {
        owner: owner.to_string(),
        epoch,
        enc,
        sig,
    }
}

pub fn sym_verify_ka(ka: &SymKeyAnnounce) -> bool {
    sym_ka_sig(&ka.owner, ka.epoch, &ka.enc) == ka.sig
}

pub fn sym_intro_sig(owner: &str, epoch: u64, enc: &str, ask: bool) -> String {
    let mut msg = Vec::new();
    msg.extend_from_slice(owner.as_bytes());
    msg.extend_from_slice(&epoch.to_be_bytes());
    msg.extend_from_slice(enc.as_bytes());
    msg.push(u8::from(ask));
    sym_sig(owner, "chat/intro/v1", &msg)
}

pub fn sym_frame_sig(src: &str, kind: &str, body: &[u8], aad: &[u8]) -> String {
    let mut msg = Vec::new();
    msg.extend_from_slice(aad);
    msg.extend_from_slice(kind.as_bytes());
    msg.extend_from_slice(body);
    sym_sig(src, "chat/frame/v1", &msg)
}

pub fn sym_salt(room: &str, sender: &str, seq: u64) -> String {
    let mut j = String::new();
    j.push('[');
    push_json_str(&mut j, room);
    j.push(',');
    push_json_str(&mut j, sender);
    j.push(',');
    j.push_str(&seq.to_string());
    j.push(']');
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/salt/v1");
    buf.extend_from_slice(j.as_bytes());
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_bh(body_canon: &str) -> String {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/bh/v1");
    buf.extend_from_slice(body_canon.as_bytes());
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_empty_bh() -> String {
    sym_bh(&sym_body_canon(None, "", None))
}

pub fn sym_event_sig(room: &str, hdr: &SymEventHdr, bh: &str) -> String {
    let hc = sym_hdr_canon(hdr);
    let mut msg = Vec::new();
    msg.extend_from_slice(room.as_bytes());
    msg.extend_from_slice(hc.as_bytes());
    msg.extend_from_slice(bh.as_bytes());
    sym_sig(&hdr.sender, "chat/event/v1", &msg)
}

pub fn sym_hpke_enc(src: &str, dst: &str, epoch: u64, ctr: u64) -> String {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/hpke/v1");
    buf.extend_from_slice(src.as_bytes());
    buf.extend_from_slice(dst.as_bytes());
    buf.extend_from_slice(&epoch.to_be_bytes());
    buf.extend_from_slice(&ctr.to_be_bytes());
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_seal(src: &str, dst: &str, epoch: u64, ctr: u64, plain: &[u8]) -> (String, String) {
    let enc = sym_hpke_enc(src, dst, epoch, ctr);
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/seal/v1");
    buf.extend_from_slice(enc.as_bytes());
    buf.extend_from_slice(plain);
    let ct = hex_encode(&blake3_hash(&buf));
    (enc, ct)
}

pub fn sym_ak(peer: &str, seq: u64) -> String {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/ak/v1");
    buf.extend_from_slice(peer.as_bytes());
    buf.extend_from_slice(&seq.to_be_bytes());
    hex_encode(&blake3_hash(&buf))
}

pub fn sym_chunk_tag(ak: &str, room: &str, i: u64, n: u64) -> [u8; 16] {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/att/tag/v1");
    buf.extend_from_slice(ak.as_bytes());
    buf.extend_from_slice(room.as_bytes());
    buf.extend_from_slice(&i.to_be_bytes());
    buf.extend_from_slice(&n.to_be_bytes());
    let h = blake3_hash(&buf);
    let mut tag = [0u8; 16];
    if let Some(first) = h.get(0..16) {
        tag.copy_from_slice(first);
    }
    tag
}

pub fn sym_chunk_ks(ak: &str, room: &str, i: u64, n: u64) -> [u8; 32] {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"chat/att/ks/v1");
    buf.extend_from_slice(ak.as_bytes());
    buf.extend_from_slice(room.as_bytes());
    buf.extend_from_slice(&i.to_be_bytes());
    buf.extend_from_slice(&n.to_be_bytes());
    blake3_hash(&buf)
}

pub fn sym_stored_chunk(ak: &str, room: &str, i: u64, n: u64, plain: &[u8]) -> Vec<u8> {
    let tag = sym_chunk_tag(ak, room, i, n);
    let ks = sym_chunk_ks(ak, room, i, n);
    let mut out = Vec::with_capacity(16usize.saturating_add(plain.len()));
    out.extend_from_slice(&tag);
    for (idx, &b) in plain.iter().enumerate() {
        let kb = ks.get(idx % 32).copied().unwrap_or(0);
        out.push(b ^ kb);
    }
    out
}

pub fn sym_open_chunk(ak: &str, room: &str, i: u64, n: u64, stored: &[u8]) -> Option<Vec<u8>> {
    if stored.len() < 17 {
        return None;
    }
    let expected_tag = sym_chunk_tag(ak, room, i, n);
    let got_tag = stored.get(0..16)?;
    if got_tag != expected_tag.as_slice() {
        return None;
    }
    let ct = stored.get(16..)?;
    let ks = sym_chunk_ks(ak, room, i, n);
    let mut out = Vec::with_capacity(ct.len());
    for (idx, &b) in ct.iter().enumerate() {
        let kb = ks.get(idx % 32).copied().unwrap_or(0);
        out.push(b ^ kb);
    }
    Some(out)
}
