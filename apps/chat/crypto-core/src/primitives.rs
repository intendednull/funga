//! Standard cryptographic primitives used by the encrypted chat.
//!
//! Uses published primitives only, with no ambient RNG (`getrandom`) and no WASI imports:
//! - RFC 9180 HPKE Base (`DHKEM(X25519, HKDF-SHA256)` + `HKDF-SHA256` + `ChaCha20Poly1305`) via `hpke`
//! - RFC 8032 Ed25519 (`verify_strict`) via `ed25519-dalek`
//! - RFC 7748 X25519 via `x25519-dalek` / `hpke`
//! - RFC 8439 ChaCha20-Poly1305 via `chacha20poly1305`
//! - BLAKE3 via `blake3`
//!
//! All randomness enters explicitly via caller-provided 32-byte buffers obtained from Stroma's
//! granted `core/RandomBytes@1` service.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use hpke::aead::ChaCha20Poly1305 as HpkeChaCha;
use hpke::kdf::HkdfSha256;
use hpke::kem::X25519HkdfSha256;
use hpke::{Deserializable, Kem as KemTrait, OpModeR, OpModeS, Serializable};
use rand_core::{Infallible, TryCryptoRng, TryRng};
use zeroize::Zeroize;

pub const DOM_FRAME: &[u8] = b"chat/frame/v1";
pub const DOM_EVENT: &[u8] = b"chat/event/v1";
pub const DOM_KEYANN: &[u8] = b"chat/keyann/v1";
pub const DOM_INTRO: &[u8] = b"chat/intro/v1";
pub const DOM_ATT: &[u8] = b"chat/att/v1";

pub const BODY_HASH_PREFIX: u8 = 0x03;
pub const ROOM_ID_PREFIX: u8 = 0x04;

pub const AEAD_TAG_LEN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CryptoErr {
    InvalidKey,
    HpkeEncapFailed,
    HpkeSealFailed,
    HpkeOpenFailed,
    AeadSealFailed,
    AeadOpenFailed,
    BadSignature,
    InsufficientRandomness,
}

impl core::fmt::Display for CryptoErr {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidKey => write!(f, "invalid cryptographic key encoding"),
            Self::HpkeEncapFailed => write!(f, "HPKE encapsulation failed"),
            Self::HpkeSealFailed => write!(f, "HPKE seal failed"),
            Self::HpkeOpenFailed => write!(f, "HPKE open failed"),
            Self::AeadSealFailed => write!(f, "AEAD seal failed"),
            Self::AeadOpenFailed => write!(f, "AEAD open failed"),
            Self::BadSignature => write!(f, "signature verification failed"),
            Self::InsufficientRandomness => write!(f, "granted randomness buffer exhausted"),
        }
    }
}

/// Deterministic adapter feeding a single 32-byte granted random seed from Stroma into
/// `hpke::single_shot_seal_with_rng` (`X25519HkdfSha256` consumes exactly 32 bytes for
/// `DeriveKeyPair(ikmE)`). Zero ambient RNG and zero panics.
struct GrantedFixedRng {
    seed: [u8; 32],
    pos: usize,
    exhausted: bool,
}

impl GrantedFixedRng {
    fn new(seed: [u8; 32]) -> Self {
        Self {
            seed,
            pos: 0,
            exhausted: false,
        }
    }
}

impl Drop for GrantedFixedRng {
    fn drop(&mut self) {
        self.seed.zeroize();
    }
}

impl TryRng for GrantedFixedRng {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
        let mut buf = [0u8; 4];
        let _ = self.try_fill_bytes(&mut buf);
        Ok(u32::from_le_bytes(buf))
    }

    fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
        let mut buf = [0u8; 8];
        let _ = self.try_fill_bytes(&mut buf);
        Ok(u64::from_le_bytes(buf))
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Self::Error> {
        for out in dst.iter_mut() {
            if let Some(&b) = self.seed.get(self.pos) {
                *out = b;
                self.pos = self.pos.saturating_add(1);
            } else {
                *out = 0;
                self.exhausted = true;
            }
        }
        Ok(())
    }
}

impl TryCryptoRng for GrantedFixedRng {}

// Ed25519 (RFC 8032)

/// Derive an Ed25519 `(secret_seed, public_key)` pair from 32 granted random bytes.
pub fn ed25519_keypair_from_seed(seed: [u8; 32]) -> ([u8; 32], [u8; 32]) {
    let sk = SigningKey::from_bytes(&seed);
    let pk = sk.verifying_key().to_bytes();
    (seed, pk)
}

/// Sign `msg` under RFC 8032 PureEdDSA (Ed25519).
pub fn ed25519_sign(sk_seed: &[u8; 32], msg: &[u8]) -> [u8; 64] {
    let sk = SigningKey::from_bytes(sk_seed);
    sk.sign(msg).to_bytes()
}

/// Strict RFC 8032 Ed25519 verification: rejects non-reduced `S` and non-reduced or small-order
/// public keys via `ed25519-dalek`'s `verify_strict`.
pub fn ed25519_verify_strict(pk_bytes: &[u8; 32], msg: &[u8], sig_bytes: &[u8; 64]) -> bool {
    let Ok(vk) = VerifyingKey::from_bytes(pk_bytes) else {
        return false;
    };
    let sig = Signature::from_bytes(sig_bytes);
    vk.verify_strict(msg, &sig).is_ok()
}

// X25519 / HPKE (RFC 9180)

/// Derive an RFC 9180 `DHKEM(X25519, HKDF-SHA256)` `(sk_bytes, pk_bytes)` keypair from 32 granted
/// random bytes via `X25519HkdfSha256::derive_keypair`.
pub fn hpke_derive_keypair(ikm: &[u8; 32]) -> ([u8; 32], [u8; 32]) {
    let (sk, pk) = X25519HkdfSha256::derive_keypair(ikm);
    let mut sk_out = [0u8; 32];
    let mut pk_out = [0u8; 32];
    sk_out.copy_from_slice(&sk.to_bytes());
    pk_out.copy_from_slice(&pk.to_bytes());
    (sk_out, pk_out)
}

/// Derive the X25519 public key from a raw 32-byte X25519 private key.
pub fn hpke_sk_to_pk(sk_bytes: &[u8; 32]) -> Result<[u8; 32], CryptoErr> {
    let sk = <X25519HkdfSha256 as KemTrait>::PrivateKey::from_bytes(sk_bytes).map_err(|_| CryptoErr::InvalidKey)?;
    let pk = X25519HkdfSha256::sk_to_pk(&sk);
    let mut pk_out = [0u8; 32];
    pk_out.copy_from_slice(&pk.to_bytes());
    Ok(pk_out)
}

/// RFC 9180 single-shot HPKE Base seal:
/// `KEM = DHKEM(X25519, HKDF-SHA256)`, `KDF = HKDF-SHA256`, `AEAD = ChaCha20Poly1305`.
/// Ephemeral keypair is derived strictly from the caller-supplied 32-byte granted randomness `ephem_ikm`.
pub fn hpke_seal_base(
    pk_recip_bytes: &[u8; 32],
    info: &[u8],
    aad: &[u8],
    plaintext: &[u8],
    ephem_ikm: [u8; 32],
) -> Result<([u8; 32], Vec<u8>), CryptoErr> {
    let pk_recip =
        <X25519HkdfSha256 as KemTrait>::PublicKey::from_bytes(pk_recip_bytes).map_err(|_| CryptoErr::InvalidKey)?;
    let mut rng = GrantedFixedRng::new(ephem_ikm);
    let (enc, ct) = hpke::single_shot_seal_with_rng::<HpkeChaCha, HkdfSha256, X25519HkdfSha256>(
        &OpModeS::Base,
        &pk_recip,
        info,
        plaintext,
        aad,
        &mut rng,
    )
    .map_err(|_| CryptoErr::HpkeSealFailed)?;
    if rng.exhausted {
        return Err(CryptoErr::InsufficientRandomness);
    }
    let mut enc_out = [0u8; 32];
    enc_out.copy_from_slice(&enc.to_bytes());
    Ok((enc_out, ct))
}

/// RFC 9180 single-shot HPKE Base open.
pub fn hpke_open_base(
    sk_recip_bytes: &[u8; 32],
    enc_bytes: &[u8; 32],
    info: &[u8],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, CryptoErr> {
    let sk_recip =
        <X25519HkdfSha256 as KemTrait>::PrivateKey::from_bytes(sk_recip_bytes).map_err(|_| CryptoErr::InvalidKey)?;
    let enc =
        <X25519HkdfSha256 as KemTrait>::EncappedKey::from_bytes(enc_bytes).map_err(|_| CryptoErr::HpkeOpenFailed)?;
    hpke::single_shot_open::<HpkeChaCha, HkdfSha256, X25519HkdfSha256>(
        &OpModeR::Base,
        &sk_recip,
        &enc,
        info,
        ciphertext,
        aad,
    )
    .map_err(|_| CryptoErr::HpkeOpenFailed)
}

// ChaCha20-Poly1305 (RFC 8439)

/// RFC 8439 ChaCha20-Poly1305 AEAD seal (returns `ciphertext || 16-byte tag`).
pub fn aead_seal(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoErr> {
    let cipher = ChaCha20Poly1305::new(&Key::from(*key));
    cipher
        .encrypt(&Nonce::from(*nonce), Payload { msg: plaintext, aad })
        .map_err(|_| CryptoErr::AeadSealFailed)
}

/// RFC 8439 ChaCha20-Poly1305 AEAD open (input is `ciphertext || 16-byte tag`).
pub fn aead_open(key: &[u8; 32], nonce: &[u8; 12], aad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoErr> {
    if ciphertext.len() < AEAD_TAG_LEN {
        return Err(CryptoErr::AeadOpenFailed);
    }
    let cipher = ChaCha20Poly1305::new(&Key::from(*key));
    cipher
        .decrypt(&Nonce::from(*nonce), Payload { msg: ciphertext, aad })
        .map_err(|_| CryptoErr::AeadOpenFailed)
}

/// Attachment chunk nonce: `0x00000000 || u64be(i)`.
pub fn att_chunk_nonce(i: u64) -> [u8; 12] {
    let mut n = [0u8; 12];
    let ib = i.to_be_bytes();
    if let Some(tail) = n.get_mut(4..12) {
        tail.copy_from_slice(&ib);
    }
    n
}

/// Attachment chunk AAD: `"chat/att/v1" || room(32) || u64be(i) || u64be(n_chunks)`.
pub fn att_chunk_aad(room: &[u8; 32], i: u64, n_chunks: u64) -> [u8; 59] {
    let mut aad = [0u8; 59];
    if let Some(s) = aad.get_mut(0..11) {
        s.copy_from_slice(DOM_ATT);
    }
    if let Some(s) = aad.get_mut(11..43) {
        s.copy_from_slice(room);
    }
    if let Some(s) = aad.get_mut(43..51) {
        s.copy_from_slice(&i.to_be_bytes());
    }
    if let Some(s) = aad.get_mut(51..59) {
        s.copy_from_slice(&n_chunks.to_be_bytes());
    }
    aad
}

/// Seal attachment plaintext chunk `i` under `ak`.
pub fn att_seal_chunk(
    ak: &[u8; 32],
    room: &[u8; 32],
    i: u64,
    n_chunks: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoErr> {
    let nonce = att_chunk_nonce(i);
    let aad = att_chunk_aad(room, i, n_chunks);
    aead_seal(ak, &nonce, &aad, plaintext)
}

/// Open stored attachment chunk `i` under `ak`.
pub fn att_open_chunk(
    ak: &[u8; 32],
    room: &[u8; 32],
    i: u64,
    n_chunks: u64,
    stored_bytes: &[u8],
) -> Result<Vec<u8>, CryptoErr> {
    if stored_bytes.len() < AEAD_TAG_LEN.saturating_add(1) {
        return Err(CryptoErr::AeadOpenFailed);
    }
    let nonce = att_chunk_nonce(i);
    let aad = att_chunk_aad(room, i, n_chunks);
    aead_open(ak, &nonce, &aad, stored_bytes)
}

// BLAKE3

pub fn blake3_hash(data: &[u8]) -> [u8; 32] {
    *blake3::hash(data).as_bytes()
}

/// Body hash: `bh = BLAKE3(0x03 || cbor(body))`.
pub fn body_hash_cbor(body_cbor: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(&[BODY_HASH_PREFIX]);
    h.update(body_cbor);
    *h.finalize().as_bytes()
}

/// Room identifier: `RoomId = BLAKE3(0x04 || cbor([room_nonce, founders]))`.
pub fn room_id_from_creation_cbor(creation_cbor: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(&[ROOM_ID_PREFIX]);
    h.update(creation_cbor);
    *h.finalize().as_bytes()
}

// Hex utilities (no panics)

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        if let Some(&hi) = HEX.get((b >> 4) as usize) {
            out.push(char::from(hi));
        }
        if let Some(&lo) = HEX.get((b & 0x0f) as usize) {
            out.push(char::from(lo));
        }
    }
    out
}

fn hex_nib(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn hex_decode(s: &str) -> Result<Vec<u8>, &'static str> {
    let b = s.as_bytes();
    if !b.len().is_multiple_of(2) {
        return Err("odd hex length");
    }
    let mut out = Vec::with_capacity(b.len() / 2);
    let mut i = 0usize;
    while i < b.len() {
        let hi = b.get(i).copied().and_then(hex_nib).ok_or("invalid hex")?;
        let lo = b
            .get(i.saturating_add(1))
            .copied()
            .and_then(hex_nib)
            .ok_or("invalid hex")?;
        out.push((hi << 4) | lo);
        i = i.saturating_add(2);
    }
    Ok(out)
}

pub fn hex_decode_32(s: &str) -> Result<[u8; 32], &'static str> {
    let v = hex_decode(s)?;
    if v.len() != 32 {
        return Err("expected 32 bytes (64 hex chars)");
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&v);
    Ok(out)
}

pub fn hex_decode_64(s: &str) -> Result<[u8; 64], &'static str> {
    let v = hex_decode(s)?;
    if v.len() != 64 {
        return Err("expected 64 bytes (128 hex chars)");
    }
    let mut out = [0u8; 64];
    out.copy_from_slice(&v);
    Ok(out)
}
