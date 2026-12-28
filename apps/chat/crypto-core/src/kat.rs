//! Standard known-answer tests runnable natively and inside `chat_crypto.wasm`:
//! - RFC 9180 Appendix A.2.1: HPKE Base (`DHKEM(X25519, HKDF-SHA256)`, `HKDF-SHA256`, `ChaCha20Poly1305`)
//! - RFC 8032 §7.1: Ed25519 Test Vectors 1, 2, 3 and strict-verification negative vectors
//!   (tampered message, non-reduced `S >= L`, small-order public key)
//! - RFC 8439 §2.8.2: ChaCha20-Poly1305 AEAD ("Sunscreen" vector) and tamper rejection
//! - BLAKE3 official `test_vectors.json` (`input_len` = 0, 1, 1024, 1025, 2048)
//! - RFC 8949 §4.2.1: deterministic CBOR round-trips and rejection of non-minimal or disallowed encodings

use crate::cbor::{CborVal, decode_cbor, encode_cbor};
use crate::primitives::{
    aead_open, aead_seal, blake3_hash, ed25519_keypair_from_seed, ed25519_sign, ed25519_verify_strict, hex_decode,
    hex_decode_32, hex_decode_64, hex_encode, hpke_derive_keypair, hpke_open_base, hpke_seal_base,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KatCheck {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KatReport {
    pub all_passed: bool,
    pub checks: Vec<KatCheck>,
}

fn check(name: &str, res: Result<(), String>) -> KatCheck {
    match res {
        Ok(()) => KatCheck {
            name: name.to_string(),
            passed: true,
            detail: "ok".to_string(),
        },
        Err(detail) => KatCheck {
            name: name.to_string(),
            passed: false,
            detail,
        },
    }
}

fn kat_rfc9180_hpke_base() -> Result<(), String> {
    // RFC 9180 Appendix A.2.1:
    // mode = 0 (Base), kem_id = 0x0020 (DHKEM(X25519, HKDF-SHA256)),
    // kdf_id = 0x0001 (HKDF-SHA256), aead_id = 0x0003 (ChaCha20Poly1305)
    let ikm_e =
        hex_decode_32("909a9b35d3dc4713a5e72a4da274b55d3d3821a37e5d099e74a647db583a904b").map_err(|e| e.to_string())?;
    let expected_pk_e =
        hex_decode_32("1afa08d3dec047a643885163f1180476fa7ddb54c6a8029ea33f95796bf2ac4a").map_err(|e| e.to_string())?;
    let expected_sk_e =
        hex_decode_32("f4ec9b33b792c372c1d2c2063507b684ef925b8c75a42dbcbf57d63ccd381600").map_err(|e| e.to_string())?;

    let ikm_r =
        hex_decode_32("1ac01f181fdf9f352797655161c58b75c656a6cc2716dcb66372da835542e1df").map_err(|e| e.to_string())?;
    let expected_pk_r =
        hex_decode_32("4310ee97d88cc1f088a5576c77ab0cf5c3ac797f3d95139c6c84b5429c59662a").map_err(|e| e.to_string())?;
    let expected_sk_r =
        hex_decode_32("8057991eef8f1f1af18f4a9491d16a1ce333f695d4db8e38da75975c4478e0fb").map_err(|e| e.to_string())?;

    let info = hex_decode("4f6465206f6e2061204772656369616e2055726e").map_err(|e| e.to_string())?;
    let pt = hex_decode("4265617574792069732074727574682c20747275746820626561757479").map_err(|e| e.to_string())?;
    let aad = hex_decode("436f756e742d30").map_err(|e| e.to_string())?;
    let expected_ct =
        hex_decode("1c5250d8034ec2b784ba2cfd69dbdb8af406cfe3ff938e131f0def8c8b60b4db21993c62ce81883d2dd1b51a28")
            .map_err(|e| e.to_string())?;

    let (sk_e, pk_e) = hpke_derive_keypair(&ikm_e);
    if pk_e != expected_pk_e {
        return Err("DeriveKeyPair(ikmE) pk mismatch".to_string());
    }
    let pk_e_from_raw = crate::primitives::hpke_sk_to_pk(&expected_sk_e).map_err(|e| e.to_string())?;
    if pk_e_from_raw != expected_pk_e {
        return Err("skEm -> pkEm mismatch".to_string());
    }
    let _ = sk_e;

    let (sk_r, pk_r) = hpke_derive_keypair(&ikm_r);
    if pk_r != expected_pk_r {
        return Err("DeriveKeyPair(ikmR) pk mismatch".to_string());
    }
    let pk_r_from_raw = crate::primitives::hpke_sk_to_pk(&expected_sk_r).map_err(|e| e.to_string())?;
    if pk_r_from_raw != expected_pk_r {
        return Err("skRm -> pkRm mismatch".to_string());
    }

    let (enc, ct) = hpke_seal_base(&pk_r, &info, &aad, &pt, ikm_e).map_err(|e| e.to_string())?;
    if enc != expected_pk_e {
        return Err(format!(
            "enc mismatch: got {} expected {}",
            hex_encode(&enc),
            hex_encode(&expected_pk_e)
        ));
    }
    if ct != expected_ct {
        return Err(format!(
            "ct mismatch: got {} expected {}",
            hex_encode(&ct),
            hex_encode(&expected_ct)
        ));
    }

    let opened = hpke_open_base(&sk_r, &enc, &info, &aad, &ct).map_err(|e| e.to_string())?;
    if opened != pt {
        return Err("HPKE open (derived sk_r) plaintext mismatch".to_string());
    }
    let opened_raw = hpke_open_base(&expected_sk_r, &enc, &info, &aad, &ct).map_err(|e| e.to_string())?;
    if opened_raw != pt {
        return Err("HPKE open (raw RFC skRm) plaintext mismatch".to_string());
    }

    // Negative check: mutated AAD must fail
    let mut bad_aad = aad.clone();
    if let Some(b) = bad_aad.first_mut() {
        *b ^= 0x01;
    }
    if hpke_open_base(&sk_r, &enc, &info, &bad_aad, &ct).is_ok() {
        return Err("HPKE open accepted mutated AAD".to_string());
    }

    // Negative check: mutated ciphertext must fail
    let mut bad_ct = ct.clone();
    if let Some(b) = bad_ct.first_mut() {
        *b ^= 0x80;
    }
    if hpke_open_base(&sk_r, &enc, &info, &aad, &bad_ct).is_ok() {
        return Err("HPKE open accepted mutated ciphertext".to_string());
    }

    Ok(())
}

fn kat_rfc8032_ed25519() -> Result<(), String> {
    let cases: [(&str, &str, &str, &str, &str); 3] = [
        (
            "TEST 1 (empty)",
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
            "",
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
        ),
        (
            "TEST 2 (1B)",
            "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb",
            "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c",
            "72",
            "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
        ),
        (
            "TEST 3 (2B)",
            "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
            "fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025",
            "af82",
            "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a",
        ),
    ];

    for (label, seed_hex, pk_hex, msg_hex, sig_hex) in cases {
        let seed = hex_decode_32(seed_hex).map_err(|e| e.to_string())?;
        let expected_pk = hex_decode_32(pk_hex).map_err(|e| e.to_string())?;
        let msg = hex_decode(msg_hex).map_err(|e| e.to_string())?;
        let expected_sig = hex_decode_64(sig_hex).map_err(|e| e.to_string())?;

        let (sk, pk) = ed25519_keypair_from_seed(seed);
        if pk != expected_pk {
            return Err(format!("{label}: public key mismatch"));
        }
        let sig = ed25519_sign(&sk, &msg);
        if sig != expected_sig {
            return Err(format!("{label}: signature mismatch"));
        }
        if !ed25519_verify_strict(&pk, &msg, &sig) {
            return Err(format!("{label}: verify_strict rejected valid signature"));
        }
        // Negative: altered message must fail
        let mut altered = msg.clone();
        altered.push(0x00);
        if ed25519_verify_strict(&pk, &altered, &sig) {
            return Err(format!("{label}: verify_strict accepted altered message"));
        }
    }

    // Strict verification negative vectors:
    // 1. Small-order public key (identity point: y = 1, x = 0) with R = identity, S = 0
    let mut small_order_pk = [0u8; 32];
    if let Some(first) = small_order_pk.first_mut() {
        *first = 0x01;
    }
    let mut small_order_sig = [0u8; 64];
    if let Some(first) = small_order_sig.first_mut() {
        *first = 0x01;
    }
    if ed25519_verify_strict(&small_order_pk, b"anything", &small_order_sig) {
        return Err("verify_strict accepted small-order public key".to_string());
    }

    // 2. Non-canonical S (S + L where L is the Ed25519 group order) on TEST 1
    let pk1 =
        hex_decode_32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").map_err(|e| e.to_string())?;
    let mut malleated = hex_decode_64(
        "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
    )
    .map_err(|e| e.to_string())?;
    // L = 2^252 + 27742317777372353535851937790883648493 in little-endian
    const L_LE: [u8; 32] = [
        0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
    ];
    let mut carry: u16 = 0;
    for i in 0..32 {
        let s_idx = 32usize.saturating_add(i);
        let a = u16::from(malleated.get(s_idx).copied().unwrap_or(0));
        let b = u16::from(L_LE.get(i).copied().unwrap_or(0));
        let sum = a.saturating_add(b).saturating_add(carry);
        if let Some(slot) = malleated.get_mut(s_idx) {
            *slot = (sum & 0xff) as u8;
        }
        carry = sum >> 8;
    }
    if ed25519_verify_strict(&pk1, b"", &malleated) {
        return Err("verify_strict accepted non-canonical S >= L".to_string());
    }

    Ok(())
}

fn kat_rfc8439_chacha20_poly1305() -> Result<(), String> {
    // RFC 8439 §2.8.2 "Sunscreen" AEAD test vector
    let key: [u8; 32] = [
        0x80, 0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89, 0x8a, 0x8b, 0x8c, 0x8d, 0x8e, 0x8f, 0x90, 0x91,
        0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b, 0x9c, 0x9d, 0x9e, 0x9f,
    ];
    let nonce: [u8; 12] = [0x07, 0x00, 0x00, 0x00, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47];
    let aad: [u8; 12] = [0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7];
    let pt = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
    let expected_ct_and_tag: &[u8] = &[
        0xd3, 0x1a, 0x8d, 0x34, 0x64, 0x8e, 0x60, 0xdb, 0x7b, 0x86, 0xaf, 0xbc, 0x53, 0xef, 0x7e, 0xc2, 0xa4, 0xad,
        0xed, 0x51, 0x29, 0x6e, 0x08, 0xfe, 0xa9, 0xe2, 0xb5, 0xa7, 0x36, 0xee, 0x62, 0xd6, 0x3d, 0xbe, 0xa4, 0x5e,
        0x8c, 0xa9, 0x67, 0x12, 0x82, 0xfa, 0xfb, 0x69, 0xda, 0x92, 0x72, 0x8b, 0x1a, 0x71, 0xde, 0x0a, 0x9e, 0x06,
        0x0b, 0x29, 0x05, 0xd6, 0xa5, 0xb6, 0x7e, 0xcd, 0x3b, 0x36, 0x92, 0xdd, 0xbd, 0x7f, 0x2d, 0x77, 0x8b, 0x8c,
        0x98, 0x03, 0xae, 0xe3, 0x28, 0x09, 0x1b, 0x58, 0xfa, 0xb3, 0x24, 0xe4, 0xfa, 0xd6, 0x75, 0x94, 0x55, 0x85,
        0x80, 0x8b, 0x48, 0x31, 0xd7, 0xbc, 0x3f, 0xf4, 0xde, 0xf0, 0x8e, 0x4b, 0x7a, 0x9d, 0xe5, 0x76, 0xd2, 0x65,
        0x86, 0xce, 0xc6, 0x4b, 0x61, 0x16, // 16-byte tag:
        0x1a, 0xe1, 0x0b, 0x59, 0x4f, 0x09, 0xe2, 0x6a, 0x7e, 0x90, 0x2e, 0xcb, 0xd0, 0x60, 0x06, 0x91,
    ];

    let sealed = aead_seal(&key, &nonce, &aad, pt).map_err(|e| e.to_string())?;
    if sealed.as_slice() != expected_ct_and_tag {
        return Err("RFC 8439 ciphertext/tag mismatch".to_string());
    }
    let opened = aead_open(&key, &nonce, &aad, &sealed).map_err(|e| e.to_string())?;
    if opened.as_slice() != pt.as_slice() {
        return Err("RFC 8439 decrypted plaintext mismatch".to_string());
    }

    let mut bad = sealed.clone();
    if let Some(last) = bad.last_mut() {
        *last ^= 0x01;
    }
    if aead_open(&key, &nonce, &aad, &bad).is_ok() {
        return Err("RFC 8439 accepted tampered tag".to_string());
    }
    Ok(())
}

fn kat_blake3() -> Result<(), String> {
    // Official BLAKE3 `test_vectors.json` (input[i] = (i % 251) as u8)
    let cases: [(usize, &str); 5] = [
        (0, "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"),
        (1, "2d3adedff11b61f14c886e35afa036736dcd87a74d27b5c1510225d0f592e213"),
        (1024, "42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7"),
        (1025, "d00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444"),
        (2048, "e776b6028c7cd22a4d0ba182a8bf62205d2ef576467e838ed6f2529b85fba24a"),
    ];

    for (len, expected_hex) in cases {
        let mut input = Vec::with_capacity(len);
        for i in 0..len {
            input.push((i % 251) as u8);
        }
        let got = blake3_hash(&input);
        let expected = hex_decode_32(expected_hex).map_err(|e| e.to_string())?;
        if got != expected {
            return Err(format!(
                "BLAKE3 len={len}: got {} expected {expected_hex}",
                hex_encode(&got)
            ));
        }
    }
    Ok(())
}

fn kat_rfc8949_cbor() -> Result<(), String> {
    // Minimal-encoding round-trip checks.
    let v = CborVal::Array(vec![
        CborVal::Uint(0),
        CborVal::Uint(23),
        CborVal::Uint(24),
        CborVal::Uint(255),
        CborVal::Uint(256),
        CborVal::Uint(65536),
        CborVal::Uint(u64::from(u32::MAX).saturating_add(1)),
        CborVal::Bytes(vec![1, 2, 3]),
        CborVal::Text("chat/frame/v1".to_string()),
        CborVal::Bool(true),
        CborVal::Bool(false),
        CborVal::Null,
    ]);
    let enc = encode_cbor(&v);
    let dec = decode_cbor(&enc).map_err(|e| e.to_string())?;
    if dec != v {
        return Err("CBOR round-trip mismatch".to_string());
    }

    // Reject non-minimal int widths, negative ints, maps, tags, floats, indefinite arrays, trailing bytes.
    let rejected: [(&str, &[u8]); 8] = [
        ("non-canonical u8 for 5", &[0x18, 0x05]),
        ("non-canonical u16 for 255", &[0x19, 0x00, 0xff]),
        ("negative integer -1", &[0x20]),
        ("empty map", &[0xa0]),
        ("tag 0", &[0xc0, 0x00]),
        ("float64 0.0", &[0xfb, 0, 0, 0, 0, 0, 0, 0, 0]),
        ("indefinite array", &[0x9f, 0xff]),
        ("trailing byte", &[0x00, 0x00]),
    ];
    for (label, bytes) in rejected {
        if decode_cbor(bytes).is_ok() {
            return Err(format!("CBOR decoder accepted forbidden input: {label}"));
        }
    }
    Ok(())
}

/// Run the full official RFC KAT suite (RFC 9180, RFC 8032, RFC 8439, BLAKE3, RFC 8949).
pub fn run_all_kats() -> KatReport {
    let checks = vec![
        check(
            "rfc9180_hpke_base_x25519_hkdf_sha256_chacha20poly1305",
            kat_rfc9180_hpke_base(),
        ),
        check("rfc8032_ed25519_and_verify_strict", kat_rfc8032_ed25519()),
        check("rfc8439_chacha20_poly1305_aead", kat_rfc8439_chacha20_poly1305()),
        check("blake3_official_test_vectors", kat_blake3()),
        check("rfc8949_deterministic_cbor", kat_rfc8949_cbor()),
    ];
    let all_passed = checks.iter().all(|c| c.passed);
    KatReport { all_passed, checks }
}
