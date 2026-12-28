//! `chat-crypto-core` — pure, `wasm32`-clean cryptography, deterministic CBOR,
//! wire framing, proof verification, and standard known-answer tests.

pub mod cbor;
pub mod kat;
pub mod primitives;
pub mod wire;

#[cfg(feature = "symbolic-wire")]
pub mod symbolic;

#[cfg(test)]
mod tests {
    use crate::cbor::{CborVal, encode_cbor};
    use crate::kat::run_all_kats;
    use crate::primitives::{att_open_chunk, att_seal_chunk, ed25519_keypair_from_seed, hpke_derive_keypair};
    use crate::wire::{
        CLASS_REL, DEFAULT_PROOF_MAX, KIND_INVITE, KIND_JOIN, RealEventHdr, RealKeyAnnounce, SignedBareEvent,
        WIRE_VERSION, compute_room_id, empty_body_hash, open_wire_frame, pack_aad_98, seal_wire_frame, sign_event,
        verify_event_proof_real, verify_event_sig, verify_intro_proof_real,
    };

    #[test]
    fn official_rfc_kats_pass_natively() -> Result<(), String> {
        let report = run_all_kats();
        for c in &report.checks {
            if !c.passed {
                return Err(format!("KAT `{}` failed: {}", c.name, c.detail));
            }
        }
        if !report.all_passed {
            return Err("report.all_passed was false".to_string());
        }
        Ok(())
    }

    #[test]
    fn wire_frame_seal_open_and_aad_binding() -> Result<(), String> {
        let (a_sk, a_pk) = ed25519_keypair_from_seed([1u8; 32]);
        let (_b_sk, b_pk) = ed25519_keypair_from_seed([2u8; 32]);
        let (b_enc_sk, b_enc_pk) = hpke_derive_keypair(&[3u8; 32]);
        let room = [0x42u8; 32];
        let aad = pack_aad_98(WIRE_VERSION, &room, &a_pk, &b_pk, CLASS_REL);
        let body = CborVal::Array(vec![CborVal::Array(Vec::new()), CborVal::Bool(false)]);

        let (_enc, payload) = seal_wire_frame(&a_sk, &aad, &b_enc_pk, "events", body.clone(), [9u8; 32])
            .map_err(|e| format!("seal failed: {e}"))?;
        let rest = payload.get(1..).unwrap_or(&[]);
        let (kind, decoded) =
            open_wire_frame(&b_enc_sk, &aad, &a_pk, CLASS_REL, rest).map_err(|e| format!("open failed: {e:?}"))?;
        if kind != "events" || decoded != body {
            return Err(format!("decoded mismatch: kind={kind:?}"));
        }

        // Mutating the room in AAD must fail decryption.
        let bad_room = [0x99u8; 32];
        let bad_aad = pack_aad_98(WIRE_VERSION, &bad_room, &a_pk, &b_pk, CLASS_REL);
        if open_wire_frame(&b_enc_sk, &bad_aad, &a_pk, CLASS_REL, rest).is_ok() {
            return Err("mutated room AAD unexpectedly opened".to_string());
        }

        // Wrong class in AAD must fail decryption.
        let bad_cls_aad = pack_aad_98(WIRE_VERSION, &room, &a_pk, &b_pk, 1);
        if open_wire_frame(&b_enc_sk, &bad_cls_aad, &a_pk, 1, rest).is_ok() {
            return Err("mutated class AAD unexpectedly opened".to_string());
        }
        Ok(())
    }

    #[test]
    fn attachment_chunk_seal_open_and_tamper() -> Result<(), String> {
        let ak = [0x77u8; 32];
        let room = [0x11u8; 32];
        let pt = b"hello sealed attachment chunk";
        let ct = att_seal_chunk(&ak, &room, 0, 2, pt).map_err(|e| format!("att seal failed: {e}"))?;
        if ct.len() != pt.len().saturating_add(16) {
            return Err(format!("unexpected ct len {}", ct.len()));
        }
        let opened = att_open_chunk(&ak, &room, 0, 2, &ct).map_err(|e| format!("att open failed: {e}"))?;
        if opened.as_slice() != pt.as_slice() {
            return Err("opened attachment chunk mismatch".to_string());
        }

        // Wrong index or wrong key fails AEAD open
        if att_open_chunk(&ak, &room, 1, 2, &ct).is_ok() {
            return Err("wrong index unexpectedly opened".to_string());
        }
        if att_open_chunk(&[0x78u8; 32], &room, 0, 2, &ct).is_ok() {
            return Err("wrong key unexpectedly opened".to_string());
        }
        Ok(())
    }

    #[test]
    fn founder_rooted_proof_walk_accepts_chain_and_rejects_stranger() -> Result<(), String> {
        let (f_sk, f_pk) = ed25519_keypair_from_seed([10u8; 32]);
        let (_, f_enc_pk) = hpke_derive_keypair(&[11u8; 32]);
        let (b_sk, b_pk) = ed25519_keypair_from_seed([20u8; 32]);
        let (_, b_enc_pk) = hpke_derive_keypair(&[21u8; 32]);
        let (s_sk, s_pk) = ed25519_keypair_from_seed([30u8; 32]);
        let (_, s_enc_pk) = hpke_derive_keypair(&[31u8; 32]);

        let f_ka = RealKeyAnnounce::sign(&f_sk, f_pk, 0, f_enc_pk);
        let b_ka = RealKeyAnnounce::sign(&b_sk, b_pk, 0, b_enc_pk);
        let s_ka = RealKeyAnnounce::sign(&s_sk, s_pk, 0, s_enc_pk);
        let room = compute_room_id(&[5u8; 32], &[f_ka]).map_err(|e| format!("room_id failed: {e}"))?;
        let empty_bh = empty_body_hash();
        let _ = encode_cbor(&CborVal::Null);

        // Founder f invites B
        let inv_hdr = RealEventHdr {
            kind: KIND_INVITE,
            sender: f_pk,
            seq: 1,
            lam: 1,
            reply: None,
            tgt: Some(b_pk),
            mem_gen: 1,
            att: false,
            imn: 1,
            pl: 0,
            pn: 0,
            card: Some(b_ka.clone()),
            ka: None,
        };
        let inv_sig = sign_event(&f_sk, &room, &inv_hdr, &empty_bh);
        if !verify_event_sig(&room, &inv_hdr, &empty_bh, &inv_sig) {
            return Err("invite sig verify failed".to_string());
        }
        if !verify_event_proof_real(&room, &[f_pk], &inv_hdr, &[], DEFAULT_PROOF_MAX) {
            return Err("invite proof verify failed".to_string());
        }

        // B joins naming inv_hdr
        let jn_hdr = RealEventHdr {
            kind: KIND_JOIN,
            sender: b_pk,
            seq: 1,
            lam: 2,
            reply: Some((f_pk, 1)),
            tgt: None,
            mem_gen: 1,
            att: false,
            imn: 0,
            pl: 0,
            pn: 0,
            card: None,
            ka: Some(b_ka),
        };
        let jn_sig = sign_event(&b_sk, &room, &jn_hdr, &empty_bh);
        let inv_bare = SignedBareEvent {
            hdr: inv_hdr,
            sig: inv_sig,
        };
        let jn_bare = SignedBareEvent {
            hdr: jn_hdr.clone(),
            sig: jn_sig,
        };
        if !verify_event_proof_real(
            &room,
            &[f_pk],
            &jn_hdr,
            std::slice::from_ref(&inv_bare),
            DEFAULT_PROOF_MAX,
        ) {
            return Err("join proof verify failed".to_string());
        }
        if !verify_intro_proof_real(&room, &[f_pk], &b_pk, &[inv_bare, jn_bare], DEFAULT_PROOF_MAX) {
            return Err("intro proof verify failed".to_string());
        }

        // Stranger S invites B: proof walk must reject it.
        let bad_inv = RealEventHdr {
            kind: KIND_INVITE,
            sender: s_pk,
            seq: 1,
            lam: 1,
            reply: None,
            tgt: Some(b_pk),
            mem_gen: 1,
            att: false,
            imn: 1,
            pl: 0,
            pn: 0,
            card: Some(s_ka),
            ka: None,
        };
        if verify_event_proof_real(&room, &[f_pk], &bad_inv, &[], DEFAULT_PROOF_MAX) {
            return Err("stranger invite unexpectedly verified".to_string());
        }
        Ok(())
    }
}
