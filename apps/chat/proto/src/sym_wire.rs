//! Test-only readable wire payload used in place of real HPKE/Ed25519 bytes.
//!
//! Compiled only under `#[cfg(feature = "symbolic-wire")]`, never into production modules or clients.

use crate::{BareSignedEvent, FrameBody, FrameClass, KeyAnnounce, PeerId, RoomId};
use funga_stroma::Codec;

/// Wire payload stored inside `Envelope.sealed_body` in symbolic test mode.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum SymWirePayload {
    /// Form `0x00`: unsealed bare `KeyAnnounce`.
    KeyAnnounce {
        ka: KeyAnnounce,
        /// Optional malformed-frame test flag.
        malformed: bool,
    },
    /// Form `0x02`: unsealed `Introduction` (`[ka, ask, proof, sig]`).
    Introduction {
        ka: KeyAnnounce,
        ask: bool,
        proof: Vec<BareSignedEvent>,
        sig: Vec<u8>,
        malformed: bool,
    },
    /// Form `0x01`: symbolically sealed frame carrying original AAD fields and opened body for tests.
    /// Relay recordings expose only `{ v, room, from, to, class, form, size, t }`
    /// (no inner kind, no plaintext, no `key_ref`).
    Sealed {
        sealed_epoch: u64,
        enc: [u8; 32],
        ct_hash: [u8; 32],
        orig_v: u16,
        orig_room: RoomId,
        orig_src: PeerId,
        orig_dst: PeerId,
        orig_class: FrameClass,
        kind: String,
        inner_body: FrameBody,
        frame_sig: Vec<u8>,
        corrupted: bool,
        /// When `Some(false)`, forces a frame-signature refusal (`bad_frame_sig`).
        sig_ok_override: Option<bool>,
        /// Test-only fault field populated by `CRYPTO_MUTANT_LEAK_PLAINTEXT_BODY` (empty when clean).
        mutant_leak: String,
    },
    /// Unknown or invalid form byte (triggers `bad_version`).
    BadForm { form: u8 },
}

impl SymWirePayload {
    pub const fn form_str(&self) -> &'static str {
        match self {
            Self::KeyAnnounce { .. } => "keyannounce",
            Self::Introduction { .. } => "introduction",
            Self::Sealed { .. } => "sealed",
            Self::BadForm { .. } => "unknown",
        }
    }
}
