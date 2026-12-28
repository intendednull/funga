//! Stable kind names and fingerprints for values, keys and replies.
use crate::{Bytes, DecodeError, SortDecode, SortEncode};
use std::{fmt::Debug, hash::Hash};

// Shape fingerprints

pub const FP_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
pub const FP_PRIME: u64 = 0x0000_0100_0000_01b3;

pub const fn fp_mix_u8(mut h: u64, b: u8) -> u64 {
    h ^= b as u64;
    h.wrapping_mul(FP_PRIME)
}

pub const fn fp_mix_bytes(mut h: u64, mut bytes: &[u8]) -> u64 {
    while let [head, tail @ ..] = bytes {
        h = fp_mix_u8(h, *head);
        bytes = tail;
    }
    h
}

pub const fn fp_mix_u64(h: u64, v: u64) -> u64 {
    fp_mix_bytes(h, &v.to_le_bytes())
}

pub const fn fp_mix_str(h: u64, s: &str) -> u64 {
    let h = fp_mix_u64(h, s.len() as u64);
    fp_mix_bytes(h, s.as_bytes())
}

pub const fn fp_finish(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    if h == 0 { 1 } else { h }
}

pub const fn fp_tag(tag: &str) -> u64 {
    fp_finish(fp_mix_str(FP_OFFSET, tag))
}

pub const fn fp_combine_1(tag: &str, a: u64) -> u64 {
    let h = fp_mix_str(FP_OFFSET, tag);
    let h = fp_mix_u64(h, a);
    fp_finish(h)
}

pub const fn fp_combine_2(tag: &str, a: u64, b: u64) -> u64 {
    let h = fp_mix_str(FP_OFFSET, tag);
    let h = fp_mix_u64(h, a);
    let h = fp_mix_u64(h, b);
    fp_finish(h)
}

pub const fn fp_kind(shape: &str, key_fp: u64, val_fp: u64, reply_fp: u64) -> u64 {
    let h = fp_mix_str(FP_OFFSET, "stroma:kind:v1");
    let h = fp_mix_str(h, shape);
    let h = fp_mix_u64(h, key_fp);
    let h = fp_mix_u64(h, val_fp);
    let h = fp_mix_u64(h, reply_fp);
    fp_finish(h)
}

/// The key type of a kind (`()` for singletons).
///
/// Every family and slot key type encodes to order-preserving bytes matching `Ord`
/// (`encode_key(&a).cmp(&encode_key(&b)) == a.cmp(&b)`), with one lossless encoding and no
/// separate copy for sorting.
///
/// `KEY_FP` is the compile-time structural wire-shape fingerprint derived alongside [`crate::Codec`] so
/// mismatched key types under the same `@version` are refused at bind.
pub trait KeyType: Clone + Eq + Hash + Debug + Send + Sync + 'static {
    const IS_UNIT: bool = false;
    /// Wire-shape fingerprint of this key type (`0` = unspecified).
    const KEY_FP: u64 = 0;
    fn encode_key(&self) -> Vec<u8>;
    /// Alias returning [`Self::encode_key`] (which is already the order-preserving sort key).
    fn encode_sort_key(&self) -> Vec<u8> {
        self.encode_key()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        let _ = b;
        Err(DecodeError("key type does not implement decode_key".into()))
    }
}

macro_rules! impl_sort_key {
    ($($t:ty => $fp:expr),* $(,)?) => {$(
        impl KeyType for $t {
            const KEY_FP: u64 = fp_tag($fp);
            fn encode_key(&self) -> Vec<u8> {
                self.to_sort_bytes()
            }
            fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
                Self::from_sort_bytes(b)
            }
        }
    )*};
}

impl KeyType for () {
    const IS_UNIT: bool = true;
    const KEY_FP: u64 = fp_tag("prim:unit");
    fn encode_key(&self) -> Vec<u8> {
        Vec::new()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        <()>::from_sort_bytes(b)
    }
}

impl_sort_key!(
    bool => "prim:bool",
    char => "prim:char",
    u8 => "prim:u8",
    u16 => "prim:u16",
    u32 => "prim:u32",
    u64 => "prim:u64",
    u128 => "prim:u128",
    usize => "prim:u64",
    i8 => "prim:i8",
    i16 => "prim:i16",
    i32 => "prim:i32",
    i64 => "prim:i64",
    i128 => "prim:i128",
    isize => "prim:i64",
    String => "prim:string",
    Bytes => "prim:bytes",
);

impl<T: KeyType + SortEncode + SortDecode> KeyType for Vec<T> {
    const KEY_FP: u64 = fp_combine_1("cont:vec", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: KeyType + SortEncode + SortDecode> KeyType for Option<T> {
    const KEY_FP: u64 = fp_combine_1("cont:opt", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: KeyType + SortEncode + SortDecode, E: KeyType + SortEncode + SortDecode> KeyType for Result<T, E> {
    const KEY_FP: u64 = fp_combine_2("cont:res", T::KEY_FP, E::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: KeyType + SortEncode + SortDecode> KeyType for Box<T> {
    const KEY_FP: u64 = T::KEY_FP;
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: KeyType + SortEncode + SortDecode, const N: usize> KeyType for [T; N] {
    const KEY_FP: u64 = fp_combine_2("cont:array", N as u64, T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: KeyType + SortEncode + SortDecode + Ord> KeyType for std::collections::BTreeSet<T> {
    const KEY_FP: u64 = fp_combine_1("cont:btreeset", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<K: KeyType + SortEncode + SortDecode + Ord, V: KeyType + SortEncode + SortDecode> KeyType
    for std::collections::BTreeMap<K, V>
{
    const KEY_FP: u64 = fp_combine_2("cont:btreemap", K::KEY_FP, V::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<A: KeyType + SortEncode + SortDecode> KeyType for (A,) {
    const KEY_FP: u64 = fp_combine_1("tup:1", A::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<A: KeyType + SortEncode + SortDecode, B: KeyType + SortEncode + SortDecode> KeyType for (A, B) {
    const KEY_FP: u64 = fp_combine_2("tup:2", A::KEY_FP, B::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<A: KeyType + SortEncode + SortDecode, B: KeyType + SortEncode + SortDecode, C: KeyType + SortEncode + SortDecode>
    KeyType for (A, B, C)
{
    const KEY_FP: u64 = fp_finish(fp_mix_u64(
        fp_mix_u64(fp_mix_u64(fp_mix_str(FP_OFFSET, "tup:3"), A::KEY_FP), B::KEY_FP),
        C::KEY_FP,
    ));
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<
    A: KeyType + SortEncode + SortDecode,
    B: KeyType + SortEncode + SortDecode,
    C: KeyType + SortEncode + SortDecode,
    D: KeyType + SortEncode + SortDecode,
> KeyType for (A, B, C, D)
{
    const KEY_FP: u64 = fp_finish(fp_mix_u64(
        fp_mix_u64(
            fp_mix_u64(fp_mix_u64(fp_mix_str(FP_OFFSET, "tup:4"), A::KEY_FP), B::KEY_FP),
            C::KEY_FP,
        ),
        D::KEY_FP,
    ));
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}

/// A request mailbox has `places` entries and `bytes` bytes of encoded payload.
/// Every entry gets the same share. No payload buffers are allocated at setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Queue {
    pub places: usize,
    pub bytes: usize,
}
impl Queue {
    /// 64 messages of up to 8 MiB each. Large streams should set their own limits.
    pub const DEFAULT: Self = Self {
        places: 64,
        bytes: 64 * (8 << 20),
    };

    /// Maximum encoded size of one message. Setup rejects a zero result.
    pub const fn per_message(self) -> usize {
        match self.bytes.checked_div(self.places) {
            Some(n) => n,
            None => 0,
        }
    }

    /// Validate before publishing a slot or allowing any reservations.
    pub fn validate(self) -> Result<(), String> {
        if self.per_message() == 0 || self.places > usize::MAX / 100 {
            return Err(format!(
                "invalid queue ({self:?}): allow at least one place and one byte per place"
            ));
        }
        Ok(())
    }
}
impl Default for Queue {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Shape markers.
pub struct StateShape;
pub struct EventShape;
pub struct RequestShape;

pub trait ShapeTag: 'static {
    const TAG: &'static str;
    const ID: u32 = match Self::TAG.as_bytes() {
        b"event" => 1,
        b"request" => 2,
        _ => 0,
    };
}
impl ShapeTag for StateShape {
    const TAG: &'static str = "state";
}
impl ShapeTag for EventShape {
    const TAG: &'static str = "event";
}
impl ShapeTag for RequestShape {
    const TAG: &'static str = "request";
}

/// Numeric tag used by the module interface.
pub fn shape_id<S: ShapeTag>() -> u32 {
    S::ID
}

// The engine implements Output for both () and every kind. Rust can only
// tell those implementations apart if Kind is defined in the engine itself.
// A guest has no engine and uses the same definitions with a different backing bound.
#[doc(hidden)]
#[macro_export]
macro_rules! define_kinds {
    ($($bound:tt)+) => {
        pub trait Kind: Send + Sync + 'static {
            /// Stable, language-neutral name, e.g. `thermo/Temp@1`.
            const NAME: &'static str;
            /// Shape fingerprint derived from key, value, and (for requests) reply wire shapes.
            /// `0` means unspecified (untyped).
            const KIND_FP: u64 = 0;
            /// Human-readable Rust payload type name recorded in `"stroma-decl"`.
            const PAYLOAD_TYPE: &'static str = "";
            /// Human-readable Rust key type name recorded in `"stroma-decl"`.
            const KEY_TYPE: &'static str = "";
            /// Human-readable Rust reply type name recorded in `"stroma-decl"`.
            const REPLY_TYPE: &'static str = "";
            type Key: $crate::KeyType;
            type Shape: $crate::ShapeTag;
        }

        pub trait EventKind: Kind<Shape = $crate::EventShape> {}
        pub trait RequestKind: Kind<Shape = $crate::RequestShape> {
            type Reply: Send + 'static;
            /// Mailbox limits unless the receiver overrides them at setup.
            const QUEUE: $crate::Queue = $crate::Queue::DEFAULT;
        }

        /// The runtime chooses which backing types it can serve.
        pub trait StateKind: Kind<Shape = $crate::StateShape> {
            type Backing: $($bound)+;

            /// Whether the values are equal, if known.
            fn same_as(&self, other: &Self) -> Option<bool> {
                let _ = other;
                None
            }

            /// A clone when available. Otherwise the runtime can encode and decode the state.
            fn copied(&self) -> Option<Self>
            where
                Self: Sized,
            {
                None
            }
        }
    };
}
