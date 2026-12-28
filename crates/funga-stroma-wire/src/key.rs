//! Slot and instance keys.
use crate::{Codec, DecodeError, KeyType, Reader, SortDecode, SortEncode, fp_tag};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum KeyRepr {
    Unit,
    Str(String),
    U32(u32),
    U64(u64),
    I32(i32),
    I64(i64),
    Raw(Vec<u8>),
}

/// Universal slot and plugin instance key.
///
/// Converts from `()`, `&str`, `String`, `u32`, `u64`, `i32`, `i64`, and `&Key`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(KeyRepr);

impl Key {
    pub fn unit() -> Self {
        Key(KeyRepr::Unit)
    }
    pub fn is_unit(&self) -> bool {
        matches!(self.0, KeyRepr::Unit)
    }
    pub fn as_str(&self) -> Option<&str> {
        match &self.0 {
            KeyRepr::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }
    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            KeyRepr::U64(v) => Some(v),
            KeyRepr::U32(v) => Some(v as u64),
            _ => None,
        }
    }
    /// Derive a scoped child key (e.g., `Key::from("notes").child("row/1") -> "notes/row/1"`).
    pub fn child(&self, suffix: impl AsRef<str>) -> Key {
        let suf = suffix.as_ref();
        match &self.0 {
            KeyRepr::Unit => Key(KeyRepr::Str(suf.to_string())),
            KeyRepr::Str(s) if s.is_empty() => Key(KeyRepr::Str(suf.to_string())),
            _ => Key(KeyRepr::Str(format!("{self}/{suf}"))),
        }
    }
    /// Encode to order-preserving wire bytes matching `()`, `String`, `u32`, `u64`, `i32`, `i64` (`SortEncode`).
    pub fn to_wire_bytes(&self) -> Vec<u8> {
        match &self.0 {
            KeyRepr::Unit => Vec::new(),
            KeyRepr::Str(s) => s.to_sort_bytes(),
            KeyRepr::U32(v) => v.to_sort_bytes(),
            KeyRepr::U64(v) => v.to_sort_bytes(),
            KeyRepr::I32(v) => v.to_sort_bytes(),
            KeyRepr::I64(v) => v.to_sort_bytes(),
            KeyRepr::Raw(b) => b.clone(),
        }
    }
    /// Reconstruct a `Key` from wire bytes (`SortDecode`, falling back to `Raw` for non-sort bytes).
    pub fn from_wire_bytes(b: &[u8]) -> Key {
        if b.is_empty() {
            return Key(KeyRepr::Unit);
        }
        if let Ok(s) = String::from_sort_bytes(b) {
            return Key(KeyRepr::Str(s));
        }
        if b.len() == 8
            && let Ok(v) = u64::from_sort_bytes(b)
        {
            return Key(KeyRepr::U64(v));
        }
        if b.len() == 4
            && let Ok(v) = u32::from_sort_bytes(b)
        {
            return Key(KeyRepr::U32(v));
        }
        Key(KeyRepr::Raw(b.to_vec()))
    }
    /// Convert any typed `KeyType` into a `Key` without lossy byte guessing.
    pub fn from_typed<K: KeyType>(k: &K) -> Key {
        let any = k as &dyn std::any::Any;
        if any.is::<()>() {
            return Key(KeyRepr::Unit);
        }
        if let Some(existing) = any.downcast_ref::<Key>() {
            return existing.clone();
        }
        if let Some(s) = any.downcast_ref::<String>() {
            return Key(KeyRepr::Str(s.clone()));
        }
        if let Some(&v) = any.downcast_ref::<u32>() {
            return Key(KeyRepr::U32(v));
        }
        if let Some(&v) = any.downcast_ref::<u64>() {
            return Key(KeyRepr::U64(v));
        }
        if let Some(&v) = any.downcast_ref::<i32>() {
            return Key(KeyRepr::I32(v));
        }
        if let Some(&v) = any.downcast_ref::<i64>() {
            return Key(KeyRepr::I64(v));
        }
        Key::from_wire_bytes(&k.encode_key())
    }
}

impl Default for Key {
    fn default() -> Self {
        Key::unit()
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            KeyRepr::Unit => f.write_str("()"),
            KeyRepr::Str(s) => f.write_str(s),
            KeyRepr::U32(v) => write!(f, "{v}"),
            KeyRepr::U64(v) => write!(f, "{v}"),
            KeyRepr::I32(v) => write!(f, "{v}"),
            KeyRepr::I64(v) => write!(f, "{v}"),
            KeyRepr::Raw(b) => {
                for x in b {
                    write!(f, "{x:02x}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Key({self})")
    }
}

impl From<()> for Key {
    fn from(_: ()) -> Self {
        Key(KeyRepr::Unit)
    }
}
impl From<&str> for Key {
    fn from(s: &str) -> Self {
        Key(KeyRepr::Str(s.to_string()))
    }
}
impl From<String> for Key {
    fn from(s: String) -> Self {
        Key(KeyRepr::Str(s))
    }
}
impl From<&String> for Key {
    fn from(s: &String) -> Self {
        Key(KeyRepr::Str(s.clone()))
    }
}
impl From<u32> for Key {
    fn from(v: u32) -> Self {
        Key(KeyRepr::U32(v))
    }
}
impl From<u64> for Key {
    fn from(v: u64) -> Self {
        Key(KeyRepr::U64(v))
    }
}
impl From<i32> for Key {
    fn from(v: i32) -> Self {
        Key(KeyRepr::I32(v))
    }
}
impl From<i64> for Key {
    fn from(v: i64) -> Self {
        Key(KeyRepr::I64(v))
    }
}
impl From<&Key> for Key {
    fn from(k: &Key) -> Self {
        k.clone()
    }
}

impl Codec for Key {
    const SHAPE_FP: u64 = fp_tag("stroma:Key:v2");
    fn encode(&self, out: &mut Vec<u8>) {
        self.to_sort_bytes().encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        let inner = match &self.0 {
            KeyRepr::Unit => 1usize,
            KeyRepr::U32(_) | KeyRepr::I32(_) => 5usize,
            KeyRepr::U64(_) | KeyRepr::I64(_) => 9usize,
            KeyRepr::Str(s) => {
                let nulls = s.as_bytes().iter().filter(|&&b| b == 0).count();
                1usize.checked_add(s.len())?.checked_add(nulls)?.checked_add(2)?
            }
            KeyRepr::Raw(b) => 1usize.checked_add(b.len().checked_mul(2)?)?.checked_add(1)?,
        };
        4usize.checked_add(inner)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let b = Vec::<u8>::decode(r)?;
        Key::from_sort_bytes(&b)
    }
}

impl KeyType for Key {
    const KEY_FP: u64 = fp_tag("stroma:Key:v2");
    fn encode_key(&self) -> Vec<u8> {
        self.to_wire_bytes()
    }
    fn encode_sort_key(&self) -> Vec<u8> {
        self.to_wire_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Ok(Key::from_wire_bytes(b))
    }
}

impl SortEncode for Key {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        match &self.0 {
            KeyRepr::Unit => out.push(0),
            KeyRepr::Str(s) => {
                out.push(1);
                s.encode_sort(out);
            }
            KeyRepr::U32(v) => {
                out.push(2);
                v.encode_sort(out);
            }
            KeyRepr::U64(v) => {
                out.push(3);
                v.encode_sort(out);
            }
            KeyRepr::I32(v) => {
                out.push(4);
                v.encode_sort(out);
            }
            KeyRepr::I64(v) => {
                out.push(5);
                v.encode_sort(out);
            }
            KeyRepr::Raw(b) => {
                out.push(6);
                b.encode_sort(out);
            }
        }
    }
}

impl SortDecode for Key {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode_sort(r)? {
            0 => Ok(Key(KeyRepr::Unit)),
            1 => Ok(Key(KeyRepr::Str(String::decode_sort(r)?))),
            2 => Ok(Key(KeyRepr::U32(u32::decode_sort(r)?))),
            3 => Ok(Key(KeyRepr::U64(u64::decode_sort(r)?))),
            4 => Ok(Key(KeyRepr::I32(i32::decode_sort(r)?))),
            5 => Ok(Key(KeyRepr::I64(i64::decode_sort(r)?))),
            6 => Ok(Key(KeyRepr::Raw(Vec::<u8>::decode_sort(r)?))),
            other => Err(DecodeError(format!("invalid sort-encoded Key tag {other}"))),
        }
    }
}

/// Convert `&Key` or owned `T` cleanly into a `Kind`'s key type (used by `s.state::<S>(key)`).
pub trait IntoKey<K: KeyType> {
    fn into_key(self) -> K;
}

impl<K: KeyType> IntoKey<K> for K {
    fn into_key(self) -> K {
        self
    }
}
impl<K: KeyType> IntoKey<K> for &K {
    fn into_key(self) -> K {
        self.clone()
    }
}
impl IntoKey<Key> for () {
    fn into_key(self) -> Key {
        Key::unit()
    }
}
impl IntoKey<Key> for &str {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for String {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for &String {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for u32 {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for u64 {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for i32 {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<Key> for i64 {
    fn into_key(self) -> Key {
        Key::from(self)
    }
}
impl IntoKey<String> for &str {
    fn into_key(self) -> String {
        self.to_string()
    }
}
impl IntoKey<String> for &Key {
    fn into_key(self) -> String {
        self.to_string()
    }
}
impl IntoKey<String> for Key {
    fn into_key(self) -> String {
        self.to_string()
    }
}
impl IntoKey<()> for &Key {
    fn into_key(self) {}
}
impl IntoKey<()> for Key {
    fn into_key(self) {}
}
