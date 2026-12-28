//! Data kinds: plain Rust types marked as state, event or request, each with a stable name and a
//! key type. Kinds that cross into WASM also implement [`Codec`] (the language-neutral encoding);
//! kinds used only between native actors need nothing more.
use std::fmt::Debug;
use std::hash::Hash;

/// Order-preserving, prefix-free, lossless byte encoding for family and slot keys.
/// Every family key type encodes to bytes whose order matches the type's own `Ord`, with no
/// separate copy needed for sorting.
pub trait SortEncode {
    fn encode_sort(&self, out: &mut Vec<u8>);
    fn to_sort_bytes(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.encode_sort(&mut v);
        v
    }
}

/// Lossless decoder paired with [`SortEncode`].
pub trait SortDecode: Sized {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError>;
    fn from_sort_bytes(b: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(b);
        let v = Self::decode_sort(&mut r)?;
        if r.at != r.b.len() {
            return Err(DecodeError(format!(
                "trailing {} byte(s) in sort-encoded key",
                r.b.len().saturating_sub(r.at)
            )));
        }
        Ok(v)
    }
}

/// Null-escaped, double-null-terminated byte sequence: order-preserving and prefix-free
/// for arbitrary byte slices (including embedded `0x00` bytes).
pub fn encode_sort_bytes_escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

/// Losslessly decode a byte sequence written by [`encode_sort_bytes_escaped`].
pub fn decode_sort_bytes_escaped(r: &mut Reader<'_>) -> Result<Vec<u8>, DecodeError> {
    let mut out = Vec::new();
    loop {
        let b = r
            .take(1)?
            .first()
            .copied()
            .ok_or_else(|| DecodeError("unterminated sort-encoded byte sequence".into()))?;
        if b != 0x00 {
            out.push(b);
            continue;
        }
        let esc = r
            .take(1)?
            .first()
            .copied()
            .ok_or_else(|| DecodeError("truncated 0x00 escape in sort-encoded bytes".into()))?;
        match esc {
            0x00 => return Ok(out),
            0xFF => out.push(0x00),
            other => {
                return Err(DecodeError(format!(
                    "invalid sort-encoded byte escape 0x00 0x{other:02x}"
                )));
            }
        }
    }
}

impl SortEncode for () {
    fn encode_sort(&self, _out: &mut Vec<u8>) {}
}
impl SortDecode for () {
    fn decode_sort(_r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(())
    }
}
impl SortEncode for bool {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}
impl SortDecode for bool {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.take(1)?.first().copied() {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            Some(other) => Err(DecodeError(format!("invalid sort-encoded bool tag {other}"))),
            None => Err(DecodeError("short sort-encoded bool".into())),
        }
    }
}
impl SortEncode for u8 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.push(*self);
    }
}
impl SortDecode for u8 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        r.take(1)?
            .first()
            .copied()
            .ok_or_else(|| DecodeError("short sort-encoded u8".into()))
    }
}
impl SortEncode for u16 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}
impl SortDecode for u16 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let arr: [u8; 2] = r
            .take(2)?
            .try_into()
            .map_err(|_| DecodeError("short sort-encoded u16".into()))?;
        Ok(u16::from_be_bytes(arr))
    }
}
impl SortEncode for u32 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}
impl SortDecode for u32 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let arr: [u8; 4] = r
            .take(4)?
            .try_into()
            .map_err(|_| DecodeError("short sort-encoded u32".into()))?;
        Ok(u32::from_be_bytes(arr))
    }
}
impl SortEncode for u64 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}
impl SortDecode for u64 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let arr: [u8; 8] = r
            .take(8)?
            .try_into()
            .map_err(|_| DecodeError("short sort-encoded u64".into()))?;
        Ok(u64::from_be_bytes(arr))
    }
}
impl SortEncode for u128 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}
impl SortDecode for u128 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let arr: [u8; 16] = r
            .take(16)?
            .try_into()
            .map_err(|_| DecodeError("short sort-encoded u128".into()))?;
        Ok(u128::from_be_bytes(arr))
    }
}
impl SortEncode for usize {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        (*self as u64).encode_sort(out);
    }
}
impl SortDecode for usize {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        usize::try_from(u64::decode_sort(r)?)
            .map_err(|_| DecodeError("sort-encoded usize overflows target pointer width".into()))
    }
}
impl SortEncode for i8 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.push((*self as u8) ^ 0x80);
    }
}
impl SortDecode for i8 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((u8::decode_sort(r)? ^ 0x80) as i8)
    }
}
impl SortEncode for i16 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&((*self as u16) ^ (1u16 << 15)).to_be_bytes());
    }
}
impl SortDecode for i16 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((u16::decode_sort(r)? ^ (1u16 << 15)) as i16)
    }
}
impl SortEncode for i32 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&((*self as u32) ^ (1u32 << 31)).to_be_bytes());
    }
}
impl SortDecode for i32 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((u32::decode_sort(r)? ^ (1u32 << 31)) as i32)
    }
}
impl SortEncode for i64 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&((*self as u64) ^ (1u64 << 63)).to_be_bytes());
    }
}
impl SortDecode for i64 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((u64::decode_sort(r)? ^ (1u64 << 63)) as i64)
    }
}
impl SortEncode for i128 {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&((*self as u128) ^ (1u128 << 127)).to_be_bytes());
    }
}
impl SortDecode for i128 {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((u128::decode_sort(r)? ^ (1u128 << 127)) as i128)
    }
}
impl SortEncode for isize {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        (*self as i64).encode_sort(out);
    }
}
impl SortDecode for isize {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        isize::try_from(i64::decode_sort(r)?)
            .map_err(|_| DecodeError("sort-encoded isize overflows target pointer width".into()))
    }
}
impl SortEncode for char {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        (*self as u32).encode_sort(out);
    }
}
impl SortDecode for char {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let code = u32::decode_sort(r)?;
        char::from_u32(code).ok_or_else(|| DecodeError(format!("invalid sort-encoded char scalar 0x{code:x}")))
    }
}
impl SortEncode for str {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        encode_sort_bytes_escaped(self.as_bytes(), out);
    }
}
impl SortEncode for String {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        encode_sort_bytes_escaped(self.as_bytes(), out);
    }
}
impl SortDecode for String {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let raw = decode_sort_bytes_escaped(r)?;
        String::from_utf8(raw).map_err(|e| DecodeError(format!("invalid UTF-8 in sort-encoded String: {e}")))
    }
}
impl SortEncode for Bytes {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        encode_sort_bytes_escaped(&self.0, out);
    }
}
impl SortDecode for Bytes {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Bytes::new(decode_sort_bytes_escaped(r)?))
    }
}
impl<T: SortEncode> SortEncode for Vec<T> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        for elem in self {
            out.push(0x01);
            elem.encode_sort(out);
        }
        out.push(0x00);
    }
}
impl<T: SortDecode> SortDecode for Vec<T> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut out = Vec::new();
        loop {
            match u8::decode_sort(r)? {
                0x00 => return Ok(out),
                0x01 => out.push(T::decode_sort(r)?),
                other => {
                    return Err(DecodeError(format!(
                        "invalid sort-encoded Vec element tag 0x{other:02x}"
                    )));
                }
            }
        }
    }
}
impl<T: SortEncode> SortEncode for Option<T> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        match self {
            None => out.push(0x00),
            Some(v) => {
                out.push(0x01);
                v.encode_sort(out);
            }
        }
    }
}
impl<T: SortDecode> SortDecode for Option<T> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode_sort(r)? {
            0x00 => Ok(None),
            0x01 => Ok(Some(T::decode_sort(r)?)),
            other => Err(DecodeError(format!("invalid sort-encoded Option tag 0x{other:02x}"))),
        }
    }
}
impl<T: SortEncode, E: SortEncode> SortEncode for Result<T, E> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        match self {
            Ok(v) => {
                out.push(0x00);
                v.encode_sort(out);
            }
            Err(e) => {
                out.push(0x01);
                e.encode_sort(out);
            }
        }
    }
}
impl<T: SortDecode, E: SortDecode> SortDecode for Result<T, E> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode_sort(r)? {
            0x00 => Ok(Ok(T::decode_sort(r)?)),
            0x01 => Ok(Err(E::decode_sort(r)?)),
            other => Err(DecodeError(format!("invalid sort-encoded Result tag 0x{other:02x}"))),
        }
    }
}
impl<T: SortEncode> SortEncode for Box<T> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        (**self).encode_sort(out);
    }
}
impl<T: SortDecode> SortDecode for Box<T> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Box::new(T::decode_sort(r)?))
    }
}
impl<T: SortEncode, const N: usize> SortEncode for [T; N] {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        for x in self {
            x.encode_sort(out);
        }
    }
}
impl<T: SortDecode, const N: usize> SortDecode for [T; N] {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut items = Vec::with_capacity(N);
        for _ in 0..N {
            items.push(T::decode_sort(r)?);
        }
        items
            .try_into()
            .map_err(|_| DecodeError("array length mismatch in SortDecode".into()))
    }
}
impl<T: SortEncode> SortEncode for std::collections::BTreeSet<T> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        for x in self {
            out.push(0x01);
            x.encode_sort(out);
        }
        out.push(0x00);
    }
}
impl<T: SortDecode + Ord> SortDecode for std::collections::BTreeSet<T> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut out = std::collections::BTreeSet::new();
        loop {
            match u8::decode_sort(r)? {
                0x00 => return Ok(out),
                0x01 => {
                    let elem = T::decode_sort(r)?;
                    if out.last().is_some_and(|prev| prev >= &elem) {
                        return Err(DecodeError("non-canonical unsorted or duplicate BTreeSet key".into()));
                    }
                    out.insert(elem);
                }
                other => {
                    return Err(DecodeError(format!("invalid sort-encoded BTreeSet tag 0x{other:02x}")));
                }
            }
        }
    }
}
impl<K: SortEncode, V: SortEncode> SortEncode for std::collections::BTreeMap<K, V> {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        for (k, v) in self {
            out.push(0x01);
            k.encode_sort(out);
            v.encode_sort(out);
        }
        out.push(0x00);
    }
}
impl<K: SortDecode + Ord, V: SortDecode> SortDecode for std::collections::BTreeMap<K, V> {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut out = std::collections::BTreeMap::new();
        loop {
            match u8::decode_sort(r)? {
                0x00 => return Ok(out),
                0x01 => {
                    let k = K::decode_sort(r)?;
                    if out.last_key_value().is_some_and(|(prev, _)| prev >= &k) {
                        return Err(DecodeError("non-canonical unsorted or duplicate BTreeMap key".into()));
                    }
                    let v = V::decode_sort(r)?;
                    out.insert(k, v);
                }
                other => {
                    return Err(DecodeError(format!("invalid sort-encoded BTreeMap tag 0x{other:02x}")));
                }
            }
        }
    }
}
impl<A: SortEncode> SortEncode for (A,) {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        self.0.encode_sort(out);
    }
}
impl<A: SortDecode> SortDecode for (A,) {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode_sort(r)?,))
    }
}
impl<A: SortEncode, B: SortEncode> SortEncode for (A, B) {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        self.0.encode_sort(out);
        self.1.encode_sort(out);
    }
}
impl<A: SortDecode, B: SortDecode> SortDecode for (A, B) {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode_sort(r)?, B::decode_sort(r)?))
    }
}
impl<A: SortEncode, B: SortEncode, C: SortEncode> SortEncode for (A, B, C) {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        self.0.encode_sort(out);
        self.1.encode_sort(out);
        self.2.encode_sort(out);
    }
}
impl<A: SortDecode, B: SortDecode, C: SortDecode> SortDecode for (A, B, C) {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode_sort(r)?, B::decode_sort(r)?, C::decode_sort(r)?))
    }
}
impl<A: SortEncode, B: SortEncode, C: SortEncode, D: SortEncode> SortEncode for (A, B, C, D) {
    fn encode_sort(&self, out: &mut Vec<u8>) {
        self.0.encode_sort(out);
        self.1.encode_sort(out);
        self.2.encode_sort(out);
        self.3.encode_sort(out);
    }
}
impl<A: SortDecode, B: SortDecode, C: SortDecode, D: SortDecode> SortDecode for (A, B, C, D) {
    fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((
            A::decode_sort(r)?,
            B::decode_sort(r)?,
            C::decode_sort(r)?,
            D::decode_sort(r)?,
        ))
    }
}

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
/// `KEY_FP` is the compile-time structural wire-shape fingerprint derived alongside [`Codec`] so
/// mismatched key types under the same `@version` are refused at bind.
pub trait Key: Clone + Eq + Hash + Debug + Send + Sync + 'static {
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
        impl Key for $t {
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

impl Key for () {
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

impl<T: Key + SortEncode + SortDecode> Key for Vec<T> {
    const KEY_FP: u64 = fp_combine_1("cont:vec", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: Key + SortEncode + SortDecode> Key for Option<T> {
    const KEY_FP: u64 = fp_combine_1("cont:opt", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: Key + SortEncode + SortDecode, E: Key + SortEncode + SortDecode> Key for Result<T, E> {
    const KEY_FP: u64 = fp_combine_2("cont:res", T::KEY_FP, E::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: Key + SortEncode + SortDecode> Key for Box<T> {
    const KEY_FP: u64 = T::KEY_FP;
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: Key + SortEncode + SortDecode, const N: usize> Key for [T; N] {
    const KEY_FP: u64 = fp_combine_2("cont:array", N as u64, T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<T: Key + SortEncode + SortDecode + Ord> Key for std::collections::BTreeSet<T> {
    const KEY_FP: u64 = fp_combine_1("cont:btreeset", T::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<K: Key + SortEncode + SortDecode + Ord, V: Key + SortEncode + SortDecode> Key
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
impl<A: Key + SortEncode + SortDecode> Key for (A,) {
    const KEY_FP: u64 = fp_combine_1("tup:1", A::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<A: Key + SortEncode + SortDecode, B: Key + SortEncode + SortDecode> Key for (A, B) {
    const KEY_FP: u64 = fp_combine_2("tup:2", A::KEY_FP, B::KEY_FP);
    fn encode_key(&self) -> Vec<u8> {
        self.to_sort_bytes()
    }
    fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
        Self::from_sort_bytes(b)
    }
}
impl<A: Key + SortEncode + SortDecode, B: Key + SortEncode + SortDecode, C: Key + SortEncode + SortDecode> Key
    for (A, B, C)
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
    A: Key + SortEncode + SortDecode,
    B: Key + SortEncode + SortDecode,
    C: Key + SortEncode + SortDecode,
    D: Key + SortEncode + SortDecode,
> Key for (A, B, C, D)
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

/// Shape markers.
pub struct StateShape;
pub struct EventShape;
pub struct RequestShape;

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
    type Key: Key;
    type Shape: ShapeTag;
}

pub trait ShapeTag: 'static {
    const TAG: &'static str;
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

/// Which state backing a state kind uses: `Snapshot` (default; held reads, writer
/// never blocked, at most one transient copy) or `Shared` (never cloned, scoped reads only).
pub trait StateKind: Kind<Shape = StateShape> {
    type Backing: crate::chan::state::Backing;
    /// Whether the two are the same value; `None` if nobody can say. `#[derive(State)]` answers with `==` if the type has it, and
    /// in an `impl` by hand `funga_stroma::compared_by_eq!();` does. Asked to find a state that comes back different from what was written
    /// ([`crate::state_check`]).
    fn same_as(&self, other: &Self) -> Option<bool> {
        let _ = other;
        None
    }
    /// The value once more; `None` if it can only be had by reading back what is written out. `#[derive(State)]` answers with
    /// `clone()` if the type has it, and in an `impl` by hand `funga_stroma::copied_by_clone!();` does. A handler's own copy of its group's
    /// state is made this way ([`copy_of`]).
    fn copied(&self) -> Option<Self>
    where
        Self: Sized,
    {
        None
    }
}

/// The value once more: a clone, or, of a type that has none, what is read back from its bytes.
pub fn copy_of<T: StateKind + Codec>(value: &T) -> Result<T, DecodeError> {
    value.copied().map_or_else(|| T::from_bytes(&value.to_bytes()), Ok)
}

/// Whether to write `new` over `old` would change nothing: they are equal (`==`), or written out the same if nobody can say so.
/// A value that is not even equal to itself (a NaN in it) counts by its bytes too, or it would change with every input.
pub fn unchanged<T: StateKind + Codec>(old: &T, new: &T) -> bool {
    match old.same_as(new) {
        Some(true) => true,
        Some(false) if new.same_as(new) == Some(true) => false,
        _ => old.to_bytes() == new.to_bytes(),
    }
}
pub trait EventKind: Kind<Shape = EventShape> {}
pub trait RequestKind: Kind<Shape = RequestShape> {
    type Reply: Send + 'static;
}

/// Fixed-cap byte encoder that enforces `limit` before growing its internal buffer.
/// Used by bounded family/state reads so cold manual `Codec` types whose `encoded_len()` is
/// `None` can stream bytes safely without allocating past the caller's byte budget.
pub struct BoundedEncoder {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedEncoder {
    pub fn with_limit(limit: usize) -> Self {
        Self { buf: Vec::new(), limit }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Pre-check and reserve `exact_extra` bytes strictly within `self.limit`.
    pub fn reserve_hint(&mut self, exact_extra: usize) -> Result<(), crate::CallError> {
        let needed = self
            .buf
            .len()
            .checked_add(exact_extra)
            .ok_or(crate::CallError::OutOfMemory)?;
        if needed > self.limit {
            return Err(crate::CallError::OutOfMemory);
        }
        if needed > self.buf.capacity() {
            let extra = needed.saturating_sub(self.buf.len());
            self.buf
                .try_reserve_exact(extra)
                .map_err(|_| crate::CallError::OutOfMemory)?;
        }
        Ok(())
    }

    /// Append `bytes`, returning `Err(CallError::OutOfMemory)` before growing past `self.limit`.
    pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), crate::CallError> {
        let needed = self
            .buf
            .len()
            .checked_add(bytes.len())
            .ok_or(crate::CallError::OutOfMemory)?;
        if needed > self.limit {
            return Err(crate::CallError::OutOfMemory);
        }
        if needed > self.buf.capacity() {
            let target = self.buf.capacity().saturating_mul(2).max(needed).min(self.limit);
            let extra = target.saturating_sub(self.buf.len());
            self.buf
                .try_reserve_exact(extra)
                .map_err(|_| crate::CallError::OutOfMemory)?;
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    pub fn write_u8(&mut self, v: u8) -> Result<(), crate::CallError> {
        self.write_bytes(&[v])
    }

    pub fn write_u32(&mut self, v: u32) -> Result<(), crate::CallError> {
        self.write_bytes(&v.to_le_bytes())
    }

    pub fn write_u64(&mut self, v: u64) -> Result<(), crate::CallError> {
        self.write_bytes(&v.to_le_bytes())
    }

    pub(crate) fn patch_u32(&mut self, offset: usize, v: u32) -> Result<(), crate::CallError> {
        let end = offset.checked_add(4).ok_or(crate::CallError::OutOfMemory)?;
        let dst = self.buf.get_mut(offset..end).ok_or(crate::CallError::OutOfMemory)?;
        dst.copy_from_slice(&v.to_le_bytes());
        Ok(())
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }
}

/// The language-neutral encoding: little-endian fixed-width numbers, u32-length-prefixed
/// bytes/strings, u32-count-prefixed lists, fields in declaration order.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not implement `funga_stroma::Codec`",
    label = "cannot be encoded/decoded across slots or module boundaries",
    note = "add `#[derive(Codec)]` to plain data helper structs/enums; actor/slot handles cannot be serialized or stored in state"
)]
pub trait Codec: Sized {
    /// Compile-time structural wire-shape fingerprint derived alongside `Codec`.
    /// `0` means unspecified (manual impl without a fingerprint).
    const SHAPE_FP: u64 = 0;
    /// True only for `Result<T, E>` (guards against nested `Result` request replies).
    const IS_RESULT_REPLY: bool = false;
    fn encode(&self, out: &mut Vec<u8>);
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError>;
    /// Exact encoded byte length computed without allocating, when known.
    /// Implemented for all built-in `Codec` types and generated automatically by `#[derive(Codec)]`.
    /// Manual `Codec` implementations may override this or [`Self::encode_bounded`]; if both are
    /// omitted, cold uncached bounded reads fail closed without allocating.
    fn encoded_len(&self) -> Option<usize> {
        None
    }
    /// Streaming bounded encoding enforcing `out.limit()` before allocating past it.
    ///
    /// Returns:
    /// - `Ok(true)` if encoded cleanly within `out.limit()`,
    /// - `Err(CallError::OutOfMemory)` if encoding would exceed `out.limit()`,
    /// - `Ok(false)` if this manual `Codec` provides neither `encoded_len` nor a streaming bounded encoder.
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        if let Some(n) = self.encoded_len() {
            out.reserve_hint(n)?;
            let mut tmp = Vec::new();
            tmp.try_reserve_exact(n).map_err(|_| crate::CallError::OutOfMemory)?;
            self.encode(&mut tmp);
            out.write_bytes(&tmp)?;
            return Ok(true);
        }
        Ok(false)
    }
    fn to_bytes(&self) -> Vec<u8> {
        let mut v = Vec::new();
        if let Some(n) = self.encoded_len() {
            let _ = v.try_reserve_exact(n);
        }
        self.encode(&mut v);
        v
    }
    fn from_bytes(b: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader { b, at: 0 };
        Self::decode(&mut r)
    }

    // The elements of a `Vec`, without its length: one by one, except for types like `u8` that can
    // be copied as a whole. `Vec<u8>` is what files, sockets and terminals pass on, so copying the
    // slice avoids per-byte calls. The encoded form is the same either way.
    #[doc(hidden)]
    fn encode_items(items: &[Self], out: &mut Vec<u8>) {
        for x in items {
            x.encode(out)
        }
    }
    #[doc(hidden)]
    fn encoded_items_len(items: &[Self]) -> Option<usize> {
        let mut total = 0usize;
        for x in items {
            total = total.checked_add(x.encoded_len()?)?;
        }
        Some(total)
    }
    #[doc(hidden)]
    fn encode_items_bounded(items: &[Self], out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        for x in items {
            if !x.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    #[doc(hidden)]
    fn decode_items(n: usize, r: &mut Reader<'_>) -> Result<Vec<Self>, DecodeError> {
        let sz = std::mem::size_of::<Self>();
        if sz == 0 {
            if n > (1 << 16) {
                return Err(DecodeError(format!("zero-sized Vec length {n} exceeds cap")));
            }
            let mut v = Vec::with_capacity(n);
            for _ in 0..n {
                v.push(Self::decode(r)?)
            }
            return Ok(v);
        }
        let rem = r.b.len().saturating_sub(r.at);
        let max_prealloc = (64 * 1024usize) / sz.max(1);
        let mut v = Vec::with_capacity(n.min(rem).min(max_prealloc));
        for _ in 0..n {
            v.push(Self::decode(r)?)
        }
        Ok(v)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(pub String);

pub struct Reader<'a> {
    pub b: &'a [u8],
    pub at: usize,
}
impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Reader { b, at: 0 }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .at
            .checked_add(n)
            .ok_or_else(|| DecodeError(format!("length overflow at {}", self.at)))?;
        let s = self
            .b
            .get(self.at..end)
            .ok_or_else(|| DecodeError(format!("short input: need {n} at {}", self.at)))?;
        self.at = end;
        Ok(s)
    }
}

macro_rules! num_codec {
    ($($t:ty => $tag:expr),* $(,)?) => {$(
        impl Codec for $t {
            const SHAPE_FP: u64 = fp_tag($tag);
            fn encode(&self, out: &mut Vec<u8>) { out.extend_from_slice(&self.to_le_bytes()); }
            fn encoded_len(&self) -> Option<usize> { Some(std::mem::size_of::<$t>()) }
            fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
                out.write_bytes(&self.to_le_bytes())?;
                Ok(true)
            }
            fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
                let b: [u8; std::mem::size_of::<$t>()] = r
                    .take(std::mem::size_of::<$t>())?
                    .try_into()
                    .map_err(|_| DecodeError("short numeric slice".into()))?;
                Ok(<$t>::from_le_bytes(b))
            }
        }
    )*};
}
impl Codec for u8 {
    const SHAPE_FP: u64 = fp_tag("prim:u8");
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(*self)
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(1)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u8(*self)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        r.take(1)?
            .first()
            .copied()
            .ok_or_else(|| DecodeError("short numeric slice".into()))
    }
    fn encode_items(items: &[Self], out: &mut Vec<u8>) {
        out.extend_from_slice(items)
    }
    fn encoded_items_len(items: &[Self]) -> Option<usize> {
        Some(items.len())
    }
    fn encode_items_bounded(items: &[Self], out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_bytes(items)?;
        Ok(true)
    }
    fn decode_items(n: usize, r: &mut Reader<'_>) -> Result<Vec<Self>, DecodeError> {
        Ok(r.take(n)?.to_vec())
    }
}
num_codec!(
    u16 => "prim:u16", u32 => "prim:u32", u64 => "prim:u64", u128 => "prim:u128",
    i8 => "prim:i8", i16 => "prim:i16", i32 => "prim:i32", i64 => "prim:i64", i128 => "prim:i128",
    f32 => "prim:f32", f64 => "prim:f64",
);
impl Codec for usize {
    const SHAPE_FP: u64 = fp_tag("prim:u64");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as u64).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(8)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u64(*self as u64)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        usize::try_from(u64::decode(r)?).map_err(|_| DecodeError("usize value overflows target pointer width".into()))
    }
}
impl Codec for isize {
    const SHAPE_FP: u64 = fp_tag("prim:i64");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as i64).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(8)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_bytes(&(*self as i64).to_le_bytes())?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        isize::try_from(i64::decode(r)?).map_err(|_| DecodeError("isize value overflows target pointer width".into()))
    }
}
impl Codec for char {
    const SHAPE_FP: u64 = fp_tag("prim:char");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as u32).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(4)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u32(*self as u32)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let code = u32::decode(r)?;
        char::from_u32(code).ok_or_else(|| DecodeError(format!("invalid char scalar 0x{code:x}")))
    }
}
impl<A: Codec> Codec for (A,) {
    const SHAPE_FP: u64 = fp_combine_1("tup:1", A::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        self.0.encode_bounded(out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?,))
    }
}
impl<A: Codec, B: Codec> Codec for (A, B) {
    const SHAPE_FP: u64 = fp_combine_2("tup:2", A::SHAPE_FP, B::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()?.checked_add(self.1.encoded_len()?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        Ok(self.0.encode_bounded(out)? && self.1.encode_bounded(out)?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?, B::decode(r)?))
    }
}
impl<A: Codec, B: Codec, C: Codec> Codec for (A, B, C) {
    const SHAPE_FP: u64 = fp_finish(fp_mix_u64(
        fp_mix_u64(fp_mix_u64(fp_mix_str(FP_OFFSET, "tup:3"), A::SHAPE_FP), B::SHAPE_FP),
        C::SHAPE_FP,
    ));
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
        self.2.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0
            .encoded_len()?
            .checked_add(self.1.encoded_len()?)?
            .checked_add(self.2.encoded_len()?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        Ok(self.0.encode_bounded(out)? && self.1.encode_bounded(out)? && self.2.encode_bounded(out)?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?, B::decode(r)?, C::decode(r)?))
    }
}
impl<A: Codec, B: Codec, C: Codec, D: Codec> Codec for (A, B, C, D) {
    const SHAPE_FP: u64 = fp_finish(fp_mix_u64(
        fp_mix_u64(
            fp_mix_u64(fp_mix_u64(fp_mix_str(FP_OFFSET, "tup:4"), A::SHAPE_FP), B::SHAPE_FP),
            C::SHAPE_FP,
        ),
        D::SHAPE_FP,
    ));
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
        self.2.encode(out);
        self.3.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0
            .encoded_len()?
            .checked_add(self.1.encoded_len()?)?
            .checked_add(self.2.encoded_len()?)?
            .checked_add(self.3.encoded_len()?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        Ok(self.0.encode_bounded(out)?
            && self.1.encode_bounded(out)?
            && self.2.encode_bounded(out)?
            && self.3.encode_bounded(out)?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?, B::decode(r)?, C::decode(r)?, D::decode(r)?))
    }
}
impl<T: Codec> Codec for Box<T> {
    const SHAPE_FP: u64 = T::SHAPE_FP;
    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        (**self).encoded_len()
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        (**self).encode_bounded(out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Box::new(T::decode(r)?))
    }
}
impl<T: Codec + Ord> Codec for std::collections::BTreeSet<T> {
    const SHAPE_FP: u64 = fp_combine_1("cont:btreeset", T::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        for v in self {
            v.encode(out);
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        let mut total = 4usize;
        for v in self {
            total = total.checked_add(v.encoded_len()?)?;
        }
        Some(total)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u32(self.len() as u32)?;
        for v in self {
            if !v.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let n = u32::decode(r)? as usize;
        if std::mem::size_of::<T>() == 0 && n > (1 << 16) {
            return Err(DecodeError(format!("zero-sized BTreeSet length {n} exceeds cap")));
        }
        let mut s = std::collections::BTreeSet::new();
        for _ in 0..n {
            s.insert(T::decode(r)?);
        }
        Ok(s)
    }
}
impl<T: Codec, const N: usize> Codec for [T; N] {
    const SHAPE_FP: u64 = fp_combine_2("cont:array", N as u64, T::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        for x in self {
            x.encode(out);
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        let mut total = 0usize;
        for x in self {
            total = total.checked_add(x.encoded_len()?)?;
        }
        Some(total)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        for x in self {
            if !x.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut v = Vec::with_capacity(N);
        for _ in 0..N {
            v.push(T::decode(r)?);
        }
        v.try_into().map_err(|_| DecodeError("array length mismatch".into()))
    }
}
impl<K: Codec + Ord, V: Codec> Codec for std::collections::BTreeMap<K, V> {
    const SHAPE_FP: u64 = fp_combine_2("cont:btreemap", K::SHAPE_FP, V::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        for (k, v) in self {
            k.encode(out);
            v.encode(out);
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        let mut total = 4usize;
        for (k, v) in self {
            total = total.checked_add(k.encoded_len()?)?.checked_add(v.encoded_len()?)?;
        }
        Some(total)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u32(self.len() as u32)?;
        for (k, v) in self {
            if !k.encode_bounded(out)? || !v.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let n = u32::decode(r)? as usize;
        if std::mem::size_of::<K>() == 0 && std::mem::size_of::<V>() == 0 && n > (1 << 16) {
            return Err(DecodeError(format!("zero-sized BTreeMap length {n} exceeds cap")));
        }
        let mut m = std::collections::BTreeMap::new();
        for _ in 0..n {
            m.insert(K::decode(r)?, V::decode(r)?);
        }
        Ok(m)
    }
}
impl Codec for bool {
    const SHAPE_FP: u64 = fp_tag("prim:bool");
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(*self as u8)
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(1)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u8(*self as u8)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(u8::decode(r)? != 0)
    }
}
impl Codec for String {
    const SHAPE_FP: u64 = fp_tag("prim:string");
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        out.extend_from_slice(self.as_bytes());
    }
    fn encoded_len(&self) -> Option<usize> {
        4usize.checked_add(self.len())
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u32(self.len() as u32)?;
        out.write_bytes(self.as_bytes())?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let n = u32::decode(r)? as usize;
        String::from_utf8(r.take(n)?.to_vec()).map_err(|e| DecodeError(e.to_string()))
    }
}
impl<T: Codec> Codec for Vec<T> {
    const SHAPE_FP: u64 = fp_combine_1("cont:vec", T::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        T::encode_items(self, out);
    }
    fn encoded_len(&self) -> Option<usize> {
        4usize.checked_add(T::encoded_items_len(self)?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_u32(self.len() as u32)?;
        T::encode_items_bounded(self, out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let n = u32::decode(r)? as usize;
        T::decode_items(n, r)
    }
}
impl<T: Codec> Codec for Option<T> {
    const SHAPE_FP: u64 = fp_combine_1("cont:option", T::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                v.encode(out)
            }
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        match self {
            None => Some(1),
            Some(v) => 1usize.checked_add(v.encoded_len()?),
        }
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        match self {
            None => {
                out.write_u8(0)?;
                Ok(true)
            }
            Some(v) => {
                out.write_u8(1)?;
                v.encode_bounded(out)
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        if u8::decode(r)? == 0 {
            Ok(None)
        } else {
            Ok(Some(T::decode(r)?))
        }
    }
}
impl<T: Codec, E: Codec> Codec for Result<T, E> {
    const SHAPE_FP: u64 = fp_combine_2("cont:result", T::SHAPE_FP, E::SHAPE_FP);
    const IS_RESULT_REPLY: bool = true;
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Ok(v) => {
                out.push(0);
                v.encode(out)
            }
            Err(e) => {
                out.push(1);
                e.encode(out)
            }
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        match self {
            Ok(v) => 1usize.checked_add(v.encoded_len()?),
            Err(e) => 1usize.checked_add(e.encoded_len()?),
        }
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        match self {
            Ok(v) => {
                out.write_u8(0)?;
                v.encode_bounded(out)
            }
            Err(e) => {
                out.write_u8(1)?;
                e.encode_bounded(out)
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        if u8::decode(r)? == 0 {
            Ok(Ok(T::decode(r)?))
        } else {
            Ok(Err(E::decode(r)?))
        }
    }
}
impl Codec for () {
    const SHAPE_FP: u64 = fp_tag("prim:unit");
    fn encode(&self, _: &mut Vec<u8>) {}
    fn encoded_len(&self) -> Option<usize> {
        Some(0)
    }
    fn encode_bounded(&self, _: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        Ok(true)
    }
    fn decode(_: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(())
    }
}

/// Raw bytes: the payload of a kind known only by name (e.g. one a WASM module defines).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Bytes(pub std::sync::Arc<[u8]>);
impl Bytes {
    pub fn new(v: Vec<u8>) -> Bytes {
        Bytes(v.into())
    }
    /// One copy straight into the shared buffer (no intermediate Vec).
    pub fn from_slice(b: &[u8]) -> Bytes {
        Bytes(std::sync::Arc::from(b))
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
impl Debug for Bytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Bytes({})", self.0.len())
    }
}
impl std::ops::Deref for Bytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.0
    }
}
impl std::borrow::Borrow<[u8]> for Bytes {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}
impl Codec for Bytes {
    const SHAPE_FP: u64 = fp_tag("prim:bytes");
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0)
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(self.0.len())
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, crate::CallError> {
        out.write_bytes(&self.0)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let rest = r.b.get(r.at..).unwrap_or_default();
        r.at = r.b.len();
        Ok(Bytes::new(rest.to_vec()))
    }
    fn to_bytes(&self) -> Vec<u8> {
        self.0.to_vec()
    }
}

/// Declare a kind. Examples:
/// `kind!(state Temp, "thermo/Temp@1", key = RoomId);`
/// `kind!(state Big, "x/Big@1", key = (), backing = Shared);`
/// `kind!(event Click, "ui/Click@1", key = ());`
/// `kind!(request AddNote, "notes/Add@1", key = (), reply = u64);`
#[macro_export]
macro_rules! kind {
    (state $t:ty, $name:expr, key = $k:ty) => { $crate::kind!(state $t, $name, key = $k, backing = Snapshot); };
    (state $t:ty, $name:expr, key = $k:ty, backing = Snapshot) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::StateShape; }
        impl $crate::kind::StateKind for $t { type Backing = $crate::chan::state::SnapshotB; }
    };
    (state $t:ty, $name:expr, key = $k:ty, backing = Shared) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::StateShape; }
        impl $crate::kind::StateKind for $t { type Backing = $crate::chan::state::SharedB; }
    };
    (event $t:ty, $name:expr, key = $k:ty) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::EventShape; }
        impl $crate::kind::EventKind for $t {}
    };
    (request $t:ty, $name:expr, key = $k:ty, reply = $r:ty) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::RequestShape; }
        impl $crate::kind::RequestKind for $t { type Reply = $r; }
    };
}

/// Implement [`Codec`] for a struct field by field, in declaration order.
#[macro_export]
macro_rules! record {
    ($t:ident { $($f:tt),* $(,)? }) => {
        impl $crate::kind::Codec for $t {
            fn encode(&self, out: &mut Vec<u8>) { $( $crate::kind::Codec::encode(&self.$f, out); )* }
            fn encoded_len(&self) -> Option<usize> {
                #[allow(unused_mut)]
                let mut total = 0usize;
                $( total = total.checked_add($crate::kind::Codec::encoded_len(&self.$f)?)?; )*
                Some(total)
            }
            fn encode_bounded(&self, out: &mut $crate::kind::BoundedEncoder) -> Result<bool, $crate::CallError> {
                $(
                    if !$crate::kind::Codec::encode_bounded(&self.$f, out)? {
                        return Ok(false);
                    }
                )*
                Ok(true)
            }
            fn decode(r: &mut $crate::kind::Reader<'_>) -> Result<Self, $crate::kind::DecodeError> {
                Ok($t { $( $f: $crate::kind::Codec::decode(r)?, )* })
            }
        }
    };
}
