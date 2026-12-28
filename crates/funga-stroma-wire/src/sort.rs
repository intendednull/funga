//! Order-preserving encoding for keys.
use crate::{Bytes, DecodeError, Reader};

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
        let mut items = r.buffer::<T>(N)?;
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
