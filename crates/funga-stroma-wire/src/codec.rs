//! Values shared by a module and its host.
use crate::{CallError, FP_OFFSET, fp_combine_1, fp_combine_2, fp_finish, fp_mix_str, fp_mix_u64, fp_tag};
use std::fmt::Debug;

/// Fixed-cap byte encoder that enforces `limit` before growing its internal buffer.
/// Used by bounded family/state reads so cold manual `Codec` types whose `encoded_len()` is
/// `None` can stream bytes safely without allocating past the caller's byte budget.
pub struct BoundedEncoder {
    buf: Vec<u8>,
    limit: usize,
    // For a streaming codec without an exact length, count its writes without keeping them.
    counted: Option<usize>,
}

impl BoundedEncoder {
    pub fn with_limit(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
            counted: None,
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn len(&self) -> usize {
        self.counted.unwrap_or(self.buf.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Pre-check and reserve `exact_extra` bytes strictly within `self.limit`.
    pub fn reserve_hint(&mut self, exact_extra: usize) -> Result<(), CallError> {
        let needed = self.buf.len().checked_add(exact_extra).ok_or(CallError::OutOfMemory)?;
        if needed > self.limit {
            return Err(CallError::OutOfMemory);
        }
        if self.counted.is_some() {
            return Ok(());
        }
        if needed > self.buf.capacity() {
            let extra = needed.saturating_sub(self.buf.len());
            self.buf.try_reserve_exact(extra).map_err(|_| CallError::OutOfMemory)?;
        }
        Ok(())
    }

    /// Append `bytes`, returning `Err(CallError::OutOfMemory)` before growing past `self.limit`.
    pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), CallError> {
        if let Some(total) = &mut self.counted {
            *total = total.checked_add(bytes.len()).ok_or(CallError::OutOfMemory)?;
            return Ok(());
        }
        let needed = self.buf.len().checked_add(bytes.len()).ok_or(CallError::OutOfMemory)?;
        if needed > self.limit {
            return Err(CallError::OutOfMemory);
        }
        if needed > self.buf.capacity() {
            let target = self.buf.capacity().saturating_mul(2).max(needed).min(self.limit);
            let extra = target.saturating_sub(self.buf.len());
            self.buf.try_reserve_exact(extra).map_err(|_| CallError::OutOfMemory)?;
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    pub fn write_u8(&mut self, v: u8) -> Result<(), CallError> {
        self.write_bytes(&[v])
    }

    pub fn write_u32(&mut self, v: u32) -> Result<(), CallError> {
        self.write_bytes(&v.to_le_bytes())
    }

    pub fn write_u64(&mut self, v: u64) -> Result<(), CallError> {
        self.write_bytes(&v.to_le_bytes())
    }

    /// Fill in a length after writing a value with an unknown encoded size.
    #[doc(hidden)]
    pub fn patch_u32(&mut self, offset: usize, v: u32) -> Result<(), CallError> {
        let end = offset.checked_add(4).ok_or(CallError::OutOfMemory)?;
        if matches!(self.counted,Some(n) if n>=end) {
            return Ok(());
        }
        let dst = self.buf.get_mut(offset..end).ok_or(CallError::OutOfMemory)?;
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
    /// Lower bound for one encoded value. A manual codec may consume no bytes.
    #[doc(hidden)]
    const MIN_BYTES: usize = 0;
    /// A value that can only travel intact between native handlers.
    #[doc(hidden)]
    const MOVED: bool = false;
    /// Charge a native message without serializing a moved field.
    #[doc(hidden)]
    fn message_size(&self) -> Option<usize> {
        self.encoded_len().or_else(|| {
            let mut counter = BoundedEncoder {
                buf: Vec::new(),
                limit: usize::MAX,
                counted: Some(0),
            };
            self.encode_bounded(&mut counter).ok()?.then(|| counter.len())
        })
    }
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        if let Some(n) = self.encoded_len() {
            out.reserve_hint(n)?;
            let mut tmp = Vec::new();
            tmp.try_reserve_exact(n).map_err(|_| CallError::OutOfMemory)?;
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
    fn encode_items_bounded(items: &[Self], out: &mut BoundedEncoder) -> Result<bool, CallError> {
        for x in items {
            if !x.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    #[doc(hidden)]
    fn decode_items(n: usize, r: &mut Reader<'_>) -> Result<Vec<Self>, DecodeError> {
        r.check_count::<Self>(n, "Vec")?;
        std::alloc::Layout::array::<Self>(n).map_err(|_| DecodeError("Vec size overflow".into()))?;
        let mut v = r.buffer::<Self>(n)?;
        for _ in 0..n {
            v.push(r.entry::<Self>(n)?);
        }
        Ok(v)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(pub String);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for DecodeError {}
pub struct Reader<'a> {
    pub b: &'a [u8],
    pub at: usize,
}
impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Reader { b, at: 0 }
    }
    // A count alone must not drive allocations or an unbounded loop. Some values
    // (including Box<()> and empty Bytes) have a nonzero size in memory but no bytes on the wire.
    fn check_count<T: Codec>(&self, n: usize, name: &str) -> Result<(), DecodeError> {
        let remaining = self.b.len().saturating_sub(self.at);
        if std::mem::size_of::<T>() == 0 && n > (1 << 16) {
            return Err(DecodeError(format!("zero-sized {name} length {n} exceeds cap")));
        }
        if T::MIN_BYTES == 0 {
            if n > remaining.max(1 << 16) {
                return Err(DecodeError(format!("{name} length {n} exceeds input budget")));
            }
        } else if n.saturating_mul(T::MIN_BYTES) > remaining {
            return Err(DecodeError(format!("short input for {n} entries of {name}")));
        }
        Ok(())
    }

    // Unread bytes may belong to later fields. A large collection cannot
    // repeatedly count those same bytes as evidence that its items fit.
    fn entry<T: Codec>(&mut self, count: usize) -> Result<T, DecodeError> {
        let start = self.at;
        let value = T::decode(self)?;
        if T::MIN_BYTES == 0 && count > (1 << 16) && self.at <= start {
            return Err(DecodeError("empty entry in oversized collection".into()));
        }
        Ok(value)
    }

    // Limit speculation to 64 KiB even when many items could fit in the input.
    pub(crate) fn buffer<T>(&self, n: usize) -> Result<Vec<T>, DecodeError> {
        let remaining = self.b.len().saturating_sub(self.at);
        let cap = (64 * 1024) / std::mem::size_of::<T>().max(1);
        let mut items = Vec::new();
        items
            .try_reserve_exact(n.min(remaining).min(cap))
            .map_err(|_| DecodeError("allocation failed".into()))?;
        Ok(items)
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
            const MIN_BYTES: usize = std::mem::size_of::<$t>();
            fn encode(&self, out: &mut Vec<u8>) { out.extend_from_slice(&self.to_le_bytes()); }
            fn encoded_len(&self) -> Option<usize> { Some(std::mem::size_of::<$t>()) }
            fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    const MIN_BYTES: usize = 1;
    const SHAPE_FP: u64 = fp_tag("prim:u8");
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(*self)
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(1)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    fn encode_items_bounded(items: &[Self], out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    const MIN_BYTES: usize = 8;
    const SHAPE_FP: u64 = fp_tag("prim:u64");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as u64).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(8)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_u64(*self as u64)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        usize::try_from(u64::decode(r)?).map_err(|_| DecodeError("usize value overflows target pointer width".into()))
    }
}
impl Codec for isize {
    const MIN_BYTES: usize = 8;
    const SHAPE_FP: u64 = fp_tag("prim:i64");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as i64).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(8)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_bytes(&(*self as i64).to_le_bytes())?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        isize::try_from(i64::decode(r)?).map_err(|_| DecodeError("isize value overflows target pointer width".into()))
    }
}
impl Codec for char {
    const MIN_BYTES: usize = 4;
    const SHAPE_FP: u64 = fp_tag("prim:char");
    fn encode(&self, out: &mut Vec<u8>) {
        (*self as u32).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(4)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_u32(*self as u32)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let code = u32::decode(r)?;
        char::from_u32(code).ok_or_else(|| DecodeError(format!("invalid char scalar 0x{code:x}")))
    }
}
impl<A: Codec> Codec for (A,) {
    const MIN_BYTES: usize = A::MIN_BYTES;
    const SHAPE_FP: u64 = fp_combine_1("tup:1", A::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        self.0.encode_bounded(out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?,))
    }
}
impl<A: Codec, B: Codec> Codec for (A, B) {
    const MIN_BYTES: usize = A::MIN_BYTES.saturating_add(B::MIN_BYTES);
    const SHAPE_FP: u64 = fp_combine_2("tup:2", A::SHAPE_FP, B::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
        self.1.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()?.checked_add(self.1.encoded_len()?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        Ok(self.0.encode_bounded(out)? && self.1.encode_bounded(out)?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?, B::decode(r)?))
    }
}
impl<A: Codec, B: Codec, C: Codec> Codec for (A, B, C) {
    const MIN_BYTES: usize = A::MIN_BYTES.saturating_add(B::MIN_BYTES).saturating_add(C::MIN_BYTES);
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        Ok(self.0.encode_bounded(out)? && self.1.encode_bounded(out)? && self.2.encode_bounded(out)?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok((A::decode(r)?, B::decode(r)?, C::decode(r)?))
    }
}
impl<A: Codec, B: Codec, C: Codec, D: Codec> Codec for (A, B, C, D) {
    const MIN_BYTES: usize = A::MIN_BYTES
        .saturating_add(B::MIN_BYTES)
        .saturating_add(C::MIN_BYTES)
        .saturating_add(D::MIN_BYTES);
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    const MIN_BYTES: usize = T::MIN_BYTES;
    const SHAPE_FP: u64 = T::SHAPE_FP;
    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        (**self).encoded_len()
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        (**self).encode_bounded(out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Box::new(T::decode(r)?))
    }
}
impl<T: Codec + Ord> Codec for std::collections::BTreeSet<T> {
    const MIN_BYTES: usize = 4;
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
        r.check_count::<T>(n, "BTreeSet")?;
        let mut s = std::collections::BTreeSet::new();
        for _ in 0..n {
            s.insert(r.entry::<T>(n)?);
        }
        Ok(s)
    }
}
impl<T: Codec, const N: usize> Codec for [T; N] {
    const MIN_BYTES: usize = T::MIN_BYTES.saturating_mul(N);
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        for x in self {
            if !x.encode_bounded(out)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut v = r.buffer::<T>(N)?;
        for _ in 0..N {
            v.push(T::decode(r)?);
        }
        v.try_into().map_err(|_| DecodeError("array length mismatch".into()))
    }
}
impl<K: Codec + Ord, V: Codec> Codec for std::collections::BTreeMap<K, V> {
    const MIN_BYTES: usize = 4;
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
        r.check_count::<(K, V)>(n, "BTreeMap")?;
        let mut m = std::collections::BTreeMap::new();
        for _ in 0..n {
            let (key, value) = r.entry::<(K, V)>(n)?;
            m.insert(key, value);
        }
        Ok(m)
    }
}
impl Codec for bool {
    const MIN_BYTES: usize = 1;
    const SHAPE_FP: u64 = fp_tag("prim:bool");
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(*self as u8)
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(1)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_u8(*self as u8)?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(u8::decode(r)? != 0)
    }
}
impl Codec for String {
    const MIN_BYTES: usize = 4;
    const SHAPE_FP: u64 = fp_tag("prim:string");
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        out.extend_from_slice(self.as_bytes());
    }
    fn encoded_len(&self) -> Option<usize> {
        4usize.checked_add(self.len())
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    const MIN_BYTES: usize = 4;
    const SHAPE_FP: u64 = fp_combine_1("cont:vec", T::SHAPE_FP);
    fn encode(&self, out: &mut Vec<u8>) {
        (self.len() as u32).encode(out);
        T::encode_items(self, out);
    }
    fn encoded_len(&self) -> Option<usize> {
        4usize.checked_add(T::encoded_items_len(self)?)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_u32(self.len() as u32)?;
        T::encode_items_bounded(self, out)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let n = u32::decode(r)? as usize;
        T::decode_items(n, r)
    }
}
impl<T: Codec> Codec for Option<T> {
    const MIN_BYTES: usize = 1;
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    const MIN_BYTES: usize = 1;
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    fn encode_bounded(&self, _: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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

/// Combined reading of the monotonic clock (never goes backwards; drives timers and timeouts)
/// and wall-clock time (time of day since Unix epoch; may jump forward or backward).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimeReading {
    /// Monotonic clock reading in nanoseconds (strictly non-decreasing).
    pub monotonic_ns: u64,
    /// Wall-clock reading in nanoseconds since the Unix epoch (1970-01-01T00:00:00Z).
    pub wall_ns: i64,
}

impl TimeReading {
    /// Wall-clock reading truncated to whole milliseconds since the Unix epoch.
    pub fn wall_ms(self) -> i64 {
        self.wall_ns.div_euclid(1_000_000)
    }
    /// Monotonic reading truncated to whole milliseconds.
    pub fn monotonic_ms(self) -> u64 {
        self.monotonic_ns / 1_000_000
    }
}

impl Codec for TimeReading {
    const MIN_BYTES: usize = 16;
    const SHAPE_FP: u64 = fp_tag("stroma:TimeReading:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        self.monotonic_ns.encode(out);
        self.wall_ns.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(16)
    }
    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        out.write_u64(self.monotonic_ns)?;
        out.write_bytes(&self.wall_ns.to_le_bytes())?;
        Ok(true)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            monotonic_ns: u64::decode(r)?,
            wall_ns: i64::decode(r)?,
        })
    }
}
