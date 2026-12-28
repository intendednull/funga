//! Unified wire codec, keys, kind traits, and structured errors — identical public surface
//! on both native and `wasm32-unknown-unknown` targets.

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod inner {
    pub use funga_stroma_core::chan::request::{CallError, Overload, Refusal, RefusalReason};
    pub use funga_stroma_core::chan::state::{Cause, Meta, SharedB as SharedBacking, SnapshotB as SnapshotBacking};
    pub use funga_stroma_core::kind::{
        BoundedEncoder, Bytes, Codec, DecodeError, EventKind, EventShape, FP_OFFSET, FP_PRIME, Key as KeyType, Kind,
        Reader, RequestKind, RequestShape, ShapeTag, SortDecode, SortEncode, StateKind, StateShape,
        decode_sort_bytes_escaped, encode_sort_bytes_escaped, fp_combine_1, fp_combine_2, fp_finish, fp_kind,
        fp_mix_bytes, fp_mix_str, fp_mix_u8, fp_mix_u64, fp_tag,
    };
    pub use funga_stroma_core::slot::Status;
    pub use funga_stroma_core::system::{FamilyChange, FamilyChangeKind};
    pub use funga_stroma_core::{EventOverload, EventRecv};
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
mod inner {
    use std::collections::BTreeMap;
    use std::fmt::Debug;
    use std::hash::Hash;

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
            Self { b, at: 0 }
        }
        pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
            let end = self
                .at
                .checked_add(n)
                .ok_or_else(|| DecodeError("offset overflow".into()))?;
            let Some(s) = self.b.get(self.at..end) else {
                return Err(DecodeError(format!(
                    "short input: need {n} at {} (have {})",
                    self.at,
                    self.b.len().saturating_sub(self.at)
                )));
            };
            self.at = end;
            Ok(s)
        }
    }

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
        pub fn reserve_hint(&mut self, exact_extra: usize) -> Result<(), CallError> {
            let needed = self.buf.len().checked_add(exact_extra).ok_or(CallError::OutOfMemory)?;
            if needed > self.limit {
                return Err(CallError::OutOfMemory);
            }
            if needed > self.buf.capacity() {
                let extra = needed.saturating_sub(self.buf.len());
                self.buf.try_reserve_exact(extra).map_err(|_| CallError::OutOfMemory)?;
            }
            Ok(())
        }
        pub fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), CallError> {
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
        pub fn into_vec(self) -> Vec<u8> {
            self.buf
        }
    }

    #[diagnostic::on_unimplemented(
        message = "`{Self}` does not implement `funga_stroma::Codec`",
        label = "cannot be encoded/decoded across slots or module boundaries",
        note = "add `#[derive(Codec)]` to plain data helper structs/enums; actor/slot handles cannot be serialized or stored in state"
    )]
    pub trait Codec: Sized {
        const SHAPE_FP: u64 = 0;
        const IS_RESULT_REPLY: bool = false;
        fn encode(&self, out: &mut Vec<u8>);
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError>;
        fn encoded_len(&self) -> Option<usize> {
            None
        }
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
            let mut r = Reader::new(b);
            Self::decode(&mut r)
        }

        // The elements of a `Vec`, without its length: one by one, but for a type that can be copied as a whole. `Vec<u8>` is
        // what files, sockets and terminals pass on, and a call for every byte makes a debug build slow.
        // The encoded form is the same either way (`tests/bytes_codec.rs`).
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

    macro_rules! num_codec {
        ($($t:ty => $tag:expr),* $(,)?) => {$(
            impl Codec for $t {
                const SHAPE_FP: u64 = fp_tag($tag);
                fn encode(&self, out: &mut Vec<u8>) { out.extend_from_slice(&self.to_le_bytes()); }
                fn encoded_len(&self) -> Option<usize> { Some(std::mem::size_of::<$t>()) }
                fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
                    out.write_bytes(&self.to_le_bytes())?;
                    Ok(true)
                }
                fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
                    let arr = r
                        .take(std::mem::size_of::<$t>())?
                        .try_into()
                        .map_err(|_| DecodeError("short numeric value".into()))?;
                    Ok(<$t>::from_le_bytes(arr))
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
            usize::try_from(u64::decode(r)?)
                .map_err(|_| DecodeError("usize value overflows target pointer width".into()))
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
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            out.write_bytes(&(*self as i64).to_le_bytes())?;
            Ok(true)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            isize::try_from(i64::decode(r)?)
                .map_err(|_| DecodeError("isize value overflows target pointer width".into()))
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
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            out.write_u32(*self as u32)?;
            Ok(true)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            let code = u32::decode(r)?;
            char::from_u32(code).ok_or_else(|| DecodeError(format!("invalid char scalar 0x{code:x}")))
        }
    }
    impl Codec for bool {
        const SHAPE_FP: u64 = fp_tag("prim:bool");
        fn encode(&self, out: &mut Vec<u8>) {
            out.push(*self as u8);
        }
        fn encoded_len(&self) -> Option<usize> {
            Some(1)
        }
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            out.write_u8(*self as u8)?;
            Ok(true)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            let b = r
                .take(1)?
                .first()
                .copied()
                .ok_or_else(|| DecodeError("short bool".into()))?;
            Ok(b != 0)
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
        const SHAPE_FP: u64 = fp_combine_1("cont:option", T::SHAPE_FP);
        fn encode(&self, out: &mut Vec<u8>) {
            match self {
                None => out.push(0),
                Some(v) => {
                    out.push(1);
                    v.encode(out);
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
            let tag = r
                .take(1)?
                .first()
                .copied()
                .ok_or_else(|| DecodeError("short option tag".into()))?;
            if tag == 0 { Ok(None) } else { Ok(Some(T::decode(r)?)) }
        }
    }
    impl<T: Codec, E: Codec> Codec for Result<T, E> {
        const SHAPE_FP: u64 = fp_combine_2("cont:result", T::SHAPE_FP, E::SHAPE_FP);
        const IS_RESULT_REPLY: bool = true;
        fn encode(&self, out: &mut Vec<u8>) {
            match self {
                Ok(v) => {
                    out.push(0);
                    v.encode(out);
                }
                Err(e) => {
                    out.push(1);
                    e.encode(out);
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
            let tag = r
                .take(1)?
                .first()
                .copied()
                .ok_or_else(|| DecodeError("short result tag".into()))?;
            if tag == 0 {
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
    impl<A: Codec> Codec for (A,) {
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
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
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
    impl<K: Codec + Ord, V: Codec> Codec for BTreeMap<K, V> {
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
            if std::mem::size_of::<K>() == 0 && std::mem::size_of::<V>() == 0 && n > (1 << 16) {
                return Err(DecodeError(format!("zero-sized BTreeMap length {n} exceeds cap")));
            }
            let mut m = BTreeMap::new();
            for _ in 0..n {
                m.insert(K::decode(r)?, V::decode(r)?);
            }
            Ok(m)
        }
    }

    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
    pub struct Bytes(pub std::sync::Arc<[u8]>);
    impl Bytes {
        pub fn new(v: Vec<u8>) -> Bytes {
            Bytes(v.into())
        }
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
    impl Codec for Bytes {
        const SHAPE_FP: u64 = fp_tag("prim:bytes");
        fn encode(&self, out: &mut Vec<u8>) {
            out.extend_from_slice(&self.0);
        }
        fn encoded_len(&self) -> Option<usize> {
            Some(self.0.len())
        }
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            out.write_bytes(&self.0)?;
            Ok(true)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            let rest = r.b.get(r.at..).unwrap_or(&[]);
            r.at = r.b.len();
            Ok(Bytes::new(rest.to_vec()))
        }
    }

    /// Order-preserving, prefix-free, lossless byte encoding for keys.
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
        fn encode_sort(&self, _: &mut Vec<u8>) {}
    }
    impl SortDecode for () {
        fn decode_sort(_: &mut Reader<'_>) -> Result<Self, DecodeError> {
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
            String::from_utf8(decode_sort_bytes_escaped(r)?)
                .map_err(|e| DecodeError(format!("invalid UTF-8 in sort-encoded String: {e}")))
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
                    other => return Err(DecodeError(format!("invalid sort-encoded Vec tag 0x{other:02x}"))),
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
                    other => return Err(DecodeError(format!("invalid sort-encoded BTreeSet tag 0x{other:02x}"))),
                }
            }
        }
    }
    impl<K: SortEncode, V: SortEncode> SortEncode for BTreeMap<K, V> {
        fn encode_sort(&self, out: &mut Vec<u8>) {
            for (k, v) in self {
                out.push(0x01);
                k.encode_sort(out);
                v.encode_sort(out);
            }
            out.push(0x00);
        }
    }
    impl<K: SortDecode + Ord, V: SortDecode> SortDecode for BTreeMap<K, V> {
        fn decode_sort(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            let mut out = BTreeMap::new();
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
                    other => return Err(DecodeError(format!("invalid sort-encoded BTreeMap tag 0x{other:02x}"))),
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
        fp_finish(fp_mix_u64(fp_mix_str(FP_OFFSET, tag), a))
    }
    pub const fn fp_combine_2(tag: &str, a: u64, b: u64) -> u64 {
        fp_finish(fp_mix_u64(fp_mix_u64(fp_mix_str(FP_OFFSET, tag), a), b))
    }
    pub const fn fp_kind(shape: &str, key_fp: u64, val_fp: u64, reply_fp: u64) -> u64 {
        let h = fp_mix_str(FP_OFFSET, "stroma:kind:v1");
        let h = fp_mix_str(h, shape);
        let h = fp_mix_u64(h, key_fp);
        let h = fp_mix_u64(h, val_fp);
        let h = fp_mix_u64(h, reply_fp);
        fp_finish(h)
    }

    pub trait KeyType: Clone + Eq + Hash + Debug + Send + Sync + 'static {
        const IS_UNIT: bool = false;
        const KEY_FP: u64 = 0;
        fn encode_key(&self) -> Vec<u8>;
        fn encode_sort_key(&self) -> Vec<u8> {
            self.encode_key()
        }
        fn decode_key(b: &[u8]) -> Result<Self, DecodeError> {
            let _ = b;
            Err(DecodeError("key type does not implement decode_key".into()))
        }
    }

    macro_rules! impl_wasm_sort_key {
        ($($t:ty => $fp:expr),* $(,)?) => {$(
            impl KeyType for $t {
                const KEY_FP: u64 = fp_tag($fp);
                fn encode_key(&self) -> Vec<u8> { self.to_sort_bytes() }
                fn decode_key(b: &[u8]) -> Result<Self, DecodeError> { Self::from_sort_bytes(b) }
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
    impl_wasm_sort_key!(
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
    impl<K: KeyType + SortEncode + SortDecode + Ord, V: KeyType + SortEncode + SortDecode> KeyType for BTreeMap<K, V> {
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
    impl<
        A: KeyType + SortEncode + SortDecode,
        B: KeyType + SortEncode + SortDecode,
        C: KeyType + SortEncode + SortDecode,
    > KeyType for (A, B, C)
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

    pub struct StateShape;
    pub struct EventShape;
    pub struct RequestShape;
    pub trait ShapeTag: 'static {
        const TAG: &'static str;
        const ID: u32;
    }
    impl ShapeTag for StateShape {
        const TAG: &'static str = "state";
        const ID: u32 = 0;
    }
    impl ShapeTag for EventShape {
        const TAG: &'static str = "event";
        const ID: u32 = 1;
    }
    impl ShapeTag for RequestShape {
        const TAG: &'static str = "request";
        const ID: u32 = 2;
    }

    pub struct SnapshotBacking;
    pub struct SharedBacking;

    pub trait Kind: Send + Sync + 'static {
        const NAME: &'static str;
        const KIND_FP: u64 = 0;
        const PAYLOAD_TYPE: &'static str = "";
        const KEY_TYPE: &'static str = "";
        const REPLY_TYPE: &'static str = "";
        type Key: KeyType;
        type Shape: ShapeTag;
    }
    pub trait StateKind: Kind<Shape = StateShape> {
        type Backing: 'static;
        /// Whether the two are the same value; `None` if nobody can say (see `funga_stroma_core::StateKind::same_as`).
        fn same_as(&self, other: &Self) -> Option<bool> {
            let _ = other;
            None
        }
        /// The value once more (see `funga_stroma_core::StateKind::copied`). In a module nobody asks: there every handler reads its state back.
        fn copied(&self) -> Option<Self>
        where
            Self: Sized,
        {
            None
        }
    }
    pub trait EventKind: Kind<Shape = EventShape> {}
    pub trait RequestKind: Kind<Shape = RequestShape> {
        type Reply: Send + 'static;
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct Cause {
        pub origin: u64,
        pub version: u64,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    pub struct Instant(pub u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Meta {
        pub version: u64,
        pub at: Instant,
        pub cause: Option<Cause>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum FamilyChangeKind {
        Inserted,
        Updated,
        Removed,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct FamilyChange<K> {
        pub seq: u64,
        pub key: K,
        pub kind: FamilyChangeKind,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Status {
        Empty,
        Starting,
        Ready,
        Stopping,
        Stopped,
        Failed(String),
        Gone(String),
        WaitingForPermission(Vec<String>),
    }
    impl Codec for Status {
        const SHAPE_FP: u64 = fp_tag("stroma:Status:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            match self {
                Status::Empty => 0u8.encode(out),
                Status::Starting => 1u8.encode(out),
                Status::Ready => 2u8.encode(out),
                Status::Stopping => 3u8.encode(out),
                Status::Stopped => 4u8.encode(out),
                Status::Failed(s) => {
                    5u8.encode(out);
                    s.encode(out);
                }
                Status::Gone(s) => {
                    6u8.encode(out);
                    s.encode(out);
                }
                Status::WaitingForPermission(v) => {
                    7u8.encode(out);
                    v.encode(out);
                }
            }
        }
        fn encoded_len(&self) -> Option<usize> {
            match self {
                Status::Empty | Status::Starting | Status::Ready | Status::Stopping | Status::Stopped => Some(1),
                Status::Failed(s) | Status::Gone(s) => 1usize.checked_add(s.encoded_len()?),
                Status::WaitingForPermission(v) => 1usize.checked_add(v.encoded_len()?),
            }
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(Status::Empty),
                1 => Ok(Status::Starting),
                2 => Ok(Status::Ready),
                3 => Ok(Status::Stopping),
                4 => Ok(Status::Stopped),
                5 => Ok(Status::Failed(String::decode(r)?)),
                6 => Ok(Status::Gone(String::decode(r)?)),
                7 => Ok(Status::WaitingForPermission(Vec::<String>::decode(r)?)),
                t => Err(DecodeError(format!("unknown Status tag {t}"))),
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub enum RefusalReason {
        NoGrant,
        Revoked,
        RateLimited,
        NotOwner,
        PrivateSlot,
        ShapeFingerprintMismatch,
        UndeclaredSendTarget,
    }
    impl RefusalReason {
        pub fn as_str(self) -> &'static str {
            match self {
                RefusalReason::NoGrant => "no grant",
                RefusalReason::Revoked => "grant revoked",
                RefusalReason::RateLimited => "rate limited",
                RefusalReason::NotOwner => "not slot owner",
                RefusalReason::PrivateSlot => "private slot",
                RefusalReason::ShapeFingerprintMismatch => "shape fingerprint mismatch",
                RefusalReason::UndeclaredSendTarget => "undeclared send target",
            }
        }
    }
    impl std::fmt::Display for RefusalReason {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }
    impl Codec for RefusalReason {
        const SHAPE_FP: u64 = fp_tag("stroma:RefusalReason:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            let tag: u8 = match self {
                RefusalReason::NoGrant => 0,
                RefusalReason::Revoked => 1,
                RefusalReason::RateLimited => 2,
                RefusalReason::NotOwner => 3,
                RefusalReason::PrivateSlot => 4,
                RefusalReason::ShapeFingerprintMismatch => 5,
                RefusalReason::UndeclaredSendTarget => 6,
            };
            tag.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            Some(1)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(RefusalReason::NoGrant),
                1 => Ok(RefusalReason::Revoked),
                2 => Ok(RefusalReason::RateLimited),
                3 => Ok(RefusalReason::NotOwner),
                4 => Ok(RefusalReason::PrivateSlot),
                5 => Ok(RefusalReason::ShapeFingerprintMismatch),
                6 => Ok(RefusalReason::UndeclaredSendTarget),
                t => Err(DecodeError(format!("unknown RefusalReason tag {t}"))),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Refusal {
        pub target: String,
        pub direction: String,
        pub reason: RefusalReason,
        pub fix: String,
    }
    impl Refusal {
        pub fn new(
            target: impl Into<String>,
            direction: impl Into<String>,
            reason: RefusalReason,
            fix: impl Into<String>,
        ) -> Self {
            Self {
                target: target.into(),
                direction: direction.into(),
                reason,
                fix: fix.into(),
            }
        }
    }
    impl std::fmt::Display for Refusal {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "refused `{}` on `{}` ({}): {}",
                self.direction, self.target, self.reason, self.fix
            )
        }
    }
    impl Codec for Refusal {
        const SHAPE_FP: u64 = fp_tag("stroma:Refusal:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            self.target.encode(out);
            self.direction.encode(out);
            self.reason.encode(out);
            self.fix.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            self.target
                .encoded_len()?
                .checked_add(self.direction.encoded_len()?)?
                .checked_add(self.reason.encoded_len()?)?
                .checked_add(self.fix.encoded_len()?)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Refusal {
                target: String::decode(r)?,
                direction: String::decode(r)?,
                reason: RefusalReason::decode(r)?,
                fix: String::decode(r)?,
            })
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum CallError {
        Refused(Refusal),
        Full,
        DroppedOldest,
        Superseded,
        Crashed(String),
        NoReply,
        Deadline,
        Gone(String),
        DependencyMissing(String),
        Failed(String),
        Stopped,
        Decode(String),
        InvalidHandle,
        OutOfMemory,
    }
    impl CallError {
        pub fn is_refused(&self) -> bool {
            matches!(self, CallError::Refused(_))
        }
        pub fn refusal(&self) -> Option<&Refusal> {
            match self {
                CallError::Refused(r) => Some(r),
                _ => None,
            }
        }
    }
    impl std::fmt::Display for CallError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                CallError::Refused(r) => write!(f, "{r}"),
                CallError::Full => write!(f, "mailbox full: retry later or raise mailbox capacity"),
                CallError::DroppedOldest => write!(f, "message dropped (drop-oldest overload policy)"),
                CallError::Superseded => write!(f, "message superseded by a newer message with the same key"),
                CallError::Crashed(s) => write!(f, "handler crashed: {s}"),
                CallError::NoReply => write!(f, "handler finished without sending a reply"),
                CallError::Deadline => write!(f, "request deadline exceeded"),
                CallError::Gone(s) => write!(f, "slot removed: {s}"),
                CallError::DependencyMissing(s) => write!(f, "dependency has no value yet: {s}"),
                CallError::Failed(s) => write!(f, "handler error: {s}"),
                CallError::Stopped => write!(f, "actor stopped before completing the request"),
                CallError::Decode(s) => write!(f, "codec decode error: {s}"),
                CallError::InvalidHandle => write!(f, "invalid or stale slot handle (generation mismatch)"),
                CallError::OutOfMemory => write!(f, "memory budget exceeded"),
            }
        }
    }
    impl std::error::Error for CallError {}
    impl Codec for CallError {
        const SHAPE_FP: u64 = fp_tag("stroma:CallError:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            match self {
                CallError::Refused(r) => {
                    0u8.encode(out);
                    r.encode(out);
                }
                CallError::Full => {
                    1u8.encode(out);
                }
                CallError::DroppedOldest => {
                    2u8.encode(out);
                }
                CallError::Superseded => {
                    3u8.encode(out);
                }
                CallError::Crashed(s) => {
                    4u8.encode(out);
                    s.encode(out);
                }
                CallError::NoReply => {
                    5u8.encode(out);
                }
                CallError::Deadline => {
                    6u8.encode(out);
                }
                CallError::Gone(s) => {
                    7u8.encode(out);
                    s.encode(out);
                }
                CallError::DependencyMissing(s) => {
                    8u8.encode(out);
                    s.encode(out);
                }
                CallError::Failed(s) => {
                    9u8.encode(out);
                    s.encode(out);
                }
                CallError::Stopped => {
                    10u8.encode(out);
                }
                CallError::Decode(s) => {
                    11u8.encode(out);
                    s.encode(out);
                }
                CallError::InvalidHandle => {
                    12u8.encode(out);
                }
                CallError::OutOfMemory => {
                    13u8.encode(out);
                }
            }
        }
        fn encoded_len(&self) -> Option<usize> {
            match self {
                CallError::Refused(r) => 1usize.checked_add(r.encoded_len()?),
                CallError::Crashed(s)
                | CallError::Gone(s)
                | CallError::DependencyMissing(s)
                | CallError::Failed(s)
                | CallError::Decode(s) => 1usize.checked_add(s.encoded_len()?),
                CallError::Full
                | CallError::DroppedOldest
                | CallError::Superseded
                | CallError::NoReply
                | CallError::Deadline
                | CallError::Stopped
                | CallError::InvalidHandle
                | CallError::OutOfMemory => Some(1),
            }
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(CallError::Refused(Refusal::decode(r)?)),
                1 => Ok(CallError::Full),
                2 => Ok(CallError::DroppedOldest),
                3 => Ok(CallError::Superseded),
                4 => Ok(CallError::Crashed(String::decode(r)?)),
                5 => Ok(CallError::NoReply),
                6 => Ok(CallError::Deadline),
                7 => Ok(CallError::Gone(String::decode(r)?)),
                8 => Ok(CallError::DependencyMissing(String::decode(r)?)),
                9 => Ok(CallError::Failed(String::decode(r)?)),
                10 => Ok(CallError::Stopped),
                11 => Ok(CallError::Decode(String::decode(r)?)),
                12 => Ok(CallError::InvalidHandle),
                13 => Ok(CallError::OutOfMemory),
                t => Err(DecodeError(format!("unknown CallError tag {t}"))),
            }
        }
    }
}

pub use inner::*;

// Universal `Key`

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

/// Helper to get shape numeric ID on both native & wasm32.
pub fn shape_id<S: ShapeTag>() -> u32 {
    match S::TAG {
        "state" => 0,
        "event" => 1,
        "request" => 2,
        _ => 0,
    }
}

/// Compile-time marker proving a type holds plain data and never contains actor/slot handles
/// (`Read<S>`, `To<M>`, `Emit<E>`, `EventRead<E>`, `StateSlot<S>`, `ActorRef`, `PluginHandle`,
/// `FamilyHandle<S>`, `LogSlot<S>`, `LogRead<S>`). Enforced at compile time by `#[derive(State)]`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be stored inside a State: states hold plain data, never handles",
    label = "cannot live inside a State (handles like `To<M>`, `Read<S>`, `Emit<E>`, `StateSlot<S>`, or `ActorRef` are forbidden in State)",
    note = "store plain data or keys in State and wire handles directly through handler parameters or setup; a state is written out and read back for every handler, so what can only be moved in a message (`funga_stroma::MovedData`) has no place in it either"
)]
pub trait StateData {}

/// Marks a type that is good in a message as long as it is *moved*, and only then: a lock, a cell in an `Arc`, whatever two
/// copies must share. Its [`Codec`] cannot write it. It goes into a field of a `#[derive(Message)]` that says so,
///
/// ```ignore
/// #[derive(Message, Clone)]
/// struct Ask { what: String, #[moved] debt: Debt }
/// ```
///
/// and such a message is itself no [`StateData`], so that neither can be put into a state, where it would be another one after
/// each handler. A native message is moved to its handler; it is written out and read back where it goes to or comes from a
/// module, and for a handler that `declines_on` something. Send one of these to neither.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not known to be good for being moved in a message",
    label = "`#[moved]` is for a type that implements `funga_stroma::MovedData`",
    note = "leave `#[moved]` out for plain data; for a type of your own whose copies must share something, `impl funga_stroma::MovedData`"
)]
pub trait MovedData {}
impl<T: MovedData> MovedData for Option<T> {}
impl<T: MovedData> MovedData for Vec<T> {}
impl<T: MovedData> MovedData for Box<T> {}

macro_rules! impl_state_data_primitives {
    ($($t:ty),* $(,)?) => {$(
        impl StateData for $t {}
    )*};
}

impl_state_data_primitives!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64,
    String,
    Bytes,
    Key,
    CallError,
    Refusal,
    RefusalReason,
    Meta,
    Cause,
    Status,
    DecodeError,
    FamilyChangeKind,
);

impl<T: StateData> StateData for Option<T> {}
impl<T: StateData> StateData for Vec<T> {}
impl<T: StateData> StateData for Box<T> {}
impl<T: StateData, E: StateData> StateData for Result<T, E> {}
impl<K: StateData, V: StateData> StateData for std::collections::BTreeMap<K, V> {}
impl<T: StateData> StateData for std::collections::BTreeSet<T> {}
impl<K: StateData, V: StateData> StateData for std::collections::HashMap<K, V> {}
impl<T: StateData> StateData for std::collections::HashSet<T> {}
impl<T: StateData, const N: usize> StateData for [T; N] {}
impl<A: StateData> StateData for (A,) {}
impl<A: StateData, B: StateData> StateData for (A, B) {}
impl<A: StateData, B: StateData, C: StateData> StateData for (A, B, C) {}
impl<A: StateData, B: StateData, C: StateData, D: StateData> StateData for (A, B, C, D) {}
impl<K: StateData> StateData for FamilyChange<K> {}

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

impl StateData for TimeReading {}

/// Marker trait for `#[derive(State)]` outputs (local to `funga-stroma` so `Ret` can be implemented
/// cleanly for both `()` and every state type without coherence conflicts).
pub trait StateOut: StateKind + Codec + StateData {}

/// Unified marker trait for message (`#[derive(Message)]`) and event (`#[derive(Event)]`)
/// types that may arrive in `In<T>` or `Batch<T>`.
pub trait InKind: Kind + Codec {
    const IS_EVENT: bool;
}
