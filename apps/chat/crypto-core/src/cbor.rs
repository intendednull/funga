//! Strict RFC 8949 §4.2.1 deterministic CBOR encoder and decoder.
//!
//! Supported types:
//! - Major 0: unsigned integers (`u64`)
//! - Major 2: byte strings (`Vec<u8>`)
//! - Major 3: UTF-8 text strings (`String`)
//! - Major 4: arrays (`Vec<CborVal>`)
//! - Major 7: `false` (`0xf4`), `true` (`0xf5`), `null` (`0xf6`)
//!
//! Rejects:
//! - non-minimal integer and length widths
//! - negative integers (major 1), maps (major 5), tags (major 6), floats and unknown simples (major 7)
//! - indefinite-length encodings (additional info 31) and reserved additional info (28..=30)
//! - invalid UTF-8 in text strings
//! - trailing bytes, deep recursion (> 32), or excessive allocations (> 4 MiB).

/// Maximum nesting depth permitted during CBOR decoding.
pub const MAX_CBOR_DEPTH: usize = 32;
/// Maximum byte length permitted for any single decoded CBOR payload.
pub const MAX_CBOR_BYTES: usize = 4 * 1024 * 1024;
/// Maximum array length permitted during CBOR decoding.
pub const MAX_CBOR_ARRAY_LEN: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CborVal {
    Uint(u64),
    Bytes(Vec<u8>),
    Text(String),
    Array(Vec<CborVal>),
    Bool(bool),
    Null,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CborError {
    Truncated,
    TrailingBytes,
    NonCanonicalWidth,
    UnsupportedMajor(u8),
    UnsupportedSimple(u8),
    InvalidAdditional(u8),
    InvalidUtf8,
    DepthExceeded,
    TooLarge,
    TypeMismatch(&'static str),
    LengthMismatch { expected: usize, got: usize },
}

impl core::fmt::Display for CborError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Truncated => write!(f, "CBOR input truncated"),
            Self::TrailingBytes => write!(f, "CBOR trailing bytes after top-level item"),
            Self::NonCanonicalWidth => write!(f, "CBOR non-canonical integer width"),
            Self::UnsupportedMajor(m) => write!(f, "CBOR unsupported major type {m}"),
            Self::UnsupportedSimple(s) => write!(f, "CBOR unsupported simple/float value 0x{s:02x}"),
            Self::InvalidAdditional(a) => write!(f, "CBOR invalid additional info {a}"),
            Self::InvalidUtf8 => write!(f, "CBOR text string is not valid UTF-8"),
            Self::DepthExceeded => write!(f, "CBOR nesting depth exceeded"),
            Self::TooLarge => write!(f, "CBOR payload exceeds size/element limit"),
            Self::TypeMismatch(msg) => write!(f, "CBOR schema mismatch: {msg}"),
            Self::LengthMismatch { expected, got } => {
                write!(f, "CBOR length mismatch: expected {expected}, got {got}")
            }
        }
    }
}

fn encode_head(out: &mut Vec<u8>, major: u8, val: u64) {
    let mt = major << 5;
    if val <= 23 {
        out.push(mt | (val as u8));
    } else if val <= u64::from(u8::MAX) {
        out.push(mt | 24);
        out.push(val as u8);
    } else if val <= u64::from(u16::MAX) {
        out.push(mt | 25);
        out.extend_from_slice(&(val as u16).to_be_bytes());
    } else if val <= u64::from(u32::MAX) {
        out.push(mt | 26);
        out.extend_from_slice(&(val as u32).to_be_bytes());
    } else {
        out.push(mt | 27);
        out.extend_from_slice(&val.to_be_bytes());
    }
}

pub fn encode_cbor_into(val: &CborVal, out: &mut Vec<u8>) {
    match val {
        CborVal::Uint(n) => encode_head(out, 0, *n),
        CborVal::Bytes(b) => {
            encode_head(out, 2, b.len() as u64);
            out.extend_from_slice(b);
        }
        CborVal::Text(s) => {
            encode_head(out, 3, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        CborVal::Array(items) => {
            encode_head(out, 4, items.len() as u64);
            for item in items {
                encode_cbor_into(item, out);
            }
        }
        CborVal::Bool(false) => out.push(0xf4),
        CborVal::Bool(true) => out.push(0xf5),
        CborVal::Null => out.push(0xf6),
    }
}

pub fn encode_cbor(val: &CborVal) -> Vec<u8> {
    let mut out = Vec::new();
    encode_cbor_into(val, &mut out);
    out
}

struct CborReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> CborReader<'a> {
    fn read_byte(&mut self) -> Result<u8, CborError> {
        let b = *self.buf.get(self.pos).ok_or(CborError::Truncated)?;
        self.pos = self.pos.saturating_add(1);
        Ok(b)
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], CborError> {
        let end = self.pos.checked_add(len).ok_or(CborError::TooLarge)?;
        let slice = self.buf.get(self.pos..end).ok_or(CborError::Truncated)?;
        self.pos = end;
        Ok(slice)
    }

    fn read_uint_arg(&mut self, addl: u8) -> Result<u64, CborError> {
        match addl {
            0..=23 => Ok(u64::from(addl)),
            24 => {
                let v = self.read_byte()?;
                if v < 24 {
                    return Err(CborError::NonCanonicalWidth);
                }
                Ok(u64::from(v))
            }
            25 => {
                let s = self.read_slice(2)?;
                let mut arr = [0u8; 2];
                arr.copy_from_slice(s);
                let v = u16::from_be_bytes(arr);
                if v <= u16::from(u8::MAX) {
                    return Err(CborError::NonCanonicalWidth);
                }
                Ok(u64::from(v))
            }
            26 => {
                let s = self.read_slice(4)?;
                let mut arr = [0u8; 4];
                arr.copy_from_slice(s);
                let v = u32::from_be_bytes(arr);
                if v <= u32::from(u16::MAX) {
                    return Err(CborError::NonCanonicalWidth);
                }
                Ok(u64::from(v))
            }
            27 => {
                let s = self.read_slice(8)?;
                let mut arr = [0u8; 8];
                arr.copy_from_slice(s);
                let v = u64::from_be_bytes(arr);
                if v <= u64::from(u32::MAX) {
                    return Err(CborError::NonCanonicalWidth);
                }
                Ok(v)
            }
            other => Err(CborError::InvalidAdditional(other)),
        }
    }

    fn decode_item(&mut self, depth: usize) -> Result<CborVal, CborError> {
        if depth > MAX_CBOR_DEPTH {
            return Err(CborError::DepthExceeded);
        }
        let head = self.read_byte()?;
        let major = head >> 5;
        let addl = head & 0x1f;
        match major {
            0 => Ok(CborVal::Uint(self.read_uint_arg(addl)?)),
            2 => {
                let len_u64 = self.read_uint_arg(addl)?;
                let len = usize::try_from(len_u64).map_err(|_| CborError::TooLarge)?;
                if len > MAX_CBOR_BYTES {
                    return Err(CborError::TooLarge);
                }
                let s = self.read_slice(len)?;
                Ok(CborVal::Bytes(s.to_vec()))
            }
            3 => {
                let len_u64 = self.read_uint_arg(addl)?;
                let len = usize::try_from(len_u64).map_err(|_| CborError::TooLarge)?;
                if len > MAX_CBOR_BYTES {
                    return Err(CborError::TooLarge);
                }
                let s = self.read_slice(len)?;
                let text = core::str::from_utf8(s).map_err(|_| CborError::InvalidUtf8)?;
                Ok(CborVal::Text(text.to_string()))
            }
            4 => {
                let len_u64 = self.read_uint_arg(addl)?;
                let len = usize::try_from(len_u64).map_err(|_| CborError::TooLarge)?;
                if len > MAX_CBOR_ARRAY_LEN {
                    return Err(CborError::TooLarge);
                }
                let remaining = self.buf.len().saturating_sub(self.pos);
                if len > remaining {
                    return Err(CborError::Truncated);
                }
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(self.decode_item(depth.saturating_add(1))?);
                }
                Ok(CborVal::Array(items))
            }
            7 => match head {
                0xf4 => Ok(CborVal::Bool(false)),
                0xf5 => Ok(CborVal::Bool(true)),
                0xf6 => Ok(CborVal::Null),
                other => Err(CborError::UnsupportedSimple(other)),
            },
            other => Err(CborError::UnsupportedMajor(other)),
        }
    }
}

pub fn decode_cbor(bytes: &[u8]) -> Result<CborVal, CborError> {
    if bytes.len() > MAX_CBOR_BYTES {
        return Err(CborError::TooLarge);
    }
    let mut r = CborReader { buf: bytes, pos: 0 };
    let val = r.decode_item(0)?;
    if r.pos != bytes.len() {
        return Err(CborError::TrailingBytes);
    }
    Ok(val)
}

// Schema extraction helpers

impl CborVal {
    pub fn as_u64(&self) -> Result<u64, CborError> {
        match self {
            Self::Uint(n) => Ok(*n),
            _ => Err(CborError::TypeMismatch("expected uint")),
        }
    }

    pub fn as_bool(&self) -> Result<bool, CborError> {
        match self {
            Self::Bool(b) => Ok(*b),
            _ => Err(CborError::TypeMismatch("expected bool")),
        }
    }

    pub fn as_str(&self) -> Result<&str, CborError> {
        match self {
            Self::Text(s) => Ok(s.as_str()),
            _ => Err(CborError::TypeMismatch("expected tstr")),
        }
    }

    pub fn as_bytes(&self) -> Result<&[u8], CborError> {
        match self {
            Self::Bytes(b) => Ok(b.as_slice()),
            _ => Err(CborError::TypeMismatch("expected bstr")),
        }
    }

    pub fn as_bstr32(&self) -> Result<[u8; 32], CborError> {
        let b = self.as_bytes()?;
        if b.len() != 32 {
            return Err(CborError::LengthMismatch {
                expected: 32,
                got: b.len(),
            });
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(b);
        Ok(out)
    }

    pub fn as_bstr64(&self) -> Result<[u8; 64], CborError> {
        let b = self.as_bytes()?;
        if b.len() != 64 {
            return Err(CborError::LengthMismatch {
                expected: 64,
                got: b.len(),
            });
        }
        let mut out = [0u8; 64];
        out.copy_from_slice(b);
        Ok(out)
    }

    pub fn as_array(&self) -> Result<&[CborVal], CborError> {
        match self {
            Self::Array(a) => Ok(a.as_slice()),
            _ => Err(CborError::TypeMismatch("expected array")),
        }
    }

    pub fn as_array_exact(&self, expected: usize) -> Result<&[CborVal], CborError> {
        let a = self.as_array()?;
        if a.len() != expected {
            return Err(CborError::LengthMismatch { expected, got: a.len() });
        }
        Ok(a)
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}
