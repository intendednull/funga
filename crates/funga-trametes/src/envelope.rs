//! Stored values with their kind and version around them, so that what can't be read is never taken for nothing.
//!
//! An envelope is `FTSV | format u16 | kind | version u32 | value | crc32c of all that`, little-endian. The kind and the value are encoded
//! as a string and as bytes, their length first.

use crate::checksum::crc32c;
use crate::messages::Get;
use funga_stroma::{CallError, Codec, DecodeError, Reader, StateKind, To};

const MAGIC: [u8; 4] = *b"FTSV";
const FORMAT_VERSION: u16 = 1;
const HEADER_LEN: usize = 6;

/// Why a stored value could not be had. None of these means that there is none.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum StoreError {
    /// It is there, and damaged or not of this kind.
    Undecodable { key: String, kind: String, detail: String },
    /// It is whole and of this kind, but of another version.
    VersionMismatch {
        key: String,
        kind: String,
        expected: u32,
        found: u32,
    },
    /// The store did not give it: no permission, gone, too late, or an error of its own.
    Backend(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Undecodable { key, kind, detail } => {
                write!(f, "the value of `{kind}` stored under `{key}` can't be read: {detail}")
            }
            Self::VersionMismatch {
                key,
                kind,
                expected,
                found,
            } => write!(
                f,
                "the value of `{kind}` stored under `{key}` has version {found}, and {expected} is read here"
            ),
            Self::Backend(detail) => write!(f, "the store failed: {detail}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<CallError> for StoreError {
    fn from(e: CallError) -> Self {
        Self::Backend(e.to_string())
    }
}

/// `"app/Identity@2"` as `("app/Identity", 2)`. A name without a version has version 1.
pub(crate) fn kind_and_version(name: &str) -> (&str, u32) {
    match name.rsplit_once('@') {
        Some((kind, version)) if !kind.is_empty() => version.parse().map_or((name, 1), |v| (kind, v)),
        _ => (name, 1),
    }
}

/// `value` in an envelope with the kind and version of `S`.
pub fn encode_versioned<S: StateKind + Codec>(value: &S) -> Vec<u8> {
    let (kind, version) = kind_and_version(S::NAME);
    encode_tagged(kind, version, value)
}

/// `value` in an envelope with this kind and version: for data that is no state, and for tests that need an old version.
pub fn encode_tagged<T: Codec>(kind: &str, version: u32, value: &T) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    kind.to_owned().encode(&mut out);
    version.encode(&mut out);
    value.to_bytes().encode(&mut out);
    let sum = crc32c(&[&out]);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

/// The value in an envelope that [`encode_versioned`] wrote. `key` is only named in the error.
pub fn decode_versioned<S: StateKind + Codec>(key: &str, bytes: &[u8]) -> Result<S, StoreError> {
    let (kind, version) = kind_and_version(S::NAME);
    decode_tagged(key, bytes, kind, version)
}

/// As [`decode_versioned`], but stops the module as failed if the value can't be read, as [`read_versioned`] does.
pub fn decode_versioned_or_halt<S: StateKind + Codec>(key: &str, bytes: &[u8]) -> Result<S, StoreError> {
    decode_versioned(key, bytes).inspect_err(halt)
}

/// The value in an envelope, if it has this kind and version.
pub fn decode_tagged<T: Codec>(key: &str, bytes: &[u8], kind: &str, version: u32) -> Result<T, StoreError> {
    let undecodable = |detail: String| StoreError::Undecodable {
        key: key.to_owned(),
        kind: format!("{kind}@{version}"),
        detail,
    };
    let Some(envelope) = bytes.strip_prefix(&MAGIC) else {
        return Err(undecodable("it is in no envelope, or damaged at its start".into()));
    };
    match envelope.first_chunk::<2>().map(|v| u16::from_le_bytes(*v)) {
        Some(FORMAT_VERSION) => {}
        // Before the checksum, so that a later format is not called damage.
        Some(other) => {
            return Err(undecodable(format!(
                "its envelope has format {other}, and {FORMAT_VERSION} is read here"
            )));
        }
        None => return Err(undecodable("it is cut short".into())),
    }
    let Some((body, sum)) = bytes.split_last_chunk::<4>() else {
        return Err(undecodable("it is cut short".into()));
    };
    if crc32c(&[body]) != u32::from_le_bytes(*sum) {
        return Err(undecodable("its checksum is wrong".into()));
    }
    let mut r = Reader::new(body.get(HEADER_LEN..).unwrap_or_default());
    let mut fields = || -> Result<_, DecodeError> {
        Ok((
            String::decode(&mut r)?,
            u32::decode(&mut r)?,
            Vec::<u8>::decode(&mut r)?,
        ))
    };
    let (found_kind, found, payload) =
        fields().map_err(|e| undecodable(format!("its envelope is damaged: {}", e.0)))?;
    if r.at < r.b.len() {
        return Err(undecodable("its envelope has bytes left over".into()));
    }
    if found_kind != kind {
        return Err(undecodable(format!("it is a `{found_kind}`")));
    }
    if found != version {
        return Err(StoreError::VersionMismatch {
            key: key.to_owned(),
            kind: format!("{kind}@{version}"),
            expected: version,
            found,
        });
    }
    let mut r = Reader::new(&payload);
    let value = T::decode(&mut r).map_err(|e| undecodable(e.0))?;
    if r.at < r.b.len() {
        return Err(undecodable("it has bytes left over".into()));
    }
    Ok(value)
}

/// The value stored under `key`, `Ok(None)` if there is none. If it can't be had, the module that asks stops as failed and
/// leaves it alone, so that nobody goes on as if it were new. A plugin of the program is marked as failed and goes on, so it has to
/// look at the error itself.
pub fn read_versioned<S: StateKind + Codec>(
    get: To<Get>,
    key: impl Into<String>,
) -> impl Future<Output = Result<Option<S>, StoreError>> + 'static {
    let read = read_versioned_soft(get, key);
    async move { read.await.inspect_err(halt) }
}

/// As [`read_versioned`], but the caller deals with the error.
pub fn read_versioned_soft<S: StateKind + Codec>(
    get: To<Get>,
    key: impl Into<String>,
) -> impl Future<Output = Result<Option<S>, StoreError>> + 'static {
    let key = key.into();
    async move {
        let stored = get.ask(Get { key: key.clone() }).await?;
        stored.map(|bytes| decode_versioned(&key, &bytes)).transpose()
    }
}

/// Stops the module as failed.
pub(crate) fn halt(e: &StoreError) {
    funga_stroma::halt_failed(&e.to_string());
}
