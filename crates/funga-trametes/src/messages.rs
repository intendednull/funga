//! What a store is asked, and its faces.

use crate::envelope::{self, StoreError};
use funga_stroma::{CallError, Codec, Face, Message, Queue, State, StateKind, To};
use std::ops::Bound;

/// The longest key a store takes.
pub const MAX_KEY_BYTES: usize = 4 << 10;
/// The largest value a store takes.
pub const MAX_VALUE_BYTES: usize = 4 << 20;
/// The most entries of one [`PutBatch`].
pub const MAX_BATCH_ENTRIES: usize = 1024;
/// The most bytes, keys and values together, of one [`PutBatch`].
pub const MAX_BATCH_BYTES: usize = 8 << 20;

/// Room for the largest batch with the lengths of its keys and values, and for one a little larger: the store answers that with what it
/// takes.
const BATCH_QUEUE: Queue = Queue {
    places: Queue::DEFAULT.places,
    bytes: Queue::DEFAULT.places * (MAX_BATCH_BYTES + (1 << 20)),
};

/// Whether a store takes this entry, of whatever backing, so that a module which works with one works with another.
pub(crate) fn check_entry(key: &str, val: &[u8]) -> Result<(), String> {
    if key.len() > MAX_KEY_BYTES {
        return Err(format!(
            "a key of {} bytes is longer than a store takes ({MAX_KEY_BYTES}); use a shorter one",
            key.len()
        ));
    }
    if val.len() > MAX_VALUE_BYTES {
        return Err(format!(
            "a value of {} bytes is more than a store takes ({MAX_VALUE_BYTES}); split it",
            val.len()
        ));
    }
    Ok(())
}

/// Stores `val` under `key`, in place of what was there: at most [`MAX_VALUE_BYTES`] under a key of at most [`MAX_KEY_BYTES`].
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Put@1", reply = PutOutcome)]
pub struct Put {
    pub key: String,
    pub val: Vec<u8>,
}

/// What became of a [`Put`] or a [`PutBatch`].
#[must_use = "the store may have refused it"]
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum PutOutcome {
    /// The store has it, and it survives the end of the process. It survives a crash of the machine once a later
    /// [`StoreSync`] was answered with `Ok`; some backings make it durable at once.
    Stored,
    /// The store's quota is used up. Nothing was stored, and what was there is unchanged.
    Full,
    /// It was refused, or the write failed; the reason says which. After a write that failed it is not known whether it is there.
    Error(String),
}

impl PutOutcome {
    /// Whether the store has it.
    pub fn is_stored(&self) -> bool {
        matches!(self, Self::Stored)
    }
}

/// Stores all entries, or none of them, also across a crash. Of two entries with one key the later counts. There are at most
/// [`MAX_BATCH_ENTRIES`], with [`MAX_BATCH_BYTES`] together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "store/PutBatch@1", reply = PutOutcome, queue = BATCH_QUEUE)]
pub struct PutBatch {
    pub entries: Vec<(String, Vec<u8>)>,
}

impl PutBatch {
    /// Each value in a versioned envelope, as [`StoreApi::put_versioned`] writes it.
    pub fn versioned<S: StateKind + Codec>(values: impl IntoIterator<Item = (String, S)>) -> Self {
        let entries = values
            .into_iter()
            .map(|(key, value)| (key, envelope::encode_versioned(&value)))
            .collect();
        Self { entries }
    }
}

/// The value under `key`, or `None` if there is none.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Get@1", reply = Option<Vec<u8>>)]
pub struct Get {
    pub key: String,
}

/// Removes `key`; the answer says whether it was there.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Delete@1", reply = Result<bool, String>)]
pub struct Delete {
    pub key: String,
}

/// The keys that `query` selects, ascending, at most `limit`.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/List@1", reply = Result<Vec<String>, String>)]
pub struct List {
    pub query: KeyQuery,
    pub limit: u32,
}

/// Keys with their values, ascending by key.
pub type Rows = Vec<(String, Vec<u8>)>;

/// The entries that `query` selects, ascending by key, at most `limit`.
///
/// The answer is as large as these are, up to [`MAX_VALUE_BYTES`] each, and is made in memory. So ask for few at a time where values are
/// large, and go on with [`KeyQuery::after`]. A module without memory for the answer gets an error in its place.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Scan@1", reply = Result<Rows, String>)]
pub struct Scan {
    pub query: KeyQuery,
    pub limit: u32,
}

/// Answers once all that the store said it had stored, before this was asked, survives a crash of the machine. A store in memory
/// answers at once, since it promises nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "store/Sync@1", reply = Result<(), String>)]
pub struct StoreSync;

/// Which keys, in the order of their bytes.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum KeyQuery {
    /// Those that begin with this.
    Prefix(String),
    /// From `start` on, and before `end`.
    Range { start: Option<String>, end: Option<String> },
}

impl KeyQuery {
    /// The keys that begin with `prefix`.
    pub fn prefix(prefix: impl Into<String>) -> Self {
        Self::Prefix(prefix.into())
    }

    /// The keys from `start` on and before `end`, where one is given.
    pub fn range(start: Option<String>, end: Option<String>) -> Self {
        Self::Range { start, end }
    }

    /// Every key.
    pub fn all() -> Self {
        Self::range(None, None)
    }

    /// Whether this selects `key`.
    pub fn matches(&self, key: &str) -> bool {
        match self {
            Self::Prefix(p) => key.starts_with(p.as_str()),
            Self::Range { start, end } => {
                start.as_deref().is_none_or(|s| key >= s) && end.as_deref().is_none_or(|e| key < e)
            }
        }
    }

    /// What this selects after the key `last`: the next page, when `last` ended the one before.
    pub fn after(&self, last: &str) -> Self {
        let end = match self {
            Self::Prefix(p) => first_after_prefix(p),
            Self::Range { end, .. } => end.clone(),
        };
        // No string lies between a key and the key with a zero byte behind it.
        Self::range(Some(format!("{last}\0")), end)
    }

    /// The same as bounds, for a backing that keeps its keys in order. `None` if they hold no key.
    pub fn bounds(&self) -> Option<(Bound<String>, Bound<String>)> {
        let (start, end) = match self {
            Self::Prefix(p) => (Some(p.clone()), first_after_prefix(p)),
            Self::Range { start, end } => (start.clone(), end.clone()),
        };
        if let (Some(s), Some(e)) = (&start, &end)
            && s >= e
        {
            return None;
        }
        let from = start.map_or(Bound::Unbounded, Bound::Included);
        Some((from, end.map_or(Bound::Unbounded, Bound::Excluded)))
    }
}

/// The first string after all that begin with `prefix`, or `None` if they go on to the end.
fn first_after_prefix(prefix: &str) -> Option<String> {
    let mut head = prefix.to_owned();
    while let Some(last) = head.pop() {
        // The numbers of the surrogates are no characters.
        let next = match u32::from(last) + 1 {
            0xD800..=0xDFFF => 0xE000,
            n => n,
        };
        if let Some(next) = char::from_u32(next) {
            head.push(next);
            return Some(head);
        }
    }
    None
}

/// What everybody uses of a store. A module that needs less imports the messages it needs; [`PutBatch`] and [`StoreSync`]
/// need a permission of their own and are imported by themselves.
#[derive(Clone, Copy, Face)]
#[face(default_key = "main")]
pub struct StoreApi {
    pub put: To<Put>,
    pub get: To<Get>,
    pub delete: To<Delete>,
    pub list: To<List>,
    pub scan: To<Scan>,
}

impl StoreApi {
    /// Stores `value` in an envelope that names its kind and version.
    pub fn put_versioned<S: StateKind + Codec>(
        &self,
        key: impl Into<String>,
        value: &S,
    ) -> impl Future<Output = Result<PutOutcome, CallError>> + 'static {
        self.put.ask(Put {
            key: key.into(),
            val: envelope::encode_versioned(value),
        })
    }

    /// See [`crate::read_versioned`].
    pub fn read_versioned<S: StateKind + Codec>(
        &self,
        key: impl Into<String>,
    ) -> impl Future<Output = Result<Option<S>, StoreError>> + 'static {
        envelope::read_versioned(self.get, key)
    }

    /// See [`crate::read_versioned_soft`].
    pub fn read_versioned_soft<S: StateKind + Codec>(
        &self,
        key: impl Into<String>,
    ) -> impl Future<Output = Result<Option<S>, StoreError>> + 'static {
        envelope::read_versioned_soft(self.get, key)
    }

    /// The values that `query` selects, each checked. If one can't be read, the module that asks stops as failed.
    pub fn scan_versioned<S: StateKind + Codec>(
        &self,
        query: KeyQuery,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<(String, S)>, StoreError>> + 'static {
        let rows = self.scan_versioned_soft(query, limit);
        async move { rows.await.inspect_err(envelope::halt) }
    }

    /// As [`StoreApi::scan_versioned`], but the caller deals with the error.
    pub fn scan_versioned_soft<S: StateKind + Codec>(
        &self,
        query: KeyQuery,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<(String, S)>, StoreError>> + 'static {
        let rows = self.scan.ask(Scan { query, limit });
        async move {
            let rows = rows.await.map_err(StoreError::from)?.map_err(StoreError::Backend)?;
            rows.into_iter()
                .map(|(key, bytes)| envelope::decode_versioned(&key, &bytes).map(|value| (key, value)))
                .collect()
        }
    }
}

/// What a store has done, for whoever watches over it.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "store/Stats@1")]
pub struct StoreStats {
    pub ops: u64,
    pub puts: u64,
    pub batches: u64,
    pub gets: u64,
    pub deletes: u64,
    pub lists: u64,
    pub scans: u64,
    pub syncs: u64,
    /// Requests that were refused or failed.
    pub errors: u64,
    /// Writes that met the quota.
    pub fulls: u64,
    /// Requests that are being served now.
    pub inflight: u64,
    pub max_op_ms: u64,
    pub total_op_us: u64,
}
