//! Where a store keeps its entries: what [`crate::StorePlugin`] asks of whoever does it.

use crate::messages::{KeyQuery, PutOutcome, Rows};
use std::pin::Pin;

/// What an asynchronous backing answers with.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A backing that waits, such as a browser's database. One that answers at once is a [`SyncStoreBacking`].
///
/// Keys are ordered by their bytes. Those of a module have its name in front already ([`crate::instance_key`]), and what is
/// longer or larger than a store takes has been refused.
pub trait StoreBacking: Send + Sync + 'static {
    /// In place of what was there.
    fn put(&self, key: String, val: Vec<u8>) -> StoreFuture<'_, PutOutcome>;

    /// All of `entries` or none, also across a crash. A backing that can't promise it leaves this as it is, which refuses.
    fn put_batch(&self, _entries: Vec<(String, Vec<u8>)>) -> StoreFuture<'_, PutOutcome> {
        Box::pin(async { no_batches() })
    }

    /// `None` if there is none, and an error if that is not known.
    fn get(&self, key: String) -> StoreFuture<'_, Result<Option<Vec<u8>>, String>>;

    /// Whether the key was there.
    fn delete(&self, key: String) -> StoreFuture<'_, Result<bool, String>>;

    /// Ascending, at most `limit`.
    fn list(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Vec<String>, String>>;

    /// Ascending by key, at most `limit`.
    fn scan(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Rows, String>>;

    /// Makes durable all that was answered with [`PutOutcome::Stored`]. Where that is so already, there is nothing to do.
    fn sync(&self) -> StoreFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

/// A backing that answers at once. The methods are those of [`StoreBacking`].
pub trait SyncStoreBacking: Send + Sync + 'static {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome;
    fn put_batch(&self, _entries: Vec<(String, Vec<u8>)>) -> PutOutcome {
        no_batches()
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
    fn delete(&self, key: &str) -> Result<bool, String>;
    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String>;
    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String>;
    fn sync(&self) -> Result<(), String> {
        Ok(())
    }
}

fn no_batches() -> PutOutcome {
    PutOutcome::Error(
        "this store can't save several entries in one step; put them one by one, or use another backing".into(),
    )
}

/// A [`SyncStoreBacking`] as a [`StoreBacking`].
pub(crate) struct AtOnce<B>(pub B);

fn ready<'a, T: Send + 'a>(answer: T) -> StoreFuture<'a, T> {
    Box::pin(std::future::ready(answer))
}

impl<B: SyncStoreBacking> StoreBacking for AtOnce<B> {
    fn put(&self, key: String, val: Vec<u8>) -> StoreFuture<'_, PutOutcome> {
        ready(self.0.put(&key, val))
    }
    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> StoreFuture<'_, PutOutcome> {
        ready(self.0.put_batch(entries))
    }
    fn get(&self, key: String) -> StoreFuture<'_, Result<Option<Vec<u8>>, String>> {
        ready(self.0.get(&key))
    }
    fn delete(&self, key: String) -> StoreFuture<'_, Result<bool, String>> {
        ready(self.0.delete(&key))
    }
    fn list(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Vec<String>, String>> {
        ready(self.0.list(&query, limit))
    }
    fn scan(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Rows, String>> {
        ready(self.0.scan(&query, limit))
    }
    fn sync(&self) -> StoreFuture<'_, Result<(), String>> {
        ready(self.0.sync())
    }
}

/// How much a store may hold; a write that would pass it is answered with [`PutOutcome::Full`]. What was there already, and a
/// smaller value in place of a larger one, is always taken.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Quota {
    /// Keys and values together.
    pub max_bytes: Option<u64>,
    pub max_keys: Option<u64>,
}

/// What a store holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Used {
    pub bytes: u64,
    pub keys: u64,
}

impl Used {
    /// After an entry of `old` bytes, if there was one, became one of `new` bytes, or went.
    pub fn with(self, old: Option<u64>, new: Option<u64>) -> Self {
        let count = |entry: Option<u64>| u64::from(entry.is_some());
        Self {
            bytes: (self.bytes + new.unwrap_or(0)).saturating_sub(old.unwrap_or(0)),
            keys: (self.keys + count(new)).saturating_sub(count(old)),
        }
    }
}

impl Quota {
    /// Whether a store that holds `now` may come to hold `then`.
    pub(crate) fn allows(self, now: Used, then: Used) -> bool {
        let within = |max: Option<u64>, now, then| then <= now || max.is_none_or(|max| then <= max);
        within(self.max_bytes, now.bytes, then.bytes) && within(self.max_keys, now.keys, then.keys)
    }
}

/// The bytes of an entry, as a [`Quota`] counts them.
pub(crate) fn entry_bytes(key: &str, val: &[u8]) -> u64 {
    (key.len() + val.len()) as u64
}
