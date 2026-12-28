//! A backing in memory.

use super::backing::{Quota, SyncStoreBacking, Used, entry_bytes};
use crate::messages::{KeyQuery, PutOutcome, Rows};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Entries in memory, gone with the last clone. Clones are the same store.
#[derive(Clone, Default)]
pub struct MemBacking {
    quota: Quota,
    held: Arc<Mutex<Held>>,
}

#[derive(Default)]
struct Held {
    entries: BTreeMap<String, Vec<u8>>,
    used: Used,
}

impl MemBacking {
    /// Without a quota.
    pub fn new() -> Self {
        Self::default()
    }

    /// With one.
    pub fn with_quota(quota: Quota) -> Self {
        Self {
            quota,
            ..Self::default()
        }
    }

    /// Nothing below stops halfway, so what a panic elsewhere left is whole.
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn select<T>(&self, query: &KeyQuery, limit: u32, each: impl Fn(&String, &Vec<u8>) -> T) -> Vec<T> {
        let Some(bounds) = query.bounds() else {
            return Vec::new();
        };
        let held = self.held();
        let found = held.entries.range(bounds).take(limit as usize);
        found.map(|(k, v)| each(k, v)).collect()
    }
}

impl SyncStoreBacking for MemBacking {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.put_batch(vec![(key.to_owned(), val)])
    }

    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> PutOutcome {
        // Of two entries with one key the later counts, for the quota too.
        let entries: BTreeMap<String, Vec<u8>> = entries.into_iter().collect();
        let mut held = self.held();
        let used = entries.iter().fold(held.used, |used, (k, v)| {
            let old = held.entries.get(k).map(|old| entry_bytes(k, old));
            used.with(old, Some(entry_bytes(k, v)))
        });
        if !self.quota.allows(held.used, used) {
            return PutOutcome::Full;
        }
        held.entries.extend(entries);
        held.used = used;
        PutOutcome::Stored
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.held().entries.get(key).cloned())
    }

    fn delete(&self, key: &str) -> Result<bool, String> {
        let mut held = self.held();
        let old = held.entries.remove(key).map(|old| entry_bytes(key, &old));
        held.used = held.used.with(old, None);
        Ok(old.is_some())
    }

    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        Ok(self.select(query, limit, |k, _| k.clone()))
    }

    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        Ok(self.select(query, limit, |k, v| (k.clone(), v.clone())))
    }
}
