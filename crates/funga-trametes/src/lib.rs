//! Storage for Stroma: a store of values by key, states that are saved and come back, and logs.
//!
//! - **A store** answers [`Put`], [`Get`], [`Scan`] and the other messages of [`StoreApi`]. [`StorePlugin`] serves them from
//!   memory or from a backing of your own, `DiskStore` from a directory. Each module sees only what is its own.
//! - **Versions.** [`encode_versioned`] puts the kind and version of a state around it, and [`read_versioned`] gives it back. What
//!   can't be read is an error and never "nothing there".
//! - **Saved states.** [`PersistPlugin`] and [`PersistFamilyPlugin`] bring back a state or a family at the start and save it when it
//!   changes.
//! - **Logs** (module `log`) keep entries in the order in which they came, for readers who follow at their own pace.
//! - **Private files** (module `private_file`) are for keys and tokens.
//!
//! A WebAssembly module has the messages of a store, the versions and the saved states. The rest is for the program that loads it.

mod checksum;
mod envelope;
mod hex;
mod messages;
mod persist;

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod later;
#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod store;

#[cfg(not(target_arch = "wasm32"))]
mod disk;
#[cfg(not(target_arch = "wasm32"))]
pub mod log;
#[cfg(not(target_arch = "wasm32"))]
pub mod private_file;
#[cfg(not(target_arch = "wasm32"))]
mod records;

pub use envelope::{
    StoreError, decode_tagged, decode_versioned, decode_versioned_or_halt, encode_tagged, encode_versioned,
    read_versioned, read_versioned_soft,
};
pub use messages::{
    Delete, Get, KeyQuery, List, MAX_BATCH_BYTES, MAX_BATCH_ENTRIES, MAX_KEY_BYTES, MAX_VALUE_BYTES, Put, PutBatch,
    PutOutcome, Rows, Scan, StoreApi, StoreStats, StoreSync,
};
pub use persist::{
    PersistFace, PersistFamilyPlugin, PersistFlush, PersistHealth, PersistPlugin, PersistReady, PersistRetry,
    RestoreAnswer, family_key, member_key,
};

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
pub use store::{MemBacking, Quota, StoreBacking, StoreFace, StoreFuture, StorePlugin, SyncStoreBacking, instance_key};

#[cfg(not(target_arch = "wasm32"))]
pub use disk::{Disk, DiskError, Home, LockGuard, StdDisk, Truncation};
#[cfg(not(target_arch = "wasm32"))]
pub use records::{COMMIT_AFTER, DiskStore, DiskStoreFace, MAX_UNSYNCED, Records, StoreFlush, StoreHealth};

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
