//! Logs: entries in the order in which they came, for readers who follow at their own pace.
//!
//! [`Log`] is one log on disk, for whoever has no runtime. [`LogPlugin`] serves a family of them in one, and [`LogWatcher`] follows
//! one from a position: every entry reaches it, or it is told what it missed.
//!
//! - **Durable** means that a crash of the machine does not take it. An append is answered when it is.
//! - **A generation** is a new beginning: positions start at 1 again, and the old entries stay readable until they are dropped.
//! - **Retention** removes the oldest entries. A reader who asks for them is told where the log begins now.
//! - **A stamp** is a small value set on an entry afterwards, without writing the entry again. The latest one counts.

mod files;
mod logs;
mod plugin;
mod stamps;
mod watch;

pub use files::Log;
pub use logs::TailCache;
pub use plugin::{
    Append, Appended, DropLog, LogFace, LogFailure, LogPlugin, LogStats, NewGeneration, Page, ReadRange, Stamp,
};
pub use stamps::MAX_STAMP_BYTES;
pub use watch::{Deliver, Delivery, LogCursor, LogWatcher, WatchState};

use funga_stroma::{Codec, State};
use std::time::Duration;

/// The most a batch may hold, with 9 bytes for each entry. A crash can tear only the last batch, so a longer stretch at the end of a
/// log that can't be read is damage.
pub const MAX_BATCH_BYTES: u64 = 4 << 20;

/// What each entry and each stamp counts for beside its bytes, where a reader says how many bytes it wants at most.
pub const ENTRY_OVERHEAD: u64 = 32;

/// What a log holds: the name of a kind, its version, and how an older version is read.
///
/// The upgrade is there from version 1 on, where it refuses everything. So the first change of the kind adds a case to it, and does
/// not lose the logs that exist.
#[derive(Clone, Copy)]
pub struct LogKind {
    pub name: &'static str,
    pub version: u32,
    /// Makes an entry of the current version from the version found and its bytes.
    pub upgrade: fn(u32, &[u8]) -> Result<Vec<u8>, String>,
}

/// How much of the current generation is kept. Only finished segments are removed, oldest first, so more than this may be there: up
/// to [`LogOptions::segment_bytes`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retention {
    pub max_entries: Option<u64>,
    pub max_bytes: Option<u64>,
}

/// How a log is kept, and followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogOptions {
    /// A segment is finished, and the next begun, when a batch would make it longer than this.
    pub segment_bytes: u64,
    pub retention: Retention,
    /// How long a [`LogWatcher`] waits before it offers again what its consumer did not take.
    pub watch_retry: Duration,
    /// After a restart a [`LogPlugin`] looks through its logs for heads that are behind the disk, this many every `watch_retry`.
    pub repair_per_tick: usize,
}

impl Default for LogOptions {
    fn default() -> Self {
        Self {
            segment_bytes: 8 << 20,
            retention: Retention::default(),
            watch_retry: Duration::from_millis(100),
            repair_per_tick: 16,
        }
    }
}

/// Where a log begins and ends now. As a state it is a family with one for each log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/LogHead@1", key = String)]
pub struct LogHead {
    pub generation: u32,
    /// The entries `first_kept..=last` can be read. If there are none, `last` is one less than `first_kept`.
    pub first_kept: u64,
    pub last: u64,
    /// The number of the last stamp in this generation, 0 if there is none.
    pub stamps: u64,
}

/// One entry, as it is read.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct LogEntry {
    pub position: u64,
    pub bytes: Vec<u8>,
    /// What was set on it after it was written.
    pub stamp: Option<Vec<u8>>,
}

impl LogEntry {
    fn size(&self) -> u64 {
        ENTRY_OVERHEAD + (self.bytes.len() + self.stamp.as_ref().map_or(0, Vec::len)) as u64
    }
}

/// What a reader gets, up to a number of bytes. The first one always fits, else a reader could not get past it.
struct Taken<T> {
    items: Vec<T>,
    left: u64,
}

impl<T> Taken<T> {
    fn new(bytes: u64) -> Self {
        Self {
            items: Vec::new(),
            left: bytes,
        }
    }

    fn fits(&self, size: u64) -> bool {
        self.items.is_empty() || size <= self.left
    }

    /// Whether nothing more fits, however small.
    fn is_full(&self) -> bool {
        !self.fits(ENTRY_OVERHEAD)
    }

    fn push(&mut self, item: T, size: u64) {
        self.left = self.left.saturating_sub(size);
        self.items.push(item);
    }
}

/// A stamp and the entry it is on. Stamps are numbered in the order in which they were set.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct StampRecord {
    pub seq: u64,
    pub position: u64,
    pub bytes: Vec<u8>,
}

/// From which end entries are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum Order {
    /// The oldest first.
    Forward,
    /// The newest first.
    Backward,
}
