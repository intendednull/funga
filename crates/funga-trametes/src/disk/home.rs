//! A directory that belongs to one process at a time, and what can go wrong in it.

use super::{Disk, LockGuard, StdDisk};
use crate::hex;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Why something on disk could not be read or written. What is damaged is left as it is. Only at the
/// end of a journal or a log damage can look like a write that a crash cut short, see [`Truncation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskError {
    /// The file system refused.
    Io {
        path: PathBuf,
        doing: &'static str,
        error: String,
    },
    /// Another process holds the home.
    InUse { home: PathBuf, holder: String },
    /// Bytes that should be readable are not.
    Corrupt { path: PathBuf, reason: String },
    /// The file has a format that this build does not read.
    UnsupportedFormat { path: PathBuf, found: u16 },
    /// The log was written by a later version of its kind.
    VersionMismatch {
        path: PathBuf,
        kind: String,
        found: u32,
        expected: u32,
    },
    /// The log holds entries of another kind.
    WrongKind {
        path: PathBuf,
        expected: String,
        found: String,
    },
    /// An entry of an older version, which the kind's own upgrade refused.
    Upgrade {
        path: PathBuf,
        position: u64,
        found: u32,
        reason: String,
    },
    /// Retention removed the positions asked for; read on from `first_kept`.
    Trimmed { first_kept: u64 },
    /// It was dropped, or never begun.
    NoSuchGeneration(u32),
    /// Not the position of a written entry of the current generation that retention kept.
    NoSuchPosition(u64),
    /// The log has begun a new generation since.
    NotCurrent { generation: u32, current: u32 },
    /// Larger than [`crate::log::MAX_STAMP_BYTES`].
    StampTooLarge { bytes: usize },
    /// The current generation can't be dropped.
    CurrentGeneration(u32),
    /// There was nothing to append.
    EmptyBatch,
    /// Larger than [`crate::log::MAX_BATCH_BYTES`].
    BatchTooLarge { bytes: u64 },
    /// Empty or too long.
    BadKey(String),
}

impl DiskError {
    pub(crate) fn io<'a>(path: &'a Path, doing: &'static str) -> impl FnOnce(std::io::Error) -> Self + 'a {
        move |e| Self::Io {
            path: path.to_path_buf(),
            doing,
            error: e.to_string(),
        }
    }

    pub(crate) fn corrupt(path: &Path, reason: impl Into<String>) -> Self {
        Self::Corrupt {
            path: path.to_path_buf(),
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for DiskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { path, doing, error } => write!(f, "could not {doing} {}: {error}", path.display()),
            Self::InUse { home, holder } => write!(
                f,
                "the home {} is in use by {holder}; stop it, or use another home",
                home.display()
            ),
            Self::Corrupt { path, reason } => write!(
                f,
                "{} is damaged ({reason}); it was left as it is: move it aside or restore it from a backup",
                path.display()
            ),
            Self::UnsupportedFormat { path, found } => write!(
                f,
                "{} has format {found}, which this build does not read; use the build that wrote it, or a newer one",
                path.display()
            ),
            Self::VersionMismatch {
                path,
                kind,
                found,
                expected,
            } => write!(
                f,
                "{} holds `{kind}@{found}`, newer than this build's @{expected}; use a newer build",
                path.display()
            ),
            Self::WrongKind { path, expected, found } => write!(
                f,
                "{} holds `{found}`, not `{expected}`; open it with its own kind",
                path.display()
            ),
            Self::Upgrade {
                path,
                position,
                found,
                reason,
            } => write!(
                f,
                "entry {position} in {} is at version {found} and could not be upgraded: {reason}",
                path.display()
            ),
            Self::Trimmed { first_kept } => {
                write!(f, "those entries were removed by retention; read from {first_kept}")
            }
            Self::NoSuchGeneration(g) => write!(f, "the log has no generation {g}"),
            Self::NoSuchPosition(p) => write!(
                f,
                "position {p} is not a written, kept entry of the current generation; stamp one that is"
            ),
            Self::NotCurrent { generation, current } => write!(
                f,
                "generation {generation} is no longer current ({current} is); its entries take no stamps"
            ),
            Self::StampTooLarge { bytes } => write!(
                f,
                "a stamp of {bytes} bytes is more than {}; make it smaller",
                crate::log::MAX_STAMP_BYTES
            ),
            Self::CurrentGeneration(g) => write!(
                f,
                "generation {g} is the current one; start a new generation before dropping it"
            ),
            Self::EmptyBatch => write!(f, "a batch needs at least one entry"),
            Self::BatchTooLarge { bytes } => write!(
                f,
                "a batch of {bytes} bytes is more than {}; split it",
                crate::log::MAX_BATCH_BYTES
            ),
            Self::BadKey(why) => write!(f, "bad log key: {why}"),
        }
    }
}

impl std::error::Error for DiskError {}

/// What a crash left half-written at the end of a file, found and cut off when it was opened.
///
/// Or damage that looks like it: if a crash of the machine also took the mark that tells how far the file was synced, what was synced last
/// can't be told from a write that was cut short.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Truncation {
    pub path: PathBuf,
    /// 0 when the file held nothing whole and was removed.
    pub kept_bytes: u64,
    pub dropped_bytes: u64,
    pub reason: String,
}

/// A directory for logs or records, held by one process at a time: as long as a clone of this lives.
#[derive(Clone)]
pub struct Home(Arc<Inner>);

struct Inner {
    dir: PathBuf,
    disk: Arc<dyn Disk>,
    _lock: LockGuard,
}

impl Home {
    /// Opens the home at `dir`, creating it if it is not there, and takes its lock. Somebody who tries to open it as well is
    /// refused, and told that `holder` has it.
    pub fn open(dir: impl Into<PathBuf>, holder: &str) -> Result<Home, DiskError> {
        Self::open_on(Arc::new(StdDisk), dir, holder)
    }

    /// As [`Home::open`], on another file system than the real one.
    pub fn open_on(disk: Arc<dyn Disk>, dir: impl Into<PathBuf>, holder: &str) -> Result<Home, DiskError> {
        // Not relative: the directories above it are synced too, and the program may change its own while the home is open.
        let dir = dir.into();
        let dir = std::path::absolute(&dir).map_err(DiskError::io(&dir, "find"))?;
        create_dirs(&*disk, &dir)?;
        // A process that was killed may have made the home and the directories above it, and synced none of them. Each is
        // synced once here, up to the root, so that their names are durable before anything in them is said to be.
        sync_names(&*disk, &dir).map_err(|(path, e)| DiskError::io(&path, "sync")(e))?;
        let lock_path = dir.join("lock");
        let holder = format!("{holder} (pid {})", std::process::id());
        let locked = disk.try_lock(&lock_path, &holder);
        match locked.map_err(DiskError::io(&lock_path, "lock"))? {
            Ok(lock) => Ok(Home(Arc::new(Inner { dir, disk, _lock: lock }))),
            Err(holder) => Err(DiskError::InUse { home: dir, holder }),
        }
    }

    /// The directory.
    pub fn dir(&self) -> &Path {
        &self.0.dir
    }

    pub(crate) fn disk(&self) -> &Arc<dyn Disk> {
        &self.0.disk
    }
}

/// Makes the name of `dir`, and of each directory above it, durable; `dir` is absolute. What is refused is told with its path.
pub(crate) fn sync_names(disk: &dyn Disk, dir: &Path) -> Result<(), (PathBuf, std::io::Error)> {
    for above in dir.ancestors().skip(1) {
        match disk.sync_dir(above) {
            // One that may not be read, as the directory of all homes often is, was not made by a process of ours.
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {}
            synced => synced.map_err(|e| (above.to_path_buf(), e))?,
        }
    }
    Ok(())
}

/// Creates `dir` and the directories above it that are missing, and syncs each one that got a new entry. It lists none: a home
/// may hold thousands of logs.
pub(crate) fn create_dirs(disk: &dyn Disk, dir: &Path) -> Result<(), DiskError> {
    let created = match disk.create_dir(dir) {
        Ok(created) => created,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let parent = dir.parent().ok_or_else(|| DiskError::io(dir, "create")(e))?;
            create_dirs(disk, parent)?;
            disk.create_dir(dir).map_err(DiskError::io(dir, "create"))?
        }
        Err(e) => return Err(DiskError::io(dir, "create")(e)),
    };
    match dir.parent().filter(|_| created) {
        Some(parent) => disk.sync_dir(parent).map_err(DiskError::io(parent, "sync")),
        None => Ok(()),
    }
}

/// The longest key that is written out in a file's name: two characters for each byte, and most file systems allow 255.
const MAX_KEY_IN_NAME: usize = 120;

/// The name of the file or directory for `key`: the key itself in hexadecimal, or its SHA-256 if it is too long for that.
pub(crate) fn file_name(key: &str) -> String {
    if key.len() <= MAX_KEY_IN_NAME {
        format!("k{}", hex::encode(key.as_bytes()))
    } else {
        format!("h{}", hex::encode(&Sha256::digest(key)))
    }
}

/// The key that [`file_name`] wrote out in this name, if it did.
pub(crate) fn key_of(name: &str) -> Option<String> {
    String::from_utf8(hex::decode(name.strip_prefix('k')?)?).ok()
}
