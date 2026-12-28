//! The file operations that logs and records use, behind one trait.

pub(crate) mod frame;
mod home;

pub use home::{DiskError, Home, Truncation};
pub(crate) use home::{create_dirs, file_name, key_of, sync_names};

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// A held lock on a home; dropping it releases the lock.
pub type LockGuard = Box<dyn Send + Sync>;

/// The file system, as far as this crate uses it. [`StdDisk`] is the real one. Every write goes through here, so a test can
/// crash it at each one and lose what was not synced, or count what is touched.
pub trait Disk: Send + Sync + 'static {
    /// The whole file.
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>>;
    /// Up to `len` bytes from `offset` (fewer at the end of the file).
    fn read_at(&self, path: &Path, offset: u64, len: u64) -> std::io::Result<Vec<u8>>;
    /// The length of the file in bytes.
    fn len(&self, path: &Path) -> std::io::Result<u64>;
    /// Appends `bytes`, creating the file if it is missing. Not durable until [`Disk::sync`].
    fn append(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()>;
    /// Creates or replaces the file's content with `bytes`. Not durable until [`Disk::sync`].
    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()>;
    /// Makes the file's content durable (not its directory entry: see [`Disk::sync_dir`]).
    fn sync(&self, path: &Path) -> std::io::Result<()>;
    /// Cuts the file to its first `len` bytes. Not durable until [`Disk::sync`].
    fn truncate(&self, path: &Path, len: u64) -> std::io::Result<()>;
    /// Puts `from` in place of `to` in one step. Not durable until [`Disk::sync_dir`].
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()>;
    /// Removes a file. Not durable until [`Disk::sync_dir`].
    fn remove(&self, path: &Path) -> std::io::Result<()>;
    /// Removes an empty directory.
    fn remove_dir(&self, path: &Path) -> std::io::Result<()>;
    /// Creates one directory; `Ok(false)` if it was already there.
    fn create_dir(&self, path: &Path) -> std::io::Result<bool>;
    /// Makes the directory's entries (creates, renames, removals) durable.
    fn sync_dir(&self, path: &Path) -> std::io::Result<()>;
    /// The names in a directory; `NotFound` if it is missing.
    fn list(&self, dir: &Path) -> std::io::Result<Vec<String>>;
    /// Takes the exclusive lock at `path` and writes `holder` into it, or answers who holds it.
    fn try_lock(&self, path: &Path, holder: &str) -> std::io::Result<Result<LockGuard, String>>;
}

/// The real file system.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdDisk;

impl Disk for StdDisk {
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn read_at(&self, path: &Path, offset: u64, len: u64) -> std::io::Result<Vec<u8>> {
        let mut f = std::fs::File::open(path)?;
        f.seek(SeekFrom::Start(offset))?;
        let mut out = Vec::new();
        f.take(len).read_to_end(&mut out)?;
        Ok(out)
    }

    fn len(&self, path: &Path) -> std::io::Result<u64> {
        Ok(std::fs::metadata(path)?.len())
    }

    fn append(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?
            .write_all(bytes)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::write(path, bytes)
    }

    fn sync(&self, path: &Path) -> std::io::Result<()> {
        std::fs::OpenOptions::new().write(true).open(path)?.sync_data()
    }

    fn truncate(&self, path: &Path, len: u64) -> std::io::Result<()> {
        std::fs::OpenOptions::new().write(true).open(path)?.set_len(len)
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove(&self, path: &Path) -> std::io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir(&self, path: &Path) -> std::io::Result<()> {
        std::fs::remove_dir(path)
    }

    fn create_dir(&self, path: &Path) -> std::io::Result<bool> {
        match std::fs::create_dir(path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => Ok(false),
            Err(e) => Err(e),
        }
    }

    #[cfg(not(windows))]
    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        std::fs::File::open(path)?.sync_all()
    }

    /// Windows opens no directory as a file. Its file system keeps a journal of names itself.
    #[cfg(windows)]
    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        std::fs::metadata(path).map(|_| ())
    }

    fn list(&self, dir: &Path) -> std::io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn try_lock(&self, path: &Path, holder: &str) -> std::io::Result<Result<LockGuard, String>> {
        Ok(self.lock_file(path, holder)?.map(|held| Box::new(held) as LockGuard))
    }
}

impl StdDisk {
    fn lock_file(&self, path: &Path, holder: &str) -> std::io::Result<Result<Held, String>> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        match f.try_lock() {
            Ok(()) => {
                let mut held = Held(f);
                if cfg!(windows) {
                    std::fs::write(holder_file(path), holder)?;
                } else {
                    // Not through a second open file: some systems give the lock up when that one is closed.
                    held.0.set_len(0)?;
                    held.0.write_all(holder.as_bytes())?;
                }
                Ok(Ok(held))
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                let text = std::fs::read_to_string(holder_file(path)).unwrap_or_default();
                let text = text.trim();
                Ok(Err(if text.is_empty() {
                    "another process".to_owned()
                } else {
                    text.to_owned()
                }))
            }
            Err(std::fs::TryLockError::Error(e)) => Err(e),
        }
    }
}

/// Where the name of who holds the lock at `path` is written: into the locked file itself, or on Windows, where nobody
/// else can read that one, into `<path>.holder`.
fn holder_file(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    if cfg!(windows) {
        name.push(".holder");
    }
    name.into()
}

/// A locked file. The lock belongs to the open file and not to this process: a program that is being started
/// just then has a copy of it until its exec. Closing ours would leave it locked for so long, so it is unlocked.
struct Held(std::fs::File);

impl Held {
    #[cfg(test)]
    fn file(&self) -> &std::fs::File {
        &self.0
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A program that another thread is starting has a copy of the open file until its exec, as `copy` is here.
    #[test]
    fn a_lock_given_back_is_free_although_a_child_still_has_the_file() {
        let path = std::env::temp_dir().join(format!("funga-trametes-lock-{}", std::process::id()));
        let held = StdDisk.lock_file(&path, "one").unwrap().unwrap();
        let copy = held.file().try_clone().unwrap();
        assert_eq!(StdDisk.try_lock(&path, "two").unwrap().map(drop), Err("one".to_owned()));
        drop(held);
        let again = StdDisk.try_lock(&path, "two").unwrap();
        assert!(again.is_ok());
        // And the copy, when it goes, takes nothing from the next one.
        drop(copy);
        assert!(StdDisk.try_lock(&path, "three").unwrap().is_err());
        drop(again);
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_file(holder_file(&path));
    }
}
