//! Files that only their owner may read: keys, tokens and other secrets.
//!
//! A file has the mode `0600` and lies in a directory with `0700`. Both are checked each time, on the opened file and not by its path,
//! and so is that they belong to the user the program runs as. What is open to others, belongs to somebody else or is a symbolic link is
//! refused: nothing here changes permissions or replaces a file that is not as it should be. Not even an error shows what a file holds.
//!
//! This needs Unix. Elsewhere every call is refused with [`PrivateFileError::UnsupportedPlatform`].

use std::fmt;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

/// Outcome of [`create_private_file`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateOutcome {
    /// The file is written.
    Created,
    /// There was one, and it is as it was.
    AlreadyExists,
}

/// Why a file or directory was refused.
#[derive(Debug)]
pub enum PrivateFileError {
    /// The supplied path is empty or cannot refer to a single file entry.
    InvalidPath { path: PathBuf, reason: &'static str },
    /// The directory does not exist.
    NotFound { path: PathBuf },
    /// Refused to follow a symlink at the target file or leaf directory.
    Symlink { path: PathBuf, kind: &'static str },
    /// Expected a directory, found another file type.
    NotDirectory { path: PathBuf },
    /// Expected a regular file, found another file type (such as a FIFO or directory).
    NotRegularFile { path: PathBuf, file_type: &'static str },
    /// Entry is not owned by the current effective user ID.
    WrongOwner {
        path: PathBuf,
        actual_uid: u32,
        expected_uid: u32,
    },
    /// Entry grants group or other permission bits (`(mode & 0o077) != 0`).
    InsecureMode {
        path: PathBuf,
        actual_mode: u32,
        expected_mode: u32,
    },
    /// File length exceeds the caller-supplied byte limit.
    TooLarge { path: PathBuf, size: u64, max_bytes: usize },
    /// The current platform does not support the required POSIX file-descriptor guarantees.
    UnsupportedPlatform { operation: &'static str },
    /// Underlying operating-system I/O error (never contains file contents).
    Io {
        path: PathBuf,
        operation: &'static str,
        source: std::io::Error,
    },
}

impl fmt::Display for PrivateFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath { path, reason } => {
                write!(f, "{} is not a valid private path: {reason}", path.display())
            }
            Self::NotFound { path } => {
                write!(
                    f,
                    "{} does not exist — create it with 0700 permissions first",
                    path.display()
                )
            }
            Self::Symlink { path, kind } => {
                write!(
                    f,
                    "{} is a symlink ({kind}); refusing to follow symlinks — replace it with a real {kind}",
                    path.display()
                )
            }
            Self::NotDirectory { path } => {
                write!(
                    f,
                    "{} is not a directory — provide a private 0700 directory",
                    path.display()
                )
            }
            Self::NotRegularFile { path, file_type } => {
                write!(
                    f,
                    "{} is not a regular file (found {file_type}) — replace it with a regular 0600 file",
                    path.display()
                )
            }
            Self::WrongOwner {
                path,
                actual_uid,
                expected_uid,
            } => {
                write!(
                    f,
                    "{} is owned by uid {actual_uid}, expected uid {expected_uid} — ensure it is owned by the current user",
                    path.display()
                )
            }
            Self::InsecureMode {
                path,
                actual_mode,
                expected_mode,
            } => {
                write!(
                    f,
                    "{} has insecure permissions {actual_mode:04o}; expected {expected_mode:04o} (no group or other access) — run chmod {expected_mode:04o} or recreate it",
                    path.display()
                )
            }
            Self::TooLarge { path, size, max_bytes } => {
                write!(
                    f,
                    "{} is {size} bytes, exceeding the {max_bytes}-byte limit — inspect the file before retrying",
                    path.display()
                )
            }
            Self::UnsupportedPlatform { operation } => {
                write!(
                    f,
                    "{operation} requires Unix POSIX permissions and O_NOFOLLOW/O_NONBLOCK/fstat/uid/link guarantees"
                )
            }
            Self::Io {
                path,
                operation,
                source,
            } => {
                write!(f, "could not {operation} {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for PrivateFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Creates `dir` if it is missing, and checks it.
pub fn ensure_private_dir(dir: &Path) -> Result<(), PrivateFileError> {
    #[cfg(unix)]
    {
        let _fd = unix_impl::ensure_private_dir_fd(dir)?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Err(PrivateFileError::UnsupportedPlatform {
            operation: "ensure_private_dir",
        })
    }
}

/// Checks that `dir` is a directory of the current user that nobody else can enter, and no symbolic link.
pub fn verify_private_dir(dir: &Path) -> Result<(), PrivateFileError> {
    #[cfg(unix)]
    {
        let _fd = unix_impl::open_verified_dir(dir)?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Err(PrivateFileError::UnsupportedPlatform {
            operation: "verify_private_dir",
        })
    }
}

/// The bytes of a file, or `None` if it or its directory is not there. They are wiped from memory when they are dropped.
///
/// A file with more than `max_bytes` is refused, also if it grows while it is read. A pipe is refused and not waited for.
pub fn read_private_file(path: &Path, max_bytes: usize) -> Result<Option<Zeroizing<Vec<u8>>>, PrivateFileError> {
    #[cfg(unix)]
    {
        unix_impl::read_private_file(path, max_bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, max_bytes);
        Err(PrivateFileError::UnsupportedPlatform {
            operation: "read_private_file",
        })
    }
}

/// Writes a new file. If there is one already it is left alone, and [`CreateOutcome::AlreadyExists`] is the answer: of several
/// programs that create it at once, one succeeds, and the others can read what that one wrote.
///
/// The file appears whole or not at all, and is durable when this returns. Its directory is created if it is missing.
pub fn create_private_file(path: &Path, bytes: &[u8]) -> Result<CreateOutcome, PrivateFileError> {
    #[cfg(unix)]
    {
        unix_impl::create_private_file(path, bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, bytes);
        Err(PrivateFileError::UnsupportedPlatform {
            operation: "create_private_file",
        })
    }
}

/// Writes a file, in place of one that may be there. It changes whole or not at all, and is durable when this returns.
///
/// Of two writers at once the later wins, so whoever changes what it has read holds a lock meanwhile.
pub fn replace_private_file(path: &Path, bytes: &[u8]) -> Result<(), PrivateFileError> {
    #[cfg(unix)]
    {
        unix_impl::replace_private_file(path, bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, bytes);
        Err(PrivateFileError::UnsupportedPlatform {
            operation: "replace_private_file",
        })
    }
}

#[cfg(unix)]
mod unix_impl {
    use super::{CreateOutcome, PrivateFileError};
    use crate::disk::{StdDisk, sync_names};
    use rustix::fd::OwnedFd;
    use rustix::fs::{
        AtFlags, FileType, Mode, OFlags, Stat, fstat, fsync, linkat, lstat, open, openat, renameat, statat, unlinkat,
    };
    use rustix::io::Errno;
    use rustix::process::geteuid;
    use std::ffi::{OsStr, OsString};
    use std::fs::{DirBuilder, File};
    use std::io::{ErrorKind, Read, Write};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::DirBuilderExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use zeroize::Zeroizing;

    const DIR_EXPECTED_MODE: u32 = 0o700;
    const FILE_EXPECTED_MODE: u32 = 0o600;
    const GROUP_OTHER_MASK: u32 = 0o077;
    const PERM_BITS_MASK: u32 = 0o7777;
    const MAX_TEMP_ATTEMPTS: usize = 128;
    const READ_SCRATCH_BYTES: usize = 4096;

    static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

    struct TempFile<'a> {
        dir_fd: &'a OwnedFd,
        name: OsString,
        active: bool,
    }

    impl TempFile<'_> {
        fn remove(mut self) {
            if self.active {
                self.active = false;
                let _ = unlinkat(self.dir_fd, &self.name, AtFlags::empty());
            }
        }

        fn disarm(&mut self) {
            self.active = false;
        }
    }

    impl Drop for TempFile<'_> {
        fn drop(&mut self) {
            if self.active {
                let _ = unlinkat(self.dir_fd, &self.name, AtFlags::empty());
            }
        }
    }

    fn io_err(path: &Path, operation: &'static str, source: std::io::Error) -> PrivateFileError {
        PrivateFileError::Io {
            path: path.to_path_buf(),
            operation,
            source,
        }
    }

    fn strip_trailing_slashes(dir: &Path) -> Result<PathBuf, PrivateFileError> {
        let mut bytes = dir.as_os_str().as_bytes();
        if bytes.is_empty() {
            return Err(PrivateFileError::InvalidPath {
                path: dir.to_path_buf(),
                reason: "directory path is empty",
            });
        }
        // Strip trailing slashes and `/.` components so `open(..., O_NOFOLLOW)` rejects a
        // symlinked leaf directory instead of following the link (on Linux, both `symlink/` and
        // `symlink/.` follow the symlink before evaluating the trailing separator or `.`).
        while bytes.len() > 1 {
            if let Some(trimmed) = bytes.strip_suffix(b"/") {
                bytes = trimmed;
            } else if let Some(trimmed) = bytes.strip_suffix(b"/.") {
                bytes = if trimmed.is_empty() { b"/" } else { trimmed };
            } else {
                break;
            }
        }
        Ok(PathBuf::from(OsStr::from_bytes(bytes)))
    }

    fn split_parent_and_name(path: &Path) -> Result<(PathBuf, &OsStr), PrivateFileError> {
        let raw = path.as_os_str().as_bytes();
        if raw.is_empty() {
            return Err(PrivateFileError::InvalidPath {
                path: path.to_path_buf(),
                reason: "file path is empty",
            });
        }
        if raw.ends_with(b"/") {
            return Err(PrivateFileError::InvalidPath {
                path: path.to_path_buf(),
                reason: "file path must not end with '/'",
            });
        }
        let Some(name) = path.file_name() else {
            return Err(PrivateFileError::InvalidPath {
                path: path.to_path_buf(),
                reason: "file path must name a single regular file entry",
            });
        };
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => strip_trailing_slashes(p)?,
            _ => PathBuf::from("."),
        };
        Ok((parent, name))
    }

    #[allow(clippy::unnecessary_cast)]
    fn raw_mode(st: &Stat) -> u32 {
        st.st_mode as u32
    }

    fn describe_file_type(ft: FileType) -> &'static str {
        if ft.is_dir() {
            "directory"
        } else if ft.is_symlink() {
            "symlink"
        } else if ft.is_fifo() {
            "fifo"
        } else if ft.is_socket() {
            "socket"
        } else if ft.is_block_device() {
            "block device"
        } else if ft.is_char_device() {
            "character device"
        } else if ft.is_file() {
            "regular file"
        } else {
            "special file"
        }
    }

    fn verify_dir_stat(path: &Path, st: &Stat) -> Result<(), PrivateFileError> {
        let ft = FileType::from_raw_mode(st.st_mode);
        if ft.is_symlink() {
            return Err(PrivateFileError::Symlink {
                path: path.to_path_buf(),
                kind: "directory",
            });
        }
        if !ft.is_dir() {
            return Err(PrivateFileError::NotDirectory {
                path: path.to_path_buf(),
            });
        }
        let expected_uid = geteuid().as_raw();
        if st.st_uid != expected_uid {
            return Err(PrivateFileError::WrongOwner {
                path: path.to_path_buf(),
                actual_uid: st.st_uid,
                expected_uid,
            });
        }
        let mode = raw_mode(st);
        if (mode & GROUP_OTHER_MASK) != 0 {
            return Err(PrivateFileError::InsecureMode {
                path: path.to_path_buf(),
                actual_mode: mode & PERM_BITS_MASK,
                expected_mode: DIR_EXPECTED_MODE,
            });
        }
        Ok(())
    }

    fn verify_regular_file_stat(path: &Path, st: &Stat) -> Result<(), PrivateFileError> {
        let ft = FileType::from_raw_mode(st.st_mode);
        if ft.is_symlink() {
            return Err(PrivateFileError::Symlink {
                path: path.to_path_buf(),
                kind: "file",
            });
        }
        if !ft.is_file() {
            return Err(PrivateFileError::NotRegularFile {
                path: path.to_path_buf(),
                file_type: describe_file_type(ft),
            });
        }
        let expected_uid = geteuid().as_raw();
        if st.st_uid != expected_uid {
            return Err(PrivateFileError::WrongOwner {
                path: path.to_path_buf(),
                actual_uid: st.st_uid,
                expected_uid,
            });
        }
        let mode = raw_mode(st);
        if (mode & GROUP_OTHER_MASK) != 0 {
            return Err(PrivateFileError::InsecureMode {
                path: path.to_path_buf(),
                actual_mode: mode & PERM_BITS_MASK,
                expected_mode: FILE_EXPECTED_MODE,
            });
        }
        Ok(())
    }

    pub(super) fn open_verified_dir(dir: &Path) -> Result<OwnedFd, PrivateFileError> {
        let clean = strip_trailing_slashes(dir)?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let fd = match open(&clean, flags, Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::LOOP) => {
                return Err(PrivateFileError::Symlink {
                    path: clean,
                    kind: "directory",
                });
            }
            Err(Errno::NOENT) => return Err(PrivateFileError::NotFound { path: clean }),
            Err(Errno::NOTDIR) => {
                // On Linux, `open(..., O_DIRECTORY | O_NOFOLLOW)` reports `ENOTDIR` for a symlink
                // leaf directory. Refine the already-failed-closed result with `lstat` for a clear
                // diagnostic (never opening the path on success).
                if let Ok(st) = lstat(&clean)
                    && FileType::from_raw_mode(st.st_mode).is_symlink()
                {
                    return Err(PrivateFileError::Symlink {
                        path: clean,
                        kind: "directory",
                    });
                }
                return Err(PrivateFileError::NotDirectory { path: clean });
            }
            Err(e) => return Err(io_err(&clean, "open private directory", e.into())),
        };
        let st = fstat(&fd).map_err(|e| io_err(&clean, "inspect private directory", e.into()))?;
        verify_dir_stat(&clean, &st)?;
        Ok(fd)
    }

    pub(super) fn ensure_private_dir_fd(dir: &Path) -> Result<OwnedFd, PrivateFileError> {
        let clean = strip_trailing_slashes(dir)?;
        let fd = match open_verified_dir(&clean) {
            Err(PrivateFileError::NotFound { .. }) => {
                match DirBuilder::new().recursive(true).mode(DIR_EXPECTED_MODE).create(&clean) {
                    Err(e) if e.kind() != ErrorKind::AlreadyExists => {
                        return Err(io_err(&clean, "create private directory", e));
                    }
                    _ => {}
                }
                open_verified_dir(&clean)?
            }
            opened => opened?,
        };
        // Also if it was there: whoever made it may have been killed before its name was durable.
        let absolute = std::path::absolute(&clean).map_err(|e| io_err(&clean, "find", e))?;
        sync_names(&StdDisk, &absolute).map_err(|(path, e)| io_err(&path, "sync", e))?;
        Ok(fd)
    }

    fn sync_dir_fd(dir_fd: &OwnedFd, dir_path: &Path) -> Result<(), PrivateFileError> {
        fsync(dir_fd).map_err(|e| io_err(dir_path, "sync private directory", e.into()))
    }

    fn write_private_temp<'a>(
        dir_fd: &'a OwnedFd,
        dir_path: &Path,
        target_path: &Path,
        bytes: &[u8],
    ) -> Result<TempFile<'a>, PrivateFileError> {
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mode = Mode::RUSR | Mode::WUSR;
        let pid = std::process::id();

        for _ in 0..MAX_TEMP_ATTEMPTS {
            let seq = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let name = OsString::from(format!(".pf-{pid}-{seq}.tmp"));
            let fd = match openat(dir_fd, &name, flags, mode) {
                Ok(fd) => fd,
                Err(Errno::EXIST) => continue,
                Err(e) => {
                    return Err(io_err(dir_path, "create temporary private file", e.into()));
                }
            };
            let temp = TempFile {
                dir_fd,
                name,
                active: true,
            };
            // Verify mode/ownership on the newly created descriptor before writing secret bytes.
            let st = fstat(&fd).map_err(|e| io_err(target_path, "inspect temporary private file", e.into()))?;
            verify_regular_file_stat(target_path, &st)?;

            let mut file = File::from(fd);
            file.write_all(bytes)
                .map_err(|e| io_err(target_path, "write temporary private file", e))?;
            file.sync_all()
                .map_err(|e| io_err(target_path, "sync temporary private file", e))?;
            drop(file);
            return Ok(temp);
        }

        Err(io_err(
            dir_path,
            "allocate unique temporary private file name",
            std::io::Error::from(ErrorKind::AlreadyExists),
        ))
    }

    pub(super) fn read_private_file(
        path: &Path,
        max_bytes: usize,
    ) -> Result<Option<Zeroizing<Vec<u8>>>, PrivateFileError> {
        let (parent, name) = split_parent_and_name(path)?;
        let dir_fd = match open_verified_dir(&parent) {
            Ok(fd) => fd,
            Err(PrivateFileError::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e),
        };

        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let fd = match openat(&dir_fd, name, flags, Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::NOENT) => return Ok(None),
            Err(Errno::LOOP) => {
                return Err(PrivateFileError::Symlink {
                    path: path.to_path_buf(),
                    kind: "file",
                });
            }
            Err(e) => return Err(io_err(path, "open private file", e.into())),
        };

        let st = fstat(&fd).map_err(|e| io_err(path, "inspect private file", e.into()))?;
        verify_regular_file_stat(path, &st)?;

        let file_len = u64::try_from(st.st_size).map_err(|_| {
            io_err(
                path,
                "inspect private file size",
                std::io::Error::other("file reported a negative size"),
            )
        })?;
        let max_u64 = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        if file_len > max_u64 {
            return Err(PrivateFileError::TooLarge {
                path: path.to_path_buf(),
                size: file_len,
                max_bytes,
            });
        }
        let initial_cap = usize::try_from(file_len).map_err(|_| PrivateFileError::TooLarge {
            path: path.to_path_buf(),
            size: file_len,
            max_bytes,
        })?;

        let mut file = File::from(fd);
        let mut buf = Zeroizing::new(Vec::with_capacity(initial_cap));
        let mut probe = Zeroizing::new([0u8; READ_SCRATCH_BYTES]);

        loop {
            let remaining = max_bytes.saturating_sub(buf.len());
            let read_cap = remaining.saturating_add(1).min(probe.len());
            let Some(slice) = probe.get_mut(..read_cap) else {
                return Ok(Some(buf));
            };
            match file.read(slice) {
                Ok(0) => return Ok(Some(buf)),
                Ok(n) => {
                    let Some(new_len) = buf.len().checked_add(n) else {
                        let reported = (buf.len() as u64).saturating_add(n as u64);
                        return Err(PrivateFileError::TooLarge {
                            path: path.to_path_buf(),
                            size: reported,
                            max_bytes,
                        });
                    };
                    if new_len > max_bytes {
                        return Err(PrivateFileError::TooLarge {
                            path: path.to_path_buf(),
                            size: new_len as u64,
                            max_bytes,
                        });
                    }
                    let Some(chunk) = probe.get(..n) else {
                        return Err(io_err(
                            path,
                            "read private file",
                            std::io::Error::other("read returned length past buffer"),
                        ));
                    };
                    if new_len > buf.capacity() {
                        // Replace via a fresh Zeroizing buffer so the old heap allocation is
                        // wiped on drop rather than freed unzeroized by Vec reallocation.
                        let mut grown = Zeroizing::new(Vec::with_capacity(new_len));
                        grown.extend_from_slice(&buf);
                        grown.extend_from_slice(chunk);
                        buf = grown;
                    } else {
                        buf.extend_from_slice(chunk);
                    }
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(io_err(path, "read private file", e)),
            }
        }
    }

    pub(super) fn create_private_file(path: &Path, bytes: &[u8]) -> Result<CreateOutcome, PrivateFileError> {
        let (parent, name) = split_parent_and_name(path)?;
        let dir_fd = ensure_private_dir_fd(&parent)?;
        let tmp = write_private_temp(&dir_fd, &parent, path, bytes)?;

        match linkat(&dir_fd, &tmp.name, &dir_fd, name, AtFlags::empty()) {
            Ok(()) => {
                // Unlink the temporary name before syncing the directory so both directory
                // updates are made durable by the single fsync.
                tmp.remove();
                sync_dir_fd(&dir_fd, &parent)?;
                Ok(CreateOutcome::Created)
            }
            Err(Errno::EXIST) => {
                tmp.remove();
                Ok(CreateOutcome::AlreadyExists)
            }
            Err(e) => Err(io_err(path, "link private file into place", e.into())),
        }
    }

    pub(super) fn replace_private_file(path: &Path, bytes: &[u8]) -> Result<(), PrivateFileError> {
        let (parent, name) = split_parent_and_name(path)?;
        let dir_fd = ensure_private_dir_fd(&parent)?;

        match statat(&dir_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => verify_regular_file_stat(path, &st)?,
            Err(Errno::NOENT) => {}
            Err(e) => return Err(io_err(path, "inspect existing private file", e.into())),
        }

        let mut tmp = write_private_temp(&dir_fd, &parent, path, bytes)?;
        renameat(&dir_fd, &tmp.name, &dir_fd, name)
            .map_err(|e| io_err(path, "replace private file atomically", e.into()))?;
        tmp.disarm();
        sync_dir_fd(&dir_fd, &parent)?;
        Ok(())
    }
}
