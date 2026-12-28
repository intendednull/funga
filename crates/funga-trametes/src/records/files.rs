//! One file for each record, named after its key. Written only when the journal is emptied, so by one thread at a time.
//!
//! A file is `FTRF | format u16 | key length u32 | key | value | crc32c of all that`, little-endian.

use super::journal::MAX_RECORD_KEY;
use crate::checksum::crc32c;
use crate::disk::frame::{u16_at, u32_at};
use crate::disk::{Disk, DiskError, create_dirs, file_name, key_of};
use crate::messages::KeyQuery;
use std::io::ErrorKind::NotFound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MAGIC: [u8; 4] = *b"FTRF";
const FORMAT_VERSION: u16 = 1;
const HEADER_LEN: usize = 10;
const OVERHEAD: u64 = HEADER_LEN as u64 + 4;
const SUFFIX: &str = ".rec";
/// The file being written; what a crash left of one is written over by the next.
const UNFINISHED: &str = "unfinished";

pub(crate) struct Files {
    disk: Arc<dyn Disk>,
    dir: PathBuf,
}

impl Files {
    pub fn new(disk: Arc<dyn Disk>, dir: PathBuf) -> Self {
        Self { disk, dir }
    }

    fn path(&self, key: &str) -> PathBuf {
        self.dir.join(file_name(key) + SUFFIX)
    }

    /// Creates the directory. If a process that was killed had made it, its name is durable since the journal of this one was
    /// synced, which syncs the home.
    pub fn create(&self) -> Result<(), DiskError> {
        create_dirs(&*self.disk, &self.dir)
    }

    /// The record is durable, and its name once [`Files::sync`] returned.
    pub fn write(&self, key: &str, val: &[u8]) -> Result<(), DiskError> {
        let mut bytes = Vec::with_capacity(key.len() + val.len() + OVERHEAD as usize);
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(key.len() as u32).to_le_bytes());
        bytes.extend_from_slice(key.as_bytes());
        bytes.extend_from_slice(val);
        let sum = crc32c(&[&bytes]);
        bytes.extend_from_slice(&sum.to_le_bytes());
        let (path, unfinished) = (self.path(key), self.dir.join(UNFINISHED));
        let written = self.disk.write(&unfinished, &bytes);
        let synced = written.and_then(|()| self.disk.sync(&unfinished));
        let renamed = synced.and_then(|()| self.disk.rename(&unfinished, &path));
        renamed.map_err(DiskError::io(&path, "write"))
    }

    pub fn remove(&self, key: &str) -> Result<(), DiskError> {
        let path = self.path(key);
        match self.disk.remove(&path) {
            Err(e) if e.kind() != NotFound => Err(DiskError::io(&path, "remove")(e)),
            _ => Ok(()),
        }
    }

    /// Makes durable which records there are.
    pub fn sync(&self) -> Result<(), DiskError> {
        self.disk.sync_dir(&self.dir).map_err(DiskError::io(&self.dir, "sync"))
    }

    pub fn read(&self, key: &str) -> Result<Option<Vec<u8>>, DiskError> {
        let path = self.path(key);
        let bytes = match self.disk.read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == NotFound => return Ok(None),
            Err(e) => return Err(DiskError::io(&path, "read")(e)),
        };
        let corrupt = |reason: &str| DiskError::corrupt(&path, reason);
        let found = key_in(&path, &bytes)?;
        let Some((body, sum)) = bytes.split_last_chunk::<4>() else {
            return Err(corrupt("it is cut short"));
        };
        if crc32c(&[body]) != u32::from_le_bytes(*sum) {
            return Err(corrupt("its checksum is wrong"));
        }
        if found != key {
            return Err(corrupt("it holds another key than its name says"));
        }
        let value = body.get(HEADER_LEN + key.len()..);
        value
            .map(|v| Some(v.to_vec()))
            .ok_or_else(|| corrupt("it is cut short"))
    }

    /// The bytes of the record's key and value.
    pub fn entry_bytes(&self, key: &str) -> Result<Option<u64>, DiskError> {
        self.entry_bytes_at(&self.path(key))
    }

    fn entry_bytes_at(&self, path: &Path) -> Result<Option<u64>, DiskError> {
        match self.disk.len(path) {
            Ok(len) => Ok(Some(len.saturating_sub(OVERHEAD))),
            Err(e) if e.kind() == NotFound => Ok(None),
            Err(e) => Err(DiskError::io(path, "read")(e)),
        }
    }

    /// The file of every record.
    fn paths(&self) -> Result<Vec<(String, PathBuf)>, DiskError> {
        let names = match self.disk.list(&self.dir) {
            Ok(names) => names,
            Err(e) if e.kind() == NotFound => return Ok(Vec::new()),
            Err(e) => return Err(DiskError::io(&self.dir, "list")(e)),
        };
        let records = names
            .into_iter()
            .filter_map(|name| Some(name.strip_suffix(SUFFIX)?.to_owned()));
        Ok(records
            .map(|stem| (stem.clone(), self.dir.join(stem + SUFFIX)))
            .collect())
    }

    /// The bytes of the keys and values of all records, each on its own.
    pub fn all_entry_bytes(&self) -> Result<Vec<u64>, DiskError> {
        let sizes = self.paths()?.into_iter().map(|(_, path)| self.entry_bytes_at(&path));
        sizes.filter_map(Result::transpose).collect()
    }

    /// The key of every record that `query` selects, in no order. Only for a long key is the file opened.
    pub fn keys(&self, query: &KeyQuery) -> Result<Vec<String>, DiskError> {
        let mut keys = Vec::new();
        for (stem, path) in self.paths()? {
            let key = match key_of(&stem) {
                Some(key) => key,
                None => {
                    let most = (HEADER_LEN + MAX_RECORD_KEY) as u64;
                    let start = self
                        .disk
                        .read_at(&path, 0, most)
                        .map_err(DiskError::io(&path, "read"))?;
                    key_in(&path, &start)?.to_owned()
                }
            };
            if query.matches(&key) {
                keys.push(key);
            }
        }
        Ok(keys)
    }
}

/// The key in the first bytes of a record's file. The format is read first, so that a later one is not called damage.
fn key_in<'a>(path: &Path, bytes: &'a [u8]) -> Result<&'a str, DiskError> {
    if !bytes.starts_with(&MAGIC) {
        return Err(DiskError::corrupt(path, "it does not begin as a record does"));
    }
    match u16_at(bytes, 4) {
        Some(FORMAT_VERSION) => {}
        Some(found) => {
            return Err(DiskError::UnsupportedFormat {
                path: path.to_path_buf(),
                found,
            });
        }
        None => return Err(DiskError::corrupt(path, "it is cut short")),
    }
    let key = u32_at(bytes, 6).and_then(|len| bytes.get(HEADER_LEN..HEADER_LEN + len as usize));
    let key = key.and_then(|key| std::str::from_utf8(key).ok());
    key.ok_or_else(|| DiskError::corrupt(path, "its key can't be read"))
}
