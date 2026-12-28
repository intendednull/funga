//! Records behind a journal.
//!
//! What is written goes to the end of `<home>/journal` as checksummed frames, and into a map in memory that reads look at
//! first. From then on it survives the end of the process; [`Records::commit`] syncs the journal, and then it survives a crash
//! of the machine too. When the journal is long enough it is emptied into one file for each record, the latest value of each.
//!
//! The journal is `FTRJ | format u16`, then frames. A frame holds a change of one record, and those that belong together are one
//! batch of frames, which is read whole or not at all. After each sync a mark says how far it went: what is damaged before a mark had
//! been durable and is refused, and what can't be read without one behind it is taken for a write that a crash cut short. The mark
//! itself is durable only with the next sync, so if a crash took it, damage in what was synced last is taken for that too.

use super::files::Files;
use crate::disk::frame;
use crate::disk::{Disk, DiskError, Home, Truncation};
use crate::messages::{KeyQuery, MAX_BATCH_BYTES, MAX_KEY_BYTES, PutOutcome, Rows};
use crate::store::backing::{Quota, SyncStoreBacking, Used, entry_bytes};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

const MAGIC: [u8; 4] = *b"FTRJ";
const FORMAT_VERSION: u16 = 1;
const HEADER_LEN: u64 = 6;

/// At most this much of the journal is not synced: what would pass it syncs what is before it first. So a crash of the machine
/// tears no more than this off the end, and a longer stretch that can't be read is damage, which is refused and not cut off.
/// A single write that is longer is announced by a frame of its own, synced before it.
pub const MAX_UNSYNCED: u64 = 1 << 20;
/// The longest write: a full batch, with room for the names of modules in front of its keys and for the frames.
const MAX_WRITE: u64 = MAX_BATCH_BYTES as u64 + (1 << 20);
/// The journal is emptied when it is longer than this or holds more records, which bounds the map in memory.
const LONG_JOURNAL: u64 = 8 << 20;
const MANY_RECORDS: usize = 512;

const REMOVED: u8 = 0;
const STORED: u8 = 1;
const ANNOUNCED: u8 = 2;

/// The longest key of a record: what a store takes, with room for the name of a module in front.
pub(super) const MAX_RECORD_KEY: usize = 2 * MAX_KEY_BYTES;

/// The records of a home, for whoever has no runtime. A write survives the end of the process; [`Records::commit`] makes it survive a
/// crash of the machine, and somebody has to ask for it. In a runtime [`crate::DiskStore`] does.
pub struct Records {
    home: Home,
    files: Files,
    journal: PathBuf,
    quota: Quota,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// What the journal says: a value, or `None` for a record that was removed.
    changes: BTreeMap<String, Option<Vec<u8>>>,
    len: u64,
    synced: u64,
    /// The journal's name in the home is durable.
    name_synced: bool,
    /// The directory of the record files is there, and its name is durable.
    files_ready: bool,
    /// A write failed part-way. What is on disk is not known then, so nothing more is taken until it is opened again.
    failed: Option<String>,
    recovered: Option<Truncation>,
    /// Kept only for a quota, because it takes a look at every record when the store is opened.
    used: Used,
}

/// One change in a frame: what it is, the length of the key as `u16`, the key, and the value.
fn encode_change(key: &str, value: Option<&[u8]>) -> Vec<u8> {
    let mut out = vec![if value.is_some() { STORED } else { REMOVED }];
    out.extend_from_slice(&(key.len() as u16).to_le_bytes());
    out.extend_from_slice(key.as_bytes());
    out.extend_from_slice(value.unwrap_or_default());
    out
}

enum Change {
    Record(String, Option<Vec<u8>>),
    /// A write of so many bytes comes next.
    Announced(u64),
}

fn decode_change(b: &[u8]) -> Option<Change> {
    let what = *b.first()?;
    if what == ANNOUNCED {
        return frame::u64_at(b, 1).map(Change::Announced);
    }
    let key_end = 3 + usize::from(frame::u16_at(b, 1)?);
    let key = String::from_utf8(b.get(3..key_end)?.to_vec()).ok()?;
    let value = b.get(key_end..)?;
    match what {
        STORED => Some(Change::Record(key, Some(value.to_vec()))),
        REMOVED if value.is_empty() => Some(Change::Record(key, None)),
        _ => None,
    }
}

impl Records {
    /// Reads the journal of `home`, and cuts off what a crash left half-written. The files are not looked at, unless `quota` asks
    /// how much there is.
    pub fn open(home: Home, quota: Quota) -> Result<Records, DiskError> {
        let journal = home.dir().join("journal");
        let files = Files::new(home.disk().clone(), home.dir().join("records"));
        let mut state = Self::read_journal(home.disk().as_ref(), &journal)?;
        if quota != Quota::default() {
            for bytes in files.all_entry_bytes()? {
                state.used = state.used.with(None, Some(bytes));
            }
            for (key, value) in &state.changes {
                let new = value.as_ref().map(|v| entry_bytes(key, v));
                state.used = state.used.with(files.entry_bytes(key)?, new);
            }
        }
        Ok(Records {
            home,
            files,
            journal,
            quota,
            state: Mutex::new(state),
        })
    }

    fn read_journal(disk: &dyn Disk, journal: &Path) -> Result<State, DiskError> {
        let mut state = State::default();
        let bytes = match disk.read(journal) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(state),
            Err(e) => return Err(DiskError::io(journal, "read")(e)),
        };
        let len = bytes.len() as u64;
        // The header is synced before anything follows it. A file shorter than one was cut while it was made and held nothing.
        if len >= HEADER_LEN {
            if !bytes.starts_with(&MAGIC) {
                return Err(DiskError::corrupt(
                    journal,
                    "its header can't be read, and it may hold records",
                ));
            }
            // Before any checksum, so that a later format is not called damage.
            let format = frame::u16_at(&bytes, 4).unwrap_or(0);
            if format != FORMAT_VERSION {
                return Err(DiskError::UnsupportedFormat {
                    path: journal.to_path_buf(),
                    found: format,
                });
            }
            let scan = frame::scan(&bytes, HEADER_LEN as usize, 0);
            let mut may_be_torn = MAX_UNSYNCED;
            for (_, range) in scan.frames.get(..scan.batch_frames).unwrap_or_default() {
                match decode_change(bytes.get(range.clone()).unwrap_or_default()) {
                    Some(Change::Record(key, value)) => {
                        state.changes.insert(key, value);
                        may_be_torn = MAX_UNSYNCED;
                    }
                    Some(Change::Announced(bytes)) => may_be_torn = bytes.max(MAX_UNSYNCED),
                    None => {
                        let what = format!("the frame at offset {} holds no change of a record", range.start);
                        return Err(DiskError::corrupt(journal, what));
                    }
                }
            }
            state.len = scan.batch_end;
            // What a crash tears begins with the mark of the last sync, if that is not there whole.
            let rest = bytes.get(scan.batch_end as usize..).unwrap_or_default();
            let mark = frame::torn_mark(rest, scan.batch_end);
            if let Some(reason) = &scan.stopped
                && (scan.was_synced || len - scan.batch_end > may_be_torn + mark)
            {
                let what = match scan.was_synced {
                    true => format!("{reason}, in what was synced"),
                    false => format!(
                        "{reason}, {} bytes before its end, more than a crash can tear off",
                        len - scan.batch_end
                    ),
                };
                return Err(DiskError::corrupt(journal, what));
            }
        }
        if state.len < len {
            disk.truncate(journal, state.len)
                .map_err(DiskError::io(journal, "truncate"))?;
            // Before anything is appended: else a crash could write the new frames back and leave the file its old length, and
            // the old frames behind them would be read as if they were newer.
            disk.sync(journal).map_err(DiskError::io(journal, "sync"))?;
            state.recovered = Some(Truncation {
                path: journal.to_path_buf(),
                kept_bytes: state.len,
                dropped_bytes: len - state.len,
                reason: "a write was cut short".into(),
            });
        }
        // Nothing of it is taken as durable (`synced` stays 0): a process that was killed leaves its writes in memory, where
        // they are read back but don't survive a crash of the machine. The next commit syncs all of it.
        Ok(state)
    }

    /// What was cut off the journal when it was opened.
    pub fn recovered(&self) -> Option<Truncation> {
        self.lock().ok().and_then(|st| st.recovered.clone())
    }

    fn disk(&self) -> &dyn Disk {
        self.home.disk().as_ref()
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, String> {
        let poisoned = |_| "a thread panicked while it wrote to the store; restart to recover it".to_owned();
        self.state.lock().map_err(poisoned)
    }

    /// The same, if it takes writes.
    fn writable(&self) -> Result<MutexGuard<'_, State>, String> {
        let st = self.lock()?;
        match &st.failed {
            Some(e) => Err(e.clone()),
            None => Ok(st),
        }
    }

    /// Runs `write`, and takes nothing more after it failed.
    fn or_stop<T>(st: &mut State, write: impl FnOnce(&mut State) -> Result<T, DiskError>) -> Result<T, String> {
        write(st).map_err(|e| {
            let e = format!("{e}; restart to recover the store");
            st.failed = Some(e.clone());
            e
        })
    }

    /// Writes `changes` as one batch.
    fn write(&self, st: &mut State, changes: BTreeMap<String, Option<Vec<u8>>>) -> Result<(), String> {
        let mut frames = Vec::new();
        for (i, (key, value)) in changes.iter().enumerate() {
            if key.len() > MAX_RECORD_KEY {
                return Err(format!(
                    "a key of {} bytes is longer than the store takes ({MAX_RECORD_KEY}); use a shorter one",
                    key.len()
                ));
            }
            frame::push_frame(
                &mut frames,
                &encode_change(key, value.as_deref()),
                i + 1 == changes.len(),
            );
        }
        let len = frames.len() as u64;
        if len > MAX_WRITE {
            return Err(format!(
                "a write of {len} bytes is more than the store takes ({MAX_WRITE}); make it smaller"
            ));
        }
        Self::or_stop(st, |st| {
            if st.len == 0 {
                self.start_journal(st)?;
            }
            if len > MAX_UNSYNCED {
                let mut announced = vec![ANNOUNCED];
                announced.extend_from_slice(&len.to_le_bytes());
                let mut frame = Vec::new();
                frame::push_frame(&mut frame, &announced, true);
                self.append(st, &frame)?;
            }
            if st.len > st.synced && st.len - st.synced + len > MAX_UNSYNCED {
                self.sync_journal(st)?;
            }
            self.append(st, &frames)?;
            if len > MAX_UNSYNCED {
                self.sync_journal(st)?;
            }
            Ok(())
        })?;
        st.changes.extend(changes);
        if st.len > LONG_JOURNAL || st.changes.len() > MANY_RECORDS {
            // The write itself is stored. If this fails, the next commit and every later write say so.
            let _ = self.empty_journal(st);
        }
        Ok(())
    }

    fn append(&self, st: &mut State, bytes: &[u8]) -> Result<(), DiskError> {
        self.disk()
            .append(&self.journal, bytes)
            .map_err(DiskError::io(&self.journal, "append to"))?;
        st.len += bytes.len() as u64;
        Ok(())
    }

    /// The header, durable with the journal's name before anything follows it.
    fn start_journal(&self, st: &mut State) -> Result<(), DiskError> {
        let header = [MAGIC.as_slice(), &FORMAT_VERSION.to_le_bytes()].concat();
        self.append(st, &header)?;
        self.sync_journal(st)
    }

    fn sync_journal(&self, st: &mut State) -> Result<(), DiskError> {
        if st.synced < st.len {
            self.disk()
                .sync(&self.journal)
                .map_err(DiskError::io(&self.journal, "sync"))?;
            // The mark itself is left to the next sync: nothing is lost with it but this knowledge.
            self.append(st, &frame::mark(st.len))?;
            st.synced = st.len;
        }
        if !st.name_synced && st.len > 0 {
            let home = self.home.dir();
            self.disk().sync_dir(home).map_err(DiskError::io(home, "sync"))?;
            st.name_synced = true;
        }
        Ok(())
    }

    /// Makes durable all that was written: one sync of the journal, or none if there is nothing new. Once a write or a sync has
    /// failed, this answers with that failure until the home is opened again, as every write does.
    pub fn commit(&self) -> Result<(), String> {
        let mut st = self.writable()?;
        Self::or_stop(&mut st, |st| self.sync_journal(st))
    }

    /// Commits, and empties the journal into the files. For a program that is about to end.
    pub fn flush(&self) -> Result<(), String> {
        self.empty_journal(&mut *self.writable()?)
    }

    /// The order makes a crash at any step harmless:
    /// 1. The journal is synced. Read again over files of which some are written, it gives the latest value of each.
    /// 2. Each file is written, or removed.
    /// 3. The directory is synced.
    /// 4. The journal is cut back to its header, and synced before anything is appended, for the reason given in `read_journal`.
    fn empty_journal(&self, st: &mut State) -> Result<(), String> {
        Self::or_stop(st, |st| {
            self.sync_journal(st)?;
            if st.changes.is_empty() {
                return Ok(());
            }
            if !st.files_ready {
                self.files.create()?;
                st.files_ready = true;
            }
            for (key, value) in &st.changes {
                match value {
                    Some(value) => self.files.write(key, value)?,
                    None => self.files.remove(key)?,
                }
            }
            self.files.sync()?;
            let path = &self.journal;
            self.disk()
                .truncate(path, HEADER_LEN)
                .map_err(DiskError::io(path, "empty"))?;
            self.disk().sync(path).map_err(DiskError::io(path, "sync"))?;
            st.changes.clear();
            (st.len, st.synced) = (HEADER_LEN, HEADER_LEN);
            Ok(())
        })
    }

    fn read(&self, st: &State, key: &str) -> Result<Option<Vec<u8>>, String> {
        match st.changes.get(key) {
            Some(value) => Ok(value.clone()),
            None => self.files.read(key).map_err(|e| e.to_string()),
        }
    }

    fn keys(&self, st: &State, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        let mut keys: BTreeSet<String> = self.files.keys(query).map_err(|e| e.to_string())?.into_iter().collect();
        for (key, value) in st.changes.iter().filter(|(key, _)| query.matches(key)) {
            match value {
                Some(_) => _ = keys.insert(key.clone()),
                None => _ = keys.remove(key),
            }
        }
        Ok(keys.into_iter().take(limit as usize).collect())
    }

    fn try_put(&self, entries: Vec<(String, Vec<u8>)>) -> Result<PutOutcome, String> {
        let changes: BTreeMap<_, _> = entries.into_iter().map(|(key, val)| (key, Some(val))).collect();
        if changes.is_empty() {
            return Ok(PutOutcome::Stored);
        }
        let mut st = self.writable()?;
        let mut used = st.used;
        if self.quota != Quota::default() {
            for (key, value) in &changes {
                let new = value.as_ref().map(|v| entry_bytes(key, v));
                used = used.with(self.entry_bytes(&st, key)?, new);
            }
            if !self.quota.allows(st.used, used) {
                return Ok(PutOutcome::Full);
            }
        }
        self.write(&mut st, changes)?;
        st.used = used;
        Ok(PutOutcome::Stored)
    }

    fn entry_bytes(&self, st: &State, key: &str) -> Result<Option<u64>, String> {
        match st.changes.get(key) {
            Some(value) => Ok(value.as_ref().map(|v| entry_bytes(key, v))),
            None => self.files.entry_bytes(key).map_err(|e| e.to_string()),
        }
    }
}

/// A reader waits for a write, and sees a batch whole or not at all.
impl SyncStoreBacking for Records {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.put_batch(vec![(key.to_owned(), val)])
    }

    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> PutOutcome {
        self.try_put(entries).unwrap_or_else(PutOutcome::Error)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.read(&*self.lock()?, key)
    }

    fn delete(&self, key: &str) -> Result<bool, String> {
        let mut st = self.writable()?;
        let old = self.entry_bytes(&st, key)?;
        if old.is_some() {
            self.write(&mut st, BTreeMap::from([(key.to_owned(), None)]))?;
            st.used = st.used.with(old, None);
        }
        Ok(old.is_some())
    }

    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        self.keys(&*self.lock()?, query, limit)
    }

    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        let st = self.lock()?;
        let mut rows = Vec::new();
        for key in self.keys(&st, query, limit)? {
            if let Some(value) = self.read(&st, &key)? {
                rows.push((key, value));
            }
        }
        Ok(rows)
    }

    fn sync(&self) -> Result<(), String> {
        self.commit()
    }
}

impl Drop for Records {
    /// For a program that ends without [`Records::flush`]. Whether it still comes to this is not sure.
    fn drop(&mut self) {
        let _ = self.flush();
    }
}
