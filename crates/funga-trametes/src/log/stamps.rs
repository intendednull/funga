//! The stamps of one generation, in a file `stamps` beside its segments.
//!
//! The file is `FTST | format u16`, then a frame for each stamp: its number, the position it is on, and its bytes. It is a file of
//! its own because a stamp among the entries would take a position, and one in the segments would make each read of a range look
//! through all that was written later. Those of the current generation are held in memory as well. When the generation ends, the file
//! is finished with a mark that is synced.

use super::{ENTRY_OVERHEAD, StampRecord, Taken};
use crate::disk::frame::{self, FRAME_OVERHEAD};
use crate::disk::{Disk, DiskError};
use std::collections::BTreeMap;
use std::path::Path;

const MAGIC: [u8; 4] = *b"FTST";
const FORMAT_VERSION: u16 = 1;
const HEADER_LEN: u64 = 6;
/// The largest stamp taken.
pub const MAX_STAMP_BYTES: usize = 64 << 10;
/// The longest torn tail, beside a mark: one record (each is synced before the next is written).
const MAX_RECORD: u64 = 16 + MAX_STAMP_BYTES as u64 + FRAME_OVERHEAD;

#[derive(Debug, Clone, Default)]
pub(crate) struct Stamps {
    /// The last stamp seq handed out in this generation.
    pub seq: u64,
    /// Position → (seq, bytes), positions `first_kept` and up only.
    live: BTreeMap<u64, (u64, Vec<u8>)>,
    /// Records in the file, live or not, and its length.
    records: u64,
    len: u64,
    /// It ends with a mark, which may not be synced.
    marked: bool,
}

fn io<'a>(path: &'a Path, doing: &'static str) -> impl FnOnce(std::io::Error) -> DiskError + 'a {
    DiskError::io(path, doing)
}

fn record(seq: u64, position: u64, bytes: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(16 + bytes.len());
    payload.extend_from_slice(&seq.to_le_bytes());
    payload.extend_from_slice(&position.to_le_bytes());
    payload.extend_from_slice(bytes);
    let mut out = Vec::with_capacity(payload.len() + FRAME_OVERHEAD as usize);
    frame::push_frame(&mut out, &payload, true);
    out
}

fn header() -> Vec<u8> {
    [MAGIC.as_slice(), &FORMAT_VERSION.to_le_bytes()].concat()
}

impl Stamps {
    /// Reads `path`. In the `current` generation a torn last record is cut off, a bad region longer than one record is damage, and what is
    /// left is synced. The file of an old generation is finished, so everything bad in it is.
    pub fn load(disk: &dyn Disk, path: &Path, first_kept: u64, current: bool) -> Result<Stamps, DiskError> {
        let bytes = match disk.read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Stamps::default()),
            Err(e) => return Err(io(path, "read")(e)),
        };
        let len = bytes.len() as u64;
        let corrupt = |reason: String| DiskError::Corrupt {
            path: path.to_path_buf(),
            reason,
        };
        let mut s = Stamps::default();
        // The header is synced alone before any record: a shorter file held none. In an old generation only an empty one is left of that.
        let keep = if len == 0 || (current && len < HEADER_LEN) {
            0
        } else {
            if bytes.get(..4) != Some(MAGIC.as_slice()) {
                return Err(corrupt(
                    "its header is damaged, and it may hold acknowledged stamps".into(),
                ));
            }
            match frame::u16_at(&bytes, 4) {
                Some(FORMAT_VERSION) => {}
                Some(found) => {
                    return Err(DiskError::UnsupportedFormat {
                        path: path.to_path_buf(),
                        found,
                    });
                }
                None => return Err(corrupt("its header is cut short".into())),
            }
            let scan = frame::scan(&bytes, HEADER_LEN as usize, 0);
            if scan.was_synced {
                return Err(corrupt(format!(
                    "{}, in what was synced: damage, and not a write cut short",
                    scan.stopped.clone().unwrap_or_default()
                )));
            }
            if !current {
                frame::check_finished(&scan, len).map_err(corrupt)?;
            }
            let rest = bytes.get(scan.batch_end as usize..).unwrap_or_default();
            if len - scan.batch_end > MAX_RECORD + frame::torn_mark(rest, scan.batch_end) {
                return Err(corrupt(format!(
                    "{} bytes unreadable before its end: more than one stamp",
                    len - scan.batch_end
                )));
            }
            for (_, range) in scan.frames.get(..scan.batch_frames).unwrap_or_default() {
                let p = bytes.get(range.clone()).unwrap_or_default();
                let (Some(seq), Some(position), Some(value)) = (frame::u64_at(p, 0), frame::u64_at(p, 8), p.get(16..))
                else {
                    return Err(corrupt(format!("a stamp at offset {} is cut short", range.start)));
                };
                s.seq = s.seq.max(seq);
                s.records += 1;
                // Position 0 is no entry: it is the high-water record a compaction writes.
                if position >= first_kept.max(1) {
                    s.live.insert(position, (seq, value.to_vec()));
                }
            }
            s.marked = scan.marked == scan.batch_end;
            scan.batch_end
        };
        if current && len > 0 {
            if keep < len {
                disk.truncate(path, keep).map_err(io(path, "truncate"))?;
            }
            // Also if nothing was cut: the process before may have been killed between writing a stamp and syncing it, and whoever is
            // told of a stamp now must find it after a crash of the machine too.
            disk.sync(path).map_err(io(path, "sync"))?;
        }
        s.len = keep;
        Ok(s)
    }

    pub fn get(&self, position: u64) -> Option<&Vec<u8>> {
        self.live.get(&position).map(|(_, b)| b)
    }

    /// The live stamps after `seq`, by seq, at most `limit` and `bytes`, and whether there are more.
    pub fn after(&self, seq: u64, limit: usize, bytes: u64) -> (Vec<StampRecord>, bool) {
        let mut later: Vec<(u64, u64, &Vec<u8>)> = self.live.iter().map(|(p, (s, b))| (*s, *p, b)).collect();
        later.retain(|(s, ..)| *s > seq);
        later.sort_unstable_by_key(|(s, ..)| *s);
        let mut page = Taken::new(bytes);
        for (seq, position, bytes) in later {
            let size = ENTRY_OVERHEAD + bytes.len() as u64;
            if page.items.len() >= limit || !page.fits(size) {
                return (page.items, true);
            }
            let bytes = bytes.clone();
            page.push(StampRecord { seq, position, bytes }, size);
        }
        (page.items, false)
    }

    /// Stamps `position` with `bytes`; returns the stamp's seq once it is durable.
    pub fn add(
        &mut self,
        disk: &dyn Disk,
        path: &Path,
        gen_dir: &Path,
        position: u64,
        bytes: &[u8],
    ) -> Result<u64, DiskError> {
        if bytes.len() > MAX_STAMP_BYTES {
            return Err(DiskError::StampTooLarge { bytes: bytes.len() });
        }
        if self.len == 0 {
            disk.write(path, &header()).map_err(io(path, "write"))?;
            disk.sync(path).map_err(io(path, "sync"))?;
            disk.sync_dir(gen_dir).map_err(io(gen_dir, "sync"))?;
            self.len = HEADER_LEN;
        }
        let seq = self.seq + 1;
        let rec = record(seq, position, bytes);
        disk.append(path, &rec).map_err(io(path, "append to"))?;
        disk.sync(path).map_err(io(path, "sync"))?;
        self.len += rec.len() as u64;
        self.mark(disk, path)?;
        (self.seq, self.records) = (seq, self.records + 1);
        self.live.insert(position, (seq, bytes.to_vec()));
        Ok(seq)
    }

    fn mark(&mut self, disk: &dyn Disk, path: &Path) -> Result<(), DiskError> {
        let mark = frame::mark(self.len);
        disk.append(path, &mark).map_err(io(path, "append to"))?;
        self.len += mark.len() as u64;
        self.marked = true;
        Ok(())
    }

    /// Makes the mark at the end durable, because the generation ends.
    pub fn finish(&mut self, disk: &dyn Disk, path: &Path) -> Result<(), DiskError> {
        if self.len == 0 {
            return Ok(());
        }
        if !self.marked {
            self.mark(disk, path)?;
        }
        disk.sync(path).map_err(io(path, "sync"))
    }

    /// Forgets stamps below `first_kept`, and rewrites the file once its stale records
    /// outnumber its live ones (temporary file, sync, rename, directory sync).
    pub fn retain(&mut self, disk: &dyn Disk, path: &Path, gen_dir: &Path, first_kept: u64) -> Result<(), DiskError> {
        self.live.retain(|p, _| *p >= first_kept);
        let live = self.live.len() as u64;
        // Rewritten once stale records outnumber live ones plus 16.
        if self.records <= 2 * live + 16 {
            return Ok(());
        }
        let mut by_seq: Vec<(&u64, &(u64, Vec<u8>))> = self.live.iter().collect();
        by_seq.sort_by_key(|(_, (s, _))| *s);
        let mut bytes = header();
        // The high-water seq first, at position 0 (no entry), so a reopen never hands out a seq
        // a reader already passed, though the stamp that had it was trimmed.
        bytes.extend(record(self.seq, 0, &[]));
        for (p, (s, b)) in by_seq {
            bytes.extend(record(*s, *p, b));
        }
        // True when anybody reads it, since the file gets its name only after it was synced.
        bytes.extend(frame::mark(bytes.len() as u64));
        let tmp = path.with_extension("tmp");
        disk.write(&tmp, &bytes).map_err(io(&tmp, "write"))?;
        disk.sync(&tmp).map_err(io(&tmp, "sync"))?;
        disk.rename(&tmp, path).map_err(io(path, "replace"))?;
        disk.sync_dir(gen_dir).map_err(io(gen_dir, "sync"))?;
        (self.records, self.len, self.marked) = (live + 1, bytes.len() as u64, true);
        Ok(())
    }
}
