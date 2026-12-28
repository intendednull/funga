//! One log on disk.
//!
//! A log is the directory `logs/<key>` of its home, a generation in it `g<number>`, and that holds segments named after their
//! first position: `<position>.seg`, a header and then frames. A segment that is finished ends with a mark, and has an index beside it,
//! `.idx`. The mark is synced before the next segment or generation is begun, so only the last segment can end with less.
//! Opening a log reads its two directories and its last segment, and nothing else of the home.

use super::stamps::Stamps;
use super::{LogEntry, LogHead, LogKind, LogOptions, MAX_BATCH_BYTES, Order, Retention, StampRecord, Taken};
use crate::disk::frame::{self, FRAME_OVERHEAD, HeaderError, INDEX_STRIDE, Index, MAX_HEADER};
use crate::disk::{Disk, DiskError, Home, Truncation, create_dirs, file_name};
use crate::messages::MAX_KEY_BYTES;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

fn io<'a>(path: &'a Path, doing: &'static str) -> impl FnOnce(std::io::Error) -> DiskError + 'a {
    DiskError::io(path, doing)
}

impl Home {
    /// Opens the log named `key`, or a new one, which is made when something is first appended to it.
    pub fn log(&self, key: &str, kind: LogKind, options: LogOptions) -> Result<Log, DiskError> {
        if key.is_empty() || key.len() > MAX_KEY_BYTES {
            return Err(DiskError::BadKey(format!(
                "{} bytes; a log key has 1 to {MAX_KEY_BYTES}",
                key.len()
            )));
        }
        if kind.name.len() > frame::MAX_KIND_NAME {
            return Err(DiskError::BadKey(format!(
                "the kind's name `{}` has over {} bytes",
                kind.name,
                frame::MAX_KIND_NAME
            )));
        }
        let dir = self.dir().join("logs").join(file_name(key));
        Log::open(self.clone(), dir, kind, options)
    }
}

#[derive(Debug, Clone)]
struct Segment {
    base: u64,
    generation: u32,
    path: PathBuf,
    /// Its length in bytes, once known (for retention by bytes).
    len: Option<u64>,
}

/// The segment being appended to, held in memory.
#[derive(Debug, Clone)]
struct Active {
    seg: Segment,
    version: u32,
    len: u64,
    /// It ends with a mark, which may not be synced.
    marked: bool,
    count: u64,
    /// The offset of every `INDEX_STRIDE`-th entry.
    offsets: Vec<u64>,
}

impl Active {
    fn index(&self) -> Index {
        Index {
            base: self.seg.base,
            count: self.count,
            data_end: self.len,
            stride: INDEX_STRIDE,
            offsets: self.offsets.clone(),
        }
    }
}

/// Entries in the order in which they were appended, numbered from 1 in each generation. One process writes it, and a batch is
/// durable when [`Log::append_batch`] returns.
pub struct Log {
    home: Home,
    dir: PathBuf,
    kind: LogKind,
    options: LogOptions,
    generation: u32,
    /// The current generation's segments, oldest first; the last is `active`'s.
    sealed: Vec<Segment>,
    active: Option<Active>,
    /// The next position to hand out.
    next: u64,
    recovered: Option<Truncation>,
    /// Set when a write failed part-way: what is on disk is then unknown until the log is
    /// opened again, which recovers it.
    failed: Option<DiskError>,
    /// Retention failed after a batch was already durable; it is tried again before the next
    /// batch, which is refused with the error if it fails again.
    trim_pending: bool,
    /// The names of the directories from this generation up to the home are durable. Not known when the log is opened, since a
    /// process that was killed may have synced none of them; the first write does it.
    path_synced: bool,
    /// The current generation's stamps.
    stamps: Stamps,
}

fn stamps_path(gen_dir: &Path) -> PathBuf {
    gen_dir.join("stamps")
}

fn gen_name(g: u32) -> String {
    format!("g{g:010}")
}

fn seg_path(gen_dir: &Path, base: u64) -> PathBuf {
    gen_dir.join(format!("{base:020}.seg"))
}

impl Log {
    fn disk(&self) -> &dyn Disk {
        self.home.disk().as_ref()
    }

    fn gen_dir(&self, g: u32) -> PathBuf {
        self.dir.join(gen_name(g))
    }

    fn open(home: Home, dir: PathBuf, kind: LogKind, options: LogOptions) -> Result<Log, DiskError> {
        let disk = home.disk().clone();
        let generation = match disk.list(&dir) {
            Ok(names) => generations_in(&names).last().copied().unwrap_or(1),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 1,
            Err(e) => return Err(io(&dir, "list")(e)),
        };
        let mut log = Log {
            home,
            dir,
            kind,
            options,
            generation,
            sealed: Vec::new(),
            active: None,
            next: 1,
            recovered: None,
            failed: None,
            trim_pending: false,
            path_synced: false,
            stamps: Stamps::default(),
        };
        let mut segments = log.segments_of(generation)?;
        // Only the last segment can hold a torn tail. A segment holding nothing acknowledged
        // (its header or less) is removed and the one before it becomes the last.
        while let Some(last) = segments.pop() {
            match log.recover(&last)? {
                Some(active) => {
                    log.next = active.seg.base + active.count;
                    log.active = Some(active);
                    log.sealed = segments;
                    break;
                }
                None => log.next = last.base,
            }
        }
        // What is served from here on is durable: the process before may have been killed between writing a batch and syncing
        // it, or before it synced a new directory.
        if let Some(path) = log.active.as_ref().map(|a| a.seg.path.clone()) {
            log.disk().sync(&path).map_err(io(&path, "sync"))?;
            log.sync_path(generation)?;
        }
        let first_kept = log.head().first_kept;
        log.stamps = Stamps::load(log.disk(), &stamps_path(&log.gen_dir(generation)), first_kept, true)?;
        Ok(log)
    }

    /// The segments of generation `g`, oldest first, from the directory's names alone.
    fn segments_of(&self, g: u32) -> Result<Vec<Segment>, DiskError> {
        let gen_dir = self.gen_dir(g);
        let names = match self.disk().list(&gen_dir) {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io(&gen_dir, "list")(e)),
        };
        let mut bases: Vec<u64> = names
            .iter()
            .filter_map(|n| n.strip_suffix(".seg")?.parse().ok())
            .collect();
        bases.sort_unstable();
        Ok(bases
            .into_iter()
            .map(|base| Segment {
                base,
                generation: g,
                path: seg_path(&gen_dir, base),
                len: None,
            })
            .collect())
    }

    /// Reads the last segment whole, cuts a torn tail, and returns it as the active segment, or
    /// `None` after removing a segment that held nothing acknowledged.
    fn recover(&mut self, seg: &Segment) -> Result<Option<Active>, DiskError> {
        let bytes = self.disk().read(&seg.path).map_err(io(&seg.path, "read"))?;
        let file_len = bytes.len() as u64;
        let corrupt = |reason: String| DiskError::Corrupt {
            path: seg.path.clone(),
            reason,
        };
        // An index says that the segment is finished: all up to its end was acknowledged, so none of it can be the rest of a
        // write that a crash cut short. Without one, the end of the segment may be.
        let index = match self.disk().read(&seg.path.with_extension("idx")) {
            Ok(index) => Index::decode(&index),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(io(&seg.path, "read the index of")(e)),
        };
        let sealed_end = index.filter(|i| i.base == seg.base).map(|i| i.data_end);
        match frame::decode_header(&bytes) {
            Ok(_) | Err(HeaderError::Format(_)) => {}
            // A new segment's header is synced before its first batch is written, so a header
            // that will not read in a file no longer than this kind's header held nothing
            // acknowledged.
            // Not synced: if the removal is lost, the same unreadable header is removed again.
            Err(e) if file_len <= frame::header_len(self.kind.name) && sealed_end.is_none() => {
                self.disk().remove(&seg.path).map_err(io(&seg.path, "remove"))?;
                self.recovered = Some(Truncation {
                    path: seg.path.clone(),
                    kept_bytes: 0,
                    dropped_bytes: file_len,
                    reason: format!("an unreadable new segment ({e:?})"),
                });
                return Ok(None);
            }
            Err(e) => {
                return Err(corrupt(format!(
                    "its header is unreadable ({e:?}) and it holds acknowledged entries"
                )));
            }
        }
        let header = self.header(seg, &bytes)?;
        let scan = frame::scan(&bytes, header.len as usize, 0);
        if let Some(end) = sealed_end.filter(|&end| scan.batch_end < end) {
            let why = scan.stopped.unwrap_or_else(|| format!("it ends at {file_len}"));
            return Err(corrupt(format!("{why}, before the end it was sealed at ({end})")));
        }
        if let Some(reason) = scan.stopped {
            let dropped = file_len - scan.batch_end;
            let rest = bytes.get(scan.batch_end as usize..).unwrap_or_default();
            let mark = frame::torn_mark(rest, scan.batch_end);
            // A crash can tear only a batch that was not synced, and no mark comes after that. The whole batch goes then, also if
            // some of its frames are whole. Only a mark that did not reach the disk itself leaves it open what was synced; then
            // damage in the last batch looks like a torn one, and is cut.
            if scan.was_synced {
                return Err(corrupt(format!(
                    "{reason}, in what was synced: damage, and not a write cut short"
                )));
            }
            if dropped > mark + MAX_BATCH_BYTES {
                return Err(corrupt(format!(
                    "{reason}, {dropped} bytes before its end: more than one batch"
                )));
            }
            self.disk()
                .truncate(&seg.path, scan.batch_end)
                .map_err(io(&seg.path, "truncate"))?;
            // Synced before anything is appended: otherwise a crash could write the next batch's
            // pages back over a file whose old length survived, and old frames past it would read
            // as part of that batch.
            self.disk().sync(&seg.path).map_err(io(&seg.path, "sync"))?;
            self.recovered = Some(Truncation {
                path: seg.path.clone(),
                kept_bytes: scan.batch_end,
                dropped_bytes: dropped,
                reason: match mark == dropped {
                    true => format!(
                        "the mark behind the last batch was cut short at offset {}",
                        scan.batch_end
                    ),
                    false => reason,
                },
            });
        }
        let kept = scan.frames.get(..scan.batch_frames).unwrap_or_default();
        let offsets = kept.iter().step_by(INDEX_STRIDE as usize).map(|(o, _)| *o).collect();
        Ok(Some(Active {
            seg: seg.clone(),
            version: header.kind_version,
            len: scan.batch_end,
            marked: scan.marked == scan.batch_end,
            count: kept.len() as u64,
            offsets,
        }))
    }

    /// The segment's header, checked against this log. The format is read first, so that a later one is not called damage.
    fn header(&self, seg: &Segment, bytes: &[u8]) -> Result<frame::Header, DiskError> {
        let h = frame::decode_header(bytes).map_err(|e| match e {
            HeaderError::Format(found) => DiskError::UnsupportedFormat {
                path: seg.path.clone(),
                found,
            },
            e => DiskError::Corrupt {
                path: seg.path.clone(),
                reason: format!("its header is unreadable ({e:?})"),
            },
        })?;
        self.check_header(&seg.path, &h, seg.base, seg.generation)?;
        Ok(h)
    }

    fn check_header(&self, path: &Path, h: &frame::Header, base: u64, generation: u32) -> Result<(), DiskError> {
        if h.kind != self.kind.name {
            return Err(DiskError::WrongKind {
                path: path.to_path_buf(),
                expected: self.kind.name.into(),
                found: h.kind.clone(),
            });
        }
        if h.kind_version > self.kind.version {
            return Err(DiskError::VersionMismatch {
                path: path.to_path_buf(),
                kind: h.kind.clone(),
                found: h.kind_version,
                expected: self.kind.version,
            });
        }
        if h.base != base {
            return Err(DiskError::Corrupt {
                path: path.to_path_buf(),
                reason: format!("its header says it starts at {}, its name {base}", h.base),
            });
        }
        if h.generation != generation {
            return Err(DiskError::Corrupt {
                path: path.to_path_buf(),
                reason: format!(
                    "its header says generation {}, its directory {generation}",
                    h.generation
                ),
            });
        }
        Ok(())
    }

    /// A torn tail cut when the log was opened, if any.
    pub fn recovered(&self) -> Option<&Truncation> {
        self.recovered.as_ref()
    }

    /// Where the log begins and ends now.
    pub fn head(&self) -> LogHead {
        let first_kept = self
            .sealed
            .first()
            .or(self.active.as_ref().map(|a| &a.seg))
            .map_or(self.next, |s| s.base);
        LogHead {
            generation: self.generation,
            first_kept,
            last: self.next - 1,
            stamps: self.stamps.seq,
        }
    }

    /// Stamps the entry at `position` of `generation`, which must be the current one, with `bytes`
    /// in place of an earlier stamp, and returns the stamp's number once it is durable. Only a written entry that retention kept can be
    /// stamped, so a stamp never exists without its entry, before or after a crash.
    pub fn stamp(&mut self, generation: u32, position: u64, bytes: &[u8]) -> Result<u64, DiskError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if generation != self.generation {
            return Err(DiskError::NotCurrent {
                generation,
                current: self.generation,
            });
        }
        let head = self.head();
        if position < head.first_kept || position > head.last {
            return Err(DiskError::NoSuchPosition(position));
        }
        let generation = self.generation;
        self.sync_path(generation)?;
        let gen_dir = self.gen_dir(generation);
        let disk = self.home.disk().clone();
        let result = self
            .stamps
            .add(&*disk, &stamps_path(&gen_dir), &gen_dir, position, bytes);
        if let Err(e @ DiskError::Io { .. }) = &result {
            self.failed = Some(e.clone());
        }
        result
    }

    /// The stamps of generation `g` set after stamp `seq`, by seq, at most `limit` and together at most `bytes`, as [`Log::range`]
    /// counts them.
    pub fn stamps_after(&self, g: u32, seq: u64, limit: usize, bytes: u64) -> Result<Vec<StampRecord>, DiskError> {
        Ok(self.stamps_page(g, seq, limit, bytes)?.0)
    }

    /// The same, and whether there are more.
    pub(super) fn stamps_page(
        &self,
        g: u32,
        seq: u64,
        limit: usize,
        bytes: u64,
    ) -> Result<(Vec<StampRecord>, bool), DiskError> {
        if g == self.generation {
            return Ok(self.stamps.after(seq, limit, bytes));
        }
        Ok(Stamps::load(self.disk(), &stamps_path(&self.gen_dir(g)), 0, false)?.after(seq, limit, bytes))
    }

    /// Appends `entries` as one batch and returns their positions once they are durable: one sync of the segment. A batch that starts a
    /// segment syncs the one before it and the directories too. After an error of the disk it is not known whether they are there, and
    /// nothing more is taken until the log is opened again.
    pub fn append_batch(&mut self, entries: &[Vec<u8>]) -> Result<RangeInclusive<u64>, DiskError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if self.trim_pending {
            self.retain()?;
        }
        let (frames, offsets) = self.frames_for(entries)?;
        let result = self.append_frames(entries.len() as u64, frames, offsets);
        if let Err(e) = &result {
            self.failed = Some(e.clone());
        }
        result
    }

    fn append_frames(
        &mut self,
        count: u64,
        frames: Vec<u8>,
        offsets: Vec<u64>,
    ) -> Result<RangeInclusive<u64>, DiskError> {
        let first = self.next;
        let len = frames.len() as u64;
        let roll = match &self.active {
            None => true,
            Some(a) => a.version != self.kind.version || (a.count > 0 && a.len + len > self.options.segment_bytes),
        };
        if roll {
            // An empty segment (left by a torn first batch) has this batch's base, so it is
            // replaced, not sealed: the new segment takes its name.
            match self.active.take() {
                Some(a) if a.count == 0 => self.disk().remove(&a.seg.path).map_err(io(&a.seg.path, "remove"))?,
                other => {
                    self.active = other;
                    self.seal()?;
                }
            }
            let gen_dir = self.gen_dir(self.generation);
            create_dirs(self.disk(), &gen_dir)?;
            let path = seg_path(&gen_dir, first);
            // Synced before any batch is written, so a header that can't be read belongs to a segment without entries, or is
            // damaged.
            let header = frame::encode_header(self.kind.name, self.kind.version, self.generation, first);
            let header_len = header.len() as u64;
            self.write_synced(&path, &header)?;
            self.write_synced(&path, &frames)?;
            self.disk().sync_dir(&gen_dir).map_err(io(&gen_dir, "sync"))?;
            let seg = Segment {
                base: first,
                generation: self.generation,
                path,
                len: None,
            };
            self.active = Some(Active {
                seg,
                version: self.kind.version,
                len: header_len,
                marked: false,
                count: 0,
                offsets: Vec::new(),
            });
        } else if let Some(a) = &self.active {
            let path = a.seg.path.clone();
            self.write_synced(&path, &frames)?;
        }
        self.sync_path(self.generation)?;
        if let Some(a) = &mut self.active {
            for (i, off) in offsets.into_iter().enumerate() {
                if (a.count + i as u64).is_multiple_of(INDEX_STRIDE) {
                    a.offsets.push(a.len + off);
                }
            }
            a.len += len;
            a.count += count;
            a.marked = false;
        }
        self.next = first + count;
        self.mark_synced()?;
        // The batch is durable whatever retention does now.
        let _ = self.retain();
        Ok(first..=self.next - 1)
    }

    /// Says behind the last batch that it is synced.
    fn mark_synced(&mut self) -> Result<(), DiskError> {
        let disk = self.home.disk().clone();
        if let Some(a) = &mut self.active {
            let mark = frame::mark(a.len);
            disk.append(&a.seg.path, &mark).map_err(io(&a.seg.path, "append to"))?;
            a.len += mark.len() as u64;
            a.marked = true;
        }
        Ok(())
    }

    fn frames_for(&self, entries: &[Vec<u8>]) -> Result<(Vec<u8>, Vec<u64>), DiskError> {
        if entries.is_empty() {
            return Err(DiskError::EmptyBatch);
        }
        let bytes: u64 = entries.iter().map(|e| e.len() as u64 + FRAME_OVERHEAD).sum();
        if bytes > MAX_BATCH_BYTES {
            return Err(DiskError::BatchTooLarge { bytes });
        }
        let mut out = Vec::with_capacity(bytes as usize);
        let mut offsets = Vec::with_capacity(entries.len());
        for (i, e) in entries.iter().enumerate() {
            offsets.push(out.len() as u64);
            frame::push_frame(&mut out, e, i + 1 == entries.len());
        }
        Ok((out, offsets))
    }

    fn write_synced(&self, path: &Path, bytes: &[u8]) -> Result<(), DiskError> {
        self.disk().append(path, bytes).map_err(io(path, "append to"))?;
        self.disk().sync(path).map_err(io(path, "sync"))
    }

    /// Syncs generation `g`'s directory and each one above it up to the home, once per opened
    /// log, before its first acknowledgement.
    fn sync_path(&mut self, g: u32) -> Result<(), DiskError> {
        if self.path_synced {
            return Ok(());
        }
        let logs = self.dir.parent().map(Path::to_path_buf);
        for dir in [
            Some(self.gen_dir(g)),
            Some(self.dir.clone()),
            logs,
            Some(self.home.dir().to_path_buf()),
        ]
        .into_iter()
        .flatten()
        {
            self.disk().sync_dir(&dir).map_err(io(&dir, "sync"))?;
        }
        self.path_synced = true;
        Ok(())
    }

    /// Moves the active segment to the sealed list. First the mark at its end is synced: from then on, what is damaged there is never
    /// taken for a write that was cut short. Then its index is written and synced with its directory. It says the same to whoever finds
    /// this segment as the last one, because a crash came before the next.
    fn seal(&mut self) -> Result<(), DiskError> {
        if self.active.as_ref().is_some_and(|a| !a.marked) {
            self.mark_synced()?;
        }
        if let Some(path) = self.active.as_ref().map(|a| &a.seg.path) {
            self.disk().sync(path).map_err(io(path, "sync"))?;
        }
        if let Some(a) = self.active.take() {
            let idx = a.seg.path.with_extension("idx");
            let parent = self.gen_dir(a.seg.generation);
            let synced = self
                .disk()
                .write(&idx, &a.index().encode())
                .and_then(|()| self.disk().sync(&idx))
                .and_then(|()| self.disk().sync_dir(&parent));
            self.sealed.push(Segment {
                len: Some(a.len),
                ..a.seg
            });
            synced.map_err(io(&idx, "seal"))?;
        }
        Ok(())
    }

    /// Removes the oldest sealed segments of the current generation while it is over a bound. If it fails it is tried again before the
    /// next batch. A segment whose file is gone is no longer the log's, whatever comes after: whoever asks for its entries is told that
    /// they were removed.
    fn retain(&mut self) -> Result<(), DiskError> {
        let Retention { max_entries, max_bytes } = self.options.retention;
        let was_pending = std::mem::replace(&mut self.trim_pending, true);
        let mut bytes = if max_bytes.is_some() { self.bytes_held()? } else { 0 };
        let mut removed = false;
        while let Some(oldest) = self.sealed.first().cloned() {
            let over_entries = max_entries.is_some_and(|m| self.next - oldest.base > m);
            if !over_entries && !max_bytes.is_some_and(|m| bytes > m) {
                break;
            }
            self.remove_file(&oldest.path)?;
            self.sealed.remove(0);
            removed = true;
            // Without its segment an index says nothing, and it is gone with the generation at the latest.
            self.remove_file(&oldest.path.with_extension("idx"))?;
            bytes = bytes.saturating_sub(oldest.len.unwrap_or(0));
        }
        if removed || was_pending {
            let gen_dir = self.gen_dir(self.generation);
            self.disk().sync_dir(&gen_dir).map_err(io(&gen_dir, "sync"))?;
            let first_kept = self.head().first_kept;
            let disk = self.home.disk().clone();
            self.stamps
                .retain(&*disk, &stamps_path(&gen_dir), &gen_dir, first_kept)?;
        }
        self.trim_pending = false;
        Ok(())
    }

    /// Removes a file, if it is there.
    fn remove_file(&self, path: &Path) -> Result<(), DiskError> {
        match self.disk().remove(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io(path, "remove")(e)),
            _ => Ok(()),
        }
    }

    /// Bytes in the current generation's segments. A sealed segment's length is learned once,
    /// from its index, and kept.
    fn bytes_held(&mut self) -> Result<u64, DiskError> {
        let mut total = self.active.as_ref().map_or(0, |a| a.len);
        for i in 0..self.sealed.len() {
            let Some(seg) = self.sealed.get(i).cloned() else { break };
            let len = match seg.len {
                Some(len) => len,
                None => self.index_of(&seg)?.data_end,
            };
            if let Some(s) = self.sealed.get_mut(i) {
                s.len = Some(len);
            }
            total += len;
        }
        Ok(total)
    }

    /// Starts a new generation: positions restart at 1 and the old one becomes read-only, kept
    /// until dropped.
    pub fn new_generation(&mut self) -> Result<u32, DiskError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let result = self.start_generation();
        if let Err(e) = &result {
            self.failed = Some(e.clone());
        }
        result
    }

    fn start_generation(&mut self) -> Result<u32, DiskError> {
        let next = self.generation + 1;
        let gen_dir = self.gen_dir(next);
        // Finished before the next one is there, since then nobody opens it to recover it.
        self.seal()?;
        let current = self.gen_dir(self.generation);
        self.stamps.finish(self.home.disk().as_ref(), &stamps_path(&current))?;
        create_dirs(self.disk(), &gen_dir)?;
        self.sync_path(next)?;
        *self = Log {
            home: self.home.clone(),
            dir: self.dir.clone(),
            kind: self.kind,
            options: self.options,
            generation: next,
            sealed: Vec::new(),
            active: None,
            next: 1,
            recovered: None,
            failed: None,
            trim_pending: false,
            path_synced: true,
            stamps: Stamps::default(),
        };
        Ok(next)
    }

    /// The generations on disk, oldest first.
    pub fn generations(&self) -> Result<Vec<u32>, DiskError> {
        match self.disk().list(&self.dir) {
            Ok(names) => Ok(generations_in(&names)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(vec![self.generation]),
            Err(e) => Err(io(&self.dir, "list")(e)),
        }
    }

    /// Removes an old generation's files. The current generation cannot be dropped.
    pub fn drop_generation(&mut self, g: u32) -> Result<(), DiskError> {
        if g == self.generation {
            return Err(DiskError::CurrentGeneration(g));
        }
        let gen_dir = self.gen_dir(g);
        let names = match self.disk().list(&gen_dir) {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(DiskError::NoSuchGeneration(g)),
            Err(e) => return Err(io(&gen_dir, "list")(e)),
        };
        for name in names {
            let path = gen_dir.join(name);
            self.disk().remove(&path).map_err(io(&path, "remove"))?;
        }
        self.disk().remove_dir(&gen_dir).map_err(io(&gen_dir, "remove"))?;
        self.disk().sync_dir(&self.dir).map_err(io(&self.dir, "sync"))
    }

    /// The entries of generation `g` with positions in `from..=to`, from `from` up (`Forward`) or from `to` down (`Backward`): at most
    /// `limit`, and together at most `bytes`, where each counts [`super::ENTRY_OVERHEAD`] more than itself and its stamp. One comes in any
    /// case, however large it is. Whoever wants all goes on behind the last one until nothing comes.
    ///
    /// Reads only the segments that hold them, and of these not much more than `bytes`. Asking for a position that retention removed is
    /// `Trimmed`, never a silent skip.
    pub fn range(
        &self,
        g: u32,
        from: u64,
        to: u64,
        limit: usize,
        bytes: u64,
        order: Order,
    ) -> Result<Vec<LogEntry>, DiskError> {
        Ok(self.page(g, from, to, limit, bytes, order)?.0)
    }

    /// The same, and whether there are more of them in `from..=to`.
    pub(super) fn page(
        &self,
        g: u32,
        from: u64,
        to: u64,
        limit: usize,
        bytes: u64,
        order: Order,
    ) -> Result<(Vec<LogEntry>, bool), DiskError> {
        let (segments, head) = if g == self.generation {
            let mut segs = self.sealed.clone();
            segs.extend(self.active.as_ref().map(|a| a.seg.clone()));
            (segs, self.head())
        } else {
            let segs = self.segments_of(g)?;
            let Some(last) = segs.last() else {
                return Err(DiskError::NoSuchGeneration(g));
            };
            let first_kept = segs.first().map_or(1, |s| s.base);
            let last_pos = last.base + self.index_of(last)?.count - 1;
            (
                segs,
                LogHead {
                    generation: g,
                    first_kept,
                    last: last_pos,
                    stamps: 0,
                },
            )
        };
        // Positions start at 1, so anything below `first_kept` past 1 was removed by retention.
        if from < head.first_kept && head.first_kept > 1 {
            return Err(DiskError::Trimmed {
                first_kept: head.first_kept,
            });
        }
        let from = from.max(1);
        let to = to.min(head.last);
        if from > to || limit == 0 {
            return Ok((Vec::new(), from <= to));
        }
        let asked = (to - from).saturating_add(1);
        let span = asked.min(limit as u64);
        let (lo, hi) = match order {
            Order::Forward => (from, from + span - 1),
            Order::Backward => (to + 1 - span, to),
        };
        // The current generation's stamps are in memory, an old one's in its file.
        let old;
        let stamps = if g == self.generation {
            &self.stamps
        } else {
            old = Stamps::load(self.disk(), &stamps_path(&self.gen_dir(g)), head.first_kept, false)?;
            &old
        };
        let mut parts = Vec::new();
        for (i, seg) in segments.iter().enumerate() {
            let end = segments.get(i + 1).map_or(head.last, |n| n.base - 1);
            if seg.base <= hi && end >= lo {
                parts.push((seg, lo.max(seg.base), hi.min(end)));
            }
        }
        if order == Order::Backward {
            parts.reverse();
        }
        let mut page = Taken::new(bytes);
        for (seg, lo, hi) in parts {
            if !self.read_segment(seg, lo, hi, order, stamps, &mut page)? {
                return Ok((page.items, true));
            }
        }
        Ok((page.items, span < asked))
    }

    /// Puts the entries `lo..=hi` of `seg` on `page`, in `order`, upgraded to the current version and with their stamps. `false` if not all
    /// of them fit.
    fn read_segment(
        &self,
        seg: &Segment,
        mut lo: u64,
        mut hi: u64,
        order: Order,
        stamps: &Stamps,
        page: &mut Taken<LogEntry>,
    ) -> Result<bool, DiskError> {
        if page.is_full() {
            return Ok(false);
        }
        let head = self.disk().read_at(&seg.path, 0, MAX_HEADER);
        let header = self.header(seg, &head.map_err(io(&seg.path, "read"))?)?;
        let index = match &self.active {
            Some(a) if a.seg.base == seg.base && a.seg.path == seg.path => a.index(),
            _ => self.index_of(seg)?,
        };
        // The index knows where every so many entries begin. What lies between two such places is read as a whole.
        let slot = |position: u64| (position - seg.base) / index.stride;
        let first_of = |slot: u64| seg.base + slot * index.stride;
        let offset = |slot: u64| index.offsets.get(slot as usize).copied().unwrap_or(index.data_end);
        while lo <= hi {
            if page.is_full() {
                return Ok(false);
            }
            // As much at once as there is room for, and at least from one place to the next.
            let (mut first, mut last) = match order {
                Order::Forward => (slot(lo), slot(lo)),
                Order::Backward => (slot(hi), slot(hi)),
            };
            let fits = |first, last| offset(last + 1).saturating_sub(offset(first)) <= page.left;
            match order {
                Order::Forward => {
                    while last < slot(hi) && fits(first, last + 1) {
                        last += 1;
                    }
                }
                Order::Backward => {
                    while first > slot(lo) && fits(first - 1, last) {
                        first -= 1;
                    }
                }
            }
            let bytes = self.read_frames(seg, offset(first), offset(last + 1))?;
            let mut found: Vec<(u64, std::ops::Range<usize>)> = (first_of(first)..).zip(bytes.1).collect();
            let end = hi.min(first_of(last + 1) - 1);
            if found.last().is_none_or(|(position, _)| *position < end) {
                let at = found.last().map_or(first_of(first) - 1, |(position, _)| *position);
                let reason = format!("it ends at {at} where its neighbours say {end}");
                return Err(DiskError::corrupt(&seg.path, reason));
            }
            found.retain(|(position, _)| (lo..=hi).contains(position));
            if order == Order::Backward {
                found.reverse();
            }
            for (position, range) in found {
                let raw = bytes.0.get(range).unwrap_or_default();
                let bytes = if header.kind_version == self.kind.version {
                    raw.to_vec()
                } else {
                    (self.kind.upgrade)(header.kind_version, raw).map_err(|reason| DiskError::Upgrade {
                        path: seg.path.clone(),
                        position,
                        found: header.kind_version,
                        reason,
                    })?
                };
                let entry = LogEntry {
                    position,
                    bytes,
                    stamp: stamps.get(position).cloned(),
                };
                let size = entry.size();
                if !page.fits(size) {
                    return Ok(false);
                }
                page.push(entry, size);
            }
            match order {
                Order::Forward => lo = first_of(last + 1),
                Order::Backward => hi = first_of(first) - 1,
            }
        }
        Ok(true)
    }

    /// The bytes from `start` to `end`, both the boundaries of frames, and where the payloads are in them.
    fn read_frames(
        &self,
        seg: &Segment,
        start: u64,
        end: u64,
    ) -> Result<(Vec<u8>, Vec<std::ops::Range<usize>>), DiskError> {
        let bytes = self.disk().read_at(&seg.path, start, end.saturating_sub(start));
        let bytes = bytes.map_err(io(&seg.path, "read"))?;
        let scan = frame::scan(&bytes, 0, start);
        // So all of it has to read; only a batch may be open.
        if scan.end != end {
            let reason = scan
                .stopped
                .unwrap_or_else(|| format!("its frames end at {}, its index says {end}", scan.end));
            return Err(DiskError::corrupt(&seg.path, reason));
        }
        let payloads = scan.frames.into_iter().map(|(_, payload)| payload).collect();
        Ok((bytes, payloads))
    }

    /// A sealed segment's index, rebuilt (and rewritten) from the segment when missing, damaged or
    /// not this segment's.
    fn index_of(&self, seg: &Segment) -> Result<Index, DiskError> {
        let idx_path = seg.path.with_extension("idx");
        if let Some(index) = self
            .disk()
            .read(&idx_path)
            .ok()
            .and_then(|b| Index::decode(&b))
            .filter(|i| i.base == seg.base)
        {
            return Ok(index);
        }
        let bytes = self.disk().read(&seg.path).map_err(io(&seg.path, "read"))?;
        let header = self.header(seg, &bytes)?;
        let scan = frame::scan(&bytes, header.len as usize, 0);
        frame::check_finished(&scan, bytes.len() as u64).map_err(|reason| DiskError::corrupt(&seg.path, reason))?;
        let offsets = scan
            .frames
            .iter()
            .step_by(INDEX_STRIDE as usize)
            .map(|(o, _)| *o)
            .collect();
        let index = Index {
            base: seg.base,
            count: scan.frames.len() as u64,
            data_end: scan.batch_end,
            stride: INDEX_STRIDE,
            offsets,
        };
        let _ = self.disk().write(&idx_path, &index.encode());
        Ok(index)
    }

    /// Removes the whole log, every generation.
    pub fn remove(self) -> Result<(), DiskError> {
        let gone = |r: std::io::Result<()>, path: &Path| match r {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io(path, "remove")(e)),
            _ => Ok(()),
        };
        for g in self.generations()? {
            let gen_dir = self.gen_dir(g);
            for name in self.disk().list(&gen_dir).unwrap_or_default() {
                let path = gen_dir.join(name);
                gone(self.disk().remove(&path), &path)?;
            }
            gone(self.disk().remove_dir(&gen_dir), &gen_dir)?;
        }
        gone(self.disk().remove_dir(&self.dir), &self.dir)?;
        if let Some(parent) = self.dir.parent() {
            self.disk().sync_dir(parent).map_err(io(parent, "sync"))?;
        }
        Ok(())
    }
}

fn generations_in(names: &[String]) -> Vec<u32> {
    let mut gens: Vec<u32> = names.iter().filter_map(|n| n.strip_prefix('g')?.parse().ok()).collect();
    gens.sort_unstable();
    gens
}
