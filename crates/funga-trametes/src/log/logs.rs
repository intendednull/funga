//! The logs that a [`super::LogPlugin`] has open, and their last entries in memory.

use super::plugin::{Appended, LogFailure, LogStats, Page, ReadRange};
use super::{Log, LogEntry, LogHead, LogKind, LogOptions, Order, Taken};
use crate::disk::{DiskError, Home};
use crate::later::Later;
use crate::messages::MAX_KEY_BYTES;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// How many logs are kept open, and how many of their last entries in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailCache {
    pub per_log_entries: usize,
    pub per_log_bytes: u64,
    /// Of all logs together. Past it the logs that were used longest ago lose theirs.
    pub total_bytes: u64,
    pub max_open: usize,
}

impl Default for TailCache {
    fn default() -> Self {
        Self {
            per_log_entries: 256,
            per_log_bytes: 1 << 20,
            total_bytes: 16 << 20,
            max_open: 128,
        }
    }
}

struct Open {
    log: Log,
    /// The last entries of the current generation, without a gap, up to the head.
    tail: VecDeque<LogEntry>,
    bytes: u64,
    used: u64,
}

/// The open logs. The group loses this when it crashes, and opens them again.
pub(crate) struct Logs {
    /// Looks at the suspects. Every operation asks for it before it does anything, since one that crashes takes this value with it,
    /// and the next one has to go through all heads.
    pub repair: Later,
    home: Home,
    kind: LogKind,
    options: LogOptions,
    cache: TailCache,
    open: BTreeMap<String, Open>,
    clock: u64,
    bytes: u64,
    /// Keys whose published head may be behind the disk, in the order in which they are looked at, and the same as a set: a restart
    /// makes thousands at once.
    suspect: VecDeque<String>,
    suspect_set: BTreeSet<String>,
    /// All published heads have been made suspects, as they must be when this is new.
    pub swept: bool,
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= MAX_KEY_BYTES
}

fn refused(e: DiskError) -> LogFailure {
    LogFailure::Refused { reason: e.to_string() }
}

impl Logs {
    pub fn new(home: Home, kind: LogKind, options: LogOptions, cache: TailCache, repair: Later) -> Self {
        Self {
            repair,
            home,
            kind,
            options,
            cache,
            open: BTreeMap::new(),
            clock: 0,
            bytes: 0,
            suspect: VecDeque::new(),
            suspect_set: BTreeSet::new(),
            swept: false,
        }
    }

    pub fn stats(&self) -> LogStats {
        let entries = self.open.values().map(|o| o.tail.len() as u64).sum();
        LogStats {
            open_logs: self.open.len() as u32,
            cached_entries: entries,
            cached_bytes: self.bytes,
        }
    }

    /// The log at `key`, opened if it is not; the least recently used one is closed past the bound.
    fn get(&mut self, key: &str) -> Result<&mut Open, LogFailure> {
        self.clock += 1;
        if !self.open.contains_key(key) {
            let log = self.home.log(key, self.kind, self.options).map_err(refused)?;
            while self.open.len() >= self.cache.max_open.max(1) {
                let Some(oldest) = self.open.iter().min_by_key(|(_, o)| o.used).map(|(k, _)| k.clone()) else {
                    break;
                };
                self.close(&oldest);
            }
            self.open.insert(
                key.to_owned(),
                Open {
                    log,
                    tail: VecDeque::new(),
                    bytes: 0,
                    used: 0,
                },
            );
        }
        let clock = self.clock;
        let open = self.open.get_mut(key).ok_or_else(|| LogFailure::Refused {
            reason: format!("log {key} was not opened"),
        })?;
        open.used = clock;
        Ok(open)
    }

    /// A key that no log can have is none, since it would never be repaired.
    pub fn mark_suspect(&mut self, key: &str) {
        if valid_key(key) && self.suspect_set.insert(key.to_owned()) {
            self.suspect.push_back(key.to_owned());
        }
    }

    fn close(&mut self, key: &str) {
        if let Some(o) = self.open.remove(key) {
            self.bytes = self.bytes.saturating_sub(o.bytes);
        }
    }

    fn clear_tail(&mut self, key: &str) {
        if let Some(o) = self.open.get_mut(key) {
            self.bytes = self.bytes.saturating_sub(o.bytes);
            o.tail.clear();
            o.bytes = 0;
        }
    }

    pub fn head(&mut self, key: &str) -> Result<LogHead, LogFailure> {
        Ok(self.get(key)?.log.head())
    }

    pub fn append(
        &mut self,
        key: &str,
        expect_next: Option<u64>,
        entries: Vec<Vec<u8>>,
    ) -> Result<Appended, LogFailure> {
        let cache = self.cache;
        let open = self.get(key)?;
        let next = open.log.head().last + 1;
        if expect_next.is_some_and(|n| n != next) {
            return Err(LogFailure::NotAt { next });
        }
        let range = match open.log.append_batch(&entries) {
            Ok(r) => r,
            Err(e) => {
                // A write may have begun, and what is on disk is known only when the log is opened again, which the handler does
                // when it reads the head. A batch that was refused before any write leaves the log open.
                if !matches!(e, DiskError::EmptyBatch | DiskError::BatchTooLarge { .. }) {
                    self.close(key);
                }
                return Err(refused(e));
            }
        };
        let head = open.log.head();
        let before = open.bytes;
        if open.tail.back().is_some_and(|e| e.position + 1 != *range.start()) {
            open.tail.clear();
            open.bytes = 0;
        }
        for (position, bytes) in range.clone().zip(entries) {
            open.bytes += bytes.len() as u64;
            open.tail.push_back(LogEntry {
                position,
                bytes,
                stamp: None,
            });
        }
        while open.tail.front().is_some_and(|e| e.position < head.first_kept)
            || open.tail.len() > cache.per_log_entries
            || open.bytes > cache.per_log_bytes
        {
            let Some(e) = open.tail.pop_front() else { break };
            open.bytes = open.bytes.saturating_sub(e.bytes.len() as u64);
        }
        let after = open.bytes;
        self.bytes = self.bytes.saturating_sub(before) + after;
        self.within_budget(key);
        Ok(Appended {
            generation: head.generation,
            first: *range.start(),
            last: *range.end(),
        })
    }

    /// Drops whole tails, least recently used first and the one just written to last, until the
    /// total fits.
    fn within_budget(&mut self, newest: &str) {
        while self.bytes > self.cache.total_bytes {
            let victim = self
                .open
                .iter()
                .filter(|(_, o)| o.bytes > 0)
                .min_by_key(|(k, o)| (k.as_str() == newest, o.used))
                .map(|(k, _)| k.clone());
            let Some(k) = victim else { break };
            self.clear_tail(&k);
        }
    }

    pub fn range(&mut self, r: &ReadRange) -> Result<Page, LogFailure> {
        let limit = r.limit as usize;
        let open = self.get(&r.key)?;
        let head = open.log.head();
        let generation = r.generation.unwrap_or(head.generation);
        let failure = |e| match e {
            DiskError::Trimmed { first_kept } => LogFailure::Trimmed { generation, first_kept },
            DiskError::NoSuchGeneration(_) => LogFailure::Gone { head },
            e => refused(e),
        };
        let cached = match generation == head.generation {
            true => from_tail(&open.tail, head, r),
            false => None,
        };
        let (entries, more) = match cached {
            Some(page) => page?,
            None => open
                .log
                .page(generation, r.from, r.to, limit, r.bytes, r.order)
                .map_err(failure)?,
        };
        let (stamps, more_stamps) = match r.stamps_after {
            Some(after) => open
                .log
                .stamps_page(generation, after, limit, r.bytes)
                .map_err(refused)?,
            None => (Vec::new(), false),
        };
        Ok(Page {
            generation,
            entries,
            more,
            head,
            stamps,
            more_stamps,
        })
    }

    pub fn stamp(&mut self, key: &str, generation: u32, position: u64, bytes: Vec<u8>) -> Result<u64, LogFailure> {
        let open = self.get(key)?;
        match open.log.stamp(generation, position, &bytes) {
            Ok(seq) => {
                if let Some(e) = open.tail.iter_mut().find(|e| e.position == position) {
                    e.stamp = Some(bytes);
                }
                Ok(seq)
            }
            Err(e @ DiskError::Io { .. }) => {
                self.close(key);
                Err(refused(e))
            }
            Err(DiskError::NotCurrent { .. } | DiskError::NoSuchPosition(_)) => {
                Err(LogFailure::NotStampable { head: open.log.head() })
            }
            Err(e) => Err(refused(e)),
        }
    }

    pub fn new_generation(&mut self, key: &str) -> Result<u32, LogFailure> {
        let result = self.get(key)?.log.new_generation();
        self.clear_tail(key);
        result.map_err(|e| {
            self.close(key);
            refused(e)
        })
    }

    pub fn drop_log(&mut self, key: &str, generation: Option<u32>) -> Result<(), LogFailure> {
        let open = self.get(key)?;
        // If nothing was removed, the log stays open with what it has in memory.
        let mut answered = false;
        let result = match generation {
            Some(g) => open.log.drop_generation(g).map_err(|e| match e {
                DiskError::NoSuchGeneration(_) => {
                    answered = true;
                    LogFailure::Gone { head: open.log.head() }
                }
                e @ DiskError::CurrentGeneration(_) => {
                    answered = true;
                    refused(e)
                }
                e => refused(e),
            }),
            None => match open.log.new_generation() {
                Err(e) => Err(refused(e)),
                // Moved: the old generations go, and a failure says where the log now is.
                Ok(current) => open
                    .log
                    .generations()
                    .and_then(|gens| {
                        gens.into_iter()
                            .filter(|&g| g != current)
                            .try_for_each(|g| open.log.drop_generation(g))
                    })
                    .map_err(|e| LogFailure::Refused {
                        reason: format!(
                            "the log moved to generation {current}, but an older one could not be dropped: {e}"
                        ),
                    }),
            },
        };
        if !answered {
            self.clear_tail(key);
            if result.is_err() {
                self.close(key);
            }
        }
        result
    }

    /// The next suspect whose log can be read, with its true head, or `None` once `tries` is used up. One that can't be read goes to
    /// the end, so it does not hold up the others.
    pub fn next_repaired(&mut self, tries: &mut usize) -> Option<(String, LogHead)> {
        while let Some(left) = tries.checked_sub(1) {
            *tries = left;
            let key = self.suspect.pop_front()?;
            match self.head(&key) {
                Ok(head) => return Some((key, head)),
                Err(_) => self.suspect.push_back(key),
            }
        }
        None
    }

    /// Says what became of a suspect that [`Logs::next_repaired`] gave.
    pub fn repaired(&mut self, key: String, published: bool) {
        if published {
            self.suspect_set.remove(&key);
        } else {
            self.suspect.push_back(key);
        }
    }

    /// How many suspects one look takes.
    pub fn repairs_now(&self) -> usize {
        self.options.repair_per_tick.max(1).min(self.suspect.len())
    }

    pub fn has_suspects(&self) -> bool {
        !self.suspect.is_empty()
    }
}

/// The entries asked for, and whether there are more, if all of them are in memory.
fn from_tail(
    tail: &VecDeque<LogEntry>,
    head: LogHead,
    r: &ReadRange,
) -> Option<Result<(Vec<LogEntry>, bool), LogFailure>> {
    if r.from < head.first_kept && head.first_kept > 1 {
        return Some(Err(LogFailure::Trimmed {
            generation: head.generation,
            first_kept: head.first_kept,
        }));
    }
    let (from, to) = (r.from.max(1), r.to.min(head.last));
    if from > to || r.limit == 0 {
        return Some(Ok((Vec::new(), from <= to)));
    }
    let asked = (to - from).saturating_add(1);
    let span = asked.min(u64::from(r.limit));
    let (lo, hi) = match r.order {
        Order::Forward => (from, from + span - 1),
        Order::Backward => (to + 1 - span, to),
    };
    let first = tail.front()?.position;
    if lo < first || hi > tail.back()?.position {
        return None;
    }
    let mut wanted: Vec<&LogEntry> = tail.iter().skip((lo - first) as usize).take(span as usize).collect();
    if r.order == Order::Backward {
        wanted.reverse();
    }
    let mut page = Taken::new(r.bytes);
    for e in wanted {
        if !page.fits(e.size()) {
            return Some(Ok((page.items, true)));
        }
        page.push(e.clone(), e.size());
    }
    Some(Ok((page.items, span < asked)))
}
