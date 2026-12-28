//! The logs of a home as a plugin.
//!
//! One group serves them all and reads and writes the disk in its handlers, so a long read holds up the appends behind it. A log is
//! opened when it is first asked for.
//!
//! The published head of a log can be behind the disk: an append may have become durable in a handler that failed afterwards. A key
//! for which that may be so is a suspect, and suspects are looked at a few at a time. The list of them is lost when the group
//! crashes, so then, and at each start, all published heads are suspects.

use super::logs::{Logs, TailCache};
use super::{LogEntry, LogHead, LogKind, LogOptions, Order, StampRecord};
use crate::disk::Home;
use crate::later::Later;
use funga_stroma::{
    CallError, Codec, Face, FamilyRead, FamilySlot, In, Key, Local, Message, Plugin, Read, Reply, Setup, SetupError,
    State, To,
};

/// Where a batch went.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct Appended {
    pub generation: u32,
    pub first: u64,
    pub last: u64,
}

/// What a [`ReadRange`] found.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct Page {
    pub generation: u32,
    pub entries: Vec<LogEntry>,
    /// There are more entries in `from..=to`. Ask again from behind the last one or, backward, up to before it.
    pub more: bool,
    pub head: LogHead,
    /// The stamps that were set after `stamps_after`, if that was given, in their order.
    pub stamps: Vec<StampRecord>,
    /// There are more stamps. Ask again with the number of the last one as `stamps_after`.
    pub more_stamps: bool,
}

/// Why a log did not do what was asked.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum LogFailure {
    /// Retention removed the entries asked for; read on from `first_kept`.
    Trimmed { generation: u32, first_kept: u64 },
    /// There is no such generation, or no longer; `head` is the log as it is now.
    Gone { head: LogHead },
    /// The next position is `next` and not the one that `expect_next` said. Nothing was appended.
    NotAt { next: u64 },
    /// The entry can't be stamped: it is not written yet, or removed, or of an earlier generation; `head` is the log as it is now.
    NotStampable { head: LogHead },
    /// The log could not do it; the reason says why and what to do.
    Refused { reason: String },
}

/// Appends `entries` as one batch, all of them or none, and is answered when they are durable. A batch has at most
/// [`super::MAX_BATCH_BYTES`]; a larger one is refused.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogAppend@1", reply = Result<Appended, LogFailure>)]
pub struct Append {
    pub key: String,
    /// The position that the first entry must get. With it an append can be sent again when its answer was lost: it is
    /// [`LogFailure::NotAt`] if the first one arrived.
    pub expect_next: Option<u64>,
    pub entries: Vec<Vec<u8>>,
}

/// The entries `from..=to`, beginning at `from` or, backward, at `to`: at most `limit`, and at most `bytes`. [`Page::more`] says
/// whether that was all.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogRange@1", reply = Result<Page, LogFailure>)]
pub struct ReadRange {
    pub key: String,
    /// `None` for the current one.
    pub generation: Option<u32>,
    pub from: u64,
    pub to: u64,
    pub limit: u32,
    /// How large the entries may be together, with their stamps and [`super::ENTRY_OVERHEAD`] for each. One comes in any case, however
    /// large it is. If they are to be sent on, this has to leave them smaller than the largest message that the receiver takes.
    pub bytes: u64,
    pub order: Order,
    /// Asks for the stamps too that have a higher number than this, by themselves at most `limit` and `bytes`.
    pub stamps_after: Option<u64>,
}

/// Sets `bytes` on an entry of the current generation, in place of an earlier stamp. The entry stays as it was written. Answered with
/// the stamp's number when it is durable. It has at most [`super::MAX_STAMP_BYTES`]; a larger one is refused.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogStamp@1", reply = Result<u64, LogFailure>)]
pub struct Stamp {
    pub key: String,
    /// That of the entry ([`Appended::generation`]), so that a stamp that comes after a new generation began is refused, and not set
    /// on another entry with the same position.
    pub generation: u32,
    pub position: u64,
    pub bytes: Vec<u8>,
}

/// Begins a new generation. The old one stays readable until it is dropped.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogNewGeneration@1", reply = Result<u32, LogFailure>)]
pub struct NewGeneration {
    pub key: String,
}

/// Removes an old generation, or with `None` all that the log holds. The log then goes on in a new, empty generation, so that no
/// number is used twice and whoever reads an old one is told that it is gone.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogDrop@1", reply = Result<(), LogFailure>)]
pub struct DropLog {
    pub key: String,
    pub generation: Option<u32>,
}

/// What the plugin holds in memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/LogStats@1")]
pub struct LogStats {
    pub open_logs: u32,
    pub cached_entries: u64,
    pub cached_bytes: u64,
}

/// What a [`LogPlugin`] offers.
#[derive(Clone, Copy, Face)]
pub struct LogFace {
    pub append: To<Append>,
    pub range: To<ReadRange>,
    pub head: FamilyRead<LogHead>,
    pub new_generation: To<NewGeneration>,
    pub drop: To<DropLog>,
    pub stamp: To<Stamp>,
    pub stats: Read<LogStats>,
}

/// Serves the logs of a home that hold one kind of entry, each under a key.
pub struct LogPlugin {
    pub home: Home,
    pub kind: LogKind,
    pub options: LogOptions,
    pub cache: TailCache,
}

type Res<T> = Result<Reply<Result<T, LogFailure>>, CallError>;

/// Publishes where the log is after an operation, with the answer to it.
fn finish<T>(
    key: &str,
    out: Result<T, LogFailure>,
    stats: &mut LogStats,
    heads: FamilySlot<LogHead>,
    logs: &mut Logs,
) -> Res<T> {
    match logs.head(key) {
        Ok(h) => heads.put(key.to_owned(), h)?,
        Err(_) => logs.mark_suspect(key),
    }
    *stats = logs.stats();
    Ok(Reply(out))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/LogRepair@1", reply = ())]
struct Repair;

/// Publishes the true heads of a few suspects.
async fn on_repair(
    _: In<Repair>,
    stats: &mut LogStats,
    mut logs: Local<Logs>,
    heads: FamilySlot<LogHead>,
) -> Result<(), CallError> {
    if !logs.swept {
        let mut page = heads.try_range_values_limited(.., 256).await?;
        while let Some(last) = page.last().map(|(k, _)| k.clone()) {
            for (k, _) in &page {
                logs.mark_suspect(k);
            }
            page = heads.try_range_values_after(&last, 256).await?;
        }
        logs.swept = true;
    }
    let mut tries = logs.repairs_now();
    while let Some((key, head)) = logs.next_repaired(&mut tries) {
        let put = heads.put(key.clone(), head);
        logs.repaired(key, put.is_ok());
        put?;
    }
    *stats = logs.stats();
    if logs.has_suspects() {
        logs.repair.soon();
    }
    Ok(())
}

fn on_append(m: In<Append>, stats: &mut LogStats, mut logs: Local<Logs>, heads: FamilySlot<LogHead>) -> Res<Appended> {
    logs.repair.soon();
    let Append {
        key,
        expect_next,
        entries,
    } = m.into_inner();
    let out = logs.append(&key, expect_next, entries);
    finish(&key, out, stats, heads, &mut logs)
}

fn on_range(m: In<ReadRange>, stats: &mut LogStats, mut logs: Local<Logs>, heads: FamilySlot<LogHead>) -> Res<Page> {
    logs.repair.soon();
    let r = m.into_inner();
    let out = logs.range(&r);
    finish(&r.key, out, stats, heads, &mut logs)
}

fn on_stamp(m: In<Stamp>, stats: &mut LogStats, mut logs: Local<Logs>, heads: FamilySlot<LogHead>) -> Res<u64> {
    logs.repair.soon();
    let Stamp {
        key,
        generation,
        position,
        bytes,
    } = m.into_inner();
    let out = logs.stamp(&key, generation, position, bytes);
    finish(&key, out, stats, heads, &mut logs)
}

fn on_new_generation(
    m: In<NewGeneration>,
    stats: &mut LogStats,
    mut logs: Local<Logs>,
    heads: FamilySlot<LogHead>,
) -> Res<u32> {
    logs.repair.soon();
    let key = m.into_inner().key;
    let out = logs.new_generation(&key);
    finish(&key, out, stats, heads, &mut logs)
}

fn on_drop(m: In<DropLog>, stats: &mut LogStats, mut logs: Local<Logs>, heads: FamilySlot<LogHead>) -> Res<()> {
    logs.repair.soon();
    let DropLog { key, generation } = m.into_inner();
    let out = logs.drop_log(&key, generation);
    finish(&key, out, stats, heads, &mut logs)
}

impl Plugin for LogPlugin {
    type Face = LogFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<LogFace, SetupError> {
        let heads = s.family_slot::<LogHead>(key.clone());
        let stats = s.state_with(key.clone(), LogStats::default());
        let append = s.message::<Append>(key.clone());
        let range = s.message::<ReadRange>(key.clone());
        let new_generation = s.message::<NewGeneration>(key.clone());
        let drop = s.message::<DropLog>(key.clone());
        let stamp = s.message::<Stamp>(key.clone());
        let repair = s.private_message::<Repair>(key.clone());
        let LogPlugin {
            home,
            kind,
            options,
            cache,
        } = self;
        let later = Later::new(s, "log-repair", options.watch_retry, move || repair.ask(Repair))?;
        s.group(stats)
            .local_with(move || Logs::new(home.clone(), kind, options, cache, later.clone()))
            .on_with(append, on_append, heads)
            .on_with(range, on_range, heads)
            .on_with(new_generation, on_new_generation, heads)
            .on_with(drop, on_drop, heads)
            .on_with(stamp, on_stamp, heads)
            .on_with(repair, on_repair, heads);
        Ok(LogFace {
            append,
            range,
            head: heads.read_only(),
            new_generation,
            drop,
            stamp,
            stats: stats.read_only(),
        })
    }
}
