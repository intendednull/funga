//! Following a log from a position.
//!
//! The watcher holds a cursor. It is woken when the head of its log changes, reads what comes after the cursor, offers it to its
//! consumer, and moves the cursor past what the consumer says it took, or past a gap that it was told of. Each page is a handler of its
//! own. What was not taken is offered again after a while, and so is what a crash left undone, because a look at it is asked for before
//! anything is done.
//!
//! At its start, and that of the runtime, it reads once without waiting for a change: this opens the log, which publishes its head.

use super::plugin::{LogFace, LogFailure, ReadRange};
use super::{LogEntry, LogHead, LogOptions, Order, StampRecord};
use crate::later::Later;
use funga_stroma::{
    CallError, Codec, Config, In, Key, Message, Plugin, Setup, SetupError, State, To, Window, WindowDep, WindowSpec,
};
use std::sync::Arc;
use std::time::Duration;

/// How far somebody has read a log: a generation, and the last position taken in it, 0 for none.
///
/// Generation 0 stands for the current one when the log is first read. `(0, n)` then means "after n", also if the log has fewer
/// entries, and those that later get the positions up to `n` are not delivered. So whoever goes on reading a log that may have been
/// made anew meanwhile keeps the generation with the position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub struct LogCursor {
    pub generation: u32,
    pub position: u64,
    /// The number of the last stamp taken in this generation, 0 for none.
    pub stamps: u64,
}

/// What a watcher has for its consumer.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Delivery {
    /// The next entries, in order.
    Entries { generation: u32, entries: Vec<LogEntry> },
    /// Retention removed what comes before `first_kept`, and it was not read yet.
    Trimmed { generation: u32, first_kept: u64 },
    /// The generation read so far is at its end; the log goes on in this one.
    NewGeneration { generation: u32 },
    /// The generation read so far was dropped; the log goes on in `now`.
    Gone { generation: u32, now: u32 },
    /// Stamps on entries that were taken already. One on an entry that was not comes with the entry, and may come here again, which
    /// changes nothing.
    Stamped { generation: u32, stamps: Vec<StampRecord> },
    /// The log can't be read, or its next entry is larger than any message that the consumer takes. Told once for each reason; the
    /// watcher tries again after a while, and does not go on without that entry. A stamp that is too large holds up only later stamps and
    /// the next generation. `generation` is 0 if the log could never be read.
    Failed { generation: u32, reason: String },
}

/// Offered to the consumer, who answers how many it took: of [`Delivery::Entries`] the first so many, of anything else 1 or 0.
///
/// It is as large as [`LogWatcher::page_bytes`] says, and no larger than the consumer's [`Queue`](funga_stroma::Queue) takes.
///
/// After a crash a page may be offered again. A consumer that keeps the last position it took leaves those alone that it has.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LogDeliver@1", reply = u32)]
pub struct Deliver {
    pub key: String,
    pub delivery: Delivery,
}

/// How far a watcher is.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/LogWatch@1")]
pub struct WatchState {
    pub cursor: LogCursor,
    /// The failure that the consumer was told of last.
    pub failure: Option<String>,
    /// The same for a stamp that it can't be given. Entries still come meanwhile.
    pub stamp_failure: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/LogPull@1", reply = ())]
struct Pull;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/LogWatchTick@1", reply = ())]
struct Tick;

/// Follows one log of a [`LogFace`] from `start`, and offers its consumer at most `page` entries at a time.
pub struct LogWatcher {
    pub log: LogFace,
    pub key: String,
    pub sink: To<Deliver>,
    pub start: LogCursor,
    pub page: u32,
    /// How large the entries of a page may be together, or its stamps, as [`ReadRange::bytes`] counts them. A larger entry comes alone.
    pub page_bytes: u64,
    pub retry: Duration,
}

impl LogWatcher {
    /// From the start of the current generation, 256 entries at a time and at most 4 MiB. `retry` is the default of
    /// [`LogOptions::watch_retry`]; if the plugin has another, set the same here.
    pub fn new(log: LogFace, key: impl Into<String>, sink: To<Deliver>) -> Self {
        Self {
            log,
            key: key.into(),
            sink,
            start: LogCursor::default(),
            page: 256,
            page_bytes: 4 << 20,
            retry: LogOptions::default().watch_retry,
        }
    }
}

struct Wiring {
    log: LogFace,
    key: String,
    sink: To<Deliver>,
    page: u32,
    page_bytes: u64,
    pull: To<Pull>,
    /// Asks for the tick, before anything is done that may fail or crash.
    again: Later,
}

type W = Config<Arc<Wiring>>;

/// Whether the head shows entries (or a generation) the cursor has not reached.
fn behind(cursor: LogCursor, rows: &[(String, LogHead)]) -> bool {
    match rows.first() {
        Some((_, h)) => h.generation != cursor.generation || h.last > cursor.position || h.stamps > cursor.stamps,
        None => false,
    }
}

fn on_head(w: Window<LogHead>, st: &mut WatchState, cfg: W) -> Result<(), CallError> {
    if behind(st.cursor, w.rows()) {
        cfg.again.soon();
        cfg.pull.try_send(Pull)?;
    }
    Ok(())
}

fn on_tick(_: In<Tick>, st: &WatchState, head: WindowDep<LogHead>, cfg: W) -> Result<(), CallError> {
    if behind(st.cursor, head.rows()) {
        // Also if the queue is full.
        cfg.again.soon();
        cfg.pull.try_send(Pull)?;
    }
    Ok(())
}

impl Wiring {
    /// How many bytes to read for one message to the consumer: it may have declared a smaller queue than others.
    fn bytes(&self) -> u64 {
        // The rest of the message: the key, the generation, and the number of entries.
        let around = self.key.len() + 64;
        let taken = self
            .sink
            .queue_limits()
            .map(|l| l.queue.per_message().saturating_sub(around));
        self.page_bytes.min(taken.map_or(u64::MAX, |bytes| bytes as u64))
    }

    async fn offer(&self, delivery: Delivery) -> Result<u32, CallError> {
        let key = self.key.clone();
        self.sink.ask(Deliver { key, delivery }).await
    }
}

/// One page: read after the cursor, offer it, move the cursor past what was taken.
async fn on_pull(_: In<Pull>, st: &mut WatchState, cfg: W) -> Result<(), CallError> {
    cfg.again.soon();
    let mut c = st.cursor;
    let ask = ReadRange {
        key: cfg.key.clone(),
        generation: (c.generation != 0).then_some(c.generation),
        from: c.position + 1,
        to: u64::MAX,
        limit: cfg.page,
        bytes: cfg.bytes(),
        order: Order::Forward,
        stamps_after: (c.generation != 0).then_some(c.stamps),
    };
    let reply = cfg.log.range.ask(ask).await?;
    let failure = st.failure.clone();
    // Whatever could be read ends a failure, so that it is told again if it comes back.
    if !matches!(reply, Err(LogFailure::Refused { .. })) {
        st.failure = None;
    }
    // A start in "the current generation" learns here which that is. If it is dropped from now on, the consumer is told.
    if let (0, Ok(page)) = (c.generation, &reply) {
        c = LogCursor {
            generation: page.generation,
            position: c.position,
            stamps: 0,
        };
        st.cursor = c;
    }
    let (delivery, next) = match reply {
        Ok(page) if !page.entries.is_empty() => (
            Delivery::Entries {
                generation: page.generation,
                entries: page.entries,
            },
            None,
        ),
        // Caught up on entries: stamps set since on entries already taken.
        Ok(page) if !page.stamps.is_empty() => {
            let upto = page.stamps.iter().map(|s| s.seq).max().unwrap_or(c.stamps);
            let next = Some(LogCursor { stamps: upto, ..c });
            let taken_already: Vec<StampRecord> =
                page.stamps.into_iter().filter(|s| s.position <= c.position).collect();
            if taken_already.is_empty() {
                st.cursor.stamps = upto;
                st.stamp_failure = None;
                let _ = cfg.pull.try_send(Pull);
                return Ok(());
            }
            (
                Delivery::Stamped {
                    generation: page.generation,
                    stamps: taken_already,
                },
                next,
            )
        }
        Ok(page) if page.head.generation > page.generation => {
            let now = page.head.generation;
            (
                Delivery::NewGeneration { generation: now },
                Some(LogCursor {
                    generation: now,
                    position: 0,
                    stamps: 0,
                }),
            )
        }
        // Nothing new.
        Ok(_) => return Ok(()),
        Err(LogFailure::Trimmed { generation, first_kept }) => (
            Delivery::Trimmed { generation, first_kept },
            Some(LogCursor {
                generation,
                position: first_kept.saturating_sub(1),
                stamps: if generation == c.generation { c.stamps } else { 0 },
            }),
        ),
        Err(LogFailure::Gone { head }) => (
            Delivery::Gone {
                generation: c.generation,
                now: head.generation,
            },
            Some(LogCursor {
                generation: head.generation,
                position: 0,
                stamps: 0,
            }),
        ),
        Err(LogFailure::Refused { reason }) if st.failure.as_deref() != Some(reason.as_str()) => (
            Delivery::Failed {
                generation: c.generation,
                reason,
            },
            None,
        ),
        // Told already (or not an answer to a read): nothing moves; a head change tries again.
        Err(LogFailure::Refused { .. } | LogFailure::NotAt { .. } | LogFailure::NotStampable { .. }) => return Ok(()),
    };
    let taken = match cfg.offer(delivery.clone()).await {
        // It will never fit. Only the consumer can change that, so it is told, and nothing is left out.
        Err(e @ CallError::TooLarge { .. }) => {
            let stamp = match &delivery {
                Delivery::Stamped { stamps, .. } => stamps.first(),
                _ => None,
            };
            let what = match stamp {
                Some(stamp) => format!("the stamp on the entry at {}", stamp.position),
                None => format!("the entry at {}", c.position + 1),
            };
            let reason = format!("{what} can't be delivered: {e}");
            let told = if stamp.is_some() { &st.stamp_failure } else { &failure };
            let mut now = told.clone().filter(|told| *told == reason);
            if now.is_none() {
                let failed = Delivery::Failed {
                    generation: c.generation,
                    reason: reason.clone(),
                };
                now = (cfg.offer(failed).await? > 0).then_some(reason);
            }
            match stamp {
                Some(_) => st.stamp_failure = now,
                None => st.failure = now,
            }
            return Ok(());
        }
        taken => taken?,
    };
    let complete = match (&delivery, next) {
        (Delivery::Entries { generation, entries }, _) => {
            let n = (taken as usize).min(entries.len());
            if let Some(last) = n.checked_sub(1).and_then(|i| entries.get(i)) {
                st.cursor = LogCursor {
                    generation: *generation,
                    position: last.position,
                    stamps: if *generation == c.generation { c.stamps } else { 0 },
                };
            }
            n == entries.len()
        }
        (Delivery::Failed { reason, .. }, _) => {
            if taken > 0 {
                st.failure = Some(reason.clone());
            }
            false
        }
        (_, Some(next)) if taken > 0 => {
            st.cursor = next;
            st.stamp_failure = None;
            true
        }
        _ => false,
    };
    if complete {
        // There may be more. If the queue is full the tick offers it; the cursor must not go back for that.
        let _ = cfg.pull.try_send(Pull);
    }
    Ok(())
}

impl Plugin for LogWatcher {
    type Face = ();

    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state_with(
            key.clone(),
            WatchState {
                cursor: self.start,
                failure: None,
                stamp_failure: None,
            },
        );
        let spec = s.private_state_with(key.clone(), WindowSpec::around(self.key.clone(), 0, 0));
        let head = s.window_around(self.log.head, spec.read_only(), 1);
        let pull = s.private_message::<Pull>(key.clone());
        let tick = s.private_message::<Tick>(key);
        let again = Later::new(s, "log-watch", self.retry, move || tick.ask(Tick))?;
        let cfg = Arc::new(Wiring {
            log: self.log,
            key: self.key,
            sink: self.sink,
            page: self.page.max(1),
            page_bytes: self.page_bytes,
            pull,
            again,
        });
        s.group(st)
            .on_with(head, on_head, cfg.clone())
            .on_with(tick, on_tick, (head, cfg.clone()))
            .on_with(pull, on_pull, cfg);
        s.after(Duration::ZERO, pull, Pull)?;
        Ok(())
    }
}
