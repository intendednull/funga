//! The store as a plugin, over any backing.

pub(crate) mod backing;
mod memory;

pub use backing::{Quota, StoreBacking, StoreFuture, SyncStoreBacking};
pub use memory::MemBacking;

use crate::later::Later;
use crate::messages::{
    Delete, Get, KeyQuery, List, MAX_BATCH_BYTES, MAX_BATCH_ENTRIES, MAX_KEY_BYTES, MAX_VALUE_BYTES, Put, PutBatch,
    PutOutcome, Rows, Scan, StoreApi, StoreStats, StoreSync,
};
use backing::AtOnce;
use funga_stroma::{Ctx, In, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, To, local_with, now_ns};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// The key under which a backing holds what the module `instance` calls `key`. A module's name holds no zero byte, so no two
/// modules share a key.
pub fn instance_key(instance: &str, key: &str) -> String {
    format!("{instance}\0{key}")
}

/// Serves [`StoreApi`], [`PutBatch`] and [`StoreSync`] from a backing.
///
/// Each module has a part of the store to itself: its name, which the host knows, goes in front of every key, so it can't read,
/// change or list what is another's. The program's own plugins see all keys as they are.
pub struct StorePlugin {
    backing: Arc<dyn StoreBacking>,
}

impl StorePlugin {
    /// In memory, without a quota.
    pub fn memory() -> Self {
        Self::with_sync_backing(MemBacking::new())
    }

    /// Over a backing that waits.
    pub fn with_backing(backing: impl StoreBacking) -> Self {
        Self {
            backing: Arc::new(backing),
        }
    }

    /// Over a backing that answers at once.
    pub fn with_sync_backing(backing: impl SyncStoreBacking) -> Self {
        Self::with_backing(AtOnce(backing))
    }
}

/// What [`StorePlugin`] offers.
#[derive(Clone, Copy)]
pub struct StoreFace {
    pub api: StoreApi,
    pub put_batch: To<PutBatch>,
    pub sync: To<StoreSync>,
    pub stats: Read<StoreStats>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/StoreStatsDue@1", reply = ())]
struct StatsDue;

#[derive(Default)]
struct Counters {
    ops: AtomicU64,
    puts: AtomicU64,
    batches: AtomicU64,
    gets: AtomicU64,
    deletes: AtomicU64,
    lists: AtomicU64,
    scans: AtomicU64,
    syncs: AtomicU64,
    errors: AtomicU64,
    fulls: AtomicU64,
    inflight: AtomicU64,
    max_op_ns: AtomicU64,
    total_op_ns: AtomicU64,
}

impl Counters {
    fn read(&self) -> StoreStats {
        StoreStats {
            ops: self.ops.load(Relaxed),
            puts: self.puts.load(Relaxed),
            batches: self.batches.load(Relaxed),
            gets: self.gets.load(Relaxed),
            deletes: self.deletes.load(Relaxed),
            lists: self.lists.load(Relaxed),
            scans: self.scans.load(Relaxed),
            syncs: self.syncs.load(Relaxed),
            errors: self.errors.load(Relaxed),
            fulls: self.fulls.load(Relaxed),
            inflight: self.inflight.load(Relaxed),
            max_op_ms: self.max_op_ns.load(Relaxed) / 1_000_000,
            total_op_us: self.total_op_ns.load(Relaxed) / 1_000,
        }
    }
}

/// What the store's actors share.
struct Shared {
    backing: Arc<dyn StoreBacking>,
    counters: Counters,
    /// Publishes the counters. It goes with no commit: what was tried is counted also when the handler fails.
    publish: Later,
}

/// One request being served.
struct Op {
    store: Arc<Shared>,
    /// The name that goes in front of the sender's keys.
    owner: Option<String>,
    started_ns: u64,
    end: End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    Fine,
    Full,
    /// Also when the handler was dropped where it waited.
    Failed,
}

impl Op {
    /// Refuses a sender whose name can't be told, since its keys would be taken for the program's own.
    fn begin(store: &Arc<Shared>, ctx: &Ctx, kind: fn(&Counters) -> &AtomicU64) -> Result<Self, String> {
        let c = &store.counters;
        for count in [&c.ops, &c.inflight, kind(c)] {
            count.fetch_add(1, Relaxed);
        }
        let mut op = Self {
            store: store.clone(),
            owner: None,
            started_ns: now_ns(),
            end: End::Failed,
        };
        op.owner = ctx.try_sender_module_name()?;
        Ok(op)
    }

    /// Waits for the backing. That a request is being served is published only if it does not answer at once; else the end of the
    /// request says all there is.
    async fn serve<T>(&self, mut answer: StoreFuture<'_, T>) -> T {
        let mut told = false;
        std::future::poll_fn(|cx| {
            let answer = answer.as_mut().poll(cx);
            if answer.is_pending() && !std::mem::replace(&mut told, true) {
                self.store.publish.soon();
            }
            answer
        })
        .await
    }

    fn key(&self, key: String) -> String {
        match &self.owner {
            Some(owner) => instance_key(owner, &key),
            None => key,
        }
    }

    /// `query` within the sender's keys.
    fn query(&self, query: KeyQuery) -> KeyQuery {
        let Some(owner) = &self.owner else {
            return query;
        };
        match query {
            KeyQuery::Prefix(p) => KeyQuery::Prefix(instance_key(owner, &p)),
            KeyQuery::Range { start, end } => KeyQuery::Range {
                start: Some(instance_key(owner, start.as_deref().unwrap_or(""))),
                end: Some(end.map_or_else(|| format!("{owner}\u{1}"), |end| instance_key(owner, &end))),
            },
        }
    }

    /// A key of the backing as the sender knows it, or `None` if it is another's.
    fn own(&self, key: String) -> Option<String> {
        match &self.owner {
            Some(owner) => key.strip_prefix(owner.as_str())?.strip_prefix('\0').map(str::to_owned),
            None => Some(key),
        }
    }

    fn wrote(mut self, outcome: PutOutcome) -> PutOutcome {
        self.end = match outcome {
            PutOutcome::Stored => End::Fine,
            PutOutcome::Full => End::Full,
            PutOutcome::Error(_) => End::Failed,
        };
        outcome
    }

    fn answered<T>(mut self, answer: Result<T, String>) -> Result<T, String> {
        if answer.is_ok() {
            self.end = End::Fine;
        }
        answer
    }
}

impl Drop for Op {
    fn drop(&mut self) {
        let c = &self.store.counters;
        let took = now_ns().saturating_sub(self.started_ns);
        c.inflight.fetch_sub(1, Relaxed);
        c.total_op_ns.fetch_add(took, Relaxed);
        c.max_op_ns.fetch_max(took, Relaxed);
        match self.end {
            End::Fine => {}
            End::Full => _ = c.fulls.fetch_add(1, Relaxed),
            End::Failed => _ = c.errors.fetch_add(1, Relaxed),
        }
        self.store.publish.soon();
    }
}

/// Whether a store takes these entries. The same for every backing, so that a module which works with one works with another.
fn check(entries: &[(String, Vec<u8>)]) -> Result<(), String> {
    if entries.len() > MAX_BATCH_ENTRIES {
        return Err(format!(
            "a batch of {} entries is more than a store takes ({MAX_BATCH_ENTRIES}); split it",
            entries.len()
        ));
    }
    let mut total = 0;
    for (key, val) in entries {
        if key.len() > MAX_KEY_BYTES {
            return Err(format!(
                "a key of {} bytes is longer than a store takes ({MAX_KEY_BYTES}); use a shorter one",
                key.len()
            ));
        }
        if val.len() > MAX_VALUE_BYTES {
            return Err(format!(
                "a value of {} bytes is more than a store takes ({MAX_VALUE_BYTES}); split it",
                val.len()
            ));
        }
        total += key.len() + val.len();
    }
    if total > MAX_BATCH_BYTES {
        return Err(format!(
            "a batch of {total} bytes is more than a store takes ({MAX_BATCH_BYTES}); split it"
        ));
    }
    Ok(())
}

type Store = Local<Arc<Shared>>;

async fn on_put(m: In<Put>, ctx: Ctx, store: Store) -> Reply<PutOutcome> {
    let op = match Op::begin(&store, &ctx, |c| &c.puts) {
        Ok(op) => op,
        Err(e) => return Reply(PutOutcome::Error(e)),
    };
    let Put { key, val } = m.into_inner();
    let entry = [(key, val)];
    if let Err(e) = check(&entry) {
        return Reply(op.wrote(PutOutcome::Error(e)));
    }
    let [(key, val)] = entry;
    let outcome = op.serve(op.store.backing.put(op.key(key), val)).await;
    Reply(op.wrote(outcome))
}

async fn on_put_batch(m: In<PutBatch>, ctx: Ctx, store: Store) -> Reply<PutOutcome> {
    let op = match Op::begin(&store, &ctx, |c| &c.batches) {
        Ok(op) => op,
        Err(e) => return Reply(PutOutcome::Error(e)),
    };
    let entries = m.into_inner().entries;
    if let Err(e) = check(&entries) {
        return Reply(op.wrote(PutOutcome::Error(e)));
    }
    let entries: Vec<_> = entries.into_iter().map(|(key, val)| (op.key(key), val)).collect();
    let outcome = match entries.is_empty() {
        true => PutOutcome::Stored,
        false => op.serve(op.store.backing.put_batch(entries)).await,
    };
    Reply(op.wrote(outcome))
}

/// Its answer has no room for an error, so the handler fails, and whoever asked is told that.
async fn on_get(m: In<Get>, ctx: Ctx, store: Store) -> Result<Reply<Option<Vec<u8>>>, String> {
    let op = Op::begin(&store, &ctx, |c| &c.gets)?;
    let found = op.serve(op.store.backing.get(op.key(m.into_inner().key))).await;
    op.answered(found).map(Reply)
}

async fn on_delete(m: In<Delete>, ctx: Ctx, store: Store) -> Reply<Result<bool, String>> {
    let op = match Op::begin(&store, &ctx, |c| &c.deletes) {
        Ok(op) => op,
        Err(e) => return Reply(Err(e)),
    };
    let gone = op.serve(op.store.backing.delete(op.key(m.into_inner().key))).await;
    Reply(op.answered(gone))
}

async fn on_list(m: In<List>, ctx: Ctx, store: Store) -> Reply<Result<Vec<String>, String>> {
    let op = match Op::begin(&store, &ctx, |c| &c.lists) {
        Ok(op) => op,
        Err(e) => return Reply(Err(e)),
    };
    let List { query, limit } = m.into_inner();
    let keys = op.serve(op.store.backing.list(op.query(query), limit)).await;
    let keys = keys.map(|keys| keys.into_iter().filter_map(|k| op.own(k)).collect());
    Reply(op.answered(keys))
}

async fn on_scan(m: In<Scan>, ctx: Ctx, store: Store) -> Reply<Result<Rows, String>> {
    let op = match Op::begin(&store, &ctx, |c| &c.scans) {
        Ok(op) => op,
        Err(e) => return Reply(Err(e)),
    };
    let Scan { query, limit } = m.into_inner();
    let rows = op.serve(op.store.backing.scan(op.query(query), limit)).await;
    let rows = rows.map(|rows| rows.into_iter().filter_map(|(k, v)| Some((op.own(k)?, v))).collect());
    Reply(op.answered(rows))
}

async fn on_sync(_: In<StoreSync>, ctx: Ctx, store: Store) -> Reply<Result<(), String>> {
    let op = match Op::begin(&store, &ctx, |c| &c.syncs) {
        Ok(op) => op,
        Err(e) => return Reply(Err(e)),
    };
    let synced = op.serve(op.store.backing.sync()).await;
    Reply(op.answered(synced))
}

fn on_stats_due(_: In<StatsDue>, store: Store) -> Out<StoreStats> {
    Out(store.counters.read())
}

impl Plugin for StorePlugin {
    type Face = StoreFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<StoreFace, SetupError> {
        // Where the messages are looked for if nobody says where.
        let key = match key.as_str() {
            Some(name) if !name.is_empty() => key,
            _ => Key::from("main"),
        };
        let stats = s.state_with(&key, StoreStats::default());
        let due = s.private_message::<StatsDue>(&key);
        let store = Arc::new(Shared {
            backing: self.backing,
            counters: Counters::default(),
            publish: Later::new(s, "store-stats", Duration::ZERO, move || due.ask(StatsDue))?,
        });
        let local = || {
            let store = store.clone();
            local_with(move || store.clone())
        };
        let api = StoreApi {
            put: s.message(&key),
            get: s.message(&key),
            delete: s.message(&key),
            list: s.message(&key),
            scan: s.message(&key),
        };
        let put_batch = s.message::<PutBatch>(&key);
        let sync = s.message::<StoreSync>(&key);
        s.actor_to(on_stats_due, (due, local()), stats);
        s.actor(on_put, (api.put, local()));
        s.actor(on_put_batch, (put_batch, local()));
        s.actor(on_get, (api.get, local()));
        s.actor(on_delete, (api.delete, local()));
        s.actor(on_list, (api.list, local()));
        s.actor(on_scan, (api.scan, local()));
        s.actor(on_sync, (sync, local()));
        s.export("store/Put@1", api.put);
        s.export("store/PutBatch@1", put_batch);
        s.export("store/Get@1", api.get);
        s.export("store/Delete@1", api.delete);
        s.export("store/List@1", api.list);
        s.export("store/Scan@1", api.scan);
        s.export("store/Sync@1", sync);
        s.export("store/Stats@1", stats);
        Ok(StoreFace {
            api,
            put_batch,
            sync,
            stats: stats.read_only(),
        })
    }
}
