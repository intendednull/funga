//! The store on disk.

mod files;
mod journal;

pub use journal::{MAX_UNSYNCED, Records};

use crate::disk::{Disk, DiskError, Home, StdDisk, Truncation};
use crate::later::Later;
use crate::messages::{KeyQuery, PutOutcome, Rows};
use crate::store::{Quota, StoreFace, StorePlugin, SyncStoreBacking};
use funga_stroma::{
    In, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, State, StateSlot, To, local_with,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// How long after a write the store syncs, with whatever was written meanwhile.
pub const COMMIT_AFTER: Duration = Duration::from_millis(50);

/// A store in a directory: a [`StorePlugin`] over [`Records`], and what makes them durable a moment after each write.
///
/// The directory belongs to one process at a time; a second one is refused when the plugin is added, and told who has it.
pub struct DiskStore {
    dir: PathBuf,
    holder: String,
    disk: Arc<dyn Disk>,
    quota: Quota,
}

impl DiskStore {
    /// The store in `dir`, which is created if it is not there. A second process that wants it is told the name of this program.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let program = std::env::current_exe().ok();
        let program = program.as_ref().and_then(|p| p.file_stem());
        Self {
            dir: dir.into(),
            holder: program.map_or_else(|| "another process".into(), |name| name.to_string_lossy().into_owned()),
            disk: Arc::new(StdDisk),
            quota: Quota::default(),
        }
    }

    /// What a second process is told instead of the name of this program.
    pub fn with_holder(mut self, holder: impl Into<String>) -> Self {
        self.holder = holder.into();
        self
    }

    /// To know how much it holds, the store then looks at the length of every record when it is opened.
    pub fn with_quota(mut self, quota: Quota) -> Self {
        self.quota = quota;
        self
    }

    /// On another file system than the real one.
    pub fn with_disk(mut self, disk: impl Disk) -> Self {
        self.disk = Arc::new(disk);
        self
    }
}

/// What [`DiskStore`] offers.
#[derive(Clone)]
pub struct DiskStoreFace {
    pub store: StoreFace,
    pub flush: To<StoreFlush>,
    pub health: Read<StoreHealth>,
    /// What a crash had left half-written and was cut off now.
    pub recovered: Option<Truncation>,
}

/// Makes all writes durable and puts the store in order, which spares the next start some work. To be asked before the program
/// ends, since nobody waits for what a runtime still does then.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/StoreFlush@1", reply = Result<(), String>)]
pub struct StoreFlush;

/// Whether the store on disk still takes writes.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/StoreHealth@1")]
pub struct StoreHealth {
    /// The write or sync that failed. The store takes nothing more until it is opened again.
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/StoreCommit@1", reply = ())]
struct CommitDue;

/// The records, and what syncs them after a write.
#[derive(Clone)]
struct Shared {
    records: Arc<Records>,
    commit: Later,
}

impl Shared {
    /// Said also after what failed, since the commit is what tells it.
    fn written<T>(&self, outcome: T) -> T {
        self.commit.soon();
        outcome
    }
}

impl SyncStoreBacking for Shared {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.written(self.records.put(key, val))
    }
    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> PutOutcome {
        self.written(self.records.put_batch(entries))
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.records.get(key)
    }
    fn delete(&self, key: &str) -> Result<bool, String> {
        self.written(self.records.delete(key))
    }
    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        self.records.list(query, limit)
    }
    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        self.records.scan(query, limit)
    }
    fn sync(&self) -> Result<(), String> {
        self.written(self.records.sync())
    }
}

fn on_commit_due(_: In<CommitDue>, records: Local<Arc<Records>>) -> Out<StoreHealth> {
    Out(StoreHealth {
        error: records.commit().err(),
    })
}

fn on_flush(_: In<StoreFlush>, shared: Local<Shared>) -> Reply<Result<(), String>> {
    Reply(shared.written(shared.records.flush()))
}

fn refused(e: &DiskError) -> SetupError {
    let fix = match e {
        DiskError::InUse { .. } => "stop the process that has it, or use another directory",
        DiskError::Corrupt { .. } => "move the damaged file aside or restore it from a backup, then start again",
        DiskError::UnsupportedFormat { .. } => "use the build that wrote it, or a newer one",
        _ => "remove the cause that the reason names, then start again",
    };
    SetupError::new("DiskStore", e.to_string(), fix)
}

impl Plugin for DiskStore {
    type Face = DiskStoreFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<DiskStoreFace, SetupError> {
        let home = Home::open_on(self.disk, self.dir, &self.holder).map_err(|e| refused(&e))?;
        let records = Arc::new(Records::open(home, self.quota).map_err(|e| refused(&e))?);
        let recovered = records.recovered();
        let due = s.private_message::<CommitDue>(&key);
        let commit = Later::new(s, "store-commit", COMMIT_AFTER, move || due.ask(CommitDue))?;
        // What is found was perhaps never synced.
        commit.soon();
        let shared = Shared {
            records: records.clone(),
            commit,
        };
        let store = s.add(StorePlugin::with_sync_backing(shared.clone()), key.clone())?;
        let flush = s.message::<StoreFlush>(&key);
        let health: StateSlot<StoreHealth> = s.state(&key);
        s.actor_to(on_commit_due, (due, local_with(move || records.clone())), health);
        s.actor(on_flush, (flush, local_with(move || shared.clone())));
        Ok(DiskStoreFace {
            store,
            flush,
            health: health.read_only(),
            recovered,
        })
    }
}
