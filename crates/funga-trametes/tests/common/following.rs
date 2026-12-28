//! A log plugin and its watchers on a disk that fails when it is told to, and a consumer that writes down what it is given.

use super::SimDisk;
use funga_stroma::{Config, CrashAction, In, Key, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_trametes::log::{
    Append, Deliver, Delivery, LogCursor, LogFace, LogFailure, LogKind, LogOptions, LogPlugin, LogWatcher,
    NewGeneration, TailCache,
};
use funga_trametes::{Disk, Home, LockGuard};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub fn refuse(found: u32, _: &[u8]) -> Result<Vec<u8>, String> {
    Err(format!("no upgrade from version {found}"))
}

pub const KIND: LogKind = LogKind {
    name: "test/Row",
    version: 1,
    upgrade: refuse,
};

#[derive(Default)]
pub struct Seen {
    pub offers: Vec<(Delivery, u32)>,
}

#[derive(Clone, Copy)]
pub enum Take {
    All,
    AtMost(u32),
    Gated(&'static AtomicBool),
    /// Notices always; entries only while the gate is open, two at a time.
    GatedEntries(&'static AtomicBool),
}

pub struct Sink {
    pub seen: Arc<Mutex<Seen>>,
    pub take: Take,
    /// On the first `Trimmed` taken, roll the log to a new generation and append `new1` there.
    pub roll_on_trim: Option<LogFace>,
}

pub type SinkCfg = Config<Arc<(Arc<Mutex<Seen>>, Take, Option<LogFace>)>>;

pub async fn on_deliver(m: In<Deliver>, cfg: SinkCfg) -> Reply<u32> {
    let Deliver { delivery, .. } = m.into_inner();
    let (seen, take, roll) = &**cfg;
    let offered = match &delivery {
        Delivery::Entries { entries, .. } => entries.len() as u32,
        _ => 1,
    };
    let taken = match *take {
        Take::All => offered,
        Take::AtMost(n) => offered.min(n),
        Take::Gated(open) => {
            if open.load(Ordering::SeqCst) {
                offered.min(2)
            } else {
                0
            }
        }
        Take::GatedEntries(open) => match &delivery {
            Delivery::Entries { .. } if !open.load(Ordering::SeqCst) => 0,
            Delivery::Entries { .. } => offered.min(2),
            _ => 1,
        },
    };
    let first_trim = {
        let mut s = seen.lock().unwrap();
        let first = matches!(delivery, Delivery::Trimmed { .. })
            && !s
                .offers
                .iter()
                .any(|(d, n)| *n > 0 && matches!(d, Delivery::Trimmed { .. }));
        s.offers.push((delivery, taken));
        first
    };
    if let (true, Some(log)) = (first_trim, roll) {
        let _ = log.new_generation.ask(NewGeneration { key: "k".into() }).await;
        let _ = log
            .append
            .ask(Append {
                key: "k".into(),
                expect_next: None,
                entries: vec![b"new1".to_vec()],
            })
            .await;
    }
    Reply(taken)
}

impl Plugin for Sink {
    type Face = To<Deliver>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Deliver>, SetupError> {
        let deliver = s.message::<Deliver>(key);
        s.actor(
            on_deliver,
            (deliver, Arc::new((self.seen, self.take, self.roll_on_trim))),
        );
        Ok(deliver)
    }
}

pub fn entries_of(seen: &Mutex<Seen>) -> (Vec<String>, Vec<Delivery>) {
    let seen = seen.lock().unwrap();
    let mut e = Vec::new();
    let mut n = Vec::new();
    for (d, taken) in &seen.offers {
        if *taken == 0 {
            continue;
        }
        match d {
            Delivery::Entries { entries, .. } => e.extend(
                entries
                    .iter()
                    .take(*taken as usize)
                    .map(|x| String::from_utf8(x.bytes.clone()).unwrap()),
            ),
            other => n.push(other.clone()),
        }
    }
    (e, n)
}

pub fn append(
    rt: &Runtime,
    face: &LogFace,
    key: &str,
    texts: &[&str],
) -> Result<funga_trametes::log::Appended, LogFailure> {
    let a = Append {
        key: key.into(),
        expect_next: None,
        entries: texts.iter().map(|t| t.as_bytes().to_vec()).collect(),
    };
    let to = face.append;
    rt.block_on(async move { to.ask(a).await }).unwrap().unwrap()
}

pub fn plugin(rt: &Runtime, disk: Arc<dyn Disk>, options: LogOptions) -> LogFace {
    let home = Home::open_on(disk, "/h", "test").unwrap();
    rt.add(
        LogPlugin {
            home,
            kind: KIND,
            options,
            cache: TailCache::default(),
        },
        "log",
    )
    .unwrap()
    .1
}

pub fn watch(rt: &Runtime, log: LogFace, take: Take, retry: Duration) -> Arc<Mutex<Seen>> {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take,
                roll_on_trim: None,
            },
            "sink",
        )
        .unwrap();
    rt.add(
        LogWatcher {
            log,
            key: "k".into(),
            sink,
            start: LogCursor::default(),
            page: 16,
            page_bytes: 4 << 20,
            retry,
        },
        "watch",
    )
    .unwrap();
    seen
}

pub fn opts(retry_ms: u64) -> LogOptions {
    LogOptions {
        watch_retry: Duration::from_millis(retry_ms),
        ..LogOptions::default()
    }
}

/// A `Disk` over `SimDisk` that fails chosen syncs (an I/O error, not a crash) and counts the
/// whole-segment reads that opening a log does.
#[derive(Clone)]
pub struct Probe {
    pub inner: SimDisk,
    pub syncs: Arc<AtomicU64>,
    pub fail_from: Arc<AtomicU64>,
    pub fail_count: Arc<AtomicU64>,
    pub gen_dirs: Arc<AtomicU64>,
    pub gen_from: Arc<AtomicU64>,
    pub gen_count: Arc<AtomicU64>,
    pub segment_reads: Arc<AtomicU64>,
    /// How many bytes were read of parts of files.
    pub bytes_read: Arc<AtomicU64>,
}

impl Probe {
    pub fn new(inner: SimDisk) -> Self {
        let z = || Arc::new(AtomicU64::new(0));
        Self {
            inner,
            syncs: z(),
            fail_from: z(),
            fail_count: z(),
            gen_dirs: z(),
            gen_from: z(),
            gen_count: z(),
            segment_reads: z(),
            bytes_read: z(),
        }
    }
    /// The next `count` file syncs fail.
    pub fn fail_syncs(&self, count: u64) {
        self.fail_from
            .store(self.syncs.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
        self.fail_count.store(count, Ordering::SeqCst);
    }
    /// The `from`th and the next `count - 1` syncs of generation 1's directory fail.
    pub fn fail_gen_dir_syncs(&self, from: u64, count: u64) {
        self.gen_from.store(from, Ordering::SeqCst);
        self.gen_count.store(count, Ordering::SeqCst);
    }
}

impl Disk for Probe {
    fn read(&self, p: &Path) -> io::Result<Vec<u8>> {
        if p.extension().is_some_and(|x| x == "seg") {
            self.segment_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.read(p)
    }
    fn read_at(&self, p: &Path, o: u64, l: u64) -> io::Result<Vec<u8>> {
        let bytes = self.inner.read_at(p, o, l)?;
        self.bytes_read.fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Ok(bytes)
    }
    fn len(&self, p: &Path) -> io::Result<u64> {
        self.inner.len(p)
    }
    fn append(&self, p: &Path, b: &[u8]) -> io::Result<()> {
        self.inner.append(p, b)
    }
    fn write(&self, p: &Path, b: &[u8]) -> io::Result<()> {
        self.inner.write(p, b)
    }
    fn sync(&self, p: &Path) -> io::Result<()> {
        let n = self.syncs.fetch_add(1, Ordering::SeqCst) + 1;
        let from = self.fail_from.load(Ordering::SeqCst);
        if from != 0 && n >= from && n < from + self.fail_count.load(Ordering::SeqCst) {
            return Err(io::Error::other("simulated sync failure"));
        }
        self.inner.sync(p)
    }
    fn truncate(&self, p: &Path, l: u64) -> io::Result<()> {
        self.inner.truncate(p, l)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.inner.rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        self.inner.remove(p)
    }
    fn remove_dir(&self, p: &Path) -> io::Result<()> {
        self.inner.remove_dir(p)
    }
    fn create_dir(&self, p: &Path) -> io::Result<bool> {
        self.inner.create_dir(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        if p.file_name().and_then(|n| n.to_str()) == Some("g0000000001") {
            let n = self.gen_dirs.fetch_add(1, Ordering::SeqCst) + 1;
            let from = self.gen_from.load(Ordering::SeqCst);
            if from != 0 && n >= from && n < from + self.gen_count.load(Ordering::SeqCst) {
                return Err(io::Error::other("simulated directory sync failure"));
            }
        }
        self.inner.sync_dir(p)
    }
    fn list(&self, d: &Path) -> io::Result<Vec<String>> {
        self.inner.list(d)
    }
    fn try_lock(&self, p: &Path, h: &str) -> io::Result<Result<LockGuard, String>> {
        self.inner.try_lock(p, h)
    }
}

/// Crashes the plugin's own group in place at its next await, once (its repair sweep awaits the
/// `head` family). Returns whether it fired.
pub fn crash_the_plugin_once(rt: &Runtime) -> Arc<AtomicBool> {
    let fired = Arc::new(AtomicBool::new(false));
    let f = fired.clone();
    rt.set_await_hook(move |ap| {
        if ap.target.contains("LogStats@1") && !f.swap(true, Ordering::SeqCst) {
            CrashAction::Crash("a crash in place of the log plugin".into())
        } else {
            CrashAction::Continue
        }
    });
    fired
}
