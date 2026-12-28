//! The log as a plugin, and a watcher that misses nothing, on the stepped runtime.

mod common;

use common::{Crash, SimDisk};
use funga_stroma::{
    Config, CrashAction, CrashRestartMode, In, Key, Plugin, Reply, Runtime, Setup, SetupError, State, To,
    crash_sweep_await_points,
};
use funga_trametes::Home;
use funga_trametes::log::{
    Append, Deliver, Delivery, DropLog, ENTRY_OVERHEAD, LogCursor, LogEntry, LogFace, LogFailure, LogKind, LogOptions,
    LogPlugin, LogWatcher, MAX_BATCH_BYTES, MAX_STAMP_BYTES, NewGeneration, Order, Page, ReadRange, Retention, Stamp,
    TailCache,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn refuse(found: u32, _: &[u8]) -> Result<Vec<u8>, String> {
    Err(format!("no upgrade from version {found}"))
}

const KIND: LogKind = LogKind {
    name: "test/Row",
    version: 1,
    upgrade: refuse,
};

/// What the consumer was offered, in order, with what it answered.
#[derive(Default)]
struct Seen {
    offers: Vec<(String, Delivery, u32)>,
    last_take_ns: Option<u64>,
}

/// How much the consumer takes of each offer.
#[derive(Clone, Copy)]
enum Take {
    All,
    AtMost(u32),
    /// One entry per interval at most, by the runtime's clock.
    OnePer(Duration),
    /// Nothing while the gate is shut, then everything.
    Gated(&'static AtomicBool),
}

struct Sink {
    seen: Arc<Mutex<Seen>>,
    take: Take,
}

fn on_deliver(m: In<Deliver>, cfg: Config<Arc<(Arc<Mutex<Seen>>, Take)>>) -> Reply<u32> {
    let Deliver { key, delivery } = m.into_inner();
    let (seen, take) = &**cfg;
    let mut seen = seen.lock().unwrap();
    let offered = match &delivery {
        Delivery::Entries { entries, .. } => entries.len() as u32,
        _ => 1,
    };
    let taken = match *take {
        Take::All => offered,
        Take::AtMost(n) => offered.min(n),
        Take::OnePer(every) => {
            let now = funga_stroma::now_ns();
            if seen
                .last_take_ns
                .is_none_or(|t| now.saturating_sub(t) >= every.as_nanos() as u64)
            {
                seen.last_take_ns = Some(now);
                offered.min(1)
            } else {
                0
            }
        }
        Take::Gated(open) => {
            if open.load(Ordering::SeqCst) {
                offered
            } else {
                0
            }
        }
    };
    seen.offers.push((key, delivery, taken));
    Reply(taken)
}

impl Plugin for Sink {
    type Face = To<Deliver>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Deliver>, SetupError> {
        let deliver = s.message::<Deliver>(key);
        s.actor(on_deliver, (deliver, Arc::new((self.seen, self.take))));
        Ok(deliver)
    }
}

/// The log, a consumer and a watcher per key: what a daemon would assemble.
struct Rig {
    home: Home,
    options: LogOptions,
    cache: TailCache,
    watch: Vec<(String, LogCursor)>,
    page: u32,
    seen: Arc<Mutex<Seen>>,
    take: Take,
}

impl Plugin for Rig {
    type Face = LogFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<LogFace, SetupError> {
        let log = s.add(
            LogPlugin {
                home: self.home,
                kind: KIND,
                options: self.options,
                cache: self.cache,
            },
            "log",
        )?;
        let sink = s.add(
            Sink {
                seen: self.seen,
                take: self.take,
            },
            "sink",
        )?;
        for (key, start) in self.watch {
            let w = LogWatcher {
                log,
                key: key.clone(),
                sink,
                start,
                page: self.page,
                page_bytes: 4 << 20,
                retry: self.options.watch_retry,
            };
            s.add(w, format!("watch-{key}").as_str())?;
        }
        Ok(log)
    }
}

fn rig(
    disk: &SimDisk,
    options: LogOptions,
    watch: &[&str],
    take: Take,
    page: u32,
) -> (Runtime, LogFace, Arc<Mutex<Seen>>) {
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let rt = Runtime::stepped(17);
    let watch = watch.iter().map(|k| (k.to_string(), LogCursor::default())).collect();
    let (_, face) = rt
        .add(
            Rig {
                home,
                options,
                cache: TailCache::default(),
                watch,
                page,
                seen: seen.clone(),
                take,
            },
            "rig",
        )
        .unwrap();
    rt.advance_by(Duration::from_millis(10), 1_000_000);
    (rt, face, seen)
}

fn append(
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

/// Every entry the consumer took, by key, in the order taken (repeats kept), and every notice.
fn taken(seen: &Mutex<Seen>, key: &str) -> (Vec<String>, Vec<Delivery>) {
    let seen = seen.lock().unwrap();
    let mut entries = Vec::new();
    let mut notices = Vec::new();
    for (k, d, n) in &seen.offers {
        if k != key || *n == 0 {
            continue;
        }
        match d {
            Delivery::Entries { entries: e, .. } => entries.extend(
                e.iter()
                    .take(*n as usize)
                    .map(|e| String::from_utf8(e.bytes.clone()).unwrap()),
            ),
            other => notices.push(other.clone()),
        }
    }
    (entries, notices)
}

fn texts(prefix: &str, range: std::ops::RangeInclusive<u64>) -> Vec<String> {
    range.map(|i| format!("{prefix}{i}")).collect()
}

#[test]
fn append_range_head_and_generations_through_the_face() {
    let disk = SimDisk::new();
    let (rt, face, _) = rig(&disk, LogOptions::default(), &[], Take::All, 16);
    let a = append(&rt, &face, "k", &["a1", "a2"]).unwrap();
    assert_eq!((a.generation, a.first, a.last), (1, 1, 2));
    // A retry that names where it expected to land appends nothing a second time.
    let retry = Append {
        key: "k".into(),
        expect_next: Some(1),
        entries: vec![b"a1".to_vec(), b"a2".to_vec()],
    };
    let to = face.append;
    assert_eq!(
        rt.block_on(async move { to.ask(retry).await }).unwrap().unwrap(),
        Err(LogFailure::NotAt { next: 3 })
    );
    append(&rt, &face, "k", &["a3"]).unwrap();
    let head = face.head;
    let h = rt
        .block_on(async move { head.get("k".to_string()).await })
        .unwrap()
        .unwrap();
    assert_eq!(
        (h.generation, h.first_kept, h.last),
        (1, 1, 3),
        "the head is published with the append"
    );
    let range = |generation: Option<u32>, from, to_, limit, order| {
        let r = ReadRange {
            key: "k".into(),
            generation,
            from,
            to: to_,
            limit,
            bytes: u64::MAX,
            order,
            stamps_after: None,
        };
        let to = face.range;
        rt.block_on(async move { to.ask(r).await }).unwrap().unwrap()
    };
    let page = range(None, 2, 9, 10, Order::Forward).unwrap();
    assert_eq!(page.entries.iter().map(|e| e.position).collect::<Vec<_>>(), [2, 3]);
    let page = range(None, 1, 3, 2, Order::Backward).unwrap();
    assert_eq!(page.entries.iter().map(|e| e.position).collect::<Vec<_>>(), [3, 2]);
    let ng = face.new_generation;
    assert_eq!(
        rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
            .unwrap()
            .unwrap(),
        Ok(2)
    );
    assert_eq!(
        append(&rt, &face, "k", &["b1"]).unwrap().first,
        1,
        "positions restart in the new generation"
    );
    assert_eq!(
        range(Some(1), 1, 9, 9, Order::Forward).unwrap().entries.len(),
        3,
        "the old generation reads"
    );
    let dr = face.drop;
    assert_eq!(
        rt.block_on(async move {
            dr.ask(DropLog {
                key: "k".into(),
                generation: Some(1),
            })
            .await
        })
        .unwrap()
        .unwrap(),
        Ok(())
    );
    let Err(LogFailure::Gone { head }) = range(Some(1), 1, 9, 9, Order::Forward) else {
        panic!("a dropped generation read")
    };
    assert_eq!(head.generation, 2);
    // Dropping the whole log moves it to a new, empty generation: numbers never repeat.
    assert_eq!(
        rt.block_on(async move {
            dr.ask(DropLog {
                key: "k".into(),
                generation: None,
            })
            .await
        })
        .unwrap()
        .unwrap(),
        Ok(())
    );
    let h = rt.block_on(async move { head_of(face, "k").await }).unwrap();
    assert_eq!((h.generation, h.last), (3, 0));
}

async fn head_of(face: LogFace, key: &str) -> funga_trametes::log::LogHead {
    face.head.get(key.to_string()).await.unwrap()
}

#[test]
fn a_watcher_gets_every_entry_in_order_through_partial_takes() {
    let disk = SimDisk::new();
    let (rt, face, seen) = rig(&disk, LogOptions::default(), &["k"], Take::AtMost(3), 8);
    for i in 0..10 {
        let batch: Vec<String> = (1..=5).map(|j| format!("e{}", i * 5 + j)).collect();
        append(&rt, &face, "k", &batch.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();
    }
    rt.advance_by(Duration::from_secs(5), 10_000_000);
    let (entries, notices) = taken(&seen, "k");
    assert_eq!(
        entries,
        texts("e", 1..=50),
        "every entry once, in order, though each offer was taken only in part"
    );
    assert!(notices.is_empty(), "{notices:?}");
}

/// The appender writes one entry a millisecond; the consumer takes at most one entry each
/// 100 ms: a hundred times slower. It loses nothing.
#[test]
fn a_watcher_a_hundred_times_slower_loses_nothing() {
    let disk = SimDisk::new();
    let (rt, face, seen) = rig(
        &disk,
        LogOptions::default(),
        &["k"],
        Take::OnePer(Duration::from_millis(100)),
        64,
    );
    for i in 1..=400u64 {
        append(&rt, &face, "k", &[&format!("e{i}")]).unwrap();
        rt.advance_by(Duration::from_millis(1), 100_000);
    }
    let after_appends = taken(&seen, "k").0.len();
    assert!(
        after_appends < 40,
        "the consumer is slow: {after_appends} taken while 400 were written"
    );
    rt.advance_by(Duration::from_secs(60), 100_000_000);
    let (entries, notices) = taken(&seen, "k");
    assert_eq!(entries, texts("e", 1..=400));
    assert!(notices.is_empty());
}

/// Retention passes a watcher whose consumer takes nothing yet: once it takes again, it is told
/// `Trimmed` first, then gets everything from the first entry kept. A new watcher from the start
/// is told the same.
#[test]
fn a_watcher_behind_retention_is_told() {
    static GATE: AtomicBool = AtomicBool::new(false);
    let disk = SimDisk::new();
    let options = LogOptions {
        segment_bytes: 120,
        retention: Retention {
            max_entries: Some(10),
            max_bytes: None,
        },
        ..LogOptions::default()
    };
    let (rt, face, seen) = rig(&disk, options, &["k"], Take::Gated(&GATE), 64);
    for i in 1..=60u64 {
        append(&rt, &face, "k", &[&format!("e{i}")]).unwrap();
        rt.advance_by(Duration::from_millis(1), 100_000);
    }
    assert!(taken(&seen, "k").0.is_empty(), "the consumer took nothing while shut");
    let head = rt.block_on(async move { head_of(face, "k").await }).unwrap();
    assert!(head.first_kept > 1, "retention ran: {head:?}");
    GATE.store(true, Ordering::SeqCst);
    rt.advance_by(Duration::from_secs(2), 10_000_000);
    let (entries, notices) = taken(&seen, "k");
    assert_eq!(
        notices,
        [Delivery::Trimmed {
            generation: 1,
            first_kept: head.first_kept
        }],
        "told, before any entry"
    );
    assert_eq!(
        entries,
        texts("e", head.first_kept..=60),
        "then everything kept, in order"
    );
}

/// The state a crash leaves when it falls between a durable append and its commit: the entries
/// are on disk and no head says so. With no further append, the watcher's start pull finds them.
#[test]
fn entries_durable_without_a_published_head_reach_the_watcher() {
    let disk = SimDisk::new();
    {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        log.append_batch(&[b"e1".to_vec(), b"e2".to_vec()]).unwrap();
    }
    let (rt, _face, seen) = rig(
        &disk.after(Crash::Process),
        LogOptions::default(),
        &["k"],
        Take::All,
        16,
    );
    rt.advance_by(Duration::from_secs(1), 10_000_000);
    assert_eq!(
        taken(&seen, "k").0,
        ["e1", "e2"],
        "no append followed, and the watcher still got them"
    );
}

/// A new generation is told before its entries; a dropped one is told, never hung on.
#[test]
fn generations_new_and_dropped_are_told() {
    let disk = SimDisk::new();
    let (rt, face, seen) = rig(&disk, LogOptions::default(), &["k"], Take::All, 16);
    append(&rt, &face, "k", &["a1", "a2"]).unwrap();
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    let ng = face.new_generation;
    rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
        .unwrap()
        .unwrap()
        .unwrap();
    append(&rt, &face, "k", &["b1"]).unwrap();
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    let (entries, notices) = taken(&seen, "k");
    assert_eq!(entries, ["a1", "a2", "b1"]);
    assert_eq!(notices, [Delivery::NewGeneration { generation: 2 }]);

    // A watcher still in generation 2 when the whole log is dropped is told it is gone.
    let dr = face.drop;
    rt.block_on(async move {
        dr.ask(DropLog {
            key: "k".into(),
            generation: None,
        })
        .await
    })
    .unwrap()
    .unwrap()
    .unwrap();
    append(&rt, &face, "k", &["c1"]).unwrap();
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    let (entries, notices) = taken(&seen, "k");
    assert_eq!(entries, ["a1", "a2", "b1", "c1"]);
    assert_eq!(
        notices,
        [
            Delivery::NewGeneration { generation: 2 },
            Delivery::Gone { generation: 2, now: 3 }
        ]
    );
}

/// Many open logs, each writing more than the total budget holds: the cache stays within it,
/// and reads past the cache come from disk.
#[test]
fn the_tail_cache_keeps_its_total_budget_across_many_logs() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let rt = Runtime::stepped(23);
    let cache = TailCache {
        per_log_entries: 64,
        per_log_bytes: 64 << 10,
        total_bytes: 256 << 10,
        max_open: 128,
    };
    let (_, face) = rt
        .add(
            Rig {
                home,
                options: LogOptions::default(),
                cache,
                watch: Vec::new(),
                page: 16,
                seen,
                take: Take::All,
            },
            "rig",
        )
        .unwrap();
    let big = vec![b'x'; 10 << 10];
    let stats = face.stats;
    for round in 0..4 {
        for k in 0..100 {
            let a = Append {
                key: format!("log-{k}"),
                expect_next: None,
                entries: vec![big.clone(), format!("r{round}").into_bytes()],
            };
            let to = face.append;
            rt.block_on(async move { to.ask(a).await }).unwrap().unwrap().unwrap();
            let s = stats.get().unwrap().unwrap_or_default();
            assert!(s.cached_bytes <= cache.total_bytes, "{s:?}");
        }
    }
    let s = stats.get().unwrap().unwrap_or_default();
    assert_eq!(s.open_logs, 100);
    assert!(s.cached_bytes > 0 && s.cached_entries > 0, "{s:?}");
    // The earliest entry of the first log, long evicted, reads from disk.
    let r = ReadRange {
        key: "log-0".into(),
        generation: None,
        from: 1,
        to: 2,
        limit: 2,
        bytes: u64::MAX,
        order: Order::Forward,
        stamps_after: None,
    };
    let to = face.range;
    let page = rt.block_on(async move { to.ask(r).await }).unwrap().unwrap().unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[1].bytes, b"r0");
}

// Crash sweeps

/// Appends one entry per tick, each naming the position it must land at, until `total`.
struct Producer {
    log: LogFace,
    key: String,
    total: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "test/Produced@1")]
struct Produced {
    next: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "test/ProduceTick@1", reply = ())]
struct ProduceTick;

async fn on_produce(
    _: In<ProduceTick>,
    st: &mut Produced,
    cfg: Config<Arc<(LogFace, String, u64)>>,
) -> Result<(), funga_stroma::CallError> {
    let (log, key, total) = &**cfg;
    if st.next > *total {
        return Ok(());
    }
    let a = Append {
        key: key.clone(),
        expect_next: Some(st.next),
        entries: vec![format!("e{}", st.next).into_bytes()],
    };
    st.next = match log.append.ask(a).await? {
        Ok(a) => a.last + 1,
        // Already appended by a try that crashed before it could record so.
        Err(LogFailure::NotAt { next }) => next,
        Err(e) => return Err(funga_stroma::CallError::Gone(format!("{e:?}"))),
    };
    Ok(())
}

impl Plugin for Producer {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state_with(key.clone(), Produced { next: 1 });
        let tick = s.private_message::<ProduceTick>(key);
        s.group(st)
            .on_with(tick, on_produce, Arc::new((self.log, self.key, self.total)));
        s.every(Duration::from_millis(5), tick, ProduceTick);
        Ok(())
    }
}

struct SweepRig {
    disk: SimDisk,
    seen: Arc<Mutex<Seen>>,
    total: u64,
}

impl Plugin for SweepRig {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let home =
            Home::open_on(Arc::new(self.disk), "/h", "test").map_err(|e| SetupError::new("home", e.to_string(), ""))?;
        let log = s.add(
            LogPlugin {
                home,
                kind: KIND,
                options: LogOptions::default(),
                cache: TailCache::default(),
            },
            "log",
        )?;
        let sink = s.add(
            Sink {
                seen: self.seen,
                take: Take::AtMost(2),
            },
            "sink",
        )?;
        s.add(
            LogWatcher {
                log,
                key: "k".into(),
                sink,
                start: LogCursor::default(),
                page: 4,
                page_bytes: 4 << 20,
                retry: Duration::from_millis(20),
            },
            "watch",
        )?;
        s.add(
            Producer {
                log,
                key: "k".into(),
                total: self.total,
            },
            "producer",
        )?;
        Ok(())
    }
}

/// Runs the producer and the watcher to the end, crashing at `hook`'s await point; on a cold
/// restart the runtime is built again on what a process kill leaves. Returns the log's entries
/// and the consumer's entries with repeats removed by position.
type Hook = Box<dyn Fn(&funga_stroma::AwaitPoint) -> CrashAction + Send + Sync>;

fn run_sweep_case(
    mode: Option<CrashRestartMode>,
    hook: Option<Hook>,
    total: u64,
) -> (Vec<String>, Vec<String>, Vec<funga_stroma::AwaitPoint>) {
    let disk = SimDisk::new();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let rt = Runtime::stepped(31);
    rt.clear_await_points();
    if let Some(h) = hook {
        rt.set_await_hook(move |ap| h(ap));
    }
    rt.add(
        SweepRig {
            disk: disk.clone(),
            seen: seen.clone(),
            total,
        },
        "sweep",
    )
    .unwrap();
    rt.advance_by(Duration::from_secs(3), 50_000_000);
    let points = rt.await_points();
    let (rt, disk) = if mode == Some(CrashRestartMode::ColdRestart) {
        drop(rt);
        let after = disk.after(Crash::Process);
        let rt = Runtime::stepped(32);
        rt.add(
            SweepRig {
                disk: after.clone(),
                seen: seen.clone(),
                total,
            },
            "sweep",
        )
        .unwrap();
        rt.advance_by(Duration::from_secs(3), 50_000_000);
        (rt, after)
    } else {
        (rt, disk)
    };
    drop(rt);
    let home = Home::open_on(Arc::new(disk.after(Crash::Process)), "/h", "test").unwrap();
    let log = home.log("k", KIND, LogOptions::default()).unwrap();
    let h = log.head();
    let in_log = log
        .range(1, 1, h.last, usize::MAX, u64::MAX, funga_trametes::log::Order::Forward)
        .unwrap()
        .into_iter()
        .map(|e| String::from_utf8(e.bytes).unwrap())
        .collect();
    let mut delivered: Vec<String> = Vec::new();
    for e in taken(&seen, "k").0 {
        // At least once by position: a repeat is the same entry again, and only ever a repeat.
        let pos: usize = e.trim_start_matches('e').parse().unwrap();
        if pos <= delivered.len() {
            assert_eq!(delivered[pos - 1], e, "a repeat must be the same entry");
        } else {
            assert_eq!(
                pos,
                delivered.len() + 1,
                "{e} offered after {} with a gap",
                delivered.len()
            );
            delivered.push(e);
        }
    }
    (in_log, delivered, points)
}

#[test]
fn a_crash_at_every_await_of_the_producer_and_the_watcher_loses_and_duplicates_nothing() {
    let total = 12;
    let (in_log, delivered, _) = run_sweep_case(None, None, total);
    assert_eq!(in_log, texts("e", 1..=total));
    assert_eq!(delivered, texts("e", 1..=total));
    let report = crash_sweep_await_points::<String, _, _>(
        "",
        || {
            Ok(run_sweep_case(None, None, total)
                .2
                .into_iter()
                .filter(|ap| ap.target.contains("LogWatch@1") || ap.target.contains("test/Produced@1"))
                .collect())
        },
        |mode, _idx, hook, _fired| {
            let (in_log, delivered, _) = run_sweep_case(Some(mode), Some(hook), total);
            if in_log != texts("e", 1..=total) {
                return Err(format!("{mode:?}: the log holds {in_log:?}"));
            }
            if delivered != texts("e", 1..=total) {
                return Err(format!("{mode:?}: the consumer got {delivered:?}"));
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(report.entries.len() >= 4, "{report:?}");
    assert!(report.all_crashed(), "{report:?}");
}

/// The head wakes the watcher at once: with a retry tick of ten seconds, an append is delivered
/// within milliseconds.
#[test]
fn a_watcher_wakes_on_its_head_not_the_tick() {
    let disk = SimDisk::new();
    let options = LogOptions {
        watch_retry: Duration::from_secs(10),
        ..LogOptions::default()
    };
    let (rt, face, seen) = rig(&disk, options, &["k"], Take::All, 16);
    rt.advance_by(Duration::from_millis(50), 1_000_000);
    append(&rt, &face, "k", &["e1"]).unwrap();
    rt.advance_by(Duration::from_millis(50), 1_000_000);
    assert_eq!(
        taken(&seen, "k").0,
        ["e1"],
        "delivered on the head's change, long before the tick"
    );
}

/// One log keeps no more than its own cap, whatever the total budget allows.
#[test]
fn one_log_keeps_its_own_tail_cap() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let rt = Runtime::stepped(29);
    let cache = TailCache {
        per_log_entries: 4,
        per_log_bytes: 1 << 20,
        total_bytes: 64 << 20,
        max_open: 8,
    };
    let (_, face) = rt
        .add(
            Rig {
                home,
                options: LogOptions::default(),
                cache,
                watch: Vec::new(),
                page: 16,
                seen,
                take: Take::All,
            },
            "rig",
        )
        .unwrap();
    for i in 1..=10u64 {
        append(&rt, &face, "k", &[&format!("e{i}")]).unwrap();
    }
    let s = face.stats.get().unwrap().unwrap_or_default();
    assert_eq!((s.cached_entries, s.cached_bytes), (4, 9), "{s:?}: e7..e10");
}

/// A log that cannot be read: refuses, and counts how often it was asked.
struct Unreadable {
    asked: Arc<AtomicUsize>,
}

fn on_unreadable(_: In<ReadRange>, asked: Config<Arc<AtomicUsize>>) -> Reply<Result<Page, LogFailure>> {
    asked.fetch_add(1, Ordering::SeqCst);
    Reply(Err(LogFailure::Refused {
        reason: "a failing disk".into(),
    }))
}

impl Plugin for Unreadable {
    type Face = To<ReadRange>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<ReadRange>, SetupError> {
        let range = s.message::<ReadRange>(key);
        s.actor(on_unreadable, (range, self.asked));
        Ok(range)
    }
}

/// A log that cannot be read has no head. The next log's is not taken for it: the watcher asked for its own again at every tick,
/// and whenever the other one grew, though it tries again only when its own head changes.
#[test]
fn a_watcher_without_a_head_does_not_follow_the_next_log() {
    let disk = SimDisk::new();
    let options = LogOptions {
        watch_retry: Duration::from_millis(20),
        ..LogOptions::default()
    };
    let (rt, face, seen) = rig(&disk, options, &[], Take::All, 16);
    append(&rt, &face, "c", &["e1"]).unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let (_u, range) = rt.add(Unreadable { asked: asked.clone() }, "unreadable").unwrap();
    let (_s, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take: Take::All,
            },
            "sink-b",
        )
        .unwrap();
    let log = LogFace { range, ..face };
    rt.add(
        LogWatcher {
            log,
            key: "b".into(),
            sink,
            start: LogCursor::default(),
            page: 16,
            page_bytes: 4 << 20,
            retry: options.watch_retry,
        },
        "watch-b",
    )
    .unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    append(&rt, &face, "c", &["e2"]).unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let told: Vec<Delivery> = seen.lock().unwrap().offers.iter().map(|(_, d, _)| d.clone()).collect();
    assert_eq!(
        told,
        [Delivery::Failed {
            generation: 0,
            reason: "a failing disk".into()
        }],
        "told once"
    );
    assert_eq!(
        asked.load(Ordering::SeqCst),
        1,
        "asked at its start, and its own head never changed"
    );
}

fn read(rt: &Runtime, log: &LogFace, r: ReadRange) -> Page {
    rt.block_on(log.range.ask(r)).unwrap().unwrap().unwrap()
}

/// From memory or from the disk, a page says whether it is the last one.
#[test]
fn a_page_says_whether_there_are_more_entries_and_stamps() {
    for cached in [true, false] {
        let rt = Runtime::stepped(7);
        let mut cache = TailCache::default();
        if !cached {
            cache.per_log_entries = 0;
        }
        let home = Home::open_on(Arc::new(SimDisk::new()), "/h", "test").unwrap();
        let plugin = LogPlugin {
            home,
            kind: KIND,
            options: LogOptions::default(),
            cache,
        };
        let (_, log) = rt.add(plugin, "log").unwrap();
        for _ in 0..10 {
            append(&rt, &log, "k", &[&"x".repeat(1_000)]).unwrap();
        }
        for position in 1..=4 {
            let stamp = Stamp {
                key: "k".into(),
                generation: 1,
                position,
                bytes: vec![b's'; 500],
            };
            rt.block_on(log.stamp.ask(stamp)).unwrap().unwrap().unwrap();
        }
        let ask = |from, to, limit, bytes, order| {
            let page = read(
                &rt,
                &log,
                ReadRange {
                    key: "k".into(),
                    generation: None,
                    from,
                    to,
                    limit,
                    bytes,
                    order,
                    stamps_after: Some(1),
                },
            );
            let entries: Vec<u64> = page.entries.iter().map(|e| e.position).collect();
            let stamps: Vec<u64> = page.stamps.iter().map(|s| s.seq).collect();
            ((entries, page.more), (stamps, page.more_stamps))
        };
        let (forward, backward) = (Order::Forward, Order::Backward);
        let all: Vec<u64> = (1..=10).collect();
        assert_eq!(
            ask(1, u64::MAX, 99, u64::MAX, forward),
            ((all, false), (vec![2, 3, 4], false))
        );
        assert_eq!(
            ask(5, u64::MAX, 99, 2_100, forward),
            ((vec![5, 6], true), (vec![2, 3, 4], false))
        );
        assert_eq!(
            ask(9, u64::MAX, 99, 2_100, forward),
            ((vec![9, 10], false), (vec![2, 3, 4], false))
        );
        assert_eq!(ask(1, 10, 99, 1_100, backward), ((vec![10], true), (vec![2, 3], true)));
        assert_eq!(ask(1, 10, 1, u64::MAX, backward), ((vec![10], true), (vec![2], true)));
        assert_eq!(
            ask(1, 1, 1, 0, backward),
            ((vec![1], false), (vec![2], true)),
            "one in any case"
        );
        assert_eq!(
            ask(11, 20, 9, 9_999, forward),
            ((vec![], false), (vec![2, 3, 4], false))
        );
    }
}

/// The largest that is documented passes through its message, and what is larger is refused with what to do about it.
#[test]
fn the_largest_batch_and_the_largest_stamp_are_taken_and_larger_ones_are_refused() {
    let rt = Runtime::stepped(8);
    let home = Home::open_on(Arc::new(SimDisk::new()), "/h", "test").unwrap();
    let plugin = LogPlugin {
        home,
        kind: KIND,
        options: LogOptions::default(),
        cache: TailCache::default(),
    };
    let (_, log) = rt.add(plugin, "log").unwrap();
    let append = |entries: Vec<Vec<u8>>| {
        rt.block_on(log.append.ask(Append {
            key: "k".into(),
            expect_next: None,
            entries,
        }))
        .unwrap()
    };
    let largest = MAX_BATCH_BYTES as usize - 9;
    assert_eq!(append(vec![vec![0; largest]]).unwrap().unwrap().last, 1);
    let refused = append(vec![vec![0; largest + 1]]).unwrap().unwrap_err();
    assert!(
        matches!(&refused, LogFailure::Refused { reason } if reason.contains("split it")),
        "{refused:?}"
    );
    let refused = append(vec![vec![0; largest]; 3]).unwrap_err();
    assert!(refused.to_string().contains("split it"), "{refused}");
    // Many small ones: their lengths are counted too.
    let many = MAX_BATCH_BYTES as usize / 10;
    assert!(append(vec![vec![0]; many]).unwrap().is_ok());
    let stamp = |bytes: usize| {
        rt.block_on(log.stamp.ask(Stamp {
            key: "k".into(),
            generation: 1,
            position: 1,
            bytes: vec![0; bytes],
        }))
        .unwrap()
        .unwrap()
    };
    assert_eq!(stamp(MAX_STAMP_BYTES), Ok(1));
    let refused = stamp(MAX_STAMP_BYTES + 1);
    assert!(
        matches!(&refused, Err(LogFailure::Refused { reason }) if reason.contains("smaller")),
        "{refused:?}"
    );
    let page = read(
        &rt,
        &log,
        ReadRange {
            key: "k".into(),
            generation: None,
            from: 1,
            to: 1,
            limit: 1,
            bytes: 0,
            order: Order::Forward,
            stamps_after: None,
        },
    );
    assert_eq!(page.entries[0].bytes.len(), largest);
    assert_eq!(page.entries[0].stamp.as_ref().map(Vec::len), Some(MAX_STAMP_BYTES));
}

fn read_answer(rt: &Runtime, log: &LogFace, r: ReadRange) -> Result<Page, LogFailure> {
    rt.block_on(log.range.ask(r)).unwrap().unwrap()
}

fn set_stamp(rt: &Runtime, log: &LogFace, position: u64, bytes: Vec<u8>) -> u64 {
    let stamp = Stamp {
        key: "k".into(),
        generation: 1,
        position,
        bytes,
    };
    rt.block_on(log.stamp.ask(stamp)).unwrap().unwrap().unwrap()
}

/// From the disk, from memory, and from both: whatever is asked for, the pages together have all of it once, none is larger than asked,
/// and each says rightly whether there is more.
#[test]
fn all_pages_together_are_the_range_wherever_they_come_from() {
    let caches = [
        (
            "disk-only",
            TailCache {
                per_log_entries: 0,
                per_log_bytes: 0,
                total_bytes: 0,
                max_open: 16,
            },
        ),
        (
            "partial-tail",
            TailCache {
                per_log_entries: 10,
                per_log_bytes: 8_000,
                total_bytes: 16_000,
                max_open: 16,
            },
        ),
        ("full-tail", TailCache::default()),
    ];

    // 40 entries with mixed sizes (0B, tiny, 50B, 300B, 1400B) across multiple segments & index strides (16).
    let payloads: Vec<Vec<u8>> = (1..=40u64)
        .map(|i| {
            let len = match i % 5 {
                0 => 0,
                1 => 3,
                2 => 50,
                3 => 300,
                _ => 1400,
            };
            let mut b = vec![b'a' + (i % 26) as u8; len];
            if len >= 3 {
                let tag = format!("{i:02}:");
                b[..3].copy_from_slice(tag.as_bytes());
            }
            b
        })
        .collect();

    for (label, cache) in caches {
        let rt = Runtime::stepped(101);
        let disk = Arc::new(SimDisk::new());
        let home = Home::open_on(disk, "/h", "test").unwrap();
        let options = LogOptions {
            segment_bytes: 2_000, // forces many segments + multi-stride segments
            ..LogOptions::default()
        };
        let (_, log) = rt
            .add(
                LogPlugin {
                    home,
                    kind: KIND,
                    options,
                    cache,
                },
                "log",
            )
            .unwrap();

        for chunk in payloads.chunks(4) {
            let to = log.append;
            let entries = chunk.to_vec();
            rt.block_on(async move {
                to.ask(Append {
                    key: "k".into(),
                    expect_next: None,
                    entries,
                })
                .await
            })
            .unwrap()
            .unwrap()
            .unwrap();
        }

        // Add stamps of varied sizes (including re-stamping pos 5 to verify latest wins and seq ordering).
        let mut expected_stamps: Vec<(u64, u64, Vec<u8>)> = Vec::new();
        for (idx, pos) in [1u64, 5, 16, 17, 25, 32, 33, 40, 5].into_iter().enumerate() {
            let sz = [0usize, 10, 80, 250, 900, 15, 40, 500, 60][idx];
            let data = vec![b's' + (idx as u8 % 5); sz];
            let seq = set_stamp(&rt, &log, pos, data.clone());
            expected_stamps.retain(|(_, p, _)| *p != pos);
            expected_stamps.push((seq, pos, data));
        }
        expected_stamps.sort_by_key(|(s, ..)| *s);

        let stamp_of = |pos: u64| {
            expected_stamps
                .iter()
                .find(|(_, p, _)| *p == pos)
                .map(|(_, _, b)| b.clone())
        };

        // Check limit == 0 on non-empty and empty ranges.
        let p_zero_nonempty = read_answer(
            &rt,
            &log,
            ReadRange {
                key: "k".into(),
                generation: Some(1),
                from: 1,
                to: 40,
                limit: 0,
                bytes: 1000,
                order: Order::Forward,
                stamps_after: Some(0),
            },
        )
        .unwrap();
        assert!(p_zero_nonempty.entries.is_empty(), "{label}");
        assert!(p_zero_nonempty.more, "{label}: limit=0 non-empty must set more=true");
        assert!(p_zero_nonempty.stamps.is_empty(), "{label}");
        assert!(
            p_zero_nonempty.more_stamps,
            "{label}: limit=0 non-empty stamps must set more_stamps=true"
        );

        let p_zero_empty = read_answer(
            &rt,
            &log,
            ReadRange {
                key: "k".into(),
                generation: Some(1),
                from: 41,
                to: 50,
                limit: 0,
                bytes: 1000,
                order: Order::Forward,
                stamps_after: Some(99),
            },
        )
        .unwrap();
        assert!(p_zero_empty.entries.is_empty(), "{label}");
        assert!(!p_zero_empty.more, "{label}: empty range must set more=false");
        assert!(
            !p_zero_empty.more_stamps,
            "{label}: empty stamps must set more_stamps=false"
        );

        // Exhaustive pagination over (order, range, limit, bytes).
        for order in [Order::Forward, Order::Backward] {
            for (from, to) in [(1u64, 40u64), (1, 1), (16, 17), (15, 34), (30, 40)] {
                for limit in [1u32, 3, 17, 100] {
                    for bytes in [0u64, 1, ENTRY_OVERHEAD, 90, 350, 1500, u64::MAX] {
                        let mut got: Vec<LogEntry> = Vec::new();
                        let (mut cur_from, mut cur_to) = (from, to);
                        loop {
                            let p = read_answer(
                                &rt,
                                &log,
                                ReadRange {
                                    key: "k".into(),
                                    generation: Some(1),
                                    from: cur_from,
                                    to: cur_to,
                                    limit,
                                    bytes,
                                    order,
                                    stamps_after: None,
                                },
                            )
                            .unwrap();
                            assert!(
                                !p.entries.is_empty(),
                                "{label} {order:?} {from}..={to} limit={limit} bytes={bytes}"
                            );
                            assert!(p.entries.len() <= limit as usize);
                            if p.entries.len() > 1 {
                                let sum: u64 = p
                                    .entries
                                    .iter()
                                    .map(|e| {
                                        ENTRY_OVERHEAD
                                            + e.bytes.len() as u64
                                            + e.stamp.as_ref().map_or(0, Vec::len) as u64
                                    })
                                    .sum();
                                assert!(sum <= bytes, "{label} {order:?} over budget: sum={sum} > bytes={bytes}");
                            }
                            let last_pos = p.entries.last().unwrap().position;
                            got.extend(p.entries);
                            let remaining = match order {
                                Order::Forward => last_pos < to,
                                Order::Backward => last_pos > from,
                            };
                            assert_eq!(
                                p.more, remaining,
                                "{label} {order:?} {from}..={to} limit={limit} bytes={bytes} last={last_pos}: more mismatch"
                            );
                            if !p.more {
                                break;
                            }
                            match order {
                                Order::Forward => cur_from = last_pos + 1,
                                Order::Backward => cur_to = last_pos - 1,
                            }
                        }
                        let mut want_pos: Vec<u64> = (from..=to).collect();
                        if order == Order::Backward {
                            want_pos.reverse();
                        }
                        let got_pos: Vec<u64> = got.iter().map(|e| e.position).collect();
                        assert_eq!(
                            got_pos, want_pos,
                            "{label} {order:?} {from}..={to} limit={limit} bytes={bytes}"
                        );
                        for e in &got {
                            assert_eq!(e.bytes, payloads[(e.position - 1) as usize]);
                            assert_eq!(e.stamp, stamp_of(e.position));
                        }
                    }
                }
            }
        }

        // Exact-fit byte boundary test on two consecutive entries: verify `more` is false when no 3rd entry exists,
        // and true when a 3rd entry exists.
        let e1_sz = ENTRY_OVERHEAD + payloads[0].len() as u64 + stamp_of(1).map_or(0, |s| s.len() as u64);
        let e2_sz = ENTRY_OVERHEAD + payloads[1].len() as u64 + stamp_of(2).map_or(0, |s| s.len() as u64);
        let exact_2 = e1_sz + e2_sz;
        let p_fit_end = read_answer(
            &rt,
            &log,
            ReadRange {
                key: "k".into(),
                generation: Some(1),
                from: 1,
                to: 2,
                limit: 10,
                bytes: exact_2,
                order: Order::Forward,
                stamps_after: None,
            },
        )
        .unwrap();
        assert_eq!(p_fit_end.entries.len(), 2, "{label}");
        assert!(!p_fit_end.more, "{label}: exact fit at end must have more=false");

        let p_fit_more = read_answer(
            &rt,
            &log,
            ReadRange {
                key: "k".into(),
                generation: Some(1),
                from: 1,
                to: 3,
                limit: 10,
                bytes: exact_2,
                order: Order::Forward,
                stamps_after: None,
            },
        )
        .unwrap();
        assert_eq!(p_fit_more.entries.len(), 2, "{label}");
        assert!(
            p_fit_more.more,
            "{label}: exact fit with more entries must have more=true"
        );

        // Move to generation 2 so we also test stamp pagination on an old generation (from disk).
        let to_ng = log.new_generation;
        let gen2 = rt
            .block_on(async move { to_ng.ask(NewGeneration { key: "k".into() }).await })
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(gen2, 2);

        for limit in [1u32, 3, 20] {
            for bytes in [0u64, ENTRY_OVERHEAD, 120, 400, u64::MAX] {
                let mut after = 0u64;
                let mut got_stamps = Vec::new();
                loop {
                    let p = read_answer(
                        &rt,
                        &log,
                        ReadRange {
                            key: "k".into(),
                            generation: Some(1),
                            from: 41,
                            to: 41,
                            limit,
                            bytes,
                            order: Order::Forward,
                            stamps_after: Some(after),
                        },
                    )
                    .unwrap();
                    assert!(!p.stamps.is_empty());
                    after = p.stamps.last().unwrap().seq;
                    got_stamps.extend(p.stamps.into_iter().map(|s| (s.seq, s.position, s.bytes)));
                    let remaining = expected_stamps.iter().any(|(s, ..)| *s > after);
                    assert_eq!(
                        p.more_stamps, remaining,
                        "{label} stamps limit={limit} bytes={bytes} after={after}: more_stamps mismatch"
                    );
                    if !p.more_stamps {
                        break;
                    }
                }
                assert_eq!(
                    got_stamps, expected_stamps,
                    "{label} stamps limit={limit} bytes={bytes}"
                );
            }
        }
    }
}
