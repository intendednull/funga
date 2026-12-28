//! Stamps on entries, and what `StoreSync` promises.

mod common;

use common::{Crash, SimDisk};
use funga_stroma::{Config, FamilySlot, In, Key, Plugin, Reply, Runtime, Setup, SetupError, State, To};
use funga_trametes::log::{
    Append, Deliver, Delivery, LogCursor, LogFace, LogFailure, LogKind, LogOptions, LogPlugin, LogWatcher, Order,
    ReadRange, Retention, Stamp, TailCache,
};
use funga_trametes::{DiskError, Home, Records};
use funga_trametes::{PersistFamilyPlugin, PersistHealth, PutOutcome, SyncStoreBacking};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn refuse(found: u32, _: &[u8]) -> Result<Vec<u8>, String> {
    Err(format!("no upgrade from version {found}"))
}

/// The bytes of the mark that follows what was synced.
const MARK: usize = 17;

const KIND: LogKind = LogKind {
    name: "test/Row",
    version: 1,
    upgrade: refuse,
};

fn stamped(log: &funga_trametes::log::Log) -> BTreeMap<u64, String> {
    let h = log.head();
    log.range(h.generation, h.first_kept, h.last, usize::MAX, u64::MAX, Order::Forward)
        .unwrap()
        .into_iter()
        .filter_map(|e| Some((e.position, String::from_utf8(e.stamp?).unwrap())))
        .collect()
}

#[test]
fn a_stamp_folds_onto_its_entry_latest_wins_and_only_on_kept_entries() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
    log.append_batch(&[b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()])
        .unwrap();
    assert_eq!(log.stamp(1, 2, b"first").unwrap(), 1);
    assert_eq!(log.stamp(1, 2, b"second").unwrap(), 2);
    assert_eq!(log.stamp(1, 3, b"x").unwrap(), 3);
    assert_eq!(log.head().stamps, 3);
    assert_eq!(stamped(&log), BTreeMap::from([(2, "second".into()), (3, "x".into())]));
    let e = log.range(1, 1, 3, 3, u64::MAX, Order::Forward).unwrap();
    assert_eq!(e[0].stamp, None, "an entry with no stamp");
    assert_eq!(
        log.stamp(1, 4, b"y"),
        Err(DiskError::NoSuchPosition(4)),
        "not written yet"
    );
    assert_eq!(log.stamp(1, 0, b"y"), Err(DiskError::NoSuchPosition(0)));
    assert!(matches!(
        log.stamp(1, 1, &vec![0; funga_trametes::log::MAX_STAMP_BYTES + 1]),
        Err(DiskError::StampTooLarge { .. })
    ));
    assert_eq!(
        log.stamps_after(1, 1, 10, u64::MAX)
            .unwrap()
            .iter()
            .map(|s| (s.seq, s.position))
            .collect::<Vec<_>>(),
        [(2, 2), (3, 3)]
    );
    drop(log);
    let log = home.log("k", KIND, LogOptions::default()).unwrap();
    assert_eq!(
        stamped(&log),
        BTreeMap::from([(2, "second".into()), (3, "x".into())]),
        "after a reopen"
    );
    assert_eq!(log.head().stamps, 3);
    // An old generation's stamps read with it.
    let mut log = log;
    log.new_generation().unwrap();
    assert_eq!(log.head().stamps, 0);
    let old = log.range(1, 1, 3, 3, u64::MAX, Order::Forward).unwrap();
    assert_eq!(old[1].stamp.as_deref(), Some(b"second".as_slice()));
    assert_eq!(
        log.stamp(1, 1, b"z"),
        Err(DiskError::NotCurrent {
            generation: 1,
            current: 2
        }),
        "only the current generation's entries"
    );
}

// The crash sweep

#[derive(Default, Debug)]
struct Acked {
    /// Position -> the latest stamp acknowledged on it.
    stamps: BTreeMap<u64, String>,
    in_flight: Option<(u64, String)>,
    last: u64,
    /// The highest stamp seq acknowledged.
    max_seq: u64,
}

const OPTS: LogOptions = LogOptions {
    segment_bytes: 80,
    retention: Retention {
        max_entries: Some(8),
        max_bytes: None,
    },
    watch_retry: Duration::from_millis(100),
    repair_per_tick: 16,
};

/// Appends, stamps the newest entry and re-stamps an older one, under retention: enough stamp
/// records to compact the stamps file more than once.
fn workload(disk: &SimDisk) -> Acked {
    let mut a = Acked::default();
    let Ok(home) = Home::open_on(Arc::new(disk.clone()), "/h", "test") else {
        return a;
    };
    let Ok(mut log) = home.log("k", KIND, OPTS) else {
        return a;
    };
    for i in 1..=30u64 {
        match log.append_batch(&[format!("e{i}").into_bytes()]) {
            Ok(r) => a.last = *r.end(),
            Err(_) => return a,
        }
        for (pos, value) in [
            (a.last, format!("s{i}")),
            (a.last.saturating_sub(2).max(1), format!("t{i}")),
        ] {
            if pos < log.head().first_kept {
                continue;
            }
            a.in_flight = Some((pos, value.clone()));
            match log.stamp(1, pos, value.as_bytes()) {
                Ok(seq) => a.max_seq = seq,
                Err(_) => return a,
            }
            a.stamps.insert(pos, value);
            a.in_flight = None;
        }
    }
    a
}

fn check(disk: SimDisk, a: &Acked, what: &str) {
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home
        .log("k", KIND, OPTS)
        .unwrap_or_else(|e| panic!("{what}: open: {e}"));
    let h = log.head();
    assert!(
        h.stamps >= a.max_seq,
        "{what}: the stamp seq went back to {} after {} was acknowledged",
        h.stamps,
        a.max_seq
    );
    let got = stamped(&log);
    for (pos, value) in got.iter() {
        let acked = a.stamps.get(pos);
        let flying = a.in_flight.as_ref().filter(|(p, _)| p == pos).map(|(_, v)| v);
        assert!(
            acked == Some(value) || flying == Some(value),
            "{what}: position {pos} stamped {value:?}; acknowledged {acked:?}, in flight {flying:?}"
        );
        assert!(
            *pos >= h.first_kept && *pos <= h.last,
            "{what}: a stamp at {pos} outside {h:?}"
        );
    }
    for (pos, value) in a.stamps.iter().filter(|(p, _)| **p >= h.first_kept) {
        let flying = a.in_flight.as_ref().filter(|(p, _)| p == pos).map(|(_, v)| v);
        let now = got.get(pos);
        assert!(
            now == Some(value) || (flying.is_some() && now == flying),
            "{what}: the acknowledged stamp {value:?} at {pos} is {now:?}"
        );
    }
    // The recovered log takes an entry and a stamp that a machine crash then keeps.
    let at = *log
        .append_batch(&[b"later".to_vec()])
        .unwrap_or_else(|e| panic!("{what}: append after recovery: {e}"))
        .end();
    let seq = log
        .stamp(log.head().generation, at, b"after")
        .unwrap_or_else(|e| panic!("{what}: stamp after recovery: {e}"));
    assert!(seq > h.stamps, "{what}: stamp seqs move on");
    drop(log);
    let log = Home::open_on(Arc::new(disk.after(Crash::Machine)), "/h", "test")
        .unwrap()
        .log("k", KIND, OPTS)
        .unwrap();
    assert_eq!(stamped(&log).get(&at).map(String::as_str), Some("after"), "{what}");
}

#[test]
fn a_crash_at_every_point_keeps_acknowledged_stamps_and_no_orphan() {
    let mut point = 1;
    loop {
        let disk = SimDisk::new();
        disk.crash_at(point);
        let a = workload(&disk);
        if !disk.crashed() {
            assert!(point > 200, "the workload reached only {point} points");
            break;
        }
        for crash in [Crash::Machine, Crash::Process, Crash::Torn(5), Crash::Torn(40)] {
            check(disk.after(crash), &a, &format!("crash at op {point} ({crash:?})"));
        }
        point += 1;
    }
}

/// The process is killed at any point of a stamp, the next one opens the log and reads, and then the machine crashes. What was read is
/// still there.
#[test]
fn a_stamp_that_was_read_after_a_kill_survives_a_crash_of_the_machine() {
    let open = |disk: &SimDisk| {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        home.log("k", KIND, OPTS).unwrap()
    };
    let mut read_unanswered = 0;
    for again in [false, true] {
        for point in 1.. {
            let disk = SimDisk::new();
            let mut log = open(&disk);
            log.append_batch(&[b"e1".to_vec()]).unwrap();
            if again {
                log.stamp(1, 1, b"old").unwrap();
            }
            disk.crash_at(disk.ops() + point);
            let answered = log.stamp(1, 1, b"new").is_ok();
            let killed = disk.after(Crash::Process);
            let read = stamped(&open(&killed));
            let is_new = read.get(&1).is_some_and(|s| s == "new");
            read_unanswered += u32::from(is_new && !answered);
            assert_eq!(
                stamped(&open(&killed.after(Crash::Machine))),
                read,
                "again {again}, point {point}"
            );
            if !disk.crashed() {
                assert!(is_new);
                break;
            }
        }
    }
    assert!(read_unanswered > 0, "no kill left a whole stamp that was not synced");
}

#[test]
fn retention_drops_stamps_with_their_entries_and_compacts_the_file() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("k", KIND, OPTS).unwrap();
    for i in 1..=60u64 {
        log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
        log.stamp(1, i, format!("s{i}").as_bytes()).unwrap();
    }
    let h = log.head();
    assert!(h.first_kept > 40, "{h:?}");
    let got = stamped(&log);
    assert_eq!(
        got.keys().copied().collect::<Vec<_>>(),
        (h.first_kept..=60).collect::<Vec<_>>()
    );
    let file = disk
        .file(std::path::Path::new("/h/logs/k6b/g0000000001/stamps"))
        .unwrap();
    assert!(
        file.len() < 60 * 30,
        "compacted: {} bytes for {} live stamps",
        file.len(),
        got.len()
    );
    assert!(
        log.stamps_after(1, 0, 1000, u64::MAX)
            .unwrap()
            .iter()
            .all(|s| s.position >= h.first_kept)
    );
}

#[test]
fn the_stamps_format_is_read_before_any_checksum_and_damage_is_refused() {
    let disk = SimDisk::new();
    {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        log.append_batch(&[b"e1".to_vec()]).unwrap();
        log.stamp(1, 1, b"s").unwrap();
    }
    let path = std::path::Path::new("/h/logs/k6b/g0000000001/stamps");
    let good = disk.file(path).unwrap();
    let mut later = good.clone();
    later[4] = 2;
    disk.plant(path, &later);
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    assert!(matches!(
        home.log("k", KIND, LogOptions::default()),
        Err(DiskError::UnsupportedFormat { found: 2, .. })
    ));
    let mut damaged = good.clone();
    damaged[0] ^= 0xff;
    disk.plant(path, &damaged);
    assert!(
        matches!(
            home.log("k", KIND, LogOptions::default()),
            Err(DiskError::Corrupt { .. })
        ),
        "a damaged header with stamps after it is refused"
    );
}

// The plugin and a watcher

#[derive(Default)]
struct Seen(Vec<Delivery>);

struct Sink(Arc<Mutex<Seen>>);

fn on_deliver(m: In<Deliver>, cfg: Config<Arc<Mutex<Seen>>>) -> Reply<u32> {
    let d = m.into_inner().delivery;
    let n = match &d {
        Delivery::Entries { entries, .. } => entries.len() as u32,
        _ => 1,
    };
    cfg.lock().unwrap().0.push(d);
    Reply(n)
}

impl Plugin for Sink {
    type Face = To<Deliver>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Deliver>, SetupError> {
        let deliver = s.message::<Deliver>(key);
        s.actor(on_deliver, (deliver, self.0));
        Ok(deliver)
    }
}

fn ask_stamp(rt: &Runtime, log: &LogFace, position: u64, bytes: &str) -> Result<u64, LogFailure> {
    let st = Stamp {
        key: "k".into(),
        generation: 1,
        position,
        bytes: bytes.as_bytes().to_vec(),
    };
    let to = log.stamp;
    rt.block_on(async move { to.ask(st).await }).unwrap().unwrap()
}

fn append(rt: &Runtime, log: &LogFace, texts: &[&str]) {
    let a = Append {
        key: "k".into(),
        expect_next: None,
        entries: texts.iter().map(|t| t.as_bytes().to_vec()).collect(),
    };
    let to = log.append;
    rt.block_on(async move { to.ask(a).await }).unwrap().unwrap().unwrap();
}

/// A stamp on an entry already delivered reaches the watcher as `Stamped`; a stamp on an entry
/// not yet delivered arrives folded into it; a range from the tail cache and from disk agree.
#[test]
fn watchers_see_stamps_on_taken_entries_and_folded_on_new_ones() {
    let rt = Runtime::stepped(151);
    let home = Home::open_on(Arc::new(SimDisk::new()), "/h", "test").unwrap();
    let (_, log) = rt
        .add(
            LogPlugin {
                home,
                kind: KIND,
                options: LogOptions {
                    watch_retry: Duration::from_millis(20),
                    ..LogOptions::default()
                },
                cache: TailCache::default(),
            },
            "log",
        )
        .unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt.add(Sink(seen.clone()), "sink").unwrap();
    rt.add(
        LogWatcher {
            log,
            key: "k".into(),
            sink,
            start: LogCursor::default(),
            page: 16,
            page_bytes: 4 << 20,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    append(&rt, &log, &["e1", "e2"]);
    rt.advance_by(Duration::from_millis(200), 1_000_000);
    assert_eq!(ask_stamp(&rt, &log, 2, "metrics").unwrap(), 1);
    rt.advance_by(Duration::from_millis(200), 1_000_000);
    append(&rt, &log, &["e3"]);
    // Usually stamped before the watcher reads it, and then folded in.
    assert_eq!(ask_stamp(&rt, &log, 3, "folded").unwrap(), 2);
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    let seen = seen.lock().unwrap();
    let stamped: Vec<(u64, String)> = seen
        .0
        .iter()
        .filter_map(|d| match d {
            Delivery::Stamped { stamps, .. } => Some(
                stamps
                    .iter()
                    .map(|s| (s.position, String::from_utf8(s.bytes.clone()).unwrap()))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect();
    // LogEntry 2's stamp came after it was taken: told as `Stamped`. LogEntry 3's came before: folded
    // in, and possibly told again as `Stamped`, the same value (latest wins).
    assert_eq!(stamped.first(), Some(&(2, "metrics".to_string())), "{:?}", seen.0);
    assert!(
        stamped.iter().skip(1).all(|s| *s == (3, "folded".to_string())),
        "{stamped:?}"
    );
    let folded: Vec<(u64, Option<Vec<u8>>)> = seen
        .0
        .iter()
        .filter_map(|d| match d {
            Delivery::Entries { entries, .. } => Some(
                entries
                    .iter()
                    .map(|e| (e.position, e.stamp.clone()))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect();
    // If the watcher was quicker, entry 3 came without its stamp and the stamp must have followed.
    if folded == [(1, None), (2, None), (3, None)] {
        assert_eq!(stamped.last(), Some(&(3, "folded".to_string())), "{:?}", seen.0);
    } else {
        assert_eq!(folded, [(1, None), (2, None), (3, Some(b"folded".to_vec()))]);
    }
    drop(seen);
    let r = ReadRange {
        key: "k".into(),
        generation: None,
        from: 1,
        to: 3,
        limit: 3,
        bytes: u64::MAX,
        order: funga_trametes::log::Order::Forward,
        stamps_after: Some(0),
    };
    let to = log.range;
    let page = rt.block_on(async move { to.ask(r).await }).unwrap().unwrap().unwrap();
    assert_eq!(
        page.entries.iter().map(|e| e.stamp.clone()).collect::<Vec<_>>(),
        [None, Some(b"metrics".to_vec()), Some(b"folded".to_vec())]
    );
    assert_eq!(page.stamps.iter().map(|s| s.seq).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(page.head.stamps, 2);
    assert!(
        matches!(ask_stamp(&rt, &log, 9, "x"), Err(LogFailure::NotStampable { .. })),
        "an entry not written"
    );
}

// Sync

/// A put answered `Stored` survives the process; a machine crash keeps it only once a later
/// `Sync` has answered.
#[test]
fn an_answered_sync_survives_a_machine_crash() {
    let disk = SimDisk::new();
    let j = Records::open(
        Home::open_on(Arc::new(disk.clone()), "/s", "test").unwrap(),
        funga_trametes::Quota::default(),
    )
    .unwrap();
    assert_eq!(j.put("a", b"1".to_vec()), PutOutcome::Stored);
    j.commit().unwrap();
    assert_eq!(j.put("a", b"2".to_vec()), PutOutcome::Stored);
    let before_sync = disk.after(Crash::Machine);
    j.sync().unwrap();
    let after_sync = disk.after(Crash::Machine);
    std::mem::forget(j);
    let read = |d: SimDisk| {
        Records::open(
            Home::open_on(Arc::new(d), "/s", "test").unwrap(),
            funga_trametes::Quota::default(),
        )
        .unwrap()
        .get("a")
        .unwrap()
    };
    assert_eq!(read(before_sync), Some(b"1".to_vec()), "stored, not yet durable");
    assert_eq!(read(after_sync), Some(b"2".to_vec()), "durable once Sync answered");
}

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Rec@1", key = String)]
struct Rec(u64);

#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "test/SetRec@1", reply = ())]
struct SetRec(String, u64);

#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "test/RestoreRec@1", reply = ())]
struct RestoreRec(Vec<(String, Rec)>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "test/Recs@1")]
struct Recs;

fn on_set(m: In<SetRec>, _: &Recs, fam: FamilySlot<Rec>) -> Result<(), funga_stroma::CallError> {
    let SetRec(k, v) = m.into_inner();
    fam.put(k, Rec(v))
}

fn on_restore(m: In<RestoreRec>, _: &Recs, fam: FamilySlot<Rec>) -> Result<Reply<()>, funga_stroma::CallError> {
    for (k, r) in m.into_inner().0 {
        fam.put(k, r)?;
    }
    Ok(Reply(()))
}

struct Persisted {
    disk: SimDisk,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct PersistedFace {
    set: To<SetRec>,
    health: funga_stroma::Read<PersistHealth>,
}

impl Plugin for Persisted {
    type Face = PersistedFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<PersistedFace, SetupError> {
        let store = s.add(funga_trametes::DiskStore::new("/s").with_disk(self.disk), "store")?;
        let fam = s.family_slot::<Rec>(key.clone());
        let st = s.state_with(key.clone(), Recs);
        let set = s.message::<SetRec>(key.clone());
        let restore = s.message::<RestoreRec>(key);
        s.group(st).on_with(set, on_set, fam).on_with(restore, on_restore, fam);
        let persist = s.add(
            PersistFamilyPlugin::new(fam.read_only(), "recs/", store.store.api, restore, |p| {
                RestoreRec(p.members)
            })
            .with_sync(store.store.sync),
            "persist",
        )?;
        Ok(PersistedFace {
            set,
            health: persist.health,
        })
    }
}

/// `last_synced_seq` moves only on a `Sync` answer: while the journal's sync fails, it stays
/// put and the health says why.
#[test]
fn last_synced_seq_moves_only_on_a_sync_answer() {
    let disk = SimDisk::new();
    let rt = Runtime::stepped(157);
    let (_, f) = rt.add(Persisted { disk: disk.clone() }, "p").unwrap();
    rt.advance_by(Duration::from_millis(100), 1_000_000);
    let set = f.set;
    rt.block_on(async move { set.ask(SetRec("a".into(), 1)).await })
        .unwrap()
        .unwrap();
    rt.advance_by(Duration::from_millis(300), 1_000_000);
    let h = f.health.get().unwrap().unwrap_or_default();
    assert!(h.last_synced_seq > 0 && !h.dirty && h.last_error.is_none(), "{h:?}");
    let synced = h.last_synced_seq;
    // The next round's put lands; its Sync (the journal's fsync) fails.
    disk.fail_at(disk.ops() + 2);
    rt.block_on(async move { set.ask(SetRec("a".into(), 2)).await })
        .unwrap()
        .unwrap();
    rt.advance_by(Duration::from_millis(300), 1_000_000);
    let h = f.health.get().unwrap().unwrap_or_default();
    assert_eq!(h.last_synced_seq, synced, "not advanced without a Sync answer: {h:?}");
    assert!(
        h.dirty && h.last_error.as_deref().is_some_and(|e| e.contains("sync")),
        "{h:?}"
    );
}

fn opts20() -> LogOptions {
    LogOptions {
        segment_bytes: 40,
        retention: Retention {
            max_entries: Some(20),
            max_bytes: None,
        },
        watch_retry: Duration::from_millis(20),
        ..LogOptions::default()
    }
}

/// A compaction that drops the stamp with the highest seq keeps
/// the seq, across a reopen, so no seq a reader passed is handed out again.
#[test]
fn a_compaction_keeps_the_high_water_stamp_seq() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("k", KIND, opts20()).unwrap();
    for i in 1..=20u64 {
        log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
    }
    for p in 1..=20u64 {
        assert_eq!(log.stamp(1, p, format!("s{p}").as_bytes()).unwrap(), p);
    }
    let batch: Vec<Vec<u8>> = (21..=40u64).map(|i| format!("e{i}").into_bytes()).collect();
    log.append_batch(&batch).unwrap();
    assert_eq!(
        (log.head().first_kept, log.head().stamps),
        (21, 20),
        "every stamped entry trimmed"
    );
    drop(log);
    let mut log = home.log("k", KIND, opts20()).unwrap();
    assert_eq!(
        log.head().stamps,
        20,
        "the high-water seq survives the compaction and a reopen"
    );
    let seq = log.stamp(1, 25, b"late").unwrap();
    assert_eq!(seq, 21);
    assert_eq!(
        log.stamps_after(1, 20, 100, u64::MAX)
            .unwrap()
            .iter()
            .map(|s| (s.seq, s.position))
            .collect::<Vec<_>>(),
        [(21, 25)]
    );
    assert_eq!(
        stamped(&log),
        BTreeMap::from([(25, "late".to_string())]),
        "the marker is no entry's stamp"
    );
}

/// After a restart that followed a
/// compaction, a watcher resuming at a persisted cursor still sees a new stamp.
#[test]
fn a_restart_after_a_compaction_still_shows_a_new_stamp_to_a_watcher() {
    let disk = SimDisk::new();
    {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let rt = Runtime::stepped(203);
        let (_, log) = rt
            .add(
                LogPlugin {
                    home,
                    kind: KIND,
                    options: opts20(),
                    cache: TailCache::default(),
                },
                "log",
            )
            .unwrap();
        for i in 1..=20u64 {
            append(&rt, &log, &[&format!("e{i}")]);
        }
        for p in 1..=20u64 {
            assert_eq!(ask_stamp(&rt, &log, p, &format!("s{p}")).unwrap(), p);
        }
        let texts: Vec<String> = (21..=40u64).map(|i| format!("e{i}")).collect();
        append(&rt, &log, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    }
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let rt = Runtime::stepped(204);
    let (_, log) = rt
        .add(
            LogPlugin {
                home,
                kind: KIND,
                options: opts20(),
                cache: TailCache::default(),
            },
            "log",
        )
        .unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt.add(Sink(seen.clone()), "sink").unwrap();
    let start = LogCursor {
        generation: 1,
        position: 40,
        stamps: 20,
    };
    rt.add(
        LogWatcher {
            log,
            key: "k".into(),
            sink,
            start,
            page: 64,
            page_bytes: 4 << 20,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    rt.advance_by(Duration::from_millis(300), 100_000);
    assert_eq!(ask_stamp(&rt, &log, 25, "late").unwrap(), 21);
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let got: Vec<(u64, String)> = seen
        .lock()
        .unwrap()
        .0
        .iter()
        .filter_map(|d| match d {
            Delivery::Stamped { stamps, .. } => Some(
                stamps
                    .iter()
                    .map(|s| (s.position, String::from_utf8(s.bytes.clone()).unwrap()))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(got, [(25, "late".to_string())]);
}

/// A stamp record failing its checksum with valid records
/// after it is damage, refused; never cut, which would drop acknowledged stamps.
#[test]
fn a_bad_stamp_record_with_valid_ones_after_it_is_refused() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    {
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        log.append_batch(&[b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()])
            .unwrap();
        for p in 1..=3u64 {
            log.stamp(1, p, format!("s{p}").as_bytes()).unwrap();
        }
    }
    let path = std::path::Path::new("/h/logs/k6b/g0000000001/stamps");
    let good = disk.file(path).unwrap();
    // Record 2's payload: header 6, record 1 is 9 + 16 + 2 bytes.
    let mut damaged = good.clone();
    damaged[6 + 27 + MARK + 20] ^= 0xff;
    disk.plant(path, &damaged);
    let Err(e) = home.log("k", KIND, LogOptions::default()) else {
        panic!("acknowledged stamps were cut")
    };
    assert!(
        matches!(e, DiskError::Corrupt { .. }) && e.to_string().contains("in what was synced"),
        "{e}"
    );
    assert_eq!(disk.file(path).unwrap(), damaged, "left as it is");
    // The last record before it was synced, with a page that was not written: cut.
    let mut torn = good[..good.len() - MARK].to_vec();
    let n = torn.len();
    torn[n - 10] ^= 0xff;
    disk.plant(path, &torn);
    let log = home.log("k", KIND, LogOptions::default()).unwrap();
    assert_eq!(
        stamped(&log),
        BTreeMap::from([(1, "s1".to_string()), (2, "s2".to_string())])
    );
}

/// A frame failing its checksum in a batch
/// that was synced is damage, refused, not cut as a torn tail. Its twin, in a last batch that was not, is cut.
#[test]
fn a_bad_frame_with_valid_frames_after_it_in_the_active_segment_is_refused() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    {
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        for t in ["first", "second", "third"] {
            log.append_batch(&[t.as_bytes().to_vec()]).unwrap();
        }
    }
    let path = std::path::Path::new("/h/logs/k6b/g0000000001/00000000000000000001.seg");
    let good = disk.file(path).unwrap();
    let at = good.windows(5).position(|w| w == b"first").unwrap();
    let mut damaged = good.clone();
    damaged[at] ^= 1;
    disk.plant(path, &damaged);
    let Err(e) = home.log("k", KIND, LogOptions::default()) else {
        panic!("acknowledged entries were cut")
    };
    assert!(
        matches!(e, DiskError::Corrupt { .. }) && e.to_string().contains("in what was synced"),
        "{e}"
    );
    let mut torn = good[..good.len() - MARK].to_vec();
    let at = good.windows(5).position(|w| w == b"third").unwrap();
    torn[at] ^= 1;
    disk.plant(path, &torn);
    let log = home.log("k", KIND, LogOptions::default()).unwrap();
    assert!(log.recovered().is_some());
    assert_eq!(log.head().last, 2, "the bad last frame is a torn tail, cut");
}

/// A stamp names the generation its entry was appended in; racing a roll, it is
/// refused, and the new generation's entry at the same position is not touched.
#[test]
fn a_stamp_racing_a_roll_is_refused_not_put_on_the_new_generation() {
    let rt = Runtime::stepped(211);
    let home = Home::open_on(Arc::new(SimDisk::new()), "/h", "test").unwrap();
    let (_, log) = rt
        .add(
            LogPlugin {
                home,
                kind: KIND,
                options: LogOptions::default(),
                cache: TailCache::default(),
            },
            "log",
        )
        .unwrap();
    append(&rt, &log, &["a1", "a2", "a3"]);
    let ng = log.new_generation;
    rt.block_on(async move { ng.ask(funga_trametes::log::NewGeneration { key: "k".into() }).await })
        .unwrap()
        .unwrap()
        .unwrap();
    append(&rt, &log, &["b1", "b2", "b3"]);
    // The stamp meant for generation 1's third entry.
    let refused = ask_stamp(&rt, &log, 3, "metrics");
    let Err(LogFailure::NotStampable { head }) = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(head.generation, 2);
    let r = ReadRange {
        key: "k".into(),
        generation: None,
        from: 3,
        to: 3,
        limit: 1,
        bytes: u64::MAX,
        order: funga_trametes::log::Order::Forward,
        stamps_after: None,
    };
    let to = log.range;
    let page = rt.block_on(async move { to.ask(r).await }).unwrap().unwrap().unwrap();
    assert_eq!(page.entries[0].stamp, None, "generation 2's entry 3 untouched");
}

/// The high-water record is no entry's stamp, also when an old generation's stamps are
/// read (its file loaded with no `first_kept`).
#[test]
fn the_high_water_record_is_never_served_from_an_old_generation() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("k", KIND, opts20()).unwrap();
    for i in 1..=20u64 {
        log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
        log.stamp(1, i, format!("s{i}").as_bytes()).unwrap();
    }
    let batch: Vec<Vec<u8>> = (21..=40u64).map(|i| format!("e{i}").into_bytes()).collect();
    log.append_batch(&batch).unwrap();
    log.stamp(1, 30, b"kept").unwrap();
    log.new_generation().unwrap();
    let old = log.stamps_after(1, 0, 100, u64::MAX).unwrap();
    assert_eq!(
        old.iter().map(|s| (s.seq, s.position)).collect::<Vec<_>>(),
        [(21, 30)],
        "{old:?}"
    );
}

/// A last batch whose pages were written out of order (an
/// earlier frame torn, later frames of the same batch whole) is a torn tail, cut whole, with
/// every earlier acknowledged entry kept. A bad frame in an earlier multi-frame batch, with
/// another batch after it, is damage, refused.
#[test]
fn a_torn_last_batch_is_cut_and_a_bad_earlier_batch_is_refused() {
    let path = std::path::Path::new("/h/logs/k6b/g0000000001/00000000000000000001.seg");
    let write = || {
        let disk = SimDisk::new();
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        log.append_batch(&[b"alpha1".to_vec(), b"alpha2".to_vec(), b"alpha3".to_vec()])
            .unwrap();
        log.append_batch(&[b"bravo".to_vec()]).unwrap();
        log.append_batch(&[b"last-1".to_vec(), b"last-2".to_vec(), b"last-3".to_vec()])
            .unwrap();
        disk
    };
    // Out of order: the last batch's first frame lost a page, its later frames are whole.
    let disk = write();
    let mut bytes = disk.file(path).unwrap();
    bytes.truncate(bytes.len() - MARK);
    let at = bytes.windows(6).position(|w| w == b"last-1").unwrap();
    bytes[at] ^= 0xff;
    disk.plant(path, &bytes);
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let log = home.log("k", KIND, LogOptions::default()).unwrap();
    assert!(log.recovered().is_some(), "the torn last batch is reported");
    let kept: Vec<Vec<u8>> = log
        .range(1, 1, 99, 99, u64::MAX, Order::Forward)
        .unwrap()
        .into_iter()
        .map(|e| e.bytes)
        .collect();
    assert_eq!(
        kept,
        [
            b"alpha1".to_vec(),
            b"alpha2".to_vec(),
            b"alpha3".to_vec(),
            b"bravo".to_vec()
        ],
        "the whole last batch cut, the rest kept"
    );
    // A bad frame inside the first batch, with batches after it: damage.
    let disk = write();
    let mut bytes = disk.file(path).unwrap();
    let at = bytes.windows(6).position(|w| w == b"alpha1").unwrap();
    bytes[at] ^= 0xff;
    disk.plant(path, &bytes);
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let Err(e) = home.log("k", KIND, LogOptions::default()) else {
        panic!("an acknowledged batch was cut")
    };
    assert!(
        matches!(e, DiskError::Corrupt { .. }) && e.to_string().contains("in what was synced"),
        "{e}"
    );
    assert_eq!(disk.file(path).unwrap(), bytes, "left as it is");
}
