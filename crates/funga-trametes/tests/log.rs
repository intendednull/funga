//! One log on disk: torn tails, a crash at every write point, ranges that read
//! only their segments, a home of 10,000 logs opened by touching one, retention told to readers,
//! a real v1 segment upgraded, the home lock, and the version read before the checksum.

mod common;

use common::{Counting, Crash, SimDisk, hex, temp_dir, unhex};
use funga_trametes::log::{ENTRY_OVERHEAD, Log, LogEntry, LogKind, LogOptions, MAX_BATCH_BYTES, Order, Retention};
use funga_trametes::{Disk, DiskError, Home};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn refuse(found: u32, _: &[u8]) -> Result<Vec<u8>, String> {
    Err(format!("no upgrade from version {found}"))
}

/// The bytes of the mark that follows each batch once it was synced.
const MARK: usize = 17;

const NOTE_V1: LogKind = LogKind {
    name: "test/Note",
    version: 1,
    upgrade: refuse,
};

/// Version 2 of the note: `v2:` in front of the text. Version 1 was the bare text.
fn note_from_v1(found: u32, bytes: &[u8]) -> Result<Vec<u8>, String> {
    match found {
        1 => Ok([b"v2:".as_slice(), bytes].concat()),
        v => Err(format!("no upgrade from version {v}")),
    }
}

const NOTE_V2: LogKind = LogKind {
    name: "test/Note",
    version: 2,
    upgrade: note_from_v1,
};

fn small(segment_bytes: u64) -> LogOptions {
    LogOptions {
        segment_bytes,
        ..LogOptions::default()
    }
}

fn texts(entries: &[LogEntry]) -> Vec<String> {
    entries
        .iter()
        .map(|e| String::from_utf8(e.bytes.clone()).unwrap())
        .collect()
}

fn all(log: &Log) -> Vec<LogEntry> {
    let h = log.head();
    log.range(h.generation, h.first_kept, h.last, usize::MAX, u64::MAX, Order::Forward)
        .unwrap()
}

fn batch(texts: &[&str]) -> Vec<Vec<u8>> {
    texts.iter().map(|t| t.as_bytes().to_vec()).collect()
}

fn log_dir(home: &Path, key: &str) -> PathBuf {
    home.join("logs").join(format!("k{}", hex(key.as_bytes())))
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut s: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "seg"))
        .collect();
    s.sort();
    s
}

#[test]
fn appends_are_numbered_from_one_and_read_back_forward_and_backward() {
    let dir = temp_dir("basic");
    let home = Home::open(&dir, "test").unwrap();
    let mut log = home.log("a", NOTE_V1, small(64)).unwrap();
    assert_eq!(log.head().last, 0, "a new log holds nothing");
    assert!(!log_dir(&dir, "a").exists(), "opening a log creates nothing");
    assert_eq!(log.append_batch(&batch(&["one", "two"])).unwrap(), 1..=2);
    assert_eq!(log.append_batch(&batch(&["three"])).unwrap(), 3..=3);
    for i in 4..=20 {
        log.append_batch(&[format!("n{i}").into_bytes()]).unwrap();
    }
    assert!(
        segments(&log_dir(&dir, "a").join("g0000000001")).len() > 3,
        "small segments roll"
    );
    let h = log.head();
    assert_eq!((h.generation, h.first_kept, h.last), (1, 1, 20));
    assert_eq!(
        texts(&log.range(1, 2, 4, 10, u64::MAX, Order::Forward).unwrap()),
        ["two", "three", "n4"]
    );
    assert_eq!(
        texts(&log.range(1, 1, 20, 3, u64::MAX, Order::Backward).unwrap()),
        ["n20", "n19", "n18"]
    );
    assert_eq!(
        texts(&log.range(1, 18, 99, 10, u64::MAX, Order::Forward).unwrap()),
        ["n18", "n19", "n20"],
        "past the head is not there"
    );
    assert_eq!(log.append_batch(&[]), Err(DiskError::EmptyBatch));
    assert!(matches!(
        log.append_batch(&[vec![0; MAX_BATCH_BYTES as usize]]),
        Err(DiskError::BatchTooLarge { .. })
    ));
    drop(log);
    // Reopened: the same entries, and appends continue the numbering.
    let mut log = home.log("a", NOTE_V1, small(64)).unwrap();
    assert_eq!(log.recovered(), None);
    assert_eq!(all(&log).len(), 20);
    assert_eq!(log.append_batch(&batch(&["after"])).unwrap(), 21..=21);
    // Indexes deleted or damaged are rebuilt from their segments.
    for idx in std::fs::read_dir(log_dir(&dir, "a").join("g0000000001"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "idx"))
    {
        std::fs::write(&idx, b"junk").unwrap();
    }
    assert_eq!(
        texts(&log.range(1, 1, 3, 10, u64::MAX, Order::Forward).unwrap()),
        ["one", "two", "three"]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_torn_tail_is_truncated_and_reported() {
    let dir = temp_dir("torn");
    let home = Home::open(&dir, "test").unwrap();
    let mut log = home.log("t", NOTE_V1, LogOptions::default()).unwrap();
    log.append_batch(&batch(&["a", "b"])).unwrap();
    log.append_batch(&batch(&["c"])).unwrap();
    drop(log);
    let seg = segments(&log_dir(&dir, "t").join("g0000000001")).pop().unwrap();
    let good = std::fs::read(&seg).unwrap();

    // Three kinds of torn tail: a frame cut short, a frame failing its checksum, and a batch
    // whose last frame never arrived (its first frame is complete).
    let mut cut = good.clone();
    cut.extend_from_slice(&[5, 0, 0, 0, 1, 9, 9]);
    let mut bad_crc = good.clone();
    bad_crc.extend_from_slice(&[1, 0, 0, 0, 1, 0, 0, 0, 0, b'x']);
    let open_batch;
    {
        // A real two-entry batch from another log, with its last frame dropped.
        let other = temp_dir("torn-src");
        let h2 = Home::open(&other, "test").unwrap();
        let mut l2 = h2.log("t", NOTE_V1, LogOptions::default()).unwrap();
        l2.append_batch(&batch(&["a", "b"])).unwrap();
        l2.append_batch(&batch(&["c"])).unwrap();
        l2.append_batch(&batch(&["d", "e"])).unwrap();
        let full = std::fs::read(segments(&log_dir(&other, "t").join("g0000000001")).pop().unwrap()).unwrap();
        open_batch = full[..full.len() - 10 - MARK].to_vec();
        assert_eq!(&open_batch[..good.len()], &good[..], "same bytes up to the torn batch");
        let _ = std::fs::remove_dir_all(&other);
    }
    for (what, bytes) in [("cut", cut), ("checksum", bad_crc), ("open batch", open_batch)] {
        std::fs::write(&seg, &bytes).unwrap();
        let log = home.log("t", NOTE_V1, LogOptions::default()).unwrap();
        let t = log
            .recovered()
            .unwrap_or_else(|| panic!("{what}: the truncation is reported"));
        assert_eq!(
            (t.kept_bytes, t.dropped_bytes),
            (good.len() as u64, (bytes.len() - good.len()) as u64),
            "{what}: {t:?}"
        );
        assert_eq!(texts(&all(&log)), ["a", "b", "c"], "{what}");
        assert_eq!(
            std::fs::read(&seg).unwrap(),
            good,
            "{what}: the file is cut back to the last whole batch"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn damage_longer_than_a_batch_is_refused_not_truncated() {
    let dir = temp_dir("damage");
    let home = Home::open(&dir, "test").unwrap();
    let mut log = home
        .log(
            "d",
            NOTE_V1,
            LogOptions {
                segment_bytes: 64 << 20,
                ..LogOptions::default()
            },
        )
        .unwrap();
    log.append_batch(&batch(&["first"])).unwrap();
    let big = vec![b'x'; (MAX_BATCH_BYTES / 2) as usize];
    log.append_batch(std::slice::from_ref(&big)).unwrap();
    log.append_batch(&[big]).unwrap();
    drop(log);
    let seg = segments(&log_dir(&dir, "d").join("g0000000001")).pop().unwrap();
    let mut bytes = std::fs::read(&seg).unwrap();
    // Flip a byte in the first entry: everything after it is more than one batch.
    let at = bytes.windows(5).position(|w| w == b"first").unwrap();
    bytes[at] ^= 1;
    std::fs::write(&seg, &bytes).unwrap();
    let Err(e) = home.log("d", NOTE_V1, LogOptions::default()) else {
        panic!("damaged acknowledged entries were cut off")
    };
    assert!(matches!(e, DiskError::Corrupt { .. }), "{e}");
    assert!(e.to_string().contains("in what was synced"), "{e}");
    assert_eq!(std::fs::read(&seg).unwrap(), bytes, "left as it is");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a mark that says it was synced, a stretch that can't be read is damage if it is longer than any batch.
#[test]
fn a_stretch_longer_than_a_batch_is_no_batch_that_was_cut_short() {
    let disk = SimDisk::new();
    let open = |disk: &SimDisk| {
        Home::open_on(Arc::new(disk.clone()), "/h", "test").and_then(|h| h.log("k", NOTE_V1, LogOptions::default()))
    };
    open(&disk).unwrap().append_batch(&batch(&["first"])).unwrap();
    let path = log_dir(Path::new("/h"), "k").join("g0000000001/00000000000000000001.seg");
    let whole = disk.file(&path).unwrap();
    for (zeros, refused) in [(MAX_BATCH_BYTES, false), (MAX_BATCH_BYTES + 1, true)] {
        let mut bytes = whole.clone();
        bytes.resize(whole.len() + zeros as usize, 0xff);
        disk.plant(&path, &bytes);
        assert_eq!(open(&disk).is_err(), refused, "{zeros} bytes");
    }
}

/// What a workload saw acknowledged before the crash, and the batch it was writing.
#[derive(Default, Debug)]
struct Acked {
    /// Per generation, the acknowledged entries.
    gens: Vec<Vec<String>>,
    in_flight: Option<Vec<String>>,
    /// `new_generation` was called and had not returned.
    generation_in_flight: bool,
    /// The current generation's first kept position after the last acknowledged batch.
    first_kept: u64,
}

fn workload(disk: &SimDisk, retention: Retention) -> Acked {
    let mut acked = Acked {
        gens: vec![Vec::new()],
        ..Acked::default()
    };
    let Ok(home) = Home::open_on(Arc::new(disk.clone()), "/home", "test") else {
        return acked;
    };
    let Ok(mut log) = home.log(
        "w",
        NOTE_V1,
        LogOptions {
            segment_bytes: 80,
            retention,
            ..LogOptions::default()
        },
    ) else {
        return acked;
    };
    for i in 0..14 {
        if i == 9 {
            acked.generation_in_flight = true;
            if log.new_generation().is_err() {
                return acked;
            }
            acked.generation_in_flight = false;
            acked.gens.push(Vec::new());
            acked.first_kept = 1;
        }
        let b: Vec<String> = (0..1 + i % 3).map(|j| format!("e{i}.{j}")).collect();
        acked.in_flight = Some(b.clone());
        match log.append_batch(&b.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>()) {
            Ok(r) => {
                let g = acked.gens.last_mut().unwrap();
                assert_eq!(*r.start(), g.len() as u64 + 1, "numbered in order");
                g.extend(b);
                acked.in_flight = None;
                // After the crash nobody is left to be told anything.
                if !disk.crashed() {
                    acked.first_kept = log.head().first_kept;
                }
            }
            Err(_) => return acked,
        }
    }
    acked
}

/// After a crash: every acknowledged batch is there, in order, and the batch in flight is there
/// whole or not at all. Then the recovered log takes a new batch and keeps it across a reopen.
fn check_after(disk: SimDisk, acked: &Acked, retention: Retention, what: &str) {
    let opts = LogOptions {
        segment_bytes: 80,
        retention,
        ..LogOptions::default()
    };
    let home = Home::open_on(Arc::new(disk.clone()), "/home", "test").unwrap_or_else(|e| panic!("{what}: home: {e}"));
    let mut log = home
        .log("w", NOTE_V1, opts)
        .unwrap_or_else(|e| panic!("{what}: open: {e}"));
    let h = log.head();
    verify(&log, acked, retention, h.last, what);
    // What open served is durable: a machine crash right after the open, before any write, finds
    // the same entries (a reader may already have passed them on).
    if h.last > 0 {
        let seen = Home::open_on(Arc::new(disk.after(Crash::Machine)), "/home", "test")
            .and_then(|home| home.log("w", NOTE_V1, opts));
        let seen = seen.unwrap_or_else(|e| panic!("{what}, then a machine crash after the open: {e}"));
        let sh = seen.head();
        assert_eq!(
            (sh.generation, sh.last),
            (h.generation, h.last),
            "{what}: a machine crash after the open lost what it served"
        );
    }
    // The recovered log keeps working, and what it acknowledges now is durable whatever the last
    // life left unsynced: a machine crash right after keeps it, and everything acknowledged before.
    let r = log
        .append_batch(&batch(&["later"]))
        .unwrap_or_else(|e| panic!("{what}: append after recovery: {e}"));
    drop(log);
    for (after, label) in [
        (disk.clone(), "a clean reopen"),
        (disk.after(Crash::Machine), "a machine crash after the append"),
    ] {
        let what = format!("{what}, then {label}");
        let home = Home::open_on(Arc::new(after), "/home", "test").unwrap_or_else(|e| panic!("{what}: home: {e}"));
        let log = home
            .log("w", NOTE_V1, opts)
            .unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
        assert_eq!(log.recovered(), None, "{what}");
        assert_eq!(log.head().generation, h.generation, "{what}");
        verify(&log, acked, retention, *r.start() - 1, &what);
        let last = log
            .range(h.generation, *r.start(), *r.start(), 1, u64::MAX, Order::Forward)
            .unwrap();
        assert_eq!(texts(&last), ["later"], "{what}");
    }
}

/// Every acknowledged entry at its position up to `upto` in the current generation, the batch in
/// flight whole or absent, and `first_kept` never back.
fn verify(log: &Log, acked: &Acked, retention: Retention, upto: u64, what: &str) {
    let h = log.head();
    let n = acked.gens.len() as u32;
    let current_ok = h.generation == n || (acked.generation_in_flight && h.generation == n + 1);
    assert!(
        current_ok,
        "{what}: generation {} after acknowledging {n}",
        h.generation
    );
    // What retention removed stays removed: a reader told `Trimmed` never finds it back.
    if h.generation == n {
        assert!(
            h.first_kept >= acked.first_kept,
            "{what}: first kept {} after {} was acknowledged",
            h.first_kept,
            acked.first_kept
        );
    }
    for (g, want) in acked.gens.iter().enumerate() {
        let g = g as u32 + 1;
        if want.is_empty() && g != h.generation {
            continue;
        }
        let to = if g == h.generation { upto } else { u64::MAX };
        let entries = match log.range(g, 1, to, usize::MAX, u64::MAX, Order::Forward) {
            Ok(e) => e,
            Err(DiskError::Trimmed { first_kept }) => {
                assert!(retention != Retention::default(), "{what}: trimmed without retention");
                log.range(g, first_kept, to, usize::MAX, u64::MAX, Order::Forward)
                    .unwrap()
            }
            Err(e) => panic!("{what}: range of generation {g}: {e}"),
        };
        let mut with_flight = want.clone();
        if let (true, Some(b)) = (g == h.generation && acked.gens.len() as u32 == g, &acked.in_flight) {
            with_flight.extend(b.iter().cloned());
        }
        // Each entry is the one acknowledged at its position, and the log ends at the last
        // acknowledged batch or after the whole batch in flight.
        for e in &entries {
            let want_text = with_flight.get(e.position as usize - 1);
            assert_eq!(
                want_text.map(String::as_bytes),
                Some(e.bytes.as_slice()),
                "{what}: generation {g} position {}",
                e.position
            );
        }
        let last = entries.last().map_or(0, |e| e.position as usize);
        assert!(
            last == want.len() || last == with_flight.len(),
            "{what}: generation {g} ends at {last}; acknowledged {}, in flight {:?}",
            want.len(),
            acked.in_flight
        );
        if retention == Retention::default() {
            assert_eq!(entries.first().map_or(1, |e| e.position), 1, "{what}");
        }
    }
}

fn crash_everywhere(retention: Retention) -> u64 {
    let mut point = 1;
    loop {
        let disk = SimDisk::new();
        disk.crash_at(point);
        let acked = workload(&disk, retention);
        if !disk.crashed() {
            return point - 1;
        }
        for crash in [
            Crash::Machine,
            Crash::Process,
            Crash::Torn(1),
            Crash::Torn(9),
            Crash::Torn(30),
        ] {
            check_after(
                disk.after(crash),
                &acked,
                retention,
                &format!("crash at op {point} ({crash:?})"),
            );
        }
        point += 1;
    }
}

#[test]
fn a_crash_at_every_write_point_loses_no_acknowledged_batch() {
    let points = crash_everywhere(Retention::default());
    assert!(points > 60, "the workload reached only {points} points");
}

#[test]
fn a_crash_at_every_point_with_retention_loses_no_kept_acknowledged_batch() {
    let points = crash_everywhere(Retention {
        max_entries: Some(6),
        max_bytes: None,
    });
    assert!(points > 60, "the workload reached only {points} points");
}

#[test]
fn an_acknowledged_batch_took_one_sync() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/home", "test").unwrap();
    let mut log = home.log("s", NOTE_V1, LogOptions::default()).unwrap();
    log.append_batch(&batch(&["first"])).unwrap();
    let before = disk.syncs();
    log.append_batch(&batch(&["a", "b", "c", "d"])).unwrap();
    assert_eq!(disk.syncs() - before, 1, "four entries, one batch, one fsync");
}

#[test]
fn a_range_over_three_segments_reads_only_those() {
    let dir = temp_dir("range3");
    let counting = Counting::default();
    let home = Home::open_on(Arc::new(counting.clone()), &dir, "test").unwrap();
    let mut log = home.log("r", NOTE_V1, small(120)).unwrap();
    for i in 1..=100 {
        log.append_batch(&[format!("entry-{i:03}").into_bytes()]).unwrap();
    }
    let gen_dir = log_dir(&dir, "r").join("g0000000001");
    let segs = segments(&gen_dir);
    assert!(segs.len() >= 8, "{} segments", segs.len());
    let base = |p: &PathBuf| p.file_stem().unwrap().to_str().unwrap().parse::<u64>().unwrap();
    // From the middle of the third segment to the middle of the fifth.
    let (from, to) = (base(&segs[2]) + 1, base(&segs[5]) - 2);
    counting.take();
    let got = log.range(1, from, to, usize::MAX, u64::MAX, Order::Forward).unwrap();
    assert_eq!(got.first().unwrap().position, from);
    assert_eq!(got.last().unwrap().position, to);
    let read: std::collections::BTreeSet<PathBuf> = counting
        .take()
        .into_iter()
        .filter(|(_, p)| p.extension().is_some_and(|x| x == "seg"))
        .map(|(_, p)| p)
        .collect();
    assert_eq!(
        read,
        segs[2..5].iter().cloned().collect(),
        "only the three segments holding the range"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn opening_a_home_of_ten_thousand_logs_touches_one() {
    let dir = temp_dir("10k");
    {
        let home = Home::open(&dir, "test").unwrap();
        let mut log = home.log("model", NOTE_V1, small(100)).unwrap();
        for i in 0..20 {
            log.append_batch(&[format!("m{i}").into_bytes()]).unwrap();
        }
    }
    // 10,000 logs: the model's files copied under other keys (no fsync; the test only reads).
    let model = log_dir(&dir, "model");
    let files: Vec<(String, Vec<u8>)> = std::fs::read_dir(model.join("g0000000001"))
        .unwrap()
        .map(|e| e.unwrap())
        .map(|e| (e.file_name().into_string().unwrap(), std::fs::read(e.path()).unwrap()))
        .collect();
    for i in 0..10_000 {
        let g = log_dir(&dir, &format!("log-{i:05}")).join("g0000000001");
        std::fs::create_dir_all(&g).unwrap();
        for (name, bytes) in &files {
            std::fs::write(g.join(name), bytes).unwrap();
        }
    }
    let counting = Counting::default();
    let home = Home::open_on(Arc::new(counting.clone()), &dir, "test").unwrap();
    let mut log = home.log("log-04242", NOTE_V1, small(100)).unwrap();
    assert_eq!(
        texts(&log.range(1, 1, 3, 3, u64::MAX, Order::Forward).unwrap()),
        ["m0", "m1", "m2"]
    );
    log.append_batch(&batch(&["new"])).unwrap();
    let mine = log_dir(&dir, "log-04242");
    let touched = counting.take();
    // Allowed outside the log: the lock, syncs of the directories holding it (a sync reads no
    // entries), and one sync of each of the home's ancestors at `Home::open`.
    let outside: Vec<_> = touched
        .iter()
        .filter(|(what, p)| {
            !p.starts_with(&mine)
                && *p != dir.join("lock")
                && *p != dir
                && p.parent() != Some(&dir)
                && !(*what == "sync_dir" && dir.starts_with(p))
        })
        .collect();
    assert!(outside.is_empty(), "touched outside the opened log: {outside:?}");
    assert!(
        !touched
            .iter()
            .any(|(what, p)| *what == "list" && (*p == dir.join("logs") || *p == dir)),
        "never lists the home or its logs"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_tells_the_reader_what_it_removed() {
    let dir = temp_dir("retention");
    let home = Home::open(&dir, "test").unwrap();
    let opts = LogOptions {
        segment_bytes: 100,
        retention: Retention {
            max_entries: Some(10),
            max_bytes: None,
        },
        ..LogOptions::default()
    };
    let mut log = home.log("k", NOTE_V1, opts).unwrap();
    for i in 1..=40 {
        log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
    }
    let h = log.head();
    assert!(h.first_kept > 1 && h.last == 40, "{h:?}");
    assert!(h.last - h.first_kept + 1 >= 10, "at least the bound is kept: {h:?}");
    // A reader at position 5 is told, not skipped forward.
    assert_eq!(
        log.range(1, 5, 40, 10, u64::MAX, Order::Forward),
        Err(DiskError::Trimmed {
            first_kept: h.first_kept
        })
    );
    assert_eq!(
        log.range(1, 1, 3, 10, u64::MAX, Order::Backward),
        Err(DiskError::Trimmed {
            first_kept: h.first_kept
        })
    );
    let e = log.range(1, h.first_kept, 40, 100, u64::MAX, Order::Forward).unwrap();
    assert_eq!(e.first().unwrap().position, h.first_kept);
    assert_eq!(e.len() as u64, 41 - h.first_kept);
    // By bytes too.
    let mut by_bytes = home
        .log(
            "b",
            NOTE_V1,
            LogOptions {
                segment_bytes: 100,
                retention: Retention {
                    max_entries: None,
                    max_bytes: Some(300),
                },
                ..LogOptions::default()
            },
        )
        .unwrap();
    for i in 1..=40 {
        by_bytes.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
    }
    let held: u64 = segments(&log_dir(&dir, "b").join("g0000000001"))
        .iter()
        .map(|p| std::fs::metadata(p).unwrap().len())
        .sum();
    assert!(held <= 300 + 100, "{held} bytes held");
    assert!(matches!(
        by_bytes.range(1, 1, 2, 2, u64::MAX, Order::Forward),
        Err(DiskError::Trimmed { .. })
    ));
    // Reopened, the same first position.
    drop(log);
    let log = home.log("k", NOTE_V1, opts).unwrap();
    assert_eq!(log.head(), h);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn generations_restart_positions_and_keep_the_old_until_dropped() {
    let dir = temp_dir("gens");
    let home = Home::open(&dir, "test").unwrap();
    let mut log = home.log("g", NOTE_V1, small(60)).unwrap();
    log.append_batch(&batch(&["a1", "a2", "a3"])).unwrap();
    log.append_batch(&batch(&["a4"])).unwrap();
    assert_eq!(log.new_generation().unwrap(), 2);
    assert_eq!(log.head().last, 0);
    assert_eq!(log.append_batch(&batch(&["b1"])).unwrap(), 1..=1);
    assert_eq!(
        texts(&log.range(1, 1, 9, 9, u64::MAX, Order::Forward).unwrap()),
        ["a1", "a2", "a3", "a4"],
        "the old generation reads"
    );
    drop(log);
    let mut log = home.log("g", NOTE_V1, small(60)).unwrap();
    assert_eq!(
        log.head().generation,
        2,
        "the newest generation is current after a reopen"
    );
    assert_eq!(log.generations().unwrap(), [1, 2]);
    assert_eq!(
        texts(&log.range(1, 2, 3, 9, u64::MAX, Order::Backward).unwrap()),
        ["a3", "a2"]
    );
    assert_eq!(log.drop_generation(2), Err(DiskError::CurrentGeneration(2)));
    log.drop_generation(1).unwrap();
    assert_eq!(log.generations().unwrap(), [2]);
    assert_eq!(
        log.range(1, 1, 9, 9, u64::MAX, Order::Forward),
        Err(DiskError::NoSuchGeneration(1))
    );
    assert_eq!(texts(&all(&log)), ["b1"]);
    log.remove().unwrap();
    assert!(!log_dir(&dir, "g").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

const V1_FIXTURE: &str = "tests/fixtures/log-note-v1.hex";

/// Writes the version-1 fixture: run once, by hand, with the version-1 code
/// (`cargo test -p funga-trametes --test log -- --ignored write_v1_fixture`). Kept so a change to
/// the format or the kind shows up as a fixture that no longer reads, never as a fixture that
/// moved with the code.
#[test]
#[ignore]
fn write_v1_fixture() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("notes", NOTE_V1, LogOptions::default()).unwrap();
    log.append_batch(&batch(&["hello", "world"])).unwrap();
    log.append_batch(&batch(&["third"])).unwrap();
    let seg = disk
        .file(&log_dir(Path::new("/h"), "notes").join("g0000000001/00000000000000000001.seg"))
        .unwrap();
    std::fs::write(Path::new(env!("CARGO_MANIFEST_DIR")).join(V1_FIXTURE), hex(&seg)).unwrap();
}

#[test]
fn a_real_v1_segment_restores_after_v2_is_planted() {
    let v1 = unhex(&std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(V1_FIXTURE)).unwrap());
    let disk = SimDisk::new();
    let seg_dir = log_dir(Path::new("/h"), "notes").join("g0000000001");
    disk.plant(&seg_dir.join("00000000000000000001.seg"), &v1);
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("notes", NOTE_V2, LogOptions::default()).unwrap();
    assert_eq!(
        texts(&all(&log)),
        ["v2:hello", "v2:world", "v2:third"],
        "upgraded as read"
    );
    // Appending at v2 starts a v2 segment; both read.
    assert_eq!(log.append_batch(&batch(&["v2:fourth"])).unwrap(), 4..=4);
    assert!(
        disk.file(&seg_dir.join("00000000000000000004.seg")).is_some(),
        "a new segment for the new version"
    );
    drop(log);
    let log = home.log("notes", NOTE_V2, LogOptions::default()).unwrap();
    assert_eq!(texts(&all(&log)), ["v2:hello", "v2:world", "v2:third", "v2:fourth"]);
    drop(log);
    // The v1 reader refuses a log holding v2: newer is never read as older.
    let Err(e) = home.log("notes", NOTE_V1, LogOptions::default()) else {
        panic!("a v1 reader opened a v2 log")
    };
    assert!(
        matches!(
            e,
            DiskError::VersionMismatch {
                found: 2,
                expected: 1,
                ..
            }
        ),
        "{e}"
    );
    // A hook that cannot upgrade is an error naming the entry, never an empty log.
    let no_hook = LogKind {
        name: "test/Note",
        version: 2,
        upgrade: refuse,
    };
    let log = home.log("notes", no_hook, LogOptions::default()).unwrap();
    let Err(e) = log.range(1, 1, 4, 4, u64::MAX, Order::Forward) else {
        panic!("v1 entries read without an upgrade")
    };
    assert!(
        matches!(
            e,
            DiskError::Upgrade {
                position: 1,
                found: 1,
                ..
            }
        ),
        "{e}"
    );
}

#[test]
fn the_format_version_is_read_before_the_checksum() {
    let v1 = unhex(&std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(V1_FIXTURE)).unwrap());
    let seg = log_dir(Path::new("/h"), "notes").join("g0000000001/00000000000000000001.seg");
    // A segment of format 2: its header checksum no longer matches either, and the version is
    // what is reported.
    let mut later = v1.clone();
    later[4] = 2;
    let disk = SimDisk::new();
    disk.plant(&seg, &later);
    let home = Home::open_on(Arc::new(disk), "/h", "test").unwrap();
    let Err(e) = home.log("notes", NOTE_V1, LogOptions::default()) else {
        panic!("a later format was read")
    };
    assert!(matches!(e, DiskError::UnsupportedFormat { found: 2, .. }), "{e}");
    // Its twin, the same flip of a byte the checksum covers but not the version: damage.
    let mut damaged = v1.clone();
    damaged[12] ^= 0x40;
    // Longer than a torn new segment can be, so damage rather than a torn tail.
    let damaged = [damaged, vec![0; 2 * MAX_BATCH_BYTES as usize]].concat();
    let disk = SimDisk::new();
    disk.plant(&seg, &damaged);
    let home = Home::open_on(Arc::new(disk), "/h", "test").unwrap();
    let Err(e) = home.log("notes", NOTE_V1, LogOptions::default()) else {
        panic!("a damaged header was read")
    };
    assert!(matches!(e, DiskError::Corrupt { .. }), "{e}");
}

#[test]
fn a_second_process_on_the_same_home_is_refused_by_name() {
    let dir = temp_dir("lock");
    let first = Home::open(&dir, "test-daemon").unwrap();
    let Err(e) = Home::open(&dir, "test-daemon") else {
        panic!("two holders of one home")
    };
    let DiskError::InUse { home, holder } = &e else {
        panic!("{e}")
    };
    assert_eq!(home, &dir);
    assert_eq!(holder, &format!("test-daemon (pid {})", std::process::id()));
    assert!(e.to_string().contains("is in use by test-daemon (pid"), "{e}");
    drop(first);
    let _again = Home::open(&dir, "test-daemon").expect("the lock goes with its holder");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn creating_a_home_syncs_each_new_parent() {
    let disk = SimDisk::new();
    let _home = Home::open_on(Arc::new(disk.clone()), "/a/b/home", "test").unwrap();
    // Without the parent syncs a machine crash loses the new directories.
    let after = disk.after(Crash::Machine);
    assert!(
        after.list(Path::new("/a/b/home")).is_ok(),
        "the new home survives a machine crash"
    );
}

#[test]
fn an_empty_segment_of_an_older_version_is_replaced_not_appended_to() {
    let v1 = unhex(&std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(V1_FIXTURE)).unwrap());
    // The v1 fixture's header alone: a segment whose first batch was torn and cut.
    let header_len = u16::from_le_bytes([v1[6], v1[7]]) as usize;
    let disk = SimDisk::new();
    let seg = log_dir(Path::new("/h"), "notes").join("g0000000001/00000000000000000001.seg");
    disk.plant(&seg, &v1[..header_len]);
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("notes", NOTE_V2, LogOptions::default()).unwrap();
    assert_eq!(log.head().last, 0);
    assert_eq!(log.append_batch(&batch(&["v2:first"])).unwrap(), 1..=1);
    drop(log);
    let log = home.log("notes", NOTE_V2, LogOptions::default()).unwrap();
    assert_eq!(log.recovered(), None);
    assert_eq!(texts(&all(&log)), ["v2:first"]);
}

/// A flipped magic byte in a sealed last segment is refused,
/// never deleted as a torn new segment.
#[test]
fn a_damaged_sealed_segment_is_refused_not_deleted() {
    let dir = temp_dir("damaged-sealed");
    {
        let home = Home::open(&dir, "test").unwrap();
        let mut log = home.log("x", NOTE_V1, small(64)).unwrap();
        for i in 0..6 {
            log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
        }
    }
    let gen_dir = log_dir(&dir, "x").join("g0000000001");
    let segs = segments(&gen_dir);
    assert!(segs.len() >= 2, "{segs:?}");
    let last = segs.last().unwrap().clone();
    let mut bytes = std::fs::read(&last).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&last, &bytes).unwrap();
    let home = Home::open(&dir, "test").unwrap();
    match home.log("x", NOTE_V1, small(64)) {
        Err(e) => assert!(matches!(e, DiskError::Corrupt { .. }), "{e}"),
        Ok(log) => panic!(
            "a damaged segment holding acknowledged entries was deleted: {:?}, {:?}",
            log.head(),
            log.recovered()
        ),
    }
    assert_eq!(std::fs::read(&last).unwrap(), bytes, "left as it is");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A sealed segment that is last (its successor's creation was lost) has no
/// torn tail; a damaged frame in it is refused, not cut.
#[test]
fn a_damaged_frame_in_a_sealed_last_segment_is_refused() {
    let dir = temp_dir("sealed-frame");
    {
        let home = Home::open(&dir, "test").unwrap();
        let mut log = home.log("x", NOTE_V1, small(64)).unwrap();
        for i in 0..6 {
            log.append_batch(&[format!("entry{i}").into_bytes()]).unwrap();
        }
    }
    let segs = segments(&log_dir(&dir, "x").join("g0000000001"));
    let newest = segs.last().unwrap();
    std::fs::remove_file(newest).unwrap();
    let _ = std::fs::remove_file(newest.with_extension("idx"));
    let sealed = &segs[segs.len() - 2];
    let mut bytes = std::fs::read(sealed).unwrap();
    let n = bytes.len();
    bytes[n - 1 - MARK] ^= 1;
    std::fs::write(sealed, &bytes).unwrap();
    let home = Home::open(&dir, "test").unwrap();
    match home.log("x", NOTE_V1, small(64)) {
        Err(e) => assert!(matches!(e, DiskError::Corrupt { .. }), "{e}"),
        Ok(log) => panic!(
            "a sealed segment's acknowledged entry was cut: {:?}, {:?}",
            log.head(),
            log.recovered()
        ),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Once its first batch was acknowledged, its header is durable;
/// a damaged header on a segment longer than a header is refused.
#[test]
fn a_damaged_header_on_the_active_segment_is_refused() {
    let dir = temp_dir("active-header");
    {
        let home = Home::open(&dir, "test").unwrap();
        let mut log = home.log("x", NOTE_V1, LogOptions::default()).unwrap();
        log.append_batch(&batch(&["one"])).unwrap();
        log.append_batch(&batch(&["two"])).unwrap();
    }
    let seg = segments(&log_dir(&dir, "x").join("g0000000001")).pop().unwrap();
    let mut bytes = std::fs::read(&seg).unwrap();
    bytes[1] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();
    let home = Home::open(&dir, "test").unwrap();
    match home.log("x", NOTE_V1, LogOptions::default()) {
        Err(e) => assert!(matches!(e, DiskError::Corrupt { .. }), "{e}"),
        Ok(log) => panic!(
            "acknowledged entries removed with a damaged header: {:?}, {:?}",
            log.head(),
            log.recovered()
        ),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A segment whose header names another generation than its directory is refused.
#[test]
fn a_segment_in_another_generations_directory_is_refused() {
    let v1 = unhex(&std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(V1_FIXTURE)).unwrap());
    let disk = SimDisk::new();
    disk.plant(
        &log_dir(Path::new("/h"), "notes").join("g0000000002/00000000000000000001.seg"),
        &v1,
    );
    let home = Home::open_on(Arc::new(disk), "/h", "test").unwrap();
    let Err(e) = home.log("notes", NOTE_V1, LogOptions::default()) else {
        panic!("generation 1's segment read as generation 2's")
    };
    assert!(
        matches!(e, DiskError::Corrupt { .. }) && e.to_string().contains("generation"),
        "{e}"
    );
}

/// A segment sealed before a crash that lost its successor keeps its
/// durable index, so damage found in it later is refused, not cut.
#[test]
fn a_segment_sealed_before_a_crash_still_refuses_damage() {
    let seg_dir = log_dir(Path::new("/h"), "s").join("g0000000001");
    for extra in 1..12 {
        let disk = SimDisk::new();
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("s", NOTE_V1, small(110)).unwrap();
        log.append_batch(&batch(&["first entry"])).unwrap();
        log.append_batch(&batch(&["second entry"])).unwrap();
        // The next batch rolls: crash somewhere inside the roll.
        disk.crash_at(disk.ops() + extra);
        let _ = log.append_batch(&batch(&["third entry, rolls"]));
        let after = disk.after(Crash::Machine);
        let first = seg_dir.join("00000000000000000001.seg");
        let sealed = after.file(&first.with_extension("idx")).is_some_and(|b| !b.is_empty());
        let successor = after.file(&seg_dir.join("00000000000000000003.seg")).is_some();
        if !sealed || successor {
            continue;
        }
        // Sealed, successor lost: damage the sealed segment's last frame.
        let mut bytes = after.file(&first).unwrap();
        let n = bytes.len();
        bytes[n - 1 - MARK] ^= 1;
        after.plant(&first, &bytes);
        let home = Home::open_on(Arc::new(after), "/h", "test").unwrap();
        match home.log("s", NOTE_V1, small(110)) {
            Err(e) => assert!(matches!(e, DiskError::Corrupt { .. }), "{e}"),
            Ok(log) => panic!(
                "crash point +{extra}: a sealed segment's damage was cut: {:?}, {:?}",
                log.head(),
                log.recovered()
            ),
        }
        return;
    }
    panic!("no crash point left a sealed segment without its successor");
}

/// A first life is killed at each operation of opening a
/// home two levels deep, whose ancestors it was creating. The next life opens it and appends;
/// a machine crash then keeps the acknowledged entry.
#[test]
fn a_nested_home_made_by_a_killed_life_is_durable_before_an_acknowledged_write() {
    let mut point = 1;
    loop {
        let disk = SimDisk::new();
        disk.crash_at(point);
        let opened = Home::open_on(Arc::new(disk.clone()), "/a/b", "test").is_ok();
        if !disk.crashed() {
            assert!(opened && point > 4, "opening reached only {point} operations");
            break;
        }
        let killed = disk.after(Crash::Process);
        let home = Home::open_on(Arc::new(killed.clone()), "/a/b", "test").unwrap();
        let mut log = home.log("k", NOTE_V1, LogOptions::default()).unwrap();
        log.append_batch(&batch(&["acknowledged"])).unwrap();
        drop(log);
        let crashed = killed.after(Crash::Machine);
        let home = Home::open_on(Arc::new(crashed), "/a/b", "test").unwrap();
        let log = home.log("k", NOTE_V1, LogOptions::default()).unwrap();
        assert_eq!(
            texts(&all(&log)),
            ["acknowledged"],
            "killed at op {point} of opening the home, then a machine crash after the append"
        );
        point += 1;
    }
}

/// A failed seal in `new_generation` stops the log as a failed append does, so
/// nothing is appended over an unknown state until it is reopened.
#[test]
fn a_failed_new_generation_stops_the_log_until_reopened() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("g", NOTE_V1, LogOptions::default()).unwrap();
    log.append_batch(&batch(&["one"])).unwrap();
    // The write of the seal's index fails once (the segment is synced first).
    disk.fail_at(disk.ops() + 2);
    let Err(e) = log.new_generation() else {
        panic!("a failed seal was not reported")
    };
    assert!(matches!(e, DiskError::Io { .. }), "{e}");
    assert_eq!(
        log.append_batch(&batch(&["two"])),
        Err(e.clone()),
        "refused until reopened, although the disk works again"
    );
    drop(log);
    let mut log = home.log("g", NOTE_V1, LogOptions::default()).unwrap();
    log.append_batch(&batch(&["two"])).unwrap();
}

/// The index says that a segment is finished. If the disk fails when it is read, nothing may be cut as if there were none.
#[test]
fn an_index_that_the_disk_does_not_give_is_not_taken_for_a_missing_one() {
    let disk = SimDisk::new();
    let small = LogOptions {
        segment_bytes: 200,
        ..LogOptions::default()
    };
    let open =
        |disk: &SimDisk| Home::open_on(Arc::new(disk.clone()), "/h", "test").and_then(|h| h.log("k", NOTE_V1, small));
    let mut log = open(&disk).unwrap();
    for n in 0..4 {
        log.append_batch(&[vec![n; 100]]).unwrap();
    }
    std::mem::forget(log);
    // The last segment but one is finished; the one after it is lost, and a byte of the finished one is damaged.
    let dir = Path::new("/h/logs/k6b/g0000000001");
    let mut segments: Vec<String> = disk
        .list(dir)
        .unwrap()
        .into_iter()
        .filter(|n| n.ends_with(".seg"))
        .collect();
    segments.sort();
    disk.remove(&dir.join(segments.pop().unwrap())).unwrap();
    let last = dir.join(segments.pop().unwrap());
    let mut bytes = disk.file(&last).unwrap();
    let at = bytes.len() - 5 - MARK;
    bytes[at] ^= 1;
    disk.plant(&last, &bytes);
    // The index is read right after the segment: fail each operation of the opening once.
    for n in 1..40 {
        let disk = disk.after(Crash::Process);
        disk.fail_at(n);
        assert!(open(&disk).is_err(), "failure at {n}");
        assert_eq!(
            disk.file(&last).unwrap(),
            bytes,
            "failure at {n}: acknowledged entries were cut"
        );
    }
}

/// Entries of 1 to 900 bytes over several segments, from both ends: each page has as many as go into it, one at least, and all pages
/// together have every entry once.
#[test]
fn a_range_is_no_larger_than_asked_and_goes_on_behind_its_last_entry() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk), "/h", "test").unwrap();
    let mut log = home.log("k", NOTE_V1, small(9_000)).unwrap();
    let size = |position: u64| 1 + position * 37 % 900;
    for first in (1..=200).step_by(5) {
        let batch: Vec<_> = (first..first + 5).map(|p| vec![b'x'; size(p) as usize]).collect();
        log.append_batch(&batch).unwrap();
    }
    for p in (3..=200).step_by(20) {
        log.stamp(1, p, &[b's'; 300]).unwrap();
    }
    let counted = |p: u64| size(p) + ENTRY_OVERHEAD + if p % 20 == 3 { 300 } else { 0 };
    for generation in [1, 2] {
        for (from, to) in [(1, 200), (7, 180), (64, 64)] {
            for bytes in [0, 100, 1_000, 5_000, 20_000, u64::MAX] {
                for limit in [1, 7, 1_000] {
                    for order in [Order::Forward, Order::Backward] {
                        let what = format!("generation {generation}, {from}..={to}, {limit}, {bytes}, {order:?}");
                        let mut wanted: Vec<u64> = (from..=to).collect();
                        if order == Order::Backward {
                            wanted.reverse();
                        }
                        let mut rest = &wanted[..];
                        while let Some(next) = rest.first() {
                            let (from, to) = match order {
                                Order::Forward => (*next, to),
                                Order::Backward => (from, *next),
                            };
                            let page = log.range(1, from, to, limit, bytes, order).unwrap();
                            let mut fit = 1;
                            let mut used = counted(*next);
                            while let Some(p) = rest.get(fit).filter(|_| fit < limit) {
                                used = used.saturating_add(counted(*p));
                                if used > bytes {
                                    break;
                                }
                                fit += 1;
                            }
                            let got: Vec<u64> = page.iter().map(|e| e.position).collect();
                            assert_eq!(got, rest[..fit], "{what}");
                            assert!(page.iter().all(|e| e.bytes.len() as u64 == size(e.position)), "{what}");
                            assert!(
                                page.iter().all(|e| e.stamp.is_some() == (e.position % 20 == 3)),
                                "{what}"
                            );
                            rest = &rest[fit..];
                        }
                    }
                }
            }
        }
        // And once more as an old generation, whose stamps are in a file.
        if generation == 1 {
            log.new_generation().unwrap();
        }
    }
    let stamps = log.stamps_after(1, 0, 99, 1_000).unwrap();
    assert_eq!(stamps.iter().map(|s| s.seq).collect::<Vec<_>>(), [1, 2, 3]);
    let stamps = log.stamps_after(1, 3, 99, 1).unwrap();
    assert_eq!(stamps.iter().map(|s| s.seq).collect::<Vec<_>>(), [4], "one in any case");
}
