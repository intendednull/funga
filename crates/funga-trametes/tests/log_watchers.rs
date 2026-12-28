//! A watcher gets every entry, or is told what it missed: entries that retention removed, new generations, a log that can't be read,
//! and crashes.

mod common;

use common::following::*;
use common::{Crash, SimDisk};
use funga_stroma::{
    Config, CrashAction, CrashRestartMode, In, Key, Plugin, Runtime, Setup, SetupError, State, crash_sweep_await_points,
};
use funga_trametes::Home;
use funga_trametes::log::{
    Append, Delivery, DropLog, LogCursor, LogFace, LogFailure, LogOptions, LogPlugin, LogWatcher, NewGeneration, Order,
    ReadRange, Retention, TailCache,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// A watcher that starts on a trimmed log is told `Trimmed` with the
/// generation it applies to; when the log rolls before its next pull, it is told
/// `NewGeneration` and gets the new generation's entry.
#[test]
fn a_trimmed_start_then_a_new_generation_is_told() {
    let rt = Runtime::stepped(51);
    let options = LogOptions {
        segment_bytes: 120,
        retention: Retention {
            max_entries: Some(6),
            max_bytes: None,
        },
        watch_retry: Duration::from_millis(20),
        ..LogOptions::default()
    };
    let log = plugin(&rt, Arc::new(SimDisk::new()), options);
    for i in 1..=20u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    let head = log.head;
    let h = rt
        .block_on(async move { head.get("k".to_string()).await })
        .unwrap()
        .unwrap();
    assert!(h.first_kept > 1, "retention ran: {h:?}");
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take: Take::All,
                roll_on_trim: Some(log),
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
            page: 64,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    rt.advance_by(Duration::from_secs(2), 10_000_000);
    let (entries, notices) = entries_of(&seen);
    let mut want: Vec<String> = (h.first_kept..=20).map(|i| format!("e{i}")).collect();
    want.push("new1".into());
    assert_eq!(
        notices,
        [
            Delivery::Trimmed {
                generation: 1,
                first_kept: h.first_kept
            },
            Delivery::NewGeneration { generation: 2 }
        ]
    );
    assert_eq!(entries, want);
}

/// A drop while the cursor sits mid-page is told
/// `Gone`; a new generation while it sits mid-page is read to its end, then told.
#[test]
fn generation_edges_with_the_cursor_mid_page() {
    static GATE: AtomicBool = AtomicBool::new(false);
    let rt = Runtime::stepped(61);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    let seen = watch(&rt, log, Take::Gated(&GATE), Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(50), 100_000);
    for i in 1..=6u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    rt.advance_by(Duration::from_millis(200), 100_000);
    GATE.store(true, Ordering::SeqCst);
    rt.advance_by(Duration::from_millis(21), 100_000);
    GATE.store(false, Ordering::SeqCst);
    assert_eq!(entries_of(&seen).0, ["e1", "e2"], "half the first page was taken");
    let dr = log.drop;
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
    append(&rt, &log, "k", &["n1"]).unwrap();
    GATE.store(true, Ordering::SeqCst);
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let (e, n) = entries_of(&seen);
    assert_eq!(e, ["e1", "e2", "n1"]);
    assert_eq!(n, [Delivery::Gone { generation: 1, now: 2 }]);

    let rt = Runtime::stepped(62);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    let seen = watch(&rt, log, Take::AtMost(2), Duration::from_millis(20));
    for i in 1..=6u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    rt.advance_by(Duration::from_millis(200), 100_000);
    let ng = log.new_generation;
    rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
        .unwrap()
        .unwrap()
        .unwrap();
    append(&rt, &log, "k", &["n1"]).unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let (e, n) = entries_of(&seen);
    assert_eq!(e, ["e1", "e2", "e3", "e4", "e5", "e6", "n1"]);
    assert_eq!(n, [Delivery::NewGeneration { generation: 2 }]);
}

/// A log that cannot be opened (a damaged segment) is told to the consumer once, as `Failed`,
/// never retried in silence and never repeated while nothing changes.
#[test]
fn a_log_that_cannot_be_read_is_told_once() {
    let disk = SimDisk::new();
    let hex: String = "k".bytes().map(|b| format!("{b:02x}")).collect();
    disk.plant(
        &Path::new("/h/logs")
            .join(format!("k{hex}"))
            .join("g0000000001/00000000000000000001.seg"),
        &[b'?'; 400],
    );
    let rt = Runtime::stepped(83);
    let log = plugin(&rt, Arc::new(disk), opts(20));
    let seen = watch(&rt, log, Take::All, Duration::from_millis(20));
    rt.advance_by(Duration::from_secs(2), 1_000_000);
    let (entries, notices) = entries_of(&seen);
    assert!(entries.is_empty());
    assert_eq!(notices.len(), 1, "{notices:?}");
    let Delivery::Failed { reason, .. } = &notices[0] else {
        panic!("{notices:?}")
    };
    assert!(reason.contains("damaged"), "{reason}");
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "test/Rolled@1")]
struct Produced {
    next: u64,
    rolled: bool,
    done: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "test/RollTick@1", reply = ())]
struct ProduceTick;

const FIRST: u64 = 10;
const SECOND: u64 = 6;

/// Appends `e1..e10` in generation 1, rolls once, then `n1..n6` in generation 2, each append
/// naming where it must land. Where it is comes from the log's true head (a `limit: 0` read),
/// so a cold restart, which loses this state, neither rolls twice nor writes `e`s in generation 2.
async fn on_produce(
    _: In<ProduceTick>,
    st: &mut Produced,
    log: Config<Arc<LogFace>>,
) -> Result<(), funga_stroma::CallError> {
    if st.done {
        return Ok(());
    }
    let probe = ReadRange {
        key: "k".into(),
        generation: None,
        from: u64::MAX,
        to: 0,
        limit: 0,
        order: Order::Forward,
        stamps_after: None,
    };
    let head = match log.range.ask(probe).await? {
        Ok(page) => page.head,
        Err(e) => return Err(funga_stroma::CallError::Gone(format!("{e:?}"))),
    };
    if !st.rolled && head.generation >= 2 {
        (st.rolled, st.next) = (true, head.last + 1);
    }
    if st.rolled && st.next > SECOND {
        st.done = true;
        return Ok(());
    }
    if !st.rolled && st.next > FIRST {
        let _ = log.new_generation.ask(NewGeneration { key: "k".into() }).await?;
        (st.rolled, st.next) = (true, 1);
        return Ok(());
    }
    let text = if st.rolled {
        format!("n{}", st.next)
    } else {
        format!("e{}", st.next)
    };
    let a = Append {
        key: "k".into(),
        expect_next: Some(st.next),
        entries: vec![text.into_bytes()],
    };
    st.next = match log.append.ask(a).await? {
        Ok(a) => a.last + 1,
        Err(LogFailure::NotAt { next }) => next,
        Err(e) => return Err(funga_stroma::CallError::Gone(format!("{e:?}"))),
    };
    st.done = st.rolled && st.next > SECOND;
    Ok(())
}

struct Producer(LogFace);

impl Plugin for Producer {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state_with(
            key.clone(),
            Produced {
                next: 1,
                rolled: false,
                done: false,
            },
        );
        let tick = s.private_message::<ProduceTick>(key);
        s.group(st).on_with(tick, on_produce, Arc::new(self.0));
        s.every(Duration::from_millis(5), tick, ProduceTick);
        Ok(())
    }
}

struct SweepRig {
    disk: SimDisk,
    seen: Arc<Mutex<Seen>>,
}

impl Plugin for SweepRig {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let home =
            Home::open_on(Arc::new(self.disk), "/h", "test").map_err(|e| SetupError::new("home", e.to_string(), ""))?;
        let options = LogOptions {
            segment_bytes: 60,
            retention: Retention {
                max_entries: Some(4),
                max_bytes: None,
            },
            watch_retry: Duration::from_millis(20),
            ..LogOptions::default()
        };
        let log = s.add(
            LogPlugin {
                home,
                kind: KIND,
                options,
                cache: TailCache::default(),
            },
            "log",
        )?;
        let sink = s.add(
            Sink {
                seen: self.seen,
                take: Take::AtMost(2),
                roll_on_trim: None,
            },
            "sink",
        )?;
        s.add(
            LogWatcher {
                log,
                key: "k".into(),
                sink,
                start: LogCursor::default(),
                page: 3,
                retry: Duration::from_millis(20),
            },
            "watch",
        )?;
        s.add(Producer(log), "producer")?;
        Ok(())
    }
}

type Hook = Box<dyn Fn(&funga_stroma::AwaitPoint) -> CrashAction + Send + Sync>;

/// Runs to the end (rebuilding on a process-kill image for a cold restart) and checks: generation
/// 2 ends at `n6` and holds each kept entry once; what the consumer took, per generation, has no gap a notice does
/// not explain, repeats only the same entry, and ends with all of generation 2.
fn sweep_case(mode: Option<CrashRestartMode>, hook: Option<Hook>) -> Result<Vec<funga_stroma::AwaitPoint>, String> {
    let disk = SimDisk::new();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let rt = Runtime::stepped(37);
    rt.clear_await_points();
    if let Some(h) = hook {
        rt.set_await_hook(move |ap| h(ap));
    }
    rt.add(
        SweepRig {
            disk: disk.clone(),
            seen: seen.clone(),
        },
        "sweep",
    )
    .unwrap();
    rt.advance_by(Duration::from_secs(3), 50_000_000);
    let points = rt.await_points();
    let disk = if mode == Some(CrashRestartMode::ColdRestart) {
        drop(rt);
        let after = disk.after(Crash::Process);
        let rt = Runtime::stepped(38);
        rt.add(
            SweepRig {
                disk: after.clone(),
                seen: seen.clone(),
            },
            "sweep",
        )
        .unwrap();
        rt.advance_by(Duration::from_secs(3), 50_000_000);
        after
    } else {
        disk
    };
    let log = Home::open_on(Arc::new(disk.after(Crash::Process)), "/h", "test")
        .unwrap()
        .log("k", KIND, LogOptions::default())
        .unwrap();
    let h = log.head();
    // Retention keeps the last entries of generation 2: each once, in order, ending at n6.
    let second: Vec<String> = log
        .range(2, h.first_kept, h.last, 99, Order::Forward)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|e| String::from_utf8(e.bytes).unwrap())
        .collect();
    if h.generation != 2
        || h.last != SECOND
        || second != (h.first_kept..=SECOND).map(|i| format!("n{i}")).collect::<Vec<_>>()
    {
        return Err(format!("the log ended at {h:?} holding {second:?}"));
    }
    // Replay what the consumer took.
    let (mut generation, mut next) = (1u32, 1u64);
    let seen = seen.lock().unwrap();
    for (d, taken) in &seen.offers {
        if *taken == 0 {
            continue;
        }
        match d {
            Delivery::Entries { generation: g, entries } => {
                for e in entries.iter().take(*taken as usize) {
                    let want = format!("{}{}", if *g == 1 { "e" } else { "n" }, e.position);
                    if String::from_utf8(e.bytes.clone()).unwrap() != want {
                        return Err(format!("{want} held other bytes"));
                    }
                    if *g == generation && e.position == next {
                        next += 1;
                    } else if !(*g == generation && e.position < next) && !(*g < generation) {
                        return Err(format!(
                            "generation {g} position {} taken where {generation}/{next} was due",
                            e.position
                        ));
                    }
                }
            }
            Delivery::Trimmed {
                generation: g,
                first_kept,
            } if *g == generation => next = next.max(*first_kept),
            Delivery::NewGeneration { generation: g } | Delivery::Gone { now: g, .. } if *g > generation => {
                (generation, next) = (*g, 1)
            }
            Delivery::Trimmed { .. }
            | Delivery::NewGeneration { .. }
            | Delivery::Gone { .. }
            | Delivery::Stamped { .. } => {}
            Delivery::Failed { reason, .. } => return Err(format!("told failed: {reason}")),
        }
    }
    if (generation, next) != (2, SECOND + 1) {
        return Err(format!("the consumer ended at {generation}/{next}"));
    }
    Ok(points)
}

#[test]
fn a_crash_sweep_with_retention_and_a_generation_roll() {
    let points = sweep_case(None, None).unwrap();
    let report = crash_sweep_await_points::<String, _, _>(
        "",
        || {
            Ok(points
                .iter()
                .filter(|ap| ap.target.contains("LogWatch@1") || ap.target.contains("test/Rolled@1"))
                .cloned()
                .collect())
        },
        |mode, _idx, hook, _fired| {
            sweep_case(Some(mode), Some(hook))
                .map(|_| ())
                .map_err(|e| format!("{mode:?}: {e}"))
        },
    )
    .unwrap();
    assert!(report.entries.len() >= 6, "{report:?}");
    assert!(report.all_crashed(), "{report:?}");
}

/// A watcher in an old generation that retention trimmed is told the
/// trim with that generation's number, then the roll.
#[test]
fn a_watcher_in_an_old_trimmed_generation_is_told_its_generation() {
    let rt = Runtime::stepped(97);
    let options = LogOptions {
        segment_bytes: 120,
        retention: Retention {
            max_entries: Some(6),
            max_bytes: None,
        },
        watch_retry: Duration::from_millis(20),
        ..LogOptions::default()
    };
    let log = plugin(&rt, Arc::new(SimDisk::new()), options);
    for i in 1..=20u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    let head = log.head;
    let first_kept = rt
        .block_on(async move { head.get("k".to_string()).await })
        .unwrap()
        .unwrap()
        .first_kept;
    let ng = log.new_generation;
    rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
        .unwrap()
        .unwrap()
        .unwrap();
    append(&rt, &log, "k", &["n1"]).unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take: Take::All,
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
            start: LogCursor {
                generation: 1,
                position: 0,
                stamps: 0,
            },
            page: 64,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    rt.advance_by(Duration::from_secs(2), 10_000_000);
    let (entries, notices) = entries_of(&seen);
    assert_eq!(
        notices,
        [
            Delivery::Trimmed {
                generation: 1,
                first_kept
            },
            Delivery::NewGeneration { generation: 2 }
        ]
    );
    let mut want: Vec<String> = (first_kept..=20).map(|i| format!("e{i}")).collect();
    want.push("n1".into());
    assert_eq!(entries, want);
}

/// A start of `(0, n)` means position n of whichever generation is current when first read. It
/// resolves at that read, caught up or not, so a later roll is told and nothing is skipped.
#[test]
fn a_start_at_a_position_resolves_its_generation_and_a_roll_is_told() {
    let rt = Runtime::stepped(101);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    append(&rt, &log, "k", &["e1", "e2", "e3"]).unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take: Take::All,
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
            start: LogCursor {
                generation: 0,
                position: 3,
                stamps: 0,
            },
            page: 64,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    rt.advance_by(Duration::from_millis(200), 1_000_000);
    assert_eq!(
        entries_of(&seen),
        (Vec::<String>::new(), Vec::new()),
        "caught up at the start"
    );
    let ng = log.new_generation;
    rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
        .unwrap()
        .unwrap()
        .unwrap();
    append(&rt, &log, "k", &["n1", "n2", "n3", "n4"]).unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let (entries, notices) = entries_of(&seen);
    assert_eq!(notices, [Delivery::NewGeneration { generation: 2 }]);
    assert_eq!(entries, ["n1", "n2", "n3", "n4"]);
}

fn segment_of_k() -> std::path::PathBuf {
    let hex: String = "k".bytes().map(|b| format!("{b:02x}")).collect();
    Path::new("/h/logs")
        .join(format!("k{hex}"))
        .join("g0000000001/00000000000000000001.seg")
}

/// No tail cache, so every read reaches the segment and damage there is seen.
fn uncached(rt: &Runtime, disk: &SimDisk) -> LogFace {
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    rt.add(
        LogPlugin {
            home,
            kind: KIND,
            options: opts(20),
            cache: TailCache {
                per_log_entries: 0,
                ..TailCache::default()
            },
        },
        "log",
    )
    .unwrap()
    .1
}

/// After `Failed`, a partial page (a good read the consumer
/// takes only part of) ends the told failure, so the same failure coming back is told again.
#[test]
fn a_partial_page_ends_a_told_failure() {
    static GATE: AtomicBool = AtomicBool::new(false);
    let disk = SimDisk::new();
    let rt = Runtime::stepped(127);
    let log = uncached(&rt, &disk);
    for i in 1..=10u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    let seen = watch(&rt, log, Take::GatedEntries(&GATE), Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(100), 100_000);
    let path = segment_of_k();
    let good = disk.file(&path).unwrap();
    disk.plant(&path, &[b'?'; 400]);
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert_eq!(entries_of(&seen).1.len(), 1, "told once");
    disk.plant(&path, &good);
    GATE.store(true, Ordering::SeqCst);
    rt.advance_by(Duration::from_millis(21), 100_000);
    GATE.store(false, Ordering::SeqCst);
    assert_eq!(entries_of(&seen).0.len(), 2, "a partial page");
    disk.plant(&path, &[b'?'; 400]);
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let (_, n) = entries_of(&seen);
    assert_eq!(
        n.len(),
        2,
        "the same failure after a good partial read is told again: {n:?}"
    );
}

/// Told once while it holds, ended by a good read, told again.
#[test]
fn a_failure_is_told_once_ended_by_a_good_read_and_told_again() {
    static GATE: AtomicBool = AtomicBool::new(true);
    let disk = SimDisk::new();
    let path = segment_of_k();
    {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        home.log("k", KIND, LogOptions::default())
            .unwrap()
            .append_batch(&[b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()])
            .unwrap();
    }
    let good = disk.file(&path).unwrap();
    disk.plant(&path, &[b'?'; 400]);
    let rt = Runtime::stepped(113);
    let log = uncached(&rt, &disk);
    let seen = watch(&rt, log, Take::GatedEntries(&GATE), Duration::from_millis(20));
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert_eq!(entries_of(&seen), (Vec::<String>::new(), entries_of(&seen).1.clone()));
    assert_eq!(entries_of(&seen).1.len(), 1, "told once, not every tick");
    disk.plant(&path, &good);
    rt.advance_by(Duration::from_secs(2), 1_000_000);
    assert_eq!(entries_of(&seen).0, ["e1", "e2", "e3"]);
    // Shut, so that e4 is still to be read when the damage is done, however quick the watcher is: one
    // that is up to date has nothing to read and finds no damage.
    GATE.store(false, Ordering::SeqCst);
    append(&rt, &log, "k", &["e4"]).unwrap();
    disk.plant(&path, &[b'?'; 400]);
    rt.advance_by(Duration::from_secs(2), 1_000_000);
    let (e, n) = entries_of(&seen);
    assert_eq!(e, ["e1", "e2", "e3"]);
    assert_eq!(n.len(), 2, "told again after a good read: {n:?}");
}

/// `(0, n)` means after position n of the current generation, so on a
/// log that later fills `1..=n`, those are not delivered.
#[test]
fn a_start_past_the_end_starts_after_it_as_documented() {
    let rt = Runtime::stepped(111);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (_, sink) = rt
        .add(
            Sink {
                seen: seen.clone(),
                take: Take::All,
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
            start: LogCursor {
                generation: 0,
                position: 5,
                stamps: 0,
            },
            page: 16,
            retry: Duration::from_millis(20),
        },
        "watch",
    )
    .unwrap();
    rt.advance_by(Duration::from_millis(200), 100_000);
    for i in 1..=6u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
    }
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert_eq!(entries_of(&seen).0, ["e6"]);
}
