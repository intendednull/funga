//! Records behind their journal, crashed: framing with torn
//! tails cut and damage refused, replay that is idempotent, a checkpoint safe at every step, and
//! deletes as tombstones. Plus the write-behind's cost: a put is not an fsync, a group commit is
//! one.

mod common;

use common::{Crash, SimDisk};
use funga_trametes::{Disk, DiskError, Home, KeyQuery, MAX_UNSYNCED, PutOutcome, Quota, Records, SyncStoreBacking};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

type State = BTreeMap<String, Vec<u8>>;

fn open(disk: &SimDisk) -> Result<Records, DiskError> {
    Records::open(Home::open_on(Arc::new(disk.clone()), "/s", "test")?, Quota::default())
}

fn state(j: &Records) -> State {
    j.scan(&KeyQuery::all(), u32::MAX).unwrap().into_iter().collect()
}

#[derive(Debug, Clone)]
enum Op {
    Put(&'static str, &'static str),
    Delete(&'static str),
    Commit,
    Flush,
}

const WORK: &[Op] = &[
    Op::Put("a", "1"),
    Op::Put("b", "1"),
    Op::Commit,
    Op::Put("a", "2"),
    Op::Put("c", "1"),
    Op::Flush,
    Op::Put("a", "3"),
    Op::Put("b", "2"),
    Op::Delete("c"),
    Op::Commit,
    Op::Put("d", "1"),
    Op::Delete("a"),
    Op::Put("b", "3"),
    Op::Flush,
    Op::Put("e", "1"),
    Op::Delete("b"),
    Op::Put("a", "4"),
    Op::Commit,
    Op::Put("f", "1"),
];

/// The state after the first `n` puts and deletes of the workload.
fn apply(n: usize) -> State {
    let mut s = State::new();
    for op in WORK.iter().filter(|o| matches!(o, Op::Put(..) | Op::Delete(_))).take(n) {
        match op {
            Op::Put(k, v) => {
                s.insert((*k).into(), v.as_bytes().to_vec());
            }
            Op::Delete(k) => {
                s.remove(*k);
            }
            _ => {}
        }
    }
    s
}

/// How far the workload got: writes returned, writes covered by a commit that returned, and
/// whether a write was in flight.
#[derive(Debug, Default)]
struct Progress {
    acked: usize,
    committed: usize,
    in_flight: bool,
}

fn run(disk: &SimDisk) -> Progress {
    let mut p = Progress::default();
    let Ok(j) = open(disk) else { return p };
    for op in WORK {
        let ok = match op {
            Op::Put(k, v) => {
                p.in_flight = true;
                j.put(k, v.as_bytes().to_vec()) == PutOutcome::Stored
            }
            Op::Delete(k) => {
                p.in_flight = true;
                j.delete(k).is_ok()
            }
            Op::Commit => j.commit().is_ok(),
            Op::Flush => j.flush().is_ok(),
        };
        if !ok {
            return p;
        }
        match op {
            Op::Put(..) | Op::Delete(_) => {
                p.acked += 1;
                p.in_flight = false;
            }
            Op::Commit | Op::Flush => p.committed = p.acked,
        }
    }
    p
}

#[test]
fn a_crash_at_every_point_keeps_a_prefix_never_older_than_the_last_commit() {
    let mut point = 1;
    loop {
        let disk = SimDisk::new();
        disk.crash_at(point);
        let p = run(&disk);
        if !disk.crashed() {
            assert!(point > 60, "the workload reached only {point} points");
            break;
        }
        let attempted = p.acked + usize::from(p.in_flight);
        for crash in [
            Crash::Machine,
            Crash::Process,
            Crash::Torn(3),
            Crash::Torn(12),
            Crash::Torn(40),
        ] {
            let what = format!("crash at op {point} ({crash:?}), {p:?}");
            let after = disk.after(crash);
            let j = open(&after).unwrap_or_else(|e| panic!("{what}: {e}"));
            let got = state(&j);
            // A machine crash keeps some prefix of the writes, never one shorter than the last
            // commit; a process kill keeps every write that returned. A mixture (one key old,
            // another new) is no prefix, and fails.
            let lowest = if crash == Crash::Process { p.acked } else { p.committed };
            let ok = (lowest..=attempted).any(|n| apply(n) == got);
            assert!(
                ok,
                "{what}: {got:?} is no state between {lowest} and {attempted} writes"
            );
            // Recovered, it takes writes: committed, they survive another machine crash; flushed,
            // a clean reopen.
            assert_eq!(j.put("z", b"after".to_vec()), PutOutcome::Stored, "{what}");
            j.commit()
                .unwrap_or_else(|e| panic!("{what}: commit after recovery: {e}"));
            let mut want = got.clone();
            want.insert("z".into(), b"after".to_vec());
            assert_eq!(
                state(&open(&after.after(Crash::Machine)).unwrap()),
                want,
                "{what}: a commit after recovery"
            );
            j.flush()
                .unwrap_or_else(|e| panic!("{what}: flush after recovery: {e}"));
            drop(j);
            let again = state(&open(&after).unwrap());
            assert_eq!(again.get("z").map(Vec::as_slice), Some(b"after".as_slice()), "{what}");
        }
        point += 1;
    }
}

#[test]
fn a_put_is_not_an_fsync_and_a_group_commit_is_one() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    // The journal's first commit also syncs the directory that holds its new name.
    assert!(j.put("usage", b"start".to_vec()).is_stored());
    j.commit().unwrap();
    let before = disk.syncs();
    for i in 0..100 {
        assert_eq!(j.put("usage", format!("tokens {i}").into_bytes()), PutOutcome::Stored);
    }
    assert_eq!(disk.syncs(), before, "a hundred puts, no fsync");
    j.commit().unwrap();
    assert_eq!(disk.syncs(), before + 1, "one group commit, one fsync");
    j.commit().unwrap();
    assert_eq!(disk.syncs(), before + 1, "nothing new, no fsync");
    // Latest wins: one file at the checkpoint.
    j.flush().unwrap();
    assert_eq!(j.get("usage").unwrap(), Some(b"tokens 99".to_vec()));
    let files = disk.list(Path::new("/s/records")).unwrap();
    assert_eq!(files.iter().filter(|n| n.ends_with(".rec")).count(), 1, "{files:?}");
}

#[test]
fn a_torn_tail_spanning_many_unsynced_entries_is_cut_and_reported() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("kept", b"synced".to_vec()).is_stored());
    j.commit().unwrap();
    for i in 0..50 {
        assert!(j.put(&format!("k{i:02}"), vec![b'x'; 200]).is_stored());
    }
    // Each entry is 215 bytes framed. Torn after about three and a half of the fifty unsynced entries.
    let after = disk.after(Crash::Torn(3 * 215 + 100));
    std::mem::forget(j);
    let j = open(&after).unwrap();
    let t = j.recovered().expect("the cut is reported");
    assert!(t.dropped_bytes > 0 && t.dropped_bytes < 215, "{t:?}");
    let got = state(&j);
    assert_eq!(got.keys().cloned().collect::<Vec<_>>(), ["k00", "k01", "k02", "kept"]);
    // Torn at the synced point: all fifty gone, and the cut is many entries long.
    let after = disk.after(Crash::Machine);
    let mut bytes = after.file(Path::new("/s/journal")).unwrap();
    bytes.extend(
        disk.file(Path::new("/s/journal")).unwrap()[bytes.len()..]
            .iter()
            .map(|_| 0),
    );
    after.plant(Path::new("/s/journal"), &bytes);
    let j = open(&after).unwrap();
    let t = j.recovered().expect("reported");
    assert_eq!(t.dropped_bytes, 50 * 215 + 17, "with the mark behind the first: {t:?}");
    assert_eq!(state(&j).keys().cloned().collect::<Vec<_>>(), ["kept"]);
}

#[test]
fn damage_past_the_unsynced_cap_is_refused_not_cut() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("first", b"value".to_vec()).is_stored());
    for i in 0..3 {
        assert_eq!(
            j.put(&format!("big{i}"), vec![b'y'; (MAX_UNSYNCED / 2) as usize]),
            PutOutcome::Stored
        );
    }
    j.commit().unwrap();
    let journal = Path::new("/s/journal");
    let mut bytes = disk.file(journal).unwrap();
    std::mem::forget(j);
    let at = bytes.windows(5).position(|w| w == b"value").unwrap();
    bytes[at] ^= 1;
    let damaged = SimDisk::new();
    damaged.plant(journal, &bytes);
    let Err(e) = open(&damaged) else {
        panic!("acknowledged records were cut off as a torn tail")
    };
    assert!(matches!(e, DiskError::Corrupt { .. }), "{e}");
    assert!(e.to_string().contains("in what was synced"), "{e}");
    assert_eq!(damaged.file(journal).unwrap(), bytes, "left as it is");
    // The twin: the same flip in the last entry, before that was synced, is what a crash leaves.
    let mut tail = disk.file(journal).unwrap();
    tail.truncate(tail.len() - 17);
    let last = tail.len() - 10;
    tail[last] ^= 1;
    let torn = SimDisk::new();
    torn.plant(journal, &tail);
    let j = open(&torn).unwrap();
    assert!(j.recovered().is_some());
    assert_eq!(state(&j).len(), 3, "first, big0, big1");
}

#[test]
fn replaying_the_journal_twice_gives_the_same_records() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    for (k, v) in [("a", "1"), ("b", "1"), ("a", "2"), ("b", "2"), ("a", "3")] {
        assert!(j.put(k, v.as_bytes().to_vec()).is_stored());
    }
    j.delete("b").unwrap();
    j.commit().unwrap();
    let crashed = disk.after(Crash::Machine);
    std::mem::forget(j);
    // Opened (replayed) and crashed again before anything else, twice over.
    let first = open(&crashed).unwrap();
    let s1 = state(&first);
    let again = crashed.after(Crash::Machine);
    std::mem::forget(first);
    let s2 = state(&open(&again).unwrap());
    assert_eq!(s1, s2);
    assert_eq!(s1, State::from([("a".into(), b"3".to_vec())]));
}

#[test]
fn a_deleted_record_stays_deleted_across_a_crash() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("gone", b"v".to_vec()).is_stored());
    j.flush().unwrap();
    assert!(
        disk.list(Path::new("/s/records"))
            .unwrap()
            .iter()
            .any(|n| n.ends_with(".rec")),
        "its file exists"
    );
    assert!(j.delete("gone").unwrap());
    j.commit().unwrap();
    assert_eq!(j.get("gone").unwrap(), None);
    // The file is still there until the next checkpoint; the tombstone hides it.
    let after = disk.after(Crash::Machine);
    std::mem::forget(j);
    let j = open(&after).unwrap();
    assert_eq!(j.get("gone").unwrap(), None, "the tombstone outlives the crash");
    assert_eq!(state(&j), State::new());
    assert!(!j.delete("gone").unwrap(), "deleting it again finds nothing");
}

#[test]
fn the_journal_format_is_read_before_any_checksum() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("a", b"1".to_vec()).is_stored());
    j.commit().unwrap();
    let mut bytes = disk.file(Path::new("/s/journal")).unwrap();
    std::mem::forget(j);
    bytes[4] = 2;
    let later = SimDisk::new();
    later.plant(Path::new("/s/journal"), &bytes);
    let Err(e) = open(&later) else {
        panic!("a later journal format was read")
    };
    assert!(matches!(e, DiskError::UnsupportedFormat { found: 2, .. }), "{e}");
}

#[test]
fn writes_past_the_unsynced_cap_are_synced_so_a_crash_stays_recoverable() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("first", b"v".to_vec()).is_stored());
    j.commit().unwrap();
    // Three entries of 60% of the cap each, with no commit: each past the cap syncs what is
    // before it, so at most one entry is ever unsynced.
    let big = vec![b'b'; (MAX_UNSYNCED * 6 / 10) as usize];
    for k in ["b1", "b2", "b3"] {
        assert_eq!(j.put(k, big.clone()), PutOutcome::Stored);
    }
    // A machine crash tearing the unsynced tail a few bytes in: a torn tail, not damage.
    let after = disk.after(Crash::Torn(5));
    std::mem::forget(j);
    let j = open(&after).unwrap_or_else(|e| panic!("a crash past the cap locked the store: {e}"));
    assert_eq!(state(&j).keys().cloned().collect::<Vec<_>>(), ["b1", "b2", "first"]);
}

/// Bytes a killed process left in the page cache are not
/// durable; the first commit of the next life syncs them, so a machine crash after it keeps them.
#[test]
fn a_commit_after_a_process_kill_syncs_what_the_kill_kept() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert_eq!(j.put("a", b"1".to_vec()), PutOutcome::Stored);
    std::mem::forget(j);
    let killed = disk.after(Crash::Process);
    let j = open(&killed).unwrap();
    let before = killed.syncs();
    j.commit().unwrap();
    assert!(
        killed.syncs() > before,
        "the first commit after a restart syncs the journal it inherited"
    );
    let crashed = killed.after(Crash::Machine);
    std::mem::forget(j);
    assert_eq!(
        open(&crashed).unwrap().get("a").unwrap(),
        Some(b"1".to_vec()),
        "committed, then a machine crash"
    );
}

/// An inherited journal counts as unsynced, so the cap holds across a restart and a
/// torn crash after it leaves a store that opens.
#[test]
fn a_reopened_journal_keeps_the_unsynced_cap() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert_eq!(j.put("a", vec![b'a'; 900 * 1024]), PutOutcome::Stored);
    std::mem::forget(j);
    let killed = disk.after(Crash::Process);
    let j = open(&killed).unwrap();
    let before = killed.syncs();
    assert_eq!(j.put("b", vec![b'z'; 200 * 1024]), PutOutcome::Stored);
    assert!(
        killed.syncs() > before,
        "past the cap with what the last life left: synced first"
    );
    let torn = killed.after(Crash::Torn(5));
    std::mem::forget(j);
    let j = open(&torn).unwrap_or_else(|e| panic!("a torn crash past the cap locked the store: {e}"));
    assert_eq!(j.get("a").unwrap().map(|v| v.len()), Some(900 * 1024));
}

/// A damaged header on a journal holding entries is damage,
/// refused, never emptied as if the header had not been written.
#[test]
fn a_damaged_journal_header_is_refused_not_emptied() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("a", b"1".to_vec()).is_stored());
    j.commit().unwrap();
    let mut bytes = disk.file(Path::new("/s/journal")).unwrap();
    std::mem::forget(j);
    bytes[0] ^= 0xff;
    let damaged = SimDisk::new();
    damaged.plant(Path::new("/s/journal"), &bytes);
    let Err(e) = open(&damaged) else {
        panic!("a journal with a damaged header was emptied")
    };
    assert!(matches!(e, DiskError::Corrupt { .. }), "{e}");
    assert_eq!(damaged.file(Path::new("/s/journal")).unwrap(), bytes, "left as it is");
}

/// Puts from one thread and checkpoints from another never lose the latest value.
#[test]
fn a_put_racing_a_checkpoint_keeps_the_latest_value() {
    let disk = SimDisk::new();
    let j = Arc::new(open(&disk).unwrap());
    let writer = {
        let j = j.clone();
        std::thread::spawn(move || {
            for i in 0..400u32 {
                assert_eq!(
                    j.put(&format!("k{}", i % 7), i.to_le_bytes().to_vec()),
                    PutOutcome::Stored
                );
            }
        })
    };
    for _ in 0..40 {
        j.flush().unwrap();
    }
    writer.join().unwrap();
    j.commit().unwrap();
    let want: State = (393..400u32)
        .map(|i| (format!("k{}", i % 7), i.to_le_bytes().to_vec()))
        .collect();
    assert_eq!(state(&j), want);
    let crashed = disk.after(Crash::Machine);
    assert_eq!(state(&open(&crashed).unwrap()), want, "and after a machine crash");
}

/// The home is two levels deep, a first life killed while making it,
/// then a put and a commit in the next life survive a machine crash.
#[test]
fn a_nested_record_home_made_by_a_killed_life_is_durable_after_a_commit() {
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
        let j = Records::open(
            Home::open_on(Arc::new(killed.clone()), "/a/b", "test").unwrap(),
            Quota::default(),
        )
        .unwrap();
        assert_eq!(j.put("a", b"1".to_vec()), PutOutcome::Stored);
        j.commit().unwrap();
        let crashed = killed.after(Crash::Machine);
        std::mem::forget(j);
        let j = Records::open(
            Home::open_on(Arc::new(crashed), "/a/b", "test").unwrap(),
            Quota::default(),
        )
        .unwrap();
        assert_eq!(
            j.get("a").unwrap(),
            Some(b"1".to_vec()),
            "killed at op {point} of opening the home"
        );
        point += 1;
    }
}

/// A commit failure stays reported while puts are refused, even when a later fsync
/// works.
#[test]
fn a_commit_failure_stays_reported_while_puts_are_refused() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert!(j.put("a", b"1".to_vec()).is_stored());
    j.commit().unwrap();
    assert!(j.put("a", b"2".to_vec()).is_stored());
    disk.fail_at(disk.ops() + 1);
    let first = j.commit();
    assert!(first.is_err(), "the failed fsync is reported");
    assert_eq!(
        j.commit(),
        first,
        "the disk works again, but the journal does not take writes until restarted: still reported"
    );
    assert!(
        matches!(j.put("b", b"1".to_vec()), PutOutcome::Error(_)),
        "puts refused"
    );
}

fn batch(entries: &[(&str, &[u8])]) -> Vec<(String, Vec<u8>)> {
    entries.iter().map(|(k, v)| ((*k).to_owned(), v.to_vec())).collect()
}

/// A batch of several entries, crashed at every operation: afterwards all of it is there or none, and after the answer all.
#[test]
fn a_batch_is_there_whole_or_not_at_all_after_any_crash() {
    // The second one is longer than what may be unsynced, and is announced.
    for size in [10, MAX_UNSYNCED as usize / 2] {
        let values = [vec![b'x'; size], vec![b'y'; size], vec![b'z'; size]];
        let entries = batch(&[("a", &values[0]), ("b", &values[1]), ("c", &values[2])]);
        let before = State::from([("a".into(), b"old".to_vec())]);
        let after: State = entries.iter().cloned().collect();
        let mut point = 1;
        loop {
            let disk = SimDisk::new();
            let j = open(&disk).unwrap();
            assert_eq!(j.put("a", b"old".to_vec()), PutOutcome::Stored);
            j.commit().unwrap();
            disk.crash_at(disk.ops() + point);
            let answer = j.put_batch(entries.clone());
            let synced = answer.is_stored() && j.sync().is_ok();
            let done = !disk.crashed();
            std::mem::forget(j);
            for crash in [
                Crash::Machine,
                Crash::Process,
                Crash::Torn(size + 30),
                Crash::Torn(3 * size),
            ] {
                let what = format!("size {size}, crash {point} ({crash:?})");
                let got = state(&open(&disk.after(crash)).unwrap_or_else(|e| panic!("{what}: {e}")));
                assert!(got == before || got == after, "{what}: {:?}", got.keys());
                if synced || (answer.is_stored() && crash == Crash::Process) {
                    assert_eq!(got, after, "{what}");
                }
            }
            if done {
                break;
            }
            point += 1;
        }
        assert!(point > 1);
    }
}

#[test]
fn of_two_entries_with_one_key_in_a_batch_the_later_counts() {
    let j = open(&SimDisk::new()).unwrap();
    assert_eq!(
        j.put_batch(batch(&[("a", b"1"), ("b", b"1"), ("a", b"2")])),
        PutOutcome::Stored
    );
    assert_eq!(
        state(&j),
        State::from([("a".into(), b"2".to_vec()), ("b".into(), b"1".to_vec())])
    );
}

#[test]
fn a_long_write_is_taken_and_damage_in_it_is_refused_once_it_was_synced() {
    let disk = SimDisk::new();
    let journal = Path::new("/s/journal");
    let j = open(&disk).unwrap();
    let long = vec![b'v'; 4 * MAX_UNSYNCED as usize];
    assert_eq!(j.put("long", long.clone()), PutOutcome::Stored);
    std::mem::forget(j);
    // Durable without a commit, since nothing longer than the bound may stay unsynced.
    let j = open(&disk.after(Crash::Machine)).unwrap();
    assert_eq!(j.get("long").unwrap(), Some(long));
    std::mem::forget(j);
    let mut bytes = disk.file(journal).unwrap();
    bytes[1000] ^= 1;
    // Cut short before its mark reached the disk it is what a crash leaves, longer than what else may be unsynced.
    let torn = SimDisk::new();
    torn.plant(journal, &bytes[..bytes.len() - 17]);
    assert!(open(&torn).unwrap().recovered().unwrap().dropped_bytes > MAX_UNSYNCED);
    let damaged = SimDisk::new();
    damaged.plant(journal, &bytes);
    assert!(matches!(open(&damaged), Err(DiskError::Corrupt { .. })));
    assert_eq!(damaged.file(journal).unwrap(), bytes, "left as it is");
}

#[test]
fn a_write_past_the_quota_is_refused_whole_also_after_a_restart() {
    let disk = SimDisk::new();
    let open = || {
        let quota = Quota {
            max_bytes: Some(20),
            max_keys: Some(3),
        };
        Records::open(Home::open_on(Arc::new(disk.clone()), "/s", "test").unwrap(), quota).unwrap()
    };
    let j = open();
    assert_eq!(j.put("a", vec![0; 9]), PutOutcome::Stored);
    assert_eq!(j.put("b", vec![0; 4]), PutOutcome::Stored); // 15 bytes with the keys
    for restart in ["none", "emptied", "in the journal"] {
        let j = open();
        match restart {
            "none" => {}
            "emptied" => j.flush().unwrap(),
            _ => assert_eq!(j.put("b", vec![1; 4]), PutOutcome::Stored),
        }
        assert_eq!(j.put("a", vec![0; 15]), PutOutcome::Full, "{restart}");
        assert_eq!(
            j.put_batch(batch(&[("a", b"1"), ("c", &[0; 20])])),
            PutOutcome::Full,
            "{restart}"
        );
        assert_eq!(
            j.put_batch(batch(&[("c", b""), ("d", b"")])),
            PutOutcome::Full,
            "{restart}: too many keys"
        );
        assert_eq!(
            state(&j).values().map(Vec::len).collect::<Vec<_>>(),
            [9, 4],
            "{restart}: nothing changed"
        );
        assert_eq!(j.put("a", vec![0; 14]), PutOutcome::Stored, "{restart}: just full");
        assert_eq!(j.put("a", vec![0; 9]), PutOutcome::Stored, "{restart}");
        std::mem::forget(j);
    }
    let j = open();
    assert!(j.delete("a").unwrap());
    assert_eq!(
        j.put("c", vec![0; 14]),
        PutOutcome::Stored,
        "what was removed is free again"
    );
}

#[test]
fn a_key_too_long_for_a_file_name_is_kept_whole() {
    let disk = SimDisk::new();
    let long = |n: usize| format!("{}{n}", "module\0rows/é".repeat(300));
    let j = open(&disk).unwrap();
    for n in 0..3 {
        assert_eq!(j.put(&long(n), vec![n as u8]), PutOutcome::Stored);
    }
    assert_eq!(j.put("short", b"s".to_vec()), PutOutcome::Stored);
    j.flush().unwrap();
    std::mem::forget(j);
    for name in disk.list(Path::new("/s/records")).unwrap() {
        assert!(name.len() <= 255 && name.is_ascii(), "{name}");
    }
    let j = open(&disk.after(Crash::Machine)).unwrap();
    assert_eq!(j.get(&long(1)).unwrap(), Some(vec![1]));
    assert_eq!(j.list(&KeyQuery::prefix("module\0"), 2).unwrap(), [long(0), long(1)]);
    assert!(j.delete(&long(0)).unwrap());
    j.flush().unwrap();
    assert_eq!(j.list(&KeyQuery::all(), 9).unwrap(), [long(1), long(2), "short".into()]);
}

#[test]
fn a_damaged_record_file_is_an_error_and_not_an_absent_record() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert_eq!(j.put("a", b"value".to_vec()), PutOutcome::Stored);
    j.flush().unwrap();
    std::mem::forget(j);
    let path = Path::new("/s/records").join(&disk.list(Path::new("/s/records")).unwrap()[0]);
    let whole = disk.file(&path).unwrap();
    let mut planted: Vec<(&str, Vec<u8>)> = (0..whole.len()).map(|n| ("cut", whole[..n].to_vec())).collect();
    for at in 0..whole.len() {
        let mut bytes = whole.clone();
        bytes[at] ^= 4;
        planted.push(("flipped", bytes));
    }
    for (what, bytes) in planted {
        disk.plant(&path, &bytes);
        let j = open(&disk).unwrap();
        assert!(j.get("a").is_err(), "{what}: {bytes:?}");
        assert!(j.scan(&KeyQuery::all(), 9).is_err(), "{what}: {bytes:?}");
        std::mem::forget(j);
        assert_eq!(disk.file(&path).unwrap(), bytes, "left as it is");
    }
    let mut later = whole;
    later[4] = 2;
    disk.plant(&path, &later);
    assert!(open(&disk).unwrap().get("a").unwrap_err().contains("format 2"));
}

/// A stray file in the directory is no record, and a list opens no file.
#[test]
fn a_list_reads_names_and_a_get_its_own_file() {
    let dir = common::temp_dir("names");
    let disk = common::Counting::default();
    let j = Records::open(
        Home::open_on(Arc::new(disk.clone()), &dir, "test").unwrap(),
        Quota::default(),
    )
    .unwrap();
    assert!(!dir.join("records").exists(), "opening makes nothing");
    for k in ["rows/b", "rows/a", "other"] {
        assert_eq!(j.put(k, k.as_bytes().to_vec()), PutOutcome::Stored);
    }
    j.flush().unwrap();
    std::fs::write(dir.join("records/README"), "no record").unwrap();
    disk.take();
    assert_eq!(j.list(&KeyQuery::prefix("rows/"), 9).unwrap(), ["rows/a", "rows/b"]);
    assert_eq!(j.list(&KeyQuery::prefix("rows/"), 1).unwrap(), ["rows/a"]);
    assert_eq!(disk.take().iter().filter(|(what, _)| *what != "list").count(), 0);
    assert_eq!(j.get("rows/a").unwrap(), Some(b"rows/a".to_vec()));
    assert_eq!(disk.take().len(), 1);
    assert_eq!(j.scan(&KeyQuery::all(), 9).unwrap().len(), 3);
    assert!(!j.delete("absent").unwrap());
    drop(j);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A first life is killed at each operation of emptying its journal into files, which begins with making their directory. What the
/// second life says is durable survives a crash of the machine, and so does what it found.
#[test]
fn files_written_after_a_killed_life_made_their_directory_are_durable() {
    let mut point = 1;
    loop {
        let disk = SimDisk::new();
        let j = open(&disk).unwrap();
        assert_eq!(j.put("a", b"1".to_vec()), PutOutcome::Stored);
        disk.crash_at(disk.ops() + point);
        let done = j.flush().is_ok();
        std::mem::forget(j);
        let killed = disk.after(Crash::Process);
        let j = open(&killed).unwrap();
        assert_eq!(j.put("b", b"2".to_vec()), PutOutcome::Stored);
        j.flush().unwrap();
        std::mem::forget(j);
        let found = state(&open(&killed.after(Crash::Machine)).unwrap());
        let both = State::from([("a".into(), b"1".to_vec()), ("b".into(), b"2".to_vec())]);
        assert_eq!(found, both, "killed at {point}");
        if done {
            assert!(point > 8, "emptying took only {point} operations");
            return;
        }
        point += 1;
    }
}

/// One bit, anywhere in what was committed: it is told, and what comes after it is not cut off. In a journal much shorter than what may
/// be unsynced, where the length of what can't be read says nothing.
#[test]
fn damage_in_what_was_committed_is_refused_wherever_it_is() {
    let journal = Path::new("/s/journal");
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    for (k, v) in [("a", "1"), ("b", "2")] {
        assert_eq!(j.put(k, v.into()), PutOutcome::Stored);
        j.commit().unwrap();
    }
    assert_eq!(j.put_batch(batch(&[("c", b"3"), ("d", b"4")])), PutOutcome::Stored);
    j.commit().unwrap();
    let all = state(&j);
    std::mem::forget(j);
    let whole = disk.file(journal).unwrap();
    let mark = 17;
    for at in 0..whole.len() {
        let mut bytes = whole.clone();
        bytes[at] ^= 0x10;
        let damaged = SimDisk::new();
        damaged.plant(journal, &bytes);
        match open(&damaged) {
            // The last mark holds nothing but what it says of the rest.
            Ok(j) if at >= whole.len() - mark => assert_eq!(state(&j), all, "byte {at}"),
            Ok(j) => panic!("byte {at}: opened with {:?}", state(&j)),
            Err(_) => assert_eq!(damaged.file(journal).unwrap(), bytes, "byte {at}: left as it is"),
        }
    }
}

/// What was not committed may be there in pieces after a crash of the machine, a later one without an earlier one. That is no damage, and
/// the store opens with what was committed.
#[test]
fn pages_written_in_any_order_before_a_crash_do_not_lock_the_store() {
    let journal = Path::new("/s/journal");
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    assert_eq!(j.put("kept", b"1".to_vec()), PutOutcome::Stored);
    j.commit().unwrap();
    let synced = disk.file(journal).unwrap().len();
    for n in 0..20 {
        assert_eq!(j.put(&format!("k{n}"), vec![n; 40]), PutOutcome::Stored);
    }
    std::mem::forget(j);
    let written = disk.file(journal).unwrap();
    for lost in (synced..written.len() - 64).step_by(13) {
        let mut bytes = written.clone();
        bytes[lost..lost + 64].fill(0);
        let crashed = SimDisk::new();
        crashed.plant(journal, &bytes);
        let j = open(&crashed).unwrap_or_else(|e| panic!("a page at {lost} was not written: {e}"));
        assert!(j.recovered().is_some());
        assert_eq!(j.get("kept").unwrap(), Some(b"1".to_vec()));
    }
}

/// The longest key there may be is listed as it was written, and a longer one is refused and not found out later.
#[test]
fn a_key_is_as_long_as_can_be_read_back() {
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    let longest = "k".repeat(2 * funga_trametes::MAX_KEY_BYTES);
    assert_eq!(j.put(&longest, b"1".to_vec()), PutOutcome::Stored);
    assert!(matches!(j.put(&format!("{longest}k"), vec![]), PutOutcome::Error(e) if e.contains("shorter")));
    j.flush().unwrap();
    assert_eq!(j.scan(&KeyQuery::all(), 9).unwrap(), [(longest, b"1".to_vec())]);
}

/// Batches from several threads at once: each is whole, and the last of each thread is what is there, also when it is opened again.
#[test]
fn batches_from_several_threads_do_not_mix() {
    let disk = SimDisk::new();
    let j = Arc::new(open(&disk).unwrap());
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let j = j.clone();
            std::thread::spawn(move || {
                for round in 0..50 {
                    let value = format!("{t} {round}").into_bytes();
                    let entries = (0..4).map(|k| (format!("{t}/{k}"), value.clone())).collect();
                    assert_eq!(j.put_batch(entries), PutOutcome::Stored);
                    let own = j.scan(&KeyQuery::prefix(format!("{t}/")), 9).unwrap();
                    assert!(own.iter().all(|(_, v)| *v == value), "a batch is seen whole");
                    if round % 10 == 0 {
                        j.commit().unwrap();
                    }
                }
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    let all = state(&j);
    assert_eq!(all.len(), 32);
    assert!(all.iter().all(|(k, v)| v.ends_with(b" 49") && v[0] == k.as_bytes()[0]));
    j.commit().unwrap();
    std::mem::forget(j);
    assert_eq!(state(&open(&disk.after(Crash::Machine)).unwrap()), all);
}

/// Behind the mark of the last sync there may be as much as is ever left unsynced. A crash may leave a piece of that mark and zeros, and
/// of the rest anything.
#[test]
fn the_longest_unsynced_write_behind_a_torn_mark_is_cut() {
    let journal = Path::new("/s/journal");
    let disk = SimDisk::new();
    let j = open(&disk).unwrap();
    // With the frame, what kind of change it is, and the key.
    let value = vec![b'x'; MAX_UNSYNCED as usize - 13];
    assert_eq!(j.put("k", value), PutOutcome::Stored);
    std::mem::forget(j);
    let whole = disk.file(journal).unwrap();
    let (mark, write) = (6, 6 + 17);
    assert_eq!(whole.len(), write + MAX_UNSYNCED as usize);
    for (left, other, refused) in [(0, 0, false), (7, 0, false), (7, 0xff, true)] {
        let mut bytes = whole.clone();
        bytes[mark + left..write].fill(other);
        let crashed = SimDisk::new();
        crashed.plant(journal, &bytes);
        match open(&crashed) {
            Ok(j) => assert!(
                !refused && state(&j).is_empty(),
                "{left} bytes of the mark, then {other}"
            ),
            Err(e) => assert!(refused, "{left} bytes of the mark, then {other}: {e}"),
        }
    }
}
