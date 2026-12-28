//! A log's published head follows the disk, also when a write failed or the plugin crashed, and what is kept in memory is what is on
//! the disk.

mod common;

use common::following::*;
use common::{Crash, SimDisk};
use funga_stroma::Runtime;
use funga_trametes::log::{
    DropLog, LogFailure, LogOptions, LogPlugin, NewGeneration, Order, ReadRange, Retention, TailCache,
};
use funga_trametes::{DiskError, Home};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// The batch's frames are synced, the directory sync that acknowledges
/// them fails, and so does the reopen that would publish the head. The plugin repairs the head
/// and the live watcher delivers the durable batch.
#[test]
fn a_durable_batch_with_no_published_head_reaches_a_live_watcher() {
    let disk = SimDisk::new();
    let probe = Probe::new(disk.clone());
    let rt = Runtime::stepped(71);
    let log = plugin(&rt, Arc::new(probe.clone()), opts(20));
    let seen = watch(&rt, log, Take::All, Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(50), 100_000);
    probe.fail_gen_dir_syncs(2, 2);
    assert!(
        append(&rt, &log, "k", &["e1", "e2", "e3"]).is_err(),
        "the append is refused"
    );
    rt.advance_by(Duration::from_secs(2), 1_000_000);
    let direct = Home::open_on(Arc::new(disk.after(Crash::Machine)), "/h", "test")
        .unwrap()
        .log("k", KIND, LogOptions::default())
        .unwrap();
    assert_eq!(direct.head().last, 3, "the batch was durable");
    assert_eq!(entries_of(&seen).0, ["e1", "e2", "e3"]);
}

/// The same on a later append, with the head already published.
#[test]
fn a_stale_published_head_is_repaired_for_a_live_watcher() {
    let probe = Probe::new(SimDisk::new());
    let rt = Runtime::stepped(67);
    let log = plugin(&rt, Arc::new(probe.clone()), opts(20));
    let seen = watch(&rt, log, Take::All, Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(50), 100_000);
    append(&rt, &log, "k", &["e1", "e2", "e3"]).unwrap();
    rt.advance_by(Duration::from_millis(200), 100_000);
    assert_eq!(entries_of(&seen).0, ["e1", "e2", "e3"]);
    probe.fail_syncs(2);
    assert!(append(&rt, &log, "k", &["e4"]).is_err());
    rt.advance_by(Duration::from_secs(2), 1_000_000);
    assert_eq!(entries_of(&seen).0, ["e1", "e2", "e3", "e4"]);
}

/// The first of these two, then a crash in place of the plugin's own actor, which rebuilds its `Local` and so
/// loses what it knew was stale. (The stepped runtime cannot fail a sync handler at its return;
/// this is the same pair of effects: a durable batch with no head, and a lost `Local`.)
/// The new `Local`'s first repair marks every published key suspect, and the watcher delivers.
#[test]
fn a_crash_in_place_after_a_lost_head_still_reaches_the_watcher() {
    let probe = Probe::new(SimDisk::new());
    let rt = Runtime::stepped(73);
    let log = plugin(&rt, Arc::new(probe.clone()), opts(200));
    let seen = watch(&rt, log, Take::All, Duration::from_millis(200));
    rt.advance_by(Duration::from_millis(50), 100_000);
    probe.fail_gen_dir_syncs(2, 2);
    assert!(append(&rt, &log, "k", &["e1", "e2", "e3"]).is_err());
    // Before the first repair tick: crash the plugin at it.
    let fired = crash_the_plugin_once(&rt);
    rt.advance_by(Duration::from_secs(3), 1_000_000);
    assert!(fired.load(Ordering::SeqCst), "the plugin crashed in place");
    assert_eq!(entries_of(&seen).0, ["e1", "e2", "e3"]);
}

/// A fresh `Local` with a few hundred published keys, every head stale: no tick opens more than
/// `repair_per_tick` logs, and every head is repaired.
#[test]
fn stale_heads_are_repaired_in_bounded_pages() {
    let disk = SimDisk::new();
    let probe = Probe::new(disk.clone());
    let rt = Runtime::stepped(79);
    let options = LogOptions {
        watch_retry: Duration::from_secs(1),
        repair_per_tick: 16,
        ..LogOptions::default()
    };
    let log = plugin(&rt, Arc::new(probe.clone()), options);
    let keys: Vec<String> = (0..300).map(|i| format!("key-{i:03}")).collect();
    for k in &keys {
        append(&rt, &log, k, &["x1"]).unwrap();
    }
    // Every log moves on behind the plugin's back: each head it published is now stale.
    let other = Home::open_on(Arc::new(probe.clone()), "/h", "other").unwrap();
    for k in &keys {
        other
            .log(k, KIND, LogOptions::default())
            .unwrap()
            .append_batch(&[b"x2".to_vec()])
            .unwrap();
    }
    let fired = crash_the_plugin_once(&rt);
    rt.advance_by(Duration::from_millis(1_500), 1_000_000);
    assert!(
        fired.load(Ordering::SeqCst),
        "the plugin crashed in place: a fresh Local"
    );
    let mut ticks = 0;
    loop {
        let before = probe.segment_reads.load(Ordering::SeqCst);
        rt.advance_by(Duration::from_secs(1), 10_000_000);
        let opened = probe.segment_reads.load(Ordering::SeqCst) - before;
        assert!(opened <= 16, "tick {ticks} opened {opened} logs");
        ticks += 1;
        let head = log.head;
        let lagging = rt
            .block_on(async move {
                let mut n = 0;
                for (_, h) in head.range_values_limited(.., 1_000).await {
                    n += usize::from(h.last != 2);
                }
                n
            })
            .unwrap();
        if lagging == 0 {
            break;
        }
        assert!(ticks < 25, "{lagging} heads still stale after {ticks} ticks");
    }
    assert!(
        ticks >= 300 / 16,
        "repaired in {ticks} ticks: bounded pages, not all at once"
    );
}

/// A page answered from the tail cache equals the same page read from disk, over a grid of
/// generations, bounds, limits and orders.
#[test]
fn a_page_from_the_cache_equals_the_page_from_disk() {
    let configs = [
        (
            LogOptions {
                segment_bytes: 64,
                ..LogOptions::default()
            },
            TailCache::default(),
            None,
        ),
        (
            LogOptions {
                segment_bytes: 64,
                ..LogOptions::default()
            },
            TailCache {
                per_log_entries: 4,
                ..TailCache::default()
            },
            None,
        ),
        (
            LogOptions {
                segment_bytes: 40,
                retention: Retention {
                    max_entries: Some(6),
                    max_bytes: None,
                },
                ..LogOptions::default()
            },
            TailCache::default(),
            None,
        ),
        (
            LogOptions {
                segment_bytes: 40,
                ..LogOptions::default()
            },
            TailCache::default(),
            Some(6),
        ),
    ];
    for (options, cache, roll_at) in configs {
        let disk = SimDisk::new();
        let home = Home::open_on(Arc::new(disk), "/h", "test").unwrap();
        let rt = Runtime::stepped(41);
        let (_, face) = rt
            .add(
                LogPlugin {
                    home: home.clone(),
                    kind: KIND,
                    options,
                    cache,
                },
                "log",
            )
            .unwrap();
        for i in 0..14usize {
            if roll_at == Some(i) {
                let ng = face.new_generation;
                rt.block_on(async move { ng.ask(NewGeneration { key: "k".into() }).await })
                    .unwrap()
                    .unwrap()
                    .unwrap();
            }
            append(&rt, &face, "k", &[&format!("e{i}")]).unwrap();
        }
        let disk_log = home.log("k", KIND, options).unwrap();
        let mut generations: Vec<Option<u32>> = vec![None];
        generations.extend(disk_log.generations().unwrap().into_iter().map(Some));
        for generation in generations {
            for from in [0u64, 1, 2, 5, 9, 14, 16] {
                for to in [0u64, 3, 9, 14, u64::MAX] {
                    for limit in [0u32, 1, 3, 256] {
                        for order in [Order::Forward, Order::Backward] {
                            let r = ReadRange {
                                key: "k".into(),
                                generation,
                                from,
                                to,
                                limit,
                                bytes: u64::MAX,
                                order,
                                stamps_after: None,
                            };
                            let to_f = face.range;
                            let cached = rt.block_on(async move { to_f.ask(r).await }).unwrap().unwrap();
                            let g = generation.unwrap_or(disk_log.head().generation);
                            let dir = if order == Order::Forward {
                                Order::Forward
                            } else {
                                Order::Backward
                            };
                            let disk_side = disk_log.range(g, from, to, limit as usize, u64::MAX, dir);
                            let same = match (&cached, &disk_side) {
                                (Ok(p), Ok(rows)) => p
                                    .entries
                                    .iter()
                                    .map(|e| (e.position, e.bytes.clone()))
                                    .eq(rows.iter().map(|e| (e.position, e.bytes.clone()))),
                                (
                                    Err(LogFailure::Trimmed { first_kept: a, .. }),
                                    Err(DiskError::Trimmed { first_kept: b }),
                                ) => a == b,
                                (Err(LogFailure::Gone { .. }), Err(DiskError::NoSuchGeneration(_))) => true,
                                _ => false,
                            };
                            assert!(
                                same,
                                "{generation:?} {from}..={to} limit {limit} {order:?}: cache {cached:?}, disk {disk_side:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// A request refused before any write (an empty batch) keeps the log open with its
/// cached tail; only a failure after a write began closes it.
#[test]
fn a_malformed_append_keeps_the_log_open() {
    let rt = Runtime::stepped(89);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    append(&rt, &log, "k", &["e1", "e2"]).unwrap();
    let before = log.stats.get().unwrap().unwrap_or_default();
    assert!(append(&rt, &log, "k", &[]).is_err(), "an empty batch is refused");
    let after = log.stats.get().unwrap().unwrap_or_default();
    assert_eq!(
        (after.open_logs, after.cached_entries),
        (before.open_logs, before.cached_entries),
        "{before:?} -> {after:?}"
    );
    assert_eq!(after.cached_entries, 2);
}

/// Keys no log can have are never suspect, so
/// they cannot hold up a real repair even with one repair a tick.
#[test]
fn invalid_keys_do_not_delay_real_repairs() {
    let probe = Probe::new(SimDisk::new());
    let rt = Runtime::stepped(121);
    let options = LogOptions {
        watch_retry: Duration::from_millis(20),
        repair_per_tick: 1,
        ..LogOptions::default()
    };
    let log = plugin(&rt, Arc::new(probe.clone()), options);
    let seen = watch(&rt, log, Take::All, Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(50), 100_000);
    for i in 0..20usize {
        assert!(append(&rt, &log, &"x".repeat(funga_trametes::MAX_KEY_BYTES + 1 + i), &["z"]).is_err());
    }
    assert!(append(&rt, &log, "", &["z"]).is_err());
    append(&rt, &log, "k", &["e1", "e2", "e3"]).unwrap();
    rt.advance_by(Duration::from_millis(100), 100_000);
    probe.fail_syncs(2);
    assert!(append(&rt, &log, "k", &["e4"]).is_err());
    rt.advance_by(Duration::from_millis(100), 100_000);
    assert_eq!(
        entries_of(&seen).0,
        ["e1", "e2", "e3", "e4"],
        "repaired within a few ticks"
    );
}

/// A repair never publishes an older head than an append that came
/// after the key became suspect, and the head never moves backwards while both run.
#[test]
fn a_repair_never_moves_a_head_backwards() {
    let probe = Probe::new(SimDisk::new());
    let rt = Runtime::stepped(117);
    let log = plugin(&rt, Arc::new(probe.clone()), opts(20));
    let seen = watch(&rt, log, Take::All, Duration::from_millis(20));
    rt.advance_by(Duration::from_millis(50), 100_000);
    append(&rt, &log, "k", &["e1"]).unwrap();
    rt.advance_by(Duration::from_millis(100), 100_000);
    probe.fail_syncs(2);
    assert!(append(&rt, &log, "k", &["e2"]).is_err(), "suspect");
    probe.fail_syncs(0);
    let head = log.head;
    let mut last = 0u64;
    for i in 3..=20u64 {
        append(&rt, &log, "k", &[&format!("e{i}")]).unwrap();
        rt.advance_by(Duration::from_millis(12), 100_000);
        let h = rt
            .block_on(async move { head.get("k".to_string()).await })
            .unwrap()
            .unwrap();
        assert!(h.last >= last, "the head went back: {last} -> {}", h.last);
        last = h.last;
    }
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert_eq!(last, 20);
    assert_eq!(
        entries_of(&seen).0,
        (1..=20).map(|i| format!("e{i}")).collect::<Vec<_>>()
    );
}

/// After a restart every published key is a suspect. To mark 20,000 of them takes one ordinary look, and not the many seconds of
/// going through the list for each. The limit is wide, for a slow machine.
#[test]
fn the_sweep_marks_twenty_thousand_keys_in_one_ordinary_tick() {
    let rt = Runtime::stepped(131);
    let options = LogOptions {
        watch_retry: Duration::from_secs(1),
        ..LogOptions::default()
    };
    let log = plugin(&rt, Arc::new(SimDisk::new()), options);
    // A read publishes a key's head (its log opened, empty): 20,000 published keys.
    for i in 0..20_000 {
        let r = ReadRange {
            key: format!("agent-{i:05}"),
            generation: None,
            from: 1,
            to: 1,
            limit: 1,
            bytes: u64::MAX,
            order: Order::Forward,
            stamps_after: None,
        };
        let to = log.range;
        rt.block_on(async move { to.ask(r).await }).unwrap().unwrap().unwrap();
    }
    let started = std::time::Instant::now();
    rt.advance_by(Duration::from_millis(1_100), 1_000_000);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(4), "the first repair tick took {took:?}");
}

/// A drop answered before anything was removed (a generation already gone, the
/// current one) keeps the log open with its cache.
#[test]
fn a_drop_answered_without_removing_keeps_the_log_open() {
    let rt = Runtime::stepped(137);
    let log = plugin(&rt, Arc::new(SimDisk::new()), opts(20));
    append(&rt, &log, "k", &["e1", "e2"]).unwrap();
    let before = log.stats.get().unwrap().unwrap_or_default();
    let dr = log.drop;
    let gone = rt
        .block_on(async move {
            dr.ask(DropLog {
                key: "k".into(),
                generation: Some(9),
            })
            .await
        })
        .unwrap()
        .unwrap();
    assert!(matches!(gone, Err(LogFailure::Gone { .. })), "{gone:?}");
    let current = rt
        .block_on(async move {
            dr.ask(DropLog {
                key: "k".into(),
                generation: Some(1),
            })
            .await
        })
        .unwrap()
        .unwrap();
    assert!(current.is_err(), "the current generation is not dropped");
    let after = log.stats.get().unwrap().unwrap_or_default();
    assert_eq!(
        (after.open_logs, after.cached_entries),
        (before.open_logs, before.cached_entries),
        "{before:?} -> {after:?}"
    );
    assert_eq!(after.cached_entries, 2);
}

/// Retention fails half-way: a segment's file is gone and the rest is not done. A reader of its entries is told that they were removed,
/// and it is finished with the next append.
#[test]
fn a_reader_is_told_of_what_retention_removed_before_it_failed() {
    let options = LogOptions {
        segment_bytes: 80,
        retention: Retention {
            max_entries: Some(2),
            max_bytes: None,
        },
        ..LogOptions::default()
    };
    let filled = |disk: &SimDisk| {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("k", KIND, options).unwrap();
        for n in 0..4u8 {
            log.append_batch(&[vec![n; 30]]).unwrap();
        }
        log
    };
    let operations = {
        let disk = SimDisk::new();
        let mut log = filled(&disk);
        let before = disk.ops();
        log.append_batch(&[vec![4; 30]]).unwrap();
        disk.ops() - before
    };
    let mut failed_there = 0;
    for n in 1..=operations {
        let disk = SimDisk::new();
        let mut log = filled(&disk);
        disk.fail_at(disk.ops() + n);
        if log.append_batch(&[vec![4; 30]]).is_err() {
            continue; // The append itself: nothing more is taken.
        }
        failed_there += 1;
        let head = log.head();
        let kept = log.range(1, head.first_kept, head.last, 99, u64::MAX, Order::Forward);
        assert_eq!(
            kept.map(|e| e.len() as u64),
            Ok(head.last + 1 - head.first_kept),
            "failure at {n}"
        );
        let removed = log.range(1, 1, 9, 99, u64::MAX, Order::Forward);
        assert!(
            head.first_kept == 1 || matches!(removed, Err(DiskError::Trimmed { .. })),
            "failure at {n}: {removed:?}"
        );
        log.append_batch(&[vec![5; 30]]).unwrap();
        assert!(
            log.head().last + 1 - log.head().first_kept <= 3,
            "failure at {n}: finished by the next append"
        );
    }
    assert!(failed_there >= 2, "retention was never the one to fail");
}
