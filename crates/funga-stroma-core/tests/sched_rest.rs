//! At rest the workers sleep; and work behind a busy worker is still found.
//! One test, alone in its process: it counts this process's threads' wake-ups.
use funga_stroma_core::sched::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// How often each worker for modules, the main one and the timer thread have gone to sleep (Linux).
#[cfg(target_os = "linux")]
fn sleeps() -> Vec<(String, u64)> {
    let mut out = Vec::new();
    for t in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let name = std::fs::read_to_string(t.path().join("comm"))
            .unwrap_or_default()
            .trim()
            .to_owned();
        if name.starts_with("sched-module") || name == "sched-main" || name == "sched-timer" {
            let status = std::fs::read_to_string(t.path().join("status")).unwrap_or_default();
            let n = status.lines().find_map(|l| l.strip_prefix("voluntary_ctxt_switches:"));
            out.push((name, n.unwrap().trim().parse().unwrap()));
        }
    }
    out.sort();
    out
}

fn burn(d: Duration) {
    let t = Instant::now();
    while t.elapsed() < d {
        std::hint::spin_loop();
    }
}

#[test]
#[ignore = "measures time: checks/timing.sh"]
fn workers_sleep_at_rest_and_find_what_waits_behind_a_busy_one() {
    for policy in [Policy::Vrt, Policy::Drr, Policy::Fifo] {
        let s = Sched::new(SchedCfg {
            native: 1,
            module: 4,
            main: true,
            policy,
            ..Default::default()
        });
        #[cfg(target_os = "linux")]
        let rest = |when: &str| {
            // A lookout stays for a while (`LOOKS_IN_VAIN`).
            std::thread::sleep(Duration::from_millis(100));
            let before = sleeps();
            assert_eq!(before.len(), 6);
            std::thread::sleep(Duration::from_millis(400));
            for ((name, a), (_, b)) in before.iter().zip(sleeps()) {
                assert!(
                    b - a <= 3,
                    "{policy:?}, {when}: {name} woke {} times in 400 ms of nothing",
                    b - a
                );
            }
        };
        #[cfg(target_os = "linux")]
        rest("at first");

        // A task spawns others on its own worker's queue and then holds that worker: the sleeping ones must take them.
        let mut late = Vec::new();
        for round in 0..60 {
            let took: Arc<Vec<AtomicU64>> = Arc::new((0..5).map(|_| AtomicU64::new(0)).collect());
            let (t, s2, g) = (took.clone(), s.clone(), s.group("others"));
            s.spawn(Class::Module, Some(s.group("holder")), async move {
                let start = Instant::now();
                for i in 0..4 {
                    let t = t.clone();
                    s2.spawn(Class::Module, Some(g.clone()), async move {
                        t[i].store(start.elapsed().as_micros() as u64 + 1, Ordering::Release);
                    })
                    .unwrap();
                }
                burn(Duration::from_millis(20));
                t[4].store(1, Ordering::Release);
            })
            .unwrap();
            let end = Instant::now() + Duration::from_secs(10);
            while took.iter().any(|t| t.load(Ordering::Acquire) == 0) {
                assert!(Instant::now() < end, "{policy:?}: a task was never run");
                std::thread::sleep(Duration::from_micros(200));
            }
            let worst = took.iter().map(|t| t.load(Ordering::Acquire)).max().unwrap();
            if worst > 10_000 {
                late.push((round, worst));
            }
            // Sometimes the workers have gone to sleep for good again, sometimes not quite.
            std::thread::sleep(Duration::from_micros(round * 37 % 3_000));
        }
        // The machine may hold up a round or two; the holder's 20 ms must not be the rule.
        assert!(
            late.len() <= 3,
            "{policy:?}: {} of 60 rounds waited for the busy worker: {late:?}",
            late.len()
        );
        #[cfg(target_os = "linux")]
        rest("after work");

        // The lookout that finds something leaves its post; there must be another while more lies there. The holder
        // puts two behind itself; whoever takes the first is as busy as the holder; the second must not wait for either.
        // Before that it puts one there that is over at once: whoever comes for it stays as the lookout, and the rest sleep
        // on, so that the two find one at the post and wake nobody.
        let mut late = Vec::new();
        for _ in 0..12 {
            let began: Arc<Vec<AtomicU64>> = Arc::new((0..2).map(|_| AtomicU64::new(0)).collect());
            let ended = Arc::new(AtomicU64::new(0));
            let (b, e, s2, g) = (began.clone(), ended.clone(), s.clone(), s.group("pair"));
            s.spawn(Class::Module, Some(s.group("holder")), async move {
                s2.spawn(Class::Module, Some(s2.group("bait")), async {}).unwrap();
                burn(Duration::from_millis(5));
                let start = Instant::now();
                for i in 0..2 {
                    let (b, e) = (b.clone(), e.clone());
                    s2.spawn(Class::Module, Some(g.clone()), async move {
                        b[i].store(start.elapsed().as_micros() as u64 + 1, Ordering::Release);
                        burn(Duration::from_millis(100));
                        e.fetch_add(1, Ordering::Release);
                    })
                    .unwrap();
                }
                burn(Duration::from_millis(100));
                e.fetch_add(1, Ordering::Release);
            })
            .unwrap();
            let end = Instant::now() + Duration::from_secs(20);
            while ended.load(Ordering::Acquire) < 3 {
                assert!(Instant::now() < end, "{policy:?}: a task was never run");
                std::thread::sleep(Duration::from_millis(1));
            }
            let second = began.iter().map(|t| t.load(Ordering::Acquire)).max().unwrap();
            if second > 50_000 {
                late.push(second);
            }
            // All of them asleep for good again.
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            late.len() <= 2,
            "{policy:?}: {} of 12 times the second task waited for a busy worker: {late:?}",
            late.len()
        );
        s.shutdown();
    }
}
