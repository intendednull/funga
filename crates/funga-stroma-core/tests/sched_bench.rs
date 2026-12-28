//! Manual benchmark: modules that wake each other on one worker while other workers are idle,
//! measuring the cost of keeping a lookout for work behind a busy worker. Run in release:
//! `cargo test --release -p funga-stroma-core --test sched_bench -- --ignored --nocapture --test-threads=1`
use funga_stroma_core::sched::*;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Baton {
    here: AtomicBool,
    waker: Mutex<Option<Waker>>,
}
impl Baton {
    fn pass(&self) {
        self.here.store(true, Ordering::Release);
        let w = self.waker.lock().take();
        if let Some(w) = w {
            w.wake();
        }
    }
    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            if self.here.swap(false, Ordering::AcqRel) {
                return Poll::Ready(());
            }
            *self.waker.lock() = Some(cx.waker().clone());
            if self.here.swap(false, Ordering::AcqRel) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// How often the module workers have gone to sleep. One that was woken for nothing goes to sleep once more (Linux; else 0).
fn sleeps() -> u64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    tasks
        .flatten()
        .filter(|t| std::fs::read_to_string(t.path().join("comm")).is_ok_and(|n| n.starts_with("sched-module")))
        .filter_map(|t| std::fs::read_to_string(t.path().join("status")).ok())
        .filter_map(|s| {
            s.lines().find_map(|l| {
                l.strip_prefix("voluntary_ctxt_switches:")
                    .and_then(|n| n.trim().parse::<u64>().ok())
            })
        })
        .sum()
}

/// `pairs` pairs of modules pass a baton to and fro, with `work` at each turn. (messages per second, sleeps per message,
/// the share of the wakes that stayed on the worker)
fn run(pairs: usize, work: Duration) -> (f64, f64, f64) {
    let s = Sched::new(SchedCfg {
        native: 1,
        module: 4,
        main: false,
        wake_preempt: true,
        ..Default::default()
    });
    let stop = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    for p in 0..pairs {
        let (a, b) = (Arc::new(Baton::default()), Arc::new(Baton::default()));
        for (who, mine, other) in [("a", a.clone(), b.clone()), ("b", b, a.clone())] {
            let (stop, count) = (stop.clone(), count.clone());
            let g = s.group(&format!("{who}{p}"));
            s.spawn(Class::Module, Some(g), async move {
                while !stop.load(Ordering::Relaxed) {
                    mine.wait().await;
                    count.fetch_add(1, Ordering::Relaxed);
                    let t = Instant::now();
                    while !work.is_zero() && t.elapsed() < work {
                        std::hint::spin_loop();
                    }
                    other.pass();
                }
            })
            .unwrap();
        }
        a.pass();
    }
    std::thread::sleep(Duration::from_millis(100));
    let (c0, s0, w0, t0) = (
        count.load(Ordering::Relaxed),
        sleeps(),
        s.stats_snapshot(),
        Instant::now(),
    );
    std::thread::sleep(Duration::from_millis(700));
    let (c1, s1, w1, el) = (
        count.load(Ordering::Relaxed),
        sleeps(),
        s.stats_snapshot(),
        t0.elapsed(),
    );
    stop.store(true, Ordering::Relaxed);
    s.shutdown();
    assert!(
        s.wait_ended(Duration::from_secs(10)),
        "its threads must not be counted with the next one's"
    );
    let n = (c1 - c0).max(1) as f64;
    (
        n / el.as_secs_f64(),
        (s1 - s0) as f64 / n,
        (w1.wakes_local - w0.wakes_local) as f64 / n,
    )
}

#[test]
#[ignore = "a measurement, by hand"]
fn modules_that_wake_each_other_on_one_worker() {
    for (pairs, work_us) in [(1, 0), (1, 5), (1, 50), (2, 0), (2, 5)] {
        let mut runs: Vec<_> = (0..5).map(|_| run(pairs, Duration::from_micros(work_us))).collect();
        runs.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (per_s, sleeps, local) = runs[2];
        eprintln!(
            "{pairs} pair(s), {work_us:>2} us a turn: {per_s:>10.0} messages/s (from {:.0} to {:.0}), {sleeps:.4} sleeps a message, {local:.2} on the same worker",
            runs[0].0, runs[4].0
        );
    }
}
