//! Every task is dropped when the scheduler ends, including tasks that other threads start and
//! wake concurrently during shutdown.
use funga_stroma_core::sched::{Class, Sched, SchedCfg};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

struct Counted(Arc<AtomicUsize>);
impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Number of sequential scheduler shutdown rounds (`SCHED_END_ROUNDS`).
#[test]
fn no_task_is_left_when_others_start_and_wake_them_at_the_end() {
    let rounds: usize = std::env::var("SCHED_END_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let mut left = 0;
    for round in 0..rounds {
        let cfg = SchedCfg {
            native: 1,
            module: 0,
            main: false,
            ..SchedCfg::default()
        };
        let s = Sched::new(cfg);
        let alive = Arc::new(AtomicUsize::new(0));
        let wakers: Arc<Mutex<Vec<Waker>>> = Arc::default();
        let start = |s: &Sched, alive: &Arc<AtomicUsize>, wakers: &Arc<Mutex<Vec<Waker>>>| {
            alive.fetch_add(1, Ordering::SeqCst);
            let (c, wakers) = (Counted(alive.clone()), wakers.clone());
            let _ = s.spawn(Class::Native, None, async move {
                let _c = c;
                std::future::poll_fn(|cx| {
                    let mut w = wakers.lock().unwrap();
                    if w.len() < 64 {
                        w.push(cx.waker().clone());
                    }
                    Poll::<()>::Pending
                })
                .await
            });
        };
        for _ in 0..8 {
            start(&s, &alive, &wakers);
        }
        let stop = AtomicBool::new(false);
        std::thread::scope(|t| {
            t.spawn(|| {
                while !stop.load(Ordering::SeqCst) {
                    let all = wakers.lock().unwrap().clone();
                    all.iter().for_each(Waker::wake_by_ref);
                }
            });
            t.spawn(|| {
                while !stop.load(Ordering::SeqCst) {
                    start(&s, &alive, &wakers);
                }
            });
            std::thread::sleep(Duration::from_micros(200 + 37 * (round as u64 % 20)));
            s.shutdown();
            assert!(
                s.wait_ended(Duration::from_secs(10)),
                "round {round}: {} threads",
                s.live_threads()
            );
            stop.store(true, Ordering::SeqCst);
        });
        left += alive.load(Ordering::SeqCst);
    }
    assert_eq!(left, 0, "tasks left in {rounds} ends");
}
