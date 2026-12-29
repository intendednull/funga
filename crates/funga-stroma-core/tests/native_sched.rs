//! Stress tests for the native scheduler modes. The per-worker (`Steal`) mode parks without a
//! timeout, so a lost wake hangs a test rather than showing up as a 1 ms stall.
use funga_stroma_core::sched::{Class, NativeCfg, NativeQueue, Sched, SchedCfg};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

fn modes() -> Vec<(&'static str, NativeCfg)> {
    vec![
        (
            "global",
            NativeCfg {
                queue: NativeQueue::Global,
                ..Default::default()
            },
        ),
        (
            "global-lifo",
            NativeCfg {
                queue: NativeQueue::Global,
                lifo: true,
                ..Default::default()
            },
        ),
        (
            "steal",
            NativeCfg {
                queue: NativeQueue::Steal,
                ..Default::default()
            },
        ),
        (
            "steal-lifo",
            NativeCfg {
                queue: NativeQueue::Steal,
                lifo: true,
                ..Default::default()
            },
        ),
        (
            "steal-stats",
            NativeCfg {
                queue: NativeQueue::Steal,
                stats: true,
                ..Default::default()
            },
        ),
        (
            "steal-lifo-long",
            NativeCfg {
                queue: NativeQueue::Steal,
                lifo: true,
                long_workers: 2,
                ..Default::default()
            },
        ),
    ]
}

fn sched(native: usize, nc: NativeCfg) -> Sched {
    Sched::new(SchedCfg {
        native,
        module: 0,
        main: false,
        native_cfg: nc,
        ..Default::default()
    })
}

fn wait_until(what: &str, bound: Duration, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < bound, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_micros(200));
    }
}

/// A one-slot channel: a value and a waker.
#[derive(Default)]
struct Slot {
    v: Mutex<(Option<u64>, Option<Waker>)>,
}
impl Slot {
    fn put(&self, x: u64) {
        let w = {
            let mut g = self.v.lock().unwrap();
            g.0 = Some(x);
            g.1.take()
        };
        if let Some(w) = w {
            w.wake();
        }
    }
    fn take(self: &Arc<Self>) -> Take {
        Take(self.clone())
    }
}
struct Take(Arc<Slot>);
impl Future for Take {
    type Output = u64;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        let mut g = self.0.v.lock().unwrap();
        if let Some(x) = g.0.take() {
            return Poll::Ready(x);
        }
        g.1 = Some(cx.waker().clone());
        Poll::Pending
    }
}

#[test]
fn ping_pong_chains_complete_in_every_mode() {
    for (name, nc) in modes() {
        for threads in [1usize, 2, 4, 8] {
            let s = sched(threads, nc.clone());
            let done = Arc::new(AtomicUsize::new(0));
            let pairs = 64;
            let rounds = 2_000u64;
            for _ in 0..pairs {
                let (a, b) = (Arc::new(Slot::default()), Arc::new(Slot::default()));
                let (a2, b2, d) = (a.clone(), b.clone(), done.clone());
                s.spawn(Class::Native, None, async move {
                    loop {
                        let x = b2.take().await;
                        if x >= rounds {
                            a2.put(x);
                            break;
                        }
                        a2.put(x + 1);
                    }
                })
                .unwrap();
                s.spawn(Class::Native, None, async move {
                    a.put(0);
                    loop {
                        let x = a.take().await;
                        if x >= rounds {
                            d.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        b.put(x + 1);
                    }
                })
                .unwrap();
            }
            wait_until(&format!("{name}/{threads}: ping-pong"), Duration::from_secs(30), || {
                done.load(Ordering::SeqCst) == pairs
            });
            s.shutdown();
        }
    }
}

#[test]
fn wakes_from_outside_threads_are_never_lost() {
    // Four foreign threads each wake 64 parked tasks, 300 times each, as fast as the tasks consume:
    // every wake must be delivered (a lost one hangs the producer and fails the bound).
    for (name, nc) in modes() {
        let s = sched(4, nc);
        let rounds = 300u64;
        let got = Arc::new(AtomicU64::new(0));
        let mut owned: Vec<Vec<Arc<Slot>>> = vec![vec![]; 4];
        for k in 0..256 {
            let sl = Arc::new(Slot::default());
            let (sl2, got) = (sl.clone(), got.clone());
            s.spawn(Class::Native, None, async move {
                for _ in 0..rounds {
                    let _ = sl2.take().await;
                    got.fetch_add(1, Ordering::SeqCst);
                }
            })
            .unwrap();
            owned[k % 4].push(sl);
        }
        let hs: Vec<_> = owned
            .into_iter()
            .map(|slots| {
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        for sl in &slots {
                            let t0 = Instant::now();
                            // previous value consumed?
                            while sl.v.lock().unwrap().0.is_some() {
                                if t0.elapsed() > Duration::from_secs(10) {
                                    return false;
                                }
                                std::hint::spin_loop();
                            }
                            sl.put(1);
                        }
                    }
                    true
                })
            })
            .collect();
        for h in hs {
            assert!(
                h.join().unwrap(),
                "{name}: a task never consumed its wake (lost wakeup)"
            );
        }
        wait_until(&format!("{name}: external wakes"), Duration::from_secs(30), || {
            got.load(Ordering::SeqCst) == 256 * rounds
        });
        s.shutdown();
    }
}

#[test]
fn work_queued_behind_a_blocked_worker_is_taken_by_another() {
    // A task wakes a second one (into its worker's queue or affinity slot) and then blocks its
    // worker for a long time. Another worker must run the second task meanwhile.
    for (name, nc) in modes() {
        if nc.queue == NativeQueue::Global && nc.lifo {
            continue;
        } // Global + lifo has no stealing of the locality slot.
        let s = sched(4, nc);
        let ran = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let v = Arc::new(Slot::default());
        let (v2, r2) = (v.clone(), ran.clone());
        s.spawn(Class::Native, None, async move {
            let _ = v2.take().await;
            r2.store(true, Ordering::SeqCst);
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let rel = release.clone();
        s.spawn(Class::Native, None, async move {
            v.put(1); // wake the victim from this worker
            let t = Instant::now();
            while !rel.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(10) {
                std::hint::spin_loop();
            }
        })
        .unwrap();
        let t = Instant::now();
        while !ran.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_micros(100));
        }
        let waited = t.elapsed();
        release.store(true, Ordering::SeqCst);
        eprintln!(
            "{name}: victim behind a blocked waker ran after {waited:?} (ran={})",
            ran.load(Ordering::SeqCst)
        );
        // Idle-neighbour rule: asserted in every mode with stealing, including the locality slot.
        assert!(
            ran.load(Ordering::SeqCst),
            "{name}: victim never ran while its waker blocked"
        );
        s.shutdown();
    }
}

/// One worker holds a task in its queue or locality slot and computes for long while the other
/// workers are idle. Idle workers must take the waiting task while the hog computes and then park
/// (a handful of parks, never spinning on work they are not allowed to take).
#[test]
fn idle_workers_never_spin_on_work_they_cannot_take() {
    for (name, nc) in modes() {
        if nc.queue == NativeQueue::Global {
            continue;
        } // the shared queue has no slots or stealing
        let s = sched(4, nc);
        let ran = Arc::new(AtomicBool::new(false));
        let ran_while_hog = Arc::new(AtomicBool::new(false));
        let v = Arc::new(Slot::default());
        let (v2, r2) = (v.clone(), ran.clone());
        s.spawn(Class::Native, None, async move {
            let _ = v2.take().await;
            r2.store(true, Ordering::SeqCst);
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let (parks_before, began) = (s.stats_snapshot().native_parks, Instant::now());
        let (r3, rw) = (ran.clone(), ran_while_hog.clone());
        let hog_done = Arc::new(AtomicBool::new(false));
        let hd = hog_done.clone();
        s.spawn(Class::Native, None, async move {
            v.put(1); // the victim goes to this worker's queue (or its locality slot)
            // Compute until the victim has run. A busy machine can hold back the idle workers for a while.
            let t = Instant::now();
            while !r3.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(5) {
                std::hint::spin_loop();
            }
            rw.store(r3.load(Ordering::SeqCst), Ordering::SeqCst);
            // Then for 50 ms more, with nothing left for the idle workers to take.
            let t = Instant::now();
            while t.elapsed() < Duration::from_millis(50) {
                std::hint::spin_loop();
            }
            hd.store(true, Ordering::SeqCst);
        })
        .unwrap();
        wait_until(&format!("{name}: hog"), Duration::from_secs(10), || {
            hog_done.load(Ordering::SeqCst)
        });
        let parks = s.stats_snapshot().native_parks.saturating_sub(parks_before);
        let took = began.elapsed();
        eprintln!(
            "{name}: parks during a hog of {took:?} with 3 idle workers: {parks}; victim ran during hog: {}",
            ran_while_hog.load(Ordering::SeqCst)
        );
        assert!(
            ran_while_hog.load(Ordering::SeqCst),
            "{name}: the victim waited for the hog's whole poll (idle-neighbour rule broken)"
        );
        // Each idle worker sleeps a few times at most (woken to help, finds nothing, sleeps again).
        let most = 64 * (1 + took.as_millis() as u64 / 100);
        assert!(parks < most, "{name}: idle workers spun ({parks} parks in {took:?})");
        s.shutdown();
    }
}

#[test]
fn long_class_runs_off_the_native_workers() {
    let s = sched(
        1,
        NativeCfg {
            queue: NativeQueue::Steal,
            lifo: true,
            long_workers: 1,
            ..Default::default()
        },
    );
    let release = Arc::new(AtomicBool::new(false));
    let rel = release.clone();
    let seen_long = Arc::new(Mutex::new(None));
    let sl = seen_long.clone();
    s.spawn(Class::Long, None, async move {
        *sl.lock().unwrap() = funga_stroma_core::sched::current_class();
        let t = Instant::now();
        while !rel.load(Ordering::SeqCst) && t.elapsed() < Duration::from_secs(10) {
            std::hint::spin_loop();
        }
    })
    .unwrap();
    // The only native worker stays free while the long task spins.
    let ok = Arc::new(AtomicUsize::new(0));
    for _ in 0..100 {
        let ok = ok.clone();
        s.spawn(Class::Native, None, async move {
            ok.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }
    wait_until("native tasks beside a long task", Duration::from_secs(2), || {
        ok.load(Ordering::SeqCst) == 100
    });
    release.store(true, Ordering::SeqCst);
    wait_until("long task ran", Duration::from_secs(2), || {
        seen_long.lock().unwrap().is_some()
    });
    assert_eq!(*seen_long.lock().unwrap(), Some(Class::Long));
    s.shutdown();
    // Without a long pool, Long work falls back to the native workers (same behaviour, less protection).
    let s = sched(2, NativeCfg::default());
    let c = Arc::new(Mutex::new(None));
    let c2 = c.clone();
    s.spawn(Class::Long, None, async move {
        *c2.lock().unwrap() = funga_stroma_core::sched::current_class();
    })
    .unwrap();
    wait_until("fallback long task", Duration::from_secs(2), || {
        c.lock().unwrap().is_some()
    });
    assert_eq!(*c.lock().unwrap(), Some(Class::Native));
    s.shutdown();
}

#[test]
fn yield_goes_to_the_back_and_others_still_run() {
    // A task that wakes itself (a yield) must not monopolise its worker through the affinity slot.
    for (name, nc) in modes() {
        let s = sched(1, nc);
        let stop = Arc::new(AtomicBool::new(false));
        let st = stop.clone();
        struct YieldForever(Arc<AtomicBool>);
        impl Future for YieldForever {
            type Output = ();
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.0.load(Ordering::SeqCst) {
                    return Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
        s.spawn(Class::Native, None, YieldForever(st)).unwrap();
        let ok = Arc::new(AtomicUsize::new(0));
        for _ in 0..50 {
            let ok = ok.clone();
            s.spawn(Class::Native, None, async move {
                ok.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        }
        wait_until(
            &format!("{name}: others beside a yielding task"),
            Duration::from_secs(5),
            || ok.load(Ordering::SeqCst) == 50,
        );
        stop.store(true, Ordering::SeqCst);
        s.shutdown();
    }
}

#[test]
fn shutdown_under_load_stops_every_thread() {
    for (name, nc) in modes() {
        let s = sched(8, nc);
        let busy = Arc::new(AtomicU64::new(0));
        for _ in 0..512 {
            let (a, b) = (Arc::new(Slot::default()), Arc::new(Slot::default()));
            let (a2, b2, bz) = (a.clone(), b.clone(), busy.clone());
            s.spawn(Class::Native, None, async move {
                loop {
                    let x = b2.take().await;
                    a2.put(x + 1);
                }
            })
            .unwrap();
            s.spawn(Class::Native, None, async move {
                a.put(0);
                loop {
                    let x = a.take().await;
                    bz.fetch_add(1, Ordering::Relaxed);
                    b.put(x + 1);
                }
            })
            .unwrap();
        }
        wait_until(&format!("{name}: load"), Duration::from_secs(5), || {
            busy.load(Ordering::Relaxed) > 100_000
        });
        let t = Instant::now();
        s.shutdown();
        wait_until(&format!("{name}: threads gone"), Duration::from_secs(5), || {
            s.live_threads() == 0
        });
        eprintln!(
            "{name}: all scheduler threads gone {:?} after shutdown under load",
            t.elapsed()
        );
    }
}

/// Nothing is placed on a scheduler that has shut down; the caller gets `SpawnError::Refused`,
/// not `Ok` for a task that never runs.
#[test]
fn spawning_after_shutdown_is_refused() {
    use funga_stroma_core::sched::SpawnError;
    for (name, nc) in modes() {
        let s = sched(2, nc);
        let ran = Arc::new(AtomicBool::new(false));
        s.shutdown();
        wait_until("the workers to exit", Duration::from_secs(10), || s.live_threads() == 0);
        for class in [Class::Native, Class::Long] {
            let r = ran.clone();
            let got = s.spawn(class, None, async move {
                r.store(true, Ordering::SeqCst);
            });
            assert!(
                matches!(got, Err(SpawnError::Refused(_))),
                "{name}/{class:?}: spawn after shutdown was {got:?}"
            );
        }
        assert!(!ran.load(Ordering::SeqCst), "{name}: a task ran after shutdown");
    }
}
