//! Basic guarantees of the scheduler: worker class isolation, timers, fairness, and preemption.
use funga_stroma_core::sched::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

fn wait(f: impl Fn() -> bool) {
    let t = std::time::Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(10), "timeout");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn tasks_run_on_their_class_only() {
    let s = Sched::new(SchedCfg {
        native: 2,
        module: 2,
        main: true,
        ..Default::default()
    });
    let bad = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    for (class, want) in [
        (Class::Native, Class::Native),
        (Class::Module, Class::Module),
        (Class::Main, Class::Main),
    ] {
        for _ in 0..50 {
            let (b, d) = (bad.clone(), done.clone());
            let g = if class == Class::Module {
                Some(s.group("m"))
            } else {
                None
            };
            s.spawn(class, g, async move {
                if current_class() != Some(want) {
                    b.fetch_add(1, Ordering::Relaxed);
                }
                d.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();
        }
    }
    wait(|| done.load(Ordering::Relaxed) == 150);
    assert_eq!(bad.load(Ordering::Relaxed), 0);
    s.shutdown();
}

#[test]
fn timers_fire_in_order_and_not_early() {
    let s = Sched::new(SchedCfg {
        native: 1,
        module: 0,
        main: false,
        ..Default::default()
    });
    let rt = s.rt();
    let out = Arc::new(parking_lot::Mutex::new(vec![]));
    for ms in [30u64, 10, 20] {
        let (rt2, o) = (rt.clone(), out.clone());
        rt.spawn("t", async move {
            let t0 = rt2.now();
            rt2.sleep(Duration::from_millis(ms)).await;
            let el = rt2.now().since(t0);
            o.lock().push((ms, el));
        });
    }
    wait(|| out.lock().len() == 3);
    let v = out.lock().clone();
    assert_eq!(v.iter().map(|x| x.0).collect::<Vec<_>>(), vec![10, 20, 30]);
    for (ms, el) in v {
        assert!(el >= Duration::from_millis(ms));
    }
    s.shutdown();
}

#[test]
fn vruntime_shares_cpu_between_groups() {
    // Two groups on one module worker, each a task that burns 200 us and yields: equal CPU.
    let s = Sched::new(SchedCfg {
        native: 0,
        module: 1,
        main: false,
        policy: Policy::Vrt,
        ..Default::default()
    });
    let stop = Arc::new(AtomicU64::new(0));
    let gs: Vec<_> = (0..2).map(|i| s.group(&format!("g{i}"))).collect();
    for g in &gs {
        let st = stop.clone();
        s.spawn(Class::Module, Some(g.clone()), async move {
            while st.load(Ordering::Relaxed) == 0 {
                let t = std::time::Instant::now();
                while t.elapsed() < Duration::from_micros(200) {}
                funga_stroma_core::seam::yield_now().await;
            }
        })
        .unwrap();
    }
    std::thread::sleep(Duration::from_millis(300));
    stop.store(1, Ordering::Relaxed);
    let (a, b) = (
        gs[0].cpu_ns.load(Ordering::Relaxed) as f64,
        gs[1].cpu_ns.load(Ordering::Relaxed) as f64,
    );
    assert!((a / b - 1.0).abs() < 0.2, "shares {a} vs {b}");
    s.shutdown();
}

/// Minimal reusable wakeable future for scheduler stress tests.
struct Signal {
    ready: std::sync::atomic::AtomicBool,
    waker: parking_lot::Mutex<Option<std::task::Waker>>,
}
impl Signal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ready: std::sync::atomic::AtomicBool::new(false),
            waker: parking_lot::Mutex::new(None),
        })
    }
    fn trigger(&self) {
        self.ready.store(true, Ordering::Release);
        if let Some(w) = self.waker.lock().take() {
            w.wake();
        }
    }
    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            if self.ready.swap(false, Ordering::AcqRel) {
                return std::task::Poll::Ready(());
            }
            *self.waker.lock() = Some(cx.waker().clone());
            if self.ready.swap(false, Ordering::AcqRel) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await
    }
}

/// Stress test for the wake-preemption ordering race.
///
/// With one module worker running a spinner whose vruntime is ahead of an idle module,
/// waking the idle module triggers `maybe_preempt` -> our preempt hook -> epoch bump.
/// In Wasmtime, `Engine::increment_epoch()` is immediately visible to running guests on
/// other cores before `preempt_hook()` returns. Waiting briefly in the hook for the
/// spinner to observe the epoch bump exercises that exact interleaving: if the epoch is
/// bumped before the waking module is pushed to `mod_q` and `heap_min` is updated,
/// `should_yield()` observes `heap_min == u64::MAX` and returns `false` (stalling the
/// waking module until the next 1 ms periodic tick).
///
/// Two things that are no fault happen on a crowded machine, when a thread is held up in the wrong place. No bump may come,
/// or it comes before the spinner looks: the engines' own ticks are for that, and the test's main thread stands in for them.
/// And a bump may come late, when the idle module has run already: then declining is right, and is not counted.
#[test]
fn wake_preempt_ordering_race() {
    let s = Sched::new(SchedCfg {
        native: 0,
        module: 1,
        main: false,
        main_external: false,
        policy: Policy::Vrt,
        granularity_ns: 20_000,
        wake_credit_ns: 1_000_000,
        slice_ns: 2_000_000,
        affinity: true,
        spin_ns: 0,
        wake_preempt: true,
        native_cfg: funga_stroma_core::sched::NativeCfg::default(),
    });
    let epoch = Arc::new(AtomicU64::new(0));
    let checked_epoch = Arc::new(AtomicU64::new(0));
    let hook_fires = Arc::new(AtomicU64::new(0));
    // The epoch the hook made last (the others are the main thread's).
    let hook_epoch = Arc::new(AtomicU64::new(0));
    {
        let (ep, chk, hf, he) = (
            epoch.clone(),
            checked_epoch.clone(),
            hook_fires.clone(),
            hook_epoch.clone(),
        );
        s.add_preempt_hook(
            1,
            Arc::new(move || {
                hf.fetch_add(1, Ordering::Relaxed);
                // Only one thread bumps the epoch: the hook runs on the main thread, inside `trigger`.
                let target = ep.load(Ordering::Relaxed) + 1;
                he.store(target, Ordering::Release);
                ep.store(target, Ordering::Release);
                // Give the spinner on the module worker a chance to observe the epoch bump
                // immediately (the real interleaving when `increment_epoch()` is visible on
                // another core before `preempt_hook` returns).
                let t = std::time::Instant::now();
                while chk.load(Ordering::Acquire) < target && t.elapsed() < Duration::from_micros(500) {
                    std::hint::spin_loop();
                }
            }),
        );
    }

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let spinner_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let premature_declines = Arc::new(AtomicU64::new(0));
    let idle_sig = Signal::new();
    let idle_done = Arc::new(AtomicU64::new(0));
    let idle_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // The round whose wake is on its way or done.
    let round = Arc::new(AtomicU64::new(0));

    // Idle module: parks on `idle_sig`, signals completion immediately when polled.
    {
        let (sig, done, armed, st) = (idle_sig.clone(), idle_done.clone(), idle_armed.clone(), stop.clone());
        let g = s.group("idle");
        s.spawn(Class::Module, Some(g), async move {
            loop {
                armed.store(true, Ordering::Release);
                sig.wait().await;
                if st.load(Ordering::Acquire) {
                    break;
                }
                done.fetch_add(1, Ordering::Release);
            }
        })
        .unwrap();
    }
    wait(|| idle_armed.load(Ordering::Acquire));

    // Single spinner module: `mod_q` is empty (`heap_min == u64::MAX`) until the idle module
    // is actually pushed. Tightly polls `epoch` just like Wasmtime's JIT backedge check.
    {
        let (ep, chk, st, running, declines) = (
            epoch.clone(),
            checked_epoch.clone(),
            stop.clone(),
            spinner_running.clone(),
            premature_declines.clone(),
        );
        let (he, rd, done) = (hook_epoch.clone(), round.clone(), idle_done.clone());
        let g = s.group("spinner");
        s.spawn(Class::Module, Some(g), async move {
            while !st.load(Ordering::Acquire) {
                running.store(true, Ordering::Release);
                let mut seen = ep.load(Ordering::Acquire);
                let mut miss_at: Option<std::time::Instant> = None;
                loop {
                    if st.load(Ordering::Acquire) {
                        break;
                    }
                    let cur = ep.load(Ordering::Acquire);
                    if cur != seen {
                        seen = cur;
                        let y = should_yield();
                        chk.store(cur, Ordering::Release);
                        if y {
                            break;
                        } else {
                            // The idle module cannot run meanwhile: this one has the only worker.
                            let waits = done.load(Ordering::Acquire) < rd.load(Ordering::Acquire);
                            if waits && he.load(Ordering::Acquire) == cur {
                                declines.fetch_add(1, Ordering::Relaxed);
                            }
                            miss_at.get_or_insert_with(std::time::Instant::now);
                        }
                    }
                    // Safety valve (simulating the 1 ms periodic tick) so the test terminates
                    // promptly if the race occurs.
                    if let Some(t) = miss_at
                        && t.elapsed() >= Duration::from_millis(1)
                    {
                        break;
                    }
                    std::hint::spin_loop();
                }
                running.store(false, Ordering::Release);
                funga_stroma_core::seam::yield_now().await;
            }
        })
        .unwrap();
    }
    wait(|| spinner_running.load(Ordering::Acquire));

    let rounds = 200u64;
    for r in 1..=rounds {
        // Let the spinner advance well past 2 * granularity (40 us) and past the 10 us preempt rate limit.
        let t0 = std::time::Instant::now();
        while t0.elapsed() < Duration::from_micros(120) {
            std::hint::spin_loop();
        }
        round.store(r, Ordering::Release);
        idle_sig.trigger();
        let wait_t = std::time::Instant::now();
        let mut ticked = wait_t;
        while idle_done.load(Ordering::Acquire) < r {
            if ticked.elapsed() >= Duration::from_millis(2) {
                ticked = std::time::Instant::now();
                epoch.fetch_add(1, Ordering::Release);
            }
            assert!(
                wait_t.elapsed() < Duration::from_secs(5),
                "idle module stalled at round {r}"
            );
            std::hint::spin_loop();
        }
    }

    stop.store(true, Ordering::Release);
    idle_sig.trigger();
    s.shutdown();

    let fires = hook_fires.load(Ordering::Relaxed);
    let declines = premature_declines.load(Ordering::Relaxed);
    eprintln!("wake_preempt_ordering_race: fires={fires}, premature_declines={declines}");
    assert!(
        fires >= rounds / 2,
        "preempt hook must fire in the test (fires={fires}, rounds={rounds})"
    );
    assert_eq!(
        declines, 0,
        "wake-preempt ordering race: spinner saw epoch bump before heap_min was updated ({declines} premature declines out of {fires} preempts)"
    );
}

/// Stress test for the missed-wakeup race:
/// 1) Rapid wakes of two tasks while two module workers are parked must wake both workers
///    promptly rather than double-unparking worker 0 and leaving worker 1 asleep for `park_timeout(1 ms)`.
/// 2) Repeated single-worker park/wake collisions must not suffer StoreLoad missed wakeups
///    stalling for `park_timeout(1 ms)`.
#[test]
#[ignore = "measures time: checks/timing.sh"]
fn missed_wakeup_race() {
    // Part 1: two parked module workers woken back-to-back.
    {
        let s = Sched::new(SchedCfg {
            native: 0,
            module: 2,
            main: false,
            policy: Policy::Vrt,
            spin_ns: 0,
            ..Default::default()
        });
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sig_a = Signal::new();
        let sig_b = Signal::new();
        let armed = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicUsize::new(0));
        let start_a_ns = Arc::new(AtomicU64::new(0));
        let start_b_ns = Arc::new(AtomicU64::new(0));
        let base = std::time::Instant::now();

        for (name, sig, start_slot) in [
            ("a", sig_a.clone(), start_a_ns.clone()),
            ("b", sig_b.clone(), start_b_ns.clone()),
        ] {
            let (st, arm, dn) = (stop.clone(), armed.clone(), done.clone());
            let g = s.group(name);
            s.spawn(Class::Module, Some(g), async move {
                arm.fetch_add(1, Ordering::Release);
                loop {
                    sig.wait().await;
                    if st.load(Ordering::Acquire) {
                        break;
                    }
                    start_slot.store(base.elapsed().as_nanos() as u64, Ordering::Release);
                    // Occupy this worker for 3 ms so the other task must run on the second worker.
                    let t = std::time::Instant::now();
                    while t.elapsed() < Duration::from_millis(3) {
                        std::hint::spin_loop();
                    }
                    dn.fetch_add(1, Ordering::Release);
                }
            })
            .unwrap();
        }
        wait(|| armed.load(Ordering::Acquire) == 2);

        let rounds = 40usize;
        let mut slow_us = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            // Brief sleep right after both tasks finish so both workers enter `park_timeout(1 ms)`
            // with ~800-900 us of timeout still remaining.
            std::thread::sleep(Duration::from_micros(120));
            done.store(0, Ordering::Release);
            start_a_ns.store(0, Ordering::Release);
            start_b_ns.store(0, Ordering::Release);
            let t0 = base.elapsed().as_nanos() as u64;
            sig_a.trigger();
            sig_b.trigger();
            wait(|| done.load(Ordering::Acquire) == 2);
            let da = start_a_ns.load(Ordering::Acquire).saturating_sub(t0);
            let db = start_b_ns.load(Ordering::Acquire).saturating_sub(t0);
            slow_us.push(da.max(db) as f64 / 1000.0);
        }

        stop.store(true, Ordering::Release);
        sig_a.trigger();
        sig_b.trigger();
        s.shutdown();

        slow_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let med = slow_us[slow_us.len() / 2];
        let stalls = slow_us.iter().filter(|&&x| x >= 700.0).count();
        eprintln!("missed_wakeup_race (2 workers): median={med:.1} us, stalls>=700us={stalls}/{rounds}");
        assert!(
            med < 250.0,
            "missed-wakeup race (2 workers): second worker stayed parked (median max-start={med:.1} us, stalls>=700us: {stalls}/{rounds}, samples={slow_us:?})"
        );
    }

    // Part 2: single-worker StoreLoad park/wake collision stress (Native + Vrt).
    for (label, native, module) in [("native", 1usize, 0usize), ("vrt", 0, 1)] {
        let s = Sched::new(SchedCfg {
            native,
            module,
            main: false,
            policy: Policy::Vrt,
            spin_ns: 0,
            ..Default::default()
        });
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sig = Signal::new();
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = Arc::new(AtomicU64::new(0));
        {
            let (sig2, dn, arm, st) = (sig.clone(), done.clone(), armed.clone(), stop.clone());
            let (class, grp) = if native > 0 {
                (Class::Native, None)
            } else {
                (Class::Module, Some(s.group("m")))
            };
            s.spawn(class, grp, async move {
                loop {
                    arm.store(true, Ordering::Release);
                    sig2.wait().await;
                    if st.load(Ordering::Acquire) {
                        break;
                    }
                    dn.fetch_add(1, Ordering::Release);
                }
            })
            .unwrap();
        }
        wait(|| armed.load(Ordering::Acquire));

        let mut stalls_1ms = 0usize;
        let iters = 20_000u64;
        for i in 1..=iters {
            let spins = i % 32;
            for _ in 0..spins {
                std::hint::spin_loop();
            }
            let t0 = std::time::Instant::now();
            sig.trigger();
            while done.load(Ordering::Acquire) < i {
                std::hint::spin_loop();
            }
            let us = t0.elapsed().as_micros();
            if (900..=1500).contains(&us) {
                stalls_1ms += 1;
            }
        }
        stop.store(true, Ordering::Release);
        sig.trigger();
        s.shutdown();

        eprintln!("missed_wakeup_race (1-worker {label}): 900..1500us={stalls_1ms} out of {iters}");
        assert!(
            stalls_1ms < 100,
            "missed-wakeup StoreLoad stress ({label}): {stalls_1ms} ~1ms stalls out of {iters}"
        );
    }
}

/// Verify per-victim targeted wake preemption: with two busy workers running two groups on
/// distinct preemption targets (`heavy` far ahead in vruntime, `light` behind), waking an idle
/// module bumps only `heavy`'s target — never `light`'s target (but for a moment when the machine holds `heavy` up) and never the global fallback hook.
#[test]
fn targeted_wake_preempt_only_bumps_victim() {
    let s = Sched::new(SchedCfg {
        native: 0,
        module: 2,
        main: false,
        main_external: false,
        policy: Policy::Vrt,
        granularity_ns: 20_000,
        wake_credit_ns: 1_000_000,
        slice_ns: 2_000_000,
        affinity: true,
        spin_ns: 0,
        wake_preempt: true,
        native_cfg: funga_stroma_core::sched::NativeCfg::default(),
    });
    let hits_heavy = Arc::new(AtomicU64::new(0));
    let hits_light = Arc::new(AtomicU64::new(0));
    let hits_global = Arc::new(AtomicU64::new(0));

    let tid_heavy = {
        let h = hits_heavy.clone();
        s.register_preempt_target(
            101,
            Arc::new(move || {
                h.fetch_add(1, Ordering::Release);
            }),
        )
    };
    let tid_light = {
        let h = hits_light.clone();
        s.register_preempt_target(
            102,
            Arc::new(move || {
                h.fetch_add(1, Ordering::Release);
            }),
        )
    };
    {
        let h = hits_global.clone();
        s.add_preempt_hook(
            999,
            Arc::new(move || {
                h.fetch_add(1, Ordering::Release);
            }),
        );
    }

    // Weight `heavy` low (128) and `light` high (8192) so `heavy`'s projected vruntime is always
    // far ahead of `light`'s while both occupy the 2 module workers.
    s.set_weight("heavy", 128);
    s.set_weight("light", 8192);

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let heavy_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let light_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let idle_sig = Signal::new();
    let idle_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let idle_done = Arc::new(AtomicU64::new(0));

    // Idle module waiting on `idle_sig`.
    {
        let (sig, armed, done, st) = (idle_sig.clone(), idle_armed.clone(), idle_done.clone(), stop.clone());
        let tid_idle = s.register_preempt_target(103, Arc::new(|| {}));
        s.spawn_module_with_target("idle", tid_idle, async move {
            loop {
                armed.store(true, Ordering::Release);
                sig.wait().await;
                if st.load(Ordering::Acquire) {
                    break;
                }
                done.fetch_add(1, Ordering::Release);
            }
        })
        .unwrap();
    }
    wait(|| idle_armed.load(Ordering::Acquire));

    // Heavy spinner watching `hits_heavy`.
    {
        let (hh, st, running) = (hits_heavy.clone(), stop.clone(), heavy_running.clone());
        s.spawn_module_with_target("heavy", tid_heavy, async move {
            while !st.load(Ordering::Acquire) {
                running.store(true, Ordering::Release);
                let mut seen = hh.load(Ordering::Acquire);
                let t0 = std::time::Instant::now();
                while !st.load(Ordering::Acquire) {
                    let cur = hh.load(Ordering::Acquire);
                    if cur != seen {
                        seen = cur;
                        if should_yield() {
                            break;
                        }
                    }
                    if t0.elapsed() >= Duration::from_millis(1) {
                        break;
                    }
                    std::hint::spin_loop();
                }
                funga_stroma_core::seam::yield_now().await;
            }
        })
        .unwrap();
    }

    // Light busy module occupying the second worker, with a separate target `tid_light`.
    {
        let (hl, st, running) = (hits_light.clone(), stop.clone(), light_running.clone());
        s.spawn_module_with_target("light", tid_light, async move {
            while !st.load(Ordering::Acquire) {
                running.store(true, Ordering::Release);
                let mut seen = hl.load(Ordering::Acquire);
                let t0 = std::time::Instant::now();
                while !st.load(Ordering::Acquire) {
                    let cur = hl.load(Ordering::Acquire);
                    if cur != seen {
                        seen = cur;
                        if should_yield() {
                            break;
                        }
                    }
                    if t0.elapsed() >= Duration::from_millis(1) {
                        break;
                    }
                    std::hint::spin_loop();
                }
                funga_stroma_core::seam::yield_now().await;
            }
        })
        .unwrap();
    }

    wait(|| heavy_running.load(Ordering::Acquire) && light_running.load(Ordering::Acquire));
    // Let heavy accumulate vruntime ahead of light.
    std::thread::sleep(Duration::from_millis(3));
    let light_before = hits_light.load(Ordering::Acquire);
    let heavy_before = hits_heavy.load(Ordering::Acquire);

    let rounds = 80u64;
    for r in 1..=rounds {
        let t0 = std::time::Instant::now();
        while t0.elapsed() < Duration::from_micros(150) {
            std::hint::spin_loop();
        }
        idle_sig.trigger();
        let wt = std::time::Instant::now();
        while idle_done.load(Ordering::Acquire) < r {
            assert!(wt.elapsed() < Duration::from_secs(5), "idle stalled at round {r}");
            std::hint::spin_loop();
        }
    }

    // Counted before the end: a shutdown preempts every module that still runs, through all hooks.
    let d_heavy = hits_heavy.load(Ordering::Acquire).saturating_sub(heavy_before);
    let d_light = hits_light.load(Ordering::Acquire).saturating_sub(light_before);
    let global = hits_global.load(Ordering::Acquire);
    stop.store(true, Ordering::Release);
    idle_sig.trigger();
    s.shutdown();

    eprintln!("targeted_wake_preempt: heavy_hits={d_heavy}, light_hits={d_light}, global_hits={global}");
    assert!(
        d_heavy >= rounds / 2,
        "heavy victim should be preempted (got {d_heavy}/{rounds})"
    );
    // While the machine holds `heavy` up, `light` can be ahead for a moment; it must not be the rule.
    assert!(
        d_light * 10 <= rounds,
        "the other module was preempted too ({d_light} of {rounds})"
    );
    assert_eq!(
        global, 0,
        "global fallback preempt hook must not fire when targets are set (got {global})"
    );
}

#[test]
fn main_external_runs_on_caller_thread_with_budget_and_wake() {
    let s = Sched::new(SchedCfg {
        native: 1,
        module: 0,
        main: true,
        main_external: true,
        ..Default::default()
    });
    let wakes = Arc::new(AtomicUsize::new(0));
    {
        let w = wakes.clone();
        s.set_main_wake(Arc::new(move || {
            w.fetch_add(1, Ordering::SeqCst);
        }))
        .unwrap();
    }
    let caller_tid = std::thread::current().id();
    let seen = Arc::new(parking_lot::Mutex::new(Vec::<(
        usize,
        Option<Class>,
        std::thread::ThreadId,
    )>::new()));
    // Spawn 10 tasks on Class::Main; each sleeps 2 ms so a 5 ms budget must split across pumps.
    for i in 0..10 {
        let sn = seen.clone();
        s.spawn(Class::Main, None, async move {
            sn.lock().push((i, current_class(), std::thread::current().id()));
            std::thread::sleep(Duration::from_millis(2));
        })
        .unwrap();
    }
    assert!(
        wakes.load(Ordering::SeqCst) >= 1,
        "main_wake callback must fire when Class::Main task enqueued"
    );
    // Also spawn a !Send task via spawn_main_local using Rc<Cell<u32>>.
    let local_counter = std::rc::Rc::new(std::cell::Cell::new(0u32));
    {
        let lc = local_counter.clone();
        s.spawn_main_local(async move {
            assert_eq!(current_class(), Some(Class::Main));
            lc.set(lc.get() + 42);
        })
        .unwrap();
    }
    let st1 = s.pump_main(Duration::from_millis(5));
    assert!(
        st1.tasks_run >= 1 && st1.tasks_run < 11,
        "budget must bound first pump: {st1:?}"
    );
    assert!(
        st1.hit_budget && st1.remaining > 0,
        "expected remaining tasks after budget: {st1:?}"
    );

    let mut pumps = 1;
    while s.main_pending() > 0 {
        let st = s.pump_main(Duration::from_millis(10));
        pumps += 1;
        assert!(pumps < 50, "too many pumps: {st:?}");
    }
    assert_eq!(s.main_thread_id(), Some(caller_tid));
    assert_eq!(local_counter.get(), 42);
    let sn = seen.lock();
    assert_eq!(sn.len(), 10);
    for (i, cls, tid) in sn.iter() {
        assert_eq!(*cls, Some(Class::Main), "task {i} ran on wrong class");
        assert_eq!(*tid, caller_tid, "task {i} did not run on caller OS main thread");
    }
    s.drain_main_on_shutdown();
    s.shutdown();
}

#[test]
fn spawn_with_zero_workers_returns_err() {
    let s = Sched::new(SchedCfg {
        native: 0,
        module: 0,
        main: false,
        ..Default::default()
    });
    assert_eq!(
        s.spawn(Class::Native, None, async {}),
        Err(SpawnError::NoWorkers(Class::Native))
    );
    assert_eq!(
        s.spawn(Class::Module, None, async {}),
        Err(SpawnError::NoWorkers(Class::Module))
    );
    assert_eq!(
        s.spawn(Class::Main, None, async {}),
        Err(SpawnError::NoWorkers(Class::Main))
    );
    assert!(matches!(
        s.spawn_module("m", async {}),
        Err(SpawnError::NoWorkers(Class::Module))
    ));
    assert_eq!(s.spawn_main_local(async {}), Err(SpawnError::MainNotExternal));
    assert_eq!(s.set_main_wake(Arc::new(|| {})), Err(SpawnError::MainNotExternal));
    s.shutdown();
}
