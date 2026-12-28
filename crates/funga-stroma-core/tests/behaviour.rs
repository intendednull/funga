//! Core behaviour, all through the runtime (the test only sends, waits and looks).
//! Every concurrency test runs on the seeded test provider; several across many seeds.
use funga_stroma_core::func::*;
use funga_stroma_core::rt_test::{TestExec, test_rt};
use funga_stroma_core::system::ChildFailed;
use funga_stroma_core::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub struct Num(pub i64);
#[derive(Debug, Clone, PartialEq)]
pub struct Other(pub i64);
#[derive(Debug)]
pub struct Q(pub i64);
#[derive(Debug)]
pub struct Poison(pub i64);
#[derive(Debug)]
pub struct Ev(pub u64); // not Clone: events need not be clonable
#[derive(Debug)]
pub struct Slow(pub u64, pub u64); // (value, delay ms)
kind!(state Num, "b/Num@1", key = u32);
kind!(state Other, "b/Other@1", key = u32);
kind!(request Q, "b/Q@1", key = u32, reply = i64);
kind!(request Poison, "b/Poison@1", key = (), reply = i64);
kind!(event Ev, "b/Ev@1", key = ());
kind!(request Slow, "b/Slow@1", key = (), reply = u64);

fn sys(seed: u64) -> (System, Rt, TestExec) {
    let (rt, ex) = test_rt(seed);
    (System::new(rt.clone()), rt, ex)
}
fn ask<T: RequestKind>(ex: &mut TestExec, rt: &Rt, r: &ReqRef<T>, m: T) -> Result<T::Reply, CallError>
where
    T::Reply: Send,
{
    let r = r.clone();
    ex.block_on(rt, async move { r.ask(m, None).await }).expect("finished")
}
use funga_stroma_core::kind::RequestKind;

// Statuses and handles
fn double(q: In<Q>) -> i64 {
    q.0 * 2
}

#[test]
fn slot_statuses_follow_the_occupant() {
    let (sys, rt, mut ex) = sys(1);
    let r = sys.request::<Q>(1);
    assert_eq!(r.status(), Status::Empty);
    let h = sys.actor("double").spawn(double, (r.clone(),)).unwrap();
    assert_eq!(r.status(), Status::Starting, "set by spawn");
    ex.run_until_idle(100);
    assert_eq!(r.status(), Status::Ready, "set when the task runs");
    assert_eq!(ask(&mut ex, &rt, &r, Q(21)), Ok(42));
    let h2 = h.clone();
    ex.block_on(&rt, async move {
        h2.stop().await;
    });
    assert_eq!(r.status(), Status::Stopped);
    let tr = r.core.transitions.lock().clone();
    assert_eq!(
        tr,
        vec![
            Status::Empty,
            Status::Starting,
            Status::Ready,
            Status::Stopping,
            Status::Stopped
        ]
    );
    // A new occupant: same slot, same handle.
    sys.actor("double2").spawn(double, (r.clone(),)).unwrap();
    ex.run_until_idle(100);
    assert_eq!(ask(&mut ex, &rt, &r, Q(5)), Ok(10));
    sys.remove_slot(&r.core, "owner gone");
    assert!(matches!(r.status(), Status::Gone(_)));
    assert!(
        matches!(r.call(Q(1)), Err(CallError::Gone(_))),
        "handles outliving their slot report gone"
    );
}

#[test]
fn messages_to_empty_slot_wait_and_the_bound_holds() {
    let (sys, rt, mut ex) = sys(2);
    let r = sys.request_in::<Q>(sys.root, Visibility::Exported, 7, 4, Overload::TellSender);
    // No occupant: messages wait in the mailbox.
    let rx: Vec<_> = (0..4).map(|i| r.call(Q(i)).unwrap()).collect();
    // The waiting mailbox is full: the sender is told, not made to wait.
    assert_eq!(r.call(Q(99)).err(), Some(CallError::Full));
    // With a deadline and nothing to answer: fails at the deadline (virtual time).
    let r2 = r.clone();
    let t0 = rt.now();
    let rt2 = rt.clone();
    let dl = ex
        .block_on(&rt, async move {
            // make room first so this one is accepted, then no server: deadline
            let _ = r2.mb.try_recv();
            let v = r2.ask(Q(5), Some(Duration::from_millis(250))).await;
            (v, rt2.now())
        })
        .unwrap();
    assert_eq!(dl.0, Err(CallError::Deadline));
    assert!(dl.1.since(t0) >= Duration::from_millis(250));
    // An occupant arrives: the waiting messages are delivered.
    sys.actor("late").spawn(double, (r.clone(),)).unwrap();
    let got = ex
        .block_on(&rt, async move {
            let mut v = vec![];
            for x in rx.into_iter().skip(1) {
                v.push(x.await);
            }
            v
        })
        .unwrap();
    assert_eq!(got, vec![Ok(2), Ok(4), Ok(6)]);
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

// Overload on every kind
#[test]
fn request_overload_strategies_all_report() {
    for strat in [
        Overload::TellSender,
        Overload::DropOldest,
        Overload::NewestPerKey,
        Overload::Wait,
    ] {
        let (sys, rt, mut ex) = sys(3);
        let r = sys.request_in::<Q>(sys.root, Visibility::Exported, 1, 4, strat);
        let mut rxs = vec![];
        let mut refused = 0;
        for i in 0..10 {
            match r.call_keyed(Q(i), Some((i % 2) as u64)) {
                Ok(rx) => rxs.push(rx),
                Err(_) => refused += 1,
            }
        }
        sys.actor("srv").spawn(double, (r.clone(),)).unwrap();
        let res = ex
            .block_on(&rt, async move {
                let mut v = vec![];
                for x in rxs {
                    v.push(x.await);
                }
                v
            })
            .unwrap();
        let ok = res.iter().filter(|x| x.is_ok()).count();
        let dropped = res
            .iter()
            .filter(|x| matches!(x, Err(CallError::DroppedOldest) | Err(CallError::Superseded)))
            .count();
        assert_eq!(
            ok + dropped + refused,
            10,
            "{strat:?}: every request answered or reported"
        );
        match strat {
            Overload::TellSender | Overload::Wait => {
                assert_eq!((ok, refused), (4, 6), "{strat:?}");
            }
            Overload::DropOldest => {
                assert_eq!((ok, dropped), (4, 6));
            }
            Overload::NewestPerKey => {
                assert_eq!(ok, 2, "one per key survives");
                assert_eq!(dropped, 8);
            }
        }
        assert!(
            sys.check_invariants().is_empty(),
            "{strat:?} {:?}",
            sys.check_invariants()
        );
    }
}

#[test]
fn wait_strategy_sender_waits_for_space() {
    let (sys, rt, mut ex) = sys(4);
    let r = sys.request_in::<Q>(sys.root, Visibility::Exported, 2, 2, Overload::Wait);
    sys.actor("srv").spawn(double, (r.clone(),)).unwrap();
    let r2 = r.clone();
    let out = ex
        .block_on(&rt, async move {
            let mut v = vec![];
            for i in 0..20 {
                v.push(r2.call_wait(Q(i)).await);
            }
            v
        })
        .unwrap();
    assert!(out.iter().all(|x| x.is_ok()));
    assert_eq!(r.mb.stats.refused_full.load(Ordering::Relaxed), 0);
}

#[test]
fn one_way_drops_are_reported_not_silent() {
    let (sys, _rt, mut ex) = sys(5);
    let r = sys
        .request_in::<Q>(sys.root, Visibility::Exported, 3, 2, Overload::DropOldest)
        .as_sender(42);
    for i in 0..5 {
        r.try_send(Q(i)).unwrap();
    }
    assert_eq!(r.my_dropped(), 3, "per-sender drop counter");
    assert_eq!(r.mb.dead_letters.lock().len(), 3, "dead-letter log");
    let tell = sys.request_in::<Q>(sys.root, Visibility::Exported, 4, 1, Overload::TellSender);
    tell.try_send(Q(1)).unwrap();
    assert_eq!(
        tell.try_send(Q(2)),
        Err(CallError::Full),
        "refusal reported synchronously"
    );
    sys.actor("srv3").spawn(double, (r.clone(),)).unwrap();
    sys.actor("srv4").spawn(double, (tell.clone(),)).unwrap();
    ex.run_until_idle(10_000);
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
    // Fault injection: switch off drop reporting; the invariant check must catch the loss.
    sys.ledger.tell_dropped.store(false, Ordering::SeqCst);
    let r5 = sys.request_in::<Q>(sys.root, Visibility::Exported, 5, 1, Overload::DropOldest);
    r5.try_send(Q(1)).unwrap();
    r5.try_send(Q(2)).unwrap();
    let inv = sys.check_invariants();
    sys.ledger.tell_dropped.store(true, Ordering::SeqCst);
    assert!(
        inv.iter().any(|s| s.contains("lost silently")),
        "control must fail: {inv:?}"
    );
}

#[derive(Clone, Default)]
struct Seen(Arc<parking_lot::Mutex<Vec<(u64, u64)>>>);
#[test]
fn events_slow_reader_misses_oldest_and_is_told() {
    let (sys, _rt, mut ex) = sys(6);
    let ev = sys.event::<Ev>(());
    let seen = Seen::default();
    let s2 = seen.clone();
    sys.actor("reader")
        .spawn(
            move |e: In<Ev>| {
                s2.0.lock().push((e.0, e.missed));
            },
            (ev.buffer(4, EventOverload::DropOldest),),
        )
        .unwrap();
    ex.run_until_idle(100);
    let out = sys.produce_event(&ev, 1).unwrap();
    let mut rep = vec![];
    for i in 0..10 {
        rep.push(out.emit(Ev(i)));
    } // producer never waits
    ex.run_until_idle(1000);
    let v = seen.0.lock().clone();
    assert_eq!(
        v.iter().map(|x| x.0).collect::<Vec<_>>(),
        vec![6, 7, 8, 9],
        "kept the newest"
    );
    assert_eq!(v[0].1, 6, "told how many it missed");
    assert_eq!(rep.iter().map(|r| r.pushed_out_oldest).sum::<u32>(), 6);
    // RejectNew: the producer's report says who refused.
    let ev2 = sys.event::<Ev>(());
    let _sub = ev2.chan.subscribe(2, EventOverload::RejectNew);
    let reps: Vec<_> = (0..4).map(|i| ev2.chan.emit(Ev(i), None)).collect();
    assert_eq!(reps.iter().map(|r| r.rejected).sum::<u32>(), 2);
}

#[test]
fn event_wait_strategy_slows_the_producer() {
    let (sys, rt, mut ex) = sys(7);
    let ev = sys.event::<Ev>(());
    let n = Arc::new(AtomicU64::new(0));
    let n2 = n.clone();
    sys.actor("reader")
        .spawn(
            move |_e: In<Ev>| {
                n2.fetch_add(1, Ordering::SeqCst);
            },
            (ev.buffer(2, EventOverload::Wait),),
        )
        .unwrap();
    ex.run_until_idle(100);
    let ch = ev.chan.clone();
    ex.block_on(&rt, async move {
        for i in 0..50 {
            ch.emit_wait(Ev(i), None).await;
        }
    });
    ex.run_until_idle(1000);
    assert_eq!(n.load(Ordering::SeqCst), 50, "nothing dropped under wait");
}

// State
#[derive(Debug, PartialEq)]
pub struct Big(pub Vec<u8>);
pub static CLONES: AtomicU64 = AtomicU64::new(0);
impl Clone for Big {
    fn clone(&self) -> Self {
        CLONES.fetch_add(1, Ordering::SeqCst);
        Big(self.0.clone())
    }
}
kind!(state Big, "b/Big@1", key = ());
#[derive(Debug)]
pub struct BigShared(pub Vec<u8>); // not Clone
kind!(state BigShared, "b/BigShared@1", key = (), backing = Shared);

#[test]
fn state_copies_only_when_a_reader_holds() {
    let (sys, _rt, _ex) = sys(8);
    let r = sys.state::<Big>(());
    let w = sys.produce_state(&r, 1).unwrap();
    w.publish(Big(vec![0; 1 << 20]));
    CLONES.store(0, Ordering::SeqCst);
    for _ in 0..50 {
        w.modify(|b| b.0[0] += 1);
    }
    assert_eq!(CLONES.load(Ordering::SeqCst), 0, "no reader holding: changed in place");
    assert_eq!(r.read(|b| b.0[0]).unwrap(), Some(50), "scoped read");
    let held = r.snapshot().unwrap(); // a reader holds a snapshot across a write
    w.modify(|b| b.0[0] += 1);
    assert_eq!(CLONES.load(Ordering::SeqCst), 1, "one copy while held");
    assert_eq!(held.0[0], 50, "the holder keeps its generation");
    drop(held);
    w.modify(|b| b.0[0] += 1);
    assert_eq!(CLONES.load(Ordering::SeqCst), 1, "back to in place");
    // Shared backing: never cloned (the type is not even Clone), scoped reads only.
    let s = sys.state::<BigShared>(());
    let sw = sys.produce_state(&s, 2).unwrap();
    sw.publish(BigShared(vec![0; 1 << 20]));
    for _ in 0..50 {
        sw.modify(|b| b.0[1] += 1);
    }
    assert_eq!(s.read(|b| b.0[1]).unwrap(), Some(50));
    assert!(
        r.meta().unwrap().version > 1 && s.meta().unwrap().at.0 > 0,
        "system-set version and time stamp"
    );
    assert_eq!(
        sys.state::<Num>(9).read(|n| n.0).unwrap(),
        None,
        "empty until first written (no fake default)"
    );
}

fn sum(i: In<Num>, o: Dep<Other>) -> Other {
    Other(i.0 + o.0)
}

#[test]
fn state_trigger_coalesces_to_latest() {
    let (sys, _rt, mut ex) = sys(9);
    let a = sys.state::<Num>(1);
    let b = sys.state::<Other>(1);
    let c = sys.state::<Other>(2);
    sys.actor("sum")
        .spawn_to(sum, (a.clone(), b.clone()), c.clone())
        .unwrap();
    let wa = sys.produce_state(&a, 900).unwrap();
    let wb = sys.produce_state(&b, 901).unwrap();
    wb.publish(Other(100));
    for i in 0..5 {
        wa.publish(Num(i));
    }
    let h = sys.actor_rec(sys.declarations().len() as u64).is_none();
    let _ = h;
    ex.run_until_idle(1000);
    assert_eq!(c.read(|x| x.0).unwrap(), Some(104));
}

// Failure and restarts
fn poison(p: In<Poison>, mut n: Local<i64>) -> i64 {
    *n += 1;
    if p.0 == 13 {
        panic!("poison");
    }
    *n
}
fn watcher(f: In<ChildFailed>, seen: Out<Num>) {
    seen.publish(Num(f.actor as i64));
}

#[test]
fn crash_restart_give_up_owner_told() {
    for seed in 0..50 {
        let (sys, rt, mut ex) = sys(seed);
        let r = sys.request_in::<Poison>(sys.root, Visibility::Exported, (), 64, Overload::TellSender);
        // An owner actor whose child serves the request.
        let told = sys.state::<Num>(77);
        let owner = sys.actor("owner").own_loop(|_| async {
            std::future::pending::<()>().await;
            Ok(())
        });
        let fails = sys.failures_of(owner.scope()).unwrap();
        sys.actor("watch").spawn(watcher, (fails.sub(), told.clone())).unwrap();
        let child = sys
            .actor("child")
            .scope(owner.scope())
            .restart(Restart::OnFailure {
                max: 3,
                base: Duration::from_millis(10),
                max_delay: Duration::from_millis(100),
                reset_after: Duration::from_secs(60),
            })
            .spawn(poison, (r.clone(), local(0i64)))
            .unwrap();
        // Queue: ok, poison, ok. The poison fails, is not redelivered; the next is handled by a fresh actor.
        let rx: Vec<_> = [1, 13, 2].iter().map(|v| r.call(Poison(*v)).unwrap()).collect();
        let res = ex
            .block_on(&rt, async move {
                let mut v = vec![];
                for x in rx {
                    v.push(x.await);
                }
                v
            })
            .unwrap();
        assert_eq!(res[0], Ok(1));
        assert!(matches!(res[1], Err(CallError::Crashed(_))), "{:?}", res[1]);
        assert_eq!(res[2], Ok(1), "private state was thrown away and rebuilt");
        assert_eq!(child.health().crashes.load(Ordering::Relaxed), 1);
        // A crash loop gives up after the limit and the owner is told.
        let rx: Vec<_> = (0..5).map(|_| r.call(Poison(13)).unwrap()).collect();
        let res = ex
            .block_on(&rt, async move {
                let mut v = vec![];
                for x in rx {
                    v.push(x.await);
                }
                v
            })
            .unwrap();
        assert!(res.iter().all(|x| x.is_err()));
        ex.run_until_idle(10_000);
        assert!(matches!(r.status(), Status::Failed(_)), "{:?}", r.status());
        assert_eq!(told.read(|n| n.0).unwrap(), Some(child.id as i64), "owner told");
        assert!(
            sys.check_invariants().is_empty(),
            "seed {seed}: {:?}",
            sys.check_invariants()
        );
    }
}

// Missing dependencies
fn needs_dep(q: In<Q>, d: Dep<Num>) -> i64 {
    q.0 + d.0
}
fn opt_dep(q: In<Q>, d: Opt<Num>) -> i64 {
    q.0 + d.0.as_ref().map(|x| x.0).unwrap_or(-1000)
}

#[test]
fn missing_dependency_alternatives() {
    let mut rows = vec![];
    for (name, mode) in [
        ("wait", MissingDep::Wait),
        ("fail", MissingDep::Fail),
        ("skip", MissingDep::Skip),
    ] {
        let (sys, rt, mut ex) = sys(10);
        let q = sys.request::<Q>(1);
        let d = sys.state::<Num>(1);
        let h = sys
            .actor("f")
            .missing(mode)
            .spawn(needs_dep, (q.clone(), d.clone()))
            .unwrap();
        let rx: Vec<_> = (0..3).map(|i| q.call(Q(i)).unwrap()).collect();
        ex.run_until_idle(1000);
        let w = sys.produce_state(&d, 5).unwrap();
        w.publish(Num(100));
        let res = ex
            .block_on(&rt, async move {
                let mut v = vec![];
                for x in rx {
                    v.push(x.await);
                }
                v
            })
            .unwrap();
        rows.push((
            name,
            res.clone(),
            h.health().failed_missing_dep.load(Ordering::Relaxed),
            h.health().skipped_missing_dep.load(Ordering::Relaxed),
        ));
        match mode {
            MissingDep::Wait => assert_eq!(
                res,
                vec![Ok(100), Ok(101), Ok(102)],
                "nothing lost: ran when the value arrived"
            ),
            MissingDep::Fail => assert!(
                res.iter().all(|r| matches!(r, Err(CallError::DependencyMissing(_)))),
                "failed visibly"
            ),
            MissingDep::Skip => assert!(
                res.iter().all(|r| matches!(r, Err(CallError::NoReply))),
                "skip: trigger consumed, nothing done"
            ),
        }
    }
    let (sys, rt, mut ex) = sys(11);
    let q = sys.request::<Q>(2);
    let d = sys.state::<Num>(2);
    sys.actor("o").spawn(opt_dep, (q.clone(), d.clone())).unwrap();
    assert_eq!(ask(&mut ex, &rt, &q, Q(1)), Ok(-999), "optional: runs with None");
    println!(
        "missing dep rows: {:?}",
        rows.iter()
            .map(|r| (r.0, r.1.iter().filter(|x| x.is_ok()).count(), r.2, r.3))
            .collect::<Vec<_>>()
    );
}

// Async overlap
async fn slow_value(s: In<Slow>, d: Hold<Num>) -> u64 {
    let _ = d;
    s.0
}

#[test]
fn async_overlap_settings() {
    let mut results = vec![];
    for ov in [Overlap::Queue, Overlap::Concurrent, Overlap::NewestWins] {
        let (sys, rt, mut ex) = sys(12);
        let q = sys.request::<Slow>(());
        let d = sys.state::<Num>(3);
        let out = sys.state::<Num>(4);
        sys.produce_state(&d, 7).unwrap().publish(Num(1));
        // A function producing a state: two overlapping calls can finish out of order.
        let rt2 = rt.clone();
        let f = move |s: In<Slow>, _d: Hold<Num>| {
            let rt = rt2.clone();
            async move {
                rt.sleep(Duration::from_millis(s.1)).await;
                Num(s.0 as i64)
            }
        };
        // Use a state output so "older overwrites newer" is visible.
        #[derive(Debug)]
        struct SlowSt(u64, u64);
        kind!(state SlowSt, "b/SlowSt@1", key = ());
        let s_unused = SlowSt(0, 0);
        let _ = (s_unused.0, s_unused.1);
        let trig = sys.state::<Num>(5);
        let f2 = move |t: In<Num>, _d: Hold<Num>| {
            let rt = rt.clone();
            async move {
                let delay = if t.0 == 1 { 50 } else { 5 };
                rt.sleep(Duration::from_millis(delay)).await;
                Num(t.0 * 10)
            }
        };
        let _ = f;
        let _ = q;
        match ov {
            Overlap::Queue => {
                sys.actor("q")
                    .spawn_async_to(f2, (trig.clone(), d.clone()), out.clone())
                    .unwrap();
            }
            _ => {
                sys.actor("o")
                    .overlap(ov)
                    .spawn_overlapping(f2, (trig.clone(), d.clone()), out.clone())
                    .unwrap();
            }
        }
        let w = sys.produce_state(&trig, 8).unwrap();
        ex.run_until_idle(100);
        w.publish(Num(1));
        ex.run_until(Instant(ex.now().0 + 1_000_000), 1000);
        w.publish(Num(2));
        ex.run_until_idle(100_000);
        results.push((ov, out.read(|n| n.0).unwrap()));
    }
    assert_eq!(results[0].1, Some(20), "queue: in order");
    assert_eq!(
        results[1].1,
        Some(10),
        "concurrent: the older, slower call overwrote the newer"
    );
    assert_eq!(results[2].1, Some(20), "newest wins: the stale result was dropped");
    let _ = slow_value;
}

// Group form and owners
pub struct Counter {
    n: i64,
    log: Vec<String>,
}
fn g_add(s: &mut Counter, q: In<Q>) -> i64 {
    s.n += q.0;
    s.log.push(format!("add{}", q.0));
    s.n
}
fn g_num(s: &mut Counter, v: In<Num>, out: Out<Other>) {
    s.n += v.0;
    out.publish(Other(s.n));
}
async fn g_slow(s: &mut Counter, q: In<Slow>, d: Hold<Num>) -> u64 {
    let _ = d;
    s.n += q.0 as i64;
    funga_stroma_core::seam::yield_now().await;
    s.n += 1;
    s.n as u64
}

#[test]
fn group_shares_state_one_at_a_time() {
    let (sys, rt, mut ex) = sys(13);
    let q = sys.request::<Q>(9);
    let v = sys.state::<Num>(9);
    let o = sys.state::<Other>(9);
    let sl = sys.request::<Slow>(());
    sys.produce_state(&v, 1).unwrap().publish(Num(0));
    sys.actor("grp")
        .group(|| Counter { n: 0, log: vec![] })
        .on(g_add, (q.clone(),))
        .on(g_num, (v.clone(), o.clone()))
        .on_async(g_slow, (sl.clone(), v.clone()))
        .spawn()
        .unwrap();
    assert_eq!(ask(&mut ex, &rt, &q, Q(5)), Ok(5));
    assert_eq!(ask(&mut ex, &rt, &sl, Slow(10, 0)), Ok(16));
    assert_eq!(ask(&mut ex, &rt, &q, Q(1)), Ok(17));
}

#[test]
fn children_stop_with_parent_siblings_outlive_it() {
    let (sys, rt, mut ex) = sys(14);
    let parent = sys.actor("parent").own_loop(|_| async {
        std::future::pending::<()>().await;
        Ok(())
    });
    let c = sys
        .actor("child")
        .scope(parent.scope())
        .spawn(double, (sys.request::<Q>(30),))
        .unwrap();
    let s = sys.actor("sib").spawn(double, (sys.request::<Q>(31),)).unwrap();
    ex.run_until_idle(100);
    let p = parent.clone();
    ex.block_on(&rt, async move {
        p.stop().await;
    });
    assert!(c.is_done() && parent.is_done() && !s.is_done());
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

// Per-key helper and Lookup
fn per_room(t: In<Num>, target: Dep<Other>) -> Other {
    Other(target.0 - t.0)
}
fn look(q: In<Q>, l: Lookup<Num>, k: MyKey<u32>) -> i64 {
    l.get(&(q.0 as u32), |n| n.0).unwrap_or(-1) + *k as i64
}

#[test]
fn per_key_helper_and_lookup_expand_to_explicit_wiring() {
    let (sys, rt, mut ex) = sys(15);
    let fam = sys.family_of::<Num>();
    // The rule is written by hand: which slots each per-key actor reads. Only the spawning is automatic.
    sys.for_every_key("per-room", fam.clone(), |sys, k: &u32, scope| {
        sys.actor("room").scope(scope).spawn_to(
            per_room,
            (sys.state::<Num>(*k), sys.state::<Other>(*k + 1000)),
            sys.state::<Other>(*k + 2000),
        )
    });
    for k in [1u32, 2, 3] {
        sys.produce_state(&sys.state::<Other>(k + 1000), 500 + k as u64)
            .unwrap()
            .publish(Other(50));
        sys.produce_state(&sys.state::<Num>(k), 600 + k as u64)
            .unwrap()
            .publish(Num(k as i64));
    }
    ex.run_until_idle(10_000);
    for k in [1u32, 2, 3] {
        assert_eq!(
            sys.state::<Other>(k + 2000).read(|o| o.0).unwrap(),
            Some(50 - k as i64),
            "key {k}"
        );
    }
    let q = sys.request::<Q>(40);
    sys.actor("look").spawn(look, (q.clone(), fam.clone(), 7u32)).unwrap();
    assert_eq!(ask(&mut ex, &rt, &q, Q(2)), Ok(9));
    // a key going away stops its actor
    let k1 = sys.state::<Num>(1);
    sys.remove_slot(&k1.core, "room removed");
    ex.run_until_idle(10_000);
    assert_eq!(sys.declarations().iter().filter(|d| d.name == "room").count(), 2);
}

// Seeds and replay
fn scenario(seed: u64, trace: bool) -> (Vec<usize>, Vec<String>, i64) {
    let (rt, mut ex) = test_rt(seed);
    ex.record_trace = trace;
    let sys = System::new(rt.clone());
    let q = sys.request_in::<Q>(sys.root, Visibility::Exported, 1, 8, Overload::DropOldest);
    sys.actor("d").spawn(double, (q.clone(),)).unwrap();
    let mut rx = vec![];
    for i in 0..20 {
        rx.push(q.call(Q(i)).unwrap());
        if i % 3 == 0 {
            ex.step();
        }
    }
    let total = ex
        .block_on(&rt, async move {
            let mut t = 0;
            for x in rx {
                if let Ok(v) = x.await {
                    t += v;
                }
            }
            t
        })
        .unwrap();
    (ex.trace.clone(), sys.check_invariants(), total)
}
#[test]
fn many_seeds_invariants_and_replay() {
    let mut totals = std::collections::BTreeSet::new();
    for seed in 0..300 {
        let (_, inv, total) = scenario(seed, false);
        assert!(inv.is_empty(), "seed {seed}: {inv:?}");
        totals.insert(total);
    }
    let (a, _, ta) = scenario(42, true);
    let (b, _, tb) = scenario(42, true);
    assert_eq!((a, ta), (b, tb), "same seed, same interleaving");
    println!("distinct outcomes across seeds: {}", totals.len());
}

/// A waiting `call_wait` whose mailbox closes while waiting must settle the ledger once (not once
/// in `send_wait` and a second time when `ReplyTx` drops).
#[test]
fn call_wait_on_closing_mailbox_settles_ledger_once() {
    let (sys, rt, mut ex) = sys(16);
    let q = sys.request_in::<Q>(sys.root, Visibility::Exported, 99, 2, Overload::TellSender);
    q.try_send(Q(1)).unwrap();
    q.try_send(Q(2)).unwrap();

    let got = Arc::new(parking_lot::Mutex::new(None));
    let got2 = got.clone();
    let q2 = q.clone();
    rt.spawn("waiter", async move {
        let res = q2.call_wait(Q(3)).await;
        *got2.lock() = Some(res);
    });
    ex.run_until_idle(100);
    assert!(got.lock().is_none(), "call_wait must park while mailbox is full");

    sys.remove_slot(&q.core, "slot removed");
    ex.run_until_idle(100);

    let res = got.lock().clone();
    assert!(
        matches!(res, Some(Err(CallError::Gone(_)))),
        "expected Gone, got {res:?}"
    );
    let snap = sys.ledger.snapshot();
    assert_eq!(
        sys.ledger.outstanding(),
        0,
        "call_wait must settle ledger once on close: {snap:?}"
    );
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

/// A `tell_wait` or `call_wait` parked on a full mailbox and then dropped (cancelled) must settle
/// the ledger once (not 0 times for one-way, not twice for calls).
#[test]
fn cancelled_tell_wait_and_call_wait_settle_ledger_once() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let (sys, _rt, _ex) = sys(17);
    let q = sys.request_in::<Q>(sys.root, Visibility::Exported, 100, 2, Overload::TellSender);
    q.try_send(Q(1)).unwrap();
    q.try_send(Q(2)).unwrap();

    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut tell_fut = std::pin::pin!(q.tell_wait(Q(3)));
        assert!(
            matches!(tell_fut.as_mut().poll(&mut cx), Poll::Pending),
            "tell_wait must park on full mailbox"
        );
        // Drop `tell_fut` while parked.
    }
    {
        let mut call_fut = std::pin::pin!(q.call_wait(Q(4)));
        assert!(
            matches!(call_fut.as_mut().poll(&mut cx), Poll::Pending),
            "call_wait must park on full mailbox"
        );
        // Drop `call_fut` while parked.
    }

    // Drain the two queued tells so nothing remains in flight.
    sys.remove_slot(&q.core, "done");

    let snap = sys.ledger.snapshot();
    assert_eq!(
        sys.ledger.outstanding(),
        0,
        "cancelled tell_wait and call_wait must each settle once: {snap:?}"
    );
    assert_eq!(
        (snap.submitted, snap.refused, snap.failed, snap.dropped, snap.answered),
        (4, 1, 1, 2, 0),
        "expected 1 refused (tell_wait), 1 failed (call_wait NoReply), 2 dropped: {snap:?}"
    );
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

/// What `async-io` does with a task's waker: it keeps the last one, and if the next poll brings another it wakes the old
/// one, which could be somebody else's. A task that waits for two quiet pipes at once must come to rest all the same.
#[test]
fn a_stepped_task_has_one_waker_and_so_comes_to_rest() {
    use std::task::{Poll, Waker};
    let (_sys, rt, mut ex) = sys(3);
    let polls = Arc::new(AtomicU64::new(0));
    for _ in 0..2 {
        let (polls, mut kept) = (polls.clone(), None::<Waker>);
        rt.spawn(
            "waits",
            std::future::poll_fn(move |cx| {
                polls.fetch_add(1, Ordering::Relaxed);
                match kept.take() {
                    Some(old) if !old.will_wake(cx.waker()) => old.wake(),
                    None => cx.waker().wake_by_ref(), // once more, as if something had come
                    Some(_) => {}
                }
                kept = Some(cx.waker().clone());
                Poll::<()>::Pending
            }),
        );
    }
    let _ = ex.run_until_settled(10_000);
    assert_eq!(
        polls.load(Ordering::Relaxed),
        4,
        "each is polled twice, and then nothing is left to do"
    );
}
