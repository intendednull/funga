//! Two-state handler groups (`s.group((a, b))`):
//! - all four borrow modes (`&mut/&mut`, `&mut/&`, `&/&mut`, `&/&`), sync and async, with `Local<L>`
//! - atomic rollback of both states on `Err` (including staged sends and `at_commit`)
//! - crash recovery (sync & async panic): both committed states stay intact, uncommitted writes vanish, `Local` resets
//! - selective waking: changing only one state does not wake watchers of the other; changing both wakes a combined
//!   watcher once with both new values
//! - private companion state beside a public state
//! - same slot twice refused with a clear `SetupError`, and claiming an already-owned second slot rolls back the first
//! - `Watch`, `Batch`, and `declines_on` on pair groups
//! - release-mode measurement comparing single-state `s.group(a)` and pair `s.group((a, b))` turns
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::disallowed_macros)]

use funga_stroma::{
    Batch, CallError, Config, HandlerErr, In, Key, Local, Message, Plugin, Read, Reply, Runtime, Setup, SetupError,
    State, StateSlot, To, Watch,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
type Commits = Arc<Mutex<Vec<(u64, u64)>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "group_pair/Alpha@1", key = ())]
struct Alpha(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "group_pair/Beta@1", key = ())]
struct Beta(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "group_pair/Ext@1", key = ())]
struct Ext(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "group_pair/Sink@1", key = ())]
struct SinkState(Vec<u64>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetBoth@1", key = (), reply = (u64, u64))]
struct SetBoth(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetAlpha@1", key = (), reply = (u64, u64))]
struct SetAlpha(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetBeta@1", key = (), reply = (u64, u64))]
struct SetBeta(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/LookBoth@1", key = (), reply = (u64, u64, u32))]
struct LookBoth;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetBothAsync@1", key = (), reply = (u64, u64))]
struct SetBothAsync(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetAlphaAsync@1", key = (), reply = (u64, u64))]
struct SetAlphaAsync(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetBetaAsync@1", key = (), reply = (u64, u64))]
struct SetBetaAsync(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/LookAsync@1", key = (), reply = (u64, u64))]
struct LookAsync(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/FailBoth@1", key = (), reply = (u64, u64))]
struct FailBoth(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/PanicSync@1", key = (), reply = (u64, u64))]
struct PanicSync(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/PanicAsync@1", key = (), reply = (u64, u64))]
struct PanicAsync(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/Note@1", key = ())]
struct Note(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/BatchAdd@1", key = ())]
struct BatchAdd(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "group_pair/SetExt@1", key = (), reply = u64)]
struct SetExt(u64);

macro_rules! ask {
    ($rt:expr, $to:expr, $m:expr) => {{
        let (to, m) = ($to, $m);
        $rt.block_on(async move { to.ask(m).await }).unwrap()
    }};
}

fn settle_or_wait(rt: &Runtime, pred: impl Fn() -> bool) {
    let start = Instant::now();
    while !pred() {
        assert!(start.elapsed() < Duration::from_secs(10), "timed out waiting");
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

struct PairFace {
    alpha: Read<Alpha>,
    beta: Read<Beta>,
    sink: Read<SinkState>,
    set_both: To<SetBoth>,
    set_alpha: To<SetAlpha>,
    set_beta: To<SetBeta>,
    look: To<LookBoth>,
    set_both_async: To<SetBothAsync>,
    set_alpha_async: To<SetAlphaAsync>,
    set_beta_async: To<SetBetaAsync>,
    look_async: To<LookAsync>,
    fail_both: To<FailBoth>,
    panic_sync: To<PanicSync>,
    panic_async: To<PanicAsync>,
    batch_add: To<BatchAdd>,
    set_ext: To<SetExt>,
}

struct PairDemo {
    private_beta: bool,
    alpha_wakes: Arc<Mutex<Vec<u64>>>,
    beta_wakes: Arc<Mutex<Vec<u64>>>,
    both_wakes: Arc<Mutex<Vec<(u64, u64)>>>,
    commits: Arc<Mutex<Vec<(u64, u64)>>>,
}

impl PairDemo {
    fn new(private_beta: bool) -> Self {
        Self {
            private_beta,
            alpha_wakes: Arc::new(Mutex::new(Vec::new())),
            beta_wakes: Arc::new(Mutex::new(Vec::new())),
            both_wakes: Arc::new(Mutex::new(Vec::new())),
            commits: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

async fn on_set_both_async(m: In<SetBothAsync>, a: &mut Alpha, b: &mut Beta, mut n: Local<u32>) -> Reply<(u64, u64)> {
    let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
    *n += 1;
    a.0 = m.0;
    b.0 = m.1;
    Reply((a.0, b.0))
}

async fn on_set_alpha_async(m: In<SetAlphaAsync>, a: &mut Alpha, b: &Beta) -> Reply<(u64, u64)> {
    let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
    a.0 = m.0;
    Reply((a.0, b.0))
}

async fn on_set_beta_async(m: In<SetBetaAsync>, a: &Alpha, b: &mut Beta) -> Reply<(u64, u64)> {
    let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
    b.0 = m.0;
    Reply((a.0, b.0))
}

async fn on_look_async(m: In<LookAsync>, a: &Alpha, b: &Beta) -> Reply<(u64, u64)> {
    let before = (a.0, b.0);
    let _ = funga_stroma::sleep(Duration::from_millis(m.0)).await;
    Reply(if (a.0, b.0) == before {
        before
    } else {
        (u64::MAX, u64::MAX)
    })
}

async fn on_panic_async(
    m: In<PanicAsync>,
    a: &mut Alpha,
    b: &mut Beta,
    mut n: Local<u32>,
    out: To<Note>,
) -> Reply<(u64, u64)> {
    *n += 100;
    a.0 = m.0;
    b.0 = m.1;
    let _ = out.try_send(Note(m.0));
    let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
    if a.0 == m.0 {
        panic!("async pair boom");
    }
    Reply((a.0, b.0))
}

impl Plugin for PairDemo {
    type Face = PairFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<PairFace, SetupError> {
        let a = s.state_with((), Alpha(1));
        let b = if self.private_beta {
            s.private_state_with((), Beta(10))
        } else {
            s.state_with((), Beta(10))
        };
        let ext = s.state_with((), Ext(0));
        let sink = s.state_with((), SinkState::default());
        let note = s.message::<Note>(());
        s.group(sink).on(note, |m: In<Note>, st: &mut SinkState| st.0.push(m.0));

        let set_ext = s.message::<SetExt>(());
        s.group(ext).on(set_ext, |m: In<SetExt>, st: &mut Ext| -> Reply<u64> {
            st.0 = m.0;
            Reply(st.0)
        });

        let aw = self.alpha_wakes.clone();
        s.actor(
            move |w: Watch<Alpha>| {
                aw.lock().push(w.0);
            },
            a.read_only(),
        );
        let bw = self.beta_wakes.clone();
        s.actor(
            move |w: Watch<Beta>| {
                bw.lock().push(w.0);
            },
            b.read_only(),
        );
        let both_w = self.both_wakes.clone();
        s.actor(
            move |wa: Watch<Alpha>, wb: Watch<Beta>| {
                both_w.lock().push((wa.0, wb.0));
            },
            (a.read_only(), b.read_only()),
        );

        let f = PairFace {
            alpha: a.read_only(),
            beta: b.read_only(),
            sink: sink.read_only(),
            set_both: s.message(()),
            set_alpha: s.message(()),
            set_beta: s.message(()),
            look: s.message(()),
            set_both_async: s.message(()),
            set_alpha_async: s.message(()),
            set_beta_async: s.message(()),
            look_async: s.message(()),
            fail_both: s.message(()),
            panic_sync: s.message(()),
            panic_async: s.message(()),
            batch_add: s.message(()),
            set_ext,
        };

        let commits = self.commits.clone();
        s.group((a, b))
            .local_default::<u32>()
            .on_with(
                f.set_both,
                |m: In<SetBoth>,
                 a: &mut Alpha,
                 b: &mut Beta,
                 mut n: Local<u32>,
                 commits: Config<Commits>|
                 -> Result<Reply<(u64, u64)>, HandlerErr> {
                    *n += 1;
                    a.0 = m.0;
                    b.0 = m.1;
                    let pair = (a.0, b.0);
                    let log = commits.clone();
                    funga_stroma::at_commit(move || log.lock().push(pair))?;
                    Ok(Reply(pair))
                },
                commits.clone(),
            )
            .on(
                f.set_alpha,
                |m: In<SetAlpha>, a: &mut Alpha, b: &Beta, mut n: Local<u32>| -> Reply<(u64, u64)> {
                    *n += 1;
                    a.0 = m.0;
                    Reply((a.0, b.0))
                },
            )
            .on(
                f.set_beta,
                |m: In<SetBeta>, a: &Alpha, b: &mut Beta, mut n: Local<u32>| -> Reply<(u64, u64)> {
                    *n += 1;
                    b.0 = m.0;
                    Reply((a.0, b.0))
                },
            )
            .on(
                f.look,
                |_: In<LookBoth>, a: &Alpha, b: &Beta, n: Local<u32>| -> Reply<(u64, u64, u32)> {
                    Reply((a.0, b.0, *n))
                },
            )
            .on(f.set_both_async, on_set_both_async)
            .on(f.set_alpha_async, on_set_alpha_async)
            .on(f.set_beta_async, on_set_beta_async)
            .on(f.look_async, on_look_async)
            .on_with(
                f.fail_both,
                |m: In<FailBoth>,
                 a: &mut Alpha,
                 b: &mut Beta,
                 mut n: Local<u32>,
                 out: To<Note>,
                 commits: Config<Commits>|
                 -> Result<Reply<(u64, u64)>, HandlerErr> {
                    *n += 1;
                    a.0 = m.0;
                    b.0 = m.1;
                    out.try_send(Note(m.0))?;
                    let log = commits.clone();
                    let pair = (a.0, b.0);
                    funga_stroma::at_commit(move || log.lock().push(pair))?;
                    Err(HandlerErr::Text("reject both".into()))
                },
                (note, commits.clone()),
            )
            .on_with(
                f.panic_sync,
                |m: In<PanicSync>,
                 a: &mut Alpha,
                 b: &mut Beta,
                 mut n: Local<u32>,
                 out: To<Note>,
                 commits: Config<Commits>|
                 -> Result<Reply<(u64, u64)>, HandlerErr> {
                    *n += 100;
                    a.0 = m.0;
                    b.0 = m.1;
                    out.try_send(Note(m.0))?;
                    let log = commits.clone();
                    let pair = (a.0, b.0);
                    funga_stroma::at_commit(move || log.lock().push(pair))?;
                    panic!("sync pair boom");
                },
                (note, commits),
            )
            .on_with(f.panic_async, on_panic_async, note)
            .on(f.batch_add, |batch: Batch<BatchAdd>, a: &mut Alpha, b: &mut Beta| {
                for item in batch.into_iter() {
                    a.0 += item.0;
                    b.0 += item.0 * 10;
                }
            })
            .on(ext.read_only(), |w: Watch<Ext>, a: &Alpha, b: &mut Beta| {
                if w.0 != 0 {
                    b.0 = a.0 * 100 + w.0;
                }
            });

        Ok(f)
    }
}

#[test]
fn pair_borrow_modes_sync_and_async_with_private_companion() {
    for private_beta in [false, true] {
        for rt in [Runtime::stepped(11), Runtime::builder().native_workers(2).build()] {
            let demo = PairDemo::new(private_beta);
            let (_, f) = rt.add(demo, ()).unwrap();

            assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (1, 10, 0));
            assert_eq!(ask!(rt, f.set_both, SetBoth(2, 20)).unwrap(), (2, 20));
            assert_eq!(ask!(rt, f.set_alpha, SetAlpha(3)).unwrap(), (3, 20));
            assert_eq!(ask!(rt, f.set_beta, SetBeta(30)).unwrap(), (3, 30));
            assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (3, 30, 3));

            assert_eq!(ask!(rt, f.set_both_async, SetBothAsync(4, 40)).unwrap(), (4, 40));
            assert_eq!(ask!(rt, f.set_alpha_async, SetAlphaAsync(5)).unwrap(), (5, 40));
            assert_eq!(ask!(rt, f.set_beta_async, SetBetaAsync(50)).unwrap(), (5, 50));
            assert_eq!(ask!(rt, f.look_async, LookAsync(1)).unwrap(), (5, 50));
            assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (5, 50, 4));

            // Watch<Ext> + Batch<BatchAdd> on the pair group.
            assert_eq!(ask!(rt, f.set_ext, SetExt(7)).unwrap(), 7);
            settle_or_wait(&rt, || f.beta.get().unwrap() == Some(Beta(507)));
            assert_eq!(f.alpha.get().unwrap(), Some(Alpha(5)));

            f.batch_add.try_send(BatchAdd(1)).unwrap();
            f.batch_add.try_send(BatchAdd(2)).unwrap();
            settle_or_wait(&rt, || f.alpha.get().unwrap() == Some(Alpha(8)));
            assert_eq!(f.beta.get().unwrap(), Some(Beta(537)));

            assert_eq!(rt.check_invariants(), Vec::<String>::new());
        }
    }
}

#[test]
fn pair_rollback_reverts_both_states_atomically() {
    for rt in [Runtime::stepped(12), Runtime::builder().native_workers(2).build()] {
        let demo = PairDemo::new(true);
        let aw = demo.alpha_wakes.clone();
        let bw = demo.beta_wakes.clone();
        let commits = demo.commits.clone();
        let (_, f) = rt.add(demo, ()).unwrap();

        assert_eq!(ask!(rt, f.set_both, SetBoth(7, 70)).unwrap(), (7, 70));
        settle_or_wait(&rt, || aw.lock().last() == Some(&7) && bw.lock().last() == Some(&70));

        let va = f.alpha.meta().unwrap().version;
        let vb = f.beta.meta().unwrap().version;
        let aw_len = aw.lock().len();
        let bw_len = bw.lock().len();

        let err = ask!(rt, f.fail_both, FailBoth(999, 888)).unwrap_err();
        assert!(matches!(err, CallError::Failed(ref s) if s.contains("reject both")));

        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(20));
        }

        // Neither state changed, no staged send went out, at_commit did not run, watchers did not wake.
        assert_eq!(f.alpha.get().unwrap(), Some(Alpha(7)));
        assert_eq!(f.beta.get().unwrap(), Some(Beta(70)));
        assert_eq!(f.alpha.meta().unwrap().version, va);
        assert_eq!(f.beta.meta().unwrap().version, vb);
        assert_eq!(aw.lock().len(), aw_len);
        assert_eq!(bw.lock().len(), bw_len);
        assert_eq!(f.sink.get().unwrap(), Some(SinkState(vec![])));
        assert_eq!(*commits.lock(), vec![(7, 70)]);
        // Local kept the failed turn's increment (same as single-state groups).
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (7, 70, 2));
        assert_eq!(rt.check_invariants(), Vec::<String>::new());
    }
}

#[test]
fn pair_crash_keeps_committed_states_discards_uncommitted_and_resets_local() {
    for rt in [Runtime::stepped(13), Runtime::builder().native_workers(2).build()] {
        let demo = PairDemo::new(true);
        let aw = demo.alpha_wakes.clone();
        let bw = demo.beta_wakes.clone();
        let commits = demo.commits.clone();
        let (_, f) = rt.add(demo, ()).unwrap();

        assert_eq!(ask!(rt, f.set_both, SetBoth(11, 22)).unwrap(), (11, 22));
        assert_eq!(ask!(rt, f.set_alpha, SetAlpha(12)).unwrap(), (12, 22));
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (12, 22, 2));
        settle_or_wait(&rt, || aw.lock().last() == Some(&12) && bw.lock().last() == Some(&22));

        let va = f.alpha.meta().unwrap().version;
        let vb = f.beta.meta().unwrap().version;
        let aw_len = aw.lock().len();
        let bw_len = bw.lock().len();

        // Sync panic: both committed states stay (12, 22), uncommitted (999, 888) vanishes,
        // staged Note and at_commit vanish, Local resets to 0.
        assert!(matches!(
            ask!(rt, f.panic_sync, PanicSync(999, 888)),
            Err(CallError::Crashed(_))
        ));
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(20));
        }

        assert_eq!(f.alpha.get().unwrap(), Some(Alpha(12)));
        assert_eq!(f.beta.get().unwrap(), Some(Beta(22)));
        assert_eq!(f.alpha.meta().unwrap().version, va);
        assert_eq!(f.beta.meta().unwrap().version, vb);
        assert_eq!(aw.lock().len(), aw_len);
        assert_eq!(bw.lock().len(), bw_len);
        assert_eq!(f.sink.get().unwrap(), Some(SinkState(vec![])));
        assert_eq!(*commits.lock(), vec![(11, 22)]);
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (12, 22, 0));

        // Async panic after await: same guarantees, and group keeps working afterward.
        assert_eq!(ask!(rt, f.set_beta, SetBeta(23)).unwrap(), (12, 23));
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (12, 23, 1));
        assert!(matches!(
            ask!(rt, f.panic_async, PanicAsync(777, 666)),
            Err(CallError::Crashed(_))
        ));
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(f.alpha.get().unwrap(), Some(Alpha(12)));
        assert_eq!(f.beta.get().unwrap(), Some(Beta(23)));
        assert_eq!(f.sink.get().unwrap(), Some(SinkState(vec![])));
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (12, 23, 0));

        // Subsequent normal writes commit cleanly.
        assert_eq!(ask!(rt, f.set_both, SetBoth(30, 40)).unwrap(), (30, 40));
        assert_eq!(f.alpha.get().unwrap(), Some(Alpha(30)));
        assert_eq!(f.beta.get().unwrap(), Some(Beta(40)));
        assert_eq!(rt.check_invariants(), Vec::<String>::new());
    }
}

#[test]
fn pair_selective_waking_and_single_combined_pass() {
    for rt in [Runtime::stepped(14), Runtime::builder().native_workers(2).build()] {
        let demo = PairDemo::new(false);
        let aw = demo.alpha_wakes.clone();
        let bw = demo.beta_wakes.clone();
        let both_w = demo.both_wakes.clone();
        let (_, f) = rt.add(demo, ()).unwrap();

        settle_or_wait(&rt, || {
            !aw.lock().is_empty() && !bw.lock().is_empty() && !both_w.lock().is_empty()
        });
        // Let the pair group process its initial `Watch<Ext>(0)` turn before counting no-op publishes.
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (1, 10, 0));
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        }
        aw.lock().clear();
        bw.lock().clear();
        both_w.lock().clear();

        // 1. Read-only (&A, &B): neither watcher wakes, no noop publishes, versions unchanged.
        let va0 = f.alpha.meta().unwrap().version;
        let vb0 = f.beta.meta().unwrap().version;
        let noops0 = rt.noop_publishes();
        assert_eq!(ask!(rt, f.look, LookBoth).unwrap(), (1, 10, 0));
        assert_eq!(ask!(rt, f.look_async, LookAsync(1)).unwrap(), (1, 10));
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            (f.alpha.meta().unwrap().version, f.beta.meta().unwrap().version),
            (va0, vb0)
        );
        assert_eq!(rt.noop_publishes(), noops0);
        assert!(aw.lock().is_empty());
        assert!(bw.lock().is_empty());
        assert!(both_w.lock().is_empty());

        // 2. Mutate only Beta (&A, &mut B): Watch<Beta> wakes, Watch<Alpha> does NOT wake.
        assert_eq!(ask!(rt, f.set_beta, SetBeta(20)).unwrap(), (1, 20));
        settle_or_wait(&rt, || {
            bw.lock().as_slice() == [20] && both_w.lock().as_slice() == [(1, 20)]
        });
        assert!(
            aw.lock().is_empty(),
            "Watch<Alpha> must not wake when only Beta changed"
        );
        assert_eq!(f.alpha.meta().unwrap().version, va0);
        assert_eq!(f.beta.meta().unwrap().version, vb0 + 1);

        // 3. Mutate only Beta through (&mut A, &mut B) leaving Alpha equal: Watch<Alpha> still NOT woken!
        assert_eq!(ask!(rt, f.set_both, SetBoth(1, 25)).unwrap(), (1, 25));
        settle_or_wait(&rt, || {
            bw.lock().as_slice() == [20, 25] && both_w.lock().as_slice() == [(1, 20), (1, 25)]
        });
        assert!(
            aw.lock().is_empty(),
            "Watch<Alpha> must not wake when Alpha stayed equal in (&mut A, &mut B)"
        );
        assert_eq!(f.alpha.meta().unwrap().version, va0);
        assert_eq!(f.beta.meta().unwrap().version, vb0 + 2);

        // 4. Mutate only Alpha (&mut A, &B): Watch<Alpha> wakes, Watch<Beta> does NOT wake.
        assert_eq!(ask!(rt, f.set_alpha, SetAlpha(2)).unwrap(), (2, 25));
        settle_or_wait(&rt, || {
            aw.lock().as_slice() == [2] && both_w.lock().as_slice() == [(1, 20), (1, 25), (2, 25)]
        });
        assert_eq!(bw.lock().as_slice(), [20, 25]);
        assert_eq!(f.alpha.meta().unwrap().version, va0 + 1);
        assert_eq!(f.beta.meta().unwrap().version, vb0 + 2);

        // 5. Mutate BOTH Alpha and Beta in one turn: combined watcher wakes ONCE seeing (3, 30) together!
        both_w.lock().clear();
        assert_eq!(ask!(rt, f.set_both, SetBoth(3, 30)).unwrap(), (3, 30));
        settle_or_wait(&rt, || {
            aw.lock().as_slice() == [2, 3]
                && bw.lock().as_slice() == [20, 25, 30]
                && both_w.lock().as_slice() == [(3, 30)]
        });
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            both_w.lock().as_slice(),
            [(3, 30)],
            "combined watcher must wake once with both new values, never seeing a torn pair"
        );
        assert_eq!(rt.check_invariants(), Vec::<String>::new());
    }
}

#[test]
fn pair_same_slot_twice_and_duplicate_owner_are_refused() {
    struct SameSlot;
    impl Plugin for SameSlot {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let a = s.state_with((), Alpha(0));
            let m = s.message::<SetAlpha>(());
            s.group((a, a)).on(m, |m: In<SetAlpha>, x: &mut Alpha, _y: &Alpha| {
                x.0 = m.0;
                Reply((x.0, 0))
            });
            Ok(())
        }
    }

    let rt = Runtime::stepped(15);
    let Err(err) = rt.add(SameSlot, ()) else {
        panic!("s.group((a, a)) must fail setup");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("same state slot twice") && msg.contains("s.group(a)"),
        "unexpected SetupError for s.group((a, a)): {msg}"
    );

    // If the second slot already has a writer group, setup fails AND does not leave the first slot claimed.
    struct SecondAlreadyOwned;
    impl Plugin for SecondAlreadyOwned {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let a = s.state_with((), Alpha(0));
            let b = s.state_with((), Beta(0));
            let m1 = s.message::<SetBeta>(());
            let m2 = s.message::<SetBoth>(());
            s.group(b).on(m1, |m: In<SetBeta>, st: &mut Beta| {
                st.0 = m.0;
                Reply((0, st.0))
            });
            s.group((a, b)).on(m2, |m: In<SetBoth>, x: &mut Alpha, y: &mut Beta| {
                x.0 = m.0;
                y.0 = m.1;
                Reply((x.0, y.0))
            });
            Ok(())
        }
    }
    let Err(err) = rt.add(SecondAlreadyOwned, ()) else {
        panic!("s.group((a, b)) with already-owned b must fail setup");
    };
    let msg = err.to_string();
    assert!(
        msg.contains("already has a handler group") || msg.contains("already"),
        "unexpected SetupError when second slot is owned: {msg}"
    );
    assert_eq!(rt.check_invariants(), Vec::<String>::new());
}

#[test]
fn pair_declines_on_retries_cleanly() {
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "group_pair/Tiny@1", key = (), queue = funga_stroma::Queue { places: 1, bytes: 1024 })]
    struct Tiny(u64);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "group_pair/Push@1", key = ())]
    struct Push(u64);

    struct Decliner {
        got: Arc<Mutex<Vec<u64>>>,
    }
    impl Plugin for Decliner {
        type Face = (To<Push>, Read<Alpha>, Read<Beta>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let a = s.state_with((), Alpha(0));
            let b = s.state_with((), Beta(0));
            let push = s.message::<Push>(());
            let tiny = s.message::<Tiny>(());
            let got = self.got;
            s.actor(
                move |m: In<Tiny>| {
                    let got = got.clone();
                    async move {
                        let _ = funga_stroma::sleep(Duration::from_millis(2)).await;
                        got.lock().push(m.0);
                    }
                },
                tiny,
            );
            s.group((a, b))
                .on_with(
                    push,
                    |m: In<Push>, a: &mut Alpha, b: &mut Beta, to: To<Tiny>| -> Result<(), HandlerErr> {
                        a.0 += 1;
                        b.0 += m.0;
                        to.send_or_decline(Tiny(m.0))?;
                        Ok(())
                    },
                    tiny,
                )
                .declines_on(&tiny);
            Ok((push, a.read_only(), b.read_only()))
        }
    }

    let rt = Runtime::stepped(16);
    let got = Arc::new(Mutex::new(Vec::new()));
    let (_, (push, a, b)) = rt.add(Decliner { got: got.clone() }, ()).unwrap();
    for n in 1..=6 {
        push.try_send(Push(n)).unwrap();
    }
    rt.advance_by(Duration::from_millis(100), 20_000);
    assert_eq!(*got.lock(), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(a.get().unwrap(), Some(Alpha(6)));
    assert_eq!(b.get().unwrap(), Some(Beta(21)));
    assert_eq!(rt.parked_inputs(), 0);
    assert_eq!(rt.check_invariants(), Vec::<String>::new());
}

/// Measures single-state `s.group(a)` and pair `s.group((a, b))` turns in release mode.
/// Run with: `cargo test --release -p funga-stroma --test group_pair -- --ignored --nocapture --test-threads=1`
#[test]
#[ignore = "a measurement, by hand in release"]
fn measure_group_turn_cost() {
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "group_pair_bench/Inc@1", key = (), reply = u64)]
    struct Inc(u64);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "group_pair_bench/Read@1", key = (), reply = u64)]
    struct ReadMsg;

    struct SingleP;
    impl Plugin for SingleP {
        type Face = (To<Inc>, To<ReadMsg>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let a: StateSlot<Alpha> = s.state_with((), Alpha(0));
            let inc = s.message::<Inc>(());
            let rd = s.message::<ReadMsg>(());
            s.group(a)
                .on(inc, |m: In<Inc>, a: &mut Alpha| {
                    a.0 = a.0.wrapping_add(m.0);
                    Reply(a.0)
                })
                .on(rd, |_: In<ReadMsg>, a: &Alpha| Reply(a.0));
            Ok((inc, rd))
        }
    }

    struct PairP;
    impl Plugin for PairP {
        type Face = (To<Inc>, To<SetAlpha>, To<ReadMsg>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let a = s.state_with((), Alpha(0));
            let b = s.state_with((), Beta(0));
            let inc = s.message::<Inc>(());
            let one = s.message::<SetAlpha>(());
            let rd = s.message::<ReadMsg>(());
            s.group((a, b))
                .on(inc, |m: In<Inc>, a: &mut Alpha, b: &mut Beta| {
                    a.0 = a.0.wrapping_add(m.0);
                    b.0 = b.0.wrapping_add(m.0);
                    Reply(a.0)
                })
                .on(one, |m: In<SetAlpha>, a: &mut Alpha, b: &Beta| {
                    a.0 = a.0.wrapping_add(m.0);
                    Reply((a.0, b.0))
                })
                .on(rd, |_: In<ReadMsg>, a: &Alpha, b: &Beta| Reply(a.0.wrapping_add(b.0)));
            Ok((inc, one, rd))
        }
    }

    const N: u64 = 100_000;
    for round in 0..3 {
        let rt_s = Runtime::builder().native_workers(2).build();
        let (_, (s_inc, s_rd)) = rt_s.add(SingleP, ()).unwrap();
        let rt_p = Runtime::builder().native_workers(2).build();
        let (_, (p_both, p_one, p_rd)) = rt_p.add(PairP, ()).unwrap();

        let count = AtomicU64::new(0);
        let f_s_mut = || {
            rt_s.block_on(async move {
                for i in 0..N {
                    let _ = s_inc.ask(Inc(i)).await.unwrap();
                }
            })
            .unwrap();
        };
        let f_s_rd = || {
            rt_s.block_on(async move {
                for _ in 0..N {
                    let _ = s_rd.ask(ReadMsg).await.unwrap();
                }
            })
            .unwrap();
        };
        let f_p_both = || {
            rt_p.block_on(async move {
                for i in 0..N {
                    let _ = p_both.ask(Inc(i)).await.unwrap();
                }
            })
            .unwrap();
        };
        let f_p_one = || {
            rt_p.block_on(async move {
                for i in 0..N {
                    let _ = p_one.ask(SetAlpha(i)).await.unwrap();
                }
            })
            .unwrap();
        };
        let f_p_rd = || {
            rt_p.block_on(async move {
                for _ in 0..N {
                    let _ = p_rd.ask(ReadMsg).await.unwrap();
                }
            })
            .unwrap();
        };
        let cases: [(&str, &dyn Fn()); 5] = [
            ("single &mut", &f_s_mut),
            ("single &", &f_s_rd),
            ("pair (&mut, &mut)", &f_p_both),
            ("pair (&mut, &)", &f_p_one),
            ("pair (&, &)", &f_p_rd),
        ];
        for (label, f) in cases {
            let t0 = Instant::now();
            f();
            let ns = t0.elapsed().as_nanos() as f64 / N as f64;
            count.fetch_add(1, Ordering::Relaxed);
            println!("round {round}: {label:18} {ns:.0} ns/turn");
        }
        assert_eq!(count.load(Ordering::Relaxed), 5);
        rt_s.shutdown();
        rt_p.shutdown();
    }
}
