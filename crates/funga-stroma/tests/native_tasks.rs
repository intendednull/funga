//! Native tasks owned by a plugin (`Setup::native_tasks`) and waiting `send` from outside
//! any handler:
//!
//! - `Setup::native_tasks`: a plugin starts native tasks it owns (for example, I/O pumps). A task
//!   starts only once `build` succeeds and is dropped when the plugin is removed.
//! - `To::send` and `ToFamily::send` from outside any handler wait for a place in the
//!   target's mailbox and fail with `Gone` if the target goes while waiting.

use funga_stroma::{
    CallError, Face, FamilySlot, In, Key, Message, Plugin, Runtime, Setup, SetupError, State, To, ToFamily,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "native_tasks/Ping@1", key = (), reply = ())]
struct Ping(u64);

/// Declares a mailbox and never serves it: messages wait in it until it is full.
struct Unserved;
#[derive(Clone, Copy, Face)]
struct UnservedFace {
    ping: To<Ping>,
}
impl Plugin for Unserved {
    type Face = UnservedFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<UnservedFace, SetupError> {
        Ok(UnservedFace {
            ping: s.message::<Ping>(()),
        })
    }
}

/// A native task that sends until a send fails, and records how far it got and why.
struct Sender {
    to: To<Ping>,
    sent: Arc<AtomicU64>,
    outcome: Arc<Mutex<Option<String>>>,
}
impl Plugin for Sender {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Sender { to, sent, outcome } = self;
        let started = s.native_tasks().spawn("task-sender", async move {
            for i in 0..10_000u64 {
                if let Err(e) = to.send(Ping(i)).await {
                    *outcome.lock() = Some(format!("{e:?}"));
                    return;
                }
                sent.fetch_add(1, Ordering::SeqCst);
            }
            *outcome.lock() = Some("all sent".into());
        });
        started.map_err(|e| SetupError::new("task-sender", format!("{e:?}"), "see the error"))
    }
}

#[test]
fn send_from_a_task_waits_for_a_place_and_fails_gone_when_the_target_goes() {
    let rt = Runtime::stepped(7);
    let (sink_h, sink) = rt.add(Unserved, "sink").expect("sink");
    let sent = Arc::new(AtomicU64::new(0));
    let outcome = Arc::new(Mutex::new(None));
    let _ = rt
        .add(
            Sender {
                to: sink.ping,
                sent: sent.clone(),
                outcome: outcome.clone(),
            },
            "sender",
        )
        .expect("sender");
    let _ = rt.run_until_settled(100_000);

    let filled = sent.load(Ordering::SeqCst);
    assert!(filled > 0, "the sender delivered nothing");
    assert_eq!(
        *outcome.lock(),
        None,
        "a send from a task to a full mailbox must wait, not fail (it got through {filled})"
    );

    rt.remove(sink_h);
    let _ = rt.run_until_settled(100_000);
    let got = outcome.lock().clone();
    assert!(
        matches!(got.as_deref(), Some(s) if s.starts_with("Gone")),
        "a waiting send whose target goes must fail Gone, got {got:?}"
    );
    assert_eq!(
        sent.load(Ordering::SeqCst),
        filled,
        "nothing was delivered to a removed target"
    );
}

/// Sets its flag when dropped: shows when a task's future is dropped.
struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct Waits {
    polled: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
    fail_build: bool,
}
impl Plugin for Waits {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Waits {
            polled,
            dropped,
            fail_build,
        } = self;
        let guard = DropFlag(dropped);
        s.native_tasks()
            .spawn("task-waits", async move {
                let _guard = guard;
                polled.store(true, Ordering::SeqCst);
                std::future::pending::<()>().await;
            })
            .map_err(|e| SetupError::new("task-waits", format!("{e:?}"), "see the error"))?;
        if fail_build {
            return Err(SetupError::new("task-waits", "failed on purpose", "nothing to fix"));
        }
        Ok(())
    }
}

fn task_is_dropped_when_its_plugin_is_removed(rt: &Runtime) {
    let polled = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let actors_before = rt.live_actor_count();
    let (h, ()) = rt
        .add(
            Waits {
                polled: polled.clone(),
                dropped: dropped.clone(),
                fail_build: false,
            },
            "w",
        )
        .expect("add");
    settle_until(rt, || polled.load(Ordering::SeqCst));
    assert!(polled.load(Ordering::SeqCst), "the task never ran");
    assert!(
        !dropped.load(Ordering::SeqCst),
        "the task was dropped while its plugin lives"
    );
    assert!(
        rt.live_actor_count() > actors_before,
        "a task counts as an actor of its plugin"
    );

    rt.remove(h);
    settle_until(rt, || dropped.load(Ordering::SeqCst));
    assert!(
        dropped.load(Ordering::SeqCst),
        "removing the plugin did not drop its task"
    );
    assert_eq!(
        rt.live_actor_count(),
        actors_before,
        "the task's actor outlived its plugin"
    );
}

fn settle_until(rt: &Runtime, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if rt.is_stepped() {
            let _ = rt.run_until_settled(100_000);
        } else {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        if done() {
            return;
        }
    }
}

#[test]
fn native_task_is_dropped_when_its_plugin_is_removed_stepped() {
    task_is_dropped_when_its_plugin_is_removed(&Runtime::stepped(3));
}

#[test]
fn native_task_is_dropped_when_its_plugin_is_removed_real() {
    let rt = Runtime::builder().native_workers(2).build();
    task_is_dropped_when_its_plugin_is_removed(&rt);
    rt.shutdown();
}

#[test]
fn native_task_does_not_start_when_build_fails() {
    let rt = Runtime::stepped(5);
    let polled = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let actors_before = rt.live_actor_count();
    let r = rt.add(
        Waits {
            polled: polled.clone(),
            dropped: dropped.clone(),
            fail_build: true,
        },
        "w",
    );
    assert!(r.is_err(), "the build was meant to fail");
    let _ = rt.run_until_settled(100_000);
    assert!(
        !polled.load(Ordering::SeqCst),
        "a task started although its plugin's build failed"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "the task of a failed build was not dropped"
    );
    assert_eq!(
        rt.live_actor_count(),
        actors_before,
        "a failed build left a task actor behind"
    );
}

#[test]
fn spawn_after_the_plugin_is_removed_is_refused() {
    struct Keep(Arc<Mutex<Option<funga_stroma::NativeTasks>>>);
    impl Plugin for Keep {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            *self.0.lock() = Some(s.native_tasks());
            Ok(())
        }
    }
    let rt = Runtime::stepped(9);
    let kept = Arc::new(Mutex::new(None));
    let (h, ()) = rt.add(Keep(kept.clone()), "k").expect("add");
    rt.remove(h);
    let _ = rt.run_until_settled(10_000);
    let tasks = kept.lock().clone().expect("spawner kept");
    let r = tasks.spawn("late", async {});
    assert!(
        matches!(r, Err(CallError::Gone(_))),
        "spawn after removal must be refused, got {r:?}"
    );
}

// ToFamily::send

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "native_tasks/Member@1", key = u64)]
struct Member;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "native_tasks/FamilyTick@1", key = ())]
struct FamilyTick(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "native_tasks/MemberPing@1", key = u64, reply = ())]
struct MemberPing(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "native_tasks/FamilyOp@1", key = (), reply = ())]
enum FamilyOp {
    Add(u64),
    Remove(u64),
}

struct BusyFamily;

#[derive(Clone, Copy, Face)]
struct BusyFamilyFace {
    pings: ToFamily<MemberPing>,
    op: To<FamilyOp>,
}

impl Plugin for BusyFamily {
    type Face = BusyFamilyFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<BusyFamilyFace, SetupError> {
        let tick = s.state::<FamilyTick>(());
        let members = s.family_slot::<Member>(key.child("members"));
        let op = s.message::<FamilyOp>(());
        s.group(tick).on_with(op, on_family_op, members);

        let scope = key.child("pings");
        let scope_for_children = scope.clone();
        s.for_each_in(members.read_only(), move |id, _m, sub| {
            let ping = sub.message_in::<MemberPing>(scope_for_children.clone(), id);
            sub.actor(|_: In<MemberPing>| async { std::future::pending::<()>().await }, ping);
            Ok(())
        });

        Ok(BusyFamilyFace {
            pings: s.to_family_in::<MemberPing>(scope),
            op,
        })
    }
}

fn on_family_op(m: In<FamilyOp>, tick: &mut FamilyTick, members: FamilySlot<Member>) -> Result<(), CallError> {
    tick.0 = tick.0.saturating_add(1);
    match m.into_inner() {
        FamilyOp::Add(id) => members.put(id, Member),
        FamilyOp::Remove(id) => members.remove(id),
    }
}

struct FamilySender {
    to: ToFamily<MemberPing>,
    target_key: u64,
    sent: Arc<AtomicU64>,
    outcome: Arc<Mutex<Option<String>>>,
}

impl Plugin for FamilySender {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let FamilySender {
            to,
            target_key,
            sent,
            outcome,
        } = self;
        let started = s.native_tasks().spawn("family-sender", async move {
            for i in 0..10_000u64 {
                if let Err(e) = to.send(target_key, MemberPing(i)).await {
                    *outcome.lock() = Some(format!("{e:?}"));
                    return;
                }
                sent.fetch_add(1, Ordering::SeqCst);
            }
            *outcome.lock() = Some("all sent".into());
        });
        started.map_err(|e| SetupError::new("family-sender", format!("{e:?}"), "see the error"))
    }
}

/// `ToFamily::send` from outside any handler (a native task) waits for a place in the target
/// member's mailbox and fails `Gone` if that member goes while it waits, leaving other family
/// members unaffected.
#[test]
fn to_family_send_from_a_task_waits_for_a_place_and_fails_gone_when_the_target_goes() {
    let rt = Runtime::stepped(17);
    let (_fam_h, fam) = rt.add(BusyFamily, "fam").expect("fam");
    fam.op.try_send(FamilyOp::Add(1)).expect("add 1");
    fam.op.try_send(FamilyOp::Add(2)).expect("add 2");
    let _ = rt.run_until_settled(100_000);

    let sent = Arc::new(AtomicU64::new(0));
    let outcome = Arc::new(Mutex::new(None));
    let _ = rt
        .add(
            FamilySender {
                to: fam.pings,
                target_key: 1,
                sent: sent.clone(),
                outcome: outcome.clone(),
            },
            "sender",
        )
        .expect("sender");
    let _ = rt.run_until_settled(100_000);

    let filled = sent.load(Ordering::SeqCst);
    assert!(filled > 0, "the family sender delivered nothing");
    assert_eq!(
        *outcome.lock(),
        None,
        "a ToFamily::send from a task to a full member mailbox must wait, not fail (it got through {filled})"
    );

    // Removing member 1 closes its mailbox and wakes the waiting sender with Gone.
    fam.op.try_send(FamilyOp::Remove(1)).expect("remove 1");
    let _ = rt.run_until_settled(100_000);
    let got = outcome.lock().clone();
    assert!(
        matches!(got.as_deref(), Some(s) if s.starts_with("Gone")),
        "a waiting ToFamily::send whose member goes must fail Gone, got {got:?}"
    );
    assert_eq!(
        sent.load(Ordering::SeqCst),
        filled,
        "nothing was delivered to a removed member"
    );

    // Member 2 is still live and accepts sends.
    let res = rt
        .block_on(async move { fam.pings.send(2u64, MemberPing(99)).await })
        .expect("block_on settled");
    assert_eq!(res, Ok(()), "sibling member 2 must remain unaffected");
}

// Finished native task reclamation

/// Short-lived native tasks (both normal completions and panics) reclaim their actor and
/// child-scope records when they finish instead of accumulating until the owning plugin is removed.
#[test]
fn finished_native_tasks_reclaim_actor_and_scope_records() {
    struct Spawner(Arc<Mutex<Option<funga_stroma::NativeTasks>>>);
    impl Plugin for Spawner {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            *self.0.lock() = Some(s.native_tasks());
            Ok(())
        }
    }

    let rt = Runtime::stepped(23);
    let actors_before_plugin = rt.live_actor_count();
    let scopes_before_plugin = rt.live_scope_count();
    let kept = Arc::new(Mutex::new(None));
    let (h, ()) = rt.add(Spawner(kept.clone()), "spawner").expect("add");
    let _ = rt.run_until_settled(10_000);
    let baseline_actors = rt.live_actor_count();
    let baseline_scopes = rt.live_scope_count();
    let tasks = kept.lock().clone().expect("spawner kept");

    let completed = Arc::new(AtomicU64::new(0));
    for i in 0..50u64 {
        let done = completed.clone();
        tasks
            .spawn(&format!("ephemeral-short-{i}"), async move {
                done.fetch_add(1, Ordering::SeqCst);
            })
            .expect("spawn short task");
    }
    tasks
        .spawn("ephemeral-panic", async move {
            panic!("intentional task panic");
        })
        .expect("spawn panicking task");
    let _ = rt.run_until_settled(100_000);

    assert_eq!(completed.load(Ordering::SeqCst), 50, "all 50 short tasks must run");
    assert_eq!(
        rt.live_actor_count(),
        baseline_actors,
        "finished native tasks must reclaim their actor records"
    );
    assert_eq!(
        rt.live_scope_count(),
        baseline_scopes,
        "finished native tasks must reclaim their child scopes"
    );
    assert!(
        !rt.actor_facts().iter().any(|a| a.name.starts_with("ephemeral-")),
        "reclaimed native tasks must not linger in actor_facts"
    );

    // Still-running task is dropped and reclaimed on plugin removal.
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = DropFlag(dropped.clone());
    tasks
        .spawn("ephemeral-parked", async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        })
        .expect("spawn parked");
    let _ = rt.run_until_settled(10_000);
    assert_eq!(
        rt.live_actor_count(),
        baseline_actors + 1,
        "running task counts as a live actor"
    );

    rt.remove(h);
    let _ = rt.run_until_settled(100_000);
    assert!(dropped.load(Ordering::SeqCst), "parked task dropped on plugin removal");
    assert_eq!(rt.live_actor_count(), actors_before_plugin);
    assert_eq!(rt.live_scope_count(), scopes_before_plugin);
}
