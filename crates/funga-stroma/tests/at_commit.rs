//! `funga_stroma::at_commit`: what a handler hands to something that is not a slot goes with its commit, or not at all.
use funga_stroma::{
    AwaitPointKind, CallError, Config, CrashAction, Emit, Event, EventRead, Face, FamilyRead, FamilySlot, HandlerErr,
    In, Key, Message, Out, Plugin, Read, Reply, Runtime, Setup, SetupError, State, StateSlot, To, Watch,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

/// A queue that is no slot: what `at_commit` is for.
type Said = Arc<Mutex<Vec<String>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Codec)]
enum How {
    Ends,
    Fails,
    Panics,
    /// Waits first, long enough to be stopped or crashed.
    Waits,
    /// Its target is full: declined.
    Declines,
    PanicsAtCommit,
    /// Tries what it may not do.
    Oversteps,
    Nests,
}
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "at_commit/Do@1", key = (), reply = u64)]
struct Do(How);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "at_commit/Count@1", key = ())]
struct Count(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "at_commit/Row@1", key = u64)]
struct Row(u64);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "at_commit/Note@1", key = (), reply = ())]
struct Note(String);
/// Nobody serves it until [`Serves`] does, so it fills.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "at_commit/Unserved@1", key = (), reply = ())]
struct Unserved;
struct Serves;
impl Plugin for Serves {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let full = s.import_message::<Unserved>(());
        s.actor(|_: In<Unserved>| (), full);
        Ok(())
    }
}

#[derive(Clone)]
struct Cfg {
    said: Said,
    /// The group's own state, as everybody sees it.
    seen: Read<Count>,
}
fn say(said: &Said, what: impl Into<String>) {
    let (said, what) = (said.clone(), what.into());
    funga_stroma::at_commit(move || said.lock().push(what)).unwrap();
}

async fn on_do(
    m: In<Do>,
    st: &mut Count,
    cfg: Config<Cfg>,
    rows: FamilySlot<Row>,
    note: To<Note>,
    full: To<Unserved>,
) -> Result<Reply<u64>, HandlerErr> {
    let Do(how) = m.into_inner();
    let n = st.0 + 1;
    let (said, seen) = (cfg.said.clone(), cfg.seen);
    funga_stroma::at_commit(move || {
        said.lock()
            .push(format!("first, and the state is {}", seen.get().unwrap().unwrap().0))
    })?;
    st.0 = n;
    rows.put(n, Row(n))?;
    note.try_send(Note(format!("sent by {n}")))?;
    match how {
        How::Ends => {}
        How::Fails => return Err(HandlerErr::Text("on purpose".into())),
        How::Panics => panic!("on purpose"),
        How::Waits => std::future::pending::<()>().await,
        How::Declines => full.send_or_decline(Unserved)?,
        How::PanicsAtCommit => funga_stroma::at_commit(|| panic!("in the commit"))?,
        How::Oversteps => {
            let said = cfg.said.clone();
            funga_stroma::at_commit(move || {
                let refused = rows.put(77, Row(77));
                said.lock().push(format!(
                    "put: {}",
                    matches!(&refused, Err(CallError::Refused(r)) if r.reason == funga_stroma::RefusalReason::NotOwner)
                ));
                said.lock()
                    .push(format!("send: {:?}", note.try_send(Note("sent in the commit".into()))));
            })?;
        }
        How::Nests => {
            let said = cfg.said.clone();
            funga_stroma::at_commit(move || {
                say(&said, "within");
                said.lock().push("after within".into());
            })?;
        }
    }
    say(&cfg.said, "last");
    Ok(Reply(n))
}
fn on_note(m: In<Note>, said: Config<Said>) {
    said.lock().push(m.into_inner().0);
}

struct Actor(Said);
#[derive(Clone, Copy, Face)]
struct ActorFace {
    todo: To<Do>,
    count: Read<Count>,
    rows: FamilyRead<Row>,
    full: To<Unserved>,
}
impl Plugin for Actor {
    type Face = ActorFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<ActorFace, SetupError> {
        let (count, rows) = (s.state_with((), Count(0)), s.family_slot::<Row>("rows"));
        let (todo, note, full) = (
            s.message::<Do>(()),
            s.private_message::<Note>(()),
            s.message::<Unserved>(()),
        );
        s.actor(on_note, (note, self.0.clone()));
        let cfg = Cfg {
            said: self.0,
            seen: count.read_only(),
        };
        s.group(count)
            .on_with(todo, on_do, (cfg, rows, note, full))
            .declines_on(&full);
        Ok(ActorFace {
            todo,
            count: count.read_only(),
            rows: rows.read_only(),
            full,
        })
    }
}

struct Rig {
    rt: Runtime,
    said: Said,
    face: ActorFace,
    handle: funga_stroma::PluginHandle,
}
impl Rig {
    fn new(rt: Runtime) -> Self {
        let said = Said::default();
        let (handle, face) = rt.add(Actor(said.clone()), "actor").unwrap();
        Rig { rt, said, face, handle }
    }
    fn stepped() -> Self {
        Rig::new(Runtime::stepped(5))
    }
    fn ask(&self, how: How) -> Result<u64, CallError> {
        let todo = self.face.todo;
        self.rt.block_on(async move { todo.ask(Do(how)).await }).unwrap()
    }
    fn said(&self) -> Vec<String> {
        let _ = self.rt.run_until_settled(10_000);
        std::mem::take(&mut *self.said.lock())
    }
    /// Nothing of a failed handler is there, and the next one works.
    fn nothing_was_done(&self) {
        assert_eq!(self.said(), Vec::<String>::new());
        assert_eq!(self.face.count.get().unwrap().unwrap(), Count(0));
        assert_eq!(self.ask(How::Ends), Ok(1));
        assert_eq!(self.said(), ["first, and the state is 1", "last", "sent by 1"]);
    }
}

#[test]
fn it_runs_once_after_the_writes_in_order_and_before_the_asker_has_the_answer() {
    let rig = Rig::stepped();
    let (todo, said) = (rig.face.todo, rig.said.clone());
    let at_the_answer = rig.rt.block_on(async move {
        todo.ask(Do(How::Ends)).await.unwrap();
        said.lock().clone()
    });
    assert_eq!(at_the_answer.unwrap()[..2], ["first, and the state is 1", "last"]);
    assert_eq!(rig.said(), ["first, and the state is 1", "last", "sent by 1"]);
}

#[test]
fn the_same_on_the_real_runtime() {
    let rig = Rig::new(Runtime::builder().native_workers(2).build());
    for n in 1..=200 {
        assert_eq!(rig.ask(How::Ends), Ok(n));
        let mut said = std::mem::take(&mut *rig.said.lock());
        said.retain(|s| !s.starts_with("sent"));
        assert_eq!(said, [format!("first, and the state is {n}"), "last".into()]);
    }
}

#[test]
fn an_error_or_a_panic_of_the_handler_drops_it() {
    for how in [How::Fails, How::Panics] {
        let rig = Rig::stepped();
        assert!(rig.ask(how).is_err());
        rig.nothing_was_done();
    }
}

#[test]
fn a_crash_at_any_wait_drops_it() {
    let rig = Rig::stepped();
    rig.rt.set_await_hook(|p| match p.kind {
        AwaitPointKind::TaskSuspend if p.target.contains("at_commit/Count@1") => {
            CrashAction::Crash("on purpose".into())
        }
        _ => CrashAction::Continue,
    });
    assert!(matches!(rig.ask(How::Waits), Err(CallError::Crashed(_))));
    rig.rt.clear_await_hook();
    rig.nothing_was_done();
}

#[test]
fn a_handler_that_is_stopped_before_its_commit_drops_it() {
    let rig = Rig::stepped();
    let todo = rig.face.todo;
    let asked = rig.rt.block_on(async move { todo.try_send(Do(How::Waits)) }).unwrap();
    assert_eq!(asked, Ok(()));
    let _ = rig.rt.run_until_settled(10_000);
    assert_eq!(
        Arc::strong_count(&rig.said),
        4,
        "the test, two actors' wiring, and what waits for the commit"
    );
    rig.rt.remove(rig.handle);
    let _ = rig.rt.run_until_settled(10_000);
    assert_eq!(*rig.said.lock(), Vec::<String>::new());
    assert_eq!(Arc::strong_count(&rig.said), 1, "what it held has been dropped");
}

#[test]
fn a_decline_drops_it_and_the_run_that_succeeds_says_it_once() {
    let rig = Rig::stepped();
    let (full, todo) = (rig.face.full, rig.face.todo);
    rig.rt
        .block_on(async move { while full.try_send(Unserved).is_ok() {} })
        .unwrap();
    rig.rt
        .block_on(async move { todo.try_send(Do(How::Declines)) })
        .unwrap()
        .unwrap();
    assert_eq!(rig.said(), Vec::<String>::new());
    assert_eq!(rig.rt.parked_inputs(), 1);
    // Now there is room: the same input is run again.
    rig.rt.add(Serves, "serves").unwrap();
    assert_eq!(rig.said(), ["first, and the state is 1", "last", "sent by 1"]);
}

#[test]
fn a_panic_in_one_undoes_nothing_and_the_next_one_runs() {
    let rig = Rig::stepped();
    assert_eq!(rig.ask(How::PanicsAtCommit), Ok(1));
    assert_eq!(rig.said(), ["first, and the state is 1", "last", "sent by 1"]);
    assert_eq!(rig.rt.commit_send_failures(), 1);
    let logs = rig.rt.commit_send_failure_logs();
    assert!(
        logs.iter()
            .any(|l| l.contains("stroma::at_commit") && l.contains("in the commit")),
        "{logs:?}"
    );
    assert_eq!(rig.ask(How::Ends), Ok(2), "the actor goes on");
}

#[test]
fn a_write_in_it_is_refused_and_a_send_in_it_goes_at_once_after_the_handlers_own() {
    let rig = Rig::stepped();
    assert_eq!(rig.ask(How::Oversteps), Ok(1));
    assert_eq!(
        rig.said(),
        [
            "first, and the state is 1",
            "put: true",
            "send: Ok(())",
            "last",
            "sent by 1",
            "sent in the commit"
        ]
    );
    let rows = rig.face.rows;
    assert_eq!(
        rig.rt.block_on(async move { rows.keys_limited(.., 9).await }).unwrap(),
        [1]
    );
}

#[test]
fn within_another_one_and_where_there_is_no_handler_it_runs_at_once() {
    let rig = Rig::stepped();
    assert_eq!(rig.ask(How::Nests), Ok(1));
    assert_eq!(
        rig.said(),
        [
            "first, and the state is 1",
            "within",
            "after within",
            "last",
            "sent by 1"
        ]
    );

    let said = Said::default();
    say(&said, "outside any runtime");
    assert_eq!(*said.lock(), ["outside any runtime"]);
    struct Tasks(Said);
    impl Plugin for Tasks {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let said = self.0;
            let task = async move {
                say(&said, "in a task");
                said.lock().push("the line after it".into());
            };
            s.native_tasks()
                .spawn("t", task)
                .map_err(|e| SetupError::new("t", format!("{e:?}"), ""))
        }
    }
    rig.rt.add(Tasks(said.clone()), "tasks").unwrap();
    let _ = rig.rt.run_until_settled(10_000);
    assert_eq!(said.lock()[1..], ["in a task", "the line after it"]);
}

/// `inner` is mounted by `outer`: one commit for both, or none.
struct Outer {
    said: Said,
    fails: bool,
}
struct Inner(Said);
impl Plugin for Inner {
    type Face = StateSlot<Count>;
    fn build(self, _: Key, s: &mut Setup) -> Result<StateSlot<Count>, SetupError> {
        let count = s.state_with((), Count(7));
        let (said, seen) = (self.0, count.read_only());
        let there = move || said.lock().push(format!("inner: {:?}", seen.get()));
        funga_stroma::at_commit(there).map_err(|e| SetupError::new("inner", format!("{e:?}"), ""))?;
        Ok(count)
    }
}
impl Plugin for Outer {
    type Face = Read<Count>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Read<Count>, SetupError> {
        say(&self.said, "outer before");
        let count = s.add(Inner(self.said.clone()), "inner")?;
        say(&self.said, "outer after");
        assert!(self.said.lock().is_empty(), "nothing before the build is through");
        if self.fails {
            return Err(SetupError::new("outer", "on purpose", ""));
        }
        Ok(count.read_only())
    }
}

#[test]
fn in_build_it_runs_when_what_build_wrote_is_there() {
    for fails in [false, true] {
        let rt = Runtime::stepped(6);
        let said = Said::default();
        assert_eq!(
            rt.add(
                Outer {
                    said: said.clone(),
                    fails
                },
                "outer"
            )
            .is_err(),
            fails
        );
        let expected: &[&str] = if fails {
            &[]
        } else {
            &["outer before", "inner: Ok(Some(Count(7)))", "outer after"]
        };
        assert_eq!(*said.lock(), expected);
    }
}

/// Every other kind of handler: an event's, a state's, and one that is run within the pass of the write it depends on.
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "at_commit/Happened@1", key = ())]
struct Happened(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "at_commit/Doubled@1", key = ())]
struct Doubled(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "at_commit/Base@1", key = ())]
struct Base(u64);
struct Others(Said);
impl Plugin for Others {
    type Face = To<Note>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Note>, SetupError> {
        let base = s.state_with((), Base(0));
        let doubled = s.state::<Doubled>(());
        let happened = s.private_event::<Happened>(());
        let start = s.message::<Note>(());
        let said = self.0;
        let starter = |_: In<Note>, st: &mut Base, happened: Emit<Happened>| -> Result<(), CallError> {
            st.0 += 1;
            happened.emit(Happened(st.0))
        };
        s.group(base).on_with(start, starter, happened);
        s.actor_to(
            |w: Watch<Base>, said: Config<Said>| {
                say(&said, format!("pass {}", w.0));
                Out(Doubled(w.0 * 2))
            },
            (base.read_only(), said.clone()),
            doubled,
        );
        let heard: EventRead<Happened> = happened.read_only();
        s.actor(
            |e: In<Happened>, said: Config<Said>| say(&said, format!("event {}", e.into_inner().0)),
            (heard, said.clone()),
        );
        s.actor(
            |w: Watch<Doubled>, said: Config<Said>| say(&said, format!("watch {}", w.0)),
            (doubled.read_only(), said),
        );
        Ok(start)
    }
}

#[test]
fn it_goes_with_the_commit_of_every_kind_of_handler() {
    let rt = Runtime::stepped(7);
    let said = Said::default();
    let (_, start) = rt.add(Others(said.clone()), "others").unwrap();
    let _ = rt.run_until_settled(10_000);
    said.lock().clear();
    rt.block_on(async move { start.ask(Note(String::new())).await })
        .unwrap()
        .unwrap();
    let _ = rt.run_until_settled(10_000);
    let mut all = said.lock().clone();
    all.sort();
    assert_eq!(all, ["event 1", "pass 1", "watch 2"]);
}

/// On the real runtime, many at once, with failures between: exactly what was committed was said, in the order of the commits.
#[test]
fn what_is_said_is_what_was_committed() {
    let rig = Rig::new(Runtime::builder().native_workers(3).build());
    let todo = rig.face.todo;
    let all_noted = |asked: u64| {
        let committed = asked - asked.div_ceil(3);
        let start = std::time::Instant::now();
        // Both: a note is sent with the commit, and may be heard before what is done at the commit is.
        let there = |what: &str| rig.said.lock().iter().filter(|s| s.starts_with(what)).count();
        while there("sent by").min(there("last")) < usize::try_from(committed).unwrap() {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "waiting for {committed}, have {}; full: {:?}",
                rig.said.lock().len(),
                rig.rt.full_passed_over()
            );
            std::thread::sleep(Duration::from_micros(200));
        }
        committed
    };
    for n in 0..2_000u64 {
        let how = if n % 3 == 0 { How::Fails } else { How::Ends };
        rig.rt
            .block_on(async move {
                while todo.try_send(Do(how)) == Err(CallError::Full) {
                    funga_stroma::sleep(Duration::from_micros(200)).await.unwrap();
                }
            })
            .unwrap();
        // Not more at once than the queue of the notes holds: a handler whose note is answered `Full` fails, and then fewer are committed.
        if n % 32 == 31 {
            all_noted(n + 1);
        }
    }
    let committed = all_noted(2_000);
    let firsts: Vec<String> = rig
        .said
        .lock()
        .iter()
        .filter(|s| s.starts_with("first"))
        .cloned()
        .collect();
    assert_eq!(
        firsts,
        (1..=committed)
            .map(|n| format!("first, and the state is {n}"))
            .collect::<Vec<_>>()
    );
}
