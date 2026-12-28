//! Request hand-on (`hand_on`): a desk stands in front of many keyed members, hands each request
//! on together with the obligation to answer, and is free immediately while the asker receives the
//! member's reply.
//!
//! Every test runs on both stepped and real runtimes where applicable, and verifies that every
//! request settles cleanly on the runtime ledger.
use funga_stroma::{
    AskFut, CallError, Codec, Config, Ctx, Face, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin,
    PluginHandle, Reply, Runtime, Setup, SetupError, State, To, ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

// Kinds

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum Work {
    Answer,
    Fail,
    Crash,
    Sleep(u64),
    /// Work in steps of 5 ms for as long as somebody waits.
    WhileWanted,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum Do {
    HandOn,
    /// Put the member into the family first, in the same handler.
    AddAndHandOn,
    AnswerHere,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Read@1", key = (), reply = Output)]
struct ReadReq {
    id: String,
    n: u64,
    desk: Do,
    work: Work,
}

fn read(id: &str, n: u64, work: Work) -> ReadReq {
    ReadReq {
        id: id.into(),
        n,
        desk: Do::HandOn,
        work,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/KeeperRead@1", key = String, reply = Output)]
struct KeeperRead {
    n: u64,
    work: Work,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct Output {
    by: String,
    n: u64,
    /// What the member could see of the way here.
    through: Vec<String>,
}

fn by_desk(n: u64) -> Output {
    Output {
        by: "desk".into(),
        n,
        through: vec![],
    }
}

fn by_member(id: &str, n: u64) -> Output {
    Output {
        by: id.into(),
        n,
        through: vec!["hand_on/Read@1".into()],
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Edit@1", key = (), reply = Result<(), String>)]
struct Edit {
    id: String,
    there: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on/Row@1", key = String)]
struct Row(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on/DeskState@1", key = ())]
struct DeskState(u64);

type Trace = Arc<Mutex<Vec<(String, u64)>>>;

// The desk and its members

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Group,
    Actor,
    AsyncActor,
}

struct Terminals {
    desk: Kind,
    trace: Trace,
}

#[derive(Clone, Copy, Face)]
struct TerminalsFace {
    read: To<ReadReq>,
    edit: To<Edit>,
}

fn serve(
    m: In<ReadReq>,
    keepers: ToFamily<KeeperRead>,
    rows: Option<FamilySlot<Row>>,
) -> Result<HandedOn<Output>, HandlerErr> {
    let (read, asker) = m.into_parts();
    if read.desk == Do::AnswerHere {
        return Ok(HandedOn::answer(by_desk(read.n)));
    }
    if let (Do::AddAndHandOn, Some(rows)) = (&read.desk, rows) {
        rows.put(read.id.clone(), Row(read.n))?;
    }
    keepers.hand_on(
        read.id,
        KeeperRead {
            n: read.n,
            work: read.work,
        },
        asker,
    )
}

fn desk_group(
    m: In<ReadReq>,
    st: &mut DeskState,
    keepers: ToFamily<KeeperRead>,
    rows: FamilySlot<Row>,
) -> Result<HandedOn<Output>, HandlerErr> {
    st.0 += 1;
    serve(m, keepers, Some(rows))
}

fn desk_actor(m: In<ReadReq>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Output>, HandlerErr> {
    serve(m, keepers, None)
}

async fn desk_async(m: In<ReadReq>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Output>, HandlerErr> {
    funga_stroma::sleep(Duration::from_millis(1)).await?;
    serve(m, keepers, None)
}

fn on_edit(m: In<Edit>, _: &mut DeskState, rows: FamilySlot<Row>) -> Reply<Result<(), String>> {
    let e = m.into_inner();
    let done = if e.there {
        rows.put(e.id, Row(0))
    } else {
        rows.remove(e.id)
    };
    Reply(done.map_err(|e| e.to_string()))
}

async fn keep(
    m: In<KeeperRead>,
    name: Config<String>,
    trace: Config<Trace>,
    ctx: Ctx,
) -> Result<Reply<Output>, HandlerErr> {
    trace.lock().push((name.to_string(), m.n));
    let answer = Output {
        by: name.to_string(),
        n: m.n,
        through: ctx.handed_on_through(),
    };
    match m.work.clone() {
        Work::Answer => {}
        Work::Fail => return Err(HandlerErr::Text("the member says no".into())),
        Work::Crash => panic!("the member crashes"),
        Work::Sleep(ms) => funga_stroma::sleep(Duration::from_millis(ms)).await?,
        Work::WhileWanted => {
            while m.is_wanted() {
                funga_stroma::sleep(Duration::from_millis(5)).await?;
            }
            trace.lock().push((format!("{} stopped", *name), m.n));
        }
    }
    Ok(Reply(answer))
}

impl Plugin for Terminals {
    type Face = TerminalsFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<TerminalsFace, SetupError> {
        let rows = s.family_slot::<Row>(());
        let desk = s.state_with((), DeskState::default());
        let (read, edit) = (s.message::<ReadReq>(()), s.message::<Edit>(()));
        let keepers = s.to_family::<KeeperRead>();
        match self.desk {
            Kind::Group => {
                s.group(desk)
                    .on_with(read, desk_group, (keepers, rows))
                    .on_with(edit, on_edit, rows);
            }
            Kind::Actor => {
                s.group(desk).on_with(edit, on_edit, rows);
                s.actor(desk_actor, (read, keepers));
            }
            Kind::AsyncActor => {
                s.group(desk).on_with(edit, on_edit, rows);
                s.actor(desk_async, (read, keepers));
            }
        }
        let trace = self.trace;
        s.for_each_in(rows, move |id, _row, s| {
            let read = s.message::<KeeperRead>(id.clone());
            s.actor(keep, (read, id, trace.clone()));
            Ok(())
        });
        Ok(TerminalsFace { read, edit })
    }
}

// Helpers

struct T {
    rt: Runtime,
    name: &'static str,
}

impl T {
    #[track_caller]
    fn wait<R: Send + 'static>(&self, f: impl Future<Output = R> + Send + 'static) -> R {
        let limit = Duration::from_secs(if self.rt.is_stepped() { 100_000 } else { 20 });
        let sleep = self.rt.host_system().rt.sleep(limit);
        let got = self.rt.block_on(async move {
            match (funga_stroma_core::seam::Select2 {
                a: Box::pin(f),
                b: Box::pin(sleep),
            })
            .await
            {
                funga_stroma_core::seam::Either::Left(r) => Some(r),
                funga_stroma_core::seam::Either::Right(()) => None,
            }
        });
        match got.unwrap() {
            Some(r) => r,
            None => panic!("{}: no answer within {limit:?}", self.name),
        }
    }
    fn until(&self, what: &str, done: impl Fn() -> bool) {
        let start = Instant::now();
        for turn in 0.. {
            if done() {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(20) && turn < 200_000,
                "{}: waited for {what}",
                self.name
            );
            self.pass(1);
        }
    }
    fn pass(&self, ms: u64) {
        if self.rt.is_stepped() {
            let _ = self.rt.advance_by(Duration::from_millis(ms), 100_000);
        } else {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
    fn terminals(&self, desk: Kind, ids: &[&str]) -> (PluginHandle, TerminalsFace, Trace) {
        let trace = Trace::default();
        let (h, face) = self
            .rt
            .add(
                Terminals {
                    desk,
                    trace: trace.clone(),
                },
                "terminals",
            )
            .unwrap();
        for id in ids {
            self.edit(face, id, true);
            assert_eq!(
                self.wait(face.read.ask(read(id, 0, Work::Answer))),
                Ok(by_member(id, 0)),
                "{}",
                self.name
            );
        }
        trace.lock().clear();
        (h, face, trace)
    }
    fn edit(&self, face: TerminalsFace, id: &str, there: bool) {
        assert_eq!(self.wait(face.edit.ask(Edit { id: id.into(), there })), Ok(Ok(())));
    }
    fn settled(&self) {
        let sys = self.rt.host_system();
        let open = || -> Vec<String> {
            let mine = sys
                .detailed_slot_facts()
                .into_iter()
                .filter(|f| f.kind.starts_with("hand_on"));
            mine.filter(|f| f.inflight != 0)
                .map(|f| format!("{} waits for {}", f.inflight, f.label))
                .collect()
        };
        let start = Instant::now();
        while !open().is_empty() || sys.ledger.outstanding() != 0 {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "{}: open: {:?}, {:?}",
                self.name,
                open(),
                sys.ledger
            );
            self.pass(1);
        }
        let broken: Vec<_> = self
            .rt
            .check_invariants()
            .into_iter()
            .filter(|v| !v.contains("neither answered nor reported"))
            .collect();
        assert!(broken.is_empty(), "{}: {broken:?}", self.name);
    }
}

fn on_both(test: impl Fn(&T)) {
    let stepped = T {
        rt: Runtime::stepped(11),
        name: "stepped",
    };
    test(&stepped);
    stepped.settled();
    let real = T {
        rt: Runtime::builder().native_workers(3).build(),
        name: "real",
    };
    test(&real);
    real.settled();
}

fn is_gone<R: std::fmt::Debug>(r: Result<R, CallError>) -> bool {
    matches!(r, Err(CallError::Gone(_)))
}

trait SpawnAll {
    fn spawn_all(&self, asks: Vec<AskFut<Output>>) -> Arc<Mutex<Vec<Result<Output, CallError>>>>;
}
impl SpawnAll for Runtime {
    fn spawn_all(&self, asks: Vec<AskFut<Output>>) -> Arc<Mutex<Vec<Result<Output, CallError>>>> {
        let done = Arc::new(Mutex::new(Vec::new()));
        for a in asks {
            let done = done.clone();
            self.spawn_background("asker", async move {
                let r = a.await;
                done.lock().push(r);
            });
        }
        done
    }
}

// One answer or one error

#[test]
fn the_asker_gets_the_members_answer_from_every_kind_of_desk() {
    on_both(|t| {
        for desk in [Kind::Group, Kind::Actor, Kind::AsyncActor] {
            let (h, face, _) = t.terminals(desk, &["a", "b"]);
            assert_eq!(
                t.wait(face.read.ask(read("a", 1, Work::Answer))),
                Ok(by_member("a", 1)),
                "{desk:?}"
            );
            assert_eq!(
                t.wait(face.read.ask(read("b", 2, Work::Sleep(3)))),
                Ok(by_member("b", 2)),
                "{desk:?}"
            );
            let here = ReadReq {
                desk: Do::AnswerHere,
                ..read("a", 3, Work::Answer)
            };
            assert_eq!(t.wait(face.read.ask(here)), Ok(by_desk(3)), "{desk:?}");
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

#[test]
fn the_desk_is_free_while_a_member_works() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["slow", "quick"]);
        let slow = face.read.ask(read("slow", 1, Work::WhileWanted));
        t.until("the slow member to start", || !trace.lock().is_empty());
        // The slow one never ends by itself: were the desk held up, this would not come back.
        assert_eq!(
            t.wait(face.read.ask(read("quick", 2, Work::Answer))),
            Ok(by_member("quick", 2))
        );
        drop(slow);
        t.until("the slow member to see that nobody waits", || {
            trace.lock().last() == Some(&("slow stopped".into(), 1))
        });
    });
}

#[test]
fn the_members_error_and_its_crash_reach_the_asker_and_the_member_goes_on() {
    on_both(|t| {
        let (_h, face, _) = t.terminals(Kind::Group, &["a"]);
        let fails = face.read.ask(read("a", 1, Work::Fail));
        let crashes = face.read.ask(read("a", 2, Work::Crash));
        let after = face.read.ask(read("a", 3, Work::Answer));
        assert_eq!(t.wait(fails), Err(CallError::Failed("the member says no".into())));
        assert!(matches!(t.wait(crashes), Err(CallError::Crashed(_))));
        // A crash is not the end of the member: what waited behind it is served.
        assert_eq!(t.wait(after), Ok(by_member("a", 3)));
    });
}

#[test]
fn a_member_that_never_was_is_gone_at_once() {
    on_both(|t| {
        for desk in [Kind::Group, Kind::Actor, Kind::AsyncActor] {
            let (h, face, _) = t.terminals(desk, &["a"]);
            let slots = t.rt.live_slot_count();
            assert!(
                is_gone(t.wait(face.read.ask(read("nobody", 1, Work::Answer)))),
                "{} {desk:?}",
                t.name
            );
            assert_eq!(
                t.rt.live_slot_count(),
                slots,
                "asking for a wrong key leaves nothing behind"
            );
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

#[test]
fn a_member_removed_while_requests_wait_and_while_one_is_served_answers_gone() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
        let served = face.read.ask(read("a", 1, Work::Sleep(60_000)));
        let waiting: Vec<_> = (2..6).map(|n| face.read.ask(read("a", n, Work::Answer))).collect();
        t.until("the first to be served", || !trace.lock().is_empty());
        t.edit(face, "a", false);
        assert!(is_gone(t.wait(served)), "{}", t.name);
        for w in waiting {
            assert!(is_gone(t.wait(w)), "{}", t.name);
        }
        t.until("the member to be gone for new requests too", || {
            is_gone(t.wait(face.read.ask(read("a", 9, Work::Answer))))
        });
        assert_eq!(
            *trace.lock(),
            vec![("a".to_string(), 1)],
            "nothing that waited was started"
        );
    });
}

#[test]
fn a_whole_plugin_removed_leaves_no_asker_without_a_word() {
    on_both(|t| {
        let (h, face, trace) = t.terminals(Kind::Group, &["a", "b"]);
        let asked: Vec<_> = (0..20)
            .map(|n| {
                face.read
                    .ask(read(if n % 2 == 0 { "a" } else { "b" }, n, Work::Sleep(60_000)))
            })
            .collect();
        t.until("both members to be busy", || trace.lock().len() == 2);
        t.rt.remove(h);
        for a in asked {
            let r = t.wait(a);
            assert!(
                matches!(r, Err(CallError::Gone(_) | CallError::Stopped)),
                "{}: {r:?}",
                t.name
            );
        }
    });
}

// A member on its way

#[test]
fn a_member_put_into_the_family_a_moment_ago_is_waited_for() {
    on_both(|t| {
        let (_h, face, _) = t.terminals(Kind::Group, &[]);
        for n in 0..50 {
            let id = format!("new-{n}");
            let ask = ReadReq {
                desk: Do::AddAndHandOn,
                ..read(&id, n, Work::Answer)
            };
            assert_eq!(t.wait(face.read.ask(ask)), Ok(by_member(&id, n)), "{}", t.name);
        }
    });
}

#[test]
fn a_member_taken_out_again_before_it_was_mounted_is_gone() {
    on_both(|t| {
        let (_h, face, _) = t.terminals(Kind::Group, &[]);
        for n in 0..50 {
            let id = format!("brief-{n}");
            let asked = face.read.ask(ReadReq {
                desk: Do::AddAndHandOn,
                ..read(&id, n, Work::Answer)
            });
            let removed = face.edit.ask(Edit {
                id: id.clone(),
                there: false,
            });
            // On the real runtime the member may have been quicker; silence is what may not happen.
            let r = t.wait(asked);
            assert!(
                r == Ok(by_member(&id, n)) || matches!(r, Err(CallError::Gone(_))),
                "{}: {r:?}",
                t.name
            );
            assert_eq!(t.wait(removed), Ok(Ok(())));
        }
    });
}

/// Blocks a `for_each_in` callback on a worker thread as a slow `build` would.
#[derive(Clone, Default)]
struct Gate(Arc<(AtomicBool, AtomicBool)>);

struct Closed(Gate);
impl Drop for Closed {
    fn drop(&mut self) {
        self.0.open();
    }
}
impl Gate {
    #[must_use]
    fn close(&self) -> Closed {
        self.0.0.store(true, Ordering::SeqCst);
        Closed(self.clone())
    }
    fn open(&self) {
        self.0.0.store(false, Ordering::SeqCst);
    }
    fn pass(&self) {
        while self.0.0.load(Ordering::SeqCst) {
            self.0.1.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn is_holding(&self) -> bool {
        self.0.1.load(Ordering::SeqCst)
    }
}

struct Held {
    nested: bool,
    gate: Gate,
    trace: Trace,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on/Outer@1", key = String)]
struct Outer(u64);

fn edit_held(
    m: In<Edit>,
    _: &mut DeskState,
    rows: FamilySlot<Row>,
    outer: FamilySlot<Outer>,
) -> Reply<Result<(), String>> {
    let e = m.into_inner();
    let done = match (e.id.starts_with("outer"), e.there) {
        (true, true) => outer.put(e.id, Outer(0)),
        (true, false) => outer.remove(e.id),
        (false, true) => rows.put(e.id, Row(0)),
        (false, false) => rows.remove(e.id),
    };
    Reply(done.map_err(|e| e.to_string()))
}

fn members(s: &mut Setup, rows: FamilySlot<Row>, gate: Gate, trace: Trace) {
    s.for_each_in(rows, move |id, _row, s| {
        gate.pass();
        let read = s.message::<KeeperRead>(id.clone());
        s.actor(keep, (read, id, trace.clone()));
        Ok(())
    });
}

impl Plugin for Held {
    type Face = TerminalsFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<TerminalsFace, SetupError> {
        let (rows, outer) = (s.family_slot::<Row>(()), s.family_slot::<Outer>(()));
        let desk = s.state_with((), DeskState::default());
        let (read, edit) = (s.message::<ReadReq>(()), s.message::<Edit>(()));
        let keepers = s.to_family::<KeeperRead>();
        s.group(desk)
            .on_with(read, desk_group, (keepers, rows))
            .on_with(edit, edit_held, (rows, outer));
        let (gate, trace) = (self.gate, self.trace);
        if self.nested {
            s.for_each_in(outer, move |id, _row, s| {
                gate.pass();
                if id == "outer" {
                    members(s, rows, Gate::default(), trace.clone());
                }
                Ok(())
            });
        } else {
            members(s, rows, gate, trace);
        }
        Ok(TerminalsFace { read, edit })
    }
}

fn is_answered(t: &T, asks: Vec<AskFut<Output>>) -> Arc<Mutex<Vec<Result<Output, CallError>>>> {
    let done = t.rt.spawn_all(asks);
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        done.lock().is_empty(),
        "answered while the member was still on its way: {:?}",
        done.lock()
    );
    done
}

/// Real runtime only: `Gate` blocks a worker thread, which would stall the single-threaded stepped runtime.
#[test]
fn a_row_counts_as_on_its_way_from_the_commit_that_puts_it_there() {
    let t = T {
        rt: Runtime::builder().native_workers(3).build(),
        name: "real",
    };
    let (gate, trace) = (Gate::default(), Trace::default());
    let (_h, face) =
        t.rt.add(
            Held {
                nested: false,
                gate: gate.clone(),
                trace,
            },
            (),
        )
        .unwrap();
    t.edit(face, "here", true);
    assert_eq!(
        t.wait(face.read.ask(read("here", 1, Work::Answer))),
        Ok(by_member("here", 1))
    );
    let _gate = gate.close();
    t.edit(face, "first", true);
    t.until("the for_each_in to be held", || gate.is_holding());
    // It has not seen these two yet, and one of them is removed before it does.
    t.edit(face, "new", true);
    t.edit(face, "brief", true);
    let asked = ["first", "new", "brief"].map(|id| face.read.ask(read(id, 2, Work::Answer)));
    // An existing member still serves meanwhile, even after its row is removed and before its child tears down.
    assert_eq!(
        t.wait(face.read.ask(read("here", 3, Work::Answer))),
        Ok(by_member("here", 3))
    );
    t.edit(face, "here", false);
    assert_eq!(
        t.wait(face.read.ask(read("here", 4, Work::Answer))),
        Ok(by_member("here", 4))
    );
    t.edit(face, "brief", false);
    let done = is_answered(&t, asked.into());
    gate.open();
    t.until("the three to be answered", || done.lock().len() == 3);
    let done = std::mem::take(&mut *done.lock());
    assert!(
        done.contains(&Ok(by_member("first", 2))) && done.contains(&Ok(by_member("new", 2))),
        "{done:?}"
    );
    assert!(
        done.into_iter().any(is_gone),
        "the one that was taken out before it was mounted"
    );
    t.until("the removed one to be gone", || {
        is_gone(t.wait(face.read.ask(read("here", 5, Work::Answer))))
    });
    t.settled();
}

#[test]
fn a_member_inside_a_child_that_is_still_to_be_mounted_is_waited_for() {
    let t = T {
        rt: Runtime::builder().native_workers(3).build(),
        name: "real",
    };
    let (gate, trace) = (Gate::default(), Trace::default());
    let (_h, face) =
        t.rt.add(
            Held {
                nested: true,
                gate: gate.clone(),
                trace,
            },
            (),
        )
        .unwrap();
    t.edit(face, "x", true);
    assert!(
        is_gone(t.wait(face.read.ask(read("x", 1, Work::Answer)))),
        "nothing is being mounted"
    );
    let _gate = gate.close();
    t.edit(face, "outer", true);
    t.until("the outer for_each_in to be held", || gate.is_holding());
    let done = is_answered(
        &t,
        vec![
            face.read.ask(read("x", 2, Work::Answer)),
            face.read.ask(read("nobody", 2, Work::Answer)),
        ],
    );
    gate.open();
    t.until("both to be answered", || done.lock().len() == 2);
    let done = std::mem::take(&mut *done.lock());
    assert!(done.contains(&Ok(by_member("x", 2))) && done.into_iter().any(is_gone));
    t.settled();
}

#[test]
fn a_member_inside_a_child_whose_turn_has_not_come_is_waited_for() {
    struct Outside(Gate, Trace);
    impl Plugin for Outside {
        type Face = TerminalsFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<TerminalsFace, SetupError> {
            let (rows, outer) = (s.family_slot::<Row>(()), s.family_slot::<Outer>(()));
            let desk = s.state_with((), DeskState::default());
            let (read, edit) = (s.message::<ReadReq>(()), s.message::<Edit>(()));
            let keepers = s.to_family::<KeeperRead>();
            s.group(desk)
                .on_with(read, desk_group, (keepers, rows))
                .on_with(edit, edit_held, (rows, outer));
            s.for_each_in(outer, move |id, _row, s| {
                if id == "outer-old" {
                    let read = s.message::<KeeperRead>("old".to_string());
                    s.actor(keep_held, (read, "old".to_string(), self.0.clone(), self.1.clone()));
                } else {
                    members(s, rows, Gate::default(), self.1.clone());
                }
                Ok(())
            });
            Ok(TerminalsFace { read, edit })
        }
    }
    let t = T {
        rt: Runtime::builder().native_workers(5).build(),
        name: "real",
    };
    let work = Gate::default();
    let (_h, face) = t.rt.add(Outside(work.clone(), Trace::default()), ()).unwrap();
    t.edit(face, "outer-old", true);
    assert_eq!(
        t.wait(face.read.ask(read("old", 1, Work::Answer))),
        Ok(by_member("old", 1))
    );
    let _work = work.close();
    let busy = face.read.ask(read("old", 100, Work::Answer));
    t.until("the old child to be busy", || work.is_holding());
    t.edit(face, "outer-old", false);
    t.until("the old child to be on its way out", || {
        t.rt.host_system().children_leaving() == 1
    });
    t.edit(face, "x", true);
    t.edit(face, "outer-new", true);
    let x = is_answered(&t, vec![face.read.ask(read("x", 2, Work::Answer))]);
    work.open();
    t.until("x to answer", || !x.lock().is_empty());
    assert_eq!(*x.lock(), [Ok(by_member("x", 2))]);
    let _ = t.wait(busy);
    t.settled();
}

/// Concurrent mount and first request at varying delays: checking the slot and `for_each_in` must
/// never race into a spurious `Gone`.
#[test]
fn a_new_member_is_found_at_every_moment_of_its_mount() {
    let t = T {
        rt: Runtime::builder().native_workers(3).build(),
        name: "real",
    };
    let (_h, face, _) = t.terminals(Kind::Group, &[]);
    for n in 0..3_000u64 {
        let id = format!("m{n}");
        t.edit(face, &id, true);
        let at = Instant::now();
        while at.elapsed() < Duration::from_nanos(n % 300 * 200) {
            std::hint::spin_loop();
        }
        assert_eq!(
            t.wait(face.read.ask(read(&id, n, Work::Answer))),
            Ok(by_member(&id, n)),
            "after {:?}",
            at.elapsed()
        );
        if n > 20 {
            t.edit(face, &format!("m{}", n - 20), false);
        }
    }
    t.settled();
}

#[test]
fn a_member_whose_mount_fails_is_gone() {
    struct Broken;
    impl Plugin for Broken {
        type Face = TerminalsFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<TerminalsFace, SetupError> {
            let rows = s.family_slot::<Row>(());
            let desk = s.state_with((), DeskState::default());
            let (read, edit) = (s.message::<ReadReq>(()), s.message::<Edit>(()));
            let keepers = s.to_family::<KeeperRead>();
            s.group(desk)
                .on_with(read, desk_group, (keepers, rows))
                .on_with(edit, on_edit, rows);
            s.for_each_in(rows, move |id, _row, s| {
                if id.starts_with("bad") {
                    return Err(SetupError::new("member", "cannot be built", "nothing"));
                }
                s.message::<KeeperRead>(id);
                Ok(())
            });
            Ok(TerminalsFace { read, edit })
        }
    }
    on_both(|t| {
        let (_h, face) = t.rt.add(Broken, ()).unwrap();
        for id in ["bad", "unserved"] {
            let ask = ReadReq {
                desk: Do::AddAndHandOn,
                ..read(id, 1, Work::Answer)
            };
            assert!(is_gone(t.wait(face.read.ask(ask))), "{} {id}", t.name);
        }
    });
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/EditMany@1", key = (), reply = Result<(), String>)]
struct EditMany {
    out: Vec<String>,
    r#in: Vec<String>,
}

#[derive(Clone, Copy, Face)]
struct SteppedFace {
    read: To<ReadReq>,
    edit: To<EditMany>,
}

struct Steps {
    /// Mounting `a` waits here.
    mount: Gate,
    /// Serving request 100 waits here.
    work: Gate,
    trace: Trace,
}

fn edit_many(m: In<EditMany>, _: &mut DeskState, rows: FamilySlot<Row>) -> Reply<Result<(), String>> {
    let e = m.into_inner();
    let out = e.out.into_iter().try_for_each(|id| rows.remove(id));
    Reply(
        out.and_then(|()| e.r#in.into_iter().try_for_each(|id| rows.put(id, Row(0))))
            .map_err(|e| e.to_string()),
    )
}

fn keep_held(
    m: In<KeeperRead>,
    name: Config<String>,
    work: Config<Gate>,
    trace: Config<Trace>,
    ctx: Ctx,
) -> Reply<Output> {
    trace.lock().push((name.to_string(), m.n));
    if m.n == 100 {
        work.pass();
    }
    Reply(Output {
        by: name.to_string(),
        n: m.n,
        through: ctx.handed_on_through(),
    })
}

impl Plugin for Steps {
    type Face = SteppedFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<SteppedFace, SetupError> {
        let rows = s.family_slot::<Row>(());
        let desk = s.state_with((), DeskState::default());
        let (read, edit) = (s.message::<ReadReq>(()), s.message::<EditMany>(()));
        let keepers = s.to_family::<KeeperRead>();
        s.group(desk)
            .on_with(read, desk_group, (keepers, rows))
            .on_with(edit, edit_many, rows);
        let mut child = 0;
        s.for_each_in(rows, move |id, _row, s| {
            if id == "a" {
                self.mount.pass();
            }
            child += 1;
            self.trace.lock().push((format!("child {child}"), 0));
            let read = s.message::<KeeperRead>(id.clone());
            s.actor(keep_held, (read, id, self.work.clone(), self.trace.clone()));
            Ok(())
        });
        Ok(SteppedFace { read, edit })
    }
}

impl T {
    fn change(&self, face: SteppedFace, out: &[&str], r#in: &[&str]) {
        let many = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            self.wait(face.edit.ask(EditMany {
                out: many(out),
                r#in: many(r#in),
            })),
            Ok(Ok(()))
        );
    }
}

#[test]
fn the_desk_outlives_its_last_member() {
    on_both(|t| {
        let (_h, face, _) = t.terminals(Kind::Group, &[]);
        for n in 0..10 {
            t.edit(face, "only", true);
            assert_eq!(
                t.wait(face.read.ask(read("only", n, Work::Answer))),
                Ok(by_member("only", n)),
                "{}",
                t.name
            );
            t.edit(face, "only", false);
            t.until("the last member to go", || {
                is_gone(t.wait(face.read.ask(read("only", 100, Work::Answer))))
            });
        }
    });
}

#[test]
fn a_row_seen_and_missed_and_put_back_is_on_its_way() {
    let t = T {
        rt: Runtime::builder().native_workers(5).build(),
        name: "real",
    };
    let (mount, work, trace) = (Gate::default(), Gate::default(), Trace::default());
    let (_h, face) =
        t.rt.add(
            Steps {
                mount: mount.clone(),
                work: work.clone(),
                trace,
            },
            (),
        )
        .unwrap();
    t.change(face, &[], &["old"]);
    assert_eq!(
        t.wait(face.read.ask(read("old", 1, Work::Answer))),
        Ok(by_member("old", 1))
    );
    let _work = work.close();
    let busy = face.read.ask(read("old", 100, Work::Answer));
    t.until("the old member to be busy", || work.is_holding());
    let _mount = mount.close();
    t.change(face, &["old"], &["a", "b"]);
    t.until("a to be mounted", || mount.is_holding());
    t.change(face, &["b"], &[]);
    mount.open();
    assert_eq!(t.wait(face.read.ask(read("a", 2, Work::Answer))), Ok(by_member("a", 2)));
    t.until("old to be on its way out", || {
        t.rt.host_system().children_leaving() == 1
    });
    t.change(face, &[], &["b"]);
    let b = is_answered(&t, vec![face.read.ask(read("b", 3, Work::Answer))]);
    work.open();
    t.until("b to answer", || !b.lock().is_empty());
    assert_eq!(*b.lock(), [Ok(by_member("b", 3))]);
    let _ = t.wait(busy);
    t.settled();
}

/// A row removed and re-added produces two distinct children: requests queued for the first are
/// answered `Gone` (or served by it), while requests asked after re-adding wait for the second.
#[test]
fn a_request_is_for_the_member_that_was_there_when_it_was_asked() {
    let t = T {
        rt: Runtime::builder().native_workers(5).build(),
        name: "real",
    };
    let (mount, work, trace) = (Gate::default(), Gate::default(), Trace::default());
    let (_h, face) =
        t.rt.add(
            Steps {
                mount,
                work: work.clone(),
                trace: trace.clone(),
            },
            (),
        )
        .unwrap();
    t.change(face, &[], &["again"]);
    assert_eq!(
        t.wait(face.read.ask(read("again", 1, Work::Answer))),
        Ok(by_member("again", 1))
    );
    let _work = work.close();
    let busy = face.read.ask(read("again", 100, Work::Answer));
    t.until("the old child to be busy", || work.is_holding());
    let mut to_the_old = vec![face.read.ask(read("again", 2, Work::Answer))];
    t.change(face, &["again"], &[]);
    t.until("the old child to be on its way out", || {
        t.rt.host_system().children_leaving() == 1
    });
    to_the_old.push(face.read.ask(read("again", 3, Work::Answer)));
    assert_eq!(
        t.wait(face.read.ask(ReadReq {
            desk: Do::AnswerHere,
            ..read("again", 0, Work::Answer)
        })),
        Ok(by_desk(0))
    );
    t.change(face, &[], &["again"]);
    let mut to_the_new = vec![
        face.read.ask(read("again", 4, Work::Answer)),
        face.read.ask(read("again", 5, Work::Answer)),
    ];
    t.pass(5);
    work.open();
    to_the_new.push(face.read.ask(read("again", 6, Work::Answer)));
    for (n, a) in (2..).zip(to_the_old) {
        let r = t.wait(a);
        assert!(
            r == Ok(by_member("again", n)) || matches!(r, Err(CallError::Gone(_))),
            "{r:?}"
        );
    }
    for (n, a) in (4..).zip(to_the_new) {
        assert_eq!(t.wait(a), Ok(by_member("again", n)));
    }
    let _ = t.wait(busy);
    let trace = trace.lock();
    let mut children = trace
        .split(|e| e.0.starts_with("child"))
        .skip(1)
        .map(|c| c.iter().map(|e| e.1).collect::<Vec<_>>());
    let (old, new) = (children.next().unwrap(), children.next().unwrap());
    assert!(
        old.starts_with(&[1, 100]) && old.iter().all(|n| [1, 100, 2, 3].contains(n)),
        "{old:?}"
    );
    assert_eq!(new, [4, 5, 6], "what was asked once the row was back, in its order");
    drop(trace);
    t.settled();
}

/// Rows written during `Plugin::build` commit after `build` returns and count as on their way meanwhile.
#[test]
fn a_member_whose_row_is_written_by_the_build_is_waited_for() {
    struct Seeded(Gate, Trace);
    impl Plugin for Seeded {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let rows = s.family_slot::<Row>("seeded");
            rows.put("seed".to_string(), Row(1))
                .map_err(|e| SetupError::new("rows", e.to_string(), "none"))?;
            let trace = self.1;
            s.for_each_in(rows, move |id, _row, s| {
                let read = s.message::<KeeperRead>(id.clone());
                s.actor(keep, (read, id, trace.clone()));
                Ok(())
            });
            self.0.pass();
            Ok(())
        }
    }
    let t = T {
        rt: Runtime::builder().native_workers(3).build(),
        name: "real",
    };
    let (_h, face, _) = t.terminals(Kind::Group, &[]);
    for _ in 0..20 {
        let gate = Gate::default();
        std::thread::scope(|s| {
            let _gate = gate.close();
            let adding = s.spawn(|| t.rt.add(Seeded(gate.clone(), Trace::default()), "seeded").unwrap());
            t.until("the build to be held", || gate.is_holding());
            let asked = is_answered(&t, vec![face.read.ask(read("seed", 1, Work::Answer))]);
            gate.open();
            t.until("the member to answer", || !asked.lock().is_empty());
            assert_eq!(*asked.lock(), [Ok(by_member("seed", 1))]);
            t.rt.remove(adding.join().unwrap().0);
        });
    }
    t.settled();
}
