//! Request hand-on transactions, decline, ordering, cycle and asker checks, request deadlines,
//! erased/byte-holding slots, one-way hand-on, and await-point crash sweeps.
use funga_stroma::{
    AskFut, Asker, CallError, Codec, Config, Ctx, Face, FamilySlot, HandedOn, HandlerErr, In, Key, Local, Message,
    Plugin, PluginHandle, Read, Reply, Runtime, Setup, SetupError, State, To, ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::Visibility;
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum Work {
    Answer,
    Crash,
    Sleep(u64),
    WhileWanted,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
enum Do {
    HandOn,
    ThenFail,
    ThenCrash,
    ThenAnswer,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Read@1", key = (), reply = Output)]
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
#[message(name = "hand_on_lim/KeeperRead@1", key = String, reply = Output)]
struct KeeperRead {
    n: u64,
    work: Work,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct Output {
    by: String,
    n: u64,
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
        through: vec!["hand_on_lim/Read@1".into()],
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Edit@1", key = (), reply = Result<(), String>)]
struct Edit {
    id: String,
    there: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on_lim/Row@1", key = String)]
struct Row(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on_lim/DeskState@1", key = ())]
struct DeskState(u64);

type Trace = Arc<Mutex<Vec<(String, u64)>>>;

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

fn serve(m: In<ReadReq>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Output>, HandlerErr> {
    let (read, asker) = m.into_parts();
    let handed = keepers.hand_on(
        read.id,
        KeeperRead {
            n: read.n,
            work: read.work,
        },
        asker,
    )?;
    match read.desk {
        Do::ThenFail => Err(CallError::Failed("the desk thought better of it".into()).into()),
        Do::ThenCrash => panic!("the desk crashes after handing on"),
        Do::ThenAnswer => {
            drop(handed);
            Ok(HandedOn::answer(by_desk(read.n)))
        }
        Do::HandOn => Ok(handed),
    }
}

fn desk_group(
    m: In<ReadReq>,
    st: &mut DeskState,
    keepers: ToFamily<KeeperRead>,
) -> Result<HandedOn<Output>, HandlerErr> {
    st.0 += 1;
    serve(m, keepers)
}

fn desk_actor(m: In<ReadReq>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Output>, HandlerErr> {
    serve(m, keepers)
}

async fn desk_async(m: In<ReadReq>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Output>, HandlerErr> {
    funga_stroma::sleep(Duration::from_millis(1)).await?;
    serve(m, keepers)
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
                    .on_with(read, desk_group, keepers)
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
                .filter(|f| f.kind.starts_with("hand_on_lim"));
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

// Handler transactions

#[test]
fn a_desk_that_ends_badly_or_answers_itself_has_handed_nothing_on() {
    on_both(|t| {
        for desk in [Kind::Group, Kind::Actor, Kind::AsyncActor] {
            let (h, face, trace) = t.terminals(desk, &["a"]);
            // More than the member's queue holds: a leaked reservation would show up as `Full`.
            for n in 0..100 {
                let ask = |d: Do| {
                    t.wait(face.read.ask(ReadReq {
                        desk: d,
                        ..read("a", n, Work::Answer)
                    }))
                };
                assert_eq!(
                    ask(Do::ThenFail),
                    Err(CallError::Failed("the desk thought better of it".into()))
                );
                assert!(matches!(ask(Do::ThenCrash), Err(CallError::Crashed(_))));
                assert_eq!(ask(Do::ThenAnswer), Ok(by_desk(n)));
            }
            assert_eq!(*trace.lock(), vec![], "{} {desk:?}", t.name);
            assert_eq!(t.wait(face.read.ask(read("a", 7, Work::Answer))), Ok(by_member("a", 7)));
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

#[test]
fn a_full_member_answers_full_and_holds_up_nobody() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a", "b"]);
        let busy = face.read.ask(read("a", 0, Work::WhileWanted));
        t.until("the member to be busy", || !trace.lock().is_empty());
        let mut waiting = Vec::new();
        for n in 1..=64 {
            waiting.push((n, face.read.ask(read("a", n, Work::Answer))));
            assert_eq!(t.wait(face.read.ask(read("b", n, Work::Answer))), Ok(by_member("b", n)));
        }
        assert_eq!(
            t.wait(face.read.ask(read("a", 65, Work::Answer))),
            Err(CallError::Full),
            "{}",
            t.name
        );
        assert_eq!(
            t.rt.decline_refusals(),
            Vec::<String>::new(),
            "a desk that does not decline has made no mistake"
        );
        drop(busy);
        for (n, w) in waiting {
            assert_eq!(t.wait(w), Ok(by_member("a", n)));
        }
    });
}

// Single slot with decline

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Job@1", key = (), reply = Output)]
struct Job(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Work@1", key = (), reply = Output)]
struct JobWork {
    n: u64,
    ms: u64,
}

struct Office {
    declines: bool,
    ms: u64,
    trace: Trace,
}

fn office(
    m: In<Job>,
    st: &mut DeskState,
    worker: To<JobWork>,
    ms: Config<u64>,
) -> Result<HandedOn<Output>, HandlerErr> {
    let (job, asker) = m.into_parts();
    st.0 += 1;
    worker.hand_on(JobWork { n: job.0, ms: *ms }, asker)
}

async fn worker(m: In<JobWork>, trace: Config<Trace>) -> Result<Reply<Output>, HandlerErr> {
    trace.lock().push(("worker".into(), m.n));
    funga_stroma::sleep(Duration::from_millis(m.ms)).await?;
    Ok(Reply(Output {
        by: "worker".into(),
        n: m.n,
        through: vec![],
    }))
}

impl Plugin for Office {
    type Face = To<Job>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Job>, SetupError> {
        let (job, work) = (s.message::<Job>(()), s.message::<JobWork>(()));
        let st = s.state_with((), DeskState::default());
        s.actor(worker, (work, self.trace));
        let group = s.group(st).on_with(job, office, (work, self.ms));
        if self.declines {
            group.declines_on(&work);
        }
        Ok(job)
    }
}

/// `None` if the desk's own queue was full.
fn refused_at_once(t: &T, mut ask: AskFut<Output>) -> Option<AskFut<Output>> {
    t.wait(async move {
        let first = std::future::poll_fn(|cx| std::task::Poll::Ready(std::pin::Pin::new(&mut ask).poll(cx))).await;
        match first {
            std::task::Poll::Ready(Err(CallError::Full)) => None,
            std::task::Poll::Ready(r) => panic!("answered at once: {r:?}"),
            std::task::Poll::Pending => Some(ask),
        }
    })
}

#[test]
fn with_declines_on_the_desk_waits_for_room_and_loses_and_reorders_nothing() {
    on_both(|t| {
        let trace = Trace::default();
        let (_h, job) =
            t.rt.add(
                Office {
                    declines: true,
                    ms: 1,
                    trace: trace.clone(),
                },
                (),
            )
            .unwrap();
        let mut asked = Vec::new();
        let start = Instant::now();
        while asked.len() < 300 {
            assert!(start.elapsed() < Duration::from_secs(20));
            let ask = job.ask(Job(asked.len() as u64));
            match refused_at_once(t, ask) {
                Some(ask) => asked.push(ask),
                None => t.pass(1),
            }
        }
        for (n, a) in asked.into_iter().enumerate() {
            assert_eq!(t.wait(a).map(|o| o.n), Ok(n as u64));
        }
        assert_eq!(
            trace.lock().iter().map(|e| e.1).collect::<Vec<_>>(),
            (0..300).collect::<Vec<_>>(),
            "{}",
            t.name
        );
        assert!(
            t.rt.decline_counts().declined > 0,
            "the worker's queue was never full, so nothing was tested"
        );
    });
}

#[test]
fn without_a_decline_a_full_slot_answers_full_and_nothing_is_logged() {
    on_both(|t| {
        let trace = Trace::default();
        let (h, job) =
            t.rt.add(
                Office {
                    declines: false,
                    ms: 60_000,
                    trace: trace.clone(),
                },
                (),
            )
            .unwrap();
        let first = job.ask(Job(0));
        t.until("the worker to be busy", || trace.lock().len() == 1);
        let asked: Vec<_> = std::iter::once(first).chain((1..65).map(|n| job.ask(Job(n)))).collect();
        assert_eq!(t.wait(job.ask(Job(99))), Err(CallError::Full), "{}", t.name);
        assert_eq!(t.rt.decline_counts(), Default::default());
        t.rt.remove(h);
        for a in asked {
            assert!(t.wait(a).is_err());
        }
    });
}

// Ordering

#[test]
fn requests_of_one_asker_to_one_member_keep_their_order_with_others_between() {
    on_both(|t| {
        for desk in [Kind::Group, Kind::Actor, Kind::AsyncActor] {
            let (h, face, trace) = t.terminals(desk, &["a", "b", "c"]);
            for round in 0..20u64 {
                let asked: Vec<_> = (0..48u64)
                    .map(|i| {
                        let id = ["a", "b", "a", "c"][(i % 4) as usize];
                        let n = round * 100 + i;
                        (id, n, face.read.ask(read(id, n, Work::Answer)))
                    })
                    .collect();
                for (id, n, a) in asked {
                    assert_eq!(t.wait(a), Ok(by_member(id, n)), "{} {desk:?}", t.name);
                }
            }
            for id in ["a", "b", "c"] {
                let got: Vec<u64> = trace.lock().iter().filter(|e| e.0 == id).map(|e| e.1).collect();
                assert!(got.is_sorted(), "{} {desk:?} {id}: {got:?}", t.name);
                assert_eq!(got.len(), if id == "a" { 480 } else { 240 });
            }
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

// Cycles and asker checks

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Hop@1", key = u64, reply = Vec<String>)]
struct Hop {
    way: Vec<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on_lim/HopState@1", key = u64)]
struct HopState(u64);

fn hop(m: In<Hop>, _: &mut HopState, all: ToFamily<Hop>, ctx: Ctx) -> Result<HandedOn<Vec<String>>, HandlerErr> {
    let (mut hop, asker) = m.into_parts();
    match hop.way.pop() {
        Some(next) => all.hand_on(next, hop, asker),
        None => {
            let mut seen = ctx.handed_on_through();
            seen.push(format!("{:?}", ctx.try_asker_module_name()));
            Ok(HandedOn::answer(seen))
        }
    }
}

struct Hops(u64);
impl Plugin for Hops {
    type Face = ToFamily<Hop>;
    fn build(self, _: Key, s: &mut Setup) -> Result<ToFamily<Hop>, SetupError> {
        let all = s.to_family::<Hop>();
        for k in 0..self.0 {
            let (st, m) = (s.state_with(k, HopState::default()), s.message::<Hop>(k));
            s.group(st).on_with(m, hop, all);
        }
        Ok(all)
    }
}

#[test]
fn a_circle_is_refused_with_its_way_and_a_long_way_has_an_end() {
    on_both(|t| {
        let (_h, all) = t.rt.add(Hops(40), ()).unwrap();
        let go = |first: u64, mut way: Vec<u64>| {
            way.reverse();
            t.wait(all.ask(first, Hop { way }))
        };
        let seen = go(0, vec![1, 2, 3]).unwrap();
        assert_eq!(&seen[..3], ["hand_on_lim/Hop@1"; 3], "{seen:?}");
        for circle in [vec![0], vec![1, 0], vec![1, 2, 3, 1]] {
            match go(0, circle.clone()) {
                Err(CallError::Failed(why)) => {
                    assert!(
                        why.contains("been there before") && why.contains("hand_on_lim/Hop@1 -> hand_on_lim/Hop@1"),
                        "{why}"
                    )
                }
                other => panic!("{} {circle:?}: {other:?}", t.name),
            }
        }
        assert_eq!(go(0, (1..32).collect()).unwrap().len(), 32);
        assert!(matches!(
            go(0, (1..33).collect()),
            Err(CallError::Failed(why)) if why.contains("too often")
        ));
    });
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Start@1", key = (), reply = Result<Output, CallError>)]
struct Start(bool);

struct SelfAsker;
#[derive(Clone, Copy, Face)]
struct SelfAskerFace {
    start: To<Start>,
}
async fn on_start(m: In<Start>, _: &mut DeskState, job: To<Job>) -> Reply<Result<Output, CallError>> {
    let asked = job.ask(Job(u64::from(m.0))).await;
    Reply(asked)
}
fn own_work(m: In<JobWork>, _: &mut DeskState) -> Reply<Output> {
    Reply(by_desk(m.n))
}
impl Plugin for SelfAsker {
    type Face = SelfAskerFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<SelfAskerFace, SetupError> {
        let (start, job, work) = (s.message::<Start>(()), s.message::<Job>(()), s.message::<JobWork>(()));
        let own = s.state_with((), DeskState::default());
        s.group(own).on_with(start, on_start, job).on(work, own_work);
        s.actor(
            |m: In<Job>, work: To<JobWork>| -> Result<HandedOn<Output>, HandlerErr> {
                let (job, asker) = m.into_parts();
                work.hand_on(JobWork { n: job.0, ms: 0 }, asker)
            },
            (job, work),
        );
        Ok(SelfAskerFace { start })
    }
}

#[test]
fn a_request_is_not_handed_to_the_actor_that_waits_for_it() {
    on_both(|t| {
        let (_h, face) = t.rt.add(SelfAsker, ()).unwrap();
        match t.wait(face.start.ask(Start(true))) {
            Ok(Err(CallError::Failed(why))) => assert!(why.contains("waits for this answer"), "{why}"),
            other => panic!("{}: {other:?}", t.name),
        }
    });
}

/// An `Asker` kept from one request and reused for another is rejected so cycles cannot be hidden.
#[test]
fn the_asker_of_another_request_is_refused() {
    struct Thief(Kind);
    fn steal(
        m: In<Job>,
        kept: &mut Local<Option<Asker<Output>>>,
        to: To<JobWork>,
    ) -> Result<HandedOn<Output>, HandlerErr> {
        let (job, asker) = m.into_parts();
        match kept.take() {
            None => {
                **kept = Some(asker);
                Ok(HandedOn::answer(by_desk(job.0)))
            }
            Some(old) => to.hand_on(JobWork { n: job.0, ms: 0 }, old),
        }
    }
    fn in_group(
        m: In<Job>,
        st: &mut DeskState,
        mut kept: Local<Option<Asker<Output>>>,
        to: To<JobWork>,
    ) -> Result<HandedOn<Output>, HandlerErr> {
        st.0 += 1;
        steal(m, &mut kept, to)
    }
    fn in_actor(
        m: In<Job>,
        mut kept: Local<Option<Asker<Output>>>,
        to: To<JobWork>,
    ) -> Result<HandedOn<Output>, HandlerErr> {
        steal(m, &mut kept, to)
    }
    async fn in_async(
        m: In<Job>,
        mut kept: Local<Option<Asker<Output>>>,
        to: To<JobWork>,
    ) -> Result<HandedOn<Output>, HandlerErr> {
        steal(m, &mut kept, to)
    }
    impl Plugin for Thief {
        type Face = (To<Job>, Read<DeskState>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let (job, work) = (s.message::<Job>(()), s.message::<JobWork>(()));
            let st = s.state_with((), DeskState::default());
            s.actor(worker, (work, Trace::default()));
            match self.0 {
                Kind::Group => {
                    s.group(st)
                        .local_default::<Option<Asker<Output>>>()
                        .on_with(job, in_group, work);
                }
                Kind::Actor => {
                    s.actor(in_actor, (job, funga_stroma::local_default(), work));
                }
                Kind::AsyncActor => {
                    s.actor(in_async, (job, funga_stroma::local_default(), work));
                }
            }
            Ok((job, st.read_only()))
        }
    }
    on_both(|t| {
        for kind in [Kind::Group, Kind::Actor, Kind::AsyncActor] {
            let (h, (job, count)) = t.rt.add(Thief(kind), ()).unwrap();
            assert_eq!(t.wait(job.ask(Job(1))), Ok(by_desk(1)));
            match t.wait(job.ask(Job(2))) {
                Err(CallError::Failed(why)) => assert!(why.contains("`Asker` of another one"), "{why}"),
                other => panic!("{} {kind:?}: {other:?}", t.name),
            }
            if kind == Kind::Group {
                assert_eq!(count.get().unwrap(), Some(DeskState(1)), "{}", t.name);
            }
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

/// When the answer itself is `Deadline` from a downstream limit, the slot's call stats count it once.
#[test]
fn a_deadline_that_is_the_answer_is_counted_once() {
    struct Late;
    impl Plugin for Late {
        type Face = To<Job>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Job>, SetupError> {
            let job = s.message::<Job>(());
            s.actor(
                |_: In<Job>| -> Result<Reply<Output>, CallError> { Err(CallError::Deadline) },
                job,
            );
            Ok(job)
        }
    }
    on_both(|t| {
        let sys = t.rt.host_system().clone();
        sys.dyn_slot(
            "hand_on_lim/Job@1",
            "request",
            &funga_stroma_core::Key::encode_key(&()),
            sys.root,
            Visibility::Exported,
            false,
        )
        .unwrap();
        let (_h, job) = t.rt.add(Late, ()).unwrap();
        assert_eq!(
            t.wait(job.ask_timeout(Job(1), Duration::from_secs(5))),
            Err(CallError::Deadline)
        );
        let facts = sys
            .detailed_slot_facts()
            .into_iter()
            .find(|f| f.kind == "hand_on_lim/Job@1")
            .unwrap();
        assert_eq!(
            (facts.calls, facts.timed_out, facts.failed, facts.inflight),
            (1, 1, 0, 0),
            "{}",
            t.name
        );
    });
}

// Deadlines and expiration

#[test]
fn a_request_whose_limit_ended_in_the_members_queue_is_never_started() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
        let busy = face.read.ask(read("a", 0, Work::WhileWanted));
        t.until("the member to be busy", || !trace.lock().is_empty());
        let late = face
            .read
            .ask_timeout(read("a", 1, Work::Answer), Duration::from_millis(20));
        let still = face
            .read
            .ask_timeout_still_do(read("a", 2, Work::Answer), Duration::from_millis(20));
        let patient = face.read.ask(read("a", 3, Work::Answer));
        assert_eq!(t.wait(late), Err(CallError::Deadline));
        assert_eq!(t.wait(still), Err(CallError::Deadline));
        drop(busy);
        assert_eq!(t.wait(patient), Ok(by_member("a", 3)));
        let started: Vec<u64> = trace.lock().iter().filter(|e| e.0 == "a").map(|e| e.1).collect();
        assert_eq!(started, [0, 2, 3], "{}", t.name);
    });
}

#[test]
fn a_member_sees_that_the_limit_ended_while_it_works() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
        let r = t.wait(
            face.read
                .ask_timeout(read("a", 1, Work::WhileWanted), Duration::from_millis(30)),
        );
        assert_eq!(r, Err(CallError::Deadline));
        t.until("the member to stop", || {
            trace.lock().last() == Some(&("a stopped".into(), 1))
        });
    });
}

#[test]
fn expired_requests_free_a_full_queue_without_the_slow_member() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
        let busy = face.read.ask(read("a", 0, Work::WhileWanted));
        t.until("the member to be busy", || !trace.lock().is_empty());
        let late: Vec<_> = (1..=64)
            .map(|n| {
                face.read
                    .ask_timeout(read("a", n, Work::Answer), Duration::from_millis(100))
            })
            .collect();
        assert_eq!(t.wait(face.read.ask(read("a", 65, Work::Answer))), Err(CallError::Full));
        let ended = t.rt.spawn_all(late);
        t.until("all limits to have ended", || ended.lock().len() == 64);
        assert!(
            ended.lock().iter().all(|r| *r == Err(CallError::Deadline)),
            "{}",
            t.name
        );
        let after: Vec<_> = (100..164).map(|n| face.read.ask(read("a", n, Work::Answer))).collect();
        assert_eq!(
            t.wait(face.read.ask(read("a", 999, Work::Answer))),
            Err(CallError::Full),
            "64 places, not more"
        );
        drop(busy);
        for (n, a) in (100..164).zip(after) {
            assert_eq!(t.wait(a), Ok(by_member("a", n)));
        }
        let started: Vec<u64> = trace.lock().iter().filter(|e| e.0 == "a").map(|e| e.1).collect();
        assert_eq!(
            started,
            std::iter::once(0).chain(100..164).collect::<Vec<_>>(),
            "{}",
            t.name
        );
    });
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_lim/Frame@1", key = (), reply = ())]
struct Frame(u64);

#[test]
fn a_parked_forwarder_goes_on_when_the_requests_before_it_expire() {
    struct Parked(Trace);
    #[derive(Clone, Copy, Face)]
    struct ParkedFace {
        frame: To<Frame>,
        work: To<JobWork>,
    }
    impl Plugin for Parked {
        type Face = ParkedFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<ParkedFace, SetupError> {
            let (frame, work) = (s.message::<Frame>(()), s.message::<JobWork>(()));
            s.actor(worker, (work, self.0));
            s.forward(&frame, &work, |f: Frame| Some(JobWork { n: 1_000 + f.0, ms: 0 }));
            Ok(ParkedFace { frame, work })
        }
    }
    on_both(|t| {
        let trace = Trace::default();
        let (h, face) = t.rt.add(Parked(trace.clone()), ()).unwrap();
        let busy = face.work.ask(JobWork { n: 0, ms: 60_000 });
        t.until("the worker to be busy", || trace.lock().len() == 1);
        let late: Vec<_> = (1..=64)
            .map(|n| face.work.ask_timeout(JobWork { n, ms: 0 }, Duration::from_millis(100)))
            .collect();
        t.wait(async move {
            for n in 0..3 {
                face.frame.try_send(Frame(n)).unwrap()
            }
        });
        t.until("the forwarder to be parked", || t.rt.parked_inputs() == 1);
        let ended = t.rt.spawn_all(late);
        t.until("the limits to have ended", || ended.lock().len() == 64);
        t.until("the forwarder to go on", || t.rt.parked_inputs() == 0);
        t.until("the frames to be in the queue", || {
            t.rt.host_system()
                .lookup("hand_on_lim/Work@1", &[])
                .and_then(|c| t.rt.host_system().erased(&c))
                .is_some_and(|e| matches!(e, funga_stroma_core::erased::Erased::Req(r) if r.depth() == 3))
        });
        drop(busy);
        t.rt.remove(h);
        t.pass(1);
    });
}

#[derive(Clone, Default)]
struct Hold(Arc<Mutex<(bool, bool, Option<std::task::Waker>)>>);
impl Hold {
    async fn pass(&self) {
        std::future::poll_fn(|cx| {
            let mut g = self.0.lock();
            if g.0 {
                return std::task::Poll::Ready(());
            }
            g.1 = true;
            g.2 = Some(cx.waker().clone());
            std::task::Poll::Pending
        })
        .await
    }
    fn open(&self) {
        let waker = {
            let mut g = self.0.lock();
            g.0 = true;
            g.2.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
    fn is_holding(&self) -> bool {
        self.0.lock().1
    }
}

struct Declining {
    hold: Hold,
    trace: Trace,
}
#[derive(Clone, Copy, Face)]
struct DecliningFace {
    job: To<Job>,
    note: To<Frame>,
    out: To<JobWork>,
    count: Read<DeskState>,
}
async fn held_job(
    m: In<Job>,
    st: &mut DeskState,
    mut hits: Local<u64>,
    out: To<JobWork>,
    hold: Config<Hold>,
    trace: Config<Trace>,
) -> Result<Reply<Output>, HandlerErr> {
    hold.pass().await;
    out.send_or_decline(JobWork { n: m.0, ms: 0 })?;
    st.0 += 1;
    *hits += 1;
    trace.lock().push(("local".into(), *hits));
    Ok(Reply(by_desk(m.0)))
}
fn on_note(m: In<Frame>, _: &mut DeskState, _: Local<u64>, trace: Config<Trace>) {
    trace.lock().push(("note".into(), m.0));
}
impl Plugin for Declining {
    type Face = DecliningFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<DecliningFace, SetupError> {
        let (job, note, out) = (s.message::<Job>(()), s.message::<Frame>(()), s.message::<JobWork>(()));
        let st = s.state_with((), DeskState::default());
        s.group(st)
            .local_default::<u64>()
            .on_with(job, held_job, (out, self.hold, self.trace.clone()))
            .declines_on(&out)
            .on_with(note, on_note, self.trace);
        Ok(DecliningFace {
            job,
            note,
            out,
            count: st.read_only(),
        })
    }
}

#[test]
fn a_run_that_was_started_goes_on_though_its_limit_ends() {
    on_both(|t| {
        let (hold, trace) = (Hold::default(), Trace::default());
        let (h, face) =
            t.rt.add(
                Declining {
                    hold: hold.clone(),
                    trace: trace.clone(),
                },
                (),
            )
            .unwrap();
        let late =
            t.rt.spawn_all(vec![face.job.ask_timeout(Job(1), Duration::from_millis(20))]);
        t.until("the handler to be in the middle", || hold.is_holding());
        t.until("the limit to end", || !late.lock().is_empty());
        assert_eq!(*late.lock(), [Err(CallError::Deadline)]);
        hold.open();
        assert_eq!(t.wait(face.job.ask(Job(2))), Ok(by_desk(2)));
        assert_eq!(
            *trace.lock(),
            [("local".to_string(), 1), ("local".to_string(), 2)],
            "{}",
            t.name
        );
        assert_eq!(face.count.get().unwrap(), Some(DeskState(2)), "{}", t.name);
        t.rt.remove(h);
    });
}

#[test]
fn an_input_that_was_declined_goes_when_its_limit_has_ended() {
    on_both(|t| {
        for ends_while_it_runs in [true, false] {
            let (hold, trace) = (Hold::default(), Trace::default());
            let (h, face) =
                t.rt.add(
                    Declining {
                        hold: hold.clone(),
                        trace: trace.clone(),
                    },
                    (),
                )
                .unwrap();
            t.wait(async move {
                for n in 0..64 {
                    face.out.try_send(JobWork { n, ms: 0 }).unwrap()
                }
            });
            let late =
                t.rt.spawn_all(vec![face.job.ask_timeout(Job(1), Duration::from_millis(200))]);
            t.until("the handler to be in the middle", || hold.is_holding());
            if !ends_while_it_runs {
                hold.open();
                t.until("the group to be parked", || {
                    t.rt.parked_inputs() == 1 || !late.lock().is_empty()
                });
            }
            t.until("the limit to end", || !late.lock().is_empty());
            hold.open();
            t.wait(async move { face.note.try_send(Frame(9)).unwrap() });
            t.until("the group to go on", || {
                trace.lock().last() == Some(&("note".into(), 9))
            });
            assert_eq!(t.rt.parked_inputs(), 0, "{} {ends_while_it_runs}", t.name);
            assert_eq!(
                trace.lock().len(),
                1,
                "the declined input was not done: {:?}",
                trace.lock()
            );
            assert_eq!(face.count.get().unwrap(), Some(DeskState(0)));
            t.rt.remove(h);
            t.pass(1);
        }
    });
}

/// Erased byte-holding slots follow the same hand-on and deadline rules as typed slots.
#[test]
fn slots_that_hold_bytes_follow_the_same_rules() {
    for (desk_bytes, member_bytes) in [(true, false), (false, true), (true, true)] {
        on_both(|t| {
            let sys = t.rt.host_system().clone();
            if desk_bytes {
                sys.dyn_slot(
                    "hand_on_lim/Read@1",
                    "request",
                    &funga_stroma_core::Key::encode_key(&()),
                    sys.root,
                    Visibility::Exported,
                    false,
                )
                .unwrap();
            }
            if member_bytes {
                sys.dyn_slot(
                    "hand_on_lim/KeeperRead@1",
                    "request",
                    &funga_stroma_core::Key::encode_key(&"a".to_string()),
                    sys.root,
                    Visibility::Exported,
                    false,
                )
                .unwrap();
            }
            let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
            assert_eq!(t.wait(face.read.ask(read("a", 1, Work::Answer))), Ok(by_member("a", 1)));
            assert!(matches!(
                t.wait(face.read.ask(read("a", 2, Work::Crash))),
                Err(CallError::Crashed(_))
            ));
            trace.lock().clear();
            let busy = face.read.ask(read("a", 3, Work::WhileWanted));
            t.until("the member to be busy", || !trace.lock().is_empty());
            let late = face
                .read
                .ask_timeout(read("a", 4, Work::Answer), Duration::from_millis(20));
            let still = face
                .read
                .ask_timeout_still_do(read("a", 5, Work::Answer), Duration::from_millis(20));
            assert_eq!(t.wait(late), Err(CallError::Deadline));
            assert_eq!(t.wait(still), Err(CallError::Deadline));
            drop(busy);
            assert_eq!(t.wait(face.read.ask(read("a", 6, Work::Answer))), Ok(by_member("a", 6)));
            let started: Vec<u64> = trace.lock().iter().filter(|e| e.0 == "a").map(|e| e.1).collect();
            assert_eq!(started, [3, 5, 6], "{} desk {desk_bytes} member {member_bytes}", t.name);
            t.edit(face, "a", false);
            t.until("the member to be gone", || {
                is_gone(t.wait(face.read.ask(read("a", 7, Work::Answer))))
            });
        });
    }
}

// One-way request

#[test]
fn a_one_way_request_is_handed_on_too_and_is_always_wanted() {
    on_both(|t| {
        let (_h, face, trace) = t.terminals(Kind::Group, &["a"]);
        t.wait(async move {
            for n in 0..5 {
                face.read.try_send(read("a", n, Work::Answer)).unwrap();
            }
        });
        t.until("all to be done", || trace.lock().len() == 5);
        assert_eq!(trace.lock().iter().map(|e| e.1).collect::<Vec<_>>(), [0, 1, 2, 3, 4]);
    });
}

// Crash at every await point

#[test]
fn crashed_at_every_wait_of_the_chain_the_asker_still_gets_one_word() {
    type AwaitHook = Box<dyn Fn(&funga_stroma_core::AwaitPoint) -> funga_stroma_core::CrashAction + Send + Sync>;
    for target in ["desk_async", "keep"] {
        let case = |hook: Option<AwaitHook>| {
            let t = T {
                rt: Runtime::stepped(5),
                name: "sweep",
            };
            let (_h, face, _) = t.terminals(Kind::AsyncActor, &["a"]);
            t.rt.clear_await_points();
            let crash = hook.is_some();
            if let Some(h) = hook {
                t.rt.set_await_hook(move |ap| h(ap));
            }
            let r = t.wait(
                face.read
                    .ask_timeout(read("a", 1, Work::Sleep(3)), Duration::from_secs(5)),
            );
            let points = t.rt.await_points();
            t.rt.clear_await_hook();
            if crash {
                assert!(matches!(&r, Err(CallError::Crashed(_))), "{target}: {r:?}");
            } else {
                assert_eq!(r, Ok(by_member("a", 1)));
            }
            assert_eq!(
                t.wait(face.read.ask(read("a", 2, Work::Answer))),
                Ok(by_member("a", 2)),
                "{target}"
            );
            t.settled();
            points
        };
        let rep = funga_stroma::crash_sweep_await_points::<String, _, _>(
            target,
            || Ok(case(None)),
            |_mode, _index, hook, _fired| {
                case(Some(hook));
                Ok(())
            },
        )
        .unwrap();
        assert!(
            !rep.entries.is_empty() && rep.all_crashed(),
            "{target}: {:?}",
            rep.discovered_indices
        );
    }
}

#[cfg(feature = "faults")]
#[test]
fn fault_sweep_hand_on_waits_for_mount_and_preserves_the_original_answer() {
    use funga_stroma::faults::{Fault, Plan, sweep};
    let plan = Plan::default()
        .once("hand_on_lim/Row@1", Fault::Mount(Duration::from_millis(10)))
        .nth("hand_on_lim/KeeperRead@1", Fault::Full, 2);
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(8, |s| s.parse().unwrap()),
        [plan],
        |rt| {
            let start = rt.now();
            let t = T {
                rt: rt.clone(),
                name: "faults",
            };
            let (_, face, trace) = t.terminals(Kind::Group, &["a"]);
            assert!(rt.now().since(start) >= Duration::from_millis(10));
            assert_eq!(t.wait(face.read.ask(read("a", 1, Work::Answer))), Err(CallError::Full));
            assert!(trace.lock().is_empty());
            assert_eq!(t.wait(face.read.ask(read("a", 2, Work::Answer))), Ok(by_member("a", 2)));
            assert_eq!(&*trace.lock(), &[("a".to_string(), 2)]);
            assert_eq!(rt.fault_report().hits.len(), 2);
            t.settled();
            Ok(())
        },
    )
    .unwrap();
}
