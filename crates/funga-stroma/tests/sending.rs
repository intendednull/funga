//! Fill before attaching the reader. This makes a full queue reproducible on worker threads too.
use funga_stroma::Queue;
use funga_stroma::{
    CallError, Config, HandlerErr, In, Key, Message, Plugin, Post, Reply, Runtime, Setup, SetupError, State, To,
};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    task::Poll,
    time::{Duration, Instant},
};

struct Rig {
    rt: Runtime,
    configured: bool,
}
impl std::ops::Deref for Rig {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        &self.rt
    }
}
fn exercise(case: fn(&Rig)) {
    let seeds = std::env::var("STROMA_SEEDS").map_or(32, |s| s.parse().unwrap());
    for configured in [false, true] {
        for seed in 0..seeds {
            eprintln!("configured={configured} seed={seed}");
            case(&Rig {
                rt: Runtime::stepped(seed),
                configured,
            });
        }
        eprintln!("configured={configured} workers");
        case(&Rig {
            rt: Runtime::builder().native_workers(3).module_workers(1).build(),
            configured,
        });
    }
}
fn until(rt: &Runtime, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(10), "{:?}", rt.decline_refusals());
        if rt.is_stepped() {
            rt.run_until_settled(50_000);
        } else {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

fn pending<F: Future>(rt: &Runtime, mut f: Pin<&mut F>) {
    // Poll just once. The test will free a place or remove the target before polling again.
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(f.as_mut().poll(&mut cx).is_pending());
    rt.run_until_settled(1000);
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "sending/Frame@1", key = u64, reply = ())]
struct Frame(u64, Vec<u8>);
fn frame(n: u64) -> Frame {
    Frame(n, vec![])
}

type Out = To<Frame>;
impl Frame {
    const QUEUE: Queue = Queue {
        places: 64,
        bytes: 64 * 65536,
    };
}
struct Slot(u64, bool, Queue);
impl Plugin for Slot {
    type Face = Out;
    fn build(self, _: Key, s: &mut Setup) -> Result<Out, SetupError> {
        if self.1 {
            Ok(s.message_with::<Frame>(self.0, self.2))
        } else {
            Ok(s.message::<Frame>(self.0))
        }
    }
}

fn pages(rt: &Rig) -> Out {
    rt.add(
        Slot(
            1,
            rt.configured,
            Queue {
                places: 128,
                bytes: 128 * 65536,
            },
        ),
        "pages",
    )
    .unwrap()
    .1
}
fn slot(rt: &Rig) -> Out {
    rt.add(Slot(1, rt.configured, Frame::QUEUE), "slot").unwrap().1
}
fn fill(to: Out) {
    for i in 0..64 {
        to.try_send(frame(i)).unwrap();
    }
    assert!(matches!(to.try_send(frame(64)), Err(CallError::Full)));
}

type Log = Arc<Mutex<Vec<u64>>>;
struct Reader(Out, Log);
fn record(m: In<Frame>, log: Config<Log>) {
    log.lock().unwrap().push(m.0);
}
impl Plugin for Reader {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.actor(record, (self.0, self.1));
        Ok(())
    }
}
fn read(rt: &Runtime, to: Out) -> Log {
    let log = Log::default();
    rt.add(Reader(to, log.clone()), "reader").unwrap();
    log
}
fn check(rt: &Runtime, log: &Log, expected: impl IntoIterator<Item = u64>) {
    let expected: Vec<_> = expected.into_iter().collect();
    until(rt, || log.lock().unwrap().len() >= expected.len());
    assert_eq!(*log.lock().unwrap(), expected);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "sending/Work@1", key = (), reply = ())]
struct Work(u64);
#[derive(Debug, Default, Clone, PartialEq, Eq, State)]
#[state(name = "sending/Progress@1", key = u64)]
struct Progress(u64);

#[derive(Clone)]
enum Action {
    Burst,
    Oversized,
    Wait,
    WaitAsk,
    Ignore(bool),
    Post(Post<Frame>),
    Relay(Arc<AtomicUsize>, bool),
    Cursor,
    AskFirst,
    Resize(Post<Frame>, bool),
    Both(Out, bool),
    Disappear(Gate),
}

async fn work(m: In<Work>, st: &mut Progress, to: Out, action: Config<Action>) -> Result<Reply<()>, HandlerErr> {
    match &*action {
        Action::Oversized => {
            to.try_send(frame(0))?;
            to.try_send(Frame(1, vec![0; 65537]))?;
        }
        Action::WaitAsk => {
            to.start_ask(frame(9)).await?.await?;
        }
        Action::Wait => {
            to.send(frame(9)).await?;
        }
        Action::Burst => {
            for i in 0..m.0 {
                to.try_send(frame(i))?;
            }
        }
        Action::Ignore(true) => {
            to.try_send(frame(m.0))?;
        }
        Action::Ignore(false) => {
            let _ = to.try_send(frame(m.0));
        }
        Action::Post(post) => {
            for i in 0..m.0 {
                post.send(frame(i))?;
            }
        }
        Action::Relay(calls, early) => {
            if *early {
                calls.fetch_add(1, SeqCst);
            }
            to.send_or_decline(frame(m.0))?;
            if !early {
                calls.fetch_add(1, SeqCst);
            }
        }
        Action::Cursor => {
            while st.0 < m.0 {
                match to.try_send(frame(st.0)) {
                    Ok(()) => st.0 += 1,
                    Err(CallError::Full) => break,
                    Err(e) => return Err(e.into()),
                }
            }
            return Ok(Reply(()));
        }
        Action::AskFirst => {
            to.try_send(frame(2))?;
            to.ask(frame(1)).await?;
        }
        Action::Resize(post, true) => post.send(frame(m.0))?,
        Action::Resize(_, false) => {
            if let Err(CallError::Full) = to.ask(frame(m.0)).await {
                let _ = to.try_send(frame(m.0));
            }
        }
        Action::Both(other, propagate) => {
            to.try_send(frame(m.0))?;
            let result = other.try_send(frame(m.0));
            if *propagate {
                result?;
            } else if let Err(e) = result {
                eprintln!("second projection missed a change: {e}");
            }
        }
        Action::Disappear(gate) => {
            to.try_send(frame(m.0))?;

            poll_fn(|cx| {
                let mut state = gate.lock().unwrap();
                if state.0 {
                    Poll::Ready(())
                } else {
                    state.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await;
        }
    }
    st.0 += 1;
    Ok(Reply(()))
}

type Face = (To<Work>, funga_stroma::Read<Progress>);
struct Sender(Out, Action);
impl Plugin for Sender {
    type Face = Face;
    fn build(self, _: Key, s: &mut Setup) -> Result<Face, SetupError> {
        let input = s.message::<Work>(());
        let state = s.state_with(1, Progress::default());
        let decline = matches!(self.1, Action::Relay(..));
        let group = s.group(state).on_with(input, work, (self.0, self.1));
        if decline {
            group.declines_on(&self.0);
        }
        Ok((input, state.read_only()))
    }
}
fn sender(rt: &Runtime, to: Out, action: Action) -> Face {
    rt.add(Sender(to, action), "sender").unwrap().1
}
fn run(rt: &Runtime, face: Face, n: u64) -> Result<(), CallError> {
    rt.block_on(face.0.ask(Work(n))).unwrap()
}
fn progress(face: Face) -> u64 {
    face.1.get().unwrap().unwrap().0
}

struct Poster(Out, Arc<Mutex<Option<Post<Frame>>>>);
impl Plugin for Poster {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        *self.1.lock().unwrap() = Some(s.post(&self.0, 10_000)?);
        Ok(())
    }
}
fn post(rt: &Runtime, to: Out) -> Post<Frame> {
    let shared = Arc::default();
    rt.add(Poster(to, Arc::clone(&shared)), "poster").unwrap();
    shared.lock().unwrap().take().unwrap()
}

#[test]
fn page_reply() {
    exercise(|rt| {
        let out = pages(rt);
        let face = sender(rt, out, Action::Burst);
        if rt.configured {
            run(rt, face, 32).unwrap();
            assert_eq!(progress(face), 1);
            check(rt, &read(rt, out), 0..32);
            return;
        }
        assert!(matches!(run(rt, face, 32), Err(CallError::Full)));
        assert_eq!(progress(face), 0);
        fill(out);
    });
}

#[test]
fn subscription_cursor() {
    exercise(|rt| {
        let out = pages(rt);
        let face = sender(rt, out, Action::Cursor);
        run(rt, face, 32).unwrap();
        assert_eq!(progress(face), if rt.configured { 32 } else { 16 });
        run(rt, face, 32).unwrap();
        check(rt, &read(rt, out), 0..32);
    });
}

#[test]
fn forgotten_chunk() {
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let face = sender(rt, out, Action::Ignore(rt.configured));
        if rt.configured {
            assert!(matches!(run(rt, face, 64), Err(CallError::Full)));
            let log = read(rt, out);
            until(rt, || log.lock().unwrap().len() == 64);
            run(rt, face, 64).unwrap();
            check(rt, &log, 0..65);
            return;
        }
        run(rt, face, 64).unwrap();
        until(rt, || !rt.full_passed_over().is_empty());
        let log = read(rt, out);
        rt.block_on(out.send(frame(65))).unwrap().unwrap();
        check(rt, &log, (0..64).chain([65]));
    });
}

#[test]
fn chat_delta_pair() {
    exercise(|rt| {
        let out = slot(rt);
        let other = rt.add(Slot(2, rt.configured, Frame::QUEUE), "other").unwrap().1;
        fill(other);
        let face = sender(rt, out, Action::Both(other, rt.configured));
        if !rt.configured {
            run(rt, face, 9).unwrap();
            assert_eq!(progress(face), 1);
            check(rt, &read(rt, out), [9]);
            return;
        }
        assert!(matches!(run(rt, face, 9), Err(CallError::Full)));
        assert_eq!(progress(face), 0);
        fill(out);
    });
}

/// Fills `out` at the very moment that it is woken, and says how many messages it took.
struct FillsWhenWoken(Out, AtomicUsize);
impl std::task::Wake for FillsWhenWoken {
    fn wake(self: Arc<Self>) {
        let taken = (0..64).take_while(|n| self.0.try_send(frame(*n)).is_ok()).count();
        self.1.fetch_max(taken, SeqCst);
    }
}

#[derive(Debug, Clone, Copy)]
enum Ends {
    Fails,
    Panics,
    IsStopped,
}
async fn end(how: Ends) -> Result<Reply<()>, HandlerErr> {
    match how {
        Ends::Fails => Err(CallError::Full.into()),
        Ends::Panics => panic!("as the test wants it"),
        Ends::IsStopped => std::future::pending().await,
    }
}
fn end_now(how: Ends) -> Result<Reply<()>, HandlerErr> {
    match how {
        Ends::Fails => Err(CallError::Full.into()),
        _ => panic!("as the test wants it"),
    }
}
#[derive(Debug, Clone, Copy)]
enum As {
    Group,
    AsyncGroup,
    Actor,
    AsyncActor,
}
struct Ending(Out, As, Ends);
impl Plugin for Ending {
    type Face = To<Work>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Work>, SetupError> {
        let input = s.message::<Work>(());
        let with = (self.0, self.2);
        match self.1 {
            As::Group => {
                let state = s.state_with(1, Progress::default());
                s.group(state).on_with(
                    input,
                    |_: In<Work>, _: &mut Progress, to: Out, how: Config<Ends>| {
                        to.try_send(frame(0))?;
                        end_now(*how)
                    },
                    with,
                );
            }
            As::AsyncGroup => {
                async fn run(
                    _: In<Work>,
                    _: &mut Progress,
                    to: Out,
                    how: Config<Ends>,
                ) -> Result<Reply<()>, HandlerErr> {
                    to.try_send(frame(0))?;
                    end(*how).await
                }
                let state = s.state_with(1, Progress::default());
                s.group(state).on_with(input, run, with);
            }
            As::Actor => {
                fn run(_: In<Work>, to: Out, how: Config<Ends>) -> Result<Reply<()>, HandlerErr> {
                    to.try_send(frame(0))?;
                    end_now(*how)
                }
                s.actor(run, (input, with.0, with.1));
            }
            As::AsyncActor => {
                async fn run(_: In<Work>, to: Out, how: Config<Ends>) -> Result<Reply<()>, HandlerErr> {
                    to.try_send(frame(0))?;
                    end(*how).await
                }
                s.actor(run, (input, with.0, with.1));
            }
        }
        Ok(input)
    }
}

/// Who hears that a handler failed finds the places free that the handler had reserved.
#[test]
fn a_failed_handler_gives_its_places_back_before_it_is_answered() {
    for form in [As::Group, As::AsyncGroup, As::Actor, As::AsyncActor] {
        for how in [Ends::Fails, Ends::Panics, Ends::IsStopped] {
            if matches!((form, how), (As::Group | As::Actor, Ends::IsStopped)) {
                continue; // What does not wait can't be stopped in the middle.
            }
            let rt = Runtime::stepped(1);
            let out = rt.add(Slot(1, true, Frame::QUEUE), "slot").unwrap().1;
            let (handle, input) = rt.add(Ending(out, form, how), "ending").unwrap();
            let woken = Arc::new(FillsWhenWoken(out, AtomicUsize::new(0)));
            let waker = std::task::Waker::from(woken.clone());
            let mut answer = Box::pin(input.ask(Work(0)));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(answer.as_mut().poll(&mut cx).is_pending());
            rt.run_until_settled(1000);
            handle.remove();
            rt.run_until_settled(1000);
            let Poll::Ready(answer) = answer.as_mut().poll(&mut cx) else {
                panic!("{form:?} {how:?}: no answer")
            };
            assert!(answer.is_err(), "{form:?} {how:?}");
            assert_eq!(woken.1.load(SeqCst), 64, "{form:?} {how:?}: {answer:?}");
        }
    }
}

#[test]
fn reader_task() {
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let mut send = Box::pin(out.send(frame(64)));
        pending(rt, send.as_mut());
        let log = read(rt, out);
        rt.block_on(send).unwrap().unwrap();
        check(rt, &log, 0..65);
    });
}

#[test]
fn one_connection_blocked() {
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let fast = rt.add(Slot(2, rt.configured, Frame::QUEUE), "other").unwrap().1;
        let mut send = Box::pin(out.send(frame(64)));
        pending(rt, send.as_mut());
        let log = read(rt, fast);
        rt.block_on(fast.send(frame(3))).unwrap().unwrap();
        check(rt, &log, [3]);
        pending(rt, send.as_mut());
    });
}

#[test]
fn last_frame() {
    exercise(|rt| {
        let out = slot(rt);
        for n in 0..63 {
            out.try_send(frame(n)).unwrap();
        }
        assert!(out.has_room());
        out.try_send(frame(63)).unwrap();
        if rt.configured {
            let mut start = Box::pin(out.start_ask(frame(64)));
            pending(rt, start.as_mut());
            let log = read(rt, out);
            let answer = rt.block_on(start).unwrap().unwrap();
            rt.block_on(answer).unwrap().unwrap();
            check(rt, &log, 0..65);
        } else {
            assert!(matches!(rt.block_on(out.ask(frame(64))).unwrap(), Err(CallError::Full)));
        }
    });
}

#[test]
fn gone_while_waiting() {
    exercise(|rt| {
        let (owner, out) = rt.add(Slot(1, rt.configured, Frame::QUEUE), "slot").unwrap();
        fill(out);
        let mut send = Box::pin(out.send(frame(64)));
        pending(rt, send.as_mut());
        rt.remove(owner);
        assert!(matches!(rt.block_on(send).unwrap(), Err(CallError::Gone(_))));
    });
}

#[test]
fn resize_after_io() {
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let q = post(rt, out);
        let face = sender(rt, out, Action::Resize(q.clone(), rt.configured));
        run(rt, face, 64).unwrap();
        assert_eq!(progress(face), 1);
        if rt.configured {
            check(rt, &read(rt, out), 0..65);
            return;
        }
        until(rt, || q.facts().waiting == 0);
        let log = read(rt, out);
        rt.block_on(out.send(frame(65))).unwrap().unwrap();
        check(rt, &log, (0..64).chain([65]));
    });
}

#[test]
fn agent_launch() {
    exercise(|rt| {
        let out = slot(rt);
        let q = post(rt, out);
        let face = sender(rt, out, Action::Post(q.clone()));
        assert!(run(rt, face, 10_001).is_err());
        until(rt, || q.facts().waiting == 0);
        run(rt, face, 10_000).unwrap();
        check(rt, &read(rt, out), 0..10_000);
    });
}

#[test]
fn connection_drop() {
    struct End(Post<Frame>);
    impl Drop for End {
        fn drop(&mut self) {
            self.0.send(frame(64)).unwrap();
        }
    }
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let q = post(rt, out);
        drop(End(q.clone()));
        assert_eq!(q.facts().waiting, 1);
        check(rt, &read(rt, out), 0..65);
    });
}

#[test]
fn late_open() {
    exercise(|rt| {
        let out = slot(rt);
        let q = post(rt, out);
        // Model a suspended delivery task by holding its first message behind a full queue.
        fill(out);
        q.send(frame(64)).unwrap();
        if rt.configured {
            q.send(frame(65)).unwrap();
            check(rt, &read(rt, out), 0..66);
            return;
        }
        let second = rt.add(Slot(2, rt.configured, Frame::QUEUE), "frames").unwrap().1;
        let log = read(rt, second);
        second.try_send(frame(65)).unwrap();
        check(rt, &log, [65]);
        rt.add(Reader(out, log.clone()), "open").unwrap();
        check(rt, &log, [65].into_iter().chain(0..65));
    });
}

#[test]
fn ask_overtakes_send() {
    exercise(|rt| {
        let out = slot(rt);
        let log = read(rt, out);
        let face = sender(rt, out, Action::AskFirst);
        run(rt, face, 0).unwrap();
        check(rt, &log, [1, 2]);
    });
}

fn relay(rt: &Rig, early: bool) {
    let out = slot(rt);
    fill(out);
    let calls = Arc::new(AtomicUsize::new(0));
    let face = sender(rt, out, Action::Relay(calls.clone(), early));
    face.0.try_send(Work(64)).unwrap();
    face.0.try_send(Work(65)).unwrap();
    until(rt, || rt.parked_inputs() == 1);
    assert_eq!(progress(face), 0);
    let log = read(rt, out);
    until(rt, || progress(face) == 2);
    check(rt, &log, 0..66);
    let declined = rt.decline_counts().declined as usize;
    assert!(declined >= 1);
    assert_eq!(calls.load(SeqCst), if early { 2 + declined } else { 2 });
}
#[test]
fn keeper_chunk() {
    exercise(|rt| relay(rt, false));
}
#[test]
fn outside_effect() {
    exercise(|rt| relay(rt, true));
}

struct Route(Out);
impl Plugin for Route {
    type Face = To<Work>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Work>, SetupError> {
        let input = s.message::<Work>(());
        s.forward(&input, &self.0, |w: Work| Some(frame(w.0)));
        Ok(input)
    }
}
#[test]
fn client_forward() {
    exercise(|rt| {
        let out = slot(rt);
        fill(out);
        let input = rt.add(Route(out), "route").unwrap().1;
        input.try_send(Work(64)).unwrap();
        until(rt, || rt.parked_inputs() == 1);
        check(rt, &read(rt, out), 0..65);
    });
}

type Gate = Arc<Mutex<(bool, Option<std::task::Waker>)>>;
#[test]
fn target_removed_after_reservation() {
    exercise(|rt| {
        let (owner, out) = rt.add(Slot(1, rt.configured, Frame::QUEUE), "slot").unwrap();
        let gate = Gate::default();
        let face = sender(rt, out, Action::Disappear(gate.clone()));
        let answer = face.0.ask(Work(1));
        until(rt, || gate.lock().unwrap().1.is_some());
        rt.remove(owner);
        let wake = {
            let mut state = gate.lock().unwrap();
            state.0 = true;
            state.1.take().unwrap()
        };
        wake.wake();
        rt.block_on(answer).unwrap().unwrap();
        assert_eq!(progress(face), 1);
        until(rt, || rt.commit_send_failures() == 1);
    });
}

#[test]
fn picture_key_picture() {
    struct Host(Out, To<Work>);
    impl Plugin for Host {
        type Face = funga_stroma::Read<Progress>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let state = s.state_with(1, Progress::default());
            s.group(state)
                .on(self.0, |m: In<Frame>, st: &mut Progress| st.0 = 10 * st.0 + m.0)
                .on(self.1, |_: In<Work>, st: &mut Progress| st.0 = 10 * st.0 + 2);
            Ok(state.read_only())
        }
    }
    struct Keys;
    impl Plugin for Keys {
        type Face = To<Work>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.message::<Work>(()))
        }
    }
    exercise(|rt| {
        let pictures = slot(rt);
        let keys = rt.add(Keys, "keys").unwrap().1;
        pictures.try_send(frame(1)).unwrap();
        keys.try_send(Work(2)).unwrap();
        pictures.try_send(frame(3)).unwrap();
        let st = rt.add(Host(pictures, keys), "host").unwrap().1;
        until(rt, || st.get().unwrap().unwrap().0 == 123);
    });
}

#[test]
fn frame_bytes() {
    exercise(|rt| {
        let out = slot(rt);
        if rt.configured {
            let too_big = Frame(1, vec![0; 65537]);
            let face = sender(rt, out, Action::Oversized);
            assert!(run(rt, face, 1).is_err());
            assert_eq!(progress(face), 0);
            assert!(matches!(
                out.try_send(too_big.clone()),
                Err(CallError::TooLarge {
                    size: 65549,
                    limit: 65536
                })
            ));
            assert!(matches!(
                rt.block_on(out.send(too_big.clone())).unwrap(),
                Err(CallError::TooLarge {
                    size: 65549,
                    limit: 65536
                })
            ));
            assert!(matches!(
                rt.block_on(out.ask(too_big)).unwrap(),
                Err(CallError::TooLarge {
                    size: 65549,
                    limit: 65536
                })
            ));
            // A post rejects a permanent size error while the handler can still roll back.
            let q = post(rt, out);
            assert_eq!(
                q.send(Frame(1, vec![0; 65537])),
                Err(CallError::TooLarge {
                    size: 65549,
                    limit: 65536
                })
            );
            assert_eq!(q.facts().waiting, 0);
            fill(out);
            return;
        }
        out.try_send(Frame(1, vec![0; 65537])).unwrap();
        check(rt, &read(rt, out), [1]);
    });
}

#[test]
fn publish_snapshot() {
    exercise(|rt| {
        let out = slot(rt);
        for n in 0..63 {
            out.try_send(frame(n)).unwrap();
        }
        let mut latest = Some(frame(64));
        assert!(out.has_room());
        out.try_send(frame(63)).unwrap();
        if rt.configured {
            assert!(matches!(out.try_send(latest.clone().unwrap()), Err(CallError::Full)));
            latest = Some(frame(65));
            let log = read(rt, out);
            rt.block_on(out.send(latest.take().unwrap())).unwrap().unwrap();
            check(rt, &log, (0..64).chain([65]));
            return;
        }
        assert!(matches!(out.try_send(latest.take().unwrap()), Err(CallError::Full)));
        assert!(latest.is_none());
    });
}

#[test]
fn two_full_relays() {
    struct Pair(Out, Out);
    fn pass(m: In<Frame>, _: &mut Progress, to: Out) -> Result<(), HandlerErr> {
        if m.0 == 0 {
            to.send_or_decline(frame(100))?;
        }
        Ok(())
    }
    impl Plugin for Pair {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            for (id, from, to) in [(1, self.0, self.1), (2, self.1, self.0)] {
                let state = s.state_with(id, Progress::default());
                s.group(state).on_with(from, pass, to).declines_on(&to);
            }
            Ok(())
        }
    }
    exercise(|rt| {
        let a = slot(rt);
        let b = rt.add(Slot(2, rt.configured, Frame::QUEUE), "second").unwrap().1;
        fill(a);
        fill(b);
        rt.add(Pair(a, b), "pair").unwrap();
        until(rt, || rt.decline_counts().refused > 0 && rt.parked_inputs() == 0);
        assert!(rt.decline_refusals().iter().any(|r| r.contains("deadlock")));
    });
}

#[test]
fn task_wait_is_rejected_even_in_an_empty_handler_target() {
    exercise(|rt| {
        let out = slot(rt);
        let face = sender(rt, out, if rt.configured { Action::Wait } else { Action::WaitAsk });
        assert!(matches!(run(rt, face, 9), Err(CallError::Failed(e)) if e.contains("try_send")));
        fill(out);
    });
}

#[test]
fn pipeline_without_a_consumer_and_cancel_the_next_wait() {
    exercise(|rt| {
        let out = slot(rt);
        let answers = rt
            .block_on(async move {
                let mut answers = vec![];
                for n in 0..64 {
                    answers.push(out.start_ask(frame(n)).await.unwrap());
                }
                answers
            })
            .unwrap();
        let mut next = Box::pin(out.start_ask(frame(64)));
        pending(rt, next.as_mut());
        drop(next);
        let log = read(rt, out);
        rt.block_on(async move {
            for answer in answers {
                answer.await.unwrap();
            }
            out.start_ask(frame(65)).await.unwrap().await.unwrap();
        })
        .unwrap();
        check(rt, &log, (0..64).chain([65]));
    });
}

#[test]
fn repeated_impossible_bursts_make_no_progress() {
    exercise(|rt| {
        let out = pages(rt);
        let face = sender(rt, out, Action::Burst);
        for _ in 0..3 {
            assert!(matches!(run(rt, face, 33), Err(CallError::Full)));
        }
        assert_eq!(progress(face), 0);
        run(rt, face, 1).unwrap();
        check(rt, &read(rt, out), [0]);
    });
}

#[test]
fn a_parked_request_wakes_when_its_target_disappears() {
    struct Pump(Out, Arc<AtomicUsize>);
    impl Plugin for Pump {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.native_tasks()
                .spawn("pump", async move {
                    let mut start = Box::pin(self.0.start_ask(frame(64)));
                    let result = poll_fn(|cx| {
                        let r = start.as_mut().poll(cx);
                        if r.is_pending() {
                            self.1.store(1, SeqCst);
                        }
                        r
                    })
                    .await;
                    self.1.store(
                        if matches!(result, Err(CallError::Gone(_))) {
                            2
                        } else {
                            3
                        },
                        SeqCst,
                    );
                })
                .map_err(|e| SetupError::new("pump", e.to_string(), "enable tasks"))
        }
    }
    exercise(|rt| {
        let (owner, out) = rt.add(Slot(1, rt.configured, Frame::QUEUE), "slot").unwrap();
        fill(out);
        let step = Arc::new(AtomicUsize::new(0));
        rt.add(Pump(out, step.clone()), "pump").unwrap();
        until(rt, || step.load(SeqCst) == 1);
        rt.remove(owner);
        until(rt, || step.load(SeqCst) >= 2);
        assert_eq!(step.load(SeqCst), 2);
    });
}

const SMALL: Queue = Queue { places: 3, bytes: 50 };

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name="sending/Small@1", key=(), queue=SMALL)]
struct Small(Vec<u8>);

struct Declared(Option<Queue>);
impl Plugin for Declared {
    type Face = To<Small>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(match self.0 {
            None => s.message(()),
            Some(q) => s.message_with((), q),
        })
    }
}

struct Import;
impl Plugin for Import {
    type Face = To<Small>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(s.import_message(()))
    }
}

#[test]
fn an_import_assumes_the_limits_of_the_kind_until_a_receiver_says_its_own() {
    let rt = Runtime::stepped(21);
    let (_, to) = rt.add(Import, "client").unwrap();
    assert_eq!(to.queue_limits().unwrap().queue, SMALL);
    let (_, declared) = rt.add(Declared(Some(Queue::DEFAULT)), "receiver").unwrap();
    assert_eq!(declared, to);
    assert_eq!(to.queue_limits().unwrap().queue, Queue::DEFAULT);
    let conflict = rt.add(Declared(None), "conflict").map(|_| ()).unwrap_err().to_string();
    assert!(conflict.contains("conflicting queue limits"), "{conflict}");

    let rt = Runtime::stepped(22);
    let (_, to) = rt.add(Import, "client").unwrap();
    let (_, declared) = rt.add(Declared(None), "receiver").unwrap();
    assert_eq!(to, declared);
    assert_eq!(
        to.try_send(Small(vec![0; 13])),
        Err(CallError::TooLarge { size: 17, limit: 16 })
    );
    for _ in 0..SMALL.places {
        to.try_send(Small(vec![])).unwrap();
    }
    assert_eq!(to.try_send(Small(vec![])), Err(CallError::Full));
}

#[test]
fn what_waits_when_the_receiver_comes_stays_unless_it_is_too_large() {
    use funga_stroma_core::seam::RuntimeHostAccess;
    let rt = Runtime::stepped(23);
    let (_, to) = rt.add(Import, "client").unwrap();
    for _ in 0..2 {
        to.try_send(Small(vec![1; 12])).unwrap();
    }
    to.try_send(Small(vec![])).unwrap();
    let before = rt.host_system().ledger.snapshot();
    // One place of 8 bytes: two of these messages have 16, and are more than fit in besides.
    let tight = Queue { places: 1, bytes: 8 };
    let (_, declared) = rt.add(Declared(Some(tight)), "receiver").unwrap();
    assert_eq!(to, declared);
    assert_eq!(to.queue_limits().unwrap().queue, tight);
    let after = rt.host_system().ledger.snapshot();
    assert_eq!(after.dropped - before.dropped, 2, "each is counted");
    assert_eq!(
        to.try_send(Small(vec![])),
        Err(CallError::Full),
        "the other one is there"
    );
}

#[test]
fn invalid_queues_fail_setup() {
    for queue in [
        Queue { places: 0, bytes: 64 },
        Queue { places: 64, bytes: 63 },
        Queue {
            places: usize::MAX,
            bytes: usize::MAX,
        },
    ] {
        let rt = Runtime::stepped(42);
        assert!(rt.add(Declared(Some(queue)), ()).is_err());
    }
}

#[test]
fn cancellation_and_remount_do_not_redirect_an_admission() {
    exercise(|rt| {
        let (owner, old) = rt.add(Slot(1, rt.configured, Frame::QUEUE), "first").unwrap();
        fill(old);
        let mut waiting = Box::pin(old.start_ask(frame(900)));
        pending(rt, waiting.as_mut());
        rt.remove(owner);
        let new = slot(rt);
        assert!(matches!(rt.block_on(waiting).unwrap(), Err(CallError::Gone(_))));
        fill(new);
    });
}

#[test]
fn a_byte_mailbox_supports_both_waits_and_rejects_oversize_before_admission() {
    use funga_stroma_core::{seam::RuntimeHostAccess, slot::Visibility};
    exercise(|rt| {
        let sys = rt.host_system();
        let key = funga_stroma_core::Key::encode_key(&1u64);
        sys.dyn_slot_ext(
            "sending/Frame@1",
            "request",
            &key,
            sys.root,
            Visibility::Exported,
            false,
            true,
        )
        .unwrap();
        let to = slot(rt);
        if rt.configured {
            let bad = Frame(1, vec![1; 65537]);
            assert!(matches!(
                rt.block_on(to.start_ask(bad)).unwrap(),
                Err(CallError::TooLarge {
                    size: 65549,
                    limit: 65536
                })
            ));
        }
        fill(to);
        let mut ask = Box::pin(to.start_ask(frame(64)));
        pending(rt, ask.as_mut());
        let mut send = Box::pin(to.send(frame(65)));
        pending(rt, send.as_mut());
        // Cancel the second waiter so arrival order is independent of wake order.
        drop(send);
        let log = read(rt, to);
        let reply = rt.block_on(ask).unwrap().unwrap();
        rt.block_on(reply).unwrap().unwrap();
        rt.block_on(to.send(frame(66))).unwrap().unwrap();
        check(rt, &log, (0..65).chain([66]));
    });
}

#[test]
fn limits_show_the_individual_and_total_reservation_caps() {
    let rt = Runtime::builder()
        .stepped(1)
        .staged_tell_sender_share_pct(75)
        .staged_tell_total_share_pct(50)
        .build();
    let (_, to) = rt.add(Slot(1, true, Frame::QUEUE), ()).unwrap();
    let limits = to.queue_limits().unwrap();
    assert_eq!((limits.per_sender, limits.total), (48, 32));
    let face = sender(&rt, to, Action::Burst);
    assert_eq!(run(&rt, face, 33), Err(CallError::Full));
    run(&rt, face, 32).unwrap();
    check(&rt, &read(&rt, to), 0..32);
}

#[test]
fn a_size_error_crosses_the_boundary_as_its_two_numbers() {
    use funga_stroma::Codec;
    use funga_stroma::v2_wire::{AsyncReply, REPLY_STATUS_CALL_ERR, REPLY_STATUS_TOO_LARGE};
    for (size, limit) in [(0, 0), (usize::MAX, usize::MAX), (1234, 567)] {
        let error = CallError::TooLarge { size, limit };
        let stored = error.to_bytes();
        assert_eq!(
            stored,
            [
                vec![14],
                (size as u64).to_le_bytes().to_vec(),
                (limit as u64).to_le_bytes().to_vec()
            ]
            .concat()
        );
        assert_eq!(error.encoded_len(), Some(stored.len()));
        assert_eq!(CallError::from_bytes(&stored), Ok(error.clone()));
        for status in [0, REPLY_STATUS_CALL_ERR] {
            let reply = AsyncReply::Call {
                call_id: 1,
                status,
                payload: stored.clone(),
            };
            let wire = reply.to_bytes();
            assert_eq!(AsyncReply::from_bytes(&wire), Ok(reply));
            // Tag (1), call_id (8), status (1), payload length (4), payload bytes.
            let (status_there, payload_there) = (wire[9], &wire[14..]);
            if status == REPLY_STATUS_CALL_ERR {
                assert_eq!(status_there, REPLY_STATUS_TOO_LARGE);
                assert_eq!(payload_there, (size, limit).to_bytes());
            } else {
                assert_eq!((status_there, payload_there), (0, &stored[..]));
            }
        }
    }
    // A truncated REPLY_STATUS_TOO_LARGE payload fails decoding instead of silently falling through.
    for short in [vec![], vec![0; 8], vec![0; 15]] {
        let mut wire = Vec::new();
        0u8.encode(&mut wire);
        1u64.encode(&mut wire);
        REPLY_STATUS_TOO_LARGE.encode(&mut wire);
        short.encode(&mut wire);
        assert!(
            AsyncReply::from_bytes(&wire).is_err(),
            "short payload len {} must fail",
            short.len()
        );
    }
}

#[test]
fn handing_on_an_oversize_request_neither_parks_nor_takes_a_place() {
    use funga_stroma::HandedOn;
    struct Desk(Out);
    impl Plugin for Desk {
        type Face = To<Work>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let input = s.message::<Work>(());
            let log = s.state_with(1, Progress::default());
            s.group(log)
                .on_with(
                    input,
                    |m: In<Work>, _: &mut Progress, out: Out| -> Result<HandedOn<()>, HandlerErr> {
                        let (_, asker) = m.into_parts();
                        out.hand_on(Frame(0, vec![0; 65537]), asker)
                    },
                    self.0,
                )
                .declines_on(&self.0);
            Ok(input)
        }
    }
    let rt = Runtime::stepped(17);
    let (_, out) = rt.add(Slot(1, true, Frame::QUEUE), "target").unwrap();
    let _ = read(&rt, out);
    let (_, desk) = rt.add(Desk(out), "desk").unwrap();
    assert_eq!(
        rt.block_on(desk.ask(Work(0))).unwrap(),
        Err(CallError::TooLarge {
            size: 65549,
            limit: 65536
        })
    );
    assert_eq!(rt.parked_inputs(), 0);
    fill(out);
}

#[test]
fn native_family_admission_waits_for_the_mount_then_returns_before_the_answer() {
    use funga_stroma::ToFamily;
    struct Members;
    impl Plugin for Members {
        type Face = ToFamily<Frame>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let family = s.family_slot::<Progress>(());
            family.put(5, Progress::default()).unwrap();
            s.for_each_in(family, |key, _, child| {
                let to = child.message_in_with::<Frame>("queue", key, Frame::QUEUE);
                child.actor(
                    |_: In<Frame>| async {
                        funga_stroma::sleep(Duration::from_secs(1)).await.unwrap();
                    },
                    to,
                );
                Ok(())
            });
            Ok(s.to_family_in::<Frame>("queue"))
        }
    }
    let rt = Runtime::stepped(81);
    let (_, family) = rt.add(Members, "parent").unwrap();
    let before = rt.now();
    let answer = rt.block_on(family.start_ask(5, frame(0))).unwrap().unwrap();
    assert_eq!(rt.now(), before);
    assert!(matches!(
        rt.block_on(family.start_ask(6, frame(0))).unwrap(),
        Err(CallError::Gone(_))
    ));
    rt.block_on(answer).unwrap().unwrap();
    assert!(rt.now().since(before) >= Duration::from_secs(1));
}

#[test]
fn a_place_that_is_held_stays_valid_when_the_receiver_comes_with_fewer() {
    struct Client;
    impl Plugin for Client {
        type Face = Out;
        fn build(self, _: Key, s: &mut Setup) -> Result<Out, SetupError> {
            Ok(s.import_message(1))
        }
    }
    let one = Queue {
        places: 1,
        bytes: 65536,
    };
    let none_fits = Queue { places: 1, bytes: 1 };
    for (limits, arrives) in [(Frame::QUEUE, true), (one, true), (none_fits, false)] {
        let rt = Runtime::stepped(8);
        let (_, to) = rt.add(Client, "client").unwrap();
        // One waits, and a handler that has not ended holds a place for another.
        let first = to.start_ask(frame(7));
        let first = rt.block_on(first).unwrap().unwrap();
        let gate = Gate::default();
        let face = sender(&rt, to, Action::Disappear(gate.clone()));
        let done = face.0.ask(Work(0));
        until(&rt, || gate.lock().unwrap().1.is_some());
        let (_, adopted) = rt.add(Slot(1, true, limits), "receiver").unwrap();
        assert_eq!(to, adopted);
        let wake = {
            let mut state = gate.lock().unwrap();
            state.0 = true;
            state.1.take().unwrap()
        };
        wake.wake();
        rt.block_on(done).unwrap().unwrap();
        if arrives {
            check(&rt, &read(&rt, to), [7, 0]);
        } else {
            check(&rt, &read(&rt, to), []);
            let answer = rt.block_on(first).unwrap();
            assert!(
                matches!(answer, Err(CallError::TooLarge { limit: 1, .. })),
                "{answer:?}"
            );
        }
    }
}

#[test]
fn window_cursor_sizes_include_range_bounds_and_escaped_keys() {
    use funga_stroma::{Codec, WindowSpec};
    let cursor = WindowSpec::around("a\0b".to_string(), 1, 3);
    for spec in [
        WindowSpec::head(10),
        cursor.clone(),
        cursor.clone().within("a".to_string()..),
        cursor.within("a".to_string()..="c\0".to_string()),
    ] {
        assert_eq!(spec.encoded_len(), Some(spec.to_bytes().len()));
    }
}
