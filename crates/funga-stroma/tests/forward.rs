//! Passing messages on without losing any. `Setup::forward` declines while its target is full;
//! the same relay written as `let _ = to.try_send(..)` in an actor loses messages, and the
//! runtime tells on it.
use funga_stroma::{
    Batch, CallError, Config, Emit, Face, HandlerErr, In, Key, Message, Out, Plugin, Read, Runtime, Setup, SetupError,
    State, To, Watch,
};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "forward/Item@1", key = (), reply = ())]
struct Item(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "forward/Passed@1", key = (), reply = ())]
struct Passed(u64);

/// What arrived: how many, the last one, and whether each was the one after the last.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "forward/Seen@1", key = ())]
struct Seen {
    count: u64,
    last: u64,
    in_order: bool,
}

fn on_passed(m: In<Passed>, seen: &mut Seen, pause: Config<Duration>) {
    let n = m.into_inner().0;
    // A consumer that takes its time over a batch now and then, so that its queue fills.
    if n.is_multiple_of(512) {
        std::thread::sleep(*pause);
    }
    seen.in_order = seen.count == 0 || (seen.in_order && n > seen.last);
    seen.count += 1;
    seen.last = n;
}

#[derive(Clone, Copy)]
enum How {
    Forward,
    /// The mistake: an actor that looks as if it waited.
    Ignored,
}

struct Chain {
    how: How,
    items: u64,
    pause: Duration,
    /// Passes on only every so many.
    every: u64,
}

#[derive(Clone, Copy, Face)]
struct ChainFace {
    seen: Read<Seen>,
}

async fn careless(m: In<Item>, to: To<Passed>) {
    let _ = to.try_send(Passed(m.into_inner().0));
}

impl Plugin for Chain {
    type Face = ChainFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<ChainFace, SetupError> {
        let seen = s.state_with((), Seen::default());
        let passed = s.private_message::<Passed>(());
        s.group(seen).on_with(passed, on_passed, self.pause);
        let item = s.private_message::<Item>(());
        match self.how {
            How::Forward => {
                let every = self.every;
                s.forward(&item, &passed, move |i: Item| {
                    i.0.is_multiple_of(every).then_some(Passed(i.0))
                });
            }
            How::Ignored => {
                s.actor(careless, (item, passed));
            }
        }
        let items = self.items;
        s.native_tasks()
            .spawn("producer", async move {
                for n in 1..=items {
                    if item.send(Item(n)).await.is_err() {
                        return;
                    }
                }
            })
            .map_err(|e| SetupError::new("producer", format!("{e:?}"), "give the runtime native workers"))?;
        Ok(ChainFace { seen: seen.read_only() })
    }
}

fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn a_forwarder_before_a_slow_target_loses_nothing_and_keeps_the_order() {
    const N: u64 = 100_000;
    let rt = Runtime::builder().native_workers(3).build();
    let (_, face) = rt
        .add(
            Chain {
                how: How::Forward,
                items: N,
                pause: Duration::from_millis(1),
                every: 1,
            },
            "chain",
        )
        .unwrap();
    until("the last item", || face.seen.get().unwrap().unwrap().last == N);
    assert_eq!(
        face.seen.get().unwrap().unwrap(),
        Seen {
            count: N,
            last: N,
            in_order: true
        }
    );
    let counts = rt.decline_counts();
    assert!(
        counts.declined > 0,
        "the target was never full, so nothing was tested: {counts:?}"
    );
    assert_eq!(counts.refused, 0, "{:?}", rt.decline_refusals());
    assert_eq!(rt.full_passed_over(), vec![], "a decline is not a message passed over");
}

#[test]
fn what_the_map_leaves_out_ends_here() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_, face) = rt
        .add(
            Chain {
                how: How::Forward,
                items: 9_000,
                pause: Duration::ZERO,
                every: 3,
            },
            "chain",
        )
        .unwrap();
    until("the last item", || face.seen.get().unwrap().unwrap().last == 9_000);
    assert_eq!(
        face.seen.get().unwrap().unwrap(),
        Seen {
            count: 3_000,
            last: 9_000,
            in_order: true
        }
    );
}

#[test]
fn a_full_answer_passed_over_is_counted() {
    const N: u64 = 20_000;
    let rt = Runtime::builder().native_workers(3).build();
    let (_, face) = rt
        .add(
            Chain {
                how: How::Ignored,
                items: N,
                pause: Duration::from_millis(3),
                every: 1,
            },
            "chain",
        )
        .unwrap();
    until("the runtime to tell on it", || !rt.full_passed_over().is_empty());
    // Let it run dry: what was sent and did not arrive is what the count says.
    let arrived = || face.seen.get().unwrap().unwrap().count;
    let passed_over = || rt.full_passed_over().iter().map(|t| t.2).sum::<u64>();
    until("every item to have arrived or been counted", || {
        arrived() + passed_over() == N
    });
    let told = rt.full_passed_over();
    assert_eq!(told.len(), 1, "{told:?}");
    let (handler, target, times) = &told[0];
    assert!(handler.contains("careless"), "{handler}");
    assert_eq!(target, "forward/Passed@1");
    assert!(*times > 0 && arrived() < N, "nothing was lost, so nothing was tested");
}

/// A handler that returns the error, or keeps the message, has seen it: only a run that ends well counts.
struct Honest;
async fn honest(m: In<Item>, to: To<Passed>) -> Result<(), CallError> {
    to.try_send(Passed(m.into_inner().0))
}
impl Plugin for Honest {
    type Face = To<Item>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Item>, SetupError> {
        let nobody_serves = s.private_message::<Passed>(());
        let item = s.message::<Item>(());
        s.actor(honest, (item, nobody_serves));
        Ok(item)
    }
}

#[test]
fn an_error_returned_is_not_passed_over() {
    let rt = Runtime::stepped(4);
    let (_, item) = rt.add(Honest, "honest").unwrap();
    for n in 0..200 {
        let _ = rt.block_on(async move { item.ask(Item(n)).await }).unwrap();
    }
    assert_eq!(rt.full_passed_over(), vec![]);
}

/// Two forwarders that feed each other cannot both wait: refused and counted, not stuck.
struct Ring;
#[derive(Clone, Copy, Face)]
struct RingFace {
    a: To<Item>,
    b: To<Passed>,
}
impl Plugin for Ring {
    type Face = RingFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<RingFace, SetupError> {
        let (a, b) = (s.message::<Item>(()), s.message::<Passed>(()));
        s.forward(&a, &b, |i: Item| Some(Passed(i.0)));
        s.forward(&b, &a, |p: Passed| Some(Item(p.0)));
        Ok(RingFace { a, b })
    }
}

#[test]
fn two_forwarders_in_a_ring_are_refused_not_stuck() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_, ring) = rt.add(Ring, "ring").unwrap();
    let start = Instant::now();
    let mut n = 0;
    while rt.decline_counts().refused == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "nothing was refused: {:?}",
            rt.decline_counts()
        );
        let _ = rt.block_on(async move { (ring.a.try_send(Item(n)), ring.b.try_send(Passed(n))) });
        n += 1;
    }
    assert!(
        rt.decline_refusals().iter().any(|r| r.contains("deadlock")),
        "{:?}",
        rt.decline_refusals()
    );
}

/// `has_room` says beforehand what the next send will be told, in a handler that has already taken places.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "forward/Taken@1", key = ())]
struct Taken {
    sent: u64,
    agreed: bool,
}
fn fill(_: In<Item>, st: &mut Taken, to: To<Passed>) {
    st.agreed = true;
    for n in 0..100 {
        let room = to.has_room();
        let sent = to.try_send(Passed(n)).is_ok();
        st.agreed &= room == sent;
        st.sent += u64::from(sent);
    }
}
struct Filler;
impl Plugin for Filler {
    type Face = (To<Item>, Read<Taken>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let nobody_serves = s.private_message::<Passed>(());
        let (item, st) = (s.message::<Item>(()), s.state_with((), Taken::default()));
        s.group(st).on_with(item, fill, nobody_serves);
        Ok((item, st.read_only()))
    }
}

#[test]
fn has_room_agrees_with_the_send_after_it() {
    let rt = Runtime::stepped(7);
    let (_, (item, taken)) = rt.add(Filler, "filler").unwrap();
    for _ in 0..6 {
        rt.block_on(async move { item.ask(Item(0)).await }).unwrap().unwrap();
        assert!(taken.get().unwrap().unwrap().agreed);
    }
    let sent = taken.get().unwrap().unwrap().sent;
    assert!((1..=64).contains(&sent), "{sent}");
}

// Counting lost messages

/// What meets the full queue, and how the handler goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Codec)]
enum Meets {
    /// A send whose error is returned.
    Send,
    /// A call whose error is returned.
    Ask,
    AskWithin,
    /// A call whose error is ignored.
    AskIgnored,
    /// A decline that was not declared.
    Decline,
    /// Another error than `Full`: also an input that is lost, but not to a full queue.
    Other,
}
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "forward/Try@1", key = (), reply = ())]
struct Try(Meets);
#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Event)]
#[event(name = "forward/TryEvent@1", key = ())]
struct TryEvent(Meets);
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "forward/TryState@1", key = ())]
struct TryState(Option<Meets>);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "forward/Group@1", key = u64)]
struct Group;
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "forward/Derived@1", key = ())]
struct Derived;

async fn meet(what: Meets, full: To<Passed>) -> Result<(), HandlerErr> {
    match what {
        Meets::Send => full.try_send(Passed(0))?,
        Meets::Ask => full.ask(Passed(0)).await?,
        Meets::AskWithin => full.ask_timeout(Passed(0), Duration::from_secs(1)).await?,
        Meets::AskIgnored => {
            let _ = full.ask(Passed(0)).await;
        }
        Meets::Decline => full.send_or_decline(Passed(0))?,
        Meets::Other => return Err(HandlerErr::Text("on purpose".into())),
    }
    Ok(())
}
fn meet_now(what: Meets, full: To<Passed>) -> Result<(), HandlerErr> {
    match what {
        Meets::Decline => full.send_or_decline(Passed(0)),
        Meets::Other => Err(HandlerErr::Text("on purpose".into())),
        _ => Ok(full.try_send(Passed(0))?),
    }
}

async fn on_try(m: In<Try>, full: To<Passed>) -> Result<(), HandlerErr> {
    meet(m.into_inner().0, full).await
}
fn on_try_now(m: In<Try>, full: To<Passed>) -> Result<(), HandlerErr> {
    meet_now(m.into_inner().0, full)
}
async fn on_try_in_group(m: In<Try>, _: &mut Group, full: To<Passed>) -> Result<(), HandlerErr> {
    meet(m.into_inner().0, full).await
}
/// Alone in its queue, so the batch is one.
fn on_batch(m: Batch<Try>, _: &mut Group, full: To<Passed>) -> Result<(), HandlerErr> {
    m.iter().try_for_each(|t| meet_now(t.0, full))
}
async fn on_event(m: In<TryEvent>, full: To<Passed>) -> Result<(), HandlerErr> {
    meet(m.into_inner().0, full).await
}
fn on_event_now(m: In<TryEvent>, full: To<Passed>) -> Result<(), HandlerErr> {
    meet_now(m.into_inner().0, full)
}
async fn on_event_in_group(m: In<TryEvent>, _: &mut Group, full: To<Passed>) -> Result<(), HandlerErr> {
    meet(m.into_inner().0, full).await
}
async fn on_state(w: Watch<TryState>, full: To<Passed>) -> Result<(), HandlerErr> {
    match w.0 {
        Some(what) => meet(what, full).await,
        None => Ok(()),
    }
}
fn on_state_in_group(w: Watch<TryState>, _: &mut Group, full: To<Passed>) -> Result<(), HandlerErr> {
    w.0.map_or(Ok(()), |what| meet_now(what, full))
}
/// Runs within the pass of the write it depends on.
fn derive(w: Watch<TryState>, full: To<Passed>) -> Result<Out<Derived>, HandlerErr> {
    w.0.map_or(Ok(()), |what| meet_now(what, full))?;
    Ok(Out(Derived))
}

/// One handler of the kind it names.
struct Kinds(&'static str);
#[derive(Clone, Copy, Face)]
struct KindsFace {
    msg: To<Try>,
    event: Emit<TryEvent>,
    set: To<SetTry>,
    full: To<Passed>,
}
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "forward/SetTry@1", key = (), reply = ())]
struct SetTry(Meets);
impl Plugin for Kinds {
    type Face = KindsFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<KindsFace, SetupError> {
        let (msg, event, full) = (s.message::<Try>(()), s.event::<TryEvent>(()), s.message::<Passed>(()));
        let (state, set) = (s.state_with((), TryState(None)), s.message::<SetTry>(()));
        s.group(state)
            .on(set, |m: In<SetTry>, st: &mut TryState| st.0 = Some(m.into_inner().0));
        let (state, heard) = (state.read_only(), event.read_only());
        let (group, derived) = (s.state_with(1, Group), s.state::<Derived>(()));
        match self.0 {
            "message" => drop(s.actor(on_try, (msg, full))),
            "message, sync" => drop(s.actor(on_try_now, (msg, full))),
            "message, group" => drop(s.group(group).on_with(msg, on_try_in_group, full)),
            "message, declines" => drop(s.group(group).on_with(msg, on_try_in_group, full).declines_on(&full)),
            "message, batch" => drop(s.group(group).on_with(msg, on_batch, full)),
            "event" => drop(s.actor(on_event, (heard, full))),
            "event, sync" => drop(s.actor(on_event_now, (heard, full))),
            "event, group" => drop(s.group(group).on_with(heard, on_event_in_group, full)),
            "state" => drop(s.actor(on_state, (state, full))),
            "state, group" => drop(s.group(group).on_with(state, on_state_in_group, full)),
            "state, pass" => drop(s.actor_to(derive, (state, full), derived)),
            other => panic!("{other}"),
        }
        Ok(KindsFace { msg, event, set, full })
    }
}

/// `asked`: somebody waits for the answer. Returns what the counter says of `forward/Passed@1`, and what the asker heard.
fn try_one(kind: &'static str, what: Meets, asked: bool) -> (u64, Option<Result<(), CallError>>) {
    let rt = Runtime::stepped(8);
    let (_, f) = rt.add(Kinds(kind), "kinds").unwrap();
    rt.block_on(async move { while f.full.try_send(Passed(0)).is_ok() {} })
        .unwrap();
    let heard = rt
        .block_on(async move {
            match kind.split(',').next().unwrap() {
                "message" if asked => return Some(f.msg.ask(Try(what)).await),
                "message" => f.msg.try_send(Try(what)).unwrap(),
                "event" => f.event.emit(TryEvent(what)).unwrap(),
                _ => f.set.try_send(SetTry(what)).unwrap(),
            }
            None
        })
        .unwrap();
    let _ = rt.run_until_settled(10_000);
    let told = rt.full_passed_over();
    assert!(
        told.iter().all(|(_, target, _)| target == "forward/Passed@1"),
        "{kind}, {what:?}: {told:?}"
    );
    (told.iter().map(|t| t.2).sum(), heard)
}

#[test]
fn every_input_and_message_lost_to_a_full_queue_is_counted_once_and_nothing_else_is() {
    let is_async = [
        "message",
        "message, group",
        "message, declines",
        "event",
        "event, group",
        "state",
    ];
    let others = [
        "message, sync",
        "message, batch",
        "event, sync",
        "state, group",
        "state, pass",
    ];
    for kind in is_async.into_iter().chain(others) {
        for what in [
            Meets::Send,
            Meets::Ask,
            Meets::AskWithin,
            Meets::AskIgnored,
            Meets::Decline,
            Meets::Other,
        ] {
            if others.contains(&kind) && matches!(what, Meets::Ask | Meets::AskWithin | Meets::AskIgnored) {
                continue;
            }
            if kind == "message, declines" && what == Meets::Decline {
                continue; // It waits for room, so nothing is lost.
            }
            assert_eq!(
                try_one(kind, what, false).0,
                u64::from(what != Meets::Other),
                "{kind}, {what:?}: nobody waits"
            );
            if kind.starts_with("message") {
                // The asker has the error, so nothing is lost that nobody knows of, but for a call that the handler ignored.
                let (told, heard) = try_one(kind, what, true);
                assert_eq!(told, u64::from(what == Meets::AskIgnored), "{kind}, {what:?}: asked");
                assert_eq!(heard.unwrap().is_err(), what != Meets::AskIgnored, "{kind}, {what:?}");
            }
        }
    }
}
