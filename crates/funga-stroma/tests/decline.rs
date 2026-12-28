//! Handler decline: a handler that relays to a target may decline its input while the target is
//! full. It is rolled back, its input stays first in its queue, and it is offered again when the
//! target has room, so a waiting producer slows down instead of dropping messages.
use funga_stroma::{
    CallError, Config, Face, HandlerErr, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

// Kinds

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Item@1", key = (), reply = ())]
struct Item(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Note@1", key = (), reply = ())]
struct Note(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Relayed@1", key = (), reply = ())]
struct Relayed(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Recorded@1", key = (), reply = ())]
struct Recorded(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "decline/Seen@1", key = ())]
struct Seen(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "decline/RelayState@1", key = ())]
struct RelayState {
    relayed: u64,
    /// Handling order: `i<n>` for an item relayed, `n<n>` for a note.
    log: Vec<String>,
}

// Sinks

/// A consumer that takes `delay_ms` per item, then records it.
struct SlowSink {
    delay_ms: u64,
}
#[derive(Clone, Copy, Face)]
struct SinkFace {
    relayed: To<Relayed>,
    seen: Read<Seen>,
}

async fn consume_slowly(e: In<Relayed>, record: To<Recorded>, delay_ms: Config<u64>) -> Result<(), CallError> {
    funga_stroma::sleep(Duration::from_millis(*delay_ms)).await?;
    record.send_async(Recorded(e.into_inner().0)).await
}

fn on_recorded(e: In<Recorded>, seen: &mut Seen) {
    seen.0.push(e.into_inner().0);
}

impl Plugin for SlowSink {
    type Face = SinkFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<SinkFace, SetupError> {
        let seen = s.state_with((), Seen::default());
        let record = s.private_message::<Recorded>(());
        s.group(seen).on(record, on_recorded);
        let relayed = s.message::<Relayed>(());
        s.actor(consume_slowly, (relayed, record, self.delay_ms));
        Ok(SinkFace {
            relayed,
            seen: seen.read_only(),
        })
    }
}

/// Declares the target's mailbox and never serves it, so it fills and stays full.
struct Unserved;
impl Plugin for Unserved {
    type Face = To<Relayed>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Relayed>, SetupError> {
        Ok(s.message::<Relayed>(()))
    }
}

// Relays

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// `send_or_decline`, target declared.
    Decline,
    /// A plain `send` returning its error: the twin that loses items.
    PlainSend,
    /// `send_or_decline` without `declines_on`: refused.
    Undeclared,
}

struct Relay {
    out: To<Relayed>,
    mode: Mode,
}
#[derive(Clone, Copy, Face)]
struct RelayFace {
    item: To<Item>,
    note: To<Note>,
    state: Read<RelayState>,
}

fn on_item(m: In<Item>, st: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    let n = m.into_inner().0;
    out.send_or_decline(Relayed(n))?;
    st.relayed += 1;
    st.log.push(format!("i{n}"));
    Ok(())
}

fn on_item_plain(m: In<Item>, st: &mut RelayState, out: To<Relayed>) -> Result<(), CallError> {
    let n = m.into_inner().0;
    out.send(Relayed(n))?;
    st.relayed += 1;
    st.log.push(format!("i{n}"));
    Ok(())
}

fn on_note(m: In<Note>, st: &mut RelayState) {
    st.log.push(format!("n{}", m.into_inner().0));
}

impl Plugin for Relay {
    type Face = RelayFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let st = s.state_with((), RelayState::default());
        let item = s.message::<Item>(());
        let note = s.message::<Note>(());
        match self.mode {
            Mode::Decline => {
                s.group(st)
                    .on_with(item, on_item, self.out)
                    .declines_on(&self.out)
                    .on(note, on_note);
            }
            Mode::PlainSend => {
                s.group(st).on_with(item, on_item_plain, self.out).on(note, on_note);
            }
            Mode::Undeclared => {
                s.group(st).on_with(item, on_item, self.out).on(note, on_note);
            }
        }
        Ok(RelayFace {
            item,
            note,
            state: st.read_only(),
        })
    }
}

// Producers

/// A native task that sends items `from..to` with a waiting send, then the notes, counting what
/// got through and recording the first failure.
struct Producer {
    item: To<Item>,
    note: To<Note>,
    from: u64,
    to: u64,
    notes: Vec<u64>,
    sent: Arc<AtomicU64>,
    failed: Arc<Mutex<Option<String>>>,
}
impl Plugin for Producer {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Producer {
            item,
            note,
            from,
            to,
            notes,
            sent,
            failed,
        } = self;
        let started = s.native_tasks().spawn("decline-producer", async move {
            for i in from..to {
                if let Err(e) = item.send_async(Item(i)).await {
                    *failed.lock() = Some(format!("item {i}: {e:?}"));
                    return;
                }
                sent.fetch_add(1, Ordering::SeqCst);
            }
            for n in notes {
                if let Err(e) = note.send_async(Note(n)).await {
                    *failed.lock() = Some(format!("note {n}: {e:?}"));
                    return;
                }
            }
        });
        let _ = key;
        started.map_err(|e| SetupError::new("decline-producer", format!("{e:?}"), "see the error"))
    }
}

fn producer(
    item: To<Item>,
    note: To<Note>,
    from: u64,
    to: u64,
    notes: Vec<u64>,
) -> (Producer, Arc<AtomicU64>, Arc<Mutex<Option<String>>>) {
    let sent = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(Mutex::new(None));
    (
        Producer {
            item,
            note,
            from,
            to,
            notes,
            sent: sent.clone(),
            failed: failed.clone(),
        },
        sent,
        failed,
    )
}

/// A native task that asks once and records the answer.
struct Asker<M: funga_stroma::RequestKind<Reply = ()> + funga_stroma::Codec + Send + Sync + 'static> {
    to: To<M>,
    msg: Option<M>,
    answer: Arc<Mutex<Option<Result<(), CallError>>>>,
}
impl<M: funga_stroma::RequestKind<Reply = ()> + funga_stroma::Codec + Send + Sync + 'static> Plugin for Asker<M> {
    type Face = ();
    fn build(mut self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let (to, answer) = (self.to, self.answer.clone());
        let Some(msg) = self.msg.take() else { return Ok(()) };
        s.native_tasks()
            .spawn("decline-asker", async move {
                let got = to.ask(msg).await;
                *answer.lock() = Some(got);
            })
            .map_err(|e| SetupError::new("decline-asker", format!("{e:?}"), "see the error"))
    }
}

type AnswerSlot = Arc<Mutex<Option<Result<(), CallError>>>>;

fn asker<M: funga_stroma::RequestKind<Reply = ()> + funga_stroma::Codec + Send + Sync + 'static>(
    to: To<M>,
    msg: M,
) -> (Asker<M>, AnswerSlot) {
    let answer = Arc::new(Mutex::new(None));
    (
        Asker {
            to,
            msg: Some(msg),
            answer: answer.clone(),
        },
        answer,
    )
}

fn settle(rt: &Runtime) {
    let _ = rt.run_until_settled(5_000_000);
}

fn seen_of(r: Read<Seen>) -> Vec<u64> {
    r.get().ok().flatten().map(|s| s.0).unwrap_or_default()
}

fn relay_of(r: Read<RelayState>) -> RelayState {
    r.get().ok().flatten().unwrap_or_default()
}

/// Capacity between a waiting producer and the consumer: two 64-slot mailboxes, one input parked
/// first in the relay's queue, one item in the sink's hand, and one send in flight.
const BOUND: u64 = 64 + 64 + 3;

// Backpressure and order

#[test]
fn a_relay_that_declines_loses_nothing_keeps_order_and_slows_the_producer_stepped() {
    let rt = Runtime::stepped(41);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: sink.relayed,
                mode: Mode::Decline,
            },
            "relay",
        )
        .expect("relay");
    let n = 2_000;
    let (p, sent, failed) = producer(relay.item, relay.note, 0, n, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");

    // Time stands still: the sink takes one item and sleeps. The relay fills the sink, then
    // declines; its own queue fills; the producer's send waits.
    settle(&rt);
    let got = sent.load(Ordering::SeqCst);
    assert!(got < n, "the producer was not slowed: it sent all {got}");
    assert!(got <= BOUND, "more in flight than two queues hold: {got} > {BOUND}");
    assert_eq!(rt.parked_inputs(), 1, "the relay's declined input waits for room");
    assert!(rt.decline_counts().declined >= 1, "{:?}", rt.decline_counts());
    assert_eq!(failed.lock().clone(), None);

    rt.advance_by(Duration::from_millis(n * 3), 50_000_000);
    let seen = seen_of(sink.seen);
    assert_eq!(
        seen,
        (0..n).collect::<Vec<_>>(),
        "lost or reordered across decline and re-offer"
    );
    let st = relay_of(relay.state);
    assert_eq!(
        st.relayed, n,
        "a declined run was counted: its writes were not rolled back"
    );
    assert_eq!(rt.parked_inputs(), 0);
    let c = rt.decline_counts();
    assert_eq!(c.refused, 0, "{:?}", rt.decline_refusals());
    assert!(c.declined > 10 && c.reoffered >= c.declined, "{c:?}");
}

#[test]
fn a_relay_that_declines_loses_nothing_and_keeps_order_on_the_real_runtime() {
    let rt = Runtime::builder().native_workers(3).module_workers(1).build();
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: sink.relayed,
                mode: Mode::Decline,
            },
            "relay",
        )
        .expect("relay");
    let n = 400;
    let (p, sent, failed) = producer(relay.item, relay.note, 0, n, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");

    let deadline = Instant::now() + Duration::from_secs(120);
    let mut most_in_flight = 0;
    while seen_of(sink.seen).len() < n as usize && Instant::now() < deadline {
        let in_flight = sent
            .load(Ordering::SeqCst)
            .saturating_sub(seen_of(sink.seen).len() as u64);
        most_in_flight = most_in_flight.max(in_flight);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(failed.lock().clone(), None);
    assert_eq!(
        seen_of(sink.seen),
        (0..n).collect::<Vec<_>>(),
        "lost or reordered on the real runtime"
    );
    assert_eq!(relay_of(relay.state).relayed, n);
    // Sent minus recorded also includes items the sink took that the recorder has not yet
    // published: the recorder's 64-slot queue, one item in its hand, plus a few in transit
    // between the two reads.
    let bound_with_recorder = BOUND + 64 + 1 + 4;
    assert!(
        most_in_flight <= bound_with_recorder,
        "the producer ran ahead of the consumer by {most_in_flight}"
    );
    assert!(
        rt.decline_counts().declined >= 1,
        "the sink never filled: {:?}",
        rt.decline_counts()
    );
    assert_eq!(rt.decline_counts().refused, 0, "{:?}", rt.decline_refusals());
    assert_eq!(rt.parked_inputs(), 0);
}

/// The twin of the first test using a plain `send`: the same relay loses items, confirming the
/// consumer is genuinely slow enough to exercise decline.
#[test]
fn twin_a_relay_with_a_plain_send_loses_items() {
    let rt = Runtime::stepped(41);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: sink.relayed,
                mode: Mode::PlainSend,
            },
            "relay",
        )
        .expect("relay");
    let n = 2_000;
    let (p, sent, _) = producer(relay.item, relay.note, 0, n, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");
    rt.advance_by(Duration::from_millis(n * 3), 50_000_000);
    assert_eq!(sent.load(Ordering::SeqCst), n, "the producer was never slowed");
    let seen = seen_of(sink.seen);
    assert!(
        seen.len() < n as usize,
        "a plain send lost nothing: the consumer was not slow enough to test decline"
    );
}

// Decline cycle

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/ToA@1", key = (), reply = ())]
struct ToA(u8);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/ToB@1", key = (), reply = ())]
struct ToB(u8);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline/SideA@1", key = ())]
struct SideA {
    first: u64,
    second: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline/SideB@1", key = ())]
struct SideB {
    first: u64,
    second: u64,
}

/// A first-hop input is passed to the other side once; a second-hop input is only counted.
fn on_to_a(m: In<ToA>, st: &mut SideA, b: To<ToB>) -> Result<(), HandlerErr> {
    if m.into_inner().0 == 1 {
        b.send_or_decline(ToB(0))?;
        st.first += 1;
    } else {
        st.second += 1;
    }
    Ok(())
}
fn on_to_b(m: In<ToB>, st: &mut SideB, a: To<ToA>) -> Result<(), HandlerErr> {
    if m.into_inner().0 == 1 {
        a.send_or_decline(ToA(0))?;
        st.first += 1;
    } else {
        st.second += 1;
    }
    Ok(())
}

/// The two queues, declared before anyone serves them so a test can fill both first.
struct PairSlots;
#[derive(Clone, Copy, Face)]
struct PairSlotsFace {
    a: To<ToA>,
    b: To<ToB>,
}
impl Plugin for PairSlots {
    type Face = PairSlotsFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<PairSlotsFace, SetupError> {
        Ok(PairSlotsFace {
            a: s.message::<ToA>(()),
            b: s.message::<ToB>(()),
        })
    }
}

/// Two groups passing first-hop inputs to each other and declining while the other is full.
struct Pair {
    a: To<ToA>,
    b: To<ToB>,
}
#[derive(Clone, Copy, Face)]
struct PairFace {
    side_a: Read<SideA>,
    side_b: Read<SideB>,
}
impl Plugin for Pair {
    type Face = PairFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<PairFace, SetupError> {
        let (a, b) = (self.a, self.b);
        let sa = s.state_with((), SideA::default());
        let sb = s.state_with((), SideB::default());
        s.group(sa).on_with(a, on_to_a, b).declines_on(&b);
        s.group(sb).on_with(b, on_to_b, a).declines_on(&a);
        Ok(PairFace {
            side_a: sa.read_only(),
            side_b: sb.read_only(),
        })
    }
}

struct Flood<M: funga_stroma::RequestKind<Reply = ()> + funga_stroma::Codec + Copy + Send + Sync + 'static> {
    to: To<M>,
    msg: M,
    n: u64,
    sent: Arc<AtomicU64>,
}
impl<M: funga_stroma::RequestKind<Reply = ()> + funga_stroma::Codec + Copy + Send + Sync + 'static> Plugin
    for Flood<M>
{
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Flood { to, msg, n, sent } = self;
        s.native_tasks()
            .spawn("decline-flood", async move {
                for _ in 0..n {
                    if to.send_async(msg).await.is_err() {
                        return;
                    }
                    sent.fetch_add(1, Ordering::SeqCst);
                }
            })
            .map_err(|e| SetupError::new("decline-flood", format!("{e:?}"), "see the error"))
    }
}

fn two_groups_declining_on_each_other(rt: &Runtime, wait: impl Fn(&dyn Fn() -> bool)) {
    let (_, slots) = rt.add(PairSlots, "slots").expect("slots");
    let n = 1_000;
    let (sa, sb) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let _ = rt
        .add(
            Flood {
                to: slots.a,
                msg: ToA(1),
                n,
                sent: sa.clone(),
            },
            "flood-a",
        )
        .expect("flood a");
    let _ = rt
        .add(
            Flood {
                to: slots.b,
                msg: ToB(1),
                n,
                sent: sb.clone(),
            },
            "flood-b",
        )
        .expect("flood b");
    // Both queues fill before either group runs so the first forward each way finds no room.
    let filled = || sa.load(Ordering::SeqCst) >= 64 && sb.load(Ordering::SeqCst) >= 64;
    let start = Instant::now();
    while !filled() && start.elapsed() < Duration::from_secs(10) {
        if rt.is_stepped() {
            settle(rt);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert!(filled(), "the queues did not fill");
    let (_, pair) = rt.add(Pair { a: slots.a, b: slots.b }, "pair").expect("pair");
    let counts = || {
        let a = pair.side_a.get().ok().flatten().unwrap_or_default();
        let b = pair.side_b.get().ok().flatten().unwrap_or_default();
        (a, b)
    };
    // Every first-hop input is either handled (and counted on the other side) or its decline refused.
    let done = || {
        let (a, b) = counts();
        sa.load(Ordering::SeqCst) == n
            && sb.load(Ordering::SeqCst) == n
            && a.second + b.second + rt.decline_counts().refused == 2 * n
    };
    wait(&done);
    let (a, b) = counts();
    assert_eq!(
        (sa.load(Ordering::SeqCst), sb.load(Ordering::SeqCst)),
        (n, n),
        "a producer is stuck: deadlock"
    );
    let refused = rt.decline_counts().refused;
    assert_eq!(
        a.second + b.second + refused,
        2 * n,
        "an input was lost or stuck: a={a:?} b={b:?} refused={refused}"
    );
    assert_eq!(
        a.first + b.first,
        a.second + b.second,
        "a forward was lost: a={a:?} b={b:?}"
    );
    assert_eq!(rt.parked_inputs(), 0, "an input is still parked at rest");
    if refused > 0 {
        assert!(
            rt.decline_refusals().iter().all(|r| r.contains("deadlock")),
            "{:?}",
            rt.decline_refusals()
        );
    }
}

#[test]
fn two_groups_that_decline_on_each_other_do_not_deadlock_stepped() {
    let rt = Runtime::stepped(5);
    two_groups_declining_on_each_other(&rt, |done: &dyn Fn() -> bool| {
        for _ in 0..200 {
            settle(&rt);
            if done() {
                return;
            }
        }
    });
    let c = rt.decline_counts();
    assert!(c.refused > 0, "the cycle never formed: {c:?}");
    assert!(
        c.declined > 0,
        "nothing was parked: refusing every forward would also pass the counts: {c:?}"
    );
}

#[test]
fn two_groups_that_decline_on_each_other_do_not_deadlock_real() {
    let rt = Runtime::builder().native_workers(3).module_workers(1).build();
    two_groups_declining_on_each_other(&rt, |done: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !done() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

// Target removed

#[test]
fn a_declined_input_whose_target_is_removed_is_answered_gone() {
    let rt = Runtime::stepped(9);
    let (sink_h, target) = rt.add(Unserved, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: target,
                mode: Mode::Decline,
            },
            "relay",
        )
        .expect("relay");
    // 64 fill the target; the 65th is asked, declined, and parked.
    let (p, sent, _) = producer(relay.item, relay.note, 0, 64, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");
    settle(&rt);
    assert_eq!(sent.load(Ordering::SeqCst), 64);
    let (a, answer) = asker(relay.item, Item(64));
    let _ = rt.add(a, "asker").expect("asker");
    settle(&rt);
    assert_eq!(rt.parked_inputs(), 1, "the asked input is declined and waits");
    assert_eq!(*answer.lock(), None, "a declined input was answered while it waits");

    rt.remove(sink_h);
    settle(&rt);
    let got = answer.lock().clone();
    assert!(
        matches!(got, Some(Err(CallError::Gone(_)))),
        "a declined input whose target went must be answered Gone, got {got:?}"
    );
    assert_eq!(rt.parked_inputs(), 0, "the input is stuck");
    assert_eq!(relay_of(relay.state).relayed, 64);
}

// Fairness and same-sender order

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Feed@1", key = (), reply = ())]
struct Feed {
    from: u64,
    to: u64,
    /// A note sent after the items (0: none).
    note: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline/Feeds@1", key = ())]
struct Feeds(u64);

fn on_feed(m: In<Feed>, f: &mut Feeds, item: To<Item>, note: To<Note>) -> Result<(), CallError> {
    let Feed { from, to, note: n } = m.into_inner();
    for i in from..to {
        item.send(Item(i))?;
    }
    if n != 0 {
        note.send(Note(n))?;
    }
    f.0 += 1;
    Ok(())
}

/// Sends items and notes from a group handler: one sender with its own actor identity.
struct Feeder {
    item: To<Item>,
    note: To<Note>,
}
impl Plugin for Feeder {
    type Face = To<Feed>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Feed>, SetupError> {
        let st = s.state_with((), Feeds::default());
        let feed = s.message::<Feed>(());
        s.group(st).on_with(feed, on_feed, (self.item, self.note));
        Ok(feed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Kick@1", key = (), reply = ())]
struct Kick;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline/Kicks@1", key = ())]
struct Kicks(u64);

fn on_kick(_: In<Kick>, k: &mut Kicks, note: To<Note>) -> Result<(), CallError> {
    for n in 1..=10 {
        note.send(Note(n))?;
    }
    k.0 += 1;
    Ok(())
}

/// Sends notes 1..=10 from a group handler: a distinct sender identity.
struct Kicker {
    note: To<Note>,
}
impl Plugin for Kicker {
    type Face = To<Kick>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Kick>, SetupError> {
        let st = s.state_with((), Kicks::default());
        let kick = s.message::<Kick>(());
        s.group(st).on_with(kick, on_kick, self.note);
        Ok(kick)
    }
}

#[test]
fn other_senders_are_served_while_an_input_is_declined_and_the_same_sender_waits_behind_it() {
    let rt = Runtime::stepped(13);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: sink.relayed,
                mode: Mode::Decline,
            },
            "relay",
        )
        .expect("relay");
    let (_, feed) = rt
        .add(
            Feeder {
                item: relay.item,
                note: relay.note,
            },
            "feeder",
        )
        .expect("feeder");
    let feed_once = |name: &str, f: Feed| {
        let (a, answer) = asker(feed, f);
        let _ = rt.add(a, name).expect("feed");
        settle(&rt);
        assert_eq!(*answer.lock(), Some(Ok(())), "{name}");
    };
    // One sender (the feeder): items 0..=66. One in the sink's hand, 64 queued there, 65
    // declined, 66 behind it. (A handler sends at most its 16-slot share to one target.)
    for (k, from) in [0u64, 16, 32, 48, 64].into_iter().enumerate() {
        feed_once(
            &format!("feed-{k}"),
            Feed {
                from,
                to: (from + 16).min(67),
                note: 0,
            },
        );
    }
    assert_eq!(rt.parked_inputs(), 1);
    // Another sender's notes, sent while item 65 is declined, are served immediately.
    let (_, kick) = rt.add(Kicker { note: relay.note }, "kicker").expect("kicker");
    let (k, kicked) = asker(kick, Kick);
    let _ = rt.add(k, "kick").expect("kick");
    settle(&rt);
    assert_eq!(*kicked.lock(), Some(Ok(())));
    let log = relay_of(relay.state).log;
    for n in 1..=10 {
        assert!(
            log.contains(&format!("n{n}")),
            "another sender's note {n} waited behind a declined input: {log:?}"
        );
    }
    // The feeder's own note, of another kind, sent after its declined item must wait.
    feed_once(
        "feed-note",
        Feed {
            from: 0,
            to: 0,
            note: 100,
        },
    );
    let log = relay_of(relay.state).log;
    assert!(
        !log.contains(&"n100".to_owned()),
        "a note overtook its own sender's declined item: {log:?}"
    );
    assert!(!log.contains(&"i65".to_owned()));

    rt.advance_by(Duration::from_millis(500), 50_000_000);
    let log = relay_of(relay.state).log;
    let at = |e: &str| log.iter().position(|x| x == e);
    assert!(at("n100").is_some(), "{log:?}");
    assert!(
        at("i65") < at("i66") && at("i66") < at("n100"),
        "one sender's order broke: {log:?}"
    );
    assert_eq!(seen_of(sink.seen), (0..67).collect::<Vec<_>>());
}

// Waited call

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Bump@1", key = (), reply = u64)]
struct Bump;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline/Bumps@1", key = ())]
struct Bumps(u64);

fn on_bump(_: In<Bump>, n: &mut Bumps) -> Reply<u64> {
    n.0 += 1;
    Reply(n.0)
}

async fn on_item_after_asking(
    m: In<Item>,
    st: &mut RelayState,
    out: To<Relayed>,
    bump: To<Bump>,
) -> Result<(), HandlerErr> {
    let n = m.into_inner().0;
    bump.ask(Bump).await?;
    out.send_or_decline(Relayed(n))?;
    st.relayed += 1;
    Ok(())
}

struct AskingRelay {
    out: To<Relayed>,
}
impl Plugin for AskingRelay {
    type Face = (RelayFace, Read<Bumps>);
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let bumps = s.state_with((), Bumps::default());
        let bump = s.message::<Bump>(());
        s.group(bumps).on(bump, on_bump);
        let st = s.state_with((), RelayState::default());
        let item = s.message::<Item>(());
        let note = s.message::<Note>(());
        s.group(st)
            .on_with(item, on_item_after_asking, (self.out, bump))
            .declines_on(&self.out)
            .on(note, on_note);
        Ok((
            RelayFace {
                item,
                note,
                state: st.read_only(),
            },
            bumps.read_only(),
        ))
    }
}

#[test]
fn a_run_that_made_a_waited_call_is_answered_full_and_never_asks_twice() {
    let rt = Runtime::stepped(17);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, (relay, bumps)) = rt.add(AskingRelay { out: sink.relayed }, "relay").expect("relay");
    let n = 80;
    let (p, sent, _) = producer(relay.item, relay.note, 0, n, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");
    settle(&rt);
    rt.advance_by(Duration::from_millis(1_000), 50_000_000);
    assert_eq!(sent.load(Ordering::SeqCst), n);
    let asked = bumps.get().ok().flatten().unwrap_or_default().0;
    assert_eq!(
        asked, n,
        "a handler that asked and then met a full target was run again and asked again"
    );
    let c = rt.decline_counts();
    assert_eq!(c.declined, 0, "a run that asked was parked: {c:?}");
    assert_eq!(relay_of(relay.state).relayed + c.refused, n, "{c:?}");
    assert!(c.refused > 0, "the target never filled: {c:?}");
    assert!(
        rt.decline_refusals().iter().all(|r| r.contains("waited call")),
        "{:?}",
        rt.decline_refusals()
    );
    assert_eq!(rt.parked_inputs(), 0);
}

// Share limits and undeclared targets

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline/Burst@1", key = (), reply = ())]
struct Burst(u64);

fn on_burst(m: In<Burst>, _: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    for i in 0..m.into_inner().0 {
        out.send_or_decline(Relayed(i))?;
    }
    Ok(())
}

struct Burster {
    out: To<Relayed>,
}
impl Plugin for Burster {
    type Face = To<Burst>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Burst>, SetupError> {
        let st = s.state_with((), RelayState::default());
        let burst = s.message::<Burst>(());
        s.group(st).on_with(burst, on_burst, self.out).declines_on(&self.out);
        Ok(burst)
    }
}

#[test]
fn a_need_beyond_the_share_is_refused_not_parked() {
    let rt = Runtime::stepped(19);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, burst) = rt.add(Burster { out: sink.relayed }, "burster").expect("burster");
    // 16 is the share of a 64-place mailbox: fits; 17 never can, even in an empty target.
    let (a16, ok) = asker(burst, Burst(16));
    let _ = rt.add(a16, "a16").expect("a16");
    settle(&rt);
    assert_eq!(*ok.lock(), Some(Ok(())));
    rt.advance_by(Duration::from_millis(100), 50_000_000);
    let (a17, over) = asker(burst, Burst(17));
    let _ = rt.add(a17, "a17").expect("a17");
    settle(&rt);
    assert_eq!(
        *over.lock(),
        Some(Err(CallError::Full)),
        "a need over the share must be answered Full at once"
    );
    assert_eq!(
        rt.parked_inputs(),
        0,
        "a need over the share was parked; room for it never comes"
    );
    assert_eq!(rt.decline_counts().declined, 0);
    assert!(
        rt.decline_refusals().iter().any(|r| r.contains("share")),
        "{:?}",
        rt.decline_refusals()
    );
}

#[test]
fn a_decline_on_an_undeclared_target_is_refused() {
    let rt = Runtime::stepped(23);
    let (_, target) = rt.add(Unserved, "sink").expect("sink");
    let (_, relay) = rt
        .add(
            Relay {
                out: target,
                mode: Mode::Undeclared,
            },
            "relay",
        )
        .expect("relay");
    let (p, _, _) = producer(relay.item, relay.note, 0, 64, Vec::new());
    let _ = rt.add(p, "producer").expect("producer");
    settle(&rt);
    let (a, answer) = asker(relay.item, Item(64));
    let _ = rt.add(a, "asker").expect("asker");
    settle(&rt);
    assert_eq!(*answer.lock(), Some(Err(CallError::Full)));
    assert_eq!(rt.parked_inputs(), 0);
    assert!(
        rt.decline_refusals().iter().any(|r| r.contains("did not declare")),
        "{:?}",
        rt.decline_refusals()
    );
}

#[test]
fn declines_on_a_handler_that_cannot_decline_is_a_setup_error() {
    struct Bad;
    impl Plugin for Bad {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state_with((), RelayState::default());
            let out = s.message::<Relayed>(());
            let _ = s.group(st).declines_on(&out);
            Ok(())
        }
    }
    let rt = Runtime::stepped(1);
    let err = rt.add(Bad, "bad").err().map(|e| format!("{e:?}")).unwrap_or_default();
    assert!(err.contains("declines_on"), "{err}");
}
