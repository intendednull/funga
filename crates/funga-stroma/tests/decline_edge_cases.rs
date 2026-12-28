//! Handler decline edge cases: decline requested by the target's own consumer, crash on re-offer,
//! parked inputs ahead of later deliveries, slot drain mid-handler, imported erased mailboxes,
//! per-sender share larger than total share, and invalid `declines_on` handler shapes.
use funga_stroma::{
    CallError, Config, Face, HandlerErr, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Item@1", key = (), reply = ())]
struct Item(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Note@1", key = (), reply = ())]
struct Note(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Relayed@1", key = (), reply = ())]
struct Relayed(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Recorded@1", key = (), reply = ())]
struct Recorded(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Seen@1", key = ())]
struct Seen(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/RelayState@1", key = ())]
struct RelayState {
    relayed: u64,
    log: Vec<String>,
}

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

fn on_item(m: In<Item>, st: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    let n = m.into_inner().0;
    out.send_or_decline(Relayed(n))?;
    st.relayed += 1;
    st.log.push(format!("i{n}"));
    Ok(())
}
fn on_note(m: In<Note>, st: &mut RelayState) {
    st.log.push(format!("n{}", m.into_inner().0));
}

struct Relay {
    out: To<Relayed>,
}
#[derive(Clone, Copy, Face)]
struct RelayFace {
    item: To<Item>,
    note: To<Note>,
    state: Read<RelayState>,
}
impl Plugin for Relay {
    type Face = RelayFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let st = s.state_with((), RelayState::default());
        let item = s.message::<Item>(());
        let note = s.message::<Note>(());
        s.group(st)
            .on_with(item, on_item, self.out)
            .declines_on(&self.out)
            .on(note, on_note);
        Ok(RelayFace {
            item,
            note,
            state: st.read_only(),
        })
    }
}

struct Producer {
    item: To<Item>,
    from: u64,
    to: u64,
}
impl Plugin for Producer {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Producer { item, from, to } = self;
        s.native_tasks()
            .spawn("decline-producer", async move {
                for i in from..to {
                    if item.send_async(Item(i)).await.is_err() {
                        return;
                    }
                }
            })
            .map_err(|e| SetupError::new("decline-producer", format!("{e:?}"), "see the error"))
    }
}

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

fn settle(rt: &Runtime) {
    let _ = rt.run_until_settled(5_000_000);
}
fn seen_of(r: Read<Seen>) -> Vec<u64> {
    r.get().ok().flatten().map(|s| s.0).unwrap_or_default()
}
fn relay_of(r: Read<RelayState>) -> RelayState {
    r.get().ok().flatten().unwrap_or_default()
}
fn answer_of(a: &Arc<Mutex<Option<Result<(), CallError>>>>) -> Option<Result<(), CallError>> {
    a.lock().clone()
}

// Asked by the target's consumer

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Go@1", key = (), reply = ())]
struct Go;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Consumer@1", key = ())]
struct ConsumerState {
    taken: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Zed@1", key = (), reply = ())]
struct Zed(u64);

async fn consume_zed_slowly(_: In<Zed>) -> Result<(), CallError> {
    funga_stroma::sleep(Duration::from_millis(1)).await
}

struct ZSink;
#[derive(Clone, Copy, Face)]
struct ZFace {
    zed: To<Zed>,
}
impl Plugin for ZSink {
    type Face = ZFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ZFace, SetupError> {
        let zed = s.message::<Zed>(());
        s.actor(consume_zed_slowly, zed);
        Ok(ZFace { zed })
    }
}

fn consumer_takes(m: In<Relayed>, st: &mut ConsumerState, z: To<Zed>) -> Result<(), HandlerErr> {
    z.send_or_decline(Zed(m.into_inner().0))?;
    st.taken += 1;
    Ok(())
}

async fn consumer_go(_: In<Go>, _: &mut ConsumerState, item: To<Item>) -> Result<(), CallError> {
    item.ask(Item(7)).await
}

struct Consumer {
    z: To<Zed>,
}
#[derive(Clone, Copy, Face)]
struct ConsumerFace {
    relayed: To<Relayed>,
    go: To<Go>,
    item: To<Item>,
}
impl Plugin for Consumer {
    type Face = ConsumerFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ConsumerFace, SetupError> {
        let relayed = s.message::<Relayed>(());
        let relay = s.add(Relay { out: relayed }, "relay")?;
        let st = s.state_with((), ConsumerState::default());
        let go = s.message::<Go>(());
        s.group(st)
            .on_with(relayed, consumer_takes, self.z)
            .declines_on(&self.z)
            .on_with(go, consumer_go, relay.item);
        Ok(ConsumerFace {
            relayed,
            go,
            item: relay.item,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Start@1", key = (), reply = ())]
struct Start;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Starts@1", key = ())]
struct Starts(u64);

async fn on_start(_: In<Start>, _: &mut Starts, go: To<Go>) -> Result<(), CallError> {
    go.ask(Go).await
}

struct Starter {
    go: To<Go>,
}
impl Plugin for Starter {
    type Face = To<Start>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Start>, SetupError> {
        let st = s.state_with((), Starts::default());
        let start = s.message::<Start>(());
        s.group(st).on_with(start, on_start, self.go);
        Ok(start)
    }
}

#[test]
fn a_decline_asked_for_by_the_targets_own_consumer_is_refused_not_deadlocked() {
    let rt = Runtime::stepped(29);
    let (_, z) = rt.add(ZSink, "z").expect("z");
    let (_, c) = rt.add(Consumer { z: z.zed }, "consumer").expect("consumer");
    // Fill z (65), park the consumer's `Relayed` member, and fill its queue (64).
    let fill = Flood {
        to: c.relayed,
        msg: Relayed(0),
        n: 65 + 64 + 10,
        sent: Arc::new(AtomicU64::new(0)),
    };
    let filled = fill.sent.clone();
    let _ = rt.add(fill, "fill").expect("fill");
    settle(&rt);
    assert_eq!(filled.load(Ordering::SeqCst), 129);
    // The consumer asks the relay, whose delivery to the consumer's full queue cannot wait.
    let (_, starter) = rt.add(Starter { go: c.go }, "starter").expect("starter");
    let (a, answer) = asker(starter, Start);
    let _ = rt.add(a, "go").expect("go");
    settle(&rt);
    assert_eq!(
        *answer.lock(),
        Some(Err(CallError::Full)),
        "the consumer's ask must be answered, not deadlock"
    );
    assert!(
        rt.decline_refusals()
            .iter()
            .any(|r| r.contains("asked by the consumer")),
        "{:?}",
        rt.decline_refusals()
    );
    rt.advance_by(Duration::from_millis(1_000), 50_000_000);
    assert_eq!(rt.parked_inputs(), 0);
    let _ = c.item;
}

// Crash on re-offer

static OFFERS_OF_65: AtomicU32 = AtomicU32::new(0);

fn on_item_crashing(m: In<Item>, st: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    let n = m.into_inner().0;
    if n == 65 && OFFERS_OF_65.fetch_add(1, Ordering::SeqCst) == 1 {
        panic!("deliberate crash on re-offer");
    }
    out.send_or_decline(Relayed(n))?;
    st.relayed += 1;
    Ok(())
}

struct CrashingRelay {
    out: To<Relayed>,
}
impl Plugin for CrashingRelay {
    type Face = RelayFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let st = s.state_with((), RelayState::default());
        let item = s.message::<Item>(());
        let note = s.message::<Note>(());
        s.group(st)
            .on_with(item, on_item_crashing, self.out)
            .declines_on(&self.out)
            .on(note, on_note);
        Ok(RelayFace {
            item,
            note,
            state: st.read_only(),
        })
    }
}

#[test]
fn a_handler_that_crashes_on_re_offer_is_answered_crashed_once() {
    OFFERS_OF_65.store(0, Ordering::SeqCst);
    let rt = Runtime::stepped(31);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt.add(CrashingRelay { out: sink.relayed }, "relay").expect("relay");
    let _ = rt
        .add(
            Producer {
                item: relay.item,
                from: 0,
                to: 65,
            },
            "producer",
        )
        .expect("producer");
    settle(&rt);
    // Item 0 is in the sink's hand, 1..=64 fill its queue: 65 is declined.
    let (a, answer) = asker(relay.item, Item(65));
    let _ = rt.add(a, "asker").expect("asker");
    settle(&rt);
    let _ = rt
        .add(
            Producer {
                item: relay.item,
                from: 66,
                to: 70,
            },
            "after",
        )
        .expect("after");
    settle(&rt);
    assert_eq!(
        OFFERS_OF_65.load(Ordering::SeqCst),
        1,
        "item 65 was offered once and declined"
    );
    assert_eq!(rt.parked_inputs(), 1);

    rt.advance_by(Duration::from_millis(500), 50_000_000);
    let got = answer.lock().clone();
    assert!(matches!(got, Some(Err(CallError::Crashed(_)))), "{got:?}");
    assert_eq!(OFFERS_OF_65.load(Ordering::SeqCst), 2, "a crashed input was run again");
    let expect: Vec<u64> = (0..65).chain(66..70).collect();
    assert_eq!(
        seen_of(sink.seen),
        expect,
        "the inputs behind the crashed one were lost or reordered"
    );
    assert_eq!(rt.parked_inputs(), 0);
}

// Parked inputs first

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Triple@1", key = (), reply = ())]
struct Triple(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Late@1", key = (), reply = ())]
struct Late(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/FeedTriples@1", key = (), reply = ())]
struct FeedTriples(u64, u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/FeedLate@1", key = (), reply = ())]
struct FeedLate(u64);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Feeds@1", key = ())]
struct Feeds(u64);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Kicks@1", key = ())]
struct Kicks(u64);

fn on_triple(m: In<Triple>, _: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    let t = m.into_inner().0;
    for i in 0..3 {
        out.send_or_decline(Relayed(t * 3 + i))?;
    }
    Ok(())
}
fn on_late(m: In<Late>, _: &mut RelayState, out: To<Relayed>) -> Result<(), HandlerErr> {
    out.send_or_decline(Relayed(m.into_inner().0))
}
fn on_feed_triples(m: In<FeedTriples>, _: &mut Feeds, to: To<Triple>) -> Result<(), CallError> {
    let FeedTriples(from, until) = m.into_inner();
    for t in from..until {
        to.send(Triple(t))?;
    }
    Ok(())
}
fn on_feed_late(m: In<FeedLate>, _: &mut Kicks, to: To<Late>) -> Result<(), CallError> {
    to.send(Late(m.into_inner().0))
}

struct TripleRelay {
    out: To<Relayed>,
}
#[derive(Clone, Copy, Face)]
struct TripleFace {
    feed_triples: To<FeedTriples>,
    feed_late: To<FeedLate>,
}
impl Plugin for TripleRelay {
    type Face = TripleFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<TripleFace, SetupError> {
        let out = self.out;
        let st = s.state_with((), RelayState::default());
        let triple = s.message::<Triple>(());
        let late = s.message::<Late>(());
        s.group(st)
            .on_with(triple, on_triple, out)
            .declines_on(&out)
            .on_with(late, on_late, out)
            .declines_on(&out);
        let feeds = s.state_with((), Feeds::default());
        let feed_triples = s.message::<FeedTriples>(());
        s.group(feeds).on_with(feed_triples, on_feed_triples, triple);
        let kicks = s.state_with((), Kicks::default());
        let feed_late = s.message::<FeedLate>(());
        s.group(kicks).on_with(feed_late, on_feed_late, late);
        Ok(TripleFace {
            feed_triples,
            feed_late,
        })
    }
}

#[test]
fn a_later_delivery_to_a_target_does_not_slip_past_a_parked_input_short_of_room() {
    let rt = Runtime::stepped(37);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, relay) = rt.add(TripleRelay { out: sink.relayed }, "relay").expect("relay");
    // The sink holds 65 (one in hand, 64 queued): triples 0..21 take 63, so triple 21 finds two
    // places, needs three, and is declined with two places still free.
    for (k, from) in [0u64, 16].into_iter().enumerate() {
        let (a, answer) = asker(relay.feed_triples, FeedTriples(from, (from + 16).min(22)));
        let _ = rt.add(a, format!("triples-{k}")).expect("triples");
        settle(&rt);
        assert_eq!(*answer.lock(), Some(Ok(())));
    }
    assert_eq!(rt.parked_inputs(), 1, "{:?}", rt.decline_counts());
    // A later one-place delivery from another sender must not overtake the parked triple.
    let (a, answer) = asker(relay.feed_late, FeedLate(1_000));
    let _ = rt.add(a, "late").expect("late");
    settle(&rt);
    assert_eq!(*answer.lock(), Some(Ok(())));
    rt.advance_by(Duration::from_millis(500), 50_000_000);
    let seen = seen_of(sink.seen);
    let mut expect: Vec<u64> = (0..66).collect();
    expect.push(1_000);
    assert_eq!(
        seen, expect,
        "a later delivery slipped into the room a parked input was waiting for"
    );
}

// Drain mid-handler and imported erased mailboxes

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/SlowBump@1", key = (), reply = u64)]
struct SlowBump;

async fn slow_bump(_: In<SlowBump>) -> Result<Reply<u64>, CallError> {
    funga_stroma::sleep(Duration::from_millis(10)).await?;
    Ok(Reply(1))
}

async fn on_item_after_slow_ask(
    m: In<Item>,
    st: &mut RelayState,
    out: To<Relayed>,
    bump: To<SlowBump>,
) -> Result<(), HandlerErr> {
    let n = m.into_inner().0;
    bump.ask(SlowBump).await?;
    out.send_or_decline(Relayed(n))?;
    st.relayed += 1;
    st.log.push(format!("i{n}"));
    Ok(())
}

struct ItemSlots;
impl Plugin for ItemSlots {
    type Face = To<Item>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<Item>, SetupError> {
        Ok(s.message::<Item>(()))
    }
}

struct SlowAskRelay {
    item: Option<To<Item>>,
    out: To<Relayed>,
}
impl Plugin for SlowAskRelay {
    type Face = (To<Item>, Read<RelayState>);
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let bump = s.message::<SlowBump>(());
        s.actor(slow_bump, bump);
        let item = match self.item {
            Some(item) => item,
            None => s.import_message_from::<Item>("ghost", ()),
        };
        let st = s.state_with((), RelayState::default());
        s.group(st)
            .on_with(item, on_item_after_slow_ask, (self.out, bump))
            .declines_on(&self.out);
        Ok((item, st.read_only()))
    }
}

/// When the slot is removed while a declining handler runs on a copy of its input, the drain answers
/// `Gone` and the handler commits nothing when it finishes.
#[test]
fn a_drain_while_the_handler_runs_answers_gone_and_nothing_is_committed() {
    let rt = Runtime::stepped(43);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (slots_h, item) = rt.add(ItemSlots, "slots").expect("slots");
    let (_, (_, state)) = rt
        .add(
            SlowAskRelay {
                item: Some(item),
                out: sink.relayed,
            },
            "relay",
        )
        .expect("relay");
    let (a, answer) = asker(item, Item(7));
    let _ = rt.add(a, "asker").expect("asker");
    settle(&rt);
    assert_eq!(*answer.lock(), None, "the handler is waiting on its slow ask");
    rt.remove(slots_h);
    settle(&rt);
    let got = answer.lock().clone();
    assert!(
        matches!(got, Some(Err(CallError::Gone(_)))),
        "the drained asker is answered Gone: {got:?}"
    );
    rt.advance_by(Duration::from_millis(200), 50_000_000);
    assert_eq!(
        relay_of(state).relayed,
        0,
        "the handler committed although its asker was answered Gone"
    );
    assert_eq!(
        seen_of(sink.seen),
        Vec::<u64>::new(),
        "the effect of an input answered Gone was delivered"
    );
    assert_eq!(rt.parked_inputs(), 0);
}

struct ImportRelay {
    out: To<Relayed>,
}
impl Plugin for ImportRelay {
    type Face = (To<Item>, Read<RelayState>);
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let item = s.import_message_from::<Item>("ghost", ());
        let st = s.state_with((), RelayState::default());
        s.group(st).on_with(item, on_item, self.out).declines_on(&self.out);
        Ok((item, st.read_only()))
    }
}

/// An imported (erased) input declines and is re-offered in order; removing the group mid-handler
/// answers that input and leaves the next waiting for a new occupant.
#[test]
fn an_imported_input_declines_and_survives_its_group_removed_mid_handler() {
    let rt = Runtime::stepped(47);
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (relay_h, (item, state)) = rt.add(ImportRelay { out: sink.relayed }, "relay").expect("relay");
    let mut answers = Vec::new();
    for n in 0..70u64 {
        let (a, answer) = asker(item, Item(n));
        let _ = rt.add(a, format!("ask-{n}")).expect("asker");
        answers.push(answer);
    }
    settle(&rt);
    assert_eq!(
        rt.parked_inputs(),
        1,
        "the imported input was not parked: {:?}",
        rt.decline_counts()
    );
    rt.advance_by(Duration::from_millis(500), 50_000_000);
    let seen = seen_of(sink.seen);
    let handled: Vec<u64> = relay_of(state)
        .log
        .iter()
        .filter_map(|e| e.strip_prefix('i')?.parse().ok())
        .collect();
    assert_eq!(seen, handled, "an imported input was reordered across decline");
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        (0..70).collect::<Vec<_>>(),
        "an imported input was lost or doubled"
    );
    assert!(
        answers.iter().all(|a| answer_of(a) == Some(Ok(()))),
        "every asker answered Ok"
    );
    assert_eq!(relay_of(state).relayed, 70);
    rt.remove(relay_h);
    settle(&rt);

    let (slow_h, (item, _)) = rt
        .add(
            SlowAskRelay {
                item: None,
                out: sink.relayed,
            },
            "slow-relay",
        )
        .expect("slow relay");
    let (a100, first) = asker(item, Item(100));
    let _ = rt.add(a100, "ask-100").expect("asker");
    settle(&rt);
    let (a101, second) = asker(item, Item(101));
    let _ = rt.add(a101, "ask-101").expect("asker");
    settle(&rt);
    assert_eq!(
        (answer_of(&first), answer_of(&second)),
        (None, None),
        "100 is in its handler, 101 waits"
    );
    rt.remove(slow_h);
    settle(&rt);
    let got = answer_of(&first);
    assert!(
        matches!(got, Some(Err(CallError::Stopped | CallError::Gone(_)))),
        "the input in its handler when the group went is answered so: {got:?}"
    );
    assert_eq!(
        answer_of(&second),
        None,
        "the next input waits for a new occupant, unanswered"
    );

    let (_, (_, state2)) = rt
        .add(
            SlowAskRelay {
                item: None,
                out: sink.relayed,
            },
            "slow-relay-2",
        )
        .expect("slow relay 2");
    rt.advance_by(Duration::from_millis(500), 50_000_000);
    assert_eq!(
        answer_of(&second),
        Some(Ok(())),
        "the new occupant answers 101 with its own outcome"
    );
    let mut expect = seen;
    expect.push(101);
    assert_eq!(
        seen_of(sink.seen),
        expect,
        "100 (answered as stopped) must not be delivered; 101 is"
    );
    assert_eq!(relay_of(state2).log, vec!["i101".to_owned()]);
}

// Per-sender share above total share

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "decline_edge/Burst@1", key = (), reply = ())]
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

/// With the per-sender share set above the total share, a need between the two can never be
/// reserved and must be refused immediately rather than parked forever.
#[test]
fn a_need_over_the_total_share_is_refused_when_the_sender_share_is_larger() {
    let rt = Runtime::builder()
        .stepped(53)
        .staged_tell_sender_share_pct(50)
        .staged_tell_total_share_pct(25)
        .build();
    let (_, sink) = rt.add(SlowSink { delay_ms: 1 }, "sink").expect("sink");
    let (_, burst) = rt.add(Burster { out: sink.relayed }, "burster").expect("burster");
    // Sender share 32 places, total 16: a burst of 20 holds 16, then can never get a 17th.
    let (a, answer) = asker(burst, Burst(20));
    let _ = rt.add(a, "a20").expect("a20");
    settle(&rt);
    assert_eq!(
        *answer.lock(),
        Some(Err(CallError::Full)),
        "a need no configuration can meet must be refused at once"
    );
    assert_eq!(rt.parked_inputs(), 0, "parked for room that can never come");
    assert!(
        rt.decline_refusals().iter().any(|r| r.contains("share")),
        "{:?}",
        rt.decline_refusals()
    );
}

// Non-message handlers cannot decline

#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Event)]
#[event(name = "decline_edge/Tick@1", key = ())]
struct Tick(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "decline_edge/Row@1", key = u64)]
struct Row(u64);

fn batch_h(_: funga_stroma::Batch<Item>, _: &mut RelayState) {}
fn event_h(_: In<Tick>, _: &mut RelayState) {}
fn state_h(_: funga_stroma::Watch<Seen>, _: &mut RelayState) {}
fn window_h(_: funga_stroma::Window<Row>, _: &mut RelayState) {}
fn pattern_h(_: funga_stroma::GrantedInstances<Seen>, _: &mut RelayState) {}

#[test]
fn declines_on_after_a_batch_event_state_window_or_pattern_handler_is_a_setup_error() {
    #[derive(Clone, Copy, Debug)]
    enum Which {
        Batch,
        Event,
        State,
        Window,
        Pattern,
    }
    struct Bad(Which);
    impl Plugin for Bad {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state_with((), RelayState::default());
            let out = s.message::<Relayed>(());
            match self.0 {
                Which::Batch => {
                    let item = s.message::<Item>(());
                    s.group(st).on(item, batch_h).declines_on(&out);
                }
                Which::Event => {
                    let tick = s.event::<Tick>(());
                    s.group(st).on(tick, event_h).declines_on(&out);
                }
                Which::State => {
                    let seen = s.state_with((), Seen::default());
                    s.group(st).on(seen.read_only(), state_h).declines_on(&out);
                }
                Which::Window => {
                    let rows = s.family_slot::<Row>(());
                    let w = s.window_tail(rows.read_only(), 4);
                    s.group(st).on(w, window_h).declines_on(&out);
                }
                Which::Pattern => {
                    let g = s.granted_instances::<Seen>("decline-*");
                    s.group(st).on(g, pattern_h).declines_on(&out);
                }
            }
            Ok(())
        }
    }
    for which in [Which::Batch, Which::Event, Which::State, Which::Window, Which::Pattern] {
        let rt = Runtime::stepped(61);
        let err = rt
            .add(Bad(which), "bad")
            .err()
            .map(|e| format!("{e:?}"))
            .unwrap_or_default();
        assert!(
            err.contains("only a message handler"),
            "{which:?}: `declines_on` must be refused naming the rule, got {err:?}"
        );
    }
}
