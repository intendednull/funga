//! Family member sends, asks, declines, hand-ons, and `target()` without placeholder leaks:
//! - A member that is still coming behaves like a full mailbox: `try_send` and handler `ask`
//!   answer `Full`, `send_or_decline` (with `.declines_on(&fam)`) declines and wakes when the
//!   member appears or fails, and tasks (`send`, `start_ask`, `ask`) wait until it appears or
//!   turns out not to come (`Gone`).
//! - A key that nobody serves or is about to serve answers `Gone` immediately with zero slots
//!   left behind. Uncommitted puts of another turn are not visible (`Gone` to others).
//! - `hand_on` holds waiting askers while coming and cleans up its transient placeholder on
//!   failed mount or handler rollback.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use funga_stroma::{
    CallError, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError,
    State, To, ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn live_slots(rt: &Runtime) -> usize {
    rt.host_system().detailed_slot_facts().len()
}

#[derive(Clone, Default)]
struct Gate {
    open: Arc<AtomicBool>,
    hit: Arc<AtomicBool>,
}

impl Gate {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
    }
    fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
        self.hit.store(false, Ordering::SeqCst);
    }
    fn wait_until_hit(&self) {
        let start = Instant::now();
        while !self.hit.load(Ordering::SeqCst) {
            assert!(start.elapsed() < Duration::from_secs(5), "child did not start");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn wait(&self) {
        self.hit.store(true, Ordering::SeqCst);
        let start = Instant::now();
        while !self.open.load(Ordering::SeqCst) {
            assert!(start.elapsed() < Duration::from_secs(15), "gate timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "fam2/Member@1", key = u64)]
struct Member(u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "fam2/Desk@1", key = u8)]
struct Desk(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fam2/Ping@1", key = u64, reply = u64)]
struct Ping(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fam2/Cmd@1", key = String, reply = Result<Option<u64>, CallError>)]
enum Cmd {
    Put(u64),
    Remove(u64),
    RemoveAndSend(u64),
    TrySend(u64, u64),
    Ask(u64, u64),
    PutAndTrySend { key: u64, seq: u64, rollback: bool },
    PutAndAsk { key: u64, seq: u64 },
    PutAndPoke { key: u64, rollback: bool },
    PutAndDecline(u64, u64),
    DeclineDeclared(u64, u64),
    DeclineUndeclared(u64, u64),
    HandOnRollback(u64, u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fam2/Hand@1", key = (), reply = u64)]
struct Hand {
    key: u64,
    seq: u64,
    put_first: bool,
    rollback: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fam2/Poke@1", key = (), reply = Result<(), CallError>)]
struct Poke(u64);

#[derive(Clone, Copy)]
struct RigFace {
    count: Read<Desk>,
    last: Read<Desk>,
    pings: ToFamily<Ping>,
    cmd: To<Cmd>,
    put_decline: To<Cmd>,
    decline_in: To<Cmd>,
    undeclared_in: To<Cmd>,
    other_in: To<Cmd>,
    hand: To<Hand>,
}

type FailKeys = Arc<Mutex<BTreeSet<u64>>>;
type Deliveries = Arc<Mutex<BTreeMap<u64, Vec<(u64, u64)>>>>;

struct RigPlugin {
    delivered: Deliveries,
    mount_gate: Option<Gate>,
    fail_keys: FailKeys,
    fail_after_declare: FailKeys,
    poke: Option<To<Poke>>,
}

impl Plugin for RigPlugin {
    type Face = RigFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<RigFace, SetupError> {
        let desk = s.private_state::<Desk>(0);
        let decline_st = s.private_state::<Desk>(1);
        let last = s.private_state::<Desk>(2);
        let rows = s.family_slot::<Member>(key.child("rows"));
        let cmd = s.message::<Cmd>("cmd");
        let put_decline = s.message::<Cmd>("put");
        let decline_in = s.message::<Cmd>("decline");
        let other_in = s.message::<Cmd>("other");
        let undeclared_in = s.message::<Cmd>("undeclared");
        let hand = s.message::<Hand>(());
        let scope = key.child("pings");
        let pings = s.to_family_in::<Ping>(&scope);
        s.group(desk)
            .on_with(cmd, on_cmd, (rows, pings, self.poke))
            .on_with(put_decline, on_put_decline, (rows, pings))
            .declines_on(&pings)
            .on_with(hand, on_hand, (rows, pings));
        s.group((decline_st, last))
            .on_with(decline_in, on_decline_cmd, pings)
            .declines_on(&pings)
            .on_with(other_in, on_decline_cmd, pings)
            .declines_on(&pings)
            .on_with(undeclared_in, on_decline_cmd, pings);
        let delivered = self.delivered;
        let mount_gate = self.mount_gate;
        let fail_keys = self.fail_keys;
        let fail_after_declare = self.fail_after_declare;
        s.for_each_serving(rows.read_only(), &[&pings], move |id, _, sub| {
            if let Some(g) = &mount_gate {
                g.wait();
            }
            if fail_keys.lock().unwrap().contains(&id) {
                return Err(SetupError::new("member", "mount failed on purpose", ""));
            }
            let slot = sub.message_in::<Ping>(&scope, id);
            if fail_after_declare.lock().unwrap().contains(&id) {
                return Err(SetupError::new("member", "mount failed after declare", ""));
            }
            let member = slot.slot_id();
            let delivered = delivered.clone();
            sub.actor(
                move |m: In<Ping>| {
                    let v = m.into_inner().0;
                    delivered.lock().unwrap().entry(id).or_default().push((member, v));
                    Reply(v)
                },
                slot,
            );
            Ok(())
        });
        Ok(RigFace {
            count: decline_st.read_only(),
            last: last.read_only(),
            pings,
            cmd,
            put_decline,
            decline_in,
            undeclared_in,
            other_in,
            hand,
        })
    }
}

async fn on_cmd(
    m: In<Cmd>,
    d: &mut Desk,
    rows: FamilySlot<Member>,
    pings: ToFamily<Ping>,
    poke: Config<Option<To<Poke>>>,
) -> Result<Reply<Result<Option<u64>, CallError>>, HandlerErr> {
    d.0 += 1;
    let res = match m.into_inner() {
        Cmd::Put(k) => rows.put(k, Member(k)).map(|()| None),
        Cmd::RemoveAndSend(k) => {
            rows.put(k, Member(k))?;
            rows.remove(k)?;
            pings.try_send(k, Ping(0)).map(|()| None)
        }
        Cmd::Remove(k) => rows.remove(k).map(|()| None),
        Cmd::TrySend(k, seq) => pings.try_send(k, Ping(seq)).map(|()| None),
        Cmd::Ask(k, seq) => pings.ask(k, Ping(seq)).await.map(Some),
        Cmd::PutAndTrySend { key, seq, rollback } => {
            rows.put(key, Member(key))?;
            let r = pings.try_send(key, Ping(seq)).map(|()| None);
            if rollback {
                return Err(HandlerErr::Text("rolled back".into()));
            }
            r
        }
        Cmd::PutAndAsk { key, seq } => {
            rows.put(key, Member(key))?;
            pings.ask(key, Ping(seq)).await.map(Some)
        }
        Cmd::PutAndPoke { key, rollback } => {
            rows.put(key, Member(key))?;
            let self_res = pings.try_send(key, Ping(key));
            assert_eq!(self_res, Err(CallError::Full));
            let other = (*poke).expect("poke").ask(Poke(key)).await?;
            assert!(
                matches!(other, Err(CallError::Gone(_))),
                "uncommitted put of this turn must look Gone to another sender, got {other:?}"
            );
            if rollback {
                return Err(HandlerErr::Text("rolled back".into()));
            }
            Ok(None)
        }
        Cmd::HandOnRollback(..) | Cmd::PutAndDecline(..) | Cmd::DeclineDeclared(..) | Cmd::DeclineUndeclared(..) => {
            unreachable!()
        }
    };
    Ok(Reply(res))
}

fn on_decline_cmd(
    m: In<Cmd>,
    d: &mut Desk,
    last: &mut Desk,
    pings: ToFamily<Ping>,
) -> Result<Reply<Result<Option<u64>, CallError>>, HandlerErr> {
    d.0 += 1;
    match m.into_inner() {
        Cmd::DeclineDeclared(k, seq) | Cmd::DeclineUndeclared(k, seq) => {
            last.0 = seq;
            pings.send_or_decline(k, Ping(seq))?;
            Ok(Reply(Ok(None)))
        }
        _ => unreachable!(),
    }
}

fn on_put_decline(
    m: In<Cmd>,
    d: &mut Desk,
    rows: FamilySlot<Member>,
    pings: ToFamily<Ping>,
) -> Result<Reply<Result<Option<u64>, CallError>>, HandlerErr> {
    d.0 += 1;
    match m.into_inner() {
        Cmd::PutAndDecline(k, seq) => {
            rows.put(k, Member(k))?;
            pings.send_or_decline(k, Ping(seq))?;
            Ok(Reply(Ok(None)))
        }
        _ => unreachable!(),
    }
}

fn on_hand(
    m: In<Hand>,
    d: &mut Desk,
    rows: FamilySlot<Member>,
    pings: ToFamily<Ping>,
) -> Result<HandedOn<u64>, HandlerErr> {
    d.0 += 1;
    let (req, asker) = m.into_parts();
    if req.put_first {
        rows.put(req.key, Member(req.key))?;
    }
    let handed = pings.hand_on(req.key, Ping(req.seq), asker)?;
    if req.seq == 0 {
        drop(handed);
        rows.remove(req.key)?;
        return Ok(HandedOn::answer(0));
    }
    if req.rollback {
        return Err(HandlerErr::Text("hand_on rollback".into()));
    }
    Ok(handed)
}

use funga_stroma::Config;

struct OtherSender {
    pings: Arc<Mutex<Option<ToFamily<Ping>>>>,
}

impl Plugin for OtherSender {
    type Face = To<Poke>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Poke>, SetupError> {
        let poke = s.message::<Poke>(());
        let pings = self.pings;
        s.actor(
            move |m: In<Poke>| {
                let k = m.into_inner().0;
                let pings = (*pings.lock().unwrap()).expect("wired");
                Reply(pings.try_send(k, Ping(999_000 + k)))
            },
            poke,
        );
        Ok(poke)
    }
}

fn make_rig(rt: &Runtime, mount_gate: Option<Gate>) -> (RigFace, Deliveries, FailKeys, FailKeys) {
    let delivered = Arc::new(Mutex::new(BTreeMap::new()));
    let fail_keys = Arc::new(Mutex::new(BTreeSet::new()));
    let fail_after_declare = Arc::new(Mutex::new(BTreeSet::new()));
    let (_h, face) = rt
        .add(
            RigPlugin {
                delivered: delivered.clone(),
                mount_gate,
                fail_keys: fail_keys.clone(),
                fail_after_declare: fail_after_declare.clone(),
                poke: None,
            },
            "rig",
        )
        .unwrap();
    (face, delivered, fail_keys, fail_after_declare)
}

#[test]
fn absent_and_removed_keys_answer_gone_and_leak_zero_slots() {
    let rt = Runtime::stepped(11);
    let (face, delivered, _, _) = make_rig(&rt, None);
    rt.run_until_settled(10_000);
    let base = live_slots(&rt);

    for k in 0..200u64 {
        assert!(matches!(face.pings.try_send(k, Ping(k)), Err(CallError::Gone(_))));
        assert!(matches!(
            rt.block_on(face.pings.try_send_dynamic(k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.pings.ask(k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.pings.ask_timeout(k, Ping(k), Duration::from_millis(50)))
                .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.pings.ask_timeout_still_do(k, Ping(k), Duration::from_millis(50)))
                .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.pings.send(k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.pings.start_ask(k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(face.pings.target(k), Err(CallError::Gone(_))));
        assert!(matches!(
            rt.block_on(face.hand.ask(Hand {
                key: k,
                seq: k,
                put_first: false,
                rollback: false,
            }))
            .unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    assert_eq!(live_slots(&rt), base, "absent keys must not leave placeholder slots");

    // Mount, use, remove, then send late: Gone and zero slots left behind.
    for k in 1..=20u64 {
        assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(k))).unwrap(), Ok(Ok(None)));
    }
    rt.run_until_settled(20_000);
    for k in 1..=20u64 {
        assert_eq!(rt.block_on(face.pings.ask(k, Ping(k))).unwrap(), Ok(k));
    }
    for k in 1..=20u64 {
        assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(k))).unwrap(), Ok(Ok(None)));
    }
    rt.run_until_settled(20_000);
    assert_eq!(live_slots(&rt), base);
    for k in 1..=20u64 {
        assert!(matches!(face.pings.try_send(k, Ping(100 + k)), Err(CallError::Gone(_))));
        assert!(matches!(
            rt.block_on(face.pings.ask(k, Ping(200 + k))).unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    assert_eq!(live_slots(&rt), base);
    assert_eq!(delivered.lock().unwrap().len(), 20);
}

#[test]
fn coming_member_answers_full_to_self_and_gone_to_other_uncommitted_turn() {
    let rt = Runtime::stepped(12);
    let wire = Arc::new(Mutex::new(None));
    let (_ho, poke) = rt.add(OtherSender { pings: wire.clone() }, "other").unwrap();
    let delivered = Arc::new(Mutex::new(BTreeMap::new()));
    let (_hr, face) = rt
        .add(
            RigPlugin {
                delivered: delivered.clone(),
                mount_gate: None,
                fail_keys: Default::default(),
                fail_after_declare: Default::default(),
                poke: Some(poke),
            },
            "rig",
        )
        .unwrap();
    *wire.lock().unwrap() = Some(face.pings);
    rt.run_until_settled(10_000);
    let base = live_slots(&rt);

    // Same-turn put + try_send => Full; other sender while uncommitted => Gone.
    assert_eq!(
        rt.block_on(face.cmd.ask(Cmd::PutAndPoke {
            key: 7,
            rollback: false,
        }))
        .unwrap(),
        Ok(Ok(None))
    );
    rt.run_until_settled(10_000);
    // Nothing was accepted while coming, so nothing was lost; now live, send succeeds.
    assert!(delivered.lock().unwrap().is_empty());
    assert_eq!(face.pings.try_send(7, Ping(70)), Ok(()));
    rt.run_until_settled(10_000);
    assert_eq!(
        delivered.lock().unwrap().get(&7).cloned(),
        Some(vec![(face.pings.target(7).unwrap().slot_id(), 70)])
    );

    // Same-turn put + handler ask => Full.
    assert_eq!(
        rt.block_on(face.cmd.ask(Cmd::PutAndAsk { key: 8, seq: 80 })).unwrap(),
        Ok(Err(CallError::Full))
    );
    rt.run_until_settled(10_000);

    // Rolled-back open turn leaves zero slots and key stays Gone.
    assert!(matches!(
        rt.block_on(face.cmd.ask(Cmd::PutAndPoke { key: 9, rollback: true }))
            .unwrap(),
        Err(CallError::Failed(_))
    ));
    rt.run_until_settled(10_000);
    assert!(matches!(face.pings.try_send(9, Ping(9)), Err(CallError::Gone(_))));

    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(7))).unwrap(), Ok(Ok(None)));
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(8))).unwrap(), Ok(Ok(None)));
    rt.run_until_settled(10_000);
    assert_eq!(live_slots(&rt), base);
}

#[test]
fn removing_a_row_wakes_an_ask_even_while_the_child_is_still_building() {
    let rt = Runtime::builder().native_workers(4).build();
    let gate = Gate::default();
    let (face, delivered, _, _) = make_rig(&rt, Some(gate.clone()));
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(1))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();
    struct Wake(std::sync::mpsc::Sender<()>);
    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let waker = std::task::Waker::from(Arc::new(Wake(tx)));
    let mut waiting = Box::pin(face.pings.ask(1, Ping(12)));
    assert!(
        waiting
            .as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(1))).unwrap(), Ok(Ok(None)));
    let woke = rx.recv_timeout(Duration::from_secs(2));
    // If another row appears before the task next runs, the old ask is still over.
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(1))).unwrap(), Ok(Ok(None)));
    let result = waiting.as_mut().poll(&mut std::task::Context::from_waker(&waker));
    gate.open();
    woke.expect("row removal must wake a waiting task");
    assert!(
        matches!(result, std::task::Poll::Ready(Err(CallError::Gone(_)))),
        "{result:?}"
    );
    assert!(delivered.lock().unwrap().is_empty());
}

#[test]
fn while_mounting_try_send_and_handler_ask_return_full_and_tasks_wait() {
    let rt = Runtime::builder().native_workers(4).build();
    let gate = Gate::default();
    let (face, delivered, fail_keys, _) = make_rig(&rt, Some(gate.clone()));
    let base = live_slots(&rt);

    // Commit row 1 while mount is held at gate.
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(1))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();

    // While mounting: try_send, handler try_send, handler ask, target() outside setup all return Full!
    assert_eq!(face.pings.try_send(1, Ping(1)), Err(CallError::Full));
    assert_eq!(
        rt.block_on(face.cmd.ask(Cmd::TrySend(1, 2))).unwrap(),
        Ok(Err(CallError::Full))
    );
    assert_eq!(
        rt.block_on(face.cmd.ask(Cmd::Ask(1, 3))).unwrap(),
        Ok(Err(CallError::Full))
    );
    assert!(matches!(face.pings.target(1), Err(CallError::Full)));

    // Timed task ask expires with Deadline while mount is blocked, leaking zero slots.
    assert_eq!(
        rt.block_on(face.pings.ask_timeout(1, Ping(4), Duration::from_millis(20)))
            .unwrap(),
        Err(CallError::Deadline)
    );

    // Task send, start_ask, and ask wait while mounting, then succeed as soon as the gate opens.
    let pings = face.pings;
    let g = gate.clone();
    let (res_send, res_start_ask, res_ask) = rt
        .block_on(async move {
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(25));
                g.open();
            });
            let f1 = pings.send(1, Ping(10));
            let f2 = pings.start_ask(1, Ping(20));
            let f3 = pings.ask(1, Ping(30));
            let r1 = f1.await;
            let r2 = match f2.await {
                Ok(ans) => ans.await,
                Err(e) => Err(e),
            };
            let r3 = f3.await;
            (r1, r2, r3)
        })
        .unwrap();
    assert_eq!(res_send, Ok(()));
    assert_eq!(res_start_ask, Ok(20));
    assert_eq!(res_ask, Ok(30));
    let start = Instant::now();
    while delivered.lock().unwrap().get(&1).map_or(0, Vec::len) < 3 {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }

    // Failing mount wakes waiting task ask with Gone and leaks nothing.
    gate.close();
    fail_keys.lock().unwrap().insert(2);
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(2))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();
    let g2 = gate.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        g2.open();
    });
    assert!(matches!(
        rt.block_on(face.pings.ask(2, Ping(99))).unwrap(),
        Err(CallError::Gone(_))
    ));
    assert!(matches!(
        rt.block_on(face.pings.start_ask(2, Ping(99))).unwrap(),
        Err(CallError::Gone(_))
    ));

    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(1))).unwrap(), Ok(Ok(None)));
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(2))).unwrap(), Ok(Ok(None)));
    let start = Instant::now();
    while live_slots(&rt) != base {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "slots {} != base {base}",
            live_slots(&rt)
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_decline_before_mount_does_not_park_another_senders_live_key() {
    struct Sender(To<Cmd>);
    impl Plugin for Sender {
        type Face = To<Poke>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let poke = s.message::<Poke>(());
            s.actor(
                move |_: In<Poke>| async move {
                    Reply(
                        self.0
                            .ask(Cmd::DeclineDeclared(2, 12))
                            .await
                            .and_then(|r| r.map(|_| ())),
                    )
                },
                poke,
            );
            Ok(poke)
        }
    }
    let rt = Runtime::builder().native_workers(4).build();
    let gate = Gate::default();
    gate.open();
    let (face, ..) = make_rig(&rt, Some(gate.clone()));
    let (_, poke) = rt.add(Sender(face.other_in), ()).unwrap();
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(2))).unwrap(), Ok(Ok(None)));
    rt.block_on(face.pings.wait_for_member(2)).unwrap().unwrap();
    gate.close();
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(1))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();
    let waiting = face.decline_in.ask(Cmd::DeclineDeclared(1, 11));
    let start = Instant::now();
    while rt.parked_inputs() == 0 {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    let answer = rt.block_on(poke.ask_timeout(Poke(2), Duration::from_secs(1))).unwrap();
    let counts = rt.decline_counts();
    gate.open();
    assert_eq!(answer, Ok(Ok(())), "reoffers: {}", counts.reoffered);
    assert_eq!(rt.block_on(waiting).unwrap(), Ok(Ok(None)));
}

#[test]
fn send_or_decline_on_coming_family_member_parks_and_wakes() {
    let rt = Runtime::builder().native_workers(4).build();
    let gate = Gate::default();
    let (face, delivered, fail_keys, _) = make_rig(&rt, Some(gate.clone()));
    let base = live_slots(&rt);

    // 1. Committed row, gated mount: declared `.declines_on(&pings)` parks and wakes on mount.
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(1))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();
    // Undeclared handler gets Full immediately (not parked).
    assert_eq!(
        rt.block_on(face.undeclared_in.ask(Cmd::DeclineUndeclared(1, 5)))
            .unwrap(),
        Err(CallError::Full)
    );
    assert_eq!(rt.parked_inputs(), 0);

    // Declared handler declines and parks until gate opens.
    let g1 = gate.clone();
    let rt_in = rt.for_inside();
    std::thread::spawn(move || {
        let start = Instant::now();
        while rt_in.parked_inputs() == 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
        g1.open();
    });
    assert_eq!(
        rt.block_on(face.decline_in.ask(Cmd::DeclineDeclared(1, 42))).unwrap(),
        Ok(Ok(None))
    );
    let start = Instant::now();
    while delivered.lock().unwrap().get(&1).cloned() != Some(vec![(face.pings.target(1).unwrap().slot_id(), 42)]) {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(rt.parked_inputs(), 0);

    assert_eq!(face.count.get().unwrap(), Some(Desk(1)));
    assert_eq!(face.last.get().unwrap(), Some(Desk(42)));

    // 2. Failing mount wakes the parked handler and answers Gone.
    gate.close();
    fail_keys.lock().unwrap().insert(2);
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(2))).unwrap(), Ok(Ok(None)));
    gate.wait_until_hit();
    let g2 = gate.clone();
    let rt_in2 = rt.for_inside();
    std::thread::spawn(move || {
        let start = Instant::now();
        while rt_in2.parked_inputs() == 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
        g2.open();
    });
    assert!(matches!(
        rt.block_on(face.decline_in.ask(Cmd::DeclineDeclared(2, 43))).unwrap(),
        Err(CallError::Gone(_))
    ));
    assert_eq!(rt.parked_inputs(), 0);

    assert_eq!(face.count.get().unwrap(), Some(Desk(1)));
    assert_eq!(face.last.get().unwrap(), Some(Desk(42)));

    // 3. Same-turn put + send_or_decline refuses decline with Full (never spins).
    assert_eq!(
        rt.block_on(face.put_decline.ask(Cmd::PutAndDecline(3, 44))).unwrap(),
        Err(CallError::Full)
    );
    assert_eq!(rt.parked_inputs(), 0);

    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(1))).unwrap(), Ok(Ok(None)));
    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(2))).unwrap(), Ok(Ok(None)));
    let start = Instant::now();
    while live_slots(&rt) != base {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn removing_a_staged_put_does_not_announce_a_member() {
    let rt = Runtime::stepped(18);
    let (face, ..) = make_rig(&rt, None);
    assert!(matches!(
        rt.block_on(face.cmd.ask(Cmd::RemoveAndSend(1))).unwrap(),
        Ok(Err(CallError::Gone(_)))
    ));
}

#[test]
fn dropping_a_handoff_and_committing_a_remove_leaves_no_mailbox() {
    let rt = Runtime::stepped(19);
    let (face, ..) = make_rig(&rt, None);
    rt.run_until_settled(10_000);
    let base = live_slots(&rt);
    for key in 1..=10 {
        let request = Hand {
            key,
            seq: 0,
            put_first: true,
            rollback: false,
        };
        assert_eq!(rt.block_on(face.hand.ask(request)).unwrap(), Ok(0));
    }
    rt.run_until_settled(10_000);
    assert_eq!(live_slots(&rt), base);
}

#[test]
fn hand_on_rollback_and_failed_mount_leak_zero_placeholders() {
    let rt = Runtime::stepped(15);
    let (face, _, fail_keys, fail_after_declare) = make_rig(&rt, None);
    rt.run_until_settled(10_000);
    let base = live_slots(&rt);

    // 1. AddAndHandOn that rolls back: transient placeholder must be cleaned up immediately.
    for k in 1..=20u64 {
        assert!(matches!(
            rt.block_on(face.hand.ask(Hand {
                key: k,
                seq: k,
                put_first: true,
                rollback: true,
            }))
            .unwrap(),
            Err(CallError::Failed(_))
        ));
    }
    rt.run_until_settled(10_000);
    assert_eq!(live_slots(&rt), base, "hand_on rollback leaked placeholder slots");

    // 2. AddAndHandOn whose mount fails before declare AND after declare: Gone, zero slots left.
    for k in 21..=30u64 {
        fail_keys.lock().unwrap().insert(k);
        assert!(matches!(
            rt.block_on(face.hand.ask(Hand {
                key: k,
                seq: k,
                put_first: true,
                rollback: false,
            }))
            .unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    for k in 31..=40u64 {
        fail_after_declare.lock().unwrap().insert(k);
        assert!(matches!(
            rt.block_on(face.hand.ask(Hand {
                key: k,
                seq: k,
                put_first: true,
                rollback: false,
            }))
            .unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    for k in 21..=40u64 {
        assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(k))).unwrap(), Ok(Ok(None)));
    }
    rt.run_until_settled(20_000);
    assert_eq!(live_slots(&rt), base, "failed mount after hand_on leaked slots");
}

#[test]
fn unstarted_plugin_family_is_gone_and_setup_target_cleans_up() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "fam2/Late@1", key = u64, reply = u64)]
    struct Late(u64);

    struct Early;
    impl Plugin for Early {
        type Face = (ToFamily<Late>, To<Late>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let fam = s.to_family::<Late>();
            let to = fam
                .target(1)
                .map_err(|e| SetupError::new("early", format!("{e:?}"), ""))?;
            Ok((fam, to))
        }
    }

    let rt = Runtime::stepped(16);
    let base = live_slots(&rt);
    let (h, (fam, _to)) = rt.add(Early, "early").unwrap();
    rt.run_until_settled(10_000);
    // Unstarted family key 2 -> Gone at once, no placeholder.
    assert!(matches!(fam.try_send(2, Late(2)), Err(CallError::Gone(_))));
    assert!(matches!(fam.target(2), Err(CallError::Gone(_))));
    // Removing `Early` cleans up the setup-time `target(1)` slot.
    rt.remove(h);
    rt.run_until_settled(10_000);
    assert_eq!(live_slots(&rt), base);
}

#[test]
fn randomized_walk_over_puts_removes_rollbacks_and_all_family_ops() {
    for seed in [1u64, 7, 42, 99] {
        let rt = Runtime::stepped(seed);
        let (face, delivered, _, _) = make_rig(&rt, None);
        rt.run_until_settled(10_000);
        let base = live_slots(&rt);

        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let mut present: BTreeSet<u64> = BTreeSet::new();
        // A removed row can still have a serving child until the mounter runs.
        // Record the receiving slot, so a replacement can never satisfy an old send.
        let mut accepted = Vec::new();
        let member = |k| face.pings.target(k).ok().map(To::slot_id);
        let mut seq = 1u64;

        for _ in 0..160 {
            let k = (next() % 12) + 1;
            let op = next() % 10;
            seq += 1;
            match op {
                0 | 1 => {
                    assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(k))).unwrap(), Ok(Ok(None)));
                    present.insert(k);
                }
                2 => {
                    let _ = rt.block_on(face.cmd.ask(Cmd::Remove(k))).unwrap();
                    present.remove(&k);
                }
                3 => {
                    let r = face.pings.try_send(k, Ping(seq));
                    match r {
                        Ok(()) => accepted.push((k, member(k).unwrap(), seq)),
                        Err(CallError::Full) => {
                            assert!(present.contains(&k), "seed {seed}: Full for absent key {k}");
                        }
                        Err(CallError::Gone(_)) => {
                            assert!(!present.contains(&k), "seed {seed}: Gone for present key {k}");
                        }
                        other => panic!("seed {seed}: unexpected try_send {other:?}"),
                    }
                }
                4 => {
                    let r = rt.block_on(face.cmd.ask(Cmd::Ask(k, seq))).unwrap().unwrap();
                    match r {
                        Ok(Some(v)) => assert_eq!(v, seq),
                        Err(CallError::Full) => assert!(present.contains(&k)),
                        Err(CallError::Gone(_)) => assert!(!present.contains(&k)),
                        other => panic!("seed {seed}: unexpected handler ask {other:?}"),
                    }
                }
                5 => {
                    // Task ask waits while coming, Gone if absent.
                    let r = rt.block_on(face.pings.ask(k, Ping(seq))).unwrap();
                    if present.contains(&k) {
                        assert_eq!(r, Ok(seq), "seed {seed}: task ask on present key {k}");
                    } else {
                        assert!(matches!(r, Err(CallError::Gone(_))), "seed {seed}: {r:?}");
                    }
                }
                6 => {
                    let rollback = next() % 2 == 0;
                    let r = rt
                        .block_on(face.cmd.ask(Cmd::PutAndTrySend { key: k, seq, rollback }))
                        .unwrap();
                    if rollback {
                        assert!(matches!(r, Err(CallError::Failed(_))));
                    } else {
                        present.insert(k);
                        match r {
                            Ok(Ok(None)) => accepted.push((k, member(k).unwrap(), seq)),
                            Ok(Err(CallError::Full)) => {}
                            other => panic!("seed {seed}: unexpected PutAndTrySend {other:?}"),
                        }
                    }
                }
                7 => {
                    let put_first = next() % 2 == 0;
                    let rollback = next() % 3 == 0;
                    let r = rt
                        .block_on(face.hand.ask(Hand {
                            key: k,
                            seq,
                            put_first,
                            rollback,
                        }))
                        .unwrap();
                    if rollback {
                        if !put_first && !present.contains(&k) {
                            assert!(matches!(r, Err(CallError::Gone(_))));
                        } else {
                            assert!(matches!(r, Err(CallError::Failed(_))));
                        }
                    } else if put_first || present.contains(&k) {
                        if put_first {
                            present.insert(k);
                        }
                        assert_eq!(r, Ok(seq));
                    } else {
                        assert!(matches!(r, Err(CallError::Gone(_))));
                    }
                }
                8 => {
                    let r = rt.block_on(face.pings.send(k, Ping(seq))).unwrap();
                    if present.contains(&k) {
                        assert_eq!(r, Ok(()));
                        accepted.push((k, member(k).unwrap(), seq));
                    } else {
                        assert!(matches!(r, Err(CallError::Gone(_))));
                    }
                }
                _ => {
                    rt.run_until_settled(5_000);
                }
            }
        }

        rt.run_until_settled(50_000);
        let got = delivered.lock().unwrap().clone();
        for (k, slot, seq) in accepted {
            let receivers: Vec<_> = got
                .get(&k)
                .into_iter()
                .flatten()
                .filter_map(|&(receiver, n)| (n == seq).then_some(receiver))
                .collect();
            if member(k) == Some(slot) || !receivers.is_empty() {
                assert_eq!(receivers, [slot], "seed {seed}, send {seq} to key {k}");
            }
        }
        for k in present {
            assert_eq!(rt.block_on(face.cmd.ask(Cmd::Remove(k))).unwrap(), Ok(Ok(None)));
        }
        rt.run_until_settled(50_000);
        assert_eq!(live_slots(&rt), base, "seed {seed}: leaked slots after walk");
    }
}

#[test]
#[ignore]
fn bench_live_family_send_and_ask() {
    let rt = Runtime::stepped(77);
    let (face, _, _, _) = make_rig(&rt, None);
    for k in 1..=8u64 {
        assert_eq!(rt.block_on(face.cmd.ask(Cmd::Put(k))).unwrap(), Ok(Ok(None)));
    }
    rt.run_until_settled(20_000);

    const N: u64 = 20_000;
    for i in 0..1_000 {
        let _ = rt.block_on(face.pings.ask((i % 8) + 1, Ping(i))).unwrap().unwrap();
    }
    let t0 = Instant::now();
    for i in 0..N {
        let r = rt.block_on(face.pings.ask((i % 8) + 1, Ping(i))).unwrap().unwrap();
        assert_eq!(r, i);
    }
    let ask_us = t0.elapsed().as_secs_f64() * 1e6 / N as f64;

    let t1 = Instant::now();
    for i in 0..N {
        let k = (i % 8) + 1;
        face.pings.try_send(k, Ping(i)).unwrap();
        if i % 32 == 31 {
            rt.run_until_settled(10_000);
        }
    }
    rt.run_until_settled(10_000);
    let send_us = t1.elapsed().as_secs_f64() * 1e6 / N as f64;
    eprintln!("ToFamily::ask = {ask_us:.3} us/op, ToFamily::try_send = {send_us:.3} us/op");
}
