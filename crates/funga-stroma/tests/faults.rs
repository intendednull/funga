#![cfg(feature = "faults")]

use funga_stroma::{
    CallError, Config, HandlerErr, In, Key, Message, Plugin, Post, Read, Runtime, Setup, SetupError, State, To,
    faults::{Fault, Issue, Plan, sweep},
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

const LINE: &str = "fault/Line@1";
const RUN: &str = "fault/Run@1";
const PAUSE: Duration = Duration::from_millis(20);
fn seeds() -> std::ops::Range<u64> {
    0..std::env::var("STROMA_SEEDS").map_or(8, |n| n.parse().unwrap())
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name="fault/Line@1", key=(), reply=())]
struct Line(u64);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name="fault/Run@1", key=(), reply=())]
struct Run(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name="fault/Log@1", key=u64)]
struct Log(Vec<u64>);

struct Sink;
type Output = (To<Line>, Read<Log>);
impl Plugin for Sink {
    type Face = Output;
    fn build(self, _: Key, s: &mut Setup) -> Result<Output, SetupError> {
        let log = s.state_with(0, Log::default());
        let line = s.message::<Line>(());
        s.group(log).on(line, |m: In<Line>, l: &mut Log| l.0.push(m.0));
        Ok((line, log.read_only()))
    }
}
fn seen(log: Read<Log>) -> Vec<u64> {
    log.get().unwrap().unwrap().0
}
fn pass(rt: &Runtime) {
    rt.advance_by(PAUSE * 3, 10000);
}
fn settle(rt: &Runtime) {
    rt.run_until_settled(10000);
}

#[derive(Clone, Copy)]
enum How {
    Forward,
    Decline,
    Post,
    Direct,
    Ignore,
    SelfSend,
    Timer,
}
struct Source(To<Line>, How);
type Input = (To<Run>, Read<Log>);
impl Plugin for Source {
    type Face = Input;
    fn build(self, _: Key, s: &mut Setup) -> Result<Input, SetupError> {
        let log = s.state_with(1, Log::default());
        let run = s.message::<Run>(());
        let to = self.0;
        match self.1 {
            How::Forward => {
                s.forward(&run, &to, |m: Run| Some(Line(m.0)));
            }
            How::Post => {
                let q = s.post(&to, 16)?;
                s.group(log).on_with(
                    run,
                    |m: In<Run>, l: &mut Log, q: Config<Post<Line>>| -> Result<(), CallError> {
                        q.send(Line(m.0))?;
                        l.0.push(m.0);
                        Ok(())
                    },
                    q,
                );
            }
            How::SelfSend | How::Timer => {
                s.group(log).on_with(
                    run,
                    |m: In<Run>, l: &mut Log, again: To<Run>| -> Result<(), CallError> {
                        if m.0 == 1 {
                            again.try_send(Run(2))?;
                        }
                        l.0.push(m.0);
                        Ok(())
                    },
                    run,
                );
                if matches!(self.1, How::Timer) {
                    s.after(Duration::from_millis(1), run, Run(2))?;
                }
            }
            how => {
                let group = s.group(log).on_with(
                    run,
                    move |m: In<Run>, l: &mut Log, out: To<Line>| -> Result<(), HandlerErr> {
                        l.0.push(m.0);
                        match how {
                            How::Decline => out.send_or_decline(Line(m.0))?,
                            How::Ignore => {
                                let _ = out.try_send(Line(m.0));
                            }
                            _ => out.try_send(Line(m.0))?,
                        }
                        Ok(())
                    },
                    to,
                );
                if matches!(how, How::Decline) {
                    group.declines_on(&to);
                }
            }
        }
        Ok((run, log.read_only()))
    }
}

#[test]
fn fault_sweep_full_and_delayed_hops_keep_their_order() {
    for how in [How::Forward, How::Decline, How::Post] {
        sweep(seeds(), [Plan::default().one_in(LINE, Fault::Full, 1, 2)], |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            let (_, input) = rt.add(Source(out.0, how), ()).unwrap();
            for n in 0..4 {
                input.0.try_send(Run(n)).unwrap();
            }
            settle(rt);
            if matches!(how, How::Post) {
                assert!(seen(out.1).is_empty());
            } else {
                assert_eq!(rt.decline_counts().declined, 2);
            }
            pass(rt);
            assert_eq!(seen(out.1), [0, 1, 2, 3]);
            assert_eq!(rt.fault_report().hits.len(), 2);
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn fault_sweep_immediate_and_waiting_sends() {
    sweep(
        seeds(),
        [Plan::default()
            .one_in(LINE, Fault::Full, 1, 2)
            .once(LINE, Fault::Wait(PAUSE))],
        |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            assert_eq!(out.0.try_send(Line(0)), Err(CallError::Full));
            assert_eq!(rt.block_on(out.0.ask(Line(1))).unwrap(), Err(CallError::Full));
            let start = rt.now();
            rt.block_on(out.0.send(Line(2))).unwrap().unwrap();
            assert!(rt.now().since(start) >= PAUSE);
            settle(rt);
            assert_eq!(seen(out.1), [2]);
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn fault_sweep_late_answer_and_late_commit_are_different() {
    for fault in [Fault::Answer(PAUSE), Fault::Commit(PAUSE)] {
        sweep(seeds(), [Plan::default().once(LINE, fault)], |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            assert_eq!(
                rt.block_on(out.0.ask_timeout(Line(1), Duration::from_millis(1)))
                    .unwrap(),
                Err(CallError::Deadline)
            );
            assert_eq!(seen(out.1).is_empty(), matches!(fault, Fault::Commit(_)));
            pass(rt);
            assert_eq!(seen(out.1), [1]);
            assert!(rt.check_invariants().is_empty());
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn fault_sweep_removal_before_send_commit() {
    sweep(
        seeds(),
        [Plan::default()
            .once(RUN, Fault::Commit(PAUSE))
            .expect(Issue::CommitLost, "*", 1)],
        |rt| {
            let (owner, out) = rt.add(Sink, ()).unwrap();
            let (_, source) = rt.add(Source(out.0, How::Direct), ()).unwrap();
            source.0.try_send(Run(7)).unwrap();
            settle(rt);
            assert!(seen(source.1).is_empty());
            rt.remove(owner);
            pass(rt);
            assert_eq!(seen(source.1), [7]);
            assert_eq!(rt.commit_send_failures(), 1);
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn fault_sweep_removal_after_commit_and_during_service() {
    for fault in [Fault::Queued(PAUSE), Fault::Commit(PAUSE)] {
        sweep(seeds(), [Plan::default().once(LINE, fault)], |rt| {
            let (owner, out) = rt.add(Sink, ()).unwrap();
            let reply = out.0.ask(Line(1));
            settle(rt);
            assert_eq!(rt.fault_report().hits.len(), 1);
            rt.remove(owner);
            assert!(matches!(
                rt.block_on(reply).unwrap(),
                Err(CallError::Gone(_) | CallError::Stopped)
            ));
            pass(rt);
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn fault_sweep_removed_queued_one_way_is_reported() {
    sweep(
        seeds(),
        [Plan::default()
            .once(LINE, Fault::Queued(PAUSE))
            .expect(Issue::Discarded, LINE, 1)],
        |rt| {
            let (owner, out) = rt.add(Sink, ()).unwrap();
            let (_, source) = rt.add(Source(out.0, How::Direct), ()).unwrap();
            source.0.try_send(Run(9)).unwrap();
            settle(rt);
            assert_eq!(seen(source.1), [9]);
            assert!(seen(out.1).is_empty());
            rt.remove(owner);
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn fault_sweep_lost_timer_and_self_message_are_named() {
    for how in [How::Timer, How::SelfSend] {
        sweep(
            seeds(),
            [Plan::default()
                .nth(RUN, Fault::Fail, if matches!(how, How::SelfSend) { 2 } else { 1 })
                .expect(Issue::Unanswered, RUN, 1)],
            |rt| {
                let (_, out) = rt.add(Sink, ()).unwrap();
                let (_, source) = rt.add(Source(out.0, how), ()).unwrap();
                if matches!(how, How::SelfSend) {
                    // The first run must succeed to generate the continuation.
                    rt.block_on(source.0.ask(Run(1))).unwrap().unwrap();
                }
                pass(rt);
                assert_eq!(rt.fault_report().not_resumed.len(), 1);
                assert_eq!(
                    seen(source.1),
                    if matches!(how, How::SelfSend) { vec![1] } else { vec![] }
                );
                Ok(())
            },
        )
        .unwrap();
    }
}

#[test]
fn fault_sweep_ignored_full_is_a_failure() {
    let lost = sweep(seeds(), [Plan::default().once(LINE, Fault::Full)], |rt| {
        let (_, out) = rt.add(Sink, ()).unwrap();
        let (_, source) = rt.add(Source(out.0, How::Ignore), ()).unwrap();
        source.0.try_send(Run(3)).unwrap();
        settle(rt);
        Ok(())
    })
    .unwrap_err();
    assert_eq!(lost.report.count(Issue::PassedFull, LINE), 1);
}

#[test]
fn fault_sweep_store_boundaries() {
    sweep(
        seeds(),
        [Plan::default()
            .once("load", Fault::StoreDelay(PAUSE))
            .once("save", Fault::StoreFull)
            .once("save", Fault::StoreFailed)],
        |rt| {
            let start = rt.now();
            let inside = rt.for_inside();
            rt.block_on(async move {
                inside.store_fault("load").await.unwrap();
                assert_eq!(inside.store_fault("save").await, Err(CallError::Full));
                assert!(matches!(inside.store_fault("save").await, Err(CallError::Failed(_))));
                inside.store_fault("save").await.unwrap();
            })
            .unwrap();
            assert!(rt.now().since(start) >= PAUSE);
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn fault_sweep_reduces_to_the_minimal_pair() {
    let failure = sweep(
        7..8,
        [Plan::default().one_in("*", Fault::Full, 1, 5).except(RUN)],
        |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            let (_, input) = rt.add(Source(out.0, How::Direct), ()).unwrap();
            let mut missed = Vec::new();
            for n in 0..5 {
                if out.0.try_send(Line(n)).is_err() {
                    missed.push(n);
                }
            }
            input.0.try_send(Run(6)).unwrap();
            if missed.contains(&1) && missed.contains(&3) {
                Err("missing pair".into())
            } else {
                Ok(())
            }
        },
    )
    .unwrap_err();
    assert_eq!(failure.replay(), "7:0:1.2,1.4");
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "fault/Row@1", key = u64)]
struct Row;
struct BrokenChild(bool, Arc<AtomicU64>);
impl Plugin for BrokenChild {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        if self.0 {
            s.state_with(7, Row);
            s.for_every_key::<Row>(move |k, child| {
                self.1.fetch_add(1, Ordering::Relaxed);
                let log = child.state_with(k, Log::default());
                let line = child.message::<Line>(());
                // Missing handler. Setup records an error even though the closure returns ().
                child.group(log).declines_on(&line);
            });
        } else {
            let rows = s.family_slot::<Row>(());
            rows.put(7, Row).unwrap();
            s.for_each_in(rows, move |_, _, _| {
                self.1.fetch_add(1, Ordering::Relaxed);
                Err(SetupError::new("row", "missing child", "check setup"))
            });
        }
        Ok(())
    }
}

#[test]
fn fault_sweep_child_errors_are_not_silent() {
    for every in [false, true] {
        let attempts = Arc::new(AtomicU64::new(0));
        let result = sweep(0..1, [Plan::default()], |rt| {
            rt.add(BrokenChild(every, attempts.clone()), "parent").unwrap();
            settle(rt);
            Ok(())
        });
        let failure = result.unwrap_err();
        assert_eq!(
            failure.report.count(Issue::Child, "fault/Row@1"),
            attempts.load(Ordering::Relaxed)
        );
        assert!(failure.reason.contains("[7]"));
    }
}

#[test]
fn fault_sweep_seed_repeats_choices_and_the_exclusion_wins() {
    fn choices(seed: u64) -> Vec<u64> {
        let rt = Runtime::stepped(seed);
        let plan = Plan::default().one_in("*", Fault::Full, 3, 8).except(RUN);
        let mut missed = vec![];
        let report = rt
            .fault_case(plan, || {
                let (_, out) = rt.add(Sink, ()).unwrap();
                let (_, source) = rt.add(Source(out.0, How::Post), ()).unwrap();
                for i in 0..30 {
                    if out.0.try_send(Line(i)).is_err() {
                        missed.push(i);
                    }
                }
                source.0.try_send(Run(99)).unwrap();
                pass(&rt);
                assert_eq!(seen(out.1).last(), Some(&99));
                Ok(())
            })
            .unwrap();
        assert!(report.hits.iter().all(|h| h.target == LINE));
        missed
    }
    assert_eq!(choices(17), choices(17));
    assert_ne!(choices(17), choices(18));
    let real = Runtime::builder().native_workers(1).build();
    assert!(real.fault_case(Plan::default(), || Ok(())).is_err());
}

#[test]
fn fault_sweep_a_declining_stream_survives_mixed_pressure() {
    sweep(
        seeds(),
        [
            Plan::default()
                .one_in(LINE, Fault::Full, 3, 5)
                .one_in(RUN, Fault::Commit(Duration::from_millis(1)), 4, 3),
            Plan::default()
                .one_in(LINE, Fault::Queued(Duration::from_millis(1)), 2, 3)
                .one_in(LINE, Fault::Full, 5, 5),
        ],
        |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            let (_, source) = rt.add(Source(out.0, How::Decline), ()).unwrap();
            for n in 0..48 {
                source.0.try_send(Run(n)).unwrap();
            }
            pass(rt);
            let expected: Vec<_> = (0..48).collect();
            if seen(out.1) != expected || seen(source.1) != expected {
                return Err("declining stream lost or reordered a line".into());
            }
            if rt.parked_inputs() != 0 {
                return Err("parked input remained".into());
            }
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn fault_sweep_shrinking_preserves_the_second_opportunity() {
    let plan = Plan::default().once(LINE, Fault::Full).once(LINE, Fault::Full);
    let failure = sweep(0..1, [plan], |rt| {
        let (_, out) = rt.add(Sink, ()).unwrap();
        let _ = out.0.try_send(Line(0));
        out.0.try_send(Line(1)).map_err(|_| "second send refused".into())
    })
    .unwrap_err();
    assert_eq!(failure.replay(), "0:0:2.2");
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "fault/PairA@1", key = ())]
struct PairA(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "fault/PairB@1", key = ())]
struct PairB(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "fault/PairSet@1", key = (), reply = (u64, u64, u32))]
struct PairSet(u64, u64);

struct PairPlugin(To<Line>);
impl Plugin for PairPlugin {
    type Face = (To<PairSet>, Read<PairA>, Read<PairB>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let a = s.state_with((), PairA(10));
        let b = s.state_with((), PairB(20));
        let set = s.message::<PairSet>(());
        s.group((a, b))
            .local_default::<u32>()
            .on_with(
                set,
                |m: In<PairSet>,
                 a: &mut PairA,
                 b: &mut PairB,
                 mut n: funga_stroma::Local<u32>,
                 out: To<Line>|
                 -> Result<funga_stroma::Reply<(u64, u64, u32)>, CallError> {
                    *n += 1;
                    a.0 = m.0;
                    b.0 = m.1;
                    out.try_send(Line(m.0))?;
                    Ok(funga_stroma::Reply((a.0, b.0, *n)))
                },
                self.0,
            );
        Ok((set, a.read_only(), b.read_only()))
    }
}

#[test]
fn fault_sweep_panic_rolls_back_and_keeps_committed_state() {
    const PAIR_SET: &str = "fault/PairSet@1";
    sweep(
        seeds(),
        [Plan::default()
            .nth(LINE, Fault::Panic, 2)
            .nth(PAIR_SET, Fault::Panic, 2)],
        |rt| {
            let (_, out) = rt.add(Sink, ()).unwrap();
            let (_, pair) = rt.add(PairPlugin(out.0), ()).unwrap();

            // First call on Sink commits [1]; second panics before commit; third commits [1, 3].
            rt.block_on(out.0.ask(Line(1))).unwrap().unwrap();
            assert!(matches!(
                rt.block_on(out.0.ask(Line(2))).unwrap(),
                Err(CallError::Crashed(_))
            ));
            assert_eq!(seen(out.1), [1]);
            rt.block_on(out.0.ask(Line(3))).unwrap().unwrap();
            assert_eq!(seen(out.1), [1, 3]);

            // Pair group: first commits (11, 22) and sends Line(11) with local=1.
            assert_eq!(
                rt.block_on(pair.0.ask(PairSet(11, 22))).unwrap(),
                Ok((11, 22, 1))
            );
            settle(rt);
            assert_eq!(pair.1.get().unwrap(), Some(PairA(11)));
            assert_eq!(pair.2.get().unwrap(), Some(PairB(22)));
            assert_eq!(seen(out.1), [1, 3, 11]);

            // Second panics before commit: both states stay (11, 22), Line(99) never sent, Local resets.
            assert!(matches!(
                rt.block_on(pair.0.ask(PairSet(99, 88))).unwrap(),
                Err(CallError::Crashed(_))
            ));
            settle(rt);
            assert_eq!(pair.1.get().unwrap(), Some(PairA(11)));
            assert_eq!(pair.2.get().unwrap(), Some(PairB(22)));
            assert_eq!(seen(out.1), [1, 3, 11]);

            // Third call succeeds cleanly with fresh Local (count back to 1).
            assert_eq!(
                rt.block_on(pair.0.ask(PairSet(33, 44))).unwrap(),
                Ok((33, 44, 1))
            );
            settle(rt);
            assert_eq!(pair.1.get().unwrap(), Some(PairA(33)));
            assert_eq!(pair.2.get().unwrap(), Some(PairB(44)));
            assert_eq!(seen(out.1), [1, 3, 11, 33]);
            Ok(())
        },
    )
    .unwrap();
}
