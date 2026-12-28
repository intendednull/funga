//! Input bundles, state declaration and copy handles, ordered keyed families with range watches
//! and monotonic logs, handler-group state watches, and pass startup ordering.
use funga_stroma::{
    ActorRef, CallError, Dep, Emit, Event, FamilyChangeKind, FamilyHandle, In, Inputs, Key, Local, LogRead, LogSlot,
    Message, Opt, Out, Plugin, Read, Reply, Runtime, Setup, SetupError, State, StateSlot, TestRuntime, To, Watch,
    local_default,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::Visibility;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct NumCell(i32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct SixteenOut {
    sum: i32,
    runs: u32,
}

#[derive(Inputs)]
struct NestedDeps {
    d12: Dep<NumCell>,
    d13: Dep<NumCell>,
    d14: Dep<NumCell>,
    opt15: Opt<NumCell>,
}

#[derive(Inputs)]
struct SixteenInputs {
    w0: Watch<NumCell>,
    w1: Watch<NumCell>,
    w2: Watch<NumCell>,
    w3: Watch<NumCell>,
    w4: Watch<NumCell>,
    w5: Watch<NumCell>,
    w6: Watch<NumCell>,
    w7: Watch<NumCell>,
    w8: Watch<NumCell>,
    w9: Watch<NumCell>,
    w10: Watch<NumCell>,
    w11: Watch<NumCell>,
    deps: NestedDeps,
}

fn sum_sixteen(inp: SixteenInputs, mut runs: Local<u32>) -> Out<SixteenOut> {
    *runs += 1;
    let opt_v = inp.deps.opt15.as_ref().map(|d| d.0).unwrap_or(0);
    let sum = inp.w0.0
        + inp.w1.0
        + inp.w2.0
        + inp.w3.0
        + inp.w4.0
        + inp.w5.0
        + inp.w6.0
        + inp.w7.0
        + inp.w8.0
        + inp.w9.0
        + inp.w10.0
        + inp.w11.0
        + inp.deps.d12.0
        + inp.deps.d13.0
        + inp.deps.d14.0
        + opt_v;
    SixteenOut { sum, runs: *runs }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(reply = i32)]
struct EvalPassive(i32);

fn eval_with_passive_bundle(m: In<EvalPassive>, deps: NestedDeps) -> Reply<i32> {
    let opt_v = deps.opt15.as_ref().map(|d| d.0).unwrap_or(0);
    Reply(m.0 + deps.d12.0 + deps.d13.0 + deps.d14.0 + opt_v)
}

#[test]
fn input_bundle_supports_sixteen_named_fields() {
    let rt = TestRuntime::new(505);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    struct SetNum(i32);
    fn on_set_num(m: In<SetNum>, st: &mut NumCell) {
        st.0 = m.0;
    }

    struct SixteenPlugin;
    struct SixteenFace {
        setters: Vec<To<SetNum>>,
        out: Read<SixteenOut>,
        eval: To<EvalPassive>,
    }
    impl Plugin for SixteenPlugin {
        type Face = SixteenFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<SixteenFace, SetupError> {
            let mut slots = Vec::with_capacity(16);
            let mut setters = Vec::with_capacity(16);
            for i in 0..16 {
                let k = Key::from(format!("n{i}"));
                let slot = s.state_with(&k, NumCell(1));
                let set = s.message::<SetNum>(&k);
                s.group(slot).on(set, on_set_num);
                slots.push(slot);
                setters.push(set);
            }
            let out = s.state::<SixteenOut>(());
            let eval = s.message::<EvalPassive>(());

            let deps_w = NestedDepsWiring {
                d12: slots[12].read_only(),
                d13: slots[13].read_only(),
                d14: slots[14].read_only(),
                opt15: slots[15].read_only(),
            };
            s.actor_to(
                sum_sixteen,
                (
                    SixteenInputsWiring {
                        w0: slots[0].read_only(),
                        w1: slots[1].read_only(),
                        w2: slots[2].read_only(),
                        w3: slots[3].read_only(),
                        w4: slots[4].read_only(),
                        w5: slots[5].read_only(),
                        w6: slots[6].read_only(),
                        w7: slots[7].read_only(),
                        w8: slots[8].read_only(),
                        w9: slots[9].read_only(),
                        w10: slots[10].read_only(),
                        w11: slots[11].read_only(),
                        deps: deps_w,
                    },
                    local_default::<u32>(),
                ),
                out,
            );
            s.actor(eval_with_passive_bundle, (eval, deps_w));

            Ok(SixteenFace {
                setters,
                out: out.read_only(),
                eval,
            })
        }
    }

    let (h, f) = rt.add(SixteenPlugin, ()).expect("mount 16-input plugin");
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(f.out.get().unwrap(), Some(SixteenOut { sum: 16, runs: 1 }));

    // Updating a Dep (slot 12) or Opt (slot 15) does not trigger sum_sixteen.
    f.setters[12].try_send(SetNum(100)).unwrap();
    f.setters[15].try_send(SetNum(50)).unwrap();
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(
        f.out.get().unwrap(),
        Some(SixteenOut { sum: 16, runs: 1 }),
        "Dep/Opt changes must not trigger"
    );

    // Passive bundle with In<EvalPassive> sees the updated Dep and Opt values immediately.
    let eval_res = rt.block_on(f.eval.ask(EvalPassive(10))).unwrap().unwrap();
    assert_eq!(eval_res, 10 + 100 + 1 + 1 + 50);

    // Updating a Watch (slot 11) triggers sum_sixteen once with all 16 latest inputs.
    f.setters[11].try_send(SetNum(21)).unwrap();
    assert!(rt.run_until_settled(2_000).is_settled());
    assert_eq!(
        f.out.get().unwrap(),
        Some(SixteenOut {
            sum: 16 - 1 + 21 - 1 + 100 - 1 + 50,
            runs: 2
        })
    );
    rt.remove(h);
    assert!(rt.check_invariants().is_empty());
}

#[derive(Debug, Clone, PartialEq, Eq, State)]
struct NonDefaultMode {
    label: String,
    value: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(reply = u64)]
struct WhoSentMe(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(reply = u64)]
struct ForwardPing;

async fn async_produce_mode(x: Watch<NumCell>) -> Out<NonDefaultMode> {
    let _ = funga_stroma::sleep(Duration::from_millis(5)).await;
    NonDefaultMode {
        label: format!("async-{}", x.0),
        value: x.0 as u32 * 10,
    }
}

fn receiver_who_sent(m: In<WhoSentMe>) -> Reply<u64> {
    Reply(m.sender_actor())
}

async fn sender_forward(_: In<ForwardPing>, target: To<WhoSentMe>) -> Result<Reply<u64>, CallError> {
    let id = target.ask(WhoSentMe("hi".into())).await?;
    Ok(Reply(id))
}

#[test]
fn state_declaration_copy_handles_and_sender_identity() {
    let rt = TestRuntime::new(606);

    struct DeclFace {
        num: StateSlot<NumCell>,
        mode: Read<NonDefaultMode>,
        who: To<WhoSentMe>,
        fwd_a: To<ForwardPing>,
        fwd_b: To<ForwardPing>,
        actor_a: ActorRef,
        actor_b: ActorRef,
    }
    struct DeclPlugin;
    impl Plugin for DeclPlugin {
        type Face = DeclFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<DeclFace, SetupError> {
            let num = s.state_with("num", NumCell(7));
            let mode = s.state_with(
                "mode",
                NonDefaultMode {
                    label: "initial".into(),
                    value: 1,
                },
            );
            s.actor_to(async_produce_mode, (num,), mode);

            let who = s.message::<WhoSentMe>("who");
            s.actor(receiver_who_sent, (who,));

            // Handles are Copy and passed by value to two distinct actors.
            let fwd_a = s.message::<ForwardPing>("a");
            let fwd_b = s.message::<ForwardPing>("b");
            let actor_a = s.actor(sender_forward, (fwd_a, who));
            let actor_b = s.actor(sender_forward, (fwd_b, who));

            Ok(DeclFace {
                num,
                mode: mode.read_only(),
                who,
                fwd_a,
                fwd_b,
                actor_a,
                actor_b,
            })
        }
    }

    let (h, f) = rt.add(DeclPlugin, ()).expect("mount");
    // Initial value is readable before stepping.
    assert_eq!(
        f.mode.get().unwrap(),
        Some(NonDefaultMode {
            label: "initial".into(),
            value: 1
        })
    );

    assert!(rt.advance_by(Duration::from_millis(5), 2_000).is_settled());
    assert_eq!(
        f.mode.get().unwrap(),
        Some(NonDefaultMode {
            label: "async-7".into(),
            value: 70
        })
    );

    let seen_a = rt.block_on(f.fwd_a.ask(ForwardPing)).unwrap().unwrap();
    let seen_b = rt.block_on(f.fwd_b.ask(ForwardPing)).unwrap().unwrap();
    assert_eq!(seen_a, f.actor_a.id(), "In::sender_actor() reports actor_a's ID");
    assert_eq!(seen_b, f.actor_b.id(), "In::sender_actor() reports actor_b's ID");
    assert_ne!(seen_a, seen_b);
    let seen_ext = rt.block_on(f.who.ask(WhoSentMe("ext".into()))).unwrap().unwrap();
    assert_eq!(seen_ext, 0);

    // Removing the plugin invalidates Copy handles with CallError::Gone.
    let stale_who = f.who;
    let stale_mode = f.mode;
    let stale_num = f.num;
    rt.remove(h);
    assert!(matches!(
        stale_who.try_send(WhoSentMe("late".into())),
        Err(CallError::Gone(_))
    ));
    assert!(matches!(stale_mode.get(), Err(CallError::Gone(_))));
    assert!(matches!(stale_num.publish(NumCell(99)), Err(CallError::Gone(_))));
    assert!(rt.check_invariants().is_empty());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, funga_stroma::Key)]
struct ChatOrderKey {
    ts: u64,
    seq: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chat/Message@1", key = ChatOrderKey)]
struct ChatMsg {
    body: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "chat/AuditLog@1", key = u64)]
struct AuditEntry(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "chat/Edit@1", key = ChatOrderKey)]
struct EditChatMsg(ChatMsg);

fn on_edit_chat(m: In<EditChatMsg>, st: &mut ChatMsg) {
    *st = m.into_inner().0;
}

struct ChatEntryPlugin(ChatOrderKey, ChatMsg);
impl Plugin for ChatEntryPlugin {
    type Face = To<EditChatMsg>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<EditChatMsg>, SetupError> {
        let slot = s.state_with(self.0, self.1);
        let edit = s.message::<EditChatMsg>(self.0);
        s.group(slot).on(edit, on_edit_chat);
        Ok(edit)
    }
}

#[test]
fn ordered_family_range_watch_and_monotonic_log() {
    let mut rt = TestRuntime::new(707);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "chat/AppendAudit@1", key = (), reply = Result<u64, CallError>)]
    struct AppendAudit(AuditEntry);
    fn on_append_audit(m: In<AppendAudit>, log_slot: LogSlot<AuditEntry>) -> Reply<Result<u64, CallError>> {
        Reply(log_slot.append(m.into_inner().0))
    }

    struct ChatPlugin;
    struct ChatFace {
        fam: FamilyHandle<ChatMsg>,
        append_audit: To<AppendAudit>,
        log_read: LogRead<AuditEntry>,
    }
    impl Plugin for ChatPlugin {
        type Face = ChatFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<ChatFace, SetupError> {
            let fam = s.family::<ChatMsg>();
            let log_slot = s.log::<AuditEntry>();
            let append_audit = s.message::<AppendAudit>(());
            s.actor(on_append_audit, (append_audit, log_slot));
            Ok(ChatFace {
                fam,
                append_audit,
                log_read: log_slot.read_only(),
            })
        }
    }

    let (h, f) = rt.add(ChatPlugin, ()).expect("mount ChatPlugin");
    let k = |ts, seq| ChatOrderKey { ts, seq };
    let mut entry_handles = Vec::new();
    let mut put_chat = |rt: &mut TestRuntime, key: ChatOrderKey, body: &str| -> To<EditChatMsg> {
        let (eh, edit) = rt
            .add(ChatEntryPlugin(key, ChatMsg { body: body.into() }), ())
            .expect("mount chat entry");
        entry_handles.push(eh);
        edit
    };

    // Insert keys out of order.
    let edit_30 = put_chat(&mut rt, k(30, 1), "m30");
    let _edit_10 = put_chat(&mut rt, k(10, 1), "m10");
    let _edit_50 = put_chat(&mut rt, k(50, 1), "m50");

    assert_eq!(rt.family_keys(f.fam), vec![k(10, 1), k(30, 1), k(50, 1)]);
    assert_eq!(
        rt.block_on(f.fam.range_values_limited(k(15, 0)..=k(40, 0), 16))
            .unwrap(),
        vec![(k(30, 1), ChatMsg { body: "m30".into() })]
    );
    assert_eq!(
        rt.block_on(f.fam.range_values_before(&k(50, 1), 2)).unwrap(),
        vec![
            (k(10, 1), ChatMsg { body: "m10".into() }),
            (k(30, 1), ChatMsg { body: "m30".into() }),
        ]
    );

    // Subscribe to range [15..=40] before late mid-range inserts arrive.
    let mut rw = f.fam.watch_range(k(15, 0)..=k(40, 0)).unwrap();
    assert!(rw.try_recv().is_empty());

    let _edit_20 = put_chat(&mut rt, k(20, 1), "late-m20");
    let _edit_5 = put_chat(&mut rt, k(5, 1), "early-out");
    let _edit_90 = put_chat(&mut rt, k(90, 1), "late-out");
    edit_30
        .try_send(EditChatMsg(ChatMsg {
            body: "msg30-edited".into(),
        }))
        .unwrap();
    assert!(rt.run_until_settled(1_000).is_settled());

    let changes = rw.try_recv();
    assert!(
        changes
            .iter()
            .any(|c| c.key == k(20, 1) && c.kind == FamilyChangeKind::Inserted),
        "late mid-range insert fires range watch: {changes:?}"
    );
    assert!(
        changes
            .iter()
            .any(|c| c.key == k(30, 1) && c.kind == FamilyChangeKind::Updated),
        "in-range update fires range watch: {changes:?}"
    );
    assert!(
        !changes.iter().any(|c| c.key == k(5, 1) || c.key == k(90, 1)),
        "out-of-range inserts are filtered out: {changes:?}"
    );

    assert_eq!(
        rw.snapshot(),
        vec![
            (
                k(20, 1),
                ChatMsg {
                    body: "late-m20".into()
                }
            ),
            (
                k(30, 1),
                ChatMsg {
                    body: "msg30-edited".into()
                }
            ),
        ]
    );

    let got_async = Arc::new(Mutex::new(Vec::new()));
    let got_c = got_async.clone();
    rt.spawn_background("range-watcher", async move {
        let items = rw.next().await;
        got_c.lock().unwrap().extend(items);
    });
    assert!(rt.run_until_settled(200).is_settled());
    assert!(got_async.lock().unwrap().is_empty());
    let _slot_25 = put_chat(&mut rt, k(25, 2), "async-m25");
    assert!(rt.run_until_settled(200).is_settled());
    assert!(
        got_async
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.key == k(25, 2) && c.kind == FamilyChangeKind::Inserted),
        "async RangeWatch::next() wakes on late mid-range insert: {:?}",
        got_async.lock().unwrap()
    );

    let id1 = rt
        .block_on(f.append_audit.ask(AppendAudit(AuditEntry("boot".into()))))
        .unwrap()
        .unwrap()
        .unwrap();
    let id2 = rt
        .block_on(f.append_audit.ask(AppendAudit(AuditEntry("join".into()))))
        .unwrap()
        .unwrap()
        .unwrap();
    let id3 = rt
        .block_on(f.append_audit.ask(AppendAudit(AuditEntry("msg".into()))))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!((id1, id2, id3), (1, 2, 3));
    assert_eq!(
        rt.block_on(f.log_read.from_limited(2, 16)).unwrap(),
        vec![(2, AuditEntry("join".into())), (3, AuditEntry("msg".into())),]
    );
    let mut log_watch = f.log_read.watch_from(3).unwrap();
    let id4 = rt
        .block_on(f.append_audit.ask(AppendAudit(AuditEntry("leave".into()))))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(id4, 4);
    let log_changes = log_watch.try_recv();
    assert!(
        log_changes
            .iter()
            .any(|c| c.key == 4 && matches!(c.kind, FamilyChangeKind::Inserted | FamilyChangeKind::Updated)),
        "LogRead::watch_from(3) observes append 4: {log_changes:?}"
    );
    assert_eq!(
        log_watch.snapshot(),
        vec![(3, AuditEntry("msg".into())), (4, AuditEntry("leave".into())),]
    );

    for eh in entry_handles {
        rt.remove(eh);
    }
    rt.remove(h);
    assert!(rt.check_invariants().is_empty());
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "race/Item@1", key = u64)]
struct RaceItem(u64);

struct RaceFamPlugin;
impl Plugin for RaceFamPlugin {
    type Face = FamilyHandle<RaceItem>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<FamilyHandle<RaceItem>, SetupError> {
        Ok(s.family::<RaceItem>())
    }
}

#[test]
fn watch_range_sees_every_concurrent_writer_update() {
    const WRITERS: usize = 4;
    const KEYS_PER_WRITER: u64 = 500;
    const TOTAL_PER_ROUND: usize = WRITERS * KEYS_PER_WRITER as usize;
    const ROUNDS: u64 = 10;

    for round in 0..ROUNDS {
        let app = Runtime::builder().native_workers(2).module_workers(0).build();
        let (h_fam, fam) = app.add(RaceFamPlugin, ()).expect("mount RaceFamPlugin");
        let mut rw = fam.watch_range(0u64..).expect("watch_range");

        let barrier = Arc::new(Barrier::new(WRITERS + 1));
        let writers_done = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(WRITERS);

        for w in 0..WRITERS {
            let sys = app.host_system().clone();
            let bar = barrier.clone();
            let base = round * 100_000 + (w as u64) * KEYS_PER_WRITER;
            handles.push(std::thread::spawn(move || {
                bar.wait();
                for i in 0..KEYS_PER_WRITER {
                    let k = base + i;
                    let slot = sys.state_in::<RaceItem>(sys.root, Visibility::Exported, k);
                    sys.produce_state(&slot, 1)
                        .expect("claim producer")
                        .publish(RaceItem(k));
                }
            }));
        }

        let mut seen_inserted: BTreeSet<u64> = BTreeSet::new();
        barrier.wait();
        let wd = writers_done.clone();
        let joiner = std::thread::spawn(move || {
            for h in handles {
                h.join().expect("writer thread joined");
            }
            wd.store(true, Ordering::Release);
        });

        while !writers_done.load(Ordering::Acquire) {
            for ev in rw.try_recv() {
                if ev.kind == FamilyChangeKind::Inserted {
                    seen_inserted.insert(ev.key);
                }
            }
            std::thread::yield_now();
        }
        joiner.join().expect("joiner");
        for ev in rw.try_recv() {
            if ev.kind == FamilyChangeKind::Inserted {
                seen_inserted.insert(ev.key);
            }
        }

        let lost = TOTAL_PER_ROUND.saturating_sub(seen_inserted.len());
        assert_eq!(
            lost,
            0,
            "watch_range lost {lost}/{TOTAL_PER_ROUND} inserts on round {round} (seen={})",
            seen_inserted.len()
        );

        h_fam.remove();
        assert!(app.check_invariants().is_empty());
        app.shutdown();
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct PassRootVal(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(reply = u32)]
struct PassSetRoot(u32);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
struct PassSeenLog(Vec<u32>);

fn set_pass_root(m: In<PassSetRoot>) -> (Out<PassRootVal>, Reply<u32>) {
    (Out(PassRootVal(m.0)), Reply(m.0))
}

fn record_pass_root(v: Watch<PassRootVal>, mut seen: Local<Vec<u32>>) -> Out<PassSeenLog> {
    seen.push(v.0);
    PassSeenLog(seen.clone())
}

struct PassStartPlugin;
struct PassStartFace {
    set: To<PassSetRoot>,
    log: Read<PassSeenLog>,
}
impl Plugin for PassStartPlugin {
    type Face = PassStartFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<PassStartFace, SetupError> {
        let root = s.state::<PassRootVal>(&key);
        let set = s.message::<PassSetRoot>(&key);
        let out = s.state::<PassSeenLog>(&key);
        s.actor_to(set_pass_root, (set,), root);
        s.actor_to(record_pass_root, (root, local_default::<Vec<u32>>()), out);
        Ok(PassStartFace {
            set,
            log: out.read_only(),
        })
    }
}

#[test]
#[ignore = "known startup pass double-fire race when a root call races initial pass driver"]
fn immediate_root_call_after_mount_does_not_double_fire_pass() {
    let rt = TestRuntime::new(808);
    let (h, f) = rt.add(PassStartPlugin, "imm").expect("mount");
    let rep = rt.block_on(f.set.ask(PassSetRoot(42))).unwrap().unwrap();
    assert_eq!(rep, 42);
    assert!(rt.run_until_settled(500).is_settled());
    let seen = f.log.get().unwrap().unwrap().0;
    let count_42 = seen.iter().filter(|&&v| v == 42).count();
    assert_eq!(count_42, 1, "value 42 must be observed once, not twice (seen={seen:?})");
    rt.remove(h);
    assert!(rt.check_invariants().is_empty());

    let app = Runtime::builder().native_workers(2).module_workers(0).build();
    for iter in 0..20u32 {
        let (h, f) = app.add(PassStartPlugin, format!("mt-{iter}")).expect("mount");
        let v = 100 + iter;
        let rep = app.block_on(f.set.ask(PassSetRoot(v))).expect("rt").expect("ask ok");
        assert_eq!(rep, v);
        std::thread::sleep(Duration::from_millis(5));
        let seen = f.log.get().unwrap().unwrap().0;
        let count_v = seen.iter().filter(|&&x| x == v).count();
        assert_eq!(
            count_v, 1,
            "multi-threaded double-fire on iter {iter}: value {v} observed {count_v} times (seen={seen:?})"
        );
        h.remove();
    }
    assert!(app.check_invariants().is_empty());
    app.shutdown();
}

#[test]
fn group_watch_coalesces_updates_suppresses_equal_and_orders_events() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "gw/Cfg@1", key = ())]
    struct NatCfg(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "gw/Derived@1", key = ())]
    struct NatDerived(u64);

    #[derive(Debug, Clone, Copy, Event)]
    #[event(name = "gw/Ev@1", key = ())]
    struct NatEv(u64);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "gw/SetCfg@1", key = (), reply = ())]
    struct NatSetCfg(u64);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "gw/GroupCall@1", key = (), reply = (u64, u64))]
    struct NatGroupCall {
        label: String,
        sleep_ms: u64,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "gw/Out@1", key = ())]
    struct NatOut {
        last_cfg: u64,
        last_derived: u64,
        cfg_runs: u64,
        log: Vec<String>,
        local_hits: u64,
    }

    #[derive(Default)]
    struct NatLoc {
        hits: u64,
    }

    struct NatFace {
        set_cfg: To<NatSetCfg>,
        ev: Emit<NatEv>,
        call: To<NatGroupCall>,
        out: Read<NatOut>,
    }

    #[derive(Debug, Clone, Copy, Message)]
    #[message(name = "gw/Delay@1", key = (), reply = ())]
    struct NatDelay(u64);

    async fn on_nat_delay(m: In<NatDelay>) -> Result<Reply<()>, CallError> {
        if m.0 > 0 {
            funga_stroma::sleep(Duration::from_millis(m.0)).await?;
        }
        Ok(Reply(()))
    }

    async fn on_nat_group_call(
        m: In<NatGroupCall>,
        st: &mut NatOut,
        mut loc: Local<NatLoc>,
        delay: To<NatDelay>,
    ) -> Result<Reply<(u64, u64)>, CallError> {
        let req = m.into_inner();
        if req.sleep_ms > 0 {
            delay.ask(NatDelay(req.sleep_ms)).await?;
        }
        loc.hits = loc.hits.saturating_add(1);
        st.local_hits = loc.hits;
        st.log.push(format!("msg:{}", req.label));
        Ok(Reply((st.last_cfg, st.cfg_runs)))
    }

    struct NatPlugin;
    impl Plugin for NatPlugin {
        type Face = NatFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NatFace, SetupError> {
            let delay = s.private_message::<NatDelay>(());
            s.actor(on_nat_delay, delay);

            let cfg = s.state_with::<NatCfg>((), NatCfg(1));
            let set_cfg = s.message::<NatSetCfg>(());
            s.group(cfg)
                .on(set_cfg, |m: In<NatSetCfg>, st: &mut NatCfg| -> Reply<()> {
                    st.0 = m.0;
                    Reply(())
                });

            // Pass node deriving NatDerived from NatCfg. The group below watches both cfg and
            // derived and runs in its own serialized order outside the pass.
            let derived = s.state::<NatDerived>(());
            s.actor_to(
                |c: Watch<NatCfg>| -> Out<NatDerived> { NatDerived(c.0.saturating_mul(10)) },
                cfg,
                derived,
            );

            let ev = s.event::<NatEv>(());
            let call = s.message::<NatGroupCall>(());
            let out = s.state::<NatOut>(());
            s.group(out)
                .local_default::<NatLoc>()
                .on(cfg, |w: Watch<NatCfg>, st: &mut NatOut, mut loc: Local<NatLoc>| {
                    loc.hits = loc.hits.saturating_add(1);
                    st.last_cfg = w.0;
                    st.cfg_runs = st.cfg_runs.saturating_add(1);
                    st.local_hits = loc.hits;
                    st.log.push(format!("cfg:{}", w.0));
                })
                .on(
                    derived.read_only(),
                    |w: Watch<NatDerived>, st: &mut NatOut, mut loc: Local<NatLoc>| {
                        loc.hits = loc.hits.saturating_add(1);
                        st.last_derived = w.0;
                        st.local_hits = loc.hits;
                    },
                )
                .on(
                    ev.read_only(),
                    |e: In<NatEv>, st: &mut NatOut, mut loc: Local<NatLoc>| {
                        loc.hits = loc.hits.saturating_add(1);
                        st.local_hits = loc.hits;
                        st.log.push(format!("ev:{}", e.0));
                    },
                )
                .on_with(call, on_nat_group_call, delay);

            Ok(NatFace {
                set_cfg,
                ev,
                call,
                out: out.read_only(),
            })
        }
    }

    let rt = Runtime::stepped(6001);
    let (h, f) = rt.add(NatPlugin, ()).expect("add NatPlugin");
    let _ = rt.run_until_settled(5_000);

    let st0 = f.out.get().unwrap().unwrap();
    assert_eq!(st0.last_cfg, 1);
    assert_eq!(st0.last_derived, 10);
    assert_eq!(st0.cfg_runs, 1);

    // Equal-publish suppression: setting cfg=1 again triggers no extra Watch runs.
    rt.block_on(f.set_cfg.ask(NatSetCfg(1))).unwrap().unwrap();
    let _ = rt.run_until_settled(5_000);
    let st_eq = f.out.get().unwrap().unwrap();
    assert_eq!(st_eq.cfg_runs, 1, "equal publish must not wake group Watch<S> handler");

    // Coalescing while busy: hold group busy in async sleep(50ms) and fire 20 updates.
    let _ = f.call.try_send(NatGroupCall {
        label: "hold".into(),
        sleep_ms: 50,
    });
    let _ = rt.run_until_settled(2_000);
    for v in 10u64..=29 {
        rt.block_on(f.set_cfg.ask(NatSetCfg(v))).unwrap().unwrap();
    }
    f.ev.emit(NatEv(77)).unwrap();
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let (last_cfg, cfg_runs) = rt
        .block_on(f.call.ask(NatGroupCall {
            label: "after".into(),
            sleep_ms: 0,
        }))
        .unwrap()
        .unwrap();
    let st_after = f.out.get().unwrap().unwrap();
    assert_eq!(last_cfg, 29, "group Watch delivers latest value 29");
    assert_eq!(st_after.last_derived, 290);
    assert!(
        cfg_runs <= 3,
        "20 rapid updates while busy should coalesce (got cfg_runs={cfg_runs}, expected <= 3)"
    );
    assert_eq!(
        st_after.log,
        vec![
            "cfg:1".to_string(),
            "msg:hold".to_string(),
            "cfg:29".to_string(),
            "ev:77".to_string(),
            "msg:after".to_string(),
        ]
    );
    assert!(st_after.local_hits >= 6);

    rt.remove(h);
    let _ = rt.run_until_settled(5_000);
    assert!(rt.check_invariants().is_empty());
    assert_eq!(rt.live_slot_count(), 0);
    assert_eq!(rt.live_actor_count(), 0);
}

#[test]
fn group_watch_rebinds_across_exporter_rebirth() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "rb/ExtCfg@1", key = ())]
    struct RbExtCfg(u64);

    #[derive(Debug, Clone, Copy, Message)]
    #[message(name = "rb/SetExtCfg@1", key = (), reply = ())]
    struct RbSetCfg(u64);

    struct RbExporter(u64);
    impl Plugin for RbExporter {
        type Face = To<RbSetCfg>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<RbSetCfg>, SetupError> {
            let cfg = s.state_with::<RbExtCfg>((), RbExtCfg(self.0));
            let set_cfg = s.message::<RbSetCfg>(());
            s.group(cfg)
                .on(set_cfg, |m: In<RbSetCfg>, st: &mut RbExtCfg| -> Reply<()> {
                    st.0 = m.0;
                    Reply(())
                });
            s.export("rb/ExtCfg@1", cfg.read_only());
            Ok(set_cfg)
        }
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "rb/Out@1", key = ())]
    struct RbOut {
        last_cfg: u64,
        runs: u64,
    }
    struct RbPlugin;
    impl Plugin for RbPlugin {
        type Face = Read<RbOut>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Read<RbOut>, SetupError> {
            let ext = s.import_state::<RbExtCfg>(());
            let out = s.state::<RbOut>(());
            s.group(out).on(ext, |w: Watch<RbExtCfg>, st: &mut RbOut| {
                st.last_cfg = w.0;
                st.runs = st.runs.saturating_add(1);
            });
            Ok(out.read_only())
        }
    }

    let rt = Runtime::stepped(6002);
    let (h_ext1, _ext1) = rt.add(RbExporter(11), "ext1").expect("ext1");
    let (h_rb, out) = rt.add(RbPlugin, "rb").expect("rb");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(out.get().unwrap().unwrap().last_cfg, 11);

    // Unload old exporter and mount a new one exporting the same name.
    rt.remove(h_ext1);
    let _ = rt.run_until_settled(5_000);
    let (h_ext2, set2) = rt.add(RbExporter(22), "ext2").expect("ext2");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(
        out.get().unwrap().unwrap().last_cfg,
        22,
        "native group Watch<S> did not rebind across exporter rebirth"
    );

    rt.block_on(set2.ask(RbSetCfg(33))).unwrap().unwrap();
    let _ = rt.run_until_settled(5_000);
    assert_eq!(out.get().unwrap().unwrap().last_cfg, 33);

    rt.remove(h_rb);
    rt.remove(h_ext2);
    let _ = rt.run_until_settled(5_000);
    assert!(rt.check_invariants().is_empty());
}
