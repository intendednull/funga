//! WebAssembly guest parity for `ToFamily`:
//! - Absent and removed keys answer `Gone` (sync `try_send` answers `UndeclaredSendTarget`) and
//!   leave zero placeholder slots behind.
//! - A member put in the same turn answers `Full` to that turn (`Gone` to another concurrent
//!   sender before commit), and answers `Ok` once mounted.
//! - Rollbacks, restarts, and randomized walks leak zero slots and never lose an `Ok` send.
use funga_stroma::{
    CallError, Codec, Face, In, Key, Message, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError, State, To,
    ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, Loaded};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/KeeperRead@1", key = String, reply = Seen)]
struct KeeperRead {
    n: u64,
    crash: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct Seen {
    n: u64,
    sender: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on/Child@1", key = String)]
struct Child(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Edit@1", key = (), reply = ())]
struct Edit {
    id: String,
    there: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Read@1", key = (), reply = Seen)]
struct DeskRead {
    id: String,
    n: u64,
    crash: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/FamilyOp@1", key = (), reply = Result<Option<u64>, CallError>)]
enum FamilyOp {
    Ask {
        id: String,
        n: u64,
    },
    AskTimeout {
        id: String,
        n: u64,
        ms: u64,
        still_do: bool,
    },
    TrySendDynamic {
        id: String,
        n: u64,
    },
    TrySend {
        id: String,
        n: u64,
    },
    TargetAsk {
        id: String,
        n: u64,
    },
    PutAndSend {
        id: String,
        n: u64,
    },
    PutRemoveAsk {
        id: String,
        n: u64,
    },
    PutAndAsk {
        id: String,
        n: u64,
    },
    PutSendAwaitDesk {
        id: String,
        n: u64,
        rollback: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/PeerFamilyOp@1", key = (), reply = Result<Option<u64>, CallError>)]
enum PeerFamilyOp {
    Ask {
        id: String,
        n: u64,
    },
    AskTimeout {
        id: String,
        n: u64,
        ms: u64,
        still_do: bool,
    },
    TrySendDynamic {
        id: String,
        n: u64,
    },
    TrySend {
        id: String,
        n: u64,
    },
    TargetAsk {
        id: String,
        n: u64,
    },
}

#[derive(Clone, Copy, Face)]
struct GuestRigFace {
    edit: To<Edit>,
    fam_op: To<FamilyOp>,
    peer_op: To<PeerFamilyOp>,
    keepers: ToFamily<KeeperRead>,
}

type SendLog = Arc<Mutex<Vec<(String, Result<(), CallError>)>>>;

struct NativePartner {
    concurrent_sends: SendLog,
}

impl Plugin for NativePartner {
    type Face = GuestRigFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let desk = s.message::<DeskRead>(());
        let keepers = s.to_family::<KeeperRead>();
        let log = self.concurrent_sends;
        s.actor(
            move |m: In<DeskRead>| {
                let d = m.into_inner();
                let res = keepers.try_send(
                    d.id.clone(),
                    KeeperRead {
                        n: d.n + 1000,
                        crash: false,
                    },
                );
                log.lock().unwrap().push((d.id, res));
                Reply(Seen { n: d.n, sender: None })
            },
            desk,
        );
        Ok(GuestRigFace {
            edit: s.import_message_from::<Edit>("hand_on", ()),
            fam_op: s.import_message_from::<FamilyOp>("hand_on", ()),
            peer_op: s.import_message_from::<PeerFamilyOp>("hand_on", ()),
            keepers,
        })
    }
}

fn live_slots(rt: &Runtime) -> usize {
    rt.host_system().detailed_slot_facts().len()
}

fn read_child_count(rt: &Runtime, id: &str) -> Option<u64> {
    let kb = funga_stroma::KeyType::encode_key(&id.to_string());
    let core = rt.host_system().lookup("hand_on/Child@1", &kb)?;
    let erased = rt.host_system().erased(&core)?;
    let funga_stroma_core::erased::Erased::State(st) = erased else {
        return None;
    };
    let (_, bytes) = st.latest()?;
    Child::from_bytes(&bytes).ok().map(|c| c.0)
}

fn until(rt: &Runtime, what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    for _ in 0..200_000 {
        if done() {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out waiting for {what}"
        );
        if rt.is_stepped() {
            rt.advance_by(Duration::from_millis(1), 50_000);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    panic!("step limit waiting for {what}");
}

fn setup_guest(rt: &Runtime) -> (Host, Loaded, GuestRigFace, SendLog) {
    let wasm = module_tests::wasm("test-hand-on");
    let (_hc, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    host.grants()
        .grant("hand_on", "hand_on/Read@1", Dir::Call, None, "test");
    let log = Arc::new(Mutex::new(Vec::new()));
    let (_hn, face) = rt
        .add(
            NativePartner {
                concurrent_sends: log.clone(),
            },
            "partner",
        )
        .unwrap();
    let engine = wt_engine(WtConfig::for_runtime(rt)).unwrap();
    let loaded = host
        .load(
            &wasm,
            &engine,
            &Arrangement::for_runtime(rt),
            LoadOpts {
                name: Some("hand_on".into()),
                restart: ModRestart::default(),
                ..Default::default()
            },
        )
        .unwrap();
    until(rt, "module running", || match host.status(&loaded.m) {
        ModStatus::Failed(why) => panic!("module failed: {why}"),
        s => s == ModStatus::Running,
    });
    (host, loaded, face, log)
}

#[test]
fn guest_absent_and_removed_family_keys_answer_gone_and_leak_zero_slots() {
    let rt = Runtime::stepped(21);
    let (_host, _loaded, face, _log) = setup_guest(&rt);
    rt.run_until_settled(20_000);
    let base = live_slots(&rt);

    for i in 0..60u64 {
        let id = format!("missing-{i}");
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask { id: id.clone(), n: i }))
                .unwrap()
                .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::AskTimeout {
                id: id.clone(),
                n: i,
                ms: 50,
                still_do: false,
            }))
            .unwrap()
            .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::AskTimeout {
                id: id.clone(),
                n: i,
                ms: 50,
                still_do: true,
            }))
            .unwrap()
            .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::TrySendDynamic { id: id.clone(), n: i }))
                .unwrap()
                .unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::TrySend { id: id.clone(), n: i }))
                .unwrap()
                .unwrap(),
            Err(CallError::Refused(r)) if r.reason == RefusalReason::UndeclaredSendTarget
        ));
        assert!(matches!(
            rt.block_on(face.peer_op.ask(PeerFamilyOp::TargetAsk { id, n: i }))
                .unwrap()
                .unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    assert_eq!(live_slots(&rt), base, "guest absent family ops leaked slots");

    // Mount, use, remove, then send late: Gone and zero slots leaked.
    rt.block_on(face.edit.ask(Edit {
        id: "m1".into(),
        there: true,
    }))
    .unwrap()
    .unwrap();
    until(&rt, "m1 mounted", || read_child_count(&rt, "m1").is_some());
    assert_eq!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask { id: "m1".into(), n: 7 }))
            .unwrap()
            .unwrap(),
        Ok(Some(7))
    );
    assert_eq!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::TargetAsk { id: "m1".into(), n: 8 }))
            .unwrap()
            .unwrap(),
        Ok(Some(8))
    );
    assert_eq!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::TrySendDynamic { id: "m1".into(), n: 9 }))
            .unwrap()
            .unwrap(),
        Ok(None)
    );
    until(&rt, "m1 served 3", || read_child_count(&rt, "m1") == Some(3));

    rt.block_on(face.edit.ask(Edit {
        id: "m1".into(),
        there: false,
    }))
    .unwrap()
    .unwrap();
    until(&rt, "m1 removed", || live_slots(&rt) == base);
    assert!(matches!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask { id: "m1".into(), n: 10 }))
            .unwrap()
            .unwrap(),
        Err(CallError::Gone(_))
    ));
    assert!(matches!(
        rt.block_on(
            face.peer_op
                .ask(PeerFamilyOp::TrySendDynamic { id: "m1".into(), n: 11 })
        )
        .unwrap()
        .unwrap(),
        Err(CallError::Gone(_))
    ));
    assert_eq!(live_slots(&rt), base);
}

#[test]
fn guest_same_turn_put_answers_full_and_rollback_or_restart_leaks_zero_slots() {
    let rt = Runtime::stepped(22);
    let (host, loaded, face, log) = setup_guest(&rt);
    rt.run_until_settled(20_000);
    let base = live_slots(&rt);

    // Same-turn put + try_send_dynamic => Full (member coming); concurrent native sender sees Gone.
    assert_eq!(
        rt.block_on(face.fam_op.ask(FamilyOp::PutSendAwaitDesk {
            id: "r1".into(),
            n: 1,
            rollback: false,
        }))
        .unwrap()
        .unwrap(),
        Err(CallError::Full)
    );
    {
        let entries = log.lock().unwrap();
        assert_eq!(entries.len(), 1);
        assert!(
            matches!(entries[0].1, Err(CallError::Gone(_))),
            "uncommitted guest put must look Gone to native partner: {:?}",
            entries[0]
        );
    }
    until(&rt, "r1 mounted", || read_child_count(&rt, "r1").is_some());
    assert_eq!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask { id: "r1".into(), n: 42 }))
            .unwrap()
            .unwrap(),
        Ok(Some(42))
    );

    assert!(matches!(
        rt.block_on(face.fam_op.ask(FamilyOp::PutRemoveAsk {
            id: "gone".into(),
            n: 9
        }))
        .unwrap()
        .unwrap(),
        Err(CallError::Gone(_))
    ));

    // Same-turn put + guest ask => Full.
    assert_eq!(
        rt.block_on(face.fam_op.ask(FamilyOp::PutAndAsk { id: "r2".into(), n: 2 }))
            .unwrap()
            .unwrap(),
        Err(CallError::Full)
    );
    until(&rt, "r2 mounted", || read_child_count(&rt, "r2").is_some());

    // Rolled-back guest turn leaks zero slots and leaves key Gone.
    assert!(matches!(
        rt.block_on(face.fam_op.ask(FamilyOp::PutSendAwaitDesk {
            id: "r-rb".into(),
            n: 3,
            rollback: true,
        }))
        .unwrap(),
        Err(CallError::Failed(_))
    ));
    rt.run_until_settled(20_000);
    assert!(matches!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask {
            id: "r-rb".into(),
            n: 3
        }))
        .unwrap()
        .unwrap(),
        Err(CallError::Gone(_))
    ));

    // Restart module: live member keeps working, absent key stays Gone with zero leaks.
    host.restart(&loaded.m, "test restart");
    until(&rt, "module running after restart", || {
        host.status(&loaded.m) == ModStatus::Running
    });
    // Running precedes the remount of the individual children.
    assert_eq!(
        rt.block_on(
            face.keepers
                .ask_timeout("r1", KeeperRead { n: 76, crash: false }, Duration::from_secs(2))
        )
        .unwrap()
        .map(|s| s.n),
        Ok(76)
    );
    assert_eq!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask { id: "r1".into(), n: 77 }))
            .unwrap()
            .unwrap(),
        Ok(Some(77))
    );
    assert!(matches!(
        rt.block_on(face.peer_op.ask(PeerFamilyOp::Ask {
            id: "never".into(),
            n: 99,
        }))
        .unwrap()
        .unwrap(),
        Err(CallError::Gone(_))
    ));

    // Remove r1 and r2 -> slots back to base.
    for id in ["r1", "r2"] {
        rt.block_on(face.edit.ask(Edit {
            id: id.into(),
            there: false,
        }))
        .unwrap()
        .unwrap();
    }
    until(&rt, "all children removed", || live_slots(&rt) == base);
}

#[test]
fn guest_and_native_randomized_walk_preserves_ok_sends_and_slot_count() {
    let rt = Runtime::stepped(23);
    let (_host, _loaded, face, _log) = setup_guest(&rt);
    rt.run_until_settled(20_000);
    let base = live_slots(&rt);

    let mut rng = 0x517C_C1B7_2722_0A95u64;
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut present: BTreeSet<String> = BTreeSet::new();
    for step in 1..=90u64 {
        let id = format!("k{}", next() % 6);
        match next() % 7 {
            0 | 1 => {
                rt.block_on(face.edit.ask(Edit {
                    id: id.clone(),
                    there: true,
                }))
                .unwrap()
                .unwrap();
                present.insert(id);
            }
            2 => {
                rt.block_on(face.edit.ask(Edit {
                    id: id.clone(),
                    there: false,
                }))
                .unwrap()
                .unwrap();
                present.remove(&id);
            }
            3 => {
                let r = rt
                    .block_on(face.peer_op.ask(PeerFamilyOp::Ask {
                        id: id.clone(),
                        n: step,
                    }))
                    .unwrap()
                    .unwrap();
                match r {
                    Ok(Some(v)) => assert_eq!(v, step),
                    Err(CallError::Full) => assert!(present.contains(&id)),
                    Err(CallError::Gone(_)) => assert!(!present.contains(&id)),
                    other => panic!("unexpected guest ask {other:?}"),
                }
            }
            4 => {
                let r = rt
                    .block_on(face.peer_op.ask(PeerFamilyOp::TrySendDynamic {
                        id: id.clone(),
                        n: step,
                    }))
                    .unwrap()
                    .unwrap();
                match r {
                    Ok(None) => {}
                    Err(CallError::Full) => assert!(present.contains(&id)),
                    Err(CallError::Gone(_)) => assert!(!present.contains(&id)),
                    other => panic!("unexpected guest try_send_dynamic {other:?}"),
                }
            }
            5 => {
                let r = rt
                    .block_on(face.keepers.ask(id.clone(), KeeperRead { n: step, crash: false }))
                    .unwrap();
                if present.contains(&id) {
                    assert_eq!(r.map(|s| s.n), Ok(step));
                } else {
                    assert!(matches!(r, Err(CallError::Gone(_))));
                }
            }
            _ => {
                let r = rt
                    .block_on(face.fam_op.ask(FamilyOp::PutAndSend {
                        id: id.clone(),
                        n: step,
                    }))
                    .unwrap()
                    .unwrap();
                present.insert(id);
                assert!(matches!(r, Ok(None) | Err(CallError::Full)), "got {r:?}");
            }
        }
        if step % 15 == 0 {
            rt.run_until_settled(20_000);
        }
    }

    for id in present {
        rt.block_on(face.edit.ask(Edit { id, there: false })).unwrap().unwrap();
    }
    until(&rt, "walk slots back to base", || live_slots(&rt) == base);
}
