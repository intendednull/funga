use funga_stroma::{
    CallError, Config, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Queue, Read, Reply, Runtime, Setup,
    SetupError, State, To, ToFamily,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ifgone/Row@1", key = String)]
struct Row;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ifgone/Counter@1", key = ())]
struct Counter(u64);

#[derive(Debug, Clone, Message)]
#[message(name = "ifgone/Route@1", key = (), reply = Result<String, String>)]
struct Route {
    key: String,
    arg: String,
    fail_after: bool,
    panic_fallback: bool,
}

#[derive(Debug, Clone, Message)]
#[message(name = "ifgone/Work@1", key = String, reply = Result<String, String>, queue = Queue { places: 4, bytes: 64 * 1024 })]
struct Work(String);

#[derive(Debug, Clone, Message)]
#[message(name = "ifgone/Add@1", key = (), reply = ())]
struct Add(String);

#[derive(Debug, Clone, Message)]
#[message(name = "ifgone/Remove@1", key = (), reply = ())]
struct Remove(String);

fn on_add(m: In<Add>, _: &Counter, rows: FamilySlot<Row>) -> Result<Reply<()>, CallError> {
    rows.put(m.into_inner().0, Row)?;
    Ok(Reply(()))
}

fn on_remove(m: In<Remove>, _: &Counter, rows: FamilySlot<Row>) -> Result<Reply<()>, CallError> {
    rows.remove(m.into_inner().0)?;
    Ok(Reply(()))
}

fn on_route(
    m: In<Route>,
    counter: &mut Counter,
    workers: ToFamily<Work>,
    called: Config<Arc<AtomicUsize>>,
    dropped: Config<Arc<AtomicUsize>>,
) -> Result<HandedOn<Result<String, String>>, HandlerErr> {
    counter.0 += 1;
    let (req, asker) = m.into_parts();
    struct DropCount(Arc<AtomicUsize>);
    impl Drop for DropCount {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dc = DropCount(Arc::clone(&dropped));
    let called = Arc::clone(&called);
    let key = req.key.clone();
    let panic_fb = req.panic_fallback;
    let asker = asker.if_gone(move || {
        let _keep = dc;
        called.fetch_add(1, Ordering::SeqCst);
        if panic_fb {
            panic!("fallback boom");
        }
        Err(format!("closed:{key}"))
    });
    let handed = workers.hand_on(req.key, Work(req.arg), asker)?;
    if req.fail_after {
        return Err(HandlerErr::Text("router aborted".into()));
    }
    Ok(handed)
}

async fn on_work(m: In<Work>) -> Result<Reply<Result<String, String>>, HandlerErr> {
    let arg = m.into_inner().0;
    if arg == "fail" {
        return Err(HandlerErr::Text("worker failed".into()));
    }
    if arg == "panic" {
        panic!("worker crashed");
    }
    if arg == "wait" {
        funga_stroma::sleep(Duration::from_secs(60)).await?;
    }
    Ok(Reply(Ok(format!("done:{arg}"))))
}

struct DeskFace {
    route: To<Route>,
    add: To<Add>,
    remove: To<Remove>,
    counter: Read<Counter>,
}

struct Desk {
    called: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    fail_mount: Arc<AtomicBool>,
}

impl Plugin for Desk {
    type Face = DeskFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<DeskFace, SetupError> {
        let scope = key.child("w");
        let rows = s.family_slot::<Row>(scope.clone());
        let counter = s.state::<Counter>(());
        let route = s.message::<Route>(());
        let add = s.message::<Add>(());
        let remove = s.message::<Remove>(());
        let workers = s.to_family_in::<Work>(scope.clone());

        s.group(counter)
            .on_with(add, on_add, rows)
            .on_with(remove, on_remove, rows)
            .on_with(route, on_route, (workers, self.called, self.dropped));

        let fail_mount = self.fail_mount;
        s.for_each_in(rows.read_only(), move |name, _rd, sub| {
            if fail_mount.load(Ordering::SeqCst) {
                return Err(SetupError::new("worker", "refused mount", "retry"));
            }
            let w = sub.message_in::<Work>(&scope, name);
            sub.actor(on_work, w);
            Ok(())
        });

        Ok(DeskFace {
            route,
            add,
            remove,
            counter: counter.read_only(),
        })
    }
}

#[test]
fn sync_gone_live_and_router_rollback() {
    let rt = Runtime::stepped(1);
    let called = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let (_, desk) = rt
        .add(
            Desk {
                called: called.clone(),
                dropped: dropped.clone(),
                fail_mount: Arc::new(AtomicBool::new(false)),
            },
            "d",
        )
        .unwrap();

    // Even when absence is already known, a failed route has no reply to replace.
    let aborted = desk.route.ask(Route {
        key: "ghost".into(),
        arg: "nope".into(),
        fail_after: true,
        panic_fallback: false,
    });
    assert!(matches!(rt.block_on(aborted).unwrap(), Err(CallError::Failed(_))));
    assert_eq!(called.load(Ordering::SeqCst), 0);
    assert_eq!(dropped.swap(0, Ordering::SeqCst), 1);
    assert_eq!(desk.counter.get().unwrap(), Some(Counter(0)));

    // 1. Missing member: synchronous Gone turns into fallback answer, router state commits.
    let ans = rt
        .block_on(desk.route.ask(Route {
            key: "ghost".into(),
            arg: "x".into(),
            fail_after: false,
            panic_fallback: false,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(ans, Err("closed:ghost".into()));
    assert_eq!(desk.counter.get().unwrap(), Some(Counter(1)));
    assert_eq!(called.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);

    // 2. Live member: answers normally, fallback dropped unused.
    rt.block_on(desk.add.ask(Add("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    let ans = rt
        .block_on(desk.route.ask(Route {
            key: "a".into(),
            arg: "hi".into(),
            fail_after: false,
            panic_fallback: false,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(ans, Ok("done:hi".into()));
    assert_eq!(called.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);

    // 3. Router rolls back after hand_on: fallback dropped unused, counter rolls back.
    let err = rt
        .block_on(desk.route.ask(Route {
            key: "a".into(),
            arg: "nope".into(),
            fail_after: true,
            panic_fallback: false,
        }))
        .unwrap();
    assert!(matches!(err, Err(CallError::Failed(_))));
    assert_eq!(desk.counter.get().unwrap(), Some(Counter(2)));
    assert_eq!(called.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 3);

    // 4. Worker errors (Failed, Crashed) pass through unchanged, fallback not called.
    let err = rt
        .block_on(desk.route.ask(Route {
            key: "a".into(),
            arg: "fail".into(),
            fail_after: false,
            panic_fallback: false,
        }))
        .unwrap();
    assert!(matches!(err, Err(CallError::Failed(_))));
    let err = rt
        .block_on(desk.route.ask(Route {
            key: "a".into(),
            arg: "panic".into(),
            fail_after: false,
            panic_fallback: false,
        }))
        .unwrap();
    assert!(matches!(err, Err(CallError::Crashed(_))));
    assert_eq!(called.load(Ordering::SeqCst), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 5);
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn async_gone_while_running_queued_and_failed_mount() {
    let rt = Runtime::stepped(2);
    let called = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let fail_mount = Arc::new(AtomicBool::new(false));
    let (_, desk) = rt
        .add(
            Desk {
                called: called.clone(),
                dropped: dropped.clone(),
                fail_mount: fail_mount.clone(),
            },
            "d",
        )
        .unwrap();

    rt.block_on(desk.add.ask(Add("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);

    // A timeout while the worker is already running must also suppress the fallback.
    let expired = desk.route.ask_timeout(
        Route {
            key: "a".into(),
            arg: "wait".into(),
            fail_after: false,
            panic_fallback: false,
        },
        Duration::from_millis(10),
    );
    rt.run_until_settled(1_000);
    rt.advance_by(Duration::from_millis(20), 1_000);
    assert_eq!(rt.block_on(expired).unwrap(), Err(CallError::Deadline));
    rt.block_on(desk.remove.ask(Remove("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    assert_eq!(called.load(Ordering::SeqCst), 0);
    rt.block_on(desk.add.ask(Add("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);

    // First request blocks inside `on_work` waiting on `gate` (unserved), second waits in `a`'s queue.
    let running = desk.route.ask(Route {
        key: "a".into(),
        arg: "wait".into(),
        fail_after: false,
        panic_fallback: false,
    });
    let queued = desk.route.ask(Route {
        key: "a".into(),
        arg: "second".into(),
        fail_after: false,
        panic_fallback: false,
    });
    let timed = desk.route.ask_timeout(
        Route {
            key: "a".into(),
            arg: "third".into(),
            fail_after: false,
            panic_fallback: false,
        },
        Duration::from_millis(10),
    );
    rt.run_until_settled(1_000);

    // Deadline passes through as `Deadline`, not fallback.
    rt.advance_by(Duration::from_millis(20), 1_000);
    assert!(matches!(rt.block_on(timed).unwrap(), Err(CallError::Deadline)));
    assert_eq!(called.load(Ordering::SeqCst), 0);

    // Removing `a` ends both the running handler (`stopped_answer`) and the queued one (`drain_fail`).
    rt.block_on(desk.remove.ask(Remove("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    assert_eq!(rt.block_on(running).unwrap().unwrap(), Err("closed:a".into()));
    assert_eq!(rt.block_on(queued).unwrap().unwrap(), Err("closed:a".into()));
    assert_eq!(called.load(Ordering::SeqCst), 2);

    // Member whose mount fails: request waits during mount, then settles via `settle_unserved` into fallback.
    fail_mount.store(true, Ordering::SeqCst);
    let _ = desk.add.try_send(Add("b".into()));
    let pending = desk.route.ask(Route {
        key: "b".into(),
        arg: "hi".into(),
        fail_after: false,
        panic_fallback: false,
    });
    rt.run_until_settled(2_000);
    assert_eq!(rt.block_on(pending).unwrap().unwrap(), Err("closed:b".into()));
    assert_eq!(called.load(Ordering::SeqCst), 3);

    assert_eq!(rt.check_invariants(), Vec::<String>::new());
}

#[test]
fn fallback_panic_is_caught_both_sync_and_async() {
    let rt = Runtime::stepped(3);
    let called = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let (_, desk) = rt
        .add(
            Desk {
                called: called.clone(),
                dropped: dropped.clone(),
                fail_mount: Arc::new(AtomicBool::new(false)),
            },
            "d",
        )
        .unwrap();

    // Sync fallback panic on missing member: answered Crashed, runtime healthy.
    let res = rt
        .block_on(desk.route.ask(Route {
            key: "ghost".into(),
            arg: "x".into(),
            fail_after: false,
            panic_fallback: true,
        }))
        .unwrap();
    assert!(matches!(res, Err(CallError::Crashed(ref s)) if s.contains("fallback boom")));

    assert_eq!(desk.counter.get().unwrap(), Some(Counter(1)));

    // Async fallback panic during teardown: settling thread is not hurt, runtime stays healthy.
    rt.block_on(desk.add.ask(Add("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    let in_flight = desk.route.ask(Route {
        key: "a".into(),
        arg: "wait".into(),
        fail_after: false,
        panic_fallback: true,
    });
    rt.run_until_settled(1_000);
    rt.block_on(desk.remove.ask(Remove("a".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    let res = rt.block_on(in_flight).unwrap();
    assert!(matches!(res, Err(CallError::Crashed(ref s)) if s.contains("fallback boom")));

    // Runtime still works normally after both fallback panics.
    rt.block_on(desk.add.ask(Add("ok".into()))).unwrap().unwrap();
    rt.run_until_settled(1_000);
    let ans = rt
        .block_on(desk.route.ask(Route {
            key: "ok".into(),
            arg: "alive".into(),
            fail_after: false,
            panic_fallback: false,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(ans, Ok("done:alive".into()));
    assert_eq!(rt.check_invariants(), Vec::<String>::new());
}

#[test]
fn to_slot_hand_on_and_multi_hop_chain() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "ifgone/Outer@1", key = (), reply = String)]
    struct Outer(String);
    #[derive(Debug, Clone, Message)]
    #[message(name = "ifgone/Mid@1", key = (), reply = String)]
    struct Mid(String);
    #[derive(Debug, Clone, Message)]
    #[message(name = "ifgone/Leaf@1", key = (), reply = String)]
    struct Leaf(String);

    struct LeafPlugin;
    impl Plugin for LeafPlugin {
        type Face = To<Leaf>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Leaf>, SetupError> {
            let leaf = s.message::<Leaf>(());
            s.actor(|m: In<Leaf>| Reply(format!("leaf:{}", m.into_inner().0)), leaf);
            Ok(leaf)
        }
    }

    struct MidPlugin(To<Leaf>);
    impl Plugin for MidPlugin {
        type Face = To<Mid>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Mid>, SetupError> {
            let mid = s.message::<Mid>(());
            s.actor(
                |m: In<Mid>, leaf: To<Leaf>| -> Result<HandedOn<String>, HandlerErr> {
                    let (Mid(x), asker) = m.into_parts();
                    leaf.hand_on(Leaf(x), asker.if_gone(|| "mid-caught-leaf".into()))
                },
                (mid, self.0),
            );
            Ok(mid)
        }
    }

    struct OuterPlugin(To<Mid>);
    impl Plugin for OuterPlugin {
        type Face = To<Outer>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Outer>, SetupError> {
            let outer = s.message::<Outer>(());
            s.actor(
                |m: In<Outer>, mid: To<Mid>| -> Result<HandedOn<String>, HandlerErr> {
                    let (Outer(x), asker) = m.into_parts();
                    mid.hand_on(Mid(x), asker.if_gone(|| "outer-caught-mid".into()))
                },
                (outer, self.0),
            );
            Ok(outer)
        }
    }

    let rt = Runtime::stepped(4);
    let (h_leaf, leaf) = rt.add(LeafPlugin, ()).unwrap();
    let (h_mid, mid) = rt.add(MidPlugin(leaf), ()).unwrap();
    let (_h_outer, outer) = rt.add(OuterPlugin(mid), ()).unwrap();

    assert_eq!(rt.block_on(outer.ask(Outer("1".into()))).unwrap().unwrap(), "leaf:1");

    // Remove leaf: mid's `if_gone` answers; outer's `if_gone` is not triggered.
    h_leaf.remove();
    rt.run_until_settled(1_000);
    assert_eq!(
        rt.block_on(outer.ask(Outer("2".into()))).unwrap().unwrap(),
        "mid-caught-leaf"
    );

    // Remove mid: outer's `if_gone` answers.
    h_mid.remove();
    rt.run_until_settled(1_000);
    assert_eq!(
        rt.block_on(outer.ask(Outer("3".into()))).unwrap().unwrap(),
        "outer-caught-mid"
    );
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn a_missing_target_still_requires_this_requests_asker() {
    struct Router;
    impl Plugin for Router {
        type Face = To<Route>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let route = s.message::<Route>(());
            let workers = s.to_family::<Work>();
            let mut saved = None;
            s.actor(
                move |m: In<Route>, workers: ToFamily<Work>| {
                    let (req, asker) = m.into_parts();
                    let Some(previous) = saved.replace(asker) else {
                        return Ok(HandedOn::answer(Ok("first".into())));
                    };
                    workers.hand_on(req.key, Work(req.arg), previous.if_gone(|| Ok("wrong request".into())))
                },
                (route, workers),
            );
            Ok(route)
        }
    }
    let rt = Runtime::stepped(4);
    let (_, route) = rt.add(Router, ()).unwrap();
    let request = Route {
        key: "absent".into(),
        arg: String::new(),
        fail_after: false,
        panic_fallback: false,
    };
    assert_eq!(rt.block_on(route.ask(request.clone())).unwrap(), Ok(Ok("first".into())));
    assert!(matches!(
        rt.block_on(route.ask(request)).unwrap(),
        Err(CallError::Failed(_))
    ));
}
