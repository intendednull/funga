//! Core runtime contracts: `In<T>` field access, pass diamond and chain ordering, handler group
//! cross-type ordering and batching, stopping suspended actors, panic catching, bounded mailbox
//! overload, and deterministic stepped replay.
use funga_stroma::{
    Batch, CallError, In, Key, Local, Message, Out, PassMode, Plugin, Read, Reply, Runtime, Setup, SetupError, State,
    TestRuntime, To, Watch, local_default,
};
use funga_stroma_core::chan::request::Overload;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::Visibility;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(reply = String)]
struct SaveReq {
    key: String,
    value: String,
}

fn save_echo(req: In<SaveReq>) -> Reply<String> {
    let via_deref = format!("{}={}", req.key, req.value);
    let owned = req.into_inner();
    assert_eq!(via_deref, format!("{}={}", owned.key, owned.value));
    Reply(via_deref)
}

struct SaveEchoPlugin;
impl Plugin for SaveEchoPlugin {
    type Face = To<SaveReq>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<SaveReq>, SetupError> {
        let save = s.message::<SaveReq>(&key);
        s.actor(save_echo, (save,));
        Ok(save)
    }
}

#[test]
fn in_value_field_is_not_shadowed_by_method() {
    let rt = TestRuntime::new(1);
    let (_h, save) = rt.add(SaveEchoPlugin, "s1").expect("mount");
    let got = rt
        .block_on(save.ask(SaveReq {
            key: "k".into(),
            value: "secret".into(),
        }))
        .unwrap()
        .expect("ask");
    assert_eq!(got, "k=secret");
    assert!(rt.check_invariants().is_empty());
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct ValX(u32);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct ValA(u32);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct ValA2(u32);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct ValB(u32);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
struct JoinOut {
    a2: u32,
    b: u32,
    runs: u32,
    mismatches: u32,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(reply = u32)]
struct SetX(u32);

fn set_x(m: In<SetX>) -> (Out<ValX>, Reply<u32>) {
    (Out(ValX(m.0)), Reply(m.0))
}
fn stage_a(x: Watch<ValX>) -> Out<ValA> {
    ValA(x.0 * 10)
}
fn stage_a2(a: Watch<ValA>) -> Out<ValA2> {
    ValA2(a.0 + 1)
}
fn stage_b(x: Watch<ValX>) -> Out<ValB> {
    ValB(x.0 * 10 + 1)
}

#[derive(Default)]
struct JoinLocal {
    runs: u32,
    mismatches: u32,
}

fn stage_join(a2: Watch<ValA2>, b: Watch<ValB>, mut st: Local<JoinLocal>) -> Out<JoinOut> {
    st.runs += 1;
    if a2.0 != b.0 {
        st.mismatches += 1;
    }
    JoinOut {
        a2: a2.0,
        b: b.0,
        runs: st.runs,
        mismatches: st.mismatches,
    }
}

struct DiamondPlugin {
    chain_log: Arc<Mutex<Vec<u32>>>,
}
struct DiamondFace {
    set: To<SetX>,
    join: Read<JoinOut>,
}

impl Plugin for DiamondPlugin {
    type Face = DiamondFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<DiamondFace, SetupError> {
        let set = s.message::<SetX>(&key);
        let x = s.state::<ValX>(&key);
        let a = s.state::<ValA>(&key);
        let a2 = s.state::<ValA2>(&key);
        let b = s.state::<ValB>(&key);
        let join = s.state::<JoinOut>(&key);

        // Register in scrambled order to verify topological sorting.
        s.actor_to(stage_join, (a2, b, local_default::<JoinLocal>()), join);
        s.actor_to(stage_a2, (a,), a2);
        s.actor_to(stage_b, (x,), b);
        s.actor_to(stage_a, (x,), a);
        s.actor_to(set_x, (set,), x);

        // Register step 3, step 2, step 1 in reverse order, then order them with `s.chain`.
        let l1 = self.chain_log.clone();
        let l2 = self.chain_log.clone();
        let l3 = self.chain_log;
        let r3 = s.actor(
            move |_: Watch<ValX>| {
                l3.lock().unwrap().push(3);
            },
            (x,),
        );
        let r2 = s.actor(
            move |_: Watch<ValX>| {
                l2.lock().unwrap().push(2);
            },
            (x,),
        );
        let r1 = s.actor(
            move |_: Watch<ValX>| {
                l1.lock().unwrap().push(1);
            },
            (x,),
        );
        s.chain((r1, r2, r3));

        Ok(DiamondFace {
            set,
            join: join.read_only(),
        })
    }
}

#[test]
fn pass_diamond_chain_and_opt_out_control() {
    // With the pass enabled, the initial pass runs once on X=0 with no mismatches, then once per
    // input with matching (a2, b) and exact [1, 2, 3] chain order.
    let rt = TestRuntime::new(7);
    let chain_log = Arc::new(Mutex::new(Vec::new()));
    let (_h, face) = rt
        .add(
            DiamondPlugin {
                chain_log: chain_log.clone(),
            },
            "ok",
        )
        .expect("add");
    rt.run_until_idle(500);
    let j0 = face.join.get().unwrap().expect("initial join value");
    assert_eq!(
        (j0.a2, j0.b, j0.runs, j0.mismatches),
        (1, 1, 1, 0),
        "initial pass runs once cleanly"
    );
    for v in 1..=5u32 {
        let r = rt.block_on(face.set.ask(SetX(v))).unwrap().expect("set");
        assert_eq!(r, v);
        rt.run_until_idle(500);
        let j = face.join.get().unwrap().expect("join value");
        assert_eq!(j.a2, v * 10 + 1);
        assert_eq!(j.b, v * 10 + 1);
        assert_eq!(j.mismatches, 0, "pass sees no mismatches");
        assert_eq!(j.runs, v + 1, "pass runs join once per input after initial pass");
    }
    assert_eq!(
        *chain_log.lock().unwrap(),
        vec![1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3],
        "s.chain((r1, r2, r3)) enforces order"
    );

    // Negative control: with the pass disabled, join sees mismatches and runs more than once per input.
    let rt_bad = TestRuntime::new(7);
    let (_hb, bad) = rt_bad
        .add_with_mode(
            DiamondPlugin {
                chain_log: Arc::new(Mutex::new(Vec::new())),
            },
            "bad",
            PassMode::Disabled,
        )
        .expect("add bad");
    for v in 1..=5u32 {
        let _ = rt_bad.block_on(bad.set.ask(SetX(v))).unwrap().expect("set bad");
        rt_bad.run_until_idle(500);
    }
    let jb = bad.join.get().unwrap().expect("bad join");
    assert!(
        jb.mismatches > 0 && jb.runs > 5,
        "negative control without pass should observe mismatches and extra runs; got {jb:?}"
    );
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
struct OrdLog {
    items: Vec<String>,
    batch_calls: u32,
}
#[derive(Debug, Clone, PartialEq, Eq, Message)]
struct PushA(u32);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
struct PushB(u32);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
struct PushBatch(u32);

fn push_a(m: In<PushA>, log: &mut OrdLog) {
    log.items.push(format!("A:{}", m.0));
}
fn push_b(m: In<PushB>, log: &mut OrdLog) {
    log.items.push(format!("B:{}", m.0));
}
fn push_batch(msgs: Batch<PushBatch>, log: &mut OrdLog) {
    log.batch_calls += 1;
    for m in msgs {
        log.items.push(format!("BATCH:{}", m.0));
    }
}

struct OrdPlugin;
struct OrdFace {
    log: Read<OrdLog>,
    a: To<PushA>,
    b: To<PushB>,
    batch: To<PushBatch>,
}
impl Plugin for OrdPlugin {
    type Face = OrdFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<OrdFace, SetupError> {
        let log = s.state::<OrdLog>(&key);
        let a = s.message::<PushA>(&key);
        let b = s.message::<PushB>(&key);
        let batch = s.message::<PushBatch>(&key);
        s.group(log).on(a, push_a).on(b, push_b).on(batch, push_batch);
        Ok(OrdFace {
            log: log.read_only(),
            a,
            b,
            batch,
        })
    }
}

#[test]
fn group_preserves_cross_type_order_and_commits_batch_once() {
    let rt = TestRuntime::new(3);
    let (_h, face) = rt.add(OrdPlugin, "ord").expect("add");
    let init = face.log.get().unwrap().expect("initial state readable");
    assert!(init.items.is_empty());

    // Queue interleaved messages across types before stepping the runtime.
    face.a.try_send(PushA(1)).unwrap();
    face.b.try_send(PushB(2)).unwrap();
    face.a.try_send(PushA(3)).unwrap();
    face.b.try_send(PushB(4)).unwrap();
    rt.run_until_idle(200);
    let after_ab = face.log.get().unwrap().unwrap();
    assert_eq!(after_ab.items, vec!["A:1", "B:2", "A:3", "B:4"]);

    // Queue four batch messages before stepping: drained in one handler call, published once.
    let ver_before = face.log.meta().unwrap().version;
    for i in 10..14u32 {
        face.batch.try_send(PushBatch(i)).unwrap();
    }
    rt.run_until_idle(200);
    let after_batch = face.log.get().unwrap().unwrap();
    let ver_after = face.log.meta().unwrap().version;
    assert_eq!(
        after_batch.batch_calls, 1,
        "Batch<M> drains all waiting messages in one call"
    );
    assert_eq!(ver_after, ver_before + 1, "Batch<M> publishes state once at the end");
    assert_eq!(
        after_batch.items,
        vec![
            "A:1", "B:2", "A:3", "B:4", "BATCH:10", "BATCH:11", "BATCH:12", "BATCH:13"
        ]
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fault/SlowNative@1", reply = u32)]
struct SlowNative(u32);

async fn slow_native_handler(req: In<SlowNative>) -> Reply<u32> {
    let _ = funga_stroma::sleep(Duration::from_secs(5)).await;
    Reply(req.0 * 2)
}

struct SlowNativePlugin;
impl Plugin for SlowNativePlugin {
    type Face = To<SlowNative>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<SlowNative>, SetupError> {
        let req = s.message::<SlowNative>(&key);
        s.actor(slow_native_handler, (req,));
        Ok(req)
    }
}

#[test]
fn stopping_actor_mid_await_cancels_caller_cleanly() {
    let rt = TestRuntime::new(404);
    let (h, slow) = rt.add(SlowNativePlugin, "sn").expect("mount");
    let fut = slow.ask(SlowNative(21));
    rt.run_ready(50);
    // Actor is suspended inside sleep(5s); remove it mid-await.
    rt.remove(h);
    rt.advance();
    let res = rt.block_on(fut).expect("future resolved");
    assert_eq!(res, Err(CallError::Stopped));
    assert!(rt.check_invariants().is_empty());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fault/AsyncPanic@1", reply = u32)]
enum AsyncPanicCmd {
    BeforeAwait,
    AfterAwait,
    Ok(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "fault/SyncPanic@1", reply = u32)]
enum SyncPanicCmd {
    Boom,
    Ok(u32),
}

async fn panicking_async_handler(req: In<AsyncPanicCmd>) -> Reply<u32> {
    match *req {
        AsyncPanicCmd::BeforeAwait => panic!("async-boom-before-await"),
        AsyncPanicCmd::AfterAwait => {
            let _ = funga_stroma::sleep(Duration::from_millis(2)).await;
            panic!("async-boom-after-await");
        }
        AsyncPanicCmd::Ok(v) => {
            let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
            Reply(v * 2)
        }
    }
}

fn panicking_sync_handler(req: In<SyncPanicCmd>) -> Reply<u32> {
    match *req {
        SyncPanicCmd::Boom => panic!("sync-boom"),
        SyncPanicCmd::Ok(v) => Reply(v * 3),
    }
}

struct PanicSymmetryFace {
    async_req: To<AsyncPanicCmd>,
    sync_req: To<SyncPanicCmd>,
}

struct PanicSymmetryPlugin;
impl Plugin for PanicSymmetryPlugin {
    type Face = PanicSymmetryFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<PanicSymmetryFace, SetupError> {
        let async_req = s.message::<AsyncPanicCmd>(&key);
        let sync_req = s.message::<SyncPanicCmd>(&key);
        s.actor(panicking_async_handler, (async_req,));
        s.actor(panicking_sync_handler, (sync_req,));
        Ok(PanicSymmetryFace { async_req, sync_req })
    }
}

#[test]
fn sync_and_async_handler_panics_are_caught_and_keep_worker_alive() {
    // Use a single native worker so an uncaught panic would stop all subsequent calls.
    let app = Runtime::builder().native_workers(1).module_workers(0).build();
    let (h, face) = app.add(PanicSymmetryPlugin, "sym").expect("mount PanicSymmetryPlugin");

    let err1 = app
        .block_on(face.async_req.ask(AsyncPanicCmd::BeforeAwait))
        .expect("rt")
        .expect_err("async before-await panic returns CallError::Crashed");
    assert!(
        matches!(err1, CallError::Crashed(ref msg) if msg.contains("async-boom-before-await")),
        "expected CallError::Crashed(async-boom-before-await), got {err1:?}"
    );

    let err2 = app
        .block_on(face.async_req.ask(AsyncPanicCmd::AfterAwait))
        .expect("rt")
        .expect_err("async after-await panic returns CallError::Crashed");
    assert!(
        matches!(err2, CallError::Crashed(ref msg) if msg.contains("async-boom-after-await")),
        "expected CallError::Crashed(async-boom-after-await), got {err2:?}"
    );

    let ok_async = app
        .block_on(face.async_req.ask(AsyncPanicCmd::Ok(21)))
        .expect("rt")
        .expect("async actor and single worker remain alive after panics");
    assert_eq!(ok_async, 42);

    let err3 = app
        .block_on(face.sync_req.ask(SyncPanicCmd::Boom))
        .expect("rt")
        .expect_err("sync panic returns CallError::Crashed");
    assert!(
        matches!(err3, CallError::Crashed(ref msg) if msg.contains("sync-boom")),
        "expected CallError::Crashed(sync-boom), got {err3:?}"
    );
    let ok_sync = app
        .block_on(face.sync_req.ask(SyncPanicCmd::Ok(14)))
        .expect("rt")
        .expect("sync actor and single worker remain alive after panic");
    assert_eq!(ok_sync, 42);

    assert_eq!(app.host_system().ledger.outstanding(), 0);
    h.remove();
    assert!(app.check_invariants().is_empty());
    app.shutdown();
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "flood/Ping@1", reply = u32)]
struct FloodPing(u32);

#[test]
fn bounded_mailbox_flood_returns_full_without_hiding() {
    let rt = TestRuntime::new(99);
    let bounded = rt.host_system().request_in::<FloodPing>(
        rt.host_system().root,
        Visibility::Exported,
        Key::from("tiny"),
        2,
        Overload::TellSender,
    );
    let rx1 = bounded.call(FloodPing(1)).expect("msg 1 fits in cap=2");
    let rx2 = bounded.call(FloodPing(2)).expect("msg 2 fits in cap=2");
    let err3 = match bounded.call(FloodPing(3)) {
        Ok(_) => panic!("msg 3 must overflow cap=2"),
        Err(e) => e,
    };
    assert_eq!(err3, CallError::Full, "bounded mailbox flood reports CallError::Full");
    assert_eq!(bounded.try_send(FloodPing(4)), Err(CallError::Full));
    drop((rx1, rx2));
    rt.run_until_idle(50);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "det/Log@1")]
struct DetLog(Vec<String>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "det/Step@1", reply = u32)]
struct DetStep {
    tag: String,
    delay_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "det/Record@1")]
struct DetRecord(String);

async fn det_worker(req: In<DetStep>, out: To<DetRecord>) -> Reply<u32> {
    let _ = funga_stroma::sleep(Duration::from_millis(req.delay_ms)).await;
    let _ = out.try_send(DetRecord(req.tag.clone()));
    Reply(req.delay_ms as u32)
}

fn on_det_record(m: In<DetRecord>, log: &mut DetLog) {
    log.0.push(m.0.clone());
}

struct DetPlugin;
struct DetFace {
    step_a: To<DetStep>,
    step_b: To<DetStep>,
    log: Read<DetLog>,
}
impl Plugin for DetPlugin {
    type Face = DetFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<DetFace, SetupError> {
        let log = s.state::<DetLog>(&key);
        let rec = s.message::<DetRecord>(&key);
        s.group(log).on(rec, on_det_record);

        let step_a = s.message::<DetStep>(Key::from(format!("{key}/a")));
        let step_b = s.message::<DetStep>(Key::from(format!("{key}/b")));
        s.actor(det_worker, (step_a, rec));
        s.actor(det_worker, (step_b, rec));
        Ok(DetFace {
            step_a,
            step_b,
            log: log.read_only(),
        })
    }
}

fn run_deterministic_scenario(seed: u64) -> (Vec<String>, u64, Vec<usize>) {
    let rt = TestRuntime::new(seed);
    let t0 = rt.now().0;
    rt.enable_trace(true);
    let (_h, f) = rt.add(DetPlugin, "sim").expect("mount det");
    let _ = f.step_a.try_send(DetStep {
        tag: "slow-50ms".into(),
        delay_ms: 50,
    });
    let _ = f.step_b.try_send(DetStep {
        tag: "fast-10ms".into(),
        delay_ms: 10,
    });
    let _ = f.step_a.try_send(DetStep {
        tag: "after-slow-5ms".into(),
        delay_ms: 5,
    });
    let _ = f.step_b.try_send(DetStep {
        tag: "mid-20ms".into(),
        delay_ms: 20,
    });
    rt.run_until_idle(1000);
    let log = f.log.get().unwrap().unwrap().0;
    let elapsed_ns = rt.now().0.saturating_sub(t0);
    let trace = rt.trace();
    (log, elapsed_ns, trace)
}

#[test]
fn stepped_runtime_replays_identical_trace_and_virtual_time() {
    let (log1, now1, trace1) = run_deterministic_scenario(2026);
    let (log2, now2, trace2) = run_deterministic_scenario(2026);
    assert_eq!(log1, vec!["fast-10ms", "mid-20ms", "slow-50ms", "after-slow-5ms"]);
    assert_eq!(log1, log2, "seeded stepped runtime produces identical event ordering");
    assert_eq!(
        now1, now2,
        "seeded stepped runtime produces identical virtual clock time"
    );
    assert_eq!(
        trace1, trace2,
        "seeded stepped runtime produces identical execution trace"
    );
    assert_eq!(now1, 55_000_000, "virtual clock advances to 55ms");
}
