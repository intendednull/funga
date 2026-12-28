//! Native scheduler and resolved-target behaviour:
//! - Bounded drain so a self-sending actor yields its worker on real and stepped runtimes.
//! - Unplaceable actors, periodic timers, and named timers return errors instead of being dropped.
//! - `LongWork` pool routing and stepped determinism.
//! - Resolved-target fast-path gone errors, reservation caps, and bounded removed-target cache.
//! - Nested runtime isolation inside a native handler.
//! - Shutdown under load and large ready-actor bursts.
use funga_stroma::{
    CallError, Config, In, Key, Local, LongWork, Message, Plugin, Reply, Runtime, Setup, SetupError, TestRuntime, To,
    local_default,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn wait_until(what: &str, bound: Duration, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < bound, "timed out after {bound:?} waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[derive(Debug, Clone, Message)]
#[message(name = "sched/Tick@1")]
struct Tick(u64);
#[derive(Debug, Clone, Message)]
#[message(name = "sched/Ping@1")]
struct Ping(u64);
#[derive(Debug, Clone, Message)]
#[message(name = "sched/Pong@1")]
struct Pong(u64);
#[derive(Debug, Clone, Message)]
#[message(name = "sched/Ask@1", reply = String)]
struct WhereAmI;

#[derive(Default)]
struct Counters {
    ticks: AtomicU64,
    round_trips: AtomicU64,
    stop: AtomicBool,
}

/// Sends itself its next piece of work until told to stop.
fn on_tick(m: In<Tick>, me: To<Tick>, c: Config<Arc<Counters>>) {
    c.ticks.fetch_add(1, Ordering::Relaxed);
    if !c.stop.load(Ordering::Relaxed) {
        let _ = me.try_send(Tick(m.0.wrapping_add(1)));
    }
}

struct SelfSender(Arc<Counters>);
impl Plugin for SelfSender {
    type Face = To<Tick>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Tick>, SetupError> {
        let tick = s.private_message::<Tick>(format!("tick{key}").as_str());
        s.actor(on_tick, (tick, tick, self.0));
        Ok(tick)
    }
}

fn on_ping(m: In<Ping>, back: To<Pong>) {
    let _ = back.try_send(Pong(m.0));
}
fn on_pong(m: In<Pong>, ping: To<Ping>, c: Config<Arc<Counters>>) {
    c.round_trips.fetch_add(1, Ordering::Relaxed);
    if !c.stop.load(Ordering::Relaxed) {
        let _ = ping.try_send(Ping(m.0.wrapping_add(1)));
    }
}

struct Pairs(usize, Arc<Counters>);
impl Plugin for Pairs {
    type Face = Vec<To<Pong>>;
    fn build(self, key: Key, s: &mut Setup) -> Result<Vec<To<Pong>>, SetupError> {
        let mut kick = Vec::new();
        for i in 0..self.0 {
            let k = format!("pp{key}/{i}");
            let ping = s.private_message::<Ping>(k.as_str());
            let pong = s.private_message::<Pong>(k.as_str());
            s.actor(on_ping, (ping, pong));
            s.actor(on_pong, (pong, ping, self.1.clone()));
            kick.push(pong);
        }
        Ok(kick)
    }
}

fn on_where(_m: In<WhereAmI>) -> Reply<String> {
    Reply(std::thread::current().name().unwrap_or("?").to_string())
}
struct Where;
impl Plugin for Where {
    type Face = To<WhereAmI>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<WhereAmI>, SetupError> {
        let w = s.private_message::<WhereAmI>(format!("where{key}").as_str());
        s.actor(on_where, w);
        Ok(w)
    }
}

#[test]
fn self_sending_actor_yields_its_only_worker() {
    // One native worker: without bounded drain, the self-sender holds the worker and the pair starves.
    let rt = Runtime::builder().native_workers(1).module_workers(0).build();
    let c = Arc::new(Counters::default());
    let (_h1, tick) = rt.add(SelfSender(c.clone()), "s").expect("self-sender");
    let (_h2, kick) = rt.add(Pairs(1, c.clone()), "p").expect("pair");
    tick.try_send(Tick(0)).expect("start self-sender");
    wait_until("the self-sender to start", Duration::from_secs(10), || {
        c.ticks.load(Ordering::Relaxed) > 1000
    });
    for k in &kick {
        k.try_send(Pong(0)).expect("start pair");
    }
    wait_until(
        "the pair to make progress beside the self-sender",
        Duration::from_secs(20),
        || c.round_trips.load(Ordering::Relaxed) >= 1000,
    );
    assert!(c.ticks.load(Ordering::Relaxed) > 1000);
    c.stop.store(true, Ordering::Relaxed);
    rt.shutdown();
}

#[test]
fn self_sending_actor_ends_every_stepped_step() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = TestRuntime::new(7);
        let c = Arc::new(Counters::default());
        let (_h1, tick) = rt.add(SelfSender(c.clone()), "s").expect("self-sender");
        let (_h2, kick) = rt.add(Pairs(1, c.clone()), "p").expect("pair");
        let _ = tick.try_send(Tick(0));
        for k in &kick {
            let _ = k.try_send(Pong(0));
        }
        let steps = rt.run_ready(2_000);
        let _ = tx.send((
            steps,
            c.ticks.load(Ordering::Relaxed),
            c.round_trips.load(Ordering::Relaxed),
        ));
        c.stop.store(true, Ordering::Relaxed);
    });
    let (steps, ticks, rts) = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("stepped step never ended: native actor held its worker");
    assert!(steps > 0 && ticks > 0, "steps={steps} ticks={ticks}");
    assert!(
        rts > 0,
        "the pair never ran beside the self-sender on the stepped runtime (ticks={ticks})"
    );
}

#[test]
fn work_that_cannot_be_placed_returns_error_to_caller() {
    let rt = Runtime::builder().native_workers(0).module_workers(0).build();
    let c = Arc::new(Counters::default());
    match rt.add(SelfSender(c), "plain") {
        Ok(_) => panic!("an actor with nowhere to run was accepted"),
        Err(e) => {
            let s = format!("{e:?}");
            assert!(s.contains("cannot be placed"), "error does not say what failed: {s}");
        }
    }
    match rt.add(LongWork(Where), "long") {
        Ok(_) => panic!("long work with no pool and no native workers was accepted"),
        Err(e) => assert!(format!("{e:?}").contains("cannot be placed")),
    }
    rt.shutdown();
}

#[test]
fn periodic_work_that_cannot_be_placed_fails_setup() {
    struct EveryOnly;
    impl Plugin for EveryOnly {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let to = s.message::<Tick>("every-only");
            s.every(Duration::from_millis(10), to, Tick(0));
            Ok(())
        }
    }
    struct PerKeyOnly;
    impl Plugin for PerKeyOnly {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.for_every_key::<Tick>(|_key, _s| {});
            Ok(())
        }
    }
    let rt = Runtime::builder().native_workers(0).module_workers(0).build();
    match rt.add(EveryOnly, "ev") {
        Ok(_) => panic!("every with nowhere to run was accepted"),
        Err(e) => assert!(format!("{e:?}").contains("cannot be placed"), "{e:?}"),
    }
    match rt.add(PerKeyOnly, "pk") {
        Ok(_) => panic!("for_every_key with nowhere to run was accepted"),
        Err(e) => assert!(format!("{e:?}").contains("cannot be placed"), "{e:?}"),
    }
    rt.shutdown();
}

#[test]
fn named_timer_that_cannot_be_placed_leaves_no_entry() {
    struct Target;
    impl Plugin for Target {
        type Face = To<Tick>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            Ok(s.message::<Tick>("ghost-target"))
        }
    }
    let rt = Runtime::builder().native_workers(0).module_workers(0).build();
    let (_h, to) = rt.add(Target, ()).expect("a plugin with no actors needs no workers");
    let armed = rt
        .block_on(async move { funga_stroma::after("ghost", Duration::from_millis(50), to, Tick(1)) })
        .expect("runtime");
    assert!(
        matches!(armed, Err(CallError::Failed(_))),
        "an unplaceable timer returns an error: {armed:?}"
    );
    let cancelled = rt
        .block_on(async { funga_stroma::cancel_timer("ghost") })
        .expect("runtime");
    assert_eq!(cancelled, Ok(false), "a timer that never started was reported armed");
    rt.shutdown();
}

fn where_on(rt: &Runtime, w: To<WhereAmI>) -> String {
    rt.block_on(w.ask(WhereAmI))
        .expect("runtime")
        .expect("long-work actor answered")
}

#[test]
fn long_work_runs_on_pool_when_configured_and_inline_otherwise() {
    let with_pool = Runtime::builder()
        .native_workers(2)
        .module_workers(0)
        .long_work_workers(1)
        .build();
    let (_h, w) = with_pool.add(LongWork(Where), "a").expect("LongWork with a pool");
    let (_h2, plain) = with_pool.add(Where, "b").expect("plain");
    assert!(
        where_on(&with_pool, w).starts_with("sched-long"),
        "LongWork did not run on the long pool"
    );
    assert!(
        where_on(&with_pool, plain).starts_with("sched-native"),
        "plain actor ran off the native workers"
    );
    with_pool.shutdown();

    let no_pool = Runtime::builder().native_workers(2).module_workers(0).build();
    let (_h, w) = no_pool.add(LongWork(Where), "a").expect("LongWork with no pool");
    assert!(
        where_on(&no_pool, w).starts_with("sched-native"),
        "LongWork with no pool runs as an ordinary actor"
    );
    no_pool.shutdown();
}

#[test]
fn long_work_on_stepped_runtime_produces_identical_trace() {
    fn trace(long: bool) -> String {
        let rt = TestRuntime::new(11);
        rt.enable_trace(true);
        let c = Arc::new(Counters::default());
        let kick = if long {
            rt.add(LongWork(Pairs(4, c.clone())), "p").expect("pairs as LongWork").1
        } else {
            rt.add(Pairs(4, c.clone()), "p").expect("pairs").1
        };
        for k in &kick {
            let _ = k.try_send(Pong(0));
        }
        rt.run_ready(3_000);
        c.stop.store(true, Ordering::Relaxed);
        rt.run_until_idle(10_000);
        rt.trace_jsonl()
    }
    let a = trace(false);
    assert!(!a.is_empty());
    assert_eq!(a, trace(false), "stepped runtime not deterministic");
    assert_eq!(a, trace(true), "LongWork changed what the stepped runtime does");
}

#[derive(Debug, Clone, Message)]
#[message(name = "sched/Kick@1")]
struct Kick(u32);
#[derive(Debug, Clone, Message)]
#[message(name = "sched/Sink@1")]
struct SinkMsg(u32);

type SendLog = Arc<Mutex<Vec<Result<(), CallError>>>>;

fn on_kick(m: In<Kick>, target: To<SinkMsg>, out: Config<SendLog>) {
    let mut v = Vec::new();
    for i in 0..m.0 {
        v.push(target.try_send(SinkMsg(i)));
    }
    if let Ok(mut g) = out.lock() {
        g.extend(v);
    }
}
fn on_sink(_m: In<SinkMsg>, seen: Config<Arc<AtomicU64>>) {
    seen.fetch_add(1, Ordering::Relaxed);
}

struct Target(Arc<AtomicU64>);
impl Plugin for Target {
    type Face = To<SinkMsg>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<SinkMsg>, SetupError> {
        let t = s.message::<SinkMsg>(&key);
        s.actor(on_sink, (t, self.0));
        Ok(t)
    }
}
struct Sender(To<SinkMsg>, SendLog);
impl Plugin for Sender {
    type Face = To<Kick>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Kick>, SetupError> {
        let k = s.private_message::<Kick>(format!("kick{key}").as_str());
        s.actor(on_kick, (k, self.0, self.1));
        Ok(k)
    }
}

fn take(r: &SendLog) -> Vec<Result<(), CallError>> {
    r.lock().map(|mut g| std::mem::take(&mut *g)).unwrap_or_default()
}

#[test]
fn resolved_target_that_is_gone_fails_immediately() {
    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let seen = Arc::new(AtomicU64::new(0));
    let (h_t, t) = rt.add(Target(seen.clone()), "t").expect("target");
    let res: SendLog = Arc::default();
    let (_h_s, kick) = rt.add(Sender(t, res.clone()), "s").expect("sender");
    kick.try_send(Kick(1)).expect("kick");
    wait_until(
        "the first send (which resolves the target)",
        Duration::from_secs(10),
        || seen.load(Ordering::Relaxed) == 1,
    );
    assert!(take(&res).iter().all(|r| r.is_ok()));
    rt.remove(h_t);
    kick.try_send(Kick(1)).expect("kick");
    wait_until("the send to the removed target", Duration::from_secs(10), || {
        res.lock().map(|g| !g.is_empty()).unwrap_or(false)
    });
    let after = take(&res);
    assert!(
        matches!(after.first(), Some(Err(CallError::Gone(_)))),
        "send through resolved target to removed slot must fail with Gone, got {after:?}"
    );
    rt.shutdown();
}

#[test]
fn reservation_caps_hold_on_fast_path() {
    // Sending 40 one-way messages to a capacity-64 mailbox in one run: per-sender cap is 25% (16).
    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let seen = Arc::new(AtomicU64::new(0));
    let (_h_t, t) = rt.add(Target(seen.clone()), "t").expect("target");
    let res: SendLog = Arc::default();
    let (_h_s, kick) = rt.add(Sender(t, res.clone()), "s").expect("sender");
    kick.try_send(Kick(1)).expect("warm the resolved target");
    wait_until("warm-up send", Duration::from_secs(10), || {
        seen.load(Ordering::Relaxed) == 1
    });
    take(&res);
    kick.try_send(Kick(40)).expect("kick");
    wait_until("the 40 sends", Duration::from_secs(10), || {
        res.lock().map(|g| g.len() == 40).unwrap_or(false)
    });
    let r = take(&res);
    let ok = r.iter().filter(|x| x.is_ok()).count();
    let full = r.iter().filter(|x| matches!(x, Err(CallError::Full))).count();
    assert_eq!(
        (ok, full),
        (16, 24),
        "per-sender reservation cap not enforced on the fast path: {r:?}"
    );
    wait_until("the 16 accepted messages", Duration::from_secs(10), || {
        seen.load(Ordering::Relaxed) == 17
    });
    rt.shutdown();
}

#[derive(Debug, Clone, Message)]
#[message(name = "sched/Nest@1", reply = String)]
struct Nest;
#[derive(Debug, Clone, Message)]
#[message(name = "sched/Inner@1")]
struct InnerMsg;

#[derive(Default)]
struct InnerSeen {
    now_ns: AtomicU64,
    ran: AtomicBool,
    outer_send: Mutex<Option<Result<(), CallError>>>,
}

fn on_inner(_m: In<InnerMsg>, outer: Config<To<SinkMsg>>, seen: Config<Arc<InnerSeen>>) {
    seen.now_ns.store(funga_stroma::now_ns(), Ordering::SeqCst);
    seen.ran.store(true, Ordering::SeqCst);
    if let Ok(mut g) = seen.outer_send.lock() {
        *g = Some(outer.try_send(SinkMsg(0)));
    }
}
struct InnerPlugin(To<SinkMsg>, Arc<InnerSeen>);
impl Plugin for InnerPlugin {
    type Face = To<InnerMsg>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<InnerMsg>, SetupError> {
        let m = s.private_message::<InnerMsg>(format!("inner{key}").as_str());
        s.actor(on_inner, (m, self.0, self.1));
        Ok(m)
    }
}

fn on_nest(_m: In<Nest>, outer_target: To<SinkMsg>, seen: Config<Arc<InnerSeen>>) -> Reply<String> {
    let outer_now = funga_stroma::now_ns();
    let inner = TestRuntime::new(3);
    let face = match inner.add(InnerPlugin(outer_target, Arc::clone(&*seen)), "i") {
        Ok((_, f)) => f,
        Err(e) => return Reply(format!("inner add failed: {e:?}")),
    };
    let direct = face.try_send(InnerMsg);
    let entered = inner.block_on(async move { face.try_send(InnerMsg) });
    inner.run_until_idle(1_000);
    if !matches!(direct, Err(CallError::InvalidHandle)) {
        return Reply(format!(
            "send into inner runtime from outer handler was not refused: {direct:?}"
        ));
    }
    if !matches!(entered, Ok(Ok(()))) {
        return Reply(format!("send inside inner runtime failed: {entered:?}"));
    }
    let inner_clock = inner.block_on(async { funga_stroma::now_ns() }).unwrap_or(0);
    let after = funga_stroma::now_ns();
    Reply(format!("{outer_now} {after} {inner_clock}"))
}
struct Nester(To<SinkMsg>, Arc<InnerSeen>);
impl Plugin for Nester {
    type Face = To<Nest>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Nest>, SetupError> {
        let n = s.private_message::<Nest>(format!("nest{key}").as_str());
        s.actor(on_nest, (n, self.0, self.1));
        Ok(n)
    }
}

#[test]
fn inner_runtime_driven_inside_handler_never_sees_outer_one() {
    let outer = Runtime::builder().native_workers(2).module_workers(0).build();
    let seen_outer = Arc::new(AtomicU64::new(0));
    let (_h_t, t) = outer.add(Target(seen_outer.clone()), "t").expect("outer target");
    let res: SendLog = Arc::default();
    let (_h_s, kick) = outer.add(Sender(t, res), "s").expect("sender");
    kick.try_send(Kick(1)).expect("kick");
    wait_until("outer warm-up", Duration::from_secs(10), || {
        seen_outer.load(Ordering::Relaxed) == 1
    });
    // Wait until the outer clock is past the inner stepped runtime's virtual start (1 s) so the
    // two clocks cannot coincide.
    wait_until("outer clock past inner runtime start", Duration::from_secs(10), || {
        outer.monotonic_now_ns() > 2_000_000_000
    });
    let seen = Arc::new(InnerSeen::default());
    let (_h_n, nest) = outer.add(Nester(t, seen.clone()), "n").expect("nester");
    let r = outer.block_on(nest.ask(Nest)).expect("runtime").expect("nest answered");
    let mut it = r.split(' ').filter_map(|x| x.parse::<u64>().ok());
    let (outer_now, outer_after, inner_clock) =
        (it.next().unwrap_or(0), it.next().unwrap_or(0), it.next().unwrap_or(0));
    assert!(seen.ran.load(Ordering::SeqCst), "inner handler never ran ({r})");
    let inner_now = seen.now_ns.load(Ordering::SeqCst);
    assert!(outer_now >= 30_000_000, "outer clock {outer_now}");
    assert!(inner_clock < outer_now, "clocks must differ to distinguish them ({r})");
    assert_eq!(
        inner_now, inner_clock,
        "inner handler's clock is not the inner runtime's ({r})"
    );
    assert!(
        !(outer_now..=outer_after).contains(&inner_now),
        "inner handler saw the outer runtime's clock ({inner_now} within outer {outer_now}..{outer_after})"
    );
    assert!(
        outer_after >= outer_now,
        "outer clock not restored after inner runtime ran"
    );
    let sent = seen.outer_send.lock().ok().and_then(|g| g.clone());
    assert!(
        matches!(sent, Some(Err(CallError::InvalidHandle))),
        "outer handle used inside inner runtime must be refused, got {sent:?}"
    );
    assert_eq!(
        seen_outer.load(Ordering::Relaxed),
        1,
        "inner runtime delivered into outer runtime"
    );
    outer.shutdown();
}

#[test]
fn shutdown_under_load_stops_every_worker_thread() {
    let rt = Runtime::builder()
        .native_workers(4)
        .module_workers(0)
        .long_work_workers(2)
        .build();
    let c = Arc::new(Counters::default());
    let (_h, kick) = rt.add(Pairs(64, c.clone()), "p").expect("pairs");
    let (_h2, tick) = rt.add(LongWork(SelfSender(c.clone())), "s").expect("long self-sender");
    for k in &kick {
        k.try_send(Pong(0)).expect("kick");
    }
    tick.try_send(Tick(0)).expect("tick");
    wait_until("load", Duration::from_secs(10), || {
        c.round_trips.load(Ordering::Relaxed) > 10_000
    });
    let sched_threads = rt.host_sched().map(|s| s.live_threads()).unwrap_or(0);
    assert!(
        sched_threads >= 6,
        "expected native + long + timer threads, saw {sched_threads}"
    );
    rt.shutdown();
    wait_until(
        "every scheduler thread to exit after shutdown under load",
        Duration::from_secs(10),
        || rt.host_sched().map(|s| s.live_threads()).unwrap_or(0) == 0,
    );
}

#[derive(Debug, Clone, Message)]
#[message(name = "sched/One@1")]
struct One;
fn on_one(_m: In<One>, n: Config<Arc<AtomicU64>>, mut seen: Local<bool>) {
    if !*seen {
        *seen = true;
        n.fetch_add(1, Ordering::Relaxed);
    }
}
struct Many(usize, Arc<AtomicU64>);
impl Plugin for Many {
    type Face = Vec<To<One>>;
    fn build(self, key: Key, s: &mut Setup) -> Result<Vec<To<One>>, SetupError> {
        let mut v = Vec::with_capacity(self.0);
        for i in 0..self.0 {
            let m = s.private_message::<One>(format!("one{key}/{i}").as_str());
            s.actor(on_one, (m, self.1.clone(), local_default::<bool>()));
            v.push(m);
        }
        Ok(v)
    }
}

#[test]
fn burst_of_ready_actors_completes_and_unwinds_cleanly() {
    let n = 100_000usize;
    let rt = Runtime::builder().native_workers(4).module_workers(0).build();
    let done = Arc::new(AtomicU64::new(0));
    let (h, inboxes) = rt.add(Many(n, done.clone()), "m").expect("100k actors");
    let mut errs = 0usize;
    for to in &inboxes {
        if to.try_send(One).is_err() {
            errs += 1;
        }
    }
    assert_eq!(errs, 0, "sends refused in the burst");
    wait_until("100k actors to handle their message", Duration::from_secs(120), || {
        done.load(Ordering::Relaxed) == n as u64
    });
    rt.remove(h);
    assert!(rt.check_invariants().is_empty(), "{:?}", rt.check_invariants());
    rt.shutdown();
}

mod resolved_targets_cache {
    use funga_stroma_core::chan::request::{Mailbox, Overload};
    use funga_stroma_core::func::In;
    use funga_stroma_core::rt_test::test_rt;
    use funga_stroma_core::slot::{SlotCore, StateRef};
    use funga_stroma_core::turn::{MAX_TARGETS, Turn};
    use funga_stroma_core::{Status, System, Visibility};
    use std::sync::{Arc, Weak};

    #[derive(Debug)]
    pub struct Churn {
        _tok: Arc<()>,
    }
    #[derive(Debug, Clone, PartialEq)]
    pub struct ChurnState(pub Arc<()>);
    funga_stroma_core::kind!(request Churn, "sched/Churn@1", key = u32, reply = ());
    funga_stroma_core::kind!(state ChurnState, "sched/ChurnState@1", key = u32);

    const ROUNDS: u32 = 2_000;
    const QUEUED: usize = 3;

    #[test]
    fn removed_targets_cache_keeps_at_most_32_empty_records() {
        let (rt, mut ex) = test_rt(11);
        let sys = System::new(rt.clone());
        let sender = Turn::new(&sys);
        let (msg_tok, state_tok, owner_tok) = (Arc::new(()), Arc::new(()), Arc::new(()));
        let mut records: Vec<Weak<SlotCore>> = Vec::new();
        for i in 0..ROUNDS {
            let scope = sys.new_scope(sys.root, &format!("owner-{i}"), None);
            let target = sys.request_in::<Churn>(scope, Visibility::Exported, i, 64, Overload::TellSender);
            let st = sys.state_in::<ChurnState>(scope, Visibility::Exported, i);
            assert_eq!(st.init_once_seed(|| ChurnState(state_tok.clone())), Ok(true));
            let keep = owner_tok.clone();
            let _owner = sys
                .actor(&format!("owner-{i}"))
                .scope(scope)
                .spawn(
                    move |_m: In<Churn>| {
                        let _ = &keep;
                    },
                    (target.clone(),),
                )
                .expect("owner starts");
            ex.run_until_idle(1_000);
            assert_eq!(target.status(), Status::Ready);
            assert_eq!(
                sender.with_target(target.core.id, |c| c.id),
                Some(target.core.id),
                "resolved"
            );
            for _ in 0..QUEUED {
                target.call(Churn { _tok: msg_tok.clone() }).expect("queued");
            }
            assert_eq!(target.depth(), QUEUED);
            records.push(Arc::downgrade(&target.core));
            sys.remove_slot(&target.core, "target removed");
            let _ = ex.block_on(&rt, sys.stop_scope(scope, true, "owner removed"));
            sys.remove_scope(scope);
            drop((target, st));
            ex.run_until_idle(1_000);
        }
        let held: Vec<Arc<SlotCore>> = records.iter().filter_map(Weak::upgrade).collect();
        // Bounded: one sending actor keeps at most MAX_TARGETS (32) records.
        assert_eq!(MAX_TARGETS, 32);
        assert!(held.len() <= MAX_TARGETS, "{} records kept by one sender", held.len());
        assert!(
            !held.is_empty(),
            "the bound is what is measured: the sender's cache holds some"
        );
        // Each kept record is gone, has an empty mailbox and no state value, and releases its owner.
        for c in &held {
            assert!(matches!(c.status(), Status::Gone(_)), "{:?}", c.status());
            assert!(!c.callable_fast());
            let mb = c
                .chan
                .downcast_ref::<Arc<Mailbox<Churn, ()>>>()
                .expect("a request slot");
            assert_eq!(mb.depth(), 0, "a removed target's mailbox is emptied");
            assert!(StateRef::<ChurnState>::from_core(c.clone()).is_none(), "no state value");
        }
        assert_eq!(
            Arc::strong_count(&msg_tok),
            1,
            "a queued message outlived its removed target"
        );
        assert_eq!(
            Arc::strong_count(&state_tok),
            1,
            "a state value outlived its removed slot"
        );
        assert_eq!(
            Arc::strong_count(&owner_tok),
            1,
            "a removed target kept its owner alive"
        );
        let half = held.len() / 2;
        let ids: Vec<_> = held.iter().map(|c| c.id).collect();
        drop(held);
        for id in ids.iter().take(half) {
            assert!(sender.with_target(*id, |_| ()).is_none());
        }
        let after_use = records.iter().filter(|w| w.upgrade().is_some()).count();
        assert_eq!(
            after_use,
            ids.len().saturating_sub(half),
            "records the sender sent to again are dropped"
        );
        drop(sender);
        assert_eq!(
            records.iter().filter(|w| w.upgrade().is_some()).count(),
            0,
            "kept after the sender ended"
        );
    }
}
