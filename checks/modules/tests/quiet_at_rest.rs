//! A runtime at rest does nothing. Supervision gathers facts only while somebody reads them, and
//! acts on module crashes or slow calls on demand rather than polling on a timer.
use funga_stroma::facts::{ActorFactsState, HealthPing, HealthState, ModuleFactsState, SlotFactsState};
use funga_stroma::{
    CallError, Codec, Dep, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, StateKind,
    SupervisionCmd, To,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::{CoreFace, CorePlugins, HealthFace, SupervisionConfig, SupervisionFace};
use funga_stroma_host::manager::{Arrangement, Loaded};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// So long that nothing in these tests can have come from the clock.
const NEVER: Duration = Duration::from_secs(3_600);
const OFTEN: Duration = Duration::from_millis(10);

/// One real runtime at a time.
fn alone() -> parking_lot::MutexGuard<'static, ()> {
    static ONE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    ONE.lock()
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "waited for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

struct Rig {
    rt: Runtime,
    host: Host,
    sup: SupervisionFace,
    health: HealthFace,
}

impl Rig {
    /// `often`: how often facts are gathered and the heart beats while somebody reads.
    fn new(rt: Runtime, often: Duration, slow: Duration) -> Rig {
        let cfg = SupervisionConfig {
            slow_call_threshold: Some(slow),
            max_failures: 2,
            poll_interval: often,
        };
        let (_, core) = rt
            .add(
                CorePlugins::default().with_supervision(cfg).with_health_interval(often),
                (),
            )
            .unwrap();
        let CoreFace {
            loader,
            supervision,
            health,
            ..
        } = core;
        Rig {
            rt,
            host: loader.unwrap().host,
            sup: supervision.unwrap(),
            health: health.unwrap(),
        }
    }
    fn real(often: Duration, slow: Duration) -> Rig {
        Rig::new(
            Runtime::builder().native_workers(2).module_workers(2).build(),
            often,
            slow,
        )
    }
    fn load(&self, eng: &Arc<WtEngine>, name: &str) -> (Loaded, To<Do>) {
        self.load_with(eng, name, false)
    }
    /// `after_limit`: restart the module even when it was stopped for exceeding its wall-time limit.
    fn load_with(&self, eng: &Arc<WtEngine>, name: &str, after_limit: bool) -> (Loaded, To<Do>) {
        let opts = LoadOpts {
            name: Some(name.into()),
            restart: ModRestart {
                max: 10,
                base: Duration::from_millis(10),
                max_delay: Duration::from_millis(30),
                restart_on_limit: after_limit,
                ..Default::default()
            },
            ..Default::default()
        };
        let m = self
            .host
            .load(
                &module_tests::wasm("test-do"),
                eng,
                &Arrangement::for_runtime(&self.rt),
                opts,
            )
            .unwrap();
        self.running(&m);
        let (_, to) = self.rt.add(Teller(name.into()), name).unwrap();
        (m, to)
    }
    fn running(&self, m: &Loaded) {
        self.host
            .wait_status(&m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(20))
            .unwrap();
    }
    /// For half a second nothing happens in this runtime (waiting up to 10 s for it to settle).
    fn rests(&self, when: &str) {
        let all = || {
            let runs: u64 = self.rt.actor_facts().iter().map(|a| a.runs).sum();
            (self.sup.work(), self.health.state.get().unwrap().unwrap().ticks, runs)
        };
        let start = Instant::now();
        let (mut last, mut since) = (all(), start);
        while since.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(5));
            let now = all();
            if now != last {
                (last, since) = (now, Instant::now());
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{when}: it never rests, {last:?}"
            );
        }
    }
    fn failures(&self, name: &str) -> u32 {
        self.sup
            .state
            .get()
            .unwrap()
            .unwrap()
            .failures
            .get(name)
            .copied()
            .unwrap_or(0)
    }
    fn slow(&self, name: &str) -> Option<u64> {
        self.sup.state.get().unwrap().unwrap().slow_calls.get(name).copied()
    }
    fn has_slot(&self, label: &str) -> bool {
        self.sup.slot_facts.get().unwrap().unwrap().slots.contains_key(label)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Do@1", key = (), reply = u64)]
enum Do {
    #[allow(dead_code)]
    Nothing,
    Crash,
    Spin,
}

struct Teller(String);
impl Plugin for Teller {
    type Face = To<Do>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Do>, SetupError> {
        Ok(s.import_message_from::<Do>(&self.0, ()))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
struct FactsSnapshot {
    module_facts: ModuleFactsState,
    slot_facts: SlotFactsState,
    actor_facts: ActorFactsState,
    health: HealthState,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/InspectFacts@1", key = (), reply = Result<FactsSnapshot, CallError>)]
struct InspectFacts;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "quiet/Ask@1", key = (), reply = ())]
struct Ask;

fn reads<S: StateKind + Codec>(_: In<Ask>, _facts: Dep<S>) -> Reply<()> {
    Reply(())
}

/// Declares a dependency on the given state as input to a handler that never runs.
struct Reads<S: StateKind>(Read<S>);
impl<S: StateKind + Codec> Plugin for Reads<S> {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let ask = s.private_message::<Ask>(());
        s.actor(reads::<S>, (ask, self.0));
        Ok(())
    }
}

/// Imports actor facts and does nothing else with them.
struct Imports;
impl Plugin for Imports {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let _ = s.import_state::<ActorFactsState>(());
        Ok(())
    }
}

/// A fresh state slot to observe in slot facts.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "quiet/New@1", key = String)]
struct New(u64);

struct Adds(&'static str);
impl Plugin for Adds {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with(self.0.to_string(), New(0));
        Ok(())
    }
}

fn add_new(rt: &Runtime) -> String {
    let _ = rt.add(Adds("x"), "x").unwrap();
    let mut all = rt.host_system().detailed_slot_facts().into_iter().map(|d| d.label);
    all.find(|l| l.starts_with("quiet/New@1")).unwrap()
}

#[test]
fn at_rest_nothing_is_done() {
    let _one = alone();
    let rig = Rig::real(OFTEN, Duration::from_millis(50));
    rig.rests("with no module");

    let eng = wt_engine(WtConfig::default()).unwrap();
    let (m, _) = rig.load(&eng, "one");
    rig.rests("with a module that has nothing to do");

    // Gathering runs while there is a reader, and stops when the last reader leaves.
    let before = rig.sup.work();
    let (a, ()) = rig.rt.add(Reads(rig.sup.slot_facts), "a").unwrap();
    let (b, ()) = rig.rt.add(Reads(rig.sup.slot_facts), "b").unwrap();
    until("facts to be gathered", || {
        rig.sup.work().gatherings > before.gatherings + 5
    });
    rig.rt.remove(a);
    let one_left = rig.sup.work();
    until("the second reader to be served", || {
        rig.sup.work().gatherings > one_left.gatherings + 5
    });
    rig.rt.remove(b);
    rig.rests("after the last reader has gone");

    // Health heartbeat behaves the same way.
    let (h, ()) = rig.rt.add(Reads(rig.health.state), "h").unwrap();
    let ticks = || rig.health.state.get().unwrap().unwrap().ticks;
    let t = ticks();
    until("the heart to beat", || ticks() > t + 3);
    rig.rt.remove(h);
    rig.rests("after nobody listens to the heart");
    let ping = rig.health.ping;
    let answer = rig
        .rt
        .block_on(async move { ping.ask(HealthPing).await })
        .unwrap()
        .unwrap();
    assert!(answer.pings == 1 && answer.uptime_ms > 0, "{answer:?}");

    rig.host.unload(&m.m, Duration::from_secs(10)).unwrap();
    rig.rests("after the module has gone");
}

/// When nothing changes, facts are gathered without writing; when a slot is added, it is written.
#[test]
fn facts_that_did_not_change_are_not_written() {
    let _one = alone();
    let rig = Rig::real(OFTEN, NEVER);
    let (_r, ()) = rig.rt.add(Reads(rig.sup.slot_facts), "slots").unwrap();
    let (_r, ()) = rig.rt.add(Reads(rig.sup.actor_facts), "actors").unwrap();
    let (_r, ()) = rig.rt.add(Reads(rig.sup.facts), "modules").unwrap();
    let (start, mut at) = (Instant::now(), rig.sup.work());
    loop {
        // Thirty gatherings in a row without a write.
        let now = rig.sup.work();
        if now.writes != at.writes {
            at = now;
        } else if now.gatherings >= at.gatherings + 30 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "it writes without a change: {now:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let new = add_new(&rig.rt);
    until("the new slot to be seen", || rig.has_slot(&new));
}

/// A reader does not wait for the clock, and only what it reads is gathered.
#[test]
fn a_reader_that_comes_has_its_facts_gathered_at_once() {
    let _one = alone();
    let rig = Rig::real(NEVER, NEVER);
    rig.rests("at first");
    let new = add_new(&rig.rt);
    let before = rig.sup.work();
    assert!(!rig.has_slot(&new), "nobody reads them");

    let (_r, ()) = rig.rt.add(Reads(rig.sup.slot_facts), "slots").unwrap();
    until("the new slot to be seen", || rig.has_slot(&new));
    rig.rests("until the clock comes round");
    let one = rig.sup.work();
    assert_eq!((one.gatherings, one.writes), (before.gatherings + 1, before.writes + 1));

    let (_i, ()) = rig.rt.add(Imports, ()).unwrap();
    until("the actor facts to be gathered", || {
        rig.sup.work().gatherings > one.gatherings
    });
    rig.rests("until the clock comes round");
    assert_eq!(rig.sup.work().gatherings, one.gatherings + 1);
}

/// The same for a module, which reads facts through its imports.
#[test]
fn a_module_that_reads_has_its_facts_gathered_at_once() {
    let _one = alone();
    let rig = Rig::real(NEVER, NEVER);
    let grants = rig.host.grants();
    grants
        .grant_kind::<ModuleFactsState>("facts-reader", Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<SlotFactsState>("facts-reader", Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<ActorFactsState>("facts-reader", Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<HealthState>("facts-reader", Dir::Read, None, "test")
        .unwrap();
    let eng = wt_engine(WtConfig::default()).unwrap();
    let opts = LoadOpts {
        name: Some("facts-reader".into()),
        ..Default::default()
    };
    let m = rig
        .host
        .load(
            &module_tests::wasm("test-facts-reader"),
            &eng,
            &Arrangement::for_runtime(&rig.rt),
            opts,
        )
        .unwrap();
    rig.running(&m);
    struct Client;
    impl Plugin for Client {
        type Face = To<InspectFacts>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<InspectFacts>("facts-reader", ()))
        }
    }
    let (_, inspect) = rig.rt.add(Client, ()).unwrap();
    until("the module to see itself and what was mounted since", || {
        let seen = rig
            .rt
            .block_on(async move { inspect.ask_timeout(InspectFacts, Duration::from_secs(20)).await })
            .unwrap()
            .unwrap()
            .unwrap();
        seen.module_facts.modules.contains_key("facts-reader")
            && seen.slot_facts.slots.contains_key("core/SupervisionCmd@2")
            // The supervision's own task is mounted after the first gathering.
            && seen.actor_facts.actors.values().any(|a| a.label == "supervision")
            && seen.health.ticks == 1
    });
}

/// Two modules crash concurrently twice and are quarantined without waiting for a poll timer.
#[test]
fn a_crash_is_counted_at_once() {
    let _one = alone();
    let rig = Rig::real(NEVER, NEVER);
    let eng = wt_engine(WtConfig::default()).unwrap();
    let ((one, tell_one), (two, tell_two)) = (rig.load(&eng, "one"), rig.load(&eng, "two"));
    for n in 1..=2 {
        let gens = (one.m.instance_gen(), two.m.instance_gen());
        tell_one.try_send(Do::Crash).unwrap();
        tell_two.try_send(Do::Crash).unwrap();
        until("both crashes to be counted", || {
            rig.failures("one") >= n && rig.failures("two") >= n
        });
        assert_eq!((rig.failures("one"), rig.failures("two")), (n, n));
        if n == 1 {
            until("both to run again", || {
                let again = |m: &Loaded, g| m.m.instance_gen() > g && rig.host.status(&m.m) == ModStatus::Running;
                again(&one, gens.0) && again(&two, gens.1)
            });
            assert!(rig.sup.state.get().unwrap().unwrap().quarantined.is_empty());
        }
    }
    let mut aside = rig.sup.state.get().unwrap().unwrap().quarantined;
    aside.sort();
    assert_eq!(aside, ["one", "two"]);
    for m in [&one, &two] {
        rig.host
            .wait_status(&m.m, |s| matches!(s, ModStatus::Reclaimed), Duration::from_secs(20))
            .unwrap();
    }
    rig.rests("after two modules were quarantined");
}

/// A call that exceeds the slow-call threshold is reported while running, and clears once killed.
#[test]
fn a_slow_call_is_seen_when_it_becomes_one() {
    let _one = alone();
    let rig = Rig::real(OFTEN, Duration::from_millis(100));
    let eng = wt_engine(WtConfig::default()).unwrap();
    let (m, tell) = rig.load(&eng, "one");
    for looked_at_early in [false, true] {
        rig.rests("before the call");
        tell.try_send(Do::Spin).unwrap();
        if looked_at_early {
            // Triggering an early look while the call is young must still measure from the call's start.
            until("the call to begin", || m.m.health().in_call_since_ns != 0);
            let (r, ()) = rig.rt.add(Reads(rig.sup.facts), "r").unwrap();
            rig.rt.remove(r);
        }
        until("the call to be slow", || rig.slow("one").is_some());
        let ms = rig.slow("one").unwrap();
        assert!(ms >= 100, "said after {ms} ms");
        until("its time to go on", || rig.slow("one").is_some_and(|now| now > ms + 20));
        let g = m.m.instance_gen();
        rig.host.kill(&m.m);
        until("it to be over", || rig.slow("one").is_none());
        until("the module to run again", || {
            m.m.instance_gen() > g && rig.host.status(&m.m) == ModStatus::Running
        });
        assert_eq!(rig.failures("one"), 0);
    }
}

/// Wait until the engine's epoch ticker stays quiet for 200 ms.
fn engine_rests(eng: &WtEngine) {
    let (start, mut ticks, mut since) = (Instant::now(), eng.epoch_ticks(), Instant::now());
    while since.elapsed() < Duration::from_millis(200) {
        assert!(start.elapsed() < Duration::from_secs(10), "it ticks for nobody");
        std::thread::sleep(Duration::from_millis(5));
        if eng.epoch_ticks() != ticks {
            (ticks, since) = (eng.epoch_ticks(), Instant::now());
        }
    }
}

fn engine_with_a_limit() -> Arc<WtEngine> {
    wt_engine(WtConfig {
        max_wall_ms_per_turn: Some(200),
        ..Default::default()
    })
    .unwrap()
}

/// A module whose start function spins forever is stopped by the wall-time limit.
#[test]
fn a_guest_that_spins_at_its_start_is_stopped_in_time() {
    let _one = alone();
    let rig = Rig::real(NEVER, NEVER);
    let eng = engine_with_a_limit();
    engine_rests(&eng);
    let opts = LoadOpts {
        name: Some("starter".into()),
        ..Default::default()
    };
    let wasm = module_tests::synthetic::build_start_spinner_wasm("starter");
    let m = rig
        .host
        .load(&wasm, &eng, &Arrangement::for_runtime(&rig.rt), opts)
        .unwrap();
    let end = rig
        .host
        .wait_status(&m.m, |s| matches!(s, ModStatus::Failed(_)), Duration::from_secs(20))
        .unwrap();
    assert!(
        matches!(&end, ModStatus::Failed(why) if why.contains("wall-time limit")),
        "{end:?}"
    );
    engine_rests(&eng);
}

/// The engine's ticker sleeps while no guest runs, and wakes in time to stop a guest that spins after a rest.
#[test]
fn a_guest_that_spins_after_a_rest_is_stopped_in_time() {
    let _one = alone();
    let rig = Rig::real(NEVER, NEVER);
    let eng = engine_with_a_limit();
    let (m, tell) = rig.load_with(&eng, "one", true);
    for n in 0..5u32 {
        engine_rests(&eng);
        let g = m.m.instance_gen();
        let answer = rig
            .rt
            .block_on(async move { tell.ask_timeout(Do::Spin, Duration::from_secs(20)).await })
            .unwrap();
        assert!(
            matches!(&answer, Err(e) if *e != CallError::Deadline),
            "round {n}: {answer:?}"
        );
        // Exceeding wall-time counts as a failure; after two (`max_failures`), the module is quarantined.
        until("the stop to be counted", || rig.failures("one") == 1 + n % 2);
        if n % 2 == 1 {
            assert_eq!(rig.sup.state.get().unwrap().unwrap().quarantined, ["one"]);
            rig.host
                .wait_status(&m.m, |s| matches!(s, ModStatus::Reclaimed), Duration::from_secs(20))
                .unwrap();
            let cmd = rig.sup.cmd;
            rig.rt
                .block_on(async move { cmd.ask(SupervisionCmd::Unquarantine { module: "one".into() }).await })
                .unwrap()
                .unwrap()
                .unwrap();
        }
        until("the module to run again", || {
            m.m.instance_gen() > g && rig.host.status(&m.m) == ModStatus::Running
        });
    }
}

/// A manual supervision tick updates all fact states even when nobody is reading them.
#[test]
fn a_tick_by_hand_brings_all_up_to_date() {
    let _one = alone();
    for rt in [
        Runtime::stepped(7),
        Runtime::builder().native_workers(2).module_workers(2).build(),
    ] {
        let rig = Rig::new(rt, NEVER, NEVER);
        let new = add_new(&rig.rt);
        rig.rests("at first");
        assert!(!rig.has_slot(&new));
        let before = rig.sup.work();
        let cmd = rig.sup.cmd;
        rig.rt
            .block_on(async move { cmd.ask(SupervisionCmd::Tick).await })
            .unwrap()
            .unwrap()
            .unwrap();
        until("the new slot to be seen", || {
            if rig.rt.is_stepped() {
                let _ = rig.rt.advance_by(Duration::from_millis(1), 10_000);
            }
            rig.has_slot(&new)
        });
        let now = rig.sup.work();
        assert_eq!(
            (now.looks, now.gatherings, now.writes),
            (before.looks + 1, before.gatherings + 3, before.writes + 3)
        );
        rig.rt.shutdown();
    }
}
