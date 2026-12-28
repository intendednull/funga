//! Request hand-on across WASM modules and host grant boundaries: module-served members, crash and
//! restart recovery, original-asker attribution, deadlines, stopped/reclaimed modules, and refusal
//! of `hand_on` and `at_commit` inside a module.
use funga_stroma::{
    AskFut, CallError, Codec, Config, Ctx, Face, HandedOn, HandlerErr, In, Key, Message, Plugin, Reply, Runtime, Setup,
    SetupError, State, To, ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::Visibility;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, Loaded};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus, ReclaimRestart};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

type Trace = Arc<Mutex<Vec<(String, u64)>>>;

struct T {
    rt: Runtime,
    name: &'static str,
}

impl T {
    #[track_caller]
    fn wait<R: Send + 'static>(&self, f: impl Future<Output = R> + Send + 'static) -> R {
        let limit = Duration::from_secs(if self.rt.is_stepped() { 100_000 } else { 20 });
        let sleep = self.rt.host_system().rt.sleep(limit);
        let got = self.rt.block_on(async move {
            match (funga_stroma_core::seam::Select2 {
                a: Box::pin(f),
                b: Box::pin(sleep),
            })
            .await
            {
                funga_stroma_core::seam::Either::Left(r) => Some(r),
                funga_stroma_core::seam::Either::Right(()) => None,
            }
        });
        match got.unwrap() {
            Some(r) => r,
            None => panic!("{}: no answer within {limit:?}", self.name),
        }
    }
    fn until(&self, what: &str, done: impl Fn() -> bool) {
        let start = Instant::now();
        for turn in 0.. {
            if done() {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(20) && turn < 200_000,
                "{}: waited for {what}",
                self.name
            );
            self.pass(1);
        }
    }
    fn pass(&self, ms: u64) {
        if self.rt.is_stepped() {
            let _ = self.rt.advance_by(Duration::from_millis(ms), 100_000);
        } else {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
    fn settled(&self) {
        let sys = self.rt.host_system();
        let open = || -> Vec<String> {
            let mine = sys
                .detailed_slot_facts()
                .into_iter()
                .filter(|f| f.kind.starts_with("hand_on"));
            mine.filter(|f| f.inflight != 0)
                .map(|f| format!("{} waits for {}", f.inflight, f.label))
                .collect()
        };
        let start = Instant::now();
        while !open().is_empty() || sys.ledger.outstanding() != 0 {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "{}: open: {:?}, {:?}",
                self.name,
                open(),
                sys.ledger
            );
            self.pass(1);
        }
        let broken: Vec<_> = self
            .rt
            .check_invariants()
            .into_iter()
            .filter(|v| !v.contains("neither answered nor reported"))
            .collect();
        assert!(broken.is_empty(), "{}: {broken:?}", self.name);
    }
}

fn is_gone<R: std::fmt::Debug>(r: Result<R, CallError>) -> bool {
    matches!(r, Err(CallError::Gone(_)))
}

// Grant checks on a native plugin bound to a module's grants

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct GatedOutput {
    by: String,
    n: u64,
    through: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_gated/Read@1", key = (), reply = GatedOutput)]
struct GatedRead {
    id: String,
    n: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_gated/KeeperRead@1", key = String, reply = GatedOutput)]
struct GatedKeeperRead {
    n: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_gated/Hop@1", key = u64, reply = Vec<String>)]
struct Hop {
    way: Vec<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "hand_on_gated/HopState@1", key = u64)]
struct HopState(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_gated/Start@1", key = (), reply = Result<GatedOutput, CallError>)]
struct Start(bool);

fn hop(m: In<Hop>, _: &mut HopState, all: ToFamily<Hop>, ctx: Ctx) -> Result<HandedOn<Vec<String>>, HandlerErr> {
    let (mut hop, asker) = m.into_parts();
    match hop.way.pop() {
        Some(next) => all.hand_on(next, hop, asker),
        None => {
            let mut seen = ctx.handed_on_through();
            seen.push(format!("{:?}", ctx.try_asker_module_name()));
            Ok(HandedOn::answer(seen))
        }
    }
}

struct Hops(u64);
impl Plugin for Hops {
    type Face = ToFamily<Hop>;
    fn build(self, _: Key, s: &mut Setup) -> Result<ToFamily<Hop>, SetupError> {
        let all = s.to_family::<Hop>();
        for k in 0..self.0 {
            let (st, m) = (s.state_with(k, HopState::default()), s.message::<Hop>(k));
            s.group(st).on_with(m, hop, all);
        }
        Ok(all)
    }
}

fn desk_gated(m: In<GatedRead>, keepers: ToFamily<GatedKeeperRead>) -> Result<HandedOn<GatedOutput>, HandlerErr> {
    let (r, asker) = m.into_parts();
    keepers.hand_on(r.id, GatedKeeperRead { n: r.n }, asker)
}

/// A plugin running under a module's grants learns nothing about ungranted members, and its original
/// module name propagates across hops.
#[test]
fn a_module_without_the_grant_learns_nothing_and_leaves_its_name() {
    struct Gated;
    #[derive(Clone, Copy, Face)]
    struct GatedFace {
        read: To<GatedRead>,
        ask: To<Start>,
    }
    async fn ask_hop(_: In<Start>, all: ToFamily<Hop>) -> Reply<Result<GatedOutput, CallError>> {
        let seen = all.ask(0u64, Hop { way: vec![2, 1] }).await;
        Reply(seen.map(|through| GatedOutput {
            by: "gated".into(),
            n: 0,
            through,
        }))
    }
    impl Plugin for Gated {
        type Face = GatedFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<GatedFace, SetupError> {
            s.bind_grants_module("guest-like");
            let (read, ask) = (s.message::<GatedRead>(()), s.message::<Start>(()));
            let keepers = s.to_family::<GatedKeeperRead>();
            s.actor(desk_gated, (read, keepers));
            let hops = s.to_family::<Hop>();
            s.actor(ask_hop, (ask, hops));
            Ok(GatedFace { read, ask })
        }
    }
    for real in [false, true] {
        let t = if real {
            T {
                rt: Runtime::builder().native_workers(3).build(),
                name: "real",
            }
        } else {
            T {
                rt: Runtime::stepped(11),
                name: "stepped",
            }
        };
        let (_c, core) = t.rt.add(CorePlugins::default(), ()).unwrap();
        let grants = core.loader.as_ref().unwrap().host.grants();
        let (_hops, _) = t.rt.add(Hops(3), ()).unwrap();
        let there = t.rt.host_system().dyn_slot(
            "hand_on_gated/KeeperRead@1",
            "request",
            &funga_stroma_core::Key::encode_key(&"there".to_string()),
            t.rt.host_system().root,
            Visibility::Exported,
            false,
        );
        assert!(there.is_ok());
        let (_g, face) = t.rt.add(Gated, ()).unwrap();
        let slots = t.rt.live_slot_count();
        for id in ["there", "nobody"] {
            let r = t.wait(face.read.ask(GatedRead { id: id.into(), n: 1 }));
            assert!(matches!(r, Err(CallError::Refused(_))), "{} {id}: {r:?}", t.name);
        }
        assert_eq!(t.rt.live_slot_count(), slots, "and nothing is left behind");
        grants.grant("guest-like", "hand_on_gated/Hop@1", Dir::Call, None, "test");
        let seen = t.wait(face.ask.ask(Start(true))).unwrap().unwrap();
        assert_eq!(
            seen.through.last().map(String::as_str),
            Some("Ok(Some(\"guest-like\"))"),
            "{}",
            t.name
        );
        t.settled();
    }
}

// WASM module tests (`modules/test-hand-on`)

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

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Read@1", key = (), reply = Seen)]
struct DeskRead {
    id: String,
    n: u64,
    crash: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Edit@1", key = (), reply = ())]
struct Edit {
    id: String,
    there: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AskDesk@1", key = (), reply = Result<Seen, CallError>)]
struct AskDesk {
    read: String,
    n: u64,
    limit_ms: u64,
    still_do: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/HandOn@1", key = (), reply = Seen)]
struct HandOn(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AtCommit@1", key = (), reply = (Result<(), CallError>, bool))]
struct AtCommit;

/// The native desk plus one native member (`native`) that reports who asked first and sleeps 50 ms for request 1.
struct Native(Trace);

#[derive(Clone, Copy, Face)]
struct NativeFace {
    read: To<DeskRead>,
    edit: To<Edit>,
    ask: To<AskDesk>,
    hand_on: To<HandOn>,
    at_commit: To<AtCommit>,
}

fn desk(m: In<DeskRead>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Seen>, HandlerErr> {
    let (r, asker) = m.into_parts();
    keepers.hand_on(r.id, KeeperRead { n: r.n, crash: r.crash }, asker)
}

async fn native_member(m: In<KeeperRead>, trace: Config<Trace>, ctx: Ctx) -> Result<Reply<Seen>, HandlerErr> {
    trace.lock().push((format!("{:?}", ctx.sender_module_name()), m.n));
    if m.n == 1 {
        funga_stroma::sleep(Duration::from_millis(50)).await?;
    }
    Ok(Reply(Seen {
        n: m.n,
        sender: ctx.try_asker_module_name().map_err(HandlerErr::Text)?,
    }))
}

impl Plugin for Native {
    type Face = NativeFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<NativeFace, SetupError> {
        let read = s.message::<DeskRead>(());
        let keepers = s.to_family::<KeeperRead>();
        s.actor(desk, (read, keepers));
        let own = s.message::<KeeperRead>("native".to_string());
        s.actor(native_member, (own, self.0));
        Ok(NativeFace {
            read,
            edit: s.import_message_from::<Edit>("hand_on", ()),
            ask: s.import_message_from::<AskDesk>("hand_on", ()),
            hand_on: s.import_message_from::<HandOn>("hand_on", ()),
            at_commit: s.import_message_from::<AtCommit>("hand_on", ()),
        })
    }
}

fn with_module(t: &T, test: impl Fn(&Host, &Loaded, NativeFace, &Trace)) {
    with_module_that(t, Default::default(), test)
}

fn with_module_that(t: &T, restart: ModRestart, test: impl Fn(&Host, &Loaded, NativeFace, &Trace)) {
    let wasm = module_tests::wasm("test-hand-on");
    let (_h, core) = t.rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    host.grants()
        .grant("hand_on", "hand_on/Read@1", Dir::Call, None, "test");
    let trace = Trace::default();
    let (_n, face) = t.rt.add(Native(trace.clone()), ()).unwrap();
    let engine = wt_engine(WtConfig::for_runtime(&t.rt)).unwrap();
    let loaded = host
        .load(
            &wasm,
            &engine,
            &Arrangement::for_runtime(&t.rt),
            LoadOpts {
                name: Some("hand_on".into()),
                restart,
                ..Default::default()
            },
        )
        .unwrap();
    t.until("the module to run", || match host.status(&loaded.m) {
        ModStatus::Failed(why) => panic!("{why}"),
        s => s == ModStatus::Running,
    });
    test(&host, &loaded, face, &trace);
    host.unload_nowait(&loaded.m);
    t.until("the module to be gone", || {
        matches!(host.status(&loaded.m), ModStatus::Unloaded)
    });
}

fn both(test: impl Fn(&T, &Host, &Loaded, NativeFace, &Trace)) {
    for real in [false, true] {
        let t = if real {
            T {
                rt: Runtime::builder().native_workers(3).module_workers(2).build(),
                name: "real",
            }
        } else {
            T {
                rt: Runtime::stepped(3),
                name: "stepped",
            }
        };
        with_module(&t, |host, loaded, face, trace| test(&t, host, loaded, face, trace));
        t.settled();
    }
}

fn ask(face: NativeFace, id: &str, n: u64, crash: bool) -> AskFut<Seen> {
    face.read.ask(DeskRead {
        id: id.into(),
        n,
        crash,
    })
}

#[test]
fn a_module_member_serves_crashes_and_goes_as_a_native_one_does() {
    both(|t, host, loaded, face, _| {
        for n in 0..20 {
            let id = format!("m{n}");
            t.wait(face.edit.ask(Edit {
                id: id.clone(),
                there: true,
            }))
            .unwrap();
            assert_eq!(
                t.wait(ask(face, &id, n, false)),
                Ok(Seen { n, sender: None }),
                "{}",
                t.name
            );
        }
        assert!(is_gone(t.wait(ask(face, "nobody", 1, false))), "{}", t.name);
        // Traps on one request, restarts in place, and serves what waited.
        let crash = ask(face, "m0", 100, true);
        let after: Vec<_> = (101..110).map(|n| ask(face, "m0", n, false)).collect();
        assert!(matches!(t.wait(crash), Err(CallError::Crashed(_))), "{}", t.name);
        for (n, a) in (101..110).zip(after) {
            assert_eq!(t.wait(a), Ok(Seen { n, sender: None }), "{}", t.name);
        }
        // A request sent while restarting waits as well.
        let crash = ask(face, "m1", 200, true);
        let _ = t.wait(crash);
        assert_eq!(
            t.wait(ask(face, "m1", 201, false)),
            Ok(Seen { n: 201, sender: None }),
            "{}",
            t.name
        );
        t.wait(face.edit.ask(Edit {
            id: "m2".into(),
            there: false,
        }))
        .unwrap();
        t.until("a removed member to be gone", || {
            is_gone(t.wait(ask(face, "m2", 1, false)))
        });
        host.unload_nowait(&loaded.m);
        t.until("the module's members to go with it", || {
            is_gone(t.wait(ask(face, "m0", 1, false)))
        });
    });
}

#[test]
fn a_modules_child_is_waited_for_in_every_order_of_steps() {
    for seed in 0..3 {
        let t = T {
            rt: Runtime::stepped(seed),
            name: "stepped",
        };
        with_module(&t, |_, _, face, _| {
            for n in 0..15 {
                let id = format!("m{n}");
                t.wait(face.edit.ask(Edit {
                    id: id.clone(),
                    there: true,
                }))
                .unwrap();
                assert_eq!(
                    t.wait(ask(face, &id, n, false)),
                    Ok(Seen { n, sender: None }),
                    "seed {seed}"
                );
                let brief = format!("b{n}");
                t.wait(face.edit.ask(Edit {
                    id: brief.clone(),
                    there: true,
                }))
                .unwrap();
                let asked = ask(face, &brief, n, false);
                let gone = face.edit.ask(Edit {
                    id: brief,
                    there: false,
                });
                let r = t.wait(asked);
                assert!(
                    r == Ok(Seen { n, sender: None }) || is_gone(r.clone()),
                    "seed {seed}: {r:?}"
                );
                t.wait(gone).unwrap();
            }
        });
        t.settled();
    }
}

#[test]
fn the_member_sees_the_desk_as_sender_and_can_learn_who_asked_first() {
    both(|t, _, _, face, trace| {
        let r = t.wait(face.ask.ask(AskDesk {
            read: "native".into(),
            n: 5,
            limit_ms: 10_000,
            still_do: false,
        }));
        assert_eq!(
            r,
            Ok(Ok(Seen {
                n: 5,
                sender: Some("hand_on".into()),
            })),
            "{}",
            t.name
        );
        assert_eq!(
            *trace.lock(),
            vec![("None".to_string(), 5)],
            "the sender is the native desk, not the module"
        );
    });
}

#[test]
fn a_modules_limit_goes_with_its_request() {
    both(|t, _, _, face, trace| {
        for (n, still_do) in [(2, false), (3, true)] {
            trace.lock().clear();
            let busy = ask(face, "native", 1, false);
            t.until("the member to be busy", || trace.lock().len() == 1);
            let r = t.wait(face.ask.ask(AskDesk {
                read: "native".into(),
                n,
                limit_ms: 10,
                still_do,
            }));
            assert_eq!(r, Ok(Err(CallError::Deadline)), "{}", t.name);
            assert!(t.wait(busy).is_ok());
            assert!(t.wait(ask(face, "native", 9, false)).is_ok());
            let done: Vec<u64> = trace.lock().iter().map(|e| e.1).collect();
            assert_eq!(done, if still_do { vec![1, 3, 9] } else { vec![1, 9] }, "{}", t.name);
        }
    });
}

#[test]
fn a_module_that_stays_stopped_is_gone_for_what_is_handed_on() {
    for how in ["killed", "reclaimed"] {
        for real in [false, true] {
            let t = if real {
                T {
                    rt: Runtime::builder().native_workers(3).module_workers(2).build(),
                    name: "real",
                }
            } else {
                T {
                    rt: Runtime::stepped(3),
                    name: "stepped",
                }
            };
            let restart = ModRestart {
                max: if how == "killed" { 0 } else { 5 },
                reclaim: ReclaimRestart::StayStopped,
                ..Default::default()
            };
            with_module_that(&t, restart, |host, loaded, face, _| {
                t.wait(face.edit.ask(Edit {
                    id: "m".into(),
                    there: true,
                }))
                .unwrap();
                assert_eq!(t.wait(ask(face, "m", 1, false)), Ok(Seen { n: 1, sender: None }));
                let early: Vec<_> = (2..12).map(|n| ask(face, "m", n, false)).collect();
                if how == "killed" {
                    host.kill(&loaded.m)
                } else {
                    host.reclaim(&loaded.m)
                }
                let late: Vec<_> = (12..22).map(|n| ask(face, "m", n, false)).collect();
                for a in early.into_iter().chain(late) {
                    let r = t.wait(a);
                    assert!(
                        matches!(
                            r,
                            Ok(_) | Err(CallError::Gone(_) | CallError::Crashed(_) | CallError::Stopped)
                        ),
                        "{} {how}: {r:?}",
                        t.name
                    );
                }
                let stopped = if how == "killed" {
                    ModStatus::Stopped
                } else {
                    ModStatus::Reclaimed
                };
                t.until("the module to have stopped", || host.status(&loaded.m) == stopped);
                assert!(is_gone(t.wait(ask(face, "m", 30, false))), "{} {how}", t.name);
            });
            t.settled();
        }
    }
}

#[test]
fn a_modules_own_hand_on_is_refused_with_the_reason() {
    both(
        |t, _, _, face, _| match t.wait(face.hand_on.ask(HandOn("native".into()))) {
            Err(CallError::Failed(why)) => assert!(why.contains("a module cannot hand a request on yet"), "{why}"),
            other => panic!("{}: {other:?}", t.name),
        },
    );
}

#[test]
fn at_commit_in_a_module_is_refused_with_the_reason() {
    both(|t, _, _, face, _| match t.wait(face.at_commit.ask(AtCommit)) {
        Ok((Err(CallError::Failed(why)), false)) => {
            assert!(why.contains("a module cannot do something at the commit"), "{why}")
        }
        other => panic!("{}: {other:?}", t.name),
    });
}
