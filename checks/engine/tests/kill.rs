//! What follows when a module is killed or asked to restart, whatever it is doing just then. The table is the one at
//! `Host::kill`.
use engine_tests::{MockBehavior, MockFactory, make_req_spawn_spec_v2};
use funga_stroma::v2_wire::{
    EntryBody, OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL, OpenSlotOp, OutSpecV2, OutboxWriter, SHAPE_REQUEST, SHAPE_STATE,
};
use funga_stroma::{Codec, EngineCap, Runtime};
use funga_stroma_core::Status;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::SwapCompile;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::engine::{EngineMod, GuestErr, load_with_factory, swap_with_factory_async};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus, ReclaimRestart};
use funga_stroma_host::native;
use funga_stroma_host::perm::UserOnlyPolicy;
use module_tests::synthetic::build_minimal_v2_wasm_with_decl;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Debug)]
enum During {
    Setup,
    Run,
}

/// What happens in the middle of a turn.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Event {
    Kill,
    KillThenRestart,
    Restart,
    Crash,
}

#[derive(Default)]
struct Seen {
    /// Once, in the first entry of that kind.
    next: Option<(During, Event)>,
    module: Option<(Host, EngineMod)>,
    entries: Vec<During>,
}

struct Rig {
    rt: Runtime,
    host: Host,
    m: EngineMod,
    seen: Arc<Mutex<Seen>>,
    factory: Arc<MockFactory>,
    cap: Arc<EngineCap>,
}

const DECL: &str = r#"{"module":"m"}
{"export":"m/Go@1","shape":"request"}
{"export":"m/Out@1","shape":"state"}
{"need":"other/State@1","shape":"state","dir":"read","required":false}
"#;

fn setup(ow: &mut OutboxWriter) {
    let mut open = |handle, kind, shape, flags| {
        ow.write_open_slot(&OpenSlotOp {
            handle,
            kind,
            shape,
            ns: &[],
            key: &[],
            flags,
            shape_fp: 0,
        });
    };
    open(1, "m/Go@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE);
    open(2, "m/Out@1", SHAPE_STATE, OPEN_FLAG_DECLARE);
    open(3, "other/State@1", SHAPE_STATE, OPEN_FLAG_OPTIONAL);
    let mut spec = make_req_spawn_spec_v2("doer", "m/Go@1", 1, false);
    spec.outs.push(OutSpecV2 {
        kind: "m/Out@1".into(),
        shape: "state".into(),
        handle: 2,
        produces: true,
    });
    ow.write_spawn_actor(1, &spec);
}

/// A module that is loaded and has not had a turn yet. `restarts`: how often it may be started again after a crash or a kill.
fn load(restarts: u32, needs_permission: bool) -> Rig {
    let (rt, cap) = Runtime::stepped_with_engine(3);
    let cap = Arc::new(cap);
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    rt.run_until_settled(10_000);
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s = seen.clone();
    let behavior = Arc::new(MockBehavior {
        cap: cap.clone(),
        fail_instantiate_after_bytes: None,
        on_enter: Box::new(move |_, _, entry, ow| {
            let during = match &entry.body {
                EntryBody::Init(_) => During::Setup,
                EntryBody::RunActor(_) => During::Run,
                _ => return Ok(()),
            };
            let (event, module) = {
                let mut s = s.lock().unwrap();
                s.entries.push(during);
                (s.next.take_if(|(d, _)| *d == during).map(|n| n.1), s.module.clone())
            };
            match (event, module) {
                (Some(Event::Kill), Some((host, m))) => host.kill(&m),
                (Some(Event::KillThenRestart), Some((host, m))) => {
                    host.kill(&m);
                    host.restart(&m, "asked");
                }
                (Some(Event::Restart), Some((host, m))) => host.restart(&m, "asked"),
                (Some(Event::Crash), _) => return Err(GuestErr::Trap("for the test".into())),
                _ => {}
            }
            match &entry.body {
                EntryBody::Init(_) => setup(ow),
                EntryBody::RunActor(run) => {
                    ow.write_publish(1, 2, false, &7u64);
                    ow.write_reply(run.token, 0, &());
                    ow.write_actor_turn_done(1, true);
                }
                _ => {}
            }
            Ok(())
        }),
    });
    let opts = LoadOpts {
        name: Some("m".into()),
        restart: ModRestart {
            max: restarts,
            reclaim: ReclaimRestart::WhenNeeded,
            ..Default::default()
        },
        ..Default::default()
    };
    let decl = if needs_permission {
        DECL.replace("false", "true")
    } else {
        DECL.into()
    };
    let factory = Arc::new(MockFactory { behavior });
    let wasm = build_minimal_v2_wasm_with_decl(&decl);
    let m = load_with_factory(&rt, &host, &cap, &wasm, factory.clone(), opts).unwrap();
    seen.lock().unwrap().module = Some((host.clone(), m.clone()));
    Rig {
        rt,
        host,
        m,
        seen,
        factory,
        cap,
    }
}

impl Rig {
    fn next(&self, during: During, event: Event) {
        self.seen.lock().unwrap().next = Some((during, event));
    }
    fn settle(&self) {
        self.rt.run_until_settled(10_000);
    }
    fn pass(&self) {
        self.settle();
        self.rt.advance_by(Duration::from_secs(1), 10_000);
    }
    fn go(&self) -> Answer {
        let answer = Answer::default();
        let (to, sys) = (answer.clone(), self.rt.host_system().clone());
        let go = native::req(&sys, "m/Go@1", &[]).unwrap();
        self.rt.host_system().clone().spawn("asks", async move {
            let r = native::ask(&go, &sys, &[]).await;
            *to.lock().unwrap() = Some(r.is_ok());
        });
        answer
    }
    fn entries(&self) -> Vec<During> {
        std::mem::take(&mut self.seen.lock().unwrap().entries)
    }
    fn out(&self) -> Option<u64> {
        let out = native::state(self.rt.host_system(), "m/Out@1", &[]).ok()?;
        out.latest().map(|(_, b)| u64::from_bytes(&b).unwrap())
    }
    fn export(&self) -> Option<Status> {
        self.rt.host_system().lookup("m/Go@1", &[]).map(|c| c.status())
    }
    fn swap(&self) -> Arc<Mutex<Option<Result<(), String>>>> {
        let done = Arc::new(Mutex::new(None));
        let (to, rt, host, m) = (done.clone(), self.rt.clone(), self.host.clone(), self.m.clone());
        let (cap, factory) = (self.cap.clone(), self.factory.clone());
        let wasm = build_minimal_v2_wasm_with_decl(DECL);
        self.rt.spawn_background("swaps", async move {
            let compile = SwapCompile::wall(Duration::ZERO);
            let r = swap_with_factory_async(&rt, &host, &cap, &m, &wasm, factory, compile).await;
            *to.lock().unwrap() = Some(r.map(|_| ()));
        });
        done
    }
}

/// Whether there was an answer, and if so whether it was one.
type Answer = Arc<Mutex<Option<bool>>>;

/// What the module is doing.
#[derive(Clone, Copy, PartialEq, Debug)]
enum State {
    New,
    SettingUp,
    InATurn,
    BetweenTurns,
    WaitsAfterACrash,
    WaitsForAPermission,
    Reclaimed,
    Swapped,
    Stopped,
    Failed,
    Unloaded,
}
use State::*;

/// Bring a module there and kill it, or ask it to restart. Then let time pass.
fn bring(state: State, restarts: u32, event: Event) -> Rig {
    // The crash on the way takes one.
    let restarts = restarts + u32::from(state == WaitsAfterACrash);
    let restarts = if matches!(state, Stopped | Failed) { 0 } else { restarts };
    let rig = load(restarts, state == WaitsForAPermission);
    let now = |rig: &Rig| match event {
        Event::Kill => rig.host.kill(&rig.m),
        _ => rig.host.restart(&rig.m, "asked"),
    };
    match state {
        New => now(&rig),
        SettingUp => rig.next(During::Setup, event),
        InATurn => {
            rig.pass();
            rig.next(During::Run, event);
            rig.go();
        }
        Swapped => {
            rig.pass();
            rig.next(During::Setup, event);
            let done = rig.swap();
            rig.pass();
            // Of the restart the setup hears only when it has ended by itself.
            let refused = matches!(*done.lock().unwrap(), Some(Err(_)));
            assert_eq!(refused, event == Event::Kill, "the swap");
        }
        BetweenTurns | WaitsForAPermission => {
            rig.pass();
            now(&rig);
        }
        WaitsAfterACrash => {
            rig.pass();
            rig.next(During::Run, Event::Crash);
            rig.go();
            rig.settle();
            assert_eq!(rig.m.status(), ModStatus::Restarting);
            now(&rig);
        }
        Reclaimed => {
            rig.pass();
            rig.host.reclaim(&rig.m);
            rig.settle();
            assert_eq!(rig.m.status(), ModStatus::Reclaimed);
            now(&rig);
        }
        Stopped => {
            rig.pass();
            rig.host.kill(&rig.m);
            rig.settle();
            now(&rig);
        }
        Failed => {
            rig.pass();
            rig.next(During::Run, Event::Crash);
            rig.go();
            rig.pass();
            assert!(matches!(rig.m.status(), ModStatus::Failed(_)));
            now(&rig);
        }
        Unloaded => {
            rig.pass();
            rig.host.unload_nowait(&rig.m);
            rig.settle();
            now(&rig);
        }
    }
    rig.pass();
    rig
}

const ALL: [State; 11] = [
    New,
    SettingUp,
    InATurn,
    BetweenTurns,
    WaitsAfterACrash,
    WaitsForAPermission,
    Reclaimed,
    Swapped,
    Stopped,
    Failed,
    Unloaded,
];

/// The exports say the same as the module.
fn check_exports(rig: &Rig, what: &str) {
    let export = rig.export();
    let ok = match rig.m.status() {
        ModStatus::Running => export == Some(Status::Ready),
        ModStatus::Stopped => export == Some(Status::Stopped),
        ModStatus::Failed(_) => matches!(export, Some(Status::Failed(_))),
        ModStatus::WaitingForPermission(_) => matches!(export, Some(Status::WaitingForPermission(_))),
        ModStatus::Unloaded => matches!(export, None | Some(Status::Gone(_))),
        _ => true,
    };
    assert!(ok, "{what}: the module is {:?}, its export {export:?}", rig.m.status());
}

#[test]
fn a_killed_module_restarts_if_a_restart_is_left_and_is_stopped_if_not() {
    for state in ALL {
        for restarts in [1, 0] {
            let what = format!("{state:?}, {restarts} left");
            let rig = bring(state, restarts, Event::Kill);
            let status = rig.m.status();
            let as_expected = match state {
                Failed => matches!(status, ModStatus::Failed(_)),
                Unloaded => status == ModStatus::Unloaded,
                Stopped => status == ModStatus::Stopped,
                _ if restarts == 0 => status == ModStatus::Stopped,
                WaitsForAPermission => matches!(status, ModStatus::WaitingForPermission(_)),
                Reclaimed => status == ModStatus::Reclaimed,
                _ => status == ModStatus::Running,
            };
            assert!(as_expected, "{what}: {status:?}");
            check_exports(&rig, &what);
            assert_eq!(rig.out(), None, "{what}: nothing of the turn came to pass");
            if status == ModStatus::Running {
                let answer = rig.go();
                rig.pass();
                assert_eq!(
                    (*answer.lock().unwrap(), rig.out()),
                    (Some(true), Some(7)),
                    "{what}: it serves"
                );
                // One restart was there, and the kill took it.
                rig.host.kill(&rig.m);
                rig.pass();
                assert_eq!(rig.m.status(), ModStatus::Stopped, "{what}: killed again");
                check_exports(&rig, &what);
            }
        }
    }
}

#[test]
fn a_module_that_is_asked_to_restart_does() {
    for state in ALL {
        let what = format!("{state:?}");
        let rig = bring(state, 0, Event::Restart);
        let status = rig.m.status();
        let as_expected = match state {
            WaitsForAPermission => matches!(status, ModStatus::WaitingForPermission(_)),
            Unloaded => status == ModStatus::Unloaded,
            _ => status == ModStatus::Running,
        };
        assert!(as_expected, "{what}: {status:?}");
        check_exports(&rig, &what);
        // This turn ends by itself, and so it counts.
        assert_eq!(rig.out(), (state == InATurn).then_some(7), "{what}");
    }
}

#[test]
fn a_module_killed_before_its_first_turn_never_runs() {
    let rig = bring(New, 0, Event::Kill);
    assert_eq!(rig.entries(), []);
}

#[test]
fn of_a_kill_and_what_else_is_asked_the_later_one_counts() {
    let rig = load(0, false);
    rig.pass();
    rig.host.restart(&rig.m, "asked");
    rig.host.kill(&rig.m);
    rig.pass();
    assert_eq!(rig.m.status(), ModStatus::Stopped);
    rig.host.kill(&rig.m);
    rig.host.restart(&rig.m, "asked");
    rig.pass();
    assert_eq!(rig.m.status(), ModStatus::Running);

    // A swap that waits is refused, and one that comes after is done.
    rig.next(During::Run, Event::Kill);
    rig.go();
    let refused = rig.swap();
    rig.host.kill(&rig.m);
    rig.pass();
    assert_eq!(rig.m.status(), ModStatus::Stopped);
    rig.host.kill(&rig.m);
    let done = rig.swap();
    rig.pass();
    assert_eq!(rig.m.status(), ModStatus::Running);
    assert_eq!(*done.lock().unwrap(), Some(Ok(())));
    drop(refused);
}

#[test]
fn after_a_kill_no_other_turn_of_the_batch_begins() {
    let rig = load(0, false);
    rig.pass();
    rig.entries();
    rig.next(During::Run, Event::Kill);
    let answers: Vec<Answer> = (0..5).map(|_| rig.go()).collect();
    rig.pass();
    assert_eq!(rig.entries(), [During::Run]);
    assert!(answers.iter().all(|a| *a.lock().unwrap() != Some(true)));
}

#[test]
fn restarting_a_killed_guest_cannot_commit_the_old_turn() {
    for restarts in [0, 1] {
        let rig = load(restarts, false);
        rig.pass();
        rig.entries();
        rig.next(During::Run, Event::KillThenRestart);
        let answer = rig.go();
        rig.pass();
        assert_eq!(rig.entries(), [During::Run, During::Setup]);
        assert_eq!(rig.m.status(), ModStatus::Running);
        assert_eq!(rig.out(), None);
        assert_eq!(*answer.lock().unwrap(), Some(false));
        let next = rig.go();
        rig.pass();
        assert_eq!((*next.lock().unwrap(), rig.out()), (Some(true), Some(7)));
    }
}
