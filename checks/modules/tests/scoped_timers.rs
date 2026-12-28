//! Per-plugin named timer scoping verified identically natively and inside a WebAssembly module
//! across every arming path (message handler, `Watch<S>` pass node, plugin build, group handler,
//! async handler after await, `for_each_in` child build, and `cancel_timer`).
use funga_stroma::{Key, Plugin, Read, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::wasm;
use std::time::Duration;
use test_scoped_timers::{
    ArmPaths, ArmPathsFired, ArmPathsGo, ScopedTimerArm, ScopedTimerFired, ScopedWatchFired, ScopedWatchPoke,
    TwoScopedTimers, TwoWatchScopedTimers,
};

#[test]
fn named_timers_belong_to_their_plugin_on_every_arming_path() {
    struct Faces {
        arm: To<ScopedTimerArm>,
        fired: Read<ScopedTimerFired>,
        poke: To<ScopedWatchPoke>,
        watch_fired: Read<ScopedWatchFired>,
        go: To<ArmPathsGo>,
        paths_fired: Read<ArmPathsFired>,
    }
    #[derive(Debug, PartialEq)]
    struct Outcome {
        message: (ScopedTimerFired, ScopedTimerFired),
        watch: (ScopedWatchFired, ScopedWatchFired),
        paths: (Vec<u32>, Vec<u32>),
    }

    fn settle(rt: &Runtime, ms: u64) {
        let _ = rt.run_until_settled(4_000);
        let _ = rt.advance_by(Duration::from_millis(ms), 10_000);
    }

    fn scenarios(rt: &Runtime, f: &Faces) -> Outcome {
        let ask_arm = || {
            rt.block_on(f.arm.ask(ScopedTimerArm))
                .expect("runtime")
                .expect("arm answered");
            let _ = rt.run_until_settled(4_000);
        };
        let poke = || {
            rt.block_on(f.poke.ask(ScopedWatchPoke))
                .expect("runtime")
                .expect("poke answered");
            let _ = rt.run_until_settled(4_000);
        };
        let paths = || {
            let mut v = f.paths_fired.get().ok().flatten().unwrap_or_default().fired;
            v.sort_unstable();
            v
        };
        settle(rt, 60);
        let watch_before = f.watch_fired.get().ok().flatten().unwrap_or_default();
        assert_eq!(
            watch_before,
            ScopedWatchFired::default(),
            "nothing armed before the first poke"
        );
        let paths_before = paths();

        // Message handlers.
        ask_arm();
        settle(rt, 60);
        let m1 = f.fired.get().ok().flatten().unwrap_or_default();
        ask_arm();
        ask_arm(); // inside the delay: each plugin's second arming replaces its first
        settle(rt, 60);
        let m2 = f.fired.get().ok().flatten().unwrap_or_default();

        // Watch<S> handlers.
        poke();
        settle(rt, 60);
        let w1 = f.watch_fired.get().ok().flatten().unwrap_or_default();
        poke();
        poke();
        settle(rt, 60);
        let w2 = f.watch_fired.get().ok().flatten().unwrap_or_default();

        // Every other arming path.
        rt.block_on(f.go.ask(ArmPathsGo))
            .expect("runtime")
            .expect("go answered");
        for _ in 0..4 {
            settle(rt, 30);
        }
        Outcome {
            message: (m1, m2),
            watch: (w1, w2),
            paths: (paths_before, paths()),
        }
    }

    let native = {
        let rt = Runtime::stepped(404);
        let (h1, a) = rt.add(TwoScopedTimers, "scoped").expect("TwoScopedTimers natively");
        let (h2, w) = rt
            .add(TwoWatchScopedTimers, "watch-scoped")
            .expect("TwoWatchScopedTimers natively");
        let (h3, p) = rt.add(ArmPaths, "arm-paths").expect("ArmPaths natively");
        let faces = Faces {
            arm: a.arm,
            fired: a.fired,
            poke: w.poke,
            watch_fired: w.fired,
            go: p.go,
            paths_fired: p.fired,
        };
        let r = scenarios(&rt, &faces);
        rt.remove(h3);
        rt.remove(h2);
        rt.remove(h1);
        r
    };

    let module = {
        let rt = Runtime::stepped(404);
        let (_h_core, core) = rt
            .add(CorePlugins::default().with_seeded_random(404).without_supervision(), ())
            .expect("CorePlugins");
        let host = core.loader.clone().expect("loader").host;
        let eng = wt_engine(WtConfig::deterministic()).expect("wt engine");
        let arr = Arrangement::for_runtime(&rt);
        let bytes = wasm("test-scoped-timers");
        let loaded = host
            .load(
                &bytes,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("scoped-timers".into()),
                    ..Default::default()
                },
            )
            .expect("load test-scoped-timers");
        let mut running = false;
        for _ in 0..400 {
            if matches!(loaded.m.status(), ModStatus::Running) {
                running = true;
                break;
            }
            let _ = rt.run_until_settled(2_000);
            let _ = rt.advance_by(Duration::from_millis(5), 2_000);
        }
        assert!(running, "test-scoped-timers did not start: {:?}", loaded.m.status());
        struct Bridge;
        impl Plugin for Bridge {
            type Face = Faces;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Faces, SetupError> {
                const M: &str = "scoped-timers";
                Ok(Faces {
                    arm: s.import_message_from::<ScopedTimerArm>(M, ()),
                    fired: s.import_state_from::<ScopedTimerFired>(M, ()),
                    poke: s.import_message_from::<ScopedWatchPoke>(M, ()),
                    watch_fired: s.import_state_from::<ScopedWatchFired>(M, ()),
                    go: s.import_message_from::<ArmPathsGo>(M, ()),
                    paths_fired: s.import_state_from::<ArmPathsFired>(M, ()),
                })
            }
        }
        let (_h_b, faces) = rt.add(Bridge, ()).expect("bridge");
        scenarios(&rt, &faces)
    };

    let msg = (ScopedTimerFired { a: 1, b: 1 }, ScopedTimerFired { a: 2, b: 2 });
    let watch = (ScopedWatchFired { a: 1, b: 1 }, ScopedWatchFired { a: 2, b: 2 });
    let paths = (Vec::<u32>::new(), vec![1, 2, 11, 12, 21, 22, 31, 32, 41, 42, 52]);
    assert_eq!(
        native.message, msg,
        "native message handlers' timers fire once each and re-arming replaces"
    );
    assert_eq!(
        module.message, msg,
        "module message handlers' timers must not collide module-wide"
    );
    assert_eq!(native.watch, watch, "native Watch<S> handlers' timers");
    assert_eq!(module.watch, watch, "module Watch<S> pass-node timers must not collide");
    assert_eq!(native.paths, paths, "native arming paths keyed by plugin");
    assert_eq!(module.paths, paths, "module arming paths keyed by plugin");
    assert_eq!(native, module, "native and module outcomes differ");
}
