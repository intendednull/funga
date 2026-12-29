//! Guests that do not heed what they are asked for, on a clock that runs by itself.
use funga_stroma::Runtime;
use funga_stroma::v2_wire::OutboxWriter;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::append_custom_section;
use funga_stroma_host::manager::{Arrangement, Loaded, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus, ModuleCaps};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::time::{Duration, Instant};

/// Where the guest loops for ever.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Loops {
    Nowhere,
    Setup,
    LastTurn,
    /// Where the host asks for the address of what a turn returned.
    OutPtr,
}

fn guest(loops: Loops) -> Vec<u8> {
    let outbox: String = OutboxWriter::new()
        .finish()
        .iter()
        .map(|b| format!("\\{b:02x}"))
        .collect();
    let len = outbox.len() / 3;
    let spin = "(loop $l (br $l))";
    let at = |l: Loops| if l == loops { spin } else { "" };
    // The setup is the first entry, and the last turn the second: it serves nothing in between.
    let wat = format!(
        r#"(module
            (memory (export "memory") 2)
            (data (i32.const 64) "{outbox}")
            (global $n (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 1024))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 1024))
            (func (export "stroma2_out_ptr") (result i32) {out_ptr} (i32.const 64))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param i32 i32) (result i32)
                (global.set $n (i32.add (global.get $n) (i32.const 1)))
                (if (i32.eq (global.get $n) (i32.const 1)) (then {setup}))
                (if (i32.eq (global.get $n) (i32.const 2)) (then {last}))
                (i32.const {len})))"#,
        out_ptr = at(Loops::OutPtr),
        setup = at(Loops::Setup),
        last = at(Loops::LastTurn),
    );
    let decl = r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#;
    append_custom_section(&wat::parse_str(&wat).expect("wat"), "stroma-decl", decl.as_bytes())
}

struct Rig {
    rt: Runtime,
    host: Host,
    eng: std::sync::Arc<funga_stroma_host::wt::WtEngine>,
}

impl Rig {
    /// No ticker: nobody interrupts a guest but who wants something of it.
    fn new() -> Self {
        let rt = Runtime::builder().native_workers(1).module_workers(2).build();
        let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
        let cfg = WtConfig {
            async_yield: true,
            ..WtConfig::without_ticker()
        };
        Self {
            rt,
            host: core.loader.expect("loader").host,
            eng: wt_engine(cfg).expect("engine"),
        }
    }
    fn load(&self, name: &str, loops: Loops) -> Loaded {
        let opts = LoadOpts {
            name: Some(name.into()),
            restart: ModRestart {
                max: 100_000,
                base: Duration::ZERO,
                ..Default::default()
            },
            caps: ModuleCaps {
                max_unheeded_ms: 200,
                ..Default::default()
            },
            ..Default::default()
        };
        let arr = Arrangement::for_runtime(&self.rt);
        self.host.load(&guest(loops), &self.eng, &arr, opts).expect("load")
    }
}

/// How long it took.
fn until(what: &str, mut cond: impl FnMut() -> bool) -> Duration {
    let t0 = Instant::now();
    while !cond() {
        assert!(t0.elapsed() < Duration::from_secs(10), "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
    t0.elapsed()
}

#[test]
fn kills_and_restarts_from_several_threads_leave_a_module_that_runs() {
    let rig = Rig::new();
    let m = rig.load("m", Loops::Nowhere);
    until("it runs", || rig.host.status(&m.m) == ModStatus::Running);
    let end = Instant::now() + Duration::from_secs(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            while Instant::now() < end {
                rig.host.kill(&m.m);
            }
        });
        s.spawn(|| {
            while Instant::now() < end {
                rig.host.restart(&m.m, "asked");
                std::thread::yield_now();
            }
        });
        s.spawn(|| {
            while Instant::now() < end {
                std::hint::black_box((rig.host.is_idle(&m.m), rig.host.module_facts(&m.m)));
            }
        });
    });
    let runs = || rig.host.status(&m.m) == ModStatus::Running && rig.host.is_idle(&m.m);
    let t0 = Instant::now();
    while !runs() {
        let (status, health) = (rig.host.status(&m.m), m.m.health());
        assert!(t0.elapsed() < Duration::from_secs(10), "{status:?}: {health:?}");
        std::thread::sleep(Duration::from_millis(1));
    }
    let health = m.m.health();
    assert!(
        health.restarts <= health.kills + health.requested_restarts,
        "{health:?}"
    );
    // Nor does a kill on its way outlive the module.
    std::thread::scope(|s| {
        s.spawn(|| (0..50).for_each(|_| rig.host.kill(&m.m)));
        rig.host.unload(&m.m, Duration::from_secs(10)).expect("unload");
    });
    assert_eq!(rig.host.status(&m.m), ModStatus::Unloaded);
    rig.rt.shutdown();
}

#[test]
fn of_several_modules_that_are_loaded_at_once_under_one_name_one_gets_it() {
    let rig = Rig::new();
    let wasm = guest(Loops::Nowhere);
    let staged = StagedModule::compile(&wasm, &rig.eng).expect("compiles");
    for _ in 0..20 {
        let start = std::sync::Barrier::new(4);
        let load = || {
            let arr = Arrangement::for_runtime(&rig.rt);
            start.wait();
            rig.host.load_staged(&staged, &arr, LoadOpts::default()).ok()
        };
        let loaded: Vec<Loaded> = std::thread::scope(|s| {
            let all: Vec<_> = (0..4).map(|_| s.spawn(load)).collect();
            all.into_iter()
                .filter_map(|t| t.join().expect("loads or not"))
                .collect()
        });
        assert_eq!(loaded.len(), 1);
        for m in loaded {
            rig.host.unload(&m.m, Duration::from_secs(10)).expect("unload");
        }
    }
    rig.rt.shutdown();
}

#[test]
fn a_last_turn_that_does_not_end_is_ended_and_the_module_restarts() {
    let rig = Rig::new();
    let m = rig.load("m", Loops::LastTurn);
    until("it runs", || rig.host.status(&m.m) == ModStatus::Running);
    for n in 1..=2 {
        rig.host.restart(&m.m, "asked");
        let took = until("it restarts", || {
            m.m.health().restarts == n && rig.host.status(&m.m) == ModStatus::Running
        });
        assert!(took >= Duration::from_millis(200), "it had its time: {took:?}");
    }
    rig.host.unload(&m.m, Duration::from_secs(10)).expect("unload");
    rig.rt.shutdown();
}

#[test]
fn a_guest_that_loops_where_nobody_asks_it_is_ended_too() {
    let rig = Rig::new();
    let m = rig.load("m", Loops::OutPtr);
    let since = |m: &Loaded| m.m.health().in_call_since_ns;
    until("it is entered", || since(&m) != 0);
    // It loops again each time that it has started. If it is asked before it gets there, it is not let in at all.
    let mut asked = 0;
    while m.m.health().kills < 2 {
        asked += 1;
        assert!(asked < 100, "nobody ends it: {:?}", m.m.health());
        let before = since(&m);
        rig.host.restart(&m.m, "asked");
        until("the next is entered", || ![0, before].contains(&since(&m)));
    }
    rig.host.unload(&m.m, Duration::from_secs(10)).expect("unload");
    rig.rt.shutdown();
}

#[test]
fn interrupts_for_one_module_are_no_ticks_of_another() {
    let rig = Rig::new();
    // On two workers, both on one engine.
    let bystander = rig.load("bystander", Loops::Setup);
    until("it is inside", || rig.host.instance_held(&bystander.m));
    rig.host.set_throttle_pct(&bystander.m, 90);
    let m = rig.load("m", Loops::LastTurn);
    until("it runs", || rig.host.status(&m.m) == ModStatus::Running);
    for n in 1..=3 {
        rig.host.restart(&m.m, "asked");
        until("it restarts", || {
            m.m.health().restarts == n && rig.host.status(&m.m) == ModStatus::Running
        });
    }
    let h = bystander.m.health();
    assert_eq!((h.ticks, h.throttled_ns), (0, 0));
    rig.host.unload(&bystander.m, Duration::from_secs(10)).expect("unload");
    rig.host.unload(&m.m, Duration::from_secs(10)).expect("unload");
    rig.rt.shutdown();
}
