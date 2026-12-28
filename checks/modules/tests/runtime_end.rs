//! A spinning WebAssembly module cannot hold up runtime shutdown even when no epoch ticker is running.
use funga_stroma::Runtime;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::LoadOpts;
use funga_stroma_host::wt::{Interrupt, WtConfig, engine as wt_engine};
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(10);

fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < LIMIT, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_spinning_module_does_not_hold_the_end() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_h, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let eng = wt_engine(WtConfig {
        interrupt: Interrupt::Epoch,
        async_yield: true,
        ticks_per_check: 1,
        epoch_tick: None,
        ..Default::default()
    })
    .unwrap();
    let wasm = module_tests::synthetic::build_spinner_wasm("spinner");
    let opts = LoadOpts {
        name: Some("spinner".into()),
        ..Default::default()
    };
    let _spinner = host.load(&wasm, &eng, &Arrangement::for_runtime(&rt), opts).unwrap();
    // One module worker: when it stays inside a single poll for 50 ms, the module is spinning.
    let sched = rt.host_sched().unwrap().clone();
    until("the module spins", || {
        let polls = || sched.groups().iter().map(|g| g.counter_snapshot().polls).sum::<u64>();
        let (a, busy) = (polls(), sched.worker_counter_snapshot().active_workers_in_run);
        std::thread::sleep(Duration::from_millis(50));
        busy == 1 && sched.worker_counter_snapshot().active_workers_in_run == 1 && polls() == a
    });
    let end = rt.end_watch();
    drop(rt);
    assert!(end.wait(LIMIT), "{end:?}");
    assert!(end.has_ended());
}
