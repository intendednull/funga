//! A WASM module handler cannot decline yet, so `declines_on` in a module fails its setup with the
//! limit named instead of being accepted and ignored.
use funga_stroma::Runtime;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::time::Duration;

#[test]
fn declines_on_in_a_module_is_a_setup_error_naming_the_limit() {
    let wasm = module_tests::wasm("test-decline");
    let rt = Runtime::stepped(59);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let loaded = host
        .load(
            &wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("decline-test".into()),
                ..Default::default()
            },
        )
        .expect("load");
    let mut status = host.status(&loaded.m);
    for _ in 0..60 {
        if matches!(status, ModStatus::Failed(_)) {
            break;
        }
        let _ = rt.run_until_settled(2_000);
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
        status = host.status(&loaded.m);
    }
    match status {
        ModStatus::Failed(why) => assert!(
            why.contains("cannot decline"),
            "the setup error must name the limit: {why}"
        ),
        other => panic!("`declines_on` in a module must fail its setup, got {other:?}"),
    }
    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    rt.remove(h_core);
}
