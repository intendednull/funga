//! Application and plugin code depending on `funga-stroma` and `funga-stroma-host` cannot reach
//! internal engine, seam, or factory entry points.

use funga_stroma::Runtime;
use funga_stroma_host::core_plugins::ModuleLoaderFace;
use funga_stroma_host::module::Host;

fn bad_engine_reachin(host: &Host, loader: &ModuleLoaderFace) {
    let _eng: Option<funga_stroma_host::engine::EngineState<'static>> = None;
    let _f = funga_stroma_host::engine::load_with_factory;
    let _s = funga_stroma_host::engine::swap_with_factory_async;
    let _ = Runtime::from_seam(());
    let _ = host.load_with_factory();
    let _ = host.swap_with_factory_async();
    let _ = loader.load_with_factory();
    let _ = loader.set_imports();
    let _host_state_system = funga_stroma_host::guest::HostState::system;
}

fn main() {
    let _ = bad_engine_reachin;
}
