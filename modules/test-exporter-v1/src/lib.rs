//! Test exporter module (version 1) for exporter-rebirth rebinding and open-export tests.
use funga_stroma::Setup;
use test_ops_types::{ExpBump, ExpCall, ExpDynItem, ExpEv, ExpOpenCmd, ExpOpenState, ExpState, build_exporter};

#[funga_stroma::module(
    "rebind-exp",
    memory_soft = 4194304,
    exports = [ExpState, ExpCall, ExpBump, ExpEv],
    export_open = [ExpOpenState, ExpOpenCmd],
    export_dynamic = [ExpDynItem],
)]
fn entry(s: &mut Setup) {
    build_exporter(1, s);
}
