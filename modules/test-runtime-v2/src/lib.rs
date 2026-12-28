use funga_stroma::Setup;
use test_runtime_types::{
    AsyncIncReq, AsyncState, BumpBothReq, CrashTraceWireReq, DerivedState, EchoReq, EqSetReq, ExtPeerVal, ExtSlowReq,
    ExtWhoReq, FamCmd, FamSummary, Item, PeerStatusReq, PubIncReq, PubState, ReadBothReq, ReadCfgReq, SharedSecret,
    SlowReq, SmuggleState, SmuggleStealReq, SmuggleWriteReq, SpinReq, SysCmd, TrapReq, build_runtime_module,
};

#[funga_stroma::module(
    "rt-test",
    memory_soft = 8388608,
    opt_clock,
    opt_random,
    export_open = [
        PubState, DerivedState, EchoReq, SlowReq, TrapReq, SpinReq, EqSetReq, PubIncReq,
        BumpBothReq, ReadBothReq, FamCmd, FamSummary, AsyncState, AsyncIncReq,
        SmuggleState, SmuggleWriteReq, SmuggleStealReq, PeerStatusReq, ReadCfgReq, SysCmd
    ],
    export_dynamic = [Item],
    needs = [
        opt_read(ExtPeerVal),
        opt_call(ExtSlowReq),
        opt_call(ExtWhoReq),
        opt_read(SharedSecret),
        opt_call(CrashTraceWireReq),
    ],
)]
fn entry(s: &mut Setup) {
    build_runtime_module(2, s);
}
