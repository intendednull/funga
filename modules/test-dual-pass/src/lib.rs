//! Test module where two `Watch` pass nodes claim the same state slot so setup ends with `NeverStarted`.
use funga_stroma::{Out, Setup, State, Watch};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dual-pass/Src@1", key = ())]
pub struct SrcVal(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dual-pass/Out@1", key = ())]
pub struct OutVal(pub u32);

fn pass_a(x: Watch<SrcVal>) -> Out<OutVal> {
    OutVal(x.0 + 1)
}

fn pass_b(x: Watch<SrcVal>) -> Out<OutVal> {
    OutVal(x.0 + 2)
}

#[funga_stroma::module(
    "dual-pass",
    export_open = [SrcVal, OutVal],
)]
fn entry(s: &mut Setup) {
    let src = s.state_with((), SrcVal(5));
    let out = s.state::<OutVal>(());
    s.actor_to(pass_a, src, out);
    s.actor_to(pass_b, src, out);
}
