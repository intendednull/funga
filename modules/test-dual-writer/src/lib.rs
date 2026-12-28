//! Test module where two actors claim the same state slot so setup ends with `NeverStarted`.
use funga_stroma::{In, Message, Out, Setup, State};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dual-writer/Val@1", key = ())]
pub struct DualVal(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dual-writer/SetA@1", key = ())]
pub struct SetA(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dual-writer/SetB@1", key = ())]
pub struct SetB(pub u32);

fn write_a(m: In<SetA>) -> Out<DualVal> {
    DualVal(m.0)
}

fn write_b(m: In<SetB>) -> Out<DualVal> {
    DualVal(m.0)
}

#[funga_stroma::module(
    "dual-writer",
    export_open = [DualVal, SetA, SetB],
)]
fn entry(s: &mut Setup) {
    let val = s.state::<DualVal>(());
    let a = s.message::<SetA>(());
    let b = s.message::<SetB>(());
    s.actor_to(write_a, a, val);
    s.actor_to(write_b, b, val);
}
