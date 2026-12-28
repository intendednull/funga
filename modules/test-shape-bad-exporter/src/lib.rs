//! Test module exporting `shape-fp/SharedMsg@1` and `shape-fp/SharedState@1` with a mismatched
//! wire layout (`ShapeBadMsg` / `ShapeBadState`), to verify bind-time shape fingerprint refusal.
use funga_stroma::{In, Reply, Setup, SetupError};
use test_data_types::{ShapeBadMsg, ShapeBadState};

fn on_bad(m: In<ShapeBadMsg>) -> Reply<u64> {
    Reply(u64::from(m.a))
}

#[funga_stroma::module(
    name = "shape-bad-exp",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [ShapeBadMsg, ShapeBadState],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let msg = s.message::<ShapeBadMsg>(());
    let _st = s.state_with((), ShapeBadState { x: 9 });
    s.actor(on_bad, msg);
    Ok(())
}
