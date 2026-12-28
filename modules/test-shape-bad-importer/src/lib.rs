//! Test module importing `shape-fp/SharedMsg@1` and `shape-fp/SharedState@1` with a mismatched
//! wire layout (`ShapeBadMsg` / `ShapeBadState`), to verify bind-time shape fingerprint refusal.
use funga_stroma::{In, Read, Reply, Setup, SetupError, To};
use test_data_types::{PingCmd, ShapeBadMsg, ShapeBadState};

async fn on_ping(m: In<PingCmd>, bad_to: To<ShapeBadMsg>, bad_st: Read<ShapeBadState>) -> Reply<u64> {
    let _ = bad_st.get();
    let _ = bad_to.ask(ShapeBadMsg { a: 1, c: true }).await;
    Reply(m.0)
}

#[funga_stroma::module(
    name = "shape-bad-imp",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [PingCmd],
    needs = [
        call(ShapeBadMsg),
        read(ShapeBadState),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let ping = s.message::<PingCmd>(());
    let bad_to = s.import_message::<ShapeBadMsg>(());
    let bad_st = s.import_state::<ShapeBadState>(());
    s.actor(on_ping, (ping, bad_to, bad_st));
    Ok(())
}
