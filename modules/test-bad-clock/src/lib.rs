//! Negative test module: declares `opt_clock` (`core/Now@1` optional) and illegally calls plain
//! `funga_stroma::now_ns()` and `funga_stroma::wall_now_ns()`. Must fail at load/setup and swap.

use funga_stroma::{In, Message, Reply, Setup};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Ping@1", key = (), reply = (u64, i64))]
pub struct BadClockPing;

fn on_ping(_m: In<BadClockPing>) -> Reply<(u64, i64)> {
    Reply((funga_stroma::now_ns(), funga_stroma::wall_now_ns()))
}

#[funga_stroma::module(
    name = "bad-clock",
    opt_clock,
    exports = [BadClockPing],
)]
fn entry(s: &mut Setup) {
    let ping = s.message::<BadClockPing>(());
    s.actor(on_ping, ping);
}
