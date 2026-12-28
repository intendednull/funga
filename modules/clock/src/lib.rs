//! Asks for the time of its runtime, and can do without.
use funga_stroma::{Face, In, Key, Message, Plugin, Reply, Setup, SetupError, To};

/// Answers the runtime's time in nanoseconds, or nothing if this instance may not know it.
#[derive(Debug, Clone, Message)]
#[message(name = "$module/Time@1", key = (), reply = Option<u64>)]
pub struct Time;

#[derive(Clone, Face)]
pub struct ClockFace {
    pub time: To<Time>,
}

fn on_time(_: In<Time>) -> Reply<Option<u64>> {
    // `now_ns` would not do: it is for a module that cannot run without the clock, and marks this one as such.
    Reply(funga_stroma::try_now_ns().ok())
}

pub fn wire_clock(s: &mut Setup) -> ClockFace {
    let time = s.message::<Time>(());
    s.actor(on_time, time);
    ClockFace { time }
}

/// The same as a plugin of a native program.
pub struct ClockExamplePlugin;

impl Plugin for ClockExamplePlugin {
    type Face = ClockFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(wire_clock(s))
    }
}

#[funga_stroma::module(name = "clock", version = "1.0.0", exports = [Time], needs = [], opt_clock)]
fn entry(s: &mut Setup) {
    let _ = wire_clock(s);
}
