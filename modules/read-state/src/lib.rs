//! Reads a state of another module that it needs, and one that it can do without.
use funga_stroma::{Face, Key, OptWatch, Out, Plugin, Read, Setup, SetupError, State, Watch};

/// Required state published by the `"sensor"` module/plugin.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "Reading@1", key = ())]
pub struct SensorReading {
    pub celsius_milli: i64,
}

/// Optional calibration offset published by `"bonus"` (may be ungranted or revoked at runtime).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "Offset@1", key = ())]
pub struct BonusOffset {
    pub delta_milli: i64,
}

/// Summary published by this reader module.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Summary@1", key = ())]
pub struct DashboardSummary {
    pub effective_milli: i64,
    pub bonus_active: bool,
    pub updates: u32,
}

#[derive(Clone, Face)]
pub struct ReadStateFace {
    pub summary: Read<DashboardSummary>,
}

fn compute_summary(
    reading: Watch<SensorReading>,
    bonus: OptWatch<BonusOffset>,
    prev: funga_stroma::Local<u32>,
) -> Out<DashboardSummary> {
    let mut updates = prev;
    *updates = updates.saturating_add(1);
    let base = reading.value().celsius_milli;
    let (delta, active) = match bonus.value() {
        Some(b) => (b.delta_milli, true),
        None => (0, false),
    };
    Out(DashboardSummary {
        effective_milli: base.saturating_add(delta),
        bonus_active: active,
        updates: *updates,
    })
}

pub fn wire_read_state(s: &mut Setup) -> ReadStateFace {
    let sensor = s.import_state_from::<SensorReading>("sensor", ());
    let bonus = s.import_optional_state_from::<BonusOffset>("bonus", ());
    let summary = s.state::<DashboardSummary>(());
    s.actor_to(
        compute_summary,
        (sensor, bonus, funga_stroma::local_default::<u32>()),
        summary,
    );
    ReadStateFace {
        summary: summary.read_only(),
    }
}

/// The same as a plugin of a native program.
pub struct ReadStateExamplePlugin;

impl Plugin for ReadStateExamplePlugin {
    type Face = ReadStateFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(wire_read_state(s))
    }
}

#[funga_stroma::module(
    name = "read-state",
    version = "1.0.0",
    exports = [DashboardSummary],
    needs = [
        read("sensor", SensorReading),
        opt_read("bonus", BonusOffset),
    ],
)]
fn entry(s: &mut Setup) {
    let _ = wire_read_state(s);
}
