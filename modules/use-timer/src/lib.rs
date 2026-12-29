//! A repeating tick, and a timer with a name: arming it again replaces it, and it outlives a restart of the module.
use funga_stroma::{CallError, Face, In, Key, Message, Plugin, Read, Reply, Setup, SetupError, State, To};
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Heartbeats@1", key = ())]
pub struct HeartbeatTicks {
    pub periodic_ticks: u64,
    pub reminders: Vec<String>,
    pub cold_starts: u32,
    pub restarts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/ArmReminder@1", key = (), reply = Result<(), CallError>)]
pub struct ArmReminderCmd {
    pub delay_ms: u64,
    pub label: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/BootMark@1", key = (), reply = ())]
struct BootMark {
    restarted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PeriodicTick@1", key = (), reply = ())]
struct PeriodicTick;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/ReminderFired@1", key = (), reply = ())]
struct ReminderFired(String);

#[derive(Clone, Face)]
pub struct UseTimerFace {
    pub heartbeats: Read<HeartbeatTicks>,
    pub arm_reminder: To<ArmReminderCmd>,
}

fn on_boot(m: In<BootMark>, st: &mut HeartbeatTicks) {
    if m.value().restarted {
        st.restarts = st.restarts.saturating_add(1);
    } else {
        st.cold_starts = st.cold_starts.saturating_add(1);
    }
}

fn on_periodic(_tick: In<PeriodicTick>, st: &mut HeartbeatTicks) {
    st.periodic_ticks = st.periodic_ticks.saturating_add(1);
}

fn on_reminder(fired: In<ReminderFired>, st: &mut HeartbeatTicks) {
    st.reminders.push(fired.value().0.clone());
}

fn on_arm_reminder(cmd: In<ArmReminderCmd>, fire_to: To<ReminderFired>) -> Reply<Result<(), CallError>> {
    let req = cmd.value();
    // Re-arming `"reminder"` replaces the one that is pending; it outlives
    // a restart of the module with the time that it has left.
    Reply(funga_stroma::after(
        "reminder",
        Duration::from_millis(req.delay_ms),
        fire_to,
        ReminderFired(req.label.clone()),
    ))
}

pub fn wire_use_timer(s: &mut Setup, period: Duration) -> Result<UseTimerFace, SetupError> {
    let state = s.state::<HeartbeatTicks>(());
    let boot = s.private_message::<BootMark>(());
    let tick = s.private_message::<PeriodicTick>(());
    let reminder_fired = s.private_message::<ReminderFired>(());
    let arm_reminder = s.message::<ArmReminderCmd>(());

    s.group(state)
        .on(boot, on_boot)
        .on(tick, on_periodic)
        .on(reminder_fired, on_reminder);

    s.actor(on_arm_reminder, (arm_reminder, reminder_fired));
    s.every(period, tick, PeriodicTick);
    boot.try_send(BootMark {
        restarted: funga_stroma::was_restarted(),
    })
    .map_err(|e| {
        SetupError::new(
            "use-timer",
            format!("failed to enqueue boot mark: {e}"),
            "check BootMark queue limits",
        )
    })?;

    Ok(UseTimerFace {
        heartbeats: state.read_only(),
        arm_reminder,
    })
}

pub struct UseTimerExamplePlugin {
    pub period: Duration,
}

impl Default for UseTimerExamplePlugin {
    fn default() -> Self {
        Self {
            period: Duration::from_millis(50),
        }
    }
}

impl Plugin for UseTimerExamplePlugin {
    type Face = UseTimerFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        wire_use_timer(s, self.period)
    }
}

#[funga_stroma::module(
    name = "use-timer",
    version = "1.0.0",
    exports = [HeartbeatTicks, ArmReminderCmd],
    needs = [clock],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let _ = wire_use_timer(s, Duration::from_millis(50))?;
    Ok(())
}
