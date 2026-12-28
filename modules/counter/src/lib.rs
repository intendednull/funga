//! Example counter module from `funga_stroma::guide::modules`.
// guide:module:start
use funga_stroma::{Face, In, Key, Message, Opt, Plugin, Read, Reply, Setup, SetupError, State, To};

/// `$module/` is replaced by the loaded module instance name, so one `.wasm` binary can load twice.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Counter@1", key = ())]
pub struct Counter {
    pub value: u64,
    pub restarted: bool,
}

#[derive(Debug, Clone, Message)]
#[message(name = "$module/Step@1", key = (), reply = u64)]
pub struct Step(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "bonus/Bonus@1", key = ())]
pub struct Bonus(pub u64);

fn on_step(m: In<Step>, c: &mut Counter, bonus: Opt<Bonus>) -> Reply<u64> {
    let extra = bonus.value().map_or(0, |b| b.0);
    c.value += m.into_inner().0 + extra;
    Reply(c.value)
}

#[derive(Clone, Face)]
pub struct CounterFace {
    pub counter: Read<Counter>,
    pub step: To<Step>,
}

pub fn wire(s: &mut Setup) -> CounterFace {
    let counter = s.state_with(
        (),
        Counter {
            value: 0,
            restarted: s.was_restarted(),
        },
    );
    let step = s.message::<Step>(());
    let bonus = s.import_optional_state::<Bonus>(());
    s.group(counter).on_with(step, on_step, bonus);
    CounterFace {
        counter: counter.read_only(),
        step,
    }
}

// Native plugin entry:
pub struct CounterPlugin;
impl Plugin for CounterPlugin {
    type Face = CounterFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<CounterFace, SetupError> {
        Ok(wire(s))
    }
}

// WebAssembly module entry (compiles on `wasm32-unknown-unknown` from the same `wire`):
#[funga_stroma::module(
    name = "counter",
    version = "1.0.0",
    description = "Adds incoming steps and an optional bonus.",
    exports = [Counter, Step],
    needs = [opt_read(Bonus)],
)]
fn entry(s: &mut Setup) {
    let _ = wire(s);
}
// guide:module:end
