# funga-stroma

Stroma is a runtime and actor library for Rust. An application is a list of plugins; a plugin declares slots and wires
small functions to them.

```rust
use funga_stroma::{Face, In, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To};

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "counter/Count@1", key = ())]
pub struct Count(pub i32);

#[derive(Debug, Clone, Message)]
#[message(name = "counter/Add@1", key = ())]
pub struct Add(pub i32);

fn on_add(m: In<Add>, count: &mut Count) {
    count.0 += m.value().0;
}

pub struct Counter;

/// What others may use of it.
#[derive(Clone, Face)]
pub struct CounterFace {
    pub count: Read<Count>,
    pub add: To<Add>,
}

impl Plugin for Counter {
    type Face = CounterFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<CounterFace, SetupError> {
        let count = s.state::<Count>(());
        let add = s.message::<Add>(());
        s.group(count).on(add, on_add);
        Ok(CounterFace { count: count.read_only(), add })
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `Runtime::builder().build()` is the real thing; a test steps the same plugins, with a clock of its own.
    let rt = Runtime::stepped(42);
    let (_plugin, counter) = rt.add(Counter, ())?;
    counter.add.try_send(Add(2))?;
    counter.add.try_send(Add(3))?;
    rt.run_until_settled(1_000);
    assert_eq!(counter.count.get(), Ok(Some(Count(5))));
    Ok(())
}
```

- What a handler writes and sends is held back until it returns, and dropped if it fails. A message whose receiver goes
  away at that very moment is reported in the runtime's log.
- A state has one writer, the group that owns it; others watch it.
- Every message queue has a bound, and a full one says so.
- The same plugin can be built as a WebAssembly module. `funga-stroma-host` loads such modules.

[The guide](https://docs.rs/funga-stroma/latest/funga_stroma/guide/) goes from a first plugin through groups, sending,
windows, timers, tests and WebAssembly modules to shutdown.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
