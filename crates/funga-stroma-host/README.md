# funga-stroma-host

Loads WebAssembly modules into a [funga-stroma](https://crates.io/crates/funga-stroma) runtime while it runs, with Wasmtime as the engine:

```rust
let host = Host::attach(&rt)?;
host.grants().allow_state::<Bonus>("counter", "host")?;
let counter = host.load_file("example_counter.wasm").name("counter").start(Duration::from_secs(10))?;
let total = rt.block_on(counter.ask(Step(5)))??;
```

`Host::attach` begins strictly: limits on memory, on the work and the time of each turn, and on logging, and nothing is permitted,
not even the clock, random numbers or what other modules offer openly. Everything else can be set through `Host::builder(&rt)` and
`LoadOpts`: an engine of your own, other limits, a policy that grants by itself, restarts after a crash. A module can be swapped for a
newer one with its state kept. The crate also has the plugins that serve modules: clock, random, log, health, and supervision.

**Load only modules you trust for now.** Permissions and limits are there and are being hardened; until this note is
gone, don't rely on them against a module written to break them.

Tested on Linux and macOS, not yet on Windows.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
