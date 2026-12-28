# funga-stroma-host

Loads WebAssembly modules into a [funga-stroma](https://crates.io/crates/funga-stroma) runtime while it runs, with
Wasmtime as the engine: permissions (a module gets what the host's policy or its user grants;
the default policy grants the clock, random numbers and what others offer openly), limits on memory and time, swapping a module for a newer
one with its state kept, and restart after a crash. It also has the plugins that serve modules: clock, random, log.

**Load only modules you trust for now.** Permissions and limits are there and are being hardened; until this note is
gone, don't rely on them against a module written to break them.

Early development: any release may break.

Licensed under either of Apache-2.0 or MIT, at your option.
