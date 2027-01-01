# Funga

Crates for building applications out of actors, in Rust.

The first of them is **Stroma**, a runtime and actor library. An application is a list of plugins. A plugin declares
slots (states, messages, events) and wires small functions to them; the runtime owns the slots and runs the functions.
What a handler writes and sends is held back until it returns, and dropped if it fails. The same code can run natively or
as a WebAssembly module, and a runtime can be stepped by a test, with its own clock and a seed.

**This is early.** Much will still change. Changes that break your code come with a new minor version (0.2, 0.3), and
[CHANGES.md](CHANGES.md) says what to do about them.

To begin, `cargo add funga-stroma` and read [the guide](https://docs.rs/funga-stroma/latest/funga_stroma/guide/). It goes
from a first plugin to tests, WebAssembly modules and shutdown.

| Crate | What it is |
|---|---|
| [`funga-stroma`](crates/funga-stroma) | what applications, plugins and modules are written against |
| [`funga-stroma-host`](crates/funga-stroma-host) | loads WebAssembly modules: permissions, limits, swap, supervision |
| [`funga-stroma-core`](crates/funga-stroma-core) | the engine behind it: slots, scheduler, commits, the stepped runtime |
| [`funga-stroma-macros`](crates/funga-stroma-macros) | the derives and `#[module]` |
| [`funga-stroma-wire`](crates/funga-stroma-wire) | how a module says what it is, needs and offers |
| [`funga-trametes`](crates/funga-trametes) | storage: values by key, states that come back after a restart, logs |
| [`funga-armillaria`](crates/funga-armillaria) | WebSocket server and outbound client plugins for Stroma |
| [`funga-xylaria`](crates/funga-xylaria) | supervised child processes and pseudo-terminals as Stroma plugins (Unix) |
| [`funga-mycena`](crates/funga-mycena) | user interfaces: every screen is a plugin, and a test can click and type without a window |
| [`funga-mycena-pictures`](crates/funga-mycena-pictures) | reads and scales PNG, JPEG, WebP and GIF pictures for Mycena, within set limits |

The tests run on Linux and macOS, and on Windows for all crates but `funga-stroma-host` and `funga-xylaria`.

**Load only modules you trust for now.** Permissions and limits are there and are being hardened; until this note is
gone, don't rely on them against a module written to break them.

`modules/` holds small example modules that can also run as plugins of a native program; tests hold the two against each
other. `apps/` holds applications that drive the libraries. The first is a [group chat](apps/chat), encrypted between its members: its
rules and its cryptography run as WebAssembly modules, tests break its network and crash its modules, and a relay server passes frames
on without looking into them. The cryptography has not been audited, and there is no user interface yet. The relay runs with

    cargo run -p chat-relay-server -- --listen 127.0.0.1:0

## Checks

`checks/` has one script for each job of the CI. They need Linux with Bash, Git and the Rust
version of `rust-toolchain.toml` (plus Python 3 for `checks/shared-state.sh`):

    checks/lint.sh && checks/test.sh && checks/modules.sh

CI runs `checks/shared-state.sh` and fails on unexplained locks, atomics, OS
threads, non-Stroma channels and discarded `try_send` results in apps, modules,
examples and Rust documentation blocks. This includes the chat relay, server and
harness. Run the same command before pushing. For intentional cases, explain
ownership with `// outside the runtime: <owner>` or recovery with
`// may be lost: <who recovers>`. Use `--self-test` for the checker's fixtures
and `--warn` for a local report that always exits successfully on findings.

## Licence

Either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Code that came from others is listed
in [THIRD-PARTY.md](THIRD-PARTY.md).

Unless you say otherwise, any contribution that you hand in for inclusion is licensed the same way, without further terms.
