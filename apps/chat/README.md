# Chat

An end-to-end encrypted group chat built on Stroma and Trametes. Peers keep rooms in sync
through a stateless relay that forwards sealed frames without reading them, with membership,
catch-up, attachments, presence, and per-peer HPKE / Ed25519 encryption running inside
WebAssembly modules.

**Unaudited cryptography:** the cryptography in `crypto-core` and `modules/crypto` has not
been audited. Do not rely on it to protect real messages.

## Parts

| Path | What it is |
|---|---|
| [`proto`](proto) | shared types: events, room state, wire envelopes, storage records, and BLAKE3 proofs |
| [`wire`](wire) | framing between a client and the relay server |
| [`crypto-core`](crypto-core) | RFC 9180 HPKE, Ed25519, ChaCha20-Poly1305, BLAKE3, and deterministic CBOR wire encoding (native and wasm32) |
| [`relay`](relay) | headless relay plugin on Stroma: routes frames by room and peer without reading bodies |
| [`relay-server`](relay-server) | TCP and WebSocket server hosting `relay` (`cargo run -p chat-relay-server -- --listen 127.0.0.1:0`) |
| [`modules/`](modules) | WebAssembly modules: `room` (log, membership, attachments, presence), `crypto` (keys and sealing), plus `recorder` and `snoop` for tests |
| [`harness`](harness) | shared client assembly, stepped and multi-threaded test clusters, hostile-peer and await-point crash sweeps, and `chat-driver` |

Each client runs one `crypto` module beside one `room` module per room, backed by Trametes
storage. The relay sees only outer routing headers and sealed payloads.

**Don't take `relay-server` as a model.** It is older than Armillaria, our crate for WebSockets, and still keeps its
connections, queues and counters behind threads, locks and atomics of its own. With Stroma they belong in states and
handlers, as in `relay` and the modules. It is going to be rebuilt that way.

## Not here yet

There is no client with a window yet: the modules and relay are driven by `harness` and its
test suites (`checks/chat.sh`). Set `CHAT_SWEEP_SEEDS` to run the crash sweeps over more
seeds (default `1`).
