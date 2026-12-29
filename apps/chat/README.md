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
| [`relay`](relay) | headless relay plugin on Stroma: routes frames by room and peer to per-connection mailboxes without reading bodies |
| [`relay-server`](relay-server) | WebSocket relay server hosting `relay` over Armillaria (`cargo run -p chat-relay-server -- --listen 127.0.0.1:0`) |
| [`modules/`](modules) | WebAssembly modules: `room` (log, membership, attachments, presence), `crypto` (keys and sealing), plus `recorder` and `snoop` for tests |
| [`harness`](harness) | shared client assembly, stepped and multi-threaded test clusters, hostile-peer and await-point crash sweeps, and `chat-driver` |

Each client runs one `crypto` module beside one `room` module per room, backed by Trametes
storage. The relay sees only outer routing headers and sealed payloads.

`relay-server` is a WebSocket relay built as a Stroma plugin over Armillaria
(`funga-armillaria`). It hosts `relay` as the single router and mounts a child scope per open
connection (`Setup::for_each_in`) for framing, three-class prioritized outbound queues
(`Rel > Disp > Bulk`; `Disp` drops its oldest entry when full, while `Rel` and `Bulk` refuse
new frames without dropping queued ones), and socket pacing (up to 16 KiB in flight per
connection, so a newly arrived `Rel` frame waits behind at most 16 KiB plus one frame already
being written).

## Not here yet

There is no client with a window yet: the modules and relay are driven by `harness` and its
test suites (`checks/chat.sh`). Set `CHAT_SWEEP_SEEDS` to run the crash sweeps over more
seeds (default `1`).
