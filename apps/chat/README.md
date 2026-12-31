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

## Relay transport in 0.2

Connect with a WebSocket client. Send one encoded `WireMsg` per binary message,
starting with `Hello` (up to 4 KiB), then `Frame`. Clients using the old TCP
length prefix should remove it and use `WireMsg::to_bytes` and
`WireMsg::from_bytes` with Stroma's `Codec` trait. The raw TCP listener and
the `chat_wire` helpers `read_msg` and `write_msg` have been removed.

The CLI prints the listening address and accepts `stats`, `drop_conn` and
`quit` over JSON lines on stdin. Remove `--sndbuf` from old invocations. Use
`--qr`, `--qd` and `--qb` for the three queue capacities or `--queue-frames`
to set all three. The `stats` response reports `accepted` for bindings in
place of separate `tcp_accepted` and `ws_accepted` fields.

Armillaria owns the sockets. The server uses `Setup::for_each_serving` to
mount a session, outbound queue and writer for each connection. After the
current frame drains, the writer takes the oldest frame from the highest
priority nonempty queue. Reliable frames go first, then display updates,
then bulk transfers. A full display queue evicts its oldest entry. The other
queues refuse new frames when full. A live drain means the local writer
finished, with no guarantee of receipt by the peer.

## Not here yet

There is no client with a window yet: the modules and relay are driven by `harness` and its
test suites (`checks/chat.sh`). Set `CHAT_SWEEP_SEEDS` to run the crash sweeps over more
seeds (default `1`).
