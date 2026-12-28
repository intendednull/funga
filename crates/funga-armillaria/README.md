# funga-armillaria

WebSocket server and outbound client plugins for [funga-stroma](https://crates.io/crates/funga-stroma).

- `Transport`: a WebSocket listener (TCP or in-process `MemoryNet` for stepped tests) that publishes open connections as
  a Stroma family, enforces per-connection outbound high-water backpressure, supports message-size limits (including a
  tighter pre-admission limit via `ConnBuffers::let_send_all`) and a late-stage `LastLook` filter, and requires an
  explicit admission choice (`Who::Everybody` or `Who::Asked(gate::Gate)`) before any handshake runs.
- `WsClient`: an outbound WebSocket dialer (`ws://`, by socket address, DNS host name, or `MemoryNet`) with optional
  protocol ping keepalive, lifecycle events (`ConnEvent`), and shared tagged connection IDs (`ConnIdAllocator`).
- `gate`: pre-handshake HTTP head inspection so requests can be accepted (`Verdict::Take`), rejected with a WebSocket
  close (`Verdict::TakeAndClose`), answered with a plain HTTP reply (`Verdict::Answer`), or handed off to a stream
  handler (`Verdict::Hand`).

What it does **not** have:

- **No TLS (`wss://` or HTTPS)**: `WsClient` refuses `wss://` rather than downgrading; terminate TLS in front of the
  listener or use a TLS-capable wrapper if you need encrypted sockets.
- **No HTTP beyond the WebSocket handshake**: `gate` reads a single HTTP/1.1 request head so a consumer can authorise
  upgrades, return small replies, or take over the raw stream; it is not a general HTTP server (no keep-alive, chunked
  decoding, or routing).

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
