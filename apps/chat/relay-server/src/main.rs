//! `chat-relay-server` — the stateless relay as its own OS process.
//!
//! A TCP and WebSocket (RFC 6455) server on blocking sockets, one thread for each direction of a connection,
//! running `RelayPlugin` (`chat-relay`) on a headless Stroma `Runtime`.
//!
//! Per-class outbound queue discipline:
//! - Each connection holds three separate bounded FIFO queues: `rel`, `disp`, and `bulk` with
//!   configurable capacities `--qr` (default 64), `--qd` (default 16), `--qb` (default 32), each `>= 1`.
//! - Strict priority service order: `rel > disp > bulk`, one frame in service at a time per connection.
//! - `disp` queue full: drops the oldest `disp` frame (keeping the newest) and increments `queue_dropped_disp`.
//! - `rel` or `bulk` queue full: refuses the incoming frame (`queue_refused_rel` / `queue_refused_bulk`)
//!   without evicting any queued frame (`queue_dropped_rel == 0`, `queue_dropped_bulk == 0`).
//! - No class evicts another class's frame.
//!
//! Usage:
//!   `chat-relay-server --listen 127.0.0.1:0 [--qr 64] [--qd 16] [--qb 32] [--queue-frames N] [--sndbuf BYTES]`
//! Prints `{"listening":"<addr>"}` on stdout, then answers JSONL on stdin: `{"op":"stats"}` / `{"op":"quit"}`.

mod ws;

use chat_proto::{Envelope, FrameClass, PeerId, RoomId};
use chat_relay::{RelayConfig, RelayConnect, RelayDisconnect, RelayFace, RelayInbound, RelayOutbound, assemble_relay};
use chat_wire::{WireMsg, read_msg, write_msg};
use funga_stroma::{CallError, Codec, In, Key, Local, Plugin, Runtime, Setup, SetupError, local_with};
use parking_lot::{Condvar, Mutex};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

// Per-class outbound queues

#[derive(Default)]
struct ClassCounters {
    dropped_disp: AtomicU64,
    dropped_bulk: AtomicU64,
    dropped_rel: AtomicU64,
    refused_rel: AtomicU64,
    refused_bulk: AtomicU64,
    enqueued_rel: AtomicU64,
    enqueued_disp: AtomicU64,
    enqueued_bulk: AtomicU64,
    high_water: AtomicU64,
    written: AtomicU64,
}

#[derive(Clone, Copy)]
struct QueueCaps {
    qr: usize,
    qd: usize,
    qb: usize,
}

struct PerClassQueues {
    rel: VecDeque<Envelope>,
    disp: VecDeque<Envelope>,
    bulk: VecDeque<Envelope>,
}

impl PerClassQueues {
    fn new() -> Self {
        Self {
            rel: VecDeque::new(),
            disp: VecDeque::new(),
            bulk: VecDeque::new(),
        }
    }

    fn total_len(&self) -> usize {
        self.rel
            .len()
            .saturating_add(self.disp.len())
            .saturating_add(self.bulk.len())
    }

    /// Strict priority pop: `rel > disp > bulk`, FIFO within each class.
    fn pop_next(&mut self) -> Option<Envelope> {
        if let Some(e) = self.rel.pop_front() {
            return Some(e);
        }
        if let Some(e) = self.disp.pop_front() {
            return Some(e);
        }
        self.bulk.pop_front()
    }
}

struct ConnOut {
    queues: Mutex<PerClassQueues>,
    ready: Condvar,
    closed: AtomicBool,
    caps: QueueCaps,
}

impl ConnOut {
    fn new(caps: QueueCaps) -> Self {
        Self {
            queues: Mutex::new(PerClassQueues::new()),
            ready: Condvar::new(),
            closed: AtomicBool::new(false),
            caps: QueueCaps {
                qr: caps.qr.max(1),
                qd: caps.qd.max(1),
                qb: caps.qb.max(1),
            },
        }
    }

    /// Enqueue `env` into its class-specific queue:
    /// - `Rel`: refuse if `rel.len() >= qr` (`refused_rel += 1`, never drop).
    /// - `Disp`: if `disp.len() >= qd`, drop oldest `disp` (`dropped_disp += 1`) and push newest.
    /// - `Bulk`: refuse if `bulk.len() >= qb` (`refused_bulk += 1`, never drop).
    fn push(&self, env: Envelope, counters: &ClassCounters) {
        let mut qs = self.queues.lock();
        let accepted = match env.class {
            FrameClass::Rel => {
                if qs.rel.len() >= self.caps.qr {
                    counters.refused_rel.fetch_add(1, Ordering::Relaxed);
                    false
                } else {
                    qs.rel.push_back(env);
                    counters.enqueued_rel.fetch_add(1, Ordering::Relaxed);
                    true
                }
            }
            FrameClass::Disp => {
                while qs.disp.len() >= self.caps.qd {
                    if qs.disp.pop_front().is_some() {
                        counters.dropped_disp.fetch_add(1, Ordering::Relaxed);
                    }
                }
                qs.disp.push_back(env);
                counters.enqueued_disp.fetch_add(1, Ordering::Relaxed);
                true
            }
            FrameClass::Bulk => {
                if qs.bulk.len() >= self.caps.qb {
                    counters.refused_bulk.fetch_add(1, Ordering::Relaxed);
                    false
                } else {
                    qs.bulk.push_back(env);
                    counters.enqueued_bulk.fetch_add(1, Ordering::Relaxed);
                    true
                }
            }
        };
        if accepted {
            let total = qs.total_len() as u64;
            counters.high_water.fetch_max(total, Ordering::Relaxed);
        }
        drop(qs);
        if accepted {
            self.ready.notify_one();
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.ready.notify_all();
    }

    /// Wait for the next highest-priority frame (`rel > disp > bulk`), or `None` once closed.
    fn pop(&self) -> Option<Envelope> {
        let mut qs = self.queues.lock();
        loop {
            if self.closed.load(Ordering::SeqCst) {
                return None;
            }
            if let Some(e) = qs.pop_next() {
                return Some(e);
            }
            self.ready.wait_for(&mut qs, Duration::from_millis(200));
        }
    }
}

#[derive(Default)]
struct Router {
    conns: Mutex<BTreeMap<(RoomId, PeerId), Arc<ConnOut>>>,
    counters: ClassCounters,
}

impl Router {
    fn deliver(&self, env: Envelope) {
        let out = self.conns.lock().get(&(env.room.clone(), env.dst.clone())).cloned();
        if let Some(out) = out {
            out.push(env, &self.counters);
        }
    }
}

// Outbound routing actor

#[derive(Clone)]
struct RouterCtx(Arc<Router>);

fn on_outbound(ev: In<RelayOutbound>, router: Local<RouterCtx>) {
    router.0.deliver(ev.into_inner().envelope);
}

struct RouterPlugin {
    face: RelayFace,
    router: Arc<Router>,
}

impl Plugin for RouterPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let ctx = RouterCtx(self.router);
        s.actor(on_outbound, (self.face.outbound, local_with(move || ctx.clone())));
        Ok(())
    }
}

// Connections

struct Shared {
    rt: Runtime,
    face: RelayFace,
    router: Arc<Router>,
    caps: QueueCaps,
    sndbuf: Option<usize>,
    accepted: AtomicU64,
    tcp_accepted: AtomicU64,
    ws_accepted: AtomicU64,
    dropped_wrong_room: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Transport {
    Tcp,
    WebSocket,
}

fn read_wire_msg<R: Read>(
    transport: Transport,
    reader: &mut R,
    ws_writer: Option<&Arc<Mutex<BufWriter<TcpStream>>>>,
) -> std::io::Result<Option<WireMsg>> {
    match transport {
        Transport::Tcp => read_msg(reader),
        Transport::WebSocket => {
            let payload = ws::read_binary(reader, |ping_body| {
                if let Some(wm) = ws_writer {
                    let mut w = wm.lock();
                    ws::write_frame(&mut *w, 0xA, ping_body)?;
                }
                Ok(())
            })?;
            match payload {
                None => Ok(None),
                Some(bytes) => WireMsg::from_bytes(&bytes).map(Some).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("undecodable WebSocket wire message: {e:?}"),
                    )
                }),
            }
        }
    }
}

fn serve_conn(shared: Arc<Shared>, stream: TcpStream) {
    let _ = stream.set_nodelay(true);
    if let Some(n) = shared.sndbuf {
        let _ = socket2::SockRef::from(&stream).set_send_buffer_size(n);
    }
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut raw_reader = BufReader::new(read_half);
    let mut head = [0u8; 4];
    if raw_reader.read_exact(&mut head).is_err() {
        return;
    }

    let (transport, mut reader, ws_writer) = if &head == b"GET " {
        let mut w = BufWriter::new(stream);
        if let Err(e) = ws::accept_handshake(&head, &mut raw_reader, &mut w) {
            eprintln!("relay: WebSocket handshake failed: {e}; closing connection");
            return;
        }
        (
            Transport::WebSocket,
            ws::PrefixedReader::new(&[], raw_reader),
            Some(Arc::new(Mutex::new(w))),
        )
    } else {
        (
            Transport::Tcp,
            ws::PrefixedReader::new(&head, raw_reader),
            Some(Arc::new(Mutex::new(BufWriter::new(stream)))),
        )
    };

    let (room, peer) = match read_wire_msg(transport, &mut reader, ws_writer.as_ref()) {
        Ok(Some(WireMsg::Hello { room, peer })) => (room, peer),
        Ok(other) => {
            eprintln!("relay: connection did not start with Hello ({other:?}); closing it");
            return;
        }
        Err(e) => {
            eprintln!("relay: failed reading Hello: {e}; closing the connection");
            return;
        }
    };
    shared.accepted.fetch_add(1, Ordering::Relaxed);
    match transport {
        Transport::Tcp => shared.tcp_accepted.fetch_add(1, Ordering::Relaxed),
        Transport::WebSocket => shared.ws_accepted.fetch_add(1, Ordering::Relaxed),
    };

    let out = Arc::new(ConnOut::new(shared.caps));
    let previous = shared
        .router
        .conns
        .lock()
        .insert((room.clone(), peer.clone()), out.clone());
    if let Some(prev) = previous {
        prev.close();
    }
    let connect = shared.face.connect;
    let (r2, p2) = (room.clone(), peer.clone());
    let _ = shared.rt.block_on(async move {
        if let Ok(fut) = connect.start_ask(RelayConnect { room: r2, peer: p2 }).await {
            let _ = fut.await;
        }
    });

    // Writer: drains highest-priority class (`rel > disp > bulk`), 1 frame in service at a time.
    let writer_out = out.clone();
    let writer_router = shared.router.clone();
    let Some(writer_sock) = ws_writer.clone() else {
        out.close();
        return;
    };
    std::thread::spawn(move || {
        while let Some(env) = writer_out.pop() {
            let msg = WireMsg::Frame(env);
            let res = {
                let mut w = writer_sock.lock();
                match transport {
                    Transport::Tcp => write_msg(&mut *w, &msg).and_then(|()| w.flush()),
                    Transport::WebSocket => ws::write_binary(&mut *w, &msg.to_bytes()),
                }
            };
            if res.is_err() {
                break;
            }
            writer_router.counters.written.fetch_add(1, Ordering::Relaxed);
        }
        writer_out.close();
        let w = writer_sock.lock();
        let _ = w.get_ref().shutdown(std::net::Shutdown::Both);
    });

    // Reader: every frame must match the connection's subscribed room before entering the
    // relay plugin, which checks version and source peer and routes it.
    loop {
        match read_wire_msg(transport, &mut reader, ws_writer.as_ref()) {
            Ok(Some(WireMsg::Frame(envelope))) => {
                if envelope.room != room {
                    shared.dropped_wrong_room.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let inbound = shared.face.inbound;
                let msg = RelayInbound {
                    conn_peer: peer.clone(),
                    envelope,
                };
                match shared.rt.block_on(inbound.send(msg)) {
                    Ok(Ok(())) => {}
                    Ok(Err(CallError::Gone(_) | CallError::Stopped)) | Err(_) => break,
                    Ok(Err(e)) => {
                        eprintln!("relay: dropping inbound frame from `{peer}`: {e}");
                    }
                }
            }
            Ok(Some(WireMsg::Hello { .. })) => {
                eprintln!("relay: second Hello on one connection from `{peer}`; ignoring it");
            }
            Ok(None) | Err(_) => break,
        }
        if out.closed.load(Ordering::SeqCst) {
            break;
        }
    }
    out.close();

    // Only the connection that is still registered for (room, peer) may disconnect it.
    let still_mine = {
        let mut conns = shared.router.conns.lock();
        let mine = conns
            .get(&(room.clone(), peer.clone()))
            .is_some_and(|cur| Arc::ptr_eq(cur, &out));
        if mine {
            conns.remove(&(room.clone(), peer.clone()));
        }
        mine
    };
    if still_mine {
        let disconnect = shared.face.disconnect;
        let _ = shared.rt.block_on(async move {
            if let Ok(fut) = disconnect.start_ask(RelayDisconnect { room, peer }).await {
                let _ = fut.await;
            }
        });
    }
}

// Main

struct Args {
    listen: String,
    caps: QueueCaps,
    sndbuf: Option<usize>,
}

fn parse_cap(flag: &str, raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|e| format!("{flag}: {e}"))?;
    if n < 1 {
        return Err(format!("{flag} must be >= 1 (got {n})"));
    }
    Ok(n)
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        listen: "127.0.0.1:0".to_string(),
        caps: QueueCaps { qr: 64, qd: 16, qb: 32 },
        sndbuf: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let mut val = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match a.as_str() {
            "--listen" => args.listen = val("--listen")?,
            "--qr" => args.caps.qr = parse_cap("--qr", &val("--qr")?)?,
            "--qd" => args.caps.qd = parse_cap("--qd", &val("--qd")?)?,
            "--qb" => args.caps.qb = parse_cap("--qb", &val("--qb")?)?,
            "--queue-frames" => {
                let n = parse_cap("--queue-frames", &val("--queue-frames")?)?;
                args.caps = QueueCaps { qr: n, qd: n, qb: n };
            }
            "--sndbuf" => {
                args.sndbuf = Some(val("--sndbuf")?.parse().map_err(|e| format!("--sndbuf: {e}"))?);
            }
            other => {
                return Err(format!(
                    "unknown argument `{other}`; see the usage in the source header"
                ));
            }
        }
    }
    Ok(args)
}

fn stats_json(shared: &Shared) -> serde_json::Value {
    let st = shared.face.state.get().ok().flatten().unwrap_or_default();
    let c = &shared.router.counters;
    let enq_rel = c.enqueued_rel.load(Ordering::Relaxed);
    let enq_disp = c.enqueued_disp.load(Ordering::Relaxed);
    let enq_bulk = c.enqueued_bulk.load(Ordering::Relaxed);
    json!({
        "ok": true,
        "connections": st.connections.len(),
        "accepted": shared.accepted.load(Ordering::Relaxed),
        "tcp_accepted": shared.tcp_accepted.load(Ordering::Relaxed),
        "ws_accepted": shared.ws_accepted.load(Ordering::Relaxed),
        "forwarded": st.stats.forwarded,
        "dropped_disconnected": st.stats.dropped_disconnected,
        "dropped_spoofed": st.stats.dropped_spoofed,
        "dropped_bad_version": st.stats.dropped_bad_version,
        "dropped_wrong_room": shared.dropped_wrong_room.load(Ordering::Relaxed),
        "queue_dropped_disp": c.dropped_disp.load(Ordering::Relaxed),
        "queue_dropped_bulk": c.dropped_bulk.load(Ordering::Relaxed),
        "queue_dropped_rel": c.dropped_rel.load(Ordering::Relaxed),
        "queue_refused_rel": c.refused_rel.load(Ordering::Relaxed),
        "queue_refused_bulk": c.refused_bulk.load(Ordering::Relaxed),
        "enqueued_rel": enq_rel,
        "enqueued_disp": enq_disp,
        "enqueued_bulk": enq_bulk,
        "queue_high_water": c.high_water.load(Ordering::Relaxed),
        "enqueued": enq_rel.saturating_add(enq_disp).saturating_add(enq_bulk),
        "written": c.written.load(Ordering::Relaxed),
        "caps": { "qr": shared.caps.qr, "qd": shared.caps.qd, "qb": shared.caps.qb },
        "persisted_bytes": 0,
    })
}

fn bind_listener_reuse(listen: &str) -> std::io::Result<TcpListener> {
    use std::net::ToSocketAddrs;
    let addr = listen
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid listen addr"))?;
    let sock = socket2::Socket::new(socket2::Domain::for_address(addr), socket2::Type::STREAM, None)?;
    sock.set_reuse_address(true)?;
    sock.bind(&addr.into())?;
    sock.listen(128)?;
    Ok(sock.into())
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("chat-relay-server: {e}");
            std::process::exit(2);
        }
    };
    let rt = Runtime::builder().native_workers(2).build();
    let relay = match assemble_relay(&rt, RelayConfig::default()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("chat-relay-server: assembling the relay runtime failed: {e}");
            std::process::exit(1);
        }
    };
    let router = Arc::new(Router::default());
    if let Err(e) = rt.add(
        RouterPlugin {
            face: relay.face.clone(),
            router: router.clone(),
        },
        "router",
    ) {
        eprintln!("chat-relay-server: adding the router failed: {e}");
        std::process::exit(1);
    }
    let listener = match bind_listener_reuse(&args.listen) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "chat-relay-server: cannot listen on {}: {e}; pass a free --listen address",
                args.listen
            );
            std::process::exit(1);
        }
    };
    let addr = listener.local_addr().map(|a| a.to_string()).unwrap_or_default();
    let shared = Arc::new(Shared {
        rt,
        face: relay.face,
        router,
        caps: args.caps,
        sndbuf: args.sndbuf,
        accepted: AtomicU64::new(0),
        tcp_accepted: AtomicU64::new(0),
        ws_accepted: AtomicU64::new(0),
        dropped_wrong_room: AtomicU64::new(0),
    });

    let accept_shared = shared.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let s = accept_shared.clone();
            std::thread::spawn(move || serve_conn(s, stream));
        }
    });

    let mut stdout = std::io::stdout();
    let _ = writeln!(stdout, "{}", json!({ "listening": addr }));
    let _ = stdout.flush();

    let mut quit = false;
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let req: serde_json::Value = serde_json::from_str(&line).unwrap_or_default();
        let resp = match req.get("op").and_then(|v| v.as_str()) {
            Some("stats") => stats_json(&shared),
            Some("drop_conn") => {
                let peer_f = req.get("peer").and_then(|v| v.as_str());
                let room_f = req.get("room").and_then(|v| v.as_str());
                let conns = shared.router.conns.lock();
                let mut dropped = 0u64;
                for ((r, p), out) in conns.iter() {
                    if room_f.is_none_or(|want| want == r) && peer_f.is_none_or(|want| want == p) {
                        out.close();
                        dropped = dropped.saturating_add(1);
                    }
                }
                json!({"ok": true, "dropped": dropped})
            }
            Some("quit") => {
                let _ = writeln!(stdout, "{}", json!({"ok": true}));
                let _ = stdout.flush();
                quit = true;
                break;
            }
            other => {
                json!({"ok": false, "error": format!("unknown op {other:?}; use stats, drop_conn, or quit")})
            }
        };
        let _ = writeln!(stdout, "{resp}");
        let _ = stdout.flush();
    }
    if !quit {
        loop {
            std::thread::park();
        }
    }
    std::process::exit(0);
}
