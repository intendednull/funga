//! `chat-relay-server` — standalone WebSocket relay process hosting [`chat_relay_server::RelayServer`].
//!
//! Runs the relay plugin over Armillaria on a two-worker Stroma runtime, forwarding sealed chat
//! frames between peers in the same room with per-class outbound queues (`Rel > Disp > Bulk`).
//!
//! Usage:
//!   `chat-relay-server --listen 127.0.0.1:0 [--qr 64] [--qd 16] [--qb 32] [--queue-frames N]`
//!
//! Prints `{"listening":"<addr>"}` on stdout, then answers JSONL commands on stdin:
//! - `{"op":"stats"}`
//! - `{"op":"drop_conn","room":...,"peer":...}`
//! - `{"op":"quit"}`

use chat_relay_server::{DropConn, QueueCaps, RelayCounters, RelayServer, RelayServerConfig, RelayStats};
use funga_armillaria::Listen;
use funga_stroma::Runtime;
use serde_json::json;
use std::io::{BufRead, Write};
use std::net::{SocketAddr, ToSocketAddrs};

struct Args {
    listen: String,
    caps: QueueCaps,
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
        caps: QueueCaps::default(),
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
            other => {
                return Err(format!(
                    "unknown argument `{other}`; supported flags: --listen, --qr, --qd, --qb, --queue-frames"
                ));
            }
        }
    }
    Ok(args)
}

fn resolve_listen_addr(listen: &str) -> Result<SocketAddr, String> {
    listen
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve `{listen}`: {e}"))?
        .next()
        .ok_or_else(|| format!("invalid listen address `{listen}`"))
}

fn stats_json(c: RelayCounters, caps: QueueCaps) -> serde_json::Value {
    json!({
        "ok": true,
        "connections": c.connections,
        "accepted": c.accepted,
        "forwarded": c.forwarded,
        "dropped_disconnected": c.dropped_disconnected,
        "dropped_spoofed": c.dropped_spoofed,
        "dropped_bad_version": c.dropped_bad_version,
        "dropped_wrong_room": c.dropped_wrong_room,
        "queue_dropped_disp": c.queue_dropped_disp,
        "queue_dropped_bulk": c.queue_dropped_bulk,
        "queue_dropped_rel": c.queue_dropped_rel,
        "queue_refused_rel": c.queue_refused_rel,
        "queue_refused_bulk": c.queue_refused_bulk,
        "enqueued_rel": c.enqueued_rel,
        "enqueued_disp": c.enqueued_disp,
        "enqueued_bulk": c.enqueued_bulk,
        "queue_high_water": c.queue_high_water,
        "enqueued": c.enqueued_rel.saturating_add(c.enqueued_disp).saturating_add(c.enqueued_bulk),
        "written": c.written,
        "caps": { "qr": caps.qr, "qd": caps.qd, "qb": caps.qb },
        "persisted_bytes": 0,
    })
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("chat-relay-server: {e}");
            std::process::exit(2);
        }
    };
    let listen_addr = match resolve_listen_addr(&args.listen) {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("chat-relay-server: {e}");
            std::process::exit(2);
        }
    };

    let rt = Runtime::builder().native_workers(2).build();
    let mut config = RelayServerConfig::new(Listen::Tcp(listen_addr));
    config.caps = args.caps.normalized();
    let (_handle, face) = match rt.add(RelayServer { config }, "relay-server") {
        Ok(mounted) => mounted,
        Err(e) => {
            eprintln!("chat-relay-server: starting relay server failed: {e}");
            std::process::exit(1);
        }
    };

    let listening = face.facts.get().ok().flatten().map(|f| f.listening).unwrap_or_default();
    let mut stdout = std::io::stdout();
    let _ = writeln!(stdout, "{}", json!({ "listening": listening }));
    let _ = stdout.flush();

    let mut quit = false;
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let req: serde_json::Value = serde_json::from_str(&line).unwrap_or_default();
        let resp = match req.get("op").and_then(|v| v.as_str()) {
            Some("stats") => match rt.block_on(face.stats.ask(RelayStats)) {
                Ok(Ok(counters)) => stats_json(counters, args.caps),
                Ok(Err(e)) => json!({ "ok": false, "error": format!("stats failed: {e}") }),
                Err(e) => json!({ "ok": false, "error": format!("stats request failed: {e}") }),
            },
            Some("drop_conn") => {
                let room = req.get("room").and_then(|v| v.as_str()).map(ToOwned::to_owned);
                let peer = req.get("peer").and_then(|v| v.as_str()).map(ToOwned::to_owned);
                match rt.block_on(face.drop_conn.ask(DropConn { room, peer })) {
                    Ok(Ok(dropped)) => json!({ "ok": true, "dropped": dropped }),
                    Ok(Err(e)) => json!({ "ok": false, "error": format!("drop_conn failed: {e}") }),
                    Err(e) => json!({ "ok": false, "error": format!("drop_conn request failed: {e}") }),
                }
            }
            Some("quit") => {
                let _ = writeln!(stdout, "{}", json!({ "ok": true }));
                let _ = stdout.flush();
                quit = true;
                break;
            }
            other => {
                json!({ "ok": false, "error": format!("unknown op {other:?}; use stats, drop_conn, or quit") })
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
    rt.shutdown();
}
