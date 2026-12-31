//! Process-level integration tests for `chat-relay-server`: RFC 6455 WebSocket routing,
//! 64 KiB+ chunk round-trip, cross-room frame isolation, `drop_conn`, `stats` schema, and CLI
//! argument validation.

use chat_proto::{Envelope, EventId, FrameBody, PresenceState, TypingInfo};
use chat_wire::WireMsg;
use funga_stroma::Codec;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct RelayProc {
    child: Child,
    addr: String,
    stdin: std::process::ChildStdin,
    stdout: BufReader<std::process::ChildStdout>,
}

impl RelayProc {
    fn spawn(queue_frames: usize) -> Result<Self, String> {
        let bin = env!("CARGO_BIN_EXE_chat-relay-server");
        let mut child = Command::new(bin)
            .args(["--listen", "127.0.0.1:0", "--queue-frames", &queue_frames.to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| format!("spawn relay: {e}"))?;
        let stdin = child.stdin.take().ok_or("no stdin")?;
        let stdout_raw = child.stdout.take().ok_or("no stdout")?;
        let mut stdout = BufReader::new(stdout_raw);
        let mut first = String::new();
        stdout
            .read_line(&mut first)
            .map_err(|e| format!("read listening line: {e}"))?;
        let v: serde_json::Value = serde_json::from_str(&first).map_err(|e| format!("parse listening json: {e}"))?;
        let addr = v
            .get("listening")
            .and_then(|s| s.as_str())
            .ok_or("missing listening addr")?
            .to_string();
        Ok(Self {
            child,
            addr,
            stdin,
            stdout,
        })
    }

    fn call(&mut self, req: &serde_json::Value) -> Result<serde_json::Value, String> {
        writeln!(self.stdin, "{req}").map_err(|e| e.to_string())?;
        self.stdin.flush().map_err(|e| e.to_string())?;
        let mut line = String::new();
        self.stdout.read_line(&mut line).map_err(|e| e.to_string())?;
        serde_json::from_str(&line).map_err(|e| e.to_string())
    }

    fn stats(&mut self) -> Result<serde_json::Value, String> {
        self.call(&serde_json::json!({ "op": "stats" }))
    }
}

impl Drop for RelayProc {
    fn drop(&mut self) {
        let _ = writeln!(self.stdin, "{{\"op\":\"quit\"}}");
        let _ = self.stdin.flush();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The example key of RFC 6455, not a secret.
const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ=="; // gitleaks:allow

fn ws_connect(addr: &str) -> Result<(BufReader<TcpStream>, BufWriter<TcpStream>), String> {
    let stream = TcpStream::connect(addr).map_err(|e| format!("ws connect: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_nodelay(true);
    let r_half = stream.try_clone().map_err(|e| e.to_string())?;
    let mut r = BufReader::new(r_half);
    let mut w = BufWriter::new(stream);
    let req = format!(
        "GET / HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {KEY}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    w.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
    w.flush().map_err(|e| e.to_string())?;

    let mut status = String::new();
    r.read_line(&mut status).map_err(|e| e.to_string())?;
    if !status.contains("101") {
        return Err(format!("expected 101, got {status:?}"));
    }
    let mut got_accept = false;
    loop {
        let mut line = String::new();
        r.read_line(&mut line).map_err(|e| e.to_string())?;
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if line.to_ascii_lowercase().starts_with("sec-websocket-accept:")
            && line.contains("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        {
            got_accept = true;
        }
    }
    if !got_accept {
        return Err("missing or wrong Sec-WebSocket-Accept".into());
    }
    Ok((r, w))
}

fn ws_send_binary(w: &mut impl Write, payload: &[u8]) -> Result<(), String> {
    let mask = [0x37u8, 0xFA, 0x21, 0x3D];
    let mut hdr = Vec::with_capacity(14);
    hdr.push(0x82);
    let len = payload.len();
    if len <= 125 {
        hdr.push(0x80 | (len as u8));
    } else if len <= 65_535 {
        hdr.push(0x80 | 126);
        hdr.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        hdr.push(0x80 | 127);
        hdr.extend_from_slice(&(len as u64).to_be_bytes());
    }
    hdr.extend_from_slice(&mask);
    w.write_all(&hdr).map_err(|e| e.to_string())?;
    let mut masked = Vec::with_capacity(len);
    for (i, &b) in payload.iter().enumerate() {
        let m = mask.get(i & 3).copied().unwrap_or(0);
        masked.push(b ^ m);
    }
    w.write_all(&masked).map_err(|e| e.to_string())?;
    w.flush().map_err(|e| e.to_string())
}

fn ws_recv_binary(r: &mut impl Read) -> Result<Vec<u8>, String> {
    let mut h2 = [0u8; 2];
    r.read_exact(&mut h2).map_err(|e| e.to_string())?;
    let opcode = h2[0] & 0x0F;
    if opcode != 0x2 {
        return Err(format!("expected binary opcode 2, got {opcode}"));
    }
    let len7 = h2[1] & 0x7F;
    let len: usize = match len7 {
        0..=125 => usize::from(len7),
        126 => {
            let mut ext = [0u8; 2];
            r.read_exact(&mut ext).map_err(|e| e.to_string())?;
            usize::from(u16::from_be_bytes(ext))
        }
        _ => {
            let mut ext = [0u8; 8];
            r.read_exact(&mut ext).map_err(|e| e.to_string())?;
            usize::try_from(u64::from_be_bytes(ext)).map_err(|_| "len overflow".to_string())?
        }
    };
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).map_err(|e| e.to_string())?;
    Ok(buf)
}

#[test]
fn websocket_routing_room_isolation_and_drop_conn() -> Result<(), String> {
    let mut relay = RelayProc::spawn(64)?;

    let (mut ws_a_r, mut ws_a_w) = ws_connect(&relay.addr)?;
    ws_send_binary(
        &mut ws_a_w,
        &WireMsg::Hello {
            room: "r1".into(),
            peer: "A".into(),
        }
        .to_bytes(),
    )?;

    let (mut ws_b_r, mut ws_b_w) = ws_connect(&relay.addr)?;
    ws_send_binary(
        &mut ws_b_w,
        &WireMsg::Hello {
            room: "r1".into(),
            peer: "B".into(),
        }
        .to_bytes(),
    )?;

    let (mut ws_c_r, mut ws_c_w) = ws_connect(&relay.addr)?;
    let _ = ws_c_r.get_ref().set_read_timeout(Some(Duration::from_millis(250)));
    ws_send_binary(
        &mut ws_c_w,
        &WireMsg::Hello {
            room: "r2".into(),
            peer: "C".into(),
        }
        .to_bytes(),
    )?;

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let st = relay.stats()?;
        if st.get("connections").and_then(|v| v.as_u64()) == Some(3) {
            break;
        }
        if Instant::now() > deadline {
            return Err(format!("timed out waiting for 3 connections: {st}"));
        }
        std::thread::sleep(Duration::from_millis(15));
    }

    // 1. A -> B in room "r1".
    let body_ab = FrameBody::Presence {
        inc: 1,
        ctr: 1,
        state: PresenceState::Online,
        typing: Some(TypingInfo { on: true, mark: 1 }),
    };
    let env_ab = Envelope::pack("r1", "A", "B", &body_ab);
    ws_send_binary(&mut ws_a_w, &WireMsg::Frame(env_ab.clone()).to_bytes())?;
    let msg_b = WireMsg::from_bytes(&ws_recv_binary(&mut ws_b_r)?).map_err(|e| format!("decode ws: {e:?}"))?;
    if msg_b != WireMsg::Frame(env_ab) {
        return Err(format!("A->B mismatch: {msg_b:?}"));
    }

    // 2. B -> A in room "r1".
    let body_ba = FrameBody::Presence {
        inc: 1,
        ctr: 2,
        state: PresenceState::Online,
        typing: Some(TypingInfo { on: false, mark: 1 }),
    };
    let env_ba = Envelope::pack("r1", "B", "A", &body_ba);
    ws_send_binary(&mut ws_b_w, &WireMsg::Frame(env_ba.clone()).to_bytes())?;
    let msg_a = WireMsg::from_bytes(&ws_recv_binary(&mut ws_a_r)?).map_err(|e| format!("decode ws: {e:?}"))?;
    if msg_a != WireMsg::Frame(env_ba) {
        return Err(format!("B->A mismatch: {msg_a:?}"));
    }

    // 3. 64 KiB + proof Chunk frame over WebSocket (exercises 64-bit payload framing).
    let chunk_body = FrameBody::Chunk {
        att: EventId::new("A", 1),
        i: 0,
        data: vec![0xAB; 65_536],
        proof: vec![[0x11; 32]; 10],
    };
    let env_chunk = Envelope::pack("r1", "A", "B", &chunk_body);
    ws_send_binary(&mut ws_a_w, &WireMsg::Frame(env_chunk.clone()).to_bytes())?;
    let msg_chunk =
        WireMsg::from_bytes(&ws_recv_binary(&mut ws_b_r)?).map_err(|e| format!("decode chunk ws: {e:?}"))?;
    if msg_chunk != WireMsg::Frame(env_chunk) {
        return Err("64 KiB Chunk WS round-trip mismatch".into());
    }

    // 4. Room isolation: A and B (both in "r1") attempt to reach C in "r2".
    ws_send_binary(
        &mut ws_a_w,
        &WireMsg::Frame(Envelope::pack("r2", "A", "C", &body_ab)).to_bytes(),
    )?;
    ws_send_binary(
        &mut ws_b_w,
        &WireMsg::Frame(Envelope::pack("r2", "B", "C", &body_ba)).to_bytes(),
    )?;

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let st = relay.stats()?;
        if st.get("dropped_wrong_room").and_then(|v| v.as_u64()).unwrap_or(0) >= 2 {
            if st.get("accepted").and_then(|v| v.as_u64()).unwrap_or(0) < 3 {
                return Err(format!("expected accepted >= 3, got {st}"));
            }
            if st.get("tcp_accepted").is_some() || st.get("ws_accepted").is_some() {
                return Err(format!("stats must not mention raw TCP or ws_accepted: {st}"));
            }
            if st.get("queue_dropped_rel").and_then(|v| v.as_u64()).unwrap_or(1) != 0
                || st.get("queue_dropped_bulk").and_then(|v| v.as_u64()).unwrap_or(1) != 0
            {
                return Err(format!("rel and bulk must never be silently dropped: {st}"));
            }
            break;
        }
        if Instant::now() > deadline {
            return Err(format!("wrong-room drops not recorded: {st}"));
        }
        std::thread::sleep(Duration::from_millis(15));
    }

    // C in room "r2" must not have received anything.
    if let Ok(leak) = ws_recv_binary(&mut ws_c_r) {
        return Err(format!("cross-room frame leaked to C ({} bytes)", leak.len()));
    }

    // 5. drop_conn terminates only the matching peer.
    let drop_resp = relay.call(&serde_json::json!({ "op": "drop_conn", "room": "r1", "peer": "A" }))?;
    if drop_resp.get("dropped").and_then(|v| v.as_u64()) != Some(1) {
        return Err(format!("expected drop_conn to drop 1 connection, got {drop_resp}"));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let st = relay.stats()?;
        if st.get("connections").and_then(|v| v.as_u64()) == Some(2) {
            break;
        }
        if Instant::now() > deadline {
            return Err(format!("dropped connection never detached: {st}"));
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    Ok(())
}

#[test]
fn unknown_cli_flag_exits_with_clear_message() -> Result<(), String> {
    let bin = env!("CARGO_BIN_EXE_chat-relay-server");
    let out = Command::new(bin)
        .args(["--sndbuf", "4096"])
        .output()
        .map_err(|e| format!("run relay: {e}"))?;
    if out.status.success() {
        return Err("removed --sndbuf flag unexpectedly succeeded".into());
    }
    let stderr = String::from_utf8_lossy(&out.stderr);
    if !stderr.contains("unknown argument `--sndbuf`") {
        return Err(format!("expected clear error mentioning --sndbuf, got {stderr:?}"));
    }
    Ok(())
}

mod common;

#[test]
fn a_small_frame_in_a_full_pipe_does_not_release_the_next_lane() {
    use chat_relay_server::QueueCaps;
    use common::*;
    use funga_armillaria::PIPE_CAPACITY;
    let rt = stepped_rt(98);
    let (net, face) = mount_server(&rt, QueueCaps { qr: 1, qd: 1, qb: 1 });
    let mut sender = connect_peer(&rt, &net, "r", "A");
    let mut reader = connect_peer(&rt, &net, "r", "B");
    settle(&rt, 500);
    // A server WebSocket frame this size has a four-byte header. Fill
    // the pipe exactly so even the next small frame cannot finish.
    let mut filler = make_bulk("r", "A", "B", 1, PIPE_CAPACITY);
    let overhead = WireMsg::Frame(filler.clone()).to_bytes().len() - PIPE_CAPACITY;
    filler.sealed_body.truncate(PIPE_CAPACITY - 4 - overhead);
    assert_eq!(WireMsg::Frame(filler.clone()).to_bytes().len() + 4, PIPE_CAPACITY);
    sender = send_wire(&rt, sender, WireMsg::Frame(filler));
    settle(&rt, 500);
    assert_eq!(stats(&rt, &face).written, 1);
    for env in [
        make_bulk("r", "A", "B", 2, 24),
        make_bulk("r", "A", "B", 3, 24),
        make_bulk("r", "A", "B", 4, 24),
        make_disp("r", "A", "B", 5),
        make_disp("r", "A", "B", 6),
        make_rel("r", "A", "B", 7),
    ] {
        sender = send_wire(&rt, sender, WireMsg::Frame(env));
        settle(&rt, 500);
    }
    let c = stats(&rt, &face);
    assert_eq!(c.written, 1, "admission is not write completion");
    assert_eq!(c.queue_refused_bulk, 1);
    assert_eq!(c.queue_dropped_disp, 1);
    assert_eq!(c.queue_high_water, 3);
    for expected in [1, 2, 7, 6, 3] {
        let (next, Some(WireMsg::Frame(env))) = recv_wire(&rt, reader) else {
            panic!("missing {expected}")
        };
        assert_eq!(seq_of(&env), expected);
        reader = next;
    }
    settle(&rt, 500);
    sender = send_wire(
        &rt,
        sender,
        WireMsg::Frame(make_bulk("r", "A", "B", 8, PIPE_CAPACITY * 2)),
    );
    settle(&rt, 500);
    assert_eq!(stats(&rt, &face).written, 5);
    drop(reader);
    settle(&rt, 2000);
    let final_counts = stats(&rt, &face);
    assert_eq!(final_counts.written, 5);
    assert_eq!(final_counts.connections, 1);
    drop(sender);
    settle(&rt, 2000);
    assert_eq!(stats(&rt, &face).connections, 0);
}
