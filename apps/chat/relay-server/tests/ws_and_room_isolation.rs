//! Integration tests for `chat-relay-server`: unified TCP and RFC 6455 WebSocket on one port,
//! cross-room frame isolation, and `FrameClass::Disp`-first dropping on WebSocket connections.

use chat_proto::{Envelope, EventId, FrameBody, PresenceState, TypingInfo};
use chat_wire::{WireMsg, read_msg, write_msg};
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

    fn stats(&mut self) -> Result<serde_json::Value, String> {
        writeln!(self.stdin, "{{\"op\":\"stats\"}}").map_err(|e| e.to_string())?;
        self.stdin.flush().map_err(|e| e.to_string())?;
        let mut line = String::new();
        self.stdout.read_line(&mut line).map_err(|e| e.to_string())?;
        serde_json::from_str(&line).map_err(|e| e.to_string())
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

/// The example of RFC 6455, not a secret.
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
fn tcp_and_websocket_share_room_and_enforce_room_binding() -> Result<(), String> {
    let mut relay = RelayProc::spawn(64)?;

    // Peer A connects via native TCP in room "r1".
    let tcp_a = TcpStream::connect(&relay.addr).map_err(|e| e.to_string())?;
    let _ = tcp_a.set_read_timeout(Some(Duration::from_secs(3)));
    let mut tcp_a_r = BufReader::new(tcp_a.try_clone().map_err(|e| e.to_string())?);
    let mut tcp_a_w = BufWriter::new(tcp_a);
    write_msg(
        &mut tcp_a_w,
        &WireMsg::Hello {
            room: "r1".into(),
            peer: "A".into(),
        },
    )
    .and_then(|()| tcp_a_w.flush())
    .map_err(|e| e.to_string())?;

    // Peer B connects via WebSocket on the same port in room "r1".
    let (mut ws_b_r, mut ws_b_w) = ws_connect(&relay.addr)?;
    ws_send_binary(
        &mut ws_b_w,
        &WireMsg::Hello {
            room: "r1".into(),
            peer: "B".into(),
        }
        .to_bytes(),
    )?;

    // Peer C connects via TCP in room "r2" (must never receive frames sent over A's r1 socket).
    let tcp_c = TcpStream::connect(&relay.addr).map_err(|e| e.to_string())?;
    let _ = tcp_c.set_read_timeout(Some(Duration::from_millis(250)));
    let mut tcp_c_r = BufReader::new(tcp_c.try_clone().map_err(|e| e.to_string())?);
    let mut tcp_c_w = BufWriter::new(tcp_c);
    write_msg(
        &mut tcp_c_w,
        &WireMsg::Hello {
            room: "r2".into(),
            peer: "C".into(),
        },
    )
    .and_then(|()| tcp_c_w.flush())
    .map_err(|e| e.to_string())?;

    // Wait until relay registers all 3 connections.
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

    // 1. TCP (A) -> WebSocket (B) in room "r1".
    let body_ab = FrameBody::Presence {
        inc: 1,
        ctr: 1,
        state: PresenceState::Online,
        typing: Some(TypingInfo { on: true, mark: 1 }),
    };
    let env_ab = Envelope::pack("r1", "A", "B", &body_ab);
    write_msg(&mut tcp_a_w, &WireMsg::Frame(env_ab.clone()))
        .and_then(|()| tcp_a_w.flush())
        .map_err(|e| e.to_string())?;
    let raw_b = ws_recv_binary(&mut ws_b_r)?;
    let msg_b = WireMsg::from_bytes(&raw_b).map_err(|e| format!("decode ws: {e:?}"))?;
    if msg_b != WireMsg::Frame(env_ab) {
        return Err(format!("TCP->WS mismatch: {msg_b:?}"));
    }

    // 2. WebSocket (B) -> TCP (A) in room "r1".
    let body_ba = FrameBody::Presence {
        inc: 1,
        ctr: 2,
        state: PresenceState::Online,
        typing: Some(TypingInfo { on: false, mark: 1 }),
    };
    let env_ba = Envelope::pack("r1", "B", "A", &body_ba);
    ws_send_binary(&mut ws_b_w, &WireMsg::Frame(env_ba.clone()).to_bytes())?;
    let msg_a = read_msg(&mut tcp_a_r)
        .map_err(|e| e.to_string())?
        .ok_or("eof on tcp A")?;
    if msg_a != WireMsg::Frame(env_ba) {
        return Err(format!("WS->TCP mismatch: {msg_a:?}"));
    }

    // 2b. 64 KiB + proof Chunk frame over TCP -> WebSocket (tests RFC 6455 64-bit length framing).
    let chunk_body = FrameBody::Chunk {
        att: EventId::new("A", 1),
        i: 0,
        data: vec![0xAB; 65_536],
        proof: vec![[0x11; 32]; 10],
    };
    let env_chunk = Envelope::pack("r1", "A", "B", &chunk_body);
    write_msg(&mut tcp_a_w, &WireMsg::Frame(env_chunk.clone()))
        .and_then(|()| tcp_a_w.flush())
        .map_err(|e| e.to_string())?;
    let raw_chunk = ws_recv_binary(&mut ws_b_r)?;
    let msg_chunk = WireMsg::from_bytes(&raw_chunk).map_err(|e| format!("decode chunk ws: {e:?}"))?;
    if msg_chunk != WireMsg::Frame(env_chunk) {
        return Err("64 KiB Chunk TCP->WS round-trip mismatch".into());
    }

    // 3. Room isolation: A (subscribed to "r1") and B (WS, subscribed to "r1") try to send frames
    //    addressed to room "r2" peer C. Relay must drop both and increment `dropped_wrong_room`.
    let bad_tcp = Envelope::pack("r2", "A", "C", &body_ab);
    write_msg(&mut tcp_a_w, &WireMsg::Frame(bad_tcp))
        .and_then(|()| tcp_a_w.flush())
        .map_err(|e| e.to_string())?;
    let bad_ws = Envelope::pack("r2", "B", "C", &body_ba);
    ws_send_binary(&mut ws_b_w, &WireMsg::Frame(bad_ws).to_bytes())?;

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let st = relay.stats()?;
        if st.get("dropped_wrong_room").and_then(|v| v.as_u64()).unwrap_or(0) >= 2 {
            if st.get("tcp_accepted").and_then(|v| v.as_u64()).unwrap_or(0) < 2
                || st.get("ws_accepted").and_then(|v| v.as_u64()).unwrap_or(0) < 1
            {
                return Err(format!("expected tcp_accepted>=2 and ws_accepted>=1, got {st}"));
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

    // Peer C in room "r2" must not have received anything.
    if let Ok(Some(leak)) = read_msg(&mut tcp_c_r) {
        return Err(format!("cross-room frame leaked to C: {leak:?}"));
    }
    Ok(())
}
