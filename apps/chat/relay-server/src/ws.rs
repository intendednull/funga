//! Minimal, panic-free, pure-std RFC 6455 WebSocket server support for `chat-relay-server`.
//!
//! No external crates, no Tokio, no panics or indexing. Serves binary WebSocket frames
//! carrying the exact `chat-wire::WireMsg` codec bytes so browser clients share rooms seamlessly
//! with native TCP clients in the same `chat-relay-server` process.

use chat_wire::MAX_WIRE_BYTES;
use std::io::{self, BufRead, Read, Write};

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HTTP_HEADER_LINES: usize = 128;
const MAX_HTTP_LINE_BYTES: usize = 8192;
const MAX_CONTROL_PAYLOAD: usize = 125;

/// Reader wrapper that serves a small already-read prefix before delegating to `inner`.
pub struct PrefixedReader<R> {
    prefix: Vec<u8>,
    pos: usize,
    inner: R,
}

impl<R> PrefixedReader<R> {
    pub fn new(prefix: &[u8], inner: R) -> Self {
        Self {
            prefix: prefix.to_vec(),
            pos: 0,
            inner,
        }
    }
}

impl<R: Read> Read for PrefixedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(rem) = self.prefix.get(self.pos..)
            && !rem.is_empty()
        {
            let n = rem.len().min(buf.len());
            if let (Some(src), Some(dst)) = (rem.get(..n), buf.get_mut(..n)) {
                dst.copy_from_slice(src);
                self.pos = self.pos.saturating_add(n);
                return Ok(n);
            }
        }
        self.inner.read(buf)
    }
}

/// Complete an RFC 6455 WebSocket upgrade handshake after `"GET "` was detected.
/// `first_four` must contain the 4 bytes already read from the connection.
pub fn accept_handshake<R: BufRead, W: Write>(first_four: &[u8; 4], reader: &mut R, writer: &mut W) -> io::Result<()> {
    let mut line = Vec::with_capacity(128);
    line.extend_from_slice(first_four);
    read_crlf_line(reader, &mut line)?;
    let req_line = std::str::from_utf8(&line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf-8 in HTTP request line"))?;
    if !req_line.starts_with("GET ") || !req_line.contains("HTTP/1.1") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "WebSocket upgrade requires HTTP/1.1 GET",
        ));
    }

    let mut ws_key: Option<String> = None;
    let mut has_upgrade = false;
    let mut has_connection_upgrade = false;

    for _ in 0..MAX_HTTP_HEADER_LINES {
        line.clear();
        read_crlf_line(reader, &mut line)?;
        if line.is_empty() {
            break;
        }
        let s = std::str::from_utf8(&line)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf-8 in HTTP header"))?;
        if let Some((name, val)) = s.split_once(':') {
            let name_lc = name.trim().to_ascii_lowercase();
            let val_trim = val.trim();
            match name_lc.as_str() {
                "sec-websocket-key" => ws_key = Some(val_trim.to_string()),
                "upgrade" if val_trim.eq_ignore_ascii_case("websocket") => {
                    has_upgrade = true;
                }
                "connection"
                    if val_trim
                        .split(',')
                        .any(|part| part.trim().eq_ignore_ascii_case("upgrade")) =>
                {
                    has_connection_upgrade = true;
                }
                _ => {}
            }
        }
    }

    let Some(key) = ws_key else {
        let _ = writer.write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
        let _ = writer.flush();
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing Sec-WebSocket-Key header",
        ));
    };
    if !has_upgrade || !has_connection_upgrade {
        let _ = writer.write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
        let _ = writer.flush();
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing WebSocket Upgrade/Connection headers",
        ));
    }

    let accept = compute_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    writer.write_all(resp.as_bytes())?;
    writer.flush()
}

fn read_crlf_line<R: BufRead>(reader: &mut R, out: &mut Vec<u8>) -> io::Result<()> {
    loop {
        let mut byte = [0u8; 1];
        reader.read_exact(&mut byte)?;
        let b = byte[0];
        if b == b'\n' {
            if out.last().copied() == Some(b'\r') {
                let _ = out.pop();
            }
            return Ok(());
        }
        if out.len() >= MAX_HTTP_LINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP header line exceeds cap",
            ));
        }
        out.push(b);
    }
}

/// Compute RFC 6455 `Sec-WebSocket-Accept = base64(sha1(key + WS_GUID))`.
pub fn compute_accept_key(key: &str) -> String {
    let mut input = Vec::with_capacity(key.len().saturating_add(WS_GUID.len()));
    input.extend_from_slice(key.trim().as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    let digest = sha1(&input);
    base64_encode(&digest)
}

/// Write a single unmasked server-to-client WebSocket frame.
pub fn write_frame<W: Write>(w: &mut W, opcode: u8, payload: &[u8]) -> io::Result<()> {
    let len = payload.len();
    let mut hdr = Vec::with_capacity(10);
    hdr.push(0x80 | (opcode & 0x0F));
    if len <= 125 {
        hdr.push(len as u8);
    } else if len <= 65_535 {
        hdr.push(126);
        hdr.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        hdr.push(127);
        hdr.extend_from_slice(&(len as u64).to_be_bytes());
    }
    w.write_all(&hdr)?;
    w.write_all(payload)?;
    w.flush()
}

/// Write a binary (`opcode = 0x2`) WebSocket message.
pub fn write_binary<W: Write>(w: &mut W, payload: &[u8]) -> io::Result<()> {
    write_frame(w, 0x2, payload)
}

/// Read one complete binary WebSocket message, handling fragmentation, Ping/Pong, and Close.
/// Returns `Ok(None)` on clean EOF or Close frame.
pub fn read_binary<R: Read>(
    r: &mut R,
    mut on_pong: impl FnMut(&[u8]) -> io::Result<()>,
) -> io::Result<Option<Vec<u8>>> {
    let mut acc: Option<Vec<u8>> = None;
    loop {
        let mut h2 = [0u8; 2];
        match r.read_exact(&mut h2) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        let fin = (h2[0] & 0x80) != 0;
        let opcode = h2[0] & 0x0F;
        let masked = (h2[1] & 0x80) != 0;
        let len7 = h2[1] & 0x7F;
        if !masked {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RFC 6455 client-to-server WebSocket frames must be masked",
            ));
        }
        let payload_len: usize = match len7 {
            0..=125 => usize::from(len7),
            126 => {
                let mut ext = [0u8; 2];
                r.read_exact(&mut ext)?;
                usize::from(u16::from_be_bytes(ext))
            }
            _ => {
                let mut ext = [0u8; 8];
                r.read_exact(&mut ext)?;
                let raw = u64::from_be_bytes(ext);
                usize::try_from(raw)
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "WebSocket frame length overflow"))?
            }
        };
        if opcode >= 0x8 && payload_len > MAX_CONTROL_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket control frame payload exceeds 125 bytes",
            ));
        }
        let existing_len = acc.as_ref().map_or(0, Vec::len);
        if existing_len.saturating_add(payload_len) > MAX_WIRE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WebSocket message exceeds MAX_WIRE_BYTES ({MAX_WIRE_BYTES})"),
            ));
        }
        let mut mask = [0u8; 4];
        r.read_exact(&mut mask)?;
        let mut payload = vec![0u8; payload_len];
        r.read_exact(&mut payload)?;
        for (i, b) in payload.iter_mut().enumerate() {
            if let Some(&m) = mask.get(i & 3) {
                *b ^= m;
            }
        }

        match opcode {
            0x8 => return Ok(None), // Close
            0x9 => {
                // Ping -> reply with Pong
                let _ = on_pong(&payload);
            }
            0xA => {} // Pong
            0x2 => {
                if acc.is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected new binary frame before previous fragmented message finished",
                    ));
                }
                if fin {
                    return Ok(Some(payload));
                }
                acc = Some(payload);
            }
            0x0 => {
                let Some(ref mut buf) = acc else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected continuation frame with no initial frame",
                    ));
                };
                buf.extend_from_slice(&payload);
                if fin {
                    return Ok(acc.take());
                }
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported WebSocket opcode 0x{opcode:x}; binary frames only"),
                ));
            }
        }
    }
}

// Pure-std SHA-1 and Base64 (RFC 6455 handshake only)

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len().saturating_add(72));
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            let off = i * 4;
            if let Some(s) = chunk.get(off..off + 4)
                && let Ok(arr) = <[u8; 4]>::try_from(s)
                && let Some(slot) = w.get_mut(i)
            {
                *slot = u32::from_be_bytes(arr);
            }
        }
        for i in 16..80 {
            let v = w.get(i - 3).copied().unwrap_or(0)
                ^ w.get(i - 8).copied().unwrap_or(0)
                ^ w.get(i - 14).copied().unwrap_or(0)
                ^ w.get(i - 16).copied().unwrap_or(0);
            if let Some(slot) = w.get_mut(i) {
                *slot = v.rotate_left(1);
            }
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (i, word) in [h0, h1, h2, h3, h4].into_iter().enumerate() {
        let bytes = word.to_be_bytes();
        if let Some(dst) = out.get_mut(i * 4..i * 4 + 4) {
            dst.copy_from_slice(&bytes);
        }
    }
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3).saturating_mul(4));
    for chunk in input.chunks(3) {
        let b0 = chunk.first().copied().unwrap_or(0);
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        let idx = [
            ((n >> 18) & 0x3F) as usize,
            ((n >> 12) & 0x3F) as usize,
            ((n >> 6) & 0x3F) as usize,
            (n & 0x3F) as usize,
        ];
        for (pos, i) in idx.into_iter().enumerate() {
            if (pos == 2 && chunk.len() < 2) || (pos == 3 && chunk.len() < 3) {
                out.push('=');
            } else if let Some(&ch) = TABLE.get(i) {
                out.push(char::from(ch));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_section_1_3_accept_key_vector() -> Result<(), String> {
        let got = compute_accept_key("dGhlIHNhbXBsZSBub25jZQ==");
        if got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
            return Err(format!("accept key mismatch: {got}"));
        }
        Ok(())
    }

    #[test]
    fn masked_fragmented_binary_and_ping_roundtrip() -> Result<(), String> {
        // Build a Ping frame followed by a 2-fragment masked binary frame ("hello world").
        let mut wire = Vec::new();
        let push_masked = |dst: &mut Vec<u8>, fin: bool, op: u8, payload: &[u8], mask: [u8; 4]| {
            dst.push((if fin { 0x80 } else { 0 }) | op);
            dst.push(0x80 | (payload.len() as u8));
            dst.extend_from_slice(&mask);
            for (i, &b) in payload.iter().enumerate() {
                let m = mask.get(i & 3).copied().unwrap_or(0);
                dst.push(b ^ m);
            }
        };
        push_masked(&mut wire, true, 0x9, b"hi", [0x11, 0x22, 0x33, 0x44]);
        push_masked(&mut wire, false, 0x2, b"hello ", [0xAA, 0xBB, 0xCC, 0xDD]);
        push_masked(&mut wire, true, 0x0, b"world", [0x01, 0x02, 0x03, 0x04]);

        let mut pongs = Vec::new();
        let mut cursor = std::io::Cursor::new(wire);
        let msg = read_binary(&mut cursor, |p| {
            pongs.push(p.to_vec());
            Ok(())
        })
        .map_err(|e| e.to_string())?;
        if pongs != vec![b"hi".to_vec()] {
            return Err(format!("pongs mismatch: {pongs:?}"));
        }
        if msg != Some(b"hello world".to_vec()) {
            return Err(format!("msg mismatch: {msg:?}"));
        }
        Ok(())
    }
}
