//! `chat-wire` — byte framing between a client process and the relay process over TCP.
//!
//! Every message is a 4-byte big-endian length followed by a `Codec`-encoded [`WireMsg`]. The first
//! message on a connection is `Hello`, naming the room and the peer; everything after it is a frame
//! envelope. The relay reads only the envelope fields (`v`, `room`, `dst`, `src`, `class`) and
//! never the body.
//!
//! Native only (std I/O). Shared by `chat-relay-server` and chat clients, so neither depends on the other.

use chat_proto::{Envelope, PeerId, RoomId};
use funga_stroma::Codec;
use std::io::{self, Read, Write};

/// Largest accepted message: 64 KiB of text plus a full `Events` frame of 32 events, with headroom.
pub const MAX_WIRE_BYTES: usize = chat_proto::MAX_FRAME_BYTES;

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum WireMsg {
    Hello { room: RoomId, peer: PeerId },
    Frame(Envelope),
}

/// Write one length-prefixed message.
pub fn write_msg(w: &mut impl Write, msg: &WireMsg) -> io::Result<()> {
    let body = msg.to_bytes();
    let len = u32::try_from(body.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("wire message of {} bytes exceeds the u32 length prefix", body.len()),
        )
    })?;
    let mut buf = Vec::with_capacity(body.len().saturating_add(4));
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&body);
    w.write_all(&buf)
}

/// Read one length-prefixed message. `Ok(None)` on a clean end of stream before a length.
pub fn read_msg(r: &mut impl Read) -> io::Result<Option<WireMsg>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_WIRE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("wire message of {len} bytes exceeds MAX_WIRE_BYTES ({MAX_WIRE_BYTES}); closing the connection"),
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    WireMsg::from_bytes(&body)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("undecodable wire message: {e:?}")))
}
