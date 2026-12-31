//! `chat-wire` — wire message framing shared by `chat-relay-server` and WebSocket chat clients.
//!
//! Each WebSocket binary frame carries one `Codec`-encoded [`WireMsg`]. The first message on a
//! connection is [`WireMsg::Hello`], naming the room and peer; every message after it is a
//! [`WireMsg::Frame`] carrying a sealed envelope.

use chat_proto::{Envelope, PeerId, RoomId};
use funga_stroma::Codec;

/// Largest accepted wire message payload (`4 MiB`).
pub const MAX_WIRE_BYTES: usize = chat_proto::MAX_FRAME_BYTES;

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum WireMsg {
    Hello { room: RoomId, peer: PeerId },
    Frame(Envelope),
}
