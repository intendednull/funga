//! `funga-armillaria`: WebSocket server and outbound client plugins for Stroma.
//!
//! Both plugins offer connections as a family:
//!
//! - `connections`: one member per open connection, keyed by [`ConnId`]. A member appears
//!   once the handshake is done and goes when the connection ends; the connection's actors live
//!   in a child mounted for the member and go with it. Only the URI path (stripped of
//!   `?query` and `#fragment`) is recorded in [`Connection::path`].
//! - inbound frames go to the connection's own target in the family the user hands in
//!   ([`Transport::deliver`] / [`WsClient::deliver`], keyed by [`ConnId`]), one [`Inbound`] per
//!   text or binary frame, in order. Delivery waits for a place, so a consumer that falls behind
//!   on one connection slows the reading of that socket (TCP backpressure), never another's, and
//!   never loses a frame.
//! - `send`: per connection an outbound request, [`Outbound::Frame`], [`Outbound::Close`],
//!   or [`Outbound::Terminate`], addressed by key. A send never waits on the socket. Bytes
//!   accepted and not yet written are bounded by the high-water mark: a frame that would cross it
//!   is not sent and the socket is terminated.
//! - `facts`: counts of what happened, published as state.
//!
//! How it is built: a registry group owns the facts and the family; per connection, an outbox
//! actor takes sends (and enforces the mark) and a writer actor writes frames to the socket. The
//! socket's reading side, listener, and outbound dialers are native tasks (`Setup::native_tasks`):
//! they wait on the outside world, which a handler may not do indefinitely.

mod conn;
pub mod gate;
mod memory;
mod meter;
mod names;
mod pump;

pub use gate::Who;
pub use memory::{MemoryNet, MemoryStream, PIPE_CAPACITY};

use async_tungstenite::tungstenite::Message;
use async_tungstenite::tungstenite::protocol::CloseFrame;
use funga_stroma::{
    Codec, Face, FamilyRead, FamilySlot, In, Key, Local, Message, Plugin, Read, Reply, Setup, SetupError, State, To,
    ToFamily,
};
use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Names a connection for as long as the plugin runs. Never reused.
pub type ConnId = u64;

/// Bit shift placing a 2-bit ingress tag in the top bits of a [`ConnId`].
pub const CONN_ID_TAG_SHIFT: u32 = 62;
/// Mask selecting the 62-bit sequence portion of a tagged [`ConnId`].
pub const CONN_ID_SEQ_MASK: u64 = (1u64 << CONN_ID_TAG_SHIFT) - 1;

/// Default outbound buffer high-water mark (64 MiB).
pub const DEFAULT_HIGH_WATER: usize = 64 * 1024 * 1024;

/// Default maximum incoming WebSocket message size (64 MiB, matching tungstenite's default).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;
/// Default maximum incoming WebSocket frame size (16 MiB, matching tungstenite's default).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// RFC 6455 control-frame close reason byte cap (125-byte control payload minus 2-byte code).
pub const MAX_CLOSE_REASON_BYTES: usize = 123;

/// Close code sent when the transport itself failed while writing to a connection (RFC 6455
/// 1011, "internal error"). The connection is closed because a frame may be half written.
pub const CLOSE_WRITER_FAILED: u16 = 1011;
/// Close code for a message over the limit ([`EndReason::TooLarge`]).
pub const CLOSE_TOO_LARGE: u16 = 1009;
/// Close code sent when the consumer of inbound frames is gone (1001, "going away").
pub const CLOSE_GOING_AWAY: u16 = 1001;

// Id allocation

/// Allocates unique [`ConnId`] values across one or more transports.
///
/// Transports may share one underlying `Arc<AtomicU64>` counter and/or assign distinct 2-bit
/// ingress tags (`0..=3`) in the top two bits of the `u64` so ids from different front doors
/// never collide.
// outside the runtime: Armillaria owns this monotonic id counter shared across native I/O tasks
#[derive(Clone)]
pub struct ConnIdAllocator {
    counter: Arc<AtomicU64>,
    tag: u8,
}

impl Default for ConnIdAllocator {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ConnIdAllocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnIdAllocator")
            .field("tag", &self.tag)
            .field("next", &self.counter.load(Ordering::Relaxed))
            .finish()
    }
}

impl ConnIdAllocator {
    /// Create an untagged allocator starting at `1`.
    pub fn new() -> Self {
        Self {
            counter: Arc::new(AtomicU64::new(1)),
            tag: 0,
        }
    }

    /// Create an allocator backed by a caller-supplied shared counter (tag `0`).
    pub fn shared(counter: Arc<AtomicU64>) -> Self {
        Self { counter, tag: 0 }
    }

    /// Return a copy stamping the top 2 bits with `tag`, or `None` if `tag > 3`.
    pub fn try_with_tag(mut self, tag: u8) -> Option<Self> {
        if tag > 3 {
            return None;
        }
        self.tag = tag;
        Some(self)
    }

    /// Return the underlying shared counter so sibling transports can share it.
    pub fn counter(&self) -> Arc<AtomicU64> {
        self.counter.clone()
    }

    /// Return the 2-bit ingress tag (`0..=3`) stamped into allocated ids.
    pub fn tag(&self) -> u8 {
        self.tag
    }

    /// Allocate the next [`ConnId`], returning `None` if the 62-bit sequence space is exhausted.
    pub fn try_next(&self) -> Option<ConnId> {
        let mut cur = self.counter.load(Ordering::Relaxed);
        loop {
            let seq = if cur == 0 { 1 } else { cur };
            if seq > CONN_ID_SEQ_MASK {
                return None;
            }
            let next = seq.checked_add(1)?;
            match self
                .counter
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return Some((u64::from(self.tag) << CONN_ID_TAG_SHIFT) | seq),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Extract the 2-bit ingress tag (`0..=3`) from a [`ConnId`].
    pub const fn tag_of(id: ConnId) -> u8 {
        (id >> CONN_ID_TAG_SHIFT) as u8
    }

    /// Extract the 62-bit sequence number from a [`ConnId`].
    pub const fn seq_of(id: ConnId) -> u64 {
        id & CONN_ID_SEQ_MASK
    }
}

// Close semantics

/// Total representation of how a WebSocket connection closed or should be closed.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum CloseKind {
    /// Close frame carrying a status code and UTF-8 reason.
    Closed { code: u16, reason: String },
    /// Empty close frame with no status code or reason (peers observe 1005).
    ClosedNoCode,
    /// Connection dropped without sending or receiving a WebSocket close frame.
    Dropped,
}

impl CloseKind {
    /// Normalize a close outcome into a form safe to emit on the wire (RFC 6455 §7.4.1).
    ///
    /// - `1005` becomes [`CloseKind::ClosedNoCode`] (empty close frame).
    /// - `1004`, `1006`, `1015`, `< 1000`, and `>= 5000` become [`CloseKind::Dropped`]
    ///   (no close frame sent).
    /// - Sendable codes keep their code and truncate `reason` on a UTF-8 char boundary to at
    ///   most [`MAX_CLOSE_REASON_BYTES`] (123) bytes.
    pub fn sanitize_for_wire(self) -> Self {
        match self {
            CloseKind::Closed { code, reason } => sanitize_close(code, &reason),
            CloseKind::ClosedNoCode => CloseKind::ClosedNoCode,
            CloseKind::Dropped => CloseKind::Dropped,
        }
    }

    /// Construct a wire-safe [`CloseKind`] from a raw `(code, reason)` pair.
    pub fn from_code_reason(code: u16, reason: impl AsRef<str>) -> Self {
        sanitize_close(code, reason.as_ref())
    }

    /// Convert to a `tungstenite` close message, or `None` when the socket must be dropped
    /// without emitting a close frame.
    pub(crate) fn into_ws_message(self) -> Option<Message> {
        match self.sanitize_for_wire() {
            CloseKind::Closed { code, reason } => Some(Message::Close(Some(CloseFrame {
                code: code.into(),
                reason: reason.into(),
            }))),
            CloseKind::ClosedNoCode => Some(Message::Close(None)),
            CloseKind::Dropped => None,
        }
    }
}

/// Returns whether `code` is sendable in an RFC 6455 close frame payload.
///
/// Rejects `1004`, `1005`, `1006`, `1015`, `< 1000`, and `>= 5000`.
pub const fn is_sendable_close_code(code: u16) -> bool {
    code >= 1000 && code < 5000 && !matches!(code, 1004 | 1005 | 1006 | 1015)
}

/// Truncate `reason` to at most [`MAX_CLOSE_REASON_BYTES`] (123) bytes on a UTF-8 char boundary.
pub fn truncate_close_reason(reason: &str) -> String {
    if reason.len() <= MAX_CLOSE_REASON_BYTES {
        return reason.to_owned();
    }
    let mut end = MAX_CLOSE_REASON_BYTES;
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason.get(..end).unwrap_or("").to_owned()
}

fn sanitize_close(code: u16, reason: &str) -> CloseKind {
    if code == 1005 {
        CloseKind::ClosedNoCode
    } else if is_sendable_close_code(code) {
        CloseKind::Closed {
            code,
            reason: truncate_close_reason(reason),
        }
    } else {
        CloseKind::Dropped
    }
}

// Message and state kinds

/// One WebSocket data frame.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Frame {
    Text(String),
    Binary(Vec<u8>),
}

impl Frame {
    /// Payload length in bytes: what the high-water mark counts.
    pub fn len(&self) -> usize {
        match self {
            Frame::Text(t) => t.len(),
            Frame::Binary(b) => b.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// An open connection: a member of the `connections` family.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "transport/Connection@2", key = u64)]
pub struct Connection {
    /// The other end's address (`ip:port`, or `memory:<n>`).
    pub peer: String,
    /// The request path only (with any `?query` and `#fragment` stripped).
    pub path: String,
    /// The gate has seen in the request's head what would otherwise be asked for ([`gate::Verdict::Take`]). Never without one.
    pub admitted: bool,
}

// Allow the transport's largest default message plus its connection id and framing.
const FRAME_QUEUE: funga_stroma::Queue = funga_stroma::Queue {
    places: 64,
    bytes: (DEFAULT_MAX_MESSAGE_SIZE + 64).saturating_mul(64),
};

/// A frame that arrived on a connection. The consumer declares the slot, one per connection
/// keyed by its id; the transport sends.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "transport/Inbound@2", key = u64, reply = (), queue = FRAME_QUEUE)]
pub struct Inbound {
    pub conn: ConnId,
    pub frame: Frame,
}

/// What a consumer asks of one connection. Requests to one connection are carried out in order,
/// except [`Outbound::Terminate`] which cuts the socket immediately.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "transport/Outbound@3", key = u64, reply = (), queue = FRAME_QUEUE)]
pub enum Outbound {
    Frame(Frame),
    /// End the connection after everything sent before it, using a wire-safe [`CloseKind`].
    ///
    /// Non-sendable codes are normalized (`1005` -> empty close frame, `1004`/`1006`/`1015`/
    /// `< 1000`/`>= 5000` -> drop without close frame) and reasons are truncated to at most
    /// [`MAX_CLOSE_REASON_BYTES`] (123) UTF-8 bytes.
    Close(CloseKind),
    /// Terminate the socket immediately without sending a close frame or waiting for queued
    /// outbound frames to drain.
    Terminate,
}

/// Why a connection ended.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum EndReason {
    /// The peer closed the connection or its stream ended.
    PeerClosed(CloseKind),
    /// A consumer asked to end it ([`Outbound::Close`] or [`Outbound::Terminate`]).
    ServerClosed(CloseKind),
    /// A frame would have crossed the outbound high-water mark; the socket was terminated.
    HighWater,
    /// The transport's writer failed in the middle of a send; closed with 1011.
    WriterFailed,
    /// The consumer of inbound frames is gone; closed with 1001.
    ConsumerGone,
    /// The peer began a message of `size` bytes, and may send `most`; closed with 1009, which says both.
    TooLarge { size: u64, most: u64 },
    /// The socket or the WebSocket protocol failed.
    Io(String),
    /// The WebSocket handshake failed or timed out; no member was ever made.
    Handshake(String),
    /// There is no host of the name that was to be dialled ([`DialTarget::Host`]).
    HostNotFound(String),
}

impl EndReason {
    /// Total forwarder mapping any ending into a wire-safe [`CloseKind`].
    pub fn to_close_kind(&self) -> CloseKind {
        match self {
            EndReason::PeerClosed(k) | EndReason::ServerClosed(k) => k.clone().sanitize_for_wire(),
            EndReason::WriterFailed => CloseKind::Closed {
                code: CLOSE_WRITER_FAILED,
                reason: "transport writer failed".into(),
            },
            EndReason::ConsumerGone => CloseKind::Closed {
                code: CLOSE_GOING_AWAY,
                reason: "server going away".into(),
            },
            EndReason::TooLarge { size, most } => CloseKind::Closed {
                code: CLOSE_TOO_LARGE,
                reason: format!("Message too large: {size} bytes, at most {most}"),
            },
            EndReason::HighWater | EndReason::Io(_) | EndReason::Handshake(_) | EndReason::HostNotFound(_) => {
                CloseKind::Dropped
            }
        }
    }
}

/// Optional lifecycle and keepalive notification from a transport (primarily [`WsClient`]).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "transport/ConnEvent@1", reply = ())]
pub enum ConnEvent {
    /// Handshake completed and the outbound mailbox has a server.
    Opened { conn: ConnId },
    /// A WebSocket protocol `Pong` frame was received.
    Pong { conn: ConnId, payload: Vec<u8> },
    /// A WebSocket protocol `Ping` frame was received (auto-replied by the protocol layer).
    Ping { conn: ConnId, payload: Vec<u8> },
    /// The connection ended (including handshake failure).
    Ended { conn: ConnId, why: EndReason },
}

/// What the transport has done since it started. Published state; anyone granted may read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "transport/Facts@1")]
pub struct TransportFacts {
    /// The address actually listened on (`127.0.0.1:41234`, `memory`, or `client`).
    pub listening: String,
    pub accepted: u64,
    pub open: u64,
    pub closed_by_peer: u64,
    pub closed_by_server: u64,
    pub closed_high_water: u64,
    /// Connections closed because the transport failed while writing to them.
    pub writer_failures: u64,
    pub consumer_gone: u64,
    pub io_errors: u64,
    pub handshake_failures: u64,
}

/// From the connection's task to the registry: the handshake is done.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "transport/Opened@1", reply = ())]
struct Opened {
    conn: ConnId,
    member: Connection,
}

/// From the connection's task to the registry: the connection is over.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "transport/Ended@1", reply = ())]
struct Ended {
    conn: ConnId,
    why: EndReason,
}

// Configuration

/// Where to listen.
#[derive(Clone)]
pub enum Listen {
    /// A TCP address; port 0 picks a free port (see [`TransportFacts::listening`]).
    Tcp(SocketAddr),
    /// An in-process network (the stepped runtime's tests).
    Memory(MemoryNet),
}

#[derive(Clone)]
pub struct TransportConfig {
    pub listen: Listen,
    /// Who may connect to this listener.
    pub who: Who,
    /// Bytes accepted for a connection and not yet written to its socket, at most.
    pub outbound_high_water: usize,
    /// A connection that has not finished its handshake by then is dropped.
    pub handshake_timeout: Duration,
    /// How long a closing connection may take to write its last frames before it is cut.
    pub close_timeout: Duration,
    /// Maximum incoming WebSocket message size in bytes (`None` means no limit).
    pub max_message_size: Option<usize>,
    /// Maximum incoming WebSocket frame size in bytes (`None` means no limit).
    pub max_frame_size: Option<usize>,
    /// The same for a connection of which the consumer knows nothing yet: until [`ConnBuffers::let_send_all`]. `None`: as large as any.
    ///
    /// A larger message that comes first waits for as long as the consumer is at the ones before it, and for a second more; then the connection is
    /// closed ([`EndReason::TooLarge`]). No room is made for it before that.
    pub max_first_message_size: Option<usize>,
    /// Allocator (optional shared counter and/or 2-bit top tag) for [`ConnId`] values.
    pub id_allocator: ConnIdAllocator,
    /// Sees each frame of a connection before it is written, behind every queue.
    pub last_look: Option<LastLook>,
}

/// A look at a frame at the moment it leaves: what was allowed when it was queued may not be any more. It may let the frame go, put another in its
/// place, or leave it out (`None`). It is asked once for each frame, in order, on the way to the socket, so it does not wait and does little.
///
/// A frame whose writing has begun is not taken back. Pings and closes are not shown.
#[derive(Clone)]
pub struct LastLook(Arc<dyn Fn(ConnId, Frame) -> Option<Frame> + Send + Sync>);

impl LastLook {
    pub fn new(look: impl Fn(ConnId, Frame) -> Option<Frame> + Send + Sync + 'static) -> Self {
        LastLook(Arc::new(look))
    }

    pub fn look(&self, conn: ConnId, frame: Frame) -> Option<Frame> {
        (self.0)(conn, frame)
    }
}

impl fmt::Debug for LastLook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LastLook")
    }
}

impl TransportConfig {
    /// Listen on `listen` with admission policy `who` and default limits.
    pub fn new(listen: Listen, who: Who) -> Self {
        Self {
            listen,
            who,
            outbound_high_water: DEFAULT_HIGH_WATER,
            handshake_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(2),
            max_message_size: Some(DEFAULT_MAX_MESSAGE_SIZE),
            max_frame_size: Some(DEFAULT_MAX_FRAME_SIZE),
            max_first_message_size: None,
            id_allocator: ConnIdAllocator::new(),
            last_look: None,
        }
    }
}

/// Where an outbound connection dials.
#[derive(Clone)]
pub enum ConnectTarget {
    /// Dial a TCP socket and perform a `ws://` WebSocket upgrade using `uri`.
    Tcp { addr: SocketAddr, uri: String },
    /// Connect over an in-process [`MemoryNet`] and perform a `ws://` WebSocket upgrade using `uri`.
    Memory { net: MemoryNet, uri: String },
}

impl fmt::Debug for ConnectTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectTarget::Tcp { addr, uri } => f
                .debug_struct("Tcp")
                .field("addr", addr)
                .field("path", &pump::strip_uri_query(uri))
                .finish(),
            ConnectTarget::Memory { uri, .. } => f
                .debug_struct("Memory")
                .field("path", &pump::strip_uri_query(uri))
                .finish(),
        }
    }
}

impl ConnectTarget {
    /// Convert this target into a pure-data [`Connect`] message (for TCP targets, or for
    /// [`DialTarget::Memory`] when the target [`WsClient`] holds the matching [`MemoryNet`]).
    pub fn to_connect(&self) -> Connect {
        match self {
            ConnectTarget::Tcp { addr, uri } => Connect {
                target: DialTarget::Tcp { addr: addr.to_string() },
                uri: uri.clone(),
            },
            ConnectTarget::Memory { uri, .. } => Connect {
                target: DialTarget::Memory,
                uri: uri.clone(),
            },
        }
    }
}

/// Pure-data destination sent in a [`Connect`] request message (no runtime handles in messages).
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum DialTarget {
    /// Dial a TCP socket address (`ip:port`, parsed via `SocketAddr::from_str`).
    Tcp { addr: String },
    /// Dial a host by its name or address (an IPv6 one without brackets). A name is looked up for this dial, off the handlers, and its addresses are tried one after another; all
    /// of it within [`ClientConfig::handshake_timeout`]. A name that nobody knows ends the connection with [`EndReason::HostNotFound`].
    Host { host: String, port: u16 },
    /// Dial the [`MemoryNet`] configured on [`WsClient::memory`].
    Memory,
}

/// Request to open an outbound `ws://` connection on [`WsClient`].
#[derive(Clone, PartialEq, Eq, Message)]
#[message(name = "transport/Connect@1", reply = Result<ConnId, String>)]
pub struct Connect {
    pub target: DialTarget,
    /// Full `ws://` URI (query strings are never placed in [`Connection::path`] or `Debug`).
    pub uri: String,
}

impl fmt::Debug for Connect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connect")
            .field("target", &self.target)
            .field("path", &pump::strip_uri_query(&self.uri))
            .finish()
    }
}

/// Configuration for [`WsClient`].
#[derive(Clone)]
pub struct ClientConfig {
    /// Bytes accepted for a connection and not yet written to its socket, at most.
    pub outbound_high_water: usize,
    /// A connection that has not finished connecting + handshake by then is dropped.
    pub handshake_timeout: Duration,
    /// How long a closing connection may take to write its last frames before it is cut.
    pub close_timeout: Duration,
    /// Maximum incoming WebSocket message size in bytes (`None` means no limit).
    pub max_message_size: Option<usize>,
    /// Maximum incoming WebSocket frame size in bytes (`None` means no limit).
    pub max_frame_size: Option<usize>,
    /// Allocator (optional shared counter and/or 2-bit top tag) for [`ConnId`] values.
    pub id_allocator: ConnIdAllocator,
    /// Optional interval for sending WebSocket protocol `Ping` frames.
    pub ping_interval: Option<Duration>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientConfig {
    /// Construct outbound client settings with default limits.
    pub fn new() -> Self {
        Self {
            outbound_high_water: DEFAULT_HIGH_WATER,
            handshake_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(2),
            max_message_size: Some(DEFAULT_MAX_MESSAGE_SIZE),
            max_frame_size: Some(DEFAULT_MAX_FRAME_SIZE),
            id_allocator: ConnIdAllocator::new(),
            ping_interval: None,
        }
    }
}

// Registry state and local handles

/// Authoritative set of open connections committed alongside [`TransportFacts`] so a handler
/// crash or rollback cannot lose live connection ids.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "transport/LiveConns@1", key = Key)]
struct LiveConns(BTreeSet<ConnId>);

/// Non-data handles owned by the registry group (`Table` and optional client spawner).
struct RegistryLocal {
    table: conn::Table,
    client_shared: Option<Arc<pump::Shared>>,
}

impl RegistryLocal {
    fn new(table: conn::Table, client_shared: Option<Arc<pump::Shared>>) -> Self {
        Self { table, client_shared }
    }
}

// Server plugin

/// The WebSocket server. `deliver` is where inbound frames go: the consumer makes the family
/// (`s.to_family_in::<Inbound>(scope)`) and hands it in here. Declare the inbound family with
/// `s.for_each_serving(transport.connections, &[&inbound], build)` and serve each member
/// in the connection's child (`sub.message_in::<Inbound>(scope, conn)`), so one connection's
/// frames never wait behind another's. A frame that comes before its child is mounted waits for
/// it. The outbound mailbox has a server before the first inbound frame is delivered.
pub struct Transport {
    pub config: TransportConfig,
    pub deliver: ToFamily<Inbound>,
}

#[derive(Clone, Copy, Face)]
pub struct TransportFace {
    /// One member per open connection.
    pub connections: FamilyRead<Connection>,
    /// Per connection, by key: send a frame, close, or terminate. A send to a connection that has
    /// ended fails `Gone`, or is dropped if it ends after accepting it.
    pub send: ToFamily<Outbound>,
    pub facts: Read<TransportFacts>,
}

/// Lock-free snapshot reader for live outbound bytes queued on connections of a [`Transport`] or
/// [`WsClient`].
///
/// Pass a clone to [`Transport::with_buffers`] or [`WsClient::with_buffers`]. Reads check an
/// `AtomicUsize` updated under the connection queue's lock, so callers never block on `OutQueue`.
#[derive(Clone, Default)]
pub struct ConnBuffers(conn::Table);

impl ConnBuffers {
    /// Create a buffer reader to bind via [`Transport::with_buffers`] or [`WsClient::with_buffers`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Return accepted outbound bytes (queued plus currently being written) for `conn`, or `None`
    /// if `conn` is unknown, ended, or closed.
    pub fn buffered_bytes(&self, conn: ConnId) -> Option<usize> {
        self.0.buffered_bytes(conn)
    }

    /// The consumer knows who is there: `conn` may send messages of any size that the transport takes ([`TransportConfig::max_first_message_size`]).
    pub fn let_send_all(&self, conn: ConnId) {
        if let Some(meter) = self.0.get(conn).and_then(|io| io.meter.clone()) {
            meter.lift();
        }
    }

    /// Wait until no more than `bytes` of `conn` are unsent. Returns `true` if `conn` drained
    /// while still open, or `false` if `conn` is unknown or has ended. For who wants to decide
    /// late what to send.
    pub async fn drained_to(&self, conn: ConnId, bytes: usize) -> bool {
        match self.0.get(conn) {
            Some(io) => io.drained_to(bytes).await,
            None => false,
        }
    }
}

/// [`Transport`] wrapped to publish live outbound queue depths through a [`ConnBuffers`] handle
/// (and optionally deliver [`ConnEvent`] notifications).
pub struct TransportWithBuffers {
    inner: Transport,
    buffers: ConnBuffers,
    events: Option<To<ConnEvent>>,
}

impl TransportWithBuffers {
    /// Also deliver connection lifecycle events (`Opened`, `Ping`, `Pong`, `Ended`) to `events`.
    pub fn with_events(mut self, events: To<ConnEvent>) -> Self {
        self.events = Some(events);
        self
    }
}

impl Plugin for TransportWithBuffers {
    type Face = TransportFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        build_transport(self.inner, self.buffers.0, self.events, key, s)
    }
}

/// [`Transport`] wrapped to deliver [`ConnEvent`] lifecycle notifications.
pub struct TransportWithEvents {
    inner: Transport,
    events: To<ConnEvent>,
}

impl TransportWithEvents {
    /// Also attach a [`ConnBuffers`] reader so callers can inspect live queued outbound bytes.
    pub fn with_buffers(self, buffers: ConnBuffers) -> TransportWithBuffers {
        TransportWithBuffers {
            inner: self.inner,
            buffers,
            events: Some(self.events),
        }
    }
}

impl Plugin for TransportWithEvents {
    type Face = TransportFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        build_transport(self.inner, conn::Table::default(), Some(self.events), key, s)
    }
}

impl Transport {
    /// Attach a [`ConnBuffers`] reader so callers can inspect live queued outbound bytes per
    /// connection without altering [`TransportConfig`] or [`TransportFace`].
    pub fn with_buffers(self, buffers: ConnBuffers) -> TransportWithBuffers {
        TransportWithBuffers {
            inner: self,
            buffers,
            events: None,
        }
    }

    /// Deliver connection lifecycle events (`Opened`, `Ping`, `Pong`, `Ended`) to `events`,
    /// matching [`WsClient::events`], without altering [`Transport`] or [`TransportFace`].
    pub fn with_events(self, events: To<ConnEvent>) -> TransportWithEvents {
        TransportWithEvents { inner: self, events }
    }
}

impl Plugin for Transport {
    type Face = TransportFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        build_transport(self, conn::Table::default(), None, key, s)
    }
}

fn build_transport(
    plugin: Transport,
    table: conn::Table,
    events: Option<To<ConnEvent>>,
    key: Key,
    s: &mut Setup,
) -> Result<TransportFace, SetupError> {
    let listener = pump::Listener::bind(&plugin.config.listen)?;
    let facts = s.state_with(
        key.clone(),
        TransportFacts {
            listening: listener.address(),
            ..TransportFacts::default()
        },
    );
    let live = s.private_state_with(key.child("live"), LiveConns::default());
    let conns = s.family_slot::<Connection>(key.child("connections"));
    let out_scope = key.child("outbound");
    let send = s.to_family_in::<Outbound>(&out_scope);
    let opened = s.private_message::<Opened>(key.clone());
    let ended = s.private_message::<Ended>(key.clone());
    let ends = EndPost::new(s, ended, pump::MAX_TOLD)?;
    let table_for_reg = table.clone();
    s.group((facts, live))
        .local_with(move || RegistryLocal::new(table_for_reg.clone(), None))
        .on_with(opened, on_opened, conns)
        .on_with(ended, on_ended, (conns, ends.clone()));

    // One child per member: the connection's outbox and writer.
    let table_for_children = table.clone();
    s.for_each_serving(conns.read_only(), &[&send], move |id, _member, sub| {
        match table_for_children.get(id) {
            Some(io) => conn::wire(sub, out_scope.clone(), id, io),
            // Ended before its child was mounted: the member is on its way out.
            None => Ok(()),
        }
    });

    let shared = Arc::new(pump::Shared {
        common: pump::CommonConfig {
            outbound_high_water: plugin.config.outbound_high_water,
            handshake_timeout: plugin.config.handshake_timeout,
            close_timeout: plugin.config.close_timeout,
            max_message_size: plugin.config.max_message_size,
            max_frame_size: plugin.config.max_frame_size,
            ping_interval: None,
            last_look: plugin.config.last_look,
        },
        who: plugin.config.who,
        max_first_message_size: plugin.config.max_first_message_size,
        id_allocator: plugin.config.id_allocator,
        deliver: plugin.deliver,
        send,
        events: events.map(|to| s.post(&to, pump::MAX_TOLD)).transpose()?,
        memory: None,
        opened,
        ended: ends.clone(),
        table,
        tasks: s.native_tasks(),
    });
    shared
        .tasks
        .spawn("transport-accept", pump::accept_loop(listener, shared.clone()))
        .map_err(|e| SetupError::new("transport-accept", format!("{e:?}"), "give the runtime native workers"))?;

    Ok(TransportFace {
        connections: conns.read_only(),
        send,
        facts: facts.read_only(),
    })
}

// Client plugin

/// Outbound WebSocket client connector symmetric to [`Transport`].
pub struct WsClient {
    pub config: ClientConfig,
    /// Per-connection inbound data frames, keyed by [`ConnId`].
    pub deliver: ToFamily<Inbound>,
    /// Optional lifecycle and protocol ping/pong notifications.
    pub events: Option<To<ConnEvent>>,
    /// Optional in-process network used for [`DialTarget::Memory`] connections.
    pub memory: Option<MemoryNet>,
}

/// [`WsClient`] wrapped to publish live outbound queue depths through a [`ConnBuffers`] handle.
pub struct WsClientWithBuffers {
    inner: WsClient,
    buffers: ConnBuffers,
}

impl Plugin for WsClientWithBuffers {
    type Face = ClientFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<ClientFace, SetupError> {
        build_ws_client(self.inner, self.buffers.0, key, s)
    }
}

impl WsClient {
    /// Attach a [`ConnBuffers`] reader so callers can inspect live queued outbound bytes per
    /// connection without altering [`ClientConfig`] or [`ClientFace`].
    pub fn with_buffers(self, buffers: ConnBuffers) -> WsClientWithBuffers {
        WsClientWithBuffers { inner: self, buffers }
    }
}

#[derive(Clone, Copy, Face)]
pub struct ClientFace {
    /// One member per open outbound connection.
    pub connections: FamilyRead<Connection>,
    /// Per connection, by key: send a frame, close, or terminate.
    pub send: ToFamily<Outbound>,
    /// Open a new outbound `ws://` connection; returns the allocated [`ConnId`] immediately.
    pub connect: To<Connect>,
    pub facts: Read<TransportFacts>,
}

impl Plugin for WsClient {
    type Face = ClientFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<ClientFace, SetupError> {
        build_ws_client(self, conn::Table::default(), key, s)
    }
}

fn build_ws_client(plugin: WsClient, table: conn::Table, key: Key, s: &mut Setup) -> Result<ClientFace, SetupError> {
    let facts = s.state_with(
        key.clone(),
        TransportFacts {
            listening: "client".into(),
            ..TransportFacts::default()
        },
    );
    let conns = s.family_slot::<Connection>(key.child("connections"));
    let out_scope = key.child("outbound");
    let send = s.to_family_in::<Outbound>(&out_scope);
    let opened = s.private_message::<Opened>(key.clone());
    let ended = s.private_message::<Ended>(key.clone());
    let ends = EndPost::new(s, ended, pump::MAX_TOLD)?;
    let connect = s.message::<Connect>(key.child("connect"));
    let table_for_reg = table.clone();

    let shared = Arc::new(pump::Shared {
        common: pump::CommonConfig {
            outbound_high_water: plugin.config.outbound_high_water,
            handshake_timeout: plugin.config.handshake_timeout,
            close_timeout: plugin.config.close_timeout,
            max_message_size: plugin.config.max_message_size,
            max_frame_size: plugin.config.max_frame_size,
            ping_interval: plugin.config.ping_interval,
            last_look: None,
        },
        who: Who::Everybody,
        max_first_message_size: None,
        id_allocator: plugin.config.id_allocator,
        deliver: plugin.deliver,
        send,
        events: plugin.events.map(|to| s.post(&to, pump::MAX_TOLD)).transpose()?,
        memory: plugin.memory,
        opened,
        ended: ends.clone(),
        table: table.clone(),
        tasks: s.native_tasks(),
    });

    let live = s.private_state_with(key.child("live"), LiveConns::default());
    let shared_for_reg = shared.clone();
    s.group((facts, live))
        .local_with(move || RegistryLocal::new(table_for_reg.clone(), Some(shared_for_reg.clone())))
        .on_with(opened, on_opened, conns)
        .on_with(ended, on_ended, (conns, ends.clone()))
        .on(connect, on_connect);

    let table_for_children = table;
    s.for_each_serving(
        conns.read_only(),
        &[&send],
        move |id, _member, sub| match table_for_children.get(id) {
            Some(io) => conn::wire(sub, out_scope.clone(), id, io),
            None => Ok(()),
        },
    );

    Ok(ClientFace {
        connections: conns.read_only(),
        send,
        connect,
        facts: facts.read_only(),
    })
}

fn on_connect(
    m: In<Connect>,
    _f: &TransportFacts,
    _live: &LiveConns,
    reg: Local<RegistryLocal>,
) -> Reply<Result<ConnId, String>> {
    let Some(shared) = reg.client_shared.as_ref().map(Arc::clone) else {
        return Reply(Err("client connector state unavailable".into()));
    };
    let req = m.into_inner();
    if let Err(why) = pump::validate_ws_uri(&req.uri) {
        return Reply(Err(why));
    }
    let resolved = match req.target {
        DialTarget::Tcp { addr } => match addr.parse::<SocketAddr>() {
            Ok(parsed) => pump::ResolvedDialTarget::Tcp(parsed),
            Err(e) => return Reply(Err(format!("invalid TCP socket address: {e}"))),
        },
        DialTarget::Host { host, port } => pump::ResolvedDialTarget::Host(host, port),
        DialTarget::Memory => {
            if shared.memory.is_none() {
                return Reply(Err("memory network not configured on this WsClient".into()));
            }
            pump::ResolvedDialTarget::Memory
        }
    };
    let Some(id) = shared.id_allocator.try_next() else {
        return Reply(Err("connection id space exhausted".into()));
    };
    let sh = Arc::clone(&shared);
    // outside the runtime: the dial task can start immediately, but may
    // touch the network only after the registry has committed its reply.
    let (start, gate) = async_channel::bounded(1);
    if let Err(e) = shared.tasks.spawn(&format!("ws-client-{id}"), async move {
        if gate.recv().await.is_ok() {
            pump::connect_conn(id, resolved, req.uri, sh).await;
        }
    }) {
        return Reply(Err(format!("cannot spawn client connection task: {e:?}")));
    }
    if let Err(err) = funga_stroma::at_commit(move || {
        // may be lost: the plugin has already cancelled the dial task
        let _ = start.try_send(());
    }) {
        return Reply(Err(err.to_string()));
    }
    Reply(Ok(id))
}

fn on_opened(
    m: In<Opened>,
    f: &mut TransportFacts,
    live: &mut LiveConns,
    reg: Local<RegistryLocal>,
    conns: FamilySlot<Connection>,
) -> Result<(), funga_stroma::CallError> {
    let Opened { conn, member } = m.into_inner();
    if !reg.table.mark_opened(conn) {
        // The connection task was cancelled before `on_opened` ran.
        return Ok(());
    }
    conns.put(conn, member)?;
    live.0.insert(conn);
    f.accepted = f.accepted.saturating_add(1);
    f.open = f.open.saturating_add(1);
    Ok(())
}

#[derive(Clone)]
struct EndPost {
    post: funga_stroma::Post<Ended>,
    target: To<Ended>,
    tasks: funga_stroma::NativeTasks,
}

impl EndPost {
    fn new(s: &mut Setup, target: To<Ended>, limit: usize) -> Result<Self, SetupError> {
        Ok(Self {
            post: s.post(&target, limit)?,
            target,
            tasks: s.native_tasks(),
        })
    }

    fn send(&self, notice: Ended) -> Result<(), funga_stroma::CallError> {
        match self.post.send(notice.clone()) {
            Err(funga_stroma::CallError::Failed(_)) => {
                // The bounded post is saturated. Keep the last obligation of
                // this connection alive until the registry admits it. Order
                // across IDs is immaterial and each ID has just one end.
                let target = self.target;
                self.tasks.spawn("transport end", async move {
                    if let Err(err) = target.send(notice).await
                        && !matches!(err, funga_stroma::CallError::Gone(_) | funga_stroma::CallError::Stopped)
                    {
                        funga_stroma::log(&format!("transport: end delivery failed: {err}"));
                    }
                })
            }
            other => other,
        }
    }
}

// The socket is already closed. A rolled-back one-way turn has no caller
// to retry it, so return its notice to the same post on rollback.
struct PendingEnd {
    ends: EndPost,
    notice: Option<Ended>,
}

impl Drop for PendingEnd {
    fn drop(&mut self) {
        if let Some(notice) = self.notice.take()
            && let Err(err) = self.ends.send(notice)
            && !matches!(err, funga_stroma::CallError::Gone(_))
        {
            funga_stroma::log(&format!("transport: could not retry an end notice: {err}"));
        }
    }
}

impl PendingEnd {
    fn committed(mut self) {
        self.notice = None;
    }
}

fn on_ended(
    m: In<Ended>,
    f: &mut TransportFacts,
    live: &mut LiveConns,
    conns: FamilySlot<Connection>,
    ends: funga_stroma::Config<EndPost>,
) -> Result<(), funga_stroma::CallError> {
    let notice = m.into_inner();
    let pending = PendingEnd {
        ends: (*ends).clone(),
        notice: Some(notice.clone()),
    };
    funga_stroma::at_commit(move || pending.committed())?;
    let Ended { conn, why } = notice;
    if !matches!(why, EndReason::Handshake(_) | EndReason::HostNotFound(_)) {
        if !live.0.remove(&conn) {
            // `Opened` never committed for this id (e.g. cancelled mid-`opened.ask`).
            return Ok(());
        }
        conns.remove(conn)?;
        f.open = f.open.saturating_sub(1);
    }
    let count = match why {
        EndReason::PeerClosed(_) => &mut f.closed_by_peer,
        EndReason::ServerClosed(_) | EndReason::TooLarge { .. } => &mut f.closed_by_server,
        EndReason::HighWater => &mut f.closed_high_water,
        EndReason::WriterFailed => &mut f.writer_failures,
        EndReason::ConsumerGone => &mut f.consumer_gone,
        EndReason::Io(_) => &mut f.io_errors,
        EndReason::Handshake(_) | EndReason::HostNotFound(_) => &mut f.handshake_failures,
    };
    *count = count.saturating_add(1);
    Ok(())
}

#[cfg(test)]
mod end_tests {
    use super::*;
    use funga_stroma::Runtime;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn a_saturated_post_keeps_the_rolled_back_end() {
        struct Sink(Arc<AtomicUsize>);
        impl Plugin for Sink {
            type Face = EndPost;
            fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let target = s.private_message::<Ended>(key);
                s.actor(
                    move |_: In<Ended>| {
                        self.0.fetch_add(1, Ordering::Relaxed);
                    },
                    target,
                );
                EndPost::new(s, target, 1)
            }
        }
        let rt = Runtime::stepped(72);
        let count = Arc::new(AtomicUsize::new(0));
        let (_, ends) = rt.add(Sink(count.clone()), "sink").unwrap();
        let notice = |conn| Ended {
            conn,
            why: EndReason::WriterFailed,
        };
        ends.send(notice(1)).unwrap();
        drop(PendingEnd {
            ends,
            notice: Some(notice(2)),
        });
        rt.run_until_settled(10000);
        assert_eq!(count.load(Ordering::Relaxed), 2);
    }
}
