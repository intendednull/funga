//! `chat-relay-server` — WebSocket chat relay built as a Stroma plugin over Armillaria.
//!
//! Each piece of the relay owns one concern as Stroma state and handlers:
//! - [`RelayPlugin`] (`chat-relay`) owns the routing table (`(room, peer) -> ConnId`), checks
//!   room binding, protocol version, and source peer without decoding sealed bodies, and
//!   publishes [`RelayCounters`].
//! - [`Transport`] (`funga-armillaria`) accepts RFC 6455 WebSocket connections, enforces size
//!   limits (including a 4 KiB cap until `Hello` binds the peer), and exposes open connections
//!   as a family.
//! - `ConnControl` serializes `Hello` binding (`BindPeer`) and connection endings
//!   (`ConnEvent::Ended`) so a late `Hello` can never attach a route after the connection ended.
//! - For each open connection, `Setup::for_each_in` mounts a child scope containing:
//!   1. `ConnSession` — decodes `WireMsg` frames, binds `(room, peer)` on the first `Hello`
//!      (lifting the first-message size cap and closing any displaced connection), and forwards
//!      subsequent frames to `RelayPlugin` with backpressure (`send_or_decline`).
//!   2. `ConnQueue` — maintains one bounded FIFO lane per frame class (`Rel`, `Disp`, `Bulk`)
//!      stored in a private `FamilySlot` so frame payloads stay out of group state snapshots.
//!      When a lane is full, `Rel` and `Bulk` refuse the new frame while `Disp` drops its oldest
//!      entry. Frames leave strictly in `Rel > Disp > Bulk` order.
//!   3. `WriteDispatch` and `Writer` — `WriteDispatch` hands one prioritized batch at a time to
//!      `Writer`, which sends each frame to Armillaria and waits until the socket drains to
//!      `drain_target_bytes` (default 16 KiB, so a newly arrived `Rel` frame waits behind at
//!      most 16 KiB plus one frame already being written). If `Writer` fails or panics,
//!      `WriteDispatch` closes the connection with code 1011 so it never goes mute.
//! - When a connection closes, Armillaria removes its member and Stroma tears down the child
//!   scope and frees its queued frames automatically.

use chat_proto::{FrameClass, PeerId, RoomId};
use chat_relay::{
    ConnId, RelayAttach, RelayConfig, RelayCountDelta, RelayDeliver, RelayDetach, RelayDropMatching, RelayInbound,
    RelayPlugin,
};
pub use chat_relay::{RelayCounters, RelayStats};
use chat_wire::{MAX_WIRE_BYTES, WireMsg};
use funga_armillaria::{
    CloseKind, ConnBuffers, ConnEvent, Connection, Frame, Inbound, Listen, Outbound, Transport, TransportConfig,
    TransportFacts, Who,
};
use funga_stroma::{
    Batch, CallError, Codec, Config, Face, FamilyRead, FamilySlot, HandlerErr, In, Key, Message, Plugin, Queue, Read,
    Reply, Setup, SetupError, State, To, ToFamily,
};
use std::time::Duration;

/// Maximum bytes allowed for the first WebSocket message before `Hello` binds the peer.
pub const MAX_HELLO_BYTES: usize = 4096;

/// Default outbound queue capacities per connection.
pub const DEFAULT_QR: usize = 64;
pub const DEFAULT_QD: usize = 16;
pub const DEFAULT_QB: usize = 32;

/// Default bytes allowed in flight in Armillaria's outbound buffer per connection (16 KiB).
/// A newly arrived `Rel` frame waits behind at most this many bytes (plus one frame already
/// being written to the socket). Set to `0` for strictly one frame in service at a time.
pub const DEFAULT_DRAIN_TARGET_BYTES: usize = 16 * 1024;

/// Cap one writer batch well below Armillaria's 64-place `Outbound` mailbox.
const MAX_WRITE_BATCH_FRAMES: usize = 32;

/// Maximum retries when a freshly opened connection's Armillaria `Outbound` child is still
/// mounting (`CallError::Full` while `buffered_bytes(conn)` is `Some`).
const MOUNT_FULL_RETRIES: usize = 50;

const BIND_QUEUE: Queue = Queue {
    places: 2048,
    bytes: 2048 * 1024,
};

const WRITE_NEXT_QUEUE: Queue = Queue {
    places: 4,
    bytes: 4 * (MAX_WIRE_BYTES + DEFAULT_DRAIN_TARGET_BYTES + 4096),
};

// Public configuration, messages, and face

/// Per-connection capacities for the three frame-class outbound lanes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueCaps {
    pub qr: usize,
    pub qd: usize,
    pub qb: usize,
}

impl Default for QueueCaps {
    fn default() -> Self {
        Self {
            qr: DEFAULT_QR,
            qd: DEFAULT_QD,
            qb: DEFAULT_QB,
        }
    }
}

impl QueueCaps {
    /// Clamp each lane capacity to at least `1`.
    pub fn normalized(self) -> Self {
        Self {
            qr: self.qr.max(1),
            qd: self.qd.max(1),
            qb: self.qb.max(1),
        }
    }

    const fn cap(self, class: FrameClass) -> usize {
        match class {
            FrameClass::Rel => self.qr,
            FrameClass::Disp => self.qd,
            FrameClass::Bulk => self.qb,
        }
    }
}

/// Configuration for [`RelayServer`].
#[derive(Clone)]
pub struct RelayServerConfig {
    /// Where to listen (`Listen::Tcp` for production, `Listen::Memory` for stepped tests).
    pub listen: Listen,
    /// Per-connection lane capacities for `Rel`, `Disp`, and `Bulk`.
    pub caps: QueueCaps,
    /// Target buffered bytes in Armillaria before popping the next prioritized batch.
    /// `0` keeps strictly one frame in service per connection.
    pub drain_target_bytes: usize,
    /// Handshake timeout passed to Armillaria.
    pub handshake_timeout: Duration,
    /// Graceful close timeout passed to Armillaria.
    pub close_timeout: Duration,
}

impl RelayServerConfig {
    pub fn new(listen: Listen) -> Self {
        Self {
            listen,
            caps: QueueCaps::default(),
            drain_target_bytes: DEFAULT_DRAIN_TARGET_BYTES,
            handshake_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(2),
        }
    }
}

/// Terminate all bound connections matching optional `room` and/or `peer` filters.
/// Returns the number of matching connections told to close.
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "relay_server/DropConn@1", key = (), reply = u64)]
pub struct DropConn {
    pub room: Option<RoomId>,
    pub peer: Option<PeerId>,
}

/// Public face of [`RelayServer`].
#[derive(Clone, Copy, Face)]
pub struct RelayServerFace {
    pub counters: Read<RelayCounters>,
    pub stats: To<RelayStats>,
    pub drop_conn: To<DropConn>,
    pub facts: Read<TransportFacts>,
    pub connections: FamilyRead<Connection>,
}

// Frame-class lane policy and private state/messages

const fn class_index(class: FrameClass) -> u8 {
    match class {
        FrameClass::Rel => 0,
        FrameClass::Disp => 1,
        FrameClass::Bulk => 2,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OverflowPolicy {
    Refuse,
    DropOldest,
}

/// Single source of truth for per-class overflow behaviour: reliable and bulk frames refuse on a
/// full lane so queued frames are never evicted; display frames drop their oldest queued entry.
const fn overflow_policy(class: FrameClass) -> OverflowPolicy {
    match class {
        FrameClass::Rel | FrameClass::Bulk => OverflowPolicy::Refuse,
        FrameClass::Disp => OverflowPolicy::DropOldest,
    }
}

/// Stroma serializes multiple message handlers only inside a `group`, which requires a
/// `StateSlot`; this empty state exists solely to serialize `BindPeer` and `ConnEvent::Ended`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "relay_server/ConnControl@1", key = ())]
struct ConnControlState;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
enum BindOutcome {
    Bound,
    Busy,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay_server/BindPeer@1", key = (), reply = BindOutcome, queue = BIND_QUEUE)]
struct BindPeer {
    conn: ConnId,
    room: RoomId,
    peer: PeerId,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "relay_server/ConnSession@1", key = ())]
struct ConnSessionState {
    hello_received: bool,
    closing: bool,
}

/// Ordered by `(class, seq)` so `FamilySlot::try_range_limited(..)` yields queued frames directly
/// in strict `Rel > Disp > Bulk` order, FIFO within each class.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
struct QueueKey {
    class: u8,
    seq: u64,
}

impl QueueKey {
    const fn for_class(class: FrameClass, seq: u64) -> Self {
        Self {
            class: class_index(class),
            seq,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "relay_server/QueuedFrame@1", key = QueueKey)]
struct QueuedFrame {
    bytes: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
struct Lane {
    head: u64,
    tail: u64,
}

impl Lane {
    fn len(&self) -> usize {
        usize::try_from(self.tail.saturating_sub(self.head)).unwrap_or(usize::MAX)
    }

    fn push_seq(&mut self) -> u64 {
        let seq = self.tail;
        self.tail = seq.saturating_add(1);
        seq
    }

    fn pop_head(&mut self) -> u64 {
        let seq = self.head;
        self.head = seq.saturating_add(1);
        seq
    }

    fn advance_past(&mut self, seq: u64) {
        self.head = seq.saturating_add(1);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "relay_server/ConnQueue@1", key = ())]
struct ConnQueueState {
    lanes: [Lane; 3],
    in_flight: bool,
    closing: bool,
}

impl ConnQueueState {
    fn lane_mut(&mut self, class: FrameClass) -> &mut Lane {
        let [rel, disp, bulk] = &mut self.lanes;
        match class {
            FrameClass::Rel => rel,
            FrameClass::Disp => disp,
            FrameClass::Bulk => bulk,
        }
    }

    fn advance_lane_past(&mut self, class_idx: u8, seq: u64) {
        if let Some(lane) = self.lanes.get_mut(usize::from(class_idx)) {
            lane.advance_past(seq);
        }
    }

    fn total_len(&self) -> usize {
        self.lanes.iter().fold(0usize, |acc, l| acc.saturating_add(l.len()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay_server/WriteNext@1", key = (), reply = (), queue = WRITE_NEXT_QUEUE)]
struct WriteNext {
    frames: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay_server/WriteBatch@1", key = (), reply = bool, queue = WRITE_NEXT_QUEUE)]
struct WriteBatch {
    frames: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "relay_server/WriteDone@1", key = (), reply = ())]
struct WriteDone {
    written: u64,
    ok: bool,
}

#[derive(Clone)]
struct SessionCfg {
    conn: ConnId,
    buffers: ConnBuffers,
}

#[derive(Clone)]
struct QueueCfg {
    conn: ConnId,
    caps: QueueCaps,
    drain_target_bytes: usize,
}

#[derive(Clone)]
struct WriterCfg {
    conn: ConnId,
    buffers: ConnBuffers,
    drain_target_bytes: usize,
}

// Helpers for Armillaria outbound control and close

async fn ask_outbound_while_open(conn: ConnId, msg: Outbound, buffers: &ConnBuffers, send: ToFamily<Outbound>) -> bool {
    for _ in 0..MOUNT_FULL_RETRIES {
        match send.ask(conn, msg.clone()).await {
            Ok(()) => return true,
            Err(CallError::Full) if buffers.buffered_bytes(conn).is_some() => {
                // Armillaria's sibling `for_each_in` may still be mounting this connection's
                // outbound actor in the first moment after open; yield briefly and retry.
                if funga_stroma::sleep(Duration::from_millis(1)).await.is_err() {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    false
}

async fn close_with_code(
    st: &mut ConnSessionState,
    conn: ConnId,
    buffers: &ConnBuffers,
    send: ToFamily<Outbound>,
    code: u16,
    reason: &str,
) {
    st.closing = true;
    // may be lost: the connection may already have ended before the close frame is queued
    let _ = ask_outbound_while_open(
        conn,
        Outbound::Close(CloseKind::from_code_reason(code, reason)),
        buffers,
        send,
    )
    .await;
}

// Connection lifecycle and admin handlers

/// Serialized with `on_conn_event` in one group so a `Hello` from a connection that already ended
/// (whose `ConnBuffers` entry is removed before `ConnEvent::Ended` is posted) can never attach a
/// route after detach.
async fn on_bind_peer(
    m: In<BindPeer>,
    _st: &mut ConnControlState,
    buffers: Config<ConnBuffers>,
    attach: To<RelayAttach>,
    send: ToFamily<Outbound>,
) -> Result<Reply<BindOutcome>, CallError> {
    let BindPeer { conn, room, peer } = m.into_inner();
    if buffers.buffered_bytes(conn).is_none() {
        return Ok(Reply(BindOutcome::Closed));
    }
    match attach.ask(RelayAttach { conn, room, peer }).await {
        Ok(displaced) => {
            if let Some(old_conn) = displaced {
                // may be lost: the displaced connection may already have closed on its own
                let _ = ask_outbound_while_open(old_conn, Outbound::Terminate, &buffers, send).await;
            }
            Ok(Reply(BindOutcome::Bound))
        }
        Err(CallError::Full) => Ok(Reply(BindOutcome::Busy)),
        Err(_) => Ok(Reply(BindOutcome::Closed)),
    }
}

fn on_conn_event(m: In<ConnEvent>, _st: &mut ConnControlState, detach: To<RelayDetach>) -> Result<(), HandlerErr> {
    if let ConnEvent::Ended { conn, .. } = m.into_inner() {
        detach.send_or_decline(RelayDetach { conn })?;
    }
    Ok(())
}

async fn on_drop_conn(
    m: In<DropConn>,
    buffers: Config<ConnBuffers>,
    drop_matching: To<RelayDropMatching>,
    send: ToFamily<Outbound>,
) -> Result<Reply<u64>, CallError> {
    let DropConn { room, peer } = m.into_inner();
    let conns = drop_matching.ask(RelayDropMatching { room, peer }).await?;
    let mut dropped = 0u64;
    for conn in conns {
        // may be lost: the matching connection may already be closing or torn down
        let _ = ask_outbound_while_open(conn, Outbound::Terminate, &buffers, send).await;
        dropped = dropped.saturating_add(1);
    }
    Ok(Reply(dropped))
}

// Per-connection inbound session handler

async fn on_inbound_frame(
    m: In<Inbound>,
    st: &mut ConnSessionState,
    cfg: Config<SessionCfg>,
    bind_peer: To<BindPeer>,
    relay_inbound: To<RelayInbound>,
    send: ToFamily<Outbound>,
) -> Result<(), HandlerErr> {
    if st.closing {
        return Ok(());
    }
    let bytes = match m.into_inner().frame {
        Frame::Binary(bytes) => bytes,
        Frame::Text(_) => {
            close_with_code(st, cfg.conn, &cfg.buffers, send, 1003, "binary frames only").await;
            return Ok(());
        }
    };
    let msg = match WireMsg::from_bytes(&bytes) {
        Ok(msg) => msg,
        Err(_) => {
            close_with_code(st, cfg.conn, &cfg.buffers, send, 1002, "invalid wire message").await;
            return Ok(());
        }
    };
    match msg {
        WireMsg::Hello { room, peer } => {
            if st.hello_received {
                // Keep the connection open and ignore duplicate Hello frames.
                return Ok(());
            }
            match bind_peer
                .ask(BindPeer {
                    conn: cfg.conn,
                    room,
                    peer,
                })
                .await
            {
                Ok(BindOutcome::Bound) => {
                    cfg.buffers.let_send_all(cfg.conn);
                    st.hello_received = true;
                }
                Ok(BindOutcome::Busy) => {
                    close_with_code(st, cfg.conn, &cfg.buffers, send, 1013, "server busy").await;
                }
                Ok(BindOutcome::Closed) | Err(_) => {
                    st.closing = true;
                }
            }
            Ok(())
        }
        WireMsg::Frame(envelope) => {
            if !st.hello_received {
                close_with_code(st, cfg.conn, &cfg.buffers, send, 1002, "expected Hello").await;
                return Ok(());
            }
            relay_inbound.send_or_decline(RelayInbound {
                conn: cfg.conn,
                envelope,
            })?;
            Ok(())
        }
    }
}

// Per-connection prioritized outbound queue and supervised writer

/// Pop up to `budget_bytes` (always at least one frame, capped at `MAX_WRITE_BATCH_FRAMES`) in
/// strict `Rel > Disp > Bulk` order using `QueueKey`'s sort order in a single family range read.
async fn pop_next_batch(
    st: &mut ConnQueueState,
    frames: FamilySlot<QueuedFrame>,
    budget_bytes: usize,
) -> Result<Vec<Vec<u8>>, CallError> {
    if st.total_len() == 0 {
        return Ok(Vec::new());
    }
    let rows = frames.try_range_limited(.., MAX_WRITE_BATCH_FRAMES).await?;
    let mut out = Vec::with_capacity(rows.len());
    let mut bytes_sum = 0usize;
    for (key, queued) in rows {
        let len = queued.bytes.len();
        if !out.is_empty() && bytes_sum.saturating_add(len) > budget_bytes {
            break;
        }
        st.advance_lane_past(key.class, key.seq);
        frames.remove(key)?;
        bytes_sum = bytes_sum.saturating_add(len);
        out.push(queued.bytes);
        if bytes_sum >= budget_bytes {
            break;
        }
    }
    Ok(out)
}

async fn start_next_write(
    st: &mut ConnQueueState,
    cfg: &QueueCfg,
    frames: FamilySlot<QueuedFrame>,
    dispatch: To<WriteNext>,
    send: ToFamily<Outbound>,
) -> Result<(), CallError> {
    let next = pop_next_batch(st, frames, cfg.drain_target_bytes).await?;
    if next.is_empty() {
        return Ok(());
    }
    match dispatch.try_send(WriteNext { frames: next }) {
        Ok(()) => {
            st.in_flight = true;
            Ok(())
        }
        Err(CallError::Gone(_)) => {
            // The connection child scope is already being torn down.
            st.closing = true;
            Ok(())
        }
        Err(err) => {
            // Never leave an open connection silently mute: close it immediately before failing.
            // may be lost: the connection may already be closing or torn down
            let _ = send
                .ask(
                    cfg.conn,
                    Outbound::Close(CloseKind::from_code_reason(1011, "relay writer queue failed")),
                )
                .await;
            Err(err)
        }
    }
}

async fn on_deliver(
    batch: Batch<RelayDeliver>,
    st: &mut ConnQueueState,
    cfg: Config<QueueCfg>,
    frames: FamilySlot<QueuedFrame>,
    dispatch: To<WriteNext>,
    send: ToFamily<Outbound>,
    count_delta: To<RelayCountDelta>,
) -> Result<(), CallError> {
    if st.closing || batch.is_empty() {
        return Ok(());
    }
    let mut delta = RelayCountDelta::default();
    for RelayDeliver { envelope } in batch {
        let class = envelope.class;
        let cap = cfg.caps.cap(class);
        let lane = st.lane_mut(class);
        match overflow_policy(class) {
            OverflowPolicy::Refuse if lane.len() >= cap => {
                delta.record_refused(class);
                continue;
            }
            OverflowPolicy::DropOldest => {
                while lane.len() >= cap {
                    let drop_seq = lane.pop_head();
                    frames.remove(QueueKey::for_class(class, drop_seq))?;
                    delta.record_dropped_disp();
                }
            }
            OverflowPolicy::Refuse => {}
        }
        let seq = lane.push_seq();
        let bytes = WireMsg::Frame(envelope).to_bytes();
        frames.put(QueueKey::for_class(class, seq), QueuedFrame { bytes })?;
        delta.record_enqueued(class);
        delta.high_water = delta.high_water.max(st.total_len() as u64);
    }

    if !st.in_flight {
        start_next_write(st, &cfg, frames, dispatch, send).await?;
    }
    if !delta.is_empty() {
        // may be lost: observability counters only; routing and delivery do not depend on them
        let _ = count_delta.try_send(delta);
    }
    Ok(())
}

async fn on_write_done(
    m: In<WriteDone>,
    st: &mut ConnQueueState,
    cfg: Config<QueueCfg>,
    frames: FamilySlot<QueuedFrame>,
    dispatch: To<WriteNext>,
    send: ToFamily<Outbound>,
    count_delta: To<RelayCountDelta>,
) -> Result<(), CallError> {
    st.in_flight = false;
    let done = m.into_inner();
    if !done.ok {
        st.closing = true;
        return Ok(());
    }
    if done.written > 0 {
        // may be lost: observability counter only; delivery already completed
        let _ = count_delta.try_send(RelayCountDelta {
            written: done.written,
            ..RelayCountDelta::default()
        });
    }
    if !st.closing {
        start_next_write(st, &cfg, frames, dispatch, send).await?;
    }
    Ok(())
}

/// Supervises [`on_write_batch`] via `ask`: if the writer fails or panics, closes the connection
/// with RFC 6455 code 1011 so it never stays open with `in_flight == true`.
async fn on_dispatch_write(
    m: In<WriteNext>,
    cfg: Config<WriterCfg>,
    writer: To<WriteBatch>,
    send: ToFamily<Outbound>,
    write_done: To<WriteDone>,
) -> Result<(), CallError> {
    let frames = m.into_inner().frames;
    let total = frames.len() as u64;
    let ok = match writer.ask(WriteBatch { frames }).await {
        Ok(drained) => drained,
        Err(_) => {
            // may be lost: the connection may already have ended when the writer failed
            let _ = ask_outbound_while_open(
                cfg.conn,
                Outbound::Close(CloseKind::from_code_reason(1011, "relay writer failed")),
                &cfg.buffers,
                send,
            )
            .await;
            false
        }
    };
    // may be lost: the connection queue tears down with this child scope when the socket closes
    let _ = write_done.try_send(WriteDone {
        written: if ok { total } else { 0 },
        ok,
    });
    Ok(())
}

async fn on_write_batch(m: In<WriteBatch>, cfg: Config<WriterCfg>, send: ToFamily<Outbound>) -> Reply<bool> {
    for bytes in m.into_inner().frames {
        if !ask_outbound_while_open(cfg.conn, Outbound::Frame(Frame::Binary(bytes)), &cfg.buffers, send).await {
            return Reply(false);
        }
    }
    Reply(cfg.buffers.drained_to(cfg.conn, cfg.drain_target_bytes).await)
}

// Plugin assembly

/// WebSocket chat relay server plugin.
pub struct RelayServer {
    pub config: RelayServerConfig,
}

impl Plugin for RelayServer {
    type Face = RelayServerFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<RelayServerFace, SetupError> {
        let caps = self.config.caps.normalized();
        let drain_target_bytes = self.config.drain_target_bytes;
        let deliver_scope = key.child("deliver");
        let inbound_scope = key.child("inbound");
        let frames_scope = key.child("frames");

        let deliver_family = s.to_family_in::<RelayDeliver>(deliver_scope.clone());
        let relay = s.add(
            RelayPlugin {
                config: RelayConfig::default(),
                deliver: deliver_family,
            },
            key.child("relay"),
        )?;

        let buffers = ConnBuffers::new();
        let conn_events = s.private_message::<ConnEvent>(key.child("conn_events"));
        let bind_peer = s.private_message::<BindPeer>(key.child("bind_peer"));
        let drop_conn = s.message::<DropConn>(key.child("drop_conn"));

        let mut transport_cfg = TransportConfig::new(self.config.listen, Who::Everybody);
        transport_cfg.handshake_timeout = self.config.handshake_timeout;
        transport_cfg.close_timeout = self.config.close_timeout;
        transport_cfg.max_message_size = Some(MAX_WIRE_BYTES);
        transport_cfg.max_frame_size = Some(MAX_WIRE_BYTES);
        transport_cfg.max_first_message_size = Some(MAX_HELLO_BYTES);
        transport_cfg.outbound_high_water = MAX_WIRE_BYTES.saturating_mul(2);

        let inbound_family = s.to_family_in::<Inbound>(inbound_scope.clone());
        let transport = s.add(
            Transport {
                config: transport_cfg,
                deliver: inbound_family,
            }
            .with_buffers(buffers.clone())
            .with_events(conn_events),
            key.child("transport"),
        )?;

        let control_state = s.state::<ConnControlState>(key.child("control"));
        s.group(control_state)
            .on_with(bind_peer, on_bind_peer, (buffers.clone(), relay.attach, transport.send))
            .on_with(conn_events, on_conn_event, relay.detach)
            .declines_on(&relay.detach);

        s.actor(
            on_drop_conn,
            (drop_conn, buffers.clone(), relay.drop_matching, transport.send),
        );

        // Mount one child scope per open WebSocket connection. When Armillaria removes the
        // connection member, Stroma tears down its session, queue, queued frames, and writer.
        let send = transport.send;
        let relay_inbound = relay.inbound;
        let count_delta = relay.count_delta;
        s.for_each_in(transport.connections, move |conn, _member, sub| {
            let session_state = sub.private_state::<ConnSessionState>(());
            let inbound = sub.message_in::<Inbound>(inbound_scope.clone(), conn);
            sub.group(session_state)
                .on_with(
                    inbound,
                    on_inbound_frame,
                    (
                        SessionCfg {
                            conn,
                            buffers: buffers.clone(),
                        },
                        bind_peer,
                        relay_inbound,
                        send,
                    ),
                )
                .declines_on(&relay_inbound);

            let queue_state = sub.private_state::<ConnQueueState>(());
            let frames = sub.family_slot::<QueuedFrame>(frames_scope.child(conn.to_string()));
            let deliver = sub.message_in::<RelayDeliver>(deliver_scope.clone(), conn);
            let write_next = sub.private_message::<WriteNext>(());
            let write_batch = sub.private_message::<WriteBatch>(());
            let write_done = sub.private_message::<WriteDone>(());

            let queue_cfg = QueueCfg {
                conn,
                caps,
                drain_target_bytes,
            };
            sub.group(queue_state)
                .on_with(
                    deliver,
                    on_deliver,
                    (queue_cfg.clone(), frames, write_next, send, count_delta),
                )
                .on_with(
                    write_done,
                    on_write_done,
                    (queue_cfg, frames, write_next, send, count_delta),
                );

            let writer_cfg = WriterCfg {
                conn,
                buffers: buffers.clone(),
                drain_target_bytes,
            };
            sub.actor(
                on_dispatch_write,
                (write_next, writer_cfg.clone(), write_batch, send, write_done),
            );
            sub.actor(on_write_batch, (write_batch, writer_cfg, send));
            Ok(())
        });

        Ok(RelayServerFace {
            counters: relay.counters,
            stats: relay.stats,
            drop_conn,
            facts: transport.facts,
            connections: transport.connections,
        })
    }
}
