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
//!   (`Cleanup`) so a late `Hello` can never attach a route after the connection ended.
//! - For each open connection, `Setup::for_each_serving` mounts a child scope containing:
//!   1. `ConnSession` — decodes `WireMsg` frames, binds `(room, peer)` on the first `Hello`
//!      (lifting the first-message size cap and closing any displaced connection), and forwards
//!      subsequent frames to `RelayPlugin` with backpressure (`send_or_decline`).
//!   2. `ConnQueue` — maintains one bounded FIFO lane per frame class (`Rel`, `Disp`, `Bulk`)
//!      stored in a per-connection `FamilySlot` so frame payloads stay out of group state snapshots.
//!      When a lane is full, `Rel` and `Bulk` refuse the new frame while `Disp` drops its oldest
//!      entry. Frames leave strictly in `Rel > Disp > Bulk` order.
//!   3. The dispatcher gives the writer one frame. Only after a live drain to zero
//!      can the queue choose another frame. A failed write closes that connection.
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
    CloseKind, ConnBuffers, Connection, Frame, Inbound, Listen, Outbound, Transport, TransportConfig, TransportFacts,
    Who,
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

/// Bound retries on a busy outbound mailbox while the connection is open.
const OUTBOUND_RETRIES: usize = 50;

const BIND_QUEUE: Queue = Queue {
    places: 2048,
    bytes: 2048 * (MAX_HELLO_BYTES + 64),
};

const WRITE_QUEUE: Queue = Queue {
    places: 4,
    bytes: 4 * (MAX_WIRE_BYTES + 4096),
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
/// `StateSlot`; this empty state exists solely to serialize `BindPeer` and `Cleanup`.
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
#[message(name = "relay_server/Take@1", key = (), reply = Option<Vec<u8>>)]
struct Take;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay_server/WriteFrame@1", key = (), reply = bool, queue = WRITE_QUEUE)]
struct WriteFrame {
    bytes: Vec<u8>,
}

#[derive(Clone)]
struct SessionCfg {
    conn: ConnId,
    buffers: ConnBuffers,
}

// Helpers for Armillaria outbound control and close

async fn ask_outbound_while_open(conn: ConnId, msg: Outbound, buffers: &ConnBuffers, send: ToFamily<Outbound>) -> bool {
    for _ in 0..OUTBOUND_RETRIES {
        match send.ask(conn, msg.clone()).await {
            Ok(()) => return true,
            Err(CallError::Full) if buffers.buffered_bytes(conn).is_some() => {
                // A busy mailbox may temporarily refuse the connection's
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

// Cleanup belongs to the old connection ID, even when the peer name has
// already been reused. Only native tasks wait for mailbox space.
async fn terminate(conn: ConnId, buffers: ConnBuffers, send: ToFamily<Outbound>) {
    while buffers.buffered_bytes(conn).is_some() {
        let result = match send.start_ask(conn, Outbound::Terminate).await {
            Ok(answer) => answer.await,
            Err(err) => Err(err),
        };
        match result {
            Ok(()) | Err(CallError::Gone(_) | CallError::Stopped) => return,
            Err(CallError::Full | CallError::Failed(_) | CallError::Crashed(_)) => {
                if funga_stroma::sleep(Duration::from_millis(10)).await.is_err() {
                    return;
                }
            }
            Err(err) => {
                funga_stroma::log(&format!("relay could not terminate connection {conn}: {err}"));
                return;
            }
        }
    }
}

#[derive(Clone)]
struct CloseTask {
    tasks: funga_stroma::NativeTasks,
    timeout: Duration,
}

fn reject(
    st: &mut ConnSessionState,
    cfg: &SessionCfg,
    close: &CloseTask,
    send: ToFamily<Outbound>,
    code: u16,
    reason: &str,
) -> Result<(), CallError> {
    st.closing = true;
    let SessionCfg { conn, buffers } = cfg.clone();
    let timeout = close.timeout;
    let tasks = close.tasks.clone();
    let frame = Outbound::Close(CloseKind::from_code_reason(code, reason));
    funga_stroma::at_commit(move || {
        if let Err(err) = tasks.spawn("relay close", async move {
            // The ordinary close is queued behind data. Give it a deadline
            // even when the writer has not yet reached the close frame.
            if buffers.buffered_bytes(conn) == Some(0)
                && send.ask(conn, frame).await.is_ok()
                && funga_stroma::sleep(timeout).await.is_err()
            {
                return;
            }
            terminate(conn, buffers, send).await;
        }) {
            funga_stroma::log(&format!("relay close task stopped: {err}"));
        }
    })
}

// Connection lifecycle and admin handlers

/// A socket leaves ConnBuffers before its family row is removed. Serializing
/// attachment and cleanup prevents a late Hello from restoring a dead route.
async fn on_bind_peer(
    m: In<BindPeer>,
    _st: &mut ConnControlState,
    buffers: Config<ConnBuffers>,
    attach: To<RelayAttach>,
    send: ToFamily<Outbound>,
    tasks: Config<funga_stroma::NativeTasks>,
) -> Result<Reply<BindOutcome>, CallError> {
    let BindPeer { conn, room, peer } = m.into_inner();
    if buffers.buffered_bytes(conn).is_none() {
        return Ok(Reply(BindOutcome::Closed));
    }
    match attach.ask(RelayAttach { conn, room, peer }).await {
        Ok(displaced) => {
            if let Some(old_conn) = displaced {
                // The router already committed this displacement, even if the
                // outer handler now rolls back. Do not tie it to the new peer.
                tasks.spawn("relay displaced", terminate(old_conn, (*buffers).clone(), send))?;
            }
            Ok(Reply(BindOutcome::Bound))
        }
        Err(CallError::Full) => Ok(Reply(BindOutcome::Busy)),
        Err(_) => Ok(Reply(BindOutcome::Closed)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "relay_server/Cleanup@1", key = (), reply = ())]
enum Cleanup {
    Closed(ConnId),
    Reconcile,
}

async fn on_cleanup(
    m: In<Cleanup>,
    _st: &mut ConnControlState,
    buffers: Config<ConnBuffers>,
    all: To<RelayDropMatching>,
    detach: To<RelayDetach>,
) -> Result<(), CallError> {
    match m.into_inner() {
        Cleanup::Closed(conn) => detach.ask(RelayDetach { conn }).await?,
        Cleanup::Reconcile => {
            let bindings = all.ask(RelayDropMatching { room: None, peer: None }).await?;
            for conn in bindings {
                if buffers.buffered_bytes(conn).is_none() {
                    detach.ask(RelayDetach { conn }).await?;
                }
            }
        }
    }
    Ok(())
}

// Lifecycle notifications are optional. Follow actual membership so that
// even a saturated notification queue cannot leave a dead route behind.
async fn watch_connections(mut changes: funga_stroma::RangeWatch<Connection>, cleanup: To<Cleanup>) {
    loop {
        let batch = changes.next().await;
        if batch.missed() {
            if !confirm_cleanup(cleanup, Cleanup::Reconcile).await {
                return;
            }
            continue;
        }
        for change in batch.iter() {
            if change.kind == funga_stroma::FamilyChangeKind::Removed
                && !confirm_cleanup(cleanup, Cleanup::Closed(change.key)).await
            {
                return;
            }
        }
    }
}

async fn confirm_cleanup(to: To<Cleanup>, msg: Cleanup) -> bool {
    loop {
        let result = match to.start_ask(msg).await {
            Ok(answer) => answer.await,
            Err(e) => Err(e),
        };
        match result {
            Ok(()) => return true,
            Err(CallError::Full | CallError::Crashed(_) | CallError::Failed(_)) => {
                // Detaching by ID is idempotent, including when the inner
                // detach committed before the enclosing handler rolled back.
                if funga_stroma::sleep(Duration::from_millis(1)).await.is_err() {
                    return false;
                }
            }
            Err(err) => {
                funga_stroma::log(&format!("relay cleanup stopped: {err}"));
                return false;
            }
        }
    }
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
        if ask_outbound_while_open(conn, Outbound::Terminate, &buffers, send).await {
            dropped = dropped.saturating_add(1);
        }
    }
    Ok(Reply(dropped))
}

// Per-connection inbound session handler

async fn on_inbound_frame(
    m: In<Inbound>,
    st: &mut ConnSessionState,
    cfg: Config<SessionCfg>,
    close: Config<CloseTask>,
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
            reject(st, &cfg, &close, send, 1003, "binary frames only")?;
            return Ok(());
        }
    };
    let msg = match WireMsg::from_bytes(&bytes) {
        Ok(msg) => msg,
        Err(_) => {
            reject(st, &cfg, &close, send, 1002, "invalid wire message")?;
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
                    reject(st, &cfg, &close, send, 1013, "server busy")?;
                }
                Ok(BindOutcome::Closed) | Err(_) => {
                    reject(st, &cfg, &close, send, 1011, "cannot bind peer")?;
                }
            }
            Ok(())
        }
        WireMsg::Frame(envelope) => {
            if !st.hello_received {
                reject(st, &cfg, &close, send, 1002, "expected Hello")?;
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

async fn on_take(
    _: In<Take>,
    st: &mut ConnQueueState,
    frames: FamilySlot<QueuedFrame>,
) -> Result<Reply<Option<Vec<u8>>>, CallError> {
    // The ordered key sorts by lane then sequence. Select just one so
    // later arrivals can still outrank everything waiting.
    let Some((key, queued)) = frames.try_range_limited(.., 1).await?.pop() else {
        return Ok(Reply(None));
    };
    st.advance_lane_past(key.class, key.seq);
    frames.remove(key)?;
    Ok(Reply(Some(queued.bytes)))
}

fn on_deliver(
    batch: Batch<RelayDeliver>,
    st: &mut ConnQueueState,
    caps: Config<QueueCaps>,
    frames: FamilySlot<QueuedFrame>,
    count_delta: To<RelayCountDelta>,
) -> Result<(), CallError> {
    let mut delta = RelayCountDelta::default();
    for RelayDeliver { envelope } in batch {
        let class = envelope.class;
        let cap = caps.cap(class);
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

    if !delta.is_empty() {
        // may be lost: observability counters only; routing and delivery do not depend on them
        let _ = count_delta.try_send(delta);
    }
    Ok(())
}

/// The connection owns the task, so teardown cancels an outstanding
/// drain without abandoning a one-way notification. Subscribe before
/// the first Take. A wake means to check the queue again.
async fn dispatch(
    mut changes: funga_stroma::RangeWatch<QueuedFrame>,
    take: To<Take>,
    writer: To<WriteFrame>,
    cfg: SessionCfg,
    send: ToFamily<Outbound>,
    count: To<RelayCountDelta>,
) {
    loop {
        let bytes = match take.ask(Take).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                changes.next().await;
                continue;
            }
            Err(_) => break,
        };
        if !matches!(writer.ask(WriteFrame { bytes }).await, Ok(true)) {
            break;
        }
        // may be lost: observability only, delivery has already completed
        let _ = count.try_send(RelayCountDelta {
            written: 1,
            ..RelayCountDelta::default()
        });
    }
    terminate(cfg.conn, cfg.buffers, send).await;
}

async fn on_write_frame(m: In<WriteFrame>, cfg: Config<SessionCfg>, send: ToFamily<Outbound>) -> Reply<bool> {
    let frame = Outbound::Frame(Frame::Binary(m.into_inner().bytes));
    let accepted = ask_outbound_while_open(cfg.conn, frame, &cfg.buffers, send).await;
    Reply(accepted && cfg.buffers.drained_to(cfg.conn, 0).await)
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
        let cleanup = s.private_message::<Cleanup>(());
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
            .with_buffers(buffers.clone()),
            key.child("transport"),
        )?;

        let control_state = s.state::<ConnControlState>(key.child("control"));
        let tasks = s.native_tasks();
        s.group(control_state)
            .on_with(
                bind_peer,
                on_bind_peer,
                (buffers.clone(), relay.attach, transport.send, tasks),
            )
            .on_with(
                cleanup,
                on_cleanup,
                (buffers.clone(), relay.drop_matching, relay.detach),
            );
        let changes = transport
            .connections
            .watch_range(..)
            .map_err(|e| SetupError::new("relay cleanup", e.to_string(), "watch a live transport"))?;
        s.native_tasks()
            .spawn("relay cleanup", watch_connections(changes, cleanup))
            .map_err(|e| SetupError::new("relay cleanup", e.to_string(), "enable native workers"))?;

        s.actor(
            on_drop_conn,
            (drop_conn, buffers.clone(), relay.drop_matching, transport.send),
        );

        // Mount one child scope per open WebSocket connection. When Armillaria removes the
        // connection member, Stroma tears down its session, queue, queued frames, and writer.
        let send = transport.send;
        let relay_inbound = relay.inbound;
        let count_delta = relay.count_delta;
        let timeout = self.config.close_timeout;
        s.for_each_serving(
            transport.connections,
            &[&inbound_family, &deliver_family],
            move |conn, _member, sub| {
                let session_state = sub.private_state::<ConnSessionState>(());
                let inbound = sub.message_in::<Inbound>(inbound_scope.clone(), conn);
                let close = CloseTask {
                    tasks: sub.native_tasks(),
                    timeout,
                };
                sub.group(session_state)
                    .on_with(
                        inbound,
                        on_inbound_frame,
                        (
                            SessionCfg {
                                conn,
                                buffers: buffers.clone(),
                            },
                            close,
                            bind_peer,
                            relay_inbound,
                            send,
                        ),
                    )
                    .declines_on(&relay_inbound);

                let queue_state = sub.private_state::<ConnQueueState>(());
                let frames = sub.family_slot::<QueuedFrame>(frames_scope.child(conn.to_string()));
                let deliver = sub.message_in::<RelayDeliver>(deliver_scope.clone(), conn);
                let take = sub.private_message::<Take>(());
                let write_frame = sub.private_message::<WriteFrame>(());
                sub.group(queue_state)
                    .on_with(deliver, on_deliver, (caps, frames, count_delta))
                    .on_with(take, on_take, frames);
                let cfg = SessionCfg {
                    conn,
                    buffers: buffers.clone(),
                };
                sub.actor(on_write_frame, (write_frame, cfg.clone(), send));
                let changes = frames
                    .watch_range(..)
                    .map_err(|err| SetupError::new("relay writer", err.to_string(), "watch a live frame queue"))?;
                sub.native_tasks()
                    .spawn(
                        "relay writer",
                        dispatch(changes, take, write_frame, cfg, send, count_delta),
                    )
                    .map_err(|err| SetupError::new("relay writer", err.to_string(), "enable native workers"))?;
                Ok(())
            },
        );

        Ok(RelayServerFace {
            counters: relay.counters,
            stats: relay.stats,
            drop_conn,
            facts: transport.facts,
            connections: transport.connections,
        })
    }
}
