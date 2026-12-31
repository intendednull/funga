//! `chat-relay` — stateless chat frame router as a Stroma plugin.
//!
//! Overview:
//! - Knows each connection only as an opaque [`ConnId`] (`u64`), never touching sockets or threads.
//! - Owns one canonical routing table (`routes`: `(room, peer) -> ConnId`) and its reverse index
//!   (`bindings`: `ConnId -> (room, peer)`) as Stroma families updated atomically inside one group.
//! - Validates room binding, protocol version, and source peer without inspecting `sealed_body`,
//!   then hands accepted frames directly to the caller-supplied [`ToFamily<RelayDeliver>`] mailbox
//!   keyed by destination [`ConnId`] (no lossy `Event` ring and no per-frame collection clones).
//! - Publishes all counters as an ordinary watchable [`RelayCounters`] state.

use chat_proto::{Envelope, FrameClass, MAX_FRAME_BYTES, PROTOCOL_VERSION, PeerId, RoomId};
use funga_stroma::{
    Batch, CallError, Codec, Config, Face, FamilySlot, In, Key, Message, Plugin, Queue, Read, Reply, Setup, SetupError,
    State, To, ToFamily,
};

/// Opaque connection identifier assigned by the caller (e.g. Armillaria's `ConnId`).
pub type ConnId = u64;

/// Envelope framing overhead above `MAX_FRAME_BYTES` for queue byte budgets.
const ENVELOPE_OVERHEAD: usize = 512;

/// Queue limits for `relay/Inbound@2` and `relay/Deliver@1`: generous place count and explicit
/// per-message byte budget covering `MAX_FRAME_BYTES` plus envelope metadata.
pub const RELAY_FRAME_QUEUE: Queue = Queue {
    places: 1024,
    bytes: 1024 * (MAX_FRAME_BYTES + ENVELOPE_OVERHEAD),
};

const COUNTER_DELTA_QUEUE: Queue = Queue {
    places: 4096,
    bytes: 4096 * 256,
};

const CONTROL_QUEUE: Queue = Queue {
    places: 2048,
    bytes: 2048 * (4096 + 64),
};

const DROP_PAGE: usize = 512;

// Configuration and published state

/// Configuration for [`RelayPlugin`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayConfig {
    /// When true, drop `FrameClass::Disp` frames before forwarding without affecting `Rel`/`Bulk`.
    pub drop_disp_under_pressure: bool,
}

/// Watchable counters for the relay router and its per-connection queues (`relay/Counters@1`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "relay/Counters@1", key = ())]
pub struct RelayCounters {
    pub connections: u64,
    pub accepted: u64,
    pub forwarded: u64,
    pub dropped_disconnected: u64,
    pub dropped_spoofed: u64,
    pub dropped_bad_version: u64,
    pub dropped_wrong_room: u64,
    pub dropped_disp_pressure: u64,
    pub queue_dropped_disp: u64,
    pub queue_dropped_bulk: u64,
    pub queue_dropped_rel: u64,
    pub queue_refused_rel: u64,
    pub queue_refused_bulk: u64,
    pub enqueued_rel: u64,
    pub enqueued_disp: u64,
    pub enqueued_bulk: u64,
    pub queue_high_water: u64,
    pub written: u64,
}

impl RelayCounters {
    /// Record an inbound frame rejected at the destination mailbox before entering its class queues.
    pub fn record_queue_full(&mut self, class: FrameClass) {
        match class {
            FrameClass::Rel => self.queue_refused_rel = self.queue_refused_rel.saturating_add(1),
            FrameClass::Disp => self.queue_dropped_disp = self.queue_dropped_disp.saturating_add(1),
            FrameClass::Bulk => self.queue_refused_bulk = self.queue_refused_bulk.saturating_add(1),
        }
    }
}

// The router group updates both directions of each route atomically with `RelayCounters`.

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
struct RouteKey {
    room: RoomId,
    peer: PeerId,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "relay/PeerConn@1", key = RouteKey)]
struct PeerConn(ConnId);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "relay/ConnBinding@1", key = u64)]
struct ConnBinding {
    room: RoomId,
    peer: PeerId,
}

// Messages

/// Bind connection `conn` to `(room, peer)`. Returns `Some(old_conn)` if another connection was
/// previously bound to `(room, peer)` and has been displaced so the caller can close it.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Attach@1", key = (), reply = Option<ConnId>, queue = CONTROL_QUEUE)]
pub struct RelayAttach {
    pub conn: ConnId,
    pub room: RoomId,
    pub peer: PeerId,
}

/// Remove connection `conn`. A stale detach for a displaced connection leaves any replacement for
/// the same `(room, peer)` untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "relay/Detach@1", key = (), reply = (), queue = CONTROL_QUEUE)]
pub struct RelayDetach {
    pub conn: ConnId,
}

/// Outcome of routing one inbound frame through [`RelayPlugin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum RelayForwardOutcome {
    Forwarded,
    DroppedNotBound,
    DroppedWrongRoom,
    DroppedBadVersion,
    DroppedSpoofedSrc,
    DroppedDispPressure,
    DroppedDstDisconnected,
    RefusedQueueFull,
}

/// Inbound frame arriving from connection `conn` (`relay/Inbound@2`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Inbound@2", key = (), reply = RelayForwardOutcome, queue = RELAY_FRAME_QUEUE)]
pub struct RelayInbound {
    pub conn: ConnId,
    pub envelope: Envelope,
}

/// Validated frame handed by [`RelayPlugin`] to the destination connection's mailbox (`relay/Deliver@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Deliver@1", key = u64, reply = (), queue = RELAY_FRAME_QUEUE)]
pub struct RelayDeliver {
    pub envelope: Envelope,
}

/// Per-connection outbound queue counter increments folded into [`RelayCounters`] in batches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "relay/CountDelta@1", key = (), reply = (), queue = COUNTER_DELTA_QUEUE)]
pub struct RelayCountDelta {
    pub enqueued_rel: u64,
    pub enqueued_disp: u64,
    pub enqueued_bulk: u64,
    pub dropped_disp: u64,
    pub refused_rel: u64,
    pub refused_bulk: u64,
    pub written: u64,
    pub high_water: u64,
}

impl RelayCountDelta {
    pub fn record_enqueued(&mut self, class: FrameClass) {
        match class {
            FrameClass::Rel => self.enqueued_rel = self.enqueued_rel.saturating_add(1),
            FrameClass::Disp => self.enqueued_disp = self.enqueued_disp.saturating_add(1),
            FrameClass::Bulk => self.enqueued_bulk = self.enqueued_bulk.saturating_add(1),
        }
    }

    pub fn record_refused(&mut self, class: FrameClass) {
        match class {
            FrameClass::Rel => self.refused_rel = self.refused_rel.saturating_add(1),
            FrameClass::Bulk => self.refused_bulk = self.refused_bulk.saturating_add(1),
            FrameClass::Disp => self.dropped_disp = self.dropped_disp.saturating_add(1),
        }
    }

    pub fn record_dropped_disp(&mut self) {
        self.dropped_disp = self.dropped_disp.saturating_add(1);
    }

    pub const fn is_empty(&self) -> bool {
        self.enqueued_rel == 0
            && self.enqueued_disp == 0
            && self.enqueued_bulk == 0
            && self.dropped_disp == 0
            && self.refused_rel == 0
            && self.refused_bulk == 0
            && self.written == 0
            && self.high_water == 0
    }
}

/// List all bound [`ConnId`]s matching optional `room` and/or `peer` filters (for `drop_conn`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "relay/DropMatching@1", key = (), reply = Vec<ConnId>)]
pub struct RelayDropMatching {
    pub room: Option<RoomId>,
    pub peer: Option<PeerId>,
}

/// Synchronized read of [`RelayCounters`] ordered after all earlier router and delta messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "relay/Stats@1", key = (), reply = RelayCounters)]
pub struct RelayStats;

/// Public face of [`RelayPlugin`].
#[derive(Clone, Copy, Face)]
pub struct RelayFace {
    pub attach: To<RelayAttach>,
    pub detach: To<RelayDetach>,
    pub inbound: To<RelayInbound>,
    pub count_delta: To<RelayCountDelta>,
    pub drop_matching: To<RelayDropMatching>,
    pub stats: To<RelayStats>,
    pub counters: Read<RelayCounters>,
}

// Handlers

async fn on_attach(
    m: In<RelayAttach>,
    counters: &mut RelayCounters,
    routes: FamilySlot<PeerConn>,
    bindings: FamilySlot<ConnBinding>,
) -> Result<Reply<Option<ConnId>>, CallError> {
    let RelayAttach { conn, room, peer } = m.into_inner();
    // An earlier attachment can have committed even if its caller rolled
    // back. Replaying the same Hello is safe, rebinding this ID is not.
    if let Some(previous) = bindings.try_get(conn).await? {
        return if previous.room == room && previous.peer == peer {
            Ok(Reply(None))
        } else {
            Err(CallError::Failed("connection already has a different binding".into()))
        };
    }
    let route_key = RouteKey {
        room: room.clone(),
        peer: peer.clone(),
    };
    let displaced = match routes.try_get(route_key.clone()).await? {
        Some(PeerConn(old)) if old != conn => {
            bindings.remove(old)?;
            Some(old)
        }
        Some(PeerConn(_)) => return Ok(Reply(None)),
        None => {
            counters.connections = counters.connections.saturating_add(1);
            None
        }
    };
    routes.put(route_key, PeerConn(conn))?;
    bindings.put(conn, ConnBinding { room, peer })?;
    counters.accepted = counters.accepted.saturating_add(1);
    Ok(Reply(displaced))
}

async fn on_detach(
    m: In<RelayDetach>,
    counters: &mut RelayCounters,
    routes: FamilySlot<PeerConn>,
    bindings: FamilySlot<ConnBinding>,
) -> Result<(), CallError> {
    let conn = m.into_inner().conn;
    let Some(ConnBinding { room, peer }) = bindings.try_get(conn).await? else {
        return Ok(());
    };
    bindings.remove(conn)?;
    let route_key = RouteKey { room, peer };
    if matches!(routes.try_get(route_key.clone()).await?, Some(PeerConn(cur)) if cur == conn) {
        routes.remove(route_key)?;
        counters.connections = counters.connections.saturating_sub(1);
    }
    Ok(())
}

async fn on_inbound(
    m: In<RelayInbound>,
    counters: &mut RelayCounters,
    cfg: Config<RelayConfig>,
    routes: FamilySlot<PeerConn>,
    bindings: FamilySlot<ConnBinding>,
    deliver: ToFamily<RelayDeliver>,
) -> Result<Reply<RelayForwardOutcome>, CallError> {
    let RelayInbound { conn, envelope } = m.into_inner();
    let Some(binding) = bindings.try_get(conn).await? else {
        return Ok(Reply(RelayForwardOutcome::DroppedNotBound));
    };
    if envelope.room != binding.room {
        counters.dropped_wrong_room = counters.dropped_wrong_room.saturating_add(1);
        return Ok(Reply(RelayForwardOutcome::DroppedWrongRoom));
    }
    if envelope.v != PROTOCOL_VERSION {
        counters.dropped_bad_version = counters.dropped_bad_version.saturating_add(1);
        return Ok(Reply(RelayForwardOutcome::DroppedBadVersion));
    }
    if envelope.src != binding.peer {
        counters.dropped_spoofed = counters.dropped_spoofed.saturating_add(1);
        return Ok(Reply(RelayForwardOutcome::DroppedSpoofedSrc));
    }
    if cfg.drop_disp_under_pressure && envelope.class == FrameClass::Disp {
        counters.dropped_disp_pressure = counters.dropped_disp_pressure.saturating_add(1);
        return Ok(Reply(RelayForwardOutcome::DroppedDispPressure));
    }
    let dst_key = RouteKey {
        room: envelope.room.clone(),
        peer: envelope.dst.clone(),
    };
    let Some(PeerConn(dst_conn)) = routes.try_get(dst_key).await? else {
        counters.dropped_disconnected = counters.dropped_disconnected.saturating_add(1);
        return Ok(Reply(RelayForwardOutcome::DroppedDstDisconnected));
    };
    let class = envelope.class;
    match deliver.try_send(dst_conn, RelayDeliver { envelope }) {
        Ok(()) => {
            counters.forwarded = counters.forwarded.saturating_add(1);
            Ok(Reply(RelayForwardOutcome::Forwarded))
        }
        Err(CallError::Gone(_)) => {
            counters.dropped_disconnected = counters.dropped_disconnected.saturating_add(1);
            Ok(Reply(RelayForwardOutcome::DroppedDstDisconnected))
        }
        Err(CallError::Full) => {
            counters.record_queue_full(class);
            Ok(Reply(RelayForwardOutcome::RefusedQueueFull))
        }
        Err(err) => Err(err),
    }
}

fn on_count_deltas(batch: Batch<RelayCountDelta>, counters: &mut RelayCounters) {
    for delta in batch {
        counters.enqueued_rel = counters.enqueued_rel.saturating_add(delta.enqueued_rel);
        counters.enqueued_disp = counters.enqueued_disp.saturating_add(delta.enqueued_disp);
        counters.enqueued_bulk = counters.enqueued_bulk.saturating_add(delta.enqueued_bulk);
        counters.queue_dropped_disp = counters.queue_dropped_disp.saturating_add(delta.dropped_disp);
        counters.queue_refused_rel = counters.queue_refused_rel.saturating_add(delta.refused_rel);
        counters.queue_refused_bulk = counters.queue_refused_bulk.saturating_add(delta.refused_bulk);
        counters.written = counters.written.saturating_add(delta.written);
        counters.queue_high_water = counters.queue_high_water.max(delta.high_water);
    }
}

async fn on_drop_matching(
    m: In<RelayDropMatching>,
    _counters: &RelayCounters,
    bindings: FamilySlot<ConnBinding>,
) -> Result<Reply<Vec<ConnId>>, CallError> {
    let RelayDropMatching { room, peer } = m.into_inner();
    let mut matched = Vec::new();
    let mut rows = bindings.try_range_limited(.., DROP_PAGE).await?;
    while let Some((last, _)) = rows.last() {
        let after = *last;
        let done = rows.len() < DROP_PAGE;
        matched.extend(
            rows.into_iter()
                .filter(|(_, b)| {
                    room.as_ref().is_none_or(|want| want == &b.room) && peer.as_ref().is_none_or(|want| want == &b.peer)
                })
                .map(|(conn, _)| conn),
        );
        if done {
            break;
        }
        rows = bindings.try_range_after(&after, DROP_PAGE).await?;
    }
    Ok(Reply(matched))
}

fn on_stats(_: In<RelayStats>, counters: &RelayCounters) -> Reply<RelayCounters> {
    Reply(*counters)
}

// Plugin

/// Stateless relay router plugin forwarding validated frames to per-connection mailboxes.
#[derive(Clone)]
pub struct RelayPlugin {
    pub config: RelayConfig,
    pub deliver: ToFamily<RelayDeliver>,
}

impl Plugin for RelayPlugin {
    type Face = RelayFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let counters = s.state::<RelayCounters>(());
        let routes = s.family_slot::<PeerConn>(key.child("routes"));
        let bindings = s.family_slot::<ConnBinding>(key.child("bindings"));
        let attach = s.message::<RelayAttach>(());
        let detach = s.message::<RelayDetach>(());
        let inbound = s.message::<RelayInbound>(());
        let count_delta = s.message::<RelayCountDelta>(());
        let drop_matching = s.message::<RelayDropMatching>(());
        let stats = s.message::<RelayStats>(());

        s.group(counters)
            .on_with(attach, on_attach, (routes, bindings))
            .on_with(detach, on_detach, (routes, bindings))
            .on_with(inbound, on_inbound, (self.config, routes, bindings, self.deliver))
            .on(count_delta, on_count_deltas)
            .on_with(drop_matching, on_drop_matching, bindings)
            .on(stats, on_stats);

        Ok(RelayFace {
            attach,
            detach,
            inbound,
            count_delta,
            drop_matching,
            stats,
            counters: counters.read_only(),
        })
    }
}
