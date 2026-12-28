//! `chat-relay` — headless stateless relay plugin built on `funga-stroma`.
//!
//! - No UI crates, no storage, no Tokio, and no client or room code.
//! - Tracks only active peer connections `(room, peer)` in memory.
//! - Verifies `envelope.v == PROTOCOL_VERSION` and `envelope.src == conn_peer`.
//! - Reads only envelope metadata (`v`, `room`, `dst`, `src`, `class`), never `sealed_body`.
//! - Forwards frames to `dst` if connected, else drops them; holds nothing across frames or restarts.

use chat_proto::{
    DEFAULT_QB, DEFAULT_QD, DEFAULT_QR, Envelope, FrameClass, MAX_FRAME_BYTES, PROTOCOL_VERSION, PeerId, RoomId,
};
use funga_stroma::{
    Codec, Config, Emit, Event, EventRead, Face, In, Key, Message, Plugin, PluginHandle, Queue, Read, Reply, Runtime,
    Setup, SetupError, State, To,
};

/// Queue limits for `relay/Inbound@1` derived from the relay's per-class capacities and max frame size.
const RELAY_INBOUND_QUEUE: Queue = Queue {
    places: DEFAULT_QR + DEFAULT_QD + DEFAULT_QB,
    bytes: (DEFAULT_QR + DEFAULT_QD + DEFAULT_QB) * MAX_FRAME_BYTES,
};
use std::collections::BTreeSet;

// Relay configuration and state

/// Configuration for the stateless relay plugin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayConfig {
    /// When true, drop `FrameClass::Disp` frames first under pressure without affecting
    /// `FrameClass::Rel` or `FrameClass::Bulk`.
    pub drop_disp_under_pressure: bool,
}

/// Relay forwarding counters (volatile; reset to zero on relay restart).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct RelayStats {
    pub forwarded: u64,
    pub dropped_disconnected: u64,
    pub dropped_spoofed: u64,
    pub dropped_bad_version: u64,
    pub dropped_disp_pressure: u64,
}

/// Host-owned relay state (`relay/State@1`): active `(room, peer)` connections and stats only.
/// Holds no messages and no frames across restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "relay/State@1", key = ())]
pub struct RelayState {
    pub connections: BTreeSet<(RoomId, PeerId)>,
    pub stats: RelayStats,
}

// Relay messages and events

/// Register an active peer connection `(room, peer)` at the relay (`relay/Connect@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Connect@1", key = (), reply = ())]
pub struct RelayConnect {
    pub room: RoomId,
    pub peer: PeerId,
}

/// Unregister an active peer connection `(room, peer)` at the relay (`relay/Disconnect@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Disconnect@1", key = (), reply = ())]
pub struct RelayDisconnect {
    pub room: RoomId,
    pub peer: PeerId,
}

/// Outcome of routing one inbound frame through the stateless relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum RelayForwardOutcome {
    Forwarded,
    DroppedDstDisconnected,
    DroppedSpoofedSrc,
    DroppedBadVersion,
    DroppedDispPressure,
}

/// Inbound frame arriving over `conn_peer`'s relay connection (`relay/Inbound@1`).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "relay/Inbound@1", key = (), reply = RelayForwardOutcome, queue = RELAY_INBOUND_QUEUE)]
pub struct RelayInbound {
    pub conn_peer: PeerId,
    pub envelope: Envelope,
}

/// Outbound frame forwarded by the relay to a connected destination (`relay/Outbound@1`).
#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "relay/Outbound@1", key = ())]
pub struct RelayOutbound {
    pub envelope: Envelope,
}

/// Public face of `RelayPlugin` (commands require explicit grants).
#[derive(Clone, Face)]
pub struct RelayFace {
    pub connect: To<RelayConnect>,
    pub disconnect: To<RelayDisconnect>,
    pub inbound: To<RelayInbound>,
    pub outbound: EventRead<RelayOutbound>,
    pub state: Read<RelayState>,
}

// Handlers

fn on_connect(m: In<RelayConnect>, st: &mut RelayState) {
    let m = m.into_inner();
    st.connections.insert((m.room, m.peer));
}

fn on_disconnect(m: In<RelayDisconnect>, st: &mut RelayState) {
    let m = m.into_inner();
    st.connections.remove(&(m.room, m.peer));
}

fn on_inbound(
    m: In<RelayInbound>,
    st: &mut RelayState,
    cfg: Config<RelayConfig>,
    outbound: Emit<RelayOutbound>,
) -> Reply<RelayForwardOutcome> {
    let req = m.into_inner();
    let env = req.envelope;
    if env.v != PROTOCOL_VERSION {
        st.stats.dropped_bad_version = st.stats.dropped_bad_version.saturating_add(1);
        return Reply(RelayForwardOutcome::DroppedBadVersion);
    }
    if env.src != req.conn_peer {
        st.stats.dropped_spoofed = st.stats.dropped_spoofed.saturating_add(1);
        return Reply(RelayForwardOutcome::DroppedSpoofedSrc);
    }
    if cfg.drop_disp_under_pressure && env.class == FrameClass::Disp {
        st.stats.dropped_disp_pressure = st.stats.dropped_disp_pressure.saturating_add(1);
        return Reply(RelayForwardOutcome::DroppedDispPressure);
    }
    let dst_key = (env.room.clone(), env.dst.clone());
    if !st.connections.contains(&dst_key) {
        st.stats.dropped_disconnected = st.stats.dropped_disconnected.saturating_add(1);
        return Reply(RelayForwardOutcome::DroppedDstDisconnected);
    }
    st.stats.forwarded = st.stats.forwarded.saturating_add(1);
    let _ = outbound.emit(RelayOutbound { envelope: env });
    Reply(RelayForwardOutcome::Forwarded)
}

// Plugin and runtime assembly

/// Stateless relay plugin forwarding frames between connected `(room, peer)` sessions.
#[derive(Debug, Clone, Default)]
pub struct RelayPlugin {
    pub config: RelayConfig,
}

impl Plugin for RelayPlugin {
    type Face = RelayFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let state = s.state::<RelayState>(());
        let connect = s.message::<RelayConnect>(());
        let disconnect = s.message::<RelayDisconnect>(());
        let inbound = s.message::<RelayInbound>(());
        let outbound = s.event::<RelayOutbound>(());

        s.group(state)
            .on(connect, on_connect)
            .on(disconnect, on_disconnect)
            .on_with(inbound, on_inbound, (self.config, outbound));

        s.export("relay/State@1", state);
        s.export("relay/Connect@1", connect);
        s.export("relay/Disconnect@1", disconnect);
        s.export("relay/Inbound@1", inbound);
        s.export("relay/Outbound@1", outbound);

        Ok(RelayFace {
            connect,
            disconnect,
            inbound,
            outbound: outbound.read_only(),
            state: state.read_only(),
        })
    }
}

/// Handles returned by [`assemble_relay`] for clean lifecycle management.
pub struct RelayAssembly {
    pub relay_handle: PluginHandle,
    pub face: RelayFace,
}

/// Assemble the headless relay onto any `funga_stroma::Runtime` (multi-threaded or stepped deterministic).
pub fn assemble_relay(rt: &Runtime, config: RelayConfig) -> Result<RelayAssembly, SetupError> {
    let (relay_handle, face) = rt.add(RelayPlugin { config }, ())?;
    Ok(RelayAssembly { relay_handle, face })
}
