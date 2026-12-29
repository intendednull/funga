//! Real multi-threaded `Runtime` cluster running `chat_room.wasm` through the shared
//! [`assemble_client`] and [`assemble_relay`] functions.

use crate::client::{ClientAssembly, ClientOptions, RoomMemStore, assemble_client};
use crate::stepped::PeerSnap;
use chat_proto::{
    CmdOutcome, Envelope, EventId, NetLinkState, NetRecvFrame, NetSendOutcome, PeerId, RoomCmd, RoomConfig, ShownEntry,
};
use chat_relay::{RelayAssembly, RelayConfig, RelayConnect, RelayInbound, RelayOutbound, assemble_relay};
use funga_stroma::{
    Emit, EventRead, In, Key, Local, Plugin, PluginHandle, Post, Runtime, Setup, SetupError, To, local_with,
};
use funga_stroma_host::module::ModStatus;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

enum TransportWire {
    ToRelay { conn_peer: PeerId, envelope: Envelope },
    ToClient { envelope: Envelope },
    Shutdown,
}

// outside the runtime: test cluster transport channel forwarding envelopes between independent runtimes
#[derive(Clone)]
struct RelayOutTx(mpsc::Sender<TransportWire>);

fn on_relay_route(ev: In<RelayOutbound>, tx: Local<RelayOutTx>) {
    let envelope = ev.into_inner().envelope;
    let _ = tx.0.send(TransportWire::ToClient { envelope });
}

struct RealRelayRouterPlugin {
    outbound: EventRead<RelayOutbound>,
    inbound: To<RelayInbound>,
    // outside the runtime: test cluster transport channel forwarding envelopes between independent runtimes
    tx: mpsc::Sender<TransportWire>,
}

impl Plugin for RealRelayRouterPlugin {
    type Face = Post<RelayInbound>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Post<RelayInbound>, SetupError> {
        let tx = RelayOutTx(self.tx);
        s.actor(on_relay_route, (self.outbound, local_with(move || tx.clone())));
        s.post(&self.inbound, 256)
    }
}

struct RealClient {
    rt: Runtime,
    assembly: ClientAssembly,
}

/// Real multi-threaded cluster hosting `N` threaded client `Runtime`s + 1 threaded headless relay
/// `Runtime`, all assembled through the exact same `assemble_client` / `assemble_relay` functions.
pub struct RealCluster {
    peers: Vec<PeerId>,
    relay_rt: Runtime,
    relay: RelayAssembly,
    router_handle: PluginHandle,
    clients: BTreeMap<PeerId, RealClient>,
    // outside the runtime: test cluster transport channel forwarding envelopes between independent runtimes
    wire_tx: mpsc::Sender<TransportWire>,
    pump_thread: Option<JoinHandle<()>>,
}

impl RealCluster {
    pub fn start(
        wasm_bytes: &[u8],
        mut peers: Vec<PeerId>,
        genesis: Vec<PeerId>,
        anti_entropy_ms: u64,
    ) -> Result<Self, String> {
        peers.sort();
        peers.dedup();
        let room_id = "real-main".to_string();

        let relay_rt = Runtime::builder()
            .native_workers(2)
            .module_workers(1)
            .main_external(false)
            .build();
        let relay = assemble_relay(&relay_rt, RelayConfig::default())
            .map_err(|e| format!("failed to assemble real relay: {e}"))?;
        // outside the runtime: test cluster routing table shared with the inter-runtime transport thread
        let targets = Arc::new(Mutex::new(BTreeMap::<PeerId, Emit<NetRecvFrame>>::new()));
        // outside the runtime: test cluster transport channel forwarding envelopes between independent runtimes
        let (wire_tx, wire_rx) = mpsc::channel::<TransportWire>();

        let (router_handle, relay_in) = relay_rt
            .add(
                RealRelayRouterPlugin {
                    outbound: relay.face.outbound,
                    inbound: relay.face.inbound,
                    tx: wire_tx.clone(),
                },
                (),
            )
            .map_err(|e| format!("failed to add RealRelayRouterPlugin: {e}"))?;

        let targets_pump = targets.clone();
        // outside the runtime: test cluster transport thread forwarding envelopes between independent runtimes
        let pump_thread = std::thread::Builder::new()
            .name("chat-real-transport".into())
            .spawn(move || {
                while let Ok(msg) = wire_rx.recv() {
                    match msg {
                        TransportWire::ToRelay { conn_peer, envelope } => {
                            let _ = relay_in.send(RelayInbound { conn_peer, envelope });
                        }
                        TransportWire::ToClient { envelope } => {
                            let dst_emit = targets_pump.lock().get(&envelope.dst).copied();
                            if let Some(emit) = dst_emit {
                                let _ = emit.emit(NetRecvFrame::from_envelope(envelope));
                            }
                        }
                        TransportWire::Shutdown => break,
                    }
                }
            })
            .map_err(|e| format!("failed to spawn real transport thread: {e}"))?;

        let mut clients = BTreeMap::new();
        for peer_id in &peers {
            let rt = Runtime::builder()
                .native_workers(2)
                .module_workers(2)
                .main_external(false)
                .build();
            let tx_peer = wire_tx.clone();
            let conn_peer = peer_id.clone();
            let sink = Arc::new(move |envelope: Envelope| {
                let _ = tx_peer.send(TransportWire::ToRelay {
                    conn_peer: conn_peer.clone(),
                    envelope,
                });
                NetSendOutcome::Accepted
            });
            let cfg = RoomConfig {
                room_id: room_id.clone(),
                peer_id: peer_id.clone(),
                genesis: genesis.clone(),
                peers: peers.clone(),
                is_restart: false,
                anti_entropy_ms,
                extended_features: true,
                auto_pull: true,
                ..RoomConfig::default()
            };
            let assembly = assemble_client(
                &rt,
                wasm_bytes,
                ClientOptions {
                    config: cfg,
                    initial_link: NetLinkState {
                        connected: true,
                        epoch: 1,
                    },
                    store: RoomMemStore::new(),
                    sink,
                    rel_cap: Arc::new(|_| true),
                    bulk_cap: Arc::new(|_| true),
                    random_seed: None,
                    grant_required_caps: true,
                    engine: None,
                    staged: None,
                },
            )?;
            assembly
                .host
                .wait_status(
                    &assembly.loaded.m,
                    |s| matches!(s, ModStatus::Running),
                    Duration::from_secs(10),
                )
                .map_err(|s| format!("real client `{peer_id}` failed to reach Running: {s:?}"))?;

            targets.lock().insert(peer_id.clone(), assembly.net.recv_emit);

            relay_rt
                .block_on(relay.face.connect.ask(RelayConnect {
                    room: room_id.clone(),
                    peer: peer_id.clone(),
                }))
                .map_err(|e| format!("real relay connect block_on failed: {e}"))?
                .map_err(|e| format!("real relay connect RPC failed: {e}"))?;

            let _ = rt
                .block_on(assembly.reader.cmd.ask(RoomCmd::SyncReady))
                .map_err(|e| format!("real client `{peer_id}` SyncReady block_on failed: {e}"))?
                .map_err(|e| format!("real client `{peer_id}` SyncReady RPC failed: {e}"))?;

            clients.insert(peer_id.clone(), RealClient { rt, assembly });
        }

        Ok(Self {
            peers,
            relay_rt,
            relay,
            router_handle,
            clients,
            wire_tx,
            pump_thread: Some(pump_thread),
        })
    }

    pub fn cmd(&self, peer: &str, cmd: RoomCmd) -> Result<CmdOutcome, String> {
        let c = self.clients.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        c.rt.block_on(c.assembly.reader.cmd.ask(cmd))
            .map_err(|e| format!("real cmd block_on failed on `{peer}`: {e}"))?
            .map_err(|e| format!("real cmd RPC failed on `{peer}`: {e}"))
    }

    pub fn send(&self, peer: &str, text: &str, reply: Option<EventId>) -> Result<CmdOutcome, String> {
        self.cmd(
            peer,
            RoomCmd::Send {
                text: text.to_string(),
                reply,
            },
        )
    }

    pub fn invite(&self, peer: &str, tgt: &str) -> Result<CmdOutcome, String> {
        self.cmd(peer, RoomCmd::Invite { tgt: tgt.to_string() })
    }

    pub fn join(&self, peer: &str, inv: EventId) -> Result<CmdOutcome, String> {
        self.cmd(peer, RoomCmd::Join { inv })
    }

    pub fn leave(&self, peer: &str) -> Result<CmdOutcome, String> {
        self.cmd(peer, RoomCmd::Leave)
    }

    pub fn snap_peer(&self, peer: &str) -> Result<PeerSnap, String> {
        let c = self.clients.get(peer).ok_or_else(|| format!("unknown peer `{peer}`"))?;
        let att_view = c.assembly.reader.att.get().ok().flatten().unwrap_or_default();
        let shown: Vec<ShownEntry> =
            c.rt.family_values(c.assembly.reader.shown)
                .into_iter()
                .map(|(_, mut e)| {
                    if let Some(live_att) = att_view.statuses.get(&e.id) {
                        e.att = Some(live_att.clone());
                    }
                    e
                })
                .collect();
        let delivered_family_count = c.rt.family_len(c.assembly.reader.delivered);
        let roster = c
            .assembly
            .reader
            .roster
            .get()
            .map_err(|e| format!("real roster read failed on `{peer}`: {e}"))?
            .map(|r| r.statuses)
            .unwrap_or_default();
        let pending_invites = c
            .assembly
            .reader
            .invitations_for_me
            .get()
            .ok()
            .flatten()
            .map(|v| v.pending)
            .unwrap_or_default();
        let unread = c
            .assembly
            .reader
            .unread
            .get()
            .ok()
            .flatten()
            .map(|u| u.count)
            .unwrap_or(0);
        let pres = c.assembly.reader.presence.get().ok().flatten().unwrap_or_default();
        let debug = c
            .assembly
            .reader
            .debug
            .get()
            .map_err(|e| format!("real debug read failed on `{peer}`: {e}"))?
            .unwrap_or_default();
        Ok(PeerSnap {
            connected: true,
            shown,
            roster,
            pending_invites,
            unread,
            present: pres.present,
            typing: pres.typing,
            bad_chunks: att_view.bad_chunks,
            unsolicited: att_view.unsolicited,
            bad_reqs: att_view.bad_reqs,
            charged_bytes: c.assembly.charged_bytes(),
            storage: c.assembly.store.accounting(),
            debug,
            delivered_family_count,
            crypto: None,
        })
    }

    /// Poll until `pred` succeeds across all peers' snapshots or `timeout` elapses.
    pub fn wait_until(
        &self,
        timeout: Duration,
        mut pred: impl FnMut(&BTreeMap<PeerId, PeerSnap>) -> bool,
    ) -> Result<BTreeMap<PeerId, PeerSnap>, String> {
        let deadline = Instant::now() + timeout;
        loop {
            let mut snaps = BTreeMap::new();
            for p in &self.peers {
                snaps.insert(p.clone(), self.snap_peer(p)?);
            }
            if pred(&snaps) {
                return Ok(snaps);
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "real cluster did not satisfy predicate within {timeout:?}; last snaps={snaps:?}"
                ));
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    }

    pub fn shutdown(mut self) {
        let _ = self.wire_tx.send(TransportWire::Shutdown);
        if let Some(h) = self.pump_thread.take() {
            let _ = h.join();
        }
        for (_, c) in self.clients {
            let _ = c.assembly.host.unload(&c.assembly.loaded.m, Duration::from_secs(5));
            c.rt.remove(c.assembly.reader_handle);
            c.rt.remove(c.assembly.net_handle);
            c.rt.remove(c.assembly.store_handle);
            c.rt.remove(c.assembly.core_handle);
            c.rt.shutdown();
        }
        self.relay_rt.remove(self.router_handle);
        self.relay_rt.remove(self.relay.relay_handle);
        self.relay_rt.shutdown();
    }
}
