//! Deterministic frame-holding test network hub implemented as an ordinary `funga_stroma::Plugin`.
//!
//! Multiple stepped runtimes in one process mount `hub.plugin_for("<endpoint>")`. Outbound
//! `NetSend` frames are held in `TestNetworkHub` so tests can inspect, reorder, duplicate, drop,
//! disconnect or reconnect endpoints, and release frames one by one with no sockets or threads.
use funga_stroma::{Emit, In, Key, Local, Message, Out, Plugin, Setup, SetupError, To, local_with};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
pub use test_peer::net::{FrameClass, LinkState, NetFace, NetRecv, NetSend};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "net/SetLink@1", key = (), reply = ())]
struct SetLink(LinkState);

fn on_set_link(msg: In<SetLink>) -> Out<LinkState> {
    msg.into_inner().0
}

/// One network frame held in flight by `TestNetworkHub`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldFrame {
    pub id: u64,
    pub from: String,
    pub to: String,
    pub class: FrameClass,
    pub payload: Vec<u8>,
}

#[derive(Default)]
struct HubInner {
    next_id: u64,
    endpoints: HashMap<String, Emit<NetRecv>>,
    links: HashMap<String, (To<SetLink>, u64)>,
    disconnected: HashSet<String>,
    in_flight: VecDeque<HeldFrame>,
    delivered: Vec<HeldFrame>,
    dropped: Vec<HeldFrame>,
}

/// Per-test frame-holding network switch shared across stepped runtimes.
#[derive(Clone, Default)]
pub struct TestNetworkHub {
    inner: Arc<Mutex<HubInner>>,
}

impl TestNetworkHub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a plugin representing `endpoint` on one stepped runtime.
    pub fn plugin_for(&self, endpoint: impl Into<String>) -> TestNetworkPlugin {
        TestNetworkPlugin {
            endpoint: endpoint.into(),
            hub: self.clone(),
        }
    }

    /// Snapshots all currently held in-flight frames in queue order.
    pub fn in_flight(&self) -> Vec<HeldFrame> {
        self.inner.lock().in_flight.iter().cloned().collect()
    }

    pub fn in_flight_len(&self) -> usize {
        self.inner.lock().in_flight.len()
    }

    pub fn count_by_class(&self, class: FrameClass) -> usize {
        self.inner.lock().in_flight.iter().filter(|f| f.class == class).count()
    }

    pub fn inject(&self, from: impl Into<String>, to: impl Into<String>, payload: Vec<u8>) -> HeldFrame {
        self.inject_classed(from, to, FrameClass::Durable, payload)
    }

    pub fn inject_classed(
        &self,
        from: impl Into<String>,
        to: impl Into<String>,
        class: FrameClass,
        payload: Vec<u8>,
    ) -> HeldFrame {
        let mut g = self.inner.lock();
        g.next_id += 1;
        let frame = HeldFrame {
            id: g.next_id,
            from: from.into(),
            to: to.into(),
            class,
            payload,
        };
        g.in_flight.push_back(frame.clone());
        frame
    }

    pub fn swap_in_flight(&self, a: usize, b: usize) -> bool {
        let mut g = self.inner.lock();
        if a < g.in_flight.len() && b < g.in_flight.len() {
            g.in_flight.swap(a, b);
            true
        } else {
            false
        }
    }

    pub fn reverse_in_flight(&self) {
        let mut g = self.inner.lock();
        let mut v: Vec<HeldFrame> = g.in_flight.drain(..).collect();
        v.reverse();
        g.in_flight.extend(v);
    }

    pub fn duplicate_id(&self, id: u64) -> Option<HeldFrame> {
        let mut g = self.inner.lock();
        let orig = g.in_flight.iter().find(|f| f.id == id)?.clone();
        g.next_id += 1;
        let dup = HeldFrame {
            id: g.next_id,
            from: orig.from,
            to: orig.to,
            class: orig.class,
            payload: orig.payload,
        };
        g.in_flight.push_back(dup.clone());
        Some(dup)
    }

    pub fn drop_id(&self, id: u64) -> Option<HeldFrame> {
        let mut g = self.inner.lock();
        let pos = g.in_flight.iter().position(|f| f.id == id)?;
        let f = g.in_flight.remove(pos)?;
        g.dropped.push(f.clone());
        Some(f)
    }

    pub fn drop_index(&self, idx: usize) -> Option<HeldFrame> {
        let mut g = self.inner.lock();
        let f = g.in_flight.remove(idx)?;
        g.dropped.push(f.clone());
        Some(f)
    }

    pub fn drop_disposable(&self) -> Vec<HeldFrame> {
        let mut g = self.inner.lock();
        let mut kept = VecDeque::with_capacity(g.in_flight.len());
        let mut dropped_now = Vec::new();
        while let Some(f) = g.in_flight.pop_front() {
            if f.class.is_disposable() {
                g.dropped.push(f.clone());
                dropped_now.push(f);
            } else {
                kept.push_back(f);
            }
        }
        g.in_flight = kept;
        dropped_now
    }

    pub fn clear_in_flight(&self) -> Vec<HeldFrame> {
        let mut g = self.inner.lock();
        let mut cleared = Vec::with_capacity(g.in_flight.len());
        while let Some(f) = g.in_flight.pop_front() {
            g.dropped.push(f.clone());
            cleared.push(f);
        }
        cleared
    }

    pub fn disconnect(&self, endpoint: &str) {
        let target = {
            let mut g = self.inner.lock();
            g.disconnected.insert(endpoint.to_string());
            g.links.get_mut(endpoint).map(|(tx, epoch)| {
                *epoch = epoch.saturating_add(1);
                (*tx, *epoch)
            })
        };
        if let Some((tx, epoch)) = target {
            let _ = tx.try_send(SetLink(LinkState {
                connected: false,
                epoch,
            }));
        }
    }

    pub fn reconnect(&self, endpoint: &str) {
        let target = {
            let mut g = self.inner.lock();
            g.disconnected.remove(endpoint);
            g.links.get_mut(endpoint).map(|(tx, epoch)| {
                *epoch = epoch.saturating_add(1);
                (*tx, *epoch)
            })
        };
        if let Some((tx, epoch)) = target {
            let _ = tx.try_send(SetLink(LinkState { connected: true, epoch }));
        }
    }

    pub fn deliver_index(&self, idx: usize) -> Result<HeldFrame, String> {
        let (frame, target, is_disc) = {
            let mut g = self.inner.lock();
            let Some(frame) = g.in_flight.remove(idx) else {
                return Err(format!("no held frame at index {idx}"));
            };
            let is_disc = g.disconnected.contains(&frame.to);
            let target = g.endpoints.get(&frame.to).copied();
            (frame, target, is_disc)
        };
        if is_disc {
            self.inner.lock().dropped.push(frame.clone());
            return Err(format!("network endpoint `{}` is disconnected", frame.to));
        }
        let Some(emit) = target else {
            self.inner.lock().dropped.push(frame.clone());
            return Err(format!("unknown network endpoint `{}`", frame.to));
        };
        emit.emit(NetRecv {
            from: frame.from.clone(),
            class: frame.class,
            payload: frame.payload.clone(),
        })
        .map_err(|e| format!("emit to `{}` failed: {e}", frame.to))?;
        self.inner.lock().delivered.push(frame.clone());
        Ok(frame)
    }

    pub fn deliver_id(&self, id: u64) -> Result<HeldFrame, String> {
        let pos = {
            let g = self.inner.lock();
            g.in_flight.iter().position(|f| f.id == id)
        };
        let Some(idx) = pos else {
            return Err(format!("no held frame with id {id}"));
        };
        self.deliver_index(idx)
    }

    pub fn deliver_next(&self) -> Option<Result<HeldFrame, String>> {
        if self.in_flight_len() == 0 {
            return None;
        }
        Some(self.deliver_index(0))
    }

    pub fn deliver_all(&self) -> Result<Vec<HeldFrame>, String> {
        let mut out = Vec::new();
        while let Some(res) = self.deliver_next() {
            out.push(res?);
        }
        Ok(out)
    }

    pub fn delivered(&self) -> Vec<HeldFrame> {
        self.inner.lock().delivered.clone()
    }

    pub fn dropped(&self) -> Vec<HeldFrame> {
        self.inner.lock().dropped.clone()
    }
}

#[derive(Clone)]
struct EndpointCtx {
    endpoint: String,
    hub: TestNetworkHub,
}

fn on_net_send(msg: In<NetSend>, ctx: Local<EndpointCtx>) {
    let m = msg.into_inner();
    let mut g = ctx.hub.inner.lock();
    g.next_id += 1;
    let id = g.next_id;
    g.in_flight.push_back(HeldFrame {
        id,
        from: ctx.endpoint.clone(),
        to: m.to,
        class: m.class,
        payload: m.payload,
    });
}

/// Plugin exposing `net/Send@1`, `net/Recv@1`, and `net/Link@1` for one endpoint backed by a shared
/// `TestNetworkHub`.
pub struct TestNetworkPlugin {
    pub endpoint: String,
    pub hub: TestNetworkHub,
}

impl Plugin for TestNetworkPlugin {
    type Face = NetFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<NetFace, SetupError> {
        let send = s.message::<NetSend>(());
        let recv = s.event::<NetRecv>(());
        let set_link = s.private_message::<SetLink>(());
        let connected = !self.hub.inner.lock().disconnected.contains(&self.endpoint);
        let link = s.state_with::<LinkState>((), LinkState { connected, epoch: 1 });
        s.actor_to(on_set_link, (set_link,), link);
        {
            let mut g = self.hub.inner.lock();
            g.endpoints.insert(self.endpoint.clone(), recv);
            g.links.insert(self.endpoint.clone(), (set_link, 1));
        }
        let ctx = EndpointCtx {
            endpoint: self.endpoint,
            hub: self.hub,
        };
        s.actor(on_net_send, (send, local_with(move || ctx.clone())));
        s.export("net/Send@1", send);
        s.export("net/Recv@1", recv);
        s.export("net/Link@1", link.read_only());
        Ok(NetFace {
            send,
            recv: recv.read_only(),
        })
    }
}
