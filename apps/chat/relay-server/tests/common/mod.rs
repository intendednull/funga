use async_tungstenite::{WebSocketStream, tungstenite::Message};
use chat_proto::{Envelope, FrameClass, PROTOCOL_VERSION};
use chat_relay_server::{QueueCaps, RelayCounters, RelayServer, RelayServerConfig, RelayServerFace, RelayStats};
use chat_wire::WireMsg;
use funga_armillaria::{Listen, MemoryNet, MemoryStream};
use funga_stroma::{Codec, Runtime};
use futures_util::StreamExt;

pub type MemWs = WebSocketStream<MemoryStream>;

pub fn stepped_rt(seed: u64) -> Runtime {
    Runtime::builder().stepped(seed).build()
}

pub fn mount_server(rt: &Runtime, caps: QueueCaps) -> (MemoryNet, RelayServerFace) {
    let net = MemoryNet::new();
    let mut cfg = RelayServerConfig::new(Listen::Memory(net.clone()));
    cfg.caps = caps;
    let (_h, face) = rt
        .add(RelayServer { config: cfg }, "relay-server")
        .expect("mount server");
    (net, face)
}

pub fn run<T: Send + 'static>(rt: &Runtime, fut: impl Future<Output = T> + Send + 'static) -> T {
    rt.block_on(fut).expect("stepped future failed to complete")
}

pub fn connect_ws(rt: &Runtime, net: &MemoryNet) -> MemWs {
    let stream = net.connect();
    let (ws, _) = run(rt, async move {
        async_tungstenite::client_async("ws://memory/", stream).await
    })
    .expect("ws handshake");
    ws
}

pub fn connect_peer(rt: &Runtime, net: &MemoryNet, room: &str, peer: &str) -> MemWs {
    let mut ws = connect_ws(rt, net);
    let bytes = WireMsg::Hello {
        room: room.into(),
        peer: peer.into(),
    }
    .to_bytes();
    ws = run(rt, async move {
        ws.send(Message::binary(bytes)).await.expect("send hello");
        ws
    });
    ws
}

pub fn send_wire(rt: &Runtime, mut ws: MemWs, msg: WireMsg) -> MemWs {
    let bytes = msg.to_bytes();
    run(rt, async move {
        ws.send(Message::binary(bytes)).await.expect("send wire msg");
        ws
    })
}

pub fn recv_wire(rt: &Runtime, mut ws: MemWs) -> (MemWs, Option<WireMsg>) {
    run(rt, async move {
        loop {
            match ws.next().await {
                Some(Ok(Message::Binary(b))) => {
                    let msg = WireMsg::from_bytes(&b).expect("decode WireMsg");
                    return (ws, Some(msg));
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                _ => return (ws, None),
            }
        }
    })
}

pub fn stats(rt: &Runtime, face: &RelayServerFace) -> RelayCounters {
    let ask = face.stats;
    run(rt, async move { ask.ask(RelayStats).await }).expect("stats ask")
}

pub fn settle(rt: &Runtime, steps: usize) {
    let _ = rt.run_until_idle(steps as u64);
}

pub fn make_rel(room: &str, src: &str, dst: &str, seq: u64) -> Envelope {
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class: FrameClass::Rel,
        sealed_body: seq.to_be_bytes().to_vec(),
    }
}

pub fn make_disp(room: &str, src: &str, dst: &str, seq: u64) -> Envelope {
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class: FrameClass::Disp,
        sealed_body: seq.to_be_bytes().to_vec(),
    }
}

pub fn make_bulk(room: &str, src: &str, dst: &str, seq: u64, size: usize) -> Envelope {
    let mut body = vec![0xCCu8; size.max(8)];
    body[..8].copy_from_slice(&seq.to_be_bytes());
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class: FrameClass::Bulk,
        sealed_body: body,
    }
}

pub fn seq_of(env: &Envelope) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&env.sealed_body[..8]);
    u64::from_be_bytes(b)
}
