//! Deterministic stepped-runtime tests for `chat-relay-server` over Armillaria's `MemoryNet`.
//!
//! Each test verifies a distinct relay guarantee (priority, queue eviction/refusal, slow-reader
//! isolation, room/source/version checks, reconnect displacement, immediate-close race freedom,
//! slot reclamation, counter watching, pre-Hello size limits, and fault injection).

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use async_tungstenite::WebSocketStream;
use async_tungstenite::tungstenite::Message;
use chat_proto::{Envelope, EventId, FrameBody, FrameClass, PROTOCOL_VERSION, PresenceState, TypingInfo};
use chat_relay_server::{
    DropConn, QueueCaps, RelayCounters, RelayServer, RelayServerConfig, RelayServerFace, RelayStats,
};
use chat_wire::WireMsg;
use funga_armillaria::{Listen, MemoryNet, MemoryStream, PIPE_CAPACITY};
use funga_stroma::{Codec, Key, Plugin, Read, Runtime, Setup, SetupError, State, Watch};
use futures_util::StreamExt;
use std::time::Duration;

type MemWs = WebSocketStream<MemoryStream>;

fn stepped_rt(seed: u64) -> Runtime {
    Runtime::builder().stepped(seed).build()
}

fn mount_server(rt: &Runtime, caps: QueueCaps) -> (MemoryNet, RelayServerFace) {
    let net = MemoryNet::new();
    let mut cfg = RelayServerConfig::new(Listen::Memory(net.clone()));
    cfg.caps = caps;
    let (_h, face) = rt
        .add(RelayServer { config: cfg }, "relay-server")
        .expect("mount server");
    (net, face)
}

fn run<T: Send + 'static>(rt: &Runtime, fut: impl Future<Output = T> + Send + 'static) -> T {
    rt.block_on(fut).expect("stepped future failed to complete")
}

fn connect_ws(rt: &Runtime, net: &MemoryNet) -> MemWs {
    let stream = net.connect();
    let (ws, _) = run(rt, async move {
        async_tungstenite::client_async("ws://memory/", stream).await
    })
    .expect("ws handshake");
    ws
}

fn connect_peer(rt: &Runtime, net: &MemoryNet, room: &str, peer: &str) -> MemWs {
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

fn send_wire(rt: &Runtime, mut ws: MemWs, msg: WireMsg) -> MemWs {
    let bytes = msg.to_bytes();
    run(rt, async move {
        ws.send(Message::binary(bytes)).await.expect("send wire msg");
        ws
    })
}

fn recv_wire(rt: &Runtime, mut ws: MemWs) -> (MemWs, Option<WireMsg>) {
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

fn stats(rt: &Runtime, face: &RelayServerFace) -> RelayCounters {
    let ask = face.stats;
    run(rt, async move { ask.ask(RelayStats).await }).expect("stats ask")
}

fn settle(rt: &Runtime, steps: usize) {
    let _ = rt.run_until_idle(steps as u64);
}

fn make_rel(room: &str, src: &str, dst: &str, seq: u64) -> Envelope {
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class: FrameClass::Rel,
        sealed_body: seq.to_be_bytes().to_vec(),
    }
}

fn make_disp(room: &str, src: &str, dst: &str, seq: u64) -> Envelope {
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class: FrameClass::Disp,
        sealed_body: seq.to_be_bytes().to_vec(),
    }
}

fn make_bulk(room: &str, src: &str, dst: &str, seq: u64, size: usize) -> Envelope {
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

fn seq_of(env: &Envelope) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&env.sealed_body[..8]);
    u64::from_be_bytes(b)
}

#[test]
fn strict_priority_rel_before_disp_before_bulk() {
    for seed in 1..=4 {
        let rt = stepped_rt(seed);
        let (net, face) = mount_server(&rt, QueueCaps { qr: 8, qd: 8, qb: 8 });
        let mut ws_a = connect_peer(&rt, &net, "r1", "A");
        let ws_b = connect_peer(&rt, &net, "r1", "B");
        settle(&rt, 200);
        assert_eq!(stats(&rt, &face).connections, 2);

        // Stall B's writer mid-frame by filling its in-memory pipe without reading from B.
        let blocker = make_bulk("r1", "A", "B", 0, PIPE_CAPACITY + 8192);
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(blocker));
        settle(&rt, 200);

        // Queue Bulk, then Disp, then Rel while B's pipe is blocked.
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_bulk("r1", "A", "B", 10, 32)));
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_bulk("r1", "A", "B", 11, 32)));
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_disp("r1", "A", "B", 20)));
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_disp("r1", "A", "B", 21)));
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", 30)));
        ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", 31)));
        settle(&rt, 400);

        // Drain B and verify the blocker finishes first, then strictly Rel -> Disp -> Bulk (FIFO within class).
        let mut ws_b = ws_b;
        let mut got = Vec::new();
        for _ in 0..7 {
            let (next_b, msg) = recv_wire(&rt, ws_b);
            ws_b = next_b;
            let Some(WireMsg::Frame(env)) = msg else {
                panic!("expected frame on seed {seed}");
            };
            got.push((env.class, seq_of(&env)));
        }
        assert_eq!(
            got,
            vec![
                (FrameClass::Bulk, 0),
                (FrameClass::Rel, 30),
                (FrameClass::Rel, 31),
                (FrameClass::Disp, 20),
                (FrameClass::Disp, 21),
                (FrameClass::Bulk, 10),
                (FrameClass::Bulk, 11),
            ],
            "seed {seed}"
        );
        assert!(rt.state_faults().is_empty(), "state faults: {:?}", rt.state_faults());
        drop(ws_a);
        drop(ws_b);
    }
}

#[test]
fn disp_drops_oldest_when_full() {
    for seed in 1..=4 {
        let rt = stepped_rt(seed);
        let (net, face) = mount_server(&rt, QueueCaps { qr: 4, qd: 2, qb: 4 });
        let mut ws_a = connect_peer(&rt, &net, "r1", "A");
        let ws_b = connect_peer(&rt, &net, "r1", "B");
        settle(&rt, 200);

        // Stall B's writer with an oversized frame.
        ws_a = send_wire(
            &rt,
            ws_a,
            WireMsg::Frame(make_bulk("r1", "A", "B", 0, PIPE_CAPACITY + 8192)),
        );
        settle(&rt, 200);

        // Push 5 Disp frames into a qd=2 queue: 1, 2, 3 must be dropped; 4 and 5 must survive.
        for seq in 1..=5 {
            ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_disp("r1", "A", "B", seq)));
        }
        settle(&rt, 400);

        let st = stats(&rt, &face);
        assert_eq!(st.queue_dropped_disp, 3, "seed {seed}: {st:?}");
        assert_eq!(st.queue_dropped_rel, 0);
        assert_eq!(st.queue_dropped_bulk, 0);

        let mut ws_b = ws_b;
        let mut got = Vec::new();
        for _ in 0..3 {
            let (next_b, msg) = recv_wire(&rt, ws_b);
            ws_b = next_b;
            let Some(WireMsg::Frame(env)) = msg else {
                panic!("expected frame");
            };
            got.push((env.class, seq_of(&env)));
        }
        assert_eq!(
            got,
            vec![(FrameClass::Bulk, 0), (FrameClass::Disp, 4), (FrameClass::Disp, 5)],
            "seed {seed}"
        );
        assert!(rt.state_faults().is_empty());
        drop(ws_a);
        drop(ws_b);
    }
}

#[test]
fn rel_and_bulk_refuse_without_dropping() {
    for seed in 1..=4 {
        let rt = stepped_rt(seed);
        let (net, face) = mount_server(&rt, QueueCaps { qr: 2, qd: 2, qb: 2 });
        let mut ws_a = connect_peer(&rt, &net, "r1", "A");
        let ws_b = connect_peer(&rt, &net, "r1", "B");
        settle(&rt, 200);

        // Stall B's writer.
        ws_a = send_wire(
            &rt,
            ws_a,
            WireMsg::Frame(make_bulk("r1", "A", "B", 0, PIPE_CAPACITY + 8192)),
        );
        settle(&rt, 200);

        // Send 5 Rel (keep 1, 2; refuse 3, 4, 5) and 4 Bulk (keep 10, 11; refuse 12, 13).
        for seq in 1..=5 {
            ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", seq)));
        }
        for seq in 10..=13 {
            ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_bulk("r1", "A", "B", seq, 32)));
        }
        settle(&rt, 400);

        let st = stats(&rt, &face);
        assert_eq!(st.queue_dropped_rel, 0, "seed {seed}");
        assert_eq!(st.queue_dropped_bulk, 0, "seed {seed}");
        assert_eq!(st.queue_refused_rel, 3, "seed {seed}: {st:?}");
        assert_eq!(st.queue_refused_bulk, 2, "seed {seed}: {st:?}");

        let mut ws_b = ws_b;
        let mut got = Vec::new();
        for _ in 0..5 {
            let (next_b, msg) = recv_wire(&rt, ws_b);
            ws_b = next_b;
            let Some(WireMsg::Frame(env)) = msg else {
                panic!("expected frame");
            };
            got.push((env.class, seq_of(&env)));
        }
        assert_eq!(
            got,
            vec![
                (FrameClass::Bulk, 0),
                (FrameClass::Rel, 1),
                (FrameClass::Rel, 2),
                (FrameClass::Bulk, 10),
                (FrameClass::Bulk, 11),
            ],
            "seed {seed}"
        );
        assert!(rt.state_faults().is_empty());
        drop(ws_a);
        drop(ws_b);
    }
}

#[test]
fn slow_reader_does_not_hold_up_fast_peers() {
    let rt = stepped_rt(7);
    let (net, face) = mount_server(&rt, QueueCaps { qr: 4, qd: 4, qb: 4 });
    let mut flooder = connect_peer(&rt, &net, "r1", "Flood");
    let _slow = connect_peer(&rt, &net, "r1", "Slow");
    let mut fast_a = connect_peer(&rt, &net, "r1", "FastA");
    let mut fast_b = connect_peer(&rt, &net, "r1", "FastB");
    settle(&rt, 200);

    // Block Slow completely and flood it beyond its caps.
    flooder = send_wire(
        &rt,
        flooder,
        WireMsg::Frame(make_bulk("r1", "Flood", "Slow", 0, PIPE_CAPACITY + 8192)),
    );
    for i in 1..=20 {
        flooder = send_wire(&rt, flooder, WireMsg::Frame(make_rel("r1", "Flood", "Slow", i)));
        flooder = send_wire(&rt, flooder, WireMsg::Frame(make_disp("r1", "Flood", "Slow", i)));
    }
    settle(&rt, 300);

    // FastA and FastB exchange 30 frames without being delayed by Slow.
    for i in 1..=30 {
        fast_a = send_wire(&rt, fast_a, WireMsg::Frame(make_rel("r1", "FastA", "FastB", i)));
        let (next_b, got) = recv_wire(&rt, fast_b);
        fast_b = next_b;
        let Some(WireMsg::Frame(env)) = got else {
            panic!("FastB did not receive frame {i}");
        };
        assert_eq!(seq_of(&env), i);
    }
    let st = stats(&rt, &face);
    assert!(st.queue_refused_rel > 0);
    assert!(st.queue_dropped_disp > 0);
    assert_eq!(st.queue_dropped_rel, 0);
    assert_eq!(st.queue_dropped_bulk, 0);
    assert!(rt.state_faults().is_empty());
}

#[test]
fn room_isolation_spoofed_src_and_bad_version() {
    let rt = stepped_rt(3);
    let (net, face) = mount_server(&rt, QueueCaps::default());
    let mut ws_a = connect_peer(&rt, &net, "r1", "A");
    let mut ws_b = connect_peer(&rt, &net, "r1", "B");
    let _ws_c = connect_peer(&rt, &net, "r2", "C");
    settle(&rt, 200);

    // Wrong room.
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r2", "A", "C", 1)));
    // Spoofed src.
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "B", "B", 2)));
    // Bad protocol version.
    let mut bad_v = make_rel("r1", "A", "B", 3);
    bad_v.v = PROTOCOL_VERSION + 1;
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(bad_v));
    // Valid frame after invalid ones proves connection stays healthy.
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", 4)));

    let (next_b, got) = recv_wire(&rt, ws_b);
    ws_b = next_b;
    let Some(WireMsg::Frame(env)) = got else {
        panic!("expected valid frame 4");
    };
    assert_eq!(seq_of(&env), 4);

    let st = stats(&rt, &face);
    assert_eq!(st.dropped_wrong_room, 1);
    assert_eq!(st.dropped_spoofed, 1);
    assert_eq!(st.dropped_bad_version, 1);
    assert_eq!(st.forwarded, 1);
    assert!(rt.state_faults().is_empty());
    drop(ws_a);
    drop(ws_b);
}

#[test]
fn reconnect_displaces_old_and_old_teardown_keeps_new() {
    for seed in 1..=8 {
        let rt = stepped_rt(seed);
        let (net, face) = mount_server(&rt, QueueCaps::default());
        let ws_a1 = connect_peer(&rt, &net, "r1", "A");
        let mut ws_b = connect_peer(&rt, &net, "r1", "B");
        settle(&rt, 200);
        assert_eq!(stats(&rt, &face).connections, 2);

        // Reconnect A on a second connection.
        let ws_a2 = connect_peer(&rt, &net, "r1", "A");
        settle(&rt, 300);

        // Old connection must observe close/EOF.
        let (_, old_msg) = recv_wire(&rt, ws_a1);
        assert!(old_msg.is_none(), "seed {seed}: displaced connection should close");
        settle(&rt, 300);

        // Connections count stays 2 and frames from B reach ws_a2.
        assert_eq!(stats(&rt, &face).connections, 2, "seed {seed}");
        ws_b = send_wire(&rt, ws_b, WireMsg::Frame(make_rel("r1", "B", "A", 99)));
        let (ws_a2, got) = recv_wire(&rt, ws_a2);
        let Some(WireMsg::Frame(env)) = got else {
            panic!("seed {seed}: replacement connection did not receive frame");
        };
        assert_eq!(seq_of(&env), 99);
        assert!(rt.state_faults().is_empty());
        drop(ws_a2);
        drop(ws_b);
    }
}

#[test]
fn close_immediately_after_hello_leaves_no_ghost_route() {
    for seed in 1..=16 {
        let rt = stepped_rt(seed);
        let (net, face) = mount_server(&rt, QueueCaps::default());
        for i in 0..5 {
            let ws = connect_peer(&rt, &net, "r1", &format!("ephemeral-{i}"));
            // Drop immediately without settling first so Hello and EOF race concurrently.
            drop(ws);
        }
        settle(&rt, 1000);
        let st = stats(&rt, &face);
        assert_eq!(
            st.connections, 0,
            "seed {seed}: ghost route leaked after immediate close: {st:?}"
        );
        assert!(rt.state_faults().is_empty());
    }
}

#[test]
fn disconnect_reclaims_all_per_connection_slots() {
    let rt = stepped_rt(11);
    let (net, face) = mount_server(&rt, QueueCaps { qr: 8, qd: 8, qb: 8 });
    settle(&rt, 200);
    let baseline = rt.live_slot_count();

    for round in 0..3 {
        let mut ws_a = connect_peer(&rt, &net, "r1", &format!("A{round}"));
        let ws_b = connect_peer(&rt, &net, "r1", &format!("B{round}"));
        settle(&rt, 200);

        // Queue several frames into B's FamilySlot before dropping both connections.
        ws_a = send_wire(
            &rt,
            ws_a,
            WireMsg::Frame(make_bulk(
                "r1",
                &format!("A{round}"),
                &format!("B{round}"),
                0,
                PIPE_CAPACITY + 4096,
            )),
        );
        for seq in 1..=4 {
            ws_a = send_wire(
                &rt,
                ws_a,
                WireMsg::Frame(make_rel("r1", &format!("A{round}"), &format!("B{round}"), seq)),
            );
        }
        settle(&rt, 300);
        drop(ws_a);
        drop(ws_b);
        settle(&rt, 600);
        assert_eq!(stats(&rt, &face).connections, 0);
    }

    assert_eq!(
        rt.live_slot_count(),
        baseline,
        "per-connection slots leaked after disconnect"
    );
    assert!(rt.state_faults().is_empty());
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "test/ObservedCounters@1", key = ())]
struct ObservedCounters {
    accepted: u64,
    forwarded: u64,
    written: u64,
}

fn on_counters_changed(w: Watch<RelayCounters>, obs: &mut ObservedCounters) {
    let c = w.value();
    obs.accepted = c.accepted;
    obs.forwarded = c.forwarded;
    obs.written = c.written;
}

struct ObserverPlugin {
    counters: Read<RelayCounters>,
}

impl Plugin for ObserverPlugin {
    type Face = Read<ObservedCounters>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Read<ObservedCounters>, SetupError> {
        let obs = s.state::<ObservedCounters>(());
        s.group(obs).on(self.counters, on_counters_changed);
        Ok(obs.read_only())
    }
}

#[test]
fn watch_counters_observer_plugin_sees_updates() {
    let rt = stepped_rt(5);
    let (net, face) = mount_server(&rt, QueueCaps::default());
    let (_h, observed) = rt
        .add(
            ObserverPlugin {
                counters: face.counters,
            },
            "observer",
        )
        .expect("mount observer");

    let mut ws_a = connect_peer(&rt, &net, "r1", "A");
    let ws_b = connect_peer(&rt, &net, "r1", "B");
    settle(&rt, 200);

    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", 1)));
    let (ws_b, got) = recv_wire(&rt, ws_b);
    assert!(matches!(got, Some(WireMsg::Frame(_))));
    settle(&rt, 200);

    let obs = observed.get().expect("read observed").expect("present");
    assert_eq!(obs.accepted, 2);
    assert_eq!(obs.forwarded, 1);
    assert_eq!(obs.written, 1);
    assert!(rt.state_faults().is_empty());
    drop(ws_a);
    drop(ws_b);
}

#[test]
fn first_message_size_cap_rejects_oversized_pre_hello() {
    let rt = stepped_rt(9);
    let (net, face) = mount_server(&rt, QueueCaps::default());
    let mut ws = connect_ws(&rt, &net);
    settle(&rt, 100);

    // Send an 8 KiB binary frame before Hello (limit is 4096 bytes).
    let oversized = vec![0x42u8; 8192];
    let closed_cleanly = run(&rt, async move {
        let _ = ws.send(Message::binary(oversized)).await;
        // Advance virtual clock past Armillaria's 1s grace window for first-message lift.
        let _ = funga_stroma::sleep(Duration::from_secs(2)).await;
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(Some(cf)))) => break cf.code == 1009u16.into(),
                Some(Ok(Message::Close(None))) | Some(Err(_)) | None => break true,
                Some(Ok(_)) => continue,
            }
        }
    });
    assert!(
        closed_cleanly,
        "oversized pre-Hello message must close connection with 1009"
    );
    settle(&rt, 200);
    assert_eq!(stats(&rt, &face).connections, 0);
    assert_eq!(stats(&rt, &face).accepted, 0);
    assert!(rt.state_faults().is_empty());
}

#[test]
fn large_chunk_succeeds_after_hello_lifts_cap() {
    let rt = stepped_rt(13);
    let (net, _face) = mount_server(&rt, QueueCaps::default());
    let mut ws_a = connect_peer(&rt, &net, "r1", "A");
    let ws_b = connect_peer(&rt, &net, "r1", "B");
    settle(&rt, 200);

    let chunk = FrameBody::Chunk {
        att: EventId::new("A", 1),
        i: 0,
        data: vec![0x5Au8; 65_536],
        proof: vec![[0x22; 32]; 4],
    };
    let env = Envelope::pack("r1", "A", "B", &chunk);
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(env.clone()));
    let (ws_b, got) = recv_wire(&rt, ws_b);
    assert_eq!(got, Some(WireMsg::Frame(env)));
    assert!(rt.state_faults().is_empty());
    drop(ws_a);
    drop(ws_b);
}

#[test]
fn drop_conn_message_terminates_matching_peers() {
    let rt = stepped_rt(17);
    let (net, face) = mount_server(&rt, QueueCaps::default());
    let ws_a = connect_peer(&rt, &net, "r1", "A");
    let ws_b = connect_peer(&rt, &net, "r1", "B");
    let ws_c = connect_peer(&rt, &net, "r2", "C");
    settle(&rt, 200);
    assert_eq!(stats(&rt, &face).connections, 3);

    let drop_to = face.drop_conn;
    let dropped = run(&rt, async move {
        drop_to
            .ask(DropConn {
                room: Some("r1".into()),
                peer: None,
            })
            .await
    })
    .expect("drop_conn");
    assert_eq!(dropped, 2);

    let (_, ra) = recv_wire(&rt, ws_a);
    let (_, rb) = recv_wire(&rt, ws_b);
    assert!(ra.is_none());
    assert!(rb.is_none());
    settle(&rt, 400);
    assert_eq!(stats(&rt, &face).connections, 1);
    drop(ws_c);
    settle(&rt, 400);
    assert_eq!(stats(&rt, &face).connections, 0);
    assert!(rt.state_faults().is_empty());
}

#[test]
fn writer_panic_closes_only_that_connection_and_detaches() {
    use funga_stroma::{AwaitPointKind, CrashAction};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let rt = stepped_rt(23);
    let (net, face) = mount_server(&rt, QueueCaps::default());
    settle(&rt, 200);
    let baseline_slots = rt.live_slot_count();

    let mut ws_a = connect_peer(&rt, &net, "r1", "A");
    let mut ws_b = connect_peer(&rt, &net, "r1", "B");
    let ws_c = connect_peer(&rt, &net, "r1", "C");
    settle(&rt, 200);
    assert_eq!(stats(&rt, &face).connections, 3);

    // Trigger a panic inside the writer handler (`on_write_batch`) on the next write (to B).
    let panicked = Arc::new(AtomicBool::new(false));
    let p_flag = panicked.clone();
    rt.set_await_hook(move |pt| {
        if pt.kind == AwaitPointKind::TaskSuspend
            && pt.target.contains("on_write_batch")
            && !p_flag.swap(true, Ordering::SeqCst)
        {
            CrashAction::Crash("injected writer panic".into())
        } else {
            CrashAction::Continue
        }
    });

    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "B", 1)));
    settle(&rt, 400);
    assert!(
        panicked.load(Ordering::SeqCst),
        "await hook must fire inside on_write_batch"
    );

    // B's socket must receive a close (code 1011) or EOF instead of hanging mute.
    let closed_b = run(&rt, async move {
        loop {
            match ws_b.next().await {
                Some(Ok(Message::Close(Some(cf)))) => break cf.code == 1011u16.into(),
                Some(Ok(Message::Close(None))) | Some(Err(_)) | None => break true,
                Some(Ok(_)) => continue,
            }
        }
    });
    assert!(closed_b, "panicked writer must close the affected connection with 1011");

    settle(&rt, 600);
    assert_eq!(stats(&rt, &face).connections, 2, "panicked connection must detach");

    // Siblings A and C must remain completely unaffected.
    ws_a = send_wire(&rt, ws_a, WireMsg::Frame(make_rel("r1", "A", "C", 42)));
    let (ws_c, got) = recv_wire(&rt, ws_c);
    let Some(WireMsg::Frame(env)) = got else {
        panic!("sibling C did not receive frame after B's writer panicked");
    };
    assert_eq!(seq_of(&env), 42);

    drop(ws_a);
    drop(ws_c);
    settle(&rt, 600);
    assert_eq!(stats(&rt, &face).connections, 0);
    assert_eq!(rt.live_slot_count(), baseline_slots, "all slots must be reclaimed");
}

#[cfg(feature = "faults")]
#[test]
fn stepped_walk_with_user_socket_and_system_faults() {
    use funga_stroma::faults::{Fault, Issue, Plan, sweep};

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn pick(&mut self, n: usize) -> usize {
            (self.next() as usize) % n
        }
    }

    sweep(
        1..=3,
        [
            Plan::default().once("relay/Inbound@2", Fault::Full),
            Plan::default()
                .once("relay/Attach@1", Fault::Full)
                .expect(Issue::PassedFull, "relay/Attach@1", 1),
            Plan::default().once("relay/Detach@1", Fault::Full),
            Plan::default().once("transport/Outbound@3", Fault::Fail),
        ],
        |rt| {
            let (net, face) = mount_server(rt, QueueCaps { qr: 3, qd: 2, qb: 3 });
            settle(rt, 200);
            let baseline_slots = rt.live_slot_count();

            let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
            let rooms = ["r1", "r2"];
            let peers = ["A", "B", "C", "D"];
            let mut sockets: Vec<Option<(String, String, MemWs)>> = (0..6).map(|_| None).collect();
            let mut seq = 1u64;

            for step in 0..80 {
                match rng.pick(7) {
                    0 | 1 => {
                        let slot = rng.pick(sockets.len());
                        let room = rooms[rng.pick(rooms.len())];
                        let peer = peers[rng.pick(peers.len())];
                        let ws = connect_peer(rt, &net, room, peer);
                        sockets[slot] = Some((room.to_string(), peer.to_string(), ws));
                    }
                    2 | 3 => {
                        let slot = rng.pick(sockets.len());
                        if let Some((room, peer, ws)) = sockets[slot].take() {
                            let dst = peers[rng.pick(peers.len())];
                            let env = match rng.pick(3) {
                                0 => make_rel(&room, &peer, dst, seq),
                                1 => make_disp(&room, &peer, dst, seq),
                                _ => make_bulk(&room, &peer, dst, seq, 64),
                            };
                            seq += 1;
                            let bytes = WireMsg::Frame(env).to_bytes();
                            let res = run(rt, async move {
                                let mut ws = ws;
                                let ok = ws.send(Message::binary(bytes)).await.is_ok();
                                (ws, ok)
                            });
                            if res.1 {
                                sockets[slot] = Some((room, peer, res.0));
                            }
                        }
                    }
                    4 => {
                        // Hostile / malformed peer input: text frame, corrupt CBOR, spoofed src, wrong room, or second Hello.
                        let slot = rng.pick(sockets.len());
                        if let Some((room, peer, ws)) = sockets[slot].take() {
                            let msg = match rng.pick(5) {
                                0 => Message::text("bad text frame"),
                                1 => Message::binary(vec![0xFF, 0x00, 0xFE]),
                                2 => {
                                    Message::binary(WireMsg::Frame(make_rel("other-room", &peer, "A", seq)).to_bytes())
                                }
                                3 => Message::binary(WireMsg::Frame(make_rel(&room, "impostor", "A", seq)).to_bytes()),
                                _ => Message::binary(
                                    WireMsg::Hello {
                                        room: room.clone(),
                                        peer: peer.clone(),
                                    }
                                    .to_bytes(),
                                ),
                            };
                            seq += 1;
                            let res = run(rt, async move {
                                let mut ws = ws;
                                let ok = ws.send(msg).await.is_ok();
                                (ws, ok)
                            });
                            if res.1 {
                                sockets[slot] = Some((room, peer, res.0));
                            }
                        }
                    }
                    5 => {
                        // Admin drop_conn on a random peer.
                        let peer = peers[rng.pick(peers.len())].to_string();
                        let drop_to = face.drop_conn;
                        let _ = run(rt, async move {
                            drop_to
                                .ask(DropConn {
                                    room: None,
                                    peer: Some(peer),
                                })
                                .await
                        });
                    }
                    _ => {
                        let slot = rng.pick(sockets.len());
                        sockets[slot] = None;
                    }
                }
                if step % 5 == 0 {
                    settle(rt, 80);
                }
            }

            sockets.clear();
            settle(rt, 2000);

            let st = stats(rt, &face);
            assert_eq!(st.connections, 0, "ghost route after walk: {st:?}");
            assert_eq!(st.queue_dropped_rel, 0, "rel dropped!");
            assert_eq!(st.queue_dropped_bulk, 0, "bulk dropped!");
            assert_eq!(rt.live_slot_count(), baseline_slots, "live slots leaked after walk");
            Ok(())
        },
    )
    .expect("fault sweep failed");

    let _ = (PresenceState::Online, TypingInfo { on: true, mark: 0 });
}
