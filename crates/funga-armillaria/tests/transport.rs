//! Acceptance tests: echo on the stepped and real runtimes; a slow reader that crosses the
//! high-water mark is closed and the others are not; a writer crash mid-send is recovered from;
//! close semantics, URI redaction, size limits, and outbound client behavior.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use async_tungstenite::WebSocketStream;
use async_tungstenite::tungstenite::Message;
use funga_armillaria::{
    CLOSE_GOING_AWAY, CLOSE_WRITER_FAILED, CONN_ID_SEQ_MASK, ClientConfig, ClientFace, CloseKind, ConnEvent, ConnId,
    ConnIdAllocator, Connect, ConnectTarget, Connection, DialTarget, EndReason, Frame, Inbound, Listen,
    MAX_CLOSE_REASON_BYTES, MemoryNet, MemoryStream, Outbound, Transport, TransportConfig, TransportFace,
    TransportFacts, Who, WsClient, is_sendable_close_code, truncate_close_reason,
};
use funga_stroma::{AwaitPointKind, CallError, CrashAction, In, Key, Plugin, Runtime, Setup, SetupError, ToFamily};
use futures_util::StreamExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

// Test consumer

/// The application side of the tests: echoes every frame back on its connection, and answers
/// `flood <count> <bytes>` with `count` binary frames of `bytes` bytes, and `close` with a close.
struct EchoServer {
    config: TransportConfig,
}

impl Plugin for EchoServer {
    type Face = TransportFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let scope = key.child("inbound");
        let inbound = s.to_family_in::<Inbound>(scope.clone());
        let transport = s.add(
            Transport {
                config: self.config,
                deliver: inbound,
            },
            "ws",
        )?;
        let send = transport.send;
        s.for_each_serving(transport.connections, &[&inbound], move |conn, _member, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            sub.actor(echo, (frames, send));
            Ok(())
        });
        Ok(transport)
    }
}

async fn echo(m: In<Inbound>, send: ToFamily<Outbound>) -> Result<(), CallError> {
    let Inbound { conn, frame } = m.into_inner();
    if let Frame::Text(t) = &frame {
        if t == "close" {
            return send.try_send(
                conn,
                Outbound::Close(CloseKind::Closed {
                    code: 4000,
                    reason: "bye".into(),
                }),
            );
        }
        if t == "close_no_code" {
            return send.try_send(conn, Outbound::Close(CloseKind::ClosedNoCode));
        }
        if t == "close_1005" {
            return send.try_send(
                conn,
                Outbound::Close(CloseKind::Closed {
                    code: 1005,
                    reason: "ignored".into(),
                }),
            );
        }
        if t == "close_1006" {
            return send.try_send(
                conn,
                Outbound::Close(CloseKind::Closed {
                    code: 1006,
                    reason: "abnormal".into(),
                }),
            );
        }
        if t == "close_1015" {
            return send.try_send(
                conn,
                Outbound::Close(CloseKind::Closed {
                    code: 1015,
                    reason: "tls".into(),
                }),
            );
        }
        if t == "close_long_utf8" {
            let reason = "é".repeat(80); // 160 bytes; must truncate on char boundary to 122 bytes
            return send.try_send(conn, Outbound::Close(CloseKind::Closed { code: 4001, reason }));
        }
        if t == "terminate" {
            return send.try_send(conn, Outbound::Terminate);
        }
        let mut words = t.split(' ');
        if words.next() == Some("flood") {
            let count: usize = words.next().and_then(|w| w.parse().ok()).unwrap_or(0);
            let bytes: usize = words.next().and_then(|w| w.parse().ok()).unwrap_or(0);
            for _ in 0..count {
                send.try_send(conn, Outbound::Frame(Frame::Binary(vec![7u8; bytes])))?;
            }
            return Ok(());
        }
    }
    send.try_send(conn, Outbound::Frame(frame))
}

// Helpers

type MemClient = WebSocketStream<MemoryStream>;

fn memory_server(rt: &Runtime, high_water: usize) -> (MemoryNet, TransportFace) {
    let net = MemoryNet::new();
    let mut config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    config.outbound_high_water = high_water;
    let (_, face) = rt.add(EchoServer { config }, "echo").expect("echo server");
    (net, face)
}

/// Run `fut` on the stepped runtime to completion.
fn run<T: Send + 'static>(rt: &Runtime, fut: impl Future<Output = T> + Send + 'static) -> T {
    rt.block_on(fut)
        .expect("the future could not finish on the stepped runtime")
}

fn connect(rt: &Runtime, net: &MemoryNet, path: &str) -> MemClient {
    let stream = net.connect();
    let url = format!("ws://memory{path}");
    let (ws, _) = run(rt, async move { async_tungstenite::client_async(url, stream).await }).expect("handshake");
    ws
}

/// Send `msg` and return the next data frame or close that comes back.
async fn round_trip<S>(mut ws: WebSocketStream<S>, msg: Message) -> (WebSocketStream<S>, Option<Message>)
where
    S: futures_lite::AsyncRead + futures_lite::AsyncWrite + Unpin,
{
    if ws.send(msg).await.is_err() {
        return (ws, None);
    }
    let got = next_data(&mut ws).await;
    (ws, got)
}

async fn next_data<S>(ws: &mut WebSocketStream<S>) -> Option<Message>
where
    S: futures_lite::AsyncRead + futures_lite::AsyncWrite + Unpin,
{
    loop {
        match ws.next().await {
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
            Some(Ok(m)) => return Some(m),
            _ => return None,
        }
    }
}

fn echo_ok(rt: &Runtime, ws: MemClient, text: &str) -> MemClient {
    let msg = Message::text(text.to_owned());
    let (ws, got) = run(rt, round_trip(ws, msg.clone()));
    assert_eq!(got, Some(msg), "echo of {text:?}");
    ws
}

fn facts(face: &TransportFace) -> TransportFacts {
    face.facts.get().expect("facts readable").expect("facts published")
}

fn members(rt: &Runtime, face: &TransportFace) -> Vec<(u64, Connection)> {
    let fam = face.connections;
    run(rt, async move { fam.range_values_limited(.., 100).await })
}

// Echo

#[test]
fn echo_on_the_stepped_runtime() {
    let rt = Runtime::stepped(11);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
    assert_eq!(facts(&face).listening, "memory");

    let a = connect(&rt, &net, "/ws?clientId=a");
    let b = connect(&rt, &net, "/ws?clientId=b");
    let _ = rt.run_until_settled(100_000);
    let m = members(&rt, &face);
    assert_eq!(m.len(), 2, "one member per open connection: {m:?}");
    assert_eq!(
        m.iter().map(|(_, c)| c.path.as_str()).collect::<Vec<_>>(),
        ["/ws", "/ws"]
    );

    let a = echo_ok(&rt, a, "hello");
    let mut b = echo_ok(&rt, b, "from b");
    let bin = Message::binary(vec![1u8, 2, 3, 250]);
    let (a, got) = run(&rt, round_trip(a, bin.clone()));
    assert_eq!(got, Some(bin), "binary frames come back as binary");
    // Order per connection is kept.
    let mut a = run(&rt, async move {
        let mut a = a;
        for i in 0..50 {
            a.send(Message::text(format!("n{i}"))).await.expect("send");
        }
        for i in 0..50 {
            assert_eq!(next_data(&mut a).await, Some(Message::text(format!("n{i}"))));
        }
        a
    });

    // A consumer's close request: the client gets the code, the member goes, it is counted.
    let (b2, got) = run(&rt, round_trip(b, Message::text("close")));
    b = b2;
    assert!(
        matches!(&got, Some(Message::Close(Some(c))) if u16::from(c.code) == 4000),
        "got {got:?}"
    );
    drop(b);
    // A no-code close request: the client gets an empty close frame (1005 on the wire).
    let c = connect(&rt, &net, "/ws?clientId=c");
    let _ = rt.run_until_settled(100_000);
    let (c, got_no_code) = run(&rt, round_trip(c, Message::text("close_no_code")));
    assert!(
        matches!(&got_no_code, Some(Message::Close(None))),
        "got {got_no_code:?}"
    );
    drop(c);
    // The client closes: counted as closed by the peer.
    run(&rt, async move {
        a.close(None).await.expect("client close");
        let _ = next_data(&mut a).await;
    });
    let _ = rt.run_until_settled(100_000);
    assert!(members(&rt, &face).is_empty(), "members of closed connections remain");
    let f = facts(&face);
    assert_eq!(
        (f.accepted, f.open, f.closed_by_server, f.closed_by_peer),
        (3, 0, 2, 1),
        "{f:?}"
    );
}

#[test]
fn echo_on_the_real_runtime() {
    let rt = Runtime::builder().native_workers(2).build();
    let config = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    let (_, face) = rt.add(EchoServer { config }, "echo").expect("echo server");
    let addr = facts(&face).listening;
    assert!(
        addr.starts_with("127.0.0.1:") && !addr.ends_with(":0"),
        "bound address: {addr}"
    );

    async_io::block_on(async {
        let mut clients = Vec::new();
        for i in 0..3 {
            let tcp =
                async_io::Async::<std::net::TcpStream>::connect(addr.parse::<std::net::SocketAddr>().expect("addr"))
                    .await
                    .expect("tcp connect");
            let (ws, _) = async_tungstenite::client_async(format!("ws://{addr}/ws?clientId={i}"), tcp)
                .await
                .expect("handshake");
            clients.push(ws);
        }
        for round in 0..20 {
            for (i, ws) in clients.iter_mut().enumerate() {
                let msg = Message::text(format!("client {i} round {round}"));
                ws.send(msg.clone()).await.expect("send");
                assert_eq!(next_data(ws).await, Some(msg));
            }
        }
        let big = Message::binary(vec![9u8; 3 * 1024 * 1024]);
        let ws = clients.first_mut().expect("a client");
        ws.send(big.clone()).await.expect("send big");
        assert_eq!(next_data(ws).await, Some(big), "a 3 MiB binary frame echoes whole");
        let f = facts(&face);
        assert_eq!((f.accepted, f.open), (3, 3), "{f:?}");
        assert_eq!(f.io_errors + f.closed_by_peer, 0, "{f:?}");
    });
    rt.shutdown();
}

// High-water mark

#[test]
fn slow_reader_is_closed_at_the_mark_and_the_others_are_not_stepped() {
    let rt = Runtime::stepped(21);
    let (net, face) = memory_server(&rt, 1024 * 1024);
    let fast = connect(&rt, &net, "/fast");
    let slow = connect(&rt, &net, "/slow");
    let _ = rt.run_until_settled(100_000);

    // The fast reader takes 2 MiB in 64 KiB frames, reading as it goes, so what is queued for it
    // stays under the mark (512 KiB at most).
    let fast = run(&rt, async move {
        let mut fast = fast;
        for _ in 0..4 {
            fast.send(Message::text("flood 8 65536")).await.expect("send");
            for _ in 0..8 {
                let got = next_data(&mut fast).await;
                assert!(
                    matches!(&got, Some(Message::Binary(b)) if b.len() == 65536),
                    "fast got {got:?}"
                );
            }
        }
        fast
    });
    // The slow reader asks for 2 MiB at once and reads nothing.
    let slow = run(&rt, async move {
        let mut slow = slow;
        slow.send(Message::text("flood 8 262144")).await.expect("send");
        slow
    });
    let _ = rt.run_until_settled(1_000_000);

    let f = facts(&face);
    assert_eq!((f.closed_high_water, f.open), (1, 1), "{f:?}");
    let left: Vec<String> = members(&rt, &face).into_iter().map(|(_, c)| c.path).collect();
    assert_eq!(left, ["/fast"], "only the slow reader's member went");
    let _fast = echo_ok(&rt, fast, "still here");

    // The slow reader's socket was cut: no close frame, the stream just fails or ends.
    let tail = run(&rt, async move {
        let mut slow = slow;
        let mut seen = Vec::new();
        while let Some(Ok(m)) = slow.next().await {
            seen.push(m);
        }
        seen
    });
    assert!(
        !tail.iter().any(|m| matches!(m, Message::Close(_))),
        "terminated, not closed politely"
    );
}

#[test]
fn slow_reader_is_closed_at_the_mark_and_the_others_are_not_real() {
    let rt = Runtime::builder().native_workers(2).build();
    let mut config = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    config.outbound_high_water = 1024 * 1024;
    let (_, face) = rt.add(EchoServer { config }, "echo").expect("echo server");
    let addr: std::net::SocketAddr = facts(&face).listening.parse().expect("addr");

    async_io::block_on(async {
        let open = |path: &'static str| async move {
            let tcp = async_io::Async::<std::net::TcpStream>::connect(addr)
                .await
                .expect("tcp");
            async_tungstenite::client_async(format!("ws://{addr}{path}"), tcp)
                .await
                .expect("handshake")
                .0
        };
        let mut fast = open("/fast").await;
        let mut slow = open("/slow").await;
        // 40 requests of 15 x 64 KiB (38 MiB): far more than the socket buffers between us hold.
        for _ in 0..40 {
            slow.send(Message::text("flood 15 65536")).await.expect("slow send");
        }
        for _ in 0..40 {
            fast.send(Message::text("flood 15 65536")).await.expect("fast send");
            for _ in 0..15 {
                assert!(matches!(next_data(&mut fast).await, Some(Message::Binary(b)) if b.len() == 65536));
            }
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while facts(&face).closed_high_water == 0 && std::time::Instant::now() < deadline {
            async_io::Timer::after(std::time::Duration::from_millis(10)).await;
        }
        let f = facts(&face);
        assert_eq!(
            (f.closed_high_water, f.open),
            (1, 1),
            "the slow reader was not closed at the mark: {f:?}"
        );
        let msg = Message::text("fast still here");
        fast.send(msg.clone()).await.expect("send");
        assert_eq!(next_data(&mut fast).await, Some(msg));
        // Drain the slow reader: it ends without a close frame.
        let mut closes = 0;
        while let Some(Ok(m)) = slow.next().await {
            if matches!(m, Message::Close(_)) {
                closes += 1;
            }
        }
        assert_eq!(closes, 0, "terminated, not closed politely");
    });
    rt.shutdown();
}

// Writer crash isolation

/// The plugin's writer actor crashes in the middle of writing a frame (the stepped runtime's
/// await-point crash), at each place it waits while writing a frame bigger than the pipe holds,
/// suspend and resume alike. Recovery every time: that connection's member goes and its socket
/// is closed with 1011; every other connection stays open and keeps echoing; the runtime stays
/// up and accepts; the failure is counted in the facts.
#[test]
fn writer_crash_mid_send_closes_that_connection_only() {
    // Discover the writer's waits for this frame with no crash.
    let (suspends, resumes) = crash_case(None);
    assert!(
        suspends >= 2,
        "the writer should wait more than once inside a 4-pipe frame, waited {suspends}"
    );
    eprintln!("writer waits while writing the frame: {suspends} suspends, {resumes} resumes; crashing at each");
    for kind in [AwaitPointKind::TaskSuspend, AwaitPointKind::TaskResume] {
        let n = if kind == AwaitPointKind::TaskSuspend {
            suspends
        } else {
            resumes
        };
        for nth in 1..=n {
            let _ = crash_case(Some((kind, nth)));
        }
    }
}

/// One case: three clients; `b` gets a frame of four pipes' worth, and the writer is crashed at
/// its `nth` await point of `kind` (none: just count them). Returns the writer's suspends and
/// resumes seen while writing `b`'s frame.
fn crash_case(crash: Option<(AwaitPointKind, u64)>) -> (u64, u64) {
    let rt = Runtime::stepped(31);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
    let a = connect(&rt, &net, "/a");
    let b = connect(&rt, &net, "/b");
    let c = connect(&rt, &net, "/c");
    let a = echo_ok(&rt, a, "a before");
    let b = echo_ok(&rt, b, "b before");
    let c = echo_ok(&rt, c, "c before");

    let fired = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(parking_lot::Mutex::new((0u64, 0u64)));
    let (hook_fired, hook_seen) = (fired.clone(), seen.clone());
    rt.set_await_hook(move |p| {
        if !p.target.contains("write_out") || hook_fired.load(Ordering::SeqCst) {
            return CrashAction::Continue;
        }
        let mut s = hook_seen.lock();
        let count = if p.kind == AwaitPointKind::TaskSuspend {
            &mut s.0
        } else {
            &mut s.1
        };
        *count += 1;
        match crash {
            Some((kind, nth)) if kind == p.kind && nth == *count => {
                hook_fired.store(true, Ordering::SeqCst);
                CrashAction::Crash("deliberate writer failure".into())
            }
            _ => CrashAction::Continue,
        }
    });
    // A frame bigger than the pipe holds: the writer must wait in the middle of it.
    let big = vec![5u8; 4 * funga_armillaria::PIPE_CAPACITY];
    let got = run(&rt, async move {
        let mut b = b;
        b.send(Message::binary(big)).await.expect("send");
        let mut seen = Vec::new();
        while let Some(m) = next_data(&mut b).await {
            let stop = matches!(m, Message::Binary(_));
            seen.push(m);
            if stop && crash.is_none() {
                return (b, seen);
            }
        }
        (b, seen)
    });
    rt.clear_await_hook();
    let _ = rt.run_until_settled(1_000_000);
    let counted = *seen.lock();
    let (b, got) = got;
    let Some(at) = crash else {
        assert_eq!(
            got.last()
                .map(|m| matches!(m, Message::Binary(v) if v.len() == 4 * funga_armillaria::PIPE_CAPACITY)),
            Some(true)
        );
        drop(b);
        return counted;
    };
    drop(b);

    assert!(
        fired.load(Ordering::SeqCst),
        "{at:?}: the writer never reached that wait, so nothing crashed"
    );
    assert_eq!(rt.injected_crashes(), 1);
    assert!(
        matches!(got.last(), Some(Message::Close(Some(cf))) if u16::from(cf.code) == CLOSE_WRITER_FAILED),
        "{at:?}: b's socket must close with {CLOSE_WRITER_FAILED}, got {:?}",
        got.iter()
            .map(|m| match m {
                Message::Binary(b) => format!("binary({})", b.len()),
                o => format!("{o:?}"),
            })
            .collect::<Vec<_>>()
    );
    let left: Vec<String> = members(&rt, &face).into_iter().map(|(_, c)| c.path).collect();
    assert_eq!(left, ["/a", "/c"], "{at:?}: only b's member went");
    let f = facts(&face);
    assert_eq!((f.writer_failures, f.open), (1, 2), "{at:?}: {f:?}");

    let a = echo_ok(&rt, a, "a after");
    let _c = echo_ok(&rt, c, "c after");
    // The runtime is up and the transport still accepts.
    let d = connect(&rt, &net, "/d");
    let _d = echo_ok(&rt, d, "d is new");
    let _a = echo_ok(&rt, a, "a again");
    assert_eq!(facts(&face).open, 3, "{at:?}");
    counted
}

// Consumer gone and plugin removal

type ReceivedLog = Arc<parking_lot::Mutex<Vec<(u64, Frame)>>>;

/// A standalone consumer plugin so a test can remove the consumer while the transport stays alive.
struct RecordingConsumer {
    received: ReceivedLog,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct ConsumerFace {
    inbound: ToFamily<Inbound>,
}

impl Plugin for RecordingConsumer {
    type Face = ConsumerFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<ConsumerFace, SetupError> {
        // The test's one connection is the transport's first: id 1.
        let scope = key.child("inbound");
        let first = s.message_in::<Inbound>(scope.clone(), 1u64);
        s.actor(record_inbound, (first, funga_stroma::local(self.received)));
        Ok(ConsumerFace {
            inbound: s.to_family_in::<Inbound>(scope),
        })
    }
}

fn record_inbound(m: In<Inbound>, log: funga_stroma::Local<ReceivedLog>) {
    let Inbound { conn, frame } = m.into_inner();
    log.lock().push((conn, frame));
}

/// When the consumer of inbound frames is removed, a live connection that sends a
/// frame receives close code 1001 ("going away"), its member is removed, and `consumer_gone`
/// counts it.
#[test]
fn consumer_gone_closes_connection_with_1001() {
    let rt = Runtime::stepped(51);
    let received = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (consumer_h, consumer) = rt
        .add(
            RecordingConsumer {
                received: received.clone(),
            },
            "consumer",
        )
        .expect("consumer");
    let net = MemoryNet::new();
    let config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    let (_, face) = rt
        .add(
            Transport {
                config,
                deliver: consumer.inbound,
            },
            "ws",
        )
        .expect("transport");

    let mut a = connect(&rt, &net, "/a");
    let _ = rt.run_until_settled(100_000);
    assert_eq!(members(&rt, &face).len(), 1);
    assert_eq!(facts(&face).open, 1);

    // While the consumer is alive, frames reach it.
    a = run(&rt, async move {
        a.send(Message::text("before removal")).await.expect("send");
        a
    });
    let _ = rt.run_until_settled(100_000);
    assert_eq!(
        received.lock().len(),
        1,
        "consumer should have received the first frame"
    );

    // Remove the consumer; the next inbound frame finds the consumer gone and closes with 1001.
    rt.remove(consumer_h);
    let _ = rt.run_until_settled(100_000);

    let (a, got) = run(&rt, round_trip(a, Message::text("after removal")));
    assert!(
        matches!(&got, Some(Message::Close(Some(cf))) if u16::from(cf.code) == CLOSE_GOING_AWAY),
        "consumer gone must close with {CLOSE_GOING_AWAY}, got {got:?}"
    );
    drop(a);
    let _ = rt.run_until_settled(100_000);

    assert!(
        members(&rt, &face).is_empty(),
        "member must be removed after consumer gone"
    );
    let f = facts(&face);
    assert_eq!((f.open, f.consumer_gone), (0, 1), "{f:?}");
}

/// Removing the transport plugin with live connections closes every
/// socket, leaves no family member behind, and returns `live_actor_count` to its baseline.
#[test]
fn plugin_removal_with_live_connections_closes_sockets_and_removes_members_stepped() {
    let rt = Runtime::stepped(61);
    let actors_before = rt.live_actor_count();
    let net = MemoryNet::new();
    let config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    let (server_h, face) = rt.add(EchoServer { config }, "echo").expect("echo server");

    let a = echo_ok(&rt, connect(&rt, &net, "/a"), "a");
    let b = echo_ok(&rt, connect(&rt, &net, "/b"), "b");
    let c = echo_ok(&rt, connect(&rt, &net, "/c"), "c");
    assert_eq!(members(&rt, &face).len(), 3);
    assert_eq!(facts(&face).open, 3);
    assert!(rt.live_actor_count() > actors_before);

    rt.remove(server_h);
    let _ = rt.run_until_settled(1_000_000);

    for (name, mut client) in [("a", a), ("b", b), ("c", c)] {
        let closed = rt.block_on(async move { next_data(&mut client).await });
        assert_eq!(
            closed,
            Ok(None),
            "client {name} socket must be closed after plugin removal: {closed:?}"
        );
    }
    let fam = face.connections;
    let try_len = run(&rt, async move { fam.try_len().await });
    assert!(
        matches!(try_len, Err(CallError::Gone(_) | CallError::InvalidHandle)),
        "removed family must fail Gone or InvalidHandle, got {try_len:?}"
    );
    assert!(
        matches!(face.facts.get(), Err(CallError::Gone(_))),
        "removed facts slot must report Gone"
    );
    assert_eq!(
        rt.live_actor_count(),
        actors_before,
        "every task and per-member actor must stop on removal"
    );
}

/// Removing the transport plugin with live TCP connections closes every
/// socket promptly, leaves no member behind, and stops all actors.
#[test]
fn plugin_removal_with_live_connections_closes_sockets_and_removes_members_real() {
    let rt = Runtime::builder().native_workers(2).build();
    let actors_before = rt.live_actor_count();
    let config = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    let (server_h, face) = rt.add(EchoServer { config }, "echo").expect("echo server");
    let addr: std::net::SocketAddr = facts(&face).listening.parse().expect("addr");

    async_io::block_on(async {
        let mut clients = Vec::new();
        for i in 0..2 {
            let tcp = async_io::Async::<std::net::TcpStream>::connect(addr)
                .await
                .expect("tcp");
            let (mut ws, _) = async_tungstenite::client_async(format!("ws://{addr}/c{i}"), tcp)
                .await
                .expect("handshake");
            let msg = Message::text(format!("hello {i}"));
            ws.send(msg.clone()).await.expect("send");
            assert_eq!(next_data(&mut ws).await, Some(msg));
            clients.push(ws);
        }
        assert_eq!(facts(&face).open, 2);

        rt.remove(server_h);

        for (i, mut ws) in clients.into_iter().enumerate() {
            let closed = futures_lite::future::or(async { Some(next_data(&mut ws).await) }, async {
                async_io::Timer::after(std::time::Duration::from_secs(10)).await;
                None
            })
            .await;
            assert_eq!(
                closed,
                Some(None),
                "TCP client {i} must observe closure after plugin removal"
            );
        }

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while rt.live_actor_count() != actors_before && std::time::Instant::now() < deadline {
            async_io::Timer::after(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            rt.live_actor_count(),
            actors_before,
            "actors outlived removed transport"
        );
        let try_len = face.connections.try_len().await;
        assert!(
            matches!(try_len, Err(CallError::Gone(_) | CallError::InvalidHandle)),
            "removed family must fail Gone or InvalidHandle, got {try_len:?}"
        );
        assert!(
            matches!(face.facts.get(), Err(CallError::Gone(_))),
            "removed facts slot must report Gone"
        );
    });
    rt.shutdown();
}

/// Opening and closing many connections must not accumulate finished native-task actor or
/// scope records while the transport plugin stays running.
#[test]
fn many_connections_do_not_leak_actor_records() {
    let rt = Runtime::stepped(71);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
    let _ = rt.run_until_settled(100_000);
    let baseline_actors = rt.live_actor_count();
    let baseline_scopes = rt.live_scope_count();

    const COUNT: u64 = 200;
    for i in 0..COUNT {
        let mut ws = echo_ok(&rt, connect(&rt, &net, &format!("/c{i}")), "hi");
        run(&rt, async move {
            ws.close(None).await.expect("client close");
            let _ = next_data(&mut ws).await;
        });
        let _ = rt.run_until_settled(100_000);
    }

    let f = facts(&face);
    assert_eq!((f.accepted, f.open, f.closed_by_peer), (COUNT, 0, COUNT), "{f:?}");
    assert_eq!(
        rt.live_actor_count(),
        baseline_actors,
        "finished connection tasks must reclaim their actor records"
    );
    assert_eq!(
        rt.live_scope_count(),
        baseline_scopes,
        "finished connection tasks must reclaim their empty child scopes"
    );
}

// Close semantics, URI redaction, size limits, and outbound client

#[test]
fn close_kind_total_forwarder_and_utf8_reason_truncation() {
    for bad in [0u16, 999, 1004, 1005, 1006, 1015, 5000, 65535] {
        assert!(!is_sendable_close_code(bad), "code {bad} must not be sendable");
    }
    for ok in [
        1000u16, 1001, 1002, 1003, 1007, 1008, 1009, 1011, 1012, 1013, 3000, 4000, 4999,
    ] {
        assert!(is_sendable_close_code(ok), "code {ok} should be sendable");
    }

    assert_eq!(CloseKind::from_code_reason(1005, "nope"), CloseKind::ClosedNoCode);
    for drop_code in [0u16, 999, 1004, 1006, 1015, 5000, 65535] {
        assert_eq!(
            CloseKind::from_code_reason(drop_code, "nope"),
            CloseKind::Dropped,
            "code {drop_code} must sanitize to Dropped"
        );
        assert_eq!(
            CloseKind::Closed {
                code: drop_code,
                reason: "nope".into()
            }
            .sanitize_for_wire(),
            CloseKind::Dropped
        );
    }

    // 2-byte UTF-8 char 'é': 80 chars = 160 bytes; truncation at 123 must step back to 122 bytes.
    let two_byte = "é".repeat(80);
    let truncated = truncate_close_reason(&two_byte);
    assert_eq!(truncated.len(), 122);
    assert!(truncated.len() <= MAX_CLOSE_REASON_BYTES);
    assert_eq!(truncated.chars().count(), 61);

    // 4-byte UTF-8 char '🦀': 123 / 4 = 30 chars = 120 bytes.
    let four_byte = "🦀".repeat(40);
    let truncated4 = truncate_close_reason(&four_byte);
    assert_eq!(truncated4.len(), 120);
    assert_eq!(truncated4.chars().count(), 30);

    // ASCII exact boundary.
    let exact = "a".repeat(MAX_CLOSE_REASON_BYTES);
    assert_eq!(truncate_close_reason(&exact), exact);
    let over = "a".repeat(MAX_CLOSE_REASON_BYTES + 10);
    assert_eq!(truncate_close_reason(&over).len(), MAX_CLOSE_REASON_BYTES);

    // EndReason total forwarder never produces non-sendable wire codes.
    assert_eq!(
        EndReason::PeerClosed(CloseKind::Closed {
            code: 1005,
            reason: "x".into()
        })
        .to_close_kind(),
        CloseKind::ClosedNoCode
    );
    assert_eq!(
        EndReason::PeerClosed(CloseKind::Closed {
            code: 1015,
            reason: "tls".into()
        })
        .to_close_kind(),
        CloseKind::Dropped
    );
    assert_eq!(
        EndReason::ServerClosed(CloseKind::Closed {
            code: 1004,
            reason: "r".into()
        })
        .to_close_kind(),
        CloseKind::Dropped
    );
    assert_eq!(EndReason::HighWater.to_close_kind(), CloseKind::Dropped);
    assert_eq!(EndReason::Io("boom".into()).to_close_kind(), CloseKind::Dropped);
    assert_eq!(EndReason::Handshake("bad".into()).to_close_kind(), CloseKind::Dropped);
    assert_eq!(
        EndReason::WriterFailed.to_close_kind(),
        CloseKind::Closed {
            code: CLOSE_WRITER_FAILED,
            reason: "transport writer failed".into()
        }
    );
    assert_eq!(
        EndReason::ConsumerGone.to_close_kind(),
        CloseKind::Closed {
            code: CLOSE_GOING_AWAY,
            reason: "server going away".into()
        }
    );
}

#[test]
fn close_kind_wire_behavior_on_memory_net() {
    let rt = Runtime::stepped(101);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);

    // 1005 -> empty close frame.
    let c1005 = connect(&rt, &net, "/c1005");
    let (_, got) = run(&rt, round_trip(c1005, Message::text("close_1005")));
    assert!(
        matches!(got, Some(Message::Close(None))),
        "1005 must send empty close frame, got {got:?}"
    );

    // 1006 -> drop without close frame.
    let c1006 = connect(&rt, &net, "/c1006");
    let (_, got) = run(&rt, round_trip(c1006, Message::text("close_1006")));
    assert!(got.is_none(), "1006 must drop without close frame, got {got:?}");

    // 1015 -> drop without close frame.
    let c1015 = connect(&rt, &net, "/c1015");
    let (_, got) = run(&rt, round_trip(c1015, Message::text("close_1015")));
    assert!(got.is_none(), "1015 must drop without close frame, got {got:?}");

    // Outbound::Terminate -> drop without close frame.
    let ct = connect(&rt, &net, "/term");
    let (_, got) = run(&rt, round_trip(ct, Message::text("terminate")));
    assert!(got.is_none(), "Terminate must drop without close frame, got {got:?}");

    // Long multibyte UTF-8 reason -> truncated cleanly to 122 bytes on wire.
    let cl = connect(&rt, &net, "/long");
    let (_, got) = run(&rt, round_trip(cl, Message::text("close_long_utf8")));
    assert!(
        matches!(
            &got,
            Some(Message::Close(Some(cf)))
                if u16::from(cf.code) == 4001 && cf.reason.len() == 122 && cf.reason.chars().count() == 61
        ),
        "expected truncated close frame, got {got:?}"
    );

    let _ = rt.run_until_settled(200_000);
    let f = facts(&face);
    assert_eq!((f.accepted, f.open, f.closed_by_server), (5, 0, 5), "{f:?}");
}

#[test]
fn connection_path_strips_query_and_fragment_and_redacts_debug() {
    let rt = Runtime::stepped(102);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);

    let ws = connect(&rt, &net, "/ws?password=super-secret&token=xyz#frag");
    let _ = rt.run_until_settled(100_000);
    let m = members(&rt, &face);
    assert_eq!(m.len(), 1);
    let (_, conn) = m.first().expect("member");
    assert_eq!(
        conn.path, "/ws",
        "query and fragment must be stripped from Connection.path"
    );
    assert!(!format!("{conn:?}").contains("super-secret"));
    drop(ws);

    // ConnectTarget and Connect Debug must never expose query secrets.
    let target = ConnectTarget::Memory {
        net: net.clone(),
        uri: "ws://memory/relay?password=super-secret&key=abc#h".into(),
    };
    let dbg_target = format!("{target:?}");
    assert!(
        !dbg_target.contains("super-secret") && !dbg_target.contains("abc"),
        "{dbg_target}"
    );
    assert!(dbg_target.contains("/relay"), "{dbg_target}");

    let req = target.to_connect();
    let dbg_req = format!("{req:?}");
    assert!(
        !dbg_req.contains("super-secret") && !dbg_req.contains("abc"),
        "{dbg_req}"
    );
    assert!(dbg_req.contains("/relay"), "{dbg_req}");

    let tcp_target = ConnectTarget::Tcp {
        addr: "127.0.0.1:9000".parse().expect("addr"),
        uri: "ws://127.0.0.1:9000/ws?password=hidden".into(),
    };
    let dbg_tcp = format!("{tcp_target:?}");
    assert!(!dbg_tcp.contains("hidden"), "{dbg_tcp}");
    assert!(dbg_tcp.contains("/ws"), "{dbg_tcp}");
}

#[test]
fn websocket_config_size_limits() {
    // 1. Rejects message exceeding configured `max_message_size`.
    let rt = Runtime::builder().native_workers(2).build();
    let mut cfg = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    cfg.max_message_size = Some(64 * 1024);
    cfg.max_frame_size = Some(64 * 1024);
    let (_, face) = rt.add(EchoServer { config: cfg }, "small").expect("small");
    let addr: std::net::SocketAddr = facts(&face).listening.parse().expect("addr");

    async_io::block_on(async {
        let tcp = async_io::Async::<std::net::TcpStream>::connect(addr)
            .await
            .expect("tcp");
        let (mut ws, _) = async_tungstenite::client_async(format!("ws://{addr}/ws"), tcp)
            .await
            .expect("handshake");
        ws.send(Message::binary(vec![1u8; 128 * 1024]))
            .await
            .expect("send oversized");
        let resp = ws.next().await;
        assert!(
            matches!(resp, Some(Err(_)) | Some(Ok(Message::Close(_))) | None),
            "oversized message must be rejected, got {resp:?}"
        );
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while facts(&face).open > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(
        facts(&face).closed_by_server,
        1,
        "server must record size limit rejection"
    );
    rt.shutdown();

    // 2. Accepts single unfragmented 17 MiB frame (> tungstenite's 16 MiB default) when configured to 20 MiB.
    let rt = Runtime::builder().native_workers(2).build();
    let mut cfg = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    cfg.max_message_size = Some(20 * 1024 * 1024);
    cfg.max_frame_size = Some(20 * 1024 * 1024);
    let (_, face) = rt.add(EchoServer { config: cfg }, "large").expect("large");
    let addr: std::net::SocketAddr = facts(&face).listening.parse().expect("addr");

    let mut cli_cfg = ClientConfig::new();
    cli_cfg.max_message_size = Some(20 * 1024 * 1024);
    cli_cfg.max_frame_size = Some(20 * 1024 * 1024);
    let (cli_face, cli_rx) = add_recording_client(&rt, cli_cfg, None);
    let conn_id = async_io::block_on(cli_face.connect.ask(Connect {
        target: DialTarget::Tcp { addr: addr.to_string() },
        uri: format!("ws://{addr}/big?secret=1"),
    }))
    .expect("ask")
    .expect("ok");
    wait_for_open(&cli_face, 1);

    let payload = vec![0x42u8; 17 * 1024 * 1024];
    async_io::block_on(
        cli_face
            .send
            .send(conn_id, Outbound::Frame(Frame::Binary(payload.clone()))),
    )
    .expect("send 17 MiB");
    let got = cli_rx.recv_blocking().expect("echoed 17 MiB");
    assert_eq!(got, (conn_id, Frame::Binary(payload)), "expected 17 MiB binary echo");
    rt.shutdown();
}

/// Echoes what it hears, and lets those send more who say "it is me", a little after it has answered.
struct Lets {
    config: TransportConfig,
}

impl Plugin for Lets {
    type Face = TransportFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let routes = key.child("in");
        let buffers = funga_armillaria::ConnBuffers::new();
        let deliver = s.to_family_in::<Inbound>(routes.clone());
        let face = s.add(
            Transport {
                config: self.config,
                deliver,
            }
            .with_buffers(buffers.clone()),
            "ws",
        )?;
        s.for_each_serving(face.connections, &[&deliver], move |id, _conn, sub| {
            let frames = sub.message_in::<Inbound>(routes.clone(), id);
            let buffers = buffers.clone();
            let on_frame = move |m: In<Inbound>, send: ToFamily<Outbound>| {
                let buffers = buffers.clone();
                async move {
                    let Inbound { conn, frame } = m.into_inner();
                    if frame == Frame::Text("it is me".into()) {
                        funga_stroma::sleep(Duration::from_millis(300)).await?;
                        buffers.let_send_all(conn);
                    }
                    let said = match frame {
                        Frame::Text(text) if text.len() < 100 => text,
                        Frame::Text(text) => format!("{} bytes", text.len()),
                        Frame::Binary(bytes) => format!("{} bytes", bytes.len()),
                    };
                    send.try_send(conn, Outbound::Frame(Frame::Text(said)))
                }
            };
            sub.actor(on_frame, (frames, face.send));
            Ok(())
        });
        Ok(face)
    }
}

fn lets(listen: Listen, first: usize, all: usize) -> Lets {
    Lets {
        config: TransportConfig {
            max_first_message_size: Some(first),
            max_message_size: Some(all),
            max_frame_size: Some(all),
            ..TransportConfig::new(listen, Who::Everybody)
        },
    }
}

async fn text_of<S: futures_lite::io::AsyncRead + futures_lite::io::AsyncWrite + Unpin>(
    ws: &mut WebSocketStream<S>,
) -> String {
    match ws.next().await {
        Some(Ok(Message::Text(text))) => text.to_string(),
        Some(Ok(Message::Close(Some(close)))) => format!("closed {}: {}", u16::from(close.code), close.reason),
        other => format!("{other:?}"),
    }
}

/// Whoever is not known may only say little. What it says may change that, and a message that comes right behind it does not come too early.
#[test]
fn a_large_message_waits_until_it_is_known_whose_it_is() {
    let rt = Runtime::stepped(21);
    let net = MemoryNet::new();
    let (_, face) = rt
        .add(lets(Listen::Memory(net.clone()), 1000, 300_000), "lets")
        .expect("lets");
    let open = |rt: &Runtime| connect(rt, &net, "/ws");
    let (mut ws, got) = run(&rt, {
        let mut ws = open(&rt);
        async move {
            for text in ["it is me".to_owned(), "x".repeat(300_000)] {
                ws.send(Message::text(text)).await.expect("send");
            }
            let mut got = vec![text_of(&mut ws).await, text_of(&mut ws).await];
            ws.send(Message::text("y".repeat(300_001))).await.expect("send");
            got.push(text_of(&mut ws).await);
            (ws, got)
        }
    });
    assert_eq!(
        got,
        [
            "it is me",
            "300000 bytes",
            "closed 1009: Message too large: 300001 bytes, at most 300000"
        ]
    );
    assert!(run(&rt, async move { ws.next().await }).is_none_or(|m| m.is_err()));

    // And who does not say who it is hears so, whatever it has said before; in one piece or in several.
    let whole = vec![Message::text("x".repeat(1001))];
    let piece = |opcode, last: bool| {
        Message::Frame(async_tungstenite::tungstenite::protocol::frame::Frame::message(
            vec![b'x'; 501],
            opcode,
            last,
        ))
    };
    use async_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};
    let pieces = vec![
        piece(OpCode::Data(Data::Text), false),
        piece(OpCode::Data(Data::Continue), true),
    ];
    for (messages, size) in [(whole, 1001), (pieces, 1002)] {
        let mut ws = open(&rt);
        let got = run(&rt, async move {
            ws.send(Message::text("x".repeat(1000))).await.expect("send");
            for message in messages {
                ws.send(message).await.expect("send");
            }
            [text_of(&mut ws).await, text_of(&mut ws).await]
        });
        assert_eq!(
            got,
            [
                "1000 bytes".to_owned(),
                format!("closed 1009: Message too large: {size} bytes, at most 1000")
            ]
        );
    }
    let _ = rt.run_until_settled(100_000);
    assert_eq!(facts(&face).closed_by_server, 3);
    assert!(rt.state_faults().is_empty(), "{:?}", rt.state_faults());
}

/// Over TCP the one that is refused is still sending. It hears why all the same, and not that the connection broke.
#[test]
fn who_sends_too_much_is_told_so_while_it_sends() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_, face) = rt
        .add(
            lets(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), 1000, 1 << 20),
            "lets",
        )
        .expect("lets");
    let addr: std::net::SocketAddr = facts(&face).listening.parse().expect("addr");
    async_io::block_on(async {
        let tcp = async_io::Async::<std::net::TcpStream>::connect(addr)
            .await
            .expect("tcp");
        let (mut ws, _) = async_tungstenite::client_async(format!("ws://{addr}/ws"), tcp)
            .await
            .expect("handshake");
        ws.send(Message::binary(vec![7u8; 40 << 20]))
            .await
            .expect("all of it is taken");
        assert_eq!(
            text_of(&mut ws).await,
            "closed 1009: Message too large: 41943040 bytes, at most 1000"
        );
    });
    rt.shutdown();
}

// WsClient harness

struct RecordingClient {
    config: ClientConfig,
    memory: Option<MemoryNet>,
    frames_tx: async_channel::Sender<(ConnId, Frame)>,
    events_tx: async_channel::Sender<ConnEvent>,
}

impl Plugin for RecordingClient {
    type Face = ClientFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<ClientFace, SetupError> {
        let scope = key.child("inbound");
        let inbound = s.to_family_in::<Inbound>(scope.clone());
        let events = s.private_message::<ConnEvent>(key.child("events"));
        s.actor(forward_client_event, (events, funga_stroma::local(self.events_tx)));
        let client = s.add(
            WsClient {
                config: self.config,
                deliver: inbound,
                events: Some(events),
                memory: self.memory,
            },
            "cli",
        )?;
        let tx = self.frames_tx;
        s.for_each_serving(client.connections, &[&inbound], move |conn, _member, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            sub.actor(forward_client_frame, (frames, funga_stroma::local(tx.clone())));
            Ok(())
        });
        Ok(client)
    }
}

async fn forward_client_frame(m: In<Inbound>, tx: funga_stroma::Local<async_channel::Sender<(ConnId, Frame)>>) {
    let Inbound { conn, frame } = m.into_inner();
    let _ = tx.send((conn, frame)).await;
}

async fn forward_client_event(m: In<ConnEvent>, tx: funga_stroma::Local<async_channel::Sender<ConnEvent>>) {
    let _ = tx.send(m.into_inner()).await;
}

fn add_recording_client(
    rt: &Runtime,
    config: ClientConfig,
    memory: Option<MemoryNet>,
) -> (ClientFace, async_channel::Receiver<(ConnId, Frame)>) {
    let (face, frames_rx, _events_rx) = add_recording_client_with_events(rt, config, memory);
    (face, frames_rx)
}

fn add_recording_client_with_events(
    rt: &Runtime,
    config: ClientConfig,
    memory: Option<MemoryNet>,
) -> (
    ClientFace,
    async_channel::Receiver<(ConnId, Frame)>,
    async_channel::Receiver<ConnEvent>,
) {
    let (frames_tx, frames_rx) = async_channel::unbounded();
    let (events_tx, events_rx) = async_channel::unbounded();
    let (_, client) = rt
        .add(
            RecordingClient {
                config,
                memory,
                frames_tx,
                events_tx,
            },
            "rec-cli",
        )
        .expect("recording client");
    (client, frames_rx, events_rx)
}

fn wait_for_open(face: &ClientFace, expected: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if face.facts.get().ok().flatten().is_some_and(|f| f.open >= expected) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let open = face.facts.get().ok().flatten().map(|f| f.open);
    assert_eq!(
        open,
        Some(expected),
        "timed out waiting for {expected} open client connections"
    );
}

fn wait_for_members(face: &TransportFace, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while async_io::block_on(face.connections.range_values_limited(.., 100)).len() < expected {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {expected} connections of the server"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn conn_id_allocator_shared_and_tagged() {
    assert!(ConnIdAllocator::new().try_with_tag(4).is_none());

    let shared = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let a0 = ConnIdAllocator::shared(shared.clone()).try_with_tag(0).expect("tag 0");
    let a1 = ConnIdAllocator::shared(shared.clone()).try_with_tag(1).expect("tag 1");
    let a2 = ConnIdAllocator::shared(shared.clone()).try_with_tag(2).expect("tag 2");

    let id0 = a0.try_next().expect("id0");
    let id1 = a1.try_next().expect("id1");
    let id2 = a2.try_next().expect("id2");
    assert_eq!((ConnIdAllocator::tag_of(id0), ConnIdAllocator::seq_of(id0)), (0, 1));
    assert_eq!((ConnIdAllocator::tag_of(id1), ConnIdAllocator::seq_of(id1)), (1, 2));
    assert_eq!((ConnIdAllocator::tag_of(id2), ConnIdAllocator::seq_of(id2)), (2, 3));
    assert_ne!(id0, id1);
    assert_ne!(id1, id2);

    // Exhaustion check: never wraps around.
    let near_max = Arc::new(std::sync::atomic::AtomicU64::new(CONN_ID_SEQ_MASK));
    let ex = ConnIdAllocator::shared(near_max).try_with_tag(3).expect("tag 3");
    let last = ex.try_next().expect("last valid id");
    assert_eq!(ConnIdAllocator::tag_of(last), 3);
    assert_eq!(ConnIdAllocator::seq_of(last), CONN_ID_SEQ_MASK);
    assert!(ex.try_next().is_none(), "must refuse wraparound after CONN_ID_SEQ_MASK");

    // End-to-end across Transport (tag 0) and WsClient (tag 2) sharing one counter.
    let rt = Runtime::stepped(103);
    let net = MemoryNet::new();
    let counter = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let mut srv_cfg = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    srv_cfg.id_allocator = ConnIdAllocator::shared(counter.clone()).try_with_tag(0).expect("tag 0");
    let (_, srv_face) = rt.add(EchoServer { config: srv_cfg }, "srv").expect("srv");

    let mut cli_cfg = ClientConfig::new();
    cli_cfg.id_allocator = ConnIdAllocator::shared(counter).try_with_tag(2).expect("tag 2");
    let (cli_face, _) = add_recording_client(&rt, cli_cfg, Some(net));
    let cli_id = run(&rt, async move {
        cli_face
            .connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/tagged".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let _ = rt.run_until_settled(200_000);

    let srv_members = members(&rt, &srv_face);
    assert_eq!(srv_members.len(), 1);
    let srv_id = srv_members.first().expect("srv conn").0;
    assert_eq!(ConnIdAllocator::tag_of(cli_id), 2);
    assert_eq!(ConnIdAllocator::tag_of(srv_id), 0);
    assert_ne!(cli_id, srv_id);
}

#[test]
fn ws_client_memory_echo_and_slow_reader_high_water() {
    let rt = Runtime::stepped(104);
    let net = MemoryNet::new();
    let mut srv_cfg = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    srv_cfg.outbound_high_water = funga_armillaria::DEFAULT_HIGH_WATER;
    let (_, srv_face) = rt.add(EchoServer { config: srv_cfg }, "srv").expect("srv");

    let mut cli_cfg = ClientConfig::new();
    cli_cfg.outbound_high_water = 512 * 1024;
    let (cli_face, frames_rx, events_rx) = add_recording_client_with_events(&rt, cli_cfg, Some(net));

    // Reject wss:// fail-closed before dialing.
    let err = run(&rt, async move {
        cli_face
            .connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "wss://example.invalid/ws?password=s".into(),
            })
            .await
    })
    .expect("ask")
    .expect_err("wss must fail closed");
    assert!(err.contains("TLS") && !err.contains("password"), "{err}");

    let fast = run(&rt, async move {
        cli_face
            .connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/fast?password=secret".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let _ = rt.run_until_settled(200_000);

    // Stripped path on both client and server.
    let cli_members = run(
        &rt,
        async move { cli_face.connections.range_values_limited(.., 10).await },
    );
    assert_eq!(cli_members.first().expect("cli member").1.path, "/fast");
    assert_eq!(members(&rt, &srv_face).first().expect("srv member").1.path, "/fast");

    // Text and binary echo.
    let send = cli_face.send;
    run(&rt, async move {
        send.send(fast, Outbound::Frame(Frame::Text("hello".into())))
            .await
            .expect("send text");
        send.send(fast, Outbound::Frame(Frame::Binary(vec![1, 2, 3, 4])))
            .await
            .expect("send bin");
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(frames_rx.try_recv().ok(), Some((fast, Frame::Text("hello".into()))));
    assert_eq!(frames_rx.try_recv().ok(), Some((fast, Frame::Binary(vec![1, 2, 3, 4]))));
    assert!(matches!(events_rx.try_recv().ok(), Some(ConnEvent::Opened { conn }) if conn == fast));

    // Slow-reader high-water mark on client side: flood > 512 KiB at once on a second conn.
    let slow = run(&rt, async move {
        cli_face
            .connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/slow".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let _ = rt.run_until_settled(200_000);
    run(&rt, async move {
        for _ in 0..8 {
            let _ = send
                .send(slow, Outbound::Frame(Frame::Binary(vec![9u8; 256 * 1024])))
                .await;
        }
    });
    let _ = rt.run_until_settled(1_000_000);
    let f = cli_face.facts.get().expect("r").expect("p");
    assert_eq!(
        (f.closed_high_water, f.open),
        (1, 1),
        "slow outbound client ends at high water: {f:?}"
    );

    // Fast sibling still echoes.
    run(&rt, async move {
        send.send(fast, Outbound::Frame(Frame::Text("still ok".into())))
            .await
            .expect("send");
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(frames_rx.try_recv().ok(), Some((fast, Frame::Text("still ok".into()))));
}

#[test]
fn ws_client_tcp_echo_and_ping_pong_keepalive() {
    let rt = Runtime::builder().native_workers(2).build();
    let srv_cfg = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody);
    let (_, srv_face) = rt.add(EchoServer { config: srv_cfg }, "srv").expect("srv");
    let addr: std::net::SocketAddr = facts(&srv_face).listening.parse().expect("addr");

    let mut cli_cfg = ClientConfig::new();
    cli_cfg.ping_interval = Some(std::time::Duration::from_millis(30));
    let (cli_face, frames_rx, events_rx) = add_recording_client_with_events(&rt, cli_cfg, None);

    let conn_id = async_io::block_on(cli_face.connect.ask(Connect {
        target: DialTarget::Tcp { addr: addr.to_string() },
        uri: format!("ws://{addr}/ping?password=hidden"),
    }))
    .expect("ask")
    .expect("ok");
    wait_for_open(&cli_face, 1);
    // The client has the server's answer a moment before the server has written its member.
    wait_for_members(&srv_face, 1);

    let srv_m = async_io::block_on(srv_face.connections.range_values_limited(.., 10));
    assert_eq!(srv_m.first().expect("srv conn").1.path, "/ping");
    let cli_m = async_io::block_on(cli_face.connections.range_values_limited(.., 10));
    assert_eq!(cli_m.first().expect("cli conn").1.path, "/ping");

    // Verify protocol ping -> pong notification.
    let got_pong = async_io::block_on(futures_lite::future::or(
        async {
            while let Ok(ev) = events_rx.recv().await {
                if let ConnEvent::Pong { conn, payload } = ev
                    && conn == conn_id
                    && payload.len() == 8
                {
                    return true;
                }
            }
            false
        },
        async {
            async_io::Timer::after(std::time::Duration::from_secs(10)).await;
            false
        },
    ));
    assert!(got_pong, "expected WebSocket Pong event from keepalive ping");

    // Echo still works alongside pings.
    async_io::block_on(cli_face.send.send(conn_id, Outbound::Frame(Frame::Text("hi".into())))).expect("send");
    assert_eq!(
        frames_rx.recv_blocking().ok(),
        Some((conn_id, Frame::Text("hi".into())))
    );
    rt.shutdown();
}

#[test]
fn ws_client_writer_crash_sweep_isolates_siblings() {
    let (suspends, resumes) = client_crash_case(None);
    assert!(
        suspends >= 2,
        "expected multiple waits inside 4-pipe write, got {suspends}"
    );
    for kind in [AwaitPointKind::TaskSuspend, AwaitPointKind::TaskResume] {
        let n = if kind == AwaitPointKind::TaskSuspend {
            suspends
        } else {
            resumes
        };
        for nth in 1..=n {
            let _ = client_crash_case(Some((kind, nth)));
        }
    }
}

struct AckBigServer {
    config: TransportConfig,
}

impl Plugin for AckBigServer {
    type Face = TransportFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let scope = key.child("inbound");
        let inbound = s.to_family_in::<Inbound>(scope.clone());
        let transport = s.add(
            Transport {
                config: self.config,
                deliver: inbound,
            },
            "ws",
        )?;
        let send = transport.send;
        s.for_each_serving(transport.connections, &[&inbound], move |conn, _member, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            sub.actor(ack_big, (frames, send));
            Ok(())
        });
        Ok(transport)
    }
}

async fn ack_big(m: In<Inbound>, send: ToFamily<Outbound>) -> Result<(), CallError> {
    let Inbound { conn, frame } = m.into_inner();
    let reply = match frame {
        Frame::Binary(b) => Frame::Text(format!("ack:{}", b.len())),
        other => other,
    };
    send.try_send(conn, Outbound::Frame(reply))
}

fn client_crash_case(crash: Option<(AwaitPointKind, u64)>) -> (u64, u64) {
    let rt = Runtime::stepped(105);
    let net = MemoryNet::new();
    let srv_cfg = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    let (_, _srv_face) = rt.add(AckBigServer { config: srv_cfg }, "srv").expect("srv");
    let (cli_face, frames_rx) = add_recording_client(&rt, ClientConfig::new(), Some(net));

    let connect = cli_face.connect;
    let a = run(&rt, async move {
        connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/a".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let b = run(&rt, async move {
        connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/b".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let c = run(&rt, async move {
        connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/c".into(),
            })
            .await
    })
    .expect("ask")
    .expect("ok");
    let _ = rt.run_until_settled(200_000);

    let fired = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(parking_lot::Mutex::new((0u64, 0u64)));
    let (hook_fired, hook_seen) = (fired.clone(), seen.clone());
    // `AckBigServer` replies with a 10-byte text frame so only the client's 4-pipe write suspends.
    let armed = Arc::new(AtomicBool::new(false));
    let hook_armed = armed.clone();
    rt.set_await_hook(move |p| {
        if !hook_armed.load(Ordering::SeqCst) || !p.target.contains("write_out") || hook_fired.load(Ordering::SeqCst) {
            return CrashAction::Continue;
        }
        let mut s = hook_seen.lock();
        let count = if p.kind == AwaitPointKind::TaskSuspend {
            &mut s.0
        } else {
            &mut s.1
        };
        *count += 1;
        match crash {
            Some((kind, nth)) if kind == p.kind && nth == *count => {
                hook_fired.store(true, Ordering::SeqCst);
                CrashAction::Crash("deliberate client writer failure".into())
            }
            _ => CrashAction::Continue,
        }
    });

    armed.store(true, Ordering::SeqCst);
    let send = cli_face.send;
    let big_len = 4 * funga_armillaria::PIPE_CAPACITY;
    let big = vec![7u8; big_len];
    run(&rt, async move {
        let _ = send.send(b, Outbound::Frame(Frame::Binary(big))).await;
    });
    let _ = rt.run_until_settled(1_000_000);
    rt.clear_await_hook();

    let counted = *seen.lock();
    if crash.is_none() {
        assert_eq!(
            frames_rx.try_recv().ok(),
            Some((b, Frame::Text(format!("ack:{big_len}"))))
        );
        return counted;
    }

    assert!(fired.load(Ordering::SeqCst), "{crash:?}: writer never hit await point");
    let f = cli_face.facts.get().expect("r").expect("p");
    assert_eq!((f.writer_failures, f.open), (1, 2), "{crash:?}: {f:?}");

    // Siblings `a` and `c` stay alive and echo cleanly.
    run(&rt, async move {
        send.send(a, Outbound::Frame(Frame::Text("a ok".into())))
            .await
            .expect("a");
        send.send(c, Outbound::Frame(Frame::Text("c ok".into())))
            .await
            .expect("c");
    });
    let _ = rt.run_until_settled(200_000);
    let mut got = Vec::new();
    while let Ok(item) = frames_rx.try_recv() {
        got.push(item);
    }
    assert!(got.contains(&(a, Frame::Text("a ok".into()))), "{crash:?}: {got:?}");
    assert!(got.contains(&(c, Frame::Text("c ok".into()))), "{crash:?}: {got:?}");
    counted
}

#[test]
fn transport_and_client_buffered_bytes_track_live_queue_drain_and_close() {
    let rt = Runtime::stepped(120);
    let srv_net = MemoryNet::new();
    let srv_buffers = funga_armillaria::ConnBuffers::new();
    let cli_buffers = funga_armillaria::ConnBuffers::new();

    struct BufferedServer {
        config: TransportConfig,
        buffers: funga_armillaria::ConnBuffers,
    }
    impl Plugin for BufferedServer {
        type Face = TransportFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
            let scope = key.child("inbound");
            let inbound = s.to_family_in::<Inbound>(scope.clone());
            s.add(
                Transport {
                    config: self.config,
                    deliver: inbound,
                }
                .with_buffers(self.buffers),
                "ws",
            )
        }
    }

    struct BufferedClient {
        config: ClientConfig,
        memory: MemoryNet,
        buffers: funga_armillaria::ConnBuffers,
    }
    impl Plugin for BufferedClient {
        type Face = ClientFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<ClientFace, SetupError> {
            let scope = key.child("inbound");
            let inbound = s.to_family_in::<Inbound>(scope.clone());
            s.add(
                WsClient {
                    config: self.config,
                    deliver: inbound,
                    events: None,
                    memory: Some(self.memory),
                }
                .with_buffers(self.buffers),
                "cli",
            )
        }
    }

    let (_, srv_face) = rt
        .add(
            BufferedServer {
                config: TransportConfig::new(Listen::Memory(srv_net.clone()), Who::Everybody),
                buffers: srv_buffers.clone(),
            },
            "buf-srv",
        )
        .expect("buf-srv");

    assert_eq!(srv_buffers.buffered_bytes(999), None);

    // Server side: raw MemoryStream client that pauses reading.
    let mut peer = connect(&rt, &srv_net, "/ws");
    let _ = rt.run_until_settled(200_000);
    let srv_conn = members(&rt, &srv_face)[0].0;
    assert_eq!(srv_buffers.buffered_bytes(srv_conn), Some(0));

    let frame_bytes = 128 * 1024;
    let frame_count = 4usize;
    let send = srv_face.send;
    run(&rt, async move {
        for _ in 0..frame_count {
            send.send(srv_conn, Outbound::Frame(Frame::Binary(vec![0x5a; frame_bytes])))
                .await
                .expect("queue");
        }
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(
        srv_buffers.buffered_bytes(srv_conn),
        Some(frame_count * frame_bytes),
        "queued plus in-flight bytes must match while peer stops reading"
    );
    assert_eq!(facts(&srv_face).closed_high_water, 0);

    // Each frame is larger than the pipe, so reading just the first
    // cannot also finish the second. Check the inclusive boundary and
    // a stricter waiter on the same live connection.
    use std::task::{Context, Poll, Wake, Waker};
    struct Woken(AtomicBool);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let threshold = (frame_count - 1) * frame_bytes;
    let reached = Arc::new(Woken(AtomicBool::new(false)));
    let waker = Waker::from(reached.clone());
    let mut cx = Context::from_waker(&waker);
    let mut at = std::pin::pin!(srv_buffers.drained_to(srv_conn, threshold));
    let mut below = std::pin::pin!(srv_buffers.drained_to(srv_conn, threshold - 1));
    let mut other = Context::from_waker(Waker::noop());
    assert_eq!(at.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(below.as_mut().poll(&mut other), Poll::Pending);

    for frame in 0..frame_count {
        peer = run(&rt, async move {
            let Some(Message::Binary(bytes)) = next_data(&mut peer).await else {
                panic!("expected binary frame {frame}");
            };
            assert_eq!(bytes.len(), frame_bytes);
            peer
        });
        rt.run_until_settled(200_000);
        if frame == 0 {
            assert_eq!(srv_buffers.buffered_bytes(srv_conn), Some(threshold));
            assert!(reached.0.load(Ordering::SeqCst), "live drain did not wake");
            assert_eq!(at.as_mut().poll(&mut cx), Poll::Ready(true));
            assert_eq!(below.as_mut().poll(&mut other), Poll::Pending);
        }
    }
    assert_eq!(srv_buffers.buffered_bytes(srv_conn), Some(0));
    assert_eq!(below.as_mut().poll(&mut other), Poll::Ready(true));

    // Closing the connection transitions buffered_bytes to None.
    run(&rt, async move {
        let _ = peer.close(None).await;
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(srv_buffers.buffered_bytes(srv_conn), None);

    // Client side: WsClient::with_buffers against a separate MemoryNet peer that pauses reading.
    let cli_net = MemoryNet::new();
    let (_, cli_face) = rt
        .add(
            BufferedClient {
                config: ClientConfig::new(),
                memory: cli_net.clone(),
                buffers: cli_buffers.clone(),
            },
            "buf-cli",
        )
        .expect("buf-cli");
    assert_eq!(cli_buffers.buffered_bytes(999), None);

    let cli_connect = cli_face.connect;
    let (cli_conn, mut cli_peer) = run(&rt, async move {
        let cli_conn = cli_connect
            .ask(Connect {
                target: DialTarget::Memory,
                uri: "ws://memory/cli".into(),
            })
            .await
            .expect("ask")
            .expect("connect");
        let server_stream = cli_net.accept().await;
        let server_ws = async_tungstenite::accept_async(server_stream).await.expect("accept");
        (cli_conn, server_ws)
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(cli_buffers.buffered_bytes(cli_conn), Some(0));

    let cli_send = cli_face.send;
    run(&rt, async move {
        for _ in 0..frame_count {
            cli_send
                .send(cli_conn, Outbound::Frame(Frame::Binary(vec![0x3c; frame_bytes])))
                .await
                .expect("cli queue");
        }
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(
        cli_buffers.buffered_bytes(cli_conn),
        Some(frame_count * frame_bytes),
        "WsClient queued bytes must reflect live backpressure"
    );

    // Drain on the peer side -> buffered_bytes drops back to Some(0).
    let (cli_peer, cli_received) = run(&rt, async move {
        let mut got = 0usize;
        for _ in 0..frame_count {
            if let Some(Message::Binary(b)) = next_data(&mut cli_peer).await {
                got += b.len();
            }
        }
        (cli_peer, got)
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(cli_received, frame_count * frame_bytes);
    assert_eq!(cli_buffers.buffered_bytes(cli_conn), Some(0));

    // Terminate client connection -> None.
    run(&rt, async move {
        let _ = cli_send.send(cli_conn, Outbound::Terminate).await;
    });
    let _ = rt.run_until_settled(200_000);
    assert_eq!(cli_buffers.buffered_bytes(cli_conn), None);
    drop(cli_peer);
}

#[test]
fn the_last_look_is_behind_every_queue() {
    let rt = Runtime::stepped(103);
    let net = MemoryNet::new();
    let refused = Arc::new(AtomicBool::new(false));
    let seen = refused.clone();
    let mut config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    config.last_look = Some(funga_armillaria::LastLook::new(move |_, frame| match frame {
        Frame::Binary(_) if seen.load(Ordering::SeqCst) => None,
        Frame::Text(t) if t == "put another here" => Some(Frame::Text("another".into())),
        frame => Some(frame),
    }));
    let (_, face) = rt.add(EchoServer { config }, "echo").expect("echo server");
    // It asks for 4 MiB and reads nothing of it until they are refused.
    let slow = connect(&rt, &net, "/slow");
    let slow = run(&rt, async move {
        let mut slow = slow;
        slow.send(Message::text("flood 512 8192")).await.expect("send");
        slow
    });
    let _ = rt.run_until_settled(1_000_000);
    refused.store(true, Ordering::SeqCst);
    let (_slow, heard, last) = run(&rt, async move {
        let mut slow = slow;
        slow.send(Message::text("put another here")).await.expect("send");
        let mut heard = 0;
        loop {
            match next_data(&mut slow).await {
                Some(Message::Binary(_)) => heard += 1,
                other => return (slow, heard, other),
            }
        }
    });
    assert_eq!(last, Some(Message::text("another")), "what follows still comes");
    assert!(
        heard <= funga_armillaria::PIPE_CAPACITY / 8192 + 1,
        "{heard} frames of 512 left: more than the pipe held, and the one that was being written"
    );
    let _ = rt.run_until_settled(100_000);
    assert_eq!(facts(&face).open, 1);
}

// Last frames of a connection

/// Takes its time over each frame, in a child of the connection's member, as consumers do.
struct SlowConsumer {
    config: TransportConfig,
    received: ReceivedLog,
}

impl Plugin for SlowConsumer {
    type Face = TransportFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let scope = key.child("inbound");
        let deliver = s.to_family_in::<Inbound>(scope.clone());
        let transport = s.add(
            Transport {
                config: self.config,
                deliver,
            },
            "ws",
        )?;
        let received = self.received;
        s.for_each_serving(transport.connections, &[&deliver], move |conn, _member, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            let received = received.clone();
            sub.actor(
                move |m: In<Inbound>| {
                    let received = received.clone();
                    async move {
                        let _ = funga_stroma::sleep(std::time::Duration::from_millis(5)).await;
                        let Inbound { conn, frame } = m.into_inner();
                        received.lock().push((conn, frame));
                    }
                },
                frames,
            );
            Ok(())
        });
        Ok(transport)
    }
}

/// What a peer says right before it closes is dealt with before the connection's member goes, and
/// the consumer's child with it: more frames than fit in its queue, then a close at once.
#[test]
fn frames_sent_right_before_the_close_reach_a_slow_consumer() {
    let rt = Runtime::builder().module_workers(2).build();
    let received: ReceivedLog = Arc::default();
    let net = MemoryNet::new();
    let config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    let (_, face) = rt
        .add(
            SlowConsumer {
                config,
                received: received.clone(),
            },
            "slow",
        )
        .expect("server");
    let texts: Vec<String> = (0..150).map(|i| format!("frame {i}")).collect();
    for (idx, close) in [true, false].into_iter().enumerate() {
        let expected_accepted = (idx + 1) as u64;
        received.lock().clear();
        let (stream, to_send) = (net.connect(), texts.clone());
        rt.block_on(async move {
            let (mut ws, _) = async_tungstenite::client_async("ws://memory/slow", stream)
                .await
                .expect("handshake");
            for t in to_send {
                ws.send(Message::text(t)).await.expect("send");
            }
            if close {
                ws.close(None).await.expect("close");
            }
        })
        .expect("client");
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while facts(&face).open > 0 || facts(&face).accepted < expected_accepted {
            assert!(std::time::Instant::now() < end, "the member stays: {:?}", facts(&face));
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let got: Vec<String> = received
            .lock()
            .iter()
            .map(|(_, f)| match f {
                Frame::Text(t) => t.clone(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(got, texts, "closed properly: {close}");
    }
    rt.shutdown();
}

/// A host that is dialled by its name: the server hears that name, and one that nobody knows is told apart from one that does not answer.
#[test]
fn ws_client_dials_a_host_by_its_name() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_, srv_face) = rt
        .add(
            EchoServer {
                config: TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")), Who::Everybody),
            },
            "srv",
        )
        .expect("srv");
    let port = facts(&srv_face)
        .listening
        .parse::<std::net::SocketAddr>()
        .expect("addr")
        .port();
    let mut cfg = ClientConfig::new();
    cfg.handshake_timeout = std::time::Duration::from_secs(60);
    let (cli_face, frames_rx, events_rx) = add_recording_client_with_events(&rt, cfg, None);
    let dial = |host: &str, port: u16| {
        let connect = Connect {
            target: DialTarget::Host {
                host: host.to_owned(),
                port,
            },
            uri: format!("ws://{host}:{port}/ws"),
        };
        async_io::block_on(cli_face.connect.ask(connect))
            .expect("ask")
            .expect("ok")
    };
    let conn = dial("localhost", port);
    wait_for_open(&cli_face, 1);
    async_io::block_on(cli_face.send.send(conn, Outbound::Frame(Frame::Text("hi".into())))).expect("send");
    assert_eq!(
        frames_rx.recv_blocking().expect("echo"),
        (conn, Frame::Text("hi".into()))
    );

    // What it says of itself is the name, also where the address is another one.
    let hears = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let at = hears.local_addr().expect("addr").port();
    dial("localhost", at);
    let mut head = [0u8; 512];
    let read = std::io::Read::read(&mut hears.accept().expect("accept").0, &mut head).expect("read");
    let head = String::from_utf8_lossy(&head[..read]).to_lowercase();
    assert!(head.contains(&format!("host: localhost:{at}\r\n")), "{head}");
    drop(hears);

    let why = |conn: ConnId| loop {
        if let ConnEvent::Ended { conn: ended, why } = events_rx.recv_blocking().expect("event")
            && ended == conn
        {
            return why;
        }
    };
    let nobody = dial("no-such-host.invalid", 1);
    assert!(matches!(why(nobody), EndReason::HostNotFound(_)));
    let silent = dial("localhost", at);
    assert!(matches!(why(silent), EndReason::Handshake(_)));
    rt.shutdown();
}

#[cfg(feature = "faults")]
#[test]
fn fault_sweep_memory_echo_with_a_late_frame_answer() {
    use funga_stroma::faults::{Fault, Plan, sweep};
    let plan = Plan::default().once("transport/Inbound@2", Fault::Answer(Duration::from_millis(20)));
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(4, |s| s.parse().unwrap()),
        [plan],
        |rt| {
            let (net, _) = memory_server(rt, funga_armillaria::DEFAULT_HIGH_WATER);
            let client = connect(rt, &net, "/ws");
            let client = echo_ok(rt, client, "one");
            let client = echo_ok(rt, client, "two");
            assert_eq!(rt.fault_report().hits.len(), 1);
            drop(client);
            rt.advance_by(Duration::from_millis(100), 10000);
            Ok(())
        },
    )
    .unwrap();
}

#[cfg(feature = "faults")]
#[test]
fn fault_sweep_first_frame_is_not_lost_if_admission_races_the_room_check() {
    use funga_stroma::faults::{Fault, Plan, sweep};
    sweep(0..1, [Plan::default().once("transport/Inbound@2", Fault::Full)], |rt| {
        let (net, _) = memory_server(rt, funga_armillaria::DEFAULT_HIGH_WATER);
        let mut client = connect(rt, &net, "/ws");
        let got = run(rt, async move {
            client.send(Message::text("first")).await.unwrap();
            client.send(Message::text("second")).await.unwrap();
            next_data(&mut client).await
        });
        assert_eq!(rt.fault_report().hits.len(), 1);
        assert_eq!(got, Some(Message::text("first")));
        Ok(())
    })
    .unwrap();
}

#[test]
fn last_look_panic_closes_connection_and_clears_buffer() {
    use funga_armillaria::{ConnBuffers, LastLook};
    let rt = Runtime::stepped(77);
    let net = MemoryNet::new();
    let buffers = ConnBuffers::new();
    let mut config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
    config.last_look = Some(LastLook::new(|_conn, frame| {
        if matches!(&frame, Frame::Text(t) if t == "boom") {
            panic!("user last_look panicked");
        }
        Some(frame)
    }));
    struct ServerWithBuffers {
        config: TransportConfig,
        buffers: ConnBuffers,
    }
    impl Plugin for ServerWithBuffers {
        type Face = TransportFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
            let scope = key.child("inbound");
            let deliver = s.to_family_in::<Inbound>(scope.clone());
            let transport = s.add(
                Transport {
                    config: self.config,
                    deliver,
                }
                .with_buffers(self.buffers),
                "ws",
            )?;
            s.for_each_serving(transport.connections, &[&deliver], move |conn, _m, sub| {
                let frames = sub.message_in::<Inbound>(scope.clone(), conn);
                sub.actor(|_: In<Inbound>| (), frames);
                Ok(())
            });
            Ok(transport)
        }
    }
    let (_h, face) = rt
        .add(
            ServerWithBuffers {
                config,
                buffers: buffers.clone(),
            },
            "srv",
        )
        .expect("server");

    let mut client = connect(&rt, &net, "/ws");
    let _ = rt.run_until_settled(100_000);
    let conn = 1u64;
    assert_eq!(face.facts.get().unwrap().unwrap().open, 1);

    face.send
        .try_send(conn, Outbound::Frame(Frame::Text("boom".into())))
        .unwrap();
    face.send
        .try_send(conn, Outbound::Frame(Frame::Text("after".into())))
        .unwrap();
    let _ = rt.run_until_settled(100_000);

    // The connection must be closed with WriterFailed, buffer cleared, and drained_to unblocked.
    assert_eq!(buffers.buffered_bytes(conn), None);
    let f = face.facts.get().unwrap().unwrap();
    assert_eq!(f.open, 0, "connection stayed open after last_look panic: {f:?}");
    assert_eq!(f.writer_failures, 1, "expected writer_failures == 1: {f:?}");
    let buf_wait = buffers.clone();
    run(&rt, async move { buf_wait.drained_to(conn, 0).await });
    let closed = run(&rt, async move { client.next().await });
    assert!(
        matches!(closed, None | Some(Err(_)))
            || matches!(
                closed,
                Some(Ok(Message::Close(Some(ref cf)))) if u16::from(cf.code) == CLOSE_WRITER_FAILED
            ),
        "expected close 1011 or EOF after last_look panic, got {closed:?}"
    );
}

#[cfg(feature = "faults")]
#[test]
fn rejected_open_keeps_the_first_connection_usable() {
    use funga_stroma::faults::{Fault, Plan};
    for fault in [Fault::Panic, Fault::Fail] {
        let rt = Runtime::stepped(81);
        let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
        let plan = Plan::default().nth("transport/Opened@1", fault, 2);
        let report = rt
            .fault_case(plan, || {
                let first = connect(&rt, &net, "/c1");
                rt.run_until_settled(100_000);
                assert_eq!(facts(&face).open, 1);
                // A rejected registration can close the socket before the client reads the handshake.
                let stream = net.connect();
                let _second = run(&rt, async move {
                    async_tungstenite::client_async("ws://memory/c2", stream).await
                });
                rt.run_until_settled(100_000);
                assert_eq!(facts(&face).open, 1);
                assert_eq!(facts(&face).accepted, 1);
                assert_eq!(facts(&face).io_errors, 0);
                assert!(rt.family_get(face.connections, 1u64).is_some());
                assert!(rt.family_get(face.connections, 2u64).is_none());
                let mut client = echo_ok(&rt, first, "still live");
                run(&rt, async move { client.close(None).await.unwrap() });
                rt.run_until_settled(100_000);
                assert_eq!(facts(&face).open, 0);
                assert_eq!(facts(&face).closed_by_peer, 1);
                assert!(rt.family_get(face.connections, 1u64).is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(report.hits.len(), 1);
    }
}

#[cfg(feature = "faults")]
#[test]
fn failed_end_is_retried_without_closing_the_next_connection() {
    use funga_stroma::faults::{Fault, Plan};
    for fault in [Fault::Panic, Fault::Fail] {
        let rt = Runtime::stepped(83);
        let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
        let mut first = connect(&rt, &net, "/same");
        rt.run_until_settled(100_000);
        let plan = Plan::default().once("transport/Ended@1", fault).expect(
            funga_stroma::faults::Issue::Unanswered,
            "transport/Ended@1",
            1,
        );
        let report = rt
            .fault_case(plan, || {
                run(&rt, async move { first.close(None).await.unwrap() });
                let mut second = connect(&rt, &net, "/same");
                rt.advance_by(Duration::from_secs(1), 100_000);
                assert_eq!(facts(&face).open, 1);
                assert_eq!(facts(&face).closed_by_peer, 1);
                assert!(rt.family_get(face.connections, 1u64).is_none());
                assert!(rt.family_get(face.connections, 2u64).is_some());
                run(&rt, async move { second.close(None).await.unwrap() });
                rt.run_until_settled(100_000);
                assert_eq!(facts(&face).open, 0);
                assert_eq!(facts(&face).closed_by_peer, 2);
                Ok(())
            })
            .unwrap();
        assert_eq!(report.hits.len(), 1);
    }
}

#[cfg(feature = "faults")]
#[test]
fn rolled_back_connect_never_dials() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(84);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
    let (client, _events) = add_recording_client(&rt, ClientConfig::new(), Some(net));
    let plan = Plan::default().once("transport/Connect@1", Fault::Fail);
    rt.fault_case(plan, || {
        assert!(
            run(
                &rt,
                client.connect.ask(Connect {
                    target: DialTarget::Memory,
                    uri: "ws://memory/c".into()
                })
            )
            .is_err()
        );
        rt.run_until_settled(100_000);
        assert_eq!(facts(&face).accepted, 0);
        Ok(())
    })
    .unwrap();
}

#[cfg(feature = "faults")]
#[test]
fn rolled_back_outbound_does_not_take_the_next_wake() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(85);
    let (net, face) = memory_server(&rt, funga_armillaria::DEFAULT_HIGH_WATER);
    let mut client = connect(&rt, &net, "/out");
    rt.run_until_settled(100_000);
    let plan = Plan::default().once("transport/Outbound@3", Fault::Fail);
    rt.fault_case(plan, || {
        let send = |s: &str| run(&rt, face.send.ask(1u64, Outbound::Frame(Frame::Text(s.into()))));
        assert!(send("rejected").is_err());
        send("kept").unwrap();
        rt.run_until_settled(100_000);
        assert_eq!(
            run(&rt, async move { next_data(&mut client).await }),
            Some(Message::text("kept"))
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn failed_write_does_not_wake_drained_to_as_open() {
    use funga_armillaria::ConnBuffers;
    use std::task::{Context, Poll, Wake, Waker};

    struct ProbeWaker {
        buffers: ConnBuffers,
        conn: ConnId,
        observed: parking_lot::Mutex<Vec<Option<usize>>>,
    }
    impl Wake for ProbeWaker {
        fn wake(self: Arc<Self>) {
            self.observed.lock().push(self.buffers.buffered_bytes(self.conn));
        }
    }

    struct BufferedServer {
        config: TransportConfig,
        buffers: ConnBuffers,
    }
    impl Plugin for BufferedServer {
        type Face = TransportFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
            let scope = key.child("in");
            let deliver = s.to_family_in::<Inbound>(scope.clone());
            let face = s.add(
                Transport {
                    config: self.config,
                    deliver,
                }
                .with_buffers(self.buffers),
                "ws",
            )?;
            s.for_each_serving(face.connections, &[&deliver], move |conn, _, sub| {
                let frames = sub.message_in::<Inbound>(scope.clone(), conn);
                sub.actor(|_: In<Inbound>| {}, frames);
                Ok(())
            });
            Ok(face)
        }
    }

    for seed in 1..=16u64 {
        let rt = Runtime::stepped(seed);
        let net = MemoryNet::new();
        let buffers = ConnBuffers::new();
        let (_h, face) = rt
            .add(
                BufferedServer {
                    config: TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody),
                    buffers: buffers.clone(),
                },
                "srv",
            )
            .expect("server");
        let client = connect(&rt, &net, "/ws");
        rt.run_until_settled(10_000);
        let conn = rt.family_keys(face.connections)[0];
        let b_open = buffers.clone();
        assert!(
            rt.block_on(async move { b_open.drained_to(conn, 0).await })
                .expect("open conn"),
            "seed {seed}: drained_to must return true when open connection is drained"
        );

        // Send a frame larger than MemoryNet's 64 KiB PIPE_CAPACITY so `sink.send` stalls mid-write.
        let big = vec![0xAB; funga_armillaria::PIPE_CAPACITY * 2];
        rt.block_on(face.send.ask(conn, Outbound::Frame(Frame::Binary(big))))
            .expect("block_on")
            .expect("send");
        rt.run_until_settled(10_000);
        assert!(
            buffers.buffered_bytes(conn).is_some_and(|n| n > 0),
            "write must be stalled in flight"
        );

        // Register a waker on `drained_to(conn, 0)` that snapshots `buffered_bytes(conn)` at wakeup.
        let probe = Arc::new(ProbeWaker {
            buffers: buffers.clone(),
            conn,
            observed: parking_lot::Mutex::new(Vec::new()),
        });
        let waker = Waker::from(probe.clone());
        let mut cx = Context::from_waker(&waker);
        let mut drained = std::pin::pin!(buffers.drained_to(conn, 0));
        assert!(matches!(drained.as_mut().poll(&mut cx), Poll::Pending));

        // Abruptly drop the peer so `sink.send` fails with Io error instead of succeeding.
        drop(client);
        rt.run_until_settled(10_000);

        let seen = probe.observed.lock().clone();
        assert!(
            !seen.is_empty(),
            "seed {seed}: drained_to waker must fire on write error"
        );
        assert_eq!(
            seen,
            vec![None],
            "seed {seed}: failed write must mark connection ended before waking drained_to, never Some(0)"
        );
        assert_eq!(
            drained.as_mut().poll(&mut cx),
            Poll::Ready(false),
            "seed {seed}: drained_to must resolve to false when connection ended on write error"
        );
        let b_unknown = buffers.clone();
        assert!(
            !rt.block_on(async move { b_unknown.drained_to(999_999, 0).await })
                .expect("unknown conn"),
            "seed {seed}: drained_to must return false for unknown connection"
        );
    }
}

#[test]
fn transport_with_events_reports_opened_and_ended() {
    use funga_armillaria::ConnBuffers;

    struct EventedServer {
        config: TransportConfig,
        with_buffers: bool,
        log: Arc<parking_lot::Mutex<Vec<ConnEvent>>>,
    }
    impl Plugin for EventedServer {
        type Face = TransportFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
            let scope = key.child("in");
            let deliver = s.to_family_in::<Inbound>(scope.clone());
            let events = s.private_message::<ConnEvent>(key.child("events"));
            let log = self.log;
            s.actor(
                move |m: In<ConnEvent>| {
                    log.lock().push(m.into_inner());
                },
                events,
            );
            let t = Transport {
                config: self.config,
                deliver,
            };
            let face = if self.with_buffers {
                s.add(t.with_buffers(ConnBuffers::new()).with_events(events), "ws")?
            } else {
                s.add(t.with_events(events), "ws")?
            };
            s.for_each_serving(face.connections, &[&deliver], move |conn, _, sub| {
                let frames = sub.message_in::<Inbound>(scope.clone(), conn);
                sub.actor(|_: In<Inbound>| {}, frames);
                Ok(())
            });
            Ok(face)
        }
    }

    for with_buffers in [false, true] {
        let rt = Runtime::stepped(7);
        let net = MemoryNet::new();
        let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (_h, face) = rt
            .add(
                EventedServer {
                    config: TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody),
                    with_buffers,
                    log: log.clone(),
                },
                "srv",
            )
            .expect("server");
        let client = connect(&rt, &net, "/ws");
        rt.run_until_settled(10_000);
        let conn = rt.family_keys(face.connections)[0];
        assert!(
            log.lock()
                .iter()
                .any(|e| matches!(e, ConnEvent::Opened { conn: c } if *c == conn)),
            "with_buffers={with_buffers}: missing Opened"
        );
        drop(client);
        rt.run_until_settled(10_000);
        assert!(
            log.lock()
                .iter()
                .any(|e| matches!(e, ConnEvent::Ended { conn: c, .. } if *c == conn)),
            "with_buffers={with_buffers}: missing Ended"
        );
    }
}
