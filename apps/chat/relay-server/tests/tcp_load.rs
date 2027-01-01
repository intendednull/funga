//! Real-TCP integration tests for `chat-relay-server`:
//! 1. A slow TCP reader that stops draining its kernel receive buffer never stalls fast peers.
//! 2. 200 concurrent WebSocket connections connect, exchange frames, and tear down cleanly.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use async_io::Async;
use async_tungstenite::WebSocketStream;
use async_tungstenite::tungstenite::Message;
use chat_proto::{Envelope, FrameClass, PROTOCOL_VERSION};
use chat_relay_server::{QueueCaps, RelayCounters, RelayServer, RelayServerConfig, RelayServerFace, RelayStats};
use chat_wire::WireMsg;
use funga_armillaria::Listen;
use funga_stroma::{Codec, Runtime};
use futures_util::StreamExt;
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

type TcpWs = WebSocketStream<Async<TcpStream>>;

fn make_frame(room: &str, src: &str, dst: &str, class: FrameClass, seq: u64, size: usize) -> Envelope {
    let mut body = vec![0xABu8; size.max(8)];
    body[..8].copy_from_slice(&seq.to_be_bytes());
    Envelope {
        v: PROTOCOL_VERSION,
        room: room.into(),
        src: src.into(),
        dst: dst.into(),
        class,
        sealed_body: body,
    }
}

fn seq_of(env: &Envelope) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&env.sealed_body[..8]);
    u64::from_be_bytes(b)
}

async fn connect_tcp_peer(addr: SocketAddr, room: &str, peer: &str) -> TcpWs {
    let stream = Async::<TcpStream>::connect(addr).await.expect("tcp connect");
    let _ = stream.get_ref().set_nodelay(true);
    let url = format!("ws://{addr}/");
    let (mut ws, _) = async_tungstenite::client_async(url, stream)
        .await
        .expect("ws handshake");
    let hello = WireMsg::Hello {
        room: room.into(),
        peer: peer.into(),
    }
    .to_bytes();
    ws.send(Message::binary(hello)).await.expect("send hello");
    ws
}

async fn recv_frame(ws: &mut TcpWs) -> Option<Envelope> {
    loop {
        match ws.next().await {
            Some(Ok(Message::Binary(b))) => match WireMsg::from_bytes(&b).expect("decode wire") {
                WireMsg::Frame(env) => return Some(env),
                WireMsg::Hello { .. } => continue,
            },
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
            _ => return None,
        }
    }
}

fn query_stats(rt: &Runtime, face: &RelayServerFace) -> RelayCounters {
    rt.block_on(face.stats.ask(RelayStats))
        .expect("block_on stats")
        .expect("stats ask")
}

fn wait_for_conns(rt: &Runtime, face: &RelayServerFace, want: u64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let st = query_stats(rt, face);
        if st.connections == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {want} connections; got {st:?}"
        );
        std::thread::sleep(Duration::from_millis(15));
    }
}

#[test]
fn real_tcp_slow_reader_does_not_stall_fast_pair() {
    let rt = Runtime::builder().native_workers(2).build();
    let mut cfg = RelayServerConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")));
    cfg.caps = QueueCaps { qr: 8, qd: 4, qb: 4 };
    let (_h, face) = rt.add(RelayServer { config: cfg }, "relay-server").expect("mount");
    let addr: SocketAddr = face
        .facts
        .get()
        .expect("facts")
        .expect("present")
        .listening
        .parse()
        .expect("parse listening addr");

    futures_lite::future::block_on(async {
        let mut flood = connect_tcp_peer(addr, "r1", "Flood").await;
        let _slow = connect_tcp_peer(addr, "r1", "Slow").await;
        let mut fast_a = connect_tcp_peer(addr, "r1", "FastA").await;
        let mut fast_b = connect_tcp_peer(addr, "r1", "FastB").await;
        wait_for_conns(&rt, &face, 4, Duration::from_secs(5));

        // Flood Slow with 128 KiB Bulk frames while Slow never calls read().
        for i in 0..80u64 {
            let env = make_frame("r1", "Flood", "Slow", FrameClass::Bulk, i, 65_536);
            if flood
                .send(Message::binary(WireMsg::Frame(env).to_bytes()))
                .await
                .is_err()
            {
                break;
            }
        }

        // FastA -> FastB must complete 100 round-trips promptly despite Slow being stalled.
        let t0 = Instant::now();
        for i in 1..=100u64 {
            let env = make_frame("r1", "FastA", "FastB", FrameClass::Rel, i, 128);
            fast_a
                .send(Message::binary(WireMsg::Frame(env).to_bytes()))
                .await
                .expect("send fast");
            let got = recv_frame(&mut fast_b).await.expect("recv fast");
            assert_eq!(seq_of(&got), i);
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "fast pair stalled behind slow reader: {:?}",
            t0.elapsed()
        );
    });

    let st = query_stats(&rt, &face);
    assert_eq!(st.queue_dropped_rel, 0);
    assert_eq!(st.queue_dropped_bulk, 0);
    rt.shutdown();
}

#[test]
fn real_tcp_two_hundred_concurrent_ws_connections() {
    const N: usize = 200;
    let rt = Runtime::builder().native_workers(2).build();
    let cfg = RelayServerConfig::new(Listen::Tcp("127.0.0.1:0".parse().expect("addr")));
    let (_h, face) = rt.add(RelayServer { config: cfg }, "relay-server").expect("mount");
    let addr: SocketAddr = face
        .facts
        .get()
        .expect("facts")
        .expect("present")
        .listening
        .parse()
        .expect("parse listening addr");

    futures_lite::future::block_on(async {
        let mut clients = Vec::with_capacity(N);
        for i in 0..N {
            let room = format!("room-{}", i / 2);
            let peer = format!("p-{}", i % 2);
            clients.push(connect_tcp_peer(addr, &room, &peer).await);
        }
        wait_for_conns(&rt, &face, N as u64, Duration::from_secs(10));

        // Each even client sends a frame to its odd partner in the same room.
        for pair in 0..(N / 2) {
            let room = format!("room-{pair}");
            let env = make_frame(&room, "p-0", "p-1", FrameClass::Rel, pair as u64, 64);
            clients[pair * 2]
                .send(Message::binary(WireMsg::Frame(env).to_bytes()))
                .await
                .expect("send pair");
        }
        for pair in 0..(N / 2) {
            let got = recv_frame(&mut clients[pair * 2 + 1]).await.expect("partner recv");
            assert_eq!(seq_of(&got), pair as u64);
        }

        drop(clients);
        wait_for_conns(&rt, &face, 0, Duration::from_secs(10));
    });

    let st = query_stats(&rt, &face);
    assert_eq!(st.accepted, N as u64);
    assert_eq!(st.forwarded, (N / 2) as u64);
    assert_eq!(st.written, (N / 2) as u64);
    assert_eq!(st.connections, 0);
    rt.shutdown();
}

#[ignore = "manual benchmark comparing two chat-relay-server binaries via RELAY_BENCH_BIN"]
#[test]
fn bench_relay_binary() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    let bin = std::env::var("RELAY_BENCH_BIN").expect("set RELAY_BENCH_BIN");
    let mut child = Command::new(&bin)
        .args(["--listen", "127.0.0.1:0", "--qr", "8192", "--qd", "64", "--qb", "64"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn bench relay");
    let pid = child.id();
    let mut stdin = child.stdin.take().expect("stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));
    let mut first = String::new();
    stdout.read_line(&mut first).expect("listening line");
    let v: serde_json::Value = serde_json::from_str(&first).expect("json");
    let addr: SocketAddr = v["listening"].as_str().expect("addr").parse().expect("parse");

    let rss_kib = || -> u64 {
        let Ok(txt) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
            return 0;
        };
        for line in txt.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                return rest.split_whitespace().next().and_then(|n| n.parse().ok()).unwrap_or(0);
            }
        }
        0
    };

    let query_stats = |stdin: &mut std::process::ChildStdin,
                       stdout: &mut BufReader<std::process::ChildStdout>|
     -> serde_json::Value {
        writeln!(stdin, "{{\"op\":\"stats\"}}").expect("write stats");
        stdin.flush().expect("flush stats");
        let mut line = String::new();
        stdout.read_line(&mut line).expect("read stats");
        serde_json::from_str(&line).expect("parse stats")
    };

    let rss_idle = rss_kib();

    // 0. Ping-pong delay: 500 back-and-forth 128-byte frames on 1 pair (one-way hop = RTT / 2).
    const PING_PONG: usize = 500;
    let (p50_us, p99_us) = futures_lite::future::block_on(async {
        let mut ws_a = connect_tcp_peer(addr, "delay", "A").await;
        let mut ws_b = connect_tcp_peer(addr, "delay", "B").await;
        while query_stats(&mut stdin, &mut stdout)["connections"]
            .as_u64()
            .unwrap_or(0)
            < 2
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut samples_us = Vec::with_capacity(PING_PONG);
        for i in 0..PING_PONG as u64 {
            let t0 = Instant::now();
            let ab = make_frame("delay", "A", "B", FrameClass::Rel, i, 128);
            ws_a.send(Message::binary(WireMsg::Frame(ab).to_bytes()))
                .await
                .expect("ping A->B");
            let _ = recv_frame(&mut ws_b).await.expect("pong recv B");
            let ba = make_frame("delay", "B", "A", FrameClass::Rel, i, 128);
            ws_b.send(Message::binary(WireMsg::Frame(ba).to_bytes()))
                .await
                .expect("ping B->A");
            let _ = recv_frame(&mut ws_a).await.expect("pong recv A");
            samples_us.push(t0.elapsed().as_micros() as u64 / 2);
        }
        samples_us.sort_unstable();
        (samples_us[PING_PONG / 2], samples_us[(PING_PONG * 99) / 100])
    });
    while query_stats(&mut stdin, &mut stdout)["connections"]
        .as_u64()
        .unwrap_or(0)
        > 0
    {
        std::thread::sleep(Duration::from_millis(5));
    }

    // 1. Single pair, 5,000 small frames pipelined concurrently (two OS threads for real full-duplex).
    const ONE_PAIR_FRAMES: usize = 5_000;
    let one_pair_ms = {
        let (mut tx_a, _rx_a) = futures_lite::future::block_on(connect_tcp_peer(addr, "bench1", "A")).split();
        let (_tx_b, mut rx_b) = futures_lite::future::block_on(connect_tcp_peer(addr, "bench1", "B")).split();
        while query_stats(&mut stdin, &mut stdout)["connections"]
            .as_u64()
            .unwrap_or(0)
            < 2
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        let t0 = Instant::now();
        let sender = std::thread::spawn(move || {
            futures_lite::future::block_on(async move {
                for i in 0..ONE_PAIR_FRAMES as u64 {
                    let env = make_frame("bench1", "A", "B", FrameClass::Rel, i, 128);
                    tx_a.send(Message::binary(WireMsg::Frame(env).to_bytes()))
                        .await
                        .expect("send 1-pair");
                }
                tx_a
            })
        });
        let recv_count = futures_lite::future::block_on(async move {
            let mut count = 0usize;
            while count < ONE_PAIR_FRAMES {
                let got = futures_lite::future::or(async { Some(rx_b.next().await) }, async {
                    async_io::Timer::after(Duration::from_secs(3)).await;
                    None
                })
                .await;
                match got {
                    Some(Some(Ok(Message::Binary(_)))) => count += 1,
                    Some(Some(Ok(_))) => continue,
                    Some(other) => panic!("1-pair recv ended early at {count}: {other:?}"),
                    None => break,
                }
            }
            count
        });
        let _tx_a = sender.join().expect("sender thread");
        if recv_count != ONE_PAIR_FRAMES {
            let st = query_stats(&mut stdin, &mut stdout);
            panic!("1-pair stalled at {recv_count}/{ONE_PAIR_FRAMES}; stats={st}");
        }
        t0.elapsed().as_secs_f64() * 1000.0
    };
    while query_stats(&mut stdin, &mut stdout)["connections"]
        .as_u64()
        .unwrap_or(0)
        > 0
    {
        std::thread::sleep(Duration::from_millis(5));
    }

    // 2. 200 concurrent connections (100 pairs), 100 small frames per pair = 10,000 frames.
    const PAIRS: usize = 100;
    const PER_PAIR: usize = 100;
    let (two_hundred_ms, rss_200, rss_after) = futures_lite::future::block_on(async {
        let mut senders = Vec::with_capacity(PAIRS);
        let mut receivers = Vec::with_capacity(PAIRS);
        for p in 0..PAIRS {
            let room = format!("b200-{p}");
            let (tx, _rx) = connect_tcp_peer(addr, &room, "S").await.split();
            let (_tx2, rx) = connect_tcp_peer(addr, &room, "R").await.split();
            senders.push((room, tx));
            receivers.push(rx);
        }
        while query_stats(&mut stdin, &mut stdout)["connections"]
            .as_u64()
            .unwrap_or(0)
            < (PAIRS * 2) as u64
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        let rss_200 = rss_kib();
        let t0 = Instant::now();
        let send_thread = std::thread::spawn(move || {
            futures_lite::future::block_on(futures_util::future::join_all(senders.into_iter().map(
                |(room, mut tx)| async move {
                    for i in 0..PER_PAIR as u64 {
                        let env = make_frame(&room, "S", "R", FrameClass::Rel, i, 128);
                        tx.send(Message::binary(WireMsg::Frame(env).to_bytes()))
                            .await
                            .expect("send 200");
                    }
                    tx
                },
            )))
        });
        let _r = futures_util::future::join_all(receivers.into_iter().map(|mut rx| async move {
            let mut count = 0usize;
            while count < PER_PAIR {
                match rx.next().await {
                    Some(Ok(Message::Binary(_))) => count += 1,
                    Some(Ok(_)) => continue,
                    other => panic!("200-conn recv ended early at {count}: {other:?}"),
                }
            }
            rx
        }))
        .await;
        let _s = send_thread.join().expect("send_thread");
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let rss_after = rss_kib();
        (ms, rss_200, rss_after)
    });

    let final_stats = query_stats(&mut stdin, &mut stdout);
    let _ = writeln!(stdin, "{{\"op\":\"quit\"}}");
    let _ = stdin.flush();
    let _ = child.wait();

    println!(
        "BENCH bin={bin} | delay p50={p50_us}us p99={p99_us}us | 1-pair({ONE_PAIR_FRAMES}): {one_pair_ms:.1} ms ({:.0} f/s) | 200-conn({}): {two_hundred_ms:.1} ms ({:.0} f/s) | RSS idle={rss_idle} KiB, 200conn={rss_200} KiB, after={rss_after} KiB | refused_rel={}",
        ONE_PAIR_FRAMES as f64 / (one_pair_ms / 1000.0),
        PAIRS * PER_PAIR,
        (PAIRS * PER_PAIR) as f64 / (two_hundred_ms / 1000.0),
        final_stats["queue_refused_rel"].as_u64().unwrap_or(0),
    );
}

#[cfg(target_os = "linux")]
#[path = "tcp_load/cost.rs"]
mod cost;
