//! Compare standalone server processes. See COST.md for the workload and reporting procedure.

use super::{TcpWs, connect_tcp_peer, make_frame, recv_frame};
use async_io::{Async, Timer};
use async_tungstenite::tungstenite::Message;
use chat_proto::{Envelope, FrameClass};
use chat_wire::WireMsg;
use funga_stroma::Codec;
use futures_lite::io::{AsyncBufReadExt, BufReader};
use futures_util::future::join_all;
use serde_json::{Value, json};
use std::io::Write;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

const WARM: u64 = 10;
const BODY: usize = 128;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        // A failed measurement, including a deadline, must also reap the server.
        let _ = self.0.kill();
        self.0.wait().expect("reap relay");
    }
}

type Replies = BufReader<Async<ChildStdout>>;

async fn reply(stdout: &mut Replies) -> Value {
    let mut line = String::new();
    stdout.read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).expect("missing or invalid reply from relay")
}

impl Server {
    fn start() -> Self {
        Self(
            Command::new(std::env::var_os("RELAY_BENCH_BIN").expect("set RELAY_BENCH_BIN"))
                .args(["--listen", "127.0.0.1:0", "--qr", "64", "--qd", "16", "--qb", "32"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("start relay"),
        )
    }

    async fn stats(&mut self, stdout: &mut Replies) -> Value {
        writeln!(self.0.stdin.as_mut().unwrap(), "{{\"op\":\"stats\"}}").unwrap();
        let stats = reply(stdout).await;
        assert_eq!(stats["ok"], true, "{stats}");
        assert_eq!(stats["caps"], json!({"qr":64,"qd":16,"qb":32}));
        stats
    }

    async fn settle(&mut self, stdout: &mut Replies, clients: usize, written: u64) -> Value {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let stats = self.stats(stdout).await;
            if stats["connections"] == clients && stats["written"] == written {
                return stats;
            }
            assert!(
                Instant::now() < until,
                "expected {clients} connections and {written} writes, saw {stats}"
            );
            Timer::after(Duration::from_millis(10)).await;
        }
    }

    fn threads(&self) -> usize {
        std::fs::read_dir(format!("/proc/{}/task", self.0.id()))
            .expect("read server threads")
            .count()
    }

    fn rss_kib(&self) -> i64 {
        std::fs::read_to_string(format!("/proc/{}/smaps_rollup", self.0.id()))
            .expect("read server resident memory")
            .lines()
            .find_map(|line| line.strip_prefix("Rss:"))
            .expect("Rss line")
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }
}

fn check_frame(expected: &Envelope, got: Option<Envelope>) -> Result<(), &'static str> {
    match got {
        Some(frame) if frame == *expected => Ok(()),
        Some(_) => Err("wrong relay frame"),
        None => Err("missing relay frame"),
    }
}

fn check_final(stats: &Value, clients: usize, frames: u64) -> Result<(), &'static str> {
    if stats["accepted"] != clients || stats["connections"] != 0 {
        return Err("incomplete disconnect");
    }
    for key in ["forwarded", "enqueued_rel", "written"] {
        if stats[key] != frames {
            return Err("frame count mismatch");
        }
    }
    if stats["queue_refused_rel"] != 0 || stats["queue_dropped_rel"] != 0 {
        return Err("lost reliable traffic");
    }
    Ok(())
}

#[test]
fn rejects_missing_or_wrong_frames_and_incomplete_teardown() {
    let expected = make_frame("r", "a", "a", FrameClass::Rel, 1, BODY);
    assert!(check_frame(&expected, Some(expected.clone())).is_ok());
    assert_eq!(check_frame(&expected, None), Err("missing relay frame"));
    let wrong = make_frame("r", "a", "a", FrameClass::Rel, 2, BODY);
    assert_eq!(check_frame(&expected, Some(wrong)), Err("wrong relay frame"));

    let mut stats = json!({"accepted":200, "connections":0, "forwarded":200, "enqueued_rel":200,
        "written":200, "queue_refused_rel":0, "queue_dropped_rel":0});
    assert_eq!(check_final(&stats, 200, 200), Ok(()));
    stats["connections"] = json!(1);
    assert_eq!(check_final(&stats, 200, 200), Err("incomplete disconnect"));
    stats["connections"] = json!(0);
    stats["written"] = json!(199);
    assert_eq!(check_final(&stats, 200, 200), Err("frame count mismatch"));
}

// One outstanding frame per client. A self-route needs just one real WebSocket even at N=1.
async fn traffic(peers: &mut [TcpWs], start: u64, count: u64) -> Vec<Duration> {
    let runs = peers.iter_mut().enumerate().map(|(i, ws)| async move {
        let room = format!("room-{i:03}");
        let mut times = Vec::with_capacity(count as usize);
        for seq in start..start + count {
            let env = make_frame(&room, "a", "a", FrameClass::Rel, seq, BODY);
            let msg = Message::binary(WireMsg::Frame(env.clone()).to_bytes());
            let sent = Instant::now();
            ws.send(msg).await.expect("send frame");
            let frame = recv_frame(ws).await;
            times.push(sent.elapsed());
            check_frame(&env, frame).unwrap_or_else(|why| panic!("{room} sequence {seq}: {why}"));
        }
        times
    });
    join_all(runs).await.into_iter().flatten().collect()
}

async fn measure(clients: usize, per_client: u64) {
    let mut server = Server::start();
    let mut stdout = BufReader::new(Async::new(server.0.stdout.take().unwrap()).unwrap());
    let listen = reply(&mut stdout).await;
    let addr = listen["listening"].as_str().unwrap().parse().unwrap();
    server.settle(&mut stdout, 0, 0).await;
    let idle = server.rss_kib();
    let idle_threads = server.threads();

    let mut peers = Vec::new();
    for i in 0..clients {
        peers.push(connect_tcp_peer(addr, &format!("room-{i:03}"), "a").await);
    }
    server.settle(&mut stdout, clients, 0).await;
    let connected = server.rss_kib();
    let connected_threads = server.threads();
    traffic(&mut peers, 0, WARM).await;
    server.settle(&mut stdout, clients, clients as u64 * WARM).await;
    let warm = server.rss_kib();

    let started = Instant::now();
    let mut times = traffic(&mut peers, WARM, per_client).await;
    let elapsed = started.elapsed();
    let frames = clients as u64 * (WARM + per_client);
    assert_eq!(times.len() as u64, clients as u64 * per_client);
    server.settle(&mut stdout, clients, frames).await;
    let loaded = server.rss_kib();

    let closing = Instant::now();
    drop(peers);
    let stats = server.settle(&mut stdout, 0, frames).await;
    let close_ms = closing.elapsed().as_secs_f64() * 1000.0;
    check_final(&stats, clients, frames).unwrap_or_else(|why| panic!("{why}: {stats}"));
    let closed = server.rss_kib();
    Timer::after(Duration::from_secs(1)).await;
    check_final(&server.stats(&mut stdout).await, clients, frames).expect("late counter change");
    let retained = server.rss_kib();
    times.sort_unstable();
    let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "COST {}",
        json!({
            "clients": clients, "frames": times.len(), "fps": times.len() as f64 / elapsed.as_secs_f64(),
            "p50_us": percentile(50), "p99_us": percentile(99), "close_ms": close_ms,
            "idle_kib": idle, "connected_delta_kib": connected - idle, "warm_delta_kib": warm - idle,
            "loaded_delta_kib": loaded - idle, "closed_delta_kib": closed - idle,
            "retained_delta_kib": retained - idle, "queue_high_water": stats["queue_high_water"],
            "idle_threads": idle_threads, "connected_threads": connected_threads, "retained_threads": server.threads(),
        })
    );
}

#[test]
#[ignore = "manual Linux relay measurement with RELAY_BENCH_BIN"]
fn connection_cost() {
    for (clients, per_client) in [(1, 2_000), (200, 100)] {
        futures_lite::future::block_on(futures_lite::future::or(
            async {
                Timer::after(Duration::from_secs(60)).await;
                panic!("{clients} clients failed to finish");
            },
            measure(clients, per_client),
        ));
    }
}
