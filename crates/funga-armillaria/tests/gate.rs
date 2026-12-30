//! What is asked and answered before a connection is one, over real sockets and the stepped runtime.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use funga_armillaria::gate::{Gate, Reply, Request, Verdict};
use funga_armillaria::{
    Connection, Frame, Inbound, Listen, MemoryNet, Outbound, Transport, TransportConfig, TransportFace, Who,
};
use funga_stroma::{CallError, In, Key, Plugin, Runtime, Setup, SetupError, ToFamily};
use futures_lite::io::{AsyncReadExt, AsyncWriteExt};

struct Echo(TransportConfig);

impl Plugin for Echo {
    type Face = TransportFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let scope = key.child("inbound");
        let inbound = s.to_family_in::<Inbound>(scope.clone());
        let transport = s.add(
            Transport {
                config: self.0,
                deliver: inbound,
            },
            "ws",
        )?;
        let send = transport.send;
        s.for_each_serving(transport.connections, &[&inbound], move |conn, member, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            sub.actor(echo, (frames, send, member));
            Ok(())
        });
        Ok(transport)
    }
}

/// What was said, and what is known of who said it.
async fn echo(
    m: In<Inbound>,
    send: ToFamily<Outbound>,
    member: funga_stroma::Read<Connection>,
) -> Result<(), CallError> {
    let Inbound { conn, frame } = m.into_inner();
    let Frame::Text(text) = frame else { return Ok(()) };
    let Connection { path, admitted, .. } = member.get()?.unwrap_or_default();
    send.try_send(conn, Outbound::Frame(Frame::Text(format!("{text} {path} {admitted}"))))
}

struct Rig {
    rt: Runtime,
    face: TransportFace,
    addr: String,
    asked: Arc<Mutex<Vec<String>>>,
    baseline_actors: usize,
}

fn rig(gate: Option<fn(&Request) -> Verdict>) -> Rig {
    let rt = Runtime::builder().native_workers(2).build();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let note = asked.clone();
    let who = match gate {
        None => Who::Everybody,
        Some(gate) => Who::Asked(Gate::new(move |r| {
            note.lock()
                .unwrap()
                .push(format!("{} {} {:?}", r.method, r.path(), r.header("x-a")));
            gate(r)
        })),
    };
    let mut config = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().unwrap()), who);
    config.handshake_timeout = Duration::from_secs(2);
    let (_, face) = rt.add(Echo(config), "echo").unwrap();
    let addr = face.facts.get().unwrap().unwrap().listening;
    let baseline_actors = rt.live_actor_count();
    Rig {
        rt,
        face,
        addr,
        asked,
        baseline_actors,
    }
}

impl Rig {
    fn open(&self) -> TcpStream {
        let stream = TcpStream::connect(&self.addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        stream
    }

    /// Everything that comes back until the end of the connection.
    fn say(&self, text: &str) -> String {
        let mut stream = self.open();
        stream.write_all(text.as_bytes()).unwrap();
        let mut all = Vec::new();
        stream.read_to_end(&mut all).unwrap();
        String::from_utf8_lossy(&all).into_owned()
    }

    fn accepted(&self) -> u64 {
        self.face.facts.get().unwrap().unwrap().accepted
    }

    fn open_count(&self) -> u64 {
        self.face.facts.get().unwrap().unwrap().open
    }

    fn members(&self) -> Vec<(u64, Connection)> {
        async_io::block_on(self.face.connections.range_values_limited(.., 100))
    }

    fn wait_for_baseline_actors(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.rt.live_actor_count() != self.baseline_actors && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            self.rt.live_actor_count(),
            self.baseline_actors,
            "refused connections must leave no actor behind"
        );
    }

    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

fn upgrade(path: &str, more: &str) -> String {
    format!(
        "GET {path} HTTP/1.1\r\nHost: h\r\nConnection: keep-alive, Upgrade\r\nUpgrade: WebSocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n{more}\r\n"
    )
}

/// A text frame as a client sends it, with a mask of zeros.
fn text(t: &str) -> Vec<u8> {
    let mut frame = vec![0x81, 0x80 | u8::try_from(t.len()).unwrap(), 0, 0, 0, 0];
    frame.extend(t.as_bytes());
    frame
}

fn by_path(r: &Request) -> Verdict {
    match r.path() {
        "/yes" => Verdict::Take {
            protocol: r.list("sec-websocket-protocol").last().map(str::to_owned),
            admitted: true,
        },
        "/close" => Verdict::TakeAndClose {
            protocol: None,
            code: 4401,
            reason: "no",
        },
        _ => Verdict::Answer(Reply::new(403, "text/plain", "not you")),
    }
}

#[test]
fn what_is_not_taken_is_answered_and_is_never_a_connection() {
    let rig = rig(Some(by_path));
    for request in [
        upgrade("/no?a=1", "X-A: 1\r\n"),
        "GET /no?a=1 HTTP/1.1\r\nHost: h\r\nx-a:   1\r\n\r\n".to_owned(),
    ] {
        // The end comes with the answer, without waiting for the linger timeout.
        let start = Instant::now();
        assert!(
            rig.say(&request).ends_with("not you") && start.elapsed() < Duration::from_millis(700),
            "{:?}",
            start.elapsed()
        );
        rig.asked();
        assert_eq!(
            rig.say(&request),
            "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: 7\r\n\r\nnot you"
        );
        assert_eq!(rig.asked(), ["GET /no Some(\"1\")"]);
    }
    // With a body that nobody reads: the answer comes all the same.
    let post = format!(
        "POST /no HTTP/1.1\r\nHost: h\r\nContent-Length: 40000\r\n\r\n{}",
        "b".repeat(40_000)
    );
    assert!(rig.say(&post).ends_with("\r\n\r\nnot you"));
    // Nor does the end of the connection take it back from somebody who is still sending.
    let mut stream = rig.open();
    stream
        .write_all(
            format!(
                "POST /no HTTP/1.1\r\nHost: h\r\nContent-Length: 40000\r\n\r\n{}",
                "b".repeat(20_000)
            )
            .as_bytes(),
        )
        .unwrap();
    // Wait deterministically until the server's reply has reached our receive buffer,
    // then keep sending the rest of the body while the server drains in its linger step.
    let mut one = [0u8; 1];
    assert_eq!(stream.peek(&mut one).unwrap(), 1);
    for _ in 0..4 {
        stream.write_all(&[b'b'; 5_000]).unwrap();
    }
    let mut said = String::new();
    stream.read_to_string(&mut said).unwrap();
    assert!(said.ends_with("\r\n\r\nnot you"));
    drop(stream);

    // It would be taken, and it is no request that can be.
    rig.asked();
    let old = upgrade("/yes", "").replace("Version: 13", "Version: 8");
    assert!(rig.say(&old).starts_with("HTTP/1.1 400 Bad Request\r\n"));
    assert!(
        rig.say("GET /yes HTTP/1.1\r\nHost: h\r\n\r\n")
            .starts_with("HTTP/1.1 400 Bad Request\r\n")
    );
    assert_eq!((rig.asked().len(), rig.accepted(), rig.open_count()), (2, 0, 0));
    assert!(rig.members().is_empty());
    rig.wait_for_baseline_actors();
    rig.rt.shutdown();
}

#[test]
fn what_is_taken_is_a_connection_and_nothing_of_it_is_lost() {
    let rig = rig(Some(by_path));
    let head = upgrade("/yes?token=1", "Sec-WebSocket-Protocol: a, b\r\n");
    // Head and first frames in one piece; in two, cut anywhere; byte by byte.
    let whole = [head.as_bytes(), &text("one"), &text("two")].concat();
    let cuts = [
        vec![],
        vec![1],
        vec![head.len() - 2],
        vec![head.len()],
        vec![head.len() + 3],
        (1..whole.len()).collect(),
    ];
    for (n, cuts) in cuts.iter().enumerate() {
        let mut stream = rig.open();
        stream.set_nodelay(true).unwrap();
        let mut from = 0;
        for to in cuts.iter().copied().chain([whole.len()]) {
            stream.write_all(&whole[from..to]).unwrap();
            from = to;
            std::thread::yield_now();
        }
        let mut got = Vec::new();
        while !String::from_utf8_lossy(&got).contains("two /yes true") {
            let mut part = [0u8; 1024];
            let n = stream.read(&mut part).unwrap();
            assert!(n > 0, "{cuts:?}: {}", String::from_utf8_lossy(&got));
            got.extend(&part[..n]);
        }
        let got = String::from_utf8_lossy(&got).into_owned();
        assert!(
            got.starts_with("HTTP/1.1 101 ")
                && got.to_lowercase().contains("sec-websocket-protocol: b\r\n")
                && got.contains("one /yes true"),
            "{got}"
        );
        assert_eq!(rig.accepted(), n as u64 + 1);
    }
    rig.rt.shutdown();
}

#[test]
fn what_is_closed_at_once_is_told_why_and_nobody_else_hears_of_it() {
    let rig = rig(Some(by_path));
    let mut stream = rig.open();
    stream
        .write_all(&[upgrade("/close", "").as_bytes(), &text("one")].concat())
        .unwrap();
    let mut all = Vec::new();
    stream.read_to_end(&mut all).unwrap();
    // A close frame: its code and its reason.
    assert!(
        all.starts_with(b"HTTP/1.1 101 ") && all.ends_with(&[0x88, 4, 0x11, 0x31, b'n', b'o']),
        "{}",
        String::from_utf8_lossy(&all)
    );
    drop(stream);
    assert_eq!((rig.accepted(), rig.open_count()), (0, 0));
    assert!(rig.members().is_empty());
    rig.wait_for_baseline_actors();
    rig.rt.shutdown();
}

#[test]
fn a_head_that_is_none_or_too_much() {
    let rig = rig(Some(by_path));
    assert!(rig.say("hello\r\n\r\n").starts_with("HTTP/1.1 400 "));
    assert!(
        rig.say(&upgrade("/yes", &format!("X-A: {}\r\n", "a".repeat(20_000))))
            .starts_with("HTTP/1.1 431 ")
    );
    assert!(
        rig.say(&upgrade("/yes", &"X-A: a\r\n".repeat(130)))
            .starts_with("HTTP/1.1 431 ")
    );
    // Who says nothing, or only half, is let go.
    let start = Instant::now();
    assert_eq!(rig.say("GET /yes HTTP/1.1\r\nHost"), "");
    assert!((Duration::from_secs(1)..Duration::from_secs(9)).contains(&start.elapsed()));
    assert_eq!((rig.asked(), rig.accepted(), rig.open_count()), (Vec::new(), 0, 0));
    assert!(rig.members().is_empty());
    rig.wait_for_baseline_actors();
    rig.rt.shutdown();
}

#[test]
fn who_everybody_accepts_websockets_and_refuses_plain_http() {
    let rig = rig(None);
    assert!(
        rig.say("GET / HTTP/1.1\r\nHost: h\r\n\r\n")
            .starts_with("HTTP/1.1 426 ")
    );
    assert_eq!((rig.accepted(), rig.open_count()), (0, 0));
    assert!(rig.members().is_empty());
    rig.wait_for_baseline_actors();

    let mut stream = rig.open();
    stream
        .write_all(
            &[
                upgrade("/any", "Sec-WebSocket-Protocol: a\r\n").as_bytes(),
                &text("one"),
            ]
            .concat(),
        )
        .unwrap();
    let mut got = String::new();
    while !got.contains("one /any false") {
        let mut part = [0u8; 1024];
        let n = stream.read(&mut part).unwrap();
        assert!(n > 0, "{got}");
        got.push_str(&String::from_utf8_lossy(&part[..n]));
    }
    assert!(!got.to_lowercase().contains("sec-websocket-protocol"));
    assert_eq!(rig.accepted(), 1);
    rig.rt.shutdown();
}

#[test]
fn refused_connections_cost_nothing_on_stepped_runtime() {
    for (name, who, bad_requests) in [
        (
            "asked",
            Who::Asked(Gate::new(by_path)),
            vec![
                (upgrade("/no", ""), "403 Forbidden"),
                (upgrade("/close", ""), "101 Switching Protocols"),
                ("GET /no HTTP/1.1\r\nHost: h\r\n\r\n".to_owned(), "403 Forbidden"),
            ],
        ),
        (
            "everybody",
            Who::Everybody,
            vec![("GET / HTTP/1.1\r\nHost: h\r\n\r\n".to_owned(), "426 Upgrade Required")],
        ),
    ] {
        let rt = Runtime::stepped(91);
        let net = MemoryNet::new();
        let config = TransportConfig::new(Listen::Memory(net.clone()), who);
        let (_, face) = rt.add(Echo(config), "echo").unwrap();
        let _ = rt.run_until_settled(100_000);
        let baseline_actors = rt.live_actor_count();
        let baseline_scopes = rt.live_scope_count();

        for _ in 0..10 {
            for (req, expected) in &bad_requests {
                let mut stream = net.connect();
                let req = req.clone();
                let reply = rt
                    .block_on(async move {
                        stream.write_all(req.as_bytes()).await.unwrap();
                        stream.flush().await.unwrap();
                        let mut buf = Vec::new();
                        let mut part = [0u8; 1024];
                        loop {
                            match stream.read(&mut part).await {
                                Ok(0) => break,
                                Ok(n) => buf.extend_from_slice(&part[..n]),
                                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break,
                                Err(e) => panic!("unexpected read error: {e}"),
                            }
                        }
                        String::from_utf8_lossy(&buf).into_owned()
                    })
                    .unwrap();
                assert!(reply.contains(expected), "{name}: expected {expected:?} in {reply:?}");
            }
        }
        let _ = rt.run_until_settled(200_000);

        let f = face.facts.get().unwrap().unwrap();
        assert_eq!((f.accepted, f.open), (0, 0), "{name}: {f:?}");
        let fam = face.connections;
        let members = rt
            .block_on(async move { fam.range_values_limited(.., 100).await })
            .unwrap();
        assert!(
            members.is_empty(),
            "{name}: refused requests must create no members: {members:?}"
        );
        assert_eq!(
            rt.live_actor_count(),
            baseline_actors,
            "{name}: refused requests must leave no actors behind"
        );
        assert_eq!(
            rt.live_scope_count(),
            baseline_scopes,
            "{name}: refused requests must leave no scopes behind"
        );
    }
}

#[test]
fn a_request_is_shown_without_what_it_carries() {
    let r = Request::new(
        "GET",
        "/ws?password=hidden",
        &[
            ("Authorization", "Bearer hidden"),
            ("Sec-WebSocket-Protocol", "token.bearer.hidden"),
        ],
    );
    let verdict = Verdict::Take {
        protocol: Some("token.bearer.hidden".into()),
        admitted: true,
    };
    let shown = format!("{r:?} {verdict:?}");
    assert!(
        shown.contains("/ws") && shown.contains("authorization") && !shown.contains("hidden"),
        "{shown}"
    );
}
