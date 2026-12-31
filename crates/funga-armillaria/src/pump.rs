//! The native tasks: the listener, outbound dialers, and per connection the handshake and the
//! reading side. They wait on the outside world and hand what they get to handlers as messages.

use crate::conn::{ConnIo, Table};
use crate::gate::{self, Came, Entered, Who};
use crate::meter::{Held, Meter};
use crate::names;
use crate::{
    CloseKind, ConnEvent, ConnId, ConnIdAllocator, Connection, EndReason, Ended, Frame, Inbound, Listen, MemoryNet,
    Opened,
};
use async_io::Async;
use async_tungstenite::tungstenite::Message;
use async_tungstenite::tungstenite::error::{CapacityError, Error};
use async_tungstenite::tungstenite::protocol::WebSocketConfig;
use funga_stroma::{CallError, NativeTasks, Post, SetupError, To, ToFamily};
use futures_lite::future::or;
use futures_lite::io::{AsyncRead, AsyncWrite};
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

/// Transport settings shared by [`crate::Transport`] and [`crate::WsClient`].
#[derive(Clone)]
pub(crate) struct CommonConfig {
    pub(crate) outbound_high_water: usize,
    pub(crate) handshake_timeout: Duration,
    pub(crate) close_timeout: Duration,
    pub(crate) max_message_size: Option<usize>,
    pub(crate) max_frame_size: Option<usize>,
    pub(crate) ping_interval: Option<Duration>,
    pub(crate) last_look: Option<crate::LastLook>,
}

/// What every connection's task needs, shared.
pub(crate) struct Shared {
    pub(crate) common: CommonConfig,
    /// Who may connect to the listener.
    pub(crate) who: Who,
    /// Of one message, until the consumer lifts it.
    pub(crate) max_first_message_size: Option<usize>,
    pub(crate) id_allocator: ConnIdAllocator,
    pub(crate) deliver: ToFamily<Inbound>,
    pub(crate) send: ToFamily<crate::Outbound>,
    pub(crate) events: Option<Post<ConnEvent>>,
    pub(crate) memory: Option<MemoryNet>,
    pub(crate) opened: To<Opened>,
    pub(crate) ended: crate::EndPost,
    pub(crate) table: Table,
    pub(crate) tasks: NativeTasks,
}

// URI and config helpers

/// Strip any `?query` and `#fragment` (and `scheme://authority` if present) so credentials
/// never leak into exported `State` (`Connection::path`) or `Debug` output.
pub(crate) fn strip_uri_query(uri: &str) -> String {
    let end = uri.find(['?', '#']).unwrap_or(uri.len());
    let before = uri.get(..end).unwrap_or("");
    if let Some(scheme_pos) = before.find("://") {
        let after_scheme = before.get(scheme_pos.saturating_add(3)..).unwrap_or("");
        if let Some(slash_pos) = after_scheme.find('/') {
            return after_scheme.get(slash_pos..).unwrap_or("/").to_owned();
        }
        return "/".to_owned();
    }
    before.to_owned()
}

/// Validate an outbound WebSocket URI without echoing it (it may carry query credentials).
pub(crate) fn validate_ws_uri(uri: &str) -> Result<(), String> {
    if uri.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("outbound WebSocket URI must not contain control characters".into());
    }
    if uri.get(..6).is_some_and(|p| p.eq_ignore_ascii_case("wss://")) {
        return Err("TLS (wss://) is not supported by this connector; refusing to downgrade to ws://".into());
    }
    if !uri.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("ws://")) {
        return Err("outbound WebSocket URI must use ws:// scheme".into());
    }
    let after_scheme = uri.get(5..).unwrap_or("");
    let auth_end = after_scheme.find(['/', '?', '#']).unwrap_or(after_scheme.len());
    if auth_end == 0 {
        return Err("outbound WebSocket URI is missing host authority".into());
    }
    Ok(())
}

pub(crate) fn ws_config(max_message_size: Option<usize>, max_frame_size: Option<usize>) -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(max_message_size)
        .max_frame_size(max_frame_size)
}

// Wire abstraction

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// A connection's byte stream, TCP or in-process.
pub(crate) struct Wire(Box<dyn Io>);

impl Wire {
    pub(crate) fn new(io: impl AsyncRead + AsyncWrite + Send + Unpin + 'static) -> Self {
        Wire(Box::new(io))
    }
}

impl AsyncRead for Wire {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_close(cx)
    }
}

/// A TCP stream shared with its terminator (`&Async<TcpStream>` reads and writes).
struct TcpWire(Arc<Async<TcpStream>>);

impl TcpWire {
    /// The only way to make one. Without `TCP_NODELAY` a small frame that follows another waits for the other side's acknowledgement, which comes 40 ms late:
    /// interactive traffic beside a bulk stream then waits 40 ms too.
    fn new(stream: Async<TcpStream>) -> Self {
        let _ = stream.get_ref().set_nodelay(true);
        TcpWire(Arc::new(stream))
    }
}

impl AsyncRead for TcpWire {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut &*self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for TcpWire {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut &*self.0).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut &*self.0).poll_flush(cx)
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // What there is to flush is with the kernel already. (`Async` would do no more than flush, and the other side would
        // wait for the end.)
        let _ = cx;
        Poll::Ready(self.0.get_ref().shutdown(Shutdown::Write))
    }
}

type TerminateFn = Arc<dyn Fn() + Send + Sync>;

struct Accepted {
    wire: Wire,
    terminate: TerminateFn,
    peer: String,
}

pub(crate) enum Listener {
    Tcp(Async<TcpListener>),
    Memory(MemoryNet),
}

impl Listener {
    pub(crate) fn bind(listen: &Listen) -> Result<Self, SetupError> {
        match listen {
            Listen::Tcp(addr) => Async::<TcpListener>::bind(*addr).map(Listener::Tcp).map_err(|e| {
                SetupError::new(
                    "transport",
                    format!("cannot listen on {addr}: {e}"),
                    "choose a free address, or port 0 for any free port",
                )
            }),
            Listen::Memory(net) => Ok(Listener::Memory(net.clone())),
        }
    }

    pub(crate) fn address(&self) -> String {
        match self {
            Listener::Tcp(l) => match l.get_ref().local_addr() {
                Ok(a) => a.to_string(),
                Err(e) => format!("unknown ({e})"),
            },
            Listener::Memory(_) => "memory".into(),
        }
    }

    async fn accept(&self) -> io::Result<Accepted> {
        match self {
            Listener::Tcp(l) => {
                let (stream, peer) = l.accept().await?;
                let wire = TcpWire::new(stream);
                let for_terminate = wire.0.clone();
                Ok(Accepted {
                    wire: Wire(Box::new(wire)),
                    terminate: Arc::new(move || {
                        let _ = for_terminate.get_ref().shutdown(Shutdown::Both);
                    }),
                    peer: peer.to_string(),
                })
            }
            Listener::Memory(net) => {
                let stream = net.accept().await;
                let peer = stream.peer().to_owned();
                let terminate = Arc::new(stream.terminator());
                Ok(Accepted {
                    wire: Wire(Box::new(stream)),
                    terminate,
                    peer,
                })
            }
        }
    }
}

/// So many ends of connections, or events of them, that nobody has taken yet.
pub(crate) const MAX_TOLD: usize = 65_536;

impl Shared {
    /// Say that a connection has ended, from wherever that is noticed, a drop included. It gets there: the member would stay for ever.
    fn tell_ended(&self, conn: ConnId, why: EndReason) {
        self.tell(ConnEvent::Ended { conn, why: why.clone() });
        // Gone: the transport itself is being removed, and its members with it.
        if let Err(e) = self.ended.send(Ended { conn, why })
            && !matches!(e, funga_stroma::CallError::Gone(_))
        {
            funga_stroma::log(&format!("transport: the end of connection {conn} was not told: {e}"));
        }
    }

    fn tell(&self, event: ConnEvent) {
        if let Some(events) = &self.events
            && let Err(e) = events.send(event)
            && !matches!(e, funga_stroma::CallError::Gone(_))
        {
            funga_stroma::log(&format!("transport: an event was not told: {e}"));
        }
    }
}

// Tasks

pub(crate) async fn accept_loop(listener: Listener, shared: Arc<Shared>) {
    loop {
        match listener.accept().await {
            Ok(accepted) => {
                let Some(id) = shared.id_allocator.try_next() else {
                    funga_stroma::log("transport: connection id space exhausted; dropping accepted socket");
                    (accepted.terminate)();
                    let _ = funga_stroma::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let task = serve_conn(id, accepted, shared.clone());
                if shared.tasks.spawn(&format!("transport-conn-{id}"), task).is_err() {
                    return; // the plugin is being removed
                }
            }
            Err(e) => {
                funga_stroma::log(&format!(
                    "transport: accept on {} failed: {e}; trying again in 50 ms",
                    listener.address()
                ));
                let _ = funga_stroma::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Armed for the lifetime of a connection task. If the task panics or is cancelled before normal
/// cleanup finishes, dropping this guard closes the socket, removes the table entry, and reports
/// `Ended` only if `on_opened` actually claimed the connection, retrying on any non-permanent
/// error.
enum GuardState {
    Handshake {
        terminate: TerminateFn,
        notify_on_drop: bool,
    },
    Opening {
        io: Arc<ConnIo>,
    },
    Opened {
        io: Arc<ConnIo>,
        why: Option<EndReason>,
    },
    Disarmed,
}

struct ConnGuard {
    id: ConnId,
    sh: Arc<Shared>,
    state: GuardState,
}

impl ConnGuard {
    fn set_why(&mut self, why: EndReason) {
        if let GuardState::Opened { why: slot, .. } = &mut self.state {
            *slot = Some(why);
        }
    }

    fn disarm(&mut self) {
        self.state = GuardState::Disarmed;
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.state, GuardState::Disarmed) {
            GuardState::Disarmed => {}
            GuardState::Handshake {
                terminate,
                notify_on_drop,
            } => {
                terminate();
                if notify_on_drop {
                    let why = EndReason::Handshake("connection task stopped during handshake".into());
                    self.sh.tell_ended(self.id, why);
                }
            }
            GuardState::Opening { io } => {
                let was_opened = self.sh.table.remove_returning_opened(self.id);
                (io.terminate)();
                if was_opened {
                    let why = EndReason::Io("connection task stopped while opening".into());
                    io.end(why.clone());
                    self.sh.tell_ended(self.id, why);
                }
            }
            GuardState::Opened { io, why } => {
                let why = why.unwrap_or_else(|| EndReason::Io("connection task stopped unexpectedly".into()));
                io.end(why.clone());
                (io.terminate)();
                self.sh.table.remove(self.id);
                self.sh.tell_ended(self.id, why);
            }
        }
    }
}

/// One server connection, from handshake to the end.
async fn serve_conn(id: ConnId, accepted: Accepted, sh: Arc<Shared>) {
    let Accepted { wire, terminate, peer } = accepted;
    let mut guard = ConnGuard {
        id,
        sh: sh.clone(),
        state: GuardState::Handshake {
            terminate: terminate.clone(),
            notify_on_drop: false,
        },
    };
    let cfg = ws_config(sh.common.max_message_size, sh.common.max_frame_size);
    let meter = Meter::new(sh.max_first_message_size, sh.common.max_message_size);
    let timeout = sh.common.handshake_timeout;
    let handshake = or(
        async { Some(gate::enter(wire, &peer, &sh.who, cfg, &meter).await) },
        async {
            let _ = funga_stroma::sleep(timeout).await;
            None
        },
    )
    .await;
    let Entered { ws, path, admitted } = match handshake {
        Some(Ok(Came::In(entered))) => *entered,
        // It never becomes a connection, and is no failure.
        Some(Ok(Came::Handed(work))) => {
            work.await;
            terminate();
            guard.disarm();
            return;
        }
        failed => {
            terminate();
            let why = match failed {
                Some(Err(why)) => why,
                _ => format!("no handshake within {timeout:?}"),
            };
            let why = EndReason::Handshake(why);
            sh.tell_ended(id, why);
            guard.disarm();
            return;
        }
    };

    run_connection(
        id,
        (ws, Some(meter)),
        terminate,
        Connection { peer, path, admitted },
        &mut guard,
        &sh,
    )
    .await;
}

/// Parsed destination passed from `on_connect` into [`connect_conn`].
pub(crate) enum ResolvedDialTarget {
    Tcp(std::net::SocketAddr),
    Host(String, u16),
    Memory,
}

/// One outbound client connection, from TCP/memory dial + handshake to the end.
pub(crate) async fn connect_conn(id: ConnId, target: ResolvedDialTarget, uri: String, sh: Arc<Shared>) {
    let noop: TerminateFn = Arc::new(|| {});
    let mut guard = ConnGuard {
        id,
        sh: sh.clone(),
        state: GuardState::Handshake {
            terminate: noop.clone(),
            notify_on_drop: true,
        },
    };
    let member_path = strip_uri_query(&uri);
    let cfg = ws_config(sh.common.max_message_size, sh.common.max_frame_size);
    let timeout = sh.common.handshake_timeout;
    let terminate_slot: Arc<Mutex<Option<TerminateFn>>> = Arc::new(Mutex::new(None));
    let term_for_dial = terminate_slot.clone();
    let memory = sh.memory.clone();

    let outcome = or(
        async move {
            let dialled = match target {
                ResolvedDialTarget::Tcp(addr) => Some((
                    Async::<TcpStream>::connect(addr)
                        .await
                        .map_err(|e| EndReason::Handshake(e.to_string()))?,
                    addr,
                )),
                ResolvedDialTarget::Host(host, port) => {
                    Some(names::connect(&host, port).await.map_err(|no| match no {
                        names::No::NotFound(why) => EndReason::HostNotFound(why),
                        names::No::Unreachable(why) => EndReason::Handshake(why),
                    })?)
                }
                ResolvedDialTarget::Memory => None,
            };
            let (wire, terminate, peer) = match dialled {
                Some((stream, addr)) => {
                    let wire = TcpWire::new(stream);
                    let for_term = wire.0.clone();
                    let terminate: TerminateFn = Arc::new(move || {
                        let _ = for_term.get_ref().shutdown(Shutdown::Both);
                    });
                    *term_for_dial.lock() = Some(terminate.clone());
                    (Wire(Box::new(wire)), terminate, addr.to_string())
                }
                None => {
                    let Some(net) = memory else {
                        return Err(EndReason::Handshake(
                            "memory network not configured on this WsClient".into(),
                        ));
                    };
                    let stream = net.connect();
                    let peer = stream.peer().to_owned();
                    let terminate: TerminateFn = Arc::new(stream.terminator());
                    *term_for_dial.lock() = Some(terminate.clone());
                    (Wire(Box::new(stream)), terminate, peer)
                }
            };
            let (ws, _) = async_tungstenite::client_async_with_config(uri, wire, Some(cfg))
                .await
                .map_err(|e| EndReason::Handshake(e.to_string()))?;
            Ok((ws, terminate, peer))
        },
        async {
            let _ = funga_stroma::sleep(timeout).await;
            Err(EndReason::Handshake(format!("no handshake within {timeout:?}")))
        },
    )
    .await;

    let (ws, terminate, peer) = match outcome {
        Ok(ready) => ready,
        Err(why) => {
            if let Some(term) = terminate_slot.lock().take() {
                term();
            }
            sh.tell_ended(id, why);
            guard.disarm();
            return;
        }
    };

    guard.state = GuardState::Handshake {
        terminate: terminate.clone(),
        notify_on_drop: true,
    };
    run_connection(
        id,
        (ws, None),
        terminate,
        Connection {
            peer,
            path: member_path,
            admitted: false,
        },
        &mut guard,
        &sh,
    )
    .await;
}

async fn run_connection(
    id: ConnId,
    (ws, meter): (async_tungstenite::WebSocketStream<Wire>, Option<Meter>),
    terminate: TerminateFn,
    member: Connection,
    guard: &mut ConnGuard,
    sh: &Arc<Shared>,
) {
    let (sink, mut read) = ws.split();
    let (io, end_rx) = ConnIo::new(
        id,
        sink,
        terminate,
        sh.common.outbound_high_water,
        sh.common.last_look.clone(),
        meter.clone(),
    );
    // Insert as unopened and keep `guard` in `Opening` until `opened.ask` settles.
    sh.table.insert(io.clone());
    guard.state = GuardState::Opening { io: io.clone() };
    // Asked, not told: the member exists before the first frame is handed on.
    if sh.opened.ask(Opened { conn: id, member }).await.is_err() {
        let was_opened = sh.table.remove_returning_opened(id);
        (io.terminate)();
        if was_opened {
            let why = EndReason::Io("connection opening interrupted".into());
            io.end(why.clone());
            sh.tell_ended(id, why);
        }
        guard.disarm();
        return;
    }
    guard.state = GuardState::Opened {
        io: io.clone(),
        why: None,
    };
    // The inbound and outbound children mount independently. An immediate reply
    // to the first frame needs the outbox even if the inbound child won the race.
    if sh.send.wait_for_member(id).await.is_err() {
        guard.set_why(EndReason::Io("outbound mailbox unavailable".into()));
        return;
    }
    sh.tell(ConnEvent::Opened { conn: id });

    let mut consumer = Consumer::new(id, sh.deliver);
    let ping_io = io.clone();
    let ping_interval = sh.common.ping_interval;
    let why = or(
        async {
            end_rx
                .recv()
                .await
                .unwrap_or(EndReason::Io("connection state lost".into()))
        },
        or(
            read_frames(id, (&mut read, meter.as_ref()), &mut consumer, sh),
            ping_loop(ping_io, ping_interval),
        ),
    )
    .await;
    guard.set_why(why.clone());
    io.end(why.clone());
    close(&io, &why, sh.common.close_timeout).await;
    if let (EndReason::TooLarge { .. }, Some(meter)) = (&why, &meter) {
        // It is told so while it still sends, and hears nothing of a socket that is closed then.
        meter.throw_away();
        or(async { while let Some(Ok(_)) = read.next().await {} }, async {
            let _ = funga_stroma::sleep(sh.common.close_timeout).await;
        })
        .await;
    }
    // Whoever ended it from this side wants no more; what the peer said before it went counts.
    if matches!(why, EndReason::PeerClosed(_) | EndReason::Io(_)) {
        consumer.finish().await;
    }
    sh.table.remove(id);
    sh.tell_ended(id, why);
    guard.disarm();
}

async fn ping_loop(io: Arc<ConnIo>, interval: Option<Duration>) -> EndReason {
    let Some(interval) = interval else {
        return std::future::pending().await;
    };
    let mut seq: u64 = 0;
    loop {
        if funga_stroma::sleep(interval).await.is_err() {
            return EndReason::Io("ping timer failed".into());
        }
        seq = seq.saturating_add(1);
        if !io.push_ping(seq.to_be_bytes().to_vec()) {
            return std::future::pending().await;
        }
    }
}

async fn read_frames(
    id: ConnId,
    (read, meter): (&mut async_tungstenite::WebSocketReceiver<Wire>, Option<&Meter>),
    consumer: &mut Consumer,
    sh: &Shared,
) -> EndReason {
    enum Came {
        Message(Option<Result<Message, Error>>),
        TooLarge(Held),
    }
    loop {
        let held = async {
            match meter {
                Some(meter) => Came::TooLarge(meter.held().await),
                None => std::future::pending().await,
            }
        };
        // In this order: reading is what finds out that a message is held.
        let came = or(async { Came::Message(consumer.meanwhile(read.next()).await) }, held).await;
        let msg = match (came, meter) {
            (Came::Message(Some(msg)), _) => msg,
            (Came::TooLarge(Held { may_grow: true, .. }), Some(meter)) if is_lifted(consumer, meter).await => continue,
            (Came::TooLarge(Held { size, most, .. }), _) => return EndReason::TooLarge { size, most },
            (Came::Message(None), _) => return EndReason::PeerClosed(CloseKind::Dropped),
        };
        let frame = match msg {
            Ok(Message::Text(t)) => Frame::Text(t.as_str().to_owned()),
            Ok(Message::Binary(b)) => Frame::Binary(b.to_vec()),
            Ok(Message::Close(c)) => {
                let kind = match c {
                    Some(cf) => CloseKind::from_code_reason(u16::from(cf.code), cf.reason.as_str()),
                    None => CloseKind::ClosedNoCode,
                };
                return EndReason::PeerClosed(kind);
            }
            Ok(Message::Ping(payload)) => {
                sh.tell(ConnEvent::Ping {
                    conn: id,
                    payload: payload.to_vec(),
                });
                continue;
            }
            Ok(Message::Pong(payload)) => {
                sh.tell(ConnEvent::Pong {
                    conn: id,
                    payload: payload.to_vec(),
                });
                continue;
            }
            Ok(_) => continue,
            Err(Error::Capacity(CapacityError::MessageTooLong { size, max_size })) => {
                let bytes = |n| u64::try_from(n).unwrap_or(u64::MAX);
                return EndReason::TooLarge {
                    size: bytes(size),
                    most: bytes(max_size),
                };
            }
            Err(e) => return EndReason::Io(e.to_string()),
        };
        // Waits for a place: a slow consumer slows this socket, and loses nothing.
        if let Err(e) = consumer.give(Inbound { conn: id, frame }).await {
            // Ordinary when the consumer was taken down first; anything else is worth knowing.
            funga_stroma::log(&format!(
                "transport: connection {id:#x} ends, its consumer did not take a frame: {e:?}"
            ));
            return EndReason::ConsumerGone;
        }
    }
}

/// A consumer that lifts the limit may do so a little after it was done with the message that made it.
const AFTERWARDS: Duration = Duration::from_secs(1);

/// Whether a message that is held back may come after all: what the peer said before it may be what lets it, and the consumer may still be at that.
async fn is_lifted(consumer: &mut Consumer, meter: &Meter) -> bool {
    let lifted = async {
        meter.lifted().await;
        true
    };
    let done = async {
        consumer.done().await;
        let _ = funga_stroma::sleep(AFTERWARDS).await;
        false
    };
    or(lifted, done).await
}

/// How long the consumer may still work on the last frames of a connection that its peer has ended.
const LAST_FRAMES_LIMIT: Duration = Duration::from_secs(10);

/// The consumer of one connection's frames. It lives in a child of the connection's member and goes
/// with it, together with whatever still waits in its queue. So each frame is asked, not told: at the
/// end the member stays until the last frame has been dealt with. What a peer says right before it
/// closes ("wrong password") is often all it says.
struct Consumer {
    id: ConnId,
    deliver: ToFamily<Inbound>,
    /// Answers still to come, oldest first.
    given: VecDeque<funga_stroma::AskFut<()>>,
}

impl Consumer {
    fn new(id: ConnId, deliver: ToFamily<Inbound>) -> Self {
        Self {
            id,
            deliver,
            given: VecDeque::new(),
        }
    }

    /// Hand over a frame as soon as there is a place for it.
    async fn give(&mut self, frame: Inbound) -> Result<(), CallError> {
        // Replies have their own memory cost even when a fast consumer drains its queue.
        // Reap the oldest at the window edge without waiting for every frame in turn.
        if self.given.len() >= 64
            && let Some(oldest) = self.given.pop_front()
        {
            gone_only(oldest.await)?;
        }
        let answer = self.deliver.start_ask(self.id, frame).await?;
        self.given.push_back(answer);
        Ok(())
    }

    /// Wait for `next` and take the answers that come meanwhile.
    async fn meanwhile<T>(&mut self, next: impl Future<Output = T>) -> T {
        let answers = async {
            // A frame the consumer failed at is its own affair, as with a message told.
            self.done().await;
            std::future::pending().await
        };
        or(next, answers).await
    }

    /// Until it is through with all that it was given.
    async fn done(&mut self) {
        while let Some(oldest) = self.given.front_mut() {
            let _ = oldest.await;
            self.given.pop_front();
        }
    }

    /// No more frames will come: let the consumer end with those it has.
    async fn finish(&mut self) {
        let done = async {
            while let Some(oldest) = self.given.pop_front() {
                if gone_only(oldest.await).is_err() {
                    break;
                }
            }
            true
        };
        let late = async {
            let _ = funga_stroma::sleep(LAST_FRAMES_LIMIT).await;
            false
        };
        if !or(done, late).await {
            funga_stroma::log(&format!(
                "transport: connection {:#x} ends before its consumer was done with it",
                self.id
            ));
        }
    }
}

fn gone_only(answer: Result<(), CallError>) -> Result<(), CallError> {
    match answer {
        Err(e @ CallError::Gone(_)) => Err(e),
        _ => Ok(()),
    }
}

/// Close the socket as the reason says. At the mark or on `Dropped` the socket is terminated at
/// once: a close frame would either be illegal/unwanted or queue behind undrained data. Otherwise
/// what is owed is written (a close frame, or the reply to the peer's), within `deadline`.
async fn close(io: &ConnIo, why: &EndReason, deadline: Duration) {
    let owed = match why {
        EndReason::WriterFailed | EndReason::ConsumerGone | EndReason::TooLarge { .. } => {
            match why.to_close_kind().into_ws_message() {
                Some(m) => Some(m),
                None => return (io.terminate)(),
            }
        }
        EndReason::PeerClosed(CloseKind::Closed { .. } | CloseKind::ClosedNoCode)
        | EndReason::ServerClosed(CloseKind::Closed { .. } | CloseKind::ClosedNoCode) => None,
        EndReason::PeerClosed(CloseKind::Dropped)
        | EndReason::ServerClosed(CloseKind::Dropped)
        | EndReason::HighWater
        | EndReason::Io(_)
        | EndReason::Handshake(_)
        | EndReason::HostNotFound(_) => return (io.terminate)(),
    };
    let finished = or(
        async {
            let mut sink = io.sink.lock().await;
            let sent = match owed {
                Some(m) => sink.send(m).await,
                None => sink.flush().await,
            };
            sent.is_ok()
        },
        async {
            let _ = funga_stroma::sleep(deadline).await;
            false
        },
    )
    .await;
    if !finished {
        (io.terminate)();
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::{
        CloseKind, Connection, DialTarget, Inbound, Listen, MemoryNet, MemoryStream, Outbound, Transport,
        TransportConfig, TransportFace, TransportFacts,
    };
    use async_tungstenite::WebSocketStream;
    use async_tungstenite::tungstenite::Message;
    use funga_stroma::{CallError, In, Key, Plugin, Runtime, Setup, SetupError, ToFamily};
    use futures_util::StreamExt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// Both ends of a connection we make or take: what is written goes out at once.
    #[test]
    fn a_tcp_stream_does_not_hold_small_frames_back() {
        let taken = futures_lite::future::block_on(async {
            let listener = Async::<TcpListener>::bind(([127, 0, 0, 1], 0)).expect("bind");
            let addr = listener.get_ref().local_addr().expect("addr");
            let (made, taken) = futures_lite::future::zip(Async::<TcpStream>::connect(addr), listener.accept()).await;
            [
                TcpWire::new(made.expect("connected")),
                TcpWire::new(taken.expect("accepted").0),
            ]
        });
        for wire in taken {
            assert!(wire.0.get_ref().nodelay().expect("option"));
        }
    }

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
        send.try_send(conn, Outbound::Frame(frame))
    }

    type MemClient = WebSocketStream<MemoryStream>;

    fn run<T: Send + 'static>(rt: &Runtime, fut: impl Future<Output = T> + Send + 'static) -> T {
        rt.block_on(fut).expect("future did not settle on stepped runtime")
    }

    fn connect_stream(rt: &Runtime, stream: MemoryStream, path: &str) -> MemClient {
        let url = format!("ws://memory{path}");
        let (ws, _) = run(rt, async move { async_tungstenite::client_async(url, stream).await }).expect("handshake");
        ws
    }

    async fn next_data(ws: &mut MemClient) -> Option<Message> {
        loop {
            match ws.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Ok(m)) => return Some(m),
                _ => return None,
            }
        }
    }

    fn echo_ok(rt: &Runtime, mut ws: MemClient, text: &str) -> MemClient {
        let msg = Message::text(text.to_owned());
        let expected = msg.clone();
        let (ws, got) = run(rt, async move {
            ws.send(msg).await.expect("send");
            let got = next_data(&mut ws).await;
            (ws, got)
        });
        assert_eq!(got, Some(expected), "echo of {text:?}");
        ws
    }

    fn facts(face: &TransportFace) -> TransportFacts {
        face.facts.get().expect("facts readable").expect("facts published")
    }

    fn members(rt: &Runtime, face: &TransportFace) -> Vec<(u64, Connection)> {
        let fam = face.connections;
        run(rt, async move { fam.range_values_limited(.., 100).await })
    }

    /// If a connection task (`serve_conn`) panics mid-connection, its Drop guard
    /// removes the family member and closes the socket, while other connections keep working.
    #[test]
    fn connection_task_panic_removes_member_and_closes_socket() {
        let rt = Runtime::stepped(41);
        let net = MemoryNet::new();
        let config = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
        let (_, face) = rt.add(EchoServer { config }, "echo").expect("echo server");

        let a = connect_stream(&rt, net.connect(), "/a");
        let c = connect_stream(&rt, net.connect(), "/c");
        let a = echo_ok(&rt, a, "a before");
        let c = echo_ok(&rt, c, "c before");
        let actors_with_two = rt.live_actor_count();

        let (b_stream, b_panic) = net.connect_panicable();
        let b = connect_stream(&rt, b_stream, "/b");
        let mut b = echo_ok(&rt, b, "b before");
        assert_eq!(facts(&face).open, 3);
        let actors_with_three = rt.live_actor_count();
        assert_eq!(
            actors_with_three,
            actors_with_two + 4,
            "one conn = 1 task + outbox + writer + the consumer's echo"
        );

        // Trigger a panic inside `b`'s `serve_conn` task on its next read.
        b_panic.store(true, Ordering::SeqCst);
        let mut b = run(&rt, async move {
            b.send(Message::text("boom")).await.expect("send boom");
            b
        });
        let _ = rt.run_until_settled(1_000_000);

        // `b`'s member must be removed and its socket closed; `a` and `c` stay open.
        let left: Vec<String> = members(&rt, &face).into_iter().map(|(_, c)| c.path).collect();
        assert_eq!(left, ["/a", "/c"], "panicked connection's member must be removed");
        let f = facts(&face);
        assert_eq!(
            (f.open, f.io_errors),
            (2, 1),
            "facts after connection task panic: {f:?}"
        );
        assert_eq!(
            rt.live_actor_count(),
            actors_with_two,
            "panicked connection's task and child actors must be reclaimed"
        );

        // `b`'s socket must close (no hang waiting on a leaked Arc<ConnIo>).
        let b_closed = rt.block_on(async move { next_data(&mut b).await });
        assert_eq!(
            b_closed,
            Ok(None),
            "panicked connection's socket must be closed: {b_closed:?}"
        );

        // Sibling connections keep echoing and new connections are accepted.
        let a = echo_ok(&rt, a, "a after");
        let _c = echo_ok(&rt, c, "c after");
        let d = connect_stream(&rt, net.connect(), "/d");
        let _d = echo_ok(&rt, d, "d after");
        let _a = echo_ok(&rt, a, "a again");
        assert_eq!(facts(&face).open, 3);
    }

    // ConnGuard mid-opened.ask cancellation

    struct SlowOpenHarness {
        table: Table,
        entered_tx: async_channel::Sender<()>,
        gate_rx: async_channel::Receiver<()>,
        opened_calls: Arc<AtomicUsize>,
        ended_calls: Arc<AtomicUsize>,
    }

    #[derive(Clone, Copy, funga_stroma::Face)]
    struct SlowOpenFace {
        opened: To<Opened>,
        ended: To<Ended>,
        deliver: ToFamily<Inbound>,
        send: ToFamily<Outbound>,
        facts: funga_stroma::Read<TransportFacts>,
        conns: funga_stroma::FamilyRead<Connection>,
    }

    impl Plugin for SlowOpenHarness {
        type Face = SlowOpenFace;
        fn build(self, key: Key, s: &mut Setup) -> Result<SlowOpenFace, SetupError> {
            let facts = s.state_with(key.clone(), TransportFacts::default());
            let conns = s.family_slot::<Connection>(key.child("conns"));
            let opened = s.message::<Opened>(key.child("opened"));
            let ended = s.message::<Ended>(key.child("ended"));
            let live = Arc::new(Mutex::new(std::collections::HashSet::<ConnId>::new()));
            let reg = (
                self.table,
                live,
                self.entered_tx,
                self.gate_rx,
                self.opened_calls,
                self.ended_calls,
            );
            s.group(facts)
                .local(reg)
                .on_with(opened, slow_on_opened, conns)
                .on_with(ended, slow_on_ended, conns);
            Ok(SlowOpenFace {
                opened,
                ended,
                deliver: s.to_family_in::<Inbound>(key.child("inbound")),
                send: s.to_family_in::<Outbound>(key.child("outbound")),
                facts: facts.read_only(),
                conns: conns.read_only(),
            })
        }
    }

    type SlowReg = (
        Table,
        Arc<Mutex<std::collections::HashSet<ConnId>>>,
        async_channel::Sender<()>,
        async_channel::Receiver<()>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    );

    async fn slow_on_opened(
        m: In<Opened>,
        f: &mut TransportFacts,
        reg: funga_stroma::Local<SlowReg>,
        conns: funga_stroma::FamilySlot<Connection>,
    ) -> Result<(), CallError> {
        let _ = reg.2.send(()).await;
        let _ = reg.3.recv().await;
        reg.4.fetch_add(1, Ordering::SeqCst);
        let Opened { conn, member } = m.into_inner();
        if !reg.0.mark_opened(conn) {
            return Ok(());
        }
        conns.put(conn, member)?;
        reg.1.lock().insert(conn);
        f.accepted = f.accepted.saturating_add(1);
        f.open = f.open.saturating_add(1);
        Ok(())
    }

    fn slow_on_ended(
        m: In<Ended>,
        f: &mut TransportFacts,
        reg: funga_stroma::Local<SlowReg>,
        conns: funga_stroma::FamilySlot<Connection>,
    ) -> Result<(), CallError> {
        reg.5.fetch_add(1, Ordering::SeqCst);
        let Ended { conn, why } = m.into_inner();
        if !matches!(why, EndReason::Handshake(_)) {
            if !reg.1.lock().contains(&conn) {
                return Ok(());
            }
            conns.remove(conn)?;
            reg.1.lock().remove(&conn);
            f.open = f.open.saturating_sub(1);
        }
        f.io_errors = f.io_errors.saturating_add(1);
        Ok(())
    }

    /// What a [`Shared`] needs of a plugin's setup.
    type OfSetup = (NativeTasks, crate::EndPost);
    struct TaskSpawner {
        ended: To<Ended>,
        tasks: Arc<Mutex<Option<OfSetup>>>,
    }

    impl Plugin for TaskSpawner {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            *self.tasks.lock() = Some((s.native_tasks(), crate::EndPost::new(s, self.ended, MAX_TOLD)?));
            Ok(())
        }
    }

    #[test]
    fn conn_guard_cancel_mid_opened_ask_sends_no_stray_ended() {
        let rt = Runtime::stepped(43);
        let net = MemoryNet::new();
        let table = Table::default();
        let (entered_tx, entered_rx) = async_channel::bounded(1);
        let (gate_tx, gate_rx) = async_channel::bounded(1);
        let opened_calls = Arc::new(AtomicUsize::new(0));
        let ended_calls = Arc::new(AtomicUsize::new(0));
        let (_, harness) = rt
            .add(
                SlowOpenHarness {
                    table: table.clone(),
                    entered_tx,
                    gate_rx,
                    opened_calls: opened_calls.clone(),
                    ended_calls: ended_calls.clone(),
                },
                "slow",
            )
            .expect("slow harness");
        let tasks_slot = Arc::new(Mutex::new(None));
        rt.add(
            TaskSpawner {
                ended: harness.ended,
                tasks: tasks_slot.clone(),
            },
            "spawner",
        )
        .expect("spawner");
        let (tasks, ended) = tasks_slot.lock().take().expect("tasks");

        let sh = Arc::new(Shared {
            common: CommonConfig {
                outbound_high_water: crate::DEFAULT_HIGH_WATER,
                handshake_timeout: Duration::from_secs(5),
                close_timeout: Duration::from_secs(1),
                max_message_size: Some(crate::DEFAULT_MAX_MESSAGE_SIZE),
                max_frame_size: Some(crate::DEFAULT_MAX_FRAME_SIZE),
                ping_interval: None,
                last_look: None,
            },
            who: Who::Everybody,
            max_first_message_size: None,
            id_allocator: ConnIdAllocator::new(),
            deliver: harness.deliver,
            send: harness.send,
            events: None,
            memory: Some(net.clone()),
            opened: harness.opened,
            ended,
            table,
            tasks: tasks.clone(),
        });

        let client_end = net.connect();
        let server_end = run(&rt, async move { net.accept().await });
        let accepted = Accepted {
            wire: Wire(Box::new(server_end)),
            terminate: Arc::new(|| {}),
            peer: "memory:1".into(),
        };
        let _client_ws = run(&rt, async move {
            let fut_srv = serve_conn(1, accepted, sh);
            // Wait deterministically until `slow_on_opened` is paused before `mark_opened(1)`.
            let raced = or(
                async {
                    fut_srv.await;
                    false
                },
                async {
                    let _ = entered_rx.recv().await;
                    true
                },
            );
            let client_fut = async_tungstenite::client_async("ws://memory/ws?password=secret", client_end);
            let (cancelled, client_res) = futures_lite::future::zip(raced, client_fut).await;
            assert!(cancelled, "serve_conn should have been cancelled mid-opened.ask");
            client_res
        });

        // Release `slow_on_opened` now that `serve_conn` was dropped mid-`opened.ask`.
        let _ = gate_tx.try_send(());
        let _ = rt.run_until_settled(100_000);

        assert_eq!(opened_calls.load(Ordering::SeqCst), 1, "slow_on_opened ran once");
        assert_eq!(
            ended_calls.load(Ordering::SeqCst),
            0,
            "no stray Ended when cancelled mid-opened.ask"
        );
        let f = harness.facts.get().expect("readable").expect("published");
        assert_eq!((f.accepted, f.open, f.io_errors), (0, 0, 0), "{f:?}");
        let conns = run(&rt, async move { harness.conns.range_values_limited(.., 10).await });
        assert!(conns.is_empty(), "no member should exist: {conns:?}");
    }

    #[test]
    fn client_task_panic_removes_member_and_keeps_siblings_alive() {
        let rt = Runtime::stepped(45);
        let net = MemoryNet::new();
        let server_cfg = TransportConfig::new(Listen::Memory(net.clone()), Who::Everybody);
        let (_, _server) = rt.add(EchoServer { config: server_cfg }, "srv").expect("srv");

        struct ClientHarness {
            net: MemoryNet,
        }
        impl Plugin for ClientHarness {
            type Face = crate::ClientFace;
            fn build(self, key: Key, s: &mut Setup) -> Result<crate::ClientFace, SetupError> {
                let scope = key.child("inbound");
                let inbound = s.to_family_in::<Inbound>(scope.clone());
                let client = s.add(
                    crate::WsClient {
                        config: crate::ClientConfig::new(),
                        deliver: inbound,
                        events: None,
                        memory: Some(self.net),
                    },
                    "cli",
                )?;
                Ok(client)
            }
        }
        let (_, cli) = rt.add(ClientHarness { net: net.clone() }, "cli").expect("cli");

        let connect = cli.connect;
        let a = run(&rt, async move {
            connect
                .ask(crate::Connect {
                    target: DialTarget::Memory,
                    uri: "ws://memory/a".into(),
                })
                .await
        })
        .expect("ask")
        .expect("ok");
        // `Connect` answers before the connection is made, and the next one made is the one that panics.
        let _ = rt.run_until_settled(200_000);

        let b_panic = Arc::new(AtomicBool::new(false));
        net.arm_next_client_panic(b_panic.clone());
        let b = run(&rt, async move {
            connect
                .ask(crate::Connect {
                    target: DialTarget::Memory,
                    uri: "ws://memory/b".into(),
                })
                .await
        })
        .expect("ask")
        .expect("ok");
        let _ = rt.run_until_settled(200_000);
        let c = run(&rt, async move {
            connect
                .ask(crate::Connect {
                    target: DialTarget::Memory,
                    uri: "ws://memory/c".into(),
                })
                .await
        })
        .expect("ask")
        .expect("ok");
        let _ = rt.run_until_settled(200_000);
        assert_eq!(cli.facts.get().expect("r").expect("p").open, 3);

        // Trigger panic in `b`'s `connect_conn` task on next read.
        b_panic.store(true, Ordering::SeqCst);
        let send = cli.send;
        let _ = run(&rt, async move {
            send.send(b, Outbound::Frame(Frame::Text("boom".into()))).await
        });
        let _ = rt.run_until_settled(1_000_000);

        let f = cli.facts.get().expect("r").expect("p");
        assert_eq!((f.open, f.io_errors), (2, 1), "only panicked client ended: {f:?}");
        let left: Vec<u64> = run(&rt, async move { cli.connections.range_values_limited(.., 10).await })
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(left, [a, c], "siblings remain open");

        // Closing sibling `a` cleanly succeeds, proving client plugin stayed healthy.
        let _ = run(&rt, async move {
            send.send(a, Outbound::Close(CloseKind::ClosedNoCode)).await
        });
        let _ = rt.run_until_settled(200_000);
        let f = cli.facts.get().expect("r").expect("p");
        assert_eq!((f.open, f.closed_by_server), (1, 1), "{f:?}");
    }

    #[test]
    fn strip_uri_and_validate_ws_uri() {
        assert_eq!(strip_uri_query("/ws?password=secret#frag"), "/ws");
        assert_eq!(strip_uri_query("ws://127.0.0.1:9000/ws?key=abc#x"), "/ws");
        assert_eq!(strip_uri_query("ws://127.0.0.1:9000?password=s"), "/");
        assert_eq!(strip_uri_query("/plain"), "/plain");

        assert!(validate_ws_uri("ws://127.0.0.1:8080/ws?x=1").is_ok());
        assert!(validate_ws_uri("WS://localhost/ws").is_ok());
        let tls_err = validate_ws_uri("wss://secret.host/ws?password=pw").expect_err("wss must fail");
        assert!(
            !tls_err.contains("pw") && !tls_err.contains("secret.host"),
            "must redact uri: {tls_err}"
        );
        assert!(tls_err.contains("TLS"), "must name TLS: {tls_err}");
        assert!(validate_ws_uri("http://127.0.0.1/ws").is_err());
        assert!(validate_ws_uri("ws://").is_err());
        assert!(validate_ws_uri("ws://host/ws\n").is_err());
    }
}
