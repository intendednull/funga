//! What comes before a connection: the head of its request, and who is asked about it.
//!
//! A web page can open a WebSocket to any address, this machine's own included, and no browser asks whether it may. So a
//! listener must choose [`Who::Everybody`] or [`Who::Asked`]; with a [`Gate`], the head is read here first and shown to
//! the gate, and only what it takes gets a handshake. It also sees requests that want no WebSocket, and answers them as it
//! likes.
//!
//! The head is read by the same parser as the handshake behind it uses, so that both see the same request.
//!
//! A plain request that wants more than a [`Reply`] (such as a download) can be handed to a [`Taker`], which the consumer's
//! gate names ([`Verdict::Hand`]) once it has checked the request. It receives the [`Request`] and the stream from behind
//! the head on, and as much time as it needs: the handshake's limit ends with the gate's answer.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_tungstenite::WebSocketStream;
use async_tungstenite::tungstenite::handshake::server::{Request as Upgrade, Response};
use async_tungstenite::tungstenite::http::{HeaderValue, StatusCode, header::SEC_WEBSOCKET_PROTOCOL};
use async_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use futures_lite::future::or;
use futures_lite::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use futures_util::StreamExt;
use zeroize::Zeroizing;

use crate::meter::{Meter, Metered};
use crate::pump::{Wire, strip_uri_query};

/// Maximum HTTP request head size in bytes (16 KiB).
const MAX_HEAD: usize = 16 * 1024;
/// What the handshake takes, too.
const MAX_HEADERS: usize = 124;
/// How long, and how much of what a client still sends, is waited for after an answer. Closed with something unread, a
/// socket takes the answer back.
const LINGER: Duration = Duration::from_secs(1);
const LINGER_BYTES: usize = 64 * 1024;

/// The head of a request. Its headers can hold a password: `Debug` shows only their names, and what was read of them is
/// wiped from memory when it is no longer needed.
pub struct Request {
    pub peer: String,
    pub method: String,
    /// As it was sent, with the query.
    pub target: String,
    /// Names in lower case, in the order they came. Invalid UTF-8 in a value is replaced.
    headers: Vec<(String, Zeroizing<String>)>,
    http_1_1: bool,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("Request")
            .field("peer", &self.peer)
            .field("method", &self.method)
            .field("path", &self.path())
            .field("headers", &names)
            .finish_non_exhaustive()
    }
}

impl Request {
    /// One that nobody has sent, to ask a gate about.
    pub fn new(method: &str, target: &str, headers: &[(&str, &str)]) -> Self {
        let headers = headers
            .iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), Zeroizing::new((*value).to_owned())))
            .collect();
        Self {
            peer: "nobody".to_owned(),
            method: method.to_owned(),
            target: target.to_owned(),
            headers,
            http_1_1: true,
        }
    }

    /// The target without its query.
    pub fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or_default()
    }

    /// All the values of `name`, which is in lower case.
    pub fn all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.headers
            .iter()
            .filter(move |(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// The first value of `name`.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    /// The elements of `name` as a list by commas, over all of its lines.
    pub fn list<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.all(name)
            .flat_map(|v| v.split(','))
            .map(str::trim)
            .filter(|v| !v.is_empty())
    }

    /// Whether it wants to be a WebSocket. Whether it can be one is looked at after a gate has taken it.
    pub fn wants_websocket(&self) -> bool {
        self.list("upgrade").any(|v| v.eq_ignore_ascii_case("websocket"))
    }

    fn can_upgrade(&self) -> bool {
        self.http_1_1
            && self.method == "GET"
            && self.wants_websocket()
            && self.list("connection").any(|v| v.eq_ignore_ascii_case("upgrade"))
            && self.header("sec-websocket-version") == Some("13")
            && self.header("sec-websocket-key").is_some()
    }
}

/// An answer that is no WebSocket. The connection ends with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub status: u16,
    pub content_type: &'static str,
    pub body: String,
}

impl Reply {
    pub fn new(status: u16, content_type: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type,
            body: body.into(),
        }
    }

    fn bad_request() -> Self {
        Self::new(400, "text/plain", "Bad Request")
    }

    fn text(&self) -> String {
        let phrase = StatusCode::from_u16(self.status)
            .ok()
            .and_then(|s| s.canonical_reason())
            .unwrap_or("Unknown");
        let (status, kind, length) = (self.status, self.content_type, self.body.len());
        format!(
            "HTTP/1.1 {status} {phrase}\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {length}\r\n\r\n{}",
            self.body
        )
    }
}

/// What becomes of a request. `protocol` is the one of its `Sec-WebSocket-Protocol` that is agreed to.
#[derive(Clone, PartialEq, Eq)]
pub enum Verdict {
    /// It is a connection from here on. `admitted` is told to the consumer with it ([`crate::Connection::admitted`]).
    Take {
        protocol: Option<String>,
        admitted: bool,
    },
    /// It is made a WebSocket and closed at once: a page is not told the status of an answer, but this it is.
    TakeAndClose {
        protocol: Option<String>,
        code: u16,
        reason: &'static str,
    },
    Answer(Reply),
    Hand(Taker),
}

impl fmt::Debug for Verdict {
    /// Without the protocol, which can hold a password.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Verdict::Take { admitted, .. } => f
                .debug_struct("Take")
                .field("admitted", admitted)
                .finish_non_exhaustive(),
            Verdict::TakeAndClose { code, reason, .. } => f
                .debug_struct("TakeAndClose")
                .field("code", code)
                .field("reason", reason)
                .finish_non_exhaustive(),
            Verdict::Answer(reply) => f.debug_tuple("Answer").field(reply).finish(),
            Verdict::Hand(_) => f.write_str("Hand"),
        }
    }
}

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Answers a request itself, on the connection's own stream. The connection ends when it returns.
#[derive(Clone)]
pub struct Taker(Arc<dyn Fn(Request, Stream) -> Work + Send + Sync>);

impl Taker {
    pub fn new<F: Future<Output = ()> + Send + 'static>(
        take: impl Fn(Request, Stream) -> F + Send + Sync + 'static,
    ) -> Self {
        Taker(Arc::new(move |request, stream| Box::pin(take(request, stream))))
    }
}

impl PartialEq for Taker {
    /// The same one, not one like it.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Taker {}

/// The bytes of a connection whose request was handed over.
pub struct Stream(Wire);

impl Stream {
    /// Says that no more comes, and lets the other side finish: closed with something unread, a socket takes back what it sent.
    pub async fn end(mut self) {
        if self.0.flush().await.is_err() || self.0.close().await.is_err() {
            return;
        }
        let rest = async {
            let (mut part, mut left) = ([0u8; 4096], LINGER_BYTES);
            while let Ok(n @ 1..) = self.0.read(&mut part).await {
                left = left.saturating_sub(n);
                if left == 0 {
                    return;
                }
            }
        };
        or(rest, waited(LINGER)).await;
    }
}

impl AsyncRead for Stream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
}

/// Is asked about each request before anything else is done with it, in the connection's own task: it may take a moment, and
/// does not wait.
#[derive(Clone)]
pub struct Gate(Arc<dyn Fn(&Request) -> Verdict + Send + Sync>);

impl Gate {
    pub fn ask(&self, request: &Request) -> Verdict {
        (self.0)(request)
    }

    pub fn new(ask: impl Fn(&Request) -> Verdict + Send + Sync + 'static) -> Self {
        Gate(Arc::new(ask))
    }
}

impl fmt::Debug for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Gate")
    }
}

/// Who may connect to a listener.
#[derive(Clone, Debug)]
pub enum Who {
    /// Every WebSocket upgrade is accepted; plain HTTP requests get `426 Upgrade Required`.
    Everybody,
    /// The gate decides each incoming request before the WebSocket handshake runs.
    Asked(Gate),
}

/// Without a gate: every WebSocket, and nothing else.
fn anybody(request: &Request) -> Verdict {
    if request.wants_websocket() {
        Verdict::Take {
            protocol: None,
            admitted: false,
        }
    } else {
        Verdict::Answer(Reply::new(426, "text/plain", "Upgrade Required"))
    }
}

/// A connection that was taken.
pub(crate) struct Entered {
    pub(crate) ws: WebSocketStream<Wire>,
    pub(crate) path: String,
    pub(crate) admitted: bool,
}

/// What became of a request that was not refused.
pub(crate) enum Came {
    In(Box<Entered>),
    /// It is somebody else's now; this does the work.
    Handed(Work),
}

/// From the first byte to the end of the handshake. An error: why it is no connection; whoever asked has been told.
pub(crate) async fn enter(
    mut wire: Wire,
    peer: &str,
    who: &Who,
    config: WebSocketConfig,
    meter: &Meter,
) -> Result<Came, String> {
    let (request, mut read, head) = match head(&mut wire, peer).await {
        Ok(it) => it,
        Err(Unread::Refused(reply, why)) => {
            answer(wire, &reply).await;
            return Err(why.to_owned());
        }
        Err(Unread::Gone(why)) => return Err(why),
    };
    let verdict = match who {
        Who::Everybody => anybody(&request),
        Who::Asked(gate) => gate.ask(&request),
    };
    let (protocol, admitted, close) = match verdict {
        Verdict::Answer(reply) => {
            answer(wire, &reply).await;
            return Err(format!("answered with {}", reply.status));
        }
        Verdict::Hand(taker) => {
            if read.len() == head {
                read = Zeroizing::default();
            }
            let stream = Stream(Wire::new(Again {
                read,
                at: head,
                head,
                wire,
            }));
            return Ok(Came::Handed((taker.0)(request, stream)));
        }
        Verdict::Take { protocol, admitted } => (protocol, admitted, None),
        Verdict::TakeAndClose { protocol, code, reason } => (protocol, false, Some((code, reason))),
    };
    if !request.can_upgrade() {
        answer(wire, &Reply::bad_request()).await;
        return Err("it is no request for a WebSocket".to_owned());
    }
    let path = strip_uri_query(&request.target);
    drop(request);
    // Only what is a word of its own can be said back. (A value that is none is no protocol either.)
    let protocol = protocol.and_then(|p| HeaderValue::from_str(&p).ok());
    #[allow(clippy::result_large_err)] // the handshake's own type
    let agree = move |_: &Upgrade, mut response: Response| {
        if let Some(protocol) = protocol {
            response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, protocol);
        }
        Ok(response)
    };
    let wire = Wire::new(Metered::new(
        Again {
            read,
            at: 0,
            head,
            wire,
        },
        head,
        meter.clone(),
    ));
    let mut ws = async_tungstenite::accept_hdr_async_with_config(wire, agree, Some(config))
        .await
        .map_err(|e| e.to_string())?;
    if let Some((code, reason)) = close {
        let _ = ws
            .close(Some(CloseFrame {
                code: code.into(),
                reason: reason.into(),
            }))
            .await;
        // Until the other side has closed, too, or for as long as after any answer.
        let over = async { while ws.next().await.is_some_and(|m| m.is_ok()) {} };
        or(over, waited(LINGER)).await;
        return Err(format!("closed with {code} ({reason})"));
    }
    Ok(Came::In(Box::new(Entered { ws, path, admitted })))
}

async fn waited(time: Duration) {
    let _ = funga_stroma::sleep(time).await;
}

enum Unread {
    Refused(Reply, &'static str),
    /// There is nobody to answer.
    Gone(String),
}

/// The request, everything that was read, and how much of that is the head.
async fn head(wire: &mut Wire, peer: &str) -> Result<(Request, Zeroizing<Vec<u8>>, usize), Unread> {
    // As large as it can become: a buffer that grows leaves its old bytes behind.
    let mut read = Zeroizing::new(Vec::with_capacity(MAX_HEAD));
    let mut part = Zeroizing::new([0u8; 4096]);
    loop {
        let room = MAX_HEAD.saturating_sub(read.len()).min(part.len());
        if room == 0 {
            return Err(Unread::Refused(
                Reply::new(431, "text/plain", "Request Header Fields Too Large"),
                "its head is too long",
            ));
        }
        let n = wire
            .read(part.get_mut(..room).unwrap_or_default())
            .await
            .map_err(|e| Unread::Gone(e.to_string()))?;
        if n == 0 {
            return Err(Unread::Gone("it ended before its head did".to_owned()));
        }
        read.extend_from_slice(part.get(..n).unwrap_or_default());
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut parsed = httparse::Request::new(&mut headers);
        let length = match parsed.parse(&read) {
            Ok(httparse::Status::Complete(length)) => length,
            Ok(httparse::Status::Partial) => continue,
            Err(httparse::Error::TooManyHeaders) => {
                return Err(Unread::Refused(
                    Reply::new(431, "text/plain", "Request Header Fields Too Large"),
                    "it has too many headers",
                ));
            }
            Err(_) => return Err(Unread::Refused(Reply::bad_request(), "it is no HTTP request")),
        };
        let headers = parsed
            .headers
            .iter()
            .map(|h| {
                (
                    h.name.to_ascii_lowercase(),
                    Zeroizing::new(String::from_utf8_lossy(h.value).trim().to_owned()),
                )
            })
            .collect();
        let request = Request {
            peer: peer.to_owned(),
            method: parsed.method.unwrap_or_default().to_owned(),
            target: parsed.path.unwrap_or_default().to_owned(),
            headers,
            http_1_1: parsed.version == Some(1),
        };
        return Ok((request, read, length));
    }
}

/// Writes it, and ends the connection.
async fn answer(mut wire: Wire, reply: &Reply) {
    if wire.write_all(reply.text().as_bytes()).await.is_ok() {
        Stream(wire).end().await;
    }
}

/// A wire with what was read from it put back. The head comes alone: what an eager client has sent behind it already is for
/// the connection, and the handshake would not know what to do with it.
struct Again {
    read: Zeroizing<Vec<u8>>,
    at: usize,
    head: usize,
    wire: Wire,
}

impl AsyncRead for Again {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.read.is_empty() {
            return Pin::new(&mut this.wire).poll_read(cx, buf);
        }
        let to = if this.at < this.head {
            this.head
        } else {
            this.read.len()
        };
        let rest = this.read.get(this.at..to).unwrap_or_default();
        let n = rest.len().min(buf.len());
        if let (Some(to), Some(from)) = (buf.get_mut(..n), rest.get(..n)) {
            to.copy_from_slice(from);
        }
        this.at = this.at.saturating_add(n);
        if this.at >= this.read.len() {
            this.read = Zeroizing::default();
        }
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Again {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.wire).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.wire).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.wire).poll_close(cx)
    }
}
