//! One connection's outbound side: its queue and high-water mark, and the two actors mounted for
//! its family member (the outbox takes sends, the writer writes them to the socket).

use crate::meter::Meter;
use crate::{CloseKind, ConnId, EndReason, Frame, LastLook, Outbound};
use async_tungstenite::tungstenite::Message;
use funga_stroma::{In, Key, Local, Message as P5Message, Setup, SetupError, To, local};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Poll, Waker};

type Sink = async_tungstenite::WebSocketSender<crate::pump::Wire>;

struct TableEntry {
    io: Arc<ConnIo>,
    /// Set to `true` by `on_opened` under the table lock before `conns.put`, so cancellation
    /// mid-`opened.ask` agrees on whether `Ended` must be sent.
    opened: bool,
}

/// Connections whose handshake is done, for the child mounted per member to find its socket and
/// for `on_opened` to coordinate cancellation safely with `ConnGuard`.
// outside the runtime: transport owns the live socket and outbox table shared with native I/O tasks and ConnBuffers
#[derive(Clone, Default)]
pub(crate) struct Table(Arc<Mutex<HashMap<ConnId, TableEntry>>>);

impl Table {
    pub(crate) fn get(&self, id: ConnId) -> Option<Arc<ConnIo>> {
        self.0.lock().get(&id).map(|e| e.io.clone())
    }
    pub(crate) fn insert(&self, io: Arc<ConnIo>) {
        self.0.lock().insert(io.id, TableEntry { io, opened: false });
    }
    /// Mark `id` as claimed by `on_opened`. Returns `false` if the task already cancelled and
    /// removed the entry before `on_opened` ran.
    pub(crate) fn mark_opened(&self, id: ConnId) -> bool {
        let mut guard = self.0.lock();
        match guard.get_mut(&id) {
            Some(entry) => {
                entry.opened = true;
                true
            }
            None => false,
        }
    }
    /// Remove `id` and return whether `on_opened` had already claimed it.
    pub(crate) fn remove_returning_opened(&self, id: ConnId) -> bool {
        self.0.lock().remove(&id).is_some_and(|e| e.opened)
    }
    pub(crate) fn remove(&self, id: ConnId) {
        let _ = self.remove_returning_opened(id);
    }
    /// Return live outbound bytes accepted and not yet written to `id`, or `None` if unknown or ended.
    pub(crate) fn buffered_bytes(&self, id: ConnId) -> Option<usize> {
        self.get(id)?.buffered_bytes()
    }
}

/// The outbound side of one connection, shared by its outbox, its writer and its task.
pub(crate) struct ConnIo {
    pub(crate) id: ConnId,
    pub(crate) sink: async_lock::Mutex<Sink>,
    out: Mutex<OutQueue>,
    /// Mirror of `OutQueue::bytes`, updated under `out` so readers never block on `out`.
    buffered: AtomicUsize,
    /// Mirror of `OutQueue::ended`, set before clearing `buffered` so readers return `None`.
    ended: AtomicBool,
    /// A `Flush` is on its way to the writer, or the writer is draining.
    flush_pending: AtomicBool,
    flush_tx: Mutex<Option<To<Flush>>>,
    end_tx: async_channel::Sender<EndReason>,
    pub(crate) terminate: Arc<dyn Fn() + Send + Sync>,
    high_water: usize,
    last_look: Option<LastLook>,
    /// Of what comes in, if this end took the connection.
    pub(crate) meter: Option<Meter>,
}

enum OutItem {
    Command(Outbound),
    Ping(Vec<u8>),
}

#[derive(Default)]
struct OutQueue {
    items: VecDeque<OutItem>,
    /// Bytes accepted and not yet written to the socket: queued, plus the frame being written.
    bytes: usize,
    ended: bool,
    /// Who waits in [`ConnIo::drained_to`]: woken as bytes are written, and at the end.
    waiting: Vec<Waker>,
}

enum Pushed {
    /// Queued; the writer must be told.
    Wake,
    /// Queued; the writer has been told already.
    Queued,
    /// Not queued: the connection has ended (perhaps just now, at the mark or via `Terminate`).
    Refused,
}

fn cost(item: &OutItem) -> usize {
    match item {
        OutItem::Command(Outbound::Frame(f)) => f.len(),
        OutItem::Command(Outbound::Close(_) | Outbound::Terminate) | OutItem::Ping(_) => 0,
    }
}

impl ConnIo {
    pub(crate) fn new(
        id: ConnId,
        sink: Sink,
        terminate: Arc<dyn Fn() + Send + Sync>,
        high_water: usize,
        last_look: Option<LastLook>,
        meter: Option<Meter>,
    ) -> (Arc<Self>, async_channel::Receiver<EndReason>) {
        let (end_tx, end_rx) = async_channel::bounded(1);
        let io = ConnIo {
            id,
            sink: async_lock::Mutex::new(sink),
            out: Mutex::new(OutQueue::default()),
            buffered: AtomicUsize::new(0),
            ended: AtomicBool::new(false),
            flush_pending: AtomicBool::new(false),
            flush_tx: Mutex::new(None),
            end_tx,
            terminate,
            high_water,
            last_look,
            meter,
        };
        (Arc::new(io), end_rx)
    }

    /// Lock-free snapshot of accepted outbound bytes (queued plus in-flight), or `None` once ended.
    pub(crate) fn buffered_bytes(&self) -> Option<usize> {
        let bytes = self.buffered.load(Ordering::Acquire);
        if self.ended.load(Ordering::Acquire) {
            None
        } else {
            Some(bytes)
        }
    }

    /// End the connection. The first reason wins; the connection's task acts on it.
    pub(crate) fn end(&self, why: EndReason) {
        let waiting = {
            let mut q = self.out.lock();
            q.ended = true;
            q.items.clear();
            q.bytes = 0;
            // Publish `ended` before zeroing `buffered` so concurrent readers never see a
            // spurious `Some(0)` after `end()` cleared the queue.
            self.ended.store(true, Ordering::Release);
            self.buffered.store(0, Ordering::Release);
            std::mem::take(&mut q.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
        let _ = self.end_tx.try_send(why);
    }

    /// Attach the member's `Flush` slot once `conn::wire` mounts; if a keepalive ping was already
    /// queued before mount, wake the writer now.
    fn set_flush(&self, flush: To<Flush>) {
        *self.flush_tx.lock() = Some(flush);
        let has_items = !self.out.lock().items.is_empty();
        if has_items && self.flush_pending.load(Ordering::SeqCst) {
            self.send_flush();
        }
    }

    fn send_flush(&self) {
        let maybe_flush = *self.flush_tx.lock();
        let Some(flush) = maybe_flush else {
            // `conn::wire` has not mounted yet; keep `flush_pending` set so `set_flush` wakes it.
            return;
        };
        if flush.try_send(Flush).is_err() {
            // A drain waiter may be the only sender. Never wait for another
            // frame to wake this writer after a refused notification.
            self.end(EndReason::WriterFailed);
        }
    }

    /// Queue a WebSocket protocol `Ping` frame (does not count against data high-water).
    pub(crate) fn push_ping(&self, payload: Vec<u8>) -> bool {
        let mut q = self.out.lock();
        if q.ended {
            return false;
        }
        q.items.push_back(OutItem::Ping(payload));
        drop(q);
        if !self.flush_pending.swap(true, Ordering::SeqCst) {
            self.send_flush();
        }
        true
    }

    fn push(&self, item: Outbound) -> Pushed {
        if matches!(item, Outbound::Terminate) {
            self.end(EndReason::ServerClosed(CloseKind::Dropped));
            return Pushed::Refused;
        }
        let item = OutItem::Command(item);
        let len = cost(&item);
        let mut q = self.out.lock();
        if q.ended {
            return Pushed::Refused;
        }
        if q.bytes.saturating_add(len) > self.high_water {
            drop(q);
            self.end(EndReason::HighWater);
            return Pushed::Refused;
        }
        q.bytes = q.bytes.saturating_add(len);
        self.buffered.store(q.bytes, Ordering::Release);
        q.items.push_back(item);
        drop(q);
        if self.flush_pending.swap(true, Ordering::SeqCst) {
            Pushed::Queued
        } else {
            Pushed::Wake
        }
    }

    fn pop(&self) -> Option<OutItem> {
        let mut q = self.out.lock();
        if q.ended { None } else { q.items.pop_front() }
    }

    fn written(&self, len: usize) {
        let mut q = self.out.lock();
        q.bytes = q.bytes.saturating_sub(len);
        self.buffered.store(q.bytes, Ordering::Release);
        let waiting = std::mem::take(&mut q.waiting);
        drop(q);
        waiting.into_iter().for_each(Waker::wake);
    }

    /// Wait until no more than `bytes` wait to be written (`true`), or the connection has ended (`false`).
    pub(crate) async fn drained_to(&self, bytes: usize) -> bool {
        std::future::poll_fn(|cx| {
            let mut q = self.out.lock();
            if q.ended {
                return Poll::Ready(false);
            }
            if q.bytes <= bytes {
                return Poll::Ready(true);
            }
            q.waiting.push(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// Wake the writer: there is something in the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, P5Message)]
#[message(name = "transport/Flush@1", key = (), reply = ())]
struct Flush;

/// The child mounted for one member: its outbox (taking `Outbound` by the member's key) and its
/// writer. Removing the member removes both.
pub(crate) fn wire(s: &mut Setup, scope: Key, id: ConnId, io: Arc<ConnIo>) -> Result<(), SetupError> {
    let out = s.message_in::<Outbound>(scope, id);
    let flush = s.private_message::<Flush>(());
    io.set_flush(flush);
    s.actor(on_outbound, (out, local(io.clone())));
    s.actor(write_out, (flush, local(io)));
    Ok(())
}

/// Never waits on the socket: queues the request, terminates immediately, or ends at the mark.
fn on_outbound(m: In<Outbound>, io: Local<Arc<ConnIo>>) -> Result<(), funga_stroma::CallError> {
    let io = Arc::clone(&io);
    let item = m.into_inner();
    funga_stroma::at_commit(move || {
        if let Pushed::Wake = io.push(item) {
            io.send_flush();
        }
    })
}

/// Writes what is queued, in order. A failure in the middle of a frame leaves the stream with a
/// partial frame on it, so the connection is ended ([`MidSend`]) and closed with 1011.
async fn write_out(_: In<Flush>, io: Local<Arc<ConnIo>>) {
    let io = Arc::clone(&io);
    let mut sink = io.sink.lock().await;
    loop {
        io.flush_pending.store(false, Ordering::SeqCst);
        let Some(item) = io.pop() else { return };
        let mid = MidSend::arm(&io);
        let len = cost(&item);
        let item = match (item, &io.last_look) {
            (OutItem::Command(Outbound::Frame(frame)), Some(last)) => match last.look(io.id, frame) {
                Some(frame) => OutItem::Command(Outbound::Frame(frame)),
                None => {
                    mid.disarm();
                    io.written(len);
                    continue;
                }
            },
            (item, _) => item,
        };
        let (message, closing) = match item {
            OutItem::Command(Outbound::Frame(Frame::Text(t))) => (Some(Message::text(t)), None),
            OutItem::Command(Outbound::Frame(Frame::Binary(b))) => (Some(Message::binary(b)), None),
            OutItem::Command(Outbound::Close(kind)) => {
                let sanitized = kind.sanitize_for_wire();
                let msg = sanitized.clone().into_ws_message();
                (msg, Some(sanitized))
            }
            OutItem::Command(Outbound::Terminate) => (None, Some(CloseKind::Dropped)),
            OutItem::Ping(payload) => (Some(Message::Ping(payload.into())), None),
        };
        let Some(message) = message else {
            mid.disarm();
            io.written(len);
            let why = closing.unwrap_or(CloseKind::Dropped);
            return io.end(EndReason::ServerClosed(why));
        };
        let sent = sink.send(message).await;
        mid.disarm();
        match (sent, closing) {
            (Err(e), _) => return io.end(EndReason::Io(e.to_string())),
            (Ok(()), Some(kind)) => {
                io.written(len);
                return io.end(EndReason::ServerClosed(kind));
            }
            (Ok(()), None) => io.written(len),
        }
    }
}

/// Armed while a frame is being written. Dropped armed means the writer stopped in the middle of
/// a send (its handler failed or was cancelled): the connection is ended as `WriterFailed`.
struct MidSend<'a> {
    io: &'a ConnIo,
    armed: bool,
}

impl<'a> MidSend<'a> {
    fn arm(io: &'a ConnIo) -> Self {
        Self { io, armed: true }
    }
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for MidSend<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.io.end(EndReason::WriterFailed);
        }
    }
}
