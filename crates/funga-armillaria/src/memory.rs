//! An in-process network: byte pipes with a bounded buffer, like a socket's.
//!
//! It is what the stepped runtime's tests listen on. Everything above the byte stream (the
//! WebSocket handshake and framing, the high-water mark, the actors) is the same code as on TCP,
//! and every wake-up comes from the other end of a pipe, so a stepped run is repeatable.

use futures_lite::io::{AsyncRead, AsyncWrite};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

/// Bytes one direction of a pipe holds before a write waits (a socket's send buffer, roughly).
pub const PIPE_CAPACITY: usize = 64 * 1024;

/// A network that lives in this process. Clone it to hand the same network to a listener and to
/// clients.
#[derive(Clone, Default)]
pub struct MemoryNet {
    inner: Arc<Mutex<Pending>>,
}

#[derive(Default)]
struct Pending {
    streams: VecDeque<MemoryStream>,
    next_peer: u64,
    waker: Option<Waker>,
    #[cfg(test)]
    next_client_panic: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl MemoryNet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Test-only: open a connection whose server-side stream panics on its next read once the
    /// returned flag is set. Used to verify that a panic inside the connection task does not leak
    /// its family member or socket.
    #[cfg(test)]
    pub(crate) fn connect_panicable(&self) -> (MemoryStream, Arc<std::sync::atomic::AtomicBool>) {
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = self.connect_inner(Some(flag.clone()), None);
        (client, flag)
    }

    /// Test-only: arm a panic-on-read flag onto the next `connect()`ed client-side stream, to
    /// verify that a panic in one `WsClient` connection task never kills siblings.
    #[cfg(test)]
    pub(crate) fn arm_next_client_panic(&self, flag: Arc<std::sync::atomic::AtomicBool>) {
        self.inner.lock().next_client_panic = Some(flag);
    }

    /// Open a connection to whoever listens on this network. The other end waits in the
    /// listener's queue until it is accepted.
    pub fn connect(&self) -> MemoryStream {
        #[cfg(test)]
        let client_panic = self.inner.lock().next_client_panic.take();
        self.connect_inner(
            #[cfg(test)]
            None,
            #[cfg(test)]
            client_panic,
        )
    }

    fn connect_inner(
        &self,
        #[cfg(test)] server_panic_on_read: Option<Arc<std::sync::atomic::AtomicBool>>,
        #[cfg(test)] client_panic_on_read: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> MemoryStream {
        let a = Arc::new(Mutex::new(Half::default()));
        let b = Arc::new(Mutex::new(Half::default()));
        let mut p = self.inner.lock();
        p.next_peer = p.next_peer.saturating_add(1);
        let peer = format!("memory:{}", p.next_peer);
        p.streams.push_back(MemoryStream {
            rx: b.clone(),
            tx: a.clone(),
            peer: peer.clone(),
            #[cfg(test)]
            panic_on_read: server_panic_on_read,
        });
        if let Some(w) = p.waker.take() {
            w.wake();
        }
        MemoryStream {
            rx: a,
            tx: b,
            peer,
            #[cfg(test)]
            panic_on_read: client_panic_on_read,
        }
    }

    /// The next connection made with [`MemoryNet::connect`].
    pub async fn accept(&self) -> MemoryStream {
        std::future::poll_fn(|cx| {
            let mut p = self.inner.lock();
            match p.streams.pop_front() {
                Some(s) => Poll::Ready(s),
                None => {
                    p.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

#[derive(Default)]
struct Half {
    buf: VecDeque<u8>,
    /// The writing end closed: a reader sees the end of the stream once the buffer is empty.
    closed: bool,
    /// Terminated: buffered bytes are gone and both ends fail at once.
    reset: bool,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

impl Half {
    fn wake_all(&mut self) {
        if let Some(w) = self.read_waker.take() {
            w.wake();
        }
        if let Some(w) = self.write_waker.take() {
            w.wake();
        }
    }
}

/// One end of an in-process connection. Dropping it closes the connection gracefully.
pub struct MemoryStream {
    rx: Arc<Mutex<Half>>,
    tx: Arc<Mutex<Half>>,
    peer: String,
    #[cfg(test)]
    panic_on_read: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl MemoryStream {
    /// A name for the other end, `memory:<n>`.
    pub fn peer(&self) -> &str {
        &self.peer
    }

    /// Something that ends this connection abruptly, both ways, from anywhere.
    pub(crate) fn terminator(&self) -> impl Fn() + Send + Sync + 'static {
        let (rx, tx) = (self.rx.clone(), self.tx.clone());
        move || {
            for h in [&rx, &tx] {
                let mut h = h.lock();
                h.reset = true;
                h.buf.clear();
                h.wake_all();
            }
        }
    }
}

impl Drop for MemoryStream {
    fn drop(&mut self) {
        for h in [&self.rx, &self.tx] {
            let mut h = h.lock();
            h.closed = true;
            h.wake_all();
        }
    }
}

impl AsyncRead for MemoryStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, out: &mut [u8]) -> Poll<io::Result<usize>> {
        #[cfg(test)]
        #[allow(clippy::panic)]
        if self
            .panic_on_read
            .as_ref()
            .is_some_and(|f| f.swap(false, std::sync::atomic::Ordering::SeqCst))
        {
            panic!("injected connection task panic");
        }
        let mut h = self.rx.lock();
        if h.reset {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        if h.buf.is_empty() {
            if h.closed {
                return Poll::Ready(Ok(0));
            }
            h.read_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let mut n = 0;
        for slot in out.iter_mut() {
            match h.buf.pop_front() {
                Some(b) => {
                    *slot = b;
                    n += 1;
                }
                None => break,
            }
        }
        if let Some(w) = h.write_waker.take() {
            w.wake();
        }
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for MemoryStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let mut h = self.tx.lock();
        if h.reset || h.closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let room = PIPE_CAPACITY.saturating_sub(h.buf.len());
        if room == 0 {
            h.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = room.min(data.len());
        h.buf.extend(data.iter().take(n));
        if let Some(w) = h.read_waker.take() {
            w.wake();
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut h = self.tx.lock();
        h.closed = true;
        h.wake_all();
        Poll::Ready(Ok(()))
    }
}
