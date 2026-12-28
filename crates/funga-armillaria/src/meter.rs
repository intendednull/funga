//! How large a message may be, counted where the bytes come in.
//!
//! The WebSocket library has one limit for a connection's whole life, and makes room for a frame as soon as it knows how long it is. So a connection
//! of which nothing is known yet could have as much of our memory as one that may send large things. Here the frames' heads are read on their way
//! to the library, with a limit that the consumer lifts once it knows who is there ([`ConnBuffers::let_send_all`](crate::ConnBuffers::let_send_all)).
//! What would go over it is held back before the library has seen how long it is, and nothing more is read: the other side waits, as with a slow reader.
//!
//! Whoever is refused is told why (1009). A socket that is closed with something unread takes back what it has said last, so what the other side
//! still sends is thrown away for a while.

use futures_lite::io::{AsyncRead, AsyncWrite};
use parking_lot::Mutex;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

/// The limit of one connection. The wire counts by it; who reads the connection is told by it.
#[derive(Clone)]
pub(crate) struct Meter(Arc<Mutex<Limit>>);

struct Limit {
    /// Of one message, now.
    most: u64,
    /// And once it is lifted.
    all: u64,
    /// So large is the message that is held back.
    held: Option<u64>,
    /// Who waits in [`Meter::lifted`].
    waiting: Option<Waker>,
    /// The connection is refused: what still comes is for nobody.
    is_over: bool,
}

/// A message that is over the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) size: u64,
    pub(crate) most: u64,
    /// The limit can still be lifted.
    pub(crate) may_grow: bool,
}

fn bytes(limit: Option<usize>) -> u64 {
    limit.and_then(|n| u64::try_from(n).ok()).unwrap_or(u64::MAX)
}

impl Meter {
    /// `first`: until the limit is lifted, and no more than `all`.
    pub(crate) fn new(first: Option<usize>, all: Option<usize>) -> Self {
        let all = bytes(all);
        Meter(Arc::new(Mutex::new(Limit {
            most: bytes(first).min(all),
            all,
            held: None,
            waiting: None,
            is_over: false,
        })))
    }

    pub(crate) fn lift(&self) {
        let mut limit = self.0.lock();
        limit.most = limit.all;
        limit.held = None;
        let waiting = limit.waiting.take();
        drop(limit);
        waiting.into_iter().for_each(Waker::wake);
    }

    /// Ready once a message is held back. For the task that reads, polled behind its reading, which finds that out.
    pub(crate) async fn held(&self) -> Held {
        poll_fn(|_| {
            let limit = self.0.lock();
            limit.held.map_or(Poll::Pending, |size| {
                Poll::Ready(Held {
                    size,
                    most: limit.most,
                    may_grow: limit.most < limit.all,
                })
            })
        })
        .await
    }

    /// Ready once nothing is held back any more.
    pub(crate) async fn lifted(&self) {
        poll_fn(|cx| {
            let mut limit = self.0.lock();
            if limit.held.is_none() {
                return Poll::Ready(());
            }
            limit.waiting = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    /// From here on what comes is read and thrown away. The stream ends with the other side's close, or with it.
    pub(crate) fn throw_away(&self) {
        let mut limit = self.0.lock();
        limit.is_over = true;
        limit.held = None;
    }
}

/// A wire whose frames are counted. The first `head` bytes that come from it are the request's, and it gives them alone.
pub(crate) struct Metered<W> {
    wire: W,
    meter: Meter,
    head: usize,
    frames: Frames,
    /// Read, and not given on yet: from the held message on.
    kept: Vec<u8>,
}

impl<W> Metered<W> {
    pub(crate) fn new(wire: W, head: usize, meter: Meter) -> Self {
        Self {
            wire,
            meter,
            head,
            frames: Frames::default(),
            kept: Vec::new(),
        }
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for Metered<W> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        /// Then somebody else gets a turn.
        const AT_ONCE: usize = 16;
        let this = &mut *self;
        // The head is never read together with what comes behind it.
        let room = if this.head > 0 {
            this.head.min(buf.len())
        } else {
            buf.len()
        };
        let buf = buf.get_mut(..room).unwrap_or_default();
        for _ in 0..AT_ONCE {
            let (most, is_over) = {
                let limit = this.meter.0.lock();
                if limit.held.is_some() {
                    // Whoever polls this waits for the limit as well.
                    return Poll::Pending;
                }
                (limit.most, limit.is_over)
            };
            let came = if this.kept.is_empty() {
                ready!(Pin::new(&mut this.wire).poll_read(cx, buf))?
            } else {
                let n = this.kept.len().min(buf.len());
                buf.iter_mut()
                    .zip(this.kept.drain(..n))
                    .for_each(|(to, from)| *to = from);
                n
            };
            if came == 0 {
                return Poll::Ready(Ok(0));
            }
            if this.head > 0 {
                this.head = this.head.saturating_sub(came);
                return Poll::Ready(Ok(came));
            }
            let read = buf.get(..came).unwrap_or_default();
            if is_over {
                let _ = this.frames.pass(read, u64::MAX);
                if this.frames.has_closed {
                    return Poll::Ready(Ok(0));
                }
                continue;
            }
            let Err((passes, size)) = this.frames.pass(read, most) else {
                return Poll::Ready(Ok(came));
            };
            // Back in front of what is kept already.
            this.kept
                .splice(..0, read.get(passes..).unwrap_or_default().iter().copied());
            if passes > 0 {
                return Poll::Ready(Ok(passes));
            }
            let mut limit = this.meter.0.lock();
            // Unless it was lifted just now.
            if limit.most == most {
                limit.held = Some(size);
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Metered<W> {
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

/// Where in the frames (RFC 6455, 5.2) the stream is. Whether they are right is the library's to say.
#[derive(Debug, Default)]
struct Frames {
    step: Step,
    /// Of the message that has begun: messages come in pieces, and other frames between them.
    message: u64,
    is_control: bool,
    is_masked: bool,
    has_closed: bool,
}

#[derive(Debug, Default, Clone, Copy)]
enum Step {
    #[default]
    First,
    Length,
    /// So many bytes of the length are still to come.
    MoreLength {
        left: u8,
        so_far: u64,
    },
    /// The mask and what is in the frame.
    Rest(u64),
}

impl Frames {
    /// Goes on over these bytes. An error: how many of them may pass, and how large the message is that begins or goes on behind them. The byte that says how long
    /// it is does not pass, so the library makes no room for it.
    fn pass(&mut self, bytes: &[u8], most: u64) -> Result<(), (usize, u64)> {
        const MASK: u64 = 4;
        let mut at = 0usize;
        while let Some(byte) = bytes.get(at).copied() {
            let length = match self.step {
                Step::First => {
                    let opcode = byte & 0x0f;
                    self.is_control = opcode >= 8;
                    self.has_closed |= opcode == 8;
                    // Zero goes on with the one that has begun.
                    if (1..8).contains(&opcode) {
                        self.message = 0;
                    }
                    self.step = Step::Length;
                    at = at.saturating_add(1);
                    continue;
                }
                Step::Rest(left) => {
                    let here = left.min(u64::try_from(bytes.len().saturating_sub(at)).unwrap_or(u64::MAX));
                    self.rest(left.saturating_sub(here));
                    at = at.saturating_add(usize::try_from(here).unwrap_or(usize::MAX));
                    continue;
                }
                Step::Length => {
                    self.is_masked = byte & 0x80 != 0;
                    match byte & 0x7f {
                        126 => Err(Step::MoreLength { left: 2, so_far: 0 }),
                        127 => Err(Step::MoreLength { left: 8, so_far: 0 }),
                        length => Ok(u64::from(length)),
                    }
                }
                Step::MoreLength { left, so_far } => {
                    let so_far = (so_far << 8) | u64::from(byte);
                    if left > 1 {
                        Err(Step::MoreLength {
                            left: left.saturating_sub(1),
                            so_far,
                        })
                    } else {
                        Ok(so_far)
                    }
                }
            };
            match length {
                Err(next) => self.step = next,
                Ok(length) => {
                    let size = if self.is_control {
                        length
                    } else {
                        self.message.saturating_add(length)
                    };
                    if size > most {
                        return Err((at, size));
                    }
                    if !self.is_control {
                        self.message = size;
                    }
                    self.rest(length.saturating_add(if self.is_masked { MASK } else { 0 }));
                }
            }
            at = at.saturating_add(1);
        }
        Ok(())
    }

    fn rest(&mut self, left: u64) {
        self.step = if left == 0 { Step::First } else { Step::Rest(left) };
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    /// A frame as a client sends it.
    fn frame(first: u8, length: usize) -> Vec<u8> {
        let mut out = vec![first];
        match length {
            0..126 => out.push(0x80 | u8::try_from(length).unwrap()),
            126..65_536 => {
                out.push(0x80 | 126);
                out.extend(u16::try_from(length).unwrap().to_be_bytes());
            }
            _ => {
                out.push(0x80 | 127);
                out.extend(u64::try_from(length).unwrap().to_be_bytes());
            }
        }
        // The mask, and what is in it: bytes that would be a close, or a very long frame.
        out.extend([0xff; 4]);
        out.extend((0..length).map(|n| if n % 2 == 0 { 0x88 } else { 0xff }));
        out
    }

    const TEXT: u8 = 0x81;
    const BEGINS: u8 = 0x01;
    const GOES_ON: u8 = 0x00;
    const ENDS: u8 = 0x80;
    const PING: u8 = 0x89;
    const CLOSE: u8 = 0x88;

    /// Where the count stops, in pieces of this size.
    fn stops(bytes: &[u8], piece: usize, most: u64) -> Option<(usize, u64)> {
        let mut frames = Frames::default();
        let mut before = 0;
        for part in bytes.chunks(piece) {
            if let Err((at, size)) = frames.pass(part, most) {
                return Some((before + at, size));
            }
            before += part.len();
        }
        None
    }

    #[test]
    fn a_message_is_counted_however_its_bytes_come() {
        for length in [0, 1, 125, 126, 65_535, 65_536, 70_000] {
            // Another one before it, and a ping.
            let mut bytes = [frame(TEXT, 100), frame(PING, 5)].concat();
            let before = bytes.len();
            bytes.extend(frame(TEXT, length));
            bytes.extend(frame(TEXT, 3));
            for piece in [1, 2, 3, 7, 4096, usize::MAX] {
                assert_eq!(stops(&bytes, piece, 70_000), None, "{length} in pieces of {piece}");
                if length > 100 {
                    // At the last byte of its length.
                    let at = before
                        + if length < 126 {
                            1
                        } else if length < 65_536 {
                            3
                        } else {
                            9
                        };
                    assert_eq!(
                        stops(&bytes, piece, length as u64 - 1),
                        Some((at, length as u64)),
                        "{length} in pieces of {piece}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_pieces_of_a_message_count_together_and_what_comes_between_them_does_not() {
        let whole = [
            frame(BEGINS, 400),
            frame(PING, 125),
            frame(GOES_ON, 400),
            frame(ENDS, 200),
            frame(TEXT, 1000),
        ]
        .concat();
        assert_eq!(stops(&whole, 9, 1000), None);
        let last = frame(BEGINS, 400).len() + frame(PING, 125).len() + frame(GOES_ON, 400).len();
        assert_eq!(stops(&whole, 9, 999), Some((last + 3, 1000)));
        // One that says it is a ping has no more room than a message.
        assert_eq!(stops(&frame(PING, 5000), 9, 1000), Some((3, 5000)));
        // As long as can be said.
        let endless = [&[TEXT, 0xff][..], &[0xff; 8]].concat();
        assert_eq!(stops(&endless, 9, u64::MAX - 1), Some((9, u64::MAX)));
        assert_eq!(
            stops(
                &[frame(BEGINS, 10), vec![ENDS, 0xff], vec![0xff; 8]].concat(),
                9,
                u64::MAX - 1
            )
            .unwrap()
            .1,
            u64::MAX
        );
    }

    /// Reads on, in pieces of this size, until there is nothing for now.
    fn reads(wire: &mut Metered<&[u8]>, piece: usize) -> Vec<u8> {
        let (mut got, mut buf) = (Vec::new(), vec![0; piece]);
        let mut cx = Context::from_waker(Waker::noop());
        while let Poll::Ready(Ok(n @ 1..)) = Pin::new(&mut *wire).poll_read(&mut cx, &mut buf) {
            got.extend_from_slice(&buf[..n]);
        }
        got
    }

    #[test]
    fn what_is_held_back_goes_on_once_the_limit_is_lifted() {
        let (small, large) = (frame(TEXT, 10), frame(TEXT, 70_000));
        let all = [b"GET\r\n\r\n".to_vec(), small.clone(), large.clone(), small.clone()].concat();
        for piece in [1, 5, 4096, 1 << 20] {
            let meter = Meter::new(Some(1000), Some(100_000));
            let mut wire = Metered::new(all.as_slice(), 7, meter.clone());
            let held = || futures_lite::future::block_on(futures_lite::future::poll_once(meter.held()));
            // Whoever reads this has the first byte of its length alone, and does not know how long it is.
            let before = 7 + small.len() + 9;
            let got = reads(&mut wire, piece);
            assert_eq!(
                (got.len(), held()),
                (
                    before,
                    Some(Held {
                        size: 70_000,
                        most: 1000,
                        may_grow: true
                    })
                ),
                "in pieces of {piece}"
            );
            meter.lift();
            assert_eq!(held(), None);
            assert_eq!([got, reads(&mut wire, piece)].concat(), all, "in pieces of {piece}");
        }
        // The limit that is always there is not lifted.
        let meter = Meter::new(Some(1000), Some(60_000));
        let mut wire = Metered::new(large.as_slice(), 0, meter.clone());
        meter.lift();
        assert_eq!(reads(&mut wire, 4096).len(), 9);
        assert_eq!(
            futures_lite::future::block_on(meter.held()),
            Held {
                size: 70_000,
                most: 60_000,
                may_grow: false
            }
        );
        meter.throw_away();
        // It lets others have a turn in between.
        for _ in 0..2 {
            assert!(reads(&mut wire, 4096).is_empty(), "the rest is for nobody");
        }
        assert!(wire.wire.is_empty(), "and yet it is read");
    }

    #[test]
    fn a_close_is_seen_where_it_is_one() {
        let mut frames = Frames::default();
        frames.pass(&frame(TEXT, 5000), u64::MAX).unwrap();
        assert!(!frames.has_closed);
        frames.pass(&frame(CLOSE, 2), u64::MAX).unwrap();
        assert!(frames.has_closed);
    }
}
