//! Event channels: any number of subscribers, each with its own bounded buffer and its own
//! overload strategy. Events are shared by reference (`Arc<T>`), so `T` need not be `Clone`.
use crate::chan::state::Cause;
use crate::notify::{Listener, Notify};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

/// What a subscriber's buffer does when full. Chosen by the subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOverload {
    /// Default: push out the oldest, count it; the reader is told how many it missed.
    DropOldest,
    /// Refuse the new event for this subscriber; the producer's `emit` report says so.
    RejectNew,
    /// The producer waits for space (`emit_wait`); plain `emit` falls back to RejectNew.
    Wait,
}

/// Charge guard attached to an emitted event payload so host memory held in subscriber rings
/// is charged to the emitting module until every subscriber pops, evicts, or unsubscribes.
pub struct EventPayloadCharge {
    bytes: i64,
    release: Box<dyn FnOnce(i64) + Send + Sync>,
    armed: bool,
}

impl std::fmt::Debug for EventPayloadCharge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventPayloadCharge")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl EventPayloadCharge {
    pub fn new(bytes: i64, release: impl FnOnce(i64) + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            release: Box::new(release),
            armed: true,
        })
    }
}

impl Drop for EventPayloadCharge {
    fn drop(&mut self) {
        if self.armed && self.bytes > 0 {
            self.armed = false;
            let rel = std::mem::replace(&mut self.release, Box::new(|_| {}));
            rel(self.bytes);
        }
    }
}

#[derive(Debug)]
pub struct EventItem<T> {
    pub value: Arc<T>,
    pub seq: u64,
    /// Shared arrival-order sequence assigned when this subscriber belongs to a handler group.
    pub order_seq: u64,
    pub cause: Option<Cause>,
    pub payload_charge: Option<Arc<EventPayloadCharge>>,
}
impl<T> Clone for EventItem<T> {
    fn clone(&self) -> Self {
        EventItem {
            value: self.value.clone(),
            seq: self.seq,
            order_seq: self.order_seq,
            cause: self.cause,
            payload_charge: self.payload_charge.clone(),
        }
    }
}

pub(crate) struct SubRing<T> {
    pub q: VecDeque<EventItem<T>>,
    pub order_seq: Option<Arc<AtomicU64>>,
}

pub(crate) struct SubQ<T> {
    pub ring: Mutex<SubRing<T>>,
    pub cap: usize,
    pub strategy: EventOverload,
    pub missed: AtomicU64,
    pub rejected: AtomicU64,
    pub notify: Arc<Notify>,
    pub space: Arc<Notify>,
    pub closed: std::sync::atomic::AtomicBool,
    pub id: u64,
    /// Bytes charged for this subscriber's backlog (a slow reader's backlog is its own cost).
    pub account: Option<crate::account::AccountRef>,
    pub item_bytes: usize,
}

pub struct EventChan<T> {
    subs: Mutex<Vec<Arc<SubQ<T>>>>,
    seq: AtomicU64,
    next_sub: AtomicU64,
    pub emitted: AtomicU64,
    pub dropped_oldest: AtomicU64,
    pub rejected_full: AtomicU64,
    pub max_depth: AtomicU64,
    /// Notified whenever the subscriber set changes (so a producer can learn "no readers left").
    pub readers_changed: Arc<Notify>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EmitReport {
    pub delivered: u32,
    pub pushed_out_oldest: u32,
    pub rejected: u32,
}

impl<T: Send + Sync + 'static> EventChan<T> {
    pub fn new() -> Arc<Self> {
        Arc::new(EventChan {
            subs: Mutex::new(vec![]),
            seq: AtomicU64::new(0),
            next_sub: AtomicU64::new(0),
            emitted: AtomicU64::new(0),
            dropped_oldest: AtomicU64::new(0),
            rejected_full: AtomicU64::new(0),
            max_depth: AtomicU64::new(0),
            readers_changed: Notify::new(),
        })
    }
    pub fn subscriber_count(&self) -> usize {
        self.subs.lock().len()
    }

    pub fn subscribe(self: &Arc<Self>, cap: usize, strategy: EventOverload) -> EventSub<T> {
        self.subscribe_charged(cap, strategy, None, 0)
    }
    pub fn subscribe_charged(
        self: &Arc<Self>,
        cap: usize,
        strategy: EventOverload,
        account: Option<crate::account::AccountRef>,
        item_bytes: usize,
    ) -> EventSub<T> {
        let q = Arc::new(SubQ {
            ring: Mutex::new(SubRing {
                q: VecDeque::with_capacity(cap.min(1024)),
                order_seq: None,
            }),
            cap: cap.max(1),
            strategy,
            missed: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            notify: Notify::new(),
            space: Notify::new(),
            closed: false.into(),
            id: self.next_sub.fetch_add(1, Ordering::Relaxed),
            account,
            item_bytes,
        });
        self.subs.lock().push(q.clone());
        self.readers_changed.notify();
        let l = q.notify.listener_from(0);
        EventSub {
            chan: Arc::downgrade(self),
            q,
            listen: l,
            reported_missed: 0,
            held: None,
        }
    }

    /// Emit without waiting. Never blocks the producer.
    pub fn emit(&self, v: T, cause: Option<Cause>) -> EmitReport {
        self.emit_charged(v, cause, None)
    }

    /// Emit with an optional RAII [`EventPayloadCharge`] held while any subscriber retains the item.
    pub fn emit_charged(
        &self,
        v: T,
        cause: Option<Cause>,
        payload_charge: Option<Arc<EventPayloadCharge>>,
    ) -> EmitReport {
        let item = EventItem {
            value: Arc::new(v),
            seq: self.seq.fetch_add(1, Ordering::Relaxed) + 1,
            order_seq: 0,
            cause,
            payload_charge,
        };
        self.emitted.fetch_add(1, Ordering::Relaxed);
        let subs: Vec<_> = self.subs.lock().clone();
        let mut rep = EmitReport::default();
        for s in subs {
            let mut r = s.ring.lock();
            if r.q.len() >= s.cap {
                match s.strategy {
                    EventOverload::DropOldest => {
                        let _ = r.q.pop_front();
                        if let Some(a) = &s.account {
                            a.uncharge(s.item_bytes as i64);
                        }
                        s.missed.fetch_add(1, Ordering::Relaxed);
                        self.dropped_oldest.fetch_add(1, Ordering::Relaxed);
                        rep.pushed_out_oldest += 1;
                    }
                    EventOverload::RejectNew | EventOverload::Wait => {
                        s.rejected.fetch_add(1, Ordering::Relaxed);
                        self.rejected_full.fetch_add(1, Ordering::Relaxed);
                        rep.rejected += 1;
                        continue;
                    }
                }
            }
            if let Some(a) = &s.account {
                a.charge(s.item_bytes as i64);
            }
            let mut sub_item = item.clone();
            if let Some(counter) = &r.order_seq {
                sub_item.order_seq = counter.fetch_add(1, Ordering::Relaxed);
            }
            r.q.push_back(sub_item);
            let cur_len = r.q.len() as u64;
            drop(r);
            self.max_depth.fetch_max(cur_len, Ordering::Relaxed);
            rep.delivered += 1;
            s.notify.notify();
        }
        rep
    }

    /// Emit, waiting for space in every `Wait` subscriber's buffer (the "wait" strategy).
    pub async fn emit_wait(&self, v: T, cause: Option<Cause>) -> EmitReport {
        loop {
            let full: Vec<_> = self
                .subs
                .lock()
                .iter()
                .filter(|s| {
                    s.strategy == EventOverload::Wait
                        && s.ring.lock().q.len() >= s.cap
                        && !s.closed.load(Ordering::Relaxed)
                })
                .cloned()
                .collect();
            let Some(first) = full.first() else { break };
            let mut l = first.space.listener();
            if first.ring.lock().q.len() < first.cap {
                continue;
            }
            l.changed().await;
        }
        self.emit(v, cause)
    }

    fn unsubscribe(&self, id: u64) {
        let mut subs = self.subs.lock();
        if let Some(i) = subs.iter().position(|s| s.id == id) {
            let s = subs.swap_remove(i);
            s.closed.store(true, Ordering::Relaxed);
            let mut r = s.ring.lock();
            let n = r.q.len();
            r.q.clear();
            drop(r);
            if let Some(a) = &s.account {
                a.uncharge((n * s.item_bytes) as i64);
            }
            s.space.notify();
        }
        drop(subs);
        self.readers_changed.notify();
    }
}

/// One subscriber's end.
pub struct EventSub<T: Send + Sync + 'static> {
    chan: std::sync::Weak<EventChan<T>>,
    q: Arc<SubQ<T>>,
    listen: Listener,
    reported_missed: u64,
    /// The event a just-returned `Missed` notice precedes; handed out by the next `try_recv`.
    held: Option<EventItem<T>>,
}

/// What a subscriber receives: an event, or a note that some were missed.
#[derive(Debug)]
pub enum EventRecv<T> {
    Event(EventItem<T>),
    Missed(u64),
}

impl<T: Send + Sync + 'static> EventSub<T> {
    /// Attach a shared group arrival-order sequence counter.
    pub fn attach_order_seq(&self, seq: Arc<AtomicU64>) {
        self.q.ring.lock().order_seq = Some(seq);
    }
    /// Peek the arrival-order sequence of the oldest waiting event (or pending missed notice).
    pub fn peek_order_seq(&self) -> Option<u64> {
        if let Some(it) = &self.held {
            return Some(it.order_seq);
        }
        let r = self.q.ring.lock();
        let missed = self.q.missed.load(Ordering::Relaxed);
        if let Some(front) = r.q.front() {
            Some(front.order_seq)
        } else if missed > self.reported_missed {
            Some(0)
        } else {
            None
        }
    }
    /// The oldest surviving event, preceded by a `Missed(n)` notice when `n` events were pushed out
    /// before it. The notice and the event are taken together under the ring lock (the producer
    /// counts `missed` under that lock), so a notice is always followed by the event it precedes.
    pub fn try_recv(&mut self) -> Option<EventRecv<T>> {
        if let Some(it) = self.held.take() {
            return Some(EventRecv::Event(it));
        }
        let (it, missed) = {
            let mut r = self.q.ring.lock();
            let it = r.q.pop_front();
            (it, self.q.missed.load(Ordering::Relaxed))
        };
        if it.is_some() {
            if let Some(a) = &self.q.account {
                a.uncharge(self.q.item_bytes as i64);
            }
            self.q.space.notify();
        }
        if missed > self.reported_missed {
            let n = missed - self.reported_missed;
            self.reported_missed = missed;
            self.held = it;
            return Some(EventRecv::Missed(n));
        }
        it.map(EventRecv::Event)
    }
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<EventRecv<T>> {
        loop {
            if let Some(v) = self.try_recv() {
                return Poll::Ready(v);
            }
            match self.listen.poll_changed(cx) {
                Poll::Ready(()) => continue,
                Poll::Pending => {
                    if let Some(v) = self.try_recv() {
                        return Poll::Ready(v);
                    }
                    return Poll::Pending;
                }
            }
        }
    }
    pub fn recv(&mut self) -> impl Future<Output = EventRecv<T>> + '_ {
        struct R<'a, T: Send + Sync + 'static>(&'a mut EventSub<T>);
        impl<T: Send + Sync + 'static> Future for R<'_, T> {
            type Output = EventRecv<T>;
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<EventRecv<T>> {
                self.0.poll_recv(cx)
            }
        }
        R(self)
    }
    pub fn backlog(&self) -> usize {
        self.q.ring.lock().q.len() + self.held.is_some() as usize
    }
    pub fn missed_total(&self) -> u64 {
        self.q.missed.load(Ordering::Relaxed)
    }
    pub fn rejected_total(&self) -> u64 {
        self.q.rejected.load(Ordering::Relaxed)
    }
    pub fn notifier(&self) -> Arc<Notify> {
        self.q.notify.clone()
    }

    /// Snapshot of per-subscriber [`SubQ`] counters.
    pub fn stats_snapshot(&self) -> EventSubStatsSnapshot {
        let SubQ {
            ring,
            cap,
            strategy,
            missed,
            rejected,
            notify: _,
            space: _,
            closed,
            id,
            account,
            item_bytes,
        } = self.q.as_ref();
        let queued = ring.lock().q.len() + usize::from(self.held.is_some());
        EventSubStatsSnapshot {
            id: *id,
            cap: *cap,
            strategy: *strategy,
            queued,
            missed: missed.load(Ordering::Relaxed),
            rejected: rejected.load(Ordering::Relaxed),
            closed: closed.load(Ordering::Relaxed),
            has_account: account.is_some(),
            item_bytes: *item_bytes,
        }
    }
}

/// Per-subscriber event queue snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventSubStatsSnapshot {
    pub id: u64,
    pub cap: usize,
    pub strategy: EventOverload,
    pub queued: usize,
    pub missed: u64,
    pub rejected: u64,
    pub closed: bool,
    pub has_account: bool,
    pub item_bytes: usize,
}

impl<T: Send + Sync + 'static> Drop for EventSub<T> {
    fn drop(&mut self) {
        if let Some(c) = self.chan.upgrade() {
            c.unsubscribe(self.q.id);
        }
    }
}
