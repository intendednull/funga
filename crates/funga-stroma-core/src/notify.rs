//! Runtime-free change notification: a version counter plus registered wakers.
//!
//! The version is an atomic, so reading it and notifying nobody take no lock; a
//! notify with no registered waker is one atomic add and one load. A listener whose waker is
//! already registered and still the right one registers nothing again. The lock is taken only
//! to register a waker and to take the registered wakers when there are some.
//!
//! The lost-wake argument: `notify` adds to the version and then reads how many wakers are
//! armed; a listener arms its waker (under the lock) and then reads the version. Both use
//! `SeqCst`, so at least one of them sees the other: either the notifier sees the armed waker
//! and takes it (the lock orders it after the arming), or the listener sees the new version and
//! returns ready.
use parking_lot::Mutex;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

#[derive(Default)]
struct Inner {
    waiters: Vec<Option<Waker>>,
    free: Vec<usize>,
}

/// A versioned notifier. `notify()` bumps the version and wakes every listener.
#[derive(Default)]
pub struct Notify {
    version: AtomicU64,
    /// How many `waiters` entries hold a waker. Changed only under the lock.
    armed: AtomicUsize,
    inner: Mutex<Inner>,
}

/// One or more [`Notify`] handles woken together after releasing a commit guard.
/// Stores up to two handles inline so notifying a family with 0 or 1 matching range watcher
/// performs zero heap allocations.
pub enum CommitNotify {
    One(Arc<Notify>),
    Two(Arc<Notify>, Arc<Notify>),
    Many(Vec<Arc<Notify>>),
}

impl CommitNotify {
    pub fn push(&mut self, n: Arc<Notify>) {
        match std::mem::replace(self, CommitNotify::Many(Vec::new())) {
            CommitNotify::One(a) => *self = CommitNotify::Two(a, n),
            CommitNotify::Two(a, b) => *self = CommitNotify::Many(vec![a, b, n]),
            CommitNotify::Many(mut v) => {
                v.push(n);
                *self = CommitNotify::Many(v);
            }
        }
    }

    pub fn notify(&self) {
        match self {
            CommitNotify::One(a) => a.notify(),
            CommitNotify::Two(a, b) => {
                a.notify();
                b.notify();
            }
            CommitNotify::Many(v) => {
                for n in v {
                    n.notify();
                }
            }
        }
    }
}

impl From<Arc<Notify>> for CommitNotify {
    fn from(n: Arc<Notify>) -> Self {
        CommitNotify::One(n)
    }
}

impl Notify {
    pub fn new() -> Arc<Notify> {
        Arc::new(Notify::default())
    }
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }
    pub fn notify(&self) {
        self.version.fetch_add(1, Ordering::SeqCst);
        if self.armed.load(Ordering::SeqCst) == 0 {
            return;
        }
        // Stack-buffered fast path: take up to 4 wakers on the stack (more spill to a Vec),
        // wake them after releasing the lock.
        let mut few: [Option<Waker>; 4] = [None, None, None, None];
        let mut more: Vec<Waker> = Vec::new();
        {
            let mut g = self.inner.lock();
            let mut k = 0;
            for w in g.waiters.iter_mut() {
                if let Some(w) = w.take() {
                    if let Some(slot) = few.get_mut(k) {
                        *slot = Some(w);
                        k += 1;
                    } else {
                        more.push(w);
                    }
                }
            }
            self.armed.store(0, Ordering::SeqCst);
        }
        for w in few.into_iter().flatten() {
            w.wake();
        }
        for w in more {
            w.wake();
        }
    }
    pub fn listener(self: &Arc<Self>) -> Listener {
        let v = self.version();
        Listener {
            n: self.clone(),
            seen: v,
            key: None,
        }
    }
    pub fn listener_from(self: &Arc<Self>, seen: u64) -> Listener {
        Listener {
            n: self.clone(),
            seen,
            key: None,
        }
    }
    pub fn waiter_count(&self) -> usize {
        self.inner.lock().waiters.iter().filter(|w| w.is_some()).count()
    }

    /// Arm `w` in the slot `key` (allocating one if needed). Keeps an already-armed waker that
    /// would wake the same task instead of cloning a new one.
    fn arm(&self, key: &mut Option<usize>, w: &Waker) {
        let mut g = self.inner.lock();
        let slot = match *key {
            Some(k) if k < g.waiters.len() => k,
            _ => {
                let k = match g.free.pop() {
                    Some(k) if k < g.waiters.len() => k,
                    _ => {
                        g.waiters.push(None);
                        g.waiters.len().saturating_sub(1)
                    }
                };
                *key = Some(k);
                k
            }
        };
        if let Some(entry) = g.waiters.get_mut(slot) {
            match entry {
                Some(old) if old.will_wake(w) => {}
                Some(old) => *old = w.clone(),
                None => {
                    *entry = Some(w.clone());
                    self.armed.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    }

    fn disarm(&self, key: usize) {
        let mut g = self.inner.lock();
        if let Some(slot) = g.waiters.get_mut(key) {
            if slot.take().is_some() {
                self.armed.fetch_sub(1, Ordering::SeqCst);
            }
            g.free.push(key);
        }
    }
}

/// One listener: remembers the version it last saw.
pub struct Listener {
    n: Arc<Notify>,
    seen: u64,
    key: Option<usize>,
}

impl Listener {
    /// Ready when the version moved since this listener last observed it.
    pub fn poll_changed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let v = self.n.version();
        if v != self.seen {
            self.seen = v;
            return Poll::Ready(());
        }
        self.n.arm(&mut self.key, cx.waker());
        let v = self.n.version();
        if v != self.seen {
            self.seen = v;
            return Poll::Ready(());
        }
        Poll::Pending
    }
    pub fn changed(&mut self) -> Changed<'_> {
        Changed(self)
    }
    pub fn mark_seen(&mut self) {
        self.seen = self.n.version();
    }
    pub fn has_changed(&self) -> bool {
        self.n.version() != self.seen
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(k) = self.key {
            self.n.disarm(k);
        }
    }
}

pub struct Changed<'a>(&'a mut Listener);
impl Future for Changed<'_> {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.poll_changed(cx)
    }
}

/// A one-shot flag that can be awaited (stop signals, done signals).
#[derive(Default)]
pub struct Flag {
    set: AtomicBool,
    n: Notify,
}
impl Flag {
    pub fn new() -> Arc<Flag> {
        Arc::new(Flag::default())
    }
    pub fn set(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.n.notify();
    }
    pub fn is_set(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }
    pub fn wait(self: &Arc<Self>) -> FlagWait {
        FlagWait {
            f: self.clone(),
            key: None,
            armed: None,
        }
    }
    pub fn poll_set(self: &Arc<Self>, key: &mut Option<usize>, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_set() {
            return Poll::Ready(());
        }
        self.n.arm(key, cx.waker());
        if self.is_set() { Poll::Ready(()) } else { Poll::Pending }
    }
}

/// Waits for a [`Flag`]. Once its waker is armed it stays armed until the flag is set (only
/// setting the flag takes it), so polling again with the same task takes no lock (every native
/// actor polls its stop flag each time it waits for a message).
pub struct FlagWait {
    f: Arc<Flag>,
    key: Option<usize>,
    armed: Option<Waker>,
}
impl Future for FlagWait {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if this.f.is_set() {
            return Poll::Ready(());
        }
        if let Some(w) = &this.armed
            && w.will_wake(cx.waker())
        {
            return Poll::Pending;
        }
        let r = this.f.poll_set(&mut this.key, cx);
        if r.is_pending() {
            this.armed = Some(cx.waker().clone());
        }
        r
    }
}

impl Drop for FlagWait {
    fn drop(&mut self) {
        if let Some(k) = self.key {
            self.f.n.disarm(k);
        }
    }
}
