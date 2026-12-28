//! Thread-per-module runner with wake-up tuning options (`crate::opt::Opt`):
//!
//! - `spin=<ns>`: before parking, the module thread spins for new work. A waker that finds the
//!   thread spinning skips the futex wake, and the thread skips the sleep/wake-up path.
//! - `handoff`: a module driver is a task any module thread may poll. When a module thread wakes
//!   another module (it sent it a message, a reply, an event), the woken task is queued on the
//!   *waking* thread instead of unparking its home thread; after its own poll, the waking thread
//!   runs it (if no other thread holds it). A request and its reply then run on one thread with no
//!   wake. The cost: a handed-off guest runs to completion on the borrowing thread (stores in
//!   thread-per-module mode are synchronous and cannot yield), so a slow or spinning receiver holds
//!   the sender's thread until it returns or is killed. Modules that are paused, throttled, or were
//!   once slow while borrowed (`no_handoff`) are not handed off.
//!
//! With neither switch the manager uses `block_on`.
use crate::module::ModShared;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};
use std::thread::Thread;

type Fut = Pin<Box<dyn Future<Output = ()> + Send>>;

pub struct ModTask {
    fut: Mutex<Option<Fut>>,
    notified: AtomicBool,
    done: AtomicBool,
    home: Thread,
    m: Arc<ModShared>,
    handoff: bool,
}

thread_local! {
    /// Tasks woken by this module thread during its current poll (hand-off on).
    static LOCAL: RefCell<Option<Vec<Arc<ModTask>>>> = const { RefCell::new(None) };
}

impl Wake for ModTask {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if self.notified.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.handoff {
            let queued = LOCAL.with(|l| match l.borrow_mut().as_mut() {
                Some(v) => {
                    v.push(self.clone());
                    true
                }
                None => false,
            });
            if queued {
                return;
            }
        }
        self.home.unpark();
    }
}

impl ModTask {
    fn may_borrow(&self) -> bool {
        let c = &self.m.ctl;
        !(c.pause.load(Ordering::Relaxed)
            || c.throttle_pct.load(Ordering::Relaxed) > 0
            || c.no_handoff.load(Ordering::Relaxed)
            || c.stop.load(Ordering::Relaxed))
    }
    /// Poll while notified. Returns false if another thread holds the task (it re-checks the
    /// flag after releasing it, so the notification is not lost).
    fn run(self: &Arc<Self>, borrowed: bool) -> bool {
        loop {
            if !self.notified.load(Ordering::Acquire) || self.done.load(Ordering::Acquire) {
                return true;
            }
            let Some(mut g) = self.fut.try_lock() else { return false };
            if !self.notified.swap(false, Ordering::AcqRel) {
                drop(g);
                continue;
            }
            let w = Waker::from(self.clone());
            let t0 = if borrowed {
                Some(std::time::Instant::now())
            } else {
                None
            };
            if let Some(f) = g.as_mut()
                && f.as_mut().poll(&mut Context::from_waker(&w)).is_ready()
            {
                *g = None;
                self.done.store(true, Ordering::Release);
                self.home.unpark();
            }
            drop(g);
            // A borrowed run that took long: never hand this module off again (bounds how often a
            // slow receiver can hold another module's thread; the first time it still does).
            if let Some(t0) = t0
                && t0.elapsed() > std::time::Duration::from_millis(1)
            {
                self.m.ctl.no_handoff.store(true, Ordering::Relaxed);
            }
        }
    }
}

/// Run a module driver on the current (new) thread with the configured optimizations.
pub fn run(m: Arc<ModShared>, f: impl Future<Output = ()> + Send + 'static) {
    let o = crate::opt::get();
    let me = Arc::new(ModTask {
        fut: Mutex::new(Some(Box::pin(f))),
        notified: AtomicBool::new(true),
        done: AtomicBool::new(false),
        home: std::thread::current(),
        m,
        handoff: o.handoff,
    });
    if o.handoff {
        LOCAL.with(|l| *l.borrow_mut() = Some(Vec::new()));
    }
    let spin = o.spin_ns;
    loop {
        me.run(false);
        if o.handoff {
            // Run what this thread woke, until nothing is left (each may wake more).
            loop {
                let batch = LOCAL.with(|l| l.borrow_mut().as_mut().map(std::mem::take).unwrap_or_default());
                if batch.is_empty() {
                    break;
                }
                for t in batch {
                    if Arc::ptr_eq(&t, &me) {
                        me.run(false);
                        continue;
                    }
                    if !t.may_borrow() || !t.run(true) {
                        t.home.unpark();
                    }
                }
            }
        }
        if me.done.load(Ordering::Acquire) {
            break;
        }
        if me.notified.load(Ordering::Acquire) {
            continue;
        }
        if crate::opt::spin_until(spin, || {
            me.notified.load(Ordering::Acquire) || me.done.load(Ordering::Acquire)
        }) {
            continue;
        }
        while !me.notified.load(Ordering::Acquire) && !me.done.load(Ordering::Acquire) {
            std::thread::park();
        }
    }
    LOCAL.with(|l| *l.borrow_mut() = None);
}
