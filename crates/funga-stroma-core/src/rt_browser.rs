//! Browser executor provider (`BrowserRt`) implementing [`crate::seam::Seam`].
//!
//! Runs the actor core on a single-threaded browser main thread without Tokio, `std::thread`,
//! `std::time::Instant`, or `wasm-bindgen-futures`. Ready tasks execute inside budgeted macrotask
//! slices (driven via `MessageChannel` in JS) so long bursts of actor work yield cleanly without
//! starving rendering, DOM input, timers, or Web Worker callbacks.
use crate::seam::{BoxFut, Instant, Rt, Seam, SleepFut, TimerClass};
use parking_lot::Mutex;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

/// Host-supplied browser primitives (`performance.now`, `MessageChannel`, `setTimeout`) or a
/// virtual-clock test driver for deterministic browser Worker stepping.
pub trait BrowserDriver: Send + Sync + 'static {
    /// Monotonic clock in nanoseconds.
    fn now_ns(&self) -> u64;
    /// Wall-clock time in nanoseconds since the Unix epoch (separate from monotonic `now_ns`).
    fn wall_now_ns(&self) -> i64 {
        i64::try_from(self.now_ns()).unwrap_or(i64::MAX)
    }
    /// Schedule one macrotask callback to call `BrowserExec::pump()`.
    fn schedule_pump(&self);
    /// Schedule a timer callback firing after `delay_ms` ms to call `BrowserExec::fire_timers()`.
    fn schedule_timer(&self, delay_ms: u32);
    /// Return `true` when this driver supplies a deterministic virtual clock rather than wall time.
    fn is_virtual_clock(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PumpStats {
    pub tasks_polled: u64,
    pub yielded_on_budget: bool,
    pub elapsed_ns: u64,
    pub remaining_ready: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BrowserRtMetrics {
    pub total_polls: u64,
    pub total_pumps: u64,
    pub budget_yields: u64,
    pub max_slice_ns: u64,
    pub timers_scheduled: u64,
    pub timers_fired: u64,
    pub timers_compacted: u64,
    pub ready_len: usize,
    pub pending_timers: usize,
    pub timer_heap_len: usize,
}

struct Inner {
    driver: Arc<dyn BrowserDriver>,
    ready: Mutex<VecDeque<async_task::Runnable>>,
    pump_scheduled: AtomicBool,
    timers: Mutex<BinaryHeap<Reverse<(u64, u64)>>>,
    timer_wakers: Mutex<HashMap<u64, Waker>>,
    next_timer_ns: AtomicU64,
    timer_seq: AtomicU64,
    total_polls: AtomicU64,
    total_pumps: AtomicU64,
    budget_yields: AtomicU64,
    max_slice_ns: AtomicU64,
    timers_scheduled: AtomicU64,
    timers_fired: AtomicU64,
    timers_compacted: AtomicU64,
}

/// Minimum heap length before compacting stale cancelled timer entries.
const COMPACT_HEAP_MIN: usize = 64;

impl Inner {
    fn request_pump(&self) {
        if !self.pump_scheduled.swap(true, Ordering::AcqRel) {
            self.driver.schedule_pump();
        }
    }

    fn arm_next_timer(&self) {
        let now = self.driver.now_ns();
        let next = {
            let mut heap = self.timers.lock();
            let wakers = self.timer_wakers.lock();
            // Discard cancelled top entries so cancelled sleeps never trigger spurious host timers.
            while let Some(Reverse((_, id))) = heap.peek().copied() {
                if wakers.contains_key(&id) {
                    break;
                }
                heap.pop();
            }
            heap.peek().map(|r| r.0.0)
        };
        match next {
            Some(deadline) => {
                let prev = self.next_timer_ns.load(Ordering::Acquire);
                if prev == 0 || deadline < prev {
                    self.next_timer_ns.store(deadline, Ordering::Release);
                    let rem_ns = deadline.saturating_sub(now);
                    let delay_ms = rem_ns.div_ceil(1_000_000).min(u32::MAX as u64) as u32;
                    self.driver.schedule_timer(delay_ms);
                }
            }
            None => {
                self.next_timer_ns.store(0, Ordering::Release);
            }
        }
    }

    fn maybe_compact_timers(&self) {
        let mut heap = self.timers.lock();
        let wakers = self.timer_wakers.lock();
        let live = wakers.len();
        if heap.len() >= COMPACT_HEAP_MIN && heap.len() > live.saturating_mul(2) {
            let before = heap.len();
            heap.retain(|Reverse((_, id))| wakers.contains_key(id));
            let removed = before.saturating_sub(heap.len()) as u64;
            if removed > 0 {
                self.timers_compacted.fetch_add(removed, Ordering::Relaxed);
            }
        }
    }

    fn fire_due_timers(&self) -> u64 {
        let now = self.driver.now_ns();
        let mut due_wakers = Vec::new();
        {
            let mut heap = self.timers.lock();
            let mut wakers = self.timer_wakers.lock();
            while let Some(Reverse((deadline, id))) = heap.peek().copied() {
                if deadline <= now {
                    heap.pop();
                    if let Some(w) = wakers.remove(&id) {
                        due_wakers.push(w);
                    }
                } else {
                    break;
                }
            }
        }
        let fired = due_wakers.len() as u64;
        if fired > 0 {
            self.timers_fired.fetch_add(fired, Ordering::Relaxed);
            for w in due_wakers {
                w.wake();
            }
        }
        self.next_timer_ns.store(0, Ordering::Release);
        self.arm_next_timer();
        fired
    }
}

#[derive(Clone)]
pub struct BrowserRt {
    inner: Arc<Inner>,
}

/// Controller held by the browser host to drive macrotask slices and timer callbacks.
#[derive(Clone)]
pub struct BrowserExec {
    inner: Arc<Inner>,
}

pub fn browser_rt<D: BrowserDriver>(driver: D) -> (Rt, BrowserExec) {
    let inner = Arc::new(Inner {
        driver: Arc::new(driver),
        ready: Mutex::new(VecDeque::with_capacity(64)),
        pump_scheduled: AtomicBool::new(false),
        timers: Mutex::new(BinaryHeap::new()),
        timer_wakers: Mutex::new(HashMap::new()),
        next_timer_ns: AtomicU64::new(0),
        timer_seq: AtomicU64::new(1),
        total_polls: AtomicU64::new(0),
        total_pumps: AtomicU64::new(0),
        budget_yields: AtomicU64::new(0),
        max_slice_ns: AtomicU64::new(0),
        timers_scheduled: AtomicU64::new(0),
        timers_fired: AtomicU64::new(0),
        timers_compacted: AtomicU64::new(0),
    });
    let rt = Rt::new(BrowserRt { inner: inner.clone() });
    (rt, BrowserExec { inner })
}

impl Seam for BrowserRt {
    fn spawn(&self, _name: &str, fut: BoxFut) {
        let inn = self.inner.clone();
        let schedule = move |r: async_task::Runnable| {
            inn.ready.lock().push_back(r);
            inn.request_pump();
        };
        let (r, t) = async_task::spawn(fut, schedule);
        t.detach();
        r.schedule();
    }

    fn sleep_until(&self, deadline: Instant) -> SleepFut {
        let id = self.inner.timer_seq.fetch_add(1, Ordering::Relaxed);
        Box::pin(BrowserSleep {
            inner: self.inner.clone(),
            deadline: deadline.0,
            id,
            registered: false,
        })
    }

    fn sleep_until_classed(&self, deadline: Instant, _class: TimerClass) -> SleepFut {
        self.sleep_until(deadline)
    }

    fn now(&self) -> Instant {
        Instant(self.inner.driver.now_ns())
    }

    fn wall_now_ns(&self) -> i64 {
        self.inner.driver.wall_now_ns()
    }

    fn name(&self) -> &'static str {
        "browser-macrotask"
    }

    fn is_single_threaded(&self) -> bool {
        true
    }

    fn is_virtual_clock(&self) -> bool {
        self.inner.driver.is_virtual_clock()
    }
}

impl BrowserExec {
    /// Pump ready tasks for at most `budget_ns` nanoseconds (and at most `max_tasks` polls).
    pub fn pump(&self, budget_ns: u64, max_tasks: usize) -> PumpStats {
        self.inner.pump_scheduled.store(false, Ordering::Release);
        self.inner.total_pumps.fetch_add(1, Ordering::Relaxed);
        self.inner.fire_due_timers();

        let t0 = self.inner.driver.now_ns();
        let mut polled = 0u64;
        let mut yielded = false;
        let cap = max_tasks.max(1) as u64;

        loop {
            let next = self.inner.ready.lock().pop_front();
            let Some(runnable) = next else {
                break;
            };
            runnable.run();
            polled = polled.saturating_add(1);
            self.inner.total_polls.fetch_add(1, Ordering::Relaxed);

            let elapsed = self.inner.driver.now_ns().saturating_sub(t0);
            if elapsed >= budget_ns || polled >= cap {
                if !self.inner.ready.lock().is_empty() {
                    yielded = true;
                    self.inner.budget_yields.fetch_add(1, Ordering::Relaxed);
                    self.inner.request_pump();
                }
                break;
            }
        }

        let elapsed_ns = self.inner.driver.now_ns().saturating_sub(t0);
        self.inner.max_slice_ns.fetch_max(elapsed_ns, Ordering::Relaxed);
        let remaining_ready = self.inner.ready.lock().len();
        if remaining_ready > 0 {
            self.inner.request_pump();
        }
        PumpStats {
            tasks_polled: polled,
            yielded_on_budget: yielded,
            elapsed_ns,
            remaining_ready,
        }
    }

    /// Fire any timers whose deadline has passed and request a pump if tasks woke.
    pub fn fire_timers(&self) -> u64 {
        let fired = self.inner.fire_due_timers();
        if !self.inner.ready.lock().is_empty() {
            self.inner.request_pump();
        }
        fired
    }

    /// Return the earliest pending live timer deadline, if any (discarding cancelled entries).
    pub fn next_timer_deadline(&self) -> Option<Instant> {
        let mut heap = self.inner.timers.lock();
        let wakers = self.inner.timer_wakers.lock();
        while let Some(Reverse((deadline, id))) = heap.peek().copied() {
            if wakers.contains_key(&id) {
                return Some(Instant(deadline));
            }
            heap.pop();
        }
        None
    }

    pub fn ready_len(&self) -> usize {
        self.inner.ready.lock().len()
    }

    pub fn metrics(&self) -> BrowserRtMetrics {
        BrowserRtMetrics {
            total_polls: self.inner.total_polls.load(Ordering::Relaxed),
            total_pumps: self.inner.total_pumps.load(Ordering::Relaxed),
            budget_yields: self.inner.budget_yields.load(Ordering::Relaxed),
            max_slice_ns: self.inner.max_slice_ns.load(Ordering::Relaxed),
            timers_scheduled: self.inner.timers_scheduled.load(Ordering::Relaxed),
            timers_fired: self.inner.timers_fired.load(Ordering::Relaxed),
            timers_compacted: self.inner.timers_compacted.load(Ordering::Relaxed),
            ready_len: self.inner.ready.lock().len(),
            pending_timers: self.inner.timer_wakers.lock().len(),
            timer_heap_len: self.inner.timers.lock().len(),
        }
    }
}

struct BrowserSleep {
    inner: Arc<Inner>,
    deadline: u64,
    id: u64,
    registered: bool,
}

impl Future for BrowserSleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.driver.now_ns() >= self.deadline {
            return Poll::Ready(());
        }
        self.inner.timer_wakers.lock().insert(self.id, cx.waker().clone());
        if !self.registered {
            self.registered = true;
            self.inner.timers_scheduled.fetch_add(1, Ordering::Relaxed);
            self.inner.timers.lock().push(Reverse((self.deadline, self.id)));
            self.inner.arm_next_timer();
        }
        Poll::Pending
    }
}

impl Drop for BrowserSleep {
    fn drop(&mut self) {
        let removed = self.inner.timer_wakers.lock().remove(&self.id).is_some();
        if removed {
            self.inner.maybe_compact_timers();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct FakeDriver {
        now: Arc<AtomicU64>,
        pumps: Arc<AtomicU64>,
        timers: Arc<Mutex<Vec<u32>>>,
        virtual_clock: bool,
    }

    impl FakeDriver {
        #[allow(clippy::type_complexity)]
        fn new(virtual_clock: bool) -> (Self, Arc<AtomicU64>, Arc<AtomicU64>, Arc<Mutex<Vec<u32>>>) {
            let now = Arc::new(AtomicU64::new(0));
            let pumps = Arc::new(AtomicU64::new(0));
            let timers = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    now: now.clone(),
                    pumps: pumps.clone(),
                    timers: timers.clone(),
                    virtual_clock,
                },
                now,
                pumps,
                timers,
            )
        }
    }

    impl BrowserDriver for FakeDriver {
        fn now_ns(&self) -> u64 {
            self.now.load(Ordering::SeqCst)
        }
        fn schedule_pump(&self) {
            self.pumps.fetch_add(1, Ordering::SeqCst);
        }
        fn schedule_timer(&self, delay_ms: u32) {
            self.timers.lock().push(delay_ms);
        }
        fn is_virtual_clock(&self) -> bool {
            self.virtual_clock
        }
    }

    #[test]
    fn fifo_tasks_and_budget_yielding() {
        let (drv, _now, pumps, _timers) = FakeDriver::new(false);
        let (rt, exec) = browser_rt(drv);
        assert_eq!(rt.name(), "browser-macrotask");
        assert!(rt.is_single_threaded());
        assert!(!rt.is_virtual_clock());

        let log = Arc::new(Mutex::new(Vec::new()));
        for i in 0..5u32 {
            let l = log.clone();
            rt.spawn("t", async move {
                l.lock().push(i);
            });
        }
        assert_eq!(pumps.load(Ordering::SeqCst), 1);

        let st1 = exec.pump(10_000_000, 2);
        assert_eq!(st1.tasks_polled, 2);
        assert!(st1.yielded_on_budget);
        assert_eq!(st1.remaining_ready, 3);
        assert_eq!(*log.lock(), vec![0, 1]);

        let st2 = exec.pump(10_000_000, 10);
        assert_eq!(st2.tasks_polled, 3);
        assert!(!st2.yielded_on_budget);
        assert_eq!(st2.remaining_ready, 0);
        assert_eq!(*log.lock(), vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn timers_fire_in_deadline_order_and_compacts_cancelled_sleeps() {
        let (drv, now, _pumps, scheduled_timers) = FakeDriver::new(true);
        let (rt, exec) = browser_rt(drv);
        assert!(rt.is_virtual_clock());

        let fired = Arc::new(Mutex::new(Vec::new()));
        let rt1 = rt.clone();
        let f1 = fired.clone();
        rt.spawn("late", async move {
            rt1.sleep(Duration::from_millis(50)).await;
            f1.lock().push("late");
        });
        let rt2 = rt.clone();
        let f2 = fired.clone();
        rt.spawn("early", async move {
            rt2.sleep_periodic(Duration::from_millis(10)).await;
            f2.lock().push("early");
        });

        let _ = exec.pump(10_000_000, 64);
        assert_eq!(exec.next_timer_deadline(), Some(Instant(10_000_000)));
        assert!(!scheduled_timers.lock().is_empty());

        now.store(10_000_000, Ordering::SeqCst);
        assert_eq!(exec.fire_timers(), 1);
        let _ = exec.pump(10_000_000, 64);
        assert_eq!(*fired.lock(), vec!["early"]);
        assert_eq!(exec.next_timer_deadline(), Some(Instant(50_000_000)));

        now.store(50_000_000, Ordering::SeqCst);
        assert_eq!(exec.fire_timers(), 1);
        let _ = exec.pump(10_000_000, 64);
        assert_eq!(*fired.lock(), vec!["early", "late"]);
        assert_eq!(exec.next_timer_deadline(), None);

        // Cancel 300 far-future sleeps queued behind one earlier live sleep: the timer heap must
        // compact rather than grow unboundedly.
        let cx_waker = std::task::Waker::noop().clone();
        let mut cx = Context::from_waker(&cx_waker);
        let mut anchor = rt.sleep(Duration::from_secs(10));
        assert!(anchor.as_mut().poll(&mut cx).is_pending());
        let mut futs = Vec::new();
        for i in 0..300u64 {
            let mut fut = rt.sleep(Duration::from_secs(3600 + i));
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            futs.push(fut);
        }
        drop(futs);
        let m = exec.metrics();
        assert_eq!(m.pending_timers, 1);
        assert!(
            m.timer_heap_len < COMPACT_HEAP_MIN,
            "cancelled sleeps leaked in timer heap: {}",
            m.timer_heap_len
        );
        assert!(
            m.timers_compacted >= 200,
            "expected heap compaction on cancelled sleeps, got {}",
            m.timers_compacted
        );
        drop(anchor);
        assert_eq!(exec.next_timer_deadline(), None);
        assert_eq!(exec.metrics().timer_heap_len, 0);
    }
}
