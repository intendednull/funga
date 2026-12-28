//! Own executor on `async-task`: N worker threads, every task pinned to the thread it was
//! assigned at spawn (round robin), no work stealing. One timer thread.
use crate::seam::{BoxFut, Instant, Rt, Seam, SleepFut};
use parking_lot::{Condvar, Mutex};
use std::collections::{BinaryHeap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

struct Worker {
    q: Mutex<VecDeque<async_task::Runnable>>,
    cv: Condvar,
}

struct Inner {
    workers: Vec<Arc<Worker>>,
    next: AtomicUsize,
    timers: Mutex<BinaryHeap<std::cmp::Reverse<(u64, u64)>>>,
    timer_wakers: Mutex<std::collections::HashMap<u64, Waker>>,
    timer_cv: Condvar,
    timer_seq: AtomicU64,
    base: std::time::Instant,
    stop: AtomicBool,
    pub polls: AtomicU64,
}

pub struct PinnedRt {
    inner: Arc<Inner>,
}
pub struct PinnedHandle {
    inner: Arc<Inner>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl PinnedHandle {
    pub fn shutdown(mut self) {
        self.inner.stop.store(true, Ordering::SeqCst);
        for w in &self.inner.workers {
            w.cv.notify_all();
        }
        self.inner.timer_cv.notify_all();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
    pub fn polls(&self) -> u64 {
        self.inner.polls.load(Ordering::Relaxed)
    }
}

/// Start `n` pinned worker threads plus a timer thread.
pub fn pinned_rt(n: usize, name: &str) -> (Rt, PinnedHandle) {
    let inner = Arc::new(Inner {
        workers: (0..n)
            .map(|_| {
                Arc::new(Worker {
                    q: Mutex::new(VecDeque::new()),
                    cv: Condvar::new(),
                })
            })
            .collect(),
        next: AtomicUsize::new(0),
        timers: Mutex::new(BinaryHeap::new()),
        timer_wakers: Mutex::new(Default::default()),
        timer_cv: Condvar::new(),
        timer_seq: AtomicU64::new(0),
        base: crate::seam::process_clock_origin(),
        stop: AtomicBool::new(false),
        polls: AtomicU64::new(0),
    });
    let mut threads = vec![];
    for (i, w_ref) in inner.workers.iter().enumerate() {
        let inn = inner.clone();
        let w = w_ref.clone();
        if let Ok(jh) = std::thread::Builder::new().name(format!("{name}-{i}")).spawn(move || {
            loop {
                let r = {
                    let mut q = w.q.lock();
                    loop {
                        if let Some(r) = q.pop_front() {
                            break Some(r);
                        }
                        if inn.stop.load(Ordering::SeqCst) {
                            break None;
                        }
                        w.cv.wait(&mut q);
                    }
                };
                match r {
                    Some(r) => {
                        inn.polls.fetch_add(1, Ordering::Relaxed);
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.run()));
                    }
                    None => return,
                }
            }
        }) {
            threads.push(jh);
        }
    }
    let inn = inner.clone();
    if let Ok(jh) = std::thread::Builder::new()
        .name(format!("{name}-timer"))
        .spawn(move || {
            let mut t = inn.timers.lock();
            loop {
                if inn.stop.load(Ordering::SeqCst) {
                    return;
                }
                let now = inn.base.elapsed().as_nanos() as u64;
                match t.peek().copied() {
                    Some(std::cmp::Reverse((d, id))) if d <= now => {
                        t.pop();
                        if let Some(w) = inn.timer_wakers.lock().remove(&id) {
                            w.wake();
                        }
                    }
                    Some(std::cmp::Reverse((d, _))) => {
                        inn.timer_cv.wait_for(&mut t, std::time::Duration::from_nanos(d - now));
                    }
                    None => {
                        inn.timer_cv.wait_for(&mut t, std::time::Duration::from_millis(50));
                    }
                }
            }
        })
    {
        threads.push(jh);
    }
    (
        Rt::new(PinnedRt { inner: inner.clone() }),
        PinnedHandle { inner, threads },
    )
}

impl PinnedRt {
    fn spawn_on(&self, idx: usize, fut: BoxFut) {
        let Some(w) = self.inner.workers.get(idx).cloned() else {
            return;
        };
        let schedule = move |r: async_task::Runnable| {
            w.q.lock().push_back(r);
            w.cv.notify_one();
        };
        let (r, t) = async_task::spawn(fut, schedule);
        t.detach();
        r.schedule();
    }
}

impl Seam for PinnedRt {
    fn spawn(&self, _name: &str, fut: BoxFut) {
        let idx = self.inner.next.fetch_add(1, Ordering::Relaxed) % self.inner.workers.len().max(1);
        self.spawn_on(idx, fut);
    }
    fn sleep_until(&self, d: Instant) -> SleepFut {
        let id = self.inner.timer_seq.fetch_add(1, Ordering::Relaxed);
        Box::pin(PSleep {
            inner: self.inner.clone(),
            d: d.0,
            id,
            reg: false,
        })
    }
    fn now(&self) -> Instant {
        Instant(self.inner.base.elapsed().as_nanos() as u64)
    }
    fn name(&self) -> &'static str {
        "pinned"
    }
}

struct PSleep {
    inner: Arc<Inner>,
    d: u64,
    id: u64,
    reg: bool,
}
impl Future for PSleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.base.elapsed().as_nanos() as u64 >= self.d {
            return Poll::Ready(());
        }
        self.inner.timer_wakers.lock().insert(self.id, cx.waker().clone());
        if !self.reg {
            self.reg = true;
            let (d, id) = (self.d, self.id);
            self.inner.timers.lock().push(std::cmp::Reverse((d, id)));
            self.inner.timer_cv.notify_all();
        }
        Poll::Pending
    }
}
impl Drop for PSleep {
    fn drop(&mut self) {
        self.inner.timer_wakers.lock().remove(&self.id);
    }
}
