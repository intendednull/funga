//! A runtime ends when the last `Runtime` handle is dropped. What its actors and tasks captured is
//! dropped on its own last thread, and its threads end; `end_watch` reports when that finishes.
use funga_stroma::{
    CallError, In, Key, Local, Message, Plugin, Reply, Runtime, RuntimeEnd, Setup, SetupError, To, local_with,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(10);

/// One runtime at a time in this process, and nobody else's threads while one counts them.
static ONE: Mutex<()> = Mutex::new(());
fn alone() -> MutexGuard<'static, ()> {
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Where each capture was dropped.
#[derive(Clone, Default)]
struct Drops(Arc<Mutex<Vec<(&'static str, ThreadId)>>>, Arc<AtomicUsize>);
impl Drops {
    fn capture(&self, name: &'static str) -> Captured {
        Captured {
            name,
            drops: self.clone(),
        }
    }
    fn names(&self) -> Vec<&'static str> {
        let mut v: Vec<_> = self.0.lock().unwrap().iter().map(|(n, _)| *n).collect();
        v.sort();
        v
    }
    /// Wait until `n` tasks and handlers have begun.
    fn begun(&self, n: usize) {
        until("all have begun", || self.1.load(Ordering::SeqCst) == n);
    }
    fn threads(&self) -> Vec<ThreadId> {
        self.0.lock().unwrap().iter().map(|(_, t)| *t).collect()
    }
}
struct Captured {
    name: &'static str,
    drops: Drops,
}
impl Drop for Captured {
    fn drop(&mut self) {
        self.drops
            .0
            .lock()
            .unwrap()
            .push((self.name, std::thread::current().id()));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "runtime_end/Hold@1", key = (), reply = u32)]
struct Hold;

/// Holds a capture of its own and keeps the first request open forever, with another capture inside the handler.
struct Holder(Drops);
async fn hold(_: In<Hold>, mine: Local<Captured>) -> Reply<u32> {
    let _in_the_middle = mine.drops.capture("handler");
    mine.drops.1.fetch_add(1, Ordering::SeqCst);
    std::future::pending::<()>().await;
    Reply(1)
}
impl Plugin for Holder {
    type Face = To<Hold>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Hold>, SetupError> {
        let ask = s.message::<Hold>(());
        let drops = self.0;
        s.actor(hold, (ask, local_with(move || drops.capture("actor"))));
        Ok(ask)
    }
}

fn real() -> Runtime {
    Runtime::builder().native_workers(2).module_workers(1).build()
}
fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < LIMIT, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn ended(end: &RuntimeEnd) {
    assert!(end.wait(LIMIT), "{end:?}");
    assert!(end.has_ended());
}
/// The runtime's memory is gone too: nothing still points at it.
fn forgotten(sys_key: u64) {
    until("the runtime is forgotten", || {
        funga_stroma_core::system::resolve_sys(sys_key).is_err()
    });
}

/// An actor in the middle of a request, a task waiting for its answer, and a sleeping task.
fn busy(rt: &Runtime, drops: &Drops) -> To<Hold> {
    let (_, ask) = rt.add(Holder(drops.clone()), "holder").unwrap();
    let (c, d) = (drops.capture("waits"), drops.capture("sleeps"));
    let b = drops.1.clone();
    rt.spawn_background("waits", async move {
        let _c = c;
        b.fetch_add(1, Ordering::SeqCst);
        let _ = ask.ask(Hold).await;
    });
    let b = drops.1.clone();
    rt.spawn_background("sleeps", async move {
        let _d = d;
        b.fetch_add(1, Ordering::SeqCst);
        let _slept = funga_stroma::sleep(Duration::from_secs(3600)).await;
    });
    ask
}
const ALL: [&str; 4] = ["actor", "handler", "sleeps", "waits"];

#[test]
fn a_dropped_runtime_drops_what_was_captured_on_its_own_last_thread() {
    let _one = alone();
    let (rt, drops) = (real(), Drops::default());
    let key = rt.host_system().sys_key();
    busy(&rt, &drops);
    drops.begun(3);
    let end = rt.end_watch();
    assert_eq!((rt.outside_handles(), end.has_ended()), (1, false));
    assert!(!end.wait(Duration::from_millis(20)), "nobody dropped it");
    drop(rt);
    ended(&end);
    assert_eq!(end.outside_handles(), 0);
    assert_eq!(drops.names(), ALL);
    let (me, threads) = (std::thread::current().id(), drops.threads());
    assert!(
        threads.iter().all(|t| *t != me && *t == threads[0]),
        "dropped on {threads:?}, this is {me:?}"
    );
    forgotten(key);
}

#[test]
fn a_dropped_stepped_runtime_drops_it_at_once_and_here() {
    let _one = alone();
    // Never stepped, and stepped until all are in the middle.
    for (steps, names) in [(0, vec!["actor", "sleeps", "waits"]), (10_000, ALL.to_vec())] {
        let (rt, drops) = (Runtime::stepped(4), Drops::default());
        let key = rt.host_system().sys_key();
        busy(&rt, &drops);
        rt.run_ready(steps);
        let end = rt.end_watch();
        drop(rt);
        ended(&end);
        assert_eq!(drops.names(), names);
        assert!(drops.threads().iter().all(|t| *t == std::thread::current().id()));
        forgotten(key);
    }
}

#[test]
#[cfg(target_os = "linux")] // counts them in /proc
fn runtimes_one_after_the_other_leave_no_threads() {
    let _one = alone();
    let threads = || std::fs::read_dir("/proc/self/task").unwrap().count();
    let before = threads();
    for i in 0..50usize {
        let (rt, drops) = (real(), Drops::default());
        busy(&rt, &drops);
        if i % 2 == 0 {
            drops.begun(3);
        }
        let end = rt.end_watch();
        drop(rt);
        ended(&end);
        // Other tests of this program may begin meanwhile and wait on `ONE`: at most one thread each.
        assert!(
            threads() <= before + 16,
            "round {i}: {} threads, {before} at first",
            threads()
        );
    }
}

#[test]
fn the_last_handle_may_be_dropped_in_a_task_of_the_runtime() {
    let _one = alone();
    for stepped in [false, true] {
        let (rt, drops) = (if stepped { Runtime::stepped(5) } else { real() }, Drops::default());
        let key = rt.host_system().sys_key();
        busy(&rt, &drops);
        let (end, d) = (rt.end_watch(), drops.clone());
        let inside = rt.for_inside();
        let last = rt.clone();
        // Set when the handles are counted.
        let go = Arc::new(AtomicBool::new(false));
        let may_go = go.clone();
        rt.spawn_background("drops the last", async move {
            while d.1.load(Ordering::SeqCst) < 3 || !may_go.load(Ordering::SeqCst) {
                funga_stroma::sleep(Duration::from_millis(1)).await.unwrap();
            }
            let end = last.end_watch();
            drop(last);
            assert!(!end.wait(LIMIT), "it would wait for itself");
            d.1.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(rt.outside_handles(), 2);
        drop(rt);
        assert_eq!(end.outside_handles(), 1, "the clone in the task counts");
        go.store(true, Ordering::SeqCst);
        if stepped {
            inside.advance_by(Duration::from_millis(5), 10_000);
        }
        drop(inside);
        ended(&end);
        assert_eq!(
            drops.1.load(Ordering::SeqCst),
            4,
            "the poll that dropped it was finished"
        );
        assert_eq!(drops.names(), ALL);
        forgotten(key);
    }
}

#[test]
fn a_handle_for_inside_neither_keeps_the_runtime_nor_ends_it() {
    let _one = alone();
    let (rt, drops) = (real(), Drops::default());
    let ask = busy(&rt, &drops);
    drops.begun(3);
    let inside = rt.for_inside();
    drop(inside.clone());
    let kept = inside.clone();
    rt.spawn_background("keeps one", async move {
        let _kept = kept;
        std::future::pending::<()>().await
    });
    assert_eq!((rt.outside_handles(), inside.outside_handles()), (1, 1));
    assert!(
        rt.block_on(async { funga_stroma::sleep(Duration::from_millis(5)).await })
            .unwrap()
            .is_ok(),
        "it runs on"
    );
    let end = inside.end_watch();
    drop(rt);
    ended(&end);
    assert_eq!(drops.names(), ALL);
    // What is asked now is answered, and a task is dropped, not kept.
    let c = drops.capture("late");
    inside.spawn_background("late", async move { drop(c) });
    assert_eq!(drops.names().len(), 5);
    let late = inside.block_on(async move { ask.ask(Hold).await }).unwrap();
    assert!(matches!(late, Err(CallError::Gone(_))), "{late:?}");
}

/// Whoever waits outside for an answer is told, and does not wait on.
#[test]
fn who_waits_for_an_answer_is_told_that_the_runtime_has_ended() {
    let _one = alone();
    let (rt, drops) = (real(), Drops::default());
    let (_, ask) = rt.add(Holder(drops.clone()), "holder").unwrap();
    let core = rt.host_system().lookup("runtime_end/Hold@1", &[]).unwrap();
    let funga_stroma_core::erased::Erased::Req(req) = rt.host_system().erased(&core).unwrap() else {
        panic!("Hold slot is not a request slot");
    };
    let (r1, r2) = (rt.for_inside(), rt.for_inside());
    std::thread::scope(|s| {
        // One is being handled, the other is queued behind it.
        let a = s.spawn(move || r1.block_on(async move { ask.ask(Hold).await }).unwrap());
        drops.begun(1);
        let b = s.spawn(move || r2.block_on(async move { ask.ask(Hold).await }).unwrap());
        until("the second request is queued", || req.depth() == 1);
        let end = rt.end_watch();
        rt.shutdown();
        ended(&end);
        // As when its actor is stopped: the first may have been done in part, the second was not begun.
        let (first, second) = (a.join().unwrap(), b.join().unwrap());
        assert_eq!(first, Err(CallError::NoReply));
        assert_eq!(second, Err(CallError::Gone("the runtime has ended".into())));
    });
}

/// A capture that needs the runtime for its own clean-up is told that there is none: it must not wait for what cannot come.
struct Needs {
    ask: To<Hold>,
    rt: Runtime,
    said: Arc<Mutex<Vec<String>>>,
}
impl Drop for Needs {
    fn drop(&mut self) {
        let say = |s: String| self.said.lock().unwrap().push(s);
        let ask = self.ask;
        let got = funga_stroma_core::seam::block_on(async move { ask.ask(Hold).await });
        say(format!("asked: {}", matches!(got, Err(CallError::Gone(_)))));
        funga_stroma_core::seam::block_on(self.rt.host_rt().sleep(Duration::from_secs(3600)));
        say("slept".into());
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        self.rt.spawn_background("clean up", async move {
            let _sent = tx.send(());
        });
        say(format!("task: {}", rx.recv().is_err()));
    }
}

#[test]
fn a_drop_guard_that_needs_the_runtime_does_not_wait_for_it() {
    let _one = alone();
    for stepped in [false, true] {
        let (rt, drops) = (if stepped { Runtime::stepped(6) } else { real() }, Drops::default());
        let ask = busy(&rt, &drops);
        let said = Arc::new(Mutex::new(vec![]));
        let (guard, b) = (
            Needs {
                ask,
                rt: rt.for_inside(),
                said: said.clone(),
            },
            drops.1.clone(),
        );
        rt.spawn_background("guard", async move {
            let _g = guard;
            b.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await
        });
        rt.run_ready(10_000);
        drops.begun(4);
        let end = rt.end_watch();
        drop(rt);
        ended(&end);
        assert_eq!(*said.lock().unwrap(), ["asked: true", "slept", "task: true"]);
        assert_eq!(drops.names(), ALL);
    }
}

/// The end is reported only after every capture has finished dropping.
#[test]
fn it_has_not_ended_while_a_capture_is_being_dropped() {
    struct Looks(Arc<Mutex<Option<RuntimeEnd>>>, Arc<Mutex<Vec<bool>>>);
    impl Drop for Looks {
        fn drop(&mut self) {
            let ended = self.0.lock().unwrap().as_ref().unwrap().has_ended();
            self.1.lock().unwrap().push(ended);
        }
    }
    let _one = alone();
    for stepped in [false, true] {
        let rt = if stepped { Runtime::stepped(9) } else { real() };
        let (end, seen) = (Arc::new(Mutex::new(Some(rt.end_watch()))), Arc::new(Mutex::new(vec![])));
        for _ in 0..2 {
            let looks = Looks(end.clone(), seen.clone());
            rt.spawn_background("looks", async move {
                let _l = looks;
                std::future::pending::<()>().await
            });
        }
        let watch = rt.end_watch();
        drop(rt);
        ended(&watch);
        assert_eq!(*seen.lock().unwrap(), [false, false], "stepped: {stepped}");
    }
}

struct Panics;
impl Drop for Panics {
    fn drop(&mut self) {
        panic!("a capture that panics in its drop (wanted)");
    }
}

#[test]
fn a_capture_that_panics_in_its_drop_keeps_none_of_the_others() {
    let _one = alone();
    for stepped in [false, true] {
        let (rt, drops) = (if stepped { Runtime::stepped(7) } else { real() }, Drops::default());
        let key = rt.host_system().sys_key();
        for _ in 0..3 {
            let b = drops.1.clone();
            rt.spawn_background("panics", async move {
                let _p = Panics;
                b.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await
            });
        }
        busy(&rt, &drops);
        rt.run_ready(10_000);
        drops.begun(6);
        let end = rt.end_watch();
        drop(rt);
        ended(&end);
        assert_eq!(drops.names(), ALL);
        forgotten(key);
    }
}

/// State values drop with their scope, and task captures after: both may hold a handle and call shutdown on what is already ending.
#[test]
fn what_is_dropped_at_the_end_may_end_the_runtime_too() {
    #[derive(Clone)]
    struct Ends(Arc<Mutex<Option<Runtime>>>, Drops);
    impl Drop for Ends {
        fn drop(&mut self) {
            if let Some(rt) = self.0.lock().unwrap().take() {
                rt.shutdown();
                drop(rt);
                self.1.capture("ended");
            }
        }
    }
    let _one = alone();
    for stepped in [false, true] {
        let (rt, drops) = (if stepped { Runtime::stepped(8) } else { real() }, Drops::default());
        let ends = || Ends(Arc::new(Mutex::new(Some(rt.for_inside()))), drops.clone());
        let e = ends();
        let rec = rt.host_system().new_actor("goes first", rt.host_system().root);
        *rec.on_stop.lock() = Some(Box::new(move || drop(e)));
        drop(rec);
        let e = ends();
        rt.spawn_background("goes then", async move {
            let _e = e;
            std::future::pending::<()>().await
        });
        let end = rt.end_watch();
        drop(rt);
        ended(&end);
        assert_eq!(drops.names(), ["ended", "ended"], "stepped: {stepped}");
    }
}
