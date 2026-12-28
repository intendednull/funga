//! `Setup::post`: a message that must get there, from a handler that can neither wait nor decline.
use funga_stroma::{
    CallError, Config, Face, HandlerErr, In, Key, Message, Plugin, Post, Reply, Runtime, Setup, SetupError, To,
    ToFamily,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "post/Item@1", key = u64, reply = ())]
struct Item(u64);
/// Post the numbers `from..from + n`, then end well or not.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "post/PostMany@1", key = (), reply = ())]
struct PostMany {
    from: u64,
    n: u64,
    fail: bool,
}

type Got = Arc<Mutex<Vec<u64>>>;
#[derive(Clone, Default)]
struct Slow {
    got: Got,
    /// While true, `take` waits instead of consuming items.
    busy: Arc<AtomicBool>,
}
async fn take(m: In<Item>, slow: Config<Slow>) {
    while slow.busy.load(Ordering::SeqCst) {
        let _ = funga_stroma::sleep(Duration::from_millis(1)).await;
    }
    slow.got.lock().push(m.into_inner().0);
}
impl Plugin for Slow {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let item = s.message_in::<Item>("items", 1);
        s.actor(take, (item, self));
        Ok(())
    }
}

fn on_post(m: In<PostMany>, post: Config<Post<Item>>) -> Result<Reply<()>, HandlerErr> {
    for n in m.from..m.from + m.n {
        post.send(Item(n))?;
    }
    if m.fail {
        Err(HandlerErr::Text("on purpose".into()))
    } else {
        Ok(Reply(()))
    }
}
/// Given away, so that somebody holds the post when its plugin is gone.
struct Poster {
    max: usize,
    out: Arc<Mutex<Option<Post<Item>>>>,
}
#[derive(Clone, Copy, Face)]
struct PosterFace {
    post: To<PostMany>,
    items: ToFamily<Item>,
}
impl Plugin for Poster {
    type Face = PosterFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<PosterFace, SetupError> {
        let items = s.to_family_in::<Item>("items");
        let to = items
            .target(1)
            .map_err(|e| SetupError::new("poster", format!("{e:?}"), ""))?;
        let (post, ask) = (s.post(&to, self.max)?, s.message::<PostMany>(()));
        *self.out.lock() = Some(post.clone());
        s.actor(on_post, (ask, post));
        Ok(PosterFace { post: ask, items })
    }
}

struct Rig {
    rt: Runtime,
    slow: Slow,
    slow_handle: Option<funga_stroma::PluginHandle>,
    poster: Option<funga_stroma::PluginHandle>,
    face: PosterFace,
    post: Post<Item>,
}
impl Rig {
    fn new(rt: Runtime, max: usize) -> Self {
        let (slow, out) = (Slow::default(), Arc::new(Mutex::new(None)));
        let (slow_handle, ()) = rt.add(slow.clone(), "slow").unwrap();
        let (poster, face) = rt.add(Poster { max, out: out.clone() }, "poster").unwrap();
        let post = out.lock().clone().unwrap();
        Rig {
            rt,
            slow,
            slow_handle: Some(slow_handle),
            poster: Some(poster),
            face,
            post,
        }
    }
    fn send(&self, from: u64, n: u64, fail: bool) -> Result<(), CallError> {
        let post = self.face.post;
        self.rt
            .block_on(async move { post.ask(PostMany { from, n, fail }).await })
            .unwrap()
    }
    fn pass(&self) {
        self.rt.advance_by(Duration::from_millis(100), 1_000_000);
    }
    fn busy(&self, busy: bool) {
        self.slow.busy.store(busy, Ordering::SeqCst);
        self.pass();
    }
    fn got(&self) -> Vec<u64> {
        std::mem::take(&mut *self.slow.got.lock())
    }
}

#[test]
fn everything_posted_arrives_once_in_order_however_slow_the_target_is() {
    let rig = Rig::new(Runtime::stepped(1), 5_000);
    rig.busy(true);
    rig.send(0, 300, false).unwrap();
    rig.send(300, 300, false).unwrap();
    rig.pass();
    let f = rig.post.facts();
    // One in the target's hand and 64 in its queue.
    assert_eq!((f.waiting, f.delivered, f.max, f.dropped), (535, 65, 5_000, 0));
    assert!(f.oldest.unwrap() >= Duration::from_millis(100), "{f:?}");
    assert!(f.from.contains("Poster") && f.to.starts_with("post/Item@1"), "{f:?}");
    assert_eq!(rig.rt.posts().iter().map(|p| p.waiting).collect::<Vec<_>>(), [535]);
    rig.busy(false);
    assert_eq!(rig.got(), (0..600).collect::<Vec<_>>());
    let f = rig.post.facts();
    assert_eq!((f.waiting, f.oldest, f.delivered), (0, None, 600));
    assert_eq!(rig.rt.full_passed_over(), vec![]);
    assert_eq!(rig.rt.commit_send_failures(), 0);
}

#[test]
fn it_goes_with_the_commit() {
    let rig = Rig::new(Runtime::stepped(2), 100);
    // As many as fit, each time: a failed handler gives its places back.
    for _ in 0..3 {
        assert!(matches!(rig.send(0, 100, true), Err(CallError::Failed(_))));
        rig.pass();
        assert_eq!((rig.got(), rig.post.facts().waiting), (vec![], 0));
    }
    rig.send(7, 100, false).unwrap();
    rig.pass();
    assert_eq!(rig.got(), (7..107).collect::<Vec<_>>());
}

#[test]
fn at_its_limit_the_handler_fails_and_is_told_which_post_it_is() {
    let rig = Rig::new(Runtime::stepped(3), 100);
    rig.busy(true);
    rig.send(0, 65, false).unwrap();
    rig.pass();
    rig.send(65, 100, false).unwrap();
    rig.pass();
    let Err(CallError::Failed(why)) = rig.send(1_000, 1, false) else {
        panic!("it took one more")
    };
    for part in ["Poster", "post/Item@1", " 100 messages", "the oldest for 100 ms"] {
        assert!(why.contains(part), "{part}: {why}");
    }
    rig.busy(false);
    assert_eq!(rig.got(), (0..165).collect::<Vec<_>>());
    // And it goes on.
    rig.send(5, 1, false).unwrap();
    rig.pass();
    assert_eq!(rig.got(), [5]);
}

#[test]
fn it_ends_with_its_plugin_and_what_waits_is_counted() {
    let mut rig = Rig::new(Runtime::stepped(4), 1_000);
    rig.busy(true);
    rig.send(0, 200, false).unwrap();
    rig.pass();
    rig.rt.remove(rig.poster.take().unwrap());
    rig.pass();
    let f = rig.post.facts();
    assert_eq!((f.waiting, f.delivered, f.dropped, f.oldest), (0, 65, 135, None));
    assert_eq!(rig.rt.commit_send_failures(), 135);
    let told = rig.rt.commit_send_failure_logs();
    assert!(
        told.len() == 1 && told[0].contains("post/Item@1") && told[0].contains("135 waiting"),
        "{told:?}"
    );
    // Whoever still holds it is told.
    assert!(matches!(rig.post.send(Item(1)), Err(CallError::Gone(_))));
    rig.busy(false);
    assert_eq!(rig.got(), (0..65).collect::<Vec<_>>());
    assert_eq!(rig.rt.posts().len(), 1, "seen for as long as somebody holds it");
    let Rig { rt, post, .. } = rig;
    drop(post);
    assert_eq!(rt.posts(), vec![]);
}

#[test]
fn a_target_that_is_gone_is_told_once_and_not_tried_for_ever() {
    let mut rig = Rig::new(Runtime::stepped(5), 1_000);
    rig.rt.remove(rig.slow_handle.take().unwrap());
    rig.pass();
    rig.send(0, 50, false).unwrap();
    rig.pass();
    let f = rig.post.facts();
    assert_eq!((f.waiting, f.delivered, f.dropped), (0, 0, 50));
    assert_eq!(
        (rig.rt.commit_send_failures(), rig.rt.commit_send_failure_logs().len()),
        (50, 1)
    );
    // It comes back: the next one arrives.
    let (_h, ()) = rig.rt.add(rig.slow.clone(), "slow").unwrap();
    rig.send(50, 2, false).unwrap();
    rig.pass();
    assert_eq!(rig.got(), [50, 51]);
}

#[test]
fn a_target_that_nobody_serves_fills_the_post_and_the_limit_tells() {
    // Nobody serves it, but its queue is there: the messages wait, and the limit tells.
    let rt = Runtime::stepped(6);
    let out = Arc::new(Mutex::new(None));
    let (_h, face) = rt.add(Poster { max: 10, out }, "poster").unwrap();
    let mut told = None;
    for from in 0..200 {
        let asked = rt
            .block_on(async move {
                face.post
                    .ask(PostMany {
                        from,
                        n: 1,
                        fail: false,
                    })
                    .await
            })
            .unwrap();
        rt.advance_by(Duration::from_millis(1), 10_000);
        if let Err(e) = asked {
            told = Some(e);
            break;
        }
    }
    assert!(
        matches!(&told, Some(CallError::Failed(why)) if why.contains("nobody serves it")),
        "{told:?}, {} lost",
        rt.commit_send_failures()
    );
}

#[test]
fn in_build_it_goes_with_the_build() {
    struct Early(bool);
    impl Plugin for Early {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let to = s.to_family_in::<Item>("items").target(1).unwrap();
            s.post(&to, 10)?.send(Item(9)).unwrap();
            if self.0 {
                Err(SetupError::new("early", "on purpose", ""))
            } else {
                Ok(())
            }
        }
    }
    let rt = Runtime::stepped(7);
    let slow = Slow::default();
    rt.add(slow.clone(), "slow").unwrap();
    assert!(rt.add(Early(true), "fails").is_err());
    rt.advance_by(Duration::from_millis(10), 100_000);
    assert_eq!(*slow.got.lock(), Vec::<u64>::new());
    rt.add(Early(false), "early").unwrap();
    rt.advance_by(Duration::from_millis(10), 100_000);
    assert_eq!(*slow.got.lock(), [9]);
}

#[test]
fn the_same_on_the_real_runtime() {
    let rig = Rig::new(Runtime::builder().native_workers(3).build(), 100_000);
    let mut expected = Vec::new();
    for from in (0..20_000).step_by(40) {
        let fail = from % 120 == 0;
        assert_eq!(rig.send(from, 40, fail).is_err(), fail);
        if !fail {
            expected.extend(from..from + 40);
        }
    }
    let start = Instant::now();
    while rig.slow.got.lock().len() < expected.len() {
        assert!(start.elapsed() < Duration::from_secs(20), "{:?}", rig.post.facts());
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(rig.got(), expected);
    assert_eq!(rig.rt.full_passed_over(), vec![]);
}
