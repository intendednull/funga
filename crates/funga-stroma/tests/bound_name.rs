//! A native plugin bound to a module's grants (`bind_grants_module`) sends in that module's name,
//! including from setup, handlers, posts, timers, native tasks, child plugins, and dropped captures.
use funga_stroma::{
    Batch, Config, Ctx, FamilySlot, In, Key, Local, Message, Out, Plugin, Post, Reply, Runtime, Setup, SetupError,
    State, To, Watch, local, local_with,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Said = Result<Option<String>, String>;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bound_name/Who@1", key = (), reply = ())]
struct Who(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bound_name/WhoAll@1", key = (), reply = ())]
struct WhoAll(String);

type SaidLog = Arc<Mutex<Vec<(String, Said)>>>;

/// Records who sent each message. `"hold"` keeps the handler busy for a second.
struct Service(SaidLog);

#[derive(Clone, Copy, funga_stroma::Face)]
struct ServiceFace {
    who: To<Who>,
    all: To<WhoAll>,
}

type Log = Local<SaidLog>;

async fn who(m: In<Who>, ctx: Ctx, log: Log) -> Reply<()> {
    let (log, what) = (log.clone(), m.into_inner().0);
    if what == "hold" {
        let _ = funga_stroma::sleep(Duration::from_secs(1)).await;
    }
    let said = ctx.try_sender_module_name();
    assert_eq!(ctx.sender_module_name(), said.clone().ok().flatten());
    assert_eq!(
        ctx.try_asker_module_name(),
        said,
        "not handed on: the asker is the sender"
    );
    log.lock().unwrap().push((what, said));
    Reply(())
}

fn all(m: Batch<WhoAll>, ctx: Ctx, log: Log) -> Reply<()> {
    let each: Vec<String> = m
        .items_with_sender()
        .iter()
        .map(|i| format!("{}:{}", i.value.0, i.sender_module_name().unwrap_or("nobody")))
        .collect();
    log.lock().unwrap().push((
        each.join(" "),
        ctx.try_sender_module_name().map_err(|_| "mixed".to_string()),
    ));
    Reply(())
}

impl Plugin for Service {
    type Face = ServiceFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<ServiceFace, SetupError> {
        let face = ServiceFace {
            who: s.message(()),
            all: s.message(()),
        };
        s.actor(who, (face.who, (), local(self.0.clone())));
        s.actor(all, (face.all, (), local(self.0)));
        Ok(face)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bound_name/Go@1", key = Key, reply = ())]
struct Go(String);

/// Sends in every way there is: from setup, from a handler asked, told, and posted, by a timer, and
/// from a child plugin.
struct Sender {
    bound: Option<&'static str>,
    face: ServiceFace,
    child: bool,
}

async fn go(m: In<Go>, who: To<Who>, all: To<WhoAll>, post: Config<Post<Who>>) -> Reply<()> {
    let name = m.into_inner().0;
    who.ask(Who(format!("{name} asked"))).await.unwrap();
    who.try_send(Who(format!("{name} told"))).unwrap();
    post.send(Who(format!("{name} posted"))).unwrap();
    all.try_send(WhoAll(name)).unwrap();
    Reply(())
}

impl Plugin for Sender {
    type Face = To<Go>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Go>, SetupError> {
        if let Some(name) = self.bound {
            s.bind_grants_module(name);
        }
        let go_ = s.message::<Go>(key);
        let post = s.post(&self.face.who, 10)?;
        s.actor(go, (go_, self.face.who, self.face.all, post));
        self.face
            .who
            .try_send(Who("setup".into()))
            .map_err(|e| SetupError::new("who", format!("{e:?}"), ""))?;
        s.after(Duration::from_millis(5), self.face.who, Who("timer".into()))?;
        if self.child {
            s.add(
                Sender {
                    bound: None,
                    face: self.face,
                    child: false,
                },
                "child",
            )?;
        }
        Ok(go_)
    }
}

fn rig(rt: &Runtime) -> (ServiceFace, SaidLog) {
    let log = Arc::new(Mutex::new(vec![]));
    let (_, face) = rt.add(Service(log.clone()), ()).unwrap();
    (face, log)
}

fn ask(rt: &Runtime, go: To<Go>, name: &str) {
    let m = Go(name.into());
    rt.block_on(async move { go.ask(m).await }).unwrap().unwrap();
    let _ = rt.advance_by(Duration::from_millis(50), 100_000);
}

#[test]
fn a_plugin_bound_to_a_modules_grants_sends_in_its_name() {
    let rt = Runtime::stepped(21);
    let (face, log) = rig(&rt);
    let (_h, bound) = rt
        .add(
            Sender {
                bound: Some("mod-a"),
                face,
                child: true,
            },
            "bound",
        )
        .unwrap();
    ask(&rt, bound, "go");
    let got = std::mem::take(&mut *log.lock().unwrap());
    // Of the plugin and of its child: setup and timer; then asked, told, posted and in the batch.
    assert_eq!(got.len(), 8, "{got:?}");
    for (what, said) in &got {
        assert_eq!(*said, Ok(Some("mod-a".into())), "{what}");
    }
    // Native code that is bound to nothing has no module name.
    let (_h, free) = rt
        .add(
            Sender {
                bound: None,
                face,
                child: false,
            },
            "free",
        )
        .unwrap();
    ask(&rt, free, "free");
    let got = std::mem::take(&mut *log.lock().unwrap());
    assert!(
        got.len() == 6 && got.iter().all(|(_, said)| *said == Ok(None)),
        "{got:?}"
    );
}

#[test]
fn a_batch_of_a_bound_plugin_and_a_free_one_has_no_one_sender() {
    let rt = Runtime::stepped(22);
    let (face, log) = rig(&rt);
    let (_a, bound) = rt
        .add(
            Sender {
                bound: Some("mod-a"),
                face,
                child: false,
            },
            "bound",
        )
        .unwrap();
    let (_b, free) = rt
        .add(
            Sender {
                bound: None,
                face,
                child: false,
            },
            "free",
        )
        .unwrap();
    rt.advance_by(Duration::from_millis(50), 100_000);
    log.lock().unwrap().clear();
    // Both messages arrive before the batch is taken: sent in one commit each, in one step of the caller.
    struct Both(ServiceFace);
    impl Plugin for Both {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _ = self.0.all.try_send(WhoAll("free".into()));
            struct Bound(ServiceFace);
            impl Plugin for Bound {
                type Face = ();
                fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
                    s.bind_grants_module("mod-a");
                    let _ = self.0.all.try_send(WhoAll("bound".into()));
                    Ok(())
                }
            }
            s.add(Bound(self.0), "in")
        }
    }
    rt.add(Both(face), "both").unwrap();
    rt.advance_by(Duration::from_millis(50), 100_000);
    assert_eq!(
        *log.lock().unwrap(),
        [("free:nobody bound:mod-a".to_string(), Err("mixed".to_string()))]
    );
    let _ = (bound, free);
}

/// The name is recorded when the message is sent: by the time it is read, the sender may be gone.
#[test]
fn a_bound_plugin_that_is_gone_is_not_taken_for_nobody() {
    let rt = Runtime::stepped(23);
    let (face, log) = rig(&rt);
    let hold = face.who;
    rt.spawn_background("hold", async move {
        hold.ask(Who("hold".into())).await.unwrap();
    });
    rt.advance_by(Duration::from_millis(1), 100_000);
    let (h, _) = rt
        .add(
            Sender {
                bound: Some("mod-a"),
                face,
                child: false,
            },
            "bound",
        )
        .unwrap();
    rt.remove(h);
    assert_eq!(log.lock().unwrap().len(), 0, "the service is still busy");
    rt.advance_by(Duration::from_secs(2), 100_000);
    assert_eq!(
        *log.lock().unwrap(),
        [
            ("hold".to_string(), Ok(None)),
            ("setup".to_string(), Ok(Some("mod-a".to_string())))
        ]
    );
}

/// Sends a message when dropped.
struct Says(To<Who>, &'static str);
impl Drop for Says {
    fn drop(&mut self) {
        let _ = self.0.try_send(Who(self.1.into()));
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "bound_name/Kid@1", key = String)]
struct Kid;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "bound_name/Derived@1", key = ())]
struct Derived;

fn derive(_: Watch<Kid>, _keep: Local<Says>) -> Out<Derived> {
    Out(Derived)
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bound_name/Pass@1", key = (), reply = ())]
struct Pass(String);

/// Exercises every sending path outside a normal handler, binding at the end of setup.
struct Many(ServiceFace);

async fn many(m: In<Go>, who: To<Who>, fwd: To<Pass>, kids: FamilySlot<Kid>, _keep: Local<Says>) -> Reply<()> {
    if m.0 == "hold" {
        let _says = Says(who, "handler dropped");
        std::future::pending::<()>().await;
    }
    funga_stroma::after("k", Duration::from_millis(1), who, Who("named timer".into())).unwrap();
    fwd.try_send(Pass("forwarded".into())).unwrap();
    kids.put("one".to_string(), Kid).unwrap();
    Reply(())
}

impl Plugin for Many {
    type Face = To<Go>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Go>, SetupError> {
        let who = self.0.who;
        let go = s.message::<Go>(key);
        let fwd = s.private_message::<Pass>(());
        let kids = s.family_slot::<Kid>("kids");
        s.actor(
            many,
            (go, who, fwd, kids, local_with(move || Says(who, "local dropped"))),
        );
        s.forward(&fwd, &who, |p: Pass| Some(Who(p.0)));
        let (seed, derived) = (s.state::<Kid>("seed".to_string()), s.state::<Derived>(()));
        s.actor_to(
            derive,
            (seed.read_only(), local_with(move || Says(who, "derived state dropped"))),
            derived,
        );
        s.every(Duration::from_millis(3), who, Who("every".into()));
        let task = move |name: &'static str, dropped: &'static str| async move {
            who.try_send(Who(name.into())).unwrap();
            let _says = Says(who, dropped);
            funga_stroma::sleep(Duration::from_millis(1)).await.unwrap();
            who.send(Who(format!("{name}, later"))).await.unwrap();
            std::future::pending::<()>().await
        };
        s.native_tasks()
            .spawn("pump", task("task", "task dropped"))
            .map_err(|e| SetupError::new("pump", format!("{e:?}"), ""))?;
        s.for_each_in(kids.read_only(), move |_, _, sub| {
            who.try_send(Who("child".into())).unwrap();
            sub.native_tasks()
                .spawn("kid", task("child's task", "child's task dropped"))
                .unwrap();
            Ok(())
        });
        s.bind_grants_module("mod-a");
        Ok(go)
    }
}

/// Native tasks, timers, forwarders, children, and drop guards of a bound plugin all act in its name.
#[test]
fn all_that_a_bound_plugin_does_is_done_in_its_name() {
    let rt = Runtime::stepped(25);
    let (face, log) = rig(&rt);
    let (h, go) = rt.add(Many(face), "many").unwrap();
    ask(&rt, go, "go");
    rt.spawn_background("holds a handler", async move {
        let _ = go.ask(Go("hold".into())).await;
    });
    rt.advance_by(Duration::from_millis(5), 100_000);
    rt.remove(h);
    rt.advance_by(Duration::from_millis(5), 100_000);
    let got = log.lock().unwrap().clone();
    for (what, said) in &got {
        assert_eq!(*said, Ok(Some("mod-a".into())), "{what}");
    }
    let mut kinds: Vec<&str> = got.iter().map(|(w, _)| w.as_str()).collect();
    kinds.sort();
    kinds.dedup();
    let want = [
        "child",
        "child's task",
        "child's task dropped",
        "child's task, later",
        "derived state dropped",
        "every",
        "forwarded",
        "handler dropped",
        "local dropped",
        "named timer",
        "task",
        "task dropped",
        "task, later",
    ];
    assert_eq!(kinds, want);
}
