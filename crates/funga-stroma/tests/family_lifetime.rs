//! A family that somebody reads is not forgotten when its last member goes. A handle to a family is
//! an id, so what keeps the family is the scope that declared the handle; when the last such scope
//! ends, it goes too.
use funga_stroma::{
    CallError, Config, Face, FamilyRead, FamilySlot, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError,
    State, To, WatchFamily,
};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "family_lifetime/Row@1", key = String)]
struct Row(u64);

/// A row in the unscoped family, by a plugin of its own: with the plugin the member goes.
struct Member(&'static str, u64);
impl Plugin for Member {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with(self.0.to_string(), Row(self.1));
        Ok(())
    }
}

/// The one plugin that writes the family `rows`.
struct Owner;
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "family_lifetime/Edit@1", key = (), reply = Result<(), CallError>)]
struct Edit {
    id: String,
    to: Option<u64>,
}
fn edit(m: In<Edit>, rows: FamilySlot<Row>) -> Reply<Result<(), CallError>> {
    let e = m.into_inner();
    Reply(match e.to {
        Some(n) => rows.put(e.id, Row(n)),
        None => rows.remove(e.id),
    })
}
impl Plugin for Owner {
    type Face = To<Edit>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Edit>, SetupError> {
        let rows = s.family_slot::<Row>("rows");
        let ask = s.message::<Edit>(());
        s.actor(edit, (ask, rows));
        Ok(ask)
    }
}

/// Reads either family: hands the handle out in its `Face`, reads through it in a handler, and follows it.
struct Reader {
    owned: bool,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "family_lifetime/Watched@1", key = ())]
struct Watched(Vec<String>);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "family_lifetime/Look@1", key = (), reply = Result<Vec<(String, u64)>, CallError>)]
struct Look;
#[derive(Clone, Copy, Face)]
struct ReaderFace {
    rows: FamilyRead<Row>,
    look: To<Look>,
    watched: Read<Watched>,
}
async fn look(_: In<Look>, rows: FamilyRead<Row>) -> Reply<Result<Vec<(String, u64)>, CallError>> {
    let got = rows.try_range_values_limited(.., 100).await;
    Reply(got.map(|v| v.into_iter().map(|(k, r)| (k, r.0)).collect()))
}
async fn watch(rows: WatchFamily<Row>, _: Config<()>) -> Watched {
    Watched(
        rows.range_values_limited(.., 100)
            .await
            .into_iter()
            .map(|(k, _)| k)
            .collect(),
    )
}
impl Plugin for Reader {
    type Face = ReaderFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<ReaderFace, SetupError> {
        let rows = if self.owned {
            s.family_in::<Row>("rows")
        } else {
            s.family::<Row>()
        };
        let (ask, watched) = (s.message::<Look>(()), s.state_with((), Watched::default()));
        s.actor(look, (ask, rows));
        s.actor_to(watch, (rows, ()), watched);
        Ok(ReaderFace {
            rows,
            look: ask,
            watched: watched.read_only(),
        })
    }
}

fn until(rt: &Runtime, what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "waited for {what}");
        if rt.is_stepped() {
            let _ = rt.advance_by(Duration::from_millis(1), 100_000);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// One runtime after the other, each ended before the next begins.
fn on_both(test: impl Fn(&Runtime)) {
    for real in [false, true] {
        let rt = if real {
            Runtime::builder().native_workers(2).build()
        } else {
            Runtime::stepped(3)
        };
        test(&rt);
        until(&rt, "every family to be gone", || rt.live_family_count() == 0);
        assert!(rt.check_invariants().is_empty(), "{:?}", rt.check_invariants());
        rt.shutdown();
    }
}

/// What the reader sees, in every way it can look.
fn sees(rt: &Runtime, reader: ReaderFace, want: &[(&str, u64)]) {
    let want: Vec<(String, u64)> = want.iter().map(|(k, n)| (k.to_string(), *n)).collect();
    assert_eq!(
        rt.block_on(reader.look.ask(Look)).unwrap().unwrap(),
        Ok(want.clone()),
        "in a handler"
    );
    let face = reader.rows;
    let got = rt
        .block_on(async move { face.try_range_values_limited(.., 100).await })
        .unwrap();
    assert_eq!(
        got.map(|v| v.into_iter().map(|(k, r)| (k, r.0)).collect()),
        Ok(want.clone()),
        "through the face"
    );
    let keys: Vec<String> = want.into_iter().map(|(k, _)| k).collect();
    until(rt, "the watcher to see them", || {
        reader.watched.get().unwrap() == Some(Watched(keys.clone()))
    });
}

#[test]
fn a_reader_sees_the_members_that_come_after_the_last_one_went() {
    on_both(|rt| {
        let (h, reader) = rt.add(Reader { owned: false }, ()).unwrap();
        sees(rt, reader, &[]);
        for n in 0..3 {
            let (a, ()) = rt.add(Member("a", n), "a").unwrap();
            let (b, ()) = rt.add(Member("b", n), "b").unwrap();
            sees(rt, reader, &[("a", n), ("b", n)]);
            rt.remove(a);
            rt.remove(b);
            sees(rt, reader, &[]);
        }
        rt.remove(h);
    });
}

/// The plugin that owns the family is reloaded: its rows go, its reader stays and sees those of the next one.
#[test]
fn a_reader_outlives_the_owner_of_the_family() {
    on_both(|rt| {
        let (h, reader) = rt.add(Reader { owned: true }, ()).unwrap();
        for n in 0..3 {
            let (owner, edit) = rt.add(Owner, ()).unwrap();
            let put = |to| {
                rt.block_on(edit.ask(Edit { id: "a".into(), to }))
                    .unwrap()
                    .unwrap()
                    .unwrap()
            };
            put(Some(n));
            sees(rt, reader, &[("a", n)]);
            put(None);
            sees(rt, reader, &[]);
            put(Some(n + 10));
            sees(rt, reader, &[("a", n + 10)]);
            rt.remove(owner);
            sees(rt, reader, &[]);
        }
        rt.remove(h);
    });
}

/// With the last reader's scope the family goes, so plugins that come and go leave nothing behind.
#[test]
fn the_family_goes_with_its_last_reader() {
    on_both(|rt| {
        let before = rt.live_family_count();
        for round in 0..5 {
            let (one, _) = rt.add(Reader { owned: false }, "one").unwrap();
            let (m, ()) = rt.add(Member("a", 1), ()).unwrap();
            let held = rt.live_family_count();
            rt.remove(m);
            assert_eq!(rt.live_family_count(), held, "round {round}: kept for its reader");
            rt.remove(one);
            until(rt, "the family to go with its reader", || {
                rt.live_family_count() == before
            });
        }
    });
}

/// A handle taken outside any plugin has no scope to keep the family for: it says `Gone` while there
/// is nobody, and finds the members that come later. A watch on it keeps the family for as long as
/// the watch lives.
#[test]
fn a_handle_from_outside_finds_the_family_again() {
    on_both(|rt| {
        let outside = rt.family::<Row>();
        let get = || {
            rt.block_on(async move { outside.try_get("a".to_string()).await })
                .unwrap()
        };
        for n in 0..3 {
            let (m, ()) = rt.add(Member("a", n), ()).unwrap();
            assert_eq!(get(), Ok(Some(Row(n))));
            rt.remove(m);
            assert!(matches!(get(), Err(CallError::Gone(_))), "{:?}", get());
        }
        let (m, ()) = rt.add(Member("a", 1), ()).unwrap();
        let mut watch = outside.watch_range(..).unwrap();
        rt.remove(m);
        assert!(!watch.try_recv().is_empty(), "a went");
        let (m, ()) = rt.add(Member("a", 2), ()).unwrap();
        assert!(!watch.try_recv().is_empty(), "and came again");
        drop(watch);
        rt.remove(m);
    });
}

#[test]
fn a_declared_member_waits_for_its_server_without_blocking_an_absent_key() {
    use funga_stroma::ToFamily;
    use std::sync::mpsc;

    #[derive(Debug, Clone, Message)]
    #[message(name = "family_lifetime/Ping@1", key = String, reply = u64)]
    struct Ping(u64);

    struct Mount(mpsc::Sender<()>, mpsc::Receiver<()>);
    impl Plugin for Mount {
        type Face = (To<Edit>, ToFamily<Ping>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rows = s.family_slot::<Row>("members");
            let ask = s.message::<Edit>(());
            s.actor(edit, (ask, rows));
            let pings = s.to_family_in::<Ping>("pings");
            let _same_setup = s.to_family_in::<Ping>("other");
            s.for_each_serving(rows, &[&pings], move |id, _, child| {
                let ping = child.message_in::<Ping>("pings", id);
                child.actor(|m: In<Ping>| Reply(m.0), ping);
                self.0.send(()).unwrap();
                self.1.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            });
            Ok((ask, pings))
        }
    }
    struct Elsewhere;
    impl Plugin for Elsewhere {
        type Face = ToFamily<Ping>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.to_family_in::<Ping>("other"))
        }
    }
    let rt = Runtime::builder().native_workers(4).build();
    let (_, other) = rt.add(Elsewhere, ()).unwrap();
    let missing = rt
        .block_on(other.ask_timeout("a", Ping(0), Duration::from_millis(100)))
        .unwrap();
    assert!(matches!(missing, Err(CallError::Gone(_))), "{missing:?}");
    let (started, ready) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let (_, (edit, pings)) = rt.add(Mount(started, wait), ()).unwrap();
    rt.block_on(edit.ask(Edit {
        id: "a".into(),
        to: Some(1),
    }))
    .unwrap()
    .unwrap()
    .unwrap();
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(other.try_send("a", Ping(0)), Err(CallError::Gone(_))));
    assert!(matches!(
        rt.block_on(other.wait_for_member("a")).unwrap(),
        Err(CallError::Gone(_))
    ));
    let mut ready = Box::pin(pings.wait_for_member("a"));
    assert!(
        ready
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    let unrelated = other.try_send("a", Ping(0));
    let pending = pings.try_send("a", Ping(1));
    let absent = pings.try_send("b", Ping(2));
    let mut send = std::pin::pin!(pings.send("a", Ping(3)));
    let poll = send
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
    resume.send(()).unwrap();
    assert!(matches!(unrelated, Err(CallError::Gone(_))), "{unrelated:?}");
    assert_eq!(rt.block_on(ready).unwrap(), Ok(()));
    assert_eq!(pending, Err(CallError::Full));
    assert!(matches!(absent, Err(CallError::Gone(_))), "{absent:?}");
    assert!(poll.is_pending(), "{poll:?}");
    assert_eq!(
        rt.block_on(pings.ask_timeout("a", Ping(4), Duration::from_secs(2)))
            .unwrap(),
        Ok(4)
    );
}
