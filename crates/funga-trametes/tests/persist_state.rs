//! `PersistPlugin`: a single state comes back at the start and is saved when it changes, and what is stored is never lost to the
//! state's first value.

use funga_stroma::{
    AwaitPoint, CallError, CrashAction, CrashRestartMode, In, Key, Message, Plugin, Read, Reply, Runtime, Setup,
    SetupError, State, To, crash_sweep_await_points,
};
use funga_trametes::{
    KeyQuery, MemBacking, PersistFace, PersistFlush, PersistPlugin, PersistReady, PersistRetry, PutOutcome, Rows,
    StoreApi, StoreError, StorePlugin, SyncStoreBacking, decode_tagged, decode_versioned, encode_tagged,
    encode_versioned,
};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Doc@2", key = ())]
struct Doc(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/SetDoc@1", key = (), reply = Result<(), String>)]
enum SetDoc {
    Restore(Doc),
    To(u64),
}

const KEY: &str = "doc";

/// A store that fails on demand.
#[derive(Clone, Default)]
struct Store {
    held: MemBacking,
    get_fails: Arc<AtomicBool>,
    put_answers: Arc<Mutex<Option<PutOutcome>>>,
    puts: Arc<AtomicU32>,
}

impl SyncStoreBacking for Store {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.puts.fetch_add(1, SeqCst);
        match self.put_answers.lock().unwrap().clone() {
            Some(refusal) => refusal,
            None => self.held.put(key, val),
        }
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        match self.get_fails.load(SeqCst) {
            true => Err("the disk does not answer".into()),
            false => self.held.get(key),
        }
    }
    fn delete(&self, key: &str) -> Result<bool, String> {
        self.held.delete(key)
    }
    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        self.held.list(query, limit)
    }
    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        self.held.scan(query, limit)
    }
}

/// How the owner of the state deals with what was stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Takes,
    Refuses,
    Fails,
    Panics,
    IsGone,
}

struct App {
    api: StoreApi,
    owner: Owner,
}

struct AppFace {
    doc: Read<Doc>,
    set: To<SetDoc>,
    persist: PersistFace,
}

impl Plugin for App {
    type Face = AppFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<AppFace, SetupError> {
        let doc = s.state_with((), Doc(0));
        let set = s.message::<SetDoc>(());
        let owner = self.owner;
        let on_set = move |m: In<SetDoc>, doc: &mut Doc| -> Result<Reply<Result<(), String>>, CallError> {
            match (m.into_inner(), owner) {
                (SetDoc::Restore(_), Owner::Refuses) => return Ok(Reply(Err("not this one".into()))),
                (SetDoc::Restore(_), Owner::Fails) => return Err(CallError::Failed("on purpose".into())),
                (SetDoc::Restore(_), Owner::Panics) => panic!("on purpose"),
                (SetDoc::Restore(stored), _) => *doc = stored,
                (SetDoc::To(n), _) => doc.0 = n,
            }
            Ok(Reply(Ok(())))
        };
        s.group(doc).on(set, on_set);
        let apply = match owner {
            Owner::IsGone => {
                let (handle, gone) = s.mount(Short, "short")?;
                handle.remove();
                gone
            }
            _ => set,
        };
        let persist = PersistPlugin::new(doc.read_only(), KEY, self.api.get, self.api.put, apply, SetDoc::Restore);
        let persist = s.add(persist, "persist")?;
        Ok(AppFace {
            doc: doc.read_only(),
            set,
            persist,
        })
    }
}

/// Takes the message, and is removed at once.
struct Short;
impl Plugin for Short {
    type Face = To<SetDoc>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<SetDoc>, SetupError> {
        let set = s.private_message::<SetDoc>(());
        s.actor(|_: In<SetDoc>| Reply(Ok::<(), String>(())), set);
        Ok(set)
    }
}

fn start(store: &Store, owner: Owner) -> (Runtime, AppFace) {
    let rt = Runtime::stepped(1);
    let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
    let (_, app) = rt.add(App { api: face.api, owner }, ()).unwrap();
    rt.advance_by(Duration::from_secs(5), 100_000);
    (rt, app)
}

fn set(rt: &Runtime, app: &AppFace, n: u64) {
    rt.block_on(app.set.ask(SetDoc::To(n))).unwrap().unwrap().unwrap();
    rt.advance_by(Duration::from_secs(5), 100_000);
}

fn failure(ready: &PersistReady) -> Option<StoreError> {
    ready.error().cloned()
}

#[test]
fn whatever_makes_a_restore_fail_the_stored_value_stays_and_the_failure_is_told() {
    let whole = encode_versioned(&Doc(77));
    let ways = [
        ("damaged", b"damaged".to_vec(), Owner::Takes),
        ("cut short", whole[..whole.len() - 1].to_vec(), Owner::Takes),
        ("another kind", encode_tagged("test/Other", 2, &Doc(77)), Owner::Takes),
        ("an older version", encode_tagged("test/Doc", 1, &Doc(77)), Owner::Takes),
        ("a later version", encode_tagged("test/Doc", 3, &Doc(77)), Owner::Takes),
        ("the store fails", whole.clone(), Owner::Takes),
        ("the owner refuses it", whole.clone(), Owner::Refuses),
        ("the owner fails", whole.clone(), Owner::Fails),
        ("the owner panics", whole.clone(), Owner::Panics),
        ("the restore message is gone", whole, Owner::IsGone),
    ];
    let mut lost = Vec::new();
    for (what, stored, owner) in ways {
        let store = Store::default();
        assert!(store.held.put(KEY, stored.clone()).is_stored());
        store.get_fails.store(what == "the store fails", SeqCst);
        let (rt, app) = start(&store, owner);
        let told = failure(&app.persist.ready.get().unwrap().unwrap()).is_some();
        set(&rt, &app, 5);
        store.get_fails.store(false, SeqCst);
        let kept = store.held.get(KEY).unwrap() == Some(stored);
        if !told || !kept || store.puts.load(SeqCst) > 0 {
            lost.push(format!("{what}: told {told}, kept {kept}"));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

#[test]
fn a_refused_write_is_tried_again() {
    for refusal in [PutOutcome::Full, PutOutcome::Error("on purpose".into())] {
        let store = Store::default();
        let (rt, app) = start(&store, Owner::Takes);
        *store.put_answers.lock().unwrap() = Some(refusal);
        set(&rt, &app, 5);
        *store.put_answers.lock().unwrap() = None;
        rt.advance_by(Duration::from_secs(5), 100_000);
        let stored = store.held.get(KEY).unwrap().unwrap();
        assert_eq!(decode_versioned::<Doc>(KEY, &stored), Ok(Doc(5)));
    }
}

#[test]
fn a_state_comes_back_and_is_saved_when_it_changes() {
    let store = Store::default();
    let (rt, app) = start(&store, Owner::Takes);
    let stored = || decode_versioned::<Doc>(KEY, &store.held.get(KEY).unwrap().unwrap()).unwrap();
    assert_eq!(stored(), Doc(0), "nothing was stored, so the first value is saved");
    set(&rt, &app, 77);
    assert_eq!(stored(), Doc(77));
    drop(rt);
    let puts = store.puts.load(SeqCst);
    let (rt, app) = start(&store, Owner::Takes);
    assert_eq!(app.doc.get().unwrap(), Some(Doc(77)));
    assert_eq!(store.puts.load(SeqCst), puts, "what came back is not written again");
    set(&rt, &app, 78);
    assert_eq!(stored(), Doc(78));
}

#[test]
fn a_value_of_an_older_version_is_read_by_the_upgrade() {
    struct Upgraded(StoreApi);
    impl Plugin for Upgraded {
        type Face = (Read<Doc>, Read<PersistReady>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let doc = s.state_with((), Doc(0));
            let set = s.message::<SetDoc>(());
            s.group(doc)
                .on(set, |m: In<SetDoc>, doc: &mut Doc| -> Reply<Result<(), String>> {
                    if let SetDoc::Restore(stored) = m.into_inner() {
                        *doc = stored;
                    }
                    Reply(Ok(()))
                });
            let persist = PersistPlugin::new(doc.read_only(), KEY, self.0.get, self.0.put, set, SetDoc::Restore);
            let persist = persist.with_upgrade(|key, found, bytes| match found {
                1 => decode_tagged::<u8>(key, bytes, "test/Doc", 1).map(|n| Doc(n.into())),
                _ => decode_versioned(key, bytes),
            });
            let ready = s.add(persist, "persist")?.ready;
            Ok((doc.read_only(), ready))
        }
    }
    for (version, comes_back) in [(1, true), (3, false)] {
        let store = Store::default();
        let stored = encode_tagged("test/Doc", version, &7u8);
        assert!(store.held.put(KEY, stored.clone()).is_stored());
        let rt = Runtime::stepped(1);
        let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
        let (_, (doc, ready)) = rt.add(Upgraded(face.api), ()).unwrap();
        rt.advance_by(Duration::from_secs(5), 100_000);
        assert_eq!(doc.get().unwrap(), Some(Doc(if comes_back { 7 } else { 0 })));
        assert_eq!(ready.get().unwrap().unwrap().is_restored(), comes_back);
        assert_eq!(
            store.held.get(KEY).unwrap(),
            Some(stored),
            "written again only when it changes"
        );
    }
}

#[test]
fn a_failed_restore_can_be_tried_again() {
    let store = Store::default();
    assert!(store.held.put(KEY, encode_versioned(&Doc(77))).is_stored());
    store.get_fails.store(true, SeqCst);
    let (rt, app) = start(&store, Owner::Takes);
    assert!(
        rt.block_on(app.persist.flush.ask(PersistFlush))
            .unwrap()
            .unwrap()
            .is_err(),
        "nothing can be saved"
    );
    store.get_fails.store(false, SeqCst);
    rt.block_on(app.persist.retry.ask(PersistRetry)).unwrap().unwrap();
    rt.advance_by(Duration::from_secs(5), 100_000);
    assert!(app.persist.ready.get().unwrap().unwrap().is_restored());
    assert_eq!(app.doc.get().unwrap(), Some(Doc(77)));
    set(&rt, &app, 5);
    let stored = store.held.get(KEY).unwrap().unwrap();
    assert_eq!(decode_versioned::<Doc>(KEY, &stored), Ok(Doc(5)));
}

#[test]
fn a_flush_answers_when_the_change_is_stored_or_why_it_is_not() {
    let store = Store::default();
    let (rt, app) = start(&store, Owner::Takes);
    let flush = || rt.block_on(app.persist.flush.ask(PersistFlush)).unwrap().unwrap();
    let change = |n| rt.block_on(app.set.ask(SetDoc::To(n))).unwrap().unwrap().unwrap();
    change(5);
    let first = flush().unwrap();
    assert_eq!(
        decode_versioned::<Doc>(KEY, &store.held.get(KEY).unwrap().unwrap()),
        Ok(Doc(5))
    );
    let puts = store.puts.load(SeqCst);
    assert_eq!(flush(), Ok(first), "nothing new");
    assert_eq!(store.puts.load(SeqCst), puts);
    *store.put_answers.lock().unwrap() = Some(PutOutcome::Full);
    change(6);
    assert!(flush().unwrap_err().contains("store full"));
    let health = app.persist.health.get().unwrap().unwrap();
    assert!(
        health.dirty && health.retry_scheduled && health.failed_writes > 0,
        "{health:?}"
    );
    *store.put_answers.lock().unwrap() = None;
    assert!(flush().unwrap() > first);
    let health = app.persist.health.get().unwrap().unwrap();
    assert!(!health.dirty && health.last_error.is_none(), "{health:?}");
}

type Hook = Box<dyn Fn(&AwaitPoint) -> CrashAction + Send + Sync>;

/// The value is written at every place where the restore and the saving wait, or crashed there: it is never lost, and the last
/// change arrives after the next flush.
#[test]
fn a_crash_wherever_it_waits_loses_nothing() {
    for target in ["PersistReady@1", "PersistHealth@1"] {
        let run = |store: &Store, hook: Option<Hook>| {
            let rt = Runtime::stepped(1);
            if let Some(hook) = hook {
                rt.set_await_hook(hook);
            }
            let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
            let (_, app) = rt
                .add(
                    App {
                        api: face.api,
                        owner: Owner::Takes,
                    },
                    (),
                )
                .unwrap();
            rt.advance_by(Duration::from_secs(5), 100_000);
            (rt, app)
        };
        let seeded = || {
            let store = Store::default();
            assert!(store.held.put(KEY, encode_versioned(&Doc(77))).is_stored());
            store
        };
        let report = crash_sweep_await_points::<String, _, _>(
            target,
            || {
                let (rt, app) = run(&seeded(), None);
                set(&rt, &app, 78);
                Ok(rt.await_points())
            },
            |mode, at, hook, _| {
                let store = seeded();
                let (rt, app) = run(&store, Some(Box::new(move |p| hook(p))));
                let ready = app.persist.ready.get().unwrap().unwrap();
                let stored = || decode_versioned::<Doc>(KEY, &store.held.get(KEY).unwrap().unwrap()).unwrap();
                if !ready.is_restored() && stored() != Doc(77) {
                    return Err(format!("{at}: {ready:?}, and yet {:?} is stored", stored()));
                }
                set(&rt, &app, 78);
                rt.clear_await_hook();
                if ready.is_restored() {
                    let flushed = rt.block_on(app.persist.flush.ask(PersistFlush)).unwrap().unwrap();
                    if flushed.is_err() || stored() != Doc(78) {
                        return Err(format!("{at}: {flushed:?}, {:?}", stored()));
                    }
                }
                if mode == CrashRestartMode::ColdRestart {
                    let before = stored();
                    drop((rt, app));
                    let (_rt, app) = run(&store, None);
                    if app.doc.get().unwrap() != Some(before) {
                        return Err(format!("{at}: after a cold start {:?}", app.doc.get()));
                    }
                }
                Ok(())
            },
        );
        let report = report.unwrap();
        assert!(
            !report.discovered_indices.is_empty() && report.all_crashed(),
            "{target}: {report:?}"
        );
    }
}

/// Whenever a change comes during the start, it is stored when a flush says so, also if whoever saves crashes once at any place, and also
/// if the value becomes again what was stored before.
#[test]
fn a_change_at_any_moment_of_the_start_is_saved() {
    let mut lost = Vec::new();
    for seed in 0..10 {
        for back_after in [None, Some(1), Some(4), Some(12)] {
            for crash_at in 0..4 {
                for moment in 0.. {
                    let store = Store::default();
                    assert!(store.held.put(KEY, encode_versioned(&Doc(77))).is_stored());
                    let rt = Runtime::stepped(seed);
                    let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
                    let app = App {
                        api: face.api,
                        owner: Owner::Takes,
                    };
                    let (_, app) = rt.add(app, ()).unwrap();
                    let settled = rt.run_until_settled(moment).steps() < moment;
                    let waits = AtomicU32::new(0);
                    rt.set_await_hook(move |p| {
                        let here = p.target.contains("PersistHealth@1") && waits.fetch_add(1, SeqCst) + 1 == crash_at;
                        match here {
                            true => CrashAction::Crash("on purpose".into()),
                            false => CrashAction::Continue,
                        }
                    });
                    app.set.try_send(SetDoc::To(5)).unwrap();
                    if let Some(steps) = back_after {
                        rt.run_until_settled(steps);
                        app.set.try_send(SetDoc::To(77)).unwrap();
                    }
                    rt.advance_by(Duration::from_secs(1), 100_000);
                    rt.clear_await_hook();
                    rt.block_on(app.persist.flush.ask(PersistFlush))
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    let saved = decode_versioned::<Doc>(KEY, &store.held.get(KEY).unwrap().unwrap()).unwrap();
                    if app.doc.get().unwrap() != Some(saved) {
                        lost.push((seed, back_after, crash_at, moment));
                    }
                    if settled {
                        assert!(moment > 10, "{moment}");
                        break;
                    }
                }
            }
        }
    }
    assert!(
        lost.is_empty(),
        "{} of them, (seed, back after, crash at, moment): {:?}",
        lost.len(),
        &lost[..lost.len().min(5)]
    );
}

#[test]
fn an_interrupted_restore_starts_again_by_itself_but_retries_are_bounded() {
    for seed in 1..=200 {
        for once in [true, false] {
            let store = Store::default();
            assert!(store.held.put(KEY, encode_versioned(&Doc(77))).is_stored());
            let rt = Runtime::stepped(seed);
            let waits = AtomicU32::new(0);
            rt.set_await_hook(move |p| {
                if p.target.contains("PersistReady@1") && (waits.fetch_add(1, SeqCst) == 0 || !once) {
                    CrashAction::Crash("interrupted".into())
                } else {
                    CrashAction::Continue
                }
            });
            let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
            let (_, app) = rt
                .add(
                    App {
                        api: face.api,
                        owner: Owner::Takes,
                    },
                    (),
                )
                .unwrap();
            let outcome = rt.advance_by(Duration::from_secs(60), 10_000);
            assert!(outcome.steps() < 10_000, "{outcome:?}");
            let ready = app.persist.ready.get().unwrap().unwrap();
            assert_eq!(store.puts.load(SeqCst), 0, "seed {seed}, {ready:?}");
            if once {
                assert_eq!(rt.injected_crashes(), 1);
                assert!(ready.is_restored(), "{ready:?}");
                assert_eq!(app.doc.get().unwrap(), Some(Doc(77)));
            } else {
                assert_eq!(rt.injected_crashes(), 2, "seed {seed}, {ready:?}");
                assert!(ready.error().is_some(), "{ready:?}");
                rt.clear_await_hook();
                rt.block_on(app.persist.retry.ask(PersistRetry)).unwrap().unwrap();
                rt.run_until_settled(10_000);
                assert!(app.persist.ready.get().unwrap().unwrap().is_restored());
            }
            assert_eq!(store.held.get(KEY).unwrap(), Some(encode_versioned(&Doc(77))));
        }
    }
}

/// At one percent, a turn can hold only one of the 64 places of any private mailbox.
#[test]
fn a_restore_can_start_with_one_staged_place() {
    for (sender, total, crashes) in [(1, 50, 0), (25, 1, 1), (1, 1, 2)] {
        let store = Store::default();
        assert!(store.held.put(KEY, encode_versioned(&Doc(77))).is_stored());
        let rt = Runtime::builder()
            .stepped(4)
            .staged_tell_sender_share_pct(sender)
            .staged_tell_total_share_pct(total)
            .build();
        let waits = AtomicU32::new(0);
        rt.set_await_hook(move |p| {
            if p.target.contains("PersistReady@1") && waits.fetch_add(1, SeqCst) < crashes {
                CrashAction::Crash("interrupted".into())
            } else {
                CrashAction::Continue
            }
        });
        let (_, face) = rt.add(StorePlugin::with_sync_backing(store.clone()), "main").unwrap();
        let (_, app) = rt
            .add(
                App {
                    api: face.api,
                    owner: Owner::Takes,
                },
                (),
            )
            .unwrap();
        let outcome = rt.run_until_settled(10_000);
        assert!(outcome.steps() < 10_000, "{outcome:?}");
        let ready = app.persist.ready.get().unwrap().unwrap();
        assert_eq!(rt.injected_crashes(), u64::from(crashes));
        if crashes == 2 {
            assert!(ready.error().is_some(), "{ready:?}");
        } else {
            assert!(ready.is_restored(), "{ready:?}");
            assert_eq!(app.doc.get().unwrap(), Some(Doc(77)));
        }
        assert_eq!(store.puts.load(SeqCst), 0);
    }
}
