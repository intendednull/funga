//! A store and what is saved in it, for modules: each has its own keys, gets back what it saved, and never writes over what it could
//! not read.

use funga_stroma::{CallError, In, Key, Message, Plugin, Read, Reply, Setup, SetupError, State, To};
use funga_stroma_host::manager::Loaded;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_trametes::{
    Get, KeyQuery, MemBacking, PersistFace, PersistPlugin, PersistReady, PersistRetry, Put, PutOutcome, Rows,
    StoreBacking, StoreError, StoreFace, StoreFuture, StorePlugin, SyncStoreBacking, decode_versioned, encode_tagged,
    encode_versioned, family_key, instance_key,
};
use module_tests::{BOTH, Rig, Way, real::TestHostEnv, wasm};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};
use test_store::{Answer, Doc, Row, StoreCmd, TestStoreFace, TestStorePlugin};

const MODULE: &str = "test-store";
const CALLS: [&str; 6] = [
    "store/Put@1",
    "store/PutBatch@1",
    "store/Get@1",
    "store/Delete@1",
    "store/List@1",
    "store/Scan@1",
];

/// A store that waits, counts, and refuses writes when it is told to.
#[derive(Clone, Default)]
struct Store {
    held: MemBacking,
    refuses: Arc<Mutex<Option<PutOutcome>>>,
    /// While it is shut, a write waits.
    shut: Arc<Mutex<bool>>,
    /// Get and scan fail.
    unread: Arc<Mutex<bool>>,
    puts: Arc<AtomicU64>,
    deletes: Arc<AtomicU64>,
}

impl StoreBacking for Store {
    fn put(&self, key: String, val: Vec<u8>) -> StoreFuture<'_, PutOutcome> {
        self.put_batch(vec![(key, val)])
    }
    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> StoreFuture<'_, PutOutcome> {
        self.puts.fetch_add(1, SeqCst);
        Box::pin(async move {
            while *self.shut.lock() {
                let _ = funga_stroma::sleep(Duration::from_millis(5)).await;
            }
            let refusal = self.refuses.lock().clone();
            refusal.unwrap_or_else(|| self.held.put_batch(entries))
        })
    }
    fn get(&self, key: String) -> StoreFuture<'_, Result<Option<Vec<u8>>, String>> {
        Box::pin(async move {
            match *self.unread.lock() {
                true => Err("on purpose".into()),
                false => self.held.get(&key),
            }
        })
    }
    fn delete(&self, key: String) -> StoreFuture<'_, Result<bool, String>> {
        self.deletes.fetch_add(1, SeqCst);
        Box::pin(async move { self.held.delete(&key) })
    }
    fn list(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async move { self.held.list(&query, limit) })
    }
    fn scan(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Rows, String>> {
        Box::pin(async move {
            match *self.unread.lock() {
                true => Err("on purpose".into()),
                false => self.held.scan(&query, limit),
            }
        })
    }
}

impl Store {
    fn all(&self) -> Rows {
        self.held.scan(&KeyQuery::all(), u32::MAX).unwrap()
    }
}

fn import(s: &mut Setup, of: &str) -> TestStoreFace {
    TestStoreFace {
        cmd: s.import_message_from(of, ()),
        doc: s.import_state_from(of, ()),
        restores: s.import_state_from(of, ()),
    }
}

fn rig(store: &Store) -> (Rig, StoreFace) {
    let rig = Rig::new(7);
    let (_, face) = rig.rt.add(StorePlugin::with_backing(store.clone()), "main").unwrap();
    rig.settle();
    (rig, face)
}

fn grant(rig: &Rig, name: &str) {
    for kind in CALLS {
        rig.host.grants().grant(name, kind, Dir::Call, None, "test");
    }
}

/// Loads the module under another name than its own.
fn load_as(rig: &Rig, name: &str) -> TestStoreFace {
    grant(rig, name);
    rig.load_as(MODULE, name);
    rig.import(name, import)
}

fn start(rig: &Rig, way: Way) -> TestStoreFace {
    grant(rig, MODULE);
    let face = rig.start(way, MODULE, TestStorePlugin, import);
    rig.pass(Duration::from_secs(1));
    face
}

fn ask(rig: &Rig, face: &TestStoreFace, cmd: StoreCmd) -> Answer {
    rig.ask(&face.cmd, cmd).unwrap()
}

fn key(way: Way, key: &str) -> String {
    match way {
        Way::Plugin => key.to_owned(),
        Way::Module => instance_key(MODULE, key),
    }
}

fn row_key(way: Way, row: u64) -> String {
    key(way, &family_key::<Row>("rows/", &row))
}

fn bytes(text: &str) -> Vec<u8> {
    text.as_bytes().to_vec()
}

#[test]
fn a_store_answers_a_module_as_it_does_a_plugin() {
    for way in BOTH {
        let (rig, _) = rig(&Store::default());
        let face = start(&rig, way);
        let ask = |cmd| ask(&rig, &face, cmd);
        let stored = Answer::Put(PutOutcome::Stored);
        assert_eq!(ask(StoreCmd::Put("log/1".into(), bytes("one"))), stored);
        let batch = vec![
            ("log/2".into(), bytes("two")),
            ("log/3".into(), bytes("three")),
            ("meta".into(), vec![]),
        ];
        assert_eq!(ask(StoreCmd::PutBatch(batch)), stored);
        assert_eq!(ask(StoreCmd::Get("log/1".into())), Answer::Got(Some(bytes("one"))));
        assert_eq!(ask(StoreCmd::Get("log/4".into())), Answer::Got(None));
        let logs = KeyQuery::prefix("log/");
        let keys = |keys: &[&str]| Answer::Keys(Ok(keys.iter().map(|k| (*k).to_owned()).collect()));
        assert_eq!(ask(StoreCmd::List(logs.clone(), 2)), keys(&["log/1", "log/2"]));
        assert_eq!(
            ask(StoreCmd::List(logs.after("log/2"), 2)),
            keys(&["log/3"]),
            "the next page"
        );
        assert_eq!(ask(StoreCmd::List(logs, 0)), keys(&[]));
        let from_two = KeyQuery::range(Some("log/2".into()), Some("log/9".into()));
        let rows = vec![("log/2".to_owned(), bytes("two")), ("log/3".to_owned(), bytes("three"))];
        assert_eq!(ask(StoreCmd::Scan(from_two, 9)), Answer::Rows(Ok(rows)));
        assert_eq!(ask(StoreCmd::Delete("log/1".into())), Answer::Deleted(Ok(true)));
        assert_eq!(ask(StoreCmd::Delete("log/1".into())), Answer::Deleted(Ok(false)));
    }
}

#[test]
fn a_module_reaches_only_its_own_keys() {
    let store = Store::default();
    let (rig, face) = rig(&store);
    let _ = rig.ask(
        &face.api.put,
        Put {
            key: "host's".into(),
            val: bytes("host"),
        },
    );
    let (a, b) = (load_as(&rig, "room-a"), load_as(&rig, "room-b"));
    for (room, val) in [(&a, "of a"), (&b, "of b")] {
        let batch = vec![
            ("secret".into(), bytes(val)),
            ("room-a\0secret".into(), bytes("forged")),
            ("room-b\0secret".into(), bytes("forged")),
        ];
        assert_eq!(
            ask(&rig, room, StoreCmd::PutBatch(batch)),
            Answer::Put(PutOutcome::Stored)
        );
    }
    assert_eq!(store.held.get("room-a\0secret").unwrap(), Some(bytes("of a")));
    assert_eq!(store.held.get("room-b\0secret").unwrap(), Some(bytes("of b")));
    assert_eq!(store.held.get("room-a\0room-b\0secret").unwrap(), Some(bytes("forged")));
    assert_eq!(
        ask(&rig, &a, StoreCmd::Put("only a's".into(), bytes("a"))),
        Answer::Put(PutOutcome::Stored)
    );
    for other in [
        "only a's",
        "room-a\0only a's",
        "room-a/only a's",
        "../room-a/only a's",
        "host's",
    ] {
        assert_eq!(
            ask(&rig, &b, StoreCmd::Get(other.into())),
            Answer::Got(None),
            "{other:?}"
        );
        assert_eq!(
            ask(&rig, &b, StoreCmd::Delete(other.into())),
            Answer::Deleted(Ok(false)),
            "{other:?}"
        );
    }
    let everything = [
        KeyQuery::all(),
        KeyQuery::prefix(""),
        KeyQuery::range(Some("\0".into()), Some("\u{10ffff}".into())),
        KeyQuery::range(Some(String::new()), None),
    ];
    for query in everything {
        let Answer::Keys(Ok(keys)) = ask(&rig, &b, StoreCmd::List(query.clone(), 99)) else {
            panic!("no list")
        };
        // The state that it saves is its own as well.
        assert_eq!(keys, ["doc", "room-a\0secret", "room-b\0secret", "secret"], "{query:?}");
        let Answer::Rows(Ok(rows)) = ask(&rig, &b, StoreCmd::Scan(query, 99)) else {
            panic!("no rows")
        };
        assert_eq!(rows.into_iter().map(|(k, _)| k).collect::<Vec<_>>(), keys);
    }
    assert_eq!(
        ask(&rig, &b, StoreCmd::List(KeyQuery::prefix("only"), 99)),
        Answer::Keys(Ok(vec![]))
    );
}

/// A plugin that is bound to the permissions of a module is that module for the store too.
#[test]
fn a_bound_plugin_does_not_write_among_the_hosts_keys() {
    struct Bound;
    impl Plugin for Bound {
        type Face = To<PutIt>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<PutIt>, SetupError> {
            s.bind_grants_module("mod-a");
            let (put, get) = (s.import_message::<Put>("main"), s.import_message::<Get>("main"));
            let it = s.message::<PutIt>(());
            s.actor(on_put_it, (it, put, get));
            Ok(it)
        }
    }
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/PutIt@1", key = (), reply = Option<Vec<u8>>)]
    struct PutIt;
    async fn on_put_it(_: In<PutIt>, put: To<Put>, get: To<Get>) -> Result<Reply<Option<Vec<u8>>>, CallError> {
        let before = get.ask(Get { key: "k".into() }).await?;
        let _ = put
            .ask(Put {
                key: "k".into(),
                val: b"bound".to_vec(),
            })
            .await?;
        Ok(Reply(before))
    }
    let store = Store::default();
    let (rig, face) = rig(&store);
    let _ = rig.ask(
        &face.api.put,
        Put {
            key: "k".into(),
            val: bytes("host"),
        },
    );
    rig.host.grants().grant("mod-a", "store/Put@1", Dir::Call, None, "test");
    rig.host.grants().grant("mod-a", "store/Get@1", Dir::Call, None, "test");
    let (_, it) = rig.rt.add(Bound, "bound").unwrap();
    assert_eq!(rig.ask(&it, PutIt), None, "it does not see what the host wrote");
    assert_eq!(
        store.all(),
        [("k".to_owned(), bytes("host")), ("mod-a\0k".to_owned(), bytes("bound"))]
    );
}

/// The module is gone when its second write is served; the write must not end up among the keys of the host.
#[test]
fn a_write_that_waited_while_its_module_was_unloaded_keeps_its_name() {
    let store = Store::default();
    let (rig, _) = rig(&store);
    grant(&rig, MODULE);
    let module = rig.load(MODULE);
    let face = rig.import(MODULE, import);
    *store.shut.lock() = true;
    for n in ["first", "second"] {
        face.cmd.try_send(StoreCmd::Put(n.into(), bytes(n))).unwrap();
        let _direct = rig
            .rt
            .add(Asks(face.cmd, StoreCmd::Put(format!("{n} too"), vec![])), n)
            .unwrap();
    }
    rig.settle();
    rig.host.unload_nowait(&module.m);
    rig.settle();
    assert_eq!(rig.host.status(&module.m), ModStatus::Unloaded);
    *store.shut.lock() = false;
    rig.pass(Duration::from_secs(1));
    let keys: Vec<String> = store.all().into_iter().map(|(k, _)| k).collect();
    assert!(keys.contains(&instance_key(MODULE, "first")), "{keys:?}");
    assert!(keys.iter().all(|k| k.starts_with("test-store\0")), "{keys:?}");
}

/// Asks once, and does not wait for the answer.
struct Asks(To<StoreCmd>, StoreCmd);
impl Plugin for Asks {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Asks(to, cmd) = self;
        let ask = async move { drop(to.ask(cmd).await) };
        s.native_tasks()
            .spawn("ask", ask)
            .map_err(|e| SetupError::new("ask", format!("{e:?}"), ""))
    }
}

#[test]
fn a_state_and_a_family_come_back_and_only_what_changes_is_written() {
    for way in BOTH {
        let store = Store::default();
        {
            let (rig, _) = rig(&store);
            let face = start(&rig, way);
            assert_eq!(
                rig.look(&face.restores).rows,
                PersistReady::Restored { anything: false }
            );
            for n in 0..50 {
                ask(&rig, &face, StoreCmd::PutRow(n, format!("row {n}")));
            }
            ask(&rig, &face, StoreCmd::SetDoc(5));
            assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
            store.puts.store(0, SeqCst);
            ask(&rig, &face, StoreCmd::PutRow(25, "changed".into()));
            ask(&rig, &face, StoreCmd::PutRow(99, "new".into()));
            ask(&rig, &face, StoreCmd::RemoveRow(10));
            assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
            assert_eq!((store.puts.load(SeqCst), store.deletes.load(SeqCst)), (2, 1), "{way:?}");
        }
        store.puts.store(0, SeqCst);
        let (rig, _) = rig(&store);
        let face = start(&rig, way);
        assert_eq!(rig.look(&face.restores).rows, PersistReady::Restored { anything: true });
        assert_eq!(rig.look(&face.doc).count, 5, "{way:?}");
        assert_eq!(ask(&rig, &face, StoreCmd::CountRows), Answer::Count(50));
        for (row, text) in [(10, None), (25, Some("changed")), (99, Some("new")), (3, Some("row 3"))] {
            let text = text.map(|t| Row(t.to_owned()));
            assert_eq!(ask(&rig, &face, StoreCmd::GetRow(row)), Answer::Row(text), "{way:?}");
        }
        assert_eq!(store.puts.load(SeqCst), 0, "what came back is not written again");
        let doc = store.held.get(&key(way, "doc")).unwrap().unwrap();
        assert_eq!(decode_versioned::<Doc>("doc", &doc).map(|d| d.count), Ok(5));
    }
}

/// The module has its states, so it can do without what is stored, and it must not stop because the store fails just then.
#[test]
fn a_restart_while_the_store_fails_stops_nothing() {
    let store = Store::default();
    let (rig, _) = rig(&store);
    grant(&rig, MODULE);
    let module = rig.load(MODULE);
    let face = rig.import(MODULE, import);
    rig.pass(Duration::from_secs(1));
    ask(&rig, &face, StoreCmd::SetDoc(1));
    ask(&rig, &face, StoreCmd::PutRow(1, "one".into()));
    assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
    *store.unread.lock() = true;
    rig.restart(&module);
    rig.pass(Duration::from_secs(1));
    ask(&rig, &face, StoreCmd::SetDoc(2));
    ask(&rig, &face, StoreCmd::RemoveRow(1));
    ask(&rig, &face, StoreCmd::PutRow(2, "two".into()));
    rig.pass(Duration::from_secs(1));
    assert_eq!(rig.host.status(&module.m), ModStatus::Running);
    assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
    *store.unread.lock() = false;
    let doc = store.held.get(&key(Way::Module, "doc")).unwrap().unwrap();
    assert_eq!(decode_versioned::<Doc>("", &doc).unwrap().count, 2);
    assert_eq!(store.held.get(&row_key(Way::Module, 1)).unwrap(), None);
    assert!(store.held.get(&row_key(Way::Module, 2)).unwrap().is_some());
}

/// The host keeps the states of a module that restarts. If the store is behind, they are newer than what is stored.
#[test]
fn a_restart_in_place_does_not_put_older_values_back() {
    let store = Store::default();
    let (rig, _) = rig(&store);
    grant(&rig, MODULE);
    let module: Loaded = rig.load(MODULE);
    let face = rig.import(MODULE, import);
    rig.pass(Duration::from_secs(1));
    ask(&rig, &face, StoreCmd::SetDoc(1));
    for (row, text) in [(1, "old"), (2, "goes")] {
        ask(&rig, &face, StoreCmd::PutRow(row, text.into()));
    }
    assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
    *store.refuses.lock() = Some(PutOutcome::Full);
    ask(&rig, &face, StoreCmd::SetDoc(2));
    ask(&rig, &face, StoreCmd::PutRow(1, "new".into()));
    ask(&rig, &face, StoreCmd::RemoveRow(2));
    assert!(matches!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Err(_))));
    rig.restart(&module);
    rig.pass(Duration::from_secs(1));
    assert_eq!(rig.look(&face.doc).count, 2);
    assert_eq!(
        ask(&rig, &face, StoreCmd::GetRow(1)),
        Answer::Row(Some(Row("new".into())))
    );
    assert_eq!(ask(&rig, &face, StoreCmd::GetRow(2)), Answer::Row(None));
    *store.refuses.lock() = None;
    assert_eq!(ask(&rig, &face, StoreCmd::Flush), Answer::Flushed(Ok(())));
    let stored = |k: String| store.held.get(&k).unwrap();
    let doc = stored(key(Way::Module, "doc")).unwrap();
    assert_eq!(decode_versioned::<Doc>("", &doc).unwrap().count, 2);
    assert_eq!(
        stored(row_key(Way::Module, 1)),
        Some(encode_versioned(&Row("new".into())))
    );
    assert_eq!(
        stored(row_key(Way::Module, 2)),
        None,
        "what was removed before the restart is gone from the store too"
    );
}

#[test]
fn a_module_that_cannot_read_what_it_saved_stops_and_leaves_it() {
    let doc = Doc {
        count: 9,
        note: "kept".into(),
    };
    let row = Row("kept".into());
    let cases = [
        (
            "a damaged state",
            key(Way::Module, "doc"),
            b"damaged".to_vec(),
            "can't be read",
        ),
        (
            "an older state",
            key(Way::Module, "doc"),
            encode_tagged("$module/Doc", 1, &9u64),
            "version 1",
        ),
        (
            "a later state",
            key(Way::Module, "doc"),
            encode_tagged("$module/Doc", 3, &doc),
            "version 3",
        ),
        (
            "a damaged row",
            row_key(Way::Module, 4),
            b"damaged".to_vec(),
            "can't be read",
        ),
        (
            "an older row",
            row_key(Way::Module, 4),
            encode_tagged("$module/Row", 7, &row),
            "version 7",
        ),
        (
            "a stray key",
            key(Way::Module, "rows/else"),
            encode_versioned(&row),
            "must belong to this family",
        ),
    ];
    for (what, at, planted, told) in cases {
        let store = Store::default();
        assert!(store.held.put(&at, planted.clone()).is_stored());
        assert!(
            store
                .held
                .put(&row_key(Way::Module, 5), encode_versioned(&row))
                .is_stored()
        );
        let before = store.all();
        let (rig, _) = rig(&store);
        grant(&rig, MODULE);
        let opts = LoadOpts {
            name: Some(MODULE.into()),
            ..Default::default()
        };
        let module = rig.try_load(MODULE, opts).unwrap();
        for _ in 0..50 {
            rig.pass(Duration::from_millis(100));
        }
        let status = rig.host.status(&module.m);
        assert!(
            matches!(&status, ModStatus::Failed(why) if why.contains(told)),
            "{what}: {status:?}"
        );
        let after = store.all();
        for entry in before {
            assert!(after.contains(&entry), "{what}: {} was changed", entry.0);
        }
    }
}

#[test]
fn reading_what_is_damaged_stops_the_module_unless_it_asks_for_the_error() {
    for (what, planted) in [
        ("damaged", b"damaged".to_vec()),
        ("older", encode_tagged("$module/Doc", 1, &9u64)),
    ] {
        let store = Store::default();
        let at = key(Way::Module, "other");
        assert!(store.held.put(&at, planted.clone()).is_stored());
        let (rig, _) = rig(&store);
        grant(&rig, MODULE);
        let module = rig.load(MODULE);
        let face = rig.import(MODULE, import);
        let soft = ask(&rig, &face, StoreCmd::ReadSoft("other".into()));
        match what {
            "damaged" => assert!(
                matches!(soft, Answer::Doc(Err(StoreError::Undecodable { .. }))),
                "{soft:?}"
            ),
            _ => assert!(
                matches!(
                    soft,
                    Answer::Doc(Err(StoreError::VersionMismatch {
                        found: 1,
                        expected: 2,
                        ..
                    }))
                ),
                "{soft:?}"
            ),
        }
        assert_eq!(ask(&rig, &face, StoreCmd::Read("absent".into())), Answer::Doc(Ok(None)));
        assert_eq!(rig.host.status(&module.m), ModStatus::Running);
        let _ = rig.rt.block_on(face.cmd.ask(StoreCmd::Read("other".into())));
        rig.settle();
        let status = rig.host.status(&module.m);
        assert!(matches!(status, ModStatus::Failed(_)), "{what}: {status:?}");
        assert_eq!(store.held.get(&at).unwrap(), Some(planted));
    }
}

/// Without permission the restore fails as in any other way. It can be tried again once the permission is there.
#[test]
fn without_permission_for_the_store_nothing_is_taken_for_empty() {
    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "test/Kept@1", key = ())]
    struct Kept(u64);
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Restore@1", key = (), reply = ())]
    struct Restore(Kept);
    struct Bound;
    impl Plugin for Bound {
        type Face = (Read<Kept>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            s.bind_grants_module("mod-a");
            let kept = s.state_with((), Kept(0));
            let restore = s.message::<Restore>(());
            s.group(kept).on(restore, |m: In<Restore>, kept: &mut Kept| {
                *kept = m.into_inner().0;
                Reply(())
            });
            let (get, put) = (s.import_message("main"), s.import_message("main"));
            let saved = PersistPlugin::new(kept.read_only(), "kept", get, put, restore, Restore).without_halt();
            let saved = s.add(saved, "saved")?;
            Ok((kept.read_only(), saved))
        }
    }
    let store = Store::default();
    let at = instance_key("mod-a", "kept");
    assert!(store.held.put(&at, encode_versioned(&Kept(77))).is_stored());
    let before = store.all();
    let (rig, _) = rig(&store);
    // It may write and not read: just the case in which a value taken for absent would be written over.
    rig.host.grants().grant("mod-a", "store/Put@1", Dir::Call, None, "test");
    let (_, (kept, saved)) = rig.rt.add(Bound, "bound").unwrap();
    rig.pass(Duration::from_secs(5));
    assert!(matches!(
        rig.look(&saved.ready),
        PersistReady::Failed(StoreError::Backend(_))
    ));
    assert_eq!(store.all(), before);
    rig.host.grants().grant("mod-a", "store/Get@1", Dir::Call, None, "test");
    rig.ask(&saved.retry, PersistRetry);
    rig.pass(Duration::from_secs(5));
    assert_eq!(rig.look(&saved.ready), PersistReady::Restored { anything: true });
    assert_eq!(rig.look(&kept), Kept(77));
    assert_eq!(store.all(), before);
}

/// While a store is slow, the module's facts say what it waits for, and the store's own that it is at work.
#[test]
fn whoever_waits_for_a_slow_store_is_seen_to_wait_for_it() {
    let env = TestHostEnv::new(64 << 20, false);
    let store = Store::default();
    let (_, face) = env.app.add(StorePlugin::with_backing(store.clone()), "main").unwrap();
    for kind in CALLS {
        env.host.grants().grant(MODULE, kind, Dir::Call, None, "test");
    }
    let opts = LoadOpts {
        name: Some(MODULE.into()),
        ..Default::default()
    };
    let module = env.host.load(&wasm(MODULE), &env.engine, &env.arr, opts).unwrap();
    let until = |what: &str, holds: &dyn Fn() -> bool| {
        let limit = Instant::now() + Duration::from_secs(10);
        while !holds() {
            assert!(
                Instant::now() < limit,
                "{what}: {:?}, {:?}",
                env.host.module_facts(&module.m),
                face.stats.get()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    until("it runs", &|| env.host.status(&module.m) == ModStatus::Running);
    struct Client;
    impl Plugin for Client {
        type Face = TestStoreFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<TestStoreFace, SetupError> {
            Ok(import(s, MODULE))
        }
    }
    let (_, client) = env.app.add(Client, "client").unwrap();
    until("it has saved its state", &|| {
        store.held.get(&key(Way::Module, "doc")).unwrap().is_some()
    });
    *store.shut.lock() = true;
    env.app
        .add(Asks(client.cmd, StoreCmd::Put("k".into(), vec![1])), "asks")
        .unwrap();
    until("the store is at work", &|| {
        face.stats.get().unwrap().is_some_and(|s| s.inflight == 1)
    });
    let waits = || env.host.module_facts(&module.m).waiting_on;
    until("it waits for the store", &|| {
        waits().is_some_and(|on| on.contains("store/Put@1"))
    });
    std::thread::sleep(Duration::from_millis(30)); // How long it took is what is measured.
    *store.shut.lock() = false;
    until("the store is done", &|| {
        face.stats
            .get()
            .unwrap()
            .is_some_and(|s| s.inflight == 0 && s.max_op_ms >= 30)
    });
    until("nobody waits", &|| waits().is_none_or(|on| !on.contains("store/")));
}

/// A family that is larger than one message comes back into a module as into a plugin.
#[test]
fn a_family_larger_than_a_message_comes_back() {
    for way in BOTH {
        let store = Store::default();
        for n in 0..12 {
            let row = encode_versioned(&Row("x".repeat(1 << 20)));
            assert!(store.held.put(&row_key(way, n), row).is_stored());
        }
        let (rig, _) = rig(&store);
        let face = start(&rig, way);
        // So much takes many steps, and the clock goes on only so far at a time.
        for _ in 0..50 {
            if rig.look(&face.restores).rows != PersistReady::Pending {
                break;
            }
            rig.pass(Duration::from_millis(100));
        }
        assert_eq!(
            rig.look(&face.restores).rows,
            PersistReady::Restored { anything: true },
            "{way:?}"
        );
        assert_eq!(ask(&rig, &face, StoreCmd::CountRows), Answer::Count(12), "{way:?}");
        assert_eq!(
            store.puts.load(SeqCst),
            1,
            "{way:?}: only the first value of the single state"
        );
    }
}
