//! `PersistFamilyPlugin`: the members of a family come back at the start, and each change is saved.

use funga_stroma::{
    CallError, Codec, CrashAction, CrashRestartMode, DecodeError, FamilyRead, FamilySlot, In, Key, Message, Plugin,
    Queue, Reader, Reply, Runtime, Setup, SetupError, State, To, crash_sweep_await_points,
};
use funga_trametes::{
    KeyQuery, MAX_VALUE_BYTES, MemBacking, PersistFace, PersistFamilyPlugin, PersistFlush, PersistReady, PersistRetry,
    Portion, PutOutcome, Rows, StoreApi, StoreBacking, StoreFace, StoreFuture, StorePlugin, SyncStoreBacking,
    decode_versioned, encode_versioned, family_key, member_key,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Row@1", key = u64)]
struct Row(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/Edit@1", key = (), reply = Result<(), String>)]
enum Edit {
    Restore(Vec<(u64, Row)>),
    Put(u64, String),
}

/// How the owner of the family deals with what was stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Takes,
    Refuses,
    Fails,
    /// Another row is there before the restored ones.
    HasOneAlready,
}

struct App {
    api: StoreApi,
    owner: Owner,
}

struct AppFace {
    rows: FamilyRead<Row>,
    edit: To<Edit>,
    persist: PersistFace,
}

impl Plugin for App {
    type Face = AppFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<AppFace, SetupError> {
        let rows = s.family_slot::<Row>(());
        let edit = s.message::<Edit>(());
        let owner = self.owner;
        let on_edit = move |m: In<Edit>, rows: FamilySlot<Row>| -> Result<Reply<Result<(), String>>, CallError> {
            match m.into_inner() {
                Edit::Restore(_) if owner == Owner::Refuses => return Ok(Reply(Err("not these".into()))),
                Edit::Restore(_) if owner == Owner::Fails => return Err(CallError::Failed("on purpose".into())),
                Edit::Restore(stored) => {
                    for (k, row) in stored {
                        rows.put(k, row)?;
                    }
                    if owner == Owner::HasOneAlready {
                        rows.put(99, Row("early".into()))?;
                    }
                }
                Edit::Put(k, text) => rows.put(k, Row(text))?,
            }
            Ok(Reply(Ok(())))
        };
        s.actor(on_edit, (edit, rows));
        let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.api, edit, |p| Edit::Restore(p.members));
        let persist = s.add(persist, "persist")?;
        Ok(AppFace {
            rows: rows.read_only(),
            edit,
            persist,
        })
    }
}

fn start(held: &MemBacking, owner: Owner) -> (Runtime, AppFace) {
    let rt = Runtime::stepped(1);
    let (_, face) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
    let (_, app) = rt.add(App { api: face.api, owner }, ()).unwrap();
    rt.advance_by(Duration::from_secs(5), 100_000);
    (rt, app)
}

fn put(rt: &Runtime, app: &AppFace, k: u64, text: &str) {
    rt.block_on(app.edit.ask(Edit::Put(k, text.into())))
        .unwrap()
        .unwrap()
        .unwrap();
    rt.advance_by(Duration::from_secs(5), 100_000);
}

fn stored(held: &MemBacking) -> Vec<String> {
    let rows = held.scan(&KeyQuery::all(), 100).unwrap();
    rows.iter()
        .map(|(k, v)| decode_versioned::<Row>(k, v).unwrap().0)
        .collect()
}

#[test]
fn if_the_owner_does_not_take_what_was_stored_nothing_is_written_and_the_failure_is_told() {
    let mut lost = Vec::new();
    for owner in [Owner::Refuses, Owner::Fails] {
        let held = MemBacking::new();
        let (rt, app) = start(&held, Owner::Takes);
        put(&rt, &app, 1, "one");
        drop(rt);
        let before = held.scan(&KeyQuery::all(), 100).unwrap();
        let (rt, app) = start(&held, owner);
        let told = app.persist.ready.get().unwrap().unwrap().error().is_some();
        put(&rt, &app, 1, "other");
        if !told || held.scan(&KeyQuery::all(), 100).unwrap() != before {
            lost.push(format!("{owner:?}: told {told}"));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

#[test]
fn a_member_that_is_there_before_the_restore_ends_is_saved_too() {
    let held = MemBacking::new();
    let (rt, app) = start(&held, Owner::Takes);
    put(&rt, &app, 1, "one");
    drop(rt);
    let (rt, app) = start(&held, Owner::HasOneAlready);
    assert_eq!(rt.block_on(app.rows.len()).unwrap(), 2);
    assert_eq!(stored(&held), ["one", "early"]);
}

#[test]
fn an_unchanged_family_is_not_written_again_at_the_start() {
    let held = MemBacking::new();
    let (rt, app) = start(&held, Owner::Takes);
    put(&rt, &app, 1, "one");
    put(&rt, &app, 2, "two");
    drop(rt);
    let rt = Runtime::stepped(1);
    let (_, face) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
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
    assert_eq!(rt.block_on(app.rows.len()).unwrap(), 2);
    assert_eq!(face.stats.get().unwrap().unwrap().puts, 0);
    put(&rt, &app, 2, "zwei");
    assert_eq!(stored(&held), ["one", "zwei"]);
    assert_eq!(face.stats.get().unwrap().unwrap().puts, 1);
}

/// A write at a time, held up as long as it is told to; and what a sync has made durable.
#[derive(Clone, Default)]
struct Slow {
    held: MemBacking,
    durable: Arc<Mutex<Rows>>,
    put_shut: Arc<AtomicBool>,
    sync_shut: Arc<AtomicBool>,
    full: Arc<AtomicBool>,
    sync_fails: Arc<AtomicBool>,
    delete_fails: Arc<AtomicBool>,
    syncs: Arc<AtomicU64>,
    deleted: Arc<Mutex<Vec<String>>>,
}

async fn while_shut(shut: &AtomicBool) {
    while shut.load(SeqCst) {
        let _ = funga_stroma::sleep(Duration::from_millis(5)).await;
    }
}

impl StoreBacking for Slow {
    fn put(&self, key: String, val: Vec<u8>) -> StoreFuture<'_, PutOutcome> {
        Box::pin(async move {
            while_shut(&self.put_shut).await;
            match self.full.load(SeqCst) {
                true => PutOutcome::Full,
                false => self.held.put(&key, val),
            }
        })
    }
    fn get(&self, key: String) -> StoreFuture<'_, Result<Option<Vec<u8>>, String>> {
        Box::pin(async move { self.held.get(&key) })
    }
    fn delete(&self, key: String) -> StoreFuture<'_, Result<bool, String>> {
        self.deleted.lock().unwrap().push(key.clone());
        Box::pin(async move {
            match self.delete_fails.load(SeqCst) {
                true => Err("on purpose".into()),
                false => self.held.delete(&key),
            }
        })
    }
    fn list(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async move { self.held.list(&query, limit) })
    }
    fn scan(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Rows, String>> {
        Box::pin(async move { self.held.scan(&query, limit) })
    }
    fn sync(&self) -> StoreFuture<'_, Result<(), String>> {
        Box::pin(async move {
            while_shut(&self.sync_shut).await;
            self.syncs.fetch_add(1, SeqCst);
            if self.sync_fails.load(SeqCst) {
                return Err("on purpose".into());
            }
            *self.durable.lock().unwrap() = self.held.scan(&KeyQuery::all(), u32::MAX)?;
            Ok(())
        })
    }
}

impl Slow {
    fn is_durable(&self, k: u64) -> bool {
        self.durable
            .lock()
            .unwrap()
            .iter()
            .any(|(key, _)| *key == family_key::<Row>("rows/", &k))
    }
}

/// Changes to many members at once, and a family with a large number of them.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/Many@1", key = (), reply = ())]
enum Many {
    Restore(Vec<(u64, Row)>),
    Put(Vec<u64>, String),
    Remove(Vec<u64>),
    Swap { goes: u64, comes: u64 },
    Grow { key: u64, bytes: usize },
}

struct Synced {
    store: StoreFace,
    page: u32,
}

struct SyncedFace {
    rows: FamilyRead<Row>,
    many: To<Many>,
    persist: PersistFace,
}

impl Plugin for Synced {
    type Face = SyncedFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<SyncedFace, SetupError> {
        let rows = s.family_slot::<Row>(());
        let many = s.message::<Many>(());
        let on_many = |m: In<Many>, rows: FamilySlot<Row>| -> Result<Reply<()>, CallError> {
            match m.into_inner() {
                Many::Restore(stored) => {
                    for (k, row) in stored {
                        rows.put(k, row)?;
                    }
                }
                Many::Put(keys, text) => {
                    for k in keys {
                        rows.put(k, Row(format!("{text} {k}")))?;
                    }
                }
                Many::Remove(keys) => {
                    for k in keys {
                        rows.remove(k)?;
                    }
                }
                Many::Grow { key, bytes } => rows.put(key, Row("x".repeat(bytes)))?,
                Many::Swap { goes, comes } => {
                    rows.remove(goes)?;
                    rows.put(comes, Row(format!("swapped {comes}")))?;
                }
            }
            Ok(Reply(()))
        };
        s.actor(on_many, (many, rows));
        let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.store.api, many, |p| {
            Many::Restore(p.members)
        });
        let persist = persist
            .with_sync(self.store.sync)
            .with_page_size(self.page)
            .with_retry_after(Duration::from_millis(50));
        let persist = s.add(persist, "persist")?;
        Ok(SyncedFace {
            rows: rows.read_only(),
            many,
            persist,
        })
    }
}

fn synced(rt: &Runtime, slow: &Slow, page: u32) -> SyncedFace {
    let (_, store) = rt.add(StorePlugin::with_backing(slow.clone()), "main").unwrap();
    rt.add(Synced { store, page }, "synced").unwrap().1
}

fn many(rt: &Runtime, app: &SyncedFace, m: Many) {
    rt.block_on(app.many.ask(m)).unwrap().unwrap();
}

fn flush(rt: &Runtime, app: &SyncedFace) -> Result<u64, String> {
    rt.block_on(app.persist.flush.ask(PersistFlush)).unwrap().unwrap()
}

#[test]
fn a_flush_waits_until_the_changes_are_durable() {
    let (rt, slow) = (Runtime::stepped(1), Slow::default());
    let app = synced(&rt, &slow, 512);
    rt.run_until_settled(1_000);
    assert_eq!(flush(&rt, &app), Ok(0));
    slow.sync_shut.store(true, SeqCst);
    many(&rt, &app, Many::Put(vec![1, 2], "row".into()));
    rt.advance_by(Duration::from_secs(1), 100_000);
    assert_eq!(slow.held.list(&KeyQuery::all(), 9).unwrap().len(), 2, "both are stored");
    assert!(!slow.is_durable(1));
    assert_eq!(
        app.persist.health.get().unwrap().unwrap().last_synced_seq,
        0,
        "and yet they do not count as saved"
    );
    slow.sync_shut.store(false, SeqCst);
    let saved = flush(&rt, &app).unwrap();
    assert!(saved >= 2 && slow.is_durable(1) && slow.is_durable(2));
    let health = app.persist.health.get().unwrap().unwrap();
    assert!(!health.dirty && health.last_synced_seq == saved, "{health:?}");
    let syncs = slow.syncs.load(SeqCst);
    assert_eq!(flush(&rt, &app), Ok(saved));
    assert_eq!(slow.syncs.load(SeqCst), syncs, "nothing new, no sync");
}

#[test]
fn a_flush_says_why_a_change_is_not_saved_and_it_is_saved_later_by_itself() {
    let (rt, slow) = (Runtime::stepped(1), Slow::default());
    let app = synced(&rt, &slow, 512);
    rt.run_until_settled(1_000);
    let health = || app.persist.health.get().unwrap().unwrap();
    slow.full.store(true, SeqCst);
    many(&rt, &app, Many::Put(vec![1], "row".into()));
    assert!(flush(&rt, &app).unwrap_err().contains("store full"));
    let sick = health();
    assert!(
        sick.dirty && sick.retry_scheduled && sick.failed_writes >= 1 && sick.last_synced_seq == 0,
        "{sick:?}"
    );
    assert!(sick.last_error.is_some_and(|e| e.contains("store full")));
    slow.full.store(false, SeqCst);
    slow.sync_fails.store(true, SeqCst);
    assert!(flush(&rt, &app).unwrap_err().contains("on purpose"));
    let sick = health();
    assert!(
        sick.dirty && sick.last_synced_seq == 0,
        "stored, and not durable: {sick:?}"
    );
    slow.sync_fails.store(false, SeqCst);
    // Nobody asks, and nothing changes.
    rt.advance_by(Duration::from_millis(100), 100_000);
    let well = health();
    assert!(
        !well.dirty && !well.retry_scheduled && well.last_error.is_none(),
        "{well:?}"
    );
    assert!(slow.is_durable(1) && well.last_synced_seq >= 1);
}

/// The wishes to save come faster than they are served, and some find no place. No change is lost by that.
#[test]
fn changes_that_come_while_a_write_is_slow_are_saved_after_it() {
    let (rt, slow) = (Runtime::stepped(1), Slow::default());
    let app = synced(&rt, &slow, 512);
    rt.run_until_settled(1_000);
    slow.put_shut.store(true, SeqCst);
    for k in 1..=121 {
        many(&rt, &app, Many::Put(vec![k], "row".into()));
    }
    // Each of these puts a wish into a queue of 64 places, which nobody empties while the write waits.
    for _ in 0..200 {
        rt.block_on(app.persist.retry.ask(PersistRetry)).unwrap().unwrap();
    }
    slow.put_shut.store(false, SeqCst);
    assert!(flush(&rt, &app).unwrap() >= 121);
    assert!((1..=121).all(|k| slow.is_durable(k)));
}

#[test]
fn a_crash_wherever_saving_waits_loses_no_change() {
    let start = |slow: &Slow| {
        let rt = Runtime::stepped(1);
        let app = synced(&rt, slow, 512);
        rt.run_until_settled(1_000);
        (rt, app)
    };
    let work = |rt: &Runtime, app: &SyncedFace| {
        many(rt, app, Many::Put(vec![1, 2, 3], "row".into()));
        many(rt, app, Many::Remove(vec![3]));
        let _ = rt.block_on(app.persist.flush.ask(PersistFlush));
        rt.advance_by(Duration::from_secs(1), 100_000);
    };
    let report = crash_sweep_await_points::<String, _, _>(
        "PersistHealth@1",
        || {
            let (rt, app) = start(&Slow::default());
            rt.clear_await_points();
            work(&rt, &app);
            Ok(rt.await_points())
        },
        |mode, at, hook, _| {
            let slow = Slow::default();
            let (rt, app) = start(&slow);
            rt.clear_await_points();
            rt.set_await_hook(move |p| hook(p));
            work(&rt, &app);
            rt.clear_await_hook();
            let (rt, app) = match mode {
                CrashRestartMode::ModRestart => (rt, app),
                CrashRestartMode::ColdRestart => {
                    drop((rt, app));
                    let (rt, app) = start(&slow);
                    many(&rt, &app, Many::Put(vec![1, 2], "row".into()));
                    many(&rt, &app, Many::Remove(vec![3]));
                    (rt, app)
                }
            };
            let saved = flush(&rt, &app);
            let stored = stored(&slow.held);
            if saved.is_err() || stored != ["row 1", "row 2"] || !slow.is_durable(1) || !slow.is_durable(2) {
                return Err(format!("{at}, {mode:?}: {saved:?}, {stored:?}"));
            }
            Ok(())
        },
    );
    let report = report.unwrap();
    assert!(
        !report.discovered_indices.is_empty() && report.all_crashed(),
        "{report:?}"
    );
}

/// More changes than the family remembers: all members are compared with all that is stored.
#[test]
fn after_too_many_changes_the_store_holds_just_the_members() {
    let (rt, slow) = (Runtime::stepped(1), Slow::default());
    let app = synced(&rt, &slow, 100);
    rt.run_until_settled(1_000);
    many(&rt, &app, Many::Put((0..10).collect(), "old".into()));
    flush(&rt, &app).unwrap();
    slow.put_shut.store(true, SeqCst);
    many(&rt, &app, Many::Put((100..4_600).collect(), "passing".into()));
    many(&rt, &app, Many::Remove((100..4_600).collect()));
    many(&rt, &app, Many::Remove((0..5).collect()));
    many(&rt, &app, Many::Put((20..25).collect(), "new".into()));
    slow.put_shut.store(false, SeqCst);
    flush(&rt, &app).unwrap();
    let want: Vec<String> = (5..10)
        .map(|k| format!("old {k}"))
        .chain((20..25).map(|k| format!("new {k}")))
        .collect();
    assert_eq!(stored(&slow.held), want);
}

/// A family that is larger than what it remembers comes back whole, and is not written again.
#[test]
fn a_large_family_comes_back_without_being_written_again() {
    let slow = Slow::default();
    for k in 0..5_000 {
        let row = encode_versioned(&Row(format!("row {k}")));
        assert!(slow.held.put(&family_key::<Row>("rows/", &k), row).is_stored());
    }
    let rt = Runtime::stepped(1);
    let (_, store) = rt.add(StorePlugin::with_backing(slow.clone()), "main").unwrap();
    let (_, app) = rt.add(Synced { store, page: 512 }, "synced").unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert_eq!(rt.block_on(app.rows.len()).unwrap(), 5_000);
    many(&rt, &app, Many::Put(vec![7], "changed".into()));
    many(&rt, &app, Many::Remove(vec![8]));
    flush(&rt, &app).unwrap();
    assert_eq!(store.stats.get().unwrap().unwrap().puts, 1);
    assert_eq!(*slow.deleted.lock().unwrap(), [family_key::<Row>("rows/", &8)]);
}

/// One member can't be read, so not all of them are known, and a stored one that seems to be gone may be this one.
#[test]
fn nothing_is_deleted_while_a_member_cannot_be_read() {
    /// The same kind as [`Shy`], as its owner writes it.
    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "test/Shy@1", key = u64, manual_codec)]
    struct Written(String);
    impl Codec for Written {
        fn encoded_len(&self) -> Option<usize> {
            self.0.encoded_len()
        }
        fn encode(&self, out: &mut Vec<u8>) {
            self.0.encode(out);
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            String::decode(r).map(Self)
        }
    }
    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "test/Shy@1", key = u64, manual_codec)]
    struct Shy(String);
    impl Codec for Shy {
        fn encoded_len(&self) -> Option<usize> {
            self.0.encoded_len()
        }
        fn encode(&self, out: &mut Vec<u8>) {
            self.0.encode(out);
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match String::decode(r)? {
                text if text == "unreadable" => Err(DecodeError("on purpose".into())),
                text => Ok(Self(text)),
            }
        }
    }
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/ShyEdit@1", key = (), reply = ())]
    enum ShyEdit {
        Restore(Vec<(u64, Shy)>),
        Break,
        Mend,
    }
    struct ShyApp(StoreApi);
    impl Plugin for ShyApp {
        type Face = (To<ShyEdit>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let written = s.family_slot::<Written>(());
            let read = s.family_in::<Shy>(());
            let edit = s.message::<ShyEdit>(());
            let on_edit = |m: In<ShyEdit>, rows: FamilySlot<Written>| -> Result<Reply<()>, CallError> {
                match m.into_inner() {
                    ShyEdit::Restore(stored) => {
                        for (k, row) in stored {
                            rows.put(k, Written(row.0))?;
                        }
                    }
                    ShyEdit::Break => {
                        rows.put(999, Written("unreadable".into()))?;
                        for k in 1_000..5_200 {
                            rows.put(k, Written("passing".into()))?;
                        }
                    }
                    ShyEdit::Mend => {
                        rows.put(999, Written("mended".into()))?;
                        for k in 1_000..5_200 {
                            rows.remove(k)?;
                        }
                    }
                }
                Ok(Reply(()))
            };
            s.actor(on_edit, (edit, written));
            let persist = PersistFamilyPlugin::new(read, "shy/", self.0, edit, |p| ShyEdit::Restore(p.members));
            Ok((edit, s.add(persist, "persist")?))
        }
    }
    let held = MemBacking::new();
    let put = |k: u64| {
        held.put(
            &family_key::<Shy>("shy/", &k),
            encode_versioned(&Shy(format!("row {k}"))),
        )
    };
    for k in 0..5 {
        assert!(put(k).is_stored());
    }
    let rt = Runtime::stepped(1);
    let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
    let (_, (edit, persist)) = rt.add(ShyApp(store.api), ()).unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert!(
        put(77).is_stored(),
        "it is in the store and no member, so it is to be deleted"
    );
    let keys = || held.list(&KeyQuery::all(), 9_999).unwrap();
    let key = |k| family_key::<Shy>("shy/", &k);
    rt.block_on(edit.ask(ShyEdit::Break)).unwrap().unwrap();
    rt.run_until_settled(1_000_000);
    let health = persist.health.get().unwrap().unwrap();
    assert!(health.dirty && health.retry_scheduled, "{health:?}");
    for k in [0, 1, 2, 3, 4, 77] {
        assert!(keys().contains(&key(k)), "{k} was deleted");
    }
    rt.block_on(edit.ask(ShyEdit::Mend)).unwrap().unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    let health = persist.health.get().unwrap().unwrap();
    assert!(!health.dirty, "{health:?}");
    assert_eq!(keys(), [0, 1, 2, 3, 4, 999].map(key));
}

/// On real threads: while members go and others come, so that their number stays the same, no member that stays is ever deleted, and
/// afterwards the store holds just the members.
#[test]
fn members_that_change_places_while_all_are_read_cost_no_other_member() {
    let rt = Runtime::builder().native_workers(4).build();
    let slow = Slow::default();
    let app = synced(&rt, &slow, 16);
    let until_saved = || {
        let limit = Instant::now() + Duration::from_secs(20);
        loop {
            let now = rt.block_on(app.rows.try_change_seq()).unwrap().unwrap();
            let health = app.persist.health.get().unwrap().unwrap();
            if !health.dirty && health.last_synced_seq >= now {
                return;
            }
            assert!(Instant::now() < limit, "not saved: {now}, {health:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    many(&rt, &app, Many::Put((0..50).collect(), "stays".into()));
    until_saved();
    many(&rt, &app, Many::Put((10_000..14_500).collect(), "passing".into()));
    many(&rt, &app, Many::Remove((10_000..14_500).collect()));
    many(&rt, &app, Many::Put((0..600).collect(), "stays".into()));
    let swaps = app.many;
    let churn = std::thread::spawn(move || {
        for n in 0..80 {
            let goes = if n == 0 { 599 } else { 1_000 + n - 1 };
            let _ = swaps.try_send(Many::Swap { goes, comes: 1_000 + n });
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    churn.join().unwrap();
    until_saved();
    // As fast as they are taken: several changes of one member come as one, which must not look like the end.
    for n in 0..80 {
        many(
            &rt,
            &app,
            Many::Swap {
                goes: 2_000 + n,
                comes: 2_001 + n,
            },
        );
    }
    until_saved();
    let deleted = slow.deleted.lock().unwrap().clone();
    let stays: Vec<String> = (0..599).map(|k| family_key::<Row>("rows/", &k)).collect();
    assert_eq!(deleted.iter().filter(|k| stays.contains(k)).count(), 0);
    let members = rt.block_on(app.rows.range_values_limited(.., 9_999)).unwrap();
    let members: Vec<_> = members
        .into_iter()
        .map(|(k, row)| (family_key::<Row>("rows/", &k), row))
        .collect();
    let stored = slow.held.scan(&KeyQuery::all(), u32::MAX).unwrap();
    let stored: Vec<_> = stored
        .iter()
        .map(|(k, v)| (k.clone(), decode_versioned::<Row>(k, v).unwrap()))
        .collect();
    assert_eq!(stored, members);
}

/// The owner removes a member as soon as it has it back, before the restore has looked at the family again. That is a removal like
/// any other.
#[test]
fn a_member_removed_right_after_it_came_back_is_deleted() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Eager@1", key = (), reply = ())]
    struct Restored(Vec<(u64, Row)>);
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Expire@1", key = (), reply = ())]
    struct Expire(u64);
    struct Eager(StoreApi);
    impl Plugin for Eager {
        type Face = PersistFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
            #[derive(Debug, Clone, Default, PartialEq, State)]
            #[state(name = "test/Nothing@1", key = ())]
            struct Nothing;
            let rows = s.family_slot::<Row>(());
            let (restored, expire) = (s.message::<Restored>(()), s.message::<Expire>(()));
            let on_restored = |m: In<Restored>,
                               _: &mut Nothing,
                               rows: FamilySlot<Row>,
                               expire: To<Expire>|
             -> Result<Reply<()>, CallError> {
                for (k, row) in m.into_inner().0 {
                    rows.put(k, row)?;
                }
                expire.try_send(Expire(1))?;
                Ok(Reply(()))
            };
            let on_expire =
                |m: In<Expire>, _: &mut Nothing, rows: FamilySlot<Row>| rows.remove(m.value().0).map(|_| ());
            let all = s.state::<Nothing>(());
            s.group(all)
                .on_with(restored, on_restored, (rows, expire))
                .on_with(expire, on_expire, rows);
            let persist =
                PersistFamilyPlugin::new(rows.read_only(), "rows/", self.0, restored, |p| Restored(p.members));
            s.add(persist, "persist")
        }
    }
    for members in [3, 500] {
        for seed in 0..20 {
            let held = MemBacking::new();
            for k in 0..members {
                assert!(
                    held.put(
                        &family_key::<Row>("rows/", &k),
                        encode_versioned(&Row(format!("row {k}")))
                    )
                    .is_stored()
                );
            }
            let rt = Runtime::stepped(seed);
            let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
            let (_, persist) = rt.add(Eager(store.api), ()).unwrap();
            rt.advance_by(Duration::from_secs(1), 1_000_000);
            rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap().unwrap();
            let keys = held.list(&KeyQuery::all(), 9_999).unwrap();
            assert_eq!(keys.len() as u64, members - 1, "seed {seed}");
            assert!(!keys.contains(&family_key::<Row>("rows/", &1)), "seed {seed}");
            assert_eq!(
                store.stats.get().unwrap().unwrap().puts,
                0,
                "the others are not written again"
            );
        }
    }
}

/// Before the first save there may be more changes than the family remembers, because it has many members or because one of them changes
/// often. Then nothing tells that a member was removed among them.
#[test]
fn a_member_removed_before_the_first_save_is_deleted_whatever_the_number_of_changes() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Taken@1", key = (), reply = ())]
    struct Taken(Vec<(u64, Row)>);
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Work@1", key = (), reply = ())]
    struct Work;
    #[derive(Debug, Clone, Default, PartialEq, State)]
    #[state(name = "test/Turns@1", key = ())]
    struct Turns;
    #[derive(Clone, Copy)]
    struct Busy {
        store: StoreApi,
        changes: u64,
        /// It removes the member together with taking all, and not in a turn of its own.
        at_once: bool,
    }
    impl Plugin for Busy {
        type Face = PersistFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
            let rows = s.family_slot::<Row>(());
            let (taken, work) = (s.message::<Taken>(()), s.message::<Work>(()));
            let on_taken = move |m: In<Taken>,
                                 _: &mut Turns,
                                 rows: FamilySlot<Row>,
                                 work: To<Work>|
                  -> Result<Reply<()>, CallError> {
                for (k, row) in m.into_inner().0 {
                    rows.put(k, row)?;
                }
                if self.at_once {
                    rows.remove(1)?;
                }
                work.try_send(Work)?;
                Ok(Reply(()))
            };
            let on_work = move |_: In<Work>, _: &mut Turns, rows: FamilySlot<Row>| -> Result<(), CallError> {
                rows.remove(1)?;
                for n in 1..=self.changes {
                    rows.put(0, Row(format!("change {n}")))?;
                }
                Ok(())
            };
            let turns = s.state::<Turns>(());
            s.group(turns)
                .on_with(taken, on_taken, (rows, work))
                .on_with(work, on_work, rows);
            let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.store, taken, |p| Taken(p.members));
            s.add(persist, "persist")
        }
    }
    let key = |k| family_key::<Row>("rows/", &k);
    for (members, changes) in [
        (2, 4_000),
        (2, 4_094),
        (2, 4_095),
        (2, 5_000),
        (4_105, 0),
        (4_105, 5_000),
    ] {
        for (at_once, seed) in [(true, 1), (false, 1), (false, 2), (false, 3)] {
            let what = format!("{members} members, {changes} changes, at once {at_once}, seed {seed}");
            let slow = Slow::default();
            for k in 0..members {
                let row = encode_versioned(&Row(format!("row {k}")));
                assert!(slow.held.put(&key(k), row).is_stored());
            }
            // And if the store does not delete it at the first attempt, it does later.
            slow.delete_fails.store(true, SeqCst);
            let rt = Runtime::stepped(seed);
            let (_, store) = rt.add(StorePlugin::with_backing(slow.clone()), "main").unwrap();
            let busy = Busy {
                store: store.api,
                changes,
                at_once,
            };
            let (_, persist) = rt.add(busy, ()).unwrap();
            rt.advance_by(Duration::from_secs(1), 2_000_000);
            assert!(persist.ready.get().unwrap().unwrap().is_restored(), "{what}");
            assert!(persist.health.get().unwrap().unwrap().dirty, "{what}: not deleted yet");
            slow.delete_fails.store(false, SeqCst);
            rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap().unwrap();
            let keys = slow.held.list(&KeyQuery::all(), 9_999).unwrap();
            assert_eq!(keys.len() as u64, members - 1, "{what}");
            assert!(!keys.contains(&key(1)), "{what}");
            assert!(slow.deleted.lock().unwrap().iter().all(|k| *k == key(1)), "{what}");
            let writes = u64::from(changes > 0);
            assert!(
                store.stats.get().unwrap().unwrap().puts <= writes,
                "{what}: only what changed"
            );
        }
    }
}

/// Whenever a change comes during the start, it is stored when a flush says so. The owner takes only half of what it is given, so that the
/// first comparison is long, and a restore that is asked for twice has the time to come between.
#[test]
fn a_change_at_any_moment_of_the_start_is_saved() {
    struct Half(StoreApi);
    impl Plugin for Half {
        type Face = SyncedFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<SyncedFace, SetupError> {
            let rows = s.family_slot::<Row>(());
            let many = s.message::<Many>(());
            let on_many = |m: In<Many>, rows: FamilySlot<Row>| -> Result<Reply<()>, CallError> {
                match m.into_inner() {
                    Many::Restore(stored) => {
                        for (k, row) in stored.into_iter().filter(|(k, _)| k % 2 == 0) {
                            rows.put(k, row)?;
                        }
                    }
                    Many::Put(keys, text) => {
                        for k in keys {
                            rows.put(k, Row(format!("{text} {k}")))?;
                        }
                    }
                    Many::Remove(_) | Many::Swap { .. } | Many::Grow { .. } => {}
                }
                Ok(Reply(()))
            };
            s.actor(on_many, (many, rows));
            let persist =
                PersistFamilyPlugin::new(rows.read_only(), "rows/", self.0, many, |p| Many::Restore(p.members));
            let persist = s.add(persist, "persist")?;
            Ok(SyncedFace {
                rows: rows.read_only(),
                many,
                persist,
            })
        }
    }
    let mut lost = Vec::new();
    for seed in 0..20 {
        // The second change, if there is one, puts back what is stored.
        for back_after in [None, Some(1), Some(10), Some(40)] {
            for moment in 0.. {
                let held = MemBacking::new();
                for k in 0..16 {
                    let row = encode_versioned(&Row(format!("row {k}")));
                    assert!(held.put(&family_key::<Row>("rows/", &k), row).is_stored());
                }
                let rt = Runtime::stepped(seed);
                let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
                let (_, app) = rt.add(Half(store.api), ()).unwrap();
                let settled = rt.run_until_settled(moment).steps() < moment;
                app.many.try_send(Many::Put(vec![0, 99], "changed".into())).unwrap();
                if let Some(steps) = back_after {
                    rt.run_until_settled(steps);
                    app.many.try_send(Many::Put(vec![0], "row".into())).unwrap();
                }
                rt.advance_by(Duration::from_secs(1), 100_000);
                flush(&rt, &app).unwrap();
                let members = rt.block_on(app.rows.range_values_limited(.., 99)).unwrap();
                let members: Vec<String> = members.into_iter().map(|(_, row)| row.0).collect();
                assert!(members.contains(&"changed 99".to_owned()));
                if stored(&held) != members {
                    lost.push((seed, back_after, moment));
                }
                if settled {
                    assert!(moment > 20, "{moment}");
                    break;
                }
            }
        }
    }
    assert!(
        lost.is_empty(),
        "{} of them, (seed, back after, moment): {:?}",
        lost.len(),
        &lost[..lost.len().min(5)]
    );
}

/// A family that grew larger than one message comes back in several, and nothing of it is written again. The owner takes no member twice.
#[test]
fn a_family_larger_than_a_message_comes_back_in_several() {
    const EACH: usize = 1 << 20;
    let slow = Slow::default();
    let rt = Runtime::stepped(1);
    let app = synced(&rt, &slow, 512);
    rt.run_until_settled(1_000);
    for k in 0..20 {
        many(&rt, &app, Many::Put(vec![k], "x".repeat(EACH)));
    }
    flush(&rt, &app).unwrap();
    drop(rt);
    let rt = Runtime::stepped(1);
    let (_, store) = rt.add(StorePlugin::with_backing(slow.clone()), "main").unwrap();
    let (_, app) = rt.add(Synced { store, page: 3 }, "synced").unwrap();
    rt.advance_by(Duration::from_secs(1), 1_000_000);
    assert!(app.persist.ready.get().unwrap().unwrap().is_restored());
    assert_eq!(rt.block_on(app.rows.len()).unwrap(), 20);
    assert_eq!(
        rt.block_on(app.rows.try_change_seq()).unwrap().unwrap(),
        20,
        "each came once"
    );
    many(&rt, &app, Many::Remove(vec![7]));
    flush(&rt, &app).unwrap();
    assert_eq!(store.stats.get().unwrap().unwrap().puts, 0);
    assert_eq!(stored(&slow.held).len(), 19);
}

/// A member may be too large for the owner's queue by itself. The restore fails and says what helps, and nothing is written.
#[test]
fn a_member_larger_than_the_owners_queue_fails_the_restore_and_says_why() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Narrow@1", key = (), reply = (), queue = Queue { places: 4, bytes: 4 * 2_000 })]
    struct Narrow(Vec<(u64, Row)>);
    struct App(StoreApi);
    impl Plugin for App {
        type Face = PersistFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
            let rows = s.family_slot::<Row>(());
            let narrow = s.message::<Narrow>(());
            let on_narrow = |m: In<Narrow>, rows: FamilySlot<Row>| -> Result<Reply<()>, CallError> {
                for (k, row) in m.into_inner().0 {
                    rows.put(k, row)?;
                }
                Ok(Reply(()))
            };
            s.actor(on_narrow, (narrow, rows));
            let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.0, narrow, |p| Narrow(p.members));
            s.add(persist, "persist")
        }
    }
    for (size, comes_back) in [(1_500, true), (2_000, false)] {
        let held = MemBacking::new();
        for k in 0..5 {
            let row = encode_versioned(&Row("x".repeat(if k == 3 { size } else { 900 })));
            assert!(held.put(&family_key::<Row>("rows/", &k), row).is_stored());
        }
        let before = held.scan(&KeyQuery::all(), 99).unwrap();
        let rt = Runtime::stepped(1);
        let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
        let (_, persist) = rt.add(App(store.api), ()).unwrap();
        rt.advance_by(Duration::from_secs(1), 1_000_000);
        let ready = persist.ready.get().unwrap().unwrap();
        assert_eq!(ready.is_restored(), comes_back, "{ready:?}");
        if let Some(e) = ready.error() {
            assert!(e.to_string().contains("larger `Queue`"), "{e}");
        }
        assert_eq!(held.scan(&KeyQuery::all(), 99).unwrap(), before);
    }
}

/// A member that no store takes holds up what comes after it, and that is told. Once it is smaller, all is saved.
#[test]
fn a_member_too_large_for_the_store_is_told_and_all_is_saved_when_it_is_smaller() {
    for size in [MAX_VALUE_BYTES, 3 * MAX_VALUE_BYTES] {
        let (rt, slow) = (Runtime::stepped(1), Slow::default());
        let app = synced(&rt, &slow, 512);
        rt.run_until_settled(1_000);
        many(&rt, &app, Many::Put(vec![1], "small".into()));
        many(&rt, &app, Many::Grow { key: 2, bytes: size });
        many(&rt, &app, Many::Put(vec![3], "small".into()));
        let why = flush(&rt, &app).unwrap_err();
        assert!(why.contains("more than a store takes"), "{why}");
        let health = app.persist.health.get().unwrap().unwrap();
        assert!(health.dirty && health.last_error.is_some_and(|e| e.contains("more than a store takes")));
        many(&rt, &app, Many::Put(vec![2], "small".into()));
        flush(&rt, &app).unwrap();
        assert_eq!(stored(&slow.held), ["small 1", "small 2", "small 3"]);
    }
}

#[derive(Debug, Clone, Message)]
#[message(name = "test/RestoreSome@1", key = (), reply = Result<(), String>, queue = Queue { places: 4, bytes: 4 * 2_000 })]
struct Restore(Vec<(u64, Row)>);

/// Of these a message to the owner has room for one.
fn six_portions() -> MemBacking {
    let held = MemBacking::new();
    for k in 0..6 {
        let row = encode_versioned(&Row(format!("v{k}:{}", "x".repeat(900))));
        assert!(held.put(&family_key::<Row>("rows/", &k), row).is_stored());
    }
    held
}

fn stored_keys(held: &MemBacking) -> BTreeSet<u64> {
    held.scan(&KeyQuery::prefix("rows/"), 999)
        .unwrap()
        .into_iter()
        .map(|(k, v)| {
            let _ = decode_versioned::<Row>(&k, &v).unwrap();
            member_key::<Row>("rows/", &k).unwrap()
        })
        .collect()
}

/// Neither a refusal in the middle nor a crash between two portions deletes anything, and a restore that is tried again gives all.
#[test]
fn a_restore_that_ends_between_two_portions_deletes_nothing() {
    #[derive(Clone, Default)]
    struct Behavior {
        refuse_on_call: Option<usize>,
        calls: Arc<AtomicUsize>,
    }
    struct App {
        store: StoreApi,
        behavior: Behavior,
    }
    impl Plugin for App {
        type Face = (FamilyRead<Row>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rows = s.family_slot::<Row>(());
            let cmd = s.message::<Restore>(());
            let beh = self.behavior;
            s.actor(
                move |m: In<Restore>, rows: FamilySlot<Row>| -> Result<Reply<Result<(), String>>, CallError> {
                    let n = beh.calls.fetch_add(1, SeqCst) + 1;
                    if beh.refuse_on_call == Some(n) {
                        return Ok(Reply(Err("not this one".into())));
                    }
                    for (k, r) in m.into_inner().0 {
                        rows.put(k, r)?;
                    }
                    Ok(Reply(Ok(())))
                },
                (cmd, rows),
            );
            let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.store, cmd, |p| Restore(p.members));
            let face = s.add(persist, "persist")?;
            Ok((rows.read_only(), face))
        }
    }

    // The third portion is refused.
    {
        let held = six_portions();
        let rt = Runtime::stepped(301);
        let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
        let beh = Behavior {
            refuse_on_call: Some(3),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let (_, (rows, persist)) = rt
            .add(
                App {
                    store: store.api,
                    behavior: beh.clone(),
                },
                (),
            )
            .unwrap();
        rt.advance_by(Duration::from_secs(2), 2_000_000);
        assert_eq!(beh.calls.load(SeqCst), 3, "stopped on portion 3");
        assert!(persist.ready.get().unwrap().unwrap().error().is_some());
        assert_eq!(rt.block_on(rows.len()).unwrap(), 2, "owner took portions 1-2");
        assert_eq!(
            stored_keys(&held),
            (0..6).collect(),
            "refusal on portion 3 deletes nothing"
        );
    }

    // Whoever restores crashes after the second one.
    {
        let held = six_portions();
        let rt = Runtime::stepped(302);
        let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
        let beh = Behavior::default();
        let (_, (rows, persist)) = rt
            .add(
                App {
                    store: store.api,
                    behavior: beh.clone(),
                },
                (),
            )
            .unwrap();

        let crashed = Arc::new(AtomicBool::new(false));
        let c = crashed.clone();
        let calls_c = beh.calls.clone();
        rt.set_await_hook(move |ap| {
            if ap.target.contains("PersistReady@1") && calls_c.load(SeqCst) == 2 && !c.swap(true, SeqCst) {
                CrashAction::Crash("crash between portions 2 and 3".into())
            } else {
                CrashAction::Continue
            }
        });

        for _ in 0..10_000 {
            if crashed.load(SeqCst) {
                break;
            }
            rt.run_ready(1);
        }
        assert!(crashed.load(SeqCst), "crash fired between portions 2 and 3");
        assert_eq!(persist.ready.get().unwrap().unwrap(), PersistReady::Pending);
        assert_eq!(rt.family_len(rows), 2, "portions 1-2 already in family");
        assert_eq!(
            stored_keys(&held),
            (0..6).collect(),
            "crash between portions deletes nothing"
        );

        rt.run_until_settled(2_000_000);
        assert!(persist.ready.get().unwrap().unwrap().is_restored());
        assert_eq!(beh.calls.load(SeqCst), 2 + 6, "all six portions are sent again");
        rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap().unwrap();
        assert_eq!(rt.block_on(rows.len()).unwrap(), 6);
        assert_eq!(stored_keys(&held), (0..6).collect());
    }
}

/// The owner is replaced at each step of the restore. The next one gets all portions, beginning with the first, and none that was meant for
/// the one before it.
#[test]
fn an_owner_that_comes_between_two_portions_gets_all_from_the_first() {
    struct ExternalOwner {
        received: Arc<Mutex<Vec<Vec<u64>>>>,
    }
    impl Plugin for ExternalOwner {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let rows = s.family_slot::<Row>(());
            let cmd = s.message::<Restore>(());
            let received = self.received;
            s.actor(
                move |m: In<Restore>, rows: FamilySlot<Row>| -> Result<Reply<Result<(), String>>, CallError> {
                    let batch = m.into_inner().0;
                    received.lock().unwrap().push(batch.iter().map(|(k, _)| *k).collect());
                    for (k, r) in batch {
                        rows.put(k, r)?;
                    }
                    Ok(Reply(Ok(())))
                },
                (cmd, rows),
            );
            Ok(())
        }
    }

    struct ExternalSaver(StoreApi);
    impl Plugin for ExternalSaver {
        type Face = (FamilyRead<Row>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rows = s.import_family::<Row>();
            let cmd = s.import_message::<Restore>(());
            let persist = PersistFamilyPlugin::new(rows, "rows/", self.0, cmd, |p| Restore(p.members))
                .with_retry_after(Duration::from_millis(20));
            let face = s.add(persist, "persist")?;
            Ok((rows, face))
        }
    }

    let mut ended = false;
    for moment in 0..500 {
        let held = six_portions();
        let rt = Runtime::stepped(moment % 7);
        let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();

        let (h1, ()) = rt
            .add(
                ExternalOwner {
                    received: Arc::default(),
                },
                "owner",
            )
            .unwrap();
        let (_, (rows, persist)) = rt.add(ExternalSaver(store.api), "saver").unwrap();

        let settled = rt.run_until_settled(moment).steps() < moment;
        rt.remove(h1);
        let rec2 = Arc::new(Mutex::new(Vec::new()));
        let (_h2, ()) = rt.add(ExternalOwner { received: rec2.clone() }, "owner").unwrap();

        rt.advance_by(Duration::from_secs(3), 5_000_000);
        assert!(persist.ready.get().unwrap().unwrap().is_restored(), "moment={moment}");
        rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap().unwrap();
        assert_eq!(rt.block_on(rows.len()).unwrap(), 6, "moment={moment}");
        assert_eq!(stored_keys(&held), (0..6).collect(), "moment={moment}");
        let got: Vec<Vec<u64>> = (0..6).map(|k| vec![k]).collect();
        assert_eq!(*rec2.lock().unwrap(), got, "moment={moment}");
        ended = settled;
        if ended {
            break;
        }
    }
    assert!(ended, "every step was reached");
}

/// Between two portions the owner removes what it was given, adds a member, and writes one that is still to come. The first two are changes
/// like any other; what is still to come replaces what was written before it.
#[test]
fn what_the_owner_changes_between_two_portions_is_saved() {
    struct ChangingOwner(StoreApi);
    impl Plugin for ChangingOwner {
        type Face = (FamilyRead<Row>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rows = s.family_slot::<Row>(());
            let cmd = s.message::<Restore>(());
            let calls = Arc::new(AtomicUsize::new(0));
            s.actor(
                move |m: In<Restore>, rows: FamilySlot<Row>| -> Result<Reply<Result<(), String>>, CallError> {
                    for (k, r) in m.into_inner().0 {
                        rows.put(k, r)?;
                    }
                    if calls.fetch_add(1, SeqCst) == 1 {
                        rows.remove(0)?;
                        rows.put(99, Row("new".into()))?;
                        rows.put(4, Row("early".into()))?;
                    }
                    Ok(Reply(Ok(())))
                },
                (cmd, rows),
            );
            let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.0, cmd, |p| Restore(p.members));
            let face = s.add(persist, "persist")?;
            Ok((rows.read_only(), face))
        }
    }

    let held = six_portions();
    let rt = Runtime::stepped(304);
    let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
    let (_, (rows, persist)) = rt.add(ChangingOwner(store.api), ()).unwrap();
    rt.advance_by(Duration::from_secs(2), 2_000_000);
    assert!(persist.ready.get().unwrap().unwrap().is_restored());
    rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap().unwrap();

    assert_eq!(stored_keys(&held), [1, 2, 3, 4, 5, 99].into_iter().collect());
    let v4 = rt.block_on(rows.get(4)).unwrap().unwrap();
    assert!(v4.0.starts_with("v4:"), "{}", v4.0);
}

/// What an owner does with a portion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Takes {
    /// It adds it to what it has.
    Adds,
    /// It clears the family before each one.
    Replaces,
    /// It clears the family before the first one.
    ClearsAtTheFirst,
    /// It takes only what comes with the last one, as if all else had expired.
    OnlyTheLast,
}

/// An owner that puts each portion in place of the others would have all but the last deleted. It is told so, and nothing is deleted. One
/// that clears what it had before the first portion, or lets most of what is stored expire, does nothing wrong.
#[test]
fn an_owner_that_replaces_each_portion_by_the_next_is_refused_and_nothing_is_deleted() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/Give@1", key = (), reply = (), queue = Queue { places: 4, bytes: 4 * 2_000 })]
    struct Give(Portion<u64, Row>);
    struct App(StoreApi, Takes);
    impl Plugin for App {
        type Face = (FamilyRead<Row>, PersistFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let takes = self.1;
            let rows = s.family_slot::<Row>(());
            // Of its own, before anything is restored.
            rows.put(50, Row("own".into()))
                .map_err(|e| SetupError::new("row", e.to_string(), ""))?;
            let give = s.message::<Give>(());
            let on_give = move |m: In<Give>, rows: FamilySlot<Row>| async move {
                let Portion { members, first, last } = m.into_inner().0;
                if takes == Takes::Replaces || (takes == Takes::ClearsAtTheFirst && first) {
                    for k in rows.try_keys_limited(.., 1_000).await? {
                        rows.remove(k)?;
                    }
                }
                if takes != Takes::OnlyTheLast || last {
                    for (k, row) in members {
                        rows.put(k, row)?;
                    }
                }
                Ok::<_, CallError>(Reply(()))
            };
            s.actor(on_give, (give, rows));
            let persist = PersistFamilyPlugin::new(rows.read_only(), "rows/", self.0, give, Give);
            Ok((rows.read_only(), s.add(persist, "persist")?))
        }
    }
    for (takes, left) in [
        (Takes::Adds, Some(vec![0, 1, 2, 3, 4, 5, 50])),
        (Takes::ClearsAtTheFirst, Some(vec![0, 1, 2, 3, 4, 5])),
        (Takes::OnlyTheLast, Some(vec![5, 50])),
        (Takes::Replaces, None),
    ] {
        let held = six_portions();
        let rt = Runtime::stepped(305);
        let (_, store) = rt.add(StorePlugin::with_sync_backing(held.clone()), "main").unwrap();
        let (_, (rows, persist)) = rt.add(App(store.api, takes), ()).unwrap();
        rt.advance_by(Duration::from_secs(2), 2_000_000);
        let ready = persist.ready.get().unwrap().unwrap();
        let flushed = rt.block_on(persist.flush.ask(PersistFlush)).unwrap().unwrap();
        match left {
            Some(left) => {
                assert!(
                    ready.is_restored() && flushed.is_ok(),
                    "{takes:?}: {ready:?}, {flushed:?}"
                );
                assert_eq!(rt.block_on(rows.len()).unwrap(), left.len(), "{takes:?}");
                assert_eq!(stored_keys(&held), left.into_iter().collect(), "{takes:?}");
            }
            None => {
                let why = ready.error().map(ToString::to_string).unwrap_or_default();
                assert!(
                    why.contains("Portion::first") && flushed.is_err(),
                    "{ready:?}, {flushed:?}"
                );
                assert_eq!(stored_keys(&held), (0..6).collect());
            }
        }
    }
}

/// The envelope is stored too, so a member is as large as a value less what the documentation says.
#[test]
fn the_largest_member_is_a_value_less_its_envelope() {
    // Four more are the length of the text.
    let largest = MAX_VALUE_BYTES - 22 - "test/Row".len() - 4;
    for (size, taken) in [(largest, true), (largest + 1, false)] {
        let (rt, slow) = (Runtime::stepped(1), Slow::default());
        let app = synced(&rt, &slow, 512);
        rt.run_until_settled(1_000);
        many(&rt, &app, Many::Grow { key: 2, bytes: size });
        assert_eq!(flush(&rt, &app).is_ok(), taken, "{size}");
    }
}
