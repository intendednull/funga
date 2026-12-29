//! What is saved belongs to another plugin than the one that saves it. When that owner goes, and one of the same name comes, the new
//! one gets what is stored, and neither its first value nor the end of the old one is taken for a change.

use funga_stroma::{
    CallError, FamilyRead, FamilySlot, In, Key, Message, Plugin, PluginHandle, Read, Reply, Runtime, Setup, SetupError,
    State, Status, To,
};
use funga_trametes::{
    KeyQuery, MemBacking, PersistFace, PersistFamilyPlugin, PersistFlush, PersistPlugin, PersistReady, PutOutcome,
    Rows, StoreApi, StoreBacking, StoreFuture, StorePlugin, SyncStoreBacking, decode_versioned, family_key,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Doc@1", key = ())]
struct Doc(u64);

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Row@1", key = u64)]
struct Row(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/Edit@1", key = (), reply = Result<(), CallError>)]
enum Edit {
    Doc(Doc),
    Rows(Vec<(u64, Row)>),
    Remove(u64),
}

/// Owns the state and the family, with a first value of its own.
#[derive(Default)]
struct Owner {
    first: u64,
    /// A row that it has from the start.
    has: Option<(u64, &'static str)>,
    /// It takes nothing.
    refuses: bool,
    /// How long its setup takes between what it owns and the message that takes what is stored.
    pauses: Duration,
    /// It has no message that takes what is stored.
    deaf: bool,
}
impl Plugin for Owner {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let doc = s.state_with((), Doc(self.first));
        let rows = s.family_slot::<Row>(());
        if let Some((k, text)) = self.has {
            rows.put(k, Row(text.into()))
                .map_err(|e| SetupError::new("row", e.to_string(), ""))?;
        }
        std::thread::sleep(self.pauses);
        if self.deaf {
            return Ok(());
        }
        let edit = s.message::<Edit>(());
        let refuses = self.refuses;
        let on_edit = move |m: In<Edit>,
                            doc: &mut Doc,
                            rows: FamilySlot<Row>|
              -> Result<Reply<Result<(), CallError>>, CallError> {
            if refuses {
                return Ok(Reply(Err(CallError::Failed("on purpose".into()))));
            }
            match m.into_inner() {
                Edit::Doc(new) => *doc = new,
                Edit::Rows(new) => {
                    for (k, row) in new {
                        rows.put(k, row)?;
                    }
                }
                Edit::Remove(k) => {
                    rows.remove(k)?;
                }
            }
            Ok(Reply(Ok(())))
        };
        s.group(doc).on_with(edit, on_edit, rows);
        Ok(())
    }
}

/// Saves what the owner has, whoever that is.
struct Saver {
    store: StoreApi,
    retry_after: Duration,
}
#[derive(Clone, Copy)]
struct SaverFace {
    doc: Read<Doc>,
    rows: FamilyRead<Row>,
    edit: To<Edit>,
    saved_doc: PersistFace,
    saved_rows: PersistFace,
}
impl Plugin for Saver {
    type Face = SaverFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<SaverFace, SetupError> {
        let (doc, rows, edit) = (
            s.import_state::<Doc>(()),
            s.import_family::<Row>(),
            s.import_message::<Edit>(()),
        );
        let saved_doc = PersistPlugin::new(doc, "doc", self.store.get, self.store.put, edit, Edit::Doc);
        let saved_doc = saved_doc.with_retry_after(self.retry_after);
        let saved_rows = PersistFamilyPlugin::new(rows, "rows/", self.store, edit, |p| Edit::Rows(p.members));
        let saved_rows = saved_rows.with_retry_after(self.retry_after);
        Ok(SaverFace {
            doc,
            rows,
            edit,
            saved_doc: s.add(saved_doc, "saved-doc")?,
            saved_rows: s.add(saved_rows, "saved-rows")?,
        })
    }
}

/// In memory, and every request waits as long as it is shut.
#[derive(Clone, Default)]
struct Gated {
    held: MemBacking,
    shut: Arc<AtomicBool>,
}

impl Gated {
    async fn open(&self) {
        while self.shut.load(SeqCst) {
            let _ = funga_stroma::sleep(Duration::from_millis(5)).await;
        }
    }
}

impl StoreBacking for Gated {
    fn put(&self, key: String, val: Vec<u8>) -> StoreFuture<'_, PutOutcome> {
        Box::pin(async move {
            self.open().await;
            self.held.put(&key, val)
        })
    }
    fn get(&self, key: String) -> StoreFuture<'_, Result<Option<Vec<u8>>, String>> {
        Box::pin(async move {
            self.open().await;
            self.held.get(&key)
        })
    }
    fn delete(&self, key: String) -> StoreFuture<'_, Result<bool, String>> {
        Box::pin(async move { self.held.delete(&key) })
    }
    fn list(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async move { self.held.list(&query, limit) })
    }
    fn scan(&self, query: KeyQuery, limit: u32) -> StoreFuture<'_, Result<Rows, String>> {
        Box::pin(async move {
            self.open().await;
            self.held.scan(&query, limit)
        })
    }
}

struct Rig {
    rt: Runtime,
    held: MemBacking,
    shut: Arc<AtomicBool>,
    saver: PluginHandle,
    face: SaverFace,
    owner: Option<PluginHandle>,
}

impl Rig {
    fn new(rt: Runtime) -> Self {
        Self::with_retry_after(rt, Duration::from_millis(250))
    }
    fn with_retry_after(rt: Runtime, retry_after: Duration) -> Self {
        let backing = Gated::default();
        let (held, shut) = (backing.held.clone(), backing.shut.clone());
        let (_, store) = rt.add(StorePlugin::with_backing(backing), "main").unwrap();
        let (owner, ()) = rt
            .add(
                Owner {
                    first: 0,
                    ..Owner::default()
                },
                "owner",
            )
            .unwrap();
        let saver = Saver {
            store: store.api,
            retry_after,
        };
        let (saver, face) = rt.add(saver, "saver").unwrap();
        let rig = Rig {
            rt,
            held,
            shut,
            saver,
            face,
            owner: Some(owner),
        };
        rig.until("restored", || rig.restored());
        rig
    }
    /// How far both are, the state and the family.
    fn ready(&self) -> [PersistReady; 2] {
        [self.face.saved_doc, self.face.saved_rows].map(|saved| saved.ready.get().unwrap().unwrap())
    }
    fn restored(&self) -> bool {
        self.ready().iter().all(PersistReady::is_restored)
    }
    fn pass(&self) {
        if self.rt.is_stepped() {
            self.rt.advance_by(Duration::from_secs(2), 100_000);
        } else {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    fn until(&self, what: &str, holds: impl Fn() -> bool) {
        let limit = Instant::now() + Duration::from_secs(10);
        loop {
            self.pass();
            if holds() {
                return;
            }
            assert!(
                Instant::now() < limit,
                "not {what}: {:?}, {:?}",
                self.look(),
                self.stored()
            );
        }
    }
    fn edit(&self, edit: Edit) {
        self.rt.block_on(self.face.edit.ask(edit)).unwrap().unwrap().unwrap();
    }
    fn flush(&self) {
        for saved in [self.face.saved_doc, self.face.saved_rows] {
            self.rt
                .block_on(saved.flush.ask(PersistFlush))
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }
    /// What the owner has now.
    fn look(&self) -> (Option<u64>, Vec<(u64, String)>) {
        let rows = self.rt.block_on(self.face.rows.range_values_limited(.., 99)).unwrap();
        let doc = self.face.doc.get().ok().flatten().map(|d| d.0);
        (doc, rows.into_iter().map(|(k, row)| (k, row.0)).collect())
    }
    fn stored(&self) -> (Option<u64>, Vec<(u64, String)>) {
        let doc = self
            .held
            .get("doc")
            .unwrap()
            .map(|v| decode_versioned::<Doc>("doc", &v).unwrap().0);
        let rows = (0..99).filter_map(|k| {
            let row = self.held.get(&family_key::<Row>("rows/", &k)).unwrap()?;
            Some((k, decode_versioned::<Row>("row", &row).unwrap().0))
        });
        (doc, rows.collect())
    }
    fn until_it_is_noticed_that_nobody_is_there(&self) {
        self.until("pending", || {
            self.ready() == [PersistReady::Pending, PersistReady::Pending]
        });
        for saved in [self.face.saved_doc, self.face.saved_rows] {
            assert!(
                self.rt
                    .block_on(saved.flush.ask(PersistFlush))
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
        }
    }
    fn owner_goes(&mut self) {
        self.rt.remove(self.owner.take().unwrap());
    }
    fn owner_comes(&mut self, owner: Owner) {
        self.owner = Some(self.rt.add(owner, "owner").unwrap().0);
    }
}

fn rows(rows: &[(u64, &str)]) -> Vec<(u64, String)> {
    rows.iter().map(|(k, text)| (*k, (*text).to_owned())).collect()
}

fn on_both(test: impl Fn(Rig)) {
    test(Rig::new(Runtime::stepped(3)));
    for _ in 0..5 {
        test(Rig::new(Runtime::builder().native_workers(4).build()));
    }
}

/// Two rows and a value, saved.
fn filled(rig: &Rig) -> (Option<u64>, Vec<(u64, String)>) {
    rig.edit(Edit::Doc(Doc(77)));
    rig.edit(Edit::Rows(vec![(1, Row("one".into())), (2, Row("two".into()))]));
    rig.flush();
    let all = (Some(77), rows(&[(1, "one"), (2, "two")]));
    assert_eq!(rig.stored(), all);
    all
}

#[test]
fn what_is_stored_stays_while_there_is_no_owner() {
    on_both(|mut rig| {
        let all = filled(&rig);
        rig.owner_goes();
        for _ in 0..20 {
            rig.pass();
            assert_eq!(rig.stored(), all);
        }
    });
}

#[test]
fn an_owner_that_comes_back_gets_what_is_stored() {
    // At once, or after a while.
    for pause in [false, true] {
        on_both(|mut rig| {
            let all = filled(&rig);
            for first in 1..4 {
                rig.owner_goes();
                if pause {
                    rig.pass();
                }
                rig.owner_comes(Owner {
                    first,
                    ..Owner::default()
                });
                rig.until("back", || rig.look() == all);
                assert_eq!(rig.stored(), all, "with its first value {first}");
                rig.until("restored", || rig.restored());
            }
            rig.edit(Edit::Doc(Doc(78)));
            rig.edit(Edit::Remove(1));
            rig.edit(Edit::Rows(vec![(3, Row("three".into()))]));
            rig.flush();
            assert_eq!(
                rig.stored(),
                (Some(78), rows(&[(2, "two"), (3, "three")])),
                "changes are saved again"
            );
        });
    }
}

#[test]
fn what_a_new_owner_has_from_the_start_is_kept_beside_what_is_stored() {
    on_both(|mut rig| {
        filled(&rig);
        rig.owner_goes();
        rig.owner_comes(Owner {
            first: 5,
            has: Some((9, "nine")),
            ..Owner::default()
        });
        let all = (Some(77), rows(&[(1, "one"), (2, "two"), (9, "nine")]));
        rig.until("back", || rig.look() == all && rig.stored() == all);
    });
}

/// The owner goes while a change of it is being written. What the saver finds then, a family without members, is not what it left.
#[test]
fn an_owner_that_goes_while_the_store_is_slow_takes_nothing_with_it() {
    on_both(|mut rig| {
        filled(&rig);
        rig.shut.store(true, SeqCst);
        rig.edit(Edit::Rows(vec![(3, Row("three".into()))]));
        // Until the write waits.
        for _ in 0..4 {
            rig.pass();
        }
        rig.owner_goes();
        rig.shut.store(false, SeqCst);
        for _ in 0..20 {
            rig.pass();
            let (doc, stored) = rig.stored();
            assert_eq!((doc, &stored[..2]), (Some(77), &rows(&[(1, "one"), (2, "two")])[..]));
        }
        rig.owner_comes(Owner {
            first: 1,
            ..Owner::default()
        });
        rig.until("back", || rig.look() == rig.stored() && rig.look().0 == Some(77));
        assert!(rig.look().1.len() >= 2);
    });
}

/// The owner goes while it is being given what is stored. That is no failure of the store or of whoever saves: the next one gets it.
#[test]
fn an_owner_that_goes_during_the_restore_is_no_failure() {
    on_both(|mut rig| {
        let all = filled(&rig);
        rig.owner_goes();
        rig.shut.store(true, SeqCst);
        rig.owner_comes(Owner {
            first: 1,
            ..Owner::default()
        });
        for _ in 0..4 {
            rig.pass();
        }
        rig.owner_goes();
        rig.shut.store(false, SeqCst);
        for _ in 0..10 {
            rig.pass();
        }
        assert!(
            !matches!(rig.saver.status(), Status::Failed(_)),
            "{:?}",
            rig.saver.status()
        );
        assert_eq!(rig.stored(), all);
        rig.owner_comes(Owner {
            first: 2,
            ..Owner::default()
        });
        rig.until("back", || rig.look() == all);
        assert_eq!(rig.stored(), all);
    });
}

/// The message that takes what is stored is declared last, after a pause.
#[test]
fn an_owner_that_is_slow_to_come_back_gets_what_is_stored() {
    let mut rig = Rig::new(Runtime::builder().native_workers(4).build());
    let all = filled(&rig);
    for first in 1..4 {
        rig.owner_goes();
        rig.until_it_is_noticed_that_nobody_is_there();
        rig.owner_comes(Owner {
            first,
            pauses: Duration::from_millis(600),
            ..Owner::default()
        });
        rig.until("back", || rig.look() == all && rig.restored());
        assert_eq!(rig.stored(), all);
    }
    rig.edit(Edit::Doc(Doc(78)));
    rig.flush();
    assert_eq!(rig.stored().0, Some(78), "changes are saved again");
}

/// As soon as setup ends, a missing message is a visible failure. The next owner still gets what was stored.
#[test]
fn an_owner_without_the_message_that_takes_what_is_stored_is_a_failure_in_the_end() {
    let mut rig = Rig::new(Runtime::stepped(3));
    let all = filled(&rig);
    rig.owner_goes();
    rig.until_it_is_noticed_that_nobody_is_there();
    rig.owner_comes(Owner {
        deaf: true,
        ..Owner::default()
    });
    rig.rt.run_until_settled(100_000);
    assert!(rig.ready().iter().all(|r| r.error().is_some()), "{:?}", rig.ready());
    for _ in 0..100 {
        for saved in [rig.face.saved_doc, rig.face.saved_rows] {
            assert!(
                rig.rt
                    .block_on(saved.flush.ask(PersistFlush))
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
        }
    }
    assert!(rig.ready().iter().all(|r| r.error().is_some()), "{:?}", rig.ready());
    assert_eq!(rig.stored(), all);
    rig.owner_goes();
    rig.until_it_is_noticed_that_nobody_is_there();
    rig.owner_comes(Owner::default());
    rig.until("back", || rig.look() == all && rig.restored());
}

/// Whoever answers from the state waits for `Restored`, so that must not be said of an owner that has not got what is stored.
#[test]
fn while_there_is_no_owner_it_is_pending_until_the_next_one_has_what_is_stored() {
    on_both(|mut rig| {
        let all = filled(&rig);
        rig.owner_goes();
        // Members went with it.
        rig.until("noticed", || rig.ready()[1] == PersistReady::Pending);
        rig.until_it_is_noticed_that_nobody_is_there();
        for _ in 0..5 {
            rig.pass();
            assert_eq!(rig.ready(), [PersistReady::Pending, PersistReady::Pending]);
        }
        rig.owner_comes(Owner {
            first: 1,
            ..Owner::default()
        });
        let limit = Instant::now() + Duration::from_secs(10);
        loop {
            let [doc, saved_rows] = rig.ready().map(|r| r.is_restored());
            let (has_doc, has_rows) = rig.look();
            assert!(
                !doc || has_doc == all.0,
                "the state is said to be restored: {has_doc:?}"
            );
            assert!(
                !saved_rows || has_rows == all.1,
                "the family is said to be restored: {has_rows:?}"
            );
            if doc && saved_rows {
                break;
            }
            assert!(Instant::now() < limit, "{:?}", rig.ready());
            match rig.rt.is_stepped() {
                true => _ = rig.rt.advance_by(Duration::from_millis(1), 1),
                false => std::thread::yield_now(),
            }
        }
        assert_eq!(rig.stored(), all);
    });
}

/// Without a value of its own the new owner is not noticed by a change.
#[test]
fn an_owner_is_found_also_if_failed_writes_are_not_repeated() {
    for rt in [Runtime::stepped(3), Runtime::builder().native_workers(4).build()] {
        let mut rig = Rig::with_retry_after(rt, Duration::ZERO);
        let all = filled(&rig);
        rig.owner_goes();
        rig.until_it_is_noticed_that_nobody_is_there();
        rig.owner_comes(Owner {
            first: 1,
            ..Owner::default()
        });
        rig.until("back", || rig.restored() && rig.look() == all);
        assert_eq!(rig.stored(), all);
    }
}

#[test]
fn after_an_owner_that_refuses_what_is_stored_the_next_one_gets_it_and_nothing_stays_failed() {
    on_both(|mut rig| {
        let all = filled(&rig);
        let errors =
            |rig: &Rig| [rig.face.saved_doc, rig.face.saved_rows].map(|s| s.health.get().unwrap().unwrap().last_error);
        rig.owner_goes();
        rig.owner_comes(Owner {
            first: 1,
            refuses: true,
            ..Owner::default()
        });
        let failed = |rig: &Rig| rig.ready().iter().all(|r| r.error().is_some());
        rig.until("failed", || failed(&rig) && errors(&rig).iter().all(Option::is_some));
        assert!(errors(&rig).iter().flatten().all(|e| e.contains("on purpose")));
        assert_eq!(rig.stored(), all);
        rig.owner_goes();
        rig.until_it_is_noticed_that_nobody_is_there();
        rig.owner_comes(Owner {
            first: 2,
            ..Owner::default()
        });
        rig.until("back", || {
            rig.restored() && rig.look() == all && errors(&rig) == [None, None]
        });
        assert_eq!(rig.saver.status(), Status::Ready);
        rig.edit(Edit::Doc(Doc(78)));
        rig.flush();
        assert_eq!(rig.stored(), (Some(78), all.1.clone()));
    });
}

#[test]
fn without_an_owner_removal_is_seen_without_a_flush() {
    let mut rig = Rig::new(Runtime::stepped(42));
    rig.owner_goes();
    rig.rt.run_until_settled(100_000);
    assert_eq!(rig.ready(), [PersistReady::Pending, PersistReady::Pending]);
}

#[test]
fn without_an_owner_a_day_passes_without_a_step() {
    let mut rig = Rig::new(Runtime::stepped(43));
    let saved = filled(&rig);
    rig.owner_goes();
    rig.until_it_is_noticed_that_nobody_is_there();
    rig.rt.run_until_settled(100_000);
    let idle = rig.rt.advance_by(Duration::from_secs(86400), 100);
    assert_eq!(idle.steps(), 0, "{idle:?}");
    assert_eq!(rig.stored(), saved);
    rig.owner_comes(Owner::default());
    rig.rt.run_until_settled(100_000);
    assert!(rig.restored());
    assert_eq!(rig.look(), saved);
}

#[test]
fn without_an_owner_a_failed_build_is_invisible() {
    struct Fails(SaverFace);
    impl Plugin for Fails {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.state_with((), Doc(3));
            s.family_slot::<Row>(());
            assert_eq!((self.0.doc.owner(), self.0.rows.owner()), (None, None));
            Err(SetupError::new("owner", "failed on purpose", ""))
        }
    }
    let mut rig = Rig::new(Runtime::stepped(44));
    rig.owner_goes();
    let Err(error) = rig.rt.add(Fails(rig.face), "failed") else {
        panic!("build succeeded")
    };
    assert_eq!(error.reason, "failed on purpose");
}

/// An imported message can have a queue even when no owner has ever served it.
#[test]
fn the_first_owner_must_also_take_what_is_stored() {
    let rt = Runtime::stepped(45);
    let held = MemBacking::new();
    assert!(held.put("doc", funga_trametes::encode_versioned(&Doc(77))).is_stored());
    let (_, store) = rt.add(StorePlugin::with_sync_backing(held), "main").unwrap();
    let saver = Saver {
        store: store.api,
        retry_after: Duration::ZERO,
    };
    let (_, face) = rt.add(saver, "saver").unwrap();
    rt.run_until_settled(100_000);
    assert_eq!((face.doc.owner(), face.rows.owner()), (None, None));
    rt.add(
        Owner {
            deaf: true,
            ..Owner::default()
        },
        "owner",
    )
    .unwrap();
    rt.run_until_settled(100_000);
    assert!(face.saved_doc.ready.get().unwrap().unwrap().error().is_some());
}
