//! Asks a store for whatever it is told to, and has a state and a family that are saved in it.
use funga_stroma::{
    CallError, Codec, Config, Face, FamilyRead, FamilySlot, In, Key, Message, Out, Plugin, Read, Reply, Setup,
    SetupError, State, To, Watch,
};
use funga_trametes::{
    Delete, Get, KeyQuery, List, PersistFamilyPlugin, PersistFlush, PersistPlugin, PersistReady, Put, PutBatch,
    PutOutcome, Rows, Scan, StoreApi, StoreError,
};

/// Saved under `doc`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Doc@2", key = ())]
pub struct Doc {
    pub count: u64,
    pub note: String,
}

/// Saved under `rows/`.
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "$module/Row@1", key = u64)]
pub struct Row(pub String);

/// What the restore of the two said.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Restores@1", key = ())]
pub struct Restores {
    pub doc: PersistReady,
    pub rows: PersistReady,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/StoreCmd@1", key = (), reply = Result<Answer, CallError>)]
pub enum StoreCmd {
    Put(String, Vec<u8>),
    PutBatch(Vec<(String, Vec<u8>)>),
    Get(String),
    Delete(String),
    List(KeyQuery, u32),
    Scan(KeyQuery, u32),
    /// Reads a [`Doc`], and stops the module if it can't.
    Read(String),
    ReadSoft(String),
    SetDoc(u64),
    PutRow(u64, String),
    RemoveRow(u64),
    GetRow(u64),
    CountRows,
    /// Saves what has changed.
    Flush,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Answer {
    Done,
    Put(PutOutcome),
    Got(Option<Vec<u8>>),
    Deleted(Result<bool, String>),
    Keys(Result<Vec<String>, String>),
    Rows(Result<Rows, String>),
    Doc(Result<Option<Doc>, StoreError>),
    Row(Option<Row>),
    Count(u64),
    Flushed(Result<(), String>),
}

#[derive(Clone, Face)]
pub struct TestStoreFace {
    pub cmd: To<StoreCmd>,
    pub doc: Read<Doc>,
    pub restores: Read<Restores>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Edit@1", key = (), reply = Result<(), CallError>)]
enum Edit {
    Doc(Doc),
    Count(u64),
    Rows(Vec<(u64, Row)>),
    Remove(u64),
}

fn on_edit(m: In<Edit>, doc: &mut Doc, rows: FamilySlot<Row>) -> Result<Reply<Result<(), CallError>>, CallError> {
    match m.into_inner() {
        Edit::Doc(stored) => *doc = stored,
        Edit::Count(n) => doc.count = n,
        Edit::Rows(stored) => {
            for (key, row) in stored {
                rows.put(key, row)?;
            }
        }
        Edit::Remove(key) => {
            rows.remove(key)?;
        }
    }
    Ok(Reply(Ok(())))
}

struct Wiring {
    store: StoreApi,
    batch: To<PutBatch>,
    edit: To<Edit>,
    rows: FamilyRead<Row>,
    save_doc: To<PersistFlush>,
    save_rows: To<PersistFlush>,
}

async fn on_cmd(m: In<StoreCmd>, w: Config<Wiring>) -> Reply<Result<Answer, CallError>> {
    Reply(answer(m.into_inner(), &w).await)
}

async fn answer(cmd: StoreCmd, w: &Wiring) -> Result<Answer, CallError> {
    let store = w.store;
    Ok(match cmd {
        StoreCmd::Put(key, val) => Answer::Put(store.put.ask(Put { key, val }).await?),
        StoreCmd::PutBatch(entries) => Answer::Put(w.batch.ask(PutBatch { entries }).await?),
        StoreCmd::Get(key) => Answer::Got(store.get.ask(Get { key }).await?),
        StoreCmd::Delete(key) => Answer::Deleted(store.delete.ask(Delete { key }).await?),
        StoreCmd::List(query, limit) => Answer::Keys(store.list.ask(List { query, limit }).await?),
        StoreCmd::Scan(query, limit) => Answer::Rows(store.scan.ask(Scan { query, limit }).await?),
        StoreCmd::Read(key) => Answer::Doc(store.read_versioned(key).await),
        StoreCmd::ReadSoft(key) => Answer::Doc(store.read_versioned_soft(key).await),
        StoreCmd::SetDoc(count) => edit(w, Edit::Count(count)).await?,
        StoreCmd::PutRow(key, text) => edit(w, Edit::Rows(vec![(key, Row(text))])).await?,
        StoreCmd::RemoveRow(key) => edit(w, Edit::Remove(key)).await?,
        StoreCmd::GetRow(key) => Answer::Row(w.rows.try_get(key).await?),
        StoreCmd::CountRows => Answer::Count(w.rows.try_len().await? as u64),
        StoreCmd::Flush => {
            let doc = w.save_doc.ask(PersistFlush).await?;
            let rows = w.save_rows.ask(PersistFlush).await?;
            Answer::Flushed(doc.and(rows).map(|_| ()))
        }
    })
}

async fn edit(w: &Wiring, edit: Edit) -> Result<Answer, CallError> {
    w.edit.ask(edit).await??;
    Ok(Answer::Done)
}

fn both(doc: Watch<PersistReady>, rows: Watch<PersistReady>) -> Out<Restores> {
    Out(Restores {
        doc: doc.value().clone(),
        rows: rows.value().clone(),
    })
}

pub fn wire_test_store(s: &mut Setup) -> Result<TestStoreFace, SetupError> {
    let store = s.import::<StoreApi>();
    let batch = s.import_message::<PutBatch>("main");
    let doc = s.state::<Doc>(());
    let rows = s.family_slot::<Row>(());
    let edit = s.private_message::<Edit>(());
    s.group(doc).on_with(edit, on_edit, rows);
    let saved_doc = PersistPlugin::new(doc.read_only(), "doc", store.get, store.put, edit, Edit::Doc);
    let saved_doc = s.add(saved_doc, "saved-doc")?;
    let saved_rows = PersistFamilyPlugin::new(rows.read_only(), "rows/", store, edit, |p| Edit::Rows(p.members));
    let saved_rows = s.add(saved_rows, "saved-rows")?;
    let restores = s.state::<Restores>(());
    s.actor_to(both, (saved_doc.ready, saved_rows.ready), restores);
    let cmd = s.message::<StoreCmd>(());
    let wiring = Wiring {
        store,
        batch,
        edit,
        rows: rows.read_only(),
        save_doc: saved_doc.flush,
        save_rows: saved_rows.flush,
    };
    s.actor(on_cmd, (cmd, wiring));
    Ok(TestStoreFace {
        cmd,
        doc: doc.read_only(),
        restores: restores.read_only(),
    })
}

/// The same as a plugin of a native program.
pub struct TestStorePlugin;

impl Plugin for TestStorePlugin {
    type Face = TestStoreFace;

    fn build(self, _: Key, s: &mut Setup) -> Result<TestStoreFace, SetupError> {
        wire_test_store(s)
    }
}

#[funga_stroma::module(
    name = "test-store",
    version = "1.0.0",
    memory_soft = 33_554_432,
    memory_strict = false,
    opt_clock,
    exports = [StoreCmd, Doc, Restores],
    needs = [
        call(Put),
        call(PutBatch),
        call(Get),
        call(Delete),
        call(List),
        call(Scan),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    wire_test_store(s).map(|_| ())
}
