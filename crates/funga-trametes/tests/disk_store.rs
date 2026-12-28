//! `DiskStore` in a runtime: a family that is saved in a directory, and when its writes reach the disk.

mod common;

use funga_stroma::{FamilySlot, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To};
use funga_trametes::{
    COMMIT_AFTER, DiskStore, Home, KeyQuery, PersistFamilyPlugin, PersistHealth, PersistReady, Put, PutOutcome, Quota,
    Records, StoreError, StoreFlush, SyncStoreBacking,
};
use std::path::PathBuf;
use std::time::Duration;

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("funga-trametes-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

// A family saved and restored

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Row@1", key = String)]
struct Row {
    text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/PutRow@1", key = (), reply = ())]
struct PutRow(String, Option<String>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "test/Restore@1", key = (), reply = ())]
struct Restore(Vec<(String, Row)>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "test/Restored@1", key = ())]
struct Restored(u32);

struct Rows {
    dir: PathBuf,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct RowsFace {
    flush: To<StoreFlush>,
    put: To<PutRow>,
    rows: funga_stroma::FamilyRead<Row>,
    restored: Read<Restored>,
    ready: Read<PersistReady>,
    health: Read<PersistHealth>,
}

fn on_put(m: In<PutRow>, _: &Restored, rows: FamilySlot<Row>) -> Result<(), funga_stroma::CallError> {
    let PutRow(k, v) = m.into_inner();
    match v {
        Some(text) => rows.put(k, Row { text }),
        None => rows.remove(k).map(|_| ()),
    }
}

fn on_restore(m: In<Restore>, st: &mut Restored, rows: FamilySlot<Row>) -> Result<Reply<()>, funga_stroma::CallError> {
    for (k, r) in m.into_inner().0 {
        rows.put(k, r)?;
        st.0 += 1;
    }
    Ok(Reply(()))
}

impl Plugin for Rows {
    type Face = RowsFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RowsFace, SetupError> {
        let store = s.add(DiskStore::new(self.dir), "main")?;
        let rows = s.family_slot::<Row>(());
        let st = s.state_with((), Restored::default());
        let put = s.message::<PutRow>(());
        let restore = s.message::<Restore>(());
        s.group(st)
            .on_with(put, on_put, rows)
            .on_with(restore, on_restore, rows);
        let saved = s.add(
            PersistFamilyPlugin::new(rows.read_only(), "rows/", store.store.api, restore, |p| {
                Restore(p.members)
            }),
            "persist",
        )?;
        Ok(RowsFace {
            flush: store.flush,
            put,
            rows: rows.read_only(),
            restored: st.read_only(),
            ready: saved.ready,
            health: saved.health,
        })
    }
}

fn put(
    api: funga_trametes::StoreApi,
    key: impl Into<String>,
    val: Vec<u8>,
) -> impl Future<Output = Result<PutOutcome, funga_stroma::CallError>> + Send + 'static {
    api.put.ask(Put { key: key.into(), val })
}

fn rows_now(rt: &Runtime, f: &RowsFace) -> Vec<(String, Row)> {
    let rows = f.rows;
    rt.block_on(async move { rows.range_values_limited(.., 100).await })
        .unwrap()
}

#[test]
fn a_family_saved_under_a_directory_comes_back_in_a_new_runtime() {
    let dir = temp_dir("family");
    {
        let rt = Runtime::stepped(1);
        let (_, f) = rt.add(Rows { dir: dir.clone() }, "rows").unwrap();
        rt.advance_by(Duration::from_millis(50), 1_000_000);
        for (k, v) in [
            ("a", Some("one")),
            ("b", Some("two")),
            ("c", Some("three")),
            ("b", None),
            ("a", Some("uno")),
        ] {
            let put = f.put;
            rt.block_on(async move { put.ask(PutRow(k.into(), v.map(Into::into))).await })
                .unwrap()
                .unwrap();
        }
        rt.advance_by(Duration::from_millis(500), 1_000_000);
        assert_eq!(rows_now(&rt, &f).len(), 2);
    }
    // Two records on disk, each a versioned envelope naming the kind: the runtime's end flushed
    // the journal into them, beside the home's lock and the emptied journal.
    let files: Vec<_> = std::fs::read_dir(dir.join("records"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "rec"))
        .collect();
    assert_eq!(files.len(), 2, "{files:?}");
    assert_eq!(
        std::fs::metadata(dir.join("journal")).unwrap().len(),
        6,
        "the journal was emptied into the files, back to its header"
    );
    let rt = Runtime::stepped(2);
    let (_, f) = rt.add(Rows { dir: dir.clone() }, "rows").unwrap();
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    assert_eq!(f.restored.get().unwrap().unwrap(), Restored(2));
    assert_eq!(
        rows_now(&rt, &f),
        vec![
            ("a".to_owned(), Row { text: "uno".into() }),
            ("c".to_owned(), Row { text: "three".into() })
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_unreadable_record_is_refused_and_left_alone() {
    let dir = temp_dir("corrupt");
    let records = || Records::open(Home::open(&dir, "test").unwrap(), Quota::default()).unwrap();
    {
        let rt = Runtime::stepped(3);
        let (_, f) = rt.add(Rows { dir: dir.clone() }, "rows").unwrap();
        rt.advance_by(Duration::from_millis(50), 1_000_000);
        rt.block_on(f.put.ask(PutRow("a".into(), Some("one".into()))))
            .unwrap()
            .unwrap();
        rt.advance_by(Duration::from_millis(500), 1_000_000);
    }
    let keys = records().list(&KeyQuery::all(), 10).unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(records().put(&keys[0], b"garbage".to_vec()), PutOutcome::Stored);
    {
        let rt = Runtime::stepped(4);
        let (_, f) = rt.add(Rows { dir: dir.clone() }, "rows").unwrap();
        rt.advance_by(Duration::from_millis(500), 1_000_000);
        assert_eq!(
            rows_now(&rt, &f),
            Vec::new(),
            "nothing restored from an unreadable record"
        );
        let ready = f.ready.get().unwrap().unwrap();
        assert!(
            matches!(ready.error(), Some(StoreError::Undecodable { .. })),
            "{ready:?}"
        );
        assert!(f.health.get().unwrap().unwrap().last_error.is_some());
    }
    assert_eq!(
        records().get(&keys[0]).unwrap(),
        Some(b"garbage".to_vec()),
        "the stored bytes are untouched"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn flush_writes_the_journal_into_the_record_files_and_a_second_holder_is_refused() {
    let dir = temp_dir("flush");
    let rt = Runtime::stepped(5);
    let (_, f) = rt.add(Rows { dir: dir.clone() }, "rows").unwrap();
    rt.advance_by(Duration::from_millis(50), 1_000_000);
    let put = f.put;
    rt.block_on(async move { put.ask(PutRow("a".into(), Some("one".into()))).await })
        .unwrap()
        .unwrap();
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    let recs = || {
        std::fs::read_dir(dir.join("records"))
            .into_iter()
            .flatten()
            .filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "rec"))
            .count()
    };
    assert_eq!(recs(), 0, "written behind: in the journal, not yet in its file");
    assert!(std::fs::metadata(dir.join("journal")).unwrap().len() > 0);
    let flush = f.flush;
    assert_eq!(
        rt.block_on(async move { flush.ask(StoreFlush).await })
            .unwrap()
            .unwrap(),
        Ok(())
    );
    assert_eq!(recs(), 1, "flushed into its file");
    assert_eq!(
        std::fs::metadata(dir.join("journal")).unwrap().len(),
        6,
        "back to its header"
    );

    // A second runtime on the same home, while the first holds it, is refused at `add`, by name.
    let other = Runtime::stepped(6);
    let Err(e) = other.add(Rows { dir: dir.clone() }, "rows") else {
        panic!("two holders of one home")
    };
    let text = format!("{e:?}");
    assert!(
        text.contains("is in use by") && text.contains(&format!("pid {}", std::process::id())),
        "{text}"
    );
    drop(rt);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A group commit that fails is told at once on the store's face, not kept until the
/// next put.
#[test]
fn a_failed_group_commit_is_reported_at_once() {
    let disk = common::SimDisk::new();
    let rt = Runtime::stepped(7);
    let (_, face) = rt.add(DiskStore::new("/s").with_disk(disk.clone()), "records").unwrap();
    rt.advance_by(Duration::from_millis(100), 1_000_000);
    assert_eq!(face.health.get().unwrap().unwrap_or_default().error, None);
    let api = face.store.api;
    assert_eq!(
        rt.block_on(put(api, "agents/a", b"one".to_vec())).unwrap().unwrap(),
        PutOutcome::Stored
    );
    // The next disk operation, the commit's fsync, fails once; the disk then works again.
    disk.fail_at(disk.ops() + 1);
    rt.advance_by(Duration::from_millis(100), 1_000_000);
    let health = face.health.get().unwrap().unwrap_or_default();
    let journal = std::path::absolute("/s/journal").unwrap();
    assert!(
        health
            .error
            .as_deref()
            .is_some_and(|e| e.contains(&format!("could not sync {}", journal.display()))),
        "{health:?}"
    );
    // Later ticks keep saying so while puts are refused.
    rt.advance_by(Duration::from_millis(500), 1_000_000);
    assert_eq!(face.health.get().unwrap().unwrap_or_default(), health, "still reported");
    assert!(matches!(
        rt.block_on(put(api, "agents/b", b"two".to_vec())).unwrap().unwrap(),
        PutOutcome::Error(_)
    ));
}

/// A write is on the disk within the 50 ms that a group commit waits, though nobody asks for it, and so is what a killed life
/// left behind. Between writes the disk is left alone, and so is the runtime.
#[test]
fn a_write_is_committed_by_itself_and_then_nothing_happens() {
    let mut disk = common::SimDisk::new();
    for life in 0..3 {
        let rt = Runtime::stepped(7);
        let (_, face) = rt.add(DiskStore::new("/s").with_disk(disk.clone()), "records").unwrap();
        // What was opened: the last life was only killed, and nothing was written yet in this one.
        let opened = disk.syncs();
        rt.advance_by(COMMIT_AFTER, 1_000_000);
        assert_eq!(disk.syncs() > opened, life > 0, "life {life}");
        let api = face.store.api;
        for n in 0..3 {
            let before = disk.syncs();
            assert_eq!(
                rt.block_on(put(api, format!("agents/{life}-{n}"), b"one".to_vec()))
                    .unwrap()
                    .unwrap(),
                PutOutcome::Stored
            );
            rt.advance_by(COMMIT_AFTER, 1_000_000);
            assert!(disk.syncs() > before, "write {n} of life {life} was not committed");
            // Also after a crash of the whole machine.
            let survived = Home::open_on(std::sync::Arc::new(disk.after(common::Crash::Machine)), "/s", "other")
                .and_then(|home| Records::open(home, Quota::default()))
                .unwrap();
            assert!(survived.get(&format!("agents/{life}-{n}")).unwrap().is_some());
            let quiet = (disk.syncs(), disk.ops());
            rt.advance_by(Duration::from_secs(60), 1_000_000);
            assert_eq!((disk.syncs(), disk.ops()), quiet, "nothing was written");
        }
        assert_eq!(
            rt.block_on(put(api, "agents/last", vec![life])).unwrap().unwrap(),
            PutOutcome::Stored
        );
        disk = disk.after(common::Crash::Process);
        std::mem::forget(rt);
    }
}

/// A flush that fails stops the store. That is told, although no write is left that would have told it a moment later.
#[test]
fn a_failed_flush_is_told_by_the_health() {
    let disk = common::SimDisk::new();
    let rt = Runtime::stepped(7);
    let (_, face) = rt.add(DiskStore::new("/s").with_disk(disk.clone()), "store").unwrap();
    assert_eq!(
        rt.block_on(put(face.store.api, "a", b"1".to_vec())).unwrap(),
        Ok(PutOutcome::Stored)
    );
    rt.advance_by(Duration::from_secs(1), 100_000);
    disk.fail_at(disk.ops() + 1);
    let failed = rt.block_on(face.flush.ask(StoreFlush)).unwrap().unwrap();
    assert!(failed.is_err());
    rt.advance_by(COMMIT_AFTER, 100_000);
    assert_eq!(face.health.get().unwrap().unwrap().error, failed.err());
}

/// A home that is given by a relative path is as durable as another one, and stays where it was when the program goes elsewhere.
#[test]
fn a_relative_home_is_found_and_its_name_made_durable() {
    let disk = common::SimDisk::new();
    let here = std::env::current_dir().unwrap();
    let open = |disk: &common::SimDisk| {
        Home::open_on(std::sync::Arc::new(disk.clone()), "some/place", "test")
            .and_then(|h| Records::open(h, Quota::default()))
    };
    let records = open(&disk).unwrap();
    assert_eq!(records.put("a", b"1".to_vec()), PutOutcome::Stored);
    records.commit().unwrap();
    std::mem::forget(records);
    let crashed = disk.after(common::Crash::Machine);
    assert!(crashed.file(&here.join("some/place/journal")).is_some());
    assert_eq!(open(&crashed).unwrap().get("a").unwrap(), Some(b"1".to_vec()));
}

/// The directory of all homes may often be passed through and not read.
#[cfg(unix)]
#[test]
fn a_home_below_a_directory_that_may_not_be_read_opens() {
    use std::os::unix::fs::PermissionsExt;
    let above = temp_dir("unreadable");
    let own = above.join("own");
    std::fs::create_dir_all(&own).unwrap();
    std::fs::set_permissions(&above, std::fs::Permissions::from_mode(0o111)).unwrap();
    let opened = Home::open(own.join("home"), "test").map(|_| ());
    let private = funga_trametes::private_file::create_private_file(&own.join("keys/key"), b"k").map(|_| ());
    std::fs::set_permissions(&above, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&above).unwrap();
    assert_eq!(opened, Ok(()));
    private.unwrap();
}
