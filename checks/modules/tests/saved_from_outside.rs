//! A plugin of the host saves the states of a module. When the module is unloaded and loaded again it gets what is stored, and neither
//! its first values nor its end are taken for changes; when it restarts or is swapped it has its states still, and keeps them.

use funga_stroma::{FamilyRead, Key, OwnerId, Plugin, Read, Runtime, Setup, SetupError, To, WatchOwner};
use funga_trametes::{
    MemBacking, PersistFace, PersistFamilyPlugin, PersistFlush, PersistPlugin, StoreApi, StorePlugin, SyncStoreBacking,
    decode_versioned, family_key,
};
use module_tests::Rig;
use std::time::Duration;
use test_owner::{Doc, Edit, Row};

const OWNER: &str = "test-owner";

struct Saver(StoreApi);
#[derive(Clone, Copy)]
struct SaverFace {
    doc: Read<Doc>,
    rows: FamilyRead<Row>,
    edit: To<Edit>,
    saved: [PersistFace; 2],
}
impl Plugin for Saver {
    type Face = SaverFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<SaverFace, SetupError> {
        let doc = s.import_state_from::<Doc>(OWNER, ());
        let rows = s.import_family_from::<Row>(OWNER);
        let edit = s.import_message_from::<Edit>(OWNER, ());
        let saved_doc = PersistPlugin::new(doc, "doc", self.0.get, self.0.put, edit, Edit::Doc);
        let saved_rows = PersistFamilyPlugin::new(rows, "rows/", self.0, edit, |p| Edit::Rows(p.members));
        let saved = [s.add(saved_doc, "saved-doc")?, s.add(saved_rows, "saved-rows")?];
        Ok(SaverFace { doc, rows, edit, saved })
    }
}

type All = (Option<u64>, Vec<(u64, String)>);

fn has(rig: &Rig, face: &SaverFace) -> All {
    let rows = rig.rt.block_on(face.rows.range_values_limited(.., 99)).unwrap();
    let doc = face.doc.get().ok().flatten().map(|d| d.0);
    (doc, rows.into_iter().map(|(k, row)| (k, row.0)).collect())
}

fn stored(held: &MemBacking) -> All {
    let doc = held
        .get("doc")
        .unwrap()
        .map(|v| decode_versioned::<Doc>("doc", &v).unwrap().0);
    let row = |k| held.get(&family_key::<Row>("rows/", &k)).unwrap();
    let rows = (0..9).filter_map(|k| Some((k, decode_versioned::<Row>("row", &row(k)?).unwrap().0)));
    (doc, rows.collect())
}

fn edit(rig: &Rig, face: &SaverFace, edit: Edit) {
    rig.ask(&face.edit, edit).unwrap();
}

fn flush(rig: &Rig, face: &SaverFace) {
    for saved in &face.saved {
        rig.ask(&saved.flush, PersistFlush).unwrap();
    }
}

fn all(doc: u64, rows: &[(u64, &str)]) -> All {
    (
        Some(doc),
        rows.iter().map(|(k, text)| (*k, (*text).to_owned())).collect(),
    )
}

#[test]
fn a_module_that_is_loaded_again_gets_what_is_stored() {
    let (rig, held) = (Rig::new(5), MemBacking::new());
    let (_, store) = rig
        .rt
        .add(StorePlugin::with_sync_backing(held.clone()), "main")
        .unwrap();
    // The plugin is there before the module, as at the start of a program.
    let (_, face) = rig.rt.add(Saver(store.api), "saver").unwrap();
    rig.pass(Duration::from_secs(1));
    assert_eq!(stored(&held), (None, vec![]));
    let mut module = rig.load(OWNER);
    rig.pass(Duration::from_secs(1));
    assert_eq!(
        stored(&held),
        all(1, &[]),
        "nothing was stored, so its first values are"
    );
    edit(&rig, &face, Edit::Doc(Doc(77)));
    edit(
        &rig,
        &face,
        Edit::Rows(vec![(1, Row("one".into())), (2, Row("two".into()))]),
    );
    flush(&rig, &face);
    let saved = all(77, &[(1, "one"), (2, "two")]);
    for wait in [0, 5] {
        rig.host.unload_nowait(&module.m);
        rig.pass(Duration::from_secs(wait));
        rig.settle();
        assert_eq!(stored(&held), saved, "unloaded");
        module = rig.load(OWNER);
        rig.pass(Duration::from_secs(1));
        assert_eq!(
            (has(&rig, &face), stored(&held)),
            (saved.clone(), saved.clone()),
            "loaded again"
        );
    }
    edit(&rig, &face, Edit::Remove(1));
    edit(&rig, &face, Edit::Doc(Doc(78)));
    flush(&rig, &face);
    assert_eq!(stored(&held), all(78, &[(2, "two")]), "its changes are saved again");
}

#[test]
fn a_module_that_restarts_or_is_swapped_keeps_what_it_has() {
    for swap in [false, true] {
        let (rig, held) = (Rig::new(5), MemBacking::new());
        let (_, store) = rig
            .rt
            .add(StorePlugin::with_sync_backing(held.clone()), "main")
            .unwrap();
        let module = rig.load(OWNER);
        let (_, face) = rig.rt.add(Saver(store.api), "saver").unwrap();
        rig.pass(Duration::from_secs(1));
        edit(&rig, &face, Edit::Doc(Doc(77)));
        edit(
            &rig,
            &face,
            Edit::Rows(vec![(1, Row("one".into())), (2, Row("two".into()))]),
        );
        flush(&rig, &face);
        // Newer than what is stored, when it goes down.
        edit(&rig, &face, Edit::Doc(Doc(78)));
        edit(&rig, &face, Edit::Remove(1));
        match swap {
            true => rig.swap(&module, OWNER),
            false => rig.restart(&module),
        }
        rig.pass(Duration::from_secs(1));
        let now = all(78, &[(2, "two")]);
        assert_eq!(has(&rig, &face), now, "swap: {swap}");
        flush(&rig, &face);
        assert_eq!(stored(&held), now, "swap: {swap}");
        for saved in &face.saved {
            assert!(rig.look(&saved.ready).is_restored());
        }
    }
}

/// A host plugin that follows both exports, even when the family is empty.
struct WatchExports;

impl Plugin for WatchExports {
    type Face = (
        Read<Doc>,
        FamilyRead<Row>,
        std::sync::mpsc::Receiver<(Option<OwnerId>, Option<OwnerId>)>,
    );

    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let doc = s.import_state_from::<Doc>(OWNER, ());
        let rows = s.import_family_from::<Row>(OWNER);
        let (tx, rx) = std::sync::mpsc::channel();
        s.actor(
            move |a: WatchOwner, b: WatchOwner| tx.send((a.0, b.0)).unwrap(),
            (doc, rows),
        );
        Ok((doc, rows, rx))
    }
}

#[test]
fn only_unloading_ends_ownership() {
    use funga_stroma_host::module::{LoadOpts, ModStatus};

    let timeout = Duration::from_secs(10);
    for rt in [
        Runtime::stepped(6),
        Runtime::builder().native_workers(2).module_workers(2).build(),
    ] {
        let rig = Rig::with_runtime(rt, 6);
        let (_, (doc, rows, notices)) = rig.rt.add(WatchExports, ()).unwrap();
        let next = || {
            rig.settle();
            notices.recv_timeout(timeout).unwrap()
        };
        assert_eq!(next(), (None, None));
        let module = rig.try_load(OWNER, LoadOpts::default()).unwrap();
        let running = || {
            rig.settle();
            rig.host
                .wait_status(&module.m, |s| *s == ModStatus::Running, timeout)
                .unwrap();
        };
        running();
        let owners = (Some(doc.owner().unwrap()), Some(rows.owner().unwrap()));
        assert_eq!(next(), owners);
        let generation = module.m.instance_gen();
        rig.host.restart(&module.m, "test");
        let end = std::time::Instant::now() + timeout;
        while module.m.instance_gen() == generation {
            assert!(std::time::Instant::now() < end, "restart");
            rig.settle();
            std::thread::yield_now();
        }
        running();
        assert_eq!((doc.owner(), rows.owner()), owners);
        rig.swap(&module, OWNER);
        running();
        assert_eq!((doc.owner(), rows.owner()), owners);
        rig.host.unload_nowait(&module.m);
        assert_eq!(next(), (None, None));
        assert!(notices.try_recv().is_err());
    }
}

#[test]
fn a_swap_can_add_the_state_and_the_family() {
    let rig = Rig::new(14);
    let (_, (doc, rows, notices)) = rig.rt.add(WatchExports, ()).unwrap();
    let module = rig.load_as("test-do", OWNER);
    let (_, store) = rig
        .rt
        .add(StorePlugin::with_sync_backing(MemBacking::new()), "main")
        .unwrap();
    let (_, face) = rig.rt.add(Saver(store.api), "saver").unwrap();
    rig.settle();
    assert_eq!(notices.try_recv().unwrap(), (None, None));
    rig.swap(&module, OWNER);
    rig.settle();
    let owners = (Some(doc.owner().unwrap()), Some(rows.owner().unwrap()));
    assert_eq!(notices.try_recv(), Ok(owners));
    for saved in face.saved {
        assert!(rig.look(&saved.ready).is_restored());
    }
}

#[test]
fn a_restart_during_the_first_restore_starts_it_again() {
    use funga_stroma_core::seam::RuntimeHostAccess;
    use funga_trametes::encode_versioned;
    use std::sync::atomic::Ordering;
    let rig = Rig::new(15);
    rig.host
        .grants()
        .grant(OWNER, "core/Now@1", funga_stroma_host::perm::Dir::Service, None, "test");
    let held = MemBacking::new();
    assert!(held.put("doc", encode_versioned(&Doc(77))).is_stored());
    let (_, store) = rig
        .rt
        .add(StorePlugin::with_sync_backing(held.clone()), "main")
        .unwrap();
    let (_, (doc, edit, ready)) = rig.rt.add(FirstRestore(store.api), "saver").unwrap();
    rig.settle();
    let module = rig.load(OWNER);
    rig.pass(Duration::from_secs(1));
    let call = rig.rt.host_system().slot_by_id(edit.slot_id()).unwrap();
    assert_eq!(
        call.call_stats.inflight.load(Ordering::Acquire),
        1,
        "{:?} {:?}",
        rig.look(&ready),
        rig.host.status(&module.m)
    );
    rig.restart(&module);
    rig.pass(Duration::from_secs(1));
    let result = rig.look(&ready);
    assert!(result.is_restored(), "{result:?}");
    assert_eq!(rig.look(&doc), Doc(77));
    assert_eq!(stored(&held).0, Some(77));
}

struct FirstRestore(StoreApi);
impl Plugin for FirstRestore {
    type Face = (Read<Doc>, To<Edit>, Read<funga_trametes::PersistReady>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let doc = s.import_state_from::<Doc>(OWNER, ());
        let edit = s.import_message_from::<Edit>(OWNER, ());
        let saved = PersistPlugin::new(doc, "doc", self.0.get, self.0.put, edit, Edit::AfterRestart);
        Ok((doc, edit, s.add(saved, "saved")?.ready))
    }
}
