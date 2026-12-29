//! An owner has an identity even if it always starts with the same value and an empty family.
use funga_stroma::{
    Config, FamilyRead, Key, OwnerId, Plugin, Read, Runtime, Setup, SetupError, State, WatchFamily, WatchOwner,
};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Number@1", key = ())]
struct Number(u64);

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Item@1", key = u64)]
struct Item(u64);

struct Owner;
impl Plugin for Owner {
    type Face = Imports;
    fn build(self, _: Key, s: &mut Setup) -> Result<Imports, SetupError> {
        let state = s.state_with((), Number(7));
        let family = s.family_slot::<Item>(());
        Ok(Imports(state.read_only(), family.read_only()))
    }
}

type History = Arc<Mutex<Vec<Option<OwnerId>>>>;

#[derive(Default, Clone)]
struct Observe {
    state: History,
    family: History,
    contents: Arc<Mutex<usize>>,
}

fn note(WatchOwner(owner): WatchOwner, history: Config<History>) {
    history.lock().unwrap().push(owner);
}

async fn note_family(owner: WatchOwner, history: Config<History>) {
    note(owner, history);
}

fn count(_: WatchFamily<Item>, calls: Config<Arc<Mutex<usize>>>) {
    *calls.lock().unwrap() += 1;
}

#[derive(Clone, Copy)]
struct Imports(Read<Number>, FamilyRead<Item>);

impl Plugin for Observe {
    type Face = Imports;
    fn build(self, _: Key, s: &mut Setup) -> Result<Imports, SetupError> {
        let state = s.import_state::<Number>(());
        let family = s.import_family::<Item>();
        s.actor(note, (state, self.state));
        s.actor(note_family, (family, self.family));
        s.actor(count, (family, self.contents));
        Ok(Imports(state, family))
    }
}

impl Observe {
    fn check(&self, rt: &Runtime, states: &[Option<OwnerId>], families: &[Option<OwnerId>]) {
        if rt.is_stepped() {
            rt.run_until_settled(10_000);
        } else {
            let end = Instant::now() + Duration::from_secs(5);
            while Instant::now() < end
                && (self.state.lock().unwrap().len() < states.len()
                    || self.family.lock().unwrap().len() < families.len()
                    || *self.contents.lock().unwrap() == 0)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        assert_eq!(*self.state.lock().unwrap(), states);
        assert_eq!(*self.family.lock().unwrap(), families);
        // Nobody touched the contents of the family. Only the initial run is due.
        assert_eq!(*self.contents.lock().unwrap(), 1);
    }
}

fn both(test: impl Fn(Runtime)) {
    test(Runtime::stepped(7));
    test(Runtime::builder().native_workers(2).build());
}

#[test]
fn several_watchers_follow_the_name() {
    both(|rt| {
        let early = Observe::default();
        let (_, Imports(state, family)) = rt.add(early.clone(), "early").unwrap();
        early.check(&rt, &[None], &[None]);
        let (owner, _) = rt.add(Owner, ()).unwrap();
        let (a, b) = (state.owner().unwrap(), family.owner().unwrap());
        early.check(&rt, &[None, Some(a)], &[None, Some(b)]);
        let late = Observe::default();
        rt.add(late.clone(), "late").unwrap();
        late.check(&rt, &[Some(a)], &[Some(b)]);
        rt.remove(owner);
        early.check(&rt, &[None, Some(a), None], &[None, Some(b), None]);
        late.check(&rt, &[Some(a), None], &[Some(b), None]);
        rt.add(Owner, ()).unwrap();
        let (c, d) = (state.owner().unwrap(), family.owner().unwrap());
        assert_ne!(a, c);
        assert_ne!(b, d);
        early.check(&rt, &[None, Some(a), None, Some(c)], &[None, Some(b), None, Some(d)]);
        late.check(&rt, &[Some(a), None, Some(c)], &[Some(b), None, Some(d)]);
    });
}

#[test]
fn replacement_in_one_step_is_a_change() {
    let rt = Runtime::stepped(9);
    let (owner, _) = rt.add_with_mode(Owner, (), funga_stroma::PassMode::Disabled).unwrap();
    let log = Observe::default();
    let (_, Imports(state, family)) = rt.add(log.clone(), ()).unwrap();
    let (a, b) = (state.owner().unwrap(), family.owner().unwrap());
    log.check(&rt, &[Some(a)], &[Some(b)]);
    let app = rt.clone();
    rt.block_on(async move {
        // No actors to join. Both operations finish before yielding to a watcher.
        app.remove_async(owner).await;
        app.add(Owner, ()).unwrap();
    })
    .unwrap();
    let (c, d) = (state.owner().unwrap(), family.owner().unwrap());
    assert_ne!(a, c);
    assert_ne!(b, d);
    log.check(&rt, &[Some(a), Some(c)], &[Some(b), Some(d)]);
}

/// The child is built. Its parent still has work to do, and can fail.
struct Parent(mpsc::Sender<()>, mpsc::Receiver<bool>);

impl Plugin for Parent {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.add(Owner, ())?;
        self.0.send(()).unwrap();
        if self.1.recv_timeout(Duration::from_secs(10)).unwrap() {
            Ok(())
        } else {
            Err(SetupError::new("parent", "failed", ""))
        }
    }
}

#[test]
fn only_successful_setup_makes_an_owner_visible() {
    both(|rt| {
        let log = Observe::default();
        let (_, Imports(state, family)) = rt.add(log.clone(), ()).unwrap();
        log.check(&rt, &[None], &[None]);
        for success in [false, true] {
            let (reached, pause) = mpsc::channel();
            let (resume, result) = mpsc::channel();
            let app = rt.clone();
            let building = std::thread::spawn(move || app.add(Parent(reached, result), ()).is_ok());
            pause.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!((state.owner(), family.owner()), (None, None));
            log.check(&rt, &[None], &[None]);
            resume.send(success).unwrap();
            assert_eq!(building.join().unwrap(), success);
            if !success {
                assert_eq!((state.owner(), family.owner()), (None, None));
                log.check(&rt, &[None], &[None]);
            }
        }
        let (a, b) = (state.owner().unwrap(), family.owner().unwrap());
        log.check(&rt, &[None, Some(a)], &[None, Some(b)]);
    });
}

#[test]
fn a_watcher_can_start_between_owners() {
    struct Follow(Imports, History, History);
    impl Plugin for Follow {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let Imports(state, family) = self.0;
            s.actor(note, (state, self.1));
            s.actor(note, (family, self.2));
            Ok(())
        }
    }

    let rt = Runtime::stepped(11);
    let (owner, handles) = rt.add(Owner, ()).unwrap();
    rt.remove(owner);
    let (states, families) = (History::default(), History::default());
    rt.add(Follow(handles, states.clone(), families.clone()), ()).unwrap();
    rt.run_until_settled(10_000);
    let (_, Imports(state, family)) = rt.add(Owner, ()).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(*states.lock().unwrap(), [None, Some(state.owner().unwrap())]);
    assert_eq!(*families.lock().unwrap(), [None, Some(family.owner().unwrap())]);
}

#[test]
fn removal_of_an_export_while_the_plugin_runs() {
    use funga_stroma_core::seam::RuntimeHostAccess;
    let rt = Runtime::stepped(12);
    let (_, Imports(state, family)) = rt.add(Owner, ()).unwrap();
    let log = Observe::default();
    rt.add(log.clone(), ()).unwrap();
    let (a, b) = (state.owner().unwrap(), family.owner().unwrap());
    log.check(&rt, &[Some(a)], &[Some(b)]);
    let sys = rt.host_system();
    let slot = sys.slot_by_id(state.slot_id()).unwrap();
    let fam = sys.family_by_id(family.family_id()).unwrap();
    let scope = (*fam.owner_scope.lock()).unwrap();
    sys.remove_slot(&slot, "withdrawn");
    sys.prune_owned_family(&fam, scope);
    assert_eq!((state.owner(), family.owner()), (None, None));
    log.check(&rt, &[Some(a), None], &[Some(b), None]);
}

#[test]
fn the_first_run_sees_the_owner_from_the_same_setup() {
    use funga_stroma::PassMode;
    struct Together(History);
    impl Plugin for Together {
        type Face = Read<Number>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let state = s.state_with((), Number(7)).read_only();
            s.actor(note, (state, self.0));
            Ok(state)
        }
    }
    for mode in [PassMode::Disabled, PassMode::Enabled] {
        let rt = Runtime::stepped(13);
        let seen = History::default();
        let (_, state) = rt.add_with_mode(Together(seen.clone()), (), mode).unwrap();
        rt.run_until_settled(10_000);
        assert_eq!(*seen.lock().unwrap(), [Some(state.owner().unwrap())], "{mode:?}");
    }
}

#[test]
fn owners_can_be_bundled() {
    #[derive(funga_stroma::Inputs)]
    struct BothOwners {
        number: WatchOwner,
        items: WatchOwner,
    }
    struct Bundle(History);
    impl Plugin for Bundle {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let owners = BothOwnersWiring {
                number: s.import_state::<Number>(()).into(),
                items: s.import_family::<Item>().into(),
            };
            s.actor(
                move |owners: BothOwners| {
                    self.0
                        .lock()
                        .unwrap()
                        .extend([owners.number.value(), owners.items.value()]);
                },
                owners,
            );
            Ok(())
        }
    }
    let rt = Runtime::stepped(14);
    let seen = History::default();
    rt.add(Bundle(seen.clone()), ()).unwrap();
    let (_, Imports(state, family)) = rt.add(Owner, ()).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(*seen.lock().unwrap(), [None, None, state.owner(), family.owner()]);
}

#[test]
fn a_running_module_can_have_declarations_not_yet_accepted() {
    use funga_stroma_core::{Visibility, seam::RuntimeHostAccess};

    let rt = Runtime::stepped(16);
    let log = Observe::default();
    let (_, Imports(state, family)) = rt.add(log.clone(), ()).unwrap();
    let sys = rt.host_system();
    let scope = sys.new_module_scope(sys.root, "owner", 1);
    sys.publish_module_owners(scope, vec![]);
    let slot = sys
        .declare_state_core::<Number>(scope, Visibility::Exported, &[], ())
        .unwrap();
    let fam = sys.family_by_id(family.family_id()).unwrap();
    sys.claim_family_owner(&fam, scope).unwrap();
    // Neither declaration belongs to the running version yet.
    assert_eq!((state.owner(), family.owner()), (None, None));
    log.check(&rt, &[None], &[None]);
    // A successful setup accepts only what that instance declared.
    sys.publish_module_owners(scope, vec![slot.id]);
    let a = state.owner().unwrap();
    assert_eq!(family.owner(), None);
    log.check(&rt, &[None, Some(a)], &[None]);
    sys.publish_module_owners(scope, vec![slot.id, fam.id]);
    let b = family.owner().unwrap();
    log.check(&rt, &[None, Some(a)], &[None, Some(b)]);
    sys.remove_slot(&slot, "withdrawn");
    log.check(&rt, &[None, Some(a), None], &[None, Some(b)]);
    sys.prune_owned_family(&fam, scope);
    log.check(&rt, &[None, Some(a), None], &[None, Some(b), None]);
}
