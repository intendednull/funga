//! The mounted components: one record each, under a number that no other mount ever has.
//!
//! A name is not enough to tell mounts apart. A component may be mounted under the name of one that
//! was removed while the cleanup of that one is still to come. Whether a name is free is for Stroma to
//! say, which refuses a second component under the key of one that runs. The records here do not know.

use super::actions::{ActionAddress, ActionRegistryHandle, SendFn, SetView};
use crate::proto::View;
use funga_stroma::To;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Counts upwards in the order in which mounts begin: a parent before its children, and a component
/// after the one whose name it takes.
pub(crate) type MountId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// It, or something above it, is still being built or was refused. Nothing of it can be seen or reached.
    Building,
    Running,
    /// Kept until the host has heard of it.
    Ended,
}

struct Record {
    key: String,
    /// The component that mounted it.
    parent: Option<MountId>,
    state: State,
    /// The newest view, until the host takes it.
    view: Option<View>,
    /// What its views may send, and to whom.
    takes: Vec<(ActionAddress, SendFn)>,
}

/// What the host has not heard of a mount yet.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Change {
    pub(crate) id: MountId,
    pub(crate) key: String,
    pub(crate) ended: bool,
    pub(crate) view: Option<View>,
}

#[derive(Default)]
pub(crate) struct Mounts {
    last: MountId,
    records: BTreeMap<MountId, Record>,
    changed: BTreeSet<MountId>,
}

impl Mounts {
    fn begin(&mut self, key: &str, parent: Option<MountId>) -> MountId {
        self.last += 1;
        let record = Record {
            key: key.to_owned(),
            parent,
            state: State::Building,
            view: None,
            takes: Vec::new(),
        };
        self.records.insert(self.last, record);
        self.last
    }

    /// True if the host is to be called.
    ///
    /// This is also what makes a mount run, with all that is above it. Stroma lets nothing of a plugin
    /// run before the whole of what is being added has been accepted, so whoever shows a view has been
    /// accepted together with everything above. Nobody else can know that: when a child has been mounted,
    /// its parent may still be refused.
    fn show(&mut self, id: MountId, view: View) -> bool {
        let mut starts = Some(id);
        while let Some(record) = starts.and_then(|id| self.records.get_mut(&id)) {
            if record.state != State::Building {
                break;
            }
            record.state = State::Running;
            self.changed.extend(starts);
            starts = record.parent;
        }
        let Some(record) = self.records.get_mut(&id).filter(|r| r.state == State::Running) else {
            return false;
        };
        record.view = Some(view);
        self.changed.insert(id);
        true
    }

    /// True if the host is to be called.
    fn end(&mut self, id: MountId) -> bool {
        match self.records.get_mut(&id) {
            Some(record) if record.state == State::Running => {
                record.state = State::Ended;
                record.view = None;
                self.changed.insert(id);
                true
            }
            _ => {
                self.records.remove(&id);
                false
            }
        }
    }

    /// What changed, in the order of the mounts.
    pub(super) fn take_changes(&mut self) -> Vec<Change> {
        let mut changes = Vec::with_capacity(self.changed.len());
        for id in std::mem::take(&mut self.changed) {
            let Some(record) = self.records.get_mut(&id) else {
                continue;
            };
            let ended = record.state == State::Ended;
            changes.push(Change {
                id,
                key: record.key.clone(),
                ended,
                view: record.view.take(),
            });
            if ended {
                self.records.remove(&id);
            }
        }
        changes
    }

    /// Who answers for an address: the newest of the running mounts that take it.
    pub(super) fn answer(&self, address: &ActionAddress) -> Option<SendFn> {
        let running = self.records.values().rev().filter(|r| r.state == State::Running);
        let mut takes = running.flat_map(|r| &r.takes);
        takes.find(|(a, _)| a == address).map(|(_, send)| Arc::clone(send))
    }
}

/// One mount, from before its `build` until the last of it is dropped. That ends it, however it comes
/// about: the component is removed, its `build` is refused or panics.
pub(crate) struct Mount {
    id: MountId,
    key: String,
    actions: ActionRegistryHandle,
    host: To<SetView>,
}

impl Mount {
    pub(crate) fn begin(
        key: String,
        parent: Option<&Self>,
        actions: ActionRegistryHandle,
        host: To<SetView>,
    ) -> Arc<Self> {
        let id = actions.mounts().lock().begin(&key, parent.map(|p| p.id));
        Arc::new(Self { id, key, actions, host })
    }

    pub(crate) fn key(&self) -> &str {
        &self.key
    }

    /// Let the views of this mount send to an address, as soon as it runs and as long as it does.
    pub(crate) fn takes(&self, (address, send): (ActionAddress, SendFn)) {
        if let Some(record) = self.actions.mounts().lock().records.get_mut(&self.id) {
            record.takes.retain(|(a, _)| *a != address);
            record.takes.push((address, send));
        }
    }

    /// Only for a handler of the component: from the first view on, the mount runs.
    pub(crate) fn show(&self, view: View) {
        self.actions
            .mounts()
            .leave(|mounts| mounts.show(self.id, view), || self.call_host());
    }

    fn call_host(&self) {
        // Without a key this only calls. When the queue is full, what is in it calls as well, and when the
        // host is gone there is nobody to show anything.
        let _ = self.host.try_send(SetView::new(String::new(), View::default()));
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        let mut over = Vec::new();
        let end = |mounts: &mut Mounts| {
            if let Some(record) = mounts.records.get_mut(&self.id)
                && record.state == State::Running
            {
                over = std::mem::take(&mut record.takes);
            }
            mounts.end(self.id)
        };
        self.actions.mounts().leave(end, || self.call_host());
        self.actions.taken_back(over.into_iter().map(|(address, _)| address));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::text;

    fn change(id: MountId, view: Option<&str>) -> Change {
        Change {
            id,
            key: "root/a".to_owned(),
            ended: view.is_none(),
            view: view.map(text),
        }
    }

    #[test]
    fn a_mount_is_heard_of_from_its_first_view_to_its_end_and_leaves_no_record() {
        let mut mounts = Mounts::default();
        let id = mounts.begin("root/a", None);
        assert_eq!(mounts.take_changes(), []);
        assert!(mounts.show(id, text("one")));
        assert!(mounts.show(id, text("two")));
        assert_eq!(mounts.take_changes(), [change(id, Some("two"))]);
        assert_eq!(mounts.take_changes(), []);
        assert!(mounts.show(id, text("three")));
        assert!(mounts.end(id));
        assert!(!mounts.show(id, text("too late")));
        assert_eq!(mounts.take_changes(), [change(id, None)]);
        assert!(mounts.records.is_empty());
    }

    #[test]
    fn the_first_view_of_a_child_takes_along_what_is_above_it_and_nothing_else() {
        let mut mounts = Mounts::default();
        let root = mounts.begin("root", None);
        let parent = mounts.begin("root/a", Some(root));
        let beside = mounts.begin("root/b", Some(root));
        let child = mounts.begin("root/a/c", Some(parent));
        assert!(mounts.show(child, text("child")));
        let heard: Vec<_> = mounts.take_changes().into_iter().map(|c| (c.id, c.view)).collect();
        assert_eq!(heard, [(root, None), (parent, None), (child, Some(text("child")))]);
        assert_eq!(mounts.records[&beside].state, State::Building);
        // What has ended does not come back with a late view from below.
        mounts.end(parent);
        mounts.show(child, text("late"));
        assert_eq!(mounts.records[&parent].state, State::Ended);
    }

    #[test]
    fn a_mount_that_never_ran_leaves_nothing() {
        let mut mounts = Mounts::default();
        let id = mounts.begin("root/a", None);
        assert!(!mounts.end(id));
        assert_eq!(mounts.take_changes(), []);
        assert!(mounts.records.is_empty());
    }

    #[test]
    fn two_mounts_of_one_name_are_told_apart_when_the_cleanup_of_the_first_is_late() {
        let mut mounts = Mounts::default();
        let first = mounts.begin("root/a", None);
        mounts.show(first, text("first"));
        let second = mounts.begin("root/a", None);
        mounts.show(second, text("second"));
        assert_eq!(
            mounts.take_changes(),
            [change(first, Some("first")), change(second, Some("second"))]
        );
        assert!(mounts.end(first));
        mounts.show(second, text("again"));
        assert_eq!(
            mounts.take_changes(),
            [change(first, None), change(second, Some("again"))]
        );
    }
    #[test]
    fn no_record_stays_behind_however_a_mount_ends() {
        use crate::component::{ChildHandle, Component, Ui};
        use crate::host::{ActionRegistry, MycenaConfig, MycenaFace, MycenaPlugin};
        use crate::theme::Theme;
        use crate::{column, text};
        use funga_stroma::{In, Key, Message, Out, Plugin, Runtime, Setup, SetupError, State, To, Watch};
        use std::sync::Mutex;
        use std::time::{Duration, Instant};

        #[derive(Debug, Clone, PartialEq, Message)]
        #[message(name = "mounts/Ping@1", reply = ())]
        struct Ping(u32);

        #[derive(Debug, Clone, Default, PartialEq, State)]
        #[state(name = "mounts/Cnt@1")]
        struct Cnt(u32);

        struct Root<C>(C, MycenaFace, ActionRegistryHandle);
        impl<C: Component> Plugin for Root<C> {
            type Face = C::Face;
            fn build(self, _: Key, s: &mut Setup) -> Result<C::Face, SetupError> {
                let theme = s.state_with::<Theme>((), Theme::dark()).read_only();
                Ui::mount_root(self.0, &self.1, self.2, theme, s)
            }
        }

        struct Leaf;
        impl Component for Leaf {
            type Face = To<Ping>;
            fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Ping>, SetupError> {
                let cnt = ui.state::<Cnt>(s);
                let ping = ui.message::<Ping>(s);
                s.group(cnt).on(ping, |m: In<Ping>, c: &mut Cnt| c.0 += m.0);
                ui.view(
                    |c: Watch<Cnt>| Out(text(format!("leaf={}", c.0))),
                    (cnt.read_only(),),
                    s,
                );
                Ok(ping)
            }
        }

        struct ParentFail(bool);
        impl Component for ParentFail {
            type Face = ();
            fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
                let _ = ui.mount(Leaf, "c", s)?;
                if self.0 {
                    panic!("boom");
                }
                Err(SetupError::new("p", "refused", "none"))
            }
        }

        struct ParentHold(Arc<Mutex<Option<ChildHandle>>>);
        impl Component for ParentHold {
            type Face = To<Ping>;
            fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Ping>, SetupError> {
                let (h, m) = ui.mount_removable(Leaf, "c", s)?;
                *self.0.lock().unwrap() = Some(h);
                ui.static_view(column([text("p"), m.view()]));
                Ok(m.face)
            }
        }

        let rt = Runtime::stepped(1);
        let actions = ActionRegistry::new().into_shared();
        let cfg = MycenaConfig::headless(200.0, 200.0).with_actions(actions.clone());
        let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
        let settle = || {
            let _ = rt.advance_by(Duration::from_millis(50), 1_000_000);
        };
        let counts = || {
            let m = actions.mounts().lock();
            (m.records.len(), m.changed.len())
        };

        // 1. Refused build after mounting child, and panicking build after mounting child.
        assert!(rt.add(Root(ParentFail(false), face, actions.clone()), "app").is_err());
        settle();
        let after_settle_refused = counts();

        assert!(rt.add(Root(ParentFail(true), face, actions.clone()), "app").is_err());
        settle();
        let after_settle_panic = counts();

        // 2. Live parent + refused duplicate mount.
        let held = Arc::new(Mutex::new(None));
        let (p, ping) = rt
            .add(Root(ParentHold(Arc::clone(&held)), face, actions.clone()), "app")
            .unwrap();
        settle();
        let live_counts = counts();
        assert!(
            rt.add(
                Root(ParentHold(Arc::new(Mutex::new(None))), face, actions.clone()),
                "app2"
            )
            .is_err()
        );
        settle();
        let after_dup_counts = counts();

        // 3. Removal while an update is on its way + parent removed before child handle dropped.
        let _ = ping.try_send(Ping(1));
        p.remove();
        settle();
        let after_parent_remove = counts();
        drop(held.lock().unwrap().take());
        settle();
        let after_child_drop = counts();

        assert_eq!(after_settle_refused, (0, 0), "leaked after refused mount");
        assert_eq!(after_settle_panic, (0, 0), "leaked after panicking mount");
        assert_eq!(live_counts, (2, 0), "expected 2 live records");
        assert_eq!(after_dup_counts, (2, 0), "leaked after refused duplicate");
        assert_eq!(after_parent_remove, (0, 0), "leaked after parent removed before child");
        assert_eq!(after_child_drop, (0, 0), "leaked after child handle drop");

        // 4. Threaded: 200 rounds of concurrent updates + immediate remove + immediate remount.
        let rt_t = Runtime::builder().native_workers(4).build();
        let actions_t = ActionRegistry::new().into_shared();
        let cfg_t = MycenaConfig::headless(200.0, 200.0).with_actions(actions_t.clone());
        let (_, face_t) = rt_t.add(MycenaPlugin::new(cfg_t), "ui").unwrap();
        for _ in 0..200 {
            let held = Arc::new(Mutex::new(None));
            let (h, ping) = rt_t
                .add(Root(ParentHold(Arc::clone(&held)), face_t, actions_t.clone()), "app")
                .unwrap();
            let _ = ping.try_send(Ping(1));
            h.remove();
            drop(held.lock().unwrap().take());
        }
        let start = Instant::now();
        loop {
            let (rec, chg) = {
                let m = actions_t.mounts().lock();
                (m.records.len(), m.changed.len())
            };
            if rec == 0 && chg == 0 {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "threaded leaked records={rec}, changed={chg}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
