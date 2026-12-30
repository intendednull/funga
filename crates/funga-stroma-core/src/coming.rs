//! Ordinary sends wait only for their own member. Handoffs also cover nested children, so they can
//! wait at a transient slot while a server
//! may be coming: a plugin is being built, a `for_each_in` has yet to mount a child for a row that is in its
//! family, or the slot's module is between two instances. Everything else is `Gone`: never there, or removed.
//!
//! A row counts from the commit that puts it into the family until its child has been mounted, or could not be,
//! whatever the `for_each_in` has seen of it. Any row counts, not only the one with the wanted key: the child may
//! hold a `for_each_in` of its own, and that one the member. So asking for a key that does not exist is answered at
//! once when nothing is being mounted, and otherwise as soon as that is done.
//!
//! What was handed on to a member that is removed is `Gone`, also if the next one of that name is on its way: it was
//! meant for the first. What is handed on once the row is back waits for the next one, though the first may still be
//! there on its way out ([`System::make_way`]).
//!
//! A module's `for_each_in` counts for the module's own kinds (`name/..`) only, since a module can be paused for long.
//!
//! The order of steps matters here more than anywhere, so each has one rule. Whoever hands on queues first and then
//! settles; whoever ends serving stops first and then settles; whoever brings a server has it serve before it says
//! "dealt with", and what it was built from is committed before the build counts as over. Whoever judges asks first
//! who is coming, then who is there.
use crate::chan::request::{CallError, RoomWatch};
use crate::notify::Listener;
use crate::slot::{FamilyId, ScopeId, SlotCore};
use crate::system::{FamilyIdx, System};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

/// The row identifies a mount across a wait, even if the same key is removed and put again.
pub enum Member {
    Live(Arc<SlotCore>),
    Mounting(Weak<SlotCore>),
    Staged,
}

#[derive(Default)]
pub struct Coming {
    /// Plugins being built.
    building: HashSet<u64>,
    /// Every running `for_each_in`.
    mounters: HashMap<u64, Mounter>,
    /// Slots at which a request waits for a server that may be coming: looked at again when either changes.
    waiting: Vec<Weak<SlotCore>>,
    /// The scopes of children that are being removed.
    leaving: HashSet<ScopeId>,
}

struct Mounter {
    scope: Option<ScopeId>,
    fam: Arc<FamilyIdx>,
    /// The rows whose child has been mounted, or could not be; never one that was merely seen.
    dealt_with: HashSet<Vec<u8>>,
    /// The family's [`FamilyIdx::keys_seq`] when it was last gone through: unchanged, there is nothing left to mount.
    /// (Rows that only change their value do not move it, so a busy family is not walked for them.)
    done_at: Option<u64>,
    /// The module it belongs to.
    module: Option<Arc<str>>,
}
impl Mounter {
    fn owes(&self, key: &[u8]) -> bool {
        !self.dealt_with.contains(key) && self.fam.has_key(key)
    }
    fn owes_any(&self) -> bool {
        self.done_at != Some(self.fam.keys_seq()) && self.fam.keys.lock().keys().any(|k| !self.dealt_with.contains(k))
    }
    fn is_for(&self, kind: &str) -> bool {
        self.module
            .as_deref()
            .is_none_or(|m| kind.strip_prefix(m).is_some_and(|rest| rest.starts_with('/')))
    }
}

/// What a request is handed on to: `key` of the kind, in the family `fam`.
struct Target<'a> {
    kind: &'a str,
    fam: FamilyId,
    key: &'a [u8],
}

impl Coming {
    /// Whether a server for `t` may be coming. `staged`: whether the handler that asks is about to put the key
    /// into that family.
    fn expects(&self, t: &Target<'_>, staged: &dyn Fn(FamilyId) -> bool) -> bool {
        !self.building.is_empty()
            || self.mounters.values().filter(|m| m.is_for(t.kind)).any(|m| {
                // `for_every_key` follows the target's own family: a slot made for the request brings its server.
                ((m.fam.id == t.fam || staged(m.fam.id)) && !m.dealt_with.contains(t.key))
                    || m.owes(t.key)
                    || m.owes_any()
            })
    }
}

/// Held by a running `for_each_in`; dropped, it brings nobody any more. A module's is kept while it restarts.
pub struct MounterGuard {
    sys: System,
    id: u64,
    fam: Arc<FamilyIdx>,
}
impl MounterGuard {
    fn with(&self, f: impl FnOnce(&mut Mounter)) {
        if let Some(m) = self.sys.coming.lock().mounters.get_mut(&self.id) {
            f(m);
        }
    }
    /// How often rows were put into the family it follows or taken out.
    pub fn keys_seq(&self) -> u64 {
        self.fam.keys_seq()
    }
    /// About to go through the family. Only these keys have a child, or a row that may get one: whatever else was dealt
    /// with is forgotten, and if such a row comes again, so does a child.
    pub fn goes_through(&self, keys: &BTreeSet<Vec<u8>>) {
        self.with(|m| m.dealt_with.retain(|k| keys.contains(k)));
    }
    /// The child for `key` is about to be removed, since its row was not there. `None`: the row is there again, so the child
    /// stays. From here on, another row with this key means another child. Hold what this returns until it is removed.
    pub fn leaves(&self, key: &[u8], child: ScopeId) -> Option<LeavingGuard> {
        let mut coming = self.sys.coming.lock();
        let m = coming.mounters.get_mut(&self.id)?;
        if m.fam.has_key(key) {
            return None;
        }
        m.dealt_with.remove(key);
        coming.leaving.insert(child);
        self.sys.leaving.fetch_add(1, Ordering::SeqCst);
        Some(LeavingGuard {
            sys: self.sys.clone(),
            child,
        })
    }
    /// The child for `key` has been mounted, or could not be. (Not before its slots have their servers.)
    pub fn dealt_with(&self, key: &[u8]) {
        self.with(|m| {
            m.dealt_with.insert(key.to_vec());
        });
        self.sys.settle_waiting();
    }
    /// All of these at once, and the family gone through ([`Self::went_through`]).
    pub fn dealt_with_all(&self, keys: &[Vec<u8>], at: u64) {
        self.with(|m| {
            m.dealt_with.extend(keys.iter().cloned());
            m.done_at = Some(at);
        });
        self.sys.settle_waiting();
    }
    /// The family has been gone through; `at` is its [`Self::keys_seq`] from before its keys were read. What was removed
    /// from it before its child was mounted does not come any more.
    pub fn went_through(&self, at: u64) {
        self.with(|m| m.done_at = Some(at));
        self.sys.settle_waiting();
    }
}
impl Drop for MounterGuard {
    fn drop(&mut self) {
        self.sys.coming.lock().mounters.remove(&self.id);
        self.sys.settle_waiting();
    }
}

/// Held while a child is being removed.
pub struct LeavingGuard {
    sys: System,
    child: ScopeId,
}
impl Drop for LeavingGuard {
    fn drop(&mut self) {
        self.sys.coming.lock().leaving.remove(&self.child);
        self.sys.leaving.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Held while a plugin is built, and until what the build has written is committed.
pub struct BuildGuard {
    sys: System,
    id: u64,
}
impl Drop for BuildGuard {
    fn drop(&mut self) {
        self.sys.coming.lock().building.remove(&self.id);
        self.sys.settle_waiting();
    }
}

impl System {
    /// `module`: the name of the module it runs in, if it does.
    pub fn note_mounter(&self, fam: Arc<FamilyIdx>, module: Option<Arc<str>>) -> MounterGuard {
        self.note_mounter_in(fam, module, None)
    }

    pub fn note_mounter_in(
        &self,
        fam: Arc<FamilyIdx>,
        module: Option<Arc<str>>,
        scope: Option<ScopeId>,
    ) -> MounterGuard {
        let id = self.next_id();
        self.coming.lock().mounters.insert(
            id,
            Mounter {
                scope,
                fam: fam.clone(),
                dealt_with: HashSet::new(),
                done_at: None,
                module,
            },
        );
        MounterGuard {
            sys: self.clone(),
            id,
            fam,
        }
    }
    pub fn note_building(&self) -> BuildGuard {
        let id = self.next_id();
        self.coming.lock().building.insert(id);
        BuildGuard { sys: self.clone(), id }
    }

    /// The module `id` has no instance for a while (it is loaded, restarts, or waits for a permission) and will have one:
    /// its slots count as served. Said before its servers end.
    pub fn module_is_between(&self, id: u32) {
        self.modules_between.lock().insert(id);
    }
    /// It has an instance, or will not have one again (`slots`: its own). What nobody serves now, and nobody is about to,
    /// is settled.
    pub fn module_is_settled(&self, id: u32, slots: &[Arc<SlotCore>]) {
        if !self.modules_between.lock().remove(&id) {
            return;
        }
        for s in slots.iter().filter(|s| s.shape == "request") {
            self.settle_unserved(s);
        }
        self.settle_waiting();
    }

    /// Whether a request may be handed on to `key` of `kind`: it is `served`, or may be soon. `staged`: whether the
    /// handler itself is about to write `key` in a family.
    pub fn may_hand_on(
        &self,
        kind: &str,
        fam: FamilyId,
        key: &[u8],
        served: &dyn Fn() -> bool,
        staged: &dyn Fn(FamilyId) -> bool,
    ) -> Result<(), CallError> {
        if served() {
            return Ok(());
        }
        let coming = self.coming.lock();
        // First who is coming, then who is there: a child that has been mounted meanwhile was served before it was
        // noted as dealt with. The other way round, it is missed in both.
        if coming.expects(&Target { kind, fam, key }, staged) || served() {
            return Ok(());
        }
        Err(CallError::Gone("nobody serves this key".into()))
    }

    /// How many children of `for_each_in`s are being removed now.
    pub fn children_leaving(&self) -> usize {
        self.leaving.load(Ordering::SeqCst)
    }

    /// Before a request is handed on to `key` by name: if the member that has the name is on its way out and another is
    /// expected, it gives the name up, and the request waits for the other. (A native `for_each_in` can take a while to
    /// remove a child that is busy. A module removes its children in one step.)
    pub fn make_way(&self, kind: &str, fam: &FamilyIdx, key: &[u8], staged: &dyn Fn(FamilyId) -> bool) {
        if self.children_leaving() == 0 {
            return;
        }
        let coming = self.coming.lock();
        let Some(core) = self.lookup_ns(kind, &fam.ns, key) else {
            return;
        };
        let owner = *core.owner.lock();
        if coming.leaving.iter().any(|s| self.is_scope_descendant(owner, *s))
            && coming.expects(&Target { kind, fam: fam.id, key }, staged)
        {
            self.give_up_name(&core);
        }
    }

    /// Whether a `for_each_in` of the module `name` has yet to mount the child that serves `core`.
    pub fn module_brings(&self, name: &str, core: &SlotCore) -> bool {
        self.coming
            .lock()
            .mounters
            .values()
            .any(|m| m.module.as_deref() == Some(name) && (m.owes(&core.key) || m.owes_any()))
    }

    /// Look up a live family member (`!is_gone()`, not an unserved placeholder).
    pub fn lookup_live_ns(&self, kind: &str, ns: &[u8], key: &[u8]) -> Option<Arc<SlotCore>> {
        self.lookup_ns(kind, ns, key).filter(|c| c.is_live_member())
    }

    /// Look up a live member or decide whether one is coming. Checks who is coming before who is
    /// there so a concurrent mount cannot race into a spurious `Gone`.
    pub fn lookup_or_coming(
        &self,
        kind: &str,
        ns: &[u8],
        key: &[u8],
        staged: &dyn Fn(FamilyId) -> bool,
    ) -> Result<Member, CallError> {
        let coming = self.coming.lock();
        // A handoff may wait for nested mounts. Ordinary sends only wait for their
        // own key and a mounter in the setup that holds this request family.
        let family = self.lookup_family_scoped(kind, ns);
        let expected = coming.mounters.values().find_map(|m| {
            if !m.is_for(kind)
                || m.dealt_with.contains(key)
                || m.scope
                    .is_some_and(|scope| !family.as_ref().is_some_and(|f| f.holders.lock().contains(&scope)))
            {
                return None;
            }
            let row = m.fam.keys.lock().get(key).map(Arc::downgrade);
            row.map(Member::Mounting)
                .or_else(|| staged(m.fam.id).then_some(Member::Staged))
        });
        self.lookup_live_ns(kind, ns, key)
            .map(Member::Live)
            .or(expected)
            .ok_or_else(|| CallError::Gone("nobody serves this key".into()))
    }

    /// [`RoomWatch`] for a family member that is still coming: wakes a parked handler via
    /// `coming_changed` when the member appears or turns out not to come.
    pub fn coming_room_watch(&self, kind: Arc<str>, ns: Vec<u8>, key: Vec<u8>) -> Arc<dyn RoomWatch> {
        Arc::new(ComingRoomWatch {
            sys: self.clone(),
            kind,
            ns,
            key,
        })
    }

    /// See to what was handed on to `core` if `core` cannot serve it: it is answered, unless `core` is still there and
    /// somebody may be coming to serve it. Called after such a request was queued and after a server ended, so that
    /// one of the two sees the other. Unused transient `hand_on` placeholders are removed once settled.
    pub fn settle_unserved(&self, core: &Arc<SlotCore>) {
        let dead = core.dead_call_error();
        if dead.is_none() && !core.is_unserved() {
            return;
        }
        let fam = self
            .lookup_family_scoped(&core.kind, &core.family_ns)
            .map_or(0, |f| f.id);
        let mut coming = self.coming.lock();
        if dead.is_none() {
            let expected = coming.expects(
                &Target {
                    kind: &core.kind,
                    fam,
                    key: &core.key,
                },
                &|_| false,
            );
            // In this order, as in `may_hand_on`.
            if !core.is_unserved() {
                return;
            }
            if expected || core.has_reserved() {
                if !coming
                    .waiting
                    .iter()
                    .any(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(core)))
                {
                    coming.waiting.push(Arc::downgrade(core));
                }
                return;
            }
            if core.transient_placeholder.load(Ordering::SeqCst) && core.placeholder.load(Ordering::SeqCst) {
                let removed = {
                    let mut slots = self.slots.lock();
                    if core.transient_placeholder.load(Ordering::SeqCst)
                        && core.placeholder.load(Ordering::SeqCst)
                        && core.is_unserved()
                        && !core.has_reserved()
                        && slots
                            .get(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()))
                            .is_some_and(|s| Arc::ptr_eq(s, core))
                    {
                        slots.remove(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()));
                        true
                    } else {
                        false
                    }
                };
                if removed {
                    drop(coming);
                    self.finish_remove_slot(core, "nobody serves this key any more");
                    return;
                }
            }
        }
        // Decided here; answered without the lock. A mount that begins in between comes too late for these.
        let answer = core.mail().and_then(|mb| mb.take_handed_on());
        drop(coming);
        let why = dead.unwrap_or_else(|| CallError::Gone("nobody serves this key any more".into()));
        if let Some(answer) = answer {
            answer(why, self.rt.now());
        }
    }

    /// Listen before checking so a claim or failed mount cannot slip between the check and sleep.
    pub async fn wait_for_family_member(
        &self,
        kind: &str,
        ns: &[u8],
        key: &[u8],
        mut row: Option<Weak<SlotCore>>,
    ) -> Result<Arc<SlotCore>, CallError> {
        loop {
            let mut changed = self.coming_changed.listener();
            let member = self.lookup_or_coming(kind, ns, key, &|_| false)?;
            if row.as_ref().is_some_and(|r| r.upgrade().is_none_or(|c| c.is_gone())) {
                return Err(CallError::Gone("member removed while starting".into()));
            }
            match member {
                Member::Live(core) => return Ok(core),
                Member::Mounting(current) => {
                    row.get_or_insert(current);
                }
                Member::Staged => return Err(CallError::Full),
            }
            changed.changed().await;
        }
    }

    fn settle_waiting(&self) {
        let waiting = std::mem::take(&mut self.coming.lock().waiting);
        self.coming_changed.notify();
        for core in waiting.iter().filter_map(Weak::upgrade) {
            self.settle_unserved(&core);
        }
    }
}

struct ComingRoomWatch {
    sys: System,
    kind: Arc<str>,
    ns: Vec<u8>,
    key: Vec<u8>,
}

impl RoomWatch for ComingRoomWatch {
    fn room_for(&self, _sender: u64, _need: usize) -> Result<bool, CallError> {
        match self.sys.lookup_or_coming(&self.kind, &self.ns, &self.key, &|_| false) {
            Ok(Member::Live(_)) => Ok(true),
            Ok(_) => Ok(false),
            Err(e) => Err(e),
        }
    }
    fn held_by(&self, _sender: u64) -> usize {
        0
    }
    fn share(&self) -> usize {
        usize::MAX
    }
    fn space_listener(&self) -> Listener {
        self.sys.coming_changed.listener()
    }
    fn add_space_waiter(&self) {}
    fn remove_space_waiter(&self) {}
}
