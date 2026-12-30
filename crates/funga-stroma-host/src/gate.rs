//! The gate: the one place that answers "may this module do this to this slot, now?".
//!
//! What a module holds of a slot or a family ([`Handle`], [`FamilyHandle`], [`Watched`], [`Heard`], [`WatchedFamily`]) shows how it
//! is called and that it changed, and nothing of what is in it. The slot itself comes out only as an [`Open`], and the rows of a
//! family only with [`Rows`], and both are made here, by asking. What is delivered travels [`Sealed`] and takes an [`Open`] to
//! unseal. So a path that forgets to ask does not compile.
//!
//! Every question goes the same way ([`ModShared::ask`], and [`ModShared::looks`] where nothing is used yet):
//! 1. A module that was unloaded may do nothing, whatever a module loaded later under its name was granted.
//! 2. The name: kind, namespace and key have a longest length, and a private or scoped namespace is the module's own.
//! 3. What the module owns it may read and call. Who owns a slot is what the runtime says of the slot; only where nothing is
//!    there yet does the name decide (`<module>/..`).
//! 4. To write to it or serve it, the kind must also be the module's own or be granted for that.
//! 5. For everything else the grants decide, and count the use against the rate limit. What is exported openly has a grant of its
//!    own beside those that somebody made; it holds for the keys that the slot's owner opens at that moment
//!    ([`crate::module::ModRegistry::open_keys`]).
//! 6. A refusal is counted, recorded for the facts and says the same whether there is such a slot or not.
//!
//! What else may stand in the way (a size, a full queue, memory) is asked before a use is counted ([`ModShared::may`], then
//! [`ModShared::use_open`]). All that one batch of a module asks for is asked before any of it is done, and nothing is counted
//! for a batch that is refused.
//!
//! The ways to a slot, what reaches it, and where the question is asked. "At use" means again each time.
//!
//! | operation or trigger              | reaches              | asked                                                                  |
//! |-----------------------------------|----------------------|------------------------------------------------------------------------|
//! | `OpenSlot`, import                | slot by name         | at opening; not permitted: an inert slot, or the setup waits           |
//! | `OpenSlot`, own or private        | slot by name         | the name, the owner; the host makes a private namespace                |
//! | `OpenFamily`                      | family by name       | at opening; not permitted: an inert family, or the setup waits         |
//! | `OpenFamilyMember`                | slot of a family     | as `OpenSlot`                                                          |
//! | `RegisterWindow`                  | family, or a name    | each time it is evaluated; rows and bytes are bounded                  |
//! | `RegisterPattern`                 | names of instances   | by the grants                                                          |
//! | `SpawnActor`, output              | own slot, own family | at spawning: publish, emit or serve                                    |
//! | `SpawnActor`, per row of a family | rows and values      | for each row, at each delivery                                         |
//! | `Publish`, `FamilyPut`/`Remove`   | own slot, own family | at use, and when the handler ends                                      |
//! | `Emit`                            | own event            | at use, and when the handler ends                                      |
//! | `Send`                            | request slot         | at use, and when the handler ends                                      |
//! | `SendAsync` (handle, key, name)   | request slot         | at use, first of all, and when the handler ends                        |
//! | `Call`                            | request slot         | at use, and when the answer comes                                      |
//! | `FamilyRead` (all four)           | rows                 | at use: the family, or each row; the number of rows and of changes too |
//! | `SpawnTimer`, `NamedTimerArm`     | request slot, clock  | at arming, when the handler ends, and at firing                        |
//! | `Sleep`                           | clock                | at use, and when it ends; with the shortest delay                      |
//! | `RandomBytes`, clock in an entry  | service              | at use                                                                 |
//! | `RemoveSlot`                      | own slot             | at use                                                                 |
//! | `DeclareSendTarget`, its places   | request slot         | when places are taken                                                  |
//! | trigger: state, event             | value, event         | at delivery; what is refused stays sealed                              |
//! | trigger: request                  | message              | at delivery: serve                                                     |
//! | trigger: optional state           | value                | at delivery                                                            |
//! | trigger: family changed           | that a row changed   | at delivery, for each row that changed                                 |
//! | trigger: window                   | rows                 | at evaluation; counted when rows go out; woken by rows that it may see |
//! | inputs beside the trigger         | values               | at delivery                                                            |
//! | values in an entry's head         | values               | when the entry is made; counted once for it                            |
//! | the answer to a request           | message              | when it is given: serve                                                |
//! | instances of a pattern            | names                | by the grants                                                          |
//! | start, live change                | needs                | by the grants; `open` by its owner's word                              |
//! | swap                              | needs                | a trial that changes nothing                                           |
//! | raw probe (test hosts only)       | all of these         | as for each of them                                                    |
//!
//! What waits for the end of a handler, or for a time, carries what to ask then ([`Later`]): the slot and the direction, the
//! family, or the clock.
//!
//! A module that may see only some rows of a family counts the changes of those ([`crate::guest::Told`]). If the family had
//! more changes than it keeps since the module looked last, it is told to start afresh, whosever changes they were.
use crate::guest::{MAX_KEY_LEN, MAX_KIND_LEN};
use crate::module::{ModShared, RESERVED_SHARED_PREFIXES, check_export_kind_allowed, has_live_provider};
use crate::perm::{Dir, RowsHeld, Used};
use funga_stroma_core::account::cost;
use funga_stroma_core::chan::event::EventOverload;
use funga_stroma_core::erased::{Erased, ErasedEvent, ErasedRecv, ErasedReq, ErasedState, ErasedSub};
use funga_stroma_core::notify::{Listener, Notify};
use funga_stroma_core::slot::{SlotCore, Status, Visibility};
use funga_stroma_core::system::{
    FamilyIdx, MANAGED_FAMILY_NS_TAG, PRIVATE_SLOT_NS_TAG, SCOPED_MSG_NS_TAG, private_module_ns,
};
use funga_stroma_core::{Bytes, CallError, Refusal, RefusalReason};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) fn shape_dir(shape: &str) -> Dir {
    match shape {
        "state" | "family" => Dir::Read,
        "event" => Dir::Subscribe,
        _ => Dir::Call,
    }
}

pub(crate) fn write_dir(shape: &str) -> Dir {
    match shape {
        "state" | "family" => Dir::Publish,
        "event" => Dir::Emit,
        _ => Dir::Serve,
    }
}

/// How much of a family its owner exports openly.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Opens {
    Nothing,
    /// Some keys, and others not, or not all that may come.
    Some,
    All,
}

fn shape_of(dir: Dir) -> &'static str {
    match dir {
        Dir::Publish => "state",
        Dir::Emit => "event",
        _ => "request",
    }
}

/// At most `max` bytes of `s`, cut between two characters.
pub(crate) fn cut(s: &str, max: usize) -> &str {
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s.get(..end).unwrap_or("")
}

/// What is asked about. `core`: the slot, if the asker has it at hand.
#[derive(Clone, Copy)]
pub(crate) struct Place<'a> {
    pub(crate) kind: &'a str,
    pub(crate) ns: &'a [u8],
    pub(crate) key: &'a [u8],
    pub(crate) core: Option<&'a SlotCore>,
}

impl<'a> Place<'a> {
    pub(crate) fn of(core: &'a SlotCore) -> Self {
        Self {
            kind: &core.kind,
            ns: &core.family_ns,
            key: &core.key,
            core: Some(core),
        }
    }
    pub(crate) fn named(kind: &'a str, ns: &'a [u8], key: &'a [u8]) -> Self {
        Self {
            kind,
            ns,
            key,
            core: None,
        }
    }
}

/// A slot that the module was allowed to use, in the direction it asked for. Used at once, never kept.
#[derive(Clone)]
pub(crate) struct Open {
    core: Arc<SlotCore>,
    erased: Erased,
}

impl Open {
    pub(crate) fn core(&self) -> &Arc<SlotCore> {
        &self.core
    }
    /// To ask again, when what is done with the slot now becomes real.
    pub(crate) fn later(&self, dir: Dir) -> Later {
        Later::Slot(self.core.clone(), dir)
    }
    pub(crate) fn state(&self) -> Option<&Arc<dyn ErasedState>> {
        match &self.erased {
            Erased::State(s) => Some(s),
            _ => None,
        }
    }
    pub(crate) fn event(&self) -> Option<&Arc<dyn ErasedEvent>> {
        match &self.erased {
            Erased::Event(e) => Some(e),
            _ => None,
        }
    }
    pub(crate) fn req(&self) -> Option<&Arc<dyn ErasedReq>> {
        match &self.erased {
            Erased::Req(r) => Some(r),
            _ => None,
        }
    }
}

/// Something on its way to the module.
pub(crate) struct Sealed<T>(T);

impl<T> Sealed<T> {
    pub(crate) fn unseal(self, _: &Open) -> T {
        self.0
    }
}

/// A state whose changes wake a handler. Its values come sealed.
#[derive(Clone)]
pub(crate) struct Watched(Arc<dyn ErasedState>);

impl Watched {
    pub(crate) fn version(&self) -> Option<u64> {
        self.0.meta().map(|m| m.version)
    }
    pub(crate) fn order_seq(&self) -> u64 {
        self.0.order_seq()
    }
    pub(crate) fn notifier(&self) -> Arc<Notify> {
        self.0.notifier()
    }
    pub(crate) fn latest(&self) -> Option<(u64, Sealed<Bytes>)> {
        self.0.latest().map(|(m, b)| (m.version, Sealed(b)))
    }
    pub(crate) fn count_order(&self, on: bool) {
        if on {
            self.0.add_order_seq_watcher();
        } else {
            self.0.remove_order_seq_watcher();
        }
    }
}

/// A subscription to an event.
pub(crate) struct Heard(Box<dyn ErasedSub>);

pub(crate) enum HeardItem {
    Event(Sealed<Bytes>),
    Missed(u64),
}

impl Heard {
    pub(crate) fn try_recv(&mut self) -> Option<HeardItem> {
        Some(match self.0.try_recv()? {
            ErasedRecv::Event(b, _) => HeardItem::Event(Sealed(b)),
            ErasedRecv::Missed(n) => HeardItem::Missed(n),
        })
    }
    pub(crate) fn notifier(&self) -> Arc<Notify> {
        self.0.notifier()
    }
    pub(crate) fn attach_order_seq(&self, seq: Arc<AtomicU64>) {
        self.0.attach_order_seq(seq);
    }
    pub(crate) fn peek_order_seq(&self) -> Option<u64> {
        self.0.peek_order_seq()
    }
}

/// What a module holds of a slot.
#[derive(Clone)]
pub(crate) struct Handle {
    core: Arc<SlotCore>,
    erased: Erased,
    /// The module declared the slot: it may write to it or serve it, if the gate agrees.
    declared: bool,
    /// The slot is one that nobody else knows of, in place of the one that the module may not reach.
    inert: bool,
    /// The shape that the module takes the kind to have.
    pub(crate) shape_fp: u64,
    /// Effective concrete kind in `System` (after `LoadOpts::bind_import` remapping).
    pub(crate) kind: String,
    /// Declared kind requested by the guest (the guest does not see rebound target names).
    pub(crate) declared_kind: String,
    pub(crate) shape: &'static str,
    pub(crate) charge: i64,
    pub(crate) last_pushed_ver: u64,
    pub(crate) last_pushed_status_ver: u64,
    pub(crate) last_pushed_revoked: bool,
    pub(crate) last_pushed_granted: bool,
}

pub(crate) struct NewHandle {
    pub(crate) core: Arc<SlotCore>,
    pub(crate) declared: bool,
    pub(crate) inert: bool,
    pub(crate) shape_fp: u64,
    pub(crate) kind: String,
    pub(crate) declared_kind: String,
    pub(crate) status_ver: u64,
}

impl Handle {
    pub(crate) fn new(m: &ModShared, n: NewHandle) -> Result<Self, CallError> {
        let Some(erased) = m.sys.erased(&n.core) else {
            return Err(CallError::Failed("slot erased channel missing".into()));
        };
        if !n.inert
            && let Erased::Req(r) = &erased
        {
            crate::module::install_charge(&m.registry, r);
        }
        Ok(Self {
            shape: n.core.shape,
            core: n.core,
            erased,
            declared: n.declared,
            inert: n.inert,
            shape_fp: n.shape_fp,
            kind: n.kind,
            declared_kind: n.declared_kind,
            charge: 0,
            last_pushed_ver: 0,
            last_pushed_status_ver: n.status_ver,
            last_pushed_revoked: false,
            last_pushed_granted: true,
        })
    }
    /// Another slot of the same name.
    pub(crate) fn rebind(&mut self, m: &ModShared, core: Arc<SlotCore>) -> Result<(), CallError> {
        let new = Self::new(
            m,
            NewHandle {
                core,
                declared: self.declared,
                inert: false,
                shape_fp: self.shape_fp,
                kind: std::mem::take(&mut self.kind),
                declared_kind: std::mem::take(&mut self.declared_kind),
                status_ver: 0,
            },
        )?;
        let old = std::mem::replace(self, new);
        self.charge = old.charge;
        self.last_pushed_granted = old.last_pushed_granted;
        self.last_pushed_revoked = old.last_pushed_revoked;
        Ok(())
    }
    pub(crate) fn declared(&self) -> bool {
        self.declared
    }
    pub(crate) fn disown(&mut self) {
        self.declared = false;
    }
    pub(crate) fn is_inert(&self) -> bool {
        self.inert
    }
    pub(crate) fn id(&self) -> u64 {
        self.core.id
    }
    pub(crate) fn key(&self) -> &[u8] {
        &self.core.key
    }
    pub(crate) fn ns(&self) -> &[u8] {
        &self.core.family_ns
    }
    pub(crate) fn label(&self) -> String {
        self.core.label()
    }
    pub(crate) fn is_gone(&self) -> bool {
        self.core.is_gone()
    }
    pub(crate) fn status(&self) -> Status {
        self.core.status()
    }
    pub(crate) fn status_ver(&self) -> u64 {
        self.core.status_ver()
    }
    pub(crate) fn version(&self) -> Option<u64> {
        match &self.erased {
            Erased::State(s) => s.meta().map(|m| m.version),
            _ => None,
        }
    }
    pub(crate) fn is_state(&self) -> bool {
        matches!(self.erased, Erased::State(_))
    }
    pub(crate) fn watch(&self) -> Option<Watched> {
        match &self.erased {
            Erased::State(s) => Some(Watched(s.clone())),
            _ => None,
        }
    }
    pub(crate) fn hear(&self, m: &ModShared) -> Option<Heard> {
        match &self.erased {
            Erased::Event(e) => Some(Heard(e.subscribe(
                256,
                EventOverload::DropOldest,
                Some(m.account.clone()),
                cost::EVENT_ITEM as usize,
            ))),
            _ => None,
        }
    }
    pub(crate) fn exported(&self) -> bool {
        self.core.visibility() == Visibility::Exported
    }
    /// Takes the slot away, if it is the module's to take away.
    pub(crate) fn remove(&self, m: &ModShared, why: &str) -> bool {
        let own = self.declared && m.owns(&self.core);
        if own {
            m.sys.remove_slot(&self.core, why);
        }
        own
    }
    pub(crate) fn max_places(&self) -> u32 {
        match &self.erased {
            Erased::Req(r) => r.max_sender_places().max(4) as u32,
            _ => 16,
        }
    }
    pub(crate) fn note_refused_full(&self) {
        if let Erased::Req(r) = &self.erased {
            r.note_refused_full();
        }
    }
    /// Told when another slot takes the name of this one, if somebody else exports it.
    pub(crate) fn reborn(&self, m: &ModShared) -> Option<Listener> {
        (!self.declared && self.core.visibility() == Visibility::Exported).then(|| {
            m.sys
                .slot_rebirth_notify(&self.kind, &self.core.family_ns, &self.core.key)
                .listener_from(0)
        })
    }
    pub(crate) fn note_decode_failure(&self, m: &ModShared, why: &str, forward: bool) {
        m.sys
            .record_decode_failure_for_reader(&self.core, why, Some(m.name.as_str()), forward);
    }
}

/// What a module holds of a family.
#[derive(Clone)]
pub(crate) struct FamilyHandle {
    fam: Arc<FamilyIdx>,
    pub(crate) declared_kind: String,
    /// The module declared the family: it may write to it, if the gate agrees.
    pub(crate) writable: bool,
    pub(crate) inert: bool,
    pub(crate) shape_fp: u64,
    pub(crate) is_msg_family: bool,
    pub(crate) charge: i64,
}

impl FamilyHandle {
    pub(crate) fn new(
        fam: Arc<FamilyIdx>,
        declared_kind: String,
        writable: bool,
        inert: bool,
        shape_fp: u64,
        is_msg_family: bool,
        charge: i64,
    ) -> Self {
        Self {
            fam,
            declared_kind,
            writable,
            inert,
            shape_fp,
            is_msg_family,
            charge,
        }
    }
    pub(crate) fn rebind(&mut self, fam: Arc<FamilyIdx>) {
        self.fam = fam;
        self.inert = false;
    }
    pub(crate) fn id(&self) -> u64 {
        self.fam.id
    }
    pub(crate) fn kind(&self) -> &str {
        &self.fam.kind
    }
    pub(crate) fn ns(&self) -> &[u8] {
        &self.fam.ns
    }
    pub(crate) fn dir(&self) -> Dir {
        if self.is_msg_family { Dir::Call } else { Dir::Read }
    }
    pub(crate) fn write_dir(&self) -> Dir {
        if self.is_msg_family { Dir::Serve } else { Dir::Publish }
    }
    pub(crate) fn watch(&self) -> WatchedFamily {
        WatchedFamily(self.fam.clone())
    }
    /// For counting who holds it, and for letting it go.
    pub(crate) fn release(&self, m: &ModShared, disown: bool) {
        if disown {
            m.sys.prune_owned_family(&self.fam, m.scope);
        }
    }
    pub(crate) fn let_go(&self, m: &ModShared) {
        m.sys.release_family(&self.fam, m.scope);
    }
}

/// A family whose changes wake a handler.
#[derive(Clone)]
pub(crate) struct WatchedFamily(Arc<FamilyIdx>);

impl WatchedFamily {
    pub(crate) fn id(&self) -> u64 {
        self.0.id
    }
    pub(crate) fn subscribe_range(&self) -> funga_stroma_core::FamilyRangeSub {
        self.0.subscribe_range()
    }
    pub(crate) fn changes(&self) -> Listener {
        self.0.change_notify.listener_from(0)
    }
    pub(crate) fn keys_change(&self) -> Listener {
        self.0.notify.listener_from(0)
    }
    pub(crate) fn seq(&self) -> u64 {
        self.0.current_change_seq()
    }
    pub(crate) fn mounter(&self, m: &ModShared, targets: Vec<u64>) -> Arc<funga_stroma_core::coming::MounterGuard> {
        m.note_mounter(self.0.clone(), targets)
    }
    /// The change count now, and whether a row that `m` may see changed since `seen`.
    pub(crate) fn changed(&self, m: &Arc<ModShared>, seen: u64) -> (u64, bool) {
        let now = self.seq();
        if now == seen {
            return (now, false);
        }
        let Some(rows) = m.rows(&self.0, Dir::Read) else {
            return (now, false);
        };
        // First look, or a reader of all of it.
        if rows.all || seen >= u64::MAX - 1 {
            return (now, true);
        }
        let (_, missed, changes) = self.0.changes_since_raw(seen, 1024);
        let core = |k: &[u8]| self.0.keys.lock().get(k).cloned();
        (
            now,
            missed || changes.len() >= 1024 || changes.iter().any(|(_, _, k)| rows.sees(k, core(k).as_deref())),
        )
    }
}

/// Which rows of a family the module may have. It comes with the family, and whoever has the family asks it for each row.
pub(crate) struct Rows {
    m: Arc<ModShared>,
    kind: Arc<str>,
    dir: Dir,
    /// The family is the module's; if somebody else has a slot in it, that one is not.
    own: bool,
    /// Every row.
    all: bool,
    /// The module's own rows in its own family, if not all are.
    mine: HashSet<Vec<u8>>,
    /// The rows that are exported openly, if not all are and the module has what is open.
    open: HashSet<Vec<u8>>,
    /// Every row is the module's: nothing is counted.
    free: bool,
}

impl Rows {
    pub(crate) fn all(&self) -> bool {
        self.all
    }
    /// Looks only.
    pub(crate) fn sees(&self, key: &[u8], core: Option<&SlotCore>) -> bool {
        self.all
            || core.is_some_and(|c| self.m.owns(c) || (self.own && c.placeholder.load(Ordering::SeqCst)))
            || self.mine.contains(key)
            || self.open.contains(key)
            || self.m.grants.has_key_alone(&self.m.name, &self.kind, key, self.dir)
    }
    /// Asks for one row of many, and counts it if it is there to have.
    pub(crate) fn take(&self, key: &[u8], now_ns: u64) -> Result<bool, Refusal> {
        if self.all || self.mine.contains(key) {
            return Ok(true);
        }
        let scope = (self.m.name.clone(), self.kind.to_string(), self.dir);
        if self.m.grants.try_allow_key_in_scan(&scope, key, now_ns)? {
            return Ok(true);
        }
        let open = self.open.contains(key);
        if open {
            self.admit_open(now_ns).map_err(|h| h.refusal)?;
        }
        Ok(open)
    }
    /// One reading of what is open: it has one limit, as the kind has.
    fn admit_open(&self, now_ns: u64) -> Result<(), Box<RowsHeld>> {
        self.m
            .grants
            .admit_rows(&self.m.name, &self.kind, self.dir, None, now_ns)
    }
    /// Whether the module has this row by a grant, so that each reading counts.
    pub(crate) fn counts(&self, key: &[u8]) -> bool {
        self.all || !self.mine.contains(key)
    }
    /// Something about all that the module may see is told to it: how many rows, how many changes, or that there are none.
    /// It counts as one reading of each row that was granted, there or not.
    pub(crate) fn ask_whole(&self) -> Result<(), Refusal> {
        if self.all {
            return Ok(());
        }
        let keys = self.m.grants.granted_keys(&self.m.name, &self.kind, self.dir);
        let keys: Vec<&[u8]> = keys.iter().chain(&self.open).map(Vec::as_slice).collect();
        self.admit(&keys).map_err(|h| h.refusal)
    }
    /// Changes when one of the rows that the module may see does, and only then. For a reader of some rows.
    pub(crate) fn versions(&self, fam: &FamilyIdx) -> u64 {
        let granted = self.m.grants.granted_keys(&self.m.name, &self.kind, self.dir);
        let mut keys: Vec<&Vec<u8>> = self.mine.iter().chain(&self.open).chain(&granted).collect();
        keys.sort_unstable();
        keys.dedup();
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for (i, key) in keys.into_iter().enumerate() {
            let core = fam.keys.lock().get(key).filter(|c| !c.is_gone()).cloned();
            let version = core.as_ref().and_then(|c| match self.m.sys.erased(c)? {
                Erased::State(s) => s.meta().map(|m| m.version),
                _ => None,
            });
            for word in [i as u64, core.map_or(0, |c| c.id), version.map_or(0, |v| v + 1)] {
                h ^= word;
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h
    }
    /// All of these rows go to the module now, and are counted, or none. The caller has left out what the module may not see.
    pub(crate) fn admit(&self, keys: &[&[u8]]) -> Result<(), Box<RowsHeld>> {
        if self.free {
            return Ok(());
        }
        let now = self.m.sys.rt.now().0;
        let grants = &self.m.grants;
        let admitted = if self.all {
            self.admit_open(now)
        } else {
            // What it sees without a grant is its own.
            let not_mine = keys.iter().copied().filter(|k| !self.mine.contains(*k));
            let granted = |k: &&[u8]| grants.has_key_alone(&self.m.name, &self.kind, k, self.dir);
            let (granted, others): (Vec<&[u8]>, Vec<&[u8]>) = not_mine.partition(granted);
            let open = others.iter().any(|k| self.open.contains(*k));
            let of_open = if open { self.admit_open(now) } else { Ok(()) };
            of_open.and_then(|()| grants.admit_rows(&self.m.name, &self.kind, self.dir, Some(&granted), now))
        };
        admitted.inspect_err(|h| {
            self.m.record_perm_refusal(&h.refusal);
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
        })
    }
}

/// What a name leads to, for somebody who may ask.
pub(crate) enum Look {
    Refused,
    Absent,
    There {
        id: u64,
        foreign: bool,
        ns: Vec<u8>,
        watched: Watched,
    },
}

impl ModShared {
    /// Whether the slot is the module's.
    pub(crate) fn owns(&self, core: &SlotCore) -> bool {
        core.module() == Some(self.id) && !core.placeholder.load(Ordering::SeqCst)
    }

    /// `<module>/..`, for a kind of which nothing is there yet.
    pub(crate) fn name_is_own(&self, kind: &str) -> bool {
        kind.split_once('/')
            .is_some_and(|(p, _)| p == self.name && !RESERVED_SHARED_PREFIXES.contains(&p))
    }

    /// Whether what is there under `kind`, if anything is, belongs to the module, and else whether the name does.
    fn owns_name(&self, p: &Place<'_>) -> bool {
        let live = |c: &SlotCore| !c.is_gone() && !c.placeholder.load(Ordering::SeqCst);
        if let Some(c) = p.core
            && live(c)
        {
            return self.owns(c);
        }
        if !self.name_is_own(p.kind) {
            return false;
        }
        match self.sys.lookup_ns(p.kind, p.ns, p.key) {
            Some(c) if live(&c) => self.owns(&c),
            _ => self.owns_family_named(p.kind, p.ns),
        }
    }

    fn owns_family_named(&self, kind: &str, ns: &[u8]) -> bool {
        self.name_is_own(kind)
            && match self.sys.lookup_family_scoped(kind, ns) {
                Some(f) => self.owns_family(&f),
                None => true,
            }
    }

    pub(crate) fn owns_family_of(&self, fe: &FamilyHandle) -> bool {
        self.owns_family(&fe.fam)
    }

    fn owns_family(&self, fam: &FamilyIdx) -> bool {
        let owner = *fam.owner_scope.lock();
        match owner {
            Some(scope) => self.sys.scope_module(scope) == Some(self.id),
            // Slots that are opened one by one: each has its owner, and the name says whose the others will be.
            None => self.name_is_own(&fam.kind),
        }
    }

    /// Whether somebody else has a slot in this family.
    fn is_shared(&self, fam: &FamilyIdx) -> bool {
        fam.owner_scope.lock().is_none()
            && fam
                .keys
                .lock()
                .values()
                .any(|c| !c.is_gone() && !c.placeholder.load(Ordering::SeqCst) && !self.owns(c))
    }

    /// The rows of which `which` holds. It is asked with no lock held.
    fn rows_that(fam: &FamilyIdx, which: impl Fn(&SlotCore) -> bool) -> HashSet<Vec<u8>> {
        let rows: Vec<_> = fam.keys.lock().iter().map(|(k, c)| (k.clone(), c.clone())).collect();
        rows.into_iter().filter(|(_, c)| which(c)).map(|(k, _)| k).collect()
    }

    /// The namespace of the module's private slots: the host's, with what the module sends to tell its own apart.
    pub(crate) fn private_ns(&self, sent: &[u8]) -> Vec<u8> {
        let own = private_module_ns(self.id);
        if sent.is_empty() || sent.starts_with(&own) {
            return if sent.is_empty() { own } else { sent.to_vec() };
        }
        let mut ns = own;
        ns.extend_from_slice(sent);
        ns
    }

    fn check_name(&self, kind: &str, ns: &[u8], key: &[u8], dir: Dir) -> Result<(), Refusal> {
        let refuse = |why: &str| {
            Err(Refusal::new(
                cut(kind, MAX_KIND_LEN),
                dir.name(),
                RefusalReason::NotOwner,
                why,
            ))
        };
        if kind.len() > MAX_KIND_LEN || ns.len() > MAX_KEY_LEN || key.len() > MAX_KEY_LEN {
            return refuse("the name is too long");
        }
        let own = self.name.as_bytes();
        match ns.split_first() {
            None | Some((&MANAGED_FAMILY_NS_TAG, _)) => Ok(()),
            Some((&PRIVATE_SLOT_NS_TAG, _)) if ns.starts_with(&private_module_ns(self.id)) => Ok(()),
            Some((&SCOPED_MSG_NS_TAG, tail))
                if tail
                    .strip_prefix(own)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with(b":")) =>
            {
                Ok(())
            }
            Some((&(PRIVATE_SLOT_NS_TAG | SCOPED_MSG_NS_TAG), _)) => refuse("the namespace belongs to another module"),
            Some(_) => refuse("unknown namespace"),
        }
    }

    /// Whether the owner of the slot (or of the place, if there is no slot at hand) exports it openly, or nobody owns it yet.
    fn still_open(&self, p: &Place<'_>) -> bool {
        let opens = |owner: Option<u32>| owner.is_some_and(|id| self.registry.open_keys(id, p.kind).has(p.key));
        match p.core {
            Some(c) if !c.is_gone() && !c.placeholder.load(Ordering::SeqCst) => opens(c.module()),
            _ => self.owners_there(p.kind, p.ns).into_iter().all(opens),
        }
    }

    /// The same of a family: how much of it is open, whichever rows it has just now.
    fn family_opens(&self, kind: &str, ns: &[u8]) -> Opens {
        let owners = self.owners_there(kind, ns).into_iter();
        let keys = owners.map(|o| o.map(|id| self.registry.open_keys(id, kind)).unwrap_or_default());
        let keys: Vec<_> = keys.collect();
        if keys.iter().all(|k| k.has_all()) {
            Opens::All
        } else if keys.iter().all(|k| k.has_none()) {
            Opens::Nothing
        } else {
            Opens::Some
        }
    }

    /// Whether the module has something of the family because it is open.
    fn has_open_of(&self, kind: &str, ns: &[u8], dir: Dir) -> Opens {
        if self.grants.has_open(&self.name, kind, dir) {
            self.family_opens(kind, ns)
        } else {
            Opens::Nothing
        }
    }

    /// Who owns what is there: modules by their number, `None` for the program itself.
    fn owners_there(&self, kind: &str, ns: &[u8]) -> HashSet<Option<u32>> {
        let fam = self.sys.lookup_family_scoped(kind, ns);
        match fam.and_then(|f| *f.owner_scope.lock()) {
            Some(scope) => HashSet::from([self.sys.scope_module(scope)]),
            None => self.sys.owners_of_kind(kind),
        }
    }

    /// The answer where grants are not needed for it, or do not help.
    fn by_right(&self, p: &Place<'_>, dir: Dir) -> Option<Result<(), Refusal>> {
        if self.ended.load(Ordering::Acquire) {
            return Some(Err(Refusal::new(
                cut(p.kind, MAX_KIND_LEN),
                dir.name(),
                RefusalReason::Revoked,
                "the module was unloaded",
            )));
        }
        if let Err(r) = self.check_name(p.kind, p.ns, p.key, dir) {
            return Some(Err(r));
        }
        match dir {
            Dir::Read | Dir::Subscribe | Dir::Call => {
                if self.owns_name(p) {
                    return Some(Ok(()));
                }
                None
            }
            Dir::Publish | Dir::Emit | Dir::Serve => {
                if p.core.is_none_or(|c| !self.owns(c)) {
                    return Some(Err(Refusal::new(
                        p.kind,
                        dir.name(),
                        RefusalReason::NotOwner,
                        "the slot belongs to another module",
                    )));
                }
                Some(self.may_write_kind(p.kind, p.ns, dir))
            }
            Dir::Service => None,
        }
    }

    fn may_write_kind(&self, kind: &str, ns: &[u8], dir: Dir) -> Result<(), Refusal> {
        if ns.first() == Some(&PRIVATE_SLOT_NS_TAG) || self.name_is_own(kind) {
            return Ok(());
        }
        check_export_kind_allowed(&self.grants, &self.name, kind, shape_of(dir)).map_err(|mut r| {
            if self.grants.was_revoked_key(&self.name, kind, &[], dir) {
                r.reason = RefusalReason::Revoked;
            }
            r
        })
    }

    fn refused(&self, p: &Place<'_>, mut r: Refusal) -> Refusal {
        self.sys
            .enrich_refusal_with_exports(&self.name, &mut r, p.kind, (!p.key.is_empty()).then_some(p.key));
        self.record_perm_refusal(&r);
        self.health.face_denials.fetch_add(1, Ordering::Relaxed);
        r
    }

    /// The gate. May the module do this now? It does it, if so: the use is counted, and a refusal recorded. What was counted can
    /// be taken back, if the module does it not after all ([`crate::perm::Grants::take_back`]).
    pub(crate) fn ask(&self, p: &Place<'_>, dir: Dir) -> Result<Option<Used>, Refusal> {
        let res = self.by_right(p, dir).map_or_else(
            || {
                let now = self.sys.rt.now().0;
                let open = || self.still_open(p);
                self.grants.use_key(&self.name, p.kind, p.key, dir, now, open)
            },
            |res| res.map(|()| None),
        );
        res.map_err(|r| self.refused(p, r))
    }

    /// The same without counting, for asking about the rest before: whoever goes on calls [`Self::ask`] last.
    pub(crate) fn may(&self, p: &Place<'_>, dir: Dir) -> Result<(), Refusal> {
        if self.looks(p, dir) {
            return Ok(());
        }
        Err(self.refusal_of(p, dir))
    }

    fn not_open(&self, kind: &str, dir: Dir) -> Refusal {
        self.grants.note_denial();
        Refusal::new(
            kind,
            dir.name(),
            RefusalReason::NoGrant,
            format!(
                "grant `{}` permission on `{kind}` to module `{}`",
                dir.name(),
                self.name
            ),
        )
    }

    /// The same question where nothing is used yet: counts and records nothing.
    pub(crate) fn looks(&self, p: &Place<'_>, dir: Dir) -> bool {
        match self.by_right(p, dir) {
            Some(res) => res.is_ok(),
            None => {
                let g = &self.grants;
                !g.enforce.load(Ordering::Relaxed)
                    || g.has_whole(&self.name, p.kind, dir)
                    || g.has_key_alone(&self.name, p.kind, p.key, dir)
                    || (g.has_open(&self.name, p.kind, dir) && self.still_open(p))
            }
        }
    }

    /// The handle's slot, for reading, hearing or calling it.
    pub(crate) fn ask_handle(&self, hd: &Handle, dir: Dir) -> Result<Open, Refusal> {
        self.by_handle(hd, dir, Self::ask).map(|(open, _)| open)
    }

    /// The same, for whoever may have to take the use back.
    pub(crate) fn use_handle(&self, hd: &Handle, dir: Dir) -> Result<Option<Used>, Refusal> {
        self.by_handle(hd, dir, Self::ask).map(|(_, used)| used)
    }

    /// The same, without counting it yet ([`Self::use_open`]).
    pub(crate) fn may_handle(&self, hd: &Handle, dir: Dir) -> Result<Open, Refusal> {
        self.by_handle(hd, dir, Self::may).map(|(open, ())| open)
    }

    /// Count the use of what [`Self::may`] let through, now that nothing else is in its way.
    pub(crate) fn use_open(&self, open: &Open, dir: Dir) -> Result<Option<Used>, CallError> {
        self.ask(&Place::of(&open.core), dir).map_err(CallError::Refused)
    }

    fn by_handle<T>(
        &self,
        hd: &Handle,
        dir: Dir,
        ask: impl FnOnce(&Self, &Place<'_>, Dir) -> Result<T, Refusal>,
    ) -> Result<(Open, T), Refusal> {
        let p = Place {
            kind: &hd.kind,
            ..Place::of(&hd.core)
        };
        let writes = matches!(dir, Dir::Publish | Dir::Emit | Dir::Serve);
        let res = if writes && !hd.declared {
            let r = Refusal::new(
                p.kind,
                dir.name(),
                RefusalReason::NotOwner,
                "the handle was opened for reading or calling, not declared",
            );
            Err(self.refused(&p, r))
        } else {
            ask(self, &p, dir)
        };
        res.map(|t| (hd.opened(), t)).map_err(|mut r| {
            r.target.clone_from(&hd.declared_kind);
            r
        })
    }

    pub(crate) fn look_handle(&self, hd: &Handle, dir: Dir) -> Option<Open> {
        let p = Place {
            kind: &hd.kind,
            ..Place::of(&hd.core)
        };
        let writes = matches!(dir, Dir::Publish | Dir::Emit | Dir::Serve);
        ((!writes || hd.declared) && self.looks(&p, dir)).then(|| hd.opened())
    }

    pub(crate) fn ask_core(&self, core: &Arc<SlotCore>, dir: Dir) -> Result<Open, CallError> {
        self.ask(&Place::of(core), dir).map_err(CallError::Refused)?;
        let erased = self.sys.erased(core).ok_or(CallError::InvalidHandle)?;
        Ok(Open {
            core: core.clone(),
            erased,
        })
    }

    pub(crate) fn look_core(&self, core: &Arc<SlotCore>, dir: Dir) -> Option<Open> {
        let erased = self.looks(&Place::of(core), dir).then(|| self.sys.erased(core))??;
        Some(Open {
            core: core.clone(),
            erased,
        })
    }

    /// The slot of that name, not counted yet ([`Self::use_open`]). Whether there is one is said only to who may use it.
    pub(crate) fn may_named(&self, kind: &str, ns: &[u8], key: &[u8], dir: Dir) -> Result<Option<Open>, CallError> {
        self.by_name(kind, ns, key, dir, Self::may)
    }

    /// The same, for a use now.
    pub(crate) fn ask_named(&self, kind: &str, ns: &[u8], key: &[u8], dir: Dir) -> Result<Option<Open>, CallError> {
        self.by_name(kind, ns, key, dir, Self::ask)
    }

    fn by_name<T>(
        &self,
        kind: &str,
        ns: &[u8],
        key: &[u8],
        dir: Dir,
        ask: impl FnOnce(&Self, &Place<'_>, Dir) -> Result<T, Refusal>,
    ) -> Result<Option<Open>, CallError> {
        let there = self.sys.lookup_ns(kind, ns, key).filter(|c| !c.is_gone());
        let p = Place {
            core: there.as_deref(),
            ..Place::named(kind, ns, key)
        };
        // Among slots of its own name that others have too, the module does not learn which keys those are.
        if there.is_none()
            && !self.grants.is_granted_key(&self.name, kind, key, dir)
            && let Some(fam) = self.sys.lookup_family_scoped(kind, ns)
            && self.is_shared(&fam)
        {
            return Err(CallError::Refused(self.refusal_of(&p, dir)));
        }
        ask(self, &p, dir).map_err(CallError::Refused)?;
        let Some(core) = there else {
            return Ok(None);
        };
        let erased = self.sys.erased(&core).ok_or(CallError::InvalidHandle)?;
        Ok(Some(Open { core, erased }))
    }

    /// A state to watch, by name.
    pub(crate) fn look_state(&self, kind: &str, key: &[u8]) -> Look {
        if kind.is_empty() {
            return Look::Refused;
        }
        let there = self.sys.lookup(kind, key).filter(|c| !c.is_gone());
        let p = Place {
            core: there.as_deref(),
            ..Place::named(kind, &[], key)
        };
        if !self.looks(&p, Dir::Read) {
            return Look::Refused;
        }
        let Some(core) = there else {
            return Look::Absent;
        };
        match self.sys.erased(&core) {
            Some(Erased::State(s)) => Look::There {
                id: core.id,
                foreign: core.visibility() == Visibility::Exported && core.module() != Some(self.id),
                ns: core.family_ns.clone(),
                watched: Watched(s),
            },
            _ => Look::Absent,
        }
    }

    /// Which rows of `fam` the module may have: `None` if there cannot be any. Looks only.
    fn rows(self: &Arc<Self>, fam: &FamilyIdx, dir: Dir) -> Option<Rows> {
        let p = Place::named(&fam.kind, &fam.ns, &[]);
        if self.ended.load(Ordering::Acquire) || self.check_name(p.kind, p.ns, p.key, dir).is_err() {
            return None;
        }
        let own = self.owns_family(fam);
        let g = &self.grants;
        let free = own && !self.is_shared(fam);
        let by_kind = free || !g.enforce.load(Ordering::Relaxed) || g.has_whole(&self.name, &fam.kind, dir);
        let opens = if by_kind {
            Opens::Nothing
        } else {
            self.has_open_of(&fam.kind, &fam.ns, dir)
        };
        let all = by_kind || opens == Opens::All;
        let some = all || own || opens == Opens::Some || g.has_any_key_alone(&self.name, &fam.kind, dir);
        some.then(|| Rows {
            m: self.clone(),
            kind: fam.kind.clone(),
            dir,
            own,
            all,
            mine: if own && !all {
                Self::rows_that(fam, |c| self.owns(c) || c.placeholder.load(Ordering::SeqCst))
            } else {
                HashSet::new()
            },
            open: if opens == Opens::Some {
                Self::rows_that(fam, |c| self.still_open(&Place::of(c)))
            } else {
                HashSet::new()
            },
            free,
        })
    }

    /// A family to read from now. With a grant for all of it the reading is counted here, otherwise row by row.
    pub(crate) fn ask_family(self: &Arc<Self>, fe: &FamilyHandle, dir: Dir) -> Result<(Arc<FamilyIdx>, Rows), Refusal> {
        let p = Place::named(&fe.fam.kind, &fe.fam.ns, &[]);
        let res = match self.rows(&fe.fam, dir) {
            Some(rows) if rows.free || !rows.all => Ok(rows),
            Some(rows) => rows
                .admit_open(self.sys.rt.now().0)
                .map(|()| rows)
                .map_err(|h| h.refusal),
            None => Err(self
                .grants
                .check_any_key_grant(&self.name, &fe.fam.kind, &[dir])
                .err()
                .unwrap_or_else(|| self.not_open(&fe.fam.kind, dir))),
        };
        res.map(|rows| (fe.fam.clone(), rows)).map_err(|r| {
            let mut r = self.refused(&p, r);
            r.target.clone_from(&fe.declared_kind);
            r
        })
    }

    /// The same without counting; whoever sends rows to the module then says so ([`Rows::admit`]).
    pub(crate) fn look_watched(self: &Arc<Self>, fam: &WatchedFamily, dir: Dir) -> Option<(Arc<FamilyIdx>, Rows)> {
        self.rows(&fam.0, dir).map(|rows| (fam.0.clone(), rows))
    }

    /// Whether the module may have any row of `(kind, ns)`, there or not. Looks only.
    pub(crate) fn looks_at_family(&self, kind: &str, ns: &[u8], dir: Dir) -> bool {
        if self.ended.load(Ordering::Acquire) || self.check_name(kind, ns, &[], dir).is_err() {
            return false;
        }
        if self.owns_family_named(kind, ns) {
            return true;
        }
        let g = &self.grants;
        !g.enforce.load(Ordering::Relaxed)
            || g.has_whole(&self.name, kind, dir)
            || g.has_any_key_alone(&self.name, kind, dir)
            || self.has_open_of(kind, ns, dir) != Opens::Nothing
    }

    /// The refusal for a family that is not permitted.
    pub(crate) fn ask_any_row(&self, kind: &str, ns: &[u8], dirs: &[Dir]) -> Result<(), Refusal> {
        if dirs.iter().any(|&d| self.looks_at_family(kind, ns, d)) {
            return Ok(());
        }
        let dir = dirs.first().copied().unwrap_or(Dir::Read);
        let p = Place::named(cut(kind, MAX_KIND_LEN), &[], &[]);
        let r = self.check_name(kind, ns, &[], dir).err().unwrap_or_else(|| {
            self.grants
                .check_any_key_grant(&self.name, kind, dirs)
                .err()
                .unwrap_or_else(|| self.not_open(kind, dir))
        });
        Err(self.refused(&p, r))
    }

    /// Why the module may not have this. For whoever has looked and got `false`.
    pub(crate) fn refusal_of(&self, p: &Place<'_>, dir: Dir) -> Refusal {
        let r = match self.by_right(p, dir) {
            Some(Err(r)) => r,
            _ => self
                .grants
                .check_grant_key(&self.name, p.kind, p.key, dir)
                .err()
                .unwrap_or_else(|| self.not_open(p.kind, dir)),
        };
        self.refused(p, r)
    }

    pub(crate) fn refusal_of_family(&self, kind: &str, ns: &[u8], dir: Dir) -> Refusal {
        self.ask_any_row(kind, ns, &[dir])
            .err()
            .unwrap_or_else(|| self.not_open(kind, dir))
    }

    /// Whether the module may give this name to something of its own: its length and its namespace. Whether the kind is one that
    /// it may export is for [`check_export_kind_allowed`].
    pub(crate) fn may_name(&self, p: &Place<'_>, dir: Dir) -> Result<(), Refusal> {
        self.check_name(p.kind, p.ns, p.key, dir)
    }

    /// A family by name, held for the module, if it may have any row of it.
    pub(crate) fn hold_named_family(&self, kind: &str, ns: &[u8], dir: Dir) -> Option<WatchedFamily> {
        self.looks_at_family(kind, ns, dir)
            .then(|| WatchedFamily(self.sys.hold_family(kind, ns, self.scope)))
    }

    /// The family, for writing to it.
    pub(crate) fn ask_family_write(&self, fe: &FamilyHandle) -> Result<Arc<FamilyIdx>, Refusal> {
        let p = Place::named(&fe.fam.kind, &fe.fam.ns, &[]);
        let res = if fe.writable {
            self.may_write_family(&fe.fam, fe.write_dir())
        } else {
            Err(Refusal::new(
                p.kind,
                "family_write",
                RefusalReason::NotOwner,
                "the family is read-only for this module",
            ))
        };
        res.map(|()| fe.fam.clone()).map_err(|r| {
            let mut r = self.refused(&p, r);
            r.target.clone_from(&fe.declared_kind);
            r
        })
    }

    /// A service of the program, such as the clock.
    pub(crate) fn ask_service(&self, kind: &str) -> Result<Option<Used>, CallError> {
        let used = self.ask(&Place::named(kind, &[], &[]), Dir::Service).map_err(|r| {
            self.account.inc_refused();
            CallError::Refused(r)
        })?;
        if has_live_provider(&self.sys, kind) {
            return Ok(used);
        }
        self.grants.take_back(&self.name, used.into_iter().collect());
        self.health.face_denials.fetch_add(1, Ordering::Relaxed);
        self.account.inc_refused();
        Err(CallError::Refused(Refusal::new(
            kind,
            "service",
            RefusalReason::NoGrant,
            format!("install a provider plugin serving `{kind}`"),
        )))
    }

    /// What was permitted then becomes real now: whether it still is.
    pub(crate) fn still(&self, later: &Later) -> Result<(), CallError> {
        let (p, dir, ok) = match later {
            Later::Slot(core, dir) => {
                let p = Place::of(core);
                (p, *dir, self.looks(&p, *dir))
            }
            Later::Family(fam, dir) => {
                let p = Place::named(&fam.kind, &fam.ns, &[]);
                (p, *dir, self.may_write_family(fam, *dir).is_ok())
            }
            Later::Clock => {
                let p = Place::named("core/Now@1", &[], &[]);
                let ok = self.looks(&p, Dir::Service) && has_live_provider(&self.sys, p.kind);
                (p, Dir::Service, ok)
            }
        };
        if ok {
            return Ok(());
        }
        let r = Refusal::new(
            p.kind,
            dir.name(),
            RefusalReason::Revoked,
            "the permission ended before this came to pass",
        );
        Err(CallError::Refused(self.refused(&p, r)))
    }

    /// A timer is over: its message goes to `target`, if the module may still use the clock and send there. The use is counted
    /// last, when only the queue itself can still refuse.
    pub(crate) fn fire_timer(&self, target: &Later, sender: u64, msg: Bytes) -> Result<(), CallError> {
        let Later::Slot(core, dir) = target else {
            return Err(CallError::InvalidHandle);
        };
        self.still(&Later::Clock)?;
        self.still(target)?;
        self.health.timers_fired.fetch_add(1, Ordering::Relaxed);
        let erased = self.sys.erased(core).ok_or(CallError::InvalidHandle)?;
        let Erased::Req(req) = erased else {
            return Err(CallError::InvalidHandle);
        };
        req.check_size(msg.len())?;
        let charge = cost::ENVELOPE.saturating_add(msg.len() as i64);
        if self.budget.check(self, charge).is_err() {
            self.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let used = self.ask(&Place::of(core), *dir).map_err(CallError::Refused)?;
        let _actor = funga_stroma_core::seam::enter_actor(sender);
        let _name = funga_stroma_core::seam::enter_sender_mod_name(Some(self.name_arc.clone()));
        let now = self.sys.rt.now();
        let sent = req.send_bytes(msg, self.id, false, None, None, now, charge);
        sent.map(|_| ()).inspect_err(|_| {
            self.grants.take_back(&self.name, used.into_iter().collect());
        })
    }

    fn may_write_family(&self, fam: &FamilyIdx, dir: Dir) -> Result<(), Refusal> {
        if self.ended.load(Ordering::Acquire) || !self.owns_family(fam) {
            return Err(Refusal::new(
                &*fam.kind,
                "family_write",
                RefusalReason::NotOwner,
                "the family is read-only for this module",
            ));
        }
        self.may_write_kind(&fam.kind, &fam.ns, dir)
    }
}

/// What was permitted and becomes real only later, at the end of a handler or after a time: what [`ModShared::still`] asks
/// about then. It has the slot itself and no handle, for the module may let go of a handle or give its number to another slot.
#[derive(Clone)]
pub(crate) enum Later {
    Slot(Arc<SlotCore>, Dir),
    Family(Arc<FamilyIdx>, Dir),
    Clock,
}

impl Handle {
    fn opened(&self) -> Open {
        Open {
            core: self.core.clone(),
            erased: self.erased.clone(),
        }
    }
}
