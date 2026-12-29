//! The system: slot registry, owner scopes, actor records, kind bridges, invariants,
//! compact `HandleId` resolution, and ordered keyed families with range reads and watches.
use crate::account::{AccountRef, AccountTotals};
use crate::chan::event::EventChan;
use crate::chan::request::{
    CallError, DEFAULT_STAGED_TELL_SENDER_SHARE_PCT, DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT, Ledger, Mailbox, Overload,
    Refusal, RefusalReason,
};
use crate::chan::state::{ByteSnapCell, Cause, CellOps, CommitReadGuard, DeferredWriteHook, MvccState, SharedCell};
use crate::chan::table::{Table, TableBridge};
use crate::erased::*;
use crate::kind::{Bytes, Codec, EventKind, Key, Kind, RequestKind, StateKind};
use crate::names::{Names, Shaped};
use crate::notify::{CommitNotify, Flag, Listener, Notify};
use crate::seam::{Rt, TimerClass};
use crate::slot::*;
use parking_lot::Mutex;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::{Bound, RangeBounds};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

pub const DEFAULT_MAILBOX: usize = 64;
const FAMILY_CHANGE_CAP: usize = 4096;
const GONE_REASON_CAP: usize = 4096;
/// How many pairs of handler and target are counted in [`System::full_passed_over`].
const FULL_PASSED_OVER_KEPT: usize = 256;
/// Per-module cap on retained exported slot coordinates (isolated per tenant).
const PER_MOD_EXPORTED_COORD_CAP: usize = 256;
const NATIVE_EXPORTED_COORD_CAP: usize = 4096;
/// Per-source cap on diagnostic log entries (isolated per owner and source so one module
/// cannot bloat logs with huge names or exhaust another module's diagnostic buckets).
const PER_SOURCE_LOG_CAP: usize = 64;
const MAX_LOG_OWNERS: usize = 128;
const MAX_LOG_SOURCES_PER_OWNER: usize = 8;
const MAX_LOG_SOURCE_BYTES: usize = 128;
const MAX_LOG_ENTRY_BYTES: usize = 512;

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut out = String::with_capacity(max_bytes);
    let cap = max_bytes.saturating_sub(3);
    for ch in s.chars() {
        if out.len().saturating_add(ch.len_utf8()) > cap {
            break;
        }
        out.push(ch);
    }
    out.push_str("...");
    out
}

// Weak<Sys> handle registry

struct SysRegSlot {
    epoch: u32,
    sys: Option<Weak<Sys>>,
}

struct SysRegistry {
    slots: Vec<SysRegSlot>,
    free: Vec<usize>,
}

fn sys_registry() -> &'static Mutex<SysRegistry> {
    static REG: OnceLock<Mutex<SysRegistry>> = OnceLock::new();
    REG.get_or_init(|| {
        Mutex::new(SysRegistry {
            slots: Vec::new(),
            free: Vec::new(),
        })
    })
}

fn register_sys(weak: Weak<Sys>) -> u64 {
    let mut reg = sys_registry().lock();
    if let Some(idx) = reg.free.pop()
        && let Some(slot) = reg.slots.get_mut(idx)
    {
        slot.sys = Some(weak);
        return (idx as u64) | ((slot.epoch as u64) << 32);
    }
    let idx = reg.slots.len();
    let epoch = 1u32;
    reg.slots.push(SysRegSlot { epoch, sys: Some(weak) });
    (idx as u64) | ((epoch as u64) << 32)
}

fn unregister_sys(key: u64) {
    if key == 0 {
        return;
    }
    let idx = (key & 0xFFFF_FFFF) as usize;
    let epoch = (key >> 32) as u32;
    let mut reg = sys_registry().lock();
    if let Some(slot) = reg.slots.get_mut(idx)
        && slot.epoch == epoch
    {
        slot.sys = None;
        slot.epoch = slot.epoch.wrapping_add(1).max(1);
        reg.free.push(idx);
    }
}

/// Whether any plugin of this process was ever bound to a module's grants: every message sent asks.
static ANY_GATED: AtomicBool = AtomicBool::new(false);

/// The module whose grants bind the native plugin that runs on this thread.
#[inline]
pub(crate) fn sending_for_module() -> Option<Arc<str>> {
    if !ANY_GATED.load(Ordering::Acquire) {
        return None;
    }
    resolve_sys(crate::seam::current_sys())
        .ok()?
        .current_gated_module_name()
        .map(Arc::from)
}

/// Resolve a runtime registry key back to a live [`System`].
/// Refuses cross-runtime handles when called from inside another runtime's context.
pub fn resolve_sys(sys_key: u64) -> Result<System, CallError> {
    if sys_key == 0 {
        return Err(CallError::Gone("runtime shut down".into()));
    }
    let cur = crate::seam::current_sys();
    if cur != 0 && cur != sys_key {
        return Err(CallError::InvalidHandle);
    }
    let idx = (sys_key & 0xFFFF_FFFF) as usize;
    let epoch = (sys_key >> 32) as u32;
    let weak = {
        let reg = sys_registry().lock();
        reg.slots
            .get(idx)
            .filter(|s| s.epoch == epoch)
            .and_then(|s| s.sys.clone())
    };
    let Some(arc) = weak.and_then(|w| w.upgrade()) else {
        return Err(CallError::Gone("runtime shut down".into()));
    };
    Ok(System(arc))
}

/// Resolve a compact `Copy` [`HandleId`] back to its owning [`System`] and live [`SlotCore`].
/// Stale or removed handles return `Err(CallError::Gone(...))`.
/// Handles used outside their owning runtime return `Err(CallError::InvalidHandle)`.
pub fn resolve_handle(id: HandleId) -> Result<(System, Arc<SlotCore>), CallError> {
    let sys = resolve_sys(id.sys)?;
    let core = sys.slot_by_id(id.slot)?;
    Ok((sys, core))
}

/// Resolve a compact `Copy` [`HandleId`] where imports follow the name:
/// if the original exported slot was removed (`Gone`) and a new live exported slot with the
/// same `(kind, ns, key, shape)` has since been registered (e.g. a replacement module or plugin
/// loaded under the same name), reconnect to the live replacement. While no live replacement
/// exists, return `Err(CallError::Gone(...))` immediately.
/// Used only by reader/caller handles (`Read`, `To`, `EventRead`), never writer handles
/// (`StateSlot`, `Emit`).
pub fn resolve_follow_handle(id: HandleId) -> Result<(System, Arc<SlotCore>), CallError> {
    let sys = resolve_sys(id.sys)?;
    let core = sys.slot_by_id_following(id.slot)?;
    Ok((sys, core))
}

/// Resolve a compact `Copy` [`FamilyHandleId`] back to its owning [`System`] and [`FamilyIdx`].
pub fn resolve_family_handle(id: FamilyHandleId) -> Result<(System, Arc<FamilyIdx>), CallError> {
    let sys = resolve_sys(id.sys)?;
    let fam = sys.family_by_id(id.fam)?;
    Ok((sys, fam))
}

// Atomic WriteTxn & per-source logs

#[derive(Clone)]
pub struct ExportedCoord {
    pub kind: Arc<str>,
    pub ns: Vec<u8>,
    pub key: Vec<u8>,
    pub shape: &'static str,
}

/// Per-owner, per-source bounded diagnostic ring so a single noisy module cannot evict another
/// module's diagnostic entries, fill all source buckets, or bloat logs with huge actor/kind labels.
#[derive(Default)]
pub struct PerSourceLog {
    by_owner: BTreeMap<String, BTreeMap<String, VecDeque<String>>>,
}

impl PerSourceLog {
    pub fn push(&mut self, owner: &str, source: &str, entry: String) {
        let owner_key = truncate_utf8(owner, MAX_LOG_SOURCE_BYTES);
        if !self.by_owner.contains_key(&owner_key) && self.by_owner.len() >= MAX_LOG_OWNERS {
            return;
        }
        let owner_map = self.by_owner.entry(owner_key).or_default();
        let raw_src = truncate_utf8(source, MAX_LOG_SOURCE_BYTES);
        let src_key = if owner_map.contains_key(&raw_src) || owner_map.len() < MAX_LOG_SOURCES_PER_OWNER {
            raw_src
        } else {
            "(other)".to_string()
        };
        let q = owner_map.entry(src_key).or_default();
        if q.len() >= PER_SOURCE_LOG_CAP {
            q.pop_front();
        }
        q.push_back(truncate_utf8(&entry, MAX_LOG_ENTRY_BYTES));
    }

    pub fn remove_owner(&mut self, owner: &str) {
        let owner_key = truncate_utf8(owner, MAX_LOG_SOURCE_BYTES);
        self.by_owner.remove(&owner_key);
    }

    pub fn all(&self) -> Vec<String> {
        let mut out = Vec::new();
        for owner_map in self.by_owner.values() {
            for q in owner_map.values() {
                out.extend(q.iter().cloned());
            }
        }
        out
    }

    pub fn for_owner(&self, owner: &str) -> Vec<String> {
        let owner_key = truncate_utf8(owner, MAX_LOG_SOURCE_BYTES);
        let mut out = Vec::new();
        if let Some(owner_map) = self.by_owner.get(&owner_key) {
            for q in owner_map.values() {
                out.extend(q.iter().cloned());
            }
        }
        out
    }

    pub fn owner_bucket_count(&self, owner: &str) -> usize {
        let owner_key = truncate_utf8(owner, MAX_LOG_SOURCE_BYTES);
        self.by_owner.get(&owner_key).map(|m| m.len()).unwrap_or(0)
    }
}

pub type StagedApplyFn = Box<dyn FnOnce(&System) -> DeferredWriteHook + Send>;
pub type StagedFamilyVal = (Bytes, Option<Arc<dyn Any + Send + Sync>>);
pub type RawFamilyChange = (u64, FamilyChangeKind, Vec<u8>);

pub struct StagedStateWrite {
    pub core: Arc<SlotCore>,
    pub actor_id: ActorId,
    pub setup_scope: ScopeId,
    pub value: StagedValue,
    pub apply: StagedApplyFn,
}

/// What a staged state write holds. A typed value is written out only for somebody who asks for its bytes.
pub enum StagedValue {
    Bytes(Bytes),
    Typed(
        Arc<dyn Any + Send + Sync>,
        fn(&(dyn Any + Send + Sync)) -> Option<Vec<u8>>,
    ),
}

pub struct StagedFamilyCommitEffect {
    pub slot_notify: Option<Arc<Notify>>,
    pub commit_notify: Option<CommitNotify>,
    pub write_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    pub inserted: bool,
    pub mark_ready: Option<Arc<SlotCore>>,
}

pub enum StagedFamilyOp {
    Put {
        fam: Arc<FamilyIdx>,
        owner: ScopeId,
        key_bytes: Vec<u8>,
        typed_key: Arc<dyn Any + Send + Sync>,
        bytes: Bytes,
        typed_val: Option<Arc<dyn Any + Send + Sync>>,
        #[allow(clippy::type_complexity)]
        apply: Box<
            dyn FnOnce(
                    &System,
                    &Arc<FamilyIdx>,
                    ScopeId,
                    Vec<u8>,
                    Arc<dyn Any + Send + Sync>,
                ) -> Result<StagedFamilyCommitEffect, CallError>
                + Send,
        >,
    },
    Remove {
        fam: Arc<FamilyIdx>,
        owner: ScopeId,
        key_bytes: Vec<u8>,
    },
}

/// Staged one-way send/emit inside a `WriteTxn`:
/// holds a `MailPermit` (for `To::try_send`) so dropping on abort/panic/trap
/// releases the target mailbox reservation automatically; commit failures (e.g. target gone
/// between send and commit) return `Err` and are counted and logged against the sender.
pub struct DeferredSend {
    pub target: DeferredTarget,
    pub sender_actor: ActorId,
    pub sender_mod: u32,
    pub commit: DeferredCommit,
}

/// What a staged send names in a failure report: a label, or the slot (labelled only on failure).
pub enum DeferredTarget {
    Label(String),
    Slot(Arc<SlotCore>),
}

/// A staged send's commit: plain, or given the commit time (so the stager holds no runtime handle).
pub enum DeferredCommit {
    Plain(Box<dyn FnOnce() -> Result<(), CallError> + Send>),
    At(crate::slot::TimedCommit),
}

/// Cold state/family/log/spawn/timer staging collections allocated lazily on first non-send write
/// so pure message-passing handlers pay no `HashMap::new()` / `RandomState::new()` cost and
/// keep `WriteTxn` compact.
struct WriteTxnRare {
    state_writes: crate::SwMap<SlotId, StagedStateWrite>,
    state_order: Vec<SlotId>,
    family_ops: HashMap<(FamilyId, Vec<u8>), StagedFamilyOp>,
    family_order: Vec<(FamilyId, Vec<u8>)>,
    family_touched: crate::SwSet<FamilyId>,
    /// Per-family set of touched raw keys for allocation-free RYOW lookup during streaming range scans.
    family_keys_touched: crate::SwMap<FamilyId, HashSet<Vec<u8>>>,
    /// Per-family sorted staged puts for two-pointer RYOW range scans (`key_bytes` is already the
    /// `SortEncode` key, with no second sort copy).
    family_sorted_puts: crate::SwMap<FamilyId, BTreeMap<Vec<u8>, Bytes>>,
    log_next_keys: crate::SwMap<FamilyId, (Arc<FamilyIdx>, u64)>,
    staged_spawns: Vec<Box<dyn FnOnce() + Send>>,
    /// Staged named-timer intents (`true` = armed, `false` = cancelled) in this txn for accurate
    /// same-handler `funga_stroma::cancel_timer` return values.
    staged_named_timers: HashMap<(ScopeId, String), bool>,
    /// Handler decline: targets this handler's group is parked on; a decline-or-send to one
    /// of them declines, so parked inputs reach it first.
    declined_targets: Vec<SlotId>,
    /// Handler decline: this run made a waited call (an ask), so it must not decline: run
    /// again, it would make the call again.
    waited_call: bool,
    /// Targets whose full queue answered a send of this handler with `Full`. If the handler then
    /// ends well, the message may be lost: counted at commit.
    answered_full: Vec<Arc<SlotCore>>,
    /// What is to be done once all of this has been committed (`funga_stroma::at_commit`).
    at_commit: Vec<Box<dyn FnOnce() + Send>>,
    /// Transient family placeholders touched in this txn; settled after commit or on drop (rollback).
    transient_slots: TransientSlots,
}

#[derive(Default)]
struct TransientSlots(Vec<Arc<SlotCore>>);

impl Drop for TransientSlots {
    fn drop(&mut self) {
        for core in self.0.drain(..) {
            if let Some(sys) = core.sys.upgrade() {
                System(sys).settle_unserved(&core);
            }
        }
    }
}

/// What a commit still has to do once its values are written ([`System::commit_writes`]).
#[must_use = "the sends of the handler go with `after_commit`"]
pub struct AfterCommit {
    txn: WriteTxn,
    staged_spawns: Vec<Box<dyn FnOnce() + Send>>,
    at_commit: Vec<Box<dyn FnOnce() + Send>>,
    transient_slots: Vec<Arc<SlotCore>>,
}

impl WriteTxnRare {
    fn new() -> Self {
        Self {
            state_writes: crate::SwMap::default(),
            state_order: Vec::new(),
            family_ops: HashMap::new(),
            family_order: Vec::new(),
            family_touched: crate::SwSet::default(),
            family_keys_touched: crate::SwMap::default(),
            family_sorted_puts: crate::SwMap::default(),
            log_next_keys: crate::SwMap::default(),
            staged_spawns: Vec::new(),
            staged_named_timers: HashMap::new(),
            declined_targets: Vec::new(),
            waited_call: false,
            answered_full: Vec::new(),
            at_commit: Vec::new(),
            transient_slots: TransientSlots::default(),
        }
    }

    fn is_empty(&self) -> bool {
        self.state_writes.is_empty()
            && self.family_ops.is_empty()
            && self.log_next_keys.is_empty()
            && self.staged_spawns.is_empty()
            && self.answered_full.is_empty()
            && self.at_commit.is_empty()
            && self.transient_slots.0.is_empty()
    }

    fn is_pristine(&self) -> bool {
        self.is_empty()
            && self.state_order.is_empty()
            && self.family_order.is_empty()
            && self.family_touched.is_empty()
            && self.family_keys_touched.is_empty()
            && self.family_sorted_puts.is_empty()
            && self.staged_named_timers.is_empty()
            && self.declined_targets.is_empty()
            && !self.waited_call
    }
}

/// Per-handler atomic write buffer: buffers state publishes, family puts/removes,
/// log sequence allocations, one-way sends/emits (with slot reservations), and staged spawns
/// (`funga_stroma::after`) until the handler completes cleanly.
/// On `Err`, panic, trap, or cancellation, dropping `WriteTxn` discards every buffered write,
/// releases every mailbox reservation, and never starts any staged spawn.
pub struct WriteTxn {
    pub actor_id: ActorId,
    /// True when this transaction belongs to a `s.group(state)` handler holding an
    /// uncommitted working copy of host-owned group state.
    pub holds_group_state: bool,
    /// Count of times this handler has suspended (e.g. on an `ask`) while holding staged effects.
    pub staged_suspensions: u64,
    deferred_sends: Vec<DeferredSend>,
    rare: Option<Box<WriteTxnRare>>,
}

impl WriteTxn {
    #[inline]
    pub fn new(actor_id: ActorId) -> Self {
        Self {
            actor_id,
            holds_group_state: false,
            staged_suspensions: 0,
            deferred_sends: Vec::new(),
            rare: None,
        }
    }

    #[inline]
    fn rare_mut(&mut self) -> &mut WriteTxnRare {
        self.rare.get_or_insert_with(|| Box::new(WriteTxnRare::new()))
    }

    /// True when nothing at all is staged or held: a transaction that can be reused for the
    /// next message as it is.
    #[inline]
    pub fn is_pristine(&self) -> bool {
        self.deferred_sends.is_empty()
            && !self.holds_group_state
            && self.staged_suspensions == 0
            && self.rare.as_deref().is_none_or(WriteTxnRare::is_pristine)
    }

    pub fn new_group(actor_id: ActorId) -> Self {
        let mut t = Self::new(actor_id);
        t.holds_group_state = true;
        t
    }

    /// Handler decline: the targets this handler's group is parked on (set by the group
    /// before the handler runs, only while something is parked).
    pub fn set_declined_targets(&mut self, targets: Vec<SlotId>) {
        if !targets.is_empty() {
            self.rare_mut().declined_targets = targets;
        }
    }
    /// Whether this handler's group is parked on `target`.
    pub fn is_declined_target(&self, target: SlotId) -> bool {
        self.rare
            .as_deref()
            .is_some_and(|r| r.declined_targets.contains(&target))
    }
    /// Record that `target`'s full queue answered a send of this run with `Full`.
    pub fn note_answered_full(&mut self, target: &Arc<SlotCore>) {
        let r = self.rare_mut();
        if r.answered_full.len() < 8 && !r.answered_full.iter().any(|t| t.id == target.id) {
            r.answered_full.push(target.clone());
        }
    }
    /// The targets of [`Self::note_answered_full`], for whoever tells of them now.
    pub fn take_answered_full(&mut self) -> Vec<Arc<SlotCore>> {
        self.rare
            .as_deref_mut()
            .map(|r| std::mem::take(&mut r.answered_full))
            .unwrap_or_default()
    }
    /// Record that this run made a waited call (so it may no longer decline).
    pub fn note_waited_call(&mut self) {
        self.rare_mut().waited_call = true;
    }
    /// Record a transient family placeholder so commit or rollback settles it if unadopted.
    pub fn note_transient_slot(&mut self, core: &Arc<SlotCore>) {
        let slots = &mut self.rare_mut().transient_slots.0;
        if !slots.iter().any(|c| c.id == core.id) {
            slots.push(core.clone());
        }
    }
    /// Whether this run made a waited call.
    pub fn made_waited_call(&self) -> bool {
        self.rare.as_deref().is_some_and(|r| r.waited_call)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.deferred_sends.is_empty() && self.rare.as_deref().is_none_or(WriteTxnRare::is_empty)
    }

    /// Return a summary of uncommitted staged writes/sends/spawns (or held group state) when a
    /// handler attempts to wait on a timer (`sleep` or `sleep_periodic`) instead of returning,
    /// or when counting staged suspensions.
    pub fn uncommitted_timer_summary(&self) -> Option<String> {
        let mut parts: Vec<String> = Vec::new();
        if let Some(r) = self.rare.as_deref() {
            if !r.state_writes.is_empty() {
                parts.push(format!("{} staged state write(s)", r.state_writes.len()));
            }
            if !r.family_ops.is_empty() {
                parts.push(format!("{} staged family op(s)", r.family_ops.len()));
            }
            if !r.log_next_keys.is_empty() {
                parts.push(format!("{} staged log append(s)", r.log_next_keys.len()));
            }
        }
        if !self.deferred_sends.is_empty() {
            parts.push(format!("{} staged one-way send(s)/emit(s)", self.deferred_sends.len()));
        }
        if let Some(r) = self.rare.as_deref()
            && !r.staged_spawns.is_empty()
        {
            parts.push(format!("{} staged task/timer spawn(s)", r.staged_spawns.len()));
        }
        if let Some(r) = self.rare.as_deref()
            && !r.at_commit.is_empty()
        {
            parts.push(format!("{} thing(s) to do at the commit", r.at_commit.len()));
        }
        if self.holds_group_state {
            parts.push("uncommitted group state".to_string());
        }
        if parts.is_empty() { None } else { Some(parts.join(", ")) }
    }

    pub fn stage_state(&mut self, slot_id: SlotId, w: StagedStateWrite) {
        let r = self.rare_mut();
        if !r.state_writes.contains_key(&slot_id) {
            r.state_order.push(slot_id);
        }
        r.state_writes.insert(slot_id, w);
    }

    pub fn stage_family_op(&mut self, fam_id: FamilyId, key_bytes: Vec<u8>, op: StagedFamilyOp) {
        let r = self.rare_mut();
        let pair = (fam_id, key_bytes);
        if !r.family_ops.contains_key(&pair) {
            r.family_order.push(pair.clone());
        }
        r.family_touched.insert(fam_id);
        r.family_keys_touched.entry(fam_id).or_default().insert(pair.1.clone());
        let new_put_bytes = match &op {
            StagedFamilyOp::Put { bytes, .. } => Some(bytes.clone()),
            StagedFamilyOp::Remove { .. } => None,
        };
        let key_copy = pair.1.clone();
        if let Some(StagedFamilyOp::Put { .. }) = r.family_ops.insert(pair, op)
            && let Some(bm) = r.family_sorted_puts.get_mut(&fam_id)
        {
            bm.remove(&key_copy);
        }
        if let Some(val) = new_put_bytes {
            r.family_sorted_puts.entry(fam_id).or_default().insert(key_copy, val);
        }
    }

    /// Allocate the next monotonic log key inside this transaction without advancing the shared
    /// atomic until commit (so aborting rolls back the sequence cleanly with zero gaps).
    pub fn alloc_log_key(&mut self, fam: &Arc<FamilyIdx>) -> u64 {
        let r = self.rare_mut();
        let entry = r
            .log_next_keys
            .entry(fam.id)
            .or_insert_with(|| (fam.clone(), fam.next_log_key.load(Ordering::Acquire)));
        entry.1 = entry.1.saturating_add(1);
        entry.1
    }

    pub fn stage_send(
        &mut self,
        target: impl Into<String>,
        sender_actor: ActorId,
        sender_mod: u32,
        commit: Box<dyn FnOnce() -> Result<(), CallError> + Send>,
    ) {
        self.deferred_sends.push(DeferredSend {
            target: DeferredTarget::Label(target.into()),
            sender_actor,
            sender_mod,
            commit: DeferredCommit::Plain(commit),
        });
    }

    /// Stage a one-way send whose commit is given the commit time, naming its target by slot
    /// (its label is only made if the send fails). The fast send path uses this so a send
    /// formats no string and clones no runtime handle.
    #[inline]
    pub fn stage_send_at(
        &mut self,
        target: Arc<SlotCore>,
        sender_actor: ActorId,
        sender_mod: u32,
        commit: crate::slot::TimedCommit,
    ) {
        self.deferred_sends.push(DeferredSend {
            target: DeferredTarget::Slot(target),
            sender_actor,
            sender_mod,
            commit: DeferredCommit::At(commit),
        });
    }

    /// Stage a task/timer spawn (e.g. `funga_stroma::after`) so it starts only if the handler commits cleanly.
    pub fn stage_spawn(&mut self, spawn: Box<dyn FnOnce() + Send>) {
        self.rare_mut().staged_spawns.push(spawn);
    }

    /// Do `f` once everything of this transaction has been committed: last, in the order of these calls, with no lock held. `f` must not panic.
    pub fn stage_at_commit(&mut self, f: Box<dyn FnOnce() + Send>) {
        self.rare_mut().at_commit.push(f);
    }

    /// Record a staged named-timer intent (`true` = armed, `false` = cancelled) in this txn.
    pub fn set_staged_named_timer(&mut self, scope: ScopeId, key: String, armed: bool) {
        self.rare_mut().staged_named_timers.insert((scope, key), armed);
    }

    /// Query any staged named-timer intent recorded earlier in this txn (`Some(true)` = armed,
    /// `Some(false)` = cancelled, `None` = untouched in this txn).
    pub fn staged_named_timer(&self, scope: ScopeId, key: &str) -> Option<bool> {
        self.rare
            .as_deref()?
            .staged_named_timers
            .get(&(scope, key.to_string()))
            .copied()
    }

    /// Merge another completed handler's writes (e.g. a downstream pass node) into this
    /// transaction so origin state, derived states, family updates, and one-way sends all commit
    /// at one atomic commit point.
    pub fn merge_from(&mut self, other: WriteTxn) {
        if let Some(mut or) = other.rare {
            for sid in or.state_order {
                if let Some(w) = or.state_writes.remove(&sid) {
                    self.stage_state(sid, w);
                }
            }
            for pair in or.family_order {
                if let Some(op) = or.family_ops.remove(&pair) {
                    self.stage_family_op(pair.0, pair.1, op);
                }
            }
            if !or.log_next_keys.is_empty() || !or.staged_spawns.is_empty() || !or.staged_named_timers.is_empty() {
                let r = self.rare_mut();
                for (fid, (fam, seq)) in or.log_next_keys {
                    let entry = r.log_next_keys.entry(fid).or_insert_with(|| (fam, 0));
                    if seq > entry.1 {
                        entry.1 = seq;
                    }
                }
                r.staged_spawns.extend(or.staged_spawns);
                r.staged_named_timers.extend(or.staged_named_timers);
            }
            for target in &or.answered_full {
                self.note_answered_full(target);
            }
            if !or.at_commit.is_empty() {
                self.rare_mut().at_commit.extend(or.at_commit);
            }
            for core in std::mem::take(&mut or.transient_slots.0) {
                self.note_transient_slot(&core);
            }
        }
        self.deferred_sends.extend(other.deferred_sends);
    }

    pub fn staged_state_typed<T: Send + Sync + 'static>(&self, slot_id: SlotId) -> Option<Arc<T>> {
        self.rare
            .as_deref()?
            .state_writes
            .get(&slot_id)
            .and_then(|w| match &w.value {
                StagedValue::Typed(a, _) => a.clone().downcast::<T>().ok(),
                StagedValue::Bytes(_) => None,
            })
    }

    pub fn has_staged_state(&self, slot_id: SlotId) -> bool {
        self.rare
            .as_deref()
            .is_some_and(|r| r.state_writes.contains_key(&slot_id))
    }

    pub fn staged_state_bytes(&self, slot_id: SlotId) -> Option<Bytes> {
        self.rare
            .as_deref()?
            .state_writes
            .get(&slot_id)
            .and_then(|w| match &w.value {
                StagedValue::Bytes(b) => Some(b.clone()),
                StagedValue::Typed(a, encode) => encode(a.as_ref()).map(Bytes::new),
            })
    }

    pub fn has_family_writes(&self, fam_id: FamilyId) -> bool {
        self.rare.as_deref().is_some_and(|r| r.family_touched.contains(&fam_id))
    }

    pub fn has_staged_family_key(&self, fam_id: FamilyId, key_bytes: &[u8]) -> bool {
        self.rare
            .as_deref()
            .and_then(|r| r.family_keys_touched.get(&fam_id))
            .is_some_and(|s| s.contains(key_bytes))
    }

    pub fn staged_family_sorted_puts(&self, fam_id: FamilyId) -> Option<&BTreeMap<Vec<u8>, Bytes>> {
        self.rare.as_deref()?.family_sorted_puts.get(&fam_id)
    }

    /// Read-your-own-writes lookup for a single family key:
    /// - `None`: key untouched in this transaction (fall back to committed family).
    /// - `Some(None)`: key removed in this transaction.
    /// - `Some(Some((bytes, typed)))`: key written in this transaction.
    pub fn staged_family_get(&self, fam_id: FamilyId, key_bytes: &[u8]) -> Option<Option<StagedFamilyVal>> {
        let r = self.rare.as_deref()?;
        if !r.family_touched.contains(&fam_id) {
            return None;
        }
        let op = r.family_ops.get(&(fam_id, key_bytes.to_vec()))?;
        match op {
            StagedFamilyOp::Put { bytes, typed_val, .. } => Some(Some((bytes.clone(), typed_val.clone()))),
            StagedFamilyOp::Remove { .. } => Some(None),
        }
    }

    /// Snapshot of all staged family overrides for `fam_id` (key_bytes -> Some((bytes, typed)) | None=removed).
    #[allow(clippy::type_complexity)]
    pub fn staged_family_entries(
        &self,
        fam_id: FamilyId,
    ) -> Vec<(Vec<u8>, Option<(Bytes, Option<Arc<dyn Any + Send + Sync>>)>)> {
        let Some(r) = self.rare.as_deref() else {
            return Vec::new();
        };
        if !r.family_touched.contains(&fam_id) {
            return Vec::new();
        }
        let mut out = Vec::new();
        for ((fid, kb), op) in &r.family_ops {
            if *fid != fam_id {
                continue;
            }
            match op {
                StagedFamilyOp::Put { bytes, typed_val, .. } => {
                    out.push((kb.clone(), Some((bytes.clone(), typed_val.clone()))));
                }
                StagedFamilyOp::Remove { .. } => {
                    out.push((kb.clone(), None));
                }
            }
        }
        out
    }
}

// Actor & scope records

/// A failure report delivered to an owner when a child gives up.
#[derive(Debug, Clone)]
pub struct ChildFailed {
    pub actor: ActorId,
    pub name: String,
    pub reason: String,
}
crate::kind!(event ChildFailed, "sys/ChildFailed@1", key = u64);

#[derive(Default, Debug)]
pub struct ActorHealth {
    pub runs: AtomicU64,
    pub errors: AtomicU64,
    pub crashes: AtomicU64,
    pub restarts: AtomicU64,
    pub skipped_missing_dep: AtomicU64,
    pub failed_missing_dep: AtomicU64,
    pub waited_missing_dep: AtomicU64,
    pub stale_dropped: AtomicU64,
    /// Number of times this actor's current handler invocation has suspended (e.g. on an `ask`)
    /// while holding uncommitted staged effects (reset to 0 when the handler returns).
    pub staged_suspensions: AtomicU64,
    /// High-water mark of `staged_suspensions` observed across handler invocations on this actor.
    pub max_staged_suspensions: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

/// Per-actor runtime health facts snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorFacts {
    pub id: ActorId,
    pub owner_module: Option<String>,
    pub name: String,
    pub runs: u64,
    pub errors: u64,
    pub crashes: u64,
    pub restarts: u64,
    pub skipped_missing_dep: u64,
    pub failed_missing_dep: u64,
    pub waited_missing_dep: u64,
    pub stale_dropped: u64,
    pub staged_suspensions: u64,
    pub max_staged_suspensions: u64,
    pub last_error: Option<String>,
}

/// Four distinct actor termination outcomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActorEnding {
    /// Stopped deliberately by its owner, parent scope, or itself.
    Stopped(String),
    /// Crashed (trapped, panicked, or exceeded a hard error limit).
    Crashed(String),
    /// Reclaimed by the host under memory pressure.
    Reclaimed,
    /// Never finished starting (setup/claim/permission/declared-vs-actual failure).
    NeverStarted(String),
}

pub struct ActorRec {
    pub id: ActorId,
    pub name: String,
    pub scope: ScopeId,
    pub own_scope: ScopeId,
    pub stop: Arc<Flag>,
    pub done: Arc<Flag>,
    pub health: ActorHealth,
    pub produces: Mutex<Vec<Arc<SlotCore>>>,
    /// Managed state families this actor holds exclusive write ownership over (`FamilySlot`/`LogSlot`).
    pub produces_families: Mutex<Vec<Arc<FamilyIdx>>>,
    pub module: Option<u32>,
    /// Authoritative loader instance name if this actor belongs to a module scope.
    pub module_name: Option<Arc<str>>,
    pub running: std::sync::atomic::AtomicBool,
    pub ending: Mutex<Option<ActorEnding>>,
    /// Optional synchronous teardown hook invoked when `stop_scope` signals `stop` (used by
    /// non-task synchronous pass nodes so they finish immediately on any scope teardown).
    pub on_stop: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl ActorRec {
    pub fn set_ending(&self, e: ActorEnding) {
        let mut g = self.ending.lock();
        if g.is_none() {
            *g = Some(e);
        }
    }
    pub fn ending(&self) -> Option<ActorEnding> {
        self.ending.lock().clone()
    }
}

pub struct ScopeRec {
    pub id: ScopeId,
    pub name: String,
    pub parent: Option<ScopeId>,
    pub children: HashSet<ScopeId>,
    pub actors: HashSet<ActorId>,
    pub slots: HashMap<u64, Arc<SlotCore>>,
    /// Managed family IDs claimed by this scope (pruned on `remove_scope` when empty).
    pub owned_families: HashSet<FamilyId>,
    /// Families this scope holds ([`System::hold_family`]); each is kept while this scope lives,
    /// even with no member, and released on `remove_scope`.
    pub held_families: HashSet<FamilyId>,
    pub module: Option<u32>,
    /// Authoritative loader instance name for module-owned scopes.
    pub module_name: Option<Arc<str>>,
    /// True when this scope's module/plugin was restarted in place rather than started cold.
    pub restarted_in_place: bool,
    pub failures: Arc<EventChan<ChildFailed>>,
    /// Set atomically at entry to `stop_scope` across the entire subtree so no concurrent
    /// child scope, actor, or slot can attach while teardown is in progress.
    pub stopping: bool,
    published: Published,
    pub stopped: bool,
    pub failed_reason: Option<String>,
}

// Ordered family index

/// Disjoint namespace tag byte for managed writable state families (`s.family_slot`, `s.log`,
/// `s.family_in`, `s.import_family_in`). Ordinary slots live at `ns = []` and cannot alias
/// a managed family.
pub const MANAGED_FAMILY_NS_TAG: u8 = 0xFD;
/// Disjoint namespace tag byte for scoped message families (`s.message_in`, `s.to_family_in`).
pub const SCOPED_MSG_NS_TAG: u8 = 0xFC;
/// Disjoint namespace tag byte for module/scope private slots (`s.private_state`, `s.private_message`,
/// `s.private_event`). Keeping private slots in their own namespace instead of mangling key bytes
/// ensures every encoded key (including `255`/`511`/`0xFF`-prefixed keys) works in families and
/// ordinary slots while remaining isolated from all family APIs.
pub const PRIVATE_SLOT_NS_TAG: u8 = 0xFE;

/// Build the disjoint namespace byte vector for a managed writable state family.
pub fn managed_family_ns(scope_bytes: &[u8]) -> Vec<u8> {
    let mut ns = Vec::with_capacity(1 + scope_bytes.len());
    ns.push(MANAGED_FAMILY_NS_TAG);
    ns.extend_from_slice(scope_bytes);
    ns
}

/// Build the disjoint namespace byte vector for a scoped message family (`ToFamily` / `message_in`).
pub fn scoped_msg_ns(scope_bytes: &[u8]) -> Vec<u8> {
    let mut ns = Vec::with_capacity(1 + scope_bytes.len());
    ns.push(SCOPED_MSG_NS_TAG);
    ns.extend_from_slice(scope_bytes);
    ns
}

/// Build the disjoint namespace byte vector for a WASM module's private slots.
pub fn private_module_ns(mid: u32) -> Vec<u8> {
    let mut ns = Vec::with_capacity(6);
    ns.push(PRIVATE_SLOT_NS_TAG);
    ns.push(1);
    ns.extend_from_slice(&mid.to_le_bytes());
    ns
}

/// Build the disjoint namespace byte vector for a native plugin scope's private slots.
pub fn private_scope_ns(owner: ScopeId) -> Vec<u8> {
    let mut ns = Vec::with_capacity(10);
    ns.push(PRIVATE_SLOT_NS_TAG);
    ns.push(0);
    ns.extend_from_slice(&owner.to_le_bytes());
    ns
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FamilyChangeKind {
    Inserted,
    Updated,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyChange<K> {
    pub seq: u64,
    pub key: K,
    pub kind: FamilyChangeKind,
}

/// What a range watch saw since it was last asked, in order; use it as the list it holds.
///
/// A family keeps its last 4,096 changes. A watcher that falls further behind has missed some ([`Self::missed`]): then the
/// list has what differs from what it knew, and every key that is there, but nothing of a key that came and went again.
/// Whoever keeps something per key looks at all of it then. Such a batch is never [`Self::is_empty`], even if it lists nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyChanges<K> {
    changes: Vec<FamilyChange<K>>,
    missed: bool,
}

impl<K> FamilyChanges<K> {
    /// Some changes are not in the list: look at all of the range.
    pub fn missed(&self) -> bool {
        self.missed
    }

    /// Nothing happened: nothing is listed, and nothing was missed.
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty() && !self.missed
    }
}

impl<K> std::ops::Deref for FamilyChanges<K> {
    type Target = [FamilyChange<K>];
    fn deref(&self) -> &[FamilyChange<K>] {
        &self.changes
    }
}

impl<K> IntoIterator for FamilyChanges<K> {
    type Item = FamilyChange<K>;
    type IntoIter = std::vec::IntoIter<FamilyChange<K>>;
    fn into_iter(self) -> Self::IntoIter {
        self.changes.into_iter()
    }
}

impl<'a, K> IntoIterator for &'a FamilyChanges<K> {
    type Item = &'a FamilyChange<K>;
    type IntoIter = std::slice::Iter<'a, FamilyChange<K>>;
    fn into_iter(self) -> Self::IntoIter {
        self.changes.iter()
    }
}

struct FamilyEvent {
    seq: u64,
    key_bytes: Bytes,
    typed_key: Arc<dyn Any + Send + Sync>,
    kind: FamilyChangeKind,
}

fn extract_typed_or_decode_key<K: Key>(typed_key: &dyn Any, key_bytes: &[u8]) -> Option<K> {
    if let Some(k) = typed_key.downcast_ref::<K>() {
        return Some(k.clone());
    }
    K::decode_key(key_bytes).ok()
}

/// Bound on a raw sort-key range scan in [`System::family_range_raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FamilyRangeRawBound {
    Unbounded,
    Included(Vec<u8>),
    Excluded(Vec<u8>),
}

/// Direction, limit, and budget options for [`System::family_range_raw`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FamilyRangeOpts {
    pub limit: usize,
    /// When `true`, take up to `limit` entries starting from the upper end of the range.
    pub from_end: bool,
    /// When `from_end` is `true`: if `descending` is `true`, return entries in descending order;
    /// if `false`, reverse them back into ascending order.
    pub descending: bool,
    /// When `true`, skip reading slot values and return keys only.
    pub keys_only: bool,
    /// Maximum total encoded key+value bytes returned (`0` = unbounded).
    pub max_bytes: usize,
}

/// Outer Codec framing bytes for a range response `Vec<...>`.
pub const FAMILY_RANGE_OUTER_OVERHEAD: usize = 4;
/// Conservative per-row wire + temporary representation overhead (bytes) checked incrementally
/// before allocating or copying each row.
pub const FAMILY_RANGE_ROW_OVERHEAD: usize = 96;

/// One entry returned by [`System::family_range_raw`] (`key` is the `SortEncode`-encoded key).
#[derive(Debug, Clone)]
pub struct FamilyRangeRawItem {
    pub key: Vec<u8>,
    pub value: Option<Bytes>,
}

/// Key-range interest for a reactive window subscription over a [`FamilyIdx`] (`SortEncode` byte order).
///
/// Wake rule (correctness first: a missed wake-up is worse than a spare one):
/// a subscriber is woken on any mutation whose key falls inside its registered interest, and
/// registers a wider bound (or [`Self::All`]) wherever its delivered rows could be affected by
/// keys outside its current slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyRangeInterest {
    /// No key mutation can affect the rows (e.g. `limit == 0` or permission currently revoked).
    /// Still woken on family removal.
    Empty,
    /// Any key mutation wakes the subscriber (`[Unbounded, Unbounded]`).
    All,
    /// Only exact key `k` wakes the subscriber (`[Included(k), Included(k)]`). O(1) lookup.
    Point(Vec<u8>),
    /// Any key `>= lo` wakes the subscriber (`[Included(lo), Unbounded]`). O(log W + matching).
    From(Vec<u8>),
    /// Any key `<= hi` wakes the subscriber (`[Unbounded, Included(hi)]`). O(log W + matching).
    UpTo(Vec<u8>),
    /// Any key inside `(lo, hi)` wakes the subscriber.
    Range { lo: Bound<Vec<u8>>, hi: Bound<Vec<u8>> },
}

impl KeyRangeInterest {
    pub fn from_bounds(lo: Bound<Vec<u8>>, hi: Bound<Vec<u8>>) -> Self {
        if bounds_inverted(&lo, &hi) {
            return Self::Empty;
        }
        match (lo, hi) {
            (Bound::Unbounded, Bound::Unbounded) => Self::All,
            (Bound::Included(a), Bound::Included(b)) if a == b => Self::Point(a),
            (Bound::Included(a), Bound::Unbounded) => Self::From(a),
            (Bound::Unbounded, Bound::Included(b)) => Self::UpTo(b),
            (lo, hi) => Self::Range { lo, hi },
        }
    }
}

pub(crate) fn key_in_raw_bounds(key: &[u8], lo: &Bound<Vec<u8>>, hi: &Bound<Vec<u8>>) -> bool {
    let lo_ok = match lo {
        Bound::Included(s) => key >= s.as_slice(),
        Bound::Excluded(s) => key > s.as_slice(),
        Bound::Unbounded => true,
    };
    let hi_ok = match hi {
        Bound::Included(e) => key <= e.as_slice(),
        Bound::Excluded(e) => key < e.as_slice(),
        Bound::Unbounded => true,
    };
    lo_ok && hi_ok
}

fn remove_sub_from_vec(v: &mut Vec<(u64, Weak<Notify>)>, id: u64) {
    if let Some(pos) = v.iter().position(|(sid, _)| *sid == id) {
        v.swap_remove(pos);
    }
}

fn collect_live_notifies(v: &mut Vec<(u64, Weak<Notify>)>, out: &mut CommitNotify) {
    v.retain(|(_, w)| {
        if let Some(n) = w.upgrade() {
            out.push(n);
            true
        } else {
            false
        }
    });
}

type GeneralRangeEntry = (u64, Bound<Vec<u8>>, Bound<Vec<u8>>, Weak<Notify>);

#[derive(Default)]
struct RangeInterests {
    all: Vec<(u64, Weak<Notify>)>,
    points: HashMap<Vec<u8>, Vec<(u64, Weak<Notify>)>>,
    suffixes: BTreeMap<Vec<u8>, Vec<(u64, Weak<Notify>)>>,
    prefixes: BTreeMap<Vec<u8>, Vec<(u64, Weak<Notify>)>>,
    general: Vec<GeneralRangeEntry>,
    by_id: HashMap<u64, (Weak<Notify>, KeyRangeInterest)>,
}

impl RangeInterests {
    fn detach_from_bucket(&mut self, id: u64, interest: &KeyRangeInterest) {
        match interest {
            KeyRangeInterest::Empty => {}
            KeyRangeInterest::All => remove_sub_from_vec(&mut self.all, id),
            KeyRangeInterest::Point(k) => {
                let empty = if let Some(v) = self.points.get_mut(k) {
                    remove_sub_from_vec(v, id);
                    v.is_empty()
                } else {
                    false
                };
                if empty {
                    self.points.remove(k);
                }
            }
            KeyRangeInterest::From(lo) => {
                let empty = if let Some(v) = self.suffixes.get_mut(lo) {
                    remove_sub_from_vec(v, id);
                    v.is_empty()
                } else {
                    false
                };
                if empty {
                    self.suffixes.remove(lo);
                }
            }
            KeyRangeInterest::UpTo(hi) => {
                let empty = if let Some(v) = self.prefixes.get_mut(hi) {
                    remove_sub_from_vec(v, id);
                    v.is_empty()
                } else {
                    false
                };
                if empty {
                    self.prefixes.remove(hi);
                }
            }
            KeyRangeInterest::Range { .. } => {
                if let Some(pos) = self.general.iter().position(|(sid, ..)| *sid == id) {
                    self.general.swap_remove(pos);
                }
            }
        }
    }

    fn attach_to_bucket(&mut self, id: u64, weak: Weak<Notify>, interest: &KeyRangeInterest) {
        match interest {
            KeyRangeInterest::Empty => {}
            KeyRangeInterest::All => self.all.push((id, weak)),
            KeyRangeInterest::Point(k) => {
                self.points.entry(k.clone()).or_default().push((id, weak));
            }
            KeyRangeInterest::From(lo) => {
                self.suffixes.entry(lo.clone()).or_default().push((id, weak));
            }
            KeyRangeInterest::UpTo(hi) => {
                self.prefixes.entry(hi.clone()).or_default().push((id, weak));
            }
            KeyRangeInterest::Range { lo, hi } => {
                self.general.push((id, lo.clone(), hi.clone(), weak));
            }
        }
    }

    fn collect_matching(&mut self, key_bytes: &[u8], out: &mut CommitNotify) {
        collect_live_notifies(&mut self.all, out);
        if let Some(v) = self.points.get_mut(key_bytes) {
            collect_live_notifies(v, out);
            if v.is_empty() {
                self.points.remove(key_bytes);
            }
        }
        if !self.suffixes.is_empty() {
            let mut empty_keys = Vec::new();
            for (k, v) in self
                .suffixes
                .range_mut::<[u8], _>((Bound::Unbounded, Bound::Included(key_bytes)))
            {
                collect_live_notifies(v, out);
                if v.is_empty() {
                    empty_keys.push(k.clone());
                }
            }
            for k in empty_keys {
                self.suffixes.remove(&k);
            }
        }
        if !self.prefixes.is_empty() {
            let mut empty_keys = Vec::new();
            for (k, v) in self
                .prefixes
                .range_mut::<[u8], _>((Bound::Included(key_bytes), Bound::Unbounded))
            {
                collect_live_notifies(v, out);
                if v.is_empty() {
                    empty_keys.push(k.clone());
                }
            }
            for k in empty_keys {
                self.prefixes.remove(&k);
            }
        }
        if !self.general.is_empty() {
            self.general.retain(|(_, lo, hi, w)| {
                if let Some(n) = w.upgrade() {
                    if key_in_raw_bounds(key_bytes, lo, hi) {
                        out.push(n);
                    }
                    true
                } else {
                    false
                }
            });
        }
    }
}

/// RAII key-range-filtered subscription on a [`FamilyIdx`].
/// Dropping this handle removes its entry from the family immediately with no background task.
/// Holds a `Weak<FamilyIdx>` so watching an empty unmanaged family never blocks pruning.
pub struct FamilyRangeSub {
    fam: Weak<FamilyIdx>,
    fam_id: FamilyId,
    id: u64,
    notify: Arc<Notify>,
}

impl FamilyRangeSub {
    pub fn family_id(&self) -> FamilyId {
        self.fam_id
    }

    pub fn notify(&self) -> &Arc<Notify> {
        &self.notify
    }

    pub fn set_range(&self, interest: KeyRangeInterest) {
        if let Some(fam) = self.fam.upgrade() {
            fam.update_range_sub(self.id, &self.notify, interest);
        }
    }
}

impl Drop for FamilyRangeSub {
    fn drop(&mut self) {
        if let Some(fam) = self.fam.upgrade() {
            fam.remove_range_sub(self.id);
        }
    }
}

pub struct FamilyIdx {
    pub id: FamilyId,
    pub kind: Arc<str>,
    pub ns: Vec<u8>,
    /// `SortEncode`-ordered index (no second copy for sorting).
    pub keys: Mutex<BTreeMap<Vec<u8>, Arc<SlotCore>>>,
    /// Kind wire-shape fingerprint for this family (`0` = unspecified).
    pub shape_fp: AtomicU64,
    pub notify: Arc<Notify>,
    pub change_notify: Arc<Notify>,
    change_seq: AtomicU64,
    /// Changes only with the set of keys ([`Self::keys_seq`]).
    keys_seq: AtomicU64,
    changes: Mutex<VecDeque<FamilyEvent>>,
    interests: Mutex<RangeInterests>,
    interest_count: AtomicUsize,
    next_range_sub_id: AtomicU64,
    pub next_log_key: AtomicU64,
    /// Declaring plugin scope that owns write (`put`/`remove`) rights to this family.
    pub owner_scope: Mutex<Option<ScopeId>>,
    /// Single registered writer actor allowed to mutate this family after setup.
    pub writer_actor: Mutex<Option<ActorId>>,
    /// Serializes concurrent `put`/`remove` mutations on this family (0 lost updates).
    pub write_lock: Mutex<()>,
    /// Scopes that declared a handle to this family ([`System::hold_family`]).
    pub holders: Mutex<HashSet<ScopeId>>,
    /// Told when `holders` changes, once somebody asks ([`Readers::changed`]).
    holders_notify: std::sync::OnceLock<Arc<Notify>>,
    /// Those who use it without a scope ([`System::pin_family`]).
    pins: AtomicUsize,
}

/// Who declared to read a state ([`System::readers`]): for a provider that does its work only while somebody does.
#[derive(Clone)]
pub struct Readers {
    fam: Arc<FamilyIdx>,
    provider: ScopeId,
}
impl Readers {
    /// Whether any scope but the provider's own declared to read it: by an import, or as an input of a handler. It is known
    /// per kind and scope, not per key. A handle that somebody was handed and only calls `get` on declares nothing.
    pub fn any(&self) -> bool {
        self.fam.holders.lock().iter().any(|&s| s != self.provider)
    }
    /// Told whenever a reader comes or goes. Take a listener first and ask [`Self::any`] afterwards, and none is missed.
    pub fn changed(&self) -> Arc<Notify> {
        self.fam.holders_notify.get_or_init(Notify::new).clone()
    }
}

/// See [`System::pin_family`].
pub struct FamilyPin {
    sys: System,
    pub fam: Arc<FamilyIdx>,
}
impl Drop for FamilyPin {
    fn drop(&mut self) {
        if self.fam.pins.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.sys.prune_family(&self.fam, false);
        }
    }
}

fn private_ns(ns: &[u8]) -> Option<&[u8]> {
    (ns.first() == Some(&PRIVATE_SLOT_NS_TAG)).then_some(ns)
}

impl Shaped for SlotCore {
    fn id(&self) -> u64 {
        self.id
    }
    fn kind(&self) -> &Arc<str> {
        &self.kind
    }
    fn private_ns(&self) -> Option<&[u8]> {
        private_ns(&self.family_ns)
    }
    fn shape_fp(&self) -> u64 {
        SlotCore::shape_fp(self)
    }
    fn is_gone(&self) -> bool {
        SlotCore::is_gone(self)
    }
}

impl Shaped for FamilyIdx {
    fn id(&self) -> u64 {
        self.id
    }
    fn kind(&self) -> &Arc<str> {
        &self.kind
    }
    fn private_ns(&self) -> Option<&[u8]> {
        private_ns(&self.ns)
    }
    fn shape_fp(&self) -> u64 {
        FamilyIdx::shape_fp(self)
    }
    fn is_gone(&self) -> bool {
        false
    }
}

impl FamilyIdx {
    /// Whether the family has a row for `key` now.
    pub(crate) fn has_key(&self, key: &[u8]) -> bool {
        self.keys.lock().contains_key(key)
    }
    fn new(id: FamilyId, kind: Arc<str>, ns: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            id,
            kind,
            ns,
            keys: Mutex::new(BTreeMap::new()),
            shape_fp: AtomicU64::new(0),
            notify: Notify::new(),
            change_notify: Notify::new(),
            change_seq: AtomicU64::new(0),
            keys_seq: AtomicU64::new(0),
            changes: Mutex::new(VecDeque::new()),
            interests: Mutex::new(RangeInterests::default()),
            interest_count: AtomicUsize::new(0),
            next_range_sub_id: AtomicU64::new(1),
            next_log_key: AtomicU64::new(0),
            owner_scope: Mutex::new(None),
            writer_actor: Mutex::new(None),
            write_lock: Mutex::new(()),
            holders: Mutex::new(HashSet::new()),
            holders_notify: std::sync::OnceLock::new(),
            pins: AtomicUsize::new(0),
        })
    }

    /// `scope` declared its need of the family, or needs it no more.
    fn set_holder(&self, scope: ScopeId, holds: bool) {
        let changed = {
            let mut h = self.holders.lock();
            if holds { h.insert(scope) } else { h.remove(&scope) }
        };
        // Whoever makes the `Notify` after this look asks for the holders afterwards, and sees this one.
        if changed && let Some(n) = self.holders_notify.get() {
            n.notify();
        }
    }

    /// Create an RAII range-filtered subscription starting at [`KeyRangeInterest::All`].
    pub fn subscribe_range(self: &Arc<Self>) -> FamilyRangeSub {
        let id = self.next_range_sub_id.fetch_add(1, Ordering::Relaxed);
        let notify = Notify::new();
        let weak = Arc::downgrade(&notify);
        {
            let mut g = self.interests.lock();
            g.all.push((id, weak.clone()));
            g.by_id.insert(id, (weak, KeyRangeInterest::All));
            self.interest_count.store(g.by_id.len(), Ordering::Release);
        }
        FamilyRangeSub {
            fam: Arc::downgrade(self),
            fam_id: self.id,
            id,
            notify,
        }
    }

    fn update_range_sub(&self, id: u64, notify: &Arc<Notify>, interest: KeyRangeInterest) {
        let mut g = self.interests.lock();
        let Some((_, old_ref)) = g.by_id.get(&id) else {
            return;
        };
        if *old_ref == interest {
            return;
        }
        let old = if let Some((_, slot)) = g.by_id.get_mut(&id) {
            std::mem::replace(slot, interest.clone())
        } else {
            return;
        };
        g.detach_from_bucket(id, &old);
        g.attach_to_bucket(id, Arc::downgrade(notify), &interest);
    }

    fn remove_range_sub(&self, id: u64) {
        let mut g = self.interests.lock();
        if let Some((_, old)) = g.by_id.remove(&id) {
            g.detach_from_bucket(id, &old);
            self.interest_count.store(g.by_id.len(), Ordering::Release);
        }
    }

    pub fn range_sub_count(&self) -> usize {
        self.interest_count.load(Ordering::Acquire)
    }

    pub(crate) fn notify_all_range_subs(&self) {
        if self.interest_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let live: Vec<Arc<Notify>> = {
            let g = self.interests.lock();
            g.by_id.values().filter_map(|(w, _)| w.upgrade()).collect()
        };
        for n in live {
            n.notify();
        }
    }

    pub fn len(&self) -> usize {
        self.keys.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.lock().is_empty()
    }

    pub fn shape_fp(&self) -> u64 {
        self.shape_fp.load(Ordering::Acquire)
    }

    pub fn check_or_set_shape_fp(&self, fp: u64) -> Result<(), (u64, u64)> {
        if fp == 0 {
            return Ok(());
        }
        match self
            .shape_fp
            .compare_exchange(0, fp, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Ok(()),
            Err(existing) if existing == fp => Ok(()),
            Err(existing) => Err((existing, fp)),
        }
    }

    pub(crate) fn insert_slot(&self, core: Arc<SlotCore>) {
        let mut k = self.keys.lock();
        if k.insert(core.key.clone(), core).is_none() {
            self.keys_seq.fetch_add(1, Ordering::AcqRel);
        }
    }
    /// How often a key came into the family or left it.
    pub fn keys_seq(&self) -> u64 {
        self.keys_seq.load(Ordering::Acquire)
    }

    pub(crate) fn remove_slot_entry(&self, core: &Arc<SlotCore>) {
        let mut k = self.keys.lock();
        if let Some(s) = k.get(&core.key)
            && Arc::ptr_eq(s, core)
        {
            k.remove(&core.key);
            self.keys_seq.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Return raw key changes with `seq > since_seq` (up to `limit` entries) for delta persistence.
    /// Returns `(latest_seq, overflowed, changes)`.
    pub fn changes_since_raw(&self, since_seq: u64, limit: usize) -> (u64, bool, Vec<RawFamilyChange>) {
        let ch = self.changes.lock();
        let latest = self.current_change_seq();
        if since_seq == u64::MAX {
            return (latest, false, Vec::new());
        }
        let oldest = ch.front().map(|e| e.seq).unwrap_or(latest.saturating_add(1));
        if latest > since_seq && oldest > since_seq.saturating_add(1) {
            return (latest, true, Vec::new());
        }
        let mut out = Vec::new();
        let mut last_returned = since_seq;
        for ev in ch.iter() {
            if ev.seq <= since_seq {
                continue;
            }
            if limit > 0 && out.len() >= limit {
                return (last_returned, false, out);
            }
            out.push((ev.seq, ev.kind, ev.key_bytes.to_vec()));
            last_returned = ev.seq;
        }
        (latest, false, out)
    }

    /// Stream raw key changes with `seq > since_seq` (up to `limit` entries) directly by `&[u8]`
    /// reference without allocating an intermediate `Vec` of cloned keys.
    /// Returns `(latest_seq, overflowed)`.
    pub fn changes_since_stream(
        &self,
        since_seq: u64,
        limit: usize,
        mut on_event: impl FnMut(u64, FamilyChangeKind, &[u8]) -> Result<(), CallError>,
    ) -> Result<(u64, bool), CallError> {
        let ch = self.changes.lock();
        let latest = self.current_change_seq();
        if since_seq == u64::MAX {
            return Ok((latest, false));
        }
        let oldest = ch.front().map(|e| e.seq).unwrap_or(latest.saturating_add(1));
        if latest > since_seq && oldest > since_seq.saturating_add(1) {
            return Ok((latest, true));
        }
        let mut emitted = 0usize;
        let mut last_returned = since_seq;
        for ev in ch.iter() {
            if ev.seq <= since_seq {
                continue;
            }
            if limit > 0 && emitted >= limit {
                return Ok((last_returned, false));
            }
            on_event(ev.seq, ev.kind, &ev.key_bytes)?;
            emitted = emitted.saturating_add(1);
            last_returned = ev.seq;
        }
        Ok((latest, false))
    }

    pub fn alloc_log_key(&self) -> u64 {
        self.next_log_key.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn current_change_seq(&self) -> u64 {
        self.change_seq.load(Ordering::Acquire)
    }

    /// Record a family mutation into the bounded delta ring, bump `change_seq`, and collect
    /// `change_notify` plus every matching range subscription without running wakers yet.
    /// Call while holding `mvcc.write_guard()` so `current_change_seq()` and range-filtered
    /// notifications stay linearizable with `keys`/slot commits; call `.notify()` after releasing
    /// the commit guard.
    pub(crate) fn record_change_committed(
        &self,
        kind: FamilyChangeKind,
        key_bytes: Bytes,
        typed_key: Arc<dyn Any + Send + Sync>,
    ) -> CommitNotify {
        let mut ch = self.changes.lock();
        // Allocate `seq` under `self.changes.lock()` so `try_recv` cannot observe a newer
        // `change_seq` and advance `seen_seq` past an in-flight `record_change` push.
        let seq = self.change_seq.fetch_add(1, Ordering::AcqRel) + 1;
        if ch.len() >= FAMILY_CHANGE_CAP {
            ch.pop_front();
        }
        ch.push_back(FamilyEvent {
            seq,
            key_bytes: key_bytes.clone(),
            typed_key,
            kind,
        });
        drop(ch);
        let mut out = CommitNotify::One(self.change_notify.clone());
        if self.interest_count.load(Ordering::Acquire) != 0 {
            self.interests.lock().collect_matching(&key_bytes, &mut out);
        }
        out
    }
}

/// The ids of a set from the oldest to the newest. What ends does so in this order, and the stepped runtime
/// with the same seed always does the same.
fn in_order(ids: &HashSet<u64>) -> Vec<u64> {
    let mut ids: Vec<u64> = ids.iter().copied().collect();
    ids.sort_unstable();
    ids
}

/// Kind, scope and shape of a family that was forgotten.
type GoneFamily = (Arc<str>, Vec<u8>, u64);
type Bridge = Arc<dyn Fn(&Arc<SlotCore>) -> Option<Erased> + Send + Sync>;

type ModCoordRing = (VecDeque<SlotId>, HashMap<SlotId, ExportedCoord>);
type SlotCoordKey = (Arc<str>, Vec<u8>, Vec<u8>);
type SlotMap = Names<SlotCoordKey, SlotCore>;
/// A family has no key. A state can have an empty one.
type OwnerName = (Arc<str>, Vec<u8>, Option<Vec<u8>>);

/// Only the listeners keep a signal alive. The count tells when to discard dead entries.
#[derive(Default)]
struct Signals<K>(Mutex<(HashMap<K, Weak<Notify>>, usize)>);

impl<K: Eq + std::hash::Hash> Signals<K> {
    fn listen(&self, coord: K) -> Arc<Notify> {
        let mut g = self.0.lock();
        let (g, prune_at) = &mut *g;
        if g.len() >= *prune_at {
            g.retain(|_, w| w.strong_count() > 0);
            // As many more come before the next time as were gone through this time.
            *prune_at = (2 * g.len()).max(64);
        }
        if let Some(existing) = g.get(&coord).and_then(|w| w.upgrade()) {
            return existing;
        }
        let n = Notify::new();
        g.insert(coord, Arc::downgrade(&n));
        n
    }

    fn wake(&self, coord: K) {
        let n = {
            let g = &mut self.0.lock().0;
            match g.get(&coord).and_then(|w| w.upgrade()) {
                Some(n) => Some(n),
                None => {
                    g.remove(&coord);
                    None
                }
            }
        };
        if let Some(notify) = n {
            notify.notify();
        }
    }
}

/// A native setup gets fresh scopes and accepts all their declarations at once.
/// A module keeps its scope over a swap, so it accepts each new declaration by id.
/// State and family ids come from the same sequence.
enum Published {
    None,
    Native,
    Module(HashSet<u64>),
}

impl Published {
    fn contains(&self, id: u64) -> bool {
        match self {
            Self::None => false,
            Self::Native => true,
            Self::Module(ids) => ids.contains(&id),
        }
    }

    fn remove(&mut self, id: u64) -> bool {
        match self {
            Self::None => false,
            Self::Native => true,
            Self::Module(ids) => ids.remove(&id),
        }
    }
}

/// Collect names under the scope lock, then wake listeners outside it.
#[derive(Default)]
struct OwnerChanges {
    states: Vec<Arc<SlotCore>>,
    families: Vec<FamilyId>,
}

impl OwnerChanges {
    fn include(&mut self, scope: &ScopeRec) {
        self.states.extend(
            scope
                .slots
                .values()
                .filter(|c| c.shape == "state" && !c.is_family_managed() && scope.published.contains(c.id))
                .cloned(),
        );
        self.families
            .extend(scope.owned_families.iter().filter(|&&id| scope.published.contains(id)));
    }

    fn wake(mut self, sys: &System) {
        let Some(signals) = sys.owner_changes.get() else { return };
        self.states.sort_unstable_by_key(|c| c.id);
        self.families.sort_unstable();
        for c in self.states {
            signals.wake((c.kind.clone(), c.family_ns.clone(), Some(c.key.clone())));
        }
        for id in self.families {
            let family = sys.families_by_id.lock().get(&id).cloned();
            if let Some(f) = family {
                signals.wake((f.kind.clone(), f.ns.clone(), None));
            }
        }
    }
}

type FamMap = Names<(Arc<str>, Vec<u8>), FamilyIdx>;
type NamedTimerMap = HashMap<(ScopeId, String), (u64, Arc<ActorRec>)>;

/// Host permission hook consulted when a native plugin scope opts into host grant gating.
pub trait SystemPermCheck: Send + Sync {
    fn check(&self, module: &str, kind: &str, key_bytes: &[u8], dir: &str) -> Result<(), Refusal>;
    fn check_family_any(&self, module: &str, kind: &str, dir: &str) -> Result<(), Refusal>;
    /// Side-effect-free grant presence check (does not consume rate-limit budget or increment refusal counters).
    fn has_grant(&self, module: &str, kind: &str, key_bytes: &[u8], dir: &str) -> bool;
    /// Side-effect-free family grant presence check (does not consume rate-limit budget or increment refusal counters).
    fn has_family_grant(&self, module: &str, kind: &str, dir: &str) -> bool;
    /// Side-effect-free presence check matching any key or family grant for `(module, kind, dir)`.
    fn has_any_grant_for_kind(&self, module: &str, kind: &str, dir: &str) -> bool {
        self.has_grant(module, kind, &[], dir) || self.has_family_grant(module, kind, dir)
    }
    /// Purge instance-scoped grants and rate-limit state when a gated module scope is unloaded.
    fn on_module_unloaded(&self, _module: &str) {}
    /// Reset only sliding-window rate-limit counts when a gated module setup fails
    /// (pre-load grants survive a failed load and attach to the next successful load under that name).
    fn on_module_load_failed(&self, _module: &str) {}
    fn notify(&self) -> Arc<Notify>;
}

pub struct Sys {
    pub rt: Rt,
    pub ledger: Arc<Ledger>,
    pub account_totals: Arc<AccountTotals>,
    pub mvcc: Arc<MvccState>,
    sys_reg_key: AtomicU64,
    slots: Mutex<SlotMap>,
    slots_by_id: Mutex<HashMap<SlotId, Weak<SlotCore>>>,
    gone_reasons: Mutex<(VecDeque<SlotId>, HashMap<SlotId, String>)>,
    /// Per-owner-module bounded exported slot coordinate rings so imports follow the name
    /// (isolated per owner module so one module cannot evict another's coordinates).
    exported_coords: Mutex<(HashMap<u32, ModCoordRing>, HashMap<SlotId, u32>)>,
    /// Weak rebirth notifiers woken whenever a live exported slot is created or adopted at
    /// `(kind, ns, key)` (`Weak<Notify>` auto-prunes once watchers drop).
    slot_rebirth: Signals<SlotCoordKey>,
    owner_changes: OnceLock<Signals<OwnerName>>,
    families: Mutex<FamMap>,
    families_by_id: Mutex<HashMap<FamilyId, Arc<FamilyIdx>>>,
    /// Bounded FIFO tombstone ring of recently removed family IDs (matching `gone_reasons` /
    /// `GONE_REASON_CAP`) so stale `FamilyRead` handles report `CallError::Gone` instead of
    /// `CallError::InvalidHandle` while keeping memory bounded across dynamic churn.
    /// Each with its name and shape: a handle taken outside any scope finds the family of the same name again.
    gone_families: Mutex<(VecDeque<FamilyId>, HashMap<FamilyId, GoneFamily>)>,
    pub scopes: Mutex<HashMap<ScopeId, ScopeRec>>,
    pub actors: Mutex<HashMap<ActorId, Arc<ActorRec>>>,
    /// Authoritative module ID -> loader instance name table (for per-instance storage isolation).
    pub module_names: Mutex<HashMap<u32, Arc<str>>>,
    /// Woken whenever modules load/unload or exported slots/families appear/disappear.
    pub module_lifecycle_notify: Arc<Notify>,
    bridges: Mutex<HashMap<Arc<str>, (std::any::TypeId, Bridge)>>,
    ids: AtomicU64,
    pub root: ScopeId,
    /// Every slot ever created, weakly, for leak checks.
    pub all_slots: Mutex<Vec<Weak<SlotCore>>>,
    pub stop_timeout: std::time::Duration,
    pub decls: Mutex<HashMap<ActorId, Vec<crate::func::ActorDecl>>>,
    /// Configurable per-sender maximum share (%) of a target mailbox's capacity usable as
    /// uncommitted staged-`tell` reservations (default 25%, min 1 slot).
    pub staged_tell_sender_share_pct: AtomicUsize,
    /// Configurable total maximum share (%) of a target mailbox's capacity usable as uncommitted
    /// staged-`tell` reservations across all senders combined (default 50%, min 1 slot).
    pub staged_tell_total_share_pct: AtomicUsize,
    /// Bytes currently held by live `RuntimeSnapshot` values.
    pub snapshot_held_bytes: AtomicUsize,
    /// Total equal-value publishes skipped as no-ops across this runtime.
    pub noop_publishes: AtomicU64,
    /// Total receiver decode failures recorded across all slots in this runtime, and states that
    /// came back different from what was written ([`crate::state_check`]).
    pub total_decode_failures: AtomicU64,
    pub(crate) state_checks: crate::state_check::StateChecks,
    /// Per-source bounded diagnostic log of receiver decode failures (each naming the failing kind).
    pub decode_failure_logs: Mutex<PerSourceLog>,
    /// Count of errors where a handler waited on a timer (`sleep` or `sleep_periodic`) while
    /// holding uncommitted staged writes, sends, spawns, or group state.
    pub uncommitted_timer_wait_errors: AtomicU64,
    /// Per-source bounded diagnostic log of uncommitted-timer-wait errors.
    pub uncommitted_timer_wait_logs: Mutex<PerSourceLog>,
    /// Count of staged one-way sends whose target went `Gone` (or failed) at handler commit time.
    pub commit_send_failures: AtomicU64,
    /// Per-source bounded diagnostic log of commit-time one-way send failures.
    pub commit_send_failure_logs: Mutex<PerSourceLog>,
    /// Active named handler timers keyed by `(plugin_scope, timer_key) -> (generation, timer_actor)`.
    pub named_timers: Mutex<NamedTimerMap>,
    /// Monotonic generation counter for named handler timers so firing cleanup never removes a
    /// freshly re-armed generation of the same key.
    pub named_timer_gen: AtomicU64,
    /// Recently failed slots (e.g. native plugin start failed) so held handles observe
    /// `Status::Failed(reason)` rather than `Status::Gone(...)`.
    pub failed_reasons: Mutex<(VecDeque<SlotId>, HashMap<SlotId, String>)>,
    /// Optional host permission hook (`Grants`) + per-scope gated module name.
    pub perm_hook: Mutex<Option<Arc<dyn SystemPermCheck>>>,
    pub gated_scopes: Mutex<HashMap<ScopeId, String>>,
    /// Whether any scope was ever bound to a module's grants. It stays set: what a bound plugin leaves behind (a drop, the rest
    /// of a poll) still acts for that module when its scope is gone.
    pub has_gated_scopes: AtomicBool,
    /// Handler decline: for each parked group member, the slot it serves (whose mailbox holds
    /// the declined input) and the slot whose room it waits for. Touched only when a handler
    /// declines or a parked input is offered again.
    pub parked_on: Mutex<HashMap<SlotId, SlotId>>,
    /// Handler decline counters: inputs declined and parked, offered again, and declines refused
    /// (answered `Full`), with the last refusals' reasons.
    pub declines: AtomicU64,
    pub decline_reoffers: AtomicU64,
    pub declines_refused: AtomicU64,
    pub decline_refusal_logs: Mutex<VecDeque<String>>,
    /// Handlers that were answered `Full` and ended well all the same, and handlers that ended with
    /// `Full` where nobody waits for the answer, so their input is lost, by handler and target:
    /// how often. At most `FULL_PASSED_OVER_KEPT` pairs.
    pub full_passed_over: Mutex<BTreeMap<(String, String), u64>>,
    /// The posts there are ([`Self::watch_post`]).
    posts: Mutex<Vec<std::sync::Weak<dyn crate::post::PostWatch>>>,
    /// Members on their way, for requests handed on to them ([`crate::coming`]). Taken before any slot,
    /// scope or mailbox lock.
    pub(crate) coming: Mutex<crate::coming::Coming>,
    /// Modules without an instance that will have one again ([`System::module_is_between`]). A leaf lock.
    pub(crate) modules_between: Mutex<HashSet<u32>>,
    /// Children of a `for_each_in` on their way out ([`System::children_leaving`]).
    pub(crate) leaving: AtomicUsize,
}

/// Per-slot operational and call-latency snapshot (`core/SlotFacts@1`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DetailedSlotFacts {
    pub label: String,
    pub kind: String,
    pub key_hex: String,
    pub shape: String,
    pub status: String,
    pub owner_module: Option<String>,
    pub accepted: u64,
    pub answered: u64,
    pub failed: u64,
    pub timed_out: u64,
    pub drops_full: u64,
    pub dropped_oldest: u64,
    pub superseded: u64,
    pub max_depth: u64,
    pub decode_failures: u64,
    pub noop_publishes: u64,
    pub calls: u64,
    pub inflight: u64,
    pub max_call_ms: u64,
    pub total_call_us: u64,
}

/// Per-slot runtime facts snapshot (including decode failure and no-op publish counts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotFacts {
    pub kind: String,
    pub shape: String,
    pub key_len: usize,
    pub decode_failures: u64,
    pub noop_publishes: u64,
}

impl Drop for Sys {
    fn drop(&mut self) {
        unregister_sys(self.sys_reg_key.load(Ordering::Acquire));
    }
}

#[derive(Clone)]
pub struct System(pub Arc<Sys>);

impl std::ops::Deref for System {
    type Target = Sys;
    fn deref(&self) -> &Sys {
        &self.0
    }
}

impl Sys {
    pub fn sys_key(&self) -> u64 {
        self.sys_reg_key.load(Ordering::Acquire)
    }
}

impl System {
    pub fn new(rt: Rt) -> System {
        let ledger = Arc::new(Ledger::new());
        let mvcc = MvccState::with_order_seq(ledger.shared_order_seq());
        let s = Sys {
            rt,
            ledger,
            account_totals: AccountTotals::new(),
            mvcc,
            sys_reg_key: AtomicU64::new(0),
            slots: Default::default(),
            slots_by_id: Default::default(),
            gone_reasons: Mutex::new((VecDeque::new(), HashMap::new())),
            exported_coords: Mutex::new((HashMap::new(), HashMap::new())),
            slot_rebirth: Default::default(),
            owner_changes: OnceLock::new(),
            families: Default::default(),
            families_by_id: Default::default(),
            gone_families: Mutex::new((VecDeque::new(), HashMap::new())),
            scopes: Default::default(),
            actors: Default::default(),
            module_names: Default::default(),
            module_lifecycle_notify: Notify::new(),
            bridges: Default::default(),
            ids: AtomicU64::new(10),
            root: 1,
            all_slots: Default::default(),
            stop_timeout: std::time::Duration::from_secs(2),
            decls: Default::default(),
            staged_tell_sender_share_pct: AtomicUsize::new(DEFAULT_STAGED_TELL_SENDER_SHARE_PCT),
            staged_tell_total_share_pct: AtomicUsize::new(DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT),
            snapshot_held_bytes: AtomicUsize::new(0),
            noop_publishes: AtomicU64::new(0),
            total_decode_failures: AtomicU64::new(0),
            state_checks: Default::default(),
            decode_failure_logs: Mutex::new(PerSourceLog::default()),
            uncommitted_timer_wait_errors: AtomicU64::new(0),
            uncommitted_timer_wait_logs: Mutex::new(PerSourceLog::default()),
            commit_send_failures: AtomicU64::new(0),
            commit_send_failure_logs: Mutex::new(PerSourceLog::default()),
            named_timers: Mutex::new(HashMap::new()),
            named_timer_gen: AtomicU64::new(1),
            failed_reasons: Mutex::new((VecDeque::new(), HashMap::new())),
            perm_hook: Mutex::new(None),
            gated_scopes: Mutex::new(HashMap::new()),
            has_gated_scopes: AtomicBool::new(false),
            parked_on: Mutex::new(HashMap::new()),
            declines: AtomicU64::new(0),
            decline_reoffers: AtomicU64::new(0),
            declines_refused: AtomicU64::new(0),
            decline_refusal_logs: Mutex::new(VecDeque::new()),
            full_passed_over: Mutex::new(BTreeMap::new()),
            posts: Mutex::new(Vec::new()),
            coming: Default::default(),
            modules_between: Default::default(),
            leaving: AtomicUsize::new(0),
        };
        s.scopes.lock().insert(
            1,
            ScopeRec {
                id: 1,
                name: "system".into(),
                parent: None,
                children: HashSet::new(),
                actors: HashSet::new(),
                slots: HashMap::new(),
                owned_families: HashSet::new(),
                held_families: HashSet::new(),
                module: None,
                module_name: None,
                restarted_in_place: false,
                failures: EventChan::new(),
                stopping: false,
                published: Published::None,
                stopped: false,
                failed_reason: None,
            },
        );
        let arc = Arc::new(s);
        let key = register_sys(Arc::downgrade(&arc));
        arc.sys_reg_key.store(key, Ordering::Release);
        System(arc)
    }

    pub fn sys_key(&self) -> u64 {
        self.sys_reg_key.load(Ordering::Acquire)
    }

    pub fn set_staged_tell_sender_share_pct(&self, pct: usize) {
        self.staged_tell_sender_share_pct
            .store(pct.clamp(1, 100), Ordering::Relaxed);
    }

    pub fn staged_tell_sender_share_pct(&self) -> usize {
        self.staged_tell_sender_share_pct.load(Ordering::Relaxed)
    }

    pub fn set_staged_tell_total_share_pct(&self, pct: usize) {
        self.staged_tell_total_share_pct
            .store(pct.clamp(1, 100), Ordering::Relaxed);
    }

    pub fn staged_tell_total_share_pct(&self) -> usize {
        self.staged_tell_total_share_pct.load(Ordering::Relaxed)
    }

    fn new_mailbox<Q: Send + 'static, R: Send + 'static>(&self, cap: usize, ov: Overload) -> Arc<Mailbox<Q, R>> {
        let mb = Mailbox::<Q, R>::new(cap, ov, self.ledger.clone());
        mb.set_reserve_share_pct(self.staged_tell_sender_share_pct());
        mb.set_reserve_total_share_pct(self.staged_tell_total_share_pct());
        mb
    }

    pub fn handle_id(&self, core: &SlotCore) -> HandleId {
        HandleId {
            sys: self.sys_key(),
            slot: core.id,
        }
    }

    /// Short-lived, reentrancy-safe read guard on the atomic commit gate.
    /// Hold only while capturing handler starting inputs, a single `FamilyRead` scan, or a
    /// `Runtime::snapshot().capture()` — never across user code or `.await`.
    pub fn commit_read_guard(&self) -> CommitReadGuard<'_> {
        self.mvcc.read_guard()
    }

    /// Short-lived, reentrancy-safe exclusive write guard on the atomic commit gate.
    pub fn commit_write_guard(&self) -> crate::chan::state::CommitWriteGuard<'_> {
        self.mvcc.write_guard()
    }

    /// Register or fetch the weak rebirth notifier for `(kind, ns, key)` (imports follow the name).
    pub fn slot_rebirth_notify(&self, kind: &str, ns: &[u8], key: &[u8]) -> Arc<Notify> {
        self.slot_rebirth.listen((kind.into(), ns.to_vec(), key.to_vec()))
    }

    fn notify_slot_rebirth(&self, kind: &Arc<str>, ns: &[u8], key: &[u8]) {
        self.slot_rebirth.wake((kind.clone(), ns.to_vec(), key.to_vec()));
    }

    /// Follow a state by name. A handle can be wired even during the gap between owners.
    pub fn watch_state_owner(&self, slot: SlotId) -> Result<Arc<Notify>, CallError> {
        let name = match self.slot_by_id(slot) {
            Ok(core) => (core.kind.clone(), core.family_ns.clone(), Some(core.key.clone())),
            Err(e) => {
                let coord = self.exported_coord(slot).ok_or(e)?;
                (coord.kind, coord.ns, Some(coord.key))
            }
        };
        Ok(self.owner_changes.get_or_init(Default::default).listen(name))
    }

    /// Like [`Self::watch_state_owner`], for the whole family.
    pub fn watch_family_owner(&self, id: FamilyId) -> Result<Arc<Notify>, CallError> {
        let name = match self.family_by_id(id) {
            Ok(fam) => (fam.kind.clone(), fam.ns.clone(), None),
            Err(e) => {
                let (kind, ns, _) = self.gone_families.lock().1.get(&id).cloned().ok_or(e)?;
                (kind, ns, None)
            }
        };
        Ok(self.owner_changes.get_or_init(Default::default).listen(name))
    }

    fn exported_coord(&self, slot: SlotId) -> Option<ExportedCoord> {
        let g = self.exported_coords.lock();
        let module = g.1.get(&slot)?;
        g.0.get(module)?.1.get(&slot).cloned()
    }

    fn record_exported_coord(&self, core: &SlotCore) {
        if core.visibility() != Visibility::Exported {
            return;
        }
        let owner_mod = core.module().unwrap_or(0);
        let cap = if owner_mod == 0 {
            NATIVE_EXPORTED_COORD_CAP
        } else {
            PER_MOD_EXPORTED_COORD_CAP
        };
        let mut g = self.exported_coords.lock();
        let (by_owner, owners) = &mut *g;
        if owners.contains_key(&core.id) {
            return;
        }
        let ring = by_owner
            .entry(owner_mod)
            .or_insert_with(|| (VecDeque::new(), HashMap::new()));
        if ring.0.len() >= cap
            && let Some(old) = ring.0.pop_front()
        {
            ring.1.remove(&old);
            owners.remove(&old);
        }
        ring.0.push_back(core.id);
        ring.1.insert(
            core.id,
            ExportedCoord {
                kind: core.kind.clone(),
                ns: core.family_ns.clone(),
                key: core.key.clone(),
                shape: core.shape,
            },
        );
        owners.insert(core.id, owner_mod);
        drop(g);
        self.module_lifecycle_notify.notify();
    }

    pub fn slot_by_id(&self, slot: SlotId) -> Result<Arc<SlotCore>, CallError> {
        if let Some(weak) = self.slots_by_id.lock().get(&slot).cloned()
            && let Some(core) = weak.upgrade()
        {
            if let Some(reason) = core.gone_reason() {
                return Err(CallError::Gone(reason));
            }
            return Ok(core);
        }
        if let Some(reason) = self.failed_reasons.lock().1.get(&slot).cloned() {
            return Err(CallError::Failed(reason));
        }
        let reason = self
            .gone_reasons
            .lock()
            .1
            .get(&slot)
            .cloned()
            .unwrap_or_else(|| "no slot has this id: it was removed long ago, or never made here".into());
        Err(CallError::Gone(reason))
    }

    /// Resolve `slot` so imports follow the name: returns the live original slot if still present,
    /// or reconnects to a newly loaded exported slot at the same `(kind, ns, key, shape)` if the
    /// original was unloaded and replaced.
    pub fn slot_by_id_following(&self, slot: SlotId) -> Result<Arc<SlotCore>, CallError> {
        match self.slot_by_id(slot) {
            Ok(core) => Ok(core),
            Err(orig_err) => {
                if let Some(c) = self.exported_coord(slot)
                    && let Some(live) = self.lookup_ns(&c.kind, &c.ns, &c.key)
                    && !live.is_gone()
                    && live.shape == c.shape
                    && live.visibility() == Visibility::Exported
                {
                    return Ok(live);
                }
                Err(orig_err)
            }
        }
    }

    // WriteTxn staging & atomic commit

    /// Stage a typed state write into `txn` (ownership must already be verified by caller).
    pub fn stage_state_typed<T: StateKind + Codec>(
        &self,
        txn: &mut WriteTxn,
        core: Arc<SlotCore>,
        cell: Arc<CellOf<T>>,
        val: Arc<T>,
        cause: Option<Cause>,
    ) {
        let typed: Arc<dyn Any + Send + Sync> = val.clone();
        let slot_id = core.id;
        let setup_scope = crate::seam::current_setup_scope();
        let actor_id = {
            let cur = crate::seam::current_actor();
            if cur != 0 {
                cur
            } else if setup_scope != 0 {
                // Setup-phase init write (`enter_setup_scope(scope)` + `enter_actor(0)`):
                // preserve `actor_id = 0` even when staged inside a handler's active `WriteTxn`
                // (e.g. dynamic `ctx.mount(...)` calling `s.state_with(...)`).
                0
            } else {
                txn.actor_id
            }
        };
        txn.stage_state(
            slot_id,
            StagedStateWrite {
                core: core.clone(),
                actor_id,
                setup_scope,
                value: StagedValue::Typed(typed, |v| v.downcast_ref::<T>().map(Codec::to_bytes)),
                apply: Box::new(move |_sys| {
                    if core.check_write(crate::seam::current_actor()).is_err() {
                        return (false, None, None, None);
                    }
                    // Who asks for the bytes of this version has them written out then, once (`StateBridge`).
                    cell.put_shared_if_changed_quiet_committed(val, cause, crate::kind::unchanged, |v| {
                        crate::kind::copy_of(v).ok()
                    })
                }),
            },
        );
    }

    /// Stage a raw-bytes erased state write into `txn` (ownership must already be verified).
    pub fn stage_state_erased(
        &self,
        txn: &mut WriteTxn,
        core: Arc<SlotCore>,
        st: Arc<dyn ErasedState>,
        bytes_vec: Vec<u8>,
        cause: Option<Cause>,
    ) {
        let slot_id = core.id;
        let bytes = Bytes::new(bytes_vec);
        let written = bytes.clone();
        let setup_scope = crate::seam::current_setup_scope();
        let actor_id = {
            let cur = crate::seam::current_actor();
            if cur != 0 {
                cur
            } else if setup_scope != 0 {
                // Setup-phase init write (`enter_setup_scope(scope)` + `enter_actor(0)`):
                // preserve `actor_id = 0` even when staged inside a handler's active `WriteTxn`
                // (e.g. dynamic `ctx.mount(...)` calling `s.state_with(...)`).
                0
            } else {
                txn.actor_id
            }
        };
        txn.stage_state(
            slot_id,
            StagedStateWrite {
                core,
                actor_id,
                setup_scope,
                value: StagedValue::Bytes(bytes),
                apply: Box::new(move |_sys| {
                    st.publish_quiet_committed(&written, cause)
                        .unwrap_or((false, None, None, None))
                }),
            },
        );
    }

    /// Stage a typed family put into `txn` (family writer ownership must already be verified).
    pub fn stage_family_put_typed<T: StateKind + Codec>(
        &self,
        txn: &mut WriteTxn,
        fam: Arc<FamilyIdx>,
        owner: ScopeId,
        key: T::Key,
        val: T,
    ) {
        let kb = key.encode_key();
        let bytes = Bytes::new(val.to_bytes());
        let bytes_for_apply = bytes.clone();
        let arc_val = Arc::new(val);
        let typed_val: Arc<dyn Any + Send + Sync> = arc_val.clone();
        let typed_key: Arc<dyn Any + Send + Sync> = Arc::new(key);
        let fam_id = fam.id;
        txn.stage_family_op(
            fam_id,
            kb.clone(),
            StagedFamilyOp::Put {
                fam,
                owner,
                key_bytes: kb,
                typed_key,
                bytes,
                typed_val: Some(typed_val),
                apply: Box::new(move |sys, fam, owner, kb, tk| {
                    let v = match Arc::try_unwrap(arc_val) {
                        Ok(v) => v,
                        Err(_) => T::from_bytes(&bytes_for_apply).map_err(|e| CallError::Decode(e.0))?,
                    };
                    sys.apply_family_put_typed_locked::<T>(fam, owner, kb, tk, v, bytes_for_apply)
                }),
            },
        );
    }

    /// Stage a raw-bytes family put into `txn` (`key` is `SortEncode`-encoded).
    pub fn stage_family_put_raw(
        &self,
        txn: &mut WriteTxn,
        fam: Arc<FamilyIdx>,
        owner: ScopeId,
        key: Vec<u8>,
        bytes: Bytes,
    ) {
        let bytes_for_apply = bytes.clone();
        let typed_key: Arc<dyn Any + Send + Sync> = Arc::new(key.clone());
        let fam_id = fam.id;
        txn.stage_family_op(
            fam_id,
            key.clone(),
            StagedFamilyOp::Put {
                fam,
                owner,
                key_bytes: key,
                typed_key,
                bytes,
                typed_val: None,
                apply: Box::new(move |sys, fam, owner, kb, tk| {
                    sys.apply_family_put_raw_locked(fam, owner, kb, tk, bytes_for_apply)
                }),
            },
        );
    }

    /// Stage a family remove into `txn` (family writer ownership must already be verified).
    pub fn stage_family_remove(&self, txn: &mut WriteTxn, fam: Arc<FamilyIdx>, owner: ScopeId, key: Vec<u8>) {
        let fam_id = fam.id;
        txn.stage_family_op(
            fam_id,
            key.clone(),
            StagedFamilyOp::Remove {
                fam,
                owner,
                key_bytes: key,
            },
        );
    }

    fn commit_deferred_sends(&self, sends: &mut Vec<DeferredSend>) {
        for ds in sends.drain(..) {
            let res = match ds.commit {
                DeferredCommit::Plain(c) => c(),
                DeferredCommit::At(c) => c(&self.rt),
            };
            if let Err(err) = res {
                let target = match &ds.target {
                    DeferredTarget::Label(l) => l.clone(),
                    DeferredTarget::Slot(core) => core.label(),
                };
                self.record_commit_send_failure(ds.sender_actor, ds.sender_mod, &target, &err);
            }
        }
    }

    /// Commit a handler's `WriteTxn` in place while reusing its `deferred_sends` allocation across
    /// pure message-passing turns (no allocation when no state/family/spawn was staged).
    pub fn commit_txn_reusing(&self, txn_lock: &Mutex<WriteTxn>, actor_id: ActorId) {
        let fast = {
            let mut t = txn_lock.lock();
            if t.rare.is_none() {
                t.holds_group_state = false;
                t.staged_suspensions = 0;
                if t.deferred_sends.is_empty() {
                    return;
                }
                Ok(std::mem::take(&mut t.deferred_sends))
            } else {
                Err(std::mem::replace(&mut *t, WriteTxn::new(actor_id)))
            }
        };
        match fast {
            Ok(mut sends) => {
                let _suspend = crate::seam::suspend_txn();
                self.commit_deferred_sends(&mut sends);
                if sends.capacity() <= 8 {
                    let mut t = txn_lock.lock();
                    if t.deferred_sends.is_empty() && t.deferred_sends.capacity() == 0 {
                        t.deferred_sends = sends;
                    }
                }
            }
            Err(committed) => {
                self.commit_txn(committed);
            }
        }
    }

    /// Atomically commit all staged state writes, family puts/removes, log sequence numbers,
    /// staged spawns, and reserved one-way sends/emits at one commit point.
    /// Superseded values are dropped immediately under `commit_lock.write()` (no version chains).
    pub fn commit_txn(&self, txn: WriteTxn) {
        let after = self.commit_writes(txn);
        self.after_commit(after);
    }

    /// The first half of [`Self::commit_txn`]: everything is written, and who watches it is woken. For who must do more
    /// before anything else is committed; [`Self::after_commit`] is due then.
    pub fn commit_writes(&self, mut txn: WriteTxn) -> AfterCommit {
        let mut staged_spawns: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
        let mut at_commit: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
        let mut transient_slots: Vec<Arc<SlotCore>> = Vec::new();
        if let Some(mut rare) = txn.rare.take() {
            at_commit = std::mem::take(&mut rare.at_commit);
            staged_spawns = std::mem::take(&mut rare.staged_spawns);
            transient_slots = std::mem::take(&mut rare.transient_slots.0);
            if !rare.answered_full.is_empty() {
                self.record_full_passed_over(txn.actor_id, &rare.answered_full);
            }
            let has_writes =
                !rare.state_writes.is_empty() || !rare.family_ops.is_empty() || !rare.log_next_keys.is_empty();
            if has_writes {
                let mut notifiers: Vec<Arc<Notify>> = Vec::new();
                let mut write_hooks: Vec<Arc<dyn Fn() + Send + Sync>> = Vec::new();
                let mut fam_notifies: Vec<CommitNotify> = Vec::new();
                let mut removed_slots: Vec<Arc<SlotCore>> = Vec::new();
                let mut newly_ready: Vec<Arc<SlotCore>> = Vec::new();

                {
                    let _commit_guard = self.mvcc.write_guard();

                    for sid in rare.state_order {
                        if let Some(w) = rare.state_writes.remove(&sid) {
                            // Setup-staged writes (`w.actor_id == 0 && w.setup_scope != 0`) were
                            // already validated before staging; if the same `build()` / `stroma_init`
                            // subsequently spawned a producer actor for this slot under `w.setup_scope`,
                            // authorize commit under that actor so `state_with` + `group`/`actor_to`
                            // commits atomically at setup end.
                            let effective_actor = if w.actor_id == 0 && w.setup_scope != 0 {
                                // Never nest `actors.lock()` inside `scopes.lock()` or vice versa
                                // (`new_actor` acquires `scopes -> actors`): copy `prod` and `ascope`
                                // and release each lock before calling `is_scope_descendant`.
                                let prod = *w.core.producer.lock();
                                prod.filter(|aid| {
                                    let ascope = self.actors.lock().get(aid).map(|a| a.scope);
                                    ascope.is_some_and(|sc| self.is_scope_descendant(sc, w.setup_scope))
                                })
                                .unwrap_or(0)
                            } else {
                                w.actor_id
                            };
                            let _ag = crate::seam::enter_actor(effective_actor);
                            let _ssg = crate::seam::enter_setup_scope(w.setup_scope);
                            let (changed, notif, commit_notif, hook) = (w.apply)(self);
                            if !changed {
                                self.record_noop_publish(&w.core);
                            }
                            if matches!(w.core.status(), Status::Empty | Status::Starting) {
                                newly_ready.push(w.core);
                            }
                            if let Some(n) = notif {
                                notifiers.push(n);
                            }
                            if let Some(n) = commit_notif {
                                fam_notifies.push(n);
                            }
                            if let Some(h) = hook {
                                write_hooks.push(h);
                            }
                        }
                    }

                    rare.family_sorted_puts.clear();
                    rare.family_keys_touched.clear();
                    for kpair in rare.family_order {
                        if let Some(op) = rare.family_ops.remove(&kpair) {
                            match op {
                                StagedFamilyOp::Put {
                                    fam,
                                    owner,
                                    key_bytes,
                                    typed_key,
                                    apply,
                                    ..
                                } => {
                                    let _fam_guard = fam.write_lock.lock();
                                    if let Ok(eff) = apply(self, &fam, owner, key_bytes.clone(), typed_key.clone()) {
                                        if let Some(n) = eff.slot_notify {
                                            notifiers.push(n);
                                        }
                                        if let Some(n) = eff.commit_notify {
                                            fam_notifies.push(n);
                                        }
                                        if let Some(h) = eff.write_hook {
                                            write_hooks.push(h);
                                        }
                                        if eff.inserted {
                                            fam_notifies.push(CommitNotify::One(fam.notify.clone()));
                                            // Bump `change_seq` atomically inside `mvcc.write_guard()`.
                                            let ch_notify = fam.record_change_committed(
                                                FamilyChangeKind::Inserted,
                                                Bytes::new(key_bytes),
                                                typed_key,
                                            );
                                            fam_notifies.push(ch_notify);
                                        }
                                        if let Some(c) = eff.mark_ready {
                                            newly_ready.push(c);
                                        }
                                    }
                                }
                                StagedFamilyOp::Remove { fam, owner, key_bytes } => {
                                    let _fam_guard = fam.write_lock.lock();
                                    if let Some(existing) = self.lookup_ns(&fam.kind, &fam.ns, &key_bytes)
                                        && existing.is_family_managed()
                                        && existing.visibility() != Visibility::Private
                                        && existing.producer.lock().is_none()
                                        && existing.family_ns == fam.ns
                                        && *existing.owner.lock() == owner
                                    {
                                        {
                                            let mut slots = self.slots.lock();
                                            if let Some(s) = slots.get(&(
                                                existing.kind.clone(),
                                                existing.family_ns.clone(),
                                                existing.key.clone(),
                                            )) && Arc::ptr_eq(s, &existing)
                                            {
                                                slots.remove(&(
                                                    existing.kind.clone(),
                                                    existing.family_ns.clone(),
                                                    existing.key.clone(),
                                                ));
                                            }
                                        }
                                        fam.remove_slot_entry(&existing);
                                        fam_notifies.push(CommitNotify::One(fam.notify.clone()));
                                        let ch_notify = fam.record_change_committed(
                                            FamilyChangeKind::Removed,
                                            Bytes::from_slice(&existing.key),
                                            existing.typed_key.clone(),
                                        );
                                        fam_notifies.push(ch_notify);
                                        removed_slots.push(existing);
                                    }
                                }
                            }
                        }
                    }

                    for (_, (fam, next_seq)) in rare.log_next_keys {
                        fam.next_log_key.fetch_max(next_seq, Ordering::AcqRel);
                    }

                    self.mvcc.bump_seq();

                    for c in newly_ready {
                        if matches!(c.status(), Status::Empty | Status::Starting) {
                            c.set_status(Status::Ready);
                        }
                    }
                    for core in removed_slots {
                        self.finalize_removed_slot(&core, "removed from family");
                    }
                }

                for n in notifiers {
                    n.notify();
                }
                for h in write_hooks {
                    h();
                }
                for n in fam_notifies {
                    n.notify();
                }
            }
        }

        AfterCommit {
            txn,
            staged_spawns,
            at_commit,
            transient_slots,
        }
    }

    /// The second half: timers, sends, and what waits for the commit (`funga_stroma::at_commit`).
    pub fn after_commit(&self, after: AfterCommit) {
        let AfterCommit {
            mut txn,
            staged_spawns,
            at_commit,
            transient_slots,
        } = after;
        // Dispatch staged spawns and reserved one-way sends/emits outside any active `WriteTxn`.
        if !staged_spawns.is_empty() || !txn.deferred_sends.is_empty() {
            let _suspend = crate::seam::suspend_txn();
            for spawn in staged_spawns {
                spawn();
            }
            self.commit_deferred_sends(&mut txn.deferred_sends);
        }
        if !at_commit.is_empty() {
            let _suspend = crate::seam::suspend_txn();
            for f in at_commit {
                f();
            }
        }
        for core in transient_slots {
            self.settle_unserved(&core);
        }
    }

    pub fn next_id(&self) -> u64 {
        self.ids.fetch_add(1, Ordering::Relaxed)
    }
    pub fn rt(&self) -> &Rt {
        &self.rt
    }

    /// Spawn a task bound to this `System`'s runtime key so cross-runtime handles are refused inside it.
    pub fn spawn<F: std::future::Future<Output = ()> + Send + 'static>(&self, name: &str, f: F) {
        let sys_key = self.sys_key();
        self.rt.spawn(
            name,
            BoundSysFuture {
                sys_key,
                fut: Box::pin(f),
            },
        );
    }

    /// Spawn a task, or say why it cannot be placed (never dropped silently).
    pub fn try_spawn<F: std::future::Future<Output = ()> + Send + 'static>(
        &self,
        name: &str,
        f: F,
    ) -> Result<(), crate::seam::SpawnRefused> {
        let sys_key = self.sys_key();
        self.rt.try_spawn(
            name,
            BoundSysFuture {
                sys_key,
                fut: Box::pin(f),
            },
        )
    }

    /// The plugin of `scope`, for what it leaves to others to run or to drop ([`Owner::enter`]).
    pub fn owner_of(&self, scope: ScopeId) -> Owner {
        let mut owner = Owner {
            sys: self.clone(),
            scope,
            module: None,
        };
        owner.look();
        owner
    }

    /// [`Self::try_spawn`] (or [`Self::spawn_long`]) for a task that belongs to the plugin of `scope`: whatever it does, in every
    /// poll and while it is dropped, it does for the module whose grants bind that plugin, if one does.
    pub fn spawn_owned<F: std::future::Future<Output = ()> + Send + 'static>(
        &self,
        name: &str,
        scope: ScopeId,
        long: bool,
        f: F,
    ) -> Result<(), crate::seam::SpawnRefused> {
        let owner = self.owner_of(scope);
        let task = OwnedFuture {
            owner,
            fut: Some(Box::pin(f)),
        };
        if long {
            self.rt.spawn_long(name, task)
        } else {
            self.rt.try_spawn(name, task)
        }
    }

    /// Spawn a task for an actor declared as long work. Returns `Err` when it cannot be placed;
    /// never dropped.
    pub fn spawn_long<F: std::future::Future<Output = ()> + Send + 'static>(
        &self,
        name: &str,
        f: F,
    ) -> Result<(), crate::seam::SpawnRefused> {
        let sys_key = self.sys_key();
        self.rt.spawn_long(
            name,
            BoundSysFuture {
                sys_key,
                fut: Box::pin(f),
            },
        )
    }

    // Scopes

    /// Accept a successful native setup, including its nested plugins, in one step.
    pub fn publish_owners(&self, scopes: &[ScopeId]) {
        let mut changes = OwnerChanges::default();
        let mut sc = self.scopes.lock();
        for id in scopes {
            if let Some(rec) = sc.get_mut(id)
                && matches!(rec.published, Published::None)
                && !rec.stopping
                && !rec.stopped
            {
                rec.published = Published::Native;
                if self.owner_changes.get().is_some() {
                    changes.include(rec);
                }
            }
        }
        drop(sc);
        changes.wake(self);
    }

    /// Accept this instance's declarations together. Existing exports keep their owners.
    pub fn publish_module_owners(&self, scope: ScopeId, declared: Vec<u64>) {
        let mut changes = OwnerChanges::default();
        let mut sc = self.scopes.lock();
        let Some(rec) = sc.get_mut(&scope).filter(|s| !s.stopping && !s.stopped) else {
            return;
        };
        if matches!(rec.published, Published::None) {
            rec.published = Published::Module(HashSet::new());
        }
        let Published::Module(ids) = &mut rec.published else {
            return;
        };
        for id in declared {
            if let Some(slot) = rec.slots.get(&id) {
                if ids.insert(id) {
                    changes.states.push(slot.clone());
                }
            } else if rec.owned_families.contains(&id) && ids.insert(id) {
                changes.families.push(id);
            }
        }
        drop(sc);
        changes.wake(self);
    }

    /// A declaration can exist before setup has succeeded, even in a running scope.
    pub fn owner_ready(&self, scope: ScopeId, id: u64) -> bool {
        self.scopes.lock().get(&scope).is_some_and(|s| s.published.contains(id))
    }

    /// Atomically mark `root` and every currently-registered transitive descendant scope as
    /// `stopping = true` under one `scopes` lock so no concurrent child scope, actor, or slot
    /// can attach anywhere under the tearing-down subtree.
    pub fn mark_scope_stopping(&self, root: ScopeId) {
        let mut changes = OwnerChanges::default();
        let mut sc = self.scopes.lock();
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            if let Some(rec) = sc.get_mut(&id) {
                if !rec.stopping {
                    rec.stopping = true;
                    if !matches!(rec.published, Published::None) && self.owner_changes.get().is_some() {
                        changes.include(rec);
                    }
                    rec.published = Published::None;
                }
                stack.extend(rec.children.iter().copied());
            }
        }
        drop(sc);
        changes.wake(self);
    }

    pub fn is_scope_closing(&self, scope: ScopeId) -> bool {
        let sc = self.scopes.lock();
        match sc.get(&scope) {
            Some(r) => r.stopping || r.stopped,
            None => true,
        }
    }

    /// Create a child scope under `parent` atomically under `scopes.lock()`.
    /// Returns `None` without inserting anything if `parent` is missing, stopping, or stopped.
    pub fn try_new_scope(&self, parent: ScopeId, name: &str, module: Option<u32>) -> Option<ScopeId> {
        let id = self.next_id();
        let mut sc = self.scopes.lock();
        let p = sc.get(&parent)?;
        if p.stopping || p.stopped {
            return None;
        }
        let module = module.or(p.module);
        let module_name = p.module_name.clone();
        let restarted_in_place = p.restarted_in_place;
        sc.insert(
            id,
            ScopeRec {
                id,
                name: name.into(),
                parent: Some(parent),
                children: HashSet::new(),
                actors: HashSet::new(),
                slots: HashMap::new(),
                owned_families: HashSet::new(),
                held_families: HashSet::new(),
                module,
                module_name,
                restarted_in_place,
                failures: EventChan::new(),
                stopping: false,
                published: Published::None,
                stopped: false,
                failed_reason: None,
            },
        );
        if let Some(p) = sc.get_mut(&parent) {
            p.children.insert(id);
        }
        Some(id)
    }

    pub fn new_scope(&self, parent: ScopeId, name: &str, module: Option<u32>) -> ScopeId {
        self.try_new_scope(parent, name, module).unwrap_or(0)
    }

    /// Create the root scope for a loaded module instance, recording its authoritative loader
    /// instance name for host-enforced per-instance storage isolation.
    pub fn new_module_scope(&self, parent: ScopeId, module_name: &str, module_id: u32) -> ScopeId {
        let id = self.next_id();
        let name_arc: Arc<str> = Arc::from(module_name);
        {
            let mut sc = self.scopes.lock();
            let Some(p) = sc.get(&parent) else {
                return 0;
            };
            if p.stopping || p.stopped {
                return 0;
            }
            sc.insert(
                id,
                ScopeRec {
                    id,
                    name: format!("mod:{module_name}"),
                    parent: Some(parent),
                    children: HashSet::new(),
                    actors: HashSet::new(),
                    slots: HashMap::new(),
                    owned_families: HashSet::new(),
                    held_families: HashSet::new(),
                    module: Some(module_id),
                    module_name: Some(name_arc.clone()),
                    restarted_in_place: false,
                    failures: EventChan::new(),
                    stopping: false,
                    published: Published::None,
                    stopped: false,
                    failed_reason: None,
                },
            );
            if let Some(p) = sc.get_mut(&parent) {
                p.children.insert(id);
            }
        }
        self.module_names.lock().insert(module_id, name_arc);
        self.module_lifecycle_notify.notify();
        id
    }

    pub fn register_module_name(&self, module_id: u32, module_name: &str) {
        self.module_names.lock().insert(module_id, Arc::from(module_name));
        self.module_lifecycle_notify.notify();
    }

    pub fn unregister_module_name(&self, module_id: u32) {
        self.module_names.lock().remove(&module_id);
        self.module_lifecycle_notify.notify();
    }

    pub fn module_name_by_id(&self, module_id: u32) -> Option<String> {
        self.module_names.lock().get(&module_id).map(|s| s.to_string())
    }

    pub fn scope_module(&self, s: ScopeId) -> Option<u32> {
        self.scopes.lock().get(&s).and_then(|r| r.module)
    }

    pub fn scope_module_name(&self, s: ScopeId) -> Option<String> {
        self.scopes
            .lock()
            .get(&s)
            .and_then(|r| r.module_name.as_deref().map(str::to_string))
    }

    pub fn actor_module_name(&self, actor_id: ActorId) -> Option<String> {
        if actor_id == 0 {
            return None;
        }
        self.actors
            .lock()
            .get(&actor_id)
            .and_then(|a| a.module_name.as_deref().map(str::to_string))
    }

    /// The module an actor acts for: the one it runs in, or the one whose name and grants its native plugin has taken
    /// (`bind_grants_module`), which [`Self::actor_module_name`] does not say. `None` also for an actor that is gone: who sent
    /// a message is in the message ([`crate::seam::current_sender_mod_name`]).
    pub fn actor_acts_for(&self, actor_id: ActorId) -> Option<String> {
        self.actor_module_name(actor_id)
            .or_else(|| self.actor_gated_module_name(actor_id))
    }

    /// Resolve the authoritative loader instance name for a request sender (`from_mod`, `sender_actor`).
    /// Returns `Some(name)` for a live registered module or module-scoped actor, and `None` if root/native
    /// or if `from_mod` is no longer registered (never synthesizes a fallback namespace).
    pub fn sender_module_name(&self, from_mod: u32, sender_actor: ActorId) -> Option<String> {
        if from_mod != 0 {
            return self.module_name_by_id(from_mod);
        }
        self.actor_acts_for(sender_actor)
    }

    /// Resolve one envelope's authenticated `(module_id, module_name)` pair, failing closed if a
    /// non-host sender (`from_mod != 0`) lacks an authenticated namespace.
    pub fn resolve_single_sender(
        &self,
        from_mod: u32,
        sender_mod_name: Option<Arc<str>>,
        sender_actor: ActorId,
    ) -> Result<(u32, Option<Arc<str>>), String> {
        if let Some(name) = sender_mod_name {
            Ok((from_mod, Some(name)))
        } else if from_mod != 0 {
            match self.module_name_by_id(from_mod) {
                Some(name) => Ok((from_mod, Some(Arc::from(name)))),
                None => Err(format!(
                    "authenticated sender module namespace unavailable for unloaded module id {from_mod}"
                )),
            }
        } else {
            Ok((0, self.actor_acts_for(sender_actor).map(Arc::from)))
        }
    }

    /// Resolve the consensus sender identity for a drained `Batch<M>`:
    /// - When every envelope in the batch shares the exact same authenticated `(from_mod, name)`,
    ///   returns `Ok((from_mod, name, common_actor))` identically across native, Wasmtime, stepped,
    ///   and browser hosts.
    /// - When the batch is empty or contains envelopes from 2+ distinct senders (including mixed
    ///   WASM+WASM, WASM+native, or cross-incarnation same-name reloads), fails closed with `Err`.
    pub fn resolve_batch_sender<I>(&self, senders: I) -> Result<(u32, Option<Arc<str>>, ActorId), String>
    where
        I: IntoIterator<Item = (u32, Option<Arc<str>>, ActorId)>,
    {
        let mut iter = senders.into_iter();
        let Some((first_from, first_name_opt, first_actor)) = iter.next() else {
            return Err(
                "ambiguous sender module identity: empty Batch<M>; use `In<M>` for per-request sender identity"
                    .to_string(),
            );
        };
        let (first_mod, first_name) = self.resolve_single_sender(first_from, first_name_opt, first_actor)?;
        let mut common_actor = first_actor;
        for (from, name_opt, actor) in iter {
            let (m_id, m_name) = self.resolve_single_sender(from, name_opt, actor)?;
            if m_id != first_mod || m_name.as_deref() != first_name.as_deref() {
                return Err(format!(
                    "ambiguous sender module identity in mixed-sender Batch<M> (saw {} and {}); use `In<M>` for per-request sender identity",
                    first_name.as_deref().unwrap_or("<native>"),
                    m_name.as_deref().unwrap_or("<native>"),
                ));
            }
            if actor != common_actor {
                common_actor = 0;
            }
        }
        Ok((first_mod, first_name, common_actor))
    }

    /// Mark whether `scope` was just restarted in place.
    pub fn set_scope_restarted(&self, scope: ScopeId, restarted: bool) {
        if let Some(rec) = self.scopes.lock().get_mut(&scope) {
            rec.restarted_in_place = restarted;
        }
    }

    /// True if `scope` was restarted in place rather than started cold.
    pub fn scope_was_restarted(&self, scope: ScopeId) -> bool {
        self.scopes.lock().get(&scope).is_some_and(|r| r.restarted_in_place)
    }

    /// True if `actor`'s owning scope was restarted in place.
    pub fn actor_was_restarted(&self, actor: ActorId) -> bool {
        let Some(scope) = self.actors.lock().get(&actor).map(|a| a.scope) else {
            return false;
        };
        self.scope_was_restarted(scope)
    }

    /// Format a bind-refusal error for a kind shape fingerprint mismatch.
    pub fn format_shape_fp_mismatch(kind: &str, existing: u64, incoming: u64) -> String {
        format!(
            "kind `{kind}` shape fingerprint mismatch (existing {existing:016x} != incoming {incoming:016x}): \
             the two sides disagree on `{kind}`'s wire layout; change the kind version (for example bump `@1` to `@2`) before reconnecting"
        )
    }

    /// Check `fp` against any live family or exported slots for `(kind, ns)` without creating anything.
    /// For non-private namespaces, checks across all non-private namespaces for `kind` so global
    /// slots and managed families of the same public kind cannot disagree on wire layout.
    pub fn check_kind_shape_fp(&self, kind: &str, ns: &[u8], fp: u64) -> Result<(), String> {
        if fp == 0 {
            return Ok(());
        }
        let private_ns = private_ns(ns);
        let in_families = self.families.lock().other_shape(kind, private_ns, fp);
        let existing = in_families.or_else(|| self.slots.lock().other_shape(kind, private_ns, fp));
        match existing {
            Some(existing) => Err(Self::format_shape_fp_mismatch(kind, existing, fp)),
            None => Ok(()),
        }
    }

    /// Record an explicit non-recoverable failure on `scope` (and any non-root parent plugin
    /// scopes so a parent plugin hosting a failing child plugin reflects the failure cleanly).
    pub fn mark_scope_failed(&self, scope: ScopeId, reason: String) {
        let mut sc = self.scopes.lock();
        let mut cur = Some(scope);
        while let Some(id) = cur {
            if id == self.root {
                break;
            }
            if let Some(rec) = sc.get_mut(&id) {
                if rec.failed_reason.is_none() {
                    rec.failed_reason = Some(reason.clone());
                }
                cur = rec.parent;
            } else {
                break;
            }
        }
    }

    /// Current lifecycle status of `scope`.
    pub fn scope_status(&self, scope: ScopeId) -> Status {
        match self.scopes.lock().get(&scope) {
            Some(s) => {
                if let Some(r) = &s.failed_reason {
                    Status::Failed(r.clone())
                } else if s.stopped {
                    Status::Stopped
                } else if s.stopping {
                    Status::Stopping
                } else {
                    Status::Ready
                }
            }
            None => Status::Stopped,
        }
    }
    /// The event slot where an owner scope is told that a child gave up.
    pub fn failures_of(&self, s: ScopeId) -> Option<EventRef<ChildFailed>> {
        {
            let sc = self.scopes.lock();
            let r = sc.get(&s)?;
            if r.stopping || r.stopped {
                return None;
            }
        }
        Some(self.event_in::<ChildFailed>(s, Visibility::Private, s))
    }

    pub fn noop_publishes(&self) -> u64 {
        self.noop_publishes.load(Ordering::Relaxed)
    }

    pub fn record_noop_publish(&self, core: &SlotCore) {
        self.noop_publishes.fetch_add(1, Ordering::Relaxed);
        core.noop_publishes.fetch_add(1, Ordering::Relaxed);
    }

    fn forward_core_log(&self, source: &str, msg: &str) {
        if let Some(log_core) = self.lookup("core/Log@1", &[])
            && let Some(Erased::Req(req)) = self.erased(&log_core)
        {
            let mut payload = Vec::with_capacity(16 + source.len() + msg.len());
            source.to_string().encode(&mut payload);
            msg.to_string().encode(&mut payload);
            // Best-effort diagnostic log emission; never recurse on failure.
            let _ = req.send(&payload, 0, false, None, None, self.rt.now(), 0);
        }
    }

    /// Counts a state that came back different ([`crate::state_check`]), and says so in the log if it is the first of its kind.
    pub(crate) fn note_state_fault(&self, kind: &str, why: &str, first: bool) {
        self.total_decode_failures.fetch_add(1, Ordering::Relaxed);
        if first {
            let source = self.resolve_reader_source(None, None);
            let kind = truncate_utf8(kind, MAX_LOG_SOURCE_BYTES);
            self.decode_failure_logs.lock().push(&source, &kind, why.to_string());
            if kind != "core/LogHistory@2" {
                self.forward_core_log(&source, why);
            }
        }
    }

    /// Internal logging/accounting tail called from `SlotCore::record_decode_failure` after
    /// `core.decode_failures` has already been incremented.
    pub(crate) fn log_decode_failure_on(&self, core: &SlotCore, detail: &str) {
        self.log_decode_failure_on_ext(core, detail, None, true);
    }

    pub fn record_decode_failure_ext(&self, core: &SlotCore, detail: &str, forward_core_log: bool) {
        self.record_decode_failure_for_reader(core, detail, None, forward_core_log);
    }

    /// Record a receiver decode failure attributed to `reader_module` (falling back to the active
    /// actor's module or `"native"`).
    pub fn record_decode_failure_for_reader(
        &self,
        core: &SlotCore,
        detail: &str,
        reader_module: Option<&str>,
        forward_core_log: bool,
    ) {
        core.decode_failures.fetch_add(1, Ordering::Relaxed);
        self.log_decode_failure_on_ext(core, detail, reader_module, forward_core_log);
    }

    fn resolve_reader_source(&self, explicit: Option<&str>, core: Option<&SlotCore>) -> String {
        if let Some(r) = explicit.filter(|s| !s.is_empty()) {
            return r.to_string();
        }
        let cur_actor = crate::seam::current_actor();
        if cur_actor != 0 {
            if let Some(mname) = self.actor_module_name(cur_actor) {
                return mname;
            }
            if let Some(gated) = self.actor_gated_module_name(cur_actor) {
                return gated;
            }
        }
        if let Some(c) = core
            && let Some(mid) = c.module()
        {
            return self.module_name_by_id(mid).unwrap_or_else(|| format!("mod:{mid}"));
        }
        "native".to_string()
    }

    fn log_decode_failure_on_ext(
        &self,
        core: &SlotCore,
        detail: &str,
        reader_module: Option<&str>,
        forward_core_log: bool,
    ) {
        self.total_decode_failures.fetch_add(1, Ordering::Relaxed);
        let reader = self.resolve_reader_source(reader_module, Some(core));
        let kind_short = truncate_utf8(&core.kind, MAX_LOG_SOURCE_BYTES);
        let detail_short = truncate_utf8(detail, 256);
        let msg = format!(
            "decode failure in `{reader}` reading `{kind_short}` ({}): {detail_short}",
            core.shape
        );
        self.decode_failure_logs.lock().push(&reader, &kind_short, msg.clone());
        if forward_core_log && core.kind.as_ref() != "core/Log@1" {
            self.forward_core_log(&reader, &msg);
        }
    }

    /// Record and log a receiver decode failure on `core` (never drop undecodable data silently).
    pub fn record_decode_failure(&self, core: &SlotCore, detail: &str) {
        core.record_decode_failure(detail);
    }

    /// Record and log a receiver decode failure when only the kind name is available (e.g. family
    /// key lookup miss or removed slot).
    pub fn record_decode_failure_kind(&self, kind: &str, shape: &str, detail: &str) {
        self.record_decode_failure_kind_ext(kind, shape, detail, "native", true);
    }

    pub fn record_decode_failure_kind_ext(
        &self,
        kind: &str,
        shape: &str,
        detail: &str,
        owner: &str,
        forward_core_log: bool,
    ) {
        self.total_decode_failures.fetch_add(1, Ordering::Relaxed);
        let reader = if owner.is_empty() {
            self.resolve_reader_source(None, None)
        } else {
            owner.to_string()
        };
        let kind_short = truncate_utf8(kind, MAX_LOG_SOURCE_BYTES);
        let detail_short = truncate_utf8(detail, 256);
        let msg = format!("decode failure in `{reader}` reading `{kind_short}` ({shape}): {detail_short}");
        self.decode_failure_logs.lock().push(&reader, &kind_short, msg.clone());
        if forward_core_log && kind != "core/Log@1" {
            self.forward_core_log(&reader, &msg);
        }
    }

    /// Install a host permission hook (`Grants`) on this `System`.
    pub fn set_perm_hook(&self, hook: Arc<dyn SystemPermCheck>) {
        *self.perm_hook.lock() = Some(hook);
    }

    pub fn perm_hook(&self) -> Option<Arc<dyn SystemPermCheck>> {
        self.perm_hook.lock().clone()
    }

    pub fn bind_scope_gated_module(&self, scope: ScopeId, module_name: &str) {
        ANY_GATED.store(true, Ordering::Release);
        self.gated_scopes.lock().insert(scope, module_name.to_string());
        self.has_gated_scopes.store(true, Ordering::Release);
        self.module_lifecycle_notify.notify();
    }

    /// Compute the sorted list of live module/plugin instance names matching `<prefix>*` for
    /// `suffix_kind` (`"Topic@1"`) and `dir` (`"read"`, `"call"`, `"subscribe"`, `"emit"`),
    /// filtered by `caller_mod`'s live grants when `caller_mod` is `Some`.
    pub fn matching_granted_instances(
        &self,
        caller_mod: Option<&str>,
        pattern: &str,
        suffix_kind: &str,
        dir: &str,
    ) -> Vec<String> {
        let Some(prefix) = pattern.strip_suffix('*') else {
            return Vec::new();
        };
        if prefix.is_empty() || prefix.contains('*') {
            return Vec::new();
        }
        let live_mods: HashSet<String> = self.module_names.lock().values().map(|s| s.to_string()).collect();
        let live_owned_fams: HashSet<FamilyId> = {
            let sc = self.scopes.lock();
            let mut set = HashSet::new();
            for rec in sc.values() {
                if !rec.stopping && !rec.stopped {
                    set.extend(rec.owned_families.iter().copied());
                }
            }
            set
        };
        let mut candidates: BTreeSet<String> = BTreeSet::new();
        {
            let slots = self.slots.lock();
            for ((kind, ns, _), core) in slots.iter() {
                if core.is_gone()
                    || core.placeholder.load(Ordering::Relaxed)
                    || ns.first() == Some(&PRIVATE_SLOT_NS_TAG)
                {
                    continue;
                }
                if core.visibility() != Visibility::Exported {
                    continue;
                }
                if let Some((inst, tail)) = kind.split_once('/')
                    && tail == suffix_kind
                    && inst.starts_with(prefix)
                {
                    if core.module().is_some() && !live_mods.contains(inst) {
                        continue;
                    }
                    candidates.insert(inst.to_string());
                }
            }
        }
        {
            let fams = self.families.lock();
            for ((kind, fns), fam) in fams.iter() {
                if fns.first() == Some(&PRIVATE_SLOT_NS_TAG) {
                    continue;
                }
                if let Some((inst, tail)) = kind.split_once('/')
                    && tail == suffix_kind
                    && inst.starts_with(prefix)
                    && (live_owned_fams.contains(&fam.id) || live_mods.contains(inst))
                {
                    candidates.insert(inst.to_string());
                }
            }
        }
        if let Some(mod_name) = caller_mod
            && let Some(hook) = self.perm_hook()
        {
            candidates.retain(|inst| {
                let full_kind = format!("{inst}/{suffix_kind}");
                hook.has_any_grant_for_kind(mod_name, &full_kind, dir)
            });
        }
        candidates.into_iter().collect()
    }

    pub fn scope_gated_module(&self, mut scope: ScopeId) -> Option<String> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return None;
        }
        let gs = self.gated_scopes.lock();
        if gs.is_empty() {
            return None;
        }
        let scopes = self.scopes.lock();
        while scope != 0 {
            if let Some(m) = gs.get(&scope) {
                return Some(m.clone());
            }
            scope = match scopes.get(&scope).and_then(|r| r.parent) {
                Some(p) => p,
                None => break,
            };
        }
        None
    }

    /// The module whose grants bind the owner of a slot.
    fn owner_gated_module(&self, core: &SlotCore) -> Option<String> {
        // The owner's lock is let go first: `remove_slot` takes it with the scopes' held.
        let owner = *core.owner.lock();
        self.scope_gated_module(owner)
    }

    pub fn actor_gated_module_name(&self, actor_id: ActorId) -> Option<String> {
        if actor_id == 0 || !self.has_gated_scopes.load(Ordering::Relaxed) {
            return None;
        }
        let sc = self.actors.lock().get(&actor_id).map(|a| a.scope)?;
        self.scope_gated_module(sc)
    }

    pub fn current_gated_module_name(&self) -> Option<String> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return None;
        }
        let setup_sc = crate::seam::current_setup_scope();
        if setup_sc != 0
            && let Some(m) = self.scope_gated_module(setup_sc)
        {
            return Some(m);
        }
        let aid = crate::seam::current_actor();
        let scope = if aid == 0 {
            None
        } else {
            self.actors.lock().get(&aid).map(|a| a.scope)
        };
        match scope {
            Some(scope) if !self.scope_is_gone(scope) => self.scope_gated_module(scope),
            // A task that is no handler, a capture that is dropped, or an actor removed while it runs: whose task it is.
            _ => crate::seam::current_owner().map(|m| m.to_string()),
        }
    }

    fn scope_is_gone(&self, scope: ScopeId) -> bool {
        !self.scopes.lock().contains_key(&scope)
    }

    pub fn check_current_perm_slot(&self, core: &SlotCore, dir: &str) -> Result<(), CallError> {
        self.check_current_perm_at(&core.kind, &core.key, Some(core), dir)
    }

    /// [`Self::check_current_perm_slot`] for a slot that may not exist (`core`: if it does), to be asked before anything is
    /// said about whether it does.
    pub fn check_current_perm_at(
        &self,
        kind: &str,
        key: &[u8],
        core: Option<&SlotCore>,
        dir: &str,
    ) -> Result<(), CallError> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(mod_name) = self.current_gated_module_name() else {
            return Ok(());
        };
        // Own-scope slots owned by the same gated module need no external grant.
        if let Some(core) = core
            && let Some(owner_mod) = self.owner_gated_module(core)
            && owner_mod == mod_name
        {
            return Ok(());
        }
        if let Some(hook) = self.perm_hook() {
            hook.check(&mod_name, kind, key, dir).map_err(|mut r| {
                self.enrich_refusal_with_exports(&mod_name, &mut r, kind, Some(key));
                CallError::Refused(r)
            })?;
        }
        Ok(())
    }

    pub fn check_scope_perm_slot(&self, scope: ScopeId, core: &SlotCore, dir: &str) -> Result<(), CallError> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(mod_name) = self.scope_gated_module(scope) else {
            return Ok(());
        };
        if let Some(owner_mod) = self.owner_gated_module(core)
            && owner_mod == mod_name
        {
            return Ok(());
        }
        if let Some(hook) = self.perm_hook() {
            hook.check(&mod_name, &core.kind, &core.key, dir).map_err(|mut r| {
                self.enrich_refusal_with_exports(&mod_name, &mut r, &core.kind, Some(&core.key));
                CallError::Refused(r)
            })?;
        }
        Ok(())
    }

    pub fn check_current_perm_family(&self, fam: &FamilyIdx, dir: &str) -> Result<(), CallError> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(mod_name) = self.current_gated_module_name() else {
            return Ok(());
        };
        if let Some(owner_sc) = *fam.owner_scope.lock()
            && self.scope_gated_module(owner_sc).as_deref() == Some(mod_name.as_str())
        {
            return Ok(());
        }
        if let Some(hook) = self.perm_hook() {
            hook.check_family_any(&mod_name, &fam.kind, dir).map_err(|mut r| {
                self.enrich_refusal_with_exports(&mod_name, &mut r, &fam.kind, None);
                CallError::Refused(r)
            })?;
        }
        Ok(())
    }

    pub fn check_scope_perm_family(&self, scope: ScopeId, fam: &FamilyIdx, dir: &str) -> Result<(), CallError> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(mod_name) = self.scope_gated_module(scope) else {
            return Ok(());
        };
        if let Some(owner_sc) = *fam.owner_scope.lock()
            && self.scope_gated_module(owner_sc).as_deref() == Some(mod_name.as_str())
        {
            return Ok(());
        }
        if let Some(hook) = self.perm_hook() {
            hook.check_family_any(&mod_name, &fam.kind, dir).map_err(|mut r| {
                self.enrich_refusal_with_exports(&mod_name, &mut r, &fam.kind, None);
                CallError::Refused(r)
            })?;
        }
        Ok(())
    }

    pub fn perm_notify(&self) -> Option<Arc<Notify>> {
        self.perm_hook().map(|h| h.notify())
    }

    pub fn has_current_perm_slot_filter(&self) -> bool {
        self.has_gated_scopes.load(Ordering::Relaxed) && self.current_gated_module_name().is_some()
    }

    pub fn has_current_perm_slot(&self, core: &SlotCore, dir: &str) -> bool {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return true;
        }
        let Some(mod_name) = self.current_gated_module_name() else {
            return true;
        };
        if let Some(owner_mod) = self.owner_gated_module(core)
            && owner_mod == mod_name
        {
            return true;
        }
        self.perm_hook()
            .is_none_or(|hook| hook.has_grant(&mod_name, &core.kind, &core.key, dir))
    }

    /// The rows a window over `fam` holds for `reader` (the module whose grants bind it, or `None`), with their encoded values,
    /// and the keys whose change can change them. A row without a value, or one `reader` may not read, is not held: the
    /// next one is, for the values as for the waking.
    pub fn window_rows(
        &self,
        fam: &FamilyIdx,
        cut: &crate::window::WindowCut,
        reader: Option<&str>,
    ) -> (Vec<(Vec<u8>, Bytes)>, KeyRangeInterest) {
        let hook = reader.and_then(|m| Some((m, self.perm_hook()?)));
        let keys = fam.keys.lock();
        cut.select(&keys, |_, core| {
            if core.is_gone() {
                return None;
            }
            if let Some((module, hook)) = &hook
                && !hook.has_grant(module, &core.kind, &core.key, "read")
                && self.owner_gated_module(core).as_deref() != Some(*module)
            {
                return None;
            }
            if let Some(cell) = core.chan.downcast_ref::<Arc<crate::chan::state::ByteSnapCell>>() {
                cell.latest().map(|(_, b)| b)
            } else if let Some(Erased::State(st)) = self.erased(core) {
                st.latest().map(|(_, b)| b)
            } else {
                None
            }
        })
    }

    pub fn has_scope_perm_slot(&self, scope: ScopeId, core: &SlotCore, dir: &str) -> bool {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return true;
        }
        let Some(mod_name) = self.scope_gated_module(scope) else {
            return true;
        };
        if let Some(owner_mod) = self.owner_gated_module(core)
            && owner_mod == mod_name
        {
            return true;
        }
        self.perm_hook()
            .is_none_or(|hook| hook.has_grant(&mod_name, &core.kind, &core.key, dir))
    }

    pub fn has_current_perm_family(&self, fam: &FamilyIdx, dir: &str) -> bool {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return true;
        }
        let Some(mod_name) = self.current_gated_module_name() else {
            return true;
        };
        if let Some(owner_sc) = *fam.owner_scope.lock()
            && self.scope_gated_module(owner_sc).as_deref() == Some(mod_name.as_str())
        {
            return true;
        }
        self.perm_hook()
            .is_none_or(|hook| hook.has_family_grant(&mod_name, &fam.kind, dir))
    }

    pub fn has_scope_perm_family(&self, scope: ScopeId, fam: &FamilyIdx, dir: &str) -> bool {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return true;
        }
        let Some(mod_name) = self.scope_gated_module(scope) else {
            return true;
        };
        if let Some(owner_sc) = *fam.owner_scope.lock()
            && self.scope_gated_module(owner_sc).as_deref() == Some(mod_name.as_str())
        {
            return true;
        }
        self.perm_hook()
            .is_none_or(|hook| hook.has_family_grant(&mod_name, &fam.kind, dir))
    }

    pub fn check_current_service(&self, kind: &str) -> Result<(), CallError> {
        if !self.has_gated_scopes.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(mod_name) = self.current_gated_module_name() else {
            return Ok(());
        };
        if let Some(hook) = self.perm_hook() {
            hook.check(&mod_name, kind, &[], "service")
                .map_err(CallError::Refused)?;
        }
        Ok(())
    }

    fn format_export_key_bytes(kb: &[u8]) -> String {
        if kb.is_empty() {
            return "()".to_string();
        }
        if let Ok(s) = <String as crate::kind::SortDecode>::from_sort_bytes(kb)
            && !s.chars().any(char::is_control)
        {
            return format!("{s:?}");
        }
        if let Ok(s) = <String as crate::kind::Codec>::from_bytes(kb)
            && !s.chars().any(char::is_control)
        {
            return format!("{s:?}");
        }
        if let Ok(s) = std::str::from_utf8(kb)
            && !s.chars().any(char::is_control)
        {
            return format!("{s:?}");
        }
        format!("0x{}", crate::slot::hex(kb))
    }

    /// Append a permission-filtered `existing_exports_hint_for_module` (and the requested key) to
    /// `Refusal.fix` when a permission or key lookup fails.
    ///
    /// Never exposes ungranted foreign modules' exported keys inside the error returned to a
    /// refused guest (`caller_mod`); only keys/kinds that `caller_mod` owns or already holds a
    /// grant for (including `export_open` when honoured) are included.
    pub fn enrich_refusal_with_exports(
        &self,
        caller_mod: &str,
        r: &mut Refusal,
        kind: &str,
        requested_key: Option<&[u8]>,
    ) {
        if !matches!(r.reason, RefusalReason::NoGrant | RefusalReason::Revoked) {
            return;
        }
        if r.fix.contains("existing exported") || r.fix.contains("found matching") {
            return;
        }
        if let Some(hint) = self.existing_exports_hint_for_module(Some(caller_mod), kind, &r.direction) {
            if let Some(rk) = requested_key {
                r.fix = format!(
                    "{} (requested key {}; {hint})",
                    r.fix,
                    Self::format_export_key_bytes(rk)
                );
            } else {
                r.fix = format!("{} ({hint})", r.fix);
            }
        } else if let Some(rk) = requested_key
            && !rk.is_empty()
            && !r.fix.contains("requested key")
        {
            r.fix = format!("{} (requested key {})", r.fix, Self::format_export_key_bytes(rk));
        }
    }

    /// Host diagnostic listing all live exported keys/instances matching `kind`
    /// (for host-side logs and diagnostics only — never pass unfiltered output to a guest).
    pub fn existing_exports_hint(&self, kind: &str) -> Option<String> {
        self.existing_exports_hint_for_module(None, kind, "read")
    }

    /// Format a diagnostic listing live exported keys/instances matching `kind`
    /// (or matching tail `*/Tail@v`), filtered to exports visible/granted to `caller_mod` when
    /// `caller_mod` is `Some(m)`.
    pub fn existing_exports_hint_for_module(&self, caller_mod: Option<&str>, kind: &str, dir: &str) -> Option<String> {
        let hook = self.perm_hook();
        let tail = kind.split_once('/').map(|(_, t)| t).unwrap_or(kind);
        let stem = kind.rsplit_once('@').map(|(s, _)| s);
        let candidates: Vec<(Arc<str>, Vec<u8>, ScopeId)> = {
            let slots = self.slots.lock();
            slots
                .values()
                .filter(|core| {
                    core.visibility() == Visibility::Exported
                        && !core.is_gone()
                        && !core.placeholder.load(Ordering::Relaxed)
                })
                .map(|core| (core.kind.clone(), core.key.clone(), *core.owner.lock()))
                .collect()
        };
        let mut exact_keys: Vec<String> = Vec::new();
        let mut sibling_kinds: Vec<String> = Vec::new();
        for (c_kind, c_key, owner_sc) in candidates {
            if let Some(cm) = caller_mod {
                let is_own = self.scope_gated_module(owner_sc).as_deref() == Some(cm);
                let allowed = is_own || hook.as_ref().is_none_or(|h| h.has_grant(cm, &c_kind, &c_key, dir));
                if !allowed {
                    continue;
                }
            }
            if c_kind.as_ref() == kind {
                exact_keys.push(Self::format_export_key_bytes(&c_key));
            } else {
                let c_tail = c_kind.split_once('/').map(|(_, t)| t).unwrap_or(c_kind.as_ref());
                let c_stem = c_kind.rsplit_once('@').map(|(s, _)| s);
                if c_tail == tail || (stem.is_some() && c_stem == stem) {
                    sibling_kinds.push(format!("`{}` (key {})", c_kind, Self::format_export_key_bytes(&c_key)));
                }
            }
        }
        let fam_candidates: Vec<(Arc<str>, Vec<u8>, ScopeId)> = {
            let fams = self.families.lock();
            fams.values()
                .filter_map(|fam| {
                    let owner_sc = (*fam.owner_scope.lock())?;
                    Some((fam.kind.clone(), fam.ns.clone(), owner_sc))
                })
                .collect()
        };
        for (f_kind, f_ns, owner_sc) in fam_candidates {
            if let Some(cm) = caller_mod {
                let is_own = self.scope_gated_module(owner_sc).as_deref() == Some(cm);
                let allowed = is_own || hook.as_ref().is_none_or(|h| h.has_family_grant(cm, &f_kind, dir));
                if !allowed {
                    continue;
                }
            }
            let scope_kb = if f_ns.first() == Some(&MANAGED_FAMILY_NS_TAG) {
                f_ns.get(1..).unwrap_or(&[])
            } else {
                f_ns.as_slice()
            };
            if f_kind.as_ref() == kind {
                exact_keys.push(format!("family scope {}", Self::format_export_key_bytes(scope_kb)));
            } else {
                let f_tail = f_kind.split_once('/').map(|(_, t)| t).unwrap_or(f_kind.as_ref());
                let f_stem = f_kind.rsplit_once('@').map(|(s, _)| s);
                if f_tail == tail || (stem.is_some() && f_stem == stem) {
                    sibling_kinds.push(format!(
                        "`{}` (family scope {})",
                        f_kind,
                        Self::format_export_key_bytes(scope_kb)
                    ));
                }
            }
        }
        exact_keys.sort();
        exact_keys.dedup();
        sibling_kinds.sort();
        sibling_kinds.dedup();
        if !exact_keys.is_empty() {
            let shown: Vec<&str> = exact_keys.iter().take(8).map(String::as_str).collect();
            return Some(format!("existing exported keys for `{kind}`: [{}]", shown.join(", ")));
        }
        if !sibling_kinds.is_empty() {
            let shown: Vec<&str> = sibling_kinds.iter().take(8).map(String::as_str).collect();
            return Some(format!(
                "no `{kind}` exported, but found matching `{tail}` exports: [{}]",
                shown.join(", ")
            ));
        }
        None
    }

    /// Per-slot operational and latency snapshot across all slots (native plugins and WASM modules).
    pub fn detailed_slot_facts(&self) -> Vec<DetailedSlotFacts> {
        let cores: Vec<Arc<SlotCore>> = self.slots.lock().values().cloned().collect();
        let mut out = Vec::with_capacity(cores.len());
        for c in cores {
            let crate::slot::SlotQueueSnapshot {
                accepted,
                drops_full,
                dropped_oldest,
                superseded,
                max_depth,
            } = c.call_stats.queue_snapshot();
            let crate::slot::SlotCallStats {
                calls,
                answered,
                failed,
                timed_out,
                inflight,
                max_call_ns,
                total_call_ns,
                queue_stats: _,
            } = &c.call_stats;
            let key_hex = crate::slot::hex(&c.key);
            let label = Self::facts_label(&c);
            let owner_module = c.module().and_then(|mid| self.module_name_by_id(mid));
            out.push(DetailedSlotFacts {
                label,
                kind: c.kind.to_string(),
                key_hex,
                shape: c.shape.to_string(),
                status: c.status().name().to_string(),
                owner_module,
                accepted,
                answered: answered.load(Ordering::Relaxed),
                failed: failed.load(Ordering::Relaxed),
                timed_out: timed_out.load(Ordering::Relaxed),
                drops_full,
                dropped_oldest,
                superseded,
                max_depth,
                decode_failures: c.decode_failures(),
                noop_publishes: c.noop_publishes.load(Ordering::Relaxed),
                calls: calls.load(Ordering::Relaxed),
                inflight: inflight.load(Ordering::Relaxed),
                max_call_ms: max_call_ns.load(Ordering::Relaxed) / 1_000_000,
                total_call_us: total_call_ns.load(Ordering::Relaxed) / 1_000,
            });
        }
        out.sort_by(|a, b| a.label.cmp(&b.label));
        out
    }

    /// Sum of receiver decode failures observed on live slots of `kind`.
    pub fn slot_decode_failures(&self, kind: &str) -> u64 {
        self.slots
            .lock()
            .values()
            .filter(|c| c.kind.as_ref() == kind)
            .map(|c| c.decode_failures())
            .sum()
    }

    /// Receiver decode failures observed on the specific `(kind, key_bytes)` slot.
    pub fn slot_decode_failures_key(&self, kind: &str, key_bytes: &[u8]) -> u64 {
        self.lookup(kind, key_bytes).map(|c| c.decode_failures()).unwrap_or(0)
    }

    /// Total receiver decode failures across all slots in this runtime.
    pub fn total_decode_failures(&self) -> u64 {
        self.total_decode_failures.load(Ordering::Relaxed)
    }

    /// Snapshot of per-slot runtime facts (kind, shape, decode failures, no-op publishes).
    pub fn slot_facts(&self) -> Vec<SlotFacts> {
        let mut out: Vec<SlotFacts> = self
            .slots
            .lock()
            .values()
            .map(|c| SlotFacts {
                kind: c.kind.to_string(),
                shape: c.shape.to_string(),
                key_len: c.key.len(),
                decode_failures: c.decode_failures(),
                noop_publishes: c.noop_publishes.load(Ordering::Relaxed),
            })
            .collect();
        out.sort_by(|a, b| a.kind.cmp(&b.kind).then(a.shape.cmp(&b.shape)));
        out
    }

    /// Snapshot of per-actor runtime health facts (destructures every field of `ActorHealth`).
    pub fn actor_facts(&self) -> Vec<ActorFacts> {
        let recs: Vec<Arc<ActorRec>> = self.actors.lock().values().cloned().collect();
        let mut out = Vec::with_capacity(recs.len());
        for a in recs {
            let ActorHealth {
                runs,
                errors,
                crashes,
                restarts,
                skipped_missing_dep,
                failed_missing_dep,
                waited_missing_dep,
                stale_dropped,
                staged_suspensions,
                max_staged_suspensions,
                last_error,
            } = &a.health;
            let owner_module = a
                .module_name
                .as_ref()
                .map(ToString::to_string)
                .or_else(|| a.module.and_then(|mid| self.module_name_by_id(mid)))
                .or_else(|| self.scope_gated_module(a.scope));
            out.push(ActorFacts {
                id: a.id,
                owner_module,
                name: a.name.clone(),
                runs: runs.load(Ordering::Relaxed),
                errors: errors.load(Ordering::Relaxed),
                crashes: crashes.load(Ordering::Relaxed),
                restarts: restarts.load(Ordering::Relaxed),
                skipped_missing_dep: skipped_missing_dep.load(Ordering::Relaxed),
                failed_missing_dep: failed_missing_dep.load(Ordering::Relaxed),
                waited_missing_dep: waited_missing_dep.load(Ordering::Relaxed),
                stale_dropped: stale_dropped.load(Ordering::Relaxed),
                staged_suspensions: staged_suspensions.load(Ordering::Relaxed),
                max_staged_suspensions: max_staged_suspensions.load(Ordering::Relaxed),
                last_error: last_error.lock().clone(),
            });
        }
        out.sort_by_key(|a| a.id);
        out
    }

    /// High-water mark of `staged_suspensions` observed across all live actors.
    pub fn max_staged_suspensions(&self) -> u64 {
        self.actors
            .lock()
            .values()
            .map(|a| a.health.max_staged_suspensions.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0)
    }

    /// Per-source bounded diagnostic log of receiver decode failure entries (each naming the failing kind).
    pub fn decode_failure_logs(&self) -> Vec<String> {
        self.decode_failure_logs.lock().all()
    }

    /// Record and log an uncommitted-timer-wait error scoped by `owner` (e.g., `"mod:<id>"` or
    /// `"native"`), truncating huge actor labels so one module cannot bloat log entries or exhaust
    /// another module's diagnostic buckets.
    pub fn record_uncommitted_timer_wait_for(
        &self,
        owner: &str,
        actor: &str,
        class: TimerClass,
        summary: &str,
    ) -> String {
        self.uncommitted_timer_wait_errors.fetch_add(1, Ordering::Relaxed);
        let timer_desc = match class {
            TimerClass::OneShot => "a timer (`funga_stroma::sleep`)",
            TimerClass::Periodic => "a periodic timer (`funga_stroma::sleep_periodic`)",
        };
        let actor_short = truncate_utf8(actor, MAX_LOG_SOURCE_BYTES);
        let summary_short = truncate_utf8(summary, 128);
        let raw_msg = format!(
            "{actor_short} waited on {timer_desc} while holding uncommitted writes/sends ({summary_short}); a handler must return so its staged writes commit — use `Setup::every(period, target, msg)` for repeating work or named `funga_stroma::after(key, delay, target, msg)` / `Setup::after(...)` for delayed messages"
        );
        let msg = truncate_utf8(&raw_msg, MAX_LOG_ENTRY_BYTES);
        self.uncommitted_timer_wait_logs
            .lock()
            .push(owner, &actor_short, msg.clone());
        self.forward_core_log("runtime", &msg);
        msg
    }

    /// Record and log an uncommitted-timer-wait error for a native actor.
    pub fn record_uncommitted_timer_wait(&self, actor: &str, class: TimerClass, summary: &str) -> String {
        self.record_uncommitted_timer_wait_for("native", actor, class, summary)
    }

    /// Number of uncommitted-timer-wait errors (`sleep` or `sleep_periodic`) observed on this runtime.
    pub fn uncommitted_timer_wait_errors(&self) -> u64 {
        self.uncommitted_timer_wait_errors.load(Ordering::Relaxed)
    }

    /// Alias of [`Self::uncommitted_timer_wait_errors`].
    pub fn uncommitted_periodic_wait_errors(&self) -> u64 {
        self.uncommitted_timer_wait_errors()
    }

    /// Per-source bounded diagnostic log of uncommitted-timer-wait errors.
    pub fn uncommitted_timer_wait_logs(&self) -> Vec<String> {
        self.uncommitted_timer_wait_logs.lock().all()
    }

    /// Alias of [`Self::uncommitted_timer_wait_logs`].
    pub fn uncommitted_periodic_wait_logs(&self) -> Vec<String> {
        self.uncommitted_timer_wait_logs()
    }

    /// Return the human-readable name of `scope`, if live.
    pub fn scope_name(&self, scope: ScopeId) -> Option<String> {
        self.scopes.lock().get(&scope).map(|r| r.name.clone())
    }

    /// Arm (or atomically replace) a named handler timer `(scope, key)`.
    /// Cancels any previously armed timer under the same `(scope, key)` by setting its stop flag,
    /// and returns a monotonic generation token to guard cleanup on natural expiry.
    pub fn arm_named_timer(&self, scope: ScopeId, key: &str, rec: Arc<ActorRec>) -> u64 {
        let timer_gen = self.named_timer_gen.fetch_add(1, Ordering::Relaxed);
        let prev = self
            .named_timers
            .lock()
            .insert((scope, key.to_string()), (timer_gen, rec));
        if let Some((_, old_rec)) = prev {
            old_rec.stop.set();
        }
        timer_gen
    }

    /// Remove a named handler timer entry when its generation completes (never removes a newer
    /// generation that replaced the same key).
    pub fn finish_named_timer(&self, scope: ScopeId, key: &str, timer_gen: u64) {
        let mut g = self.named_timers.lock();
        let k = (scope, key.to_string());
        if g.get(&k).map(|(cur, _)| *cur) == Some(timer_gen) {
            g.remove(&k);
        }
    }

    /// Cancel a live named handler timer `(scope, key)`, returning `true` if one was armed.
    pub fn cancel_named_timer(&self, scope: ScopeId, key: &str) -> bool {
        let prev = self.named_timers.lock().remove(&(scope, key.to_string()));
        if let Some((_, old_rec)) = prev {
            old_rec.stop.set();
            true
        } else {
            false
        }
    }

    /// True if a live named handler timer `(scope, key)` is currently armed.
    pub fn has_named_timer(&self, scope: ScopeId, key: &str) -> bool {
        self.named_timers.lock().contains_key(&(scope, key.to_string()))
    }

    /// Cancel and drop all named handler timers belonging to `scope`.
    pub fn cancel_scope_named_timers(&self, scope: ScopeId) {
        let cancelled: Vec<Arc<ActorRec>> = {
            let mut g = self.named_timers.lock();
            let keys: Vec<(ScopeId, String)> = g.keys().filter(|(sc, _)| *sc == scope).cloned().collect();
            keys.into_iter().filter_map(|k| g.remove(&k).map(|(_, r)| r)).collect()
        };
        for r in cancelled {
            r.stop.set();
        }
    }

    /// Remove all `PerSourceLog` diagnostic buckets owned by unloaded module `mod_id`.
    pub fn clear_module_diagnostics(&self, mod_id: u32, mod_name: &str) {
        let key = format!("mod:{mod_id}");
        {
            let mut l = self.decode_failure_logs.lock();
            l.remove_owner(&key);
            l.remove_owner(mod_name);
        }
        {
            let mut l = self.uncommitted_timer_wait_logs.lock();
            l.remove_owner(&key);
            l.remove_owner(mod_name);
        }
        {
            let mut l = self.commit_send_failure_logs.lock();
            l.remove_owner(&key);
            l.remove_owner(mod_name);
        }
    }

    /// Record and log a commit-time failure of a staged one-way send/emit (e.g. target went `Gone`
    /// between `tell` reservation and handler commit; never silently discarded).
    pub fn record_commit_send_failure(&self, sender_actor: ActorId, sender_mod: u32, target: &str, err: &CallError) {
        #[cfg(feature = "faults")]
        if let Some(f) = self.ledger.faults.get() {
            f.record(crate::faults::Issue::CommitLost, target, err.to_string());
        }
        self.commit_send_failures.fetch_add(1, Ordering::Relaxed);
        let sender_rec = if sender_actor != 0 {
            self.actors.lock().get(&sender_actor).cloned()
        } else {
            None
        };
        let owner = if sender_mod != 0 {
            format!("mod:{sender_mod}")
        } else {
            "native".to_string()
        };
        let sender_label = match &sender_rec {
            Some(r) => format!("actor `{}` (id={})", truncate_utf8(&r.name, 96), r.id),
            None if sender_mod != 0 => format!("module id={sender_mod}"),
            None => "runtime".to_string(),
        };
        let target_short = truncate_utf8(target, MAX_LOG_SOURCE_BYTES);
        let msg = format!("commit send failure from {sender_label} to `{target_short}`: {err}");
        if let Some(rec) = sender_rec {
            rec.health.errors.fetch_add(1, Ordering::Relaxed);
            *rec.health.last_error.lock() = Some(truncate_utf8(&msg, MAX_LOG_ENTRY_BYTES));
        }
        self.commit_send_failure_logs
            .lock()
            .push(&owner, &sender_label, msg.clone());
        self.forward_core_log("runtime", &msg);
    }

    /// Handler decline: a decline was refused and its input answered `Full`; `why` says
    /// which rule refused it. Counted, and the last 256 reasons are kept.
    pub fn record_decline_refused(&self, why: String) {
        self.declines_refused.fetch_add(1, Ordering::Relaxed);
        let mut l = self.decline_refusal_logs.lock();
        if l.len() >= 256 {
            l.pop_front();
        }
        l.push_back(why);
    }

    /// Show a post in [`Self::posts`] for as long as it lives.
    pub fn watch_post(&self, post: std::sync::Weak<dyn crate::post::PostWatch>) {
        let mut posts = self.posts.lock();
        posts.retain(|p| p.strong_count() > 0);
        posts.push(post);
    }

    /// How the posts stand, the fullest first.
    pub fn posts(&self) -> Vec<crate::post::PostFacts> {
        // Asked without the lock: the last one to let go of a post drops what is in it.
        let posts: Vec<_> = self.posts.lock().iter().filter_map(std::sync::Weak::upgrade).collect();
        let mut facts: Vec<_> = posts.iter().map(|p| p.facts()).collect();
        facts.sort_by_key(|f| std::cmp::Reverse(f.waiting));
        facts
    }

    /// A handler was answered `Full` by `targets` and ended well all the same. Either it deals with
    /// that in its own way, or it threw the message away without noticing. The first time for each
    /// handler and kind of target it is said in the log.
    pub fn record_full_passed_over(&self, actor: ActorId, targets: &[Arc<SlotCore>]) {
        // By kind, not by member: a thousand connections are one mistake.
        let went_on = "went on. Unless it keeps the message itself, the message is lost";
        self.tell_of_full(actor, targets.iter().map(|t| &*t.kind), went_on);
    }

    /// A handler ended with `Full`, having met it at `targets` (none: the answer to a call said so), and nobody waits for its
    /// answer: what it was run for (a one-way message, an event, a change of state) is done with, and lost.
    pub fn record_input_lost_to_full(&self, actor: ActorId, targets: &[Arc<SlotCore>]) {
        let gave_up = "ended with that. Nobody waits for its answer, so what it was run for is lost";
        if targets.is_empty() {
            self.tell_of_full(actor, std::iter::once("the answer to a call"), gave_up);
        }
        self.tell_of_full(actor, targets.iter().map(|t| &*t.kind), gave_up);
    }

    fn tell_of_full<'a>(&self, actor: ActorId, targets: impl Iterator<Item = &'a str>, what_it_did: &str) {
        let handler = self
            .actors
            .lock()
            .get(&actor)
            .map_or_else(|| format!("actor {actor}"), |r| r.name.to_string());
        for kind in targets {
            #[cfg(feature = "faults")]
            if let Some(f) = self.ledger.faults.get() {
                f.record(crate::faults::Issue::PassedFull, kind, handler.clone());
            }
            let pair = (handler.clone(), kind.to_string());
            let first = {
                let mut seen = self.full_passed_over.lock();
                let room = seen.len() < FULL_PASSED_OVER_KEPT;
                match seen.get_mut(&pair) {
                    Some(n) => {
                        *n += 1;
                        false
                    }
                    None => {
                        if room {
                            seen.insert(pair.clone(), 1);
                        }
                        room
                    }
                }
            };
            if first && kind != "core/Log@1" {
                self.forward_core_log(
                    "native",
                    &format!(
                        "`{}` sent to `{}`, was answered Full and {what_it_did}: a handler never waits for a place. Decline the input (`send_or_decline`, \
                         `Setup::forward`), or keep the message and send it later",
                        pair.0, pair.1
                    ),
                );
            }
        }
    }

    /// Handler decline: park the member serving `served` on `target`, unless that closes a
    /// cycle of parked members (each waiting for room in a mailbox whose own consumer is parked).
    /// The check and the registration are one step under one lock, so two groups declining on
    /// each other at the same moment cannot both miss the other. `false`: refused, not parked.
    pub fn try_park(&self, served: SlotId, target: SlotId) -> bool {
        let mut parked = self.parked_on.lock();
        let mut cur = target;
        for _ in 0..=parked.len() {
            if cur == served {
                return false;
            }
            match parked.get(&cur) {
                Some(next) => cur = *next,
                None => {
                    parked.insert(served, target);
                    return true;
                }
            }
        }
        false
    }

    /// Number of staged one-way sends whose target failed (e.g. went `Gone`) at handler commit time.
    pub fn commit_send_failures(&self) -> u64 {
        self.commit_send_failures.load(Ordering::Relaxed)
    }

    /// Per-source bounded diagnostic log of commit-time one-way send failures.
    pub fn commit_send_failure_logs(&self) -> Vec<String> {
        self.commit_send_failure_logs.lock().all()
    }

    /// `scope` and the scopes above it that there are, from the inside out.
    #[doc(hidden)]
    pub fn scope_and_ancestors(&self, scope: ScopeId) -> Vec<ScopeId> {
        let scopes = self.scopes.lock();
        let up = |s: &ScopeId| scopes.get(s).and_then(|rec| rec.parent);
        std::iter::successors(Some(scope), up).take(1024).collect()
    }

    pub fn is_scope_descendant(&self, child: ScopeId, ancestor: ScopeId) -> bool {
        if child == ancestor {
            return true;
        }
        let sc = self.scopes.lock();
        let mut cur = child;
        for _ in 0..1024 {
            let Some(rec) = sc.get(&cur) else {
                return false;
            };
            let Some(parent) = rec.parent else {
                return false;
            };
            if parent == ancestor {
                return true;
            }
            cur = parent;
        }
        false
    }

    /// Host-enforced single-writer authorization at write time.
    ///
    /// - For a normal state slot:
    ///   - Inside an actor (`caller != 0`), only the slot's declared producer (`core.producer == Some(caller)`)
    ///     may write. Any other actor — or an actor writing a slot with `producer == None` (e.g. smuggled
    ///     through `Local<StateSlot<S>>`) — is refused with `CallError::Refused(NotOwner)`.
    ///   - Outside an actor (`caller == 0`, e.g. `Plugin::build` or test setup), allowed only when no live
    ///     producer actor currently owns the slot.
    /// - For a `FamilySlot`-managed state slot: allowed for `caller == 0` or any actor within the family's
    ///   declaring owner scope subtree.
    pub fn check_state_writer(&self, core: &SlotCore, caller: ActorId) -> Result<(), CallError> {
        if core.is_family_managed() {
            if crate::seam::authorized_family_slot_write() == core.id {
                return Ok(());
            }
            return Err(CallError::Refused(Refusal::new(
                core.label(),
                "publish",
                RefusalReason::NotOwner,
                "family-managed state entries must be written through their owning `FamilySlot`, not `StateSlot::publish`",
            )));
        }
        let prod = *core.producer.lock();
        if caller != 0 {
            if prod == Some(caller) {
                return Ok(());
            }
            let fix = match prod {
                Some(owner_id) => format!(
                    "state slot is owned by producer actor {owner_id}; send a message to its owning actor/group instead of writing from actor {caller}"
                ),
                None => "state slot has no declaring producer actor; wire it as the output of `s.actor_to` or `s.group` instead of smuggling `StateSlot` via `Local`"
                    .into(),
            };
            return Err(CallError::Refused(Refusal::new(
                core.label(),
                "publish",
                RefusalReason::NotOwner,
                fix,
            )));
        }
        if let Some(owner_id) = prod
            && self.actors.lock().get(&owner_id).is_some_and(|a| !a.done.is_set())
        {
            return Err(CallError::Refused(Refusal::new(
                core.label(),
                "publish",
                RefusalReason::NotOwner,
                format!(
                    "state slot is owned by live producer actor {owner_id}; send a message to its owning actor/group instead of writing externally"
                ),
            )));
        }
        // Outside any actor (`caller == 0`), publishing to a state with no registered producer is
        // permitted only during `Plugin::build` / `stroma_init` for slots owned by the scope being
        // constructed; post-setup writes to producerless slots are always refused.
        let setup_scope = crate::seam::current_setup_scope();
        let owner_scope = *core.owner.lock();
        if setup_scope != 0 && self.is_scope_descendant(owner_scope, setup_scope) {
            return Ok(());
        }
        Err(CallError::Refused(Refusal::new(
            core.label(),
            "publish",
            RefusalReason::NotOwner,
            "state slot has no registered producer actor; wire a producer via `s.actor_to` or `s.group` (or use `FamilySlot` for keyed collections)",
        )))
    }

    /// Declaration-time initial seed authorization (`Setup::state` / `Setup::state_with`):
    /// allowed only when no live producer actor owns the slot yet (the slot can only be seeded
    /// once while empty, never overwritten).
    pub fn check_state_init(&self, core: &SlotCore) -> Result<(), CallError> {
        let prod = *core.producer.lock();
        if let Some(owner_id) = prod
            && self.actors.lock().get(&owner_id).is_some_and(|a| !a.done.is_set())
        {
            return Err(CallError::Refused(Refusal::new(
                core.label(),
                "publish",
                RefusalReason::NotOwner,
                format!("state slot already has live producer actor {owner_id}"),
            )));
        }
        Ok(())
    }

    pub fn claim_family_owner(&self, fam: &FamilyIdx, owner: ScopeId) -> Result<(), String> {
        self.check_family_namespace(fam)?;
        let claimed = {
            let mut g = fam.owner_scope.lock();
            let claimed = self.may_own_family(fam, *g, owner)?;
            if claimed && *g != Some(owner) {
                if g.is_some() {
                    *fam.writer_actor.lock() = None;
                }
                *g = Some(owner);
            }
            claimed
        };
        if claimed && let Some(sc_rec) = self.scopes.lock().get_mut(&owner) {
            sc_rec.owned_families.insert(fam.id);
        }
        Ok(())
    }

    /// Whether [`Self::claim_family_owner`] would succeed now. Changes nothing.
    pub fn check_family_owner(&self, fam: &FamilyIdx, owner: ScopeId) -> Result<(), String> {
        self.check_family_namespace(fam)?;
        let now = *fam.owner_scope.lock();
        self.may_own_family(fam, now, owner).map(|_| ())
    }

    fn check_family_namespace(&self, fam: &FamilyIdx) -> Result<(), String> {
        if fam.ns.first() != Some(&MANAGED_FAMILY_NS_TAG) {
            return Err(format!(
                "family `{}` cannot claim writable ownership on an unmanaged/ordinary slot namespace",
                fam.kind
            ));
        }
        if fam.keys.lock().values().any(|c| !c.is_family_managed()) {
            return Err(format!(
                "family `{}` namespace already contains non-family ordinary slots",
                fam.kind
            ));
        }
        Ok(())
    }

    /// Whether the family becomes `owner`'s: not if a scope around that has it, which is as good.
    fn may_own_family(&self, fam: &FamilyIdx, now: Option<ScopeId>, owner: ScopeId) -> Result<bool, String> {
        let Some(existing) = now.filter(|s| *s != owner) else {
            return Ok(true);
        };
        if self.scopes.lock().get(&existing).is_none_or(|s| s.stopped) {
            return Ok(true);
        }
        if self.is_scope_descendant(owner, existing) {
            return Ok(false);
        }
        Err(format!(
            "family `{}` already has a declaring writer plugin (scope {existing})",
            fam.kind
        ))
    }

    /// Claim exclusive single-writer actor ownership over a managed family.
    /// Rejects a second actor (even within the same plugin) from holding a writable
    /// `FamilySlot` / `LogSlot` simultaneously, closing intra-plugin read-modify-write races.
    pub fn claim_family_writer(&self, fam: &Arc<FamilyIdx>, by: ActorId) -> Result<(), String> {
        if fam.ns.first() != Some(&MANAGED_FAMILY_NS_TAG) {
            return Err(format!("family `{}` is not a managed writable family", fam.kind));
        }
        let Some(owner) = *fam.owner_scope.lock() else {
            return Err(format!("family `{}` has no declaring owner scope", fam.kind));
        };
        let Some(actor) = self.actor_rec(by) else {
            return Err(format!("unknown actor {by} claiming family `{}`", fam.kind));
        };
        if !self.is_scope_descendant(actor.scope, owner) {
            return Err(format!(
                "actor `{}` (scope {}) is outside family `{}` owner scope {owner}",
                actor.name, actor.scope, fam.kind
            ));
        }
        let mut w = fam.writer_actor.lock();
        match *w {
            Some(other) if other != by && self.actors.lock().get(&other).is_some_and(|a| !a.done.is_set()) => {
                Err(format!(
                    "family `{}` already has a writer actor (actor {other}); only one actor may hold `FamilySlot`/`LogSlot`",
                    fam.kind
                ))
            }
            _ => {
                *w = Some(by);
                drop(w);
                let mut pf = actor.produces_families.lock();
                if !pf.iter().any(|x| Arc::ptr_eq(x, fam)) {
                    pf.push(fam.clone());
                }
                Ok(())
            }
        }
    }

    pub fn release_family_writer(&self, fam: &FamilyIdx, by: ActorId) {
        let mut w = fam.writer_actor.lock();
        if *w == Some(by) {
            *w = None;
        }
    }

    /// Single-writer authorization for `FamilySlot` and `LogSlot` mutations:
    /// - Requires the disjoint managed-family namespace (`MANAGED_FAMILY_NS_TAG`).
    /// - Inside an actor (`caller != 0`), only the family's single registered `writer_actor` may write.
    /// - Outside an actor (`caller == 0`), allowed only during `Plugin::build` / `stroma_init` inside
    ///   the family's owning setup scope when no live writer actor owns it yet; post-setup external
    ///   writes (test threads, spawned threads, post-`build` code) are refused with `NotOwner`.
    pub fn check_family_writer(&self, fam: &FamilyIdx, caller: ActorId) -> Result<ScopeId, CallError> {
        if fam.ns.first() != Some(&MANAGED_FAMILY_NS_TAG) {
            return Err(CallError::Refused(Refusal::new(
                fam.kind.as_ref(),
                "family_write",
                RefusalReason::NotOwner,
                "cannot write to an unmanaged/ordinary slot namespace via family API",
            )));
        }
        let Some(owner) = *fam.owner_scope.lock() else {
            return Err(CallError::Refused(Refusal::new(
                fam.kind.as_ref(),
                "family_write",
                RefusalReason::NotOwner,
                "family has no declaring writer plugin; obtain a writable `FamilySlot` via `s.family_slot`",
            )));
        };
        let writer = *fam.writer_actor.lock();
        if caller != 0 {
            if writer == Some(caller)
                && let Some(actor) = self.actor_rec(caller)
                && self.is_scope_descendant(actor.scope, owner)
            {
                return Ok(owner);
            }
            let fix = match writer {
                Some(owner_id) => format!(
                    "family `{}` is owned by writer actor {owner_id}; send a message to its owning actor instead of writing from actor {caller}",
                    fam.kind
                ),
                None => format!(
                    "family `{}` has no registered writer actor; wire `FamilySlot`/`LogSlot` directly as a handler parameter of its own, not inside a `Config` or `Local`",
                    fam.kind
                ),
            };
            return Err(CallError::Refused(Refusal::new(
                fam.kind.as_ref(),
                "family_write",
                RefusalReason::NotOwner,
                fix,
            )));
        }
        if let Some(owner_id) = writer
            && self.actors.lock().get(&owner_id).is_some_and(|a| !a.done.is_set())
        {
            return Err(CallError::Refused(Refusal::new(
                fam.kind.as_ref(),
                "family_write",
                RefusalReason::NotOwner,
                format!(
                    "family `{}` is owned by live writer actor {owner_id}; send a message to its owning actor instead of writing externally",
                    fam.kind
                ),
            )));
        }
        let setup_scope = crate::seam::current_setup_scope();
        if setup_scope != 0 && self.is_scope_descendant(owner, setup_scope) {
            return Ok(owner);
        }
        Err(CallError::Refused(Refusal::new(
            fam.kind.as_ref(),
            "family_write",
            RefusalReason::NotOwner,
            "cannot write to `FamilySlot`/`LogSlot` outside its owning actor after setup; wire a writer actor and send it a message",
        )))
    }

    // Slots
    fn family(&self, kind: &Arc<str>) -> Arc<FamilyIdx> {
        self.family_scoped(kind, &[])
    }

    /// Read-only family lookup; never inserts or allocates on an unknown `(kind, ns)`.
    pub fn lookup_family_scoped(&self, kind: &str, ns: &[u8]) -> Option<Arc<FamilyIdx>> {
        let fams = self.families.lock();
        fams.get(&(Arc::<str>::from(kind), ns.to_vec())).cloned()
    }

    fn record_gone_family(&self, fam: &FamilyIdx) {
        let id = fam.id;
        let mut gf = self.gone_families.lock();
        if gf.1.contains_key(&id) {
            return;
        }
        if gf.0.len() >= GONE_REASON_CAP
            && let Some(old_id) = gf.0.pop_front()
        {
            gf.1.remove(&old_id);
        }
        gf.0.push_back(id);
        gf.1.insert(id, (fam.kind.clone(), fam.ns.clone(), fam.shape_fp()));
    }

    /// A member of `fam` has left: forget the family if it is empty and nobody needs it (`family_is_needed`).
    pub fn try_prune_empty_family(&self, fam: &Arc<FamilyIdx>) {
        self.prune_family(fam, false)
    }

    /// Whether somebody still needs `fam` though it has no member: the plugin that owns it, a scope that declared a handle to
    /// it ([`Self::hold_family`]), or somebody who uses it this moment ([`Self::pin_family`]). Asked under the `families`
    /// lock, under which all of these take hold of it, so that nobody gets a family that is being forgotten.
    fn family_is_needed(fam: &FamilyIdx) -> bool {
        !fam.keys.lock().is_empty()
            || fam.owner_scope.lock().is_some()
            || fam.writer_actor.lock().is_some()
            || !fam.holders.lock().is_empty()
            || fam.pins.load(Ordering::SeqCst) != 0
    }

    /// `declared`: one of those who declared their need has ended. Its tasks may still have to drop their `Arc`s, so those do
    /// not count then; otherwise they do, for code below the plugin interface that has nothing else.
    fn prune_family(&self, fam: &Arc<FamilyIdx>, declared: bool) {
        let pruned = {
            let mut fams = self.families.lock();
            // `families`, `families_by_id` and the caller's own.
            if Self::family_is_needed(fam) || (!declared && Arc::strong_count(fam) > 3) {
                return;
            }
            let key = (fam.kind.clone(), fam.ns.clone());
            if !fams.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, fam)) {
                return;
            }
            fams.remove(&key);
            let mut by_id = self.families_by_id.lock();
            let known = by_id.remove(&fam.id).is_some();
            if known {
                // Recorded while `by_id` is still held, so concurrent `family_by_id` readers cannot
                // observe `fam.id` absent from both maps (order: families -> by_id -> gone_families).
                self.record_gone_family(fam);
            }
            known
        };
        if pruned {
            fam.change_notify.notify();
            fam.notify_all_range_subs();
        }
    }

    /// The plugin `owner`, which declared the family and writes it, ends: the family is without an
    /// owner until another claims it, and forgotten if nobody else needs it (empty claimed families
    /// do not leak across module unload or plugin removal). Whoever reads it keeps it and finds what
    /// the next owner puts there.
    pub fn prune_owned_family(&self, fam: &Arc<FamilyIdx>, owner: ScopeId) {
        let published = {
            let mut g = fam.owner_scope.lock();
            if *g != Some(owner) {
                return;
            }
            *g = None;
            *fam.writer_actor.lock() = None;
            self.scopes.lock().get_mut(&owner).is_some_and(|rec| {
                rec.owned_families.remove(&fam.id);
                rec.published.remove(fam.id)
            })
        };
        if published && let Some(signals) = self.owner_changes.get() {
            signals.wake((fam.kind.clone(), fam.ns.clone(), None));
        }
        self.prune_family(fam, true);
    }

    /// The family `(kind, ns)`, kept while `scope` lives: `scope` declared a handle that names it (`s.family`, `s.family_in`,
    /// `s.to_family`, an import). Such a handle is an id, not an `Arc`, so a family that nothing held was forgotten with its
    /// last member, and the handle was dead for all that came later.
    pub fn hold_family(&self, kind: &str, ns: &[u8], scope: ScopeId) -> Arc<FamilyIdx> {
        let fam = {
            let mut fams = self.families.lock();
            let fam = self.family_in(&mut fams, kind, ns);
            fam.set_holder(scope, true);
            fam
        };
        let alive = self
            .scopes
            .lock()
            .get_mut(&scope)
            .map(|rec| rec.held_families.insert(fam.id))
            .is_some();
        if !alive {
            self.release_family(&fam, scope);
        }
        fam
    }

    /// `scope` needs the family no more.
    pub fn release_family(&self, fam: &Arc<FamilyIdx>, scope: ScopeId) {
        fam.set_holder(scope, false);
        self.prune_family(fam, true);
    }

    /// Who declared to read the state `slot`, which the plugin `provider` writes. The provider holds the slot's family from
    /// now on, so that this stays true for whoever comes.
    pub fn readers(&self, slot: SlotId, provider: ScopeId) -> Result<Readers, CallError> {
        let core = self.slot_by_id(slot)?;
        if core.visibility() != Visibility::Exported {
            return Err(CallError::Failed(format!(
                "{} is private: nobody else can read it",
                core.label()
            )));
        }
        Ok(Readers {
            fam: self.hold_family(&core.kind, &core.family_ns, provider),
            provider,
        })
    }

    /// What `scope` itself made: the labels of its slots as in [`DetailedSlotFacts::label`], and its actors.
    pub fn facts_of_scope(&self, scope: ScopeId) -> (HashSet<String>, HashSet<ActorId>) {
        let (cores, actors): (Vec<Arc<SlotCore>>, HashSet<ActorId>) = match self.scopes.lock().get(&scope) {
            Some(r) => (r.slots.values().cloned().collect(), r.actors.clone()),
            None => Default::default(),
        };
        (cores.iter().map(|c| Self::facts_label(c)).collect(), actors)
    }

    fn facts_label(c: &SlotCore) -> String {
        let key_hex = crate::slot::hex(&c.key);
        if c.family_ns.is_empty() && c.key.is_empty() {
            c.kind.to_string()
        } else if c.family_ns.is_empty() {
            format!("{}[{}]", c.kind, key_hex)
        } else {
            format!("{}[ns={},{}]", c.kind, crate::slot::hex(&c.family_ns), key_hex)
        }
    }

    /// [`Self::hold_family`], refused if the kind's shape is another than the one in use.
    pub fn hold_family_fp(&self, kind: &str, ns: &[u8], fp: u64, scope: ScopeId) -> Result<Arc<FamilyIdx>, String> {
        self.check_kind_shape_fp(kind, ns, fp)?;
        let fam = self.hold_family(kind, ns, scope);
        if let Err((existing, incoming)) = fam.check_or_set_shape_fp(fp) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        Ok(fam)
    }

    /// The family `(kind, ns)`, kept until the pin is dropped: for somebody who has no scope.
    pub fn pin_family(&self, kind: &str, ns: &[u8]) -> FamilyPin {
        let mut fams = self.families.lock();
        let fam = self.family_in(&mut fams, kind, ns);
        fam.pins.fetch_add(1, Ordering::SeqCst);
        FamilyPin { sys: self.clone(), fam }
    }

    fn pin(&self, fam: &Arc<FamilyIdx>) -> FamilyPin {
        let _fams = self.families.lock();
        fam.pins.fetch_add(1, Ordering::SeqCst);
        FamilyPin {
            sys: self.clone(),
            fam: fam.clone(),
        }
    }

    fn family_in(&self, fams: &mut FamMap, kind: &str, ns: &[u8]) -> Arc<FamilyIdx> {
        let name = (Arc::<str>::from(kind), ns.to_vec());
        if let Some(f) = fams.get(&name) {
            return f.clone();
        }
        let f = FamilyIdx::new(self.next_id(), name.0.clone(), name.1.clone());
        // By id before it can be found by name, as for slots (`get_or_create_ns`).
        self.families_by_id.lock().insert(f.id, f.clone());
        fams.insert(name, f.clone());
        f
    }

    pub fn family_scoped(&self, kind: &str, ns: &[u8]) -> Arc<FamilyIdx> {
        self.family_in(&mut self.families.lock(), kind, ns)
    }

    /// Open or create a family index while enforcing kind shape fingerprint compatibility.
    pub fn family_scoped_fp(&self, kind: &str, ns: &[u8], fp: u64) -> Result<Arc<FamilyIdx>, String> {
        self.check_kind_shape_fp(kind, ns, fp)?;
        let fam = self.family_scoped(kind, ns);
        if let Err((existing, incoming)) = fam.check_or_set_shape_fp(fp) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        Ok(fam)
    }

    pub fn family_handle_id(&self, kind: &str, ns: &[u8]) -> FamilyHandleId {
        let fam = self.family_scoped(kind, ns);
        FamilyHandleId {
            sys: self.sys_key(),
            fam: fam.id,
        }
    }

    pub fn family_by_id(&self, id: FamilyId) -> Result<Arc<FamilyIdx>, CallError> {
        if let Some(fam) = self.families_by_id.lock().get(&id).cloned() {
            return Ok(fam);
        }
        let Some((kind, ns, fp)) = self.gone_families.lock().1.get(&id).cloned() else {
            return Err(CallError::InvalidHandle);
        };
        // Nobody held it, so it was forgotten when it was empty. The handle names a kind and a scope, as an import does:
        // when there is such a family again, it is that one.
        match self.lookup_family_scoped(&kind, &ns) {
            Some(fam) if fam.shape_fp() == fp || fam.shape_fp() == 0 || fp == 0 => Ok(fam),
            _ => Err(CallError::Gone(
                "the family has no members, and nobody who runs reads it".into(),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn get_or_create(
        &self,
        kind: &str,
        shape: &'static str,
        key: Vec<u8>,
        shape_fp: u64,
        typed_key: Arc<dyn Any + Send + Sync>,
        owner: ScopeId,
        vis: Visibility,
        make: impl FnOnce(u64, Arc<FamilyIdx>, Vec<u8>, Arc<dyn Any + Send + Sync>) -> Box<dyn Any + Send + Sync>,
    ) -> Arc<SlotCore> {
        self.get_or_create_ns(
            kind,
            Vec::new(),
            shape,
            key,
            shape_fp,
            typed_key,
            owner,
            vis,
            false,
            false,
            make,
            |_| {},
        )
        .0
    }

    /// The parts of a request slot that know its types: byte view, and what the runtime does to its mailbox.
    fn complete_request<T: RequestKind + Codec>(&self, core: &Arc<SlotCore>)
    where
        T::Reply: Codec,
    {
        let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>().cloned() else {
            return;
        };
        self.attach_request(core, &mb);
        if T::MOVED {
            return;
        }
        *core.erased.lock() = Some(Arc::new(Erased::Req(Arc::new(ReqBridge::<T>::new(
            mb,
            Arc::downgrade(core),
        )))));
    }
    fn attach_request<Q: Send + 'static, R: Send + 'static>(&self, core: &SlotCore, mb: &Arc<Mailbox<Q, R>>) {
        core.attach_mailbox(mb);
        let mut fw = core.fail_waiting.lock();
        if fw.is_none() {
            let (mb, rt) = (mb.clone(), self.rt.clone());
            *fw = Some(Arc::new(move |e: CallError, close: bool| {
                mb.fail_all(e, close, rt.now())
            }));
        }
    }
    fn complete_state<T: StateKind + Codec>(core: &Arc<SlotCore>) {
        if let Some(cell) = core.chan.downcast_ref::<Arc<CellOf<T>>>().cloned() {
            *core.erased.lock() = Some(Arc::new(Erased::State(Arc::new(StateBridge::<T>::new(
                cell,
                Arc::downgrade(core),
            )))));
        }
    }
    fn complete_event<T: EventKind + Codec>(core: &Arc<SlotCore>) {
        if let Some(chan) = core.chan.downcast_ref::<Arc<EventChan<T>>>().cloned() {
            core.call_stats.attach_event(&chan);
            *core.erased.lock() = Some(Arc::new(Erased::Event(Arc::new(EventBridge::<T>::new(
                chan,
                Arc::downgrade(core),
            )))));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn get_or_create_ns(
        &self,
        kind: &str,
        ns: Vec<u8>,
        shape: &'static str,
        key: Vec<u8>,
        shape_fp: u64,
        typed_key: Arc<dyn Any + Send + Sync>,
        owner: ScopeId,
        vis: Visibility,
        placeholder: bool,
        family_managed: bool,
        make: impl FnOnce(u64, Arc<FamilyIdx>, Vec<u8>, Arc<dyn Any + Send + Sync>) -> Box<dyn Any + Send + Sync>,
        complete: impl FnOnce(&Arc<SlotCore>),
    ) -> (Arc<SlotCore>, bool) {
        let kind: Arc<str> = kind.into();
        // Isolate private slots in their own disjoint namespace (`0xFE || ...`) while keeping
        // encoded key bytes unmodified so keys starting with `0xFF` (e.g. `u64` 255 / 511,
        // 255-byte strings) never collide or get rejected.
        let ns = if vis == Visibility::Private && ns.first() != Some(&PRIVATE_SLOT_NS_TAG) {
            if let Some(mid) = self.scope_module(owner) {
                private_module_ns(mid)
            } else {
                private_scope_ns(owner)
            }
        } else {
            ns
        };
        // Private slots are never inserted into `System::families` (no external watcher can ever
        // observe them), so avoid inserting an empty, never-pruned `FamilyIdx` for private slots.
        // Pinned until the slot is in it, or it could be forgotten in between and the slot be in a family nobody finds.
        let pin = (vis == Visibility::Exported).then(|| self.pin_family(&kind, &ns));
        let fam = pin
            .as_ref()
            .map_or_else(|| FamilyIdx::new(0, kind.clone(), ns.clone()), |p| p.fam.clone());
        let mut slots = self.slots.lock();
        if let Some(s) = slots.get(&(kind.clone(), ns.clone(), key.clone())) {
            if !placeholder {
                s.transient.store(false, Ordering::Release);
            }
            return (s.clone(), false);
        }
        let id = self.next_id();
        let module = self.scope_module(owner);
        let chan = make(id, fam.clone(), key.clone(), typed_key.clone());
        let core = Arc::new(SlotCore {
            id,
            kind: kind.clone(),
            family_ns: ns.clone(),
            key: key.clone(),
            shape,
            shape_fp: AtomicU64::new(shape_fp),
            typed_key: typed_key.clone(),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Empty),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Empty]),
            owner: Mutex::new(owner),
            module: Mutex::new(module),
            visibility: Mutex::new(vis),
            chan,
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(placeholder),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(family_managed),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        // Install its byte view before publishing it so a module adopting the slot in between
        // cannot see a missing erased channel.
        complete(&core);
        // Insert by id before inserting by name under the same lock: whoever finds the slot by name
        // takes its id and resolves by id, so reversing the order would transiently report
        // `Gone("slot removed")` on a concurrent first send.
        self.slots_by_id.lock().insert(core.id, Arc::downgrade(&core));
        slots.insert((kind.clone(), ns.clone(), key.clone()), core.clone());
        // If an exported placeholder for `(kind, [], key)` is already empty with queued callers
        // waiting on it, wake and fail them immediately with `Refused(PrivateSlot)`.
        let existing_empty_pub = if vis == Visibility::Private && shape == "request" {
            slots
                .get(&(kind.clone(), Vec::new(), key.clone()))
                .filter(|c| c.shape == "request" && matches!(c.status(), Status::Empty))
                .cloned()
        } else {
            None
        };
        drop(slots);
        if let Some(pub_slot) = existing_empty_pub {
            let err = CallError::Refused(Refusal::new(
                kind.as_ref(),
                "call",
                RefusalReason::PrivateSlot,
                "target slot is declared private by its owning module or plugin and cannot be called externally",
            ));
            let fw = pub_slot.fail_waiting.lock().clone();
            if let Some(f) = fw {
                f(err, false);
            } else if let Some(Erased::Req(r)) = self.erased(&pub_slot) {
                r.drain_fail(err, self.rt.now());
            }
        }
        {
            let mut a = self.all_slots.lock();
            if a.len() > 4096 && a.len().is_power_of_two() {
                a.retain(|w| w.strong_count() > 0);
            }
            a.push(Arc::downgrade(&core));
        }
        let owner_alive = {
            let mut sc = self.scopes.lock();
            if let Some(s) = sc.get_mut(&owner)
                && !s.stopping
                && !s.stopped
            {
                s.slots.insert(core.id, core.clone());
                true
            } else {
                false
            }
        };
        if !owner_alive {
            // Owner scope is already stopping/stopped/removed: immediately roll back so no
            // orphaned slot remains in `self.slots` or `fam`.
            self.remove_slot(&core, "owner scope stopping");
            return (core, false);
        }
        if vis == Visibility::Exported {
            let _ = fam.check_or_set_shape_fp(shape_fp);
            self.record_exported_coord(&core);
            let ch_notify = {
                let _w = self.mvcc.write_guard();
                fam.insert_slot(core.clone());
                fam.record_change_committed(FamilyChangeKind::Inserted, Bytes::from_slice(&key), typed_key)
            };
            fam.notify.notify();
            ch_notify.notify();
            if !placeholder {
                self.notify_slot_rebirth(&kind, &ns, &key);
            }
        }
        (core, true)
    }

    pub fn lookup(&self, kind: &str, key: &[u8]) -> Option<Arc<SlotCore>> {
        self.lookup_ns(kind, &[], key)
    }

    pub fn lookup_ns(&self, kind: &str, ns: &[u8], key: &[u8]) -> Option<Arc<SlotCore>> {
        self.slots
            .lock()
            .get(&(Arc::<str>::from(kind), ns.to_vec(), key.to_vec()))
            .cloned()
    }

    /// Returns `true` if any live `Visibility::Private` slot of `(kind, shape, key)` exists in
    /// the disjoint private namespace (`PRIVATE_SLOT_NS_TAG = 0xFE`) owned by a scope/module other
    /// than `caller_actor`.
    pub fn has_foreign_private_slot(&self, kind: &str, shape: &str, key: &[u8], caller_actor: ActorId) -> bool {
        let caller_scope = if caller_actor != 0 {
            self.actor_rec(caller_actor).map(|a| a.scope)
        } else {
            None
        };
        let slots = self.slots.lock();
        for ((k, ns, sk), core) in slots.iter() {
            if k.as_ref() != kind
                || ns.first() != Some(&PRIVATE_SLOT_NS_TAG)
                || core.shape != shape
                || sk.as_slice() != key
                || core.is_gone()
                || core.visibility() != Visibility::Private
            {
                continue;
            }
            let owner_scope = *core.owner.lock();
            if let Some(cs) = caller_scope
                && self.is_scope_descendant(cs, owner_scope)
            {
                continue;
            }
            return true;
        }
        false
    }

    /// If calling `core` cannot ever succeed because the target is already `Gone`, `Failed`, or
    /// declared `Private` by another module/plugin (while no exported producer exists on `ns = []`),
    /// return that error immediately instead of waiting forever.
    pub fn call_target_error(&self, core: &SlotCore, caller_actor: ActorId) -> Option<CallError> {
        if let Some(e) = core.dead_call_error() {
            return Some(e);
        }
        if core.family_ns.is_empty()
            && matches!(core.status(), Status::Empty)
            && self.has_foreign_private_slot(&core.kind, core.shape, &core.key, caller_actor)
        {
            return Some(CallError::Refused(Refusal::new(
                core.kind.as_ref(),
                "call",
                RefusalReason::PrivateSlot,
                "target slot is declared private by its owning module or plugin and cannot be called externally",
            )));
        }
        None
    }

    fn make_state_commit_hook(
        fam: Arc<FamilyIdx>,
        key_bytes: Vec<u8>,
        typed_key: Arc<dyn Any + Send + Sync>,
    ) -> crate::chan::state::CommitHook {
        let weak_fam = Arc::downgrade(&fam);
        let shared_key = Bytes::new(key_bytes);
        Arc::new(move || {
            weak_fam
                .upgrade()
                .map(|f| f.record_change_committed(FamilyChangeKind::Updated, shared_key.clone(), typed_key.clone()))
        })
    }

    /// Typed state slot (created empty if missing; owned by the system scope until adopted).
    pub fn state<T: StateKind>(&self, key: T::Key) -> StateRef<T> {
        self.state_in(self.root, Visibility::Exported, key)
    }
    pub fn try_state_in<T: StateKind>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        key: T::Key,
    ) -> Result<StateRef<T>, String> {
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, &[], T::KIND_FP)?;
        }
        let rt = self.rt.clone();
        let mvcc = self.mvcc.clone();
        let kb = key.encode_key();
        let core = self.get_or_create(
            T::NAME,
            "state",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            move |id, fam, kb, tk| {
                let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(rt, id));
                cell.set_mvcc(mvcc);
                if vis == Visibility::Exported {
                    cell.set_on_commit(Self::make_state_commit_hook(fam, kb, tk));
                }
                Box::new(cell)
            },
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        let Some(cell) = core.chan.downcast_ref::<Arc<CellOf<T>>>().cloned() else {
            return Err(format!("slot {} exists with another representation", T::NAME));
        };
        Ok(StateRef { core, cell })
    }
    pub fn state_in<T: StateKind>(&self, owner: ScopeId, vis: Visibility, key: T::Key) -> StateRef<T> {
        let key_bytes = key.encode_key();
        let rt = self.rt.clone();
        let mvcc = self.mvcc.clone();
        let core = self.get_or_create(
            T::NAME,
            "state",
            key_bytes.clone(),
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            move |id, fam, kb, tk| {
                let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(rt, id));
                cell.set_mvcc(mvcc);
                if vis == Visibility::Exported {
                    cell.set_on_commit(Self::make_state_commit_hook(fam, kb, tk));
                }
                Box::new(cell)
            },
        );
        if let Some(cell) = core.chan.downcast_ref::<Arc<CellOf<T>>>().cloned() {
            return StateRef { core, cell };
        }
        // Representation mismatch (e.g. raw-bytes slot registered under the same kind name):
        // return a detached failed handle rather than panicking.
        let id = self.next_id();
        let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(self.rt.clone(), id));
        cell.set_mvcc(self.mvcc.clone());
        let bad = Arc::new(SlotCore {
            id,
            kind: Arc::from(T::NAME),
            family_ns: Vec::new(),
            key: key_bytes,
            shape: "state",
            shape_fp: AtomicU64::new(T::KIND_FP),
            typed_key: Arc::new(()),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))]),
            owner: Mutex::new(owner),
            module: Mutex::new(self.scope_module(owner)),
            visibility: Mutex::new(vis),
            chan: Box::new(cell.clone()),
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(false),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(false),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        StateRef { core: bad, cell }
    }
    pub fn event<T: EventKind>(&self, key: T::Key) -> EventRef<T> {
        self.event_in(self.root, Visibility::Exported, key)
    }
    pub fn try_event_in<T: EventKind>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        key: T::Key,
    ) -> Result<EventRef<T>, String> {
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, &[], T::KIND_FP)?;
        }
        let kb = key.encode_key();
        let core = self.get_or_create(
            T::NAME,
            "event",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            |_, _, _, _| Box::new(EventChan::<T>::new()),
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        let Some(chan) = core.chan.downcast_ref::<Arc<EventChan<T>>>().cloned() else {
            return Err(format!("slot {} exists with another representation", T::NAME));
        };
        core.call_stats.attach_event(&chan);
        Ok(EventRef { core, chan })
    }
    pub fn event_in<T: EventKind>(&self, owner: ScopeId, vis: Visibility, key: T::Key) -> EventRef<T> {
        let key_bytes = key.encode_key();
        let core = self.get_or_create(
            T::NAME,
            "event",
            key_bytes.clone(),
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            |_, _, _, _| Box::new(EventChan::<T>::new()),
        );
        if let Some(chan) = core.chan.downcast_ref::<Arc<EventChan<T>>>().cloned() {
            core.call_stats.attach_event(&chan);
            return EventRef { core, chan };
        }
        let id = self.next_id();
        let chan = EventChan::<T>::new();
        let bad = Arc::new(SlotCore {
            id,
            kind: Arc::from(T::NAME),
            family_ns: Vec::new(),
            key: key_bytes,
            shape: "event",
            shape_fp: AtomicU64::new(T::KIND_FP),
            typed_key: Arc::new(()),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))]),
            owner: Mutex::new(owner),
            module: Mutex::new(self.scope_module(owner)),
            visibility: Mutex::new(vis),
            chan: Box::new(chan.clone()),
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(false),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(false),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        EventRef { core: bad, chan }
    }
    pub fn request<T: RequestKind>(&self, key: T::Key) -> ReqRef<T> {
        self.request_in(
            self.root,
            Visibility::Exported,
            key,
            DEFAULT_MAILBOX,
            Overload::TellSender,
        )
    }
    pub fn try_request_in<T: RequestKind>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        key: T::Key,
        cap: usize,
        ov: Overload,
    ) -> Result<ReqRef<T>, String> {
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, &[], T::KIND_FP)?;
        }
        let share = self.staged_tell_sender_share_pct();
        let total_share = self.staged_tell_total_share_pct();
        let l = self.ledger.clone();
        let kb = key.encode_key();
        let core = self.get_or_create(
            T::NAME,
            "request",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            move |_, _, _, _| {
                let mb = Mailbox::<T, T::Reply>::new(cap, ov, l);
                mb.set_reserve_share_pct(share);
                mb.set_reserve_total_share_pct(total_share);
                Box::new(mb)
            },
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>().cloned() else {
            return Err(format!("slot {} exists with another representation", T::NAME));
        };
        core.attach_mailbox(&mb);
        if core.fail_waiting.lock().is_none() {
            let m2 = mb.clone();
            let rt = self.rt.clone();
            *core.fail_waiting.lock() = Some(Arc::new(move |e: CallError, close: bool| {
                m2.fail_all(e, close, rt.now())
            }));
        }
        Ok(ReqRef {
            core,
            mb,
            rt: self.rt.clone(),
            from: 0,
        })
    }
    pub fn request_in<T: RequestKind>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        key: T::Key,
        cap: usize,
        ov: Overload,
    ) -> ReqRef<T> {
        let key_bytes = key.encode_key();
        let share = self.staged_tell_sender_share_pct();
        let total_share = self.staged_tell_total_share_pct();
        let l = self.ledger.clone();
        let core = self.get_or_create(
            T::NAME,
            "request",
            key_bytes.clone(),
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            move |_, _, _, _| {
                let mb = Mailbox::<T, T::Reply>::new(cap, ov, l);
                mb.set_reserve_share_pct(share);
                mb.set_reserve_total_share_pct(total_share);
                Box::new(mb)
            },
        );
        if let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>().cloned() {
            core.attach_mailbox(&mb);
            if core.fail_waiting.lock().is_none() {
                let m2 = mb.clone();
                let rt = self.rt.clone();
                *core.fail_waiting.lock() = Some(Arc::new(move |e: CallError, close: bool| {
                    m2.fail_all(e, close, rt.now())
                }));
            }
            return ReqRef {
                core,
                mb,
                rt: self.rt.clone(),
                from: 0,
            };
        }
        let id = self.next_id();
        let mb = self.new_mailbox::<T, T::Reply>(cap, ov);
        let bad = Arc::new(SlotCore {
            id,
            kind: Arc::from(T::NAME),
            family_ns: Vec::new(),
            key: key_bytes,
            shape: "request",
            shape_fp: AtomicU64::new(T::KIND_FP),
            typed_key: Arc::new(()),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Failed(format!(
                "slot {} exists with another representation",
                T::NAME
            ))]),
            owner: Mutex::new(owner),
            module: Mutex::new(self.scope_module(owner)),
            visibility: Mutex::new(vis),
            chan: Box::new(mb.clone()),
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(false),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(false),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        bad.attach_mailbox(&mb);
        ReqRef {
            core: bad,
            mb,
            rt: self.rt.clone(),
            from: 0,
        }
    }

    // Load-order-independent native <-> WASM import/adopt

    /// Import an existing slot (native typed or WASM raw-bytes) or create a placeholder typed
    /// slot ready to be adopted by either a native plugin or a WASM module when it loads.
    pub fn import_state_core<T: StateKind + Codec>(&self, ns: &[u8], key: T::Key) -> Result<Arc<SlotCore>, String> {
        self.import_state_core_as::<T>(T::NAME, ns, key)
    }

    /// Instance-qualified variant of [`Self::import_state_core`] using explicit `kind` name.
    pub fn import_state_core_as<T: StateKind + Codec>(
        &self,
        kind: &str,
        ns: &[u8],
        key: T::Key,
    ) -> Result<Arc<SlotCore>, String> {
        self.check_kind_shape_fp(kind, ns, T::KIND_FP)?;
        let kb = key.encode_key();
        if let Some(c) = self.lookup_ns(kind, ns, &kb) {
            if c.shape != "state" {
                return Err(format!("{kind} is a {} slot, not state", c.shape));
            }
            if let Err((existing, incoming)) = c.check_or_set_shape_fp(T::KIND_FP) {
                return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
            }
            return Ok(c);
        }
        let rt = self.rt.clone();
        let mvcc = self.mvcc.clone();
        let (core, _) = self.get_or_create_ns(
            kind,
            ns.to_vec(),
            "state",
            kb,
            T::KIND_FP,
            Arc::new(key),
            self.root,
            Visibility::Exported,
            true,
            false,
            move |id, fam, kb2, tk| {
                let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(rt, id));
                cell.set_mvcc(mvcc);
                cell.set_on_commit(Self::make_state_commit_hook(fam, kb2, tk));
                Box::new(cell)
            },
            Self::complete_state::<T>,
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        Ok(core)
    }

    pub fn import_request_core<T: RequestKind + Codec>(&self, ns: &[u8], key: T::Key) -> Result<Arc<SlotCore>, String>
    where
        T::Reply: Codec,
    {
        self.import_request_core_as::<T>(T::NAME, ns, key)
    }

    /// Import an existing request slot or create a transient placeholder that `Coming` removes if
    /// no server mounts to adopt it.
    pub fn import_transient_request_core<T: RequestKind + Codec>(
        &self,
        ns: &[u8],
        key: T::Key,
    ) -> Result<(Arc<SlotCore>, bool), String>
    where
        T::Reply: Codec,
    {
        self.import_request_core_inner::<T>(T::NAME, ns, key, true)
    }

    /// Instance-qualified variant of [`Self::import_request_core`] using explicit `kind` name.
    pub fn import_request_core_as<T: RequestKind + Codec>(
        &self,
        kind: &str,
        ns: &[u8],
        key: T::Key,
    ) -> Result<Arc<SlotCore>, String>
    where
        T::Reply: Codec,
    {
        self.import_request_core_inner::<T>(kind, ns, key, false)
            .map(|(c, _)| c)
    }

    fn import_request_core_inner<T: RequestKind + Codec>(
        &self,
        kind: &str,
        ns: &[u8],
        key: T::Key,
        transient: bool,
    ) -> Result<(Arc<SlotCore>, bool), String>
    where
        T::Reply: Codec,
    {
        T::QUEUE.validate()?;
        self.check_kind_shape_fp(kind, ns, T::KIND_FP)?;
        let kb = key.encode_key();
        if let Some(c) = self.lookup_ns(kind, ns, &kb) {
            if c.shape != "request" {
                return Err(format!("{kind} is a {} slot, not request", c.shape));
            }
            if let Err((existing, incoming)) = c.check_or_set_shape_fp(T::KIND_FP) {
                return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
            }
            return Ok((c, false));
        }
        let share = self.staged_tell_sender_share_pct();
        let total_share = self.staged_tell_total_share_pct();
        let l = self.ledger.clone();
        let (core, created) = self.get_or_create_ns(
            kind,
            ns.to_vec(),
            "request",
            kb,
            T::KIND_FP,
            Arc::new(key),
            self.root,
            Visibility::Exported,
            true,
            false,
            move |_, _, _, _| {
                let mb = Mailbox::<T, T::Reply>::bounded(T::QUEUE, Overload::TellSender, l);
                mb.set_reserve_share_pct(share);
                mb.set_reserve_total_share_pct(total_share);
                Box::new(mb)
            },
            |c| {
                if transient {
                    c.transient.store(true, Ordering::Release);
                }
                self.complete_request::<T>(c);
            },
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        if let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>().cloned() {
            // Also for a slot that was made in another way.
            self.attach_request(&core, &mb);
        }
        Ok((core, created))
    }

    pub fn import_event_core<T: EventKind + Codec>(&self, ns: &[u8], key: T::Key) -> Result<Arc<SlotCore>, String> {
        self.import_event_core_as::<T>(T::NAME, ns, key)
    }

    /// Instance-qualified variant of [`Self::import_event_core`] using explicit `kind` name.
    pub fn import_event_core_as<T: EventKind + Codec>(
        &self,
        kind: &str,
        ns: &[u8],
        key: T::Key,
    ) -> Result<Arc<SlotCore>, String> {
        self.check_kind_shape_fp(kind, ns, T::KIND_FP)?;
        let kb = key.encode_key();
        if let Some(c) = self.lookup_ns(kind, ns, &kb) {
            if c.shape != "event" {
                return Err(format!("{kind} is a {} slot, not event", c.shape));
            }
            if let Err((existing, incoming)) = c.check_or_set_shape_fp(T::KIND_FP) {
                return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
            }
            return Ok(c);
        }
        let (core, _) = self.get_or_create_ns(
            kind,
            ns.to_vec(),
            "event",
            kb,
            T::KIND_FP,
            Arc::new(key),
            self.root,
            Visibility::Exported,
            true,
            false,
            |_, _, _, _| Box::new(EventChan::<T>::new()),
            Self::complete_event::<T>,
        );
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        Ok(core)
    }

    /// Declare an owned state/request/event slot on native, adopting any existing placeholder
    /// (whether typed or WASM raw-bytes) and installing its erased bridge.
    pub fn declare_state_core<T: StateKind + Codec>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        ns: &[u8],
        key: T::Key,
    ) -> Result<Arc<SlotCore>, String> {
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, ns, T::KIND_FP)?;
        }
        let kb = key.encode_key();
        let rt = self.rt.clone();
        let mvcc = self.mvcc.clone();
        let (core, created) = self.get_or_create_ns(
            T::NAME,
            ns.to_vec(),
            "state",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            false,
            false,
            move |id, fam, kb2, tk| {
                let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(rt, id));
                cell.set_mvcc(mvcc);
                if vis == Visibility::Exported {
                    cell.set_on_commit(Self::make_state_commit_hook(fam, kb2, tk));
                }
                Box::new(cell)
            },
            Self::complete_state::<T>,
        );
        if core.shape != "state" {
            return Err(format!("{} is a {} slot, not state", T::NAME, core.shape));
        }
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        if !created && core.placeholder.swap(false, Ordering::AcqRel) {
            self.adopt(&core, owner, vis);
            if matches!(core.status(), Status::Failed(_)) {
                core.set_status(Status::Starting);
            }
        }
        Ok(core)
    }

    /// Declare a request slot with the receiver's limits. A slot that an import made takes them, whatever waits there already.
    pub fn declare_request_core<T: RequestKind + Codec>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        ns: &[u8],
        key: T::Key,
        queue: funga_stroma_wire::Queue,
        ov: Overload,
    ) -> Result<Arc<SlotCore>, String>
    where
        T::Reply: Codec,
    {
        queue.validate()?;
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, ns, T::KIND_FP)?;
        }
        let kb = key.encode_key();
        let share = self.staged_tell_sender_share_pct();
        let total_share = self.staged_tell_total_share_pct();
        let l = self.ledger.clone();
        let (core, created) = self.get_or_create_ns(
            T::NAME,
            ns.to_vec(),
            "request",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            false,
            false,
            move |_, _, _, _| {
                let mb = Mailbox::<T, T::Reply>::bounded(queue, ov, l);
                mb.set_reserve_share_pct(share);
                mb.set_reserve_total_share_pct(total_share);
                Box::new(mb)
            },
            |c| self.complete_request::<T>(c),
        );
        if core.shape != "request" {
            return Err(format!("{} is a {} slot, not request", T::NAME, core.shape));
        }
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        if T::MOVED && !core.chan.is::<Arc<Mailbox<T, T::Reply>>>() {
            return Err(format!(
                "{} carries moved fields and needs a typed native slot",
                T::NAME
            ));
        }
        if let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>().cloned() {
            // Also for a slot that was made in another way.
            self.attach_request(&core, &mb);
        }
        // Decide under the same queue lock used by senders, before transferring ownership.
        core.mail()
            .ok_or_else(|| format!("missing request queue for {}", T::NAME))?
            .declare(queue, core.placeholder.load(Ordering::Acquire), self.rt.now())?;
        if !created && core.placeholder.swap(false, Ordering::AcqRel) {
            self.adopt(&core, owner, vis);
            if matches!(core.status(), Status::Failed(_)) {
                core.set_status(Status::Starting);
            }
        }
        Ok(core)
    }

    pub fn declare_event_core<T: EventKind + Codec>(
        &self,
        owner: ScopeId,
        vis: Visibility,
        ns: &[u8],
        key: T::Key,
    ) -> Result<Arc<SlotCore>, String> {
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(T::NAME, ns, T::KIND_FP)?;
        }
        let kb = key.encode_key();
        let (core, created) = self.get_or_create_ns(
            T::NAME,
            ns.to_vec(),
            "event",
            kb,
            T::KIND_FP,
            Arc::new(key),
            owner,
            vis,
            false,
            false,
            |_, _, _, _| Box::new(EventChan::<T>::new()),
            Self::complete_event::<T>,
        );
        if core.shape != "event" {
            return Err(format!("{} is a {} slot, not event", T::NAME, core.shape));
        }
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(T::KIND_FP) {
            return Err(Self::format_shape_fp_mismatch(T::NAME, existing, incoming));
        }
        if !created && core.placeholder.swap(false, Ordering::AcqRel) {
            self.adopt(&core, owner, vis);
            if matches!(core.status(), Status::Failed(_)) {
                core.set_status(Status::Starting);
            }
        }
        Ok(core)
    }

    // Family put / remove (serialized, owner-checked, MVCC-safe)

    fn apply_family_put_typed_locked<T: StateKind + Codec>(
        &self,
        fam: &Arc<FamilyIdx>,
        owner: ScopeId,
        kb: Vec<u8>,
        typed_key: Arc<dyn Any + Send + Sync>,
        val: T,
        new_bytes: Bytes,
    ) -> Result<StagedFamilyCommitEffect, CallError> {
        let ns = fam.ns.clone();
        if let Some(existing) = self.lookup_ns(T::NAME, &ns, &kb) {
            if !existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != ns
                || *existing.owner.lock() != owner
            {
                return Err(CallError::Refused(Refusal::new(
                    existing.label(),
                    "family_write",
                    RefusalReason::NotOwner,
                    "family write refused: target slot is not owned and managed by this family",
                )));
            }
            if let Some(cell) = existing.chan.downcast_ref::<Arc<CellOf<T>>>() {
                let (changed, notify, commit_notify, hook) =
                    cell.put_if_changed_quiet_committed(val, None, |cur, _| {
                        cur.to_bytes().as_slice() == new_bytes.as_ref()
                    });
                if changed {
                    // Pre-warm the erased StateBridge cache with the already-encoded bytes so
                    // readers never trigger an uncharged cold encode.
                    if let Some(m) = cell.meta_committed()
                        && let Some(Erased::State(st)) = self.erased(&existing)
                    {
                        st.seed_cache(m.version, new_bytes);
                    }
                } else {
                    self.record_noop_publish(&existing);
                }
                return Ok(StagedFamilyCommitEffect {
                    slot_notify: notify,
                    commit_notify,
                    write_hook: hook,
                    inserted: false,
                    mark_ready: Some(existing),
                });
            }
            if let Some(Erased::State(st)) = self.erased(&existing) {
                let _fwg = crate::seam::enter_family_slot_write(existing.id);
                let (changed, notify, commit_notify, hook) = st
                    .publish_quiet_committed(&new_bytes, None)
                    .map_err(|e| CallError::Decode(e.0))?;
                if !changed {
                    self.record_noop_publish(&existing);
                }
                return Ok(StagedFamilyCommitEffect {
                    slot_notify: notify,
                    commit_notify,
                    write_hook: hook,
                    inserted: false,
                    mark_ready: Some(existing),
                });
            }
            return Err(CallError::Failed(format!(
                "slot {} has incompatible representation",
                T::NAME
            )));
        }
        let id = self.next_id();
        let rt = self.rt.clone();
        let cell = Arc::new(<CellOf<T> as CellOps<T>>::new(rt, id));
        cell.set_mvcc(self.mvcc.clone());
        cell.put_quiet_committed(val, None);
        let init_version = cell.meta_committed().map_or(1, |m| m.version);
        cell.set_on_commit(Self::make_state_commit_hook(fam.clone(), kb.clone(), typed_key.clone()));
        let module = self.scope_module(owner);
        let fp = if T::KIND_FP != 0 { T::KIND_FP } else { fam.shape_fp() };
        let core = Arc::new(SlotCore {
            id,
            kind: Arc::from(T::NAME),
            family_ns: ns.clone(),
            key: kb.clone(),
            shape: "state",
            shape_fp: AtomicU64::new(fp),
            typed_key: typed_key.clone(),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Ready),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Empty, Status::Ready]),
            owner: Mutex::new(owner),
            module: Mutex::new(module),
            visibility: Mutex::new(Visibility::Exported),
            chan: Box::new(cell.clone()),
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(false),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(true),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        // Seed StateBridge cache immediately with the producer-encoded bytes.
        *core.erased.lock() = Some(Arc::new(Erased::State(Arc::new(StateBridge::<T>::new_with_cache(
            cell,
            Arc::downgrade(&core),
            init_version,
            new_bytes,
        )))));
        // By id before by name (see `get_or_create_ns`).
        self.slots_by_id.lock().insert(core.id, Arc::downgrade(&core));
        self.slots.lock().insert((core.kind.clone(), ns, kb), core.clone());
        self.record_exported_coord(&core);
        {
            let mut a = self.all_slots.lock();
            if a.len() > 4096 && a.len().is_power_of_two() {
                a.retain(|w| w.strong_count() > 0);
            }
            a.push(Arc::downgrade(&core));
        }
        if let Some(sc) = self.scopes.lock().get_mut(&owner) {
            sc.slots.insert(core.id, core.clone());
        }
        fam.insert_slot(core);
        Ok(StagedFamilyCommitEffect {
            slot_notify: None,
            commit_notify: None,
            write_hook: None,
            inserted: true,
            mark_ready: None,
        })
    }

    fn apply_family_put_raw_locked(
        &self,
        fam: &Arc<FamilyIdx>,
        owner: ScopeId,
        key: Vec<u8>,
        typed_key: Arc<dyn Any + Send + Sync>,
        val: Bytes,
    ) -> Result<StagedFamilyCommitEffect, CallError> {
        let existing = fam
            .keys
            .lock()
            .get(key.as_slice())
            .cloned()
            .or_else(|| self.lookup_ns(&fam.kind, &fam.ns, &key));
        if let Some(existing) = existing {
            if !existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != fam.ns
                || *existing.owner.lock() != owner
            {
                return Err(CallError::Refused(Refusal::new(
                    existing.label(),
                    "family_write",
                    RefusalReason::NotOwner,
                    "family write refused: target slot is not owned and managed by this family",
                )));
            }
            if let Some(cell) = existing.chan.downcast_ref::<Arc<ByteSnapCell>>() {
                let (changed, notify, commit_notify, hook) = cell.put_bytes_if_changed_quiet_committed(val, None);
                if !changed {
                    self.record_noop_publish(&existing);
                }
                return Ok(StagedFamilyCommitEffect {
                    slot_notify: notify,
                    commit_notify,
                    write_hook: hook,
                    inserted: false,
                    mark_ready: Some(existing),
                });
            }
            let Some(Erased::State(st)) = self.erased(&existing) else {
                return Err(CallError::Failed(format!(
                    "slot {} is not an erased state slot",
                    fam.kind
                )));
            };
            let _fwg = crate::seam::enter_family_slot_write(existing.id);
            let (changed, notify, commit_notify, hook) = st
                .publish_quiet_committed(&val, None)
                .map_err(|e| CallError::Decode(e.0))?;
            if !changed {
                self.record_noop_publish(&existing);
            }
            return Ok(StagedFamilyCommitEffect {
                slot_notify: notify,
                commit_notify,
                write_hook: hook,
                inserted: false,
                mark_ready: Some(existing),
            });
        }
        let ns = fam.ns.clone();
        let id = self.next_id();
        let cell = Arc::new(ByteSnapCell::new(self.rt.clone(), id));
        cell.set_mvcc(self.mvcc.clone());
        cell.put_bytes_quiet_committed(val, None);
        cell.set_on_commit(Self::make_state_commit_hook(
            fam.clone(),
            key.clone(),
            typed_key.clone(),
        ));
        let module = self.scope_module(owner);
        let fp = fam.shape_fp();
        let core = Arc::new(SlotCore {
            id,
            kind: fam.kind.clone(),
            family_ns: ns.clone(),
            key: key.clone(),
            shape: "state",
            shape_fp: AtomicU64::new(fp),
            typed_key: typed_key.clone(),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Ready),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Empty, Status::Ready]),
            owner: Mutex::new(owner),
            module: Mutex::new(module),
            visibility: Mutex::new(Visibility::Exported),
            chan: Box::new(cell),
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(false),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(true),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        // By id before by name (see `get_or_create_ns`).
        self.slots_by_id.lock().insert(core.id, Arc::downgrade(&core));
        self.slots.lock().insert((core.kind.clone(), ns, key), core.clone());
        self.record_exported_coord(&core);
        {
            let mut a = self.all_slots.lock();
            if a.len() > 4096 && a.len().is_power_of_two() {
                a.retain(|w| w.strong_count() > 0);
            }
            a.push(Arc::downgrade(&core));
        }
        if let Some(sc) = self.scopes.lock().get_mut(&owner) {
            sc.slots.insert(core.id, core.clone());
        }
        fam.insert_slot(core);
        Ok(StagedFamilyCommitEffect {
            slot_notify: None,
            commit_notify: None,
            write_hook: None,
            inserted: true,
            mark_ready: None,
        })
    }

    /// Atomically insert or update a typed state value inside a scoped or global family.
    /// Enforces declaring-plugin ownership, buffers inside an active `WriteTxn` if called from a
    /// handler, populates new slots before firing `Inserted`, and skips equal publishes as no-ops.
    pub fn family_put_state<T: StateKind + Codec>(
        &self,
        fam: &Arc<FamilyIdx>,
        caller: ActorId,
        key: T::Key,
        val: T,
    ) -> Result<(), CallError> {
        let owner = self.check_family_writer(fam, caller)?;
        self.check_state(None, &val)?;
        let kb = key.encode_key();
        // Verify existing slot ownership immediately even if staging in a WriteTxn.
        if let Some(existing) = self.lookup_ns(T::NAME, &fam.ns, &kb)
            && (!existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != fam.ns
                || *existing.owner.lock() != owner)
        {
            return Err(CallError::Refused(Refusal::new(
                existing.label(),
                "family_write",
                RefusalReason::NotOwner,
                "family write refused: target slot is not owned and managed by this family",
            )));
        }
        if let Some(txn_arc) = crate::seam::current_txn(self.sys_key()) {
            let mut txn = txn_arc.lock();
            self.stage_family_put_typed::<T>(&mut txn, fam.clone(), owner, key, val);
            return Ok(());
        }
        let new_bytes = Bytes::new(val.to_bytes());
        let typed_key: Arc<dyn Any + Send + Sync> = Arc::new(key);
        let (eff, ch_notify) = {
            let _commit_guard = self.mvcc.write_guard();
            let _fam_guard = fam.write_lock.lock();
            let eff =
                self.apply_family_put_typed_locked::<T>(fam, owner, kb.clone(), typed_key.clone(), val, new_bytes)?;
            let ch_notify = if eff.inserted {
                Some(fam.record_change_committed(FamilyChangeKind::Inserted, Bytes::new(kb), typed_key))
            } else {
                None
            };
            self.mvcc.bump_seq();
            if let Some(c) = &eff.mark_ready {
                c.set_status(Status::Ready);
            }
            (eff, ch_notify)
        };
        if let Some(n) = eff.slot_notify {
            n.notify();
        }
        if let Some(n) = eff.commit_notify {
            n.notify();
        }
        if let Some(h) = eff.write_hook {
            h();
        }
        if eff.inserted {
            fam.notify.notify();
        }
        if let Some(n) = ch_notify {
            n.notify();
        }
        Ok(())
    }

    /// Raw-bytes family put borrowing `key: &[u8]` and `val: &[u8]` directly from WASM memory
    /// (at most one host heap allocation per existing-key retained write, zero on equal write).
    pub fn family_put_raw_slice(
        &self,
        fam: &Arc<FamilyIdx>,
        caller: ActorId,
        key: &[u8],
        val: &[u8],
    ) -> Result<(), CallError> {
        let owner = self.check_family_writer(fam, caller)?;
        if let Some(existing) = fam.keys.lock().get(key).cloned() {
            if !existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != fam.ns
                || *existing.owner.lock() != owner
            {
                return Err(CallError::Refused(Refusal::new(
                    existing.label(),
                    "family_write",
                    RefusalReason::NotOwner,
                    "family write refused: target slot is not owned and managed by this family",
                )));
            }
            let (changed, slot_notify, commit_notify, write_hook) = {
                let _commit_guard = self.mvcc.write_guard();
                let _fam_guard = fam.write_lock.lock();
                let res = if let Some(cell) = existing.chan.downcast_ref::<Arc<ByteSnapCell>>() {
                    cell.put_slice_if_changed_quiet_committed(val, None)
                } else {
                    let Some(Erased::State(st)) = self.erased(&existing) else {
                        return Err(CallError::Failed(format!(
                            "slot {} is not an erased state slot",
                            fam.kind
                        )));
                    };
                    let _fwg = crate::seam::enter_family_slot_write(existing.id);
                    st.publish_quiet_committed(val, None)
                        .map_err(|e| CallError::Decode(e.0))?
                };
                if !res.0 {
                    self.record_noop_publish(&existing);
                }
                self.mvcc.bump_seq();
                if matches!(existing.status(), Status::Empty | Status::Starting) {
                    existing.set_status(Status::Ready);
                }
                res
            };
            let _ = changed;
            if let Some(n) = slot_notify {
                n.notify();
            }
            if let Some(n) = commit_notify {
                n.notify();
            }
            if let Some(h) = write_hook {
                h();
            }
            return Ok(());
        }
        self.family_put_raw_owned(fam, owner, key.to_vec(), val)
    }

    fn family_put_raw_owned(
        &self,
        fam: &Arc<FamilyIdx>,
        owner: ScopeId,
        key: Vec<u8>,
        val: &[u8],
    ) -> Result<(), CallError> {
        if let Some(existing) = self.lookup_ns(&fam.kind, &fam.ns, &key)
            && (!existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != fam.ns
                || *existing.owner.lock() != owner)
        {
            return Err(CallError::Refused(Refusal::new(
                existing.label(),
                "family_write",
                RefusalReason::NotOwner,
                "family write refused: target slot is not owned and managed by this family",
            )));
        }
        let typed_key: Arc<dyn Any + Send + Sync> = Arc::new(key.clone());
        let (eff, ch_notify) = {
            let _commit_guard = self.mvcc.write_guard();
            let _fam_guard = fam.write_lock.lock();
            let eff =
                self.apply_family_put_raw_locked(fam, owner, key.clone(), typed_key.clone(), Bytes::from_slice(val))?;
            let ch_notify = if eff.inserted {
                Some(fam.record_change_committed(FamilyChangeKind::Inserted, Bytes::new(key), typed_key))
            } else {
                None
            };
            self.mvcc.bump_seq();
            if let Some(c) = &eff.mark_ready {
                c.set_status(Status::Ready);
            }
            (eff, ch_notify)
        };
        if let Some(n) = eff.slot_notify {
            n.notify();
        }
        if let Some(n) = eff.commit_notify {
            n.notify();
        }
        if let Some(h) = eff.write_hook {
            h();
        }
        if eff.inserted {
            fam.notify.notify();
        }
        if let Some(n) = ch_notify {
            n.notify();
        }
        Ok(())
    }

    /// Raw-bytes family put on `SortEncode`-encoded `key` bytes (one key encoding, no second sort copy).
    pub fn family_put_raw(
        &self,
        fam: &Arc<FamilyIdx>,
        caller: ActorId,
        key: Vec<u8>,
        val: &[u8],
    ) -> Result<(), CallError> {
        self.family_put_raw_slice(fam, caller, &key, val)
    }

    /// Atomically remove a key from a family (enforces declaring-plugin ownership and buffers
    /// inside an active handler `WriteTxn`).
    pub fn family_remove_raw(&self, fam: &Arc<FamilyIdx>, caller: ActorId, key: &[u8]) -> Result<bool, CallError> {
        let owner = self.check_family_writer(fam, caller)?;
        if let Some(txn_arc) = crate::seam::current_txn(self.sys_key()) {
            let mut txn = txn_arc.lock();
            let existed = match txn.staged_family_get(fam.id, key) {
                Some(Some(_)) => true,
                Some(None) => false,
                None => {
                    if let Some(existing) = self.lookup_ns(&fam.kind, &fam.ns, key) {
                        if !existing.is_family_managed()
                            || existing.visibility() == Visibility::Private
                            || existing.producer.lock().is_some()
                            || existing.family_ns != fam.ns
                            || *existing.owner.lock() != owner
                        {
                            return Err(CallError::Refused(Refusal::new(
                                existing.label(),
                                "family_write",
                                RefusalReason::NotOwner,
                                "family remove refused: target slot is not owned and managed by this family",
                            )));
                        }
                        true
                    } else {
                        false
                    }
                }
            };
            self.stage_family_remove(&mut txn, fam.clone(), owner, key.to_vec());
            return Ok(existed);
        }
        let removed_core = {
            let _commit_guard = self.mvcc.write_guard();
            let _fam_guard = fam.write_lock.lock();
            let Some(existing) = self.lookup_ns(&fam.kind, &fam.ns, key) else {
                return Ok(false);
            };
            if !existing.is_family_managed()
                || existing.visibility() == Visibility::Private
                || existing.producer.lock().is_some()
                || existing.family_ns != fam.ns
                || *existing.owner.lock() != owner
            {
                return Err(CallError::Refused(Refusal::new(
                    existing.label(),
                    "family_write",
                    RefusalReason::NotOwner,
                    "family remove refused: target slot is not owned and managed by this family",
                )));
            }
            {
                let mut slots = self.slots.lock();
                if let Some(s) = slots.get(&(existing.kind.clone(), existing.family_ns.clone(), existing.key.clone()))
                    && Arc::ptr_eq(s, &existing)
                {
                    slots.remove(&(existing.kind.clone(), existing.family_ns.clone(), existing.key.clone()));
                }
            }
            fam.remove_slot_entry(&existing);
            let ch_notify = fam.record_change_committed(
                FamilyChangeKind::Removed,
                Bytes::from_slice(&existing.key),
                existing.typed_key.clone(),
            );
            self.mvcc.bump_seq();
            self.finalize_removed_slot(&existing, "removed from family");
            ch_notify
        };
        fam.notify.notify();
        removed_core.notify();
        Ok(true)
    }

    /// O(1) member count for `fam` without copying any keys.
    /// Accounts for any staged puts/removes in an active `WriteTxn`.
    pub fn family_len(&self, fam: &FamilyIdx, txn: Option<&WriteTxn>) -> usize {
        let _rg = self.commit_read_guard();
        let keys = fam.keys.lock();
        let mut count = keys.len();
        if let Some(t) = txn
            && let Some(r) = t.rare.as_deref()
            && r.family_touched.contains(&fam.id)
        {
            for ((fid, kb), op) in &r.family_ops {
                if *fid != fam.id {
                    continue;
                }
                let exists = keys.contains_key(kb);
                let is_put = matches!(op, StagedFamilyOp::Put { .. });
                match (exists, is_put) {
                    (false, true) => count = count.saturating_add(1),
                    (true, false) => count = count.saturating_sub(1),
                    _ => {}
                }
            }
        }
        count
    }

    /// Streaming directional range scan over `fam` with no unbounded temporary allocations:
    /// - Merges committed `fam.keys` (`SortEncode` order) and staged `WriteTxn::family_sorted_puts`
    ///   in a two-pointer ordered walk (allocates no temporary key vectors, hash sets, or merge
    ///   maps, and maintains no duplicate sort indexes).
    /// - Filters on visibility and `allow_key` during ordered iteration before counting toward
    ///   `opts.limit`, before reading slot values, and before charging `opts.max_bytes`.
    /// - Enforces `opts.max_bytes` (including outer framing and per-row wire/temporary overhead)
    ///   incrementally before allocating or passing each row to `on_row`.
    /// - Emits rows in iteration order (ascending when `!opts.from_end`, descending when `opts.from_end`).
    #[allow(clippy::too_many_arguments)]
    pub fn family_range_stream<FKey, FRow>(
        &self,
        fam: &FamilyIdx,
        bounds: (FamilyRangeRawBound, FamilyRangeRawBound),
        opts: FamilyRangeOpts,
        caller_mod: Option<u32>,
        txn: Option<&WriteTxn>,
        mut allow_key: FKey,
        mut on_row: FRow,
    ) -> Result<(), CallError>
    where
        FKey: FnMut(&[u8]) -> Result<bool, CallError>,
        FRow: FnMut(&[u8], Option<&[u8]>) -> Result<(), CallError>,
    {
        if opts.limit == 0 {
            return Ok(());
        }
        let (start, end) = bounds;
        let lo = match start {
            FamilyRangeRawBound::Unbounded => Bound::Unbounded,
            FamilyRangeRawBound::Included(k) => Bound::Included(k),
            FamilyRangeRawBound::Excluded(k) => Bound::Excluded(k),
        };
        let hi = match end {
            FamilyRangeRawBound::Unbounded => Bound::Unbounded,
            FamilyRangeRawBound::Included(k) => Bound::Included(k),
            FamilyRangeRawBound::Excluded(k) => Bound::Excluded(k),
        };
        if bounds_inverted(&lo, &hi) {
            return Ok(());
        }

        enum CommittedIter<'a> {
            Fwd(std::collections::btree_map::Range<'a, Vec<u8>, Arc<SlotCore>>),
            Rev(std::iter::Rev<std::collections::btree_map::Range<'a, Vec<u8>, Arc<SlotCore>>>),
        }
        impl<'a> Iterator for CommittedIter<'a> {
            type Item = (&'a Vec<u8>, &'a Arc<SlotCore>);
            fn next(&mut self) -> Option<Self::Item> {
                match self {
                    CommittedIter::Fwd(it) => it.next(),
                    CommittedIter::Rev(it) => it.next(),
                }
            }
        }
        enum StagedIter<'a> {
            Empty,
            Fwd(std::collections::btree_map::Range<'a, Vec<u8>, Bytes>),
            Rev(std::iter::Rev<std::collections::btree_map::Range<'a, Vec<u8>, Bytes>>),
        }
        impl<'a> Iterator for StagedIter<'a> {
            type Item = (&'a Vec<u8>, &'a Bytes);
            fn next(&mut self) -> Option<Self::Item> {
                match self {
                    StagedIter::Empty => None,
                    StagedIter::Fwd(it) => it.next(),
                    StagedIter::Rev(it) => it.next(),
                }
            }
        }

        let _rg = self.commit_read_guard();
        let active_txn = txn.filter(|t| t.has_family_writes(fam.id));
        let idx = fam.keys.lock();
        let mut c_iter = if opts.from_end {
            CommittedIter::Rev(idx.range((lo.clone(), hi.clone())).rev())
        } else {
            CommittedIter::Fwd(idx.range((lo.clone(), hi.clone())))
        };
        let mut s_iter = match active_txn.and_then(|t| t.staged_family_sorted_puts(fam.id)) {
            Some(bm) if opts.from_end => StagedIter::Rev(bm.range((lo, hi)).rev()),
            Some(bm) => StagedIter::Fwd(bm.range((lo, hi))),
            None => StagedIter::Empty,
        };

        fn next_visible_committed<'a>(
            it: &mut CommittedIter<'a>,
            fam_id: FamilyId,
            caller_mod: Option<u32>,
            active_txn: Option<&WriteTxn>,
        ) -> Option<(&'a [u8], &'a Arc<SlotCore>)> {
            for (kb, core) in it.by_ref() {
                if core.visibility() != Visibility::Exported && core.module() != caller_mod {
                    continue;
                }
                if active_txn.is_some_and(|t| t.has_staged_family_key(fam_id, kb)) {
                    continue;
                }
                return Some((kb.as_slice(), core));
            }
            None
        }

        let mut c_peek = next_visible_committed(&mut c_iter, fam.id, caller_mod, active_txn);
        let mut s_peek = s_iter.next();
        let mut emitted = 0usize;
        let mut total_bytes = 0usize;

        while emitted < opts.limit {
            enum Pick<'a> {
                Committed(&'a [u8], &'a Arc<SlotCore>),
                Staged(&'a [u8], &'a Bytes),
            }
            let picked = match (c_peek, s_peek) {
                (Some((ckb, ccore)), Some((skb, sbytes))) => {
                    let skb_s = skb.as_slice();
                    let take_staged = if opts.from_end { skb_s >= ckb } else { skb_s <= ckb };
                    if take_staged {
                        if skb_s == ckb {
                            c_peek = next_visible_committed(&mut c_iter, fam.id, caller_mod, active_txn);
                        }
                        s_peek = s_iter.next();
                        Pick::Staged(skb_s, sbytes)
                    } else {
                        c_peek = next_visible_committed(&mut c_iter, fam.id, caller_mod, active_txn);
                        Pick::Committed(ckb, ccore)
                    }
                }
                (Some((ckb, ccore)), None) => {
                    c_peek = next_visible_committed(&mut c_iter, fam.id, caller_mod, active_txn);
                    Pick::Committed(ckb, ccore)
                }
                (None, Some((skb, sbytes))) => {
                    s_peek = s_iter.next();
                    Pick::Staged(skb.as_slice(), sbytes)
                }
                (None, None) => break,
            };

            let key_bytes = match picked {
                Pick::Committed(kb, _) => kb,
                Pick::Staged(kb, _) => kb,
            };
            // Filter on visibility and per-key grants during ordered iteration before counting
            // rows, reading values, or consuming the byte budget.
            if !allow_key(key_bytes)? {
                continue;
            }
            // Enforce key + per-row overhead against `max_bytes` before reading value or allocating.
            let base_add = key_bytes
                .len()
                .saturating_add(FAMILY_RANGE_ROW_OVERHEAD)
                .saturating_add(if emitted == 0 { FAMILY_RANGE_OUTER_OVERHEAD } else { 0 });
            if opts.max_bytes > 0 && total_bytes.saturating_add(base_add) > opts.max_bytes {
                return Err(CallError::OutOfMemory);
            }
            let val_budget = if opts.max_bytes > 0 {
                Some(opts.max_bytes.saturating_sub(total_bytes.saturating_add(base_add)))
            } else {
                None
            };
            let committed_val: Option<Bytes>;
            let val_slice: Option<&[u8]> = if opts.keys_only {
                None
            } else {
                match picked {
                    Pick::Staged(_, b) => Some(b.as_ref()),
                    Pick::Committed(_, core) => {
                        // Bounded read rejects oversized cold or cached rows before encoding or
                        // retaining an unbounded buffer.
                        committed_val = if let Some(Erased::State(st)) = self.erased(core) {
                            st.latest_bounded(val_budget)?.map(|(_, b)| b)
                        } else {
                            None
                        };
                        committed_val.as_deref()
                    }
                }
            };
            let val_len = val_slice.map_or(0, |b| b.len());
            if opts.max_bytes > 0 {
                let row_total = base_add.saturating_add(val_len);
                let next_total = total_bytes.saturating_add(row_total);
                if next_total > opts.max_bytes {
                    return Err(CallError::OutOfMemory);
                }
                total_bytes = next_total;
            }
            on_row(key_bytes, val_slice)?;
            emitted = emitted.saturating_add(1);
        }
        Ok(())
    }

    /// Bounded, directional, order-preserving range scan over `fam` returning up to `opts.limit`
    /// items (with optional value bytes) in O(log N + K) time.
    /// Merges read-your-own-writes when `txn` has staged ops for `fam.id`.
    /// Never panics on inverted or degenerate bounds (returns empty).
    pub fn family_range_raw(
        &self,
        fam: &FamilyIdx,
        start: FamilyRangeRawBound,
        end: FamilyRangeRawBound,
        opts: FamilyRangeOpts,
        caller_mod: Option<u32>,
        txn: Option<&WriteTxn>,
    ) -> Result<Vec<FamilyRangeRawItem>, CallError> {
        let mut out = Vec::new();
        self.family_range_stream(
            fam,
            (start, end),
            opts,
            caller_mod,
            txn,
            |_| Ok(true),
            |key, value| {
                out.push(FamilyRangeRawItem {
                    key: key.to_vec(),
                    value: value.map(|b| Bytes::new(b.to_vec())),
                });
                Ok(())
            },
        )?;
        if opts.from_end && !opts.descending {
            out.reverse();
        }
        Ok(out)
    }

    /// Producing end of a state slot. Rejects a second producer.
    pub fn produce_state<T: StateKind>(&self, r: &StateRef<T>, by: ActorId) -> Result<StateOut<T>, String> {
        self.claim(&r.core, by)?;
        Ok(StateOut { r: r.clone(), by })
    }
    pub fn produce_event<T: EventKind>(&self, r: &EventRef<T>, by: ActorId) -> Result<EventOut<T>, String> {
        self.claim(&r.core, by)?;
        Ok(EventOut { r: r.clone() })
    }
    pub fn claim(&self, core: &Arc<SlotCore>, by: ActorId) -> Result<(), String> {
        let mut p = core.producer.lock();
        match *p {
            Some(other)
                if other != by
                    && self
                        .actors
                        .lock()
                        .get(&other)
                        .map(|a| !a.done.is_set())
                        .unwrap_or(false) =>
            {
                Err(format!("{} already has a producer (actor {other})", core.label()))
            }
            _ => {
                *p = Some(by);
                Ok(())
            }
        }
    }
    pub fn release(&self, core: &Arc<SlotCore>, by: ActorId) {
        {
            let mut p = core.producer.lock();
            if *p != Some(by) {
                return;
            }
            *p = None;
        }
        if core.shape == "request" {
            self.settle_unserved(core);
        }
    }

    /// Keyed family: every slot of one kind (unscoped / global namespace).
    pub fn family_of<T: Kind>(&self) -> Family<T> {
        self.family_of_ns(&[])
    }

    /// Keyed family scoped to a specific namespace (isolates sibling plugin instances).
    pub fn family_of_ns<T: Kind>(&self, ns: &[u8]) -> Family<T> {
        Family {
            idx: self.family_scoped(T::NAME, ns),
            sys: self.clone(),
            _t: std::marker::PhantomData,
        }
    }

    /// Wrap an already-resolved [`FamilyIdx`] (preserving instance-qualified `fam.kind` and `fam.ns`).
    pub fn family_of_idx<T: Kind>(&self, idx: Arc<FamilyIdx>) -> Family<T> {
        Family {
            idx,
            sys: self.clone(),
            _t: std::marker::PhantomData,
        }
    }

    /// Raw encoded keys of every live slot of `kind` (excluding private slots unless `module` owns them).
    pub fn family_keys_raw(&self, kind: &str, module: Option<u32>) -> Vec<Vec<u8>> {
        self.family_keys_raw_ns(kind, &[], module)
    }

    /// Raw encoded keys of every live slot in `(kind, ns)`.
    /// Never inserts or allocates a `FamilyIdx` on an unknown `(kind, ns)`.
    pub fn family_keys_raw_ns(&self, kind: &str, ns: &[u8], module: Option<u32>) -> Vec<Vec<u8>> {
        let _rg = self.commit_read_guard();
        let Some(fam) = self.lookup_family_scoped(kind, ns) else {
            return Vec::new();
        };
        fam.keys
            .lock()
            .iter()
            .filter(|(_, core)| core.visibility() == Visibility::Exported || core.module() == module)
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Atomic single-key lookup inside `fam` (used by WASM guest family lookups and native `Family::get_core`).
    pub fn family_lookup_core_at(&self, fam: &FamilyIdx, key: &[u8]) -> Option<Arc<SlotCore>> {
        let _rg = self.commit_read_guard();
        fam.keys.lock().get(key).cloned()
    }

    /// Notifier for key additions/removals on `kind`.
    pub fn family_notify(&self, kind: &str) -> Arc<Notify> {
        self.family(&Arc::<str>::from(kind)).notify.clone()
    }

    /// `core`, a request slot, gives up its name, and keeps what waits at it: the next one that is asked for by that name is
    /// another. The family's change log is not told here: `core`'s `Removed` is written when `core` is removed, after the
    /// `Inserted` of the slot that has the name by then. Nobody reads that log for a family of request slots (`changes_since`
    /// and `watch_range` are for states; `for_every_key` and the hosts read the keys themselves). Whoever starts to has to
    /// write it here, under the commit guard, and not again at the removal.
    pub(crate) fn give_up_name(&self, core: &Arc<SlotCore>) {
        let mut slots = self.slots.lock();
        let name = (core.kind.clone(), core.family_ns.clone(), core.key.clone());
        if slots.get(&name).is_some_and(|s| Arc::ptr_eq(s, core)) {
            slots.remove(&name);
        }
        drop(slots);
        if let Some(fam) = self.lookup_family_scoped(&core.kind, &core.family_ns) {
            fam.remove_slot_entry(core);
        }
    }

    fn finalize_removed_slot(&self, core: &Arc<SlotCore>, reason: &str) {
        // The reason is there before the id goes, as in `remove_slot_failed`: whoever looks the id up in
        // between is told why the slot is gone, not that there never was one. Until the id goes, a
        // handle taken earlier still finds the slot; the removal happens at that moment for it.
        {
            let mut gr = self.gone_reasons.lock();
            if gr.0.len() >= GONE_REASON_CAP
                && let Some(old_id) = gr.0.pop_front()
            {
                gr.1.remove(&old_id);
            }
            gr.0.push_back(core.id);
            gr.1.insert(core.id, reason.into());
        }
        core.set_status(Status::Gone(reason.into()));
        self.slots_by_id.lock().remove(&core.id);
        let fw = core.fail_waiting.lock().clone();
        if let Some(f) = fw {
            f(CallError::Gone(reason.into()), true);
        }
        let ex = core
            .erased
            .lock()
            .as_ref()
            .and_then(|e| e.downcast_ref::<Erased>().cloned());
        if let Some(c) = ex {
            match c {
                Erased::State(s) => s.notifier().notify(),
                Erased::Event(_) => {}
                Erased::Req(r) => {
                    if fw_none(&core.fail_waiting) {
                        r.drain_fail(CallError::Gone(reason.into()), self.rt.now());
                    }
                    r.notifier().notify()
                }
            }
        }
        self.forget_slot(core);
        self.module_lifecycle_notify.notify();
    }

    /// Atomically unlink an unadopted transient placeholder from `self.slots` while `coming` is
    /// held, preventing any later lookup from finding it; finish with [`Self::finish_removed_slot`].
    pub(crate) fn unlink_transient_placeholder(&self, core: &Arc<SlotCore>) -> bool {
        let mut slots = self.slots.lock();
        if !core.transient.load(Ordering::Acquire) || !core.placeholder.load(Ordering::Acquire) || !core.is_unserved() {
            return false;
        }
        let name = (core.kind.clone(), core.family_ns.clone(), core.key.clone());
        if slots.get(&name).is_some_and(|s| Arc::ptr_eq(s, core)) && core.placeholder.swap(false, Ordering::AcqRel) {
            core.transient.store(false, Ordering::Release);
            slots.remove(&name);
            true
        } else {
            false
        }
    }

    /// Remove a slot: handles report gone, waiting messages are failed.
    pub fn remove_slot(&self, core: &Arc<SlotCore>, reason: &str) {
        {
            let mut slots = self.slots.lock();
            if let Some(s) = slots.get(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()))
                && Arc::ptr_eq(s, core)
            {
                slots.remove(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()));
            }
        }
        self.finish_removed_slot(core, reason);
    }

    pub(crate) fn finish_removed_slot(&self, core: &Arc<SlotCore>, reason: &str) {
        if core.visibility() == Visibility::Exported
            && let Some(fam) = self.lookup_family_scoped(&core.kind, &core.family_ns)
        {
            let ch_notify = {
                let _w = self.mvcc.write_guard();
                fam.remove_slot_entry(core);
                fam.record_change_committed(
                    FamilyChangeKind::Removed,
                    Bytes::from_slice(&core.key),
                    core.typed_key.clone(),
                )
            };
            fam.notify.notify();
            ch_notify.notify();
            self.try_prune_empty_family(&fam);
        }
        self.finalize_removed_slot(core, reason);
    }
    fn forget_slot(&self, core: &SlotCore) {
        let owner = *core.owner.lock();
        let published = self.scopes.lock().get_mut(&owner).is_some_and(|rec| {
            rec.slots.remove(&core.id);
            core.shape == "state" && !core.is_family_managed() && rec.published.remove(core.id)
        });
        if published && let Some(signals) = self.owner_changes.get() {
            signals.wake((core.kind.clone(), core.family_ns.clone(), Some(core.key.clone())));
        }
    }

    /// Move a slot to another owner scope (e.g. a module adopts slots created by early lookups).
    pub fn adopt(&self, core: &Arc<SlotCore>, owner: ScopeId, vis: Visibility) {
        let prev = std::mem::replace(&mut *core.owner.lock(), owner);
        *core.visibility.lock() = vis;
        *core.module.lock() = self.scope_module(owner);
        let mut sc = self.scopes.lock();
        if let Some(p) = sc.get_mut(&prev) {
            p.slots.remove(&core.id);
        }
        if let Some(n) = sc.get_mut(&owner) {
            n.slots.insert(core.id, core.clone());
        }
        drop(sc);
        if vis == Visibility::Exported {
            self.record_exported_coord(core);
            self.notify_slot_rebirth(&core.kind, &core.family_ns, &core.key);
            self.module_lifecycle_notify.notify();
        }
    }

    pub fn set_account(&self, core: &Arc<SlotCore>, a: Option<AccountRef>) {
        *core.account.lock() = a;
    }

    // Bridges (kinds crossing to foreign drivers)
    pub fn bridge_state<T: StateKind + Codec>(&self) {
        self.bridges.lock().insert(
            T::NAME.into(),
            (
                std::any::TypeId::of::<T>(),
                Arc::new(|c: &Arc<SlotCore>| {
                    let cell = c.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                    Some(Erased::State(Arc::new(StateBridge::<T>::new(cell, Arc::downgrade(c)))))
                }),
            ),
        );
    }
    pub fn bridge_table<T>(&self)
    where
        T: StateKind<Backing = crate::chan::state::SharedB> + crate::chan::table::TableValue,
    {
        self.bridges.lock().insert(
            T::NAME.into(),
            (
                std::any::TypeId::of::<T>(),
                Arc::new(|c: &Arc<SlotCore>| {
                    let cell = c.chan.downcast_ref::<Arc<SharedCell<T>>>()?.clone();
                    Some(Erased::State(Arc::new(TableBridge::<T>::new(cell, Arc::downgrade(c)))))
                }),
            ),
        );
    }
    pub fn bridge_event<T: EventKind + Codec>(&self) {
        self.bridges.lock().insert(
            T::NAME.into(),
            (
                std::any::TypeId::of::<T>(),
                Arc::new(|c: &Arc<SlotCore>| {
                    let chan = c.chan.downcast_ref::<Arc<EventChan<T>>>()?.clone();
                    Some(Erased::Event(Arc::new(EventBridge::<T>::new(chan, Arc::downgrade(c)))))
                }),
            ),
        );
    }
    pub fn bridge_request<T: RequestKind + Codec>(&self)
    where
        T::Reply: Codec,
    {
        if T::MOVED {
            return;
        }
        self.bridges.lock().insert(
            T::NAME.into(),
            (
                std::any::TypeId::of::<T>(),
                Arc::new(|c: &Arc<SlotCore>| {
                    let mb = c.chan.downcast_ref::<Arc<Mailbox<T, T::Reply>>>()?.clone();
                    Some(Erased::Req(Arc::new(ReqBridge::<T>::new(mb, Arc::downgrade(c)))))
                }),
            ),
        );
    }
    pub fn is_bridged(&self, kind: &str) -> bool {
        self.bridges.lock().contains_key(kind)
    }

    /// Byte-level view of a slot, if its kind is bridged or dynamic.
    pub fn erased(&self, core: &Arc<SlotCore>) -> Option<Erased> {
        if let Some(e) = &*core.erased.lock() {
            return e.downcast_ref::<Erased>().cloned();
        }
        let b = self.bridges.lock().get(&core.kind).map(|(_, f)| f.clone());
        let bridged = b.and_then(|f| f(core));
        let e = match bridged {
            Some(e) => e,
            None => {
                if let Some(c) = core.chan.downcast_ref::<Arc<ByteSnapCell>>() {
                    Erased::State(Arc::new(DynState::new(c.clone(), Arc::downgrade(core))))
                } else if let Some(c) = core.chan.downcast_ref::<Arc<SharedCell<Table<Bytes>>>>() {
                    Erased::State(Arc::new(TableBridge::<Table<Bytes>>::new(
                        c.clone(),
                        Arc::downgrade(core),
                    )))
                } else if let Some(c) = core.chan.downcast_ref::<Arc<EventChan<Bytes>>>() {
                    Erased::Event(Arc::new(DynEvent { chan: c.clone() }))
                } else {
                    let c = core.chan.downcast_ref::<Arc<Mailbox<Bytes, Bytes>>>()?;
                    Erased::Req(Arc::new(DynReq::new(c.clone(), Arc::downgrade(core))))
                }
            }
        };
        *core.erased.lock() = Some(Arc::new(e.clone()));
        Some(e)
    }

    /// Slot by name for a foreign driver. Native-typed slots expose their `Erased` bridge;
    /// unknown/foreign kinds are created as raw-bytes slots (callable from native too).
    pub fn dyn_slot(
        &self,
        kind: &str,
        shape: &str,
        key: &[u8],
        owner: ScopeId,
        vis: Visibility,
        table: bool,
    ) -> Result<Arc<SlotCore>, String> {
        self.dyn_slot_ext(kind, shape, key, owner, vis, table, false)
            .map(|(c, _)| c)
    }

    /// Atomic get-or-create variant of [`System::dyn_slot`] that initializes `SlotCore.placeholder`
    /// under `self.slots.lock()` before insertion and returns `(core, created)` so concurrent
    /// importers and exporters cannot race on placeholder state.
    #[allow(clippy::too_many_arguments)]
    pub fn dyn_slot_ext(
        &self,
        kind: &str,
        shape: &str,
        key: &[u8],
        owner: ScopeId,
        vis: Visibility,
        table: bool,
        placeholder: bool,
    ) -> Result<(Arc<SlotCore>, bool), String> {
        self.dyn_slot_ns(kind, &[], shape, key, owner, vis, table, placeholder)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn dyn_slot_ns(
        &self,
        kind: &str,
        ns: &[u8],
        shape: &str,
        key: &[u8],
        owner: ScopeId,
        vis: Visibility,
        table: bool,
        placeholder: bool,
    ) -> Result<(Arc<SlotCore>, bool), String> {
        self.dyn_slot_ns_fp(kind, ns, shape, key, 0, owner, vis, table, placeholder)
    }

    /// Shape-fingerprint-enforced variant of [`Self::dyn_slot_ns`].
    #[allow(clippy::too_many_arguments)]
    pub fn dyn_slot_ns_fp(
        &self,
        kind: &str,
        ns: &[u8],
        shape: &str,
        key: &[u8],
        shape_fp: u64,
        owner: ScopeId,
        vis: Visibility,
        table: bool,
        placeholder: bool,
    ) -> Result<(Arc<SlotCore>, bool), String> {
        let sh = shape_tag(shape)?;
        let effective_ns = if vis == Visibility::Private && ns.first() != Some(&PRIVATE_SLOT_NS_TAG) {
            if let Some(mid) = self.scope_module(owner) {
                private_module_ns(mid)
            } else {
                private_scope_ns(owner)
            }
        } else {
            ns.to_vec()
        };
        if vis == Visibility::Exported {
            self.check_kind_shape_fp(kind, &effective_ns, shape_fp)?;
        }
        let existing = {
            let slots = self.slots.lock();
            slots
                .get(&(Arc::<str>::from(kind), effective_ns.clone(), key.to_vec()))
                .map(|c| {
                    if !placeholder {
                        c.transient.store(false, Ordering::Release);
                    }
                    c.clone()
                })
        };
        if let Some(c) = existing {
            if c.shape != sh {
                return Err(format!("{kind} is a {} slot, not {shape}", c.shape));
            }
            if let Err((existing, incoming)) = c.check_or_set_shape_fp(shape_fp) {
                return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
            }
            if vis == Visibility::Exported
                && let Some(fam) = self.lookup_family_scoped(kind, &effective_ns)
            {
                let _ = fam.check_or_set_shape_fp(shape_fp);
            }
            if !placeholder {
                self.served_through_bytes(&c)?;
            }
            return Ok((c, false));
        }
        let rt = self.rt.clone();
        let mvcc = self.mvcc.clone();
        let share = self.staged_tell_sender_share_pct();
        let total_share = self.staged_tell_total_share_pct();
        let l = self.ledger.clone();
        let (core, created) = self.get_or_create_ns(
            kind,
            effective_ns,
            sh,
            key.to_vec(),
            shape_fp,
            Arc::new(key.to_vec()),
            owner,
            vis,
            placeholder,
            false,
            move |id, fam, kb, tk| -> Box<dyn Any + Send + Sync> {
                match sh {
                    "state" if table => {
                        let cell = Arc::new(SharedCell::<Table<Bytes>>::new(rt, id));
                        cell.set_on_commit(Self::make_state_commit_hook(fam, kb, tk));
                        Box::new(cell)
                    }
                    "state" => {
                        let cell = Arc::new(ByteSnapCell::new(rt, id));
                        cell.set_mvcc(mvcc);
                        cell.set_on_commit(Self::make_state_commit_hook(fam, kb, tk));
                        Box::new(cell)
                    }
                    "event" => Box::new(EventChan::<Bytes>::new()),
                    _ => {
                        let mb = Mailbox::<Bytes, Bytes>::bounded(
                            funga_stroma_wire::Queue::DEFAULT,
                            Overload::TellSender,
                            l,
                        );
                        mb.set_reserve_share_pct(share);
                        mb.set_reserve_total_share_pct(total_share);
                        Box::new(mb)
                    }
                }
            },
            |c| {
                if let Some(mb) = c.chan.downcast_ref::<Arc<Mailbox<Bytes, Bytes>>>() {
                    self.attach_request(c, mb);
                }
            },
        );
        if !created && core.shape != sh {
            return Err(format!("{kind} is a {} slot, not {shape}", core.shape));
        }
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(shape_fp) {
            return Err(Self::format_shape_fp_mismatch(kind, existing, incoming));
        }
        if let Some(mb) = core.chan.downcast_ref::<Arc<Mailbox<Bytes, Bytes>>>() {
            self.attach_request(&core, mb);
        }
        if let Some(ch) = core.chan.downcast_ref::<Arc<EventChan<Bytes>>>() {
            core.call_stats.attach_event(ch);
        }
        if !placeholder {
            self.served_through_bytes(&core)?;
        }
        Ok((core, created))
    }

    /// Whoever serves a slot without its type (a module) cannot say what it takes: the usual limits hold, also if an import of
    /// that slot came first and assumed others.
    fn served_through_bytes(&self, core: &SlotCore) -> Result<(), String> {
        match core.mail() {
            Some(mail) if core.placeholder.load(Ordering::Acquire) => {
                mail.declare(funga_stroma_wire::Queue::DEFAULT, true, self.rt.now())
            }
            _ => Ok(()),
        }
    }

    /// A slot that stands for one which somebody named but may not reach: it is `Gone`, holds nothing, and no name, family or
    /// scope knows of it, so that asking for it leaves no trace of the kind, the key or the shape.
    pub fn inert_slot(&self, kind: &str, ns: &[u8], shape: &str, key: &[u8]) -> Result<Arc<SlotCore>, String> {
        let shape = shape_tag(shape)?;
        let id = self.next_id();
        let chan: Box<dyn Any + Send + Sync> = match shape {
            "state" => Box::new(Arc::new(ByteSnapCell::new(self.rt.clone(), id))),
            "event" => Box::new(EventChan::<Bytes>::new()),
            _ => Box::new(Mailbox::<Bytes, Bytes>::new(
                1,
                Overload::TellSender,
                self.ledger.clone(),
            )),
        };
        let core = Arc::new(SlotCore {
            id,
            kind: kind.into(),
            family_ns: ns.to_vec(),
            key: key.to_vec(),
            shape,
            shape_fp: AtomicU64::new(0),
            typed_key: Arc::new(key.to_vec()),
            sys: Arc::downgrade(&self.0),
            status: crate::slot::StatusCell::new(Status::Empty),
            status_notify: Notify::new(),
            transitions: Mutex::new(vec![Status::Empty]),
            owner: Mutex::new(0),
            module: Mutex::new(None),
            visibility: Mutex::new(Visibility::Exported),
            chan,
            erased: Mutex::new(None),
            producer: Mutex::new(None),
            account: Mutex::new(None),
            created_at: self.rt.now(),
            placeholder: std::sync::atomic::AtomicBool::new(true),
            transient: std::sync::atomic::AtomicBool::new(false),
            family_managed: std::sync::atomic::AtomicBool::new(false),
            noop_publishes: AtomicU64::new(0),
            decode_failures: AtomicU64::new(0),
            call_stats: Default::default(),
            fail_waiting: Mutex::new(None),
            mail: std::sync::OnceLock::new(),
        });
        core.set_status(Status::Gone("not permitted".into()));
        Ok(core)
    }

    /// The same for a family: empty, and known to nobody.
    pub fn inert_family(&self, kind: &str, ns: &[u8]) -> Arc<FamilyIdx> {
        FamilyIdx::new(self.next_id(), kind.into(), ns.to_vec())
    }

    /// Who owns what is exported under `kind` now: modules by their number, `None` for the program itself. Empty if nothing is
    /// there but places that wait for an owner.
    pub fn owners_of_kind(&self, kind: &str) -> HashSet<Option<u32>> {
        let fams: Vec<Arc<FamilyIdx>> = self
            .families
            .lock()
            .iter()
            .filter(|((k, ns), _)| k.as_ref() == kind && ns.first() != Some(&PRIVATE_SLOT_NS_TAG))
            .map(|(_, f)| f.clone())
            .collect();
        let mut out = HashSet::new();
        for fam in fams {
            let owner = *fam.owner_scope.lock();
            if let Some(scope) = owner {
                out.insert(self.scope_module(scope));
                continue;
            }
            for core in fam.keys.lock().values() {
                if !core.is_gone() && !core.placeholder.load(Ordering::SeqCst) {
                    out.insert(core.module());
                }
            }
        }
        out
    }

    // Actors
    /// Create and register an actor under `scope` atomically under `scopes.lock()`.
    /// If `scope` is missing, `stopping`, or `stopped`, inserts nothing into `self.scopes` or
    /// `self.actors` and returns a pre-stopped/pre-done `ActorRec` (`own_scope = 0`) so no
    /// concurrent teardown can leak an orphan actor or scope.
    pub fn new_actor(&self, name: &str, scope: ScopeId) -> Arc<ActorRec> {
        let id = self.next_id();
        let mut sc = self.scopes.lock();
        let Some(parent_rec) = sc.get(&scope) else {
            let rec = Arc::new(ActorRec {
                id,
                name: name.into(),
                scope,
                own_scope: 0,
                stop: Flag::new(),
                done: Flag::new(),
                health: ActorHealth::default(),
                produces: Mutex::new(vec![]),
                produces_families: Mutex::new(vec![]),
                module: None,
                module_name: None,
                running: false.into(),
                ending: Mutex::new(Some(ActorEnding::Stopped("owner scope stopped".into()))),
                on_stop: Mutex::new(None),
            });
            rec.stop.set();
            rec.done.set();
            return rec;
        };
        if parent_rec.stopping || parent_rec.stopped {
            let module = parent_rec.module;
            let module_name = parent_rec.module_name.clone();
            let rec = Arc::new(ActorRec {
                id,
                name: name.into(),
                scope,
                own_scope: 0,
                stop: Flag::new(),
                done: Flag::new(),
                health: ActorHealth::default(),
                produces: Mutex::new(vec![]),
                produces_families: Mutex::new(vec![]),
                module,
                module_name,
                running: false.into(),
                ending: Mutex::new(Some(ActorEnding::Stopped("owner scope stopping".into()))),
                on_stop: Mutex::new(None),
            });
            rec.stop.set();
            rec.done.set();
            return rec;
        }
        let module = parent_rec.module;
        let module_name = parent_rec.module_name.clone();
        let restarted_in_place = parent_rec.restarted_in_place;
        let own_scope = self.next_id();
        sc.insert(
            own_scope,
            ScopeRec {
                id: own_scope,
                name: format!("{name}#children"),
                parent: Some(scope),
                children: HashSet::new(),
                actors: HashSet::new(),
                slots: HashMap::new(),
                owned_families: HashSet::new(),
                held_families: HashSet::new(),
                module,
                module_name: module_name.clone(),
                restarted_in_place,
                failures: EventChan::new(),
                stopping: false,
                published: Published::None,
                stopped: false,
                failed_reason: None,
            },
        );
        if let Some(s) = sc.get_mut(&scope) {
            s.children.insert(own_scope);
            s.actors.insert(id);
        }
        let rec = Arc::new(ActorRec {
            id,
            name: name.into(),
            scope,
            own_scope,
            stop: Flag::new(),
            done: Flag::new(),
            health: ActorHealth::default(),
            produces: Mutex::new(vec![]),
            produces_families: Mutex::new(vec![]),
            module,
            module_name,
            running: false.into(),
            ending: Mutex::new(None),
            on_stop: Mutex::new(None),
        });
        self.actors.lock().insert(id, rec.clone());
        rec
    }
    pub fn actor_rec(&self, id: ActorId) -> Option<Arc<ActorRec>> {
        self.actors.lock().get(&id).cloned()
    }

    /// Called by a runner when an actor ends for good.
    pub fn actor_finished(&self, rec: &ActorRec, failed: Option<String>) {
        match &failed {
            Some(r) => rec.set_ending(ActorEnding::Crashed(r.clone())),
            None => rec.set_ending(ActorEnding::Stopped("stopped".into())),
        }
        for s in rec.produces.lock().iter() {
            s.set_status(match &failed {
                Some(r) => Status::Failed(r.clone()),
                None => Status::Stopped,
            });
            // A request to something that will never answer ends when the target fails.
            if let Some(r) = &failed {
                let fw = s.fail_waiting.lock().clone();
                if let Some(f) = fw {
                    f(CallError::Failed(format!("server gave up: {r}")), false);
                }
            }
            self.release(s, rec.id);
        }
        for fam in rec.produces_families.lock().iter() {
            self.release_family_writer(fam, rec.id);
        }
        if let Some(reason) = failed
            && let Some(ch) = self.failures_of(rec.scope)
        {
            ch.chan.emit(
                ChildFailed {
                    actor: rec.id,
                    name: rec.name.clone(),
                    reason,
                },
                None,
            );
        }
        rec.done.set();
    }

    /// Reclaim a finished actor's registry records and empty child scope.
    pub fn reclaim_actor(&self, rec: &ActorRec) {
        self.actors.lock().remove(&rec.id);
        self.decls.lock().remove(&rec.id);
        {
            let mut sc = self.scopes.lock();
            if let Some(parent) = sc.get_mut(&rec.scope) {
                parent.actors.remove(&rec.id);
                parent.children.remove(&rec.own_scope);
            }
        }
        self.remove_scope(rec.own_scope);
    }

    pub fn live_actor_count(&self) -> usize {
        self.actors.lock().len()
    }
    pub fn live_scope_count(&self) -> usize {
        self.scopes.lock().len()
    }

    /// Stop a scope: mark its entire subtree `stopping` atomically first so no concurrent child
    /// scopes/actors/slots can attach, stop explicit child scopes, stop actor `own_scope` children
    /// and actors (bounded wait), perform a final sweep of each actor's `own_scope` after `done`,
    /// then remove/stop slots and reclaim actor records.
    pub fn stop_scope(
        &self,
        scope: ScopeId,
        remove_exported: bool,
        reason: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StopReport> + Send + 'static>> {
        let sys = self.clone();
        let reason = reason.to_string();
        Box::pin(async move {
            let mut rep = StopReport::default();
            // Atomically seal `scope` and all existing descendant scopes against any new child
            // scope, actor, or slot registrations before tearing down any child.
            sys.mark_scope_stopping(scope);
            let (children, actors): (Vec<ScopeId>, Vec<ActorId>) = {
                let sc = sys.scopes.lock();
                match sc.get(&scope) {
                    Some(r) => (in_order(&r.children), in_order(&r.actors)),
                    None => return rep,
                }
            };
            let recs: Vec<_> = actors.iter().filter_map(|a| sys.actor_rec(*a)).collect();
            let own_scopes: HashSet<ScopeId> = recs.iter().map(|r| r.own_scope).collect();
            // Stop explicit child scopes (e.g. `s.mount`) first; keep each actor's `own_scope`
            // intact until after its owning actor has observed `stop` and reached `done`.
            for c in children {
                if own_scopes.contains(&c) {
                    continue;
                }
                let r = sys.stop_scope(c, true, &reason).await;
                rep.merge(r);
                sys.remove_scope(c);
            }
            for r in &recs {
                // Stop any existing children inside `r.own_scope` first (children before parent),
                // keeping `r.own_scope` registered until `r.done` is set.
                let empty = sys
                    .scopes
                    .lock()
                    .get(&r.own_scope)
                    .map(|s| s.children.is_empty() && s.actors.is_empty() && s.slots.is_empty())
                    .unwrap_or(true);
                if !empty {
                    let r2 = sys.stop_scope(r.own_scope, true, &reason).await;
                    rep.merge(r2);
                }
                for s in r.produces.lock().iter() {
                    if !s.is_gone() {
                        s.set_status(Status::Stopping);
                    }
                }
                r.stop.set();
                if let Some(hook) = r.on_stop.lock().take() {
                    hook();
                }
            }
            let deadline = sys.rt.now().add(sys.stop_timeout);
            for r in &recs {
                loop {
                    if r.done.is_set() {
                        rep.stopped += 1;
                        break;
                    }
                    if !r.running.load(Ordering::Relaxed) && sys.rt.now() >= deadline {
                        rep.timed_out.push(r.name.clone());
                        break;
                    }
                    if sys.rt.now() >= deadline {
                        rep.timed_out.push(r.name.clone());
                        break;
                    }
                    let w = r.done.wait();
                    let s = sys.rt.sleep(std::time::Duration::from_millis(5));
                    let _ = crate::seam::Select2 { a: w, b: s }.await;
                }
            }
            // Final sweep of each stopped actor's `own_scope` now that the actor has finished and
            // can no longer mount children, then remove `own_scope`.
            for r in &recs {
                let empty = sys
                    .scopes
                    .lock()
                    .get(&r.own_scope)
                    .map(|s| s.children.is_empty() && s.actors.is_empty() && s.slots.is_empty())
                    .unwrap_or(true);
                if !empty {
                    let r2 = sys.stop_scope(r.own_scope, true, &reason).await;
                    rep.merge(r2);
                }
                sys.remove_scope(r.own_scope);
            }
            // Defensive sweep of any leftover child scopes under `scope`
            let leftover_children: Vec<ScopeId> = sys
                .scopes
                .lock()
                .get(&scope)
                .map(|r| in_order(&r.children))
                .unwrap_or_default();
            for c in leftover_children {
                let r = sys.stop_scope(c, true, &reason).await;
                rep.merge(r);
                sys.remove_scope(c);
            }
            // Take the slot map out first: removal is then O(1) per slot, not a scan of the scope.
            let slots: BTreeMap<u64, Arc<SlotCore>> = {
                let mut sc = sys.scopes.lock();
                match sc.get_mut(&scope) {
                    Some(s) => {
                        s.stopped = true;
                        std::mem::take(&mut s.slots).into_iter().collect()
                    }
                    None => BTreeMap::new(),
                }
            };
            sys.cancel_scope_named_timers(scope);
            let mut kept = HashMap::new();
            for (id, s) in slots {
                if s.visibility() == Visibility::Private || remove_exported {
                    sys.remove_slot(&s, &reason);
                    rep.slots_removed += 1;
                } else {
                    s.set_status(Status::Stopped);
                    kept.insert(id, s);
                }
            }
            if let Some(r) = sys.scopes.lock().get_mut(&scope) {
                r.slots = kept;
            }
            {
                let mut sc = sys.scopes.lock();
                if let Some(r) = sc.get_mut(&scope) {
                    r.actors.clear();
                    r.stopped = true;
                    r.children.clear();
                }
                for a in &actors {
                    sys.actors.lock().remove(a);
                    sys.decls.lock().remove(a);
                }
            }
            rep
        })
    }

    pub fn remove_scope(&self, scope: ScopeId) {
        let purged_mod = if self.has_gated_scopes.load(Ordering::Relaxed) {
            let mut gs = self.gated_scopes.lock();
            let removed = gs.remove(&scope);
            removed.filter(|m| !gs.values().any(|other| other == m))
        } else {
            None
        };
        if let Some(mod_name) = purged_mod
            && let Some(hook) = self.perm_hook()
        {
            hook.on_module_unloaded(&mod_name);
        }
        let (owned_fams, held_fams) = {
            let mut sc = self.scopes.lock();
            if let Some(r) = sc.remove(&scope) {
                if let Some(p) = r.parent.and_then(|p| sc.get_mut(&p)) {
                    p.children.remove(&scope);
                }
                (r.owned_families, r.held_families)
            } else {
                (HashSet::new(), HashSet::new())
            }
        };
        self.leave_families(scope, owned_fams, held_fams);
        self.module_lifecycle_notify.notify();
    }

    /// Remove all slots belonging to `scope` except those whose `SlotCore::id` is in `keep_slot_ids`.
    /// Used on failed module first-start cleanup so any private slots, family item slots, or
    /// granted placeholders created during a failed `stroma_init` leave no residual slots.
    pub fn remove_scope_slots_except(&self, scope: ScopeId, keep_slot_ids: &HashSet<u64>, reason: &str) -> usize {
        let to_remove: Vec<Arc<SlotCore>> = {
            let mut sc = self.scopes.lock();
            match sc.get_mut(&scope) {
                Some(r) => {
                    let mut rem = Vec::new();
                    r.slots.retain(|id, s| {
                        if keep_slot_ids.contains(id) {
                            true
                        } else {
                            rem.push(s.clone());
                            false
                        }
                    });
                    rem
                }
                None => Vec::new(),
            }
        };
        let count = to_remove.len();
        for s in to_remove {
            self.remove_slot(&s, reason);
        }
        count
    }

    fn leave_families(&self, scope: ScopeId, owned: HashSet<FamilyId>, held: HashSet<FamilyId>) {
        let known = |ids: HashSet<FamilyId>| -> Vec<Arc<FamilyIdx>> {
            let by_id = self.families_by_id.lock();
            let ids = in_order(&ids).into_iter();
            ids.filter_map(|id| by_id.get(&id).cloned()).collect()
        };
        for fam in known(owned) {
            self.prune_owned_family(&fam, scope);
        }
        for fam in known(held) {
            self.release_family(&fam, scope);
        }
    }

    /// Release the families `scope` holds and prune any empty managed families claimed by it,
    /// without deleting `scope` itself (used on failed module first-start cleanup).
    pub fn prune_scope_owned_families(&self, scope: ScopeId) {
        let (owned, held) = match self.scopes.lock().get_mut(&scope) {
            Some(r) => (
                std::mem::take(&mut r.owned_families),
                std::mem::take(&mut r.held_families),
            ),
            None => Default::default(),
        };
        self.leave_families(scope, owned, held);
        self.module_lifecycle_notify.notify();
    }

    /// Synchronously cancel actors, release producer claims, remove all slots, and prune owned
    /// families across `scope` and its descendants.
    ///
    /// Called during failed synchronous plugin mount rollback so that even on single-threaded
    /// browser seams (where `stop_scope().await` runs on the next macrotask to reap actor tasks),
    /// no partially created slot or producer claim survives past the `Err(SetupError)` return.
    pub fn release_scope_resources_sync(&self, scope: ScopeId, reason: &str) {
        self.mark_scope_stopping(scope);
        let mut order = Vec::new();
        let mut stack = vec![scope];
        {
            let sc = self.scopes.lock();
            while let Some(cur) = stack.pop() {
                order.push(cur);
                if let Some(r) = sc.get(&cur) {
                    for &ch in &r.children {
                        stack.push(ch);
                    }
                }
            }
        }
        for sc_id in order.into_iter().rev() {
            if self.has_gated_scopes.load(Ordering::Relaxed) {
                let failed_mod = {
                    let mut gs = self.gated_scopes.lock();
                    let removed = gs.remove(&sc_id);
                    removed.filter(|m| !gs.values().any(|other| other == m))
                };
                if let Some(mod_name) = failed_mod
                    && let Some(hook) = self.perm_hook()
                {
                    hook.on_module_load_failed(&mod_name);
                }
            }
            let (actor_ids, slots) = {
                let mut sc = self.scopes.lock();
                match sc.get_mut(&sc_id) {
                    Some(r) => (
                        r.actors.iter().copied().collect::<Vec<ActorId>>(),
                        std::mem::take(&mut r.slots),
                    ),
                    None => (Vec::new(), HashMap::new()),
                }
            };
            let recs: Vec<Arc<ActorRec>> = {
                let a = self.actors.lock();
                actor_ids.iter().filter_map(|id| a.get(id).cloned()).collect()
            };
            for r in &recs {
                r.stop.set();
                let prods: Vec<Arc<SlotCore>> = r.produces.lock().clone();
                for p in &prods {
                    self.release(p, r.id);
                }
            }
            self.cancel_scope_named_timers(sc_id);
            for (_, s) in slots {
                self.remove_slot(&s, reason);
            }
            self.prune_scope_owned_families(sc_id);
        }
    }

    /// Synchronously stop and remove a scope and all its descendants without waiting for any
    /// worker turn (so the host can carry out module unload/kill directly).
    pub fn stop_scope_sync(&self, scope: ScopeId, remove_exported: bool, reason: &str) -> StopReport {
        let mut rep = StopReport::default();
        if scope == 0 {
            return rep;
        }
        self.mark_scope_stopping(scope);
        let mut order = Vec::new();
        let mut stack = vec![scope];
        {
            let sc = self.scopes.lock();
            while let Some(cur) = stack.pop() {
                order.push(cur);
                if let Some(r) = sc.get(&cur) {
                    for &ch in &r.children {
                        stack.push(ch);
                    }
                }
            }
        }
        for sc_id in order.into_iter().rev() {
            let (actor_ids, slots) = {
                let mut sc = self.scopes.lock();
                match sc.get_mut(&sc_id) {
                    Some(r) => {
                        r.stopped = true;
                        let aids: Vec<ActorId> = r.actors.drain().collect();
                        r.children.clear();
                        let sl = std::mem::take(&mut r.slots);
                        (aids, sl)
                    }
                    None => (Vec::new(), HashMap::new()),
                }
            };
            for aid in actor_ids {
                let rec = self.actors.lock().remove(&aid);
                self.decls.lock().remove(&aid);
                if let Some(r) = rec {
                    r.stop.set();
                    if let Some(hook) = r.on_stop.lock().take() {
                        hook();
                    }
                    let prods: Vec<Arc<SlotCore>> = r.produces.lock().clone();
                    for p in &prods {
                        self.release(p, r.id);
                    }
                    let fams: Vec<Arc<FamilyIdx>> = r.produces_families.lock().clone();
                    for f in &fams {
                        self.release_family_writer(f, r.id);
                    }
                    if !r.done.is_set() {
                        r.set_ending(ActorEnding::Stopped(reason.into()));
                        r.done.set();
                    }
                    rep.stopped += 1;
                }
            }
            self.cancel_scope_named_timers(sc_id);
            for (_, s) in slots {
                if s.visibility() == Visibility::Private || remove_exported {
                    self.remove_slot(&s, reason);
                    rep.slots_removed += 1;
                } else if !s.is_gone() {
                    s.set_status(Status::Stopped);
                }
            }
            self.remove_scope(sc_id);
        }
        rep
    }

    /// The runtime ends: every scope with its actors, slots and families. Nothing can be made any more, and whoever waits for
    /// an answer, or asks now, is told `Gone`.
    pub fn end(&self) {
        self.stop_scope_sync(self.root, true, "the runtime has ended");
    }

    /// Failed-start rollback variant of [`Self::release_scope_resources_sync`]:
    /// - Any pre-existing placeholder slot listed in `adopted_placeholders` is returned to
    ///   `self.root` with `Status::Failed(reason)` (retaining no published value because the init
    ///   `WriteTxn` was discarded) so existing importers immediately observe `Failed(reason)`
    ///   while subsequent healthy plugins can still adopt and recover it.
    /// - Any newly created slot owned by the failing scope is removed from `slots`/`slots_by_id`
    ///   (leaving 0 leaked slots) with `Status::Failed(reason)` recorded in `failed_reasons`.
    pub fn release_scope_resources_failed(&self, scope: ScopeId, reason: &str, adopted_placeholders: &HashSet<SlotId>) {
        self.mark_scope_stopping(scope);
        let mut order = Vec::new();
        let mut stack = vec![scope];
        {
            let sc = self.scopes.lock();
            while let Some(cur) = stack.pop() {
                order.push(cur);
                if let Some(r) = sc.get(&cur) {
                    for &ch in &r.children {
                        stack.push(ch);
                    }
                }
            }
        }
        for sc_id in order.into_iter().rev() {
            if self.has_gated_scopes.load(Ordering::Relaxed) {
                let failed_mod = {
                    let mut gs = self.gated_scopes.lock();
                    let removed = gs.remove(&sc_id);
                    removed.filter(|m| !gs.values().any(|other| other == m))
                };
                if let Some(mod_name) = failed_mod
                    && let Some(hook) = self.perm_hook()
                {
                    hook.on_module_load_failed(&mod_name);
                }
            }
            let (actor_ids, slots) = {
                let mut sc = self.scopes.lock();
                match sc.get_mut(&sc_id) {
                    Some(r) => (
                        r.actors.iter().copied().collect::<Vec<ActorId>>(),
                        std::mem::take(&mut r.slots),
                    ),
                    None => (Vec::new(), HashMap::new()),
                }
            };
            let recs: Vec<Arc<ActorRec>> = {
                let a = self.actors.lock();
                actor_ids.iter().filter_map(|id| a.get(id).cloned()).collect()
            };
            for r in &recs {
                r.stop.set();
                let prods: Vec<Arc<SlotCore>> = r.produces.lock().clone();
                for p in &prods {
                    self.release(p, r.id);
                }
            }
            self.cancel_scope_named_timers(sc_id);
            for (sid, s) in slots {
                if adopted_placeholders.contains(&sid) {
                    // Return pre-existing placeholder to root with `Status::Failed(reason)` and
                    // fail any queued requests immediately with `CallError::Failed(reason)`.
                    *s.owner.lock() = self.root;
                    *s.module.lock() = None;
                    if let Some(mail) = s.mail() {
                        mail.receiver_left();
                    }
                    s.placeholder.store(true, Ordering::Release);
                    s.set_status(Status::Failed(reason.into()));
                    if let Some(sc_root) = self.scopes.lock().get_mut(&self.root) {
                        sc_root.slots.insert(s.id, s.clone());
                    }
                    let fw = s.fail_waiting.lock().clone();
                    if let Some(f) = fw {
                        f(CallError::Failed(reason.into()), false);
                    }
                    if let Some(Erased::Req(r)) = self.erased(&s) {
                        r.drain_fail(CallError::Failed(reason.into()), self.rt.now());
                        r.notifier().notify();
                    } else if let Some(Erased::State(st)) = self.erased(&s) {
                        st.notifier().notify();
                    }
                } else {
                    self.remove_slot_failed(&s, reason);
                }
            }
            self.prune_scope_owned_families(sc_id);
        }
    }

    fn remove_slot_failed(&self, core: &Arc<SlotCore>, reason: &str) {
        {
            let mut slots = self.slots.lock();
            if let Some(s) = slots.get(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()))
                && Arc::ptr_eq(s, core)
            {
                slots.remove(&(core.kind.clone(), core.family_ns.clone(), core.key.clone()));
            }
        }
        if core.visibility() == Visibility::Exported
            && let Some(fam) = self.lookup_family_scoped(&core.kind, &core.family_ns)
        {
            let ch_notify = {
                let _w = self.mvcc.write_guard();
                fam.remove_slot_entry(core);
                fam.record_change_committed(
                    FamilyChangeKind::Removed,
                    Bytes::from_slice(&core.key),
                    core.typed_key.clone(),
                )
            };
            fam.notify.notify();
            ch_notify.notify();
            self.try_prune_empty_family(&fam);
        }
        // Mark the slot and its mailbox failed before removing from `slots_by_id`, and record the
        // failed reason before removal so `slot_by_id` reports `Failed` rather than `Gone`.
        core.set_status(Status::Failed(reason.into()));
        {
            let mut fr = self.failed_reasons.lock();
            if fr.0.len() >= GONE_REASON_CAP
                && let Some(old_id) = fr.0.pop_front()
            {
                fr.1.remove(&old_id);
            }
            fr.0.push_back(core.id);
            fr.1.insert(core.id, reason.into());
        }
        self.slots_by_id.lock().remove(&core.id);
        let fw = core.fail_waiting.lock().clone();
        if let Some(f) = fw {
            f(CallError::Failed(reason.into()), true);
        }
        let ex = core
            .erased
            .lock()
            .as_ref()
            .and_then(|e| e.downcast_ref::<Erased>().cloned());
        if let Some(c) = ex {
            match c {
                Erased::State(s) => s.notifier().notify(),
                Erased::Event(_) => {}
                Erased::Req(r) => {
                    if fw_none(&core.fail_waiting) {
                        r.drain_fail(CallError::Failed(reason.into()), self.rt.now());
                    }
                    r.notifier().notify()
                }
            }
        }
        self.forget_slot(core);
        self.module_lifecycle_notify.notify();
    }

    // Invariants
    pub fn check_invariants(&self) -> Vec<String> {
        let mut v = vec![];
        let sc = self.scopes.lock();
        let actors = self.actors.lock();
        for a in actors.values() {
            if let Some(s) = sc.get(&a.scope) {
                if s.stopped && !a.done.is_set() {
                    v.push(format!("actor {} still running after its owner stopped", a.name));
                }
            } else if !a.done.is_set() {
                v.push(format!("actor {} has no owner scope", a.name));
            }
        }
        let out = self.ledger.outstanding();
        if out != 0 {
            v.push(format!("{out} requests neither answered nor reported"));
        }
        let silent = self.ledger.silent.load(Ordering::Relaxed);
        if silent != 0 {
            v.push(format!("{silent} messages lost silently"));
        }
        v.extend(self.state_faults());
        v
    }
    /// Slots still registered for a module (after unload this must be empty).
    pub fn slots_of_module(&self, m: u32) -> Vec<String> {
        self.slots
            .lock()
            .values()
            .filter(|s| s.module() == Some(m))
            .map(|s| s.label())
            .collect()
    }

    /// Live `SlotCore` records currently owned by module `m` (used to seed persistent state across
    /// in-place restart, swap, or reclaim).
    pub fn slots_owned_by_module(&self, m: u32) -> Vec<Arc<SlotCore>> {
        self.slots
            .lock()
            .values()
            .filter(|s| s.module() == Some(m) && !s.is_gone())
            .cloned()
            .collect()
    }

    /// Return `(kind, ns, max_seq)` for each managed family owned by `scope` whose keys are 8-byte
    /// `SortEncode` `u64` log keys (`LogSlot`), so restarted WASM instances continue appending
    /// monotonically past existing entries.
    pub fn seeded_log_max_seqs_for_scope(&self, scope: ScopeId) -> Vec<(String, Vec<u8>, u64)> {
        let fams: Vec<Arc<FamilyIdx>> = self.families.lock().values().cloned().collect();
        let mut out = Vec::new();
        for fam in fams {
            if *fam.owner_scope.lock() != Some(scope) {
                continue;
            }
            let atomic_max = fam.next_log_key.load(Ordering::Acquire);
            let key_max = {
                let idx = fam.keys.lock();
                match idx.last_key_value() {
                    Some((kb, _)) if kb.len() == 8 => <u64 as crate::kind::Key>::decode_key(kb).ok(),
                    _ => None,
                }
            };
            let max_seq = atomic_max.max(key_max.unwrap_or(0));
            if max_seq > 0 {
                out.push((fam.kind.to_string(), fam.ns.clone(), max_seq));
            }
        }
        out
    }

    pub fn live_slot_count(&self) -> usize {
        self.slots.lock().len()
    }
    pub fn live_family_count(&self) -> usize {
        self.families.lock().len()
    }

    pub fn live_window_range_sub_count(&self) -> usize {
        self.families.lock().values().map(|f| f.range_sub_count()).sum()
    }
    pub fn all_slot_labels(&self) -> Vec<(String, String)> {
        let mut v: Vec<_> = self
            .slots
            .lock()
            .values()
            .map(|s| (s.label(), s.status().name().to_string()))
            .collect();
        v.sort();
        v
    }
}

fn fw_none(m: &Mutex<Option<crate::slot::FailWaitingFn>>) -> bool {
    m.lock().is_none()
}

fn shape_tag(s: &str) -> Result<&'static str, String> {
    match s {
        "state" => Ok("state"),
        "event" => Ok("event"),
        "request" => Ok("request"),
        o => Err(format!("unknown shape {o}")),
    }
}

#[derive(Default, Debug, Clone)]
pub struct StopReport {
    pub stopped: usize,
    pub timed_out: Vec<String>,
    pub slots_removed: usize,
}
impl StopReport {
    fn merge(&mut self, o: StopReport) {
        self.stopped += o.stopped;
        self.timed_out.extend(o.timed_out);
        self.slots_removed += o.slots_removed;
    }
}

// Keyed family and range watch

/// Every slot of one kind, with keys as they appear and go.
pub struct Family<T: Kind> {
    pub idx: Arc<FamilyIdx>,
    pub sys: System,
    _t: std::marker::PhantomData<T>,
}
impl<T: Kind> Clone for Family<T> {
    fn clone(&self) -> Self {
        Family {
            idx: self.idx.clone(),
            sys: self.sys.clone(),
            _t: std::marker::PhantomData,
        }
    }
}
impl<T: Kind> Family<T> {
    pub fn len(&self) -> usize {
        self.sys.family_len(&self.idx, None)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn get_core(&self, k: &T::Key) -> Option<Arc<SlotCore>> {
        let kb = k.encode_key();
        self.sys.family_lookup_core_at(&self.idx, &kb)
    }
    pub fn keys(&self) -> Vec<T::Key> {
        let _rg = self.sys.commit_read_guard();
        self.idx
            .keys
            .lock()
            .values()
            .filter_map(|c| {
                c.typed_key
                    .downcast_ref::<T::Key>()
                    .cloned()
                    .or_else(|| T::Key::decode_key(&c.key).ok())
            })
            .collect()
    }
    pub fn listener(&self) -> Listener {
        self.idx.notify.listener_from(0)
    }
    pub fn change_listener(&self) -> Listener {
        self.idx.change_notify.listener_from(0)
    }
    pub fn next_log_key(&self) -> u64 {
        self.idx.alloc_log_key()
    }
}

impl<T: Kind> Family<T>
where
    T::Key: Ord,
{
    fn encode_bound(b: Bound<&T::Key>) -> Bound<Vec<u8>> {
        match b {
            Bound::Included(k) => Bound::Included(k.encode_key()),
            Bound::Excluded(k) => Bound::Excluded(k.encode_key()),
            Bound::Unbounded => Bound::Unbounded,
        }
    }

    fn decode_entry((kb, core): (&Vec<u8>, &Arc<SlotCore>)) -> Option<(T::Key, Arc<SlotCore>)> {
        let k = extract_typed_or_decode_key::<T::Key>(&*core.typed_key, kb)?;
        Some((k, core.clone()))
    }

    /// Keys in exact `T::Key: Ord` order at a single atomic commit point.
    pub fn ordered_keys(&self) -> Vec<T::Key> {
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        guard
            .iter()
            .filter_map(|(kb, core)| extract_typed_or_decode_key::<T::Key>(&*core.typed_key, kb))
            .collect()
    }

    /// Cores whose keys fall inside `bounds`, returned in ascending `T::Key: Ord` order at a
    /// single atomic commit point.
    pub fn range_cores<R: RangeBounds<T::Key>>(&self, bounds: R) -> Vec<(T::Key, Arc<SlotCore>)> {
        let lo = Self::encode_bound(bounds.start_bound());
        let hi = Self::encode_bound(bounds.end_bound());
        if bounds_inverted(&lo, &hi) {
            return Vec::new();
        }
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        guard.range((lo, hi)).filter_map(Self::decode_entry).collect()
    }

    /// Up to `limit` cores inside `bounds`, in ascending `T::Key: Ord` order.
    pub fn range_limited_cores<R: RangeBounds<T::Key>>(&self, bounds: R, limit: usize) -> Vec<(T::Key, Arc<SlotCore>)> {
        if limit == 0 {
            return Vec::new();
        }
        let lo = Self::encode_bound(bounds.start_bound());
        let hi = Self::encode_bound(bounds.end_bound());
        if bounds_inverted(&lo, &hi) {
            return Vec::new();
        }
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        guard
            .range((lo, hi))
            .filter_map(Self::decode_entry)
            .take(limit)
            .collect()
    }

    /// Up to `limit` cores inside `bounds`, in descending `T::Key: Ord` order.
    pub fn range_rev_cores<R: RangeBounds<T::Key>>(&self, bounds: R, limit: usize) -> Vec<(T::Key, Arc<SlotCore>)> {
        if limit == 0 {
            return Vec::new();
        }
        let lo = Self::encode_bound(bounds.start_bound());
        let hi = Self::encode_bound(bounds.end_bound());
        if bounds_inverted(&lo, &hi) {
            return Vec::new();
        }
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        guard
            .range((lo, hi))
            .rev()
            .filter_map(Self::decode_entry)
            .take(limit)
            .collect()
    }

    /// Up to `limit` entries strictly after `after`, returned in ascending `T::Key: Ord` order.
    pub fn range_after_cores(&self, after: &T::Key, limit: usize) -> Vec<(T::Key, Arc<SlotCore>)> {
        if limit == 0 {
            return Vec::new();
        }
        let lo = Bound::Excluded(after.encode_key());
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        guard
            .range((lo, Bound::Unbounded))
            .filter_map(Self::decode_entry)
            .take(limit)
            .collect()
    }

    /// Up to `limit` entries strictly before `before`, returned in ascending `T::Key: Ord` order
    /// at a single atomic commit point.
    pub fn range_before_cores(&self, before: &T::Key, limit: usize) -> Vec<(T::Key, Arc<SlotCore>)> {
        if limit == 0 {
            return Vec::new();
        }
        let hi = Bound::Excluded(before.encode_key());
        let _rg = self.sys.commit_read_guard();
        let guard = self.idx.keys.lock();
        let mut items: Vec<(T::Key, Arc<SlotCore>)> = guard
            .range((Bound::Unbounded, hi))
            .rev()
            .filter_map(Self::decode_entry)
            .take(limit)
            .collect();
        items.reverse();
        items
    }

    /// Watch all insertions (including late mid-range inserts), updates, and removals inside `bounds`.
    pub fn watch_range<R: RangeBounds<T::Key>>(&self, bounds: R) -> FamilyRangeWatch<T> {
        let start = clone_bound(bounds.start_bound());
        let end = clone_bound(bounds.end_bound());
        let seen_seq = self.idx.current_change_seq();
        let listener = self.idx.change_notify.listener();
        let known_keys: BTreeMap<T::Key, SlotId> = self
            .range_cores((start.clone(), end.clone()))
            .into_iter()
            .map(|(k, c)| (k, c.id))
            .collect();
        FamilyRangeWatch {
            fam: self.clone(),
            start,
            end,
            seen_seq,
            listener,
            known_keys,
            _pin: self.sys.pin(&self.idx),
        }
    }
}

impl<T: StateKind> Family<T> {
    pub fn get(&self, k: &T::Key) -> Option<StateRef<T>> {
        let c = self.get_core(k)?;
        let cell = c.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
        Some(StateRef { core: c, cell })
    }
}

impl<T: StateKind> Family<T>
where
    T::Key: Ord,
{
    /// Read state handles for all slots within `bounds` in exact `T::Key: Ord` order.
    pub fn range<R: RangeBounds<T::Key>>(&self, bounds: R) -> Vec<(T::Key, StateRef<T>)> {
        self.range_cores(bounds)
            .into_iter()
            .filter_map(|(k, core)| {
                let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                Some((k, StateRef { core, cell }))
            })
            .collect()
    }

    /// Read up to `limit` state handles strictly before `before`, in ascending `T::Key: Ord` order.
    pub fn range_before(&self, before: &T::Key, limit: usize) -> Vec<(T::Key, StateRef<T>)> {
        self.range_before_cores(before, limit)
            .into_iter()
            .filter_map(|(k, core)| {
                let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                Some((k, StateRef { core, cell }))
            })
            .collect()
    }

    /// Read up to `limit` state handles strictly after `after`, in ascending `T::Key: Ord` order.
    pub fn range_after(&self, after: &T::Key, limit: usize) -> Vec<(T::Key, StateRef<T>)> {
        self.range_after_cores(after, limit)
            .into_iter()
            .filter_map(|(k, core)| {
                let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                Some((k, StateRef { core, cell }))
            })
            .collect()
    }

    /// Read up to `limit` state handles inside `bounds`, in ascending `T::Key: Ord` order.
    pub fn range_limited<R: RangeBounds<T::Key>>(&self, bounds: R, limit: usize) -> Vec<(T::Key, StateRef<T>)> {
        self.range_limited_cores(bounds, limit)
            .into_iter()
            .filter_map(|(k, core)| {
                let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                Some((k, StateRef { core, cell }))
            })
            .collect()
    }

    /// Read up to `limit` state handles inside `bounds`, in descending `T::Key: Ord` order.
    pub fn range_rev<R: RangeBounds<T::Key>>(&self, bounds: R, limit: usize) -> Vec<(T::Key, StateRef<T>)> {
        self.range_rev_cores(bounds, limit)
            .into_iter()
            .filter_map(|(k, core)| {
                let cell = core.chan.downcast_ref::<Arc<CellOf<T>>>()?.clone();
                Some((k, StateRef { core, cell }))
            })
            .collect()
    }
}

/// Live watcher over an ordered key range `[start, end]` in a [`Family`].
/// Delivers notifications for inserts (including out-of-order mid-range inserts), value updates,
/// and removals inside the range while filtering out keys outside the range.
pub struct FamilyRangeWatch<T: Kind>
where
    T::Key: Ord,
{
    fam: Family<T>,
    start: Bound<T::Key>,
    end: Bound<T::Key>,
    seen_seq: u64,
    listener: Listener,
    known_keys: BTreeMap<T::Key, SlotId>,
    /// A watch may be taken outside any scope, and wait for members that are yet to come.
    _pin: FamilyPin,
}

impl<T: Kind> FamilyRangeWatch<T>
where
    T::Key: Ord,
{
    fn in_range(&self, k: &T::Key) -> bool {
        let lo = match &self.start {
            Bound::Included(s) => k >= s,
            Bound::Excluded(s) => k > s,
            Bound::Unbounded => true,
        };
        let hi = match &self.end {
            Bound::Included(e) => k <= e,
            Bound::Excluded(e) => k < e,
            Bound::Unbounded => true,
        };
        lo && hi
    }

    /// Non-blocking drain of all in-range changes since the previous poll.
    pub fn try_recv(&mut self) -> FamilyChanges<T::Key> {
        let mut out = Vec::new();
        let (overflowed, latest_seq) = {
            let ch = self.fam.idx.changes.lock();
            let latest = self.fam.idx.current_change_seq();
            let oldest = ch.front().map(|e| e.seq).unwrap_or(latest.saturating_add(1));
            if latest > self.seen_seq && oldest > self.seen_seq.saturating_add(1) {
                (true, latest)
            } else {
                for ev in ch.iter() {
                    if ev.seq <= self.seen_seq {
                        continue;
                    }
                    if let Some(k) = extract_typed_or_decode_key::<T::Key>(&*ev.typed_key, &ev.key_bytes)
                        && self.in_range(&k)
                    {
                        match ev.kind {
                            FamilyChangeKind::Removed => {
                                self.known_keys.remove(&k);
                            }
                            FamilyChangeKind::Inserted | FamilyChangeKind::Updated => {
                                self.known_keys.entry(k.clone()).or_insert(0);
                            }
                        }
                        out.push(FamilyChange {
                            seq: ev.seq,
                            key: k,
                            kind: ev.kind,
                        });
                    }
                }
                (false, latest)
            }
        };
        self.seen_seq = latest_seq;
        if overflowed {
            // Ring buffer wrapped: diff against current ordered range so nothing is silently lost.
            let current: BTreeMap<T::Key, SlotId> = self
                .fam
                .range_cores((self.start.clone(), self.end.clone()))
                .into_iter()
                .map(|(k, c)| (k, c.id))
                .collect();
            for k in self.known_keys.keys() {
                if !current.contains_key(k) {
                    out.push(FamilyChange {
                        seq: latest_seq,
                        key: k.clone(),
                        kind: FamilyChangeKind::Removed,
                    });
                }
            }
            for k in current.keys() {
                let kind = if self.known_keys.contains_key(k) {
                    FamilyChangeKind::Updated
                } else {
                    FamilyChangeKind::Inserted
                };
                out.push(FamilyChange {
                    seq: latest_seq,
                    key: k.clone(),
                    kind,
                });
            }
            self.known_keys = current;
        }
        FamilyChanges {
            changes: out,
            missed: overflowed,
        }
    }

    /// Wait asynchronously until one or more keys inside the watched range change, or some change was missed.
    /// Changes outside the range are filtered transparently without returning.
    pub async fn next(&mut self) -> FamilyChanges<T::Key> {
        loop {
            let batch = self.try_recv();
            if !batch.is_empty() {
                return batch;
            }
            self.listener.changed().await;
        }
    }

    pub fn bounds(&self) -> (Bound<T::Key>, Bound<T::Key>) {
        (self.start.clone(), self.end.clone())
    }
}

fn clone_bound<K: Clone>(b: Bound<&K>) -> Bound<K> {
    match b {
        Bound::Included(k) => Bound::Included(k.clone()),
        Bound::Excluded(k) => Bound::Excluded(k.clone()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

pub(crate) fn bounds_inverted<K: Ord>(lo: &Bound<K>, hi: &Bound<K>) -> bool {
    match (lo, hi) {
        (Bound::Included(s), Bound::Included(e)) => s > e,
        (Bound::Included(s), Bound::Excluded(e))
        | (Bound::Excluded(s), Bound::Included(e))
        | (Bound::Excluded(s), Bound::Excluded(e)) => s >= e,
        _ => false,
    }
}

/// Whose a task is, or something else of a plugin's that runs or is dropped where no actor of its own is
/// ([`System::spawn_owned`]).
#[derive(Clone)]
pub struct Owner {
    sys: System,
    scope: ScopeId,
    module: Option<Arc<str>>,
}

impl Owner {
    /// The module, if there is one by now (`bind_grants_module` may come after the actor in a plugin's `build`). Kept, since
    /// the scope may be gone when it is needed.
    fn look(&mut self) -> Option<Arc<str>> {
        if self.module.is_none() && ANY_GATED.load(Ordering::Acquire) {
            self.module = self.sys.scope_gated_module(self.scope).map(Arc::from);
        }
        self.module.clone()
    }

    /// While the guard lives, what is done on this thread is done for the module whose grants bind the plugin.
    pub fn enter(&mut self) -> impl Drop + '_ {
        struct Entered<'a> {
            _in: Option<(
                crate::seam::OwnerGuard,
                crate::seam::SysGuard,
                crate::seam::RtRefGuard<'a>,
            )>,
        }
        impl Drop for Entered<'_> {
            fn drop(&mut self) {}
        }
        let module = self.look();
        Entered {
            _in: module.map(|m| {
                let sys = &self.sys;
                (
                    crate::seam::enter_owner(Some(m)),
                    crate::seam::enter_sys(sys.sys_key()),
                    crate::seam::enter_rt_ref(&sys.rt),
                )
            }),
        }
    }
}

struct OwnedFuture<F> {
    owner: Owner,
    fut: Option<std::pin::Pin<Box<F>>>,
}

impl<F: std::future::Future<Output = ()>> std::future::Future for OwnedFuture<F> {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let _s = crate::seam::enter_sys(self.owner.sys.sys_key());
        let _o = self.owner.look().map(|m| crate::seam::enter_owner(Some(m)));
        self.fut
            .as_mut()
            .map_or(std::task::Poll::Ready(()), |f| f.as_mut().poll(cx))
    }
}

impl<F> Drop for OwnedFuture<F> {
    fn drop(&mut self) {
        let Self { owner, fut } = self;
        let _o = owner.enter();
        drop(fut.take());
    }
}

struct BoundSysFuture<F> {
    sys_key: u64,
    fut: std::pin::Pin<Box<F>>,
}

impl<F: std::future::Future> std::future::Future for BoundSysFuture<F> {
    type Output = F::Output;
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let _g = crate::seam::enter_sys(self.sys_key);
        self.fut.as_mut().poll(cx)
    }
}
