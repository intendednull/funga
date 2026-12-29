//! Engine-neutral `HostState` and `Guest` trait for this module interface, shared by native
//! Wasmtime (`wt.rs`) and `wasm32` browser engines (`custom-engine`).
//!
//! Host invariants enforced here:
//! 1. No host imports: all guest interaction goes through `Guest::enter` (`Entry` bytes in,
//!    `Outbox` slice out).
//! 2. Clock omission: modules without an active `core/Now@1` grant receive `clock: None` (no
//!    clock bytes written, never a zero timestamp).
//! 3. Active-turn send-place reservation: reserves places on declared `To<M>` targets only during
//!    the active entry under the `25%`/`50%` sender-share limits with adaptive window `q >= 4`,
//!    releasing unused places on return or `.await`.
//! 4. Two-phase atomic `Outbox` apply: validates every buffered write op before mutating state,
//!    families, events, mailboxes, or timers; any refusal discards the turn with no partial writes,
//!    settles the caller with `Err`, logs, and updates counters.
//! 5. Zero-copy outbox parsing: reads `&[u8]` directly from WASM linear memory without
//!    intermediate `Vec<u8>` copies (`<= 1` host allocation per retained write).
//! 6. Family reads with staged overlay: answers `Window<S>` and awaited `OP_FAMILY_READ` directly
//!    from `FamilyIdx`, overlaying active-turn staged writes on own reads before handler commit.
use crate::gate::{
    FamilyHandle, Handle, Heard, Later, NewHandle, Open, Place, Rows, Watched, WatchedFamily, cut, shape_dir, write_dir,
};
use crate::module::{Charge, ModShared, check_export_kind_allowed, has_live_provider, resolve_export_key};
use crate::perm::{Dir, Used};
use funga_stroma::decl::{
    FAMILY_BOUND_EXCLUDED, FAMILY_BOUND_INCLUDED, FAMILY_BOUND_UNBOUNDED, FAMILY_RANGE_DESCENDING,
    FAMILY_RANGE_FROM_END, FAMILY_RANGE_KEYS_ONLY, FamilyRangeQuery, SPAWN_MODE_FAMILY, SPAWN_MODE_GROUP,
    SPAWN_MODE_MULTI_WATCH,
};
use funga_stroma::v2_wire::{
    AsyncReply, CallTargetRef, FAM_FLAG_DYNAMIC_INSTANCE, FAM_FLAG_MSG, FAM_FLAG_OPTIONAL, FAM_FLAG_WRITABLE,
    FamilyReadQueryRef, FamilyReadReplyBody, InitEntry, OPEN_FLAG_DECLARE, OPEN_FLAG_DYNAMIC_INSTANCE,
    OPEN_FLAG_EXISTING_ONLY, OPEN_FLAG_OPTIONAL, OPEN_FLAG_PRIVATE, OpRef, OutboxIter, PatternUpdate,
    REPLY_STATUS_CALL_ERR, REPLY_STATUS_OK, REPLY_STATUS_ONEWAY_OK, RawKeyRange, RawProbeFamQuery, RawProbeReq,
    RawProbeResp, RawWindowSpec, SHAPE_EVENT, SHAPE_REQUEST, SHAPE_STATE, SLEEP_FLAG_HAS_STAGED, SLEEP_FLAG_PERIODIC,
    SeededSlot, SendAsyncTargetRef, SlotUpdate, SpawnSpecV2, WINDOW_MODE_AROUND, WindowUpdate, WireBudget,
};
use funga_stroma_core::account::cost;
use funga_stroma_core::chan::event::EventPayloadCharge;
use funga_stroma_core::erased::{Erased, ErasedReply, ErasedReq, ReplyBody, ReplyFn, Want};
use funga_stroma_core::notify::Listener;
use funga_stroma_core::slot::{ScopeId, SlotCore, Status, Visibility};
use funga_stroma_core::{
    Bytes, CallError, Codec, FamilyChangeKind, FamilyRangeOpts, FamilyRangeRawBound, Refusal, RefusalReason, TimerClass,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Waker;
use std::time::Duration;

pub type GFut<'a, T> = Pin<Box<dyn Future<Output = Result<T, GuestErr>> + Send + 'a>>;

pub const STATUS_OK: u8 = REPLY_STATUS_OK;
pub const STATUS_ONEWAY_OK: u8 = REPLY_STATUS_ONEWAY_OK;
pub const STATUS_CALL_ERR: u8 = REPLY_STATUS_CALL_ERR;

// Hard safety caps enforced before allocating host state.
pub const MAX_KIND_LEN: usize = 256;
pub const MAX_KEY_LEN: usize = 4096;
pub const MAX_SPEC_LEN: usize = 1 << 20;
pub const MAX_PAYLOAD_LEN: usize = 16 << 20;
pub const MAX_LOG_LEN: usize = 4096;
pub const MAX_RANDOM_LEN: u32 = 4096;
pub const MAX_WIRE_ID: u32 = 1 << 20;

const MANAGED_FAMILY_NS_TAG: u8 = 0xFD;
/// Texts of a module that the host keeps are cut to this: its error, its panic, a line of its log.
pub(crate) const MAX_TEXT_LEN: usize = MAX_LOG_LEN;
/// The longest name that a module gives to an actor of its own.
const MAX_ACTOR_NAME_LEN: usize = 512;
/// How many undeclared names a refused start lists.
const MAX_LISTED: usize = 64;

static INJECT_APPLY_ALLOC_FOR_TEST: AtomicBool = AtomicBool::new(false);

/// Test-only hook: when `true`, injects one extra `Vec<u8>` copy per `OP_FAMILY_PUT` in
/// `HostState::apply_outbox` so allocation-budget tests verify they catch regressions.
#[doc(hidden)]
pub fn __set_inject_apply_alloc_for_test(on: bool) {
    INJECT_APPLY_ALLOC_FOR_TEST.store(on, Ordering::SeqCst);
}

#[derive(Debug, Clone)]
pub enum GuestErr {
    /// The guest trapped (its linear memory can no longer be trusted).
    Trap(String),
    /// Per-turn or sliding-window CPU/fuel budget exhausted.
    FuelExhausted(String),
    /// Per-turn monotonic wall-time deadline expired.
    WallTimeout(String),
    /// The host interrupted it (kill, preempt, or a built-in time limit).
    Interrupted(String),
    /// A required export is missing or has the wrong type (custom engines).
    #[cfg(feature = "custom-engine")]
    Link(String),
}

impl std::fmt::Display for GuestErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GuestErr::Trap(s) => write!(f, "trap: {s}"),
            GuestErr::FuelExhausted(s) => write!(f, "fuel exhausted: {s}"),
            GuestErr::WallTimeout(s) => write!(f, "wall timeout: {s}"),
            GuestErr::Interrupted(s) => write!(f, "interrupted: {s}"),
            #[cfg(feature = "custom-engine")]
            GuestErr::Link(s) => write!(f, "link: {s}"),
        }
    }
}

/// Outcome of a single `stroma2_enter` guest invocation.
#[derive(Debug, Clone)]
pub struct EnterOutcome {
    pub rc: i32,
    pub panic_msg: Option<String>,
}

/// Mutable borrow of a guest's opaque [`HostState`], supporting both direct engine ownership
/// (`WtGuest` via `Ref`) and shared `Mutex<HostState>` ownership (custom/browser Worker engines
/// via `Locked`).
pub enum HostStateGuard<'a> {
    Ref(&'a mut HostState),
    #[cfg(feature = "custom-engine")]
    Locked(parking_lot::MutexGuard<'a, HostState>),
}

impl std::ops::Deref for HostStateGuard<'_> {
    type Target = HostState;
    fn deref(&self) -> &HostState {
        match self {
            Self::Ref(r) => r,
            #[cfg(feature = "custom-engine")]
            Self::Locked(g) => g,
        }
    }
}

impl std::ops::DerefMut for HostStateGuard<'_> {
    fn deref_mut(&mut self) -> &mut HostState {
        match self {
            Self::Ref(r) => r,
            #[cfg(feature = "custom-engine")]
            Self::Locked(g) => g,
        }
    }
}

/// Engine binding trait for this interface, implemented by Wasmtime (`wt.rs`) and external
/// embedding engines (sealed behind `funga_stroma_host::engine` + `funga_stroma::EngineCap`).
pub trait Guest: Send {
    fn st(&mut self) -> HostStateGuard<'_>;
    fn enter<'a>(&'a mut self, entry_bytes: &'a [u8]) -> GFut<'a, EnterOutcome>;
    fn st_and_outbox(&mut self) -> (HostStateGuard<'_>, &[u8]);
    fn memory_bytes(&mut self) -> usize;
    fn memory_max_pages(&self) -> Option<u64> {
        None
    }
    fn engine(&self) -> &'static str;
    fn on_wake(&mut self) {}
    fn interrupt_hook(&self) -> Option<Arc<dyn Fn() + Send + Sync>> {
        None
    }
}

pub type FactoryFut<'a> = Pin<Box<dyn Future<Output = Result<Box<dyn Guest>, String>> + Send + 'a>>;

pub trait GuestFactory: Send + Sync {
    fn instantiate(&self, st: HostState) -> Result<Box<dyn Guest>, String>;
    fn instantiate_sharded(&self, st: HostState, _mod_id: u32) -> Result<Box<dyn Guest>, String> {
        self.instantiate(st)
    }
    fn instantiate_async<'a>(&'a self, st: HostState) -> FactoryFut<'a> {
        let r = self.instantiate(st);
        Box::pin(async move { r })
    }
    fn instantiate_sharded_async<'a>(&'a self, st: HostState, mod_id: u32) -> FactoryFut<'a> {
        let r = self.instantiate_sharded(st, mod_id);
        Box::pin(async move { r })
    }
    fn instantiate_bytes_async<'a>(
        &'a self,
        _wasm_bytes: &'a [u8],
        st: HostState,
        mod_id: u32,
        use_shard: bool,
    ) -> FactoryFut<'a> {
        if use_shard {
            self.instantiate_sharded_async(st, mod_id)
        } else {
            self.instantiate_async(st)
        }
    }
    fn engine(&self) -> &'static str;
    fn preempt_hook(&self) -> Option<(usize, Arc<dyn Fn() + Send + Sync>)> {
        None
    }
    fn preempt_target_for(&self, _mod_id: u32) -> Option<(usize, Arc<dyn Fn() + Send + Sync>)> {
        None
    }
    /// Whether a guest that runs, and never returns by itself, can be ended from outside. By default an engine can that has a
    /// [`Self::preempt_hook`]; one whose guests bring their own hook ([`Guest::interrupt_hook`]) says so here.
    fn can_interrupt(&self) -> bool {
        self.preempt_hook().is_some()
    }
}

#[inline]
pub(crate) fn family_entry_cost(fam: &funga_stroma_core::system::FamilyIdx, key_len: usize, val_len: usize) -> i64 {
    cost::FAMILY_ENTRY
        .saturating_add((key_len as i64).saturating_mul(4))
        .saturating_add((fam.ns.len() as i64).saturating_mul(3))
        .saturating_add(fam.kind.len() as i64)
        .saturating_add(val_len as i64)
        .saturating_add(cost::STATE_VALUE)
}

#[inline]
pub(crate) fn slot_alloc_cost(kind_len: usize, ns_len: usize, key_len: usize) -> i64 {
    cost::SLOT
        .saturating_add(kind_len as i64)
        .saturating_add(ns_len as i64)
        .saturating_add(key_len as i64)
}

#[derive(Clone)]
pub(crate) struct WindowReg {
    pub(crate) fh: u32,
    pub(crate) kind: String,
    pub(crate) ns: Vec<u8>,
    pub(crate) mode: u8,
    pub(crate) limit: u32,
    pub(crate) spec_slot_handle: u32,
    pub(crate) optional: bool,
    pub(crate) range: RawKeyRange,
    pub(crate) last_granted: Option<bool>,
    pub(crate) seen_seq: u64,
    pub(crate) seen_spec_ver: u64,
    pub(crate) seen_sub_ver: u64,
    pub(crate) last_fp: u64,
    pub(crate) range_sub: Option<Arc<funga_stroma_core::FamilyRangeSub>>,
    pub(crate) charge: i64,
    /// Rows were held back, for this long: they were read too often.
    pub(crate) again_at: Option<u64>,
    /// How often they were asked for again. Part of the fingerprint, so that the handler runs then.
    pub(crate) tries: u64,
}

enum WindowFamily {
    Refused,
    Absent,
    There(Arc<funga_stroma_core::system::FamilyIdx>, crate::gate::Rows),
}

#[derive(Clone)]
pub(crate) struct PatternReg {
    pub(crate) pattern: String,
    pub(crate) suffix_kind: String,
    pub(crate) shape: u8,
    pub(crate) dir: Dir,
    pub(crate) last_instances: Option<Vec<String>>,
    pub(crate) charge: i64,
}

pub(crate) struct TargetSendWindow {
    q: u32,
    places: Option<Places>,
    /// How many places there were at the beginning of the entry, and how many of them its messages took.
    granted: u32,
    used_this_entry: u32,
    saw_send_full: bool,
}

/// Places in the queue of one slot that an actor holds for the messages of one entry. It gives back those that are left to that
/// queue, whatever became of the handle meanwhile.
pub(crate) struct Places {
    req: Arc<dyn ErasedReq>,
    slot: u64,
    sender: u64,
    left: u32,
}

impl Places {
    /// The next message to `slot` takes one, if there is one.
    fn take(&mut self, slot: u64) -> bool {
        let one = self.slot == slot && self.left > 0;
        self.left -= u32::from(one);
        one
    }
}

impl Drop for Places {
    fn drop(&mut self) {
        self.req.release_places(self.sender, self.left as usize);
    }
}

impl Default for TargetSendWindow {
    fn default() -> Self {
        Self {
            q: 4,
            places: None,
            granted: 0,
            used_this_entry: 0,
            saw_send_full: false,
        }
    }
}

pub(crate) struct OrderSeqWatcherGuard(Watched);

impl OrderSeqWatcherGuard {
    pub(crate) fn new(s: Watched) -> Self {
        s.count_order(true);
        Self(s)
    }
}

impl std::ops::Deref for OrderSeqWatcherGuard {
    type Target = Watched;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for OrderSeqWatcherGuard {
    fn drop(&mut self) {
        self.0.count_order(false);
    }
}

pub(crate) enum WatchTrig {
    State {
        handle: u32,
        core_id: u64,
        s: Watched,
        seen: u64,
        listener: Listener,
        rebirth: Option<Listener>,
        dep_idx: u32,
    },
    OptState {
        handle: u32,
        kind: String,
        key_bytes: Vec<u8>,
        core_id: u64,
        s: Option<Watched>,
        seen: u64,
        listener: Option<Listener>,
        rebirth: Option<Listener>,
        dep_idx: u32,
    },
    Family {
        fh: u32,
        fam: WatchedFamily,
        seen_seq: u64,
        listener: Listener,
        dep_idx: u32,
    },
    OptFamily {
        kind: String,
        ns: Vec<u8>,
        fam: Option<WatchedFamily>,
        seen_seq: u64,
        listener: Option<Listener>,
        dep_idx: u32,
    },
    Window {
        window_id: u32,
        fam_listener: Option<Listener>,
        spec_listener: Option<Listener>,
        last_fp: u64,
        cur_fp: u64,
        dep_idx: u32,
    },
    Pattern {
        pattern_id: u32,
        last_instances: Option<Vec<String>>,
        cur_instances: Vec<String>,
        dep_idx: u32,
    },
}

pub(crate) enum GroupMemberTrig {
    Req {
        handle: u32,
        r: Arc<dyn ErasedReq>,
        listener: Listener,
        is_batch: bool,
        member_idx: u32,
    },
    Event {
        handle: u32,
        core_id: u64,
        sub: Heard,
        listener: Listener,
        rebirth: Option<Listener>,
        is_batch: bool,
        member_idx: u32,
    },
    State {
        handle: u32,
        core_id: u64,
        s: OrderSeqWatcherGuard,
        seen: u64,
        listener: Listener,
        rebirth: Option<Listener>,
        member_idx: u32,
    },
    OptState {
        handle: u32,
        kind: String,
        key_bytes: Vec<u8>,
        core_id: u64,
        s: Option<OrderSeqWatcherGuard>,
        seen: u64,
        absent_order_seq: u64,
        listener: Option<Listener>,
        rebirth: Option<Listener>,
        member_idx: u32,
    },
    Window {
        window_id: u32,
        fam_listener: Option<Listener>,
        spec_listener: Option<Listener>,
        last_fp: u64,
        cur_fp: u64,
        pending_order_seq: u64,
        member_idx: u32,
    },
    Pattern {
        pattern_id: u32,
        last_instances: Option<Vec<String>>,
        cur_instances: Vec<String>,
        pending_order_seq: u64,
        member_idx: u32,
    },
}

pub(crate) enum Trig {
    None,
    State {
        handle: u32,
        core_id: u64,
        s: Watched,
        seen: u64,
        listener: Listener,
        rebirth: Option<Listener>,
        member_idx: u32,
    },
    WatchFamily {
        fh: u32,
        fam: WatchedFamily,
        seen_seq: u64,
        listener: Listener,
        member_idx: u32,
    },
    MultiState(Vec<WatchTrig>),
    Event {
        handle: u32,
        core_id: u64,
        sub: Heard,
        listener: Listener,
        rebirth: Option<Listener>,
        is_batch: bool,
    },
    Req {
        handle: u32,
        r: Arc<dyn ErasedReq>,
        listener: Listener,
        is_batch: bool,
        member_idx: u32,
    },
    Group {
        members: Vec<GroupMemberTrig>,
        order_seq: Arc<AtomicU64>,
    },
    Family {
        /// With the values of its rows, or only their keys.
        values: bool,
        fam: WatchedFamily,
        listener: Listener,
        /// The rows that the guest was given.
        seen_keys: Option<Vec<Vec<u8>>>,
        /// All rows that were there then, also those that the guest does not hear of.
        all_keys: Vec<Vec<u8>>,
        /// Rows were held back until then: they were read too often.
        again_at: Option<u64>,
        /// The family's change count when `seen_keys` were read.
        seen_at: u64,
        /// Tells requests handed on to the children which of them are still to come.
        coming: Arc<funga_stroma_core::coming::MounterGuard>,
        module: Arc<ModShared>,
        /// `coming` knows that the guest has dealt with `seen_keys`.
        told: bool,
    },
}

pub(crate) struct ActorDep {
    pub(crate) kind: String,
    pub(crate) key_bytes: Vec<u8>,
    pub(crate) is_family: bool,
    pub(crate) handle: u32,
    pub(crate) core_id: u64,
    pub(crate) dep_idx: u32,
    pub(crate) optional: bool,
    pub(crate) seen: u64,
    pub(crate) delivered_absent: bool,
    pub(crate) rebirth: Option<Listener>,
}

pub(crate) struct GActor {
    pub(crate) id: u32,
    pub(crate) idx: u32,
    pub(crate) name: String,
    pub(crate) trig: Trig,
    pub(crate) deps: Vec<ActorDep>,
    pub(crate) windows: Vec<(u32, bool)>,
    pub(crate) patterns: Vec<(u32, bool)>,
    pub(crate) declared_targets: BTreeMap<u32, TargetSendWindow>,
    pub(crate) dep_listeners: HashMap<u32, Listener>,
    pub(crate) rec: Arc<funga_stroma_core::system::ActorRec>,
    pub(crate) parent: Option<u32>,
    pub(crate) children: HashSet<u32>,
    pub(crate) alive: bool,
    pub(crate) waker: Option<Waker>,
    pub(crate) charge: i64,
    pub(crate) turn_clock_ok: bool,
}

pub(crate) enum OutEntry {
    Call {
        rx: ErasedReply,
        deadline: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
        owner_actor: Option<u32>,
        charge: i64,
        started_ns: u64,
        target_kind: String,
        /// Where it was sent: the answer comes only to a module that may still ask there.
        target: Option<Later>,
    },
    Sleep {
        fut: Pin<Box<dyn Future<Output = ()> + Send>>,
        owner_actor: Option<u32>,
        charge: i64,
    },
    Immediate {
        reply: AsyncReply,
        owner_actor: Option<u32>,
        charge: i64,
    },
}

impl OutEntry {
    pub(crate) fn owner_actor(&self) -> Option<u32> {
        match self {
            OutEntry::Call { owner_actor, .. }
            | OutEntry::Sleep { owner_actor, .. }
            | OutEntry::Immediate { owner_actor, .. } => *owner_actor,
        }
    }
    pub(crate) fn charge(&self) -> i64 {
        match self {
            OutEntry::Call { charge, .. } | OutEntry::Sleep { charge, .. } | OutEntry::Immediate { charge, .. } => {
                *charge
            }
        }
    }
}

pub(crate) enum PendingNamedTimerOp {
    Arm {
        key: String,
        delay_ms: u64,
        target: Later,
        sender_actor: u64,
        msg: Vec<u8>,
        charge: i64,
    },
    Cancel {
        key: String,
        charge: i64,
    },
}

impl PendingNamedTimerOp {
    fn charge(&self) -> i64 {
        match self {
            Self::Arm { charge, .. } | Self::Cancel { charge, .. } => *charge,
        }
    }
}

/// Where a reader of some rows of a family stands, in its own count: by changes of rows that it may see. The family's count
/// would tell it how often the others change.
#[derive(Clone, Default)]
pub(crate) struct Told {
    changes: u64,
    /// The same moment in the count of the family.
    real: u64,
    /// Numbers that it was told, and what they are in the count of the family. The last ones.
    marks: BTreeMap<u64, u64>,
}

impl Told {
    const MARKS: usize = 64;
    /// With all its marks, and their places in the tree.
    const COST: i64 = 2_048;

    fn note(&mut self, changes: u64, real: u64) {
        let at = self.marks.entry(changes).or_insert(real);
        *at = real.max(*at);
        while self.marks.len() > Self::MARKS {
            self.marks.pop_first();
        }
    }
    fn at(&self, changes: u64) -> Option<u64> {
        self.marks.get(&changes).copied()
    }
}

/// By key.
type FamilyOps = HashMap<Bytes, FamilyOp>;

pub(crate) struct FamilyOp {
    /// The value, shared with the transaction, and what the row costs from the commit on. `None`: it is taken away.
    row: Option<(Bytes, i64)>,
    /// What the operation takes until then.
    staged: i64,
}

/// What a staged removal takes: the key, several times, and its place in the transaction.
fn staged_remove_cost(key_len: usize) -> i64 {
    cost::TIMER.saturating_add((key_len as i64).saturating_mul(6))
}

/// The id kept until the handler that declared a state or family commits.
const DECLARATION: i64 = size_of::<u64>() as i64;

fn declares_owner(op: &OpRef<'_>) -> bool {
    match op {
        OpRef::OpenSlot {
            shape: SHAPE_STATE,
            flags,
            ..
        } => flags & OPEN_FLAG_DECLARE != 0 && flags & OPEN_FLAG_PRIVATE == 0,
        OpRef::OpenFamily { flags, .. } => flags & FAM_FLAG_WRITABLE != 0,
        _ => false,
    }
}

pub(crate) struct PendingTurn {
    declarations: Vec<u64>,
    pub(crate) txn: funga_stroma_core::WriteTxn,
    pub(crate) base_charge: i64,
    pub(crate) staged_bytes: i64,
    /// By slot: what the value costs, and what to ask before it is written.
    pub(crate) state_ops: HashMap<u64, (i64, Later)>,
    /// The handles to show the committed value of again, if the turn is undone.
    pub(crate) state_handles_touched: Vec<u32>,
    /// By family likewise.
    pub(crate) family_ops: HashMap<u64, (Later, FamilyOps)>,
    pub(crate) named_timer_ops: Vec<PendingNamedTimerOp>,
    pub(crate) suspended_count: u64,
}

impl PendingTurn {
    /// What the values that it holds cost once it is committed.
    fn costs(&self) -> impl Iterator<Item = (Written<'static>, i64)> + '_ {
        let states = self
            .state_ops
            .iter()
            .map(|(id, (cost, _))| ((*id, Default::default()), *cost));
        let rows = self.family_ops.iter().flat_map(|(fam, (_, ops))| {
            ops.iter().map(|(key, op)| {
                let cost = op.row.as_ref().map_or(0, |(_, cost)| *cost);
                ((*fam, key.to_vec().into()), cost)
            })
        });
        states.chain(rows)
    }
    fn has_uncommitted_effects(&self) -> bool {
        self.txn.uncommitted_timer_summary().is_some()
            || !self.declarations.is_empty()
            || !self.state_ops.is_empty()
            || !self.family_ops.is_empty()
            || !self.named_timer_ops.is_empty()
    }
}

/// RAII settlement guard for one-way (`tell`) envelopes delivered to a WASM module.
pub(crate) struct OneWaySettlement {
    ledger: Arc<funga_stroma_core::chan::request::Ledger>,
    count: u64,
}

impl OneWaySettlement {
    pub(crate) fn new(ledger: Arc<funga_stroma_core::chan::request::Ledger>, count: u64) -> Self {
        Self { ledger, count }
    }

    pub(crate) fn settle<R>(&mut self, res: &Result<R, CallError>) {
        if self.count > 0 {
            let n = std::mem::replace(&mut self.count, 0);
            for _ in 0..n {
                self.ledger.settle(res);
            }
        }
    }
}

impl Drop for OneWaySettlement {
    fn drop(&mut self) {
        if self.count > 0 {
            let n = std::mem::replace(&mut self.count, 0);
            for _ in 0..n {
                self.ledger.settle::<()>(&Err(CallError::Stopped));
            }
        }
    }
}

pub(crate) enum PendingReply {
    One {
        reply: Option<ReplyFn>,
        owner_actor: Option<u32>,
        trigger_core: Option<Arc<SlotCore>>,
    },
    OneWay {
        settlement: OneWaySettlement,
        owner_actor: Option<u32>,
        trigger_core: Option<Arc<SlotCore>>,
    },
    Many {
        replies: Vec<ReplyFn>,
        oneway: OneWaySettlement,
        owner_actor: Option<u32>,
        trigger_core: Option<Arc<SlotCore>>,
    },
}

impl PendingReply {
    pub(crate) fn owner_actor(&self) -> Option<u32> {
        match self {
            PendingReply::One { owner_actor, .. }
            | PendingReply::OneWay { owner_actor, .. }
            | PendingReply::Many { owner_actor, .. } => *owner_actor,
        }
    }
    pub(crate) fn trigger_core(&self) -> Option<&Arc<SlotCore>> {
        match self {
            PendingReply::One { trigger_core, .. }
            | PendingReply::OneWay { trigger_core, .. }
            | PendingReply::Many { trigger_core, .. } => trigger_core.as_ref(),
        }
    }
    pub(crate) fn finish(mut self, res: Result<ReplyBody, CallError>) {
        #[cfg(feature = "faults")]
        if let Self::OneWay {
            settlement,
            trigger_core: Some(slot),
            ..
        }
        | Self::Many {
            oneway: settlement,
            trigger_core: Some(slot),
            ..
        } = &self
            && settlement.count > 0
            && let Some(c) = settlement.ledger.faults.get()
        {
            match &res {
                Ok(_) => c.recovered(slot),
                Err(e) => {
                    for _ in 0..settlement.count {
                        c.failed(slot, e);
                    }
                }
            }
        }
        match &mut self {
            PendingReply::One { reply, .. } => {
                if let Some(r) = reply.take() {
                    r(res);
                }
            }
            PendingReply::OneWay { settlement, .. } => {
                settlement.settle(&res);
            }
            PendingReply::Many { replies, oneway, .. } => {
                oneway.settle(&res);
                for r in replies.drain(..) {
                    match &res {
                        Ok(ReplyBody::V(v)) => r(Ok(ReplyBody::V(v.clone()))),
                        Ok(ReplyBody::B(b)) => r(Ok(ReplyBody::B(b.clone()))),
                        Err(e) => r(Err(e.clone())),
                    }
                }
            }
        }
    }
}

impl Drop for PendingReply {
    fn drop(&mut self) {
        match self {
            PendingReply::One { reply, .. } => {
                if let Some(r) = reply.take() {
                    r(Err(CallError::Stopped));
                }
            }
            PendingReply::OneWay { settlement, .. } => {
                settlement.settle::<()>(&Err(CallError::Stopped));
            }
            PendingReply::Many { replies, oneway, .. } => {
                oneway.settle::<()>(&Err(CallError::Stopped));
                for r in replies.drain(..) {
                    r(Err(CallError::Stopped));
                }
            }
        }
    }
}

/// Read-only point-in-time snapshot of a module's boundary counters (`core/ModuleFacts@2`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BoundarySnapshot {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub calls_in: u64,
    pub calls_out: u64,
    pub dep_sends: u64,
    pub dep_skips: u64,
    pub host_copy_bytes: u64,
    pub family_abi_calls: u64,
}

#[derive(Default, Debug)]
pub struct Boundary {
    pub(crate) bytes_in: AtomicU64,
    pub(crate) bytes_out: AtomicU64,
    pub(crate) calls_in: AtomicU64,
    pub(crate) calls_out: AtomicU64,
    pub(crate) dep_sends: AtomicU64,
    pub(crate) dep_skips: AtomicU64,
    pub(crate) host_copy_bytes: AtomicU64,
    pub(crate) family_abi_calls: AtomicU64,
}

impl Boundary {
    pub fn bytes_in(&self) -> u64 {
        self.bytes_in.load(Ordering::Relaxed)
    }
    pub fn bytes_out(&self) -> u64 {
        self.bytes_out.load(Ordering::Relaxed)
    }
    pub fn calls_in(&self) -> u64 {
        self.calls_in.load(Ordering::Relaxed)
    }
    pub fn calls_out(&self) -> u64 {
        self.calls_out.load(Ordering::Relaxed)
    }
    pub fn dep_sends(&self) -> u64 {
        self.dep_sends.load(Ordering::Relaxed)
    }
    pub fn dep_skips(&self) -> u64 {
        self.dep_skips.load(Ordering::Relaxed)
    }
    pub fn host_copy_bytes(&self) -> u64 {
        self.host_copy_bytes.load(Ordering::Relaxed)
    }
    pub fn family_abi_calls(&self) -> u64 {
        self.family_abi_calls.load(Ordering::Relaxed)
    }
    pub fn snapshot(&self) -> BoundarySnapshot {
        let Boundary {
            bytes_in,
            bytes_out,
            calls_in,
            calls_out,
            dep_sends,
            dep_skips,
            host_copy_bytes,
            family_abi_calls,
        } = self;
        BoundarySnapshot {
            bytes_in: bytes_in.load(Ordering::Relaxed),
            bytes_out: bytes_out.load(Ordering::Relaxed),
            calls_in: calls_in.load(Ordering::Relaxed),
            calls_out: calls_out.load(Ordering::Relaxed),
            dep_sends: dep_sends.load(Ordering::Relaxed),
            dep_skips: dep_skips.load(Ordering::Relaxed),
            host_copy_bytes: host_copy_bytes.load(Ordering::Relaxed),
            family_abi_calls: family_abi_calls.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy)]
struct SlotOpenArgs<'a> {
    handle: u32,
    declared_kind: &'a str,
    shape: u8,
    ns: &'a [u8],
    key: &'a [u8],
    flags: u32,
    shape_fp: u64,
    family_member_verified: bool,
    from_raw_probe: bool,
}

/// How a slot is about to be opened, for [`HostState::check_open_slot_as`].
#[derive(Clone, Copy)]
struct SlotCheck {
    family_member: bool,
    raw_probe: bool,
    /// The first look at a batch, in which no slot is taken away: what is there under the name has to fit. When it is opened that
    /// is looked at again.
    fits: bool,
}

/// What the setup of a module was refused though the module declares that it needs it. Its start waits for that.
#[derive(Clone)]
pub(crate) struct Unmet {
    pub(crate) kind: String,
    pub(crate) ns: Vec<u8>,
    /// `None`: any row of a family.
    pub(crate) key: Option<Vec<u8>>,
    pub(crate) dir: Dir,
}

impl Unmet {
    /// Structured missing grant for both `ModStatus::WaitingForPermission` and `HostError::MissingGrants`.
    pub(crate) fn as_missing_grant(&self) -> crate::perm::MissingGrant {
        crate::perm::MissingGrant {
            kind: self.kind.clone(),
            key: self.key.clone().filter(|k| !k.is_empty()),
            dir: self.dir,
            denied: false,
        }
    }
    pub(crate) fn is_met(&self, m: &ModShared) -> bool {
        match &self.key {
            Some(key) => m.looks(&Place::named(&self.kind, &self.ns, key), self.dir),
            None => m.looks_at_family(&self.kind, &self.ns, self.dir),
        }
    }
    fn slot(p: &Place<'_>, dir: Dir) -> Self {
        Self {
            kind: p.kind.to_string(),
            ns: p.ns.to_vec(),
            key: Some(p.key.to_vec()),
            dir,
        }
    }
}

fn shape_name(shape: u8) -> &'static str {
    match shape {
        SHAPE_STATE => "state",
        SHAPE_EVENT => "event",
        SHAPE_REQUEST => "request",
        _ => "family",
    }
}

/// Active guest entry context passed into [`HostState::apply_outbox`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryContext {
    Init,
    RunActor { actor_id: u32, token: u64 },
    DeliverReplies { owner_actor: Option<u32> },
    Stop,
}

#[derive(Debug)]
pub(crate) struct BatchRefusal {
    pub(crate) err: CallError,
    pub(crate) affected_actor: Option<u32>,
}

/// Opaque per-instance host state passed into [`GuestFactory::instantiate_async`].
///
/// Exposes no public fields or methods.
pub struct HostState {
    // Asynchronous refusals belong to a turn, which may still roll back.
    #[cfg(feature = "faults")]
    full_targets: BTreeMap<u32, BTreeSet<String>>,
    pub(crate) m: Arc<ModShared>,
    pub(crate) scope: ScopeId,
    pub(crate) handles: BTreeMap<u32, Handle>,
    pub(crate) handle_gens: HashMap<u32, u32>,
    pub(crate) free_probe_handles: Vec<u32>,
    pub(crate) next_probe_handle_wid: u32,
    pub(crate) family_handles: BTreeMap<u32, FamilyHandle>,
    pub(crate) family_gens: HashMap<u32, u32>,
    pub(crate) next_probe_family_wid: u32,
    pub(crate) windows: BTreeMap<u32, WindowReg>,
    pub(crate) patterns: BTreeMap<u32, PatternReg>,
    pub(crate) actors: BTreeMap<u32, GActor>,
    pub(crate) actor_gens: HashMap<u32, u32>,
    pub(crate) free_probe_actors: Vec<u32>,
    pub(crate) next_probe_actor_wid: u32,
    pub(crate) pending: funga_stroma_core::SwMap<u64, PendingReply>,
    pub(crate) next_token: u64,
    pub(crate) completions: Vec<(u64, u8, Vec<u8>)>,
    pub(crate) completion_bytes: i64,
    pub(crate) outbound: funga_stroma_core::SwMap<u64, OutEntry>,
    pub(crate) pending_turns: HashMap<u32, PendingTurn>,
    /// By family, where the module may read only some rows.
    told: HashMap<u64, Told>,
    pub(crate) dirty_resync_handles: BTreeSet<u32>,
    pub(crate) imported_state_handles: Vec<u32>,
    pub(crate) imported_handles: Vec<u32>,
    /// Handles opened with `OPEN_FLAG_EXISTING_ONLY` whose member did not exist at open time:
    /// `(eff_kind, ns, key, declared_kind)`. Avoids creating placeholder slots in `System`.
    absent_handles: HashMap<u32, (String, Vec<u8>, Vec<u8>, String)>,
    pub(crate) seen_grants_ver: u64,
    pub(crate) pass_watchers: Vec<u32>,
    pub(crate) pass_declared_targets: BTreeMap<u32, TargetSendWindow>,
    pub(crate) setup_error: Option<String>,
    pub(crate) in_init: bool,
    pub(crate) in_stop: bool,
    pub(crate) in_stop_flag: Arc<AtomicBool>,
    pub(crate) logs: Vec<String>,
    pub(crate) opened_exports: HashSet<(String, String, Vec<u8>)>,
    pub(crate) opened_needs: HashSet<(String, String)>,
    pub(crate) undeclared_exports: Vec<(String, String)>,
    pub(crate) undeclared_needs: Vec<(String, String, String)>,
    pub(crate) new_actors: Vec<u32>,
    pub(crate) stopped_actors: Vec<u32>,
    pub(crate) pending_cancelled_actors: Vec<u32>,
    pub(crate) host_timer_holders: Vec<(u32, Arc<parking_lot::Mutex<Option<funga_stroma_core::seam::SleepFut>>>)>,
    pub(crate) cur_actor: Option<u32>,
    pub(crate) cur_trigger_core: Option<Arc<SlotCore>>,
    pub(crate) run_token: u64,
    pub(crate) pass_actor: Arc<funga_stroma_core::system::ActorRec>,
    pub(crate) pass_claimed: HashSet<u64>,
    pub(crate) inst_slot_charged: HashMap<u64, i64>,
    pub(crate) handle_bytes: i64,
    pub(crate) family_handle_bytes: i64,
    pub(crate) pattern_bytes: i64,
    pub(crate) window_bytes: i64,
    pub(crate) declared_target_bytes: i64,
    pub(crate) random_window: VecDeque<(u64, u64)>,
    pub(crate) random_window_bytes: u64,
    pub(crate) limiter_refused: Arc<AtomicU64>,
    pub(crate) halted_failed: Option<String>,
    pub(crate) decode_fail_log_sec: u64,
    pub(crate) decode_fail_log_cnt: u32,
    pub(crate) reported_decode_fail_this_call: bool,
    pub(crate) declares_clock: bool,
    /// Memory that was reserved for the batch that is applied, and not taken yet, with what the batch gave back so far.
    credit: std::sync::atomic::AtomicI64,
    /// What the operation that is carried out may still take of it: its own price. [`UNPRICED`]: nothing.
    price: std::sync::atomic::AtomicI64,
    /// Something is opened or spawned in the batch.
    #[cfg(debug_assertions)]
    opens_in_batch: bool,
    /// Uses that were counted while the batch is carried out, to take back if it is undone.
    batch_uses: Vec<Used>,
    /// What each operation of the last batch left of its price, and what was taken beyond a price.
    #[cfg(test)]
    pub(crate) unspent: Vec<i64>,
    #[cfg(test)]
    pub(crate) beyond: AtomicU64,
    /// What the setup was refused though the module needs it: it waits for that.
    pub(crate) unmet: Option<Unmet>,
    /// What the entry that is being made takes, until the guest has it.
    pub(crate) entry_charges: Vec<Charge>,
    /// The imported states that were counted for the entry that is being made.
    pub(crate) entry_counted: HashSet<u32>,
}

/// A message that leaves when its handler has ended, if the module may still send it then. Until then `held` is its memory; from
/// there on the queue counts it.
fn if_still(
    m: Arc<ModShared>,
    to: Later,
    staged: Box<dyn funga_stroma_core::erased::StagedSend>,
    held: Charge,
) -> funga_stroma_core::slot::TimedCommit {
    Box::new(move |rt| {
        m.still(&to)?;
        drop(held);
        staged.commit(rt.now())
    })
}

/// Which writes of a batch become real at once, and which are staged until their handler has ended. Both looks at a batch go
/// along with it, op by op.
#[derive(Clone, Default)]
struct Turns {
    /// Not if something is opened or spawned in the batch: that may still fail.
    at_once: bool,
    /// The module has been set up.
    set_up: bool,
    /// By actor, for each of its handlers that ends in this batch: whether all it wrote is in this batch too.
    ending: HashMap<u32, VecDeque<bool>>,
}

impl Turns {
    fn direct(&self, actor_id: u32) -> bool {
        self.at_once
            && if actor_id == 0 {
                self.set_up
            } else {
                self.ending.get(&actor_id).and_then(VecDeque::front) == Some(&true)
            }
    }
    /// A timer that is not `staged` is armed at once also while its handler goes on.
    fn timer_direct(&self, actor_id: u32, staged: bool) -> bool {
        self.direct(actor_id) || (self.at_once && self.set_up && !staged)
    }
    fn ended(&mut self, actor_id: u32) {
        if let Some(turns) = self.ending.get_mut(&actor_id) {
            turns.pop_front();
        }
    }
}

/// [`HostState::price`] of whatever pays for itself: calls, reads, sleeps, which are answered if there is no memory for them, and
/// all that happens outside a batch.
const UNPRICED: i64 = -1;

/// What a value that is written costs, by its slot, or by its family and key.
type Written<'b> = (u64, std::borrow::Cow<'b, [u8]>);

/// What the first look at a batch found for one op, so that carrying it out asks nothing again.
enum Found {
    /// Nothing, or something that is opened in this batch.
    Nothing,
    Slot(Open),
    /// The message has its place.
    Message(Open, Box<dyn funga_stroma_core::erased::StagedSend>),
    Family(Arc<funga_stroma_core::system::FamilyIdx>, Later),
    /// Memory of its own, if there was any beside what the batch needs.
    Memory(Option<Charge>),
}

impl Found {
    fn pays_itself(op: &OpRef<'_>) -> bool {
        matches!(
            op,
            OpRef::Call { .. }
                | OpRef::SendAsync { .. }
                | OpRef::FamilyRead { .. }
                | OpRef::Sleep { .. }
                | OpRef::RandomBytes { .. }
                | OpRef::RawProbe { .. }
        )
    }
}

impl HostState {
    pub(crate) fn new(m: Arc<ModShared>, scope: ScopeId) -> HostState {
        let pass_actor = m.sys.new_actor(&format!("{}/$pass", m.name), scope);
        pass_actor.running.store(true, Ordering::SeqCst);
        m.health.live_handles.store(0, Ordering::Relaxed);
        let declares_clock = m
            .decl
            .read()
            .derived_needs()
            .iter()
            .any(|n| n.need() == "core/Now@1" && n.dir() == "service");
        HostState {
            #[cfg(feature = "faults")]
            full_targets: BTreeMap::new(),
            m,
            scope,
            handles: BTreeMap::new(),
            handle_gens: HashMap::new(),
            free_probe_handles: Vec::new(),
            next_probe_handle_wid: 1,
            family_handles: BTreeMap::new(),
            family_gens: HashMap::new(),
            next_probe_family_wid: 1,
            windows: BTreeMap::new(),
            patterns: BTreeMap::new(),
            actors: BTreeMap::new(),
            actor_gens: HashMap::new(),
            free_probe_actors: Vec::new(),
            next_probe_actor_wid: 1,
            pending: Default::default(),
            next_token: 1,
            completions: Vec::new(),
            completion_bytes: 0,
            outbound: Default::default(),
            pending_turns: HashMap::new(),
            told: HashMap::new(),
            dirty_resync_handles: BTreeSet::new(),
            imported_state_handles: Vec::new(),
            imported_handles: Vec::new(),
            absent_handles: HashMap::new(),
            seen_grants_ver: u64::MAX,
            pass_watchers: Vec::new(),
            pass_declared_targets: BTreeMap::new(),
            setup_error: None,
            in_init: true,
            in_stop: false,
            in_stop_flag: Arc::new(AtomicBool::new(false)),
            logs: Vec::new(),
            opened_exports: HashSet::new(),
            opened_needs: HashSet::new(),
            undeclared_exports: Vec::new(),
            undeclared_needs: Vec::new(),
            new_actors: Vec::new(),
            stopped_actors: Vec::new(),
            pending_cancelled_actors: Vec::new(),
            host_timer_holders: Vec::new(),
            cur_actor: None,
            cur_trigger_core: None,
            run_token: 0,
            pass_actor,
            pass_claimed: HashSet::new(),
            inst_slot_charged: HashMap::new(),
            handle_bytes: 0,
            family_handle_bytes: 0,
            pattern_bytes: 0,
            window_bytes: 0,
            declared_target_bytes: 0,
            random_window: VecDeque::new(),
            random_window_bytes: 0,
            limiter_refused: Arc::new(AtomicU64::new(0)),
            halted_failed: None,
            decode_fail_log_sec: 0,
            decode_fail_log_cnt: 0,
            reported_decode_fail_this_call: false,
            declares_clock,
            credit: Default::default(),
            price: UNPRICED.into(),
            #[cfg(debug_assertions)]
            opens_in_batch: false,
            batch_uses: Vec::new(),
            #[cfg(test)]
            unspent: Vec::new(),
            #[cfg(test)]
            beyond: AtomicU64::new(0),
            unmet: None,
            entry_charges: Vec::new(),
            entry_counted: HashSet::new(),
        }
    }

    /// Memory for something that the module has the host keep. What the operation of a batch takes was reserved with the batch, and
    /// it gets no more of that than its own price: the rest is there for others. Whatever has no price asks the budget, and may
    /// fail without harm to them.
    fn reserve(&self, n: i64) -> Result<(), ()> {
        let price = self.price.load(Ordering::Relaxed);
        if price == UNPRICED {
            return self.m.budget.reserve(&self.m, n);
        }
        // Never more than there is, whatever the price says: the rest would be memory that nobody was charged for.
        let of_batch = n.min(price).min(self.credit.load(Ordering::Relaxed)).max(0);
        if n > of_batch {
            self.beyond_its_price(n - of_batch);
        }
        self.m.budget.reserve(&self.m, n - of_batch)?;
        self.price.store(price - of_batch, Ordering::Relaxed);
        self.credit.fetch_sub(of_batch, Ordering::Relaxed);
        Ok(())
    }

    /// The first look at a batch has forgotten something. Not so if something is opened in it: whose name somebody else gives up
    /// in between costs a slot more.
    #[cfg_attr(not(debug_assertions), allow(clippy::unused_self))]
    fn beyond_its_price(&self, _n: i64) {
        #[cfg(test)]
        self.beyond.fetch_add(_n as u64, Ordering::Relaxed);
        #[cfg(debug_assertions)]
        #[allow(
            clippy::disallowed_macros,
            reason = "only in debug builds, to find what has the wrong price"
        )]
        {
            assert!(
                self.opens_in_batch,
                "an operation takes {_n} bytes more than its batch reserved for it"
            );
        }
    }

    /// Something that a batch replaces is given back. It stays with the batch until that has ended, for what follows in it may
    /// count on it.
    fn give_back(&self, n: i64) {
        if self.price.load(Ordering::Relaxed) == UNPRICED {
            self.m.budget.release(&self.m, n);
        } else {
            self.credit.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// The same, given back by whatever has it.
    fn hold(&self, n: i64) -> Result<Charge, CallError> {
        self.reserve(n).map_err(|()| {
            self.m.account.inc_refused();
            CallError::OutOfMemory
        })?;
        Ok(Charge::of(&self.m, n))
    }

    #[inline]
    pub(crate) fn set_in_stop(&mut self, val: bool) {
        self.in_stop = val;
        self.in_stop_flag.store(val, Ordering::Release);
    }

    #[inline]
    pub(crate) fn handle(&self, wid: u32) -> Option<&Handle> {
        self.handles.get(&wid)
    }

    #[inline]
    pub(crate) fn handle_mut(&mut self, wid: u32) -> Option<&mut Handle> {
        self.handles.get_mut(&wid)
    }

    #[inline]
    pub(crate) fn family_handle(&self, fh: u32) -> Option<&FamilyHandle> {
        self.family_handles.get(&fh)
    }

    #[inline]
    pub(crate) fn actor_by_idx(&self, idx: u32) -> Option<&GActor> {
        self.actors.get(&idx)
    }

    #[inline]
    pub(crate) fn actor_by_idx_mut(&mut self, idx: u32) -> Option<&mut GActor> {
        self.actors.get_mut(&idx)
    }

    pub(crate) fn take_halted_failed(&mut self) -> Option<String> {
        self.halted_failed.take()
    }

    pub(crate) fn take_completions(&mut self) -> Vec<(u64, u8, Vec<u8>)> {
        let bytes = std::mem::replace(&mut self.completion_bytes, 0);
        if bytes > 0 {
            self.m.budget.release(&self.m, bytes);
        }
        std::mem::take(&mut self.completions)
    }

    pub(crate) fn remaining_budget_bytes(&self) -> i64 {
        let hard_rem = self
            .m
            .budget
            .hard
            .saturating_sub(self.m.budget.used.load(Ordering::Relaxed));
        let d = self.m.decl.read();
        if d.memory_strict() {
            let soft_rem = (d.memory_soft() as i64).saturating_sub(self.m.account.total());
            hard_rem.min(soft_rem).max(0)
        } else {
            hard_rem.max(0)
        }
    }

    pub(crate) fn compute_wire_budget(&self) -> WireBudget {
        let hard_rem = self
            .m
            .budget
            .hard
            .saturating_sub(self.m.budget.used.load(Ordering::Relaxed));
        let d = self.m.decl.read();
        let rem = if d.memory_strict() {
            let soft_rem = (d.memory_soft() as i64).saturating_sub(self.m.account.total());
            hard_rem.min(soft_rem).max(0) as u64
        } else {
            hard_rem.max(0) as u64
        };
        let (log_lines_remaining, log_bytes_remaining) = self.m.remaining_log_budget();
        WireBudget {
            remaining_bytes: rem,
            state_slot_overhead: cost::STATE_VALUE as u32,
            family_row_overhead: (cost::FAMILY_ENTRY + cost::STATE_VALUE) as u32,
            log_lines_remaining,
            log_bytes_remaining,
        }
    }

    /// Compute `(clock, clock_refusal)` for `EntryHeader`.
    ///
    /// When the module neither declared nor holds a `core/Now@1` grant, returns
    /// `(None, RefusalReason::NoGrant)` so `EntryHeader` omits clock timestamps entirely (no clock
    /// bytes on the wire, never a zero timestamp).
    pub(crate) fn compute_entry_clock(&self, consume_rate: bool) -> (Option<(u64, i64)>, RefusalReason) {
        if !self.declares_clock && !self.m.grants.is_granted(&self.m.name, "core/Now@1", Dir::Service) {
            return (None, RefusalReason::NoGrant);
        }
        if !has_live_provider(&self.m.sys, "core/Now@1") {
            return (None, RefusalReason::NoGrant);
        }
        let mono_ns = self.m.sys.rt.now().0;
        let allowed = if consume_rate {
            self.m.grants.check_clock_for_entry(&self.m.name, mono_ns)
        } else {
            self.m.grants.peek_clock_for_entry(&self.m.name, mono_ns)
        };
        match allowed {
            Ok(()) => {
                let wall_ns = self.m.sys.rt.wall_now_ns();
                (Some((mono_ns, wall_ns)), RefusalReason::NoGrant)
            }
            Err(reason) => (None, reason),
        }
    }

    /// Compute `(clock, clock_refusal)` for an actor turn entry or reply continuation without
    /// consuming a `core/Now@1` rate-limit token unless the guest reads the clock
    /// (`OP_NOTE_CLOCK_USED`), while honoring mid-await revocations and rate exhaustion.
    pub(crate) fn compute_entry_clock_for_turn(
        &mut self,
        actor_id: Option<u32>,
        _is_reply_resume: bool,
    ) -> (Option<(u64, i64)>, RefusalReason) {
        // Whether the guest read it, a trusted one says ([`OpRef::NoteClockUsed`]); with any other, giving it counts.
        let (clk, reason) = self.compute_entry_clock(!self.m.caps.trust_guest_telemetry);
        if let Some(aid) = actor_id
            && let Some(ga) = self.actor_by_idx_mut(aid)
        {
            ga.turn_clock_ok = clk.is_some();
        }
        (clk, reason)
    }

    /// Build the `Init` `Entry` for cold start or in-place restart/swap/reclaim (`Driver::start`).
    pub(crate) fn build_init_entry(&self) -> funga_stroma::v2_wire::Entry {
        let was_restarted = self.m.restarted_in_place.load(Ordering::Acquire);
        let (clock, clock_refusal) = self.compute_entry_clock(false);
        let budget = self.compute_wire_budget();
        let d = self.m.decl.read().clone();

        let mut granted_optional_exports = Vec::new();
        for e in d.exports() {
            if e.optional() && check_export_kind_allowed(&self.m.grants, &self.m.name, e.export(), e.shape()).is_ok() {
                granted_optional_exports.push((
                    e.export().to_string(),
                    e.key() == "*",
                    resolve_export_key(e.key(), &self.m.name),
                ));
            }
        }

        let mut ungranted_optional_needs = Vec::new();
        for n in d.derived_needs() {
            if !n.required()
                && n.pattern().is_none()
                && !matches!(n.dir(), "service" | "serve" | "publish" | "emit")
                && let Some(dir) = Dir::parse(n.dir())
            {
                let eff_kind = self.m.resolve_imported_kind(n.need());
                if !self.m.grants.has_any_key_grant(&self.m.name, &eff_kind, dir) {
                    ungranted_optional_needs.push((n.need().to_string(), true, Vec::new()));
                }
            }
        }

        let mut seeded_states = Vec::new();
        for core in self.m.sys.slots_owned_by_module(self.m.id) {
            if core.shape != "state" || core.is_gone() || core.is_family_managed() {
                continue;
            }
            if let Some(Erased::State(st_er)) = self.m.sys.erased(&core)
                && let Some((meta, bytes)) = st_er.latest()
            {
                seeded_states.push(SeededSlot {
                    kind: core.kind.to_string(),
                    private: core.visibility() == Visibility::Private,
                    key: core.key.clone(),
                    version: meta.version,
                    status: core.status(),
                    bytes: bytes.to_vec(),
                    owned_by_module: true,
                });
            }
        }

        let seeded_log_max_seq = self.m.sys.seeded_log_max_seqs_for_scope(self.m.scope);

        let mut initial_patterns = Vec::new();
        for n in d.derived_needs() {
            if let (Some(pat), Some(dir)) = (n.pattern(), Dir::parse(n.dir())) {
                let instances = self.compute_pattern_instances(pat, n.kind_tail(), n.shape(), dir);
                initial_patterns.push((
                    pat.to_string(),
                    n.kind_tail().to_string(),
                    n.dir().to_string(),
                    instances,
                ));
            }
        }

        let seeded_timers: Vec<String> = {
            self.m.forget_fired(|_| true);
            self.m.host_named_timers.lock().keys().cloned().collect()
        };
        let timer_sync = (!seeded_timers.is_empty()).then_some((seeded_timers, Vec::new()));

        funga_stroma::v2_wire::Entry {
            header: funga_stroma::v2_wire::EntryHeader {
                was_restarted,
                clock,
                clock_refusal,
                budget,
                slot_updates: Vec::new(),
                window_updates: Vec::new(),
                pattern_updates: Vec::new(),
                send_places: Vec::new(),
                timer_sync,
            },
            body: funga_stroma::v2_wire::EntryBody::Init(Box::new(InitEntry {
                module_name: self.m.name.clone(),
                granted_optional_exports,
                ungranted_optional_needs,
                seeded_states,
                seeded_log_max_seq,
                initial_patterns,
                seeded_families: Vec::new(),
            })),
        }
    }

    /// Compute sorted granted exporter instance names matching `<pattern>/<suffix_kind>`.
    pub(crate) fn compute_pattern_instances(
        &self,
        pattern: &str,
        suffix_kind: &str,
        _shape: &str,
        dir: Dir,
    ) -> Vec<String> {
        let mut out = BTreeSet::new();
        for inst in self
            .m
            .sys
            .matching_granted_instances(Some(&self.m.name), pattern, suffix_kind, dir.name())
        {
            if inst != self.m.name {
                out.insert(inst);
            }
        }
        for o in self.m.registry.all() {
            if o.id == self.m.id || !funga_stroma_wire::matches_instance_pattern(pattern, &o.name) {
                continue;
            }
            let concrete_kind = format!("{}/{suffix_kind}", o.name);
            let declared_export = o.decl.read().exports().iter().any(|e| e.export() == concrete_kind);
            if declared_export && self.m.grants.has_any_key_grant(&self.m.name, &concrete_kind, dir) {
                out.insert(o.name.clone());
            }
        }
        out.into_iter().collect()
    }

    /// Evaluate a registered `WindowReg` (`Window<S>` / `OptWindow<S>`), returning `Some(WindowUpdate)`
    /// iff the window's grant state, family change sequence, or cursor spec changed since last push.
    pub(crate) fn eval_window_update(&mut self, wid: u32, force: bool) -> Option<WindowUpdate> {
        let reg = self.windows.get(&wid)?.clone();
        self.try_rebind_family(reg.fh);
        let reach = self.window_family(&reg);
        let granted = !matches!(reach, WindowFamily::Refused);
        if !granted {
            if !force && reg.last_granted == Some(false) {
                return None;
            }
            if let Some(r) = self.windows.get_mut(&wid) {
                r.last_granted = Some(false);
                r.seen_seq = 0;
                r.last_fp = 0;
            }
            return Some(WindowUpdate {
                window_id: wid,
                granted: false,
                total_len: 0,
                change_seq: 0,
                rows: Vec::new(),
            });
        }

        let (cut, cur_spec_ver) = if reg.mode == WINDOW_MODE_AROUND {
            let spec_pair = self
                .handle(reg.spec_slot_handle)
                .and_then(|hd| self.m.look_handle(hd, Dir::Read))
                .and_then(|o| o.state().and_then(|s| s.latest()));
            let ver = spec_pair.as_ref().map_or(0, |(meta, _)| meta.version);
            let spec = spec_pair
                .and_then(|(_, spec_bytes)| RawWindowSpec::from_bytes(&spec_bytes).ok())
                .unwrap_or_default();
            let limit = spec.limit.min(reg.limit) as usize;
            (spec.into_cut(limit), ver)
        } else {
            let spec = RawWindowSpec {
                mode: reg.mode,
                range: reg.range.clone(),
                ..Default::default()
            };
            (spec.into_cut(reg.limit as usize), 0)
        };

        let WindowFamily::There(fam, may) = reach else {
            if let Some(r) = self.windows.get_mut(&wid) {
                r.range_sub = None;
                r.seen_sub_ver = u64::MAX;
            }
            if !force && reg.last_granted == Some(true) && reg.seen_seq == 0 && reg.seen_spec_ver == cur_spec_ver {
                return None;
            }
            if let Some(r) = self.windows.get_mut(&wid) {
                r.last_granted = Some(true);
                r.seen_seq = 0;
                r.seen_spec_ver = cur_spec_ver;
            }
            return Some(WindowUpdate {
                window_id: wid,
                granted: true,
                total_len: 0,
                change_seq: 0,
                rows: Vec::new(),
            });
        };

        let (range_sub, just_created_sub) = match &reg.range_sub {
            Some(s) if s.family_id() == fam.id => (s.clone(), false),
            _ => {
                let s = Arc::new(fam.subscribe_range());
                if let Some(r) = self.windows.get_mut(&wid) {
                    r.range_sub = Some(s.clone());
                    r.seen_sub_ver = u64::MAX;
                }
                (s, true)
            }
        };
        let sub_ver = range_sub.notify().version();
        let cur_seq = if may.all() {
            fam.current_change_seq()
        } else {
            self.told(&fam, &may).changes
        };
        let now_ns = self.m.sys.rt.now().0;
        if reg.again_at.is_some_and(|t| now_ns < t) {
            return None;
        }
        if reg.again_at.is_some()
            && let Some(r) = self.windows.get_mut(&wid)
        {
            r.again_at = None;
            r.tries += 1;
        }
        if !force
            && !just_created_sub
            && reg.again_at.is_none()
            && may.all()
            && reg.last_granted == Some(true)
            && reg.seen_sub_ver == sub_ver
            && reg.seen_spec_ver == cur_spec_ver
        {
            return None;
        }

        // No more than the module has room for is copied.
        let room = self.remaining_budget_bytes().max(0) as usize;
        let mut bytes = 0usize;
        let mut read_core_bytes = |core: &Arc<SlotCore>| -> Option<Vec<u8>> {
            if core.is_gone() || bytes > room || !may.sees(&core.key, Some(core)) {
                return None;
            }
            let mut copy = |b: Bytes| {
                bytes = bytes.saturating_add(core.key.len()).saturating_add(b.len());
                (bytes <= room).then(|| b.to_vec())
            };
            if let Some(cell) = core
                .chan
                .downcast_ref::<Arc<funga_stroma_core::chan::state::ByteSnapCell>>()
            {
                cell.latest().and_then(|(_, b)| copy(b))
            } else if let Some(Erased::State(st)) = self.m.sys.erased(core) {
                st.latest().and_then(|(_, b)| copy(b))
            } else {
                None
            }
        };

        let _rg = self.m.sys.commit_read_guard();
        let (total_len, rows, interest) = {
            let idx = fam.keys.lock();
            let total_len = if may.all() {
                idx.len() as u32
            } else {
                let seen = idx.iter().filter(|(kb, c)| !c.is_gone() && may.sees(kb, Some(c)));
                seen.count() as u32
            };
            let (rows, interest) = cut.select(&idx, |_, core| read_core_bytes(core));
            (total_len, rows, interest)
        };
        range_sub.set_range(interest);
        drop(_rg);

        let mut fp: u64 = 0xcbf2_9ce4_8422_2325 ^ u64::from(total_len);
        for (kb, vb) in &rows {
            for &b in kb.iter().chain(vb.iter()) {
                fp ^= u64::from(b);
                fp = fp.wrapping_mul(0x0100_0000_01b3);
            }
        }

        let unchanged = !force && reg.last_granted == Some(true) && reg.last_fp == fp;
        if !unchanged {
            let mut hold = None;
            let keys: Vec<&[u8]> = rows.iter().map(|(kb, _)| kb.as_slice()).collect();
            // The memory first: what is not given is not counted as read.
            match Charge::take(&self.m, bytes as i64).filter(|_| bytes <= room) {
                Some(c) => match may.admit(&keys) {
                    Ok(()) => self.entry_charges.push(c),
                    Err(h) => hold = Some(h.again_at_ns),
                },
                None => {
                    self.m.account.inc_refused();
                    self.m.note_error(format!(
                        "the rows of the window over `{}` do not fit into memory",
                        reg.kind
                    ));
                    hold = Some(None);
                }
            }
            if let Some(again_at) = hold {
                self.hold_window(wid, again_at);
                return None;
            }
        }
        if let Some(r) = self.windows.get_mut(&wid) {
            r.last_granted = Some(true);
            r.seen_seq = cur_seq;
            r.seen_spec_ver = cur_spec_ver;
            r.seen_sub_ver = sub_ver;
            r.last_fp = fp;
        }
        if unchanged {
            return None;
        }
        self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
        Some(WindowUpdate {
            window_id: wid,
            granted: true,
            total_len,
            change_seq: cur_seq,
            rows,
        })
    }

    /// The window keeps the rows it has. Its handlers run again when the newer ones may be read.
    fn hold_window(&mut self, wid: u32, again_at: Option<u64>) {
        let Some(r) = self.windows.get_mut(&wid) else {
            return;
        };
        r.again_at = again_at;
        // Looked at again also if nothing changes until then.
        r.seen_sub_ver = u64::MAX;
        if let Some(at) = again_at {
            let of_window = |ga: &GActor| {
                ga.windows.iter().any(|&(w, _)| w == wid)
                    || match &ga.trig {
                        Trig::MultiState(ws) => ws
                            .iter()
                            .any(|w| matches!(w, WatchTrig::Window { window_id, .. } if *window_id == wid)),
                        Trig::Group { members, .. } => members
                            .iter()
                            .any(|w| matches!(w, GroupMemberTrig::Window { window_id, .. } if *window_id == wid)),
                        _ => false,
                    }
            };
            let actors = self.actors.values().filter(|ga| ga.alive && of_window(ga));
            self.m.wake_actors_at(at, wid, actors.map(|ga| ga.idx));
        }
    }

    /// The family of a window, if the module may read from it now.
    fn window_family(&self, reg: &WindowReg) -> WindowFamily {
        let there = if reg.fh != 0 {
            self.family_handle(reg.fh).map(FamilyHandle::watch)
        } else if self.m.looks_at_family(&reg.kind, &reg.ns, Dir::Read) {
            match self.m.sys.lookup_family_scoped(&reg.kind, &reg.ns) {
                Some(_) => self.m.hold_named_family(&reg.kind, &reg.ns, Dir::Read),
                None => return WindowFamily::Absent,
            }
        } else {
            None
        };
        match there.and_then(|f| self.m.look_watched(&f, Dir::Read)) {
            Some((fam, may)) => WindowFamily::There(fam, may),
            None => WindowFamily::Refused,
        }
    }

    pub(crate) fn peek_window_fingerprint(&self, wid: u32) -> u64 {
        let Some(reg) = self.windows.get(&wid) else {
            return 0;
        };
        let (fam_id, rows_ver, all) = match self.window_family(reg) {
            WindowFamily::Refused => return 0xdead_0000_0000_0000,
            WindowFamily::Absent => (0, 0, false),
            // Who may see every row runs again when any changes, and who may see some when one of these does.
            WindowFamily::There(fam, may) if may.all() => {
                let sub = reg.range_sub.as_ref().filter(|s| s.family_id() == fam.id);
                (fam.id, sub.map_or(0, |s| s.notify().version()), true)
            }
            WindowFamily::There(fam, may) => (fam.id, may.versions(&fam), false),
        };
        let spec_ver = if reg.mode == WINDOW_MODE_AROUND {
            self.look_wid(reg.spec_slot_handle, Dir::Read)
                .and_then(|spec| spec.state()?.meta().map(|m| m.version))
                .unwrap_or(0)
        } else {
            0
        };
        let due = reg.again_at.is_some_and(|t| self.m.sys.rt.now().0 >= t);
        let tries = reg.tries + u64::from(due);
        let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ 1;
        for word in [fam_id, rows_ver, u64::from(all), spec_ver, tries] {
            h ^= word;
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        if h == u64::MAX { h ^ 1 } else { h }
    }

    pub(crate) fn peek_pattern_instances(&self, pid: u32) -> Vec<String> {
        let Some(reg) = self.patterns.get(&pid) else {
            return Vec::new();
        };
        let shape_str = match reg.shape {
            SHAPE_STATE => "state",
            SHAPE_EVENT => "event",
            SHAPE_REQUEST => "request",
            _ => "family",
        };
        self.compute_pattern_instances(&reg.pattern, &reg.suffix_kind, shape_str, reg.dir)
    }

    pub(crate) fn eval_pattern_update(&mut self, pid: u32, force: bool) -> Option<PatternUpdate> {
        let reg = self.patterns.get(&pid)?.clone();
        let shape_str = match reg.shape {
            SHAPE_STATE => "state",
            SHAPE_EVENT => "event",
            SHAPE_REQUEST => "request",
            _ => "family",
        };
        let instances = self.compute_pattern_instances(&reg.pattern, &reg.suffix_kind, shape_str, reg.dir);
        if !force && reg.last_instances.as_ref() == Some(&instances) {
            return None;
        }
        if let Some(r) = self.patterns.get_mut(&pid) {
            r.last_instances = Some(instances.clone());
        }
        Some(PatternUpdate {
            pattern_id: pid,
            instances,
        })
    }

    /// Reserve active-turn send places for `actor_id` under the `25%`/`50%` sender-share limits
    /// with adaptive window `q >= 4`.
    pub(crate) fn reserve_entry_send_places(&mut self, actor_id: Option<u32>) -> Vec<(u32, u32)> {
        let mut out = Vec::new();
        if let Some(aid) = actor_id {
            let target_ids: Vec<(u32, u32, u64)> = match self.actor_by_idx(aid) {
                Some(ga) if ga.alive => {
                    if ga.declared_targets.is_empty() {
                        Vec::new()
                    } else {
                        let sender = ga.rec.id;
                        ga.declared_targets.iter().map(|(&wid, w)| (wid, w.q, sender)).collect()
                    }
                }
                _ => Vec::new(),
            };
            for (wid, q, sender) in target_ids {
                let _ = self.try_rebind_handle(wid);
                let target = self.handle(wid).and_then(|hd| self.m.look_handle(hd, Dir::Call));
                let held = target.filter(|t| !t.core().is_gone()).and_then(|t| {
                    let req = t.req()?.clone();
                    let left = req.reserve_places(sender, q as usize).unwrap_or(0) as u32;
                    Some(Places {
                        req,
                        slot: t.core().id,
                        sender,
                        left,
                    })
                });
                let granted = held.as_ref().map_or(0, |p| p.left);
                if let Some(ga) = self.actor_by_idx_mut(aid)
                    && let Some(win) = ga.declared_targets.get_mut(&wid)
                {
                    win.granted = granted;
                    win.places = held;
                    win.used_this_entry = 0;
                    win.saw_send_full = false;
                }
                out.push((wid, granted));
            }
        }
        out
    }

    /// Release unused active-turn send places across every actor on `HostState` and adapt `q` so
    /// idle or sleeping modules hold no reserved places.
    pub(crate) fn release_entry_send_places(&mut self, adapt: bool) {
        let mut cap_queries: Vec<(u32, u32)> = Vec::new();
        for ga in self.actors.values_mut() {
            for (&wid, win) in &mut ga.declared_targets {
                win.places = None;
                if adapt && (win.granted > 0 || win.saw_send_full) {
                    cap_queries.push((ga.idx, wid));
                }
            }
        }
        if adapt {
            for (aid, wid) in cap_queries {
                let sender_cap = self.handle(wid).map_or(16, Handle::max_places);
                if let Some(ga) = self.actor_by_idx_mut(aid)
                    && let Some(win) = ga.declared_targets.get_mut(&wid)
                {
                    if (win.used_this_entry == win.granted && win.granted == win.q && win.q > 0) || win.saw_send_full {
                        win.q = win.q.saturating_mul(2).min(sender_cap).max(4);
                    } else if win.used_this_entry < win.q {
                        win.q = win.used_this_entry.max((win.q.saturating_mul(3)) / 4).max(4);
                    }
                }
            }
        }
        for ga in self.actors.values_mut() {
            for win in ga.declared_targets.values_mut() {
                win.granted = 0;
                win.used_this_entry = 0;
                win.saw_send_full = false;
            }
        }
    }

    /// Collect dirty or re-sync `Read<S>` / `StateSlot<S>` updates needed before entering WASM.
    ///
    /// Fast path: when `dirty_resync_handles` is empty, `grants.version` is unchanged, and
    /// `imported_state_handles` is empty, avoids handle-table scans and lock acquisitions.
    pub(crate) fn collect_dirty_slot_updates(&mut self) -> Vec<SlotUpdate> {
        let mut updates = Vec::new();
        let counted = std::mem::take(&mut self.entry_counted);
        // Whether this value goes to the module now. It was counted, if it is why the handler runs.
        let give = |st: &HostState, wid: u32, hd: &Handle| -> Option<(u64, Bytes)> {
            let open = if hd.declared() || counted.contains(&wid) {
                st.m.look_handle(hd, Dir::Read)
            } else {
                st.m.ask_handle(hd, Dir::Read).ok()
            }?;
            let (meta, bytes) = open.state()?.latest()?;
            if !hd.declared() {
                if st.m.budget.check(&st.m, bytes.len() as i64).is_err() {
                    st.m.account.inc_refused();
                    return None;
                }
                st.m.boundary.dep_sends.fetch_add(1, Ordering::Relaxed);
            }
            Some((meta.version, bytes))
        };
        if !self.dirty_resync_handles.is_empty() {
            let resync: Vec<u32> = std::mem::take(&mut self.dirty_resync_handles).into_iter().collect();
            for wid in resync {
                let _ = self.try_rebind_handle(wid);
                let Some(hd) = self.handle(wid).cloned() else {
                    continue;
                };
                let sver = hd.status_ver();
                if self.m.look_handle(&hd, shape_dir(hd.shape)).is_none() {
                    let was_revoked =
                        self.m
                            .grants
                            .was_revoked_key(&self.m.name, &hd.kind, hd.key(), shape_dir(hd.shape));
                    if let Some(hmut) = self.handle_mut(wid) {
                        hmut.last_pushed_granted = false;
                        hmut.last_pushed_revoked = was_revoked;
                        hmut.last_pushed_ver = 0;
                        hmut.last_pushed_status_ver = sver;
                    }
                    updates.push(SlotUpdate::StatusOnly {
                        handle: wid,
                        revoked: was_revoked,
                        status: Status::WaitingForPermission(vec![hd.declared_kind]),
                    });
                    continue;
                }
                if !hd.is_state() {
                    continue;
                }
                let has_value = hd.version().is_some();
                let value = give(self, wid, &hd);
                if value.is_none() && has_value {
                    // Not now: with a later entry, for its version was not pushed.
                    continue;
                }
                if let Some(hmut) = self.handle_mut(wid) {
                    hmut.last_pushed_status_ver = sver;
                    hmut.last_pushed_granted = true;
                    hmut.last_pushed_revoked = false;
                    if let Some((version, _)) = &value {
                        hmut.last_pushed_ver = *version;
                    }
                }
                updates.push(match value {
                    Some((version, bytes)) => SlotUpdate::Value {
                        handle: wid,
                        version,
                        status: hd.status(),
                        bytes: bytes.to_vec(),
                    },
                    None => SlotUpdate::StatusOnly {
                        handle: wid,
                        revoked: false,
                        status: hd.status(),
                    },
                });
            }
        }

        let cur_gv = self.m.grants.version.load(Ordering::Acquire);
        let grants_changed = cur_gv != self.seen_grants_ver;
        let any_status_changed = !grants_changed
            && self.imported_handles.iter().any(|&wid| {
                self.handle(wid)
                    .is_some_and(|hd| !hd.is_inert() && (hd.status_ver() != hd.last_pushed_status_ver || hd.is_gone()))
            });
        if !grants_changed && !any_status_changed {
            if self.imported_state_handles.is_empty() {
                return updates;
            }
            let mut skips = 0u64;
            let mut needs_slow_scan = false;
            for &wid in &self.imported_state_handles {
                let Some(hd) = self.handle(wid) else {
                    continue;
                };
                if hd.declared() || hd.is_inert() {
                    continue;
                }
                if hd.is_gone() {
                    needs_slow_scan = true;
                    break;
                }
                if !hd.last_pushed_granted || hd.last_pushed_revoked {
                    continue;
                }
                if let Some(ver) = hd.version() {
                    if ver != hd.last_pushed_ver {
                        needs_slow_scan = true;
                        break;
                    }
                    skips = skips.saturating_add(1);
                }
            }
            if !needs_slow_scan {
                if skips > 0 {
                    self.m.boundary.dep_skips.fetch_add(skips, Ordering::Relaxed);
                }
                return updates;
            }
        }
        self.seen_grants_ver = cur_gv;

        let scan_list: Vec<u32> = if grants_changed || any_status_changed {
            self.imported_handles.clone()
        } else {
            self.imported_state_handles.clone()
        };

        for wid in scan_list {
            let _ = self.try_rebind_handle(wid);
            let Some(hd) = self.handle(wid).cloned() else {
                continue;
            };
            if hd.declared() {
                continue;
            }
            let dir = shape_dir(hd.shape);
            let sver = hd.status_ver();
            if self.m.look_handle(&hd, dir).is_none() {
                let was_revoked = self.m.grants.was_revoked_key(&self.m.name, &hd.kind, hd.key(), dir);
                if (was_revoked && !hd.last_pushed_revoked) || hd.last_pushed_granted {
                    if let Some(hmut) = self.handle_mut(wid) {
                        hmut.last_pushed_granted = false;
                        hmut.last_pushed_revoked = was_revoked;
                        hmut.last_pushed_ver = 0;
                        hmut.last_pushed_status_ver = sver;
                    }
                    updates.push(SlotUpdate::StatusOnly {
                        handle: wid,
                        revoked: was_revoked,
                        status: Status::WaitingForPermission(vec![hd.declared_kind.clone()]),
                    });
                }
                continue;
            }
            let mut pushed_status = false;
            if !hd.last_pushed_granted || hd.last_pushed_revoked {
                if let Some(hmut) = self.handle_mut(wid) {
                    hmut.last_pushed_granted = true;
                    hmut.last_pushed_revoked = false;
                    hmut.last_pushed_status_ver = sver;
                }
                let state_has_val = hd.shape == "state" && !hd.is_gone() && hd.version().is_some();
                if !state_has_val {
                    pushed_status = true;
                    updates.push(SlotUpdate::StatusOnly {
                        handle: wid,
                        revoked: false,
                        status: hd.status(),
                    });
                }
            }
            if hd.shape == "state"
                && !hd.is_gone()
                && let Some(ver) = hd.version()
            {
                if ver != hd.last_pushed_ver {
                    if let Some((version, bytes)) = give(self, wid, &hd) {
                        if let Some(hmut) = self.handle_mut(wid) {
                            hmut.last_pushed_ver = version;
                            hmut.last_pushed_status_ver = sver;
                        }
                        updates.push(SlotUpdate::Value {
                            handle: wid,
                            version,
                            status: hd.status(),
                            bytes: bytes.to_vec(),
                        });
                        continue;
                    }
                } else {
                    self.m.boundary.dep_skips.fetch_add(1, Ordering::Relaxed);
                }
            }
            if !pushed_status && sver != hd.last_pushed_status_ver {
                if let Some(hmut) = self.handle_mut(wid) {
                    hmut.last_pushed_status_ver = sver;
                    if hd.is_gone() {
                        hmut.last_pushed_ver = 0;
                    }
                }
                updates.push(SlotUpdate::StatusOnly {
                    handle: wid,
                    revoked: false,
                    status: hd.status(),
                });
            }
        }

        if grants_changed {
            let fhs: Vec<u32> = self.family_handles.keys().copied().collect();
            for fh in fhs {
                self.try_rebind_family(fh);
                if let Some(fe) = self.family_handle(fh).cloned()
                    && !fe.writable
                {
                    let has_grant = !fe.inert && self.m.looks_at_family(fe.kind(), fe.ns(), fe.dir());
                    updates.push(SlotUpdate::StatusOnly {
                        handle: fh | 0x8000_0000,
                        revoked: !has_grant,
                        status: if has_grant {
                            Status::Ready
                        } else {
                            Status::WaitingForPermission(vec![fe.declared_kind])
                        },
                    });
                }
            }
        }
        updates
    }

    /// Rebind an imported handle if its exported slot was recreated under the same name, or if the module may reach it now and
    /// could not when it opened the handle.
    pub(crate) fn try_rebind_handle(&mut self, wid: u32) -> bool {
        let Some(hd) = self.handle(wid) else {
            return false;
        };
        if hd.declared() || !hd.is_gone() {
            return false;
        }
        let core = if hd.is_inert() {
            if !self
                .m
                .looks(&Place::named(&hd.kind, hd.ns(), hd.key()), shape_dir(hd.shape))
            {
                return false;
            }
            let hd = hd.clone();
            match self.import_slot(&hd.kind, hd.ns(), hd.shape, hd.key(), hd.shape_fp) {
                Ok(core) => core,
                Err(_) => return false,
            }
        } else {
            match self.m.sys.lookup_ns(&hd.kind, hd.ns(), hd.key()) {
                Some(core)
                    if core.id != hd.id()
                        && !core.is_gone()
                        && core.shape == hd.shape
                        && core.visibility() == Visibility::Exported =>
                {
                    core
                }
                _ => return false,
            }
        };
        let m = self.m.clone();
        self.handle_mut(wid).is_some_and(|hd| hd.rebind(&m, core).is_ok())
    }

    /// The family of a handle that was opened before the module was permitted to reach it.
    pub(crate) fn try_rebind_family(&mut self, fh: u32) {
        let Some(fe) = self.family_handle(fh) else {
            return;
        };
        if !fe.inert || !self.m.looks_at_family(fe.kind(), fe.ns(), fe.dir()) {
            return;
        }
        let Ok(fam) = self.m.sys.hold_family_fp(fe.kind(), fe.ns(), fe.shape_fp, self.m.scope) else {
            return;
        };
        if let Some(fe) = self.family_handles.get_mut(&fh) {
            fe.rebind(fam);
        }
    }

    /// The slot that the module names, which it may reach. If nobody made it yet, a place that waits for its owner.
    fn import_slot(
        &mut self,
        kind: &str,
        ns: &[u8],
        shape: &str,
        key: &[u8],
        shape_fp: u64,
    ) -> Result<Arc<SlotCore>, CallError> {
        let (core, created) = self
            .m
            .sys
            .dyn_slot_ns_fp(
                kind,
                ns,
                shape,
                key,
                shape_fp,
                self.m.scope,
                Visibility::Exported,
                false,
                true,
            )
            .map_err(|msg| {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                if msg.contains("shape fingerprint mismatch") {
                    let dir = shape_dir(shape).name();
                    CallError::Refused(Refusal::new(kind, dir, RefusalReason::ShapeFingerprintMismatch, msg))
                } else {
                    CallError::Failed(msg)
                }
            })?;
        if created {
            let sc = slot_alloc_cost(kind.len(), ns.len(), key.len());
            if self.reserve(sc).is_err() {
                self.m.account.inc_refused();
                self.m.sys.remove_slot(&core, "budget exceeded");
                return Err(CallError::OutOfMemory);
            }
            self.m.slot_charged.lock().insert(core.id, sc);
        }
        if !self.m.owns(&core) {
            core.read_by(self.m.scope);
        }
        Ok(core)
    }

    /// Asks the gate about the slot behind a handle, for a use now.
    pub(crate) fn ask_wid(&mut self, wid: u32, dir: Dir) -> Result<Open, CallError> {
        let _ = self.try_rebind_handle(wid);
        let Some(hd) = self.handle(wid) else {
            return Err(CallError::InvalidHandle);
        };
        let open = self.m.ask_handle(hd, dir).map_err(CallError::Refused)?;
        if dir == Dir::Read {
            self.entry_counted.insert(wid);
        }
        Ok(open)
    }

    /// The slot behind a handle that was asked about in this batch already.
    fn look_wid(&self, wid: u32, dir: Dir) -> Option<Open> {
        self.m.look_handle(self.handle(wid)?, dir)
    }
    pub(crate) fn refresh_waiting_call_state(&self) {
        let mut earliest: Option<(u64, &str)> = None;
        for entry in self.outbound.values() {
            if let OutEntry::Call {
                started_ns,
                target_kind,
                ..
            } = entry
                && earliest.is_none_or(|(ts, _)| *started_ns < ts)
            {
                earliest = Some((*started_ns, target_kind.as_str()));
            }
        }
        match earliest {
            Some((ts, tk)) => {
                self.m.call_begins(&self.m.health.outbound_call_since_ns, ts);
                *self.m.health.waiting_on_call.lock() = Some(format!("call:{tk}"));
            }
            None => {
                self.m.health.outbound_call_since_ns.store(0, Ordering::Relaxed);
                *self.m.health.waiting_on_call.lock() = None;
            }
        }
    }

    pub(crate) fn async_reply_payload_charge(reply: &AsyncReply) -> i64 {
        match reply {
            AsyncReply::Call { status, payload, .. } => {
                if *status == REPLY_STATUS_OK || *status == REPLY_STATUS_ONEWAY_OK {
                    payload.capacity() as i64
                } else {
                    0
                }
            }
            AsyncReply::FamilyRead { body, .. } => match body {
                FamilyReadReplyBody::Len(_)
                | FamilyReadReplyBody::Get(Err(_))
                | FamilyReadReplyBody::Get(Ok(None))
                | FamilyReadReplyBody::Range(Err(_))
                | FamilyReadReplyBody::ChangesSince(Err(_)) => 0,
                FamilyReadReplyBody::Get(Ok(Some(v))) => v.capacity() as i64,
                FamilyReadReplyBody::Range(Ok(rows)) => rows
                    .iter()
                    .map(|(k, v)| (k.capacity() + v.as_ref().map_or(0, Vec::capacity) + 16) as i64)
                    .sum(),
                FamilyReadReplyBody::ChangesSince(Ok((_, _, deltas))) => deltas
                    .iter()
                    .map(|(k, v)| (k.capacity() + v.as_ref().map_or(0, Vec::capacity) + 16) as i64)
                    .sum(),
            },
        }
    }

    pub(crate) fn insert_immediate_reply(&mut self, call_id: u64, owner_actor: Option<u32>, mut reply: AsyncReply) {
        let mut charge = Self::async_reply_payload_charge(&reply);
        if charge > 0 && self.m.budget.reserve(&self.m, charge).is_err() {
            self.m.account.inc_refused();
            charge = 0;
            reply = match reply {
                AsyncReply::Call { call_id, .. } => AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::OutOfMemory.to_bytes(),
                },
                AsyncReply::FamilyRead { call_id, body } => AsyncReply::FamilyRead {
                    call_id,
                    body: match body {
                        FamilyReadReplyBody::Len(_) => FamilyReadReplyBody::Len(Err(CallError::OutOfMemory)),
                        FamilyReadReplyBody::Get(_) => FamilyReadReplyBody::Get(Err(CallError::OutOfMemory)),
                        FamilyReadReplyBody::Range(_) => FamilyReadReplyBody::Range(Err(CallError::OutOfMemory)),
                        FamilyReadReplyBody::ChangesSince(_) => {
                            FamilyReadReplyBody::ChangesSince(Err(CallError::OutOfMemory))
                        }
                    },
                },
            };
        }
        self.outbound.insert(
            call_id,
            OutEntry::Immediate {
                reply,
                owner_actor,
                charge,
            },
        );
        self.m.dirty.mark(crate::module::REPLIES);
    }

    pub(crate) fn take_outbound_transfer_charge(&mut self, id: u64) -> Option<(OutEntry, i64)> {
        let entry = self.outbound.remove(&id)?;
        let ch = entry.charge();
        if let OutEntry::Call { started_ns, .. } = &entry
            && *started_ns != 0
        {
            let now = self.m.sys.rt.now().0;
            self.m
                .health
                .total_outbound_call_ns
                .fetch_add(now.saturating_sub(*started_ns), Ordering::Relaxed);
        }
        self.refresh_waiting_call_state();
        Some((entry, ch))
    }

    pub(crate) fn remove_outbound(&mut self, id: u64) -> Option<OutEntry> {
        let entry = self.outbound.remove(&id)?;
        let ch = entry.charge();
        if ch > 0 {
            self.m.budget.release(&self.m, ch);
        }
        if let OutEntry::Call { started_ns, .. } = &entry
            && *started_ns != 0
        {
            let now = self.m.sys.rt.now().0;
            self.m
                .health
                .total_outbound_call_ns
                .fetch_add(now.saturating_sub(*started_ns), Ordering::Relaxed);
        }
        self.refresh_waiting_call_state();
        Some(entry)
    }

    pub(crate) fn clear_outbound(&mut self) {
        for (_, holder) in self.host_timer_holders.drain(..) {
            *holder.lock() = None;
        }
        let now = self.m.sys.rt.now().0;
        let mut total = 0i64;
        let mut wait_ns = 0u64;
        for (_, entry) in self.outbound.drain() {
            total += entry.charge();
            if let OutEntry::Call { started_ns, .. } = &entry
                && *started_ns != 0
            {
                wait_ns = wait_ns.saturating_add(now.saturating_sub(*started_ns));
            }
        }
        if wait_ns > 0 {
            self.m
                .health
                .total_outbound_call_ns
                .fetch_add(wait_ns, Ordering::Relaxed);
        }
        self.m.health.outbound_call_since_ns.store(0, Ordering::Relaxed);
        *self.m.health.waiting_on_call.lock() = None;
        if total > 0 {
            self.m.budget.release(&self.m, total);
        }
    }

    pub(crate) fn abort_pending_turn(&mut self, actor_id: u32) {
        #[cfg(feature = "faults")]
        self.full_targets.remove(&actor_id);
        let Some(pt) = self.pending_turns.remove(&actor_id) else {
            return;
        };
        self.abort_pending_turn_value(actor_id, pt);
    }

    fn abort_pending_turn_value(&mut self, actor_id: u32, pt: PendingTurn) {
        if pt.suspended_count > 0 {
            let dec = pt.suspended_count;
            let _ = self
                .m
                .health
                .staged_suspensions
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(dec)));
            if let Some(ga) = self.actor_by_idx(actor_id) {
                let _ = ga
                    .rec
                    .health
                    .staged_suspensions
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(dec)));
            }
        }
        for &wid in &pt.state_handles_touched {
            self.dirty_resync_handles.insert(wid);
        }
        let timer_charges: i64 = pt.named_timer_ops.iter().map(PendingNamedTimerOp::charge).sum();
        let rel = pt.base_charge + pt.staged_bytes + timer_charges;
        drop(pt);
        if rel > 0 {
            self.m.budget.release(&self.m, rel);
        }
    }

    pub(crate) fn abort_all_txns(&mut self) {
        let actor_ids: Vec<u32> = self.pending_turns.keys().copied().collect();
        for aid in actor_ids {
            self.abort_pending_turn(aid);
        }
        self.release_entry_send_places(false);
    }

    pub(crate) fn abort_init_turn(&mut self) {
        self.abort_all_txns();
    }

    pub(crate) fn commit_init_turn(&mut self) -> Result<(), CallError> {
        let mut init_aids: Vec<u32> = self.pending_turns.keys().copied().collect();
        init_aids.sort_unstable();
        for &aid in &init_aids {
            self.ask_staged_writes(aid)?;
        }
        for aid in init_aids {
            let touched = self
                .pending_turns
                .get(&aid)
                .map(|pt| pt.state_handles_touched.clone())
                .unwrap_or_default();
            self.commit_pending_turn(aid);
            for wid in touched {
                if let Some(open) = self.look_wid(wid, Dir::Publish)
                    && matches!(open.core().status(), Status::Empty | Status::Starting)
                {
                    open.core().set_status(Status::Ready);
                }
            }
        }
        Ok(())
    }

    /// Give the answer to a request, if the module may still serve it.
    pub(crate) fn answer(&self, p: PendingReply, res: Result<ReplyBody, CallError>) {
        let res = match (res, p.trigger_core()) {
            (Ok(body), Some(core)) => self.m.still(&Later::Slot(core.clone(), Dir::Serve)).map(|()| body),
            (res, _) => res,
        };
        p.finish(res);
    }

    fn commit_pending_turn(&mut self, actor_id: u32) {
        let Some(pt) = self.pending_turns.remove(&actor_id) else {
            return;
        };
        self.commit_pending_turn_value(actor_id, pt);
    }

    fn commit_pending_turn_value(&mut self, actor_id: u32, pt: PendingTurn) {
        if pt.suspended_count > 0 {
            let dec = pt.suspended_count;
            let _ = self
                .m
                .health
                .staged_suspensions
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(dec)));
            if let Some(ga) = self.actor_by_idx(actor_id) {
                let _ = ga
                    .rec
                    .health
                    .staged_suspensions
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(dec)));
            }
        }
        let mut net_steady_delta = 0i64;
        if !pt.family_ops.is_empty() {
            let mut fc = self.m.family_charged.lock();
            for (fam_id, (_, ops)) in pt.family_ops {
                let bucket = fc.entry(fam_id).or_default();
                for (kb, op) in ops {
                    let prev = bucket.get::<[u8]>(&kb).copied().unwrap_or(0);
                    let next = match op.row {
                        Some((_, cost_val)) => {
                            bucket.insert(kb, cost_val);
                            cost_val
                        }
                        None => {
                            bucket.remove::<[u8]>(&kb);
                            0
                        }
                    };
                    net_steady_delta += next - prev;
                }
            }
        }
        if !pt.state_ops.is_empty() {
            let mut pc = self.m.published_charged.lock();
            for (sid, (next, _)) in pt.state_ops {
                let prev = pc.insert(sid, next).unwrap_or(0);
                net_steady_delta += next - prev;
            }
        }
        let _mod_ns = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        self.m.sys.commit_txn(pt.txn);
        if !pt.declarations.is_empty() {
            self.m.sys.publish_module_owners(self.m.scope, pt.declarations);
        }
        // Each staged value was reserved in full, so there is always something over.
        let over = pt.base_charge + pt.staged_bytes - net_steady_delta;
        self.m.budget.release(&self.m, over);
        for top in pt.named_timer_ops {
            match top {
                PendingNamedTimerOp::Arm {
                    key,
                    delay_ms,
                    target,
                    sender_actor,
                    msg,
                    charge,
                } => {
                    if let Err(e) = self.m.still(&target).and_then(|()| self.m.still(&Later::Clock)) {
                        self.m.budget.release(&self.m, charge);
                        let what = format!("timer `{}`", cut(&key, MAX_ACTOR_NAME_LEN));
                        self.m
                            .sys
                            .record_commit_send_failure(sender_actor, self.m.id, &what, &e);
                        continue;
                    }
                    let deadline = self.m.sys.rt.now().add(Duration::from_millis(delay_ms));
                    let what = format!("timer `{}`", cut(&key, MAX_ACTOR_NAME_LEN));
                    if let Err(e) = self
                        .m
                        .arm_host_named_timer(key, deadline, target, sender_actor, msg, charge)
                    {
                        self.m
                            .sys
                            .record_commit_send_failure(sender_actor, self.m.id, &what, &e);
                    }
                }
                PendingNamedTimerOp::Cancel { key, charge } => {
                    self.m.budget.release(&self.m, charge);
                    let _ = self.m.cancel_host_named_timer(&key);
                }
            }
        }
    }

    pub(crate) fn clear_call_slot_wait(&self) {
        let since = self.m.health.queued_call_since_ns.swap(0, Ordering::Relaxed);
        if since != 0 {
            let now = self.m.sys.rt.now().0;
            self.m
                .health
                .total_call_slot_wait_ns
                .fetch_add(now.saturating_sub(since), Ordering::Relaxed);
        }
    }

    pub(crate) fn release_all(&mut self) {
        self.abort_all_txns();
        self.forget_told();
        let inst_slots: i64 = self.inst_slot_charged.drain().map(|(_, n)| n).sum();
        let handles = std::mem::replace(&mut self.handle_bytes, 0);
        let fam_handles = std::mem::replace(&mut self.family_handle_bytes, 0);
        let pats = std::mem::replace(&mut self.pattern_bytes, 0);
        let wins = std::mem::replace(&mut self.window_bytes, 0);
        let tgts = std::mem::replace(&mut self.declared_target_bytes, 0);
        let comps = std::mem::replace(&mut self.completion_bytes, 0);
        self.completions.clear();
        let actors: i64 = self.actors.values().filter(|a| a.alive).map(|a| a.charge).sum();
        self.m.budget.release(
            &self.m,
            inst_slots + handles + fam_handles + pats + wins + tgts + comps + actors,
        );
    }

    fn record_opened_need(&mut self, declared_kind: &str, shape: &str, dir: &str) {
        if !self.in_init {
            return;
        }
        self.opened_needs.insert((declared_kind.to_string(), dir.to_string()));
        let decl = self.m.decl.read();
        if decl.exports().iter().any(|e| e.export() == declared_kind) {
            return;
        }
        let derived = decl.derived_needs();
        let matched = derived.iter().any(|n| n.covers_kind(declared_kind) && n.dir() == dir);
        drop(decl);
        if !matched {
            let entry = (declared_kind.to_string(), shape.to_string(), dir.to_string());
            if !self.undeclared_needs.contains(&entry) {
                self.undeclared_needs.push(entry);
            }
        }
    }

    /// The namespace that is meant: for a private slot always one of the module's own.
    fn effective_ns(&self, ns: &[u8], private: bool) -> Vec<u8> {
        if private { self.m.private_ns(ns) } else { ns.to_vec() }
    }

    fn log_line(&mut self, msg: &str) {
        let clamped = cut(msg, MAX_LOG_LEN);
        if !self.m.try_consume_log_budget(clamped.len()) {
            return;
        }
        let payload_len = 8 + self.m.name.len() + clamped.len();
        let log_charge = cost::ENVELOPE.saturating_add(payload_len as i64);
        if self.m.budget.check(&self.m, log_charge).is_err() {
            self.m.account.inc_refused();
            return;
        }
        if let Some(core) = self.m.sys.lookup("core/Log@1", &[])
            && let Some(Erased::Req(req)) = self.m.sys.erased(&core)
        {
            let mut payload = Vec::with_capacity(payload_len);
            self.m.name.encode(&mut payload);
            clamped.to_string().encode(&mut payload);
            let _ = req.send(&payload, self.m.id, false, None, None, self.m.sys.rt.now(), log_charge);
        }
        if self.logs.len() >= 32 {
            self.logs.remove(0);
        }
        self.logs.push(clamped.to_string());
    }

    fn record_decode_fail(&mut self, handle_or_fh: u32, is_family: bool, detail: &str) {
        let clamped = cut(detail, MAX_TEXT_LEN);
        let now_s = self.m.sys.rt.now().0 / 1_000_000_000;
        if self.decode_fail_log_sec != now_s {
            self.decode_fail_log_sec = now_s;
            self.decode_fail_log_cnt = 0;
        }
        let forward_core_log = if self.decode_fail_log_cnt < 16 {
            self.decode_fail_log_cnt += 1;
            true
        } else {
            false
        };
        if is_family {
            if let Some(fam_kind) = self.family_handle(handle_or_fh).map(|fe| fe.kind().to_string()) {
                self.reported_decode_fail_this_call = true;
                self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
                self.m
                    .sys
                    .record_decode_failure_kind_ext(&fam_kind, "state", clamped, &self.m.name, forward_core_log);
            }
        } else if let Some(hd) = self.handle(handle_or_fh).cloned() {
            self.reported_decode_fail_this_call = true;
            self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
            hd.note_decode_failure(&self.m, clamped, forward_core_log);
        }
    }

    /// Answer an awaited `OP_FAMILY_READ` query (`Len`, `Get`, `Range`, `ChangesSince`),
    /// overlaying uncommitted staged puts/removes in `PendingTurn` when the owning writer reads
    /// its own family mid-turn.
    fn answer_family_read(&mut self, actor_id: u32, fh: u32, query: FamilyReadQueryRef<'_>) -> FamilyReadReplyBody {
        self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
        self.try_rebind_family(fh);
        let Some(fe) = self.family_handle(fh).cloned() else {
            return FamilyReadReplyBody::Get(Err(CallError::InvalidHandle));
        };
        let now_ns = self.m.sys.rt.now().0;
        let (fam, rows) = match self.m.ask_family(&fe, Dir::Read) {
            Ok(x) => x,
            Err(r) => {
                let r = CallError::Refused(r);
                return match query {
                    FamilyReadQueryRef::Len => FamilyReadReplyBody::Len(Err(r)),
                    FamilyReadQueryRef::Get { .. } => FamilyReadReplyBody::Get(Err(r)),
                    FamilyReadQueryRef::Range { .. } => FamilyReadReplyBody::Range(Err(r)),
                    FamilyReadQueryRef::ChangesSince { .. } => FamilyReadReplyBody::ChangesSince(Err(r)),
                };
            }
        };

        if let FamilyReadQueryRef::ChangesSince { since_seq, limit } = query
            && !rows.all()
        {
            let res = self.changes_of_some(&fam, &rows, since_seq, limit).map_err(|mut e| {
                if let CallError::Refused(r) = &mut e {
                    r.target.clone_from(&fe.declared_kind);
                }
                e
            });
            return FamilyReadReplyBody::ChangesSince(res);
        }
        let overlay = self
            .pending_turns
            .get(&actor_id)
            .and_then(|pt| pt.family_ops.get(&fam.id))
            .map(|(_, ops)| ops);

        let read_committed = |core: &Arc<SlotCore>| -> Option<Vec<u8>> {
            if core.is_gone() {
                return None;
            }
            if let Some(cell) = core
                .chan
                .downcast_ref::<Arc<funga_stroma_core::chan::state::ByteSnapCell>>()
            {
                cell.latest().map(|(_, b)| b.to_vec())
            } else if let Some(Erased::State(st)) = self.m.sys.erased(core) {
                st.latest().map(|(_, b)| b.to_vec())
            } else {
                None
            }
        };

        let refused = |mut r: Refusal| {
            r.target.clone_from(&fe.declared_kind);
            CallError::Refused(r)
        };
        match query {
            FamilyReadQueryRef::Len => {
                if let Err(r) = rows.ask_whole() {
                    return FamilyReadReplyBody::Len(Err(refused(r)));
                }
                let _rg = self.m.sys.commit_read_guard();
                let idx = fam.keys.lock();
                if rows.all() {
                    let mut count = idx.len();
                    if let Some(ov) = overlay {
                        for (kb, op) in ov {
                            let exists = idx.contains_key::<[u8]>(kb);
                            match (exists, op.row.is_some()) {
                                (false, true) => count = count.saturating_add(1),
                                (true, false) => count = count.saturating_sub(1),
                                _ => {}
                            }
                        }
                    }
                    return FamilyReadReplyBody::Len(Ok(count as u32));
                }
                let mut count = 0usize;
                for (kb, core) in idx.iter() {
                    if core.is_gone() {
                        continue;
                    }
                    if !rows.sees(kb, Some(core)) {
                        continue;
                    }
                    if let Some(ov) = overlay
                        && let Some(op) = ov.get(kb.as_slice())
                    {
                        if op.row.is_some() {
                            count += 1;
                        }
                        continue;
                    }
                    count += 1;
                }
                if let Some(ov) = overlay {
                    for (kb, op) in ov {
                        if op.row.is_some() && !idx.contains_key::<[u8]>(kb) {
                            count += 1;
                        }
                    }
                }
                FamilyReadReplyBody::Len(Ok(count as u32))
            }
            FamilyReadQueryRef::Get { key } => {
                if !rows.all()
                    && let Err(mut e) = self.m.ask_named(&fam.kind, &fam.ns, key, Dir::Read)
                {
                    if let CallError::Refused(r) = &mut e {
                        r.target.clone_from(&fe.declared_kind);
                    }
                    return FamilyReadReplyBody::Get(Err(e));
                }
                if let Some(ov) = overlay
                    && let Some(op) = ov.get(key)
                {
                    return FamilyReadReplyBody::Get(Ok(op.row.as_ref().map(|(vb, _)| vb.to_vec())));
                }
                let _rg = self.m.sys.commit_read_guard();
                let core_opt = fam.keys.lock().get(key).cloned();
                let val_opt = core_opt.and_then(|c| read_committed(&c));
                FamilyReadReplyBody::Get(Ok(val_opt))
            }
            FamilyReadQueryRef::Range { query_bytes } => {
                let Ok(q) = FamilyRangeQuery::from_bytes(query_bytes) else {
                    return FamilyReadReplyBody::Range(Err(CallError::Decode("invalid FamilyRangeQuery".into())));
                };
                let known_flags = FAMILY_RANGE_DESCENDING | FAMILY_RANGE_KEYS_ONLY | FAMILY_RANGE_FROM_END;
                if (q.flags & !known_flags) != 0 {
                    return FamilyReadReplyBody::Range(Err(CallError::Refused(Refusal::new(
                        &fe.declared_kind,
                        "read",
                        RefusalReason::NoGrant,
                        format!("unknown FamilyRangeQuery flag bits 0x{:x}", q.flags),
                    ))));
                }
                let start_bound = match q.start_kind {
                    FAMILY_BOUND_UNBOUNDED => FamilyRangeRawBound::Unbounded,
                    FAMILY_BOUND_INCLUDED => FamilyRangeRawBound::Included(q.start_sk.clone()),
                    FAMILY_BOUND_EXCLUDED => FamilyRangeRawBound::Excluded(q.start_sk.clone()),
                    _ => {
                        return FamilyReadReplyBody::Range(Err(CallError::Decode(
                            "invalid start_kind in FamilyRangeQuery".into(),
                        )));
                    }
                };
                let end_bound = match q.end_kind {
                    FAMILY_BOUND_UNBOUNDED => FamilyRangeRawBound::Unbounded,
                    FAMILY_BOUND_INCLUDED => FamilyRangeRawBound::Included(q.end_sk.clone()),
                    FAMILY_BOUND_EXCLUDED => FamilyRangeRawBound::Excluded(q.end_sk.clone()),
                    _ => {
                        return FamilyReadReplyBody::Range(Err(CallError::Decode(
                            "invalid end_kind in FamilyRangeQuery".into(),
                        )));
                    }
                };
                let keys_only = (q.flags & FAMILY_RANGE_KEYS_ONLY) != 0;
                let descending = (q.flags & FAMILY_RANGE_DESCENDING) != 0;
                let from_end = (q.flags & FAMILY_RANGE_FROM_END) != 0;
                let limit = q.limit as usize;
                if limit == 0 {
                    return FamilyReadReplyBody::Range(Ok(Vec::new()));
                }

                // Merge committed `FamilyIdx` and active-turn `overlay` (if any) in `SortEncode` order.
                if let Some(ov) = overlay
                    && !ov.is_empty()
                {
                    let _rg = self.m.sys.commit_read_guard();
                    let committed_cores: Vec<(Vec<u8>, Arc<SlotCore>)> = {
                        let idx = fam.keys.lock();
                        idx.iter()
                            .filter_map(|(kb, core)| {
                                if !rows.sees(kb, Some(core)) {
                                    return None;
                                }
                                Some((kb.clone(), core.clone()))
                            })
                            .collect()
                    };
                    let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
                    for (kb, core) in committed_cores {
                        if let Some(vb) = read_committed(&core) {
                            merged.insert(kb, Some(vb));
                        }
                    }
                    for (kb, op) in ov {
                        match &op.row {
                            Some((vb, _)) => {
                                merged.insert(kb.to_vec(), Some(vb.to_vec()));
                            }
                            None => {
                                merged.remove::<[u8]>(kb);
                            }
                        }
                    }
                    let in_bounds = |k: &[u8]| -> bool {
                        let s_ok = match &start_bound {
                            FamilyRangeRawBound::Unbounded => true,
                            FamilyRangeRawBound::Included(s) => k >= s.as_slice(),
                            FamilyRangeRawBound::Excluded(s) => k > s.as_slice(),
                        };
                        let e_ok = match &end_bound {
                            FamilyRangeRawBound::Unbounded => true,
                            FamilyRangeRawBound::Included(e) => k <= e.as_slice(),
                            FamilyRangeRawBound::Excluded(e) => k < e.as_slice(),
                        };
                        s_ok && e_ok
                    };
                    let mut picked: Vec<(Vec<u8>, Option<Vec<u8>>)> = if descending || from_end {
                        merged
                            .iter()
                            .rev()
                            .filter(|(k, _)| in_bounds(k))
                            .take(limit)
                            .map(|(k, v)| (k.clone(), if keys_only { None } else { v.clone() }))
                            .collect()
                    } else {
                        merged
                            .iter()
                            .filter(|(k, _)| in_bounds(k))
                            .take(limit)
                            .map(|(k, v)| (k.clone(), if keys_only { None } else { v.clone() }))
                            .collect()
                    };
                    if from_end && !descending {
                        picked.reverse();
                    }
                    return FamilyReadReplyBody::Range(Ok(picked));
                }

                let mut picked = Vec::new();
                let max_rem = self.remaining_budget_bytes().max(1) as usize;
                let mut first_refusal: Option<Refusal> = None;
                let res = self.m.sys.family_range_stream(
                    &fam,
                    (start_bound, end_bound),
                    FamilyRangeOpts {
                        limit,
                        from_end: descending || from_end,
                        descending: descending || from_end,
                        keys_only,
                        max_bytes: max_rem,
                    },
                    Some(self.m.id),
                    None,
                    |kb| {
                        rows.take(kb, now_ns).map_err(|r| {
                            if first_refusal.is_none() {
                                first_refusal = Some(r.clone());
                            }
                            CallError::Refused(r)
                        })
                    },
                    |key_bytes, val_slice| {
                        picked.push((key_bytes.to_vec(), val_slice.map(|b| b.to_vec())));
                        Ok(())
                    },
                );
                if let Some(mut r) = first_refusal {
                    self.m.record_perm_refusal(&r);
                    r.target = fe.declared_kind.clone();
                    return FamilyReadReplyBody::Range(Err(CallError::Refused(r)));
                }
                if let Err(e) = res {
                    if matches!(e, CallError::OutOfMemory) {
                        self.m.budget.refusals.fetch_add(1, Ordering::Relaxed);
                        self.m.account.inc_refused();
                    }
                    return FamilyReadReplyBody::Range(Err(e));
                }
                // That there is nothing was read too.
                if !picked.iter().any(|(k, _)| rows.counts(k))
                    && let Err(r) = rows.ask_whole()
                {
                    return FamilyReadReplyBody::Range(Err(refused(r)));
                }
                if from_end && !descending {
                    picked.reverse();
                }
                FamilyReadReplyBody::Range(Ok(picked))
            }
            FamilyReadQueryRef::ChangesSince { since_seq, limit } => {
                if since_seq == u64::MAX && limit == 0 {
                    return FamilyReadReplyBody::ChangesSince(Ok((fam.current_change_seq(), false, Vec::new())));
                }
                let max_rem = self.remaining_budget_bytes().max(0) as usize;
                let mut total_bytes = 0usize;
                let mut deltas = Vec::new();
                let mut first_refusal: Option<Refusal> = None;
                let _rg = self.m.sys.commit_read_guard();
                let res = fam.changes_since_stream(since_seq, limit as usize, |_seq, ch_kind, kb| {
                    match rows.take(kb, now_ns) {
                        Ok(true) => {}
                        Ok(false) => return Ok(()),
                        Err(r) => {
                            if first_refusal.is_none() {
                                first_refusal = Some(r);
                            }
                            return Ok(());
                        }
                    }
                    let val_opt = match ch_kind {
                        FamilyChangeKind::Removed => None,
                        FamilyChangeKind::Inserted | FamilyChangeKind::Updated => {
                            let core_opt = fam.keys.lock().get(kb).cloned();
                            core_opt.and_then(|c| read_committed(&c))
                        }
                    };
                    let add = kb
                        .len()
                        .saturating_add(val_opt.as_ref().map_or(0, Vec::len))
                        .saturating_add(32);
                    total_bytes = total_bytes.saturating_add(add);
                    if total_bytes > max_rem {
                        self.m.budget.refusals.fetch_add(1, Ordering::Relaxed);
                        self.m.account.inc_refused();
                        return Err(CallError::OutOfMemory);
                    }
                    deltas.push((kb.to_vec(), val_opt));
                    Ok(())
                });
                if let Some(mut r) = first_refusal {
                    self.m.record_perm_refusal(&r);
                    r.target = fe.declared_kind.clone();
                    return FamilyReadReplyBody::ChangesSince(Err(CallError::Refused(r)));
                }
                match res {
                    Ok((latest_seq, overflowed)) => {
                        if overflowed {
                            FamilyReadReplyBody::ChangesSince(Ok((latest_seq, true, Vec::new())))
                        } else {
                            FamilyReadReplyBody::ChangesSince(Ok((latest_seq, false, deltas)))
                        }
                    }
                    Err(e) => FamilyReadReplyBody::ChangesSince(Err(e)),
                }
            }
        }
    }

    /// The changes since `since` of the rows that the module may see, by its own count of them.
    fn changes_of_some(
        &mut self,
        fam: &Arc<funga_stroma_core::system::FamilyIdx>,
        rows: &Rows,
        since: u64,
        limit: u32,
    ) -> Result<funga_stroma::v2_wire::RawChangesSincePayload, CallError> {
        let now_ns = self.m.sys.rt.now().0;
        let mut room = self.remaining_budget_bytes().max(0) as usize;
        let sys = self.m.sys.clone();
        let _rg = sys.commit_read_guard();
        let told = self.told(fam, rows);
        // Only where it stands, or nothing new, or that it has to start afresh: a reading of what it may see all the same.
        let from = if since == 0 { Some(0) } else { told.at(since) };
        let known = since != u64::MAX && since != told.changes;
        let changes = from.filter(|_| known).map(|from| fam.changes_since_raw(from, 0));
        let Some((_, false, changes)) = changes else {
            rows.ask_whole().map_err(CallError::Refused)?;
            return Ok((told.changes, known, Vec::new()));
        };
        let max = if limit == 0 { usize::MAX } else { limit as usize };
        let mut deltas = Vec::new();
        for (seq, kind, key) in changes {
            let core = fam.keys.lock().get(&key).cloned();
            if !rows.sees(&key, core.as_deref()) {
                continue;
            }
            if let Err(r) = rows.take(&key, now_ns) {
                self.m.record_perm_refusal(&r);
                return Err(CallError::Refused(r));
            }
            let value = match (kind, core.filter(|c| !c.is_gone()).and_then(|c| sys.erased(&c))) {
                (FamilyChangeKind::Inserted | FamilyChangeKind::Updated, Some(Erased::State(s))) => {
                    s.latest().map(|(_, b)| b.to_vec())
                }
                _ => None,
            };
            let Some(left) = room.checked_sub(key.len() + value.as_ref().map_or(0, Vec::len) + 32) else {
                self.m.budget.refusals.fetch_add(1, Ordering::Relaxed);
                self.m.account.inc_refused();
                return Err(CallError::OutOfMemory);
            };
            room = left;
            deltas.push((key, value));
            if deltas.len() == max {
                let upto = (since + max as u64).min(told.changes);
                if let Some(t) = self.told.get_mut(&fam.id) {
                    t.note(upto, seq);
                }
                return Ok((upto, false, deltas));
            }
        }
        Ok((told.changes, false, deltas))
    }

    /// How many changes of `fam` a reader of some of its rows knows of, brought up to date.
    fn told(&mut self, fam: &Arc<funga_stroma_core::system::FamilyIdx>, may: &Rows) -> Told {
        if !self.told.contains_key(&fam.id) {
            if self.told.len() >= self.m.caps.max_family_handles {
                // Whoever comes back with a number from before is told to start afresh.
                self.forget_told();
            }
            if self.m.budget.reserve(&self.m, Told::COST).is_err() {
                // The same: it is not kept where it stands, so it is told a number that it never comes back with in time.
                self.m.account.inc_refused();
                return Told {
                    changes: self.m.sys.rt.now().0.max(1),
                    ..Default::default()
                };
            }
        }
        let told = self.told.entry(fam.id).or_default();
        let (latest, missed, changes) = fam.changes_since_raw(told.real, 0);
        let keys = fam.keys.lock();
        let seen = changes
            .iter()
            .filter(|(_, _, k)| may.sees(k, keys.get(k).map(|c| &**c)));
        // The family keeps the last changes only: of those that were dropped, one may have been for this reader.
        told.changes += if missed { 1 } else { seen.count() as u64 };
        told.real = latest;
        told.note(told.changes, latest);
        told.clone()
    }

    fn forget_told(&mut self) {
        let kept = std::mem::take(&mut self.told).len() as i64;
        self.m.budget.release(&self.m, kept * Told::COST);
    }

    /// The wiring of an actor is bounded like everything else that a module makes the host keep.
    fn check_spec(&self, spec: &SpawnSpecV2) -> Result<i64, CallError> {
        let caps = &self.m.caps;
        let inputs = spec.triggers.len().max(spec.deps.len()).max(spec.outs.len());
        if inputs > caps.max_handles
            || spec.windows.len() > caps.max_windows
            || spec.patterns.len() > caps.max_patterns
            || spec.declared_send_targets.len() > caps.max_declared_targets_per_actor
        {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        let names = spec.triggers.iter().map(|t| t.kind.len() + t.key_bytes.len());
        let deps = spec.deps.iter().map(|d| d.kind.len() + d.key_bytes.len());
        let kept = names.chain(deps).sum::<usize>();
        let name = cut(&spec.name, MAX_ACTOR_NAME_LEN).len();
        Ok(cost::ACTOR.saturating_add(name as i64).saturating_add(kept as i64))
    }

    fn install_actor_from_spec(&mut self, actor_id: u32, mut spec: SpawnSpecV2) -> Result<(), CallError> {
        let charge = self.check_spec(&spec)?;
        if !self.actors.contains_key(&actor_id) && self.actors.len() >= self.m.caps.max_actors {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        spec.name.truncate(cut(&spec.name, MAX_ACTOR_NAME_LEN).len());
        // Binding a required input (`Watch`, `Dep`, `WatchFamily`, `Window`) to an optional need
        // in `ModuleDecl` fails setup (`NeverStarted`).
        for t in &spec.triggers {
            if !t.optional && (t.shape == "state" || t.shape == "family") {
                let rk = if !t.kind.is_empty() {
                    crate::decl::resolve_kind_for_module(&t.kind, &self.m.name)
                } else if t.shape == "family" {
                    self.family_handle(t.handle)
                        .map(|e| e.declared_kind.clone())
                        .unwrap_or_default()
                } else {
                    self.handle(t.handle)
                        .map(|h| h.declared_kind.clone())
                        .unwrap_or_default()
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!(
                        "required watch on `{rk}` cannot bind to optional need `{rk}`: use `OptWatch` or `OptWatchFamily`"
                    );
                    if self.in_init {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }
        for d in &spec.deps {
            if !d.optional {
                let rk = if !d.kind.is_empty() {
                    crate::decl::resolve_kind_for_module(&d.kind, &self.m.name)
                } else {
                    self.handle(d.handle)
                        .map(|h| h.declared_kind.clone())
                        .unwrap_or_default()
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!("required `Dep` on `{rk}` cannot bind to optional need `{rk}`: use `Opt`");
                    if self.in_init {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }
        for &(wid, _) in &spec.windows {
            if let Some(reg) = self.windows.get(&wid)
                && !reg.optional
            {
                let rk = if reg.fh != 0 {
                    self.family_handle(reg.fh)
                        .map(|fe| fe.declared_kind.clone())
                        .unwrap_or_else(|| reg.kind.clone())
                } else {
                    reg.kind.clone()
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!(
                        "required `Window` on `{rk}` cannot bind to optional need `{rk}`: use `OptWindow` or `OptWindowDep`"
                    );
                    if self.in_init {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }

        if self.reserve(charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let rec = self.m.sys.new_actor(&spec.name, self.scope);
        rec.running.store(true, Ordering::SeqCst);
        let mut claimed_cores: Vec<Arc<SlotCore>> = Vec::new();
        let rollback_claims = |this: &Self, claimed: &[Arc<SlotCore>]| {
            for c in claimed {
                this.m.sys.release(c, rec.id);
            }
            for f in rec.produces_families.lock().iter() {
                this.m.sys.release_family_writer(f, rec.id);
            }
            this.m.sys.actor_finished(&rec, None);
            this.m.sys.reclaim_actor(&rec);
            this.m.budget.release(&this.m, charge);
        };

        // Claim single-writer ownership on `outs` (`produces == true`).
        for out_spec in &spec.outs {
            if !out_spec.produces {
                continue;
            }
            if out_spec.shape == "family" {
                if let Some(fe) = self.family_handle(out_spec.handle).cloned() {
                    let fam = match self.m.ask_family_write(&fe) {
                        Ok(fam) => fam,
                        Err(r) => {
                            rollback_claims(self, &claimed_cores);
                            return Err(CallError::Refused(r));
                        }
                    };
                    if let Err(s) = self.m.sys.claim_family_writer(&fam, rec.id) {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            s,
                        )));
                    }
                    let mut pf = rec.produces_families.lock();
                    if !pf.iter().any(|x| Arc::ptr_eq(x, &fam)) {
                        pf.push(fam);
                    }
                }
            } else if let Some(hd) = self.handle(out_spec.handle).cloned() {
                let open = match self.m.ask_handle(&hd, write_dir(hd.shape)) {
                    Ok(open) => open,
                    Err(r) => {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::Refused(r));
                    }
                };
                let core = open.core();
                if let Err(s) = self.m.sys.claim(core, rec.id) {
                    rollback_claims(self, &claimed_cores);
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        s,
                    )));
                }
                rec.produces.lock().push(core.clone());
                claimed_cores.push(core.clone());
                if hd.shape == "request" && !core.is_gone() {
                    core.set_status(Status::Ready);
                }
            }
        }

        // Build `deps`.
        let mut deps = Vec::with_capacity(spec.deps.len());
        for d in &spec.deps {
            let eff_kind = if d.handle != 0 {
                self.handle(d.handle)
                    .map(|h| h.kind.clone())
                    .unwrap_or_else(|| self.m.resolve_imported_kind(&d.kind))
            } else {
                self.m.resolve_imported_kind(&d.kind)
            };
            let (core_id, rebirth) = match self.handle(d.handle) {
                Some(hd) => (hd.id(), hd.reborn(&self.m)),
                None => (0, None),
            };
            deps.push(ActorDep {
                kind: eff_kind,
                key_bytes: d.key_bytes.clone(),
                is_family: false,
                handle: d.handle,
                core_id,
                dep_idx: d.dep_idx,
                optional: d.optional,
                seen: 0,
                delivered_absent: false,
                rebirth,
            });
        }

        // Build `trig`.
        let trig = if spec.mode == SPAWN_MODE_FAMILY {
            let handle = self.family_handle(spec.family_handle).cloned();
            let eff_kind = self.m.resolve_imported_kind(&spec.family_kind);
            let held = match &handle {
                None if spec.family_handle != 0 => Err(CallError::InvalidHandle),
                Some(fe) => self
                    .m
                    .ask_any_row(fe.kind(), fe.ns(), &[Dir::Read, Dir::Subscribe])
                    .map(|()| fe.watch())
                    .map_err(|mut r| {
                        r.target.clone_from(&fe.declared_kind);
                        CallError::Refused(r)
                    }),
                None => self
                    .m
                    .ask_any_row(&eff_kind, &[], &[Dir::Read, Dir::Subscribe])
                    .map_err(CallError::Refused)
                    .and_then(|()| {
                        let dirs = [Dir::Read, Dir::Subscribe];
                        let fam = dirs.iter().find_map(|&d| self.m.hold_named_family(&eff_kind, &[], d));
                        fam.ok_or(CallError::InvalidHandle)
                    }),
            };
            let fam = match held {
                Ok(fam) => fam,
                Err(e) => {
                    rollback_claims(self, &claimed_cores);
                    return Err(e);
                }
            };
            Trig::Family {
                values: handle.is_some(),
                listener: fam.keys_change(),
                coming: fam.mounter(&self.m),
                module: self.m.clone(),
                fam,
                seen_keys: None,
                all_keys: Vec::new(),
                again_at: None,
                seen_at: 0,
                told: true,
            }
        } else if spec.mode == SPAWN_MODE_GROUP {
            let order_seq = self.m.sys.ledger.shared_order_seq();
            let mut members = Vec::with_capacity(spec.triggers.len());
            for t in &spec.triggers {
                match t.shape.as_str() {
                    "request" => {
                        let (r, core) = match self.claim_served(t.handle, rec.id) {
                            Ok(x) => x,
                            Err(e) => {
                                rollback_claims(self, &claimed_cores);
                                return Err(e);
                            }
                        };
                        rec.produces.lock().push(core.clone());
                        claimed_cores.push(core);
                        members.push(GroupMemberTrig::Req {
                            handle: t.handle,
                            listener: r.notifier().listener_from(0),
                            r,
                            is_batch: t.is_batch,
                            member_idx: t.member_idx,
                        });
                    }
                    "event" => {
                        if let Some(hd) = self.handle(t.handle)
                            && let Some(sub) = hd.hear(&self.m)
                        {
                            sub.attach_order_seq(order_seq.clone());
                            members.push(GroupMemberTrig::Event {
                                handle: t.handle,
                                core_id: hd.id(),
                                listener: sub.notifier().listener_from(0),
                                sub,
                                rebirth: hd.reborn(&self.m),
                                is_batch: t.is_batch,
                                member_idx: t.member_idx,
                            });
                        }
                    }
                    "state" => {
                        let eff_kind = self.m.resolve_imported_kind(&t.kind);
                        if t.optional {
                            members.push(GroupMemberTrig::OptState {
                                handle: t.handle,
                                kind: eff_kind,
                                key_bytes: t.key_bytes.clone(),
                                core_id: 0,
                                s: None,
                                seen: 0,
                                absent_order_seq: order_seq.fetch_add(1, Ordering::Relaxed).max(1),
                                listener: None,
                                rebirth: None,
                                member_idx: t.member_idx,
                            });
                        } else if let Some(hd) = self.handle(t.handle)
                            && let Some(s) = hd.watch()
                        {
                            members.push(GroupMemberTrig::State {
                                handle: t.handle,
                                core_id: hd.id(),
                                listener: s.notifier().listener_from(0),
                                s: OrderSeqWatcherGuard::new(s),
                                seen: 0,
                                rebirth: hd.reborn(&self.m),
                                member_idx: t.member_idx,
                            });
                        }
                    }
                    "window" => {
                        let (fam_listener, spec_listener, _) = self.window_listeners(t.handle);
                        let cur_fp = self.peek_window_fingerprint(t.handle);
                        members.push(GroupMemberTrig::Window {
                            window_id: t.handle,
                            fam_listener,
                            spec_listener,
                            last_fp: u64::MAX,
                            cur_fp,
                            pending_order_seq: order_seq.fetch_add(1, Ordering::Relaxed).max(1),
                            member_idx: t.member_idx,
                        });
                    }
                    "pattern" => {
                        let cur_instances = self.peek_pattern_instances(t.handle);
                        members.push(GroupMemberTrig::Pattern {
                            pattern_id: t.handle,
                            last_instances: None,
                            cur_instances,
                            pending_order_seq: order_seq.fetch_add(1, Ordering::Relaxed).max(1),
                            member_idx: t.member_idx,
                        });
                    }
                    _ => {}
                }
            }
            Trig::Group { members, order_seq }
        } else if spec.mode == SPAWN_MODE_MULTI_WATCH
            || spec.triggers.len() > 1
            || spec.windows.iter().any(|&(_, is_w)| is_w)
            || spec.patterns.iter().any(|&(_, is_w)| is_w)
            || spec.triggers.first().is_some_and(|t| {
                matches!(t.shape.as_str(), "window" | "pattern")
                    || (t.optional && matches!(t.shape.as_str(), "state" | "family"))
            })
        {
            let mut ws = Vec::with_capacity(
                spec.triggers
                    .len()
                    .saturating_add(spec.windows.len())
                    .saturating_add(spec.patterns.len()),
            );
            let mut seen_win_trigs = HashSet::new();
            let mut seen_pat_trigs = HashSet::new();
            for t in &spec.triggers {
                match t.shape.as_str() {
                    "state" => {
                        let eff_kind = self.m.resolve_imported_kind(&t.kind);
                        if t.optional {
                            ws.push(WatchTrig::OptState {
                                handle: t.handle,
                                kind: eff_kind,
                                key_bytes: t.key_bytes.clone(),
                                core_id: 0,
                                s: None,
                                seen: 0,
                                listener: None,
                                rebirth: None,
                                dep_idx: t.member_idx,
                            });
                        } else if let Some(hd) = self.handle(t.handle)
                            && let Some(s) = hd.watch()
                        {
                            ws.push(WatchTrig::State {
                                handle: t.handle,
                                core_id: hd.id(),
                                listener: s.notifier().listener_from(0),
                                s,
                                seen: 0,
                                rebirth: hd.reborn(&self.m),
                                dep_idx: t.member_idx,
                            });
                        }
                    }
                    "family" => {
                        let eff_kind = self.m.resolve_imported_kind(&t.kind);
                        if t.optional {
                            let ns = self
                                .family_handle(t.handle)
                                .map(|fe| fe.ns().to_vec())
                                .unwrap_or_else(|| vec![MANAGED_FAMILY_NS_TAG]);
                            ws.push(WatchTrig::OptFamily {
                                kind: eff_kind,
                                ns,
                                fam: None,
                                seen_seq: 0,
                                listener: None,
                                dep_idx: t.member_idx,
                            });
                        } else if let Some(fe) = self.family_handle(t.handle) {
                            let fam = fe.watch();
                            let listener = fam.changes();
                            ws.push(WatchTrig::Family {
                                fh: t.handle,
                                fam,
                                seen_seq: u64::MAX,
                                listener,
                                dep_idx: t.member_idx,
                            });
                        }
                    }
                    "window" => {
                        seen_win_trigs.insert(t.handle);
                        let (fam_listener, spec_listener, _) = self.window_listeners(t.handle);
                        let cur_fp = self.peek_window_fingerprint(t.handle);
                        ws.push(WatchTrig::Window {
                            window_id: t.handle,
                            fam_listener,
                            spec_listener,
                            last_fp: u64::MAX,
                            cur_fp,
                            dep_idx: t.member_idx,
                        });
                    }
                    "pattern" => {
                        seen_pat_trigs.insert(t.handle);
                        let cur_instances = self.peek_pattern_instances(t.handle);
                        ws.push(WatchTrig::Pattern {
                            pattern_id: t.handle,
                            last_instances: None,
                            cur_instances,
                            dep_idx: t.member_idx,
                        });
                    }
                    _ => {}
                }
            }
            for &(wid, is_watch) in &spec.windows {
                if is_watch && seen_win_trigs.insert(wid) {
                    let (fam_listener, spec_listener, _) = self.window_listeners(wid);
                    let cur_fp = self.peek_window_fingerprint(wid);
                    ws.push(WatchTrig::Window {
                        window_id: wid,
                        fam_listener,
                        spec_listener,
                        last_fp: u64::MAX,
                        cur_fp,
                        dep_idx: 0,
                    });
                }
            }
            for &(pid, is_watch) in &spec.patterns {
                if is_watch && seen_pat_trigs.insert(pid) {
                    let cur_instances = self.peek_pattern_instances(pid);
                    ws.push(WatchTrig::Pattern {
                        pattern_id: pid,
                        last_instances: None,
                        cur_instances,
                        dep_idx: 0,
                    });
                }
            }
            Trig::MultiState(ws)
        } else if let Some(t) = spec.triggers.first() {
            match t.shape.as_str() {
                "request" => {
                    let (r, core) = match self.claim_served(t.handle, rec.id) {
                        Ok(x) => x,
                        Err(e) => {
                            rollback_claims(self, &claimed_cores);
                            return Err(e);
                        }
                    };
                    rec.produces.lock().push(core.clone());
                    claimed_cores.push(core);
                    Trig::Req {
                        handle: t.handle,
                        listener: r.notifier().listener_from(0),
                        r,
                        is_batch: t.is_batch,
                        member_idx: t.member_idx,
                    }
                }
                "event" => {
                    if let Some(hd) = self.handle(t.handle)
                        && let Some(sub) = hd.hear(&self.m)
                    {
                        Trig::Event {
                            handle: t.handle,
                            core_id: hd.id(),
                            listener: sub.notifier().listener_from(0),
                            sub,
                            rebirth: hd.reborn(&self.m),
                            is_batch: t.is_batch,
                        }
                    } else {
                        Trig::None
                    }
                }
                "state" => {
                    if let Some(hd) = self.handle(t.handle)
                        && let Some(s) = hd.watch()
                    {
                        Trig::State {
                            handle: t.handle,
                            core_id: hd.id(),
                            listener: s.notifier().listener_from(0),
                            s,
                            seen: 0,
                            rebirth: hd.reborn(&self.m),
                            member_idx: t.member_idx,
                        }
                    } else {
                        Trig::None
                    }
                }
                "family" => {
                    if let Some(fe) = self.family_handle(t.handle) {
                        let fam = fe.watch();
                        let listener = fam.changes();
                        Trig::WatchFamily {
                            fh: t.handle,
                            fam,
                            seen_seq: u64::MAX,
                            listener,
                            member_idx: t.member_idx,
                        }
                    } else {
                        Trig::None
                    }
                }
                _ => Trig::None,
            }
        } else {
            Trig::None
        };

        let mut declared_targets = BTreeMap::new();
        for &twid in &spec.declared_send_targets {
            declared_targets.insert(twid, TargetSendWindow::default());
        }
        let targets_charge = (declared_targets.len() as i64).saturating_mul(cost::EVENT_ITEM);
        if self.reserve(targets_charge).is_err() {
            drop(trig);
            rollback_claims(self, &claimed_cores);
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let parent = self.cur_actor;
        if let Some(p) = parent
            && let Some(pga) = self.actor_by_idx_mut(p)
        {
            pga.children.insert(actor_id);
        }

        let ga = GActor {
            id: actor_id,
            idx: actor_id,
            name: spec.name,
            trig,
            deps,
            windows: spec.windows,
            patterns: spec.patterns,
            declared_targets,
            dep_listeners: HashMap::new(),
            rec,
            parent,
            children: HashSet::new(),
            alive: true,
            waker: None,
            charge,
            turn_clock_ok: false,
        };
        self.declared_target_bytes = self.declared_target_bytes.saturating_add(targets_charge);
        self.actors.insert(actor_id, ga);
        self.m.account.inc_objects();
        self.new_actors.push(actor_id);
        Ok(())
    }

    /// The module serves the request slot behind `handle` with the actor `by`.
    fn claim_served(&mut self, handle: u32, by: u64) -> Result<(Arc<dyn ErasedReq>, Arc<SlotCore>), CallError> {
        let open = self.ask_wid(handle, Dir::Serve)?;
        let Some(r) = open.req() else {
            return Err(CallError::InvalidHandle);
        };
        let core = open.core();
        self.m.sys.claim(core, by).map_err(CallError::Failed)?;
        if !core.is_gone() {
            core.set_status(Status::Ready);
        }
        Ok((r.clone(), core.clone()))
    }

    pub(crate) fn window_listeners(&mut self, window_id: u32) -> (Option<Listener>, Option<Listener>, bool) {
        let (fh, kind, ns, mode, spec_slot_handle, cur_sub) = match self.windows.get(&window_id) {
            Some(reg) => (
                reg.fh,
                reg.kind.clone(),
                reg.ns.clone(),
                reg.mode,
                reg.spec_slot_handle,
                reg.range_sub.clone(),
            ),
            None => return (None, None, false),
        };
        self.try_rebind_family(fh);
        let fam = if fh != 0 {
            self.family_handle(fh).map(FamilyHandle::watch)
        } else {
            self.m.hold_named_family(&kind, &ns, Dir::Read)
        };
        let mut fam_replaced = false;
        let fam_listener = fam.map(|f| {
            let sub = match cur_sub {
                Some(s) if s.family_id() == f.id() => s,
                _ => {
                    let s = Arc::new(f.subscribe_range());
                    if let Some(r) = self.windows.get_mut(&window_id) {
                        r.range_sub = Some(s.clone());
                        r.seen_sub_ver = u64::MAX;
                    }
                    fam_replaced = true;
                    s
                }
            };
            sub.notify().listener_from(0)
        });
        let spec_listener = if mode == WINDOW_MODE_AROUND && spec_slot_handle != 0 {
            self.handle(spec_slot_handle)
                .and_then(Handle::watch)
                .map(|s| s.notifier().listener_from(0))
        } else {
            None
        };
        (fam_listener, spec_listener, fam_replaced)
    }

    fn stop_actor_subtree(&mut self, root_id: u32) {
        let mut stack = vec![root_id];
        let mut order = Vec::new();
        while let Some(aid) = stack.pop() {
            if order.contains(&aid) {
                continue;
            }
            order.push(aid);
            if let Some(ga) = self.actor_by_idx(aid) {
                for &child in &ga.children {
                    stack.push(child);
                }
            }
        }
        for aid in order.into_iter().rev() {
            self.abort_pending_turn(aid);
            self.host_timer_holders.retain(|(owner, holder)| {
                if *owner == aid {
                    *holder.lock() = None;
                    false
                } else {
                    true
                }
            });
            let out_ids: Vec<u64> = self
                .outbound
                .iter()
                .filter_map(|(&cid, e)| (e.owner_actor() == Some(aid)).then_some(cid))
                .collect();
            for cid in out_ids {
                let _ = self.remove_outbound(cid);
            }
            let pend_toks: Vec<u64> = self
                .pending
                .iter()
                .filter_map(|(&tok, p)| (p.owner_actor() == Some(aid)).then_some(tok))
                .collect();
            for tok in pend_toks {
                if let Some(p) = self.pending.remove(&tok) {
                    p.finish(Err(CallError::Stopped));
                }
            }
            let release_info = if let Some(ga) = self.actor_by_idx_mut(aid) {
                if !ga.alive {
                    None
                } else {
                    ga.alive = false;
                    ga.trig = Trig::None;
                    let rel_target_charge = (ga.declared_targets.len() as i64).saturating_mul(cost::EVENT_ITEM);
                    ga.declared_targets.clear();
                    Some((ga.rec.clone(), ga.charge, rel_target_charge, ga.parent))
                }
            } else {
                None
            };
            if let Some((rec, charge, rel_target_charge, parent_opt)) = release_info {
                if let Some(p) = parent_opt
                    && let Some(pga) = self.actor_by_idx_mut(p)
                {
                    pga.children.remove(&aid);
                }
                self.m.sys.actor_finished(&rec, None);
                for p in rec.produces.lock().iter() {
                    self.m.sys.release(p, rec.id);
                }
                for f in rec.produces_families.lock().iter() {
                    self.m.sys.release_family_writer(f, rec.id);
                }
                self.m.sys.reclaim_actor(&rec);
                if rel_target_charge > 0 {
                    self.declared_target_bytes = self.declared_target_bytes.saturating_sub(rel_target_charge).max(0);
                    self.m.budget.release(&self.m, rel_target_charge);
                }
                self.m.budget.release(&self.m, charge);
                self.m.account.dec_objects();
                self.stopped_actors.push(aid);
            }
            self.actors.remove(&aid);
            self.m.forget_looks(Some(aid));
        }
    }

    /// The shortest time that this module may have itself woken after, whatever it calls that.
    fn check_delay(&self, delay_ms: u64) -> Result<(), CallError> {
        let min = self.m.caps.min_timer_delay_ms;
        if delay_ms >= min {
            return Ok(());
        }
        self.m.account.inc_refused();
        Err(CallError::Refused(Refusal::new(
            "core/Now@1",
            "timer",
            RefusalReason::RateLimited,
            format!("timer delay_ms {delay_ms} is below minimum {min}"),
        )))
    }

    /// The caller has asked about the clock and the target.
    fn spawn_host_timer_actor(
        &mut self,
        actor_id: u32,
        periodic: bool,
        delay_ms: u64,
        handle: u32,
        msg: &[u8],
    ) -> Result<(), CallError> {
        self.check_delay(delay_ms)?;
        if !self.actors.contains_key(&actor_id) && self.actors.len() >= self.m.caps.max_actors {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        if self.handle(handle).is_none() {
            return Err(CallError::InvalidHandle);
        }
        let Some(target) = self.look_wid(handle, Dir::Call) else {
            return Err(self
                .ask_wid(handle, Dir::Call)
                .err()
                .unwrap_or(CallError::InvalidHandle));
        };
        let charge = cost::ACTOR.saturating_add(cost::TIMER).saturating_add(msg.len() as i64);
        if self.reserve(charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let rec = self
            .m
            .sys
            .new_actor(if periodic { "every" } else { "after" }, self.scope);
        rec.running.store(true, Ordering::SeqCst);
        let ga = GActor {
            id: actor_id,
            idx: actor_id,
            name: rec.name.clone(),
            trig: Trig::None,
            deps: Vec::new(),
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_targets: BTreeMap::new(),
            dep_listeners: HashMap::new(),
            rec: rec.clone(),
            parent: self.cur_actor,
            children: HashSet::new(),
            alive: true,
            waker: None,
            charge,
            turn_clock_ok: false,
        };
        if let Some(p) = self.cur_actor
            && let Some(pga) = self.actor_by_idx_mut(p)
        {
            pga.children.insert(actor_id);
        }
        self.actors.insert(actor_id, ga);
        self.m.account.inc_objects();
        self.m.health.timers_armed.fetch_add(1, Ordering::Relaxed);

        let sleep_holder: Arc<parking_lot::Mutex<Option<funga_stroma_core::seam::SleepFut>>> =
            Arc::new(parking_lot::Mutex::new(None));
        self.host_timer_holders.push((actor_id, sleep_holder.clone()));

        let m = self.m.clone();
        let target = target.later(Dir::Call);
        let msg_bytes = Bytes::from_slice(msg);
        let dur = Duration::from_millis(delay_ms);
        let class = if periodic {
            TimerClass::Periodic
        } else {
            TimerClass::OneShot
        };
        let task_name = format!("mod-timer-{}-{actor_id}", self.m.name);
        let scope = self.scope;
        self.m.sys.rt.clone().spawn(&task_name, async move {
            let mut stopw = rec.stop.wait();
            loop {
                if rec.stop.is_set() || m.sys.is_scope_closing(scope) || m.is_unloaded() {
                    *sleep_holder.lock() = None;
                    break;
                }
                let deadline = m.sys.rt.now().add(dur);
                *sleep_holder.lock() = Some(m.sys.rt.sleep_until_classed(deadline, class));
                let mut poll_sleep = std::future::poll_fn(|cx| {
                    let mut g = sleep_holder.lock();
                    match g.as_mut() {
                        Some(fut) => fut.as_mut().poll(cx),
                        None => std::task::Poll::Ready(()),
                    }
                });
                let stopped = match (funga_stroma_core::seam::Select2 {
                    a: &mut stopw,
                    b: &mut poll_sleep,
                })
                .await
                {
                    funga_stroma_core::seam::Either::Left(()) => true,
                    funga_stroma_core::seam::Either::Right(()) => false,
                };
                *sleep_holder.lock() = None;
                if stopped || rec.stop.is_set() || m.sys.is_scope_closing(scope) || m.is_unloaded() {
                    break;
                }
                match m.fire_timer(&target, rec.id, msg_bytes.clone()) {
                    Err(CallError::Refused(_)) if periodic => continue,
                    _ => {}
                }
                if !periodic {
                    break;
                }
            }
            rec.running.store(false, Ordering::SeqCst);
            m.sys.actor_finished(&rec, None);
        });
        Ok(())
    }

    /// Something is exported in the setup: whether the declaration knows of it.
    fn note_undeclared_export(&mut self, p: &Place<'_>, shape: &str) {
        if !self.in_init || p.kind.len() > MAX_KIND_LEN || self.undeclared_exports.len() >= MAX_LISTED {
            return;
        }
        let known = self.m.decl.read().exports().iter().any(|e| {
            e.export() == p.kind
                && e.shape() == shape
                && (e.dynamic() || e.key() == "*" || resolve_export_key(e.key(), &self.m.name) == p.key)
        });
        let pair = (p.kind.to_string(), shape.to_string());
        if !known && !self.undeclared_exports.contains(&pair) {
            self.undeclared_exports.push(pair);
        }
    }

    /// The kind that is meant when the module names `resolved`: of its private slots its own, of an import what that is bound to.
    fn kind_to_open(&self, resolved: &str, declares: bool, private: bool) -> String {
        if private && !resolved.contains('/') {
            format!("{}/{resolved}", self.m.name)
        } else if declares {
            resolved.to_string()
        } else {
            self.m.resolve_imported_kind(resolved)
        }
    }

    /// Whether the module declares that it exports or needs this kind, and whether as an optional need, and as one that it cannot
    /// do without.
    fn declares(&self, kind: &str, dir: Dir) -> (bool, bool, bool) {
        let decl = self.m.decl.read();
        let needs = decl.derived_needs();
        let of_kind = needs.iter().filter(|n| n.covers_kind(kind) && n.dir() == dir.name());
        let (required, optional): (Vec<_>, Vec<_>) = of_kind.partition(|n| n.required());
        let needed = !required.is_empty() || !optional.is_empty();
        let covered = needed || decl.exports().iter().any(|e| e.export() == kind);
        (covered, !optional.is_empty(), !required.is_empty())
    }

    /// Whether the module may open this slot now, for the first look at a batch: changes nothing. `false`: only later, and until
    /// then the handle leads nowhere.
    fn check_open_slot(
        &mut self,
        p: &Place<'_>,
        declared: &str,
        shape: u8,
        flags: u32,
        shape_fp: u64,
        frees_names: bool,
    ) -> Result<bool, CallError> {
        let how = SlotCheck {
            family_member: false,
            raw_probe: false,
            fits: !frees_names,
        };
        self.check_open_slot_as(p, declared, shape, flags, shape_fp, how)
    }

    fn check_open_slot_as(
        &mut self,
        p: &Place<'_>,
        declared: &str,
        shape: u8,
        flags: u32,
        shape_fp: u64,
        how: SlotCheck,
    ) -> Result<bool, CallError> {
        let refused = |kind: &str, dir: &str, reason, why: String| {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            Err(CallError::Refused(Refusal::new(
                cut(kind, MAX_KIND_LEN),
                dir,
                reason,
                why,
            )))
        };
        let known_flags = OPEN_FLAG_DECLARE
            | OPEN_FLAG_PRIVATE
            | OPEN_FLAG_OPTIONAL
            | OPEN_FLAG_DYNAMIC_INSTANCE
            | OPEN_FLAG_EXISTING_ONLY;
        if (flags & !known_flags) != 0 {
            let why = format!("unknown slot open flag bits 0x{flags:x}");
            return refused(declared, "open", RefusalReason::NoGrant, why);
        }
        if p.kind.is_empty() || p.kind.len() > MAX_KIND_LEN || p.ns.len() > MAX_KEY_LEN || p.key.len() > MAX_KEY_LEN {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let shape = match shape {
            SHAPE_STATE | SHAPE_EVENT | SHAPE_REQUEST => shape_name(shape),
            _ => {
                let why = format!("unknown slot shape tag {shape}");
                return refused(declared, "open", RefusalReason::NoGrant, why);
            }
        };
        let private = (flags & OPEN_FLAG_PRIVATE) != 0;
        let there = self.m.sys.lookup_ns(p.kind, p.ns, p.key).filter(|_| how.fits);
        if private || (flags & OPEN_FLAG_DECLARE) != 0 {
            if private && !self.m.name_is_own(p.kind) {
                let why = "private slot must be declared under the owning module's prefix";
                return refused(p.kind, "publish", RefusalReason::NotOwner, why.into());
            }
            self.m.may_name(p, write_dir(shape)).map_err(CallError::Refused)?;
            if !private && let Err(r) = check_export_kind_allowed(&self.m.grants, &self.m.name, p.kind, shape) {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                return Err(CallError::Refused(r));
            }
            if let Some(c) = &there
                && !private
                && !c.is_gone()
                && !c.placeholder.load(Ordering::SeqCst)
                && !self.m.owns(c)
            {
                let why = match c.module() {
                    Some(other) if self.m.registry.get(other).is_none() => None,
                    Some(other) => Some(format!("{} is already exported by module {other}", p.kind)),
                    None => Some(format!("{} is owned by a live native service", p.kind)),
                };
                if let Some(why) = why {
                    return refused(p.kind, "publish", RefusalReason::NotOwner, why);
                }
            }
            self.check_shape(p, there.as_deref(), shape, shape_fp, "publish", how.fits)?;
            return Ok(true);
        }

        let dir = shape_dir(shape);
        let (covered, optional, required) = self.declares(declared, dir);
        if (flags & OPEN_FLAG_DYNAMIC_INSTANCE) != 0 && !covered {
            let why = format!("dynamic import `{declared}` is not covered by any declared need or pattern");
            return refused(declared, dir.name(), RefusalReason::NoGrant, why);
        }
        // A look: what is counted against a limit is each use.
        if !self.m.looks(p, dir) {
            // An optional need, or a row of a family, may be named before it is granted.
            let may_wait = how.family_member || (((flags & OPEN_FLAG_OPTIONAL) != 0 || !how.raw_probe) && optional);
            if may_wait {
                return Ok(false);
            }
            let mut r = self.m.refusal_of(p, dir);
            if self.in_init && required && !how.raw_probe {
                self.unmet = Some(Unmet::slot(p, dir));
            }
            r.target = declared.to_string();
            return Err(CallError::Refused(r));
        }
        if let Some(c) = self.m.sys.lookup_ns(p.kind, p.ns, p.key)
            && c.visibility() == Visibility::Private
            && c.module() != Some(self.m.id)
        {
            let why = "cannot import another module's private slot";
            return refused(declared, dir.name(), RefusalReason::PrivateSlot, why.into());
        }
        self.check_shape(p, there.as_deref(), shape, shape_fp, dir.name(), how.fits)
            .map_err(|e| match e {
                CallError::Refused(mut r) => {
                    r.target = declared.to_string();
                    CallError::Refused(r)
                }
                e => e,
            })?;
        Ok(true)
    }

    /// Whether what is there under this name, if anything is, has the shape that the module takes it to have.
    fn check_shape(
        &self,
        p: &Place<'_>,
        there: Option<&SlotCore>,
        shape: &str,
        shape_fp: u64,
        dir: &str,
        fits: bool,
    ) -> Result<(), CallError> {
        if !fits || p.ns.first() == Some(&funga_stroma_core::system::PRIVATE_SLOT_NS_TAG) {
            return Ok(());
        }
        if let Err(why) = self.m.sys.check_kind_shape_fp(p.kind, p.ns, shape_fp) {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            let reason = RefusalReason::ShapeFingerprintMismatch;
            return Err(CallError::Refused(Refusal::new(p.kind, dir, reason, why)));
        }
        match there {
            Some(c) if c.shape != shape => Err(CallError::Failed(format!(
                "{} is a {} slot, not {shape}",
                p.kind, c.shape
            ))),
            _ => Ok(()),
        }
    }

    /// Whether the clock and the target of a timer are the module's to use, and both uses counted, or none. `planned`: the target,
    /// if it is opened in this batch.
    fn ask_timer(&mut self, handle: u32, planned: Option<&PlannedHandle>) -> Result<Vec<Used>, CallError> {
        let _ = self.try_rebind_handle(handle);
        let clock = self.m.ask_service("core/Now@1")?;
        let target = match (planned, self.handle(handle)) {
            (Some(ph), _) => ph.ask_call(&self.m),
            (None, Some(hd)) if hd.shape == "request" => self.m.use_handle(hd, Dir::Call).map_err(CallError::Refused),
            _ => Err(CallError::InvalidHandle),
        };
        match target {
            Ok(target) => Ok(clock.into_iter().chain(target).collect()),
            Err(e) => {
                self.m.grants.take_back(&self.m.name, clock.into_iter().collect());
                Err(e)
            }
        }
    }

    /// The message in its place in the queue of `open`: one that `actor_id` holds for this handler, or a new one.
    fn place_message(
        &mut self,
        actor_id: u32,
        handle: u32,
        open: &Open,
        val: &[u8],
    ) -> Result<Box<dyn funga_stroma_core::erased::StagedSend>, CallError> {
        let req = open.req().ok_or(CallError::InvalidHandle)?;
        let env_charge = cost::ENVELOPE.saturating_add(val.len() as i64);
        let from = self.m.id;
        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        let (sender, held) = match self.actor_by_idx_mut(actor_id) {
            Some(ga) => {
                let sender = ga.rec.id;
                let win = ga.declared_targets.get_mut(&handle);
                // From here on the message has it, and gives it back if it goes nowhere.
                let held = win.is_some_and(|w| {
                    let held = w.places.as_mut().is_some_and(|p| p.take(open.core().id));
                    w.used_this_entry += u32::from(held);
                    held
                });
                (sender, held)
            }
            None => (0, false),
        };
        let _ag = funga_stroma_core::seam::enter_actor(sender);
        if held {
            req.stage_from_place(sender, sender, from, val, None, None, env_charge)
        } else {
            req.reserve_send(sender, sender, from, Bytes::from_slice(val), None, None, env_charge)
        }
    }

    fn open_slot_live(&mut self, args: SlotOpenArgs<'_>) -> Result<(), CallError> {
        let SlotOpenArgs {
            handle,
            declared_kind,
            shape,
            ns,
            key,
            flags,
            shape_fp,
            family_member_verified,
            from_raw_probe,
        } = args;
        if handle == 0 || handle > MAX_WIRE_ID {
            return Err(CallError::InvalidHandle);
        }
        let is_private = (flags & OPEN_FLAG_PRIVATE) != 0;
        let is_declare = (flags & OPEN_FLAG_DECLARE) != 0 || is_private;
        let ns = &self.effective_ns(ns, is_private)[..];
        let resolved_declared = crate::decl::resolve_kind_for_module(declared_kind, &self.m.name);
        let eff_kind = self.kind_to_open(&resolved_declared, is_declare, is_private);
        let named = Place::named(&eff_kind, ns, key);
        let checked = SlotCheck {
            family_member: family_member_verified,
            raw_probe: from_raw_probe,
            fits: false,
        };
        // Compared with the declaration at the end of the setup, also what is refused now.
        let shape_str = shape_name(shape);
        if is_declare && !is_private {
            self.note_undeclared_export(&named, shape_str);
        } else if !is_declare && (flags & OPEN_FLAG_DYNAMIC_INSTANCE) == 0 {
            self.record_opened_need(&resolved_declared, shape_str, shape_dir(shape_str).name());
        }
        let permitted = self.check_open_slot_as(&named, &resolved_declared, shape, flags, shape_fp, checked)?;
        if is_declare {
            let vis = if is_private {
                Visibility::Private
            } else {
                Visibility::Exported
            };
            if !is_private && self.in_init {
                self.opened_exports
                    .insert((eff_kind.clone(), shape_str.to_string(), key.to_vec()));
            }
            let owner_scope = if is_private && shape != SHAPE_STATE {
                self.scope
            } else {
                self.m.scope
            };
            let (core, created) = self
                .m
                .sys
                .dyn_slot_ns_fp(&eff_kind, ns, shape_str, key, shape_fp, owner_scope, vis, false, false)
                .map_err(|msg| {
                    if msg.contains("shape fingerprint mismatch") {
                        self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                        CallError::Refused(Refusal::new(
                            &eff_kind,
                            "publish",
                            RefusalReason::ShapeFingerprintMismatch,
                            msg,
                        ))
                    } else {
                        CallError::Failed(msg)
                    }
                })?;
            if !created && !is_private {
                match core.module() {
                    Some(other) if other == self.m.id => {
                        core.placeholder.store(false, Ordering::SeqCst);
                    }
                    Some(other) => {
                        let claimed = core
                            .placeholder
                            .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok();
                        if !claimed && self.m.registry.get(other).is_some() {
                            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                            return Err(CallError::Refused(Refusal::new(
                                &eff_kind,
                                "publish",
                                RefusalReason::NotOwner,
                                format!("{eff_kind} is already exported by module {other}"),
                            )));
                        }
                        self.m.sys.adopt(&core, self.m.scope, Visibility::Exported);
                        core.placeholder.store(false, Ordering::SeqCst);
                    }
                    None => {
                        let claimed = core
                            .placeholder
                            .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok();
                        if !claimed {
                            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                            return Err(CallError::Refused(Refusal::new(
                                &eff_kind,
                                "publish",
                                RefusalReason::NotOwner,
                                format!("{eff_kind} is owned by a live native service"),
                            )));
                        }
                        self.m.sys.adopt(&core, self.m.scope, Visibility::Exported);
                    }
                }
            }
            if created {
                let sc = slot_alloc_cost(eff_kind.len(), ns.len(), key.len());
                if self.reserve(sc).is_err() {
                    self.m.account.inc_refused();
                    if is_private {
                        self.m.sys.remove_slot(&core, "budget exceeded");
                    }
                    return Err(CallError::OutOfMemory);
                }
                if owner_scope == self.scope {
                    self.inst_slot_charged.insert(core.id, sc);
                } else {
                    self.m.slot_charged.lock().insert(core.id, sc);
                }
            }
            if is_private && core.module() != Some(self.m.id) {
                return Err(CallError::Refused(Refusal::new(
                    &eff_kind,
                    "publish",
                    RefusalReason::NotOwner,
                    "the private slot belongs to another module",
                )));
            }
            if !is_private {
                self.m.note_export(core.clone());
            }
            let status_ver = core.status_ver();
            let hd = Handle::new(
                &self.m,
                NewHandle {
                    core,
                    declared: true,
                    inert: false,
                    shape_fp,
                    kind: eff_kind,
                    declared_kind: resolved_declared,
                    status_ver,
                },
            )?;
            return self.store_handle(handle, hd);
        }

        // Importing an external or own-module exported slot:
        // With `OPEN_FLAG_EXISTING_ONLY`, do not create a placeholder slot when no live member exists.
        if (flags & OPEN_FLAG_EXISTING_ONLY) != 0 && self.m.sys.lookup_live_ns(&eff_kind, ns, key).is_none() {
            if !self.absent_handles.contains_key(&handle)
                && self.handles.len() + self.absent_handles.len() >= self.m.caps.max_handles
            {
                self.m.account.inc_refused();
                return Err(CallError::Full);
            }
            self.absent_handles
                .insert(handle, (eff_kind, ns.to_vec(), key.to_vec(), resolved_declared));
            return Ok(());
        }
        self.absent_handles.remove(&handle);
        // Not permitted yet: until then the handle leads to a slot that nobody else knows of, and nothing about the one it names
        // is said or done.
        let core = if permitted {
            self.import_slot(&eff_kind, ns, shape_str, key, shape_fp)
                .map_err(|e| match e {
                    CallError::Refused(mut r) => {
                        r.target.clone_from(&resolved_declared);
                        CallError::Refused(r)
                    }
                    e => e,
                })?
        } else {
            self.m
                .sys
                .inert_slot(&eff_kind, ns, shape_str, key)
                .map_err(CallError::Failed)?
        };
        let own = self.m.owns(&core);
        let status_ver = if permitted { core.status_ver() } else { 0 };
        let hd = Handle::new(
            &self.m,
            NewHandle {
                core,
                declared: own,
                inert: !permitted,
                shape_fp,
                kind: eff_kind,
                declared_kind: resolved_declared,
                status_ver,
            },
        )?;
        if permitted && hd.version().is_some() {
            // Queue initial `SlotUpdate::Value` for next entry so `Read::get()` on
            // imported state sees already-published values.
            self.dirty_resync_handles.insert(handle);
        }
        // Not permitted: with status version 0 and `last_pushed_granted`, the next entry says `WaitingForPermission`.
        self.store_handle(handle, hd)
    }

    fn store_handle(&mut self, wid: u32, mut hd: Handle) -> Result<(), CallError> {
        if !self.handles.contains_key(&wid) && self.handles.len() >= self.m.caps.max_handles {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        let mut charge = cost::HANDLE.saturating_add(hd.kind.len() as i64);
        if hd.is_inert() {
            charge = charge.saturating_add(slot_alloc_cost(hd.kind.len(), hd.ns().len(), hd.key().len()));
        }
        if self.reserve(charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let is_imported = !hd.declared();
        let is_imported_state = is_imported && hd.shape == "state";
        hd.charge = charge;
        if let Some(prev) = self.handles.insert(wid, hd) {
            self.handle_bytes -= prev.charge;
            self.m.budget.release(&self.m, prev.charge);
            self.imported_handles.retain(|&x| x != wid);
            self.imported_state_handles.retain(|&x| x != wid);
        } else {
            self.m.health.live_handles.fetch_add(1, Ordering::Relaxed);
        }
        if is_imported {
            self.imported_handles.push(wid);
        }
        if is_imported_state {
            self.imported_state_handles.push(wid);
        }
        self.handle_bytes += charge;
        Ok(())
    }

    /// The same as [`Self::check_open_slot`], for a family.
    fn check_open_family(
        &mut self,
        kind: &str,
        declared: &str,
        ns: &[u8],
        flags: u32,
        shape_fp: u64,
        frees_names: bool,
    ) -> Result<bool, CallError> {
        let refused = |kind: &str, dir: &str, reason, why: String| {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            Err(CallError::Refused(Refusal::new(
                cut(kind, MAX_KIND_LEN),
                dir,
                reason,
                why,
            )))
        };
        let known_flags = FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL | FAM_FLAG_MSG | FAM_FLAG_DYNAMIC_INSTANCE;
        if (flags & !known_flags) != 0 {
            let why = format!("unknown family open flag bits 0x{flags:x}");
            return refused(declared, "open", RefusalReason::NoGrant, why);
        }
        if kind.is_empty() || kind.len() > MAX_KIND_LEN || ns.len() > MAX_KEY_LEN {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let p = Place::named(kind, ns, &[]);
        let is_msg = (flags & FAM_FLAG_MSG) != 0;
        if (flags & FAM_FLAG_WRITABLE) != 0 {
            let shape = if is_msg { "request" } else { "state" };
            self.m.may_name(&p, Dir::Publish).map_err(CallError::Refused)?;
            if let Err(r) = check_export_kind_allowed(&self.m.grants, &self.m.name, kind, shape) {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                return Err(CallError::Refused(r));
            }
            if let Some(fam) = self.m.sys.lookup_family_scoped(kind, ns)
                && let Err(why) = self.m.sys.check_family_owner(&fam, self.m.scope)
            {
                return refused(declared, "publish", RefusalReason::NotOwner, why);
            }
        } else {
            let dir = if is_msg { Dir::Call } else { Dir::Read };
            let (covered, optional, required) = self.declares(declared, dir);
            if (flags & FAM_FLAG_DYNAMIC_INSTANCE) != 0 && !covered {
                let why = format!("dynamic family import `{declared}` is not covered by any declared need or pattern");
                return refused(declared, dir.name(), RefusalReason::NoGrant, why);
            }
            if !self.m.looks_at_family(kind, ns, dir) {
                if (flags & FAM_FLAG_OPTIONAL) != 0 && optional {
                    return Ok(false);
                }
                let mut r = self.m.refusal_of_family(kind, ns, dir);
                if self.in_init && required {
                    self.unmet = Some(Unmet {
                        key: None,
                        ..Unmet::slot(&p, dir)
                    });
                }
                r.target = declared.to_string();
                return Err(CallError::Refused(r));
            }
        }
        if !frees_names && let Err(why) = self.m.sys.check_kind_shape_fp(kind, ns, shape_fp) {
            let dir = if (flags & FAM_FLAG_WRITABLE) != 0 {
                "publish"
            } else {
                "read"
            };
            return refused(declared, dir, RefusalReason::ShapeFingerprintMismatch, why);
        }
        Ok(true)
    }

    fn open_family_live(
        &mut self,
        fh: u32,
        declared_kind: &str,
        ns: &[u8],
        flags: u32,
        shape_fp: u64,
    ) -> Result<(), CallError> {
        if fh == 0 || fh > MAX_WIRE_ID {
            return Err(CallError::InvalidHandle);
        }
        let writable = (flags & FAM_FLAG_WRITABLE) != 0;
        let is_msg = (flags & FAM_FLAG_MSG) != 0;
        let resolved_declared = crate::decl::resolve_kind_for_module(declared_kind, &self.m.name);
        let eff_kind = self.kind_to_open(&resolved_declared, writable, false);
        let permitted = self.check_open_family(&eff_kind, &resolved_declared, ns, flags, shape_fp, true)?;
        if writable {
            if self.in_init {
                self.opened_exports.insert((
                    eff_kind.clone(),
                    if is_msg { "request" } else { "state" }.to_string(),
                    Vec::new(),
                ));
            }
        } else if (flags & FAM_FLAG_DYNAMIC_INSTANCE) == 0 {
            let (shape, dir) = if is_msg {
                ("request", Dir::Call)
            } else {
                ("family", Dir::Read)
            };
            self.record_opened_need(&resolved_declared, shape, dir.name());
        }

        let fam = if permitted {
            self.m
                .sys
                .hold_family_fp(&eff_kind, ns, shape_fp, self.m.scope)
                .map_err(|msg| {
                    self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                    CallError::Refused(Refusal::new(
                        &resolved_declared,
                        if writable { "publish" } else { "read" },
                        RefusalReason::ShapeFingerprintMismatch,
                        msg,
                    ))
                })?
        } else {
            self.m.sys.inert_family(&eff_kind, ns)
        };

        if writable {
            self.m.sys.claim_family_owner(&fam, self.m.scope).map_err(|s| {
                CallError::Refused(Refusal::new(&resolved_declared, "publish", RefusalReason::NotOwner, s))
            })?;
            let mut of = self.m.owned_families.lock();
            if let std::collections::hash_map::Entry::Vacant(v) = of.entry(fam.id) {
                let fc = cost::FAMILY_IDX
                    .saturating_add(eff_kind.len() as i64)
                    .saturating_add(ns.len() as i64);
                if self.reserve(fc).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                v.insert(fc);
            }
        }

        if !self.family_handles.contains_key(&fh) && self.family_handles.len() >= self.m.caps.max_family_handles {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        let charge = cost::HANDLE
            .saturating_add(fam.kind.len() as i64)
            .saturating_add(fam.ns.len() as i64);
        if self.reserve(charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let entry = FamilyHandle::new(fam, resolved_declared, writable, !permitted, shape_fp, is_msg, charge);
        if let Some(prev) = self.family_handles.insert(fh, entry) {
            self.family_handle_bytes -= prev.charge;
            self.m.budget.release(&self.m, prev.charge);
        }
        self.family_handle_bytes += charge;
        Ok(())
    }
}

/// A handle that is opened in this batch: the gate is asked about its name, as about the slot of one that is there.
struct PlannedHandle {
    declared_kind: String,
    eff_kind: String,
    shape: u8,
    ns: Vec<u8>,
    key: Vec<u8>,
    own: bool,
}

struct PlannedFamily {
    declared_kind: String,
    eff_kind: String,
    ns: Vec<u8>,
    writable: bool,
    own: bool,
}

impl PlannedHandle {
    fn ask_call(&self, m: &ModShared) -> Result<Option<Used>, CallError> {
        if self.shape != SHAPE_REQUEST {
            return Err(CallError::InvalidHandle);
        }
        if self.own {
            return Ok(None);
        }
        let slot = m.sys.lookup_ns(&self.eff_kind, &self.ns, &self.key);
        let place = Place {
            core: slot.as_deref(),
            ..Place::named(&self.eff_kind, &self.ns, &self.key)
        };
        m.ask(&place, Dir::Call).map_err(|mut r| {
            r.target.clone_from(&self.declared_kind);
            CallError::Refused(r)
        })
    }
}

struct Phase1SpawnCtx<'a> {
    is_init_ctx: bool,
    planned_handles: &'a HashMap<u32, PlannedHandle>,
    planned_families: &'a HashMap<u32, PlannedFamily>,
    planned_windows: &'a HashMap<u32, (u32, String, bool)>,
    released_host_actors: &'a HashSet<u64>,
    planned_slot_producers: &'a mut HashMap<(String, Vec<u8>, Vec<u8>), u32>,
    planned_family_writers: &'a mut HashMap<(String, Vec<u8>), u32>,
}

struct Phase2BatchState {
    default_actor: Option<u32>,
    has_setup_ops: bool,
    remaining_setup_ops: usize,
    need_atomic_direct: bool,
    turns: Turns,
    /// By op, in order, with its price: what it takes of the memory of the batch, or gives back (less than nothing).
    found: VecDeque<(Found, i64)>,
    ready_to_commit_turns: Vec<(u32, PendingTurn)>,
    touched_pending: BTreeSet<u32>,
    spawned_actors: Vec<u32>,
    new_handles: Vec<(u32, bool)>,
    new_families: Vec<(u32, bool)>,
    new_outbound: Vec<u64>,
    pass_claimed: Vec<(Arc<SlotCore>, u64)>,
    prev_completions_len: usize,
    prev_completion_bytes: i64,
}

impl HostState {
    fn collect_actor_subtree_host_ids(&self, root_id: u32, out: &mut HashSet<u64>) {
        let mut stack = vec![root_id];
        let mut visited = HashSet::new();
        while let Some(aid) = stack.pop() {
            if !visited.insert(aid) {
                continue;
            }
            if let Some(ga) = self.actor_by_idx(aid)
                && ga.alive
            {
                out.insert(ga.rec.id);
                for &child in &ga.children {
                    stack.push(child);
                }
            }
        }
    }

    fn slot_live_producer(&self, core: &SlotCore, released_host_actors: &HashSet<u64>) -> Option<u64> {
        let p = *core.producer.lock();
        match p {
            Some(other)
                if !released_host_actors.contains(&other)
                    && self.m.sys.actors.lock().get(&other).is_some_and(|a| !a.done.is_set()) =>
            {
                Some(other)
            }
            _ => None,
        }
    }

    fn check_family_writer_claimable(
        &self,
        fam: &funga_stroma_core::system::FamilyIdx,
        released_host_actors: &HashSet<u64>,
    ) -> Result<(), String> {
        if fam.ns.first() != Some(&MANAGED_FAMILY_NS_TAG) {
            return Err(format!("family `{}` is not a managed writable family", fam.kind));
        }
        let Some(owner) = *fam.owner_scope.lock() else {
            return Err(format!("family `{}` has no declaring owner scope", fam.kind));
        };
        if !self.m.sys.is_scope_descendant(self.scope, owner) {
            return Err(format!(
                "actor scope {} is outside family `{}` owner scope {owner}",
                self.scope, fam.kind
            ));
        }
        let w = *fam.writer_actor.lock();
        if let Some(other) = w
            && !released_host_actors.contains(&other)
            && self.m.sys.actors.lock().get(&other).is_some_and(|a| !a.done.is_set())
        {
            return Err(format!(
                "family `{}` already has a writer actor (actor {other}); only one actor may hold `FamilySlot`/`LogSlot`",
                fam.kind
            ));
        }
        Ok(())
    }

    fn check_request_trigger_phase1(
        &self,
        actor_id: u32,
        req_handle: u32,
        pctx: &mut Phase1SpawnCtx<'_>,
    ) -> Result<(), CallError> {
        if let Some(hd) = self.handle(req_handle) {
            let open = self.m.ask_handle(hd, Dir::Serve).map_err(CallError::Refused)?;
            if open.req().is_none() {
                return Err(CallError::InvalidHandle);
            }
            if let Some(other) = self.slot_live_producer(open.core(), pctx.released_host_actors) {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (actor {other})",
                    hd.label()
                )));
            }
            let skey = (hd.kind.clone(), hd.ns().to_vec(), hd.key().to_vec());
            if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                && prev_aid != actor_id
            {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (planned actor {prev_aid})",
                    hd.label()
                )));
            }
            pctx.planned_slot_producers.insert(skey, actor_id);
            Ok(())
        } else if let Some(ph) = pctx.planned_handles.get(&req_handle) {
            if !ph.own {
                return Err(CallError::Refused(Refusal::new(
                    &ph.declared_kind,
                    "serve",
                    RefusalReason::NoGrant,
                    "cannot serve a request slot owned by another module",
                )));
            }
            if ph.shape != SHAPE_REQUEST {
                return Err(CallError::InvalidHandle);
            }
            if let Some(existing) = self.m.sys.lookup_ns(&ph.eff_kind, &ph.ns, &ph.key)
                && let Some(other) = self.slot_live_producer(&existing, pctx.released_host_actors)
            {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (actor {other})",
                    existing.label()
                )));
            }
            let skey = (ph.eff_kind.clone(), ph.ns.clone(), ph.key.clone());
            if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                && prev_aid != actor_id
            {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (planned actor {prev_aid})",
                    ph.eff_kind
                )));
            }
            pctx.planned_slot_producers.insert(skey, actor_id);
            Ok(())
        } else {
            Err(CallError::InvalidHandle)
        }
    }

    fn validate_spawn_actor_phase1(
        &mut self,
        actor_id: u32,
        spec: &SpawnSpecV2,
        pctx: &mut Phase1SpawnCtx<'_>,
    ) -> Result<(i64, Vec<u32>), CallError> {
        let charge = self.check_spec(spec)?;
        for t in &spec.triggers {
            if !t.optional && (t.shape == "state" || t.shape == "family") {
                let rk = if !t.kind.is_empty() {
                    crate::decl::resolve_kind_for_module(&t.kind, &self.m.name)
                } else if t.shape == "family" {
                    self.family_handle(t.handle)
                        .map(|e| e.declared_kind.clone())
                        .or_else(|| pctx.planned_families.get(&t.handle).map(|pf| pf.declared_kind.clone()))
                        .unwrap_or_default()
                } else {
                    self.handle(t.handle)
                        .map(|h| h.declared_kind.clone())
                        .or_else(|| pctx.planned_handles.get(&t.handle).map(|ph| ph.declared_kind.clone()))
                        .unwrap_or_default()
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!(
                        "required watch on `{rk}` cannot bind to optional need `{rk}`: use `OptWatch` or `OptWatchFamily`"
                    );
                    if pctx.is_init_ctx {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }
        for d in &spec.deps {
            if !d.optional {
                let rk = if !d.kind.is_empty() {
                    crate::decl::resolve_kind_for_module(&d.kind, &self.m.name)
                } else {
                    self.handle(d.handle)
                        .map(|h| h.declared_kind.clone())
                        .or_else(|| pctx.planned_handles.get(&d.handle).map(|ph| ph.declared_kind.clone()))
                        .unwrap_or_default()
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!("required `Dep` on `{rk}` cannot bind to optional need `{rk}`: use `Opt`");
                    if pctx.is_init_ctx {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }
        for &(wid, _) in &spec.windows {
            let win_meta = if let Some(reg) = self.windows.get(&wid) {
                Some((reg.fh, reg.kind.clone(), reg.optional))
            } else {
                pctx.planned_windows.get(&wid).cloned()
            };
            if let Some((fh, fallback_kind, optional)) = win_meta
                && !optional
            {
                let rk = if fh != 0 {
                    self.family_handle(fh)
                        .map(|fe| fe.declared_kind.clone())
                        .or_else(|| pctx.planned_families.get(&fh).map(|pf| pf.declared_kind.clone()))
                        .unwrap_or(fallback_kind)
                } else {
                    fallback_kind
                };
                if !rk.is_empty() && self.m.decl.read().is_optional_need(&rk) {
                    let msg = format!(
                        "required `Window` on `{rk}` cannot bind to optional need `{rk}`: use `OptWindow` or `OptWindowDep`"
                    );
                    if pctx.is_init_ctx {
                        self.setup_error = Some(msg.clone());
                    }
                    return Err(CallError::Failed(msg));
                }
            }
        }

        for out_spec in &spec.outs {
            if !out_spec.produces {
                continue;
            }
            if out_spec.shape == "family" {
                if let Some(fe) = self.family_handle(out_spec.handle) {
                    let fam = self.m.ask_family_write(fe).map_err(CallError::Refused)?;
                    if let Err(s) = self.check_family_writer_claimable(&fam, pctx.released_host_actors) {
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            s,
                        )));
                    }
                    let fkey = (fam.kind.to_string(), fam.ns.clone());
                    if let Some(&prev_aid) = pctx.planned_family_writers.get(&fkey)
                        && prev_aid != actor_id
                    {
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            format!(
                                "family `{}` already has a writer actor (planned actor {prev_aid})",
                                fam.kind
                            ),
                        )));
                    }
                    pctx.planned_family_writers.insert(fkey, actor_id);
                } else if let Some(pf) = pctx.planned_families.get(&out_spec.handle) {
                    if !pf.writable {
                        return Err(CallError::Refused(Refusal::new(
                            &pf.declared_kind,
                            "family_write",
                            RefusalReason::NotOwner,
                            "cannot claim writer ownership on a read-only family handle",
                        )));
                    }
                    if pf.ns.first() != Some(&MANAGED_FAMILY_NS_TAG) {
                        return Err(CallError::Refused(Refusal::new(
                            &pf.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            format!("family `{}` is not a managed writable family", pf.eff_kind),
                        )));
                    }
                    if let Some(existing_fam) = self.m.sys.lookup_family_scoped(&pf.eff_kind, &pf.ns)
                        && let Some(other) = *existing_fam.writer_actor.lock()
                        && !pctx.released_host_actors.contains(&other)
                        && self.m.sys.actors.lock().get(&other).is_some_and(|a| !a.done.is_set())
                    {
                        return Err(CallError::Refused(Refusal::new(
                            &pf.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            format!("family `{}` already has a writer actor (actor {other})", pf.eff_kind),
                        )));
                    }
                    let fkey = (pf.eff_kind.clone(), pf.ns.clone());
                    if let Some(&prev_aid) = pctx.planned_family_writers.get(&fkey)
                        && prev_aid != actor_id
                    {
                        return Err(CallError::Refused(Refusal::new(
                            &pf.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            format!(
                                "family `{}` already has a writer actor (planned actor {prev_aid})",
                                pf.eff_kind
                            ),
                        )));
                    }
                    pctx.planned_family_writers.insert(fkey, actor_id);
                } else if out_spec.handle != 0 {
                    return Err(CallError::InvalidHandle);
                }
            } else if let Some(hd) = self.handle(out_spec.handle) {
                let open = self.m.ask_handle(hd, write_dir(hd.shape)).map_err(CallError::Refused)?;
                if let Some(other) = self.slot_live_producer(open.core(), pctx.released_host_actors) {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (actor {other})", hd.label()),
                    )));
                }
                let skey = (hd.kind.clone(), hd.ns().to_vec(), hd.key().to_vec());
                if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                    && prev_aid != actor_id
                {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (planned actor {prev_aid})", hd.label()),
                    )));
                }
                pctx.planned_slot_producers.insert(skey, actor_id);
            } else if let Some(ph) = pctx.planned_handles.get(&out_spec.handle) {
                if !ph.own {
                    return Err(CallError::Refused(Refusal::new(
                        &ph.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "cannot produce on a slot owned by another module",
                    )));
                }
                if let Some(existing) = self.m.sys.lookup_ns(&ph.eff_kind, &ph.ns, &ph.key)
                    && let Some(other) = self.slot_live_producer(&existing, pctx.released_host_actors)
                {
                    return Err(CallError::Refused(Refusal::new(
                        &ph.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (actor {other})", existing.label()),
                    )));
                }
                let skey = (ph.eff_kind.clone(), ph.ns.clone(), ph.key.clone());
                if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                    && prev_aid != actor_id
                {
                    return Err(CallError::Refused(Refusal::new(
                        &ph.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (planned actor {prev_aid})", ph.eff_kind),
                    )));
                }
                pctx.planned_slot_producers.insert(skey, actor_id);
            } else if out_spec.handle != 0 {
                return Err(CallError::InvalidHandle);
            }
        }

        if spec.mode == SPAWN_MODE_FAMILY {
            if spec.family_handle != 0 {
                let fam_meta = if let Some(fe) = self.family_handle(spec.family_handle) {
                    Some((fe.kind().to_string(), fe.ns().to_vec(), fe.declared_kind.clone()))
                } else {
                    pctx.planned_families
                        .get(&spec.family_handle)
                        .map(|pf| (pf.eff_kind.clone(), pf.ns.clone(), pf.declared_kind.clone()))
                };
                let Some((eff_kind, ns, declared_kind)) = fam_meta else {
                    return Err(CallError::InvalidHandle);
                };
                self.m
                    .ask_any_row(&eff_kind, &ns, &[Dir::Read, Dir::Subscribe])
                    .map_err(|mut r| {
                        r.target = declared_kind;
                        CallError::Refused(r)
                    })?;
            } else {
                let eff_kind = self.m.resolve_imported_kind(&spec.family_kind);
                self.m
                    .ask_any_row(&eff_kind, &[], &[Dir::Read, Dir::Subscribe])
                    .map_err(CallError::Refused)?;
            }
        } else if spec.mode == SPAWN_MODE_GROUP {
            for t in &spec.triggers {
                if t.shape == "request" {
                    self.check_request_trigger_phase1(actor_id, t.handle, pctx)?;
                }
            }
        } else {
            let is_multi_watch = spec.mode == SPAWN_MODE_MULTI_WATCH
                || spec.triggers.len() > 1
                || spec.windows.iter().any(|&(_, is_w)| is_w)
                || spec.patterns.iter().any(|&(_, is_w)| is_w)
                || spec.triggers.first().is_some_and(|t| {
                    matches!(t.shape.as_str(), "window" | "pattern")
                        || (t.optional && matches!(t.shape.as_str(), "state" | "family"))
                });
            if !is_multi_watch
                && let Some(t) = spec.triggers.first()
                && t.shape == "request"
            {
                self.check_request_trigger_phase1(actor_id, t.handle, pctx)?;
            }
        }

        let targets = spec.declared_send_targets.clone();
        let distinct = targets.iter().collect::<HashSet<_>>().len() as i64;
        Ok((
            charge.saturating_add(distinct.saturating_mul(cost::EVENT_ITEM)),
            targets,
        ))
    }

    /// Remove a slot of the module's own, with what it was charged for.
    fn remove_own_slot(&mut self, hd: &Handle, why: &str) {
        if !hd.remove(&self.m, why) {
            return;
        }
        let id = hd.id();
        self.m.exports.lock().retain(|x| x.id != id);
        let slot = self.m.slot_charged.lock().remove(&id);
        let value = self.m.published_charged.lock().remove(&id);
        let charged = [self.inst_slot_charged.remove(&id), slot, value];
        for sc in charged.into_iter().flatten() {
            self.m.budget.release(&self.m, sc);
        }
    }

    fn rollback_outbox_phase2(&mut self, p2: &mut Phase2BatchState) {
        let ready = std::mem::take(&mut p2.ready_to_commit_turns);
        for (aid, pt) in ready {
            self.abort_pending_turn_value(aid, pt);
        }
        let touched = std::mem::take(&mut p2.touched_pending);
        for aid in touched {
            self.abort_pending_turn(aid);
        }
        for cid in p2.new_outbound.drain(..) {
            let _ = self.remove_outbound(cid);
        }
        for (core, cid) in p2.pass_claimed.drain(..) {
            self.m.sys.release(&core, self.pass_actor.id);
            self.pass_claimed.remove(&cid);
            self.pass_actor.produces.lock().retain(|x| !Arc::ptr_eq(x, &core));
        }
        let spawned: Vec<u32> = p2.spawned_actors.drain(..).rev().collect();
        for aid in spawned {
            self.stop_actor_subtree(aid);
            self.new_actors.retain(|&x| x != aid);
            self.stopped_actors.retain(|&x| x != aid);
        }
        let opened_handles: Vec<(u32, bool)> = p2.new_handles.drain(..).rev().collect();
        for (wid, created_owned_slot) in opened_handles {
            if let Some(hd) = self.handles.remove(&wid) {
                self.imported_handles.retain(|&x| x != wid);
                self.imported_state_handles.retain(|&x| x != wid);
                self.handle_bytes -= hd.charge;
                self.m.budget.release(&self.m, hd.charge);
                self.m.health.live_handles.fetch_sub(1, Ordering::Relaxed);
                if created_owned_slot {
                    self.remove_own_slot(&hd, "rolled back failed outbox");
                }
            }
        }
        let opened_families: Vec<(u32, bool)> = p2.new_families.drain(..).rev().collect();
        for (fh, newly_claimed_writable) in opened_families {
            if let Some(fe) = self.family_handles.remove(&fh) {
                self.family_handle_bytes -= fe.charge;
                self.m.budget.release(&self.m, fe.charge);
                if newly_claimed_writable {
                    let fc = self.m.owned_families.lock().remove(&fe.id());
                    if let Some(fc) = fc {
                        self.m.budget.release(&self.m, fc);
                    }
                    fe.release(&self.m, true);
                }
                if !self.family_handles.values().any(|other| other.id() == fe.id()) {
                    fe.let_go(&self.m);
                }
            }
        }
        if self.completions.len() > p2.prev_completions_len {
            self.completions.truncate(p2.prev_completions_len);
        }
        if self.completion_bytes > p2.prev_completion_bytes {
            let rel = self.completion_bytes - p2.prev_completion_bytes;
            self.completion_bytes = p2.prev_completion_bytes;
            self.m.budget.release(&self.m, rel);
        }
    }

    /// Everything in a batch is done, or nothing.
    ///
    /// The first look ([`Self::check_outbox`]) goes over all of it and changes nothing that anybody sees: names, permissions,
    /// owners, limits, sizes; a message takes its place in the queue, and the memory for the whole batch is reserved. Uses are
    /// counted against rate limits there too, each when nothing else of its op can be refused, and taken back if the batch is.
    /// The second ([`Self::apply_outbox_phase2`]) carries out what the first found. Nothing can be refused there any more, except
    /// that something is opened or spawned and somebody else was faster: then all writes of the batch are staged, and undone.
    pub(crate) fn apply_outbox(&mut self, outbox_bytes: &[u8], ctx: EntryContext) -> Result<(), BatchRefusal> {
        let mut used = Vec::new();
        self.batch_uses.clear();
        let applied = match self.check_outbox(outbox_bytes, ctx, &mut used) {
            Ok(None) => return Ok(()),
            Ok(Some(mut p2)) => self.apply_checked(outbox_bytes, ctx, &mut p2),
            Err(refusal) => Err(refusal),
        };
        *self.price.get_mut() = UNPRICED;
        let over = std::mem::take(self.credit.get_mut());
        self.m.budget.release(&self.m, over);
        used.append(&mut self.batch_uses);
        if applied.is_err() {
            self.m.grants.take_back(&self.m.name, used);
        }
        applied
    }

    /// The first look at a batch: `None` if there is nothing in it.
    fn check_outbox(
        &mut self,
        outbox_bytes: &[u8],
        ctx: EntryContext,
        used: &mut Vec<Used>,
    ) -> Result<Option<Phase2BatchState>, BatchRefusal> {
        self.reported_decode_fail_this_call = false;
        let ob_len = outbox_bytes.len() as u64;
        self.m.boundary.bytes_out.fetch_add(ob_len, Ordering::Relaxed);
        self.m.boundary.host_copy_bytes.fetch_add(ob_len, Ordering::Relaxed);
        let is_init_ctx = ctx == EntryContext::Init
            || (matches!(ctx, EntryContext::DeliverReplies { owner_actor: None }) && self.in_init);
        let is_stop_ctx = ctx == EntryContext::Stop || self.in_stop;
        let default_actor = match ctx {
            EntryContext::RunActor { actor_id, .. } => Some(actor_id),
            EntryContext::DeliverReplies { owner_actor } => owner_actor,
            EntryContext::Init | EntryContext::Stop => None,
        };
        if !is_init_ctx && !is_stop_ctx {
            let valid_default =
                default_actor.is_some_and(|aid| aid != 0 && self.actor_by_idx(aid).is_some_and(|ga| ga.alive));
            if !valid_default {
                return Err(BatchRefusal {
                    err: CallError::InvalidHandle,
                    affected_actor: default_actor,
                });
            }
        }

        if outbox_bytes.is_empty() {
            if !is_init_ctx && !is_stop_ctx {
                let has_waiter =
                    default_actor.is_some_and(|aid| self.outbound.values().any(|oe| oe.owner_actor() == Some(aid)));
                if let EntryContext::RunActor { actor_id: aid, token } = ctx
                    && token != 0
                    && !has_waiter
                {
                    return Err(BatchRefusal {
                        err: CallError::Decode("empty Outbox for RunActor request with no async waiter".into()),
                        affected_actor: Some(aid),
                    });
                }
                if let Some(aid) = default_actor
                    && self.pending_turns.contains_key(&aid)
                    && !has_waiter
                {
                    return Err(BatchRefusal {
                        err: CallError::Decode("missing OP_ACTOR_TURN_DONE for staged actor turn".into()),
                        affected_actor: Some(aid),
                    });
                }
            }
            self.release_entry_send_places(true);
            return Ok(None);
        }

        let mut stopped_in_batch: HashSet<u32> = HashSet::new();
        let mut setup_op_count: usize = 0;
        // Slots are taken away here, so what is there now says nothing about what may be opened.
        let mut frees_names = false;
        let (mut ops, mut writes) = (0, 0);
        let mut turns = Turns {
            at_once: false,
            set_up: ctx != EntryContext::Init && !self.in_init,
            ending: HashMap::new(),
        };
        let mut open_turns: HashSet<u32> = self.pending_turns.keys().copied().collect();
        {
            let mut pre = OutboxIter::new(outbox_bytes).map_err(|e| BatchRefusal {
                err: CallError::Decode(e.0),
                affected_actor: default_actor,
            })?;
            while let Some(op) = pre.next_op().map_err(|e| BatchRefusal {
                err: CallError::Decode(e.0),
                affected_actor: default_actor,
            })? {
                ops += 1;
                match op {
                    OpRef::StopActor { actor_id } => {
                        stopped_in_batch.insert(actor_id);
                    }
                    OpRef::OpenSlot { .. }
                    | OpRef::OpenFamily { .. }
                    | OpRef::OpenFamilyMember { .. }
                    | OpRef::SpawnActor { .. }
                    | OpRef::SpawnTimer { .. } => {
                        setup_op_count = setup_op_count.saturating_add(1);
                    }
                    OpRef::RemoveSlot { .. } => frees_names = true,
                    OpRef::Publish { .. } | OpRef::FamilyPut { .. } | OpRef::FamilyRemove { .. } => writes += 1,
                    OpRef::Call { actor_id, .. }
                    | OpRef::SendAsync { actor_id, .. }
                    | OpRef::FamilyRead { actor_id, .. }
                    | OpRef::Sleep { actor_id, .. }
                    | OpRef::RandomBytes { actor_id, .. }
                    | OpRef::RawProbe { actor_id, .. } => {
                        open_turns.insert(actor_id);
                    }
                    OpRef::ActorTurnDone { actor_id, committed } => {
                        // What was staged before, or while it waited, goes with it.
                        let direct = !open_turns.remove(&actor_id) && committed;
                        turns.ending.entry(actor_id).or_default().push_back(direct);
                    }
                    _ => {}
                }
            }
        }
        let has_setup_ops = setup_op_count > 0;
        turns.at_once = !has_setup_ops;
        let second = turns.clone();
        let mut found: VecDeque<(Found, i64)> = VecDeque::with_capacity(ops);
        // What the values cost that this batch has written so far. Only if there is more than one write to it.
        let follow = turns.at_once && writes + usize::from(!self.pending_turns.is_empty()) > 1;
        let mut written: HashMap<Written<'_>, i64> = HashMap::new();
        let mut staged_here: HashMap<u32, Vec<(Written<'_>, i64)>> = HashMap::new();
        let mut ended_here: HashSet<u32> = HashSet::new();
        // Slots that the batch takes away: what it writes to them afterwards goes nowhere.
        let mut taken_away: HashSet<u64> = HashSet::new();

        let mut iter1 = OutboxIter::new(outbox_bytes).map_err(|e| BatchRefusal {
            err: CallError::Decode(e.0),
            affected_actor: default_actor,
        })?;

        let mut planned_handles: HashMap<u32, PlannedHandle> = HashMap::new();
        let mut planned_families: HashMap<u32, PlannedFamily> = HashMap::new();
        let mut planned_windows: HashMap<u32, (u32, String, bool)> = HashMap::new();
        let mut planned_actors: HashMap<u32, Vec<u32>> = HashMap::new();
        let (mut new_handles, mut new_families) = (0, 0);
        let mut new_windows: HashSet<u32> = HashSet::new();
        let mut new_patterns: HashSet<u32> = HashSet::new();
        let mut new_targets: HashSet<(u32, u32)> = HashSet::new();
        let mut new_timers: HashSet<&str> = HashSet::new();
        // The actors whose turn is opened in this batch, which has its price.
        let mut staging: HashSet<u32> = self.pending_turns.keys().copied().collect();
        let mut planned_slot_producers: HashMap<(String, Vec<u8>, Vec<u8>), u32> = HashMap::new();
        let mut planned_family_writers: HashMap<(String, Vec<u8>), u32> = HashMap::new();
        let mut released_host_actors: HashSet<u64> = HashSet::new();
        let mut planned_pass_handles: HashSet<u32> = HashSet::new();
        let mut cancelled_cids: Vec<u64> = Vec::new();
        let mut batch_call_owners: Vec<(u64, u32)> = Vec::new();
        let mut sim_outbound_for_default: usize = default_actor.map_or(0, |aid| {
            self.outbound
                .values()
                .filter(|oe| oe.owner_actor() == Some(aid))
                .count()
        });
        let mut extra_outbound_by_actor: HashMap<u32, usize> = HashMap::new();
        let mut default_has_uncommitted: bool = default_actor.is_some_and(|aid| self.pending_turns.contains_key(&aid));
        let mut extra_uncommitted_actors: BTreeSet<u32> = BTreeSet::new();
        let mut saw_reply_for_run_token = false;
        let mut saw_halt_failed = false;
        let mut any_staged_commit = false;
        // What the batch takes up to here, less what it gave back; the most that it was; and what it was before this op.
        let mut batch_extra_budget: i64 = 0;
        let mut most: i64 = 0;
        let mut before: i64 = 0;
        // Ops that ask for memory of their own, and how much.
        let mut asks: Vec<(usize, i64)> = Vec::new();
        let mut total_state_fam_ops: u32 = 0;
        let mut has_send_or_emit = false;

        let refuse = |err: CallError| BatchRefusal {
            err,
            affected_actor: default_actor,
        };
        let check_write_actor = |actor_id: u32, planned_actors: &HashMap<u32, Vec<u32>>| -> Result<(), BatchRefusal> {
            if actor_id == 0 {
                if is_init_ctx {
                    Ok(())
                } else {
                    Err(BatchRefusal {
                        err: CallError::InvalidHandle,
                        affected_actor: default_actor,
                    })
                }
            } else if default_actor == Some(actor_id) || planned_actors.contains_key(&actor_id) {
                Ok(())
            } else {
                Err(BatchRefusal {
                    err: CallError::InvalidHandle,
                    affected_actor: default_actor,
                })
            }
        };

        while let Some(op) = iter1.next_op().map_err(|e| BatchRefusal {
            err: CallError::Decode(e.0),
            affected_actor: default_actor,
        })? {
            if let Some((_, price)) = found.back_mut() {
                *price = batch_extra_budget - before;
            }
            before = batch_extra_budget;
            most = most.max(before);
            found.push_back((Found::Nothing, 0));
            if is_stop_ctx {
                let stop_allowed = match op {
                    OpRef::NamedTimerCancel {
                        actor_id: 0,
                        staged: false,
                        ..
                    }
                    | OpRef::CancelCall { .. }
                    | OpRef::Reply { .. }
                    | OpRef::RemoveSlot { .. }
                    | OpRef::DropHandle { .. }
                    | OpRef::Log { .. }
                    | OpRef::NoteLogDropped { .. }
                    | OpRef::NoteClockUsed { .. } => true,
                    OpRef::ActorTurnDone {
                        actor_id,
                        committed: false,
                    } => actor_id != 0 && self.actor_by_idx(actor_id).is_some_and(|ga| ga.alive),
                    OpRef::StopActor { actor_id } => actor_id != 0,
                    _ => false,
                };
                if !stop_allowed {
                    return Err(BatchRefusal {
                        err: CallError::InvalidHandle,
                        affected_actor: None,
                    });
                }
            }
            // Setup accepts all its declarations together. Later opens belong to
            // the actor whose outbox contains them, even if it waits before committing.
            if let Some(actor) = default_actor
                && !self.in_init
                && declares_owner(&op)
            {
                default_has_uncommitted = true;
                if staging.insert(actor) {
                    batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                }
                batch_extra_budget = batch_extra_budget.saturating_add(DECLARATION);
            }
            match op {
                OpRef::OpenSlot {
                    handle,
                    kind,
                    shape,
                    ns,
                    key,
                    flags,
                    shape_fp,
                } => {
                    let known = OPEN_FLAG_DECLARE
                        | OPEN_FLAG_PRIVATE
                        | OPEN_FLAG_OPTIONAL
                        | OPEN_FLAG_DYNAMIC_INSTANCE
                        | OPEN_FLAG_EXISTING_ONLY;
                    if (flags & !known) != 0 {
                        return Err(BatchRefusal {
                            err: CallError::Refused(Refusal::new(
                                cut(kind, MAX_KIND_LEN),
                                "open",
                                RefusalReason::NoGrant,
                                format!("unknown slot open flag bits 0x{flags:x}"),
                            )),
                            affected_actor: default_actor,
                        });
                    }
                    if handle == 0
                        || handle > MAX_WIRE_ID
                        || kind.is_empty()
                        || kind.len() > MAX_KIND_LEN
                        || ns.len() > MAX_KEY_LEN
                        || key.len() > MAX_KEY_LEN
                    {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    let is_priv = (flags & OPEN_FLAG_PRIVATE) != 0;
                    let eff_ns = self.effective_ns(ns, is_priv);
                    if let Err(r) = self.m.may_name(&Place::named(kind, &eff_ns, key), Dir::Read) {
                        return Err(BatchRefusal {
                            err: CallError::Refused(r),
                            affected_actor: default_actor,
                        });
                    }
                    let own = (flags & OPEN_FLAG_DECLARE) != 0 || is_priv;
                    let resolved = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                    let eff = self.kind_to_open(&resolved, own, is_priv);
                    let place = Place::named(&eff, &eff_ns, key);
                    let permitted = self
                        .check_open_slot(&place, &resolved, shape, flags, shape_fp, frees_names)
                        .map_err(refuse)?;
                    if !self.handles.contains_key(&handle)
                        && !self.absent_handles.contains_key(&handle)
                        && !planned_handles.contains_key(&handle)
                    {
                        new_handles += 1;
                        if self.handles.len() + self.absent_handles.len() + new_handles > self.m.caps.max_handles {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::Full));
                        }
                    }
                    if !permitted || frees_names || self.m.sys.lookup_ns(&eff, &eff_ns, key).is_none() {
                        batch_extra_budget =
                            batch_extra_budget.saturating_add(slot_alloc_cost(eff.len(), eff_ns.len(), key.len()));
                    }
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::HANDLE)
                        .saturating_add(eff.len() as i64);
                    planned_handles.insert(
                        handle,
                        PlannedHandle {
                            declared_kind: resolved,
                            eff_kind: eff,
                            shape,
                            ns: eff_ns,
                            key: key.to_vec(),
                            own,
                        },
                    );
                }
                OpRef::OpenFamily {
                    fh,
                    kind,
                    ns,
                    flags,
                    shape_fp,
                } => {
                    let known = FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL | FAM_FLAG_MSG | FAM_FLAG_DYNAMIC_INSTANCE;
                    if (flags & !known) != 0 {
                        return Err(BatchRefusal {
                            err: CallError::Refused(Refusal::new(
                                cut(kind, MAX_KIND_LEN),
                                "open",
                                RefusalReason::NoGrant,
                                format!("unknown family open flag bits 0x{flags:x}"),
                            )),
                            affected_actor: default_actor,
                        });
                    }
                    if fh == 0
                        || fh > MAX_WIRE_ID
                        || kind.is_empty()
                        || kind.len() > MAX_KIND_LEN
                        || ns.len() > MAX_KEY_LEN
                    {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    if let Err(r) = self.m.may_name(&Place::named(kind, ns, &[]), Dir::Read) {
                        return Err(BatchRefusal {
                            err: CallError::Refused(r),
                            affected_actor: default_actor,
                        });
                    }
                    let writable = (flags & FAM_FLAG_WRITABLE) != 0;
                    let resolved = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                    let eff = if writable {
                        resolved.clone()
                    } else {
                        self.m.resolve_imported_kind(&resolved)
                    };
                    let own = writable || self.m.name_is_own(&eff);
                    self.check_open_family(&eff, &resolved, ns, flags, shape_fp, frees_names)
                        .map_err(refuse)?;
                    if !self.family_handles.contains_key(&fh) && !planned_families.contains_key(&fh) {
                        new_families += 1;
                        if self.family_handles.len() + new_families > self.m.caps.max_family_handles {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::Full));
                        }
                    }
                    let name = (eff.len() + ns.len()) as i64;
                    let there = self.m.sys.lookup_family_scoped(&eff, ns);
                    let owned = there.is_some_and(|f| self.m.owned_families.lock().contains_key(&f.id));
                    if writable && !owned {
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::FAMILY_IDX).saturating_add(name);
                    }
                    batch_extra_budget = batch_extra_budget.saturating_add(cost::HANDLE).saturating_add(name);
                    planned_families.insert(
                        fh,
                        PlannedFamily {
                            declared_kind: resolved,
                            eff_kind: eff,
                            ns: ns.to_vec(),
                            writable,
                            own,
                        },
                    );
                }
                OpRef::OpenFamilyMember {
                    handle,
                    fh,
                    kind,
                    shape,
                    key,
                } => {
                    if handle == 0 || handle > MAX_WIRE_ID || kind.len() > MAX_KIND_LEN || key.len() > MAX_KEY_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    let live = self.family_handle(fh).filter(|_| !planned_families.contains_key(&fh));
                    let (declared_kind, eff_kind, ns, own) = if let Some(fe) = live {
                        (
                            fe.declared_kind.clone(),
                            fe.kind().to_string(),
                            fe.ns().to_vec(),
                            fe.writable || self.m.owns_family_of(fe),
                        )
                    } else if let Some(pf) = planned_families.get(&fh) {
                        (pf.declared_kind.clone(), pf.eff_kind.clone(), pf.ns.clone(), pf.own)
                    } else {
                        let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let eff = self.m.resolve_imported_kind(&rk);
                        (rk, eff, Vec::new(), false)
                    };
                    // What cannot be opened leaves the module without the handle, and does not refuse the batch.
                    if !self.handles.contains_key(&handle) && !planned_handles.contains_key(&handle) {
                        new_handles += 1;
                    }
                    let place = Place::named(&eff_kind, &ns, key);
                    if frees_names
                        || self.m.sys.lookup_ns(&eff_kind, &ns, key).is_none()
                        || !(own || self.m.looks(&place, shape_dir(shape_name(shape))))
                    {
                        batch_extra_budget =
                            batch_extra_budget.saturating_add(slot_alloc_cost(eff_kind.len(), ns.len(), key.len()));
                    }
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::HANDLE)
                        .saturating_add(eff_kind.len() as i64);
                    planned_handles.insert(
                        handle,
                        PlannedHandle {
                            declared_kind,
                            eff_kind,
                            shape,
                            ns,
                            key: key.to_vec(),
                            own,
                        },
                    );
                }
                OpRef::RegisterWindow {
                    window_id,
                    fh,
                    kind,
                    optional,
                    limit,
                    ref range,
                    ..
                } => {
                    let max = self.m.caps.max_window_rows;
                    if kind.len() > MAX_KIND_LEN || range.size() > 2 * MAX_KEY_LEN + 16 || limit > max {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::Failed(format!(
                                "a window over `{}` may hold up to {max} rows, not {limit}",
                                cut(kind, MAX_KIND_LEN)
                            )),
                            affected_actor: default_actor,
                        });
                    }
                    if window_id > 0 && window_id <= MAX_WIRE_ID {
                        if !self.windows.contains_key(&window_id) && new_windows.insert(window_id) {
                            let there = self.windows.len() + new_windows.len();
                            if there > self.m.caps.max_windows {
                                self.m.account.inc_refused();
                                return Err(refuse(CallError::Full));
                            }
                        }
                        let resolved_declared = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let (kind_len, ns_len) = match (self.family_handle(fh), planned_families.get(&fh)) {
                            (_, Some(pf)) => (pf.eff_kind.len(), pf.ns.len()),
                            (Some(fe), None) => (fe.kind().len(), fe.ns().len()),
                            (None, None) => (self.m.resolve_imported_kind(&resolved_declared).len(), 1),
                        };
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::SUBSCRIPTION)
                            .saturating_add((kind_len + ns_len + range.size()) as i64);
                        planned_windows.insert(window_id, (fh, resolved_declared, optional));
                    }
                }
                OpRef::RegisterPattern {
                    pattern_id,
                    pattern,
                    suffix_kind,
                    dir,
                    ..
                } => {
                    if Dir::parse(dir).is_none() || pattern_id == 0 || pattern_id > MAX_WIRE_ID {
                        continue;
                    }
                    if pattern.len() > MAX_KIND_LEN || suffix_kind.len() > MAX_KIND_LEN {
                        self.m.account.inc_refused();
                        return Err(refuse(CallError::OutOfMemory));
                    }
                    if !self.patterns.contains_key(&pattern_id) && new_patterns.insert(pattern_id) {
                        let there = self.patterns.len() + new_patterns.len();
                        if there > self.m.caps.max_patterns {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::Full));
                        }
                    }
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::SUBSCRIPTION)
                        .saturating_add((pattern.len() + suffix_kind.len()) as i64);
                }
                OpRef::PassWatchers { raw_u32_le } => {
                    if raw_u32_le.len() / 4 > self.m.caps.max_handles {
                        self.m.account.inc_refused();
                        return Err(refuse(CallError::Full));
                    }
                    for chunk in raw_u32_le.as_chunks::<4>().0 {
                        let wid = u32::from_le_bytes(*chunk);
                        if wid == 0 {
                            continue;
                        }
                        if let Some(hd) = self.handle(wid) {
                            if hd.shape == "state"
                                && let Some(open) = self.m.look_handle(hd, Dir::Publish)
                                && self.slot_live_producer(open.core(), &released_host_actors).is_none()
                            {
                                planned_pass_handles.insert(wid);
                            }
                        } else if let Some(ph) = planned_handles.get(&wid)
                            && ph.own
                            && ph.shape == SHAPE_STATE
                        {
                            planned_pass_handles.insert(wid);
                        }
                    }
                }
                OpRef::SpawnActor { actor_id, spec_bytes } => {
                    let already_alive = self
                        .actor_by_idx(actor_id)
                        .is_some_and(|ga| ga.alive && !released_host_actors.contains(&ga.rec.id));
                    if actor_id == 0
                        || actor_id > MAX_WIRE_ID
                        || planned_actors.contains_key(&actor_id)
                        || already_alive
                    {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    if spec_bytes.len() > MAX_SPEC_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    let there = self.actors.len().saturating_sub(released_host_actors.len()) + planned_actors.len();
                    if there >= self.m.caps.max_actors {
                        self.m.account.inc_refused();
                        return Err(refuse(CallError::Full));
                    }
                    let spec = SpawnSpecV2::from_bytes(spec_bytes).map_err(|e| BatchRefusal {
                        err: CallError::Decode(e.0),
                        affected_actor: default_actor,
                    })?;
                    let mut pctx = Phase1SpawnCtx {
                        is_init_ctx,
                        planned_handles: &planned_handles,
                        planned_families: &planned_families,
                        planned_windows: &planned_windows,
                        released_host_actors: &released_host_actors,
                        planned_slot_producers: &mut planned_slot_producers,
                        planned_family_writers: &mut planned_family_writers,
                    };
                    let (charge, targets) =
                        self.validate_spawn_actor_phase1(actor_id, &spec, &mut pctx)
                            .map_err(|e| BatchRefusal {
                                err: e,
                                affected_actor: default_actor,
                            })?;
                    batch_extra_budget = batch_extra_budget.saturating_add(charge);
                    planned_actors.insert(actor_id, targets);
                }
                OpRef::SpawnTimer {
                    actor_id,
                    handle,
                    msg,
                    delay_ms,
                    ..
                } => {
                    let already_alive = self
                        .actor_by_idx(actor_id)
                        .is_some_and(|ga| ga.alive && !released_host_actors.contains(&ga.rec.id));
                    if actor_id == 0
                        || actor_id > MAX_WIRE_ID
                        || planned_actors.contains_key(&actor_id)
                        || already_alive
                    {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    if msg.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    let there = self.actors.len().saturating_sub(released_host_actors.len()) + planned_actors.len();
                    if there >= self.m.caps.max_actors {
                        self.m.account.inc_refused();
                        return Err(refuse(CallError::Full));
                    }
                    self.check_delay(delay_ms).map_err(refuse)?;
                    let planned = planned_handles.get(&handle);
                    used.extend(self.ask_timer(handle, planned).map_err(refuse)?);
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::ACTOR)
                        .saturating_add(cost::TIMER)
                        .saturating_add(msg.len() as i64);
                    planned_actors.insert(actor_id, Vec::new());
                }
                OpRef::StopActor { actor_id } => {
                    let valid = actor_id != 0
                        && (is_stop_ctx
                            || self.actor_by_idx(actor_id).is_some_and(|ga| ga.alive)
                            || planned_actors.contains_key(&actor_id));
                    if !valid {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    self.collect_actor_subtree_host_ids(actor_id, &mut released_host_actors);
                    // What was open of its turns, and of its children's, is undone.
                    staging.clear();
                    if let Some(ga) = default_actor.and_then(|aid| self.actor_by_idx(aid))
                        && released_host_actors.contains(&ga.rec.id)
                    {
                        staged_here.remove(&ga.idx);
                        ended_here.insert(ga.idx);
                    }
                    if default_actor != Some(actor_id) {
                        planned_actors.remove(&actor_id);
                        extra_uncommitted_actors.remove(&actor_id);
                        planned_slot_producers.retain(|_, &mut aid| aid != actor_id);
                        planned_family_writers.retain(|_, &mut aid| aid != actor_id);
                    }
                }
                OpRef::RemoveSlot { handle } => {
                    taken_away.extend(self.handle(handle).filter(|hd| hd.declared()).map(Handle::id));
                }
                OpRef::DeclareSendTarget { actor_id, handle } => {
                    if self.handle(handle).is_none() && !planned_handles.contains_key(&handle) {
                        return Err(refuse(CallError::InvalidHandle));
                    }
                    let declared = match self.actor_by_idx(actor_id) {
                        _ if actor_id == 0 => Some(&self.pass_declared_targets),
                        Some(ga) if ga.alive => Some(&ga.declared_targets),
                        _ => None,
                    };
                    let planned = planned_actors.get(&actor_id).is_some_and(|t| t.contains(&handle));
                    if !planned
                        && declared.is_none_or(|d| !d.contains_key(&handle))
                        && new_targets.insert((actor_id, handle))
                    {
                        let there = declared.map_or(0, BTreeMap::len);
                        let more = new_targets.iter().filter(|(a, _)| *a == actor_id).count();
                        if there + more > self.m.caps.max_declared_targets_per_actor {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::Full));
                        }
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::EVENT_ITEM);
                    }
                    if actor_id == 0 {
                        if !is_init_ctx {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: default_actor,
                            });
                        }
                    } else if let Some(targets) = planned_actors.get_mut(&actor_id) {
                        if targets.len() >= self.m.caps.max_declared_targets_per_actor {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::Full,
                                affected_actor: default_actor,
                            });
                        }
                        if !targets.contains(&handle) {
                            targets.push(handle);
                        }
                    } else if !self.actor_by_idx(actor_id).is_some_and(|ga| ga.alive) {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                }
                OpRef::Publish {
                    actor_id,
                    handle,
                    init_only,
                    val,
                } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    total_state_fam_ops = total_state_fam_ops.saturating_add(1);
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = true;
                    } else if actor_id != 0 {
                        extra_uncommitted_actors.insert(actor_id);
                    }
                    let aff = default_actor;
                    if val.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    let staged = !turns.direct(actor_id);
                    if let Some(hd) = self.handle(handle).filter(|_| !planned_handles.contains_key(&handle)) {
                        let open = match self.m.ask_handle(hd, Dir::Publish) {
                            Ok(open) => open,
                            Err(r) => {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: aff,
                                });
                            }
                        };
                        let core = open.core();
                        if init_only && !is_init_ctx && self.slot_live_producer(core, &released_host_actors).is_some() {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    &hd.declared_kind,
                                    "publish",
                                    RefusalReason::NotOwner,
                                    "init_only state seeding is only valid during slot creation before a producer claims the slot",
                                )),
                                affected_actor: aff,
                            });
                        }
                        if !init_only && !is_init_ctx {
                            let is_pass =
                                self.pass_claimed.contains(&core.id) || planned_pass_handles.contains(&handle);
                            let is_prod = !core.is_family_managed()
                                && (self
                                    .actor_by_idx(actor_id)
                                    .is_some_and(|ga| *core.producer.lock() == Some(ga.rec.id))
                                    || (!planned_slot_producers.is_empty()
                                        && planned_slot_producers.get(&(
                                            core.kind.to_string(),
                                            core.family_ns.clone(),
                                            core.key.clone(),
                                        )) == Some(&actor_id)));
                            if !is_pass && !is_prod {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(Refusal::new(
                                        &hd.declared_kind,
                                        "publish",
                                        RefusalReason::NotOwner,
                                        "only the single registered producer actor may publish to this state slot",
                                    )),
                                    affected_actor: aff,
                                });
                            }
                        }
                        if core.is_gone() {
                            return Err(BatchRefusal {
                                err: CallError::Gone("state slot removed".into()),
                                affected_actor: aff,
                            });
                        }
                        let id: Written<'_> = (core.id, Default::default());
                        let next = cost::STATE_VALUE.saturating_add(val.len() as i64);
                        // What costs nothing: to set what is there already.
                        let staged_before = || {
                            let earlier = self.pending_turns.get(&actor_id);
                            earlier.is_some_and(|pt| pt.state_ops.contains_key(&core.id))
                                || staged_here
                                    .get(&actor_id)
                                    .is_some_and(|s| s.iter().any(|(i, _)| *i == id))
                        };
                        let idle = init_only
                            && (open.state().is_some_and(|s| s.latest().is_some())
                                || written.contains_key(&id)
                                || (staged && staged_before()));
                        let idle = idle || taken_away.contains(&core.id);
                        if !idle && staged {
                            if staging.insert(actor_id) {
                                batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                            }
                            batch_extra_budget = batch_extra_budget.saturating_add(next);
                            if follow {
                                staged_here.entry(actor_id).or_default().push((id, next));
                            }
                        } else if !idle {
                            let prev = written
                                .get(&id)
                                .copied()
                                .unwrap_or_else(|| self.m.published_charged.lock().get(&core.id).copied().unwrap_or(0));
                            batch_extra_budget += next - prev;
                            if follow {
                                written.insert(id, next);
                            }
                        }
                        if let Some((f, _)) = found.back_mut() {
                            *f = Found::Slot(open);
                        }
                    } else if let Some(ph) = planned_handles.get(&handle) {
                        if ph.shape != SHAPE_STATE || !ph.own {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: aff,
                            });
                        }
                        if !init_only && !is_init_ctx {
                            let is_pass = planned_pass_handles.contains(&handle);
                            let is_prod =
                                planned_slot_producers.get(&(ph.eff_kind.clone(), ph.ns.clone(), ph.key.clone()))
                                    == Some(&actor_id);
                            if !is_pass && !is_prod {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(Refusal::new(
                                        &ph.declared_kind,
                                        "publish",
                                        RefusalReason::NotOwner,
                                        "only the single registered producer actor may publish to this state slot",
                                    )),
                                    affected_actor: aff,
                                });
                            }
                        }
                        if staging.insert(actor_id) {
                            batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                        }
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::STATE_VALUE)
                            .saturating_add(val.len() as i64);
                    } else {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
                }
                OpRef::FamilyPut { actor_id, fh, key, val } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    total_state_fam_ops = total_state_fam_ops.saturating_add(1);
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = true;
                    } else if actor_id != 0 {
                        extra_uncommitted_actors.insert(actor_id);
                    }
                    let aff = default_actor;
                    if key.len() > MAX_KEY_LEN || val.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    let staged = !turns.direct(actor_id);
                    if staged && staging.insert(actor_id) {
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                    }
                    if let Some(fe) = self.family_handle(fh).filter(|_| !planned_families.contains_key(&fh)) {
                        let fam = match self.m.ask_family_write(fe) {
                            Ok(fam) => fam,
                            Err(r) => {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: aff,
                                });
                            }
                        };
                        if !is_init_ctx {
                            let is_writer = self
                                .actor_by_idx(actor_id)
                                .is_some_and(|ga| *fam.writer_actor.lock() == Some(ga.rec.id))
                                || (!planned_family_writers.is_empty()
                                    && planned_family_writers.get(&(fam.kind.to_string(), fam.ns.clone()))
                                        == Some(&actor_id));
                            if !is_writer {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(Refusal::new(
                                        &fe.declared_kind,
                                        "family_write",
                                        RefusalReason::NotOwner,
                                        "only the single registered writer actor may mutate this family",
                                    )),
                                    affected_actor: aff,
                                });
                            }
                        }
                        let bad_existing = {
                            let idx = fam.keys.lock();
                            if let Some(existing) = idx.get(key) {
                                (!existing.is_family_managed()
                                    || existing.visibility() == Visibility::Private
                                    || existing.producer.lock().is_some()
                                    || existing.family_ns != fam.ns
                                    || *existing.owner.lock() != self.m.scope)
                                    .then(|| existing.label())
                            } else {
                                drop(idx);
                                self.m.sys.lookup_ns(&fam.kind, &fam.ns, key).and_then(|existing| {
                                    (!existing.is_family_managed()
                                        || existing.visibility() == Visibility::Private
                                        || existing.producer.lock().is_some()
                                        || existing.family_ns != fam.ns
                                        || *existing.owner.lock() != self.m.scope)
                                        .then(|| existing.label())
                                })
                            }
                        };
                        if let Some(lbl) = bad_existing {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    lbl,
                                    "family_write",
                                    RefusalReason::NotOwner,
                                    "family write refused: target slot is not owned and managed by this family",
                                )),
                                affected_actor: aff,
                            });
                        }
                        let new_cost = family_entry_cost(&fam, key.len(), val.len());
                        let id: Written<'_> = (fam.id, key.into());
                        if staged {
                            batch_extra_budget = batch_extra_budget.saturating_add(new_cost);
                            if follow {
                                staged_here.entry(actor_id).or_default().push((id, new_cost));
                            }
                        } else {
                            let prev = written.get(&id).copied();
                            batch_extra_budget += new_cost - prev.unwrap_or_else(|| self.m.row_charged(fam.id, key));
                            if follow {
                                written.insert(id, new_cost);
                            }
                        }
                        let later = Later::Family(fam.clone(), fe.write_dir());
                        if let Some((f, _)) = found.back_mut() {
                            *f = Found::Family(fam, later);
                        }
                    } else if let Some(pf) = planned_families.get(&fh) {
                        if !pf.writable {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: aff,
                            });
                        }
                        if !is_init_ctx
                            && planned_family_writers.get(&(pf.eff_kind.clone(), pf.ns.clone())) != Some(&actor_id)
                        {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    &pf.declared_kind,
                                    "family_write",
                                    RefusalReason::NotOwner,
                                    "only the single registered writer actor may mutate this family",
                                )),
                                affected_actor: aff,
                            });
                        }
                        let new_cost = cost::FAMILY_ENTRY
                            .saturating_add((key.len() as i64).saturating_mul(4))
                            .saturating_add((pf.ns.len() as i64).saturating_mul(3))
                            .saturating_add(pf.eff_kind.len() as i64)
                            .saturating_add(val.len() as i64)
                            .saturating_add(cost::STATE_VALUE);
                        batch_extra_budget = batch_extra_budget.saturating_add(new_cost);
                    } else {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
                }
                OpRef::FamilyRemove { actor_id, fh, key } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    total_state_fam_ops = total_state_fam_ops.saturating_add(1);
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = true;
                    } else if actor_id != 0 {
                        extra_uncommitted_actors.insert(actor_id);
                    }
                    let aff = default_actor;
                    if key.len() > MAX_KEY_LEN {
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    let staged = !turns.direct(actor_id);
                    if staged && staging.insert(actor_id) {
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                    }
                    if staged {
                        batch_extra_budget = batch_extra_budget.saturating_add(staged_remove_cost(key.len()));
                    }
                    if let Some(fe) = self.family_handle(fh).filter(|_| !planned_families.contains_key(&fh)) {
                        let fam = match self.m.ask_family_write(fe) {
                            Ok(fam) => fam,
                            Err(r) => {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: aff,
                                });
                            }
                        };
                        if !is_init_ctx {
                            let is_writer = self
                                .actor_by_idx(actor_id)
                                .is_some_and(|ga| *fam.writer_actor.lock() == Some(ga.rec.id))
                                || (!planned_family_writers.is_empty()
                                    && planned_family_writers.get(&(fam.kind.to_string(), fam.ns.clone()))
                                        == Some(&actor_id));
                            if !is_writer {
                                return Err(BatchRefusal {
                                    err: CallError::Refused(Refusal::new(
                                        &fe.declared_kind,
                                        "family_write",
                                        RefusalReason::NotOwner,
                                        "only the single registered writer actor may mutate this family",
                                    )),
                                    affected_actor: aff,
                                });
                            }
                        }
                        let id: Written<'_> = (fam.id, key.into());
                        if staged && follow {
                            staged_here.entry(actor_id).or_default().push((id, 0));
                        } else if !staged {
                            let prev = written.get(&id).copied();
                            batch_extra_budget -= prev.unwrap_or_else(|| self.m.row_charged(fam.id, key));
                            if follow {
                                written.insert(id, 0);
                            }
                        }
                        let later = Later::Family(fam.clone(), fe.write_dir());
                        if let Some((f, _)) = found.back_mut() {
                            *f = Found::Family(fam, later);
                        }
                    } else if let Some(pf) = planned_families.get(&fh) {
                        if !pf.writable {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: aff,
                            });
                        }
                        if !is_init_ctx
                            && planned_family_writers.get(&(pf.eff_kind.clone(), pf.ns.clone())) != Some(&actor_id)
                        {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    &pf.declared_kind,
                                    "family_write",
                                    RefusalReason::NotOwner,
                                    "only the single registered writer actor may mutate this family",
                                )),
                                affected_actor: aff,
                            });
                        }
                    } else {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
                }
                OpRef::Emit { actor_id, handle, val } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    has_send_or_emit = true;
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = true;
                    } else if actor_id != 0 {
                        extra_uncommitted_actors.insert(actor_id);
                    }
                    let aff = default_actor;
                    if val.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    let staged = !turns.direct(actor_id);
                    let open = match self.handle(handle) {
                        _ if planned_handles.contains_key(&handle) => None,
                        Some(hd) if hd.shape == "event" && !hd.is_gone() => {
                            let asked = self.m.ask_handle(hd, Dir::Emit);
                            Some(asked.map_err(|r| refuse(CallError::Refused(r)))?)
                        }
                        _ => return Err(refuse(CallError::InvalidHandle)),
                    };
                    let planned = |ph: &PlannedHandle| ph.own && ph.shape == SHAPE_EVENT;
                    if open.is_none() && !planned_handles.get(&handle).is_some_and(planned) {
                        return Err(refuse(CallError::InvalidHandle));
                    }
                    if staged {
                        if staging.insert(actor_id) {
                            batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                        }
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                    }
                    let heard = open
                        .as_ref()
                        .and_then(Open::event)
                        .is_some_and(|e| e.subscriber_count() > 0);
                    if staged || heard {
                        batch_extra_budget = batch_extra_budget.saturating_add(val.len() as i64);
                    }
                    if let (Some((f, _)), Some(open)) = (found.back_mut(), open) {
                        *f = Found::Slot(open);
                    }
                }
                OpRef::Send { actor_id, handle, val } => {
                    if actor_id == 0 && !is_init_ctx {
                        let _ = self.try_rebind_handle(handle);
                        let err = if let Some(hd) = self.handle(handle) {
                            CallError::Refused(Refusal::new(
                                &hd.declared_kind,
                                "call",
                                RefusalReason::UndeclaredSendTarget,
                                "sync send outside module setup requires an active actor with a declared target",
                            ))
                        } else {
                            CallError::InvalidHandle
                        };
                        return Err(BatchRefusal {
                            err,
                            affected_actor: default_actor,
                        });
                    }
                    check_write_actor(actor_id, &planned_actors)?;
                    has_send_or_emit = true;
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = true;
                    } else if actor_id != 0 {
                        extra_uncommitted_actors.insert(actor_id);
                    }
                    let aff = default_actor;
                    if val.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    if !turns.direct(actor_id) && staging.insert(actor_id) {
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                    }
                    let _ = self.try_rebind_handle(handle);
                    if let Some(hd) = self.handle(handle).filter(|_| !planned_handles.contains_key(&handle)) {
                        let open = self
                            .m
                            .may_handle(hd, Dir::Call)
                            .map_err(|r| refuse(CallError::Refused(r)))?;
                        let undeclared = || {
                            refuse(CallError::Refused(Refusal::new(
                                &hd.declared_kind,
                                "call",
                                RefusalReason::UndeclaredSendTarget,
                                "target was not declared on this actor",
                            )))
                        };
                        let mut sender = 0;
                        if actor_id != 0 {
                            if let Some(ga) = self.actor_by_idx(actor_id) {
                                sender = ga.rec.id;
                                let win = ga.declared_targets.get(&handle).ok_or_else(undeclared)?;
                                if win.places.as_ref().is_none_or(|p| p.left == 0) {
                                    return Err(refuse(CallError::Full));
                                }
                            } else if let Some(targets) = planned_actors.get(&actor_id) {
                                if !targets.contains(&handle) {
                                    return Err(undeclared());
                                }
                                if !is_init_ctx {
                                    return Err(refuse(CallError::Full));
                                }
                            } else {
                                return Err(refuse(CallError::InvalidHandle));
                            }
                        }
                        if let Some(err) = self.m.sys.call_target_error(open.core(), sender) {
                            return Err(refuse(err));
                        }
                        // It has its place from here on, or gives it back if the batch is refused.
                        let staged = self.place_message(actor_id, handle, &open, val).map_err(refuse)?;
                        used.extend(self.m.use_open(&open, Dir::Call).map_err(refuse)?);
                        if let Some((f, _)) = found.back_mut() {
                            *f = Found::Message(open, staged);
                        }
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::ENVELOPE)
                            .saturating_add(val.len() as i64);
                    } else if let Some(ph) = planned_handles.get(&handle) {
                        if actor_id != 0 && !is_init_ctx {
                            return Err(refuse(CallError::Full));
                        }
                        used.extend(ph.ask_call(&self.m).map_err(refuse)?);
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::ENVELOPE)
                            .saturating_add(val.len() as i64);
                    } else if let Some((eff, ns, key, declared)) = self.absent_handles.get(&handle).cloned() {
                        let open = self
                            .may_target(
                                actor_id,
                                &eff,
                                &ns,
                                &key,
                                &declared,
                                "has no live listener for this key",
                            )
                            .map_err(refuse)?;
                        if actor_id != 0 {
                            return Err(refuse(CallError::Refused(Refusal::new(
                                &declared,
                                "call",
                                RefusalReason::UndeclaredSendTarget,
                                "target was not declared on this actor",
                            ))));
                        }
                        let staged = self.place_message(actor_id, handle, &open, val).map_err(refuse)?;
                        used.extend(self.m.use_open(&open, Dir::Call).map_err(refuse)?);
                        if let Some((f, _)) = found.back_mut() {
                            *f = Found::Message(open, staged);
                        }
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::ENVELOPE)
                            .saturating_add(val.len() as i64);
                    } else {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
                }
                OpRef::NamedTimerArm {
                    actor_id,
                    staged,
                    timer_key,
                    handle,
                    msg,
                    delay_ms,
                } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    if staged {
                        if default_actor == Some(actor_id) {
                            default_has_uncommitted = true;
                        } else if actor_id != 0 {
                            extra_uncommitted_actors.insert(actor_id);
                        }
                    }
                    let aff = default_actor;
                    if timer_key.len() > MAX_KEY_LEN || msg.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: aff,
                        });
                    }
                    self.check_delay(delay_ms).map_err(refuse)?;
                    if !self.m.has_named_timer(timer_key) && new_timers.insert(timer_key) {
                        let there = self.m.named_timers() + new_timers.len();
                        if there > self.m.caps.max_named_timers {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::Full));
                        }
                    }
                    if !turns.timer_direct(actor_id, staged) && staging.insert(actor_id) {
                        batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                    }
                    let planned = planned_handles.get(&handle);
                    used.extend(self.ask_timer(handle, planned).map_err(refuse)?);
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::TIMER)
                        .saturating_add(timer_key.len() as i64)
                        .saturating_add(msg.len() as i64);
                }
                OpRef::NamedTimerCancel {
                    actor_id,
                    staged,
                    timer_key,
                } => {
                    if timer_key.len() > MAX_KEY_LEN {
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    if !is_stop_ctx {
                        check_write_actor(actor_id, &planned_actors)?;
                        if staged {
                            if default_actor == Some(actor_id) {
                                default_has_uncommitted = true;
                            } else if actor_id != 0 {
                                extra_uncommitted_actors.insert(actor_id);
                            }
                        }
                    }
                    if !turns.timer_direct(actor_id, staged) {
                        if staging.insert(actor_id) {
                            batch_extra_budget = batch_extra_budget.saturating_add(cost::ENVELOPE);
                        }
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::ENVELOPE)
                            .saturating_add(timer_key.len() as i64);
                    }
                }
                OpRef::Call { actor_id, call_id, .. }
                | OpRef::FamilyRead { actor_id, call_id, .. }
                | OpRef::Sleep { actor_id, call_id, .. }
                | OpRef::RandomBytes { actor_id, call_id, .. }
                | OpRef::RawProbe { actor_id, call_id, .. } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    if !self.outbound.contains_key(&call_id)
                        && !batch_call_owners.iter().any(|&(cid, _)| cid == call_id)
                        && self.outbound.len().saturating_add(batch_call_owners.len()) >= self.m.caps.max_outbound_calls
                    {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::Full,
                            affected_actor: default_actor,
                        });
                    }
                    if actor_id != 0
                        && !self.outbound.contains_key(&call_id)
                        && !batch_call_owners.iter().any(|&(cid, _)| cid == call_id)
                    {
                        batch_call_owners.push((call_id, actor_id));
                        if default_actor == Some(actor_id) {
                            sim_outbound_for_default = sim_outbound_for_default.saturating_add(1);
                        } else {
                            let cnt = extra_outbound_by_actor.entry(actor_id).or_insert(0);
                            *cnt = cnt.saturating_add(1);
                        }
                    }
                }
                OpRef::SendAsync {
                    actor_id, call_id, msg, ..
                } => {
                    check_write_actor(actor_id, &planned_actors)?;
                    if msg.len() <= MAX_PAYLOAD_LEN {
                        // Itself, and the turn that it may have to open.
                        asks.push((found.len() - 1, 2 * cost::ENVELOPE + msg.len() as i64));
                    }
                    if !self.outbound.contains_key(&call_id)
                        && !batch_call_owners.iter().any(|&(cid, _)| cid == call_id)
                        && self.outbound.len().saturating_add(batch_call_owners.len()) >= self.m.caps.max_outbound_calls
                    {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::Full,
                            affected_actor: default_actor,
                        });
                    }
                    if actor_id != 0 {
                        if default_actor == Some(actor_id) {
                            default_has_uncommitted = true;
                        } else {
                            extra_uncommitted_actors.insert(actor_id);
                        }
                        if !self.outbound.contains_key(&call_id)
                            && !batch_call_owners.iter().any(|&(cid, _)| cid == call_id)
                        {
                            batch_call_owners.push((call_id, actor_id));
                            if default_actor == Some(actor_id) {
                                sim_outbound_for_default = sim_outbound_for_default.saturating_add(1);
                            } else {
                                let cnt = extra_outbound_by_actor.entry(actor_id).or_insert(0);
                                *cnt = cnt.saturating_add(1);
                            }
                        }
                    }
                }
                OpRef::CancelCall { call_id } => {
                    if !cancelled_cids.contains(&call_id) {
                        let owner = self.outbound.get(&call_id).and_then(|oe| oe.owner_actor()).or_else(|| {
                            batch_call_owners
                                .iter()
                                .find_map(|&(cid, aid)| (cid == call_id).then_some(aid))
                        });
                        if let Some(aid) = owner {
                            cancelled_cids.push(call_id);
                            if default_actor == Some(aid) {
                                sim_outbound_for_default = sim_outbound_for_default.saturating_sub(1);
                            } else if let Some(cnt) = extra_outbound_by_actor.get_mut(&aid) {
                                *cnt = cnt.saturating_sub(1);
                            }
                        }
                    }
                }
                OpRef::Reply { token, status, payload } => {
                    if payload.len() > MAX_PAYLOAD_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    if let EntryContext::RunActor { token: run_tok, .. } = ctx
                        && run_tok != 0
                        && token == run_tok
                    {
                        saw_reply_for_run_token = true;
                    }
                    if token != 0 || (status != STATUS_OK && status != STATUS_ONEWAY_OK) {
                        batch_extra_budget = batch_extra_budget.saturating_add(payload.len() as i64);
                    }
                }
                OpRef::ActorTurnDone { actor_id, committed } => {
                    if actor_id == 0 {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    let authorized = default_actor == Some(actor_id)
                        || planned_actors.contains_key(&actor_id)
                        || (!committed
                            && (is_stop_ctx || stopped_in_batch.contains(&actor_id))
                            && self.actor_by_idx(actor_id).is_some_and(|ga| ga.alive));
                    if !authorized {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    if committed && let Err(err) = self.ask_staged_writes(actor_id) {
                        return Err(BatchRefusal {
                            err,
                            affected_actor: default_actor,
                        });
                    }
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = false;
                    } else {
                        extra_uncommitted_actors.remove(&actor_id);
                    }
                    any_staged_commit |= committed && !turns.direct(actor_id);
                    if follow && !turns.direct(actor_id) {
                        // From here on this is what its values cost, if they are committed.
                        let here = staged_here.remove(&actor_id).unwrap_or_default();
                        let first = ended_here.insert(actor_id);
                        if committed {
                            let earlier = self.pending_turns.get(&actor_id).filter(|_| first);
                            for (id, cost) in earlier.into_iter().flat_map(PendingTurn::costs) {
                                written.insert(id, cost);
                            }
                            written.extend(here);
                        }
                    }
                    turns.ended(actor_id);
                    staging.remove(&actor_id);
                }
                OpRef::HaltFailed { .. } => {
                    saw_halt_failed = true;
                }
                _ => {}
            }
        }

        if !is_init_ctx && !is_stop_ctx && !saw_halt_failed {
            if let EntryContext::RunActor { actor_id: aid, token } = ctx
                && token != 0
                && !saw_reply_for_run_token
                && sim_outbound_for_default == 0
            {
                return Err(BatchRefusal {
                    err: CallError::Decode("RunActor request completed without OP_REPLY or async waiter".into()),
                    affected_actor: Some(aid),
                });
            }
            if default_has_uncommitted && (sim_outbound_for_default == 0 || saw_reply_for_run_token) {
                return Err(BatchRefusal {
                    err: CallError::Decode("staged actor writes missing OP_ACTOR_TURN_DONE".into()),
                    affected_actor: default_actor,
                });
            }
            for &aid in &extra_uncommitted_actors {
                if extra_outbound_by_actor.get(&aid).copied().unwrap_or(0) == 0 {
                    return Err(BatchRefusal {
                        err: CallError::Decode("staged actor writes missing OP_ACTOR_TURN_DONE".into()),
                        affected_actor: default_actor,
                    });
                }
            }
        }

        if let Some((_, price)) = found.back_mut() {
            *price = batch_extra_budget - before;
        }
        most = most.max(batch_extra_budget);
        if self.m.budget.reserve(&self.m, most).is_err() {
            self.m.account.inc_refused();
            return Err(BatchRefusal {
                err: CallError::OutOfMemory,
                affected_actor: default_actor,
            });
        }
        *self.credit.get_mut() = most;
        // Only what the batch does not need, and before any of it is done.
        for (op, bytes) in asks {
            if let Some((found, _)) = found.get_mut(op) {
                *found = Found::Memory(Charge::take(&self.m, bytes));
            }
        }

        let need_atomic_direct = !self.in_init
            && ctx != EntryContext::Init
            && !has_setup_ops
            && !any_staged_commit
            && ((total_state_fam_ops >= 2) || (total_state_fam_ops == 1 && has_send_or_emit));
        Ok(Some(Phase2BatchState {
            default_actor,
            has_setup_ops,
            remaining_setup_ops: setup_op_count,
            need_atomic_direct,
            turns: second,
            found,
            ready_to_commit_turns: Vec::new(),
            touched_pending: BTreeSet::new(),
            spawned_actors: Vec::new(),
            new_handles: Vec::new(),
            new_families: Vec::new(),
            new_outbound: Vec::new(),
            pass_claimed: Vec::new(),
            prev_completions_len: self.completions.len(),
            prev_completion_bytes: self.completion_bytes,
        }))
    }

    fn apply_checked(
        &mut self,
        outbox_bytes: &[u8],
        ctx: EntryContext,
        p2: &mut Phase2BatchState,
    ) -> Result<(), BatchRefusal> {
        let default_actor = p2.default_actor;
        if let Err(mut refusal) = self.apply_outbox_phase2(outbox_bytes, ctx, p2) {
            self.rollback_outbox_phase2(p2);
            refusal.affected_actor = default_actor;
            return Err(refusal);
        }

        // Mark any still-open `PendingTurn` (suspended across `.await`) in `staged_suspensions`.
        let mut newly_suspended: Vec<u32> = Vec::new();
        for (&aid, pt) in &mut self.pending_turns {
            if pt.has_uncommitted_effects()
                && (default_actor == Some(aid)
                    || ((default_actor.is_none() || p2.touched_pending.contains(&aid)) && pt.suspended_count == 0))
            {
                pt.suspended_count += 1;
                newly_suspended.push(aid);
            }
        }
        for aid in newly_suspended {
            let cur = self.m.health.staged_suspensions.fetch_add(1, Ordering::Relaxed) + 1;
            self.m.health.max_staged_suspensions.fetch_max(cur, Ordering::Relaxed);
            if let Some(ga) = self.actor_by_idx(aid) {
                let ac = ga.rec.health.staged_suspensions.fetch_add(1, Ordering::Relaxed) + 1;
                ga.rec.health.max_staged_suspensions.fetch_max(ac, Ordering::Relaxed);
            }
        }

        self.release_entry_send_places(true);
        Ok(())
    }

    fn apply_outbox_phase2(
        &mut self,
        outbox_bytes: &[u8],
        ctx: EntryContext,
        p2: &mut Phase2BatchState,
    ) -> Result<(), BatchRefusal> {
        let default_actor = p2.default_actor;
        let refuse = |err| BatchRefusal {
            err,
            affected_actor: default_actor,
        };
        #[cfg(feature = "faults")]
        let mut committed_here = false;
        // While the guest's setup is applied its slots exist without their servers.
        let _building = p2.has_setup_ops.then(|| self.m.sys.note_building());
        let mut iter2 = match OutboxIter::new(outbox_bytes) {
            Ok(it) => it,
            Err(e) => {
                return Err(BatchRefusal {
                    err: CallError::Decode(e.0),
                    affected_actor: default_actor,
                });
            }
        };

        enum DeferredDirect<'b> {
            Emit {
                ev: Arc<dyn funga_stroma_core::erased::ErasedEvent>,
                val: &'b [u8],
                pcharge: Option<Arc<EventPayloadCharge>>,
            },
            SendStaged {
                staged: Box<dyn funga_stroma_core::erased::StagedSend>,
                /// Until it is in the queue, which counts it itself.
                held: Charge,
                sender: u64,
                label: String,
            },
        }
        let mut deferred_direct: Vec<DeferredDirect<'_>> = Vec::new();
        let sys_for_batch = self.m.sys.clone();
        let mut batch_wg = p2.need_atomic_direct.then(|| sys_for_batch.commit_write_guard());

        // Calls leave when nothing of the batch can be refused any more.
        let mut calls: Vec<OpRef<'_>> = Vec::new();

        #[cfg(debug_assertions)]
        {
            self.opens_in_batch = p2.has_setup_ops;
        }
        #[cfg(test)]
        self.unspent.clear();
        while let Ok(Some(op)) = iter2.next_op() {
            let (found, price) = p2.found.pop_front().unwrap_or((Found::Nothing, 0));
            #[cfg(test)]
            self.unspent.push((*self.price.get_mut()).max(0));
            *self.price.get_mut() = if Found::pays_itself(&op) {
                UNPRICED
            } else {
                price.max(0)
            };
            let declaring = default_actor.filter(|_| !self.in_init && declares_owner(&op));
            match op {
                OpRef::OpenSlot {
                    handle,
                    kind,
                    shape,
                    ns,
                    key,
                    flags,
                    shape_fp,
                } => {
                    p2.remaining_setup_ops = p2.remaining_setup_ops.saturating_sub(1);
                    let prev_had_handle = self.handle(handle).is_some();
                    let is_priv = (flags & OPEN_FLAG_PRIVATE) != 0;
                    let own = (flags & OPEN_FLAG_DECLARE) != 0 || is_priv;
                    let slot_existed_before = if own {
                        let resolved = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let eff_ns = self.effective_ns(ns, is_priv);
                        self.m.sys.lookup_ns(&resolved, &eff_ns, key).is_some()
                    } else {
                        true
                    };
                    if let Err(e) = self.open_slot_live(SlotOpenArgs {
                        handle,
                        declared_kind: kind,
                        shape,
                        ns,
                        key,
                        flags,
                        shape_fp,
                        family_member_verified: false,
                        from_raw_probe: false,
                    }) {
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    if !prev_had_handle && self.handle(handle).is_some() {
                        p2.new_handles.push((handle, own && !slot_existed_before));
                    }
                    if let Some(actor) = declaring {
                        let id = self
                            .handle(handle)
                            .ok_or_else(|| refuse(CallError::InvalidHandle))?
                            .id();
                        self.stage_owner(p2, actor, id).map_err(refuse)?;
                    }
                }
                OpRef::OpenFamily {
                    fh,
                    kind,
                    ns,
                    flags,
                    shape_fp,
                } => {
                    p2.remaining_setup_ops = p2.remaining_setup_ops.saturating_sub(1);
                    let prev_had_fh = self.family_handle(fh).is_some();
                    let writable = (flags & FAM_FLAG_WRITABLE) != 0;
                    let fam_existed_owned = if writable {
                        let resolved = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        self.m
                            .sys
                            .lookup_family_scoped(&resolved, ns)
                            .is_some_and(|f| *f.owner_scope.lock() == Some(self.m.scope))
                    } else {
                        false
                    };
                    if let Err(e) = self.open_family_live(fh, kind, ns, flags, shape_fp) {
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    if !prev_had_fh && self.family_handle(fh).is_some() {
                        p2.new_families.push((fh, writable && !fam_existed_owned));
                    }
                    if let Some(actor) = declaring {
                        let id = self
                            .family_handle(fh)
                            .ok_or_else(|| refuse(CallError::InvalidHandle))?
                            .id();
                        self.stage_owner(p2, actor, id).map_err(refuse)?;
                    }
                }
                OpRef::OpenFamilyMember {
                    handle,
                    fh,
                    kind,
                    shape,
                    key,
                } => {
                    p2.remaining_setup_ops = p2.remaining_setup_ops.saturating_sub(1);
                    let prev_had_handle = self.handle(handle).is_some();
                    let (eff_kind, ns, own) = match self.family_handle(fh) {
                        Some(fe) => {
                            let own = fe.writable || self.m.owns_family_of(fe);
                            (fe.kind().to_string(), fe.ns().to_vec(), own)
                        }
                        None => {
                            let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                            (self.m.resolve_imported_kind(&rk), Vec::new(), false)
                        }
                    };
                    let slot_existed_before = !own || self.m.sys.lookup_ns(&eff_kind, &ns, key).is_some();
                    let flags = if own { OPEN_FLAG_DECLARE } else { OPEN_FLAG_OPTIONAL };
                    let _ = self.open_slot_live(SlotOpenArgs {
                        handle,
                        declared_kind: &eff_kind,
                        shape,
                        ns: &ns,
                        key,
                        flags,
                        shape_fp: 0,
                        family_member_verified: true,
                        from_raw_probe: false,
                    });
                    if !prev_had_handle && self.handle(handle).is_some() {
                        p2.new_handles.push((handle, own && !slot_existed_before));
                    }
                }
                OpRef::RegisterPattern {
                    pattern_id,
                    pattern,
                    suffix_kind,
                    shape,
                    dir,
                } => {
                    if let Some(d) = Dir::parse(dir)
                        && pattern_id > 0
                        && pattern_id <= MAX_WIRE_ID
                    {
                        if pattern.len() > MAX_KIND_LEN || suffix_kind.len() > MAX_KIND_LEN {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        if !self.patterns.contains_key(&pattern_id) && self.patterns.len() >= self.m.caps.max_patterns {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::Full,
                                affected_actor: default_actor,
                            });
                        }
                        let charge = cost::SUBSCRIPTION
                            .saturating_add(pattern.len() as i64)
                            .saturating_add(suffix_kind.len() as i64);
                        if self.reserve(charge).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        let initial = self.compute_pattern_instances(
                            pattern,
                            suffix_kind,
                            match shape {
                                SHAPE_STATE => "state",
                                SHAPE_EVENT => "event",
                                SHAPE_REQUEST => "request",
                                _ => "family",
                            },
                            d,
                        );
                        if let Some(prev) = self.patterns.insert(
                            pattern_id,
                            PatternReg {
                                pattern: pattern.to_string(),
                                suffix_kind: suffix_kind.to_string(),
                                shape,
                                dir: d,
                                last_instances: Some(initial),
                                charge,
                            },
                        ) {
                            self.pattern_bytes = self.pattern_bytes.saturating_sub(prev.charge);
                            self.m.budget.release(&self.m, prev.charge);
                        }
                        self.pattern_bytes = self.pattern_bytes.saturating_add(charge);
                    }
                }
                OpRef::RegisterWindow {
                    window_id,
                    fh,
                    kind,
                    mode,
                    limit,
                    spec_slot_handle,
                    optional,
                    range,
                } => {
                    if window_id > 0 && window_id <= MAX_WIRE_ID {
                        if !self.windows.contains_key(&window_id) && self.windows.len() >= self.m.caps.max_windows {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::Full,
                                affected_actor: default_actor,
                            });
                        }
                        let resolved_declared = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let (eff_kind, ns) = match self.family_handle(fh) {
                            Some(fe) => (fe.kind().to_string(), fe.ns().to_vec()),
                            None => (
                                self.m.resolve_imported_kind(&resolved_declared),
                                vec![MANAGED_FAMILY_NS_TAG],
                            ),
                        };
                        let charge = cost::SUBSCRIPTION
                            .saturating_add(eff_kind.len() as i64)
                            .saturating_add(ns.len() as i64)
                            .saturating_add(range.size() as i64);
                        if self.reserve(charge).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        if let Some(prev) = self.windows.insert(
                            window_id,
                            WindowReg {
                                fh,
                                kind: eff_kind,
                                ns,
                                mode,
                                limit,
                                spec_slot_handle,
                                optional,
                                range,
                                last_granted: None,
                                seen_seq: u64::MAX,
                                seen_spec_ver: u64::MAX,
                                seen_sub_ver: u64::MAX,
                                last_fp: 0,
                                range_sub: None,
                                charge,
                                again_at: None,
                                tries: 0,
                            },
                        ) {
                            self.window_bytes = self.window_bytes.saturating_sub(prev.charge);
                            self.m.budget.release(&self.m, prev.charge);
                        }
                        self.window_bytes = self.window_bytes.saturating_add(charge);
                    }
                }
                OpRef::SpawnActor { actor_id, spec_bytes } => {
                    p2.remaining_setup_ops = p2.remaining_setup_ops.saturating_sub(1);
                    if spec_bytes.len() > MAX_SPEC_LEN {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::OutOfMemory,
                            affected_actor: default_actor,
                        });
                    }
                    let spec = SpawnSpecV2::from_bytes(spec_bytes).map_err(|e| BatchRefusal {
                        err: CallError::Decode(e.0),
                        affected_actor: default_actor,
                    })?;
                    if let Err(e) = self.install_actor_from_spec(actor_id, spec) {
                        if ctx == EntryContext::Init {
                            self.setup_error = Some(e.to_string());
                        }
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    p2.spawned_actors.push(actor_id);
                }
                OpRef::RecordExport {
                    name,
                    shape,
                    handle_or_fh,
                    ..
                } => {
                    // Compared with the declaration at the end of the setup, so of no use after it.
                    if !self.in_init
                        || name.len() > MAX_KIND_LEN
                        || self.opened_exports.len() >= self.m.caps.max_handles
                    {
                        continue;
                    }
                    let resolved = crate::decl::resolve_kind_for_module(name, &self.m.name);
                    let shape = match shape {
                        "family" => match self.family_handle(handle_or_fh) {
                            Some(fe) if fe.is_msg_family => "request",
                            Some(_) => "state",
                            None => continue,
                        },
                        other => other,
                    };
                    let key = match self.handle(handle_or_fh) {
                        Some(hd) if shape == hd.shape => hd.key().to_vec(),
                        _ => Vec::new(),
                    };
                    self.opened_exports.insert((resolved, shape.to_string(), key));
                }
                OpRef::StopActor { actor_id } => {
                    self.stop_actor_subtree(actor_id);
                }
                OpRef::RemoveSlot { handle } => {
                    if let Some(hd) = self.handles.remove(&handle) {
                        self.imported_handles.retain(|&x| x != handle);
                        self.imported_state_handles.retain(|&x| x != handle);
                        self.handle_bytes -= hd.charge;
                        self.m.budget.release(&self.m, hd.charge);
                        self.m.health.live_handles.fetch_sub(1, Ordering::Relaxed);
                        let preserve_on_stop = self.in_stop && (hd.exported() || hd.shape == "state");
                        if !preserve_on_stop {
                            self.remove_own_slot(&hd, "slot removed by module");
                        }
                    }
                }
                OpRef::DropHandle { handle } => {
                    self.absent_handles.remove(&handle);
                    if let Some(hd) = self.handles.remove(&handle) {
                        self.imported_handles.retain(|&x| x != handle);
                        self.imported_state_handles.retain(|&x| x != handle);
                        self.handle_bytes -= hd.charge;
                        self.m.budget.release(&self.m, hd.charge);
                        self.m.health.live_handles.fetch_sub(1, Ordering::Relaxed);
                    }
                }
                OpRef::DeclareSendTarget { actor_id, handle } => {
                    if self.handle(handle).is_none() {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
                    let max_targets = self.m.caps.max_declared_targets_per_actor;
                    let needs_insert = if actor_id == 0 {
                        if !self.pass_declared_targets.contains_key(&handle) {
                            if self.pass_declared_targets.len() >= max_targets {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::Full,
                                    affected_actor: default_actor,
                                });
                            }
                            true
                        } else {
                            false
                        }
                    } else if let Some(ga) = self.actor_by_idx(actor_id) {
                        if !ga.declared_targets.contains_key(&handle) {
                            if ga.declared_targets.len() >= max_targets {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::Full,
                                    affected_actor: default_actor,
                                });
                            }
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if needs_insert {
                        if self.reserve(cost::EVENT_ITEM).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        self.declared_target_bytes = self.declared_target_bytes.saturating_add(cost::EVENT_ITEM);
                        if actor_id == 0 {
                            self.pass_declared_targets.entry(handle).or_default();
                        } else if let Some(ga) = self.actor_by_idx_mut(actor_id) {
                            ga.declared_targets.entry(handle).or_default();
                        }
                    }
                }
                OpRef::SpawnTimer {
                    actor_id,
                    periodic,
                    delay_ms,
                    handle,
                    msg,
                } => {
                    p2.remaining_setup_ops = p2.remaining_setup_ops.saturating_sub(1);
                    if let Err(e) = self.spawn_host_timer_actor(actor_id, periodic, delay_ms, handle, msg) {
                        if ctx == EntryContext::Init {
                            self.setup_error = Some(e.to_string());
                        }
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    p2.spawned_actors.push(actor_id);
                }
                OpRef::PassWatchers { raw_u32_le } => {
                    self.pass_watchers.clear();
                    if raw_u32_le.len() / 4 > self.m.caps.max_handles {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::Full,
                            affected_actor: default_actor,
                        });
                    }
                    for chunk in raw_u32_le.as_chunks::<4>().0 {
                        let wid = u32::from_le_bytes(*chunk);
                        if wid != 0 {
                            self.pass_watchers.push(wid);
                            if let Some(open) = self.look_wid(wid, Dir::Publish)
                                && open.state().is_some()
                                && !self.pass_claimed.contains(&open.core().id)
                                && open.core().producer.lock().is_none()
                                && self.m.sys.claim(open.core(), self.pass_actor.id).is_ok()
                            {
                                let core = open.core().clone();
                                let cid = core.id;
                                p2.pass_claimed.push((core.clone(), cid));
                                self.pass_actor.produces.lock().push(core);
                                self.pass_claimed.insert(cid);
                            }
                        }
                    }
                }
                OpRef::Publish {
                    actor_id,
                    handle,
                    init_only,
                    val,
                } => {
                    let direct = p2.turns.direct(actor_id);
                    let Some(open) = self.found_slot(found, handle, Dir::Publish).map_err(refuse)? else {
                        continue;
                    };
                    let Some(st_er) = open.state() else { continue };
                    if direct {
                        {
                            let core = open.core();
                            let prev_cost = self.m.published_charged.lock().get(&core.id).copied().unwrap_or(0);
                            let new_cost = if init_only && st_er.latest().is_some() {
                                prev_cost
                            } else {
                                cost::STATE_VALUE.saturating_add(val.len() as i64)
                            };
                            if new_cost > prev_cost && self.reserve(new_cost - prev_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            if new_cost < prev_cost {
                                self.give_back(prev_cost - new_cost);
                            }
                            self.m.published_charged.lock().insert(core.id, new_cost);
                            let writer_aid = if init_only {
                                0
                            } else if self.pass_claimed.contains(&core.id) {
                                self.pass_actor.id
                            } else if actor_id != 0 {
                                self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                            } else {
                                0
                            };
                            let _sg = if init_only || writer_aid == 0 {
                                Some(funga_stroma_core::seam::enter_setup_scope(self.m.scope))
                            } else {
                                None
                            };
                            let _ag = funga_stroma_core::seam::enter_actor(writer_aid);
                            if init_only {
                                let _ = st_er.init_once(val);
                            } else if let Ok(false) = st_er.publish_if_changed(val, None) {
                                self.m.sys.record_noop_publish(core);
                            }
                            if matches!(core.status(), Status::Empty | Status::Starting) {
                                core.set_status(Status::Ready);
                            }
                        }
                    } else {
                        let core = open.core();
                        let already_staged = self
                            .pending_turns
                            .get(&actor_id)
                            .is_some_and(|pt| pt.state_ops.contains_key(&core.id));
                        if init_only && (already_staged || st_er.latest().is_some()) {
                            // `init_once` is a no-op when the slot already holds a committed or staged value.
                        } else {
                            self.pending_turn(actor_id).map_err(refuse)?;
                            let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                            if self.reserve(new_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            let writer_aid = if init_only || actor_id == 0 {
                                0
                            } else if self.pass_claimed.contains(&core.id) {
                                self.pass_actor.id
                            } else {
                                self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                            };
                            let setup_sc = if init_only || writer_aid == 0 {
                                Some(self.m.scope)
                            } else {
                                None
                            };
                            let m_rel = self.m.clone();
                            let sys = m_rel.sys.clone();
                            p2.touched_pending.insert(actor_id);
                            let pt = self.pending_turn(actor_id).map_err(refuse)?;
                            let staged = (new_cost, open.later(Dir::Publish));
                            if let Some((prev, _)) = pt.state_ops.insert(core.id, staged) {
                                pt.staged_bytes -= prev;
                                m_rel.budget.release(&m_rel, prev);
                            }
                            pt.staged_bytes += new_cost;
                            if !pt.state_handles_touched.contains(&handle) {
                                pt.state_handles_touched.push(handle);
                            }
                            let _sg = setup_sc.map(funga_stroma_core::seam::enter_setup_scope);
                            let _ag = funga_stroma_core::seam::enter_actor(writer_aid);
                            sys.stage_state_erased(&mut pt.txn, core.clone(), st_er.clone(), val.to_vec(), None);
                        }
                    }
                }
                OpRef::FamilyPut { actor_id, fh, key, val } => {
                    if INJECT_APPLY_ALLOC_FOR_TEST.load(Ordering::Relaxed) {
                        let _extra_decode_copy: Vec<u8> = std::hint::black_box(val.to_vec());
                    }
                    self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
                    let direct = p2.turns.direct(actor_id);
                    let Some((fam, later)) = self.found_family(found, fh).map_err(refuse)? else {
                        continue;
                    };
                    if direct {
                        {
                            let host_aid = if actor_id == 0 {
                                0
                            } else {
                                self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                            };
                            let new_cost = family_entry_cost(&fam, key.len(), val.len());
                            let prev_cost = self.m.row_charged(fam.id, key);
                            if new_cost > prev_cost && self.reserve(new_cost - prev_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            if new_cost < prev_cost {
                                self.give_back(prev_cost - new_cost);
                            }
                            if prev_cost == 0 || new_cost != prev_cost {
                                let mut fc = self.m.family_charged.lock();
                                let bucket = fc.entry(fam.id).or_default();
                                if let Some(slot) = bucket.get_mut(key) {
                                    *slot = new_cost;
                                } else {
                                    bucket.insert(Bytes::from_slice(key), new_cost);
                                }
                            }
                            let _sg = if actor_id == 0 {
                                Some(funga_stroma_core::seam::enter_setup_scope(self.m.scope))
                            } else {
                                None
                            };
                            if let Err(e) = self.m.sys.family_put_raw_slice(&fam, host_aid, key, val) {
                                return Err(BatchRefusal {
                                    err: e,
                                    affected_actor: default_actor,
                                });
                            }
                        }
                    } else {
                        self.pending_turn(actor_id).map_err(refuse)?;
                        let new_cost = family_entry_cost(&fam, key.len(), val.len());
                        if self.reserve(new_cost).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        let (kb, vb) = (Bytes::from_slice(key), Bytes::from_slice(val));
                        let m_rel = self.m.clone();
                        let sys = m_rel.sys.clone();
                        let mod_scope = m_rel.scope;
                        p2.touched_pending.insert(actor_id);
                        let pt = self.pending_turn(actor_id).map_err(refuse)?;
                        let (_, bucket) = pt.family_ops.entry(fam.id).or_insert_with(|| (later, HashMap::new()));
                        let op = FamilyOp {
                            row: Some((vb.clone(), new_cost)),
                            staged: new_cost,
                        };
                        if let Some(prev) = bucket.insert(kb, op) {
                            pt.staged_bytes -= prev.staged;
                            m_rel.budget.release(&m_rel, prev.staged);
                        }
                        pt.staged_bytes += new_cost;
                        sys.stage_family_put_raw(&mut pt.txn, fam, mod_scope, key.to_vec(), vb);
                    }
                }
                OpRef::FamilyRemove { actor_id, fh, key } => {
                    self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
                    let direct = p2.turns.direct(actor_id);
                    let Some((fam, later)) = self.found_family(found, fh).map_err(refuse)? else {
                        continue;
                    };
                    if direct {
                        {
                            let host_aid = if actor_id == 0 {
                                0
                            } else {
                                self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                            };
                            let prev_cost = self
                                .m
                                .family_charged
                                .lock()
                                .get_mut(&fam.id)
                                .and_then(|b| b.remove(key))
                                .unwrap_or(0);
                            if prev_cost > 0 {
                                self.give_back(prev_cost);
                            }
                            let _sg = if actor_id == 0 {
                                Some(funga_stroma_core::seam::enter_setup_scope(self.m.scope))
                            } else {
                                None
                            };
                            let _ = self.m.sys.family_remove_raw(&fam, host_aid, key);
                        }
                    } else {
                        let kb = Bytes::from_slice(key);
                        let m_rel = self.m.clone();
                        let sys = m_rel.sys.clone();
                        let mod_scope = m_rel.scope;
                        self.pending_turn(actor_id).map_err(refuse)?;
                        let staged = staged_remove_cost(key.len());
                        if self.reserve(staged).is_err() {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::OutOfMemory));
                        }
                        p2.touched_pending.insert(actor_id);
                        let pt = self.pending_turn(actor_id).map_err(refuse)?;
                        let (_, bucket) = pt.family_ops.entry(fam.id).or_insert_with(|| (later, HashMap::new()));
                        if let Some(prev) = bucket.insert(kb, FamilyOp { row: None, staged }) {
                            pt.staged_bytes -= prev.staged;
                            m_rel.budget.release(&m_rel, prev.staged);
                        }
                        pt.staged_bytes += staged;
                        sys.stage_family_remove(&mut pt.txn, fam, mod_scope, key.to_vec());
                    }
                }
                OpRef::Emit { actor_id, handle, val } => {
                    let direct = p2.turns.direct(actor_id);
                    let Some(open) = self.found_slot(found, handle, Dir::Emit).map_err(refuse)? else {
                        continue;
                    };
                    let Some(ev) = open.event().cloned() else { continue };
                    if !direct {
                        self.pending_turn(actor_id).map_err(refuse)?;
                    }
                    // Whoever hears it holds it from then on. Until it is staged no more somebody may come to listen.
                    let n = val.len() as i64;
                    let held = if n == 0 {
                        None
                    } else if !direct || *self.price.get_mut() > 0 {
                        Some(self.hold(n).map_err(refuse)?)
                    } else if ev.subscriber_count() > 0 {
                        // Somebody came to listen since the batch was looked at.
                        self.m.budget.charge_unbounded(&self.m, n);
                        Some(Charge::of(&self.m, n))
                    } else {
                        None
                    };
                    let pcharge = held.map(|held| EventPayloadCharge::new(n, move |_| drop(held)));
                    if !direct {
                        let sender = self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id);
                        let (mid, m, later) = (self.m.id, self.m.clone(), open.later(Dir::Emit));
                        let (held, val) = (self.hold(cost::ENVELOPE).map_err(refuse)?, Bytes::from_slice(val));
                        p2.touched_pending.insert(actor_id);
                        let pt = self.pending_turn(actor_id).map_err(refuse)?;
                        pt.txn.stage_send_at(
                            open.core().clone(),
                            sender,
                            mid,
                            Box::new(move |_| {
                                m.still(&later)?;
                                drop(held);
                                let _ = ev.emit_charged(&val, None, pcharge);
                                Ok(())
                            }),
                        );
                    } else if batch_wg.is_some() {
                        deferred_direct.push(DeferredDirect::Emit { ev, val, pcharge });
                    } else {
                        let _ = ev.emit_charged(val, None, pcharge);
                    }
                }
                OpRef::Send { actor_id, handle, val } => {
                    let direct = p2.turns.direct(actor_id);
                    let (open, staged) = match found {
                        Found::Message(open, staged) => (open, staged),
                        found => {
                            let open = match self.found_slot(found, handle, Dir::Call).map_err(refuse)? {
                                Some(open) => open,
                                None => match self.absent_handles.get(&handle).cloned() {
                                    Some((eff, ns, key, declared)) => self
                                        .may_target(
                                            actor_id,
                                            &eff,
                                            &ns,
                                            &key,
                                            &declared,
                                            "has no live listener for this key",
                                        )
                                        .map_err(refuse)?,
                                    None => continue,
                                },
                            };
                            let staged = self.place_message(actor_id, handle, &open, val).map_err(refuse)?;
                            (open, staged)
                        }
                    };
                    let core = open.core().clone();
                    let sender = self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id);
                    let held = cost::ENVELOPE.saturating_add(val.len() as i64);
                    if direct && actor_id != 0 {
                        let held = self.hold(held).map_err(refuse)?;
                        if batch_wg.is_some() {
                            deferred_direct.push(DeferredDirect::SendStaged {
                                staged,
                                held,
                                sender,
                                label: core.label(),
                            });
                            continue;
                        }
                        drop(held);
                        if let Err(err) = staged.commit(self.m.sys.rt.now()) {
                            self.m
                                .sys
                                .record_commit_send_failure(sender, self.m.id, &core.label(), &err);
                        }
                    } else {
                        self.pending_turn(actor_id).map_err(refuse)?;
                        let held = self.hold(held).map_err(refuse)?;
                        let commit = if_still(self.m.clone(), open.later(Dir::Call), staged, held);
                        p2.touched_pending.insert(actor_id);
                        let mid = self.m.id;
                        let pt = self.pending_turn(actor_id).map_err(refuse)?;
                        pt.txn.stage_send_at(core, sender, mid, commit);
                    }
                }
                OpRef::Reply { token, status, payload } => {
                    if token != 0 || (status != STATUS_OK && status != STATUS_ONEWAY_OK) {
                        let n = payload.len() as i64;
                        if n > 0 && self.reserve(n).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        self.completion_bytes += n;
                        self.completions.push((token, status, payload.to_vec()));
                    }
                }
                OpRef::ActorTurnDone { actor_id, committed } => {
                    #[cfg(feature = "faults")]
                    if let Some(c) = self.m.sys.ledger.faults.get() {
                        committed_here |= committed;
                        if let Some(targets) = self.full_targets.remove(&actor_id)
                            && committed
                        {
                            for target in targets {
                                c.record(
                                    funga_stroma::faults::Issue::PassedFull,
                                    &target,
                                    self.m.name.to_string(),
                                );
                            }
                        }
                    }
                    p2.turns.ended(actor_id);
                    if committed {
                        if p2.remaining_setup_ops > 0 {
                            if let Some(pt) = self.pending_turns.remove(&actor_id) {
                                p2.ready_to_commit_turns.push((actor_id, pt));
                            }
                        } else {
                            self.commit_pending_turn(actor_id);
                        }
                    } else {
                        self.abort_pending_turn(actor_id);
                    }
                }
                OpRef::Call { .. } if p2.has_setup_ops => calls.push(op),
                OpRef::Call {
                    actor_id,
                    call_id,
                    target,
                    limit,
                    req,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    self.m.boundary.calls_out.fetch_add(1, Ordering::Relaxed);
                    self.handle_async_call(actor_id, call_id, target, limit, req);
                }
                OpRef::CancelCall { call_id } => {
                    calls.retain(|c| !matches!(c, OpRef::Call { call_id: c, .. } if *c == call_id));
                    let _ = self.remove_outbound(call_id);
                }
                OpRef::SendAsync {
                    actor_id,
                    call_id,
                    target,
                    msg,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    p2.touched_pending.insert(actor_id);
                    let held = match found {
                        Found::Memory(held) => held,
                        _ => None,
                    };
                    self.handle_send_async(actor_id, call_id, target, msg, held);
                }
                OpRef::FamilyRead {
                    actor_id,
                    call_id,
                    fh,
                    query,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    let body = self.answer_family_read(actor_id, fh, query);
                    self.insert_immediate_reply(
                        call_id,
                        (actor_id != 0).then_some(actor_id),
                        AsyncReply::FamilyRead { call_id, body },
                    );
                }
                OpRef::Sleep {
                    actor_id,
                    call_id,
                    ms,
                    flags,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    self.handle_sleep_op(actor_id, call_id, ms, flags);
                }
                OpRef::RandomBytes { actor_id, call_id, len } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    self.handle_random_bytes_op(actor_id, call_id, len);
                }
                OpRef::NamedTimerArm {
                    actor_id,
                    staged,
                    timer_key,
                    delay_ms,
                    handle,
                    msg,
                } => {
                    if let Some(open) = self.look_wid(handle, Dir::Call) {
                        let sender_actor = if actor_id == 0 {
                            0
                        } else {
                            self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                        };
                        let timer_direct = p2.turns.timer_direct(actor_id, staged);
                        if !timer_direct {
                            self.pending_turn(actor_id).map_err(refuse)?;
                        }
                        let charge = cost::TIMER
                            .saturating_add(timer_key.len() as i64)
                            .saturating_add(msg.len() as i64);
                        if self.reserve(charge).is_err() {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::OutOfMemory));
                        }
                        if timer_direct {
                            let deadline = self.m.sys.rt.now().add(Duration::from_millis(delay_ms));
                            if let Err(err) = self.m.arm_host_named_timer(
                                timer_key.to_string(),
                                deadline,
                                open.later(Dir::Call),
                                sender_actor,
                                msg.to_vec(),
                                charge,
                            ) {
                                return Err(BatchRefusal {
                                    err,
                                    affected_actor: default_actor,
                                });
                            }
                        } else {
                            p2.touched_pending.insert(actor_id);
                            let pt = self.pending_turn(actor_id).map_err(refuse)?;
                            pt.named_timer_ops.push(PendingNamedTimerOp::Arm {
                                key: timer_key.to_string(),
                                delay_ms,
                                target: open.later(Dir::Call),
                                sender_actor,
                                msg: msg.to_vec(),
                                charge,
                            });
                        }
                    }
                }
                OpRef::NamedTimerCancel {
                    actor_id,
                    staged,
                    timer_key,
                } => {
                    let timer_direct = p2.turns.timer_direct(actor_id, staged);
                    if timer_direct {
                        let _ = self.m.cancel_host_named_timer(timer_key);
                    } else {
                        self.pending_turn(actor_id).map_err(refuse)?;
                        let charge = cost::ENVELOPE.saturating_add(timer_key.len() as i64);
                        if self.reserve(charge).is_err() {
                            self.m.account.inc_refused();
                            return Err(refuse(CallError::OutOfMemory));
                        }
                        p2.touched_pending.insert(actor_id);
                        let pt = self.pending_turn(actor_id).map_err(refuse)?;
                        pt.named_timer_ops.push(PendingNamedTimerOp::Cancel {
                            key: timer_key.to_string(),
                            charge,
                        });
                    }
                }
                OpRef::RawProbe {
                    actor_id,
                    call_id,
                    req_bytes,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    self.handle_raw_probe_op(actor_id, call_id, req_bytes);
                }
                OpRef::Log { msg } => {
                    self.log_line(msg);
                }
                OpRef::DecodeFail {
                    handle_or_fh,
                    is_family,
                    detail,
                } => {
                    self.record_decode_fail(handle_or_fh, is_family, detail);
                }
                OpRef::HaltFailed { reason } => {
                    let clamped = cut(reason, MAX_TEXT_LEN);
                    self.halted_failed = Some(clamped.to_string());
                }
                OpRef::NoteSendFull { handle, count } => {
                    // The guest appends synchronous refusal counts after its turn records.
                    #[cfg(feature = "faults")]
                    if committed_here
                        && count > 0
                        && let Some(c) = self.m.sys.ledger.faults.get()
                        && let Some(hd) = self.handle(handle)
                    {
                        c.record(
                            funga_stroma::faults::Issue::PassedFull,
                            &hd.kind,
                            self.m.name.to_string(),
                        );
                    }
                    if self.m.caps.trust_guest_telemetry {
                        if let Some(hd) = self.handle(handle) {
                            for _ in 0..count.min(64) {
                                hd.note_refused_full();
                            }
                        }
                        if let Some(aid) = default_actor
                            && let Some(ga) = self.actor_by_idx_mut(aid)
                            && let Some(win) = ga.declared_targets.get_mut(&handle)
                        {
                            win.saw_send_full = true;
                        }
                    }
                }
                OpRef::NoteBudgetRefusal { count } => {
                    if self.m.caps.trust_guest_telemetry {
                        for _ in 0..count.min(64) {
                            self.m.budget.refusals.fetch_add(1, Ordering::Relaxed);
                            self.m.account.inc_refused();
                        }
                    }
                }
                OpRef::NotePermRefusal { kind, dir, reason } => {
                    if self.m.caps.trust_guest_telemetry && kind.len() <= MAX_KIND_LEN && dir.len() <= 32 {
                        let core_reason = match reason {
                            funga_stroma::RefusalReason::NoGrant => RefusalReason::NoGrant,
                            funga_stroma::RefusalReason::Revoked => RefusalReason::Revoked,
                            funga_stroma::RefusalReason::RateLimited => RefusalReason::RateLimited,
                            funga_stroma::RefusalReason::NotOwner => RefusalReason::NotOwner,
                            funga_stroma::RefusalReason::PrivateSlot => RefusalReason::PrivateSlot,
                            funga_stroma::RefusalReason::ShapeFingerprintMismatch => {
                                RefusalReason::ShapeFingerprintMismatch
                            }
                            funga_stroma::RefusalReason::UndeclaredSendTarget => RefusalReason::UndeclaredSendTarget,
                        };
                        let refusal = Refusal::new(kind, dir, core_reason, "refused in guest");
                        self.m.grants.note_denial();
                        self.m.record_perm_refusal(&refusal);
                        self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                    }
                }
                OpRef::NoteLogDropped { lines, bytes } => {
                    if self.m.caps.trust_guest_telemetry {
                        let max_lines = 1_024u64;
                        let clamped_lines = lines.min(max_lines);
                        let clamped_bytes = bytes.min(clamped_lines.saturating_mul(MAX_LOG_LEN as u64));
                        self.m.record_dropped_logs(clamped_lines, clamped_bytes);
                    }
                }
                OpRef::NoteClockUsed { count } if self.m.caps.trust_guest_telemetry => {
                    let now_ns = self.m.sys.rt.now().0;
                    for _ in 0..count.min(64) {
                        let _ = self.m.grants.check_clock_for_entry(&self.m.name, now_ns);
                    }
                }
                OpRef::NoteClockUsed { .. } => {}
            }
        }

        #[cfg(test)]
        self.unspent.push((*self.price.get_mut()).max(0));
        *self.price.get_mut() = UNPRICED;
        drop(batch_wg.take());
        let ready = std::mem::take(&mut p2.ready_to_commit_turns);
        for (aid, pt) in ready {
            self.commit_pending_turn_value(aid, pt);
        }
        if !deferred_direct.is_empty() {
            let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
            for item in deferred_direct {
                match item {
                    DeferredDirect::Emit { ev, val, pcharge } => {
                        let _ = ev.emit_charged(val, None, pcharge);
                    }
                    DeferredDirect::SendStaged {
                        staged,
                        held,
                        sender,
                        label,
                    } => {
                        drop(held);
                        if let Err(err) = staged.commit(self.m.sys.rt.now()) {
                            self.m.sys.record_commit_send_failure(sender, self.m.id, &label, &err);
                        }
                    }
                }
            }
        }
        for op in calls {
            if let OpRef::Call {
                actor_id,
                call_id,
                target,
                limit,
                req,
            } = op
                && (actor_id == 0 || self.actor_by_idx(actor_id).is_some_and(|ga| ga.alive))
            {
                self.m.boundary.calls_out.fetch_add(1, Ordering::Relaxed);
                self.handle_async_call(actor_id, call_id, target, limit, req);
            }
        }
        Ok(())
    }

    /// The slot that the first look at the batch found, or the one that was opened in it. `None` if the module let go of it.
    fn found_slot(&self, found: Found, handle: u32, dir: Dir) -> Result<Option<Open>, CallError> {
        if let Found::Slot(open) = found {
            return Ok(Some(open).filter(|o| !o.core().is_gone()));
        }
        let Some(hd) = self.handle(handle) else {
            return Ok(None);
        };
        let open = self.m.may_handle(hd, dir).map_err(CallError::Refused)?;
        Ok(Some(open))
    }

    /// The same for a family to write to, with what to ask when the handler ends.
    fn found_family(
        &self,
        found: Found,
        fh: u32,
    ) -> Result<Option<(Arc<funga_stroma_core::system::FamilyIdx>, Later)>, CallError> {
        if let Found::Family(fam, later) = found {
            return Ok(Some((fam, later)));
        }
        let Some(fe) = self.family_handle(fh) else {
            return Ok(None);
        };
        let fam = self.m.ask_family_write(fe).map_err(CallError::Refused)?;
        Ok(Some((fam.clone(), Later::Family(fam, fe.write_dir()))))
    }

    /// What a handler wrote before it waited becomes real now: whether the module may still write there.
    fn ask_staged_writes(&self, actor_id: u32) -> Result<(), CallError> {
        let Some(pt) = self.pending_turns.get(&actor_id) else {
            return Ok(());
        };
        let states = pt.state_ops.values().map(|(_, later)| later);
        let mut all = states.chain(pt.family_ops.values().map(|(later, _)| later));
        all.try_for_each(|later| self.m.still(later))
    }

    fn stage_owner(&mut self, batch: &mut Phase2BatchState, actor: u32, id: u64) -> Result<(), CallError> {
        batch.touched_pending.insert(actor);
        self.pending_turn(actor)?;
        self.reserve(DECLARATION).map_err(|_| CallError::OutOfMemory)?;
        let turn = self.open_turn(actor);
        turn.staged_bytes += DECLARATION;
        turn.declarations.push(id);
        Ok(())
    }

    /// The turn that `actor_id` has open. It is opened if there is room for it.
    fn pending_turn(&mut self, actor_id: u32) -> Result<&mut PendingTurn, CallError> {
        if !self.pending_turns.contains_key(&actor_id) && self.reserve(cost::ENVELOPE).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        Ok(self.open_turn(actor_id))
    }

    /// The same; a new one has its memory already.
    fn open_turn(&mut self, actor_id: u32) -> &mut PendingTurn {
        let (host_aid, is_group) = self
            .actor_by_idx(actor_id)
            .map(|ga| (ga.rec.id, matches!(ga.trig, Trig::Group { .. })))
            .unwrap_or((0, false));
        self.pending_turns.entry(actor_id).or_insert_with(|| PendingTurn {
            declarations: Vec::new(),
            txn: if is_group {
                funga_stroma_core::WriteTxn::new_group(host_aid)
            } else {
                funga_stroma_core::WriteTxn::new(host_aid)
            },
            base_charge: cost::ENVELOPE,
            staged_bytes: 0,
            state_ops: HashMap::new(),
            state_handles_touched: Vec::new(),
            family_ops: HashMap::new(),
            named_timer_ops: Vec::new(),
            suspended_count: 0,
        })
    }

    fn resolve_call_handle(&mut self, actor_id: u32, wid: u32) -> Result<Open, CallError> {
        let _ = self.try_rebind_handle(wid);
        if let Some(hd) = self.handle(wid) {
            return self.m.may_handle(hd, Dir::Call).map_err(CallError::Refused);
        }
        if let Some((eff, ns, key, declared)) = self.absent_handles.get(&wid).cloned() {
            return self.may_target(
                actor_id,
                &eff,
                &ns,
                &key,
                &declared,
                "has no live listener for this key",
            );
        }
        Err(CallError::InvalidHandle)
    }

    fn resolve_family_target(&self, actor_id: u32, fh: u32, kind: &str, key: &[u8]) -> Result<Open, CallError> {
        let (eff_kind, ns, declared) = match self.family_handle(fh) {
            Some(fe) => (fe.kind().to_string(), fe.ns().to_vec(), fe.declared_kind.clone()),
            None => {
                let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                (self.m.resolve_imported_kind(&rk), Vec::new(), rk)
            }
        };
        self.may_target(
            actor_id,
            &eff_kind,
            &ns,
            key,
            &declared,
            "has no live listener for this key",
        )
    }

    fn handle_async_call(
        &mut self,
        actor_id: u32,
        call_id: u64,
        target: CallTargetRef<'_>,
        limit: Option<funga_stroma::v2_wire::CallLimit>,
        req_bytes: &[u8],
    ) {
        let owner = (actor_id != 0).then_some(actor_id);
        let asked = match target {
            CallTargetRef::Handle(wid) => self.resolve_call_handle(actor_id, wid),
            CallTargetRef::FamilyKey { fh, kind, key } => self.resolve_family_target(actor_id, fh, kind, key),
        };
        let target = match asked {
            Ok(target) => target,
            Err(e) => {
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: e.to_bytes(),
                    },
                );
                return;
            }
        };
        let sender_actor = owner
            .and_then(|aid| self.actor_by_idx(aid).map(|ga| ga.rec.id))
            .unwrap_or(0);
        if let Some(err) = self.m.sys.call_target_error(target.core(), sender_actor) {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: err.to_bytes(),
                },
            );
            return;
        }
        let Some(req_er) = target.req() else {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::InvalidHandle.to_bytes(),
                },
            );
            return;
        };
        let charge = cost::ENVELOPE.saturating_add(req_bytes.len() as i64);
        if self.m.budget.reserve(&self.m, charge).is_err() {
            self.m.account.inc_refused();
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::OutOfMemory.to_bytes(),
                },
            );
            return;
        }
        // Everything else is asked first, so that only what goes out counts against the limit.
        let checked = req_er
            .check_size(req_bytes.len())
            .and_then(|()| self.m.use_open(&target, Dir::Call));
        let used = match checked {
            Ok(used) => used,
            Err(e) => {
                self.m.budget.release(&self.m, charge);
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: e.to_bytes(),
                    },
                );
                return;
            }
        };
        let now = self.m.sys.rt.now();
        let _ag = funga_stroma_core::seam::enter_actor(sender_actor);
        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        let want = if limit.is_some_and(|l| !l.still_do) {
            Want::AnswerInTime
        } else {
            Want::Answer
        };
        match req_er.send_for(req_bytes, self.m.id, want, None, None, now, cost::ENVELOPE) {
            Ok(Some(rx)) => {
                let deadline = limit.map(|l| {
                    // An answer is not waited for shorter than for a timer.
                    let dl = now.add(Duration::from_millis(l.ms.max(self.m.caps.min_timer_delay_ms)));
                    self.m.sys.rt.sleep_until_classed(dl, TimerClass::OneShot)
                });
                self.outbound.insert(
                    call_id,
                    OutEntry::Call {
                        rx,
                        deadline,
                        owner_actor: owner,
                        charge,
                        started_ns: now.0.max(1),
                        target_kind: target.core().kind.to_string(),
                        target: Some(target.later(Dir::Call)),
                    },
                );
                self.refresh_waiting_call_state();
                self.m.dirty.mark(crate::module::REPLIES);
            }
            Ok(None) => {
                self.m.budget.release(&self.m, charge);
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: CallError::NoReply.to_bytes(),
                    },
                );
            }
            Err(e) => {
                #[cfg(feature = "faults")]
                if e == CallError::Full && actor_id != 0 && self.m.sys.ledger.faults.get().is_some() {
                    self.full_targets
                        .entry(actor_id)
                        .or_default()
                        .insert(target.core().kind.to_string());
                }
                self.m.grants.take_back(&self.m.name, used.into_iter().collect());
                self.m.budget.release(&self.m, charge);
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: e.to_bytes(),
                    },
                );
            }
        }
    }

    /// Serve `OP_SEND_ASYNC` (`To::send_async`, `ToFamily::send_async`,
    /// `funga_stroma::send_dynamic_slot_async`): reserves a place in the target mailbox at the
    /// `.await` (under the `25%`/`50%` sender-share limits, returning `Err(CallError::Full)`
    /// immediately if full) and stages delivery in `PendingTurn` so it delivers at handler commit
    /// with the rest of the handler's writes.
    ///
    /// `held`: memory for the message and for a turn, `None` if there was none.
    fn handle_send_async(
        &mut self,
        actor_id: u32,
        call_id: u64,
        target: SendAsyncTargetRef<'_>,
        msg: &[u8],
        held: Option<Charge>,
    ) {
        let owner = (actor_id != 0).then_some(actor_id);
        let reply_err = |this: &mut Self, err: CallError| {
            this.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: err.to_bytes(),
                },
            );
        };
        if msg.len() > MAX_PAYLOAD_LEN {
            self.m.account.inc_refused();
            reply_err(self, CallError::OutOfMemory);
            return;
        }
        // Asked before anything is looked up: whether there is such a slot is for those to know who may use it.
        let asked = match target {
            SendAsyncTargetRef::Handle(wid) => self.resolve_call_handle(actor_id, wid),
            SendAsyncTargetRef::FamilyKey { fh, kind, key } => self.resolve_family_target(actor_id, fh, kind, key),
            SendAsyncTargetRef::DynamicSlot { kind, key } => {
                let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                let eff_kind = self.m.resolve_imported_kind(&rk);
                let covered = self.m.name_is_own(&eff_kind) || {
                    let decl = self.m.decl.read();
                    decl.derived_needs()
                        .iter()
                        .any(|n| n.covers_kind(&rk) && n.dir() == "call")
                };
                if covered {
                    self.may_target(actor_id, &eff_kind, &[], key, &rk, "not found")
                } else {
                    let rk = cut(&rk, MAX_KIND_LEN);
                    let r = Refusal::new(
                        rk,
                        "call",
                        RefusalReason::NoGrant,
                        format!("dynamic send target `{rk}` is not covered by any declared need or pattern"),
                    );
                    self.m.record_perm_refusal(&r);
                    self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                    Err(CallError::Refused(r))
                }
            }
        };
        let open = match asked {
            Ok(open) => open,
            Err(e) => {
                reply_err(self, e);
                return;
            }
        };
        let core = open.core().clone();
        let sender_actor = owner
            .and_then(|aid| self.actor_by_idx(aid).map(|ga| ga.rec.id))
            .unwrap_or(0);
        if let Some(err) = self.m.sys.call_target_error(&core, sender_actor) {
            reply_err(self, err);
            return;
        }
        let Some(req) = open.req().cloned() else {
            reply_err(self, CallError::InvalidHandle);
            return;
        };
        // The size first: it is wrong whatever is free, and nothing is used up for it.
        if let Err(e) = req.check_size(msg.len()) {
            reply_err(self, e);
            return;
        }
        let Some(held) = held else {
            self.m.account.inc_refused();
            reply_err(self, CallError::OutOfMemory);
            return;
        };
        match self.stage_async(actor_id, &target, &open, req.as_ref(), sender_actor, msg, held) {
            Ok(()) => self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_ONEWAY_OK,
                    payload: Vec::new(),
                },
            ),
            Err(e) => {
                #[cfg(feature = "faults")]
                if e == CallError::Full && actor_id != 0 && self.m.sys.ledger.faults.get().is_some() {
                    self.full_targets
                        .entry(actor_id)
                        .or_default()
                        .insert(core.kind.to_string());
                }
                reply_err(self, e)
            }
        }
    }

    /// Stage a message for the end of the handler. If it is refused, for whatever reason, everything is as before, also whether
    /// the handler has anything staged.
    #[allow(clippy::too_many_arguments)]
    fn stage_async(
        &mut self,
        actor_id: u32,
        target: &SendAsyncTargetRef<'_>,
        open: &Open,
        req: &dyn ErasedReq,
        sender: u64,
        msg: &[u8],
        mut held: Charge,
    ) -> Result<(), CallError> {
        let env_charge = cost::ENVELOPE.saturating_add(msg.len() as i64);
        let for_turn = held.split(cost::ENVELOPE);
        let (from, payload) = (self.m.id, Bytes::from_slice(msg));
        let _ag = funga_stroma_core::seam::enter_actor(sender);
        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        // If the target is a declared `To<M>` of the actor that has a place left for this entry, that one is given back first, so
        // that the sender can use its whole share.
        let mut declared = match target {
            SendAsyncTargetRef::Handle(wid) => self
                .actor_by_idx_mut(actor_id)
                .and_then(|ga| ga.declared_targets.get_mut(wid))
                .and_then(|win| win.places.as_mut())
                .filter(|p| p.slot == open.core().id && p.left > 0),
            _ => None,
        };
        if let Some(places) = &mut declared {
            places.left -= 1;
            req.release_places(sender, 1);
        }
        let staged = req
            .reserve_send(sender, sender, from, payload, None, None, env_charge)
            .inspect_err(|_| {
                if let Some(places) = declared {
                    places.left += req.reserve_places(sender, 1).unwrap_or(0) as u32;
                }
            })?;
        let used = self.m.use_open(open, Dir::Call)?;
        self.batch_uses.extend(used);
        // Nothing can fail from here on.
        let commit = if_still(self.m.clone(), open.later(Dir::Call), staged, held);
        let mid = self.m.id;
        if !self.pending_turns.contains_key(&actor_id) {
            for_turn.keep();
        }
        let pt = self.open_turn(actor_id);
        pt.txn.stage_send_at(open.core().clone(), sender, mid, commit);
        Ok(())
    }

    /// The request slot of that name, to send to. Not counted yet.
    /// If no live slot exists yet, checks whether one is coming (`Full`) or absent (`Gone`).
    fn may_target(
        &self,
        actor_id: u32,
        kind: &str,
        ns: &[u8],
        key: &[u8],
        declared: &str,
        absent: &str,
    ) -> Result<Open, CallError> {
        let map_err = |e| match e {
            CallError::Refused(mut r) => {
                r.target = cut(declared, MAX_KIND_LEN).to_string();
                CallError::Refused(r)
            }
            e => e,
        };
        if let Some(open) = self.m.may_named(kind, ns, key, Dir::Call).map_err(map_err)? {
            return Ok(open);
        }
        // To ask for what is not there is a use too: how often a module may do that has the same limit.
        let _ = self.m.ask_named(kind, ns, key, Dir::Call).map_err(map_err)?;
        let staged = |f| {
            self.pending_turns
                .get(&actor_id)
                .is_some_and(|pt| pt.txn.has_staged_family_key(f, key))
        };
        if let Some(fam) = self.m.sys.lookup_family_scoped(kind, ns) {
            self.m.sys.make_way(kind, &fam, key, &staged);
        }
        match self.m.sys.lookup_or_coming(kind, ns, key, &staged) {
            Ok(Some(_)) => self
                .m
                .may_named(kind, ns, key, Dir::Call)
                .map_err(map_err)?
                .ok_or_else(|| CallError::Gone(format!("send target `{declared}` {absent}"))),
            Ok(None) => Err(CallError::Full),
            Err(_) => Err(CallError::Gone(format!("send target `{declared}` {absent}"))),
        }
    }

    fn handle_sleep_op(&mut self, actor_id: u32, call_id: u64, ms: u64, flags: u8) {
        let owner = (actor_id != 0).then_some(actor_id);
        let periodic = (flags & SLEEP_FLAG_PERIODIC) != 0;
        let has_guest_staged = (flags & SLEEP_FLAG_HAS_STAGED) != 0;
        let class = if periodic {
            TimerClass::Periodic
        } else {
            TimerClass::OneShot
        };
        let asked = self.check_delay(ms).and_then(|()| self.m.ask_service("core/Now@1"));
        if let Err(e) = asked.map(|used| self.batch_uses.extend(used)) {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: e.to_bytes(),
                },
            );
            return;
        }
        if !self.in_init {
            let uncommitted_summary: Option<String> = if has_guest_staged {
                Some("1 staged task/timer".into())
            } else {
                self.pending_turns
                    .get(&actor_id)
                    .and_then(|pt| {
                        pt.txn.uncommitted_timer_summary().or_else(|| {
                            if !pt.state_ops.is_empty() || !pt.family_ops.is_empty() || !pt.named_timer_ops.is_empty() {
                                Some("uncommitted staged writes".into())
                            } else {
                                None
                            }
                        })
                    })
                    .or_else(|| {
                        self.actor_by_idx(actor_id)
                            .filter(|ga| matches!(ga.trig, Trig::Group { .. }))
                            .map(|_| "uncommitted group state".into())
                    })
            };
            if let Some(summary) = uncommitted_summary {
                let actor_info = self
                    .actor_by_idx(actor_id)
                    .map(|ga| (ga.name.clone(), ga.id, ga.rec.clone()));
                let actor_label = match &actor_info {
                    Some((name, id, _)) => {
                        format!("WASM module `{}` handler `{name}` (id={id})", self.m.name)
                    }
                    None => format!("WASM module `{}` handler `<unknown>`", self.m.name),
                };
                let owner_tag = format!("mod:{}", self.m.id);
                let msg = self
                    .m
                    .sys
                    .record_uncommitted_timer_wait_for(&owner_tag, &actor_label, class, &summary);
                if self.logs.len() >= 32 {
                    self.logs.remove(0);
                }
                self.logs.push(msg.clone());
                self.m.health.errors.fetch_add(1, Ordering::Relaxed);
                self.m.note_error(&msg);
                self.m.note_failure_now();
                if let Some((_, _, rec)) = actor_info {
                    rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    *rec.health.last_error.lock() = Some(msg.clone());
                }
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: CallError::Failed(msg).to_bytes(),
                    },
                );
                return;
            }
        }
        if self.m.budget.reserve(&self.m, cost::TIMER).is_err() {
            self.m.account.inc_refused();
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::OutOfMemory.to_bytes(),
                },
            );
            return;
        }
        self.m.health.timers_armed.fetch_add(1, Ordering::Relaxed);
        let deadline = self.m.sys.rt.now().add(Duration::from_millis(ms));
        let fut = self.m.sys.rt.sleep_until_classed(deadline, class);
        self.outbound.insert(
            call_id,
            OutEntry::Sleep {
                fut,
                owner_actor: owner,
                charge: cost::TIMER,
            },
        );
        self.m.dirty.mark(crate::module::REPLIES);
    }

    fn handle_random_bytes_op(&mut self, actor_id: u32, call_id: u64, len: u32) {
        self.record_opened_need("core/RandomBytes@1", "service", "service");
        let owner = (actor_id != 0).then_some(actor_id);
        let asked = self.m.ask_service("core/RandomBytes@1");
        if let Err(e) = asked.map(|used| self.batch_uses.extend(used)) {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: e.to_bytes(),
                },
            );
            return;
        }
        if len > MAX_RANDOM_LEN {
            self.m.account.inc_refused();
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::Failed(format!("random_bytes length {len} exceeds {MAX_RANDOM_LEN}"))
                        .to_bytes(),
                },
            );
            return;
        }
        if len == 0 {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_OK,
                    payload: Vec::new(),
                },
            );
            return;
        }
        // Per-module sliding 1-second rate limit on `core/RandomBytes@1`.
        let now_ns = self.m.sys.rt.now().0;
        let window_ns = 1_000_000_000u64;
        while let Some(&(ts, _)) = self.random_window.front() {
            if now_ns.saturating_sub(ts) >= window_ns {
                if let Some((_, old_b)) = self.random_window.pop_front() {
                    self.random_window_bytes = self.random_window_bytes.saturating_sub(old_b);
                }
            } else {
                break;
            }
        }
        let len_u64 = u64::from(len);
        if (self.random_window.len() as u32) >= self.m.caps.max_random_calls_per_sec
            || self.random_window_bytes.saturating_add(len_u64) > self.m.caps.max_random_bytes_per_sec
        {
            let r = Refusal::new(
                "core/RandomBytes@1",
                "service",
                RefusalReason::RateLimited,
                "random_bytes rate limit exceeded",
            );
            self.m.record_perm_refusal(&r);
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::Refused(r).to_bytes(),
                },
            );
            return;
        }
        self.random_window.push_back((now_ns, len_u64));
        self.random_window_bytes = self.random_window_bytes.saturating_add(len_u64);
        let Some(core) = self.m.sys.lookup("core/RandomBytes@1", &[]) else {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::Refused(Refusal::new(
                        "core/RandomBytes@1",
                        "service",
                        RefusalReason::NoGrant,
                        "install a provider plugin serving `core/RandomBytes@1`",
                    ))
                    .to_bytes(),
                },
            );
            return;
        };
        let Some(Erased::Req(req)) = self.m.sys.erased(&core) else {
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::Failed("core/RandomBytes@1 not bridged".into()).to_bytes(),
                },
            );
            return;
        };
        let charge = cost::ENVELOPE.saturating_add(len as i64);
        if self.m.budget.reserve(&self.m, charge).is_err() {
            self.m.account.inc_refused();
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::OutOfMemory.to_bytes(),
                },
            );
            return;
        }
        let now = self.m.sys.rt.now();
        match req.send(&len.to_bytes(), self.m.id, true, None, None, now, 0) {
            Ok(Some(inner_rx)) => {
                // Unwrap the `Vec<u8>` Codec length-prefix produced by `RandomBytesReq` reply.
                let unpacked_rx = ErasedReply(
                    Box::pin(async move {
                        let reply_bytes = inner_rx.await?;
                        let vec = Vec::<u8>::from_bytes(&reply_bytes).map_err(|e| CallError::Decode(e.0))?;
                        if vec.len() != len as usize {
                            return Err(CallError::Failed("random_bytes length mismatch".into()));
                        }
                        Ok(Bytes::new(vec))
                    }),
                    None,
                );
                self.outbound.insert(
                    call_id,
                    OutEntry::Call {
                        rx: unpacked_rx,
                        deadline: None,
                        owner_actor: owner,
                        charge,
                        started_ns: now.0.max(1),
                        target_kind: "core/RandomBytes@1".into(),
                        target: None,
                    },
                );
                self.refresh_waiting_call_state();
                self.m.dirty.mark(crate::module::REPLIES);
            }
            Ok(None) => {
                self.m.budget.release(&self.m, charge);
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: CallError::NoReply.to_bytes(),
                    },
                );
            }
            Err(e) => {
                self.m.budget.release(&self.m, charge);
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_CALL_ERR,
                        payload: e.to_bytes(),
                    },
                );
            }
        }
    }

    fn alloc_probe_handle_wid(&mut self) -> (u32, u32) {
        while let Some(wid) = self.free_probe_handles.pop() {
            if !self.handles.contains_key(&wid) {
                let g = self.handle_gens.get(&wid).copied().unwrap_or(1);
                return (wid, g);
            }
        }
        let mut wid = self.next_probe_handle_wid.max(1);
        while self.handles.contains_key(&wid) || wid == 0 {
            wid = wid.wrapping_add(1);
            if wid == 0 {
                wid = 1;
            }
        }
        self.next_probe_handle_wid = wid.wrapping_add(1).max(1);
        let g = self.handle_gens.get(&wid).copied().unwrap_or(1);
        (wid, g)
    }

    fn alloc_probe_family_wid(&mut self) -> (u32, u32) {
        let mut fh = self.next_probe_family_wid.max(1);
        while self.family_handles.contains_key(&fh) || fh == 0 {
            fh = fh.wrapping_add(1);
            if fh == 0 {
                fh = 1;
            }
        }
        self.next_probe_family_wid = fh.wrapping_add(1).max(1);
        let g = self.family_gens.get(&fh).copied().unwrap_or(1);
        (fh, g)
    }

    fn alloc_probe_actor_wid(&mut self) -> (u32, u32) {
        while let Some(aid) = self.free_probe_actors.pop() {
            if !self.actors.contains_key(&aid) {
                let g = self.actor_gens.get(&aid).copied().unwrap_or(1);
                return (aid, g);
            }
        }
        let mut aid = self.next_probe_actor_wid.max(1);
        while self.actors.contains_key(&aid) || aid == 0 {
            aid = aid.wrapping_add(1);
            if aid == 0 {
                aid = 1;
            }
        }
        self.next_probe_actor_wid = aid.wrapping_add(1).max(1);
        let g = self.actor_gens.get(&aid).copied().unwrap_or(1);
        (aid, g)
    }

    fn check_raw_handle(&self, raw: u64) -> Result<u32, CallError> {
        let wid = raw as u32;
        let g = (raw >> 32) as u32;
        if wid == 0 {
            return Err(CallError::InvalidHandle);
        }
        let expected_g = self.handle_gens.get(&wid).copied().unwrap_or(1);
        if (g == 0 && expected_g != 1) || (g != 0 && g != expected_g) {
            return Err(CallError::InvalidHandle);
        }
        if self.handle(wid).is_none() {
            return Err(CallError::InvalidHandle);
        }
        Ok(wid)
    }

    fn check_raw_family(&self, fh_raw: u64) -> Result<u32, CallError> {
        let fh = fh_raw as u32;
        let g = (fh_raw >> 32) as u32;
        if fh == 0 {
            return Err(CallError::InvalidHandle);
        }
        let expected_g = self.family_gens.get(&fh).copied().unwrap_or(1);
        if (g == 0 && expected_g != 1) || (g != 0 && g != expected_g) {
            return Err(CallError::InvalidHandle);
        }
        if self.family_handle(fh).is_none() {
            return Err(CallError::InvalidHandle);
        }
        Ok(fh)
    }

    fn pack_host_raw(wid: u32, g: u32) -> u64 {
        if wid == 0 {
            return 0;
        }
        let gn = (g & 0x7FFF_FFFF).max(1);
        (u64::from(gn) << 32) | u64::from(wid)
    }

    fn bump_host_gen(cur: u32) -> u32 {
        let n = cur.wrapping_add(1) & 0x7FFF_FFFF;
        if n == 0 { 1 } else { n }
    }

    fn handle_raw_probe_op(&mut self, actor_id: u32, call_id: u64, req_bytes: &[u8]) {
        let owner = (actor_id != 0).then_some(actor_id);
        if !self.m.allow_raw_probe {
            let refusal = Refusal::new(
                "raw_probe",
                "call",
                RefusalReason::NoGrant,
                "OP_RAW_PROBE is disabled for this module",
            );
            self.m.record_perm_refusal(&refusal);
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            self.insert_immediate_reply(
                call_id,
                owner,
                AsyncReply::Call {
                    call_id,
                    status: REPLY_STATUS_CALL_ERR,
                    payload: CallError::Refused(refusal).to_bytes(),
                },
            );
            return;
        }
        let res = match RawProbeReq::from_bytes(req_bytes) {
            Ok(req) => self.eval_raw_probe_depth(actor_id, req, 0),
            Err(e) => Err(CallError::Decode(e.0)),
        };
        let reply = match res {
            Ok(resp) => AsyncReply::Call {
                call_id,
                status: REPLY_STATUS_OK,
                payload: resp.to_bytes(),
            },
            Err(ce) => AsyncReply::Call {
                call_id,
                status: REPLY_STATUS_CALL_ERR,
                payload: ce.to_bytes(),
            },
        };
        self.insert_immediate_reply(call_id, owner, reply);
    }

    fn eval_raw_probe_depth(
        &mut self,
        actor_id: u32,
        req: RawProbeReq,
        depth: usize,
    ) -> Result<RawProbeResp, CallError> {
        match req {
            RawProbeReq::OpenSlot {
                kind,
                shape,
                ns,
                key,
                flags,
                shape_fp,
            } => {
                let (wid, g) = self.alloc_probe_handle_wid();
                if let Err(e) = self.open_slot_live(SlotOpenArgs {
                    handle: wid,
                    declared_kind: &kind,
                    shape,
                    ns: &ns,
                    key: &key,
                    flags,
                    shape_fp,
                    family_member_verified: false,
                    from_raw_probe: true,
                }) {
                    self.free_probe_handles.push(wid);
                    return Err(e);
                }
                Ok(RawProbeResp::Handle(Self::pack_host_raw(wid, g)))
            }
            RawProbeReq::RemoveSlot { raw } => {
                let wid = self.check_raw_handle(raw)?;
                if !self.handle_gens.contains_key(&wid) && self.handle_gens.len() >= self.m.caps.max_handles {
                    self.m.account.inc_refused();
                    return Err(CallError::Full);
                }
                if let Some(hd) = self.handles.remove(&wid) {
                    self.imported_handles.retain(|&x| x != wid);
                    self.imported_state_handles.retain(|&x| x != wid);
                    self.handle_bytes -= hd.charge;
                    self.m.budget.release(&self.m, hd.charge);
                    self.m.health.live_handles.fetch_sub(1, Ordering::Relaxed);
                    self.remove_own_slot(&hd, "slot removed by module");
                }
                let slot_g = self.handle_gens.entry(wid).or_insert(1);
                *slot_g = Self::bump_host_gen(*slot_g);
                if self.free_probe_handles.len() < self.m.caps.max_handles {
                    self.free_probe_handles.push(wid);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::DropHandle { raw } => {
                let wid = self.check_raw_handle(raw)?;
                if !self.handle_gens.contains_key(&wid) && self.handle_gens.len() >= self.m.caps.max_handles {
                    self.m.account.inc_refused();
                    return Err(CallError::Full);
                }
                if let Some(hd) = self.handles.remove(&wid) {
                    self.imported_handles.retain(|&x| x != wid);
                    self.imported_state_handles.retain(|&x| x != wid);
                    self.handle_bytes -= hd.charge;
                    self.m.budget.release(&self.m, hd.charge);
                    self.m.health.live_handles.fetch_sub(1, Ordering::Relaxed);
                }
                let slot_g = self.handle_gens.entry(wid).or_insert(1);
                *slot_g = Self::bump_host_gen(*slot_g);
                if self.free_probe_handles.len() < self.m.caps.max_handles {
                    self.free_probe_handles.push(wid);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::InitState { raw, val, claimed_len } => {
                let eff_len = (claimed_len as usize).max(val.len());
                let pre_cost = cost::STATE_VALUE.saturating_add(eff_len as i64);
                if eff_len > MAX_PAYLOAD_LEN || self.m.budget.check(&self.m, pre_cost).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let wid = self.check_raw_handle(raw)?;
                let Some(hd) = self.handle(wid).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let open = self.m.ask_handle(&hd, Dir::Publish).map_err(CallError::Refused)?;
                let core = open.core();
                let _sg = funga_stroma_core::seam::enter_setup_scope(self.m.scope);
                self.m.sys.check_state_init(core)?;
                let Some(st_er) = open.state() else {
                    return Err(CallError::InvalidHandle);
                };
                if st_er.latest().is_some() {
                    return Ok(RawProbeResp::Bool(false));
                }
                let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                if self.m.budget.reserve(&self.m, new_cost).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let prev = self.m.published_charged.lock().insert(core.id, new_cost).unwrap_or(0);
                if prev > 0 {
                    self.m.budget.release(&self.m, prev);
                }
                let seeded = st_er.init_once(&val).map_err(|e| CallError::Decode(e.0))?;
                if matches!(core.status(), Status::Empty | Status::Starting) {
                    core.set_status(Status::Ready);
                }
                Ok(RawProbeResp::Bool(seeded))
            }
            RawProbeReq::Publish { raw, val, claimed_len } => {
                let eff_len = (claimed_len as usize).max(val.len());
                let pre_cost = cost::STATE_VALUE.saturating_add(eff_len as i64);
                if eff_len > MAX_PAYLOAD_LEN || self.m.budget.check(&self.m, pre_cost).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let wid = self.check_raw_handle(raw)?;
                let Some(hd) = self.handle(wid).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let open = self.m.ask_handle(&hd, Dir::Publish).map_err(CallError::Refused)?;
                let core = open.core();
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                self.m.sys.check_state_writer(core, host_aid)?;
                let Some(st_er) = open.state() else {
                    return Err(CallError::InvalidHandle);
                };
                let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                let prev = self.m.published_charged.lock().get(&core.id).copied().unwrap_or(0);
                if new_cost > prev && self.m.budget.reserve(&self.m, new_cost - prev).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                if new_cost < prev {
                    self.m.budget.release(&self.m, prev - new_cost);
                }
                self.m.published_charged.lock().insert(core.id, new_cost);
                if let Ok(false) = st_er.publish_if_changed(&val, None) {
                    self.m.sys.record_noop_publish(core);
                }
                if matches!(core.status(), Status::Empty | Status::Starting) {
                    core.set_status(Status::Ready);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::ReadSlot { raw } => {
                let wid = self.check_raw_handle(raw)?;
                let open = self.ask_wid(wid, Dir::Read)?;
                if open.core().is_gone() {
                    return Err(CallError::Gone("slot removed".into()));
                }
                let Some(state) = open.state() else {
                    return Err(CallError::InvalidHandle);
                };
                let bytes = state.latest().map(|(_, b)| b.to_vec());
                Ok(RawProbeResp::OptBytes(bytes))
            }
            RawProbeReq::TellRaw { raw, val, claimed_len } => {
                let eff_len = (claimed_len as usize).max(val.len());
                let pre_cost = cost::ENVELOPE.saturating_add(eff_len as i64);
                if eff_len > MAX_PAYLOAD_LEN || self.m.budget.check(&self.m, pre_cost).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let wid = self.check_raw_handle(raw)?;
                let open = self.ask_wid(wid, Dir::Call)?;
                let core = open.core();
                let declared_kind = self.handle(wid).map(|hd| hd.declared_kind.clone()).unwrap_or_default();
                let sender_actor = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                if let Some(err) = self.m.sys.call_target_error(core, sender_actor) {
                    return Err(err);
                }
                if core.is_gone() || (core.shape == "request" && core.producer.lock().is_none()) {
                    let hint = self
                        .m
                        .sys
                        .existing_exports_hint_for_module(Some(&self.m.name), &core.kind, "call")
                        .map(|h| format!(" ({h})"))
                        .unwrap_or_default();
                    return Err(CallError::Gone(format!(
                        "target `{declared_kind}` has no live listener{hint}"
                    )));
                }
                let Some(req_er) = open.req() else {
                    return Err(CallError::InvalidHandle);
                };
                let env_charge = cost::ENVELOPE.saturating_add(val.len() as i64);
                if self.m.budget.check(&self.m, env_charge).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
                req_er.send(&val, self.m.id, false, None, None, self.m.sys.rt.now(), env_charge)?;
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::CallCheckSize { raw, claimed_len } => {
                let pre_cost = cost::ENVELOPE.saturating_add(claimed_len as i64);
                if (claimed_len as usize) > MAX_PAYLOAD_LEN || self.m.budget.check(&self.m, pre_cost).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let _ = self.check_raw_handle(raw)?;
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::OpenFamily {
                kind,
                ns,
                flags,
                shape_fp,
            } => {
                let (fh, g) = self.alloc_probe_family_wid();
                self.open_family_live(fh, &kind, &ns, flags, shape_fp)?;
                Ok(RawProbeResp::Handle(Self::pack_host_raw(fh, g)))
            }
            RawProbeReq::OpenFamilySlot {
                fh_raw,
                kind,
                shape,
                key,
            } => {
                let fh = self.check_raw_family(fh_raw)?;
                let Some(fe) = self.family_handle(fh).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let dir = match shape {
                    SHAPE_STATE => Dir::Read,
                    SHAPE_EVENT => Dir::Subscribe,
                    _ => Dir::Call,
                };
                self.m.ask_named(fe.kind(), fe.ns(), &key, dir).map_err(|e| match e {
                    CallError::Refused(mut r) => {
                        r.target.clone_from(&fe.declared_kind);
                        CallError::Refused(r)
                    }
                    e => e,
                })?;
                let (wid, g) = self.alloc_probe_handle_wid();
                // Opening a member slot through a family handle never grants `StateSlot` ownership,
                // so `own` is forced to `false`.
                if let Err(e) = self.open_slot_live(SlotOpenArgs {
                    handle: wid,
                    declared_kind: fe.kind(),
                    shape,
                    ns: fe.ns(),
                    key: &key,
                    flags: OPEN_FLAG_OPTIONAL,
                    shape_fp: 0,
                    family_member_verified: true,
                    from_raw_probe: true,
                }) {
                    self.free_probe_handles.push(wid);
                    return Err(e);
                }
                if let Some(hd) = self.handle_mut(wid) {
                    hd.disown();
                }
                let _ = kind;
                Ok(RawProbeResp::Handle(Self::pack_host_raw(wid, g)))
            }
            RawProbeReq::FamilyPut { fh_raw, key, val } => {
                if key.len() > MAX_KEY_LEN || val.len() > MAX_PAYLOAD_LEN {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let fh = self.check_raw_family(fh_raw)?;
                let Some(fe) = self.family_handle(fh).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let fam = self.m.ask_family_write(&fe).map_err(CallError::Refused)?;
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                self.m.sys.family_put_raw_slice(&fam, host_aid, &key, &val)?;
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::FamilyRemove { fh_raw, key } => {
                if key.len() > MAX_KEY_LEN {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let fh = self.check_raw_family(fh_raw)?;
                let Some(fe) = self.family_handle(fh).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let fam = self.m.ask_family_write(&fe).map_err(CallError::Refused)?;
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                let removed = self.m.sys.family_remove_raw(&fam, host_aid, &key)?;
                Ok(RawProbeResp::Bool(removed))
            }
            RawProbeReq::FamilyKeysUnscoped { kind } => {
                if kind.is_empty() || kind.len() > MAX_KIND_LEN {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let resolved_declared = crate::decl::resolve_kind_for_module(&kind, &self.m.name);
                let eff_kind = self.m.resolve_imported_kind(&resolved_declared);
                self.m.ask_any_row(&eff_kind, &[], &[Dir::Read]).map_err(|mut r| {
                    r.target = resolved_declared;
                    CallError::Refused(r)
                })?;
                if self.m.sys.lookup_family_scoped(&eff_kind, &[]).is_none() {
                    return Ok(RawProbeResp::Keys(Vec::new()));
                }
                let Some(held) = self.m.hold_named_family(&eff_kind, &[], Dir::Read) else {
                    return Ok(RawProbeResp::Keys(Vec::new()));
                };
                let Some((fam, rows)) = self.m.look_watched(&held, Dir::Read) else {
                    return Ok(RawProbeResp::Keys(Vec::new()));
                };
                let idx = fam.keys.lock();
                let mut out = Vec::new();
                for (kb, core) in idx.iter() {
                    let hidden = core.visibility() == Visibility::Private && core.module() != Some(self.m.id);
                    if !core.is_gone() && !hidden && rows.sees(kb, Some(core)) {
                        out.push(kb.clone());
                    }
                }
                Ok(RawProbeResp::Keys(out))
            }
            RawProbeReq::FamilyList { fh_raw } => {
                let fh = self.check_raw_family(fh_raw)?;
                let q = FamilyRangeQuery {
                    start_kind: FAMILY_BOUND_UNBOUNDED,
                    start_sk: Vec::new(),
                    end_kind: FAMILY_BOUND_UNBOUNDED,
                    end_sk: Vec::new(),
                    limit: u32::MAX,
                    flags: FAMILY_RANGE_KEYS_ONLY,
                };
                let qb = q.to_bytes();
                match self.answer_family_read(actor_id, fh, FamilyReadQueryRef::Range { query_bytes: &qb }) {
                    FamilyReadReplyBody::Range(Ok(rows)) => {
                        Ok(RawProbeResp::Keys(rows.into_iter().map(|(k, _)| k).collect()))
                    }
                    FamilyReadReplyBody::Range(Err(e)) => Err(e),
                    _ => Err(CallError::Failed("unexpected family list reply".into())),
                }
            }
            RawProbeReq::FamilyQuery { fh_raw, query } => {
                let fh = self.check_raw_family(fh_raw)?;
                let body = match &query {
                    RawProbeFamQuery::Len => self.answer_family_read(actor_id, fh, FamilyReadQueryRef::Len),
                    RawProbeFamQuery::Get(kb) => {
                        self.answer_family_read(actor_id, fh, FamilyReadQueryRef::Get { key: kb })
                    }
                    RawProbeFamQuery::Range(qb) => {
                        self.answer_family_read(actor_id, fh, FamilyReadQueryRef::Range { query_bytes: qb })
                    }
                    RawProbeFamQuery::ChangesSince { since_seq, limit } => self.answer_family_read(
                        actor_id,
                        fh,
                        FamilyReadQueryRef::ChangesSince {
                            since_seq: *since_seq,
                            limit: *limit,
                        },
                    ),
                };
                Ok(RawProbeResp::FamilyReply(body))
            }
            RawProbeReq::SpawnRaw { spec_bytes } => {
                if spec_bytes.len() > MAX_SPEC_LEN {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let spec = SpawnSpecV2::from_bytes(&spec_bytes).map_err(|e| CallError::Decode(e.0))?;
                let (aid, g) = self.alloc_probe_actor_wid();
                if let Err(e) = self.install_actor_from_spec(aid, spec) {
                    self.free_probe_actors.push(aid);
                    return Err(e);
                }
                Ok(RawProbeResp::Handle(Self::pack_host_raw(aid, g)))
            }
            RawProbeReq::StopActorRaw { actor_raw } => {
                let aid = actor_raw as u32;
                let g = (actor_raw >> 32) as u32;
                if aid == 0 {
                    return Err(CallError::InvalidHandle);
                }
                let expected_g = self.actor_gens.get(&aid).copied().unwrap_or(1);
                if g != expected_g || !self.actors.get(&aid).is_some_and(|a| a.alive) {
                    return Err(CallError::InvalidHandle);
                }
                if !self.actor_gens.contains_key(&aid) && self.actor_gens.len() >= self.m.caps.max_actors {
                    self.m.account.inc_refused();
                    return Err(CallError::Full);
                }
                self.stop_actor_subtree(aid);
                let slot_g = self.actor_gens.entry(aid).or_insert(1);
                *slot_g = Self::bump_host_gen(*slot_g);
                if self.free_probe_actors.len() < self.m.caps.max_actors {
                    self.free_probe_actors.push(aid);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::DecodeFailRaw { raw, detail } => {
                if let Ok(wid) = self.check_raw_handle(raw) {
                    self.record_decode_fail(wid, false, &detail);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::Batch(items) => {
                if depth >= funga_stroma::v2_wire::MAX_RAW_PROBE_DEPTH {
                    return Err(CallError::Decode(format!(
                        "RawProbeReq::Batch nesting depth exceeds cap {}",
                        funga_stroma::v2_wire::MAX_RAW_PROBE_DEPTH
                    )));
                }
                if items.len() > funga_stroma::v2_wire::MAX_RAW_PROBE_BATCH {
                    return Err(CallError::Decode(format!(
                        "RawProbeReq::Batch item count {} exceeds cap {}",
                        items.len(),
                        funga_stroma::v2_wire::MAX_RAW_PROBE_BATCH
                    )));
                }
                let mut results = Vec::with_capacity(items.len());
                for item in items {
                    results.push(self.eval_raw_probe_depth(actor_id, item, depth.saturating_add(1)));
                }
                Ok(RawProbeResp::Batch(results))
            }
        }
    }

    // Sealed custom-engine accounting hooks.

    #[cfg(feature = "custom-engine")]
    pub(crate) fn module_name(&self) -> &str {
        &self.m.name
    }

    #[cfg(feature = "custom-engine")]
    #[must_use]
    pub(crate) fn update_guest_memory(&mut self, new_bytes: i64) -> bool {
        let clamped = new_bytes.max(0);
        let cur = self.m.account.guest();
        let delta = clamped.saturating_sub(cur);
        if delta == 0 {
            return true;
        }
        let ok = self.m.budget.reserve_guest(&self.m, delta);
        if !ok {
            self.limiter_refused.fetch_add(1, Ordering::Relaxed);
            self.m.account.inc_refused();
        }
        ok
    }

    #[cfg(feature = "custom-engine")]
    pub(crate) fn begin_call_slot_wait(&self) -> bool {
        let prev_in_call = self.m.health.in_call_since_ns.swap(0, Ordering::Relaxed);
        let now = self.m.sys.rt.now().0.max(1);
        self.m.call_begins(&self.m.health.queued_call_since_ns, now);
        self.m.health.call_slot_waits.fetch_add(1, Ordering::Relaxed);
        prev_in_call != 0
    }

    #[cfg(feature = "custom-engine")]
    pub(crate) fn end_call_slot_wait(&self, resume_in_call: bool) {
        let since = self.m.health.queued_call_since_ns.swap(0, Ordering::Relaxed);
        let now = self.m.sys.rt.now().0;
        if since != 0 {
            self.m
                .health
                .total_call_slot_wait_ns
                .fetch_add(now.saturating_sub(since), Ordering::Relaxed);
        }
        if resume_in_call {
            self.m.call_begins(&self.m.health.in_call_since_ns, now.max(1));
        }
    }
}

impl Drop for HostState {
    fn drop(&mut self) {
        self.abort_all_txns();
        self.clear_outbound();
        self.m.health.in_call_since_ns.store(0, Ordering::Relaxed);
        self.clear_call_slot_wait();
        self.m.health.live_handles.store(0, Ordering::Relaxed);
        self.m.health.staged_suspensions.store(0, Ordering::Relaxed);
        self.release_all();
        for a in self.actors.values_mut() {
            if a.alive {
                a.alive = false;
                self.m.sys.actor_finished(&a.rec, None);
            }
            for p in a.rec.produces.lock().iter() {
                self.m.sys.release(p, a.rec.id);
            }
            for f in a.rec.produces_families.lock().iter() {
                self.m.sys.release_family_writer(f, a.rec.id);
            }
            self.m.sys.reclaim_actor(&a.rec);
        }
        for p in self.pass_actor.produces.lock().iter() {
            self.m.sys.release(p, self.pass_actor.id);
        }
        self.pass_claimed.clear();
        if !self.pass_actor.done.is_set() {
            self.m.sys.actor_finished(&self.pass_actor, None);
        }
        self.m.sys.reclaim_actor(&self.pass_actor);
    }
}

/// Sealed lifecycle and accounting surface for external WASM engines on this interface.
#[cfg(feature = "custom-engine")]
pub struct EngineState<'a>(&'a mut HostState);

#[cfg(feature = "custom-engine")]
impl<'a> EngineState<'a> {
    pub fn open(st: &'a mut HostState, cap: &funga_stroma::EngineCap) -> Result<Self, &'static str> {
        if !cap.__matches_sys_key(st.m.sys.sys_key()) {
            return Err("EngineState::open: EngineCap belongs to a different runtime");
        }
        Ok(Self(st))
    }

    pub fn module_name(&self) -> &str {
        self.0.module_name()
    }
    pub fn remaining_budget(&self) -> i64 {
        self.0.remaining_budget_bytes()
    }
    pub fn host_bytes(&self) -> i64 {
        self.0.m.account.host()
    }
    #[must_use]
    pub fn update_guest_memory(&mut self, new_bytes: i64) -> bool {
        self.0.update_guest_memory(new_bytes)
    }
    pub fn is_killed(&self) -> bool {
        self.0.m.ctl.must_end()
    }
    pub fn is_preempted(&self) -> bool {
        !self.0.in_stop && self.0.m.ctl.preempt.load(Ordering::SeqCst)
    }
    pub fn record_refused(&self) {
        self.0.m.account.inc_refused();
    }
    pub fn begin_call_slot_wait(&self) -> bool {
        self.0.begin_call_slot_wait()
    }
    pub fn end_call_slot_wait(&self, resume_in_call: bool) {
        self.0.end_call_slot_wait(resume_in_call);
    }
}
