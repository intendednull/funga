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
use crate::module::{ModShared, check_export_kind_allowed, has_live_provider, resolve_export_key};
use crate::perm::Dir;
use funga_stroma::decl::{
    FAMILY_BOUND_EXCLUDED, FAMILY_BOUND_INCLUDED, FAMILY_BOUND_UNBOUNDED, FAMILY_RANGE_DESCENDING,
    FAMILY_RANGE_FROM_END, FAMILY_RANGE_KEYS_ONLY, FamilyRangeQuery, SPAWN_MODE_FAMILY, SPAWN_MODE_GROUP,
    SPAWN_MODE_MULTI_WATCH,
};
use funga_stroma::v2_wire::{
    AsyncReply, FAM_FLAG_DYNAMIC_INSTANCE, FAM_FLAG_MSG, FAM_FLAG_OPTIONAL, FAM_FLAG_WRITABLE, FamilyReadQueryRef,
    FamilyReadReplyBody, InitEntry, OPEN_FLAG_DECLARE, OPEN_FLAG_DYNAMIC_INSTANCE, OPEN_FLAG_OPTIONAL,
    OPEN_FLAG_PRIVATE, OpRef, OutboxIter, PatternUpdate, REPLY_STATUS_CALL_ERR, REPLY_STATUS_OK,
    REPLY_STATUS_ONEWAY_OK, RawKeyRange, RawProbeFamQuery, RawProbeReq, RawProbeResp, RawWindowSpec, SHAPE_EVENT,
    SHAPE_REQUEST, SHAPE_STATE, SLEEP_FLAG_HAS_STAGED, SLEEP_FLAG_PERIODIC, SeededSlot, SendAsyncTargetRef, SlotUpdate,
    SpawnSpecV2, WINDOW_MODE_AROUND, WindowUpdate, WireBudget,
};
use funga_stroma_core::account::cost;
use funga_stroma_core::chan::event::{EventOverload, EventPayloadCharge};
use funga_stroma_core::erased::{Erased, ErasedReply, ErasedReq, ErasedState, ErasedSub, ReplyBody, ReplyFn, Want};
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
const SCOPED_MSG_NS_TAG: u8 = 0xFC;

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
pub(crate) struct Handle {
    pub(crate) core: Arc<SlotCore>,
    pub(crate) erased: Erased,
    /// Effective concrete kind in `System` (after `LoadOpts::bind_import` remapping).
    pub(crate) kind: String,
    /// Declared kind requested by the guest (the guest does not see rebound target names).
    pub(crate) declared_kind: String,
    pub(crate) shape: &'static str,
    pub(crate) own: bool,
    pub(crate) conn: Option<Arc<crate::proxy::Conn>>,
    pub(crate) charge: i64,
    pub(crate) last_pushed_ver: u64,
    pub(crate) last_pushed_status_ver: u64,
    pub(crate) last_pushed_revoked: bool,
    pub(crate) last_pushed_granted: bool,
}

#[derive(Clone)]
pub(crate) struct FamilyHandleEntry {
    pub(crate) fam: Arc<funga_stroma_core::system::FamilyIdx>,
    pub(crate) declared_kind: String,
    pub(crate) writable: bool,
    pub(crate) own: bool,
    pub(crate) is_msg_family: bool,
    pub(crate) charge: i64,
}

#[derive(Clone)]
pub(crate) struct WindowReg {
    pub(crate) fh: u32,
    pub(crate) kind: String,
    pub(crate) ns: Vec<u8>,
    pub(crate) own: bool,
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

#[derive(Debug, Clone, Copy)]
pub(crate) struct TargetSendWindow {
    pub(crate) q: u32,
    pub(crate) active_reserved: u32,
    pub(crate) used_this_entry: u32,
    pub(crate) saw_send_full: bool,
}

impl Default for TargetSendWindow {
    fn default() -> Self {
        Self {
            q: 4,
            active_reserved: 0,
            used_this_entry: 0,
            saw_send_full: false,
        }
    }
}

pub(crate) struct OrderSeqWatcherGuard(Arc<dyn ErasedState>);

impl OrderSeqWatcherGuard {
    pub(crate) fn new(s: Arc<dyn ErasedState>) -> Self {
        s.add_order_seq_watcher();
        Self(s)
    }
}

impl std::ops::Deref for OrderSeqWatcherGuard {
    type Target = dyn ErasedState;
    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

impl Drop for OrderSeqWatcherGuard {
    fn drop(&mut self) {
        self.0.remove_order_seq_watcher();
    }
}

pub(crate) enum WatchTrig {
    State {
        handle: u32,
        core_id: u64,
        s: Arc<dyn ErasedState>,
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
        s: Option<Arc<dyn ErasedState>>,
        seen: u64,
        listener: Option<Listener>,
        rebirth: Option<Listener>,
        dep_idx: u32,
    },
    Family {
        fh: u32,
        fam: Arc<funga_stroma_core::system::FamilyIdx>,
        seen_seq: u64,
        listener: Listener,
        dep_idx: u32,
    },
    OptFamily {
        kind: String,
        ns: Vec<u8>,
        fam: Option<Arc<funga_stroma_core::system::FamilyIdx>>,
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
        sub: Box<dyn ErasedSub>,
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
        s: Arc<dyn ErasedState>,
        seen: u64,
        listener: Listener,
        rebirth: Option<Listener>,
        member_idx: u32,
    },
    WatchFamily {
        fh: u32,
        fam: Arc<funga_stroma_core::system::FamilyIdx>,
        seen_seq: u64,
        listener: Listener,
        member_idx: u32,
    },
    MultiState(Vec<WatchTrig>),
    Event {
        handle: u32,
        core_id: u64,
        sub: Box<dyn ErasedSub>,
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
        kind: String,
        fam: Option<Arc<funga_stroma_core::system::FamilyIdx>>,
        listener: Listener,
        seen_keys: Option<Vec<Vec<u8>>>,
        /// The family's change count when `seen_keys` were read.
        seen_at: u64,
        /// Tells requests handed on to the children which of them are still to come.
        coming: Arc<funga_stroma_core::coming::MounterGuard>,
        module: Arc<ModShared>,
        /// `coming` knows that the guest has dealt with `seen_keys`.
        told: bool,
    },
    Conn {
        handle: u32,
        c: Arc<crate::proxy::Conn>,
        seen: u64,
        seen_gen: u64,
        listener: Listener,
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
    pub(crate) inner_listener: Option<Listener>,
    pub(crate) inner_gen: u64,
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
        target_core: Arc<SlotCore>,
        sender_actor: u64,
        msg: Vec<u8>,
        charge: i64,
    },
    Cancel {
        key: String,
    },
}

pub(crate) struct PendingTurn {
    pub(crate) txn: funga_stroma_core::WriteTxn,
    pub(crate) base_charge: i64,
    pub(crate) staged_bytes: i64,
    pub(crate) state_ops: HashMap<u64, i64>,
    pub(crate) state_handles_touched: Vec<u32>,
    pub(crate) family_ops: HashMap<u64, HashMap<Bytes, Option<(Bytes, i64)>>>,
    pub(crate) named_timer_ops: Vec<PendingNamedTimerOp>,
    pub(crate) suspended_count: u64,
}

impl PendingTurn {
    fn has_uncommitted_effects(&self) -> bool {
        self.txn.uncommitted_timer_summary().is_some()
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
    pub(crate) family_handles: BTreeMap<u32, FamilyHandleEntry>,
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
    pub(crate) dirty_resync_handles: BTreeSet<u32>,
    pub(crate) imported_state_handles: Vec<u32>,
    pub(crate) imported_handles: Vec<u32>,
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
            dirty_resync_handles: BTreeSet::new(),
            imported_state_handles: Vec::new(),
            imported_handles: Vec::new(),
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
        }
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
    pub(crate) fn family_handle(&self, fh: u32) -> Option<&FamilyHandleEntry> {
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
        let (clk, reason) = self.compute_entry_clock(false);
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
            self.m.fired_named_timer_keys.lock().clear();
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
        let granted = if reg.own {
            true
        } else {
            self.m.grants.has_any_key_grant(&self.m.name, &reg.kind, Dir::Read)
        };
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
            let spec_pair = self.handle(reg.spec_slot_handle).and_then(|hd| match &hd.erased {
                Erased::State(s) => s.latest(),
                _ => None,
            });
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

        let fam_opt = if reg.fh != 0 {
            self.family_handle(reg.fh).map(|fe| fe.fam.clone())
        } else {
            self.m.sys.lookup_family_scoped(&reg.kind, &reg.ns)
        };
        let Some(fam) = fam_opt else {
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
        let cur_seq = fam.current_change_seq();
        let kind_wide_grant = reg.own || self.m.grants.is_granted(&self.m.name, &reg.kind, Dir::Read);
        if !force
            && !just_created_sub
            && kind_wide_grant
            && reg.last_granted == Some(true)
            && reg.seen_sub_ver == sub_ver
            && reg.seen_spec_ver == cur_spec_ver
        {
            return None;
        }

        let read_core_bytes = |core: &Arc<SlotCore>| -> Option<Vec<u8>> {
            if core.is_gone() {
                return None;
            }
            if !kind_wide_grant
                && !self
                    .m
                    .grants
                    .is_granted_key(&self.m.name, &reg.kind, &core.key, Dir::Read)
            {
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

        let _rg = self.m.sys.commit_read_guard();
        let (total_len, rows, interest) = {
            let idx = fam.keys.lock();
            let total_len = if kind_wide_grant {
                idx.len() as u32
            } else {
                let may = |kb: &[u8]| self.m.grants.is_granted_key(&self.m.name, &reg.kind, kb, Dir::Read);
                idx.iter().filter(|(kb, c)| !c.is_gone() && may(kb)).count() as u32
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

    pub(crate) fn peek_window_fingerprint(&self, wid: u32) -> u64 {
        let Some(reg) = self.windows.get(&wid) else {
            return 0;
        };
        let granted = reg.own || self.m.grants.has_any_key_grant(&self.m.name, &reg.kind, Dir::Read);
        if !granted {
            return 0xdead_0000_0000_0000;
        }
        let spec_ver = if reg.mode == WINDOW_MODE_AROUND {
            self.handle(reg.spec_slot_handle)
                .and_then(|hd| match &hd.erased {
                    Erased::State(s) => s.meta().map(|m| m.version),
                    _ => None,
                })
                .unwrap_or(0)
        } else {
            0
        };
        let (fam_id, sub_ver) = match &reg.range_sub {
            Some(s) => (s.family_id(), s.notify().version()),
            None => {
                let fid = if reg.fh != 0 {
                    self.family_handle(reg.fh).map_or(0, |fe| fe.fam.id)
                } else {
                    self.m.sys.lookup_family_scoped(&reg.kind, &reg.ns).map_or(0, |f| f.id)
                };
                (fid, 0)
            }
        };
        let grant_ver = if reg.own {
            0
        } else {
            self.m.grants.version.load(Ordering::Relaxed)
        };
        let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ 1;
        for word in [fam_id, sub_ver, spec_ver, grant_ver] {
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
                let granted = if let Some(hd) = self.handle(wid) {
                    let allowed = hd.own
                        || self
                            .m
                            .grants
                            .is_granted_key(&self.m.name, &hd.kind, &hd.core.key, Dir::Call);
                    if allowed
                        && !hd.core.is_gone()
                        && let Erased::Req(req) = &hd.erased
                    {
                        req.reserve_places(sender, q as usize).unwrap_or(0) as u32
                    } else {
                        0
                    }
                } else {
                    0
                };
                if let Some(ga) = self.actor_by_idx_mut(aid)
                    && let Some(win) = ga.declared_targets.get_mut(&wid)
                {
                    win.active_reserved = granted;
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
        let mut releases: Vec<(u32, u64, u32)> = Vec::new();
        let mut cap_queries: Vec<(u32, u32)> = Vec::new();
        for ga in self.actors.values() {
            for (&wid, win) in &ga.declared_targets {
                let unused = win.active_reserved.saturating_sub(win.used_this_entry);
                if unused > 0 {
                    releases.push((wid, ga.rec.id, unused));
                }
                if adapt && (win.active_reserved > 0 || win.saw_send_full) {
                    cap_queries.push((ga.idx, wid));
                }
            }
        }
        for (wid, sender, unused) in releases {
            if let Some(hd) = self.handle(wid)
                && let Erased::Req(req) = &hd.erased
            {
                req.release_places(sender, unused as usize);
            }
        }
        if adapt {
            for (aid, wid) in cap_queries {
                let sender_cap = self
                    .handle(wid)
                    .and_then(|hd| match &hd.erased {
                        Erased::Req(req) => Some(req.max_sender_places().max(4) as u32),
                        _ => None,
                    })
                    .unwrap_or(16);
                if let Some(ga) = self.actor_by_idx_mut(aid)
                    && let Some(win) = ga.declared_targets.get_mut(&wid)
                {
                    if (win.used_this_entry == win.active_reserved && win.active_reserved == win.q && win.q > 0)
                        || win.saw_send_full
                    {
                        win.q = win.q.saturating_mul(2).min(sender_cap).max(4);
                    } else if win.used_this_entry < win.q {
                        win.q = win.used_this_entry.max((win.q.saturating_mul(3)) / 4).max(4);
                    }
                }
            }
        }
        for ga in self.actors.values_mut() {
            for win in ga.declared_targets.values_mut() {
                win.active_reserved = 0;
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
        if !self.dirty_resync_handles.is_empty() {
            let resync: Vec<u32> = std::mem::take(&mut self.dirty_resync_handles).into_iter().collect();
            for wid in resync {
                if let Some(hd) = self.handle(wid).cloned() {
                    let dir = match hd.shape {
                        "state" => Dir::Read,
                        "event" => Dir::Subscribe,
                        _ => Dir::Call,
                    };
                    let is_granted = hd.own || self.m.grants.is_granted_key(&self.m.name, &hd.kind, &hd.core.key, dir);
                    if !is_granted {
                        let was_revoked = self.m.grants.was_revoked_key(&self.m.name, &hd.kind, &hd.core.key, dir);
                        let sver = hd.core.status_ver();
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
                    if let Erased::State(st_er) = &hd.erased {
                        let sver = hd.core.status_ver();
                        if let Some((meta, bytes)) = st_er.latest() {
                            if let Some(hmut) = self.handle_mut(wid) {
                                hmut.last_pushed_ver = meta.version;
                                hmut.last_pushed_status_ver = sver;
                                hmut.last_pushed_granted = true;
                                hmut.last_pushed_revoked = false;
                            }
                            self.m.boundary.dep_sends.fetch_add(1, Ordering::Relaxed);
                            updates.push(SlotUpdate::Value {
                                handle: wid,
                                version: meta.version,
                                status: hd.core.status(),
                                bytes: bytes.to_vec(),
                            });
                        } else {
                            if let Some(hmut) = self.handle_mut(wid) {
                                hmut.last_pushed_status_ver = sver;
                                hmut.last_pushed_granted = true;
                                hmut.last_pushed_revoked = false;
                            }
                            updates.push(SlotUpdate::StatusOnly {
                                handle: wid,
                                revoked: false,
                                status: hd.core.status(),
                            });
                        }
                    }
                }
            }
        }

        let cur_gv = self.m.grants.version.load(Ordering::Acquire);
        let grants_changed = cur_gv != self.seen_grants_ver;
        let any_status_changed = !grants_changed
            && self.imported_handles.iter().any(|&wid| {
                self.handle(wid)
                    .is_some_and(|hd| hd.core.status_ver() != hd.last_pushed_status_ver || hd.core.is_gone())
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
                if hd.own {
                    continue;
                }
                if hd.core.is_gone() && hd.conn.is_none() {
                    needs_slow_scan = true;
                    break;
                }
                if !hd.last_pushed_granted || hd.last_pushed_revoked {
                    continue;
                }
                let cur_ver = match (&hd.conn, &hd.erased) {
                    (Some(c), _) => c.latest().map(|(m, _)| m.version),
                    (None, Erased::State(s)) => s.meta().map(|m| m.version),
                    _ => None,
                };
                if let Some(ver) = cur_ver {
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
            if hd.own {
                continue;
            }
            let dir = match hd.shape {
                "state" => Dir::Read,
                "event" => Dir::Subscribe,
                _ => Dir::Call,
            };
            let sver = hd.core.status_ver();
            let is_granted = self.m.grants.is_granted_key(&self.m.name, &hd.kind, &hd.core.key, dir);
            if !is_granted {
                let was_revoked = self.m.grants.was_revoked_key(&self.m.name, &hd.kind, &hd.core.key, dir);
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
                let state_has_val = hd.shape == "state"
                    && !hd.core.is_gone()
                    && match (&hd.conn, &hd.erased) {
                        (Some(c), _) => c.latest().is_some(),
                        (None, Erased::State(s)) => s.meta().is_some(),
                        _ => false,
                    };
                if !state_has_val {
                    pushed_status = true;
                    updates.push(SlotUpdate::StatusOnly {
                        handle: wid,
                        revoked: false,
                        status: hd.core.status(),
                    });
                }
            }
            if hd.shape == "state" && !hd.core.is_gone() {
                let cur_ver = match (&hd.conn, &hd.erased) {
                    (Some(c), _) => c.latest().map(|(m, _)| m.version),
                    (None, Erased::State(s)) => s.meta().map(|m| m.version),
                    _ => None,
                };
                if let Some(ver) = cur_ver {
                    if ver != hd.last_pushed_ver {
                        let latest = match (&hd.conn, &hd.erased) {
                            (Some(c), _) => c.latest(),
                            (None, Erased::State(s)) => s.latest(),
                            _ => None,
                        };
                        if let Some((meta, bytes)) = latest {
                            if let Some(hmut) = self.handle_mut(wid) {
                                hmut.last_pushed_ver = meta.version;
                                hmut.last_pushed_status_ver = sver;
                            }
                            self.m.boundary.dep_sends.fetch_add(1, Ordering::Relaxed);
                            updates.push(SlotUpdate::Value {
                                handle: wid,
                                version: meta.version,
                                status: hd.core.status(),
                                bytes: bytes.to_vec(),
                            });
                            continue;
                        }
                    } else {
                        self.m.boundary.dep_skips.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            if !pushed_status && sver != hd.last_pushed_status_ver {
                if let Some(hmut) = self.handle_mut(wid) {
                    hmut.last_pushed_status_ver = sver;
                    if hd.core.is_gone() {
                        hmut.last_pushed_ver = 0;
                    }
                }
                updates.push(SlotUpdate::StatusOnly {
                    handle: wid,
                    revoked: false,
                    status: hd.core.status(),
                });
            }
        }

        if grants_changed {
            let fhs: Vec<u32> = self.family_handles.keys().copied().collect();
            for fh in fhs {
                if let Some(fe) = self.family_handle(fh).cloned()
                    && !fe.own
                {
                    let dir = if fe.is_msg_family { Dir::Call } else { Dir::Read };
                    let has_grant = self.m.grants.has_any_key_grant(&self.m.name, &fe.fam.kind, dir);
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

    /// Rebind an imported handle if its exported slot was recreated under the same name.
    pub(crate) fn try_rebind_handle(&mut self, wid: u32) -> bool {
        let lookup_info = {
            let Some(hd) = self.handle(wid) else {
                return false;
            };
            if hd.own || hd.conn.is_some() || !hd.core.is_gone() {
                return false;
            }
            (
                hd.kind.clone(),
                hd.core.family_ns.clone(),
                hd.core.key.clone(),
                hd.shape,
                hd.core.id,
            )
        };
        let (kind, ns, key, shape, old_id) = lookup_info;
        let Some(new_core) = self.m.sys.lookup_ns(&kind, &ns, &key) else {
            return false;
        };
        if new_core.id == old_id
            || new_core.is_gone()
            || new_core.shape != shape
            || new_core.visibility() != Visibility::Exported
        {
            return false;
        }
        let Some(new_erased) = self.m.sys.erased(&new_core) else {
            return false;
        };
        if let Erased::Req(r) = &new_erased {
            crate::module::install_charge(&self.m.registry, r);
        }
        if let Some(hd) = self.handle_mut(wid) {
            hd.core = new_core;
            hd.erased = new_erased;
            hd.last_pushed_ver = 0;
            hd.last_pushed_status_ver = 0;
            return true;
        }
        false
    }

    pub(crate) fn check_handle(&mut self, wid: u32, dir: Dir) -> Result<(), Refusal> {
        let _ = self.try_rebind_handle(wid);
        let Some(hd) = self.handle(wid).cloned() else {
            return Err(Refusal::new(
                "slot",
                dir.name(),
                RefusalReason::NoGrant,
                "invalid slot handle",
            ));
        };
        if hd.own {
            return Ok(());
        }
        let now_ns = self.m.sys.rt.now().0;
        self.m
            .grants
            .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, dir, now_ns)
            .map_err(|mut r| {
                self.m
                    .sys
                    .enrich_refusal_with_exports(&self.m.name, &mut r, &hd.kind, Some(&hd.core.key));
                self.m.record_perm_refusal(&r);
                r.target = hd.declared_kind;
                r
            })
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
        let timer_charges: i64 = pt
            .named_timer_ops
            .iter()
            .map(|op| match op {
                PendingNamedTimerOp::Arm { charge, .. } => *charge,
                PendingNamedTimerOp::Cancel { .. } => 0,
            })
            .sum();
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

    pub(crate) fn commit_init_turn(&mut self) {
        let mut init_aids: Vec<u32> = self.pending_turns.keys().copied().collect();
        init_aids.sort_unstable();
        for aid in init_aids {
            let touched = self
                .pending_turns
                .get(&aid)
                .map(|pt| pt.state_handles_touched.clone())
                .unwrap_or_default();
            self.commit_pending_turn(aid);
            for wid in touched {
                if let Some(hd) = self.handle(wid)
                    && matches!(hd.core.status(), Status::Empty | Status::Starting)
                {
                    hd.core.set_status(Status::Ready);
                }
            }
        }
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
            for (fam_id, ops) in pt.family_ops {
                let bucket = fc.entry(fam_id).or_default();
                for (kb, opt_val) in ops {
                    let prev = bucket.get::<[u8]>(&kb).copied().unwrap_or(0);
                    let next = match opt_val {
                        Some((_vb, cost_val)) => {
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
            for (sid, next) in pt.state_ops {
                let prev = pc.insert(sid, next).unwrap_or(0);
                net_steady_delta += next - prev;
            }
        }
        let _mod_ns = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        self.m.sys.commit_txn(pt.txn);
        let release_amt = pt.base_charge + pt.staged_bytes - net_steady_delta;
        if release_amt > 0 {
            self.m.budget.release(&self.m, release_amt);
        } else if release_amt < 0 {
            let _ = self.m.budget.reserve(&self.m, -release_amt);
        }
        for top in pt.named_timer_ops {
            match top {
                PendingNamedTimerOp::Arm {
                    key,
                    delay_ms,
                    target_core,
                    sender_actor,
                    msg,
                    charge,
                } => {
                    let deadline = self.m.sys.rt.now().add(Duration::from_millis(delay_ms));
                    let _ = self
                        .m
                        .arm_host_named_timer(key, deadline, target_core, sender_actor, msg, charge);
                }
                PendingNamedTimerOp::Cancel { key } => {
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

    fn validate_namespace(&self, ns: &[u8], allow_private_ns: bool) -> Result<(), CallError> {
        if ns.is_empty() {
            return Ok(());
        }
        match ns.first().copied() {
            Some(MANAGED_FAMILY_NS_TAG) => Ok(()),
            Some(0xFE) if allow_private_ns => Ok(()),
            Some(SCOPED_MSG_NS_TAG) => {
                let tail = ns.get(1..).unwrap_or_default();
                let own_prefix = self.m.name.as_bytes();
                if tail == own_prefix || (tail.starts_with(own_prefix) && tail.get(own_prefix.len()) == Some(&b':')) {
                    Ok(())
                } else {
                    Err(CallError::Refused(Refusal::new(
                        "namespace",
                        "open",
                        RefusalReason::NotOwner,
                        "cannot open scoped message namespace belonging to another module",
                    )))
                }
            }
            _ => Err(CallError::Refused(Refusal::new(
                "namespace",
                "open",
                RefusalReason::NotOwner,
                "unknown raw slot/family namespace tag",
            ))),
        }
    }

    fn check_service_live(&self, kind: &str) -> Result<(), CallError> {
        if !has_live_provider(&self.m.sys, kind) {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            self.m.account.inc_refused();
            return Err(CallError::Refused(Refusal::new(
                kind,
                "service",
                RefusalReason::NoGrant,
                format!("install a provider plugin serving `{kind}`"),
            )));
        }
        let now_ns = self.m.sys.rt.now().0;
        self.m
            .grants
            .allowed_ns(&self.m.name, kind, Dir::Service, now_ns)
            .map_err(|r| {
                self.m.record_perm_refusal(&r);
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                self.m.account.inc_refused();
                CallError::Refused(r)
            })
    }

    fn log_line(&mut self, msg: &str) {
        let clamped = if msg.len() <= MAX_LOG_LEN {
            msg
        } else {
            let mut end = MAX_LOG_LEN;
            while end > 0 && !msg.is_char_boundary(end) {
                end -= 1;
            }
            msg.get(..end).unwrap_or("")
        };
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
        let clamped = if detail.len() <= MAX_LOG_LEN {
            detail
        } else {
            let mut end = MAX_LOG_LEN;
            while end > 0 && !detail.is_char_boundary(end) {
                end -= 1;
            }
            detail.get(..end).unwrap_or("")
        };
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
            if let Some(fam_kind) = self.family_handle(handle_or_fh).map(|fe| fe.fam.kind.clone()) {
                self.reported_decode_fail_this_call = true;
                self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
                self.m.sys.record_decode_failure_kind_ext(
                    fam_kind.as_ref(),
                    "state",
                    clamped,
                    &self.m.name,
                    forward_core_log,
                );
            }
        } else if let Some(core) = self.handle(handle_or_fh).map(|hd| hd.core.clone()) {
            self.reported_decode_fail_this_call = true;
            self.m.health.decode_failures.fetch_add(1, Ordering::Relaxed);
            self.m
                .sys
                .record_decode_failure_for_reader(&core, clamped, Some(self.m.name.as_str()), forward_core_log);
        }
    }

    /// Answer an awaited `OP_FAMILY_READ` query (`Len`, `Get`, `Range`, `ChangesSince`),
    /// overlaying uncommitted staged puts/removes in `PendingTurn` when the owning writer reads
    /// its own family mid-turn.
    fn answer_family_read(&mut self, actor_id: u32, fh: u32, query: FamilyReadQueryRef<'_>) -> FamilyReadReplyBody {
        self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
        let Some(fe) = self.family_handle(fh).cloned() else {
            return FamilyReadReplyBody::Get(Err(CallError::InvalidHandle));
        };
        let now_ns = self.m.sys.rt.now().0;
        let kind_wide_grant = if fe.own {
            true
        } else if self.m.grants.is_granted(&self.m.name, &fe.fam.kind, Dir::Read) {
            if let Err(mut r) = self.m.grants.allowed_ns(&self.m.name, &fe.fam.kind, Dir::Read, now_ns) {
                self.m.record_perm_refusal(&r);
                r.target = fe.declared_kind.clone();
                return match query {
                    FamilyReadQueryRef::Len => FamilyReadReplyBody::Len(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::Get { .. } => FamilyReadReplyBody::Get(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::Range { .. } => FamilyReadReplyBody::Range(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::ChangesSince { .. } => {
                        FamilyReadReplyBody::ChangesSince(Err(CallError::Refused(r)))
                    }
                };
            }
            true
        } else {
            if let Err(mut r) = self
                .m
                .grants
                .check_any_key_grant(&self.m.name, &fe.fam.kind, &[Dir::Read])
            {
                self.m.record_perm_refusal(&r);
                r.target = fe.declared_kind.clone();
                return match query {
                    FamilyReadQueryRef::Len => FamilyReadReplyBody::Len(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::Get { .. } => FamilyReadReplyBody::Get(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::Range { .. } => FamilyReadReplyBody::Range(Err(CallError::Refused(r))),
                    FamilyReadQueryRef::ChangesSince { .. } => {
                        FamilyReadReplyBody::ChangesSince(Err(CallError::Refused(r)))
                    }
                };
            }
            false
        };

        let overlay = self
            .pending_turns
            .get(&actor_id)
            .and_then(|pt| pt.family_ops.get(&fe.fam.id));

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

        match query {
            FamilyReadQueryRef::Len => {
                let _rg = self.m.sys.commit_read_guard();
                let idx = fe.fam.keys.lock();
                if kind_wide_grant {
                    let mut count = idx.len();
                    if let Some(ov) = overlay {
                        for (kb, opt_v) in ov {
                            let exists = idx.contains_key::<[u8]>(kb);
                            match (exists, opt_v.is_some()) {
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
                    if !kind_wide_grant && !self.m.grants.is_granted_key(&self.m.name, &fe.fam.kind, kb, Dir::Read) {
                        continue;
                    }
                    if let Some(ov) = overlay
                        && let Some(opt_v) = ov.get(kb.as_slice())
                    {
                        if opt_v.is_some() {
                            count += 1;
                        }
                        continue;
                    }
                    count += 1;
                }
                if let Some(ov) = overlay {
                    for (kb, opt_v) in ov {
                        if opt_v.is_some() && !idx.contains_key::<[u8]>(kb) {
                            count += 1;
                        }
                    }
                }
                FamilyReadReplyBody::Len(Ok(count as u32))
            }
            FamilyReadQueryRef::Get { key } => {
                if !kind_wide_grant
                    && let Err(mut r) = self
                        .m
                        .grants
                        .allowed_key_ns(&self.m.name, &fe.fam.kind, key, Dir::Read, now_ns)
                {
                    self.m.record_perm_refusal(&r);
                    r.target = fe.declared_kind.clone();
                    return FamilyReadReplyBody::Get(Err(CallError::Refused(r)));
                }
                if let Some(ov) = overlay
                    && let Some(opt_v) = ov.get(key)
                {
                    return FamilyReadReplyBody::Get(Ok(opt_v.as_ref().map(|(vb, _)| vb.to_vec())));
                }
                let _rg = self.m.sys.commit_read_guard();
                let core_opt = fe.fam.keys.lock().get(key).cloned();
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
                        let idx = fe.fam.keys.lock();
                        idx.iter()
                            .filter_map(|(kb, core)| {
                                if !kind_wide_grant
                                    && !self.m.grants.is_granted_key(&self.m.name, &fe.fam.kind, kb, Dir::Read)
                                {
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
                    for (kb, opt_v) in ov {
                        match opt_v {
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
                    let mut rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = if descending || from_end {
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
                        rows.reverse();
                    }
                    return FamilyReadReplyBody::Range(Ok(rows));
                }

                let mut rows = Vec::new();
                let max_rem = self.remaining_budget_bytes().max(1) as usize;
                let scope_key = (self.m.name.clone(), fe.fam.kind.to_string(), Dir::Read);
                let mut first_refusal: Option<Refusal> = None;
                let res = self.m.sys.family_range_stream(
                    &fe.fam,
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
                        if kind_wide_grant {
                            Ok(true)
                        } else {
                            match self.m.grants.try_allow_key_in_scan(&scope_key, kb, now_ns) {
                                Ok(allowed) => Ok(allowed),
                                Err(r) => {
                                    if first_refusal.is_none() {
                                        first_refusal = Some(r.clone());
                                    }
                                    Err(CallError::Refused(r))
                                }
                            }
                        }
                    },
                    |key_bytes, val_slice| {
                        rows.push((key_bytes.to_vec(), val_slice.map(|b| b.to_vec())));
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
                if from_end && !descending {
                    rows.reverse();
                }
                FamilyReadReplyBody::Range(Ok(rows))
            }
            FamilyReadQueryRef::ChangesSince { since_seq, limit } => {
                if since_seq == u64::MAX && limit == 0 {
                    return FamilyReadReplyBody::ChangesSince(Ok((fe.fam.current_change_seq(), false, Vec::new())));
                }
                let max_rem = self.remaining_budget_bytes().max(0) as usize;
                let mut total_bytes = 0usize;
                let mut deltas = Vec::new();
                let scope_key = (self.m.name.clone(), fe.fam.kind.to_string(), Dir::Read);
                let mut first_refusal: Option<Refusal> = None;
                let _rg = self.m.sys.commit_read_guard();
                let res = fe
                    .fam
                    .changes_since_stream(since_seq, limit as usize, |_seq, ch_kind, kb| {
                        if !kind_wide_grant {
                            match self.m.grants.try_allow_key_in_scan(&scope_key, kb, now_ns) {
                                Ok(true) => {}
                                Ok(false) => return Ok(()),
                                Err(r) => {
                                    if first_refusal.is_none() {
                                        first_refusal = Some(r);
                                    }
                                    return Ok(());
                                }
                            }
                        }
                        let val_opt = match ch_kind {
                            FamilyChangeKind::Removed => None,
                            FamilyChangeKind::Inserted | FamilyChangeKind::Updated => {
                                let core_opt = fe.fam.keys.lock().get(kb).cloned();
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

    fn install_actor_from_spec(&mut self, actor_id: u32, spec: SpawnSpecV2) -> Result<(), CallError> {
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

        let charge = cost::ACTOR.saturating_add(spec.name.len() as i64);
        if self.m.budget.reserve(&self.m, charge).is_err() {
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
                    if !fe.writable {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "family_write",
                            RefusalReason::NotOwner,
                            "cannot claim writer ownership on a read-only family handle",
                        )));
                    }
                    if let Err(s) = self.m.sys.claim_family_writer(&fe.fam, rec.id) {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            s,
                        )));
                    }
                    let mut pf = rec.produces_families.lock();
                    if !pf.iter().any(|x| Arc::ptr_eq(x, &fe.fam)) {
                        pf.push(fe.fam);
                    }
                }
            } else if let Some(hd) = self.handle(out_spec.handle).cloned() {
                if !hd.own {
                    rollback_claims(self, &claimed_cores);
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "cannot produce on a slot owned by another module",
                    )));
                }
                if let Err(s) = self.m.sys.claim(&hd.core, rec.id) {
                    rollback_claims(self, &claimed_cores);
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        s,
                    )));
                }
                rec.produces.lock().push(hd.core.clone());
                claimed_cores.push(hd.core.clone());
                if hd.shape == "request" && !hd.core.is_gone() {
                    hd.core.set_status(Status::Ready);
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
            let (core_id, rebirth) = if let Some(hd) = self.handle(d.handle) {
                let rb = if !hd.own && hd.core.visibility() == Visibility::Exported {
                    Some(
                        self.m
                            .sys
                            .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                            .listener_from(0),
                    )
                } else {
                    None
                };
                (hd.core.id, rb)
            } else {
                (0, None)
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
        let acct = self.m.account.clone();
        let trig = if spec.mode == SPAWN_MODE_FAMILY {
            let eff_kind = if spec.family_handle != 0 {
                self.family_handle(spec.family_handle)
                    .map(|fe| fe.fam.kind.to_string())
                    .unwrap_or_else(|| self.m.resolve_imported_kind(&spec.family_kind))
            } else {
                self.m.resolve_imported_kind(&spec.family_kind)
            };
            if spec.family_handle != 0 {
                let Some(fe) = self.family_handle(spec.family_handle).cloned() else {
                    self.m.sys.actor_finished(&rec, None);
                    self.m.sys.reclaim_actor(&rec);
                    self.m.budget.release(&self.m, charge);
                    return Err(CallError::InvalidHandle);
                };
                if !fe.own
                    && let Err(mut r) =
                        self.m
                            .grants
                            .check_any_key_grant(&self.m.name, &fe.fam.kind, &[Dir::Read, Dir::Subscribe])
                {
                    self.m.record_perm_refusal(&r);
                    r.target = fe.declared_kind.clone();
                    self.m.sys.actor_finished(&rec, None);
                    self.m.sys.reclaim_actor(&rec);
                    self.m.budget.release(&self.m, charge);
                    return Err(CallError::Refused(r));
                }
                let listener = fe.fam.notify.listener_from(0);
                Trig::Family {
                    kind: eff_kind,
                    coming: self.m.note_mounter(fe.fam.clone()),
                    module: self.m.clone(),
                    fam: Some(fe.fam),
                    listener,
                    seen_keys: None,
                    seen_at: 0,
                    told: true,
                }
            } else {
                let is_own = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                    && !crate::module::RESERVED_SHARED_PREFIXES
                        .iter()
                        .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
                if !is_own
                    && let Err(r) =
                        self.m
                            .grants
                            .check_any_key_grant(&self.m.name, &eff_kind, &[Dir::Read, Dir::Subscribe])
                {
                    self.m.record_perm_refusal(&r);
                    self.m.sys.actor_finished(&rec, None);
                    self.m.sys.reclaim_actor(&rec);
                    self.m.budget.release(&self.m, charge);
                    return Err(CallError::Refused(r));
                }
                let fam = self.m.sys.hold_family(&eff_kind, &[], self.m.scope);
                let listener = fam.notify.listener_from(0);
                Trig::Family {
                    kind: eff_kind,
                    coming: self.m.note_mounter(fam),
                    module: self.m.clone(),
                    fam: None,
                    listener,
                    seen_keys: None,
                    seen_at: 0,
                    told: true,
                }
            }
        } else if spec.mode == SPAWN_MODE_GROUP {
            let order_seq = self.m.sys.ledger.shared_order_seq();
            let mut members = Vec::with_capacity(spec.triggers.len());
            for t in &spec.triggers {
                match t.shape.as_str() {
                    "request" => {
                        let Some(hd) = self.handle(t.handle).cloned() else {
                            rollback_claims(self, &claimed_cores);
                            return Err(CallError::InvalidHandle);
                        };
                        if !hd.own {
                            rollback_claims(self, &claimed_cores);
                            return Err(CallError::Refused(Refusal::new(
                                &hd.declared_kind,
                                "serve",
                                RefusalReason::NoGrant,
                                "cannot serve a request slot owned by another module",
                            )));
                        }
                        if let Erased::Req(r) = &hd.erased {
                            if let Err(s) = self.m.sys.claim(&hd.core, rec.id) {
                                rollback_claims(self, &claimed_cores);
                                return Err(CallError::Failed(s));
                            }
                            rec.produces.lock().push(hd.core.clone());
                            claimed_cores.push(hd.core.clone());
                            if !hd.core.is_gone() {
                                hd.core.set_status(Status::Ready);
                            }
                            let listener = r.notifier().listener_from(0);
                            members.push(GroupMemberTrig::Req {
                                handle: t.handle,
                                r: r.clone(),
                                listener,
                                is_batch: t.is_batch,
                                member_idx: t.member_idx,
                            });
                        } else {
                            rollback_claims(self, &claimed_cores);
                            return Err(CallError::InvalidHandle);
                        }
                    }
                    "event" => {
                        if let Some(hd) = self.handle(t.handle)
                            && let Erased::Event(e) = &hd.erased
                        {
                            let sub = e.subscribe(
                                256,
                                EventOverload::DropOldest,
                                Some(acct.clone()),
                                cost::EVENT_ITEM as usize,
                            );
                            sub.attach_order_seq(order_seq.clone());
                            let listener = sub.notifier().listener_from(0);
                            let rebirth = if !hd.own && hd.core.visibility() == Visibility::Exported {
                                Some(
                                    self.m
                                        .sys
                                        .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                                        .listener_from(0),
                                )
                            } else {
                                None
                            };
                            members.push(GroupMemberTrig::Event {
                                handle: t.handle,
                                core_id: hd.core.id,
                                sub,
                                listener,
                                rebirth,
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
                            && let Erased::State(s) = &hd.erased
                        {
                            let listener = s.notifier().listener_from(0);
                            let rebirth = if !hd.own && hd.core.visibility() == Visibility::Exported {
                                Some(
                                    self.m
                                        .sys
                                        .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                                        .listener_from(0),
                                )
                            } else {
                                None
                            };
                            members.push(GroupMemberTrig::State {
                                handle: t.handle,
                                core_id: hd.core.id,
                                s: OrderSeqWatcherGuard::new(s.clone()),
                                seen: 0,
                                listener,
                                rebirth,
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
                            && let Erased::State(s) = &hd.erased
                        {
                            let listener = s.notifier().listener_from(0);
                            let rebirth = if !hd.own && hd.core.visibility() == Visibility::Exported {
                                Some(
                                    self.m
                                        .sys
                                        .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                                        .listener_from(0),
                                )
                            } else {
                                None
                            };
                            ws.push(WatchTrig::State {
                                handle: t.handle,
                                core_id: hd.core.id,
                                s: s.clone(),
                                seen: 0,
                                listener,
                                rebirth,
                                dep_idx: t.member_idx,
                            });
                        }
                    }
                    "family" => {
                        let eff_kind = self.m.resolve_imported_kind(&t.kind);
                        if t.optional {
                            let ns = self
                                .family_handle(t.handle)
                                .map(|fe| fe.fam.ns.clone())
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
                            let listener = fe.fam.change_notify.listener_from(0);
                            ws.push(WatchTrig::Family {
                                fh: t.handle,
                                fam: fe.fam.clone(),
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
                    let Some(hd) = self.handle(t.handle).cloned() else {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::InvalidHandle);
                    };
                    if !hd.own {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::Refused(Refusal::new(
                            &hd.declared_kind,
                            "serve",
                            RefusalReason::NoGrant,
                            "cannot serve a request slot owned by another module",
                        )));
                    }
                    if let Erased::Req(r) = &hd.erased {
                        if let Err(s) = self.m.sys.claim(&hd.core, rec.id) {
                            rollback_claims(self, &claimed_cores);
                            return Err(CallError::Failed(s));
                        }
                        rec.produces.lock().push(hd.core.clone());
                        claimed_cores.push(hd.core.clone());
                        if !hd.core.is_gone() {
                            hd.core.set_status(Status::Ready);
                        }
                        let listener = r.notifier().listener_from(0);
                        Trig::Req {
                            handle: t.handle,
                            r: r.clone(),
                            listener,
                            is_batch: t.is_batch,
                            member_idx: t.member_idx,
                        }
                    } else {
                        rollback_claims(self, &claimed_cores);
                        return Err(CallError::InvalidHandle);
                    }
                }
                "event" => {
                    if let Some(hd) = self.handle(t.handle)
                        && let Erased::Event(e) = &hd.erased
                    {
                        let sub = e.subscribe(256, EventOverload::DropOldest, Some(acct), cost::EVENT_ITEM as usize);
                        let listener = sub.notifier().listener_from(0);
                        let rebirth = if !hd.own && hd.core.visibility() == Visibility::Exported {
                            Some(
                                self.m
                                    .sys
                                    .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                                    .listener_from(0),
                            )
                        } else {
                            None
                        };
                        Trig::Event {
                            handle: t.handle,
                            core_id: hd.core.id,
                            sub,
                            listener,
                            rebirth,
                            is_batch: t.is_batch,
                        }
                    } else {
                        Trig::None
                    }
                }
                "state" => {
                    if let Some(hd) = self.handle(t.handle) {
                        if let Some(c) = &hd.conn {
                            let listener = c.notify.listener_from(0);
                            Trig::Conn {
                                handle: t.handle,
                                c: c.clone(),
                                seen: 0,
                                seen_gen: 0,
                                listener,
                            }
                        } else if let Erased::State(s) = &hd.erased {
                            let listener = s.notifier().listener_from(0);
                            let rebirth = if !hd.own && hd.core.visibility() == Visibility::Exported {
                                Some(
                                    self.m
                                        .sys
                                        .slot_rebirth_notify(&hd.kind, &hd.core.family_ns, &hd.core.key)
                                        .listener_from(0),
                                )
                            } else {
                                None
                            };
                            Trig::State {
                                handle: t.handle,
                                core_id: hd.core.id,
                                s: s.clone(),
                                seen: 0,
                                listener,
                                rebirth,
                                member_idx: t.member_idx,
                            }
                        } else {
                            Trig::None
                        }
                    } else {
                        Trig::None
                    }
                }
                "family" => {
                    if let Some(fe) = self.family_handle(t.handle) {
                        let listener = fe.fam.change_notify.listener_from(0);
                        Trig::WatchFamily {
                            fh: t.handle,
                            fam: fe.fam.clone(),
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
            inner_listener: None,
            inner_gen: 0,
            waker: None,
            charge,
            turn_clock_ok: false,
        };
        if !self.actors.contains_key(&actor_id) && self.actors.len() >= self.m.caps.max_actors {
            self.m.budget.release(&self.m, charge);
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        self.actors.insert(actor_id, ga);
        self.m.account.inc_objects();
        self.new_actors.push(actor_id);
        Ok(())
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
        let fam = if fh != 0 {
            self.family_handle(fh).map(|fe| fe.fam.clone())
        } else {
            Some(self.m.sys.hold_family(&kind, &ns, self.m.scope))
        };
        let mut fam_replaced = false;
        let fam_listener = fam.map(|f| {
            let sub = match cur_sub {
                Some(s) if s.family_id() == f.id => s,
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
            self.handle(spec_slot_handle).and_then(|hd| match &hd.erased {
                Erased::State(s) => Some(s.notifier().listener_from(0)),
                _ => None,
            })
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
                    let rels: Vec<(u32, u64, u32)> = ga
                        .declared_targets
                        .iter()
                        .filter_map(|(&wid, w)| {
                            let u = w.active_reserved.saturating_sub(w.used_this_entry);
                            (u > 0).then_some((wid, ga.rec.id, u))
                        })
                        .collect();
                    let rel_target_charge = (ga.declared_targets.len() as i64).saturating_mul(cost::EVENT_ITEM);
                    ga.declared_targets.clear();
                    Some((ga.rec.clone(), ga.charge, rel_target_charge, ga.parent, rels))
                }
            } else {
                None
            };
            if let Some((rec, charge, rel_target_charge, parent_opt, rels)) = release_info {
                for (wid, sender, unused) in rels {
                    if let Some(hd) = self.handle(wid)
                        && let Erased::Req(req) = &hd.erased
                    {
                        req.release_places(sender, unused as usize);
                    }
                }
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
        }
    }

    fn spawn_host_timer_actor(
        &mut self,
        actor_id: u32,
        periodic: bool,
        delay_ms: u64,
        handle: u32,
        msg: &[u8],
        grants_prechecked: bool,
    ) -> Result<(), CallError> {
        if !grants_prechecked {
            self.check_service_live("core/Now@1")?;
        }
        if delay_ms < self.m.caps.min_timer_delay_ms {
            self.m.account.inc_refused();
            return Err(CallError::Refused(Refusal::new(
                "core/Now@1",
                "timer",
                RefusalReason::RateLimited,
                format!(
                    "timer delay_ms {delay_ms} is below minimum {}",
                    self.m.caps.min_timer_delay_ms
                ),
            )));
        }
        if !self.actors.contains_key(&actor_id) && self.actors.len() >= self.m.caps.max_actors {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        let Some(hd) = self.handle(handle).cloned() else {
            return Err(CallError::InvalidHandle);
        };
        if !grants_prechecked && !hd.own {
            let now_ns = self.m.sys.rt.now().0;
            if let Err(mut r) = self
                .m
                .grants
                .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, Dir::Call, now_ns)
            {
                self.m.record_perm_refusal(&r);
                r.target = hd.declared_kind.clone();
                return Err(CallError::Refused(r));
            }
        }
        let charge = cost::ACTOR.saturating_add(cost::TIMER).saturating_add(msg.len() as i64);
        if self.m.budget.reserve(&self.m, charge).is_err() {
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
            inner_listener: None,
            inner_gen: 0,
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
        let target_core = hd.core.clone();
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
                m.health.timers_fired.fetch_add(1, Ordering::Relaxed);
                let is_own = target_core.module() == Some(m.id) && !target_core.placeholder.load(Ordering::SeqCst);
                if !is_own
                    && let Err(ref r) = m.grants.allowed_key_ns(
                        &m.name,
                        &target_core.kind,
                        &target_core.key,
                        Dir::Call,
                        m.sys.rt.now().0,
                    )
                {
                    m.record_perm_refusal(r);
                    if !periodic {
                        break;
                    }
                    continue;
                }
                if let Some(Erased::Req(req)) = m.sys.erased(&target_core) {
                    let env_charge = (msg_bytes.len() as i64).saturating_add(cost::ENVELOPE);
                    if m.budget.check(&m, env_charge).is_ok() {
                        let _ag = funga_stroma_core::seam::enter_actor(rec.id);
                        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(m.name_arc.clone()));
                        let _ = req.send_bytes(msg_bytes.clone(), m.id, false, None, None, m.sys.rt.now(), env_charge);
                    } else {
                        m.account.inc_refused();
                    }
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
        let known_flags = OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE | OPEN_FLAG_OPTIONAL | OPEN_FLAG_DYNAMIC_INSTANCE;
        if (flags & !known_flags) != 0 {
            return Err(CallError::Refused(Refusal::new(
                declared_kind,
                "open",
                RefusalReason::NoGrant,
                format!("unknown slot open flag bits 0x{flags:x}"),
            )));
        }
        if handle == 0 || handle > MAX_WIRE_ID {
            return Err(CallError::InvalidHandle);
        }
        if declared_kind.is_empty()
            || declared_kind.len() > MAX_KIND_LEN
            || ns.len() > MAX_KEY_LEN
            || key.len() > MAX_KEY_LEN
        {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let is_private = (flags & OPEN_FLAG_PRIVATE) != 0;
        let is_declare = (flags & OPEN_FLAG_DECLARE) != 0 || is_private;
        let is_optional = (flags & OPEN_FLAG_OPTIONAL) != 0;
        let is_dyn_inst = (flags & OPEN_FLAG_DYNAMIC_INSTANCE) != 0;
        self.validate_namespace(ns, is_private)?;
        let shape_str = match shape {
            SHAPE_STATE => "state",
            SHAPE_EVENT => "event",
            SHAPE_REQUEST => "request",
            _ => {
                return Err(CallError::Refused(Refusal::new(
                    declared_kind,
                    "open",
                    RefusalReason::NoGrant,
                    format!("unknown slot shape tag {shape}"),
                )));
            }
        };

        let resolved_declared = crate::decl::resolve_kind_for_module(declared_kind, &self.m.name);
        let mut eff_kind = if is_declare {
            resolved_declared.clone()
        } else {
            self.m.resolve_imported_kind(&resolved_declared)
        };

        if is_private {
            if !eff_kind.contains('/') {
                eff_kind = format!("{}/{eff_kind}", self.m.name);
            }
            let own_prefix = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                && !crate::module::RESERVED_SHARED_PREFIXES
                    .iter()
                    .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
            if !own_prefix {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                return Err(CallError::Refused(Refusal::new(
                    &eff_kind,
                    "publish",
                    RefusalReason::NotOwner,
                    "private slot must be declared under the owning module's prefix",
                )));
            }
        }

        let handle_charge = cost::HANDLE.saturating_add(eff_kind.len() as i64);
        if self.m.budget.check(&self.m, handle_charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }

        if is_declare {
            let vis = if is_private {
                Visibility::Private
            } else {
                Visibility::Exported
            };
            if !is_private {
                if self.in_init {
                    let decl = self.m.decl.read();
                    let declared_in_manifest = decl.exports().iter().any(|e| {
                        e.export() == eff_kind
                            && e.shape() == shape_str
                            && (e.dynamic() || e.key() == "*" || resolve_export_key(e.key(), &self.m.name) == key)
                    });
                    drop(decl);
                    if !declared_in_manifest {
                        let pair = (eff_kind.clone(), shape_str.to_string());
                        if !self.undeclared_exports.contains(&pair) {
                            self.undeclared_exports.push(pair);
                        }
                    }
                }
                if let Err(r) = check_export_kind_allowed(&self.m.grants, &self.m.name, &eff_kind, shape_str) {
                    self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                    return Err(CallError::Refused(r));
                }
                if self.in_init {
                    self.opened_exports
                        .insert((eff_kind.clone(), shape_str.to_string(), key.to_vec()));
                }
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
                if self.m.budget.reserve(&self.m, sc).is_err() {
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
            let Some(erased) = self.m.sys.erased(&core) else {
                return Err(CallError::Failed("slot erased channel missing".into()));
            };
            if let Erased::Req(r) = &erased {
                crate::module::install_charge(&self.m.registry, r);
            }
            if !is_private {
                let mut ex = self.m.exports.lock();
                if !ex.iter().any(|x| Arc::ptr_eq(x, &core)) {
                    ex.push(core.clone());
                }
            }
            let init_sver = core.status_ver();
            return self.store_handle(
                handle,
                Handle {
                    core,
                    erased,
                    kind: eff_kind,
                    declared_kind: resolved_declared,
                    shape: shape_str,
                    own: true,
                    conn: None,
                    charge: handle_charge,
                    last_pushed_ver: 0,
                    last_pushed_status_ver: init_sver,
                    last_pushed_revoked: false,
                    last_pushed_granted: true,
                },
            );
        }

        // Importing an external or own-module exported slot:
        let import_dir = match shape {
            SHAPE_STATE => Dir::Read,
            SHAPE_EVENT => Dir::Subscribe,
            _ => Dir::Call,
        };
        if is_dyn_inst {
            let decl = self.m.decl.read();
            let covered = decl.exports().iter().any(|e| e.export() == resolved_declared)
                || decl
                    .derived_needs()
                    .iter()
                    .any(|n| n.covers_kind(&resolved_declared) && n.dir() == import_dir.name());
            drop(decl);
            if !covered {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                return Err(CallError::Refused(Refusal::new(
                    &resolved_declared,
                    import_dir.name(),
                    RefusalReason::NoGrant,
                    format!("dynamic import `{resolved_declared}` is not covered by any declared need or pattern"),
                )));
            }
        } else {
            self.record_opened_need(&resolved_declared, shape_str, import_dir.name());
        }

        let is_own_export = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
            && !crate::module::RESERVED_SHARED_PREFIXES
                .iter()
                .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));

        let decl_allows_optional = family_member_verified
            || ((is_optional || !from_raw_probe) && {
                let decl = self.m.decl.read();
                decl.derived_needs()
                    .iter()
                    .any(|n| !n.required() && n.covers_kind(&resolved_declared) && n.dir() == import_dir.name())
            });

        if !is_own_export
            && !decl_allows_optional
            && let Err(mut r) = self.m.grants.check_grant_key(&self.m.name, &eff_kind, key, import_dir)
        {
            self.m
                .sys
                .enrich_refusal_with_exports(&self.m.name, &mut r, &eff_kind, Some(key));
            self.m.record_perm_refusal(&r);
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            r.target = resolved_declared;
            return Err(CallError::Refused(r));
        }

        // Refuse importing another module's private slot.
        if let Some(existing) = self.m.sys.lookup_ns(&eff_kind, ns, key)
            && existing.visibility() == Visibility::Private
            && existing.module() != Some(self.m.id)
        {
            self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
            return Err(CallError::Refused(Refusal::new(
                &resolved_declared,
                import_dir.name(),
                RefusalReason::PrivateSlot,
                "cannot import another module's private slot",
            )));
        }

        let (core, created) = self
            .m
            .sys
            .dyn_slot_ns_fp(
                &eff_kind,
                ns,
                shape_str,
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
                    CallError::Refused(Refusal::new(
                        &resolved_declared,
                        import_dir.name(),
                        RefusalReason::ShapeFingerprintMismatch,
                        msg,
                    ))
                } else {
                    CallError::Failed(msg)
                }
            })?;
        if created {
            let sc = slot_alloc_cost(eff_kind.len(), ns.len(), key.len());
            if self.m.budget.reserve(&self.m, sc).is_err() {
                self.m.account.inc_refused();
                self.m.sys.remove_slot(&core, "budget exceeded");
                return Err(CallError::OutOfMemory);
            }
            self.m.slot_charged.lock().insert(core.id, sc);
        }
        let Some(erased) = self.m.sys.erased(&core) else {
            return Err(CallError::Failed("slot erased channel missing".into()));
        };
        if let Erased::Req(r) = &erased {
            crate::module::install_charge(&self.m.registry, r);
        }
        let own_flag = core.module() == Some(self.m.id) && !core.placeholder.load(Ordering::SeqCst);
        if !own_flag {
            core.read_by(self.m.scope);
        }
        let init_granted = own_flag || self.m.grants.is_granted_key(&self.m.name, &eff_kind, key, import_dir);
        let init_ver = if shape == SHAPE_STATE {
            if init_granted
                && let Erased::State(st_er) = &erased
                && st_er.latest().is_some()
            {
                // Queue initial `SlotUpdate::Value` for next entry so `Read::get()` on
                // imported state sees already-published values.
                self.dirty_resync_handles.insert(handle);
            }
            0
        } else {
            0
        };
        let init_sver = if init_granted { core.status_ver() } else { 0 };
        self.store_handle(
            handle,
            Handle {
                core,
                erased,
                kind: eff_kind,
                declared_kind: resolved_declared,
                shape: shape_str,
                own: own_flag,
                conn: None,
                charge: handle_charge,
                last_pushed_ver: init_ver,
                last_pushed_status_ver: init_sver,
                last_pushed_revoked: false,
                // If `!init_granted` (e.g., per-key `opt_read("b")` when key `"a"` was granted),
                // mark `last_pushed_granted: true` and `last_pushed_status_ver: 0` so
                // `collect_dirty_slot_updates` immediately pushes `SlotUpdate::StatusOnly { WaitingForPermission }`.
                last_pushed_granted: true,
            },
        )
    }

    fn store_handle(&mut self, wid: u32, mut hd: Handle) -> Result<(), CallError> {
        if !self.handles.contains_key(&wid) && self.handles.len() >= self.m.caps.max_handles {
            self.m.account.inc_refused();
            return Err(CallError::Full);
        }
        let charge = cost::HANDLE.saturating_add(hd.kind.len() as i64);
        if self.m.budget.reserve(&self.m, charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let is_imported = !hd.own;
        let is_imported_state = !hd.own && hd.shape == "state";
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

    fn open_family_live(
        &mut self,
        fh: u32,
        declared_kind: &str,
        ns: &[u8],
        flags: u32,
        shape_fp: u64,
    ) -> Result<(), CallError> {
        let known_flags = FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL | FAM_FLAG_MSG | FAM_FLAG_DYNAMIC_INSTANCE;
        if (flags & !known_flags) != 0 {
            return Err(CallError::Refused(Refusal::new(
                declared_kind,
                "open",
                RefusalReason::NoGrant,
                format!("unknown family open flag bits 0x{flags:x}"),
            )));
        }
        if fh == 0 || fh > MAX_WIRE_ID {
            return Err(CallError::InvalidHandle);
        }
        if declared_kind.is_empty() || declared_kind.len() > MAX_KIND_LEN || ns.len() > MAX_KEY_LEN {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        self.validate_namespace(ns, false)?;
        let writable = (flags & FAM_FLAG_WRITABLE) != 0;
        let optional = (flags & FAM_FLAG_OPTIONAL) != 0;
        let is_msg = (flags & FAM_FLAG_MSG) != 0;
        let is_dyn_inst = (flags & FAM_FLAG_DYNAMIC_INSTANCE) != 0;

        let resolved_declared = crate::decl::resolve_kind_for_module(declared_kind, &self.m.name);
        let eff_kind = if writable {
            resolved_declared.clone()
        } else {
            self.m.resolve_imported_kind(&resolved_declared)
        };

        if writable {
            if let Err(r) = check_export_kind_allowed(
                &self.m.grants,
                &self.m.name,
                &eff_kind,
                if is_msg { "request" } else { "state" },
            ) {
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                return Err(CallError::Refused(r));
            }
            if self.in_init {
                self.opened_exports.insert((
                    eff_kind.clone(),
                    if is_msg { "request" } else { "state" }.to_string(),
                    Vec::new(),
                ));
            }
        } else {
            let dir = if is_msg { Dir::Call } else { Dir::Read };
            if is_dyn_inst {
                let decl = self.m.decl.read();
                let covered = decl.exports().iter().any(|e| e.export() == resolved_declared)
                    || decl
                        .derived_needs()
                        .iter()
                        .any(|n| n.covers_kind(&resolved_declared) && n.dir() == dir.name());
                drop(decl);
                if !covered {
                    self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                    return Err(CallError::Refused(Refusal::new(
                        &resolved_declared,
                        dir.name(),
                        RefusalReason::NoGrant,
                        format!(
                            "dynamic family import `{resolved_declared}` is not covered by any declared need or pattern"
                        ),
                    )));
                }
            } else {
                self.record_opened_need(
                    &resolved_declared,
                    if is_msg { "request" } else { "family" },
                    dir.name(),
                );
            }
            let is_own = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                && !crate::module::RESERVED_SHARED_PREFIXES
                    .iter()
                    .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
            let decl_allows_optional = optional && {
                let decl = self.m.decl.read();
                decl.derived_needs()
                    .iter()
                    .any(|n| !n.required() && n.covers_kind(&resolved_declared) && n.dir() == dir.name())
            };
            if !is_own
                && !decl_allows_optional
                && let Err(mut r) = self.m.grants.check_any_key_grant(&self.m.name, &eff_kind, &[dir])
            {
                self.m.record_perm_refusal(&r);
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                r.target = resolved_declared;
                return Err(CallError::Refused(r));
            }
        }

        let fam = self
            .m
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
            })?;

        if writable {
            self.m.sys.claim_family_owner(&fam, self.m.scope).map_err(|s| {
                CallError::Refused(Refusal::new(&resolved_declared, "publish", RefusalReason::NotOwner, s))
            })?;
            let mut of = self.m.owned_families.lock();
            if let std::collections::hash_map::Entry::Vacant(v) = of.entry(fam.id) {
                let fc = cost::FAMILY_IDX
                    .saturating_add(eff_kind.len() as i64)
                    .saturating_add(ns.len() as i64);
                if self.m.budget.reserve(&self.m, fc).is_err() {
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
        if self.m.budget.reserve(&self.m, charge).is_err() {
            self.m.account.inc_refused();
            return Err(CallError::OutOfMemory);
        }
        let own = writable
            || (eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                && !crate::module::RESERVED_SHARED_PREFIXES
                    .iter()
                    .any(|&rp| eff_kind.starts_with(&format!("{rp}/"))));
        let entry = FamilyHandleEntry {
            fam,
            declared_kind: resolved_declared,
            writable,
            own,
            is_msg_family: is_msg,
            charge,
        };
        if let Some(prev) = self.family_handles.insert(fh, entry) {
            self.family_handle_bytes -= prev.charge;
            self.m.budget.release(&self.m, prev.charge);
        }
        self.family_handle_bytes += charge;
        Ok(())
    }
}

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
    turn_direct_queue: HashMap<u32, VecDeque<bool>>,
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
            if !hd.own {
                return Err(CallError::Refused(Refusal::new(
                    &hd.declared_kind,
                    "serve",
                    RefusalReason::NoGrant,
                    "cannot serve a request slot owned by another module",
                )));
            }
            if !matches!(hd.erased, Erased::Req(_)) {
                return Err(CallError::InvalidHandle);
            }
            if let Some(other) = self.slot_live_producer(&hd.core, pctx.released_host_actors) {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (actor {other})",
                    hd.core.label()
                )));
            }
            let skey = (hd.core.kind.to_string(), hd.core.family_ns.clone(), hd.core.key.clone());
            if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                && prev_aid != actor_id
            {
                return Err(CallError::Failed(format!(
                    "{} already has a producer (planned actor {prev_aid})",
                    hd.core.label()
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
                    if !fe.writable {
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "family_write",
                            RefusalReason::NotOwner,
                            "cannot claim writer ownership on a read-only family handle",
                        )));
                    }
                    if let Err(s) = self.check_family_writer_claimable(&fe.fam, pctx.released_host_actors) {
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            s,
                        )));
                    }
                    let fkey = (fe.fam.kind.to_string(), fe.fam.ns.clone());
                    if let Some(&prev_aid) = pctx.planned_family_writers.get(&fkey)
                        && prev_aid != actor_id
                    {
                        return Err(CallError::Refused(Refusal::new(
                            &fe.declared_kind,
                            "publish",
                            RefusalReason::NotOwner,
                            format!(
                                "family `{}` already has a writer actor (planned actor {prev_aid})",
                                fe.fam.kind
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
                if !hd.own {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "cannot produce on a slot owned by another module",
                    )));
                }
                if let Some(other) = self.slot_live_producer(&hd.core, pctx.released_host_actors) {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (actor {other})", hd.core.label()),
                    )));
                }
                let skey = (hd.core.kind.to_string(), hd.core.family_ns.clone(), hd.core.key.clone());
                if let Some(&prev_aid) = pctx.planned_slot_producers.get(&skey)
                    && prev_aid != actor_id
                {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        format!("{} already has a producer (planned actor {prev_aid})", hd.core.label()),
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
                    Some((fe.fam.kind.to_string(), fe.declared_kind.clone(), fe.own))
                } else {
                    pctx.planned_families
                        .get(&spec.family_handle)
                        .map(|pf| (pf.eff_kind.clone(), pf.declared_kind.clone(), pf.own))
                };
                let Some((eff_kind, declared_kind, own)) = fam_meta else {
                    return Err(CallError::InvalidHandle);
                };
                if !own
                    && let Err(mut r) =
                        self.m
                            .grants
                            .check_any_key_grant(&self.m.name, &eff_kind, &[Dir::Read, Dir::Subscribe])
                {
                    self.m.record_perm_refusal(&r);
                    r.target = declared_kind;
                    return Err(CallError::Refused(r));
                }
            } else {
                let eff_kind = self.m.resolve_imported_kind(&spec.family_kind);
                let is_own = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                    && !crate::module::RESERVED_SHARED_PREFIXES
                        .iter()
                        .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
                if !is_own
                    && let Err(r) =
                        self.m
                            .grants
                            .check_any_key_grant(&self.m.name, &eff_kind, &[Dir::Read, Dir::Subscribe])
                {
                    self.m.record_perm_refusal(&r);
                    return Err(CallError::Refused(r));
                }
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

        let charge = cost::ACTOR.saturating_add(spec.name.len() as i64);
        Ok((charge, spec.declared_send_targets.clone()))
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
                if created_owned_slot && hd.own {
                    self.m.sys.remove_slot(&hd.core, "rolled back failed outbox");
                    {
                        let mut ex = self.m.exports.lock();
                        ex.retain(|x| !Arc::ptr_eq(x, &hd.core));
                    }
                    if let Some(sc) = self.inst_slot_charged.remove(&hd.core.id) {
                        self.m.budget.release(&self.m, sc);
                    }
                    if let Some(sc) = self.m.slot_charged.lock().remove(&hd.core.id) {
                        self.m.budget.release(&self.m, sc);
                    }
                    if let Some(pc) = self.m.published_charged.lock().remove(&hd.core.id) {
                        self.m.budget.release(&self.m, pc);
                    }
                }
            }
        }
        let opened_families: Vec<(u32, bool)> = p2.new_families.drain(..).rev().collect();
        for (fh, newly_claimed_writable) in opened_families {
            if let Some(fe) = self.family_handles.remove(&fh) {
                self.family_handle_bytes -= fe.charge;
                self.m.budget.release(&self.m, fe.charge);
                if newly_claimed_writable {
                    if let Some(fc) = self.m.owned_families.lock().remove(&fe.fam.id) {
                        self.m.budget.release(&self.m, fc);
                    }
                    self.m.sys.prune_owned_family(&fe.fam, self.m.scope);
                }
                if !self.family_handles.values().any(|other| other.fam.id == fe.fam.id) {
                    self.m.sys.release_family(&fe.fam, self.m.scope);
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

    /// Two-phase atomic `Outbox` validator and applier.
    ///
    /// Phase 1 validates every structural and buffered write op in `outbox_bytes` (including
    /// `SpawnActor`/`SpawnTimer` ownership and grants, batch-spawned actor turn completion, and
    /// cumulative memory budget) before mutating any live state, family, event, mailbox, or timer.
    /// Phase 2 stages writes whenever setup/spawn ops appear in the batch and rolls back cleanly
    /// if any Phase 2 setup op fails so no partial writes become visible.
    pub(crate) fn apply_outbox(&mut self, outbox_bytes: &[u8], ctx: EntryContext) -> Result<(), BatchRefusal> {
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
            return Ok(());
        }

        // Phase 1: read-only validation scan over `OutboxIter`.
        let mut stopped_in_batch: Vec<u32> = Vec::new();
        let mut setup_op_count: usize = 0;
        {
            let mut pre = OutboxIter::new(outbox_bytes).map_err(|e| BatchRefusal {
                err: CallError::Decode(e.0),
                affected_actor: default_actor,
            })?;
            while let Some(op) = pre.next_op().map_err(|e| BatchRefusal {
                err: CallError::Decode(e.0),
                affected_actor: default_actor,
            })? {
                match op {
                    OpRef::StopActor { actor_id } => {
                        if !stopped_in_batch.contains(&actor_id) {
                            stopped_in_batch.push(actor_id);
                        }
                    }
                    OpRef::OpenSlot { .. }
                    | OpRef::OpenFamily { .. }
                    | OpRef::OpenFamilyMember { .. }
                    | OpRef::SpawnActor { .. }
                    | OpRef::SpawnTimer { .. } => {
                        setup_op_count = setup_op_count.saturating_add(1);
                    }
                    _ => {}
                }
            }
        }
        let has_setup_ops = setup_op_count > 0;

        let mut iter1 = OutboxIter::new(outbox_bytes).map_err(|e| BatchRefusal {
            err: CallError::Decode(e.0),
            affected_actor: default_actor,
        })?;

        let mut planned_handles: HashMap<u32, PlannedHandle> = HashMap::new();
        let mut planned_families: HashMap<u32, PlannedFamily> = HashMap::new();
        let mut planned_windows: HashMap<u32, (u32, String, bool)> = HashMap::new();
        let mut planned_actors: HashMap<u32, Vec<u32>> = HashMap::new();
        let mut planned_send_counts: HashMap<(u32, u32), u32> = HashMap::new();
        let mut planned_slot_producers: HashMap<(String, Vec<u8>, Vec<u8>), u32> = HashMap::new();
        let mut planned_family_writers: HashMap<(String, Vec<u8>), u32> = HashMap::new();
        let mut released_host_actors: HashSet<u64> = HashSet::new();
        let mut planned_pass_handles: HashSet<u32> = HashSet::new();
        let mut sim_pending: HashSet<u32> = self.pending_turns.keys().copied().collect();
        let mut turn_direct_queue: HashMap<u32, VecDeque<bool>> = HashMap::new();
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
        let mut batch_extra_budget: i64 = 0;
        let mut total_state_fam_ops: u32 = 0;
        let mut has_send_or_emit = false;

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
            match op {
                OpRef::OpenSlot {
                    handle,
                    kind,
                    shape,
                    ns,
                    key,
                    flags,
                    ..
                } => {
                    let known = OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE | OPEN_FLAG_OPTIONAL | OPEN_FLAG_DYNAMIC_INSTANCE;
                    if (flags & !known) != 0 {
                        return Err(BatchRefusal {
                            err: CallError::Refused(Refusal::new(
                                kind,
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
                    if let Err(e) = self.validate_namespace(ns, is_priv) {
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    let own = (flags & OPEN_FLAG_DECLARE) != 0 || is_priv;
                    let resolved = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                    let eff = if own {
                        resolved.clone()
                    } else {
                        self.m.resolve_imported_kind(&resolved)
                    };
                    let eff_ns = if is_priv && ns.first() != Some(&0xFE) {
                        funga_stroma_core::system::private_module_ns(self.m.id)
                    } else {
                        ns.to_vec()
                    };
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
                    fh, kind, ns, flags, ..
                } => {
                    let known = FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL | FAM_FLAG_MSG | FAM_FLAG_DYNAMIC_INSTANCE;
                    if (flags & !known) != 0 {
                        return Err(BatchRefusal {
                            err: CallError::Refused(Refusal::new(
                                kind,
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
                    if let Err(e) = self.validate_namespace(ns, false) {
                        return Err(BatchRefusal {
                            err: e,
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
                    let own = writable
                        || (eff.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                            && !crate::module::RESERVED_SHARED_PREFIXES
                                .iter()
                                .any(|&rp| eff.starts_with(&format!("{rp}/"))));
                    batch_extra_budget = batch_extra_budget
                        .saturating_add(cost::HANDLE)
                        .saturating_add(eff.len() as i64);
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
                    let (declared_kind, eff_kind, ns, own) = if let Some(fe) = self.family_handle(fh) {
                        (
                            fe.declared_kind.clone(),
                            fe.fam.kind.to_string(),
                            fe.fam.ns.clone(),
                            fe.own,
                        )
                    } else if let Some(pf) = planned_families.get(&fh) {
                        (pf.declared_kind.clone(), pf.eff_kind.clone(), pf.ns.clone(), pf.own)
                    } else {
                        let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let eff = self.m.resolve_imported_kind(&rk);
                        (rk, eff, Vec::new(), false)
                    };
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
                    ..
                } => {
                    if window_id > 0 && window_id <= MAX_WIRE_ID {
                        let resolved_declared = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        planned_windows.insert(window_id, (fh, resolved_declared, optional));
                    }
                }
                OpRef::PassWatchers { raw_u32_le } => {
                    for chunk in raw_u32_le.as_chunks::<4>().0 {
                        let wid = u32::from_le_bytes(*chunk);
                        if wid == 0 {
                            continue;
                        }
                        if let Some(hd) = self.handle(wid) {
                            if hd.own
                                && hd.shape == "state"
                                && self.slot_live_producer(&hd.core, &released_host_actors).is_none()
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
                    actor_id, handle, msg, ..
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
                    if let Err(e) = self.check_service_live("core/Now@1") {
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: default_actor,
                        });
                    }
                    if let Some(hd) = self.handle(handle).cloned() {
                        if !hd.own {
                            let now_ns = self.m.sys.rt.now().0;
                            if let Err(mut r) =
                                self.m
                                    .grants
                                    .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, Dir::Call, now_ns)
                            {
                                self.m.record_perm_refusal(&r);
                                r.target = hd.declared_kind;
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: default_actor,
                                });
                            }
                        }
                    } else if let Some(ph) = planned_handles.get(&handle) {
                        if ph.shape != SHAPE_REQUEST {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: default_actor,
                            });
                        }
                        if !ph.own {
                            let now_ns = self.m.sys.rt.now().0;
                            if let Err(mut r) =
                                self.m
                                    .grants
                                    .allowed_key_ns(&self.m.name, &ph.eff_kind, &ph.key, Dir::Call, now_ns)
                            {
                                self.m.record_perm_refusal(&r);
                                r.target = ph.declared_kind.clone();
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: default_actor,
                                });
                            }
                        }
                    } else {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: default_actor,
                        });
                    }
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
                    if default_actor != Some(actor_id) {
                        planned_actors.remove(&actor_id);
                        extra_uncommitted_actors.remove(&actor_id);
                        planned_slot_producers.retain(|_, &mut aid| aid != actor_id);
                        planned_family_writers.retain(|_, &mut aid| aid != actor_id);
                    }
                }
                OpRef::DeclareSendTarget { actor_id, handle } => {
                    if actor_id == 0 {
                        if !is_init_ctx {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: default_actor,
                            });
                        }
                    } else if let Some(targets) = planned_actors.get_mut(&actor_id) {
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
                    if let Some(hd) = self.handle(handle) {
                        if !hd.own {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    &hd.declared_kind,
                                    "publish",
                                    RefusalReason::NotOwner,
                                    "cannot publish to an imported state slot",
                                )),
                                affected_actor: aff,
                            });
                        }
                        if init_only
                            && !is_init_ctx
                            && self.slot_live_producer(&hd.core, &released_host_actors).is_some()
                        {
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
                                self.pass_claimed.contains(&hd.core.id) || planned_pass_handles.contains(&handle);
                            let is_prod = !hd.core.is_family_managed()
                                && (self
                                    .actor_by_idx(actor_id)
                                    .is_some_and(|ga| *hd.core.producer.lock() == Some(ga.rec.id))
                                    || (!planned_slot_producers.is_empty()
                                        && planned_slot_producers.get(&(
                                            hd.core.kind.to_string(),
                                            hd.core.family_ns.clone(),
                                            hd.core.key.clone(),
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
                        if hd.core.is_gone() {
                            return Err(BatchRefusal {
                                err: CallError::Gone("state slot removed".into()),
                                affected_actor: aff,
                            });
                        }
                        let prev = self.m.published_charged.lock().get(&hd.core.id).copied().unwrap_or(0);
                        let next = cost::STATE_VALUE.saturating_add(val.len() as i64);
                        if next > prev {
                            batch_extra_budget = batch_extra_budget.saturating_add(next - prev);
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
                    if let Some(fe) = self.family_handle(fh) {
                        if !fe.writable {
                            return Err(BatchRefusal {
                                err: CallError::Refused(Refusal::new(
                                    &fe.declared_kind,
                                    "publish",
                                    RefusalReason::NotOwner,
                                    "family handle is read-only",
                                )),
                                affected_actor: aff,
                            });
                        }
                        if !is_init_ctx {
                            let is_writer = self
                                .actor_by_idx(actor_id)
                                .is_some_and(|ga| *fe.fam.writer_actor.lock() == Some(ga.rec.id))
                                || (!planned_family_writers.is_empty()
                                    && planned_family_writers.get(&(fe.fam.kind.to_string(), fe.fam.ns.clone()))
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
                            let idx = fe.fam.keys.lock();
                            if let Some(existing) = idx.get(key) {
                                (!existing.is_family_managed()
                                    || existing.visibility() == Visibility::Private
                                    || existing.producer.lock().is_some()
                                    || existing.family_ns != fe.fam.ns
                                    || *existing.owner.lock() != self.m.scope)
                                    .then(|| existing.label())
                            } else {
                                drop(idx);
                                self.m
                                    .sys
                                    .lookup_ns(&fe.fam.kind, &fe.fam.ns, key)
                                    .and_then(|existing| {
                                        (!existing.is_family_managed()
                                            || existing.visibility() == Visibility::Private
                                            || existing.producer.lock().is_some()
                                            || existing.family_ns != fe.fam.ns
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
                        let new_cost = family_entry_cost(&fe.fam, key.len(), val.len());
                        let prev = self
                            .m
                            .family_charged
                            .lock()
                            .get(&fe.fam.id)
                            .and_then(|b| b.get(key))
                            .copied()
                            .unwrap_or(0);
                        if new_cost > prev {
                            batch_extra_budget = batch_extra_budget.saturating_add(new_cost - prev);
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
                    if let Some(fe) = self.family_handle(fh) {
                        if !fe.writable {
                            return Err(BatchRefusal {
                                err: CallError::InvalidHandle,
                                affected_actor: aff,
                            });
                        }
                        if !is_init_ctx {
                            let is_writer = self
                                .actor_by_idx(actor_id)
                                .is_some_and(|ga| *fe.fam.writer_actor.lock() == Some(ga.rec.id))
                                || (!planned_family_writers.is_empty()
                                    && planned_family_writers.get(&(fe.fam.kind.to_string(), fe.fam.ns.clone()))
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
                    let ok = self
                        .handle(handle)
                        .is_some_and(|hd| hd.own && hd.shape == "event" && !hd.core.is_gone())
                        || planned_handles
                            .get(&handle)
                            .is_some_and(|ph| ph.own && ph.shape == SHAPE_EVENT);
                    if !ok {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
                    if let Some(hd) = self.handle(handle)
                        && let Erased::Event(ev_er) = &hd.erased
                        && !val.is_empty()
                        && ev_er.subscriber_count() > 0
                    {
                        batch_extra_budget = batch_extra_budget.saturating_add(val.len() as i64);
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
                    let _ = self.try_rebind_handle(handle);
                    if let Some(hd) = self.handle(handle) {
                        let sender_actor = if actor_id == 0 {
                            0
                        } else {
                            self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                        };
                        if let Some(err) = self.m.sys.call_target_error(&hd.core, sender_actor) {
                            return Err(BatchRefusal {
                                err,
                                affected_actor: aff,
                            });
                        }
                        if !hd.own {
                            let now_ns = self.m.sys.rt.now().0;
                            if let Err(mut r) =
                                self.m
                                    .grants
                                    .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, Dir::Call, now_ns)
                            {
                                self.m.record_perm_refusal(&r);
                                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                                r.target = hd.declared_kind.clone();
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: aff,
                                });
                            }
                        }
                        if actor_id != 0 {
                            if let Some(ga) = self.actor_by_idx(actor_id) {
                                let Some(win) = ga.declared_targets.get(&handle) else {
                                    return Err(BatchRefusal {
                                        err: CallError::Refused(Refusal::new(
                                            &hd.declared_kind,
                                            "call",
                                            RefusalReason::UndeclaredSendTarget,
                                            "target was not declared on this actor",
                                        )),
                                        affected_actor: aff,
                                    });
                                };
                                let used = planned_send_counts.entry((actor_id, handle)).or_insert(0);
                                *used = used.saturating_add(1);
                                if *used > win.active_reserved {
                                    return Err(BatchRefusal {
                                        err: CallError::Full,
                                        affected_actor: aff,
                                    });
                                }
                            } else if let Some(targets) = planned_actors.get(&actor_id) {
                                if !targets.contains(&handle) {
                                    return Err(BatchRefusal {
                                        err: CallError::Refused(Refusal::new(
                                            &hd.declared_kind,
                                            "call",
                                            RefusalReason::UndeclaredSendTarget,
                                            "target was not declared on this actor",
                                        )),
                                        affected_actor: aff,
                                    });
                                }
                                if !is_init_ctx {
                                    return Err(BatchRefusal {
                                        err: CallError::Full,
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
                        batch_extra_budget = batch_extra_budget
                            .saturating_add(cost::ENVELOPE)
                            .saturating_add(val.len() as i64);
                    } else if planned_handles.get(&handle).is_some_and(|ph| ph.shape == SHAPE_REQUEST) {
                        if actor_id != 0 && !is_init_ctx {
                            return Err(BatchRefusal {
                                err: CallError::Full,
                                affected_actor: aff,
                            });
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
                    ..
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
                    if let Err(e) = self.check_service_live("core/Now@1") {
                        return Err(BatchRefusal {
                            err: e,
                            affected_actor: aff,
                        });
                    }
                    let _ = self.try_rebind_handle(handle);
                    if let Some(hd) = self.handle(handle) {
                        if !hd.own {
                            let now_ns = self.m.sys.rt.now().0;
                            if let Err(mut r) =
                                self.m
                                    .grants
                                    .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, Dir::Call, now_ns)
                            {
                                self.m.record_perm_refusal(&r);
                                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                                r.target = hd.declared_kind.clone();
                                return Err(BatchRefusal {
                                    err: CallError::Refused(r),
                                    affected_actor: aff,
                                });
                            }
                        }
                    } else if !planned_handles.get(&handle).is_some_and(|ph| ph.shape == SHAPE_REQUEST) {
                        return Err(BatchRefusal {
                            err: CallError::InvalidHandle,
                            affected_actor: aff,
                        });
                    }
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
                    if actor_id != 0 {
                        sim_pending.insert(actor_id);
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
                OpRef::SendAsync { actor_id, call_id, .. } => {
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
                    if actor_id != 0 {
                        sim_pending.insert(actor_id);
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
                    if default_actor == Some(actor_id) {
                        default_has_uncommitted = false;
                    } else {
                        extra_uncommitted_actors.remove(&actor_id);
                    }
                    let was_pending = sim_pending.remove(&actor_id);
                    let use_direct = committed && !was_pending && !has_setup_ops;
                    if committed && !use_direct {
                        any_staged_commit = true;
                    }
                    turn_direct_queue.entry(actor_id).or_default().push_back(use_direct);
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

        if batch_extra_budget > 0 && self.m.budget.check(&self.m, batch_extra_budget).is_err() {
            self.m.account.inc_refused();
            return Err(BatchRefusal {
                err: CallError::OutOfMemory,
                affected_actor: default_actor,
            });
        }

        // Phase 2: apply validated ops, staging writes when setup ops are present so rollback is atomic.
        let need_atomic_direct = !self.in_init
            && ctx != EntryContext::Init
            && !has_setup_ops
            && !any_staged_commit
            && ((total_state_fam_ops >= 2) || (total_state_fam_ops == 1 && has_send_or_emit));
        let mut p2 = Phase2BatchState {
            default_actor,
            has_setup_ops,
            remaining_setup_ops: setup_op_count,
            need_atomic_direct,
            turn_direct_queue,
            ready_to_commit_turns: Vec::new(),
            touched_pending: BTreeSet::new(),
            spawned_actors: Vec::new(),
            new_handles: Vec::new(),
            new_families: Vec::new(),
            new_outbound: Vec::new(),
            pass_claimed: Vec::new(),
            prev_completions_len: self.completions.len(),
            prev_completion_bytes: self.completion_bytes,
        };
        if let Err(mut refusal) = self.apply_outbox_phase2(outbox_bytes, ctx, &mut p2) {
            self.rollback_outbox_phase2(&mut p2);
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
        #[cfg(feature = "faults")]
        let mut committed_here = false;
        let allow_direct = !p2.has_setup_ops;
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
                sender: u64,
                label: String,
            },
        }
        let mut deferred_direct: Vec<DeferredDirect<'_>> = Vec::new();
        let sys_for_batch = self.m.sys.clone();
        let mut batch_wg = p2.need_atomic_direct.then(|| sys_for_batch.commit_write_guard());

        while let Ok(Some(op)) = iter2.next_op() {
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
                        let eff_ns = if is_priv && ns.first() != Some(&0xFE) {
                            funga_stroma_core::system::private_module_ns(self.m.id)
                        } else {
                            ns.to_vec()
                        };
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
                        Some(fe) => (fe.fam.kind.to_string(), fe.fam.ns.clone(), fe.own),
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
                        if self.m.budget.reserve(&self.m, charge).is_err() {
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
                        let (eff_kind, ns, own) = match self.family_handle(fh) {
                            Some(fe) => (fe.fam.kind.to_string(), fe.fam.ns.clone(), fe.own),
                            None => (
                                self.m.resolve_imported_kind(&resolved_declared),
                                vec![MANAGED_FAMILY_NS_TAG],
                                false,
                            ),
                        };
                        let charge = cost::SUBSCRIPTION
                            .saturating_add(eff_kind.len() as i64)
                            .saturating_add(ns.len() as i64)
                            .saturating_add(range.size() as i64);
                        if self.m.budget.reserve(&self.m, charge).is_err() {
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
                                own,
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
                    let resolved = crate::decl::resolve_kind_for_module(name, &self.m.name);
                    if shape == "family" {
                        if let Some(fe) = self.family_handle(handle_or_fh) {
                            self.opened_exports.insert((
                                resolved,
                                if fe.is_msg_family {
                                    "request".into()
                                } else {
                                    "state".into()
                                },
                                Vec::new(),
                            ));
                        }
                    } else if let Some(hd) = self.handle(handle_or_fh) {
                        self.opened_exports
                            .insert((resolved, shape.to_string(), hd.core.key.clone()));
                    }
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
                        let preserve_on_stop =
                            self.in_stop && (hd.core.visibility() == Visibility::Exported || hd.shape == "state");
                        if hd.own && !preserve_on_stop {
                            self.m.sys.remove_slot(&hd.core, "slot removed by module");
                            {
                                let mut ex = self.m.exports.lock();
                                ex.retain(|x| !Arc::ptr_eq(x, &hd.core));
                            }
                            if let Some(sc) = self.inst_slot_charged.remove(&hd.core.id) {
                                self.m.budget.release(&self.m, sc);
                            }
                            if let Some(sc) = self.m.slot_charged.lock().remove(&hd.core.id) {
                                self.m.budget.release(&self.m, sc);
                            }
                            if let Some(pc) = self.m.published_charged.lock().remove(&hd.core.id) {
                                self.m.budget.release(&self.m, pc);
                            }
                        }
                    }
                }
                OpRef::DropHandle { handle } => {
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
                        if self.m.budget.reserve(&self.m, cost::EVENT_ITEM).is_err() {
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
                    if let Err(e) = self.spawn_host_timer_actor(actor_id, periodic, delay_ms, handle, msg, true) {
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
                    for chunk in raw_u32_le.as_chunks::<4>().0 {
                        let wid = u32::from_le_bytes(*chunk);
                        if wid != 0 {
                            self.pass_watchers.push(wid);
                            if let Some(hd) = self.handle(wid).cloned()
                                && hd.own
                                && hd.shape == "state"
                                && !self.pass_claimed.contains(&hd.core.id)
                                && hd.core.producer.lock().is_none()
                                && self.m.sys.claim(&hd.core, self.pass_actor.id).is_ok()
                            {
                                let cid = hd.core.id;
                                p2.pass_claimed.push((hd.core.clone(), cid));
                                self.pass_actor.produces.lock().push(hd.core);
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
                    let direct = allow_direct
                        && ((actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id != 0
                                && p2
                                    .turn_direct_queue
                                    .get(&actor_id)
                                    .and_then(VecDeque::front)
                                    .copied()
                                    .unwrap_or(false)));
                    if direct {
                        if let Some((core, st_er)) = self.handle(handle).and_then(|hd| match &hd.erased {
                            Erased::State(s) => Some((hd.core.clone(), s.clone())),
                            _ => None,
                        }) {
                            let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                            let prev_cost = self.m.published_charged.lock().get(&core.id).copied().unwrap_or(0);
                            if new_cost > prev_cost && self.m.budget.reserve(&self.m, new_cost - prev_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            if new_cost < prev_cost {
                                self.m.budget.release(&self.m, prev_cost - new_cost);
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
                                self.m.sys.record_noop_publish(&core);
                            }
                            if matches!(core.status(), Status::Empty | Status::Starting) {
                                core.set_status(Status::Ready);
                            }
                        }
                    } else if let Some(hd) = self.handle(handle).cloned()
                        && let Erased::State(st_er) = &hd.erased
                    {
                        let already_staged = self
                            .pending_turns
                            .get(&actor_id)
                            .is_some_and(|pt| pt.state_ops.contains_key(&hd.core.id));
                        if init_only && (already_staged || st_er.latest().is_some()) {
                            // `init_once` is a no-op when the slot already holds a committed or staged value.
                        } else {
                            let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                            if self.m.budget.reserve(&self.m, new_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            let writer_aid = if init_only || actor_id == 0 {
                                0
                            } else if self.pass_claimed.contains(&hd.core.id) {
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
                            let pt = self.ensure_pending_turn(actor_id);
                            if let Some(prev) = pt.state_ops.insert(hd.core.id, new_cost) {
                                pt.staged_bytes -= prev;
                                m_rel.budget.release(&m_rel, prev);
                            }
                            pt.staged_bytes += new_cost;
                            if !pt.state_handles_touched.contains(&handle) {
                                pt.state_handles_touched.push(handle);
                            }
                            let _sg = setup_sc.map(funga_stroma_core::seam::enter_setup_scope);
                            let _ag = funga_stroma_core::seam::enter_actor(writer_aid);
                            sys.stage_state_erased(&mut pt.txn, hd.core, st_er.clone(), val.to_vec(), None);
                        }
                    }
                }
                OpRef::FamilyPut { actor_id, fh, key, val } => {
                    if INJECT_APPLY_ALLOC_FOR_TEST.load(Ordering::Relaxed) {
                        let _extra_decode_copy: Vec<u8> = std::hint::black_box(val.to_vec());
                    }
                    self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
                    let direct = allow_direct
                        && ((actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id != 0
                                && p2
                                    .turn_direct_queue
                                    .get(&actor_id)
                                    .and_then(VecDeque::front)
                                    .copied()
                                    .unwrap_or(false)));
                    if direct {
                        if let Some(fam) = self.family_handle(fh).map(|fe| fe.fam.clone()) {
                            let host_aid = if actor_id == 0 {
                                0
                            } else {
                                self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                            };
                            let new_cost = family_entry_cost(&fam, key.len(), val.len());
                            let prev_cost = self
                                .m
                                .family_charged
                                .lock()
                                .get(&fam.id)
                                .and_then(|b| b.get(key))
                                .copied()
                                .unwrap_or(0);
                            if new_cost > prev_cost && self.m.budget.reserve(&self.m, new_cost - prev_cost).is_err() {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                            if new_cost < prev_cost {
                                self.m.budget.release(&self.m, prev_cost - new_cost);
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
                    } else if let Some(fe) = self.family_handle(fh).cloned() {
                        let new_cost = family_entry_cost(&fe.fam, key.len(), val.len());
                        if self.m.budget.reserve(&self.m, new_cost).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        let kb = Bytes::from_slice(key);
                        let vb = Bytes::from_slice(val);
                        let m_rel = self.m.clone();
                        let sys = m_rel.sys.clone();
                        let mod_scope = m_rel.scope;
                        p2.touched_pending.insert(actor_id);
                        let pt = self.ensure_pending_turn(actor_id);
                        let bucket = pt.family_ops.entry(fe.fam.id).or_default();
                        if let Some(Some((_, prev))) = bucket.insert(kb, Some((vb, new_cost))) {
                            pt.staged_bytes -= prev;
                            m_rel.budget.release(&m_rel, prev);
                        }
                        pt.staged_bytes += new_cost;
                        sys.stage_family_put_raw(&mut pt.txn, fe.fam, mod_scope, key.to_vec(), val.to_vec());
                    }
                }
                OpRef::FamilyRemove { actor_id, fh, key } => {
                    self.m.boundary.family_abi_calls.fetch_add(1, Ordering::Relaxed);
                    let direct = allow_direct
                        && ((actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id != 0
                                && p2
                                    .turn_direct_queue
                                    .get(&actor_id)
                                    .and_then(VecDeque::front)
                                    .copied()
                                    .unwrap_or(false)));
                    if direct {
                        if let Some(fam) = self.family_handle(fh).map(|fe| fe.fam.clone()) {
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
                                self.m.budget.release(&self.m, prev_cost);
                            }
                            let _sg = if actor_id == 0 {
                                Some(funga_stroma_core::seam::enter_setup_scope(self.m.scope))
                            } else {
                                None
                            };
                            let _ = self.m.sys.family_remove_raw(&fam, host_aid, key);
                        }
                    } else if let Some(fam) = self.family_handle(fh).map(|fe| fe.fam.clone()) {
                        let kb = Bytes::from_slice(key);
                        let m_rel = self.m.clone();
                        let sys = m_rel.sys.clone();
                        let mod_scope = m_rel.scope;
                        p2.touched_pending.insert(actor_id);
                        let pt = self.ensure_pending_turn(actor_id);
                        let bucket = pt.family_ops.entry(fam.id).or_default();
                        if let Some(Some((_, prev))) = bucket.insert(kb, None) {
                            pt.staged_bytes -= prev;
                            m_rel.budget.release(&m_rel, prev);
                        }
                        sys.stage_family_remove(&mut pt.txn, fam, mod_scope, key.to_vec());
                    }
                }
                OpRef::Emit { actor_id, handle, val } => {
                    let direct = allow_direct
                        && ((actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id != 0
                                && p2
                                    .turn_direct_queue
                                    .get(&actor_id)
                                    .and_then(VecDeque::front)
                                    .copied()
                                    .unwrap_or(false)));
                    if let Some((core, ev_er)) = self.handle(handle).and_then(|hd| match &hd.erased {
                        Erased::Event(ev) => Some((hd.core.clone(), ev.clone())),
                        _ => None,
                    }) {
                        let pcharge = if !val.is_empty() && ev_er.subscriber_count() > 0 {
                            let n = val.len() as i64;
                            if self.m.budget.reserve(&self.m, n).is_ok() {
                                let m_rel = self.m.clone();
                                Some(EventPayloadCharge::new(n, move |rel| {
                                    m_rel.budget.release(&m_rel, rel);
                                }))
                            } else {
                                self.m.account.inc_refused();
                                return Err(BatchRefusal {
                                    err: CallError::OutOfMemory,
                                    affected_actor: default_actor,
                                });
                            }
                        } else {
                            None
                        };
                        if direct {
                            if batch_wg.is_some() {
                                deferred_direct.push(DeferredDirect::Emit {
                                    ev: ev_er,
                                    val,
                                    pcharge,
                                });
                            } else {
                                let _ = ev_er.emit_charged(val, None, pcharge);
                            }
                        } else {
                            let sender = self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id);
                            let mid = self.m.id;
                            let ev_c = ev_er;
                            let vb = Bytes::from_slice(val);
                            let label = core.label();
                            p2.touched_pending.insert(actor_id);
                            let pt = self.ensure_pending_turn(actor_id);
                            pt.txn.stage_send(
                                label,
                                sender,
                                mid,
                                Box::new(move || {
                                    let _ = ev_c.emit_charged(&vb, None, pcharge);
                                    Ok(())
                                }),
                            );
                        }
                    }
                }
                OpRef::Send { actor_id, handle, val } => {
                    let direct = allow_direct
                        && ((actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id != 0
                                && p2
                                    .turn_direct_queue
                                    .get(&actor_id)
                                    .and_then(VecDeque::front)
                                    .copied()
                                    .unwrap_or(false)));
                    if let Some((core, req)) = self.handle(handle).and_then(|hd| match &hd.erased {
                        Erased::Req(r) => Some((hd.core.clone(), r.clone())),
                        _ => None,
                    }) {
                        let env_charge = cost::ENVELOPE.saturating_add(val.len() as i64);
                        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
                        if actor_id == 0 {
                            let staged = req
                                .reserve_send(0, 0, self.m.id, Bytes::from_slice(val), None, None, env_charge)
                                .map_err(|e| BatchRefusal {
                                    err: e,
                                    affected_actor: default_actor,
                                })?;
                            let mid = self.m.id;
                            p2.touched_pending.insert(0);
                            let pt = self.ensure_pending_turn(0);
                            pt.txn
                                .stage_send_at(core, 0, mid, Box::new(move |rt| staged.commit(rt.now())));
                        } else {
                            let sender = self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id);
                            if let Some(ga) = self.actor_by_idx_mut(actor_id)
                                && let Some(win) = ga.declared_targets.get_mut(&handle)
                            {
                                win.used_this_entry = win.used_this_entry.saturating_add(1);
                            }
                            let _ag = funga_stroma_core::seam::enter_actor(sender);
                            let staged = req
                                .stage_from_place(sender, sender, self.m.id, val, None, None, env_charge)
                                .map_err(|e| BatchRefusal {
                                    err: e,
                                    affected_actor: default_actor,
                                })?;
                            if direct {
                                if batch_wg.is_some() {
                                    deferred_direct.push(DeferredDirect::SendStaged {
                                        staged,
                                        sender,
                                        label: core.label(),
                                    });
                                } else if let Err(err) = staged.commit(self.m.sys.rt.now()) {
                                    self.m
                                        .sys
                                        .record_commit_send_failure(sender, self.m.id, &core.label(), &err);
                                }
                            } else {
                                let mid = self.m.id;
                                p2.touched_pending.insert(actor_id);
                                let pt = self.ensure_pending_turn(actor_id);
                                pt.txn
                                    .stage_send_at(core, sender, mid, Box::new(move |rt| staged.commit(rt.now())));
                            }
                        }
                    }
                }
                OpRef::Reply { token, status, payload } => {
                    if token != 0 || (status != STATUS_OK && status != STATUS_ONEWAY_OK) {
                        let n = payload.len() as i64;
                        if n > 0 && self.m.budget.reserve(&self.m, n).is_err() {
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
                    if let Some(q) = p2.turn_direct_queue.get_mut(&actor_id) {
                        let _ = q.pop_front();
                    }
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
                OpRef::Call {
                    actor_id,
                    call_id,
                    handle,
                    limit,
                    req,
                } => {
                    if !self.outbound.contains_key(&call_id) {
                        p2.new_outbound.push(call_id);
                    }
                    self.m.boundary.calls_out.fetch_add(1, Ordering::Relaxed);
                    self.handle_async_call(actor_id, call_id, handle, limit, req);
                }
                OpRef::CancelCall { call_id } => {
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
                    self.handle_send_async(actor_id, call_id, target, msg);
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
                    if delay_ms < self.m.caps.min_timer_delay_ms {
                        self.m.account.inc_refused();
                        return Err(BatchRefusal {
                            err: CallError::Refused(Refusal::new(
                                "core/Now@1",
                                "timer",
                                RefusalReason::RateLimited,
                                format!(
                                    "named timer delay_ms {delay_ms} is below minimum {}",
                                    self.m.caps.min_timer_delay_ms
                                ),
                            )),
                            affected_actor: default_actor,
                        });
                    }
                    if let Some(hd) = self.handle(handle).cloned() {
                        let sender_actor = if actor_id == 0 {
                            0
                        } else {
                            self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                        };
                        let charge = cost::TIMER
                            .saturating_add(timer_key.len() as i64)
                            .saturating_add(msg.len() as i64);
                        if self.m.budget.reserve(&self.m, charge).is_err() {
                            self.m.account.inc_refused();
                            return Err(BatchRefusal {
                                err: CallError::OutOfMemory,
                                affected_actor: default_actor,
                            });
                        }
                        let is_direct_turn = actor_id != 0
                            && p2
                                .turn_direct_queue
                                .get(&actor_id)
                                .and_then(VecDeque::front)
                                .copied()
                                .unwrap_or(false);
                        let timer_direct = allow_direct
                            && ((!staged && ctx != EntryContext::Init && !self.in_init)
                                || (actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                                || is_direct_turn);
                        if timer_direct {
                            let deadline = self.m.sys.rt.now().add(Duration::from_millis(delay_ms));
                            if let Err(err) = self.m.arm_host_named_timer(
                                timer_key.to_string(),
                                deadline,
                                hd.core,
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
                            let pt = self.ensure_pending_turn(actor_id);
                            pt.named_timer_ops.push(PendingNamedTimerOp::Arm {
                                key: timer_key.to_string(),
                                delay_ms,
                                target_core: hd.core,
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
                    let is_direct_turn = actor_id != 0
                        && p2
                            .turn_direct_queue
                            .get(&actor_id)
                            .and_then(VecDeque::front)
                            .copied()
                            .unwrap_or(false);
                    let timer_direct = allow_direct
                        && ((!staged && ctx != EntryContext::Init && !self.in_init)
                            || (actor_id == 0 && ctx != EntryContext::Init && !self.in_init)
                            || is_direct_turn);
                    if timer_direct {
                        let _ = self.m.cancel_host_named_timer(timer_key);
                    } else {
                        p2.touched_pending.insert(actor_id);
                        let pt = self.ensure_pending_turn(actor_id);
                        pt.named_timer_ops.push(PendingNamedTimerOp::Cancel {
                            key: timer_key.to_string(),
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
                    let clamped = if reason.len() <= MAX_LOG_LEN {
                        reason
                    } else {
                        let mut end = MAX_LOG_LEN;
                        while end > 0 && !reason.is_char_boundary(end) {
                            end -= 1;
                        }
                        reason.get(..end).unwrap_or("")
                    };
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
                            &hd.core.kind,
                            self.m.name.to_string(),
                        );
                    }
                    if self.m.caps.trust_guest_telemetry {
                        if let Some(hd) = self.handle(handle)
                            && let Erased::Req(req) = &hd.erased
                        {
                            for _ in 0..count.min(64) {
                                req.note_refused_full();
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
                OpRef::NoteClockUsed { count } => {
                    let now_ns = self.m.sys.rt.now().0;
                    for _ in 0..count.min(64) {
                        let _ = self.m.grants.check_clock_for_entry(&self.m.name, now_ns);
                    }
                }
            }
        }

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
                    DeferredDirect::SendStaged { staged, sender, label } => {
                        if let Err(err) = staged.commit(self.m.sys.rt.now()) {
                            self.m.sys.record_commit_send_failure(sender, self.m.id, &label, &err);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn ensure_pending_turn(&mut self, actor_id: u32) -> &mut PendingTurn {
        let (host_aid, is_group) = self
            .actor_by_idx(actor_id)
            .map(|ga| (ga.rec.id, matches!(ga.trig, Trig::Group { .. })))
            .unwrap_or((0, false));
        let m = self.m.clone();
        self.pending_turns.entry(actor_id).or_insert_with(|| {
            let _ = m.budget.reserve(&m, cost::ENVELOPE);
            PendingTurn {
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
            }
        })
    }

    fn handle_async_call(
        &mut self,
        actor_id: u32,
        call_id: u64,
        handle: u32,
        limit: Option<funga_stroma::v2_wire::CallLimit>,
        req_bytes: &[u8],
    ) {
        let owner = (actor_id != 0).then_some(actor_id);
        let _ = self.try_rebind_handle(handle);
        let Some(hd) = self.handle(handle).cloned() else {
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
        if !hd.own {
            let now_ns = self.m.sys.rt.now().0;
            if let Err(mut r) = self
                .m
                .grants
                .allowed_key_ns(&self.m.name, &hd.kind, &hd.core.key, Dir::Call, now_ns)
            {
                self.m
                    .sys
                    .enrich_refusal_with_exports(&self.m.name, &mut r, &hd.kind, Some(&hd.core.key));
                self.m.record_perm_refusal(&r);
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                r.target = hd.declared_kind.clone();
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
        }
        let sender_actor = owner
            .and_then(|aid| self.actor_by_idx(aid).map(|ga| ga.rec.id))
            .unwrap_or(0);
        if let Some(err) = self.m.sys.call_target_error(&hd.core, sender_actor) {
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
        let Erased::Req(req_er) = &hd.erased else {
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
                    let dl = now.add(Duration::from_millis(l.ms));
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
                        target_kind: hd.kind,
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
                        .insert(hd.core.kind.to_string());
                }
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
    fn handle_send_async(&mut self, actor_id: u32, call_id: u64, target: SendAsyncTargetRef<'_>, msg: &[u8]) {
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
        let resolved_core: Result<(Arc<SlotCore>, String, bool), CallError> = match target {
            SendAsyncTargetRef::Handle(wid) => {
                let _ = self.try_rebind_handle(wid);
                match self.handle(wid) {
                    Some(hd) => Ok((hd.core.clone(), hd.declared_kind.clone(), hd.own)),
                    None => Err(CallError::InvalidHandle),
                }
            }
            SendAsyncTargetRef::FamilyKey { fh, kind, key } => {
                let (eff_kind, ns, declared, own) = match self.family_handle(fh) {
                    Some(fe) => (
                        fe.fam.kind.to_string(),
                        fe.fam.ns.clone(),
                        fe.declared_kind.clone(),
                        fe.own,
                    ),
                    None => {
                        let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                        let ek = self.m.resolve_imported_kind(&rk);
                        let own = ek.split_once('/').is_some_and(|(p, _)| p == self.m.name);
                        (ek, Vec::new(), rk, own)
                    }
                };
                match self.m.sys.lookup_ns(&eff_kind, &ns, key).filter(|c| !c.is_gone()) {
                    Some(c) => {
                        let is_own = own || (c.module() == Some(self.m.id) && !c.placeholder.load(Ordering::SeqCst));
                        Ok((c, declared, is_own))
                    }
                    None => Err(CallError::Gone(format!(
                        "keyed message target `{declared}` has no live listener for this key"
                    ))),
                }
            }
            SendAsyncTargetRef::DynamicSlot { kind, key } => {
                let rk = crate::decl::resolve_kind_for_module(kind, &self.m.name);
                let eff_kind = self.m.resolve_imported_kind(&rk);
                let own = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                    && !crate::module::RESERVED_SHARED_PREFIXES
                        .iter()
                        .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
                if !own {
                    let covered = {
                        let decl = self.m.decl.read();
                        decl.derived_needs()
                            .iter()
                            .any(|n| n.covers_kind(&rk) && n.dir() == "call")
                    };
                    if !covered {
                        let r = Refusal::new(
                            rk.clone(),
                            "call",
                            RefusalReason::NoGrant,
                            format!("dynamic send target `{rk}` is not covered by any declared need or pattern"),
                        );
                        self.m.record_perm_refusal(&r);
                        self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                        reply_err(self, CallError::Refused(r));
                        return;
                    }
                }
                match self.m.sys.lookup(&eff_kind, key).filter(|c| !c.is_gone()) {
                    Some(c) => {
                        let is_own = own || (c.module() == Some(self.m.id) && !c.placeholder.load(Ordering::SeqCst));
                        Ok((c, rk, is_own))
                    }
                    None => Err(CallError::Gone(format!("dynamic send target `{rk}` not found"))),
                }
            }
        };

        let (core, declared_kind, own) = match resolved_core {
            Ok(t) => t,
            Err(e) => {
                reply_err(self, e);
                return;
            }
        };

        if !own {
            let now_ns = self.m.sys.rt.now().0;
            if let Err(mut r) = self
                .m
                .grants
                .allowed_key_ns(&self.m.name, &core.kind, &core.key, Dir::Call, now_ns)
            {
                self.m
                    .sys
                    .enrich_refusal_with_exports(&self.m.name, &mut r, &core.kind, Some(&core.key));
                self.m.record_perm_refusal(&r);
                self.m.health.face_denials.fetch_add(1, Ordering::Relaxed);
                r.target = declared_kind;
                reply_err(self, CallError::Refused(r));
                return;
            }
        }
        let sender_actor = owner
            .and_then(|aid| self.actor_by_idx(aid).map(|ga| ga.rec.id))
            .unwrap_or(0);
        if let Some(err) = self.m.sys.call_target_error(&core, sender_actor) {
            reply_err(self, err);
            return;
        }
        let Some(Erased::Req(req)) = self.m.sys.erased(&core) else {
            reply_err(self, CallError::InvalidHandle);
            return;
        };
        let env_charge = cost::ENVELOPE.saturating_add(msg.len() as i64);
        if self.m.budget.check(&self.m, env_charge).is_err() {
            self.m.account.inc_refused();
            reply_err(self, CallError::OutOfMemory);
            return;
        }
        let _ag = funga_stroma_core::seam::enter_actor(sender_actor);
        let _mg = funga_stroma_core::seam::enter_sender_mod_name(Some(self.m.name_arc.clone()));
        // If `target` is a declared `To<M>` handle on `actor_id` with an unused active-turn
        // reserved place, release one reserved place first so `to.send_async` can use the actor's
        // full 25% share.
        let consumed_declared_place = if actor_id != 0
            && let SendAsyncTargetRef::Handle(wid) = target
        {
            if let Some(ga) = self.actor_by_idx_mut(actor_id)
                && let Some(win) = ga.declared_targets.get_mut(&wid)
                && win.active_reserved > win.used_this_entry
            {
                win.active_reserved -= 1;
                true
            } else {
                false
            }
        } else {
            false
        };
        if consumed_declared_place {
            req.release_places(sender_actor, 1);
        }
        match req.reserve_send(
            sender_actor,
            sender_actor,
            self.m.id,
            Bytes::from_slice(msg),
            None,
            None,
            env_charge,
        ) {
            Ok(staged) => {
                let mid = self.m.id;
                let pt = self.ensure_pending_turn(actor_id);
                pt.txn
                    .stage_send_at(core, sender_actor, mid, Box::new(move |rt| staged.commit(rt.now())));
                self.insert_immediate_reply(
                    call_id,
                    owner,
                    AsyncReply::Call {
                        call_id,
                        status: REPLY_STATUS_ONEWAY_OK,
                        payload: Vec::new(),
                    },
                );
            }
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

    fn handle_sleep_op(&mut self, actor_id: u32, call_id: u64, ms: u64, flags: u8) {
        let owner = (actor_id != 0).then_some(actor_id);
        let periodic = (flags & SLEEP_FLAG_PERIODIC) != 0;
        let has_guest_staged = (flags & SLEEP_FLAG_HAS_STAGED) != 0;
        let class = if periodic {
            TimerClass::Periodic
        } else {
            TimerClass::OneShot
        };
        if let Err(e) = self.check_service_live("core/Now@1") {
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
                *self.m.health.last_error.lock() = Some(msg.clone());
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
        if let Err(e) = self.check_service_live("core/RandomBytes@1") {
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
                    if hd.own {
                        self.m.sys.remove_slot(&hd.core, "slot removed by module");
                        if let Some(sc) = self.inst_slot_charged.remove(&hd.core.id) {
                            self.m.budget.release(&self.m, sc);
                        }
                        if let Some(sc) = self.m.slot_charged.lock().remove(&hd.core.id) {
                            self.m.budget.release(&self.m, sc);
                        }
                        if let Some(pc) = self.m.published_charged.lock().remove(&hd.core.id) {
                            self.m.budget.release(&self.m, pc);
                        }
                    }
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
                if !hd.own {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "handle does not own state slot",
                    )));
                }
                let _sg = funga_stroma_core::seam::enter_setup_scope(self.m.scope);
                self.m.sys.check_state_init(&hd.core)?;
                let Erased::State(st_er) = &hd.erased else {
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
                let prev = self
                    .m
                    .published_charged
                    .lock()
                    .insert(hd.core.id, new_cost)
                    .unwrap_or(0);
                if prev > 0 {
                    self.m.budget.release(&self.m, prev);
                }
                let seeded = st_er.init_once(&val).map_err(|e| CallError::Decode(e.0))?;
                if matches!(hd.core.status(), Status::Empty | Status::Starting) {
                    hd.core.set_status(Status::Ready);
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
                if !hd.own {
                    return Err(CallError::Refused(Refusal::new(
                        &hd.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "handle does not own state slot",
                    )));
                }
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                self.m.sys.check_state_writer(&hd.core, host_aid)?;
                let Erased::State(st_er) = &hd.erased else {
                    return Err(CallError::InvalidHandle);
                };
                let new_cost = cost::STATE_VALUE.saturating_add(val.len() as i64);
                let prev = self.m.published_charged.lock().get(&hd.core.id).copied().unwrap_or(0);
                if new_cost > prev && self.m.budget.reserve(&self.m, new_cost - prev).is_err() {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                if new_cost < prev {
                    self.m.budget.release(&self.m, prev - new_cost);
                }
                self.m.published_charged.lock().insert(hd.core.id, new_cost);
                if let Ok(false) = st_er.publish_if_changed(&val, None) {
                    self.m.sys.record_noop_publish(&hd.core);
                }
                if matches!(hd.core.status(), Status::Empty | Status::Starting) {
                    hd.core.set_status(Status::Ready);
                }
                Ok(RawProbeResp::Unit)
            }
            RawProbeReq::ReadSlot { raw } => {
                let wid = self.check_raw_handle(raw)?;
                self.check_handle(wid, Dir::Read).map_err(CallError::Refused)?;
                let Some(hd) = self.handle(wid) else {
                    return Err(CallError::InvalidHandle);
                };
                if hd.core.is_gone() {
                    return Err(CallError::Gone("slot removed".into()));
                }
                let bytes = match (&hd.conn, &hd.erased) {
                    (Some(c), _) => c.latest().map(|(_, b)| b.to_vec()),
                    (None, Erased::State(s)) => s.latest().map(|(_, b)| b.to_vec()),
                    _ => return Err(CallError::InvalidHandle),
                };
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
                self.check_handle(wid, Dir::Call).map_err(CallError::Refused)?;
                let Some(hd) = self.handle(wid).cloned() else {
                    return Err(CallError::InvalidHandle);
                };
                let sender_actor = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                if let Some(err) = self.m.sys.call_target_error(&hd.core, sender_actor) {
                    return Err(err);
                }
                if hd.core.is_gone() || (hd.core.shape == "request" && hd.core.producer.lock().is_none()) {
                    let hint = self
                        .m
                        .sys
                        .existing_exports_hint_for_module(Some(&self.m.name), &hd.kind, "call")
                        .map(|h| format!(" ({h})"))
                        .unwrap_or_default();
                    return Err(CallError::Gone(format!(
                        "target `{}` has no live listener{hint}",
                        hd.declared_kind
                    )));
                }
                let Erased::Req(req_er) = &hd.erased else {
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
                if !fe.own {
                    let now_ns = self.m.sys.rt.now().0;
                    if let Err(mut r) = self
                        .m
                        .grants
                        .allowed_key_ns(&self.m.name, &fe.fam.kind, &key, dir, now_ns)
                    {
                        self.m.record_perm_refusal(&r);
                        r.target = fe.declared_kind;
                        return Err(CallError::Refused(r));
                    }
                }
                if let Some(existing) = self.m.sys.lookup_ns(&fe.fam.kind, &fe.fam.ns, &key)
                    && existing.visibility() == Visibility::Private
                    && existing.module() != Some(self.m.id)
                {
                    return Err(CallError::Refused(Refusal::new(
                        &fe.declared_kind,
                        dir.name(),
                        RefusalReason::PrivateSlot,
                        "cannot open another module's private slot via family handle",
                    )));
                }
                let (wid, g) = self.alloc_probe_handle_wid();
                // Opening a member slot through a family handle never grants `StateSlot` ownership,
                // so `own` is forced to `false`.
                if let Err(e) = self.open_slot_live(SlotOpenArgs {
                    handle: wid,
                    declared_kind: &fe.fam.kind,
                    shape,
                    ns: &fe.fam.ns,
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
                    hd.own = false;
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
                if !fe.writable {
                    return Err(CallError::Refused(Refusal::new(
                        &fe.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "family handle is read-only",
                    )));
                }
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                self.m.sys.family_put_raw_slice(&fe.fam, host_aid, &key, &val)?;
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
                if !fe.writable {
                    return Err(CallError::Refused(Refusal::new(
                        &fe.declared_kind,
                        "publish",
                        RefusalReason::NotOwner,
                        "family handle is read-only",
                    )));
                }
                let host_aid = if actor_id == 0 {
                    0
                } else {
                    self.actor_by_idx(actor_id).map_or(0, |ga| ga.rec.id)
                };
                let removed = self.m.sys.family_remove_raw(&fe.fam, host_aid, &key)?;
                Ok(RawProbeResp::Bool(removed))
            }
            RawProbeReq::FamilyKeysUnscoped { kind } => {
                if kind.is_empty() || kind.len() > MAX_KIND_LEN {
                    self.m.account.inc_refused();
                    return Err(CallError::OutOfMemory);
                }
                let resolved_declared = crate::decl::resolve_kind_for_module(&kind, &self.m.name);
                let eff_kind = self.m.resolve_imported_kind(&resolved_declared);
                let is_own = eff_kind.split_once('/').is_some_and(|(p, _)| p == self.m.name)
                    && !crate::module::RESERVED_SHARED_PREFIXES
                        .iter()
                        .any(|&rp| eff_kind.starts_with(&format!("{rp}/")));
                if !is_own && let Err(mut r) = self.m.grants.check_any_key_grant(&self.m.name, &eff_kind, &[Dir::Read])
                {
                    self.m.record_perm_refusal(&r);
                    r.target = resolved_declared;
                    return Err(CallError::Refused(r));
                }
                let Some(fam) = self.m.sys.lookup_family_scoped(&eff_kind, &[]) else {
                    return Ok(RawProbeResp::Keys(Vec::new()));
                };
                let idx = fam.keys.lock();
                let mut out = Vec::new();
                for (kb, core) in idx.iter() {
                    if core.is_gone() {
                        continue;
                    }
                    if core.visibility() == Visibility::Private && core.module() != Some(self.m.id) {
                        continue;
                    }
                    if is_own || self.m.grants.is_granted_key(&self.m.name, &eff_kind, kb, Dir::Read) {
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
        self.0.m.ctl.kill.load(Ordering::SeqCst)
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
