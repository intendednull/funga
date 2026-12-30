//! Zero-import / zero-`i64` WASM guest runtime backend (`#[cfg(all(target_arch = "wasm32", not(feature = "host")))]`)
//! for this module interface.
//!
//! Invariants enforced on every guest entry:
//! 1. Zero WASM imports and no `i64` in any export:
//!    The only host-called exports are `stroma2_alloc`, `stroma2_in_ptr`, `stroma2_enter`, `stroma2_out_ptr`,
//!    `stroma2_panic_ptr`, and `stroma2_panic_len` (all `i32`-only), plus optional load-time symbol
//!    `stroma2_uses_plain_clock() -> i32` linked only when plain `now_ns()`/`wall_now_ns()` is called.
//! 2. Single-encode streaming `Outbox`:
//!    `StateSlot::publish`, `FamilySlot::put`, `FamilySlot::remove`, `LogSlot::append`, `Emit::emit`,
//!    and `To::try_send` encode directly into reusable `OUTBOX` with `0` guest heap allocations per warm write.
//! 3. No own-family copy:
//!    `FAMILIES` stores metadata only (`0` family row payloads cached in guest linear memory).
//! 4. Active-turn send-place enforcement:
//!    Sync `To::try_send` succeeds iff the target is declared on the running actor and `places_left > 0`;
//!    undeclared targets fail immediately with `RefusalReason::UndeclaredSendTarget`, and exhausted
//!    targets fail immediately with `CallError::Full` (counted via `OP_NOTE_SEND_FULL`).
//! 5. Stop-before-reclaim and generation-tagged dense IDs:
//!    Stopping an actor cancels and drops all suspended async tasks and queued work before reclaiming
//!    runner storage; recycled slot/family/actor indices bump a 31-bit generation counter so stale
//!    handles fail with `CallError::InvalidHandle`.

use crate::codec::{
    CallError, Codec, DecodeError, EventKind, Key, KeyType, Kind, Refusal, RefusalReason, RequestKind, SortEncode,
    StateData, StateKind, Status, shape_id,
};
use crate::decl::{FamilyRangeQuery, SPAWN_MODE_FAMILY, SPAWN_MODE_GROUP, SPAWN_MODE_MULTI_WATCH, SPAWN_MODE_SINGLE};
use crate::handler::{BoxFuture, GroupState, Handler, PairGroupState};
use crate::handles::{
    ActorRef, AskFut, Emit, EventRead, FamFut, FamilyDelta, FamilyRangeResult, FamilyRead, FamilySlot,
    GrantedInstancesHandle, PluginHandle, Read, SendFut, StateSlot, To, ToFamily, WindowHandle,
};
use crate::params::{Ctx, HandlerErr, NoStaged, ParamMeta, Ret, RetOutcome, RunInput, StagedLookup};
use crate::pass::{PassMode, PassNodeMeta, PassTopology};
use crate::plugin::{ErasedGroupMember, Plugin, Setup, SetupError};
use crate::v2_wire::{
    AsyncReply, DeliverRepliesEntry, DepSpecV2, ENTER_ERR_DECODE, ENTER_ERR_RUNTIME, ENTER_ERR_SETUP, Entry, EntryBody,
    EntryHeader, FAM_FLAG_DYNAMIC_INSTANCE, FAM_FLAG_MSG, FAM_FLAG_OPTIONAL, FAM_FLAG_WRITABLE, FamilyReadReplyBody,
    InitEntry, MAX_RETAINED_WIRE_CAP, OPEN_FLAG_DECLARE, OPEN_FLAG_DYNAMIC_INSTANCE, OPEN_FLAG_OPTIONAL,
    OPEN_FLAG_PRIVATE, OpenSlotOp, OutSpecV2, OutboxWriter, REPLY_STATUS_CALL_ERR, REPLY_STATUS_OK,
    REPLY_STATUS_ONEWAY_OK, REPLY_STATUS_TEXT_ERR, RUN_TAG_BATCH_EVENT, RUN_TAG_BATCH_MSG, RUN_TAG_ONEWAY,
    RUN_TAG_WATCH, RUN_TAG_WATCH_REVOKED, RawKeyRange, RegisterWindowOp, RunActorEntry, SHAPE_EVENT, SHAPE_FAMILY,
    SHAPE_REQUEST, SHAPE_STATE, SLEEP_FLAG_HAS_STAGED, SLEEP_FLAG_PERIODIC, SeededFamilyEntry, SeededPatternEntry,
    SlotUpdate, SpawnSpecV2, TriggerSpecV2, WINDOW_MODE_TAIL, WireBatchItem, WireBudget,
};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::time::Duration;

const MANAGED_FAMILY_NS_TAG: u8 = 0xFD;
const SCOPED_MSG_NS_TAG: u8 = 0xFC;

fn managed_family_ns(scope: &[u8]) -> Vec<u8> {
    let mut ns = Vec::with_capacity(1 + scope.len());
    ns.push(MANAGED_FAMILY_NS_TAG);
    ns.extend_from_slice(scope);
    ns
}

fn scoped_msg_ns(scope: &[u8]) -> Vec<u8> {
    let mut ns = Vec::with_capacity(1 + scope.len());
    ns.push(SCOPED_MSG_NS_TAG);
    ns.extend_from_slice(scope);
    ns
}

#[inline]
fn pack_raw(wire_id: u32, generation: u32) -> u64 {
    if wire_id == 0 {
        return 0;
    }
    let g = (generation & 0x7FFF_FFFF).max(1);
    ((g as u64) << 32) | (wire_id as u64)
}

#[inline]
pub(crate) fn unpack_raw(raw: u64) -> (u32, u32) {
    (raw as u32, (raw >> 32) as u32)
}

#[inline]
fn next_gen(cur: u32) -> u32 {
    let n = cur.wrapping_add(1) & 0x7FFF_FFFF;
    if n == 0 { 1 } else { n }
}

fn set_panic_message(msg: &str) {
    PANIC_BUF.with(|b| {
        let mut buf = b.borrow_mut();
        buf.clear();
        buf.extend_from_slice(msg.as_bytes());
    });
}

fn trap_guest_with_msg(msg: &str) -> ! {
    set_panic_message(msg);
    core::arch::wasm32::unreachable()
}

fn ensure_panic_hook() {
    PANIC_HOOK_SET.with(|set| {
        if !set.get() {
            set.set(true);
            std::panic::set_hook(Box::new(|info| {
                set_panic_message(&info.to_string());
            }));
        }
    });
}

// Guest tables

struct GuestSlotEntry {
    kind: String,
    own: bool,
    status: Status,
    revoked: bool,
    version: u64,
    has_value: bool,
    committed_bytes: Vec<u8>,
    staged_bytes: Vec<u8>,
    has_staged: bool,
    prev_has_value: bool,
    producer_claimed: bool,
    owner_actor: u32,
}

struct GuestSlotCell {
    generation: u32,
    entry: Option<GuestSlotEntry>,
}

/// Zero-row-cache guest family descriptor (`0` family entries stored in guest RAM).
struct GuestFamilyEntry {
    kind: String,
    ns: Vec<u8>,
    writable: bool,
    granted: bool,
    producer_claimed: bool,
    owner_actor: u32,
}

struct GuestFamilyCell {
    generation: u32,
    entry: Option<GuestFamilyEntry>,
}

#[derive(Clone)]
pub(crate) struct GuestWindowData {
    pub granted: bool,
    pub total_len: u32,
    pub change_seq: u64,
    pub rows: Arc<Vec<(Vec<u8>, Vec<u8>)>>,
}

impl Default for GuestWindowData {
    fn default() -> Self {
        Self {
            granted: true,
            total_len: 0,
            change_seq: 0,
            rows: Arc::new(Vec::new()),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct GuestPatternData {
    pub instances: Arc<Vec<String>>,
}

struct InternEntry {
    kind: std::borrow::Cow<'static, str>,
    shape: u8,
    ns: Vec<u8>,
    key_bytes: Vec<u8>,
    fp: u64,
    raw: u64,
    family: Option<u32>,
}

type GuestEntryFn = fn(&mut Setup) -> Result<(), SetupError>;
type GuestInternKey = (std::borrow::Cow<'static, str>, u8, Vec<u8>, Vec<u8>);
type TurnLogUndoEntry = ((u32, &'static str), Option<u64>);
type BatchSendersVec = Vec<(Option<Arc<str>>, u64)>;

struct CollectedActorSpecs {
    is_batch: bool,
    triggers: Vec<TriggerSpecV2>,
    deps: Vec<DepSpecV2>,
    outs: Vec<OutSpecV2>,
    windows: Vec<(u32, bool)>,
    patterns: Vec<(u32, bool)>,
    declared_targets: BTreeSet<u32>,
    writable_fams: Vec<(u64, &'static str)>,
    slot_watch_links: Vec<(u32, u32)>,
}

struct StagedTurnSave {
    outbox_cp: (usize, u32),
    dirty_slots_start: usize,
    log_seq_undo: Vec<((u32, &'static str), Option<u64>)>,
    timer_undo: Vec<(String, bool)>,
    host_charged_before: u64,
}

thread_local! {
    static PANIC_HOOK_SET: Cell<bool> = const { Cell::new(false) };
    static INGRESS_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static OUTBOX: RefCell<OutboxWriter> = const { RefCell::new(OutboxWriter::new()) };
    static PANIC_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };

    static MOD_NAME: RefCell<String> = const { RefCell::new(String::new()) };
    static WAS_RESTARTED: Cell<bool> = const { Cell::new(false) };
    static CUR_CLOCK: Cell<Option<(u64, i64)>> = const { Cell::new(None) };
    static CLOCK_REFUSAL: Cell<RefusalReason> = const { Cell::new(RefusalReason::NoGrant) };
    static WIRE_BUDGET: Cell<WireBudget> = Cell::new(WireBudget::default());
    static INITIAL_WASM_MEM_BYTES: Cell<u64> = const { Cell::new(0) };
    static TURN_HOST_CHARGED: Cell<u64> = const { Cell::new(0) };
    static BUDGET_REFUSALS_THIS_TURN: Cell<u32> = const { Cell::new(0) };
    static LOG_LINES_REM: Cell<u32> = const { Cell::new(u32::MAX) };
    static LOG_BYTES_REM: Cell<u64> = const { Cell::new(u64::MAX) };
    static LOG_DROPPED_THIS_TURN: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    static CLOCK_USED_THIS_TURN: Cell<bool> = const { Cell::new(false) };
    static IN_SETUP: Cell<bool> = const { Cell::new(false) };

    static GRANTED_OPT_EXPORTS: RefCell<Vec<(String, bool, Vec<u8>)>> = const { RefCell::new(Vec::new()) };
    static UNGRANTED_OPT_NEEDS: RefCell<Vec<(String, bool, Vec<u8>)>> = const { RefCell::new(Vec::new()) };
    static SEEDED_STATES_INIT: RefCell<Vec<crate::v2_wire::SeededSlot>> = const { RefCell::new(Vec::new()) };
    static SEEDED_FAMILIES_INIT: RefCell<Vec<SeededFamilyEntry>> = const { RefCell::new(Vec::new()) };
    static INITIAL_PATTERNS_INIT: RefCell<Vec<SeededPatternEntry>> = const { RefCell::new(Vec::new()) };

    static SLOTS: RefCell<Vec<GuestSlotCell>> = const { RefCell::new(Vec::new()) };
    static FREE_SLOTS: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
    static DIRTY_STAGED_SLOTS: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
    /// Watchers inside guest runners `(slot_wire_id -> Vec<(actor_id, dep_idx)>)` so `SlotUpdate` delivers directly.
    static SLOT_WATCHERS: RefCell<HashMap<u32, Vec<(u32, u32)>>> = RefCell::new(HashMap::new());

    static FAMILIES: RefCell<Vec<GuestFamilyCell>> = const { RefCell::new(Vec::new()) };
    static FREE_FAMILIES: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };

    static WINDOWS: RefCell<Vec<GuestWindowData>> = const { RefCell::new(Vec::new()) };
    static PATTERNS: RefCell<Vec<GuestPatternData>> = const { RefCell::new(Vec::new()) };

    /// Active-turn send places (`slot_wire_id -> places_left`) populated from `EntryHeader.send_places`.
    static SEND_PLACES: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
    static REFUSED_FULL_COUNTS: RefCell<Vec<(u32, u32)>> = const { RefCell::new(Vec::new()) };
    /// Per-actor declared send targets (`actor_wire_id -> sorted Vec<slot_wire_id>`).
    static ACTOR_DECLARED_TARGETS: RefCell<HashMap<u32, BTreeSet<u32>>> = RefCell::new(HashMap::new());

    static NEXT_ACTOR_ID: Cell<u32> = const { Cell::new(1) };
    static NEXT_CALL_ID: Cell<u64> = const { Cell::new(1) };

    static ACTORS: RefCell<HashMap<u32, Box<dyn Runner>>> = RefCell::new(HashMap::new());
    static TASKS: RefCell<Vec<Option<TaskEntry>>> = const { RefCell::new(Vec::new()) };
    static FREE_TASKS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    static READY: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    static REPLIES: RefCell<HashMap<u64, AsyncReply>> = RefCell::new(HashMap::new());
    static WAITERS: RefCell<HashMap<u64, Waker>> = RefCell::new(HashMap::new());

    static CUR_ACTOR: Cell<u32> = const { Cell::new(0) };
    static SELF_STOPPING: Cell<Option<u32>> = const { Cell::new(None) };
    static GUEST_PASS: RefCell<GuestPassEngine> = RefCell::new(GuestPassEngine::default());
    static ENTRY_FN: RefCell<Option<GuestEntryFn>> = const { RefCell::new(None) };
    static STOP_FN: RefCell<Option<fn()>> = const { RefCell::new(None) };
    static ROOT_HANDLE: RefCell<Option<PluginHandle>> = const { RefCell::new(None) };

    static HANDLE_INTERN: RefCell<Vec<InternEntry>> = const { RefCell::new(Vec::new()) };
    static HANDLE_INTERN_IDX: RefCell<BTreeMap<(GuestInternKey, Option<u32>), u32>> = const { RefCell::new(BTreeMap::new()) };
    static LAZY_OPENED: RefCell<BTreeMap<GuestInternKey, u64>> = const { RefCell::new(BTreeMap::new()) };

    static LOG_SEQ: RefCell<HashMap<(u32, &'static str), u64>> = RefCell::new(HashMap::new());
    static TURN_LOG_UNDO: RefCell<Vec<TurnLogUndoEntry>> = const { RefCell::new(Vec::new()) };
    static ARMED_NAMED_TIMERS: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
    static TURN_TIMER_UNDO: RefCell<Vec<(String, bool)>> = const { RefCell::new(Vec::new()) };
    static STAGED_TASKS_BY_ACTOR: RefCell<HashMap<u32, Vec<TaskEntry>>> = RefCell::new(HashMap::new());
    static ACTOR_TIMER_OPS: RefCell<HashMap<u32, usize>> = RefCell::new(HashMap::new());

    static ACTOR_SCOPE: RefCell<HashMap<u32, String>> = RefCell::new(HashMap::new());
    static SETUP_SCOPE: RefCell<Option<String>> = const { RefCell::new(None) };
    static CUR_NODE_SCOPE: RefCell<Option<String>> = const { RefCell::new(None) };
    static IN_STROMA_RUN: Cell<bool> = const { Cell::new(false) };
    static IN_POLL_TASKS: Cell<bool> = const { Cell::new(false) };
    static LIVE_BG_ACTORS: RefCell<BTreeSet<u32>> = const { RefCell::new(BTreeSet::new()) };
    static IN_BG_TASK: Cell<bool> = const { Cell::new(false) };
}

// Budget and slot table helpers

#[inline]
fn try_charge_turn_budget(host_cost: u64, outbox_extra: usize) -> Result<(), CallError> {
    let budget = WIRE_BUDGET.with(Cell::get);
    if budget.remaining_bytes == u64::MAX {
        return Ok(());
    }
    let cur_mem_bytes = (core::arch::wasm32::memory_size(0) as u64).saturating_mul(65_536);
    let init_mem = INITIAL_WASM_MEM_BYTES.with(Cell::get);
    let grown = cur_mem_bytes.saturating_sub(init_mem);
    let (cur_len, cur_cap) = OUTBOX.with(|o| {
        let ob = o.borrow();
        (ob.checkpoint().0, ob.capacity())
    });
    let needed = cur_len.saturating_add(outbox_extra);
    let projected_outbox_grow = if outbox_extra > 0 && needed > cur_cap && needed > 8192 {
        (needed.next_power_of_two() as u64).saturating_sub(cur_cap as u64)
    } else if cur_cap >= 524_288 && cur_cap.saturating_sub(needed) < 196_608 {
        // Guard against `Vec` doubling (`cur_cap -> 2 * cur_cap` = `3 * cur_cap` transient heap
        // bytes) exceeding a strict WASM `limits.max` cap.
        ((cur_cap as u64).saturating_mul(3)) / 2
    } else {
        0
    };
    let prev = TURN_HOST_CHARGED.with(Cell::get);
    let next_charged = prev.saturating_add(host_cost);
    let total_needed = next_charged.saturating_add(grown).saturating_add(projected_outbox_grow);
    if total_needed > budget.remaining_bytes {
        BUDGET_REFUSALS_THIS_TURN.with(|c| c.set(c.get().saturating_add(1)));
        return Err(CallError::OutOfMemory);
    }
    TURN_HOST_CHARGED.with(|c| c.set(next_charged));
    Ok(())
}

fn begin_turn_save() -> StagedTurnSave {
    let outbox_cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let dirty_slots_start = DIRTY_STAGED_SLOTS.with(|d| d.borrow().len());
    let log_seq_undo = TURN_LOG_UNDO.with(|u| std::mem::take(&mut *u.borrow_mut()));
    let timer_undo = TURN_TIMER_UNDO.with(|u| std::mem::take(&mut *u.borrow_mut()));
    let host_charged_before = TURN_HOST_CHARGED.with(Cell::get);
    StagedTurnSave {
        outbox_cp,
        dirty_slots_start,
        log_seq_undo,
        timer_undo,
        host_charged_before,
    }
}

fn commit_turn_save(save: StagedTurnSave) {
    DIRTY_STAGED_SLOTS.with(|d| {
        let mut dirty = d.borrow_mut();
        SLOTS.with(|s| {
            let mut slots = s.borrow_mut();
            while dirty.len() > save.dirty_slots_start {
                if let Some(wid) = dirty.pop()
                    && let Some(cell) = slots.get_mut(wid as usize)
                    && let Some(entry) = cell.entry.as_mut()
                    && entry.has_staged
                {
                    std::mem::swap(&mut entry.committed_bytes, &mut entry.staged_bytes);
                    entry.has_staged = false;
                    entry.has_value = true;
                }
            }
        });
    });
    TURN_LOG_UNDO.with(|u| *u.borrow_mut() = save.log_seq_undo);
    TURN_TIMER_UNDO.with(|u| *u.borrow_mut() = save.timer_undo);
}

fn rollback_turn_save(save: StagedTurnSave) {
    OUTBOX.with(|o| o.borrow_mut().rollback(save.outbox_cp));
    DIRTY_STAGED_SLOTS.with(|d| {
        let mut dirty = d.borrow_mut();
        SLOTS.with(|s| {
            let mut slots = s.borrow_mut();
            while dirty.len() > save.dirty_slots_start {
                if let Some(wid) = dirty.pop()
                    && let Some(cell) = slots.get_mut(wid as usize)
                    && let Some(entry) = cell.entry.as_mut()
                    && entry.has_staged
                {
                    entry.has_staged = false;
                    entry.has_value = entry.prev_has_value;
                }
            }
        });
    });
    let cur_undo = TURN_LOG_UNDO.with(|u| std::mem::replace(&mut *u.borrow_mut(), save.log_seq_undo));
    LOG_SEQ.with(|seq| {
        let mut seq = seq.borrow_mut();
        for (k, prev) in cur_undo.into_iter().rev() {
            match prev {
                Some(v) => {
                    seq.insert(k, v);
                }
                None => {
                    seq.remove(&k);
                }
            }
        }
    });
    let cur_t_undo = TURN_TIMER_UNDO.with(|u| std::mem::replace(&mut *u.borrow_mut(), save.timer_undo));
    ARMED_NAMED_TIMERS.with(|set| {
        let mut set = set.borrow_mut();
        for (k, was_present) in cur_t_undo.into_iter().rev() {
            if was_present {
                set.insert(k);
            } else {
                set.remove(&k);
            }
        }
    });
    TURN_HOST_CHARGED.with(|c| c.set(save.host_charged_before));
}

fn qualify_own_kind(kind: &str) -> String {
    MOD_NAME.with(|m| {
        let mod_name = m.borrow();
        if mod_name.is_empty() {
            return kind.to_string();
        }
        if let Some(rest) = kind.strip_prefix("$module/") {
            format!("{mod_name}/{rest}")
        } else if kind.contains('/') {
            kind.to_string()
        } else {
            format!("{mod_name}/{kind}")
        }
    })
}

fn alloc_slot_local(entry: GuestSlotEntry) -> u64 {
    SLOTS.with(|s| {
        let mut slots = s.borrow_mut();
        if slots.is_empty() {
            slots.push(GuestSlotCell {
                generation: 1,
                entry: None,
            });
        }
        while let Some(wid) = FREE_SLOTS.with(|f| f.borrow_mut().pop()) {
            if let Some(cell) = slots.get_mut(wid as usize) {
                cell.generation = next_gen(cell.generation);
                let g = cell.generation;
                cell.entry = Some(entry);
                return pack_raw(wid, g);
            }
        }
        let wid = slots.len() as u32;
        slots.push(GuestSlotCell {
            generation: 1,
            entry: Some(entry),
        });
        pack_raw(wid, 1)
    })
}

fn alloc_family_local(entry: GuestFamilyEntry) -> u64 {
    FAMILIES.with(|f| {
        let mut fams = f.borrow_mut();
        if fams.is_empty() {
            fams.push(GuestFamilyCell {
                generation: 1,
                entry: None,
            });
        }
        while let Some(wid) = FREE_FAMILIES.with(|fr| fr.borrow_mut().pop()) {
            if let Some(cell) = fams.get_mut(wid as usize) {
                cell.generation = next_gen(cell.generation);
                let g = cell.generation;
                cell.entry = Some(entry);
                return pack_raw(wid, g);
            }
        }
        let wid = fams.len() as u32;
        fams.push(GuestFamilyCell {
            generation: 1,
            entry: Some(entry),
        });
        pack_raw(wid, 1)
    })
}

fn find_seeded_state(kind: &str, private: bool, key: &[u8]) -> Option<crate::v2_wire::SeededSlot> {
    let resolved = qualify_own_kind(kind);
    SEEDED_STATES_INIT.with(|s| {
        s.borrow()
            .iter()
            .find(|x| (x.kind == resolved || x.kind == kind) && x.private == private && x.key == key)
            .cloned()
    })
}

fn is_optional_export_granted(kind: &str, key: &[u8]) -> bool {
    let resolved = qualify_own_kind(kind);
    GRANTED_OPT_EXPORTS.with(|g| {
        g.borrow()
            .iter()
            .any(|(k, any_key, kb)| (k == &resolved || k == kind) && (*any_key || kb.as_slice() == key))
    })
}

fn is_optional_need_ungranted(kind: &str, key: &[u8]) -> bool {
    let resolved = qualify_own_kind(kind);
    UNGRANTED_OPT_NEEDS.with(|u| {
        u.borrow()
            .iter()
            .any(|(k, any_key, kb)| (k == &resolved || k == kind) && (*any_key || kb.as_slice() == key))
    })
}

fn open_slot_v2(kind: &str, shape: u8, ns: &[u8], key: &[u8], flags: u32, shape_fp: u64) -> Result<u64, CallError> {
    let own = (flags & OPEN_FLAG_DECLARE) != 0;
    let private = (flags & OPEN_FLAG_PRIVATE) != 0;
    let handle_cost = 192u64
        .saturating_add(kind.len() as u64)
        .saturating_add(ns.len() as u64)
        .saturating_add(key.len() as u64);
    try_charge_turn_budget(handle_cost, 32 + kind.len() + ns.len() + key.len())?;

    let seeded = if shape == SHAPE_STATE {
        find_seeded_state(kind, private, key)
    } else {
        None
    };
    let (status, version, has_value, committed_bytes) = match seeded {
        Some(sd) => {
            let hv = !sd.bytes.is_empty() || matches!(sd.status, Status::Ready);
            (sd.status, sd.version, hv, sd.bytes)
        }
        None => (
            if own {
                Status::Ready
            } else if is_optional_need_ungranted(kind, key) {
                Status::WaitingForPermission(vec![kind.to_string()])
            } else {
                Status::Empty
            },
            0,
            false,
            Vec::new(),
        ),
    };

    let raw = alloc_slot_local(GuestSlotEntry {
        kind: qualify_own_kind(kind),
        own,
        status,
        revoked: false,
        version,
        has_value,
        committed_bytes,
        staged_bytes: Vec::new(),
        has_staged: false,
        prev_has_value: has_value,
        producer_claimed: false,
        owner_actor: 0,
    });
    let (wid, _) = unpack_raw(raw);
    OUTBOX.with(|o| {
        o.borrow_mut().write_open_slot(&OpenSlotOp {
            handle: wid,
            kind,
            shape,
            ns,
            key,
            flags,
            shape_fp,
        });
    });
    Ok(raw)
}

fn open_family_v2(kind: &str, ns: &[u8], flags: u32, shape_fp: u64) -> Result<u64, CallError> {
    let writable = (flags & FAM_FLAG_WRITABLE) != 0;
    let base_cost = if writable { 960u64 } else { 192u64 };
    let cost = base_cost
        .saturating_add((kind.len() as u64).saturating_mul(2))
        .saturating_add((ns.len() as u64).saturating_mul(2));
    try_charge_turn_budget(cost, 32 + kind.len() + ns.len())?;

    let fh = alloc_family_local(GuestFamilyEntry {
        kind: qualify_own_kind(kind),
        ns: ns.to_vec(),
        writable,
        granted: writable || !is_optional_need_ungranted(kind, &[]),
        producer_claimed: false,
        owner_actor: 0,
    });
    let (wid, _) = unpack_raw(fh);
    OUTBOX.with(|o| {
        o.borrow_mut().write_open_family(wid, kind, ns, flags, shape_fp);
    });
    Ok(fh)
}

pub(crate) fn open_family_member_local(
    fh: u64,
    fallback_kind: &str,
    shape: u8,
    key: &[u8],
    seeded_bytes: Option<Vec<u8>>,
) -> Result<u64, CallError> {
    let (fh_wid, fh_gen) = unpack_raw(fh);
    if fh_wid != 0 {
        let valid = FAMILIES.with(|f| {
            f.borrow()
                .get(fh_wid as usize)
                .is_some_and(|c| c.generation == fh_gen && c.entry.is_some())
        });
        if !valid {
            return Err(CallError::InvalidHandle);
        }
    }
    let has_value = seeded_bytes.is_some();
    let raw = alloc_slot_local(GuestSlotEntry {
        kind: qualify_own_kind(fallback_kind),
        own: false,
        status: if has_value { Status::Ready } else { Status::Empty },
        revoked: false,
        version: u64::from(has_value),
        has_value,
        committed_bytes: seeded_bytes.unwrap_or_default(),
        staged_bytes: Vec::new(),
        has_staged: false,
        prev_has_value: has_value,
        producer_claimed: false,
        owner_actor: 0,
    });
    let (wid, _) = unpack_raw(raw);
    OUTBOX.with(|o| {
        o.borrow_mut()
            .write_open_family_member(wid, fh_wid, fallback_kind, shape, key);
    });
    Ok(raw)
}

// Clock, log, halt, and accounting

const MAX_GUEST_LOG_LEN: usize = 4096;

pub fn log_str(s: &str) {
    let clamped = if s.len() <= MAX_GUEST_LOG_LEN {
        s
    } else {
        let mut end = MAX_GUEST_LOG_LEN;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        s.get(..end).unwrap_or("")
    };
    let b64 = clamped.len() as u64;
    let lines_rem = LOG_LINES_REM.with(Cell::get);
    let bytes_rem = LOG_BYTES_REM.with(Cell::get);
    if lines_rem > 0 && bytes_rem >= b64 {
        LOG_LINES_REM.with(|c| c.set(lines_rem - 1));
        LOG_BYTES_REM.with(|c| c.set(bytes_rem - b64));
        OUTBOX.with(|o| o.borrow_mut().write_log(clamped));
    } else {
        LOG_DROPPED_THIS_TURN.with(|c| {
            let (dl, db) = c.get();
            c.set((dl.saturating_add(1), db.saturating_add(b64)));
        });
    }
}

/// The clock without a check that the module declared it. Inlined into the caller, so that the mark is linked only into
/// modules that call it: a function left in this library's object file would bring the mark into every module.
#[inline(always)]
pub fn now_ns() -> u64 {
    crate::clock_mark::touch_plain_clock_sentinel();
    now_ns_unmarked()
}

fn now_ns_unmarked() -> u64 {
    match CUR_CLOCK.with(Cell::get) {
        Some((mono, _)) => {
            CLOCK_USED_THIS_TURN.with(|c| c.set(true));
            mono
        }
        None => {
            trap_guest_with_msg("clock access refused: plain `now_ns()` called without an active `core/Now@1` grant")
        }
    }
}

pub fn try_now_ns() -> Result<u64, CallError> {
    match CUR_CLOCK.with(Cell::get) {
        Some((mono, _)) => {
            CLOCK_USED_THIS_TURN.with(|c| c.set(true));
            Ok(mono)
        }
        None => {
            let reason = CLOCK_REFUSAL.with(Cell::get);
            OUTBOX.with(|o| o.borrow_mut().write_note_perm_refusal("core/Now@1", "service", reason));
            Err(CallError::Refused(Refusal::new(
                "core/Now@1",
                "service",
                reason,
                "grant `core/Now@1` to this module before reading the clock",
            )))
        }
    }
}

/// Inlined for the same reason as [`now_ns`].
#[inline(always)]
pub fn wall_now_ns() -> i64 {
    crate::clock_mark::touch_plain_clock_sentinel();
    wall_now_ns_unmarked()
}

fn wall_now_ns_unmarked() -> i64 {
    match CUR_CLOCK.with(Cell::get) {
        Some((_, wall)) => {
            CLOCK_USED_THIS_TURN.with(|c| c.set(true));
            wall
        }
        None => trap_guest_with_msg(
            "clock access refused: plain `wall_now_ns()` called without an active `core/Now@1` grant",
        ),
    }
}

pub fn try_wall_now_ns() -> Result<i64, CallError> {
    match CUR_CLOCK.with(Cell::get) {
        Some((_, wall)) => {
            CLOCK_USED_THIS_TURN.with(|c| c.set(true));
            Ok(wall)
        }
        None => {
            let reason = CLOCK_REFUSAL.with(Cell::get);
            OUTBOX.with(|o| o.borrow_mut().write_note_perm_refusal("core/Now@1", "service", reason));
            Err(CallError::Refused(Refusal::new(
                "core/Now@1",
                "service",
                reason,
                "grant `core/Now@1` to this module before reading wall time",
            )))
        }
    }
}

pub fn was_restarted() -> bool {
    WAS_RESTARTED.with(Cell::get)
}

pub fn module_name() -> String {
    MOD_NAME.with(|m| m.borrow().clone())
}

pub fn halt_failed_guest(reason: &str) {
    OUTBOX.with(|o| o.borrow_mut().write_halt_failed(reason));
}

pub fn decode_fail_raw(raw: u64, detail: &str) {
    let (wid, g) = unpack_raw(raw);
    if wid == 0 {
        return;
    }
    let valid = SLOTS.with(|s| {
        s.borrow()
            .get(wid as usize)
            .is_some_and(|c| c.generation == g && c.entry.is_some())
    });
    if valid {
        OUTBOX.with(|o| o.borrow_mut().write_decode_fail(wid, false, detail));
    }
}

pub fn decode_fail_family_raw(fh: u64, detail: &str) {
    let (wid, g) = unpack_raw(fh);
    if wid == 0 {
        return;
    }
    let valid = FAMILIES.with(|f| {
        f.borrow()
            .get(wid as usize)
            .is_some_and(|c| c.generation == g && c.entry.is_some())
    });
    if valid {
        OUTBOX.with(|o| o.borrow_mut().write_decode_fail(wid, true, detail));
    }
}

/// Snapshot of guest-side runtime tables (no hidden tombstones).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GuestAccounting {
    pub live_runners: u32,
    pub live_tasks: u32,
    pub live_waiters: u32,
    pub live_replies: u32,
    pub pass_nodes: u32,
    pub pass_ext_watchers: u32,
    pub self_stopping: u32,
}

impl Codec for GuestAccounting {
    fn encode(&self, out: &mut Vec<u8>) {
        self.live_runners.encode(out);
        self.live_tasks.encode(out);
        self.live_waiters.encode(out);
        self.live_replies.encode(out);
        self.pass_nodes.encode(out);
        self.pass_ext_watchers.encode(out);
        self.self_stopping.encode(out);
    }
    fn decode(r: &mut crate::codec::Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            live_runners: u32::decode(r)?,
            live_tasks: u32::decode(r)?,
            live_waiters: u32::decode(r)?,
            live_replies: u32::decode(r)?,
            pass_nodes: u32::decode(r)?,
            pass_ext_watchers: u32::decode(r)?,
            self_stopping: u32::decode(r)?,
        })
    }
}

pub fn guest_accounting() -> GuestAccounting {
    GuestAccounting {
        live_runners: ACTORS.with(|a| a.borrow().len() as u32),
        live_tasks: TASKS.with(|t| t.borrow().iter().filter(|x| x.is_some()).count() as u32),
        live_waiters: WAITERS.with(|w| w.borrow().len() as u32),
        live_replies: REPLIES.with(|r| r.borrow().len() as u32),
        pass_nodes: GUEST_PASS.with(|p| p.borrow().topo.node_count() as u32),
        pass_ext_watchers: GUEST_PASS.with(|p| p.borrow().ext_watcher_actors.len() as u32),
        self_stopping: SELF_STOPPING.with(|s| u32::from(s.get().is_some())),
    }
}

// Interning and handle resolution

pub(crate) fn intern_handle_ns_fp(
    kind: std::borrow::Cow<'static, str>,
    shape: u8,
    ns: Vec<u8>,
    key_bytes: Vec<u8>,
    fp: u64,
    raw: u64,
) -> u32 {
    intern_entry((kind, shape, ns, key_bytes), fp, raw, None)
}

pub(crate) fn intern_target<M: RequestKind>(family: u32, key: Vec<u8>) -> u32 {
    let entry = (
        std::borrow::Cow::Borrowed(M::NAME),
        SHAPE_REQUEST,
        intern_ns_bytes(family),
        key,
    );
    intern_entry(entry, M::KIND_FP, 0, (!IN_SETUP.with(Cell::get)).then_some(family))
}

fn intern_entry(entry: GuestInternKey, fp: u64, raw: u64, family: Option<u32>) -> u32 {
    let k = (entry.clone(), family);
    let (kind, shape, ns, key_bytes) = entry;
    if let Some(id) = HANDLE_INTERN_IDX.with(|m| m.borrow().get(&k).copied()) {
        HANDLE_INTERN.with(|t| {
            if let Some(e) = t.borrow_mut().get_mut(id as usize) {
                if raw != 0 {
                    e.raw = raw;
                }
                if fp != 0 && e.fp == 0 {
                    e.fp = fp;
                }
            }
        });
        return id;
    }
    let id = HANDLE_INTERN.with(|t| {
        let mut t = t.borrow_mut();
        let idx = t.len() as u32;
        t.push(InternEntry {
            kind,
            shape,
            ns,
            key_bytes,
            fp,
            raw,
            family,
        });
        idx
    });
    HANDLE_INTERN_IDX.with(|m| {
        m.borrow_mut().insert(k, id);
    });
    id
}

pub(crate) fn intern_key_bytes(intern: u32) -> Vec<u8> {
    HANDLE_INTERN.with(|t| {
        t.borrow()
            .get(intern as usize)
            .map(|e| e.key_bytes.clone())
            .unwrap_or_default()
    })
}

pub(crate) fn intern_ns_bytes(intern: u32) -> Vec<u8> {
    HANDLE_INTERN.with(|t| {
        t.borrow()
            .get(intern as usize)
            .map(|e| e.ns.clone())
            .unwrap_or_default()
    })
}

fn intern_meta(intern: u32, fallback_kind: &str) -> (String, Vec<u8>, Vec<u8>, u64) {
    HANDLE_INTERN.with(|t| {
        t.borrow()
            .get(intern as usize)
            .map(|e| (e.kind.to_string(), e.ns.clone(), e.key_bytes.clone(), e.fp))
            .unwrap_or_else(|| (fallback_kind.to_string(), Vec::new(), Vec::new(), 0))
    })
}

pub(crate) fn resolve_handle(raw: u64, intern: u32) -> Result<u64, CallError> {
    if raw != 0 {
        let (wid, g) = unpack_raw(raw);
        let ok = SLOTS.with(|s| {
            s.borrow()
                .get(wid as usize)
                .is_some_and(|c| c.generation == g && c.entry.is_some())
        });
        return if ok { Ok(raw) } else { Err(CallError::InvalidHandle) };
    }
    if member(raw, intern).is_some() {
        return Err(CallError::Refused(Refusal::new(
            "family member",
            "call",
            RefusalReason::UndeclaredSendTarget,
            "use try_send_dynamic or ask for a dynamic family member",
        )));
    }
    let meta = HANDLE_INTERN.with(|t| {
        t.borrow()
            .get(intern as usize)
            .map(|e| (e.kind.clone(), e.shape, e.ns.clone(), e.key_bytes.clone(), e.fp, e.raw))
    });
    let Some((kind, shape, ns, key_bytes, fp, cached_raw)) = meta else {
        return Err(CallError::InvalidHandle);
    };
    if cached_raw != 0 {
        return resolve_handle(cached_raw, intern);
    }
    let k = (kind.clone(), shape, ns.clone(), key_bytes.clone());
    if let Some(h) = LAZY_OPENED.with(|m| m.borrow().get(&k).copied()) {
        return Ok(h);
    }
    let flags = if is_optional_need_ungranted(kind.as_ref(), &key_bytes) {
        OPEN_FLAG_OPTIONAL
    } else {
        0
    };
    let h = open_slot_v2(kind.as_ref(), shape, &ns, &key_bytes, flags, fp)?;
    LAZY_OPENED.with(|m| {
        m.borrow_mut().insert(k, h);
    });
    HANDLE_INTERN.with(|t| {
        if let Some(e) = t.borrow_mut().get_mut(intern as usize) {
            e.raw = h;
        }
    });
    Ok(h)
}

pub(crate) fn is_family_granted(fh: u64) -> bool {
    let (wid, g) = unpack_raw(fh);
    if wid == 0 {
        return false;
    }
    FAMILIES.with(|f| {
        f.borrow()
            .get(wid as usize)
            .filter(|c| c.generation == g)
            .and_then(|c| c.entry.as_ref())
            .is_some_and(|e| e.writable || e.granted)
    })
}

pub(crate) fn resolve_family_handle(fh: u64, intern: u32) -> Result<u64, CallError> {
    if fh != 0 {
        let (wid, g) = unpack_raw(fh);
        let ok = FAMILIES.with(|f| {
            f.borrow()
                .get(wid as usize)
                .is_some_and(|c| c.generation == g && c.entry.is_some())
        });
        return if ok { Ok(fh) } else { Err(CallError::InvalidHandle) };
    }
    let meta = HANDLE_INTERN.with(|t| {
        t.borrow()
            .get(intern as usize)
            .map(|e| (e.kind.clone(), e.shape, e.ns.clone(), e.fp, e.raw))
    });
    let Some((kind, shape, ns, fp, cached_raw)) = meta else {
        return Err(CallError::InvalidHandle);
    };
    if shape != SHAPE_FAMILY {
        return Err(CallError::InvalidHandle);
    }
    if cached_raw != 0 {
        return resolve_family_handle(cached_raw, intern);
    }
    let flags = if is_optional_need_ungranted(kind.as_ref(), &[]) {
        FAM_FLAG_OPTIONAL
    } else {
        0
    };
    let h = open_family_v2(kind.as_ref(), &ns, flags, fp)?;
    HANDLE_INTERN.with(|t| {
        if let Some(e) = t.borrow_mut().get_mut(intern as usize) {
            e.raw = h;
        }
    });
    Ok(h)
}

// Single-encode typed reads and writes (0 warm allocations)

/// Whether this module declared the state itself.
pub(crate) fn owns_state(raw: u64, intern: u32) -> bool {
    let Ok(h) = resolve_handle(raw, intern) else {
        return false;
    };
    let (wid, _) = unpack_raw(h);
    SLOTS.with(|s| {
        let slots = s.borrow();
        let entry = slots.get(wid as usize).and_then(|c| c.entry.as_ref());
        entry.is_some_and(|e| e.own)
    })
}

/// Whether this module declared the family itself, whichever of its handles this is.
pub(crate) fn owns_family(fh: u64, intern: u32) -> bool {
    let Ok(h) = resolve_family_handle(fh, intern) else {
        return false;
    };
    let (wid, _) = unpack_raw(h);
    FAMILIES.with(|f| {
        let families = f.borrow();
        let Some(this) = families.get(wid as usize).and_then(|c| c.entry.as_ref()) else {
            return false;
        };
        let mut all = families.iter().filter_map(|c| c.entry.as_ref());
        all.any(|e| e.writable && e.kind == this.kind && e.ns == this.ns)
    })
}

pub fn slot_status(raw: u64, intern: u32) -> Status {
    let Ok(h) = resolve_handle(raw, intern) else {
        return Status::Gone("invalid handle".into());
    };
    let (wid, _) = unpack_raw(h);
    SLOTS.with(|s| {
        s.borrow()
            .get(wid as usize)
            .and_then(|c| c.entry.as_ref())
            .map(|e| e.status.clone())
            .unwrap_or_else(|| Status::Gone("invalid handle".into()))
    })
}

pub(crate) fn slot_has_value(raw: u64, intern: u32) -> bool {
    let Ok(h) = resolve_handle(raw, intern) else {
        return false;
    };
    let (wid, _) = unpack_raw(h);
    SLOTS.with(|s| {
        s.borrow()
            .get(wid as usize)
            .and_then(|c| c.entry.as_ref())
            .is_some_and(|e| !e.revoked && (e.has_staged || e.has_value))
    })
}

pub(crate) fn read_slot_bytes_with<R>(
    raw: u64,
    intern: u32,
    f: impl FnOnce(u32, Option<&[u8]>) -> Result<R, CallError>,
) -> Result<R, CallError> {
    let h = resolve_handle(raw, intern)?;
    let (wid, _) = unpack_raw(h);
    let check: Result<Option<*const [u8]>, CallError> = SLOTS.with(|s| {
        let slots = s.borrow();
        let Some(entry) = slots.get(wid as usize).and_then(|c| c.entry.as_ref()) else {
            return Err(CallError::InvalidHandle);
        };
        if entry.revoked {
            OUTBOX.with(|o| {
                o.borrow_mut()
                    .write_note_perm_refusal(&entry.kind, "read", RefusalReason::Revoked);
            });
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "read",
                RefusalReason::Revoked,
                "grant was revoked",
            )));
        }
        match &entry.status {
            Status::Gone(r) => return Err(CallError::Gone(r.clone())),
            Status::Failed(r) if !entry.own => return Err(CallError::Failed(r.clone())),
            Status::WaitingForPermission(m) if !entry.own => {
                let target = m.first().map_or(entry.kind.as_str(), String::as_str);
                OUTBOX.with(|o| {
                    o.borrow_mut()
                        .write_note_perm_refusal(target, "read", RefusalReason::NoGrant);
                });
                return Err(CallError::Refused(Refusal::new(
                    target,
                    "read",
                    RefusalReason::NoGrant,
                    "grant read permission before reading state",
                )));
            }
            _ => {}
        }
        if entry.has_staged {
            Ok(Some(entry.staged_bytes.as_slice() as *const [u8]))
        } else if entry.has_value {
            Ok(Some(entry.committed_bytes.as_slice() as *const [u8]))
        } else {
            Ok(None)
        }
    });
    match check? {
        None => f(wid, None),
        Some(slice_ptr) => {
            // Copy into a stack/decode borrow safely under `SLOTS.with`:
            SLOTS.with(|s| {
                let slots = s.borrow();
                let Some(entry) = slots.get(wid as usize).and_then(|c| c.entry.as_ref()) else {
                    return Err(CallError::InvalidHandle);
                };
                let _ = slice_ptr;
                let bytes = if entry.has_staged {
                    entry.staged_bytes.as_slice()
                } else {
                    entry.committed_bytes.as_slice()
                };
                f(wid, Some(bytes))
            })
        }
    }
}

pub(crate) fn slot_version(raw: u64) -> u64 {
    let (wid, g) = unpack_raw(raw);
    SLOTS.with(|s| {
        s.borrow()
            .get(wid as usize)
            .filter(|c| c.generation == g)
            .and_then(|c| c.entry.as_ref())
            .map_or(0, |e| e.version)
    })
}

pub(crate) fn read_slot_typed<S: StateKind + Codec>(raw: u64, intern: u32) -> Result<Option<S>, CallError> {
    let mut decode_err: Option<String> = None;
    let res = read_slot_bytes_with(raw, intern, |_wid, opt| match opt {
        None => Ok(None),
        Some(bytes) => match S::from_bytes(bytes) {
            Ok(v) => Ok(Some(v)),
            Err(e) => {
                decode_err = Some(e.0.clone());
                Err(CallError::Decode(e.0))
            }
        },
    });
    if let Some(detail) = decode_err {
        decode_fail_raw(raw, &detail);
    }
    res
}

fn check_slot_writer(wid: u32, g: u32, init_only: bool) -> Result<(usize, bool), CallError> {
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_setup = IN_SETUP.with(Cell::get);
    SLOTS.with(|s| {
        let slots = s.borrow();
        let Some(cell) = slots.get(wid as usize) else {
            return Err(CallError::InvalidHandle);
        };
        if cell.generation != g {
            return Err(CallError::InvalidHandle);
        }
        let Some(entry) = cell.entry.as_ref() else {
            return Err(CallError::InvalidHandle);
        };
        if let Status::Gone(r) = &entry.status {
            return Err(CallError::Gone(r.clone()));
        }
        if !entry.own {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "only the declaring module may publish to this state slot",
            )));
        }
        if init_only {
            if entry.producer_claimed && cur_actor != entry.owner_actor {
                return Err(CallError::Refused(Refusal::new(
                    &entry.kind,
                    "publish",
                    RefusalReason::NotOwner,
                    "slot already claimed by another producer",
                )));
            }
        } else if !in_setup && (cur_actor == 0 || !entry.producer_claimed || entry.owner_actor != cur_actor) {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "only the single registered producer actor may publish to this state slot",
            )));
        }
        let prev_len = if entry.has_staged {
            entry.staged_bytes.len()
        } else if entry.has_value {
            entry.committed_bytes.len()
        } else {
            0
        };
        let already_has = entry.has_staged || entry.has_value;
        Ok((prev_len, already_has))
    })
}

/// Single-encode `StateSlot::publish` (`0` warm guest allocations).
pub(crate) fn publish_typed<S: StateKind + Codec>(raw: u64, _intern: u32, val: &S) -> Result<(), CallError> {
    let (wid, g) = unpack_raw(raw);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    let (prev_len, already_has) = check_slot_writer(wid, g, false)?;
    crate::state_check::check_state(val);

    let has_pass_watchers = GUEST_PASS.with(|p| p.borrow().topo.watchers_of.contains_key(&raw));
    if has_pass_watchers {
        let sbytes = val.to_bytes();
        GUEST_PASS.with(|p| {
            p.borrow_mut().run_pass(&[raw], vec![(raw, sbytes)]);
        });
        return Ok(());
    }

    let cur_actor = CUR_ACTOR.with(Cell::get);
    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let (val_start, val_len) = OUTBOX.with(|o| o.borrow_mut().write_publish(cur_actor, wid, false, val));

    let overhead = u64::from(WIRE_BUDGET.with(Cell::get).state_slot_overhead);
    let delta_cost = if !already_has {
        overhead.saturating_add(val_len as u64)
    } else if val_len > prev_len {
        (val_len - prev_len) as u64
    } else {
        0
    };
    if let Err(e) = try_charge_turn_budget(delta_cost, 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        return Err(e);
    }

    let in_setup = IN_SETUP.with(Cell::get);
    let newly_staged = SLOTS.with(|s| {
        let mut slots = s.borrow_mut();
        if let Some(cell) = slots.get_mut(wid as usize)
            && let Some(entry) = cell.entry.as_mut()
        {
            OUTBOX.with(|o| {
                let ob = o.borrow();
                let encoded = ob.encoded_slice(val_start, val_len);
                if in_setup || cur_actor == 0 {
                    entry.committed_bytes.clear();
                    entry.committed_bytes.extend_from_slice(encoded);
                    entry.has_value = true;
                    entry.status = Status::Ready;
                    false
                } else {
                    let first = !entry.has_staged;
                    if first {
                        entry.prev_has_value = entry.has_value;
                        entry.has_staged = true;
                    }
                    entry.staged_bytes.clear();
                    entry.staged_bytes.extend_from_slice(encoded);
                    entry.status = Status::Ready;
                    first
                }
            })
        } else {
            false
        }
    });
    if newly_staged {
        DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().push(wid));
    }
    Ok(())
}

pub(crate) fn init_state_typed<S: StateKind + Codec>(
    raw: u64,
    _intern: u32,
    init: impl FnOnce() -> S,
) -> Result<bool, CallError> {
    let (wid, g) = unpack_raw(raw);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    let (_, already_has) = check_slot_writer(wid, g, true)?;
    if already_has {
        return Ok(false);
    }
    let val = init();
    crate::state_check::check_state(&val);
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let (val_start, val_len) = OUTBOX.with(|o| o.borrow_mut().write_publish(cur_actor, wid, true, &val));
    let overhead = u64::from(WIRE_BUDGET.with(Cell::get).state_slot_overhead);
    if let Err(e) = try_charge_turn_budget(overhead.saturating_add(val_len as u64), 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        return Err(e);
    }
    SLOTS.with(|s| {
        let mut slots = s.borrow_mut();
        if let Some(cell) = slots.get_mut(wid as usize)
            && let Some(entry) = cell.entry.as_mut()
        {
            OUTBOX.with(|o| {
                let ob = o.borrow();
                let encoded = ob.encoded_slice(val_start, val_len);
                entry.committed_bytes.clear();
                entry.committed_bytes.extend_from_slice(encoded);
                entry.has_value = true;
                entry.status = Status::Ready;
            });
        }
    });
    Ok(true)
}

/// Single-encode `FamilySlot::put` (`0` guest copy, `0` warm allocations).
pub(crate) fn family_put_typed<S: StateKind + Codec>(
    fh: u64,
    _intern: u32,
    key: &S::Key,
    val: &S,
) -> Result<(), CallError>
where
    S::Key: SortEncode,
{
    let (wid, g) = unpack_raw(fh);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    crate::state_check::check_state(val);
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_setup = IN_SETUP.with(Cell::get);
    let (kind_len, ns_len) = FAMILIES.with(|f| {
        let fams = f.borrow();
        let Some(cell) = fams.get(wid as usize) else {
            return Err(CallError::InvalidHandle);
        };
        if cell.generation != g {
            return Err(CallError::InvalidHandle);
        }
        let Some(entry) = cell.entry.as_ref() else {
            return Err(CallError::InvalidHandle);
        };
        if !entry.writable {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "family handle is read-only",
            )));
        }
        if !in_setup && (cur_actor == 0 || !entry.producer_claimed || entry.owner_actor != cur_actor) {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "only the single registered writer actor may mutate this family",
            )));
        }
        Ok((entry.kind.len(), entry.ns.len()))
    })?;

    let row_overhead = u64::from(WIRE_BUDGET.with(Cell::get).family_row_overhead);
    // Pre-flight check when `OUTBOX` is large and nearing `Vec` doubling so a strict WASM
    // `limits.max` cap does not trap inside `write_family_put`.
    if WIRE_BUDGET.with(Cell::get).remaining_bytes != u64::MAX {
        let pre_fail = OUTBOX.with(|o| {
            let ob = o.borrow();
            let (cl, cc) = (ob.checkpoint().0, ob.capacity());
            cc >= 524_288 && cc.saturating_sub(cl) < 196_608
        });
        if pre_fail {
            try_charge_turn_budget(0, 0)?;
        }
    }
    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let (key_len, val_len) = OUTBOX.with(|o| o.borrow_mut().write_family_put(cur_actor, wid, key, val));
    let est_cost = row_overhead
        .saturating_add((key_len as u64).saturating_mul(4))
        .saturating_add((ns_len as u64).saturating_mul(3))
        .saturating_add(kind_len as u64)
        .saturating_add(val_len as u64);
    if let Err(e) = try_charge_turn_budget(est_cost, 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        return Err(e);
    }
    Ok(())
}

/// Single-encode `FamilySlot::remove` (`0` warm guest allocations).
pub(crate) fn family_remove_typed<S: StateKind>(fh: u64, _intern: u32, key: &S::Key) -> Result<(), CallError>
where
    S::Key: SortEncode,
{
    let (wid, g) = unpack_raw(fh);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_setup = IN_SETUP.with(Cell::get);
    FAMILIES.with(|f| {
        let fams = f.borrow();
        let Some(cell) = fams.get(wid as usize) else {
            return Err(CallError::InvalidHandle);
        };
        if cell.generation != g {
            return Err(CallError::InvalidHandle);
        }
        let Some(entry) = cell.entry.as_ref() else {
            return Err(CallError::InvalidHandle);
        };
        if !entry.writable
            || (!in_setup && (cur_actor == 0 || !entry.producer_claimed || entry.owner_actor != cur_actor))
        {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "only the single registered writer actor may remove from this family",
            )));
        }
        Ok(())
    })?;
    OUTBOX.with(|o| o.borrow_mut().write_family_remove(cur_actor, wid, key));
    Ok(())
}

pub(crate) fn check_family_writer_guest(fh: u64) -> Result<(), CallError> {
    let (wid, g) = unpack_raw(fh);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_setup = IN_SETUP.with(Cell::get);
    FAMILIES.with(|f| {
        let fams = f.borrow();
        let Some(cell) = fams.get(wid as usize) else {
            return Err(CallError::InvalidHandle);
        };
        if cell.generation != g {
            return Err(CallError::InvalidHandle);
        }
        let Some(entry) = cell.entry.as_ref() else {
            return Err(CallError::InvalidHandle);
        };
        if !entry.writable
            || (!in_setup && (cur_actor == 0 || !entry.producer_claimed || entry.owner_actor != cur_actor))
        {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "publish",
                RefusalReason::NotOwner,
                "only the single registered writer actor may trim this log",
            )));
        }
        Ok(())
    })
}

pub(crate) fn next_log_key(fh: u64, kind: &'static str) -> u64 {
    let (wid, _) = unpack_raw(fh);
    let key = (wid, kind);
    LOG_SEQ.with(|m| {
        let mut m = m.borrow_mut();
        let prev = m.get(&key).copied();
        TURN_LOG_UNDO.with(|u| u.borrow_mut().push((key, prev)));
        let entry = m.entry(key).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    })
}

/// Single-encode `Emit::emit` (`0` warm guest allocations).
pub(crate) fn emit_typed<E: EventKind + Codec>(raw: u64, _intern: u32, ev: &E) -> Result<(), CallError> {
    let (wid, g) = unpack_raw(raw);
    if wid == 0 {
        return Err(CallError::InvalidHandle);
    }
    SLOTS.with(|s| {
        let slots = s.borrow();
        let Some(cell) = slots.get(wid as usize) else {
            return Err(CallError::InvalidHandle);
        };
        if cell.generation != g {
            return Err(CallError::InvalidHandle);
        }
        let Some(entry) = cell.entry.as_ref() else {
            return Err(CallError::InvalidHandle);
        };
        if let Status::Gone(r) = &entry.status {
            return Err(CallError::Gone(r.clone()));
        }
        if !entry.own {
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "emit",
                RefusalReason::NotOwner,
                "only the declaring module may emit on this event slot",
            )));
        }
        Ok(())
    })?;
    let cur_actor = CUR_ACTOR.with(Cell::get);
    if WIRE_BUDGET.with(Cell::get).remaining_bytes != u64::MAX {
        let pre_fail = OUTBOX.with(|o| {
            let ob = o.borrow();
            let (cl, cc) = (ob.checkpoint().0, ob.capacity());
            cc >= 524_288 && cc.saturating_sub(cl) < 196_608
        });
        if pre_fail {
            try_charge_turn_budget(0, 0)?;
        }
    }
    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let before_len = cp.0;
    OUTBOX.with(|o| o.borrow_mut().write_emit(cur_actor, wid, ev));
    let after_len = OUTBOX.with(|o| o.borrow().checkpoint().0);
    let payload_len = after_len.saturating_sub(before_len);
    if let Err(e) = try_charge_turn_budget((payload_len as u64).saturating_add(64), 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        return Err(e);
    }
    Ok(())
}

/// Single-encode `To::try_send` with active-turn send-place enforcement (`0` warm guest allocations).
pub(crate) fn tell_typed<M: RequestKind + Codec>(raw: u64, intern: u32, msg: &M) -> Result<(), CallError> {
    let h = resolve_handle(raw, intern)?;
    let (wid, _) = unpack_raw(h);
    SLOTS.with(|s| {
        let slots = s.borrow();
        let Some(entry) = slots.get(wid as usize).and_then(|c| c.entry.as_ref()) else {
            return Err(CallError::InvalidHandle);
        };
        if entry.revoked {
            OUTBOX.with(|o| {
                o.borrow_mut()
                    .write_note_perm_refusal(&entry.kind, "call", RefusalReason::Revoked);
            });
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "call",
                RefusalReason::Revoked,
                "call grant was revoked",
            )));
        }
        match &entry.status {
            Status::Gone(r) => return Err(CallError::Gone(r.clone())),
            Status::Failed(r) => return Err(CallError::Failed(r.clone())),
            Status::WaitingForPermission(m) if !entry.own => {
                let target = m.first().map_or(entry.kind.as_str(), String::as_str);
                OUTBOX.with(|o| {
                    o.borrow_mut()
                        .write_note_perm_refusal(target, "call", RefusalReason::NoGrant);
                });
                return Err(CallError::Refused(Refusal::new(
                    target,
                    "call",
                    RefusalReason::NoGrant,
                    "grant call permission before sending",
                )));
            }
            _ => {}
        }
        Ok(())
    })?;

    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_init_setup = IN_SETUP.with(Cell::get) && cur_actor == 0;
    if !in_init_setup {
        let is_declared =
            ACTOR_DECLARED_TARGETS.with(|m| m.borrow().get(&cur_actor).is_some_and(|set| set.contains(&wid)));
        if !is_declared {
            return Err(CallError::Refused(Refusal::new(
                M::NAME,
                "call",
                RefusalReason::UndeclaredSendTarget,
                "pass `To<M>` as a handler parameter, register it at setup via `s.declare_send_target(actor, &to)`, or use `to.try_send_dynamic(msg).await`",
            )));
        }

        let has_place = SEND_PLACES.with(|p| {
            let mut places = p.borrow_mut();
            if let Some(slot_places) = places.get_mut(wid as usize)
                && *slot_places > 0
            {
                *slot_places -= 1;
                true
            } else {
                false
            }
        });
        if !has_place {
            REFUSED_FULL_COUNTS.with(|r| {
                let mut list = r.borrow_mut();
                if let Some(item) = list.iter_mut().find(|(id, _)| *id == wid) {
                    item.1 = item.1.saturating_add(1);
                } else {
                    list.push((wid, 1));
                }
            });
            return Err(CallError::Full);
        }
    }

    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    let before_len = cp.0;
    OUTBOX.with(|o| o.borrow_mut().write_send(cur_actor, wid, msg));
    let after_len = OUTBOX.with(|o| o.borrow().checkpoint().0);
    let payload_len = after_len.saturating_sub(before_len);
    if let Err(e) = try_charge_turn_budget((payload_len as u64).saturating_add(96), 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        if !in_init_setup {
            SEND_PLACES.with(|p| {
                if let Some(slot_places) = p.borrow_mut().get_mut(wid as usize) {
                    *slot_places = slot_places.saturating_add(1);
                }
            });
        }
        return Err(e);
    }
    Ok(())
}

// Async Ask, SendAsync, FamilyRead, Random, and Sleep futures

fn alloc_call_id() -> u64 {
    NEXT_CALL_ID.with(|c| {
        let id = c.get();
        c.set(id.saturating_add(1).max(1));
        id
    })
}

// A guest cannot check a dynamic member synchronously. Keep its family and key
// until the awaited call, without opening a host handle for every missed key.
fn member(raw: u64, intern: u32) -> Option<(u32, Vec<u8>)> {
    if raw != 0 {
        return None;
    }
    HANDLE_INTERN.with(|t| {
        let entries = t.borrow();
        let entry = entries.get(intern as usize)?;
        Some((entry.family?, entry.key_bytes.clone()))
    })
}

pub(crate) fn ask_target<M: RequestKind>(raw: u64, intern: u32) -> GuestAskTarget {
    match member(raw, intern) {
        Some((family, key)) => GuestAskTarget::Family {
            fh: 0,
            intern: family,
            kind: M::NAME,
            key,
        },
        None => GuestAskTarget::Handle { raw, intern },
    }
}

pub(crate) enum GuestAskTarget {
    Handle {
        raw: u64,
        intern: u32,
    },
    Family {
        fh: u64,
        intern: u32,
        kind: &'static str,
        key: Vec<u8>,
    },
}

pub(crate) fn poll_ask<R: Codec>(
    target: &mut GuestAskTarget,
    msg: &mut Option<Vec<u8>>,
    limit: Option<crate::v2_wire::CallLimit>,
    call_id: &mut u64,
    cx: &mut Context<'_>,
) -> Poll<Result<R, CallError>> {
    if let Some(m) = msg.take() {
        let cid = alloc_call_id();
        let cur_actor = CUR_ACTOR.with(Cell::get);
        match target {
            GuestAskTarget::Handle { raw, intern } => {
                let h = match resolve_handle(*raw, *intern) {
                    Ok(h) => {
                        *raw = h;
                        h
                    }
                    Err(e) => return Poll::Ready(Err(e)),
                };
                OUTBOX.with(|o| o.borrow_mut().write_call(cur_actor, cid, unpack_raw(h).0, limit, &m));
            }
            GuestAskTarget::Family { fh, intern, kind, key } => {
                let wid = unpack_raw(resolve_family_handle(*fh, *intern)?).0;
                OUTBOX.with(|o| {
                    o.borrow_mut()
                        .write_call_family(cur_actor, cid, wid, kind, key, limit, &m)
                });
            }
        }
        *call_id = cid;
    }
    let cid = *call_id;
    if let Some(AsyncReply::Call { status, payload, .. }) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
        WAITERS.with(|w| w.borrow_mut().remove(&cid));
        *call_id = 0;
        let raw_h = match *target {
            GuestAskTarget::Handle { raw, .. } => raw,
            GuestAskTarget::Family { .. } => 0,
        };
        return Poll::Ready(decode_call_reply::<R>(raw_h, status, &payload));
    }
    WAITERS.with(|w| w.borrow_mut().insert(cid, cx.waker().clone()));
    Poll::Pending
}

fn decode_call_reply<R: Codec>(raw_h: u64, status: u8, bytes: &[u8]) -> Result<R, CallError> {
    match status {
        REPLY_STATUS_OK | REPLY_STATUS_ONEWAY_OK => R::from_bytes(bytes).map_err(|e| {
            if raw_h != 0 {
                decode_fail_raw(raw_h, &e.0);
            }
            CallError::Decode(e.0)
        }),
        REPLY_STATUS_CALL_ERR => Err(CallError::from_bytes(bytes).unwrap_or_else(|e| {
            let msg = format!("CallError decode: {}", e.0);
            if raw_h != 0 {
                decode_fail_raw(raw_h, &msg);
            }
            CallError::Decode(msg)
        })),
        _ => Err(CallError::Failed(String::from_utf8_lossy(bytes).into_owned())),
    }
}

pub(crate) fn cancel_waiter(call_id: u64) {
    let existed = WAITERS.with(|w| w.borrow_mut().remove(&call_id).is_some());
    REPLIES.with(|r| {
        r.borrow_mut().remove(&call_id);
    });
    if existed {
        OUTBOX.with(|o| o.borrow_mut().write_cancel_call(call_id));
    }
}

pub(crate) enum GuestSendAsyncInit {
    Handle {
        raw: u64,
        intern: u32,
        msg: Vec<u8>,
    },
    FamilyKey {
        fh: u64,
        intern: u32,
        kind: &'static str,
        key: Vec<u8>,
        msg: Vec<u8>,
    },
    DynamicSlot {
        kind: String,
        key: Vec<u8>,
        msg: Vec<u8>,
    },
}

pub(crate) struct GuestSendFut {
    init: Option<GuestSendAsyncInit>,
    call_id: u64,
}

impl Unpin for GuestSendFut {}

impl Future for GuestSendFut {
    type Output = Result<(), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
        if let Some(init) = self.init.take() {
            let cur_actor = CUR_ACTOR.with(Cell::get);
            let cid = alloc_call_id();
            match init {
                GuestSendAsyncInit::Handle { raw, intern, msg } => {
                    let h = match resolve_handle(raw, intern) {
                        Ok(h) => h,
                        Err(e) => return Poll::Ready(Err(e)),
                    };
                    let (wid, _) = unpack_raw(h);
                    OUTBOX.with(|o| {
                        o.borrow_mut().write_send_async_handle(cur_actor, cid, wid, &msg);
                    });
                }
                GuestSendAsyncInit::FamilyKey {
                    fh,
                    intern,
                    kind,
                    key,
                    msg,
                } => {
                    let wid = unpack_raw(resolve_family_handle(fh, intern)?).0;
                    OUTBOX.with(|o| {
                        o.borrow_mut()
                            .write_send_async_family_key(cur_actor, cid, wid, kind, &key, &msg)
                    });
                }
                GuestSendAsyncInit::DynamicSlot { kind, key, msg } => {
                    OUTBOX.with(|o| {
                        o.borrow_mut()
                            .write_send_async_dynamic_slot(cur_actor, cid, &kind, &key, &msg);
                    });
                }
            }
            self.call_id = cid;
        }
        let cid = self.call_id;
        if let Some(AsyncReply::Call { status, payload, .. }) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
            WAITERS.with(|w| {
                w.borrow_mut().remove(&cid);
            });
            self.call_id = 0;
            return Poll::Ready(match status {
                REPLY_STATUS_OK | REPLY_STATUS_ONEWAY_OK => {
                    if IN_BG_TASK.with(Cell::get) {
                        let bg_aid = CUR_ACTOR.with(Cell::get);
                        if bg_aid != 0 {
                            OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(bg_aid, true));
                        }
                    }
                    Ok(())
                }
                REPLY_STATUS_CALL_ERR => {
                    Err(CallError::from_bytes(&payload).unwrap_or_else(|e| CallError::Decode(e.0)))
                }
                _ => Err(CallError::Failed(String::from_utf8_lossy(&payload).into_owned())),
            });
        }
        WAITERS.with(|w| {
            w.borrow_mut().insert(cid, cx.waker().clone());
        });
        Poll::Pending
    }
}

impl Drop for GuestSendFut {
    fn drop(&mut self) {
        if self.call_id != 0 {
            let cid = self.call_id;
            self.call_id = 0;
            cancel_waiter(cid);
        }
    }
}

pub(crate) fn send_async_handle_guest<M: RequestKind + Codec>(raw: u64, intern: u32, msg: &M) -> SendFut {
    SendFut {
        inner: crate::handles::imp::SendFutInner::Guest(GuestSendFut {
            init: Some(match member(raw, intern) {
                Some((family, key)) => GuestSendAsyncInit::FamilyKey {
                    fh: 0,
                    intern: family,
                    kind: M::NAME,
                    key,
                    msg: msg.to_bytes(),
                },
                None => GuestSendAsyncInit::Handle {
                    raw,
                    intern,
                    msg: msg.to_bytes(),
                },
            }),
            call_id: 0,
        }),
    }
}

pub(crate) fn send_async_family_guest<M: RequestKind + Codec>(fh: u64, intern: u32, key: &M::Key, msg: &M) -> SendFut {
    SendFut {
        inner: crate::handles::imp::SendFutInner::Guest(GuestSendFut {
            init: Some(GuestSendAsyncInit::FamilyKey {
                fh,
                intern,
                kind: M::NAME,
                key: key.encode_key(),
                msg: msg.to_bytes(),
            }),
            call_id: 0,
        }),
    }
}

/// Awaited dynamic slot send (reserves at `.await`, delivers at handler commit).
pub fn send_dynamic_slot_async(kind: &str, key: &[u8], payload: &[u8]) -> SendFut {
    SendFut {
        inner: crate::handles::imp::SendFutInner::Guest(GuestSendFut {
            init: Some(GuestSendAsyncInit::DynamicSlot {
                kind: kind.to_string(),
                key: key.to_vec(),
                msg: payload.to_vec(),
            }),
            call_id: 0,
        }),
    }
}

pub(crate) enum GuestFamQueryInit {
    Len,
    Get(Vec<u8>),
    Range(FamilyRangeQuery),
    ChangesSince { since_seq: u64, limit: u32 },
}

struct GuestRawFamFut {
    fh: u64,
    intern: u32,
    init: Option<GuestFamQueryInit>,
    call_id: u64,
}

impl Unpin for GuestRawFamFut {}

impl Future for GuestRawFamFut {
    type Output = Result<(u64, FamilyReadReplyBody), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(q) = self.init.take() {
            let resolved_fh = match resolve_family_handle(self.fh, self.intern) {
                Ok(h) => {
                    self.fh = h;
                    h
                }
                Err(e) => return Poll::Ready(Err(e)),
            };
            let (wid, _) = unpack_raw(resolved_fh);
            let cur_actor = CUR_ACTOR.with(Cell::get);
            let cid = alloc_call_id();
            OUTBOX.with(|o| {
                let mut ob = o.borrow_mut();
                match &q {
                    GuestFamQueryInit::Len => ob.write_family_read_len(cur_actor, cid, wid),
                    GuestFamQueryInit::Get(kb) => {
                        ob.write_family_read_get(cur_actor, cid, wid, kb);
                    }
                    GuestFamQueryInit::Range(rq) => {
                        ob.write_family_read_range(cur_actor, cid, wid, rq);
                    }
                    GuestFamQueryInit::ChangesSince { since_seq, limit } => {
                        ob.write_family_read_changes(cur_actor, cid, wid, *since_seq, *limit);
                    }
                }
            });
            self.call_id = cid;
        }
        let cid = self.call_id;
        if let Some(reply) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
            WAITERS.with(|w| {
                w.borrow_mut().remove(&cid);
            });
            self.call_id = 0;
            return match reply {
                AsyncReply::FamilyRead { body, .. } => Poll::Ready(Ok((self.fh, body))),
                AsyncReply::Call {
                    status: REPLY_STATUS_CALL_ERR,
                    payload,
                    ..
                } => Poll::Ready(Err(
                    CallError::from_bytes(&payload).unwrap_or_else(|e| CallError::Decode(e.0))
                )),
                AsyncReply::Call { payload, .. } => {
                    Poll::Ready(Err(CallError::Failed(String::from_utf8_lossy(&payload).into_owned())))
                }
            };
        }
        WAITERS.with(|w| {
            w.borrow_mut().insert(cid, cx.waker().clone());
        });
        Poll::Pending
    }
}

impl Drop for GuestRawFamFut {
    fn drop(&mut self) {
        if self.call_id != 0 {
            let cid = self.call_id;
            self.call_id = 0;
            cancel_waiter(cid);
        }
    }
}

pub(crate) fn family_try_len_guest(fh: u64, intern: u32) -> FamFut<Result<usize, CallError>> {
    let raw = GuestRawFamFut {
        fh,
        intern,
        init: Some(GuestFamQueryInit::Len),
        call_id: 0,
    };
    FamFut::from_boxed(Box::pin(async move {
        let (_, body) = raw.await?;
        match body {
            FamilyReadReplyBody::Len(res) => res.map(|n| n as usize),
            _ => Err(CallError::Decode("unexpected FamilyRead reply tag".into())),
        }
    }))
}

pub(crate) fn family_try_get_guest<S: StateKind + Codec>(
    fh: u64,
    intern: u32,
    key_bytes: Vec<u8>,
) -> FamFut<Result<Option<S>, CallError>> {
    let raw = GuestRawFamFut {
        fh,
        intern,
        init: Some(GuestFamQueryInit::Get(key_bytes)),
        call_id: 0,
    };
    FamFut::from_boxed(Box::pin(async move {
        let (rfh, body) = raw.await?;
        match body {
            FamilyReadReplyBody::Get(Ok(None)) => Ok(None),
            FamilyReadReplyBody::Get(Ok(Some(vb))) => S::from_bytes(&vb).map(Some).map_err(|e| {
                decode_fail_family_raw(rfh, &e.0);
                CallError::Decode(e.0)
            }),
            FamilyReadReplyBody::Get(Err(e)) => Err(e),
            _ => Err(CallError::Decode("unexpected FamilyRead reply tag".into())),
        }
    }))
}

pub(crate) fn family_try_range_values_guest<S: StateKind + Codec>(
    fh: u64,
    intern: u32,
    query: FamilyRangeQuery,
    reverse_after: bool,
) -> FamFut<FamilyRangeResult<S>> {
    if query.limit == 0 {
        return FamFut::from_boxed(Box::pin(async move {
            // Yield once even when `limit == 0` so poll #1 is always `Poll::Pending`.
            YieldOnceGuest::new().await;
            Ok(Vec::new())
        }));
    }
    let raw = GuestRawFamFut {
        fh,
        intern,
        init: Some(GuestFamQueryInit::Range(query)),
        call_id: 0,
    };
    FamFut::from_boxed(Box::pin(async move {
        let (rfh, body) = raw.await?;
        let rows = match body {
            FamilyReadReplyBody::Range(res) => res?,
            _ => return Err(CallError::Decode("unexpected FamilyRead reply tag".into())),
        };
        let mut out = Vec::with_capacity(rows.len());
        for (kb, vb_opt) in rows {
            if let Some(vb) = vb_opt {
                let k = S::Key::decode_key(&kb).map_err(|e| {
                    decode_fail_family_raw(rfh, &e.0);
                    CallError::Decode(e.0)
                })?;
                let v = S::from_bytes(&vb).map_err(|e| {
                    decode_fail_family_raw(rfh, &e.0);
                    CallError::Decode(e.0)
                })?;
                out.push((k, v));
            }
        }
        if reverse_after {
            out.reverse();
        }
        Ok(out)
    }))
}

pub(crate) fn family_try_keys_guest<S: StateKind + Codec>(
    fh: u64,
    intern: u32,
    query: FamilyRangeQuery,
) -> FamFut<Result<Vec<S::Key>, CallError>> {
    if query.limit == 0 {
        return FamFut::from_boxed(Box::pin(async move {
            YieldOnceGuest::new().await;
            Ok(Vec::new())
        }));
    }
    let raw = GuestRawFamFut {
        fh,
        intern,
        init: Some(GuestFamQueryInit::Range(query)),
        call_id: 0,
    };
    FamFut::from_boxed(Box::pin(async move {
        let (rfh, body) = raw.await?;
        let rows = match body {
            FamilyReadReplyBody::Range(res) => res?,
            _ => return Err(CallError::Decode("unexpected FamilyRead reply tag".into())),
        };
        let mut out = Vec::with_capacity(rows.len());
        for (kb, _) in rows {
            let k = S::Key::decode_key(&kb).map_err(|e| {
                decode_fail_family_raw(rfh, &e.0);
                CallError::Decode(e.0)
            })?;
            out.push(k);
        }
        Ok(out)
    }))
}

pub(crate) fn family_changes_since_guest<S: StateKind + Codec>(
    fh: u64,
    intern: u32,
    since_seq: u64,
    limit: usize,
) -> FamFut<Result<FamilyDelta<S>, CallError>> {
    let lim = limit.min(u32::MAX as usize) as u32;
    let raw = GuestRawFamFut {
        fh,
        intern,
        init: Some(GuestFamQueryInit::ChangesSince { since_seq, limit: lim }),
        call_id: 0,
    };
    FamFut::from_boxed(Box::pin(async move {
        let (rfh, body) = raw.await?;
        let (latest_seq, overflowed, rows) = match body {
            FamilyReadReplyBody::ChangesSince(res) => res?,
            _ => return Err(CallError::Decode("unexpected FamilyRead reply tag".into())),
        };
        if overflowed {
            return Ok((latest_seq, true, Vec::new()));
        }
        let mut out = Vec::with_capacity(rows.len());
        for (kb, vb_opt) in rows {
            let k = S::Key::decode_key(&kb).map_err(|e| {
                decode_fail_family_raw(rfh, &e.0);
                CallError::Decode(e.0)
            })?;
            let v = match vb_opt {
                Some(vb) => Some(S::from_bytes(&vb).map_err(|e| {
                    decode_fail_family_raw(rfh, &e.0);
                    CallError::Decode(e.0)
                })?),
                None => None,
            };
            out.push((k, v));
        }
        Ok((latest_seq, false, out))
    }))
}

struct YieldOnceGuest {
    yielded: bool,
}

impl YieldOnceGuest {
    const fn new() -> Self {
        Self { yielded: false }
    }
}

impl Future for YieldOnceGuest {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct GuestRandomFut {
    len: Option<usize>,
    call_id: u64,
}

impl Unpin for GuestRandomFut {}

impl Future for GuestRandomFut {
    type Output = Result<Vec<u8>, CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(len) = self.len.take() {
            let Ok(n) = u32::try_from(len) else {
                return Poll::Ready(Err(CallError::Failed("random_bytes length overflow".into())));
            };
            let cur_actor = CUR_ACTOR.with(Cell::get);
            let cid = alloc_call_id();
            OUTBOX.with(|o| o.borrow_mut().write_random_bytes(cur_actor, cid, n));
            self.call_id = cid;
        }
        let cid = self.call_id;
        if let Some(AsyncReply::Call { status, payload, .. }) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
            WAITERS.with(|w| {
                w.borrow_mut().remove(&cid);
            });
            self.call_id = 0;
            return Poll::Ready(match status {
                REPLY_STATUS_OK | REPLY_STATUS_ONEWAY_OK => Ok(payload),
                REPLY_STATUS_CALL_ERR => {
                    Err(CallError::from_bytes(&payload).unwrap_or_else(|e| CallError::Decode(e.0)))
                }
                _ => Err(CallError::Failed(String::from_utf8_lossy(&payload).into_owned())),
            });
        }
        WAITERS.with(|w| {
            w.borrow_mut().insert(cid, cx.waker().clone());
        });
        Poll::Pending
    }
}

impl Drop for GuestRandomFut {
    fn drop(&mut self) {
        if self.call_id != 0 {
            let cid = self.call_id;
            self.call_id = 0;
            cancel_waiter(cid);
        }
    }
}

pub fn random_bytes_guest_async(len: usize) -> AskFut<Vec<u8>> {
    AskFut {
        inner: crate::handles::imp::AskFutInner::Boxed(Box::pin(GuestRandomFut {
            len: Some(len),
            call_id: 0,
        })),
    }
}

pub(crate) struct TimerFut {
    ms: u64,
    periodic: bool,
    started: bool,
    call_id: u64,
}

impl Unpin for TimerFut {}

fn active_actor_staged_task_count() -> usize {
    let cur_actor = CUR_ACTOR.with(Cell::get);
    if cur_actor == 0 {
        return 0;
    }
    STAGED_TASKS_BY_ACTOR.with(|m| m.borrow().get(&cur_actor).map_or(0, Vec::len))
        + ACTOR_TIMER_OPS.with(|m| m.borrow().get(&cur_actor).copied().unwrap_or(0))
}

impl Future for TimerFut {
    type Output = Result<(), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
        if !self.started {
            self.started = true;
            let cur_actor = CUR_ACTOR.with(Cell::get);
            let cid = alloc_call_id();
            let mut flags = if self.periodic { SLEEP_FLAG_PERIODIC } else { 0 };
            if active_actor_staged_task_count() > 0 {
                flags |= SLEEP_FLAG_HAS_STAGED;
            }
            OUTBOX.with(|o| o.borrow_mut().write_sleep(cur_actor, cid, self.ms, flags));
            self.call_id = cid;
        }
        let cid = self.call_id;
        if let Some(AsyncReply::Call { status, payload, .. }) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
            WAITERS.with(|w| {
                w.borrow_mut().remove(&cid);
            });
            self.call_id = 0;
            return Poll::Ready(match status {
                REPLY_STATUS_OK | REPLY_STATUS_ONEWAY_OK => Ok(()),
                REPLY_STATUS_CALL_ERR => {
                    Err(CallError::from_bytes(&payload).unwrap_or_else(|e| CallError::Decode(e.0)))
                }
                _ => Err(CallError::Failed(String::from_utf8_lossy(&payload).into_owned())),
            });
        }
        WAITERS.with(|w| {
            w.borrow_mut().insert(cid, cx.waker().clone());
        });
        Poll::Pending
    }
}

impl Drop for TimerFut {
    fn drop(&mut self) {
        if self.call_id != 0 {
            let cid = self.call_id;
            self.call_id = 0;
            cancel_waiter(cid);
        }
    }
}

pub struct SleepFut {
    inner: TimerFut,
}

impl Unpin for SleepFut {}

impl Future for SleepFut {
    type Output = Result<(), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), CallError>> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

pub fn sleep_guest(d: Duration) -> SleepFut {
    SleepFut {
        inner: TimerFut {
            ms: d.as_millis().min(u64::MAX as u128) as u64,
            periodic: false,
            started: false,
            call_id: 0,
        },
    }
}

pub fn sleep_periodic_guest(d: Duration) -> SleepFut {
    SleepFut {
        inner: TimerFut {
            ms: d.as_millis().min(u64::MAX as u128) as u64,
            periodic: true,
            started: false,
            call_id: 0,
        },
    }
}

fn alloc_bg_task_actor() -> Result<u32, CallError> {
    // Charge full `cost::ACTOR` (`2,048 B`) headroom in addition to `spawn_spec_v2`'s `327 B`
    // so a tight strict turn budget does not overshoot host accounting.
    try_charge_turn_budget(1736, 0)?;
    let spec = SpawnSpecV2 {
        name: "bg-task".to_string(),
        is_async: true,
        mode: SPAWN_MODE_SINGLE,
        triggers: Vec::new(),
        deps: Vec::new(),
        outs: Vec::new(),
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: Vec::new(),
        family_kind: String::new(),
        family_handle: 0,
    };
    let aid = spawn_spec_v2(&spec)?;
    LIVE_BG_ACTORS.with(|s| {
        s.borrow_mut().insert(aid);
    });
    Ok(aid)
}

pub fn spawn_guest_task(f: impl Future<Output = ()> + Send + 'static) {
    let mut entry = TaskEntry {
        actor_id: 0,
        is_bg_task: true,
        token: 0,
        extra_tokens: Vec::new(),
        out_handle: None,
        pass_enabled: false,
        fut: Box::pin(async move {
            f.await;
            RetOutcome::Ok {
                state_out: None,
                state_any: None,
                reply_out: None,
                reply_any: None,
            }
        }),
    };
    let cur_actor = CUR_ACTOR.with(Cell::get);
    if cur_actor != 0 {
        STAGED_TASKS_BY_ACTOR.with(|m| {
            m.borrow_mut().entry(cur_actor).or_default().push(entry);
        });
        return;
    }
    let Ok(bg_aid) = alloc_bg_task_actor() else {
        return;
    };
    entry.actor_id = bg_aid;
    let _ = spawn_task(entry);
    if !IN_STROMA_RUN.with(Cell::get) && !IN_POLL_TASKS.with(Cell::get) {
        poll_tasks();
    }
}

fn timer_scope_prefix() -> String {
    if let Some(sc) = SETUP_SCOPE.with(|c| c.borrow().clone()) {
        return sc;
    }
    if let Some(sc) = CUR_NODE_SCOPE.with(|c| c.borrow().clone()) {
        return sc;
    }
    let actor = CUR_ACTOR.with(Cell::get);
    if actor != 0
        && let Some(sc) = ACTOR_SCOPE.with(|m| m.borrow().get(&actor).cloned())
    {
        return sc;
    }
    String::new()
}

fn scoped_timer_key(key: &str) -> String {
    let pfx = timer_scope_prefix();
    if pfx.is_empty() {
        key.to_string()
    } else {
        format!("{pfx}\0{key}")
    }
}

fn note_actor_scope(actor_id: u32) {
    let sc = SETUP_SCOPE.with(|c| c.borrow().clone()).unwrap_or_default();
    ACTOR_SCOPE.with(|m| {
        m.borrow_mut().insert(actor_id, sc);
    });
}

pub fn after_guest<M>(key: &str, delay: Duration, target: To<M>, msg: M) -> Result<(), CallError>
where
    M: RequestKind + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    if CUR_CLOCK.with(Cell::get).is_none() {
        let reason = CLOCK_REFUSAL.with(Cell::get);
        OUTBOX.with(|o| o.borrow_mut().write_note_perm_refusal("core/Now@1", "service", reason));
        return Err(CallError::Refused(Refusal::new(
            "core/Now@1",
            "service",
            reason,
            "grant `core/Now@1` before arming timers with `funga_stroma::after`",
        )));
    }
    let h = resolve_handle(target.raw, target.intern)?;
    let (wid, _) = unpack_raw(h);
    SLOTS.with(|s| {
        let slots = s.borrow();
        let Some(entry) = slots.get(wid as usize).and_then(|c| c.entry.as_ref()) else {
            return Err(CallError::InvalidHandle);
        };
        if entry.revoked {
            OUTBOX.with(|o| {
                o.borrow_mut()
                    .write_note_perm_refusal(&entry.kind, "call", RefusalReason::Revoked);
            });
            return Err(CallError::Refused(Refusal::new(
                &entry.kind,
                "call",
                RefusalReason::Revoked,
                "call grant was revoked",
            )));
        }
        if let Status::WaitingForPermission(m) = &entry.status
            && !entry.own
        {
            let tgt = m.first().map_or(entry.kind.as_str(), String::as_str);
            OUTBOX.with(|o| {
                o.borrow_mut()
                    .write_note_perm_refusal(tgt, "call", RefusalReason::NoGrant);
            });
            return Err(CallError::Refused(Refusal::new(
                tgt,
                "call",
                RefusalReason::NoGrant,
                "grant call permission before arming timer for target",
            )));
        }
        Ok(())
    })?;
    let full_key = scoped_timer_key(key);
    let ms = delay.as_millis().min(u64::MAX as u128) as u64;
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let staged = cur_actor != 0;
    let cp = OUTBOX.with(|o| o.borrow().checkpoint());
    OUTBOX.with(|o| {
        o.borrow_mut()
            .write_named_timer_arm(cur_actor, staged, &full_key, ms, wid, &msg);
    });
    if let Err(e) = try_charge_turn_budget(256 + full_key.len() as u64, 0) {
        OUTBOX.with(|o| o.borrow_mut().rollback(cp));
        return Err(e);
    }
    if staged {
        ACTOR_TIMER_OPS.with(|m| {
            let mut g = m.borrow_mut();
            let e = g.entry(cur_actor).or_insert(0);
            *e = e.saturating_add(1);
        });
    }
    let was_present = ARMED_NAMED_TIMERS.with(|set| !set.borrow_mut().insert(full_key.clone()));
    TURN_TIMER_UNDO.with(|u| u.borrow_mut().push((full_key, was_present)));
    Ok(())
}

pub fn cancel_timer_guest(key: &str) -> Result<bool, CallError> {
    let full_key = scoped_timer_key(key);
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let staged = cur_actor != 0;
    let was_present = ARMED_NAMED_TIMERS.with(|set| set.borrow_mut().remove(&full_key));
    TURN_TIMER_UNDO.with(|u| u.borrow_mut().push((full_key.clone(), was_present)));
    OUTBOX.with(|o| {
        o.borrow_mut().write_named_timer_cancel(cur_actor, staged, &full_key);
    });
    if staged {
        ACTOR_TIMER_OPS.with(|m| {
            let mut g = m.borrow_mut();
            let e = g.entry(cur_actor).or_insert(0);
            *e = e.saturating_add(1);
        });
    }
    Ok(was_present)
}

// Window and pattern guest snapshots

pub(crate) fn window_data(window_id: u32) -> GuestWindowData {
    WINDOWS.with(|w| w.borrow().get(window_id as usize).cloned().unwrap_or_default())
}

pub(crate) fn pattern_data(pattern_id: u32) -> GuestPatternData {
    PATTERNS.with(|p| p.borrow().get(pattern_id as usize).cloned().unwrap_or_default())
}

pub(crate) fn ctx_import_message_from<M: RequestKind + Codec>(instance: &str, key: M::Key) -> To<M>
where
    M::Reply: Codec,
{
    let kind = crate::plugin::qualify_kind(instance, M::NAME);
    let key_bytes = key.encode_key();
    let raw = open_slot_v2(
        &kind,
        SHAPE_REQUEST,
        &[],
        &key_bytes,
        OPEN_FLAG_DYNAMIC_INSTANCE,
        M::KIND_FP,
    )
    .unwrap_or(0);
    let intern = intern_handle_ns_fp(
        std::borrow::Cow::Owned(kind),
        SHAPE_REQUEST,
        Vec::new(),
        key_bytes,
        M::KIND_FP,
        raw,
    );
    To {
        raw,
        intern,
        _t: PhantomData,
    }
}

pub(crate) fn ctx_import_family_in_from<S: StateKind + Codec>(instance: &str, scope: &Key) -> FamilyRead<S> {
    let kind = crate::plugin::qualify_kind(instance, S::NAME);
    let ns = managed_family_ns(&scope.to_wire_bytes());
    let fh = open_family_v2(&kind, &ns, FAM_FLAG_DYNAMIC_INSTANCE, S::KIND_FP).unwrap_or(0);
    let intern = intern_handle_ns_fp(
        std::borrow::Cow::Owned(kind),
        SHAPE_FAMILY,
        ns,
        Vec::new(),
        S::KIND_FP,
        fh,
    );
    FamilyRead {
        fh,
        intern,
        _t: PhantomData,
    }
}

// Guest pass engine

struct BytesStaged {
    by_slot: HashMap<u64, Vec<u8>>,
}

impl StagedLookup for BytesStaged {
    fn get_staged_any(&self, _slot_id: u64) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn get_staged_bytes(&self, slot_id: u64) -> Option<&[u8]> {
        self.by_slot.get(&slot_id).map(Vec::as_slice)
    }
}

type GuestPassReadyFn = Box<dyn Fn(&dyn StagedLookup) -> bool>;
type GuestPassRunFn = Box<dyn FnMut(&mut RunInput, &dyn StagedLookup) -> RetOutcome>;

struct GuestPassNode {
    actor_id: u64,
    scope: String,
    is_ready: GuestPassReadyFn,
    run: GuestPassRunFn,
    out_handle: Option<u64>,
    watched_slots: Vec<(u64, String, Vec<u8>, u64)>,
    req_deps: Vec<DepSpecV2>,
}

struct GuestPassEngine {
    topo: PassTopology,
    nodes: HashMap<u64, GuestPassNode>,
    next_node_id: u64,
    ext_watcher_actors: HashMap<u64, u32>,
    slot_kinds: HashMap<u64, (String, Vec<u8>, u64)>,
}

impl Default for GuestPassEngine {
    fn default() -> Self {
        Self {
            topo: PassTopology::default(),
            nodes: HashMap::new(),
            next_node_id: 1,
            ext_watcher_actors: HashMap::new(),
            slot_kinds: HashMap::new(),
        }
    }
}

fn commit_pass_slot_raw(raw: u64, bytes: &[u8]) {
    let (wid, _) = unpack_raw(raw);
    if wid == 0 {
        return;
    }
    let cur_actor = CUR_ACTOR.with(Cell::get);
    let in_setup = IN_SETUP.with(Cell::get);
    OUTBOX.with(|o| o.borrow_mut().write_publish_raw(cur_actor, wid, false, bytes));
    let newly_staged = SLOTS.with(|s| {
        let mut slots = s.borrow_mut();
        if let Some(cell) = slots.get_mut(wid as usize)
            && let Some(entry) = cell.entry.as_mut()
        {
            if in_setup || cur_actor == 0 {
                entry.committed_bytes.clear();
                entry.committed_bytes.extend_from_slice(bytes);
                entry.has_value = true;
                entry.status = Status::Ready;
                false
            } else {
                let first = !entry.has_staged;
                if first {
                    entry.prev_has_value = entry.has_value;
                    entry.has_staged = true;
                }
                entry.staged_bytes.clear();
                entry.staged_bytes.extend_from_slice(bytes);
                entry.status = Status::Ready;
                first
            }
        } else {
            false
        }
    });
    if newly_staged {
        DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().push(wid));
    }
}

fn read_slot_clone_raw(raw: u64) -> Option<Vec<u8>> {
    read_slot_bytes_with(raw, 0, |_, opt| Ok(opt.map(<[u8]>::to_vec)))
        .ok()
        .flatten()
}

impl GuestPassEngine {
    fn alloc_node_id(&mut self) -> u64 {
        let id = self.next_node_id;
        self.next_node_id += 1;
        id
    }

    fn add_watch_node(&mut self, nid: u64, meta: PassNodeMeta, node: GuestPassNode) {
        for (sid, kind, kb, fp) in &node.watched_slots {
            self.slot_kinds.insert(*sid, (kind.clone(), kb.clone(), *fp));
        }
        self.topo.add_node(meta);
        self.nodes.insert(nid, node);
    }

    fn add_producer_only(&mut self, nid: u64, produced_slot: u64) {
        self.topo.add_node(PassNodeMeta {
            node_id: nid,
            watched_slots: Vec::new(),
            dep_slots: Vec::new(),
            produced_slots: vec![produced_slot],
        });
    }

    fn add_producer_only_pair(&mut self, nid: u64, slot_a: u64, slot_b: u64) {
        self.topo.add_node(PassNodeMeta {
            node_id: nid,
            watched_slots: Vec::new(),
            dep_slots: Vec::new(),
            produced_slots: vec![slot_a, slot_b],
        });
    }

    fn remove_node(&mut self, nid: u64) {
        self.topo.remove_node(nid);
        if let Some(node) = self.nodes.remove(&nid)
            && let Some(oh) = node.out_handle
        {
            let (wid, _) = unpack_raw(oh);
            SLOTS.with(|s| {
                if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                    && let Some(entry) = cell.entry.as_mut()
                {
                    entry.producer_claimed = false;
                    entry.owner_actor = 0;
                }
            });
        }
    }

    fn add_chain(&mut self, nids: &[u64]) {
        self.topo.add_chain(nids);
    }

    fn emit_pass_produced_handles(&self) {
        let mut produced: Vec<u32> = Vec::new();
        for node in self.nodes.values() {
            if let Some(oh) = node.out_handle {
                let (wid, _) = unpack_raw(oh);
                if wid != 0 && !produced.contains(&wid) {
                    produced.push(wid);
                }
            }
        }
        if !produced.is_empty() {
            OUTBOX.with(|o| o.borrow_mut().write_pass_watchers(&produced));
        }
    }

    fn sync_external_watchers(&mut self) -> Result<Vec<u64>, SetupError> {
        let ext_slots = self.topo.external_watched_slots();
        let ext_set: BTreeSet<u64> = ext_slots.iter().copied().collect();

        let stale: Vec<(u64, u32)> = self
            .ext_watcher_actors
            .iter()
            .filter(|(sid, _)| !ext_set.contains(sid))
            .map(|(&s, &a)| (s, a))
            .collect();
        for (sid, aid) in stale {
            self.ext_watcher_actors.remove(&sid);
            ACTORS.with(|m| {
                m.borrow_mut().remove(&aid);
            });
            // The bridge actor is discarded locally here without going through `stop_actor_local`,
            // so drop its declared-target entry too.
            ACTOR_DECLARED_TARGETS.with(|m| {
                m.borrow_mut().remove(&aid);
            });
            OUTBOX.with(|o| o.borrow_mut().write_stop_actor(aid));
        }

        let mut all_req_deps: Vec<DepSpecV2> = Vec::new();
        let mut pass_send_targets: BTreeSet<u32> = BTreeSet::new();
        for node in self.nodes.values() {
            let syn_aid = node.actor_id as u32;
            ACTOR_DECLARED_TARGETS.with(|m| {
                if let Some(ts) = m.borrow().get(&syn_aid) {
                    pass_send_targets.extend(ts.iter().copied());
                }
            });
            for d in &node.req_deps {
                if !all_req_deps.iter().any(|x| x.handle == d.handle && x.kind == d.kind) {
                    all_req_deps.push(d.clone());
                }
            }
        }
        if !pass_send_targets.is_empty() {
            let live_aids: Vec<u32> = ACTORS.with(|a| a.borrow().keys().copied().collect());
            for aid in live_aids {
                for &wid in &pass_send_targets {
                    let inserted = ACTOR_DECLARED_TARGETS.with(|m| m.borrow_mut().entry(aid).or_default().insert(wid));
                    if inserted {
                        OUTBOX.with(|o| o.borrow_mut().write_declare_send_target(aid, wid));
                    }
                }
            }
        }

        let mut newly_added = Vec::new();
        for sid in ext_slots {
            if self.ext_watcher_actors.contains_key(&sid) {
                continue;
            }
            let (wid, _) = unpack_raw(sid);
            let (kind, key_bytes, fp) = self.slot_kinds.get(&sid).cloned().unwrap_or_default();
            let spec = SpawnSpecV2 {
                name: format!("pass-ext-watch:{kind}"),
                is_async: false,
                mode: SPAWN_MODE_SINGLE,
                triggers: vec![TriggerSpecV2 {
                    kind: kind.clone(),
                    shape: "state".to_string(),
                    handle: wid,
                    is_batch: false,
                    member_idx: 0,
                    optional: false,
                    key_bytes,
                    fp,
                }],
                deps: all_req_deps.clone(),
                outs: Vec::new(),
                windows: Vec::new(),
                patterns: Vec::new(),
                declared_send_targets: pass_send_targets.iter().copied().collect(),
                family_kind: String::new(),
                family_handle: 0,
            };
            let aid = match spawn_spec_v2(&spec) {
                Ok(aid) => aid,
                Err(e) => {
                    return Err(SetupError::new(
                        kind,
                        e.to_string(),
                        "use `OptWatch<S>` / `Opt<S>` for optional needs and verify declared watch grants",
                    ));
                }
            };
            let seeded = read_slot_clone_raw(sid);
            self.ext_watcher_actors.insert(sid, aid);
            ACTORS.with(|m| {
                m.borrow_mut().insert(
                    aid,
                    Box::new(ExtWatchBridge {
                        slot_handle: sid,
                        seeded,
                    }),
                );
            });
            newly_added.push(sid);
        }
        self.emit_pass_produced_handles();
        Ok(newly_added)
    }

    fn run_pass(&mut self, seed_slots: &[u64], initial_staged: Vec<(u64, Vec<u8>)>) {
        if self.topo.ensure_sorted().is_err() {
            for (h, b) in initial_staged {
                commit_pass_slot_raw(h, &b);
            }
            return;
        }

        let mut staged = BytesStaged {
            by_slot: HashMap::new(),
        };
        let mut origin_commits: Vec<u64> = Vec::new();
        let mut pass_commits: Vec<u64> = Vec::new();
        let mut unchanged_origins: BTreeSet<u64> = BTreeSet::new();

        for (h, b) in initial_staged {
            if let Some(cur) = read_slot_clone_raw(h)
                && cur == b
            {
                commit_pass_slot_raw(h, &b);
                unchanged_origins.insert(h);
                continue;
            }
            if !staged.by_slot.contains_key(&h) {
                origin_commits.push(h);
            }
            staged.by_slot.insert(h, b);
        }

        let changed_seeds: Vec<u64> = seed_slots
            .iter()
            .copied()
            .filter(|sid| !unchanged_origins.contains(sid))
            .collect();
        if changed_seeds.is_empty() {
            return;
        }

        let mut dirty = BTreeSet::new();
        self.topo.seed_dirty(&changed_seeds, &mut dirty);

        while let Some(rank) = dirty.pop_first() {
            let Some(&nid) = self.topo.topo.get(rank) else {
                continue;
            };
            let Some(node) = self.nodes.get_mut(&nid) else {
                continue;
            };
            if !(node.is_ready)(&staged) {
                continue;
            }
            let mut input = RunInput {
                msg_bytes: Vec::new(),
                msg_any: None,
                batch_bytes: Vec::new(),
                batch_any: Vec::new(),
                batch_senders: Vec::new(),
                missed: 0,
                sender_actor: 0,
                state_ver: 0,
                ctx: Ctx {
                    actor_id: node.actor_id,
                    sender_mod_name: None,
                    sender_mod_err: None,
                },
            };
            let prev_node = CUR_NODE_SCOPE.with(|c| c.borrow_mut().replace(node.scope.clone()));
            let ran = (node.run)(&mut input, &staged);
            CUR_NODE_SCOPE.with(|c| *c.borrow_mut() = prev_node);
            match ran {
                RetOutcome::Ok {
                    state_out: Some(bytes), ..
                } => {
                    if let Some(oh) = node.out_handle {
                        let equal_existing = !staged.by_slot.contains_key(&oh)
                            && read_slot_clone_raw(oh).as_deref() == Some(bytes.as_slice());
                        if equal_existing {
                            commit_pass_slot_raw(oh, &bytes);
                        } else {
                            if !staged.by_slot.contains_key(&oh) {
                                pass_commits.push(oh);
                            }
                            staged.by_slot.insert(oh, bytes);
                            self.topo.mark_downstream(oh, rank, &mut dirty);
                        }
                    }
                }
                RetOutcome::Ok { state_out: None, .. } => {}
                RetOutcome::Err(e) => {
                    log_str(&format!("pass node error: {}", e.into_call_error()));
                }
            }
        }

        for h in origin_commits {
            if let Some(bytes) = staged.by_slot.get(&h) {
                commit_pass_slot_raw(h, bytes);
            }
        }
        for h in pass_commits {
            if let Some(bytes) = staged.by_slot.get(&h) {
                commit_pass_slot_raw(h, bytes);
            }
        }
    }

    fn run_initial_pass(&mut self) {
        if self.topo.ensure_sorted().is_err() {
            return;
        }
        let all_watched: Vec<u64> = self.topo.watchers_of.keys().copied().collect();
        let mut ready_slots = Vec::new();
        for sid in all_watched {
            if slot_has_value(sid, 0) {
                ready_slots.push(sid);
            }
        }
        if !ready_slots.is_empty() {
            self.run_pass(&ready_slots, Vec::new());
        }
    }
}

struct ExtWatchBridge {
    slot_handle: u64,
    seeded: Option<Vec<u8>>,
}

impl Runner for ExtWatchBridge {
    fn deliver(&mut self, _idx: u32, _ver: u64, _b: &[u8]) {}
    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        let payload = if !entry.payload.is_empty() {
            entry.payload
        } else {
            match read_slot_clone_raw(self.slot_handle) {
                Some(b) => b,
                None => return RunResult::SyncOk(REPLY_STATUS_OK, Vec::new()),
            }
        };
        if let Some(init) = self.seeded.take()
            && init == payload
        {
            return RunResult::SyncOk(REPLY_STATUS_OK, Vec::new());
        }
        let sh = self.slot_handle;
        let save = begin_turn_save();
        GUEST_PASS.with(|p| {
            let mut p = p.borrow_mut();
            let mut staged = BytesStaged {
                by_slot: HashMap::new(),
            };
            staged.by_slot.insert(sh, payload);
            if p.topo.ensure_sorted().is_ok() {
                let mut dirty = BTreeSet::new();
                p.topo.seed_dirty(&[sh], &mut dirty);
                let mut commit_order = Vec::new();
                while let Some(rank) = dirty.pop_first() {
                    let Some(&nid) = p.topo.topo.get(rank) else {
                        continue;
                    };
                    let Some(node) = p.nodes.get_mut(&nid) else {
                        continue;
                    };
                    if !(node.is_ready)(&staged) {
                        continue;
                    }
                    let mut input = RunInput {
                        msg_bytes: Vec::new(),
                        msg_any: None,
                        batch_bytes: Vec::new(),
                        batch_any: Vec::new(),
                        batch_senders: Vec::new(),
                        missed: 0,
                        sender_actor: 0,
                        state_ver: 0,
                        ctx: Ctx {
                            actor_id: node.actor_id,
                            sender_mod_name: None,
                            sender_mod_err: None,
                        },
                    };
                    let prev_node = CUR_NODE_SCOPE.with(|c| c.borrow_mut().replace(node.scope.clone()));
                    let ran = (node.run)(&mut input, &staged);
                    CUR_NODE_SCOPE.with(|c| *c.borrow_mut() = prev_node);
                    if let RetOutcome::Ok { state_out: Some(b), .. } = ran
                        && let Some(oh) = node.out_handle
                    {
                        let equal_existing = !staged.by_slot.contains_key(&oh)
                            && read_slot_clone_raw(oh).as_deref() == Some(b.as_slice());
                        if equal_existing {
                            commit_pass_slot_raw(oh, &b);
                        } else {
                            if !staged.by_slot.contains_key(&oh) {
                                commit_order.push(oh);
                            }
                            staged.by_slot.insert(oh, b);
                            p.topo.mark_downstream(oh, rank, &mut dirty);
                        }
                    }
                }
                for h in commit_order {
                    if let Some(b) = staged.by_slot.get(&h) {
                        commit_pass_slot_raw(h, b);
                    }
                }
            }
        });
        commit_turn_save(save);
        release_actor_staged_tasks(actor_id);
        OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
        RunResult::SyncOk(REPLY_STATUS_OK, Vec::new())
    }
    fn cancel_queued(&mut self) {}
}

// Guest runners

enum RunResult {
    SyncOk(u8, Vec<u8>),
    SyncErr(u8, Vec<u8>),
    Pending,
}

trait Runner {
    fn deliver(&mut self, idx: u32, ver: u64, b: &[u8]);
    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult;
    fn cancel_queued(&mut self);
    fn on_task_done(&mut self, _actor_id: u32) {}
}

fn unpack_batch_items(items: Vec<WireBatchItem>) -> (Vec<Vec<u8>>, BatchSendersVec) {
    let mut payloads = Vec::with_capacity(items.len());
    let mut senders = Vec::with_capacity(items.len());
    for it in items {
        payloads.push(it.payload);
        senders.push((it.sender_mod_name.map(|s| Arc::from(s.as_str())), it.sender_actor));
    }
    (payloads, senders)
}

fn release_actor_staged_tasks(actor_id: u32) {
    ACTOR_TIMER_OPS.with(|m| {
        m.borrow_mut().remove(&actor_id);
    });
    let staged = STAGED_TASKS_BY_ACTOR
        .with(|m| m.borrow_mut().remove(&actor_id))
        .unwrap_or_default();
    for mut t in staged {
        if t.is_bg_task && t.actor_id == 0 {
            let Ok(bg_aid) = alloc_bg_task_actor() else {
                continue;
            };
            t.actor_id = bg_aid;
        }
        let _ = spawn_task(t);
    }
}

fn discard_actor_staged_tasks(actor_id: u32) {
    ACTOR_TIMER_OPS.with(|m| {
        m.borrow_mut().remove(&actor_id);
    });
    STAGED_TASKS_BY_ACTOR.with(|m| {
        m.borrow_mut().remove(&actor_id);
    });
}

struct SyncGuestRunner<F, M>
where
    F: Handler<M>,
{
    f: F,
    st: F::St,
    out_handle: Option<u64>,
    pass_enabled: bool,
    is_batch: bool,
    _m: PhantomData<M>,
}

impl<F, M> Runner for SyncGuestRunner<F, M>
where
    F: Handler<M>,
{
    fn deliver(&mut self, idx: u32, ver: u64, b: &[u8]) {
        F::deliver_bytes(&mut self.st, idx, ver, b);
    }

    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        if !F::is_ready(&self.st, &NoStaged) {
            return RunResult::SyncOk(REPLY_STATUS_OK, Vec::new());
        }
        let tag = entry.tag;
        let ctx = Ctx {
            actor_id: u64::from(actor_id),
            sender_mod_name: entry.sender_mod_name.map(|s| Arc::from(s.as_str())),
            sender_mod_err: entry.sender_mod_err.map(|s| Arc::from(s.as_str())),
        };
        let mut input = if self.is_batch {
            let (batch_bytes, batch_senders) = unpack_batch_items(entry.batch_items);
            RunInput {
                msg_bytes: Vec::new(),
                msg_any: None,
                batch_bytes,
                batch_any: Vec::new(),
                batch_senders,
                missed: entry.missed,
                sender_actor: entry.sender_actor,
                state_ver: if tag == RUN_TAG_WATCH_REVOKED { u64::MAX } else { 1 },
                ctx,
            }
        } else {
            RunInput {
                msg_bytes: entry.payload,
                msg_any: None,
                batch_bytes: Vec::new(),
                batch_any: Vec::new(),
                batch_senders: Vec::new(),
                missed: entry.missed,
                sender_actor: entry.sender_actor,
                state_ver: if tag == RUN_TAG_WATCH_REVOKED { u64::MAX } else { 1 },
                ctx,
            }
        };

        let save = begin_turn_save();
        let outcome = self.f.run_sync(&mut self.st, &mut input, &NoStaged);
        match outcome {
            RetOutcome::Ok {
                state_out, reply_out, ..
            } => {
                if let (Some(oh), Some(sbytes)) = (self.out_handle, state_out) {
                    if self.pass_enabled {
                        GUEST_PASS.with(|p| {
                            p.borrow_mut().run_pass(&[oh], vec![(oh, sbytes)]);
                        });
                    } else {
                        let (wid, _) = unpack_raw(oh);
                        OUTBOX.with(|o| {
                            o.borrow_mut().write_publish_raw(actor_id, wid, false, &sbytes);
                        });
                        SLOTS.with(|s| {
                            if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                                && let Some(e) = cell.entry.as_mut()
                            {
                                let first = !e.has_staged;
                                if first {
                                    e.prev_has_value = e.has_value;
                                    e.has_staged = true;
                                    DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().push(wid));
                                }
                                e.staged_bytes.clear();
                                e.staged_bytes.extend_from_slice(&sbytes);
                                e.status = Status::Ready;
                            }
                        });
                    }
                }
                commit_turn_save(save);
                release_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
                let st = if tag == RUN_TAG_ONEWAY {
                    REPLY_STATUS_ONEWAY_OK
                } else {
                    REPLY_STATUS_OK
                };
                RunResult::SyncOk(st, reply_out.unwrap_or_default())
            }
            RetOutcome::Err(HandlerErr::Call(ce)) => {
                rollback_turn_save(save);
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
                RunResult::SyncErr(REPLY_STATUS_CALL_ERR, ce.to_bytes())
            }
            RetOutcome::Err(HandlerErr::Text(s)) => {
                rollback_turn_save(save);
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
                RunResult::SyncErr(REPLY_STATUS_TEXT_ERR, s.into_bytes())
            }
        }
    }

    fn cancel_queued(&mut self) {}
}

struct CoalesceTarget<'a> {
    prev_tag: u8,
    prev_extra_tokens: &'a mut Vec<u64>,
    prev_batch_items: &'a mut Vec<WireBatchItem>,
    prev_sender_actor: &'a mut u64,
    prev_sender_mod_name: &'a mut Option<Arc<str>>,
    prev_sender_mod_err: &'a mut Option<Arc<str>>,
}

fn try_coalesce_batch(dst: CoalesceTarget<'_>, incoming: &RunActorEntry) -> bool {
    if dst.prev_tag == RUN_TAG_BATCH_EVENT && incoming.tag == RUN_TAG_BATCH_EVENT {
        dst.prev_batch_items.extend(incoming.batch_items.iter().cloned());
        if incoming.token != 0 {
            dst.prev_extra_tokens.push(incoming.token);
        }
        return true;
    }
    if dst.prev_tag != RUN_TAG_BATCH_MSG || incoming.tag != RUN_TAG_BATCH_MSG {
        return false;
    }
    let inc_mod = incoming.sender_mod_name.as_deref().map(Arc::<str>::from);
    let inc_err = incoming.sender_mod_err.as_deref().map(Arc::<str>::from);
    if dst.prev_sender_mod_err.is_none()
        && inc_err.is_none()
        && dst.prev_sender_mod_name.is_some()
        && *dst.prev_sender_mod_name == inc_mod
        && (*dst.prev_sender_actor == 0 || *dst.prev_sender_actor != incoming.sender_actor)
    {
        return false;
    }
    dst.prev_batch_items.extend(incoming.batch_items.iter().cloned());
    if incoming.token != 0 {
        dst.prev_extra_tokens.push(incoming.token);
    }
    if dst.prev_sender_mod_err.is_some() || inc_err.is_some() {
        *dst.prev_sender_mod_name = None;
        *dst.prev_sender_actor = 0;
        if dst.prev_sender_mod_err.is_none() {
            *dst.prev_sender_mod_err = inc_err;
        }
    } else if *dst.prev_sender_mod_name != inc_mod {
        *dst.prev_sender_mod_name = None;
        *dst.prev_sender_actor = 0;
        *dst.prev_sender_mod_err = Some(Arc::from(
            "ambiguous sender module identity: Batch<M> contains messages from multiple distinct callers",
        ));
    }
    true
}

struct AsyncQueuedItem {
    entry: RunActorEntry,
    extra_tokens: Vec<u64>,
    sender_mod_name: Option<Arc<str>>,
    sender_mod_err: Option<Arc<str>>,
}

struct AsyncGuestRunner<F, M>
where
    F: Handler<M>,
{
    f: F,
    st: F::St,
    out_handle: Option<u64>,
    pass_enabled: bool,
    is_batch: bool,
    busy: bool,
    queue: VecDeque<AsyncQueuedItem>,
    _m: PhantomData<M>,
}

impl<F, M> AsyncGuestRunner<F, M>
where
    F: Handler<M>,
{
    fn start_one(&mut self, actor_id: u32, item: AsyncQueuedItem) {
        self.busy = true;
        let tag = item.entry.tag;
        let ctx = Ctx {
            actor_id: u64::from(actor_id),
            sender_mod_name: item.sender_mod_name,
            sender_mod_err: item.sender_mod_err,
        };
        let mut input = if self.is_batch {
            let (batch_bytes, batch_senders) = unpack_batch_items(item.entry.batch_items);
            RunInput {
                msg_bytes: Vec::new(),
                msg_any: None,
                batch_bytes,
                batch_any: Vec::new(),
                batch_senders,
                missed: item.entry.missed,
                sender_actor: item.entry.sender_actor,
                state_ver: if tag == RUN_TAG_WATCH_REVOKED { u64::MAX } else { 1 },
                ctx,
            }
        } else {
            RunInput {
                msg_bytes: item.entry.payload,
                msg_any: None,
                batch_bytes: Vec::new(),
                batch_any: Vec::new(),
                batch_senders: Vec::new(),
                missed: item.entry.missed,
                sender_actor: item.entry.sender_actor,
                state_ver: if tag == RUN_TAG_WATCH_REVOKED { u64::MAX } else { 1 },
                ctx,
            }
        };
        let prev_actor = CUR_ACTOR.with(|c| c.replace(actor_id));
        let fut = self.f.call_async(&mut self.st, &mut input, &NoStaged);
        CUR_ACTOR.with(|c| c.set(prev_actor));
        let _ = spawn_task(TaskEntry {
            actor_id,
            is_bg_task: false,
            token: item.entry.token,
            extra_tokens: item.extra_tokens,
            out_handle: self.out_handle,
            pass_enabled: self.pass_enabled,
            fut,
        });
    }
}

impl<F, M> Runner for AsyncGuestRunner<F, M>
where
    F: Handler<M>,
{
    fn deliver(&mut self, idx: u32, ver: u64, b: &[u8]) {
        F::deliver_bytes(&mut self.st, idx, ver, b);
    }

    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        if self.busy {
            if self.is_batch
                && let Some(prev) = self.queue.back_mut()
                && try_coalesce_batch(
                    CoalesceTarget {
                        prev_tag: prev.entry.tag,
                        prev_extra_tokens: &mut prev.extra_tokens,
                        prev_batch_items: &mut prev.entry.batch_items,
                        prev_sender_actor: &mut prev.entry.sender_actor,
                        prev_sender_mod_name: &mut prev.sender_mod_name,
                        prev_sender_mod_err: &mut prev.sender_mod_err,
                    },
                    &entry,
                )
            {
                return RunResult::Pending;
            }
            let sender_mod_name = entry.sender_mod_name.as_deref().map(Arc::<str>::from);
            let sender_mod_err = entry.sender_mod_err.as_deref().map(Arc::<str>::from);
            self.queue.push_back(AsyncQueuedItem {
                entry,
                extra_tokens: Vec::new(),
                sender_mod_name,
                sender_mod_err,
            });
            return RunResult::Pending;
        }
        let sender_mod_name = entry.sender_mod_name.as_deref().map(Arc::<str>::from);
        let sender_mod_err = entry.sender_mod_err.as_deref().map(Arc::<str>::from);
        self.start_one(
            actor_id,
            AsyncQueuedItem {
                entry,
                extra_tokens: Vec::new(),
                sender_mod_name,
                sender_mod_err,
            },
        );
        RunResult::Pending
    }

    fn cancel_queued(&mut self) {
        self.busy = false;
        while let Some(item) = self.queue.pop_front() {
            if item.entry.token != 0 {
                write_reply_call_err(item.entry.token, &CallError::Stopped);
            }
            for et in item.extra_tokens {
                if et != 0 {
                    write_reply_call_err(et, &CallError::Stopped);
                }
            }
        }
    }

    fn on_task_done(&mut self, actor_id: u32) {
        self.busy = false;
        if let Some(item) = self.queue.pop_front() {
            self.start_one(actor_id, item);
        }
    }
}

struct GroupQueuedItem {
    entry: RunActorEntry,
    extra_tokens: Vec<u64>,
    sender_mod_name: Option<Arc<str>>,
    sender_mod_err: Option<Arc<str>>,
    state_ver: u64,
}

struct ExtraStateOuts(Vec<(u64, Vec<u8>)>);

type AsyncFinisher<W> = Box<dyn FnOnce(W, bool, Vec<u8>) -> RetOutcome + Send>;

trait GuestGroupHost: 'static {
    type Working: Send + 'static;
    type Looks: Copy + Send + Sync + 'static;

    fn load(&self) -> Result<Option<Self::Working>, CallError>;
    fn publish_sync(&self, working: &Self::Working, looks: Self::Looks, pass_enabled: bool) -> Result<(), CallError>;
    fn make_async_finisher(&self, looks: Self::Looks) -> AsyncFinisher<Self::Working>;
    fn single_out_handle(&self) -> Option<u64>;
}

struct SingleGuestHost<S: StateKind + Codec> {
    handle: u64,
    _t: PhantomData<fn() -> S>,
}

impl<S: StateKind + Codec> GuestGroupHost for SingleGuestHost<S> {
    type Working = GroupState<S>;
    type Looks = bool;

    fn load(&self) -> Result<Option<GroupState<S>>, CallError> {
        Ok(read_slot_typed::<S>(self.handle, 0)?.map(GroupState::Own))
    }

    fn publish_sync(&self, working: &GroupState<S>, looks: bool, _pass_enabled: bool) -> Result<(), CallError> {
        if !looks && let GroupState::Own(new_state) = working {
            publish_typed::<S>(self.handle, 0, new_state)?;
        }
        Ok(())
    }

    fn make_async_finisher(&self, looks: bool) -> AsyncFinisher<GroupState<S>> {
        Box::new(move |new_state, should_pub, reply_bytes| RetOutcome::Ok {
            state_out: match new_state {
                GroupState::Own(new_state) if should_pub && !looks => {
                    crate::state_check::check_state(&new_state);
                    Some(new_state.to_bytes())
                }
                _ => None,
            },
            state_any: None,
            reply_out: Some(reply_bytes),
            reply_any: None,
        })
    }

    fn single_out_handle(&self) -> Option<u64> {
        Some(self.handle)
    }
}

struct PairGuestHost<A: StateKind + Codec, B: StateKind + Codec> {
    handle_a: u64,
    handle_b: u64,
    _t: PhantomData<fn() -> (A, B)>,
}

impl<A: StateKind + Codec, B: StateKind + Codec> GuestGroupHost for PairGuestHost<A, B> {
    type Working = PairGroupState<A, B>;
    type Looks = (bool, bool);

    fn load(&self) -> Result<Option<PairGroupState<A, B>>, CallError> {
        let Some(a) = read_slot_typed::<A>(self.handle_a, 0)? else {
            return Ok(None);
        };
        let Some(b) = read_slot_typed::<B>(self.handle_b, 0)? else {
            return Ok(None);
        };
        Ok(Some((GroupState::Own(a), GroupState::Own(b))))
    }

    fn publish_sync(
        &self,
        working: &PairGroupState<A, B>,
        looks: (bool, bool),
        pass_enabled: bool,
    ) -> Result<(), CallError> {
        let pub_a = !looks.0;
        let pub_b = !looks.1;
        if pub_a && pub_b && pass_enabled {
            let has_pass = GUEST_PASS.with(|p| {
                let w = &p.borrow().topo.watchers_of;
                w.contains_key(&self.handle_a) || w.contains_key(&self.handle_b)
            });
            if has_pass {
                if let (GroupState::Own(a), GroupState::Own(b)) = working {
                    let (wa, ga) = unpack_raw(self.handle_a);
                    let (wb, gb) = unpack_raw(self.handle_b);
                    check_slot_writer(wa, ga, false)?;
                    check_slot_writer(wb, gb, false)?;
                    crate::state_check::check_state(a);
                    crate::state_check::check_state(b);
                    let ba = a.to_bytes();
                    let bb = b.to_bytes();
                    let (ha, hb) = (self.handle_a, self.handle_b);
                    GUEST_PASS.with(|p| {
                        p.borrow_mut().run_pass(&[ha, hb], vec![(ha, ba), (hb, bb)]);
                    });
                }
                return Ok(());
            }
        }
        if pub_a && let GroupState::Own(a) = &working.0 {
            publish_typed::<A>(self.handle_a, 0, a)?;
        }
        if pub_b && let GroupState::Own(b) = &working.1 {
            publish_typed::<B>(self.handle_b, 0, b)?;
        }
        Ok(())
    }

    fn make_async_finisher(&self, looks: (bool, bool)) -> AsyncFinisher<PairGroupState<A, B>> {
        let ha = self.handle_a;
        let hb = self.handle_b;
        Box::new(move |new_state, should_pub, reply_bytes| {
            let mut outs = Vec::new();
            if should_pub {
                if !looks.0
                    && let GroupState::Own(a) = new_state.0
                {
                    crate::state_check::check_state(&a);
                    outs.push((ha, a.to_bytes()));
                }
                if !looks.1
                    && let GroupState::Own(b) = new_state.1
                {
                    crate::state_check::check_state(&b);
                    outs.push((hb, b.to_bytes()));
                }
            }
            let state_any: Option<Box<dyn std::any::Any + Send + Sync>> = if outs.is_empty() {
                None
            } else {
                Some(Box::new(ExtraStateOuts(outs)))
            };
            RetOutcome::Ok {
                state_out: None,
                state_any,
                reply_out: Some(reply_bytes),
                reply_any: None,
            }
        })
    }

    fn single_out_handle(&self) -> Option<u64> {
        None
    }
}

struct GroupGuestRunner<H: GuestGroupHost> {
    host: H,
    pass_enabled: bool,
    members: Vec<ErasedGroupMember<H::Working, H::Looks>>,
    member_state_ver: Vec<u64>,
    dep_map: Vec<(usize, u32)>,
    busy: bool,
    queue: VecDeque<GroupQueuedItem>,
}

impl<H: GuestGroupHost> GroupGuestRunner<H> {
    fn dispatch_one(&mut self, actor_id: u32, item: GroupQueuedItem, from_queue: bool) -> RunResult {
        let member = item.entry.member_idx;
        let tag = item.entry.tag;
        let token = item.entry.token;
        let extra_tokens = item.extra_tokens;

        let complete_queued_err = |status: u8, payload: &[u8]| {
            if from_queue {
                if token != 0 {
                    OUTBOX.with(|o| o.borrow_mut().write_reply_raw(token, status, payload));
                }
                for &et in &extra_tokens {
                    if et != 0 {
                        OUTBOX.with(|o| o.borrow_mut().write_reply_raw(et, status, payload));
                    }
                }
            }
        };

        let Some(m) = self.members.get_mut(member as usize) else {
            let err = format!("unknown group member {member}").into_bytes();
            complete_queued_err(REPLY_STATUS_TEXT_ERR, &err);
            return RunResult::SyncErr(REPLY_STATUS_TEXT_ERR, err);
        };
        let mut cur_state = match self.host.load() {
            Ok(Some(v)) => v,
            Ok(None) => {
                let err = b"group state slot empty".to_vec();
                complete_queued_err(REPLY_STATUS_TEXT_ERR, &err);
                return RunResult::SyncErr(REPLY_STATUS_TEXT_ERR, err);
            }
            Err(e) => {
                let eb = e.to_bytes();
                complete_queued_err(REPLY_STATUS_CALL_ERR, &eb);
                return RunResult::SyncErr(REPLY_STATUS_CALL_ERR, eb);
            }
        };

        let ctx = Ctx {
            actor_id: u64::from(actor_id),
            sender_mod_name: item.sender_mod_name,
            sender_mod_err: item.sender_mod_err,
        };
        let mut input = if m.is_batch {
            let (batch_bytes, batch_senders) = unpack_batch_items(item.entry.batch_items);
            RunInput {
                msg_bytes: Vec::new(),
                msg_any: None,
                batch_bytes,
                batch_any: Vec::new(),
                batch_senders,
                missed: item.entry.missed,
                sender_actor: item.entry.sender_actor,
                state_ver: item.state_ver,
                ctx,
            }
        } else {
            let trig_any: Option<Box<dyn std::any::Any + Send>> = if m.window_id != 0 {
                Some(Box::new((m.window_id, m.msg_slot_id, m.trigger_intern)))
            } else if m.pattern_id != 0 {
                Some(Box::new(m.pattern_id))
            } else {
                None
            };
            RunInput {
                msg_bytes: item.entry.payload,
                msg_any: trig_any,
                batch_bytes: Vec::new(),
                batch_any: Vec::new(),
                batch_senders: Vec::new(),
                missed: item.entry.missed,
                sender_actor: item.entry.sender_actor,
                state_ver: item.state_ver,
                ctx,
            }
        };

        let looks_only = m.looks_only;
        if m.is_async {
            self.busy = true;
            let prev_actor = CUR_ACTOR.with(|c| c.replace(actor_id));
            let fut = (m.run_async)(cur_state, &mut input, &NoStaged);
            CUR_ACTOR.with(|c| c.set(prev_actor));
            let out_handle = self.host.single_out_handle();
            let finish_fn = self.host.make_async_finisher(looks_only);
            let wrapped: BoxFuture<'static, RetOutcome> = Box::pin(async move {
                let (new_state, res) = fut.await;
                match res {
                    Ok((should_pub, reply_bytes, _)) => finish_fn(new_state, should_pub, reply_bytes),
                    Err(e) => RetOutcome::Err(e),
                }
            });
            let _ = spawn_task(TaskEntry {
                actor_id,
                is_bg_task: false,
                token,
                extra_tokens,
                out_handle,
                pass_enabled: self.pass_enabled,
                fut: wrapped,
            });
            return RunResult::Pending;
        }

        let save = begin_turn_save();
        match (m.run)(&mut cur_state, &mut input, &NoStaged) {
            Ok((should_pub, reply_bytes, _)) => {
                if should_pub && let Err(e) = self.host.publish_sync(&cur_state, looks_only, self.pass_enabled) {
                    rollback_turn_save(save);
                    discard_actor_staged_tasks(actor_id);
                    OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
                    let eb = e.to_bytes();
                    complete_queued_err(REPLY_STATUS_CALL_ERR, &eb);
                    return RunResult::SyncErr(REPLY_STATUS_CALL_ERR, eb);
                }
                commit_turn_save(save);
                release_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
                let st = if tag == RUN_TAG_ONEWAY {
                    REPLY_STATUS_ONEWAY_OK
                } else {
                    REPLY_STATUS_OK
                };
                if from_queue {
                    if token != 0 {
                        OUTBOX.with(|o| o.borrow_mut().write_reply_raw(token, st, &reply_bytes));
                    }
                    for et in extra_tokens {
                        if et != 0 {
                            OUTBOX.with(|o| o.borrow_mut().write_reply_raw(et, st, &reply_bytes));
                        }
                    }
                }
                RunResult::SyncOk(st, reply_bytes)
            }
            Err(HandlerErr::Call(ce)) => {
                rollback_turn_save(save);
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
                let eb = ce.to_bytes();
                complete_queued_err(REPLY_STATUS_CALL_ERR, &eb);
                RunResult::SyncErr(REPLY_STATUS_CALL_ERR, eb)
            }
            Err(HandlerErr::Text(s)) => {
                rollback_turn_save(save);
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
                let eb = s.into_bytes();
                complete_queued_err(REPLY_STATUS_TEXT_ERR, &eb);
                RunResult::SyncErr(REPLY_STATUS_TEXT_ERR, eb)
            }
        }
    }
}

impl<H: GuestGroupHost> Runner for GroupGuestRunner<H> {
    fn deliver(&mut self, idx: u32, ver: u64, b: &[u8]) {
        if let Some(&(midx, pidx)) = self.dep_map.get(idx as usize)
            && let Some(m) = self.members.get_mut(midx)
        {
            (m.deliver_bytes)(pidx, ver, b);
        }
    }

    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        let member = entry.member_idx;
        let tag = entry.tag;
        let state_ver = if tag == RUN_TAG_WATCH_REVOKED {
            u64::MAX
        } else if tag == RUN_TAG_WATCH {
            if let Some(v) = self.member_state_ver.get_mut(member as usize) {
                if *v == u64::MAX {
                    *v = 1;
                } else {
                    *v = v.saturating_add(1).min(u64::MAX - 1);
                }
                *v
            } else {
                1
            }
        } else {
            0
        };
        if self.busy {
            if tag == RUN_TAG_WATCH || tag == RUN_TAG_WATCH_REVOKED {
                self.queue.retain(|q| {
                    !((q.entry.tag == RUN_TAG_WATCH || q.entry.tag == RUN_TAG_WATCH_REVOKED)
                        && q.entry.member_idx == member)
                });
            } else if self.members.get(member as usize).is_some_and(|m| m.is_batch)
                && let Some(prev) = self.queue.back_mut()
                && prev.entry.member_idx == member
                && try_coalesce_batch(
                    CoalesceTarget {
                        prev_tag: prev.entry.tag,
                        prev_extra_tokens: &mut prev.extra_tokens,
                        prev_batch_items: &mut prev.entry.batch_items,
                        prev_sender_actor: &mut prev.entry.sender_actor,
                        prev_sender_mod_name: &mut prev.sender_mod_name,
                        prev_sender_mod_err: &mut prev.sender_mod_err,
                    },
                    &entry,
                )
            {
                return RunResult::Pending;
            }
            let sender_mod_name = entry.sender_mod_name.as_deref().map(Arc::<str>::from);
            let sender_mod_err = entry.sender_mod_err.as_deref().map(Arc::<str>::from);
            self.queue.push_back(GroupQueuedItem {
                entry,
                extra_tokens: Vec::new(),
                sender_mod_name,
                sender_mod_err,
                state_ver,
            });
            return RunResult::Pending;
        }
        let sender_mod_name = entry.sender_mod_name.as_deref().map(Arc::<str>::from);
        let sender_mod_err = entry.sender_mod_err.as_deref().map(Arc::<str>::from);
        self.dispatch_one(
            actor_id,
            GroupQueuedItem {
                entry,
                extra_tokens: Vec::new(),
                sender_mod_name,
                sender_mod_err,
                state_ver,
            },
            false,
        )
    }

    fn cancel_queued(&mut self) {
        self.busy = false;
        while let Some(item) = self.queue.pop_front() {
            if item.entry.token != 0 {
                write_reply_call_err(item.entry.token, &CallError::Stopped);
            }
            for et in item.extra_tokens {
                if et != 0 {
                    write_reply_call_err(et, &CallError::Stopped);
                }
            }
        }
    }

    fn on_task_done(&mut self, actor_id: u32) {
        self.busy = false;
        while let Some(item) = self.queue.pop_front() {
            let res = self.dispatch_one(actor_id, item, true);
            if matches!(res, RunResult::Pending) {
                break;
            }
        }
    }
}

type FamilyEachBuildFn<S> = Box<dyn FnMut(<S as Kind>::Key, Read<S>, &mut Setup) -> Result<(), SetupError>>;

struct FamilyEachGuestRunner<S: StateKind + Codec>
where
    S::Key: Ord,
{
    fam: FamilyRead<S>,
    build_one: FamilyEachBuildFn<S>,
    active: BTreeMap<Vec<u8>, PluginHandle>,
    pass_mode: PassMode,
}

impl<S: StateKind + Codec> Runner for FamilyEachGuestRunner<S>
where
    S::Key: Ord,
{
    fn deliver(&mut self, _idx: u32, _ver: u64, _b: &[u8]) {}
    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::<(Vec<u8>, Option<Vec<u8>>)>::from_bytes(&entry.payload)
            .unwrap_or_else(|_| {
                Vec::<Vec<u8>>::from_bytes(&entry.payload)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|k| (k, None))
                    .collect()
            });
        let mut current = BTreeSet::new();
        for (kb, seeded_val) in rows {
            current.insert(kb.clone());
            if !self.active.contains_key(&kb)
                && let Ok(k) = S::Key::decode_key(&kb)
                && let Ok(raw) = open_family_member_local(self.fam.fh, S::NAME, SHAPE_STATE, &kb, seeded_val)
            {
                let intern = intern_handle_ns_fp(
                    std::borrow::Cow::Borrowed(S::NAME),
                    SHAPE_STATE,
                    Vec::new(),
                    kb.clone(),
                    S::KIND_FP,
                    raw,
                );
                let item_read = Read {
                    raw,
                    intern,
                    _t: PhantomData,
                };
                let scope_pfx = format!("fe:{}:{kb:?}", S::NAME);
                let mut setup = Setup {
                    pass_mode: self.pass_mode,
                    errors: Vec::new(),
                    imp: GuestSetupInner::new_with_scope(scope_pfx.clone(), self.pass_mode),
                };
                let prev_scope = SETUP_SCOPE.with(|c| c.borrow_mut().replace(scope_pfx));
                let prev_in_setup = IN_SETUP.with(|s| s.replace(true));
                let res = (self.build_one)(k, item_read, &mut setup);
                IN_SETUP.with(|s| s.set(prev_in_setup));
                SETUP_SCOPE.with(|c| *c.borrow_mut() = prev_scope);
                let h = setup.imp.finish(format!("for_each_in:{}", S::NAME));
                if res.is_ok() && setup.errors.is_empty() {
                    if self.pass_mode == PassMode::Enabled {
                        let ext_res = GUEST_PASS.with(|p| {
                            let mut p = p.borrow_mut();
                            let r = p.sync_external_watchers();
                            if r.is_ok() {
                                p.run_initial_pass();
                            }
                            r
                        });
                        if ext_res.is_err() {
                            h.remove();
                            continue;
                        }
                    }
                    self.active.insert(kb, h);
                } else {
                    h.remove();
                }
            }
        }
        let gone: Vec<Vec<u8>> = self
            .active
            .keys()
            .filter(|kb| !current.contains(*kb))
            .cloned()
            .collect();
        for kb in gone {
            if let Some(h) = self.active.remove(&kb) {
                h.remove();
            }
        }
        OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
        RunResult::SyncOk(REPLY_STATUS_OK, Vec::new())
    }
    fn cancel_queued(&mut self) {
        let old = std::mem::take(&mut self.active);
        for (_, h) in old {
            h.remove();
        }
    }
}

type FamilyEveryKeyBuildFn<K> = Box<dyn FnMut(<K as Kind>::Key, &mut Setup)>;

struct FamilyGuestRunner<K: Kind> {
    build_one: FamilyEveryKeyBuildFn<K>,
    active: BTreeMap<Vec<u8>, PluginHandle>,
    pass_mode: PassMode,
}

impl<K: Kind> Runner for FamilyGuestRunner<K> {
    fn deliver(&mut self, _idx: u32, _ver: u64, _b: &[u8]) {}
    fn run(&mut self, actor_id: u32, entry: RunActorEntry) -> RunResult {
        let keys: Vec<Vec<u8>> = Vec::<(Vec<u8>, Option<Vec<u8>>)>::from_bytes(&entry.payload)
            .map(|rows| rows.into_iter().map(|(kb, _)| kb).collect())
            .unwrap_or_else(|_| Vec::<Vec<u8>>::from_bytes(&entry.payload).unwrap_or_default());
        let mut current = BTreeSet::new();
        for kb in keys {
            current.insert(kb.clone());
            if !self.active.contains_key(&kb)
                && let Ok(k) = K::Key::decode_key(&kb)
            {
                let scope_pfx = format!("fk:{}:{kb:?}", K::NAME);
                let mut setup = Setup {
                    pass_mode: self.pass_mode,
                    errors: Vec::new(),
                    imp: GuestSetupInner::new_with_scope(scope_pfx.clone(), self.pass_mode),
                };
                let prev_scope = SETUP_SCOPE.with(|c| c.borrow_mut().replace(scope_pfx));
                let prev_in_setup = IN_SETUP.with(|s| s.replace(true));
                (self.build_one)(k, &mut setup);
                IN_SETUP.with(|s| s.set(prev_in_setup));
                SETUP_SCOPE.with(|c| *c.borrow_mut() = prev_scope);
                let h = setup.imp.finish(format!("for_every_key:{}", K::NAME));
                if self.pass_mode == PassMode::Enabled {
                    GUEST_PASS.with(|p| {
                        let mut p = p.borrow_mut();
                        let _ = p.sync_external_watchers();
                        p.run_initial_pass();
                    });
                }
                self.active.insert(kb, h);
            }
        }
        let gone: Vec<Vec<u8>> = self
            .active
            .keys()
            .filter(|kb| !current.contains(*kb))
            .cloned()
            .collect();
        for kb in gone {
            if let Some(h) = self.active.remove(&kb) {
                h.remove();
            }
        }
        OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
        RunResult::SyncOk(REPLY_STATUS_OK, Vec::new())
    }
    fn cancel_queued(&mut self) {
        let old = std::mem::take(&mut self.active);
        for (_, h) in old {
            h.remove();
        }
    }
}

fn write_reply_call_err(token: u64, err: &CallError) {
    OUTBOX.with(|o| {
        o.borrow_mut().write_reply(token, REPLY_STATUS_CALL_ERR, err);
    });
}

// Guest executor and stop-before-reclaim

struct TaskEntry {
    actor_id: u32,
    is_bg_task: bool,
    token: u64,
    extra_tokens: Vec<u64>,
    out_handle: Option<u64>,
    pass_enabled: bool,
    fut: BoxFuture<'static, RetOutcome>,
}

fn spawn_task(entry: TaskEntry) -> usize {
    let idx = TASKS.with(|ts| {
        let mut ts = ts.borrow_mut();
        while let Some(i) = FREE_TASKS.with(|f| f.borrow_mut().pop()) {
            if let Some(slot) = ts.get_mut(i) {
                *slot = Some(entry);
                return i;
            }
        }
        ts.push(Some(entry));
        ts.len().saturating_sub(1)
    });
    READY.with(|r| r.borrow_mut().push(idx));
    idx
}

fn raw_waker(idx: usize) -> RawWaker {
    fn clone(p: *const ()) -> RawWaker {
        raw_waker(p as usize)
    }
    fn wake(p: *const ()) {
        READY.with(|r| r.borrow_mut().push(p as usize));
    }
    fn drop(_: *const ()) {}
    static VT: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, drop);
    RawWaker::new(idx as *const (), &VT)
}

fn complete_async_outcome(
    actor_id: u32,
    token: u64,
    extra_tokens: &[u64],
    out_handle: Option<u64>,
    pass_enabled: bool,
    save: StagedTurnSave,
    outcome: RetOutcome,
) {
    match outcome {
        RetOutcome::Ok {
            state_out,
            state_any,
            reply_out,
            ..
        } => {
            if let Some(extra) = state_any.and_then(|a| a.downcast::<ExtraStateOuts>().ok()) {
                let outs = extra.0;
                if !outs.is_empty() {
                    let prev_actor = CUR_ACTOR.with(|c| c.replace(actor_id));
                    if pass_enabled {
                        let seeds: Vec<u64> = outs.iter().map(|(h, _)| *h).collect();
                        GUEST_PASS.with(|p| {
                            p.borrow_mut().run_pass(&seeds, outs);
                        });
                    } else {
                        for (oh, sbytes) in outs {
                            let (wid, _) = unpack_raw(oh);
                            OUTBOX.with(|o| {
                                o.borrow_mut().write_publish_raw(actor_id, wid, false, &sbytes);
                            });
                            SLOTS.with(|s| {
                                if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                                    && let Some(e) = cell.entry.as_mut()
                                {
                                    let first = !e.has_staged;
                                    if first {
                                        e.prev_has_value = e.has_value;
                                        e.has_staged = true;
                                        DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().push(wid));
                                    }
                                    e.staged_bytes.clear();
                                    e.staged_bytes.extend_from_slice(&sbytes);
                                    e.status = Status::Ready;
                                }
                            });
                        }
                    }
                    CUR_ACTOR.with(|c| c.set(prev_actor));
                }
            } else if let (Some(oh), Some(sbytes)) = (out_handle, state_out) {
                let prev_actor = CUR_ACTOR.with(|c| c.replace(actor_id));
                if pass_enabled {
                    GUEST_PASS.with(|p| {
                        p.borrow_mut().run_pass(&[oh], vec![(oh, sbytes)]);
                    });
                } else {
                    let (wid, _) = unpack_raw(oh);
                    OUTBOX.with(|o| {
                        o.borrow_mut().write_publish_raw(actor_id, wid, false, &sbytes);
                    });
                    SLOTS.with(|s| {
                        if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                            && let Some(e) = cell.entry.as_mut()
                        {
                            let first = !e.has_staged;
                            if first {
                                e.prev_has_value = e.has_value;
                                e.has_staged = true;
                                DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().push(wid));
                            }
                            e.staged_bytes.clear();
                            e.staged_bytes.extend_from_slice(&sbytes);
                            e.status = Status::Ready;
                        }
                    });
                }
                CUR_ACTOR.with(|c| c.set(prev_actor));
            }
            commit_turn_save(save);
            if actor_id != 0 {
                release_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, true));
            }
            let b = reply_out.unwrap_or_default();
            if token != 0 {
                OUTBOX.with(|o| o.borrow_mut().write_reply_raw(token, REPLY_STATUS_OK, &b));
            }
            for &et in extra_tokens {
                if et != 0 {
                    OUTBOX.with(|o| o.borrow_mut().write_reply_raw(et, REPLY_STATUS_OK, &b));
                }
            }
        }
        RetOutcome::Err(HandlerErr::Call(ce)) => {
            rollback_turn_save(save);
            if actor_id != 0 {
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
            }
            if token != 0 {
                write_reply_call_err(token, &ce);
            }
            for &et in extra_tokens {
                if et != 0 {
                    write_reply_call_err(et, &ce);
                }
            }
        }
        RetOutcome::Err(HandlerErr::Text(s)) => {
            rollback_turn_save(save);
            if actor_id != 0 {
                discard_actor_staged_tasks(actor_id);
                OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(actor_id, false));
            }
            let bytes = s.as_bytes();
            if token != 0 {
                OUTBOX.with(|o| {
                    o.borrow_mut().write_reply_raw(token, REPLY_STATUS_TEXT_ERR, bytes);
                });
            }
            for &et in extra_tokens {
                if et != 0 {
                    OUTBOX.with(|o| {
                        o.borrow_mut().write_reply_raw(et, REPLY_STATUS_TEXT_ERR, bytes);
                    });
                }
            }
        }
    }
}

fn poll_tasks() {
    let was_in_poll = IN_POLL_TASKS.with(|f| f.replace(true));
    loop {
        let Some(idx) = READY.with(|r| r.borrow_mut().pop()) else {
            IN_POLL_TASKS.with(|f| f.set(was_in_poll));
            return;
        };
        let taken = TASKS.with(|ts| ts.borrow_mut().get_mut(idx).and_then(Option::take));
        let Some(mut entry) = taken else {
            continue;
        };
        let prev_cur = CUR_ACTOR.with(|c| c.replace(entry.actor_id));
        let prev_bg = IN_BG_TASK.with(|b| b.replace(entry.is_bg_task));
        let prev_node = CUR_NODE_SCOPE.with(|c| c.borrow_mut().take());
        let save = begin_turn_save();
        let w = unsafe { Waker::from_raw(raw_waker(idx)) };
        let mut cx = Context::from_waker(&w);
        let poll_res = entry.fut.as_mut().poll(&mut cx);
        CUR_NODE_SCOPE.with(|c| *c.borrow_mut() = prev_node);
        IN_BG_TASK.with(|b| b.set(prev_bg));
        CUR_ACTOR.with(|c| c.set(prev_cur));

        match poll_res {
            Poll::Pending => {
                let was_self_stopped = SELF_STOPPING.with(|s| s.get() == Some(entry.actor_id));
                if was_self_stopped {
                    SELF_STOPPING.with(|s| s.set(None));
                    rollback_turn_save(save);
                    FREE_TASKS.with(|f| f.borrow_mut().push(idx));
                    let aid = entry.actor_id;
                    let is_bg = entry.is_bg_task;
                    let tok = entry.token;
                    let extra_toks = std::mem::take(&mut entry.extra_tokens);
                    drop(entry);
                    if aid != 0 {
                        discard_actor_staged_tasks(aid);
                        OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(aid, false));
                        if is_bg {
                            LIVE_BG_ACTORS.with(|s| {
                                s.borrow_mut().remove(&aid);
                            });
                            OUTBOX.with(|o| o.borrow_mut().write_stop_actor(aid));
                        }
                    }
                    if tok != 0 {
                        write_reply_call_err(tok, &CallError::Stopped);
                    }
                    for et in extra_toks {
                        if et != 0 {
                            write_reply_call_err(et, &CallError::Stopped);
                        }
                    }
                    if aid != 0
                        && let Some(mut r) = ACTORS.with(|a| a.borrow_mut().remove(&aid))
                    {
                        r.cancel_queued();
                        drop(r);
                    }
                } else {
                    commit_turn_save(save);
                    TASKS.with(|ts| {
                        if let Some(slot) = ts.borrow_mut().get_mut(idx) {
                            *slot = Some(entry);
                        }
                    });
                }
            }
            Poll::Ready(outcome) => {
                FREE_TASKS.with(|f| f.borrow_mut().push(idx));
                let aid = entry.actor_id;
                let is_bg = entry.is_bg_task;
                let tok = entry.token;
                let extra_toks = std::mem::take(&mut entry.extra_tokens);
                let oh = entry.out_handle;
                let pe = entry.pass_enabled;
                drop(entry);
                complete_async_outcome(aid, tok, &extra_toks, oh, pe, save, outcome);
                if is_bg && aid != 0 {
                    LIVE_BG_ACTORS.with(|s| {
                        s.borrow_mut().remove(&aid);
                    });
                    OUTBOX.with(|o| o.borrow_mut().write_stop_actor(aid));
                }
                if aid != 0 {
                    let runner = ACTORS.with(|a| a.borrow_mut().remove(&aid));
                    if let Some(mut r) = runner {
                        r.on_task_done(aid);
                        let self_stopped = SELF_STOPPING.with(|s| s.get() == Some(aid));
                        if self_stopped {
                            SELF_STOPPING.with(|s| s.set(None));
                            r.cancel_queued();
                            drop(r);
                        } else {
                            ACTORS.with(|a| a.borrow_mut().insert(aid, r));
                        }
                    }
                }
            }
        }
    }
}

pub(crate) fn stop_actor_ref(a: ActorRef) {
    if let Some(nid) = a.pass_node {
        GUEST_PASS.with(|p| {
            let mut p = p.borrow_mut();
            p.remove_node(nid);
            let _ = p.sync_external_watchers();
        });
    }
    let aid = a.id as u32;
    if aid == 0 {
        return;
    }

    let mut cancelled_tokens = Vec::new();
    let mut had_task = false;
    TASKS.with(|ts| {
        let mut ts = ts.borrow_mut();
        for (idx, slot) in ts.iter_mut().enumerate() {
            if slot.as_ref().is_some_and(|entry| entry.actor_id == aid)
                && let Some(entry) = slot.take()
            {
                had_task = true;
                if entry.token != 0 {
                    cancelled_tokens.push(entry.token);
                }
                for &et in &entry.extra_tokens {
                    if et != 0 {
                        cancelled_tokens.push(et);
                    }
                }
                drop(entry);
                FREE_TASKS.with(|f| f.borrow_mut().push(idx));
            }
        }
    });
    if had_task {
        discard_actor_staged_tasks(aid);
        OUTBOX.with(|o| o.borrow_mut().write_actor_turn_done(aid, false));
    }
    for tok in cancelled_tokens {
        write_reply_call_err(tok, &CallError::Stopped);
    }

    LIVE_BG_ACTORS.with(|b| {
        b.borrow_mut().remove(&aid);
    });
    ACTOR_SCOPE.with(|m| {
        m.borrow_mut().remove(&aid);
    });
    ACTOR_DECLARED_TARGETS.with(|m| {
        m.borrow_mut().remove(&aid);
    });
    SLOT_WATCHERS.with(|sw| {
        for list in sw.borrow_mut().values_mut() {
            list.retain(|(a_id, _)| *a_id != aid);
        }
    });
    SLOTS.with(|s| {
        for cell in s.borrow_mut().iter_mut() {
            if let Some(entry) = cell.entry.as_mut()
                && entry.owner_actor == aid
            {
                entry.producer_claimed = false;
                entry.owner_actor = 0;
            }
        }
    });
    FAMILIES.with(|f| {
        for cell in f.borrow_mut().iter_mut() {
            if let Some(entry) = cell.entry.as_mut()
                && entry.owner_actor == aid
            {
                entry.producer_claimed = false;
                entry.owner_actor = 0;
            }
        }
    });

    if (aid & 0x8000_0000) != 0 {
        // Synthetic `GUEST_PASS`-only node ID (`0x8000_0000 | nid`): never registered on the host
        // via `OP_SPAWN_ACTOR` (`sync_external_watchers` above already stopped any stale host
        // `ExtWatchBridge` actors and updated `OP_PASS_WATCHERS`).
        return;
    }

    if CUR_ACTOR.with(Cell::get) == aid {
        SELF_STOPPING.with(|s| s.set(Some(aid)));
    } else if let Some(mut runner) = ACTORS.with(|m| m.borrow_mut().remove(&aid)) {
        runner.cancel_queued();
        drop(runner);
    }

    OUTBOX.with(|o| o.borrow_mut().write_stop_actor(aid));
}

fn drop_slot_local(raw: u64, remove_owned: bool) {
    let (wid, g) = unpack_raw(raw);
    if wid == 0 {
        return;
    }
    let removed = SLOTS.with(|s| {
        let mut slots = s.borrow_mut();
        if let Some(cell) = slots.get_mut(wid as usize)
            && cell.generation == g
            && cell.entry.is_some()
        {
            cell.entry = None;
            cell.generation = next_gen(cell.generation);
            FREE_SLOTS.with(|f| f.borrow_mut().push(wid));
            true
        } else {
            false
        }
    });
    if removed {
        OUTBOX.with(|o| {
            let mut ob = o.borrow_mut();
            if remove_owned {
                ob.write_remove_slot(wid);
            } else {
                ob.write_drop_handle(wid);
            }
        });
    }
}

fn spawn_spec_v2(spec: &SpawnSpecV2) -> Result<u32, CallError> {
    let mut name_cost = 320u64.saturating_add(spec.name.len() as u64);
    for t in &spec.triggers {
        name_cost = name_cost.saturating_add(64 + t.kind.len() as u64 + t.key_bytes.len() as u64);
    }
    for d in &spec.deps {
        name_cost = name_cost.saturating_add(48 + d.kind.len() as u64 + d.key_bytes.len() as u64);
    }
    try_charge_turn_budget(name_cost, 64 + spec.name.len())?;

    let aid = NEXT_ACTOR_ID.with(|c| {
        let n = c.get();
        c.set(n.saturating_add(1).max(1));
        n
    });
    OUTBOX.with(|o| o.borrow_mut().write_spawn_actor(aid, spec));
    // Every spawned actor's declared `To<M>` targets must be visible to the guest-side sync `send`
    // gate immediately. `sync_external_watchers` spawns `ExtWatchBridge` actors after the
    // pass-target propagation loop, so inserting here keeps bridges from hitting
    // `UndeclaredSendTarget` on every update.
    if !spec.declared_send_targets.is_empty() {
        ACTOR_DECLARED_TARGETS.with(|m| {
            m.borrow_mut()
                .entry(aid)
                .or_default()
                .extend(spec.declared_send_targets.iter().copied());
        });
    }
    Ok(aid)
}

// GuestSetupInner and GuestPluginHandleInner

pub(crate) struct GuestPluginHandleInner {
    scope: String,
    actors: Vec<ActorRef>,
    owned_slots: Vec<u64>,
    opened_handles: Vec<u64>,
    children: Vec<PluginHandle>,
}

impl GuestPluginHandleInner {
    pub(crate) fn remove(mut self) {
        for ch in self.children.drain(..).rev() {
            ch.remove();
        }
        if !self.scope.is_empty() {
            let pfx = format!("{}\0*", self.scope);
            let cur_actor = CUR_ACTOR.with(Cell::get);
            OUTBOX.with(|o| o.borrow_mut().write_named_timer_cancel(cur_actor, false, &pfx));
        }
        for a in self.actors.drain(..).rev() {
            stop_actor_ref(a);
        }
        for s in self.owned_slots.drain(..).rev() {
            drop_slot_local(s, true);
        }
        for h in self.opened_handles.drain(..).rev() {
            drop_slot_local(h, false);
        }
    }
}

pub(crate) struct GuestSetupInner {
    scope: String,
    pass_mode: PassMode,
    actors: Vec<ActorRef>,
    owned_slots: Vec<u64>,
    opened_handles: Vec<u64>,
    children: Vec<PluginHandle>,
    optional_needs: BTreeSet<String>,
}

impl GuestSetupInner {
    pub(crate) fn new(pass_mode: PassMode) -> Self {
        Self::new_with_scope(String::new(), pass_mode)
    }

    pub(crate) fn new_with_scope(scope: String, pass_mode: PassMode) -> Self {
        Self {
            scope,
            pass_mode,
            actors: Vec::new(),
            owned_slots: Vec::new(),
            opened_handles: Vec::new(),
            children: Vec::new(),
            optional_needs: BTreeSet::new(),
        }
    }

    pub(crate) fn mark_optional_need(&mut self, kind: &str) {
        self.optional_needs.insert(kind.to_string());
    }

    pub(crate) fn set_pass_mode(&mut self, mode: PassMode) {
        self.pass_mode = mode;
    }

    pub(crate) fn declare_send_target(&mut self, actor: ActorRef, target_raw: u64, target_intern: u32) {
        let aid = actor.id as u32;
        if aid == 0 {
            return;
        }
        let Ok(h) = resolve_handle(target_raw, target_intern) else {
            return;
        };
        let (wid, _) = unpack_raw(h);
        if wid == 0 {
            return;
        }
        let inserted = ACTOR_DECLARED_TARGETS.with(|m| m.borrow_mut().entry(aid).or_default().insert(wid));
        if inserted && (aid & 0x8000_0000) == 0 {
            OUTBOX.with(|o| o.borrow_mut().write_declare_send_target(aid, wid));
        }
    }

    fn check_optional_need_param_mismatch(&self, metas: &[ParamMeta], errors: &mut Vec<SetupError>) -> bool {
        for m in metas {
            match *m {
                ParamMeta::Watch {
                    kind,
                    optional: false,
                    intern,
                    ..
                } => {
                    let (actual_kind, _, _, _) = intern_meta(intern, kind);
                    if self.optional_needs.contains(&actual_kind) || self.optional_needs.contains(kind) {
                        errors.push(SetupError::new(
                            actual_kind.clone(),
                            format!("plain required `Watch` cannot bind to optional need `{actual_kind}`"),
                            "use `OptWatch<S>` (or `Opt<S>`) for needs declared `optional`",
                        ));
                        return true;
                    }
                }
                ParamMeta::Dep {
                    kind,
                    optional: false,
                    intern,
                    ..
                } => {
                    let (actual_kind, _, _, _) = intern_meta(intern, kind);
                    if self.optional_needs.contains(&actual_kind) || self.optional_needs.contains(kind) {
                        errors.push(SetupError::new(
                            actual_kind.clone(),
                            format!("plain required `Dep` cannot bind to optional need `{actual_kind}`"),
                            "use `Opt<S>` (or `OptWatch<S>`) for needs declared `optional`",
                        ));
                        return true;
                    }
                }
                ParamMeta::WatchFamily {
                    kind,
                    optional: false,
                    intern,
                    ..
                }
                | ParamMeta::Window {
                    kind,
                    optional: false,
                    intern,
                    ..
                } => {
                    let (actual_kind, _, _, _) = intern_meta(intern, kind);
                    if self.optional_needs.contains(&actual_kind) || self.optional_needs.contains(kind) {
                        errors.push(SetupError::new(
                            actual_kind.clone(),
                            format!("plain required family watch/window cannot bind to optional need `{actual_kind}`"),
                            "use `OptWatchFamily<S>` / `OptWindow<S>` for family needs declared `optional`",
                        ));
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn open_owned<K: Kind>(&mut self, key_bytes: &[u8], private: bool, errors: &mut Vec<SetupError>) -> u64 {
        let sh = shape_id::<K::Shape>() as u8;
        let mut flags = OPEN_FLAG_DECLARE;
        if private {
            flags |= OPEN_FLAG_PRIVATE;
        }
        match open_slot_v2(K::NAME, sh, &[], key_bytes, flags, K::KIND_FP) {
            Ok(h) => {
                self.owned_slots.push(h);
                h
            }
            Err(e) => {
                errors.push(SetupError::new(
                    K::NAME,
                    e.to_string(),
                    "check module exports, kind version, or memory budget",
                ));
                0
            }
        }
    }

    pub(crate) fn state<S: StateKind + Codec>(
        &mut self,
        key: S::Key,
        private: bool,
        errors: &mut Vec<SetupError>,
    ) -> StateSlot<S> {
        let key_bytes = key.encode_key();
        let raw = self.open_owned::<S>(&key_bytes, private, errors);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(S::NAME),
            SHAPE_STATE,
            Vec::new(),
            key_bytes,
            S::KIND_FP,
            raw,
        );
        StateSlot {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn optional_state<S: StateKind + Codec>(
        &mut self,
        key: S::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<StateSlot<S>> {
        let key_bytes = key.encode_key();
        if !is_optional_export_granted(S::NAME, &key_bytes) {
            return None;
        }
        match open_slot_v2(
            S::NAME,
            SHAPE_STATE,
            &[],
            &key_bytes,
            OPEN_FLAG_DECLARE | OPEN_FLAG_OPTIONAL,
            S::KIND_FP,
        ) {
            Ok(raw) => {
                self.owned_slots.push(raw);
                let intern = intern_handle_ns_fp(
                    std::borrow::Cow::Borrowed(S::NAME),
                    SHAPE_STATE,
                    Vec::new(),
                    key_bytes,
                    S::KIND_FP,
                    raw,
                );
                Some(StateSlot {
                    raw,
                    intern,
                    _t: PhantomData,
                })
            }
            Err(e) => {
                errors.push(SetupError::new(
                    S::NAME,
                    e.to_string(),
                    "check optional export kind version or budget",
                ));
                None
            }
        }
    }

    pub(crate) fn message<M: RequestKind + Codec>(
        &mut self,
        key: M::Key,
        private: bool,
        errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let key_bytes = key.encode_key();
        let raw = self.open_owned::<M>(&key_bytes, private, errors);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(M::NAME),
            SHAPE_REQUEST,
            Vec::new(),
            key_bytes,
            M::KIND_FP,
            raw,
        );
        To {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn optional_message<M: RequestKind + Codec>(
        &mut self,
        key: M::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<To<M>>
    where
        M::Reply: Codec,
    {
        let key_bytes = key.encode_key();
        if !is_optional_export_granted(M::NAME, &key_bytes) {
            return None;
        }
        match open_slot_v2(
            M::NAME,
            SHAPE_REQUEST,
            &[],
            &key_bytes,
            OPEN_FLAG_DECLARE | OPEN_FLAG_OPTIONAL,
            M::KIND_FP,
        ) {
            Ok(raw) => {
                self.owned_slots.push(raw);
                let intern = intern_handle_ns_fp(
                    std::borrow::Cow::Borrowed(M::NAME),
                    SHAPE_REQUEST,
                    Vec::new(),
                    key_bytes,
                    M::KIND_FP,
                    raw,
                );
                Some(To {
                    raw,
                    intern,
                    _t: PhantomData,
                })
            }
            Err(e) => {
                errors.push(SetupError::new(
                    M::NAME,
                    e.to_string(),
                    "check optional export kind version or budget",
                ));
                None
            }
        }
    }

    pub(crate) fn message_in<M: RequestKind + Codec>(
        &mut self,
        scope: &Key,
        key: M::Key,
        _private: bool,
        errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let ns = scoped_msg_ns(&scope.to_wire_bytes());
        let key_bytes = key.encode_key();
        let fh = match open_family_v2(M::NAME, &ns, FAM_FLAG_MSG, M::KIND_FP) {
            Ok(h) => h,
            Err(e) => {
                errors.push(SetupError::new(
                    M::NAME,
                    e.to_string(),
                    "failed to open scoped message family",
                ));
                return To {
                    raw: 0,
                    intern: 0,
                    _t: PhantomData,
                };
            }
        };
        let raw = match open_family_member_local(fh, M::NAME, SHAPE_REQUEST, &key_bytes, None) {
            Ok(h) => {
                SLOTS.with(|s| {
                    if let Some(cell) = s.borrow_mut().get_mut(unpack_raw(h).0 as usize)
                        && let Some(e) = cell.entry.as_mut()
                    {
                        e.own = true;
                        e.status = Status::Ready;
                    }
                });
                self.owned_slots.push(h);
                h
            }
            Err(e) => {
                errors.push(SetupError::new(
                    M::NAME,
                    e.to_string(),
                    "failed to open scoped message slot",
                ));
                0
            }
        };
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(M::NAME),
            SHAPE_REQUEST,
            ns,
            key_bytes,
            M::KIND_FP,
            raw,
        );
        To {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn event<E: EventKind + Codec>(
        &mut self,
        key: E::Key,
        private: bool,
        errors: &mut Vec<SetupError>,
    ) -> Emit<E> {
        let key_bytes = key.encode_key();
        let raw = self.open_owned::<E>(&key_bytes, private, errors);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(E::NAME),
            SHAPE_EVENT,
            Vec::new(),
            key_bytes,
            E::KIND_FP,
            raw,
        );
        Emit {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn optional_event<E: EventKind + Codec>(
        &mut self,
        key: E::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<Emit<E>> {
        let key_bytes = key.encode_key();
        if !is_optional_export_granted(E::NAME, &key_bytes) {
            return None;
        }
        match open_slot_v2(
            E::NAME,
            SHAPE_EVENT,
            &[],
            &key_bytes,
            OPEN_FLAG_DECLARE | OPEN_FLAG_OPTIONAL,
            E::KIND_FP,
        ) {
            Ok(raw) => {
                self.owned_slots.push(raw);
                let intern = intern_handle_ns_fp(
                    std::borrow::Cow::Borrowed(E::NAME),
                    SHAPE_EVENT,
                    Vec::new(),
                    key_bytes,
                    E::KIND_FP,
                    raw,
                );
                Some(Emit {
                    raw,
                    intern,
                    _t: PhantomData,
                })
            }
            Err(e) => {
                errors.push(SetupError::new(
                    E::NAME,
                    e.to_string(),
                    "check optional export kind version or budget",
                ));
                None
            }
        }
    }

    pub(crate) fn import_state<S: StateKind + Codec>(&mut self, key: S::Key, _errors: &mut Vec<SetupError>) -> Read<S> {
        self.import_state_as::<S>(S::NAME, key, _errors)
    }

    pub(crate) fn import_state_as<S: StateKind + Codec>(
        &mut self,
        kind: &str,
        key: S::Key,
        _errors: &mut Vec<SetupError>,
    ) -> Read<S> {
        let key_bytes = key.encode_key();
        let is_opt = self.optional_needs.contains(kind) || is_optional_need_ungranted(kind, &key_bytes);
        let flags = if is_opt { OPEN_FLAG_OPTIONAL } else { 0 };
        let raw = match open_slot_v2(kind, SHAPE_STATE, &[], &key_bytes, flags, S::KIND_FP) {
            Ok(h) => {
                if is_opt && is_optional_need_ungranted(kind, &key_bytes) {
                    let (wid, _) = unpack_raw(h);
                    SLOTS.with(|s| {
                        if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                            && let Some(e) = cell.entry.as_mut()
                        {
                            e.status = Status::WaitingForPermission(vec![kind.to_string()]);
                            e.has_value = false;
                        }
                    });
                }
                self.opened_handles.push(h);
                h
            }
            Err(_) => 0,
        };
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Owned(kind.to_string()),
            SHAPE_STATE,
            Vec::new(),
            key_bytes,
            S::KIND_FP,
            raw,
        );
        Read {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn import_message<M: RequestKind + Codec>(&mut self, key: M::Key, errors: &mut Vec<SetupError>) -> To<M>
    where
        M::Reply: Codec,
    {
        self.import_message_as::<M>(M::NAME, key, errors)
    }

    pub(crate) fn import_message_as<M: RequestKind + Codec>(
        &mut self,
        kind: &str,
        key: M::Key,
        _errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let key_bytes = key.encode_key();
        let is_opt = self.optional_needs.contains(kind) || is_optional_need_ungranted(kind, &key_bytes);
        let flags = if is_opt { OPEN_FLAG_OPTIONAL } else { 0 };
        let raw = match open_slot_v2(kind, SHAPE_REQUEST, &[], &key_bytes, flags, M::KIND_FP) {
            Ok(h) => {
                self.opened_handles.push(h);
                h
            }
            Err(_) => 0,
        };
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Owned(kind.to_string()),
            SHAPE_REQUEST,
            Vec::new(),
            key_bytes,
            M::KIND_FP,
            raw,
        );
        To {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn import_event<E: EventKind + Codec>(
        &mut self,
        key: E::Key,
        errors: &mut Vec<SetupError>,
    ) -> EventRead<E> {
        self.import_event_as::<E>(E::NAME, key, errors)
    }

    pub(crate) fn import_event_as<E: EventKind + Codec>(
        &mut self,
        kind: &str,
        key: E::Key,
        _errors: &mut Vec<SetupError>,
    ) -> EventRead<E> {
        let key_bytes = key.encode_key();
        let is_opt = self.optional_needs.contains(kind) || is_optional_need_ungranted(kind, &key_bytes);
        let flags = if is_opt { OPEN_FLAG_OPTIONAL } else { 0 };
        let raw = match open_slot_v2(kind, SHAPE_EVENT, &[], &key_bytes, flags, E::KIND_FP) {
            Ok(h) => {
                self.opened_handles.push(h);
                h
            }
            Err(_) => 0,
        };
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Owned(kind.to_string()),
            SHAPE_EVENT,
            Vec::new(),
            key_bytes,
            E::KIND_FP,
            raw,
        );
        EventRead {
            raw,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn family_global<S: StateKind + Codec>(&self, _errors: &mut Vec<SetupError>) -> FamilyRead<S> {
        let is_opt = self.optional_needs.contains(S::NAME) || is_optional_need_ungranted(S::NAME, &[]);
        let flags = if is_opt { FAM_FLAG_OPTIONAL } else { 0 };
        let fh = open_family_v2(S::NAME, &[], flags, S::KIND_FP).unwrap_or(0);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(S::NAME),
            SHAPE_FAMILY,
            Vec::new(),
            Vec::new(),
            S::KIND_FP,
            fh,
        );
        FamilyRead {
            fh,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn family_in<S: StateKind + Codec>(&self, scope: &Key, errors: &mut Vec<SetupError>) -> FamilyRead<S> {
        self.family_in_as::<S>(S::NAME, scope, errors)
    }

    pub(crate) fn family_in_as<S: StateKind + Codec>(
        &self,
        kind: &str,
        scope: &Key,
        _errors: &mut Vec<SetupError>,
    ) -> FamilyRead<S> {
        let ns = managed_family_ns(&scope.to_wire_bytes());
        let is_opt = self.optional_needs.contains(kind) || is_optional_need_ungranted(kind, &[]);
        let flags = if is_opt { FAM_FLAG_OPTIONAL } else { 0 };
        let fh = open_family_v2(kind, &ns, flags, S::KIND_FP).unwrap_or(0);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Owned(kind.to_string()),
            SHAPE_FAMILY,
            ns,
            Vec::new(),
            S::KIND_FP,
            fh,
        );
        FamilyRead {
            fh,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn family_slot<S: StateKind + Codec + StateData>(
        &self,
        scope: &Key,
        errors: &mut Vec<SetupError>,
    ) -> FamilySlot<S> {
        let ns = managed_family_ns(&scope.to_wire_bytes());
        let resolved_kind = qualify_own_kind(S::NAME);
        let already_writable = FAMILIES.with(|f| {
            f.borrow().iter().any(|c| {
                c.entry
                    .as_ref()
                    .is_some_and(|e| e.writable && e.kind == resolved_kind && e.ns == ns)
            })
        });
        if already_writable {
            errors.push(SetupError::new(
                S::NAME,
                "duplicate writable `FamilySlot` for the same kind and scope",
                "ensure only one declaring plugin owns write access to this family",
            ));
            return FamilySlot {
                fh: 0,
                intern: 0,
                _t: PhantomData,
            };
        }
        let fh = match open_family_v2(S::NAME, &ns, FAM_FLAG_WRITABLE, S::KIND_FP) {
            Ok(h) => {
                SEEDED_FAMILIES_INIT.with(|sf| {
                    // Seed persisted log max seq if this family is a `LogSlot<S>`.
                    let _ = sf;
                });
                h
            }
            Err(e) => {
                errors.push(SetupError::new(
                    S::NAME,
                    e.to_string(),
                    "ensure only one declaring plugin owns write access to this family and its kind version matches",
                ));
                0
            }
        };
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(S::NAME),
            SHAPE_FAMILY,
            ns,
            Vec::new(),
            S::KIND_FP,
            fh,
        );
        FamilySlot {
            fh,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn init_log_seq_from_seed(&self, fh: u64, kind: &'static str, scope: &Key) {
        let ns = managed_family_ns(&scope.to_wire_bytes());
        let resolved = qualify_own_kind(kind);
        let (wid, _) = unpack_raw(fh);
        if wid == 0 {
            return;
        }
        LOG_SEQ.with(|m| {
            let mut map = m.borrow_mut();
            if let Some(&(_, _, max_seq)) = SEEDED_LOG_SEQ_CACHE
                .with(|c| {
                    c.borrow()
                        .iter()
                        .find(|(k, n, _)| (k == &resolved || k == kind) && n == &ns)
                        .cloned()
                })
                .as_ref()
            {
                map.entry((wid, kind)).or_insert(max_seq);
            }
        });
    }

    pub(crate) fn optional_family_slot<S: StateKind + Codec + StateData>(
        &self,
        scope: &Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<FamilySlot<S>> {
        if !is_optional_export_granted(S::NAME, &[]) {
            return None;
        }
        let ns = managed_family_ns(&scope.to_wire_bytes());
        match open_family_v2(S::NAME, &ns, FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL, S::KIND_FP) {
            Ok(fh) => {
                let intern = intern_handle_ns_fp(
                    std::borrow::Cow::Borrowed(S::NAME),
                    SHAPE_FAMILY,
                    ns,
                    Vec::new(),
                    S::KIND_FP,
                    fh,
                );
                Some(FamilySlot {
                    fh,
                    intern,
                    _t: PhantomData,
                })
            }
            Err(e) => {
                errors.push(SetupError::new(
                    S::NAME,
                    e.to_string(),
                    "check optional family export kind version or ownership",
                ));
                None
            }
        }
    }

    pub(crate) fn to_family_global<M: RequestKind + Codec>(&self) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        let is_opt = self.optional_needs.contains(M::NAME) || is_optional_need_ungranted(M::NAME, &[]);
        let flags = if is_opt {
            FAM_FLAG_MSG | FAM_FLAG_OPTIONAL
        } else {
            FAM_FLAG_MSG
        };
        let fh = open_family_v2(M::NAME, &[], flags, M::KIND_FP).unwrap_or(0);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(M::NAME),
            SHAPE_FAMILY,
            Vec::new(),
            Vec::new(),
            M::KIND_FP,
            fh,
        );
        ToFamily {
            fh,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn to_family_in<M: RequestKind + Codec>(&self, scope: &Key) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        let ns = scoped_msg_ns(&scope.to_wire_bytes());
        let is_opt = self.optional_needs.contains(M::NAME) || is_optional_need_ungranted(M::NAME, &[]);
        let flags = if is_opt {
            FAM_FLAG_MSG | FAM_FLAG_OPTIONAL
        } else {
            FAM_FLAG_MSG
        };
        let fh = open_family_v2(M::NAME, &ns, flags, M::KIND_FP).unwrap_or(0);
        let intern = intern_handle_ns_fp(
            std::borrow::Cow::Borrowed(M::NAME),
            SHAPE_FAMILY,
            ns,
            Vec::new(),
            M::KIND_FP,
            fh,
        );
        ToFamily {
            fh,
            intern,
            _t: PhantomData,
        }
    }

    pub(crate) fn register_window<S: StateKind + Codec>(
        &mut self,
        fam: FamilyRead<S>,
        mode: u8,
        limit: u32,
        spec_slot_raw: u64,
        range: RawKeyRange,
    ) -> WindowHandle<S> {
        let (fh_wid, _) = unpack_raw(fam.fh);
        let (spec_wid, _) = unpack_raw(spec_slot_raw);
        let (actual_kind, ns, _, _) = intern_meta(fam.intern, S::NAME);
        let optional = self.optional_needs.contains(&actual_kind) || self.optional_needs.contains(S::NAME);
        let wid = WINDOWS.with(|w| {
            let mut wins = w.borrow_mut();
            if wins.is_empty() {
                wins.push(GuestWindowData::default());
            }
            let id = wins.len() as u32;
            let resolved = qualify_own_kind(&actual_kind);
            let seeded = SEEDED_FAMILIES_INIT.with(|sf| {
                sf.borrow()
                    .iter()
                    .find(|(k, fns, _, _, _)| (k == &resolved || k == &actual_kind) && fns == &ns)
                    .cloned()
            });
            let init_data = if optional && is_optional_need_ungranted(&actual_kind, &[]) {
                GuestWindowData {
                    granted: false,
                    total_len: 0,
                    change_seq: 0,
                    rows: Arc::new(Vec::new()),
                }
            } else if let Some((_, _, total_len, change_seq, all_rows)) = seeded {
                let cap = limit as usize;
                let all_rows: Vec<(Vec<u8>, Vec<u8>)> =
                    all_rows.into_iter().filter(|(kb, _)| range.contains(kb)).collect();
                let slice: Vec<(Vec<u8>, Vec<u8>)> = if mode == WINDOW_MODE_TAIL {
                    let skip = all_rows.len().saturating_sub(cap);
                    all_rows.into_iter().skip(skip).collect()
                } else {
                    all_rows.into_iter().take(cap).collect()
                };
                GuestWindowData {
                    granted: true,
                    total_len,
                    change_seq,
                    rows: Arc::new(slice),
                }
            } else {
                GuestWindowData::default()
            };
            wins.push(init_data);
            id
        });
        OUTBOX.with(|o| {
            o.borrow_mut().write_register_window(&RegisterWindowOp {
                window_id: wid,
                fh: fh_wid,
                kind: &actual_kind,
                mode,
                limit,
                spec_slot_handle: spec_wid,
                optional,
                range,
            });
        });
        WindowHandle {
            window_id: wid,
            family: fam,
        }
    }

    pub(crate) fn register_pattern<K: Kind>(&mut self, pattern: &str, dir: &str) -> GrantedInstancesHandle<K> {
        let suffix = K::NAME.split_once('/').map_or(K::NAME, |(_, tail)| tail);
        let sh = shape_id::<K::Shape>() as u8;
        let pid = PATTERNS.with(|p| {
            let mut pats = p.borrow_mut();
            if pats.is_empty() {
                pats.push(GuestPatternData::default());
            }
            let id = pats.len() as u32;
            let seeded = INITIAL_PATTERNS_INIT.with(|ip| {
                ip.borrow()
                    .iter()
                    .find(|(pat, suf, d, _)| pat == pattern && suf == suffix && d == dir)
                    .map(|(_, _, _, insts)| insts.clone())
                    .unwrap_or_default()
            });
            pats.push(GuestPatternData {
                instances: Arc::new(seeded),
            });
            id
        });
        OUTBOX.with(|o| {
            o.borrow_mut().write_register_pattern(pid, pattern, suffix, sh, dir);
        });
        GrantedInstancesHandle {
            pattern_id: pid,
            _t: PhantomData,
        }
    }

    pub(crate) fn record_export(&mut self, name: &str, kind: &'static str, shape: &'static str, slot_id: u64) {
        let (wid, _) = unpack_raw(slot_id);
        OUTBOX.with(|o| o.borrow_mut().write_record_export(name, kind, shape, wid));
    }

    pub(crate) fn own_child(&mut self, handle: PluginHandle) {
        self.children.push(handle);
    }

    pub(crate) fn add_chain(&mut self, list: &[ActorRef]) {
        let nids: Vec<u64> = list.iter().filter_map(|a| a.pass_node).collect();
        if nids.len() >= 2 {
            GUEST_PASS.with(|p| p.borrow_mut().add_chain(&nids));
        }
    }

    pub(crate) fn mount_child<P: Plugin>(
        &mut self,
        plugin: P,
        key: Key,
        errors: &mut Vec<SetupError>,
    ) -> Result<(PluginHandle, P::Face), SetupError> {
        let label = format!("plugin:{}[{key}]", std::any::type_name::<P>());
        let child_scope = if self.scope.is_empty() {
            label.clone()
        } else {
            format!("{}/{label}", self.scope)
        };
        let mut child_setup = Setup {
            pass_mode: self.pass_mode,
            errors: Vec::new(),
            imp: GuestSetupInner::new_with_scope(child_scope.clone(), self.pass_mode),
        };
        let prev_scope = SETUP_SCOPE.with(|c| c.borrow_mut().replace(child_scope));
        let built = plugin.build(key, &mut child_setup);
        SETUP_SCOPE.with(|c| *c.borrow_mut() = prev_scope);
        match built {
            Ok(face) => {
                if let Some(first_err) = child_setup.errors.first().cloned() {
                    errors.extend(child_setup.errors);
                    let handle = child_setup.imp.finish(label);
                    handle.remove();
                    Err(first_err)
                } else {
                    let handle = child_setup.imp.finish(label);
                    Ok((handle, face))
                }
            }
            Err(err) => {
                errors.push(err.clone());
                let handle = child_setup.imp.finish(label);
                handle.remove();
                Err(err)
            }
        }
    }

    pub(crate) fn finish(self, label: String) -> PluginHandle {
        PluginHandle {
            label,
            inner: GuestPluginHandleInner {
                scope: self.scope,
                actors: self.actors,
                owned_slots: self.owned_slots,
                opened_handles: self.opened_handles,
                children: self.children,
            },
        }
    }

    fn claim_out_slot_local(raw: u64, actor_id: u32, kind: &str) -> Result<(), SetupError> {
        let (wid, _) = unpack_raw(raw);
        if wid == 0 {
            return Err(SetupError::new(
                kind,
                "invalid output state slot handle",
                "pass a valid `StateSlot<S>` owned by this plugin",
            ));
        }
        SLOTS.with(|s| {
            let mut slots = s.borrow_mut();
            let Some(entry) = slots.get_mut(wid as usize).and_then(|c| c.entry.as_mut()) else {
                return Err(SetupError::new(
                    kind,
                    "invalid output state slot handle",
                    "pass a valid `StateSlot<S>` owned by this plugin",
                ));
            };
            if !entry.own {
                return Err(SetupError::new(
                    kind,
                    "cannot produce a state slot not owned by this module",
                    "declare the slot via `s.state` or `s.private_state`",
                ));
            }
            if entry.producer_claimed {
                return Err(SetupError::new(
                    kind,
                    format!("slot `{}` already has a producer", entry.kind),
                    "a state slot can have only one producer; remove the duplicate writer or combine into a handler group",
                ));
            }
            entry.producer_claimed = true;
            entry.owner_actor = actor_id;
            Ok(())
        })
    }

    fn claim_family_writer_local(fh: u64, actor_id: u32, kind: &str) -> Result<(), SetupError> {
        let (wid, _) = unpack_raw(fh);
        if wid == 0 {
            return Err(SetupError::new(
                kind,
                "invalid writable family handle",
                "declare the family via `s.family_slot`",
            ));
        }
        FAMILIES.with(|f| {
            let mut fams = f.borrow_mut();
            let Some(entry) = fams.get_mut(wid as usize).and_then(|c| c.entry.as_mut()) else {
                return Err(SetupError::new(
                    kind,
                    "invalid writable family handle",
                    "declare the family via `s.family_slot`",
                ));
            };
            if !entry.writable || (entry.producer_claimed && entry.owner_actor != actor_id) {
                return Err(SetupError::new(
                    kind,
                    format!("duplicate writer actor for family `{}`", entry.kind),
                    "at most one actor may hold write ownership (`FamilySlot` / `LogSlot`) over a family",
                ));
            }
            entry.producer_claimed = true;
            entry.owner_actor = actor_id;
            Ok(())
        })
    }

    fn collect_actor_specs(
        metas: &[ParamMeta],
        out_handle: Option<u64>,
        out_state_kind: &str,
        extra_targets: &[u32],
    ) -> CollectedActorSpecs {
        let mut triggers = Vec::new();
        let mut deps = Vec::new();
        let mut outs = Vec::new();
        let mut windows = Vec::new();
        let mut patterns = Vec::new();
        let mut declared_targets: BTreeSet<u32> = extra_targets.iter().copied().collect();
        let mut writable_fams = Vec::new();
        let mut slot_watch_links = Vec::new();
        let mut is_batch = false;

        for (i, m) in metas.iter().enumerate() {
            match *m {
                ParamMeta::MsgIn {
                    kind,
                    shape,
                    slot_id,
                    is_batch: b,
                    intern,
                } => {
                    is_batch = b;
                    let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                    let resolved = if slot_id != 0 {
                        slot_id
                    } else {
                        resolve_handle(slot_id, intern).unwrap_or(0)
                    };
                    triggers.push(TriggerSpecV2 {
                        kind: actual_kind,
                        shape: shape.to_string(),
                        handle: unpack_raw(resolved).0,
                        is_batch: b,
                        member_idx: 0,
                        optional: false,
                        key_bytes,
                        fp,
                    });
                }
                ParamMeta::Watch {
                    kind,
                    slot_id,
                    optional,
                    intern,
                } => {
                    let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                    let resolved = if slot_id != 0 {
                        slot_id
                    } else {
                        resolve_handle(slot_id, intern).unwrap_or(0)
                    };
                    let wid = unpack_raw(resolved).0;
                    if wid != 0 {
                        slot_watch_links.push((wid, i as u32));
                    }
                    triggers.push(TriggerSpecV2 {
                        kind: actual_kind.clone(),
                        shape: "state".to_string(),
                        handle: wid,
                        is_batch: false,
                        member_idx: i as u32,
                        optional,
                        key_bytes: key_bytes.clone(),
                        fp,
                    });
                    deps.push(DepSpecV2 {
                        kind: actual_kind,
                        optional,
                        handle: wid,
                        dep_idx: i as u32,
                        key_bytes,
                        fp,
                    });
                }
                ParamMeta::WatchFamily {
                    kind,
                    family_id,
                    optional,
                    intern,
                } => {
                    let (actual_kind, ns, _, fp) = intern_meta(intern, kind);
                    let resolved = if family_id != 0 {
                        family_id
                    } else {
                        resolve_family_handle(family_id, intern).unwrap_or(0)
                    };
                    let wid = unpack_raw(resolved).0;
                    triggers.push(TriggerSpecV2 {
                        kind: actual_kind.clone(),
                        shape: "family".to_string(),
                        handle: wid,
                        is_batch: false,
                        member_idx: i as u32,
                        optional,
                        key_bytes: ns.clone(),
                        fp,
                    });
                    if optional {
                        deps.push(DepSpecV2 {
                            kind: actual_kind,
                            optional: true,
                            handle: wid,
                            dep_idx: i as u32,
                            key_bytes: ns,
                            fp,
                        });
                    }
                }
                ParamMeta::Window {
                    window_id, is_watch, ..
                } => {
                    windows.push((window_id, is_watch));
                }
                ParamMeta::GrantedInstances {
                    pattern_id, is_watch, ..
                } => {
                    patterns.push((pattern_id, is_watch));
                }
                ParamMeta::Dep {
                    kind,
                    slot_id,
                    optional,
                    intern,
                } => {
                    let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                    let resolved = if slot_id != 0 {
                        slot_id
                    } else {
                        resolve_handle(slot_id, intern).unwrap_or(0)
                    };
                    let wid = unpack_raw(resolved).0;
                    if wid != 0 {
                        slot_watch_links.push((wid, i as u32));
                    }
                    deps.push(DepSpecV2 {
                        kind: actual_kind,
                        optional,
                        handle: wid,
                        dep_idx: i as u32,
                        key_bytes,
                        fp,
                    });
                }
                ParamMeta::Read { kind, slot_id } => {
                    let wid = unpack_raw(slot_id).0;
                    if wid != 0 {
                        deps.push(DepSpecV2 {
                            kind: kind.to_string(),
                            optional: true,
                            handle: wid,
                            dep_idx: u32::MAX,
                            key_bytes: Vec::new(),
                            fp: 0,
                        });
                    }
                }
                ParamMeta::To { kind, slot_id } => {
                    let wid = unpack_raw(slot_id).0;
                    if wid != 0 {
                        declared_targets.insert(wid);
                    }
                    outs.push(OutSpecV2 {
                        kind: kind.to_string(),
                        shape: "request".into(),
                        handle: wid,
                        produces: false,
                    });
                }
                ParamMeta::Emit { kind, slot_id } => {
                    outs.push(OutSpecV2 {
                        kind: kind.to_string(),
                        shape: "event".into(),
                        handle: unpack_raw(slot_id).0,
                        produces: false,
                    });
                }
                ParamMeta::Family {
                    kind,
                    family_id,
                    writable: true,
                } => {
                    writable_fams.push((family_id, kind));
                    outs.push(OutSpecV2 {
                        kind: kind.to_string(),
                        shape: "family".into(),
                        handle: unpack_raw(family_id).0,
                        produces: true,
                    });
                }
                _ => {}
            }
        }
        if let Some(oh) = out_handle {
            outs.push(OutSpecV2 {
                kind: out_state_kind.to_string(),
                shape: "state".into(),
                handle: unpack_raw(oh).0,
                produces: true,
            });
        }
        CollectedActorSpecs {
            is_batch,
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_targets,
            writable_fams,
            slot_watch_links,
        }
    }

    pub(crate) fn spawn_sync<M: 'static, F>(
        &mut self,
        mut f: F,
        wiring: F::Wiring,
        out_slot: <F::Ret as Ret>::OutSlot,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        F: Handler<M>,
    {
        let (st, metas) = F::init(wiring);
        if self.check_optional_need_param_mismatch(&metas, errors) {
            return ActorRef { id: 0, pass_node: None };
        }
        let out_handle = <F::Ret as Ret>::out_slot_id(&out_slot);
        let has_non_pass_trigger_or_write = metas.iter().any(|m| {
            matches!(
                m,
                ParamMeta::WatchFamily { .. }
                    | ParamMeta::Window { .. }
                    | ParamMeta::GrantedInstances { .. }
                    | ParamMeta::Family { writable: true, .. }
                    | ParamMeta::Watch { optional: true, .. }
                    | ParamMeta::Watch { slot_id: 0, .. }
                    | ParamMeta::Dep { optional: true, .. }
                    | ParamMeta::Dep { slot_id: 0, .. }
            )
        });

        if F::IS_WATCH && !has_non_pass_trigger_or_write && self.pass_mode == PassMode::Enabled {
            let nid = GUEST_PASS.with(|p| p.borrow_mut().alloc_node_id());
            let synthetic_owner = 0x8000_0000u32 | (nid as u32);
            if let Some(oh) = out_handle
                && let Err(err) = Self::claim_out_slot_local(oh, synthetic_owner, <F::Ret as Ret>::STATE_KIND)
            {
                errors.push(err);
                return ActorRef { id: 0, pass_node: None };
            }
            let mut watched_slots = Vec::new();
            let mut watched_with_kinds = Vec::new();
            let mut dep_slots = Vec::new();
            let mut req_deps = Vec::new();
            for (idx, m) in metas.iter().enumerate() {
                match *m {
                    ParamMeta::Watch {
                        kind, slot_id, intern, ..
                    } => {
                        let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                        watched_slots.push(slot_id);
                        watched_with_kinds.push((slot_id, actual_kind, key_bytes, fp));
                    }
                    ParamMeta::Dep {
                        kind,
                        slot_id,
                        optional,
                        intern,
                    } => {
                        dep_slots.push(slot_id);
                        if !optional {
                            let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                            req_deps.push(DepSpecV2 {
                                kind: actual_kind,
                                optional: false,
                                handle: unpack_raw(slot_id).0,
                                dep_idx: idx as u32,
                                key_bytes,
                                fp,
                            });
                        }
                    }
                    _ => {}
                }
            }
            let produced_slots: Vec<u64> = out_handle.into_iter().collect();
            let meta = PassNodeMeta {
                node_id: nid,
                watched_slots,
                dep_slots,
                produced_slots,
            };
            let st_rc = std::rc::Rc::new(RefCell::new(st));
            let st_ready = st_rc.clone();
            let st_run = st_rc;
            let pass_targets: BTreeSet<u32> = metas
                .iter()
                .filter_map(|m| match *m {
                    ParamMeta::To { slot_id, .. } => {
                        let wid = unpack_raw(slot_id).0;
                        (wid != 0).then_some(wid)
                    }
                    _ => None,
                })
                .collect();
            if !pass_targets.is_empty() {
                ACTOR_DECLARED_TARGETS.with(|m| {
                    m.borrow_mut().insert(synthetic_owner, pass_targets);
                });
            }
            let node = GuestPassNode {
                actor_id: u64::from(synthetic_owner),
                scope: self.scope.clone(),
                is_ready: Box::new(move |staged| F::is_ready(&st_ready.borrow(), staged)),
                run: Box::new(move |input, staged| {
                    // Keep `CUR_ACTOR` as the active real host-registered actor (`0` during `Init`,
                    // or `bridge_aid` / triggering `aid` during runtime) so any `To::try_send` /
                    // `Emit::emit` inside a pass node carries a valid host `actor_id`.
                    f.run_sync(&mut st_run.borrow_mut(), input, staged)
                }),
                out_handle,
                watched_slots: watched_with_kinds,
                req_deps,
            };
            GUEST_PASS.with(|p| p.borrow_mut().add_watch_node(nid, meta, node));
            let aref = ActorRef {
                id: u64::from(synthetic_owner),
                pass_node: Some(nid),
            };
            self.actors.push(aref);
            return aref;
        }

        let CollectedActorSpecs {
            is_batch,
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_targets,
            writable_fams,
            slot_watch_links,
        } = Self::collect_actor_specs(&metas, out_handle, <F::Ret as Ret>::STATE_KIND, &[]);

        if !F::IS_WATCH
            && windows.iter().all(|(_, w)| !*w)
            && patterns.iter().all(|(_, w)| !*w)
            && deps.iter().all(|d| d.optional)
            && triggers.iter().all(|t| t.handle == 0)
        {
            return ActorRef { id: 0, pass_node: None };
        }

        let spec = SpawnSpecV2 {
            name: std::any::type_name::<F>().to_string(),
            is_async: false,
            mode: if F::IS_WATCH {
                SPAWN_MODE_MULTI_WATCH
            } else {
                SPAWN_MODE_SINGLE
            },
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_send_targets: declared_targets.iter().copied().collect(),
            family_kind: String::new(),
            family_handle: 0,
        };

        let next_aid_preview = NEXT_ACTOR_ID.with(Cell::get);
        if let Some(oh) = out_handle
            && let Err(err) = Self::claim_out_slot_local(oh, next_aid_preview, <F::Ret as Ret>::STATE_KIND)
        {
            errors.push(err);
            return ActorRef { id: 0, pass_node: None };
        }
        for &(fh, fkind) in &writable_fams {
            if let Err(err) = Self::claim_family_writer_local(fh, next_aid_preview, fkind) {
                errors.push(err);
                return ActorRef { id: 0, pass_node: None };
            }
        }

        let aid = match spawn_spec_v2(&spec) {
            Ok(id) => id,
            Err(e) => {
                errors.push(SetupError::new(
                    spec.name,
                    e.to_string(),
                    "a state slot can have only one producer; check grants and duplicate producers",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };

        ACTOR_DECLARED_TARGETS.with(|m| {
            m.borrow_mut().insert(aid, declared_targets);
        });
        SLOT_WATCHERS.with(|sw| {
            let mut map = sw.borrow_mut();
            for (wid, dep_idx) in slot_watch_links {
                map.entry(wid).or_default().push((aid, dep_idx));
            }
        });

        let pass_node = if (!F::IS_WATCH || has_non_pass_trigger_or_write)
            && self.pass_mode == PassMode::Enabled
            && let Some(oh) = out_handle
        {
            let nid = GUEST_PASS.with(|p| {
                let mut p = p.borrow_mut();
                let nid = p.alloc_node_id();
                p.add_producer_only(nid, oh);
                nid
            });
            Some(nid)
        } else {
            None
        };

        let runner = Box::new(SyncGuestRunner::<F, M> {
            f,
            st,
            out_handle,
            pass_enabled: self.pass_mode == PassMode::Enabled,
            is_batch,
            _m: PhantomData,
        });
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
        note_actor_scope(aid);
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn spawn_async<M: 'static, F>(
        &mut self,
        f: F,
        wiring: F::Wiring,
        out_slot: <F::Ret as Ret>::OutSlot,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        F: Handler<M>,
    {
        let (st, metas) = F::init(wiring);
        if self.check_optional_need_param_mismatch(&metas, errors) {
            return ActorRef { id: 0, pass_node: None };
        }
        let out_handle = <F::Ret as Ret>::out_slot_id(&out_slot);
        let CollectedActorSpecs {
            is_batch,
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_targets,
            writable_fams,
            slot_watch_links,
        } = Self::collect_actor_specs(&metas, out_handle, <F::Ret as Ret>::STATE_KIND, &[]);

        if !F::IS_WATCH
            && windows.iter().all(|(_, w)| !*w)
            && patterns.iter().all(|(_, w)| !*w)
            && deps.iter().all(|d| d.optional)
            && triggers.iter().all(|t| t.handle == 0)
        {
            return ActorRef { id: 0, pass_node: None };
        }

        let spec = SpawnSpecV2 {
            name: std::any::type_name::<F>().to_string(),
            is_async: true,
            mode: if F::IS_WATCH {
                SPAWN_MODE_MULTI_WATCH
            } else {
                SPAWN_MODE_SINGLE
            },
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_send_targets: declared_targets.iter().copied().collect(),
            family_kind: String::new(),
            family_handle: 0,
        };

        let next_aid_preview = NEXT_ACTOR_ID.with(Cell::get);
        if let Some(oh) = out_handle
            && let Err(err) = Self::claim_out_slot_local(oh, next_aid_preview, <F::Ret as Ret>::STATE_KIND)
        {
            errors.push(err);
            return ActorRef { id: 0, pass_node: None };
        }
        for &(fh, fkind) in &writable_fams {
            if let Err(err) = Self::claim_family_writer_local(fh, next_aid_preview, fkind) {
                errors.push(err);
                return ActorRef { id: 0, pass_node: None };
            }
        }

        let aid = match spawn_spec_v2(&spec) {
            Ok(id) => id,
            Err(e) => {
                errors.push(SetupError::new(
                    spec.name,
                    e.to_string(),
                    "a state slot can have only one producer; check grants and duplicate producers",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };

        ACTOR_DECLARED_TARGETS.with(|m| {
            m.borrow_mut().insert(aid, declared_targets);
        });
        SLOT_WATCHERS.with(|sw| {
            let mut map = sw.borrow_mut();
            for (wid, dep_idx) in slot_watch_links {
                map.entry(wid).or_default().push((aid, dep_idx));
            }
        });

        let runner = Box::new(AsyncGuestRunner::<F, M> {
            f,
            st,
            out_handle,
            pass_enabled: self.pass_mode == PassMode::Enabled,
            is_batch,
            busy: false,
            queue: VecDeque::new(),
            _m: PhantomData,
        });
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
        note_actor_scope(aid);
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node: None,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn spawn_group<S: StateKind + Codec>(
        &mut self,
        slot: StateSlot<S>,
        members: Vec<ErasedGroupMember<GroupState<S>, bool>>,
        extra_send_targets: Vec<(u64, u32)>,
        _group_local_reset: Option<Box<dyn Fn() + Send + Sync>>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        if slot.raw == 0 {
            return ActorRef { id: 0, pass_node: None };
        }
        let host = SingleGuestHost::<S> {
            handle: slot.raw,
            _t: PhantomData,
        };
        let state_slots = vec![(S::NAME, slot.raw)];
        self.spawn_group_common(
            format!("group<{}>", S::NAME),
            host,
            &state_slots,
            members,
            extra_send_targets,
            errors,
        )
    }

    pub(crate) fn spawn_pair_group<A: StateKind + Codec, B: StateKind + Codec>(
        &mut self,
        (slot_a, slot_b): (StateSlot<A>, StateSlot<B>),
        members: Vec<ErasedGroupMember<PairGroupState<A, B>, (bool, bool)>>,
        extra_send_targets: Vec<(u64, u32)>,
        _group_local_reset: Option<Box<dyn Fn() + Send + Sync>>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        if slot_a.raw == 0 || slot_b.raw == 0 {
            return ActorRef { id: 0, pass_node: None };
        }
        if unpack_raw(slot_a.raw).0 == unpack_raw(slot_b.raw).0 {
            errors.push(SetupError::new(
                A::NAME,
                "a group cannot own the same state slot twice",
                "pass two distinct state slots to `s.group((a, b))`, or use `s.group(a)` for one state",
            ));
            return ActorRef { id: 0, pass_node: None };
        }
        let host = PairGuestHost::<A, B> {
            handle_a: slot_a.raw,
            handle_b: slot_b.raw,
            _t: PhantomData,
        };
        let state_slots = vec![(A::NAME, slot_a.raw), (B::NAME, slot_b.raw)];
        self.spawn_group_common(
            format!("group<{}, {}>", A::NAME, B::NAME),
            host,
            &state_slots,
            members,
            extra_send_targets,
            errors,
        )
    }

    fn spawn_group_common<H: GuestGroupHost>(
        &mut self,
        group_name: String,
        host: H,
        state_slots: &[(&'static str, u64)],
        members: Vec<ErasedGroupMember<H::Working, H::Looks>>,
        extra_send_targets: Vec<(u64, u32)>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        for m in &members {
            if m.extra_metas.iter().any(|meta| matches!(meta, ParamMeta::Local)) {
                errors.push(SetupError::new(
                    m.kind,
                    format!(
                        "per-handler `Local<T>` is not allowed on group handler `{}`",
                        m.kind
                    ),
                    "declare shared group-local state once on the group via `s.group(state).local_default::<L>()` or `.local_with(f)` and take `Local<L>` as the 3rd handler parameter",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
            if m.is_state && !m.is_optional {
                let (actual_kind, _, _, _) = intern_meta(m.trigger_intern, m.kind);
                if self.optional_needs.contains(&actual_kind) || self.optional_needs.contains(m.kind) {
                    errors.push(SetupError::new(
                        actual_kind.clone(),
                        format!("plain required `Watch` cannot bind to optional need `{actual_kind}`"),
                        "use `OptWatch<S>` for group watches on needs declared `optional`",
                    ));
                    return ActorRef { id: 0, pass_node: None };
                }
            }
            if self.check_optional_need_param_mismatch(&m.extra_metas, errors) {
                return ActorRef { id: 0, pass_node: None };
            }
        }

        let mut deps = Vec::new();
        let mut triggers = Vec::new();
        let mut windows = Vec::new();
        let mut patterns = Vec::new();
        let mut declared_targets = BTreeSet::new();
        for &(traw, tintern) in &extra_send_targets {
            if let Ok(h) = resolve_handle(traw, tintern) {
                let wid = unpack_raw(h).0;
                if wid != 0 {
                    declared_targets.insert(wid);
                }
            }
        }
        let mut writable_fams = Vec::new();
        let mut slot_watch_links = Vec::new();
        let mut outs: Vec<OutSpecV2> = state_slots
            .iter()
            .map(|&(name, raw)| OutSpecV2 {
                kind: name.to_string(),
                shape: "state".into(),
                handle: unpack_raw(raw).0,
                produces: true,
            })
            .collect();
        let mut dep_map = Vec::new();
        let has_async = members.iter().any(|m| m.is_async);

        for (midx, m) in members.iter().enumerate() {
            let resolved_trig_slot = if m.msg_slot_id != 0 {
                m.msg_slot_id
            } else if m.trigger_intern != 0 {
                resolve_handle(0, m.trigger_intern).unwrap_or(0)
            } else {
                0
            };
            if resolved_trig_slot == 0 && !m.is_state && m.window_id == 0 && m.pattern_id == 0 {
                for (pidx, pm) in m.extra_metas.iter().enumerate() {
                    if let ParamMeta::Dep {
                        kind,
                        slot_id,
                        optional,
                        intern,
                    } = *pm
                        && !optional
                    {
                        let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                        let resolved_dep = if slot_id != 0 {
                            slot_id
                        } else {
                            resolve_handle(slot_id, intern).unwrap_or(0)
                        };
                        let d_idx = deps.len() as u32;
                        let wid = unpack_raw(resolved_dep).0;
                        if wid != 0 {
                            slot_watch_links.push((wid, d_idx));
                        }
                        deps.push(DepSpecV2 {
                            kind: actual_kind,
                            optional: false,
                            handle: wid,
                            dep_idx: d_idx,
                            key_bytes,
                            fp,
                        });
                        dep_map.push((midx, pidx as u32));
                    }
                }
                continue;
            }
            if m.window_id != 0 {
                windows.push((m.window_id, true));
                triggers.push(TriggerSpecV2 {
                    kind: m.kind.to_string(),
                    shape: "window".into(),
                    handle: m.window_id,
                    is_batch: false,
                    member_idx: midx as u32,
                    optional: m.is_optional,
                    key_bytes: Vec::new(),
                    fp: 0,
                });
            } else if m.pattern_id != 0 {
                patterns.push((m.pattern_id, true));
                triggers.push(TriggerSpecV2 {
                    kind: m.kind.to_string(),
                    shape: "pattern".into(),
                    handle: m.pattern_id,
                    is_batch: false,
                    member_idx: midx as u32,
                    optional: false,
                    key_bytes: Vec::new(),
                    fp: 0,
                });
            } else {
                let (actual_kind, _, key_bytes, fp) = intern_meta(m.trigger_intern, m.kind);
                triggers.push(TriggerSpecV2 {
                    kind: actual_kind,
                    shape: if m.is_state {
                        "state".into()
                    } else if m.is_event {
                        "event".into()
                    } else {
                        "request".into()
                    },
                    handle: unpack_raw(resolved_trig_slot).0,
                    is_batch: m.is_batch,
                    member_idx: midx as u32,
                    optional: m.is_optional,
                    key_bytes,
                    fp,
                });
            }

            for (pidx, pm) in m.extra_metas.iter().enumerate() {
                match *pm {
                    ParamMeta::Dep {
                        kind,
                        slot_id,
                        optional,
                        intern,
                    } => {
                        let (actual_kind, _, key_bytes, fp) = intern_meta(intern, kind);
                        let resolved_dep = if slot_id != 0 {
                            slot_id
                        } else {
                            resolve_handle(slot_id, intern).unwrap_or(0)
                        };
                        let d_idx = deps.len() as u32;
                        let wid = unpack_raw(resolved_dep).0;
                        if wid != 0 {
                            slot_watch_links.push((wid, d_idx));
                        }
                        deps.push(DepSpecV2 {
                            kind: actual_kind,
                            optional,
                            handle: wid,
                            dep_idx: d_idx,
                            key_bytes,
                            fp,
                        });
                        dep_map.push((midx, pidx as u32));
                    }
                    ParamMeta::Window {
                        window_id, is_watch, ..
                    } => {
                        windows.push((window_id, is_watch));
                    }
                    ParamMeta::GrantedInstances {
                        pattern_id, is_watch, ..
                    } => {
                        patterns.push((pattern_id, is_watch));
                    }
                    ParamMeta::To { kind, slot_id } => {
                        let wid = unpack_raw(slot_id).0;
                        if wid != 0 {
                            declared_targets.insert(wid);
                        }
                        outs.push(OutSpecV2 {
                            kind: kind.to_string(),
                            shape: "request".into(),
                            handle: wid,
                            produces: false,
                        });
                    }
                    ParamMeta::Emit { kind, slot_id } => {
                        outs.push(OutSpecV2 {
                            kind: kind.to_string(),
                            shape: "event".into(),
                            handle: unpack_raw(slot_id).0,
                            produces: false,
                        });
                    }
                    ParamMeta::Family {
                        kind,
                        family_id,
                        writable: true,
                    } => {
                        let fh_wid = unpack_raw(family_id).0;
                        if !writable_fams.iter().any(|(existing, _)| *existing == family_id) {
                            writable_fams.push((family_id, kind));
                        }
                        if !outs.iter().any(|o| o.shape == "family" && o.handle == fh_wid) {
                            outs.push(OutSpecV2 {
                                kind: kind.to_string(),
                                shape: "family".into(),
                                handle: fh_wid,
                                produces: true,
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
        if triggers.is_empty() && deps.iter().all(|d| d.optional) {
            return ActorRef { id: 0, pass_node: None };
        }

        let next_aid_preview = NEXT_ACTOR_ID.with(Cell::get);
        let mut claimed_slots = Vec::with_capacity(state_slots.len());
        for &(name, raw) in state_slots {
            if let Err(err) = Self::claim_out_slot_local(raw, next_aid_preview, name) {
                for prev in claimed_slots {
                    let (wid, _) = unpack_raw(prev);
                    SLOTS.with(|s| {
                        if let Some(cell) = s.borrow_mut().get_mut(wid as usize)
                            && let Some(e) = cell.entry.as_mut()
                        {
                            e.producer_claimed = false;
                            e.owner_actor = 0;
                        }
                    });
                }
                errors.push(err);
                return ActorRef { id: 0, pass_node: None };
            }
            claimed_slots.push(raw);
        }
        for &(fh, fkind) in &writable_fams {
            if let Err(err) = Self::claim_family_writer_local(fh, next_aid_preview, fkind) {
                errors.push(err);
                return ActorRef { id: 0, pass_node: None };
            }
        }

        let spec = SpawnSpecV2 {
            name: group_name,
            is_async: has_async,
            mode: SPAWN_MODE_GROUP,
            triggers,
            deps,
            outs,
            windows,
            patterns,
            declared_send_targets: declared_targets.iter().copied().collect(),
            family_kind: String::new(),
            family_handle: 0,
        };

        let aid = match spawn_spec_v2(&spec) {
            Ok(id) => id,
            Err(e) => {
                errors.push(SetupError::new(
                    spec.name,
                    e.to_string(),
                    "a state slot can be owned by only one handler group; check duplicate producers or grants",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };

        ACTOR_DECLARED_TARGETS.with(|m| {
            m.borrow_mut().insert(aid, declared_targets);
        });
        SLOT_WATCHERS.with(|sw| {
            let mut map = sw.borrow_mut();
            for (wid, dep_idx) in slot_watch_links {
                map.entry(wid).or_default().push((aid, dep_idx));
            }
        });

        let pass_node = if self.pass_mode == PassMode::Enabled {
            let nid = GUEST_PASS.with(|p| {
                let mut p = p.borrow_mut();
                let nid = p.alloc_node_id();
                match state_slots {
                    [(_, a)] => p.add_producer_only(nid, *a),
                    [(_, a), (_, b)] => p.add_producer_only_pair(nid, *a, *b),
                    _ => {}
                }
                nid
            });
            Some(nid)
        } else {
            None
        };

        let member_state_ver = vec![0; members.len()];
        let runner = Box::new(GroupGuestRunner {
            host,
            pass_enabled: self.pass_mode == PassMode::Enabled,
            members,
            member_state_ver,
            dep_map,
            busy: false,
            queue: VecDeque::new(),
        });
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
        note_actor_scope(aid);
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn for_each_in<S: StateKind + Codec>(
        &mut self,
        fam: FamilyRead<S>,
        build_one: impl FnMut(S::Key, Read<S>, &mut Setup) -> Result<(), SetupError> + Send + 'static,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        S::Key: Ord,
    {
        let spec = SpawnSpecV2 {
            name: format!("for_each_in<{}>", S::NAME),
            is_async: false,
            mode: SPAWN_MODE_FAMILY,
            triggers: Vec::new(),
            deps: Vec::new(),
            outs: Vec::new(),
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: S::NAME.to_string(),
            family_handle: unpack_raw(fam.fh).0,
        };
        let aid = match spawn_spec_v2(&spec) {
            Ok(id) => id,
            Err(e) => {
                errors.push(SetupError::new(
                    spec.name,
                    e.to_string(),
                    "failed to register scoped family watcher",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };
        let runner = Box::new(FamilyEachGuestRunner::<S> {
            fam,
            build_one: Box::new(build_one),
            active: BTreeMap::new(),
            pass_mode: self.pass_mode,
        });
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
        note_actor_scope(aid);
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node: None,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn for_every_key<K: Kind>(
        &mut self,
        build_one: impl FnMut(K::Key, &mut Setup) + Send + 'static,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        let spec = SpawnSpecV2 {
            name: format!("for_every_key<{}>", K::NAME),
            is_async: false,
            mode: SPAWN_MODE_FAMILY,
            triggers: Vec::new(),
            deps: Vec::new(),
            outs: Vec::new(),
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: K::NAME.to_string(),
            family_handle: 0,
        };
        let aid = match spawn_spec_v2(&spec) {
            Ok(id) => id,
            Err(e) => {
                errors.push(SetupError::new(
                    spec.name,
                    e.to_string(),
                    "failed to register family watcher",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };
        let runner = Box::new(FamilyGuestRunner::<K> {
            build_one: Box::new(build_one),
            active: BTreeMap::new(),
            pass_mode: self.pass_mode,
        });
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
        note_actor_scope(aid);
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node: None,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn every<M>(&mut self, period: Duration, target: To<M>, msg: M, errors: &mut Vec<SetupError>) -> ActorRef
    where
        M: RequestKind + Codec + Clone + Send + Sync + 'static,
        M::Reply: Codec,
    {
        if CUR_CLOCK.with(Cell::get).is_none() {
            errors.push(SetupError::new(
                "core/Now@1",
                "clock service `core/Now@1` is not granted",
                "grant `core/Now@1` before scheduling periodic timers via `Setup::every`",
            ));
            return ActorRef { id: 0, pass_node: None };
        }
        let Ok(h) = resolve_handle(target.raw, target.intern) else {
            errors.push(SetupError::new(
                M::NAME,
                "invalid target handle",
                "pass a valid `To<M>` handle to `Setup::every`",
            ));
            return ActorRef { id: 0, pass_node: None };
        };
        let (wid, _) = unpack_raw(h);
        let ms = period.as_millis().min(u64::MAX as u128) as u64;
        let aid = NEXT_ACTOR_ID.with(|c| {
            let n = c.get();
            c.set(n.saturating_add(1).max(1));
            n
        });
        OUTBOX.with(|o| o.borrow_mut().write_spawn_timer(aid, true, ms, wid, &msg));
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node: None,
        };
        self.actors.push(aref);
        aref
    }

    pub(crate) fn after<M>(&mut self, delay: Duration, target: To<M>, msg: M) -> Result<ActorRef, SetupError>
    where
        M: RequestKind + Codec + Send + Sync + 'static,
        M::Reply: Codec,
    {
        if target.raw == 0 && target.intern == 0 {
            return Err(SetupError::new(
                M::NAME,
                "invalid target handle",
                "pass a valid `To<M>` handle to `Setup::after`",
            ));
        }
        if CUR_CLOCK.with(Cell::get).is_none() {
            return Err(SetupError::new(
                "core/Now@1",
                "clock service `core/Now@1` is not granted",
                "grant `core/Now@1` before scheduling delayed sends via `Setup::after`",
            ));
        }
        let h = resolve_handle(target.raw, target.intern)
            .map_err(|e| SetupError::new(M::NAME, e.to_string(), "pass a valid `To<M>` handle to `Setup::after`"))?;
        let (wid, _) = unpack_raw(h);
        let ms = delay.as_millis().min(u64::MAX as u128) as u64;
        let aid = NEXT_ACTOR_ID.with(|c| {
            let n = c.get();
            c.set(n.saturating_add(1).max(1));
            n
        });
        OUTBOX.with(|o| o.borrow_mut().write_spawn_timer(aid, false, ms, wid, &msg));
        let aref = ActorRef {
            id: u64::from(aid),
            pass_node: None,
        };
        self.actors.push(aref);
        Ok(aref)
    }
}

thread_local! {
    static SEEDED_LOG_SEQ_CACHE: RefCell<Vec<(String, Vec<u8>, u64)>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn mount_plugin_runtime<P: Plugin>(plugin: P, key: Key) -> Result<(PluginHandle, P::Face), SetupError> {
    let label = format!("runtime:{}[{key}]", std::any::type_name::<P>());
    let mut setup = Setup {
        pass_mode: PassMode::Enabled,
        errors: Vec::new(),
        imp: GuestSetupInner::new_with_scope(label.clone(), PassMode::Enabled),
    };
    let prev_scope = SETUP_SCOPE.with(|c| c.borrow_mut().replace(label.clone()));
    let prev_in_setup = IN_SETUP.with(|s| s.replace(true));
    let built = plugin.build(key, &mut setup);
    IN_SETUP.with(|s| s.set(prev_in_setup));
    SETUP_SCOPE.with(|c| *c.borrow_mut() = prev_scope);
    let face = match built {
        Ok(f) => f,
        Err(err) => {
            let handle = setup.imp.finish(label);
            handle.remove();
            return Err(err);
        }
    };
    if let Some(first_err) = setup.errors.into_iter().next() {
        let handle = setup.imp.finish(label);
        handle.remove();
        return Err(first_err);
    }
    let mode = setup.pass_mode;
    let handle = setup.imp.finish(label);
    if mode == PassMode::Enabled {
        let ext_res = GUEST_PASS.with(|p| {
            let mut p = p.borrow_mut();
            let r = p.sync_external_watchers();
            if r.is_ok() {
                p.run_initial_pass();
            }
            r
        });
        if let Err(err) = ext_res {
            handle.remove();
            return Err(err);
        }
    }
    poll_tasks();
    Ok((handle, face))
}

// Entry application and `stroma2_*` exports

pub fn set_entry(f: fn(&mut Setup) -> Result<(), SetupError>, stop: Option<fn()>) {
    ENTRY_FN.with(|e| *e.borrow_mut() = Some(f));
    STOP_FN.with(|s| *s.borrow_mut() = stop);
}

fn apply_entry_header(header: EntryHeader) {
    WAS_RESTARTED.with(|w| w.set(header.was_restarted));
    CUR_CLOCK.with(|c| c.set(header.clock));
    CLOCK_REFUSAL.with(|r| r.set(header.clock_refusal));
    WIRE_BUDGET.with(|b| b.set(header.budget));
    LOG_LINES_REM.with(|c| c.set(header.budget.log_lines_remaining));
    LOG_BYTES_REM.with(|c| c.set(header.budget.log_bytes_remaining));

    for su in header.slot_updates {
        match su {
            SlotUpdate::Value {
                handle,
                version,
                status,
                bytes,
            } => {
                SLOTS.with(|s| {
                    if let Some(cell) = s.borrow_mut().get_mut(handle as usize)
                        && let Some(entry) = cell.entry.as_mut()
                    {
                        entry.version = version;
                        entry.status = status;
                        entry.revoked = false;
                        entry.has_value = true;
                        entry.has_staged = false;
                        entry.committed_bytes.clear();
                        entry.committed_bytes.extend_from_slice(&bytes);
                    }
                });
                let links = SLOT_WATCHERS.with(|sw| sw.borrow().get(&handle).cloned().unwrap_or_default());
                if !links.is_empty() {
                    ACTORS.with(|a| {
                        let mut actors = a.borrow_mut();
                        for (aid, dep_idx) in links {
                            if let Some(runner) = actors.get_mut(&aid) {
                                runner.deliver(dep_idx, version, &bytes);
                            }
                        }
                    });
                }
            }
            SlotUpdate::StatusOnly {
                handle,
                revoked,
                status,
            } => {
                if (handle & 0x8000_0000) != 0 {
                    let fh_wid = handle & 0x7fff_ffff;
                    let granted = !revoked && !matches!(status, Status::WaitingForPermission(_));
                    FAMILIES.with(|f| {
                        if let Some(cell) = f.borrow_mut().get_mut(fh_wid as usize)
                            && let Some(entry) = cell.entry.as_mut()
                        {
                            entry.granted = entry.writable || granted;
                        }
                    });
                    continue;
                }
                SLOTS.with(|s| {
                    if let Some(cell) = s.borrow_mut().get_mut(handle as usize)
                        && let Some(entry) = cell.entry.as_mut()
                    {
                        let clear_val = revoked
                            || matches!(
                                status,
                                Status::Gone(_) | Status::WaitingForPermission(_) | Status::Empty
                            );
                        entry.revoked = revoked;
                        entry.status = status;
                        entry.has_staged = false;
                        if clear_val {
                            entry.has_value = false;
                            entry.committed_bytes.clear();
                        }
                    }
                });
                if revoked {
                    let links = SLOT_WATCHERS.with(|sw| sw.borrow().get(&handle).cloned().unwrap_or_default());
                    if !links.is_empty() {
                        ACTORS.with(|a| {
                            let mut actors = a.borrow_mut();
                            for (aid, dep_idx) in links {
                                if let Some(runner) = actors.get_mut(&aid) {
                                    runner.deliver(dep_idx, u64::MAX, &[]);
                                }
                            }
                        });
                    }
                }
            }
        }
    }

    for wu in header.window_updates {
        WINDOWS.with(|w| {
            let mut wins = w.borrow_mut();
            let idx = wu.window_id as usize;
            if wins.len() <= idx {
                wins.resize_with(idx + 1, GuestWindowData::default);
            }
            if let Some(slot) = wins.get_mut(idx) {
                slot.granted = wu.granted;
                slot.total_len = wu.total_len;
                slot.change_seq = wu.change_seq;
                slot.rows = Arc::new(wu.rows);
            }
        });
    }

    for pu in header.pattern_updates {
        PATTERNS.with(|p| {
            let mut pats = p.borrow_mut();
            let idx = pu.pattern_id as usize;
            if pats.len() <= idx {
                pats.resize_with(idx + 1, GuestPatternData::default);
            }
            if let Some(slot) = pats.get_mut(idx) {
                slot.instances = Arc::new(pu.instances);
            }
        });
    }

    SEND_PLACES.with(|sp| {
        let mut places = sp.borrow_mut();
        places.fill(0);
        for (handle, granted) in header.send_places {
            let idx = handle as usize;
            if places.len() <= idx {
                places.resize(idx + 1, 0);
            }
            if let Some(slot) = places.get_mut(idx) {
                *slot = granted;
            }
        }
    });

    if let Some((seeded, fired)) = header.timer_sync {
        ARMED_NAMED_TIMERS.with(|set| {
            let mut set = set.borrow_mut();
            for k in seeded {
                set.insert(k);
            }
            for k in fired {
                set.remove(&k);
            }
        });
    }
}

fn handle_init_entry(init: InitEntry) -> Result<(), String> {
    LIVE_BG_ACTORS.with(|b| b.borrow_mut().clear());
    IN_BG_TASK.with(|b| b.set(false));
    MOD_NAME.with(|m| *m.borrow_mut() = init.module_name);
    GRANTED_OPT_EXPORTS.with(|g| *g.borrow_mut() = init.granted_optional_exports);
    UNGRANTED_OPT_NEEDS.with(|u| *u.borrow_mut() = init.ungranted_optional_needs);
    SEEDED_STATES_INIT.with(|s| *s.borrow_mut() = init.seeded_states);
    SEEDED_LOG_SEQ_CACHE.with(|l| *l.borrow_mut() = init.seeded_log_max_seq);
    INITIAL_PATTERNS_INIT.with(|p| *p.borrow_mut() = init.initial_patterns);
    SEEDED_FAMILIES_INIT.with(|f| *f.borrow_mut() = init.seeded_families);
    DIRTY_STAGED_SLOTS.with(|d| {
        let mut d = d.borrow_mut();
        if d.capacity() < 16 {
            d.reserve(16);
        }
    });

    unsafe extern "Rust" {
        fn __stroma_module_entry();
    }
    unsafe { __stroma_module_entry() };

    if let Some(f) = ENTRY_FN.with(|e| *e.borrow()) {
        let mut setup = Setup {
            pass_mode: PassMode::Enabled,
            errors: Vec::new(),
            imp: GuestSetupInner::new(PassMode::Enabled),
        };
        let prev_scope = SETUP_SCOPE.with(|c| c.borrow_mut().replace(String::new()));
        IN_SETUP.with(|s| s.set(true));
        let entry_res = f(&mut setup);
        IN_SETUP.with(|s| s.set(false));
        SETUP_SCOPE.with(|c| *c.borrow_mut() = prev_scope);

        let mut first_err: Option<SetupError> = entry_res.err();
        if first_err.is_none() {
            first_err = setup.errors.first().cloned();
        }
        let mode = setup.pass_mode;
        let handle = setup.imp.finish("module-root".into());
        if let Some(err) = first_err {
            handle.remove();
            return Err(err.to_string());
        }
        if mode == PassMode::Enabled {
            let cyc_err = GUEST_PASS.with(|p| p.borrow_mut().topo.ensure_sorted().err());
            if let Some(cyc) = cyc_err {
                handle.remove();
                return Err(format!(
                    "setup failed on `pass graph` ({cyc}): remove the cycle between synchronous handlers"
                ));
            }
            let ext_err = GUEST_PASS.with(|p| {
                let mut p = p.borrow_mut();
                match p.sync_external_watchers() {
                    Ok(_) => {
                        p.run_initial_pass();
                        None
                    }
                    Err(e) => Some(e),
                }
            });
            if let Some(err) = ext_err {
                handle.remove();
                return Err(err.to_string());
            }
        }
        ROOT_HANDLE.with(|r| *r.borrow_mut() = Some(handle));
        poll_tasks();
    }

    SEEDED_STATES_INIT.with(|s| s.borrow_mut().clear());
    SEEDED_FAMILIES_INIT.with(|f| f.borrow_mut().clear());
    INITIAL_PATTERNS_INIT.with(|p| p.borrow_mut().clear());
    Ok(())
}

fn handle_run_actor(run: RunActorEntry) -> Result<(), String> {
    let aid = run.actor_id;
    let tok = run.token;
    let prev_cur = CUR_ACTOR.with(|c| c.replace(aid));
    let runner_opt = ACTORS.with(|a| a.borrow_mut().remove(&aid));
    let Some(mut runner) = runner_opt else {
        CUR_ACTOR.with(|c| c.set(prev_cur));
        if tok != 0 {
            write_reply_call_err(tok, &CallError::Stopped);
        }
        return Err(format!("unknown actor {aid}"));
    };

    let prev_in_run = IN_STROMA_RUN.with(|f| f.replace(true));
    let prev_node = CUR_NODE_SCOPE.with(|c| c.borrow_mut().take());
    let res = runner.run(aid, run);
    CUR_NODE_SCOPE.with(|c| *c.borrow_mut() = prev_node);
    IN_STROMA_RUN.with(|f| f.set(prev_in_run));

    let self_stopped = SELF_STOPPING.with(|s| {
        if s.get() == Some(aid) {
            s.set(None);
            true
        } else {
            false
        }
    });
    if self_stopped {
        runner.cancel_queued();
        drop(runner);
    } else {
        ACTORS.with(|a| a.borrow_mut().insert(aid, runner));
    }
    CUR_ACTOR.with(|c| c.set(prev_cur));

    if matches!(res, RunResult::Pending) || !READY.with(|r| r.borrow().is_empty()) {
        poll_tasks();
    }

    match res {
        RunResult::Pending => {}
        RunResult::SyncOk(status, out) => {
            if tok != 0 {
                OUTBOX.with(|o| o.borrow_mut().write_reply_raw(tok, status, &out));
            }
        }
        RunResult::SyncErr(status, out) => {
            // Emit `OP_REPLY` even when `tok == 0` so the host records the handler failure.
            OUTBOX.with(|o| o.borrow_mut().write_reply_raw(tok, status, &out));
        }
    }
    Ok(())
}

fn handle_deliver_replies(deliv: DeliverRepliesEntry) {
    for aid in deliv.cancelled_actors {
        stop_actor_ref(ActorRef {
            id: u64::from(aid),
            pass_node: None,
        });
    }
    for rep in deliv.replies {
        let cid = match &rep {
            AsyncReply::Call { call_id, .. } | AsyncReply::FamilyRead { call_id, .. } => *call_id,
        };
        let w = WAITERS.with(|w| w.borrow_mut().remove(&cid));
        if let Some(waker) = w {
            REPLIES.with(|r| {
                r.borrow_mut().insert(cid, rep);
            });
            waker.wake();
        }
    }
    poll_tasks();
}

fn handle_stop_entry() {
    if let Some(f) = STOP_FN.with(|s| *s.borrow()) {
        f();
    }
    let bg_aids: Vec<u32> = LIVE_BG_ACTORS.with(|b| std::mem::take(&mut *b.borrow_mut()).into_iter().collect());
    IN_BG_TASK.with(|b| b.set(false));
    for bg_aid in bg_aids {
        stop_actor_ref(ActorRef {
            id: u64::from(bg_aid),
            pass_node: None,
        });
    }
    if let Some(h) = ROOT_HANDLE.with(|r| r.borrow_mut().take()) {
        h.remove();
    }
    let lazy: Vec<u64> = LAZY_OPENED.with(|m| {
        let mut g = m.borrow_mut();
        let vals: Vec<u64> = g.values().copied().collect();
        g.clear();
        vals
    });
    for h in lazy {
        drop_slot_local(h, false);
    }
    HANDLE_INTERN.with(|t| t.borrow_mut().clear());
    HANDLE_INTERN_IDX.with(|m| m.borrow_mut().clear());
    LOG_SEQ.with(|m| m.borrow_mut().clear());
    TURN_LOG_UNDO.with(|m| m.borrow_mut().clear());
    ARMED_NAMED_TIMERS.with(|m| m.borrow_mut().clear());
    TURN_TIMER_UNDO.with(|m| m.borrow_mut().clear());
    ACTOR_SCOPE.with(|m| m.borrow_mut().clear());
    ACTOR_DECLARED_TARGETS.with(|m| m.borrow_mut().clear());
    SLOT_WATCHERS.with(|m| m.borrow_mut().clear());
    STAGED_TASKS_BY_ACTOR.with(|m| m.borrow_mut().clear());
    ACTOR_TIMER_OPS.with(|m| m.borrow_mut().clear());
    CUR_ACTOR.with(|a| a.set(0));
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_alloc(len: i32) -> i32 {
    let needed = (len.max(1) as usize).max(8192);
    INGRESS_BUF.with(|b| {
        let mut buf = b.borrow_mut();
        if buf.len() < needed {
            if buf.capacity() < needed {
                // Never let `Vec::resize` amortize-double the retained ingress buffer past
                // `MAX_RETAINED_WIRE_CAP` when the host may still cache this pointer
                // (`cached_in_cap = want <= MAX_RETAINED_WIRE_CAP`). Grow to the exact requested
                // length so `buf.capacity() == needed` and the pointer the host cached stays valid
                // for every later entry that fits in `needed`.
                let mut next = Vec::new();
                next.reserve_exact(needed);
                next.resize(needed, 0);
                *buf = next;
            } else {
                buf.resize(needed, 0);
            }
        } else if buf.len() > MAX_RETAINED_WIRE_CAP && needed <= MAX_RETAINED_WIRE_CAP {
            // Repair an oversized retained buffer on the next small alloc even if a previous entry
            // left it above the retention cap (e.g. an `ENTER_ERR_DECODE` early return or trap).
            // Guarantees `buf.len() <= MAX_RETAINED_WIRE_CAP` whenever this returns for
            // `needed <= MAX_RETAINED_WIRE_CAP`, so the host cannot cache a pointer that the guest
            // frees on the following turn.
            let mut next = Vec::new();
            next.reserve_exact(needed);
            next.resize(needed, 0);
            *buf = next;
        }
        buf.as_mut_ptr() as i32
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_in_ptr() -> i32 {
    INGRESS_BUF.with(|b| b.borrow().as_ptr() as i32)
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_out_ptr() -> i32 {
    OUTBOX.with(|o| o.borrow().ptr() as i32)
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_panic_ptr() -> i32 {
    PANIC_BUF.with(|b| b.borrow().as_ptr() as i32)
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_panic_len() -> i32 {
    PANIC_BUF.with(|b| b.borrow().len() as i32)
}

#[unsafe(no_mangle)]
pub extern "C" fn stroma2_enter(in_ptr: i32, in_len: i32) -> i32 {
    ensure_panic_hook();
    PANIC_BUF.with(|b| b.borrow_mut().clear());
    OUTBOX.with(|o| o.borrow_mut().reset());
    DIRTY_STAGED_SLOTS.with(|d| d.borrow_mut().clear());
    TURN_LOG_UNDO.with(|u| u.borrow_mut().clear());
    TURN_TIMER_UNDO.with(|u| u.borrow_mut().clear());
    TURN_HOST_CHARGED.with(|c| c.set(0));
    BUDGET_REFUSALS_THIS_TURN.with(|c| c.set(0));
    LOG_DROPPED_THIS_TURN.with(|c| c.set((0, 0)));
    CLOCK_USED_THIS_TURN.with(|c| c.set(false));
    REFUSED_FULL_COUNTS.with(|r| r.borrow_mut().clear());
    INITIAL_WASM_MEM_BYTES.with(|m| m.set((core::arch::wasm32::memory_size(0) as u64).saturating_mul(65_536)));

    if in_ptr < 0 || in_len < 0 {
        set_panic_message("negative stroma2_enter slice");
        return ENTER_ERR_DECODE;
    }
    let slice = if in_len == 0 {
        &[][..]
    } else {
        unsafe { core::slice::from_raw_parts(in_ptr as usize as *const u8, in_len as usize) }
    };
    let entry_res = Entry::decode_from(slice);
    INGRESS_BUF.with(|b| {
        let mut buf = b.borrow_mut();
        // Free the retained ingress buffer before inspecting the decode result. An
        // `ENTER_ERR_DECODE` early return must not leave `INGRESS_BUF.len() > MAX_RETAINED_WIRE_CAP`
        // while the host has already dropped its cached pointer for this turn.
        if (in_len as usize) > MAX_RETAINED_WIRE_CAP || buf.len() > MAX_RETAINED_WIRE_CAP {
            *buf = Vec::with_capacity(8192);
        }
    });
    let entry = match entry_res {
        Ok(e) => e,
        Err(err) => {
            set_panic_message(&err.0);
            return ENTER_ERR_DECODE;
        }
    };

    apply_entry_header(entry.header);

    match entry.body {
        EntryBody::Init(init) => {
            if let Err(msg) = handle_init_entry(*init) {
                OUTBOX.with(|o| o.borrow_mut().reset());
                set_panic_message(&msg);
                return ENTER_ERR_SETUP;
            }
        }
        EntryBody::RunActor(run) => {
            if let Err(msg) = handle_run_actor(run) {
                set_panic_message(&msg);
                return ENTER_ERR_RUNTIME;
            }
        }
        EntryBody::DeliverReplies(rep) => {
            handle_deliver_replies(rep);
        }
        EntryBody::Poll => {
            poll_tasks();
        }
        EntryBody::Stop => {
            handle_stop_entry();
        }
    }

    REFUSED_FULL_COUNTS.with(|r| {
        let list = r.borrow();
        if !list.is_empty() {
            OUTBOX.with(|o| {
                let mut ob = o.borrow_mut();
                for &(wid, cnt) in list.iter() {
                    ob.write_note_send_full(wid, cnt);
                }
            });
        }
    });
    let budget_refs = BUDGET_REFUSALS_THIS_TURN.with(Cell::get);
    if budget_refs > 0 {
        OUTBOX.with(|o| o.borrow_mut().write_note_budget_refusal(budget_refs));
    }
    let (dropped_lines, dropped_bytes) = LOG_DROPPED_THIS_TURN.with(Cell::get);
    if dropped_lines > 0 {
        OUTBOX.with(|o| {
            o.borrow_mut().write_note_log_dropped(dropped_lines, dropped_bytes);
        });
    }
    if CLOCK_USED_THIS_TURN.with(Cell::get) {
        OUTBOX.with(|o| o.borrow_mut().write_note_clock_used(1));
    }

    OUTBOX.with(|o| o.borrow_mut().finish().len() as i32)
}

// Raw host probes (zero-import wire)

struct GuestRawProbeFut {
    req: Option<crate::v2_wire::RawProbeReq>,
    call_id: u64,
}

impl Unpin for GuestRawProbeFut {}

impl Future for GuestRawProbeFut {
    type Output = Result<crate::v2_wire::RawProbeResp, CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(req) = self.req.take() {
            let cur_actor = CUR_ACTOR.with(Cell::get);
            let cid = alloc_call_id();
            OUTBOX.with(|o| o.borrow_mut().write_raw_probe(cur_actor, cid, &req));
            self.call_id = cid;
        }
        let cid = self.call_id;
        if let Some(AsyncReply::Call { status, payload, .. }) = REPLIES.with(|r| r.borrow_mut().remove(&cid)) {
            WAITERS.with(|w| {
                w.borrow_mut().remove(&cid);
            });
            self.call_id = 0;
            return Poll::Ready(match status {
                REPLY_STATUS_OK | REPLY_STATUS_ONEWAY_OK => {
                    crate::v2_wire::RawProbeResp::from_bytes(&payload).map_err(|e| CallError::Decode(e.0))
                }
                REPLY_STATUS_CALL_ERR => {
                    Err(CallError::from_bytes(&payload).unwrap_or_else(|e| CallError::Decode(e.0)))
                }
                _ => Err(CallError::Failed(String::from_utf8_lossy(&payload).into_owned())),
            });
        }
        WAITERS.with(|w| {
            w.borrow_mut().insert(cid, cx.waker().clone());
        });
        Poll::Pending
    }
}

impl Drop for GuestRawProbeFut {
    fn drop(&mut self) {
        if self.call_id != 0 {
            let cid = self.call_id;
            self.call_id = 0;
            cancel_waiter(cid);
        }
    }
}

#[doc(hidden)]
pub async fn probe_raw_async(req: crate::v2_wire::RawProbeReq) -> Result<crate::v2_wire::RawProbeResp, CallError> {
    GuestRawProbeFut {
        req: Some(req),
        call_id: 0,
    }
    .await
}

#[doc(hidden)]
pub async fn probe_batch_async(
    reqs: Vec<crate::v2_wire::RawProbeReq>,
) -> Result<Vec<Result<crate::v2_wire::RawProbeResp, CallError>>, CallError> {
    let mut out = Vec::with_capacity(reqs.len());
    for chunk in reqs.chunks(crate::v2_wire::MAX_RAW_PROBE_BATCH) {
        match probe_raw_async(crate::v2_wire::RawProbeReq::Batch(chunk.to_vec())).await? {
            crate::v2_wire::RawProbeResp::Batch(part) => out.extend(part),
            _ => return Err(CallError::Decode("unexpected RawProbeResp::Batch".into())),
        }
    }
    Ok(out)
}

#[doc(hidden)]
pub async fn open_slot_raw_async(kind: &str, shape: u8, key: &[u8], flags: u32) -> Result<u64, CallError> {
    open_slot_fp_raw_async(kind, shape, &[], key, flags, 0).await
}

#[doc(hidden)]
pub async fn open_slot_fp_raw_async(
    kind: &str,
    shape: u8,
    ns: &[u8],
    key: &[u8],
    flags: u32,
    shape_fp: u64,
) -> Result<u64, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::OpenSlot {
        kind: kind.to_string(),
        shape,
        ns: ns.to_vec(),
        key: key.to_vec(),
        flags,
        shape_fp,
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Handle(h) => Ok(h),
        _ => Err(CallError::Decode("expected Handle".into())),
    }
}

#[doc(hidden)]
pub async fn remove_slot_raw_async(raw: u64) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::RemoveSlot { raw }).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn drop_handle_raw_async(raw: u64) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::DropHandle { raw }).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn init_state_raw_async(raw: u64, val: &[u8]) -> Result<bool, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::InitState {
        raw,
        val: val.to_vec(),
        claimed_len: val.len() as u32,
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Bool(v) => Ok(v),
        _ => Err(CallError::Decode("expected Bool".into())),
    }
}

#[doc(hidden)]
pub async fn init_state_oversized_raw_async(raw: u64, claimed_len: u32) -> Result<bool, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::InitState {
        raw,
        val: Vec::new(),
        claimed_len,
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Bool(v) => Ok(v),
        _ => Err(CallError::Decode("expected Bool".into())),
    }
}

#[doc(hidden)]
pub async fn publish_raw_async(raw: u64, val: &[u8]) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::Publish {
        raw,
        val: val.to_vec(),
        claimed_len: val.len() as u32,
    })
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn read_raw_async(raw: u64) -> Result<Option<Vec<u8>>, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::ReadSlot { raw }).await? {
        crate::v2_wire::RawProbeResp::OptBytes(opt) => Ok(opt),
        _ => Err(CallError::Decode("expected OptBytes".into())),
    }
}

#[doc(hidden)]
pub async fn tell_raw_async(raw: u64, val: &[u8]) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::TellRaw {
        raw,
        val: val.to_vec(),
        claimed_len: val.len() as u32,
    })
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn call_oversized_raw_async(raw: u64, claimed_len: u32) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::CallCheckSize { raw, claimed_len }).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn family_open_raw_async(kind: &str, ns: &[u8], writable: bool) -> Result<u64, CallError> {
    let flags = if writable { FAM_FLAG_WRITABLE } else { 0 };
    family_open_fp_raw_async(kind, ns, flags, 0).await
}

#[doc(hidden)]
pub async fn family_open_fp_raw_async(kind: &str, ns: &[u8], flags: u32, shape_fp: u64) -> Result<u64, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::OpenFamily {
        kind: kind.to_string(),
        ns: ns.to_vec(),
        flags,
        shape_fp,
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Handle(h) => Ok(h),
        _ => Err(CallError::Decode("expected Handle".into())),
    }
}

#[doc(hidden)]
pub async fn family_open_slot_raw_async(fh_raw: u64, kind: &str, shape: u8, key: &[u8]) -> Result<u64, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::OpenFamilySlot {
        fh_raw,
        kind: kind.to_string(),
        shape,
        key: key.to_vec(),
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Handle(h) => Ok(h),
        _ => Err(CallError::Decode("expected Handle".into())),
    }
}

#[doc(hidden)]
pub async fn family_put_raw_async(fh_raw: u64, key: &[u8], val: &[u8]) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::FamilyPut {
        fh_raw,
        key: key.to_vec(),
        val: val.to_vec(),
    })
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn family_remove_raw_async(fh_raw: u64, key: &[u8]) -> Result<bool, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyRemove {
        fh_raw,
        key: key.to_vec(),
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Bool(v) => Ok(v),
        _ => Err(CallError::Decode("expected Bool".into())),
    }
}

#[doc(hidden)]
pub async fn family_keys_raw_async(kind: &str) -> Result<Vec<Vec<u8>>, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyKeysUnscoped { kind: kind.to_string() }).await? {
        crate::v2_wire::RawProbeResp::Keys(ks) => Ok(ks),
        _ => Err(CallError::Decode("expected Keys".into())),
    }
}

#[doc(hidden)]
pub async fn family_list_raw_async(fh_raw: u64) -> Result<Vec<Vec<u8>>, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyList { fh_raw }).await? {
        crate::v2_wire::RawProbeResp::Keys(ks) => Ok(ks),
        _ => Err(CallError::Decode("expected Keys".into())),
    }
}

#[doc(hidden)]
pub async fn family_len_raw_async(fh_raw: u64) -> Result<usize, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyQuery {
        fh_raw,
        query: crate::v2_wire::RawProbeFamQuery::Len,
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::FamilyReply(FamilyReadReplyBody::Len(res)) => res.map(|n| n as usize),
        _ => Err(CallError::Decode("expected FamilyReply::Len".into())),
    }
}

#[doc(hidden)]
pub async fn family_range_raw_async(
    fh_raw: u64,
    query: &FamilyRangeQuery,
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyQuery {
        fh_raw,
        query: crate::v2_wire::RawProbeFamQuery::Range(query.to_bytes()),
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::FamilyReply(FamilyReadReplyBody::Range(res)) => res,
        _ => Err(CallError::Decode("expected FamilyReply::Range".into())),
    }
}

#[doc(hidden)]
pub async fn family_changes_raw_async(
    fh_raw: u64,
    since_seq: u64,
    limit: u32,
) -> Result<(u64, bool, Vec<(Vec<u8>, Option<Vec<u8>>)>), CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::FamilyQuery {
        fh_raw,
        query: crate::v2_wire::RawProbeFamQuery::ChangesSince { since_seq, limit },
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::FamilyReply(FamilyReadReplyBody::ChangesSince(res)) => res,
        _ => Err(CallError::Decode("expected FamilyReply::ChangesSince".into())),
    }
}

#[doc(hidden)]
pub async fn spawn_raw_async(spec: &SpawnSpecV2) -> Result<u64, CallError> {
    match probe_raw_async(crate::v2_wire::RawProbeReq::SpawnRaw {
        spec_bytes: spec.to_bytes(),
    })
    .await?
    {
        crate::v2_wire::RawProbeResp::Handle(h) => Ok(h),
        _ => Err(CallError::Decode("expected Handle".into())),
    }
}

#[doc(hidden)]
pub async fn stop_actor_raw_async(actor_raw: u64) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::StopActorRaw { actor_raw }).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn decode_fail_probe_raw_async(raw: u64, detail: &str) -> Result<(), CallError> {
    let _ = probe_raw_async(crate::v2_wire::RawProbeReq::DecodeFailRaw {
        raw,
        detail: detail.to_string(),
    })
    .await?;
    Ok(())
}

/// Expose `fh` of a `FamilyRead` for revocation testing.
#[doc(hidden)]
pub fn family_read_raw_fh<S: StateKind>(fam: &FamilyRead<S>) -> u64 {
    fam.fh
}
