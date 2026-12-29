//! Host runtime backend (`#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]`), backed by `funga-stroma-core`.
use crate::codec::{
    CallError, Codec, EventKind, IntoKey, Key, KeyType, Kind, RequestKind, StateData, StateKind, Status,
};
use crate::handler::{GroupResult, GroupState, Handler, PairGroupState};
use crate::handles::{
    ActorRef, Emit, EventRead, FamilyRead, FamilySlot, GrantedInstancesHandle, LogRead, PluginHandle, Read, SendFut,
    StateSlot, To, ToFamily, WindowHandle,
};
use crate::params::{Ask, Ctx, HandedOnMark, HandlerErr, ParamMeta, Ret, RetOutcome, RunInput, StagedLookup, Window};
use crate::pass::{PassMode, PassNodeMeta};
use crate::pass_order::{PassOrder, Place};
use crate::plugin::{ErasedGroupMember, Plugin, Setup, SetupError};
use crate::v2_wire::{RawKeyRange, RawWindowSpec, WINDOW_MODE_AROUND, WINDOW_MODE_TAIL};
use funga_stroma_core::chan::event::{EventOverload, EventRecv, EventSub};
use funga_stroma_core::chan::request::{AskWatch, Handing, HandingCell, Overload, Passed, ReplyTx};
use funga_stroma_core::erased::{ErasedEvent, ErasedRecv, ErasedReq, ReplyBody};
use funga_stroma_core::notify::{Listener, Notify};
use funga_stroma_core::rt_test::{SettleOutcome, TraceEvent};
#[cfg(not(target_arch = "wasm32"))]
use funga_stroma_core::sched::{NativeCfg, NativeExec, Policy, Sched, SchedCfg};
use funga_stroma_core::seam::{Either, Instant, Select2};
use funga_stroma_core::slot::{ScopeId, SlotCore, Visibility};
use funga_stroma_core::system::{FamilyIdx, WriteTxn};
use funga_stroma_core::window::{KeyRange, WindowAt, WindowCut};
use funga_stroma_core::{EventRef, ReqRef, StateRef, System};
use parking_lot::Mutex;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

const FAMILY_WATCH_BIT: u64 = 1u64 << 63;

// Native window and pattern registries

/// What a window's cursor says now; `None` before there is one.
pub(crate) type NativeCursorFn = Arc<dyn Fn() -> Option<RawWindowSpec> + Send + Sync>;
pub(crate) type NativeCursorHook = (Option<Arc<Notify>>, NativeCursorFn);

struct NativeWindowSpecEntry {
    fam_id: funga_stroma_core::FamilyHandleId,
    mode: u8,
    limit: u32,
    range: RawKeyRange,
    cursor: Option<NativeCursorHook>,
}

/// The family of a window, and what the window holds of it now.
fn native_window(window_id: u32) -> Option<(funga_stroma_core::FamilyHandleId, WindowCut)> {
    let (fam_id, mode, limit, range, cursor) = {
        let windows = NATIVE_WINDOWS.lock();
        let e = windows.get(&window_id)?;
        (
            e.fam_id,
            e.mode,
            e.limit,
            e.range.clone(),
            e.cursor.as_ref().map(|(_, read)| read.clone()),
        )
    };
    let spec = cursor.and_then(|read| read()).unwrap_or(RawWindowSpec {
        // Before there is a cursor: the end of the family.
        mode: if mode == WINDOW_MODE_AROUND {
            WINDOW_MODE_TAIL
        } else {
            mode
        },
        range,
        ..RawWindowSpec::default()
    });
    let limit = if spec.limit > 0 { spec.limit } else { limit };
    Some((fam_id, spec.into_cut(limit as usize)))
}

struct NativePatternSpecEntry {
    sys_key: u64,
    scope: ScopeId,
    pattern: String,
    suffix_kind: String,
    dir: String,
}

static NEXT_NATIVE_WINDOW_ID: AtomicU32 = AtomicU32::new(1);
static NEXT_NATIVE_PATTERN_ID: AtomicU32 = AtomicU32::new(1);

static NATIVE_WINDOWS: LazyLock<Mutex<HashMap<u32, NativeWindowSpecEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static NATIVE_PATTERNS: LazyLock<Mutex<HashMap<u32, NativePatternSpecEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(crate) fn eval_native_window<S: StateKind + Codec>(
    handle: WindowHandle<S>,
) -> Result<Option<Window<S>>, crate::params::HandlerErr>
where
    S::Key: Ord,
{
    let Some((_, cut)) = native_window(handle.window_id) else {
        return Ok(None);
    };
    let Ok((sys, fam)) = funga_stroma_core::system::resolve_family_handle(handle.family.id) else {
        return Ok(None);
    };
    let _rg = sys.commit_read_guard();
    if !sys.has_current_perm_family(&fam, "read") {
        return Ok(None);
    }
    if sys.check_current_perm_family(&fam, "read").is_err() {
        return Ok(None);
    }

    let total_len = fam.keys.lock().len();
    let change_seq = fam.current_change_seq();
    // The same rows as those it is woken for (`eval_native_window_fp`).
    let staged = funga_stroma_core::seam::current_txn(sys.sys_key())
        .is_some_and(|t| !t.lock().staged_family_entries(fam.id).is_empty());
    if !staged {
        let (rows, _) = sys.window_rows(&fam, &cut, sys.current_gated_module_name().as_deref());
        let decode =
            |(kb, vb): (Vec<u8>, funga_stroma_core::kind::Bytes)| Ok((S::Key::decode_key(&kb)?, S::from_bytes(&vb)?));
        let rows = rows
            .into_iter()
            .map(decode)
            .collect::<Result<Vec<_>, crate::codec::DecodeError>>();
        let rows = rows.map_err(|e| crate::params::HandlerErr::Call(CallError::Decode(e.0)))?;
        return Ok(Some(Window::new(Arc::new(rows), total_len, change_seq, handle.family)));
    }
    // With the family's writes of this very commit, which are nowhere but in it yet.
    let read = |(lo, hi): KeyRange, limit: usize, from_end: bool| {
        let range = RawKeyRange(lo, hi)
            .typed::<S::Key>()
            .map_err(|e| CallError::Decode(e.0));
        let mut rows = range.and_then(|r| handle.family.sync_try_range_values_dir_internal(r, limit, from_end))?;
        if from_end {
            rows.reverse();
        }
        Ok(rows)
    };
    let rows = match &cut.at {
        WindowAt::Head => read(cut.range.clone(), cut.limit, false),
        WindowAt::Tail => read(cut.range.clone(), cut.limit, true),
        WindowAt::Around { anchor, before, after } => read(cut.before(anchor), *before, true).and_then(|mut rows| {
            let mut from = read(cut.from(anchor), after.saturating_add(1), false)?;
            if from.first().is_none_or(|(k, _)| k.encode_key() != *anchor) {
                from.truncate(*after);
            }
            rows.extend(from);
            rows.truncate(cut.limit);
            Ok(rows)
        }),
    }
    .map_err(crate::params::HandlerErr::Call)?;

    Ok(Some(Window::new(Arc::new(rows), total_len, change_seq, handle.family)))
}

fn eval_native_window_fp(
    window_id: u32,
    scope: ScopeId,
    range_sub: Option<&funga_stroma_core::FamilyRangeSub>,
) -> Option<u64> {
    let (fam_id, cut) = native_window(window_id)?;
    let (sys, fam) = funga_stroma_core::system::resolve_family_handle(fam_id).ok()?;
    if !sys.has_scope_perm_family(scope, &fam, "read") {
        if let Some(sub) = range_sub {
            sub.set_range(funga_stroma_core::KeyRangeInterest::Empty);
        }
        return None;
    }

    let _rg = sys.commit_read_guard();
    let (rows, interest) = sys.window_rows(&fam, &cut, sys.scope_gated_module(scope).as_deref());
    if let Some(sub) = range_sub {
        sub.set_range(interest);
    }

    let mut fp: u64 = 0xcbf2_9ce4_8422_2325;
    let mix = |h: &mut u64, bytes: &[u8]| {
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x0100_0000_01b3);
        }
    };
    for (kb, vb) in &rows {
        mix(&mut fp, &(kb.len() as u32).to_le_bytes());
        mix(&mut fp, kb);
        mix(&mut fp, &(vb.len() as u32).to_le_bytes());
        mix(&mut fp, vb);
    }
    mix(&mut fp, &(rows.len() as u64).to_le_bytes());
    Some(fp)
}

pub(crate) fn eval_native_pattern(pattern_id: u32) -> Arc<Vec<String>> {
    let spec_opt = NATIVE_PATTERNS.lock().get(&pattern_id).map(|e| {
        (
            e.sys_key,
            e.scope,
            e.pattern.clone(),
            e.suffix_kind.clone(),
            e.dir.clone(),
        )
    });
    let Some((sys_key, scope, pattern, suffix_kind, dir)) = spec_opt else {
        return Arc::new(Vec::new());
    };
    let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key) else {
        return Arc::new(Vec::new());
    };
    let caller_mod = sys.scope_gated_module(scope);
    Arc::new(sys.matching_granted_instances(caller_mod.as_deref(), &pattern, &suffix_kind, &dir))
}

// Output publisher erasure

type OutToArcFn = Box<dyn Fn(Box<dyn Any + Send + Sync>) -> Arc<dyn Any + Send + Sync> + Send + Sync>;
type OutIsEqualFn = Box<dyn Fn(&Arc<dyn Any + Send + Sync>) -> bool + Send + Sync>;
type OutStageArcRef<'a> = &'a dyn Fn(&System, &mut WriteTxn, Arc<dyn Any + Send + Sync>);
type OutStageArcFn = Box<dyn Fn(&System, &mut WriteTxn, Arc<dyn Any + Send + Sync>) + Send + Sync>;

/// Type-erased native state publisher built from `Ret::OutSlot` (`()` or `StateSlot<S>`).
#[doc(hidden)]
pub struct NativeOutSlot {
    pub(crate) slot_id: Option<u64>,
    pub(crate) core: Option<Arc<SlotCore>>,
    pub(crate) gone_err: Option<CallError>,
    pub(crate) to_arc: OutToArcFn,
    /// True if the candidate `Arc<S>` encodes identically to the slot's current value.
    pub(crate) is_equal: OutIsEqualFn,
    /// Stage into a handler's atomic [`WriteTxn`].
    pub(crate) stage_arc: OutStageArcFn,
    /// Commit directly to the host slot if changed (returns `true` if changed, `false` if equal no-op).
    #[allow(dead_code)]
    pub(crate) publish_arc: Box<dyn Fn(Arc<dyn Any + Send + Sync>) -> bool + Send + Sync>,
}

#[doc(hidden)]
pub trait IntoNativeOutSlot {
    fn into_native_out(self) -> NativeOutSlot;
}

impl IntoNativeOutSlot for () {
    fn into_native_out(self) -> NativeOutSlot {
        NativeOutSlot {
            slot_id: None,
            core: None,
            gone_err: None,
            to_arc: Box::new(|_| Arc::new(())),
            is_equal: Box::new(|_| false),
            stage_arc: Box::new(|_, _, _| {}),
            publish_arc: Box::new(|_| false),
        }
    }
}

impl<S: StateKind + Codec> IntoNativeOutSlot for StateSlot<S> {
    fn into_native_out(self) -> NativeOutSlot {
        match self.resolve_any() {
            Ok((sys, res)) => {
                let core_arc = res.core().clone();
                let slot_id = Some(core_arc.id);
                let core = Some(core_arc.clone());
                match res {
                    crate::handles::imp::ResolvedState::Typed(r) => {
                        let r_eq = r.clone();
                        let r_stage = r.clone();
                        let sys_pub = sys;
                        NativeOutSlot {
                            slot_id,
                            core,
                            gone_err: None,
                            to_arc: Box::new(|b| match b.downcast::<S>() {
                                Ok(v) => Arc::new(Arc::new(*v)),
                                Err(_) => Arc::new(()),
                            }),
                            is_equal: Box::new(move |a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return false;
                                };
                                r_eq.read(|cur| funga_stroma_core::kind::unchanged(cur, arc_s))
                                    .ok()
                                    .flatten()
                                    .unwrap_or(false)
                            }),
                            stage_arc: Box::new(move |sys_ref, txn, a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return;
                                };
                                if sys_ref.check_write(&r_stage, &**arc_s).is_ok() {
                                    let _ = r_stage.stage_into_txn(sys_ref, txn, arc_s.clone(), None);
                                }
                            }),
                            publish_arc: Box::new(move |a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return false;
                                };
                                if sys_pub.check_write(&r, &**arc_s).is_err() {
                                    return false;
                                }
                                let Ok(v) = funga_stroma_core::kind::copy_of(&**arc_s) else {
                                    return false;
                                };
                                let changed = r
                                    .publish_if_changed_checked(v, None, funga_stroma_core::kind::unchanged)
                                    .unwrap_or(false);
                                if !changed {
                                    sys_pub.record_noop_publish(&r.core);
                                }
                                if matches!(r.core.status(), Status::Empty | Status::Starting) {
                                    r.core.set_status(Status::Ready);
                                }
                                changed
                            }),
                        }
                    }
                    crate::handles::imp::ResolvedState::Erased(c, st) => {
                        let st_eq = st.clone();
                        let st_stage = st.clone();
                        let c_stage = c.clone();
                        let sys_pub = sys;
                        NativeOutSlot {
                            slot_id,
                            core,
                            gone_err: None,
                            to_arc: Box::new(|b| match b.downcast::<S>() {
                                Ok(v) => Arc::new(Arc::new(*v)),
                                Err(_) => Arc::new(()),
                            }),
                            is_equal: Box::new(move |a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return false;
                                };
                                let cand = arc_s.to_bytes();
                                st_eq.latest().is_some_and(|(_, cur)| cur.as_ref() == cand.as_slice())
                            }),
                            stage_arc: Box::new(move |sys_ref, txn, a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return;
                                };
                                if sys_ref.check_state(Some(&c_stage), &**arc_s).is_err() {
                                    return;
                                }
                                sys_ref.stage_state_erased(
                                    txn,
                                    c_stage.clone(),
                                    st_stage.clone(),
                                    arc_s.to_bytes(),
                                    None,
                                );
                            }),
                            publish_arc: Box::new(move |a| {
                                let Some(arc_s) = a.downcast_ref::<Arc<S>>() else {
                                    return false;
                                };
                                if sys_pub.check_state(Some(&c), &**arc_s).is_err() {
                                    return false;
                                }
                                let new_bytes = arc_s.to_bytes();
                                let changed = st.publish_if_changed(&new_bytes, None).unwrap_or(false);
                                if !changed {
                                    sys_pub.record_noop_publish(&c);
                                }
                                if matches!(c.status(), Status::Empty | Status::Starting) {
                                    c.set_status(Status::Ready);
                                }
                                changed
                            }),
                        }
                    }
                }
            }
            Err(e) => NativeOutSlot {
                slot_id: None,
                core: None,
                gone_err: Some(e),
                to_arc: Box::new(|_| Arc::new(())),
                is_equal: Box::new(|_| false),
                stage_arc: Box::new(|_, _, _| {}),
                publish_arc: Box::new(|_| false),
            },
        }
    }
}

// Native trigger registration

pub(crate) enum NativeTrigger {
    None,
    Req { mb: ErasedGroupMailbox },
    Event { ev: ErasedEventSub, is_batch: bool },
}

type WatchVersionFn = Box<dyn Fn() -> Option<u64> + Send + Sync>;
type WatchRebindFn = Box<dyn Fn(u64) -> Option<(Arc<SlotCore>, Arc<Notify>, WatchVersionFn)> + Send + Sync>;

pub(crate) struct NativeWatchEntry {
    pub slot_id: u64,
    pub core: Option<Arc<SlotCore>>,
    pub notify: Arc<Notify>,
    pub version_fn: WatchVersionFn,
    pub rebirth: Option<Arc<Notify>>,
    pub rebind_fn: Option<WatchRebindFn>,
}

impl NativeWatchEntry {
    pub(crate) fn try_rebind(&mut self) -> bool {
        let Some(rebind) = self.rebind_fn.as_ref() else {
            return false;
        };
        let cur_id = self.core.as_ref().map(|c| c.id).unwrap_or(0);
        if let Some((new_core, new_notify, new_ver_fn)) = rebind(cur_id) {
            self.core = Some(new_core);
            self.notify = new_notify;
            self.version_fn = new_ver_fn;
            return true;
        }
        false
    }
}

#[allow(dead_code)]
pub(crate) struct NativeDepEntry {
    pub core: Arc<SlotCore>,
    pub notify: Arc<Notify>,
    pub optional: bool,
}

pub struct NativeParamReg {
    pub(crate) scope: ScopeId,
    pub(crate) trigger: NativeTrigger,
    pub(crate) watches: Vec<NativeWatchEntry>,
    pub(crate) deps: Vec<NativeDepEntry>,
    pub(crate) family_writes: Vec<(&'static str, funga_stroma_core::FamilyHandleId)>,
    pub(crate) errors: Vec<(&'static str, &'static str, CallError)>,
}

impl NativeParamReg {
    pub(crate) fn new(scope: ScopeId) -> Self {
        Self {
            scope,
            trigger: NativeTrigger::None,
            watches: Vec::new(),
            deps: Vec::new(),
            family_writes: Vec::new(),
            errors: Vec::new(),
        }
    }

    pub(crate) fn add_error(&mut self, kind: &'static str, err: CallError) {
        self.errors.push((kind, "read", err));
    }

    pub(crate) fn add_error_dir(&mut self, kind: &'static str, dir: &'static str, err: CallError) {
        self.errors.push((kind, dir, err));
    }

    pub(crate) fn add_family_write(&mut self, kind: &'static str, id: funga_stroma_core::FamilyHandleId) {
        self.family_writes.push((kind, id));
    }

    pub(crate) fn set_req_trigger<M: RequestKind + Codec>(&mut self, r: ReqRef<M>, is_batch: bool)
    where
        M::Reply: Codec,
    {
        self.trigger = NativeTrigger::Req {
            mb: ErasedGroupMailbox::new(r, is_batch),
        };
    }

    pub(crate) fn set_erased_req_trigger<M: RequestKind + Codec>(
        &mut self,
        sys: System,
        core: Arc<SlotCore>,
        er: Arc<dyn ErasedReq>,
        is_batch: bool,
    ) where
        M::Reply: Codec,
    {
        self.trigger = NativeTrigger::Req {
            mb: ErasedGroupMailbox::new_erased::<M>(sys, core, er, is_batch),
        };
    }

    pub(crate) fn set_event_trigger<E: EventKind + Codec>(
        &mut self,
        sys: System,
        ev_handle: EventRead<E>,
        r: EventRef<E>,
        is_batch: bool,
    ) {
        self.trigger = NativeTrigger::Event {
            ev: ErasedEventSub::new(sys, ev_handle, r),
            is_batch,
        };
    }

    pub(crate) fn set_erased_event_trigger<E: EventKind + Codec>(
        &mut self,
        sys: System,
        ev_handle: EventRead<E>,
        core: Arc<SlotCore>,
        er: Arc<dyn ErasedEvent>,
        is_batch: bool,
    ) {
        self.trigger = NativeTrigger::Event {
            ev: ErasedEventSub::new_erased::<E>(sys, ev_handle, core, er),
            is_batch,
        };
    }

    pub(crate) fn add_watch_any<S: StateKind + Codec>(
        &mut self,
        sys: System,
        read_handle: Read<S>,
        res: crate::handles::imp::ResolvedState<S>,
        optional: bool,
    ) {
        let scope = self.scope;
        let orig_slot_id = read_handle.slot_id();
        let core = res.core().clone();
        let rebirth = if core.visibility() == Visibility::Exported {
            Some(sys.slot_rebirth_notify(&core.kind, &core.family_ns, &core.key))
        } else {
            None
        };
        let sys_rb = sys.clone();
        let rebind_fn: Option<WatchRebindFn> = if rebirth.is_some() {
            Some(Box::new(move |cur_core_id: u64| {
                let (_, next_res) = read_handle.resolve_any().ok()?;
                let next_core = next_res.core().clone();
                if next_core.id == cur_core_id || next_core.is_gone() {
                    return None;
                }
                let sys_v = sys_rb.clone();
                match next_res {
                    crate::handles::imp::ResolvedState::Typed(r) => {
                        let notify = r.notifier();
                        let c = r.core.clone();
                        let c_v = c.clone();
                        Some((
                            c,
                            notify,
                            Box::new(move || {
                                if !sys_v.has_scope_perm_slot(scope, &c_v, "read") {
                                    return optional.then_some(u64::MAX);
                                }
                                r.meta().map(|m| m.version)
                            }) as WatchVersionFn,
                        ))
                    }
                    crate::handles::imp::ResolvedState::Erased(c, st) => {
                        let notify = st.notifier();
                        let c_v = c.clone();
                        Some((
                            c,
                            notify,
                            Box::new(move || {
                                if !sys_v.has_scope_perm_slot(scope, &c_v, "read") {
                                    return optional.then_some(u64::MAX);
                                }
                                st.meta().map(|m| m.version)
                            }) as WatchVersionFn,
                        ))
                    }
                }
            }))
        } else {
            None
        };
        match res {
            crate::handles::imp::ResolvedState::Typed(r) => {
                let notify = r.notifier();
                let c = r.core.clone();
                let c_v = c.clone();
                let sys_v = sys;
                self.watches.push(NativeWatchEntry {
                    slot_id: orig_slot_id,
                    core: Some(c),
                    notify,
                    version_fn: Box::new(move || {
                        if !sys_v.has_scope_perm_slot(scope, &c_v, "read") {
                            return optional.then_some(u64::MAX);
                        }
                        r.meta().map(|m| m.version)
                    }),
                    rebirth,
                    rebind_fn,
                });
            }
            crate::handles::imp::ResolvedState::Erased(c, st) => {
                let notify = st.notifier();
                let c_v = c.clone();
                let sys_v = sys;
                self.watches.push(NativeWatchEntry {
                    slot_id: orig_slot_id,
                    core: Some(c),
                    notify,
                    version_fn: Box::new(move || {
                        if !sys_v.has_scope_perm_slot(scope, &c_v, "read") {
                            return optional.then_some(u64::MAX);
                        }
                        st.meta().map(|m| m.version)
                    }),
                    rebirth,
                    rebind_fn,
                });
            }
        }
    }

    pub(crate) fn add_watch_family(&mut self, sys: System, fam: Arc<FamilyIdx>, optional: bool) {
        let scope = self.scope;
        let slot_id = FAMILY_WATCH_BIT | fam.id;
        let notify = fam.change_notify.clone();
        self.watches.push(NativeWatchEntry {
            slot_id,
            core: None,
            notify,
            version_fn: Box::new(move || {
                if !sys.has_scope_perm_family(scope, &fam, "read") {
                    return optional.then_some(u64::MAX);
                }
                Some(fam.current_change_seq().saturating_add(1))
            }),
            rebirth: None,
            rebind_fn: None,
        });
    }

    pub(crate) fn add_dep(&mut self, core: Arc<SlotCore>, notify: Arc<Notify>, optional: bool) {
        self.deps.push(NativeDepEntry { core, notify, optional });
    }

    pub(crate) fn add_window(
        &mut self,
        window_id: u32,
        fam_id: funga_stroma_core::FamilyHandleId,
        kind: &'static str,
        is_watch: bool,
        optional: bool,
    ) {
        let (sys, fam) = match funga_stroma_core::system::resolve_family_handle(fam_id) {
            Ok(v) => v,
            Err(e) => {
                self.add_error(kind, e);
                return;
            }
        };
        if !is_watch {
            return;
        }
        let scope = self.scope;
        let cursor_notify = NATIVE_WINDOWS
            .lock()
            .get(&window_id)
            .and_then(|e| e.cursor.as_ref()?.0.clone());
        let tracker: Arc<Mutex<(Option<u64>, u64)>> = Arc::new(Mutex::new((None, 0)));
        // RAII range-filtered subscription owned by this window's watch entries (no relay task).
        let range_sub = Arc::new(fam.subscribe_range());
        let range_notify = range_sub.notify().clone();
        let make_ver_fn =
            |tr: Arc<Mutex<(Option<u64>, u64)>>, rs: Arc<funga_stroma_core::FamilyRangeSub>| -> WatchVersionFn {
                Box::new(move || {
                    let Some(fp) = eval_native_window_fp(window_id, scope, Some(&rs)) else {
                        let mut g = tr.lock();
                        g.0 = None;
                        return optional.then_some(u64::MAX);
                    };
                    let mut g = tr.lock();
                    if g.0 != Some(fp) {
                        g.0 = Some(fp);
                        g.1 = g.1.saturating_add(1).min(u64::MAX - 1);
                    }
                    Some(g.1.max(1))
                })
            };
        self.watches.push(NativeWatchEntry {
            slot_id: FAMILY_WATCH_BIT | fam.id,
            core: None,
            notify: range_notify,
            version_fn: make_ver_fn(tracker.clone(), range_sub.clone()),
            rebirth: None,
            rebind_fn: None,
        });
        if let Some(cn) = cursor_notify {
            self.watches.push(NativeWatchEntry {
                slot_id: FAMILY_WATCH_BIT | fam.id,
                core: None,
                notify: cn,
                version_fn: make_ver_fn(tracker, range_sub),
                rebirth: None,
                rebind_fn: None,
            });
        }
        let _ = sys;
    }

    pub(crate) fn add_pattern(&mut self, pattern_id: u32, kind: &'static str, is_watch: bool) {
        let Some(sys_key) = NATIVE_PATTERNS.lock().get(&pattern_id).map(|e| e.sys_key) else {
            self.add_error(kind, CallError::InvalidHandle);
            return;
        };
        let sys = match funga_stroma_core::system::resolve_sys(sys_key) {
            Ok(s) => s,
            Err(e) => {
                self.add_error(kind, e);
                return;
            }
        };
        if !is_watch {
            return;
        }
        let tracker: Arc<Mutex<(Option<Vec<String>>, u64)>> = Arc::new(Mutex::new((None, 0)));
        self.watches.push(NativeWatchEntry {
            slot_id: 0,
            core: None,
            notify: sys.module_lifecycle_notify.clone(),
            version_fn: Box::new(move || {
                let cur = (*eval_native_pattern(pattern_id)).clone();
                let mut g = tracker.lock();
                if g.0.as_ref() != Some(&cur) {
                    g.0 = Some(cur);
                    g.1 = g.1.saturating_add(1).min(u64::MAX - 1);
                }
                Some(g.1.max(1))
            }),
            rebirth: None,
            rebind_fn: None,
        });
    }
}

// Erased native mailboxes and events

/// The obligation to answer one request, whatever its reply type: a [`ReplyTx`]. The loop that runs the handler
/// holds it until the handler has ended.
pub(crate) trait AnyReply: Send {
    fn answer(self: Box<Self>, v: Result<Box<dyn Any + Send>, CallError>);
    fn into_tx(self: Box<Self>) -> Box<dyn Any + Send>;
    fn watch(&self) -> Option<AskWatch>;
}
pub(crate) type ErasedReplyTx = Box<dyn AnyReply>;

impl<R: Send + 'static> AnyReply for ReplyTx<R> {
    fn answer(self: Box<Self>, v: Result<Box<dyn Any + Send>, CallError>) {
        let v = v.and_then(|any| {
            any.downcast::<R>()
                .map(|v| *v)
                .map_err(|_| CallError::Failed("reply type mismatch".into()))
        });
        (*self).send(v);
    }
    fn into_tx(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
    fn watch(&self) -> Option<AskWatch> {
        ReplyTx::watch(self)
    }
}

/// Where the reply of a request handed on goes ([`HandingCell`]), whatever its type.
pub(crate) trait TakesReply: Send + Sync {
    fn take_reply(&self, reply: Option<ErasedReplyTx>, passed: Arc<Passed>);
}
impl<R: Send + 'static> TakesReply for HandingCell<R> {
    fn take_reply(&self, reply: Option<ErasedReplyTx>, passed: Arc<Passed>) {
        // `hand_on` ties both to one `R`; were they to differ, the reply is dropped and answers `NoReply`.
        let reply = reply
            .and_then(|r| r.into_tx().downcast::<ReplyTx<R>>().ok())
            .map(|b| *b);
        *self.lock() = Some(Handing { reply, passed });
    }
}

/// A [`HandingCell`] paired with an [`crate::Asker::if_gone`] fallback applied when the handler commits.
pub(crate) struct HandTargetWithGone<R> {
    cell: Arc<HandingCell<R>>,
    on_gone: Mutex<Option<crate::params::OnGone<R>>>,
}

impl<R> HandTargetWithGone<R> {
    pub(crate) fn new(cell: Arc<HandingCell<R>>, on_gone: crate::params::OnGone<R>) -> Self {
        Self {
            cell,
            on_gone: Mutex::new(Some(on_gone)),
        }
    }
}

impl<R: Send + 'static> TakesReply for HandTargetWithGone<R> {
    fn take_reply(&self, reply: Option<ErasedReplyTx>, passed: Arc<Passed>) {
        let on_gone = self.on_gone.lock().take();
        let reply = reply
            .and_then(|r| r.into_tx().downcast::<ReplyTx<R>>().ok())
            .map(|b| match on_gone {
                Some(fallback) => (*b).or_if_gone(fallback),
                None => *b,
            });
        *self.cell.lock() = Some(Handing { reply, passed });
    }
}

/// A handler has ended well with `value`, before its commit. If it handed its request on, the reply goes to the
/// message that the commit is about to deliver, and with it the duty to answer; else it stays here.
/// `Err`: the handler used the `Asker` of another request, which was judged by that one's way (circles, steps): then it
/// has failed, and the reply stays here too.
fn hand_over(
    value: &(dyn Any + Send),
    reply: Option<ErasedReplyTx>,
    slot: &SlotCore,
    ctx: &Ctx,
) -> Result<Option<ErasedReplyTx>, (CallError, Option<ErasedReplyTx>)> {
    let Some(mark) = value.downcast_ref::<HandedOnMark>() else {
        return Ok(reply);
    };
    let this = Ask {
        slot: slot.id,
        watch: reply.as_ref().and_then(|r| r.watch()),
        passed: ctx.passed.clone(),
    };
    if !mark.1.is(&this) {
        let why = "a request was handed on with the `Asker` of another one: use the one its own `In` gave";
        return Err((CallError::Failed(why.into()), reply));
    }
    let step = Passed {
        slot: slot.id,
        kind: slot.kind.clone(),
        from: ctx.sender_mod,
        // Looked up now: once the asker is gone, nobody knows any more which module it was.
        sender_mod_name: ctx
            .sender_mod_name
            .clone()
            .or_else(|| ctx.sys.actor_acts_for(ctx.sender_actor).map(Arc::from)),
        sender_actor: ctx.sender_actor,
        before: ctx.passed.clone(),
    };
    mark.0.take_reply(reply, Arc::new(step));
    Ok(None)
}

/// The answer to a request whose handler was stopped with its actor. Its asker may not know this actor: a
/// request that was handed on ends as if the member had never been there.
fn stopped_answer(ctx: &Ctx) -> CallError {
    if ctx.passed.is_some() {
        CallError::Gone("it was removed while it served the request".into())
    } else {
        CallError::Stopped
    }
}

/// RAII ledger settlement guard for one-way (`tell`) envelopes delivered to native actors.
/// Settles one received one-way message on the runtime's ledger exactly once (on drop if
/// nobody did). Borrows the ledger from the mailbox it came from (no shared
/// reference count touched per message).
pub(crate) struct NativeOneWayGuard<'a> {
    #[cfg(feature = "faults")]
    slot: &'a funga_stroma_core::slot::SlotCore,
    ledger: &'a funga_stroma_core::chan::request::Ledger,
    settled: bool,
}

impl<'a> NativeOneWayGuard<'a> {
    fn new(
        ledger: &'a funga_stroma_core::chan::request::Ledger,
        #[cfg(feature = "faults")] slot: &'a funga_stroma_core::slot::SlotCore,
    ) -> Self {
        Self {
            ledger,
            settled: false,
            #[cfg(feature = "faults")]
            slot,
        }
    }
    fn settle_ok(mut self) {
        #[cfg(feature = "faults")]
        if let Some(c) = self.ledger.faults.get() {
            c.recovered(self.slot);
        }
        self.settled = true;
        self.ledger.settle::<()>(&Ok(()));
    }
    fn settle_err(mut self, err: &CallError) {
        #[cfg(feature = "faults")]
        if let Some(c) = self.ledger.faults.get() {
            c.failed(self.slot, err);
        }
        self.settled = true;
        self.ledger.settle::<()>(&Err(err.clone()));
    }
}

impl Drop for NativeOneWayGuard<'_> {
    fn drop(&mut self) {
        if !self.settled {
            #[cfg(feature = "faults")]
            if let Some(c) = self.ledger.faults.get() {
                c.failed(self.slot, &CallError::Stopped);
            }
            self.settled = true;
            self.ledger.settle::<()>(&Err(CallError::Stopped));
        }
    }
}

#[allow(dead_code)]
pub(crate) struct NativeEnvelope<'a> {
    pub msg_any: Box<dyn Any + Send>,
    pub reply: Option<ErasedReplyTx>,
    pub oneway: Option<NativeOneWayGuard<'a>>,
    pub seq: u64,
    pub sender_mod: u32,
    pub sender_mod_name: Option<Arc<str>>,
    pub sender_actor: u64,
    pub missed: u64,
    pub passed: Option<Arc<Passed>>,
}

impl NativeEnvelope<'_> {
    /// What the handler may know of the request that came to `slot`.
    fn ask(&self, slot: &SlotCore) -> Ask {
        Ask {
            slot: slot.id,
            watch: self.reply.as_ref().and_then(|r| r.watch()),
            passed: self.passed.clone(),
        }
    }
}

/// A received message or event before its one-way guard is attached.
struct RawEnvelope {
    msg_any: Box<dyn Any + Send>,
    reply: Option<ErasedReplyTx>,
    oneway: bool,
    seq: u64,
    sender_mod: u32,
    sender_mod_name: Option<Arc<str>>,
    sender_actor: u64,
    missed: u64,
    passed: Option<Arc<Passed>>,
}

/// A message read in place for a handler that may decline: a fresh decode of the waiting
/// message (no `Clone` bound: messages are `Codec`), and who sent it.
pub(crate) struct Peeked {
    pub msg_any: Box<dyn Any + Send>,
    pub seq: u64,
    pub sender_mod: u32,
    pub sender_mod_name: Option<Arc<str>>,
    pub sender_actor: u64,
    pub has_reply: bool,
    pub watch: Option<AskWatch>,
    pub passed: Option<Arc<Passed>>,
}

type PeekCopyFn = Box<dyn Fn(u64) -> Option<Peeked> + Send + Sync>;
type PeekFromFn = Box<dyn Fn() -> Option<(u64, u32, u64)> + Send + Sync>;
type TakeIfFn = Box<dyn Fn(u64) -> Option<RawEnvelope> + Send + Sync>;

/// How a message member's mailbox is read for handler decline.
struct DeclineSource {
    /// The head, copied, if it is the one numbered so; the original stays first in the queue, marked as started.
    start_copy: PeekCopyFn,
    /// The handler declined it: it is not started any more.
    give_back: Box<dyn Fn(u64) + Send + Sync>,
    /// The head's order number and sender (module, actor), for one sender's order across kinds.
    peek_from: PeekFromFn,
    /// Take the head only if it is still the one numbered so: its handler has run.
    take_if: TakeIfFn,
    /// The same, to start on it now: not if its asker was told `Deadline` meanwhile.
    start_if: TakeIfFn,
}

type GroupRecvIfDyn = dyn Fn(&dyn Fn(u64) -> bool) -> Option<RawEnvelope> + Send + Sync;
type GroupRecvIfFn = Box<GroupRecvIfDyn>;
type GroupRebindFn = Box<dyn Fn() -> Option<(Arc<SlotCore>, Arc<Notify>)> + Send + Sync>;

/// Handler decline counters ([`Runtime::decline_counts`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeclineCounts {
    pub declined: u64,
    pub reoffered: u64,
    pub refused: u64,
}

/// A group member whose head input was declined: it waits for room in
/// `target`. Dropping it stops counting as a waiter there and leaves the registry of parked members.
struct ParkedInput {
    idx: usize,
    seq: u64,
    /// The input's sender (module, actor): a later message from it waits behind this one.
    from: (u32, u64),
    target: u64,
    need: usize,
    /// The slot this member serves (whose mailbox holds the input).
    served: u64,
    room: Arc<dyn funga_stroma_core::chan::request::RoomWatch>,
    listener: Listener,
    sys: System,
}

impl Drop for ParkedInput {
    fn drop(&mut self) {
        self.room.remove_space_waiter();
        self.sys.parked_on.lock().remove(&self.served);
    }
}

/// What one run of a group handler came to, after its commit and bookkeeping ([`run_once`]).
enum RunAnswer {
    /// Committed; the value to answer with, and to whom (nobody for a one-way message, and none if the
    /// request was handed on).
    Ok(Box<dyn Any + Send>, Option<ErasedReplyTx>),
    /// The sender's answer: the handler's error, or `Crashed`.
    Err(CallError),
    /// The group is stopping; nothing was committed.
    Stopped,
    /// The handler declined its input, on a member that may decline; nothing committed.
    Declined(crate::params::Declined),
    /// The handler succeeded but its input was no longer there to claim (a drain answered its
    /// sender meanwhile): nothing committed, so the drain's answer stays true.
    Lost,
}

/// Storage abstraction shared by single-state (`s.group(a)`) and two-state (`s.group((a, b))`)
/// native handler groups. Monomorphized per group so `s.group(a)` pays zero extra cost.
trait NativeGroupHost: Send + 'static {
    type Working: Send + 'static;
    type Looks: Copy + Send + Sync + 'static;

    fn wait_ready(&self, stopw: &mut funga_stroma_core::notify::FlagWait) -> impl Future<Output = bool> + Send;
    fn set_ready(&self);
    fn load(&self, looks: Self::Looks) -> Option<Self::Working>;
    #[allow(clippy::too_many_arguments)]
    fn commit(
        &self,
        sys: &System,
        actor_id: u64,
        pass: Option<&Arc<NativePassEngine>>,
        new_state: Option<Self::Working>,
        should_pub: bool,
        looks: Self::Looks,
        committed: funga_stroma_core::WriteTxn,
    );
}

fn load_one_state<S: StateKind + Codec>(
    res: &crate::handles::imp::ResolvedState<S>,
    looks_only: bool,
) -> Option<GroupState<S>> {
    match res {
        crate::handles::imp::ResolvedState::Typed(r) => match r.held() {
            Some(held) if looks_only => Some(GroupState::Held(held)),
            Some(held) => funga_stroma_core::kind::copy_of(&*held).ok().map(GroupState::Own),
            None => r
                .read(|s| funga_stroma_core::kind::copy_of(s).ok())
                .ok()
                .flatten()
                .flatten()
                .map(GroupState::Own),
        },
        crate::handles::imp::ResolvedState::Erased(core, st) => st.latest().and_then(|(_, b)| match S::from_bytes(&b) {
            Ok(v) => Some(GroupState::Own(v)),
            Err(e) => {
                core.record_decode_failure(&e.0);
                None
            }
        }),
    }
}

struct SingleGroupHost<S: StateKind + Codec> {
    state_out: NativeOutSlot,
    state_res: crate::handles::imp::ResolvedState<S>,
    state_core: Arc<SlotCore>,
}

impl<S: StateKind + Codec> NativeGroupHost for SingleGroupHost<S> {
    type Working = GroupState<S>;
    type Looks = bool;

    async fn wait_ready(&self, stopw: &mut funga_stroma_core::notify::FlagWait) -> bool {
        let notify = self.state_res.notifier();
        let mut state_l = notify.listener_from(0);
        while self.state_res.meta().is_none() {
            let wait_st = std::pin::pin!(state_l.changed());
            match (Select2 {
                a: &mut *stopw,
                b: wait_st,
            })
            .await
            {
                Either::Left(()) => return false,
                Either::Right(()) => {}
            }
        }
        true
    }

    fn set_ready(&self) {
        self.state_core.set_status(Status::Ready);
    }

    #[inline]
    fn load(&self, looks: bool) -> Option<GroupState<S>> {
        load_one_state(&self.state_res, looks)
    }

    #[inline]
    fn commit(
        &self,
        sys: &System,
        actor_id: u64,
        pass: Option<&Arc<NativePassEngine>>,
        new_state: Option<GroupState<S>>,
        should_pub: bool,
        looks: bool,
        mut committed: funga_stroma_core::WriteTxn,
    ) {
        if let Some(GroupState::Own(st_val)) = new_state
            && should_pub
            && !looks
        {
            let arc: Arc<dyn Any + Send + Sync> = Arc::new(Arc::new(st_val));
            if let Some(p) = pass {
                p.commit_pass_with_txn(
                    actor_id,
                    self.state_core.id,
                    arc,
                    &self.state_out.is_equal,
                    &self.state_out.stage_arc,
                    committed,
                );
                return;
            }
            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
            (self.state_out.stage_arc)(sys, &mut committed, arc);
        }
        if !committed.is_empty() {
            sys.commit_txn(committed);
        }
    }
}

struct PairGroupHost<A: StateKind + Codec, B: StateKind + Codec> {
    out_a: NativeOutSlot,
    res_a: crate::handles::imp::ResolvedState<A>,
    core_a: Arc<SlotCore>,
    out_b: NativeOutSlot,
    res_b: crate::handles::imp::ResolvedState<B>,
    core_b: Arc<SlotCore>,
}

impl<A: StateKind + Codec, B: StateKind + Codec> NativeGroupHost for PairGroupHost<A, B> {
    type Working = PairGroupState<A, B>;
    type Looks = (bool, bool);

    async fn wait_ready(&self, stopw: &mut funga_stroma_core::notify::FlagWait) -> bool {
        let notify_a = self.res_a.notifier();
        let notify_b = self.res_b.notifier();
        let mut la = notify_a.listener_from(0);
        let mut lb = notify_b.listener_from(0);
        while self.res_a.meta().is_none() || self.res_b.meta().is_none() {
            let wait_both = std::pin::pin!(std::future::poll_fn(|cx| {
                if self.res_a.meta().is_none() && la.poll_changed(cx).is_ready() {
                    return Poll::Ready(());
                }
                if self.res_b.meta().is_none() && lb.poll_changed(cx).is_ready() {
                    return Poll::Ready(());
                }
                Poll::Pending
            }));
            match (Select2 {
                a: &mut *stopw,
                b: wait_both,
            })
            .await
            {
                Either::Left(()) => return false,
                Either::Right(()) => {}
            }
        }
        true
    }

    fn set_ready(&self) {
        self.core_a.set_status(Status::Ready);
        self.core_b.set_status(Status::Ready);
    }

    fn load(&self, looks: (bool, bool)) -> Option<PairGroupState<A, B>> {
        let a = load_one_state(&self.res_a, looks.0)?;
        let b = load_one_state(&self.res_b, looks.1)?;
        Some((a, b))
    }

    fn commit(
        &self,
        sys: &System,
        actor_id: u64,
        pass: Option<&Arc<NativePassEngine>>,
        new_state: Option<PairGroupState<A, B>>,
        should_pub: bool,
        looks: (bool, bool),
        mut committed: funga_stroma_core::WriteTxn,
    ) {
        let (wr_a, wr_b) = match new_state {
            Some((a, b)) if should_pub => (
                match a {
                    GroupState::Own(v) if !looks.0 => Some(v),
                    _ => None,
                },
                match b {
                    GroupState::Own(v) if !looks.1 => Some(v),
                    _ => None,
                },
            ),
            _ => (None, None),
        };
        match (wr_a, wr_b) {
            (Some(a), Some(b)) => {
                let arc_a: Arc<dyn Any + Send + Sync> = Arc::new(Arc::new(a));
                let arc_b: Arc<dyn Any + Send + Sync> = Arc::new(Arc::new(b));
                if let Some(p) = pass {
                    p.commit_pass_pair_with_txn(
                        actor_id,
                        self.core_a.id,
                        arc_a,
                        &self.out_a.is_equal,
                        &self.out_a.stage_arc,
                        self.core_b.id,
                        arc_b,
                        &self.out_b.is_equal,
                        &self.out_b.stage_arc,
                        committed,
                    );
                    return;
                }
                {
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    (self.out_a.stage_arc)(sys, &mut committed, arc_a);
                    (self.out_b.stage_arc)(sys, &mut committed, arc_b);
                }
                sys.commit_txn(committed);
            }
            (Some(a), None) => {
                let arc_a: Arc<dyn Any + Send + Sync> = Arc::new(Arc::new(a));
                if let Some(p) = pass {
                    p.commit_pass_with_txn(
                        actor_id,
                        self.core_a.id,
                        arc_a,
                        &self.out_a.is_equal,
                        &self.out_a.stage_arc,
                        committed,
                    );
                    return;
                }
                {
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    (self.out_a.stage_arc)(sys, &mut committed, arc_a);
                }
                sys.commit_txn(committed);
            }
            (None, Some(b)) => {
                let arc_b: Arc<dyn Any + Send + Sync> = Arc::new(Arc::new(b));
                if let Some(p) = pass {
                    p.commit_pass_with_txn(
                        actor_id,
                        self.core_b.id,
                        arc_b,
                        &self.out_b.is_equal,
                        &self.out_b.stage_arc,
                        committed,
                    );
                    return;
                }
                {
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    (self.out_b.stage_arc)(sys, &mut committed, arc_b);
                }
                sys.commit_txn(committed);
            }
            (None, None) => {
                if !committed.is_empty() {
                    sys.commit_txn(committed);
                }
            }
        }
    }
}

/// What every run of a group's handlers shares.
struct GroupRunCx<'a, St, L> {
    sys: &'a System,
    rec: &'a funga_stroma_core::system::ActorRec,
    actor_id: u64,
    turn: &'a funga_stroma_core::turn::Turn,
    commit: &'a (dyn Fn(Option<St>, bool, L, funga_stroma_core::WriteTxn) + Send + Sync),
    local_reset: Option<&'a (dyn Fn() + Send + Sync)>,
}

/// The parts of a group member a run uses (borrowed apart from its mailbox, which the input's
/// one-way guards borrow meanwhile).
struct MemberRun<'a, St: Send + 'static, L: Copy> {
    kind: &'static str,
    /// The slot this member serves.
    slot: &'a SlotCore,
    is_async: bool,
    looks_only: L,
    run: &'a mut crate::plugin::GroupSyncRunFn<St>,
    run_async: &'a mut crate::plugin::GroupAsyncRunFn<St>,
    reset: &'a mut Box<dyn FnMut() + Send>,
}

#[cfg(feature = "faults")]
async fn stopped_during_mount(sys: &System, kind: &str, stop: &mut funga_stroma_core::notify::FlagWait) -> bool {
    use crate::faults::Fault;
    let Some(Fault::Mount(delay)) = sys
        .ledger
        .faults
        .get()
        .and_then(|c| c.hit(kind, |f| matches!(f, Fault::Mount(_))))
    else {
        return false;
    };
    matches!(
        (Select2 {
            a: stop,
            b: sys.rt.sleep(delay)
        })
        .await,
        Either::Left(())
    )
}

#[cfg(feature = "faults")]
async fn before_commit(
    sys: &System,
    kind: &str,
    stop: &mut funga_stroma_core::notify::FlagWait,
) -> Result<(), CallError> {
    use crate::faults::Fault;
    let hit = sys
        .ledger
        .faults
        .get()
        .and_then(|c| c.hit(kind, |f| matches!(f, Fault::Fail | Fault::Panic | Fault::Commit(_))));
    match hit {
        Some(Fault::Fail) => Err(CallError::Failed(format!("injected failure in {kind}"))),
        Some(Fault::Panic) => Err(CallError::Crashed(format!("injected panic in {kind}"))),
        Some(Fault::Commit(d)) => match (Select2 {
            a: stop,
            b: sys.rt.sleep(d),
        })
        .await
        {
            Either::Left(()) => Err(CallError::Stopped),
            Either::Right(()) => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Run a group member's handler once on `input` inside `txn`, sync or async, and settle what it
/// came to: commit on success, count an error, reset after a crash, stop with the group.
/// The one copy of this logic: messages, batches and handlers that may decline all use it. A
/// decline is returned as such only when `may_decline`; otherwise it is counted, logged and
/// answered `Full`. `claim` gives the input's reply just before the commit; one that was left in its queue
/// while it ran is taken then, and if it is gone, nothing is committed (`Lost`).
#[allow(clippy::too_many_arguments)]
async fn run_once<St: Send + 'static, L: Copy>(
    m: MemberRun<'_, St, L>,
    mut cur_state: St,
    input: &mut RunInput,
    txn: &Arc<Mutex<funga_stroma_core::WriteTxn>>,
    cx: &GroupRunCx<'_, St, L>,
    stopw: &mut funga_stroma_core::notify::FlagWait,
    may_decline: bool,
    claim: &mut (dyn FnMut() -> Option<Option<ErasedReplyTx>> + Send),
) -> RunAnswer {
    let (sys, actor_id) = (cx.sys, cx.actor_id);
    let ended: Result<(Option<St>, GroupResult), String> = if m.is_async {
        let run_async = m.run_async;
        let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
            let _tu = funga_stroma_core::turn::enter(cx.turn);
            run_async(cur_state, input, &crate::params::NoStaged)
        }))
        .map_err(|e| funga_stroma_core::func::runner::panic_msg(&e));
        match built {
            Err(msg) => Err(msg),
            Ok(fut) => {
                let fut = WithRtCatch::new_actor(sys.clone(), cx.rec.name.clone(), actor_id, txn.clone(), fut);
                let fut = TurnBound { turn: cx.turn, fut };
                match (Select2 { a: &mut *stopw, b: fut }).await {
                    Either::Left(()) => {
                        roll_back(txn, actor_id);
                        return RunAnswer::Stopped;
                    }
                    Either::Right(Ok((new_state, res))) => Ok((Some(new_state), res)),
                    Either::Right(Err(msg)) => Err(msg),
                }
            }
        }
    } else {
        let run = m.run;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
            let _tu = funga_stroma_core::turn::enter(cx.turn);
            run(&mut cur_state, input, &crate::params::NoStaged)
        })) {
            Ok(res) => Ok((Some(cur_state), res)),
            Err(e) => Err(funga_stroma_core::func::runner::panic_msg(&e)),
        }
    };
    #[cfg(feature = "faults")]
    let ended = if matches!(&ended, Ok((_, Ok(_))))
        && let Err(e) = before_commit(sys, &m.slot.kind, stopw).await
    {
        match e {
            CallError::Stopped => {
                roll_back(txn, actor_id);
                return RunAnswer::Stopped;
            }
            CallError::Crashed(msg) => Err(msg),
            other => {
                cx.rec.health.errors.fetch_add(1, Ordering::Relaxed);
                return RunAnswer::Err(other);
            }
        }
    } else {
        ended
    };
    match ended {
        Ok((new_state, Ok((should_pub, _, reply_any)))) => {
            let Some(reply) = claim() else {
                roll_back(txn, actor_id);
                return RunAnswer::Lost;
            };
            let reply = match hand_over(&*reply_any, reply, m.slot, &input.ctx) {
                Ok(reply) => reply,
                Err((why, reply)) => {
                    roll_back(txn, actor_id);
                    cx.rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    if let Some(r) = reply {
                        r.answer(Err(why.clone()));
                    }
                    return RunAnswer::Err(why);
                }
            };
            let committed = std::mem::replace(&mut *txn.lock(), funga_stroma_core::WriteTxn::new(actor_id));
            (cx.commit)(new_state, should_pub, m.looks_only, committed);
            RunAnswer::Ok(reply_any, reply)
        }
        Ok((_, Err(HandlerErr::Declined(d)))) if may_decline => RunAnswer::Declined(d),
        Ok((_, Err(e))) => {
            cx.rec.health.errors.fetch_add(1, Ordering::Relaxed);
            RunAnswer::Err(answer_of(e, m.kind, sys))
        }
        Err(msg) => {
            cx.rec.health.crashes.fetch_add(1, Ordering::Relaxed);
            *cx.rec.health.last_error.lock() = Some(format!("crash: {msg}"));
            (m.reset)();
            if let Some(r) = cx.local_reset {
                r();
            }
            RunAnswer::Err(CallError::Crashed(msg))
        }
    }
}

/// Tell a handler about to run which targets its group is parked on with earlier inputs, so its
/// `send_or_decline` to them declines and the parked inputs reach them first.
fn set_declined_targets(txn: &Mutex<funga_stroma_core::WriteTxn>, parked: &[ParkedInput], before: u64) {
    if parked.is_empty() {
        return;
    }
    let targets: Vec<u64> = parked.iter().filter(|p| p.seq < before).map(|p| p.target).collect();
    txn.lock().set_declined_targets(targets);
}

/// A handler error as its sender's answer. A decline reaching here was made by a handler that did
/// not declare the target (`.declines_on`) or cannot decline (a `Batch`, event or state handler,
/// a plain actor): counted and logged, and answered `Full`.
fn answer_of(e: HandlerErr, kind: &str, sys: &System) -> CallError {
    if let HandlerErr::Declined(d) = &e
        && !d.handing
    {
        sys.record_decline_refused(format!(
            "the `{kind}` handler declined on `{}`, which it did not declare or cannot decline on; \
             answered Full. Declare it in build: `.on_with(..).declines_on(&target)` on a handler taking `In<M>`",
            d.label
        ));
    }
    e.into_call_error()
}

/// Drops what a handler staged. Before its sender hears that it failed: whoever does finds the places free that it had reserved.
/// Returns the targets that answered it `Full`.
fn roll_back(txn: &Mutex<funga_stroma_core::WriteTxn>, actor_id: u64) -> Vec<Arc<SlotCore>> {
    let mut staged = std::mem::replace(&mut *txn.lock(), funga_stroma_core::WriteTxn::new(actor_id));
    staged.take_answered_full()
}

/// The input a handler ran on is about to be settled with `ended`, so what the handler staged is dropped. If `ended` is `Full` and
/// nobody waits to hear it, the input is lost and recorded.
fn roll_back_and_tell(
    sys: &System,
    actor_id: u64,
    txn: &Mutex<funga_stroma_core::WriteTxn>,
    ended: &CallError,
    somebody_waits: bool,
) {
    let targets = roll_back(txn, actor_id);
    if !somebody_waits && matches!(ended, CallError::Full) {
        sys.record_input_lost_to_full(actor_id, &targets);
    }
}

/// Why a decline cannot be parked, if it cannot; the input is then answered `Full`.
#[allow(clippy::too_many_arguments)]
fn decline_refusal(
    d: &crate::params::Declined,
    kind: &str,
    declared: &[u64],
    served: u64,
    has_reply: bool,
    sender_actor: u64,
    sys: &System,
) -> Option<String> {
    let label = &d.label;
    if !declared.contains(&d.target) {
        return Some(format!(
            "the `{kind}` handler declined on `{label}`, which it did not declare; answered Full. \
             Declare it in build: `.on_with(..).declines_on(&target)`"
        ));
    }
    let share = d.room.share();
    if d.need > share {
        return Some(format!(
            "the `{kind}` handler needs {} places in `{label}`, more than its share ({share}), so room \
             will never come; answered Full. Send one message that carries the items",
            d.need
        ));
    }
    if has_reply && sender_actor != 0 && d.consumer == Some(sender_actor) {
        return Some(format!(
            "the `{kind}` handler was asked by the consumer of `{label}`, which waits for this answer \
             and so cannot make room; declining would deadlock; answered Full. Deliver through a \
             private one-way message to your own group and decline there"
        ));
    }
    if !sys.try_park(served, d.target) {
        return Some(format!(
            "the `{kind}` handler would wait for room in `{label}`, whose consumer waits, directly or \
             through others, for room in this handler's own queue; declining would deadlock; answered Full"
        ));
    }
    None
}

#[doc(hidden)]
pub struct ErasedGroupMailbox {
    pub(crate) core: Arc<SlotCore>,
    pub(crate) notify: Arc<Notify>,
    /// Optional second notifier polled directly by the group loop (e.g. a window's cursor slot)
    /// so combining two sources never spawns a relay task.
    pub(crate) extra_notify: Option<Arc<Notify>>,
    pub(crate) is_batch: bool,
    pub(crate) rebirth: Option<Arc<Notify>>,
    ledger: Arc<funga_stroma_core::chan::request::Ledger>,
    peek_fn: Box<dyn Fn() -> Option<u64> + Send + Sync>,
    recv_one_fn: Box<dyn Fn() -> Option<RawEnvelope> + Send + Sync>,
    /// State members only: receive the newest value only if `allow(seq)` holds for the
    /// order number it is delivered with, judged after the value and its number are read.
    recv_if_fn: Option<GroupRecvIfFn>,
    /// Message members only (handler decline): read the head in place and take it later.
    decline: Option<DeclineSource>,
    recv_all_fn: Box<dyn Fn() -> Vec<RawEnvelope> + Send + Sync>,
    attach_seq_fn: Box<dyn Fn(Arc<AtomicU64>) + Send + Sync>,
    set_track_seq_fn: Box<dyn Fn(bool) + Send + Sync>,
    rebind_fn: Option<GroupRebindFn>,
}

/// RAII guard disabling global `send_seq` stamping on a typed mailbox while served by a
/// standalone single-handler actor (`spawn_sync`/`spawn_async`), and restoring it on exit.
struct StandaloneSeqGuard<'a>(&'a ErasedGroupMailbox);

impl<'a> StandaloneSeqGuard<'a> {
    fn new(mb: &'a ErasedGroupMailbox) -> Self {
        mb.set_track_seq(false);
        Self(mb)
    }
}

impl Drop for StandaloneSeqGuard<'_> {
    fn drop(&mut self) {
        self.0.set_track_seq(true);
    }
}

impl ErasedGroupMailbox {
    pub(crate) fn new<M: RequestKind + Codec>(r: ReqRef<M>, is_batch: bool) -> Self {
        let core = r.core.clone();
        let notify = r.mb.notify.clone();
        let mb1 = r.mb.clone();
        let mb2 = r.mb.clone();
        let mb3 = r.mb.clone();
        let mb4 = r.mb.clone();
        let raw = |e: funga_stroma_core::chan::request::Envelope<M, M::Reply>| RawEnvelope {
            msg_any: Box::new(e.msg),
            oneway: e.reply.is_none(),
            reply: e.reply.map(|tx| Box::new(tx) as ErasedReplyTx),
            seq: e.seq,
            sender_mod: e.from,
            sender_mod_name: e.sender_mod_name,
            sender_actor: e.sender_actor,
            missed: 0,
            passed: e.passed,
        };
        let mb5 = r.mb.clone();
        let mb6 = r.mb.clone();
        let mb7 = r.mb.clone();
        let mb8 = r.mb.clone();
        let mb9 = r.mb.clone();
        let ledger = r.mb.ledger.clone();
        Self {
            core,
            notify,
            extra_notify: None,
            is_batch,
            rebirth: None,
            ledger,
            peek_fn: Box::new(move || mb1.peek_seq()),
            recv_one_fn: Box::new(move || mb2.try_recv().map(raw)),
            recv_if_fn: None,
            decline: (!M::MOVED).then(|| DeclineSource {
                give_back: Box::new(move |seq| mb9.give_back(seq)),
                start_copy: Box::new(move |seq| {
                    let (bytes, mut p) = mb5.start_on_copy(seq, |e| {
                        (
                            e.msg.to_bytes(),
                            Peeked {
                                msg_any: Box::new(()),
                                seq: e.seq,
                                sender_mod: e.from,
                                sender_mod_name: e.sender_mod_name.clone(),
                                sender_actor: e.sender_actor,
                                has_reply: e.reply.is_some(),
                                watch: e.reply.as_ref().and_then(|r| r.watch()),
                                passed: e.passed.clone(),
                            },
                        )
                    })?;
                    p.msg_any = Box::new(M::from_bytes(&bytes).ok()?);
                    Some(p)
                }),
                peek_from: Box::new(move || mb6.peek_with(|e| (e.seq, e.from, e.sender_actor))),
                take_if: Box::new(move |seq| mb7.try_recv_if_seq(seq).map(raw)),
                start_if: Box::new(move |seq| mb8.try_start_if_seq(seq).map(raw)),
            }),
            recv_all_fn: Box::new(move || mb3.try_recv_all().into_iter().map(raw).collect()),
            attach_seq_fn: Box::new(|_| {}),
            set_track_seq_fn: Box::new(move |track| mb4.set_track_seq(track)),
            rebind_fn: None,
        }
    }

    pub(crate) fn new_erased<M: RequestKind + Codec>(
        sys: System,
        core: Arc<SlotCore>,
        er: Arc<dyn ErasedReq>,
        is_batch: bool,
    ) -> Self
    where
        M::Reply: Codec,
    {
        let notify = er.notifier();
        let er1 = er.clone();
        let er2 = er.clone();
        let er5 = er.clone();
        let er6 = er.clone();
        let er7 = er.clone();
        let er8 = er.clone();
        let er9 = er.clone();
        let er3 = er;
        let ledger1 = sys.ledger.clone();
        let ledger2 = sys.ledger.clone();
        let core_dec1 = core.clone();
        let core_dec2 = core.clone();
        let core_dec3 = core.clone();
        let ledger3 = sys.ledger.clone();
        let core_dec4 = core.clone();
        let ledger4 = sys.ledger.clone();
        let convert = |e: funga_stroma_core::erased::ErasedEnvelope,
                       ledger: &funga_stroma_core::chan::request::Ledger,
                       dec_core: &Arc<SlotCore>|
         -> Option<RawEnvelope> {
            let msg = match M::from_bytes(&e.msg) {
                Ok(v) => v,
                Err(d) => {
                    dec_core.record_decode_failure(&d.0);
                    if let Some(r) = e.reply {
                        r(Err(CallError::Decode(d.0)));
                    } else {
                        ledger.settle::<()>(&Err(CallError::Decode(d.0)));
                    }
                    return None;
                }
            };
            let watch = e.watch;
            let reply = e.reply.map(|r| {
                let give = Box::new(move |v: Result<M::Reply, CallError>| r(v.map(|v| ReplyBody::V(v.to_bytes()))));
                Box::new(ReplyTx::<M::Reply>::from_fn(give, watch)) as ErasedReplyTx
            });
            Some(RawEnvelope {
                msg_any: Box::new(msg),
                oneway: reply.is_none(),
                reply,
                seq: e.seq,
                sender_mod: e.from,
                sender_mod_name: e.sender_mod_name,
                sender_actor: e.sender_actor,
                missed: 0,
                passed: e.passed,
            })
        };
        let ledger = sys.ledger.clone();
        Self {
            core,
            notify,
            extra_notify: None,
            is_batch,
            rebirth: None,
            ledger,
            peek_fn: Box::new(move || er1.peek_seq()),
            recv_one_fn: Box::new(move || {
                loop {
                    let e = er2.try_recv()?;
                    if let Some(env) = convert(e, &ledger1, &core_dec1) {
                        return Some(env);
                    }
                }
            }),
            recv_if_fn: None,
            decline: Some(DeclineSource {
                give_back: Box::new(move |seq| er9.give_back(seq)),
                start_copy: Box::new(move |seq| {
                    let p = er5.start_on_copy(seq)?;
                    let msg = M::from_bytes(&p.msg).ok()?;
                    Some(Peeked {
                        msg_any: Box::new(msg),
                        seq: p.seq,
                        sender_mod: p.from,
                        sender_mod_name: p.sender_mod_name,
                        sender_actor: p.sender_actor,
                        has_reply: p.has_reply,
                        watch: p.watch,
                        passed: p.passed,
                    })
                }),
                peek_from: Box::new(move || er6.peek_bytes().map(|p| (p.seq, p.from, p.sender_actor))),
                take_if: Box::new(move |seq| {
                    let e = er7.try_recv_if_seq(seq)?;
                    convert(e, &ledger3, &core_dec3)
                }),
                start_if: Box::new(move |seq| {
                    let e = er8.try_start_if_seq(seq)?;
                    convert(e, &ledger4, &core_dec4)
                }),
            }),
            recv_all_fn: Box::new(move || {
                er3.try_recv_all()
                    .into_iter()
                    .filter_map(|e| convert(e, &ledger2, &core_dec2))
                    .collect()
            }),
            attach_seq_fn: Box::new(|_| {}),
            set_track_seq_fn: Box::new(|_| {}),
            rebind_fn: None,
        }
    }

    /// Wrap a typed native event subscription as a handler-group member source sharing the
    /// group's single serialized arrival order.
    pub(crate) fn new_event<E: EventKind + Codec>(
        sys: System,
        ev_handle: EventRead<E>,
        r: EventRef<E>,
        is_batch: bool,
    ) -> Self {
        let core = r.core.clone();
        let sub: EventSub<E> = r.chan.subscribe(256, EventOverload::DropOldest);
        let notify = sub.notifier();
        Self::build_event_source::<E>(sys, ev_handle, core, notify, GroupEvSub::Typed(sub), is_batch)
    }

    /// Wrap an erased (WASM-bridged) event subscription as a handler-group member source sharing
    /// the group's single serialized arrival order.
    pub(crate) fn new_erased_event<E: EventKind + Codec>(
        sys: System,
        ev_handle: EventRead<E>,
        core: Arc<SlotCore>,
        er: Arc<dyn ErasedEvent>,
        is_batch: bool,
    ) -> Self {
        let sub = er.subscribe(256, EventOverload::DropOldest, None, 0);
        let notify = sub.notifier();
        Self::build_event_source::<E>(sys, ev_handle, core, notify, GroupEvSub::Erased(sub), is_batch)
    }

    fn build_event_source<E: EventKind + Codec>(
        sys: System,
        ev_handle: EventRead<E>,
        core: Arc<SlotCore>,
        notify: Arc<Notify>,
        initial_sub: GroupEvSub<E>,
        is_batch: bool,
    ) -> Self {
        let state = Arc::new(Mutex::new(GroupEvState {
            core: core.clone(),
            sub: initial_sub,
            order_seq: None,
            missed: 0,
        }));
        let rebirth = if core.visibility() == Visibility::Exported {
            Some(sys.slot_rebirth_notify(&core.kind, &core.family_ns, &core.key))
        } else {
            None
        };
        let st_peek = state.clone();
        let st_one = state.clone();
        let st_all = state.clone();
        let st_seq = state.clone();
        let rebind_fn: Option<GroupRebindFn> = if rebirth.is_some() {
            let st_rb = state;
            Some(Box::new(move || {
                let cur_id = st_rb.lock().core.id;
                let (_, res) = ev_handle.resolve_any().ok()?;
                match res {
                    crate::handles::imp::ResolvedEvent::Typed(r) => {
                        if r.core.id == cur_id || r.core.is_gone() {
                            return None;
                        }
                        let next_core = r.core.clone();
                        let sub = r.chan.subscribe(256, EventOverload::DropOldest);
                        let next_notify = sub.notifier();
                        let mut g = st_rb.lock();
                        if let Some(seq) = g.order_seq.clone() {
                            sub.attach_order_seq(seq);
                        }
                        g.core = next_core.clone();
                        g.sub = GroupEvSub::Typed(sub);
                        Some((next_core, next_notify))
                    }
                    crate::handles::imp::ResolvedEvent::Erased(c, er) => {
                        if c.id == cur_id || c.is_gone() {
                            return None;
                        }
                        let sub = er.subscribe(256, EventOverload::DropOldest, None, 0);
                        let next_notify = sub.notifier();
                        let mut g = st_rb.lock();
                        if let Some(seq) = g.order_seq.clone() {
                            sub.attach_order_seq(seq);
                        }
                        g.core = c.clone();
                        g.sub = GroupEvSub::Erased(sub);
                        Some((c, next_notify))
                    }
                }
            }))
        } else {
            None
        };
        let ledger = sys.ledger.clone();
        Self {
            core,
            notify,
            extra_notify: None,
            is_batch,
            rebirth,
            ledger,
            peek_fn: Box::new(move || {
                let g = st_peek.lock();
                match &g.sub {
                    GroupEvSub::Typed(s) => s.peek_order_seq(),
                    GroupEvSub::Erased(s) => s.peek_order_seq(),
                }
            }),
            recv_one_fn: Box::new(move || {
                let mut g = st_one.lock();
                loop {
                    let dec_core = g.core.clone();
                    match &mut g.sub {
                        GroupEvSub::Typed(s) => match s.try_recv()? {
                            EventRecv::Missed(n) => {
                                g.missed = g.missed.saturating_add(n);
                            }
                            EventRecv::Event(it) => {
                                let missed = std::mem::take(&mut g.missed);
                                let v = match E::from_bytes(&it.value.to_bytes()) {
                                    Ok(v) => v,
                                    Err(d) => {
                                        dec_core.record_decode_failure(&d.0);
                                        continue;
                                    }
                                };
                                return Some(RawEnvelope {
                                    msg_any: Box::new(v),
                                    reply: None,
                                    oneway: false,
                                    seq: it.order_seq,
                                    sender_mod: 0,
                                    sender_mod_name: None,
                                    sender_actor: 0,
                                    missed,
                                    passed: None,
                                });
                            }
                        },
                        GroupEvSub::Erased(s) => {
                            let order_seq = s.peek_order_seq().unwrap_or(0);
                            match s.try_recv()? {
                                ErasedRecv::Missed(n) => {
                                    g.missed = g.missed.saturating_add(n);
                                }
                                ErasedRecv::Event(bytes, _) => match E::from_bytes(&bytes) {
                                    Ok(v) => {
                                        let missed = std::mem::take(&mut g.missed);
                                        return Some(RawEnvelope {
                                            msg_any: Box::new(v),
                                            reply: None,
                                            oneway: false,
                                            seq: order_seq,
                                            sender_mod: 0,
                                            sender_mod_name: None,
                                            sender_actor: 0,
                                            missed,
                                            passed: None,
                                        });
                                    }
                                    Err(d) => {
                                        dec_core.record_decode_failure(&d.0);
                                    }
                                },
                            }
                        }
                    }
                }
            }),
            recv_if_fn: None,
            decline: None,
            recv_all_fn: Box::new(move || {
                let mut g = st_all.lock();
                let mut out = Vec::new();
                loop {
                    let dec_core = g.core.clone();
                    match &mut g.sub {
                        GroupEvSub::Typed(s) => match s.try_recv() {
                            None => break,
                            Some(EventRecv::Missed(n)) => {
                                g.missed = g.missed.saturating_add(n);
                            }
                            Some(EventRecv::Event(it)) => {
                                let missed = std::mem::take(&mut g.missed);
                                match E::from_bytes(&it.value.to_bytes()) {
                                    Ok(v) => out.push(RawEnvelope {
                                        msg_any: Box::new(v),
                                        reply: None,
                                        oneway: false,
                                        seq: it.order_seq,
                                        sender_mod: 0,
                                        sender_mod_name: None,
                                        sender_actor: 0,
                                        missed,
                                        passed: None,
                                    }),
                                    Err(d) => {
                                        dec_core.record_decode_failure(&d.0);
                                    }
                                }
                            }
                        },
                        GroupEvSub::Erased(s) => {
                            let order_seq = s.peek_order_seq().unwrap_or(0);
                            match s.try_recv() {
                                None => break,
                                Some(ErasedRecv::Missed(n)) => {
                                    g.missed = g.missed.saturating_add(n);
                                }
                                Some(ErasedRecv::Event(bytes, _)) => match E::from_bytes(&bytes) {
                                    Ok(v) => {
                                        let missed = std::mem::take(&mut g.missed);
                                        out.push(RawEnvelope {
                                            msg_any: Box::new(v),
                                            reply: None,
                                            oneway: false,
                                            seq: order_seq,
                                            sender_mod: 0,
                                            sender_mod_name: None,
                                            sender_actor: 0,
                                            missed,
                                            passed: None,
                                        });
                                    }
                                    Err(d) => {
                                        dec_core.record_decode_failure(&d.0);
                                    }
                                },
                            }
                        }
                    }
                }
                out
            }),
            attach_seq_fn: Box::new(move |seq| {
                let mut g = st_seq.lock();
                g.order_seq = Some(seq.clone());
                match &g.sub {
                    GroupEvSub::Typed(s) => s.attach_order_seq(seq),
                    GroupEvSub::Erased(s) => s.attach_order_seq(seq),
                }
            }),
            set_track_seq_fn: Box::new(|_| {}),
            rebind_fn,
        }
    }

    /// Wrap a typed native state slot as a coalescing handler-group member source sharing the
    /// group's single serialized order. Not a synchronous pass node.
    pub(crate) fn new_state<S: StateKind + Codec>(
        sys: System,
        read_handle: Read<S>,
        r: StateRef<S>,
        is_optional: bool,
    ) -> Self {
        let core = r.core.clone();
        let notify = r.notifier();
        Self::build_state_source::<S>(sys, read_handle, core, notify, GroupStateCell::Typed(r), is_optional)
    }

    /// Wrap an erased (WASM-bridged) state slot as a coalescing handler-group member source
    /// sharing the group's single serialized order. Not a synchronous pass node.
    pub(crate) fn new_erased_state<S: StateKind + Codec>(
        sys: System,
        read_handle: Read<S>,
        core: Arc<SlotCore>,
        es: Arc<dyn funga_stroma_core::erased::ErasedState>,
        is_optional: bool,
    ) -> Self {
        let notify = es.notifier();
        let cell = GroupStateCell::Erased(core.clone(), es);
        Self::build_state_source::<S>(sys, read_handle, core, notify, cell, is_optional)
    }

    pub(crate) fn new_window<S: StateKind + Codec>(handle: WindowHandle<S>, is_optional: bool) -> Option<Self>
    where
        S::Key: Ord,
    {
        let scope = funga_stroma_core::seam::current_setup_scope();
        let (sys, fam) = funga_stroma_core::system::resolve_family_handle(handle.family.id).ok()?;
        let cursor_notify = NATIVE_WINDOWS
            .lock()
            .get(&handle.window_id)
            .and_then(|e| e.cursor.as_ref()?.0.clone());
        // RAII range-filtered subscription owned by this mailbox (dropped with the group or on
        // failed setup). Cursor notifications are polled directly via `extra_notify`: no relay task.
        let range_sub = Arc::new(fam.subscribe_range());
        let notify = range_sub.notify().clone();
        let rs_peek = range_sub.clone();
        let rs_one = range_sub;
        let mut ns_buf = [0u8; 5];
        ns_buf[0] = 0xFE;
        ns_buf[1..5].copy_from_slice(&handle.window_id.to_le_bytes());
        let dummy_core = sys
            .declare_state_core::<crate::facts::HealthState>(scope, Visibility::Private, &ns_buf, ())
            .ok()?;
        let ledger = sys.ledger.clone();
        let state: Arc<Mutex<(Option<u64>, u64, bool)>> = Arc::new(Mutex::new((None, 0, false)));
        let st_peek = state.clone();
        let st_one = state;
        let sys_peek = sys.clone();
        let sys_one = sys;
        let wid = handle.window_id;
        Some(Self {
            core: dummy_core,
            notify,
            extra_notify: cursor_notify,
            is_batch: false,
            rebirth: None,
            ledger,
            peek_fn: Box::new(move || {
                let mut g = st_peek.lock();
                match eval_native_window_fp(wid, scope, Some(&rs_peek)) {
                    None => {
                        g.0 = None;
                        if is_optional && !g.2 {
                            if g.1 == 0 {
                                g.1 = sys_peek
                                    .ledger
                                    .shared_order_seq()
                                    .fetch_add(1, Ordering::Relaxed)
                                    .max(1);
                            }
                            Some(g.1)
                        } else {
                            None
                        }
                    }
                    Some(fp) => {
                        g.2 = false;
                        if g.0 != Some(fp) {
                            if g.1 == 0 {
                                g.1 = sys_peek
                                    .ledger
                                    .shared_order_seq()
                                    .fetch_add(1, Ordering::Relaxed)
                                    .max(1);
                            }
                            Some(g.1)
                        } else {
                            None
                        }
                    }
                }
            }),
            recv_one_fn: Box::new(move || {
                let mut g = st_one.lock();
                let seq = std::mem::take(&mut g.1).max(1);
                let _rg = sys_one.commit_read_guard();
                match eval_native_window_fp(wid, scope, Some(&rs_one)) {
                    None => {
                        g.0 = None;
                        if !is_optional || g.2 {
                            return None;
                        }
                        g.2 = true;
                        let none_win: Option<Window<S>> = None;
                        Some(RawEnvelope {
                            msg_any: Box::new(none_win),
                            reply: None,
                            oneway: false,
                            seq,
                            sender_mod: 0,
                            sender_mod_name: None,
                            sender_actor: 0,
                            missed: 0,
                            passed: None,
                        })
                    }
                    Some(fp) => {
                        g.0 = Some(fp);
                        g.2 = false;
                        let win_opt = eval_native_window::<S>(handle).ok().flatten();
                        Some(RawEnvelope {
                            msg_any: Box::new(win_opt),
                            reply: None,
                            oneway: false,
                            seq,
                            sender_mod: 0,
                            sender_mod_name: None,
                            sender_actor: 0,
                            missed: 0,
                            passed: None,
                        })
                    }
                }
            }),
            recv_if_fn: None,
            decline: None,
            recv_all_fn: Box::new(Vec::new),
            attach_seq_fn: Box::new(|_| {}),
            set_track_seq_fn: Box::new(|_| {}),
            rebind_fn: None,
        })
    }

    pub(crate) fn new_pattern(pattern_id: u32, _kind: &'static str) -> Option<Self> {
        let scope = funga_stroma_core::seam::current_setup_scope();
        let sys_key = NATIVE_PATTERNS
            .lock()
            .get(&pattern_id)
            .map(|e| e.sys_key)
            .unwrap_or_else(funga_stroma_core::seam::current_sys);
        let sys = funga_stroma_core::system::resolve_sys(sys_key).ok()?;
        let mut ns_buf = [0u8; 5];
        ns_buf[0] = 0xFD;
        ns_buf[1..5].copy_from_slice(&pattern_id.to_le_bytes());
        let dummy_core = sys
            .declare_state_core::<crate::facts::HealthState>(scope, Visibility::Private, &ns_buf, ())
            .ok()?;
        let notify = sys.module_lifecycle_notify.clone();
        let ledger = sys.ledger.clone();
        let state: Arc<Mutex<(Option<Vec<String>>, u64)>> = Arc::new(Mutex::new((None, 0)));
        let st_peek = state.clone();
        let st_one = state;
        let sys_peek = sys;
        Some(Self {
            core: dummy_core,
            notify,
            extra_notify: None,
            is_batch: false,
            rebirth: None,
            ledger,
            peek_fn: Box::new(move || {
                let cur = (*eval_native_pattern(pattern_id)).clone();
                let mut g = st_peek.lock();
                if g.0.as_ref() != Some(&cur) {
                    if g.1 == 0 {
                        g.1 = sys_peek
                            .ledger
                            .shared_order_seq()
                            .fetch_add(1, Ordering::Relaxed)
                            .max(1);
                    }
                    Some(g.1)
                } else {
                    None
                }
            }),
            recv_one_fn: Box::new(move || {
                let cur_arc = eval_native_pattern(pattern_id);
                let mut g = st_one.lock();
                let seq = std::mem::take(&mut g.1).max(1);
                g.0 = Some((*cur_arc).clone());
                Some(RawEnvelope {
                    msg_any: Box::new(cur_arc),
                    reply: None,
                    oneway: false,
                    seq,
                    sender_mod: 0,
                    sender_mod_name: None,
                    sender_actor: 0,
                    missed: 0,
                    passed: None,
                })
            }),
            recv_if_fn: None,
            decline: None,
            recv_all_fn: Box::new(Vec::new),
            attach_seq_fn: Box::new(|_| {}),
            set_track_seq_fn: Box::new(|_| {}),
            rebind_fn: None,
        })
    }

    fn build_state_source<S: StateKind + Codec>(
        sys: System,
        read_handle: Read<S>,
        core: Arc<SlotCore>,
        notify: Arc<Notify>,
        initial_cell: GroupStateCell<S>,
        is_optional: bool,
    ) -> Self {
        let scope = funga_stroma_core::seam::current_setup_scope();
        core.read_by(scope);
        let init_perm = scope == 0 || sys.has_scope_perm_slot(scope, &core, "read");
        if init_perm {
            initial_cell.add_order_seq_watcher();
        }
        let state = Arc::new(Mutex::new(GroupStateInner {
            core: core.clone(),
            cell: initial_cell,
            seen: 0,
            revoke_seq: 0,
            watching_order_seq: init_perm,
            grant_floor_seq: 0,
        }));
        let rebirth = if core.visibility() == Visibility::Exported {
            Some(sys.slot_rebirth_notify(&core.kind, &core.family_ns, &core.key))
        } else {
            None
        };
        let st_peek = state.clone();
        let st_one = state.clone();
        let sys_peek = sys.clone();
        let sys_one = sys.clone();
        let sys_rb = sys.clone();
        let rebind_fn: Option<GroupRebindFn> = if rebirth.is_some() {
            let st_rb = state;
            Some(Box::new(move || {
                let cur_id = st_rb.lock().core.id;
                let (_, res) = read_handle.resolve_any().ok()?;
                match res {
                    crate::handles::imp::ResolvedState::Typed(r) => {
                        if r.core.id == cur_id || r.core.is_gone() {
                            return None;
                        }
                        let next_core = r.core.clone();
                        let next_notify = r.notifier();
                        let has_perm = scope == 0 || sys_rb.has_scope_perm_slot(scope, &next_core, "read");
                        if has_perm {
                            r.add_order_seq_watcher();
                        }
                        let mut g = st_rb.lock();
                        if g.watching_order_seq {
                            g.cell.remove_order_seq_watcher();
                        }
                        g.core = next_core.clone();
                        g.cell = GroupStateCell::Typed(r);
                        g.seen = 0;
                        g.revoke_seq = 0;
                        g.watching_order_seq = has_perm;
                        g.grant_floor_seq = if has_perm {
                            sys_rb.ledger.shared_order_seq().fetch_add(1, Ordering::Relaxed).max(1)
                        } else {
                            0
                        };
                        Some((next_core, next_notify))
                    }
                    crate::handles::imp::ResolvedState::Erased(c, es) => {
                        if c.id == cur_id || c.is_gone() {
                            return None;
                        }
                        let next_notify = es.notifier();
                        let has_perm = scope == 0 || sys_rb.has_scope_perm_slot(scope, &c, "read");
                        if has_perm {
                            es.add_order_seq_watcher();
                        }
                        let mut g = st_rb.lock();
                        if g.watching_order_seq {
                            g.cell.remove_order_seq_watcher();
                        }
                        g.core = c.clone();
                        g.cell = GroupStateCell::Erased(c.clone(), es);
                        g.seen = 0;
                        g.revoke_seq = 0;
                        g.watching_order_seq = has_perm;
                        g.grant_floor_seq = if has_perm {
                            sys_rb.ledger.shared_order_seq().fetch_add(1, Ordering::Relaxed).max(1)
                        } else {
                            0
                        };
                        Some((c, next_notify))
                    }
                }
            }))
        } else {
            None
        };
        let ledger = sys.ledger.clone();
        let wrap_msg = move |val: (Arc<S>, crate::codec::Meta, bool)| -> Box<dyn Any + Send> {
            if is_optional {
                Box::new(Some(val))
            } else {
                Box::new(val)
            }
        };
        let recv_if: Arc<GroupRecvIfDyn> = Arc::new(move |allow: &dyn Fn(u64) -> bool| {
            let mut g = st_one.lock();
            let has_perm = scope == 0 || sys_one.has_scope_perm_slot(scope, &g.core, "read");
            if !has_perm {
                if g.watching_order_seq {
                    g.cell.remove_order_seq_watcher();
                    g.watching_order_seq = false;
                    g.grant_floor_seq = 0;
                }
                if is_optional && g.seen != u64::MAX {
                    let seq = std::mem::take(&mut g.revoke_seq);
                    g.seen = u64::MAX;
                    return Some(RawEnvelope {
                        msg_any: Box::new(None::<(Arc<S>, crate::codec::Meta, bool)>),
                        reply: None,
                        oneway: false,
                        seq,
                        sender_mod: 0,
                        sender_mod_name: None,
                        sender_actor: 0,
                        missed: 0,
                        passed: None,
                    });
                }
                return None;
            }
            if !g.watching_order_seq {
                g.cell.add_order_seq_watcher();
                g.watching_order_seq = true;
                g.grant_floor_seq = sys_one.ledger.shared_order_seq().fetch_add(1, Ordering::Relaxed).max(1);
            }
            g.revoke_seq = 0;
            let GroupStateInner {
                cell,
                seen,
                grant_floor_seq,
                ..
            } = &mut *g;
            match cell {
                GroupStateCell::Typed(r) => {
                    let live = r.core.producer_live();
                    if let Some(snap) = r
                        .core
                        .chan
                        .downcast_ref::<Arc<funga_stroma_core::chan::state::SnapCell<S>>>()
                    {
                        use funga_stroma_core::chan::state::CellHold;
                        let s = snap.snapshot()?;
                        if s.meta.version == *seen {
                            return None;
                        }
                        let seq = r.order_seq().max(*grant_floor_seq);
                        if !allow(seq) {
                            return None;
                        }
                        *grant_floor_seq = 0;
                        *seen = s.meta.version;
                        return Some(RawEnvelope {
                            msg_any: wrap_msg((s.value, s.meta, live)),
                            reply: None,
                            oneway: false,
                            seq,
                            sender_mod: 0,
                            sender_mod_name: None,
                            sender_actor: 0,
                            missed: 0,
                            passed: None,
                        });
                    }
                    let sr = r.look()?;
                    if sr.meta.version == *seen {
                        return None;
                    }
                    let seq = r.order_seq().max(*grant_floor_seq);
                    if !allow(seq) {
                        return None;
                    }
                    *grant_floor_seq = 0;
                    let meta = sr.meta;
                    let decoded = funga_stroma_core::kind::copy_of(&*sr.value);
                    drop(sr);
                    let v = match decoded {
                        Ok(v) => v,
                        Err(d) => {
                            r.core.record_decode_failure(&d.0);
                            *seen = meta.version;
                            return None;
                        }
                    };
                    *seen = meta.version;
                    Some(RawEnvelope {
                        msg_any: wrap_msg((Arc::new(v), meta, live)),
                        reply: None,
                        oneway: false,
                        seq,
                        sender_mod: 0,
                        sender_mod_name: None,
                        sender_actor: 0,
                        missed: 0,
                        passed: None,
                    })
                }
                GroupStateCell::Erased(c, es) => {
                    let live = c.producer_live();
                    let (meta, bytes) = es.latest()?;
                    if meta.version == *seen {
                        return None;
                    }
                    let seq = es.order_seq().max(*grant_floor_seq);
                    if !allow(seq) {
                        return None;
                    }
                    *grant_floor_seq = 0;
                    let v = match S::from_bytes(&bytes) {
                        Ok(v) => v,
                        Err(d) => {
                            c.record_decode_failure(&d.0);
                            *seen = meta.version;
                            return None;
                        }
                    };
                    *seen = meta.version;
                    Some(RawEnvelope {
                        msg_any: wrap_msg((Arc::new(v), meta, live)),
                        reply: None,
                        oneway: false,
                        seq,
                        sender_mod: 0,
                        sender_mod_name: None,
                        sender_actor: 0,
                        missed: 0,
                        passed: None,
                    })
                }
            }
        });
        Self {
            core,
            notify,
            extra_notify: None,
            is_batch: false,
            rebirth,
            ledger,
            peek_fn: Box::new(move || {
                let mut g = st_peek.lock();
                let has_perm = scope == 0 || sys_peek.has_scope_perm_slot(scope, &g.core, "read");
                if !has_perm {
                    if g.watching_order_seq {
                        g.cell.remove_order_seq_watcher();
                        g.watching_order_seq = false;
                        g.grant_floor_seq = 0;
                    }
                    if is_optional && g.seen != u64::MAX {
                        if g.revoke_seq == 0 {
                            g.revoke_seq = sys_peek
                                .ledger
                                .shared_order_seq()
                                .fetch_add(1, Ordering::Relaxed)
                                .max(1);
                        }
                        return Some(g.revoke_seq);
                    }
                    return None;
                }
                if !g.watching_order_seq {
                    g.cell.add_order_seq_watcher();
                    g.watching_order_seq = true;
                    g.grant_floor_seq = sys_peek
                        .ledger
                        .shared_order_seq()
                        .fetch_add(1, Ordering::Relaxed)
                        .max(1);
                }
                g.revoke_seq = 0;
                let floor = g.grant_floor_seq;
                match &g.cell {
                    GroupStateCell::Typed(r) => {
                        let meta = r.meta()?;
                        (meta.version != g.seen).then(|| r.order_seq().max(floor))
                    }
                    GroupStateCell::Erased(_, es) => {
                        let meta = es.meta()?;
                        (meta.version != g.seen).then(|| es.order_seq().max(floor))
                    }
                }
            }),
            recv_one_fn: {
                let r = recv_if.clone();
                Box::new(move || r(&|_| true))
            },
            recv_if_fn: Some(Box::new(move |allow| recv_if(allow))),
            decline: None,
            recv_all_fn: Box::new(Vec::new),
            attach_seq_fn: Box::new(|_| {}),
            set_track_seq_fn: Box::new(|_| {}),
            rebind_fn,
        }
    }

    pub fn attach_order_seq(&self, seq: Arc<AtomicU64>) {
        (self.attach_seq_fn)(seq);
    }

    pub(crate) fn set_track_seq(&self, track: bool) {
        (self.set_track_seq_fn)(track);
    }

    pub fn try_rebind(&mut self) -> bool {
        let Some(rebind) = self.rebind_fn.as_ref() else {
            return false;
        };
        if let Some((new_core, new_notify)) = rebind() {
            self.core = new_core;
            self.notify = new_notify;
            return true;
        }
        false
    }

    pub fn peek_seq(&self) -> Option<u64> {
        (self.peek_fn)()
    }
    fn attach(&self, e: RawEnvelope) -> NativeEnvelope<'_> {
        NativeEnvelope {
            msg_any: e.msg_any,
            reply: e.reply,
            oneway: if e.oneway {
                Some(NativeOneWayGuard::new(
                    &self.ledger,
                    #[cfg(feature = "faults")]
                    &self.core,
                ))
            } else {
                None
            },
            seq: e.seq,
            sender_mod: e.sender_mod,
            sender_mod_name: e.sender_mod_name,
            sender_actor: e.sender_actor,
            missed: e.missed,
            passed: e.passed,
        }
    }
    pub(crate) fn try_recv(&self) -> Option<NativeEnvelope<'_>> {
        (self.recv_one_fn)().map(|e| self.attach(e))
    }
    /// Handler decline: the head copied for a handler that now runs on it, left in place (message members only).
    fn start_copy(&self, seq: u64) -> Option<Peeked> {
        self.decline.as_ref().and_then(|d| (d.start_copy)(seq))
    }
    fn give_back(&self, seq: u64) {
        if let Some(d) = &self.decline {
            (d.give_back)(seq);
        }
    }
    /// Handler decline: the head's order number and sender (module, actor).
    fn peek_from(&self) -> Option<(u64, u32, u64)> {
        self.decline.as_ref().and_then(|d| (d.peek_from)())
    }
    /// Handler decline: take the head if it is still the one numbered `seq`.
    fn take_if(&self, seq: u64) -> Option<NativeEnvelope<'_>> {
        self.decline
            .as_ref()
            .and_then(|d| (d.take_if)(seq))
            .map(|e| self.attach(e))
    }
    /// Take what [`Self::peek_seq`] said was next, to run a handler on it. `None` if it is not next any
    /// more (its asker was told `Deadline`, or it was drained): then look again which member is first.
    fn start(&self, seq: u64) -> Option<NativeEnvelope<'_>> {
        match &self.decline {
            Some(d) => (d.start_if)(seq).map(|e| self.attach(e)),
            None => self.try_recv(),
        }
    }
    /// State members: receive only if `allow` holds for the delivered order number.
    /// Other members ignore `allow` and receive as [`Self::try_recv`] does.
    fn try_recv_raw_if(&self, allow: &dyn Fn(u64) -> bool) -> Option<RawEnvelope> {
        match &self.recv_if_fn {
            Some(f) => f(allow),
            None => (self.recv_one_fn)(),
        }
    }
    pub(crate) fn try_recv_all(&self) -> Vec<NativeEnvelope<'_>> {
        (self.recv_all_fn)().into_iter().map(|e| self.attach(e)).collect()
    }
}

enum GroupEvSub<E: EventKind> {
    Typed(EventSub<E>),
    Erased(Box<dyn funga_stroma_core::erased::ErasedSub>),
}

struct GroupEvState<E: EventKind> {
    core: Arc<SlotCore>,
    sub: GroupEvSub<E>,
    order_seq: Option<Arc<AtomicU64>>,
    missed: u64,
}

enum GroupStateCell<S: StateKind> {
    Typed(StateRef<S>),
    Erased(Arc<SlotCore>, Arc<dyn funga_stroma_core::erased::ErasedState>),
}

impl<S: StateKind> GroupStateCell<S> {
    fn add_order_seq_watcher(&self) {
        match self {
            GroupStateCell::Typed(r) => r.add_order_seq_watcher(),
            GroupStateCell::Erased(_, es) => es.add_order_seq_watcher(),
        }
    }
    fn remove_order_seq_watcher(&self) {
        match self {
            GroupStateCell::Typed(r) => r.remove_order_seq_watcher(),
            GroupStateCell::Erased(_, es) => es.remove_order_seq_watcher(),
        }
    }
}

struct GroupStateInner<S: StateKind> {
    core: Arc<SlotCore>,
    cell: GroupStateCell<S>,
    seen: u64,
    revoke_seq: u64,
    watching_order_seq: bool,
    grant_floor_seq: u64,
}

impl<S: StateKind> Drop for GroupStateInner<S> {
    fn drop(&mut self) {
        if self.watching_order_seq {
            self.cell.remove_order_seq_watcher();
        }
    }
}

type EventRecvItem = Result<(Box<dyn Any + Send>, u64), u64>;
type EventRecvFn = Box<dyn FnMut() -> Option<EventRecvItem> + Send>;
type EventRebindFn = Box<dyn Fn(u64) -> Option<(Arc<SlotCore>, Arc<Notify>, EventRecvFn)> + Send + Sync>;

#[allow(dead_code)]
pub(crate) struct ErasedEventSub {
    pub core: Arc<SlotCore>,
    pub notify: Arc<Notify>,
    recv_fn: EventRecvFn,
    pub rebirth: Option<Arc<Notify>>,
    rebind_fn: Option<EventRebindFn>,
}

impl ErasedEventSub {
    fn make_rebirth<E: EventKind + Codec>(
        sys: &System,
        ev_handle: EventRead<E>,
        core: &Arc<SlotCore>,
    ) -> (Option<Arc<Notify>>, Option<EventRebindFn>) {
        if core.visibility() != Visibility::Exported {
            return (None, None);
        }
        let rebirth = Some(sys.slot_rebirth_notify(&core.kind, &core.family_ns, &core.key));
        let rebind_fn: EventRebindFn = Box::new(move |cur_core_id: u64| {
            let (_, res) = ev_handle.resolve_any().ok()?;
            match res {
                crate::handles::imp::ResolvedEvent::Typed(r) => {
                    if r.core.id == cur_core_id || r.core.is_gone() {
                        return None;
                    }
                    let next_core = r.core.clone();
                    let mut sub: EventSub<E> = r.chan.subscribe(256, EventOverload::DropOldest);
                    let notify = sub.notifier();
                    let recv_fn: EventRecvFn = Box::new(move || match sub.try_recv()? {
                        EventRecv::Missed(n) => Some(Err(n)),
                        EventRecv::Event(it) => {
                            let v = E::from_bytes(&it.value.to_bytes()).ok()?;
                            Some(Ok((Box::new(v) as Box<dyn Any + Send>, 0)))
                        }
                    });
                    Some((next_core, notify, recv_fn))
                }
                crate::handles::imp::ResolvedEvent::Erased(c, er) => {
                    if c.id == cur_core_id || c.is_gone() {
                        return None;
                    }
                    let mut sub = er.subscribe(256, EventOverload::DropOldest, None, 0);
                    let notify = sub.notifier();
                    let dec_core = c.clone();
                    let recv_fn: EventRecvFn = Box::new(move || {
                        loop {
                            match sub.try_recv()? {
                                ErasedRecv::Missed(n) => return Some(Err(n)),
                                ErasedRecv::Event(bytes, _) => match E::from_bytes(&bytes) {
                                    Ok(v) => return Some(Ok((Box::new(v) as Box<dyn Any + Send>, 0))),
                                    Err(d) => {
                                        dec_core.record_decode_failure(&d.0);
                                    }
                                },
                            }
                        }
                    });
                    Some((c, notify, recv_fn))
                }
            }
        });
        (rebirth, Some(rebind_fn))
    }

    fn new<E: EventKind + Codec>(sys: System, ev_handle: EventRead<E>, r: EventRef<E>) -> Self {
        let core = r.core.clone();
        let (rebirth, rebind_fn) = Self::make_rebirth(&sys, ev_handle, &core);
        let mut sub: EventSub<E> = r.chan.subscribe(256, EventOverload::DropOldest);
        let notify = sub.notifier();
        Self {
            core,
            notify,
            recv_fn: Box::new(move || match sub.try_recv()? {
                EventRecv::Missed(n) => Some(Err(n)),
                EventRecv::Event(it) => {
                    let v = E::from_bytes(&it.value.to_bytes()).ok()?;
                    Some(Ok((Box::new(v) as Box<dyn Any + Send>, 0)))
                }
            }),
            rebirth,
            rebind_fn,
        }
    }

    fn new_erased<E: EventKind + Codec>(
        sys: System,
        ev_handle: EventRead<E>,
        core: Arc<SlotCore>,
        er: Arc<dyn ErasedEvent>,
    ) -> Self {
        let (rebirth, rebind_fn) = Self::make_rebirth(&sys, ev_handle, &core);
        let mut sub = er.subscribe(256, EventOverload::DropOldest, None, 0);
        let notify = sub.notifier();
        let dec_core = core.clone();
        Self {
            core,
            notify,
            recv_fn: Box::new(move || {
                loop {
                    match sub.try_recv()? {
                        ErasedRecv::Missed(n) => return Some(Err(n)),
                        ErasedRecv::Event(bytes, _) => match E::from_bytes(&bytes) {
                            Ok(v) => return Some(Ok((Box::new(v) as Box<dyn Any + Send>, 0))),
                            Err(d) => {
                                dec_core.record_decode_failure(&d.0);
                            }
                        },
                    }
                }
            }),
            rebirth,
            rebind_fn,
        }
    }

    fn try_rebind(&mut self) -> bool {
        let Some(rebind) = self.rebind_fn.as_ref() else {
            return false;
        };
        if let Some((new_core, new_notify, new_recv_fn)) = rebind(self.core.id) {
            self.core = new_core;
            self.notify = new_notify;
            self.recv_fn = new_recv_fn;
            return true;
        }
        false
    }

    fn try_recv(&mut self) -> Option<EventRecvItem> {
        (self.recv_fn)()
    }
}

// Native synchronous pass engine

struct StagedMap {
    by_slot: HashMap<u64, Arc<dyn Any + Send + Sync>>,
}

impl StagedLookup for StagedMap {
    fn get_staged_any(&self, slot_id: u64) -> Option<&(dyn Any + Send + Sync)> {
        self.by_slot.get(&slot_id).map(|a| a.as_ref())
    }
    fn get_staged_bytes(&self, _slot_id: u64) -> Option<&[u8]> {
        None
    }
}

type PassReadyFn = Box<dyn Fn(&dyn StagedLookup) -> bool + Send>;
type PassRunFn = Box<dyn FnMut(&mut RunInput, &dyn StagedLookup) -> RetOutcome + Send>;

#[allow(dead_code)]
struct PassNodeRunner {
    actor_id: u64,
    owner: funga_stroma_core::system::Owner,
    rec: Arc<funga_stroma_core::system::ActorRec>,
    is_ready: PassReadyFn,
    run: PassRunFn,
    out: NativeOutSlot,
    watches: Vec<NativeWatchEntry>,
    deps: Vec<NativeDepEntry>,
    /// The scope of its plugin and those above.
    under: Vec<ScopeId>,
}

#[allow(dead_code)]
struct ExternalWatch {
    node_id: u64,
    actor_id: u64,
    slot_id: u64,
    core: Option<Arc<SlotCore>>,
    notify: Arc<Notify>,
    version_fn: WatchVersionFn,
    seen_ver: u64,
    rebirth: Option<Arc<Notify>>,
    rebind_fn: Option<WatchRebindFn>,
}

impl ExternalWatch {
    fn try_rebind(&mut self) -> bool {
        let Some(rebind) = self.rebind_fn.as_ref() else {
            return false;
        };
        let cur_id = self.core.as_ref().map(|c| c.id).unwrap_or(0);
        if let Some((new_core, new_notify, new_ver_fn)) = rebind(cur_id) {
            self.core = Some(new_core);
            self.notify = new_notify;
            self.version_fn = new_ver_fn;
            self.seen_ver = 0;
            return true;
        }
        false
    }
}

/// A watch, by the node that has it and the slot.
type WatchKey = (u64, u64);

/// Which watches have something new for the driver of the passes, and how to wake it.
#[derive(Default)]
struct WatchCalls(Mutex<(BTreeSet<WatchKey>, Option<Waker>)>);

struct WatchWaker {
    key: WatchKey,
    calls: Arc<WatchCalls>,
}

impl Wake for WatchWaker {
    fn wake(self: Arc<Self>) {
        let driver = {
            let mut calls = self.calls.0.lock();
            calls.0.insert(self.key);
            calls.1.clone()
        };
        if let Some(driver) = driver {
            driver.wake();
        }
    }
}

#[cfg(test)]
thread_local!(static LOOKS_AT_WATCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) });

/// How the driver hears of a watched slot that no handler of its own graph writes.
struct Heard {
    news: Listener,
    rebirth: Option<Listener>,
    waker: Waker,
}

impl Heard {
    fn new(key: WatchKey, watch: &ExternalWatch, calls: &Arc<WatchCalls>) -> Self {
        Self {
            news: watch.notify.listener_from(0),
            rebirth: watch.rebirth.as_ref().map(|n| n.listener_from(0)),
            waker: Waker::from(Arc::new(WatchWaker {
                key,
                calls: Arc::clone(calls),
            })),
        }
    }

    fn listeners(&mut self) -> impl Iterator<Item = &mut Listener> {
        std::iter::once(&mut self.news).chain(self.rebirth.as_mut())
    }

    /// Whether there was something new since the last time this was asked.
    fn take_news(&mut self) -> bool {
        let mut any = false;
        for l in self.listeners() {
            // Marked only after a change was seen: one that comes in between is looked at with it.
            if l.has_changed() {
                l.mark_seen();
                any = true;
            }
        }
        any
    }

    /// Call when there is something new. True if there is already.
    fn arm(&mut self) -> bool {
        let waker = self.waker.clone();
        let mut cx = Context::from_waker(&waker);
        let mut any = false;
        for l in self.listeners() {
            any |= l.poll_changed(&mut cx).is_ready();
        }
        any
    }
}

#[allow(dead_code)]
struct PassInner {
    order: PassOrder,
    runners: HashMap<u64, PassNodeRunner>,
    ext_watches: BTreeMap<WatchKey, ExternalWatch>,
    /// Watches that are new or gone, or whose slot has got or lost a writer in this graph.
    to_look_at: BTreeSet<WatchKey>,
    /// The nodes in and below a scope, for each scope that has some.
    under_scope: HashMap<ScopeId, BTreeSet<u64>>,
    /// Version of each slot we committed ourselves (prevents redundant re-triggering).
    self_committed: HashMap<u64, u64>,
}

pub(crate) struct NativePassEngine {
    sys: System,
    /// Held from the first handler of a pass until its values are committed. Of two passes at once each would run a handler
    /// that watches both origins with the other's old value, and neither would run it again. Taken before `inner`. The
    /// same thread can have it twice: a commit wakes others, and what that does is not known here.
    one_pass: parking_lot::ReentrantMutex<()>,
    inner: Mutex<PassInner>,
    wake: Arc<Notify>,
    started: AtomicBool,
    next_node: AtomicU64,
}

impl PassInner {
    fn add_node(&mut self, meta: PassNodeMeta) {
        let produced = meta.produced_slots.clone();
        self.order.add_node(meta);
        self.look_at_watchers(&produced);
    }

    fn look_at_watchers(&mut self, slots: &[u64]) {
        for &slot in slots {
            self.to_look_at
                .extend(self.order.watchers(slot).map(|node| (node, slot)));
        }
    }

    fn remove_node(&mut self, node_id: u64) -> Option<PassNodeRunner> {
        let produced = self.order.remove_node(node_id);
        self.look_at_watchers(&produced);
        let watches = self.ext_watches.range((node_id, 0)..=(node_id, u64::MAX));
        let watches: Vec<WatchKey> = watches.map(|(&key, _)| key).collect();
        for key in watches {
            self.ext_watches.remove(&key);
            self.to_look_at.insert(key);
        }
        let runner = self.runners.remove(&node_id)?;
        for scope in &runner.under {
            if let Some(nodes) = self.under_scope.get_mut(scope) {
                nodes.remove(&node_id);
                if nodes.is_empty() {
                    self.under_scope.remove(scope);
                }
            }
        }
        Some(runner)
    }
}

impl NativePassEngine {
    pub(crate) fn new(sys: System) -> Arc<Self> {
        Arc::new(Self {
            sys,
            one_pass: parking_lot::ReentrantMutex::new(()),
            inner: Mutex::new(PassInner {
                order: PassOrder::default(),
                runners: HashMap::new(),
                ext_watches: BTreeMap::new(),
                to_look_at: BTreeSet::new(),
                under_scope: HashMap::new(),
                self_committed: HashMap::new(),
            }),
            wake: Notify::new(),
            started: AtomicBool::new(false),
            next_node: AtomicU64::new(1),
        })
    }

    pub(crate) fn alloc_node_id(&self) -> u64 {
        self.next_node.fetch_add(1, Ordering::Relaxed)
    }

    fn register_watch_node(self: &Arc<Self>, node_id: u64, meta: PassNodeMeta, runner: PassNodeRunner) {
        let pass_weak = Arc::downgrade(self);
        *runner.rec.on_stop.lock() = Some(Box::new(move || {
            if let Some(pass) = pass_weak.upgrade() {
                pass.remove_node(node_id);
            }
        }));
        // Close the window between `new_actor` and installing `on_stop`.
        if runner.rec.stop.is_set() || self.sys.is_scope_closing(runner.rec.scope) {
            let _ = runner.rec.on_stop.lock().take();
            self.sys.actor_finished(&runner.rec, None);
            return;
        }
        let mut g = self.inner.lock();
        let watches = runner.watches;
        let actor_id = runner.actor_id;
        let runner = PassNodeRunner {
            watches: Vec::new(),
            ..runner
        };
        for w in watches {
            g.to_look_at.insert((node_id, w.slot_id));
            g.ext_watches.insert(
                (node_id, w.slot_id),
                ExternalWatch {
                    node_id,
                    actor_id,
                    slot_id: w.slot_id,
                    core: w.core,
                    notify: w.notify,
                    version_fn: w.version_fn,
                    seen_ver: 0,
                    rebirth: w.rebirth,
                    rebind_fn: w.rebind_fn,
                },
            );
        }
        g.add_node(meta);
        for &scope in &runner.under {
            g.under_scope.entry(scope).or_default().insert(node_id);
        }
        g.runners.insert(node_id, runner);
        drop(g);
        self.wake.notify();
    }

    fn register_producer_only(&self, node_id: u64, produced_slot: u64) {
        let mut g = self.inner.lock();
        g.add_node(PassNodeMeta {
            node_id,
            watched_slots: Vec::new(),
            dep_slots: Vec::new(),
            produced_slots: vec![produced_slot],
        });
        drop(g);
        self.wake.notify();
    }

    fn register_producer_only_pair(&self, node_id: u64, slot_a: u64, slot_b: u64) {
        let mut g = self.inner.lock();
        g.add_node(PassNodeMeta {
            node_id,
            watched_slots: Vec::new(),
            dep_slots: Vec::new(),
            produced_slots: vec![slot_a, slot_b],
        });
        drop(g);
        self.wake.notify();
    }

    fn end_runner(&self, r: PassNodeRunner) {
        self.sys.actor_finished(&r.rec, None);
        // Its captures are dropped by whoever removes it, but it is still their plugin that drops them.
        let mut owner = r.owner.clone();
        let _o = owner.enter();
        drop(r);
    }

    fn remove_node(&self, node_id: u64) {
        let removed = self.inner.lock().remove_node(node_id);
        if let Some(r) = removed {
            self.end_runner(r);
        }
        self.wake.notify();
    }

    fn remove_nodes_under_scope(&self, root_scope: ScopeId) {
        let removed: Vec<PassNodeRunner> = {
            let mut g = self.inner.lock();
            let below: Vec<u64> = g.under_scope.get(&root_scope).into_iter().flatten().copied().collect();
            let mut out = Vec::with_capacity(below.len());
            for node_id in below {
                let scope = g.runners.get(&node_id).map(|r| r.rec.scope);
                if scope.is_some_and(|s| self.sys.is_scope_descendant(s, root_scope)) {
                    out.extend(g.remove_node(node_id));
                }
            }
            out
        };
        for r in removed {
            self.end_runner(r);
        }
        self.wake.notify();
    }

    fn add_chain(&self, ids: &[u64]) {
        self.inner.lock().order.add_chain(ids);
        self.wake.notify();
    }

    fn check_acyclic(&self) -> Result<(), String> {
        self.inner.lock().order.sort()
    }

    /// Execute one complete in-module synchronous pass starting from a single producer write and
    /// atomically commit origin state, all derived outputs, family writes, and deferred sends
    /// together at one MVCC sequence step.
    /// If the origin value equals the slot's current value, records `noop_publishes`
    /// and skips downstream `Watch` propagation.
    fn commit_pass_with_txn(
        &self,
        origin_actor: u64,
        origin_slot: u64,
        origin_arc: Arc<dyn Any + Send + Sync>,
        origin_is_eq: &dyn Fn(&Arc<dyn Any + Send + Sync>) -> bool,
        origin_stage: OutStageArcRef<'_>,
        mut txn: funga_stroma_core::WriteTxn,
    ) {
        let mut committed_slots = vec![origin_slot];
        let one_pass = self.one_pass.lock();
        {
            let mut g = self.inner.lock();
            {
                let _ag = funga_stroma_core::seam::enter_actor(origin_actor);
                origin_stage(&self.sys, &mut txn, origin_arc.clone());
            }
            let mut dirty = BTreeSet::new();
            if g.order.sort().is_ok() {
                g.order.add_watchers(origin_slot, None, &mut dirty);
            }
            // Asked only for somebody who computes from it: the commit compares them once more.
            if !dirty.is_empty() && !origin_is_eq(&origin_arc) {
                let mut staged = StagedMap {
                    by_slot: HashMap::new(),
                };
                staged.by_slot.insert(origin_slot, origin_arc);
                self.drain_dirty_locked(&mut g, &mut dirty, &mut staged, &mut txn, &mut committed_slots);
            }
        }
        let after = self.sys.commit_writes(txn);
        self.mark_seen(committed_slots);
        drop(one_pass);
        self.sys.after_commit(after);
    }

    /// Execute one complete in-module synchronous pass starting from a two-state group write
    /// and atomically commit both origin states, derived outputs, family writes, and deferred
    /// sends together at one MVCC sequence step. Each slot only wakes its own watchers if it
    /// actually changed.
    #[allow(clippy::too_many_arguments)]
    fn commit_pass_pair_with_txn(
        &self,
        origin_actor: u64,
        slot_a: u64,
        arc_a: Arc<dyn Any + Send + Sync>,
        is_eq_a: &dyn Fn(&Arc<dyn Any + Send + Sync>) -> bool,
        stage_a: OutStageArcRef<'_>,
        slot_b: u64,
        arc_b: Arc<dyn Any + Send + Sync>,
        is_eq_b: &dyn Fn(&Arc<dyn Any + Send + Sync>) -> bool,
        stage_b: OutStageArcRef<'_>,
        mut txn: funga_stroma_core::WriteTxn,
    ) {
        let mut committed_slots = vec![slot_a, slot_b];
        let one_pass = self.one_pass.lock();
        {
            let mut g = self.inner.lock();
            {
                let _ag = funga_stroma_core::seam::enter_actor(origin_actor);
                stage_a(&self.sys, &mut txn, arc_a.clone());
                stage_b(&self.sys, &mut txn, arc_b.clone());
            }
            let mut dirty = BTreeSet::new();
            if g.order.sort().is_ok() {
                if !is_eq_a(&arc_a) {
                    g.order.add_watchers(slot_a, None, &mut dirty);
                }
                if !is_eq_b(&arc_b) {
                    g.order.add_watchers(slot_b, None, &mut dirty);
                }
                if !dirty.is_empty() {
                    let mut staged = StagedMap {
                        by_slot: HashMap::new(),
                    };
                    staged.by_slot.insert(slot_a, arc_a);
                    staged.by_slot.insert(slot_b, arc_b);
                    self.drain_dirty_locked(&mut g, &mut dirty, &mut staged, &mut txn, &mut committed_slots);
                }
            }
        }
        let after = self.sys.commit_writes(txn);
        self.mark_seen(committed_slots);
        drop(one_pass);
        self.sys.after_commit(after);
    }

    /// Who watches these has run with them.
    fn mark_seen(&self, committed_slots: Vec<u64>) {
        let mut g = self.inner.lock();
        let g = &mut *g;
        for slot in committed_slots {
            for node_id in g.order.watchers(slot) {
                let Some(w) = g.ext_watches.get_mut(&(node_id, slot)) else {
                    continue;
                };
                let v_opt = {
                    let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                    let _ag = funga_stroma_core::seam::enter_actor(w.actor_id);
                    (w.version_fn)()
                };
                if let Some(v) = v_opt {
                    w.seen_ver = v;
                }
            }
        }
    }

    /// Execute initial derived pass synchronously before `mount_root` / `mount_in_scope`
    /// reports ready (derived states are computed before ready).
    pub(crate) fn run_initial_pass_sync(&self) {
        let initial_nodes: Vec<u64> = {
            let mut g = self.inner.lock();
            if g.order.sort().is_err() {
                return;
            }
            let mut init = Vec::new();
            for w in g.ext_watches.values_mut() {
                let ver_opt = {
                    let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                    let _ag = funga_stroma_core::seam::enter_actor(w.actor_id);
                    (w.version_fn)()
                };
                if let Some(ver) = ver_opt
                    && ver != w.seen_ver
                {
                    w.seen_ver = ver;
                    init.push(w.node_id);
                }
            }
            init
        };
        if !initial_nodes.is_empty() {
            self.run_pass_dirty_nodes(&initial_nodes);
        }
    }

    /// Execute one complete in-module synchronous pass for external watched state changes, committing all
    /// derived outputs and side-effects atomically at one MVCC sequence step.
    fn run_pass_dirty_nodes(&self, dirty_nodes: &[u64]) {
        if dirty_nodes.is_empty() {
            return;
        }
        let mut txn = funga_stroma_core::WriteTxn::new(0);
        let mut committed_slots = Vec::new();
        let one_pass = self.one_pass.lock();
        {
            let mut g = self.inner.lock();
            if g.order.sort().is_err() {
                return;
            }
            let mut staged = StagedMap {
                by_slot: HashMap::new(),
            };
            let mut dirty: BTreeSet<Place> = dirty_nodes.iter().filter_map(|&n| g.order.place(n)).collect();
            self.drain_dirty_locked(&mut g, &mut dirty, &mut staged, &mut txn, &mut committed_slots);
        }
        let after = (!txn.is_empty()).then(|| self.sys.commit_writes(txn));
        if !committed_slots.is_empty() {
            self.mark_seen(committed_slots);
        }
        drop(one_pass);
        if let Some(after) = after {
            self.sys.after_commit(after);
        }
    }

    fn drain_dirty_locked(
        &self,
        g: &mut PassInner,
        dirty: &mut BTreeSet<Place>,
        staged: &mut StagedMap,
        parent_txn: &mut funga_stroma_core::WriteTxn,
        committed_slots: &mut Vec<u64>,
    ) {
        while let Some(place) = dirty.pop_first() {
            let Some(runner) = g.runners.get_mut(&place.node) else {
                continue;
            };
            let ready = {
                let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                let _ag = funga_stroma_core::seam::enter_actor(runner.actor_id);
                (runner.is_ready)(staged)
            };
            if !ready {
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
                ask: Ask::default(),
                ctx: Ctx {
                    actor_id: runner.actor_id,
                    sys: self.sys.clone(),
                    scope: runner.rec.own_scope,
                    sender_mod: 0,
                    sender_mod_name: None,
                    sender_mod_err: None,
                    passed: None,
                    sender_actor: 0,
                },
            };
            runner.rec.health.runs.fetch_add(1, Ordering::Relaxed);
            let node_txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(runner.actor_id)));
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _rt = funga_stroma_core::seam::enter_rt(self.sys.rt.clone());
                let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                let _ag = funga_stroma_core::seam::enter_actor(runner.actor_id);
                let _tg = funga_stroma_core::seam::enter_txn(self.sys.sys_key(), node_txn.clone());
                (runner.run)(&mut input, staged)
            }));
            match outcome {
                Ok(RetOutcome::Ok { state_any, .. }) => {
                    let mut sub_txn =
                        std::mem::replace(&mut *node_txn.lock(), funga_stroma_core::WriteTxn::new(runner.actor_id));
                    // In its own name; the commit tells of the rest in the name of who wrote first.
                    let full = sub_txn.take_answered_full();
                    self.sys.record_full_passed_over(runner.actor_id, &full);
                    parent_txn.merge_from(sub_txn);
                    if let Some(any) = state_any {
                        let arc = (runner.out.to_arc)(any);
                        if let Some(sid) = runner.out.slot_id {
                            if !staged.by_slot.contains_key(&sid) && (runner.out.is_equal)(&arc) {
                                // Equal derived publish: record noop without bumping version or waking downstream.
                                if let Some(core) = &runner.out.core {
                                    self.sys.record_noop_publish(core);
                                }
                            } else {
                                {
                                    let _ag = funga_stroma_core::seam::enter_actor(runner.actor_id);
                                    (runner.out.stage_arc)(&self.sys, parent_txn, arc.clone());
                                }
                                staged.by_slot.insert(sid, arc);
                                committed_slots.push(sid);
                                g.order.add_watchers(sid, Some(place), dirty);
                            }
                        }
                    }
                }
                Ok(RetOutcome::Err(e)) => {
                    runner.rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    let ce = e.into_call_error();
                    roll_back_and_tell(&self.sys, runner.actor_id, &node_txn, &ce, false);
                    *runner.rec.health.last_error.lock() = Some(ce.to_string());
                }
                Err(e) => {
                    let msg = funga_stroma_core::func::runner::panic_msg(&e);
                    runner.rec.health.crashes.fetch_add(1, Ordering::Relaxed);
                    *runner.rec.health.last_error.lock() = Some(format!("crash: {msg}"));
                }
            }
        }
    }

    /// Start the single background pass watcher task for this module (owned by `scope`).
    pub(crate) fn ensure_started(self: &Arc<Self>, scope: ScopeId) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let pass = Arc::clone(self);
        let sys = self.sys.clone();
        let rec = sys.new_actor("module-pass-driver", scope);
        if rec.stop.is_set() {
            sys.actor_finished(&rec, None);
            return;
        }
        let rec2 = rec.clone();
        sys.clone().spawn("module-pass-driver", async move {
            rec2.running.store(true, Ordering::SeqCst);
            let mut stopw = rec2.stop.wait();
            let mut wake_l = pass.wake.listener_from(0);
            let mut perm_l: Option<Listener> = sys.perm_notify().map(|n| n.listener_from(0));
            let calls = Arc::new(WatchCalls::default());
            let mut heard: HashMap<WatchKey, Heard> = HashMap::new();
            // Those of `heard` that do not call at present.
            let mut silent: BTreeSet<WatchKey> = BTreeSet::new();
            // Their slot is gone. Asked each time whether there is another one under its name.
            let mut lost: BTreeSet<WatchKey> = BTreeSet::new();
            let mut look_at_all = false;

            // Initial startup pass: seed any watched slots (internal or external) that already hold
            // a value not yet processed by an earlier `commit_pass_with_txn` call (prevents double-fire).
            let initial_nodes: Vec<u64> = {
                let mut g = pass.inner.lock();
                let mut init = Vec::new();
                for w in g.ext_watches.values_mut() {
                    let ver_opt = {
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(w.actor_id);
                        (w.version_fn)()
                    };
                    if let Some(ver) = ver_opt
                        && ver != w.seen_ver
                    {
                        w.seen_ver = ver;
                        init.push(w.node_id);
                    }
                }
                init
            };
            if !initial_nodes.is_empty() {
                pass.run_pass_dirty_nodes(&initial_nodes);
            }

            loop {
                // Rebind what was reborn, and find out which watched slots have another version.
                let changed_nodes = {
                    let mut g = pass.inner.lock();
                    let g = &mut *g;
                    let mut keys = std::mem::take(&mut g.to_look_at);
                    keys.append(&mut calls.0.lock().0);
                    keys.extend(&lost);
                    if std::mem::take(&mut look_at_all) {
                        keys.extend(g.ext_watches.keys());
                    }
                    let mut ch = Vec::new();
                    for key in keys {
                        #[cfg(test)]
                        LOOKS_AT_WATCHES.with(|n| n.set(n.get() + 1));
                        lost.remove(&key);
                        let watch = g.ext_watches.get_mut(&key);
                        // What this graph writes itself comes to its watchers in the pass that writes it.
                        let Some(w) = watch.filter(|w| !g.order.is_produced(w.slot_id)) else {
                            heard.remove(&key);
                            silent.remove(&key);
                            continue;
                        };
                        let rebound = w.try_rebind();
                        let entry = heard.entry(key).or_insert_with(|| Heard::new(key, w, &calls));
                        if rebound {
                            entry.news = w.notify.listener_from(0);
                        }
                        silent.insert(key);
                        if w.rebind_fn.is_some() && w.core.as_ref().is_some_and(|c| c.is_gone()) {
                            lost.insert(key);
                        }
                        let ver_opt = {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(w.actor_id);
                            (w.version_fn)()
                        };
                        if let Some(ver) = ver_opt
                            && ver != w.seen_ver
                        {
                            w.seen_ver = ver;
                            ch.push(w.node_id);
                        }
                    }
                    ch
                };

                if !changed_nodes.is_empty() {
                    pass.run_pass_dirty_nodes(&changed_nodes);
                    continue;
                }

                if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                    perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                }

                // Wait for stop, topology change, rebirth, permission change, or any watched slot notification
                let wait_any = std::future::poll_fn(|cx| {
                    if wake_l.poll_changed(cx).is_ready() {
                        return Poll::Ready(());
                    }
                    if let Some(pl) = perm_l.as_mut()
                        && pl.poll_changed(cx).is_ready()
                    {
                        look_at_all = true;
                        return Poll::Ready(());
                    }
                    {
                        let mut calls = calls.0.lock();
                        if !calls.1.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                            calls.1 = Some(cx.waker().clone());
                        }
                        if !calls.0.is_empty() {
                            return Poll::Ready(());
                        }
                    }
                    let mut look_again = |take: fn(&mut Heard) -> bool| {
                        let mut has_news = |key: &&WatchKey| heard.get_mut(key).is_some_and(take);
                        let news: Vec<WatchKey> = silent.iter().filter(|k| has_news(k)).copied().collect();
                        let any = !news.is_empty();
                        calls.0.lock().0.extend(news);
                        any
                    };
                    if look_again(Heard::take_news) || look_again(Heard::arm) {
                        return Poll::Ready(());
                    }
                    silent.clear();
                    Poll::Pending
                });
                let wait_any = std::pin::pin!(wait_any);
                match (Select2 {
                    a: &mut stopw,
                    b: wait_any,
                })
                .await
                {
                    Either::Left(()) => break,
                    Either::Right(()) => {}
                }
            }
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });
    }
}

// NativeSetupInner & NativePluginHandleInner

pub(crate) struct NativePluginHandleInner {
    sys: System,
    scope: ScopeId,
    pass: Arc<NativePassEngine>,
    pass_nodes: Vec<u64>,
    children: Vec<PluginHandle>,
    adopted_placeholders: HashSet<funga_stroma_core::slot::SlotId>,
    window_ids: Vec<u32>,
}

impl NativePluginHandleInner {
    pub(crate) fn status(&self) -> Status {
        self.sys.scope_status(self.scope)
    }

    fn release_windows(&mut self) {
        if !self.window_ids.is_empty() {
            let mut wins = NATIVE_WINDOWS.lock();
            for wid in self.window_ids.drain(..) {
                wins.remove(&wid);
            }
        }
    }

    pub(crate) fn rollback_sync_failed(&mut self, reason: &str) {
        for ch in self.children.iter_mut().rev() {
            ch.rollback_sync_failed(reason);
        }
        for nid in self.pass_nodes.drain(..).rev() {
            self.pass.remove_node(nid);
        }
        self.pass.remove_nodes_under_scope(self.scope);
        self.sys
            .release_scope_resources_failed(self.scope, reason, &self.adopted_placeholders);
        self.release_windows();
    }

    pub(crate) fn rollback_and_remove_failed(mut self, reason: &str) {
        self.rollback_sync_failed(reason);
        self.remove();
    }

    pub(crate) fn remove(self) {
        #[cfg(target_arch = "wasm32")]
        {
            let rt = self.sys.rt.clone();
            rt.spawn("plugin-remove", async move {
                self.remove_async().await;
            });
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if self.sys.rt.is_single_threaded() {
                let rt = self.sys.rt.clone();
                rt.spawn("plugin-remove", async move {
                    self.remove_async().await;
                });
            } else {
                funga_stroma_core::seam::block_on(self.remove_async());
            }
        }
    }

    pub(crate) fn remove_async(mut self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(async move {
            // Atomically seal this scope subtree against concurrent child/actor/slot creation
            // before detaching pass nodes or stopping child scopes.
            self.sys.mark_scope_stopping(self.scope);
            for ch in self.children.drain(..).rev() {
                ch.remove_async().await;
            }
            for nid in self.pass_nodes.drain(..).rev() {
                self.pass.remove_node(nid);
            }
            // Finish any pass nodes created by dynamic children (e.g. `for_each_in` / `for_every_key`)
            // under this scope before `stop_scope` waits on child scope actors.
            self.pass.remove_nodes_under_scope(self.scope);
            let _ = self.sys.stop_scope(self.scope, true, "plugin removed").await;
            self.sys.remove_scope(self.scope);
            self.release_windows();
        })
    }
}

pub(crate) struct SetupStartGate {
    // A nested plugin can finish before its parent's setup fails.
    scopes: Mutex<Vec<ScopeId>>,
    open: AtomicBool,
    notify: Arc<Notify>,
}

impl SetupStartGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            scopes: Mutex::new(Vec::new()),
            open: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    #[inline]
    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    /// Owners are visible to the first synchronous pass. Tasks start after that pass.
    fn publish(&self, sys: &System) {
        let scopes = std::mem::take(&mut *self.scopes.lock());
        sys.publish_owners(&scopes);
    }

    fn open(&self) {
        self.open.store(true, Ordering::Release);
        self.notify.notify();
    }
}

type SetupGateToken = Option<(Arc<SetupStartGate>, Arc<AtomicBool>)>;

fn prepare_setup_gate(
    gate_opt: &Option<Arc<SetupStartGate>>,
    sys: &System,
    rec: &Arc<funga_stroma_core::system::ActorRec>,
) -> SetupGateToken {
    let gate = gate_opt.as_ref()?;
    if gate.is_open() {
        return None;
    }
    let claimed = Arc::new(AtomicBool::new(false));
    let sys_stop = sys.clone();
    let rec_stop = Arc::clone(rec);
    let claimed_stop = Arc::clone(&claimed);
    *rec.on_stop.lock() = Some(Box::new(move || {
        if !claimed_stop.swap(true, Ordering::AcqRel) {
            sys_stop.actor_finished(&rec_stop, None);
        }
    }));
    Some((Arc::clone(gate), claimed))
}

async fn wait_setup_gate(token: SetupGateToken, sys: &System, rec: &Arc<funga_stroma_core::system::ActorRec>) -> bool {
    let Some((gate, claimed)) = token else {
        return true;
    };
    if !gate.is_open() {
        let mut gate_l = gate.notify.listener_from(0);
        if !gate.is_open() {
            let mut stopw = rec.stop.wait();
            let wait_open = std::pin::pin!(gate_l.changed());
            if matches!(
                (Select2 {
                    a: &mut stopw,
                    b: wait_open,
                })
                .await,
                Either::Left(())
            ) {
                if !claimed.swap(true, Ordering::AcqRel) {
                    let _ = rec.on_stop.lock().take();
                    sys.actor_finished(rec, None);
                }
                return false;
            }
        }
    }
    if claimed.swap(true, Ordering::AcqRel) {
        return false;
    }
    let _ = rec.on_stop.lock().take();
    if rec.stop.is_set() {
        sys.actor_finished(rec, None);
        return false;
    }
    true
}

pub(crate) struct NativeSetupInner {
    sys: System,
    scope: ScopeId,
    pass: Arc<NativePassEngine>,
    pass_mode: PassMode,
    pass_nodes: Vec<u64>,
    children: Vec<PluginHandle>,
    exports: Vec<(String, &'static str, &'static str, u64)>,
    adopted_placeholders: HashSet<funga_stroma_core::slot::SlotId>,
    window_ids: Vec<u32>,
    /// Actors started here are declared long work (`funga_stroma::LongWork`).
    long_work: bool,
    /// Need kinds declared `optional` in this plugin setup (required bindings rejected).
    optional_needs: HashSet<String>,
    /// Optional host `Grants` module name bound to this native plugin scope.
    gated_module: Option<String>,
    /// Hold spawned setup actors until `Plugin::build` succeeds and `init_txn` commits.
    start_gate: Option<Arc<SetupStartGate>>,
    /// Until this ends, requests handed on to somebody who is not there wait. Whoever stages what `build` writes takes it
    /// out and keeps it until that is committed ([`Self::keep_building`]).
    building: Option<funga_stroma_core::coming::BuildGuard>,
}

/// Keep a handler's transaction for the actor's next message (avoids allocating per message),
/// unless something still holds it. Anything a failed handler staged is dropped here, as it
/// would have been when the transaction was dropped.
fn recycle_txn(
    txn: Arc<Mutex<funga_stroma_core::WriteTxn>>,
    actor_id: u64,
) -> Option<Arc<Mutex<funga_stroma_core::WriteTxn>>> {
    if Arc::strong_count(&txn) != 1 {
        return None;
    }
    // Dropped after the lock: what was to be done at the commit may own something that has its say when it is dropped.
    let failed = {
        let mut t = txn.lock();
        (!t.is_pristine()).then(|| std::mem::replace(&mut *t, funga_stroma_core::WriteTxn::new(actor_id)))
    };
    drop(failed);
    Some(txn)
}

/// Messages a native actor handles in one turn before it gives its worker back.
/// A count, not a time: an actor that keeps finding messages, including one that sends
/// itself its next piece of work, yields after this many, so it cannot hold a worker for good
/// and a stepped runtime's step always ends.
pub(crate) const DRAIN_BUDGET: u32 = 64;

/// Counts handled messages and yields once every [`DRAIN_BUDGET`].
#[derive(Default)]
struct DrainBudget(u32);

impl DrainBudget {
    async fn after_message(&mut self) {
        self.0 = self.0.saturating_add(1);
        if self.0 >= DRAIN_BUDGET {
            self.0 = 0;
            funga_stroma_core::seam::yield_now().await;
        }
    }
}

/// Start an actor's task: on the long-work lane when its plugin was added as
/// [`crate::LongWork`], otherwise where native actors run. A task that cannot be
/// placed is an error to the caller, never dropped: the actor ends as never started,
/// the slots it serves fail with the reason, and the setup that started it gets the error.
fn start_actor_task<F: Future<Output = ()> + Send + 'static>(
    sys: &System,
    rec: &funga_stroma_core::system::ActorRec,
    long_work: bool,
    errors: Option<&mut Vec<SetupError>>,
    f: F,
) {
    let started = sys.spawn_owned(&rec.name, rec.scope, long_work, f);
    if let Err(e) = started {
        let _ = rec.on_stop.lock().take();
        rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(e.reason.clone()));
        sys.actor_finished(rec, Some(e.reason.clone()));
        if let Some(errors) = errors {
            errors.push(SetupError::new(
                rec.name.clone(),
                e.reason,
                "give the runtime somewhere to run native actors: `native_workers(n)` with n > 0, or a native arrangement",
            ));
        }
    }
}

/// Starts native tasks owned by one plugin (from [`Setup::native_tasks`]): the I/O pumps of a
/// provider plugin, which wait on the outside world and so cannot be handlers.
///
/// A task runs on the runtime's native workers (the stepped runtime's executor on a stepped
/// runtime), with the runtime bound so handles work in it: a `send` from a task waits for a
/// place. It starts once the plugin's `build` has succeeded, and it is dropped, wherever it is
/// waiting, when the plugin is removed. Each task counts as an actor of the plugin.
#[derive(Clone)]
pub struct NativeTasks {
    sys: System,
    scope: ScopeId,
    gate: Option<Arc<SetupStartGate>>,
}

impl NativeTasks {
    /// Start `fut` as a task named `name`, owned by the plugin this spawner came from. Fails with
    /// `Gone` once that plugin is removed, and with `Failed` if the runtime has nowhere to run
    /// native work.
    pub fn spawn(&self, name: &str, fut: impl Future<Output = ()> + Send + 'static) -> Result<(), CallError> {
        let rec = self.sys.new_actor(name, self.scope);
        if rec.stop.is_set() {
            self.sys.actor_finished(&rec, None);
            return Err(CallError::Gone(format!(
                "native task `{name}`: the plugin that owns it was removed"
            )));
        }
        let gate = self.gate.as_ref().filter(|g| !g.is_open()).cloned();
        let token = prepare_setup_gate(&gate, &self.sys, &rec);
        let sys = self.sys.clone();
        let rec2 = rec.clone();
        let mut errors = Vec::new();
        start_actor_task(&self.sys, &rec, false, Some(&mut errors), async move {
            if !wait_setup_gate(token, &sys, &rec2).await {
                sys.reclaim_actor(&rec2);
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let body = WithRtCatch::new_background(sys.clone(), Box::pin(fut));
            let mut stopw = rec2.stop.wait();
            let failed = match (Select2 { a: &mut stopw, b: body }).await {
                Either::Left(()) | Either::Right(Ok(())) => None,
                Either::Right(Err(panic)) => Some(panic),
            };
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, failed);
            sys.reclaim_actor(&rec2);
        });
        match errors.pop() {
            Some(e) => {
                self.sys.reclaim_actor(&rec);
                Err(CallError::Failed(e.to_string()))
            }
            None => Ok(()),
        }
    }
}

impl NativeSetupInner {
    /// What this setup starts is declared long work (set by `funga_stroma::LongWork`).
    pub(crate) fn set_long_work(&mut self, on: bool) {
        self.long_work = on;
    }
    fn with_inherited(
        mut self,
        on: bool,
        optional_needs: &HashSet<String>,
        gated_module: &Option<String>,
        start_gate: Option<Arc<SetupStartGate>>,
    ) -> Self {
        self.long_work = on;
        self.optional_needs.clone_from(optional_needs);
        if let Some(m) = gated_module {
            self.sys.bind_scope_gated_module(self.scope, m);
            self.gated_module = Some(m.clone());
        }
        self.start_gate = start_gate;
        self
    }
    pub(crate) fn bind_grants_module(&mut self, module_name: &str) {
        self.sys.bind_scope_gated_module(self.scope, module_name);
        self.gated_module = Some(module_name.to_string());
    }
    pub(crate) fn mark_optional_need(&mut self, kind: &str) {
        self.optional_needs.insert(kind.to_string());
    }
    fn fix_with_hint(&self, kind: &str, dir: &str, base_fix: &str) -> String {
        let caller = self
            .gated_module
            .clone()
            .or_else(|| self.sys.current_gated_module_name());
        let hint = if let Some(ref cm) = caller {
            self.sys.existing_exports_hint_for_module(Some(cm.as_str()), kind, dir)
        } else {
            self.sys.existing_exports_hint(kind)
        };
        if let Some(h) = hint {
            format!("{base_fix} ({h})")
        } else {
            base_fix.to_string()
        }
    }
    fn is_optional_slot_need(&self, kind: &str, slot_id: u64) -> bool {
        if self.optional_needs.is_empty() {
            return false;
        }
        if self.optional_needs.contains(kind) {
            return true;
        }
        if slot_id != 0
            && let Ok(core) = self.sys.slot_by_id(slot_id)
            && self.optional_needs.contains(core.kind.as_ref())
        {
            return true;
        }
        false
    }
    fn is_optional_family_need(&self, kind: &str, family_id: u64) -> bool {
        if self.optional_needs.is_empty() {
            return false;
        }
        if self.optional_needs.contains(kind) {
            return true;
        }
        if family_id != 0
            && let Ok(fam) = self.sys.family_by_id(family_id)
            && self.optional_needs.contains(fam.kind.as_ref())
        {
            return true;
        }
        false
    }
    fn validate_optional_bindings(&self, metas: &[ParamMeta], errors: &mut Vec<SetupError>) -> Option<String> {
        if self.optional_needs.is_empty() {
            return None;
        }
        for m in metas {
            match m {
                ParamMeta::Watch {
                    kind,
                    slot_id,
                    optional: false,
                    ..
                } if self.is_optional_slot_need(kind, *slot_id) => {
                    let msg = format!("required `Watch<{kind}>` cannot bind to optional need `{kind}`");
                    errors.push(SetupError::new(
                        *kind,
                        msg.clone(),
                        "use `OptWatch<S>` for needs declared optional so revocation and absence are typed explicitly",
                    ));
                    return Some(msg);
                }
                ParamMeta::Dep {
                    kind,
                    slot_id,
                    optional: false,
                    ..
                } if self.is_optional_slot_need(kind, *slot_id) => {
                    let msg = format!("required `Dep<{kind}>` cannot bind to optional need `{kind}`");
                    errors.push(SetupError::new(
                        *kind,
                        msg.clone(),
                        "use `Opt<S>` for needs declared optional so revocation and absence are typed explicitly",
                    ));
                    return Some(msg);
                }
                ParamMeta::WatchFamily {
                    kind,
                    family_id,
                    optional: false,
                    ..
                } if self.is_optional_family_need(kind, *family_id) => {
                    let msg = format!("required `WatchFamily<{kind}>` cannot bind to optional family need `{kind}`");
                    errors.push(SetupError::new(
                        *kind,
                        msg.clone(),
                        "use `OptWatchFamily<S>` for family needs declared optional so revocation and absence are typed explicitly",
                    ));
                    return Some(msg);
                }
                ParamMeta::Window {
                    kind,
                    window_id,
                    optional: false,
                    ..
                } => {
                    let fid = NATIVE_WINDOWS.lock().get(window_id).map(|e| e.fam_id.fam).unwrap_or(0);
                    if self.is_optional_family_need(kind, fid) {
                        let msg = format!(
                            "required `Window<{kind}>` / `WindowDep<{kind}>` cannot bind to optional family need `{kind}`"
                        );
                        errors.push(SetupError::new(
                            *kind,
                            msg.clone(),
                            "use `OptWindow<S>` / `OptWindowDep<S>` for family needs declared optional",
                        ));
                        return Some(msg);
                    }
                }
                _ => {}
            }
        }
        None
    }
    pub(crate) fn new(
        sys: System,
        parent_scope: ScopeId,
        label: &str,
        pass: Arc<NativePassEngine>,
        pass_mode: PassMode,
        start_gate: Option<Arc<SetupStartGate>>,
    ) -> Self {
        let scope = sys.new_scope(parent_scope, label, None);
        Self {
            building: Some(sys.note_building()),
            sys,
            scope,
            pass,
            pass_mode,
            pass_nodes: Vec::new(),
            children: Vec::new(),
            exports: Vec::new(),
            adopted_placeholders: HashSet::new(),
            window_ids: Vec::new(),
            long_work: false,
            optional_needs: HashSet::new(),
            gated_module: None,
            start_gate,
        }
    }

    pub(crate) fn try_new(
        sys: System,
        parent_scope: ScopeId,
        label: &str,
        pass: Arc<NativePassEngine>,
        pass_mode: PassMode,
        start_gate: Option<Arc<SetupStartGate>>,
    ) -> Option<Self> {
        let scope = sys.try_new_scope(parent_scope, label, None)?;
        Some(Self {
            building: Some(sys.note_building()),
            sys,
            scope,
            pass,
            pass_mode,
            pass_nodes: Vec::new(),
            children: Vec::new(),
            exports: Vec::new(),
            adopted_placeholders: HashSet::new(),
            window_ids: Vec::new(),
            long_work: false,
            optional_needs: HashSet::new(),
            gated_module: None,
            start_gate,
        })
    }

    /// The build is not over with [`Self::finish`]: hold this until its rows are committed.
    #[must_use]
    fn keep_building(&mut self) -> Option<funga_stroma_core::coming::BuildGuard> {
        self.building.take()
    }
    pub(crate) fn is_stepped(&self) -> bool {
        self.sys.rt.is_virtual_clock()
    }
    pub(crate) fn open_post<M: RequestKind + Codec + Send + 'static>(
        &self,
        to: To<M>,
        max: usize,
    ) -> Result<crate::Post<M>, CallError> {
        let from = self
            .sys
            .scopes
            .lock()
            .get(&self.scope)
            .map_or_else(String::new, |s| s.name.clone());
        crate::Post::open(&self.sys, &self.native_tasks(), from, to, max)
    }
    pub(crate) fn native_tasks(&self) -> NativeTasks {
        NativeTasks {
            sys: self.sys.clone(),
            scope: self.scope,
            gate: self.start_gate.clone(),
        }
    }
    pub(crate) fn was_restarted(&self) -> bool {
        self.sys.scope_was_restarted(self.scope)
    }
    pub(crate) fn set_pass_mode(&mut self, mode: PassMode) {
        self.pass_mode = mode;
    }

    fn check_not_owned_by_live_module(
        &self,
        kind: &'static str,
        key_bytes: &[u8],
        errors: &mut Vec<SetupError>,
    ) -> bool {
        if let Some(existing) = self.sys.lookup(kind, key_bytes)
            && let Some(mod_id) = existing.module()
            && !existing.placeholder.load(Ordering::SeqCst)
        {
            errors.push(SetupError::new(
                kind,
                format!("slot `{kind}` is already owned by live module {mod_id}"),
                "unload the conflicting module or choose a non-colliding kind/key; native plugins cannot silently share a module-owned slot",
            ));
            return false;
        }
        true
    }

    fn note_existing_placeholder(&mut self, kind: &'static str, ns: &[u8], key_bytes: &[u8]) {
        if let Some(existing) = self.sys.lookup_ns(kind, ns, key_bytes)
            && existing.placeholder.load(Ordering::Acquire)
        {
            self.adopted_placeholders.insert(existing.id);
        }
    }

    pub(crate) fn state<S: StateKind + Codec>(
        &mut self,
        key: S::Key,
        private: bool,
        errors: &mut Vec<SetupError>,
    ) -> StateSlot<S> {
        let vis = if private {
            Visibility::Private
        } else {
            Visibility::Exported
        };
        if !private {
            let kb = funga_stroma_core::Key::encode_key(&key);
            if !self.check_not_owned_by_live_module(S::NAME, &kb, errors) {
                return StateSlot {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                };
            }
            self.note_existing_placeholder(S::NAME, &[], &kb);
        }
        match self.sys.declare_state_core::<S>(self.scope, vis, &[], key) {
            Ok(core) => {
                if let Status::Failed(reason) = core.status() {
                    errors.push(SetupError::new(
                        S::NAME,
                        reason,
                        "slot already exists with an incompatible representation or owner",
                    ));
                    return StateSlot {
                        id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                        _t: PhantomData,
                    };
                }
                let id = self.sys.handle_id(&core);
                StateSlot { id, _t: PhantomData }
            }
            Err(reason) => {
                errors.push(SetupError::new(
                    S::NAME,
                    reason,
                    "slot already exists with an incompatible shape or owner",
                ));
                StateSlot {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn message<M: RequestKind + Codec>(
        &mut self,
        key: M::Key,
        private: bool,
        queue: crate::Queue,
        errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let vis = if private {
            Visibility::Private
        } else {
            Visibility::Exported
        };
        if !private {
            let kb = funga_stroma_core::Key::encode_key(&key);
            if !self.check_not_owned_by_live_module(M::NAME, &kb, errors) {
                return To {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                };
            }
            self.note_existing_placeholder(M::NAME, &[], &kb);
        }
        match self
            .sys
            .declare_request_core::<M>(self.scope, vis, &[], key, queue, Overload::TellSender)
        {
            Ok(core) => {
                if let Status::Failed(reason) = core.status() {
                    errors.push(SetupError::new(
                        M::NAME,
                        reason,
                        "slot already exists with an incompatible representation or owner",
                    ));
                    return To {
                        id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                        _t: PhantomData,
                    };
                }
                let id = self.sys.handle_id(&core);
                To { id, _t: PhantomData }
            }
            Err(reason) => {
                errors.push(SetupError::new(
                    M::NAME,
                    reason,
                    "slot already exists with an incompatible shape or owner",
                ));
                To {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn message_in<M: RequestKind + Codec>(
        &mut self,
        scope: &Key,
        key: M::Key,
        private: bool,
        queue: crate::Queue,
        errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        let ns = funga_stroma_core::system::scoped_msg_ns(&scope.to_wire_bytes());
        let vis = if private {
            Visibility::Private
        } else {
            Visibility::Exported
        };
        if !private {
            let kb = funga_stroma_core::Key::encode_key(&key);
            self.note_existing_placeholder(M::NAME, &ns, &kb);
        }
        match self
            .sys
            .declare_request_core::<M>(self.scope, vis, &ns, key, queue, Overload::TellSender)
        {
            Ok(core) => {
                if let Status::Failed(reason) = core.status() {
                    errors.push(SetupError::new(
                        M::NAME,
                        reason,
                        "slot already exists with an incompatible representation or owner",
                    ));
                    return To {
                        id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                        _t: PhantomData,
                    };
                }
                let id = self.sys.handle_id(&core);
                To { id, _t: PhantomData }
            }
            Err(reason) => {
                errors.push(SetupError::new(
                    M::NAME,
                    reason,
                    "slot already exists with an incompatible shape or owner",
                ));
                To {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn event<E: EventKind + Codec>(
        &mut self,
        key: E::Key,
        private: bool,
        errors: &mut Vec<SetupError>,
    ) -> Emit<E> {
        let vis = if private {
            Visibility::Private
        } else {
            Visibility::Exported
        };
        if !private {
            let kb = funga_stroma_core::Key::encode_key(&key);
            if !self.check_not_owned_by_live_module(E::NAME, &kb, errors) {
                return Emit {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                };
            }
            self.note_existing_placeholder(E::NAME, &[], &kb);
        }
        match self.sys.declare_event_core::<E>(self.scope, vis, &[], key) {
            Ok(core) => {
                if let Status::Failed(reason) = core.status() {
                    errors.push(SetupError::new(
                        E::NAME,
                        reason,
                        "slot already exists with an incompatible representation or owner",
                    ));
                    return Emit {
                        id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                        _t: PhantomData,
                    };
                }
                let id = self.sys.handle_id(&core);
                Emit { id, _t: PhantomData }
            }
            Err(reason) => {
                errors.push(SetupError::new(
                    E::NAME,
                    reason,
                    "slot already exists with an incompatible shape or owner",
                ));
                Emit {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn optional_state<S: StateKind + Codec>(
        &mut self,
        key: S::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<StateSlot<S>> {
        let prev = errors.len();
        let slot = self.state::<S>(key, false, errors);
        if errors.len() > prev { None } else { Some(slot) }
    }

    pub(crate) fn optional_message<M: RequestKind + Codec>(
        &mut self,
        key: M::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<To<M>>
    where
        M::Reply: Codec,
    {
        let prev = errors.len();
        let slot = self.message::<M>(key, false, M::QUEUE, errors);
        if errors.len() > prev { None } else { Some(slot) }
    }

    pub(crate) fn optional_event<E: EventKind + Codec>(
        &mut self,
        key: E::Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<Emit<E>> {
        let prev = errors.len();
        let slot = self.event::<E>(key, false, errors);
        if errors.len() > prev { None } else { Some(slot) }
    }

    pub(crate) fn optional_family_slot<S: StateKind + Codec + StateData>(
        &self,
        scope: &Key,
        errors: &mut Vec<SetupError>,
    ) -> Option<FamilySlot<S>> {
        let prev = errors.len();
        let slot = self.family_slot::<S>(scope, errors);
        if errors.len() > prev { None } else { Some(slot) }
    }

    pub(crate) fn import_state<S: StateKind + Codec>(&mut self, key: S::Key, errors: &mut Vec<SetupError>) -> Read<S> {
        self.import_state_as::<S>(S::NAME, key, errors)
    }

    pub(crate) fn import_state_as<S: StateKind + Codec>(
        &mut self,
        kind: &str,
        key: S::Key,
        errors: &mut Vec<SetupError>,
    ) -> Read<S> {
        match self.sys.import_state_core_as::<S>(kind, &[], key) {
            Ok(core) => {
                core.read_by(self.scope);
                Read {
                    id: self.sys.handle_id(&core),
                    _t: PhantomData,
                }
            }
            Err(reason) => {
                if reason.contains("shape fingerprint mismatch") {
                    errors.push(SetupError::new(
                        kind,
                        reason,
                        self.fix_with_hint(kind, "read", "bump the kind's `@version` when changing its wire layout"),
                    ));
                }
                Read {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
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
        errors: &mut Vec<SetupError>,
    ) -> To<M>
    where
        M::Reply: Codec,
    {
        match self.sys.import_request_core_as::<M>(kind, &[], key) {
            Ok(core) => To {
                id: self.sys.handle_id(&core),
                _t: PhantomData,
            },
            Err(reason) => {
                if reason.contains("shape fingerprint mismatch") {
                    errors.push(SetupError::new(
                        kind,
                        reason,
                        self.fix_with_hint(kind, "call", "bump the kind's `@version` when changing its wire layout"),
                    ));
                }
                To {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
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
        errors: &mut Vec<SetupError>,
    ) -> EventRead<E> {
        match self.sys.import_event_core_as::<E>(kind, &[], key) {
            Ok(core) => EventRead {
                id: self.sys.handle_id(&core),
                _t: PhantomData,
            },
            Err(reason) => {
                if reason.contains("shape fingerprint mismatch") {
                    errors.push(SetupError::new(
                        kind,
                        reason,
                        self.fix_with_hint(
                            kind,
                            "subscribe",
                            "bump the kind's `@version` when changing its wire layout",
                        ),
                    ));
                }
                EventRead {
                    id: funga_stroma_core::slot::HandleId { sys: 0, slot: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn family_global<S: StateKind + Codec>(&self, errors: &mut Vec<SetupError>) -> FamilyRead<S> {
        match self.sys.hold_family_fp(S::NAME, &[], S::KIND_FP, self.scope) {
            Ok(fam) => FamilyRead {
                id: funga_stroma_core::FamilyHandleId {
                    sys: self.sys.sys_key(),
                    fam: fam.id,
                },
                _t: PhantomData,
            },
            Err(reason) => {
                errors.push(SetupError::new(
                    S::NAME,
                    reason,
                    "bump the kind's `@version` when changing its wire layout",
                ));
                FamilyRead {
                    id: funga_stroma_core::FamilyHandleId { sys: 0, fam: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn family_in<S: StateKind + Codec>(&self, scope: &Key, errors: &mut Vec<SetupError>) -> FamilyRead<S> {
        self.family_in_as::<S>(S::NAME, scope, errors)
    }

    pub(crate) fn family_in_as<S: StateKind + Codec>(
        &self,
        kind: &str,
        scope: &Key,
        errors: &mut Vec<SetupError>,
    ) -> FamilyRead<S> {
        let ns = funga_stroma_core::system::managed_family_ns(&scope.to_wire_bytes());
        match self.sys.hold_family_fp(kind, &ns, S::KIND_FP, self.scope) {
            Ok(fam) => FamilyRead {
                id: funga_stroma_core::FamilyHandleId {
                    sys: self.sys.sys_key(),
                    fam: fam.id,
                },
                _t: PhantomData,
            },
            Err(reason) => {
                errors.push(SetupError::new(
                    kind,
                    reason,
                    "bump the kind's `@version` when changing its wire layout",
                ));
                FamilyRead {
                    id: funga_stroma_core::FamilyHandleId { sys: 0, fam: 0 },
                    _t: PhantomData,
                }
            }
        }
    }

    pub(crate) fn family_slot<S: StateKind + Codec + StateData>(
        &self,
        scope: &Key,
        errors: &mut Vec<SetupError>,
    ) -> FamilySlot<S> {
        let ns = funga_stroma_core::system::managed_family_ns(&scope.to_wire_bytes());
        let fam = match self.sys.hold_family_fp(S::NAME, &ns, S::KIND_FP, self.scope) {
            Ok(f) => f,
            Err(reason) => {
                errors.push(SetupError::new(
                    S::NAME,
                    reason,
                    "bump the kind's `@version` when changing its wire layout",
                ));
                return FamilySlot {
                    id: funga_stroma_core::FamilyHandleId { sys: 0, fam: 0 },
                    _t: PhantomData,
                };
            }
        };
        if let Err(e) = self.sys.claim_family_owner(&fam, self.scope) {
            errors.push(SetupError::new(
                S::NAME,
                e,
                "a family can have only one declaring writer plugin; other plugins receive read-only `FamilyRead`",
            ));
        }
        FamilySlot {
            id: funga_stroma_core::FamilyHandleId {
                sys: self.sys.sys_key(),
                fam: fam.id,
            },
            _t: PhantomData,
        }
    }

    /// Held for as long as this scope lives: the handle is only an id.
    fn held_family_id(&self, kind: &str, ns: &[u8]) -> funga_stroma_core::FamilyHandleId {
        funga_stroma_core::FamilyHandleId {
            sys: self.sys.sys_key(),
            fam: self.sys.hold_family(kind, ns, self.scope).id,
        }
    }

    pub(crate) fn to_family_global<M: RequestKind + Codec>(&self) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        ToFamily {
            id: self.held_family_id(M::NAME, &[]),
            _t: PhantomData,
        }
    }

    pub(crate) fn to_family_in<M: RequestKind + Codec>(&self, scope: &Key) -> ToFamily<M>
    where
        M::Reply: Codec,
    {
        let ns = funga_stroma_core::system::scoped_msg_ns(&scope.to_wire_bytes());
        ToFamily {
            id: self.held_family_id(M::NAME, &ns),
            _t: PhantomData,
        }
    }

    fn claim_family_writes(
        &self,
        writes: &[(&'static str, funga_stroma_core::FamilyHandleId)],
        actor_id: u64,
        errors: &mut Vec<SetupError>,
    ) -> bool {
        for &(kind, fid) in writes {
            match funga_stroma_core::system::resolve_family_handle(fid) {
                Ok((sys, fam)) if sys.sys_key() == self.sys.sys_key() => {
                    if let Err(e) = self.sys.claim_family_writer(&fam, actor_id) {
                        errors.push(SetupError::new(
                            kind,
                            e,
                            "a family/log can have only one writer actor; route mutations through a single actor or group",
                        ));
                        return false;
                    }
                }
                Ok(_) => {
                    errors.push(SetupError::new(
                        kind,
                        CallError::InvalidHandle.to_string(),
                        "family handle belongs to another runtime",
                    ));
                    return false;
                }
                Err(e) => {
                    errors.push(SetupError::new(
                        kind,
                        e.to_string(),
                        "ensure the family handle is valid and belongs to this runtime",
                    ));
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn record_export(&mut self, name: &str, kind: &'static str, shape: &'static str, slot_id: u64) {
        self.exports.push((name.to_string(), kind, shape, slot_id));
    }

    pub(crate) fn own_child(&mut self, handle: PluginHandle) {
        self.children.push(handle);
    }

    pub(crate) fn add_chain(&mut self, list: &[ActorRef]) {
        let nids: Vec<u64> = list.iter().filter_map(|a| a.pass_node).collect();
        if nids.len() >= 2 {
            self.pass.add_chain(&nids);
        }
    }

    pub(crate) fn mount_child<P: Plugin>(
        &mut self,
        plugin: P,
        key: Key,
        errors: &mut Vec<SetupError>,
    ) -> Result<(PluginHandle, P::Face), SetupError> {
        let label = format!("plugin:{}[{key}]", std::any::type_name::<P>());
        let Some(inner) = NativeSetupInner::try_new(
            self.sys.clone(),
            self.scope,
            &label,
            self.pass.clone(),
            self.pass_mode,
            None,
        )
        .map(|i| {
            i.with_inherited(
                self.long_work,
                &self.optional_needs,
                &self.gated_module,
                self.start_gate.clone(),
            )
        }) else {
            let err = SetupError::new(
                &label,
                "parent scope is stopping",
                "do not mount child plugins after parent teardown begins",
            );
            errors.push(err.clone());
            return Err(err);
        };
        let mut child_setup = Setup {
            pass_mode: self.pass_mode,
            errors: Vec::new(),
            imp: inner,
        };
        let parent_txn = funga_stroma_core::seam::current_txn(self.sys.sys_key());
        let child_txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(0)));
        let build_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
            let _ag = funga_stroma_core::seam::enter_actor(0);
            let _ssg = funga_stroma_core::seam::enter_setup_scope(child_setup.imp.scope);
            let _tg = funga_stroma_core::seam::enter_txn(self.sys.sys_key(), child_txn.clone());
            plugin.build(key, &mut child_setup)
        }));
        match build_res {
            Ok(Ok(face)) => {
                if let Some(first_err) = child_setup.errors.first().cloned() {
                    let reason = first_err.to_string();
                    drop(child_txn);
                    errors.extend(child_setup.errors);
                    let handle = child_setup.imp.finish(label);
                    handle.rollback_and_remove_failed(&reason);
                    Err(first_err)
                } else {
                    let txn = std::mem::replace(&mut *child_txn.lock(), funga_stroma_core::WriteTxn::new(0));
                    if let Some(pt) = parent_txn {
                        pt.lock().merge_from(txn);
                    } else {
                        self.sys.commit_txn(txn);
                    }
                    let handle = child_setup.imp.finish(label);
                    Ok((handle, face))
                }
            }
            Ok(Err(err)) => {
                let reason = err.to_string();
                drop(child_txn);
                errors.push(err.clone());
                let handle = child_setup.imp.finish(label);
                handle.rollback_and_remove_failed(&reason);
                Err(err)
            }
            Err(payload) => {
                let pmsg = format_panic_payload(payload);
                let err = SetupError::new(
                    &label,
                    format!("plugin build panicked: {pmsg}"),
                    "return `Err(SetupError)` instead of panicking during `Plugin::build`",
                );
                let reason = err.to_string();
                drop(child_txn);
                errors.push(err.clone());
                let handle = child_setup.imp.finish(label);
                handle.rollback_and_remove_failed(&reason);
                Err(err)
            }
        }
    }

    pub(crate) fn finish(self, label: String) -> PluginHandle {
        if let Some(gate) = &self.start_gate {
            gate.scopes.lock().push(self.scope);
        }
        PluginHandle {
            label,
            inner: NativePluginHandleInner {
                sys: self.sys,
                scope: self.scope,
                pass: self.pass,
                pass_nodes: self.pass_nodes,
                children: self.children,
                adopted_placeholders: self.adopted_placeholders,
                window_ids: self.window_ids,
            },
        }
    }

    pub(crate) fn declare_send_target(&mut self, _actor: ActorRef, _slot_id: u64) {
        // Native code reserves its mailbox place directly at send.
    }

    pub(crate) fn register_window<S: StateKind + Codec>(
        &mut self,
        fam: FamilyRead<S>,
        mode: u8,
        limit: u32,
        range: RawKeyRange,
        cursor: Option<NativeCursorHook>,
    ) -> WindowHandle<S> {
        let wid = NEXT_NATIVE_WINDOW_ID.fetch_add(1, Ordering::Relaxed);
        NATIVE_WINDOWS.lock().insert(
            wid,
            NativeWindowSpecEntry {
                fam_id: fam.id,
                mode,
                limit,
                range,
                cursor,
            },
        );
        self.window_ids.push(wid);
        WindowHandle {
            window_id: wid,
            family: fam,
        }
    }

    pub(crate) fn register_pattern<K: Kind>(&mut self, pattern: &str, dir: &str) -> GrantedInstancesHandle<K> {
        let pid = NEXT_NATIVE_PATTERN_ID.fetch_add(1, Ordering::Relaxed);
        let suffix = K::NAME.split_once('/').map_or(K::NAME, |(_, tail)| tail);
        NATIVE_PATTERNS.lock().insert(
            pid,
            NativePatternSpecEntry {
                sys_key: self.sys.sys_key(),
                scope: self.scope,
                pattern: pattern.to_string(),
                suffix_kind: suffix.to_string(),
                dir: dir.to_string(),
            },
        );
        GrantedInstancesHandle {
            pattern_id: pid,
            _t: PhantomData,
        }
    }

    // ---- Spawn sync handler (Watch or In/Batch)
    pub(crate) fn spawn_sync<M: 'static, F>(
        &mut self,
        mut f: F,
        wiring: F::Wiring,
        out_slot: <F::Ret as Ret>::OutSlot,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        F: Handler<M>,
        <F::Ret as Ret>::OutSlot: IntoNativeOutSlot,
    {
        let (mut st, metas) = F::init(wiring);
        let mut reg = NativeParamReg::new(self.scope);
        F::register_native(&st, &mut reg);
        let out = out_slot.into_native_out();

        let rec = self.sys.new_actor(std::any::type_name::<F>(), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            self.sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if let Some(reason) = self.validate_optional_bindings(&metas, errors) {
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(reason));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if !reg.errors.is_empty() {
            for (kind, dir, err) in reg.errors {
                errors.push(SetupError::new(
                    kind,
                    err.to_string(),
                    self.fix_with_hint(
                        kind,
                        dir,
                        "ensure all wired handles are live and belong to this runtime",
                    ),
                ));
            }
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted("invalid handle".into()));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if let Some(err) = &out.gone_err {
            errors.push(SetupError::new(
                <F::Ret as Ret>::STATE_KIND,
                err.to_string(),
                "ensure the output state slot is still live and belongs to this runtime",
            ));
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(err.to_string()));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        // Claim output state slot if any
        if let Some(core) = &out.core {
            if let Err(e) = self.sys.claim(core, actor_id) {
                errors.push(SetupError::new(
                    core.label(),
                    e,
                    "a state slot can have only one producer; remove the duplicate writer or combine into a handler group",
                ));
                self.sys.actor_finished(&rec, None);
                self.sys.reclaim_actor(&rec);
                return ActorRef {
                    id: actor_id,
                    pass_node: None,
                };
            }
            core.set_status(Status::Ready);
            rec.produces.lock().push(core.clone());
        }
        if !self.claim_family_writes(&reg.family_writes, actor_id, errors) {
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(
                "duplicate family writer".into(),
            ));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        let has_non_pass_watch = metas.iter().any(|m| {
            matches!(
                m,
                ParamMeta::Window { is_watch: true, .. } | ParamMeta::GrantedInstances { is_watch: true, .. }
            )
        });

        // Case 1: Watch-triggered sync handler with PassMode::Enabled -> register into PassEngine.
        if F::IS_WATCH && !has_non_pass_watch && self.pass_mode == PassMode::Enabled {
            let nid = self.pass.alloc_node_id();
            let watched_slots: Vec<u64> = metas
                .iter()
                .filter_map(|m| match m {
                    ParamMeta::Watch { slot_id, .. } => Some(*slot_id),
                    ParamMeta::WatchFamily { family_id, .. } => Some(FAMILY_WATCH_BIT | *family_id),
                    _ => None,
                })
                .collect();
            let dep_slots: Vec<u64> = metas
                .iter()
                .filter_map(|m| match m {
                    ParamMeta::Dep { slot_id, .. } => Some(*slot_id),
                    _ => None,
                })
                .collect();
            let produced_slots: Vec<u64> = out.slot_id.into_iter().collect();

            let meta = PassNodeMeta {
                node_id: nid,
                watched_slots,
                dep_slots,
                produced_slots,
            };
            let st_shared = Arc::new(Mutex::new(st));
            let st_ready = st_shared.clone();
            let st_run = st_shared;
            let runner = PassNodeRunner {
                actor_id,
                owner: self.sys.owner_of(self.scope),
                rec: rec.clone(),
                is_ready: Box::new(move |staged| F::is_ready(&st_ready.lock(), staged)),
                run: Box::new(move |input, staged| {
                    let mut guard = st_run.lock();
                    f.run_sync(&mut guard, input, staged)
                }),
                out,
                watches: reg.watches,
                deps: reg.deps,
                under: self.sys.scope_and_ancestors(rec.scope),
            };
            self.pass.register_watch_node(nid, meta, runner);
            self.pass_nodes.push(nid);
            return ActorRef {
                id: actor_id,
                pass_node: Some(nid),
            };
        }

        // Case 2: Watch-triggered sync handler with PassMode::Disabled (or Window/GrantedInstances watch)
        if F::IS_WATCH {
            let pass_node = if self.pass_mode == PassMode::Enabled
                && let Some(sid) = out.slot_id
            {
                let nid = self.pass.alloc_node_id();
                self.pass.register_producer_only(nid, sid);
                self.pass_nodes.push(nid);
                Some(nid)
            } else {
                None
            };
            let pass = if self.pass_mode == PassMode::Enabled {
                Some(self.pass.clone())
            } else {
                None
            };
            let sys = self.sys.clone();
            let rec2 = rec.clone();
            let mut watches = reg.watches;
            let deps = reg.deps;
            let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
            start_actor_task(&sys.clone(), &rec, self.long_work, Some(&mut *errors), async move {
                if !wait_setup_gate(gate_token, &sys, &rec2).await {
                    return;
                }
                rec2.running.store(true, Ordering::SeqCst);
                let mut drain = DrainBudget::default();
                let mut stopw = rec2.stop.wait();
                let mut perm_l: Option<Listener> = sys.perm_notify().map(|n| n.listener_from(0));
                let mut seen: Vec<u64> = vec![0; watches.len()];
                let mut wls: Vec<Listener> = watches.iter().map(|w| w.notify.listener_from(0)).collect();
                let mut rbls: Vec<Option<Listener>> = watches
                    .iter()
                    .map(|w| w.rebirth.as_ref().map(|n| n.listener_from(0)))
                    .collect();
                let mut dls: Vec<Listener> = deps.iter().map(|d| d.notify.listener_from(0)).collect();
                loop {
                    if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                        perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                    }
                    for ((w, s), wl) in watches.iter_mut().zip(seen.iter_mut()).zip(wls.iter_mut()) {
                        if w.try_rebind() {
                            *wl = w.notify.listener_from(0);
                            *s = 0;
                        }
                    }
                    let mut cand_seen = seen.clone();
                    let mut any_changed = false;
                    {
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        for (w, s) in watches.iter_mut().zip(cand_seen.iter_mut()) {
                            if let Some(v) = (w.version_fn)()
                                && v != *s
                            {
                                *s = v;
                                any_changed = true;
                            }
                        }
                    }
                    let ready = any_changed && {
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        F::is_ready(&st, &crate::params::NoStaged)
                    };
                    if ready {
                        seen = cand_seen;
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: None,
                            batch_bytes: Vec::new(),
                            batch_any: Vec::new(),
                            batch_senders: Vec::new(),
                            missed: 0,
                            sender_actor: 0,
                            state_ver: 0,
                            ask: Ask::default(),
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: 0,
                                sender_mod_name: None,
                                sender_mod_err: None,
                                sender_actor: 0,
                                passed: None,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                            f.run_sync(&mut st, &mut input, &crate::params::NoStaged)
                        })) {
                            Ok(RetOutcome::Ok { state_any, .. }) => {
                                let mut committed =
                                    std::mem::replace(&mut *txn.lock(), funga_stroma_core::WriteTxn::new(actor_id));
                                if let Some(any) = state_any {
                                    let arc = (out.to_arc)(any);
                                    if let (Some(p), Some(sid)) = (&pass, out.slot_id) {
                                        p.commit_pass_with_txn(
                                            actor_id,
                                            sid,
                                            arc,
                                            &out.is_equal,
                                            &out.stage_arc,
                                            committed,
                                        );
                                        drain.after_message().await;
                                        continue;
                                    }
                                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                    (out.stage_arc)(&sys, &mut committed, arc);
                                }
                                if !committed.is_empty() {
                                    sys.commit_txn(committed);
                                }
                            }
                            Ok(RetOutcome::Err(e)) => {
                                rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                let ce = e.into_call_error();
                                roll_back_and_tell(&sys, actor_id, &txn, &ce, false);
                                *rec2.health.last_error.lock() = Some(ce.to_string());
                            }
                            Err(e) => {
                                let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                F::reset(&mut st);
                            }
                        }
                        drain.after_message().await;
                        continue;
                    }
                    let wait_any = std::future::poll_fn(|cx| {
                        if let Some(pl) = perm_l.as_mut()
                            && pl.poll_changed(cx).is_ready()
                        {
                            return Poll::Ready(());
                        }
                        for l in wls.iter_mut() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        for l in rbls.iter_mut().flatten() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        for l in dls.iter_mut() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        Poll::Pending
                    });
                    let wait_any = std::pin::pin!(wait_any);
                    match (Select2 {
                        a: &mut stopw,
                        b: wait_any,
                    })
                    .await
                    {
                        Either::Left(()) => break,
                        Either::Right(()) => {}
                    }
                }
                rec2.running.store(false, Ordering::SeqCst);
                sys.actor_finished(&rec2, None);
            });
            return ActorRef {
                id: actor_id,
                pass_node,
            };
        }

        // Case 3: Message/Event-triggered sync handler (`In<M>` or `Batch<M>`)
        let pass_node = if self.pass_mode == PassMode::Enabled
            && let Some(sid) = out.slot_id
        {
            let nid = self.pass.alloc_node_id();
            self.pass.register_producer_only(nid, sid);
            self.pass_nodes.push(nid);
            Some(nid)
        } else {
            None
        };

        let trigger = reg.trigger;
        let deps = reg.deps;
        if let NativeTrigger::Req { mb } = &trigger {
            if let Err(e) = self.sys.claim(&mb.core, actor_id) {
                errors.push(SetupError::new(
                    mb.core.label(),
                    e,
                    "a message/request slot can only be served by one handler or group",
                ));
                self.sys.actor_finished(&rec, None);
                self.sys.reclaim_actor(&rec);
                return ActorRef {
                    id: actor_id,
                    pass_node: None,
                };
            }
            mb.core.set_status(Status::Ready);
            rec.produces.lock().push(mb.core.clone());
        }

        let sys = self.sys.clone();
        let rec2 = rec.clone();
        let pass = if self.pass_mode == PassMode::Enabled {
            Some(self.pass.clone())
        } else {
            None
        };
        let turn = funga_stroma_core::turn::Turn::new(&sys);
        // Reuse the actor's transaction across messages (avoids allocating per message).
        let mut txn_keep: Option<Arc<Mutex<funga_stroma_core::WriteTxn>>> = None;
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(&mut *errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut drain = DrainBudget::default();
            let mut stopw = rec2.stop.wait();
            let mut perm_l: Option<Listener> = if F::READS_STATE {
                sys.perm_notify().map(|n| n.listener_from(0))
            } else {
                None
            };
            let mut dls: Vec<Listener> = if F::READS_STATE {
                deps.iter().map(|d| d.notify.listener_from(0)).collect()
            } else {
                Vec::new()
            };
            let commit_sync_ok = |state_any: Option<Box<dyn Any + Send + Sync>>,
                                  mut committed: funga_stroma_core::WriteTxn| {
                if let Some(any) = state_any {
                    let arc = (out.to_arc)(any);
                    if let (Some(p), Some(sid)) = (&pass, out.slot_id) {
                        p.commit_pass_with_txn(actor_id, sid, arc, &out.is_equal, &out.stage_arc, committed);
                        return;
                    }
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    (out.stage_arc)(&sys, &mut committed, arc);
                }
                if !committed.is_empty() {
                    sys.commit_txn(committed);
                }
            };
            match trigger {
                NativeTrigger::Req { mb } => {
                    let _seq_guard = StandaloneSeqGuard::new(&mb);
                    let mut ml = mb.notify.listener_from(0);
                    // Reuse one `RunInput` (including `Ctx`) across messages: avoids re-initializing
                    // empty Vecs and cloning/moving `System` on every native turn.
                    let mut input = RunInput {
                        msg_bytes: Vec::new(),
                        msg_any: None,
                        batch_bytes: Vec::new(),
                        batch_any: Vec::new(),
                        batch_senders: Vec::new(),
                        missed: 0,
                        sender_actor: 0,
                        state_ver: 0,
                        ask: Ask::default(),
                        ctx: Ctx {
                            actor_id,
                            sys: sys.clone(),
                            scope: rec2.own_scope,
                            sender_mod: 0,
                            sender_mod_name: None,
                            sender_mod_err: None,
                            passed: None,
                            sender_actor: 0,
                        },
                    };
                    loop {
                        if F::READS_STATE {
                            if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                                perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                            }
                            // Wait until all required Deps have a value
                            let ready = {
                                let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                F::is_ready(&st, &crate::params::NoStaged)
                            };
                            if !ready {
                                let wait_dep = std::future::poll_fn(|cx| {
                                    if let Some(pl) = perm_l.as_mut()
                                        && pl.poll_changed(cx).is_ready()
                                    {
                                        return Poll::Ready(());
                                    }
                                    for l in dls.iter_mut() {
                                        if l.poll_changed(cx).is_ready() {
                                            return Poll::Ready(());
                                        }
                                    }
                                    Poll::Pending
                                });
                                let wait_dep = std::pin::pin!(wait_dep);
                                match (Select2 {
                                    a: &mut stopw,
                                    b: wait_dep,
                                })
                                .await
                                {
                                    Either::Left(()) => break,
                                    Either::Right(()) => continue,
                                }
                            }
                        }
                        if mb.is_batch {
                            let envs = mb.try_recv_all();
                            if !envs.is_empty() {
                                let (b_mod, b_name, b_err, b_actor) = match sys.resolve_batch_sender(
                                    envs.iter()
                                        .map(|e| (e.sender_mod, e.sender_mod_name.clone(), e.sender_actor)),
                                ) {
                                    Ok((m_id, m_name, actor)) => (m_id, m_name, None, actor),
                                    Err(err) => (0, None, Some(Arc::from(err)), 0),
                                };
                                let mut replies = Vec::with_capacity(envs.len());
                                let mut oneways = Vec::new();
                                input.batch_any.clear();
                                input.batch_senders.clear();
                                input.batch_any.reserve(envs.len());
                                input.batch_senders.reserve(envs.len());
                                for e in envs {
                                    let smod = e.sender_mod_name.clone().or_else(|| {
                                        sys.sender_module_name(e.sender_mod, e.sender_actor).map(Arc::from)
                                    });
                                    input.batch_senders.push((smod, e.sender_actor));
                                    input.batch_any.push(e.msg_any);
                                    if let Some(r) = e.reply {
                                        replies.push(r);
                                    }
                                    if let Some(ow) = e.oneway {
                                        oneways.push(ow);
                                    }
                                }
                                input.sender_actor = b_actor;
                                input.ctx.sender_mod = b_mod;
                                input.ctx.sender_mod_name = b_name;
                                input.ctx.sender_mod_err = b_err;
                                input.ctx.sender_actor = b_actor;
                                rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                                let txn = txn_keep.take().unwrap_or_else(|| {
                                    Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)))
                                });
                                let run_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                                    let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                    let _tg = funga_stroma_core::seam::enter_txn_ref(sys.sys_key(), &txn);
                                    let _tu = funga_stroma_core::turn::enter(&turn);
                                    f.run_sync(&mut st, &mut input, &crate::params::NoStaged)
                                }));
                                input.batch_any.clear();
                                input.batch_senders.clear();
                                if input.ctx.sender_mod_name.is_some() {
                                    input.ctx.sender_mod_name = None;
                                }
                                if input.ctx.sender_mod_err.is_some() {
                                    input.ctx.sender_mod_err = None;
                                }
                                match run_res {
                                    Ok(RetOutcome::Ok { state_any, .. }) => {
                                        if state_any.is_none() {
                                            sys.commit_txn_reusing(&txn, actor_id);
                                        } else {
                                            let committed = std::mem::replace(
                                                &mut *txn.lock(),
                                                funga_stroma_core::WriteTxn::new(actor_id),
                                            );
                                            commit_sync_ok(state_any, committed);
                                        }
                                        for r in replies {
                                            r.answer(Ok(Box::new(())));
                                        }
                                        for ow in oneways {
                                            ow.settle_ok();
                                        }
                                        if Arc::strong_count(&txn) == 1 {
                                            txn_keep = Some(txn);
                                        }
                                    }
                                    Ok(RetOutcome::Err(e)) => {
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        let ce = answer_of(e, "actor", &sys);
                                        roll_back_and_tell(&sys, actor_id, &txn, &ce, oneways.is_empty());
                                        for r in replies {
                                            r.answer(Err(ce.clone()));
                                        }
                                        for ow in oneways {
                                            ow.settle_err(&ce);
                                        }
                                        txn_keep = recycle_txn(txn, actor_id);
                                    }
                                    Err(e) => {
                                        let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                        rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                        *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                        F::reset(&mut st);
                                        let ce = CallError::Crashed(msg);
                                        roll_back(&txn, actor_id);
                                        for r in replies {
                                            r.answer(Err(ce.clone()));
                                        }
                                        for ow in oneways {
                                            ow.settle_err(&ce);
                                        }
                                        txn_keep = recycle_txn(txn, actor_id);
                                    }
                                }
                                drain.after_message().await;
                                continue;
                            }
                        } else if let Some(env) = mb.try_recv() {
                            input.ask = env.ask(&mb.core);
                            input.ctx.passed = env.passed;
                            input.msg_any = Some(env.msg_any);
                            input.sender_actor = env.sender_actor;
                            input.ctx.sender_mod = env.sender_mod;
                            if env.sender_mod_name.is_some() || input.ctx.sender_mod_name.is_some() {
                                input.ctx.sender_mod_name = env.sender_mod_name;
                            }
                            input.ctx.sender_actor = env.sender_actor;
                            rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                            let txn = txn_keep
                                .take()
                                .unwrap_or_else(|| Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id))));
                            let run_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                                let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                let _tg = funga_stroma_core::seam::enter_txn_ref(sys.sys_key(), &txn);
                                let _tu = funga_stroma_core::turn::enter(&turn);
                                f.run_sync(&mut st, &mut input, &crate::params::NoStaged)
                            }));
                            #[cfg(feature = "faults")]
                            let run_res = if matches!(&run_res, Ok(RetOutcome::Ok { .. }))
                                && let Err(e) = before_commit(&sys, &mb.core.kind, &mut stopw).await
                            {
                                match e {
                                    CallError::Crashed(msg) => Err(Box::new(msg) as Box<dyn Any + Send>),
                                    other => Ok(RetOutcome::Err(HandlerErr::Call(other))),
                                }
                            } else {
                                run_res
                            };
                            let (run_res, reply) = match run_res {
                                Ok(RetOutcome::Ok {
                                    reply_any: Some(v),
                                    state_any,
                                    state_out,
                                    reply_out,
                                }) => match hand_over(&*v, env.reply, &mb.core, &input.ctx) {
                                    Ok(r) => (
                                        Ok(RetOutcome::Ok {
                                            reply_any: Some(v),
                                            state_any,
                                            state_out,
                                            reply_out,
                                        }),
                                        r,
                                    ),
                                    Err((why, r)) => (Ok(RetOutcome::Err(HandlerErr::Call(why))), r),
                                },
                                other => (other, env.reply),
                            };
                            input.ask = Ask::default();
                            input.ctx.passed = None;
                            if input.msg_any.is_some() {
                                input.msg_any = None;
                            }
                            if input.ctx.sender_mod_name.is_some() {
                                input.ctx.sender_mod_name = None;
                            }
                            match run_res {
                                Ok(RetOutcome::Ok {
                                    state_any, reply_any, ..
                                }) => {
                                    if state_any.is_none() {
                                        sys.commit_txn_reusing(&txn, actor_id);
                                    } else {
                                        let committed = std::mem::replace(
                                            &mut *txn.lock(),
                                            funga_stroma_core::WriteTxn::new(actor_id),
                                        );
                                        commit_sync_ok(state_any, committed);
                                    }
                                    if let Some(r) = reply {
                                        match reply_any {
                                            Some(v) => r.answer(Ok(v)),
                                            None => r.answer(Err(CallError::NoReply)),
                                        }
                                    }
                                    if let Some(ow) = env.oneway {
                                        ow.settle_ok();
                                    }
                                    if Arc::strong_count(&txn) == 1 {
                                        txn_keep = Some(txn);
                                    }
                                }
                                Ok(RetOutcome::Err(e)) => {
                                    rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                    let ce = answer_of(e, "actor", &sys);
                                    roll_back_and_tell(&sys, actor_id, &txn, &ce, reply.is_some());
                                    if let Some(r) = reply {
                                        r.answer(Err(ce.clone()));
                                    }
                                    if let Some(ow) = env.oneway {
                                        ow.settle_err(&ce);
                                    }
                                    txn_keep = recycle_txn(txn, actor_id);
                                }
                                Err(e) => {
                                    let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                    rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                    *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                    F::reset(&mut st);
                                    let ce = CallError::Crashed(msg);
                                    roll_back(&txn, actor_id);
                                    if let Some(r) = reply {
                                        r.answer(Err(ce.clone()));
                                    }
                                    if let Some(ow) = env.oneway {
                                        ow.settle_err(&ce);
                                    }
                                    txn_keep = recycle_txn(txn, actor_id);
                                }
                            }
                            drain.after_message().await;
                            continue;
                        }
                        let wait_m = std::pin::pin!(ml.changed());
                        match (Select2 {
                            a: &mut stopw,
                            b: wait_m,
                        })
                        .await
                        {
                            Either::Left(()) => break,
                            Either::Right(()) => {}
                        }
                    }
                }
                NativeTrigger::Event { mut ev, is_batch } => {
                    let mut el = ev.notify.listener_from(0);
                    let mut rbl = ev.rebirth.as_ref().map(|n| n.listener_from(0));
                    let mut missed = 0u64;
                    loop {
                        if ev.try_rebind() {
                            el = ev.notify.listener_from(0);
                        }
                        if F::READS_STATE {
                            if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                                perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                            }
                            let ready = {
                                let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                F::is_ready(&st, &crate::params::NoStaged)
                            };
                            if !ready {
                                let wait_dep = std::future::poll_fn(|cx| {
                                    if let Some(pl) = perm_l.as_mut()
                                        && pl.poll_changed(cx).is_ready()
                                    {
                                        return Poll::Ready(());
                                    }
                                    for l in dls.iter_mut() {
                                        if l.poll_changed(cx).is_ready() {
                                            return Poll::Ready(());
                                        }
                                    }
                                    Poll::Pending
                                });
                                let wait_dep = std::pin::pin!(wait_dep);
                                match (Select2 {
                                    a: &mut stopw,
                                    b: wait_dep,
                                })
                                .await
                                {
                                    Either::Left(()) => break,
                                    Either::Right(()) => continue,
                                }
                            }
                        }
                        if is_batch {
                            let mut batch_any = Vec::new();
                            while let Some(item) = ev.try_recv() {
                                match item {
                                    Err(n) => missed += n,
                                    Ok((a, _)) => batch_any.push(a),
                                }
                            }
                            if !batch_any.is_empty() {
                                let m = std::mem::take(&mut missed);
                                let mut input = RunInput {
                                    msg_bytes: Vec::new(),
                                    msg_any: None,
                                    batch_bytes: Vec::new(),
                                    batch_any,
                                    batch_senders: Vec::new(),
                                    missed: m,
                                    sender_actor: 0,
                                    state_ver: 0,
                                    ask: Ask::default(),
                                    ctx: Ctx {
                                        actor_id,
                                        sys: sys.clone(),
                                        scope: rec2.own_scope,
                                        sender_mod: 0,
                                        sender_mod_name: None,
                                        sender_mod_err: None,
                                        sender_actor: 0,
                                        passed: None,
                                    },
                                };
                                rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                                let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                                    let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                    let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                                    let _tu = funga_stroma_core::turn::enter(&turn);
                                    f.run_sync(&mut st, &mut input, &crate::params::NoStaged)
                                })) {
                                    Ok(RetOutcome::Ok { state_any, .. }) => {
                                        let committed = std::mem::replace(
                                            &mut *txn.lock(),
                                            funga_stroma_core::WriteTxn::new(actor_id),
                                        );
                                        commit_sync_ok(state_any, committed);
                                    }
                                    Ok(RetOutcome::Err(e)) => {
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        let ce = e.into_call_error();
                                        roll_back_and_tell(&sys, actor_id, &txn, &ce, false);
                                        *rec2.health.last_error.lock() = Some(ce.to_string());
                                    }
                                    Err(e) => {
                                        let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                        rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                        *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                        F::reset(&mut st);
                                    }
                                }
                                drain.after_message().await;
                                continue;
                            }
                        } else if let Some(item) = ev.try_recv() {
                            match item {
                                Err(n) => {
                                    missed += n;
                                    continue;
                                }
                                Ok((any, _)) => {
                                    let m = std::mem::take(&mut missed);
                                    let mut input = RunInput {
                                        msg_bytes: Vec::new(),
                                        msg_any: Some(any),
                                        batch_bytes: Vec::new(),
                                        batch_any: Vec::new(),
                                        batch_senders: Vec::new(),
                                        missed: m,
                                        sender_actor: 0,
                                        state_ver: 0,
                                        ask: Ask::default(),
                                        ctx: Ctx {
                                            actor_id,
                                            sys: sys.clone(),
                                            scope: rec2.own_scope,
                                            sender_mod: 0,
                                            sender_mod_name: None,
                                            sender_mod_err: None,
                                            sender_actor: 0,
                                            passed: None,
                                        },
                                    };
                                    rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                                    let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                        let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                        let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                                        let _tu = funga_stroma_core::turn::enter(&turn);
                                        f.run_sync(&mut st, &mut input, &crate::params::NoStaged)
                                    })) {
                                        Ok(RetOutcome::Ok { state_any, .. }) => {
                                            let committed = std::mem::replace(
                                                &mut *txn.lock(),
                                                funga_stroma_core::WriteTxn::new(actor_id),
                                            );
                                            commit_sync_ok(state_any, committed);
                                        }
                                        Ok(RetOutcome::Err(e)) => {
                                            rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                            let ce = e.into_call_error();
                                            roll_back_and_tell(&sys, actor_id, &txn, &ce, false);
                                            *rec2.health.last_error.lock() = Some(ce.to_string());
                                        }
                                        Err(e) => {
                                            let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                            rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                            *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                            F::reset(&mut st);
                                        }
                                    }
                                    drain.after_message().await;
                                    continue;
                                }
                            }
                        }
                        let wait_e = std::future::poll_fn(|cx| {
                            if el.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                            if let Some(rl) = rbl.as_mut()
                                && rl.poll_changed(cx).is_ready()
                            {
                                return Poll::Ready(());
                            }
                            Poll::Pending
                        });
                        let wait_e = std::pin::pin!(wait_e);
                        match (Select2 {
                            a: &mut stopw,
                            b: wait_e,
                        })
                        .await
                        {
                            Either::Left(()) => break,
                            Either::Right(()) => {}
                        }
                    }
                }
                NativeTrigger::None => {}
            }
            drop(st);
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });

        ActorRef {
            id: actor_id,
            pass_node,
        }
    }

    // Spawn async handler (`async fn`, always outside the synchronous pass).
    pub(crate) fn spawn_async<M: 'static, F>(
        &mut self,
        mut f: F,
        wiring: F::Wiring,
        out_slot: <F::Ret as Ret>::OutSlot,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        F: Handler<M>,
        <F::Ret as Ret>::OutSlot: IntoNativeOutSlot,
    {
        let (mut st, metas) = F::init(wiring);
        let mut reg = NativeParamReg::new(self.scope);
        F::register_native(&st, &mut reg);
        let out = out_slot.into_native_out();

        let rec = self.sys.new_actor(std::any::type_name::<F>(), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            self.sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if let Some(reason) = self.validate_optional_bindings(&metas, errors) {
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(reason));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if !reg.errors.is_empty() {
            for (kind, dir, err) in reg.errors {
                errors.push(SetupError::new(
                    kind,
                    err.to_string(),
                    self.fix_with_hint(
                        kind,
                        dir,
                        "ensure all wired handles are live and belong to this runtime",
                    ),
                ));
            }
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted("invalid handle".into()));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if let Some(err) = &out.gone_err {
            errors.push(SetupError::new(
                <F::Ret as Ret>::STATE_KIND,
                err.to_string(),
                "ensure the output state slot is still live and belongs to this runtime",
            ));
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(err.to_string()));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        if let Some(core) = &out.core {
            if let Err(e) = self.sys.claim(core, actor_id) {
                errors.push(SetupError::new(
                    core.label(),
                    e,
                    "a state slot can have only one producer",
                ));
                self.sys.actor_finished(&rec, None);
                self.sys.reclaim_actor(&rec);
                return ActorRef {
                    id: actor_id,
                    pass_node: None,
                };
            }
            core.set_status(Status::Ready);
            rec.produces.lock().push(core.clone());
        }
        if !self.claim_family_writes(&reg.family_writes, actor_id, errors) {
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(
                "duplicate family writer".into(),
            ));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        let trigger = reg.trigger;
        let mut watches = reg.watches;
        let deps = reg.deps;
        if let NativeTrigger::Req { mb } = &trigger {
            if let Err(e) = self.sys.claim(&mb.core, actor_id) {
                errors.push(SetupError::new(mb.core.label(), e, "request slot already served"));
                self.sys.actor_finished(&rec, None);
                self.sys.reclaim_actor(&rec);
                return ActorRef {
                    id: actor_id,
                    pass_node: None,
                };
            }
            mb.core.set_status(Status::Ready);
            rec.produces.lock().push(mb.core.clone());
        }

        let sys = self.sys.clone();
        let rec2 = rec.clone();
        let turn = funga_stroma_core::turn::Turn::new(&sys);
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(&mut *errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut drain = DrainBudget::default();
            let mut stopw = rec2.stop.wait();
            let mut perm_l: Option<Listener> = sys.perm_notify().map(|n| n.listener_from(0));
            let mut dls: Vec<Listener> = deps.iter().map(|d| d.notify.listener_from(0)).collect();
            let commit_async_ok = |state_any: Option<Box<dyn Any + Send + Sync>>,
                                   mut committed: funga_stroma_core::WriteTxn| {
                if let Some(any) = state_any {
                    let arc = (out.to_arc)(any);
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    (out.stage_arc)(&sys, &mut committed, arc);
                }
                if !committed.is_empty() {
                    sys.commit_txn(committed);
                }
            };

            if F::IS_WATCH {
                let mut seen: Vec<u64> = vec![0; watches.len()];
                let mut wls: Vec<Listener> = watches.iter().map(|w| w.notify.listener_from(0)).collect();
                let mut rbls: Vec<Option<Listener>> = watches
                    .iter()
                    .map(|w| w.rebirth.as_ref().map(|n| n.listener_from(0)))
                    .collect();
                loop {
                    if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                        perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                    }
                    for ((w, s), wl) in watches.iter_mut().zip(seen.iter_mut()).zip(wls.iter_mut()) {
                        if w.try_rebind() {
                            *wl = w.notify.listener_from(0);
                            *s = 0;
                        }
                    }
                    let mut cand_seen = seen.clone();
                    let mut any = false;
                    {
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        for (w, s) in watches.iter_mut().zip(cand_seen.iter_mut()) {
                            if let Some(v) = (w.version_fn)()
                                && v != *s
                            {
                                *s = v;
                                any = true;
                            }
                        }
                    }
                    let ready = any && {
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        F::is_ready(&st, &crate::params::NoStaged)
                    };
                    if ready {
                        seen = cand_seen;
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: None,
                            batch_bytes: Vec::new(),
                            batch_any: Vec::new(),
                            batch_senders: Vec::new(),
                            missed: 0,
                            sender_actor: 0,
                            state_ver: 0,
                            ask: Ask::default(),
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: 0,
                                sender_mod_name: None,
                                sender_mod_err: None,
                                sender_actor: 0,
                                passed: None,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                        let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _g = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                            let _tu = funga_stroma_core::turn::enter(&turn);
                            f.call_async(&mut st, &mut input, &crate::params::NoStaged)
                        }))
                        .map_err(|e| funga_stroma_core::func::runner::panic_msg(&e));
                        match built {
                            Err(msg) => {
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                F::reset(&mut st);
                            }
                            Ok(fut) => {
                                let fut =
                                    WithRtCatch::new_actor(sys.clone(), rec2.name.clone(), actor_id, txn.clone(), fut);
                                let fut = TurnBound { turn: &turn, fut };
                                match (Select2 { a: &mut stopw, b: fut }).await {
                                    Either::Left(()) => break,
                                    Either::Right(Ok(RetOutcome::Ok { state_any, .. })) => {
                                        let committed = std::mem::replace(
                                            &mut *txn.lock(),
                                            funga_stroma_core::WriteTxn::new(actor_id),
                                        );
                                        commit_async_ok(state_any, committed);
                                    }
                                    Either::Right(Ok(RetOutcome::Err(e))) => {
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        let ce = e.into_call_error();
                                        roll_back_and_tell(&sys, actor_id, &txn, &ce, false);
                                        *rec2.health.last_error.lock() = Some(ce.to_string());
                                    }
                                    Either::Right(Err(msg)) => {
                                        rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                        *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                        F::reset(&mut st);
                                    }
                                }
                            }
                        }
                        drain.after_message().await;
                        continue;
                    }
                    let wait_any = std::future::poll_fn(|cx| {
                        if let Some(pl) = perm_l.as_mut()
                            && pl.poll_changed(cx).is_ready()
                        {
                            return Poll::Ready(());
                        }
                        for l in wls.iter_mut() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        for l in rbls.iter_mut().flatten() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        for l in dls.iter_mut() {
                            if l.poll_changed(cx).is_ready() {
                                return Poll::Ready(());
                            }
                        }
                        Poll::Pending
                    });
                    let wait_any = std::pin::pin!(wait_any);
                    match (Select2 {
                        a: &mut stopw,
                        b: wait_any,
                    })
                    .await
                    {
                        Either::Left(()) => break,
                        Either::Right(()) => {}
                    }
                }
            } else if let NativeTrigger::Req { mb } = trigger {
                let _seq_guard = StandaloneSeqGuard::new(&mb);
                let mut ml = mb.notify.listener_from(0);
                loop {
                    if F::READS_STATE {
                        if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                            perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                        }
                        let ready = {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            F::is_ready(&st, &crate::params::NoStaged)
                        };
                        if !ready {
                            let wait_dep = std::future::poll_fn(|cx| {
                                if let Some(pl) = perm_l.as_mut()
                                    && pl.poll_changed(cx).is_ready()
                                {
                                    return Poll::Ready(());
                                }
                                for l in dls.iter_mut() {
                                    if l.poll_changed(cx).is_ready() {
                                        return Poll::Ready(());
                                    }
                                }
                                Poll::Pending
                            });
                            let wait_dep = std::pin::pin!(wait_dep);
                            match (Select2 {
                                a: &mut stopw,
                                b: wait_dep,
                            })
                            .await
                            {
                                Either::Left(()) => break,
                                Either::Right(()) => continue,
                            }
                        }
                    }
                    if mb.is_batch {
                        let envs = mb.try_recv_all();
                        if !envs.is_empty() {
                            let (b_mod, b_name, b_err, b_actor) = match sys.resolve_batch_sender(
                                envs.iter()
                                    .map(|e| (e.sender_mod, e.sender_mod_name.clone(), e.sender_actor)),
                            ) {
                                Ok((m_id, m_name, actor)) => (m_id, m_name, None, actor),
                                Err(err) => (0, None, Some(Arc::from(err)), 0),
                            };
                            let mut replies = Vec::with_capacity(envs.len());
                            let mut oneways = Vec::new();
                            let mut batch_any = Vec::with_capacity(envs.len());
                            let mut batch_senders = Vec::with_capacity(envs.len());
                            for e in envs {
                                let smod = e
                                    .sender_mod_name
                                    .clone()
                                    .or_else(|| sys.sender_module_name(e.sender_mod, e.sender_actor).map(Arc::from));
                                batch_senders.push((smod, e.sender_actor));
                                batch_any.push(e.msg_any);
                                if let Some(r) = e.reply {
                                    replies.push(r);
                                }
                                if let Some(ow) = e.oneway {
                                    oneways.push(ow);
                                }
                            }
                            let mut input = RunInput {
                                msg_bytes: Vec::new(),
                                msg_any: None,
                                batch_bytes: Vec::new(),
                                batch_any,
                                batch_senders,
                                missed: 0,
                                sender_actor: b_actor,
                                state_ver: 0,
                                ask: Ask::default(),
                                ctx: Ctx {
                                    actor_id,
                                    sys: sys.clone(),
                                    scope: rec2.own_scope,
                                    sender_mod: b_mod,
                                    sender_mod_name: b_name,
                                    sender_mod_err: b_err,
                                    passed: None,
                                    sender_actor: b_actor,
                                },
                            };
                            rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                            let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                            let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                let _g = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                                let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                                let _tu = funga_stroma_core::turn::enter(&turn);
                                f.call_async(&mut st, &mut input, &crate::params::NoStaged)
                            }))
                            .map_err(|e| funga_stroma_core::func::runner::panic_msg(&e));
                            match built {
                                Err(msg) => {
                                    rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                    *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                    F::reset(&mut st);
                                    let ce = CallError::Crashed(msg);
                                    roll_back(&txn, actor_id);
                                    for r in replies {
                                        r.answer(Err(ce.clone()));
                                    }
                                    for ow in oneways {
                                        ow.settle_err(&ce);
                                    }
                                }
                                Ok(fut) => {
                                    let fut = WithRtCatch::new_actor(
                                        sys.clone(),
                                        rec2.name.clone(),
                                        actor_id,
                                        txn.clone(),
                                        fut,
                                    );
                                    let fut = TurnBound { turn: &turn, fut };
                                    match (Select2 { a: &mut stopw, b: fut }).await {
                                        Either::Left(()) => {
                                            roll_back(&txn, actor_id);
                                            for r in replies {
                                                r.answer(Err(CallError::Stopped));
                                            }
                                            for ow in oneways {
                                                ow.settle_err(&CallError::Stopped);
                                            }
                                            break;
                                        }
                                        Either::Right(Ok(RetOutcome::Ok { state_any, .. })) => {
                                            let committed = std::mem::replace(
                                                &mut *txn.lock(),
                                                funga_stroma_core::WriteTxn::new(actor_id),
                                            );
                                            commit_async_ok(state_any, committed);
                                            for r in replies {
                                                r.answer(Ok(Box::new(())));
                                            }
                                            for ow in oneways {
                                                ow.settle_ok();
                                            }
                                        }
                                        Either::Right(Ok(RetOutcome::Err(e))) => {
                                            rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                            let ce = answer_of(e, "actor", &sys);
                                            roll_back_and_tell(&sys, actor_id, &txn, &ce, oneways.is_empty());
                                            for r in replies {
                                                r.answer(Err(ce.clone()));
                                            }
                                            for ow in oneways {
                                                ow.settle_err(&ce);
                                            }
                                        }
                                        Either::Right(Err(msg)) => {
                                            rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                            *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                            F::reset(&mut st);
                                            let ce = CallError::Crashed(msg);
                                            roll_back(&txn, actor_id);
                                            for r in replies {
                                                r.answer(Err(ce.clone()));
                                            }
                                            for ow in oneways {
                                                ow.settle_err(&ce);
                                            }
                                        }
                                    }
                                }
                            }
                            drain.after_message().await;
                            continue;
                        }
                    } else if let Some(env) = mb.try_recv() {
                        let ask = env.ask(&mb.core);
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: Some(env.msg_any),
                            batch_bytes: Vec::new(),
                            batch_any: Vec::new(),
                            batch_senders: Vec::new(),
                            missed: 0,
                            sender_actor: env.sender_actor,
                            state_ver: 0,
                            ask,
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: env.sender_mod,
                                sender_mod_name: env.sender_mod_name,
                                sender_mod_err: None,
                                passed: env.passed,
                                sender_actor: env.sender_actor,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        // Before `txn`, so that it is dropped after it: also a sender that hears nothing but the end finds the places free.
                        let mut reply = env.reply;
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                        let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _g = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                            let _tu = funga_stroma_core::turn::enter(&turn);
                            f.call_async(&mut st, &mut input, &crate::params::NoStaged)
                        }))
                        .map_err(|e| funga_stroma_core::func::runner::panic_msg(&e));
                        match built {
                            Err(msg) => {
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                F::reset(&mut st);
                                let ce = CallError::Crashed(msg);
                                roll_back(&txn, actor_id);
                                if let Some(r) = reply {
                                    r.answer(Err(ce.clone()));
                                }
                                if let Some(ow) = env.oneway {
                                    ow.settle_err(&ce);
                                }
                            }
                            Ok(fut) => {
                                let fut =
                                    WithRtCatch::new_actor(sys.clone(), rec2.name.clone(), actor_id, txn.clone(), fut);
                                let fut = TurnBound { turn: &turn, fut };
                                let mut ended = (Select2 { a: &mut stopw, b: fut }).await;
                                #[cfg(feature = "faults")]
                                if matches!(&ended, Either::Right(Ok(RetOutcome::Ok { .. })))
                                    && let Err(e) = before_commit(&sys, &mb.core.kind, &mut stopw).await
                                {
                                    ended = match e {
                                        CallError::Crashed(msg) => Either::Right(Err(msg)),
                                        other => Either::Right(Ok(RetOutcome::Err(HandlerErr::Call(other)))),
                                    };
                                }
                                if let Either::Right(Ok(done)) = &mut ended
                                    && let RetOutcome::Ok { reply_any: Some(v), .. } = &*done
                                {
                                    match hand_over(&**v, reply.take(), &mb.core, &input.ctx) {
                                        Ok(r) => reply = r,
                                        Err((why, r)) => {
                                            reply = r;
                                            *done = RetOutcome::Err(HandlerErr::Call(why));
                                        }
                                    }
                                }
                                match ended {
                                    Either::Left(()) => {
                                        // Stop-before-reclaim: fut is dropped immediately and caller receives Stopped.
                                        roll_back(&txn, actor_id);
                                        if let Some(r) = reply {
                                            r.answer(Err(stopped_answer(&input.ctx)));
                                        }
                                        if let Some(ow) = env.oneway {
                                            ow.settle_err(&CallError::Stopped);
                                        }
                                        break;
                                    }
                                    Either::Right(Ok(RetOutcome::Ok {
                                        state_any, reply_any, ..
                                    })) => {
                                        let committed = std::mem::replace(
                                            &mut *txn.lock(),
                                            funga_stroma_core::WriteTxn::new(actor_id),
                                        );
                                        commit_async_ok(state_any, committed);
                                        if let Some(r) = reply {
                                            match reply_any {
                                                Some(v) => r.answer(Ok(v)),
                                                None => r.answer(Err(CallError::NoReply)),
                                            }
                                        }
                                        if let Some(ow) = env.oneway {
                                            ow.settle_ok();
                                        }
                                    }
                                    Either::Right(Ok(RetOutcome::Err(e))) => {
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        let ce = answer_of(e, "actor", &sys);
                                        roll_back_and_tell(&sys, actor_id, &txn, &ce, reply.is_some());
                                        if let Some(r) = reply {
                                            r.answer(Err(ce.clone()));
                                        }
                                        if let Some(ow) = env.oneway {
                                            ow.settle_err(&ce);
                                        }
                                    }
                                    Either::Right(Err(msg)) => {
                                        rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                        *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                        F::reset(&mut st);
                                        let ce = CallError::Crashed(msg);
                                        roll_back(&txn, actor_id);
                                        if let Some(r) = reply {
                                            r.answer(Err(ce.clone()));
                                        }
                                        if let Some(ow) = env.oneway {
                                            ow.settle_err(&ce);
                                        }
                                    }
                                }
                            }
                        }
                        drain.after_message().await;
                        continue;
                    }
                    let wait_m = std::pin::pin!(ml.changed());
                    match (Select2 {
                        a: &mut stopw,
                        b: wait_m,
                    })
                    .await
                    {
                        Either::Left(()) => break,
                        Either::Right(()) => {}
                    }
                }
            } else if let NativeTrigger::Event { mut ev, is_batch } = trigger {
                let mut el = ev.notify.listener_from(0);
                let mut rbl = ev.rebirth.as_ref().map(|n| n.listener_from(0));
                let mut missed = 0u64;
                loop {
                    if ev.try_rebind() {
                        el = ev.notify.listener_from(0);
                    }
                    if F::READS_STATE {
                        if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                            perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                        }
                        let ready = {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            F::is_ready(&st, &crate::params::NoStaged)
                        };
                        if !ready {
                            let wait_dep = std::future::poll_fn(|cx| {
                                if let Some(pl) = perm_l.as_mut()
                                    && pl.poll_changed(cx).is_ready()
                                {
                                    return Poll::Ready(());
                                }
                                for l in dls.iter_mut() {
                                    if l.poll_changed(cx).is_ready() {
                                        return Poll::Ready(());
                                    }
                                }
                                Poll::Pending
                            });
                            let wait_dep = std::pin::pin!(wait_dep);
                            match (Select2 {
                                a: &mut stopw,
                                b: wait_dep,
                            })
                            .await
                            {
                                Either::Left(()) => break,
                                Either::Right(()) => continue,
                            }
                        }
                    }
                    let next_input: Option<RunInput> = if is_batch {
                        let mut batch_any = Vec::new();
                        while let Some(item) = ev.try_recv() {
                            match item {
                                Err(n) => missed += n,
                                Ok((a, _)) => batch_any.push(a),
                            }
                        }
                        if batch_any.is_empty() {
                            None
                        } else {
                            let m = std::mem::take(&mut missed);
                            Some(RunInput {
                                msg_bytes: Vec::new(),
                                msg_any: None,
                                batch_bytes: Vec::new(),
                                batch_any,
                                batch_senders: Vec::new(),
                                missed: m,
                                sender_actor: 0,
                                state_ver: 0,
                                ask: Ask::default(),
                                ctx: Ctx {
                                    actor_id,
                                    sys: sys.clone(),
                                    scope: rec2.own_scope,
                                    sender_mod: 0,
                                    sender_mod_name: None,
                                    sender_mod_err: None,
                                    sender_actor: 0,
                                    passed: None,
                                },
                            })
                        }
                    } else if let Some(item) = ev.try_recv() {
                        match item {
                            Err(n) => {
                                missed += n;
                                continue;
                            }
                            Ok((any, _)) => {
                                let m = std::mem::take(&mut missed);
                                Some(RunInput {
                                    msg_bytes: Vec::new(),
                                    msg_any: Some(any),
                                    batch_bytes: Vec::new(),
                                    batch_any: Vec::new(),
                                    batch_senders: Vec::new(),
                                    missed: m,
                                    sender_actor: 0,
                                    state_ver: 0,
                                    ask: Ask::default(),
                                    ctx: Ctx {
                                        actor_id,
                                        sys: sys.clone(),
                                        scope: rec2.own_scope,
                                        sender_mod: 0,
                                        sender_mod_name: None,
                                        sender_mod_err: None,
                                        sender_actor: 0,
                                        passed: None,
                                    },
                                })
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(mut input) = next_input {
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(actor_id)));
                        let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _g = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), txn.clone());
                            let _tu = funga_stroma_core::turn::enter(&turn);
                            f.call_async(&mut st, &mut input, &crate::params::NoStaged)
                        }))
                        .map_err(|e| funga_stroma_core::func::runner::panic_msg(&e));
                        match built {
                            Err(msg) => {
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                F::reset(&mut st);
                            }
                            Ok(fut) => {
                                let fut =
                                    WithRtCatch::new_actor(sys.clone(), rec2.name.clone(), actor_id, txn.clone(), fut);
                                let fut = TurnBound { turn: &turn, fut };
                                match (Select2 { a: &mut stopw, b: fut }).await {
                                    Either::Left(()) => break,
                                    Either::Right(Ok(RetOutcome::Ok { state_any, .. })) => {
                                        let committed = std::mem::replace(
                                            &mut *txn.lock(),
                                            funga_stroma_core::WriteTxn::new(actor_id),
                                        );
                                        commit_async_ok(state_any, committed);
                                    }
                                    Either::Right(Ok(RetOutcome::Err(e))) => {
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        let ce = e.into_call_error();
                                        roll_back_and_tell(&sys, actor_id, &txn, &ce, false);
                                        *rec2.health.last_error.lock() = Some(ce.to_string());
                                    }
                                    Either::Right(Err(msg)) => {
                                        rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                        *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                        F::reset(&mut st);
                                    }
                                }
                            }
                        }
                        drain.after_message().await;
                        continue;
                    }
                    let wait_e = std::future::poll_fn(|cx| {
                        if el.poll_changed(cx).is_ready() {
                            return Poll::Ready(());
                        }
                        if let Some(rl) = rbl.as_mut()
                            && rl.poll_changed(cx).is_ready()
                        {
                            return Poll::Ready(());
                        }
                        Poll::Pending
                    });
                    let wait_e = std::pin::pin!(wait_e);
                    match (Select2 {
                        a: &mut stopw,
                        b: wait_e,
                    })
                    .await
                    {
                        Either::Left(()) => break,
                        Either::Right(()) => {}
                    }
                }
            }
            drop(st);
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });

        ActorRef {
            id: actor_id,
            pass_node: None,
        }
    }

    pub(crate) fn every<M>(&mut self, period: Duration, target: To<M>, msg: M, errors: &mut Vec<SetupError>) -> ActorRef
    where
        M: RequestKind + Codec + Clone + Send + Sync + 'static,
        M::Reply: Codec,
    {
        if let Err(e) = self.sys.check_current_service("core/Now@1") {
            errors.push(SetupError::new(
                "core/Now@1",
                e.to_string(),
                "grant `core/Now@1` before scheduling periodic timers via `Setup::every`",
            ));
            return ActorRef { id: 0, pass_node: None };
        }
        let sys = self.sys.clone();
        let rec = sys.new_actor(&format!("every<{}>({}ms)", M::NAME, period.as_millis()), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }
        let rec2 = rec.clone();
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut stopw = rec2.stop.wait();
            loop {
                if rec2.stop.is_set() {
                    break;
                }
                let tick = sys.rt.sleep_periodic(period);
                match (Select2 { a: &mut stopw, b: tick }).await {
                    Either::Left(()) => break,
                    Either::Right(()) => {}
                }
                if rec2.stop.is_set() {
                    break;
                }
                let sent = {
                    let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                    let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                    let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                    target.try_send(msg.clone())
                };
                match sent {
                    Ok(()) | Err(CallError::Full | CallError::DroppedOldest | CallError::Superseded) => {}
                    Err(_) => break,
                }
            }
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });
        ActorRef {
            id: actor_id,
            pass_node: None,
        }
    }

    pub(crate) fn after<M>(&mut self, delay: Duration, target: To<M>, msg: M) -> Result<ActorRef, SetupError>
    where
        M: RequestKind + Codec + Send + Sync + 'static,
        M::Reply: Codec,
    {
        self.sys.check_current_service("core/Now@1").map_err(|e| {
            SetupError::new(
                "core/Now@1",
                e.to_string(),
                "grant `core/Now@1` before scheduling delayed sends via `Setup::after`",
            )
        })?;
        let (target_sys, _core) = funga_stroma_core::system::resolve_follow_handle(target.id).map_err(|e| {
            SetupError::new(
                M::NAME,
                e.to_string(),
                "pass a live `To<M>` handle belonging to this runtime to `Setup::after`",
            )
        })?;
        if target_sys.sys_key() != self.sys.sys_key() {
            return Err(SetupError::new(
                M::NAME,
                "target handle belongs to a different runtime",
                "pass a `To<M>` handle created in or imported into this runtime to `Setup::after`",
            ));
        }
        try_spawn_after_actor(self.sys.clone(), self.scope, delay, target, msg, &self.start_gate).map_err(|e| {
            SetupError::new(
                M::NAME,
                e.to_string(),
                "ensure the setup scope is still active when calling `Setup::after`",
            )
        })
    }

    // Spawn handler group (host-owned state, single serialized order over messages & events, group-scoped Local).
    pub(crate) fn spawn_group<S: StateKind + Codec>(
        &mut self,
        slot: StateSlot<S>,
        members: Vec<ErasedGroupMember<GroupState<S>, bool>>,
        extra_send_targets: Vec<(u64, u32)>,
        group_local_reset: Option<Box<dyn Fn() + Send + Sync>>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        let rec = self.sys.new_actor(&format!("group<{}>", S::NAME), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            self.sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        let state_out = slot.into_native_out();
        if let Some(e) = &state_out.gone_err {
            let msg = e.to_string();
            errors.push(SetupError::new(
                S::NAME,
                msg.clone(),
                "ensure the state slot is still live and belongs to this runtime when registering its handler group",
            ));
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(msg));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }
        let (_, state_res) = match slot.resolve_any() {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                errors.push(SetupError::new(
                    S::NAME,
                    msg.clone(),
                    "ensure the state slot is still live when registering its handler group",
                ));
                rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(msg));
                self.sys.actor_finished(&rec, None);
                self.sys.reclaim_actor(&rec);
                return ActorRef {
                    id: actor_id,
                    pass_node: None,
                };
            }
        };
        let state_core = state_res.core().clone();
        if let Err(e) = self.sys.claim(&state_core, actor_id) {
            errors.push(SetupError::new(
                state_core.label(),
                e.clone(),
                "a state slot can be owned by only one handler group",
            ));
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(e));
            self.sys.actor_finished(&rec, None);
            self.sys.reclaim_actor(&rec);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }
        let has_staged_init = funga_stroma_core::seam::current_txn(self.sys.sys_key())
            .is_some_and(|t| t.lock().has_staged_state(state_core.id));
        let initially_ready = state_res.meta().is_some() || has_staged_init;
        state_core.set_status(if initially_ready {
            Status::Ready
        } else {
            Status::Starting
        });
        rec.produces.lock().push(state_core.clone());

        let pass_node = if self.pass_mode == PassMode::Enabled {
            let nid = self.pass.alloc_node_id();
            self.pass.register_producer_only(nid, state_core.id);
            self.pass_nodes.push(nid);
            Some(nid)
        } else {
            None
        };

        let host = SingleGroupHost {
            state_out,
            state_res,
            state_core,
        };
        self.spawn_group_common(
            rec,
            host,
            initially_ready,
            pass_node,
            members,
            extra_send_targets,
            group_local_reset,
            errors,
        )
    }

    // Spawn two-state handler group (`s.group((a, b))`).
    pub(crate) fn spawn_pair_group<A: StateKind + Codec, B: StateKind + Codec>(
        &mut self,
        (slot_a, slot_b): (StateSlot<A>, StateSlot<B>),
        members: Vec<ErasedGroupMember<PairGroupState<A, B>, (bool, bool)>>,
        extra_send_targets: Vec<(u64, u32)>,
        group_local_reset: Option<Box<dyn Fn() + Send + Sync>>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        let rec = self
            .sys
            .new_actor(&format!("group<{}, {}>", A::NAME, B::NAME), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            self.sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }

        let fail_pair = |this: &Self, errors: &mut Vec<SetupError>, kind: String, msg: String, fix: &str| {
            errors.push(SetupError::new(kind, msg.clone(), fix));
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(msg));
            this.sys.actor_finished(&rec, None);
            this.sys.reclaim_actor(&rec);
            ActorRef {
                id: actor_id,
                pass_node: None,
            }
        };

        let out_a = slot_a.into_native_out();
        if let Some(e) = &out_a.gone_err {
            return fail_pair(
                self,
                errors,
                A::NAME.into(),
                e.to_string(),
                "ensure the state slot is still live and belongs to this runtime when registering its handler group",
            );
        }
        let out_b = slot_b.into_native_out();
        if let Some(e) = &out_b.gone_err {
            return fail_pair(
                self,
                errors,
                B::NAME.into(),
                e.to_string(),
                "ensure the state slot is still live and belongs to this runtime when registering its handler group",
            );
        }
        let (_, res_a) = match slot_a.resolve_any() {
            Ok(v) => v,
            Err(e) => {
                return fail_pair(
                    self,
                    errors,
                    A::NAME.into(),
                    e.to_string(),
                    "ensure the state slot is still live when registering its handler group",
                );
            }
        };
        let (_, res_b) = match slot_b.resolve_any() {
            Ok(v) => v,
            Err(e) => {
                return fail_pair(
                    self,
                    errors,
                    B::NAME.into(),
                    e.to_string(),
                    "ensure the state slot is still live when registering its handler group",
                );
            }
        };
        let core_a = res_a.core().clone();
        let core_b = res_b.core().clone();
        if core_a.id == core_b.id {
            return fail_pair(
                self,
                errors,
                core_a.label(),
                "a group cannot own the same state slot twice".into(),
                "pass two distinct state slots to `s.group((a, b))`, or use `s.group(a)` for one state",
            );
        }
        if let Err(e) = self.sys.claim(&core_a, actor_id) {
            return fail_pair(
                self,
                errors,
                core_a.label(),
                e,
                "a state slot can be owned by only one handler group",
            );
        }
        if let Err(e) = self.sys.claim(&core_b, actor_id) {
            self.sys.release(&core_a, actor_id);
            return fail_pair(
                self,
                errors,
                core_b.label(),
                e,
                "a state slot can be owned by only one handler group",
            );
        }
        let cur_txn = funga_stroma_core::seam::current_txn(self.sys.sys_key());
        let a_ready = res_a.meta().is_some()
            || cur_txn
                .as_ref()
                .is_some_and(|t| t.lock().has_staged_state(core_a.id));
        let b_ready = res_b.meta().is_some()
            || cur_txn
                .as_ref()
                .is_some_and(|t| t.lock().has_staged_state(core_b.id));
        let initially_ready = a_ready && b_ready;
        core_a.set_status(if a_ready { Status::Ready } else { Status::Starting });
        core_b.set_status(if b_ready { Status::Ready } else { Status::Starting });
        {
            let mut prod = rec.produces.lock();
            prod.push(core_a.clone());
            prod.push(core_b.clone());
        }

        let pass_node = if self.pass_mode == PassMode::Enabled {
            let nid = self.pass.alloc_node_id();
            self.pass.register_producer_only_pair(nid, core_a.id, core_b.id);
            self.pass_nodes.push(nid);
            Some(nid)
        } else {
            None
        };

        let host = PairGroupHost {
            out_a,
            res_a,
            core_a,
            out_b,
            res_b,
            core_b,
        };
        self.spawn_group_common(
            rec,
            host,
            initially_ready,
            pass_node,
            members,
            extra_send_targets,
            group_local_reset,
            errors,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_group_common<H: NativeGroupHost + Sync>(
        &mut self,
        rec: Arc<funga_stroma_core::system::ActorRec>,
        host: H,
        initially_ready: bool,
        pass_node: Option<u64>,
        mut members: Vec<ErasedGroupMember<H::Working, H::Looks>>,
        _extra_send_targets: Vec<(u64, u32)>,
        group_local_reset: Option<Box<dyn Fn() + Send + Sync>>,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        let actor_id = rec.id;
        let abort_group = |this: &mut Self, rec: &Arc<funga_stroma_core::system::ActorRec>, msg: String| {
            let produced: Vec<Arc<SlotCore>> = std::mem::take(&mut *rec.produces.lock());
            for c in produced {
                this.sys.release(&c, actor_id);
            }
            if let Some(nid) = pass_node {
                this.pass.remove_node(nid);
                this.pass_nodes.retain(|&id| id != nid);
            }
            rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted(msg));
            this.sys.actor_finished(rec, None);
            this.sys.reclaim_actor(rec);
            ActorRef {
                id: actor_id,
                pass_node: None,
            }
        };

        // Per-handler `Local<T>` on a group handler is a SetupError;
        // declare shared group-local state once via `.local_default::<L>()` / `.local_with(f)`.
        for m in &members {
            if !m.declines_on.is_empty() && m.native_mb.as_ref().is_some_and(|mb| mb.decline.is_none()) {
                errors.push(SetupError::new(
                    m.kind,
                    "a moved message cannot be copied for decline",
                    "use a wire message or handle Full explicitly",
                ));
            }
            if m.extra_metas.iter().any(|meta| matches!(meta, ParamMeta::Local)) {
                let msg = format!("per-handler `Local<T>` is not allowed on group handler `{}`", m.kind);
                errors.push(SetupError::new(
                    m.kind,
                    msg.clone(),
                    "declare shared group-local state once on the group via `s.group(state).local_default::<L>()` or `.local_with(f)` and take `Local<L>` as the 3rd handler parameter",
                ));
                return abort_group(self, &rec, msg);
            }
            if m.is_state && !m.is_optional && self.is_optional_slot_need(m.kind, m.msg_slot_id) {
                let msg = format!(
                    "required `Watch<{}>` cannot bind to optional need `{}` in handler group",
                    m.kind, m.kind
                );
                errors.push(SetupError::new(
                    m.kind,
                    msg.clone(),
                    "use `OptWatch<S>` as the group handler parameter for optional state needs",
                ));
                return abort_group(self, &rec, msg);
            }
            if m.window_id != 0 && !m.is_optional && self.is_optional_family_need(m.kind, m.msg_slot_id) {
                let msg = format!(
                    "required `Window<{}>` cannot bind to optional family need `{}` in handler group",
                    m.kind, m.kind
                );
                errors.push(SetupError::new(
                    m.kind,
                    msg.clone(),
                    "use `OptWindow<S>` as the group handler parameter for optional family needs",
                ));
                return abort_group(self, &rec, msg);
            }
            if let Some(reason) = self.validate_optional_bindings(&m.extra_metas, errors) {
                return abort_group(self, &rec, reason);
            }
        }

        // Share the runtime's monotonic ordering sequence across group events and messages.
        let group_seq = self.sys.ledger.shared_order_seq();
        for m in &members {
            let mut mreg = NativeParamReg::new(self.scope);
            (m.native_reg)(&mut mreg);
            if !mreg.errors.is_empty() {
                for (kind, dir, err) in mreg.errors {
                    errors.push(SetupError::new(
                        kind,
                        err.to_string(),
                        self.fix_with_hint(
                            kind,
                            dir,
                            "ensure all wired handles in group members belong to this runtime",
                        ),
                    ));
                }
                return abort_group(self, &rec, "invalid handle".into());
            }
            if !self.claim_family_writes(&mreg.family_writes, actor_id, errors) {
                return abort_group(self, &rec, "duplicate family writer".into());
            }
            let Some(mb) = m.native_mb.as_ref() else {
                let (what, dir) = if m.is_state {
                    ("state", "read")
                } else if m.is_event {
                    ("event", "subscribe")
                } else {
                    ("message", "serve")
                };
                let msg = format!("{what} slot `{}` is stale or belongs to another runtime", m.kind);
                errors.push(SetupError::new(
                    m.kind,
                    msg.clone(),
                    self.fix_with_hint(
                        m.kind,
                        dir,
                        "ensure the slot is still live when registering its handler group",
                    ),
                ));
                return abort_group(self, &rec, msg);
            };
            mb.attach_order_seq(group_seq.clone());
            if !m.is_event && !m.is_state && m.window_id == 0 && m.pattern_id == 0 {
                if let Err(e) = self.sys.claim(&mb.core, actor_id) {
                    errors.push(SetupError::new(
                        mb.core.label(),
                        e.clone(),
                        "a message slot can only be handled by one group member",
                    ));
                    return abort_group(self, &rec, e);
                }
                mb.core.set_status(if initially_ready {
                    Status::Ready
                } else {
                    Status::Starting
                });
                rec.produces.lock().push(mb.core.clone());
            }
        }

        let sys = self.sys.clone();
        let rec2 = rec.clone();
        let pass = if self.pass_mode == PassMode::Enabled {
            Some(self.pass.clone())
        } else {
            None
        };

        let turn = funga_stroma_core::turn::Turn::new(&sys);
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(&mut *errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut drain = DrainBudget::default();
            let mut stopw = rec2.stop.wait();
            if !host.wait_ready(&mut stopw).await {
                rec2.running.store(false, Ordering::SeqCst);
                sys.actor_finished(&rec2, None);
                return;
            }
            host.set_ready();
            for m in &members {
                if !m.is_event
                    && !m.is_state
                    && m.window_id == 0
                    && m.pattern_id == 0
                    && let Some(mb) = m.native_mb.as_ref()
                {
                    mb.core.set_status(Status::Ready);
                }
            }
            let mut mls: Vec<Listener> = members
                .iter()
                .filter_map(|m| m.native_mb.as_ref().map(|mb| mb.notify.listener_from(0)))
                .collect();
            let mut extra_mls: Vec<Listener> = members
                .iter()
                .filter_map(|m| {
                    m.native_mb
                        .as_ref()
                        .and_then(|mb| mb.extra_notify.as_ref().map(|n| n.listener_from(0)))
                })
                .collect();
            let mut rbls: Vec<Option<Listener>> = members
                .iter()
                .map(|m| {
                    m.native_mb
                        .as_ref()
                        .and_then(|mb| mb.rebirth.as_ref().map(|n| n.listener_from(0)))
                })
                .collect();
            let mut perm_l: Option<Listener> = sys.perm_notify().map(|n| n.listener_from(0));

            let commit_group_txn = |new_state: Option<H::Working>,
                                    should_pub: bool,
                                    looks: H::Looks,
                                    committed: funga_stroma_core::WriteTxn| {
                host.commit(&sys, actor_id, pass.as_ref(), new_state, should_pub, looks, committed);
            };
            // Handler decline: members whose head input was declined, each waiting
            // for room in its target. Empty unless something declined: then nothing below costs.
            let mut parked: Vec<ParkedInput> = Vec::new();
            let run_cx = GroupRunCx {
                sys: &sys,
                rec: &rec2,
                actor_id,
                turn: &turn,
                commit: &commit_group_txn,
                local_reset: group_local_reset.as_deref(),
            };

            loop {
                if perm_l.is_none() && sys.has_gated_scopes.load(Ordering::Relaxed) {
                    perm_l = sys.perm_notify().map(|n| n.listener_from(0));
                }
                // Rebirth rebinding for event and state members in the group.
                for (m, ml) in members.iter_mut().zip(mls.iter_mut()) {
                    if (m.is_event || m.is_state)
                        && let Some(mb) = m.native_mb.as_mut()
                        && mb.try_rebind()
                    {
                        *ml = mb.notify.listener_from(0);
                    }
                }

                // Handler decline: offer a parked input again once its target has room for
                // it, or refuses every send (removed, failed), or its input is gone (drained).
                // Then mark what may not run yet: a parked member, and a message from the same
                // sender as an earlier parked input (one sender's order holds across kinds).
                let mut skip: Vec<usize> = Vec::new();
                if !parked.is_empty() {
                    // In order: an input parked behind an earlier one on the same target waits
                    // for that one, not for room (else it would be offered, decline at once
                    // behind it, and spin while the earlier one waits for more room).
                    parked.sort_by_key(|p| p.seq);
                    let mut waiting_on: Vec<u64> = Vec::new();
                    parked.retain(|p| {
                        let head = members
                            .get(p.idx)
                            .and_then(|m| m.native_mb.as_ref())
                            .and_then(|mb| mb.peek_seq());
                        let still = head == Some(p.seq)
                            && (waiting_on.contains(&p.target)
                                || matches!(p.room.room_for(actor_id, p.need), Ok(false)));
                        if still {
                            waiting_on.push(p.target);
                        } else {
                            sys.decline_reoffers.fetch_add(1, Ordering::Relaxed);
                        }
                        still
                    });
                    for (i, m) in members.iter().enumerate() {
                        let blocked = parked.iter().any(|p| p.idx == i)
                            || m.native_mb
                                .as_ref()
                                .and_then(|mb| mb.peek_from())
                                .is_some_and(|(seq, md, ac)| parked.iter().any(|p| p.seq < seq && p.from == (md, ac)));
                        if blocked {
                            skip.push(i);
                        }
                    }
                }

                // Strict cross-type arrival order across messages, events, and state triggers:
                // pick the non-empty member with the lowest `peek_seq()`.
                let mut best: Option<(usize, u64)> = None;
                for (i, m) in members.iter().enumerate() {
                    if let Some(mb) = m.native_mb.as_ref()
                        && let Some(seq) = mb.peek_seq()
                        && !skip.contains(&i)
                    {
                        let ready = {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                            (m.is_ready)(&crate::params::NoStaged)
                        };
                        if ready && best.map(|(_, bseq)| seq < bseq).unwrap_or(true) {
                            best = Some((i, seq));
                        }
                    }
                }

                if let Some((idx, best_seq)) = best {
                    // The handler's own copy of the last committed value: nobody sees what it does to it before its commit, and if
                    // it fails nobody ever does.
                    // One that only looks gets that value itself, if the slot can hand it out.
                    let Some(looks_only) = members.get(idx).map(|m| m.looks_only) else {
                        continue;
                    };
                    let Some(cur_state) = host.load(looks_only) else { break };

                    // A state member's newest value may have been written after the peek
                    // above. Deliver it only if no other ready member holds an input that
                    // arrived before the order number it is delivered with; otherwise pick again.
                    let pre_state_env = match members.get(idx) {
                        Some(sm) if sm.is_state && !sm.is_batch => {
                            let Some(smb) = sm.native_mb.as_ref() else { continue };
                            let allow = |seq: u64| {
                                !members.iter().enumerate().any(|(j, o)| {
                                    j != idx
                                        && !skip.contains(&j)
                                        && o.native_mb
                                            .as_ref()
                                            .and_then(ErasedGroupMailbox::peek_seq)
                                            .is_some_and(|os| os < seq)
                                        && {
                                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                                            let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                                            (o.is_ready)(&crate::params::NoStaged)
                                        }
                                })
                            };
                            match smb.try_recv_raw_if(&allow) {
                                Some(raw) => Some(raw),
                                None => continue,
                            }
                        }
                        _ => None,
                    };
                    let Some(m) = members.get_mut(idx) else { continue };
                    let Some(mb) = m.native_mb.as_ref() else { continue };

                    // Handler decline: a handler that may decline runs on a copy of
                    // its input; the input stays first in its queue until the outcome is known.
                    if !m.declines_on.is_empty()
                        && pre_state_env.is_none()
                        && let Some(pk) = mb.start_copy(best_seq)
                    {
                        let cur_seq = pk.seq;
                        let pk_from = (pk.sender_mod, pk.sender_actor);
                        let pk_has_reply = pk.has_reply;
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: Some(pk.msg_any),
                            batch_bytes: Vec::new(),
                            batch_any: Vec::new(),
                            batch_senders: Vec::new(),
                            missed: 0,
                            sender_actor: pk.sender_actor,
                            state_ver: 0,
                            ask: Ask {
                                slot: mb.core.id,
                                watch: pk.watch,
                                passed: pk.passed.clone(),
                            },
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: pk.sender_mod,
                                sender_mod_name: pk.sender_mod_name,
                                sender_mod_err: None,
                                passed: pk.passed,
                                sender_actor: pk.sender_actor,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new_group(actor_id)));
                        set_declined_targets(&txn, &parked, cur_seq);
                        // The input is claimed just before the commit: a drain that took it while
                        // the handler ran has answered its sender, and nothing is committed.
                        let mut taken: Option<NativeEnvelope<'_>> = None;
                        let done = {
                            let mut claim = || {
                                taken = mb.take_if(cur_seq);
                                taken.as_mut().map(|e| e.reply.take())
                            };
                            run_once(
                                MemberRun {
                                    kind: m.kind,
                                    slot: &mb.core,
                                    is_async: m.is_async,
                                    looks_only: m.looks_only,
                                    run: &mut m.run,
                                    run_async: &mut m.run_async,
                                    reset: &mut m.reset,
                                },
                                cur_state,
                                &mut input,
                                &txn,
                                &run_cx,
                                &mut stopw,
                                true,
                                &mut claim,
                            )
                            .await
                        };
                        // Rolled back now: what the handler staged (its places in targets
                        // included) is released before its room is judged. Which targets were full is told below.
                        for target in roll_back(&txn, actor_id) {
                            txn.lock().note_answered_full(&target);
                        }
                        let stop = matches!(done, RunAnswer::Stopped);
                        let mut reply = None;
                        let answer: Result<Box<dyn Any + Send>, CallError> = match done {
                            RunAnswer::Declined(d) if d.handing && !m.declines_on.contains(&d.target) => {
                                rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                Err(CallError::Full)
                            }
                            RunAnswer::Declined(d) => {
                                let served = mb.core.id;
                                match decline_refusal(&d, m.kind, &m.declines_on, served, pk_has_reply, pk_from.1, &sys)
                                {
                                    None => {
                                        // Parked, it is not started any more: if its limit has ended it goes now,
                                        // and the next look finds the group parked on nothing.
                                        mb.give_back(cur_seq);
                                        // Count as a waiter before the next room check, so no
                                        // freed place is missed between the two.
                                        // (`decline_refusal` registered it in the parked
                                        // registry, atomically with its cycle check.)
                                        let listener = d.room.space_listener();
                                        d.room.add_space_waiter();
                                        sys.declines.fetch_add(1, Ordering::Relaxed);
                                        parked.push(ParkedInput {
                                            idx,
                                            seq: cur_seq,
                                            from: pk_from,
                                            target: d.target,
                                            need: d.need,
                                            served,
                                            room: d.room,
                                            listener,
                                            sys: sys.clone(),
                                        });
                                        drain.after_message().await;
                                        continue;
                                    }
                                    Some(why) => {
                                        sys.record_decline_refused(why);
                                        rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                        Err(CallError::Full)
                                    }
                                }
                            }
                            RunAnswer::Ok(reply_any, r) => {
                                reply = r;
                                Ok(reply_any)
                            }
                            RunAnswer::Err(ce) => Err(ce),
                            RunAnswer::Stopped => Err(stopped_answer(&input.ctx)),
                            RunAnswer::Lost => {
                                drain.after_message().await;
                                continue;
                            }
                        };
                        // Settle the input the handler ran on: claimed before the commit, or
                        // taken now; if a drain took it meanwhile, its sender has its answer.
                        if let Some(env) = taken.take().or_else(|| mb.take_if(cur_seq)) {
                            match answer {
                                Ok(reply_any) => {
                                    if let Some(r) = reply {
                                        r.answer(Ok(reply_any));
                                    }
                                    if let Some(ow) = env.oneway {
                                        ow.settle_ok();
                                    }
                                }
                                Err(ce) => {
                                    roll_back_and_tell(&sys, actor_id, &txn, &ce, env.reply.is_some());
                                    if let Some(r) = env.reply {
                                        r.answer(Err(ce.clone()));
                                    }
                                    if let Some(ow) = env.oneway {
                                        ow.settle_err(&ce);
                                    }
                                }
                            }
                        }
                        if stop {
                            break;
                        }
                        drain.after_message().await;
                        continue;
                    }

                    if m.is_batch {
                        let envs = mb.try_recv_all();
                        if envs.is_empty() {
                            continue;
                        }
                        let (b_mod, b_name, b_err, b_actor) = match sys.resolve_batch_sender(
                            envs.iter()
                                .map(|e| (e.sender_mod, e.sender_mod_name.clone(), e.sender_actor)),
                        ) {
                            Ok((m_id, m_name, actor)) => (m_id, m_name, None, actor),
                            Err(err) => (0, None, Some(Arc::from(err)), 0),
                        };
                        let total_missed: u64 = envs.iter().map(|e| e.missed).sum();
                        let mut replies = Vec::with_capacity(envs.len());
                        let mut oneways = Vec::new();
                        let mut batch_any = Vec::with_capacity(envs.len());
                        let mut batch_senders = Vec::with_capacity(envs.len());
                        for e in envs {
                            if !m.is_event {
                                let smod = e
                                    .sender_mod_name
                                    .clone()
                                    .or_else(|| sys.sender_module_name(e.sender_mod, e.sender_actor).map(Arc::from));
                                batch_senders.push((smod, e.sender_actor));
                            }
                            batch_any.push(e.msg_any);
                            if let Some(r) = e.reply {
                                replies.push(r);
                            }
                            if let Some(ow) = e.oneway {
                                oneways.push(ow);
                            }
                        }
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: None,
                            batch_bytes: Vec::new(),
                            batch_any,
                            batch_senders,
                            missed: total_missed,
                            sender_actor: b_actor,
                            state_ver: 0,
                            ask: Ask::default(),
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: b_mod,
                                sender_mod_name: b_name,
                                sender_mod_err: b_err,
                                passed: None,
                                sender_actor: b_actor,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new_group(actor_id)));
                        set_declined_targets(&txn, &parked, u64::MAX);
                        match run_once(
                            MemberRun {
                                kind: m.kind,
                                slot: &mb.core,
                                is_async: m.is_async,
                                looks_only: m.looks_only,
                                run: &mut m.run,
                                run_async: &mut m.run_async,
                                reset: &mut m.reset,
                            },
                            cur_state,
                            &mut input,
                            &txn,
                            &run_cx,
                            &mut stopw,
                            false,
                            &mut || Some(None),
                        )
                        .await
                        {
                            RunAnswer::Ok(..) => {
                                for r in replies {
                                    r.answer(Ok(Box::new(())));
                                }
                                for ow in oneways {
                                    ow.settle_ok();
                                }
                            }
                            RunAnswer::Stopped => {
                                for r in replies {
                                    r.answer(Err(CallError::Stopped));
                                }
                                for ow in oneways {
                                    ow.settle_err(&CallError::Stopped);
                                }
                                break;
                            }
                            RunAnswer::Err(ce) => {
                                roll_back_and_tell(&sys, actor_id, &txn, &ce, !m.is_event && oneways.is_empty());
                                for r in replies {
                                    r.answer(Err(ce.clone()));
                                }
                                for ow in oneways {
                                    ow.settle_err(&ce);
                                }
                            }
                            RunAnswer::Declined(_) | RunAnswer::Lost => {
                                for r in replies {
                                    r.answer(Err(CallError::Full));
                                }
                                for ow in oneways {
                                    ow.settle_err(&CallError::Full);
                                }
                            }
                        }
                    } else if let Some(env) = match pre_state_env {
                        Some(raw) => Some(mb.attach(raw)),
                        None => mb.start(best_seq),
                    } {
                        let ask = env.ask(&mb.core);
                        let mut input = RunInput {
                            msg_bytes: Vec::new(),
                            msg_any: Some(env.msg_any),
                            batch_bytes: Vec::new(),
                            batch_any: Vec::new(),
                            batch_senders: Vec::new(),
                            missed: env.missed,
                            sender_actor: env.sender_actor,
                            state_ver: 0,
                            ask,
                            ctx: Ctx {
                                actor_id,
                                sys: sys.clone(),
                                scope: rec2.own_scope,
                                sender_mod: env.sender_mod,
                                sender_mod_name: env.sender_mod_name,
                                sender_mod_err: None,
                                passed: env.passed,
                                sender_actor: env.sender_actor,
                            },
                        };
                        rec2.health.runs.fetch_add(1, Ordering::Relaxed);
                        // Before `txn`, so that it is dropped after it.
                        let mut kept = env.reply;
                        let txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new_group(actor_id)));
                        set_declined_targets(&txn, &parked, env.seq);
                        match run_once(
                            MemberRun {
                                kind: m.kind,
                                slot: &mb.core,
                                is_async: m.is_async,
                                looks_only: m.looks_only,
                                run: &mut m.run,
                                run_async: &mut m.run_async,
                                reset: &mut m.reset,
                            },
                            cur_state,
                            &mut input,
                            &txn,
                            &run_cx,
                            &mut stopw,
                            false,
                            &mut || Some(kept.take()),
                        )
                        .await
                        {
                            RunAnswer::Ok(reply_any, reply) => {
                                if let Some(r) = reply {
                                    r.answer(Ok(reply_any));
                                }
                                if let Some(ow) = env.oneway {
                                    ow.settle_ok();
                                }
                            }
                            RunAnswer::Stopped => {
                                if let Some(r) = kept {
                                    r.answer(Err(stopped_answer(&input.ctx)));
                                }
                                if let Some(ow) = env.oneway {
                                    ow.settle_err(&CallError::Stopped);
                                }
                                break;
                            }
                            RunAnswer::Err(ce) => {
                                roll_back_and_tell(&sys, actor_id, &txn, &ce, kept.is_some());
                                if let Some(r) = kept {
                                    r.answer(Err(ce.clone()));
                                }
                                if let Some(ow) = env.oneway {
                                    ow.settle_err(&ce);
                                }
                            }
                            RunAnswer::Declined(_) | RunAnswer::Lost => {
                                if let Some(r) = kept {
                                    r.answer(Err(CallError::Full));
                                }
                                if let Some(ow) = env.oneway {
                                    ow.settle_err(&CallError::Full);
                                }
                            }
                        }
                    }
                    drain.after_message().await;
                    continue;
                }

                // Wait for any member mailbox/event notification, event rebirth, permission change, or stop
                let wait_any = std::future::poll_fn(|cx| {
                    if let Some(pl) = perm_l.as_mut()
                        && pl.poll_changed(cx).is_ready()
                    {
                        return Poll::Ready(());
                    }
                    for l in mls.iter_mut() {
                        if l.poll_changed(cx).is_ready() {
                            return Poll::Ready(());
                        }
                    }
                    for l in extra_mls.iter_mut() {
                        if l.poll_changed(cx).is_ready() {
                            return Poll::Ready(());
                        }
                    }
                    for l in rbls.iter_mut().flatten() {
                        if l.poll_changed(cx).is_ready() {
                            return Poll::Ready(());
                        }
                    }
                    for p in parked.iter_mut() {
                        if p.listener.poll_changed(cx).is_ready() {
                            return Poll::Ready(());
                        }
                    }
                    Poll::Pending
                });
                let wait_any = std::pin::pin!(wait_any);
                match (Select2 {
                    a: &mut stopw,
                    b: wait_any,
                })
                .await
                {
                    Either::Left(()) => break,
                    Either::Right(()) => {}
                }
            }

            drop(parked);
            drop(members);
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });

        ActorRef {
            id: actor_id,
            pass_node,
        }
    }

    // Native `s.for_each_in(fam, |k, read, s| { ... })` (sibling-isolated per-item children)
    pub(crate) fn for_each_in<S: StateKind + Codec>(
        &mut self,
        fam_handle: FamilyRead<S>,
        mut build_one: impl FnMut(S::Key, Read<S>, &mut Setup) -> Result<(), SetupError> + Send + 'static,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef
    where
        S::Key: Ord,
    {
        let fam_idx = match funga_stroma_core::system::resolve_family_handle(fam_handle.id) {
            Ok((_, f)) => f,
            Err(e) => {
                errors.push(SetupError::new(
                    S::NAME,
                    e.to_string(),
                    "ensure the family handle belongs to this runtime",
                ));
                return ActorRef { id: 0, pass_node: None };
            }
        };
        let fam = self.sys.family_of_ns::<S>(&fam_idx.ns);
        let sys = self.sys.clone();
        let rec = sys.new_actor(&format!("for_each_in<{}>", S::NAME), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }
        let own_scope = rec.own_scope;
        let coming = sys.note_mounter(fam_idx.clone(), None);
        let pass = self.pass.clone();
        let pass_mode = self.pass_mode;
        let rec2 = rec.clone();

        let long_work = self.long_work;
        let optional_needs = self.optional_needs.clone();
        let gated_module = self.gated_module.clone();
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(&mut *errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut stopw = rec2.stop.wait();
            let mut fl = fam.listener();
            let mut active: BTreeMap<Vec<u8>, PluginHandle> = BTreeMap::new();

            loop {
                if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                    break;
                }
                let at = fam.idx.keys_seq();
                let keys = fam.ordered_keys();
                use funga_stroma_core::Key as _;
                let current_enc: BTreeSet<Vec<u8>> = keys.iter().map(|k| k.encode_key()).collect();
                coming.goes_through(&current_enc.iter().chain(active.keys()).cloned().collect());
                let mut stopping_mid_loop = false;
                for k in keys {
                    if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                        stopping_mid_loop = true;
                        break;
                    }
                    let kb = k.encode_key();
                    let new = (!active.contains_key(&kb)).then(|| kb.clone());
                    let mut tried = false;
                    if !active.contains_key(&kb)
                        && let Some(item_read) = fam_handle.sync_slot_handle_internal(&k)
                    {
                        tried = true;
                        #[cfg(feature = "faults")]
                        if stopped_during_mount(&sys, S::NAME, &mut stopw).await {
                            stopping_mid_loop = true;
                            break;
                        }
                        let label = format!("for_each_in:{}[{k:?}]", S::NAME);
                        let child_gate = SetupStartGate::new();
                        // Atomic parent-scope check under `scopes.lock()`: if `own_scope` is
                        // already stopping/removed, refuse creating any child scope immediately.
                        let Some(inner) =
                            NativeSetupInner::try_new(sys.clone(), own_scope, &label, pass.clone(), pass_mode, None)
                                .map(|i| {
                                    i.with_inherited(
                                        long_work,
                                        &optional_needs,
                                        &gated_module,
                                        Some(child_gate.clone()),
                                    )
                                })
                        else {
                            stopping_mid_loop = true;
                            break;
                        };
                        let mut child_setup = Setup {
                            pass_mode,
                            errors: Vec::new(),
                            imp: inner,
                        };
                        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(0);
                            let _ssg = funga_stroma_core::seam::enter_setup_scope(child_setup.imp.scope);
                            build_one(k, item_read, &mut child_setup)
                        }));
                        match res {
                            Ok(Ok(())) if child_setup.errors.is_empty() => {
                                // Cancellation safety: register in `active` before any stop check
                                // or `.await` so no child handle can ever be dropped unregistered.
                                let h = child_setup.imp.finish(label);
                                active.insert(kb, h);
                                if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                                    stopping_mid_loop = true;
                                    break;
                                }
                                child_gate.publish(&sys);
                                if pass_mode == PassMode::Enabled {
                                    pass.run_initial_pass_sync();
                                }
                                // Its slots have their servers; noted before they start, so that whoever has an answer
                                // from this child does not find it still on its way.
                                if let Some(kb) = &new {
                                    coming.dealt_with(kb);
                                }
                                child_gate.open();
                            }
                            Ok(Ok(())) => {
                                if let Some(err) = child_setup.errors.first() {
                                    rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                    *rec2.health.last_error.lock() = Some(err.to_string());
                                    #[cfg(feature = "faults")]
                                    if let Some(c) = sys.ledger.faults.get() {
                                        c.record(crate::faults::Issue::Child, S::NAME, format!("{label} {err}"));
                                    }
                                }
                                let h = child_setup.imp.finish(label);
                                h.remove_async().await;
                            }
                            Ok(Err(err)) => {
                                rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(err.to_string());
                                #[cfg(feature = "faults")]
                                if let Some(c) = sys.ledger.faults.get() {
                                    c.record(crate::faults::Issue::Child, S::NAME, format!("{label} {err}"));
                                }
                                let h = child_setup.imp.finish(label);
                                h.remove_async().await;
                            }
                            Err(e) => {
                                let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                #[cfg(feature = "faults")]
                                if let Some(c) = sys.ledger.faults.get() {
                                    c.record(crate::faults::Issue::Child, S::NAME, format!("{label} crash: {msg}"));
                                }
                                let h = child_setup.imp.finish(label);
                                h.remove_async().await;
                            }
                        }
                    }
                    // Only what was tried: a row that was gone by the time it was looked at may come again.
                    if let Some(kb) = new.filter(|_| tried) {
                        coming.dealt_with(&kb);
                    }
                }
                if stopping_mid_loop || rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                    break;
                }
                coming.went_through(at);
                let gone: Vec<Vec<u8>> = active.keys().filter(|kb| !current_enc.contains(*kb)).cloned().collect();
                for kb in gone {
                    if let Some(h) = active.remove(&kb) {
                        let Some(_leaving) = coming.leaves(&kb, h.inner.scope) else {
                            // Put back since it was looked for: it is still its child.
                            active.insert(kb, h);
                            continue;
                        };
                        h.remove_async().await;
                    }
                }
                let wait_f = std::pin::pin!(fl.changed());
                match (Select2 {
                    a: &mut stopw,
                    b: wait_f,
                })
                .await
                {
                    Either::Left(()) => break,
                    Either::Right(()) => {}
                }
            }
            drop(coming);
            for (_, h) in active {
                h.remove_async().await;
            }
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });

        ActorRef {
            id: actor_id,
            pass_node: None,
        }
    }

    // ---- Native `s.for_every_key::<K>(|k, s| { ... })`
    pub(crate) fn for_every_key<K: Kind>(
        &mut self,
        mut build_one: impl FnMut(K::Key, &mut Setup) + Send + 'static,
        errors: &mut Vec<SetupError>,
    ) -> ActorRef {
        let fam = self.sys.family_of::<K>();
        let sys = self.sys.clone();
        let rec = sys.new_actor(&format!("for_every_key<{}>", K::NAME), self.scope);
        let actor_id = rec.id;
        if rec.stop.is_set() {
            sys.actor_finished(&rec, None);
            return ActorRef {
                id: actor_id,
                pass_node: None,
            };
        }
        let own_scope = rec.own_scope;
        let coming = sys.note_mounter(fam.idx.clone(), None);
        let pass = self.pass.clone();
        let pass_mode = self.pass_mode;
        let rec2 = rec.clone();

        let long_work = self.long_work;
        let optional_needs = self.optional_needs.clone();
        let gated_module = self.gated_module.clone();
        let gate_token = prepare_setup_gate(&self.start_gate, &sys, &rec);
        start_actor_task(&sys.clone(), &rec, self.long_work, Some(errors), async move {
            if !wait_setup_gate(gate_token, &sys, &rec2).await {
                return;
            }
            rec2.running.store(true, Ordering::SeqCst);
            let mut stopw = rec2.stop.wait();
            let mut fl = fam.listener();
            let mut active: BTreeMap<Vec<u8>, PluginHandle> = BTreeMap::new();

            loop {
                if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                    break;
                }
                let at = fam.idx.keys_seq();
                let keys = fam.keys();
                use funga_stroma_core::Key as _;
                let current_enc: BTreeSet<Vec<u8>> = keys.iter().map(|k| k.encode_key()).collect();
                coming.goes_through(&current_enc.iter().chain(active.keys()).cloned().collect());
                let mut stopping_mid_loop = false;
                for k in keys {
                    if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                        stopping_mid_loop = true;
                        break;
                    }
                    let kb = k.encode_key();
                    let new = (!active.contains_key(&kb)).then(|| kb.clone());
                    let mut tried = false;
                    if let std::collections::btree_map::Entry::Vacant(vacant) = active.entry(kb) {
                        tried = true;
                        #[cfg(feature = "faults")]
                        if stopped_during_mount(&sys, K::NAME, &mut stopw).await {
                            stopping_mid_loop = true;
                            break;
                        }
                        let label = format!("for_every_key:{}[{k:?}]", K::NAME);
                        let child_gate = SetupStartGate::new();
                        let Some(inner) =
                            NativeSetupInner::try_new(sys.clone(), own_scope, &label, pass.clone(), pass_mode, None)
                                .map(|i| {
                                    i.with_inherited(
                                        long_work,
                                        &optional_needs,
                                        &gated_module,
                                        Some(child_gate.clone()),
                                    )
                                })
                        else {
                            stopping_mid_loop = true;
                            break;
                        };
                        let mut child_setup = Setup {
                            pass_mode,
                            errors: Vec::new(),
                            imp: inner,
                        };
                        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                            let _ag = funga_stroma_core::seam::enter_actor(0);
                            let _ssg = funga_stroma_core::seam::enter_setup_scope(child_setup.imp.scope);
                            build_one(k, &mut child_setup);
                        })) {
                            // The closure returns (), but individual setup operations can still fail.
                            // Never open the start gate for a partially built child.
                            Ok(()) if !child_setup.errors.is_empty() => {
                                if let Some(err) = child_setup.errors.first() {
                                    rec2.health.errors.fetch_add(1, Ordering::Relaxed);
                                    *rec2.health.last_error.lock() = Some(err.to_string());
                                    #[cfg(feature = "faults")]
                                    if let Some(c) = sys.ledger.faults.get() {
                                        c.record(crate::faults::Issue::Child, K::NAME, format!("{label} {err}"));
                                    }
                                }
                                child_setup.imp.finish(label).remove_async().await;
                            }
                            Ok(()) => {
                                let h = child_setup.imp.finish(label);
                                vacant.insert(h);
                                if rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                                    stopping_mid_loop = true;
                                    break;
                                }
                                child_gate.publish(&sys);
                                if pass_mode == PassMode::Enabled {
                                    pass.run_initial_pass_sync();
                                }
                                // Its slots have their servers; noted before they start, so that whoever has an answer
                                // from this child does not find it still on its way.
                                if let Some(kb) = &new {
                                    coming.dealt_with(kb);
                                }
                                child_gate.open();
                            }
                            Err(e) => {
                                let msg = funga_stroma_core::func::runner::panic_msg(&e);
                                rec2.health.crashes.fetch_add(1, Ordering::Relaxed);
                                *rec2.health.last_error.lock() = Some(format!("crash: {msg}"));
                                #[cfg(feature = "faults")]
                                if let Some(c) = sys.ledger.faults.get() {
                                    c.record(crate::faults::Issue::Child, K::NAME, format!("{label} crash: {msg}"));
                                }
                                let h = child_setup.imp.finish(label);
                                h.remove_async().await;
                            }
                        }
                    }
                    // Only what was tried: a row that was gone by the time it was looked at may come again.
                    if let Some(kb) = new.filter(|_| tried) {
                        coming.dealt_with(&kb);
                    }
                }
                if stopping_mid_loop || rec2.stop.is_set() || sys.is_scope_closing(own_scope) {
                    break;
                }
                coming.went_through(at);
                let gone: Vec<Vec<u8>> = active.keys().filter(|kb| !current_enc.contains(*kb)).cloned().collect();
                for kb in gone {
                    if let Some(h) = active.remove(&kb) {
                        let Some(_leaving) = coming.leaves(&kb, h.inner.scope) else {
                            // Put back since it was looked for: it is still its child.
                            active.insert(kb, h);
                            continue;
                        };
                        h.remove_async().await;
                    }
                }
                let wait_f = std::pin::pin!(fl.changed());
                match (Select2 {
                    a: &mut stopw,
                    b: wait_f,
                })
                .await
                {
                    Either::Left(()) => break,
                    Either::Right(()) => {}
                }
            }
            drop(coming);
            for (_, h) in active {
                h.remove_async().await;
            }
            rec2.running.store(false, Ordering::SeqCst);
            sys.actor_finished(&rec2, None);
        });

        ActorRef {
            id: actor_id,
            pass_node: None,
        }
    }
}

pub(crate) fn mount_in_scope<P: Plugin>(
    sys: System,
    scope: ScopeId,
    plugin: P,
    key: Key,
) -> Result<(PluginHandle, P::Face), SetupError> {
    let pass = NativePassEngine::new(sys.clone());
    let label = format!("runtime:{}[{key}]", std::any::type_name::<P>());
    let start_gate = SetupStartGate::new();
    let Some(inner) = NativeSetupInner::try_new(
        sys.clone(),
        scope,
        &label,
        pass.clone(),
        PassMode::Enabled,
        Some(start_gate.clone()),
    ) else {
        return Err(SetupError::new(
            &label,
            "parent scope is stopping",
            "do not mount child plugins after parent teardown begins",
        ));
    };
    let mut setup = Setup {
        pass_mode: PassMode::Enabled,
        errors: Vec::new(),
        imp: inner,
    };
    let init_txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(0)));
    let build_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
        let _ag = funga_stroma_core::seam::enter_actor(0);
        let _ssg = funga_stroma_core::seam::enter_setup_scope(setup.imp.scope);
        let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), init_txn.clone());
        plugin.build(key, &mut setup)
    }));
    let face = match build_res {
        Ok(Ok(f)) => f,
        Ok(Err(err)) => {
            let reason = err.to_string();
            drop(init_txn);
            let handle = setup.imp.finish(label);
            handle.rollback_and_remove_failed(&reason);
            return Err(err);
        }
        Err(payload) => {
            let pmsg = format_panic_payload(payload);
            let err = SetupError::new(
                &label,
                format!("plugin build panicked: {pmsg}"),
                "return `Err(SetupError)` instead of panicking during `Plugin::build`",
            );
            let reason = err.to_string();
            drop(init_txn);
            let handle = setup.imp.finish(label);
            handle.rollback_and_remove_failed(&reason);
            return Err(err);
        }
    };
    if let Err(cyc) = pass.check_acyclic() {
        setup.errors.push(SetupError::new(
            "pass graph",
            cyc,
            "remove the cycle between synchronous handlers",
        ));
    }
    if let Some(first_err) = setup.errors.into_iter().next() {
        let reason = first_err.to_string();
        drop(init_txn);
        let handle = setup.imp.finish(label);
        handle.rollback_and_remove_failed(&reason);
        return Err(first_err);
    }
    let child_scope = setup.imp.scope;
    let mode_final = setup.imp.pass_mode;
    let building = setup.imp.keep_building();
    let handle = setup.imp.finish(label);
    let txn = std::mem::replace(&mut *init_txn.lock(), funga_stroma_core::WriteTxn::new(0));
    sys.commit_txn(txn);
    start_gate.publish(&sys);
    drop(building);
    if mode_final == PassMode::Enabled {
        pass.run_initial_pass_sync();
        pass.ensure_started(child_scope);
    }
    start_gate.open();
    Ok((handle, face))
}

// Real and stepped Runtime

/// Explicit native runtime builder (no global runtime instance).
/// Call `.build()` for a real multi-threaded runtime or `.stepped(seed).build()` for a
/// deterministic single-threaded stepped runtime — both yield the same [`Runtime`] type.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct RuntimeBuilder {
    sched_cfg: SchedCfg,
    stepped_seed: Option<u64>,
    staged_tell_sender_share_pct: usize,
    staged_tell_total_share_pct: usize,
    wall_clock: Option<(
        Arc<funga_stroma_core::seam::ClockLedger>,
        funga_stroma_core::seam::WallClockHandle,
    )>,
}

/// Another arrangement of threads for native actors, made by an arrangement crate
/// such as an adapter to another executor. Pass it to [`RuntimeBuilder::native_arrangement`].
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct NativeArrangement(Arc<dyn NativeExec>);

#[cfg(not(target_arch = "wasm32"))]
impl NativeArrangement {
    /// For arrangement crates: wrap an executor.
    pub fn from_exec(e: Arc<dyn NativeExec>) -> Self {
        NativeArrangement(e)
    }
    /// The arrangement's name, for reports.
    pub fn name(&self) -> &'static str {
        self.0.name()
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl std::fmt::Debug for NativeArrangement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NativeArrangement({})", self.0.name())
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self {
            sched_cfg: SchedCfg {
                native: 2,
                module: 4,
                main: true,
                main_external: false,
                policy: Policy::Vrt,
                granularity_ns: 200_000,
                wake_credit_ns: 1_000_000,
                slice_ns: 2_000_000,
                affinity: true,
                spin_ns: 0,
                wake_preempt: true,
                native_cfg: NativeCfg::default(),
            },
            stepped_seed: None,
            staged_tell_sender_share_pct: funga_stroma_core::DEFAULT_STAGED_TELL_SENDER_SHARE_PCT,
            staged_tell_total_share_pct: funga_stroma_core::DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT,
            wall_clock: None,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl RuntimeBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn native_workers(mut self, n: usize) -> Self {
        self.sched_cfg.native = n;
        self
    }
    pub fn module_workers(mut self, n: usize) -> Self {
        self.sched_cfg.module = n;
        self
    }
    pub fn main_external(mut self, ext: bool) -> Self {
        self.sched_cfg.main = true;
        self.sched_cfg.main_external = ext;
        self
    }
    pub fn wake_preempt(mut self, on: bool) -> Self {
        self.sched_cfg.wake_preempt = on;
        self
    }
    pub fn granularity(mut self, d: Duration) -> Self {
        self.sched_cfg.granularity_ns = d.as_nanos() as u64;
        self
    }
    pub fn spin(mut self, d: Duration) -> Self {
        self.sched_cfg.spin_ns = d.as_nanos() as u64;
        self
    }
    /// Configure deterministic single-threaded stepped execution with virtual clock.
    pub fn stepped(mut self, seed: u64) -> Self {
        self.stepped_seed = Some(seed);
        self
    }
    /// Threads for plugins added as [`crate::LongWork`]. With 0 (the default) they
    /// run where other native actors run: the same behaviour, less protected.
    pub fn long_work_workers(mut self, n: usize) -> Self {
        self.sched_cfg.native_cfg.long_workers = n;
        self
    }
    /// Run native actors on another arrangement of threads, made by an arrangement crate (for
    /// example an adapter to another executor), instead of the runtime's own native workers. Modules,
    /// timers and the main thread are unchanged. The arrangement documents what it does and does
    /// not protect.
    pub fn native_arrangement(mut self, a: NativeArrangement) -> Self {
        self.sched_cfg.native_cfg.external = Some(a.0);
        self
    }
    /// Experimental: an actor woken by a running native actor runs next on the same
    /// worker when that worker has nothing else queued. Off by default.
    #[doc(hidden)]
    pub fn native_wake_affinity(mut self, on: bool) -> Self {
        self.sched_cfg.native_cfg.lifo = on;
        self
    }
    /// Maximum percentage of any target mailbox's capacity a single sender may reserve via staged
    /// one-way `tell` calls before commit (default `25`, always at least 1 slot).
    pub fn staged_tell_sender_share_pct(mut self, pct: usize) -> Self {
        self.staged_tell_sender_share_pct = pct.clamp(1, 100);
        self
    }
    /// Maximum combined percentage of any target mailbox's capacity all senders together may
    /// reserve via staged one-way `tell` calls before commit (default `50`, always at least 1 slot;
    /// leaves at least 50% free for immediate senders).
    pub fn staged_tell_total_share_pct(mut self, pct: usize) -> Self {
        self.staged_tell_total_share_pct = pct.clamp(1, 100);
        self
    }

    /// Mint a [`funga_stroma_core::seam::WallClockHandle`] bound to this runtime,
    /// allowing tests to shift `wall_now_ns()` on real multi-threaded (or stepped) runtimes without
    /// hand-wrapping `Sched` or moving monotonic time.
    pub fn with_wall_clock_handle(mut self) -> (Self, funga_stroma_core::seam::WallClockHandle) {
        if let Some((_, existing)) = &self.wall_clock {
            let h = existing.clone();
            return (self, h);
        }
        let (ledger, handle) = funga_stroma_core::seam::WallClockHandle::pair();
        self.wall_clock = Some((ledger, handle.clone()));
        (self, handle)
    }

    pub fn build(self) -> Runtime {
        if let Some(seed) = self.stepped_seed {
            let rt = Runtime::stepped_with_clock(seed, self.wall_clock);
            rt.sys
                .set_staged_tell_sender_share_pct(self.staged_tell_sender_share_pct);
            rt.sys.set_staged_tell_total_share_pct(self.staged_tell_total_share_pct);
            rt
        } else {
            let sched = Sched::new(self.sched_cfg);
            let mut rt = sched.rt();
            if let Some((ledger, handle)) = self.wall_clock {
                rt.attach_clock_ledger(ledger);
                handle.bind_rt(rt.clone());
            }
            let sys = System::new(rt.clone());
            sys.set_staged_tell_sender_share_pct(self.staged_tell_sender_share_pct);
            sys.set_staged_tell_total_share_pct(self.staged_tell_total_share_pct);
            let weak = Arc::downgrade(&sys.0);
            sched.on_end(move || {
                if let Some(sys) = weak.upgrade() {
                    System(sys).end();
                }
            });
            Runtime::from_parts(sys, rt, RuntimeMode::Real(sched))
        }
    }

    /// Build the runtime and mint its unique, non-copyable, non-cloneable [`EngineCap`] once
    /// at runtime creation time (embedding-application boundary).
    #[cfg(feature = "host")]
    pub fn build_with_engine(self) -> (Runtime, EngineCap) {
        let rt = self.build();
        let cap = EngineCap {
            sys_key: rt.sys.sys_key(),
        };
        (rt, cap)
    }
}

/// Builder returned by [`Runtime::snapshot`] for capturing a consistent point-in-time snapshot of
/// only the explicitly named state slots and families.
///
/// Acquires the commit gate once during [`SnapshotBuilder::capture`], clones only the named
/// values, releases the gate immediately, and tracks the held bytes against the returned
/// [`RuntimeSnapshot`] until it is dropped. Never pins history for unrelated states or future
/// writes.
type SnapshotTaskFn = Box<dyn FnOnce(&mut RuntimeSnapshotInner)>;

pub struct SnapshotBuilder {
    sys: System,
    tasks: Vec<SnapshotTaskFn>,
}

struct RuntimeSnapshotInner {
    states: HashMap<u64, Vec<u8>>,
    families: HashMap<u64, BTreeMap<Vec<u8>, Vec<u8>>>,
    held_bytes: usize,
    entry_count: usize,
}

/// Consistent point-in-time snapshot of explicitly named state slots and families captured at one
/// atomic commit point via [`Runtime::snapshot`].
///
/// Holds only the values it names (never pinning history for unrelated states or future writes).
/// Tracked in [`Runtime::snapshot_held_bytes`] and [`RuntimeSnapshot::held_bytes`] until dropped.
pub struct RuntimeSnapshot {
    sys: System,
    inner: RuntimeSnapshotInner,
}

impl SnapshotBuilder {
    /// Include a state slot (`Read<S>` or `StateSlot<S>`) in this snapshot capture.
    pub fn state<S: StateKind + Codec>(mut self, slot: impl Into<Read<S>>) -> Self {
        let rd: Read<S> = slot.into();
        let slot_id = rd.slot_id();
        self.tasks.push(Box::new(move |out| {
            if out.states.contains_key(&slot_id) {
                return;
            }
            if let Ok(Some(val)) = rd.get() {
                let bytes = val.to_bytes();
                let cost = bytes
                    .len()
                    .saturating_add(funga_stroma_core::account::cost::STATE_VALUE as usize);
                out.held_bytes = out.held_bytes.saturating_add(cost);
                out.entry_count = out.entry_count.saturating_add(1);
                out.states.insert(slot_id, bytes);
            }
        }));
        self
    }

    /// Include an ordered keyed state family (`FamilyRead<S>` or `FamilySlot<S>`) in this
    /// snapshot capture.
    pub fn family<S: StateKind + Codec>(mut self, fam: impl Into<FamilyRead<S>>) -> Self
    where
        S::Key: Ord,
    {
        let fr: FamilyRead<S> = fam.into();
        let fam_id = fr.family_id();
        self.tasks.push(Box::new(move |out| {
            if out.families.contains_key(&fam_id) {
                return;
            }
            let entries = fr
                .sync_try_range_values_dir_internal(.., usize::MAX, false)
                .unwrap_or_default();
            let mut map = BTreeMap::new();
            for (k, v) in entries {
                let kb = k.encode_key();
                let vb = v.to_bytes();
                let cost = kb
                    .len()
                    .saturating_add(vb.len())
                    .saturating_add(funga_stroma_core::account::cost::STATE_VALUE as usize);
                out.held_bytes = out.held_bytes.saturating_add(cost);
                out.entry_count = out.entry_count.saturating_add(1);
                map.insert(kb, vb);
            }
            out.families.insert(fam_id, map);
        }));
        self
    }

    /// Capture all named states and families at a single atomic commit point and immediately
    /// release the commit gate.
    pub fn capture(self) -> RuntimeSnapshot {
        let mut inner = RuntimeSnapshotInner {
            states: HashMap::new(),
            families: HashMap::new(),
            held_bytes: 0,
            entry_count: 0,
        };
        {
            let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
            let _rg = self.sys.commit_read_guard();
            for task in self.tasks {
                task(&mut inner);
            }
        }
        self.sys
            .snapshot_held_bytes
            .fetch_add(inner.held_bytes, Ordering::Relaxed);
        RuntimeSnapshot { sys: self.sys, inner }
    }
}

impl RuntimeSnapshot {
    /// Read a previously captured state slot value (`Read<S>` or `StateSlot<S>`).
    pub fn get<S: StateKind + Codec>(&self, slot: impl Into<Read<S>>) -> Option<S> {
        let rd: Read<S> = slot.into();
        let bytes = self.inner.states.get(&rd.slot_id())?;
        S::from_bytes(bytes).ok()
    }

    /// Read a single key from a previously captured state family (`FamilyRead<S>` or `FamilySlot<S>`).
    pub fn family_get<S: StateKind + Codec>(
        &self,
        fam: impl Into<FamilyRead<S>>,
        key: impl IntoKey<S::Key>,
    ) -> Option<S> {
        let fr: FamilyRead<S> = fam.into();
        let map = self.inner.families.get(&fr.family_id())?;
        let kb = key.into_key().encode_key();
        let bytes = map.get(&kb)?;
        S::from_bytes(bytes).ok()
    }

    /// Return all captured `(key, value)` entries in key order for a previously captured family.
    pub fn family_entries<S: StateKind + Codec>(&self, fam: impl Into<FamilyRead<S>>) -> Vec<(S::Key, S)>
    where
        S::Key: Ord,
    {
        let fr: FamilyRead<S> = fam.into();
        let Some(map) = self.inner.families.get(&fr.family_id()) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(map.len());
        for (kb, vb) in map {
            if let (Ok(k), Ok(v)) = (S::Key::decode_key(kb), S::from_bytes(vb)) {
                out.push((k, v));
            }
        }
        out.sort_by(|(a, _), (b, _)| a.cmp(b));
        out
    }

    /// Return all captured keys in key order for a previously captured family.
    pub fn family_keys<S: StateKind + Codec>(&self, fam: impl Into<FamilyRead<S>>) -> Vec<S::Key>
    where
        S::Key: Ord,
    {
        let fr: FamilyRead<S> = fam.into();
        let Some(map) = self.inner.families.get(&fr.family_id()) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(map.len());
        for kb in map.keys() {
            if let Ok(k) = S::Key::decode_key(kb) {
                out.push(k);
            }
        }
        out.sort();
        out
    }

    /// Total bytes held in memory by this snapshot (released on drop).
    pub fn held_bytes(&self) -> usize {
        self.inner.held_bytes
    }

    /// Total number of captured state slot + family entries held by this snapshot.
    pub fn entry_count(&self) -> usize {
        self.inner.entry_count
    }
}

impl Drop for RuntimeSnapshot {
    fn drop(&mut self) {
        self.sys
            .snapshot_held_bytes
            .fetch_sub(self.inner.held_bytes, Ordering::Relaxed);
    }
}

#[derive(Clone)]
enum RuntimeMode {
    #[cfg(not(target_arch = "wasm32"))]
    Real(Sched),
    Stepped(
        Arc<Mutex<funga_stroma_core::rt_test::TestExec>>,
        funga_stroma_core::rt_test::AskEnd,
    ),
    /// Externally driven seam (for example `funga_stroma_core::rt_browser::browser_rt`).
    #[cfg(feature = "host")]
    External,
}

/// Host runtime supporting real multi-threaded execution
/// (`Runtime::builder().build()` on native), deterministic single-threaded stepped execution
/// (`Runtime::stepped(seed)`), and externally driven seams (`Runtime::from_seam(rt)` under `funga-stroma/host`).
///
/// One assembly function `fn assemble(rt: &Runtime)` works identically for production and tests
/// with no adapter trait.
///
/// # When it ends
///
/// A runtime ends when the last `Runtime` value is dropped, or with [`Runtime::shutdown`]: its actors stop where they wait,
/// what they captured is dropped, its threads end. Every clone counts, wherever it lies: a clone that a task or an actor
/// of this very runtime holds keeps the runtime alive for good. Give those [`Runtime::for_inside`].
///
/// The drop does not wait for any of that. A program whose `main` ends with it is gone before the captures are dropped:
/// temporary files stay, children are not ended. Whoever needs the clean-up waits for it:
///
/// ```no_run
/// # use std::time::Duration;
/// let rt = funga_stroma::Runtime::builder().build();
/// // ...
/// let end = rt.end_watch();
/// drop(rt);
/// assert!(end.wait(Duration::from_secs(5)), "{end:?}");
/// ```
pub struct Runtime {
    sys: System,
    rt: funga_stroma_core::Rt,
    mode: RuntimeMode,
    hold: Hold,
}

/// Another handle on the same runtime. It counts: the runtime runs until this one is dropped too. For a handle that a
/// task, an actor or a plugin of this runtime keeps, take [`Runtime::for_inside`]; [`Runtime::outside_handles`] says how many
/// there are that count.
impl Clone for Runtime {
    fn clone(&self) -> Self {
        Self {
            sys: self.sys.clone(),
            rt: self.rt.clone(),
            mode: self.mode.clone(),
            hold: self.hold.clone(),
        }
    }
}

/// What a `Runtime` value does for the runtime's life.
#[derive(Clone)]
enum Hold {
    /// Keeps it alive.
    Outside(Arc<Ends>),
    /// Does not ([`Runtime::for_inside`]).
    Inside(std::sync::Weak<Ends>),
}

impl Hold {
    fn weak(&self) -> std::sync::Weak<Ends> {
        match self {
            Hold::Outside(e) => Arc::downgrade(e),
            Hold::Inside(e) => e.clone(),
        }
    }
}

/// Ends the runtime when it is dropped.
struct Ends {
    sys: System,
    mode: RuntimeMode,
}

impl Drop for Ends {
    fn drop(&mut self) {
        self.mode.end(&self.sys);
    }
}

impl RuntimeMode {
    /// Never waits, and may be called anywhere, also inside a task of this runtime.
    fn end(&self, sys: &System) {
        match self {
            #[cfg(not(target_arch = "wasm32"))]
            RuntimeMode::Real(sched) => sched.shutdown(),
            RuntimeMode::Stepped(exec, end) => funga_stroma_core::rt_test::TestExec::ask_end(end, exec),
            // The tasks are with whoever drives the seam: they find their actors stopped and end.
            #[cfg(feature = "host")]
            RuntimeMode::External => sys.end(),
        }
        #[cfg(not(feature = "host"))]
        let _ = sys;
    }
}

/// Watches for the end of a [`Runtime`] ([`Runtime::end_watch`]). It does not keep the runtime alive, nor end it. Its `Debug`
/// says what is still there: handles that count, threads, tasks.
pub struct RuntimeEnd {
    sys: std::sync::Weak<funga_stroma_core::system::Sys>,
    mode: RuntimeMode,
    hold: std::sync::Weak<Ends>,
}

impl RuntimeEnd {
    /// Wait until the runtime has ended: its captures are dropped, its threads have ended and are joined. `false` if that
    /// takes longer than `limit`; then a `Runtime` value is still held somewhere (see `Debug`), or a poll blocks its thread.
    ///
    /// Without waiting where that could not help: on one of the runtime's own threads it says `false`, and a stepped runtime,
    /// which has no threads and ends on the thread that drops it, says whether it has ended.
    pub fn wait(&self, limit: Duration) -> bool {
        match &self.mode {
            #[cfg(not(target_arch = "wasm32"))]
            RuntimeMode::Real(sched) => sched.wait_ended(limit),
            _ => {
                let _ = limit;
                self.has_ended()
            }
        }
    }

    pub fn has_ended(&self) -> bool {
        match &self.mode {
            #[cfg(not(target_arch = "wasm32"))]
            RuntimeMode::Real(sched) => sched.has_ended(),
            RuntimeMode::Stepped(_, end) => end.has_ended(),
            #[cfg(feature = "host")]
            RuntimeMode::External => self.sys.upgrade().is_none_or(|s| {
                let sys = System(s);
                sys.is_scope_closing(sys.root)
            }),
        }
    }

    /// As [`Runtime::outside_handles`].
    pub fn outside_handles(&self) -> usize {
        self.hold.strong_count()
    }
}

impl std::fmt::Debug for RuntimeEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("RuntimeEnd");
        d.field("has_ended", &self.has_ended())
            .field("outside_handles", &self.outside_handles());
        #[cfg(not(target_arch = "wasm32"))]
        if let RuntimeMode::Real(sched) = &self.mode {
            d.field("live_threads", &sched.live_threads())
                .field("live_tasks", &sched.live_task_count());
        }
        d.field(
            "live_actors",
            &self.sys.upgrade().map_or(0, |s| System(s).live_actor_count()),
        )
        .finish()
    }
}

impl funga_stroma_core::seam::RuntimeHostAccess for Runtime {
    fn host_system(&self) -> &System {
        &self.sys
    }
    fn host_rt(&self) -> &funga_stroma_core::Rt {
        &self.rt
    }
    #[cfg(not(target_arch = "wasm32"))]
    fn host_sched(&self) -> Option<&Sched> {
        match &self.mode {
            RuntimeMode::Real(s) => Some(s),
            RuntimeMode::Stepped(..) => None,
            #[cfg(feature = "host")]
            RuntimeMode::External => None,
        }
    }
}

/// Once-created engine capability token bound to one [`Runtime`].
///
/// Created once alongside the runtime by [`Runtime::from_seam_with_engine`],
/// [`Runtime::stepped_with_engine`], or [`RuntimeBuilder::build_with_engine`]. Has no public
/// constructor, is not `Copy` or `Clone`, and carries the runtime's private
/// identity key so an `EngineCap` minted by a separate runtime is rejected by `EngineState::open`,
/// `load_with_factory`, and `swap_with_factory_async`.
#[cfg(feature = "host")]
#[derive(Debug)]
pub struct EngineCap {
    sys_key: u64,
}

#[cfg(feature = "host")]
impl EngineCap {
    /// Returns `true` iff this capability belongs to `rt`.
    pub fn matches_runtime(&self, rt: &Runtime) -> bool {
        self.sys_key == rt.sys.sys_key()
    }

    /// Read-only runtime-identity check used by `funga-stroma-host::engine` (cannot mint an `EngineCap`).
    #[doc(hidden)]
    pub fn __matches_sys_key(&self, sys_key: u64) -> bool {
        self.sys_key == sys_key
    }
}

/// Alias of [`Runtime`].
pub type RuntimeApp = Runtime;
/// Deterministic single-threaded stepped runtime alias (`TestRuntime::new(seed)`).
pub type TestRuntime = Runtime;

impl Runtime {
    fn from_parts(sys: System, rt: funga_stroma_core::Rt, mode: RuntimeMode) -> Self {
        let hold = Hold::Outside(Arc::new(Ends {
            sys: sys.clone(),
            mode: mode.clone(),
        }));
        Self { sys, rt, mode, hold }
    }

    /// The same runtime, for a task, an actor or a plugin of its own to keep: this handle and its clones neither keep the
    /// runtime alive nor end it. When it has ended, what is asked through them is `Gone`, and tasks are refused.
    pub fn for_inside(&self) -> Self {
        Self {
            sys: self.sys.clone(),
            rt: self.rt.clone(),
            mode: self.mode.clone(),
            hold: Hold::Inside(self.hold.weak()),
        }
    }

    /// How many `Runtime` values keep this runtime alive. If it does not end when you drop yours, something still holds one:
    /// look for a clone in a task or an actor ([`Self::for_inside`]).
    pub fn outside_handles(&self) -> usize {
        self.hold.weak().strong_count()
    }

    /// To wait for the end of this runtime after the last handle is gone ([`RuntimeEnd::wait`]).
    ///
    /// It covers the drop of every capture, not what a capture's drop starts on threads that are not the runtime's: a plugin
    /// that ends child processes that way is asked to stop them, and answers, before the runtime is dropped.
    pub fn end_watch(&self) -> RuntimeEnd {
        RuntimeEnd {
            sys: Arc::downgrade(&self.sys.0),
            mode: self.mode.clone(),
            hold: self.hold.weak(),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn builder() -> RuntimeBuilder {
        RuntimeBuilder::new()
    }

    /// Construct a host runtime backed by an externally driven [`funga_stroma_core::Rt`] seam
    /// (for example `funga_stroma_core::rt_browser::browser_rt` on a browser host).
    #[cfg(feature = "host")]
    pub fn from_seam(rt: funga_stroma_core::Rt) -> Self {
        let sys = System::new(rt.clone());
        Self::from_parts(sys, rt, RuntimeMode::External)
    }

    /// Construct a host runtime backed by an externally driven [`funga_stroma_core::Rt`] seam and mint its
    /// unique, non-copyable, non-cloneable [`EngineCap`] once at runtime creation time.
    #[cfg(feature = "host")]
    pub fn from_seam_with_engine(rt: funga_stroma_core::Rt) -> (Self, EngineCap) {
        let runtime = Self::from_seam(rt);
        let cap = EngineCap {
            sys_key: runtime.sys.sys_key(),
        };
        (runtime, cap)
    }

    /// Construct a deterministic single-threaded stepped runtime with virtual clock.
    pub fn stepped(seed: u64) -> Self {
        Self::stepped_with_clock(seed, None)
    }

    fn stepped_with_clock(
        seed: u64,
        wall_clock: Option<(
            Arc<funga_stroma_core::seam::ClockLedger>,
            funga_stroma_core::seam::WallClockHandle,
        )>,
    ) -> Self {
        let (mut rt, mut exec) = funga_stroma_core::rt_test::test_rt(seed);
        if let Some((ledger, handle)) = wall_clock {
            rt.attach_clock_ledger(ledger);
            handle.bind_rt(rt.clone());
        }
        let sys = System::new(rt.clone());
        exec.bind_system(&sys);
        let end = exec.end_asker();
        Self::from_parts(sys, rt, RuntimeMode::Stepped(Arc::new(Mutex::new(exec)), end))
    }

    /// Construct a deterministic single-threaded stepped runtime and mint its unique, non-copyable,
    /// non-cloneable [`EngineCap`] once at runtime creation time.
    #[cfg(feature = "host")]
    pub fn stepped_with_engine(seed: u64) -> (Self, EngineCap) {
        let runtime = Self::stepped(seed);
        let cap = EngineCap {
            sys_key: runtime.sys.sys_key(),
        };
        (runtime, cap)
    }

    /// Construct a deterministic single-threaded stepped runtime (same as [`Runtime::stepped`]).
    pub fn new(seed: u64) -> Self {
        Self::stepped(seed)
    }

    #[cfg(feature = "faults")]
    pub(crate) fn fault_seed(&self) -> Option<u64> {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            Some(exec.lock().seed())
        } else {
            None
        }
    }
    pub fn is_stepped(&self) -> bool {
        matches!(self.mode, RuntimeMode::Stepped(..))
    }

    pub fn now(&self) -> Instant {
        self.rt.now()
    }

    /// Monotonic clock reading in nanoseconds (never goes backwards; drives timers and timeouts).
    pub fn monotonic_now_ns(&self) -> u64 {
        self.rt.now().0
    }

    /// Wall-clock reading (time of day) in nanoseconds since the Unix epoch.
    /// Separate from [`Self::monotonic_now_ns`]: may jump forward or backward without moving monotonic time.
    pub fn wall_now_ns(&self) -> i64 {
        self.rt.wall_now_ns()
    }

    /// Wall-clock reading (time of day) in whole milliseconds since the Unix epoch.
    pub fn wall_now_ms(&self) -> i64 {
        self.wall_now_ns().div_euclid(1_000_000)
    }

    /// Combined reading of both monotonic time and wall time.
    pub fn time_now(&self) -> crate::codec::TimeReading {
        crate::codec::TimeReading {
            monotonic_ns: self.rt.now().0,
            wall_ns: self.rt.wall_now_ns(),
        }
    }

    /// Set the wall-clock time (nanoseconds since Unix epoch) on a stepped runtime without moving
    /// monotonic time or affecting timers/timeouts. No-op in real mode.
    pub fn set_wall_now_ns(&self, ns: i64) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            let prev = self.rt.wall_now_ns();
            exec.lock()
                .set_wall_now_ns(ns.saturating_sub(self.rt.clock_ledger().offset_ns()));
            let delta = ns.saturating_sub(prev);
            if delta != 0 {
                self.rt.record_wall_jump(delta);
            }
        }
    }

    /// Set the wall-clock time (milliseconds since Unix epoch) on a stepped runtime without moving
    /// monotonic time or affecting timers/timeouts. No-op in real mode.
    pub fn set_wall_now_ms(&self, ms: i64) {
        self.set_wall_now_ns(ms.saturating_mul(1_000_000));
    }

    /// Jump the wall clock forward (`delta_ns > 0`) or backward (`delta_ns < 0`) on a stepped
    /// runtime without moving monotonic time backwards or altering timers.
    pub fn jump_wall_by_ns(&self, delta_ns: i64) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().jump_wall_by_ns(delta_ns);
            if delta_ns != 0 {
                self.rt.record_wall_jump(delta_ns);
            }
        }
    }

    /// Jump the wall clock forward (`delta_ms > 0`) or backward (`delta_ms < 0`) in milliseconds
    /// on a stepped runtime without moving monotonic time or altering timers.
    pub fn jump_wall_by_ms(&self, delta_ms: i64) {
        self.jump_wall_by_ns(delta_ms.saturating_mul(1_000_000));
    }

    /// Total equal-value publishes skipped as no-ops across this runtime.
    pub fn noop_publishes(&self) -> u64 {
        self.sys.noop_publishes()
    }

    /// Number of currently live slots registered in this runtime (diagnostics surface).
    pub fn live_slot_count(&self) -> usize {
        self.sys.live_slot_count()
    }

    /// Number of currently live actors registered in this runtime (diagnostics surface).
    pub fn live_actor_count(&self) -> usize {
        self.sys.live_actor_count()
    }

    /// Number of currently live scopes registered in this runtime (diagnostics surface).
    pub fn live_scope_count(&self) -> usize {
        self.sys.live_scope_count()
    }

    /// Spawn an auxiliary background future on this runtime's executor (useful in tests and drivers).
    pub fn spawn_background(&self, name: &str, fut: impl Future<Output = ()> + Send + 'static) {
        let wrapped = WithRtCatch::new_background(self.sys.clone(), Box::pin(fut));
        self.rt.spawn(name, async move {
            let _ = wrapped.await;
        });
    }

    /// Begin capturing a consistent point-in-time snapshot of explicitly named state slots and
    /// families at a single atomic commit point (never pins history for unrelated states or
    /// future writes).
    pub fn snapshot(&self) -> SnapshotBuilder {
        SnapshotBuilder {
            sys: self.sys.clone(),
            tasks: Vec::new(),
        }
    }

    /// Total bytes currently held by live [`RuntimeSnapshot`] instances on this runtime.
    pub fn snapshot_held_bytes(&self) -> u64 {
        self.sys.snapshot_held_bytes.load(Ordering::Relaxed) as u64
    }

    /// Number of currently live registered families in this runtime.
    pub fn live_family_count(&self) -> usize {
        self.sys.live_family_count()
    }

    /// Number of active key-range window subscriptions registered across this runtime's families.
    #[doc(hidden)]
    pub fn live_window_range_sub_count(&self) -> usize {
        self.sys.live_window_range_sub_count()
    }

    /// Number of native window spec entries currently retained in `NATIVE_WINDOWS` for this runtime.
    #[doc(hidden)]
    pub fn native_window_count(&self) -> usize {
        let sk = self.sys.sys_key();
        NATIVE_WINDOWS.lock().values().filter(|e| e.fam_id.sys == sk).count()
    }

    /// Configured per-sender reservation share percentage for staged `tell` calls.
    pub fn staged_tell_sender_share_pct(&self) -> usize {
        self.sys.staged_tell_sender_share_pct()
    }

    /// Configured combined total reservation share percentage across all senders for staged
    /// `tell` calls.
    pub fn staged_tell_total_share_pct(&self) -> usize {
        self.sys.staged_tell_total_share_pct()
    }

    /// Obtain a read-only handle to the unscoped ordered keyed family of ordinary state slots on this runtime.
    ///
    /// It belongs to no plugin, so it keeps nothing: while the family has no members and no running plugin or module reads
    /// or writes it, a read answers `Gone`. When there are members again, the same handle finds them. A plugin that takes
    /// its handle in `build` (`s.family`) keeps the family, and reads it as empty.
    pub fn family<S: StateKind + Codec>(&self) -> FamilyRead<S> {
        FamilyRead {
            id: self.sys.family_handle_id(S::NAME, &[]),
            _t: PhantomData,
        }
    }

    /// Obtain a read-only handle to a managed scoped ordered keyed state family on this runtime.
    /// Taken outside any plugin, as [`Self::family`].
    pub fn family_in<S: StateKind + Codec>(&self, scope: impl Into<Key>) -> FamilyRead<S> {
        let ns = funga_stroma_core::system::managed_family_ns(&scope.into().to_wire_bytes());
        FamilyRead {
            id: self.sys.family_handle_id(S::NAME, &ns),
            _t: PhantomData,
        }
    }

    /// Mount a top-level native plugin (with the in-module synchronous pass enabled by default).
    /// Derived states are computed synchronously before returning `Ok`; on `Err`, rollback finishes
    /// completely before returning on both real and stepped runtimes.
    pub fn add<P: Plugin>(&self, plugin: P, key: impl Into<Key>) -> Result<(PluginHandle, P::Face), SetupError> {
        self.add_with_mode(plugin, key, PassMode::Enabled)
    }

    pub fn add_with_mode<P: Plugin>(
        &self,
        plugin: P,
        key: impl Into<Key>,
        mode: PassMode,
    ) -> Result<(PluginHandle, P::Face), SetupError> {
        match mount_root(&self.sys, plugin, key.into(), mode) {
            Ok(v) => Ok(v),
            Err(e) => {
                if self.is_stepped() {
                    let _ = self.run_until_settled(2_000);
                }
                Err(e)
            }
        }
    }

    /// Drive a future to completion on this runtime (works on real and stepped runtimes;
    /// returns `Err(CallError::Failed(_))` on wasm32 or single-threaded external seams where
    /// blocking the current thread would deadlock).
    ///
    /// On a stepped runtime also an error, from then on, once a state came back different from what was written
    /// ([`Self::state_faults`]): a test must not pass over that.
    pub fn block_on<F: Future + Send + 'static>(&self, f: F) -> Result<F::Output, CallError>
    where
        F::Output: Send + 'static,
    {
        match &self.mode {
            #[cfg(not(target_arch = "wasm32"))]
            RuntimeMode::Real(_) => {
                let _rg = funga_stroma_core::seam::enter_rt(self.sys.rt.clone());
                let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                Ok(funga_stroma_core::seam::block_on(f))
            }
            RuntimeMode::Stepped(exec, _) => {
                let wrapped = WithRtContext {
                    rt: self.rt.clone(),
                    sys_key: self.sys.sys_key(),
                    fut: Box::pin(f),
                };
                let out = exec.lock().block_on(&self.rt, wrapped);
                if let Some(fault) = self.sys.state_faults().into_iter().next() {
                    return Err(CallError::Failed(fault));
                }
                out.ok_or(CallError::Deadline)
            }
            #[cfg(feature = "host")]
            RuntimeMode::External => {
                #[cfg(target_arch = "wasm32")]
                {
                    drop(f);
                    Err(CallError::Failed(
                        "Runtime::block_on is unsupported on wasm32; await futures on the browser seam".into(),
                    ))
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    if self.rt.is_single_threaded() {
                        drop(f);
                        Err(CallError::Failed(
                            "Runtime::block_on cannot block a single-threaded external seam; drive the seam executor instead".into(),
                        ))
                    } else {
                        let _rg = funga_stroma_core::seam::enter_rt(self.sys.rt.clone());
                        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
                        Ok(funga_stroma_core::seam::block_on(f))
                    }
                }
            }
        }
    }

    /// Explicit quiescence stepping without advancing the virtual clock (no-op in real/external mode).
    pub fn run_until_settled(&self, budget: u64) -> SettleOutcome {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().run_until_settled(budget),
            _ => SettleOutcome::Settled {
                steps: 0,
                pending_timers: 0,
                pending_oneshot_timers: 0,
                pending_periodic_timers: 0,
                pending_replies: self.sys.ledger.outstanding().max(0) as usize,
                refused_timer_waits: self.sys.uncommitted_timer_wait_errors(),
            },
        }
    }

    /// Advance virtual clock by `dt`, firing intermediate timers and settling (no-op in real/external mode).
    pub fn advance_by(&self, dt: Duration, budget: u64) -> SettleOutcome {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().advance_by(dt, budget),
            _ => SettleOutcome::Settled {
                steps: 0,
                pending_timers: 0,
                pending_oneshot_timers: 0,
                pending_periodic_timers: 0,
                pending_replies: self.sys.ledger.outstanding().max(0) as usize,
                refused_timer_waits: self.sys.uncommitted_timer_wait_errors(),
            },
        }
    }

    /// Jump virtual clock to next live timer and settle (no-op in real/external mode).
    pub fn advance_to_next_timer(&self, budget: u64) -> (bool, SettleOutcome) {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().advance_to_next_timer(budget),
            _ => (
                false,
                SettleOutcome::Settled {
                    steps: 0,
                    pending_timers: 0,
                    pending_oneshot_timers: 0,
                    pending_periodic_timers: 0,
                    pending_replies: self.sys.ledger.outstanding().max(0) as usize,
                    refused_timer_waits: self.sys.uncommitted_timer_wait_errors(),
                },
            ),
        }
    }

    /// Advance virtual clock to the next pending timer without stepping (returns false if none or non-stepped mode).
    pub fn advance(&self) -> bool {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().advance(),
            _ => false,
        }
    }

    pub fn next_timer_deadline(&self) -> Option<Instant> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().next_timer_deadline(),
            _ => None,
        }
    }

    pub fn pending_oneshot_timers(&self) -> usize {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().pending_oneshot_timers(),
            _ => 0,
        }
    }

    pub fn pending_periodic_timers(&self) -> usize {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().pending_periodic_timers(),
            _ => 0,
        }
    }

    pub fn next_oneshot_timer_deadline(&self) -> Option<Instant> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().next_oneshot_timer_deadline(),
            _ => None,
        }
    }

    pub fn next_periodic_timer_deadline(&self) -> Option<Instant> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().next_periodic_timer_deadline(),
            _ => None,
        }
    }

    /// Install an await-point crash-injection hook on stepped runtimes.
    /// Fires whenever a native async handler or WASM module suspends at or resumes from an await point.
    pub fn set_await_hook(
        &self,
        hook: impl Fn(&funga_stroma_core::AwaitPoint) -> funga_stroma_core::CrashAction + Send + Sync + 'static,
    ) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().set_await_hook(hook);
        }
    }

    pub fn clear_await_hook(&self) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().clear_await_hook();
        }
    }

    pub fn await_points(&self) -> Vec<funga_stroma_core::AwaitPoint> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().await_points(),
            _ => Vec::new(),
        }
    }

    pub fn clear_await_points(&self) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().clear_await_points();
        }
    }

    pub fn injected_crashes(&self) -> u64 {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().injected_crashes(),
            _ => 0,
        }
    }

    pub fn set_now(&self, t: Instant) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().set_now(t);
        }
    }

    pub fn enable_trace(&self, on: bool) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().record_trace = on;
        }
    }

    pub fn record_event(&self, kind: impl Into<String>, detail: impl Into<String>) {
        if let RuntimeMode::Stepped(exec, _) = &self.mode {
            exec.lock().record_event(kind, detail);
        }
    }

    pub fn trace_events(&self) -> Vec<TraceEvent> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().events.clone(),
            _ => Vec::new(),
        }
    }

    pub fn trace(&self) -> Vec<usize> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().trace.clone(),
            _ => Vec::new(),
        }
    }

    pub fn trace_jsonl(&self) -> String {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().trace_jsonl(),
            _ => String::new(),
        }
    }

    pub fn live_tasks(&self) -> Vec<String> {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().live_tasks(),
            _ => Vec::new(),
        }
    }

    /// Number of currently live tasks on this runtime's executor (stepped and real runtimes).
    pub fn live_task_count(&self) -> usize {
        match &self.mode {
            #[cfg(not(target_arch = "wasm32"))]
            RuntimeMode::Real(sched) => sched.live_task_count(),
            RuntimeMode::Stepped(exec, _) => exec.lock().live_tasks().len(),
            #[cfg(feature = "host")]
            RuntimeMode::External => 0,
        }
    }

    pub fn run_until_idle(&self, max_steps: u64) -> u64 {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().run_until_idle(max_steps),
            _ => 0,
        }
    }

    pub fn run_ready(&self, max_steps: u64) -> u64 {
        match &self.mode {
            RuntimeMode::Stepped(exec, _) => exec.lock().run_ready(max_steps),
            _ => 0,
        }
    }

    /// Tear down a mounted plugin cleanly (works on real, stepped, and single-threaded external seams).
    pub fn remove(&self, handle: PluginHandle) {
        if cfg!(target_arch = "wasm32") || (self.rt.is_single_threaded() && !self.is_stepped()) {
            handle.remove();
        } else {
            let _ = self.block_on(handle.remove_async());
        }
    }

    /// Async plugin teardown usable on any runtime, including `wasm32` / browser seams.
    pub async fn remove_async(&self, handle: PluginHandle) {
        handle.remove_async().await;
    }

    pub fn check_invariants(&self) -> Vec<String> {
        self.sys.check_invariants()
    }

    /// The states that came back different from what was written, a line for each kind: what their codec leaves out is lost with
    /// every handler. Looked for at each write on a stepped runtime, and at the first [`funga_stroma_core::state_check::FIRST_COMMITS`]
    /// of each kind in a debug build of a real one. [`Self::check_invariants`] names them too.
    pub fn state_faults(&self) -> Vec<String> {
        self.sys.state_faults()
    }

    /// The kinds of states written so far of which only the bytes could be compared, as their types have no `==`. Derive
    /// `PartialEq` for them.
    pub fn states_without_comparison(&self) -> Vec<&'static str> {
        self.sys.states_without_comparison()
    }

    /// Receiver decode failures recorded on slots of `kind`.
    pub fn slot_decode_failures(&self, kind: &str) -> u64 {
        self.sys.slot_decode_failures(kind)
    }

    /// Receiver decode failures recorded on the specific `(kind, key_bytes)` slot.
    pub fn slot_decode_failures_key(&self, kind: &str, key_bytes: &[u8]) -> u64 {
        self.sys.slot_decode_failures_key(kind, key_bytes)
    }

    /// Total receiver decode failures across all slots in this runtime.
    pub fn total_decode_failures(&self) -> u64 {
        self.sys.total_decode_failures()
    }

    /// Per-slot runtime facts snapshot (kind, shape, decode failures, no-op publishes).
    pub fn slot_facts(&self) -> Vec<funga_stroma_core::SlotFacts> {
        self.sys.slot_facts()
    }

    /// Bounded diagnostic log of receiver decode failure entries (each naming the failing kind).
    pub fn decode_failure_logs(&self) -> Vec<String> {
        self.sys.decode_failure_logs()
    }

    /// Number of violations where a handler waited on a timer (`funga_stroma::sleep`
    /// or `funga_stroma::sleep_periodic`) while holding uncommitted staged writes, sends, spawns, or group
    /// state.
    pub fn uncommitted_timer_wait_errors(&self) -> u64 {
        self.sys.uncommitted_timer_wait_errors()
    }

    /// Bounded diagnostic log of uncommitted-timer-wait errors.
    pub fn uncommitted_timer_wait_logs(&self) -> Vec<String> {
        self.sys.uncommitted_timer_wait_logs()
    }

    /// Alias of [`Runtime::uncommitted_timer_wait_errors`].
    pub fn uncommitted_periodic_wait_errors(&self) -> u64 {
        self.sys.uncommitted_periodic_wait_errors()
    }

    /// Alias of [`Runtime::uncommitted_timer_wait_logs`].
    pub fn uncommitted_periodic_wait_logs(&self) -> Vec<String> {
        self.sys.uncommitted_periodic_wait_logs()
    }

    /// Number of staged one-way sends that failed at commit time (e.g. target stopped/gone while
    /// the sending handler ran).
    pub fn commit_send_failures(&self) -> u64 {
        self.sys.commit_send_failures()
    }

    /// Bounded diagnostic log of commit-time staged-send delivery failures.
    pub fn commit_send_failure_logs(&self) -> Vec<String> {
        self.sys.commit_send_failure_logs()
    }

    /// Handler decline: how many inputs were declined and parked, how many parked
    /// inputs were offered again, and how many declines were refused (answered `Full`).
    pub fn decline_counts(&self) -> DeclineCounts {
        DeclineCounts {
            declined: self.sys.declines.load(Ordering::Relaxed),
            reoffered: self.sys.decline_reoffers.load(Ordering::Relaxed),
            refused: self.sys.declines_refused.load(Ordering::Relaxed),
        }
    }

    /// Handler decline: why the last declines (up to 256) were refused.
    pub fn decline_refusals(&self) -> Vec<String> {
        self.sys.decline_refusal_logs.lock().iter().cloned().collect()
    }

    /// Handlers that met a full queue and may have lost something by it: handler, kind of the target, how often. Empty: nothing
    /// was lost that way by any native handler. Counted are:
    /// - a send or an `ask` that was answered `Full` in a handler that ended well all the same: it keeps the message itself, or tells its
    ///   asker, or loses it;
    /// - a handler that ended with `Full` (or a refused decline) where nobody waits for its answer: a one-way message, an event or a
    ///   change of state that it was run for, and that is not offered again.
    ///
    /// A decline that is offered again is neither. The first of each pair is logged. A module counts its own refused sends.
    pub fn full_passed_over(&self) -> Vec<(String, String, u64)> {
        self.sys
            .full_passed_over
            .lock()
            .iter()
            .map(|((h, t), n)| (h.clone(), t.clone(), *n))
            .collect()
    }

    /// The posts ([`crate::Post`]) there are, the fullest first: from whom, to where, how many wait and for how long.
    pub fn posts(&self) -> Vec<crate::PostFacts> {
        self.sys.posts()
    }

    /// Handler decline: group members parked right now, each with a declined input first
    /// in its queue.
    pub fn parked_inputs(&self) -> usize {
        self.sys.parked_on.lock().len()
    }

    /// Per-actor runtime facts snapshot (including `staged_suspensions` and `max_staged_suspensions`).
    pub fn actor_facts(&self) -> Vec<funga_stroma_core::ActorFacts> {
        self.sys.actor_facts()
    }

    /// Highest `staged_suspensions` count observed on any live actor in this runtime.
    pub fn max_staged_suspensions(&self) -> u64 {
        self.sys.max_staged_suspensions()
    }

    /// Settled outside-handler family inspection: reads all `(key, value)` pairs in
    /// `S::Key: Ord` order after `run_until_settled()`. Returns empty if called inside a handler turn.
    pub fn family_values<S: StateKind + Codec>(&self, fam: impl Into<FamilyRead<S>>) -> Vec<(S::Key, S)>
    where
        S::Key: Ord + Clone,
    {
        self.try_family_values(fam).unwrap_or_default()
    }

    /// Fallible settled outside-handler family inspection.
    /// Returns `Err(CallError::Failed(...))` if called inside an active handler turn (`current_actor() != 0`).
    pub fn try_family_values<S: StateKind + Codec>(
        &self,
        fam: impl Into<FamilyRead<S>>,
    ) -> Result<Vec<(S::Key, S)>, CallError>
    where
        S::Key: Ord + Clone,
    {
        if funga_stroma_core::seam::current_actor() != 0 {
            return Err(CallError::Failed(
                "`Runtime::try_family_values` is a settled test-driver helper; inside a handler await `fam.range_limited(..).await` or wire `Window<S>`".into(),
            ));
        }
        let fr: FamilyRead<S> = fam.into();
        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
        fr.sync_try_range_values_dir_internal(.., usize::MAX, false)
    }

    /// Settled outside-handler single-key family lookup.
    pub fn family_get<S: StateKind + Codec>(
        &self,
        fam: impl Into<FamilyRead<S>>,
        key: impl IntoKey<S::Key>,
    ) -> Option<S> {
        self.try_family_get(fam, key).ok().flatten()
    }

    /// Fallible settled outside-handler single-key family lookup.
    pub fn try_family_get<S: StateKind + Codec>(
        &self,
        fam: impl Into<FamilyRead<S>>,
        key: impl IntoKey<S::Key>,
    ) -> Result<Option<S>, CallError> {
        if funga_stroma_core::seam::current_actor() != 0 {
            return Err(CallError::Failed(
                "`Runtime::try_family_get` is a settled test-driver helper; inside a handler await `fam.try_get_value(&k).await`".into(),
            ));
        }
        let fr: FamilyRead<S> = fam.into();
        let k = key.into_key();
        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
        fr.sync_try_get_internal(&k)
    }

    /// Settled outside-handler ordered family key list.
    pub fn family_keys<S: StateKind + Codec>(&self, fam: impl Into<FamilyRead<S>>) -> Vec<S::Key>
    where
        S::Key: Ord,
    {
        if funga_stroma_core::seam::current_actor() != 0 {
            return Vec::new();
        }
        let fr: FamilyRead<S> = fam.into();
        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
        fr.sync_try_keys_limited_internal(.., usize::MAX).unwrap_or_default()
    }

    /// Settled outside-handler family length.
    pub fn family_len<S: StateKind + Codec>(&self, fam: impl Into<FamilyRead<S>>) -> usize {
        if funga_stroma_core::seam::current_actor() != 0 {
            return 0;
        }
        let fr: FamilyRead<S> = fam.into();
        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
        fr.sync_try_len_internal().unwrap_or(0)
    }

    /// Settled outside-handler monotonic log inspection.
    pub fn log_entries<S: StateKind<Key = u64> + Codec>(&self, log: impl Into<LogRead<S>>) -> Vec<(u64, S)> {
        if funga_stroma_core::seam::current_actor() != 0 {
            return Vec::new();
        }
        let lr: LogRead<S> = log.into();
        let _sg = funga_stroma_core::seam::enter_sys(self.sys.sys_key());
        lr.family
            .sync_try_range_values_dir_internal(.., usize::MAX, false)
            .unwrap_or_default()
    }

    /// End the runtime now, as the drop of the last handle does, whoever still holds one.
    ///
    /// A poll that runs is finished (a module's is interrupted), and no other begins. An actor or a task that waits is dropped
    /// where it stands: a handler that had not finished has written and sent nothing. Actors get no last message. Then what
    /// they captured is dropped. Whoever outside waits for an answer is told as when an actor is stopped: `NoReply` if a handler
    /// was at it, `Gone("the runtime has ended")` if not, and so is who asks later.
    ///
    /// On a real runtime all this is on the last of its own threads, and this call comes back at once: wait with
    /// [`Self::end_watch`] if you need it done (a file removed, a child ended) before you go on or leave `main`. A stepped
    /// runtime does it here, or at the end of the step that runs, if it is called from inside.
    pub fn shutdown(&self) {
        self.mode.end(&self.sys);
    }
}

fn format_panic_payload(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

fn mount_root<P: Plugin>(
    sys: &System,
    plugin: P,
    key: Key,
    mode: PassMode,
) -> Result<(PluginHandle, P::Face), SetupError> {
    let pass = NativePassEngine::new(sys.clone());
    let label = format!("root:{}[{key}]", std::any::type_name::<P>());
    let start_gate = SetupStartGate::new();
    let inner = NativeSetupInner::new(
        sys.clone(),
        sys.root,
        &label,
        pass.clone(),
        mode,
        Some(start_gate.clone()),
    );
    let mut setup = Setup {
        pass_mode: mode,
        errors: Vec::new(),
        imp: inner,
    };
    // Wrap `Plugin::build` inside an atomic init transaction and panic boundary so nothing staged
    // during `build` hits any live slot unless `build`, pass-graph acyclicity, and setup validation
    // all succeed. On any `Err` or panic, discard the init transaction and leave exported/placeholder
    // slots in `Status::Failed` with no visible published value.
    let init_txn = Arc::new(Mutex::new(funga_stroma_core::WriteTxn::new(0)));
    let build_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
        let _ag = funga_stroma_core::seam::enter_actor(0);
        let _ssg = funga_stroma_core::seam::enter_setup_scope(setup.imp.scope);
        let _tg = funga_stroma_core::seam::enter_txn(sys.sys_key(), init_txn.clone());
        plugin.build(key, &mut setup)
    }));
    let face = match build_res {
        Ok(Ok(f)) => f,
        Ok(Err(err)) => {
            let reason = err.to_string();
            drop(init_txn);
            let handle = setup.imp.finish(label);
            handle.rollback_and_remove_failed(&reason);
            return Err(err);
        }
        Err(payload) => {
            let pmsg = format_panic_payload(payload);
            let err = SetupError::new(
                &label,
                format!("plugin build panicked: {pmsg}"),
                "return `Err(SetupError)` instead of panicking during `Plugin::build`",
            );
            let reason = err.to_string();
            drop(init_txn);
            let handle = setup.imp.finish(label);
            handle.rollback_and_remove_failed(&reason);
            return Err(err);
        }
    };
    if let Err(cyc) = pass.check_acyclic() {
        setup.errors.push(SetupError::new(
            "pass graph",
            cyc,
            "remove the cycle between synchronous handlers",
        ));
    }
    if let Some(first_err) = setup.errors.into_iter().next() {
        let reason = first_err.to_string();
        drop(init_txn);
        let handle = setup.imp.finish(label);
        handle.rollback_and_remove_failed(&reason);
        return Err(first_err);
    }
    let scope = setup.imp.scope;
    let mode_final = setup.imp.pass_mode;
    let building = setup.imp.keep_building();
    let handle = setup.imp.finish(label);
    let txn = std::mem::replace(&mut *init_txn.lock(), funga_stroma_core::WriteTxn::new(0));
    sys.commit_txn(txn);
    start_gate.publish(sys);
    drop(building);
    if mode_final == PassMode::Enabled {
        // Derived states are computed synchronously before reporting ready.
        pass.run_initial_pass_sync();
        pass.ensure_started(scope);
    }
    start_gate.open();
    Ok((handle, face))
}

/// Future wrapper that enters `rt` and `sys_key` as thread-local active context on every poll
/// without catching panics (used by `Runtime::block_on`).
struct WithRtContext<F> {
    rt: funga_stroma_core::Rt,
    sys_key: u64,
    fut: F,
}

impl<F: Future + Unpin> Future for WithRtContext<F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let _g = funga_stroma_core::seam::enter_rt_ref(&this.rt);
        let _sg = funga_stroma_core::seam::enter_sys(this.sys_key);
        Pin::new(&mut this.fut).poll(cx)
    }
}

/// Binds an actor's [`funga_stroma_core::turn::Turn`] on the thread for every poll of its handler,
/// so the handler's sends reach their resolved targets without a lookup.
struct TurnBound<'t, F> {
    turn: &'t funga_stroma_core::turn::Turn,
    fut: F,
}

impl<F: Future + Unpin> Future for TurnBound<'_, F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let turn = self.turn;
        let _tu = funga_stroma_core::turn::enter(turn);
        Pin::new(&mut self.fut).poll(cx)
    }
}

/// Future wrapper that enters `rt`, `sys_key`, `actor_id`, read snapshot, and `WriteTxn` as
/// thread-local active context on every poll, catches panics (symmetric with sync `catch_unwind`),
/// and reports await-point suspend/resume hooks for crash injection.
struct WithRtCatch<F> {
    sys: System,
    rt: funga_stroma_core::Rt,
    sys_key: u64,
    actor_id: u64,
    target_name: String,
    txn: Option<Arc<Mutex<funga_stroma_core::WriteTxn>>>,
    await_index: u64,
    suspended: bool,
    fut: F,
}

impl<F> WithRtCatch<F> {
    fn new_actor(
        sys: System,
        target_name: String,
        actor_id: u64,
        txn: Arc<Mutex<funga_stroma_core::WriteTxn>>,
        fut: F,
    ) -> Self {
        let rt = sys.rt.clone();
        let sys_key = sys.sys_key();
        Self {
            sys,
            rt,
            sys_key,
            actor_id,
            target_name,
            txn: Some(txn),
            await_index: 0,
            suspended: false,
            fut,
        }
    }

    fn new_background(sys: System, fut: F) -> Self {
        let rt = sys.rt.clone();
        let sys_key = sys.sys_key();
        Self {
            sys,
            rt,
            sys_key,
            actor_id: 0,
            target_name: String::new(),
            txn: None,
            await_index: 0,
            suspended: false,
            fut,
        }
    }
}

impl<F> Drop for WithRtCatch<F> {
    fn drop(&mut self) {
        if self.actor_id != 0
            && let Some(rec) = self.sys.actors.lock().get(&self.actor_id).cloned()
        {
            rec.health.staged_suspensions.store(0, Ordering::Relaxed);
        }
    }
}

impl<F: Future + Unpin> Future for WithRtCatch<F> {
    type Output = Result<F::Output, String>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        if self.suspended && self.actor_id != 0 {
            self.suspended = false;
            if let funga_stroma_core::CrashAction::Crash(reason) = self.rt.on_await_point(
                &self.target_name,
                self.actor_id,
                self.await_index,
                funga_stroma_core::AwaitPointKind::TaskResume,
                "",
            ) {
                if let Some(rec) = self.sys.actors.lock().get(&self.actor_id).cloned() {
                    rec.health.staged_suspensions.store(0, Ordering::Relaxed);
                }
                return Poll::Ready(Err(format!("injected await-point crash: {reason}")));
            }
        }
        let this = &mut *self;
        let _g = funga_stroma_core::seam::enter_rt_ref(&this.rt);
        let _sg = funga_stroma_core::seam::enter_sys(this.sys_key);
        let _ag = funga_stroma_core::seam::enter_actor(this.actor_id);
        let _tg = this
            .txn
            .as_ref()
            .map(|t| funga_stroma_core::seam::enter_txn(this.sys_key, t.clone()));
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Pin::new(&mut this.fut).poll(cx))) {
            Ok(Poll::Ready(v)) => {
                if this.actor_id != 0
                    && let Some(rec) = this.sys.actors.lock().get(&this.actor_id).cloned()
                {
                    rec.health.staged_suspensions.store(0, Ordering::Relaxed);
                }
                Poll::Ready(Ok(v))
            }
            Ok(Poll::Pending) => {
                if this.actor_id != 0 {
                    if let Some(txn_arc) = &this.txn {
                        let has_staged = {
                            let mut t = txn_arc.lock();
                            if t.uncommitted_timer_summary().is_some() {
                                t.staged_suspensions = t.staged_suspensions.saturating_add(1);
                                true
                            } else {
                                false
                            }
                        };
                        if has_staged && let Some(rec) = this.sys.actors.lock().get(&this.actor_id).cloned() {
                            let cur = rec
                                .health
                                .staged_suspensions
                                .fetch_add(1, Ordering::Relaxed)
                                .saturating_add(1);
                            rec.health.max_staged_suspensions.fetch_max(cur, Ordering::Relaxed);
                        }
                    }
                    this.await_index = this.await_index.saturating_add(1);
                    this.suspended = true;
                    if let funga_stroma_core::CrashAction::Crash(reason) = this.rt.on_await_point(
                        &this.target_name,
                        this.actor_id,
                        this.await_index,
                        funga_stroma_core::AwaitPointKind::TaskSuspend,
                        "",
                    ) {
                        if let Some(rec) = this.sys.actors.lock().get(&this.actor_id).cloned() {
                            rec.health.staged_suspensions.store(0, Ordering::Relaxed);
                        }
                        return Poll::Ready(Err(format!("injected await-point crash: {reason}")));
                    }
                }
                Poll::Pending
            }
            Err(e) => {
                if this.actor_id != 0
                    && let Some(rec) = this.sys.actors.lock().get(&this.actor_id).cloned()
                {
                    rec.health.staged_suspensions.store(0, Ordering::Relaxed);
                }
                Poll::Ready(Err(funga_stroma_core::func::runner::panic_msg(&e)))
            }
        }
    }
}

struct TimerSleepNativeFut {
    dur: Duration,
    class: funga_stroma_core::seam::TimerClass,
    inner: Option<funga_stroma_core::seam::SleepFut>,
    done: bool,
}

impl Future for TimerSleepNativeFut {
    type Output = Result<(), CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(CallError::Failed("sleep future polled after completion".into())));
        }
        // Refuse if this handler currently holds uncommitted staged writes, sends, spawns, or group
        // state in its active `WriteTxn` on any timer wait (`funga_stroma::sleep` or
        // `funga_stroma::sleep_periodic`).
        let sys_key = funga_stroma_core::seam::current_sys();
        if sys_key != 0
            && let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys_key)
            && let Some(summary) = txn_arc.lock().uncommitted_timer_summary()
        {
            self.done = true;
            self.inner = None;
            let actor_id = funga_stroma_core::seam::current_actor();
            let msg = if let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key) {
                let rec_opt = if actor_id != 0 {
                    sys.actors.lock().get(&actor_id).cloned()
                } else {
                    None
                };
                let actor_label = rec_opt
                    .as_ref()
                    .map(|r| {
                        let scope_name = sys.scope_name(r.scope).unwrap_or_else(|| "native".to_string());
                        format!("native module `{scope_name}` handler `{}` (id={actor_id})", r.name)
                    })
                    .unwrap_or_else(|| format!("native handler id={actor_id}"));
                let m = sys.record_uncommitted_timer_wait(&actor_label, self.class, &summary);
                if let Some(rec) = rec_opt {
                    rec.health.errors.fetch_add(1, Ordering::Relaxed);
                    *rec.health.last_error.lock() = Some(m.clone());
                }
                m
            } else {
                format!(
                    "handler waited on a timer while holding uncommitted writes/sends ({summary}); use `Setup::every` / `Setup::after` / `funga_stroma::after` instead"
                )
            };
            return Poll::Ready(Err(CallError::Failed(msg)));
        }
        if self.inner.is_none() {
            if sys_key != 0
                && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
                && let Err(e) = sys.check_current_service("core/Now@1")
            {
                self.done = true;
                return Poll::Ready(Err(e));
            }
            if let Some(rt) = funga_stroma_core::seam::current_rt() {
                self.inner = Some(match self.class {
                    funga_stroma_core::seam::TimerClass::OneShot => rt.sleep(self.dur),
                    funga_stroma_core::seam::TimerClass::Periodic => rt.sleep_periodic(self.dur),
                });
            } else {
                #[cfg(not(target_arch = "wasm32"))]
                {
                    std::thread::sleep(self.dur);
                    self.done = true;
                    return Poll::Ready(Ok(()));
                }
                #[cfg(target_arch = "wasm32")]
                {
                    self.done = true;
                    return Poll::Ready(Err(CallError::Gone(
                        "no active runtime clock on this thread for sleep".into(),
                    )));
                }
            }
        }
        if let Some(fut) = self.inner.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    self.done = true;
                    Poll::Ready(Ok(()))
                }
                Poll::Pending => Poll::Pending,
            }
        } else {
            self.done = true;
            Poll::Ready(Ok(()))
        }
    }
}

/// Native async sleep backed by the active runtime's `Rt::sleep` (virtual clock in stepped mode,
/// real timer in real mode). Fails explicitly and logs if called while holding
/// uncommitted staged writes, sends, spawns, or group state in the active `WriteTxn`.
pub fn sleep_native(d: Duration) -> Pin<Box<dyn Future<Output = Result<(), CallError>> + Send + 'static>> {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
        && let Err(e) = sys.check_current_service("core/Now@1")
    {
        return Box::pin(std::future::ready(Err(e)));
    }
    Box::pin(TimerSleepNativeFut {
        dur: d,
        class: funga_stroma_core::seam::TimerClass::OneShot,
        inner: None,
        done: false,
    })
}

/// Native periodic async sleep (`TimerClass::Periodic`). Fails explicitly and logs
/// if called while holding uncommitted staged writes, sends, spawns, or group state.
pub fn sleep_periodic_native(d: Duration) -> Pin<Box<dyn Future<Output = Result<(), CallError>> + Send + 'static>> {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
        && let Err(e) = sys.check_current_service("core/Now@1")
    {
        return Box::pin(std::future::ready(Err(e)));
    }
    Box::pin(TimerSleepNativeFut {
        dur: d,
        class: funga_stroma_core::seam::TimerClass::Periodic,
        inner: None,
        done: false,
    })
}

fn try_spawn_after_actor<M>(
    sys: System,
    scope: ScopeId,
    delay: Duration,
    target: To<M>,
    msg: M,
    start_gate: &Option<Arc<SetupStartGate>>,
) -> Result<ActorRef, CallError>
where
    M: RequestKind + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    let rec = sys.new_actor(&format!("after<{}>({}ms)", M::NAME, delay.as_millis()), scope);
    let actor_id = rec.id;
    if rec.stop.is_set() {
        rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted("scope stopped".into()));
        sys.actor_finished(&rec, None);
        sys.reclaim_actor(&rec);
        return Err(CallError::Stopped);
    }
    let rec2 = rec.clone();
    let label = rec.name.clone();
    let (sys_start, rec_start) = (sys.clone(), rec.clone());
    let gate_token = prepare_setup_gate(start_gate, &sys, &rec);
    if let Err(e) = sys_start.spawn_owned(&rec.name, scope, false, async move {
        if !wait_setup_gate(gate_token, &sys, &rec2).await {
            return;
        }
        rec2.running.store(true, Ordering::SeqCst);
        let mut stopw = rec2.stop.wait();
        let tick = sys.rt.sleep(delay);
        match (Select2 { a: &mut stopw, b: tick }).await {
            Either::Left(()) => {}
            Either::Right(()) => {
                if !rec2.stop.is_set() {
                    let sent = {
                        let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        target.try_send(msg)
                    };
                    if let Err(e) = sent
                        && !matches!(e, CallError::Stopped | CallError::Gone(_))
                    {
                        sys.record_commit_send_failure(actor_id, 0, &label, &e);
                    }
                }
            }
        }
        rec2.running.store(false, Ordering::SeqCst);
        sys.actor_finished(&rec2, None);
    }) {
        // A timer that cannot be placed is an error to the caller, never dropped.
        let _ = rec_start.on_stop.lock().take();
        rec_start.set_ending(funga_stroma_core::ActorEnding::NeverStarted(e.reason.clone()));
        sys_start.actor_finished(&rec_start, Some(e.reason.clone()));
        sys_start.reclaim_actor(&rec_start);
        return Err(CallError::Failed(e.reason));
    }
    Ok(ActorRef {
        id: actor_id,
        pass_node: None,
    })
}

fn try_spawn_named_after_actor<M>(
    sys: System,
    scope: ScopeId,
    key: String,
    delay: Duration,
    target: To<M>,
    msg: M,
) -> Result<ActorRef, CallError>
where
    M: RequestKind + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    let rec = sys.new_actor(&format!("after<{}>[{key}]({}ms)", M::NAME, delay.as_millis()), scope);
    let actor_id = rec.id;
    if rec.stop.is_set() {
        rec.set_ending(funga_stroma_core::ActorEnding::NeverStarted("scope stopped".into()));
        sys.actor_finished(&rec, None);
        sys.reclaim_actor(&rec);
        return Err(CallError::Stopped);
    }
    let timer_gen = sys.arm_named_timer(scope, &key, rec.clone());
    let rec2 = rec.clone();
    let label = rec.name.clone();
    let (sys_start, rec_start, key_start) = (sys.clone(), rec.clone(), key.clone());
    if let Err(e) = sys_start.spawn_owned(&rec.name, scope, false, async move {
        rec2.running.store(true, Ordering::SeqCst);
        let mut stopw = rec2.stop.wait();
        let tick = sys.rt.sleep(delay);
        match (Select2 { a: &mut stopw, b: tick }).await {
            Either::Left(()) => {}
            Either::Right(()) => {
                // Remove our own key slot before delivering so a re-arming handler never races
                // with cleanup, guarded by monotonic generation `timer_gen`.
                sys.finish_named_timer(scope, &key, timer_gen);
                if !rec2.stop.is_set() {
                    let sent = {
                        let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
                        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
                        let _ag = funga_stroma_core::seam::enter_actor(actor_id);
                        target.try_send(msg)
                    };
                    if let Err(e) = sent
                        && !matches!(e, CallError::Stopped | CallError::Gone(_))
                    {
                        sys.record_commit_send_failure(actor_id, 0, &label, &e);
                    }
                }
            }
        }
        sys.finish_named_timer(scope, &key, timer_gen);
        rec2.running.store(false, Ordering::SeqCst);
        sys.actor_finished(&rec2, None);
        sys.reclaim_actor(&rec2);
    }) {
        // A timer that cannot be placed is an error to the caller, never dropped,
        // and leaves no entry behind (`cancel_timer` must not report it armed).
        sys_start.finish_named_timer(scope, &key_start, timer_gen);
        rec_start.set_ending(funga_stroma_core::ActorEnding::NeverStarted(e.reason.clone()));
        sys_start.actor_finished(&rec_start, Some(e.reason.clone()));
        sys_start.reclaim_actor(&rec_start);
        return Err(CallError::Failed(e.reason));
    }
    Ok(ActorRef {
        id: actor_id,
        pass_node: None,
    })
}

fn current_timer_scope(sys: &System, actor_id: u64) -> ScopeId {
    let setup_scope = funga_stroma_core::seam::current_setup_scope();
    if setup_scope != 0 {
        return setup_scope;
    }
    if actor_id != 0 {
        // Use the plugin scope (`r.scope`, not per-actor `r.own_scope`) so a watcher actor and a
        // tick handler inside the same plugin share one named-timer namespace.
        sys.actors.lock().get(&actor_id).map(|r| r.scope).unwrap_or(sys.root)
    } else {
        sys.root
    }
}

/// Schedule (or replace) a named one-shot delayed message delivery from inside a handler.
/// Arming the same `key` again within the plugin scope atomically replaces and cancels any
/// earlier pending timer under that `key`. Inside an active handler `WriteTxn`, the replacement is
/// staged and takes effect only when the handler commits cleanly.
pub fn after_native<M>(key: &str, delay: Duration, target: To<M>, msg: M) -> Result<(), CallError>
where
    M: RequestKind + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    let (sys, _core) = funga_stroma_core::system::resolve_follow_handle(target.id)?;
    sys.check_current_service("core/Now@1")?;
    let actor_id = funga_stroma_core::seam::current_actor();
    let scope = current_timer_scope(&sys, actor_id);
    let key_owned = key.to_string();
    if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
        let mut msg_opt = Some(msg);
        let mut txn = txn_arc.lock();
        txn.set_staged_named_timer(scope, key_owned.clone(), true);
        txn.stage_spawn(Box::new(move || {
            if let Some(m) = msg_opt.take()
                && let Err(e) = try_spawn_named_after_actor(sys.clone(), scope, key_owned, delay, target, m)
            {
                sys.record_commit_send_failure(actor_id, 0, &format!("after<{}>", M::NAME), &e);
            }
        }));
        return Ok(());
    }
    try_spawn_named_after_actor(sys, scope, key_owned, delay, target, msg).map(|_| ())
}

/// [`crate::at_commit`].
pub fn at_commit_native(f: impl FnOnce() + Send + 'static) {
    let sys_key = funga_stroma_core::seam::current_sys();
    let Some(txn) = funga_stroma_core::seam::current_txn(sys_key) else {
        return f();
    };
    let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key) else {
        return f();
    };
    let actor_id = funga_stroma_core::seam::current_actor();
    // It runs when there is no handler any more, so not as its actor. Whose grants it may use stays the same.
    let mut owner = sys.owner_of(current_timer_scope(&sys, actor_id));
    let staged = Box::new(move || {
        let _sg = funga_stroma_core::seam::enter_sys(sys.sys_key());
        let _rt = funga_stroma_core::seam::enter_rt_ref(&sys.rt);
        let _ag = funga_stroma_core::seam::enter_actor(0);
        let _o = owner.enter();
        if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
            let why = CallError::Crashed(format_panic_payload(panic));
            sys.record_commit_send_failure(actor_id, 0, "stroma::at_commit", &why);
        }
    });
    txn.lock().stage_at_commit(staged);
}

/// Cancel a pending named handler timer previously armed with [`after_native`] under `key`.
/// Inside an active handler `WriteTxn`, cancellation is staged so rollback leaves any prior live
/// timer intact.
pub fn cancel_timer_native(key: &str) -> Result<bool, CallError> {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key == 0 {
        return Err(CallError::Gone(
            "no active runtime on this thread for cancel_timer".into(),
        ));
    }
    let sys = funga_stroma_core::system::resolve_sys(sys_key)?;
    let actor_id = funga_stroma_core::seam::current_actor();
    let scope = current_timer_scope(&sys, actor_id);
    let key_owned = key.to_string();
    if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys.sys_key()) {
        let mut txn = txn_arc.lock();
        let was_armed = match txn.staged_named_timer(scope, &key_owned) {
            Some(v) => v,
            None => sys.has_named_timer(scope, &key_owned),
        };
        txn.set_staged_named_timer(scope, key_owned.clone(), false);
        let sys2 = sys.clone();
        txn.stage_spawn(Box::new(move || {
            let _ = sys2.cancel_named_timer(scope, &key_owned);
        }));
        return Ok(was_armed);
    }
    Ok(sys.cancel_named_timer(scope, &key_owned))
}

/// Plain monotonic reading. With no runtime bound to the thread it is the process clock that
/// every native runtime reads (never a made-up `0`).
pub fn now_native_ns() -> u64 {
    match funga_stroma_core::seam::with_current_rt(|rt| rt.now().0) {
        Some(t) => t,
        None => unbound_now_ns(),
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn unbound_now_ns() -> u64 {
    funga_stroma_core::seam::process_clock_ns()
}

/// A `wasm32` host has no process clock to fall back on.
#[cfg(target_arch = "wasm32")]
fn unbound_now_ns() -> u64 {
    0
}

#[cfg(not(target_arch = "wasm32"))]
fn unbound_wall_now_ns() -> i64 {
    funga_stroma_core::seam::system_wall_now_ns()
}

#[cfg(target_arch = "wasm32")]
fn unbound_wall_now_ns() -> i64 {
    0
}

pub fn try_now_native_ns() -> Result<u64, CallError> {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
    {
        sys.check_current_service("core/Now@1")?;
    }
    if let Some(t) = funga_stroma_core::seam::with_current_rt(|rt| rt.now().0) {
        Ok(t)
    } else {
        Err(CallError::Gone("no active runtime clock on this thread".into()))
    }
}

/// Native wall-clock reading in nanoseconds since Unix epoch.
/// With no runtime bound to the thread: the system time of day, as native runtimes read it.
pub fn wall_now_native_ns() -> i64 {
    match funga_stroma_core::seam::with_current_rt(|rt| rt.wall_now_ns()) {
        Some(t) => t,
        None => unbound_wall_now_ns(),
    }
}

/// Fallible native wall-clock reading in nanoseconds since Unix epoch.
pub fn try_wall_now_native_ns() -> Result<i64, CallError> {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
    {
        sys.check_current_service("core/Now@1")?;
    }
    if let Some(t) = funga_stroma_core::seam::with_current_rt(|rt| rt.wall_now_ns()) {
        Ok(t)
    } else {
        Err(CallError::Gone("no active runtime clock on this thread".into()))
    }
}

/// Returns `true` if the current scope/actor/module was just restarted in place with host state
/// preserved (`false` on cold load).
pub fn was_restarted_native() -> bool {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key == 0 {
        return false;
    }
    let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key) else {
        return false;
    };
    let setup_scope = funga_stroma_core::seam::current_setup_scope();
    if setup_scope != 0 {
        return sys.scope_was_restarted(setup_scope);
    }
    let actor_id = funga_stroma_core::seam::current_actor();
    if actor_id != 0 {
        return sys.actor_was_restarted(actor_id);
    }
    false
}

// Two-restart crash sweep

/// Restart path exercised by [`crash_sweep_await_points`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashRestartMode {
    /// Restart in place with host-owned state kept (`ModRestart`).
    ModRestart,
    /// Cold restart into a fresh runtime/instance restoring only from persistent storage (`ColdRestart`).
    ColdRestart,
}

/// Result of injecting a crash at one discovered await index under one [`CrashRestartMode`].
#[derive(Debug, Clone)]
pub struct CrashSweepEntry {
    pub mode: CrashRestartMode,
    pub await_index: u64,
    pub kind: funga_stroma_core::AwaitPointKind,
    pub target: String,
    pub detail: String,
    pub crashed: bool,
}

/// Report returned by [`crash_sweep_await_points`] across every discovered await index and both
/// restart modes (`ModRestart` and `ColdRestart`).
#[derive(Debug, Clone)]
pub struct CrashSweepReport {
    pub discovered_indices: Vec<u64>,
    pub entries: Vec<CrashSweepEntry>,
}

impl CrashSweepReport {
    /// Returns `true` iff at least one await point was discovered and every `(mode, await_index)`
    /// pair fired its injected crash cleanly.
    pub fn all_crashed(&self) -> bool {
        !self.discovered_indices.is_empty() && self.entries.iter().all(|e| e.crashed)
    }
}

/// Build a one-shot crash-injection hook matching `target_substr` at exact `await_index`.
/// Fires at most once (setting `fired` to `true`), so post-restart recovery runs never re-crash.
pub fn one_shot_crash_hook(
    target_substr: impl Into<String>,
    await_index: u64,
    fired: Arc<AtomicBool>,
) -> Box<dyn Fn(&funga_stroma_core::AwaitPoint) -> funga_stroma_core::CrashAction + Send + Sync> {
    let substr = target_substr.into();
    Box::new(move |ap: &funga_stroma_core::AwaitPoint| {
        if (substr.is_empty() || ap.target.contains(&substr))
            && ap.await_index == await_index
            && !fired.swap(true, Ordering::SeqCst)
        {
            funga_stroma_core::CrashAction::Crash(format!(
                "crash_sweep_await_points(target={}, await_index={await_index})",
                ap.target
            ))
        } else {
            funga_stroma_core::CrashAction::Continue
        }
    })
}

/// Discover every await point of a handler matching `target_substr` and systematically
/// crash it at every discovered await index, restarting and checking invariants both ways:
/// - [`CrashRestartMode::ModRestart`] (in-place restart with host-owned state kept), and
/// - [`CrashRestartMode::ColdRestart`] (cold restart restoring from persistent storage).
///
/// `discover()` executes one clean baseline stepped run and returns `rt.await_points()`.
/// `run_case(mode, await_index, hook, fired)` runs one crash+restart+verify case for that exact
/// `(mode, await_index)` by installing `hook` via `rt.set_await_hook(hook)`, executing the
/// workload, performing the restart matching `mode`, and asserting post-restart invariants.
pub fn crash_sweep_await_points<E, FDiscover, FCase>(
    target_substr: &str,
    mut discover: FDiscover,
    mut run_case: FCase,
) -> Result<CrashSweepReport, E>
where
    FDiscover: FnMut() -> Result<Vec<funga_stroma_core::AwaitPoint>, E>,
    FCase: FnMut(
        CrashRestartMode,
        u64,
        Box<dyn Fn(&funga_stroma_core::AwaitPoint) -> funga_stroma_core::CrashAction + Send + Sync>,
        Arc<AtomicBool>,
    ) -> Result<(), E>,
{
    let raw = discover()?;
    let mut by_idx: BTreeMap<u64, funga_stroma_core::AwaitPoint> = BTreeMap::new();
    for ap in raw {
        if target_substr.is_empty() || ap.target.contains(target_substr) {
            by_idx.entry(ap.await_index).or_insert(ap);
        }
    }
    let discovered_indices: Vec<u64> = by_idx.keys().copied().collect();
    let mut entries = Vec::with_capacity(discovered_indices.len().saturating_mul(2));
    for (&idx, ap) in &by_idx {
        for mode in [CrashRestartMode::ModRestart, CrashRestartMode::ColdRestart] {
            let fired = Arc::new(AtomicBool::new(false));
            let hook = one_shot_crash_hook(target_substr, idx, fired.clone());
            run_case(mode, idx, hook, fired.clone())?;
            entries.push(CrashSweepEntry {
                mode,
                await_index: idx,
                kind: ap.kind,
                target: ap.target.clone(),
                detail: ap.detail.clone(),
                crashed: fired.load(Ordering::SeqCst),
            });
        }
    }
    Ok(CrashSweepReport {
        discovered_indices,
        entries,
    })
}

/// Log `reason` and mark the current actor's scope failed.
pub fn halt_failed_native(reason: &str) {
    log_native(&format!("halt_failed: {reason}"));
    let sys_key = funga_stroma_core::seam::current_sys();
    let actor_id = funga_stroma_core::seam::current_actor();
    if sys_key != 0
        && actor_id != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
    {
        let rec = sys.actors.lock().get(&actor_id).cloned();
        if let Some(r) = rec {
            r.health.errors.fetch_add(1, Ordering::Relaxed);
            *r.health.last_error.lock() = Some(format!("failed: {reason}"));
            sys.mark_scope_failed(r.scope, reason.to_string());
        }
    }
}

/// Route native `funga_stroma::log` through `core/Log@1` (`LogPlugin`) when mounted on the active runtime,
/// falling back to stderr only if no runtime / `LogPlugin` is present.
pub fn log_native(msg: &str) {
    let sys_key = funga_stroma_core::seam::current_sys();
    if sys_key != 0
        && let Ok(sys) = funga_stroma_core::system::resolve_sys(sys_key)
        && let Some(core) = sys.lookup("core/Log@1", &[])
        && let Some(funga_stroma_core::erased::Erased::Req(req)) = sys.erased(&core)
    {
        let mut payload = Vec::new();
        String::from("native").encode(&mut payload);
        msg.to_string().encode(&mut payload);
        let _ = req.send(
            &payload,
            0,
            false,
            None,
            None,
            sys.rt.now(),
            funga_stroma_core::account::cost::ENVELOPE,
        );
        return;
    }
    eprintln!("[stroma] {msg}");
}

type RandomBytesBoxFut = Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'static>>;

/// Async request for random bytes from `core/RandomBytes@1` (safe on both real and stepped runtimes).
pub fn random_bytes_native_async(len: usize) -> crate::handles::AskFut<Vec<u8>> {
    let sys_key = funga_stroma_core::seam::current_sys();
    let fut: RandomBytesBoxFut = Box::pin(async move {
        crate::handles::imp::YieldOnce::new().await;
        if sys_key == 0 {
            return Err(CallError::Refused(crate::codec::Refusal::new(
                "core/RandomBytes@1",
                "call",
                crate::codec::RefusalReason::NoGrant,
                "call funga_stroma::random_bytes_async inside a runtime with RandomPlugin or SeededRandomPlugin mounted",
            )));
        }
        let sys = funga_stroma_core::system::resolve_sys(sys_key)?;
        sys.check_current_service("core/RandomBytes@1")?;
        let Some(core) = sys.lookup("core/RandomBytes@1", &[]) else {
            return Err(CallError::Refused(crate::codec::Refusal::new(
                "core/RandomBytes@1",
                "call",
                crate::codec::RefusalReason::NoGrant,
                "mount RandomPlugin or SeededRandomPlugin on this runtime",
            )));
        };
        let Some(funga_stroma_core::erased::Erased::Req(req)) = sys.erased(&core) else {
            return Err(CallError::Failed("core/RandomBytes@1 is not bridged".into()));
        };
        let n = u32::try_from(len).map_err(|_| CallError::Failed("random_bytes length overflow".into()))?;
        let Some(rx) = req.send(
            &n.to_bytes(),
            0,
            true,
            None,
            None,
            sys.rt.now(),
            funga_stroma_core::account::cost::ENVELOPE,
        )?
        else {
            return Err(CallError::NoReply);
        };
        let bytes = rx.await?;
        Vec::<u8>::from_bytes(&bytes).map_err(|e| CallError::Decode(e.0))
    });
    crate::handles::AskFut {
        inner: crate::handles::imp::AskFutInner::Pending(fut),
    }
}

/// Awaited dynamic-kind one-way send on native: reserves its place at the `.await` and delivers at
/// handler commit.
pub fn send_dynamic_slot_native_async(kind: String, key_bytes: Vec<u8>, msg_bytes: Vec<u8>) -> SendFut {
    let sys_key = funga_stroma_core::seam::current_sys();
    let actor_id = funga_stroma_core::seam::current_actor();
    SendFut {
        inner: crate::handles::imp::SendFutInner::Native(Box::pin(async move {
            crate::handles::imp::YieldOnce::new().await;
            if sys_key == 0 {
                return Err(CallError::Gone("no active runtime".into()));
            }
            let sys = funga_stroma_core::system::resolve_sys(sys_key)?;
            let Some(core) = sys.lookup(&kind, &key_bytes) else {
                return Err(CallError::Gone(format!("target slot `{kind}` not found")));
            };
            sys.check_current_perm_slot(&core, "call")?;
            let Some(funga_stroma_core::erased::Erased::Req(req)) = sys.erased(&core) else {
                return Err(CallError::Failed(format!(
                    "target slot `{kind}` is not a bridged request slot"
                )));
            };
            let charge = (msg_bytes.len() as i64).saturating_add(funga_stroma_core::account::cost::ENVELOPE);
            if let Some(txn_arc) = funga_stroma_core::seam::current_txn(sys_key) {
                let staged = req.reserve_send(
                    actor_id.max(1),
                    actor_id,
                    0,
                    funga_stroma_core::Bytes::new(msg_bytes),
                    None,
                    None,
                    charge,
                )?;
                txn_arc
                    .lock()
                    .stage_send_at(core, actor_id, 0, Box::new(move |rt| staged.commit(rt.now())));
                Ok(())
            } else {
                let _ = req.send(&msg_bytes, 0, false, None, None, sys.rt.now(), charge)?;
                Ok(())
            }
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::LOOKS_AT_WATCHES;
    use crate::{Key, Out, Plugin, PluginHandle, Read, Runtime, Setup, SetupError, State, Watch};
    use std::sync::{Arc, Mutex};

    #[derive(Debug, Clone, Default, PartialEq, State)]
    #[state(name = "scale/Outside@1")]
    struct Outside(u32);

    #[derive(Debug, Clone, Default, PartialEq, State)]
    #[state(name = "scale/Own@1", key = Key)]
    struct Own(u32);

    struct Source;
    impl Plugin for Source {
        type Face = Read<Outside>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.state_with((), Outside(1)).read_only())
        }
    }

    struct Watcher(Read<Outside>);
    impl Plugin for Watcher {
        type Face = ();
        fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
            let own = s.state::<Own>(&key);
            s.actor_to(|o: Watch<Outside>| Out(Own(o.value().0)), (self.0,), own);
            Ok(())
        }
    }

    struct Watchers(Read<Outside>, u64, Arc<Mutex<Vec<PluginHandle>>>);
    impl Plugin for Watchers {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            for i in 0..self.1 {
                let (handle, ()) = s.mount(Watcher(self.0), Key::from(format!("w{i}")))?;
                self.2.lock().unwrap().push(handle);
            }
            Ok(())
        }
    }

    #[test]
    fn a_plugin_that_goes_costs_the_same_however_many_watch_the_same_state() {
        let looks_with = |n: u64| {
            let rt = Runtime::stepped(1);
            let (_source, outside) = rt.add(Source, "source").unwrap();
            let held = Arc::default();
            let _all = rt.add(Watchers(outside, n, Arc::clone(&held)), "all").unwrap();
            let _ = rt.run_until_settled(1_000_000);
            LOOKS_AT_WATCHES.with(|l| l.set(0));
            for handle in held.lock().unwrap().drain(..) {
                handle.remove();
                let _ = rt.run_until_settled(1_000_000);
            }
            LOOKS_AT_WATCHES.with(|l| l.get())
        };
        let (few, many) = (looks_with(30), looks_with(300));
        assert!(few > 0 && many <= 11 * few, "{few} looks for 30, {many} for 300");
    }
}
