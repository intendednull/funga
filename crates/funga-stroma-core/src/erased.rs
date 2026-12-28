//! Byte-level views of slots, for drivers of foreign actors (WASM modules, child processes, an
//! embedded script engine). The core knows nothing about those drivers; it only offers a slot's
//! channel as bytes in the language-neutral encoding. A kind's encoding is computed once per
//! version and shared by every foreign reader ("held once, shared between readers").
use crate::chan::event::{EmitReport, EventChan, EventOverload, EventPayloadCharge, EventRecv, EventSub};
use crate::chan::request::{
    AskWatch, Awaited, CallError, Envelope, Handing, MailPermit, Mailbox, Overload, Passed, ReplyRx, RoomWatch,
    reply_pair_for,
};
use crate::chan::state::{ByteSnapCell, Cause, CellOps, Meta};
use crate::kind::{Bytes, Codec, DecodeError, EventKind, RequestKind, StateKind};
use crate::notify::{CommitNotify, Notify};
use crate::slot::{CellOf, SlotCore};
use parking_lot::Mutex;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};

pub(crate) fn check_core_write(core: &Weak<SlotCore>) -> Result<(), DecodeError> {
    if let Some(c) = core.upgrade() {
        c.check_write(crate::seam::current_actor())
            .map_err(|e| DecodeError(e.to_string()))?;
    }
    Ok(())
}

pub type DeferredWriteHook = (
    bool,
    Option<Arc<Notify>>,
    Option<CommitNotify>,
    Option<Arc<dyn Fn() + Send + Sync>>,
);

pub trait ErasedState: Send + Sync {
    fn latest(&self) -> Option<(Meta, Bytes)>;
    /// Read the latest encoded bytes only if the encoded length does not exceed `max_bytes`.
    /// When `max_bytes` is `Some(limit)`, implementations must reject oversized values (returning
    /// `Err(CallError::OutOfMemory)`) before allocating or retaining an unbounded encoded buffer
    /// whenever the exact encoded length can be checked without allocating.
    fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, CallError> {
        let Some((m, b)) = self.latest() else {
            return Ok(None);
        };
        if max_bytes.is_some_and(|lim| b.len() > lim) {
            return Err(CallError::OutOfMemory);
        }
        Ok(Some((m, b)))
    }
    /// Pre-seed an already-encoded byte cache for `version` (zero extra encoding on producer writes).
    fn seed_cache(&self, _version: u64, _bytes: Bytes) {}
    fn meta(&self) -> Option<Meta>;
    /// Causal order sequence number of the last actual (non-noop) state write.
    fn order_seq(&self) -> u64 {
        0
    }
    /// Register an active handler-group watcher that reads `order_seq` for serialized ordering.
    fn add_order_seq_watcher(&self) {}
    /// Unregister a handler-group watcher previously registered with `add_order_seq_watcher`.
    fn remove_order_seq_watcher(&self) {}
    fn publish(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError>;
    /// Publish only if empty or encoded bytes differ from the slot's current value.
    /// Returns `Ok(true)` if changed and watchers woken, `Ok(false)` if equal (no-op).
    fn publish_if_changed(&self, b: &[u8], cause: Option<Cause>) -> Result<bool, DecodeError> {
        if let Some((_, cur)) = self.latest()
            && cur.as_ref() == b
        {
            return Ok(false);
        }
        self.publish(b, cause)?;
        Ok(true)
    }
    /// Populate without firing change hooks (used for atomic new-slot family insertion).
    fn publish_quiet(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        self.publish(b, cause)
    }
    /// Atomically publish only if the state slot is currently empty. Returns true if initialized.
    fn init_once(&self, b: &[u8]) -> Result<bool, DecodeError> {
        if self.meta().is_some() {
            return Ok(false);
        }
        self.publish(b, None)?;
        Ok(true)
    }
    /// Internal atomic-commit hook: swap bytes in place without firing notifications
    /// (caller must have already verified single-writer/family ownership and hold `commit_lock.write()`).
    #[doc(hidden)]
    fn publish_quiet_committed(&self, b: &[u8], cause: Option<Cause>) -> Result<DeferredWriteHook, DecodeError> {
        let changed = self.publish_if_changed(b, cause)?;
        Ok((changed, None, None, None))
    }
    fn notifier(&self) -> Arc<Notify>;
    /// Keyed-table view, if this state is a table (see `chan::table`).
    fn table(&self) -> Option<&dyn ErasedTable> {
        None
    }
}

/// Keyed-table view: per-entry versions so a reader fetches only changed entries.
pub trait ErasedTable: Send + Sync {
    /// Entries changed after `since` (table-internal version), as (key, Some(value) | None=removed).
    fn changes_since(&self, since: u64) -> (u64, Vec<(Bytes, Option<Bytes>)>);
    fn get(&self, key: &[u8]) -> Option<Bytes>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn upsert(&self, key: &[u8], val: &[u8], cause: Option<Cause>) -> Result<(), DecodeError>;
    fn remove(&self, key: &[u8], cause: Option<Cause>);
}

pub trait ErasedSub: Send {
    fn try_recv(&mut self) -> Option<ErasedRecv>;
    fn notifier(&self) -> Arc<Notify>;
    /// Attach a shared group arrival-order sequence counter.
    fn attach_order_seq(&self, seq: Arc<std::sync::atomic::AtomicU64>);
    /// Peek the arrival-order sequence of the oldest waiting event (or pending missed notice).
    fn peek_order_seq(&self) -> Option<u64>;
}
pub enum ErasedRecv {
    Event(Bytes, Option<Cause>),
    Missed(u64),
}

pub trait ErasedEvent: Send + Sync {
    fn emit(&self, b: &[u8], cause: Option<Cause>) -> Result<EmitReport, DecodeError>;
    fn emit_charged(
        &self,
        b: &[u8],
        cause: Option<Cause>,
        payload_charge: Option<Arc<EventPayloadCharge>>,
    ) -> Result<EmitReport, DecodeError> {
        let _ = payload_charge;
        self.emit(b, cause)
    }
    fn subscribe(
        &self,
        cap: usize,
        s: EventOverload,
        acct: Option<crate::account::AccountRef>,
        item_bytes: usize,
    ) -> Box<dyn ErasedSub>;
    fn subscriber_count(&self) -> usize;
    fn readers_changed(&self) -> Arc<Notify>;
}

/// A reply body: an owned `Vec<u8>` or an already shared [`Bytes`] buffer (avoids copying into
/// the shared form).
pub enum ReplyBody {
    V(Vec<u8>),
    B(Bytes),
}
impl ReplyBody {
    pub fn as_slice(&self) -> &[u8] {
        match self {
            ReplyBody::V(v) => v,
            ReplyBody::B(b) => b,
        }
    }
    pub fn into_bytes(self) -> Bytes {
        match self {
            ReplyBody::V(v) => Bytes::new(v),
            ReplyBody::B(b) => b,
        }
    }
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}
impl From<Vec<u8>> for ReplyBody {
    fn from(v: Vec<u8>) -> Self {
        ReplyBody::V(v)
    }
}
pub type ReplyFn = Box<dyn FnOnce(Result<ReplyBody, CallError>) + Send>;
pub struct ErasedEnvelope {
    pub msg: Bytes,
    pub from: u32,
    pub sender_mod_name: Option<Arc<str>>,
    pub sender_actor: u64,
    pub cause: Option<Cause>,
    pub reply: Option<ReplyFn>,
    pub at: crate::seam::Instant,
    pub seq: u64,
    /// The asker, if it waits for an answer.
    pub watch: Option<AskWatch>,
    /// The way of a request that was handed on.
    pub passed: Option<Arc<Passed>>,
}

/// What a caller wants to hear: nothing, the answer, or the answer in time, and the request not done if it is
/// too late (the caller keeps the time, [`until`](crate::chan::request::until)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Nothing,
    Answer,
    AnswerInTime,
}

pub struct ErasedReply(
    pub Pin<Box<dyn Future<Output = Result<Bytes, CallError>> + Send>>,
    pub Option<AskWatch>,
);
impl Awaited for ErasedReply {
    fn expire(&self) -> bool {
        self.1.as_ref().is_none_or(AskWatch::expire)
    }
}
impl Future for ErasedReply {
    type Output = Result<Bytes, CallError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// Reserved staged one-way send held inside a `WriteTxn`.
/// Dropping without calling [`Self::commit`] releases the target mailbox reservation automatically.
pub trait StagedSend: Send {
    fn commit(self: Box<Self>, now: crate::seam::Instant) -> Result<(), CallError>;
}

/// A waiting message read in place (for handler decline): its bytes and who sent it.
pub struct PeekedEnvelope {
    pub msg: Bytes,
    pub seq: u64,
    pub from: u32,
    pub sender_mod_name: Option<Arc<str>>,
    pub sender_actor: u64,
    pub has_reply: bool,
    pub watch: Option<AskWatch>,
    pub passed: Option<Arc<Passed>>,
}

/// A task waits for admission and takes the optional answer separately.
pub type Admission<'a> = Pin<Box<dyn Future<Output = Result<Option<ErasedReply>, CallError>> + Send + 'a>>;

pub trait ErasedReq: Send + Sync {
    /// Wait for space in this exact mailbox. Dropping the wait cancels admission.
    fn send_wait(&self, payload: Bytes, want_reply: bool, rt: crate::Rt) -> Admission<'_>;

    /// Send. `want_reply=false` makes it a one-way message.
    #[allow(clippy::too_many_arguments)]
    fn send(
        &self,
        b: &[u8],
        from: u32,
        want_reply: bool,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError> {
        self.send_for(
            b,
            from,
            if want_reply { Want::Answer } else { Want::Nothing },
            key,
            cause,
            now,
            bytes,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn send_for(
        &self,
        b: &[u8],
        from: u32,
        want: Want,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError>;
    /// Take a place for a request that is handed on; the commit finds in `with` what the runtime left
    /// for it, or sends nothing (`ReqRef::reserve_hand_on`).
    fn reserve_hand_on(
        &self,
        sender_id: u64,
        b: Bytes,
        with: TakeHanding,
    ) -> Result<crate::slot::TimedCommit, CallError>;
    /// Send an already shared buffer; a byte mailbox queues it as is without copying.
    #[allow(clippy::too_many_arguments)]
    fn send_bytes(
        &self,
        b: Bytes,
        from: u32,
        want_reply: bool,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError> {
        self.send(&b, from, want_reply, key, cause, now, bytes)
    }
    /// Reserve a mailbox slot at send time for a staged one-way `tell` inside a `WriteTxn`.
    #[allow(clippy::too_many_arguments)]
    fn reserve_send(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: Bytes,
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError>;
    /// Speculatively reserve up to `want` places for `sender_id` in one lock acquisition.
    fn reserve_places(&self, sender_id: u64, want: usize) -> Result<usize, CallError>;
    /// Release `count` unused active-turn places previously reserved via [`Self::reserve_places`].
    fn release_places(&self, sender_id: u64, count: usize);
    /// Maximum places one sender may hold under `reserve_share_pct` (`25%` default).
    fn max_sender_places(&self) -> usize {
        16
    }
    /// Stage a one-way message into a place already reserved via [`Self::reserve_places`]
    /// (borrows `b: &[u8]` directly from WASM memory with no intermediate `Vec<u8>`; if decoding
    /// fails, the consumed place is released automatically).
    #[allow(clippy::too_many_arguments)]
    fn stage_from_place(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: &[u8],
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError>;
    /// Whether a one-way message of `size` encoded bytes may be sent here, however full it is: refused with
    /// [`CallError::TooLarge`], and counted as a refused send.
    fn check_size(&self, size: usize) -> Result<(), CallError> {
        let _ = size;
        Ok(())
    }
    /// Record an actual one-way send refusal (`CallError::Full`) on mailbox stats and runtime ledger.
    fn note_refused_full(&self);
    /// Record an actual one-way send refusal (`CallError::Gone` / `Refused`) on runtime ledger.
    fn note_refused_other(&self);
    fn try_recv(&self) -> Option<ErasedEnvelope>;
    fn try_recv_all(&self) -> Vec<ErasedEnvelope>;
    fn peek_seq(&self) -> Option<u64>;
    fn notifier(&self) -> Arc<Notify>;
    fn depth(&self) -> usize;
    fn set_overload(&self, s: Overload, cap: usize);
    fn set_reserve_share_pct(&self, pct: usize);
    fn set_reserve_total_share_pct(&self, pct: usize);
    fn dropped_for(&self, from: u32) -> u64;
    fn drain_fail(&self, why: CallError, now: crate::seam::Instant);
    /// Mark the mailbox failed (`Some(reason)`: every later send fails at once) or revived
    /// (`None`). Kept in step with the slot's status by `SlotCore::set_status`.
    fn set_failed(&self, why: Option<String>);
    fn set_charge(&self, f: Arc<dyn Fn(u32, i64) + Send + Sync>);
    /// The mailbox as a [`RoomWatch`], for a handler that declines while it is full.
    fn room(&self) -> Option<Arc<dyn RoomWatch>> {
        None
    }
    /// The oldest waiting message, encoded, left in place (for handler decline).
    fn peek_bytes(&self) -> Option<PeekedEnvelope> {
        None
    }
    /// The oldest waiting message, encoded and left in place, for a handler that now runs on it
    /// (`Mailbox::start_on_copy`), if it is the one numbered `seq`.
    fn start_on_copy(&self, seq: u64) -> Option<PeekedEnvelope>;
    /// The handler declined it (`Mailbox::give_back`).
    fn give_back(&self, seq: u64);
    /// Take the oldest waiting message to start on it, if it is the one numbered `seq` and its limit has
    /// not ended (`Mailbox::try_start_if_seq`).
    fn try_start_if_seq(&self, seq: u64) -> Option<ErasedEnvelope>;
    /// Take the oldest waiting message only if it is still the one numbered `seq`, in one step
    /// under the queue lock. No default: a peek followed by a pop could take the next message.
    fn try_recv_if_seq(&self, seq: u64) -> Option<ErasedEnvelope>;
}

/// What was left for the staged message of a request handed on, its reply in bytes.
pub type TakeHanding = Box<dyn FnOnce() -> Option<Handing<Bytes>> + Send>;

#[derive(Clone)]
pub enum Erased {
    State(Arc<dyn ErasedState>),
    Event(Arc<dyn ErasedEvent>),
    Req(Arc<dyn ErasedReq>),
}

// Typed state bridge
pub struct StateBridge<T: StateKind + Codec> {
    pub cell: Arc<CellOf<T>>,
    core: Weak<SlotCore>,
    cache: Mutex<Option<(u64, Bytes)>>,
}
impl<T: StateKind + Codec> StateBridge<T> {
    pub fn new(cell: Arc<CellOf<T>>, core: Weak<SlotCore>) -> Self {
        StateBridge {
            cell,
            core,
            cache: Mutex::new(None),
        }
    }
    pub fn new_with_cache(cell: Arc<CellOf<T>>, core: Weak<SlotCore>, version: u64, bytes: Bytes) -> Self {
        StateBridge {
            cell,
            core,
            cache: Mutex::new(Some((version, bytes))),
        }
    }
    fn update_cache(&self, version: u64, bytes: Bytes) {
        let mut g = self.cache.lock();
        if g.as_ref().is_none_or(|(v, _)| *v < version) {
            *g = Some((version, bytes));
        }
    }
}
fn record_core_decode_failure(core: &Weak<SlotCore>, detail: &str) {
    if let Some(c) = core.upgrade() {
        c.record_decode_failure(detail);
    }
}

impl<T: StateKind + Codec> ErasedState for StateBridge<T> {
    fn latest(&self) -> Option<(Meta, Bytes)> {
        let m = self.cell.meta()?;
        if let Some((v, b)) = &*self.cache.lock()
            && *v == m.version
        {
            return Some((m, b.clone()));
        }
        let (look, meta) = self.cell.look()?;
        let b = Bytes::new(look.to_bytes());
        drop(look);
        self.update_cache(meta.version, b.clone());
        Some((meta, b))
    }
    fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, CallError> {
        let Some(m) = self.cell.meta() else {
            return Ok(None);
        };
        if let Some((v, b)) = &*self.cache.lock()
            && *v == m.version
        {
            if max_bytes.is_some_and(|lim| b.len() > lim) {
                return Err(CallError::OutOfMemory);
            }
            return Ok(Some((m, b.clone())));
        }
        let Some((look, meta)) = self.cell.look() else {
            return Ok(None);
        };
        let exact_len = look.encoded_len();
        if let Some(lim) = max_bytes {
            // Fast O(1) rejection before any allocation when exact length is known.
            if exact_len.is_some_and(|n| n > lim) {
                return Err(CallError::OutOfMemory);
            }
            let mut enc = crate::kind::BoundedEncoder::with_limit(lim);
            if let Some(n) = exact_len {
                enc.reserve_hint(n)?;
            }
            // Stream through `BoundedEncoder`: enforces `<= lim` before growing past it.
            // If a cold uncached manual `Codec` supplies neither `encoded_len` nor
            // `encode_bounded` (`Ok(false)`), fail closed without allocating instead of
            // calling unbounded `to_bytes()`.
            if !look.encode_bounded(&mut enc)? {
                return Err(CallError::OutOfMemory);
            }
            drop(look);
            let b = Bytes::new(enc.into_vec());
            self.update_cache(meta.version, b.clone());
            return Ok(Some((meta, b)));
        }
        let v = look.to_bytes();
        drop(look);
        let b = Bytes::new(v);
        self.update_cache(meta.version, b.clone());
        Ok(Some((meta, b)))
    }
    fn seed_cache(&self, version: u64, bytes: Bytes) {
        self.update_cache(version, bytes);
    }
    fn meta(&self) -> Option<Meta> {
        self.cell.meta()
    }
    fn order_seq(&self) -> u64 {
        self.cell.order_seq()
    }
    fn add_order_seq_watcher(&self) {
        self.cell.add_order_seq_watcher();
    }
    fn remove_order_seq_watcher(&self) {
        self.cell.remove_order_seq_watcher();
    }
    fn publish(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        check_core_write(&self.core)?;
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        let bytes = Bytes::from_slice(b);
        self.cell.put(v, cause);
        // Keep the incoming encoding as the cached one: foreign readers never trigger a re-encode.
        if let Some(m) = self.cell.meta() {
            self.update_cache(m.version, bytes);
        }
        Ok(())
    }
    fn publish_if_changed(&self, b: &[u8], cause: Option<Cause>) -> Result<bool, DecodeError> {
        check_core_write(&self.core)?;
        if let Some(m) = self.cell.meta()
            && let Some((v, cb)) = &*self.cache.lock()
            && *v == m.version
            && cb.as_ref() == b
        {
            return Ok(false);
        }
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        let changed = self
            .cell
            .put_if_changed_with(v, cause, |cur, _| cur.to_bytes().as_slice() == b);
        if changed {
            let bytes = Bytes::from_slice(b);
            if let Some(m) = self.cell.meta() {
                self.update_cache(m.version, bytes);
            }
        }
        Ok(changed)
    }
    fn publish_quiet(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        check_core_write(&self.core)?;
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        let bytes = Bytes::from_slice(b);
        self.cell.put_quiet(v, cause);
        if let Some(m) = self.cell.meta() {
            self.update_cache(m.version, bytes);
        }
        Ok(())
    }
    fn init_once(&self, b: &[u8]) -> Result<bool, DecodeError> {
        check_core_write(&self.core)?;
        if self.meta().is_some() {
            return Ok(false);
        }
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        let bytes = Bytes::from_slice(b);
        self.cell.put(v, None);
        if let Some(m) = self.cell.meta() {
            self.update_cache(m.version, bytes);
        }
        Ok(true)
    }
    fn publish_quiet_committed(&self, b: &[u8], cause: Option<Cause>) -> Result<DeferredWriteHook, DecodeError> {
        check_core_write(&self.core)?;
        if let Some(m) = self.cell.meta_committed()
            && let Some((v, cb)) = &*self.cache.lock()
            && *v == m.version
            && cb.as_ref() == b
        {
            return Ok((false, None, None, None));
        }
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        let (changed, notify, commit_notify, hook) = self
            .cell
            .put_if_changed_quiet_committed(v, cause, |cur, _| cur.to_bytes().as_slice() == b);
        if changed {
            if let Some(m) = self.cell.meta_committed() {
                self.update_cache(m.version, Bytes::from_slice(b));
            } else {
                *self.cache.lock() = None;
            }
        }
        Ok((changed, notify, commit_notify, hook))
    }
    fn notifier(&self) -> Arc<Notify> {
        self.cell.notifier().clone()
    }
}

/// A state slot whose kind is only known by name (raw bytes; at most one host heap allocation per retained write).
pub struct DynState {
    pub cell: Arc<ByteSnapCell>,
    pub(crate) core: Weak<SlotCore>,
}
impl DynState {
    pub fn new(cell: Arc<ByteSnapCell>, core: Weak<SlotCore>) -> Self {
        Self { cell, core }
    }
}
impl ErasedState for DynState {
    fn latest(&self) -> Option<(Meta, Bytes)> {
        self.cell.latest()
    }
    fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, CallError> {
        self.cell.latest_bounded(max_bytes)
    }
    fn meta(&self) -> Option<Meta> {
        self.cell.meta()
    }
    fn order_seq(&self) -> u64 {
        self.cell.order_seq()
    }
    fn add_order_seq_watcher(&self) {
        self.cell.add_order_seq_watcher();
    }
    fn remove_order_seq_watcher(&self) {
        self.cell.remove_order_seq_watcher();
    }
    fn publish(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        check_core_write(&self.core)?;
        self.cell.put_slice(b, cause);
        Ok(())
    }
    fn publish_if_changed(&self, b: &[u8], cause: Option<Cause>) -> Result<bool, DecodeError> {
        check_core_write(&self.core)?;
        Ok(self.cell.put_slice_if_changed(b, cause))
    }
    fn publish_quiet(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        check_core_write(&self.core)?;
        self.cell.put_slice_quiet(b, cause);
        Ok(())
    }
    fn init_once(&self, b: &[u8]) -> Result<bool, DecodeError> {
        check_core_write(&self.core)?;
        Ok(self.cell.init_once_slice(b))
    }
    fn publish_quiet_committed(&self, b: &[u8], cause: Option<Cause>) -> Result<DeferredWriteHook, DecodeError> {
        check_core_write(&self.core)?;
        Ok(self.cell.put_slice_if_changed_quiet_committed(b, cause))
    }
    fn notifier(&self) -> Arc<Notify> {
        self.cell.notifier().clone()
    }
}

// Events
struct SubBridge<T: EventKind + Codec>(EventSub<T>);
impl<T: EventKind + Codec> ErasedSub for SubBridge<T> {
    fn try_recv(&mut self) -> Option<ErasedRecv> {
        match self.0.try_recv()? {
            EventRecv::Event(it) => Some(ErasedRecv::Event(Bytes::new(it.value.to_bytes()), it.cause)),
            EventRecv::Missed(n) => Some(ErasedRecv::Missed(n)),
        }
    }
    fn notifier(&self) -> Arc<Notify> {
        self.0.notifier()
    }
    fn attach_order_seq(&self, seq: Arc<std::sync::atomic::AtomicU64>) {
        self.0.attach_order_seq(seq)
    }
    fn peek_order_seq(&self) -> Option<u64> {
        self.0.peek_order_seq()
    }
}
pub struct EventBridge<T: EventKind + Codec> {
    pub chan: Arc<EventChan<T>>,
    pub(crate) core: Weak<SlotCore>,
}
impl<T: EventKind + Codec> EventBridge<T> {
    pub fn new(chan: Arc<EventChan<T>>, core: Weak<SlotCore>) -> Self {
        Self { chan, core }
    }
}
impl<T: EventKind + Codec> ErasedEvent for EventBridge<T> {
    fn emit(&self, b: &[u8], cause: Option<Cause>) -> Result<EmitReport, DecodeError> {
        self.emit_charged(b, cause, None)
    }
    fn emit_charged(
        &self,
        b: &[u8],
        cause: Option<Cause>,
        payload_charge: Option<Arc<EventPayloadCharge>>,
    ) -> Result<EmitReport, DecodeError> {
        let v = T::from_bytes(b).inspect_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
        })?;
        Ok(self.chan.emit_charged(v, cause, payload_charge))
    }
    fn subscribe(
        &self,
        cap: usize,
        s: EventOverload,
        acct: Option<crate::account::AccountRef>,
        ib: usize,
    ) -> Box<dyn ErasedSub> {
        Box::new(SubBridge(self.chan.subscribe_charged(cap, s, acct, ib)))
    }
    fn subscriber_count(&self) -> usize {
        self.chan.subscriber_count()
    }
    fn readers_changed(&self) -> Arc<Notify> {
        self.chan.readers_changed.clone()
    }
}
struct DynSub(EventSub<Bytes>);
impl ErasedSub for DynSub {
    fn try_recv(&mut self) -> Option<ErasedRecv> {
        match self.0.try_recv()? {
            EventRecv::Event(it) => Some(ErasedRecv::Event((*it.value).clone(), it.cause)),
            EventRecv::Missed(n) => Some(ErasedRecv::Missed(n)),
        }
    }
    fn notifier(&self) -> Arc<Notify> {
        self.0.notifier()
    }
    fn attach_order_seq(&self, seq: Arc<std::sync::atomic::AtomicU64>) {
        self.0.attach_order_seq(seq)
    }
    fn peek_order_seq(&self) -> Option<u64> {
        self.0.peek_order_seq()
    }
}
pub struct DynEvent {
    pub chan: Arc<EventChan<Bytes>>,
}
impl ErasedEvent for DynEvent {
    fn emit(&self, b: &[u8], cause: Option<Cause>) -> Result<EmitReport, DecodeError> {
        self.emit_charged(b, cause, None)
    }
    fn emit_charged(
        &self,
        b: &[u8],
        cause: Option<Cause>,
        payload_charge: Option<Arc<EventPayloadCharge>>,
    ) -> Result<EmitReport, DecodeError> {
        Ok(self.chan.emit_charged(Bytes::new(b.to_vec()), cause, payload_charge))
    }
    fn subscribe(
        &self,
        cap: usize,
        s: EventOverload,
        acct: Option<crate::account::AccountRef>,
        ib: usize,
    ) -> Box<dyn ErasedSub> {
        Box::new(DynSub(self.chan.subscribe_charged(cap, s, acct, ib)))
    }
    fn subscriber_count(&self) -> usize {
        self.chan.subscriber_count()
    }
    fn readers_changed(&self) -> Arc<Notify> {
        self.chan.readers_changed.clone()
    }
}

// Requests
fn erased_rx<R: Codec + Send + 'static>(
    rx: ReplyRx<R>,
    guard: Option<crate::slot::SlotCallGuard>,
    started_ns: u64,
) -> ErasedReply {
    let watch = rx.watch();
    ErasedReply(
        Box::pin(async move {
            let res = rx.await.map(|r| Bytes::new(r.to_bytes()));
            if let Some(g) = guard {
                let end_ns = g.end_now_ns(started_ns);
                g.finish(end_ns, &res);
            }
            res
        }),
        Some(watch),
    )
}

fn dyn_erased_rx(rx: ReplyRx<Bytes>, guard: Option<crate::slot::SlotCallGuard>, started_ns: u64) -> ErasedReply {
    let watch = rx.watch();
    ErasedReply(
        Box::pin(async move {
            let res = rx.await;
            if let Some(g) = guard {
                let end_ns = g.end_now_ns(started_ns);
                g.finish(end_ns, &res);
            }
            res
        }),
        Some(watch),
    )
}

pub struct ReqBridge<T: RequestKind + Codec>
where
    T::Reply: Codec,
{
    pub mb: Arc<Mailbox<T, T::Reply>>,
    pub(crate) core: Weak<SlotCore>,
}
impl<T: RequestKind + Codec> ReqBridge<T>
where
    T::Reply: Codec,
{
    pub fn new(mb: Arc<Mailbox<T, T::Reply>>, core: Weak<SlotCore>) -> Self {
        Self { mb, core }
    }
    fn to_erased(&self, e: Envelope<T, T::Reply>) -> ErasedEnvelope {
        let msg = Bytes::new(e.msg.to_bytes());
        let core_w = self.core.clone();
        let watch = e.reply.as_ref().and_then(|t| t.watch());
        let reply: Option<ReplyFn> = e.reply.map(|tx| -> ReplyFn {
            Box::new(move |r: Result<ReplyBody, CallError>| match r {
                Ok(b) => match T::Reply::from_bytes(b.as_slice()) {
                    Ok(v) => tx.send(Ok(v)),
                    Err(d) => {
                        let detail = format!("reply decode: {}", d.0);
                        record_core_decode_failure(&core_w, &detail);
                        tx.send(Err(CallError::Decode(detail)));
                    }
                },
                Err(e) => tx.send(Err(e)),
            })
        });
        ErasedEnvelope {
            msg,
            from: e.from,
            sender_mod_name: e.sender_mod_name,
            sender_actor: e.sender_actor,
            cause: e.cause,
            reply,
            at: e.at,
            seq: e.seq,
            watch,
            passed: e.passed,
        }
    }
}
struct TypedStagedSend<T: RequestKind + Codec>
where
    T::Reply: Codec,
{
    permit: MailPermit<T, T::Reply>,
    msg: T,
    from: u32,
    sender_mod_name: Option<Arc<str>>,
    sender_actor: u64,
    key: Option<u64>,
    cause: Option<Cause>,
    bytes: i64,
}

impl<T: RequestKind + Codec> StagedSend for TypedStagedSend<T>
where
    T::Reply: Codec,
{
    fn commit(self: Box<Self>, now: crate::seam::Instant) -> Result<(), CallError> {
        let s = *self;
        Mailbox::commit_reserved(
            s.permit,
            Envelope {
                msg: s.msg,
                reply: None,
                from: s.from,
                sender_mod_name: s.sender_mod_name,
                sender_actor: s.sender_actor,
                key: s.key,
                at: now,
                cause: s.cause,
                bytes: s.bytes,
                seq: 0,
                passed: None,
            },
        )
    }
}

struct DynStagedSend {
    permit: MailPermit<Bytes, Bytes>,
    msg: Bytes,
    from: u32,
    sender_mod_name: Option<Arc<str>>,
    sender_actor: u64,
    key: Option<u64>,
    cause: Option<Cause>,
    bytes: i64,
}

impl StagedSend for DynStagedSend {
    fn commit(self: Box<Self>, now: crate::seam::Instant) -> Result<(), CallError> {
        let s = *self;
        Mailbox::commit_reserved(
            s.permit,
            Envelope {
                msg: s.msg,
                reply: None,
                from: s.from,
                sender_mod_name: s.sender_mod_name,
                sender_actor: s.sender_actor,
                key: s.key,
                at: now,
                cause: s.cause,
                bytes: s.bytes,
                seq: 0,
                passed: None,
            },
        )
    }
}

fn peeked<Q, R: Send + 'static>(e: &Envelope<Q, R>, msg: Bytes) -> PeekedEnvelope {
    PeekedEnvelope {
        msg,
        seq: e.seq,
        from: e.from,
        sender_mod_name: e.sender_mod_name.clone(),
        sender_actor: e.sender_actor,
        has_reply: e.reply.is_some(),
        watch: e.reply.as_ref().and_then(|t| t.watch()),
        passed: e.passed.clone(),
    }
}

/// A place in `mb` for a request handed on, and how to fill it. Dropped unfilled, the place is free again.
pub(crate) fn hand_on_to<Q: Send + 'static, R: Send + 'static>(
    mb: &Arc<Mailbox<Q, R>>,
    sender_id: u64,
    msg: Q,
    bytes: i64,
) -> Result<impl FnOnce(Handing<R>, &crate::seam::Rt) -> Result<(), CallError> + Send + 'static, CallError> {
    let permit = mb.reserve_message(sender_id, &msg)?;
    let sender_mod_name = crate::seam::current_sender_mod_name();
    let sender_actor = crate::seam::current_actor();
    Ok(move |h: Handing<R>, rt: &crate::seam::Rt| {
        let e = Envelope {
            msg,
            reply: h.reply,
            from: 0,
            sender_mod_name,
            sender_actor,
            key: None,
            at: rt.now(),
            cause: None,
            bytes,
            seq: 0,
            passed: Some(h.passed),
        };
        Mailbox::commit_reserved(permit, e)
    })
}

async fn enqueue<Q: Send + 'static, R: Send + 'static>(
    mb: &Mailbox<Q, R>,
    msg: Q,
    want_reply: bool,
    rt: &crate::Rt,
    bytes: i64,
) -> Result<Option<ReplyRx<R>>, CallError> {
    let (reply, rx) = if want_reply {
        let (tx, rx) = reply_pair_for(Some(mb.ledger.clone()), false);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    mb.send_wait(Envelope {
        msg,
        reply,
        from: 0,
        sender_actor: crate::seam::current_actor(),
        sender_mod_name: crate::seam::current_sender_mod_name(),
        key: None,
        at: rt.now(),
        cause: None,
        bytes,
        seq: 0,
        passed: None,
    })
    .await?;
    Ok(rx)
}

impl<T: RequestKind + Codec> ErasedReq for ReqBridge<T>
where
    T::Reply: Codec,
{
    fn send_wait(&self, payload: Bytes, want_reply: bool, rt: crate::Rt) -> Admission<'_> {
        Box::pin(async move {
            self.mb.check_bytes(payload.len())?;
            let msg = T::from_bytes(&payload).map_err(|e| {
                record_core_decode_failure(&self.core, &e.0);
                CallError::Decode(e.0)
            })?;
            let bytes = crate::account::cost::ENVELOPE;
            let answer = enqueue(&self.mb, msg, want_reply, &rt, bytes).await?;
            Ok(answer.map(|rx| {
                let start = rt.now().0;
                let guard = self
                    .core
                    .upgrade()
                    .map(|core| crate::slot::SlotCallGuard::begin(core, start));
                erased_rx(rx, guard, start)
            }))
        })
    }

    fn send_for(
        &self,
        b: &[u8],
        from: u32,
        want: Want,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError> {
        self.mb.check_bytes(b.len())?;
        let want_reply = want != Want::Nothing;
        let guard = if want_reply {
            self.core.upgrade().map(|c| crate::slot::SlotCallGuard::begin(c, now.0))
        } else {
            None
        };
        let msg = match T::from_bytes(b) {
            Ok(m) => m,
            Err(e) => {
                record_core_decode_failure(&self.core, &e.0);
                let err = CallError::Decode(e.0);
                if let Some(g) = guard {
                    g.finish(now.0, &Err::<(), _>(err.clone()));
                }
                return Err(err);
            }
        };
        let (reply, rx) = if want_reply {
            let (t, r) = reply_pair_for(Some(self.mb.ledger.clone()), want == Want::AnswerInTime);
            (Some(t), Some(r))
        } else {
            (None, None)
        };
        if let Err((_, e)) = self.mb.try_send(Envelope {
            msg,
            reply,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor: crate::seam::current_actor(),
            key,
            at: now,
            cause,
            bytes,
            seq: 0,
            passed: None,
        }) {
            if let Some(g) = guard {
                g.finish(now.0, &Err::<(), _>(e.clone()));
            }
            return Err(e);
        }
        Ok(rx.map(|r| erased_rx(r, guard, now.0)))
    }
    fn reserve_send(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: Bytes,
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError> {
        self.mb.check_bytes(b.len())?;
        let msg = T::from_bytes(&b).map_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
            CallError::Decode(e.0)
        })?;
        let permit = self.mb.reserve_message(sender_id, &msg)?;
        Ok(Box::new(TypedStagedSend {
            permit,
            msg,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor,
            key,
            cause,
            bytes,
        }))
    }
    fn reserve_places(&self, sender_id: u64, want: usize) -> Result<usize, CallError> {
        self.mb.reserve_places(sender_id, want)
    }
    fn release_places(&self, sender_id: u64, count: usize) {
        self.mb.release_places(sender_id, count);
    }
    fn max_sender_places(&self) -> usize {
        self.mb.max_sender_places()
    }
    fn stage_from_place(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: &[u8],
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError> {
        let permit = MailPermit::from_reserved_place(self.mb.clone(), sender_id);
        self.mb
            .check_bytes(b.len())
            .inspect_err(|_| self.mb.note_refused_other())?;
        let msg = T::from_bytes(b).map_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
            self.mb.note_refused_other();
            CallError::Decode(e.0)
        })?;
        Ok(Box::new(TypedStagedSend {
            permit,
            msg,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor,
            key,
            cause,
            bytes,
        }))
    }
    fn check_size(&self, size: usize) -> Result<(), CallError> {
        self.mb.check_bytes(size).inspect_err(|_| self.mb.note_refused_other())
    }
    fn note_refused_full(&self) {
        self.mb.note_refused_full();
    }
    fn note_refused_other(&self) {
        self.mb.note_refused_other();
    }
    fn try_recv(&self) -> Option<ErasedEnvelope> {
        let e = self.mb.try_recv()?;
        Some(self.to_erased(e))
    }
    /// One step under the queue lock: a take between a peek and a pop would take
    /// the next input and answer it with another's outcome.
    fn try_recv_if_seq(&self, seq: u64) -> Option<ErasedEnvelope> {
        let e = self.mb.try_recv_if_seq(seq)?;
        Some(self.to_erased(e))
    }
    fn try_start_if_seq(&self, seq: u64) -> Option<ErasedEnvelope> {
        let e = self.mb.try_start_if_seq(seq)?;
        Some(self.to_erased(e))
    }
    fn reserve_hand_on(
        &self,
        sender_id: u64,
        b: Bytes,
        with: TakeHanding,
    ) -> Result<crate::slot::TimedCommit, CallError> {
        self.mb.check_bytes(b.len())?;
        let msg = T::from_bytes(&b).map_err(|e| {
            record_core_decode_failure(&self.core, &e.0);
            CallError::Decode(e.0)
        })?;
        let send = hand_on_to(&self.mb, sender_id, msg, crate::account::cost::ENVELOPE)?;
        let core = self.core.clone();
        Ok(Box::new(move |rt| {
            let Some(h) = with() else { return Ok(()) };
            let reply = h.reply.map(|tx| tx.through(|v: T::Reply| Ok(Bytes::new(v.to_bytes()))));
            send(
                Handing {
                    reply,
                    passed: h.passed,
                },
                rt,
            )?;
            if let Some(c) = core.upgrade() {
                c.settle_handed_on();
            }
            Ok(())
        }))
    }
    fn try_recv_all(&self) -> Vec<ErasedEnvelope> {
        self.mb.try_recv_all().into_iter().map(|e| self.to_erased(e)).collect()
    }
    fn peek_seq(&self) -> Option<u64> {
        self.mb.peek_seq()
    }
    fn room(&self) -> Option<Arc<dyn RoomWatch>> {
        Some(self.mb.clone())
    }
    fn peek_bytes(&self) -> Option<PeekedEnvelope> {
        self.mb.peek_with(|e| peeked(e, Bytes::new(e.msg.to_bytes())))
    }
    fn start_on_copy(&self, seq: u64) -> Option<PeekedEnvelope> {
        self.mb.start_on_copy(seq, |e| peeked(e, Bytes::new(e.msg.to_bytes())))
    }
    fn give_back(&self, seq: u64) {
        self.mb.give_back(seq)
    }
    fn notifier(&self) -> Arc<Notify> {
        self.mb.notify.clone()
    }
    fn depth(&self) -> usize {
        self.mb.depth()
    }
    fn set_overload(&self, s: Overload, cap: usize) {
        self.mb.set_strategy(s);
        self.mb.set_cap(cap);
    }
    fn set_reserve_share_pct(&self, pct: usize) {
        self.mb.set_reserve_share_pct(pct);
    }
    fn set_reserve_total_share_pct(&self, pct: usize) {
        self.mb.set_reserve_total_share_pct(pct);
    }
    fn dropped_for(&self, from: u32) -> u64 {
        *self.mb.oneway_dropped.lock().get(&from).unwrap_or(&0)
    }
    fn drain_fail(&self, why: CallError, now: crate::seam::Instant) {
        self.mb.drain_fail(why, now)
    }
    fn set_failed(&self, why: Option<String>) {
        self.mb.set_failed(why)
    }
    fn set_charge(&self, f: Arc<dyn Fn(u32, i64) + Send + Sync>) {
        *self.mb.charge.lock() = Some(f);
    }
}

fn dyn_erased(e: Envelope<Bytes, Bytes>) -> ErasedEnvelope {
    let watch = e.reply.as_ref().and_then(|t| t.watch());
    let reply: Option<ReplyFn> = e.reply.map(|tx| -> ReplyFn {
        Box::new(move |r: Result<ReplyBody, CallError>| tx.send(r.map(ReplyBody::into_bytes)))
    });
    ErasedEnvelope {
        msg: e.msg,
        from: e.from,
        sender_mod_name: e.sender_mod_name,
        sender_actor: e.sender_actor,
        cause: e.cause,
        reply,
        at: e.at,
        seq: e.seq,
        watch,
        passed: e.passed,
    }
}

pub struct DynReq {
    pub mb: Arc<Mailbox<Bytes, Bytes>>,
    pub(crate) core: Weak<SlotCore>,
}
impl DynReq {
    pub fn new(mb: Arc<Mailbox<Bytes, Bytes>>, core: Weak<SlotCore>) -> Self {
        Self { mb, core }
    }
}
impl ErasedReq for DynReq {
    fn send_wait(&self, payload: Bytes, want_reply: bool, rt: crate::Rt) -> Admission<'_> {
        Box::pin(async move {
            self.mb.check_bytes(payload.len())?;
            let bytes = crate::account::cost::ENVELOPE.saturating_add(payload.len() as i64);
            let msg = payload;
            let answer = enqueue(&self.mb, msg, want_reply, &rt, bytes).await?;
            Ok(answer.map(|rx| {
                let start = rt.now().0;
                let guard = self
                    .core
                    .upgrade()
                    .map(|core| crate::slot::SlotCallGuard::begin(core, start));
                dyn_erased_rx(rx, guard, start)
            }))
        })
    }

    fn send_for(
        &self,
        b: &[u8],
        from: u32,
        want: Want,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError> {
        self.mb.check_bytes(b.len())?;
        let want_reply = want != Want::Nothing;
        let guard = if want_reply {
            self.core.upgrade().map(|c| crate::slot::SlotCallGuard::begin(c, now.0))
        } else {
            None
        };
        let (reply, rx) = if want_reply {
            let (t, r) = reply_pair_for(Some(self.mb.ledger.clone()), want == Want::AnswerInTime);
            (Some(t), Some(r))
        } else {
            (None, None)
        };
        if let Err((_, e)) = self.mb.try_send(Envelope {
            msg: Bytes::new(b.to_vec()),
            reply,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor: crate::seam::current_actor(),
            key,
            at: now,
            cause,
            bytes: bytes + b.len() as i64,
            seq: 0,
            passed: None,
        }) {
            if let Some(g) = guard {
                g.finish(now.0, &Err::<(), _>(e.clone()));
            }
            return Err(e);
        }
        Ok(rx.map(|r| dyn_erased_rx(r, guard, now.0)))
    }
    fn send_bytes(
        &self,
        b: Bytes,
        from: u32,
        want_reply: bool,
        key: Option<u64>,
        cause: Option<Cause>,
        now: crate::seam::Instant,
        bytes: i64,
    ) -> Result<Option<ErasedReply>, CallError> {
        self.mb.check_bytes(b.len())?;
        let guard = if want_reply {
            self.core.upgrade().map(|c| crate::slot::SlotCallGuard::begin(c, now.0))
        } else {
            None
        };
        let (reply, rx) = if want_reply {
            let (t, r) = reply_pair_for(Some(self.mb.ledger.clone()), false);
            (Some(t), Some(r))
        } else {
            (None, None)
        };
        let n = b.len() as i64;
        if let Err((_, e)) = self.mb.try_send(Envelope {
            msg: b,
            reply,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor: crate::seam::current_actor(),
            key,
            at: now,
            cause,
            bytes: bytes + n,
            seq: 0,
            passed: None,
        }) {
            if let Some(g) = guard {
                g.finish(now.0, &Err::<(), _>(e.clone()));
            }
            return Err(e);
        }
        Ok(rx.map(|r| dyn_erased_rx(r, guard, now.0)))
    }
    fn reserve_send(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: Bytes,
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError> {
        self.mb.check_bytes(b.len())?;
        let n = b.len() as i64;
        let permit = self.mb.reserve_message(sender_id, &b)?;
        Ok(Box::new(DynStagedSend {
            permit,
            msg: b,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor,
            key,
            cause,
            bytes: bytes + n,
        }))
    }
    fn reserve_places(&self, sender_id: u64, want: usize) -> Result<usize, CallError> {
        self.mb.reserve_places(sender_id, want)
    }
    fn release_places(&self, sender_id: u64, count: usize) {
        self.mb.release_places(sender_id, count);
    }
    fn max_sender_places(&self) -> usize {
        self.mb.max_sender_places()
    }
    fn stage_from_place(
        &self,
        sender_id: u64,
        sender_actor: u64,
        from: u32,
        b: &[u8],
        key: Option<u64>,
        cause: Option<Cause>,
        bytes: i64,
    ) -> Result<Box<dyn StagedSend>, CallError> {
        let permit = MailPermit::from_reserved_place(self.mb.clone(), sender_id);
        self.mb
            .check_bytes(b.len())
            .inspect_err(|_| self.mb.note_refused_other())?;
        let msg = Bytes::from_slice(b);
        let n = msg.len() as i64;
        Ok(Box::new(DynStagedSend {
            permit,
            msg,
            from,
            sender_mod_name: crate::seam::current_sender_mod_name(),
            sender_actor,
            key,
            cause,
            bytes: bytes + n,
        }))
    }
    fn check_size(&self, size: usize) -> Result<(), CallError> {
        self.mb.check_bytes(size).inspect_err(|_| self.mb.note_refused_other())
    }
    fn note_refused_full(&self) {
        self.mb.note_refused_full();
    }
    fn note_refused_other(&self) {
        self.mb.note_refused_other();
    }
    fn try_recv(&self) -> Option<ErasedEnvelope> {
        self.mb.try_recv().map(dyn_erased)
    }
    /// One step under the queue lock.
    fn try_recv_if_seq(&self, seq: u64) -> Option<ErasedEnvelope> {
        self.mb.try_recv_if_seq(seq).map(dyn_erased)
    }
    fn try_start_if_seq(&self, seq: u64) -> Option<ErasedEnvelope> {
        self.mb.try_start_if_seq(seq).map(dyn_erased)
    }
    fn reserve_hand_on(
        &self,
        sender_id: u64,
        b: Bytes,
        with: TakeHanding,
    ) -> Result<crate::slot::TimedCommit, CallError> {
        self.mb.check_bytes(b.len())?;
        let bytes = crate::account::cost::ENVELOPE + b.len() as i64;
        let send = hand_on_to(&self.mb, sender_id, b, bytes)?;
        let core = self.core.clone();
        Ok(Box::new(move |rt| {
            let Some(h) = with() else { return Ok(()) };
            send(h, rt)?;
            if let Some(c) = core.upgrade() {
                c.settle_handed_on();
            }
            Ok(())
        }))
    }
    fn try_recv_all(&self) -> Vec<ErasedEnvelope> {
        self.mb.try_recv_all().into_iter().map(dyn_erased).collect()
    }
    fn peek_seq(&self) -> Option<u64> {
        self.mb.peek_seq()
    }
    fn room(&self) -> Option<Arc<dyn RoomWatch>> {
        Some(self.mb.clone())
    }
    fn peek_bytes(&self) -> Option<PeekedEnvelope> {
        self.mb.peek_with(|e| peeked(e, e.msg.clone()))
    }
    fn start_on_copy(&self, seq: u64) -> Option<PeekedEnvelope> {
        self.mb.start_on_copy(seq, |e| peeked(e, e.msg.clone()))
    }
    fn give_back(&self, seq: u64) {
        self.mb.give_back(seq)
    }
    fn notifier(&self) -> Arc<Notify> {
        self.mb.notify.clone()
    }
    fn depth(&self) -> usize {
        self.mb.depth()
    }
    fn set_overload(&self, s: Overload, cap: usize) {
        self.mb.set_strategy(s);
        self.mb.set_cap(cap);
    }
    fn set_reserve_share_pct(&self, pct: usize) {
        self.mb.set_reserve_share_pct(pct);
    }
    fn set_reserve_total_share_pct(&self, pct: usize) {
        self.mb.set_reserve_total_share_pct(pct);
    }
    fn dropped_for(&self, from: u32) -> u64 {
        *self.mb.oneway_dropped.lock().get(&from).unwrap_or(&0)
    }
    fn drain_fail(&self, why: CallError, now: crate::seam::Instant) {
        self.mb.drain_fail(why, now)
    }
    fn set_failed(&self, why: Option<String>) {
        self.mb.set_failed(why)
    }
    fn set_charge(&self, f: Arc<dyn Fn(u32, i64) + Send + Sync>) {
        *self.mb.charge.lock() = Some(f);
    }
}
