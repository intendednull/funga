//! Request mailboxes: one consumer, values moved (never cloned). The overload strategy is a
//! small replaceable part chosen by the receiving side. Rule kept by every strategy: a request
//! that will not be handled is reported to its sender, never lost silently. One-way messages
//! (no reply) are reported through the send result, the per-sender drop counter, and the
//! channel's dead-letter log.
use crate::chan::state::Cause;
#[cfg(feature = "faults")]
use crate::faults::{Fault, Injector, Issue};
use crate::notify::{Listener, Notify};
use crate::seam::Instant;
pub use funga_stroma_wire::{CallError, Refusal, RefusalReason};
use funga_stroma_wire::{Codec, Queue};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

// Oneshot reply
/// The asker waits for the answer, or it was a one-way message.
const ASKER_WAITS: u8 = 0;
/// The asker stopped waiting without being told anything: its future was dropped (it crashed, was
/// stopped, or waited only so long with `To::ask_timeout_still_do`). The request is still done.
const ASKER_LEFT: u8 = 1;
/// The asker was told [`CallError::Deadline`]: the request must not be started any more.
const ASKER_TOLD: u8 = 2;

struct OneInner<R> {
    val: Option<Result<R, CallError>>,
    waker: Option<Waker>,
    queue: Option<Weak<dyn Expired>>,
}
struct OneCell<R> {
    m: Mutex<OneInner<R>>,
    /// `ASKER_*`. Set to `ASKER_TOLD` only under `m`, so an answer and `Deadline` exclude each other.
    asker: AtomicU8,
    /// Asked with a limit after which it must not be done: its queue is told when the limit is over.
    limited: bool,
}

/// A queue that holds requests with a limit: told when one of them is over, so its place is free at once.
trait Expired: Send + Sync {
    fn remove_expired(&self);
}

/// What the far end of a reply knows about its asker, whatever the reply's type.
trait Asked: Send + Sync {
    fn asker(&self) -> u8;
    fn expire(&self) -> bool;
    fn enter(&self, queue: &dyn Fn() -> Weak<dyn Expired>) -> bool;
}
impl<R: Send> Asked for OneCell<R> {
    fn asker(&self) -> u8 {
        self.asker.load(Ordering::Acquire)
    }
    /// The limit is over. `false`: an answer is there already, and that is what the asker gets.
    fn expire(&self) -> bool {
        let queue = {
            let mut g = self.m.lock();
            if g.val.is_some() {
                return false;
            }
            // Without a limit of its own it is still to be done; the asker only stops waiting.
            if !self.limited {
                return true;
            }
            self.asker.store(ASKER_TOLD, Ordering::Release);
            g.queue.take()
        };
        if let Some(q) = queue.and_then(|q| q.upgrade()) {
            q.remove_expired();
        }
        true
    }
    /// The request is about to wait in `queue`. `false`: its asker has been told `Deadline`.
    fn enter(&self, queue: &dyn Fn() -> Weak<dyn Expired>) -> bool {
        if !self.limited {
            return true;
        }
        let mut g = self.m.lock();
        if self.asker() == ASKER_TOLD {
            return false;
        }
        g.queue = Some(queue());
        true
    }
}

/// Whether anybody still waits for the answer to a request ([`ReplyTx::watch`]).
#[derive(Clone)]
pub struct AskWatch(Arc<dyn Asked>);
impl AskWatch {
    /// False once the asker has gone, stopped waiting, or was told that its limit is over.
    pub fn is_wanted(&self) -> bool {
        self.0.asker() == ASKER_WAITS
    }
    /// Whether both watch the same request.
    pub fn is(&self, other: &AskWatch) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(&self.0), Arc::as_ptr(&other.0))
    }
    /// The asker's limit is over ([`Awaited::expire`]).
    pub fn expire(&self) -> bool {
        self.0.expire()
    }
}

/// The obligation to answer a request. There is one for each request, in one place at a time; dropped
/// unanswered it answers [`CallError::NoReply`], so an asker is never left without a word.
pub struct ReplyTx<R> {
    to: Option<ReplyTo<R>>,
    ledger: Option<Arc<Ledger>>,
}
enum ReplyTo<R> {
    Asker(Arc<OneCell<R>>),
    /// The answer is turned into another type first ([`ReplyTx::through`]).
    Through(Box<Through<R>>),
}
struct Through<R> {
    give: Box<dyn FnOnce(Result<R, CallError>) + Send>,
    watch: Option<AskWatch>,
}
pub struct ReplyRx<R> {
    inner: Arc<OneCell<R>>,
}

pub fn reply_pair<R>(ledger: Option<Arc<Ledger>>) -> (ReplyTx<R>, ReplyRx<R>) {
    reply_pair_for(ledger, false)
}
/// As [`reply_pair`]; `limited`: the asker will say when it is too late ([`until`]).
pub fn reply_pair_for<R>(ledger: Option<Arc<Ledger>>, limited: bool) -> (ReplyTx<R>, ReplyRx<R>) {
    let i = Arc::new(OneCell {
        m: Mutex::new(OneInner {
            val: None,
            waker: None,
            queue: None,
        }),
        asker: AtomicU8::new(ASKER_WAITS),
        limited,
    });
    (
        ReplyTx {
            to: Some(ReplyTo::Asker(i.clone())),
            ledger,
        },
        ReplyRx { inner: i },
    )
}

impl<R> ReplyTx<R> {
    pub fn send(mut self, v: Result<R, CallError>) {
        self.finish(v)
    }
    fn finish(&mut self, v: Result<R, CallError>) {
        let Some(to) = self.to.take() else { return };
        if let Some(l) = &self.ledger {
            l.settle(&v);
        }
        match to {
            ReplyTo::Asker(i) => {
                let w = {
                    let mut g = i.m.lock();
                    g.val = Some(v);
                    g.waker.take()
                };
                if let Some(w) = w {
                    w.wake();
                }
            }
            ReplyTo::Through(t) => (t.give)(v),
        }
    }
    pub fn is_open(&self) -> bool {
        self.to.is_some()
    }
    fn asker(&self) -> u8 {
        match &self.to {
            Some(ReplyTo::Asker(i)) => i.asker.load(Ordering::Acquire),
            Some(ReplyTo::Through(t)) => t.watch.as_ref().map_or(ASKER_WAITS, |w| w.0.asker()),
            None => ASKER_LEFT,
        }
    }
    /// A reply made by hand, for one that arrives as a function. `watch`: its asker, if known.
    pub fn from_fn(give: Box<dyn FnOnce(Result<R, CallError>) + Send>, watch: Option<AskWatch>) -> Self {
        ReplyTx {
            to: Some(ReplyTo::Through(Box::new(Through { give, watch }))),
            ledger: None,
        }
    }
}
impl<R: Send + 'static> ReplyTx<R> {
    pub fn watch(&self) -> Option<AskWatch> {
        match &self.to {
            Some(ReplyTo::Asker(i)) => Some(AskWatch(i.clone())),
            Some(ReplyTo::Through(t)) => t.watch.clone(),
            None => None,
        }
    }
    fn enter(&self, queue: &dyn Fn() -> Weak<dyn Expired>) -> bool {
        match &self.to {
            Some(ReplyTo::Asker(i)) => i.enter(queue),
            Some(ReplyTo::Through(t)) => t.watch.as_ref().is_none_or(|w| w.0.enter(queue)),
            None => true,
        }
    }
    /// The same obligation, for whoever answers with another type.
    pub fn through<A: Send + 'static>(self, f: impl FnOnce(A) -> Result<R, CallError> + Send + 'static) -> ReplyTx<A> {
        let watch = self.watch();
        ReplyTx::from_fn(Box::new(move |v| self.send(v.and_then(f))), watch)
    }
    /// Replace [`CallError::Gone`] with the value returned by `fallback`.
    /// All other answers and errors pass through unchanged and drop `fallback` unused.
    /// A panic in `fallback` is caught and answered as [`CallError::Crashed`] so the
    /// settling or teardown thread is never hurt.
    pub fn or_if_gone(self, fallback: impl FnOnce() -> R + Send + 'static) -> ReplyTx<R> {
        let watch = self.watch();
        ReplyTx::from_fn(
            Box::new(move |v| match v {
                Err(CallError::Gone(_)) if self.asker() == ASKER_WAITS => {
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(fallback))
                        .map_err(|e| CallError::Crashed(crate::func::runner::panic_msg(&e)));
                    self.send(res);
                }
                other => self.send(other),
            }),
            watch,
        )
    }
}
impl<R> Drop for ReplyTx<R> {
    fn drop(&mut self) {
        if self.to.is_some() {
            self.finish(Err(CallError::NoReply));
        }
    }
}
impl<R> ReplyRx<R> {
    pub fn try_take(&self) -> Option<Result<R, CallError>> {
        self.inner.m.lock().val.take()
    }
}
impl<R: Send + 'static> ReplyRx<R> {
    pub fn watch(&self) -> AskWatch {
        AskWatch(self.inner.clone())
    }
}
impl<R> Drop for ReplyRx<R> {
    fn drop(&mut self) {
        let _ = self
            .inner
            .asker
            .compare_exchange(ASKER_WAITS, ASKER_LEFT, Ordering::AcqRel, Ordering::Relaxed);
    }
}
impl<R> Future for ReplyRx<R> {
    type Output = Result<R, CallError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut g = self.inner.m.lock();
        if let Some(v) = g.val.take() {
            return Poll::Ready(v);
        }
        g.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// An answer that is waited for until a limit ([`until`]).
pub trait Awaited: Future + Unpin {
    /// The limit is over: `true` when the asker is to be told so, and the request, if it still waits
    /// in a queue, is taken out of it and never done; `false` when the answer is there already.
    fn expire(&self) -> bool;
}
impl<R: Send> Awaited for ReplyRx<R> {
    fn expire(&self) -> bool {
        self.inner.expire()
    }
}

/// Wait for an answer until `limit` ends; `None`: it ended first. (An answer may itself be `Err(Deadline)`, from a
/// limit further on.)
pub async fn until<T>(mut answer: impl Awaited<Output = T>, mut limit: impl Future<Output = ()> + Unpin) -> Option<T> {
    std::future::poll_fn(move |cx| {
        if let Poll::Ready(v) = Pin::new(&mut answer).poll(cx) {
            return Poll::Ready(Some(v));
        }
        if Pin::new(&mut limit).poll(cx).is_pending() {
            return Poll::Pending;
        }
        if answer.expire() {
            return Poll::Ready(None);
        }
        Pin::new(&mut answer).poll(cx).map(Some)
    })
    .await
}

// Handing on
/// One step of a request that was handed on: the slot it was in, and who had put it there. The runtime
/// writes it down; no handler can.
pub struct Passed {
    pub slot: u64,
    pub kind: Arc<str>,
    pub from: u32,
    pub sender_mod_name: Option<Arc<str>>,
    pub sender_actor: u64,
    pub before: Option<Arc<Passed>>,
}
/// The most steps a request may be handed on. A circle ends sooner: no slot sees a request twice.
pub const MAX_HANDED_ON: usize = 32;
impl Passed {
    /// The steps, the last first.
    pub fn steps(&self) -> impl Iterator<Item = &Passed> {
        std::iter::successors(Some(self), |p| p.before.as_deref())
    }
    /// The step in which the first asker put the request into a queue.
    pub fn first(&self) -> &Passed {
        self.steps().last().unwrap_or(self)
    }
}

/// What a request brings along when it is handed on: the reply (`None` for a one-way message) and its way so far.
pub struct Handing<R> {
    pub reply: Option<ReplyTx<R>>,
    pub passed: Arc<Passed>,
}
/// Where the runtime puts a [`Handing`] when the handler that handed the request on has ended well.
/// The staged message looks there at the commit; found empty, nothing was handed on.
pub type HandingCell<R> = Mutex<Option<Handing<R>>>;

// Ledger
const STRIPES: usize = 16;

#[repr(align(128))]
#[derive(Default)]
struct Stripe(AtomicU64);

/// A count that every worker adds to on every message and that is read only for reports and
/// settle checks. Each thread adds to its own cache line; a read sums them. Same
/// `fetch_add` / `load` surface as an `AtomicU64`; the value read is exact once
/// the writers are quiet (which is when the ledger is checked).
pub struct StripedCounter {
    stripes: [Stripe; STRIPES],
}

impl StripedCounter {
    pub fn new(v: u64) -> Self {
        let c = StripedCounter {
            stripes: Default::default(),
        };
        let [first, ..] = &c.stripes;
        first.0.store(v, Ordering::Relaxed);
        c
    }
    fn mine(&self) -> &AtomicU64 {
        thread_local! { static ANCHOR: u8 = const { 0 }; }
        // The thread's own TLS address picks its stripe: no shared state to assign one.
        let a = ANCHOR.with(|x| x as *const u8 as usize) as u64;
        let h = (a >> 6).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 60;
        let i = (h as usize) % STRIPES;
        let [first, ..] = &self.stripes;
        &self.stripes.get(i).unwrap_or(first).0
    }
    /// Adds `n`. Returns nothing meaningful (always 0): the total is only known by `load`.
    pub fn fetch_add(&self, n: u64, o: Ordering) -> u64 {
        self.mine().fetch_add(n, o);
        0
    }
    pub fn load(&self, o: Ordering) -> u64 {
        self.stripes.iter().fold(0u64, |acc, s| acc.wrapping_add(s.0.load(o)))
    }
}

impl std::fmt::Debug for StripedCounter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.load(Ordering::Relaxed))
    }
}

/// Per-runtime request accounting and monotonic send-sequence generator (no process-global
/// mutable state), for checking that every request was answered or reported as failed, refused,
/// or dropped.
#[derive(Debug)]
pub struct Ledger {
    #[cfg(feature = "faults")]
    pub faults: std::sync::OnceLock<Injector>,
    pub submitted: StripedCounter,
    pub answered: StripedCounter,
    pub failed: StripedCounter,
    pub refused: StripedCounter,
    pub dropped: StripedCounter,
    /// One-way messages lost with no report at all (must stay 0).
    pub silent: StripedCounter,
    /// Per-runtime monotonic message and group-event arrival-order sequence counter.
    send_seq: Arc<AtomicU64>,
    /// Test-only fault-injection switch: when false, drop-oldest omits drop reporting.
    pub tell_dropped: AtomicBool,
}

/// Snapshot of [`Ledger`] counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerSnapshot {
    pub submitted: u64,
    pub answered: u64,
    pub failed: u64,
    pub refused: u64,
    pub dropped: u64,
    pub silent: u64,
    pub send_seq: u64,
    pub tell_dropped: bool,
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            #[cfg(feature = "faults")]
            faults: std::sync::OnceLock::new(),
            submitted: StripedCounter::new(0),
            answered: StripedCounter::new(0),
            failed: StripedCounter::new(0),
            refused: StripedCounter::new(0),
            dropped: StripedCounter::new(0),
            silent: StripedCounter::new(0),
            send_seq: Arc::new(AtomicU64::new(1)),
            tell_dropped: AtomicBool::new(true),
        }
    }
    pub fn next_send_seq(&self) -> u64 {
        self.send_seq.fetch_add(1, Ordering::Relaxed)
    }
    /// Return a clone of the shared runtime-wide ordering counter so handler-group event
    /// subscriptions share one arrival order with group message mailboxes.
    pub fn shared_order_seq(&self) -> Arc<AtomicU64> {
        self.send_seq.clone()
    }
    /// Snapshot of all [`Ledger`] counters.
    pub fn snapshot(&self) -> LedgerSnapshot {
        let Ledger {
            submitted,
            answered,
            failed,
            refused,
            dropped,
            silent,
            send_seq,
            tell_dropped,
            ..
        } = self;
        LedgerSnapshot {
            submitted: submitted.load(Ordering::Relaxed),
            answered: answered.load(Ordering::Relaxed),
            failed: failed.load(Ordering::Relaxed),
            refused: refused.load(Ordering::Relaxed),
            dropped: dropped.load(Ordering::Relaxed),
            silent: silent.load(Ordering::Relaxed),
            send_seq: send_seq.load(Ordering::Relaxed),
            tell_dropped: tell_dropped.load(Ordering::Relaxed),
        }
    }
    pub fn settle<R>(&self, v: &Result<R, CallError>) {
        match v {
            Ok(_) => self.answered.fetch_add(1, Ordering::Relaxed),
            Err(CallError::Full)
            | Err(CallError::Refused(_))
            | Err(CallError::Gone(_))
            | Err(CallError::OutOfMemory)
            | Err(CallError::InvalidHandle) => self.refused.fetch_add(1, Ordering::Relaxed),
            Err(CallError::DroppedOldest) | Err(CallError::Superseded) => self.dropped.fetch_add(1, Ordering::Relaxed),
            Err(_) => self.failed.fetch_add(1, Ordering::Relaxed),
        };
    }
    pub fn outstanding(&self) -> i64 {
        let s = self.submitted.load(Ordering::Relaxed) as i64;
        s - (self.answered.load(Ordering::Relaxed)
            + self.failed.load(Ordering::Relaxed)
            + self.refused.load(Ordering::Relaxed)
            + self.dropped.load(Ordering::Relaxed)) as i64
    }
}

// Mailbox
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overload {
    /// Default: refuse at send time; the sender is told (`Err(Full)`).
    TellSender,
    /// Push out the oldest waiting message; its sender is told (`DroppedOldest`).
    DropOldest,
    /// The sender waits for space (`send_wait`); a plain `try_send` behaves as TellSender.
    Wait,
    /// Keep only the newest per key; the replaced sender is told (`Superseded`); when full and
    /// no same-key message exists, behaves as TellSender.
    NewestPerKey,
}

pub struct Envelope<Q, R> {
    pub msg: Q,
    pub reply: Option<ReplyTx<R>>,
    /// Module ID for host memory accounting (0 = native/host).
    pub from: u32,
    /// Immutable loader-assigned module instance name captured at submission time (`None` for root/native).
    pub sender_mod_name: Option<Arc<str>>,
    /// Actor ID of the sender, derived from the running actor's context (0 = outside an actor).
    pub sender_actor: u64,
    pub key: Option<u64>,
    pub at: Instant,
    pub cause: Option<Cause>,
    pub bytes: i64,
    /// Monotonic send sequence assigned on enqueue (strict cross-type group ordering).
    pub seq: u64,
    /// The way of a request that was handed on (`None`: it comes from its asker).
    pub passed: Option<Arc<Passed>>,
}

impl<Q, R> Envelope<Q, R> {
    /// Its asker was told `Deadline`: it is not to be started any more.
    fn is_expired(&self) -> bool {
        self.reply.as_ref().is_some_and(|r| r.asker() == ASKER_TOLD)
    }
}

/// A record of a one-way message that was not delivered.
#[derive(Debug, Clone)]
pub struct DeadLetter {
    pub from: u32,
    pub reason: CallError,
    pub at: Instant,
}

/// Default maximum share (percentage) of a target mailbox's capacity that a single sender may hold
/// as uncommitted staged-`tell` reservations at once (anti-starvation bound; min 1 slot).
pub const DEFAULT_STAGED_TELL_SENDER_SHARE_PCT: usize = 25;

/// Default maximum combined share (percentage) of a target mailbox's capacity that all senders
/// together may hold as uncommitted staged-`tell` reservations at once (min 1 slot, leaving at
/// least 50% of every mailbox free for immediate senders).
pub const DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT: usize = 50;

/// Configured queue and current limits on uncommitted sends, measured in places.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueLimits {
    pub queue: Queue,
    pub per_sender: usize,
    pub total: usize,
}

struct MailQueue<Q, R> {
    limits: Queue,
    per_message: usize,
    /// A receiver has said what it takes: the limits are its own, and not what an import assumed.
    declared: bool,
    /// Some of the places that are held may be from before the limits were declared: what comes into them is measured again.
    held_before: bool,
    q: VecDeque<Envelope<Q, R>>,
    /// The first message, by its number, while a handler that may decline runs on a copy of it: it has been
    /// started, so it stays though its limit ends.
    started: Option<u64>,
    reserved_total: usize,
    reserved_by_sender: Reservations,
}

/// Slot reservation in a [`Mailbox`] held by a staged one-way `tell` inside a `WriteTxn`.
/// Dropping without calling [`Mailbox::commit_reserved`] releases the reserved slot back to the
/// target mailbox immediately (no leaked capacity on `Err`, panic, trap, or cancellation).
pub struct MailPermit<Q: Send + 'static, R: Send + 'static> {
    mb: Arc<Mailbox<Q, R>>,
    sender_id: u64,
    committed: bool,
}

impl<Q: Send + 'static, R: Send + 'static> MailPermit<Q, R> {
    /// Adopt one place already reserved in `mb` for `sender_id` via [`Mailbox::reserve_places`].
    /// Dropping this permit without committing releases that place automatically.
    pub fn from_reserved_place(mb: Arc<Mailbox<Q, R>>, sender_id: u64) -> Self {
        Self {
            mb,
            sender_id,
            committed: false,
        }
    }
}

impl<Q: Send + 'static, R: Send + 'static> Drop for MailPermit<Q, R> {
    fn drop(&mut self) {
        if !self.committed {
            self.mb.release_reservation(self.sender_id);
        }
    }
}

/// An optional value behind a lock, with a lock-free "is anything there" flag kept in step by
/// the guard. The hot send and receive paths check the flag and take the lock only
/// when there is something to read: a mailbox is closed once, and charged only by a host.
pub struct OptCell<T> {
    m: Mutex<Option<T>>,
    some: AtomicBool,
}

impl<T> Default for OptCell<T> {
    fn default() -> Self {
        OptCell {
            m: Mutex::new(None),
            some: AtomicBool::new(false),
        }
    }
}

/// Write access to an [`OptCell`]; updates the flag when dropped.
pub struct OptGuard<'a, T> {
    g: parking_lot::MutexGuard<'a, Option<T>>,
    some: &'a AtomicBool,
}

impl<T> std::ops::Deref for OptGuard<'_, T> {
    type Target = Option<T>;
    fn deref(&self) -> &Option<T> {
        &self.g
    }
}
impl<T> std::ops::DerefMut for OptGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Option<T> {
        &mut self.g
    }
}
impl<T> Drop for OptGuard<'_, T> {
    fn drop(&mut self) {
        self.some.store(self.g.is_some(), Ordering::SeqCst);
    }
}

impl<T> OptCell<T> {
    pub fn lock(&self) -> OptGuard<'_, T> {
        OptGuard {
            g: self.m.lock(),
            some: &self.some,
        }
    }
    /// True when a value may be there (exact once writers are quiet). Lock-free.
    pub fn is_some_fast(&self) -> bool {
        self.some.load(Ordering::SeqCst)
    }
}

impl<T: Clone> OptCell<T> {
    /// The value, cloned; no lock when there is none.
    pub fn get(&self) -> Option<T> {
        if !self.is_some_fast() {
            return None;
        }
        self.m.lock().clone()
    }
}

fn overload_tag(s: Overload) -> u8 {
    match s {
        Overload::TellSender => 0,
        Overload::DropOldest => 1,
        Overload::Wait => 2,
        Overload::NewestPerKey => 3,
    }
}
fn overload_of(t: u8) -> Overload {
    match t {
        1 => Overload::DropOldest,
        2 => Overload::Wait,
        3 => Overload::NewestPerKey,
        _ => Overload::TellSender,
    }
}

/// Uncommitted reservations by sender: few at a time (bounded by the reservation caps), so a
/// short list beats a hash map.
#[derive(Default)]
struct Reservations(Vec<(u64, usize)>);

impl Reservations {
    fn held(&self, sender: u64) -> usize {
        self.0.iter().find(|(s, _)| *s == sender).map(|(_, n)| *n).unwrap_or(0)
    }
    fn add(&mut self, sender: u64) {
        self.add_n(sender, 1);
    }
    fn add_n(&mut self, sender: u64, count: usize) {
        if count == 0 {
            return;
        }
        match self.0.iter_mut().find(|(s, _)| *s == sender) {
            Some((_, n)) => *n = n.saturating_add(count),
            None => self.0.push((sender, count)),
        }
    }
    fn release(&mut self, sender: u64) {
        self.release_n(sender, 1);
    }
    fn release_n(&mut self, sender: u64, count: usize) {
        if count == 0 {
            return;
        }
        if let Some(p) = self.0.iter().position(|(s, _)| *s == sender) {
            let gone = match self.0.get_mut(p) {
                Some((_, n)) if *n <= count => true,
                Some((_, n)) => {
                    *n -= count;
                    false
                }
                None => false,
            };
            if gone {
                self.0.swap_remove(p);
            }
        }
    }
}

pub struct Mailbox<Q, R> {
    // The engine also serves native actors whose messages have no wire type.
    measure: fn(&Q) -> Option<usize>,
    #[cfg(feature = "faults")]
    pub(crate) kind: std::sync::OnceLock<Arc<str>>,
    #[cfg(feature = "faults")]
    held: AtomicBool,
    /// Itself, for requests with a limit to tell when it is over.
    me: Weak<Mailbox<Q, R>>,
    q: Mutex<MailQueue<Q, R>>,
    pub cap: std::sync::atomic::AtomicUsize,
    pub reserve_share_pct: std::sync::atomic::AtomicUsize,
    pub reserve_total_share_pct: std::sync::atomic::AtomicUsize,
    strategy: std::sync::atomic::AtomicU8,
    /// When false, this mailbox is served by a standalone single-handler actor that never reads
    /// cross-mailbox arrival order `Envelope.seq`, skipping the runtime-wide `send_seq` atomic
    /// `fetch_add` on enqueue. Reset to `true` when the standalone actor stops.
    track_seq: AtomicBool,
    /// Active tasks blocked in `send_wait`; `try_recv` notifies `space` only when non-zero.
    space_waiters: std::sync::atomic::AtomicUsize,
    pub notify: Arc<Notify>,
    pub space: Arc<Notify>,
    pub ledger: Arc<Ledger>,
    pub stats: MailStats,
    /// Per-sender count of one-way messages dropped (sender id -> count).
    pub oneway_dropped: Mutex<std::collections::HashMap<u32, u64>>,
    pub dead_letters: Mutex<VecDeque<DeadLetter>>,
    pub dead_letter_notify: Arc<Notify>,
    /// Account charged for queued bytes, by sender id. Looked up by the host.
    pub charge: OptCell<Arc<dyn Fn(u32, i64) + Send + Sync>>,
    /// Set when the slot is permanently removed (`Gone` or `Failed` rollback): senders are told
    /// why and nothing new is queued.
    pub closed: OptCell<CallError>,
    /// Set while the slot is `Failed`: senders are told it failed, and nothing is queued where
    /// no one will read it. Cleared when the slot revives.
    pub failed: OptCell<String>,
}

#[derive(Default, Debug)]
pub struct MailStats {
    pub accepted: AtomicU64,
    pub refused_full: AtomicU64,
    pub dropped_oldest: AtomicU64,
    pub superseded: AtomicU64,
    pub max_depth: AtomicU64,
}

pub enum SendError<Q> {
    Full(Q),
}

/// A refused push: the envelope back, with `Some(why)` when the mailbox refuses every send
/// (removed or failed) or `None` when it is full.
type PushRefused<Q, R> = (Box<Envelope<Q, R>>, Option<CallError>);

impl<Q, R> MailQueue<Q, R> {
    /// Told `Deadline` and not started: it will not be.
    fn is_over(&self, e: &Envelope<Q, R>) -> bool {
        e.is_expired() && self.started != Some(e.seq)
    }
}

struct SpaceWaiterGuard<'a>(&'a std::sync::atomic::AtomicUsize);
impl Drop for SpaceWaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<Q: Send + 'static, R: Send + 'static> Mailbox<Q, R> {
    #[cfg(feature = "faults")]
    fn injection(&self, accepts: impl Fn(Fault) -> bool) -> Option<Fault> {
        self.ledger.faults.get()?.hit(self.kind.get()?, accepts)
    }

    // Leave the envelope in the queue so removal and expiry see the real request.
    #[cfg(feature = "faults")]
    fn admitted(&self, e: &mut Envelope<Q, R>, first: bool) {
        let Some(control) = self.ledger.faults.get() else {
            return;
        };
        let Some(sys) = control.system.upgrade() else { return };
        if first
            && !self.held.load(Ordering::Relaxed)
            && let Some(Fault::Queued(delay)) = self.injection(|f| matches!(f, Fault::Queued(_)))
        {
            self.held.store(true, Ordering::Relaxed);
            let mailbox = self.me.clone();
            let wait = sys.rt.sleep(delay);
            sys.rt.spawn("release queue", async move {
                wait.await;
                if let Some(mb) = mailbox.upgrade() {
                    mb.held.store(false, Ordering::Relaxed);
                    mb.notify.notify();
                }
            });
        }
        if e.reply.is_some()
            && let Some(Fault::Answer(delay)) = self.injection(|f| matches!(f, Fault::Answer(_)))
            && let Some(tx) = e.reply.take()
        {
            let watch = tx.watch();
            let weak = control.system.clone();
            e.reply = Some(ReplyTx::from_fn(
                Box::new(move |answer| {
                    if let Some(sys) = weak.upgrade() {
                        let wait = sys.rt.sleep(delay);
                        sys.rt.spawn("late answer", async move {
                            wait.await;
                            tx.send(answer);
                        });
                    } else {
                        tx.send(answer);
                    }
                }),
                watch,
            ));
        }
    }

    /// Low-level engine mailbox for values without a codec. Charge the inline size.
    pub fn new(cap: usize, strategy: Overload, ledger: Arc<Ledger>) -> Arc<Self> {
        let places = cap.max(1);
        Self::open(
            Queue {
                places,
                bytes: places.saturating_mul(Queue::DEFAULT.per_message()),
            },
            strategy,
            ledger,
            |_| Some(std::mem::size_of::<Q>()),
        )
    }

    /// Slots declared through Stroma measure the actual encoded payload.
    pub(crate) fn bounded(limits: Queue, strategy: Overload, ledger: Arc<Ledger>) -> Arc<Self>
    where
        Q: Codec,
    {
        Self::open(limits, strategy, ledger, Q::message_size)
    }

    fn open(limits: Queue, strategy: Overload, ledger: Arc<Ledger>, measure: fn(&Q) -> Option<usize>) -> Arc<Self> {
        Arc::new_cyclic(|me| Mailbox {
            #[cfg(feature = "faults")]
            kind: std::sync::OnceLock::new(),
            #[cfg(feature = "faults")]
            held: AtomicBool::new(false),
            measure,
            me: me.clone(),
            q: Mutex::new(MailQueue {
                limits,
                per_message: limits.per_message(),
                declared: false,
                held_before: false,
                q: VecDeque::new(),
                started: None,
                reserved_total: 0,
                reserved_by_sender: Reservations::default(),
            }),
            cap: limits.places.into(),
            reserve_share_pct: DEFAULT_STAGED_TELL_SENDER_SHARE_PCT.into(),
            reserve_total_share_pct: DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT.into(),
            strategy: overload_tag(strategy).into(),
            track_seq: AtomicBool::new(true),
            space_waiters: std::sync::atomic::AtomicUsize::new(0),
            notify: Notify::new(),
            space: Notify::new(),
            ledger,
            stats: MailStats::default(),
            oneway_dropped: Mutex::new(Default::default()),
            dead_letters: Mutex::new(VecDeque::new()),
            dead_letter_notify: Notify::new(),
            charge: OptCell::default(),
            closed: OptCell::default(),
            failed: OptCell::default(),
        })
    }
    /// Why this mailbox refuses every send, if it does: removed (`Gone`) or failed (`Failed`).
    /// Checked under the queue lock by every path that queues, so a send cannot land after the
    /// drain that followed the mark (the mark is set before the drain takes the queue lock).
    #[inline(always)]
    fn refusal(&self) -> Option<CallError> {
        if !(self.closed.is_some_fast() | self.failed.is_some_fast()) {
            return None;
        }
        self.refusal_slow()
    }
    #[cold]
    #[inline(never)]
    fn refusal_slow(&self) -> Option<CallError> {
        if let Some(err) = self.closed.get() {
            return Some(err);
        }
        if let Some(r) = self.failed.get() {
            return Some(CallError::Failed(r));
        }
        None
    }
    /// Mark the mailbox failed (`Some(reason)`) or revived (`None`). Marking does not drain:
    /// the caller fails what is queued after the mark ([`Self::drain_fail`]).
    pub fn set_failed(&self, why: Option<String>) {
        *self.failed.lock() = why;
    }
    pub fn set_track_seq(&self, track: bool) {
        self.track_seq.store(track, Ordering::Release);
    }
    #[inline]
    fn notify_space(&self) {
        if self.space_waiters.load(Ordering::SeqCst) != 0 {
            self.space.notify();
        }
    }
    pub fn set_strategy(&self, s: Overload) {
        self.strategy.store(overload_tag(s), Ordering::Relaxed);
    }
    pub fn strategy(&self) -> Overload {
        overload_of(self.strategy.load(Ordering::Relaxed))
    }
    pub fn set_cap(&self, c: usize) {
        let mut mq = self.q.lock();
        let places = c.max(1);
        mq.limits = Queue {
            places,
            bytes: places.saturating_mul(mq.per_message),
        };
        self.cap.store(places, Ordering::Relaxed);
    }
    pub fn set_reserve_share_pct(&self, pct: usize) {
        self.reserve_share_pct.store(pct.clamp(1, 100), Ordering::Relaxed);
    }
    pub fn set_reserve_total_share_pct(&self, pct: usize) {
        self.reserve_total_share_pct.store(pct.clamp(1, 100), Ordering::Relaxed);
    }
    pub fn depth(&self) -> usize {
        self.q.lock().q.len()
    }
    pub fn reserved_depth(&self) -> usize {
        self.q.lock().reserved_total
    }
    /// Peek the send sequence number of the oldest waiting message without popping it.
    pub fn peek_seq(&self) -> Option<u64> {
        self.peek_with(|e| e.seq)
    }

    fn max_sender_reserve(&self, cap: usize) -> usize {
        let pct = self.reserve_share_pct.load(Ordering::Relaxed).clamp(1, 100);
        (cap.saturating_mul(pct) / 100).max(1)
    }

    fn max_total_reserve(&self, cap: usize) -> usize {
        let pct = self.reserve_total_share_pct.load(Ordering::Relaxed).clamp(1, 100);
        (cap.saturating_mul(pct) / 100).max(1).min(cap)
    }

    fn release_reservation(&self, sender_id: u64) {
        self.release_places(sender_id, 1);
    }

    /// Speculatively reserve up to `want` places for `sender_id` in one lock acquisition
    /// (active-turn reservation), obeying the per-sender (`25%`) and total uncommitted (`50%`) shares.
    /// Does not bump refusal counters when fewer than `want` places are free; call [`Self::note_refused_full`]
    /// only when an actual guest send hits `0` available places.
    /// The refusal check runs before `self.q.lock()` as a fast path; `commit_reserved_inner`
    /// re-checks under `self.q.lock()` and releases the reserved place before refusing.
    pub fn reserve_places(&self, sender_id: u64, want: usize) -> Result<usize, CallError> {
        if let Some(why) = self.refusal() {
            return Err(why);
        }
        // A guest receives its synchronous send credits on entry to a turn.
        #[cfg(feature = "faults")]
        if want != 0 && self.injection(|f| f == Fault::Full).is_some() {
            return Ok(0);
        }
        if want == 0 {
            return Ok(0);
        }
        let mut mq = self.q.lock();
        let cap = self.cap.load(Ordering::Relaxed);
        let max_per_sender = self.max_sender_reserve(cap);
        let max_total = self.max_total_reserve(cap);
        let strat = self.strategy();
        let held = mq.reserved_by_sender.held(sender_id);
        let sender_avail = max_per_sender.saturating_sub(held);
        let total_avail = max_total.saturating_sub(mq.reserved_total);
        let cap_avail = match strat {
            Overload::DropOldest => cap.saturating_sub(mq.reserved_total),
            Overload::TellSender | Overload::Wait | Overload::NewestPerKey => {
                cap.saturating_sub(mq.q.len().saturating_add(mq.reserved_total))
            }
        };
        let granted = want.min(sender_avail).min(total_avail).min(cap_avail);
        if granted > 0 {
            mq.reserved_total = mq.reserved_total.saturating_add(granted);
            mq.reserved_by_sender.add_n(sender_id, granted);
        }
        Ok(granted)
    }

    /// Release `count` unused active-turn places previously reserved via [`Self::reserve_places`].
    pub fn release_places(&self, sender_id: u64, count: usize) {
        if count == 0 {
            return;
        }
        {
            let mut mq = self.q.lock();
            mq.reserved_total = mq.reserved_total.saturating_sub(count);
            mq.reserved_by_sender.release_n(sender_id, count);
            mq.held_before &= mq.reserved_total > 0;
        }
        self.notify_space();
    }

    /// Maximum places one sender may hold under `reserve_share_pct` (`25%` default).
    pub fn max_sender_places(&self) -> usize {
        self.max_sender_reserve(self.cap.load(Ordering::Relaxed))
    }

    /// Record an actual one-way send refusal (`CallError::Full`) on mailbox stats and runtime ledger.
    pub fn note_refused_full(&self) {
        self.stats.refused_full.fetch_add(1, Ordering::Relaxed);
        self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
        self.ledger.refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Record an actual one-way send refusal (`CallError::Gone` / `Refused`) on runtime ledger.
    pub fn note_refused_other(&self) {
        self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
        self.ledger.refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Reserve one slot for a staged one-way `tell` inside a `WriteTxn`.
    /// Returns `Err(CallError::Full)` immediately if the mailbox is full or this sender has
    /// reached its per-sender reservation share (`reserve_share_pct`, min 1 slot).
    /// The refusal check runs before `self.q.lock()` as a fast path; `commit_reserved_inner`
    /// re-checks under `self.q.lock()` and releases the reserved place before refusing.
    pub fn reserve_slot(self: &Arc<Self>, sender_id: u64) -> Result<MailPermit<Q, R>, CallError> {
        self.reserve_sized(sender_id, 0)
    }

    fn measure(&self, msg: &Q) -> Result<usize, CallError> {
        (self.measure)(msg).ok_or_else(|| {
            CallError::Failed("cannot measure message: implement Codec::encoded_len or encode_bounded".into())
        })
    }

    pub(crate) fn reserve_message(self: &Arc<Self>, sender_id: u64, msg: &Q) -> Result<MailPermit<Q, R>, CallError> {
        self.reserve_sized(sender_id, self.measure(msg)?)
    }

    /// Check bytes before copying or decoding a payload supplied by a module.
    pub(crate) fn check_bytes(&self, size: usize) -> Result<(), CallError> {
        check_size(size, self.q.lock().per_message)
    }

    fn reserve_sized(self: &Arc<Self>, sender_id: u64, size: usize) -> Result<MailPermit<Q, R>, CallError> {
        if let Some(why) = self.refusal() {
            self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
            self.ledger.refused.fetch_add(1, Ordering::Relaxed);
            return Err(why);
        }
        let mut mq = self.q.lock();
        let cap = self.cap.load(Ordering::Relaxed);
        let max_per_sender = self.max_sender_reserve(cap);
        let max_total = self.max_total_reserve(cap);
        let strat = self.strategy();
        if let Err(e) = check_size(size, mq.per_message) {
            drop(mq);
            self.note_refused_other();
            return Err(e);
        }
        let held = mq.reserved_by_sender.held(sender_id);
        #[cfg(feature = "faults")]
        if self.injection(|f| f == Fault::Full).is_some() {
            drop(mq);
            self.note_refused_full();
            return Err(CallError::Full);
        }
        if held >= max_per_sender || mq.reserved_total >= max_total {
            drop(mq);
            self.stats.refused_full.fetch_add(1, Ordering::Relaxed);
            self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
            self.ledger.refused.fetch_add(1, Ordering::Relaxed);
            return Err(CallError::Full);
        }
        let full = match strat {
            Overload::DropOldest => mq.reserved_total >= cap,
            Overload::TellSender | Overload::Wait | Overload::NewestPerKey => {
                mq.q.len().saturating_add(mq.reserved_total) >= cap
            }
        };
        if full {
            drop(mq);
            self.stats.refused_full.fetch_add(1, Ordering::Relaxed);
            self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
            self.ledger.refused.fetch_add(1, Ordering::Relaxed);
            return Err(CallError::Full);
        }
        mq.reserved_total = mq.reserved_total.saturating_add(1);
        mq.reserved_by_sender.add(sender_id);
        Ok(MailPermit {
            mb: self.clone(),
            sender_id,
            committed: false,
        })
    }

    /// Fulfill a previously reserved staged-`tell` permit at handler commit time.
    pub fn commit_reserved(permit: MailPermit<Q, R>, e: Envelope<Q, R>) -> Result<(), CallError> {
        let at = e.at;
        Self::commit_reserved_inner(permit, e, move || at)
    }

    /// Fulfill a previously reserved staged-`tell` permit, reading the monotonic clock lazily
    /// only if the mailbox is closed or drops/supersedes a message.
    pub fn commit_reserved_lazy(
        permit: MailPermit<Q, R>,
        e: Envelope<Q, R>,
        rt: &crate::seam::Rt,
    ) -> Result<(), CallError> {
        Self::commit_reserved_inner(permit, e, || rt.now())
    }

    fn commit_reserved_inner(
        mut permit: MailPermit<Q, R>,
        mut e: Envelope<Q, R>,
        now_fn: impl FnOnce() -> Instant,
    ) -> Result<(), CallError> {
        permit.committed = true;
        let mb = &permit.mb;
        let sender_id = permit.sender_id;
        // A request handed on was counted when it was asked, and is settled by its answer.
        if e.reply.is_none() {
            mb.ledger.submitted.fetch_add(1, Ordering::Relaxed);
        }
        let strat = mb.strategy();
        let mut mq = mb.q.lock();
        let cap = mb.cap.load(Ordering::Relaxed);
        let held = mq.reserved_total > 0;
        // Measured when it was staged, but the receiver may have come since, and take less.
        let too_large = if mq.held_before {
            mb.measure(&e.msg).and_then(|n| check_size(n, mq.per_message)).err()
        } else {
            None
        };
        mq.reserved_total = mq.reserved_total.saturating_sub(1);
        mq.reserved_by_sender.release(sender_id);
        mq.held_before &= mq.reserved_total > 0;
        // Handed on, it is queued even here: whoever did that settles the slot next (`SlotCore::settle_handed_on`),
        // and there it is answered.
        if let Some(why) = mb.refusal().filter(|_| e.passed.is_none()).or(too_large) {
            drop(mq);
            mb.notify_space();
            if let Some(tx) = e.reply.take() {
                tx.send(Err(why));
                return Ok(());
            }
            let now = now_fn();
            mb.ledger.dropped.fetch_add(1, Ordering::Relaxed);
            *mb.oneway_dropped.lock().entry(e.from).or_default() += 1;
            let mut d = mb.dead_letters.lock();
            if d.len() >= 1024 {
                d.pop_front();
            }
            d.push_back(DeadLetter {
                from: e.from,
                reason: why.clone(),
                at: now,
            });
            drop(d);
            mb.dead_letter_notify.notify();
            return Err(why);
        }
        // The lock is not given back before `e` is queued: in between, the mailbox could be closed and drained, and
        // `e` would lie there for ever. Who makes room for it is told afterwards.
        let mut pushed_out = None;
        if strat == Overload::NewestPerKey
            && let Some(k) = e.key
            && let Some(p) = mq.q.iter().position(|x| x.key == Some(k))
            && let Some(old) = mq.q.remove(p)
        {
            mb.stats.superseded.fetch_add(1, Ordering::Relaxed);
            pushed_out = Some((old, CallError::Superseded));
        }
        if mq.q.len() >= cap {
            match strat {
                Overload::DropOldest => {
                    if let Some(old) = mq.q.pop_front() {
                        mb.stats.dropped_oldest.fetch_add(1, Ordering::Relaxed);
                        pushed_out = Some((old, CallError::DroppedOldest));
                    }
                }
                // It has its place, also if the receiver declared fewer places since.
                Overload::TellSender | Overload::Wait | Overload::NewestPerKey if held => {}
                Overload::TellSender | Overload::Wait | Overload::NewestPerKey => {
                    drop(mq);
                    mb.notify_space();
                    mb.stats.refused_full.fetch_add(1, Ordering::Relaxed);
                    if let Some(tx) = e.reply.take() {
                        tx.send(Err(CallError::Full));
                        return Ok(());
                    }
                    mb.ledger.refused.fetch_add(1, Ordering::Relaxed);
                    return Err(CallError::Full);
                }
            }
        }
        let now = pushed_out.is_some().then(now_fn);
        if let Some(now) = now {
            e.at = now;
        }
        if !mb.enters(&e) {
            drop(mq);
            mb.notify_space();
            bury(e);
        } else {
            if e.seq == 0 && mb.track_seq.load(Ordering::Relaxed) {
                e.seq = mb.ledger.next_send_seq();
            }
            #[cfg(feature = "faults")]
            mb.admitted(&mut e, mq.q.is_empty());
            mb.do_charge(&e);
            mq.q.push_back(e);
            let d = mq.q.len() as u64;
            drop(mq);
            mb.stats.accepted.fetch_add(1, Ordering::Relaxed);
            if d > mb.stats.max_depth.load(Ordering::Relaxed) {
                mb.stats.max_depth.fetch_max(d, Ordering::Relaxed);
            }
            mb.notify.notify();
        }
        if let (Some((old, why)), Some(now)) = (pushed_out, now) {
            mb.report_drop(old, why, now);
        }
        Ok(())
    }

    fn report_drop(&self, e: Envelope<Q, R>, why: CallError, now: Instant) {
        self.uncharge(&e);
        let tell = self.ledger.tell_dropped.load(Ordering::Relaxed);
        match e.reply {
            Some(tx) => {
                if tell {
                    tx.send(Err(why));
                } else {
                    std::mem::forget(tx);
                    self.ledger.silent.fetch_add(1, Ordering::Relaxed);
                }
            }
            None => {
                if tell {
                    self.ledger.dropped.fetch_add(1, Ordering::Relaxed);
                    *self.oneway_dropped.lock().entry(e.from).or_default() += 1;
                    let mut d = self.dead_letters.lock();
                    if d.len() >= 1024 {
                        d.pop_front();
                    }
                    d.push_back(DeadLetter {
                        from: e.from,
                        reason: why,
                        at: now,
                    });
                    drop(d);
                    self.dead_letter_notify.notify();
                } else {
                    self.ledger.silent.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
    fn do_charge(&self, e: &Envelope<Q, R>) {
        if self.charge.is_some_fast()
            && let Some(c) = &*self.charge.lock()
        {
            c(e.from, e.bytes)
        }
    }
    fn uncharge(&self, e: &Envelope<Q, R>) {
        if self.charge.is_some_fast()
            && let Some(c) = &*self.charge.lock()
        {
            c(e.from, -e.bytes)
        }
    }

    /// Non-waiting send. Applies the strategy.
    pub fn try_send(&self, e: Envelope<Q, R>) -> Result<(), (Box<Envelope<Q, R>>, CallError)> {
        self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
        match self.push(e, false) {
            Ok(()) => Ok(()),
            Err((mut e, Some(why))) => {
                match e.reply.take() {
                    Some(tx) => tx.send(Err(why.clone())),
                    None => {
                        self.ledger.refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err((e, why))
            }
            Err((mut e, None)) => {
                self.stats.refused_full.fetch_add(1, Ordering::Relaxed);
                match e.reply.take() {
                    Some(tx) => tx.send(Err(CallError::Full)),
                    None => {
                        self.ledger.refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err((e, CallError::Full))
            }
        }
    }

    /// Queue `e`. On refusal the envelope comes back with `Some(why)` when the mailbox refuses
    /// every send (removed or failed), or `None` when it is full.
    fn push(&self, mut e: Envelope<Q, R>, waiting: bool) -> Result<(), PushRefused<Q, R>> {
        let now = e.at;
        let size = self.measure(&e.msg);
        let strat = if waiting { Overload::Wait } else { self.strategy() };
        let mut mq = self.q.lock();
        let cap = self.cap.load(Ordering::Relaxed);
        if let Err(why) = size.and_then(|n| check_size(n, mq.per_message)) {
            drop(mq);
            return Err((Box::new(e), Some(why)));
        }
        if let Some(why) = self.refusal() {
            drop(mq);
            return Err((Box::new(e), Some(why)));
        }
        #[cfg(feature = "faults")]
        if !waiting && self.injection(|f| f == Fault::Full).is_some() {
            return Err((Box::new(e), None));
        }
        if strat == Overload::NewestPerKey
            && let Some(k) = e.key
            && let Some(p) = mq.q.iter().position(|x| x.key == Some(k))
            && let Some(old) = mq.q.remove(p)
        {
            self.stats.superseded.fetch_add(1, Ordering::Relaxed);
            drop(mq);
            self.report_drop(old, CallError::Superseded, now);
            mq = self.q.lock();
            if let Some(why) = self.refusal() {
                drop(mq);
                return Err((Box::new(e), Some(why)));
            }
        }
        if mq.q.len().saturating_add(mq.reserved_total) >= cap {
            match strat {
                Overload::TellSender | Overload::Wait | Overload::NewestPerKey => return Err((Box::new(e), None)),
                Overload::DropOldest => {
                    if let Some(old) = mq.q.pop_front() {
                        self.stats.dropped_oldest.fetch_add(1, Ordering::Relaxed);
                        drop(mq);
                        self.report_drop(old, CallError::DroppedOldest, now);
                        mq = self.q.lock();
                        if let Some(why) = self.refusal() {
                            drop(mq);
                            return Err((Box::new(e), Some(why)));
                        }
                    } else {
                        return Err((Box::new(e), None));
                    }
                }
            }
        }
        if !self.enters(&e) {
            drop(mq);
            bury(e);
            return Ok(());
        }
        if e.seq == 0 && self.track_seq.load(Ordering::Relaxed) {
            e.seq = self.ledger.next_send_seq();
        }
        #[cfg(feature = "faults")]
        self.admitted(&mut e, mq.q.is_empty());
        self.do_charge(&e);
        mq.q.push_back(e);
        let d = mq.q.len() as u64;
        drop(mq);
        self.stats.accepted.fetch_add(1, Ordering::Relaxed);
        if d > self.stats.max_depth.load(Ordering::Relaxed) {
            self.stats.max_depth.fetch_max(d, Ordering::Relaxed);
        }
        self.notify.notify();
        Ok(())
    }

    pub async fn send_wait(&self, e: Envelope<Q, R>) -> Result<(), CallError> {
        struct PendingSendGuard<'a, Q, R> {
            ledger: &'a Ledger,
            env: Option<Envelope<Q, R>>,
        }
        impl<Q, R> Drop for PendingSendGuard<'_, Q, R> {
            fn drop(&mut self) {
                if let Some(env) = self.env.take()
                    && env.reply.is_none()
                {
                    // Requests settle once through `ReplyTx::drop` (`NoReply` -> `failed`).
                    // A cancelled one-way send has no reply handle; count it as refused so the
                    // ledger settles once.
                    self.ledger.refused.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        self.ledger.submitted.fetch_add(1, Ordering::Relaxed);
        self.space_waiters.fetch_add(1, Ordering::SeqCst);
        let _guard = SpaceWaiterGuard(&self.space_waiters);
        let mut pending = PendingSendGuard {
            ledger: &self.ledger,
            env: Some(e),
        };
        #[cfg(feature = "faults")]
        if self.refusal().is_none()
            && let Some(f) = self.injection(|f| matches!(f, Fault::Wait(_) | Fault::Full))
            && let Some(sys) = self.ledger.faults.get().and_then(|c| c.system.upgrade())
        {
            let delay = match f {
                Fault::Wait(d) => d,
                _ => std::time::Duration::from_millis(1),
            };
            let mut wait = sys.rt.sleep(delay);
            drop(sys);
            let mut space = self.space.listener();
            std::future::poll_fn(|cx| {
                if wait.as_mut().poll(cx).is_ready() || self.refusal().is_some() {
                    return Poll::Ready(());
                }
                if space.poll_changed(cx).is_ready() {
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            })
            .await;
        }
        loop {
            let mut l = self.space.listener();
            let Some(e) = pending.env.take() else {
                return Err(CallError::Failed("send_wait missing pending envelope".into()));
            };
            // `push` checks `self.refusal()` under `self.q.lock()` and returns `Err((back, Some(why)))`
            // for closed/failed mailboxes, settling `back.reply` once or counting one one-way refusal.
            // `drain_fail` / `fail_all` notifies `space`, so a sender waiting here wakes and sees it.
            match self.push(e, true) {
                Ok(()) => return Ok(()),
                Err((mut back, Some(why))) => {
                    if let Some(tx) = back.reply.take() {
                        tx.send(Err(why.clone()));
                    } else {
                        self.ledger.refused.fetch_add(1, Ordering::Relaxed);
                    }
                    return Err(why);
                }
                Err((back, None)) => {
                    pending.env = Some(*back);
                    l.changed().await;
                }
            }
        }
    }

    /// Whether `e` may wait here: a request with a limit is told which queue it is in; one whose asker
    /// was told `Deadline` on the way is not queued.
    fn enters(&self, e: &Envelope<Q, R>) -> bool {
        let Some(tx) = &e.reply else { return true };
        tx.enter(&|| self.me.clone())
    }

    /// Work on the queue with no expired request at its head. Those found there are answered (their
    /// asker has its `Deadline` already) and their places are free, after the lock is given back.
    fn at_head<T: Default>(&self, f: impl FnOnce(&mut MailQueue<Q, R>) -> T) -> T {
        #[cfg(feature = "faults")]
        if self.held.load(Ordering::Relaxed) {
            return T::default();
        }
        let mut over = Vec::new();
        let out = {
            let mut mq = self.q.lock();
            while mq.q.front().is_some_and(|e| mq.is_over(e)) {
                over.extend(mq.q.pop_front());
            }
            f(&mut mq)
        };
        if !over.is_empty() {
            self.bury_all(over);
        }
        out
    }
    #[cold]
    fn bury_all(&self, over: Vec<Envelope<Q, R>>) {
        for e in over {
            self.uncharge(&e);
            bury(e);
        }
        self.notify_space();
    }

    /// Read the oldest waiting envelope in place, under the queue lock, without taking it
    /// (for handler decline: the input stays first in its queue while its handler runs on a copy).
    pub fn peek_with<T>(&self, f: impl FnOnce(&Envelope<Q, R>) -> T) -> Option<T> {
        self.at_head(|mq| mq.q.front().map(f))
    }

    /// As [`Self::peek_with`], for a handler that now runs on what `f` makes of the message numbered `seq`. Until
    /// [`Self::try_recv_if_seq`] takes the message or [`Self::give_back`] says that it was declined, the end of its
    /// limit does not remove it: its asker has its `Deadline`, and the run goes on to its end.
    pub fn start_on_copy<T>(&self, seq: u64, f: impl FnOnce(&Envelope<Q, R>) -> T) -> Option<T> {
        self.at_head(|mq| {
            let copy = mq.q.front().filter(|e| e.seq == seq).map(f)?;
            mq.started = Some(seq);
            Some(copy)
        })
    }
    /// The handler declined the message numbered `seq`: not started any more. If its limit has ended, it goes.
    pub fn give_back(&self, seq: u64) {
        {
            let mut mq = self.q.lock();
            if mq.started != Some(seq) {
                return;
            }
            mq.started = None;
        }
        self.at_head(|_| {});
    }

    /// Take the oldest waiting envelope only if it is still the one numbered `seq` (handler
    /// decline: settle the input the handler ran on, never one that arrived after a drain). Its limit
    /// may have ended meanwhile: the handler has run, so it is taken all the same.
    pub fn try_recv_if_seq(&self, seq: u64) -> Option<Envelope<Q, R>> {
        let e = {
            let mut mq = self.q.lock();
            if mq.started == Some(seq) {
                mq.started = None;
            }
            if mq.q.front().is_some_and(|e| e.seq == seq) {
                mq.q.pop_front()
            } else {
                None
            }
        };
        self.taken(e)
    }

    /// Take the oldest waiting envelope if it is the one numbered `seq`, to start on it now. `None` if it
    /// is not there any more or its limit has ended: what is oldest then has to be looked up again, or
    /// a later message would overtake what came to the group before it.
    pub fn try_start_if_seq(&self, seq: u64) -> Option<Envelope<Q, R>> {
        self.taken(self.at_head(|mq| {
            if mq.q.front().is_some_and(|e| e.seq == seq) {
                mq.q.pop_front()
            } else {
                None
            }
        }))
    }

    pub fn try_recv(&self) -> Option<Envelope<Q, R>> {
        self.taken(self.at_head(|mq| mq.q.pop_front()))
    }

    #[inline]
    fn taken(&self, e: Option<Envelope<Q, R>>) -> Option<Envelope<Q, R>> {
        if let Some(e) = &e {
            self.uncharge(e);
            self.notify_space();
        }
        e
    }

    /// Drain every currently waiting envelope in FIFO order (for `Batch<M>` handlers).
    pub fn try_recv_all(&self) -> Vec<Envelope<Q, R>> {
        #[cfg(feature = "faults")]
        if self.held.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let mut all: Vec<_> = self.q.lock().q.drain(..).collect();
        if !all.is_empty() {
            for e in &all {
                self.uncharge(e);
            }
            self.notify_space();
            for e in all.extract_if(.., |e| e.is_expired()) {
                bury(e);
            }
        }
        all
    }

    pub fn listener(&self) -> Listener {
        self.notify.listener_from(0)
    }

    /// Fail every queued envelope with `why`. When `close` is true, permanently closes the
    /// mailbox for `Gone` and `Failed` reasons (when the slot itself is removed),
    /// preserving any earlier close reason; when `close` is false, drains without permanently
    /// closing so a revivable slot can reopen.
    pub fn fail_all(&self, why: CallError, close: bool, now: Instant) {
        if close && matches!(&why, CallError::Gone(_) | CallError::Failed(_)) {
            {
                let mut g = self.closed.lock();
                if g.is_none() {
                    *g = Some(why.clone());
                }
            }
            *self.failed.lock() = None;
        }
        self.drain_only(why, now);
    }
    pub fn drain_fail(&self, why: CallError, now: Instant) {
        if matches!(&why, CallError::Gone(_)) {
            {
                let mut g = self.closed.lock();
                if g.is_none() {
                    *g = Some(why.clone());
                }
            }
            *self.failed.lock() = None;
        }
        self.drain_only(why, now);
    }
    fn drain_only(&self, why: CallError, now: Instant) {
        let all: Vec<_> = self.q.lock().q.drain(..).collect();
        for e in all {
            self.undelivered(e, why.clone(), now);
        }
        self.space.notify();
    }
    /// A message taken out of the queue unhandled: its asker is told, or a one-way message is written down.
    fn undelivered(&self, e: Envelope<Q, R>, why: CallError, now: Instant) {
        #[cfg(feature = "faults")]
        if e.reply.is_none()
            && let (Some(f), Some(kind)) = (self.ledger.faults.get(), self.kind.get())
        {
            f.record(Issue::Discarded, kind, why.to_string());
        }
        self.uncharge(&e);
        match e.reply {
            Some(tx) => tx.send(Err(why)),
            None => {
                self.ledger.dropped.fetch_add(1, Ordering::Relaxed);
                *self.oneway_dropped.lock().entry(e.from).or_default() += 1;
                let mut d = self.dead_letters.lock();
                if d.len() >= 1024 {
                    d.pop_front();
                }
                d.push_back(DeadLetter {
                    from: e.from,
                    reason: why,
                    at: now,
                });
            }
        }
    }
}

/// Settle a request that is not started because its asker was told `Deadline`.
fn bury<Q, R>(e: Envelope<Q, R>) {
    if let Some(tx) = e.reply {
        tx.send(Err(CallError::Deadline));
    }
}

impl<Q: Send + 'static, R: Send + 'static> Expired for Mailbox<Q, R> {
    /// A limit has ended: free the places of the requests that will not be done, without waiting for the
    /// handler. Whoever waits for room is told, and the group too: the one it is parked on may be gone.
    fn remove_expired(&self) {
        let over: Vec<_> = {
            let mut mq = self.q.lock();
            if !mq.q.iter().any(|e| mq.is_over(e)) {
                return;
            }
            let all = std::mem::take(&mut mq.q);
            let (over, rest): (Vec<_>, Vec<_>) = all.into_iter().partition(|e| mq.is_over(e));
            mq.q = rest.into();
            over
        };
        self.bury_all(over);
        self.notify.notify();
    }
}

/// Answers a number of requests with one error ([`MailCtl::take_handed_on`]).
pub(crate) type AnswerAll = Box<dyn FnOnce(CallError, Instant)>;

fn check_size(size: usize, limit: usize) -> Result<(), CallError> {
    if size > limit {
        Err(CallError::TooLarge { size, limit })
    } else {
        Ok(())
    }
}

/// What the runtime does to a request slot's mailbox without knowing its types.
pub(crate) trait MailCtl: Send + Sync {
    fn limits(&self) -> QueueLimits;
    /// The receiver has come, with its limits. They hold from now on, whatever an import assumed: what waits stays, except what is
    /// too large, which is answered so; a place that is held stays valid. An error if there is another receiver with other limits;
    /// `placeholder`: nobody serves the slot.
    fn declare(&self, limits: Queue, placeholder: bool, now: Instant) -> Result<(), String>;
    /// The slot waits for a receiver again, which may have other limits.
    fn receiver_left(&self);
    fn set_failed(&self, why: Option<String>);
    /// Whether any uncommitted send/hand-on reservation is currently held in this mailbox.
    fn has_reserved(&self) -> bool;
    /// Take out every waiting request that was handed on; the others stay. What is returned answers them, and is to be
    /// called with no lock held: it wakes askers and runs what turns their replies into another type.
    fn take_handed_on(self: Arc<Self>) -> Option<AnswerAll>;
}
impl<Q: Send + 'static, R: Send + 'static> MailCtl for Mailbox<Q, R> {
    fn limits(&self) -> QueueLimits {
        let queue = self.q.lock().limits;
        QueueLimits {
            queue,
            per_sender: self.max_sender_reserve(queue.places),
            total: self.max_total_reserve(queue.places),
        }
    }
    fn declare(&self, limits: Queue, placeholder: bool, now: Instant) -> Result<(), String> {
        let mut mq = self.q.lock();
        let too_large = if mq.limits == limits {
            Vec::new()
        } else {
            if !placeholder || mq.declared {
                return Err(format!(
                    "conflicting queue limits: another receiver declared {:?}, requested {limits:?}",
                    mq.limits
                ));
            }
            mq.limits = limits;
            mq.per_message = limits.per_message();
            mq.held_before = mq.reserved_total > 0;
            self.cap.store(limits.places, Ordering::Relaxed);
            let waiting = std::mem::take(&mut mq.q);
            let fits = |e: &Envelope<Q, R>| self.measure(&e.msg).and_then(|n| check_size(n, mq.per_message));
            let (stays, goes): (Vec<_>, Vec<_>) =
                waiting.into_iter().map(|e| (fits(&e), e)).partition(|(f, _)| f.is_ok());
            mq.q = stays.into_iter().map(|(_, e)| e).collect();
            goes
        };
        mq.declared = true;
        drop(mq);
        for (why, e) in too_large {
            if let Err(why) = why {
                self.undelivered(e, why, now);
            }
        }
        // Whoever waits for room looks at the new limits.
        self.space.notify();
        Ok(())
    }
    fn receiver_left(&self) {
        self.q.lock().declared = false;
    }
    fn set_failed(&self, why: Option<String>) {
        Mailbox::set_failed(self, why)
    }
    fn has_reserved(&self) -> bool {
        self.q.lock().reserved_total > 0
    }
    fn take_handed_on(self: Arc<Self>) -> Option<AnswerAll> {
        let handed: Vec<_> = {
            let mut mq = self.q.lock();
            let (handed, rest): (Vec<_>, Vec<_>) =
                std::mem::take(&mut mq.q).into_iter().partition(|e| e.passed.is_some());
            mq.q = rest.into();
            handed
        };
        if handed.is_empty() {
            return None;
        }
        Some(Box::new(move |why, now| {
            for e in handed {
                self.undelivered(e, why.clone(), now);
            }
            self.space.notify();
            self.notify.notify();
        }))
    }
}

// Room watch (handler decline)

/// What a handler group needs of a full target to wait for room in it without a task (for handler
/// decline). Implemented by every request mailbox; the group registers as a space waiter, the same
/// counter [`Mailbox::send_wait`] uses, so a receive pays nothing extra unless someone waits.
pub trait RoomWatch: Send + Sync {
    /// `Ok(true)` when `need` places are free now for `sender` (capacity, queued, reserved, and
    /// per-sender/total shares all counted); `Ok(false)` when not yet; `Err` when the mailbox
    /// refuses every send (removed or failed), which ends any wait.
    fn room_for(&self, sender: u64, need: usize) -> Result<bool, CallError>;
    /// Places `sender` holds as uncommitted reservations right now.
    fn held_by(&self, sender: u64) -> usize;
    /// The most places one sender can ever hold: the smaller of the per-sender and total shares.
    fn share(&self) -> usize;
    /// A listener woken whenever a place is freed or the mailbox is drained.
    fn space_listener(&self) -> Listener;
    /// Count one more waiter, so freeing a place notifies.
    fn add_space_waiter(&self);
    /// Undo [`Self::add_space_waiter`].
    fn remove_space_waiter(&self);
}

impl<Q: Send + 'static, R: Send + 'static> RoomWatch for Mailbox<Q, R> {
    fn room_for(&self, sender: u64, need: usize) -> Result<bool, CallError> {
        if let Some(why) = self.refusal() {
            return Err(why);
        }
        let cap = self.cap.load(Ordering::Relaxed);
        let max_per_sender = self.max_sender_reserve(cap);
        let max_total = self.max_total_reserve(cap);
        let strat = self.strategy();
        let mq = self.q.lock();
        let held = mq.reserved_by_sender.held(sender);
        let sender_avail = max_per_sender.saturating_sub(held);
        let total_avail = max_total.saturating_sub(mq.reserved_total);
        let cap_avail = match strat {
            Overload::DropOldest => cap.saturating_sub(mq.reserved_total),
            Overload::TellSender | Overload::Wait | Overload::NewestPerKey => {
                cap.saturating_sub(mq.q.len().saturating_add(mq.reserved_total))
            }
        };
        Ok(sender_avail.min(total_avail).min(cap_avail) >= need)
    }
    fn held_by(&self, sender: u64) -> usize {
        self.q.lock().reserved_by_sender.held(sender)
    }
    fn share(&self) -> usize {
        // The most one sender can ever hold: its own share, and the total share all senders'
        // reservations may reach, whichever is smaller (a need between them could never be
        // reserved and would wait forever).
        let cap = self.cap.load(Ordering::Relaxed);
        self.max_sender_reserve(cap).min(self.max_total_reserve(cap))
    }
    fn space_listener(&self) -> Listener {
        self.space.listener()
    }
    fn add_space_waiter(&self) {
        self.space_waiters.fetch_add(1, Ordering::SeqCst);
    }
    fn remove_space_waiter(&self) {
        self.space_waiters.fetch_sub(1, Ordering::SeqCst);
    }
}
