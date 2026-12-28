//! Latest-value state channels: capabilities `Read` (scoped look,
//! every backing), `Hold` (owned snapshot across a wait, Snapshot backing only), `Mutate`
//! (change in place) and `Publish` (replace whole value) as separate abilities; two backings.
//! A state is empty until first written; every value carries a system-set stamp.
use crate::kind::Bytes;
use crate::notify::{CommitNotify, Listener, Notify};
use crate::seam::{Instant, Rt};
use parking_lot::{MappedRwLockReadGuard, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::cell::RefCell;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

pub type WriteHook = Arc<dyn Fn() + Send + Sync>;
/// Commit-time hook invoked while `mvcc.write_guard()` is held, returning optional [`CommitNotify`]
/// handles to wake after the commit guard is released.
pub type CommitHook = Arc<dyn Fn() -> Option<CommitNotify> + Send + Sync>;
/// `(changed, slot_notify, commit_notify, on_write)` — avoids allocating a closure `Arc` on every
/// committed family write when `commit_notify` is present.
pub type DeferredWriteHook = (bool, Option<Arc<Notify>>, Option<CommitNotify>, Option<WriteHook>);

thread_local! {
    static HELD_COMMIT_READS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    static HELD_COMMIT_WRITES: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

/// Short-lived, reentrancy-safe read guard on [`MvccState::commit_lock`].
/// Never held across user code or `.await`, and never pins old versions in memory.
pub struct CommitReadGuard<'a> {
    _guard: Option<RwLockReadGuard<'a, ()>>,
    ptr: usize,
}

impl Drop for CommitReadGuard<'_> {
    fn drop(&mut self) {
        if self.ptr != 0 {
            let ptr = self.ptr;
            HELD_COMMIT_READS.with(|v| {
                let mut v = v.borrow_mut();
                if let Some(pos) = v.iter().rposition(|&p| p == ptr) {
                    v.swap_remove(pos);
                }
            });
        }
    }
}

/// Short-lived, reentrancy-safe exclusive write guard on [`MvccState::commit_lock`].
pub struct CommitWriteGuard<'a> {
    _guard: Option<RwLockWriteGuard<'a, ()>>,
    ptr: usize,
}

impl Drop for CommitWriteGuard<'_> {
    fn drop(&mut self) {
        if self.ptr != 0 {
            let ptr = self.ptr;
            HELD_COMMIT_WRITES.with(|v| {
                let mut v = v.borrow_mut();
                if let Some(pos) = v.iter().rposition(|&p| p == ptr) {
                    v.swap_remove(pos);
                }
            });
        }
    }
}

/// Shared per-`System` atomic commit gate (no reader holds the past open):
/// - Multi-write handler commits acquire `commit_lock.write()` only for the microseconds needed
///   to swap the committed state cells and family maps in place, dropping superseded values
///   immediately with no retained version chains.
/// - Readers acquire a brief reentrancy-safe `read_guard()` only while cloning `Arc` references
///   for handler starting inputs, a single `FamilyRead` scan, or a `Runtime::snapshot().capture()`.
pub struct MvccState {
    pub commit_lock: RwLock<()>,
    commit_seq: AtomicU64,
    order_seq: Option<Arc<AtomicU64>>,
}

impl MvccState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            commit_lock: RwLock::new(()),
            commit_seq: AtomicU64::new(1),
            order_seq: None,
        })
    }

    pub fn with_order_seq(order_seq: Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Self {
            commit_lock: RwLock::new(()),
            commit_seq: AtomicU64::new(1),
            order_seq: Some(order_seq),
        })
    }

    pub fn next_order_seq(&self) -> u64 {
        self.order_seq
            .as_ref()
            .map(|s| s.fetch_add(1, Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Reentrancy-safe short-lived read guard ensuring any single read, range scan, input capture,
    /// or `Runtime::snapshot().capture()` never observes a torn multi-write commit.
    pub fn read_guard(&self) -> CommitReadGuard<'_> {
        let ptr = (self as *const MvccState) as usize;
        let already = HELD_COMMIT_READS.with(|v| v.borrow().contains(&ptr))
            || HELD_COMMIT_WRITES.with(|v| v.borrow().contains(&ptr));
        if already {
            return CommitReadGuard { _guard: None, ptr: 0 };
        }
        let guard = self.commit_lock.read();
        HELD_COMMIT_READS.with(|v| v.borrow_mut().push(ptr));
        CommitReadGuard {
            _guard: Some(guard),
            ptr,
        }
    }

    /// Reentrancy-safe exclusive commit guard used while swapping a handler's staged or direct-batch
    /// state + family writes in place.
    pub fn write_guard(&self) -> CommitWriteGuard<'_> {
        let ptr = (self as *const MvccState) as usize;
        let already = HELD_COMMIT_WRITES.with(|v| v.borrow().contains(&ptr));
        if already {
            return CommitWriteGuard { _guard: None, ptr: 0 };
        }
        let guard = self.commit_lock.write();
        HELD_COMMIT_WRITES.with(|v| v.borrow_mut().push(ptr));
        CommitWriteGuard {
            _guard: Some(guard),
            ptr,
        }
    }

    pub fn bump_seq(&self) -> u64 {
        self.commit_seq.fetch_add(1, Ordering::AcqRel).saturating_add(1)
    }

    pub fn current_seq(&self) -> u64 {
        self.commit_seq.load(Ordering::Acquire)
    }
}

impl Default for MvccState {
    fn default() -> Self {
        Self {
            commit_lock: RwLock::new(()),
            commit_seq: AtomicU64::new(1),
            order_seq: None,
        }
    }
}

/// Where a derived value came from: the root input slot and its version. Set by the runtime
/// when a function triggered by that input publishes. `None` when unstamped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Cause {
    pub origin: u64,
    pub version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
    /// Monotonic per-channel version, starts at 1 for the first value.
    pub version: u64,
    /// Provider time of the write.
    pub at: Instant,
    pub cause: Option<Cause>,
}

/// An owned snapshot: cheap to clone, safe across `.await`.
pub struct Snapshot<T> {
    pub value: Arc<T>,
    pub meta: Meta,
}
impl<T> Clone for Snapshot<T> {
    fn clone(&self) -> Self {
        Snapshot {
            value: self.value.clone(),
            meta: self.meta,
        }
    }
}
impl<T> Deref for Snapshot<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

pub trait Backing: Send + Sync + 'static {
    type Cell<T: Send + Sync + 'static>: CellOps<T>;
    const NAME: &'static str;
}
pub struct SnapshotB;
pub struct SharedB;
impl Backing for SnapshotB {
    type Cell<T: Send + Sync + 'static> = SnapCell<T>;
    const NAME: &'static str = "snapshot";
}
impl Backing for SharedB {
    type Cell<T: Send + Sync + 'static> = SharedCell<T>;
    const NAME: &'static str = "shared";
}

/// Operations every backing has.
pub trait CellOps<T>: Send + Sync + 'static {
    type Look<'a>: Deref<Target = T>
    where
        Self: 'a;
    fn new(rt: Rt, origin: u64) -> Self;
    /// Scoped look (Read). `None` while empty.
    fn look(&self) -> Option<(Self::Look<'_>, Meta)>;
    fn meta(&self) -> Option<Meta>;
    /// Read metadata directly without acquiring `mvcc.read_guard()` (for callers already holding
    /// `mvcc.write_guard()`, such as `WriteTxn` commit and `publish_quiet_committed`).
    fn meta_committed(&self) -> Option<Meta> {
        self.meta()
    }
    /// Causal order sequence number of the last actual (non-noop) state write.
    fn order_seq(&self) -> u64 {
        0
    }
    /// Register an active handler-group watcher that reads `order_seq` for serialized ordering.
    fn add_order_seq_watcher(&self) {}
    /// Unregister a handler-group watcher previously registered with `add_order_seq_watcher`.
    fn remove_order_seq_watcher(&self) {}
    fn notifier(&self) -> &Arc<Notify>;
    /// Publish (replace the whole value). Works from empty.
    fn put(&self, v: T, cause: Option<Cause>);
    /// Publish only if empty or `!is_eq(current, &v)` (an equal publish is not a change).
    /// Returns `true` if the value changed and watchers were woken, `false` if equal (no-op).
    fn put_if_changed_with(&self, v: T, cause: Option<Cause>, is_eq: impl FnOnce(&T, &T) -> bool) -> bool;
    /// Populate without firing change hooks (used when initializing a brand-new family member
    /// before announcing `FamilyChangeKind::Inserted`).
    fn put_quiet(&self, v: T, cause: Option<Cause>);
    fn origin(&self) -> u64;
    /// Install an optional hook invoked whenever a value is committed (used by `FamilyIdx` range watches).
    fn set_on_write(&self, _hook: Arc<dyn Fn() + Send + Sync>) {}
    /// Install an optional commit-time hook invoked atomically while `mvcc.write_guard()` is held;
    /// any returned [`Notify`] is woken after releasing the commit guard.
    fn set_on_commit(&self, _hook: CommitHook) {}
    /// Attach the owning `System`'s [`MvccState`] so multi-write handler commits become visible
    /// atomically without pinning version history.
    fn set_mvcc(&self, _mvcc: Arc<MvccState>) {}
    /// Replace value in place without acquiring `commit_lock` or firing notifications
    /// (called under `mvcc.write_guard()` during `WriteTxn` commit).
    fn put_if_changed_quiet_committed(
        &self,
        v: T,
        cause: Option<Cause>,
        is_eq: impl FnOnce(&T, &T) -> bool,
    ) -> DeferredWriteHook {
        let changed = self.put_if_changed_with(v, cause, is_eq);
        (changed, None, None, None)
    }
    /// The same with a value that somebody may still hold (a staged write that was read before its commit). Who holds a value never
    /// sees it change: the cell takes this one, or `own` makes one for a backing that keeps its value to itself.
    fn put_shared_if_changed_quiet_committed(
        &self,
        v: Arc<T>,
        cause: Option<Cause>,
        is_eq: impl FnOnce(&T, &T) -> bool,
        own: impl FnOnce(&T) -> Option<T>,
    ) -> DeferredWriteHook {
        match Arc::try_unwrap(v).or_else(|v| own(&v).ok_or(())) {
            Ok(v) => self.put_if_changed_quiet_committed(v, cause, is_eq),
            Err(()) => (false, None, None, None),
        }
    }
    /// The committed value itself, to keep. `None` while empty, and always for a backing that keeps its value to itself.
    fn held(&self) -> Option<Arc<T>> {
        None
    }
    /// Populate a brand-new cell in place without acquiring `commit_lock` or firing notifications.
    fn put_quiet_committed(&self, v: T, cause: Option<Cause>) {
        self.put_quiet(v, cause);
    }
}

/// Change in place (Mutate). Snapshot needs `T: Clone` (copy-on-write); Shared does not.
pub trait CellMutate<T>: CellOps<T> {
    /// Mutate in place; notify only if `f` returns true. No-op (false) while empty.
    fn modify_if(&self, f: impl FnOnce(&mut T) -> bool, cause: Option<Cause>) -> bool;
}

/// Owned snapshots (Hold): only backings that retain an immutable instance.
pub trait CellHold<T>: CellOps<T> {
    fn snapshot(&self) -> Option<Snapshot<T>>;
}

// Snapshot backing
pub struct SnapCell<T> {
    /// Single latest committed snapshot; no version chains are retained.
    inner: RwLock<Option<Snapshot<T>>>,
    notify: Arc<Notify>,
    rt: Rt,
    ver: AtomicU64,
    order_seq: AtomicU64,
    order_seq_watchers: AtomicUsize,
    origin: u64,
    on_write: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    on_commit: Mutex<Option<CommitHook>>,
    mvcc: OnceLock<Arc<MvccState>>,
}

impl<T: Send + Sync + 'static> SnapCell<T> {
    #[inline]
    fn stamp_order_seq(&self) {
        if self.order_seq_watchers.load(Ordering::Acquire) == 0 {
            return;
        }
        if let Some(mvcc) = self.mvcc.get() {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }

    fn fire_write_with(&self, commit_notify: Option<CommitNotify>) {
        self.notify.notify();
        if let Some(n) = commit_notify {
            n.notify();
        }
        let hook = self.on_write.lock().clone();
        if let Some(h) = hook {
            h();
        }
    }

    fn run_on_commit(&self) -> Option<CommitNotify> {
        let hook = self.on_commit.lock().clone()?;
        hook()
    }

    fn look_inner(&self) -> Option<Snapshot<T>> {
        let _r = self.mvcc.get().map(|m| m.read_guard());
        self.inner.read().clone()
    }

    fn commit_single<R>(&self, f: impl FnOnce(&mut Option<Snapshot<T>>) -> (R, bool)) -> (R, Option<CommitNotify>) {
        let _w = self.mvcc.get().map(|m| m.write_guard());
        let mut g = self.inner.write();
        let (res, changed) = f(&mut g);
        if changed {
            self.stamp_order_seq();
        }
        drop(g);
        let commit_notify = if changed { self.run_on_commit() } else { None };
        if let Some(mvcc) = self.mvcc.get() {
            mvcc.bump_seq();
        }
        (res, commit_notify)
    }
}

impl<T: Send + Sync + 'static> CellOps<T> for SnapCell<T> {
    type Look<'a> = Snapshot<T>;
    fn new(rt: Rt, origin: u64) -> Self {
        SnapCell {
            inner: RwLock::new(None),
            notify: Notify::new(),
            rt,
            ver: AtomicU64::new(0),
            order_seq: AtomicU64::new(0),
            order_seq_watchers: AtomicUsize::new(0),
            origin,
            on_write: Mutex::new(None),
            on_commit: Mutex::new(None),
            mvcc: OnceLock::new(),
        }
    }
    fn look(&self) -> Option<(Snapshot<T>, Meta)> {
        self.look_inner().map(|s| {
            let m = s.meta;
            (s, m)
        })
    }
    fn meta(&self) -> Option<Meta> {
        self.look_inner().map(|s| s.meta)
    }
    fn meta_committed(&self) -> Option<Meta> {
        self.inner.read().as_ref().map(|s| s.meta)
    }
    fn order_seq(&self) -> u64 {
        self.order_seq.load(Ordering::Acquire)
    }
    fn add_order_seq_watcher(&self) {
        let g = self.inner.write();
        let prev = self.order_seq_watchers.fetch_add(1, Ordering::AcqRel);
        if prev == 0
            && g.is_some()
            && let Some(mvcc) = self.mvcc.get()
        {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }
    fn remove_order_seq_watcher(&self) {
        let _g = self.inner.write();
        self.order_seq_watchers.fetch_sub(1, Ordering::AcqRel);
    }
    fn notifier(&self) -> &Arc<Notify> {
        &self.notify
    }
    fn put(&self, v: T, cause: Option<Cause>) {
        let ((), cn) = self.commit_single(|g| {
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some(Snapshot {
                value: Arc::new(v),
                meta,
            });
            ((), true)
        });
        self.fire_write_with(cn);
    }
    fn put_if_changed_with(&self, v: T, cause: Option<Cause>, is_eq: impl FnOnce(&T, &T) -> bool) -> bool {
        let (changed, cn) = self.commit_single(|g| {
            if let Some(cur) = g.as_ref()
                && is_eq(&cur.value, &v)
            {
                return (false, false);
            }
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some(Snapshot {
                value: Arc::new(v),
                meta,
            });
            (true, true)
        });
        if changed {
            self.fire_write_with(cn);
        }
        changed
    }
    fn put_quiet(&self, v: T, cause: Option<Cause>) {
        let _w = self.mvcc.get().map(|m| m.write_guard());
        self.put_quiet_committed(v, cause);
    }
    fn put_quiet_committed(&self, v: T, cause: Option<Cause>) {
        let mut g = self.inner.write();
        let meta = Meta {
            version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
            at: self.rt.now(),
            cause,
        };
        *g = Some(Snapshot {
            value: Arc::new(v),
            meta,
        });
        self.stamp_order_seq();
    }
    fn origin(&self) -> u64 {
        self.origin
    }
    fn set_on_write(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.on_write.lock() = Some(hook);
    }
    fn set_on_commit(&self, hook: CommitHook) {
        *self.on_commit.lock() = Some(hook);
    }
    fn set_mvcc(&self, mvcc: Arc<MvccState>) {
        let _ = self.mvcc.set(mvcc);
    }
    fn put_if_changed_quiet_committed(
        &self,
        v: T,
        cause: Option<Cause>,
        is_eq: impl FnOnce(&T, &T) -> bool,
    ) -> DeferredWriteHook {
        self.put_shared_if_changed_quiet_committed(Arc::new(v), cause, is_eq, |_| None)
    }
    fn held(&self) -> Option<Arc<T>> {
        self.look_inner().map(|s| s.value)
    }
    fn put_shared_if_changed_quiet_committed(
        &self,
        v: Arc<T>,
        cause: Option<Cause>,
        is_eq: impl FnOnce(&T, &T) -> bool,
        _own: impl FnOnce(&T) -> Option<T>,
    ) -> DeferredWriteHook {
        let changed = {
            let mut g = self.inner.write();
            if let Some(cur) = g.as_ref()
                && is_eq(&cur.value, &v)
            {
                false
            } else {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause,
                };
                *g = Some(Snapshot { value: v, meta });
                self.stamp_order_seq();
                true
            }
        };
        if changed {
            // Run `on_commit` atomically while the caller holds `mvcc.write_guard()`.
            let commit_notify = self.run_on_commit();
            let on_write = self.on_write.lock().clone();
            (true, Some(self.notify.clone()), commit_notify, on_write)
        } else {
            (false, None, None, None)
        }
    }
}
impl<T: Clone + Send + Sync + 'static> CellMutate<T> for SnapCell<T> {
    fn modify_if(&self, f: impl FnOnce(&mut T) -> bool, cause: Option<Cause>) -> bool {
        let (changed, cn) = self.commit_single(|g| {
            let Some(snap) = g.as_mut() else {
                return (false, false);
            };
            if Arc::strong_count(&snap.value) == 1 {
                let ch = f(Arc::make_mut(&mut snap.value));
                if ch {
                    snap.meta = Meta {
                        version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                        at: self.rt.now(),
                        cause,
                    };
                }
                return (ch, ch);
            }
            let mut next = (*snap.value).clone();
            let ch = f(&mut next);
            if ch {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause,
                };
                *g = Some(Snapshot {
                    value: Arc::new(next),
                    meta,
                });
            }
            (ch, ch)
        });
        if changed {
            self.fire_write_with(cn);
        }
        changed
    }
}
impl<T: Send + Sync + 'static> CellHold<T> for SnapCell<T> {
    fn snapshot(&self) -> Option<Snapshot<T>> {
        self.look_inner()
    }
}
impl<T: Send + Sync + 'static> SnapCell<T> {
    /// Atomically initialize this state cell once if it is currently empty.
    /// Returns true if initialized, false if a value was already present (e.g. preserved across swap/restart).
    pub fn init_once(&self, init: impl FnOnce() -> T) -> bool {
        let (inserted, cn) = self.commit_single(|g| {
            if g.is_none() {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause: None,
                };
                *g = Some(Snapshot {
                    value: Arc::new(init()),
                    meta,
                });
                (true, true)
            } else {
                (false, false)
            }
        });
        if inserted {
            self.fire_write_with(cn);
        }
        inserted
    }
    /// Mutate in place (falls back to Codec copy for snapshot safety).
    pub fn modify_codec<R>(&self, f: impl FnOnce(&mut T) -> R, cause: Option<Cause>) -> Option<R>
    where
        T: crate::kind::Codec,
    {
        let (res, cn) = self.commit_single(|g| {
            let Some(latest) = g.as_ref() else {
                return (None, false);
            };
            let Ok(mut cloned) = T::from_bytes(&latest.value.to_bytes()) else {
                return (None, false);
            };
            let out = f(&mut cloned);
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some(Snapshot {
                value: Arc::new(cloned),
                meta,
            });
            (Some(out), true)
        });
        if res.is_some() {
            self.fire_write_with(cn);
        }
        res
    }
}
impl<T: Clone + Send + Sync + 'static> SnapCell<T> {
    /// Mutate in place, seeding with `init` if empty.
    pub fn modify_or_init(&self, init: impl FnOnce() -> T, f: impl FnOnce(&mut T), cause: Option<Cause>) {
        let ((), cn) = self.commit_single(|g| {
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            let mut v = match g.as_ref() {
                Some(latest) => (*latest.value).clone(),
                None => init(),
            };
            f(&mut v);
            *g = Some(Snapshot {
                value: Arc::new(v),
                meta,
            });
            ((), true)
        });
        self.fire_write_with(cn);
    }
}

// Shared backing
pub struct SharedCell<T> {
    slot: RwLock<Option<T>>,
    meta: RwLock<Option<Meta>>,
    notify: Arc<Notify>,
    rt: Rt,
    ver: AtomicU64,
    order_seq: AtomicU64,
    order_seq_watchers: AtomicUsize,
    origin: u64,
    on_write: parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    on_commit: parking_lot::Mutex<Option<CommitHook>>,
    mvcc: OnceLock<Arc<MvccState>>,
}

impl<T: Send + Sync + 'static> SharedCell<T> {
    #[inline]
    fn stamp_order_seq(&self) {
        if self.order_seq_watchers.load(Ordering::Acquire) == 0 {
            return;
        }
        if let Some(mvcc) = self.mvcc.get() {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }
    fn fire_write_with(&self, commit_notify: Option<CommitNotify>) {
        self.notify.notify();
        if let Some(n) = commit_notify {
            n.notify();
        }
        let hook = self.on_write.lock().clone();
        if let Some(h) = hook {
            h();
        }
    }
    fn run_on_commit(&self) -> Option<CommitNotify> {
        let hook = self.on_commit.lock().clone()?;
        hook()
    }
}

pub struct SharedLook<'a, T>(MappedRwLockReadGuard<'a, T>);
impl<T> Deref for SharedLook<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Send + Sync + 'static> CellOps<T> for SharedCell<T> {
    type Look<'a> = SharedLook<'a, T>;
    fn new(rt: Rt, origin: u64) -> Self {
        SharedCell {
            slot: RwLock::new(None),
            meta: RwLock::new(None),
            notify: Notify::new(),
            rt,
            ver: AtomicU64::new(0),
            order_seq: AtomicU64::new(0),
            order_seq_watchers: AtomicUsize::new(0),
            origin,
            on_write: parking_lot::Mutex::new(None),
            on_commit: parking_lot::Mutex::new(None),
            mvcc: OnceLock::new(),
        }
    }
    fn look(&self) -> Option<(SharedLook<'_, T>, Meta)> {
        let g = self.slot.read();
        let m = (*self.meta.read())?;
        RwLockReadGuard::try_map(g, |o| o.as_ref())
            .ok()
            .map(|g| (SharedLook(g), m))
    }
    fn meta(&self) -> Option<Meta> {
        *self.meta.read()
    }
    fn order_seq(&self) -> u64 {
        self.order_seq.load(Ordering::Acquire)
    }
    fn add_order_seq_watcher(&self) {
        let g = self.slot.write();
        let prev = self.order_seq_watchers.fetch_add(1, Ordering::AcqRel);
        if prev == 0
            && g.is_some()
            && let Some(mvcc) = self.mvcc.get()
        {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }
    fn remove_order_seq_watcher(&self) {
        let _g = self.slot.write();
        self.order_seq_watchers.fetch_sub(1, Ordering::AcqRel);
    }
    fn notifier(&self) -> &Arc<Notify> {
        &self.notify
    }
    fn put(&self, v: T, cause: Option<Cause>) {
        {
            let mut g = self.slot.write();
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some(v);
            self.stamp_order_seq();
            *self.meta.write() = Some(meta);
        }
        let cn = self.run_on_commit();
        self.fire_write_with(cn);
    }
    fn put_if_changed_with(&self, v: T, cause: Option<Cause>, is_eq: impl FnOnce(&T, &T) -> bool) -> bool {
        {
            let mut g = self.slot.write();
            if let Some(cur) = g.as_ref()
                && is_eq(cur, &v)
            {
                return false;
            }
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some(v);
            self.stamp_order_seq();
            *self.meta.write() = Some(meta);
        }
        let cn = self.run_on_commit();
        self.fire_write_with(cn);
        true
    }
    fn put_quiet(&self, v: T, cause: Option<Cause>) {
        let mut g = self.slot.write();
        let meta = Meta {
            version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
            at: self.rt.now(),
            cause,
        };
        *g = Some(v);
        self.stamp_order_seq();
        *self.meta.write() = Some(meta);
    }
    fn origin(&self) -> u64 {
        self.origin
    }
    fn set_on_write(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.on_write.lock() = Some(hook);
    }
    fn set_on_commit(&self, hook: CommitHook) {
        *self.on_commit.lock() = Some(hook);
    }
    fn set_mvcc(&self, mvcc: Arc<MvccState>) {
        let _ = self.mvcc.set(mvcc);
    }
}
impl<T: Send + Sync + 'static> CellMutate<T> for SharedCell<T> {
    fn modify_if(&self, f: impl FnOnce(&mut T) -> bool, cause: Option<Cause>) -> bool {
        let ch = {
            let mut g = self.slot.write();
            let ch = match g.as_mut() {
                None => false,
                Some(v) => f(v),
            };
            if ch {
                self.stamp_order_seq();
                *self.meta.write() = Some(Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause,
                });
            }
            ch
        };
        if ch {
            let cn = self.run_on_commit();
            self.fire_write_with(cn);
        }
        ch
    }
}

/// Specialized raw-bytes snapshot cell storing [`Bytes`] (`Arc<[u8]>`) directly without wrapping
/// in an outer `Arc<Bytes>` (at most one host heap allocation per retained write).
pub struct ByteSnapCell {
    inner: RwLock<Option<(Bytes, Meta)>>,
    notify: Arc<Notify>,
    rt: Rt,
    ver: AtomicU64,
    order_seq: AtomicU64,
    order_seq_watchers: AtomicUsize,
    origin: u64,
    on_write: Mutex<Option<WriteHook>>,
    on_commit: Mutex<Option<CommitHook>>,
    mvcc: OnceLock<Arc<MvccState>>,
}

impl ByteSnapCell {
    pub fn new(rt: Rt, origin: u64) -> Self {
        Self {
            inner: RwLock::new(None),
            notify: Notify::new(),
            rt,
            ver: AtomicU64::new(0),
            order_seq: AtomicU64::new(0),
            order_seq_watchers: AtomicUsize::new(0),
            origin,
            on_write: Mutex::new(None),
            on_commit: Mutex::new(None),
            mvcc: OnceLock::new(),
        }
    }

    #[inline]
    fn stamp_order_seq(&self) {
        if self.order_seq_watchers.load(Ordering::Acquire) == 0 {
            return;
        }
        if let Some(mvcc) = self.mvcc.get() {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }

    fn fire_write_with(&self, commit_notify: Option<CommitNotify>) {
        self.notify.notify();
        if let Some(n) = commit_notify {
            n.notify();
        }
        let hook = self.on_write.lock().clone();
        if let Some(h) = hook {
            h();
        }
    }

    fn run_on_commit(&self) -> Option<CommitNotify> {
        let hook = self.on_commit.lock().clone()?;
        hook()
    }

    fn commit_single<R>(&self, f: impl FnOnce(&mut Option<(Bytes, Meta)>) -> (R, bool)) -> (R, Option<CommitNotify>) {
        let _w = self.mvcc.get().map(|m| m.write_guard());
        let mut g = self.inner.write();
        let (res, changed) = f(&mut g);
        if changed {
            self.stamp_order_seq();
        }
        drop(g);
        let commit_notify = if changed { self.run_on_commit() } else { None };
        if let Some(mvcc) = self.mvcc.get() {
            mvcc.bump_seq();
        }
        (res, commit_notify)
    }

    pub fn latest(&self) -> Option<(Meta, Bytes)> {
        let _r = self.mvcc.get().map(|m| m.read_guard());
        self.inner.read().as_ref().map(|(b, m)| (*m, b.clone()))
    }

    pub fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, crate::CallError> {
        let _r = self.mvcc.get().map(|m| m.read_guard());
        let g = self.inner.read();
        let Some((b, m)) = g.as_ref() else {
            return Ok(None);
        };
        if max_bytes.is_some_and(|lim| b.len() > lim) {
            return Err(crate::CallError::OutOfMemory);
        }
        Ok(Some((*m, b.clone())))
    }

    pub fn meta(&self) -> Option<Meta> {
        let _r = self.mvcc.get().map(|m| m.read_guard());
        self.inner.read().as_ref().map(|(_, m)| *m)
    }

    pub fn order_seq(&self) -> u64 {
        self.order_seq.load(Ordering::Acquire)
    }

    pub fn add_order_seq_watcher(&self) {
        let g = self.inner.write();
        let prev = self.order_seq_watchers.fetch_add(1, Ordering::AcqRel);
        if prev == 0
            && g.is_some()
            && let Some(mvcc) = self.mvcc.get()
        {
            let seq = mvcc.next_order_seq();
            if seq != 0 {
                self.order_seq.store(seq, Ordering::Release);
            }
        }
    }

    pub fn remove_order_seq_watcher(&self) {
        let _g = self.inner.write();
        self.order_seq_watchers.fetch_sub(1, Ordering::AcqRel);
    }

    pub fn notifier(&self) -> &Arc<Notify> {
        &self.notify
    }

    pub fn origin(&self) -> u64 {
        self.origin
    }

    pub fn set_on_write(&self, hook: WriteHook) {
        *self.on_write.lock() = Some(hook);
    }

    pub fn set_on_commit(&self, hook: CommitHook) {
        *self.on_commit.lock() = Some(hook);
    }

    pub fn set_mvcc(&self, mvcc: Arc<MvccState>) {
        let _ = self.mvcc.set(mvcc);
    }

    pub fn put_slice(&self, b: &[u8], cause: Option<Cause>) {
        let ((), cn) = self.commit_single(|g| {
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some((Bytes::from_slice(b), meta));
            ((), true)
        });
        self.fire_write_with(cn);
    }

    pub fn put_slice_if_changed(&self, b: &[u8], cause: Option<Cause>) -> bool {
        let (changed, cn) = self.commit_single(|g| {
            if let Some((cur, _)) = g.as_ref()
                && cur.as_ref() == b
            {
                return (false, false);
            }
            let meta = Meta {
                version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                at: self.rt.now(),
                cause,
            };
            *g = Some((Bytes::from_slice(b), meta));
            (true, true)
        });
        if changed {
            self.fire_write_with(cn);
        }
        changed
    }

    pub fn put_slice_quiet(&self, b: &[u8], cause: Option<Cause>) {
        let _w = self.mvcc.get().map(|m| m.write_guard());
        self.put_bytes_quiet_committed(Bytes::from_slice(b), cause);
    }

    pub fn put_bytes_quiet_committed(&self, b: Bytes, cause: Option<Cause>) {
        let mut g = self.inner.write();
        let meta = Meta {
            version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
            at: self.rt.now(),
            cause,
        };
        *g = Some((b, meta));
        self.stamp_order_seq();
    }

    pub fn init_once_slice(&self, b: &[u8]) -> bool {
        let (inserted, cn) = self.commit_single(|g| {
            if g.is_none() {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause: None,
                };
                *g = Some((Bytes::from_slice(b), meta));
                (true, true)
            } else {
                (false, false)
            }
        });
        if inserted {
            self.fire_write_with(cn);
        }
        inserted
    }

    /// Compare `b` in place and allocate `Bytes::from_slice(b)` only if changed (at most one host
    /// heap allocation per retained write, zero on an equal publish).
    pub fn put_slice_if_changed_quiet_committed(&self, b: &[u8], cause: Option<Cause>) -> DeferredWriteHook {
        let changed = {
            let mut g = self.inner.write();
            if let Some((cur, _)) = g.as_ref()
                && cur.as_ref() == b
            {
                false
            } else {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause,
                };
                *g = Some((Bytes::from_slice(b), meta));
                self.stamp_order_seq();
                true
            }
        };
        if changed {
            let commit_notify = self.run_on_commit();
            let on_write = self.on_write.lock().clone();
            (true, Some(self.notify.clone()), commit_notify, on_write)
        } else {
            (false, None, None, None)
        }
    }

    pub fn put_bytes_if_changed_quiet_committed(&self, b: Bytes, cause: Option<Cause>) -> DeferredWriteHook {
        let changed = {
            let mut g = self.inner.write();
            if let Some((cur, _)) = g.as_ref()
                && cur.as_ref() == b.as_ref()
            {
                false
            } else {
                let meta = Meta {
                    version: self.ver.fetch_add(1, Ordering::SeqCst) + 1,
                    at: self.rt.now(),
                    cause,
                };
                *g = Some((b, meta));
                self.stamp_order_seq();
                true
            }
        };
        if changed {
            let commit_notify = self.run_on_commit();
            let on_write = self.on_write.lock().clone();
            (true, Some(self.notify.clone()), commit_notify, on_write)
        } else {
            (false, None, None, None)
        }
    }
}

/// A reader's change listener over any cell.
pub fn listen<T, C: CellOps<T>>(c: &C) -> Listener {
    c.notifier().listener_from(0)
}
