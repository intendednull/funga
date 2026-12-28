//! Per-runtime memory accounts: host memory that a module causes the host to allocate is charged
//! to its [`Account`] and optionally rolled up into a per-runtime [`AccountTotals`] with no
//! process-global mutable state.
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

/// Per-runtime aggregate of explicitly charged host bytes (no process-global static).
#[derive(Debug, Default)]
pub struct AccountTotals {
    host_bytes: AtomicI64,
}

impl AccountTotals {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    pub fn host(&self) -> i64 {
        self.host_bytes.load(Ordering::Relaxed)
    }
}

/// Per-module memory account. Fields are private; external callers read values through getters
/// or immutable `AccountSnapshot` copies.
#[derive(Debug, Default)]
pub struct Account {
    id: u32,
    name: String,
    /// Explicitly charged host bytes.
    host_bytes: AtomicI64,
    host_peak: AtomicI64,
    /// Guest linear memory (maintained by the WASM driver).
    guest_bytes: AtomicI64,
    /// Objects created (slots, actors), for reports only. Never capped.
    objects: AtomicU64,
    refused: AtomicU64,
    /// Optional per-runtime total counter.
    totals: Option<Arc<AccountTotals>>,
}

pub type AccountRef = Arc<Account>;

impl Account {
    pub fn new(id: u32, name: &str) -> AccountRef {
        Arc::new(Account {
            id,
            name: name.into(),
            ..Default::default()
        })
    }

    pub fn new_with_totals(id: u32, name: &str, totals: Arc<AccountTotals>) -> AccountRef {
        Arc::new(Account {
            id,
            name: name.into(),
            totals: Some(totals),
            ..Default::default()
        })
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn charge(&self, n: i64) {
        let v = self.host_bytes.fetch_add(n, Ordering::Relaxed) + n;
        self.host_peak.fetch_max(v, Ordering::Relaxed);
        if let Some(t) = &self.totals {
            t.host_bytes.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub fn uncharge(&self, n: i64) {
        self.host_bytes.fetch_sub(n, Ordering::Relaxed);
        if let Some(t) = &self.totals {
            t.host_bytes.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Subtract up to `n` host bytes without allowing `host_bytes` to go negative.
    /// Returns the actual non-negative byte count subtracted.
    pub fn uncharge_checked(&self, n: i64) -> i64 {
        if n <= 0 {
            return 0;
        }
        let mut actual = 0i64;
        let _ = self
            .host_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                let sub = n.min(cur.max(0));
                actual = sub;
                Some(cur.saturating_sub(sub).max(0))
            });
        if actual > 0
            && let Some(t) = &self.totals
        {
            let _ = t.host_bytes.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(actual).max(0))
            });
        }
        actual
    }

    pub fn add_guest(&self, delta: i64) {
        self.guest_bytes.fetch_add(delta, Ordering::Relaxed);
    }

    /// Apply a signed guest-memory delta using checked arithmetic, clamping at `0` on shrink.
    /// Returns the actual signed delta applied (`new - old`), or `None` on `i64` overflow.
    pub fn add_guest_checked(&self, delta: i64) -> Option<i64> {
        let mut applied = 0i64;
        let res = self
            .guest_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                let next = cur.checked_add(delta)?.max(0);
                applied = next.saturating_sub(cur);
                Some(next)
            });
        res.ok().map(|_| applied)
    }

    pub fn set_guest(&self, bytes: i64) {
        self.guest_bytes.store(bytes.max(0), Ordering::Relaxed);
    }

    pub fn reset_guest(&self) {
        self.guest_bytes.store(0, Ordering::Relaxed);
    }

    pub fn inc_objects(&self) {
        self.objects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_objects(&self) {
        self.objects.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn inc_refused(&self) {
        self.refused.fetch_add(1, Ordering::Relaxed);
    }

    pub fn host(&self) -> i64 {
        self.host_bytes.load(Ordering::Relaxed)
    }
    pub fn host_peak(&self) -> i64 {
        self.host_peak.load(Ordering::Relaxed)
    }
    pub fn guest(&self) -> i64 {
        self.guest_bytes.load(Ordering::Relaxed)
    }
    pub fn objects(&self) -> u64 {
        self.objects.load(Ordering::Relaxed)
    }
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
    /// What counts against the module's declaration: guest memory plus charged host memory.
    pub fn total(&self) -> i64 {
        self.guest() + self.host()
    }
}

/// Per-object overheads used by explicit charging (empirically calibrated against real RSS/heap growth).
pub mod cost {
    pub const SLOT: i64 = 1280;
    /// Host footprint of a claimed/owned empty `FamilyIdx` (`Arc<FamilyIdx>` + 6 mutexes + 2
    /// `Notify` + `BTreeMap`/`VecDeque` + entries in `System::families`, `families_by_id`, and
    /// `ModShared::owned_families`; empirically calibrated against ~826 B real RSS).
    pub const FAMILY_IDX: i64 = 960;
    /// Full host footprint of a new managed family entry (`SlotCore` + `SnapCell` + `ErasedState`
    /// + `Notify` + `System::slots`/`by_id`/`erased`/`scopes` + `FamilyIdx::keys` + `family_charged` entries).
    pub const FAMILY_ENTRY: i64 = 1920;
    pub const ACTOR: i64 = 2048;
    pub const ENVELOPE: i64 = 128;
    /// Host footprint of a pending timer (`OutEntry::Sleep` + `SleepFut` + timer wheel entry + `Waker`).
    pub const TIMER: i64 = 256;
    pub const EVENT_ITEM: i64 = 64;
    pub const STATE_VALUE: i64 = 64;
    pub const SUBSCRIPTION: i64 = 256;
    pub const HANDLE: i64 = 192;
}
