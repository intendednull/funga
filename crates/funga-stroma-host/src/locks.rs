//! The locks of the module host, each with its place in one order.
//!
//! Whoever holds a lock takes only locks that come later in [`rank`]. Two threads that take two of them then never wait for each
//! other. A debug build looks at each lock whether it keeps to that, and panics if it does not. It also finds a thread that takes
//! the same lock twice, which hangs at once with a mutex, and with a read lock as soon as somebody waits to write.
//!
//! The runtime's own locks come after `controls`, `live` and `exports`: these three are given back before the runtime is called.
//! They come before all others: the runtime asks for the account of a module while it holds the queue of a slot, and the rows of
//! a family are gone through while the grants are asked about each.
#![cfg_attr(
    all(target_arch = "wasm32", not(feature = "custom-engine")),
    allow(dead_code, reason = "only the grants are built then")
)]
use std::ops::{Deref, DerefMut};

/// The order. A lock with a larger number may be taken while one with a smaller number is held.
pub(crate) mod rank {
    /// What was asked for, and `Ctl::kill` and `Ctl::preempt` with it.
    pub(crate) const CONTROLS: u8 = 0;
    /// Who has the instance.
    pub(crate) const LIVE: u8 = 1;
    pub(crate) const EXPORTS: u8 = 2;
    /// What each slot and family was charged. One at a time.
    pub(crate) const CHARGED: u8 = 3;
    pub(crate) const TIMERS: u8 = 4;
    pub(crate) const WAKES: u8 = 5;
    pub(crate) const TEXTS: u8 = 6;
    pub(crate) const USER_ANSWERS: u8 = 7;
    pub(crate) const GRANTS: u8 = 8;
    pub(crate) const REVOKED: u8 = 9;
    pub(crate) const KEY_GRANTS: u8 = 10;
    pub(crate) const KEY_REVOKED: u8 = 11;
    pub(crate) const OPEN_GRANTS: u8 = 12;
    pub(crate) const EPOCHS: u8 = 13;
    /// How often something was used, by kind or by key. One at a time.
    pub(crate) const RATES: u8 = 14;
    pub(crate) const MODULES: u8 = 15;
    pub(crate) const MODULE_NAMES: u8 = 16;
    pub(crate) const DECL: u8 = 17;
    pub(crate) const BUDGET: u8 = 18;
    /// Whoever holds one of these takes no other.
    pub(crate) const LEAF: u8 = 19;
}

#[cfg(debug_assertions)]
mod held {
    use std::cell::Cell;

    thread_local!(static HELD: Cell<u32> = const { Cell::new(0) });

    /// Says that this thread holds a lock of that rank, as long as it lives.
    pub(super) struct Held(u8);

    impl Held {
        #[track_caller]
        #[allow(
            clippy::disallowed_macros,
            reason = "only in debug builds, to find the place that would hang"
        )]
        pub(super) fn new(rank: u8) -> Self {
            // A thread that ends has no such cell any more, and holds nothing.
            let held = HELD.try_with(Cell::get).unwrap_or(0);
            assert!(
                held >> rank == 0,
                "lock order: {rank} is taken while {} is held (see `locks::rank`)",
                held.ilog2()
            );
            let _ = HELD.try_with(|h| h.set(held | 1 << rank));
            Self(rank)
        }
    }

    impl Drop for Held {
        fn drop(&mut self) {
            let _ = HELD.try_with(|h| h.set(h.get() & !(1 << self.0)));
        }
    }
}

#[cfg(not(debug_assertions))]
mod held {
    pub(super) struct Held;

    impl Held {
        #[inline(always)]
        pub(super) fn new(_rank: u8) -> Self {
            Self
        }
    }
}

use held::Held;

/// What a lock guards, for as long as it is held.
pub(crate) struct Guard<G> {
    // Given back before `_held` says so.
    guard: G,
    _held: Held,
}

impl<G> Guard<G> {
    /// For waiting on a condition.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn inner(&mut self) -> &mut G {
        &mut self.guard
    }
}

impl<G: Deref> Deref for Guard<G> {
    type Target = G::Target;
    #[inline]
    fn deref(&self) -> &G::Target {
        &self.guard
    }
}

impl<G: DerefMut> DerefMut for Guard<G> {
    #[inline]
    fn deref_mut(&mut self) -> &mut G::Target {
        &mut self.guard
    }
}

#[derive(Default, Debug)]
pub(crate) struct Mutex<T, const RANK: u8 = { rank::LEAF }>(parking_lot::Mutex<T>);

impl<T, const RANK: u8> Mutex<T, RANK> {
    pub(crate) const fn new(value: T) -> Self {
        Self(parking_lot::Mutex::new(value))
    }
    #[inline]
    #[track_caller]
    pub(crate) fn lock(&self) -> Guard<parking_lot::MutexGuard<'_, T>> {
        let _held = Held::new(RANK);
        Guard {
            guard: self.0.lock(),
            _held,
        }
    }
}

#[derive(Default)]
pub(crate) struct RwLock<T, const RANK: u8 = { rank::LEAF }>(parking_lot::RwLock<T>);

impl<T, const RANK: u8> RwLock<T, RANK> {
    pub(crate) const fn new(value: T) -> Self {
        Self(parking_lot::RwLock::new(value))
    }
    #[inline]
    #[track_caller]
    pub(crate) fn read(&self) -> Guard<parking_lot::RwLockReadGuard<'_, T>> {
        let _held = Held::new(RANK);
        Guard {
            guard: self.0.read(),
            _held,
        }
    }
    #[inline]
    #[track_caller]
    pub(crate) fn write(&self) -> Guard<parking_lot::RwLockWriteGuard<'_, T>> {
        let _held = Held::new(RANK);
        Guard {
            guard: self.0.write(),
            _held,
        }
    }
}

#[cfg(all(test, debug_assertions))]
mod tests {
    use super::{Mutex, RwLock, rank};

    #[test]
    fn locks_are_taken_in_order() {
        let (controls, live) = (
            Mutex::<_, { rank::CONTROLS }>::new(()),
            Mutex::<_, { rank::LIVE }>::new(()),
        );
        for _ in 0..2 {
            let _controls = controls.lock();
            let _live = live.lock();
        }
        let _live = live.lock();
    }

    #[test]
    #[should_panic(expected = "lock order: 0 is taken while 1 is held")]
    fn the_wrong_order_is_noticed_by_one_thread_alone() {
        let (controls, live) = (
            Mutex::<_, { rank::CONTROLS }>::new(()),
            Mutex::<_, { rank::LIVE }>::new(()),
        );
        let _live = live.lock();
        let _controls = controls.lock();
    }

    #[test]
    #[should_panic(expected = "lock order")]
    fn reading_twice_at_once_is_noticed() {
        let decl = RwLock::<_, { rank::DECL }>::new(());
        let _first = decl.read();
        let _second = decl.read();
    }
}
