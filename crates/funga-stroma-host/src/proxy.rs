//! Per-item access through a module's face, handled by a single host-side proxy for all guest
//! languages.
use funga_stroma_core::erased::Erased;
use funga_stroma_core::notify::Notify;
use funga_stroma_core::slot::SlotCore;
use funga_stroma_core::{Bytes, Meta, System};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Snapshot of [`Conn`] counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnCounterSnapshot {
    pub has_current: bool,
    pub breaks: u64,
    pub generation: u64,
}

pub struct Conn {
    pub(crate) current: Mutex<Option<Arc<SlotCore>>>,
    pub notify: Arc<Notify>,
    pub breaks: AtomicU64,
    pub generation: AtomicU64,
    pub(crate) sys: System,
}

impl Conn {
    pub fn latest(&self) -> Option<(Meta, Bytes)> {
        let c = self.current.lock().clone()?;
        match self.sys.erased(&c)? {
            Erased::State(s) => s.latest(),
            _ => None,
        }
    }
    pub(crate) fn slot(&self) -> Option<Arc<SlotCore>> {
        self.current.lock().clone()
    }
    /// Snapshot of all [`Conn`] counters (destructures every field so new counters are not missed).
    pub fn counter_snapshot(&self) -> ConnCounterSnapshot {
        let Conn {
            current,
            notify: _,
            breaks,
            generation,
            sys: _,
        } = self;
        ConnCounterSnapshot {
            has_current: current.lock().is_some(),
            breaks: breaks.load(Ordering::Relaxed),
            generation: generation.load(Ordering::Relaxed),
        }
    }
    /// Construct an unattached [`Conn`] and return its [`ConnCounterSnapshot`].
    pub fn unattached_counter_snapshot(sys: System) -> ConnCounterSnapshot {
        let c = Conn {
            current: Mutex::new(None),
            notify: Notify::new(),
            breaks: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            sys,
        };
        c.counter_snapshot()
    }
}

#[derive(Default)]
pub struct Broker;

impl Broker {
    pub fn new() -> Arc<Broker> {
        Arc::new(Broker)
    }
}
