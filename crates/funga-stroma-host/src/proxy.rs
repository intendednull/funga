//! Per-item access through a module's face, handled by a single host-side proxy for all guest
//! languages.
use funga_stroma_core::slot::SlotCore;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Snapshot of `Conn` counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnCounterSnapshot {
    pub has_current: bool,
    pub breaks: u64,
    pub generation: u64,
}

pub struct Conn {
    pub(crate) current: Mutex<Option<Arc<SlotCore>>>,
    pub breaks: AtomicU64,
    pub generation: AtomicU64,
}

impl Conn {
    /// Snapshot of all [`Conn`] counters (destructures every field so new counters are not missed).
    pub fn counter_snapshot(&self) -> ConnCounterSnapshot {
        let Conn {
            current,
            breaks,
            generation,
        } = self;
        ConnCounterSnapshot {
            has_current: current.lock().is_some(),
            breaks: breaks.load(Ordering::Relaxed),
            generation: generation.load(Ordering::Relaxed),
        }
    }
    /// Construct an unattached [`Conn`] and return its [`ConnCounterSnapshot`].
    pub fn unattached_counter_snapshot() -> ConnCounterSnapshot {
        let c = Conn {
            current: Mutex::new(None),
            breaks: AtomicU64::new(0),
            generation: AtomicU64::new(0),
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
