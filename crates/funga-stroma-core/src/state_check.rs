//! A state that comes back different is found at once.
//!
//! In a module a handler works on a copy of its state that was read back from bytes, and so does whoever reads it from another
//! module or takes it from the store. Natively a handler gets a clone, so anything the codec leaves out (for example an `Arc`
//! around a cell whose codec writes nothing) would live on natively while disappearing in a module: the same plugin would behave
//! one way here and another there. So whoever writes a state with a type we know writes it out here, reads it back, and compares.
//!
//! The other half of it is `==`, which says whether a write changes anything: natively one that is equal is left out, in a module one
//! with the same bytes. So a `==` that calls two values equal whose bytes differ is a fault as well.
//!
//! In a stepped runtime always. In a debug build of a real one the first [`FIRST_COMMITS`] writes of each kind; in a release
//! build never. The host sees only bytes of what a module writes, so there the module checks itself, if it is a debug build
//! (`funga-stroma`, `guest_rt::check_state`).
use crate::chan::request::CallError;
use crate::kind::{Codec, StateKind};
use crate::slot::SlotCore;
use crate::system::System;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// How many writes of each kind a real runtime of a debug build checks.
///
/// More than one, as the first value is mostly the default, and what is left out of that does not show. Not all, as a check
/// costs about what a handler's own copy of the state does, which for a large state doubles its cost; two hundred are over in
/// the first moments, and by then a kind has mostly had the values it will have. What is wrong only for a rare value is for the
/// tests to find, on a stepped runtime, which checks each.
pub const FIRST_COMMITS: u32 = 200;

#[derive(Default)]
struct Seen {
    checked: u32,
    /// The type has no `==`, so only its bytes could be compared.
    without_comparison: bool,
    fault: Option<String>,
}

#[derive(Default)]
pub(crate) struct StateChecks {
    kinds: Mutex<BTreeMap<&'static str, Seen>>,
}

/// What became of a value that was written out and read back.
#[derive(Debug, PartialEq, Eq)]
enum Back {
    Same,
    /// Its bytes are the same; whether the value is cannot be asked.
    SameBytes,
    Different(String),
}

const LOST: &str = "In a module every handler gets its state that way, and so does whoever reads it there or takes it from the \
     store, so what the codec leaves out is lost: encode every field, and \
     let a state hold plain data only. What can only be moved (a lock, a cell in an `Arc`) goes into a message as `#[moved]`, or \
     into the plugin's configuration, with a number for it in the state";
const OVERLOOKED: &str = "Natively a write that is equal to what is there is left out, and in a module one with the same bytes: let \
     `==` compare whatever is encoded (of numbers, `x + 0.0` makes a 0.0 of -0.0)";

fn back<T: StateKind + Codec>(value: &T) -> Back {
    let bytes = value.to_bytes();
    let read = match T::from_bytes(&bytes) {
        Ok(v) => v,
        Err(e) => return Back::Different(format!("cannot be read back from what was written ({}). {LOST}", e.0)),
    };
    match value.same_as(&read) {
        Some(true) => Back::Same,
        // Not even the same as itself (a NaN in it): then `==` says nothing.
        Some(false) if value.same_as(value) == Some(true) => Back::Different(format!(
            "comes back different after it is written out and read back. {LOST}"
        )),
        same => {
            if read.to_bytes() != bytes {
                Back::Different(format!("is written out differently after it is read back. {LOST}"))
            } else if same.is_none() {
                Back::SameBytes
            } else {
                Back::Same
            }
        }
    }
}

/// Equal to the value before it, and yet written out differently: a change that natively nobody would see.
fn overlooked<T: StateKind + Codec>(old: &T, new: &T) -> Option<String> {
    if old.same_as(new) != Some(true) {
        return None;
    }
    let (a, b) = (old.to_bytes(), new.to_bytes());
    if a == b {
        return None;
    }
    let at = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let from = |v: &[u8]| {
        v.get(at..)
            .map(|rest| crate::slot::hex(rest.get(..8).unwrap_or(rest)))
            .unwrap_or_default()
    };
    Some(format!(
        "is equal (`==`) to the value before it, but written out differently from byte {at} on (before: {} of {} bytes, now: {} of {}). {OVERLOOKED}",
        from(&a),
        a.len(),
        from(&b),
        b.len()
    ))
}

impl System {
    /// Whether this write is one that is looked at, and count it.
    fn looks_at(&self, kind: &'static str) -> bool {
        let always = self.rt.is_virtual_clock();
        if !always && !cfg!(debug_assertions) {
            return false;
        }
        let mut kinds = self.state_checks.kinds.lock();
        let seen = kinds.entry(kind).or_default();
        if !always && seen.checked >= FIRST_COMMITS {
            return false;
        }
        seen.checked = seen.checked.saturating_add(1);
        true
    }

    /// Check a value of a known type that is about to be written into the state `core` (`None`: a new member of a family). An
    /// error only on a stepped runtime, and then it is not to be written: there a test must fail. Elsewhere it is counted among the
    /// decode failures of the slot and the runtime, and logged once for its kind.
    ///
    /// Not to be called with a lock held that a mailbox needs: it may log.
    pub fn check_state<T: StateKind + Codec>(&self, core: Option<&SlotCore>, value: &T) -> Result<(), CallError> {
        if !self.looks_at(T::NAME) {
            return Ok(());
        }
        self.judge(T::NAME, core, back(value))
    }

    /// The same for a write over a value that is there: a `==` between the two that overlooks a difference is a fault as well.
    pub fn check_write<T: StateKind + Codec>(
        &self,
        slot: &crate::slot::StateRef<T>,
        value: &T,
    ) -> Result<(), CallError> {
        if !self.looks_at(T::NAME) {
            return Ok(());
        }
        let found = match back(value) {
            Back::Same => slot
                .read(|old| overlooked(old, value))
                .ok()
                .flatten()
                .flatten()
                .map_or(Back::Same, Back::Different),
            other => other,
        };
        self.judge(T::NAME, Some(&slot.core), found)
    }

    fn judge(&self, kind: &'static str, core: Option<&SlotCore>, found: Back) -> Result<(), CallError> {
        let why = match found {
            Back::Same => return Ok(()),
            Back::SameBytes => {
                if let Some(seen) = self.state_checks.kinds.lock().get_mut(kind) {
                    seen.without_comparison = true;
                }
                return Ok(());
            }
            Back::Different(why) => format!("state `{kind}` {why}"),
        };
        if let Some(core) = core {
            core.decode_failures.fetch_add(1, Ordering::Relaxed);
        }
        let first = {
            let mut kinds = self.state_checks.kinds.lock();
            let seen = kinds.entry(kind).or_default();
            let first = seen.fault.is_none();
            seen.fault.get_or_insert_with(|| why.clone());
            first
        };
        self.note_state_fault(kind, &why, first);
        if self.rt.is_virtual_clock() {
            Err(CallError::Failed(why))
        } else {
            Ok(())
        }
    }

    /// The states that came back different, one line for each kind ([`crate::state_check`]).
    pub fn state_faults(&self) -> Vec<String> {
        self.state_checks
            .kinds
            .lock()
            .values()
            .filter_map(|s| s.fault.clone())
            .collect()
    }

    /// The kinds of states written so far whose types have no `==`. Of them only the bytes were compared, which finds less.
    pub fn states_without_comparison(&self) -> Vec<&'static str> {
        self.state_checks
            .kinds
            .lock()
            .iter()
            .filter(|(_, s)| s.without_comparison)
            .map(|(k, _)| *k)
            .collect()
    }
}
