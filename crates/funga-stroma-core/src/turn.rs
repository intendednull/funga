//! A running native actor's turn: the targets its handlers send to, resolved once per actor
//! and then reached through the thread with no shared lock and no lookup.
//!
//! A handle stays a small copyable id. The first send through it from an actor resolves it
//! the ordinary way (the runtime's tables, under their locks) and keeps the slot here. Every later
//! send from the same actor finds it here and checks it cheaply: the slot's lock-free status tag
//! says whether it is still live. A target that is gone or failed is dropped from here and the
//! send takes the ordinary path, which follows an import to its replacement or fails at once
//! with the reason. So nothing here changes what a send means; it only stops paying
//! for the lookup.
//!
//! The cache belongs to one actor and holds at most [`MAX_TARGETS`] slots. It keeps those slots'
//! records (not their owners, mailboxes' contents or runtimes) alive until the actor ends or the
//! entry is replaced; a removed slot's mailbox is emptied when it is removed, so what is held is
//! the record only.
use crate::chan::request::CallError;
use crate::slot::{SlotCore, SlotId};
use crate::system::System;
use parking_lot::Mutex;
use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::Arc;

/// Most targets one actor keeps resolved. More than this and the oldest entry is replaced.
pub const MAX_TARGETS: usize = 32;

struct Targets {
    slots: Vec<(SlotId, Arc<SlotCore>)>,
    next_evict: usize,
}

/// One actor's turn context. Created once when the actor starts.
pub struct Turn {
    sys: System,
    sys_key: u64,
    targets: Mutex<Targets>,
}

impl Turn {
    pub fn new(sys: &System) -> Arc<Turn> {
        Arc::new(Turn {
            sys: sys.clone(),
            sys_key: sys.sys_key(),
            targets: Mutex::new(Targets {
                slots: Vec::new(),
                next_evict: 0,
            }),
        })
    }

    pub fn sys(&self) -> &System {
        &self.sys
    }
    pub fn sys_key(&self) -> u64 {
        self.sys_key
    }

    /// Run `f` on the resolved, live slot `slot`. Returns `None` when the fast path does not
    /// apply (the target is not resolved yet and cannot be, is not live, or the cache is in use
    /// further up this thread's stack); the caller then takes the ordinary path.
    pub fn with_target<R>(&self, slot: SlotId, f: impl FnOnce(&Arc<SlotCore>) -> R) -> Option<R> {
        let mut t = self.targets.try_lock()?;
        let pos = t.slots.iter().position(|(id, _)| *id == slot);
        let pos = match pos {
            Some(p) => p,
            None => {
                let core = self.resolve(slot).ok()?;
                if t.slots.len() < MAX_TARGETS {
                    t.slots.push((slot, core));
                    t.slots.len().saturating_sub(1)
                } else {
                    let at = t.next_evict % MAX_TARGETS;
                    t.next_evict = at.saturating_add(1);
                    let e = t.slots.get_mut(at)?;
                    *e = (slot, core);
                    at
                }
            }
        };
        let (_, core) = t.slots.get(pos)?;
        if !core.callable_fast() {
            // Gone, failed or empty: drop it, and let the ordinary path decide (it follows an
            // import to a replacement, or returns the reason at once).
            t.slots.swap_remove(pos);
            return None;
        }
        Some(f(core))
    }

    fn resolve(&self, slot: SlotId) -> Result<Arc<SlotCore>, CallError> {
        self.sys.slot_by_id_following(slot)
    }
}

thread_local! {
    static CURRENT: Cell<*const Turn> = const { Cell::new(std::ptr::null()) };
}

/// Binds a [`Turn`] to this thread while a handler of its actor runs. Restores what was bound
/// before when dropped, so nested runtimes and nested turns never see each other's.
pub struct TurnGuard<'a> {
    prev: *const Turn,
    _turn: PhantomData<&'a Turn>,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        CURRENT.with(|c| c.set(self.prev));
    }
}

/// Bind `turn` on this thread for the guard's lifetime.
pub fn enter(turn: &Turn) -> TurnGuard<'_> {
    let prev = CURRENT.with(|c| c.replace(turn as *const Turn));
    TurnGuard {
        prev,
        _turn: PhantomData,
    }
}

/// Hide any bound turn on this thread for the guard's lifetime (code that runs on behalf of no
/// actor, or of another runtime).
pub fn suspend() -> TurnGuard<'static> {
    let prev = CURRENT.with(|c| c.replace(std::ptr::null()));
    TurnGuard {
        prev,
        _turn: PhantomData,
    }
}

/// Run `f` on the turn bound on this thread, if there is one, it belongs to the runtime
/// `sys_key`, and that runtime is also the one this thread is currently in (so a handle used
/// inside a nested runtime never resolves through the outer runtime's turn).
pub fn with_current<R>(sys_key: u64, f: impl FnOnce(&Turn) -> R) -> Option<R> {
    let p = CURRENT.with(|c| c.get());
    if p.is_null() {
        return None;
    }
    // SAFETY: `p` was stored by `enter` from a `&'a Turn`, and the `TurnGuard<'a>` that borrows
    // it is still alive on this thread: guards restore the previous pointer when dropped, in
    // reverse order of creation, so a non-null pointer read here always belongs to a live guard
    // further up this thread's stack. Only `funga-stroma`'s actor runners create guards, and never leak one.
    let turn = unsafe { &*p };
    if turn.sys_key != sys_key || crate::seam::current_sys() != sys_key {
        return None;
    }
    Some(f(turn))
}
