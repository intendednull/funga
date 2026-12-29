//! Shared run-lifecycle helpers and small-budget event builders for [`crate::Processes`] and
//! [`crate::ptys::Ptys`].
//!
//! ## How both plugins are structured
//!
//! Each plugin separates name bookkeeping from per-child OS I/O into two layers:
//!
//! 1. **Registry group (one per plugin):** a two-state handler group `s.group((facts, book))`
//!    owning the public `Facts` state (`ProcessFacts` / `PtyFacts`) and a private companion state
//!    (`book`) that holds the next monotonic `run_id` and maps live names to their active `run_id`
//!    (plus in-flight and recently finished kills for PTYs). Keeping `book` in Stroma state rather
//!    than `Local` means every handler rolls back both states together on error and preserves both
//!    committed states if a handler panics. The registry also owns the public live-child family
//!    (`children` / `ptys`, keyed by user name) and a private `runs` family keyed by `run_id`.
//! 2. **Per-run child scope (`Setup::for_each_in` over `runs`):** for each live `run_id`, mounts
//!    per-run input/control actor(s) keyed by `run_id` and one native task (`supervise`) that owns
//!    the OS child and its drop guard. The registry routes `Input`, `Write`, `Resize`, and
//!    `KillWait` to the active `run_id` with `ToFamily::hand_on` and `Asker::if_gone`, so requests
//!    wait cleanly while the child scope is still mounting and return a closed/not-found answer if
//!    the run disappears mid-flight. Removing `run_id` from `runs` tears down the child scope and
//!    drops `supervise`, ending the OS process tree or session.

use crate::{Exit, KILLED_EARLY_KEPT};
use funga_stroma::{Codec, RequestKind, To};

/// How many unobserved finished kills are kept for a follow-up `KillWait`.
pub(crate) const FINISHING_RETAIN_CAP: usize = 64;

/// Buffer capacity for `Post`-delivered kill completions.
pub(crate) const MAX_POST_COMPLETIONS: usize = 4_096;

/// How a child run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub(crate) enum EndKind {
    SpawnFailed,
    Exited(Exit),
    Killed,
}

/// Record an early kill for `name` without duplicating an existing tombstone, keeping at most
/// [`KILLED_EARLY_KEPT`] newest entries.
pub(crate) fn remember_early_kill(list: &mut Vec<String>, name: String) {
    list.retain(|n| n != &name);
    list.push(name);
    let excess = list.len().saturating_sub(KILLED_EARLY_KEPT);
    list.drain(..excess);
}

// Small-budget event helpers

/// Per-message byte budget configured on a delivery slot, if available.
pub(crate) fn receiver_per_message_limit<M: RequestKind>(deliver: To<M>) -> Option<usize> {
    deliver.queue_limits().ok().map(|limits| limits.queue.per_message())
}

/// Longest valid UTF-8 prefix of `s` whose byte length is at most `max_bytes`.
pub(crate) fn fit_utf8_prefix(s: &str, max_bytes: usize) -> String {
    let mut end = 0;
    for (i, ch) in s.char_indices() {
        let next = i + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    s.get(..end).unwrap_or("").to_owned()
}

/// Build the longest event carrying a UTF-8 string (capped at `max_text_bytes`) whose encoded
/// size fits within `budget`, or `None` if even an empty string does not fit.
pub(crate) fn fit_text_event<E: Codec>(
    budget: usize,
    text: &str,
    max_text_bytes: usize,
    build: impl Fn(String) -> E,
) -> Option<E> {
    let empty_len = build(String::new()).encoded_len()?;
    if empty_len > budget {
        return None;
    }
    let mut cap = budget.saturating_sub(empty_len).min(max_text_bytes).min(text.len());
    loop {
        let ev = build(fit_utf8_prefix(text, cap));
        let len = ev.encoded_len()?;
        if len <= budget {
            return Some(ev);
        }
        if cap == 0 {
            return None;
        }
        let excess = len.saturating_sub(budget);
        cap = cap.saturating_sub(excess.max(1));
    }
}
