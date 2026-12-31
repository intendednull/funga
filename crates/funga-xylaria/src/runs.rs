//! A registry commits the public facts and the name-to-run index in a single
//! group. Each row in the private runs family mounts a child with a fresh ID.
//! A late completion can retire only that ID, even after a name is reused.
//!
//! The child owns the OS task and its cleanup guard. Input, PTY writes and
//! kill waits follow the selected run with `hand_on`. Resizes commit the
//! public size and the desired size in the private run row together.

use crate::{Exit, KILLED_EARLY_KEPT};
use funga_stroma::{Codec, RequestKind, To};

/// How many unobserved finished kills are kept for a follow-up `KillWait`.
pub(crate) const FINISHING_RETAIN_CAP: usize = 64;

/// Bound on fallback cleanup notices from cancelled PTY tasks.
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

/// A completion is idempotent by run ID. Wait for admission and commit before
/// retiring the task. A rejected or rolled-back turn can be tried again.
pub(crate) async fn confirm<M>(to: To<M>, message: M) -> Result<M::Reply, funga_stroma::CallError>
where
    M: RequestKind + Codec + Clone,
    M::Reply: Codec,
{
    use funga_stroma::CallError;
    let mut retry = false;
    loop {
        let result = match to.start_ask(message.clone()).await {
            Ok(answer) => answer.await,
            Err(error) => return Err(error),
        };
        match result {
            Err(CallError::Crashed(_) | CallError::Failed(_) | CallError::Full) => {
                if retry {
                    funga_stroma::sleep(std::time::Duration::from_millis(10)).await?;
                }
                retry = true;
            }
            other => return other,
        }
    }
}
