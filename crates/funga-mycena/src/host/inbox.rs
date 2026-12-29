//! What waits for the host, and the call that wakes it.

use parking_lot::{Mutex, MutexGuard};
use std::sync::atomic::{AtomicBool, Ordering};

/// Contents that many leave and one receiver takes.
///
/// Whoever leaves something calls the receiver afterwards, each time. A call carries nothing: the
/// receiver looks here on every call, and one look takes what several have left. So a call may be lost
/// to a full queue, because the calls in the queue come after what was left, and a call may find
/// nothing. Whether a call is under way is noted nowhere, since such a note can outlive the call.
// outside the runtime: components leave mount changes here and MycenaPlugin drains them on flush
#[derive(Default)]
pub(crate) struct Inbox<T> {
    contents: Mutex<T>,
    /// Spares the receiver the lock when there is nothing. Written only under the lock.
    waiting: AtomicBool,
}

impl<T> Inbox<T> {
    /// Change the contents and, if `change` says that this concerns the receiver, call it.
    pub(crate) fn leave(&self, change: impl FnOnce(&mut T) -> bool, call: impl FnOnce()) {
        let concerns = {
            let mut contents = self.contents.lock();
            let concerns = change(&mut contents);
            if concerns {
                self.waiting.store(true, Ordering::SeqCst);
            }
            concerns
        };
        if concerns {
            call();
        }
    }

    /// Look at the contents or change something that does not concern the receiver.
    pub(crate) fn lock(&self) -> MutexGuard<'_, T> {
        self.contents.lock()
    }

    pub(crate) fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::SeqCst)
    }

    /// For the receiver: take what was left, if there is anything.
    pub(crate) fn take<R>(&self, take: impl FnOnce(&mut T) -> R) -> Option<R> {
        if !self.is_waiting() {
            return None;
        }
        let mut contents = self.contents.lock();
        self.waiting.store(false, Ordering::SeqCst);
        Some(take(&mut contents))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;
    use std::sync::mpsc::sync_channel;
    use std::time::Duration;

    #[test]
    fn the_receiver_is_called_for_the_last_that_anyone_leaves() {
        const LEAVERS: usize = 3;
        const ROUNDS: u32 = 20_000;
        let inbox = Inbox::<[u32; LEAVERS]>::default();
        // The round of which the receiver has seen everything. Nobody leaves more before that, so each
        // round ends with a last value for which nothing else will call.
        let seen = AtomicU32::new(0);
        let (call, calls) = sync_channel::<()>(1);
        std::thread::scope(|threads| {
            for me in 0..LEAVERS {
                let (inbox, seen, call) = (&inbox, &seen, call.clone());
                threads.spawn(move || {
                    for round in 1..=ROUNDS {
                        inbox.leave(
                            |values| {
                                values[me] = round;
                                true
                            },
                            || {
                                // Full is all right.
                                let _ = call.try_send(());
                            },
                        );
                        while seen.load(Ordering::SeqCst) < round {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            let mut values = [0; LEAVERS];
            for round in 1..=ROUNDS {
                while values != [round; LEAVERS] {
                    if calls.recv_timeout(Duration::from_secs(5)).is_err() {
                        // Lets the others end, so that the test fails and does not hang.
                        seen.store(u32::MAX, Ordering::SeqCst);
                        panic!("round {round}: not called again after {values:?}");
                    }
                    values = inbox.take(|values| *values).unwrap_or(values);
                }
                seen.store(round, Ordering::SeqCst);
            }
        });
    }

    #[test]
    fn a_change_that_does_not_concern_the_receiver_calls_nobody() {
        let inbox = Inbox::<u32>::default();
        inbox.leave(
            |n| {
                *n = 1;
                false
            },
            || panic!("called"),
        );
        assert_eq!(*inbox.lock(), 1);
        assert_eq!(inbox.take(|n| *n), None);
    }

    #[test]
    fn six_that_dawdle_before_they_call_are_all_seen() {
        const LEAVERS: usize = 6;
        const ROUNDS: u32 = 10_000;
        let inbox = Inbox::<[u32; LEAVERS]>::default();
        let seen = AtomicU32::new(0);
        let (call, calls) = sync_channel::<()>(1);
        std::thread::scope(|threads| {
            for me in 0..LEAVERS {
                let (inbox, seen, call) = (&inbox, &seen, call.clone());
                threads.spawn(move || {
                    for round in 1..=ROUNDS {
                        inbox.leave(
                            |values| {
                                values[me] = round;
                                true
                            },
                            || {
                                if round % 7 == (me as u32) % 7 {
                                    std::thread::yield_now();
                                }
                                let _ = call.try_send(());
                            },
                        );
                        while seen.load(Ordering::SeqCst) < round {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            let mut values = [0; LEAVERS];
            for round in 1..=ROUNDS {
                while values != [round; LEAVERS] {
                    if calls.recv_timeout(Duration::from_secs(5)).is_err() {
                        seen.store(u32::MAX, Ordering::SeqCst);
                        panic!("round {round}: inbox receiver stayed asleep at {values:?}");
                    }
                    values = inbox.take(|values| *values).unwrap_or(values);
                }
                seen.store(round, Ordering::SeqCst);
            }
        });
    }
}
