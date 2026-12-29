//! One restore at a time. Only the saver can ask for one. The group that reads
//! the store accepts the request and runs the attempts in mailbox order.
use super::{CallError, ReadStored};

#[derive(Debug, Default)]
pub(super) enum Progress<O, T> {
    /// At startup, after a retry request or when the owner left during a restore.
    #[default]
    Idle,
    Absent,
    Asked,
    Queued(O),
    Reading(O),
    ReadingAgain(O),
    Given(O, T),
    Failed(O),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision<O> {
    Ask,
    Wait,
    Save(O),
    Failed,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Attempt<O> {
    Skip,
    Changed,
    Read(O),
    Exhausted(O),
}

impl<O: Copy + Eq, T> Progress<O, T> {
    /// A save, a flush and a change of owner all ask the same question.
    pub(super) fn observe(&mut self, now: Option<O>) -> Decision<O> {
        match *self {
            Self::Absent if now.is_none() => return Decision::Wait,
            Self::Given(owner, _) if now == Some(owner) => return Decision::Save(owner),
            Self::Failed(owner) if now == Some(owner) => return Decision::Failed,
            Self::Asked | Self::Queued(_) | Self::Reading(_) | Self::ReadingAgain(_) => return Decision::Wait,
            _ => {}
        }
        *self = Self::Asked;
        Decision::Ask
    }

    /// An explicit retry can reopen a failure. It never adds work to a restore in flight.
    pub(super) fn retry(&mut self) {
        if matches!(self, Self::Failed(_)) {
            *self = Self::Idle;
        }
    }

    pub(super) fn needs(&self, step: ReadStored) -> bool {
        matches!(
            (self, step),
            (Self::Asked, ReadStored::Begin)
                | (Self::Reading(_), ReadStored::RetryIfInterrupted)
                | (Self::ReadingAgain(_), ReadStored::Check)
        )
    }

    /// The group takes messages in send order across its mailboxes. Reserve one
    /// place in each, even when a sender's share is just one place. The follow-up
    /// runs after the read, including when the read crashes. On Full it runs after
    /// the messages that filled the mailbox, without spending an attempt.
    pub(super) fn schedule(
        &mut self,
        step: ReadStored,
        now: Option<O>,
        read: impl FnOnce(ReadStored) -> Result<(), CallError>,
        again: impl FnOnce(ReadStored) -> Result<(), CallError>,
    ) -> Result<(), CallError> {
        if step == ReadStored::Begin && now.is_none() {
            *self = Self::Absent;
            return Ok(());
        }
        match read(step) {
            Err(CallError::Full) => return again(step),
            result => result?,
        }
        match step {
            ReadStored::Begin => {
                again(ReadStored::RetryIfInterrupted)?;
                *self = now.map_or(Self::Absent, Self::Queued);
            }
            ReadStored::RetryIfInterrupted => again(ReadStored::Check)?,
            ReadStored::Check => {}
        }
        Ok(())
    }

    /// A crash leaves the current attempt here. After the second attempt only
    /// the check remains.
    pub(super) fn step(&mut self, step: ReadStored, now: Option<O>) -> Attempt<O> {
        let (owner, next) = match (&*self, step) {
            (Self::Queued(o), ReadStored::Begin) => (*o, Self::Reading(*o)),
            (Self::Reading(o), ReadStored::RetryIfInterrupted) => (*o, Self::ReadingAgain(*o)),
            (Self::ReadingAgain(o), ReadStored::Check) => (*o, Self::ReadingAgain(*o)),
            _ => return Attempt::Skip,
        };
        if self.changed(owner, now) {
            return Attempt::Changed;
        }
        *self = next;
        if step == ReadStored::Check {
            Attempt::Exhausted(owner)
        } else {
            Attempt::Read(owner)
        }
    }

    /// Check again after a wait. A late answer cannot speak for a new owner.
    pub(super) fn changed(&mut self, owner: O, now: Option<O>) -> bool {
        if now == Some(owner) {
            return false;
        }
        *self = Self::Idle;
        true
    }

    pub(super) fn given(&mut self, owner: O, start: T) {
        *self = Self::Given(owner, start);
    }

    pub(super) fn failed(&mut self, owner: O) {
        *self = Self::Failed(owner);
    }

    /// Only the saver uses the comparison data. It finishes a save before
    /// asking for a restore for another owner.
    pub(super) fn start(&mut self) -> Result<&mut T, String> {
        match self {
            Self::Given(_, start) => Ok(start),
            _ => Err("the restore has not finished".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    enum Message {
        Schedule(ReadStored),
        Read(ReadStored),
    }

    /// Interleave saves with the restore group. The owner can change before a
    /// notification is handled, between attempts or while a reply is outstanding.
    #[test]
    fn saves_and_interruptions_in_different_orders() {
        for seed in 1..=200u64 {
            let mut random = seed;
            let mut phase = Progress::default();
            let mut owner = None;
            let mut next_owner = 0;
            let mut save_due = true;
            let mut mailbox = VecDeque::new();
            let mut waiting = None;

            // Count work and acknowledgements separately from the state under test.
            let mut outstanding = false;
            let mut attempts = 0;
            let mut given = None;
            let mut failed = None;
            for round in 0..2_000 {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let event = random % 13;
                match event {
                    // Gone, arrived, or replaced without an intervening notification.
                    0..=2 => {
                        next_owner += 1;
                        owner = (event != 0).then_some(next_owner);
                        attempts = 0;
                        save_due = true;
                    }
                    // A save, a flush, or an explicit retry.
                    3..=5 => {
                        if event == 5 {
                            phase.retry();
                            if failed.is_some() && failed == owner {
                                attempts = 0;
                                failed = None;
                            }
                        }
                        save_due = false;
                        match phase.observe(owner) {
                            Decision::Ask => {
                                assert!(!outstanding, "two requests at {seed}/{round}");
                                outstanding = true;
                                mailbox.push_back(Message::Schedule(ReadStored::Begin));
                            }
                            Decision::Save(id) => {
                                assert_eq!(Some(id), owner);
                                assert_eq!(Some(id), given, "write before delivery at {seed}/{round}");
                                assert_eq!(phase.start().copied(), Ok(id));
                            }
                            Decision::Failed => assert_eq!(owner, failed),
                            Decision::Wait => {}
                        }
                    }
                    // A group crash or a module restart loses an outstanding reply.
                    // A restart keeps both the owner's identity and any completed restore.
                    6 | 7 => waiting = None,
                    _ if waiting.is_some() => {
                        let id = waiting.take().unwrap();
                        outstanding = false;
                        if phase.changed(id, owner) {
                            save_due = true;
                        } else if event == 8 {
                            phase.failed(id);
                            failed = Some(id);
                        } else {
                            phase.given(id, id);
                            given = Some(id);
                        }
                    }
                    _ => match mailbox.pop_front() {
                        Some(Message::Schedule(step)) if phase.needs(step) => {
                            let full = event == 12;
                            let mut queued = None;
                            let mut next = None;
                            phase
                                .schedule(
                                    step,
                                    owner,
                                    |msg| {
                                        if full {
                                            return Err(CallError::Full);
                                        }
                                        queued = Some(msg);
                                        Ok(())
                                    },
                                    |msg| {
                                        next = Some(msg);
                                        Ok(())
                                    },
                                )
                                .unwrap();
                            if let Some(msg) = queued {
                                mailbox.push_back(Message::Read(msg));
                            }
                            if let Some(msg) = next {
                                mailbox.push_back(Message::Schedule(msg));
                            }
                            if step == ReadStored::Begin && owner.is_none() {
                                outstanding = false;
                            } else if full {
                                assert_eq!(next, Some(step));
                                assert!(queued.is_none());
                            }
                        }
                        Some(Message::Read(step)) => match phase.step(step, owner) {
                            Attempt::Skip => {}
                            Attempt::Changed => {
                                outstanding = false;
                                save_due = true;
                            }
                            Attempt::Read(id) => {
                                assert_eq!(Some(id), owner);
                                assert_ne!(Some(id), given, "second delivery at {seed}/{round}");
                                attempts += 1;
                                assert!(attempts <= 2, "third attempt at {seed}/{round}");
                                waiting = Some(id);
                            }
                            Attempt::Exhausted(id) => {
                                assert_eq!(attempts, 2);
                                phase.failed(id);
                                failed = Some(id);
                                outstanding = false;
                            }
                        },
                        _ => {}
                    },
                }
                assert!(
                    !outstanding || waiting.is_some() || !mailbox.is_empty(),
                    "lost work at {seed}/{round}"
                );
                if let Some(id) = owner {
                    assert!(
                        given == Some(id) || failed == Some(id) || outstanding || save_due,
                        "owner stranded at {seed}/{round}: {phase:?}"
                    );
                }
            }
        }
    }
}
