//! States and families that are saved, and come back at the start.
//!
//! Both plugins work the same way. At the start they read what is stored and hand it to the owner of the state, who alone may write
//! it. Only when the owner has taken it, or the store has said that there is nothing, do they begin to save. So the first value that
//! a state has before it is restored never gets over the stored one.
//!
//! The owner may be another plugin, and may go and come back while the one that saves stays. The new one begins with first values
//! again, so it is given what is stored like the first. Until it has taken it nothing is saved, and `PersistReady` is not `Restored`. That
//! there is nobody, or that the members of a family went with their owner, is no change either.

mod family;
mod family_save;
mod progress;
mod state;

pub use family::{PersistFamilyPlugin, Portion};
pub use family_save::{family_key, member_key};
pub use state::PersistPlugin;

use self::progress::{Attempt, Decision, Progress};
use crate::envelope::{self, StoreError};
use crate::messages::{Put, PutOutcome, StoreSync, check_entry};
use funga_stroma::{
    CallError, Codec, Config, In, Message, OwnerId, Read, Reply, RequestKind, Setup, SetupError, State, StateKind,
    StateSlot, To,
};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// How far the restore is. Whoever answers others from the state waits until it is [`PersistReady::Restored`].
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PersistReady@1")]
pub enum PersistReady {
    /// What is stored has not been read, or not been taken by the owner; or there is no owner, and the next one will be given it.
    ///
    /// When the owner goes, the plugin returns to `Pending` as soon as it handles the change.
    #[default]
    Pending,
    /// The state is what was stored, or `anything` is false and nothing was. From now on changes are saved.
    Restored { anything: bool },
    /// It could not be restored. What is stored stays as it is, and nothing is saved until a [`PersistRetry`] succeeds or another owner
    /// has taken it.
    Failed(StoreError),
}

impl PersistReady {
    /// Whether the state is what it should be, and changes are saved.
    pub fn is_restored(&self) -> bool {
        matches!(self, Self::Restored { .. })
    }

    /// Why it could not be restored.
    pub fn error(&self) -> Option<&StoreError> {
        match self {
            Self::Failed(e) => Some(e),
            _ => None,
        }
    }
}

/// Whether the changes are being saved.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PersistHealth@1")]
pub struct PersistHealth {
    /// Something could not be saved yet.
    pub dirty: bool,
    /// It is tried again after a while. Not so in a module without permission for the clock, or if that was switched off with
    /// `with_retry_after`; then the next change, a [`PersistRetry`] or a [`PersistFlush`] does it.
    pub retry_scheduled: bool,
    /// How many times saving has failed.
    pub failed_writes: u64,
    /// Why saving or the restore failed last, until saving succeeds.
    pub last_error: Option<String>,
    /// How much is saved: for a family the number of its last change that is, for a single state how many values were. With
    /// `with_sync` only what survives a crash of the machine counts.
    pub last_synced_seq: u64,
}

/// Tries now what failed: to save, or to restore.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/PersistRetry@1", reply = ())]
pub struct PersistRetry;

/// Saves all changes made until now and answers when that is done, with [`PersistHealth::last_synced_seq`], or why it failed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "$module/PersistFlush@1", reply = Result<u64, String>)]
pub struct PersistFlush;

/// What [`PersistPlugin`] and [`PersistFamilyPlugin`] offer.
#[derive(Clone, Copy)]
pub struct PersistFace {
    pub ready: Read<PersistReady>,
    pub health: Read<PersistHealth>,
    pub retry: To<PersistRetry>,
    pub flush: To<PersistFlush>,
}

/// What the owner of a state answers once it has taken what was stored, all of it. If it refuses, the restore has failed.
pub trait RestoreAnswer: Codec {
    /// Why it was refused.
    fn refusal(&self) -> Option<String>;
}

impl RestoreAnswer for () {
    fn refusal(&self) -> Option<String> {
        None
    }
}

impl<T: Codec, E: Codec + std::fmt::Display> RestoreAnswer for Result<T, E> {
    fn refusal(&self) -> Option<String> {
        self.as_ref().err().map(ToString::to_string)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PersistRestore@2", reply = ())]
struct RestoreNow(ReadStored);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PersistRead@2", reply = ())]
enum ReadStored {
    Begin,
    RetryIfInterrupted,
    Check,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PersistSave@1", reply = ())]
struct SaveNow;

/// Reads a value that was saved at an older version of its kind.
type Upgrade<S> = Arc<dyn Fn(&str, u32, &[u8]) -> Result<S, StoreError> + Send + Sync>;

/// What can be set on both plugins.
struct Options<S> {
    halt: bool,
    retry_after: Duration,
    upgrade: Option<Upgrade<S>>,
    sync: Option<To<StoreSync>>,
}

impl<S> Clone for Options<S> {
    fn clone(&self) -> Self {
        Self {
            upgrade: self.upgrade.clone(),
            ..*self
        }
    }
}

impl<S: StateKind + Codec> Options<S> {
    fn new() -> Self {
        Self {
            halt: true,
            retry_after: Duration::from_millis(250),
            upgrade: None,
            sync: None,
        }
    }

    fn decode(&self, key: &str, bytes: &[u8]) -> Result<S, StoreError> {
        match (envelope::decode_versioned(key, bytes), &self.upgrade) {
            (Err(StoreError::VersionMismatch { found, .. }), Some(upgrade)) => upgrade(key, found, bytes),
            (decoded, _) => decoded,
        }
    }
}

/// A module can stop between taking a request and answering it, and keep the same owner.
enum RestoreError {
    Stopped,
    Failed(StoreError),
}

impl From<StoreError> for RestoreError {
    fn from(error: StoreError) -> Self {
        Self::Failed(error)
    }
}

impl From<CallError> for RestoreError {
    fn from(error: CallError) -> Self {
        match error {
            CallError::Stopped => Self::Stopped,
            other => Self::Failed(other.into()),
        }
    }
}

/// Gives the owner what was stored.
async fn give<M>(apply: To<M>, message: M) -> Result<(), RestoreError>
where
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
{
    let refused = |why: String| {
        RestoreError::Failed(StoreError::Backend(format!(
            "what was stored was not taken back: {why}"
        )))
    };
    // An import can hold a request until someone declares the message. The owner has
    // finished setup, so a missing message here is a failure to restore.
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    if apply.status() == funga_stroma::Status::Empty {
        return Err(refused(format!("no one serves {}", M::NAME)));
    }
    let answer = apply.ask(message).await.map_err(|e| match e {
        CallError::Stopped => RestoreError::Stopped,
        other => refused(other.to_string()),
    })?;
    answer.refusal().map_or(Ok(()), |why| Err(refused(why)))
}

/// Whether the plugin is part of a WebAssembly module, and not of the program that loads modules.
const IN_A_MODULE: bool = cfg!(all(target_arch = "wasm32", not(feature = "host")));

/// The largest message that `to` takes, in bytes. A module can't ask, and can't declare more than others.
fn largest<M: RequestKind>(to: To<M>) -> usize {
    #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
    let queue = to.queue_limits().map_or(M::QUEUE, |limits| limits.queue);
    #[cfg(all(target_arch = "wasm32", not(feature = "host")))]
    let queue = {
        let _ = to;
        funga_stroma::Queue::DEFAULT
    };
    queue.per_message()
}

/// Both groups keep this across a crash. The lock is held only for a transition
/// or to compare a value, never while waiting for the store or the owner.
struct Known<T>(Arc<Mutex<Progress<OwnerId, T>>>);

impl<T> Clone for Known<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Known<T> {
    fn new() -> Self {
        Self(Arc::default())
    }

    fn lock(&self) -> MutexGuard<'_, Progress<OwnerId, T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the restore needs beside the store.
struct Restore<S, T> {
    owner: Box<dyn Fn() -> Option<OwnerId> + Send + Sync>,
    options: Options<S>,
    known: Known<T>,
    /// Ask for another attempt if the owner changed during the restore.
    save: To<SaveNow>,
}

impl<S: StateKind + Codec, T: Default> Restore<S, T> {
    /// Only the owner that took what was stored can go on to save changes.
    async fn run<F: Future<Output = Result<(bool, T), RestoreError>>>(
        &self,
        step: ReadStored,
        ready: &mut PersistReady,
        restore: impl FnOnce(OwnerId, bool) -> F,
    ) {
        let changed = |ready: &mut PersistReady| {
            *ready = PersistReady::Pending;
            let _ = self.save.try_send(SaveNow);
        };
        let attempt = self.known.lock().step(step, (self.owner)());
        let still_there = ready.is_restored();
        let (owner, restored) = match attempt {
            Attempt::Skip => return,
            Attempt::Changed => return changed(ready),
            Attempt::Exhausted(owner) => (
                owner,
                Err(StoreError::Backend("the restore was interrupted twice".into())),
            ),
            Attempt::Read(owner) => {
                let result = match restore(owner, still_there).await {
                    Ok(restored) => Ok(restored),
                    Err(RestoreError::Failed(e)) => Err(e),
                    Err(RestoreError::Stopped) if step == ReadStored::Begin => return,
                    Err(RestoreError::Stopped) => Err(CallError::Stopped.into()),
                };
                (owner, result)
            }
        };
        let mut known = self.known.lock();
        if known.changed(owner, (self.owner)()) {
            return changed(ready);
        }
        *ready = match restored {
            Ok((anything, start)) => {
                known.given(owner, start);
                PersistReady::Restored { anything }
            }
            // What the module has is right, and what is stored can only be older. Without knowing it, all is saved again.
            Err(e) if still_there => {
                funga_stroma::log(&format!("what is stored could not be compared after a restart: {e}"));
                known.given(owner, T::default());
                PersistReady::Restored { anything: true }
            }
            Err(e) => {
                // A plugin of the program would be marked as failed for good, also when the next owner has taken what is stored.
                match self.options.halt && IN_A_MODULE {
                    true => envelope::halt(&e),
                    false => funga_stroma::log(&format!("what is stored was not restored: {e}")),
                }
                known.failed(owner);
                PersistReady::Failed(e)
            }
        };
    }
}

fn on_restore_now<S: StateKind + Codec, T: Default + Send + 'static>(
    request: In<RestoreNow>,
    ready: &mut PersistReady,
    read: To<ReadStored>,
    again: To<RestoreNow>,
    cfg: Config<Arc<Restore<S, T>>>,
) -> Result<(), CallError> {
    let step = request.into_inner().0;
    let mut progress = cfg.known.lock();
    if !progress.needs(step) {
        return Ok(());
    }
    // A module keeps its own state across a restart. It can be newer than the store.
    if step == ReadStored::Begin && (!IN_A_MODULE || !ready.is_restored()) {
        *ready = PersistReady::Pending;
    }
    progress.schedule(
        step,
        (cfg.owner)(),
        |msg| read.try_send(msg),
        |next| again.try_send(RestoreNow(next)),
    )
}

/// The slots that both plugins have.
struct Slots {
    ready: StateSlot<PersistReady>,
    health: StateSlot<PersistHealth>,
    restore: To<RestoreNow>,
    read: To<ReadStored>,
    save: To<SaveNow>,
    face: PersistFace,
}

impl Slots {
    fn new<S: StateKind, T: Send + 'static>(key: &funga_stroma::Key, s: &mut Setup, known: Known<T>) -> Self {
        // A module that is restarted finds its states again, `ready` too, and then does not put what is stored over newer values.
        // One that was replaced by a build with another version of the state begins with an empty state, so there `ready` has to be
        // a new one as well: hence the name of the kind in its key.
        let ready = s.private_state::<PersistReady>(format!("{key}/{}", S::NAME));
        let health = s.private_state::<PersistHealth>(key);
        let restore = s.private_message::<RestoreNow>(key);
        let read = s.private_message::<ReadStored>(key);
        let save = s.private_message::<SaveNow>(key);
        let retry = s.private_message::<PersistRetry>(key);
        let flush = s.private_message::<PersistFlush>(key);
        s.actor(on_retry::<T>, (retry, known, save));
        Self {
            ready,
            health,
            restore,
            read,
            save,
            face: PersistFace {
                ready: ready.read_only(),
                health: health.read_only(),
                retry,
                flush,
            },
        }
    }

    /// Ask the saver to check the owner even if the state has no value yet.
    fn begin(&self) {
        let _ = self.save.try_send(SaveNow);
    }
}

/// A module can't be told when the owner of a state is another one, so it can save only its own.
fn check_owned(what: &str, owned: bool) -> Result<(), SetupError> {
    if owned || cfg!(any(not(target_arch = "wasm32"), feature = "host")) {
        return Ok(());
    }
    let fix = "save it in the module that owns it, or in a plugin of the host";
    Err(SetupError::new(what, "a module can save only what it owns itself", fix))
}

fn on_retry<T: Send + 'static>(_: In<PersistRetry>, known: Config<Known<T>>, save: To<SaveNow>) -> Reply<()> {
    known.lock().retry();
    // If the queue is full, an attempt is on its way already.
    let _ = save.try_send(SaveNow);
    Reply(())
}

/// Stores one value; anything but "stored" is an error.
async fn put(to: To<Put>, key: &str, val: Vec<u8>) -> Result<(), String> {
    // Said here, since what is much too large does not even reach the store.
    check_entry(key, &val).map_err(|e| format!("could not write `{key}`: {e}"))?;
    let key = key.to_owned();
    match to.ask(Put { key: key.clone(), val }).await {
        Ok(PutOutcome::Stored) => Ok(()),
        Ok(PutOutcome::Full) => Err(format!("store full while writing `{key}`")),
        Ok(PutOutcome::Error(e)) => Err(format!("could not write `{key}`: {e}")),
        Err(e) => Err(format!("could not write `{key}`: {e}")),
    }
}

/// What the end of an attempt to save needs.
#[derive(Clone)]
struct Saver {
    save: To<SaveNow>,
    restore: To<RestoreNow>,
    sync: Option<To<StoreSync>>,
    retry_after: Duration,
}

/// Names the timer. It belongs to the plugin that sets it, so two of them don't get in each other's way.
const RETRY: &str = "persist-retry";

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
fn on_owner(_: funga_stroma::WatchOwner, save: To<SaveNow>) {
    // An attempt already in the queue will also see the current owner.
    let _ = save.try_send(SaveNow);
}

impl Saver {
    /// Save only for the owner that took what was stored. Otherwise ask for a restore
    /// or have `ready` say that the owner has gone.
    fn owner<T: Default>(
        &self,
        ready: &PersistReady,
        now: Option<OwnerId>,
        known: &Known<T>,
        health: &mut PersistHealth,
    ) -> Result<OwnerId, String> {
        let mut progress = known.lock();
        match progress.observe(now) {
            Decision::Save(owner) if ready.is_restored() => return Ok(owner),
            Decision::Failed => {
                if let Some(e) = ready.error() {
                    health.last_error = Some(e.to_string());
                    return Err(format!("nothing is saved, because the restore failed: {e}"));
                }
            }
            Decision::Ask => {
                if let Err(e) = self.restore.try_send(RestoreNow(ReadStored::Begin)) {
                    *progress = Progress::Idle;
                    return Err(e.to_string());
                }
            }
            Decision::Wait | Decision::Save(_) => {}
        }
        Err(if now.is_none() {
            "nothing is saved while the state has no owner".into()
        } else {
            "nothing is saved before the restore has ended".into()
        })
    }

    /// The owner has gone during an attempt. That is no failure to be told: the next attempt, asked for here, looks who the owner is.
    fn owner_gone(&self) -> String {
        let _ = self.save.try_send(SaveNow);
        "the owner has gone".to_owned()
    }

    /// Ends an attempt that wrote all up to the change `seq`, or failed.
    async fn end(&self, health: &mut PersistHealth, written: Result<u64, String>) -> Result<u64, String> {
        let saved = match (written, self.sync) {
            (Ok(seq), Some(sync)) if health.dirty || seq != health.last_synced_seq => match sync.ask(StoreSync).await {
                Ok(Ok(())) => Ok(seq),
                Ok(Err(e)) => Err(format!("the store could not make it durable: {e}")),
                Err(e) => Err(format!("the store could not make it durable: {e}")),
            },
            (written, _) => written,
        };
        match &saved {
            Ok(seq) => {
                let _ = funga_stroma::cancel_timer(RETRY);
                *health = PersistHealth {
                    failed_writes: health.failed_writes,
                    last_synced_seq: *seq,
                    ..PersistHealth::default()
                };
            }
            Err(e) => {
                funga_stroma::log(&format!("a change is not saved yet: {e}"));
                let retry = !self.retry_after.is_zero();
                health.dirty = true;
                health.retry_scheduled =
                    retry && funga_stroma::after(RETRY, self.retry_after, self.save, SaveNow).is_ok();
                health.failed_writes += 1;
                health.last_error = Some(e.clone());
            }
        }
        saved
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use funga_stroma::{Key, Plugin, Runtime};

    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "test/Number@1", key = ())]
    struct Number(u64);

    struct TestRestore;
    impl Plugin for TestRestore {
        type Face = (Slots, Known<()>);

        fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let state = s.state_with((), Number(0)).read_only();
            let known = Known::new();
            let slots = Slots::new::<Number, _>(&key, s, known.clone());
            let cfg = Arc::new(Restore {
                owner: Box::new(move || state.owner()),
                options: Options::<Number>::new(),
                known: known.clone(),
                save: slots.save,
            });
            async fn read(step: In<ReadStored>, ready: &mut PersistReady, cfg: Config<Arc<Restore<Number, ()>>>) {
                cfg.run(step.into_inner(), ready, |_, _| async { Ok((true, ())) }).await;
            }
            s.group(slots.ready)
                .on_with(
                    slots.restore,
                    on_restore_now::<Number, ()>,
                    (slots.read, slots.restore, cfg.clone()),
                )
                .on_with(slots.read, read, cfg);
            Ok((slots, known))
        }
    }

    #[test]
    fn a_full_read_mailbox_drains_before_the_restore_is_tried_again() {
        let rt = Runtime::stepped(5);
        let (_, (slots, known)) = rt.add(TestRestore, ()).unwrap();
        assert_eq!(known.lock().observe(None), Decision::Ask);
        slots.restore.try_send(RestoreNow(ReadStored::Begin)).unwrap();
        // Let the request run before the checks in the private mailbox.
        for _ in 0..funga_stroma::Queue::DEFAULT.places {
            slots.read.try_send(ReadStored::Check).unwrap();
        }
        assert_eq!(slots.read.try_send(ReadStored::Check), Err(CallError::Full));
        let outcome = rt.run_until_settled(1_000);
        assert!(outcome.steps() < 1_000, "{outcome:?}");
        let ready = slots.face.ready.get().unwrap().unwrap();
        assert!(ready.is_restored(), "{ready:?}, {:?}", *known.lock());
    }
}
