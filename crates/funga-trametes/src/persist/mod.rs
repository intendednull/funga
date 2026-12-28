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
mod state;

pub use family::{PersistFamilyPlugin, Portion};
pub use family_save::{family_key, member_key};
pub use state::PersistPlugin;

use crate::envelope::{self, StoreError};
use crate::messages::{Put, PutOutcome, StoreSync, check_entry};
use funga_stroma::{
    CallError, Codec, Config, Dep, In, Message, OwnerId, Read, Reply, RequestKind, Setup, SetupError, State, StateKind,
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
    /// Nothing tells the plugin that an owner has gone, unless members of its family go with it. It is noticed then, or when the next owner
    /// has come, or at a [`PersistRetry`] or a [`PersistFlush`]. Until that this still says `Restored`.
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
#[message(name = "$module/PersistRestore@1", reply = ())]
struct RestoreNow;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PersistRead@1", reply = ())]
struct ReadStored;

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

/// Why the owner has not got what is stored.
struct NotGiven {
    error: StoreError,
    /// Nobody was there to take it, so nobody has refused it either.
    nobody: bool,
}

impl From<StoreError> for NotGiven {
    fn from(error: StoreError) -> Self {
        Self { error, nobody: false }
    }
}

impl From<CallError> for NotGiven {
    fn from(error: CallError) -> Self {
        StoreError::from(error).into()
    }
}

/// Gives the owner what was stored.
async fn give<M>(apply: To<M>, message: M) -> Result<(), NotGiven>
where
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
{
    let refused = |why: String| StoreError::Backend(format!("what was stored was not taken back: {why}"));
    let answer = apply.ask(message).await.map_err(|e: CallError| NotGiven {
        nobody: matches!(e, CallError::Gone(_) | CallError::Stopped),
        error: refused(e.to_string()),
    })?;
    answer.refusal().map_or(Ok(()), |why| Err(refused(why).into()))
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

/// Which owner was given what is stored, and what the restore leaves for the first attempt to save. It is not part of a commit, and it
/// is still here when the group that saves has crashed.
struct Known<T>(Arc<Mutex<Given<T>>>);

struct Given<T> {
    /// The owner that has taken it, and whether there was anything.
    to: Option<(OwnerId, bool)>,
    /// The last one to whom it was tried to give it.
    tried: Option<OwnerId>,
    /// An owner that did not take the message yet, and how often it was looked for.
    awaited: Option<(OwnerId, u32)>,
    start: T,
}

impl<T> Given<T> {
    /// Has it given to `owner` anew after a while. Until then the owner counts as tried, so nobody else asks for it sooner. `false` if
    /// that was done often enough, or if there is no clock.
    fn look_again(&mut self, owner: OwnerId, restore: To<RestoreNow>) -> bool {
        let looks = match self.awaited {
            Some((awaited, looks)) if awaited == owner => looks + 1,
            _ => 1,
        };
        self.awaited = Some((owner, looks));
        looks <= LOOKS && funga_stroma::after(AWAIT, LOOK_AFTER, restore, RestoreNow).is_ok()
    }
}

impl<T> Clone for Known<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Default> Known<T> {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Given {
            to: None,
            tried: None,
            awaited: None,
            start: T::default(),
        })))
    }

    /// What `ready` says if `now` has taken what is stored already. It is not read or given again then: the owner's state may be newer,
    /// and whoever saves may be at work with what the first restore has found.
    fn taken_by(&self, now: Option<OwnerId>) -> Option<PersistReady> {
        let (to, anything) = self.lock().to?;
        (Some(to) == now).then_some(PersistReady::Restored { anything })
    }

    /// Nothing that holds this can stop halfway, so what a panic elsewhere left is whole.
    fn lock(&self) -> MutexGuard<'_, Given<T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the restore needs beside the store.
struct Restore<S, T> {
    owner: Box<dyn Fn() -> Option<OwnerId> + Send + Sync>,
    options: Options<S>,
    known: Known<T>,
    /// Asked for when the owner has gone, because whoever saves then looks for the next one.
    save: To<SaveNow>,
    /// The restore itself, for when nobody was there to take what is stored.
    again: To<RestoreNow>,
}

impl<S: StateKind + Codec, T: Default> Restore<S, T> {
    /// Runs a restore, which is told who the owner is and whether it has the state already, and says whether anything was stored. If there is no
    /// owner, whoever saves is asked to look for the next one.
    ///
    /// While a plugin is being set up, others see one of its slots after the other. So an owner may be there and the message that takes
    /// what is stored not yet: then it is tried again after a while, up to [`LOOKS`] times.
    async fn run<F: Future<Output = Result<(bool, T), NotGiven>>>(
        &self,
        ready: &mut PersistReady,
        restore: impl FnOnce(OwnerId, bool) -> F,
    ) {
        let Some(owner) = (self.owner)() else {
            *ready = PersistReady::Pending;
            let _ = self.save.try_send(SaveNow);
            return;
        };
        // Two restores may have been asked for before the first one began. They run one after the other, so this is sure.
        if let Some(restored) = self.known.taken_by(Some(owner)) {
            *ready = restored;
            return;
        }
        self.known.lock().tried = Some(owner);
        // A module that restarts in place still has its state, which may be newer than what is stored.
        let still_there = ready.is_restored();
        let restored = restore(owner, still_there).await;
        let mut known = self.known.lock();
        if (self.owner)() != Some(owner) {
            // It went meanwhile, whatever was the answer. The next one gets it.
            *ready = PersistReady::Pending;
            known.tried = None;
            let _ = self.save.try_send(SaveNow);
            return;
        }
        *ready = match restored {
            Ok((anything, start)) => {
                (known.to, known.start) = (Some((owner, anything)), start);
                PersistReady::Restored { anything }
            }
            // What the module has is right, and what is stored can only be older. Without knowing it, all is saved again.
            Err(NotGiven { error: e, .. }) if still_there => {
                funga_stroma::log(&format!("what is stored could not be compared after a restart: {e}"));
                (known.to, known.start) = (Some((owner, true)), T::default());
                PersistReady::Restored { anything: true }
            }
            Err(NotGiven { nobody: true, .. }) if known.look_again(owner, self.again) => PersistReady::Pending,
            Err(NotGiven { error: e, .. }) => {
                // A plugin of the program would be marked as failed for good, also when the next owner has taken what is stored.
                match self.options.halt && IN_A_MODULE {
                    true => envelope::halt(&e),
                    false => funga_stroma::log(&format!("what is stored was not restored: {e}")),
                }
                PersistReady::Failed(e)
            }
        };
    }
}

fn on_restore_now<S: StateKind + Codec, T: Default + Send + 'static>(
    _: In<RestoreNow>,
    ready: &mut PersistReady,
    read: To<ReadStored>,
    cfg: Config<Arc<Restore<S, T>>>,
) -> Result<(), CallError> {
    if let Some(restored) = cfg.known.taken_by((cfg.owner)()) {
        *ready = restored;
        return Ok(());
    }
    // If it is restored and nobody is known to have taken it, the module was restarted.
    if !ready.is_restored() || cfg.known.lock().to.is_some() {
        *ready = PersistReady::Pending;
    }
    read.try_send(ReadStored)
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
    fn new<S: StateKind>(key: &funga_stroma::Key, s: &mut Setup) -> Self {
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
        s.actor(on_retry, (retry, ready.read_only(), restore, save));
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

    /// The first restore, and a look for an owner if there is none yet.
    fn begin(&self) {
        let _ = self.restore.try_send(RestoreNow);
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

fn on_retry(
    _: In<PersistRetry>,
    ready: Dep<PersistReady>,
    restore: To<RestoreNow>,
    save: To<SaveNow>,
) -> Result<Reply<()>, CallError> {
    // If the queue is full, that is on its way already.
    let _ = match ready.value().is_restored() {
        true => save.try_send(SaveNow),
        // Also if it is pending: whoever was restoring may have crashed.
        false => restore.try_send(RestoreNow),
    };
    Ok(Reply(()))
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
/// The timer for the next look for an owner, and how long it takes.
const LOOK: &str = "persist-look";
const LOOK_AFTER: Duration = Duration::from_millis(250);
/// The timer for an owner that does not take what is stored yet. Another name than [`LOOK`], since whoever saves sets that one at the same
/// time, and the later of two timers with one name replaces the other.
const AWAIT: &str = "persist-await";
/// How often an owner is looked at that does not take what is stored, before that is a failure.
const LOOKS: u32 = 40;

impl Saver {
    /// The owner whose changes are to be saved now, or why there are none. If there is another owner than the one that was given
    /// what is stored, the restore is asked for; if there is none, that is said by `ready`, and it is looked for again after a
    /// while, because nothing tells that one has come if it brings no value.
    fn owner<T: Default>(
        &self,
        ready: &PersistReady,
        now: Option<OwnerId>,
        known: &Known<T>,
        health: &mut PersistHealth,
    ) -> Result<OwnerId, String> {
        let (to, tried) = {
            let known = known.lock();
            (known.to.map(|(to, _)| to), known.tried)
        };
        let why = match (ready, now) {
            (PersistReady::Restored { .. }, Some(now)) if to == Some(now) => return Ok(now),
            (_, None) => {
                if *ready != PersistReady::Pending {
                    let _ = self.restore.try_send(RestoreNow);
                }
                let _ = funga_stroma::after(LOOK, LOOK_AFTER, self.save, SaveNow);
                "nothing is saved while the state has no owner".to_owned()
            }
            (PersistReady::Failed(e), Some(now)) if tried == Some(now) => {
                health.last_error = Some(e.to_string());
                return Err(format!("nothing is saved, because the restore failed: {e}"));
            }
            (_, Some(now)) => {
                if tried != Some(now) {
                    // If the queue is full, it is asked for already.
                    let _ = self.restore.try_send(RestoreNow);
                }
                "nothing is saved before the restore has ended".to_owned()
            }
        };
        Err(why)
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
