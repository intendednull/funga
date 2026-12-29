//! One state.

use super::{
    Known, Options, PersistFace, PersistFlush, PersistHealth, PersistReady, ReadStored, Restore, RestoreAnswer,
    SaveNow, Saver, Slots, check_owned, give, on_restore_now, put,
};
use crate::envelope::{StoreError, encode_versioned};
use crate::messages::{Get, Put, StoreSync};
use funga_stroma::{
    Batch, Codec, Config, Dep, In, Key, Local, OwnerId, Plugin, Read, Reply, RequestKind, Setup, SetupError, StateKind,
    To, Watch,
};
use std::sync::Arc;
use std::time::Duration;

/// Brings a state back at the start and saves it whenever it changes.
///
/// The state has one writer, its owner. So what was stored goes to the owner as a message, which `message` makes and `apply`
/// takes, and the owner answers with a [`RestoreAnswer`].
///
/// If what is stored can't be read or the owner refuses it, nothing is written over it: [`PersistFace::ready`] says why, and a
/// WebAssembly module stops as failed (see [`Self::without_halt`]).
///
/// A store takes values of at most [`MAX_VALUE_BYTES`](crate::MAX_VALUE_BYTES), with an envelope of 22
/// bytes and the name of the kind. A state that is larger is not saved until it is smaller,
/// and [`PersistFace::health`] says so.
pub struct PersistPlugin<S: StateKind, M: RequestKind, F> {
    state: Read<S>,
    key: String,
    get: To<Get>,
    put: To<Put>,
    apply: To<M>,
    message: F,
    options: Options<S>,
}

impl<S: StateKind + Codec, M: RequestKind, F: Fn(S) -> M> PersistPlugin<S, M, F> {
    /// Saves `state` under `key`. It needs the messages [`Get`] and [`Put`] of a store and no others.
    pub fn new(state: Read<S>, key: impl Into<String>, get: To<Get>, put: To<Put>, apply: To<M>, message: F) -> Self {
        Self {
            state,
            key: key.into(),
            get,
            put,
            apply,
            message,
            options: Options::new(),
        }
    }

    /// Reads a value of an older version: `upgrade` gets its key, the version found, and the bytes with their envelope, for
    /// [`crate::decode_tagged`]. Without this another version makes the restore fail. The value is stored in the current version
    /// when it changes next, so an upgrade must go on reading every version that was ever saved.
    pub fn with_upgrade(
        mut self,
        upgrade: impl Fn(&str, u32, &[u8]) -> Result<S, StoreError> + Send + Sync + 'static,
    ) -> Self {
        self.options.upgrade = Some(Arc::new(upgrade));
        self
    }

    /// Counts a change as saved only when it survives a crash of the machine.
    pub fn with_sync(mut self, sync: To<StoreSync>) -> Self {
        self.options.sync = Some(sync);
        self
    }

    /// How long after a failure it tries to save again, instead of 250 ms. With zero it waits for the next change or to be told. This has
    /// nothing to do with an owner that comes back: that one is found in any case.
    pub fn with_retry_after(mut self, delay: Duration) -> Self {
        self.options.retry_after = delay;
        self
    }

    /// Lets a WebAssembly module go on when the restore fails. Without this it is halted: the whole module stops as failed, for one that
    /// must not work without its state. Use this if yours can still do something, such as show the failure, answer other questions or
    /// try again with [`crate::PersistRetry`]. Either way [`PersistFace::ready`] tells the failure, and nothing is written.
    ///
    /// A plugin of the program is never halted, so there this changes nothing. It has to look at `ready` itself.
    pub fn without_halt(mut self) -> Self {
        self.options.halt = false;
        self
    }
}

/// The envelope that the restore found.
type Found = Option<Vec<u8>>;

struct RestoreConfig<S, F> {
    key: String,
    message: F,
    restore: Arc<Restore<S, Found>>,
}

async fn on_read_stored<S, M, F>(
    step: In<ReadStored>,
    ready: &mut PersistReady,
    get: To<Get>,
    apply: To<M>,
    cfg: Config<RestoreConfig<S, F>>,
) where
    S: StateKind + Codec,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(S) -> M + Send + Sync + 'static,
{
    let restore = |owner: OwnerId, still_there: bool| {
        let cfg = &cfg;
        async move {
            let Some(bytes) = get.ask(Get { key: cfg.key.clone() }).await? else {
                return Ok((false, None));
            };
            let value = cfg.restore.options.decode(&cfg.key, &bytes)?;
            let envelope = encode_versioned(&value);
            if !still_there && (cfg.restore.owner)() == Some(owner) {
                give(apply, (cfg.message)(value)).await?;
            }
            Ok((true, Some(envelope)))
        }
    };
    cfg.restore.run(step.into_inner(), ready, restore).await;
}

struct SaveConfig {
    key: String,
    put: To<Put>,
    saver: Saver,
    known: Known<Found>,
}

/// The envelope that the store has, as far as is known, and from which owner.
#[derive(Default)]
struct Stored {
    from: Option<OwnerId>,
    envelope: Found,
}

async fn save<S: StateKind + Codec>(
    health: &mut PersistHealth,
    stored: &mut Stored,
    state: Read<S>,
    ready: &PersistReady,
    cfg: &SaveConfig,
) -> Result<u64, String> {
    let owner = cfg.saver.owner(ready, state.owner(), &cfg.known, health)?;
    let value = state.get();
    // It is the value of this owner only if that is still there.
    if state.owner() != Some(owner) {
        return Err(cfg.saver.owner_gone());
    }
    let value = value.map_err(|e| format!("the state could not be read: {e}"))?;
    let envelope = encode_versioned(&value.ok_or("the state has no value yet")?);
    if stored.from != Some(owner) {
        *stored = Stored {
            from: Some(owner),
            envelope: cfg.known.lock().start()?.clone(),
        };
    }
    let seq = health.last_synced_seq;
    let written = if stored.envelope.as_ref() == Some(&envelope) {
        // It may have been written and not made durable.
        Ok(if health.dirty { seq + 1 } else { seq })
    } else {
        // Whether a write that fails has arrived is not known, so the next one is not spared.
        stored.envelope = None;
        *cfg.known.lock().start()? = None;
        put(cfg.put, &cfg.key, envelope.clone()).await.map(|()| {
            stored.envelope = Some(envelope);
            seq + 1
        })
    };
    cfg.saver.end(health, written).await
}

async fn on_save<S: StateKind + Codec>(
    _: Batch<SaveNow>,
    health: &mut PersistHealth,
    mut stored: Local<Stored>,
    state: Read<S>,
    ready: Dep<PersistReady>,
    cfg: Config<Arc<SaveConfig>>,
) {
    let _ = save(health, &mut stored, state, ready.value(), &cfg).await;
}

async fn on_flush<S: StateKind + Codec>(
    _: In<PersistFlush>,
    health: &mut PersistHealth,
    mut stored: Local<Stored>,
    state: Read<S>,
    ready: Dep<PersistReady>,
    cfg: Config<Arc<SaveConfig>>,
) -> Reply<Result<u64, String>> {
    Reply(save(health, &mut stored, state, ready.value(), &cfg).await)
}

fn on_change<S: StateKind + Codec>(_: Watch<S>, _: Watch<PersistReady>, save: To<SaveNow>) {
    // If the queue is full, an attempt that will see this change is on its way already.
    let _ = save.try_send(SaveNow);
}

impl<S, M, F> Plugin for PersistPlugin<S, M, F>
where
    S: StateKind + Codec,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(S) -> M + Send + Sync + 'static,
{
    type Face = PersistFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
        let state = self.state;
        check_owned(S::NAME, state.owner().is_some())?;
        let known = Known::new();
        let slots = Slots::new::<S, _>(&key, s, known.clone());
        let save = Arc::new(SaveConfig {
            key: self.key.clone(),
            put: self.put,
            saver: Saver {
                save: slots.save,
                restore: slots.restore,
                sync: self.options.sync,
                retry_after: self.options.retry_after,
            },
            known: known.clone(),
        });
        let restore = Arc::new(Restore {
            owner: Box::new(move || state.owner()),
            options: self.options,
            known,
            save: slots.save,
        });
        let read = RestoreConfig {
            key: self.key,
            message: self.message,
            restore: restore.clone(),
        };
        s.group(slots.ready)
            .declare_send_target(&slots.save)
            .on_with(
                slots.restore,
                on_restore_now::<S, Found>,
                (slots.read, slots.restore, restore),
            )
            .on_with(slots.read, on_read_stored::<S, M, F>, (self.get, self.apply, read));
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        s.actor(super::on_owner, (state, slots.save));
        s.actor(on_change::<S>, (state, slots.face.ready, slots.save));
        s.group(slots.health)
            .local_default::<Stored>()
            .declare_send_target(&slots.save)
            .declare_send_target(&slots.restore)
            .on_with(slots.save, on_save::<S>, (state, slots.face.ready, save.clone()))
            .on_with(slots.face.flush, on_flush::<S>, (state, slots.face.ready, save));
        slots.begin();
        Ok(slots.face)
    }
}
