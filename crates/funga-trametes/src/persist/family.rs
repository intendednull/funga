//! All members of a family.

use super::family_save::{self, Cursor, FamilySaver, Member, Start, Written, on_change, on_flush, on_save};
use super::{
    Known, Options, PersistFace, PersistReady, ReadStored, Restore, RestoreAnswer, Saver, Slots, check_owned, give,
    on_restore_now,
};
use crate::envelope::{StoreError, encode_versioned};
use crate::messages::{KeyQuery, Scan, StoreApi, StoreSync};
use funga_stroma::{Codec, Config, FamilyRead, In, Key, Plugin, RequestKind, Setup, SetupError, StateKind, To};
use std::sync::Arc;
use std::time::Duration;

/// Brings the members of a family back at the start, and saves each one that changes and forgets each one that is removed.
///
/// The family has one writer, its owner. So what was stored goes to the owner as one message, which `message` makes and `apply`
/// takes, and the owner answers with a [`RestoreAnswer`] when all of them are members. Until [`PersistFace::ready`] says that it is
/// restored, the family may be empty although something is stored.
///
/// Whatever is no member after that answer was removed by the owner, and is deleted. So an owner that can't take one of them has to
/// refuse, and must not answer while it still puts them in.
///
/// If one member can't be read or the owner refuses them, nothing is written over them: `ready` says why, and a WebAssembly module
/// stops as failed (see [`Self::without_halt`]).
///
/// The members go with their owner, which is no change: they stay stored, and the next owner of that name is given them. What this
/// one changed at the very end may not have been saved; ask [`PersistFace::flush`] before you remove it. Ask it too if an answer has
/// to wait until its change is saved, since a crash can lose the last ones.
pub struct PersistFamilyPlugin<S: StateKind, M: RequestKind, F> {
    family: FamilyRead<S>,
    prefix: String,
    store: StoreApi,
    apply: To<M>,
    message: F,
    page: u32,
    options: Options<S>,
}

impl<S: StateKind + Codec, M: RequestKind, F: Fn(Vec<(S::Key, S)>) -> M> PersistFamilyPlugin<S, M, F> {
    /// The members are stored under `prefix` and their key. All that the store has under `prefix` belongs to this family.
    pub fn new(family: FamilyRead<S>, prefix: impl Into<String>, store: StoreApi, apply: To<M>, message: F) -> Self {
        Self {
            family,
            prefix: prefix.into(),
            store,
            apply,
            message,
            page: 512,
            options: Options::new(),
        }
    }

    /// Reads a member of an older version: `upgrade` gets its key in the store, the version found, and the bytes with their
    /// envelope, for [`crate::decode_tagged`]. Without this another version makes the restore fail. A member is stored in the current
    /// version when it changes next, so an upgrade must go on reading every version that was ever saved.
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

    /// How many members it reads at a time, instead of 512: fewer if they are large.
    pub fn with_page_size(mut self, members: u32) -> Self {
        self.page = members.max(1);
        self
    }
}

struct RestoreConfig<S, F> {
    prefix: String,
    page: u32,
    message: F,
    restore: Arc<Restore<S, Start>>,
}

/// Every stored member, with a fingerprint of the envelope that its value has now.
async fn read_all<S: Member, F>(
    scan: To<Scan>,
    cfg: &RestoreConfig<S, F>,
) -> Result<(Vec<(S::Key, S)>, Written), StoreError> {
    let (mut members, mut known) = (Vec::new(), Written::new());
    let mut query = KeyQuery::prefix(&cfg.prefix);
    loop {
        let page = Scan {
            query: query.clone(),
            limit: cfg.page,
        };
        let page = scan.ask(page).await?.map_err(StoreError::Backend)?;
        let full = page.len() >= cfg.page as usize;
        let last = page.last().map(|(key, _)| query.after(key));
        for (key, bytes) in page {
            let member = family_save::member_key::<S>(&cfg.prefix, &key)?;
            let value = cfg.restore.options.decode(&key, &bytes)?;
            known.insert(key, Some(family_save::fingerprint(&encode_versioned(&value))));
            members.push((member, value));
        }
        match last {
            Some(next) if full => query = next,
            _ => return Ok((members, known)),
        }
    }
}

async fn on_read_stored<S, M, F>(
    _: In<ReadStored>,
    ready: &mut PersistReady,
    family: FamilyRead<S>,
    scan: To<Scan>,
    apply: To<M>,
    cfg: Config<RestoreConfig<S, F>>,
) where
    S: Member,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(Vec<(S::Key, S)>) -> M + Send + Sync + 'static,
{
    let restore = |still_there: bool| {
        let cfg = &cfg;
        async move {
            let (members, stored) = read_all(scan, cfg).await?;
            let anything = !members.is_empty();
            if anything && !still_there {
                give(apply, (cfg.message)(members)).await?;
            }
            let after = family.try_change_seq().await?;
            Ok((
                anything,
                Start {
                    after,
                    stored: Some(stored),
                },
            ))
        }
    };
    cfg.restore.run(ready, restore).await;
}

impl<S, M, F> Plugin for PersistFamilyPlugin<S, M, F>
where
    S: StateKind<Key: Ord> + Codec,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(Vec<(S::Key, S)>) -> M + Send + Sync + 'static,
{
    type Face = PersistFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
        let family = self.family;
        check_owned(S::NAME, family.owner().is_some())?;
        let slots = Slots::new::<S>(&key, s);
        let known = Known::new();
        let save = Arc::new(FamilySaver {
            prefix: self.prefix.clone(),
            page: self.page,
            store: self.store,
            saver: Saver {
                save: slots.save,
                restore: slots.restore,
                sync: self.options.sync,
                retry_after: self.options.retry_after,
            },
            known: known.clone(),
        });
        let restore = Arc::new(Restore {
            owner: Box::new(move || family.owner()),
            options: self.options,
            known,
            save: slots.save,
        });
        let read = RestoreConfig {
            prefix: self.prefix,
            page: self.page,
            message: self.message,
            restore: restore.clone(),
        };
        let wiring = (family, self.store.scan, self.apply, read);
        s.group(slots.ready)
            .declare_send_target(&slots.save)
            .on_with(slots.restore, on_restore_now::<S, Start>, (slots.read, restore))
            .on_with(slots.read, on_read_stored::<S, M, F>, wiring);
        s.actor(on_change::<S>, (family, slots.face.ready, slots.save));
        s.group(slots.health)
            .local_default::<Cursor>()
            .declare_send_target(&slots.save)
            .declare_send_target(&slots.restore)
            .on_with(slots.save, on_save::<S>, (family, slots.face.ready, save.clone()))
            .on_with(slots.face.flush, on_flush::<S>, (family, slots.face.ready, save));
        slots.begin();
        Ok(slots.face)
    }
}
