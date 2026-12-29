//! All members of a family.

use super::family_save::{self, Cursor, FamilySaver, Member, Start, Written, on_change, on_flush, on_save};
use super::{
    Known, Options, PersistFace, PersistReady, ReadStored, Restore, RestoreAnswer, Saver, Slots, check_owned, give,
    largest, on_restore_now,
};
use crate::envelope::{StoreError, encode_versioned};
use crate::messages::{KeyQuery, Scan, StoreApi, StoreSync};
use funga_stroma::{
    Codec, Config, FamilyRead, In, Key, OwnerId, Plugin, RequestKind, Setup, SetupError, StateKind, To,
};
use std::sync::Arc;
use std::time::Duration;

/// Some of the members that were stored, for the owner of the family, who adds them to those that it has.
///
/// All members come once, in as many portions as they need to fit into messages. A restore that is tried again, or for the next owner,
/// begins anew with the first.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct Portion<K, V> {
    pub members: Vec<(K, V)>,
    /// Nothing came before this. An owner with members of its own can remove them now, and only now: later that would remove what came
    /// with the portions before.
    pub first: bool,
    /// Nothing comes after this. What is no member when it was taken is deleted from the store.
    pub last: bool,
}

/// Brings the members of a family back at the start, and saves each one that changes and forgets each one that is removed.
///
/// The family has one writer, its owner. So what was stored goes to the owner in messages, one after the other: each has a [`Portion`] of
/// the members, `message` makes it and `apply` takes it, and the owner answers with a [`RestoreAnswer`] when all that were in it are
/// members. A small family is a single portion. Until [`PersistFace::ready`] says that it is restored, not all are there.
///
/// ```
/// use funga_stroma::{CallError, FamilySlot, In, Key, Message, Plugin, Reply, Setup, SetupError, State};
/// use funga_trametes::{PersistFace, PersistFamilyPlugin, Portion, StoreApi};
///
/// #[derive(Debug, Clone, PartialEq, State)]
/// #[state(name = "notes/Note@1", key = u64)]
/// struct Note(String);
///
/// #[derive(Debug, Clone, Message)]
/// #[message(name = "notes/Edit@1", key = (), reply = ())]
/// enum Edit {
///     Write(u64, String),
///     Restore(Portion<u64, Note>),
/// }
///
/// fn on_edit(m: In<Edit>, notes: FamilySlot<Note>) -> Result<Reply<()>, CallError> {
///     match m.into_inner() {
///         Edit::Write(key, text) => notes.put(key, Note(text))?,
///         Edit::Restore(portion) => {
///             // What was there before goes only with the first one. The others are added to it.
///             if portion.first {
///                 notes.remove(0)?;
///             }
///             for (key, note) in portion.members {
///                 notes.put(key, note)?;
///             }
///         }
///     }
///     Ok(Reply(()))
/// }
///
/// struct Notes(StoreApi);
///
/// impl Plugin for Notes {
///     type Face = PersistFace;
///
///     fn build(self, _key: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
///         let notes = s.family_slot::<Note>(());
///         // For somebody who has none yet.
///         notes.put(0, Note("Welcome".into())).map_err(|e| SetupError::new("Note", e.to_string(), ""))?;
///         let edit = s.message::<Edit>(());
///         s.actor(on_edit, (edit, notes));
///         let saved = PersistFamilyPlugin::new(notes.read_only(), "notes/", self.0, edit, Edit::Restore);
///         s.add(saved, "saved")
///     }
/// }
/// ```
///
/// A module that saves a family needs memory for all of it several times over while it is restored: about 50 MiB for 12 MiB. If it has
/// less, it fails.
///
/// Whatever is no member after the last answer was removed by the owner, and is deleted. So an owner that can't take one of them has to
/// refuse, and must not answer while it still puts them in. It keeps what it took until all is restored, and tidies up after that: if all
/// that is left of the earlier portions goes when the last one is taken, this is taken for the mistake of an owner that puts each portion
/// in place of the others. Then the restore fails and nothing is deleted.
///
/// If one member can't be read or the owner refuses them, nothing is written over them: `ready` says why, and a WebAssembly module
/// stops as failed (see [`Self::without_halt`]).
///
/// A store takes values of at most [`MAX_VALUE_BYTES`](crate::MAX_VALUE_BYTES), with an envelope of 22 bytes and the name of the kind. A
/// member that is larger holds up the saving of all later changes until it is smaller or removed, and [`PersistFace::health`] says so.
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

impl<S: StateKind + Codec, M: RequestKind, F: Fn(Portion<S::Key, S>) -> M> PersistFamilyPlugin<S, M, F> {
    /// `message` makes a message out of a portion of the members. They are stored under `prefix` and their key. All that the store has
    /// under `prefix` belongs to this family.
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

/// Every stored member with about its size in a message, and a fingerprint of the envelope that its value has now.
async fn read_all<S: Member, F>(
    scan: To<Scan>,
    cfg: &RestoreConfig<S, F>,
) -> Result<(Vec<(usize, (S::Key, S))>, Written), StoreError> {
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
            let envelope = encode_versioned(&value);
            // More than it needs: the envelope holds the value, and the key there is written in hexadecimal.
            members.push((key.len() + envelope.len() + 16, (member, value)));
            known.insert(key, Some(family_save::fingerprint(&envelope)));
        }
        match last {
            Some(next) if full => query = next,
            _ => return Ok((members, known)),
        }
    }
}

/// `members` in as few portions as go into messages of `largest` bytes. A member that is too large by itself gets one of its own, whose
/// refusal then tells it.
fn portions<T>(members: Vec<(usize, T)>, largest: usize) -> Vec<Vec<T>> {
    // Some room for what the owner's message has beside the members.
    let room = largest - largest / 8;
    let (mut portions, mut used) = (Vec::new(), room);
    for (size, member) in members {
        used += size;
        match portions.last_mut() {
            Some(last) if used <= room => Vec::push(last, member),
            _ => {
                portions.push(vec![member]);
                used = size;
            }
        }
    }
    portions
}

/// Whether one of `keys` is a member. One that can't be read is.
async fn any_left<S: Member>(family: FamilyRead<S>, keys: &[S::Key]) -> bool {
    // Usually the first look finds one.
    for key in keys.iter().rev() {
        if !matches!(family.try_get(key.clone()).await, Ok(None)) {
            return true;
        }
    }
    false
}

/// Gives `owner` all `members`, and fails if another one has come, or if it does with them what only a mistake does.
async fn give_all<S, M>(
    family: FamilyRead<S>,
    owner: OwnerId,
    apply: To<M>,
    message: impl Fn(Portion<S::Key, S>) -> M,
    members: Vec<(usize, (S::Key, S))>,
) -> Result<(), super::RestoreError>
where
    S: Member,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
{
    let portions = portions(members, largest(apply));
    let count = portions.len();
    let mut earlier: Vec<S::Key> = Vec::new();
    for (n, members) in portions.into_iter().enumerate() {
        let (first, last) = (n == 0, n + 1 == count);
        let had_some = last && any_left(family, &earlier).await;
        if family.owner() != Some(owner) {
            // The next one begins with the first portion.
            return Err(StoreError::Backend("the owner of the family has gone".into()).into());
        }
        if !last {
            earlier.extend(members.iter().map(|(key, _)| key.clone()));
        }
        give(apply, message(Portion { members, first, last })).await?;
        if had_some && !any_left(family, &earlier).await {
            return Err(StoreError::Backend(
                "with the last portion of what was stored the owner removed all that was left of the earlier ones: it has to add each \
                 portion to them, and to clear what it had before only if `Portion::first` is set"
                    .into(),
            ).into());
        }
    }
    Ok(())
}

async fn on_read_stored<S, M, F>(
    step: In<ReadStored>,
    ready: &mut PersistReady,
    family: FamilyRead<S>,
    scan: To<Scan>,
    apply: To<M>,
    cfg: Config<RestoreConfig<S, F>>,
) where
    S: Member,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(Portion<S::Key, S>) -> M + Send + Sync + 'static,
{
    let restore = |owner: OwnerId, still_there: bool| {
        let cfg = &cfg;
        async move {
            let (members, stored) = read_all(scan, cfg).await?;
            let anything = !members.is_empty();
            if !still_there {
                give_all(family, owner, apply, &cfg.message, members).await?;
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
    cfg.restore.run(step.into_inner(), ready, restore).await;
}

impl<S, M, F> Plugin for PersistFamilyPlugin<S, M, F>
where
    S: StateKind<Key: Ord> + Codec,
    M: RequestKind + Codec,
    M::Reply: RestoreAnswer,
    F: Fn(Portion<S::Key, S>) -> M + Send + Sync + 'static,
{
    type Face = PersistFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<PersistFace, SetupError> {
        let family = self.family;
        check_owned(S::NAME, family.owner().is_some())?;
        let known = Known::new();
        let slots = Slots::new::<S, _>(&key, s, known.clone());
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
            .on_with(
                slots.restore,
                on_restore_now::<S, Start>,
                (slots.read, slots.restore, restore),
            )
            .on_with(slots.read, on_read_stored::<S, M, F>, wiring);
        #[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
        s.actor(super::on_owner, (family, slots.save));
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
