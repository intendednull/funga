//! Saving what changes in a family.
//!
//! After a restore all members are compared once with what is stored: what differs is written, and what is stored and no member is deleted.
//! That begins only when the owner has answered that it has taken what was stored, since before that a member can be missing because it is
//! still to come. What is missing after that was removed, also if no change tells it, because the owner put it in and took it out at once.
//!
//! From then on the changes are written one by one. The family numbers them and remembers the last few thousand. If there were more since
//! the last attempt, all members are compared again.

use super::{Known, PersistFlush, PersistHealth, PersistReady, SaveNow, Saver, put};
use crate::envelope::{StoreError, encode_versioned};
use crate::hex;
use crate::messages::{Delete, KeyQuery, List, StoreApi};
use funga_stroma::{
    Batch, CallError, Codec, Config, Dep, FamilyRead, In, KeyType, Local, OwnerId, Reply, StateKind, To, Watch,
    WatchFamily,
};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::Hasher;
use std::sync::Arc;

/// What a family's state has to be.
pub(super) trait Member: StateKind<Key: Ord> + Codec {}
impl<S: StateKind<Key: Ord> + Codec> Member for S {}

/// How the key of a member is written: its version, then the key's bytes in hexadecimal, which keep their order.
const KEY_FORMAT: &str = "k1:";

/// The key under which the store has the member `key` of a family that is saved under `prefix`.
pub fn family_key<S: StateKind>(prefix: &str, key: &S::Key) -> String {
    format!("{prefix}{KEY_FORMAT}{}", hex::encode(&key.encode_key()))
}

/// The member that is stored under `key`.
pub fn member_key<S: StateKind>(prefix: &str, key: &str) -> Result<S::Key, StoreError> {
    let undecodable = |detail: String| StoreError::Undecodable {
        key: key.to_owned(),
        kind: S::NAME.to_owned(),
        detail,
    };
    let member = key.strip_prefix(prefix).unwrap_or(key);
    let Some(member) = member.strip_prefix(KEY_FORMAT) else {
        return Err(undecodable(format!(
            "its key is not `{prefix}{KEY_FORMAT}` and a member's key; what is stored under `{prefix}` must belong to this family alone"
        )));
    };
    let bytes = hex::decode(member).ok_or_else(|| undecodable("the member's key is no hexadecimal number".into()))?;
    S::Key::decode_key(&bytes).map_err(|e| undecodable(format!("the member's key can't be read: {}", e.0)))
}

pub(super) fn fingerprint(envelope: &[u8]) -> u64 {
    let mut h = std::hash::DefaultHasher::new();
    h.write(envelope);
    h.finish()
}

/// What the store may have, by its keys, with a fingerprint where it is known what that is.
pub(super) type Written = BTreeMap<String, Option<u64>>;

/// Where saving begins.
#[derive(Default)]
pub(super) struct Start {
    /// The last change when the owner had taken what is stored. The comparison comes later, so it has seen all changes up to this one.
    pub after: u64,
    /// What the store has, until all members were compared with it once. Before a key is written its fingerprint goes, since then the
    /// store may have something else.
    pub stored: Option<Written>,
}

/// The last change that was written, and which owner made it.
#[derive(Default)]
pub(super) struct Cursor(Option<(OwnerId, u64)>);

pub(super) struct FamilySaver {
    pub prefix: String,
    pub page: u32,
    pub store: StoreApi,
    pub saver: Saver,
    pub known: Known<Start>,
}

pub(super) fn on_change<S: Member>(_: WatchFamily<S>, _: Watch<PersistReady>, save: To<SaveNow>) {
    // If the queue is full, an attempt that will see this change is on its way already.
    let _ = save.try_send(SaveNow);
}

pub(super) async fn on_save<S: Member>(
    _: Batch<SaveNow>,
    health: &mut PersistHealth,
    mut cursor: Local<Cursor>,
    family: FamilyRead<S>,
    ready: Dep<PersistReady>,
    cfg: Config<Arc<FamilySaver>>,
) {
    let _ = cfg.save(family, ready.value(), health, &mut cursor).await;
}

pub(super) async fn on_flush<S: Member>(
    _: In<PersistFlush>,
    health: &mut PersistHealth,
    mut cursor: Local<Cursor>,
    family: FamilyRead<S>,
    ready: Dep<PersistReady>,
    cfg: Config<Arc<FamilySaver>>,
) -> Reply<Result<u64, String>> {
    Reply(cfg.save(family, ready.value(), health, &mut cursor).await)
}

fn unread(e: CallError) -> String {
    format!("the family could not be read: {e}")
}

/// All members at one moment, by their keys in the store.
struct Snapshot {
    seq: u64,
    members: BTreeMap<String, Vec<u8>>,
}

impl FamilySaver {
    async fn save<S: Member>(
        &self,
        family: FamilyRead<S>,
        ready: &PersistReady,
        health: &mut PersistHealth,
        cursor: &mut Cursor,
    ) -> Result<u64, String> {
        let owner = self.saver.owner(ready, family.owner(), &self.known, health)?;
        let written = self.write_changes(family, owner, cursor).await;
        if written.is_err() && family.owner() != Some(owner) {
            return Err(self.saver.owner_gone());
        }
        self.saver.end(health, written).await
    }

    /// Said after everything read from the family and before anything is made of it. The members go with their owner, and that must not
    /// be taken for their removal; it is seen here, because the owner is no longer one from the moment on in which it begins to end.
    fn still<S: Member>(family: FamilyRead<S>, owner: OwnerId) -> Result<(), String> {
        match family.owner() == Some(owner) {
            true => Ok(()),
            false => Err("the owner of the family has gone".into()),
        }
    }

    /// Writes all changes up to now, and answers with the number of the last one.
    async fn write_changes<S: Member>(
        &self,
        family: FamilyRead<S>,
        owner: OwnerId,
        cursor: &mut Cursor,
    ) -> Result<u64, String> {
        let page = self.page as usize;
        let mut seq = match cursor.0 {
            Some((of, seq)) if of == owner => seq,
            _ => {
                // Taken before the comparison, which has then seen all changes up to it.
                let after = self.known.lock().start()?.after;
                self.compare(family, owner).await?;
                after
            }
        };
        loop {
            cursor.0 = Some((owner, seq));
            // By the numbers alone it is known whether there is more: several changes of one member come as one.
            if family.try_change_seq().await.map_err(unread)? <= seq {
                break;
            }
            let (last, too_many, changes) = family.changes_since(seq, page).await.map_err(unread)?;
            Self::still(family, owner)?;
            if too_many {
                seq = self.reconcile(family, owner).await?;
                continue;
            }
            for (key, member) in changes {
                let key = family_key::<S>(&self.prefix, &key);
                match member {
                    Some(value) => self.put(key, encode_versioned(&value)).await?,
                    None => self.delete(key).await?,
                }
            }
            seq = last;
        }
        // Else this belongs to the next owner already.
        Self::still(family, owner)?;
        self.known.lock().start()?.stored = None;
        Ok(seq)
    }

    /// Makes the store hold just the members, as far as the restore has told what it holds. The family may change meanwhile: what this
    /// does not see is among the later changes, which are written after it.
    async fn compare<S: Member>(&self, family: FamilyRead<S>, owner: OwnerId) -> Result<(), String> {
        let mut gone: BTreeSet<String> = match &self.known.lock().start()?.stored {
            Some(stored) => stored.keys().cloned().collect(),
            None => return Ok(()),
        };
        let size = self.page as usize;
        let mut page = family.try_range_values_limited(.., size).await.map_err(unread)?;
        while let Some(last) = page.last().map(|(key, _)| key.clone()) {
            Self::still(family, owner)?;
            for (key, value) in page {
                let key = family_key::<S>(&self.prefix, &key);
                gone.remove(&key);
                self.put(key, encode_versioned(&value)).await?;
            }
            page = family.try_range_values_after(&last, size).await.map_err(unread)?;
        }
        Self::still(family, owner)?;
        for key in gone {
            self.delete(key).await?;
        }
        Ok(())
    }

    /// Writes one member, unless the store is known to have it like this.
    async fn put(&self, key: String, envelope: Vec<u8>) -> Result<(), String> {
        let new = fingerprint(&envelope);
        if let Some(stored) = &mut self.known.lock().start()?.stored {
            if stored.get(&key) == Some(&Some(new)) {
                return Ok(());
            }
            stored.insert(key.clone(), None);
        }
        put(self.store.put, &key, envelope).await?;
        if let Some(stored) = &mut self.known.lock().start()?.stored {
            stored.insert(key, Some(new));
        }
        Ok(())
    }

    async fn delete(&self, key: String) -> Result<(), String> {
        if let Some(stored) = &mut self.known.lock().start()?.stored {
            stored.insert(key.clone(), None);
        }
        let what = format!("could not delete `{key}`");
        match self.store.delete.ask(Delete { key: key.clone() }).await {
            Ok(Ok(_)) => {
                if let Some(stored) = &mut self.known.lock().start()?.stored {
                    stored.remove(&key);
                }
                Ok(())
            }
            Ok(Err(e)) => Err(format!("{what}: {e}")),
            Err(e) => Err(format!("{what}: {e}")),
        }
    }

    /// Makes the store hold just the members. Nothing is deleted before all of them were read, at one moment, and written.
    async fn reconcile<S: Member>(&self, family: FamilyRead<S>, owner: OwnerId) -> Result<u64, String> {
        let Snapshot { seq, members } = snapshot(family, &self.prefix, self.page as usize, || {}).await?;
        Self::still(family, owner)?;
        let live: BTreeSet<String> = members.keys().cloned().collect();
        for (key, envelope) in members {
            self.put(key, envelope).await?;
        }
        let mut query = KeyQuery::prefix(&self.prefix);
        loop {
            let page = List {
                query: query.clone(),
                limit: self.page,
            };
            let unlisted = |e: String| format!("the stored members could not be listed: {e}");
            let keys = self
                .store
                .list
                .ask(page)
                .await
                .map_err(|e| unlisted(e.to_string()))?
                .map_err(unlisted)?;
            let full = keys.len() >= self.page as usize;
            let last = keys.last().map(|key| query.after(key));
            for key in keys.into_iter().filter(|key| !live.contains(key)) {
                self.delete(key).await?;
            }
            match last {
                Some(next) if full => query = next,
                _ => return Ok(seq),
            }
        }
    }
}

/// Reads all members, page by page, and fails if the family changed meanwhile. Counting them would not tell: one may have gone and
/// another come, and the new one would then be taken for one that is stored and gone.
async fn snapshot<S: Member>(
    family: FamilyRead<S>,
    prefix: &str,
    size: usize,
    mut after_page: impl FnMut(),
) -> Result<Snapshot, String> {
    let seq = family.try_change_seq().await.map_err(unread)?;
    let expected = family.try_len().await.map_err(unread)?;
    let mut members = BTreeMap::new();
    let mut page = family.try_range_values_limited(.., size).await.map_err(unread)?;
    while let Some(last) = page.last().map(|(key, _)| key.clone()) {
        for (key, value) in page {
            members.insert(family_key::<S>(prefix, &key), encode_versioned(&value));
        }
        after_page();
        page = family.try_range_values_after(&last, size).await.map_err(unread)?;
    }
    if family.try_change_seq().await.map_err(unread)? != seq {
        return Err("the family changed while all of it was read".into());
    }
    if members.len() != expected {
        return Err(format!("only {} of {expected} members could be read", members.len()));
    }
    Ok(Snapshot { seq, members })
}

#[cfg(test)]
mod tests {
    use super::*;
    use funga_stroma::{FamilySlot, Key, Message, Plugin, Runtime, Setup, SetupError, State};

    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "test/Item@1", key = u64)]
    struct Item(String);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "test/SetItem@1", key = (), reply = ())]
    struct SetItem(u64, Option<String>);

    struct Items;
    impl Plugin for Items {
        type Face = (To<SetItem>, FamilyRead<Item>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let items = s.family_slot::<Item>(());
            let set = s.message::<SetItem>(());
            let on_set = |m: In<SetItem>, items: FamilySlot<Item>| -> Result<Reply<()>, CallError> {
                let SetItem(key, text) = m.into_inner();
                match text {
                    Some(text) => items.put(key, Item(text))?,
                    None => items.remove(key).map(|_| ())?,
                }
                Ok(Reply(()))
            };
            s.actor(on_set, (set, items));
            Ok((set, items.read_only()))
        }
    }

    /// One member goes and another comes between two pages, so their number stays the same. The new one was not seen, and would be
    /// deleted from the store as one that is gone.
    #[test]
    fn a_snapshot_during_which_one_member_replaced_another_is_refused() {
        let rt = Runtime::stepped(1);
        let (_, (set, items)) = rt.add(Items, ()).unwrap();
        let change = |key, text: Option<&str>| {
            let done = rt.block_on(set.ask(SetItem(key, text.map(str::to_owned))));
            done.unwrap().unwrap();
        };
        for key in 1..=10 {
            change(key * 10, Some("old"));
        }
        // The family is in memory, so this waits for nobody, and between two steps the runtime is free to make the change.
        fn now<T>(f: impl Future<Output = T>) -> T {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let mut f = std::pin::pin!(f);
            for _ in 0..1_000 {
                if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                    return v;
                }
            }
            panic!("it waits for somebody")
        }
        let mut first = true;
        let torn = now(snapshot(items, "", 3, || {
            if std::mem::take(&mut first) {
                change(10, None);
                change(15, Some("new"));
            }
        }));
        assert_eq!(
            torn.err().as_deref(),
            Some("the family changed while all of it was read")
        );
        let whole = now(snapshot(items, "", 3, || {})).ok().unwrap().members;
        let keys = whole.keys().map(|k| member_key::<Item>("", k).unwrap());
        assert_eq!(keys.collect::<Vec<_>>(), [15, 20, 30, 40, 50, 60, 70, 80, 90, 100]);
    }
}
