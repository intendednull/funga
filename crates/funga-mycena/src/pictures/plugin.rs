//! One picture after another is decoded here, beside the host and in steps, so that nobody waits long for it: not the
//! one who draws, and not a `Drop` that is about the picture in hand.

#[cfg(feature = "painter")]
use super::LIMITS;
use super::{MAX_FILE, MAX_WAITING, Outcome, Picture, PictureCmd, PictureOwner, PictureStore};
#[cfg(feature = "painter")]
use funga_mycena_pictures::Decoding;
use funga_stroma::{
    CallError, FamilyRead, FamilySlot, In, Key, Local, Message, Plugin, Setup, SetupError, State, To, WatchFamily,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

/// Pixels of one step: some milliseconds.
const STEP: usize = 1 << 18;
/// All steps of one picture together.
const LONGEST_NS: u64 = 10_000_000_000;
const NEXT: &str = "picture-step";
const RECOVER: &str = "picture-recover";
const RECOVER_DELAY_MS: u64 = 50;

#[cfg(not(feature = "painter"))]
use super::Pixels;

#[cfg(not(feature = "painter"))]
const LIMITS: () = ();

#[cfg(not(feature = "painter"))]
struct Decoding;

#[cfg(not(feature = "painter"))]
impl Decoding {
    fn begin(_: Vec<u8>, _: (), _: u64) -> Result<Self, String> {
        Err("This program was built without pictures".to_owned())
    }
    fn step(&mut self, _: usize) -> Result<Option<Pixels>, String> {
        Ok(None)
    }
}

pub(crate) struct Pictures {
    pub store: PictureStore,
    /// To the host: what it shows under this key is another picture, or none.
    pub changed: To<PictureChanged>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/PictureChanged@1", reply = ())]
pub(crate) struct PictureChanged {
    pub key: String,
    pub size: Option<(u32, u32)>,
}

/// Is this owner still there? Asked with each `Put`, whose owner may have gone while it was on its way, and of all
/// owners when one came or went. The answer is read when it is asked for, so no order of the two can be wrong.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/PictureLook@1", reply = ())]
struct Look(String, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/PictureOwners@1", reply = ())]
enum Owners {
    /// One came or went.
    Changed,
    Gone(String, u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "mycena/PictureStep@1", reply = ())]
struct Step;

/// Authoritative picture bookkeeping kept in host-owned state so crashes and rollbacks never lose
/// pending notices, owner checks, or the set of rows still marked `Decoding`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/PictureDesk@1")]
struct Known {
    /// Keys with a row, and their owners.
    owners: BTreeMap<String, (String, u64)>,
    /// Last admitted Put. Retained across a decoder crash.
    revision: u64,
    /// Keys currently published as `Outcome::Decoding`.
    decoding: BTreeMap<String, u64>,
    /// The last step committed its pixels. Publish the outcome in the next
    /// turn so readers of Ready can always find the committed pixels.
    decoded: Option<String>,
    /// For the host, until it has room.
    tell: Vec<PictureChanged>,
    /// Owners waiting for an existence check.
    look: BTreeSet<String>,
}

#[derive(Default)]
struct Desk {
    waiting: VecDeque<(String, u64, Vec<u8>)>,
    now: Option<Now>,
}

// A step can itself be the recovery timer. Replace the wake on rollback
// so a second failure cannot exhaust the only remaining continuation.
struct StepRetry(Option<To<Step>>);

impl StepRetry {
    fn committed(mut self) {
        self.0 = None;
    }
}

impl Drop for StepRetry {
    fn drop(&mut self) {
        if let Some(step) = self.0.take() {
            log_err(funga_stroma::after(
                RECOVER,
                Duration::from_millis(RECOVER_DELAY_MS),
                step,
                Step,
            ));
        }
    }
}

struct Now {
    key: String,
    decoding: Decoding,
    spent_ns: u64,
}

#[derive(Clone, Copy, funga_stroma::Inputs)]
struct Ways {
    rows: FamilySlot<Picture>,
    look: To<Look>,
    changed: To<PictureChanged>,
    step: To<Step>,
}

impl Plugin for Pictures {
    type Face = (To<PictureCmd>, FamilyRead<Picture>);

    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let known = s.private_state_with(key.child("desk"), Known::default());
        let rows = s.family_slot::<Picture>(key.child("pictures"));
        let owners = s.family::<PictureOwner>();
        let cmd = s.message::<PictureCmd>(());
        let step = s.private_message::<Step>(key.child("step"));
        let look = s.private_message::<Look>(key.child("look"));
        let about = s.private_message::<Owners>(key.child("owners"));
        s.actor(
            |m: In<Look>, owners: FamilyRead<PictureOwner>, about: To<Owners>| async move {
                let Look(owner, revision) = m.into_inner();
                if let Ok(None) = owners.try_get(owner.clone()).await {
                    about.send_or_decline(Owners::Gone(owner, revision))?;
                }
                Ok::<(), funga_stroma::HandlerErr>(())
            },
            (look, owners, about),
        );
        s.actor(
            |_: WatchFamily<PictureOwner>, about: To<Owners>| async move {
                about.send_or_decline(Owners::Changed)?;
                Ok::<(), funga_stroma::HandlerErr>(())
            },
            (owners, about),
        );
        let ways = || WaysWiring {
            rows,
            look,
            changed: self.changed,
            step,
        };
        let (s1, s2, s3) = (self.store.clone(), self.store.clone(), self.store);
        s.group(known)
            .local_default::<Desk>()
            .on_with(
                cmd,
                move |m: In<PictureCmd>, known: &mut Known, mut desk: Local<Desk>, w: Ways| {
                    desk.reconcile_decoding(known, &s1, &w);
                    match m.into_inner() {
                        PictureCmd::Put { owner, key, bytes } => desk.put(owner, key, bytes, known, &s1, &w),
                        PictureCmd::Drop { key } => desk.forget_all(&key, known, &s1, &w),
                    }
                    desk.go_on(known, &w);
                },
                (ways(),),
            )
            .on_with(
                step,
                move |_: In<Step>, known: &mut Known, mut desk: Local<Desk>, w: Ways| {
                    let retry = StepRetry(Some(w.step));
                    log_err(funga_stroma::at_commit(move || retry.committed()));
                    desk.reconcile_decoding(known, &s2, &w);
                    desk.step(known, &s2, &w);
                    desk.go_on(known, &w);
                },
                (ways(),),
            )
            .on_with(
                about,
                move |m: In<Owners>, known: &mut Known, mut desk: Local<Desk>, w: Ways| {
                    desk.reconcile_decoding(known, &s3, &w);
                    match m.into_inner() {
                        Owners::Changed => known.look.extend(known.owners.values().map(|(owner, _)| owner.clone())),
                        Owners::Gone(owner, revision) => {
                            let its: Vec<String> = known
                                .owners
                                .iter()
                                .filter(|(_, (o, put))| *o == owner && *put <= revision)
                                .map(|(k, _)| k.clone())
                                .collect();
                            its.iter().for_each(|key| desk.forget_all(key, known, &s3, &w));
                        }
                    }
                    desk.go_on(known, &w);
                },
                (ways(),),
            );
        Ok((cmd, rows.read_only()))
    }
}

impl Desk {
    /// Any row still marked `Decoding` whose bytes/decoder were lost to a crash or rolled-back step
    /// is refused so it never stays `Decoding` forever.
    fn reconcile_decoding(&mut self, known: &mut Known, store: &PictureStore, w: &Ways) {
        if let Some(key) = known.decoded.take() {
            if let Some(pixels) = store.get(&key) {
                let (width, height) = (pixels.width, pixels.height);
                log_err(w.rows.put(key.clone(), Picture(Outcome::Ready { width, height })));
                known.tell.push(PictureChanged {
                    key,
                    size: Some((width, height)),
                });
            } else {
                self.refuse(
                    key,
                    "There are too many pictures open to show this one".to_owned(),
                    known,
                    store,
                    w,
                );
            }
        }
        // A failed Put can leave uncommitted bytes in Local, even for a
        // key already being decoded. Never feed them to a later step.
        self.waiting.retain(|(key, id, _)| known.decoding.get(key) == Some(id));
        let orphaned: Vec<String> = known
            .decoding
            .keys()
            .filter(|key| {
                self.now.as_ref().is_none_or(|n| n.key != **key) && !self.waiting.iter().any(|(k, _, _)| k == *key)
            })
            .cloned()
            .collect();
        for key in orphaned {
            self.refuse(
                key,
                "The picture decoder stopped unexpectedly".to_owned(),
                known,
                store,
                w,
            );
        }
    }

    fn put(&mut self, owner: String, key: String, bytes: Vec<u8>, known: &mut Known, store: &PictureStore, w: &Ways) {
        known.look.insert(owner.clone());
        // The one before is shown until this is ready; what was made of it so far is for nothing.
        self.forget(&key);
        known.revision = known.revision.saturating_add(1);
        known.owners.insert(key.clone(), (owner, known.revision));
        let waiting: usize = self.waiting.iter().map(|(_, _, b)| b.len()).sum();
        if bytes.len() > MAX_FILE {
            return self.refuse(
                key,
                "The file is too large to show as a picture".to_owned(),
                known,
                store,
                w,
            );
        }
        if waiting.saturating_add(bytes.len()) > MAX_WAITING {
            return self.refuse(key, "Too many pictures at once".to_owned(), known, store, w);
        }
        log_err(w.rows.put(key.clone(), Picture(Outcome::Decoding)));
        known.decoding.insert(key.clone(), known.revision);
        self.waiting.push_back((key, known.revision, bytes));
    }

    /// Whatever is being made of it, not what is shown.
    fn forget(&mut self, key: &str) {
        self.waiting.retain(|(k, _, _)| k != key);
        if self.now.as_ref().is_some_and(|n| n.key == key) {
            self.now = None;
        }
    }

    fn forget_all(&mut self, key: &str, known: &mut Known, store: &PictureStore, w: &Ways) {
        self.forget(key);
        known.decoding.remove(key);
        if known.owners.remove(key).is_some() {
            // First what is known of it, so that nobody looks for pixels that are gone.
            log_err(w.rows.remove(key.to_owned()));
            let store_c = store.clone();
            let key_c = key.to_owned();
            log_err(funga_stroma::at_commit(move || store_c.take(&key_c)));
            known.tell.push(PictureChanged {
                key: key.to_owned(),
                size: None,
            });
        }
    }

    fn refuse(&mut self, key: String, why: String, known: &mut Known, store: &PictureStore, w: &Ways) {
        known.decoding.remove(&key);
        log_err(w.rows.put(key.clone(), Picture(Outcome::Refused { why })));
        let store_c = store.clone();
        let key_c = key.clone();
        log_err(funga_stroma::at_commit(move || store_c.take(&key_c)));
        known.tell.push(PictureChanged { key, size: None });
    }

    fn step(&mut self, known: &mut Known, store: &PictureStore, w: &Ways) {
        let begun = funga_stroma::now_ns();
        let mut now = match self.now.take() {
            Some(now) => now,
            None => {
                let Some((key, _, bytes)) = self.waiting.pop_front() else {
                    return;
                };
                match Decoding::begin(bytes, LIMITS, begun.saturating_add(LONGEST_NS)) {
                    Ok(decoding) => Now {
                        key,
                        decoding,
                        spent_ns: 0,
                    },
                    Err(why) => return self.refuse(key, why, known, store, w),
                }
            }
        };
        if !known.owners.contains_key(&now.key) {
            known.decoding.remove(&now.key);
            return;
        }
        match now.decoding.step(STEP) {
            Ok(None) => {
                now.spent_ns = now
                    .spent_ns
                    .saturating_add(funga_stroma::now_ns().saturating_sub(begun));
                if now.spent_ns > LONGEST_NS {
                    return self.refuse(
                        now.key,
                        "The picture takes too long to read".to_owned(),
                        known,
                        store,
                        w,
                    );
                }
                self.now = Some(now);
            }
            Ok(Some(pixels)) => {
                known.decoding.remove(&now.key);
                known.decoded = Some(now.key.clone());
                let store = store.clone();
                log_err(funga_stroma::at_commit(move || {
                    if !store.put(&now.key, pixels) {
                        // Leave no older pixels for this key to be mistaken for success.
                        store.take(&now.key);
                    }
                }));
            }
            Err(why) => self.refuse(now.key, why, known, store, w),
        }
    }

    /// Tell the host, and come back if something is left to do. At rest nothing runs.
    fn go_on(&mut self, known: &mut Known, w: &Ways) {
        let mut sent = 0;
        for one in &known.tell {
            match w.changed.try_send(one.clone()) {
                Err(CallError::Full) => break,
                res => log_err(res),
            }
            sent += 1;
        }
        known.tell.drain(..sent);
        while let Some(owner) = known.look.pop_first() {
            match w.look.try_send(Look(owner.clone(), known.revision)) {
                Err(CallError::Full) => {
                    known.look.insert(owner);
                    break;
                }
                res => log_err(res),
            }
        }
        if self.now.is_some()
            || !self.waiting.is_empty()
            || known.decoded.is_some()
            || !known.decoding.is_empty()
            || !known.tell.is_empty()
            || !known.look.is_empty()
        {
            log_err(funga_stroma::after(NEXT, Duration::from_millis(1), w.step, Step));
            log_err(funga_stroma::after(
                RECOVER,
                Duration::from_millis(RECOVER_DELAY_MS),
                w.step,
                Step,
            ));
        } else {
            let _ = funga_stroma::cancel_timer(RECOVER);
        }
    }
}

fn log_err<E: std::fmt::Display>(r: Result<(), E>) {
    if let Err(e) = r {
        funga_stroma::log(&format!("mycena: pictures: {e}"));
    }
}
