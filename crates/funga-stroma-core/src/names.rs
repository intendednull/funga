//! What has a name, a slot or a family, and by which shape it is in use.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::ops::Deref;
use std::sync::{Arc, Weak};

/// Something with a name whose kind has a shape on the wire.
pub(crate) trait Shaped {
    fn id(&self) -> u64;
    fn kind(&self) -> &Arc<str>;
    /// The namespace, if it is a private one: then nobody outside it can disagree.
    fn private_ns(&self) -> Option<&[u8]>;
    /// The fingerprint of the shape, or 0 while it is not known. Once known it stays.
    fn shape_fp(&self) -> u64;
    fn is_gone(&self) -> bool;
}

/// Members that have to agree on one shape, by the fingerprint they have. They are not held here: whether a
/// family is still needed also goes by how many hold it.
struct Users<T> {
    known: BTreeMap<u64, HashMap<u64, Weak<T>>>,
    /// Had no fingerprint when last looked at.
    unknown: HashMap<u64, Weak<T>>,
}

impl<T> Default for Users<T> {
    fn default() -> Self {
        Self {
            known: BTreeMap::new(),
            unknown: HashMap::new(),
        }
    }
}

impl<T: Shaped> Users<T> {
    fn insert(&mut self, one: &Arc<T>) {
        let members = match one.shape_fp() {
            0 => &mut self.unknown,
            fp => self.known.entry(fp).or_default(),
        };
        members.insert(one.id(), Arc::downgrade(one));
    }

    fn remove(&mut self, one: &T) {
        let fp = one.shape_fp();
        if let Some(members) = self.known.get_mut(&fp) {
            members.remove(&one.id());
            if members.is_empty() {
                self.known.remove(&fp);
            }
        }
        self.unknown.remove(&one.id());
    }

    fn is_empty(&self) -> bool {
        self.known.is_empty() && self.unknown.is_empty()
    }

    fn other_than(&mut self, fp: u64) -> Option<u64> {
        let found: Vec<Arc<T>> = self
            .unknown
            .values()
            .filter_map(Weak::upgrade)
            .filter(|one| one.shape_fp() != 0)
            .collect();
        for one in found {
            self.unknown.remove(&one.id());
            self.insert(&one);
        }
        // All agree but for the moment before a refusal, so there is one entry here, or two.
        self.known
            .iter()
            .filter(|&(&known, _)| known != fp)
            .find(|(_, members)| members.values().filter_map(Weak::upgrade).any(|one| !one.is_gone()))
            .map(|(&known, _)| known)
    }
}

/// The users of one kind: all public ones together, and those of each private namespace by themselves.
struct KindUsers<T> {
    public: Users<T>,
    private: HashMap<Vec<u8>, Users<T>>,
}

/// A map from names to what has them, which also knows by which shape each kind is in use. Reading is as
/// with the map itself.
pub(crate) struct Names<K, T> {
    by_name: HashMap<K, Arc<T>>,
    by_kind: HashMap<Arc<str>, KindUsers<T>>,
}

impl<K, T> Default for Names<K, T> {
    fn default() -> Self {
        Self {
            by_name: HashMap::new(),
            by_kind: HashMap::new(),
        }
    }
}

impl<K, T> Deref for Names<K, T> {
    type Target = HashMap<K, Arc<T>>;
    fn deref(&self) -> &Self::Target {
        &self.by_name
    }
}

impl<K: Eq + Hash, T: Shaped> Names<K, T> {
    pub(crate) fn insert(&mut self, name: K, one: Arc<T>) {
        if let Some(former) = self.by_name.insert(name, one.clone()) {
            self.forget_user(&former);
        }
        let of_kind = self.by_kind.entry(one.kind().clone()).or_insert_with(|| KindUsers {
            public: Users::default(),
            private: HashMap::new(),
        });
        match one.private_ns() {
            None => of_kind.public.insert(&one),
            Some(ns) => of_kind.private.entry(ns.to_vec()).or_default().insert(&one),
        }
    }

    pub(crate) fn remove(&mut self, name: &K) -> Option<Arc<T>> {
        let one = self.by_name.remove(name)?;
        self.forget_user(&one);
        Some(one)
    }

    fn forget_user(&mut self, one: &T) {
        let Some(of_kind) = self.by_kind.get_mut(one.kind()) else {
            return;
        };
        match one.private_ns() {
            None => of_kind.public.remove(one),
            Some(ns) => {
                if let Some(users) = of_kind.private.get_mut(ns) {
                    users.remove(one);
                    if users.is_empty() {
                        of_kind.private.remove(ns);
                    }
                }
            }
        }
        if of_kind.public.is_empty() && of_kind.private.is_empty() {
            self.by_kind.remove(one.kind());
        }
    }

    /// Another fingerprint than `fp` by which `kind` is in use: among the public ones, or in a private
    /// namespace.
    pub(crate) fn other_shape(&mut self, kind: &str, private_ns: Option<&[u8]>, fp: u64) -> Option<u64> {
        let of_kind = self.by_kind.get_mut(kind)?;
        match private_ns {
            None => of_kind.public.other_than(fp),
            Some(ns) => of_kind.private.get_mut(ns)?.other_than(fp),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    thread_local!(static LOOKS: Cell<u64> = const { Cell::new(0) });

    struct One {
        id: u64,
        kind: Arc<str>,
        ns: Option<Vec<u8>>,
        fp: AtomicU64,
        gone: AtomicBool,
    }

    impl Shaped for One {
        fn id(&self) -> u64 {
            self.id
        }
        fn kind(&self) -> &Arc<str> {
            &self.kind
        }
        fn private_ns(&self) -> Option<&[u8]> {
            self.ns.as_deref()
        }
        fn shape_fp(&self) -> u64 {
            LOOKS.with(|l| l.set(l.get() + 1));
            self.fp.load(Ordering::Relaxed)
        }
        fn is_gone(&self) -> bool {
            LOOKS.with(|l| l.set(l.get() + 1));
            self.gone.load(Ordering::Relaxed)
        }
    }

    type Name = (Arc<str>, Option<Vec<u8>>, u64);

    fn one(id: u64, kind: &str, ns: Option<Vec<u8>>, fp: u64) -> Arc<One> {
        Arc::new(One {
            id,
            kind: kind.into(),
            ns,
            fp: AtomicU64::new(fp),
            gone: AtomicBool::new(false),
        })
    }

    /// Every other shape in use, found by going through all names.
    fn all_other_shapes(names: &Names<Name, One>, kind: &str, ns: Option<&[u8]>, fp: u64) -> Vec<u64> {
        let users = names.values().filter(|o| &*o.kind == kind && o.ns.as_deref() == ns);
        let mut fps: Vec<u64> = users.filter(|o| !o.is_gone()).map(|o| o.shape_fp()).collect();
        fps.retain(|&f| f != 0 && f != fp);
        fps
    }

    fn random(state: &mut u64, below: u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state % below
    }

    #[test]
    fn the_shapes_in_use_are_those_that_going_through_all_names_finds() {
        for seed in 1..=60_u64 {
            let mut state = u64::wrapping_mul(seed, 0x9E37_79B9_7F4A_7C15);
            let mut rnd = |below| random(&mut state, below);
            let mut names = Names::<Name, One>::default();
            let mut next_id = 0;
            for _ in 0..600 {
                let kind = ["a/A@1", "b/B@1", "c/C@1"][rnd(3) as usize];
                let ns = [None, None, Some(vec![1]), Some(vec![2])][rnd(4) as usize].clone();
                let name: Name = (kind.into(), ns.clone(), rnd(6));
                match rnd(10) {
                    // Also in the place of one that has the name.
                    0..=3 => {
                        next_id += 1;
                        names.insert(name, one(next_id, kind, ns, rnd(4)));
                    }
                    4..=6 => {
                        let there = names.contains_key(&name);
                        assert_eq!(names.remove(&name).is_some(), there);
                    }
                    7 => {
                        if let Some(o) = names.get(&name) {
                            let _ =
                                o.fp.compare_exchange(0, 1 + rnd(3), Ordering::Relaxed, Ordering::Relaxed);
                        }
                    }
                    8 => {
                        if let Some(o) = names.get(&name) {
                            o.gone.store(true, Ordering::Relaxed);
                        }
                    }
                    _ => {}
                }
                // A look also sorts in who has got a shape since, so not after every step: what comes and goes between two looks counts too.
                if rnd(3) != 0 {
                    continue;
                }
                let fp = 1 + rnd(4);
                for ns in [None, Some(&[1][..]), Some(&[2][..])] {
                    let expected = all_other_shapes(&names, kind, ns, fp);
                    match names.other_shape(kind, ns, fp) {
                        Some(other) => assert!(expected.contains(&other), "seed {seed}: {other} not in {expected:?}"),
                        None => assert!(expected.is_empty(), "seed {seed}: missed {expected:?}"),
                    }
                }
            }
            let all: Vec<Name> = names.keys().cloned().collect();
            for name in &all {
                names.remove(name);
            }
            assert!(names.by_kind.is_empty(), "something is left of what is gone");
        }
    }

    #[test]
    fn a_look_at_the_shapes_costs_the_same_however_many_there_are() {
        let looks_with = |n: u64| {
            let mut names = Names::<Name, One>::default();
            LOOKS.with(|l| l.set(0));
            for id in 0..n {
                assert_eq!(names.other_shape("a/A@1", None, 7), None);
                names.insert(("a/A@1".into(), None, id), one(id, "a/A@1", None, 7));
            }
            for id in 0..n {
                names.remove(&("a/A@1".into(), None, id));
            }
            LOOKS.with(Cell::get)
        };
        let (few, many) = (looks_with(100), looks_with(1000));
        assert!(many <= 10 * few, "{few} looks for 100, {many} for 1000");
    }
}
