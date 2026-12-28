//! What a bounded window over a family holds, and which keys can change that: one place for native windows and those of
//! modules.
use crate::system::KeyRangeInterest;
use std::collections::BTreeMap;
use std::ops::Bound;

/// A range of encoded keys (their order is the order of the keys).
pub type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);
pub const ALL_KEYS: KeyRange = (Bound::Unbounded, Bound::Unbounded);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowAt {
    Head,
    Tail,
    /// Up to `before` rows before the anchor, the anchor's own if there is one, and up to `after` behind it.
    Around {
        anchor: Vec<u8>,
        before: usize,
        after: usize,
    },
}

/// At most `limit` rows of those in `range`: rows outside it are never held, and never matter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowCut {
    pub at: WindowAt,
    pub limit: usize,
    pub range: KeyRange,
}

impl WindowCut {
    /// The part of the range before `anchor`.
    pub fn before(&self, anchor: &[u8]) -> KeyRange {
        (
            self.range.0.clone(),
            lower_end(self.range.1.clone(), Bound::Excluded(anchor.to_vec())),
        )
    }

    /// The part of the range from `anchor` on.
    pub fn from(&self, anchor: &[u8]) -> KeyRange {
        (
            higher_start(self.range.0.clone(), Bound::Included(anchor.to_vec())),
            self.range.1.clone(),
        )
    }

    /// The rows, in the order of their keys, and the keys whose change can change them. `read` gives a row's value, or `None` for
    /// a row that is not to be held (no value yet, not granted). Looks at the rows it returns and at those that `read` leaves out.
    pub fn select<V, T>(
        &self,
        family: &BTreeMap<Vec<u8>, V>,
        mut read: impl FnMut(&[u8], &V) -> Option<T>,
    ) -> (Vec<(Vec<u8>, T)>, KeyRangeInterest) {
        if self.limit == 0 {
            return (Vec::new(), KeyRangeInterest::Empty);
        }
        let mut take = |rows: &mut dyn Iterator<Item = (&Vec<u8>, &V)>, n: usize| -> Vec<(Vec<u8>, T)> {
            rows.filter_map(|(kb, v)| Some((kb.clone(), read(kb, v)?)))
                .take(n)
                .collect()
        };
        let edge = |row: Option<&(Vec<u8>, T)>| row.map(|(kb, _)| Bound::Included(kb.clone()));
        let (lo, hi) = self.range.clone();
        match &self.at {
            // A full window is not changed by what lies beyond its last row.
            WindowAt::Head => {
                let rows = take(&mut keys_in(family, &self.range), self.limit);
                let full = (rows.len() >= self.limit).then(|| edge(rows.last())).flatten();
                (rows, KeyRangeInterest::from_bounds(lo, full.unwrap_or(hi)))
            }
            WindowAt::Tail => {
                let mut rows = take(&mut keys_in(family, &self.range).rev(), self.limit);
                rows.reverse();
                let full = (rows.len() >= self.limit).then(|| edge(rows.first())).flatten();
                (rows, KeyRangeInterest::from_bounds(full.unwrap_or(lo), hi))
            }
            WindowAt::Around { anchor, before, after } => {
                let mut rows = take(&mut keys_in(family, &self.before(anchor)).rev(), *before);
                rows.reverse();
                let start = if *before == 0 {
                    self.from(anchor).0
                } else {
                    (rows.len() >= *before)
                        .then(|| edge(rows.first()))
                        .flatten()
                        .unwrap_or(lo)
                };
                rows.truncate(self.limit);
                let room = self.limit.saturating_sub(rows.len());
                if room == 0 {
                    return (rows, KeyRangeInterest::from_bounds(start, self.before(anchor).1));
                }
                // The anchor's own row comes on top of `after`, if there is one.
                let at_anchor = (Bound::Included(anchor.clone()), Bound::Included(anchor.clone()));
                let from = self.from(anchor);
                let own = if in_range(anchor, &from) {
                    take(&mut keys_in(family, &at_anchor), 1)
                } else {
                    Vec::new()
                };
                let want = after.saturating_add(own.len()).min(room);
                let behind = (higher_start(from.0, Bound::Excluded(anchor.clone())), from.1);
                let mut post = own;
                let rest = want.saturating_sub(post.len());
                post.extend(take(&mut keys_in(family, &behind), rest));
                // Nothing wanted behind it: still, the anchor's own row may come.
                let end = if post.len() < want {
                    hi
                } else {
                    edge(post.last()).unwrap_or_else(|| lower_end(hi, Bound::Included(anchor.clone())))
                };
                rows.extend(post);
                (rows, KeyRangeInterest::from_bounds(start, end))
            }
        }
    }
}

/// No row for a range that is empty or the wrong way round (`BTreeMap::range` panics then).
fn keys_in<'a, V>(
    family: &'a BTreeMap<Vec<u8>, V>,
    range: &KeyRange,
) -> impl DoubleEndedIterator<Item = (&'a Vec<u8>, &'a V)> {
    let turned = crate::system::bounds_inverted(&range.0, &range.1);
    (!turned)
        .then(|| family.range::<Vec<u8>, _>((range.0.as_ref(), range.1.as_ref())))
        .into_iter()
        .flatten()
}

fn in_range(key: &[u8], (lo, hi): &KeyRange) -> bool {
    crate::system::key_in_raw_bounds(key, lo, hi)
}

fn higher_start(a: Bound<Vec<u8>>, b: Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    // At one key, `Excluded` starts later.
    let rank = |x: &Bound<Vec<u8>>| match x {
        Bound::Unbounded => None,
        Bound::Included(k) => Some((k.clone(), false)),
        Bound::Excluded(k) => Some((k.clone(), true)),
    };
    if rank(&a) >= rank(&b) { a } else { b }
}

fn lower_end(a: Bound<Vec<u8>>, b: Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    // At one key, `Excluded` ends sooner; `Unbounded` never does.
    let rank = |x: &Bound<Vec<u8>>| match x {
        Bound::Unbounded => (true, Vec::new(), true),
        Bound::Included(k) => (false, k.clone(), true),
        Bound::Excluded(k) => (false, k.clone(), false),
    };
    if rank(&a) <= rank(&b) { a } else { b }
}
