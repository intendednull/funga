//! Property test of bounded family windows and wake interests against a reference model that scans
//! every row.
use funga_stroma_core::KeyRangeInterest;
use funga_stroma_core::window::{KeyRange, WindowAt, WindowCut};
use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};

type Family = BTreeMap<Vec<u8>, bool>;

/// A row whose value is `false` is one the reader may not see.
fn model(cut: &WindowCut, family: &Family) -> Vec<Vec<u8>> {
    let mine: Vec<Vec<u8>> = family
        .iter()
        .filter(|(k, seen)| **seen && inside(k, &cut.range))
        .map(|(k, _)| k.clone())
        .collect();
    let last = |rows: &[Vec<u8>], n: usize| rows[rows.len().saturating_sub(n)..].to_vec();
    match &cut.at {
        WindowAt::Head => mine.into_iter().take(cut.limit).collect(),
        WindowAt::Tail => last(&mine, cut.limit),
        WindowAt::Around { anchor, before, after } => {
            let (lower, rest): (Vec<_>, Vec<_>) = mine.into_iter().partition(|k| k < anchor);
            let (own, higher): (Vec<_>, Vec<_>) = rest.into_iter().partition(|k| k == anchor);
            let higher = higher.into_iter().take(*after);
            last(&lower, *before)
                .into_iter()
                .chain(own)
                .chain(higher)
                .take(cut.limit)
                .collect()
        }
    }
}
fn inside(k: &[u8], (lo, hi): &KeyRange) -> bool {
    (match lo {
        Bound::Included(b) => k >= b.as_slice(),
        Bound::Excluded(b) => k > b.as_slice(),
        Bound::Unbounded => true,
    }) && (match hi {
        Bound::Included(b) => k <= b.as_slice(),
        Bound::Excluded(b) => k < b.as_slice(),
        Bound::Unbounded => true,
    })
}
fn wakes(i: &KeyRangeInterest, k: &[u8]) -> bool {
    match i {
        KeyRangeInterest::Empty => false,
        KeyRangeInterest::All => true,
        KeyRangeInterest::Point(p) => p == k,
        KeyRangeInterest::From(lo) => k >= lo.as_slice(),
        KeyRangeInterest::UpTo(hi) => k <= hi.as_slice(),
        KeyRangeInterest::Range { lo, hi } => {
            (lo.as_ref().map(Vec::as_slice), hi.as_ref().map(Vec::as_slice)).contains(k)
        }
    }
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
    fn key(&mut self) -> Vec<u8> {
        vec![self.below(12) as u8]
    }
    fn bound(&mut self) -> Bound<Vec<u8>> {
        match self.below(3) {
            0 => Bound::Unbounded,
            1 => Bound::Included(self.key()),
            _ => Bound::Excluded(self.key()),
        }
    }
    /// Also ranges that end before they begin, anchors outside the range and limits below what `around` asks for.
    fn cut(&mut self) -> WindowCut {
        let at = match self.below(4) {
            0 => WindowAt::Head,
            1 => WindowAt::Tail,
            _ => WindowAt::Around {
                anchor: self.key(),
                before: self.below(4),
                after: self.below(4),
            },
        };
        WindowCut {
            at,
            limit: self.below(8),
            range: (self.bound(), self.bound()),
        }
    }
}

#[test]
fn a_window_holds_what_the_model_holds_and_is_woken_for_nothing_else() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut woken_for_nothing, mut changes) = (0u64, 0u64);
    for _ in 0..20_000 {
        let family: Family = (0..rng.below(10)).map(|_| (rng.key(), rng.below(5) != 0)).collect();
        let cut = rng.cut();
        let mut looked = 0;
        let (rows, interest) = cut.select(&family, |_, seen| {
            looked += 1;
            seen.then_some(())
        });
        let rows: Vec<Vec<u8>> = rows.into_iter().map(|(k, ())| k).collect();
        assert_eq!(rows, model(&cut, &family), "{cut:?} of {family:?}");
        // It costs what it holds, and the rows it may not see on the way.
        let hidden = family.values().filter(|seen| !**seen).count();
        let cut_off = match &cut.at {
            WindowAt::Around { before, .. } => *before,
            _ => 0,
        };
        assert!(
            looked <= rows.len() + hidden + cut_off,
            "{looked} rows looked at: {cut:?} of {family:?}"
        );
        // Any one key that comes, goes or becomes visible.
        for k in (0..12).map(|k| vec![k as u8]) {
            for now in [None, Some(true), Some(false)] {
                let mut next = family.clone();
                match now {
                    None => next.remove(&k),
                    Some(seen) => next.insert(k.clone(), seen),
                };
                let changed = model(&cut, &next) != rows;
                assert!(
                    !changed || wakes(&interest, &k),
                    "missed {k:?}: {interest:?} for {cut:?} of {family:?}"
                );
                changes += u64::from(changed);
                woken_for_nothing += u64::from(!changed && wakes(&interest, &k));
            }
            assert!(
                inside(&k, &cut.range) || !wakes(&interest, &k),
                "a neighbour wakes it: {k:?}, {interest:?}, {cut:?}"
            );
        }
    }
    println!("{changes} changes, {woken_for_nothing} wakes for nothing");
}

#[test]
fn a_full_window_is_woken_only_for_its_part() {
    let family: Family = (0..10u8).map(|k| (vec![k], true)).collect();
    let range = (Bound::Included(vec![2]), Bound::Excluded(vec![8]));
    let interest = |at| {
        WindowCut {
            at,
            limit: 3,
            range: range.clone(),
        }
        .select(&family, |_, _| Some(()))
        .1
    };
    let between = |lo: u8, hi| KeyRangeInterest::Range {
        lo: Bound::Included(vec![lo]),
        hi,
    };
    assert_eq!(interest(WindowAt::Tail), between(5, Bound::Excluded(vec![8])));
    assert_eq!(interest(WindowAt::Head), between(2, Bound::Included(vec![4])));
    let around = |k: u8, before, after| WindowAt::Around {
        anchor: vec![k],
        before,
        after,
    };
    assert_eq!(interest(around(5, 1, 1)), between(4, Bound::Included(vec![6])));
    assert_eq!(interest(around(5, 0, 0)), KeyRangeInterest::Point(vec![5]));
    // The anchor is not there: its own row may still come, the next one does not count.
    let mut without = family.clone();
    without.remove(&vec![5]);
    let cut = WindowCut {
        at: around(5, 0, 0),
        limit: 1,
        range: funga_stroma_core::window::ALL_KEYS,
    };
    assert_eq!(
        cut.select(&without, |_, _| Some(())),
        (vec![], KeyRangeInterest::Point(vec![5]))
    );
}
