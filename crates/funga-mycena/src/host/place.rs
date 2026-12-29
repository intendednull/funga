//! The ids of elements that have none of their own.
//!
//! Hover, press, focus, copied text, drags, selection, scroll positions and transitions all remember an
//! element by its id. One without an id gets one from its [`Place`]: the fragment it is in, the nearest
//! element around it that has an id, and where it is below that. So it keeps its id when something else
//! moves, and when what it belongs to moves as a whole.

use super::SYNTH_ID_PREFIX;
use crate::proto::ViewNode;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Numbers the fragments of a host. One that comes back after it was removed has another number, so
/// nothing that was remembered of the former one can apply to it.
#[derive(Debug, Default)]
pub(super) struct Fragments {
    last: u64,
    shown: BTreeMap<String, u64>,
}

impl Fragments {
    pub(super) fn shown(&mut self, key: &str) {
        if !self.shown.contains_key(key) {
            self.last += 1;
            self.shown.insert(key.to_owned(), self.last);
        }
    }

    /// Take out what `removed` says and return its numbers.
    pub(super) fn remove(&mut self, removed: impl Fn(&str) -> bool) -> BTreeSet<u64> {
        let mut numbers = BTreeSet::new();
        self.shown.retain(|key, number| {
            let goes = removed(key);
            if goes {
                numbers.insert(*number);
            }
            !goes
        });
        numbers
    }

    pub(super) fn place(&self, key: &str) -> Place {
        Place::new(self.shown.get(key).copied().unwrap_or(0))
    }
}

/// Where an element is. What is below an element with an id is placed from there.
///
/// Holds a fingerprint of the way and not the way itself: an id has a greatest length, and cut to that,
/// two long ways could be the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Place {
    fragment: u64,
    // Named elements start here. An overlay has its own set of names.
    origin: u64,
    way: u64,
}

fn mix(way: u64, next: u64) -> u64 {
    let mixed = (way.rotate_left(5) ^ next).wrapping_mul(0x517c_c1b7_2722_0a95);
    mixed ^ (mixed >> 32)
}

fn fingerprint(text: &str) -> u64 {
    let mut print = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        print = (print ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    print
}

impl Place {
    pub(super) fn new(fragment: u64) -> Self {
        Self {
            fragment,
            origin: 1,
            way: 1,
        }
    }

    /// An overlay is laid out separately. Its names are relative to its own place, including
    /// when an element on the page or in another overlay has the same name.
    pub(super) fn overlay(self) -> Self {
        let origin = mix(self.way, fingerprint("overlay content"));
        Self {
            origin,
            way: origin,
            ..self
        }
    }

    /// To a part of the element itself, or to something in it that has a name there.
    pub(super) fn part(self, name: &str) -> Self {
        self.nth(fingerprint(name), 0)
    }

    /// To the `n`th thing of a kind.
    pub(super) fn nth(self, kind: u64, n: u64) -> Self {
        Self {
            way: mix(mix(self.way, kind), n),
            ..self
        }
    }

    /// Give a repeated name or row key its own place, in order of appearance.
    pub(super) fn distinct(self, placed: &mut PlacedIds) -> Self {
        let before = placed.entry(self).or_default();
        let nth = *before;
        *before += 1;
        if nth == 0 {
            self
        } else {
            self.nth(fingerprint("repeat"), nth)
        }
    }

    /// The id of an element here that has none.
    pub(super) fn id(self) -> String {
        format!("{SYNTH_ID_PREFIX}{}:{:016x}", self.fragment, self.way)
    }
}

/// The number of the fragment that an id made by [`Place::id`] belongs to.
pub(super) fn fragment_of_id(id: &str) -> Option<u64> {
    let (_, place) = id.split_once(SYNTH_ID_PREFIX)?;
    place.split_once(':')?.0.parse().ok()
}

/// How often each id has been placed in this layout. More than once is a mistake in the view, but what is
/// below the elements is to be told apart all the same.
pub(super) type PlacedIds = HashMap<Place, u64>;

/// Counts what is among its like in one container. Those with an id do not count: the others keep their
/// places when one of those comes or goes.
#[derive(Default)]
pub(super) struct Siblings([u64; KINDS]);

impl Siblings {
    pub(super) fn place(&mut self, container: Place, node: &ViewNode, placed: &mut PlacedIds) -> Place {
        if let Some(id) = id_to_place_by(node) {
            return place_of_id(container, id, placed);
        }
        let kind = kind(node);
        let mut nth = 0;
        if let Some(count) = self.0.get_mut(kind) {
            nth = *count;
            *count += 1;
        }
        container.nth(kind as u64, nth)
    }
}

pub(super) fn place_of_id(at: Place, id: &str, placed: &mut PlacedIds) -> Place {
    Place { way: at.origin, ..at }.part(id).distinct(placed)
}

/// The id of an element, also if it is one of the wrappers around the thing itself that does not have it.
pub(super) fn own_id(node: &ViewNode) -> Option<&str> {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => style.id.as_deref(),
        ViewNode::Text { id, .. }
        | ViewNode::RichText { id, .. }
        | ViewNode::Icon { id, .. }
        | ViewNode::Circle { id, .. }
        | ViewNode::VirtualList { id, .. }
        | ViewNode::PluginSlot { id, .. }
        | ViewNode::Image { id, .. } => id.as_deref(),
        ViewNode::TextInput { id, .. } => Some(id),
        ViewNode::StateWrap { state, child } => state.id.as_deref().or_else(|| own_id(child)),
        ViewNode::Tooltip { child, .. } | ViewNode::Selectable { child, .. } | ViewNode::TextField { child, .. } => {
            own_id(child)
        }
        ViewNode::Links { id, child, .. } => id.as_deref().or_else(|| own_id(child)),
        ViewNode::Motion { spec, child } => spec.id.as_deref().or_else(|| own_id(child)),
        ViewNode::Drag { spec, child } => spec.id.as_deref().or_else(|| own_id(child)),
        ViewNode::Divider { .. } | ViewNode::Spacer { .. } | ViewNode::Child { .. } | ViewNode::Overlay { .. } => None,
    }
}

/// The id by which an element is placed: its own, and for an overlay that of what it is anchored to.
fn id_to_place_by(node: &ViewNode) -> Option<&str> {
    let within = match node {
        ViewNode::Overlay { anchor, .. } => anchor,
        ViewNode::StateWrap { child, .. }
        | ViewNode::Tooltip { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::Motion { child, .. }
        | ViewNode::Drag { child, .. } => child,
        _ => return own_id(node),
    };
    own_id(node).or_else(|| id_to_place_by(within))
}

const KINDS: usize = 16;

/// What an element is, whatever is wrapped around it: a number below [`KINDS`].
fn kind(node: &ViewNode) -> usize {
    match node {
        ViewNode::Box { .. } => 0,
        ViewNode::Row { .. } => 1,
        ViewNode::Column { .. } => 2,
        ViewNode::Stack { .. } => 3,
        ViewNode::ScrollBox { .. } => 4,
        ViewNode::Text { .. } => 5,
        ViewNode::RichText { .. } => 6,
        ViewNode::Icon { .. } => 7,
        ViewNode::Circle { .. } => 8,
        ViewNode::VirtualList { .. } => 9,
        ViewNode::PluginSlot { .. } => 10,
        ViewNode::Image { .. } => 11,
        ViewNode::TextInput { .. } => 12,
        ViewNode::Divider { .. } => 13,
        ViewNode::Spacer { .. } => 14,
        ViewNode::Child { .. } => 15,
        ViewNode::Overlay { anchor: child, .. }
        | ViewNode::StateWrap { child, .. }
        | ViewNode::Tooltip { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::Motion { child, .. }
        | ViewNode::Drag { child, .. } => kind(child),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{column, row, text};

    fn places(view: crate::View) -> Vec<Place> {
        let ViewNode::Column { children, .. } = view.root else {
            panic!("not a column");
        };
        let (mut siblings, mut placed) = (Siblings::default(), PlacedIds::default());
        let children = children.iter();
        children
            .map(|c| siblings.place(Place::new(1), c, &mut placed))
            .collect()
    }

    #[test]
    fn a_place_depends_on_nothing_but_the_id_around_it_and_its_like() {
        let before = places(column([text("a").id("a"), text("one"), row([]), text("two")]));
        // Others come and go: one with an id, and one of another kind.
        let after = places(column([
            row([]),
            text("one"),
            text("b").id("b"),
            text("two"),
            text("a").id("a"),
        ]));
        assert_eq!([before[0], before[1], before[3]], [after[4], after[1], after[3]]);
        assert_eq!(before[2], after[0]);
        let all: std::collections::BTreeSet<_> = after.iter().map(|p| p.id()).collect();
        assert_eq!(all.len(), after.len());
    }

    #[test]
    fn two_of_one_id_are_told_apart() {
        let twice = places(column([text("a").id("a"), text("b").id("a")]));
        assert_ne!(twice[0], twice[1]);
    }

    #[test]
    fn a_fragment_that_comes_back_has_another_number() {
        let mut fragments = Fragments::default();
        fragments.shown("root/a");
        let first = fragments.place("root/a");
        fragments.shown("root/a");
        assert_eq!(fragments.place("root/a"), first);
        assert_eq!(fragment_of_id(&first.id()), Some(1));
        assert_eq!(fragment_of_id(&format!("plugin:p:{}", first.part("x").id())), Some(1));
        assert_eq!(fragments.remove(|key| key == "root/a"), [1].into());
        fragments.shown("root/a");
        assert_ne!(fragments.place("root/a").id(), first.id());
        assert_eq!(fragment_of_id("root/a"), None);
    }
}
