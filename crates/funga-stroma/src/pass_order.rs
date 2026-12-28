//! In which order the synchronous handlers of a native plugin run in one pass, kept up as they come and go.
//!
//! It is the order of [`PassTopology`](crate::pass::PassTopology), which modules use: of all handlers whose
//! producers have run, the one with the smallest id is next. That order can be had without going through
//! all handlers. Call the *leader* of a handler the largest id among itself and all that has to run
//! before it. Then:
//!
//! - Handlers with different leaders run in the order of their leaders. For let `v` have the leader `a`, and
//!   let some `m > a` be next while `v` has not run. Of `v` and those before it, one that has not run is
//!   ready, and its id is at most `a`. It is smaller than `m`, so `m` is not next.
//! - Handlers with the same leader depend on each other alone, as far as their order goes: whatever else is
//!   before one of them has a smaller leader and has run.
//!
//! So a change concerns only what comes after it, and the order within the groups to which that belongs.
//! Mostly a producer is registered before those who watch it, and each group is one handler.

use crate::pass::PassNodeMeta;
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};

/// Where a handler stands in the order. Compares as the order runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Place {
    leader: u64,
    within: usize,
    pub(crate) node: u64,
}

#[derive(Default)]
pub(crate) struct PassOrder {
    nodes: HashMap<u64, PassNodeMeta>,
    places: HashMap<u64, Place>,
    /// The handlers of each leader.
    groups: HashMap<u64, BTreeSet<u64>>,
    /// Who watches a slot, who reads it in any way, and who writes it.
    watchers: HashMap<u64, BTreeSet<u64>>,
    readers: HashMap<u64, BTreeSet<u64>>,
    producers: HashMap<u64, BTreeSet<u64>>,
    /// `chain(..)`: who runs after a handler, and before it. Also for handlers that are still to come.
    chained_after: HashMap<u64, BTreeSet<u64>>,
    chained_before: HashMap<u64, BTreeSet<u64>>,
    /// What runs directly before these has changed since they got their places.
    moved: BTreeSet<u64>,
    #[cfg(test)]
    steps: std::cell::Cell<u64>,
}

fn unlink(map: &mut HashMap<u64, BTreeSet<u64>>, key: u64, member: u64) {
    if let Some(set) = map.get_mut(&key) {
        set.remove(&member);
        if set.is_empty() {
            map.remove(&key);
        }
    }
}

fn members(map: &HashMap<u64, BTreeSet<u64>>, key: u64) -> impl Iterator<Item = u64> + '_ {
    map.get(&key).into_iter().flatten().copied()
}

impl PassOrder {
    pub(crate) fn add_node(&mut self, meta: PassNodeMeta) {
        let node = meta.node_id;
        self.remove_links(node);
        for &slot in &meta.watched_slots {
            self.watchers.entry(slot).or_default().insert(node);
        }
        for &slot in meta.watched_slots.iter().chain(&meta.dep_slots) {
            self.readers.entry(slot).or_default().insert(node);
        }
        for &slot in &meta.produced_slots {
            self.producers.entry(slot).or_default().insert(node);
        }
        self.nodes.insert(node, meta);
        self.moved.insert(node);
        self.moved_after(node);
    }

    /// Take a handler out and return what it wrote.
    pub(crate) fn remove_node(&mut self, node: u64) -> Vec<u64> {
        let produced = self.remove_links(node);
        for after in self.chained_after.remove(&node).unwrap_or_default() {
            unlink(&mut self.chained_before, after, node);
        }
        for before in self.chained_before.remove(&node).unwrap_or_default() {
            unlink(&mut self.chained_after, before, node);
        }
        produced
    }

    fn remove_links(&mut self, node: u64) -> Vec<u64> {
        self.moved_after(node);
        let Some(meta) = self.nodes.remove(&node) else {
            return Vec::new();
        };
        self.moved.remove(&node);
        if let Some(place) = self.places.remove(&node) {
            unlink(&mut self.groups, place.leader, node);
        }
        for &slot in &meta.watched_slots {
            unlink(&mut self.watchers, slot, node);
        }
        for &slot in meta.watched_slots.iter().chain(&meta.dep_slots) {
            unlink(&mut self.readers, slot, node);
        }
        for &slot in &meta.produced_slots {
            unlink(&mut self.producers, slot, node);
        }
        meta.produced_slots
    }

    pub(crate) fn add_chain(&mut self, ids: &[u64]) {
        for pair in ids.windows(2) {
            if let [before, after] = *pair {
                self.chained_after.entry(before).or_default().insert(after);
                self.chained_before.entry(after).or_default().insert(before);
                if self.nodes.contains_key(&after) {
                    self.moved.insert(after);
                }
            }
        }
    }

    fn moved_after(&mut self, node: u64) {
        let after = self.after(node);
        self.moved.extend(after);
    }

    /// Who runs directly after `node`.
    fn after(&self, node: u64) -> Vec<u64> {
        let produced = self.nodes.get(&node).map_or(&[][..], |m| &m.produced_slots);
        let by_slot = produced.iter().flat_map(|&slot| members(&self.readers, slot));
        self.present(node, by_slot.chain(members(&self.chained_after, node)))
    }

    /// Who runs directly before `node`.
    fn before(&self, node: u64) -> Vec<u64> {
        let (watched, deps) = self
            .nodes
            .get(&node)
            .map_or((&[][..], &[][..]), |m| (&m.watched_slots, &m.dep_slots));
        let slots = watched.iter().chain(deps);
        let by_slot = slots.flat_map(|&slot| members(&self.producers, slot));
        self.present(node, by_slot.chain(members(&self.chained_before, node)))
    }

    /// Each once, without `node` itself and without those that are not there.
    fn present(&self, node: u64, neighbours: impl Iterator<Item = u64>) -> Vec<u64> {
        let mut found: Vec<u64> = neighbours
            .filter(|n| *n != node && self.nodes.contains_key(n))
            .collect();
        found.sort_unstable();
        found.dedup();
        self.step(1 + found.len());
        found
    }

    #[cfg(test)]
    fn step(&self, n: usize) {
        self.steps.set(self.steps.get() + n as u64);
    }
    #[cfg(not(test))]
    fn step(&self, _: usize) {}

    /// Give the handlers behind a change their places. In a cycle nobody can be first: that is an error, and
    /// remains one until the cycle is gone.
    pub(crate) fn sort(&mut self) -> Result<(), String> {
        if self.moved.is_empty() {
            return Ok(());
        }
        // Those behind a change, in any order.
        let mut behind: HashSet<u64> = self.moved.iter().copied().collect();
        let mut next: Vec<u64> = self.moved.iter().copied().collect();
        while let Some(node) = next.pop() {
            for after in self.after(node) {
                if behind.insert(after) {
                    next.push(after);
                }
            }
        }
        let sorted = self.in_order(&behind);
        if sorted.len() != behind.len() {
            let sorted: HashSet<u64> = sorted.into_iter().collect();
            let mut waiting: Vec<u64> = behind.difference(&sorted).copied().collect();
            waiting.sort_unstable();
            return Err(format!(
                "cycle detected in in-module pass graph involving nodes {waiting:?}: break the cycle or make one edge async"
            ));
        }
        self.moved.clear();
        let mut changed_groups: BTreeSet<u64> = BTreeSet::new();
        for node in sorted {
            let leaders = self.before(node).into_iter();
            let leader = leaders
                .filter_map(|b| self.places.get(&b).map(|p| p.leader))
                .fold(node, u64::max);
            let place = Place {
                leader,
                within: 0,
                node,
            };
            if let Some(former) = self.places.insert(node, place)
                && former.leader != leader
            {
                unlink(&mut self.groups, former.leader, node);
            }
            self.groups.entry(leader).or_default().insert(node);
            changed_groups.insert(leader);
        }
        for leader in changed_groups {
            let group: HashSet<u64> = members(&self.groups, leader).collect();
            if group.len() < 2 {
                continue;
            }
            for (within, node) in self.in_order(&group).into_iter().enumerate() {
                if let Some(place) = self.places.get_mut(&node) {
                    place.within = within;
                }
            }
        }
        Ok(())
    }

    /// `some` handlers in the order in which they run if there are no others. Those in and behind a cycle
    /// are missing.
    fn in_order(&self, some: &HashSet<u64>) -> Vec<u64> {
        let mut waits_for: HashMap<u64, usize> = HashMap::with_capacity(some.len());
        for &node in some {
            let before = self.before(node);
            waits_for.insert(node, before.iter().filter(|b| some.contains(b)).count());
        }
        let ready = waits_for.iter().filter(|&(_, &n)| n == 0);
        let mut ready: BinaryHeap<Reverse<u64>> = ready.map(|(&node, _)| Reverse(node)).collect();
        let mut order = Vec::with_capacity(some.len());
        while let Some(Reverse(node)) = ready.pop() {
            order.push(node);
            for after in self.after(node) {
                if let Some(n) = waits_for.get_mut(&after) {
                    *n -= 1;
                    if *n == 0 {
                        ready.push(Reverse(after));
                    }
                }
            }
        }
        order
    }

    pub(crate) fn place(&self, node: u64) -> Option<Place> {
        self.places.get(&node).copied()
    }

    /// The handlers that watch `slot`.
    pub(crate) fn watchers(&self, slot: u64) -> impl Iterator<Item = u64> + '_ {
        members(&self.watchers, slot)
    }

    /// Whether `slot` is written by a handler of this order, so that a pass brings it to its watchers.
    pub(crate) fn is_produced(&self, slot: u64) -> bool {
        self.producers.contains_key(&slot)
    }

    /// Add the watchers of `slot` that run later than `after` to those that are to run.
    pub(crate) fn add_watchers(&self, slot: u64, after: Option<Place>, to_run: &mut BTreeSet<Place>) {
        let places = self.watchers(slot).filter_map(|n| self.place(n));
        to_run.extend(places.filter(|&p| after.is_none_or(|after| p > after)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pass::PassTopology;

    struct Random(u64);
    impl Random {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
        fn slots(&mut self, most: u64, of: u64) -> Vec<u64> {
            (0..self.below(most + 1)).map(|_| 100 + self.below(of)).collect()
        }
    }

    fn whole_order(order: &PassOrder) -> Vec<u64> {
        let mut places: Vec<Place> = order.places.values().copied().collect();
        places.sort_unstable();
        places.into_iter().map(|p| p.node).collect()
    }

    /// The same changes to both, and the same questions after each few.
    fn compare(seed: u64, slots: u64, chains: bool) -> (u32, u32) {
        let mut rnd = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (mut new, mut old) = (PassOrder::default(), PassTopology::default());
        let (mut next_id, mut sorted, mut cycles) = (1, 0, 0);
        for step in 0..250 {
            let some_id = 1 + rnd.below(next_id + 2);
            match rnd.below(9) {
                0..=3 => {
                    // Mostly the next id, as the runtime gives them, and now and then one from before.
                    let node_id = if rnd.below(8) == 0 { some_id } else { next_id };
                    next_id += 1;
                    let meta = PassNodeMeta {
                        node_id,
                        watched_slots: rnd.slots(2, slots),
                        dep_slots: rnd.slots(1, slots),
                        produced_slots: rnd.slots(1, slots),
                    };
                    old.add_node(meta.clone());
                    new.add_node(meta);
                }
                4..=6 => {
                    old.remove_node(some_id);
                    new.remove_node(some_id);
                }
                7 if chains => {
                    let ids: Vec<u64> = (0..2 + rnd.below(2)).map(|_| 1 + rnd.below(next_id + 1)).collect();
                    old.add_chain(&ids);
                    new.add_chain(&ids);
                }
                _ => {}
            }
            if rnd.below(3) != 0 {
                continue;
            }
            let (new_result, old_result) = (new.sort(), old.ensure_sorted());
            assert_eq!(new_result, old_result, "seed {seed}, step {step}");
            if new_result.is_err() {
                cycles += 1;
                continue;
            }
            sorted += 1;
            assert_eq!(whole_order(&new), old.topo, "seed {seed}, step {step}");
            for slot in 100..100 + slots {
                assert_eq!(new.is_produced(slot), old.internal_produced.contains(&slot));
                let (mut from_new, mut from_old) = (BTreeSet::new(), BTreeSet::new());
                new.add_watchers(slot, None, &mut from_new);
                old.seed_dirty(&[slot], &mut from_old);
                let nodes = |ranks: &BTreeSet<usize>| ranks.iter().map(|&r| old.topo[r]).collect::<Vec<_>>();
                assert_eq!(from_new.iter().map(|p| p.node).collect::<Vec<_>>(), nodes(&from_old));
                if let Some(&middle) = old.topo.get(old.topo.len() / 2) {
                    let (mut from_new, mut from_old) = (BTreeSet::new(), BTreeSet::new());
                    new.add_watchers(slot, new.place(middle), &mut from_new);
                    old.mark_downstream(slot, old.rank[&middle], &mut from_old);
                    assert_eq!(from_new.iter().map(|p| p.node).collect::<Vec<_>>(), nodes(&from_old));
                }
            }
        }
        for id in 0..=next_id + 2 {
            new.remove_node(id);
        }
        let left = [&new.groups, &new.watchers, &new.readers, &new.producers];
        assert!(left.iter().all(|m| m.is_empty()) && new.places.is_empty() && new.moved.is_empty());
        assert!(new.chained_after.is_empty() && new.chained_before.is_empty());
        (sorted, cycles)
    }

    #[test]
    fn the_order_is_that_of_the_whole_graph_sorted_anew() {
        let (mut sorted, mut cycles) = (0, 0);
        for seed in 1..=40 {
            // Few slots make many cycles and large groups, many slots make long chains.
            for slots in [6, 25, 80] {
                let (s, c) = compare(seed * 3 + slots, slots, seed % 2 == 0);
                sorted += s;
                cycles += c;
            }
        }
        assert!(
            sorted > 1_000 && cycles > 1_000,
            "{sorted} sorted, {cycles} with a cycle"
        );
    }

    /// A plugin with three handlers, each watching the one before, and all watching a slot from outside.
    fn plugin(order: &mut PassOrder, n: u64) {
        for i in 0..3 {
            let (id, slot) = (n * 3 + i + 10, n * 3 + i + 1_000_000);
            order.add_node(PassNodeMeta {
                node_id: id,
                watched_slots: if i == 0 { vec![1] } else { vec![slot - 1, 1] },
                dep_slots: Vec::new(),
                produced_slots: vec![slot],
            });
        }
    }

    #[test]
    fn a_plugin_that_comes_or_goes_costs_the_same_however_many_there_are() {
        let steps_with = |n: u64| {
            let mut order = PassOrder::default();
            for i in 0..n {
                plugin(&mut order, i);
                order.sort().unwrap();
            }
            for i in 0..n {
                for id in i * 3 + 10..i * 3 + 13 {
                    order.remove_node(id);
                }
                order.sort().unwrap();
            }
            order.steps.get()
        };
        let (few, many) = (steps_with(100), steps_with(1000));
        assert!(many <= 10 * few, "{few} steps for 100, {many} for 1000");
    }
}
