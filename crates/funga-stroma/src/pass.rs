//! In-module pass graph: shared topological DAG scheduler used on native and WASM.
//!
//! Inside one module (default `PassMode::Enabled`):
//! - One input runs every affected synchronous handler once, in topological dependency order
//!   (respecting data edges `produces -> watches/deps` and explicit `s.chain((a, b, c))` edges).
//! - Intermediate writes stay in a pass-local staging map until all dirty downstream nodes have run,
//!   then all staged outputs are committed together to host-owned state slots.
//! - With `PassMode::Disabled` (`s.without_pass()`), each handler runs independently without a pass.
use crate::handles::ActorRef;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PassMode {
    /// Default inside one module: topological single-run pass with atomic output visibility.
    #[default]
    Enabled,
    /// Disables the pass so each handler runs independently.
    Disabled,
}

/// Tuple helper for `s.chain((a, b, c))` (2..=8 actors, arrays, or slices).
pub trait ChainTuple {
    fn into_actors(self) -> Vec<ActorRef>;
}

impl ChainTuple for Vec<ActorRef> {
    fn into_actors(self) -> Vec<ActorRef> {
        self
    }
}
impl ChainTuple for &[ActorRef] {
    fn into_actors(self) -> Vec<ActorRef> {
        self.to_vec()
    }
}
impl<const N: usize> ChainTuple for [ActorRef; N] {
    fn into_actors(self) -> Vec<ActorRef> {
        self.into_iter().collect()
    }
}
macro_rules! actor_ty {
    ($a:ident) => {
        ActorRef
    };
}
macro_rules! impl_chain_tuple {
    ($($a:ident),+) => {
        impl ChainTuple for ($(actor_ty!($a),)+) {
            fn into_actors(self) -> Vec<ActorRef> {
                let ($($a,)+) = self;
                vec![$($a),+]
            }
        }
    };
}
impl_chain_tuple!(a0, a1);
impl_chain_tuple!(a0, a1, a2);
impl_chain_tuple!(a0, a1, a2, a3);
impl_chain_tuple!(a0, a1, a2, a3, a4);
impl_chain_tuple!(a0, a1, a2, a3, a4, a5);
impl_chain_tuple!(a0, a1, a2, a3, a4, a5, a6);
impl_chain_tuple!(a0, a1, a2, a3, a4, a5, a6, a7);

/// Metadata for one synchronous node inside a module's pass graph.
#[derive(Debug, Clone)]
pub struct PassNodeMeta {
    pub node_id: u64,
    pub watched_slots: Vec<u64>,
    pub dep_slots: Vec<u64>,
    pub produced_slots: Vec<u64>,
}

/// Shared topological graph structure (data dependencies + explicit `chain` edges).
#[derive(Default)]
pub struct PassTopology {
    pub nodes: BTreeMap<u64, PassNodeMeta>,
    /// Explicit ordering edges `(before_node_id, after_node_id)` from `s.chain(...)`.
    pub explicit_edges: Vec<(u64, u64)>,
    /// Cached topological order of `node_id`s.
    pub topo: Vec<u64>,
    /// Cached `node_id -> rank` map (index into `topo`).
    pub rank: HashMap<u64, usize>,
    /// Reverse index: `slot_id -> list of node_ids watching that slot`.
    pub watchers_of: HashMap<u64, Vec<u64>>,
    /// Set of `slot_id`s produced by at least one node in this pass graph.
    pub internal_produced: HashSet<u64>,
    pub dirty: bool,
}

impl PassTopology {
    pub fn add_node(&mut self, meta: PassNodeMeta) {
        self.nodes.insert(meta.node_id, meta);
        self.dirty = true;
    }

    pub fn remove_node(&mut self, node_id: u64) {
        self.nodes.remove(&node_id);
        self.explicit_edges.retain(|&(a, b)| a != node_id && b != node_id);
        self.dirty = true;
    }

    pub fn add_chain(&mut self, ids: &[u64]) {
        for w in ids.windows(2) {
            if let [a, b] = *w {
                self.explicit_edges.push((a, b));
            }
        }
        self.dirty = true;
    }

    /// Recompute topological order (Kahn's algorithm, deterministic tie-breaking by `node_id`).
    pub fn ensure_sorted(&mut self) -> Result<(), String> {
        if !self.dirty {
            return Ok(());
        }
        self.watchers_of.clear();
        self.internal_produced.clear();
        let mut producer_of: HashMap<u64, Vec<u64>> = HashMap::new();

        for (&nid, m) in &self.nodes {
            for &s in &m.watched_slots {
                self.watchers_of.entry(s).or_default().push(nid);
            }
            for &s in &m.produced_slots {
                self.internal_produced.insert(s);
                producer_of.entry(s).or_default().push(nid);
            }
        }

        let mut adj: HashMap<u64, BTreeSet<u64>> = HashMap::new();
        let mut indeg: BTreeMap<u64, usize> = BTreeMap::new();
        for &nid in self.nodes.keys() {
            indeg.insert(nid, 0);
        }

        let mut add_edge = |u: u64, v: u64| {
            if u == v || !indeg.contains_key(&u) || !indeg.contains_key(&v) {
                return;
            }
            if adj.entry(u).or_default().insert(v)
                && let Some(d) = indeg.get_mut(&v)
            {
                *d += 1;
            }
        };

        // Data edges: producer(slot) -> consumer(slot) for both Watch and Dep
        for (&nid, m) in &self.nodes {
            for &s in m.watched_slots.iter().chain(m.dep_slots.iter()) {
                if let Some(prods) = producer_of.get(&s) {
                    for &p in prods {
                        add_edge(p, nid);
                    }
                }
            }
        }

        // Explicit `s.chain((a, b, c))` ordering edges
        for &(a, b) in &self.explicit_edges {
            add_edge(a, b);
        }

        // Kahn's algorithm with deterministic BTreeSet queue
        let mut ready: BTreeSet<u64> = indeg
            .iter()
            .filter_map(|(&id, &d)| if d == 0 { Some(id) } else { None })
            .collect();
        let mut topo = Vec::with_capacity(self.nodes.len());
        while let Some(u) = ready.pop_first() {
            topo.push(u);
            if let Some(vs) = adj.get(&u) {
                for &v in vs {
                    if let Some(d) = indeg.get_mut(&v) {
                        *d = d.saturating_sub(1);
                        if *d == 0 {
                            ready.insert(v);
                        }
                    }
                }
            }
        }

        if topo.len() != self.nodes.len() {
            let cyc: Vec<u64> = indeg
                .into_iter()
                .filter_map(|(id, d)| if d > 0 { Some(id) } else { None })
                .collect();
            return Err(format!(
                "cycle detected in in-module pass graph involving nodes {cyc:?}: break the cycle or make one edge async"
            ));
        }

        self.rank.clear();
        for (idx, &nid) in topo.iter().enumerate() {
            self.rank.insert(nid, idx);
        }
        self.topo = topo;
        self.dirty = false;
        Ok(())
    }

    /// Return all `slot_id`s watched by at least one node in this pass and not produced
    /// internally (root/external inputs to this module's pass).
    pub fn external_watched_slots(&mut self) -> Vec<u64> {
        let _ = self.ensure_sorted();
        let mut out: Vec<u64> = self
            .watchers_of
            .keys()
            .copied()
            .filter(|s| !self.internal_produced.contains(s))
            .collect();
        out.sort_unstable();
        out
    }

    /// Seed the dirty rank set from a set of changed `slot_id`s.
    pub fn seed_dirty(&self, changed_slots: &[u64], dirty: &mut BTreeSet<usize>) {
        for s in changed_slots {
            if let Some(ws) = self.watchers_of.get(s) {
                for &nid in ws {
                    if let Some(&r) = self.rank.get(&nid) {
                        dirty.insert(r);
                    }
                }
            }
        }
    }

    /// Mark downstream watchers of `slot_id` with rank strictly greater than `after_rank`.
    pub fn mark_downstream(&self, slot_id: u64, after_rank: usize, dirty: &mut BTreeSet<usize>) {
        if let Some(ws) = self.watchers_of.get(&slot_id) {
            for &nid in ws {
                if let Some(&r) = self.rank.get(&nid)
                    && r > after_rank
                {
                    dirty.insert(r);
                }
            }
        }
    }

    /// Number of nodes in this pass graph.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
}
