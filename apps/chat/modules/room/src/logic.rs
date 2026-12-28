//! Pure chat room protocol logic (membership, causal delivery, catch-up, and attachment admission).
//!
//! Membership functions operate solely on `membership_events` (Invite/Join/Leave only, O(|membership|))
//! so per-send checks stay O(1) even across 10,000+ text messages.

use chat_proto::{
    AttAdmissionStatus, AttachmentDesc, BareSignedEvent, Envelope, Event, EventId, EventKind, FrameBody,
    MAX_HELD_BYTES, PeerId, PeerStatus, PendingInvitation, ShownKey,
};
use funga_stroma::Codec;
use std::collections::{BTreeMap, BTreeSet};

/// Entry stored in the room's bounded `held` buffer.
/// Carrying `stripped_away` directly inside the held entry ties it structurally to the entry's
/// lifetime and keeps it inside `MAX_HELD_BYTES`: eviction (`evict_held_to_bound`), invalid-id
/// drops (`drain_held_encrypted`), self-leave, and `latch_corrupt` cannot leak or desync it.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct HeldEvent {
    pub ev: Event,
    pub stripped_away: bool,
}

impl HeldEvent {
    pub fn plain(ev: Event) -> Self {
        Self {
            ev,
            stripped_away: false,
        }
    }

    pub fn approx_bytes(&self) -> usize {
        self.ev.approx_bytes().saturating_add(1)
    }
}

/// Compact ordered set of [`EventId`]s storing each peer's sequence numbers as sorted, disjoint,
/// non-adjacent inclusive intervals `(lo, hi)`. Keeps guest RAM O(peers + gaps) (~80 B for 10,000
/// contiguous messages) instead of duplicating 64-byte `PeerId` strings per message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventIdSet {
    by_sender: BTreeMap<PeerId, Vec<(u64, u64)>>,
    count: usize,
}

impl EventIdSet {
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn clear(&mut self) {
        self.by_sender.clear();
        self.count = 0;
    }

    pub fn contains(&self, id: &EventId) -> bool {
        self.contains_parts(&id.sender, id.seq)
    }

    pub fn contains_parts(&self, sender: &str, seq: u64) -> bool {
        let Some(ranges) = self.by_sender.get(sender) else {
            return false;
        };
        let idx = ranges.partition_point(|&(lo, _)| lo <= seq);
        idx.checked_sub(1)
            .and_then(|li| ranges.get(li))
            .is_some_and(|&(lo, hi)| seq >= lo && seq <= hi)
    }

    /// Return the contiguous upper bound `>= start` if `start` is contained, else `None`.
    pub fn contiguous_hi_from(&self, sender: &str, start: u64) -> Option<u64> {
        let ranges = self.by_sender.get(sender)?;
        let idx = ranges.partition_point(|&(lo, _)| lo <= start);
        let &(lo, hi) = idx.checked_sub(1).and_then(|li| ranges.get(li))?;
        if start >= lo && start <= hi { Some(hi) } else { None }
    }

    pub fn insert(&mut self, id: EventId) -> bool {
        self.insert_parts(&id.sender, id.seq)
    }

    pub fn insert_parts(&mut self, sender: &str, seq: u64) -> bool {
        let ranges = if let Some(r) = self.by_sender.get_mut(sender) {
            r
        } else {
            self.by_sender.entry(sender.to_string()).or_default()
        };
        let idx = ranges.partition_point(|&(lo, _)| lo <= seq);
        let left = idx.checked_sub(1).and_then(|li| ranges.get(li).copied());
        if let Some((_, l_hi)) = left
            && seq <= l_hi
        {
            return false;
        }
        self.count = self.count.saturating_add(1);
        let merge_left = left.is_some_and(|(_, l_hi)| l_hi < u64::MAX && l_hi.saturating_add(1) == seq);
        let right = ranges.get(idx).copied();
        let merge_right = right.is_some_and(|(r_lo, _)| seq < u64::MAX && seq.saturating_add(1) == r_lo);
        match (merge_left, merge_right) {
            (true, true) => {
                if let (Some(li), Some((_, r_hi))) = (idx.checked_sub(1), right) {
                    if let Some(slot) = ranges.get_mut(li) {
                        slot.1 = r_hi;
                    }
                    ranges.remove(idx);
                }
            }
            (true, false) => {
                if let Some(li) = idx.checked_sub(1)
                    && let Some(slot) = ranges.get_mut(li)
                {
                    slot.1 = seq;
                }
            }
            (false, true) => {
                if let Some(slot) = ranges.get_mut(idx) {
                    slot.0 = seq;
                }
            }
            (false, false) => {
                ranges.insert(idx, (seq, seq));
            }
        }
        true
    }

    pub fn senders(&self) -> impl Iterator<Item = &str> {
        self.by_sender.keys().map(String::as_str)
    }

    /// Visit every `(sender, seq)` in ascending `EventId` order.
    pub fn for_each_id<F: FnMut(&str, u64)>(&self, mut f: F) {
        for (sender, ranges) in &self.by_sender {
            for &(lo, hi) in ranges {
                for seq in lo..=hi {
                    f(sender.as_str(), seq);
                }
            }
        }
    }

    /// Fallible visit of every `(sender, seq)` in ascending `EventId` order.
    pub fn try_for_each_id<E, F: FnMut(&str, u64) -> Result<(), E>>(&self, mut f: F) -> Result<(), E> {
        for (sender, ranges) in &self.by_sender {
            for &(lo, hi) in ranges {
                for seq in lo..=hi {
                    f(sender.as_str(), seq)?;
                }
            }
        }
        Ok(())
    }

    /// Visit every `(sender, seq)` with `seq > req_vc[sender]` in ascending `EventId` order,
    /// skipping entire intervals `<= have` in O(1).
    pub fn for_each_above_vc<F: FnMut(&str, u64)>(&self, req_vc: &BTreeMap<PeerId, u64>, mut f: F) {
        for (sender, ranges) in &self.by_sender {
            let have = req_vc.get(sender).copied().unwrap_or(0);
            for &(lo, hi) in ranges {
                if hi <= have {
                    continue;
                }
                let start = lo.max(have.saturating_add(1));
                for seq in start..=hi {
                    f(sender.as_str(), seq);
                }
            }
        }
    }
}

// Encrypted-mode pure helpers (valid leaves, founder-rooted admission, away-text rules)

/// Compute the set of `leave` sequence numbers of `q` that are valid in the log:
/// scanning `q`'s `join` and `leave` events in ascending `seq` order, a `leave` is valid iff `q` was
/// active (`joined`) right before it (starting active iff `q` is a founder). Later-invalidated leaves
/// stay in the log but are excluded from status, `leaves(q)`, and away-text computations.
pub fn valid_leave_seqs(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    q: &str,
) -> BTreeSet<u64> {
    let mut seqs: Vec<(u64, EventKind)> = membership_events
        .values()
        .filter(|e| e.hdr.sender == q && matches!(e.hdr.kind, EventKind::Join | EventKind::Leave))
        .map(|e| (e.hdr.seq, e.hdr.kind))
        .collect();
    seqs.sort_by_key(|(s, _)| *s);

    let mut active = genesis.contains(q);
    let mut valid = BTreeSet::new();
    for (seq, kind) in seqs {
        match kind {
            EventKind::Join => {
                active = true;
            }
            EventKind::Leave if active => {
                valid.insert(seq);
                active = false;
            }
            _ => {}
        }
    }
    valid
}

/// Encrypted-mode `last_chain`: considers only `Join` and valid `Leave` events of `q` below `below_seq`.
pub fn last_chain_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    q: &str,
    below_seq: u64,
) -> Option<EventKind> {
    let valid_lvs = valid_leave_seqs(membership_events, genesis, q);
    let mut best: Option<(u64, EventKind)> = None;
    for e in membership_events.values() {
        if e.hdr.sender == q && e.hdr.seq < below_seq {
            let ok = match e.hdr.kind {
                EventKind::Join => true,
                EventKind::Leave => valid_lvs.contains(&e.hdr.seq),
                _ => false,
            };
            if ok {
                match best {
                    Some((seq, _)) if e.hdr.seq <= seq => {}
                    _ => best = Some((e.hdr.seq, e.hdr.kind)),
                }
            }
        }
    }
    best.map(|(_, k)| k)
}

/// Encrypted-mode `leaves(q)`: largest `mem_gen` carried by a valid delivered `leave` of `q` (`0` if none).
pub fn leaves_of_encrypted(membership_events: &BTreeMap<EventId, Event>, genesis: &BTreeSet<PeerId>, q: &str) -> u64 {
    let valid_lvs = valid_leave_seqs(membership_events, genesis, q);
    membership_events
        .values()
        .filter(|e| e.hdr.sender == q && e.hdr.kind == EventKind::Leave && valid_lvs.contains(&e.hdr.seq))
        .map(|e| e.hdr.mem_gen)
        .max()
        .unwrap_or(0)
}

/// Encrypted-mode `chain_joined_before`: whether `sender` was joined right before `seq` (valid leaves only).
pub fn chain_joined_before_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    sender: &str,
    seq: u64,
) -> bool {
    match last_chain_encrypted(membership_events, genesis, sender, seq) {
        None => genesis.contains(sender),
        Some(EventKind::Join) => true,
        Some(_) => false,
    }
}

/// Inviter-joined check for an invitation: pure function of the delivered log (`chain_joined_before_encrypted`),
/// since verified proof links of an admitted invitation are admitted into the log first.
pub fn inviter_joined_for_invite(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    inv: &Event,
) -> bool {
    chain_joined_before_encrypted(membership_events, genesis, &inv.hdr.sender, inv.hdr.seq)
}

/// Encrypted-mode valid-invitation rule: an invitation counts only if its sender was joined at
/// `inv.seq`, it is not a self-invitation, and `inv.mem_gen == cur`.
pub fn invite_counts_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    inv: &Event,
    q: &str,
) -> bool {
    let cur = leaves_of_encrypted(membership_events, genesis, q).saturating_add(1);
    inv.hdr.kind == EventKind::Invite
        && inv.hdr.tgt.as_deref() == Some(q)
        && inv.hdr.sender != q
        && inv.hdr.mem_gen == cur
        && inviter_joined_for_invite(membership_events, genesis, inv)
}

/// Founder-rooted sender check: true iff `sender` is a founder or has an admitted `Join` in `membership_events`.
pub fn is_proven_sender(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    sender: &str,
) -> bool {
    if genesis.contains(sender) {
        return true;
    }
    membership_events
        .values()
        .any(|e| e.hdr.kind == EventKind::Join && e.hdr.sender == sender)
}

/// Find the valid previous leave of `q` with `mem_gen == prev_gen`, returning `(lam, seq)` for `Join` (`pl`, `pn`).
pub fn find_valid_leave_for_gen(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    q: &str,
    prev_gen: u64,
) -> Option<(u64, u64)> {
    let valid_lvs = valid_leave_seqs(membership_events, genesis, q);
    membership_events
        .values()
        .filter(|e| {
            e.hdr.sender == q
                && e.hdr.kind == EventKind::Leave
                && e.hdr.mem_gen == prev_gen
                && valid_lvs.contains(&e.hdr.seq)
        })
        .min_by_key(|e| e.hdr.seq)
        .map(|e| (e.hdr.lam, e.hdr.seq))
}

/// Whether text event `e` fell during `p`'s absence: true iff `e` is a `Text` with `e.sender != p`
/// and for some admitted `Join` `jn` of `p` with `jn.pl >= 1` (naming a valid leave), `L(jn) < key(e) < J(jn)`.
pub fn away_text(membership_events: &BTreeMap<EventId, Event>, genesis: &BTreeSet<PeerId>, p: &str, e: &Event) -> bool {
    if e.hdr.kind != EventKind::Text || e.hdr.sender == p {
        return false;
    }
    away_key(membership_events, genesis, p, &e.shown_key())
}

/// Key-only version of [`away_text`] for text metadata lookup without loading event bodies.
pub fn away_key(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    p: &str,
    e_key: &ShownKey,
) -> bool {
    if e_key.sender == p {
        return false;
    }
    let valid_lvs = valid_leave_seqs(membership_events, genesis, p);
    for jn in membership_events.values() {
        if jn.hdr.kind == EventKind::Join
            && jn.hdr.sender == p
            && jn.hdr.pl >= 1
            && jn.hdr.pn >= 1
            && valid_lvs.contains(&jn.hdr.pn)
        {
            let l_key = ShownKey::new(jn.hdr.pl, p, jn.hdr.pn);
            let j_key = jn.shown_key();
            if l_key < *e_key && *e_key < j_key {
                return true;
            }
        }
    }
    false
}

/// Build the peer's own signed admission chain `C(me, g)`:
/// - Empty `[]` for a founder in its initial membership (`g == 1` with no join yet).
/// - Otherwise `jn.proof ++ [(jn.hdr, jn.sig)]` from `me`'s most recent delivered `Join`.
pub fn build_my_admission_proof(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
) -> Vec<BareSignedEvent> {
    let latest_join = membership_events
        .values()
        .filter(|e| e.hdr.sender == me && e.hdr.kind == EventKind::Join)
        .max_by_key(|e| e.hdr.seq);
    match latest_join {
        Some(jn) => {
            let mut chain = jn.proof.clone();
            chain.push(BareSignedEvent {
                hdr: jn.hdr.clone(),
                sig: jn.sig.clone(),
            });
            chain
        }
        None => {
            let _ = genesis.contains(me);
            Vec::new()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinReadiness {
    Ready,
    Waiting,
    InvalidProof,
}

/// Encrypted-mode join readiness and leave-reference validation.
pub fn check_join_readiness_encrypted(
    delivered_ids: &EventIdSet,
    membership_events: &BTreeMap<EventId, Event>,
    vc: &BTreeMap<PeerId, u64>,
    genesis: &BTreeSet<PeerId>,
    e: &Event,
) -> JoinReadiness {
    let Some(ref inv_id) = e.hdr.reply else {
        return JoinReadiness::InvalidProof;
    };
    if !delivered_ids.contains(inv_id) {
        return JoinReadiness::Waiting;
    }
    let Some(inv_ev) = membership_events.get(inv_id) else {
        return JoinReadiness::InvalidProof;
    };
    if inv_ev.hdr.kind != EventKind::Invite
        || inv_ev.hdr.tgt.as_deref() != Some(e.hdr.sender.as_str())
        || inv_ev.hdr.sender == e.hdr.sender
    {
        return JoinReadiness::InvalidProof;
    }
    // Check whether the inviter was joined at the invite's sequence position.
    if !inviter_joined_for_invite(membership_events, genesis, inv_ev) {
        return JoinReadiness::Waiting;
    }
    let g = inv_ev.hdr.mem_gen;
    if g < 1 {
        return JoinReadiness::InvalidProof;
    }
    if g == 1 {
        if e.hdr.pl != 0 || e.hdr.pn != 0 {
            return JoinReadiness::InvalidProof;
        }
        return JoinReadiness::Ready;
    }
    // g >= 2: must name previous leave `(sender, pn)` with `gen = g - 1` and `lam = pl`
    if e.hdr.pl == 0 || e.hdr.pn == 0 {
        return JoinReadiness::InvalidProof;
    }
    let sender_vc = vc.get(&e.hdr.sender).copied().unwrap_or(0);
    let lv_id = EventId::new(&e.hdr.sender, e.hdr.pn);
    if !delivered_ids.contains(&lv_id) || sender_vc < e.hdr.pn.saturating_sub(1) {
        return JoinReadiness::Waiting;
    }
    let Some(lv_ev) = membership_events.get(&lv_id) else {
        // `(sender, pn)` is in `delivered_ids` as a Text (not a membership event) -> bad_proof!
        return JoinReadiness::InvalidProof;
    };
    let valid_lvs = valid_leave_seqs(membership_events, genesis, &e.hdr.sender);
    if lv_ev.hdr.kind != EventKind::Leave
        || lv_ev.hdr.mem_gen != g.saturating_sub(1)
        || lv_ev.hdr.lam != e.hdr.pl
        || !valid_lvs.contains(&e.hdr.pn)
    {
        return JoinReadiness::InvalidProof;
    }
    JoinReadiness::Ready
}

/// Advance `vc[sender]` contiguously from `delivered_ids` starting at its current value (O(log R)).
pub fn advance_vc_for_sender(delivered_ids: &EventIdSet, vc: &mut BTreeMap<PeerId, u64>, sender: &str) {
    let mut k = vc.get(sender).copied().unwrap_or(0);
    while let Some(next) = k.checked_add(1) {
        if let Some(hi) = delivered_ids.contiguous_hi_from(sender, next) {
            k = hi;
        } else {
            break;
        }
    }
    if k > 0 {
        vc.insert(sender.to_string(), k);
    }
}

/// Recompute full contiguous vector clock (non-zero entries only, for `DebugRoomState.vc`).
pub fn vc_recompute_nonzero(delivered_ids: &EventIdSet, peers: &[PeerId]) -> BTreeMap<PeerId, u64> {
    let mut senders: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
    for s in delivered_ids.senders() {
        senders.insert(s);
    }
    let mut vc = BTreeMap::new();
    for s in senders {
        advance_vc_for_sender(delivered_ids, &mut vc, s);
    }
    vc
}

/// Vector clock for `Advert` frames (includes all room peers, zeros included).
pub fn vc_for_advert(vc: &BTreeMap<PeerId, u64>, peers: &[PeerId]) -> BTreeMap<PeerId, u64> {
    let mut out = BTreeMap::new();
    for p in peers {
        out.insert(p.clone(), vc.get(p).copied().unwrap_or(0));
    }
    for (p, &seq) in vc {
        if seq > 0 {
            out.entry(p.clone()).or_insert(seq);
        }
    }
    out
}

/// Last `join` or `leave` of `q` in `q`'s own chain strictly below `below_seq`.
pub fn last_chain(membership_events: &BTreeMap<EventId, Event>, q: &str, below_seq: u64) -> Option<EventKind> {
    let mut best: Option<(u64, EventKind)> = None;
    for e in membership_events.values() {
        if e.hdr.sender == q && e.hdr.seq < below_seq && matches!(e.hdr.kind, EventKind::Join | EventKind::Leave) {
            match best {
                Some((seq, _)) if e.hdr.seq <= seq => {}
                _ => best = Some((e.hdr.seq, e.hdr.kind)),
            }
        }
    }
    best.map(|(_, k)| k)
}

/// Invitations consumed by `join` events of `q`.
pub fn consumed_by(membership_events: &BTreeMap<EventId, Event>, q: &str) -> BTreeSet<EventId> {
    let mut used = BTreeSet::new();
    for e in membership_events.values() {
        if e.hdr.sender == q
            && e.hdr.kind == EventKind::Join
            && let Some(ref inv) = e.hdr.reply
        {
            used.insert(inv.clone());
        }
    }
    used
}

/// Largest `mem_gen` carried by a delivered `leave` of `q` (`0` if none), read off the leave event.
pub fn leaves_of(membership_events: &BTreeMap<EventId, Event>, q: &str) -> u64 {
    membership_events
        .values()
        .filter(|e| e.hdr.sender == q && e.hdr.kind == EventKind::Leave)
        .map(|e| e.hdr.mem_gen)
        .max()
        .unwrap_or(0)
}

/// Map of `leaves(q)` for all peers with `leaves(q) > 0` (omits zero entries).
pub fn leaves_map(membership_events: &BTreeMap<EventId, Event>, peers: &[PeerId]) -> BTreeMap<PeerId, u64> {
    let mut all: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
    for id in membership_events.keys() {
        all.insert(id.sender.as_str());
    }
    let mut out = BTreeMap::new();
    for q in all {
        let lv = leaves_of(membership_events, q);
        if lv > 0 {
            out.insert(q.to_string(), lv);
        }
    }
    out
}

/// Unconsumed delivered invitations naming `q` for `q`'s current membership number `leaves(q) + 1`.
pub fn pending_invites_raw<'a>(membership_events: &'a BTreeMap<EventId, Event>, q: &str) -> Vec<&'a Event> {
    let used = consumed_by(membership_events, q);
    let cur = leaves_of(membership_events, q).saturating_add(1);
    membership_events
        .values()
        .filter(|e| {
            e.hdr.kind == EventKind::Invite
                && e.hdr.tgt.as_deref() == Some(q)
                && e.hdr.mem_gen == cur
                && !used.contains(&e.id())
        })
        .collect()
}

/// Pure membership status of `q`.
pub fn status_of(membership_events: &BTreeMap<EventId, Event>, genesis: &BTreeSet<PeerId>, q: &str) -> PeerStatus {
    let lc = last_chain(membership_events, q, u64::MAX);
    if lc == Some(EventKind::Join) || (lc.is_none() && genesis.contains(q)) {
        PeerStatus::J
    } else if !pending_invites_raw(membership_events, q).is_empty() {
        PeerStatus::P
    } else if lc == Some(EventKind::Leave) {
        PeerStatus::L
    } else {
        PeerStatus::N
    }
}

/// Exported pending invitations for `me`.
/// Drops every invitation for membership number `leaves(me) + 1` once any `join` of `me` used one
/// for that membership number (unless `mutant_pending_stale` is enabled for mutation testing).
pub fn invitations_for_me(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
    mutant_pending_stale: bool,
) -> Vec<PendingInvitation> {
    let cur = leaves_of(membership_events, me).saturating_add(1);
    if mutant_pending_stale {
        return pending_invites_raw(membership_events, me)
            .into_iter()
            .map(|e| PendingInvitation {
                id: e.id(),
                inviter: e.hdr.sender.clone(),
                mem_gen: e.hdr.mem_gen,
            })
            .collect();
    }
    if status_of(membership_events, genesis, me) == PeerStatus::J {
        return Vec::new();
    }
    // Check whether any join of `me` already consumed an invitation for membership number `cur`.
    let used_cur_gen = membership_events.values().any(|e| {
        e.hdr.sender == me
            && e.hdr.kind == EventKind::Join
            && e.hdr
                .reply
                .as_ref()
                .and_then(|inv_id| membership_events.get(inv_id))
                .is_some_and(|inv| inv.hdr.mem_gen == cur)
    });
    if used_cur_gen {
        return Vec::new();
    }
    membership_events
        .values()
        .filter(|e| e.hdr.kind == EventKind::Invite && e.hdr.tgt.as_deref() == Some(me) && e.hdr.mem_gen == cur)
        .map(|e| PendingInvitation {
            id: e.id(),
            inviter: e.hdr.sender.clone(),
            mem_gen: e.hdr.mem_gen,
        })
        .collect()
}

/// Pure roster map covering all known peers.
pub fn roster_of(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    peers: &[PeerId],
) -> BTreeMap<PeerId, PeerStatus> {
    let mut all: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
    for g in genesis {
        all.insert(g.as_str());
    }
    for e in membership_events.values() {
        all.insert(e.hdr.sender.as_str());
        if let Some(ref t) = e.hdr.tgt {
            all.insert(t.as_str());
        }
    }
    let mut out = BTreeMap::new();
    for p in all {
        out.insert(p.to_string(), status_of(membership_events, genesis, p));
    }
    out
}

/// Whether `sender` was joined at sequence position `seq` of its own chain.
pub fn chain_joined_before(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    sender: &str,
    seq: u64,
) -> bool {
    match last_chain(membership_events, sender, seq) {
        None => genesis.contains(sender),
        Some(EventKind::Join) => true,
        Some(_) => false,
    }
}

/// Whether `e` is a valid text event with a present body that belongs in `shown`.
pub fn is_shown_text(membership_events: &BTreeMap<EventId, Event>, genesis: &BTreeSet<PeerId>, e: &Event) -> bool {
    e.hdr.kind == EventKind::Text
        && e.body.is_some()
        && chain_joined_before(membership_events, genesis, &e.hdr.sender, e.hdr.seq)
}

/// Whether `e` is an invitation addressed to `me` for `me`'s current membership number (`leaves(me) + 1`).
pub fn valid_inv_for_me(membership_events: &BTreeMap<EventId, Event>, me: &str, e: &Event) -> bool {
    e.hdr.kind == EventKind::Invite
        && e.hdr.tgt.as_deref() == Some(me)
        && e.hdr.mem_gen == leaves_of(membership_events, me).saturating_add(1)
}

/// Whether held event `e` is ready for delivery.
pub fn is_ready(delivered_ids: &EventIdSet, vc: &BTreeMap<PeerId, u64>, e: &Event) -> bool {
    if e.hdr.seq == 0 || e.hdr.lam == 0 {
        return false;
    }
    if delivered_ids.contains_parts(&e.hdr.sender, e.hdr.seq) {
        return false;
    }
    match e.hdr.kind {
        EventKind::Invite | EventKind::Leave => true,
        EventKind::Join => match &e.hdr.reply {
            Some(inv_id) => delivered_ids.contains(inv_id),
            None => false,
        },
        EventKind::Text => {
            let sender_vc = vc.get(&e.hdr.sender).copied().unwrap_or(0);
            let prev_ok = sender_vc >= e.hdr.seq.saturating_sub(1);
            let reply_ok = match &e.hdr.reply {
                None => true,
                Some(parent_id) => delivered_ids.contains(parent_id),
            };
            prev_ok && reply_ok
        }
    }
}

/// Record a single newly delivered event into the incremental indices (`delivered_ids`, `membership_events`, `vc`).
pub fn insert_delivered(
    delivered_ids: &mut EventIdSet,
    membership_events: &mut BTreeMap<EventId, Event>,
    vc: &mut BTreeMap<PeerId, u64>,
    ev: &Event,
) {
    if ev.hdr.kind != EventKind::Text {
        membership_events.insert(ev.id(), ev.clone());
    }
    delivered_ids.insert_parts(&ev.hdr.sender, ev.hdr.seq);
    advance_vc_for_sender(delivered_ids, vc, &ev.hdr.sender);
}

/// Drain all ready events from `held` into `delivered_ids`, delivering the ready event with the
/// smallest `ShownKey` at each step.
/// Also reports peers `q != me` for whom a `leave` was delivered after which `q` is not `J`.
pub fn drain_held(
    delivered_ids: &mut EventIdSet,
    membership_events: &mut BTreeMap<EventId, Event>,
    vc: &mut BTreeMap<PeerId, u64>,
    held: &mut BTreeMap<EventId, HeldEvent>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
) -> (Vec<Event>, Vec<PeerId>) {
    let mut newly_delivered = Vec::new();
    let mut learned_left = Vec::new();
    loop {
        if held.is_empty() {
            break;
        }
        let mut best: Option<(ShownKey, EventId)> = None;
        for (id, entry) in held.iter() {
            let ev = &entry.ev;
            if is_ready(delivered_ids, vc, ev) {
                let k = ev.shown_key();
                let take = match &best {
                    None => true,
                    Some((bk, _)) => k < *bk,
                };
                if take {
                    best = Some((k, id.clone()));
                }
            }
        }
        let Some((_, win_id)) = best else {
            break;
        };
        if let Some(entry) = held.remove(&win_id) {
            let ev = entry.ev;
            insert_delivered(delivered_ids, membership_events, vc, &ev);
            if ev.hdr.kind == EventKind::Leave
                && ev.hdr.sender != me
                && status_of(membership_events, genesis, &ev.hdr.sender) != PeerStatus::J
                && !learned_left.contains(&ev.hdr.sender)
            {
                learned_left.push(ev.hdr.sender.clone());
            }
            newly_delivered.push(ev);
        }
    }
    (newly_delivered, learned_left)
}

/// Enforce the soft byte bound on `held`, evicting events with the largest sequence gap first.
/// Safe because adverts report only the contiguously delivered prefix.
pub fn evict_held_to_bound(held: &mut BTreeMap<EventId, HeldEvent>, vc: &BTreeMap<PeerId, u64>, max_bytes: usize) {
    let mut total: usize = held.values().map(HeldEvent::approx_bytes).sum();
    while total > max_bytes {
        let mut victim: Option<(u64, ShownKey, EventId, usize)> = None;
        for (id, entry) in held.iter() {
            let ev = &entry.ev;
            let sender_vc = vc.get(&ev.hdr.sender).copied().unwrap_or(0);
            let gap = ev.hdr.seq.saturating_sub(sender_vc);
            let sk = ev.shown_key();
            let bytes = entry.approx_bytes();
            let worse = match &victim {
                None => true,
                Some((vgap, vsk, _, _)) => gap > *vgap || (gap == *vgap && sk > *vsk),
            };
            if worse {
                victim = Some((gap, sk, id.clone(), bytes));
            }
        }
        let Some((_, _, vid, vbytes)) = victim else {
            break;
        };
        held.remove(&vid);
        total = total.saturating_sub(vbytes);
    }
}

/// Ingest incoming events from an `Events` frame.
/// Also reports any peer `q != me` for which a `leave` event was delivered after which `q` is not `J`.
pub fn ingest_events(
    delivered_ids: &mut EventIdSet,
    membership_events: &mut BTreeMap<EventId, Event>,
    vc: &mut BTreeMap<PeerId, u64>,
    held: &mut BTreeMap<EventId, HeldEvent>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
    evs: Vec<Event>,
) -> (Vec<Event>, Vec<PeerId>) {
    let mut newly_delivered = Vec::new();
    let mut learned_left = Vec::new();
    for e in evs {
        if e.hdr.seq == 0 || e.hdr.lam == 0 {
            continue;
        }
        let my_status = status_of(membership_events, genesis, me);
        if my_status != PeerStatus::J && !valid_inv_for_me(membership_events, me, &e) {
            continue;
        }
        let id = e.id();
        if delivered_ids.contains(&id) {
            continue;
        }
        held.entry(id).or_insert_with(|| HeldEvent::plain(e));
        let (mut drained, left_batch) = drain_held(delivered_ids, membership_events, vc, held, genesis, me);
        for q in left_batch {
            if !learned_left.contains(&q) {
                learned_left.push(q);
            }
        }
        newly_delivered.append(&mut drained);
    }
    if !held.is_empty() {
        evict_held_to_bound(held, vc, MAX_HELD_BYTES);
    }
    (newly_delivered, learned_left)
}

/// Own membership proof (latest `join` or `leave`, plus the invitation named by a `join`).
pub fn proof_of(membership_events: &BTreeMap<EventId, Event>, me: &str) -> BTreeSet<EventId> {
    let mut best: Option<&Event> = None;
    for e in membership_events.values() {
        if e.hdr.sender == me && matches!(e.hdr.kind, EventKind::Join | EventKind::Leave) {
            let take = match best {
                None => true,
                Some(b) => e.hdr.seq > b.hdr.seq,
            };
            if take {
                best = Some(e);
            }
        }
    }
    let mut proof = BTreeSet::new();
    let Some(j) = best else {
        return proof;
    };
    proof.insert(j.id());
    if j.hdr.kind == EventKind::Join
        && let Some(ref inv_id) = j.hdr.reply
        && membership_events.contains_key(inv_id)
    {
        proof.insert(inv_id.clone());
    }
    proof
}

/// Catch-up gate: whether `me` is allowed to send `e` to requester `req`, including the left-peer
/// `leave` proof carve-out.
pub fn allowed_to(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
    req: &str,
    e: &Event,
) -> bool {
    match status_of(membership_events, genesis, req) {
        PeerStatus::J => true,
        PeerStatus::N => proof_of(membership_events, me).contains(&e.id()),
        PeerStatus::P => {
            (e.hdr.kind == EventKind::Invite && e.hdr.tgt.as_deref() == Some(req))
                || proof_of(membership_events, me).contains(&e.id())
        }
        PeerStatus::L => {
            status_of(membership_events, genesis, me) == PeerStatus::L
                && proof_of(membership_events, me).contains(&e.id())
        }
    }
}

/// Events `me` serves to `req` in response to `Advert { vc }`, ordered ascending by `(sender, seq)`.
/// Reads event payloads on demand via `fetch_event` (host `FamilySlot::get`) so guest RAM does not
/// duplicate full message bodies.
pub fn serve_events<F>(
    delivered_ids: &EventIdSet,
    mut fetch_event: F,
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
    req: &str,
    req_vc: &BTreeMap<PeerId, u64>,
) -> (Vec<Event>, bool)
where
    F: FnMut(&EventId) -> Option<Event>,
{
    let req_is_joined = status_of(membership_events, genesis, req) == PeerStatus::J;
    let mut out = Vec::new();
    if req_is_joined {
        delivered_ids.for_each_above_vc(req_vc, |sender, seq| {
            let id = EventId::new(sender, seq);
            if let Some(e) = fetch_event(&id) {
                out.push(e);
            }
        });
    } else {
        for e in membership_events.values() {
            if allowed_to(membership_events, genesis, me, req, e) {
                out.push(e.clone());
            }
        }
    }
    (out, req_is_joined)
}

/// Live send gate evaluated on post-delivery state.
pub fn gate_clean(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    e: &Event,
    r: &str,
) -> bool {
    let st_r = status_of(membership_events, genesis, r);
    match e.hdr.kind {
        EventKind::Join => st_r != PeerStatus::L,
        EventKind::Invite => st_r == PeerStatus::J || (st_r == PeerStatus::P && e.hdr.tgt.as_deref() == Some(r)),
        EventKind::Text | EventKind::Leave => st_r == PeerStatus::J,
    }
}

/// Context for answering an incoming `Advert` frame.
pub struct AdvertReplyCtx<'a> {
    pub room_id: &'a str,
    pub me: &'a str,
    pub delivered_ids: &'a EventIdSet,
    pub membership_events: &'a BTreeMap<EventId, Event>,
    pub vc: &'a BTreeMap<PeerId, u64>,
    pub genesis: &'a BTreeSet<PeerId>,
    pub peers: &'a [PeerId],
    pub max_events_per_frame: usize,
    pub include_zero_vc: bool,
}

/// Soft payload byte bound for a single outbound `FrameBody::Events` catch-up frame (`3 MiB`),
/// leaving 1 MiB of headroom under `chat_proto::MAX_FRAME_BYTES` (4 MiB) for CBOR framing,
/// signatures, and HPKE sealing while staying well below the 8 MiB default message limit.
pub const MAX_EVENTS_FRAME_PAYLOAD_BYTES: usize = 3 * 1024 * 1024;

/// Pack `evs` into one or more `FrameBody::Events` envelopes bounded by both `max_events`
/// (when `> 0`) and `max_bytes`, setting `more: true` on every non-final frame. Always places at
/// least one event into each frame so a single large event still makes progress.
pub fn pack_events_frames(
    room_id: &str,
    me: &str,
    dst: &str,
    evs: Vec<Event>,
    max_events: usize,
    max_bytes: usize,
) -> Vec<Envelope> {
    if evs.is_empty() {
        return Vec::new();
    }
    let mut chunks: Vec<Vec<Event>> = Vec::new();
    let mut cur: Vec<Event> = Vec::new();
    let mut cur_bytes: usize = 0;

    for ev in evs {
        let ev_bytes = ev.encoded_len().unwrap_or_else(|| ev.approx_bytes());
        let count_full = max_events > 0 && cur.len() >= max_events;
        let bytes_full = max_bytes > 0 && cur_bytes.saturating_add(ev_bytes) > max_bytes;
        if !cur.is_empty() && (count_full || bytes_full) {
            chunks.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(ev_bytes);
        cur.push(ev);
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }

    let total = chunks.len();
    let mut out = Vec::with_capacity(total);
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let more = idx.saturating_add(1) < total;
        let body = FrameBody::Events { evs: chunk, more };
        out.push(Envelope::pack(room_id, me, dst, &body));
    }
    out
}

/// Build outbound response envelopes for an incoming `Advert { vc, back }` from `src`.
pub fn build_advert_replies<F>(
    ctx: &AdvertReplyCtx<'_>,
    fetch_event: F,
    src: &str,
    req_vc: &BTreeMap<PeerId, u64>,
    back: bool,
) -> Vec<Envelope>
where
    F: FnMut(&EventId) -> Option<Event>,
{
    let mut frames = Vec::new();
    let (evs, req_is_joined) = serve_events(
        ctx.delivered_ids,
        fetch_event,
        ctx.membership_events,
        ctx.genesis,
        ctx.me,
        src,
        req_vc,
    );
    if !evs.is_empty() {
        let cap = if req_is_joined { ctx.max_events_per_frame } else { 0 };
        frames.extend(pack_events_frames(
            ctx.room_id,
            ctx.me,
            src,
            evs,
            cap,
            MAX_EVENTS_FRAME_PAYLOAD_BYTES,
        ));
    }
    if !back {
        let my_vc = if ctx.include_zero_vc {
            vc_for_advert(ctx.vc, ctx.peers)
        } else {
            ctx.vc.clone()
        };
        let adv = FrameBody::Advert {
            vc: my_vc,
            back: true,
            inc: 0,
            ctr: 0,
            need_body: Vec::new(),
        };
        frames.push(Envelope::pack(ctx.room_id, ctx.me, src, &adv));
    }
    frames
}

/// Evaluate attachment admission rules:
/// 1. `Malformed` if `size < 1`, `chunk_size < 1`, `chunk_size > chunk_max`, `n_chunks != ceil(size/chunk_size)`,
///    or (`n_chunks > 1 && chunk_size < chunk_min`).
/// 2. `TooLarge` if `size > att_limit` (checked before `n_max` so huge sizes in valid chunks stay `TooLarge`).
/// 3. `Malformed` if `n_chunks > n_max`.
/// 4. `Quota` if `used + size > quota`.
/// 5. `Admitted`.
pub fn decide_att_admission(
    desc: &AttachmentDesc,
    chunk_min: u64,
    chunk_max: u64,
    n_max: u64,
    att_limit: u64,
    used: u64,
    quota: u64,
) -> AttAdmissionStatus {
    if desc.size < 1 || desc.chunk_size < 1 || desc.chunk_size > chunk_max {
        return AttAdmissionStatus::Malformed;
    }
    let expected_n = desc.size.div_ceil(desc.chunk_size);
    if desc.n_chunks != expected_n {
        return AttAdmissionStatus::Malformed;
    }
    if desc.n_chunks > 1 && desc.chunk_size < chunk_min {
        return AttAdmissionStatus::Malformed;
    }
    if desc.size > att_limit {
        return AttAdmissionStatus::TooLarge;
    }
    if desc.n_chunks > n_max {
        return AttAdmissionStatus::Malformed;
    }
    if used.saturating_add(desc.size) > quota {
        return AttAdmissionStatus::Quota;
    }
    AttAdmissionStatus::Admitted
}

// Encrypted-mode admission, roster, and advert helpers

/// Encrypted-mode membership status (valid leaves and valid invitations only).
pub fn status_of_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    q: &str,
) -> PeerStatus {
    let lc = last_chain_encrypted(membership_events, genesis, q, u64::MAX);
    if lc == Some(EventKind::Join) || (lc.is_none() && genesis.contains(q)) {
        PeerStatus::J
    } else {
        let used = consumed_by(membership_events, q);
        let has_pending = membership_events
            .values()
            .any(|e| invite_counts_encrypted(membership_events, genesis, e, q) && !used.contains(&e.id()));
        if has_pending {
            PeerStatus::P
        } else if lc == Some(EventKind::Leave) {
            PeerStatus::L
        } else {
            PeerStatus::N
        }
    }
}

/// Encrypted-mode roster map.
pub fn roster_of_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    peers: &[PeerId],
) -> BTreeMap<PeerId, PeerStatus> {
    let mut all: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
    for g in genesis {
        all.insert(g.as_str());
    }
    for e in membership_events.values() {
        all.insert(e.hdr.sender.as_str());
        if let Some(ref t) = e.hdr.tgt {
            all.insert(t.as_str());
        }
    }
    let mut out = BTreeMap::new();
    for p in all {
        out.insert(p.to_string(), status_of_encrypted(membership_events, genesis, p));
    }
    out
}

/// Encrypted-mode `leaves_map` using valid leaves only.
pub fn leaves_map_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    peers: &[PeerId],
) -> BTreeMap<PeerId, u64> {
    let mut all: BTreeSet<&str> = peers.iter().map(String::as_str).collect();
    for id in membership_events.keys() {
        all.insert(id.sender.as_str());
    }
    let mut out = BTreeMap::new();
    for q in all {
        let lv = leaves_of_encrypted(membership_events, genesis, q);
        if lv > 0 {
            out.insert(q.to_string(), lv);
        }
    }
    out
}

/// Encrypted-mode exported pending invitations for `me`.
pub fn invitations_for_me_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
) -> Vec<PendingInvitation> {
    if status_of_encrypted(membership_events, genesis, me) == PeerStatus::J {
        return Vec::new();
    }
    let cur = leaves_of_encrypted(membership_events, genesis, me).saturating_add(1);
    let used_cur_gen = membership_events.values().any(|e| {
        e.hdr.sender == me
            && e.hdr.kind == EventKind::Join
            && e.hdr
                .reply
                .as_ref()
                .and_then(|inv_id| membership_events.get(inv_id))
                .is_some_and(|inv| inv.hdr.mem_gen == cur)
    });
    if used_cur_gen {
        return Vec::new();
    }
    membership_events
        .values()
        .filter(|e| invite_counts_encrypted(membership_events, genesis, e, me))
        .map(|e| PendingInvitation {
            id: e.id(),
            inviter: e.hdr.sender.clone(),
            mem_gen: e.hdr.mem_gen,
        })
        .collect()
}

/// Whether `e` is a valid text event in encrypted mode (sender was joined at `e.hdr.seq`).
pub fn is_valid_text_encrypted(
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    e: &Event,
) -> bool {
    e.hdr.kind == EventKind::Text && chain_joined_before_encrypted(membership_events, genesis, &e.hdr.sender, e.hdr.seq)
}

/// Encrypted-mode `drain_held`: delivers ready events in `ShownKey` order, checking rejoin
/// readiness. Invalid joins found in `held` are dropped and counted in `bad_proof_count`.
pub fn drain_held_encrypted(
    delivered_ids: &mut EventIdSet,
    membership_events: &mut BTreeMap<EventId, Event>,
    vc: &mut BTreeMap<PeerId, u64>,
    held: &mut BTreeMap<EventId, HeldEvent>,
    genesis: &BTreeSet<PeerId>,
    me: &str,
) -> (Vec<HeldEvent>, Vec<PeerId>, u64) {
    let mut newly_delivered = Vec::new();
    let mut learned_left = Vec::new();
    let mut bad_proof_count = 0u64;
    loop {
        if held.is_empty() {
            break;
        }
        let mut invalid_ids = Vec::new();
        let mut best: Option<(ShownKey, EventId)> = None;
        for (id, entry) in held.iter() {
            let ev = &entry.ev;
            if ev.hdr.seq == 0 || ev.hdr.lam == 0 || delivered_ids.contains(id) {
                invalid_ids.push(id.clone());
                continue;
            }
            let ready = match ev.hdr.kind {
                EventKind::Invite | EventKind::Leave => true,
                EventKind::Join => {
                    match check_join_readiness_encrypted(delivered_ids, membership_events, vc, genesis, ev) {
                        JoinReadiness::Ready => true,
                        JoinReadiness::Waiting => false,
                        JoinReadiness::InvalidProof => {
                            invalid_ids.push(id.clone());
                            bad_proof_count = bad_proof_count.saturating_add(1);
                            false
                        }
                    }
                }
                EventKind::Text => {
                    let sender_vc = vc.get(&ev.hdr.sender).copied().unwrap_or(0);
                    let prev_ok = sender_vc >= ev.hdr.seq.saturating_sub(1);
                    let reply_ok = match &ev.hdr.reply {
                        None => true,
                        Some(parent_id) => delivered_ids.contains(parent_id),
                    };
                    prev_ok && reply_ok
                }
            };
            if ready {
                let k = ev.shown_key();
                let take = match &best {
                    None => true,
                    Some((bk, _)) => k < *bk,
                };
                if take {
                    best = Some((k, id.clone()));
                }
            }
        }
        for bad in invalid_ids {
            held.remove(&bad);
        }
        let Some((_, win_id)) = best else {
            break;
        };
        if let Some(entry) = held.remove(&win_id) {
            insert_delivered(delivered_ids, membership_events, vc, &entry.ev);
            if entry.ev.hdr.kind == EventKind::Leave
                && entry.ev.hdr.sender != me
                && status_of_encrypted(membership_events, genesis, &entry.ev.hdr.sender) != PeerStatus::J
                && !learned_left.contains(&entry.ev.hdr.sender)
            {
                learned_left.push(entry.ev.hdr.sender.clone());
            }
            newly_delivered.push(entry);
        }
    }
    (newly_delivered, learned_left, bad_proof_count)
}

/// Encrypted-mode advert reply builder:
/// - Serves headers to every eligible member.
/// - Serves bodies only when held and not an absence text of `src` (else sends `nb = true`).
/// - Serves bodies requested in `req_need_body` when held and not an absence text of `src`.
/// - Sets `away_refused = true` (once per advert) if `req_need_body` names any absence text of `src`.
pub struct EncryptedAdvertReplyArgs<'a> {
    pub ctx: &'a AdvertReplyCtx<'a>,
    pub src: &'a str,
    pub req_vc: &'a BTreeMap<PeerId, u64>,
    pub req_need_body: &'a [EventId],
    pub back: bool,
    pub my_inc: u64,
    pub my_need_body: Vec<EventId>,
    pub mutant_send_away_body: bool,
}

pub fn build_advert_replies_encrypted<F>(
    args: EncryptedAdvertReplyArgs<'_>,
    mut fetch_event: F,
) -> (Vec<Envelope>, bool)
where
    F: FnMut(&EventId) -> Option<Event>,
{
    let ctx = args.ctx;
    let src = args.src;
    let req_is_joined = status_of_encrypted(ctx.membership_events, ctx.genesis, src) == PeerStatus::J;
    let mut ev_map: BTreeMap<EventId, Event> = BTreeMap::new();
    let mut away_refused = false;

    if req_is_joined {
        ctx.delivered_ids.for_each_above_vc(args.req_vc, |sender, seq| {
            let id = EventId::new(sender, seq);
            if let Some(mut e) = fetch_event(&id) {
                if e.hdr.kind == EventKind::Text {
                    let is_away = away_text(ctx.membership_events, ctx.genesis, src, &e);
                    if e.body.is_none() || (is_away && !args.mutant_send_away_body) {
                        e.body = None;
                        e.nb = true;
                    } else {
                        e.nb = false;
                    }
                }
                ev_map.insert(id, e);
            }
        });
        // Handle `need_body` requests.
        for req_id in args.req_need_body {
            if let Some(mut e) = fetch_event(req_id)
                && e.hdr.kind == EventKind::Text
            {
                let is_away = away_text(ctx.membership_events, ctx.genesis, src, &e);
                if is_away && !args.mutant_send_away_body {
                    away_refused = true;
                } else if e.body.is_some() {
                    e.nb = false;
                    ev_map.insert(req_id.clone(), e);
                }
            }
        }
    } else {
        for e in ctx.membership_events.values() {
            let allowed = match status_of_encrypted(ctx.membership_events, ctx.genesis, src) {
                PeerStatus::J => true,
                PeerStatus::N => proof_of(ctx.membership_events, ctx.me).contains(&e.id()),
                PeerStatus::P => {
                    (e.hdr.kind == EventKind::Invite && e.hdr.tgt.as_deref() == Some(src))
                        || proof_of(ctx.membership_events, ctx.me).contains(&e.id())
                }
                PeerStatus::L => {
                    status_of_encrypted(ctx.membership_events, ctx.genesis, ctx.me) == PeerStatus::L
                        && proof_of(ctx.membership_events, ctx.me).contains(&e.id())
                }
            };
            if allowed {
                ev_map.insert(e.id(), e.clone());
            }
        }
        // A `need_body` naming a text of `src`'s absence is still refused (`away_refused`)
        // once per advert even if `src` has since left (`!req_is_joined`).
        for req_id in args.req_need_body {
            if let Some(e) = fetch_event(req_id)
                && e.hdr.kind == EventKind::Text
                && away_text(ctx.membership_events, ctx.genesis, src, &e)
                && !args.mutant_send_away_body
            {
                away_refused = true;
            }
        }
    }

    let evs: Vec<Event> = ev_map.into_values().collect();
    let mut frames = Vec::new();
    if !evs.is_empty() {
        let cap = if req_is_joined { ctx.max_events_per_frame } else { 0 };
        frames.extend(pack_events_frames(
            ctx.room_id,
            ctx.me,
            src,
            evs,
            cap,
            MAX_EVENTS_FRAME_PAYLOAD_BYTES,
        ));
    }

    if !args.back {
        let my_vc = vc_for_advert(ctx.vc, ctx.peers);
        let adv = FrameBody::Advert {
            vc: my_vc,
            back: true,
            inc: args.my_inc.max(1),
            ctr: 0,
            need_body: args.my_need_body,
        };
        frames.push(Envelope::pack(ctx.room_id, ctx.me, src, &adv));
    }
    (frames, away_refused)
}

/// Sealed attachment admission decision (checks `size >= 17`, `chunk_size >= 17`,
/// and last stored chunk `>= 17` before `TooLarge` / `Quota`).
pub fn decide_att_admission_sealed(
    desc: &AttachmentDesc,
    chunk_min: u64,
    chunk_max: u64,
    n_max: u64,
    att_limit: u64,
    used: u64,
    quota: u64,
) -> AttAdmissionStatus {
    if !desc.is_well_formed_sealed(chunk_max) {
        return AttAdmissionStatus::Malformed;
    }
    if desc.n_chunks > 1 && desc.chunk_size < chunk_min {
        return AttAdmissionStatus::Malformed;
    }
    if desc.size > att_limit {
        return AttAdmissionStatus::TooLarge;
    }
    if desc.n_chunks > n_max {
        return AttAdmissionStatus::Malformed;
    }
    if used.saturating_add(desc.size) > quota {
        return AttAdmissionStatus::Quota;
    }
    AttAdmissionStatus::Admitted
}

#[cfg(test)]
mod tests {
    use super::{EventIdSet, HeldEvent, drain_held_encrypted, evict_held_to_bound, pack_events_frames};
    use chat_proto::{Event, EventHdr, EventId, EventKind, FrameBody, PeerId};
    use funga_stroma::Codec;
    use std::collections::{BTreeMap, BTreeSet};

    fn check(cond: bool, msg: &str) -> Result<(), String> {
        if cond { Ok(()) } else { Err(msg.to_string()) }
    }

    fn header_only_text(sender: &str, seq: u64, lam: u64) -> Event {
        Event {
            hdr: EventHdr {
                sender: sender.to_string(),
                seq,
                kind: EventKind::Text,
                lam,
                reply: None,
                tgt: None,
                mem_gen: 0,
                imn: 0,
                pl: 0,
                pn: 0,
                card: None,
                ka: None,
                att: false,
            },
            body: None,
            body_hash: vec![0xab; 32],
            sig: vec![0xcd; 64],
            proof: Vec::new(),
            nb: true,
        }
    }

    /// Evicting a stripped-while-held away event via `MAX_HELD_BYTES` removes its
    /// `stripped_away` flag cleanly; if the same ID later re-arrives header-only and drains,
    /// `stripped_away` must be `false` (no spurious `body_stripped`).
    #[test]
    fn evict_held_to_bound_clears_stripped_away_flag() -> Result<(), String> {
        let mut held: BTreeMap<EventId, HeldEvent> = BTreeMap::new();
        let mut vc: BTreeMap<PeerId, u64> = BTreeMap::new();
        vc.insert("A".to_string(), 1);

        // (A, 2) has gap 1 (kept); (A, 5) has gap 4 and was stripped while held (evicted victim).
        let keep_ev = header_only_text("A", 2, 2);
        let victim_ev = header_only_text("A", 5, 5);
        let victim_id = victim_ev.id();
        let keep_bytes = HeldEvent::plain(keep_ev.clone()).approx_bytes();

        held.insert(keep_ev.id(), HeldEvent::plain(keep_ev));
        held.insert(
            victim_id.clone(),
            HeldEvent {
                ev: victim_ev.clone(),
                stripped_away: true,
            },
        );

        // Enforce tight bound that fits `keep_ev` but forces eviction of largest-gap `victim_ev`.
        evict_held_to_bound(&mut held, &vc, keep_bytes);
        check(
            !held.contains_key(&victim_id),
            "largest-gap stripped held event must be evicted",
        )?;
        check(held.len() == 1, "only non-victim held entry may remain")?;

        // Later (A, 5) arrives header-only (`stripped_away: false`) after causal deps (A, 1..4) deliver.
        let mut delivered_ids = EventIdSet::default();
        for seq in 1..=4 {
            delivered_ids.insert(EventId::new("A", seq));
        }
        vc.insert("A".to_string(), 4);
        held.clear();
        held.insert(victim_id.clone(), HeldEvent::plain(victim_ev));

        let mut mem: BTreeMap<EventId, Event> = BTreeMap::new();
        let genesis: BTreeSet<PeerId> = ["A".to_string(), "B".to_string()].into_iter().collect();
        let (drained, _, bad_proof) =
            drain_held_encrypted(&mut delivered_ids, &mut mem, &mut vc, &mut held, &genesis, "B");
        check(bad_proof == 0, "expected 0 bad_proof")?;
        check(drained.len() == 1, "re-arrived header-only event must drain")?;
        let drained_entry = drained.first().ok_or("missing drained entry")?;
        check(drained_entry.ev.id() == victim_id, "drained ID mismatch")?;
        check(
            !drained_entry.stripped_away,
            "evicted stripped_away flag must not leak onto a later header-only arrival",
        )?;
        Ok(())
    }

    /// Dropping an invalid held entry in `drain_held_encrypted` (`invalid_ids` sweep) clears its
    /// `stripped_away` flag structurally and leaves `held` empty.
    #[test]
    fn drain_held_encrypted_invalid_drop_clears_stripped_away_flag() -> Result<(), String> {
        let mut delivered_ids = EventIdSet::default();
        let dup_id = EventId::new("A", 3);
        delivered_ids.insert(dup_id.clone());

        let mut held: BTreeMap<EventId, HeldEvent> = BTreeMap::new();
        // Already-delivered entry + zero-seq invalid entry, both marked `stripped_away: true`.
        held.insert(
            dup_id,
            HeldEvent {
                ev: header_only_text("A", 3, 3),
                stripped_away: true,
            },
        );
        let zero_ev = header_only_text("A", 0, 1);
        held.insert(
            zero_ev.id(),
            HeldEvent {
                ev: zero_ev,
                stripped_away: true,
            },
        );

        let mut mem: BTreeMap<EventId, Event> = BTreeMap::new();
        let mut vc: BTreeMap<PeerId, u64> = BTreeMap::new();
        let genesis: BTreeSet<PeerId> = ["A".to_string(), "B".to_string()].into_iter().collect();
        let (drained, _, _) = drain_held_encrypted(&mut delivered_ids, &mut mem, &mut vc, &mut held, &genesis, "B");
        check(drained.is_empty(), "invalid held entries must not drain")?;
        check(
            held.is_empty(),
            "invalid_ids sweep must remove held entries along with their stripped_away flag",
        )?;
        Ok(())
    }

    #[test]
    fn pack_events_frames_splits_by_bytes_even_when_count_unlimited() -> Result<(), String> {
        let make_text = |seq: u64, n: usize| Event {
            hdr: EventHdr {
                sender: "A".to_string(),
                seq,
                lam: seq,
                kind: EventKind::Text,
                ..EventHdr::default()
            },
            body: Some(chat_proto::EventBody {
                text: "z".repeat(n),
                attachment: None,
                salt: Vec::new(),
            }),
            ..Event::default()
        };
        let evs: Vec<Event> = (1..=5).map(|s| make_text(s, 1024)).collect();
        let one_len = evs.first().and_then(|e| e.encoded_len()).unwrap_or(0);
        check(one_len > 1024, "encoded event must exceed text length")?;
        // Unlimited event count (`max_events = 0`), byte cap fits 2 events per frame.
        let frames = pack_events_frames("r", "A", "B", evs, 0, one_len.saturating_mul(2).saturating_add(32));
        check(frames.len() == 3, "5 events at 2/frame must split into 3 frames")?;
        let mut unpacked_count = 0usize;
        for (idx, env) in frames.iter().enumerate() {
            let Ok(FrameBody::Events { evs: chunk, more }) = env.unpack_body() else {
                return Err("expected FrameBody::Events".to_string());
            };
            let expect_more = idx.saturating_add(1) < frames.len();
            check(more == expect_more, "more flag mismatch on byte-split catch-up frame")?;
            check(chunk.len() <= 2, "frame exceeded byte budget")?;
            unpacked_count = unpacked_count.saturating_add(chunk.len());
        }
        check(unpacked_count == 5, "all 5 events must be packed")?;
        Ok(())
    }
}
