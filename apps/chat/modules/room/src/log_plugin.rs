//! Face-only `RoomLogPlugin` (`chat-room`): owns the room's O(1) core state, per-entry versioned
//! log persistence, ordered `delivered` and `shown` families, derived `RoomRoster`,
//! `InvitationsForMe`, and `UnreadCount`, and the named catch-up timer
//! `funga_stroma::after("anti_entropy", ...)` / `funga_stroma::cancel_timer("anti_entropy")`.
//!
//! Crash-restart idempotency (decide in one handler, act in the next):
//! - No `booted` guard in host state: `ensure_hydrated` runs whenever `Local<LogCache>::hydrated`
//!   is `false` (both cold fresh-runtime boot and in-place restart), reconciling `next_seq`,
//!   `delivered_fam`, `shown_fam`, `pending_decide`, and outboxes against durable storage.
//! - Every own-event command (`Send`, `Invite`, `Join`, `Leave`, `AttText`, `InjectAttClaim`,
//!   `InjectPostLeave`) is split into:
//!   1. `Decide*` (validates and checks `net_check_rel_cap`; settles `seq`/`lam`/`ev` into
//!      `st.pending_decide` and commits `st.next_seq = seq + 1` with no external writes yet),
//!   2. `PersistDecided` (executes the single idempotent `store/Put`, commits `delivered_fam` and
//!      `shown_fam`, enqueues outbound wire frames into `st.wire_outbox`, and returns `Recorded`
//!      before any wire send), and
//!   3. one-way `LogActCmd::Flush` (drains `st.persist_outbox` and `st.wire_outbox` one idempotent
//!      await per handler turn; survives both in-place and cold restart without reusing sequence
//!      numbers or reporting a false crash error after delivery).
//! - `Local<LogCache>` stores only `EventId` sets (no message bodies in guest RAM); catch-up
//!   `Advert` replies read missing `Event`s on demand from host-owned `delivered_fam.get(&id)`.

use crate::logic;
use chat_proto::{
    AttDisplayState, AttachmentDesc, BareSignedEvent, CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE,
    CRYPTO_MUTANT_ADMIT_STRANGER_EVENT, CRYPTO_MUTANT_SEND_AWAY_BODY, CRYPTO_MUTANT_STORE_AWAY_BODY, CmdOutcome,
    CryptoBridgeResp, CryptoRoomBridge, CryptoRoomCheckRelCap, CryptoRoomSend, DeliveredEvent, DisplayRow, Envelope,
    Event, EventBody, EventCryptoCheck, EventHdr, EventId, EventKind, FrameBody, HeldHeaderOnlyRow, InvitationsForMe,
    LOG_PREFIX, MAX_HELD_BYTES, MAX_TEXT_BYTES, META_UNREAD_KEY, MUTANT_PENDING_STALE, MUTANT_REWRITE_LOG,
    MUTANT_UNREAD_OWN, NetCheckRelCap, NetLinkState, NetSendFrame, NetSendOutcome, PeerId, PeerStatus,
    PersistedLogEntry, PersistedUnread, RefusalCounter, RefuseCode, RoomConfig, RoomId, RoomRoster, ShownAttState,
    ShownDisplayState, ShownEntry, ShownKey, ShownParentState, UnreadCount, log_entry_key,
};
use funga_stroma::{
    CallError, Codec, FamilyRead, FamilySlot, In, Inputs, Key, Local, Message, Out, Plugin, Read, Reply, Setup,
    SetupError, State, To, Watch,
};
use funga_trametes::{Get, KeyQuery, Put, Scan, decode_versioned, encode_versioned, read_versioned_soft};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::time::Duration;

// Plugin-internal types

/// Info about a newly shown valid text carrying an attachment descriptor (passed to `AttachmentPlugin`).
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct ShownAttInfo {
    pub id: EventId,
    pub shown_key: ShownKey,
    pub sender: PeerId,
    pub desc: AttachmentDesc,
}

/// Snapshot of log-layer diagnostic counters published privately to `RoomCoordinator` for `DebugRoomState`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "LogDebugSnap@1", key = ())]
pub struct LogDebugSnap {
    pub next_seq: u64,
    pub delivered_count: u64,
    pub held_count: u64,
    pub vc: BTreeMap<PeerId, u64>,
    pub leaves: BTreeMap<PeerId, u64>,
    pub family_sync_writes: u64,
    pub anti_entropy_ticks: u64,
    pub timer_errors: u64,
    pub store_corrupt: Option<String>,
    pub unread: u64,
    pub held_header_only: Vec<HeldHeaderOnlyRow>,
    pub need_body: Vec<EventId>,
    pub stored_bodies: Vec<EventId>,
    pub away_body_ids: Vec<EventId>,
    pub display: Vec<DisplayRow>,
}

/// Decided own-event waiting for its idempotent `store/Put` step (`Decide` -> `PersistDecided`).
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct PendingEvent {
    ev: Event,
    next_after: u64,
    targets: Vec<PeerId>,
    connected_at_decide: bool,
    mem_gen: u64,
    is_join: bool,
    is_leave: bool,
    att_root: Option<[u8; 32]>,
    att_n_chunks: Option<u64>,
}

const BODY_PREFIX: &str = "body/";

fn body_entry_key(id: &EventId) -> String {
    format!("{BODY_PREFIX}{}/{}", id.sender, id.seq)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "PersistedBodyUpgrade@1", key = ())]
struct PersistedBodyUpgrade {
    id: EventId,
    body: EventBody,
}

/// Idempotent log-entry persistence item drained by `on_log_act`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct PersistLogItem {
    ev: Event,
    own_next_seq: Option<u64>,
    body_upgrade_only: bool,
}

type StagedDelivery = (Vec<(PeerId, u64)>, Vec<ShownAttInfo>);

/// O(1) host-owned state for `RoomLogPlugin` (never holds text history: text payloads live in
/// `delivered_fam` on the host, keeping per-send serialization O(1) across 10,000+ sends).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "CoreState@2", key = ())]
struct RoomCoreState {
    store_corrupt: Option<String>,
    room_id: RoomId,
    self_id: PeerId,
    genesis: BTreeSet<PeerId>,
    peers: Vec<PeerId>,
    next_seq: u64,
    max_lam: u64,
    delivered_count: u64,
    vc: BTreeMap<PeerId, u64>,
    membership_events: BTreeMap<EventId, Event>,
    held: BTreeMap<EventId, logic::HeldEvent>,
    unread_stored: u64,
    last_connected: bool,
    last_link_epoch: u64,
    family_sync_writes: u64,
    anti_entropy_ticks: u64,
    timer_errors: u64,
    max_text_seq: BTreeMap<PeerId, u64>,
    anti_entropy_ms: u64,
    max_events_per_frame: u32,
    extended_features: bool,
    encrypted_mode: bool,
    halt_on_corrupt: bool,
    mutant_code: u8,
    crypto_mutant_code: u8,
    inc: u64,
    /// Encrypted mode only: delivered texts currently held header-only, mapped to
    /// `(ShownKey, reply_parent)`. Empty in normal rooms and bounded by absence/pending texts.
    header_only: BTreeMap<EventId, (ShownKey, Option<EventId>)>,
    /// Encrypted mode only (empty in honest rooms): delivered away texts that stored a body
    /// (non-empty only under `CRYPTO_MUTANT_STORE_AWAY_BODY`).
    away_body_ids: BTreeSet<EventId>,
    pending_decide: Option<PendingEvent>,
    persist_log_outbox: Vec<PersistLogItem>,
    persist_unread_dirty: Option<u64>,
    wire_outbox: Vec<Envelope>,
    lifecycle_announce_pending: bool,
}

/// Group-scoped lightweight guest index (compact interval-encoded `EventIdSet` and private
/// `key_ref` map; no message text bodies in guest RAM). Shared across `on_log_cmd` and `on_log_act`
/// and rebuilt fresh on cold boot and in-place restart.
#[derive(Default)]
struct LogCache {
    hydrated: bool,
    delivered_ids: logic::EventIdSet,
    shown_text_ids: logic::EventIdSet,
    /// Private per-attachment `key_ref` cache restored from durable `log/` (never exported).
    att_key_refs: BTreeMap<EventId, String>,
    boot_shown_atts: Vec<ShownAttInfo>,
    boot_is_fresh: bool,
    boot_is_restart: bool,
}

/// Maximum encoded bytes of `ShownAttInfo` entries returned in one boot portion between
/// `RoomLogPlugin`, `RoomCoordinator`, and `AttachmentPlugin` (`2 MiB`, well under the 8 MiB
/// message limit).
pub const BOOT_ATTS_PORTION_BYTES: usize = 2 * 1024 * 1024;

/// Slice `all[offset..]` into a single byte-bounded portion, returning `(portion, next_offset)`.
/// Always takes at least one item when `offset < all.len()` so a single large descriptor still
/// makes progress.
pub fn take_shown_atts_portion(
    all: &[ShownAttInfo],
    offset: usize,
    max_bytes: usize,
) -> (Vec<ShownAttInfo>, Option<usize>) {
    let Some(rest) = all.get(offset..) else {
        return (Vec::new(), None);
    };
    if rest.is_empty() {
        return (Vec::new(), None);
    }
    let mut out = Vec::new();
    let mut used = 0usize;
    for item in rest {
        let item_bytes = item.encoded_len().unwrap_or(512);
        if !out.is_empty() && max_bytes > 0 && used.saturating_add(item_bytes) > max_bytes {
            break;
        }
        used = used.saturating_add(item_bytes);
        out.push(item.clone());
    }
    let next = offset.saturating_add(out.len());
    let next_opt = (next < all.len()).then_some(next);
    (out, next_opt)
}

/// Commands accepted by `RoomLogPlugin` from `RoomCoordinator` (strictly private to this module).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "LogCmd@2", key = (), reply = LogReply)]
pub enum LogCmd {
    Boot,
    /// Fetch the next byte-bounded portion of `boot_shown_atts` starting at `offset`.
    BootShownAttsPortion {
        offset: usize,
    },
    SetInc {
        inc: u64,
    },
    ConfigUpdated(RoomConfig),
    DecideSend {
        text: String,
        reply: Option<EventId>,
    },
    DecideInvite {
        tgt: PeerId,
    },
    DecideJoin {
        inv: EventId,
    },
    DecideLeave,
    DecideSecondLeave,
    PrecheckAttText {
        text: String,
        reply: Option<EventId>,
    },
    CheckRelCapForText,
    DecideAttText {
        text: String,
        reply: Option<EventId>,
        desc: AttachmentDesc,
    },
    DecideInjectAttClaim {
        text: String,
        desc: AttachmentDesc,
    },
    DecideInjectPostLeave {
        text: String,
    },
    PersistDecided,
    CancelPendingDecide,
    InboundEvents {
        evs: Vec<Event>,
        event_checks: Vec<EventCryptoCheck>,
    },
    InboundAdvert {
        src: PeerId,
        vc: BTreeMap<PeerId, u64>,
        back: bool,
        need_body: Vec<EventId>,
    },
    LinkChanged {
        link: NetLinkState,
    },
    MarkRead,
    Catchup {
        target: PeerId,
    },
    CatchupAll,
    EmitAdverts,
    EmitLifecycleAnnounce,
    RequestAwayBody {
        id: EventId,
    },
    SendAwayBody {
        to: PeerId,
        id: EventId,
    },
    SendHeaderOnly {
        to: PeerId,
        id: EventId,
    },
    GetSnapshot,
    GetAttCtx {
        peer: PeerId,
        att: EventId,
    },
    AntiEntropyTick,
}

/// One-way follow-up action message draining `persist_outbox` and `wire_outbox`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "LogActCmd@1", key = (), reply = ())]
pub enum LogActCmd {
    Flush,
}

/// Result returned by `RoomLogPlugin` after committing atomically.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct LogReply {
    pub outcome: Option<CmdOutcome>,
    pub decided_id: Option<EventId>,
    pub decided_shown_key: Option<ShownKey>,
    pub need_act_flush: bool,
    pub room_id: RoomId,
    pub self_id: PeerId,
    pub peers: Vec<PeerId>,
    pub my_status: PeerStatus,
    pub roster: BTreeMap<PeerId, PeerStatus>,
    pub next_seq: u64,
    pub connected: bool,
    pub is_restart: bool,
    pub is_fresh_boot: bool,
    pub link_dropped: bool,
    pub link_reconnected: bool,
    pub link_epoch_bumped: bool,
    pub newly_delivered_texts: Vec<(PeerId, u64)>,
    pub newly_shown_atts: Vec<ShownAttInfo>,
    /// Next index into `boot_shown_atts` when boot restoration spans multiple byte-bounded portions.
    pub boot_shown_atts_next: Option<usize>,
    pub learned_left: Vec<PeerId>,
    pub self_left: bool,
    pub max_text_seq: BTreeMap<PeerId, u64>,
    pub store_corrupt: Option<String>,
    pub rel_cap_ok: bool,
    pub is_away_for_peer: bool,
}

#[derive(Inputs)]
struct LogDeps {
    cfg: Read<RoomConfig>,
    store_put: To<Put>,
    store_get: To<Get>,
    store_scan: To<Scan>,
    net_send: To<NetSendFrame>,
    net_check_rel_cap: To<NetCheckRelCap>,
    crypto_send: To<CryptoRoomSend>,
    crypto_check_rel_cap: To<CryptoRoomCheckRelCap>,
    crypto_bridge: To<CryptoRoomBridge>,
    net_link: Read<NetLinkState>,
    self_cmd: To<LogCmd>,
    act_cmd: To<LogActCmd>,
    delivered_fam: FamilySlot<DeliveredEvent>,
    shown_fam: FamilySlot<ShownEntry>,
}

/// Public face of `RoomLogPlugin` (handles only).
#[derive(Clone)]
pub struct RoomLogFace {
    pub cmd: To<LogCmd>,
    pub act: To<LogActCmd>,
    pub roster: Read<RoomRoster>,
    pub invitations_for_me: Read<InvitationsForMe>,
    pub unread: Read<UnreadCount>,
    pub debug: Read<LogDebugSnap>,
    pub delivered: FamilyRead<DeliveredEvent>,
    pub shown: FamilyRead<ShownEntry>,
}

/// Face-only `RoomLogPlugin` constructor wiring external handles.
pub struct RoomLogPlugin {
    pub cfg: Read<RoomConfig>,
    pub store_put: To<Put>,
    pub store_get: To<Get>,
    pub store_scan: To<Scan>,
    pub net_send: To<NetSendFrame>,
    pub net_check_rel_cap: To<NetCheckRelCap>,
    pub crypto_send: To<CryptoRoomSend>,
    pub crypto_check_rel_cap: To<CryptoRoomCheckRelCap>,
    pub crypto_bridge: To<CryptoRoomBridge>,
    pub net_link: Read<NetLinkState>,
}

impl Plugin for RoomLogPlugin {
    type Face = RoomLogFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let core_state = s.private_state::<RoomCoreState>(());
        let roster = s.state::<RoomRoster>(());
        let invitations_for_me = s.state::<InvitationsForMe>(());
        let unread = s.state::<UnreadCount>(());
        let debug_snap = s.private_state::<LogDebugSnap>(());

        let delivered_fam = s.family_slot::<DeliveredEvent>(());
        let shown_fam = s.family_slot::<ShownEntry>(());

        let cmd = s.private_message::<LogCmd>(());
        let act = s.private_message::<LogActCmd>(());

        let deps = LogDepsWiring {
            cfg: self.cfg,
            store_put: self.store_put,
            store_get: self.store_get,
            store_scan: self.store_scan,
            net_send: self.net_send,
            net_check_rel_cap: self.net_check_rel_cap,
            crypto_send: self.crypto_send,
            crypto_check_rel_cap: self.crypto_check_rel_cap,
            crypto_bridge: self.crypto_bridge,
            net_link: self.net_link,
            self_cmd: cmd,
            act_cmd: act,
            delivered_fam,
            shown_fam,
        };

        s.group(core_state)
            .local_default::<LogCache>()
            .on_with(cmd, on_log_cmd, deps)
            .on_with(act, on_log_act, deps);

        // Synchronous derived states from `RoomCoreState`.
        s.actor_to(derive_roster, core_state.read_only(), roster);
        s.actor_to(derive_invitations, core_state.read_only(), invitations_for_me);
        s.actor_to(derive_unread, core_state.read_only(), unread);
        s.actor_to(derive_log_debug, core_state.read_only(), debug_snap);

        // Watch config updates to keep the named catch-up timer in sync.
        s.actor(forward_cfg_watch, (self.cfg, cmd));

        Ok(RoomLogFace {
            cmd,
            act,
            roster: roster.read_only(),
            invitations_for_me: invitations_for_me.read_only(),
            unread: unread.read_only(),
            debug: debug_snap.read_only(),
            delivered: delivered_fam.read_only(),
            shown: shown_fam.read_only(),
        })
    }
}

// Derived views

fn status_of_mode(st: &RoomCoreState, q: &str) -> PeerStatus {
    if st.encrypted_mode {
        logic::status_of_encrypted(&st.membership_events, &st.genesis, q)
    } else {
        logic::status_of(&st.membership_events, &st.genesis, q)
    }
}

fn roster_of_mode(st: &RoomCoreState) -> BTreeMap<PeerId, PeerStatus> {
    if st.encrypted_mode {
        logic::roster_of_encrypted(&st.membership_events, &st.genesis, &st.peers)
    } else {
        logic::roster_of(&st.membership_events, &st.genesis, &st.peers)
    }
}

fn parent_state_for_encrypted(st: &RoomCoreState, reply: Option<&EventId>) -> ShownParentState {
    let Some(pid) = reply else {
        return ShownParentState::None;
    };
    if let Some((p_sk, _)) = st.header_only.get(pid)
        && logic::away_key(&st.membership_events, &st.genesis, &st.self_id, p_sk)
    {
        return ShownParentState::Placeholder;
    }
    ShownParentState::Shown
}

fn compute_need_body(st: &RoomCoreState) -> Vec<EventId> {
    if !st.encrypted_mode {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (id, (sk, _)) in &st.header_only {
        if logic::chain_joined_before_encrypted(&st.membership_events, &st.genesis, &sk.sender, sk.seq)
            && !logic::away_key(&st.membership_events, &st.genesis, &st.self_id, sk)
        {
            out.push(id.clone());
        }
    }
    out
}

fn derive_roster(st: Watch<RoomCoreState>) -> Out<RoomRoster> {
    RoomRoster {
        statuses: roster_of_mode(&st),
    }
}

fn derive_invitations(st: Watch<RoomCoreState>) -> Out<InvitationsForMe> {
    let pending = if st.store_corrupt.is_some() || st.self_id.is_empty() {
        Vec::new()
    } else if st.encrypted_mode {
        logic::invitations_for_me_encrypted(&st.membership_events, &st.genesis, &st.self_id)
    } else {
        logic::invitations_for_me(
            &st.membership_events,
            &st.genesis,
            &st.self_id,
            st.mutant_code == MUTANT_PENDING_STALE,
        )
    };
    InvitationsForMe { pending }
}

fn derive_unread(st: Watch<RoomCoreState>) -> Out<UnreadCount> {
    let my_status = status_of_mode(&st, &st.self_id);
    let count = if st.store_corrupt.is_none() && my_status == PeerStatus::J {
        st.unread_stored
    } else {
        0
    };
    UnreadCount { count }
}

fn derive_log_debug(st: Watch<RoomCoreState>) -> Out<LogDebugSnap> {
    let my_status = status_of_mode(&st, &st.self_id);
    let leaves = if st.encrypted_mode {
        logic::leaves_map_encrypted(&st.membership_events, &st.genesis, &st.peers)
    } else {
        logic::leaves_map(&st.membership_events, &st.peers)
    };

    // O(1) in message count: only header-only (away/pending) texts and rare away-body-mutant IDs
    // live here; `stored_bodies` and `display` are reconstructed on the host from the already-exported
    // `Delivered@1` and `Shown@1` families plus `held_header_only` (`chat_proto::derive_debug_display_views`).
    let (held_header_only, need_body, stored_bodies, away_body_ids, display) = if st.encrypted_mode {
        let mut hho = Vec::new();
        let mut nb = Vec::new();
        for (id, (sk, _)) in &st.header_only {
            if !logic::chain_joined_before_encrypted(&st.membership_events, &st.genesis, &sk.sender, sk.seq) {
                continue;
            }
            let is_away = logic::away_key(&st.membership_events, &st.genesis, &st.self_id, sk);
            if is_away {
                hho.push(HeldHeaderOnlyRow {
                    id: id.clone(),
                    own_absence: true,
                    display_state: ShownDisplayState::Away,
                });
            } else {
                nb.push(id.clone());
            }
        }
        let away_body_ids: Vec<EventId> = st.away_body_ids.iter().cloned().collect();
        (hho, nb, Vec::new(), away_body_ids, Vec::new())
    } else {
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new())
    };

    LogDebugSnap {
        next_seq: if st.store_corrupt.is_some() {
            0
        } else {
            st.next_seq.max(1)
        },
        delivered_count: st.delivered_count,
        held_count: st.held.len() as u64,
        vc: st.vc.clone(),
        leaves,
        family_sync_writes: st.family_sync_writes,
        anti_entropy_ticks: st.anti_entropy_ticks,
        timer_errors: st.timer_errors,
        store_corrupt: st.store_corrupt.clone(),
        unread: if st.store_corrupt.is_none() && my_status == PeerStatus::J {
            st.unread_stored
        } else {
            0
        },
        held_header_only,
        need_body,
        stored_bodies,
        away_body_ids,
        display,
    }
}

fn forward_cfg_watch(cfg: Watch<RoomConfig>, cmd: To<LogCmd>) {
    if cfg.peer_id.is_empty() {
        return;
    }
    let msg = LogCmd::ConfigUpdated((*cfg).clone());
    match cmd.try_send(msg.clone()) {
        Ok(()) => {}
        Err(CallError::Full) => {
            let _ = funga_stroma::after("log_cfg_retry", Duration::from_millis(20), cmd, msg);
        }
        Err(e) => {
            funga_stroma::log(&format!("chat-room/log: failed to forward ConfigUpdated: {e}"));
        }
    }
}

// Helpers

fn initial_shown_att(desc: &AttachmentDesc) -> ShownAttState {
    ShownAttState {
        root: desc.root,
        size: desc.size,
        n_chunks: desc.n_chunks,
        chunk_size: desc.chunk_size,
        name: desc.name.clone(),
        mime: desc.mime.clone(),
        state: AttDisplayState::Pending,
        k: 0,
        reason: None,
    }
}

fn is_live_connected(st: &RoomCoreState, deps: &LogDeps) -> bool {
    deps.net_link
        .get()
        .ok()
        .flatten()
        .map(|l| l.connected)
        .unwrap_or(st.last_connected)
}

fn scrub_event_for_export(ev: &Event) -> Event {
    let mut out = ev.clone();
    if let Some(ref mut body) = out.body
        && let Some(ref mut att) = body.attachment
    {
        att.key_ref.clear();
    }
    out
}

fn restore_att_key_ref(cache: &LogCache, id: &EventId, ev: &mut Event) {
    if let Some(ref mut body) = ev.body
        && let Some(ref mut att) = body.attachment
        && att.key_ref.is_empty()
        && let Some(kr) = cache.att_key_refs.get(id)
    {
        att.key_ref = kr.clone();
    }
}

async fn fetch_event_with_key_ref(deps: &LogDeps, cache: &LogCache, id: &EventId) -> Option<Event> {
    let mut ev = deps.delivered_fam.try_get(id).await.ok().flatten().map(|de| de.event)?;
    restore_att_key_ref(cache, id, &mut ev);
    Some(ev)
}

async fn load_existing_delivered_ids(deps: &LogDeps) -> Result<logic::EventIdSet, CallError> {
    const PAGE: usize = 512;
    let mut ids = logic::EventIdSet::default();
    let mut start: Bound<EventId> = Bound::Unbounded;
    loop {
        let batch = deps
            .delivered_fam
            .try_keys_limited((start.clone(), Bound::Unbounded), PAGE)
            .await?;
        let n = batch.len();
        let last = batch.last().cloned();
        for id in batch {
            ids.insert(id);
        }
        if n < PAGE {
            break;
        }
        let Some(lk) = last else {
            break;
        };
        start = Bound::Excluded(lk);
    }
    Ok(ids)
}

async fn load_existing_shown_ids(deps: &LogDeps) -> Result<logic::EventIdSet, CallError> {
    const PAGE: usize = 512;
    let mut ids = logic::EventIdSet::default();
    let mut start: Bound<ShownKey> = Bound::Unbounded;
    loop {
        let batch = deps
            .shown_fam
            .try_keys_limited((start.clone(), Bound::Unbounded), PAGE)
            .await?;
        let n = batch.len();
        let last = batch.last().cloned();
        for sk in batch {
            ids.insert_parts(&sk.sender, sk.seq);
        }
        if n < PAGE {
            break;
        }
        let Some(lk) = last else {
            break;
        };
        start = Bound::Excluded(lk);
    }
    Ok(ids)
}

async fn prefetch_advert_events(
    deps: &LogDeps,
    cache: &LogCache,
    req_is_joined: bool,
    req_vc: &BTreeMap<PeerId, u64>,
    req_need_body: &[EventId],
) -> BTreeMap<EventId, Event> {
    // Each delivered event carries up to `MAX_TEXT_BYTES` (64 KiB) + headers/proofs; 32 entries
    // stay well below the 8 MiB message limit per family range read.
    const PAGE: usize = 32;
    let mut out: BTreeMap<EventId, Event> = BTreeMap::new();
    if req_is_joined {
        let mut sender_spans: BTreeMap<PeerId, (u64, u64)> = BTreeMap::new();
        cache.delivered_ids.for_each_above_vc(req_vc, |sender, seq| {
            sender_spans
                .entry(sender.to_string())
                .and_modify(|(lo, hi)| {
                    *lo = (*lo).min(seq);
                    *hi = (*hi).max(seq);
                })
                .or_insert((seq, seq));
        });
        for (sender, (lo, hi)) in sender_spans {
            let mut start = Bound::Included(EventId::new(sender.clone(), lo));
            let end = Bound::Included(EventId::new(sender.clone(), hi));
            loop {
                let Ok(batch) = deps
                    .delivered_fam
                    .try_range_values_limited((start.clone(), end.clone()), PAGE)
                    .await
                else {
                    break;
                };
                let n = batch.len();
                let mut last_id: Option<EventId> = None;
                for (id, de) in batch {
                    let mut ev = de.event;
                    restore_att_key_ref(cache, &id, &mut ev);
                    last_id = Some(id.clone());
                    out.insert(id, ev);
                }
                if n < PAGE {
                    break;
                }
                let Some(lid) = last_id else {
                    break;
                };
                start = Bound::Excluded(lid);
            }
        }
    }
    for req_id in req_need_body {
        if !out.contains_key(req_id)
            && let Some(ev) = fetch_event_with_key_ref(deps, cache, req_id).await
        {
            out.insert(req_id.clone(), ev);
        }
    }
    out
}

async fn sync_room_meta_to_crypto(st: &RoomCoreState, deps: &LogDeps) {
    if !st.encrypted_mode || st.self_id.is_empty() {
        return;
    }
    let my_status = status_of_mode(st, &st.self_id);
    let is_member_or_left = matches!(my_status, PeerStatus::J | PeerStatus::L);
    let my_admission_proof = if is_member_or_left {
        logic::build_my_admission_proof(&st.membership_events, &st.genesis, &st.self_id)
    } else {
        Vec::new()
    };
    let vc = logic::vc_for_advert(&st.vc, &st.peers);
    let need_body = compute_need_body(st);
    // Best-effort sibling sync: do not propagate a transient `"crypto"` restart crash into a
    // `"room"` state rollback after `"room"` has already persisted its own durable log.
    let _ = deps
        .crypto_bridge
        .ask(CryptoRoomBridge::SyncRoomMeta {
            my_admission_proof,
            vc,
            need_body,
            inc: st.inc.max(1),
            is_member_or_left,
        })
        .await;
}

async fn record_refusal_counter(st: &RoomCoreState, deps: &LogDeps, counter: RefusalCounter) {
    if st.encrypted_mode {
        let _ = deps
            .crypto_bridge
            .ask(CryptoRoomBridge::RecordCounter { counter })
            .await;
    }
}

fn build_base_reply(st: &RoomCoreState, deps: &LogDeps) -> LogReply {
    let my_status = status_of_mode(st, &st.self_id);
    LogReply {
        outcome: None,
        decided_id: None,
        decided_shown_key: None,
        need_act_flush: !st.persist_log_outbox.is_empty()
            || st.persist_unread_dirty.is_some()
            || !st.wire_outbox.is_empty()
            || st.lifecycle_announce_pending,
        room_id: st.room_id.clone(),
        self_id: st.self_id.clone(),
        peers: st.peers.clone(),
        my_status,
        roster: roster_of_mode(st),
        next_seq: st.next_seq.max(1),
        connected: is_live_connected(st, deps),
        is_restart: false,
        is_fresh_boot: false,
        link_dropped: false,
        link_reconnected: false,
        link_epoch_bumped: false,
        newly_delivered_texts: Vec::new(),
        newly_shown_atts: Vec::new(),
        boot_shown_atts_next: None,
        learned_left: Vec::new(),
        self_left: false,
        max_text_seq: st.max_text_seq.clone(),
        store_corrupt: st.store_corrupt.clone(),
        rel_cap_ok: true,
        is_away_for_peer: false,
    }
}

fn arm_anti_entropy_timer(st: &mut RoomCoreState, deps: &LogDeps) {
    if let Err(e) = funga_stroma::after(
        "anti_entropy",
        Duration::from_millis(st.anti_entropy_ms),
        deps.self_cmd,
        LogCmd::AntiEntropyTick,
    ) {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/log({}): funga_stroma::after(\"anti_entropy\") failed: {e}",
            st.room_id
        ));
    }
}

fn cancel_anti_entropy_timer(st: &mut RoomCoreState) {
    if let Err(e) = funga_stroma::cancel_timer("anti_entropy") {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/log({}): funga_stroma::cancel_timer(\"anti_entropy\") failed: {e}",
            st.room_id
        ));
    }
}

fn sync_anti_entropy_timer(st: &mut RoomCoreState, deps: &LogDeps) {
    let my_status = status_of_mode(st, &st.self_id);
    if st.anti_entropy_ms > 0 && st.store_corrupt.is_none() && my_status != PeerStatus::L {
        arm_anti_entropy_timer(st, deps);
    } else {
        cancel_anti_entropy_timer(st);
    }
}

fn arm_log_act_retry(deps: &LogDeps) {
    let _ = funga_stroma::after(
        "log_act_retry",
        Duration::from_millis(20),
        deps.act_cmd,
        LogActCmd::Flush,
    );
}

fn trigger_act_flush(st: &RoomCoreState, deps: &LogDeps) {
    if !st.persist_log_outbox.is_empty()
        || st.persist_unread_dirty.is_some()
        || !st.wire_outbox.is_empty()
        || st.lifecycle_announce_pending
    {
        match deps.act_cmd.try_send(LogActCmd::Flush) {
            Ok(()) => {}
            Err(CallError::Full) => arm_log_act_retry(deps),
            Err(e) => {
                funga_stroma::log(&format!(
                    "chat-room/log({}): LogActCmd::Flush try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }
}

/// If a previous `Decide*` committed `pending_decide` and `PersistDecided` was refused before
/// persisting (e.g. transient `CallError::Full`), roll back `next_seq` so the caller's retry
/// does not leave a sequence gap.
fn discard_unpersisted_pending(st: &mut RoomCoreState, cache: &LogCache) {
    if let Some(stale) = st.pending_decide.take()
        && !cache.delivered_ids.contains(&stale.ev.id())
        && st.next_seq == stale.next_after
    {
        st.next_seq = stale.ev.hdr.seq;
    }
}

fn enqueue_adverts_to_all(st: &mut RoomCoreState) {
    let vc = if st.extended_features || st.encrypted_mode {
        logic::vc_for_advert(&st.vc, &st.peers)
    } else {
        st.vc.clone()
    };
    let body = FrameBody::Advert {
        vc,
        back: false,
        inc: if st.encrypted_mode { st.inc.max(1) } else { 0 },
        ctr: 0,
        need_body: compute_need_body(st),
    };
    for target in &st.peers {
        if target != &st.self_id {
            st.wire_outbox
                .push(Envelope::pack(&st.room_id, &st.self_id, target, &body));
        }
    }
}

async fn persist_log_entry(deps: &LogDeps, ev: &Event, own_next_seq: Option<u64>) -> Result<bool, CallError> {
    let key = log_entry_key(&ev.id());
    let rec = PersistedLogEntry::from_event(ev.clone(), own_next_seq);
    let bytes = encode_versioned(&rec);
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

async fn persist_body_upgrade(deps: &LogDeps, ev: &Event) -> Result<bool, CallError> {
    let Some(ref body) = ev.body else {
        return Ok(true);
    };
    let id = ev.id();
    let key = body_entry_key(&id);
    let rec = PersistedBodyUpgrade { id, body: body.clone() };
    let bytes = encode_versioned(&rec);
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

async fn persist_unread(deps: &LogDeps, unread: u64) -> Result<bool, CallError> {
    let key = META_UNREAD_KEY.to_string();
    let rec = PersistedUnread { unread };
    let bytes = encode_versioned(&rec);
    Ok(deps.store_put.ask(Put { key, val: bytes }).await?.is_stored())
}

/// Hydrate `LogCache` and reconcile host-owned `RoomCoreState` with durable storage.
/// Runs on every fresh instantiation (both cold boot and in-place restart; no `booted` guard in host state).
///
/// Returns `(is_cold_boot, is_restart, restored_shown_atts)`.
async fn ensure_hydrated(
    st: &mut RoomCoreState,
    deps: &LogDeps,
    cache: &mut LogCache,
) -> Result<(bool, bool, Vec<ShownAttInfo>), CallError> {
    if cache.hydrated {
        return Ok((false, false, Vec::new()));
    }

    let is_cold_boot = st.self_id.is_empty();
    let cfg = deps.cfg.get()?.unwrap_or_default();
    if !cfg.peer_id.is_empty() {
        st.room_id = cfg.room_id.clone();
        st.self_id = cfg.peer_id.clone();
        st.genesis = cfg.genesis.iter().cloned().collect();
        st.peers = cfg.peers.clone();
        st.anti_entropy_ms = cfg.anti_entropy_ms;
        st.max_events_per_frame = cfg.max_events_per_frame;
        st.extended_features = cfg.extended_features;
        st.encrypted_mode = cfg.encrypted_mode;
        st.halt_on_corrupt = cfg.halt_on_corrupt;
        st.mutant_code = cfg.mutant_code;
        st.crypto_mutant_code = cfg.crypto_mutant_code;
    }

    // Sticky corrupt-store latch does not clear on in-place restart.
    if let Some(reason) = st.store_corrupt.clone() {
        cancel_anti_entropy_timer(st);
        if st.halt_on_corrupt {
            funga_stroma::halt_failed(&reason);
        }
        cache.hydrated = true;
        return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
    }

    if is_cold_boot {
        let link = deps.net_link.get()?.unwrap_or_default();
        st.last_connected = link.connected;
        st.last_link_epoch = link.epoch;
    }

    let mut delivered_ids = logic::EventIdSet::default();
    let mut text_ids = logic::EventIdSet::default();
    let mut shown_text_ids = logic::EventIdSet::default();

    // On in-process restart (`!is_cold_boot`), snapshot committed host family keys once
    // before staging any writes (compact `EventIdSet`, O(1) RAM per sender).
    let (existing_delivered_ids, existing_shown_ids) = if is_cold_boot {
        (logic::EventIdSet::default(), logic::EventIdSet::default())
    } else {
        (
            load_existing_delivered_ids(deps).await?,
            load_existing_shown_ids(deps).await?,
        )
    };

    // 1a. Load encrypted-mode persisted body upgrades first (`body/<sender>/<seq>`, stored
    //     separately from `log/`; empty in normal rooms so O(upgrades)). Each entry can hold up to
    //     `MAX_TEXT_BYTES` (64 KiB), so scan 32 rows/page to keep every reply well below 8 MiB.
    const BODY_SCAN_PAGE: u32 = 32;
    let mut upgrades: BTreeMap<EventId, EventBody> = BTreeMap::new();
    if st.encrypted_mode {
        let body_entries = match crate::store_scan_prefix_all(deps.store_scan, BODY_PREFIX, BODY_SCAN_PAGE).await? {
            Ok(entries) => entries,
            Err(err) => {
                latch_corrupt(st, deps, cache, format!("corrupt body store scan: {err}")).await;
                cache.hydrated = true;
                return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
            }
        };
        for (key, bytes) in body_entries {
            match decode_versioned::<PersistedBodyUpgrade>(&key, &bytes) {
                Ok(rec) => {
                    upgrades.insert(rec.id, rec.body);
                }
                Err(err) => {
                    latch_corrupt(st, deps, cache, format!("corrupt body upgrade at `{key}`: {err}")).await;
                    cache.hydrated = true;
                    return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
                }
            }
        }
    }

    // 1b. Stream durable `log/` entries page-by-page (32 rows/page) so 10,000+ messages never
    //     materialize all raw bytes simultaneously and even worst-case 64 KiB text rows stay
    //     well below the 8 MiB single-message limit per `Scan` reply.
    st.vc.clear();
    st.membership_events.clear();
    st.max_text_seq.clear();
    st.header_only.clear();
    st.away_body_ids.clear();
    let mut att_key_refs: BTreeMap<EventId, String> = BTreeMap::new();
    let mut stored_next_seq: u64 = 1;
    let mut highest_own_seq: u64 = 0;

    const HYDRATE_PAGE: u32 = 32;
    let mut query = KeyQuery::prefix(LOG_PREFIX);
    loop {
        let batch = match deps
            .store_scan
            .ask(Scan {
                query: query.clone(),
                limit: HYDRATE_PAGE,
            })
            .await?
        {
            Ok(b) => b,
            Err(err) => {
                latch_corrupt(st, deps, cache, format!("corrupt store scan failed: {err}")).await;
                cache.hydrated = true;
                return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
            }
        };
        let page_len = batch.len();
        let last_key = batch.last().map(|(k, _)| k.clone());

        for (key, raw) in batch {
            // Decode via `decode_versioned` so `latch_corrupt` can clear any partial rows
            // already exported to `Delivered@1`/`Shown@1` before calling `funga_stroma::halt_failed` when
            // `st.halt_on_corrupt` is true.
            match decode_versioned::<PersistedLogEntry>(&key, &raw) {
                Ok(rec) => {
                    if let Some(ns) = rec.own_next_seq {
                        stored_next_seq = stored_next_seq.max(ns);
                    }
                    let mut ev = rec.into_event();
                    let id = ev.id();
                    if ev.hdr.sender == st.self_id {
                        highest_own_seq = highest_own_seq.max(ev.hdr.seq);
                    }
                    let mut upgraded_body = false;
                    if st.encrypted_mode
                        && ev.body.is_none()
                        && let Some(body) = upgrades.get(&id).cloned()
                    {
                        ev.body = Some(body);
                        ev.nb = false;
                        upgraded_body = true;
                    }
                    st.max_lam = st.max_lam.max(ev.hdr.lam);
                    if ev.hdr.kind == EventKind::Text {
                        text_ids.insert_parts(&ev.hdr.sender, ev.hdr.seq);
                        let entry = st.max_text_seq.entry(ev.hdr.sender.clone()).or_insert(0);
                        *entry = (*entry).max(ev.hdr.seq);
                        if st.encrypted_mode {
                            if ev.body.is_none() {
                                st.header_only
                                    .insert(id.clone(), (ev.shown_key(), ev.hdr.reply.clone()));
                            }
                            if let Some(desc) = ev.attachment_desc()
                                && !desc.key_ref.is_empty()
                            {
                                att_key_refs.insert(id.clone(), desc.key_ref.clone());
                            }
                        }
                    }
                    logic::insert_delivered(&mut delivered_ids, &mut st.membership_events, &mut st.vc, &ev);
                    if is_cold_boot || upgraded_body || !existing_delivered_ids.contains(&id) {
                        let export_ev = if st.encrypted_mode {
                            scrub_event_for_export(&ev)
                        } else {
                            ev
                        };
                        deps.delivered_fam.put(id, DeliveredEvent { event: export_ev })?;
                        st.family_sync_writes = st.family_sync_writes.saturating_add(1);
                    }
                }
                Err(err) => {
                    latch_corrupt(st, deps, cache, format!("corrupt store entry at `{key}`: {err}")).await;
                    cache.hydrated = true;
                    return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
                }
            }
        }

        if page_len < HYDRATE_PAGE as usize {
            break;
        }
        if let Some(lk) = last_key {
            query = query.after(&lk);
        } else {
            break;
        }
    }

    // 2. Read persisted `unread` (versioned; soft decode so `latch_corrupt` clears any
    //    hydrated `Delivered@1`/`Shown@1` rows before halting when `st.halt_on_corrupt` is true).
    let ukey = META_UNREAD_KEY;
    let stored_unread = match read_versioned_soft::<PersistedUnread>(deps.store_get, ukey).await {
        Ok(None) => 0u64,
        Ok(Some(rec)) => rec.unread,
        Err(err) => {
            latch_corrupt(st, deps, cache, format!("corrupt store entry at `{ukey}`: {err}")).await;
            cache.hydrated = true;
            return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
        }
    };
    if is_cold_boot {
        st.unread_stored = stored_unread;
    }

    // 3. Also include any in-memory events that were committed to `delivered_fam` right before a
    //    `ModRestart` crash while still queued in `st.persist_log_outbox` (e.g., inbound events!).
    if !is_cold_boot {
        for item in &st.persist_log_outbox {
            if let Some(ns) = item.own_next_seq {
                stored_next_seq = stored_next_seq.max(ns);
            }
            if item.ev.hdr.sender == st.self_id {
                highest_own_seq = highest_own_seq.max(item.ev.hdr.seq);
            }
            let id = item.ev.id();
            if item.ev.hdr.kind == EventKind::Text {
                text_ids.insert_parts(&item.ev.hdr.sender, item.ev.hdr.seq);
                if st.encrypted_mode {
                    if let Some(ref body) = item.ev.body {
                        upgrades.insert(id.clone(), body.clone());
                        st.header_only.remove(&id);
                    } else if !delivered_ids.contains(&id) {
                        st.header_only
                            .insert(id.clone(), (item.ev.shown_key(), item.ev.hdr.reply.clone()));
                    }
                    if let Some(desc) = item.ev.attachment_desc()
                        && !desc.key_ref.is_empty()
                    {
                        att_key_refs.insert(id.clone(), desc.key_ref.clone());
                    }
                }
            }
            let was_new = !delivered_ids.contains(&id);
            if was_new {
                st.max_lam = st.max_lam.max(item.ev.hdr.lam);
                if item.ev.hdr.kind == EventKind::Text {
                    let entry = st.max_text_seq.entry(item.ev.hdr.sender.clone()).or_insert(0);
                    *entry = (*entry).max(item.ev.hdr.seq);
                }
                logic::insert_delivered(&mut delivered_ids, &mut st.membership_events, &mut st.vc, &item.ev);
                if !existing_delivered_ids.contains(&id) {
                    let export_ev = if st.encrypted_mode {
                        scrub_event_for_export(&item.ev)
                    } else {
                        item.ev.clone()
                    };
                    deps.delivered_fam.put(id, DeliveredEvent { event: export_ev })?;
                    st.family_sync_writes = st.family_sync_writes.saturating_add(1);
                }
            } else if st.encrypted_mode && item.ev.body.is_some() {
                // Upgraded body still waiting in persist_log_outbox across ModRestart
                let export_ev = scrub_event_for_export(&item.ev);
                deps.delivered_fam.put(id, DeliveredEvent { event: export_ev })?;
                st.family_sync_writes = st.family_sync_writes.saturating_add(1);
            }
        }
    }

    let store_next = stored_next_seq.max(highest_own_seq.saturating_add(1)).max(1);

    // 4. Reconcile any `pending_decide` from an interrupted `Decide` -> `PersistDecided` boundary:
    //    - If the decided event IS already in durable storage, finish its family + wire delivery
    //      and advance `next_seq = max(next_seq, pending.next_after, store_next)`.
    //    - If the decided event is not in durable storage, nothing was persisted or sent on wire,
    //      so discard `pending_decide` and restore `next_seq = store_next` (no sequence gap).
    if let Some(pending) = st.pending_decide.take() {
        if delivered_ids.contains(&pending.ev.id()) {
            st.next_seq = st.next_seq.max(pending.next_after).max(store_next);
            if pending.is_leave {
                st.held.clear();
                if st.unread_stored != 0 {
                    st.unread_stored = 0;
                    st.persist_unread_dirty = Some(0);
                }
            }
            if st.encrypted_mode
                && pending.ev.hdr.kind == EventKind::Invite
                && let Some(ref card) = pending.ev.hdr.card
            {
                let _ = deps
                    .crypto_bridge
                    .ask(CryptoRoomBridge::LearnPeerKey { ka: card.clone() })
                    .await;
            }
            if pending.connected_at_decide && is_live_connected(st, deps) {
                let body = FrameBody::Events {
                    evs: vec![pending.ev],
                    more: false,
                };
                for target in &pending.targets {
                    st.wire_outbox
                        .push(Envelope::pack(&st.room_id, &st.self_id, target, &body));
                }
                if pending.is_join {
                    if st.encrypted_mode {
                        st.lifecycle_announce_pending = true;
                    } else {
                        enqueue_adverts_to_all(st);
                    }
                }
            }
        } else {
            st.next_seq = store_next;
        }
    } else {
        st.next_seq = store_next;
    }

    st.delivered_count = delivered_ids.len() as u64;

    // 5. Pass 2: stream `shown_fam` sync & `shown_text_ids` in 256-row store pages (O(256) guest
    //    peak RAM and O(N/256) awaits now that `membership_events` & `header_only` are complete).
    let mut restored_atts = Vec::new();
    if !text_ids.is_empty() {
        let mut seen_pass2 = logic::EventIdSet::default();
        if !is_cold_boot {
            let outbox_text_evs: Vec<Event> = st
                .persist_log_outbox
                .iter()
                .filter(|item| item.ev.hdr.kind == EventKind::Text)
                .map(|item| item.ev.clone())
                .collect();
            for mut ev in outbox_text_evs {
                let id = ev.id();
                if !seen_pass2.insert(id.clone()) {
                    continue;
                }
                if st.encrypted_mode
                    && ev.body.is_none()
                    && let Some(body) = upgrades.get(&id).cloned()
                {
                    ev.body = Some(body);
                    ev.nb = false;
                }
                hydrate_pass2_text_event(
                    st,
                    deps,
                    &mut Pass2State {
                        is_cold_boot,
                        existing_shown_ids: &existing_shown_ids,
                        att_key_refs: &att_key_refs,
                        shown_text_ids: &mut shown_text_ids,
                        restored_atts: &mut restored_atts,
                    },
                    &ev,
                )?;
            }
        }

        let mut query2 = KeyQuery::prefix(LOG_PREFIX);
        loop {
            let batch = match deps
                .store_scan
                .ask(Scan {
                    query: query2.clone(),
                    limit: HYDRATE_PAGE,
                })
                .await?
            {
                Ok(b) => b,
                Err(err) => {
                    latch_corrupt(st, deps, cache, format!("corrupt store pass-2 scan failed: {err}")).await;
                    cache.hydrated = true;
                    return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
                }
            };
            let page_len = batch.len();
            let last_key = batch.last().map(|(k, _)| k.clone());

            for (key, raw) in batch {
                match decode_versioned::<PersistedLogEntry>(&key, &raw) {
                    Ok(rec) => {
                        let mut ev = rec.into_event();
                        if ev.hdr.kind != EventKind::Text {
                            continue;
                        }
                        let id = ev.id();
                        if !seen_pass2.insert(id.clone()) {
                            continue;
                        }
                        if st.encrypted_mode
                            && ev.body.is_none()
                            && let Some(body) = upgrades.get(&id).cloned()
                        {
                            ev.body = Some(body);
                            ev.nb = false;
                        }
                        hydrate_pass2_text_event(
                            st,
                            deps,
                            &mut Pass2State {
                                is_cold_boot,
                                existing_shown_ids: &existing_shown_ids,
                                att_key_refs: &att_key_refs,
                                shown_text_ids: &mut shown_text_ids,
                                restored_atts: &mut restored_atts,
                            },
                            &ev,
                        )?;
                    }
                    Err(err) => {
                        latch_corrupt(st, deps, cache, format!("corrupt store pass-2 entry at `{key}`: {err}")).await;
                        cache.hydrated = true;
                        return Ok((is_cold_boot, cfg.is_restart, Vec::new()));
                    }
                }
            }

            if page_len < HYDRATE_PAGE as usize {
                break;
            }
            if let Some(lk) = last_key {
                query2 = query2.after(&lk);
            } else {
                break;
            }
        }
    }

    // Sort restored shown attachments in canonical `shown_key` order
    restored_atts.sort_by(|a, b| a.shown_key.cmp(&b.shown_key));

    cache.delivered_ids = delivered_ids;
    cache.shown_text_ids = shown_text_ids;
    cache.att_key_refs = att_key_refs;
    cache.boot_shown_atts = restored_atts.clone();
    cache.boot_is_fresh = is_cold_boot;
    cache.boot_is_restart = cfg.is_restart;
    cache.hydrated = true;

    // Arm named periodic catch-up timer if enabled (`funga_stroma::after("anti_entropy", ...)`)
    sync_anti_entropy_timer(st, deps);

    // If any outbox items survived a `ModRestart` crash, trigger one-way flush immediately!
    trigger_act_flush(st, deps);

    Ok((is_cold_boot, cfg.is_restart, restored_atts))
}

struct Pass2State<'a> {
    is_cold_boot: bool,
    existing_shown_ids: &'a logic::EventIdSet,
    att_key_refs: &'a BTreeMap<EventId, String>,
    shown_text_ids: &'a mut logic::EventIdSet,
    restored_atts: &'a mut Vec<ShownAttInfo>,
}

fn hydrate_pass2_text_event(
    st: &mut RoomCoreState,
    deps: &LogDeps,
    p2: &mut Pass2State<'_>,
    ev: &Event,
) -> Result<(), CallError> {
    let id = ev.id();
    if st.encrypted_mode {
        let is_away = logic::away_text(&st.membership_events, &st.genesis, &st.self_id, ev);
        let has_body = ev.body.is_some();
        if has_body && is_away {
            st.away_body_ids.insert(id.clone());
        }
        if logic::is_valid_text_encrypted(&st.membership_events, &st.genesis, ev) && (has_body || !is_away) {
            p2.shown_text_ids.insert_parts(&ev.hdr.sender, ev.hdr.seq);
            let sk = ev.shown_key();
            if p2.is_cold_boot || !p2.existing_shown_ids.contains(&id) {
                let shown_att = ev.attachment_desc().map(initial_shown_att);
                let parent = parent_state_for_encrypted(st, ev.hdr.reply.as_ref());
                let entry = ShownEntry::from_event_with_parent(ev, shown_att, parent);
                deps.shown_fam.put(sk.clone(), entry)?;
                st.family_sync_writes = st.family_sync_writes.saturating_add(1);
            }
            if let Some(mut desc) = ev.attachment_desc().cloned() {
                if desc.key_ref.is_empty()
                    && let Some(kr) = p2.att_key_refs.get(&id)
                {
                    desc.key_ref = kr.clone();
                }
                p2.restored_atts.push(ShownAttInfo {
                    id,
                    shown_key: sk,
                    sender: ev.hdr.sender.clone(),
                    desc,
                });
            }
        }
    } else if logic::is_shown_text(&st.membership_events, &st.genesis, ev) {
        p2.shown_text_ids.insert_parts(&ev.hdr.sender, ev.hdr.seq);
        let sk = ev.shown_key();
        if p2.is_cold_boot || !p2.existing_shown_ids.contains(&id) {
            let shown_att = ev.attachment_desc().map(initial_shown_att);
            if let Some(entry) = ShownEntry::from_event(ev, shown_att) {
                deps.shown_fam.put(sk.clone(), entry)?;
                st.family_sync_writes = st.family_sync_writes.saturating_add(1);
            }
        }
        if let Some(desc) = ev.attachment_desc() {
            p2.restored_atts.push(ShownAttInfo {
                id,
                shown_key: sk,
                sender: ev.hdr.sender.clone(),
                desc: desc.clone(),
            });
        }
    }
    Ok(())
}

async fn latch_corrupt(st: &mut RoomCoreState, deps: &LogDeps, cache: &mut LogCache, reason: String) {
    st.vc.clear();
    st.membership_events.clear();
    st.held.clear();
    st.header_only.clear();
    st.away_body_ids.clear();
    st.max_lam = 0;
    st.max_text_seq.clear();
    st.delivered_count = 0;
    st.next_seq = 0;
    st.unread_stored = 0;
    st.pending_decide = None;
    st.persist_log_outbox.clear();
    st.persist_unread_dirty = None;
    st.wire_outbox.clear();
    st.lifecycle_announce_pending = false;
    cache.delivered_ids.clear();
    cache.shown_text_ids.clear();
    cache.att_key_refs.clear();
    cache.boot_shown_atts.clear();
    const CLEAR_PAGE: usize = 512;
    let mut d_start: Bound<EventId> = Bound::Unbounded;
    loop {
        let Ok(keys) = deps
            .delivered_fam
            .try_keys_limited((d_start.clone(), Bound::Unbounded), CLEAR_PAGE)
            .await
        else {
            break;
        };
        let n = keys.len();
        let last = keys.last().cloned();
        for id in keys {
            let _ = deps.delivered_fam.remove(id);
        }
        if n < CLEAR_PAGE {
            break;
        }
        let Some(lk) = last else {
            break;
        };
        d_start = Bound::Excluded(lk);
    }
    let mut s_start: Bound<ShownKey> = Bound::Unbounded;
    loop {
        let Ok(keys) = deps
            .shown_fam
            .try_keys_limited((s_start.clone(), Bound::Unbounded), CLEAR_PAGE)
            .await
        else {
            break;
        };
        let n = keys.len();
        let last = keys.last().cloned();
        for sk in keys {
            let _ = deps.shown_fam.remove(sk);
        }
        if n < CLEAR_PAGE {
            break;
        }
        let Some(lk) = last else {
            break;
        };
        s_start = Bound::Excluded(lk);
    }
    st.store_corrupt = Some(reason.clone());
    cancel_anti_entropy_timer(st);
    if st.halt_on_corrupt {
        funga_stroma::halt_failed(&reason);
    }
}

/// Update host families, `LogCache` ID sets, `max_lam`, `max_text_seq`, and `unread_stored`
/// synchronously, queueing any unpersisted events and unread changes into `st.persist_outbox`.
/// No awaits inside.
fn stage_newly_delivered(
    st: &mut RoomCoreState,
    deps: &LogDeps,
    cache: &mut LogCache,
    events: &[Event],
    already_persisted_id: Option<&EventId>,
) -> Result<StagedDelivery, CallError> {
    let mut texts = Vec::new();
    let mut atts = Vec::new();
    let mut unread_inc: u64 = 0;

    for ev in events {
        let id = ev.id();
        if already_persisted_id != Some(&id) {
            st.persist_log_outbox.push(PersistLogItem {
                ev: ev.clone(),
                own_next_seq: None,
                body_upgrade_only: false,
            });
        }
        st.max_lam = st.max_lam.max(ev.hdr.lam);
        let export_ev = if st.encrypted_mode {
            scrub_event_for_export(ev)
        } else {
            ev.clone()
        };
        deps.delivered_fam
            .put(id.clone(), DeliveredEvent { event: export_ev })?;
        st.family_sync_writes = st.family_sync_writes.saturating_add(1);

        if ev.hdr.kind == EventKind::Text {
            let entry = st.max_text_seq.entry(ev.hdr.sender.clone()).or_insert(0);
            *entry = (*entry).max(ev.hdr.seq);
            texts.push((ev.hdr.sender.clone(), ev.hdr.seq));
            if st.encrypted_mode {
                if ev.body.is_some() {
                    st.header_only.remove(&id);
                    if logic::away_text(&st.membership_events, &st.genesis, &st.self_id, ev) {
                        st.away_body_ids.insert(id.clone());
                    }
                } else {
                    st.header_only
                        .insert(id.clone(), (ev.shown_key(), ev.hdr.reply.clone()));
                }
                if let Some(desc) = ev.attachment_desc()
                    && !desc.key_ref.is_empty()
                {
                    cache.att_key_refs.insert(id.clone(), desc.key_ref.clone());
                }
            }
        }

        if st.encrypted_mode {
            if logic::is_valid_text_encrypted(&st.membership_events, &st.genesis, ev) {
                let is_away = logic::away_text(&st.membership_events, &st.genesis, &st.self_id, ev);
                let has_body = ev.body.is_some();
                if has_body || !is_away {
                    cache.shown_text_ids.insert(id.clone());
                    let shown_att = ev.attachment_desc().map(initial_shown_att);
                    let parent = parent_state_for_encrypted(st, ev.hdr.reply.as_ref());
                    let entry = ShownEntry::from_event_with_parent(ev, shown_att, parent);
                    deps.shown_fam.put(ev.shown_key(), entry)?;
                    st.family_sync_writes = st.family_sync_writes.saturating_add(1);
                    if ev.hdr.sender != st.self_id || st.mutant_code == MUTANT_UNREAD_OWN {
                        unread_inc = unread_inc.saturating_add(1);
                    }
                    if let Some(desc) = ev.attachment_desc() {
                        let info = ShownAttInfo {
                            id,
                            shown_key: ev.shown_key(),
                            sender: ev.hdr.sender.clone(),
                            desc: desc.clone(),
                        };
                        if !cache.boot_shown_atts.iter().any(|x| x.id == info.id) {
                            cache.boot_shown_atts.push(info.clone());
                            cache.boot_shown_atts.sort_by(|a, b| a.shown_key.cmp(&b.shown_key));
                        }
                        atts.push(info);
                    }
                }
            }
        } else if logic::is_shown_text(&st.membership_events, &st.genesis, ev) {
            cache.shown_text_ids.insert(id.clone());
            let shown_att = ev.attachment_desc().map(initial_shown_att);
            if let Some(entry) = ShownEntry::from_event(ev, shown_att) {
                deps.shown_fam.put(ev.shown_key(), entry)?;
                st.family_sync_writes = st.family_sync_writes.saturating_add(1);
            }
            if ev.hdr.sender != st.self_id || st.mutant_code == MUTANT_UNREAD_OWN {
                unread_inc = unread_inc.saturating_add(1);
            }
            if let Some(desc) = ev.attachment_desc() {
                let info = ShownAttInfo {
                    id,
                    shown_key: ev.shown_key(),
                    sender: ev.hdr.sender.clone(),
                    desc: desc.clone(),
                };
                if !cache.boot_shown_atts.iter().any(|x| x.id == info.id) {
                    cache.boot_shown_atts.push(info.clone());
                    cache.boot_shown_atts.sort_by(|a, b| a.shown_key.cmp(&b.shown_key));
                }
                atts.push(info);
            }
        }
    }

    if unread_inc > 0 {
        st.unread_stored = st.unread_stored.saturating_add(unread_inc);
        st.persist_unread_dirty = Some(st.unread_stored);
    }

    Ok((texts, atts))
}

fn gate_clean_for_mode(
    encrypted_mode: bool,
    membership_events: &BTreeMap<EventId, Event>,
    genesis: &BTreeSet<PeerId>,
    e: &Event,
    r: &str,
) -> bool {
    if !encrypted_mode {
        return logic::gate_clean(membership_events, genesis, e, r);
    }
    let st_r = logic::status_of_encrypted(membership_events, genesis, r);
    match e.hdr.kind {
        EventKind::Join => st_r != PeerStatus::L,
        EventKind::Invite => st_r == PeerStatus::J || (st_r == PeerStatus::P && e.hdr.tgt.as_deref() == Some(r)),
        EventKind::Text | EventKind::Leave => st_r == PeerStatus::J,
    }
}

/// Compute live targets for `ev` WITHOUT cloning `membership_events` on ordinary text sends!
fn live_targets_after_event(st: &RoomCoreState, ev: &Event, override_post_leave: bool) -> Vec<PeerId> {
    if override_post_leave {
        return st
            .peers
            .iter()
            .filter(|r| r.as_str() != st.self_id && status_of_mode(st, r) == PeerStatus::J)
            .cloned()
            .collect();
    }
    if ev.hdr.kind == EventKind::Text {
        return st
            .peers
            .iter()
            .filter(|r| {
                r.as_str() != st.self_id
                    && gate_clean_for_mode(st.encrypted_mode, &st.membership_events, &st.genesis, ev, r)
            })
            .cloned()
            .collect();
    }
    let mut mem_after = st.membership_events.clone();
    mem_after.insert(ev.id(), ev.clone());
    st.peers
        .iter()
        .filter(|r| r.as_str() != st.self_id && gate_clean_for_mode(st.encrypted_mode, &mem_after, &st.genesis, ev, r))
        .cloned()
        .collect()
}

/// Fault-injection helper for `MUTANT_REWRITE_LOG` (rewrites the entire log on every own send).
async fn maybe_mutant_rewrite_log(
    st: &RoomCoreState,
    deps: &LogDeps,
    cache: &LogCache,
    skip_id: &EventId,
) -> Result<(), CallError> {
    if st.mutant_code != MUTANT_REWRITE_LOG {
        return Ok(());
    }
    let mut ids: Vec<EventId> = Vec::with_capacity(cache.delivered_ids.len());
    cache
        .delivered_ids
        .for_each_id(|sender, seq| ids.push(EventId::new(sender, seq)));
    for id in &ids {
        if id != skip_id
            && let Some(ev) = fetch_event_with_key_ref(deps, cache, id).await
        {
            let _ = persist_log_entry(deps, &ev, None).await?;
        }
    }
    Ok(())
}

/// Shared read-only `net_check_rel_cap`, encrypted-mode `SignOwnEvent`, and `pending_decide` helper.
async fn decide_own_event(
    st: &mut RoomCoreState,
    deps: &LogDeps,
    mut ev: Event,
    override_post_leave: bool,
    mem_gen: u64,
    att_root: Option<[u8; 32]>,
    att_n_chunks: Option<u64>,
) -> Result<LogReply, CallError> {
    let connected = is_live_connected(st, deps);
    let targets = live_targets_after_event(st, &ev, override_post_leave);
    if connected && !targets.is_empty() {
        let ok = crate::check_rel_cap(
            st.encrypted_mode,
            deps.net_check_rel_cap,
            deps.crypto_check_rel_cap,
            targets.clone(),
        )
        .await?;
        if !ok {
            let mut rep = build_base_reply(st, deps);
            rep.outcome = Some(CmdOutcome::Refused {
                code: RefuseCode::QueueFull,
                reason: "reliable queue full".into(),
            });
            return Ok(rep);
        }
    }

    if st.encrypted_mode {
        let orig_proof = std::mem::take(&mut ev.proof);
        match deps
            .crypto_bridge
            .ask(CryptoRoomBridge::SignOwnEvent {
                hdr: Box::new(ev.hdr),
                body: ev.body.map(Box::new),
            })
            .await?
        {
            CryptoBridgeResp::SignedEvent { event } => {
                ev = *event;
                ev.proof = orig_proof;
            }
            CryptoBridgeResp::NoRand => {
                let mut rep = build_base_reply(st, deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: "randomness unavailable (no_rand)".into(),
                });
                return Ok(rep);
            }
            other => {
                let mut rep = build_base_reply(st, deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: format!("crypto SignOwnEvent failed: {other:?}"),
                });
                return Ok(rep);
            }
        }
    }

    let id = ev.id();
    let sk = ev.shown_key();
    let next_after = ev.hdr.seq.saturating_add(1);
    let is_join = ev.hdr.kind == EventKind::Join;
    let is_leave = ev.hdr.kind == EventKind::Leave;
    st.next_seq = next_after;
    st.pending_decide = Some(PendingEvent {
        ev,
        next_after,
        targets,
        connected_at_decide: connected,
        mem_gen,
        is_join,
        is_leave,
        att_root,
        att_n_chunks,
    });

    let mut rep = build_base_reply(st, deps);
    rep.decided_id = Some(id);
    rep.decided_shown_key = Some(sk);
    Ok(rep)
}

// Handler 1: decide and persist

async fn on_log_cmd(
    msg: In<LogCmd>,
    st: &mut RoomCoreState,
    mut cache: Local<LogCache>,
    deps: LogDeps,
) -> Result<Reply<LogReply>, CallError> {
    let cmd = msg.into_inner();

    if let LogCmd::ConfigUpdated(cfg) = cmd {
        if !st.self_id.is_empty() && st.store_corrupt.is_none() {
            st.anti_entropy_ms = cfg.anti_entropy_ms;
            st.max_events_per_frame = cfg.max_events_per_frame;
            st.extended_features = cfg.extended_features;
            st.encrypted_mode = cfg.encrypted_mode;
            st.halt_on_corrupt = cfg.halt_on_corrupt;
            st.mutant_code = cfg.mutant_code;
            st.crypto_mutant_code = cfg.crypto_mutant_code;
            sync_anti_entropy_timer(st, &deps);
        }
        return Ok(Reply(build_base_reply(st, &deps)));
    }

    let _ = ensure_hydrated(st, &deps, &mut cache).await?;

    if let LogCmd::Boot = cmd {
        let mut rep = build_base_reply(st, &deps);
        rep.is_fresh_boot = std::mem::take(&mut cache.boot_is_fresh);
        rep.is_restart = std::mem::take(&mut cache.boot_is_restart);
        let (portion, next) = take_shown_atts_portion(&cache.boot_shown_atts, 0, BOOT_ATTS_PORTION_BYTES);
        rep.newly_shown_atts = portion;
        rep.boot_shown_atts_next = next;
        return Ok(Reply(rep));
    }

    if let LogCmd::BootShownAttsPortion { offset } = cmd {
        let mut rep = build_base_reply(st, &deps);
        let (portion, next) = take_shown_atts_portion(&cache.boot_shown_atts, offset, BOOT_ATTS_PORTION_BYTES);
        rep.newly_shown_atts = portion;
        rep.boot_shown_atts_next = next;
        return Ok(Reply(rep));
    }

    if let LogCmd::SetInc { inc } = cmd {
        st.inc = inc;
        sync_room_meta_to_crypto(st, &deps).await;
        return Ok(Reply(build_base_reply(st, &deps)));
    }

    if let LogCmd::GetSnapshot = cmd {
        return Ok(Reply(build_base_reply(st, &deps)));
    }

    if let LogCmd::GetAttCtx { peer, att } = cmd {
        let mut rep = build_base_reply(st, &deps);
        if st.encrypted_mode {
            let sk_opt = if let Some((sk, _)) = st.header_only.get(&att) {
                Some(sk.clone())
            } else {
                deps.delivered_fam
                    .try_get(&att)
                    .await
                    .ok()
                    .flatten()
                    .map(|de| de.event.shown_key())
            };
            if let Some(sk) = sk_opt {
                rep.is_away_for_peer = logic::away_key(&st.membership_events, &st.genesis, &peer, &sk);
            }
        }
        return Ok(Reply(rep));
    }

    if let Some(ref reason) = st.store_corrupt {
        let mut rep = build_base_reply(st, &deps);
        rep.outcome = Some(CmdOutcome::Refused {
            code: RefuseCode::Other,
            reason: reason.clone(),
        });
        return Ok(Reply(rep));
    }

    match cmd {
        LogCmd::Boot
        | LogCmd::BootShownAttsPortion { .. }
        | LogCmd::SetInc { .. }
        | LogCmd::ConfigUpdated(_)
        | LogCmd::GetSnapshot
        | LogCmd::GetAttCtx { .. } => Ok(Reply(build_base_reply(st, &deps))),

        LogCmd::DecideSend { text, reply } => {
            discard_unpersisted_pending(st, &cache);
            if text.len() > MAX_TEXT_BYTES {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: format!("text exceeds MAX_TEXT_BYTES ({MAX_TEXT_BYTES})"),
                });
                return Ok(Reply(rep));
            }
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotMember,
                    reason: "cannot send text: not a joined member (status != J)".into(),
                });
                return Ok(Reply(rep));
            }
            if let Some(ref pid) = reply
                && !cache.shown_text_ids.contains(pid)
            {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::BadReply,
                    reason: format!("reply parent ({}, {}) is not a shown text", pid.sender, pid.seq),
                });
                return Ok(Reply(rep));
            }

            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Text,
                    tgt: None,
                    reply,
                    mem_gen: 0,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: Some(EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: None,
                }),
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(decide_own_event(st, &deps, ev, false, 0, None, None).await?))
        }

        LogCmd::PrecheckAttText { text, reply } => {
            if text.len() > MAX_TEXT_BYTES {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: format!("text exceeds MAX_TEXT_BYTES ({MAX_TEXT_BYTES})"),
                });
                return Ok(Reply(rep));
            }
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotMember,
                    reason: "cannot send attachment: not a joined member (status != J)".into(),
                });
                return Ok(Reply(rep));
            }
            if let Some(ref pid) = reply
                && !cache.shown_text_ids.contains(pid)
            {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::BadReply,
                    reason: format!("reply parent ({}, {}) is not a shown text", pid.sender, pid.seq),
                });
                return Ok(Reply(rep));
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Ok);
            Ok(Reply(rep))
        }

        LogCmd::CheckRelCapForText => {
            let connected = is_live_connected(st, &deps);
            let dummy = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq: st.next_seq.max(1),
                    lam: st.max_lam.saturating_add(1),
                    kind: EventKind::Text,
                    tgt: None,
                    reply: None,
                    mem_gen: 0,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: None,
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            let targets = live_targets_after_event(st, &dummy, false);
            let ok = if connected && !targets.is_empty() {
                crate::check_rel_cap(
                    st.encrypted_mode,
                    deps.net_check_rel_cap,
                    deps.crypto_check_rel_cap,
                    targets,
                )
                .await?
            } else {
                true
            };
            let mut rep = build_base_reply(st, &deps);
            rep.rel_cap_ok = ok;
            Ok(Reply(rep))
        }

        LogCmd::DecideAttText { text, reply, desc } => {
            discard_unpersisted_pending(st, &cache);
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let root = desc.root;
            let n_chunks = desc.n_chunks;
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Text,
                    tgt: None,
                    reply,
                    mem_gen: 0,
                    att: true,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: Some(EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: Some(desc),
                }),
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(
                decide_own_event(st, &deps, ev, false, 0, Some(root), Some(n_chunks)).await?,
            ))
        }

        LogCmd::DecideInjectAttClaim { text, mut desc } => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotMember,
                    reason: "cannot inject attachment claim: not a joined member (status != J)".into(),
                });
                return Ok(Reply(rep));
            }
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            if st.encrypted_mode && desc.key_ref.is_empty() {
                match deps.crypto_bridge.ask(CryptoRoomBridge::DrawAttKey { seq }).await? {
                    CryptoBridgeResp::AttKey(ak) => {
                        desc.key_ref = ak;
                    }
                    CryptoBridgeResp::NoRand => {
                        let mut rep = build_base_reply(st, &deps);
                        rep.outcome = Some(CmdOutcome::Refused {
                            code: RefuseCode::Other,
                            reason: "randomness unavailable (no_rand)".into(),
                        });
                        return Ok(Reply(rep));
                    }
                    other => {
                        let mut rep = build_base_reply(st, &deps);
                        rep.outcome = Some(CmdOutcome::Refused {
                            code: RefuseCode::Other,
                            reason: format!("unexpected DrawAttKey response: {other:?}"),
                        });
                        return Ok(Reply(rep));
                    }
                }
            }
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Text,
                    tgt: None,
                    reply: None,
                    mem_gen: 0,
                    att: true,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: Some(EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: Some(desc),
                }),
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(decide_own_event(st, &deps, ev, false, 0, None, None).await?))
        }

        LogCmd::DecideInvite { tgt } => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotMember,
                    reason: "cannot invite: not a joined member (status != J)".into(),
                });
                return Ok(Reply(rep));
            }
            if tgt.is_empty() || tgt == st.self_id {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::BadTarget,
                    reason: "cannot invite self or empty peer id".into(),
                });
                return Ok(Reply(rep));
            }
            if matches!(status_of_mode(st, &tgt), PeerStatus::J | PeerStatus::P) {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::BadTarget,
                    reason: format!("peer {tgt} is already a joined member or pending invitee"),
                });
                return Ok(Reply(rep));
            }

            let mem_gen = if st.encrypted_mode {
                logic::leaves_of_encrypted(&st.membership_events, &st.genesis, &tgt).saturating_add(1)
            } else {
                logic::leaves_of(&st.membership_events, &tgt).saturating_add(1)
            };
            let (imn, proof) = if st.encrypted_mode {
                (
                    logic::leaves_of_encrypted(&st.membership_events, &st.genesis, &st.self_id).saturating_add(1),
                    logic::build_my_admission_proof(&st.membership_events, &st.genesis, &st.self_id),
                )
            } else {
                (0, Vec::new())
            };
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Invite,
                    tgt: Some(tgt),
                    reply: None,
                    mem_gen,
                    att: false,
                    imn,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: None,
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof,
                nb: false,
            };
            Ok(Reply(
                decide_own_event(st, &deps, ev, false, mem_gen, None, None).await?,
            ))
        }

        LogCmd::DecideJoin { inv } => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status == PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NoInvitation,
                    reason: "already a joined member".into(),
                });
                return Ok(Reply(rep));
            }
            let Some(inv_ev) = st.membership_events.get(&inv).cloned() else {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NoInvitation,
                    reason: format!("invitation ({}, {}) not in delivered log", inv.sender, inv.seq),
                });
                return Ok(Reply(rep));
            };
            let inv_valid = if st.encrypted_mode {
                logic::invite_counts_encrypted(&st.membership_events, &st.genesis, &inv_ev, &st.self_id)
            } else {
                logic::valid_inv_for_me(&st.membership_events, &st.self_id, &inv_ev)
            };
            if !inv_valid {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NoInvitation,
                    reason: "invitation does not match current membership number or target".into(),
                });
                return Ok(Reply(rep));
            }

            let mem_gen = inv_ev.hdr.mem_gen;
            let (pl, pn, proof) = if st.encrypted_mode {
                let (pl, pn) = if mem_gen >= 2 {
                    let Some((lv_lam, lv_seq)) = logic::find_valid_leave_for_gen(
                        &st.membership_events,
                        &st.genesis,
                        &st.self_id,
                        mem_gen.saturating_sub(1),
                    ) else {
                        let mut rep = build_base_reply(st, &deps);
                        rep.outcome = Some(CmdOutcome::Refused {
                            code: RefuseCode::NoInvitation,
                            reason: "previous valid leave for rejoin not found in log".into(),
                        });
                        return Ok(Reply(rep));
                    };
                    (lv_lam, lv_seq)
                } else {
                    (0, 0)
                };
                let mut chain = inv_ev.proof.clone();
                chain.push(BareSignedEvent {
                    hdr: inv_ev.hdr.clone(),
                    sig: inv_ev.sig.clone(),
                });
                (pl, pn, chain)
            } else {
                (0, 0, Vec::new())
            };

            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Join,
                    tgt: None,
                    reply: Some(inv),
                    mem_gen,
                    att: false,
                    imn: 0,
                    pl,
                    pn,
                    card: None,
                    ka: None,
                },
                body: None,
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof,
                nb: false,
            };
            Ok(Reply(
                decide_own_event(st, &deps, ev, false, mem_gen, None, None).await?,
            ))
        }

        LogCmd::DecideLeave => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::J {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotMember,
                    reason: "cannot leave: not a joined member (status != J)".into(),
                });
                return Ok(Reply(rep));
            }

            let mem_gen = if st.encrypted_mode {
                logic::leaves_of_encrypted(&st.membership_events, &st.genesis, &st.self_id).saturating_add(1)
            } else {
                logic::leaves_of(&st.membership_events, &st.self_id).saturating_add(1)
            };
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Leave,
                    tgt: None,
                    reply: None,
                    mem_gen,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: None,
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(
                decide_own_event(st, &deps, ev, false, mem_gen, None, None).await?,
            ))
        }

        LogCmd::DecideSecondLeave => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::L {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotLeft,
                    reason: "second_leave requires peer status L".into(),
                });
                return Ok(Reply(rep));
            }
            // Reuse the same generation as the last valid leave.
            let mem_gen = logic::leaves_of_encrypted(&st.membership_events, &st.genesis, &st.self_id);
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Leave,
                    tgt: None,
                    reply: None,
                    mem_gen,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: None,
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(decide_own_event(st, &deps, ev, true, mem_gen, None, None).await?))
        }

        LogCmd::DecideInjectPostLeave { text } => {
            discard_unpersisted_pending(st, &cache);
            let my_status = status_of_mode(st, &st.self_id);
            if my_status != PeerStatus::L {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::NotLeft,
                    reason: "inject_post_leave requires peer status L".into(),
                });
                return Ok(Reply(rep));
            }
            let seq = st.next_seq.max(1);
            let lam = st.max_lam.saturating_add(1);
            let ev = Event {
                hdr: EventHdr {
                    sender: st.self_id.clone(),
                    seq,
                    lam,
                    kind: EventKind::Text,
                    tgt: None,
                    reply: None,
                    mem_gen: 0,
                    att: false,
                    imn: 0,
                    pl: 0,
                    pn: 0,
                    card: None,
                    ka: None,
                },
                body: Some(EventBody {
                    salt: Vec::new(),
                    text,
                    attachment: None,
                }),
                body_hash: Vec::new(),
                sig: Vec::new(),
                proof: Vec::new(),
                nb: false,
            };
            Ok(Reply(decide_own_event(st, &deps, ev, true, 0, None, None).await?))
        }

        LogCmd::CancelPendingDecide => {
            if let Some(pending) = st.pending_decide.take()
                && !cache.delivered_ids.contains(&pending.ev.id())
                && st.next_seq == pending.next_after
            {
                st.next_seq = pending.ev.hdr.seq;
            }
            Ok(Reply(build_base_reply(st, &deps)))
        }

        LogCmd::PersistDecided => {
            let Some(pending) = st.pending_decide.take() else {
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: "no pending decided event to persist".into(),
                });
                return Ok(Reply(rep));
            };

            let ev = pending.ev;
            let stored = persist_log_entry(&deps, &ev, Some(pending.next_after)).await?;
            if !stored {
                // StorageFull before anything was persisted or sent: restore `next_seq` cleanly.
                if st.next_seq == pending.next_after {
                    st.next_seq = ev.hdr.seq;
                }
                let mut rep = build_base_reply(st, &deps);
                rep.outcome = Some(CmdOutcome::Refused {
                    code: RefuseCode::StorageFull,
                    reason: "storage full while persisting event".into(),
                });
                return Ok(Reply(rep));
            }
            maybe_mutant_rewrite_log(st, &deps, &cache, &ev.id()).await?;

            if pending.is_leave {
                // Leaving clears `held` and resets persisted `unread` to 0.
                st.held.clear();
                if st.unread_stored != 0 {
                    st.unread_stored = 0;
                    st.persist_unread_dirty = Some(0);
                }
            }

            st.next_seq = st.next_seq.max(pending.next_after);
            logic::insert_delivered(&mut cache.delivered_ids, &mut st.membership_events, &mut st.vc, &ev);
            let (drained_entries, learned_left, bad_proof_cnt) = if pending.is_leave {
                (Vec::new(), Vec::new(), 0u64)
            } else if st.encrypted_mode {
                logic::drain_held_encrypted(
                    &mut cache.delivered_ids,
                    &mut st.membership_events,
                    &mut st.vc,
                    &mut st.held,
                    &st.genesis,
                    &st.self_id,
                )
            } else {
                let (d, l) = logic::drain_held(
                    &mut cache.delivered_ids,
                    &mut st.membership_events,
                    &mut st.vc,
                    &mut st.held,
                    &st.genesis,
                    &st.self_id,
                );
                (d.into_iter().map(logic::HeldEvent::plain).collect(), l, 0u64)
            };
            for _ in 0..bad_proof_cnt {
                record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
            }
            let mut drained: Vec<Event> = Vec::with_capacity(drained_entries.len());
            for mut entry in drained_entries {
                if st.encrypted_mode
                    && entry.ev.hdr.kind == EventKind::Text
                    && (entry.ev.body.is_some() || entry.stripped_away)
                    && logic::away_text(&st.membership_events, &st.genesis, &st.self_id, &entry.ev)
                    && st.crypto_mutant_code != CRYPTO_MUTANT_STORE_AWAY_BODY
                {
                    entry.ev.body = None;
                    entry.ev.nb = true;
                    record_refusal_counter(st, &deps, RefusalCounter::BodyStripped).await;
                }
                drained.push(entry.ev);
            }
            st.delivered_count = cache.delivered_ids.len() as u64;

            let mut all_new = vec![ev.clone()];
            all_new.append(&mut drained);
            if st.encrypted_mode {
                for new_ev in &all_new {
                    if new_ev.hdr.kind == EventKind::Invite
                        && let Some(ref card) = new_ev.hdr.card
                    {
                        let _ = deps
                            .crypto_bridge
                            .ask(CryptoRoomBridge::LearnPeerKey { ka: card.clone() })
                            .await;
                    } else if new_ev.hdr.kind == EventKind::Join
                        && let Some(ref ka) = new_ev.hdr.ka
                    {
                        let _ = deps
                            .crypto_bridge
                            .ask(CryptoRoomBridge::LearnPeerKey { ka: ka.clone() })
                            .await;
                    }
                }
            }
            let (texts, atts) = stage_newly_delivered(st, &deps, &mut cache, &all_new, Some(&ev.id()))?;

            if st.encrypted_mode {
                sync_room_meta_to_crypto(st, &deps).await;
            }

            if pending.is_leave {
                cancel_anti_entropy_timer(st);
            } else if pending.is_join {
                sync_anti_entropy_timer(st, &deps);
            }

            // Enqueue wire frames into `st.wire_outbox` without awaiting `net_send` here.
            // Coordinator triggers one-way `LogActCmd::Flush` atomically when replying `Recorded`.
            if pending.connected_at_decide && is_live_connected(st, &deps) {
                let body = FrameBody::Events {
                    evs: vec![ev.clone()],
                    more: false,
                };
                for target in &pending.targets {
                    st.wire_outbox
                        .push(Envelope::pack(&st.room_id, &st.self_id, target, &body));
                }
                if pending.is_join {
                    if st.encrypted_mode {
                        // After a recorded `join`, send KeyAnnounce + Advert to every connected
                        // known peer in room peer order (drained right after `Events([join])`).
                        st.lifecycle_announce_pending = true;
                    } else {
                        // After a recorded `join`, send an advert to every other peer.
                        enqueue_adverts_to_all(st);
                    }
                }
            }

            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Recorded {
                id: ev.id(),
                mem_gen: pending.mem_gen,
                root: pending.att_root,
                n_chunks: pending.att_n_chunks,
            });
            rep.newly_delivered_texts = texts;
            rep.newly_shown_atts = atts;
            rep.learned_left = learned_left;
            rep.self_left = pending.is_leave;
            Ok(Reply(rep))
        }

        LogCmd::InboundEvents { evs, event_checks } => {
            if !st.encrypted_mode {
                let (newly_delivered, learned_left) = logic::ingest_events(
                    &mut cache.delivered_ids,
                    &mut st.membership_events,
                    &mut st.vc,
                    &mut st.held,
                    &st.genesis,
                    &st.self_id,
                    evs,
                );
                st.delivered_count = cache.delivered_ids.len() as u64;
                let (texts, atts) = if newly_delivered.is_empty() {
                    (Vec::new(), Vec::new())
                } else {
                    stage_newly_delivered(st, &deps, &mut cache, &newly_delivered, None)?
                };
                trigger_act_flush(st, &deps);

                let mut rep = build_base_reply(st, &deps);
                rep.newly_delivered_texts = texts;
                rep.newly_shown_atts = atts;
                rep.learned_left = learned_left;
                return Ok(Reply(rep));
            }

            // Encrypted-mode admission order (1)..(7), away-body stripping, and header-only upgrades.
            let mut newly_delivered: Vec<Event> = Vec::new();
            let mut learned_left: Vec<PeerId> = Vec::new();
            let mut upgraded_atts: Vec<ShownAttInfo> = Vec::new();
            let mut meta_changed = false;

            for (idx, mut ev) in evs.into_iter().enumerate() {
                let chk = event_checks.get(idx).copied().unwrap_or(EventCryptoCheck {
                    nb_bad_kind: ev.nb && ev.hdr.kind != EventKind::Text,
                    sig_ok: true,
                    proof_ok: true,
                    card_ka_ok: true,
                    from_verified_intro: false,
                });

                // `nb = true` on a non-text event counts as `bad_frame_sig`.
                if chk.nb_bad_kind || (ev.nb && ev.hdr.kind != EventKind::Text) {
                    record_refusal_counter(st, &deps, RefusalCounter::BadFrameSig).await;
                    continue;
                }
                if ev.hdr.seq == 0 || ev.hdr.lam == 0 {
                    continue;
                }
                // (1) Event signature.
                if !chk.sig_ok {
                    record_refusal_counter(st, &deps, RefusalCounter::BadEventSig).await;
                    continue;
                }
                // (2) Non-member filter: accept only an invitation addressed to me for my current generation.
                let my_status = status_of_mode(st, &st.self_id);
                if my_status != PeerStatus::J {
                    let cur_gen =
                        logic::leaves_of_encrypted(&st.membership_events, &st.genesis, &st.self_id).saturating_add(1);
                    let is_inv_for_me = ev.hdr.kind == EventKind::Invite
                        && ev.hdr.tgt.as_deref() == Some(st.self_id.as_str())
                        && ev.hdr.sender != st.self_id
                        && ev.hdr.mem_gen == cur_gen;
                    if !is_inv_for_me {
                        continue;
                    }
                }

                let id = ev.id();

                // (3) Already delivered: header-only body upgrade or duplicate.
                if cache.delivered_ids.contains(&id) {
                    if ev.hdr.kind == EventKind::Text
                        && let Some(new_body) = ev.body.take()
                    {
                        let is_away = logic::away_text(&st.membership_events, &st.genesis, &st.self_id, &ev);
                        if is_away && st.crypto_mutant_code != CRYPTO_MUTANT_STORE_AWAY_BODY {
                            // Replay of a full copy of an away text is stripped and counted each time.
                            record_refusal_counter(st, &deps, RefusalCounter::BodyStripped).await;
                        } else if st.header_only.contains_key(&id)
                            && let Some(mut stored_ev) = fetch_event_with_key_ref(&deps, &cache, &id).await
                        {
                            let bh_ok = match deps
                                .crypto_bridge
                                .ask(CryptoRoomBridge::ComputeBodyHash {
                                    body: Box::new(new_body.clone()),
                                })
                                .await
                            {
                                Ok(CryptoBridgeResp::BodyHash(bh)) => bh == stored_ev.body_hash,
                                _ => false,
                            };
                            if bh_ok {
                                // Upgrade header-only to full body without changing unread.
                                stored_ev.body = Some(new_body.clone());
                                stored_ev.nb = false;
                                st.header_only.remove(&id);
                                if is_away {
                                    st.away_body_ids.insert(id.clone());
                                }
                                meta_changed = true;
                                if let Some(ref desc) = new_body.attachment {
                                    if !desc.key_ref.is_empty() {
                                        cache.att_key_refs.insert(id.clone(), desc.key_ref.clone());
                                    }
                                    let info = ShownAttInfo {
                                        id: id.clone(),
                                        shown_key: stored_ev.shown_key(),
                                        sender: stored_ev.hdr.sender.clone(),
                                        desc: desc.clone(),
                                    };
                                    if !cache.boot_shown_atts.iter().any(|x| x.id == info.id) {
                                        cache.boot_shown_atts.push(info.clone());
                                        cache.boot_shown_atts.sort_by(|a, b| a.shown_key.cmp(&b.shown_key));
                                    }
                                    upgraded_atts.push(info);
                                }
                                st.persist_log_outbox.push(PersistLogItem {
                                    ev: stored_ev.clone(),
                                    own_next_seq: None,
                                    body_upgrade_only: true,
                                });
                                let export_ev = scrub_event_for_export(&stored_ev);
                                deps.delivered_fam
                                    .put(id.clone(), DeliveredEvent { event: export_ev })?;
                                st.family_sync_writes = st.family_sync_writes.saturating_add(1);
                                if logic::is_valid_text_encrypted(&st.membership_events, &st.genesis, &stored_ev) {
                                    cache.shown_text_ids.insert(id.clone());
                                    let shown_att = stored_ev.attachment_desc().map(initial_shown_att);
                                    let parent = parent_state_for_encrypted(st, stored_ev.hdr.reply.as_ref());
                                    let entry = ShownEntry::from_event_with_parent(&stored_ev, shown_att, parent);
                                    deps.shown_fam.put(stored_ev.shown_key(), entry)?;
                                    st.family_sync_writes = st.family_sync_writes.saturating_add(1);
                                }
                            }
                        }
                    }
                    continue;
                }

                // (4) For `invite` and `join`, verify proof and `card`/`ka`.
                if matches!(ev.hdr.kind, EventKind::Invite | EventKind::Join) {
                    if !chk.proof_ok || !chk.card_ka_ok {
                        record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
                        continue;
                    }
                    if ev.hdr.kind == EventKind::Join {
                        let inv_gen = ev.proof.last().map_or(0, |b| b.hdr.mem_gen);
                        let bad_pl_pn = (inv_gen == 1 && (ev.hdr.pl != 0 || ev.hdr.pn != 0))
                            || (inv_gen >= 2 && (ev.hdr.pl == 0 || ev.hdr.pn == 0))
                            || inv_gen == 0;
                        if bad_pl_pn {
                            record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
                            continue;
                        }
                    }
                }

                // (5) Founder-rooted gate for `text` and `leave`.
                if matches!(ev.hdr.kind, EventKind::Text | EventKind::Leave)
                    && !logic::is_proven_sender(&st.membership_events, &st.genesis, &ev.hdr.sender)
                    && st.crypto_mutant_code != CRYPTO_MUTANT_ADMIT_STRANGER_EVENT
                {
                    record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
                    continue;
                }

                // (6) `leave` must end an active membership.
                if ev.hdr.kind == EventKind::Leave
                    && !logic::chain_joined_before_encrypted(
                        &st.membership_events,
                        &st.genesis,
                        &ev.hdr.sender,
                        ev.hdr.seq,
                    )
                    && st.crypto_mutant_code != CRYPTO_MUTANT_ACCEPT_SECOND_LEAVE
                {
                    record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
                    continue;
                }

                // (6b) Strip body of own-absence texts before holding or writing so no away body
                // bytes live in `st.held`; carry `stripped_away` directly on the held entry so
                // eviction, invalid-id drops, leave, and corrupt latch cannot leak it.
                let mut stripped_away = false;
                if ev.hdr.kind == EventKind::Text
                    && ev.body.is_some()
                    && logic::away_text(&st.membership_events, &st.genesis, &st.self_id, &ev)
                    && st.crypto_mutant_code != CRYPTO_MUTANT_STORE_AWAY_BODY
                {
                    ev.body = None;
                    ev.nb = true;
                    stripped_away = true;
                }

                // (6c) Depth-2 invitation proof links: when admitting a verified `Invite` carrying
                // a non-empty admission chain `proof`, admit its verified bare `invite`/`join`
                // proof links in key order first so the inviter-joined check holds purely from the
                // receiver's log even for a non-member.
                if ev.hdr.kind == EventKind::Invite && !ev.proof.is_empty() {
                    let mut proof_links: Vec<((u64, PeerId, u64), Event)> = Vec::with_capacity(ev.proof.len());
                    for (pi, link) in ev.proof.iter().enumerate() {
                        let prefix = ev.proof.get(0..pi).map_or_else(Vec::new, |s| s.to_vec());
                        let lev = Event {
                            hdr: link.hdr.clone(),
                            body: None,
                            body_hash: Vec::new(),
                            sig: link.sig.clone(),
                            proof: prefix,
                            nb: false,
                        };
                        proof_links.push(((link.hdr.lam, link.hdr.sender.clone(), link.hdr.seq), lev));
                    }
                    proof_links.sort_by(|a, b| a.0.cmp(&b.0));
                    for (_, lev) in proof_links {
                        let lid = lev.id();
                        if !cache.delivered_ids.contains(&lid) && !st.held.contains_key(&lid) {
                            st.held.insert(lid, logic::HeldEvent::plain(lev));
                        }
                    }
                }

                // (7) Hold (upgrading header-only held entry if full body arrived) and drain ready.
                match st.held.get_mut(&id) {
                    Some(existing) => {
                        if existing.ev.body.is_none() && ev.body.is_some() {
                            existing.ev = ev;
                            existing.stripped_away = false;
                        }
                    }
                    None => {
                        st.held.insert(id, logic::HeldEvent { ev, stripped_away });
                    }
                }
                let (drained_entries, left_batch, bad_proof_cnt) = logic::drain_held_encrypted(
                    &mut cache.delivered_ids,
                    &mut st.membership_events,
                    &mut st.vc,
                    &mut st.held,
                    &st.genesis,
                    &st.self_id,
                );
                for _ in 0..bad_proof_cnt {
                    record_refusal_counter(st, &deps, RefusalCounter::BadProof).await;
                }
                for q in left_batch {
                    if !learned_left.contains(&q) {
                        learned_left.push(q);
                    }
                }
                let mut drained: Vec<Event> = Vec::with_capacity(drained_entries.len());
                for mut entry in drained_entries {
                    let stripped_while_held = entry.stripped_away;
                    let d = &mut entry.ev;
                    if d.hdr.kind == EventKind::Text
                        && (d.body.is_some() || stripped_while_held)
                        && logic::away_text(&st.membership_events, &st.genesis, &st.self_id, d)
                        && st.crypto_mutant_code != CRYPTO_MUTANT_STORE_AWAY_BODY
                    {
                        d.body = None;
                        d.nb = true;
                        record_refusal_counter(st, &deps, RefusalCounter::BodyStripped).await;
                    }
                    if d.hdr.kind == EventKind::Invite
                        && let Some(ref card) = d.hdr.card
                    {
                        let _ = deps
                            .crypto_bridge
                            .ask(CryptoRoomBridge::LearnPeerKey { ka: card.clone() })
                            .await;
                    } else if d.hdr.kind == EventKind::Join
                        && let Some(ref ka) = d.hdr.ka
                    {
                        let _ = deps
                            .crypto_bridge
                            .ask(CryptoRoomBridge::LearnPeerKey { ka: ka.clone() })
                            .await;
                    }
                    drained.push(entry.ev);
                }
                if !drained.is_empty() {
                    meta_changed = true;
                }
                newly_delivered.append(&mut drained);
            }

            if !st.held.is_empty() {
                logic::evict_held_to_bound(&mut st.held, &st.vc, MAX_HELD_BYTES);
            }
            st.delivered_count = cache.delivered_ids.len() as u64;
            let (texts, mut atts) = if newly_delivered.is_empty() {
                (Vec::new(), Vec::new())
            } else {
                stage_newly_delivered(st, &deps, &mut cache, &newly_delivered, None)?
            };
            atts.append(&mut upgraded_atts);
            if meta_changed {
                sync_room_meta_to_crypto(st, &deps).await;
            }
            trigger_act_flush(st, &deps);

            let mut rep = build_base_reply(st, &deps);
            rep.newly_delivered_texts = texts;
            rep.newly_shown_atts = atts;
            rep.learned_left = learned_left;
            Ok(Reply(rep))
        }

        LogCmd::InboundAdvert {
            src,
            vc,
            back,
            need_body,
        } => {
            if is_live_connected(st, &deps) {
                let req_is_joined = if st.encrypted_mode {
                    logic::status_of_encrypted(&st.membership_events, &st.genesis, &src) == PeerStatus::J
                } else {
                    logic::status_of(&st.membership_events, &st.genesis, &src) == PeerStatus::J
                };
                let prefetched = prefetch_advert_events(
                    &deps,
                    &cache,
                    req_is_joined,
                    &vc,
                    if st.encrypted_mode { &need_body } else { &[] },
                )
                .await;
                let ctx = logic::AdvertReplyCtx {
                    room_id: &st.room_id,
                    me: &st.self_id,
                    delivered_ids: &cache.delivered_ids,
                    membership_events: &st.membership_events,
                    vc: &st.vc,
                    genesis: &st.genesis,
                    peers: &st.peers,
                    max_events_per_frame: st.max_events_per_frame as usize,
                    include_zero_vc: st.extended_features || st.encrypted_mode,
                };
                if st.encrypted_mode {
                    let (replies, away_refused) = logic::build_advert_replies_encrypted(
                        logic::EncryptedAdvertReplyArgs {
                            ctx: &ctx,
                            src: &src,
                            req_vc: &vc,
                            req_need_body: &need_body,
                            back,
                            my_inc: st.inc.max(1),
                            my_need_body: compute_need_body(st),
                            mutant_send_away_body: st.crypto_mutant_code == CRYPTO_MUTANT_SEND_AWAY_BODY,
                        },
                        |id| prefetched.get(id).cloned(),
                    );
                    if away_refused {
                        record_refusal_counter(st, &deps, RefusalCounter::AwayRefused).await;
                    }
                    st.wire_outbox.extend(replies);
                } else {
                    let replies = logic::build_advert_replies(&ctx, |id| prefetched.get(id).cloned(), &src, &vc, back);
                    st.wire_outbox.extend(replies);
                }
                trigger_act_flush(st, &deps);
            }
            Ok(Reply(build_base_reply(st, &deps)))
        }

        LogCmd::LinkChanged { link } => {
            let was_connected = st.last_connected;
            let prev_epoch = st.last_link_epoch;
            st.last_connected = link.connected;
            st.last_link_epoch = link.epoch;

            let link_dropped = was_connected && !link.connected;
            let link_reconnected = !was_connected && link.connected;
            let link_epoch_bumped = was_connected && link.connected && link.epoch != prev_epoch;

            let mut rep = build_base_reply(st, &deps);
            rep.link_dropped = link_dropped;
            rep.link_reconnected = link_reconnected;
            rep.link_epoch_bumped = link_epoch_bumped;
            Ok(Reply(rep))
        }

        LogCmd::MarkRead => {
            st.unread_stored = 0;
            st.persist_unread_dirty = Some(0);
            trigger_act_flush(st, &deps);
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Ok);
            Ok(Reply(rep))
        }

        LogCmd::Catchup { target } => {
            if is_live_connected(st, &deps) && target != st.self_id {
                let vc = if st.extended_features || st.encrypted_mode {
                    logic::vc_for_advert(&st.vc, &st.peers)
                } else {
                    st.vc.clone()
                };
                let body = FrameBody::Advert {
                    vc,
                    back: false,
                    inc: if st.encrypted_mode { st.inc.max(1) } else { 0 },
                    ctr: 0,
                    need_body: compute_need_body(st),
                };
                st.wire_outbox
                    .push(Envelope::pack(&st.room_id, &st.self_id, &target, &body));
                trigger_act_flush(st, &deps);
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Ok);
            Ok(Reply(rep))
        }

        LogCmd::CatchupAll | LogCmd::EmitAdverts => {
            if is_live_connected(st, &deps) {
                enqueue_adverts_to_all(st);
                trigger_act_flush(st, &deps);
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Ok);
            Ok(Reply(rep))
        }

        LogCmd::EmitLifecycleAnnounce => {
            if is_live_connected(st, &deps) {
                if st.encrypted_mode {
                    sync_room_meta_to_crypto(st, &deps).await;
                    let targets: Vec<PeerId> = st.peers.iter().filter(|p| p.as_str() != st.self_id).cloned().collect();
                    let _ = deps
                        .crypto_bridge
                        .ask(CryptoRoomBridge::EmitLifecycleAnnounce {
                            targets,
                            include_advert: true,
                        })
                        .await;
                } else {
                    enqueue_adverts_to_all(st);
                    trigger_act_flush(st, &deps);
                }
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::Ok);
            Ok(Reply(rep))
        }

        LogCmd::RequestAwayBody { id } => {
            let away_sk = if !st.encrypted_mode {
                None
            } else if let Some((sk, _)) = st.header_only.get(&id) {
                Some(sk.clone())
            } else {
                deps.delivered_fam
                    .try_get(&id)
                    .await
                    .ok()
                    .flatten()
                    .filter(|de| de.event.hdr.kind == EventKind::Text)
                    .map(|de| de.event.shown_key())
            };
            let is_own_away =
                away_sk.is_some_and(|sk| logic::away_key(&st.membership_events, &st.genesis, &st.self_id, &sk));
            let mut sent: u64 = 0;
            if is_own_away && is_live_connected(st, &deps) {
                let vc = logic::vc_for_advert(&st.vc, &st.peers);
                let body = FrameBody::Advert {
                    vc,
                    back: false,
                    inc: st.inc.max(1),
                    ctr: 0,
                    need_body: vec![id],
                };
                for target in st.peers.clone() {
                    if target == st.self_id || status_of_mode(st, &target) != PeerStatus::J {
                        continue;
                    }
                    let env = Envelope::pack(&st.room_id, &st.self_id, &target, &body);
                    let outcome =
                        crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, true).await?;
                    if outcome == NetSendOutcome::Accepted {
                        sent = sent.saturating_add(1);
                    }
                }
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::SentCount(sent));
            Ok(Reply(rep))
        }

        LogCmd::SendAwayBody { to, id } => {
            let mut sent = false;
            if st.encrypted_mode
                && is_live_connected(st, &deps)
                && let Some(mut ev) = fetch_event_with_key_ref(&deps, &cache, &id).await
                && ev.body.is_some()
            {
                ev.nb = false;
                let body = FrameBody::Events {
                    evs: vec![ev],
                    more: false,
                };
                let env = Envelope::pack(&st.room_id, &st.self_id, &to, &body);
                let outcome =
                    crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
                sent = outcome == NetSendOutcome::Accepted;
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::SentBool(sent));
            Ok(Reply(rep))
        }

        LogCmd::SendHeaderOnly { to, id } => {
            let mut sent = false;
            if st.encrypted_mode
                && is_live_connected(st, &deps)
                && let Some(mut ev) = fetch_event_with_key_ref(&deps, &cache, &id).await
                && ev.hdr.kind == EventKind::Text
            {
                ev.body = None;
                ev.nb = true;
                let body = FrameBody::Events {
                    evs: vec![ev],
                    more: false,
                };
                let env = Envelope::pack(&st.room_id, &st.self_id, &to, &body);
                let outcome =
                    crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
                sent = outcome == NetSendOutcome::Accepted;
            }
            let mut rep = build_base_reply(st, &deps);
            rep.outcome = Some(CmdOutcome::SentBool(sent));
            Ok(Reply(rep))
        }

        LogCmd::AntiEntropyTick => {
            let my_status = status_of_mode(st, &st.self_id);
            if st.anti_entropy_ms == 0 || my_status == PeerStatus::L {
                cancel_anti_entropy_timer(st);
                return Ok(Reply(build_base_reply(st, &deps)));
            }
            // Re-arm before any side effect (no awaits in this handler, explicit error handling).
            arm_anti_entropy_timer(st, &deps);
            let connected = is_live_connected(st, &deps);
            st.last_connected = connected;
            st.anti_entropy_ticks = st.anti_entropy_ticks.saturating_add(1);
            if connected {
                enqueue_adverts_to_all(st);
                trigger_act_flush(st, &deps);
            }
            Ok(Reply(build_base_reply(st, &deps)))
        }
    }
}

// Handler 2: act (idempotent outbox drain)

async fn on_log_act(
    _msg: In<LogActCmd>,
    st: &mut RoomCoreState,
    mut cache: Local<LogCache>,
    deps: LogDeps,
) -> Result<(), CallError> {
    let _ = ensure_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() {
        return Ok(());
    }

    // 1. Drain `persist_log_outbox` one idempotent `store/Put@1` per handler turn so a crash rolls
    //    back at most the single in-flight item and replays cleanly on `ModRestart`.
    if let Some(front) = st.persist_log_outbox.first().cloned() {
        let res = if front.body_upgrade_only {
            persist_body_upgrade(&deps, &front.ev).await
        } else {
            persist_log_entry(&deps, &front.ev, front.own_next_seq).await
        };
        match res {
            Ok(true) => {
                if !st.persist_log_outbox.is_empty() {
                    st.persist_log_outbox.remove(0);
                }
                trigger_act_flush(st, &deps);
            }
            Ok(false) => {
                funga_stroma::log(&format!(
                    "chat-room/log({}): store/Put@1 refused (storage full) while draining persist_log_outbox",
                    st.room_id
                ));
            }
            Err(CallError::Full) => arm_log_act_retry(&deps),
            Err(e) => return Err(e),
        }
        return Ok(());
    }

    // 2. Persist dirty `unread` counter (coalesced, idempotent `store/Put@1`)
    if let Some(u) = st.persist_unread_dirty {
        match persist_unread(&deps, u).await {
            Ok(true) => {
                if st.persist_unread_dirty == Some(u) {
                    st.persist_unread_dirty = None;
                }
                trigger_act_flush(st, &deps);
            }
            Ok(false) => {
                funga_stroma::log(&format!(
                    "chat-room/log({}): store/Put refused (storage full) while persisting unread",
                    st.room_id
                ));
            }
            Err(CallError::Full) => arm_log_act_retry(&deps),
            Err(e) => return Err(e),
        }
        return Ok(());
    }

    // 3. Drain `wire_outbox` one idempotent `net_send` / `crypto_send` per handler turn.
    //    On transient `CallError::Full`, keep the envelope in `wire_outbox` and retry.
    if let Some(env) = st.wire_outbox.first().cloned() {
        let stamp_ctr = st.encrypted_mode
            && env
                .unpack_body()
                .ok()
                .is_some_and(|b| matches!(b, FrameBody::Advert { ctr: 0, .. }));
        match crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, stamp_ctr).await {
            Err(CallError::Full) => {
                arm_log_act_retry(&deps);
            }
            _ => {
                if !st.wire_outbox.is_empty() {
                    st.wire_outbox.remove(0);
                }
                trigger_act_flush(st, &deps);
            }
        }
        return Ok(());
    }

    // 4. Drain deferred post-join lifecycle announcement (`KeyAnnounce` + `Advert`).
    if st.lifecycle_announce_pending {
        if st.encrypted_mode && is_live_connected(st, &deps) {
            let targets: Vec<PeerId> = st.peers.iter().filter(|p| p.as_str() != st.self_id).cloned().collect();
            match deps
                .crypto_bridge
                .ask(CryptoRoomBridge::EmitLifecycleAnnounce {
                    targets,
                    include_advert: true,
                })
                .await
            {
                Err(CallError::Full) => arm_log_act_retry(&deps),
                _ => st.lifecycle_announce_pending = false,
            }
        } else {
            st.lifecycle_announce_pending = false;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(cond: bool, msg: &str) -> Result<(), String> {
        if cond { Ok(()) } else { Err(msg.to_string()) }
    }

    fn sample_att(seq: u64, name_len: usize) -> ShownAttInfo {
        ShownAttInfo {
            id: EventId::new("A", seq),
            shown_key: ShownKey::new(seq, "A", seq),
            sender: "A".to_string(),
            desc: AttachmentDesc {
                root: [0xAB; 32],
                size: 4096,
                n_chunks: 1,
                chunk_size: 4096,
                name: "x".repeat(name_len),
                mime: "application/octet-stream".to_string(),
                key_ref: String::new(),
            },
        }
    }

    #[test]
    fn boot_shown_atts_portions_respect_byte_bound_and_cover_all() -> Result<(), String> {
        let all: Vec<ShownAttInfo> = (1..=6).map(|s| sample_att(s, 300)).collect();
        let one_len = all.first().and_then(|x| x.encoded_len()).unwrap_or(0);
        check(one_len > 300, "sample attachment should encode past 300 bytes")?;
        // Budget fits at most 2 items per portion.
        let budget = one_len.saturating_mul(2).saturating_add(16);

        let mut offset = Some(0usize);
        let mut collected = Vec::new();
        let mut portions = 0usize;
        while let Some(off) = offset {
            let (part, next) = take_shown_atts_portion(&all, off, budget);
            check(!part.is_empty(), "non-empty portion expected")?;
            check(part.len() <= 2, "portion must respect byte budget")?;
            collected.extend(part);
            portions = portions.saturating_add(1);
            offset = next;
        }
        check(portions == 3, "6 items at 2/portion must produce 3 portions")?;
        check(collected == all, "portions must reconstruct exact sequence")?;

        // Single oversized item still makes progress without spinning.
        let (big, next) = take_shown_atts_portion(&all, 0, 1);
        check(big.len() == 1, "oversized single item must still make progress")?;
        check(next == Some(1), "oversized single item must advance offset")?;
        Ok(())
    }
}
