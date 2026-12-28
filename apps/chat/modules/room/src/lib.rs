//! `chat-room` — messaging room WebAssembly module (`wasm32-unknown-unknown`) on Stroma.
//!
//! Architecture (acyclic DAG of face-only `Plugin`s inside one module):
//! ```text
//!   RoomCoordinator (thin serialized group)
//!     ├── RoomLogPlugin        (O(1) core state, per-entry versioned log, delivered/shown families,
//!     │                         roster, invitations_for_me, unread, named anti_entropy timer,
//!     │                         Decide -> PersistDecided -> one-way LogActCmd::Flush)
//!     ├── PresencePlugin       (volatile presence/typing, persisted inc, Decide -> PresenceActCmd)
//!     ├── AttachmentPlugin     (BLAKE3 Merkle chunks+proofs, lazy restore, W=8 puller via AttActCmd,
//!     │                         per-instance keyed FileIo@2 with SaveAbort & pass-2 verification)
//!     └── RoomDebugPlugin      (separate non-open grant-gated DebugCmd@1 for test injections only)
//! ```
//!
//! All own-kinds are instance-relative (`Cmd@1`, `DebugCmd@1`, `Roster@1`, `InvitationsForMe@1`,
//! `Unread@1`, `PresenceView@1`, `AttView@1`, `DebugRoomState@1`, `Delivered@1`, `Shown@1`),
//! allowing multiple rooms (`room-main`, `room-R2`, ...) to run simultaneously as loader-named
//! instances. No `export_open` declarations; all host dependencies (including `FileIo@2`
//! and `net/CheckBulkCap@1`) are explicitly key-granted per instance.

pub mod attachment_plugin;
pub mod log_plugin;
pub mod logic;
pub mod presence_plugin;

use crate::attachment_plugin::{AttCmd, AttDebugSnap, AttDelta, AttachmentPlugin};
use crate::log_plugin::{LogActCmd, LogCmd, LogDebugSnap, LogReply, RoomLogPlugin};
use crate::presence_plugin::{PresenceActCmd, PresenceCmd, PresenceDebugSnap, PresenceDelta, PresencePlugin};
use chat_proto::{
    AttachmentView, CmdOutcome, CryptoPlainIn, CryptoRoomBridge, CryptoRoomCheckBulkCap, CryptoRoomCheckRelCap,
    CryptoRoomSend, DebugRoomState, DeliveredEvent, Envelope, EventCryptoCheck, EventId, FileChooseReq, FileCloseReq,
    FileReadSliceReq, FileSaveAbortReq, FileSaveFinishReq, FileSaveOpenReq, FileSaveWriteReq, FrameBody,
    InvitationsForMe, NetCheckBulkCap, NetCheckRelCap, NetLinkState, NetRecvFrame, NetSendFrame, NetSendOutcome,
    PROTOCOL_VERSION, PeerId, PeerStatus, PresenceView, RefuseCode, RoomCmd, RoomConfig, RoomDebugCmd, RoomId,
    RoomRoster, ShownEntry, UnreadCount,
};
use funga_stroma::{
    CallError, In, Inputs, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, State, To, Watch,
};
use funga_trametes::{Delete, Get, KeyQuery, List, Put, Scan};
use std::time::Duration;

/// Send one outbound room frame through either direct host `net/*` (plaintext mode) or the sibling
/// `"crypto"` module's exported `crypto/RoomSend@1` face (encrypted mode).
pub(crate) async fn send_room_frame(
    encrypted_mode: bool,
    net_send: To<NetSendFrame>,
    crypto_send: To<CryptoRoomSend>,
    env: Envelope,
    stamp_advert_ctr: bool,
) -> Result<NetSendOutcome, CallError> {
    if encrypted_mode {
        let Ok(body) = env.unpack_body() else {
            return Ok(NetSendOutcome::Disconnected);
        };
        crypto_send
            .ask(CryptoRoomSend {
                dst: env.dst,
                body,
                stamp_advert_ctr,
            })
            .await
    } else {
        net_send.ask(NetSendFrame::from_envelope(env)).await
    }
}

/// Pre-check `rel` queue capacity through either host `net/CheckRelCap@1` or `"crypto"`.
pub(crate) async fn check_rel_cap(
    encrypted_mode: bool,
    net_check: To<NetCheckRelCap>,
    crypto_check: To<CryptoRoomCheckRelCap>,
    targets: Vec<PeerId>,
) -> Result<bool, CallError> {
    if encrypted_mode {
        crypto_check.ask(CryptoRoomCheckRelCap { targets }).await
    } else {
        net_check.ask(NetCheckRelCap { targets }).await
    }
}

/// Pre-check `bulk` queue capacity through either host `net/CheckBulkCap@1` or `"crypto"`.
pub(crate) async fn check_bulk_cap(
    encrypted_mode: bool,
    net_check: To<NetCheckBulkCap>,
    crypto_check: To<CryptoRoomCheckBulkCap>,
    target: PeerId,
) -> Result<bool, CallError> {
    if encrypted_mode {
        crypto_check.ask(CryptoRoomCheckBulkCap { target }).await
    } else {
        net_check.ask(NetCheckBulkCap { target }).await
    }
}

/// Read the host's monotonic clock (default) or wall clock (when configured with `use_wall_clock`)
/// via `funga_stroma::try_now_ns` / `funga_stroma::try_wall_now_ms`.
pub(crate) fn read_clock_ms(use_wall: bool) -> Result<i64, CallError> {
    if use_wall {
        funga_stroma::try_wall_now_ms()
    } else {
        Ok(i64::try_from(funga_stroma::try_now_ns()? / 1_000_000).unwrap_or(i64::MAX))
    }
}

/// Paginated prefix key+value scan via `funga_trametes::Scan` (`store/Scan@1`).
///
/// Callers pass `page_limit` sized to the maximum value size under `prefix` so each `Scan` reply
/// stays well under the 8 MiB message limit (for example `32` for 64 KiB text/body records,
/// `256` for tiny metadata records).
pub(crate) async fn store_scan_prefix_all(
    scan: To<Scan>,
    prefix: &str,
    page_limit: u32,
) -> Result<Result<Vec<(String, Vec<u8>)>, String>, CallError> {
    let limit = page_limit.max(1);
    let mut query = KeyQuery::prefix(prefix);
    let mut all = Vec::new();
    loop {
        let batch = match scan
            .ask(Scan {
                query: query.clone(),
                limit,
            })
            .await?
        {
            Ok(b) => b,
            Err(e) => return Ok(Err(e)),
        };
        let n = batch.len();
        let last = batch.last().map(|(k, _)| k.clone());
        all.extend(batch);
        if n < limit as usize {
            break;
        }
        if let Some(lk) = last {
            query = query.after(&lk);
        } else {
            break;
        }
    }
    Ok(Ok(all))
}

/// Paginated prefix key list via `funga_trametes::List` (`store/List@1`).
pub(crate) async fn store_list_prefix_all(
    list: To<List>,
    prefix: &str,
) -> Result<Result<Vec<String>, String>, CallError> {
    const PAGE: u32 = 512;
    let mut query = KeyQuery::prefix(prefix);
    let mut all = Vec::new();
    loop {
        let batch = match list
            .ask(List {
                query: query.clone(),
                limit: PAGE,
            })
            .await?
        {
            Ok(b) => b,
            Err(e) => return Ok(Err(e)),
        };
        let n = batch.len();
        let last = batch.last().cloned();
        all.extend(batch);
        if n < PAGE as usize {
            break;
        }
        if let Some(lk) = last {
            query = query.after(&lk);
        } else {
            break;
        }
    }
    Ok(Ok(all))
}

// Coordinator private types

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "CoordState@2", key = ())]
struct CoordState {
    room_id: RoomId,
    self_id: String,
    extended_features: bool,
    encrypted_mode: bool,
    auto_pull: bool,
    halt_on_corrupt: bool,
    use_wall_clock: bool,
    sweep_ms: u64,
    presence_heartbeat_ms: u64,
    timer_errors: u64,
    store_corrupt: Option<String>,
    pending_log_flush: bool,
    pending_auto_pull: bool,
    pending_pres_deltas: Vec<PresenceDelta>,
    pending_att_deltas: Vec<AttDelta>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "CoordDebugSnap@1", key = ())]
struct CoordDebugSnap {
    timer_errors: u64,
}

/// Group-scoped hydration marker; shared across all coordinator handlers and rebuilt fresh on
/// cold boot and in-place restart.
#[derive(Default)]
struct CoordCache {
    hydrated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "CoordBoot@1", key = (), reply = ())]
struct CoordBootMsg;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "CoordLink@1", key = (), reply = ())]
struct CoordLinkMsg(NetLinkState);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "CoordTimer@1", key = (), reply = ())]
enum CoordTimerMsg {
    Sweep,
    Heartbeat,
    RetryOutboxes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "CoordAutoPull@1", key = (), reply = ())]
struct CoordAutoPullMsg;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CoordDebugFwd@1", key = (), reply = CmdOutcome)]
struct CoordDebugFwdMsg(RoomDebugCmd);

#[derive(Inputs)]
struct CoordDeps {
    cfg: Read<RoomConfig>,
    log_cmd: To<LogCmd>,
    log_act: To<LogActCmd>,
    pres_cmd: To<PresenceCmd>,
    pres_act: To<PresenceActCmd>,
    pres_delta: To<PresenceDelta>,
    att_cmd: To<AttCmd>,
    att_delta: To<AttDelta>,
    timer_self: To<CoordTimerMsg>,
    auto_pull_self: To<CoordAutoPullMsg>,
    link_self: To<CoordLinkMsg>,
}

// Separate grant-gated debug plugin

/// Face-only debug plugin exporting `DebugCmd@1` (non-open, never granted to production UIs).
struct RoomDebugPlugin {
    to_coord: To<CoordDebugFwdMsg>,
}

async fn on_room_debug_cmd(
    msg: In<RoomDebugCmd>,
    to_coord: To<CoordDebugFwdMsg>,
) -> Result<Reply<CmdOutcome>, CallError> {
    let out = to_coord.ask(CoordDebugFwdMsg(msg.into_inner())).await?;
    Ok(Reply(out))
}

impl Plugin for RoomDebugPlugin {
    type Face = ();

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let debug_cmd = s.message::<RoomDebugCmd>(());
        s.actor(on_room_debug_cmd, (debug_cmd, self.to_coord));
        Ok(())
    }
}

// Combined debug view

fn derive_coord_debug(st: Watch<CoordState>) -> Out<CoordDebugSnap> {
    CoordDebugSnap {
        timer_errors: st.timer_errors,
    }
}

fn derive_debug_room_state(
    log_d: Watch<LogDebugSnap>,
    pres_d: Watch<PresenceDebugSnap>,
    att_d: Watch<AttDebugSnap>,
    coord_d: Watch<CoordDebugSnap>,
) -> Out<DebugRoomState> {
    let corrupt = log_d
        .store_corrupt
        .clone()
        .or_else(|| pres_d.store_corrupt.clone())
        .or_else(|| att_d.store_corrupt.clone());
    DebugRoomState {
        next_seq: if corrupt.is_some() { 0 } else { log_d.next_seq },
        delivered_count: log_d.delivered_count,
        held_count: log_d.held_count,
        vc: log_d.vc.clone(),
        leaves: log_d.leaves.clone(),
        family_sync_writes: log_d.family_sync_writes,
        anti_entropy_ticks: log_d.anti_entropy_ticks,
        timer_errors: log_d.timer_errors.saturating_add(coord_d.timer_errors),
        store_corrupt: corrupt,
        inc: pres_d.inc,
        outstanding: att_d.outstanding.clone(),
        have: att_d.have.clone(),
        att_status: att_d.att_status.clone(),
        quota: att_d.quota,
        bad_chunks: att_d.bad_chunks.clone(),
        unsolicited: att_d.unsolicited,
        bad_reqs: att_d.bad_reqs.clone(),
        unread: log_d.unread,
        held_header_only: log_d.held_header_only.clone(),
        need_body: log_d.need_body.clone(),
        unreadable_atts: att_d.unreadable_atts.clone(),
        stored_bodies: log_d.stored_bodies.clone(),
        away_body_ids: log_d.away_body_ids.clone(),
        display: log_d.display.clone(),
    }
}

// Coordinator helpers

fn arm_sweep_timer(st: &mut CoordState, deps: &CoordDeps) {
    if let Err(err) = funga_stroma::after(
        "clock_sweep",
        Duration::from_millis(st.sweep_ms),
        deps.timer_self,
        CoordTimerMsg::Sweep,
    ) {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/coord({}): funga_stroma::after(clock_sweep) refused: {err}",
            st.room_id
        ));
    }
}

fn cancel_sweep_timer(st: &mut CoordState) {
    if let Err(err) = funga_stroma::cancel_timer("clock_sweep") {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/coord({}): funga_stroma::cancel_timer(clock_sweep) refused: {err}",
            st.room_id
        ));
    }
}

fn arm_heartbeat_timer(st: &mut CoordState, deps: &CoordDeps) {
    if let Err(err) = funga_stroma::after(
        "pres_heartbeat",
        Duration::from_millis(st.presence_heartbeat_ms),
        deps.timer_self,
        CoordTimerMsg::Heartbeat,
    ) {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/coord({}): funga_stroma::after(pres_heartbeat) refused: {err}",
            st.room_id
        ));
    }
}

fn cancel_heartbeat_timer(st: &mut CoordState) {
    if let Err(err) = funga_stroma::cancel_timer("pres_heartbeat") {
        st.timer_errors = st.timer_errors.saturating_add(1);
        funga_stroma::log(&format!(
            "chat-room/coord({}): funga_stroma::cancel_timer(pres_heartbeat) refused: {err}",
            st.room_id
        ));
    }
}

fn sync_live_timers(st: &mut CoordState, deps: &CoordDeps, my_status: PeerStatus) {
    if st.store_corrupt.is_none() && st.extended_features && st.sweep_ms > 0 && my_status != PeerStatus::L {
        arm_sweep_timer(st, deps);
    } else {
        cancel_sweep_timer(st);
    }

    if st.store_corrupt.is_none() && st.extended_features && st.presence_heartbeat_ms > 0 && my_status == PeerStatus::J
    {
        arm_heartbeat_timer(st, deps);
    } else {
        cancel_heartbeat_timer(st);
    }
}

fn arm_coord_retry(deps: &CoordDeps) {
    let _ = funga_stroma::after(
        "coord_retry",
        Duration::from_millis(20),
        deps.timer_self,
        CoordTimerMsg::RetryOutboxes,
    );
}

fn drain_coord_outboxes(st: &mut CoordState, deps: &CoordDeps) {
    let mut need_retry = false;

    if st.pending_log_flush {
        match deps.log_act.try_send(LogActCmd::Flush) {
            Ok(()) => st.pending_log_flush = false,
            Err(CallError::Full) => need_retry = true,
            Err(e) => {
                st.pending_log_flush = false;
                funga_stroma::log(&format!(
                    "chat-room/coord({}): LogActCmd::Flush try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }

    while let Some(front) = st.pending_pres_deltas.first().cloned() {
        match deps.pres_delta.try_send(front) {
            Ok(()) => {
                st.pending_pres_deltas.remove(0);
            }
            Err(CallError::Full) => {
                need_retry = true;
                break;
            }
            Err(e) => {
                st.pending_pres_deltas.remove(0);
                funga_stroma::log(&format!(
                    "chat-room/coord({}): PresenceDelta try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }

    while let Some(front) = st.pending_att_deltas.first().cloned() {
        match deps.att_delta.try_send(front) {
            Ok(()) => {
                st.pending_att_deltas.remove(0);
            }
            Err(CallError::Full) => {
                need_retry = true;
                break;
            }
            Err(e) => {
                st.pending_att_deltas.remove(0);
                funga_stroma::log(&format!(
                    "chat-room/coord({}): AttDelta try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }

    if st.pending_auto_pull {
        if st.auto_pull && st.extended_features {
            match deps.auto_pull_self.try_send(CoordAutoPullMsg) {
                Ok(()) => st.pending_auto_pull = false,
                Err(CallError::Full) => need_retry = true,
                Err(e) => {
                    st.pending_auto_pull = false;
                    funga_stroma::log(&format!(
                        "chat-room/coord({}): CoordAutoPullMsg try_send returned {e}",
                        st.room_id
                    ));
                }
            }
        } else {
            st.pending_auto_pull = false;
        }
    }

    if need_retry {
        arm_coord_retry(deps);
    }
}

fn send_auto_pull(st: &mut CoordState, deps: &CoordDeps) {
    if st.auto_pull && st.extended_features {
        st.pending_auto_pull = true;
        drain_coord_outboxes(st, deps);
    }
}

/// Propagate committed `RoomLogPlugin` deltas via `try_send` (no awaits) so `on_room_cmd`
/// commits deltas and `LogActCmd::Flush` atomically with `Reply(Recorded)`. Any delta or kick
/// refused with `Full` stays in `CoordState` and is retried via `CoordTimerMsg::RetryOutboxes`.
fn fanout_after_commit(st: &mut CoordState, deps: &CoordDeps, rep: &LogReply) {
    if rep.need_act_flush {
        st.pending_log_flush = true;
    }
    if !rep.newly_delivered_texts.is_empty() {
        st.pending_pres_deltas
            .push(PresenceDelta::OnDeliveredTexts(rep.newly_delivered_texts.clone()));
    }
    if !rep.newly_shown_atts.is_empty() {
        st.pending_att_deltas
            .push(AttDelta::OnShownAtts(rep.newly_shown_atts.clone()));
    }
    if !rep.learned_left.is_empty() {
        st.pending_pres_deltas
            .push(PresenceDelta::OnPeersLeft(rep.learned_left.clone()));
        st.pending_att_deltas
            .push(AttDelta::OnPeersLeft(rep.learned_left.clone()));
    }
    if rep.self_left {
        st.pending_pres_deltas.push(PresenceDelta::OnSelfLeft);
        st.pending_att_deltas.push(AttDelta::OnSelfLeft);
        sync_live_timers(st, deps, rep.my_status);
    }
    drain_coord_outboxes(st, deps);
}

/// Hydrate coordinator and all 3 plugins on cold boot and in-place restart.
async fn ensure_coord_hydrated(st: &mut CoordState, deps: &CoordDeps, cache: &mut CoordCache) -> Result<(), CallError> {
    if cache.hydrated {
        return Ok(());
    }
    // Pre-warm one 64 KiB wasm32 heap slab at boot so the first inbound event (such as a refused
    // oversized attachment claim) does not trigger an incidental `memory.grow(1)` page jump.
    let heap_warm = vec![0u8; 48 * 1024];
    std::hint::black_box(&heap_warm);
    drop(heap_warm);
    let cfg = deps.cfg.get()?.unwrap_or_default();
    st.extended_features = cfg.extended_features;
    st.encrypted_mode = cfg.encrypted_mode;
    st.auto_pull = cfg.auto_pull;
    st.halt_on_corrupt = cfg.halt_on_corrupt;
    st.use_wall_clock = cfg.use_wall_clock;
    st.sweep_ms = cfg.sweep_ms;
    st.presence_heartbeat_ms = cfg.presence_heartbeat_ms;

    if let Some(reason) = st.store_corrupt.clone() {
        if st.halt_on_corrupt {
            funga_stroma::halt_failed(&reason);
        }
        cache.hydrated = true;
        return Ok(());
    }

    // 1. Boot / re-hydrate RoomLogPlugin first (reconciles pending_decide, own_next_seq, outboxes)
    let log_rep = deps.log_cmd.ask(LogCmd::Boot).await?;
    st.room_id = log_rep.room_id.clone();
    st.self_id = log_rep.self_id.clone();

    if let Some(err) = log_rep.store_corrupt {
        st.store_corrupt = Some(err);
        cache.hydrated = true;
        return Ok(());
    }

    // 2. Boot / re-hydrate PresencePlugin (persists `inc` on cold boot and encrypted-mode restart)
    let pres_rep = deps
        .pres_cmd
        .ask(PresenceCmd::Boot {
            room_id: log_rep.room_id.clone(),
            self_id: log_rep.self_id.clone(),
            max_text_seq: log_rep.max_text_seq.clone(),
        })
        .await?;
    if let Some(err) = pres_rep.store_corrupt {
        st.store_corrupt = Some(err);
        cache.hydrated = true;
        return Ok(());
    }

    // 2b. Share durable `inc` with RoomLogPlugin and push initial room metadata to `"crypto"`.
    if st.encrypted_mode {
        let _ = deps.log_cmd.ask(LogCmd::SetInc { inc: pres_rep.inc }).await?;
    }

    // 3. Boot / re-hydrate AttachmentPlugin in byte-bounded `{ first, last }` portions
    //    (lazy-lists `chunk/` keys without reading chunk bytes).
    let mut next_att_offset = log_rep.boot_shown_atts_next;
    let mut att_rep = deps
        .att_cmd
        .ask(AttCmd::Boot {
            room_id: log_rep.room_id.clone(),
            self_id: log_rep.self_id.clone(),
            restored_shown_atts: log_rep.newly_shown_atts.clone(),
            first: true,
            last: next_att_offset.is_none(),
        })
        .await?;
    if let Some(err) = att_rep.store_corrupt {
        st.store_corrupt = Some(err);
        cache.hydrated = true;
        return Ok(());
    }
    while let Some(offset) = next_att_offset {
        let portion_rep = deps.log_cmd.ask(LogCmd::BootShownAttsPortion { offset }).await?;
        if let Some(err) = portion_rep.store_corrupt {
            st.store_corrupt = Some(err);
            cache.hydrated = true;
            return Ok(());
        }
        next_att_offset = portion_rep.boot_shown_atts_next;
        att_rep = deps
            .att_cmd
            .ask(AttCmd::Boot {
                room_id: log_rep.room_id.clone(),
                self_id: log_rep.self_id.clone(),
                restored_shown_atts: portion_rep.newly_shown_atts,
                first: false,
                last: next_att_offset.is_none(),
            })
            .await?;
        if let Some(err) = att_rep.store_corrupt {
            st.store_corrupt = Some(err);
            cache.hydrated = true;
            return Ok(());
        }
    }

    st.store_corrupt = None;
    cache.hydrated = true;

    // 4. Arm live sweep/heartbeat timers if enabled
    sync_live_timers(st, deps, log_rep.my_status);

    // 5. On cold crash-restart while connected, announce and advert after all 3 plugins booted.
    if log_rep.is_fresh_boot && log_rep.is_restart && log_rep.connected {
        let _ = deps.log_cmd.ask(LogCmd::EmitLifecycleAnnounce).await?;
    }

    // 6. In live auto-pull mode, pull any pending admitted attachments right after boot
    if st.auto_pull && st.extended_features && log_rep.connected && log_rep.my_status == PeerStatus::J {
        send_auto_pull(st, deps);
    }

    Ok(())
}

// Coordinator handlers

async fn on_coord_boot(
    _m: In<CoordBootMsg>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await
}

async fn on_coord_auto_pull(
    _m: In<CoordAutoPullMsg>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() || !st.auto_pull || !st.extended_features {
        return Ok(());
    }
    let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
    if snap.connected && snap.my_status == PeerStatus::J {
        match deps.att_cmd.try_send(AttCmd::Pull {
            connected: snap.connected,
            my_status: snap.my_status,
            roster: snap.roster,
            peers: snap.peers,
        }) {
            Ok(()) => {}
            Err(CallError::Full) => {
                st.pending_auto_pull = true;
                arm_coord_retry(&deps);
            }
            Err(e) => {
                funga_stroma::log(&format!(
                    "chat-room/coord({}): AttCmd::Pull try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }
    drain_coord_outboxes(st, &deps);
    Ok(())
}

async fn on_room_cmd(
    msg: In<RoomCmd>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<Reply<CmdOutcome>, CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    let cmd = msg.into_inner();

    if matches!(cmd, RoomCmd::SyncReady) {
        return Ok(Reply(CmdOutcome::Ok));
    }

    if let Some(ref reason) = st.store_corrupt {
        return Ok(Reply(CmdOutcome::Refused {
            code: RefuseCode::Other,
            reason: reason.clone(),
        }));
    }

    match cmd {
        RoomCmd::SyncReady => Ok(Reply(CmdOutcome::Ok)),

        RoomCmd::Send { text, reply } => {
            let decided = deps.log_cmd.ask(LogCmd::DecideSend { text, reply }).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::Invite { tgt } => {
            let decided = deps.log_cmd.ask(LogCmd::DecideInvite { tgt }).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::Join { inv } => {
            let decided = deps.log_cmd.ask(LogCmd::DecideJoin { inv }).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            sync_live_timers(st, &deps, rep.my_status);
            if rep.connected && rep.my_status == PeerStatus::J {
                send_auto_pull(st, &deps);
            }
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::Leave => {
            let decided = deps.log_cmd.ask(LogCmd::DecideLeave).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::Catchup { target } => {
            let rep = deps.log_cmd.ask(LogCmd::Catchup { target }).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::CatchupAll => {
            let rep = deps.log_cmd.ask(LogCmd::CatchupAll).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::MarkRead => {
            let rep = deps.log_cmd.ask(LogCmd::MarkRead).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::SetPresence { state } => {
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            // Handler 1: decide `my_state` & `ctr += 1` + enqueue `wire_outbox` (zero awaits!)
            let _ = deps
                .pres_cmd
                .ask(PresenceCmd::SetPresence {
                    state,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
            // Handler 2: drain `wire_outbox` and count accepted frames
            let sent = deps.pres_act.ask(PresenceActCmd::FlushAndCount).await?;
            Ok(Reply(CmdOutcome::SentCount(sent)))
        }

        RoomCmd::SetTyping { on } => {
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            // Handler 1: decide `ctr += 1` + enqueue `wire_outbox` (zero awaits!)
            let _ = deps
                .pres_cmd
                .ask(PresenceCmd::SetTyping {
                    on,
                    next_seq: snap.next_seq,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
            // Handler 2: drain `wire_outbox` and count accepted frames
            let sent = deps.pres_act.ask(PresenceActCmd::FlushAndCount).await?;
            Ok(Reply(CmdOutcome::SentCount(sent)))
        }

        RoomCmd::Sweep => {
            // One clock read runs (1) presence/typing sweep and (2) attachment request expiry.
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            let now_ms = read_clock_ms(st.use_wall_clock)?;
            let _ = deps.pres_cmd.ask(PresenceCmd::Sweep { now_ms }).await?;
            let _ = deps
                .att_cmd
                .ask(AttCmd::OnClockRead {
                    now_ms,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
            if snap.connected && snap.my_status == PeerStatus::J {
                send_auto_pull(st, &deps);
            }
            Ok(Reply(CmdOutcome::Ok))
        }

        RoomCmd::SendAttachment {
            text,
            reply,
            data,
            chunk_size,
            name,
            mime,
        } => {
            // Check order: 1. not_member, 2. bad_reply, 3. too_large, 4. quota, 5. queue_full.
            let pre = deps
                .log_cmd
                .ask(LogCmd::PrecheckAttText {
                    text: text.clone(),
                    reply: reply.clone(),
                })
                .await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = pre.outcome {
                return Ok(Reply(out));
            }
            let size = data.len() as u64;
            let lim = deps.att_cmd.ask(AttCmd::CheckCreateLimits { size, chunk_size }).await?;
            if !lim.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: lim.refuse_code.unwrap_or(RefuseCode::TooLarge),
                    reason: lim.refuse_reason.unwrap_or_else(|| "attachment limit refused".into()),
                }));
            }
            let cap = deps.log_cmd.ask(LogCmd::CheckRelCapForText).await?;
            if !cap.rel_cap_ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::QueueFull,
                    reason: "reliable queue full".into(),
                }));
            }

            let ev_id = EventId::new(pre.self_id.clone(), pre.next_seq);
            let stored = deps
                .att_cmd
                .ask(AttCmd::StoreOwnAttachment {
                    id: ev_id.clone(),
                    data,
                    chunk_size,
                    name,
                    mime,
                    bad_key: false,
                })
                .await?;
            if !stored.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: stored.refuse_code.unwrap_or(RefuseCode::StorageFull),
                    reason: stored
                        .refuse_reason
                        .unwrap_or_else(|| "failed to persist attachment chunks".into()),
                }));
            }
            let Some(desc) = stored.desc else {
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: "missing attachment descriptor".into(),
                }));
            };
            let stored_size = desc.size;

            let decided = deps.log_cmd.ask(LogCmd::DecideAttText { text, reply, desc }).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = decided.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            let commit = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = commit.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            fanout_after_commit(st, &deps, &commit);
            Ok(Reply(commit.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::SendAttachmentFromFile {
            text,
            reply,
            chunk_size,
            pick_token,
        } => {
            let pre = deps
                .log_cmd
                .ask(LogCmd::PrecheckAttText {
                    text: text.clone(),
                    reply: reply.clone(),
                })
                .await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = pre.outcome {
                return Ok(Reply(out));
            }
            let chosen = deps.att_cmd.ask(AttCmd::ChooseFile { token: pick_token }).await?;
            if !chosen.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: chosen.refuse_code.unwrap_or(RefuseCode::Other),
                    reason: chosen.refuse_reason.unwrap_or_else(|| "file chooser failed".into()),
                }));
            }
            let Some(meta) = chosen.picked_file else {
                return Ok(Reply(CmdOutcome::Ok));
            };
            let size = meta.size;
            let handle = meta.handle.clone();

            let lim = deps.att_cmd.ask(AttCmd::CheckCreateLimits { size, chunk_size }).await?;
            if !lim.ok {
                let _ = deps.att_cmd.ask(AttCmd::CloseFile { handle }).await?;
                return Ok(Reply(CmdOutcome::Refused {
                    code: lim.refuse_code.unwrap_or(RefuseCode::TooLarge),
                    reason: lim.refuse_reason.unwrap_or_else(|| "attachment limit refused".into()),
                }));
            }
            let cap = deps.log_cmd.ask(LogCmd::CheckRelCapForText).await?;
            if !cap.rel_cap_ok {
                let _ = deps.att_cmd.ask(AttCmd::CloseFile { handle }).await?;
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::QueueFull,
                    reason: "reliable queue full".into(),
                }));
            }

            let ev_id = EventId::new(pre.self_id.clone(), pre.next_seq);
            let stored = deps
                .att_cmd
                .ask(AttCmd::StoreOwnAttachmentFromFile {
                    id: ev_id.clone(),
                    meta,
                    chunk_size,
                })
                .await?;
            if !stored.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: stored.refuse_code.unwrap_or(RefuseCode::StorageFull),
                    reason: stored
                        .refuse_reason
                        .unwrap_or_else(|| "failed to store streamed file".into()),
                }));
            }
            let Some(desc) = stored.desc else {
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: "missing streamed attachment descriptor".into(),
                }));
            };
            let stored_size = desc.size;

            let decided = deps.log_cmd.ask(LogCmd::DecideAttText { text, reply, desc }).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = decided.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            let commit = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = commit.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            fanout_after_commit(st, &deps, &commit);
            Ok(Reply(commit.outcome.unwrap_or(CmdOutcome::Ok)))
        }

        RoomCmd::SaveAttachmentToFile { id, save_token } => {
            let rep = deps
                .att_cmd
                .ask(AttCmd::SaveAttachmentToFile { id, save_token })
                .await?;
            if let Some(err) = rep.store_corrupt {
                st.store_corrupt = Some(err.clone());
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: err,
                }));
            }
            if let Some(receipt) = rep.save_receipt {
                Ok(Reply(CmdOutcome::SaveDone(receipt)))
            } else {
                Ok(Reply(CmdOutcome::Refused {
                    code: rep.refuse_code.unwrap_or(RefuseCode::Other),
                    reason: rep.refuse_reason.unwrap_or_else(|| "failed to save attachment".into()),
                }))
            }
        }

        RoomCmd::RequestAttachment { id } => {
            let rep = deps.att_cmd.ask(AttCmd::RequestAttachment { id }).await?;
            if !rep.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: rep.refuse_code.unwrap_or(RefuseCode::StorageFull),
                    reason: rep.refuse_reason.unwrap_or_else(|| "request_attachment failed".into()),
                }));
            }
            send_auto_pull(st, &deps);
            Ok(Reply(CmdOutcome::AttState(rep.display_state)))
        }

        RoomCmd::HaveProbe { id, holder } => {
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            let rep = deps
                .att_cmd
                .ask(AttCmd::HaveProbe {
                    id,
                    holder,
                    my_status: snap.my_status,
                    roster: snap.roster,
                })
                .await?;
            Ok(Reply(CmdOutcome::SentBool(rep.sent_bool)))
        }

        RoomCmd::AttQuotaSet { quota } => {
            let _ = deps.att_cmd.ask(AttCmd::SetQuota { quota }).await?;
            send_auto_pull(st, &deps);
            Ok(Reply(CmdOutcome::Ok))
        }

        RoomCmd::Pull => {
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            let _ = deps
                .att_cmd
                .ask(AttCmd::Pull {
                    connected: snap.connected,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
            Ok(Reply(CmdOutcome::Ok))
        }

        RoomCmd::OnDisconnect => {
            let _ = deps.att_cmd.ask(AttCmd::OnDisconnect).await?;
            Ok(Reply(CmdOutcome::Ok))
        }

        RoomCmd::OnReconnect => {
            let _ = deps.att_cmd.ask(AttCmd::OnReconnect).await?;
            let _ = deps.log_cmd.ask(LogCmd::EmitLifecycleAnnounce).await?;
            send_auto_pull(st, &deps);
            Ok(Reply(CmdOutcome::Ok))
        }

        RoomCmd::OnRelayRestart => {
            // Clear `outstanding` and `probed` before sending lifecycle announcements and adverts.
            let _ = deps.att_cmd.ask(AttCmd::OnRelayRestart).await?;
            let _ = deps.log_cmd.ask(LogCmd::EmitLifecycleAnnounce).await?;
            send_auto_pull(st, &deps);
            Ok(Reply(CmdOutcome::Ok))
        }
    }
}

async fn on_coord_debug_fwd(
    msg: In<CoordDebugFwdMsg>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<Reply<CmdOutcome>, CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if let Some(ref reason) = st.store_corrupt {
        return Ok(Reply(CmdOutcome::Refused {
            code: RefuseCode::Other,
            reason: reason.clone(),
        }));
    }

    match msg.into_inner().0 {
        RoomDebugCmd::InjectPostLeave { text } => {
            let decided = deps.log_cmd.ask(LogCmd::DecideInjectPostLeave { text }).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }
        RoomDebugCmd::InjectAttClaim {
            text,
            size,
            chunk_size,
            n_chunks,
            root,
        } => {
            let desc = chat_proto::AttachmentDesc {
                root,
                size,
                n_chunks,
                chunk_size,
                name: String::new(),
                mime: String::new(),
                key_ref: String::new(),
            };
            let decided = deps.log_cmd.ask(LogCmd::DecideInjectAttClaim { text, desc }).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }
        RoomDebugCmd::AttFetch { id } => {
            let rep = deps.att_cmd.ask(AttCmd::FetchBytes { id }).await?;
            if let Some(err) = rep.store_corrupt {
                st.store_corrupt = Some(err);
                return Ok(Reply(CmdOutcome::BytesOpt(None)));
            }
            if !rep.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: rep.refuse_code.unwrap_or(RefuseCode::Other),
                    reason: rep.refuse_reason.unwrap_or_else(|| "fetch refused".to_string()),
                }));
            }
            Ok(Reply(CmdOutcome::BytesOpt(rep.bytes_opt)))
        }
        RoomDebugCmd::SecondLeave => {
            let decided = deps.log_cmd.ask(LogCmd::DecideSecondLeave).await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = decided.outcome {
                return Ok(Reply(out));
            }
            let rep = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            fanout_after_commit(st, &deps, &rep);
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::Ok)))
        }
        RoomDebugCmd::RequestAwayBody { id } => {
            let rep = deps.log_cmd.ask(LogCmd::RequestAwayBody { id }).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::SentCount(0))))
        }
        RoomDebugCmd::SendAwayBody { to, id } => {
            let rep = deps.log_cmd.ask(LogCmd::SendAwayBody { to, id }).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::SentBool(false))))
        }
        RoomDebugCmd::ServeAwayChunk { to, att, i } => {
            let rep = deps.att_cmd.ask(AttCmd::DebugServeAwayChunk { to, att, i }).await?;
            Ok(Reply(CmdOutcome::SentBool(rep.sent_bool)))
        }
        RoomDebugCmd::SendHeaderOnly { to, id } => {
            let rep = deps.log_cmd.ask(LogCmd::SendHeaderOnly { to, id }).await?;
            Ok(Reply(rep.outcome.unwrap_or(CmdOutcome::SentBool(false))))
        }
        RoomDebugCmd::SendAttachmentBad {
            text,
            reply,
            data,
            chunk_size,
            name,
            mime,
        } => {
            let pre = deps
                .log_cmd
                .ask(LogCmd::PrecheckAttText {
                    text: text.clone(),
                    reply: reply.clone(),
                })
                .await?;
            if let Some(out @ CmdOutcome::Refused { .. }) = pre.outcome {
                return Ok(Reply(out));
            }
            let size = data.len() as u64;
            let lim = deps.att_cmd.ask(AttCmd::CheckCreateLimits { size, chunk_size }).await?;
            if !lim.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: lim.refuse_code.unwrap_or(RefuseCode::TooLarge),
                    reason: lim.refuse_reason.unwrap_or_else(|| "attachment limit refused".into()),
                }));
            }
            let cap = deps.log_cmd.ask(LogCmd::CheckRelCapForText).await?;
            if !cap.rel_cap_ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::QueueFull,
                    reason: "reliable queue full".into(),
                }));
            }
            let ev_id = EventId::new(pre.self_id.clone(), pre.next_seq);
            let stored = deps
                .att_cmd
                .ask(AttCmd::StoreOwnAttachment {
                    id: ev_id.clone(),
                    data,
                    chunk_size,
                    name,
                    mime,
                    bad_key: true,
                })
                .await?;
            if !stored.ok {
                return Ok(Reply(CmdOutcome::Refused {
                    code: stored.refuse_code.unwrap_or(RefuseCode::StorageFull),
                    reason: stored
                        .refuse_reason
                        .unwrap_or_else(|| "failed to store bad-key attachment chunks".into()),
                }));
            }
            let Some(desc) = stored.desc else {
                return Ok(Reply(CmdOutcome::Refused {
                    code: RefuseCode::Other,
                    reason: "missing bad-key attachment descriptor".into(),
                }));
            };
            let stored_size = desc.size;
            let decided = deps.log_cmd.ask(LogCmd::DecideAttText { text, reply, desc }).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = decided.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            let commit = deps.log_cmd.ask(LogCmd::PersistDecided).await?;
            if let Some(ref out @ CmdOutcome::Refused { .. }) = commit.outcome {
                let _ = deps
                    .att_cmd
                    .ask(AttCmd::RollbackPendingOwn {
                        id: ev_id,
                        size: stored_size,
                    })
                    .await?;
                return Ok(Reply(out.clone()));
            }
            fanout_after_commit(st, &deps, &commit);
            Ok(Reply(commit.outcome.unwrap_or(CmdOutcome::Ok)))
        }
    }
}

async fn dispatch_inbound_body(
    st: &mut CoordState,
    deps: &CoordDeps,
    src: PeerId,
    body: FrameBody,
    event_checks: Vec<EventCryptoCheck>,
) -> Result<(), CallError> {
    match body {
        FrameBody::Events { evs, .. } => {
            let rep = deps.log_cmd.ask(LogCmd::InboundEvents { evs, event_checks }).await?;
            fanout_after_commit(st, deps, &rep);
            if !rep.newly_shown_atts.is_empty() || !rep.learned_left.is_empty() {
                send_auto_pull(st, deps);
            }
        }
        FrameBody::Advert {
            vc, back, need_body, ..
        } => {
            let _ = deps
                .log_cmd
                .ask(LogCmd::InboundAdvert {
                    src,
                    vc,
                    back,
                    need_body,
                })
                .await?;
        }
        FrameBody::Presence {
            inc,
            ctr,
            state,
            typing,
        } => {
            if !st.extended_features {
                return Ok(());
            }
            // Presence receipt performs one clock read: sweep before recording, plus request expiry.
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            let now_ms = read_clock_ms(st.use_wall_clock)?;
            let _ = deps
                .pres_cmd
                .ask(PresenceCmd::InboundPresence {
                    src,
                    inc,
                    ctr,
                    state,
                    typing,
                    now_ms,
                    my_status: snap.my_status,
                    roster: snap.roster.clone(),
                })
                .await?;
            let _ = deps
                .att_cmd
                .ask(AttCmd::OnClockRead {
                    now_ms,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
        }
        FrameBody::ChunkReq { att, idx } => {
            if !st.extended_features {
                return Ok(());
            }
            let snap = deps
                .log_cmd
                .ask(LogCmd::GetAttCtx {
                    peer: src.clone(),
                    att: att.clone(),
                })
                .await?;
            // Decouple bulk chunk serving from RoomCoordinator so text (`rel`) never blocks
            // behind 8-chunk storage reads or sealing inside AttachmentPlugin. Inbound network
            // attachment frames are lossy (like relay drops); `REQ_TIMEOUT` re-requests on Full.
            if let Err(e) = deps.att_cmd.try_send(AttCmd::InboundChunkReq {
                src,
                att,
                idx,
                my_status: snap.my_status,
                roster: snap.roster,
                is_away_for_src: snap.is_away_for_peer,
            }) {
                funga_stroma::log(&format!(
                    "chat-room/coord({}): dropping lossy InboundChunkReq: {e}",
                    st.room_id
                ));
            }
        }
        FrameBody::Have { att, have } => {
            if !st.extended_features {
                return Ok(());
            }
            let snap = deps
                .log_cmd
                .ask(LogCmd::GetAttCtx {
                    peer: src.clone(),
                    att: att.clone(),
                })
                .await?;
            if let Err(e) = deps.att_cmd.try_send(AttCmd::InboundHave {
                src,
                att,
                have,
                my_status: snap.my_status,
                roster: snap.roster,
                is_away_for_src: snap.is_away_for_peer,
            }) {
                funga_stroma::log(&format!(
                    "chat-room/coord({}): dropping lossy InboundHave: {e}",
                    st.room_id
                ));
            }
            send_auto_pull(st, deps);
        }
        FrameBody::Chunk { att, i, data, proof } => {
            if !st.extended_features {
                return Ok(());
            }
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            // Decouple bulk chunk verification/persistence from RoomCoordinator so inbound
            // `Events` text messages never queue behind AttachmentPlugin's `Put` fsyncs.
            // Inbound chunks are lossy; `REQ_TIMEOUT` re-requests if AttCmd is Full.
            if let Err(e) = deps.att_cmd.try_send(AttCmd::InboundChunk {
                src,
                att,
                i,
                data,
                proof,
                my_status: snap.my_status,
                roster: snap.roster,
            }) {
                funga_stroma::log(&format!(
                    "chat-room/coord({}): dropping lossy InboundChunk: {e}",
                    st.room_id
                ));
            }
            send_auto_pull(st, deps);
        }
    }
    Ok(())
}

async fn on_coord_inbound(
    msg: In<NetRecvFrame>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() || st.encrypted_mode {
        return Ok(());
    }
    let env = msg.into_inner().into_envelope();

    // Drop misrouted frames for another room immediately with no state change and no clock read.
    if env.v != PROTOCOL_VERSION || env.room != st.room_id || env.dst != st.self_id {
        return Ok(());
    }

    let Ok(body) = env.unpack_body() else {
        return Ok(());
    };

    dispatch_inbound_body(st, &deps, env.src, body, Vec::new()).await
}

async fn on_coord_crypto_inbound(
    msg: In<CryptoPlainIn>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() || !st.encrypted_mode {
        return Ok(());
    }
    let plain = msg.into_inner();
    dispatch_inbound_body(st, &deps, plain.src, plain.body, plain.event_checks).await
}

async fn on_coord_link(
    msg: In<CoordLinkMsg>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() {
        return Ok(());
    }
    let link = msg.into_inner().0;
    let rep = match deps.log_cmd.ask(LogCmd::LinkChanged { link }).await {
        Ok(r) => r,
        Err(CallError::Full) => {
            let _ = funga_stroma::after(
                "coord_link_retry",
                Duration::from_millis(20),
                deps.link_self,
                CoordLinkMsg(link),
            );
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    if rep.link_dropped {
        let _ = deps.att_cmd.ask(AttCmd::OnDisconnect).await?;
    } else if rep.link_epoch_bumped {
        let _ = deps.att_cmd.ask(AttCmd::OnRelayRestart).await?;
        let _ = deps.log_cmd.ask(LogCmd::EmitLifecycleAnnounce).await?;
        send_auto_pull(st, &deps);
    } else if rep.link_reconnected {
        let _ = deps.att_cmd.ask(AttCmd::OnReconnect).await?;
        let _ = deps.log_cmd.ask(LogCmd::EmitLifecycleAnnounce).await?;
        send_auto_pull(st, &deps);
    }
    drain_coord_outboxes(st, &deps);
    Ok(())
}

async fn on_coord_timer(
    msg: In<CoordTimerMsg>,
    st: &mut CoordState,
    mut cache: Local<CoordCache>,
    deps: CoordDeps,
) -> Result<(), CallError> {
    ensure_coord_hydrated(st, &deps, &mut cache).await?;
    if st.store_corrupt.is_some() {
        return Ok(());
    }
    let kind = msg.into_inner();
    if matches!(kind, CoordTimerMsg::RetryOutboxes) {
        drain_coord_outboxes(st, &deps);
        return Ok(());
    }
    if !st.extended_features {
        return Ok(());
    }
    // Re-arm before any await so a transient downstream error never stops periodic chains.
    match kind {
        CoordTimerMsg::Sweep => {
            if st.sweep_ms == 0 {
                cancel_sweep_timer(st);
                return Ok(());
            }
            arm_sweep_timer(st, &deps);
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            if snap.my_status == PeerStatus::L {
                cancel_sweep_timer(st);
                return Ok(());
            }
            let now_ms = read_clock_ms(st.use_wall_clock)?;
            let _ = deps.pres_cmd.ask(PresenceCmd::Sweep { now_ms }).await?;
            let _ = deps
                .att_cmd
                .ask(AttCmd::OnClockRead {
                    now_ms,
                    my_status: snap.my_status,
                    roster: snap.roster,
                    peers: snap.peers,
                })
                .await?;
            if snap.connected && snap.my_status == PeerStatus::J {
                send_auto_pull(st, &deps);
            }
        }
        CoordTimerMsg::Heartbeat => {
            if st.presence_heartbeat_ms == 0 {
                cancel_heartbeat_timer(st);
                return Ok(());
            }
            arm_heartbeat_timer(st, &deps);
            let snap = deps.log_cmd.ask(LogCmd::GetSnapshot).await?;
            if snap.my_status != PeerStatus::J {
                cancel_heartbeat_timer(st);
                return Ok(());
            }
            if snap.connected {
                let _ = deps
                    .pres_cmd
                    .ask(PresenceCmd::Heartbeat {
                        my_status: snap.my_status,
                        roster: snap.roster,
                        peers: snap.peers,
                    })
                    .await?;
            }
        }
        CoordTimerMsg::RetryOutboxes => {}
    }
    drain_coord_outboxes(st, &deps);
    Ok(())
}

fn forward_link_watch(link: Watch<NetLinkState>, to_coord: To<CoordLinkMsg>) {
    match to_coord.try_send(CoordLinkMsg(*link)) {
        Ok(()) => {}
        Err(CallError::Full) => {
            let _ = funga_stroma::after(
                "coord_link_retry",
                Duration::from_millis(20),
                to_coord,
                CoordLinkMsg(*link),
            );
        }
        Err(e) => {
            funga_stroma::log(&format!("chat-room/coord: forward_link_watch dropped: {e}"));
        }
    }
}

fn current_instance_name() -> String {
    #[cfg(target_arch = "wasm32")]
    {
        funga_stroma::module_name()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        "room".to_string()
    }
}

// Module entry point

#[funga_stroma::module(
    "room",
    description = "Encrypted messaging room coordinator, log, presence, and attachments",
    memory_soft = 16777216,
    exports = [
        RoomCmd,
        RoomDebugCmd,
        RoomRoster,
        InvitationsForMe,
        UnreadCount,
        PresenceView,
        AttachmentView,
        DebugRoomState,
    ],
    export_dynamic = [DeliveredEvent, ShownEntry],
    needs = [
        read(RoomConfig),
        call(Put),
        call(Get),
        call(List),
        call(Scan),
        opt_call(Delete),
        opt_call(NetSendFrame),
        opt_call(NetCheckRelCap),
        opt_call(NetCheckBulkCap),
        opt_sub(NetRecvFrame),
        read(NetLinkState),
        opt_call("crypto", CryptoRoomSend),
        opt_call("crypto", CryptoRoomCheckRelCap),
        opt_call("crypto", CryptoRoomCheckBulkCap),
        opt_call("crypto", CryptoRoomBridge),
        opt_sub("crypto", CryptoPlainIn),
        opt_call(FileChooseReq),
        opt_call(FileReadSliceReq),
        opt_call(FileCloseReq),
        opt_call(FileSaveOpenReq),
        opt_call(FileSaveWriteReq),
        opt_call(FileSaveFinishReq),
        opt_call(FileSaveAbortReq),
        opt_clock,
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let inst = current_instance_name();
    if s.was_restarted() {
        funga_stroma::log(&format!("chat-room({inst}): restarted in place"));
    }

    // Shared host store ("main"): host enforces `{inst}\0` namespace isolation automatically.
    let store_put = s.import_message::<Put>("main");
    let store_get = s.import_message::<Get>("main");
    let store_delete = s.import_message::<Delete>("main");
    let store_list = s.import_message::<List>("main");
    let store_scan = s.import_message::<Scan>("main");

    // Per-instance key-granted host slots (plaintext net, config, FileIo@2).
    let cfg = s.import_state::<RoomConfig>(inst.as_str());
    let net_send = s.import_message::<NetSendFrame>(inst.as_str());
    let net_check_rel_cap = s.import_message::<NetCheckRelCap>(inst.as_str());
    let net_check_bulk_cap = s.import_message::<NetCheckBulkCap>(inst.as_str());
    let net_recv = s.import_event::<NetRecvFrame>(inst.as_str());
    let net_link = s.import_state::<NetLinkState>(inst.as_str());

    // Encrypted-mode composition: sibling `"crypto"` module's per-room exported faces.
    let crypto_send = s.import_message_from::<CryptoRoomSend>("crypto", inst.as_str());
    let crypto_check_rel_cap = s.import_message_from::<CryptoRoomCheckRelCap>("crypto", inst.as_str());
    let crypto_check_bulk_cap = s.import_message_from::<CryptoRoomCheckBulkCap>("crypto", inst.as_str());
    let crypto_bridge = s.import_message_from::<CryptoRoomBridge>("crypto", inst.as_str());
    let crypto_in = s.import_event_from::<CryptoPlainIn>("crypto", inst.as_str());

    // Per-instance key-granted optional FileIo@2 slots (no ambient room-wide FileIo).
    let file_choose = s.import_message::<FileChooseReq>(inst.as_str());
    let file_read_slice = s.import_message::<FileReadSliceReq>(inst.as_str());
    let file_close = s.import_message::<FileCloseReq>(inst.as_str());
    let file_save_open = s.import_message::<FileSaveOpenReq>(inst.as_str());
    let file_save_write = s.import_message::<FileSaveWriteReq>(inst.as_str());
    let file_save_finish = s.import_message::<FileSaveFinishReq>(inst.as_str());
    let file_save_abort = s.import_message::<FileSaveAbortReq>(inst.as_str());

    // Mount the 3 face-only domain plugins (strictly isolated by Stroma ownership & handles)
    let log_face = s.add(
        RoomLogPlugin {
            cfg,
            store_put,
            store_get,
            store_scan,
            net_send,
            net_check_rel_cap,
            crypto_send,
            crypto_check_rel_cap,
            crypto_bridge,
            net_link,
        },
        "log",
    )?;
    let pres_face = s.add(
        PresencePlugin {
            cfg,
            store_put,
            store_get,
            net_send,
            crypto_send,
        },
        "pres",
    )?;
    let att_face = s.add(
        AttachmentPlugin {
            cfg,
            store_put,
            store_get,
            store_delete,
            store_list,
            store_scan,
            net_send,
            net_check_bulk_cap,
            crypto_send,
            crypto_check_bulk_cap,
            crypto_bridge,
            file_choose,
            file_read_slice,
            file_close,
            file_save_open,
            file_save_write,
            file_save_finish,
            file_save_abort,
        },
        "att",
    )?;

    // Thin acyclic RoomCoordinator group.
    let coord_state = s.private_state::<CoordState>(());
    let coord_debug = s.private_state::<CoordDebugSnap>(());
    let cmd = s.message::<RoomCmd>(());
    let boot_msg = s.private_message::<CoordBootMsg>(());
    let link_msg = s.private_message::<CoordLinkMsg>(());
    let timer_msg = s.private_message::<CoordTimerMsg>(());
    let auto_pull_msg = s.private_message::<CoordAutoPullMsg>(());
    let debug_fwd_msg = s.private_message::<CoordDebugFwdMsg>(());

    // Mount separate face-only RoomDebugPlugin exporting non-open `DebugCmd@1`.
    s.add(
        RoomDebugPlugin {
            to_coord: debug_fwd_msg,
        },
        "debug",
    )?;

    // Combined DebugRoomState.
    let debug_state = s.state::<DebugRoomState>(());
    s.actor_to(derive_coord_debug, coord_state.read_only(), coord_debug);
    s.actor_to(
        derive_debug_room_state,
        (log_face.debug, pres_face.debug, att_face.debug, coord_debug.read_only()),
        debug_state,
    );

    let deps = CoordDepsWiring {
        cfg,
        log_cmd: log_face.cmd,
        log_act: log_face.act,
        pres_cmd: pres_face.cmd,
        pres_act: pres_face.act,
        pres_delta: pres_face.delta,
        att_cmd: att_face.cmd,
        att_delta: att_face.delta,
        timer_self: timer_msg,
        auto_pull_self: auto_pull_msg,
        link_self: link_msg,
    };

    s.group(coord_state)
        .local_default::<CoordCache>()
        .on_with(boot_msg, on_coord_boot, deps)
        .on_with(cmd, on_room_cmd, deps)
        .on_with(debug_fwd_msg, on_coord_debug_fwd, deps)
        .on_with(net_recv, on_coord_inbound, deps)
        .on_with(crypto_in, on_coord_crypto_inbound, deps)
        .on_with(link_msg, on_coord_link, deps)
        .on_with(timer_msg, on_coord_timer, deps)
        .on_with(auto_pull_msg, on_coord_auto_pull, deps);

    s.actor(forward_link_watch, (net_link, link_msg));

    match boot_msg.try_send(CoordBootMsg) {
        Ok(()) => {}
        Err(CallError::Full) => {
            let _ = funga_stroma::after("coord_boot_retry", Duration::from_millis(20), boot_msg, CoordBootMsg);
        }
        Err(e) => {
            funga_stroma::log(&format!("chat-room/coord: initial CoordBootMsg try_send failed: {e}"));
        }
    }
    Ok(())
}
