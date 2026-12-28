//! Face-only `PresencePlugin` (`chat-room`): owns volatile presence and typing state
//! and the persisted incarnation counter `inc`.
//!
//! Holds no handles to `RoomCoreState`, `Delivered`, `Shown`, or `Unread` slots; uses its
//! instance's `store_put` and `net_send` handles only for `meta/inc` and `FrameBody::Presence`.
//!
//! Crash-restart idempotency (decide in one handler, act in the next):
//! - No `booted` guard in host state: uses `Local<PresenceCache>::hydrated`.
//! - `SetPresence`, `SetTyping`, and `Heartbeat` decide `my_state` and `ctr += 1` synchronously and
//!   enqueue outbound envelopes into `st.wire_outbox`, then `PresenceActCmd` drains `st.wire_outbox`
//!   in a separate follow-up handler so a mid-send crash never rolls back `ctr` or reuses `(inc, ctr)`.
//! - Persisting `inc` checks `store/Put`'s return value and refuses presence sends rather than reusing
//!   an unpersisted `inc` if storage is full.

use chat_proto::{
    CryptoRoomSend, Envelope, FrameBody, META_INC_KEY, MUTANT_PRES_TO_LEFT, NetSendFrame, NetSendOutcome, PeerId,
    PeerStatus, PersistedInc, PresenceState, PresenceView, RoomConfig, RoomId, TypingInfo,
};
use funga_stroma::{
    CallError, Codec, In, Inputs, Key, Local, Message, Out, Plugin, Read, Reply, Setup, SetupError, State, To, Watch,
};
use funga_trametes::{Get, Put, encode_versioned, read_versioned, read_versioned_soft};
use std::collections::BTreeMap;
use std::time::Duration;

// Plugin-internal types

/// Snapshot of presence diagnostic fields for `DebugRoomState`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "PresenceDebugSnap@1", key = ())]
pub struct PresenceDebugSnap {
    pub inc: u64,
    pub store_corrupt: Option<String>,
}

/// Host-owned internal state of `PresencePlugin` (survives live hot-swap & in-process `ModRestart`;
/// wiped on cold fresh-runtime crash-restart).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "PresenceInternal@2", key = ())]
struct PresenceInternalState {
    room_id: RoomId,
    self_id: PeerId,
    extended_features: bool,
    encrypted_mode: bool,
    halt_on_corrupt: bool,
    presence_ttl_ms: i64,
    typing_ttl_ms: i64,
    mutant_code: u8,
    inc: u64,
    inc_persist_failed: bool,
    ctr: u64,
    my_state: PresenceState,
    last_read_ms: i64,
    /// `heard[q] = (accepted_at_ms, state_label)`
    heard: BTreeMap<PeerId, (i64, PresenceState)>,
    /// `typing[q] = (accepted_at_ms, mark_seq)`
    typing: BTreeMap<PeerId, (i64, u64)>,
    /// Newest accepted `(inc, ctr)` per sender (cleared only on restart, not on leave).
    newest_key: BTreeMap<PeerId, (u64, u64)>,
    /// Highest delivered `EventKind::Text` seq per sender (suppresses late typing-on indicators).
    max_text_seq: BTreeMap<PeerId, u64>,
    wire_outbox: Vec<Envelope>,
    store_corrupt: Option<String>,
}

/// Group-scoped hydration marker; resets to `false` on cold boot and in-place restart.
#[derive(Default)]
struct PresenceCache {
    hydrated: bool,
}

/// Commands accepted by `PresencePlugin` from `RoomCoordinator` (strictly private to this module).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "PresenceCmd@2", key = (), reply = PresenceReply)]
pub enum PresenceCmd {
    Boot {
        room_id: RoomId,
        self_id: PeerId,
        max_text_seq: BTreeMap<PeerId, u64>,
    },
    SetPresence {
        state: PresenceState,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        peers: Vec<PeerId>,
    },
    SetTyping {
        on: bool,
        next_seq: u64,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        peers: Vec<PeerId>,
    },
    InboundPresence {
        src: PeerId,
        inc: u64,
        ctr: u64,
        state: PresenceState,
        typing: Option<TypingInfo>,
        now_ms: i64,
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
    },
    Sweep {
        now_ms: i64,
    },
    OnDeliveredTexts {
        texts: Vec<(PeerId, u64)>,
    },
    OnPeersLeft {
        peers: Vec<PeerId>,
    },
    OnSelfLeft,
    Heartbeat {
        my_status: PeerStatus,
        roster: BTreeMap<PeerId, PeerStatus>,
        peers: Vec<PeerId>,
    },
}

/// Follow-up action message draining `wire_outbox`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "PresenceActCmd@1", key = (), reply = u64)]
pub enum PresenceActCmd {
    FlushOneWay,
    FlushAndCount,
}

/// One-way delta notifications pushed from Coordinator after log commits (no post-commit await).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "PresenceDelta@1", key = (), reply = ())]
pub enum PresenceDelta {
    OnDeliveredTexts(Vec<(PeerId, u64)>),
    OnPeersLeft(Vec<PeerId>),
    OnSelfLeft,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct PresenceReply {
    pub sent: u64,
    pub inc: u64,
    pub store_corrupt: Option<String>,
}

#[derive(Inputs)]
struct PresenceDeps {
    cfg: Read<RoomConfig>,
    store_put: To<Put>,
    store_get: To<Get>,
    net_send: To<NetSendFrame>,
    crypto_send: To<CryptoRoomSend>,
    act_cmd: To<PresenceActCmd>,
}

/// Public face of `PresencePlugin` (handles only).
#[derive(Clone)]
pub struct PresenceFace {
    pub cmd: To<PresenceCmd>,
    pub act: To<PresenceActCmd>,
    pub delta: To<PresenceDelta>,
    pub view: Read<PresenceView>,
    pub debug: Read<PresenceDebugSnap>,
}

/// Face-only `PresencePlugin` constructor.
pub struct PresencePlugin {
    pub cfg: Read<RoomConfig>,
    pub store_put: To<Put>,
    pub store_get: To<Get>,
    pub net_send: To<NetSendFrame>,
    pub crypto_send: To<CryptoRoomSend>,
}

impl Plugin for PresencePlugin {
    type Face = PresenceFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let state = s.private_state::<PresenceInternalState>(());
        let view = s.state::<PresenceView>(());
        let debug_snap = s.private_state::<PresenceDebugSnap>(());
        let cmd = s.private_message::<PresenceCmd>(());
        let act = s.private_message::<PresenceActCmd>(());
        let delta = s.private_message::<PresenceDelta>(());

        let deps = PresenceDepsWiring {
            cfg: self.cfg,
            store_put: self.store_put,
            store_get: self.store_get,
            net_send: self.net_send,
            crypto_send: self.crypto_send,
            act_cmd: act,
        };

        s.group(state)
            .local_default::<PresenceCache>()
            .on_with(cmd, on_presence_cmd, deps)
            .on_with(act, on_presence_act, deps)
            .on_with(delta, on_presence_delta, deps);
        s.actor_to(derive_presence_view, state.read_only(), view);
        s.actor_to(derive_presence_debug, state.read_only(), debug_snap);

        Ok(PresenceFace {
            cmd,
            act,
            delta,
            view: view.read_only(),
            debug: debug_snap.read_only(),
        })
    }
}

// Derived views

fn derive_presence_view(st: Watch<PresenceInternalState>) -> Out<PresenceView> {
    let present = st.heard.iter().map(|(q, &(_, label))| (q.clone(), label)).collect();
    let typing = st.typing.keys().cloned().collect();
    PresenceView {
        last_read_ms: st.last_read_ms,
        present,
        typing,
        my_state: st.my_state,
    }
}

fn derive_presence_debug(st: Watch<PresenceInternalState>) -> Out<PresenceDebugSnap> {
    PresenceDebugSnap {
        inc: st.inc,
        store_corrupt: st.store_corrupt.clone(),
    }
}

// Internal logic

/// Expire stale presence and typing entries against `now_ms`.
fn run_sweep(st: &mut PresenceInternalState, now_ms: i64) {
    if now_ms < st.last_read_ms {
        // Fail closed on a backward clock jump.
        st.heard.clear();
        st.typing.clear();
    } else {
        let p_ttl = st.presence_ttl_ms;
        let t_ttl = st.typing_ttl_ms;
        st.heard
            .retain(|_, &mut (heard_at, _)| now_ms.saturating_sub(heard_at) < p_ttl);
        st.typing
            .retain(|_, &mut (typed_at, _)| now_ms.saturating_sub(typed_at) < t_ttl);
    }
    st.last_read_ms = now_ms;
}

fn latch_corrupt(st: &mut PresenceInternalState, reason: String) {
    st.store_corrupt = Some(reason.clone());
    st.wire_outbox.clear();
    if st.halt_on_corrupt {
        funga_stroma::halt_failed(&reason);
    }
}

fn enqueue_presence_frames(
    st: &mut PresenceInternalState,
    roster: &BTreeMap<PeerId, PeerStatus>,
    peers: &[PeerId],
    state: PresenceState,
    typing: Option<TypingInfo>,
) {
    let body = FrameBody::Presence {
        inc: st.inc,
        ctr: st.ctr,
        state,
        typing,
    };
    for q in peers {
        if q == &st.self_id {
            continue;
        }
        let target_ok = match roster.get(q).copied().unwrap_or(PeerStatus::N) {
            PeerStatus::J => true,
            PeerStatus::L if st.mutant_code == MUTANT_PRES_TO_LEFT => true,
            _ => false,
        };
        if !target_ok {
            continue;
        }
        st.wire_outbox.push(Envelope::pack(&st.room_id, &st.self_id, q, &body));
    }
}

fn arm_pres_act_retry(deps: &PresenceDeps) {
    let _ = funga_stroma::after(
        "pres_act_retry",
        Duration::from_millis(20),
        deps.act_cmd,
        PresenceActCmd::FlushOneWay,
    );
}

fn trigger_oneway_flush(st: &PresenceInternalState, deps: &PresenceDeps) {
    if !st.wire_outbox.is_empty() {
        match deps.act_cmd.try_send(PresenceActCmd::FlushOneWay) {
            Ok(()) => {}
            Err(CallError::Full) => arm_pres_act_retry(deps),
            Err(e) => {
                funga_stroma::log(&format!(
                    "chat-room/presence({}): PresenceActCmd::FlushOneWay try_send returned {e}",
                    st.room_id
                ));
            }
        }
    }
}

/// Reconcile `PresenceInternalState` on fresh instantiation (cold boot or in-place restart).
async fn ensure_hydrated(
    st: &mut PresenceInternalState,
    deps: &PresenceDeps,
    cache: &mut PresenceCache,
    boot_args: Option<(RoomId, PeerId, BTreeMap<PeerId, u64>)>,
) -> Result<(), CallError> {
    if cache.hydrated && boot_args.is_none() {
        return Ok(());
    }
    let cfg = deps.cfg.get()?.unwrap_or_default();
    if let Some((room_id, self_id, max_text_seq)) = boot_args {
        if st.self_id.is_empty() {
            st.room_id = room_id;
            st.self_id = self_id;
            st.max_text_seq = max_text_seq;
        } else {
            for (k, v) in max_text_seq {
                let entry = st.max_text_seq.entry(k).or_insert(0);
                *entry = (*entry).max(v);
            }
        }
    } else if st.self_id.is_empty() && !cfg.peer_id.is_empty() {
        st.room_id = cfg.room_id.clone();
        st.self_id = cfg.peer_id.clone();
    }

    st.extended_features = cfg.extended_features;
    st.encrypted_mode = cfg.encrypted_mode;
    st.halt_on_corrupt = cfg.halt_on_corrupt;
    st.presence_ttl_ms = cfg.presence_ttl_ms;
    st.typing_ttl_ms = cfg.typing_ttl_ms;
    st.mutant_code = cfg.mutant_code;

    if let Some(reason) = st.store_corrupt.clone() {
        if st.halt_on_corrupt {
            funga_stroma::halt_failed(&reason);
        }
        cache.hydrated = true;
        return Ok(());
    }

    if st.inc == 0 || (cfg.encrypted_mode && !cache.hydrated) {
        // Cold boot (or encrypted-mode in-place restart): reset volatile fields and persist `inc += 1`.
        st.ctr = 0;
        st.my_state = PresenceState::Online;
        st.heard.clear();
        st.typing.clear();
        st.newest_key.clear();
        st.inc_persist_failed = false;

        st.last_read_ms = crate::read_clock_ms(cfg.use_wall_clock)?;

        if cfg.extended_features {
            let ikey = META_INC_KEY;
            let read_res = if st.halt_on_corrupt {
                read_versioned::<PersistedInc>(deps.store_get, ikey).await
            } else {
                read_versioned_soft::<PersistedInc>(deps.store_get, ikey).await
            };
            let next_inc = match read_res {
                Ok(None) => 1u64,
                Ok(Some(rec)) if rec.inc >= 1 => rec.inc.saturating_add(1),
                Ok(Some(rec)) => {
                    latch_corrupt(st, format!("corrupt store entry at `{ikey}`: invalid inc={}", rec.inc));
                    cache.hydrated = true;
                    return Ok(());
                }
                Err(err) => {
                    latch_corrupt(st, format!("corrupt store entry at `{ikey}`: {err}"));
                    cache.hydrated = true;
                    return Ok(());
                }
            };
            let bytes = encode_versioned(&PersistedInc { inc: next_inc });
            let stored = deps
                .store_put
                .ask(Put {
                    key: ikey.to_string(),
                    val: bytes,
                })
                .await?
                .is_stored();
            if stored {
                st.inc = next_inc;
                st.inc_persist_failed = false;
            } else {
                // StorageFull on inc write: refuse sending with unpersisted inc rather than reusing!
                st.inc_persist_failed = true;
                funga_stroma::log(&format!(
                    "chat-room/presence({}): store/Put@1 refused while persisting inc={next_inc}",
                    st.room_id
                ));
            }
        } else {
            st.inc = 1;
        }
    } else if !cache.hydrated {
        // In-process `ModRestart`: host state preserved `inc`, `ctr`, and any unsent `wire_outbox`.
        trigger_oneway_flush(st, deps);
    }

    cache.hydrated = true;
    Ok(())
}

fn apply_delivered_texts(st: &mut PresenceInternalState, texts: Vec<(PeerId, u64)>) {
    for (sender, seq) in texts {
        let entry = st.max_text_seq.entry(sender.clone()).or_insert(0);
        *entry = (*entry).max(seq);
        if let Some(&(_, mark)) = st.typing.get(&sender)
            && seq >= mark
        {
            st.typing.remove(&sender);
        }
    }
}

fn apply_peers_left(st: &mut PresenceInternalState, peers: Vec<PeerId>) {
    for q in peers {
        st.heard.remove(&q);
        st.typing.remove(&q);
    }
}

fn apply_self_left(st: &mut PresenceInternalState) {
    st.heard.clear();
    st.typing.clear();
}

// Handler 1: decide

async fn on_presence_cmd(
    msg: In<PresenceCmd>,
    st: &mut PresenceInternalState,
    mut cache: Local<PresenceCache>,
    deps: PresenceDeps,
) -> Result<Reply<PresenceReply>, CallError> {
    match msg.into_inner() {
        PresenceCmd::Boot {
            room_id,
            self_id,
            max_text_seq,
        } => {
            ensure_hydrated(st, &deps, &mut cache, Some((room_id, self_id, max_text_seq))).await?;
            Ok(Reply(PresenceReply {
                sent: 0,
                inc: st.inc,
                store_corrupt: st.store_corrupt.clone(),
            }))
        }

        PresenceCmd::SetPresence {
            state,
            my_status,
            roster,
            peers,
        } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            if !st.extended_features
                || st.store_corrupt.is_some()
                || st.inc_persist_failed
                || my_status != PeerStatus::J
            {
                return Ok(Reply(PresenceReply::default()));
            }
            // Decide synchronously: commit `my_state`, `ctr += 1`, and outbound frames to `wire_outbox`.
            st.my_state = state;
            st.ctr = st.ctr.saturating_add(1);
            enqueue_presence_frames(st, &roster, &peers, state, None);
            Ok(Reply(PresenceReply {
                sent: 0,
                inc: st.inc,
                store_corrupt: None,
            }))
        }

        PresenceCmd::SetTyping {
            on,
            next_seq,
            my_status,
            roster,
            peers,
        } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            if !st.extended_features
                || st.store_corrupt.is_some()
                || st.inc_persist_failed
                || my_status != PeerStatus::J
            {
                return Ok(Reply(PresenceReply::default()));
            }
            // Decide synchronously: commit `ctr += 1` and outbound frames to `wire_outbox`.
            st.ctr = st.ctr.saturating_add(1);
            enqueue_presence_frames(
                st,
                &roster,
                &peers,
                st.my_state,
                Some(TypingInfo { on, mark: next_seq }),
            );
            Ok(Reply(PresenceReply {
                sent: 0,
                inc: st.inc,
                store_corrupt: None,
            }))
        }

        PresenceCmd::Heartbeat {
            my_status,
            roster,
            peers,
        } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            if !st.extended_features
                || st.store_corrupt.is_some()
                || st.inc_persist_failed
                || my_status != PeerStatus::J
            {
                return Ok(Reply(PresenceReply::default()));
            }
            if st.my_state == PresenceState::Offline {
                return Ok(Reply(PresenceReply::default()));
            }
            st.ctr = st.ctr.saturating_add(1);
            enqueue_presence_frames(st, &roster, &peers, st.my_state, None);
            trigger_oneway_flush(st, &deps);
            Ok(Reply(PresenceReply {
                sent: 0,
                inc: st.inc,
                store_corrupt: None,
            }))
        }

        PresenceCmd::InboundPresence {
            src,
            inc,
            ctr,
            state,
            typing,
            now_ms,
            my_status,
            roster,
        } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            if !st.extended_features || st.store_corrupt.is_some() {
                return Ok(Reply(PresenceReply::default()));
            }
            // 1. Sweep before recording.
            run_sweep(st, now_ms);
            // 2. Ignore if client is not J, sender is not J, or (inc, ctr) is not strictly above newest_key.
            if my_status != PeerStatus::J {
                return Ok(Reply(PresenceReply::default()));
            }
            if roster.get(&src).copied().unwrap_or(PeerStatus::N) != PeerStatus::J {
                return Ok(Reply(PresenceReply::default()));
            }
            let key = (inc, ctr);
            if st.newest_key.get(&src).is_some_and(|&prev| key <= prev) {
                return Ok(Reply(PresenceReply::default()));
            }
            // 3. Record key and apply presence state first.
            st.newest_key.insert(src.clone(), key);
            match state {
                PresenceState::Online | PresenceState::Away => {
                    st.heard.insert(src.clone(), (now_ms, state));
                }
                PresenceState::Offline => {
                    st.heard.remove(&src);
                    st.typing.remove(&src);
                }
            }
            // 4. Apply typing second (`None` preserves existing typing state).
            if let Some(t) = typing {
                if !t.on {
                    st.typing.remove(&src);
                } else {
                    let max_seq = st.max_text_seq.get(&src).copied().unwrap_or(0);
                    if max_seq < t.mark {
                        st.typing.insert(src, (now_ms, t.mark));
                    }
                }
            }
            Ok(Reply(PresenceReply::default()))
        }

        PresenceCmd::Sweep { now_ms } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            if st.extended_features && st.store_corrupt.is_none() {
                run_sweep(st, now_ms);
            }
            Ok(Reply(PresenceReply::default()))
        }

        PresenceCmd::OnDeliveredTexts { texts } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            apply_delivered_texts(st, texts);
            Ok(Reply(PresenceReply::default()))
        }

        PresenceCmd::OnPeersLeft { peers } => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            apply_peers_left(st, peers);
            Ok(Reply(PresenceReply::default()))
        }

        PresenceCmd::OnSelfLeft => {
            ensure_hydrated(st, &deps, &mut cache, None).await?;
            apply_self_left(st);
            Ok(Reply(PresenceReply::default()))
        }
    }
}

// Handler 2: act and one-way deltas

async fn on_presence_act(
    msg: In<PresenceActCmd>,
    st: &mut PresenceInternalState,
    mut cache: Local<PresenceCache>,
    deps: PresenceDeps,
) -> Result<Reply<u64>, CallError> {
    ensure_hydrated(st, &deps, &mut cache, None).await?;
    if st.store_corrupt.is_some() {
        return Ok(Reply(0));
    }
    match msg.into_inner() {
        PresenceActCmd::FlushOneWay => {
            if let Some(env) = st.wire_outbox.first().cloned() {
                match crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await {
                    Ok(_) => {
                        if !st.wire_outbox.is_empty() {
                            st.wire_outbox.remove(0);
                        }
                        trigger_oneway_flush(st, &deps);
                    }
                    Err(CallError::Full) => arm_pres_act_retry(&deps),
                    Err(e) => return Err(e),
                }
            }
            Ok(Reply(0))
        }
        PresenceActCmd::FlushAndCount => {
            let mut sent: u64 = 0;
            while let Some(env) = st.wire_outbox.first().cloned() {
                let outcome =
                    crate::send_room_frame(st.encrypted_mode, deps.net_send, deps.crypto_send, env, false).await?;
                if outcome == NetSendOutcome::Accepted {
                    sent = sent.saturating_add(1);
                }
                if !st.wire_outbox.is_empty() {
                    st.wire_outbox.remove(0);
                }
            }
            Ok(Reply(sent))
        }
    }
}

async fn on_presence_delta(
    msg: In<PresenceDelta>,
    st: &mut PresenceInternalState,
    mut cache: Local<PresenceCache>,
    deps: PresenceDeps,
) -> Result<(), CallError> {
    ensure_hydrated(st, &deps, &mut cache, None).await?;
    match msg.into_inner() {
        PresenceDelta::OnDeliveredTexts(texts) => apply_delivered_texts(st, texts),
        PresenceDelta::OnPeersLeft(peers) => apply_peers_left(st, peers),
        PresenceDelta::OnSelfLeft => apply_self_left(st),
    }
    Ok(())
}
