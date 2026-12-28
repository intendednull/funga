//! Shared wire types and dual-target plugin/module logic for permissions, timers, facts,
//! mixed-sender batches, and strict memory cap tests.

use funga_stroma::{
    Batch, CallError, Codec, Ctx, Dep, Event, Face, FamilyRead, FamilySlot, In, Inputs, Key, Local, Message, Opt,
    OptWatch, OptWindow, Out, Plugin, Read, RefusalReason, Reply, Setup, SetupError, State, To, Watch, local_default,
};
use std::time::Duration;

// Lightweight fake-store wire types matching `store/Put@2` and `store/Get@1` so tests that only
// use a keyed store as a means do not depend on `funga-trametes`.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum StorePutOutcome {
    Stored,
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Put@2", key = String, reply = StorePutOutcome)]
pub struct StorePut {
    pub key: String,
    pub val: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "store/Get@1", key = String, reply = Option<Vec<u8>>)]
pub struct StoreGet {
    pub key: String,
}

// Required vs optional feeds and partial revocation

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ext/ReqFeed@1", key = ())]
pub struct ReqFeedState(pub u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ext/OptFeed@1", key = ())]
pub struct OptFeedState(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ext/OptFamRow@1", key = String)]
pub struct OptFamRow(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "ext/SiblingEv@1", key = ())]
pub struct SiblingEv(pub String);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PartialObs@1", key = ())]
pub struct PartialRevokeObs {
    pub actor_runs: u32,
    pub last_req: u64,
    pub opt_state_history: Vec<Option<u64>>,
    pub opt_fam_history: Vec<Option<Vec<(String, u64)>>>,
    pub opt_dep_last: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/GroupOptObs@1", key = ())]
pub struct GroupOptObs {
    pub opt_runs: u32,
    pub opt_history: Vec<Option<u64>>,
    pub sibling_events: Vec<String>,
    pub sibling_pings: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SiblingPing@1", key = (), reply = u32)]
pub struct SiblingPing;

#[derive(Default)]
struct PartialLoc {
    runs: u32,
    opt_state_history: Vec<Option<u64>>,
    opt_fam_history: Vec<Option<Vec<(String, u64)>>>,
}

fn on_partial_multi_watch(
    req: Watch<ReqFeedState>,
    opt_s: OptWatch<OptFeedState>,
    opt_f: OptWindow<OptFamRow>,
    opt_dep: Opt<OptFeedState>,
    mut loc: Local<PartialLoc>,
) -> Out<PartialRevokeObs> {
    loc.runs = loc.runs.saturating_add(1);
    let cur_opt_s = opt_s.value().map(|v| v.0);
    let cur_opt_f = opt_f
        .as_ref()
        .map(|win| win.iter().map(|(k, r)| (k.clone(), r.0)).collect::<Vec<_>>());
    loc.opt_state_history.push(cur_opt_s);
    loc.opt_fam_history.push(cur_opt_f);
    Out(PartialRevokeObs {
        actor_runs: loc.runs,
        last_req: req.value().0,
        opt_state_history: loc.opt_state_history.clone(),
        opt_fam_history: loc.opt_fam_history.clone(),
        opt_dep_last: opt_dep.value().map(|v| v.0),
    })
}

fn on_grp_opt_watch(w: OptWatch<OptFeedState>, st: &mut GroupOptObs) {
    st.opt_runs = st.opt_runs.saturating_add(1);
    st.opt_history.push(w.value().map(|v| v.0));
}

fn on_grp_sibling_ev(ev: In<SiblingEv>, st: &mut GroupOptObs) {
    st.sibling_events.push(ev.value().0.clone());
}

fn on_grp_sibling_ping(_m: In<SiblingPing>, st: &mut GroupOptObs) -> Reply<u32> {
    st.sibling_pings = st.sibling_pings.saturating_add(1);
    Reply(st.sibling_pings)
}

#[derive(Clone, Face)]
pub struct PartialRevokeFace {
    pub actor_obs: Read<PartialRevokeObs>,
    pub group_obs: Read<GroupOptObs>,
    pub sibling_ping: To<SiblingPing>,
}

/// Dual-target plugin exercising partial revocation identically on native and WebAssembly runtimes.
pub struct PartialRevokePlugin {
    pub grants_module: Option<String>,
}

impl Plugin for PartialRevokePlugin {
    type Face = PartialRevokeFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        if let Some(m) = &self.grants_module {
            s.bind_grants_module(m);
        }
        Ok(wire_partial_revoke(s))
    }
}

pub fn wire_partial_revoke(s: &mut Setup) -> PartialRevokeFace {
    let req_feed = s.import_state::<ReqFeedState>(());
    let opt_feed = s.import_optional_state::<OptFeedState>(());
    let opt_fam = s.import_optional_family::<OptFamRow>();
    #[cfg(target_arch = "wasm32")]
    {
        let fh = funga_stroma::guest_rt::family_read_raw_fh(&opt_fam);
        if fh != 0 {
            CACHED_OPT_FAM_FH.with(|c| c.set(fh));
        }
    }
    let opt_fam_win = s.window_head(opt_fam, 256);
    let sib_ev = s.import_event::<SiblingEv>(());

    let actor_obs = s.state::<PartialRevokeObs>(());
    s.actor_to(
        on_partial_multi_watch,
        (req_feed, opt_feed, opt_fam_win, opt_feed, local_default::<PartialLoc>()),
        actor_obs,
    );

    let group_obs = s.state::<GroupOptObs>(());
    let sibling_ping = s.message::<SiblingPing>(());
    s.group(group_obs)
        .on_opt_state(opt_feed, on_grp_opt_watch)
        .on(sib_ev, on_grp_sibling_ev)
        .on(sibling_ping, on_grp_sibling_ping);

    PartialRevokeFace {
        actor_obs: actor_obs.read_only(),
        group_obs: group_obs.read_only(),
        sibling_ping,
    }
}

// External backend kinds

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/BackendPing@1", key = (), reply = u64)]
pub struct ReqBackendPing(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/OptCall@1", key = (), reply = u64)]
pub struct OptBackendCall(pub u64);

/// State populated with malformed bytes on the host to test reader-attributed `decode_failures`.
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "ext/CorruptTarget@1", key = ())]
pub struct CorruptTargetState {
    pub label: String,
    pub count: u64,
}

/// Host exports `ShapeMismatchHostState` (`u64`), while the module imports
/// `ShapeMismatchGuestView` (`String`) under `"ext/ShapeTarget@1"` to test `face_denials`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ext/ShapeTarget@1", key = ())]
pub struct ShapeMismatchHostState(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ext/ShapeTarget@1", key = ())]
pub struct ShapeMismatchGuestView(pub String);

// Mixed-sender `Batch<M>`

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "perm-guest/MixBatch@1", key = (), reply = ())]
pub struct MixBatchMsg {
    pub tag: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/MixBatchHold@1", key = (), reply = ())]
pub struct MixBatchHold(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct RecordedBatchItem {
    pub sender_module: Option<String>,
    pub sender_actor: u64,
    pub tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct RecordedBatch {
    pub items: Vec<RecordedBatchItem>,
    pub ctx_sender: Option<String>,
    pub ctx_try_sender: Result<Option<String>, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/MixBatchState@1", key = ())]
pub struct MixBatchState {
    pub batches: Vec<RecordedBatch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/MixDelay@1", key = (), reply = ())]
struct MixDelay(u64);

async fn on_mix_delay(m: In<MixDelay>) -> Result<Reply<()>, CallError> {
    if m.0 > 0 {
        funga_stroma::sleep(Duration::from_millis(m.0)).await?;
    }
    Ok(Reply(()))
}

async fn on_mix_hold(
    m: In<MixBatchHold>,
    _st: &mut MixBatchState,
    delay: To<MixDelay>,
) -> Result<Reply<()>, CallError> {
    if m.0 > 0 {
        delay.ask(MixDelay(m.0)).await?;
    }
    Ok(Reply(()))
}

fn on_mix_batch(batch: Batch<MixBatchMsg>, st: &mut MixBatchState, ctx: Ctx) {
    let ctx_sender = ctx.sender_module_name();
    let ctx_try_sender = ctx.try_sender_module_name();
    let mut items = Vec::with_capacity(batch.len());
    for item in batch.into_items_with_sender() {
        let sender_module = item.sender_module_name().map(str::to_owned);
        let sender_actor = item.sender_actor;
        let msg = item.into_inner();
        items.push(RecordedBatchItem {
            sender_module,
            sender_actor,
            tag: msg.tag,
        });
    }
    st.batches.push(RecordedBatch {
        items,
        ctx_sender,
        ctx_try_sender,
    });
}

// Named timers surviving restart

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/TimerState@1", key = ())]
pub struct GuestTimerState {
    pub fires: Vec<(String, u64)>,
    pub restarts_observed: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/NamedTick@1", key = (), reply = ())]
struct NamedTick(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/RestartMark@1", key = (), reply = ())]
struct RestartMark(bool);

fn on_named_tick(m: In<NamedTick>, st: &mut GuestTimerState) {
    let mono_ms = funga_stroma::try_now_ns().unwrap_or(0) / 1_000_000;
    st.fires.push((m.value().0.clone(), mono_ms));
}

fn on_restart_mark(m: In<RestartMark>, st: &mut GuestTimerState) {
    if m.0 {
        st.restarts_observed = st.restarts_observed.saturating_add(1);
    }
}

// Own family & uniform `.value()` helpers

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/OwnRow@1", key = String)]
pub struct GuestOwnRow {
    pub score: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/OwnBanner@1", key = ())]
pub struct GuestOwnBanner(pub u64);

// Multi-purpose command endpoint

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct BurstReport {
    pub allowed: u32,
    pub rate_limited: u32,
    pub no_grant: u32,
    pub revoked: u32,
    pub other_err: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct RevokedFamilyReport {
    pub len_err: Option<RefusalReason>,
    pub range_err: Option<RefusalReason>,
    pub changes_err: Option<RefusalReason>,
    pub list_err: Option<RefusalReason>,
    pub keys_err: Option<RefusalReason>,
    pub open_fp_err: Option<RefusalReason>,
    pub spawn_err: Option<RefusalReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct OptClockReport {
    pub now_res: Result<u64, RefusalReason>,
    pub mono_res: Result<u64, RefusalReason>,
    pub wall_ns_res: Result<i64, RefusalReason>,
    pub wall_ms_res: Result<i64, RefusalReason>,
    pub time_res: Result<(u64, i64), RefusalReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Cmd@1", key = (), reply = Result<PermGuestReply, CallError>)]
pub enum PermGuestCmd {
    FloodLogs { lines: u32, byte_len: u32 },
    BurstOptCalls { count: u32 },
    CallStorePut { key: String, val: Vec<u8> },
    ArmNamedTimer { key: String, delay_ms: u64, tag: String },
    CancelNamedTimer { key: String },
    ArmIsolatedSubTimers { delay_ms: u64 },
    CrashNow,
    TrySleepImmediate { ms: u64 },
    TryPeriodicImmediate { ms: u64 },
    TryMountSetupTimer { every: bool, ms: u64 },
    TryRandomImmediate { len: u32 },
    CheckRawSlotFlags { kind: String, shape: u32, flags: u32 },
    CheckRawFamilyOpenFlags { kind: String, flags: u32 },
    CheckRawRangeFlags { flags: u32 },
    CheckRevokedFamilyOps,
    CheckMissingImportHint { key: String },
    GrowMemoryPages { delta_pages: u32 },
    ReadCorruptState,
    OpenMismatchedShape,
    StageTellThenSleep { ms: u64 },
    ExerciseAuthorHelpers { rows: Vec<(String, u64)> },
    SpinLoop { iters: u64 },
    CheckOptClock,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum PermGuestReply {
    Ack,
    Burst(BurstReport),
    Text(String),
    MemoryGrow {
        prev_pages: i64,
        current_pages: u64,
    },
    RevokedFamily(RevokedFamilyReport),
    AuthorHelpers {
        in_val_count: usize,
        dep_val: u64,
        all_vals: Vec<(String, u64)>,
        entry_keys: Vec<String>,
    },
    OptClock(OptClockReport),
}

#[derive(Inputs)]
struct CmdDeps {
    opt_call: To<OptBackendCall>,
    store_put: To<StorePut>,
    named_tick: To<NamedTick>,
    corrupt_state: Read<CorruptTargetState>,
    own_fam: FamilySlot<GuestOwnRow>,
    own_banner: Dep<GuestOwnBanner>,
}

#[cfg(target_arch = "wasm32")]
fn refusal_reason_of<T>(res: Result<T, CallError>) -> Option<RefusalReason> {
    match res {
        Err(CallError::Refused(r)) => Some(r.reason),
        _ => None,
    }
}

async fn on_perm_guest_cmd(cmd: In<PermGuestCmd>, deps: CmdDeps, ctx: Ctx) -> Reply<Result<PermGuestReply, CallError>> {
    let is_author_cmd = matches!(cmd.value(), PermGuestCmd::ExerciseAuthorHelpers { .. });
    let dep_val = deps.own_banner.value().0;
    let _ = is_author_cmd;

    match cmd.into_inner() {
        PermGuestCmd::FloodLogs { lines, byte_len } => {
            let payload = "L".repeat(byte_len as usize);
            for _ in 0..lines {
                funga_stroma::log(&payload);
            }
            Reply(Ok(PermGuestReply::Ack))
        }
        PermGuestCmd::BurstOptCalls { count } => {
            let mut rep = BurstReport::default();
            for i in 0..count {
                match deps.opt_call.ask(OptBackendCall(u64::from(i))).await {
                    Ok(_) => rep.allowed = rep.allowed.saturating_add(1),
                    Err(CallError::Refused(r)) => match r.reason {
                        RefusalReason::RateLimited => rep.rate_limited = rep.rate_limited.saturating_add(1),
                        RefusalReason::NoGrant => rep.no_grant = rep.no_grant.saturating_add(1),
                        RefusalReason::Revoked => rep.revoked = rep.revoked.saturating_add(1),
                        _ => rep.other_err = rep.other_err.saturating_add(1),
                    },
                    Err(_) => rep.other_err = rep.other_err.saturating_add(1),
                }
            }
            Reply(Ok(PermGuestReply::Burst(rep)))
        }
        PermGuestCmd::CallStorePut { key, val } => match deps.store_put.ask(StorePut { key, val }).await {
            Ok(_) => Reply(Ok(PermGuestReply::Ack)),
            Err(e) => Reply(Err(e)),
        },
        PermGuestCmd::ArmNamedTimer { key, delay_ms, tag } => Reply(
            funga_stroma::after(&key, Duration::from_millis(delay_ms), deps.named_tick, NamedTick(tag))
                .map(|()| PermGuestReply::Ack),
        ),
        PermGuestCmd::CancelNamedTimer { key } => {
            Reply(funga_stroma::cancel_timer(&key).map(|c| PermGuestReply::Text(format!("cancelled:{c}"))))
        }
        PermGuestCmd::ArmIsolatedSubTimers { delay_ms } => {
            #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
            #[message(name = "$module/SubArm@1", reply = Result<(), CallError>)]
            struct SubArm(u64);

            fn on_sub_arm(m: In<SubArm>, fire: To<NamedTick>, label: Local<String>) -> Reply<Result<(), CallError>> {
                Reply(funga_stroma::after(
                    "shared-key",
                    Duration::from_millis(m.0),
                    fire,
                    NamedTick(label.clone()),
                ))
            }

            #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
            #[message(name = "$module/SubCancel@1", reply = bool)]
            struct SubCancel;

            fn on_sub_cancel(_m: In<SubCancel>) -> Reply<bool> {
                Reply(funga_stroma::cancel_timer("shared-key").unwrap_or(false))
            }

            struct SubTimerPlugin {
                fire: To<NamedTick>,
                tag: String,
            }
            impl Plugin for SubTimerPlugin {
                type Face = (To<SubArm>, To<SubCancel>);
                fn build(self, k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                    let arm = s.private_message::<SubArm>(&k);
                    let cancel = s.private_message::<SubCancel>(&k);
                    let tag = self.tag;
                    s.actor(
                        on_sub_arm,
                        (arm, self.fire, funga_stroma::local_with(move || tag.clone())),
                    );
                    s.actor(on_sub_cancel, cancel);
                    Ok((arm, cancel))
                }
            }

            let (_ha, (arm_a, cancel_a)) = match ctx.mount(
                SubTimerPlugin {
                    fire: deps.named_tick,
                    tag: "sub-a".into(),
                },
                "sub-a",
            ) {
                Ok(v) => v,
                Err(e) => return Reply(Err(CallError::Failed(e.to_string()))),
            };
            let (_hb, (arm_b, _cancel_b)) = match ctx.mount(
                SubTimerPlugin {
                    fire: deps.named_tick,
                    tag: "sub-b".into(),
                },
                "sub-b",
            ) {
                Ok(v) => v,
                Err(e) => return Reply(Err(CallError::Failed(e.to_string()))),
            };
            std::mem::forget(_ha);
            std::mem::forget(_hb);
            if let Err(e) = arm_a.ask(SubArm(delay_ms)).await {
                return Reply(Err(e));
            }
            if let Err(e) = arm_b.ask(SubArm(delay_ms)).await {
                return Reply(Err(e));
            }
            let _ = cancel_a.ask(SubCancel).await;
            Reply(Ok(PermGuestReply::Ack))
        }
        PermGuestCmd::CrashNow => {
            #[cfg(target_arch = "wasm32")]
            {
                core::arch::wasm32::unreachable();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Reply(Err(CallError::Failed("native-crash-stub".into())))
            }
        }
        PermGuestCmd::TrySleepImmediate { ms } => Reply(
            funga_stroma::sleep(Duration::from_millis(ms))
                .await
                .map(|()| PermGuestReply::Ack),
        ),
        PermGuestCmd::TryPeriodicImmediate { ms } => Reply(
            funga_stroma::sleep_periodic(Duration::from_millis(ms))
                .await
                .map(|()| PermGuestReply::Ack),
        ),
        PermGuestCmd::TryMountSetupTimer { every, ms } => {
            struct BadTimerSub {
                every: bool,
                ms: u64,
                tick: To<NamedTick>,
            }
            impl Plugin for BadTimerSub {
                type Face = ();
                fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                    if self.every {
                        s.every(Duration::from_millis(self.ms), self.tick, NamedTick("every".into()));
                    } else {
                        let _ = s.after(Duration::from_millis(self.ms), self.tick, NamedTick("after".into()))?;
                    }
                    Ok(())
                }
            }
            match ctx.mount(
                BadTimerSub {
                    every,
                    ms,
                    tick: deps.named_tick,
                },
                "bad-timer-sub",
            ) {
                Ok((h, ())) => {
                    h.remove();
                    Reply(Ok(PermGuestReply::Ack))
                }
                Err(e) => Reply(Ok(PermGuestReply::Text(e.to_string()))),
            }
        }
        PermGuestCmd::TryRandomImmediate { len } => Reply(
            funga_stroma::random_bytes_async(len as usize)
                .await
                .map(|b| PermGuestReply::Text(format!("len:{}", b.len()))),
        ),
        PermGuestCmd::CheckRawSlotFlags { kind, shape, flags } => {
            #[cfg(target_arch = "wasm32")]
            {
                match funga_stroma::guest_rt::open_slot_fp_raw_async(&kind, shape as u8, &[], &[], flags, 0).await {
                    Ok(h) => {
                        let _ = funga_stroma::guest_rt::drop_handle_raw_async(h).await;
                        Reply(Ok(PermGuestReply::Ack))
                    }
                    Err(e) => Reply(Err(e)),
                }
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (kind, shape, flags);
                Reply(Err(CallError::Failed("wasm-only check".into())))
            }
        }
        PermGuestCmd::CheckRawFamilyOpenFlags { kind, flags } => {
            #[cfg(target_arch = "wasm32")]
            {
                match funga_stroma::guest_rt::family_open_fp_raw_async(&kind, &[], flags, 0).await {
                    Ok(_) => Reply(Ok(PermGuestReply::Ack)),
                    Err(e) => Reply(Err(e)),
                }
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (kind, flags);
                Reply(Err(CallError::Failed("wasm-only check".into())))
            }
        }
        PermGuestCmd::CheckRawRangeFlags { flags } => {
            #[cfg(target_arch = "wasm32")]
            {
                let kind = <GuestOwnRow as funga_stroma::Kind>::NAME;
                let ns = [0xFDu8];
                let fh = match funga_stroma::guest_rt::family_open_fp_raw_async(
                    kind,
                    &ns,
                    0,
                    <GuestOwnRow as funga_stroma::Kind>::KIND_FP,
                )
                .await
                {
                    Ok(fh) => fh,
                    Err(e) => return Reply(Err(e)),
                };
                let bad_q = funga_stroma::decl::FamilyRangeQuery {
                    start_kind: funga_stroma::decl::FAMILY_BOUND_UNBOUNDED,
                    start_sk: Vec::new(),
                    end_kind: funga_stroma::decl::FAMILY_BOUND_UNBOUNDED,
                    end_sk: Vec::new(),
                    limit: 10,
                    flags,
                };
                match funga_stroma::guest_rt::family_range_raw_async(fh, &bad_q).await {
                    Ok(_) => Reply(Ok(PermGuestReply::Ack)),
                    Err(e) => Reply(Err(e)),
                }
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = flags;
                Reply(Err(CallError::Failed("wasm-only check".into())))
            }
        }
        PermGuestCmd::CheckRevokedFamilyOps => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::decl::{FAMILY_BOUND_UNBOUNDED, FamilyRangeQuery, SPAWN_MODE_FAMILY};
                use funga_stroma::v2_wire::SpawnSpecV2;
                let kind = <OptFamRow as funga_stroma::Kind>::NAME;
                let fp = <OptFamRow as funga_stroma::Kind>::KIND_FP;
                let ns = [0xFDu8];
                let open_fp_err =
                    refusal_reason_of(funga_stroma::guest_rt::family_open_fp_raw_async(kind, &ns, 0, fp).await);
                let keys_err = refusal_reason_of(funga_stroma::guest_rt::family_keys_raw_async(kind).await);

                let fh = CACHED_OPT_FAM_FH.with(|c| c.get());
                let len_err = refusal_reason_of(funga_stroma::guest_rt::family_len_raw_async(fh).await);
                let q = FamilyRangeQuery {
                    start_kind: FAMILY_BOUND_UNBOUNDED,
                    start_sk: Vec::new(),
                    end_kind: FAMILY_BOUND_UNBOUNDED,
                    end_sk: Vec::new(),
                    limit: 10,
                    flags: 0,
                };
                let range_err = refusal_reason_of(funga_stroma::guest_rt::family_range_raw_async(fh, &q).await);
                let changes_err = refusal_reason_of(funga_stroma::guest_rt::family_changes_raw_async(fh, 0, 10).await);
                let list_err = refusal_reason_of(funga_stroma::guest_rt::family_list_raw_async(fh).await);

                let spec = SpawnSpecV2 {
                    name: "revoked-fam-watch".into(),
                    is_async: false,
                    mode: SPAWN_MODE_FAMILY,
                    triggers: Vec::new(),
                    deps: Vec::new(),
                    outs: Vec::new(),
                    windows: Vec::new(),
                    patterns: Vec::new(),
                    declared_send_targets: Vec::new(),
                    family_kind: kind.to_string(),
                    family_handle: fh as u32,
                };
                let spawn_res = funga_stroma::guest_rt::spawn_raw_async(&spec).await;
                if let Ok(a) = spawn_res {
                    let _ = funga_stroma::guest_rt::stop_actor_raw_async(a).await;
                }
                let spawn_err = refusal_reason_of(spawn_res);

                Reply(Ok(PermGuestReply::RevokedFamily(RevokedFamilyReport {
                    len_err,
                    range_err,
                    changes_err,
                    list_err,
                    keys_err,
                    open_fp_err,
                    spawn_err,
                })))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Reply(Err(CallError::Failed("wasm-only check".into())))
            }
        }
        PermGuestCmd::CheckMissingImportHint { key } => {
            struct MissingSub(String);
            impl Plugin for MissingSub {
                type Face = funga_stroma::Status;
                fn build(self, _k: Key, s: &mut Setup) -> Result<funga_stroma::Status, SetupError> {
                    let g = s.import_message::<StoreGet>(self.0);
                    Ok(g.status())
                }
            }
            match ctx.mount(MissingSub(key.clone()), "missing-sub") {
                Ok((h, st)) => {
                    h.remove();
                    #[cfg(target_arch = "wasm32")]
                    {
                        let kind = <StoreGet as funga_stroma::Kind>::NAME;
                        let kbytes = <String as funga_stroma::KeyType>::encode_key(&key);
                        let h_raw = match funga_stroma::guest_rt::open_slot_fp_raw_async(
                            kind,
                            2,
                            &[],
                            &kbytes,
                            0,
                            <StoreGet as funga_stroma::Kind>::KIND_FP,
                        )
                        .await
                        {
                            Ok(h_raw) => h_raw,
                            Err(e) => return Reply(Ok(PermGuestReply::Text(e.to_string()))),
                        };
                        let req_bytes = StoreGet { key: "k".into() }.to_bytes();
                        let msg = match funga_stroma::guest_rt::tell_raw_async(h_raw, &req_bytes).await {
                            Ok(()) => format!("{st:?}"),
                            Err(e) => e.to_string(),
                        };
                        let _ = funga_stroma::guest_rt::drop_handle_raw_async(h_raw).await;
                        Reply(Ok(PermGuestReply::Text(msg)))
                    }
                    #[cfg(not(target_arch = "wasm32"))]
                    {
                        Reply(Ok(PermGuestReply::Text(format!("{st:?}"))))
                    }
                }
                Err(e) => Reply(Ok(PermGuestReply::Text(e.to_string()))),
            }
        }
        PermGuestCmd::GrowMemoryPages { delta_pages } => {
            #[cfg(target_arch = "wasm32")]
            {
                let prev = core::arch::wasm32::memory_grow(0, delta_pages as usize);
                let prev_pages = if prev == usize::MAX { -1 } else { prev as i64 };
                let cur = core::arch::wasm32::memory_size(0) as u64;
                Reply(Ok(PermGuestReply::MemoryGrow {
                    prev_pages,
                    current_pages: cur,
                }))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = delta_pages;
                Reply(Ok(PermGuestReply::MemoryGrow {
                    prev_pages: -1,
                    current_pages: 0,
                }))
            }
        }
        PermGuestCmd::ReadCorruptState => match deps.corrupt_state.get() {
            Ok(v) => Reply(Ok(PermGuestReply::Text(format!("ok:{v:?}")))),
            Err(e) => Reply(Err(e)),
        },
        PermGuestCmd::OpenMismatchedShape => {
            #[cfg(target_arch = "wasm32")]
            {
                let kind = <ShapeMismatchGuestView as funga_stroma::Kind>::NAME;
                match funga_stroma::guest_rt::open_slot_fp_raw_async(
                    kind,
                    0,
                    &[],
                    &[],
                    0,
                    <ShapeMismatchGuestView as funga_stroma::Kind>::KIND_FP,
                )
                .await
                {
                    Ok(h) => {
                        let _ = funga_stroma::guest_rt::drop_handle_raw_async(h).await;
                        Reply(Ok(PermGuestReply::Ack))
                    }
                    Err(e) => Reply(Err(e)),
                }
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Reply(Err(CallError::Failed("wasm-only check".into())))
            }
        }
        PermGuestCmd::StageTellThenSleep { ms } => {
            let _ = deps.named_tick.try_send(NamedTick("staged".into()));
            let _ = deps
                .store_put
                .ask(StorePut {
                    key: "staged-susp".into(),
                    val: vec![1],
                })
                .await;
            Reply(
                funga_stroma::sleep(Duration::from_millis(ms))
                    .await
                    .map(|()| PermGuestReply::Ack),
            )
        }
        PermGuestCmd::ExerciseAuthorHelpers { rows } => {
            let in_val_count = rows.len();
            for (k, score) in rows {
                if let Err(e) = deps.own_fam.put(k, GuestOwnRow { score }) {
                    return Reply(Err(e));
                }
            }
            let ro: FamilyRead<GuestOwnRow> = deps.own_fam.read_only();
            let raw_all = match ro.try_range_limited(.., 256).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            let all_vals: Vec<(String, u64)> = raw_all.into_iter().map(|(k, v)| (k, v.score)).collect();
            let entry_keys: Vec<String> = deps.own_fam.keys_limited(.., 256).await;
            Reply(Ok(PermGuestReply::AuthorHelpers {
                in_val_count,
                dep_val,
                all_vals,
                entry_keys,
            }))
        }
        PermGuestCmd::SpinLoop { iters } => {
            let mut acc = 1u64;
            for i in 0..iters {
                acc = std::hint::black_box(acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i));
            }
            Reply(Ok(PermGuestReply::Text(format!("spun:{acc}"))))
        }
        PermGuestCmd::CheckOptClock => {
            fn map_ref<T>(r: Result<T, CallError>) -> Result<T, RefusalReason> {
                match r {
                    Ok(v) => Ok(v),
                    Err(CallError::Refused(rf)) => Err(rf.reason),
                    Err(_) => Err(RefusalReason::NoGrant),
                }
            }
            Reply(Ok(PermGuestReply::OptClock(OptClockReport {
                now_res: map_ref(funga_stroma::try_now_ns()),
                mono_res: map_ref(funga_stroma::try_monotonic_now_ns()),
                wall_ns_res: map_ref(funga_stroma::try_wall_now_ns()),
                wall_ms_res: map_ref(funga_stroma::try_wall_now_ms()),
                time_res: map_ref(funga_stroma::try_time_now().map(|t| (t.monotonic_ns, t.wall_ns))),
            })))
        }
    }
}

#[cfg(target_arch = "wasm32")]
std::thread_local! {
    static CACHED_OPT_FAM_FH: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn on_dep_wait_mix(_m: In<MixBatchMsg>, _dep: Dep<ReqFeedState>) {}

fn on_rebirth_cfg_watch(w: Watch<ReqFeedState>, st: &mut MixBatchState) {
    st.batches.push(RecordedBatch {
        items: vec![RecordedBatchItem {
            sender_module: None,
            sender_actor: 0,
            tag: format!("cfg:{}", w.value().0),
        }],
        ctx_sender: None,
        ctx_try_sender: Ok(None),
    });
}

async fn on_rebirth_hold(
    m: In<MixBatchHold>,
    st: &mut MixBatchState,
    delay: To<MixDelay>,
) -> Result<Reply<()>, CallError> {
    st.batches.push(RecordedBatch {
        items: vec![RecordedBatchItem {
            sender_module: None,
            sender_actor: 0,
            tag: "msg:hold".into(),
        }],
        ctx_sender: None,
        ctx_try_sender: Ok(None),
    });
    if m.0 > 0 {
        delay.ask(MixDelay(m.0)).await?;
    }
    Ok(Reply(()))
}

pub fn wire_perm_guest(s: &mut Setup) {
    #[cfg(target_arch = "wasm32")]
    let mod_name = funga_stroma::module_name();
    #[cfg(not(target_arch = "wasm32"))]
    let mod_name = String::new();
    let _ = wire_partial_revoke(s);

    let mix_delay = s.private_message::<MixDelay>(());
    s.actor(on_mix_delay, mix_delay);
    let mix_st = s.state::<MixBatchState>(());
    let mix_hold = s.message::<MixBatchHold>(());
    let mix_msg = s.message::<MixBatchMsg>(());
    if mod_name == "rebirth-wasm-watcher" {
        let rf = s.import_state::<ReqFeedState>(());
        s.group(mix_st)
            .on(rf, on_rebirth_cfg_watch)
            .on_with(mix_hold, on_rebirth_hold, mix_delay)
            .on(mix_msg, on_mix_batch);
    } else if mod_name == "dep-wait-mod" {
        let rf = s.import_state::<ReqFeedState>(());
        s.group(mix_st).on_with(mix_hold, on_mix_hold, mix_delay);
        s.actor(on_dep_wait_mix, (mix_msg, rf));
    } else {
        s.group(mix_st)
            .on_with(mix_hold, on_mix_hold, mix_delay)
            .on(mix_msg, on_mix_batch);
    }

    let timer_st = s.state::<GuestTimerState>(());
    let named_tick = s.private_message::<NamedTick>(());
    let restart_mark = s.private_message::<RestartMark>(());
    s.group(timer_st)
        .on(named_tick, on_named_tick)
        .on(restart_mark, on_restart_mark);
    let _ = restart_mark.try_send(RestartMark(funga_stroma::was_restarted()));

    let own_fam = s.family_slot::<GuestOwnRow>(());
    let own_banner = s.state_with((), GuestOwnBanner(77));

    let cmd = s.message::<PermGuestCmd>(());
    let opt_call = s.import_message::<OptBackendCall>(());
    let store_put = s.import_message::<StorePut>("main");
    let corrupt_state = s.import_optional_state::<CorruptTargetState>(());
    s.actor(
        on_perm_guest_cmd,
        (
            cmd,
            CmdDepsWiring {
                opt_call,
                store_put,
                named_tick,
                corrupt_state,
                own_fam,
                own_banner: own_banner.read_only(),
            },
        ),
    );
}

// Required permissions, pause/resume, caller, and strict memory module types

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/ReqModState@1", key = ())]
pub struct PermReqState {
    pub runs: u64,
    pub last_reply: u64,
    pub last_now_ns: u64,
    pub last_rand_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/ReqModCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum PermReqCmd {
    PingBackend(u64),
    SendMixBatch(Vec<String>),
    GrowPages(u32),
    CallBackendThenPlainClock { ping_val: u64, wall: bool },
}

// Diagnostic snapshot types

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct DiagSnapshot {
    pub module_facts: funga_stroma::facts::ModuleFactsState,
    pub slot_facts: funga_stroma::facts::SlotFactsState,
    pub actor_facts: funga_stroma::facts::ActorFactsState,
    pub clock_facts: funga_stroma::facts::ClockFacts,
    pub log_history: funga_stroma::facts::LogHistory,
    pub health: funga_stroma::facts::HealthState,
    pub supervision: funga_stroma::facts::SupervisionState,
    pub store_stats: Option<funga_trametes::StoreStats>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/DiagInspect@1", key = (), reply = Result<DiagSnapshot, CallError>)]
pub struct DiagInspectReq;

// Zero-grant log flood module types

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Flood@1", key = (), reply = u32)]
pub struct LogFloodCmd {
    pub lines: u32,
    pub byte_len: u32,
    pub via_stdout: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FloodMulti@1", key = (), reply = u32)]
pub struct LogFloodMultiCmd {
    pub chunks: u32,
    pub lines_per_chunk: u32,
    pub byte_len: u32,
    pub spin_iters_per_chunk: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/FloodProgress@1", key = ())]
pub struct LogFloodProgress {
    pub chunks_done: u32,
    pub lines_emitted: u32,
    pub finished: bool,
}
