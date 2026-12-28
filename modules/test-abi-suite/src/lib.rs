//! Multi-feature WebAssembly test module covering family reads and windows, strict 4 MiB family
//! writes, send-place adaptation and undeclared-target refusal, atomic batch rollback,
//! deterministic replay, pattern instance grants, ingress buffer resizing, and external watches.

use funga_stroma::{
    CallError, Codec, Config, Emit, FamilyRead, FamilySlot, GrantedInstances, In, Inputs, Local, Message, OptWindow,
    Out, Read, Reply, Setup, SetupError, State, StateSlot, To, ToFamily, Watch, WindowSpec, local_with,
};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use test_abi_types::{
    AsyncSendRollbackMsg, BatchEv, BatchRow, BatchState, BigRow, ExtWatchOutcome, ExtWatchSink, ExtWatchState,
    Idle16Ping, Idle64Ping, IdleTargetMsg, KeyedChildMsg, ObservedRooms, ReplayState, RoomTopic, RoomTopicPush,
    SetupDeclSink, SinkMsg, StageBatchMsg, SuiteCmd, SuiteReply, UndeclSink, WinCursor, WinObserved, WinRow,
};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetCursorInt@1", key = (), reply = ())]
struct SetCursorInt(WindowSpec<i64>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ReplayInt@1", key = (), reply = (u64, u32))]
struct ReplayInt(u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/QuietSpawnRow@1", key = u32)]
struct QuietSpawnRow(u8);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/QuietIdleTick@1", key = ())]
struct QuietIdleTick(u32);

#[derive(Clone, Copy)]
struct DynamicHandlesCfg {
    batch_state: StateSlot<BatchState>,
    setup_declared: To<SetupDeclSink>,
    undeclared: To<UndeclSink>,
}

#[derive(Default)]
struct BatchLocalCounter {
    runs: u64,
    /// Live payloads held across turns to test ingress buffer pointer safety.
    held: Vec<Vec<u8>>,
    held_expected: Vec<u64>,
    /// Live large `Vec`/`String` allocations that must survive ingress turns.
    held_big: Vec<Vec<u8>>,
    held_big_len: Vec<u32>,
    held_big_seq: Vec<u32>,
    held_strings: Vec<String>,
    held_string_len: Vec<u32>,
}

/// FNV-1a (64-bit) over the payload bytes, matching the test side.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn held_big_byte(idx: usize, seq: u32) -> u8 {
    (idx as u8).wrapping_mul(31).wrapping_add(seq as u8)
}

fn held_string_byte(idx: usize) -> char {
    char::from(b'a' + (idx % 26) as u8)
}

#[derive(Inputs)]
struct Targets8 {
    t0: To<IdleTargetMsg>,
    t1: To<IdleTargetMsg>,
    t2: To<IdleTargetMsg>,
    t3: To<IdleTargetMsg>,
    t4: To<IdleTargetMsg>,
    t5: To<IdleTargetMsg>,
    t6: To<IdleTargetMsg>,
    t7: To<IdleTargetMsg>,
}

#[derive(Inputs)]
struct Targets16 {
    a: Targets8,
    b: Targets8,
}

#[derive(Inputs)]
struct Targets64 {
    q0: Targets16,
    q1: Targets16,
    q2: Targets16,
    q3: Targets16,
}

#[derive(Inputs)]
struct SuiteActorInputs {
    win_fam: FamilyRead<WinRow>,
    set_cursor: To<SetCursorInt>,
    replay_step: To<ReplayInt>,
    big_fam: FamilySlot<BigRow>,
    quiet_fam: FamilySlot<QuietSpawnRow>,
    decl_sink: To<SinkMsg>,
    keyed_children: ToFamily<KeyedChildMsg>,
    batch_fam: FamilySlot<BatchRow>,
    batch_ev: Emit<BatchEv>,
    ext_outcome: Read<ExtWatchOutcome>,
}

fn on_windows_changed(tail: OptWindow<WinRow>, head: OptWindow<WinRow>, around: OptWindow<WinRow>) -> Out<WinObserved> {
    let total_len = tail.as_ref().map_or(0, |w| w.total_family_len() as u32);
    Out(WinObserved {
        tail_keys: tail.rows().iter().map(|(k, _)| *k).collect(),
        head_keys: head.rows().iter().map(|(k, _)| *k).collect(),
        around_keys: around.rows().iter().map(|(k, _)| *k).collect(),
        total_len,
    })
}

fn on_granted_rooms(rooms: GrantedInstances<RoomTopic>, mut prev_updates: Local<u32>) -> Out<ObservedRooms> {
    *prev_updates = prev_updates.saturating_add(1);
    Out(ObservedRooms {
        instances: rooms.instances().to_vec(),
        updates: *prev_updates,
    })
}

impl Targets8 {
    fn touch(&self) {
        std::hint::black_box((
            &self.t0, &self.t1, &self.t2, &self.t3, &self.t4, &self.t5, &self.t6, &self.t7,
        ));
    }
}

fn on_idle_16(m: In<Idle16Ping>, targets: Targets16) -> Reply<u64> {
    targets.a.touch();
    targets.b.touch();
    Reply(m.0.wrapping_add(16))
}

fn on_idle_64(m: In<Idle64Ping>, targets: Targets64) -> Reply<u64> {
    targets.q0.a.touch();
    targets.q0.b.touch();
    targets.q1.a.touch();
    targets.q1.b.touch();
    targets.q2.a.touch();
    targets.q2.b.touch();
    targets.q3.a.touch();
    targets.q3.b.touch();
    Reply(m.0.wrapping_add(64))
}

#[derive(Inputs)]
struct AsyncRollbackInputs {
    keyed_children: ToFamily<KeyedChildMsg>,
}

async fn on_async_send_rollback(
    msg: In<AsyncSendRollbackMsg>,
    _st: &mut BatchState,
    inp: AsyncRollbackInputs,
    dyn_cfg: Config<DynamicHandlesCfg>,
) -> Result<Reply<u32>, CallError> {
    let m = msg.into_inner();
    if m.keyed {
        for idx in 0..m.count {
            inp.keyed_children
                .try_send_dynamic(idx, KeyedChildMsg(u64::from(idx)))
                .await?;
        }
    } else {
        for idx in 0..m.count {
            dyn_cfg.undeclared.try_send_dynamic(UndeclSink(u64::from(idx))).await?;
        }
    }
    if m.fail_after {
        return Err(CallError::Failed("intentional rollback after try_send_dynamic".into()));
    }
    Ok(Reply(m.count))
}

#[derive(Inputs)]
struct StageBatchExtra {
    decl_sink: To<SinkMsg>,
    batch_fam: FamilySlot<BatchRow>,
    batch_ev: Emit<BatchEv>,
}

fn on_stage_batch(
    msg: In<StageBatchMsg>,
    st: &mut BatchState,
    mut local_cnt: Local<BatchLocalCounter>,
    inp: StageBatchExtra,
) -> Result<Reply<u32>, CallError> {
    let m = msg.into_inner();
    local_cnt.runs = local_cnt.runs.saturating_add(1);
    st.val = m.state_val;
    inp.batch_ev.emit(BatchEv(m.emit_val))?;
    inp.decl_sink.try_send(SinkMsg(m.send_val))?;
    inp.batch_fam.put(
        m.fam_key,
        BatchRow {
            data: vec![0xABu8; m.fam_bytes as usize],
        },
    )?;
    Ok(Reply(4))
}

async fn on_suite_cmd(
    cmd: In<SuiteCmd>,
    st: &mut BatchState,
    mut local_cnt: Local<BatchLocalCounter>,
    inp: SuiteActorInputs,
    dyn_cfg: Config<DynamicHandlesCfg>,
) -> Reply<Result<SuiteReply, CallError>> {
    let res = match cmd.into_inner() {
        SuiteCmd::SinglePollFamilyGet(k) => {
            let first_poll_pending = {
                let mut fut = pin!(inp.win_fam.get(k));
                let mut cx = Context::from_waker(Waker::noop());
                matches!(fut.as_mut().poll(&mut cx), Poll::Pending)
            };
            let awaited_val = match inp.win_fam.try_get(k).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            Ok(SuiteReply::SinglePollWasPending {
                first_poll_pending,
                awaited_val,
            })
        }
        SuiteCmd::SetWindowCursor(spec) => {
            if let Err(e) = inp.set_cursor.ask(SetCursorInt(spec)).await {
                return Reply(Err(e));
            }
            Ok(SuiteReply::OkCount(1))
        }
        SuiteCmd::FloodBigRows {
            start,
            count,
            row_bytes,
        } => {
            let data = vec![0x7Au8; row_bytes as usize];
            for off in 0..u64::from(count) {
                let k = start.saturating_add(off);
                if let Err(e) = inp.big_fam.put(k, BigRow { payload: data.clone() }) {
                    return Reply(Err(e));
                }
            }
            #[cfg(target_arch = "wasm32")]
            let mem_bytes = (core::arch::wasm32::memory_size(0) as u64).saturating_mul(65_536);
            #[cfg(not(target_arch = "wasm32"))]
            let mem_bytes = 0u64;
            Ok(SuiteReply::GuestMemBytes(mem_bytes))
        }
        SuiteCmd::BurstDeclaredSend(n) => {
            for i in 0..n {
                if let Err(e) = inp.decl_sink.try_send(SinkMsg(u64::from(i))) {
                    return Reply(Err(e));
                }
            }
            Ok(SuiteReply::OkCount(n))
        }
        SuiteCmd::BurstSetupDeclaredSend(n) => {
            for i in 0..n {
                if let Err(e) = dyn_cfg.setup_declared.try_send(SetupDeclSink(u64::from(i))) {
                    return Reply(Err(e));
                }
            }
            Ok(SuiteReply::OkCount(n))
        }
        SuiteCmd::TrySyncUndeclaredSend(v) => match dyn_cfg.undeclared.try_send(UndeclSink(v)) {
            Ok(()) => Ok(SuiteReply::OkCount(1)),
            Err(e) => Err(e),
        },
        SuiteCmd::TryAsyncUndeclaredSend { count, fail_after } => {
            for i in 0..count {
                if let Err(e) = dyn_cfg.undeclared.try_send_dynamic(UndeclSink(u64::from(i))).await {
                    return Reply(Err(e));
                }
            }
            if fail_after {
                return Reply(Err(CallError::Failed(
                    "intentional rollback after try_send_dynamic".into(),
                )));
            }
            Ok(SuiteReply::OkCount(count))
        }
        SuiteCmd::KeyedSendAsync { keys, fail_after } => {
            let mut sent = 0u32;
            for (idx, k) in keys.into_iter().enumerate() {
                if let Err(e) = inp.keyed_children.try_send_dynamic(k, KeyedChildMsg(idx as u64)).await {
                    return Reply(Err(e));
                }
                sent = sent.saturating_add(1);
            }
            if fail_after {
                return Reply(Err(CallError::Failed(
                    "intentional rollback after keyed try_send_dynamic".into(),
                )));
            }
            Ok(SuiteReply::OkCount(sent))
        }
        SuiteCmd::DynamicInstanceSend { instance, text } => {
            let full_kind = format!("{instance}/RoomTopicPush@1");
            let msg_bytes = RoomTopicPush(text).to_bytes();
            if let Err(e) = funga_stroma::send_dynamic_slot_async(full_kind, Vec::new(), msg_bytes).await {
                return Reply(Err(e));
            }
            Ok(SuiteReply::OkCount(1))
        }
        SuiteCmd::StageMultiBatch {
            state_val,
            emit_val,
            send_val,
            fam_key,
            fam_bytes,
        } => {
            local_cnt.runs = local_cnt.runs.saturating_add(1);
            if let Err(e) = dyn_cfg.batch_state.publish(BatchState { val: state_val }) {
                return Reply(Err(e));
            }
            if let Err(e) = inp.batch_ev.emit(BatchEv(emit_val)) {
                return Reply(Err(e));
            }
            if let Err(e) = inp.decl_sink.try_send(SinkMsg(send_val)) {
                return Reply(Err(e));
            }
            if let Err(e) = inp.batch_fam.put(
                fam_key,
                BatchRow {
                    data: vec![0xABu8; fam_bytes as usize],
                },
            ) {
                return Reply(Err(e));
            }
            st.val = state_val;
            Ok(SuiteReply::OkCount(4))
        }
        SuiteCmd::ReadBatchStateAndLocal => {
            let state_val = match dyn_cfg.batch_state.read_only().get() {
                Ok(opt) => opt.map(|s| s.val),
                Err(e) => return Reply(Err(e)),
            };
            Ok(SuiteReply::StateAndLocal {
                state_val,
                local_runs: local_cnt.runs,
            })
        }
        SuiteCmd::ReplayStep(x) => {
            let (acc, steps) = match inp.replay_step.ask(ReplayInt(x)).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            if steps.is_multiple_of(4) {
                let _ = inp.batch_fam.put(
                    u64::from(steps),
                    BatchRow {
                        data: acc.to_le_bytes().to_vec(),
                    },
                );
            }
            if steps.is_multiple_of(8) {
                let _ = inp.batch_ev.emit(BatchEv(acc));
            }
            Ok(SuiteReply::ReplayAcc(acc))
        }
        SuiteCmd::SpawnQuietDeclaredSenders { start, count } => {
            for off in 0..count {
                if let Err(e) = inp.quiet_fam.put(start.saturating_add(off), QuietSpawnRow(1)) {
                    return Reply(Err(e));
                }
            }
            Ok(SuiteReply::OkCount(count))
        }
        SuiteCmd::HoldLargeIngress {
            seq,
            payload,
            hold_bytes,
        } => {
            let checksum = fnv1a(&payload);
            let len = payload.len() as u32;
            local_cnt.held.push(payload);
            local_cnt.held_expected.push(checksum);
            if hold_bytes > 0 {
                let mut big = vec![0u8; hold_bytes as usize];
                for (idx, b) in big.iter_mut().enumerate() {
                    *b = held_big_byte(idx, seq);
                }
                local_cnt.held_big.push(big);
                local_cnt.held_big_len.push(hold_bytes);
                local_cnt.held_big_seq.push(seq);
                let n = (hold_bytes / 2) as usize;
                let s: String = (0..n).map(held_string_byte).collect();
                local_cnt.held_strings.push(s);
                local_cnt.held_string_len.push(n as u32);
            }
            Ok(SuiteReply::EchoChecksum { checksum, len })
        }
        SuiteCmd::VerifyHeldIngress => {
            let mut ok = 0u32;
            let mut bad = 0u32;
            let mut check = |good: bool| {
                if good {
                    ok = ok.saturating_add(1);
                } else {
                    bad = bad.saturating_add(1);
                }
            };
            for (idx, payload) in local_cnt.held.iter().enumerate() {
                check(local_cnt.held_expected.get(idx).copied() == Some(fnv1a(payload)));
            }
            for (idx, big) in local_cnt.held_big.iter().enumerate() {
                let want_len = local_cnt.held_big_len.get(idx).copied().unwrap_or(u32::MAX);
                let seq = local_cnt.held_big_seq.get(idx).copied().unwrap_or(0);
                check(big.len() as u32 == want_len && big.iter().enumerate().all(|(i, b)| *b == held_big_byte(i, seq)));
            }
            for (idx, s) in local_cnt.held_strings.iter().enumerate() {
                let want_len = local_cnt.held_string_len.get(idx).copied().unwrap_or(u32::MAX);
                check(
                    s.chars().count() as u32 == want_len
                        && s.chars().enumerate().all(|(i, c)| c == held_string_byte(i)),
                );
            }
            Ok(SuiteReply::HeldIntegrity {
                ok,
                bad,
                total: ok.saturating_add(bad),
            })
        }
        SuiteCmd::SimulateDecodeErrIngressState { payload, big_bytes } => {
            // The large `payload` keeps this command entry above `MAX_RETAINED_WIRE_CAP`, so the
            // host invalidates its cached ingress pointer after this turn — the same state an
            // `ENTER_ERR_DECODE` early return leaves behind. Reproduce the oversized retained
            // buffer, then check that a small alloc repairs it.
            let payload_len = payload.len() as u32;
            let _ = std::hint::black_box(&payload);
            let big_ptr = funga_stroma::guest_rt::stroma2_alloc(big_bytes as i32);
            let small_ptr = funga_stroma::guest_rt::stroma2_alloc(8192);
            let in_ptr = funga_stroma::guest_rt::stroma2_in_ptr();
            Ok(SuiteReply::IngressRepair {
                big_ptr: big_ptr as u32,
                small_ptr: small_ptr as u32,
                in_ptr: in_ptr as u32,
                replaced: small_ptr != big_ptr,
                payload_len,
            })
        }
        SuiteCmd::ReadExtWatchOutcome => match inp.ext_outcome.get() {
            Ok(Some(outcome)) => Ok(SuiteReply::ExtWatchOutcome {
                delivered: outcome.delivered,
                refused: outcome.refused,
                last_epoch: outcome.last_epoch,
            }),
            Ok(None) => Ok(SuiteReply::ExtWatchOutcome {
                delivered: 0,
                refused: 0,
                last_epoch: 0,
            }),
            Err(e) => return Reply(Err(e)),
        },
    };
    Reply(res)
}

/// Synchronous pass-node actor watching externally owned `ExtWatchState` and sending on the
/// declared `To<ExtWatchSink>` parameter.
fn on_ext_watch(
    state: Watch<ExtWatchState>,
    sink: To<ExtWatchSink>,
    mut counters: Local<ExtWatchCounters>,
) -> Out<ExtWatchOutcome> {
    let epoch = state.epoch;
    match sink.try_send(ExtWatchSink(epoch)) {
        Ok(()) => counters.delivered = counters.delivered.saturating_add(1),
        Err(_) => counters.refused = counters.refused.saturating_add(1),
    }
    Out(ExtWatchOutcome {
        delivered: counters.delivered,
        refused: counters.refused,
        last_epoch: epoch,
    })
}

#[derive(Default)]
struct ExtWatchCounters {
    delivered: u32,
    refused: u32,
}

fn make_targets8(s: &mut Setup, base: u32) -> Targets8Wiring {
    Targets8Wiring {
        t0: s.import_message::<IdleTargetMsg>(base),
        t1: s.import_message::<IdleTargetMsg>(base + 1),
        t2: s.import_message::<IdleTargetMsg>(base + 2),
        t3: s.import_message::<IdleTargetMsg>(base + 3),
        t4: s.import_message::<IdleTargetMsg>(base + 4),
        t5: s.import_message::<IdleTargetMsg>(base + 5),
        t6: s.import_message::<IdleTargetMsg>(base + 6),
        t7: s.import_message::<IdleTargetMsg>(base + 7),
    }
}

fn make_targets16(s: &mut Setup, base: u32) -> Targets16Wiring {
    Targets16Wiring {
        a: make_targets8(s, base),
        b: make_targets8(s, base + 8),
    }
}

#[funga_stroma::module(
    name = "abi-suite",
    description = "Multi-feature module ABI harness covering windows, send places, batches, replay, and pattern grants",
    memory_soft = 4_194_304,
    memory_strict = true,
    exports = [
        SuiteCmd,
        AsyncSendRollbackMsg,
        StageBatchMsg,
        Idle16Ping,
        Idle64Ping,
        WinCursor,
        WinObserved,
        BatchState,
        BatchEv,
        ReplayState,
        ObservedRooms,
        ExtWatchOutcome,
    ],
    export_dynamic = [BigRow, BatchRow, QuietSpawnRow],
    needs = [
        opt_read(WinRow),
        opt_call(SinkMsg),
        opt_call(SetupDeclSink),
        opt_call(UndeclSink),
        opt_call(KeyedChildMsg),
        opt_call(IdleTargetMsg),
        opt_read("room-*", RoomTopic),
        opt_call("room-*", RoomTopicPush),
        read(ExtWatchState),
        call(ExtWatchSink),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let win_fam = s.import_optional_family::<WinRow>();
    let cursor = s.state_with((), WinCursor::default());
    let set_cursor = s.private_message::<SetCursorInt>(());
    s.group(cursor)
        .on(set_cursor, |m: In<SetCursorInt>, st: &mut WinCursor| -> Reply<()> {
            *st = WinCursor(m.into_inner().0);
            Reply(())
        });
    let w_tail = s.window_tail(win_fam, 3);
    let w_head = s.window_head(win_fam, 2);
    let w_around = s.window_around(win_fam, cursor.read_only(), 3);
    let win_obs = s.state::<WinObserved>(());
    s.actor_to(on_windows_changed, (w_tail, w_head, w_around), win_obs);

    let granted_rooms = s.granted_instances::<RoomTopic>("room-*");
    let obs_rooms = s.state::<ObservedRooms>(());
    s.actor_to(on_granted_rooms, (granted_rooms, local_with(|| 0u32)), obs_rooms);

    let idle16_msg = s.message::<Idle16Ping>(());
    let t16 = make_targets16(s, 0);
    s.actor(on_idle_16, (idle16_msg, t16));

    let idle64_msg = s.message::<Idle64Ping>(());
    let t64 = Targets64Wiring {
        q0: make_targets16(s, 100),
        q1: make_targets16(s, 116),
        q2: make_targets16(s, 132),
        q3: make_targets16(s, 148),
    };
    s.actor(on_idle_64, (idle64_msg, t64));

    let setup_declared = s.import_message::<SetupDeclSink>(());
    let undeclared = s.import_message::<UndeclSink>(());

    let cmd = s.message::<SuiteCmd>(());
    let async_rb_msg = s.message::<AsyncSendRollbackMsg>(());
    let stage_batch_msg = s.message::<StageBatchMsg>(());
    let big_fam = s.family_slot::<BigRow>(());
    let quiet_fam = s.family_slot::<QuietSpawnRow>(());
    let quiet_tick = s.private_state::<QuietIdleTick>(()).read_only();
    let decl_sink = s.import_message::<SinkMsg>(());
    async fn on_quiet_idle(_t: Watch<QuietIdleTick>, sink: To<SinkMsg>) {
        std::hint::black_box(&sink);
    }
    s.for_each_in(quiet_fam.read_only(), move |_idx, _row, cs| {
        cs.actor(on_quiet_idle, (quiet_tick, decl_sink));
        Ok(())
    });
    let keyed_children = s.to_family::<KeyedChildMsg>();
    let batch_state = s.state_with((), BatchState { val: 7 });
    let batch_fam = s.family_slot::<BatchRow>(());
    let batch_ev = s.event::<BatchEv>(());
    let replay_state = s.state::<ReplayState>(());
    let replay_step = s.private_message::<ReplayInt>(());
    s.group(replay_state).on(
        replay_step,
        |m: In<ReplayInt>, st: &mut ReplayState| -> Reply<(u64, u32)> {
            st.acc = st
                .acc
                .wrapping_mul(6364136223846793005)
                .wrapping_add(m.0 ^ 0x9E37_79B9_7F4A_7C15);
            st.steps = st.steps.saturating_add(1);
            Reply((st.acc, st.steps))
        },
    );
    let dyn_cfg = DynamicHandlesCfg {
        batch_state,
        setup_declared,
        undeclared,
    };
    // Synchronous external-state watcher with a declared `To<M>` target.
    let ext_state = s.import_state::<ExtWatchState>(());
    let ext_sink = s.import_message::<ExtWatchSink>(());
    let ext_outcome = s.state::<ExtWatchOutcome>(());
    s.actor_to(
        on_ext_watch,
        (ext_state, ext_sink, local_with(ExtWatchCounters::default)),
        ext_outcome,
    );
    let suite_actor = s
        .group(batch_state)
        .local_with(BatchLocalCounter::default)
        .on_with(
            cmd,
            on_suite_cmd,
            (
                SuiteActorInputsWiring {
                    win_fam,
                    set_cursor,
                    replay_step,
                    big_fam,
                    quiet_fam,
                    decl_sink,
                    keyed_children,
                    batch_fam,
                    batch_ev,
                    ext_outcome: ext_outcome.read_only(),
                },
                dyn_cfg,
            ),
        )
        .on_with(
            async_rb_msg,
            on_async_send_rollback,
            (AsyncRollbackInputsWiring { keyed_children }, dyn_cfg),
        )
        .on_with(
            stage_batch_msg,
            on_stage_batch,
            StageBatchExtraWiring {
                decl_sink,
                batch_fam,
                batch_ev,
            },
        )
        .finish();
    // Register only `setup_declared` via `s.declare_send_target`, leaving `undeclared` unregistered.
    s.declare_send_target(suite_actor, &setup_declared);
    Ok(())
}
