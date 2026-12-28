//! Test module covering atomic handler writes, await-point crash injection, periodic vs one-shot
//! timer classes, family-read handle stability with `#[derive(Inputs)]`, network frame classes,
//! and relative own-kinds.
use funga_stroma::{
    CallError, Emit, FamilyRead, FamilySlot, In, Inputs, Local, LogRead, LogSlot, Message, Out, Read, Reply, Setup, To,
    local_default,
};
use std::time::Duration;
use test_ops_types::{
    AtomicCmd, AtomicItem, AtomicNotify, AtomicPing, AtomicReadPair, AtomicSlow, AtomicState, AtomicSyncCmd, CrashCmd,
    CrashOut, CrashRecordPut, FamEntry, FamLogEntry, FamTestCmd, NetRecvLog, NetTestCmd, RelCount, RelInc, RelTick,
    TimerCmd, TimerTicks, frame_class_to_tag,
    net::{NetRecv, NetSend},
    tag_to_frame_class,
};

#[derive(Inputs)]
struct FamLogBundle {
    fam: FamilySlot<FamEntry>,
    log: LogSlot<FamLogEntry>,
    fam_r: FamilyRead<FamEntry>,
    log_r: LogRead<FamLogEntry>,
}

fn trigger_wasm_trap() {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::unreachable();
    }
}

async fn on_atomic_cmd(
    msg: In<AtomicCmd>,
    state: &mut AtomicState,
    fam: FamilySlot<AtomicItem>,
    notify: Emit<AtomicNotify>,
    ping: To<AtomicPing>,
    slow: To<AtomicSlow>,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match msg.into_inner() {
        AtomicCmd::SyncCommit { n, remove_key } => {
            state.n = n;
            state.tag = format!("ok:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            if let Some(rk) = remove_key {
                let _ = fam.remove(&rk);
            }
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            Ok(Reply(Ok(n)))
        }
        AtomicCmd::SyncFail { n } => {
            state.n = n;
            state.tag = format!("fail:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            Err(CallError::Failed("deliberate-sync-err".into()))
        }
        AtomicCmd::SyncTrap { n } => {
            state.n = n;
            state.tag = format!("trap:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            trigger_wasm_trap();
            Err(CallError::Failed("native-no-trap".into()))
        }
        AtomicCmd::AsyncCommit { n } => {
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            let got = slow.ask(AtomicSlow { v: n }).await?;
            state.n = got;
            state.tag = format!("async-ok:{got}");
            Ok(Reply(Ok(got)))
        }
        AtomicCmd::AsyncFailAfterAwait { n } => {
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            let _ = slow.ask(AtomicSlow { v: n }).await;
            state.n = n;
            state.tag = format!("async-fail:{n}");
            Err(CallError::Failed("deliberate-async-err".into()))
        }
        AtomicCmd::AsyncTrapAfterAwait { n } => {
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            let _ = slow.ask(AtomicSlow { v: n }).await;
            state.n = n;
            state.tag = format!("async-trap:{n}");
            trigger_wasm_trap();
            Err(CallError::Failed("native-no-trap".into()))
        }
    }
}

fn on_atomic_sync_cmd(
    msg: In<AtomicSyncCmd>,
    state: &mut AtomicState,
    fam: FamilySlot<AtomicItem>,
    notify: Emit<AtomicNotify>,
    ping: To<AtomicPing>,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match msg.into_inner() {
        AtomicSyncCmd::Commit { n, remove_key } => {
            state.n = n;
            state.tag = format!("sync-ok:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            if let Some(rk) = remove_key {
                let _ = fam.remove(&rk);
            }
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            Ok(Reply(Ok(n)))
        }
        AtomicSyncCmd::Fail { n } => {
            state.n = n;
            state.tag = format!("sync-fail:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            Err(CallError::Failed("deliberate-sync-handler-err".into()))
        }
        AtomicSyncCmd::Trap { n } => {
            state.n = n;
            state.tag = format!("sync-trap:{n}");
            let _ = fam.put("v".to_string(), AtomicItem { n });
            let _ = ping.try_send(AtomicPing { n });
            let _ = notify.emit(AtomicNotify { n });
            trigger_wasm_trap();
            Err(CallError::Failed("native-no-trap".into()))
        }
    }
}

async fn on_atomic_read_pair(
    _msg: In<AtomicReadPair>,
    st: Read<AtomicState>,
    fam: FamilyRead<AtomicItem>,
) -> Reply<(u64, Option<u64>)> {
    let s = st.get().ok().flatten().map(|v| v.n).unwrap_or(0);
    let f = fam.try_get("v").await.ok().flatten().map(|v| v.n);
    Reply((s, f))
}

async fn on_crash_cmd(
    msg: In<CrashCmd>,
    out: To<CrashOut>,
    record_put: To<CrashRecordPut>,
) -> Reply<Result<u64, CallError>> {
    match msg.into_inner() {
        CrashCmd::BuggyEmitThenPersist { id } => {
            if let Err(e) = out.ask(CrashOut { id }).await {
                return Reply(Err(e));
            }
            if let Err(e) = record_put
                .ask(CrashRecordPut {
                    key: format!("record/{id}"),
                    val: id.to_le_bytes().to_vec(),
                })
                .await
            {
                return Reply(Err(e));
            }
            Reply(Ok(id))
        }
        CrashCmd::SafePersistThenEmit { id } => {
            if let Err(e) = record_put
                .ask(CrashRecordPut {
                    key: format!("record/{id}"),
                    val: id.to_le_bytes().to_vec(),
                })
                .await
            {
                return Reply(Err(e));
            }
            if let Err(e) = out.ask(CrashOut { id }).await {
                return Reply(Err(e));
            }
            Reply(Ok(id))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/TimerBump@1", key = (), reply = ())]
enum TimerBump {
    Periodic,
    OneShot,
}

fn on_timer_bump(msg: In<TimerBump>, state: &mut TimerTicks) -> Reply<()> {
    match msg.into_inner() {
        TimerBump::Periodic => state.periodic = state.periodic.saturating_add(1),
        TimerBump::OneShot => state.oneshot = state.oneshot.saturating_add(1),
    }
    Reply(())
}

async fn on_timer_cmd(msg: In<TimerCmd>, bump: To<TimerBump>) -> Reply<()> {
    match msg.into_inner() {
        TimerCmd::StartPeriodic { period_ms } => {
            let b = bump;
            #[cfg(target_arch = "wasm32")]
            funga_stroma::spawn_guest_task(async move {
                loop {
                    if funga_stroma::sleep_periodic(Duration::from_millis(period_ms))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    let _ = b.try_send_dynamic(TimerBump::Periodic).await;
                }
            });
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (period_ms, b);
            }
            Reply(())
        }
        TimerCmd::StartOneShot { delay_ms } => {
            let b = bump;
            #[cfg(target_arch = "wasm32")]
            funga_stroma::spawn_guest_task(async move {
                if funga_stroma::sleep(Duration::from_millis(delay_ms)).await.is_ok() {
                    let _ = b.try_send_dynamic(TimerBump::OneShot).await;
                }
            });
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (delay_ms, b);
            }
            Reply(())
        }
    }
}

async fn on_fam_test_cmd(
    msg: In<FamTestCmd>,
    bundle: FamLogBundle,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match msg.into_inner() {
        FamTestCmd::SeedAndReadLoop { keys, loops } => {
            for i in 0..keys {
                let _ = bundle.fam.put(format!("k{i:04}"), FamEntry { v: u64::from(i) + 1 });
            }
            let _ = bundle.log.append(FamLogEntry {
                msg: format!("seeded-{keys}"),
            });
            let mut sum = 0u64;
            for iter in 0..loops {
                let k = format!("k{:04}", iter % keys.max(1));
                if let Ok(Some(v)) = bundle.fam_r.try_get(&k).await {
                    sum = sum.wrapping_add(v.v);
                }
            }
            let ranged = bundle.fam_r.range_limited(.., 10_000).await;
            sum = sum.wrapping_add(ranged.len() as u64);
            Ok(Reply(Ok(sum)))
        }
        FamTestCmd::ReadLoopOnly { key, loops } => {
            let mut sum = 0u64;
            for _ in 0..loops {
                if let Ok(Some(v)) = bundle.fam_r.try_get(&key).await {
                    sum = sum.wrapping_add(v.v);
                }
            }
            Ok(Reply(Ok(sum)))
        }
        FamTestCmd::FailAfterBundleWrite { key, msg } => {
            let _ = bundle.fam.put(key, FamEntry { v: 999 });
            let _ = bundle.log.append(FamLogEntry { msg });
            Err(CallError::Failed("deliberate-bundle-fail".into()))
        }
        FamTestCmd::ReadBundleCounts => {
            let fc = bundle.fam_r.len().await as u64;
            let lc = bundle.log_r.len().await as u64;
            Ok(Reply(Ok(fc * 1000 + lc)))
        }
    }
}

fn on_net_test_cmd(msg: In<NetTestCmd>, net_send: To<NetSend>) -> Reply<()> {
    let m = msg.into_inner();
    let _ = net_send.try_send(NetSend {
        to: m.to,
        class: tag_to_frame_class(m.class_tag),
        payload: m.payload,
    });
    Reply(())
}

fn on_net_recv(ev: In<NetRecv>, mut acc: Local<NetRecvLog>) -> Out<NetRecvLog> {
    let f = ev.into_inner();
    acc.frames.push((f.from, frame_class_to_tag(f.class), f.payload));
    Out(acc.clone())
}

fn on_rel_inc(msg: In<RelInc>, state: &mut RelCount, tick: Emit<RelTick>) -> Reply<u32> {
    state.0 = state.0.saturating_add(msg.0);
    let _ = tick.emit(RelTick(state.0));
    Reply(state.0)
}

#[funga_stroma::module(
    "runtime-ops",
    memory_soft = 8388608,
    opt_clock,
    export_open = [
        AtomicState, AtomicNotify, AtomicCmd, AtomicSyncCmd, AtomicReadPair,
        CrashCmd, TimerTicks, TimerCmd, FamTestCmd, NetTestCmd, NetRecvLog,
        RelCount, RelInc, RelTick,
    ],
    export_dynamic = [AtomicItem, FamEntry, FamLogEntry],
    needs = [
        opt_call(AtomicPing),
        opt_call(AtomicSlow),
        opt_call(CrashOut),
        opt_call(CrashRecordPut),
        opt_call(NetSend),
        opt_sub(NetRecv),
    ],
)]
fn entry(s: &mut Setup) {
    let atomic_st = s.state_with((), AtomicState::default());
    let atomic_fam = s.family_slot::<AtomicItem>(());
    let atomic_notify = s.event::<AtomicNotify>(());
    let atomic_cmd = s.message::<AtomicCmd>(());
    let atomic_sync_cmd = s.message::<AtomicSyncCmd>(());
    let atomic_read = s.message::<AtomicReadPair>(());
    let ext_ping = s.import_message::<AtomicPing>(());
    let ext_slow = s.import_message::<AtomicSlow>(());

    s.group(atomic_st)
        .on_with(
            atomic_cmd,
            on_atomic_cmd,
            (atomic_fam, atomic_notify, ext_ping, ext_slow),
        )
        .on_with(
            atomic_sync_cmd,
            on_atomic_sync_cmd,
            (atomic_fam, atomic_notify, ext_ping),
        )
        .finish();
    s.actor(
        on_atomic_read_pair,
        (atomic_read, atomic_st.read_only(), atomic_fam.read_only()),
    );

    let crash_cmd = s.message::<CrashCmd>(());
    let crash_out = s.import_message::<CrashOut>(());
    let record_put = s.import_message::<CrashRecordPut>(());
    s.actor(on_crash_cmd, (crash_cmd, crash_out, record_put));

    let ticks = s.state_with((), TimerTicks::default());
    let timer_bump = s.private_message::<TimerBump>(());
    let timer_cmd = s.message::<TimerCmd>(());
    s.group(ticks).on(timer_bump, on_timer_bump).finish();
    s.actor(on_timer_cmd, (timer_cmd, timer_bump));

    let fam_entry = s.family_slot::<FamEntry>(());
    let fam_log = s.log::<FamLogEntry>();
    let fam_cmd = s.message::<FamTestCmd>(());
    s.actor(
        on_fam_test_cmd,
        (
            fam_cmd,
            FamLogBundleWiring {
                fam: fam_entry,
                log: fam_log,
                fam_r: fam_entry.read_only(),
                log_r: fam_log.read_only(),
            },
        ),
    );

    let net_cmd = s.message::<NetTestCmd>(());
    let net_send = s.import_message::<NetSend>(());
    let net_recv = s.import_event::<NetRecv>(());
    let net_log = s.state_with((), NetRecvLog::default());
    s.actor(on_net_test_cmd, (net_cmd, net_send));
    s.actor_to(on_net_recv, (net_recv, local_default::<NetRecvLog>()), net_log);

    let rel_count = s.state_with((), RelCount(0));
    let rel_inc = s.message::<RelInc>(());
    let rel_tick = s.event::<RelTick>(());
    s.group(rel_count).on_with(rel_inc, on_rel_inc, (rel_tick,)).finish();
}
