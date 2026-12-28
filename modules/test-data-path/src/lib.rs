//! Test module covering bounded family reads, monotonic vs wall time, mixed event+message
//! handler groups, memory growth reporting, shape-fingerprint exports, saturated worker spin,
//! `was_restarted` + two-restart crash sweeps, and group-scoped `Local`.
use funga_stroma::{CallError, Ctx, Emit, FamilyRead, In, Local, Read, Reply, Setup, SetupError, To, local_default};
use std::time::Duration;
use test_data_types::{
    BootInfo, DataRow, FamCmd, FamReply, GroupMixEv, GroupMixLog, GroupMixMsg, HydrateCmd, HydrateEv, HydrateState,
    HydrationPlugin, MemCmd, MixedGroupPlugin, PingCmd, ReadHydratedCmd, RestartQuery, ShapeGoodMsg, ShapeGoodState,
    SpinCmd, SweepCmd, SweepEv, SweepRecordPut, TimeCmd, TimeReply,
};

async fn handle_fam_cmd(cmd: In<FamCmd>, fam_read: FamilyRead<DataRow>) -> Reply<Result<FamReply, CallError>> {
    match cmd.into_inner() {
        FamCmd::Len => Reply(fam_read.try_len().await.map(|n| FamReply::Len(n as u64))),
        FamCmd::Get(k) => Reply(fam_read.try_get(k).await.map(FamReply::One)),
        FamCmd::RangeAfter { after, limit } => Reply(
            fam_read
                .try_range_after(&after, limit as usize)
                .await
                .map(FamReply::Rows),
        ),
        FamCmd::RangeBefore { before, limit } => Reply(
            fam_read
                .try_range_before(&before, limit as usize)
                .await
                .map(FamReply::Rows),
        ),
        FamCmd::RangeRev { start, end, limit } => Reply(
            fam_read
                .try_range_rev(start..=end, limit as usize)
                .await
                .map(FamReply::Rows),
        ),
        FamCmd::RangeAsc { start, end, limit } => Reply(
            fam_read
                .try_range_limited(start..=end, limit as usize)
                .await
                .map(FamReply::Rows),
        ),
    }
}

async fn handle_time_cmd(cmd: In<TimeCmd>) -> Reply<Result<TimeReply, CallError>> {
    match cmd.into_inner() {
        TimeCmd::ReadBoth => match (funga_stroma::try_now_ns(), funga_stroma::try_wall_now_ns()) {
            (Ok(mono_ns), Ok(wall_ns)) => Reply(Ok(TimeReply { mono_ns, wall_ns })),
            (Err(e), _) | (_, Err(e)) => Reply(Err(e)),
        },
        TimeCmd::SleepMs(ms) => {
            if let Err(e) = funga_stroma::sleep(Duration::from_millis(ms)).await {
                return Reply(Err(e));
            }
            match (funga_stroma::try_now_ns(), funga_stroma::try_wall_now_ns()) {
                (Ok(mono_ns), Ok(wall_ns)) => Reply(Ok(TimeReply { mono_ns, wall_ns })),
                (Err(e), _) | (_, Err(e)) => Reply(Err(e)),
            }
        }
    }
}

#[derive(Default)]
struct MemHolder {
    chunks: Vec<Vec<u8>>,
    total_bytes: u64,
}

fn on_mem_cmd(cmd: In<MemCmd>, mut hold: Local<MemHolder>) -> Reply<u64> {
    match cmd.into_inner() {
        MemCmd::AllocBytes(n) => {
            let mut buf = vec![0xA5u8; n as usize];
            if let Some(first) = buf.first_mut() {
                *first = 0x5A;
            }
            hold.total_bytes = hold.total_bytes.saturating_add(buf.len() as u64);
            hold.chunks.push(buf);
            Reply(hold.total_bytes)
        }
        MemCmd::HoldCount => Reply(hold.chunks.len() as u64),
    }
}

fn on_spin(_: In<SpinCmd>) -> Reply<()> {
    let mut x = 0u64;
    loop {
        x = x.wrapping_add(1);
        std::hint::black_box(x);
    }
}

fn on_ping(m: In<PingCmd>) -> Reply<u64> {
    Reply(m.0.saturating_add(1))
}

fn on_shape_good(m: In<ShapeGoodMsg>) -> Reply<u64> {
    let m = m.into_inner();
    Reply(m.a.saturating_add(m.b.len() as u64))
}

fn handle_restart_query(_q: In<RestartQuery>, boot: Read<BootInfo>, ctx: Ctx) -> Reply<(bool, bool, u32)> {
    let info = boot.get().ok().flatten().unwrap_or_default();
    Reply((info.setup_was_restarted, ctx.was_restarted(), info.boot_count))
}

async fn handle_sweep_cmd(
    cmd: In<SweepCmd>,
    rec_put: To<SweepRecordPut>,
    ev: Emit<SweepEv>,
) -> Reply<Result<u64, CallError>> {
    match cmd.into_inner() {
        SweepCmd::SafeWriteThenEmit { id } => {
            if let Err(e) = rec_put
                .ask(SweepRecordPut {
                    key: format!("sweep/{id}"),
                    val: id.to_le_bytes().to_vec(),
                })
                .await
            {
                return Reply(Err(e));
            }
            if let Err(e) = ev.emit(SweepEv(id)) {
                return Reply(Err(e));
            }
            Reply(Ok(id))
        }
        SweepCmd::BuggyEmitThenWrite { id } => {
            if let Err(e) = rec_put
                .ask(SweepRecordPut {
                    key: format!("sweep/audit/{id}"),
                    val: b"emitted".to_vec(),
                })
                .await
            {
                return Reply(Err(e));
            }
            if let Err(e) = rec_put
                .ask(SweepRecordPut {
                    key: format!("sweep/{id}"),
                    val: id.to_le_bytes().to_vec(),
                })
                .await
            {
                return Reply(Err(e));
            }
            let _ = ev.emit(SweepEv(id));
            Reply(Ok(id))
        }
    }
}

#[funga_stroma::module(
    name = "data-path",
    memory_soft = 67_108_864,
    memory_strict = false,
    opt_clock,
    exports = [
        FamCmd,
        TimeCmd,
        GroupMixMsg,
        GroupMixLog,
        MemCmd,
        SpinCmd,
        PingCmd,
        BootInfo,
        RestartQuery,
        SweepCmd,
        SweepEv,
        HydrateState,
        HydrateCmd,
        ReadHydratedCmd,
    ],
    export_optional = [ShapeGoodMsg, ShapeGoodState],
    needs = [
        opt_read(DataRow),
        opt_call(SweepRecordPut),
        opt_sub(GroupMixEv),
        opt_sub(HydrateEv),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let fam_cmd = s.message::<FamCmd>(());
    let fam_read = s.import_family::<DataRow>();
    s.actor(handle_fam_cmd, (fam_cmd, fam_read));

    let time_cmd = s.message::<TimeCmd>(());
    s.actor(handle_time_cmd, time_cmd);

    let group_ev = s.import_event::<GroupMixEv>(());
    let _ = s.add(MixedGroupPlugin { ev: group_ev }, "mixed")?;

    let mem_cmd = s.message::<MemCmd>(());
    s.actor(on_mem_cmd, (mem_cmd, local_default::<MemHolder>()));

    if let Some(fp_msg) = s.optional_message::<ShapeGoodMsg>(()) {
        s.actor(on_shape_good, fp_msg);
    }
    let _ = s.optional_state_with(
        (),
        ShapeGoodState {
            x: 42,
            y: "good".into(),
        },
    );

    let spin_cmd = s.message::<SpinCmd>(());
    s.actor(on_spin, spin_cmd);
    let ping_cmd = s.message::<PingCmd>(());
    s.actor(on_ping, ping_cmd);

    let was_restarted = s.was_restarted();
    let boot_slot = s.state::<BootInfo>(());
    let prev_boots = boot_slot
        .read_only()
        .get()
        .ok()
        .flatten()
        .map(|b| b.boot_count)
        .unwrap_or(0);
    let _ = boot_slot.publish(BootInfo {
        setup_was_restarted: was_restarted,
        boot_count: prev_boots.saturating_add(1),
    });
    let rq = s.message::<RestartQuery>(());
    s.actor(handle_restart_query, (rq, boot_slot.read_only()));

    let sweep_cmd = s.message::<SweepCmd>(());
    let sweep_put = s.import_message::<SweepRecordPut>(());
    let sweep_ev = s.event::<SweepEv>(());
    s.actor(handle_sweep_cmd, (sweep_cmd, sweep_put, sweep_ev));

    let hyd_ev = s.import_event::<HydrateEv>(());
    let _ = s.add(HydrationPlugin { hydrate_ev: hyd_ev }, "hyd")?;

    Ok(())
}
