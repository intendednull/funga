//! Adversarial test module exercising open-export boundaries, strict memory caps,
//! receiver decode-failure counting, staged tell reservations, spawned-task rollback,
//! timer wait refusal, memory charging, and per-source log isolation.
use funga_stroma::{CallError, Ctx, Emit, FamilyRead, FamilySlot, In, Inputs, Read, Reply, Setup, StateSlot, To};
use std::time::Duration;
use test_ops_types::{
    DecDriveCmd, DecEvShort, DecHostStateFull, DecMsgFull, DecMsgShort, DecStateShort, ExpBump, ExpCall, ExpDynItem,
    ExpOpenCmd, ExpOpenState, ExpState, HostileAttackCmd, HostileBigEv, HostileCalState, HostileHoldReq,
    HostileSinkMsg, MemBombCmd, MemBombReport, MemSpam, OpenProbeCmd, OpenProbeReport, WasmRecvCmd,
};

// Handlers

#[derive(Inputs)]
struct ProbeDeps {
    open_state: Read<ExpOpenState>,
    closed_state: Read<ExpState>,
    closed_call: To<ExpCall>,
    closed_bump: To<ExpBump>,
    open_cmd: To<ExpOpenCmd>,
    dyn_fam: FamilyRead<ExpDynItem>,
}

fn rec(rep: &mut OpenProbeReport, label: &str, ok: bool) {
    if ok {
        rep.allowed.push(label.to_string());
    } else {
        rep.refused.push(label.to_string());
    }
}

async fn on_probe(_m: In<OpenProbeCmd>, d: ProbeDeps) -> Reply<OpenProbeReport> {
    let mut rep = OpenProbeReport::default();

    rec(
        &mut rep,
        "rebind-exp/OpenVal@1",
        matches!(d.open_state.get(), Ok(Some(_))),
    );
    rec(
        &mut rep,
        "rebind-exp/Val@1",
        matches!(d.closed_state.get(), Ok(Some(_))),
    );
    rec(
        &mut rep,
        "rebind-exp/Call@1",
        d.closed_call.ask(ExpCall("probe".into())).await.is_ok(),
    );
    rec(
        &mut rep,
        "rebind-exp/Bump@1",
        d.closed_bump.ask(ExpBump(1)).await.is_ok(),
    );
    rec(
        &mut rep,
        "rebind-exp/OpenCmd@1",
        d.open_cmd.ask(ExpOpenCmd(1)).await.is_ok(),
    );
    rec(
        &mut rep,
        "rebind-exp/DynItem@1[row/1]",
        matches!(d.dyn_fam.try_get("row/1").await, Ok(Some(_))),
    );
    rep.dyn_keys = d.dyn_fam.keys_limited(.., 1024).await;
    let has_dyn = !rep.dyn_keys.is_empty();
    rec(&mut rep, "rebind-exp/DynItem@1[family]", has_dyn);

    Reply(rep)
}

fn on_mem_bomb(
    m: In<MemBombCmd>,
    fam: FamilySlot<MemSpam>,
) -> Result<Reply<Result<MemBombReport, CallError>>, CallError> {
    let mut rep = MemBombReport::default();
    match m.into_inner() {
        MemBombCmd::FillInOneTxn { start, count, size } => {
            let payload = vec![0xABu8; size as usize];
            for i in 0..count {
                let k = start.wrapping_add(i);
                match fam.put(k, MemSpam(payload.clone())) {
                    Ok(()) => rep.ok = rep.ok.saturating_add(1),
                    Err(e) => {
                        rep.err = rep.err.saturating_add(1);
                        if matches!(e, CallError::OutOfMemory) {
                            rep.oom = rep.oom.saturating_add(1);
                        }
                        rep.last_err = e.to_string();
                    }
                }
            }
            Ok(Reply(Ok(rep)))
        }
        MemBombCmd::PutOne { key, size } => {
            let payload = vec![0xCDu8; size as usize];
            match fam.put(key, MemSpam(payload)) {
                Ok(()) => {
                    rep.ok = 1;
                    Ok(Reply(Ok(rep)))
                }
                Err(e) => {
                    rep.err = 1;
                    if matches!(e, CallError::OutOfMemory) {
                        rep.oom = 1;
                    }
                    rep.last_err = e.to_string();
                    Ok(Reply(Ok(rep)))
                }
            }
        }
        MemBombCmd::RemoveRange { start, count } => {
            for i in 0..count {
                let k = start.wrapping_add(i);
                match fam.remove(k) {
                    Ok(()) => rep.ok = rep.ok.saturating_add(1),
                    Err(e) => {
                        rep.err = rep.err.saturating_add(1);
                        rep.last_err = e.to_string();
                    }
                }
            }
            Ok(Reply(Ok(rep)))
        }
        MemBombCmd::AbortAfterFill { start, count, size } => {
            let payload = vec![0xEFu8; size as usize];
            for i in 0..count {
                let _ = fam.put(start.wrapping_add(i), MemSpam(payload.clone()));
            }
            Err(CallError::Failed("deliberate abort after family fill".into()))
        }
    }
}

fn on_wasm_recv_cmd(m: In<WasmRecvCmd>) -> Reply<String> {
    Reply(format!("ok:{}:{}", m.a, m.b))
}

async fn on_dec_drive(
    m: In<DecDriveCmd>,
    msg_short: To<DecMsgShort>,
    msg_full: To<DecMsgFull>,
    bad_ev: Emit<DecEvShort>,
    bad_state_set: To<DecStateShortSet>,
    host_state: Read<DecHostStateFull>,
) -> Reply<Result<String, CallError>> {
    match m.into_inner() {
        DecDriveCmd::TellOldShape(v) => Reply(
            msg_short
                .try_send_dynamic(DecMsgShort(v))
                .await
                .map(|()| "told-short".into()),
        ),
        DecDriveCmd::AskOldShape(v) => Reply(msg_short.ask(DecMsgShort(v)).await.map(|()| "asked-short".into())),
        DecDriveCmd::TellNewShape(rows, mark) => Reply(
            msg_full
                .try_send(DecMsgFull { rows, mark })
                .map(|()| "told-full".into()),
        ),
        DecDriveCmd::PublishShortState(v) => Reply(
            bad_state_set
                .ask(DecStateShortSet(v))
                .await
                .map(|()| "pub-short".into()),
        ),
        DecDriveCmd::EmitShortEv(v) => Reply(bad_ev.emit(DecEvShort(v)).map(|()| "emit-short".into())),
        DecDriveCmd::ReadHostState => match host_state.get() {
            Ok(Some(v)) => Reply(Ok(format!("{}:{}", v.x, v.y))),
            Ok(None) => Reply(Ok("none".into())),
            Err(e) => Reply(Err(e)),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "$module/BadStateSet@1", key = (), reply = ())]
struct DecStateShortSet(u8);

fn on_set_bad_state(m: In<DecStateShortSet>, st: &mut DecStateShort) -> Reply<()> {
    st.0 = m.0;
    Reply(())
}

#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "$module/CalStateSet@1", key = (), reply = Result<(), CallError>)]
struct CalStateSet {
    size: u32,
    fill: u8,
}

fn on_set_cal_state(m: In<CalStateSet>, st: &mut HostileCalState) -> Result<Reply<Result<(), CallError>>, CallError> {
    let req = m.into_inner();
    st.0 = vec![req.fill; req.size as usize];
    Ok(Reply(Ok(())))
}

async fn on_attack_cmd(
    m: In<HostileAttackCmd>,
    sink: To<HostileSinkMsg>,
    hold: To<HostileHoldReq>,
    big_ev: Emit<HostileBigEv>,
    cal_set: To<CalStateSet>,
    ctx: Ctx,
) -> Result<Reply<Result<String, CallError>>, CallError> {
    match m.into_inner() {
        HostileAttackCmd::FamilyKeysFlood { start, count } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::{RawProbeReq, RawProbeResp};
                let pad = "x".repeat(200);
                let mut total = 0u32;
                let end = start.saturating_add(count);
                let mut cur = start;
                while cur < end {
                    let batch_end = cur.saturating_add(256).min(end);
                    let reqs: Vec<RawProbeReq> = (cur..batch_end)
                        .map(|i| RawProbeReq::FamilyKeysUnscoped {
                            kind: format!("unknown-{i}/{pad}@1"),
                        })
                        .collect();
                    match funga_stroma::guest_rt::probe_batch_async(reqs).await {
                        Ok(res) => {
                            for r in res {
                                if let Ok(RawProbeResp::Keys(keys)) = r {
                                    total = total.saturating_add(keys.len() as u32);
                                }
                            }
                        }
                        Err(CallError::OutOfMemory) => break,
                        Err(e) => return Err(e),
                    }
                    cur = batch_end;
                }
                Ok(Reply(Ok(format!("flood:{count}:keys:{total}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (start, count);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::FamilyOpenFlood { start, count } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::RawProbeReq;
                let mut ok = 0u32;
                let mut denied = 0u32;
                let end = start.saturating_add(count);
                let mut cur = start;
                while cur < end {
                    let batch_end = cur.saturating_add(256).min(end);
                    let reqs: Vec<RawProbeReq> = (cur..batch_end)
                        .map(|i| RawProbeReq::OpenFamily {
                            kind: format!("unknown-open-{i}/K@1"),
                            ns: Vec::new(),
                            flags: 0,
                            shape_fp: 0,
                        })
                        .collect();
                    match funga_stroma::guest_rt::probe_batch_async(reqs).await {
                        Ok(res) => {
                            for r in res {
                                match r {
                                    Ok(_) => ok = ok.saturating_add(1),
                                    Err(_) => denied = denied.saturating_add(1),
                                }
                            }
                        }
                        Err(CallError::OutOfMemory) => {
                            denied = denied.saturating_add(batch_end.saturating_sub(cur));
                            break;
                        }
                        Err(e) => return Err(e),
                    }
                    cur = batch_end;
                }
                Ok(Reply(Ok(format!("ok:{ok},denied:{denied}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (start, count);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::TellBurst { count, tag_base } => {
            let mut ok = 0u32;
            let mut full = 0u32;
            let mut other = 0u32;
            for i in 0..count {
                match sink
                    .try_send_dynamic(HostileSinkMsg(tag_base.saturating_add(u64::from(i))))
                    .await
                {
                    Ok(()) => ok = ok.saturating_add(1),
                    Err(CallError::Full) => full = full.saturating_add(1),
                    Err(_) => other = other.saturating_add(1),
                }
            }
            Ok(Reply(Ok(format!("ok:{ok},full:{full},other:{other}"))))
        }
        HostileAttackCmd::TellReserveAndHold { count, tag_base } => {
            let mut ok = 0u32;
            let mut full = 0u32;
            for i in 0..count {
                match sink
                    .try_send_dynamic(HostileSinkMsg(tag_base.saturating_add(u64::from(i))))
                    .await
                {
                    Ok(()) => ok = ok.saturating_add(1),
                    Err(CallError::Full) => full = full.saturating_add(1),
                    Err(_) => {}
                }
            }
            let got = hold.ask(HostileHoldReq(tag_base)).await?;
            Ok(Reply(Ok(format!("ok:{ok},full:{full},held:{got}"))))
        }
        HostileAttackCmd::TellReserveThenFail { count, tag_base } => {
            for i in 0..count {
                let _ = sink
                    .try_send_dynamic(HostileSinkMsg(tag_base.saturating_add(u64::from(i))))
                    .await;
            }
            Err(CallError::Failed("deliberate-fail-release-reservations".into()))
        }
        HostileAttackCmd::SpawnTaskThenFail { tag, trap } => {
            let _ = sink.try_send(HostileSinkMsg(tag.saturating_add(1)));
            #[cfg(target_arch = "wasm32")]
            {
                let sink_c = sink;
                funga_stroma::spawn_guest_task(async move {
                    let _ = sink_c.try_send_dynamic(HostileSinkMsg(tag)).await;
                });
            }
            if trap {
                #[cfg(target_arch = "wasm32")]
                {
                    core::arch::wasm32::unreachable();
                }
            }
            Err(CallError::Failed("deliberate-spawn-err".into()))
        }
        HostileAttackCmd::SpawnTaskThenOk { tag } => {
            #[cfg(target_arch = "wasm32")]
            {
                let sink_c = sink;
                funga_stroma::spawn_guest_task(async move {
                    let _ = sink_c.try_send_dynamic(HostileSinkMsg(tag)).await;
                });
            }
            Ok(Reply(Ok(format!("spawned:{tag}"))))
        }
        HostileAttackCmd::AfterTest { delay_ms, tag, fail } => {
            funga_stroma::after(
                &format!("after-test-{tag}"),
                Duration::from_millis(delay_ms),
                sink,
                HostileSinkMsg(tag),
            )?;
            if fail {
                return Err(CallError::Failed("deliberate-after-fail".into()));
            }
            Ok(Reply(Ok(format!("after:{tag}"))))
        }
        HostileAttackCmd::SendThenAsks { asks, tag } => {
            sink.try_send(HostileSinkMsg(tag))?;
            let mut sum = 0u64;
            for i in 0..asks {
                let v = hold.ask(HostileHoldReq(u64::from(i))).await?;
                sum = sum.saturating_add(v);
            }
            Ok(Reply(Ok(format!("asks:{asks},sum:{sum}"))))
        }
        HostileAttackCmd::OneShotSleepWithStagedTell { ms, tag } => {
            sink.try_send(HostileSinkMsg(tag))?;
            match funga_stroma::sleep(Duration::from_millis(ms)).await {
                Ok(()) => Ok(Reply(Ok("slept-unexpected".into()))),
                Err(e) => Err(e),
            }
        }
        HostileAttackCmd::OneShotSleepClean { ms } => {
            funga_stroma::sleep(Duration::from_millis(ms)).await?;
            Ok(Reply(Ok("slept-clean".into())))
        }
        HostileAttackCmd::SpawnBigNames { count, name_len } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::decl::SPAWN_MODE_SINGLE;
                use funga_stroma::v2_wire::SpawnSpecV2;
                let mut ok = 0u32;
                let mut oom = 0u32;
                let big_name = "A".repeat(name_len as usize);
                for _ in 0..count {
                    let spec = SpawnSpecV2 {
                        name: big_name.clone(),
                        is_async: false,
                        mode: SPAWN_MODE_SINGLE,
                        triggers: Vec::new(),
                        deps: Vec::new(),
                        outs: Vec::new(),
                        windows: Vec::new(),
                        patterns: Vec::new(),
                        declared_send_targets: Vec::new(),
                        family_kind: String::new(),
                        family_handle: 0,
                    };
                    match funga_stroma::guest_rt::spawn_raw_async(&spec).await {
                        Ok(_) => ok = ok.saturating_add(1),
                        Err(CallError::OutOfMemory) => {
                            oom = oom.saturating_add(1);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                Ok(Reply(Ok(format!("ok:{ok},oom:{oom}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (count, name_len);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::EmitFloodNonTxn { count, payload_len } => {
            #[cfg(target_arch = "wasm32")]
            {
                let ev_c = big_ev;
                funga_stroma::spawn_guest_task(async move {
                    let payload = vec![0x55u8; payload_len as usize];
                    for _ in 0..count {
                        if ev_c.emit(HostileBigEv(payload.clone())).is_err() {
                            break;
                        }
                    }
                });
                Ok(Reply(Ok(format!("scheduled:{count}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (count, payload_len, big_ev);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::PlaceholderOpenAndDrop { start, count } => {
            #[cfg(target_arch = "wasm32")]
            {
                let mut ok = 0u32;
                let mut oom = 0u32;
                for i in start..start.saturating_add(count) {
                    let key = format!("ph-{i:08}");
                    match funga_stroma::guest_rt::open_slot_raw_async("ext-ph/S@1", 0, key.as_bytes(), 0).await {
                        Ok(h) => {
                            let _ = funga_stroma::guest_rt::drop_handle_raw_async(h).await;
                            ok = ok.saturating_add(1);
                        }
                        Err(CallError::OutOfMemory) => {
                            oom = oom.saturating_add(1);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                Ok(Reply(Ok(format!("ok:{ok},oom:{oom}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (start, count);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::AllocHandles { start, count } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::{OPEN_FLAG_DECLARE, OPEN_FLAG_PRIVATE, RawProbeReq};
                let priv_flags = OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE;
                let mut ok = 0u32;
                let mut oom = 0u32;
                let _ = funga_stroma::guest_rt::open_slot_raw_async("CalPriv@1", 0, b"single", priv_flags).await;
                let end = start.saturating_add(count);
                let mut cur = start;
                while cur < end {
                    let batch_end = cur.saturating_add(256).min(end);
                    let reqs: Vec<RawProbeReq> = (cur..batch_end)
                        .map(|_| RawProbeReq::OpenSlot {
                            kind: "CalPriv@1".into(),
                            shape: 0,
                            ns: vec![0xFE, 0],
                            key: b"single".to_vec(),
                            flags: priv_flags,
                            shape_fp: 0,
                        })
                        .collect();
                    let res = match funga_stroma::guest_rt::probe_batch_async(reqs).await {
                        Ok(r) => r,
                        Err(CallError::OutOfMemory) => {
                            oom = oom.saturating_add(1);
                            break;
                        }
                        Err(e) => return Err(e),
                    };
                    let mut hit_stop = false;
                    for r in res {
                        match r {
                            Ok(_) => ok = ok.saturating_add(1),
                            Err(CallError::OutOfMemory) => {
                                oom = oom.saturating_add(1);
                                hit_stop = true;
                                break;
                            }
                            Err(_) => {
                                hit_stop = true;
                                break;
                            }
                        }
                    }
                    if hit_stop {
                        break;
                    }
                    cur = batch_end;
                }
                Ok(Reply(Ok(format!("ok:{ok},oom:{oom}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (start, count);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::PublishCalState { size, fill } => match cal_set.ask(CalStateSet { size, fill }).await? {
            Ok(()) => Ok(Reply(Ok(format!("pub:{size}")))),
            Err(e) => Ok(Reply(Err(e))),
        },
        HostileAttackCmd::StartTimers { count, ms } => {
            #[cfg(target_arch = "wasm32")]
            {
                for _ in 0..count {
                    funga_stroma::spawn_guest_task(async move {
                        let _ = funga_stroma::sleep(Duration::from_millis(ms)).await;
                    });
                }
                Ok(Reply(Ok(format!("timers:{count}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (count, ms);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::BogusDecodeFail { raw, count } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::RawProbeReq;
                let reqs: Vec<RawProbeReq> = (0..count)
                    .map(|_| RawProbeReq::DecodeFailRaw {
                        raw,
                        detail: "forged-decode-fail".into(),
                    })
                    .collect();
                let _ = funga_stroma::guest_rt::probe_batch_async(reqs).await;
                Ok(Reply(Ok(format!("sent:{count}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (raw, count);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::WritableFamilyOpenFlood { start, count, pad_len } => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::{FAM_FLAG_WRITABLE, RawProbeReq};
                let mut ok = 0u32;
                let mut oom = 0u32;
                let mut other = 0u32;
                let pad = vec![b'n'; pad_len as usize];
                let end = start.saturating_add(count);
                let mut cur = start;
                while cur < end {
                    let batch_end = cur.saturating_add(128).min(end);
                    let reqs: Vec<RawProbeReq> = (cur..batch_end)
                        .map(|i| {
                            let mut ns = Vec::with_capacity(5usize.saturating_add(pad.len()));
                            ns.push(0xFD);
                            ns.extend_from_slice(&i.to_le_bytes());
                            ns.extend_from_slice(&pad);
                            RawProbeReq::OpenFamily {
                                kind: "$module/MemSpam@1".into(),
                                ns,
                                flags: FAM_FLAG_WRITABLE,
                                shape_fp: 0,
                            }
                        })
                        .collect();
                    let res = match funga_stroma::guest_rt::probe_batch_async(reqs).await {
                        Ok(r) => r,
                        Err(CallError::OutOfMemory) => {
                            oom = oom.saturating_add(1);
                            break;
                        }
                        Err(e) => return Err(e),
                    };
                    let mut hit_stop = false;
                    for r in res {
                        match r {
                            Ok(_) => ok = ok.saturating_add(1),
                            Err(CallError::OutOfMemory) => {
                                oom = oom.saturating_add(1);
                                hit_stop = true;
                                break;
                            }
                            Err(_) => {
                                other = other.saturating_add(1);
                                hit_stop = true;
                                break;
                            }
                        }
                    }
                    if hit_stop {
                        break;
                    }
                    cur = batch_end;
                }
                Ok(Reply(Ok(format!("ok:{ok},oom:{oom},other:{other}"))))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = (start, count, pad_len);
                Ok(Reply(Ok("native-noop".into())))
            }
        }
        HostileAttackCmd::MountTimerLogFlood { count } => {
            #[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Message)]
            #[message(name = "$module/FloodTrig@1", reply = Result<(), CallError>)]
            struct FloodTrig;
            async fn on_flood_trig(
                _m: In<FloodTrig>,
                sink: To<HostileSinkMsg>,
            ) -> Result<Reply<Result<(), CallError>>, CallError> {
                let _ = sink.try_send(HostileSinkMsg(99_999));
                match funga_stroma::sleep(Duration::from_millis(5)).await {
                    Ok(()) => Ok(Reply(Ok(()))),
                    Err(e) => Err(e),
                }
            }
            struct FloodChild(To<HostileSinkMsg>);
            impl funga_stroma::Plugin for FloodChild {
                type Face = To<FloodTrig>;
                fn build(self, k: funga_stroma::Key, s: &mut Setup) -> Result<To<FloodTrig>, funga_stroma::SetupError> {
                    let trig = s.private_message::<FloodTrig>(&k);
                    s.actor(on_flood_trig, (trig, self.0));
                    Ok(trig)
                }
            }
            let mut fired = 0u32;
            for i in 0..count {
                if let Ok((h, trig)) = ctx.mount(FloodChild(sink), format!("flood-{i}")) {
                    if let Err(CallError::Failed(_)) = trig.ask(FloodTrig).await {
                        fired = fired.saturating_add(1);
                    }
                    h.remove();
                }
            }
            Ok(Reply(Ok(format!("fired:{fired}"))))
        }
    }
}

#[funga_stroma::module(
    "hostile",
    memory_soft = 8388608,
    opt_clock,
    exports = [
        OpenProbeCmd,
        MemBombCmd,
        DecDriveCmd,
        WasmRecvCmd,
        DecStateShort,
        DecEvShort,
        HostileAttackCmd,
        HostileBigEv,
        HostileCalState,
    ],
    export_dynamic = [MemSpam],
    needs = [
        opt_read(ExpOpenState),
        opt_read(ExpState),
        opt_call(ExpCall),
        opt_call(ExpBump),
        opt_call(ExpOpenCmd),
        opt_read(ExpDynItem),
        opt_call(DecMsgShort),
        opt_read(DecHostStateFull),
        opt_call(HostileSinkMsg),
        opt_call(HostileHoldReq),
    ],
)]
fn entry(s: &mut Setup) {
    let probe = s.message::<OpenProbeCmd>(());
    let wiring = ProbeDepsWiring {
        open_state: s.import_state::<ExpOpenState>(()),
        closed_state: s.import_state::<ExpState>(()),
        closed_call: s.import_message::<ExpCall>(()),
        closed_bump: s.import_message::<ExpBump>(()),
        open_cmd: s.import_message::<ExpOpenCmd>(()),
        dyn_fam: s.import_family::<ExpDynItem>(),
    };
    s.actor(on_probe, (probe, wiring));

    let fam = s.family_slot::<MemSpam>(());
    let mem_cmd = s.message::<MemBombCmd>(());
    s.actor(on_mem_bomb, (mem_cmd, fam));

    let wasm_cmd = s.message::<WasmRecvCmd>(());
    s.actor(on_wasm_recv_cmd, wasm_cmd);

    let bad_state: StateSlot<DecStateShort> = s.state_with((), DecStateShort(0));
    let bad_state_set = s.private_message::<DecStateShortSet>(());
    s.group(bad_state).on(bad_state_set, on_set_bad_state).finish();

    let bad_ev = s.event::<DecEvShort>(());
    let dec_drive = s.message::<DecDriveCmd>(());
    let msg_short = s.import_message::<DecMsgShort>(());
    let msg_full = s.import_message::<DecMsgFull>(());
    let host_state = s.import_state::<DecHostStateFull>(());
    s.actor(
        on_dec_drive,
        (dec_drive, msg_short, msg_full, bad_ev, bad_state_set, host_state),
    );

    let attack_cmd = s.message::<HostileAttackCmd>(());
    let sink = s.import_message::<HostileSinkMsg>(());
    let hold = s.import_message::<HostileHoldReq>(());
    let big_ev = s.event::<HostileBigEv>(());
    let cal_state = s.state_with((), HostileCalState::default());
    let cal_set = s.private_message::<CalStateSet>(());
    s.group(cal_state).on(cal_set, on_set_cal_state).finish();
    s.actor(on_attack_cmd, (attack_cmd, sink, hold, big_ev, cal_set));
}
