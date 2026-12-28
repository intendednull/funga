//! WebAssembly service module exercising:
//! - Handler groups reacting to external state (`OptWatch<ExtCfg>`) alongside events (`ExtEv`)
//!   and async requests (`SvcGroupCall`) in one serialized order.
//! - Host-authenticated `Ctx::sender_module_name()` and `Ctx::try_sender_module_name()` across
//!   sync, async, group, batch, and keyed handlers.
use funga_stroma::{Batch, CallError, Ctx, In, Local, Message, OptWatch, Reply, Setup, SetupError, To};
use std::time::Duration;
use test_group_types::{
    BatchObs, ExtCfg, ExtEv, KeyedWho, SvcBatchItem, SvcGroupCall, SvcGroupReply, SvcState, SvcWhoAsync, SvcWhoSync,
    WhoReply,
};

#[derive(Debug, Clone, Copy, Message)]
#[message(name = "DelayReq@1", key = (), reply = ())]
struct DelayReq(u64);

#[derive(Default)]
struct SvcLoc {
    hits: u64,
}

async fn on_delay(m: In<DelayReq>) -> Result<Reply<()>, CallError> {
    if m.0 > 0 {
        funga_stroma::sleep(Duration::from_millis(m.0)).await?;
    }
    Ok(Reply(()))
}

fn on_cfg_watch(w: OptWatch<ExtCfg>, st: &mut SvcState, mut loc: Local<SvcLoc>, ctx: Ctx) {
    let Some(w) = w.value() else {
        return;
    };
    loc.hits = loc.hits.saturating_add(1);
    st.last_cfg = w.0;
    st.cfg_runs = st.cfg_runs.saturating_add(1);
    st.local_hits = loc.hits;
    // State triggers have no request caller, so `sender_module_name()` must be `None`.
    let tag = match ctx.sender_module_name() {
        Some(s) => format!("cfg:{}:bad-sender:{s}", w.0),
        None => format!("cfg:{}", w.0),
    };
    st.log.push(tag);
}

fn on_ext_ev(ev: In<ExtEv>, st: &mut SvcState, mut loc: Local<SvcLoc>) {
    loc.hits = loc.hits.saturating_add(1);
    st.local_hits = loc.hits;
    st.log.push(format!("ev:{}", ev.0));
}

async fn on_grp_call(
    req: In<SvcGroupCall>,
    st: &mut SvcState,
    mut loc: Local<SvcLoc>,
    delay: To<DelayReq>,
    ctx: Ctx,
) -> Result<Reply<SvcGroupReply>, CallError> {
    let before = ctx.sender_module_name();
    let req = req.into_inner();
    if req.sleep_ms > 0 {
        // Call a standalone delay actor instead of awaiting a timer directly inside a group handler.
        delay.ask(DelayReq(req.sleep_ms)).await?;
    }
    let after = ctx.sender_module_name();
    let try_after = ctx.try_sender_module_name();
    loc.hits = loc.hits.saturating_add(1);
    st.local_hits = loc.hits;
    st.log
        .push(format!("grp:{}:{}", req.label, after.as_deref().unwrap_or("<native>")));
    Ok(Reply(SvcGroupReply {
        sender_before: before,
        sender_after: after,
        try_sender_after: try_after,
        last_cfg: st.last_cfg,
        cfg_runs: st.cfg_runs,
        local_hits: loc.hits,
    }))
}

fn on_svc_batch(
    batch: Batch<SvcBatchItem>,
    st: &mut SvcState,
    mut loc: Local<SvcLoc>,
    ctx: Ctx,
) -> Result<(), CallError> {
    let mut labels = Vec::with_capacity(batch.len());
    let mut fail_on_err = false;
    for item in batch {
        labels.push(item.label);
        fail_on_err |= item.fail_on_err;
    }
    let sender = ctx.sender_module_name();
    let try_sender = ctx.try_sender_module_name();
    if fail_on_err {
        try_sender.map_err(CallError::Failed)?;
        return Ok(());
    }
    loc.hits = loc.hits.saturating_add(1);
    st.local_hits = loc.hits;
    st.batch_obs.push(BatchObs {
        labels,
        sender,
        try_sender,
    });
    Ok(())
}

fn on_who_sync(_req: In<SvcWhoSync>, ctx: Ctx) -> Reply<WhoReply> {
    let who = ctx.sender_module_name();
    let try_who = ctx.try_sender_module_name();
    Reply(WhoReply {
        before_await: who.clone(),
        after_await: who,
        try_after: try_who,
        self_name: funga_stroma::module_name(),
    })
}

async fn on_who_async(req: In<SvcWhoAsync>, ctx: Ctx) -> Result<Reply<WhoReply>, CallError> {
    let before = ctx.sender_module_name();
    if req.sleep_ms > 0 {
        funga_stroma::sleep(Duration::from_millis(req.sleep_ms)).await?;
    }
    let after = ctx.sender_module_name();
    let try_after = ctx.try_sender_module_name();
    Ok(Reply(WhoReply {
        before_await: before,
        after_await: after,
        try_after,
        self_name: funga_stroma::module_name(),
    }))
}

fn on_keyed_who(_req: In<KeyedWho>, ctx: Ctx) -> Reply<Option<String>> {
    Reply(ctx.sender_module_name())
}

#[funga_stroma::module(
    name = "group-service",
    memory_soft = 16_777_216,
    memory_strict = false,
    opt_clock,
    exports = [SvcState, SvcGroupCall, SvcBatchItem, SvcWhoSync, SvcWhoAsync],
    export_dynamic = [KeyedWho],
    needs = [opt_read(ExtCfg), opt_sub(ExtEv)],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let delay = s.private_message::<DelayReq>(());
    s.actor(on_delay, delay);

    let st = s.state::<SvcState>(());
    let grp_call = s.message::<SvcGroupCall>(());
    let batch_item = s.message::<SvcBatchItem>(());
    let ext_cfg = s.import_state::<ExtCfg>(());
    let ext_ev = s.import_event::<ExtEv>(());
    s.group(st)
        .local_default::<SvcLoc>()
        .on_opt_state(ext_cfg, on_cfg_watch)
        .on(ext_ev, on_ext_ev)
        .on_with(grp_call, on_grp_call, delay)
        .on(batch_item, on_svc_batch);

    let who_sync = s.message::<SvcWhoSync>(());
    let who_async = s.message::<SvcWhoAsync>(());
    let keyed_who = s.message::<KeyedWho>("room-1");
    s.actor(on_who_sync, who_sync);
    s.actor(on_who_async, who_async);
    s.actor(on_keyed_who, keyed_who);
    Ok(())
}
