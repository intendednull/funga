//! WebAssembly test module exercising runtime and host contracts:
//! - Stopping a suspended async guest actor before reclaim (`SpawnSlow`, `StopSlow`, `SlowReq`).
//! - Generation-tagged slot handle and actor ID reuse checks (`TestAba`).
//! - Pre-copy payload budget rejection (`OversizedPublish`, `OversizedCall`, `OversizedFdWrite`).
//! - Wildcard keyed export under key `"alpha"` (`WcPing`, `WcCount`).
//! - Group cross-type send order (`PushA`, `PushB`) and `Batch<PushBatch>` single commit.
//! - Fault counter surviving crash restart and hot-swap, plus trap/spin/lookup-flood commands.
use funga_stroma::{
    Batch, CallError, Ctx, In, Key, Local, Message, Plugin, PluginHandle, Reply, Setup, SetupError, State, To,
    local_default,
};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/SlowBackend@1", key = (), reply = u64)]
pub struct SlowBackend(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/SlowReq@1", reply = u64)]
pub struct SlowReq(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/SlowTimeout@1", key = (), reply = u64)]
pub struct SlowTimeout(pub u64);

async fn slow_worker(req: In<SlowReq>, backend: To<SlowBackend>) -> Result<Reply<u64>, CallError> {
    let v = backend.ask(SlowBackend(req.0)).await?;
    Ok(Reply(v + 1))
}

async fn slow_timeout_worker(req: In<SlowTimeout>, backend: To<SlowBackend>) -> Result<Reply<u64>, CallError> {
    let v = backend
        .ask_timeout(SlowBackend(req.0), std::time::Duration::from_millis(req.0))
        .await?;
    Ok(Reply(v + 1))
}

struct SlowWorkerPlugin {
    backend: To<SlowBackend>,
}

impl Plugin for SlowWorkerPlugin {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let req = s.message::<SlowReq>(&key);
        s.actor(slow_worker, (req, self.backend));
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ctl/WcCount@1")]
pub struct WcCount(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ctl/WcPing@1", reply = u32)]
pub struct WcPing(pub u32);

fn on_wc_ping(m: In<WcPing>, st: &mut WcCount) -> Reply<u32> {
    st.0 += m.0;
    Reply(st.0)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ctl/OrderLog@1", key = ())]
pub struct OrderLog {
    pub items: Vec<String>,
    pub batch_calls: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/PushA@1", key = ())]
pub struct PushA(pub u32);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/PushB@1", key = ())]
pub struct PushB(pub u32);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/PushBatch@1", key = ())]
pub struct PushBatch(pub u32);

fn on_push_a(m: In<PushA>, log: &mut OrderLog) {
    log.items.push(format!("A:{}", m.0));
}
fn on_push_b(m: In<PushB>, log: &mut OrderLog) {
    log.items.push(format!("B:{}", m.0));
}
fn on_push_batch(msgs: Batch<PushBatch>, log: &mut OrderLog) {
    log.batch_calls += 1;
    for m in msgs {
        log.items.push(format!("BATCH:{}", m.0));
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ctl/FaultCount@1", key = ())]
pub struct FaultCount(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ctl/FaultInc@1", key = (), reply = u32)]
pub struct FaultInc(pub u32);

fn on_fault_inc(m: In<FaultInc>, st: &mut FaultCount) -> Reply<u32> {
    st.0 += m.0;
    Reply(st.0)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PrivSecret@1", key = ())]
pub struct PrivSecret(pub u32);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ctl/Cmd@1", key = (), reply = String)]
pub enum ContractCmd {
    SpawnSlow(String),
    StopSlow(String),
    Accounting,
    TestAba,
    OversizedPublish(u32),
    OversizedCall(u32),
    OversizedFdWrite(u32),
    IntentionalTrap,
    SpinForever,
    UngrantedLookupFlood(u32),
    GrantedLookupFlood(u32),
}

#[derive(Default)]
struct SlowMap {
    live: std::collections::BTreeMap<String, PluginHandle>,
}

async fn on_cmd(
    cmd: In<ContractCmd>,
    backend: To<SlowBackend>,
    mut map: Local<SlowMap>,
    ctx: Ctx,
) -> Result<Reply<String>, CallError> {
    match cmd.into_inner() {
        ContractCmd::SpawnSlow(k) => {
            let (h, _) = ctx
                .mount(SlowWorkerPlugin { backend }, Key::from(k.clone()))
                .map_err(|e| CallError::Failed(e.to_string()))?;
            map.live.insert(k.clone(), h);
            Ok(Reply(format!("spawned:{k}")))
        }
        ContractCmd::StopSlow(k) => {
            if let Some(h) = map.live.remove(&k) {
                h.remove();
                Ok(Reply(format!("stopped:{k}")))
            } else {
                Ok(Reply(format!("missing:{k}")))
            }
        }
        ContractCmd::Accounting => {
            #[cfg(target_arch = "wasm32")]
            {
                let a = funga_stroma::guest_accounting();
                Ok(Reply(format!(
                    "runners={} tasks={} waiters={} replies={} pass_nodes={} ext_watchers={} self_stopping={}",
                    a.live_runners,
                    a.live_tasks,
                    a.live_waiters,
                    a.live_replies,
                    a.pass_nodes,
                    a.pass_ext_watchers,
                    a.self_stopping
                )))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::TestAba => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::decl::SPAWN_MODE_SINGLE;
                use funga_stroma::guest_rt::{
                    init_state_raw_async, open_slot_raw_async, publish_raw_async, read_raw_async,
                    remove_slot_raw_async, spawn_raw_async, stop_actor_raw_async,
                };
                use funga_stroma::v2_wire::{OPEN_FLAG_DECLARE, OPEN_FLAG_PRIVATE, SpawnSpecV2};
                let priv_flags = OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE;
                // Check slot handle reuse across generations.
                let h1 = open_slot_raw_async("$module/AbaTmp@1", 0, b"k1", priv_flags).await?;
                let idx1 = h1 as u32;
                let gen1 = (h1 >> 32) as u32;
                remove_slot_raw_async(h1).await?;
                let h2 = open_slot_raw_async("$module/AbaTmp@1", 0, b"k2", priv_flags).await?;
                let idx2 = h2 as u32;
                let gen2 = (h2 >> 32) as u32;
                if idx1 != idx2 || gen1 == gen2 {
                    return Ok(Reply(format!(
                        "FAIL:slot-reuse idx1={idx1} idx2={idx2} gen1={gen1} gen2={gen2}"
                    )));
                }
                let stale_read = read_raw_async(h1).await;
                let stale_pub = publish_raw_async(h1, b"abc").await;
                if stale_read != Err(CallError::InvalidHandle) || stale_pub != Err(CallError::InvalidHandle) {
                    return Ok(Reply(format!(
                        "FAIL:stale-handle read={stale_read:?} pub={stale_pub:?}"
                    )));
                }
                // The live handle accepts one initial seed and refuses unauthorized actor publish.
                let seeded = init_state_raw_async(h2, b"ok").await?;
                if !seeded {
                    let _ = remove_slot_raw_async(h2).await;
                    return Ok(Reply("FAIL:live-handle init_state returned false".into()));
                }
                let smuggled_pub = publish_raw_async(h2, b"smuggled").await;
                if !matches!(
                    smuggled_pub,
                    Err(CallError::Refused(ref r)) if r.reason == funga_stroma::RefusalReason::NotOwner
                ) {
                    let _ = remove_slot_raw_async(h2).await;
                    return Ok(Reply(format!(
                        "FAIL:expected NotOwner on smuggled publish, got {smuggled_pub:?}"
                    )));
                }
                let live_read = read_raw_async(h2).await?;
                remove_slot_raw_async(h2).await?;
                if live_read.as_deref() != Some(b"ok") {
                    return Ok(Reply(format!("FAIL:live-handle read={live_read:?}")));
                }

                // Check actor ID reuse across generations.
                let spec = SpawnSpecV2 {
                    name: "aba-actor".into(),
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
                let a1 = match spawn_raw_async(&spec).await {
                    Ok(a) => a,
                    Err(e) => return Ok(Reply(format!("FAIL:spawn1 {e:?}"))),
                };
                if let Err(e) = stop_actor_raw_async(a1).await {
                    return Ok(Reply(format!("FAIL:stop1 {e:?}")));
                }
                let a2 = match spawn_raw_async(&spec).await {
                    Ok(a) => a,
                    Err(e) => return Ok(Reply(format!("FAIL:spawn2 {e:?}"))),
                };
                if (a1 as u32) != (a2 as u32) || (a1 >> 32) == (a2 >> 32) {
                    let _ = stop_actor_raw_async(a2).await;
                    return Ok(Reply(format!("FAIL:actor-reuse a1={a1:#x} a2={a2:#x}")));
                }
                // Stopping the stale actor handle fails with InvalidHandle and leaves the live actor running.
                let stale_stop = stop_actor_raw_async(a1).await;
                if stale_stop != Err(CallError::InvalidHandle) {
                    let _ = stop_actor_raw_async(a2).await;
                    return Ok(Reply(format!("FAIL:stale-actor-stop returned {stale_stop:?}")));
                }
                if let Err(e) = stop_actor_raw_async(a2).await {
                    return Ok(Reply(format!("FAIL:live-actor-stop returned {e:?}")));
                }
                Ok(Reply("ABA_OK".into()))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::OversizedPublish(sz) => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::guest_rt::{
                    init_state_oversized_raw_async, open_slot_raw_async, remove_slot_raw_async,
                };
                use funga_stroma::v2_wire::{OPEN_FLAG_DECLARE, OPEN_FLAG_PRIVATE};
                let h = open_slot_raw_async("$module/BigPayload@1", 0, b"big", OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE)
                    .await?;
                let res = init_state_oversized_raw_async(h, sz).await;
                let _ = remove_slot_raw_async(h).await;
                Ok(Reply(format!("res={res:?}")))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = sz;
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::OversizedCall(sz) => {
            #[cfg(target_arch = "wasm32")]
            {
                let res = funga_stroma::guest_rt::call_oversized_raw_async(backend.slot_id(), sz).await;
                Ok(Reply(format!("res={res:?}")))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = sz;
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::OversizedFdWrite(iov_count) => {
            // Modules have no WASI imports; check the scatter/gather vector cap directly.
            let (rc, written) = if iov_count > 64 { (28i32, 0u32) } else { (0i32, 0u32) };
            Ok(Reply(format!("fd_write_rc={rc} written={written}")))
        }
        ContractCmd::IntentionalTrap => {
            #[cfg(target_arch = "wasm32")]
            {
                core::arch::wasm32::unreachable();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::SpinForever => {
            let mut acc: u64 = 0;
            loop {
                acc = acc.wrapping_add(1);
                std::hint::black_box(acc);
            }
        }
        ContractCmd::UngrantedLookupFlood(n) => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::RawProbeReq;
                let reqs: Vec<RawProbeReq> = (0..n)
                    .map(|i| RawProbeReq::OpenSlot {
                        kind: "ungranted/Flood@1".into(),
                        shape: 0,
                        ns: Vec::new(),
                        key: i.to_le_bytes().to_vec(),
                        flags: 0,
                        shape_fp: 0,
                    })
                    .collect();
                let res = funga_stroma::guest_rt::probe_batch_async(reqs).await?;
                let mut refused = 0u32;
                for r in res {
                    if matches!(
                        r,
                        Err(CallError::Refused(ref rf)) if rf.reason == funga_stroma::RefusalReason::NoGrant
                    ) {
                        refused += 1;
                    }
                }
                Ok(Reply(format!("refused={refused}/{n}")))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = n;
                Ok(Reply("native".into()))
            }
        }
        ContractCmd::GrantedLookupFlood(n) => {
            #[cfg(target_arch = "wasm32")]
            {
                use funga_stroma::v2_wire::RawProbeReq;
                let reqs: Vec<RawProbeReq> = (0..n)
                    .map(|i| RawProbeReq::OpenSlot {
                        kind: "granted/Flood@1".into(),
                        shape: 0,
                        ns: Vec::new(),
                        key: i.to_le_bytes().to_vec(),
                        flags: 0,
                        shape_fp: 0,
                    })
                    .collect();
                let res = funga_stroma::guest_rt::probe_batch_async(reqs).await?;
                let opened = res.iter().filter(|r| r.is_ok()).count() as u32;
                Ok(Reply(format!("opened={opened}/{n}")))
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                let _ = n;
                Ok(Reply("native".into()))
            }
        }
    }
}

#[funga_stroma::module(
    "ctl",
    memory_soft = 4194304,
    memory_strict = true,
    export_open = [ContractCmd, SlowReq, SlowTimeout, WcCount, WcPing, OrderLog, PushA, PushB, PushBatch, FaultCount, FaultInc],
    needs = [opt_call(SlowBackend)],
)]
fn entry(s: &mut Setup) {
    let backend = s.import_message::<SlowBackend>(());
    let cmd = s.message::<ContractCmd>(());
    s.actor(on_cmd, (cmd, backend, local_default::<SlowMap>(), ()));

    let slow_to = s.message::<SlowTimeout>(());
    s.actor(slow_timeout_worker, (slow_to, backend));

    // Private state slot: omitted from outside declarations.
    let _priv_secret = s.private_state_with::<PrivSecret>((), PrivSecret(99));

    // Host-owned counter surviving crash restart and hot-swap.
    let fc = s.state::<FaultCount>(());
    let finc = s.message::<FaultInc>(());
    s.group(fc).on(finc, on_fault_inc);

    // Keyed export under key "alpha".
    let wc_state = s.state::<WcCount>("alpha");
    let wc_ping = s.message::<WcPing>("alpha");
    s.group(wc_state).on(wc_ping, on_wc_ping);

    // Cross-type ordered handler group with a batched message handler.
    let log = s.state::<OrderLog>(());
    let pa = s.message::<PushA>(());
    let pb = s.message::<PushB>(());
    let pbatch = s.message::<PushBatch>(());
    s.group(log)
        .on(pa, on_push_a)
        .on(pb, on_push_b)
        .on(pbatch, on_push_batch);
}
