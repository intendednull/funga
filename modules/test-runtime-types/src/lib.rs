//! Shared wire types and wiring for the runtime test modules (`test-runtime-v1`, `test-runtime-v2`,
//! and `test-family-isolation`) and host-side module tests.
use funga_stroma::{
    CallError, Config, Face, FamilyRead, FamilySlot, In, Local, Message, Out, Read, Reply, Setup, State, StateSlot, To,
    Watch, WatchFamily, local_default, local_with,
};
use std::time::Duration;

// Exported and private state, derived state, and RPCs

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/PubState@1", key = ())]
pub struct PubState {
    pub val: u32,
    pub tag: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/PrivState@1", key = ())]
pub struct PrivState(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/Derived@1", key = ())]
pub struct DerivedState {
    pub computed: u32,
    pub runs: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/Echo@1", key = (), reply = u32)]
pub struct EchoReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/Slow@1", key = (), reply = u64)]
pub struct SlowReq(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/Trap@1", key = (), reply = ())]
pub struct TrapReq;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/Spin@1", key = (), reply = ())]
pub struct SpinReq;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/EqSet@1", key = (), reply = u32)]
pub struct EqSetReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/PubInc@1", key = (), reply = u32)]
pub struct PubIncReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PrivInc@1", key = (), reply = u32)]
pub struct PrivIncReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/BumpBoth@1", key = (), reply = (u32, u32))]
pub struct BumpBothReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/ReadBoth@1", key = (), reply = (u32, u32))]
pub struct ReadBothReq;

// Family as handler input, read-only FamilyRead on Face, and WatchFamily

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/Item@1", key = String)]
pub struct Item(pub String);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/FamSummary@1", key = ())]
pub struct FamSummary {
    pub count: u32,
    pub watch_runs: u32,
    pub joined: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rt-test/FamCmd@1", key = (), reply = Result<String, CallError>)]
pub enum FamCmd {
    Put(String, String),
    Remove(String),
    List,
}

/// Commands handled by `test-family-isolation` to verify cross-module state and family isolation.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "family-iso/Go@1", key = (), reply = String)]
pub enum IsolationCmd {
    /// Raw unscoped writable family open and put on another owner's slot.
    Overwrite { kind: String, bytes: Vec<u8> },
    /// Raw managed writable family open and put on a foreign kind.
    OverwriteManaged {
        kind: String,
        scope: Vec<u8>,
        key: Vec<u8>,
        bytes: Vec<u8>,
    },
    /// Raw unscoped writable family open and remove on a foreign kind.
    Remove { kind: String },
    /// Raw managed writable family open and remove on a foreign kind.
    RemoveManaged { kind: String, scope: Vec<u8>, key: Vec<u8> },
    /// Scan module IDs 0..64 attempting to read another module's private state.
    ReadPriv { kind: String },
    /// Scan module IDs 0..64 attempting to overwrite another module's private state.
    WritePriv { kind: String, bytes: Vec<u8> },
    /// Open another owner's unit-key state via a family handle and attempt publish/init.
    PublishViaFamilyHandle { kind: String, bytes: Vec<u8> },
    /// Attempt to open and call another module's private message kind.
    CallPrivate { kind: String, bytes: Vec<u8> },
}

/// Exported typed face carrying a read-only `FamilyRead<Item>` alongside `Read` and `To`.
#[derive(Clone, Face)]
#[face(open)]
pub struct RuntimeTestFace {
    pub pub_state: Read<PubState>,
    pub echo: To<EchoReq>,
    pub items: FamilyRead<Item>,
}

// Async group handler on host-owned state

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/AsyncState@1", key = ())]
pub struct AsyncState {
    pub val: u32,
    pub log: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/AsyncInc@1", key = (), reply = u32)]
pub struct AsyncIncReq {
    pub delta: u32,
    pub sleep_ms: u64,
    pub trap_mid_wait: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AsyncDelay@1", key = (), reply = ())]
pub struct AsyncDelayReq(pub u64);

// Smuggled StateSlot test endpoints

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "rt-test/SmuggleState@1", key = ())]
pub struct SmuggleState(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/SmuggleWrite@1", key = (), reply = Result<(), CallError>)]
pub struct SmuggleWriteReq(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/SmuggleSteal@1", key = (), reply = Result<(), CallError>)]
pub struct SmuggleStealReq(pub u32);

// External peer status, non-Clone Config, and system service checks

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ext/Peer@1", key = ())]
pub struct ExtPeerVal(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/PeerStatus@1", key = (), reply = String)]
pub struct PeerStatusReq;

/// Deliberately does not implement `Clone`, to check that `Config<T>` requires no `Clone`.
pub struct NonCloneCfg {
    pub label: String,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rt-test/ReadCfg@1", key = (), reply = String)]
pub struct ReadCfgReq;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/Slow@1", key = (), reply = u64)]
pub struct ExtSlowReq(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/Who@1", key = (), reply = u64)]
pub struct ExtWhoReq;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "shared/Secret@1", key = String)]
pub struct SharedSecret(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/CrashTrace@1", key = (), reply = Option<String>)]
pub struct CrashTraceWireReq(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rt-test/SysCmd@1", key = (), reply = Result<String, CallError>)]
pub enum SysCmd {
    TrySleep(u64),
    TryNow,
    AskExtTimeout { payload: u64, timeout_ms: u64 },
    MySenderActor,
    CallNativeWho,
    ReadSecretKey(String),
    ListSecretKeys,
    AskCrashTrace(String),
    RandomHex(u32),
}

// Handlers

fn on_echo(m: In<EchoReq>, cfg: Config<NonCloneCfg>) -> Reply<u32> {
    let add = if cfg.version >= 2 { 100 } else { 1 };
    Reply(m.0.wrapping_add(add))
}

async fn on_slow(m: In<SlowReq>) -> Result<Reply<u64>, CallError> {
    funga_stroma::sleep(Duration::from_millis(m.0)).await?;
    Ok(Reply(m.0))
}

fn on_trap(_m: In<TrapReq>) -> Reply<()> {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::unreachable();
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        Reply(())
    }
}

fn on_spin(_m: In<SpinReq>) -> Reply<()> {
    let mut acc: u64 = 0;
    loop {
        acc = acc.wrapping_add(1);
        std::hint::black_box(acc);
    }
}

fn on_pub_eq_set(m: In<EqSetReq>, st: &mut PubState) -> Reply<u32> {
    st.val = m.0;
    Reply(st.val)
}

fn on_pub_inc(m: In<PubIncReq>, st: &mut PubState) -> Reply<u32> {
    st.val = st.val.wrapping_add(m.0);
    Reply(st.val)
}

fn on_priv_inc(m: In<PrivIncReq>, st: &mut PrivState) -> Reply<u32> {
    st.0 = st.0.wrapping_add(m.0);
    Reply(st.0)
}

fn on_derive_pub(st: Watch<PubState>, mut runs: Local<u32>) -> Out<DerivedState> {
    *runs += 1;
    DerivedState {
        computed: st.val.wrapping_mul(10).wrapping_add(7),
        runs: *runs,
    }
}

async fn on_bump_both(
    m: In<BumpBothReq>,
    pub_inc: To<PubIncReq>,
    priv_inc: To<PrivIncReq>,
) -> Result<Reply<(u32, u32)>, CallError> {
    let p1 = pub_inc.ask(PubIncReq(m.0)).await?;
    let p2 = priv_inc.ask(PrivIncReq(m.0)).await?;
    Ok(Reply((p1, p2)))
}

fn on_read_both(
    _m: In<ReadBothReq>,
    pub_rd: Read<PubState>,
    priv_rd: Read<PrivState>,
) -> Result<Reply<(u32, u32)>, CallError> {
    let p1 = pub_rd.get()?.map(|s| s.val).unwrap_or(0);
    let p2 = priv_rd.get()?.map(|s| s.0).unwrap_or(0);
    Ok(Reply((p1, p2)))
}

async fn on_fam_cmd(m: In<FamCmd>, fam: FamilySlot<Item>) -> Reply<Result<String, CallError>> {
    let res = match m.into_inner() {
        FamCmd::Put(k, v) => fam.put(k, Item(v)).map(|()| "ok".to_string()),
        FamCmd::Remove(k) => match fam.try_get(&k).await {
            Ok(prev) => fam
                .remove(k)
                .map(|()| if prev.is_some() { "removed" } else { "absent" }.to_string()),
            Err(e) => Err(e),
        },
        FamCmd::List => {
            let pairs: Vec<String> = fam
                .range_limited(.., 1024)
                .await
                .into_iter()
                .map(|(k, v)| format!("{k}={}", v.0))
                .collect();
            Ok(pairs.join(","))
        }
    };
    Reply(res)
}

async fn on_watch_fam(fam: WatchFamily<Item>, mut runs: Local<u32>) -> Out<FamSummary> {
    *runs += 1;
    let items = fam.range_limited(.., 1024).await;
    let joined: Vec<String> = items.iter().map(|(k, v)| format!("{k}={}", v.0)).collect();
    Out(FamSummary {
        count: items.len() as u32,
        watch_runs: *runs,
        joined: joined.join(","),
    })
}

async fn on_async_delay(m: In<AsyncDelayReq>) -> Result<Reply<()>, CallError> {
    if m.0 > 0 {
        funga_stroma::sleep(Duration::from_millis(m.0)).await?;
    }
    Ok(Reply(()))
}

async fn on_async_inc(
    m: In<AsyncIncReq>,
    st: &mut AsyncState,
    delay: To<AsyncDelayReq>,
) -> Result<Reply<u32>, CallError> {
    let req = m.into_inner();
    st.val = st.val.wrapping_add(req.delta);
    st.log.push(st.val);
    if req.sleep_ms > 0 {
        delay.ask(AsyncDelayReq(req.sleep_ms)).await?;
    }
    if req.trap_mid_wait {
        #[cfg(target_arch = "wasm32")]
        {
            core::arch::wasm32::unreachable();
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            return Err(CallError::Failed("simulated mid-wait abort".into()));
        }
    }
    Ok(Reply(st.val))
}

fn on_smuggle_write(m: In<SmuggleWriteReq>, slot: Local<StateSlot<SmuggleState>>) -> Reply<Result<(), CallError>> {
    Reply(slot.publish(SmuggleState(m.0)))
}

fn on_smuggle_steal(m: In<SmuggleStealReq>, slot: Local<StateSlot<PubState>>) -> Reply<Result<(), CallError>> {
    Reply(slot.publish(PubState { val: m.0, tag: 999 }))
}

fn on_peer_status(_m: In<PeerStatusReq>, peer: Read<ExtPeerVal>) -> Reply<String> {
    Reply(format!("{:?}", peer.status()))
}

fn on_read_cfg(_m: In<ReadCfgReq>, cfg: Config<NonCloneCfg>) -> Reply<String> {
    Reply(format!("{}:v{}", cfg.label, cfg.version))
}

#[derive(funga_stroma::Inputs)]
struct SysExtDeps {
    ext_slow: To<ExtSlowReq>,
    ext_who: To<ExtWhoReq>,
    secret_a: Read<SharedSecret>,
    secret_b: Read<SharedSecret>,
    secret_fam: FamilyRead<SharedSecret>,
    crash_trace: To<CrashTraceWireReq>,
}

async fn on_sys_cmd(req: In<SysCmd>, deps: SysExtDeps) -> Reply<Result<String, CallError>> {
    let sender = req.sender_actor();
    let res = match req.into_inner() {
        SysCmd::TrySleep(ms) => funga_stroma::sleep(Duration::from_millis(ms))
            .await
            .map(|()| "slept".to_string()),
        SysCmd::TryNow => funga_stroma::try_now_ns().map(|t| t.to_string()),
        SysCmd::AskExtTimeout { payload, timeout_ms } => deps
            .ext_slow
            .ask_timeout(ExtSlowReq(payload), Duration::from_millis(timeout_ms))
            .await
            .map(|v| v.to_string()),
        SysCmd::MySenderActor => Ok(sender.to_string()),
        SysCmd::CallNativeWho => deps.ext_who.ask(ExtWhoReq).await.map(|id| id.to_string()),
        SysCmd::ReadSecretKey(k) => {
            let rd = if k == "a" { deps.secret_a } else { deps.secret_b };
            rd.get().map(|opt| opt.map(|s| s.0).unwrap_or_else(|| "NONE".into()))
        }
        SysCmd::ListSecretKeys => Ok(deps.secret_fam.keys_limited(.., 1024).await.join(",")),
        SysCmd::AskCrashTrace(mod_name) => deps
            .crash_trace
            .ask(CrashTraceWireReq(mod_name))
            .await
            .map(|opt| opt.unwrap_or_else(|| "NONE".into())),
        SysCmd::RandomHex(n) => funga_stroma::random_bytes_async(n as usize).await.map(|bytes| {
            let mut hex = String::with_capacity(bytes.len() * 2);
            for b in bytes {
                hex.push_str(&format!("{b:02x}"));
            }
            hex
        }),
    };
    Reply(res)
}

/// Wire the runtime test module for `version` (`1` or `2`).
pub fn build_runtime_module(version: u32, s: &mut Setup) {
    let pub_state = s.state_with((), PubState { val: 0, tag: version });
    let priv_state = s.private_state_with((), PrivState(10));
    let derived = s.state::<DerivedState>(());

    let echo = s.message::<EchoReq>(());
    let slow = s.message::<SlowReq>(());
    let trap = s.message::<TrapReq>(());
    let spin = s.message::<SpinReq>(());
    let eq_set = s.message::<EqSetReq>(());
    let pub_inc = s.message::<PubIncReq>(());
    let priv_inc = s.private_message::<PrivIncReq>(());
    let bump_both = s.message::<BumpBothReq>(());
    let read_both = s.message::<ReadBothReq>(());

    let label = if version >= 2 { "rt-cfg-v2" } else { "rt-cfg-v1" };
    s.actor(
        on_echo,
        (
            echo,
            NonCloneCfg {
                label: label.into(),
                version,
            },
        ),
    );
    s.actor(on_slow, slow);
    s.actor(on_trap, trap);
    s.actor(on_spin, spin);

    s.group(pub_state).on(eq_set, on_pub_eq_set).on(pub_inc, on_pub_inc);
    s.group(priv_state).on(priv_inc, on_priv_inc);

    s.actor_to(on_derive_pub, (pub_state, local_default::<u32>()), derived);
    s.actor(on_bump_both, (bump_both, pub_inc, priv_inc));
    s.actor(on_read_both, (read_both, pub_state, priv_state));

    // Family as handler input, read-only family on Face, and WatchFamily
    let fam_slot = s.family_slot::<Item>(());
    let fam_cmd = s.message::<FamCmd>(());
    let fam_summary = s.state::<FamSummary>(());
    s.actor(on_fam_cmd, (fam_cmd, fam_slot));
    s.actor_to(
        on_watch_fam,
        (fam_slot.read_only(), local_default::<u32>()),
        fam_summary,
    );

    // Async group handler (awaits private delay request so no timer runs inside the group turn)
    let async_state = s.state::<AsyncState>(());
    let async_inc = s.message::<AsyncIncReq>(());
    let async_delay = s.private_message::<AsyncDelayReq>(());
    s.actor(on_async_delay, async_delay);
    s.group(async_state).on_with(async_inc, on_async_inc, async_delay);

    // Smuggled StateSlot test endpoints
    let smuggle_state = s.state_with((), SmuggleState(42));
    let smuggle_write = s.message::<SmuggleWriteReq>(());
    let smuggle_steal = s.message::<SmuggleStealReq>(());
    s.actor(on_smuggle_write, (smuggle_write, local_with(move || smuggle_state)));
    s.actor(on_smuggle_steal, (smuggle_steal, local_with(move || pub_state)));

    // Peer status check
    let peer_val = s.import_state::<ExtPeerVal>(());
    let peer_status = s.message::<PeerStatusReq>(());
    s.actor(on_peer_status, (peer_status, peer_val));

    // Non-Clone Config<T>
    let read_cfg = s.message::<ReadCfgReq>(());
    s.actor(
        on_read_cfg,
        (
            read_cfg,
            NonCloneCfg {
                label: label.into(),
                version,
            },
        ),
    );

    // System service and cross-module checks
    let ext_slow = s.import_message::<ExtSlowReq>(());
    let ext_who = s.import_message::<ExtWhoReq>(());
    let secret_a = s.import_state::<SharedSecret>("a".to_string());
    let secret_b = s.import_state::<SharedSecret>("b".to_string());
    let secret_fam = s.family::<SharedSecret>();
    let crash_trace = s.import_message::<CrashTraceWireReq>(());
    let sys_cmd = s.message::<SysCmd>(());
    s.actor(
        on_sys_cmd,
        (
            sys_cmd,
            SysExtDepsWiring {
                ext_slow,
                ext_who,
                secret_a,
                secret_b,
                secret_fam,
                crash_trace,
            },
        ),
    );
}
