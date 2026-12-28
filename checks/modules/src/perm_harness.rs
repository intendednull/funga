//! Shared stepped and real-runtime harness helpers for permission, timer, batch, and
//! published-facts module tests.

use funga_stroma::facts::{
    ActorFactsReq, ActorFactsState, ClockFacts, HealthPing, HealthState, LogHistory, ModuleFactsReq, ModuleFactsState,
    NowReq, SlotFactsReq, SlotFactsState, SupervisionCmd, SupervisionState, TimeReq, WallNowReq,
};
use funga_stroma::{
    CallError, Codec, Emit, FamilySlot, In, Key, Message, Plugin, Read, Reply, Runtime, RuntimeApp, Setup, SetupError,
    StateData, StateKind, TestRuntime, To,
};
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionConfig};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, LogBudget, ModShared, ModStatus};
use funga_stroma_host::perm::{Dir, Grants, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use funga_trametes::StoreStats;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant as StdInstant};
use test_perm_types::{
    CorruptTargetState, OptBackendCall, OptFamRow, OptFeedState, PermGuestCmd, PermGuestReply, ReqBackendPing,
    ReqFeedState, ShapeMismatchHostState, SiblingEv,
};

pub fn load_opts(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.to_string()),
        allow_raw_probe: true,
        ..Default::default()
    }
}

pub fn ask_guest(rt: &Runtime, cmd: &To<PermGuestCmd>, msg: PermGuestCmd) -> Result<PermGuestReply, CallError> {
    match rt.block_on(cmd.ask(msg)).unwrap() {
        Ok(inner) => inner,
        Err(transport_err) => Err(transport_err),
    }
}

pub fn ask_guest_app(app: &RuntimeApp, cmd: &To<PermGuestCmd>, msg: PermGuestCmd) -> Result<PermGuestReply, CallError> {
    match app.block_on(cmd.ask(msg)).unwrap() {
        Ok(inner) => inner,
        Err(transport_err) => Err(transport_err),
    }
}

pub fn swap_staged_blocking(
    rt: &Runtime,
    host: &Host,
    m: &Arc<ModShared>,
    staged: StagedModule,
) -> Result<funga_stroma_host::SwapReport, String> {
    let host_c = host.clone();
    let m_c = m.clone();
    rt.block_on(async move { host_c.swap_staged_async(&m_c, staged).await })
        .unwrap()
}

pub fn swap_staged_app_blocking(
    app: &RuntimeApp,
    host: &Host,
    m: &Arc<ModShared>,
    staged: StagedModule,
) -> Result<funga_stroma_host::SwapReport, String> {
    let host_c = host.clone();
    let m_c = m.clone();
    app.block_on(async move { host_c.swap_staged_async(&m_c, staged).await })
        .unwrap()
}

pub fn wait_mod_real(
    host: &Host,
    m: &Arc<ModShared>,
    pred: impl Fn(&ModStatus) -> bool,
    timeout: Duration,
) -> ModStatus {
    let dl = StdInstant::now() + timeout;
    loop {
        let s = host.status(m);
        if pred(&s) || StdInstant::now() >= dl {
            return s;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub fn wait_mod_stepped(
    rt: &Runtime,
    host: &Host,
    m: &Arc<ModShared>,
    pred: impl Fn(&ModStatus) -> bool,
    max_rounds: usize,
) -> ModStatus {
    for _ in 0..max_rounds {
        let s = host.status(m);
        if pred(&s) {
            return s;
        }
        let _ = rt.run_until_settled(4_000);
        let s = host.status(m);
        if pred(&s) {
            return s;
        }
        let _ = rt.advance_by(Duration::from_millis(5), 4_000);
    }
    host.status(m)
}

pub struct SteppedHostHarness {
    pub rt: Runtime,
    pub host: Host,
    pub engine: Arc<WtEngine>,
    pub arr: Arrangement,
    pub sup_cmd: To<SupervisionCmd>,
    pub slot_facts_req: To<SlotFactsReq>,
    pub actor_facts_req: To<ActorFactsReq>,
    pub module_facts_req: To<ModuleFactsReq>,
    pub log_history: Read<LogHistory>,
    pub health_ping: To<HealthPing>,
    pub now_req: To<NowReq>,
    pub wall_now_req: To<WallNowReq>,
    pub time_req: To<TimeReq>,
}

impl SteppedHostHarness {
    pub fn new(seed: u64) -> Self {
        Self::with_log_budget(seed, None)
    }

    pub fn with_log_budget(seed: u64, log_budget: Option<LogBudget>) -> Self {
        let rt = TestRuntime::new(seed);
        let mut cp = CorePlugins::default()
            .memory_budget(64 << 20)
            .with_seeded_random(seed ^ 0x55AA_1234)
            .with_health_interval(Duration::from_millis(50))
            .with_supervision(SupervisionConfig {
                slow_call_threshold: Some(Duration::from_millis(25)),
                max_failures: 5,
                poll_interval: Duration::from_millis(25),
            });
        if let Some(b) = log_budget {
            cp = cp.with_log_budget(b);
        }
        let (_h_core, core) = rt.add(cp, ()).unwrap();
        let loader = core.loader.unwrap();
        let sup = core.supervision.unwrap();
        let log = core.log.unwrap();
        let time = core.time.unwrap();
        let health = core.health.unwrap();
        let host = loader.host;
        host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let engine = wt_engine(WtConfig::for_runtime(&rt)).unwrap();
        let arr = Arrangement::for_runtime(&rt);
        let _ = rt.run_until_settled(4_000);
        Self {
            rt,
            host,
            engine,
            arr,
            sup_cmd: sup.cmd,
            slot_facts_req: sup.slot_facts_req,
            actor_facts_req: sup.actor_facts_req,
            module_facts_req: loader.facts,
            log_history: log.history,
            health_ping: health.ping,
            now_req: time.now,
            wall_now_req: time.wall_now,
            time_req: time.time,
        }
    }

    pub fn settle(&self) {
        let _ = self.rt.run_until_settled(10_000);
    }

    pub fn refresh_facts(&self) {
        let _ = self.sup_cmd.try_send(SupervisionCmd::Tick);
        let _ = self.rt.block_on(self.slot_facts_req.ask(SlotFactsReq));
        let _ = self.rt.block_on(self.actor_facts_req.ask(ActorFactsReq));
        self.settle();
    }
}

pub fn grant_perm_guest_base(grants: &Grants, mod_name: &str) {
    grants
        .grant_kind::<ReqFeedState>(mod_name, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<ReqFeedState>(mod_name, Dir::Subscribe, None, "test")
        .unwrap();
    if mod_name != "perm-guest" {
        grants.grant(mod_name, "perm-guest/MixBatch@1", Dir::Serve, None, "test");
    }
}

pub fn grant_diag_reads(grants: &Grants, diag_mod: &str) {
    grants
        .grant_kind::<ModuleFactsState>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<SlotFactsState>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<ActorFactsState>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<ClockFacts>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<LogHistory>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<HealthState>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<SupervisionState>(diag_mod, Dir::Read, None, "test")
        .unwrap();
    grants
        .grant_kind::<StoreStats>(diag_mod, Dir::Read, None, "test")
        .unwrap();
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BadCorruptPayload(Vec<u8>);

impl Codec for BadCorruptPayload {
    const SHAPE_FP: u64 = <CorruptTargetState as Codec>::SHAPE_FP;
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        let rem = r.b.len().saturating_sub(r.at);
        Ok(Self(r.take(rem)?.to_vec()))
    }
}
impl StateData for BadCorruptPayload {}
impl funga_stroma::Kind for BadCorruptPayload {
    const NAME: &'static str = <CorruptTargetState as funga_stroma::Kind>::NAME;
    const KIND_FP: u64 = <CorruptTargetState as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for BadCorruptPayload {
    type Backing = funga_stroma::SnapshotBacking;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/SetReqFeed@1", key = (), reply = ())]
pub struct SetReqFeed(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/SetOptFeed@1", key = (), reply = ())]
pub struct SetOptFeed(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ext/PutOptFam@1", key = (), reply = ())]
pub struct PutOptFam(pub String, pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "ext/SetCorrupt@1", key = (), reply = ())]
pub struct SetCorruptBytes(pub Vec<u8>);

pub struct ShapeMismatchProvider;

impl Plugin for ShapeMismatchProvider {
    type Face = ();
    fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
        let shape_target = s.state_with((), ShapeMismatchHostState(999));
        s.export("ext/ShapeTarget@1", shape_target);
        Ok(())
    }
}

#[derive(Clone)]
pub struct ExtFeedsFace {
    pub set_req_feed: To<SetReqFeed>,
    pub set_opt_feed: To<SetOptFeed>,
    pub put_opt_fam: To<PutOptFam>,
    pub sib_ev: Emit<SiblingEv>,
    pub set_corrupt: To<SetCorruptBytes>,
    pub backend_runs: Arc<AtomicU64>,
}

pub struct ExtFeedsPlugin;

impl Plugin for ExtFeedsPlugin {
    type Face = ExtFeedsFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let req_feed = s.state_with((), ReqFeedState(10));
        let set_req_feed = s.private_message::<SetReqFeed>(());
        s.group(req_feed)
            .on(set_req_feed, |m: In<SetReqFeed>, st: &mut ReqFeedState| {
                st.0 = m.value().0;
            });

        let opt_feed = s.state_with((), OptFeedState(100));
        let set_opt_feed = s.private_message::<SetOptFeed>(());
        s.group(opt_feed)
            .on(set_opt_feed, |m: In<SetOptFeed>, st: &mut OptFeedState| {
                st.0 = m.value().0;
            });

        let opt_fam = s.family_slot::<OptFamRow>(());
        let _ = opt_fam.put("r1", OptFamRow(1));
        let _ = opt_fam.put("r2", OptFamRow(2));
        let put_opt_fam = s.private_message::<PutOptFam>(());
        s.actor(
            |m: In<PutOptFam>, fam: FamilySlot<OptFamRow>| {
                let PutOptFam(k, v) = m.into_inner();
                let _ = fam.put(k, OptFamRow(v));
            },
            (put_opt_fam, opt_fam),
        );

        let sib_ev = s.event::<SiblingEv>(());
        let corrupt_target = s.state_with(
            (),
            BadCorruptPayload(
                CorruptTargetState {
                    label: "clean".into(),
                    count: 1,
                }
                .to_bytes(),
            ),
        );
        let set_corrupt = s.private_message::<SetCorruptBytes>(());
        s.group(corrupt_target)
            .on(set_corrupt, |m: In<SetCorruptBytes>, st: &mut BadCorruptPayload| {
                st.0 = m.into_inner().0;
            });

        let backend_runs = Arc::new(AtomicU64::new(0));
        let b_runs = backend_runs.clone();
        let req_ping = s.message::<ReqBackendPing>(());
        s.actor(
            move |m: In<ReqBackendPing>| {
                let v = m.value().0;
                b_runs.fetch_add(1, Ordering::SeqCst);
                async move {
                    if v == 999_999 {
                        let _ = funga_stroma::sleep(Duration::from_millis(120)).await;
                    }
                    Reply(v.saturating_add(1000))
                }
            },
            req_ping,
        );

        let opt_call = s.message::<OptBackendCall>(());
        s.actor(
            |m: In<OptBackendCall>| -> Reply<u64> { Reply(m.value().0.saturating_mul(2)) },
            opt_call,
        );

        s.export("ext/ReqFeed@1", req_feed);
        s.export("ext/OptFeed@1", opt_feed);
        s.export_family("ext/OptFamRow@1", opt_fam.read_only().family_id());
        s.export("ext/SiblingEv@1", sib_ev);
        s.export("ext/CorruptTarget@1", corrupt_target);
        s.export("ext/BackendPing@1", req_ping);
        s.export("ext/OptCall@1", opt_call);

        Ok(ExtFeedsFace {
            set_req_feed,
            set_opt_feed,
            put_opt_fam,
            sib_ev,
            set_corrupt,
            backend_runs,
        })
    }
}

pub struct ExtClientPlugin<M>(pub std::marker::PhantomData<M>);

impl<M> Plugin for ExtClientPlugin<M>
where
    M: funga_stroma::RequestKind<Key = ()> + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    type Face = To<M>;
    fn build(self, mod_name: Key, s: &mut Setup) -> Result<To<M>, SetupError> {
        let m = mod_name.to_string();
        Ok(s.import_message_from::<M>(&m, ()))
    }
}

pub struct ExtStateReaderPlugin<S>(pub std::marker::PhantomData<S>);

impl<S> Plugin for ExtStateReaderPlugin<S>
where
    S: StateKind<Key = ()> + Codec + StateData,
{
    type Face = Read<S>;
    fn build(self, mod_name: Key, s: &mut Setup) -> Result<Read<S>, SetupError> {
        let m = mod_name.to_string();
        Ok(s.import_state_from::<S>(&m, ()))
    }
}
