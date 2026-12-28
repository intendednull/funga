//! Grant lifetime at unload and failed load, non-zero clock guarantees and trap enforcement,
//! core fact kind version bumps with old-version refusal, observability outside handler
//! transactions, grant target validation, and direction-aware setup hints.

use funga_stroma::facts::{
    ActorFactsReq, ActorFactsState, ClockFacts, CrashTraceReq, HealthPing, HealthState, LogEntry, LogHistory,
    ModuleFactsReq, ModuleFactsState, ModuleStatusReq, NowReq, RandomBytesReq, SlotFactsReq, SlotFactsState,
    SupervisionCmd, SupervisionState, TimeReq, WallNowReq,
};
use funga_stroma::{
    ActorEnding, CallError, Codec, Ctx, Emit, FamilySlot, In, Key, Kind, Message, Plugin, Read, RefusalReason, Reply,
    Runtime, RuntimeApp, Setup, SetupError, State, StateSlot, TestRuntime, To,
};
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionConfig};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModShared, ModStatus};
use funga_stroma_host::perm::{Dir, Grants, RateLimit, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use funga_trametes::StoreStats;
use module_tests::real::TestHostEnv;
use module_tests::synthetic::build_single_clock_import_wasm;
use module_tests::wasm;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant};
use test_perm_types::{
    BurstReport, DiagInspectReq, DiagSnapshot, OptBackendCall, OptClockReport, OptFamRow, OptFeedState,
    PartialRevokeObs, PartialRevokePlugin, PermGuestCmd, PermGuestReply, PermReqCmd, ReqBackendPing, ReqFeedState,
    SiblingEv,
};

fn load_opts(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.to_string()),
        allow_raw_probe: true,
        ..Default::default()
    }
}

fn ask_guest(rt: &Runtime, cmd: &To<PermGuestCmd>, msg: PermGuestCmd) -> Result<PermGuestReply, CallError> {
    match rt.block_on(cmd.ask(msg)).expect("block_on PermGuestCmd") {
        Ok(inner) => inner,
        Err(transport_err) => Err(transport_err),
    }
}

fn ask_guest_app(app: &RuntimeApp, cmd: &To<PermGuestCmd>, msg: PermGuestCmd) -> Result<PermGuestReply, CallError> {
    match app.block_on(cmd.ask(msg)).expect("block_on PermGuestCmd") {
        Ok(inner) => inner,
        Err(transport_err) => Err(transport_err),
    }
}

fn swap_staged_blocking(
    rt: &Runtime,
    host: &Host,
    m: &Arc<ModShared>,
    staged: StagedModule,
) -> Result<funga_stroma_host::SwapReport, String> {
    let host_c = host.clone();
    let m_c = m.clone();
    rt.block_on(async move { host_c.swap_staged_async(&m_c, staged).await })
        .expect("block_on swap_staged_async")
}

fn wait_mod_stepped(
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

fn wait_mod_real(host: &Host, m: &Arc<ModShared>, pred: impl Fn(&ModStatus) -> bool, timeout: Duration) -> ModStatus {
    let dl = StdInstant::now() + timeout;
    loop {
        let s = host.status(m);
        if pred(&s) || StdInstant::now() >= dl {
            return s;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

struct ExtBackendPlugin {
    host: Host,
}

struct ExtBackendFace {
    _set_req: StateSlot<ReqFeedState>,
    _set_opt: StateSlot<OptFeedState>,
    _opt_fam: FamilySlot<OptFamRow>,
    sib_ev: Emit<SiblingEv>,
}

impl Plugin for ExtBackendPlugin {
    type Face = ExtBackendFace;

    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let set_req = s.state_with((), ReqFeedState(1));
        let set_opt = s.state_with((), OptFeedState(10));
        let opt_fam = s.family_slot::<OptFamRow>(());
        let _ = opt_fam.put("k1", OptFamRow(11));
        let _ = opt_fam.put("k2", OptFamRow(22));
        let sib_ev = s.event::<SiblingEv>(());

        let opt_call = s.message::<OptBackendCall>(());
        s.actor(
            |m: In<OptBackendCall>| -> Reply<u64> { Reply(m.value().0.saturating_add(1)) },
            opt_call,
        );

        let req_ping = s.message::<ReqBackendPing>(());
        let host_for_ping = self.host;
        s.actor(
            move |m: In<ReqBackendPing>, ctx: Ctx| -> Reply<u64> {
                let v = m.value().0;
                if v == 999_001
                    && let Some(caller) = ctx.sender_module_name()
                {
                    host_for_ping.grants().revoke(&caller, "core/Now@1", Dir::Service);
                }
                Reply(v.saturating_mul(2))
            },
            req_ping,
        );

        s.export("ext/ReqFeed@1", set_req);
        s.export("ext/OptFeed@1", set_opt);
        s.export_family("ext/OptFamRow@1", opt_fam.read_only().family_id());
        s.export("ext/SiblingEv@1", sib_ev);
        s.export("ext/OptCall@1", opt_call);
        s.export("ext/BackendPing@1", req_ping);

        Ok(ExtBackendFace {
            _set_req: set_req,
            _set_opt: set_opt,
            _opt_fam: opt_fam,
            sib_ev,
        })
    }
}

struct ExtClientPlugin<M>(std::marker::PhantomData<M>);

impl<M> Plugin for ExtClientPlugin<M>
where
    M: funga_stroma::RequestKind<Key = ()> + Codec + Send + Sync + 'static,
    M::Reply: Codec,
{
    type Face = To<M>;

    fn build(self, k: Key, s: &mut Setup) -> Result<To<M>, SetupError> {
        let inst = k.to_string();
        Ok(s.import_message_from::<M>(&inst, ()))
    }
}

fn grant_perm_guest_required(g: &Grants, module: &str) {
    g.grant_kind::<ReqFeedState>(module, Dir::Read, None, "test").unwrap();
    g.grant_kind::<ReqFeedState>(module, Dir::Subscribe, None, "test")
        .unwrap();
    if module != "perm-guest" {
        g.grant(module, "perm-guest/MixBatch@1", Dir::Serve, None, "test");
    }
}

fn new_stepped_env(seed: u64) -> (Runtime, Host, Arc<WtEngine>, Arrangement, To<SupervisionCmd>) {
    let rt = TestRuntime::new(seed);
    let (_hc, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(64 << 20)
                .with_seeded_random(seed ^ 0xA5A5_1234)
                .with_health_interval(Duration::from_millis(50))
                .with_supervision(SupervisionConfig {
                    slow_call_threshold: Some(Duration::from_millis(200)),
                    max_failures: 5,
                    poll_interval: Duration::ZERO,
                }),
            (),
        )
        .expect("CorePlugins stepped");
    let host = core.loader.expect("loader").host;
    let sup_cmd = core.supervision.expect("supervision").cmd;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("stepped WtEngine");
    let arr = Arrangement::for_runtime(&rt);
    (rt, host, eng, arr, sup_cmd)
}

#[test]
fn grants_end_at_unload_across_native_stepped_and_real_wasmtime() {
    let guest_wasm = wasm("test-perm-guest");

    // Leg A: Native (`bind_grants_module` scope teardown purges module grants).
    {
        let (rt, host, _eng, _arr, _sup) = new_stepped_env(7001);
        let (_hb, back) = rt.add(ExtBackendPlugin { host: host.clone() }, "ext-back").unwrap();

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "natw/Burst@1", key = (), reply = BurstReport)]
        struct NatBurst(u32);

        struct NativeWorkerPlugin;
        impl Plugin for NativeWorkerPlugin {
            type Face = (To<NatBurst>, test_perm_types::PartialRevokeFace);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                s.bind_grants_module("native-worker");
                let face = test_perm_types::wire_partial_revoke(s);
                let burst = s.message::<NatBurst>(());
                let opt_call = s.import_message::<OptBackendCall>(());
                s.actor(
                    |m: In<NatBurst>, oc: To<OptBackendCall>| async move {
                        let mut rep = BurstReport::default();
                        for i in 0..m.0 {
                            match oc.ask(OptBackendCall(u64::from(i))).await {
                                Ok(_) => rep.allowed += 1,
                                Err(CallError::Refused(r)) => match r.reason {
                                    RefusalReason::RateLimited => rep.rate_limited += 1,
                                    RefusalReason::NoGrant => rep.no_grant += 1,
                                    RefusalReason::Revoked => rep.revoked += 1,
                                    _ => rep.other_err += 1,
                                },
                                Err(_) => rep.other_err += 1,
                            }
                        }
                        Reply(rep)
                    },
                    (burst, opt_call),
                );
                Ok((burst, face))
            }
        }

        host.grants()
            .grant_kind::<ReqFeedState>("native-worker", Dir::Read, None, "test")
            .unwrap();
        host.grants()
            .grant_kind::<ReqFeedState>("native-worker", Dir::Subscribe, None, "test")
            .unwrap();
        host.grants()
            .grant_kind_key::<OptFamRow>("native-worker", &"k1".to_string(), Dir::Read, None, "test")
            .unwrap();
        host.grants()
            .grant_kind::<SiblingEv>("native-worker", Dir::Subscribe, None, "test")
            .unwrap();
        host.grants()
            .grant_kind::<OptBackendCall>("native-worker", Dir::Call, Some(RateLimit::per_min(2)), "test")
            .unwrap();
        host.grants()
            .user_answer("native-worker", "ext/OptFeed@1", Dir::Read, true);

        let (h_nw1, (nw1_burst, nw1_face)) = rt.add(NativeWorkerPlugin, "nw1").unwrap();
        let _ = rt.run_until_settled(2_000);
        let obs1 = nw1_face.actor_obs.get().unwrap().unwrap();
        assert_eq!(obs1.opt_dep_last, Some(10));
        assert_eq!(
            obs1.opt_fam_history.last().cloned().flatten(),
            Some(vec![("k1".to_string(), 11)]),
            "per-key grant must admit only k1"
        );
        host.grants().revoke("native-worker", "ext/SiblingEv@1", Dir::Subscribe);
        let _ = back.sib_ev.emit(SiblingEv("dropped".into()));
        let rep1 = rt.block_on(nw1_burst.ask(NatBurst(3))).unwrap().unwrap();
        assert_eq!(
            rep1,
            BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            }
        );

        rt.remove(h_nw1);
        let _ = rt.run_until_settled(2_000);
        assert!(!host.grants().is_granted("native-worker", "ext/ReqFeed@1", Dir::Read));
        assert!(!host.grants().is_granted("native-worker", "ext/OptFeed@1", Dir::Read));
        assert!(!host.grants().is_granted("native-worker", "ext/OptCall@1", Dir::Call));

        let (h_nw2_ungranted, (nw2u_burst, nw2u_face)) = rt.add(NativeWorkerPlugin, "nw2-ungranted").unwrap();
        let _ = rt.run_until_settled(2_000);
        assert_eq!(
            nw2u_face.actor_obs.get().unwrap(),
            Some(PartialRevokeObs::default()),
            "remounting native-worker after remove must not inherit ReqFeedState grant"
        );
        assert_eq!(
            rt.block_on(nw2u_burst.ask(NatBurst(2))).unwrap().unwrap(),
            BurstReport {
                no_grant: 2,
                ..Default::default()
            }
        );
        rt.remove(h_nw2_ungranted);
        let _ = rt.run_until_settled(2_000);

        host.grants()
            .grant_kind::<ReqFeedState>("native-worker", Dir::Read, None, "test2")
            .unwrap();
        host.grants()
            .grant_kind::<ReqFeedState>("native-worker", Dir::Subscribe, None, "test2")
            .unwrap();
        let (h_nw2, (nw2_burst, nw2_face)) = rt.add(NativeWorkerPlugin, "nw2").unwrap();
        let _ = rt.run_until_settled(2_000);
        let obs2 = nw2_face.actor_obs.get().unwrap().unwrap();
        assert_eq!(obs2.opt_dep_last, None);
        assert_eq!(obs2.opt_fam_history, vec![None]);
        let rep2_ungranted = rt.block_on(nw2_burst.ask(NatBurst(2))).unwrap().unwrap();
        assert_eq!(
            rep2_ungranted,
            BurstReport {
                no_grant: 2,
                ..Default::default()
            },
            "optional capability after unload must fail with NoGrant"
        );

        host.grants()
            .grant_kind::<OptBackendCall>("native-worker", Dir::Call, Some(RateLimit::per_min(2)), "test2")
            .unwrap();
        let rep2_fresh = rt.block_on(nw2_burst.ask(NatBurst(3))).unwrap().unwrap();
        assert_eq!(
            rep2_fresh,
            BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            }
        );
        rt.remove(h_nw2);
        let _ = PartialRevokePlugin { grants_module: None };
    }

    // Leg B: Stepped Wasmtime (pre-load grant, restart, crash-restart, swap_staged_async, unload, user_answer).
    {
        let (rt, host, eng, arr, _sup) = new_stepped_env(7002);
        let (_hb, _back) = rt.add(ExtBackendPlugin { host: host.clone() }, "ext-back").unwrap();

        grant_perm_guest_required(host.grants(), "worker");
        host.grants()
            .grant_kind_key::<OptFamRow>("worker", &"k1".to_string(), Dir::Read, None, "test")
            .unwrap();
        host.grants()
            .grant_kind::<SiblingEv>("worker", Dir::Subscribe, None, "test")
            .unwrap();
        host.grants()
            .grant_kind::<OptBackendCall>("worker", Dir::Call, Some(RateLimit::per_min(2)), "test")
            .unwrap();
        host.grants().user_answer("worker", "ext/OptFeed@1", Dir::Read, true);

        let worker_opts = || LoadOpts {
            name: Some("worker".into()),
            restart: ModRestart {
                base: Duration::from_millis(5),
                max_delay: Duration::from_millis(10),
                max: 5,
                ..Default::default()
            },
            ..Default::default()
        };
        let loaded = host
            .load(&guest_wasm, &eng, &arr, worker_opts())
            .expect("load worker 1");
        assert_eq!(
            wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Running), 40),
            ModStatus::Running
        );
        let (_hcl, cmd) = rt
            .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "worker")
            .unwrap();

        host.grants().revoke("worker", "ext/SiblingEv@1", Dir::Subscribe);
        let r0 = ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap();
        assert_eq!(
            r0,
            PermGuestReply::Burst(BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            })
        );

        // `Host::restart` preserves grants and active sliding-window count.
        let gen0 = loaded.m.instance_gen();
        host.restart(&loaded.m, "stepped-restart");
        assert_eq!(
            wait_mod_stepped(
                &rt,
                &host,
                &loaded.m,
                |s| loaded.m.instance_gen() > gen0 && matches!(s, ModStatus::Running),
                40,
            ),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                rate_limited: 1,
                ..Default::default()
            }),
            "Host::restart must preserve grants and active rate-limit window"
        );

        // Crash-restart preserves grants and active sliding-window count.
        let gen1 = loaded.m.instance_gen();
        let crash_res = ask_guest(&rt, &cmd, PermGuestCmd::CrashNow);
        assert!(matches!(crash_res, Err(CallError::Crashed(_))));
        assert_eq!(
            wait_mod_stepped(
                &rt,
                &host,
                &loaded.m,
                |s| loaded.m.instance_gen() > gen1 && matches!(s, ModStatus::Running),
                60,
            ),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                rate_limited: 1,
                ..Default::default()
            })
        );

        // `Host::swap_staged_async` preserves grants and active sliding-window count.
        let staged = host.stage(&guest_wasm, &eng).expect("stage perm-guest");
        let _ = swap_staged_blocking(&rt, &host, &loaded.m, staged).expect("swap worker");
        assert_eq!(
            wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Running), 40),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                rate_limited: 1,
                ..Default::default()
            }),
            "swap_staged_async must preserve grants and active rate-limit window"
        );

        // `Host::unload` purges all grants, per-key grants, revocations, `user_answer`, and rate counts.
        let _ = host.unload(&loaded.m, Duration::from_millis(50));
        let _ = rt.run_until_settled(4_000);
        assert!(!host.grants().is_granted("worker", "ext/ReqFeed@1", Dir::Read));
        assert!(!host.grants().is_granted("worker", "ext/OptFeed@1", Dir::Read));
        assert!(!host.grants().is_granted("worker", "ext/OptCall@1", Dir::Call));

        assert!(
            host.load(&guest_wasm, &eng, &arr, worker_opts()).is_err(),
            "unload must clear Serve grant on worker too"
        );
        host.grants()
            .grant("worker", "perm-guest/MixBatch@1", Dir::Serve, None, "test2");
        let reloaded = host
            .load(&guest_wasm, &eng, &arr, worker_opts())
            .expect("reload worker 2");
        assert!(
            matches!(
                wait_mod_stepped(
                    &rt,
                    &host,
                    &reloaded.m,
                    |s| matches!(s, ModStatus::WaitingForPermission(_)),
                    40,
                ),
                ModStatus::WaitingForPermission(_)
            ),
            "reloaded module after unload must start in WaitingForPermission"
        );
        assert!(
            matches!(
                host.grants().allowed("worker", "ext/OptFeed@1", Dir::Read, 0),
                Err(ref r) if r.reason == RefusalReason::NoGrant
            ),
            "remembered user_answer from unloaded instance must not persist to next instance"
        );
        assert!(
            matches!(
                host.grants().allowed("worker", "ext/SiblingEv@1", Dir::Subscribe, 0),
                Err(ref r) if r.reason == RefusalReason::NoGrant
            ),
            "previously revoked capability must reset to NoGrant after unload"
        );

        grant_perm_guest_required(host.grants(), "worker");
        assert_eq!(
            wait_mod_stepped(&rt, &host, &reloaded.m, |s| matches!(s, ModStatus::Running), 40),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 2 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                no_grant: 2,
                ..Default::default()
            })
        );

        host.grants()
            .grant_kind::<OptBackendCall>("worker", Dir::Call, Some(RateLimit::per_min(2)), "test2")
            .unwrap();
        assert_eq!(
            ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            })
        );
        let _ = host.unload(&reloaded.m, Duration::from_millis(50));
    }

    // Leg C: Multi-threaded real-clock Wasmtime (`restart`, `swap_staged`, `unload`, `unload_nowait`).
    {
        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hb, _back) = env
            .app
            .add(ExtBackendPlugin { host: env.host.clone() }, "ext-back")
            .unwrap();

        grant_perm_guest_required(env.host.grants(), "real-w");
        env.host
            .grants()
            .grant_kind::<OptBackendCall>("real-w", Dir::Call, Some(RateLimit::per_min(2)), "test")
            .unwrap();

        let r1 = env
            .host
            .load(&guest_wasm, &env.engine, &env.arr, load_opts("real-w"))
            .unwrap();
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r1.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10)
            ),
            ModStatus::Running
        );
        let (_hcl, r_cmd) = env
            .app
            .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "real-w")
            .unwrap();
        assert_eq!(
            ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            })
        );

        let gen_before = r1.m.instance_gen();
        env.host.restart(&r1.m, "real-restart");
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r1.m,
                |s| r1.m.instance_gen() > gen_before && matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            ),
            ModStatus::Running
        );
        let staged = env.host.stage(&guest_wasm, &env.engine).unwrap();
        let _ = env.host.swap_staged(&r1.m, staged).unwrap();
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r1.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10)
            ),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                rate_limited: 1,
                ..Default::default()
            })
        );

        let _ = env.host.unload(&r1.m, Duration::from_secs(10));
        assert!(
            env.host
                .load(&guest_wasm, &env.engine, &env.arr, load_opts("real-w"))
                .is_err()
        );
        env.host
            .grants()
            .grant("real-w", "perm-guest/MixBatch@1", Dir::Serve, None, "test2");
        let r2 = env
            .host
            .load(&guest_wasm, &env.engine, &env.arr, load_opts("real-w"))
            .unwrap();
        assert!(
            matches!(
                wait_mod_real(
                    &env.host,
                    &r2.m,
                    |s| matches!(s, ModStatus::WaitingForPermission(_)),
                    Duration::from_secs(10),
                ),
                ModStatus::WaitingForPermission(_)
            ),
            "reload after unload must park in WaitingForPermission"
        );
        grant_perm_guest_required(env.host.grants(), "real-w");
        assert_eq!(
            wait_mod_real(
                &env.host,
                &r2.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10)
            ),
            ModStatus::Running
        );
        assert_eq!(
            ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 1 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                no_grant: 1,
                ..Default::default()
            })
        );
        env.host
            .grants()
            .grant_kind::<OptBackendCall>("real-w", Dir::Call, Some(RateLimit::per_min(2)), "test2")
            .unwrap();
        assert_eq!(
            ask_guest_app(&env.app, &r_cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap(),
            PermGuestReply::Burst(BurstReport {
                allowed: 2,
                rate_limited: 1,
                ..Default::default()
            })
        );

        env.host.unload_nowait(&r2.m);
        let dl = StdInstant::now() + Duration::from_secs(10);
        while env.host.grants().is_granted("real-w", "ext/ReqFeed@1", Dir::Read) && StdInstant::now() < dl {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(!env.host.grants().is_granted("real-w", "ext/ReqFeed@1", Dir::Read));
    }
}

#[test]
fn no_fabricated_zero_clock_readings_setup_refusal_and_trap() {
    let bad_clock_wasm = wasm("test-bad-clock");
    let guest_wasm = wasm("test-perm-guest");
    let req_wasm = wasm("test-perm-req");

    let bad_v2 = funga_stroma_host::decl::validate_v2_wasm(&bad_clock_wasm).expect("validate_v2_wasm bad_clock_wasm");
    assert!(
        bad_v2.uses_plain_clock,
        "compiled test-bad-clock must export stroma2_uses_plain_clock, got {bad_v2:?}"
    );

    let single_opt_now = build_single_clock_import_wasm("opt-only-now", "now", false);
    let single_opt_wall = build_single_clock_import_wasm("opt-only-wall", "wall_now", false);

    // Stepped Wasmtime leg
    {
        let (rt, host, eng, arr, _sup) = new_stepped_env(7020);
        let _ = rt.advance_by(Duration::from_millis(50), 2_000);
        let (_hb, _back) = rt.add(ExtBackendPlugin { host: host.clone() }, "ext-back").unwrap();

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "natclk/Read@1", key = (), reply = (u64, i64))]
        struct NatClockRead;
        struct NativeClockPlugin;
        impl Plugin for NativeClockPlugin {
            type Face = To<NatClockRead>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<To<NatClockRead>, SetupError> {
                let m = s.message::<NatClockRead>(());
                s.actor(
                    |_m: In<NatClockRead>| -> Reply<(u64, i64)> {
                        Reply((funga_stroma::now_ns(), funga_stroma::wall_now_ns()))
                    },
                    m,
                );
                Ok(m)
            }
        }
        let (_hnclk, nat_clk) = rt.add(NativeClockPlugin, "nat-clk").unwrap();
        let (nat_mono, nat_wall) = rt.block_on(nat_clk.ask(NatClockRead)).unwrap().unwrap();
        assert!(nat_mono >= 50_000_000 && nat_wall != 0);

        for (label, bytes) in [
            ("bad-clock", &bad_clock_wasm),
            ("opt-only-now", &single_opt_now),
            ("opt-only-wall", &single_opt_wall),
        ] {
            host.grants().grant(label, "core/Now@1", Dir::Service, None, "test");
            let loaded = host
                .load(bytes, &eng, &arr, load_opts(label))
                .expect("load bad opt clock");
            let st = wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Failed(_)), 30);
            match &st {
                ModStatus::Failed(msg) => {
                    assert!(
                        msg.contains("core/Now@1")
                            && msg.contains("required")
                            && msg.contains("try_now_ns()")
                            && msg.contains("try_wall_now_ns()"),
                        "{label}: diagnostic missing expected terms: {msg}"
                    );
                }
                other => panic!("{label}: expected ModStatus::Failed, got {other:?}"),
            }
            assert!(
                matches!(host.ending(&loaded.m), Some(ActorEnding::NeverStarted(_))),
                "{label}: expected NeverStarted, got {:?}",
                host.ending(&loaded.m)
            );
            assert_eq!(host.module_facts(&loaded.m).runs, 0);
            let _ = host.unload(&loaded.m, Duration::from_millis(50));
        }

        grant_perm_guest_required(host.grants(), "opt-clk");
        let m_opt = host.load(&guest_wasm, &eng, &arr, load_opts("opt-clk")).unwrap();
        assert_eq!(
            wait_mod_stepped(&rt, &host, &m_opt.m, |s| matches!(s, ModStatus::Running), 30),
            ModStatus::Running
        );

        for (slabel, sbytes) in [
            ("bad-rust", &bad_clock_wasm),
            ("bad-now", &single_opt_now),
            ("bad-wall", &single_opt_wall),
        ] {
            let staged_bad = host.stage(sbytes, &eng).unwrap();
            let swap_err = swap_staged_blocking(&rt, &host, &m_opt.m, staged_bad)
                .expect_err("swap with optional clock + plain clock export must fail");
            assert!(
                swap_err.contains("core/Now@1") && swap_err.contains("required"),
                "swap ({slabel}) unexpected error: {swap_err}"
            );
            assert_eq!(host.status(&m_opt.m), ModStatus::Running);
        }

        let (_hoc, oc_cmd) = rt
            .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "opt-clk")
            .unwrap();

        assert_eq!(
            ask_guest(&rt, &oc_cmd, PermGuestCmd::CheckOptClock).unwrap(),
            PermGuestReply::OptClock(OptClockReport {
                now_res: Err(RefusalReason::NoGrant),
                mono_res: Err(RefusalReason::NoGrant),
                wall_ns_res: Err(RefusalReason::NoGrant),
                wall_ms_res: Err(RefusalReason::NoGrant),
                time_res: Err(RefusalReason::NoGrant),
            })
        );

        rt.set_wall_now_ns(1_735_689_600_000_000_000);
        host.grants().grant("opt-clk", "core/Now@1", Dir::Service, None, "test");
        match ask_guest(&rt, &oc_cmd, PermGuestCmd::CheckOptClock).unwrap() {
            PermGuestReply::OptClock(OptClockReport {
                now_res: Ok(n),
                mono_res: Ok(mn),
                wall_ns_res: Ok(wns),
                wall_ms_res: Ok(wms),
                time_res: Ok((tn, tw)),
            }) => {
                assert!(n >= 50_000_000 && mn >= n && tn >= mn);
                assert!(wns >= 1_735_689_600_000_000_000 && wms >= 1_735_689_600_000 && tw >= wns);
            }
            other => panic!("expected Ok clock readings when granted, got {other:?}"),
        }

        host.grants().revoke("opt-clk", "core/Now@1", Dir::Service);
        assert_eq!(
            ask_guest(&rt, &oc_cmd, PermGuestCmd::CheckOptClock).unwrap(),
            PermGuestReply::OptClock(OptClockReport {
                now_res: Err(RefusalReason::Revoked),
                mono_res: Err(RefusalReason::Revoked),
                wall_ns_res: Err(RefusalReason::Revoked),
                wall_ms_res: Err(RefusalReason::Revoked),
                time_res: Err(RefusalReason::Revoked),
            })
        );
        let _ = host.unload(&m_opt.m, Duration::from_millis(50));

        // Exhausting `RateLimit::per_min(1)` on `core/Now@1` traps plain clock calls instead of returning 0.
        for (tname, is_wall) in [("stepped-trap-now", false), ("stepped-trap-wall", true)] {
            host.grants()
                .grant(tname, "core/Now@1", Dir::Service, Some(RateLimit::per_min(1)), "test");
            host.grants()
                .grant(tname, "core/RandomBytes@1", Dir::Service, None, "test");
            host.grants()
                .grant_kind::<ReqBackendPing>(tname, Dir::Call, None, "test")
                .unwrap();
            let m_t = host.load(&req_wasm, &eng, &arr, load_opts(tname)).unwrap();
            assert_eq!(
                wait_mod_stepped(&rt, &host, &m_t.m, |s| matches!(s, ModStatus::Running), 30),
                ModStatus::Running
            );
            let (_htc, t_cmd) = rt
                .add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), tname)
                .unwrap();
            let ok_val = rt
                .block_on(t_cmd.ask(PermReqCmd::CallBackendThenPlainClock {
                    ping_val: 7,
                    wall: is_wall,
                }))
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(ok_val > 0, "{tname} must return > 0 while granted");

            let trap_res = rt
                .block_on(t_cmd.ask(PermReqCmd::CallBackendThenPlainClock {
                    ping_val: 8,
                    wall: is_wall,
                }))
                .unwrap();
            assert!(
                matches!(trap_res, Err(CallError::Crashed(_)) | Ok(Err(CallError::Crashed(_)))),
                "{tname}: expected clean Wasmtime trap (never Ok(0)), got {trap_res:?}"
            );
            assert!(host.module_facts(&m_t.m).traps >= 1);
            let _ = host.unload(&m_t.m, Duration::from_millis(50));
        }
    }

    // Multi-threaded real-clock Wasmtime leg
    {
        let env = TestHostEnv::new(64 << 20, false);
        env.host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let (_hb, _back) = env
            .app
            .add(ExtBackendPlugin { host: env.host.clone() }, "ext-back")
            .unwrap();

        let bad_loaded = env
            .host
            .load(&bad_clock_wasm, &env.engine, &env.arr, load_opts("real-bad-clk"))
            .unwrap();
        let bad_st = wait_mod_real(
            &env.host,
            &bad_loaded.m,
            |s| matches!(s, ModStatus::Failed(_)),
            Duration::from_secs(10),
        );
        assert!(matches!(bad_st, ModStatus::Failed(ref msg) if msg.contains("core/Now@1") && msg.contains("required")));
        assert!(matches!(
            env.host.ending(&bad_loaded.m),
            Some(ActorEnding::NeverStarted(_))
        ));
        let _ = env.host.unload(&bad_loaded.m, Duration::from_secs(10));

        for (tname, is_wall) in [("real-trap-now", false), ("real-trap-wall", true)] {
            env.host
                .grants()
                .grant(tname, "core/Now@1", Dir::Service, Some(RateLimit::per_min(1)), "test");
            env.host
                .grants()
                .grant(tname, "core/RandomBytes@1", Dir::Service, None, "test");
            env.host
                .grants()
                .grant_kind::<ReqBackendPing>(tname, Dir::Call, None, "test")
                .unwrap();
            let m_t = env
                .host
                .load(&req_wasm, &env.engine, &env.arr, load_opts(tname))
                .unwrap();
            assert_eq!(
                wait_mod_real(
                    &env.host,
                    &m_t.m,
                    |s| matches!(s, ModStatus::Running),
                    Duration::from_secs(10)
                ),
                ModStatus::Running
            );
            let (_htc, t_cmd) = env
                .app
                .add(ExtClientPlugin::<PermReqCmd>(std::marker::PhantomData), tname)
                .unwrap();
            let ok_val = env
                .app
                .block_on(t_cmd.ask(PermReqCmd::CallBackendThenPlainClock {
                    ping_val: 7,
                    wall: is_wall,
                }))
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(ok_val > 0);

            let trap_res = env
                .app
                .block_on(t_cmd.ask(PermReqCmd::CallBackendThenPlainClock {
                    ping_val: 8,
                    wall: is_wall,
                }))
                .unwrap();
            assert!(
                matches!(trap_res, Err(CallError::Crashed(_)) | Ok(Err(CallError::Crashed(_)))),
                "real Wasmtime ({tname}): expected trap, got {trap_res:?}"
            );
            assert!(env.host.module_facts(&m_t.m).traps >= 1);
            let _ = env.host.unload(&m_t.m, Duration::from_secs(10));
        }

        // Hand-crafted minimal WASM modules trap on restart when the 1/min clock token is spent.
        for (wname, imp) in [("wat-init-now", "now"), ("wat-init-wall", "wall_now")] {
            let wat_bytes = build_single_clock_import_wasm(wname, imp, true);
            env.host
                .grants()
                .grant(wname, "core/Now@1", Dir::Service, Some(RateLimit::per_min(1)), "test");
            let m_wat = env
                .host
                .load(&wat_bytes, &env.engine, &env.arr, load_opts(wname))
                .unwrap();
            let st_wat = wait_mod_real(
                &env.host,
                &m_wat.m,
                |s| matches!(s, ModStatus::Running),
                Duration::from_secs(10),
            );
            assert_eq!(st_wat, ModStatus::Running);
            assert_eq!(env.host.module_facts(&m_wat.m).traps, 0);
            env.host.restart(&m_wat.m, "wat-exhausted-clock-trap");
            let st_trap = wait_mod_real(
                &env.host,
                &m_wat.m,
                |s| matches!(s, ModStatus::Failed(_)),
                Duration::from_secs(10),
            );
            match &st_trap {
                ModStatus::Failed(msg) if msg.contains("init failed: trap:") && msg.contains("unreachable") => {}
                other => {
                    panic!("hand-crafted WASM ({wname}) reading {imp} without active token must trap, got {other:?}")
                }
            }
            assert!(
                env.host.module_facts(&m_wat.m).traps >= 1,
                "hand-crafted WASM ({wname}) must record traps >= 1"
            );
            let _ = env.host.unload(&m_wat.m, Duration::from_secs(10));
        }
    }
}

#[test]
fn core_fact_kind_version_bumps_and_old_v1_refusal() {
    assert_eq!(<ModuleFactsState as Kind>::NAME, "core/ModuleFacts@2");
    assert_eq!(<ModuleFactsReq as Kind>::NAME, "core/ModuleFactsReq@2");
    assert_eq!(<LogHistory as Kind>::NAME, "core/LogHistory@2");
    assert_eq!(<HealthState as Kind>::NAME, "core/Health@2");
    assert_eq!(<HealthPing as Kind>::NAME, "core/HealthPing@2");

    assert_eq!(<NowReq as Kind>::NAME, "core/Now@1");
    assert_eq!(<WallNowReq as Kind>::NAME, "core/WallNow@1");
    assert_eq!(<TimeReq as Kind>::NAME, "core/Time@1");
    assert_eq!(<RandomBytesReq as Kind>::NAME, "core/RandomBytes@1");
    assert_eq!(<LogEntry as Kind>::NAME, "core/Log@1");
    assert_eq!(<ModuleStatusReq as Kind>::NAME, "core/ModuleStatus@1");
    assert_eq!(<CrashTraceReq as Kind>::NAME, "core/CrashTrace@1");
    assert_eq!(<SupervisionState as Kind>::NAME, "core/Supervision@2");
    assert_eq!(<SupervisionCmd as Kind>::NAME, "core/SupervisionCmd@2");

    assert_eq!(<ClockFacts as Kind>::NAME, "core/ClockFacts@1");
    assert_eq!(<SlotFactsState as Kind>::NAME, "core/SlotFacts@1");
    assert_eq!(<SlotFactsReq as Kind>::NAME, "core/SlotFactsReq@1");
    assert_eq!(<ActorFactsState as Kind>::NAME, "core/ActorFacts@1");
    assert_eq!(<ActorFactsReq as Kind>::NAME, "core/ActorFactsReq@1");
    assert_eq!(<funga_stroma::BindingFactsState as Kind>::NAME, "core/BindingFacts@1");
    assert_eq!(<funga_stroma::BindingFactsReq as Kind>::NAME, "core/BindingFactsReq@1");
    assert_eq!(<StoreStats as Kind>::NAME, "store/Stats@1");

    let old_wasm = wasm("test-old-facts");
    let diag_v2_wasm = wasm("test-facts-diag");

    let (rt, host, eng, arr, sup_cmd) = new_stepped_env(7030);
    host.grants()
        .grant("old-diag", "core/ModuleFacts@1", Dir::Read, None, "test");
    host.grants()
        .grant("old-diag", "core/ModuleFactsReq@1", Dir::Call, None, "test");

    let m_old = host
        .load(&old_wasm, &eng, &arr, load_opts("old-diag"))
        .expect("load old-diag");
    let st_old = wait_mod_stepped(&rt, &host, &m_old.m, |s| matches!(s, ModStatus::Failed(_)), 30);
    match &st_old {
        ModStatus::Failed(msg) => {
            assert!(
                msg.contains("core/ModuleFacts@1")
                    && msg.contains("core/ModuleFactsReq@1")
                    && msg.contains("core/ModuleFacts@2")
                    && msg.contains("core/ModuleFactsReq@2"),
                "missing-kind diagnostic must name requested @1 kinds and live @2 exports: {msg}"
            );
        }
        other => panic!("expected ModStatus::Failed on @1 module, got {other:?}"),
    }
    assert!(matches!(host.ending(&m_old.m), Some(ActorEnding::NeverStarted(_))));
    let old_facts = host.module_facts(&m_old.m);
    assert_eq!(old_facts.runs, 0);
    assert_eq!(old_facts.traps, 0);
    assert_eq!(old_facts.decode_failures, 0);
    let _ = host.unload(&m_old.m, Duration::from_millis(50));

    for kind in [
        "core/ModuleFacts@2",
        "core/SlotFacts@1",
        "core/ActorFacts@1",
        "core/ClockFacts@1",
        "core/LogHistory@2",
        "core/Health@2",
        "core/Supervision@2",
    ] {
        host.grants().grant("facts-diag", kind, Dir::Read, None, "test");
    }
    let m_diag = host
        .load(&diag_v2_wasm, &eng, &arr, load_opts("facts-diag"))
        .expect("load facts-diag @2");
    assert_eq!(
        wait_mod_stepped(&rt, &host, &m_diag.m, |s| matches!(s, ModStatus::Running), 30),
        ModStatus::Running
    );

    let staged_old = host.stage(&old_wasm, &eng).unwrap();
    let swap_old_err = swap_staged_blocking(&rt, &host, &m_diag.m, staged_old)
        .expect_err("swapping @1 diagnostic module onto running @2 module must fail");
    assert!(
        swap_old_err.contains("core/ModuleFacts@1") && swap_old_err.contains("core/ModuleFactsReq@1"),
        "unexpected @1 swap error: {swap_old_err}"
    );

    let _ = rt.block_on(sup_cmd.ask(SupervisionCmd::Tick)).unwrap();
    let _ = rt.run_until_settled(2_000);
    let (_hdcl, diag_cli) = rt
        .add(
            ExtClientPlugin::<DiagInspectReq>(std::marker::PhantomData),
            "facts-diag",
        )
        .unwrap();
    let snap: DiagSnapshot = rt.block_on(diag_cli.ask(DiagInspectReq)).unwrap().unwrap().unwrap();
    let diag_entry = snap
        .module_facts
        .modules
        .get("facts-diag")
        .expect("facts-diag in core/ModuleFacts@2");
    assert_eq!(diag_entry.declared_version, "1.0.0");
    assert!(diag_entry.wasm_sha256.len() == 64 && diag_entry.memory_bytes > 0);
    let _ = host.unload(&m_diag.m, Duration::from_millis(50));

    // Optional import of `@1` sees `Status::Empty` and `Ok(None)`, never decoding `@2` bytes.
    #[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
    struct OldFactsStub {
        id: u32,
        name: String,
    }
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "core/ModuleFacts@1", key = ())]
    struct OldStateV1 {
        modules: BTreeMap<String, OldFactsStub>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "core/ModuleFactsReq@1", key = (), reply = Option<OldFactsStub>)]
    struct OldReqV1(String);

    struct OptOldClient;
    impl Plugin for OptOldClient {
        type Face = (Read<OldStateV1>, To<OldReqV1>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((
                s.import_optional_state::<OldStateV1>(()),
                s.import_message::<OldReqV1>(()),
            ))
        }
    }
    let (h_ol, (opt_old_read, opt_old_req)) = rt.add(OptOldClient, "opt-old").unwrap();
    assert_eq!(opt_old_read.status(), funga_stroma::Status::Empty);
    assert_eq!(opt_old_req.status(), funga_stroma::Status::Empty);
    assert_eq!(opt_old_read.get().unwrap(), None);
    let _ = opt_old_req;
    rt.remove(h_ol);
}

#[test]
fn observability_outside_txn_survives_rollback_and_grant_target_hygiene() {
    // Part 1: `publish_observability_outside_txn` survives handler `Err` rollback while handler
    // state writes and ordinary staged tells roll back.
    {
        let rt = Runtime::builder()
            .native_workers(2)
            .module_workers(1)
            .main_external(false)
            .build();

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "obs_rb/AppState@1", key = ())]
        struct AppState(u64);

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "obs_rb/ObsFact@1", key = ())]
        struct ObsFact(u64);

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "obs_rb/UpdateObs@1", key = (), reply = ())]
        struct UpdateObs(u64);

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "obs_rb/SideTell@1", key = (), reply = ())]
        struct SideTell(u64);

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "obs_rb/SideState@1", key = ())]
        struct SideState(u64);

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "obs_rb/FailingCmd@1", key = (), reply = u32)]
        struct FailingCmd;

        struct ObsRollbackPlugin;

        impl Plugin for ObsRollbackPlugin {
            type Face = (To<FailingCmd>, Read<AppState>, Read<SideState>, Read<ObsFact>);
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let app_st = s.state_with((), AppState(10));
                let side_st = s.state_with((), SideState(0));
                let obs_st = s.state_with((), ObsFact(0));
                let side_tx = s.message::<SideTell>(());
                let obs_tx = s.message::<UpdateObs>(());
                let cmd = s.message::<FailingCmd>(());

                s.group(side_st).on(side_tx, |m: In<SideTell>, st: &mut SideState| {
                    st.0 = st.0.saturating_add(m.0);
                });
                s.group(obs_st).on(obs_tx, |m: In<UpdateObs>, st: &mut ObsFact| {
                    st.0 = st.0.saturating_add(m.0);
                });

                async fn on_failing_cmd(
                    _m: In<FailingCmd>,
                    st: &mut AppState,
                    side_to: To<SideTell>,
                    obs_to: To<UpdateObs>,
                ) -> Result<Reply<u32>, String> {
                    st.0 = 999;
                    let _ = side_to.try_send(SideTell(77));
                    funga_stroma_core::seam::publish_observability_outside_txn(|| {
                        let _ = obs_to.try_send(UpdateObs(1));
                    });
                    Err("intentional handler failure".into())
                }

                s.group(app_st).on_with(cmd, on_failing_cmd, (side_tx, obs_tx));
                Ok((cmd, app_st.read_only(), side_st.read_only(), obs_st.read_only()))
            }
        }

        let (_hr2, (fail_cmd, app_read, side_read, obs_read)) = rt.add(ObsRollbackPlugin, "obs-rb-plug").unwrap();
        let call_res = rt.block_on(fail_cmd.ask(FailingCmd)).unwrap();
        assert!(
            matches!(call_res, Err(CallError::Failed(_))),
            "FailingCmd returned Err so caller must observe CallError::Failed, got {call_res:?}"
        );

        let dl = StdInstant::now() + Duration::from_secs(10);
        while obs_read.get().unwrap().unwrap().0 == 0 && StdInstant::now() < dl {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(app_read.get().unwrap(), Some(AppState(10)));
        assert_eq!(side_read.get().unwrap(), Some(SideState(0)));
        assert_eq!(obs_read.get().unwrap(), Some(ObsFact(1)));
        rt.shutdown();
    }

    // Part 2: `Grants::validate_grant_target` strict positive decimal `@<version>` rules.
    {
        let g = Grants::new(Arc::new(UserOnlyPolicy));
        let invalid_targets = [
            "ext/Foo",
            "ext/Foo@",
            "ext/Foo@0",
            "ext/Foo@00",
            "ext/Foo@01",
            "ext/Foo@1x",
            "ext/Foo@x1",
            "ext/Foo@+1",
            "ext/Foo@-1",
            "ext/Foo@1_0",
            "ext/Foo@1 ",
            "ext/Foo@ 1",
            "ext/Foo@4294967296",
            "ext/Foo@99999999999999999999",
            "ext/Foo@1@2",
            "/Foo@1",
            "ext/@1",
            "ext$bad/Foo@1",
        ];
        for bad in invalid_targets {
            assert!(
                g.try_grant("worker", bad, Dir::Read, None, "test").is_err(),
                "try_grant should reject invalid target `{bad}`"
            );
            assert!(
                g.try_grant_key("worker", bad, b"k", Dir::Read, None, "test").is_err(),
                "try_grant_key should reject invalid target `{bad}`"
            );
        }
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "$module/Foo@0", key = ())]
        struct BadVer0;
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "$module/Foo@01", key = ())]
        struct BadVer01;
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "$module/Foo@1x", key = ())]
        struct BadVer1x;
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "$module/Foo@1", key = ())]
        struct GoodVer1;
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "$module/Foo@4294967295", key = ())]
        struct GoodVerMax;

        assert!(Grants::qualify_module_kind::<BadVer0>("worker").is_err());
        assert!(Grants::qualify_module_kind::<BadVer01>("worker").is_err());
        assert!(Grants::qualify_module_kind::<BadVer1x>("worker").is_err());
        assert!(
            g.grant_module::<BadVer0>("caller", "worker", Dir::Read, None, "test")
                .is_err()
        );
        assert!(
            g.grant_module::<BadVer01>("caller", "worker", Dir::Read, None, "test")
                .is_err()
        );
        assert!(
            g.grant_module::<BadVer1x>("caller", "worker", Dir::Read, None, "test")
                .is_err()
        );
        assert_eq!(
            Grants::qualify_module_kind::<GoodVer1>("worker").unwrap(),
            "worker/Foo@1"
        );
        assert_eq!(
            Grants::qualify_module_kind::<GoodVerMax>("worker").unwrap(),
            "worker/Foo@4294967295"
        );
        assert!(g.try_grant("worker", "ext/Foo@1", Dir::Read, None, "test").is_ok());
        assert!(g.try_grant("worker", "ext/Foo@42", Dir::Read, None, "test").is_ok());
    }

    // Part 3: Direction-aware `Setup::fix_with_hint` (`Dir::Call` vs `Dir::Read`, no ungranted key leak).
    {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "sec/DualMsg@1", key = String, reply = u32)]
        struct SecMsg;

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
        #[state(name = "sec/DualState@1", key = String)]
        struct SecState(u32);

        struct SecExporter;
        impl Plugin for SecExporter {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                let m = s.message::<SecMsg>(Key::from("authorized-call-key"));
                s.actor(|_m: In<SecMsg>| -> Reply<u32> { Reply(1) }, m);
                s.export("sec/DualMsg@1", m);
                let st = s.state_with(Key::from("secret-read-key"), SecState(7));
                s.export("sec/DualState@1", st);
                Ok(())
            }
        }

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
        #[message(name = "sec/DualMsg@1", key = String, reply = String)]
        struct SecMsgWrongReply;

        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = "sec/DualState@1", key = String)]
        struct SecStateWrongType(String);

        let (rt, host, _eng, _arr, _sup) = new_stepped_env(7040);
        let (_hexp, ()) = rt.add(SecExporter, "sec-exp").unwrap();

        host.grants()
            .grant("dir-caller", "sec/DualMsg@1", Dir::Call, None, "test");

        struct CallHintCheck;
        impl Plugin for CallHintCheck {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                s.bind_grants_module("dir-caller");
                let _ = s.import_message::<SecMsgWrongReply>("missing");
                Ok(())
            }
        }
        let call_err = match rt.add(CallHintCheck, "call-check") {
            Ok(_) => panic!("shape mismatch on import_message must fail setup"),
            Err(e) => e,
        };
        assert!(
            call_err.to_string().contains("authorized-call-key"),
            "fix_with_hint on import_message must include granted Dir::Call key hint: {call_err}"
        );

        struct ReadNoLeakCheck;
        impl Plugin for ReadNoLeakCheck {
            type Face = ();
            fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
                s.bind_grants_module("dir-caller");
                let _ = s.import_state::<SecStateWrongType>("missing");
                Ok(())
            }
        }
        let read_err = match rt.add(ReadNoLeakCheck, "read-check") {
            Ok(_) => panic!("shape mismatch on import_state must fail setup"),
            Err(e) => e,
        };
        assert!(
            !read_err.to_string().contains("secret-read-key"),
            "fix_with_hint must not leak ungranted Dir::Read key: {read_err}"
        );
    }
}

#[test]
fn preload_grants_survive_failed_load_and_attach_to_next_load() {
    let guest_wasm = wasm("test-perm-guest");
    let rt = Runtime::stepped(0);
    let (_hc, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    let (_hb, _back) = rt.add(ExtBackendPlugin { host: host.clone() }, "ext-back").unwrap();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt_engine");
    let arr = Arrangement::for_runtime(&rt);
    let _ = rt.run_until_settled(2_000);

    host.grants()
        .grant_kind::<ReqFeedState>("worker-r2", Dir::Read, None, "test")
        .unwrap();
    host.grants()
        .grant("worker-r2", "core/Now@1", Dir::Service, None, "test");
    host.grants()
        .grant("worker-r2", "perm-guest/Cmd@1", Dir::Serve, None, "test");
    host.grants()
        .grant_kind::<OptBackendCall>("worker-r2", Dir::Call, Some(RateLimit::per_min(2)), "test")
        .unwrap();

    // Failed load 1a: missing `Dir::Serve` on `perm-guest/MixBatch@1`.
    let err1 = host
        .load(&guest_wasm, &eng, &arr, load_opts("worker-r2"))
        .err()
        .expect("load without MixBatch Serve grant must fail");
    assert!(
        err1.contains("perm-guest/MixBatch@1"),
        "expected MixBatch Serve refusal, got: {err1}"
    );
    // Failed load 1b: corrupt WASM bytes under the same name.
    assert!(
        host.load(b"\0asm\x01\0\0\0corrupt", &eng, &arr, load_opts("worker-r2"))
            .is_err(),
        "corrupt wasm must fail"
    );

    assert!(host.grants().is_granted("worker-r2", "ext/ReqFeed@1", Dir::Read));
    assert!(host.grants().is_granted("worker-r2", "ext/OptCall@1", Dir::Call));
    assert!(host.grants().is_granted("worker-r2", "core/Now@1", Dir::Service));
    assert!(host.grants().is_granted("worker-r2", "perm-guest/Cmd@1", Dir::Serve));

    host.grants()
        .grant("worker-r2", "perm-guest/MixBatch@1", Dir::Serve, None, "test");
    let loaded = host
        .load(&guest_wasm, &eng, &arr, load_opts("worker-r2"))
        .expect("load worker-r2 after adding MixBatch Serve");
    assert_eq!(
        wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Running), 40),
        ModStatus::Running
    );

    let (_hcl, cmd) = rt
        .add(ExtClientPlugin::<PermGuestCmd>(std::marker::PhantomData), "worker-r2")
        .unwrap();
    assert_eq!(
        ask_guest(&rt, &cmd, PermGuestCmd::BurstOptCalls { count: 3 }).unwrap(),
        PermGuestReply::Burst(BurstReport {
            allowed: 2,
            rate_limited: 1,
            ..Default::default()
        }),
        "pre-load grants must survive failed loads and attach with fresh rate counts"
    );
    let _ = host.unload(&loaded.m, Duration::from_millis(50));
}
