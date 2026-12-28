//! Module handler-group `Watch<S>` coalescing and revocation, host-authenticated
//! `Ctx::sender_module_name()` across sync/async/group/batch/keyed handlers and in-flight caller
//! unloads, native-vs-module `Batch<M>` sender attribution parity, and typed module grant helpers.
use funga_stroma::{
    Batch, CallError, Ctx, Emit, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To,
};
use funga_stroma_host::core_plugins::{CorePlugins, NowReq};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModShared, ModStatus};
use funga_stroma_host::perm::{Dir, Grants, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::wasm;
use std::sync::Arc;
use std::time::{Duration, Instant};
use test_group_types::{
    BatchObs, CallerCmd, CallerReply, ExtCfg, ExtEv, KeyedWho, NatBatchItem, SvcBatchItem, SvcGroupCall, SvcState,
    SvcWhoAsync, SvcWhoSync,
};

fn load_opts(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.to_string()),
        ..Default::default()
    }
}

fn wait_mod_real(host: &Host, m: &Arc<ModShared>, pred: impl Fn(&ModStatus) -> bool, timeout: Duration) -> ModStatus {
    let dl = Instant::now() + timeout;
    loop {
        let s = host.status(m);
        if pred(&s) {
            return s;
        }
        if Instant::now() >= dl {
            return s;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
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
        let _ = rt.run_until_settled(2_000);
        let s = host.status(m);
        if pred(&s) {
            return s;
        }
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    }
    host.status(m)
}

fn wait_until_real(pred: impl Fn() -> bool, timeout: Duration) -> bool {
    let dl = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= dl {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[derive(Debug, Clone, Copy, Message)]
#[message(name = "exthost/SetExtCfg@1", key = (), reply = ())]
struct SetExtCfg(u64);

#[derive(Debug, Clone, Copy, Message)]
#[message(name = "exthost/EmitExtEv@1", key = (), reply = ())]
struct EmitExtEv(u64);

struct ExtHostFace {
    set_cfg: To<SetExtCfg>,
    emit_ev: To<EmitExtEv>,
    cfg: Read<ExtCfg>,
}

struct ExtHostPlugin {
    initial_cfg: u64,
}

impl Plugin for ExtHostPlugin {
    type Face = ExtHostFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ExtHostFace, SetupError> {
        let cfg = s.state_with::<ExtCfg>((), ExtCfg(self.initial_cfg));
        let set_cfg = s.message::<SetExtCfg>(());
        s.group(cfg)
            .on(set_cfg, |m: In<SetExtCfg>, st: &mut ExtCfg| -> Reply<()> {
                st.0 = m.0;
                Reply(())
            });
        let ev = s.event::<ExtEv>(());
        let emit_ev = s.message::<EmitExtEv>(());
        s.actor(
            |m: In<EmitExtEv>, em: Emit<ExtEv>| -> Reply<()> {
                let _ = em.emit(ExtEv(m.0));
                Reply(())
            },
            (emit_ev, ev),
        );
        s.export("ext/Cfg@1", cfg.read_only());
        s.export("ext/Ev@1", ev.read_only());
        Ok(ExtHostFace {
            set_cfg,
            emit_ev,
            cfg: cfg.read_only(),
        })
    }
}

struct ServiceImports {
    state: Read<SvcState>,
    who_sync: To<SvcWhoSync>,
    who_async: To<SvcWhoAsync>,
    group_call: To<SvcGroupCall>,
    batch_item: To<SvcBatchItem>,
    keyed_who: To<KeyedWho>,
}

struct ServiceImportPlugin;
impl Plugin for ServiceImportPlugin {
    type Face = ServiceImports;
    fn build(self, _k: Key, s: &mut Setup) -> Result<ServiceImports, SetupError> {
        Ok(ServiceImports {
            state: s.import_state_from::<SvcState>("service", ()),
            who_sync: s.import_message_from::<SvcWhoSync>("service", ()),
            who_async: s.import_message_from::<SvcWhoAsync>("service", ()),
            group_call: s.import_message_from::<SvcGroupCall>("service", ()),
            batch_item: s.import_message_from::<SvcBatchItem>("service", ()),
            keyed_who: s.import_message_from::<KeyedWho>("service", "room-1"),
        })
    }
}

struct CallerImportPlugin(&'static str);
impl Plugin for CallerImportPlugin {
    type Face = To<CallerCmd>;
    fn build(self, _k: Key, s: &mut Setup) -> Result<To<CallerCmd>, SetupError> {
        Ok(s.import_message_from::<CallerCmd>(self.0, ()))
    }
}

#[test]
fn module_group_watch_coalesces_suppresses_equal_and_stops_on_revoke() {
    let rt = Runtime::builder().build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("core plugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);
    let (h_ext, ext) = rt.add(ExtHostPlugin { initial_cfg: 5 }, "ext").expect("ExtHostPlugin");

    host.grants()
        .grant_kind::<ExtCfg>("service", Dir::Read, None, "test")
        .expect("grant ExtCfg");
    host.grants()
        .grant_kind::<ExtEv>("service", Dir::Subscribe, None, "test")
        .expect("grant ExtEv");
    host.grants()
        .grant_kind::<NowReq>("service", Dir::Call, None, "test")
        .expect("grant NowReq");

    let svc_wasm = wasm("test-group-service");
    let svc_loaded = host
        .load(&svc_wasm, &eng, &arr, load_opts("service"))
        .expect("load service");
    let svc_mod = svc_loaded.m.clone();
    assert!(matches!(
        wait_mod_real(
            &host,
            &svc_mod,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));

    let (h_imp, imp) = rt.add(ServiceImportPlugin, ()).expect("ServiceImportPlugin");

    // 1. Initial Watch<ExtCfg> delivery inside module group.
    assert!(
        wait_until_real(
            || imp
                .state
                .get()
                .ok()
                .flatten()
                .is_some_and(|s| s.last_cfg == 5 && s.cfg_runs == 1),
            Duration::from_secs(10)
        ),
        "module group Watch<ExtCfg> did not receive initial value 5: {:?}",
        imp.state.get()
    );

    // 2. Equal-publish suppression on module group Watch.
    rt.block_on(ext.set_cfg.ask(SetExtCfg(5))).unwrap().unwrap();
    let eq_rep = rt
        .block_on(imp.group_call.ask(SvcGroupCall {
            label: "eq-check".into(),
            sleep_ms: 0,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(
        eq_rep.cfg_runs, 1,
        "equal publish must trigger no extra module group Watch runs"
    );

    // 3. Coalescing while module async group handler is busy: pause around 20 updates, or hold busy
    //    for 150ms while sending 20 updates and an event.
    imp.group_call
        .try_send(SvcGroupCall {
            label: "busy".into(),
            sleep_ms: 150,
        })
        .expect("tell busy");
    // Wait until the module processes the request into its sleep before sending the burst.
    std::thread::sleep(Duration::from_millis(20));
    for v in 10u64..=29 {
        rt.block_on(ext.set_cfg.ask(SetExtCfg(v))).unwrap().unwrap();
    }
    rt.block_on(ext.emit_ev.ask(EmitExtEv(42))).unwrap().unwrap();

    let after_rep = rt
        .block_on(imp.group_call.ask(SvcGroupCall {
            label: "done".into(),
            sleep_ms: 0,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(after_rep.last_cfg, 29, "module group sees latest value 29");
    assert!(
        after_rep.cfg_runs <= 3,
        "20 rapid state updates while module group is busy should coalesce (got cfg_runs={})",
        after_rep.cfg_runs
    );
    let st_done = imp.state.get().unwrap().unwrap();
    assert!(st_done.log.iter().any(|l| l == "cfg:5"));
    assert!(st_done.log.iter().any(|l| l == "cfg:29"));
    assert!(st_done.log.iter().any(|l| l == "ev:42"));
    assert!(st_done.log.iter().any(|l| l == "grp:done:<native>"));
    assert!(st_done.local_hits >= 5);

    // 4. Revoke optional Read grant on ExtCfg: module stays Running, sibling handlers keep working,
    //    and no post-revoke ExtCfg updates are delivered.
    let runs_before_revoke = st_done.cfg_runs;
    host.grants()
        .revoke_kind::<ExtCfg>("service", Dir::Read)
        .expect("revoke ExtCfg");
    for v in 100u64..=104 {
        rt.block_on(ext.set_cfg.ask(SetExtCfg(v))).unwrap().unwrap();
    }
    let post_rep = rt
        .block_on(imp.group_call.ask(SvcGroupCall {
            label: "after-revoke".into(),
            sleep_ms: 0,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(svc_mod.status(), ModStatus::Running);
    assert_eq!(post_rep.last_cfg, 29);
    let st_after_revoke = imp.state.get().unwrap().unwrap();
    assert_eq!(
        st_after_revoke.last_cfg, 29,
        "revoked module group received unauthorized state update"
    );
    assert_eq!(
        st_after_revoke.cfg_runs, runs_before_revoke,
        "revoked module group ran after Read grant revocation"
    );

    // 5. Clean unload hygiene.
    rt.remove(h_imp);
    let unload = host.unload(&svc_mod, Duration::from_secs(10)).expect("unload service");
    assert!(unload.slots_left.is_empty(), "leaked slots: {:?}", unload.slots_left);
    assert_eq!(unload.actors_left, 0, "leaked actors");
    assert_eq!(host.module_facts(&svc_mod).memory_bytes, 0, "leaked memory");
    let _ = ext.cfg.get();
    rt.remove(h_ext);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn sender_module_name_is_authenticated_across_sync_async_and_group_calls() {
    let rt = Runtime::builder().build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    let svc_wasm = wasm("test-group-service");
    let caller_wasm = wasm("test-group-caller");

    host.grants()
        .grant_kind::<NowReq>("service", Dir::Call, None, "test")
        .expect("grant NowReq");
    for caller in ["caller-a", "caller-b"] {
        host.grants()
            .grant_module::<SvcWhoSync>(caller, "service", Dir::Call, None, "test")
            .expect("grant sync");
        host.grants()
            .grant_module::<SvcWhoAsync>(caller, "service", Dir::Call, None, "test")
            .expect("grant async");
        host.grants()
            .grant_module::<SvcGroupCall>(caller, "service", Dir::Call, None, "test")
            .expect("grant group");
        host.grants()
            .grant_module_key::<KeyedWho>(caller, "service", &"room-1".to_string(), Dir::Call, None, "test")
            .expect("grant keyed");
    }

    let svc_mod = host
        .load(&svc_wasm, &eng, &arr, load_opts("service"))
        .expect("load service")
        .m;
    assert!(matches!(
        wait_mod_real(
            &host,
            &svc_mod,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));
    let mod_a = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-a"))
        .expect("load caller-a")
        .m;
    let mod_b = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-b"))
        .expect("load caller-b")
        .m;
    assert!(matches!(
        wait_mod_real(
            &host,
            &mod_a,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));
    assert!(matches!(
        wait_mod_real(
            &host,
            &mod_b,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));

    let (h_svc, svc) = rt.add(ServiceImportPlugin, ()).expect("svc imp");
    let (h_ca, ca) = rt.add(CallerImportPlugin("caller-a"), ()).expect("ca imp");
    let (h_cb, cb) = rt.add(CallerImportPlugin("caller-b"), ()).expect("cb imp");

    // 1. Sync standalone handler: caller-a, caller-b, and native caller.
    let wa = rt.block_on(ca.ask(CallerCmd::CallSync)).unwrap().unwrap();
    let wb = rt.block_on(cb.ask(CallerCmd::CallSync)).unwrap().unwrap();
    let wn = rt.block_on(svc.who_sync.ask(SvcWhoSync)).unwrap().unwrap();
    match wa {
        CallerReply::Who(w) => {
            assert_eq!(w.before_await.as_deref(), Some("caller-a"));
            assert_eq!(w.after_await.as_deref(), Some("caller-a"));
            assert_eq!(w.try_after, Ok(Some("caller-a".into())));
            assert_eq!(w.self_name, "service");
        }
        other => panic!("unexpected caller-a sync reply: {other:?}"),
    }
    match wb {
        CallerReply::Who(w) => {
            assert_eq!(w.before_await.as_deref(), Some("caller-b"));
            assert_eq!(w.after_await.as_deref(), Some("caller-b"));
            assert_eq!(w.try_after, Ok(Some("caller-b".into())));
        }
        other => panic!("unexpected caller-b sync reply: {other:?}"),
    }
    assert_eq!(wn.before_await, None);
    assert_eq!(wn.after_await, None);
    assert_eq!(wn.try_after, Ok(None));

    // 2. Async handler across .await with concurrent interleaved callers.
    let who_async = svc.who_async;
    let (ra, rb, rn) = rt
        .block_on(async move {
            let fa = ca.ask(CallerCmd::CallAsync(60));
            let fb = cb.ask(CallerCmd::CallAsync(0));
            let fnat = who_async.ask(SvcWhoAsync { sleep_ms: 0 });
            (fa.await, fb.await, fnat.await)
        })
        .unwrap();
    match ra.unwrap() {
        CallerReply::Who(w) => {
            assert_eq!(w.before_await.as_deref(), Some("caller-a"));
            assert_eq!(w.after_await.as_deref(), Some("caller-a"));
            assert_eq!(w.try_after, Ok(Some("caller-a".into())));
        }
        other => panic!("unexpected caller-a async reply: {other:?}"),
    }
    match rb.unwrap() {
        CallerReply::Who(w) => {
            assert_eq!(w.before_await.as_deref(), Some("caller-b"));
            assert_eq!(w.after_await.as_deref(), Some("caller-b"));
            assert_eq!(w.try_after, Ok(Some("caller-b".into())));
        }
        other => panic!("unexpected caller-b async reply: {other:?}"),
    }
    let rn = rn.unwrap();
    assert_eq!(rn.before_await, None);
    assert_eq!(rn.after_await, None);
    assert_eq!(rn.try_after, Ok(None));

    // 3. Async handler group across .await.
    let group_call = svc.group_call;
    let (ga, gb, gn) = rt
        .block_on(async move {
            let fa = ca.ask(CallerCmd::CallGroup("from-a".into(), 30));
            let fb = cb.ask(CallerCmd::CallGroup("from-b".into(), 0));
            let fnat = group_call.ask(SvcGroupCall {
                label: "from-native".into(),
                sleep_ms: 0,
            });
            (fa.await, fb.await, fnat.await)
        })
        .unwrap();
    match ga.unwrap() {
        CallerReply::Group(g) => {
            assert_eq!(g.sender_before.as_deref(), Some("caller-a"));
            assert_eq!(g.sender_after.as_deref(), Some("caller-a"));
            assert_eq!(g.try_sender_after, Ok(Some("caller-a".into())));
        }
        other => panic!("unexpected caller-a group reply: {other:?}"),
    }
    match gb.unwrap() {
        CallerReply::Group(g) => {
            assert_eq!(g.sender_before.as_deref(), Some("caller-b"));
            assert_eq!(g.sender_after.as_deref(), Some("caller-b"));
            assert_eq!(g.try_sender_after, Ok(Some("caller-b".into())));
        }
        other => panic!("unexpected caller-b group reply: {other:?}"),
    }
    let gn = gn.unwrap();
    assert_eq!(gn.sender_before, None);
    assert_eq!(gn.sender_after, None);
    assert_eq!(gn.try_sender_after, Ok(None));

    // 4. Keyed slot ($module/KeyedWho@1 key "room-1").
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::CallKeyed)).unwrap().unwrap(),
        CallerReply::Keyed(Some("caller-a".into()))
    );
    assert_eq!(
        rt.block_on(cb.ask(CallerCmd::CallKeyed)).unwrap().unwrap(),
        CallerReply::Keyed(Some("caller-b".into()))
    );
    assert_eq!(rt.block_on(svc.keyed_who.ask(KeyedWho)).unwrap().unwrap(), None);

    rt.remove(h_cb);
    rt.remove(h_ca);
    rt.remove(h_svc);
    let _ = host.unload(&mod_b, Duration::from_secs(10)).unwrap();
    let _ = host.unload(&mod_a, Duration::from_secs(10)).unwrap();
    let _ = host.unload(&svc_mod, Duration::from_secs(10)).unwrap();
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn sender_module_name_survives_caller_unload_while_in_flight() {
    let rt = Runtime::stepped(6003);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    host.grants()
        .grant_kind::<NowReq>("service", Dir::Call, None, "stepped-test")
        .expect("grant NowReq");
    host.grants()
        .grant_module::<SvcWhoSync>("caller-a", "service", Dir::Call, None, "stepped-test")
        .expect("grant sync");
    host.grants()
        .grant_module::<SvcGroupCall>("caller-a", "service", Dir::Call, None, "stepped-test")
        .expect("grant group");
    host.grants()
        .grant_module::<SvcGroupCall>("caller-b", "service", Dir::Call, None, "stepped-test")
        .expect("grant group b");

    let svc_wasm = wasm("test-group-service");
    let caller_wasm = wasm("test-group-caller");
    let svc_mod = host
        .load(&svc_wasm, &eng, &arr, load_opts("service"))
        .expect("load service")
        .m;
    assert!(matches!(
        wait_mod_stepped(&rt, &host, &svc_mod, |s| matches!(s, ModStatus::Running), 40),
        ModStatus::Running
    ));
    let mod_a = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-a"))
        .expect("load caller-a")
        .m;
    let mod_b = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-b"))
        .expect("load caller-b")
        .m;
    assert!(matches!(
        wait_mod_stepped(&rt, &host, &mod_a, |s| matches!(s, ModStatus::Running), 40),
        ModStatus::Running
    ));
    assert!(matches!(
        wait_mod_stepped(&rt, &host, &mod_b, |s| matches!(s, ModStatus::Running), 40),
        ModStatus::Running
    ));

    let (h_svc, svc) = rt.add(ServiceImportPlugin, ()).expect("svc imp");
    let (h_ca, ca) = rt.add(CallerImportPlugin("caller-a"), ()).expect("ca imp");
    let (h_cb, cb) = rt.add(CallerImportPlugin("caller-b"), ()).expect("cb imp");
    let _ = rt.run_until_settled(5_000);

    let wa = rt.block_on(ca.ask(CallerCmd::CallSync)).unwrap().unwrap();
    assert!(matches!(
        wa,
        CallerReply::Who(ref w) if w.before_await.as_deref() == Some("caller-a")
            && w.try_after == Ok(Some("caller-a".into()))
    ));

    // Hold service group busy for 50ms from caller-a, queue a call from caller-b behind it, then
    // unload caller-b before the 50ms sleep completes.
    ca.try_send(CallerCmd::CallGroup("hold-a".into(), 50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    cb.try_send(CallerCmd::CallGroup("queued-b".into(), 0)).unwrap();
    let _ = rt.run_until_settled(2_000);
    {
        let h = host.clone();
        let m = mod_b.clone();
        let _ = rt.block_on(async move { h.unload_async(&m).await }).unwrap().unwrap();
    }
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);

    let st = svc.state.get().unwrap().unwrap();
    assert!(
        st.log.iter().any(|l| l == "grp:hold-a:caller-a"),
        "missing hold-a in log: {:?}",
        st.log
    );
    assert!(
        st.log.iter().any(|l| l == "grp:queued-b:caller-b"),
        "unloaded caller-b lost its authenticated sender name: log={:?}",
        st.log
    );

    rt.remove(h_cb);
    rt.remove(h_ca);
    rt.remove(h_svc);
    {
        let h = host.clone();
        let ma = mod_a.clone();
        let ms = svc_mod.clone();
        rt.block_on(async move {
            let _ = h.unload_async(&ma).await;
            let _ = h.unload_async(&ms).await;
        })
        .unwrap();
    }
    rt.remove(h_core);
    let _ = rt.run_until_settled(5_000);
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn batch_sender_identity_matches_between_native_and_module() {
    #[derive(Debug, Clone, Copy, Message)]
    #[message(name = "batch/NatDelay@1", key = (), reply = ())]
    struct NatDelay(u64);

    #[derive(Debug, Clone, Copy, Message)]
    #[message(name = "batch/NatHold@1", key = (), reply = ())]
    struct NatHold(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "batch/NatBatchState@1", key = ())]
    struct NatBatchState {
        obs: Vec<BatchObs>,
    }

    async fn on_nat_delay(m: In<NatDelay>) -> Result<Reply<()>, CallError> {
        if m.0 > 0 {
            funga_stroma::sleep(Duration::from_millis(m.0)).await?;
        }
        Ok(Reply(()))
    }

    async fn on_nat_hold(m: In<NatHold>, _st: &mut NatBatchState, delay: To<NatDelay>) -> Result<Reply<()>, CallError> {
        if m.0 > 0 {
            delay.ask(NatDelay(m.0)).await?;
        }
        Ok(Reply(()))
    }

    fn on_nat_batch(batch: Batch<NatBatchItem>, st: &mut NatBatchState, ctx: Ctx) -> Result<(), CallError> {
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
        st.obs.push(BatchObs {
            labels,
            sender,
            try_sender,
        });
        Ok(())
    }

    struct NatBatchFace {
        hold: To<NatHold>,
        batch: To<NatBatchItem>,
        state: Read<NatBatchState>,
    }

    struct NatBatchPlugin;
    impl Plugin for NatBatchPlugin {
        type Face = NatBatchFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<NatBatchFace, SetupError> {
            let delay = s.private_message::<NatDelay>(());
            s.actor(on_nat_delay, delay);
            let hold = s.message::<NatHold>(());
            let batch = s.message::<NatBatchItem>(());
            let state = s.state::<NatBatchState>(());
            s.group(state).on_with(hold, on_nat_hold, delay).on(batch, on_nat_batch);
            s.export("nat/BatchItem@1", batch);
            Ok(NatBatchFace {
                hold,
                batch,
                state: state.read_only(),
            })
        }
    }

    let rt = Runtime::stepped(6099);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);
    let (h_nat, nat) = rt.add(NatBatchPlugin, "nat-batch").expect("NatBatchPlugin");

    host.grants()
        .grant_kind::<NowReq>("service", Dir::Call, None, "batch-test")
        .expect("grant NowReq");
    for caller in ["caller-a", "caller-b"] {
        host.grants()
            .grant_module::<SvcBatchItem>(caller, "service", Dir::Call, None, "batch-test")
            .expect("grant SvcBatchItem");
        host.grants()
            .grant_kind::<NatBatchItem>(caller, Dir::Call, None, "batch-test")
            .expect("grant NatBatchItem");
    }

    let svc_wasm = wasm("test-group-service");
    let caller_wasm = wasm("test-group-caller");
    let svc_mod = host
        .load(&svc_wasm, &eng, &arr, load_opts("service"))
        .expect("load service")
        .m;
    let mod_a = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-a"))
        .expect("load caller-a")
        .m;
    let mod_b = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-b"))
        .expect("load caller-b")
        .m;
    for (label, m) in [("service", &svc_mod), ("caller-a", &mod_a), ("caller-b", &mod_b)] {
        assert_eq!(
            wait_mod_stepped(&rt, &host, m, |s| matches!(s, ModStatus::Running), 60),
            ModStatus::Running,
            "{label} did not reach Running"
        );
    }

    let (h_svc, svc) = rt.add(ServiceImportPlugin, ()).expect("svc imp");
    let (h_ca, ca) = rt.add(CallerImportPlugin("caller-a"), ()).expect("ca imp");
    let (h_cb, cb) = rt.add(CallerImportPlugin("caller-b"), ()).expect("cb imp");
    let _ = rt.run_until_settled(5_000);

    // Part A: module service Batch<SvcBatchItem>.
    host.pause(&svc_mod);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendSvcBatch(vec!["a1".into(), "a2".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    host.resume(&svc_mod);
    let _ = rt.advance_by(Duration::from_millis(10), 5_000);
    let _ = rt.run_until_settled(5_000);

    host.pause(&svc_mod);
    svc.batch_item
        .try_send(SvcBatchItem {
            label: "n1".into(),
            fail_on_err: false,
        })
        .unwrap();
    svc.batch_item
        .try_send(SvcBatchItem {
            label: "n2".into(),
            fail_on_err: false,
        })
        .unwrap();
    host.resume(&svc_mod);
    let _ = rt.advance_by(Duration::from_millis(10), 5_000);
    let _ = rt.run_until_settled(5_000);

    host.pause(&svc_mod);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendSvcBatch(vec!["mix-a".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    assert_eq!(
        rt.block_on(cb.ask(CallerCmd::SendSvcBatch(vec!["mix-b".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    host.resume(&svc_mod);
    let _ = rt.advance_by(Duration::from_millis(10), 5_000);
    let _ = rt.run_until_settled(5_000);

    host.pause(&svc_mod);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendSvcBatch(vec!["mix-wa".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    svc.batch_item
        .try_send(SvcBatchItem {
            label: "mix-wn".into(),
            fail_on_err: false,
        })
        .unwrap();
    host.resume(&svc_mod);
    let _ = rt.advance_by(Duration::from_millis(10), 5_000);
    let _ = rt.run_until_settled(5_000);

    host.pause(&svc_mod);
    let fa = ca.ask(CallerCmd::AskSvcBatch {
        label: "fail-a".into(),
        fail_on_err: true,
    });
    let _ = rt.run_until_settled(2_000);
    let fnat = svc.batch_item.ask(SvcBatchItem {
        label: "fail-n".into(),
        fail_on_err: true,
    });
    host.resume(&svc_mod);
    let _ = rt.advance_by(Duration::from_millis(10), 5_000);
    let _ = rt.run_until_settled(5_000);
    let wasm_mixed_err_pair = rt.block_on(async move { (fa.await, fnat.await) }).unwrap();
    assert!(
        matches!(wasm_mixed_err_pair.0.as_ref().unwrap(), CallerReply::Err(s) if s.contains("mixed-sender")),
        "module caller-a must see mixed-sender CallError::Failed, got {:?}",
        wasm_mixed_err_pair.0
    );
    assert!(
        matches!(wasm_mixed_err_pair.1, Err(CallError::Failed(ref s)) if s.contains("mixed-sender")),
        "native caller on module mixed batch must see CallError::Failed, got {:?}",
        wasm_mixed_err_pair.1
    );

    let wasm_obs = svc.state.get().unwrap().unwrap().batch_obs;

    // Part B: native plugin Batch<NatBatchItem> across the same five scenarios.
    nat.hold.try_send(NatHold(50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendNatBatch(vec!["a1".into(), "a2".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);

    nat.hold.try_send(NatHold(50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    nat.batch
        .try_send(NatBatchItem {
            label: "n1".into(),
            fail_on_err: false,
        })
        .unwrap();
    nat.batch
        .try_send(NatBatchItem {
            label: "n2".into(),
            fail_on_err: false,
        })
        .unwrap();
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);

    nat.hold.try_send(NatHold(50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendNatBatch(vec!["mix-a".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    assert_eq!(
        rt.block_on(cb.ask(CallerCmd::SendNatBatch(vec!["mix-b".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);

    nat.hold.try_send(NatHold(50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::SendNatBatch(vec!["mix-wa".into()])))
            .unwrap()
            .unwrap(),
        CallerReply::Ack
    );
    nat.batch
        .try_send(NatBatchItem {
            label: "mix-wn".into(),
            fail_on_err: false,
        })
        .unwrap();
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);

    nat.hold.try_send(NatHold(50)).unwrap();
    let _ = rt.run_until_settled(2_000);
    let fa_nat = ca.ask(CallerCmd::AskNatBatch {
        label: "fail-a".into(),
        fail_on_err: true,
    });
    let _ = rt.run_until_settled(2_000);
    let fnat_nat = nat.batch.ask(NatBatchItem {
        label: "fail-n".into(),
        fail_on_err: true,
    });
    let _ = rt.advance_by(Duration::from_millis(60), 5_000);
    let _ = rt.run_until_settled(5_000);
    let nat_mixed_err_pair = rt.block_on(async move { (fa_nat.await, fnat_nat.await) }).unwrap();
    assert!(
        matches!(nat_mixed_err_pair.0.as_ref().unwrap(), CallerReply::Err(s) if s.contains("mixed-sender")),
        "module caller-a on native mixed batch must see CallError::Failed, got {:?}",
        nat_mixed_err_pair.0
    );
    assert!(
        matches!(nat_mixed_err_pair.1, Err(CallError::Failed(ref s)) if s.contains("mixed-sender")),
        "native caller on native mixed batch must see CallError::Failed, got {:?}",
        nat_mixed_err_pair.1
    );

    let nat_obs = nat.state.get().unwrap().unwrap().obs;

    for (host_name, obs) in [("WASM", &wasm_obs), ("Native", &nat_obs)] {
        assert_eq!(obs.len(), 4, "{host_name} expected 4 batch observations, got {obs:?}");
        assert_eq!(obs[0].labels, vec!["a1", "a2"], "{host_name} obs[0]");
        assert_eq!(obs[0].sender.as_deref(), Some("caller-a"), "{host_name} obs[0]");
        assert_eq!(obs[0].try_sender, Ok(Some("caller-a".into())), "{host_name} obs[0]");
        assert_eq!(obs[1].labels, vec!["n1", "n2"], "{host_name} obs[1]");
        assert_eq!(obs[1].sender, None, "{host_name} obs[1]");
        assert_eq!(obs[1].try_sender, Ok(None), "{host_name} obs[1]");
        assert_eq!(obs[2].labels, vec!["mix-a", "mix-b"], "{host_name} obs[2]");
        assert_eq!(obs[2].sender, None, "{host_name} obs[2]");
        assert!(
            matches!(obs[2].try_sender, Err(ref e) if e.contains("mixed-sender")),
            "{host_name} obs[2] fails closed on mixed module batch, got {:?}",
            obs[2].try_sender
        );
        assert_eq!(obs[3].labels, vec!["mix-wa", "mix-wn"], "{host_name} obs[3]");
        assert_eq!(obs[3].sender, None, "{host_name} obs[3]");
        assert!(
            matches!(obs[3].try_sender, Err(ref e) if e.contains("mixed-sender")),
            "{host_name} obs[3] fails closed on mixed module/native batch, got {:?}",
            obs[3].try_sender
        );
    }
    assert_eq!(
        wasm_obs, nat_obs,
        "module and native Batch<M> observations must match identically"
    );

    rt.remove(h_cb);
    rt.remove(h_ca);
    rt.remove(h_svc);
    rt.remove(h_nat);
    {
        let h = host.clone();
        let ma = mod_a.clone();
        let mb = mod_b.clone();
        let ms = svc_mod.clone();
        rt.block_on(async move {
            let _ = h.unload_async(&mb).await;
            let _ = h.unload_async(&ma).await;
            let _ = h.unload_async(&ms).await;
        })
        .unwrap();
    }
    rt.remove(h_core);
    let _ = rt.run_until_settled(5_000);
    assert!(rt.check_invariants().is_empty());
}

#[test]
fn typed_module_grant_helpers_qualify_enforce_and_refuse_invalid_kinds() {
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "ext/Keyed@1", key = Key, reply = ())]
    struct ExtKeyed;

    let g = Grants::new(Arc::new(UserOnlyPolicy));

    assert_eq!(
        Grants::qualify_module_kind::<SvcWhoSync>("crypto").unwrap(),
        "crypto/SvcWhoSync@1"
    );
    assert_eq!(
        Grants::qualify_module_kind::<KeyedWho>("crypto").unwrap(),
        "crypto/KeyedWho@1"
    );

    // Already-qualified kinds are rejected by grant_module / grant_module_key / revoke_module*.
    assert!(
        g.grant_module::<ExtCfg>("caller", "crypto", Dir::Read, None, "test")
            .is_err()
    );
    assert!(
        g.grant_module_key::<ExtKeyed>("caller", "ext", &Key::from("main"), Dir::Call, None, "test")
            .is_err()
    );
    assert!(g.revoke_module::<ExtCfg>("caller", "crypto", Dir::Read).is_err());
    assert!(
        g.revoke_module_key::<ExtKeyed>("caller", "ext", &Key::from("main"), Dir::Call)
            .is_err()
    );
    // Relative / $module/ kinds are rejected by grant_kind / grant_kind_key.
    assert!(g.grant_kind::<SvcWhoSync>("caller", Dir::Call, None, "test").is_err());
    assert!(g.grant_kind::<KeyedWho>("caller", Dir::Call, None, "test").is_err());
    assert!(
        g.grant_kind_key::<KeyedWho>("caller", &"room-1".to_string(), Dir::Call, None, "test")
            .is_err()
    );
    // Invalid exporter names are rejected without installing grants.
    assert!(
        g.grant_module::<SvcWhoSync>("caller", "", Dir::Call, None, "test")
            .is_err()
    );
    assert!(
        g.grant_module::<SvcWhoSync>("caller", "a/b", Dir::Call, None, "test")
            .is_err()
    );
    assert!(
        g.grant_module::<SvcWhoSync>("caller", "a\0b", Dir::Call, None, "test")
            .is_err()
    );
    assert!(!g.is_granted("caller", "crypto/ExtCfg@1", Dir::Read));
    assert!(!g.is_granted("caller", "ext/Cfg@1", Dir::Read));
    assert!(!g.is_granted("caller", "SvcWhoSync@1", Dir::Call));

    // End-to-end enforcement of grant_module, revoke_module, grant_module_key, revoke_module_key.
    let rt = Runtime::builder().build();
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt engine");
    let arr = Arrangement::for_runtime(&rt);

    let svc_wasm = wasm("test-group-service");
    let caller_wasm = wasm("test-group-caller");
    let svc_mod = host
        .load(&svc_wasm, &eng, &arr, load_opts("service"))
        .expect("load service")
        .m;
    assert!(matches!(
        wait_mod_real(
            &host,
            &svc_mod,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));

    assert_eq!(
        host.grants()
            .grant_module::<SvcWhoSync>("caller-a", "service", Dir::Call, None, "test")
            .unwrap(),
        "service/SvcWhoSync@1"
    );
    assert_eq!(
        host.grants()
            .grant_module_key::<KeyedWho>("caller-a", "service", &"room-1".to_string(), Dir::Call, None, "test",)
            .unwrap(),
        "service/KeyedWho@1"
    );

    let mod_a = host
        .load(&caller_wasm, &eng, &arr, load_opts("caller-a"))
        .expect("load caller-a")
        .m;
    assert!(matches!(
        wait_mod_real(
            &host,
            &mod_a,
            |s| matches!(s, ModStatus::Running),
            Duration::from_secs(10)
        ),
        ModStatus::Running
    ));
    let (h_ca, ca) = rt.add(CallerImportPlugin("caller-a"), ()).expect("ca");

    assert!(matches!(
        rt.block_on(ca.ask(CallerCmd::CallSync)).unwrap().unwrap(),
        CallerReply::Who(ref w) if w.after_await.as_deref() == Some("caller-a")
    ));
    assert_eq!(
        rt.block_on(ca.ask(CallerCmd::CallKeyed)).unwrap().unwrap(),
        CallerReply::Keyed(Some("caller-a".into()))
    );
    assert!(matches!(
        rt.block_on(ca.ask(CallerCmd::CallAsync(0))).unwrap().unwrap(),
        CallerReply::Err(ref s) if s.contains("refused") || s.contains("grant") || s.contains("denied")
    ));

    host.grants()
        .revoke_module::<SvcWhoSync>("caller-a", "service", Dir::Call)
        .unwrap();
    host.grants()
        .revoke_module_key::<KeyedWho>("caller-a", "service", &"room-1".to_string(), Dir::Call)
        .unwrap();
    assert!(matches!(
        rt.block_on(ca.ask(CallerCmd::CallSync)).unwrap().unwrap(),
        CallerReply::Err(_)
    ));
    assert!(matches!(
        rt.block_on(ca.ask(CallerCmd::CallKeyed)).unwrap().unwrap(),
        CallerReply::Err(_)
    ));

    rt.remove(h_ca);
    let _ = host.unload(&mod_a, Duration::from_secs(10)).unwrap();
    let _ = host.unload(&svc_mod, Duration::from_secs(10)).unwrap();
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}
