//! Native handler semantics and lifecycle: async groups, equal-publish no-op,
//! setup errors and rollback, `Config<T>`, log retention, cross-runtime handle refusal,
//! private-message refusal, large deadlines, `Setup::after`, named timers, and failed init.

use funga_stroma::{
    ActorRef, CallError, Config, Ctx, Emit, Event, FamilySlot, In, Key, LogRead, LogSlot, Message, Out, Plugin, Read,
    RefusalReason, Reply, Runtime, SettleOutcome, Setup, SetupError, State, StateSlot, Status, To, Watch,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

// Async group handlers: serialized execution and atomic rollback on mid-wait abort

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ag/State@1", key = ())]
struct AsyncGroupState {
    val: u32,
    log: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ag/Inc@1", key = (), reply = u32)]
struct AsyncGroupInc {
    delta: u32,
    sleep_ms: u64,
    fail_after_sleep: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ag/Delay@1", key = (), reply = ())]
struct AsyncGroupDelay(u64);

async fn on_delay(m: In<AsyncGroupDelay>) -> Result<Reply<()>, CallError> {
    if m.0 > 0 {
        funga_stroma::sleep(Duration::from_millis(m.0)).await?;
    }
    Ok(Reply(()))
}

async fn on_async_inc(
    m: In<AsyncGroupInc>,
    st: &mut AsyncGroupState,
    delay: To<AsyncGroupDelay>,
) -> Result<Reply<u32>, CallError> {
    let req = m.into_inner();
    st.val = st.val.wrapping_add(req.delta);
    st.log.push(st.val);
    if req.sleep_ms > 0 {
        delay.ask(AsyncGroupDelay(req.sleep_ms)).await?;
    }
    if req.fail_after_sleep {
        return Err(CallError::Failed("abort mid-wait".into()));
    }
    Ok(Reply(st.val))
}

struct AsyncGroupPlugin;
struct AsyncGroupFace {
    st: Read<AsyncGroupState>,
    inc: To<AsyncGroupInc>,
}
impl Plugin for AsyncGroupPlugin {
    type Face = AsyncGroupFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<AsyncGroupFace, SetupError> {
        let st = s.state::<AsyncGroupState>(());
        let inc = s.message::<AsyncGroupInc>(());
        let delay = s.private_message::<AsyncGroupDelay>(());
        s.actor(on_delay, delay);
        s.group(st).on_with(inc, on_async_inc, delay);
        Ok(AsyncGroupFace {
            st: st.read_only(),
            inc,
        })
    }
}

#[test]
fn async_group_handlers_serialize_and_roll_back_on_abort() {
    let rt = Runtime::builder().native_workers(4).module_workers(0).build();
    let (h, f) = rt.add(AsyncGroupPlugin, ()).expect("mount AsyncGroupPlugin");

    // 12 overlapping requests across 4 threads serialize strictly 1..=12.
    let bar = Arc::new(Barrier::new(12));
    let mut jhs = Vec::new();
    for _ in 0..12 {
        let inc = f.inc;
        let bar_c = bar.clone();
        let rt_c = rt.clone();
        jhs.push(std::thread::spawn(move || {
            bar_c.wait();
            rt_c.block_on(inc.ask(AsyncGroupInc {
                delta: 1,
                sleep_ms: 4,
                fail_after_sleep: false,
            }))
            .unwrap()
            .unwrap()
        }));
    }
    let mut replies: Vec<u32> = jhs.into_iter().map(|j| j.join().unwrap()).collect();
    replies.sort();
    assert_eq!(replies, (1..=12).collect::<Vec<u32>>());
    let st = f.st.get().unwrap().unwrap();
    assert_eq!(st.val, 12);
    assert_eq!(st.log, (1..=12).collect::<Vec<u32>>());

    // Mid-wait Err leaves host-owned state unchanged.
    let err_res = rt
        .block_on(f.inc.ask(AsyncGroupInc {
            delta: 999,
            sleep_ms: 5,
            fail_after_sleep: true,
        }))
        .unwrap();
    assert!(matches!(err_res, Err(CallError::Failed(_))));
    assert_eq!(f.st.get().unwrap().unwrap().val, 12);

    // Mid-wait cancellation (removing plugin while suspended) leaves caller with Stopped/Gone.
    let inc_c = f.inc;
    let rt_c = rt.clone();
    let waiter = std::thread::spawn(move || {
        rt_c.block_on(inc_c.ask(AsyncGroupInc {
            delta: 777,
            sleep_ms: 500,
            fail_after_sleep: false,
        }))
        .unwrap()
    });
    std::thread::sleep(Duration::from_millis(25));
    rt.remove(h);
    let cancel_res = waiter.join().unwrap();
    assert!(
        matches!(cancel_res, Err(CallError::Stopped | CallError::Gone(_))),
        "cancelled mid-wait caller must receive Stopped/Gone, got {cancel_res:?}"
    );
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Equal publish is a no-op and breaks mutual-watch livelock

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "eq/Ping@1", key = ())]
struct PingVal(u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "eq/Pong@1", key = ())]
struct PongVal(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "eq/SetPing@1", key = ())]
struct SetPing(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "eq/SetPong@1", key = ())]
struct SetPong(u32);

fn set_ping(m: In<SetPing>, st: &mut PingVal) {
    st.0 = m.0;
}

fn set_pong(m: In<SetPong>, st: &mut PongVal) {
    st.0 = m.0;
}

fn watch_ping(p: Watch<PingVal>, set_pong_to: To<SetPong>, runs: Config<Arc<AtomicU32>>) {
    runs.fetch_add(1, Ordering::Relaxed);
    let _ = set_pong_to.try_send(SetPong(p.0.min(3)));
}

fn watch_pong(q: Watch<PongVal>, set_ping_to: To<SetPing>, runs: Config<Arc<AtomicU32>>) {
    runs.fetch_add(1, Ordering::Relaxed);
    let _ = set_ping_to.try_send(SetPing(q.0.min(3)));
}

struct MutualWatchPlugin {
    ping_runs: Arc<AtomicU32>,
    pong_runs: Arc<AtomicU32>,
}
struct MutualWatchFace {
    ping: Read<PingVal>,
    set_ping: To<SetPing>,
}
impl Plugin for MutualWatchPlugin {
    type Face = MutualWatchFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<MutualWatchFace, SetupError> {
        s.without_pass();
        let ping = s.state::<PingVal>(());
        let pong = s.state::<PongVal>(());
        let set_ping_to = s.message::<SetPing>(());
        let set_pong_to = s.message::<SetPong>(());
        s.group(ping).on(set_ping_to, set_ping);
        s.group(pong).on(set_pong_to, set_pong);
        s.actor(watch_ping, (ping, set_pong_to, self.ping_runs));
        s.actor(watch_pong, (pong, set_ping_to, self.pong_runs));
        Ok(MutualWatchFace {
            ping: ping.read_only(),
            set_ping: set_ping_to,
        })
    }
}

#[test]
fn equal_publish_is_a_noop_and_breaks_mutual_watch_livelock() {
    let rt = Runtime::stepped(404);
    let pr = Arc::new(AtomicU32::new(0));
    let qr = Arc::new(AtomicU32::new(0));
    let (h, f) = rt
        .add(
            MutualWatchPlugin {
                ping_runs: pr.clone(),
                pong_runs: qr.clone(),
            },
            (),
        )
        .expect("mount MutualWatchPlugin");
    assert!(rt.run_until_settled(500).is_settled());

    f.set_ping.try_send(SetPing(3)).unwrap();
    let out = rt.run_until_settled(500);
    assert!(
        matches!(out, SettleOutcome::Settled { steps, .. } if steps < 100),
        "mutual watch cycle must settle in finite steps via equal-publish no-op: {out:?}"
    );
    assert!(rt.noop_publishes() > 0);

    let v_before = f.ping.meta().unwrap().version;
    let r_before = pr.load(Ordering::Relaxed);
    let noop_before = rt.noop_publishes();
    f.set_ping.try_send(SetPing(3)).unwrap();
    assert!(rt.run_until_settled(200).is_settled());
    assert_eq!(
        f.ping.meta().unwrap().version,
        v_before,
        "equal publish must not bump version"
    );
    assert_eq!(
        pr.load(Ordering::Relaxed),
        r_before,
        "equal publish must not wake Watch"
    );
    assert!(rt.noop_publishes() > noop_before);

    rt.remove(h);
    assert!(rt.run_until_settled(200).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Dual writer fails setup; derived state is ready immediately when rt.add returns

#[test]
fn dual_writer_fails_setup_and_derived_state_is_ready_immediately() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    struct DualVal(u32);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    struct SetA(u32);
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    struct SetB(u32);
    fn write_a(m: In<SetA>) -> Out<DualVal> {
        Out(DualVal(m.0))
    }
    fn write_b(m: In<SetB>) -> Out<DualVal> {
        Out(DualVal(m.0))
    }
    struct DualPlugin;
    impl Plugin for DualPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let v = s.state::<DualVal>(());
            let a = s.message::<SetA>(());
            let b = s.message::<SetB>(());
            s.actor_to(write_a, a, v);
            s.actor_to(write_b, b, v);
            Ok(())
        }
    }

    let rt = Runtime::stepped(808);
    let err = match rt.add(DualPlugin, ()) {
        Ok(_) => panic!("dual writer must fail"),
        Err(e) => e,
    };
    assert!(
        err.reason.contains("already has a producer"),
        "dual-writer error: {err}"
    );

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    struct BaseVal(u32);
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    struct DerivedVal(u32);
    fn derive_val(b: Watch<BaseVal>) -> Out<DerivedVal> {
        Out(DerivedVal(b.0 * 3 + 1))
    }
    struct DerivePlugin;
    impl Plugin for DerivePlugin {
        type Face = Read<DerivedVal>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Read<DerivedVal>, SetupError> {
            let b = s.state_with((), BaseVal(10));
            let d = s.state::<DerivedVal>(());
            s.actor_to(derive_val, b, d);
            Ok(d.read_only())
        }
    }
    let (h_nd, nd) = rt.add(DerivePlugin, ()).expect("DerivePlugin");
    assert_eq!(
        nd.get().unwrap(),
        Some(DerivedVal(31)),
        "derived state must be ready before rt.add returns"
    );
    rt.remove(h_nd);
    assert!(rt.run_until_settled(500).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Non-Clone Config<T> input

#[test]
fn config_input_accepts_non_clone_values() {
    struct PlainNonCloneCfg {
        prefix: String,
        scale: u32,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "cfg/Fmt@1", key = (), reply = String)]
    struct FmtReq(u32);
    fn on_fmt(m: In<FmtReq>, cfg: Config<PlainNonCloneCfg>) -> Reply<String> {
        Reply(format!("{}:{}", cfg.prefix, m.0 * cfg.scale))
    }
    struct CfgPlugin(PlainNonCloneCfg);
    impl Plugin for CfgPlugin {
        type Face = To<FmtReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<FmtReq>, SetupError> {
            let req = s.message::<FmtReq>(());
            s.actor(on_fmt, (req, self.0));
            Ok(req)
        }
    }

    let rt = Runtime::stepped(909);
    let (h, req) = rt
        .add(
            CfgPlugin(PlainNonCloneCfg {
                prefix: "app".into(),
                scale: 4,
            }),
            (),
        )
        .expect("CfgPlugin");
    assert_eq!(rt.block_on(req.ask(FmtReq(7))).unwrap().unwrap(), "app:28");
    rt.remove(h);
    assert!(rt.run_until_settled(500).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Plugin::build returning Err rolls back immediately with zero leaked slots, actors, or scopes

#[test]
fn failed_plugin_build_rolls_back_immediately() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "rb/State@1", key = ())]
    struct RbState(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "rb/Ping@1", key = (), reply = u32)]
    struct RbPing(u32);

    fn on_rb_ping(m: In<RbPing>) -> Reply<u32> {
        Reply(m.0 + 1)
    }

    struct ChildPlugin;
    impl Plugin for ChildPlugin {
        type Face = (Read<RbState>, To<RbPing>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let st = s.state_with((), RbState(1));
            let m = s.message::<RbPing>(());
            s.actor(on_rb_ping, m);
            Ok((st.read_only(), m))
        }
    }

    struct FailingBuildPlugin;
    impl Plugin for FailingBuildPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _st = s.state::<RbState>(());
            let m = s.message::<RbPing>(());
            s.actor(on_rb_ping, m);
            Err(SetupError::new("FailingBuildPlugin", "bad config", "fix config"))
        }
    }

    struct FailingParent;
    impl Plugin for FailingParent {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _child = s.add(ChildPlugin, ())?;
            Err(SetupError::new("FailingParent", "intentional rollback test", "fix"))
        }
    }

    let rt = Runtime::stepped(1101);
    let slots0 = rt.live_slot_count();
    let actors0 = rt.live_actor_count();
    let scopes0 = rt.live_scope_count();

    let err = rt.add(FailingBuildPlugin, ()).err().expect("build must fail");
    assert!(err.reason.contains("bad config"));
    assert_eq!(rt.live_slot_count(), slots0);
    assert_eq!(rt.live_actor_count(), actors0);
    assert_eq!(rt.live_scope_count(), scopes0);

    // Nested child plugin is also rolled back before rt.add returns, without stepping.
    let err2 = rt.add(FailingParent, ()).err().expect("parent build must fail");
    assert!(err2.reason.contains("intentional rollback test"));
    assert_eq!(rt.live_slot_count(), slots0);
    assert_eq!(rt.live_actor_count(), actors0);
    assert_eq!(rt.live_scope_count(), scopes0);

    let (h_ok, (rd, ping)) = rt.add(ChildPlugin, ()).expect("immediate re-add must succeed");
    assert_eq!(rd.get().unwrap(), Some(RbState(1)));
    assert_eq!(rt.block_on(ping.ask(RbPing(10))).unwrap().unwrap(), 11);

    rt.remove(h_ok);
    assert!(rt.run_until_settled(500).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// Ergonomic wiring, LogSlot trim_before/retain_last, and cross-runtime handle refusal

#[test]
fn ergonomic_wiring_log_trim_and_cross_runtime_handle_refusal() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "erg/Val@1", key = ())]
    struct ErgVal(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "erg/Set@1", key = (), reply = u32)]
    struct ErgSet(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "erg/Ping@1", key = (), reply = u64)]
    struct ErgPing(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
    #[event(name = "erg/Ev@1", key = ())]
    struct ErgEv(u32);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "erg/Audit@1", key = u64)]
    struct Audit(String);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "erg/Card@1", key = String)]
    struct ErgCard(u32);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "erg/LogCmd@1", key = (), reply = Result<u64, CallError>)]
    enum LogCmd {
        Append(Audit),
        TrimBefore(u64),
        RetainLast(u64),
    }

    fn on_ping_ctx(_m: In<ErgPing>, ctx: Ctx) -> Reply<u64> {
        Reply(ctx.actor_id())
    }
    fn on_group_set_ctx(m: In<ErgSet>, st: &mut ErgVal, _ctx: Ctx) -> Reply<u32> {
        st.0 = m.0;
        Reply(st.0)
    }
    async fn on_log_cmd(m: In<LogCmd>, log_slot: LogSlot<Audit>) -> Reply<Result<u64, CallError>> {
        let r = match m.into_inner() {
            LogCmd::Append(e) => log_slot.append(e),
            LogCmd::TrimBefore(seq) => log_slot.trim_before(seq).await.map(|n| n as u64),
            LogCmd::RetainLast(keep) => log_slot.retain_last(keep as usize).await.map(|n| n as u64),
        };
        Reply(r)
    }

    struct ErgPlugin;
    struct ErgFace {
        val: Read<ErgVal>,
        set: To<ErgSet>,
        ping: To<ErgPing>,
        log_cmd: To<LogCmd>,
        log_read: LogRead<Audit>,
    }
    impl Plugin for ErgPlugin {
        type Face = ErgFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<ErgFace, SetupError> {
            let val = s.state_with((), ErgVal(0));
            let set = s.message::<ErgSet>(());
            let ping = s.message::<ErgPing>(());
            let log_slot = s.log::<Audit>();
            let log_cmd = s.message::<LogCmd>(());
            // No `()` placeholder for Ctx and no unary `(ping,)` tuple.
            s.actor(on_ping_ctx, ping);
            s.actor(on_log_cmd, (log_cmd, log_slot));
            s.group(val).on(set, on_group_set_ctx);
            Ok(ErgFace {
                val: val.read_only(),
                set,
                ping,
                log_cmd,
                log_read: log_slot.read_only(),
            })
        }
    }

    {
        let rt = Runtime::stepped(1201);
        let (h_p, f) = rt.add(ErgPlugin, ()).expect("ErgPlugin");

        assert_eq!(rt.block_on(f.set.ask(ErgSet(78))).unwrap().unwrap(), 78);
        assert_eq!(f.val.get().unwrap(), Some(ErgVal(78)));
        assert_ne!(rt.block_on(f.ping.ask(ErgPing(42))).unwrap().unwrap(), 0);

        for i in 1..=10u64 {
            assert_eq!(
                rt.block_on(f.log_cmd.ask(LogCmd::Append(Audit(format!("e{i}")))))
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                i
            );
        }
        assert_eq!(
            rt.block_on(f.log_cmd.ask(LogCmd::TrimBefore(4)))
                .unwrap()
                .unwrap()
                .unwrap(),
            3
        );
        assert_eq!(
            rt.block_on(f.log_read.from_limited(1, 32))
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect::<Vec<_>>(),
            vec![4, 5, 6, 7, 8, 9, 10]
        );
        assert_eq!(
            rt.block_on(f.log_cmd.ask(LogCmd::RetainLast(3)))
                .unwrap()
                .unwrap()
                .unwrap(),
            4
        );
        assert_eq!(
            rt.block_on(f.log_read.from_limited(1, 32))
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect::<Vec<_>>(),
            vec![8, 9, 10]
        );

        rt.remove(h_p);
        assert!(rt.run_until_settled(1_000).is_settled());
        assert!(rt.check_invariants().is_empty());
    }

    // Handles used inside another runtime fail with CallError::InvalidHandle.
    {
        let rt_a = Runtime::stepped(1204);
        let rt_b = Runtime::stepped(1205);

        struct RtAPlugin;
        struct RtAFace {
            slot: StateSlot<ErgVal>,
            rd: Read<ErgVal>,
            to: To<ErgPing>,
            ev: Emit<ErgEv>,
            fam: FamilySlot<ErgCard>,
        }
        impl Plugin for RtAPlugin {
            type Face = RtAFace;
            fn build(self, _k: Key, s: &mut Setup) -> Result<RtAFace, SetupError> {
                let slot = s.state_with((), ErgVal(5));
                let to = s.message::<ErgPing>(());
                let ev = s.event::<ErgEv>(());
                let fam = s.family_slot::<ErgCard>(());
                Ok(RtAFace {
                    slot,
                    rd: slot.read_only(),
                    to,
                    ev,
                    fam,
                })
            }
        }
        let (ha, fa) = rt_a.add(RtAPlugin, ()).expect("rt_a plugin");

        assert_eq!(
            rt_b.block_on(async move { fa.rd.get() }).unwrap(),
            Err(CallError::InvalidHandle)
        );
        assert_eq!(
            rt_b.block_on(async move { fa.slot.publish(ErgVal(99)) }).unwrap(),
            Err(CallError::InvalidHandle)
        );
        assert_eq!(
            rt_b.block_on(async move { fa.to.try_send(ErgPing(1)) }).unwrap(),
            Err(CallError::InvalidHandle)
        );
        assert_eq!(
            rt_b.block_on(async move { fa.ev.emit(ErgEv(1)) }).unwrap(),
            Err(CallError::InvalidHandle)
        );
        assert_eq!(
            rt_b.block_on(async move { fa.fam.put("x", ErgCard(1)) }).unwrap(),
            Err(CallError::InvalidHandle)
        );

        assert_eq!(fa.rd.get().unwrap(), Some(ErgVal(5)));
        assert!(rt_a.family_keys(fa.fam.read_only()).is_empty());

        rt_a.remove(ha);
        assert!(rt_a.check_invariants().is_empty());
        assert!(rt_b.check_invariants().is_empty());
    }
}

// Calling another native plugin's private message fails immediately with PrivateSlot

#[test]
fn asking_another_plugins_private_message_fails_immediately() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "priv-msg/Req@1", key = (), reply = u32)]
    struct NativePrivReq(u32);

    fn on_priv(m: In<NativePrivReq>) -> Reply<u32> {
        Reply(m.0)
    }
    struct PrivOwner;
    impl Plugin for PrivOwner {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let m = s.private_message::<NativePrivReq>(());
            s.actor(on_priv, m);
            Ok(())
        }
    }
    struct PrivCaller;
    impl Plugin for PrivCaller {
        type Face = To<NativePrivReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<NativePrivReq>, SetupError> {
            Ok(s.import_message::<NativePrivReq>(()))
        }
    }

    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let (h_po, ()) = rt.add(PrivOwner, ()).expect("PrivOwner");
    let (h_pc, nat_priv_to) = rt.add(PrivCaller, ()).expect("PrivCaller");
    let res = rt.block_on(nat_priv_to.ask(NativePrivReq(1))).unwrap();
    assert!(
        matches!(res, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::PrivateSlot),
        "native ask to another plugin's private message must fail PrivateSlot: {res:?}"
    );
    rt.remove(h_pc);
    rt.remove(h_po);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Huge ask_timeout deadlines saturate rather than wrapping

#[test]
fn huge_ask_timeout_deadline_does_not_wrap() {
    assert_eq!(
        funga_stroma::Instant(u64::MAX - 10).add(Duration::from_secs(1)),
        funga_stroma::Instant(u64::MAX)
    );
    assert_eq!(
        funga_stroma::Instant(1_000_000).add(Duration::MAX),
        funga_stroma::Instant(u64::MAX)
    );

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "dl-wrap/Slow@1", key = (), reply = u32)]
    struct SlowReq(u32);

    async fn on_slow(m: In<SlowReq>) -> Reply<u32> {
        let _ = funga_stroma::sleep(Duration::from_millis(30)).await;
        Reply(m.0 + 1)
    }

    struct SlowPlugin;
    impl Plugin for SlowPlugin {
        type Face = To<SlowReq>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<SlowReq>, SetupError> {
            let m = s.message::<SlowReq>(());
            s.actor(on_slow, m);
            Ok(m)
        }
    }

    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let (h_p, slow_to) = rt.add(SlowPlugin, ()).expect("SlowPlugin");

    // Roughly 584 years: overflows u64 nanoseconds when added to `now`.
    let huge_wrap = Duration::from_millis(18_446_744_073_710);
    assert_eq!(
        rt.block_on(slow_to.ask_timeout(SlowReq(41), huge_wrap)).unwrap(),
        Ok(42)
    );
    assert_eq!(
        rt.block_on(slow_to.ask_timeout(SlowReq(99), Duration::MAX)).unwrap(),
        Ok(100)
    );

    rt.remove(h_p);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Setup::after returns Result<ActorRef, SetupError> on foreign or removed handles

#[test]
fn setup_after_rejects_foreign_and_removed_handles() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "after-chk/Ping@1", key = ())]
    struct AfterPing(u32);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "after-chk/Seen@1", key = ())]
    struct AfterSeen(u32);

    fn on_after_ping(m: In<AfterPing>, st: &mut AfterSeen) {
        st.0 += m.0;
    }

    struct TargetPlugin;
    impl Plugin for TargetPlugin {
        type Face = (To<AfterPing>, Read<AfterSeen>);
        fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let msg = s.message::<AfterPing>(());
            let st = s.state_with((), AfterSeen(0));
            s.group(st).on(msg, on_after_ping).finish();
            Ok((msg, st.read_only()))
        }
    }

    struct AfterCallerPlugin {
        target: To<AfterPing>,
        delay: Duration,
    }
    impl Plugin for AfterCallerPlugin {
        type Face = ActorRef;
        fn build(self, _key: Key, s: &mut Setup) -> Result<ActorRef, SetupError> {
            s.after(self.delay, self.target, AfterPing(7))
        }
    }

    let rt_a = Runtime::stepped(1);
    let rt_b = Runtime::stepped(2);

    let (h_b, (foreign_to, _)) = rt_b.add(TargetPlugin, ()).expect("TargetPlugin in rt_b");
    let foreign_err = rt_a.add(
        AfterCallerPlugin {
            target: foreign_to,
            delay: Duration::from_millis(10),
        },
        (),
    );
    assert!(
        foreign_err.is_err(),
        "Setup::after on a handle from another Runtime must return Err"
    );
    rt_b.remove(h_b);

    let (h_gone, (gone_to, _)) = rt_a.add(TargetPlugin, ()).expect("TargetPlugin in rt_a");
    rt_a.remove(h_gone);
    let gone_err = rt_a.add(
        AfterCallerPlugin {
            target: gone_to,
            delay: Duration::from_millis(10),
        },
        (),
    );
    assert!(gone_err.is_err(), "Setup::after on a removed handle must return Err");

    let (h_ok, (live_to, seen_rd)) = rt_a.add(TargetPlugin, ()).expect("live TargetPlugin");
    let (h_after, aref) = rt_a
        .add(
            AfterCallerPlugin {
                target: live_to,
                delay: Duration::from_millis(50),
            },
            (),
        )
        .expect("Setup::after on live handle succeeds");
    assert_ne!(aref.id(), 0);
    let _ = rt_a.advance_by(Duration::from_millis(60), 2_000);
    assert_eq!(seen_rd.get().expect("read"), Some(AfterSeen(7)));

    rt_a.remove(h_after);
    rt_a.remove(h_ok);
    assert!(rt_a.check_invariants().is_empty());
    assert!(rt_b.check_invariants().is_empty());
}

// Named handler timers: 100 interval changes keep 1 timer, aborted arm rolls back, cancel drops to 0

#[test]
fn named_timers_replace_roll_back_and_cancel_natively() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "nt/Interval@1", key = ())]
    struct NtInterval {
        interval_ms: u64,
        seq: u64,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "nt/Fired@1", key = ())]
    struct NtFired {
        ticks: u64,
        last_seq: u64,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "nt/SetInterval@1", key = (), reply = ())]
    struct NtSetInterval {
        interval_ms: u64,
        seq: u64,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "nt/Tick@1", key = (), reply = ())]
    struct NtTick(u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "nt/Cancel@1", key = (), reply = Result<bool, CallError>)]
    struct NtCancel;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "nt/AbortArm@1", key = (), reply = Result<(), CallError>)]
    struct NtAbortArm {
        delay_ms: u64,
        seq: u64,
    }

    fn on_set_iv(m: In<NtSetInterval>, st: &mut NtInterval) -> Reply<()> {
        st.interval_ms = m.interval_ms;
        st.seq = m.seq;
        Reply(())
    }

    fn on_iv_watch(iv: Watch<NtInterval>, tick_to: To<NtTick>) {
        if iv.interval_ms > 0 {
            let _ = funga_stroma::after(
                "sync_tick",
                Duration::from_millis(iv.interval_ms),
                tick_to,
                NtTick(iv.seq),
            );
        } else {
            let _ = funga_stroma::cancel_timer("sync_tick");
        }
    }

    fn on_tick(m: In<NtTick>, st: &mut NtFired, iv: Read<NtInterval>, tick_to: To<NtTick>) {
        st.ticks = st.ticks.saturating_add(1);
        st.last_seq = m.0;
        if let Ok(Some(cur)) = iv.get()
            && cur.interval_ms > 0
        {
            let _ = funga_stroma::after(
                "sync_tick",
                Duration::from_millis(cur.interval_ms),
                tick_to,
                NtTick(cur.seq),
            );
        }
    }

    fn on_cancel(_m: In<NtCancel>) -> Reply<Result<bool, CallError>> {
        Reply(funga_stroma::cancel_timer("sync_tick"))
    }

    fn on_abort_arm(m: In<NtAbortArm>, tick_to: To<NtTick>) -> Result<Reply<Result<(), CallError>>, CallError> {
        let req = m.into_inner();
        let _ = funga_stroma::after(
            "sync_tick",
            Duration::from_millis(req.delay_ms),
            tick_to,
            NtTick(req.seq),
        );
        Err(CallError::Failed("deliberate-nt-abort".into()))
    }

    struct NamedTimerPlugin;
    struct NamedTimerFace {
        set_iv: To<NtSetInterval>,
        cancel: To<NtCancel>,
        abort_arm: To<NtAbortArm>,
        fired: Read<NtFired>,
    }
    impl Plugin for NamedTimerPlugin {
        type Face = NamedTimerFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let iv = s.state_with((), NtInterval::default());
            let set_iv = s.message::<NtSetInterval>(());
            s.group(iv).on(set_iv, on_set_iv).finish();

            let fired = s.state_with((), NtFired::default());
            let tick = s.private_message::<NtTick>(());
            s.group(fired).on_with(tick, on_tick, (iv.read_only(), tick)).finish();
            s.actor(on_iv_watch, (iv.read_only(), tick));

            let cancel = s.message::<NtCancel>(());
            s.actor(on_cancel, cancel);
            let abort_arm = s.message::<NtAbortArm>(());
            s.actor(on_abort_arm, (abort_arm, tick));

            Ok(NamedTimerFace {
                set_iv,
                cancel,
                abort_arm,
                fired: fired.read_only(),
            })
        }
    }

    let rt = Runtime::stepped(101);
    let (h, f) = rt.add(NamedTimerPlugin, ()).expect("NamedTimerPlugin");
    let s0 = rt.run_until_settled(2_000);
    assert_eq!(s0.pending_oneshot_timers(), 0);

    for i in 1..=100u64 {
        let ms = if i == 100 { 250 } else { 100 + (i % 7) * 50 };
        rt.block_on(f.set_iv.ask(NtSetInterval {
            interval_ms: ms,
            seq: i,
        }))
        .expect("block_on set_iv")
        .expect("set_iv reply");
        let s = rt.run_until_settled(2_000);
        assert_eq!(
            s.pending_oneshot_timers(),
            1,
            "update #{i}: expected 1 live named timer"
        );
    }

    let s_before = rt.advance_by(Duration::from_millis(200), 2_000);
    assert_eq!(s_before.pending_oneshot_timers(), 1);
    assert_eq!(f.fired.get().expect("fired"), Some(NtFired { ticks: 0, last_seq: 0 }));

    let s_fire = rt.advance_by(Duration::from_millis(60), 2_000);
    assert_eq!(s_fire.pending_oneshot_timers(), 1);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(NtFired {
            ticks: 1,
            last_seq: 100
        })
    );

    let abort_res = rt
        .block_on(f.abort_arm.ask(NtAbortArm { delay_ms: 10, seq: 999 }))
        .expect("block_on abort_arm");
    assert!(abort_res.is_err());
    let s_after_abort = rt.advance_by(Duration::from_millis(30), 2_000);
    assert_eq!(s_after_abort.pending_oneshot_timers(), 1);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(NtFired {
            ticks: 1,
            last_seq: 100
        })
    );

    let c1 = rt.block_on(f.cancel.ask(NtCancel)).unwrap().unwrap().unwrap();
    assert!(c1);
    let c2 = rt.block_on(f.cancel.ask(NtCancel)).unwrap().unwrap().unwrap();
    assert!(!c2);
    let s_cancel = rt.advance_by(Duration::from_secs(5), 2_000);
    assert_eq!(s_cancel.pending_oneshot_timers(), 0);
    assert_eq!(
        f.fired.get().expect("fired"),
        Some(NtFired {
            ticks: 1,
            last_seq: 100
        })
    );

    rt.remove(h);
    assert!(rt.check_invariants().is_empty());
}

// Failed native init hides staged publishes, marks slot Failed, and lets a healthy retry adopt it

#[test]
fn failed_native_init_hides_staged_publishes_and_marks_slot_failed() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "fi/NativeVal@1", key = ())]
    struct FailedInitVal(u64);

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "fi/EscapedVal@1", key = ())]
    struct EscapedVal(u64);

    let rt = Runtime::stepped(401);
    let seen_vals: Arc<parking_lot::Mutex<Vec<u64>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));

    struct WatcherPlugin {
        seen: Arc<parking_lot::Mutex<Vec<u64>>>,
    }
    impl Plugin for WatcherPlugin {
        type Face = Read<FailedInitVal>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let rd = s.import_state::<FailedInitVal>(());
            let seen = self.seen;
            s.actor(
                move |v: Watch<FailedInitVal>| {
                    seen.lock().push(v.0);
                },
                rd,
            );
            Ok(rd)
        }
    }
    let (h_watch, rd) = rt
        .add(
            WatcherPlugin {
                seen: seen_vals.clone(),
            },
            (),
        )
        .expect("WatcherPlugin");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(rd.get().expect("initial get"), None);
    assert!(seen_vals.lock().is_empty());

    let base_slots = rt.live_slot_count();
    let base_actors = rt.live_actor_count();

    struct FailErrPlugin;
    impl Plugin for FailErrPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state_with((), FailedInitVal(777));
            let _ = st.publish(FailedInitVal(888));
            Err(SetupError::new(
                "fi/init",
                "native init returned Err after publish",
                "retry with valid config",
            ))
        }
    }
    assert!(rt.add(FailErrPlugin, ()).is_err());
    let _ = rt.run_until_settled(2_000);
    assert!(matches!(rd.status(), Status::Failed(ref msg) if msg.contains("native init returned Err")));
    assert_eq!(rd.get().expect("get on failed placeholder"), None);
    assert!(seen_vals.lock().is_empty());
    assert_eq!(rt.live_slot_count(), base_slots);
    assert_eq!(rt.live_actor_count(), base_actors);
    assert!(rt.check_invariants().is_empty());

    struct FailPanicPlugin;
    impl Plugin for FailPanicPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _st = s.state_with((), FailedInitVal(999));
            panic!("native init panic after state_with");
        }
    }
    assert!(rt.add(FailPanicPlugin, ()).is_err());
    let _ = rt.run_until_settled(2_000);
    assert!(matches!(rd.status(), Status::Failed(ref msg) if msg.contains("native init panic")));
    assert_eq!(rd.get().expect("get after panic init"), None);
    assert!(seen_vals.lock().is_empty());
    assert_eq!(rt.live_slot_count(), base_slots);
    assert_eq!(rt.live_actor_count(), base_actors);

    struct HealthyRetryPlugin;
    impl Plugin for HealthyRetryPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _st = s.state_with((), FailedInitVal(42));
            Ok(())
        }
    }
    let (h_ok, ()) = rt
        .add(HealthyRetryPlugin, ())
        .expect("HealthyRetryPlugin adopts Failed placeholder");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(rd.status(), Status::Ready);
    assert_eq!(rd.get().expect("read after retry"), Some(FailedInitVal(42)));
    assert_eq!(*seen_vals.lock(), vec![42]);

    // No pre-existing placeholder: escaped Read observes Failed and no published value.
    let escaped: Arc<parking_lot::Mutex<Option<Read<EscapedVal>>>> = Arc::new(parking_lot::Mutex::new(None));
    struct EscapeFailPlugin {
        out: Arc<parking_lot::Mutex<Option<Read<EscapedVal>>>>,
    }
    impl Plugin for EscapeFailPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let st = s.state_with((), EscapedVal(123));
            *self.out.lock() = Some(st.read_only());
            Err(SetupError::new("fi/escape", "no-placeholder failed init", "fix config"))
        }
    }
    assert!(rt.add(EscapeFailPlugin { out: escaped.clone() }, ()).is_err());
    let esc_rd = escaped.lock().take().expect("escaped Read captured");
    assert!(matches!(esc_rd.status(), Status::Failed(_)));
    assert!(matches!(esc_rd.get(), Ok(None) | Err(CallError::Failed(_))));
    assert!(!rt.slot_facts().iter().any(|s| s.kind == "fi/EscapedVal@1"));

    rt.remove(h_ok);
    rt.remove(h_watch);
    assert!(rt.check_invariants().is_empty());
}
