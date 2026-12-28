//! Sealed custom-engine boundary, supervision queued call-slot wait separation,
//! failed custom-engine instantiate/init cleanup, and browser runtime lifecycle.

use engine_tests::{MockBehavior, MockFactory, make_req_spawn_spec_v2, step_until_eng_status};
use funga_stroma::v2_wire::{
    AsyncReply, Entry, EntryBody, FAM_FLAG_WRITABLE, OPEN_FLAG_DECLARE, OPEN_FLAG_PRIVATE, OpenSlotOp, OutSpecV2,
    OutboxWriter, RawProbeReq, SHAPE_REQUEST, SHAPE_STATE, SpawnSpecV2,
};
use funga_stroma::{CallError, Codec, EngineCap, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To};
use funga_stroma_core::rt_browser::{BrowserDriver, browser_rt};
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionCmd, SupervisionConfig, SupervisionState};
use funga_stroma_host::engine::{
    EngineState, EnterOutcome, GFut, Guest, GuestErr, GuestFactory, HostState, HostStateGuard, STATUS_CALL_ERR,
    STATUS_OK, load_with_factory, swap_with_factory_async,
};
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::{ClockKind, SwapCompile};
use module_tests::steps::{load_opts, step_unload};
use module_tests::synthetic::{build_minimal_v2_wasm_with_decl, build_v2_with_illegal_import_wasm};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

struct WaitSignal {
    released: AtomicBool,
    waker: parking_lot::Mutex<Option<Waker>>,
}

impl WaitSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            released: AtomicBool::new(false),
            waker: parking_lot::Mutex::new(None),
        })
    }
    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        if let Some(w) = self.waker.lock().take() {
            w.wake();
        }
    }
    fn wait(self: Arc<Self>) -> SignalWait {
        SignalWait(self)
    }
}

struct SignalWait(Arc<WaitSignal>);
impl Future for SignalWait {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0.released.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        *self.0.waker.lock() = Some(cx.waker().clone());
        if self.0.released.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "eng-mod/EngCmd@1", key = (), reply = u64)]
struct EngCmd(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "mod-q/EngCmd@1", key = (), reply = u64)]
struct ModQCmd(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "eng-mod/EngState@1", key = ())]
struct EngState(u64);

// Sealed engine boundary: runtime/cap checks, grants, aborted turns, refuse_open_exports, and swap clocks

#[test]
fn custom_engine_enforces_caps_grants_aborted_turns_and_swap_clocks() {
    let (rt, cap) = Runtime::stepped_with_engine(31);
    let cap = Arc::new(cap);
    let (rt_other, cap_other) = Runtime::stepped_with_engine(32);
    let cap_other = Arc::new(cap_other);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(8 << 20)
                .with_seeded_random(777)
                .without_supervision(),
            (),
        )
        .expect("CorePlugins");
    let host = core.loader.expect("loader").host;
    host.grants()
        .set_policy(Arc::new(funga_stroma_host::perm::UserOnlyPolicy));

    let noop_factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(|st, c, _, _| {
                let es = EngineState::open(st, c).expect("cap");
                assert!(!es.module_name().is_empty());
                Ok(())
            }),
        }),
    });

    // Mismatched (Runtime, Host), foreign EngineCap, and illegal WASM imports are rejected.
    let empty_wasm = build_minimal_v2_wasm_with_decl("{\"module\":\"mismatch\"}\n");
    assert!(
        load_with_factory(
            &rt_other,
            &host,
            &cap,
            &empty_wasm,
            noop_factory.clone(),
            load_opts("mismatch")
        )
        .is_err()
    );
    assert!(
        load_with_factory(
            &rt,
            &host,
            &cap_other,
            &empty_wasm,
            noop_factory.clone(),
            load_opts("mismatch-cap")
        )
        .is_err()
    );
    let illegal_imp_wasm = build_v2_with_illegal_import_wasm("bad-imp", "env", "now");
    assert!(load_with_factory(&rt, &host, &cap, &illegal_imp_wasm, noop_factory, load_opts("bad-imp")).is_err());

    type RandReplySlot = Arc<parking_lot::Mutex<Option<Result<Vec<u8>, CallError>>>>;
    let rand_got: RandReplySlot = Arc::new(parking_lot::Mutex::new(None));
    let rand_got_c = rand_got.clone();
    let zero_rand_ok = Arc::new(AtomicBool::new(false));
    let zero_rand_ok_c = zero_rand_ok.clone();
    let rand_denied_rc = Arc::new(AtomicU64::new(0));
    let rand_denied_c = rand_denied_rc.clone();
    let pending_tok = Arc::new(AtomicU64::new(0));
    let pending_tok_c = pending_tok.clone();
    let cap_other_c = cap_other.clone();

    let decl_exports_only = concat!(
        "{\"module\":\"eng-mod\"}\n",
        "{\"export\":\"eng-mod/EngState@1\",\"shape\":\"state\",\"open\":true}\n",
        "{\"export\":\"eng-mod/EngCmd@1\",\"shape\":\"request\"}\n",
    );
    let decl_v1 = concat!(
        "{\"module\":\"eng-mod\"}\n",
        "{\"export\":\"eng-mod/EngState@1\",\"shape\":\"state\",\"open\":true}\n",
        "{\"export\":\"eng-mod/EngCmd@1\",\"shape\":\"request\"}\n",
        "{\"need\":\"core/Now@1\",\"shape\":\"service\",\"dir\":\"service\",\"required\":true}\n",
        "{\"need\":\"core/RandomBytes@1\",\"shape\":\"service\",\"dir\":\"service\",\"required\":false}\n",
    );
    let wasm_v1 = build_minimal_v2_wasm_with_decl(decl_v1);

    let factory_v1 = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                assert!(EngineState::open(st, &cap_other_c).is_err());
                let es = EngineState::open(st, c).expect("matching cap");
                assert_eq!(es.module_name(), "eng-mod");

                match &entry.body {
                    EntryBody::Init(_) => {
                        assert!(entry.header.clock.is_some());
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "eng-mod/EngState@1",
                            shape: SHAPE_STATE,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 2,
                            kind: "eng-mod/EngCmd@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let _ = ow.write_publish(0, 1, false, &EngState(42));
                        let mut spec = make_req_spawn_spec_v2("serve-cmd", "eng-mod/EngCmd@1", 2, true);
                        spec.outs.push(OutSpecV2 {
                            kind: "eng-mod/EngState@1".into(),
                            shape: "state".into(),
                            handle: 1,
                            produces: true,
                        });
                        ow.write_spawn_actor(1, &spec);
                        ow.write_random_bytes(0, 1, 0);
                        ow.write_random_bytes(0, 2, 16);
                    }
                    EntryBody::RunActor(run) => {
                        let cmd = EngCmd::from_bytes(&run.payload).unwrap_or(EngCmd(0));
                        if cmd.0 == 999 {
                            let _ = ow.write_publish(run.actor_id, 1, false, &EngState(999));
                            ow.write_actor_turn_done(run.actor_id, false);
                            ow.write_reply(run.token, STATUS_OK, &1000u64);
                        } else if cmd.0 == 77 {
                            pending_tok_c.store(run.token, Ordering::SeqCst);
                            ow.write_random_bytes(run.actor_id, 77, 8);
                        } else {
                            ow.write_actor_turn_done(run.actor_id, true);
                            ow.write_reply(run.token, STATUS_OK, &(cmd.0 + 1));
                        }
                    }
                    EntryBody::DeliverReplies(rep) => {
                        for r in &rep.replies {
                            if let AsyncReply::Call {
                                call_id,
                                status,
                                payload,
                            } = r
                            {
                                match *call_id {
                                    1 => {
                                        assert_eq!(*status, STATUS_OK);
                                        assert!(payload.is_empty());
                                        zero_rand_ok_c.store(true, Ordering::SeqCst);
                                    }
                                    2 => {
                                        if *status == STATUS_OK {
                                            *rand_got_c.lock() = Some(Ok(payload.clone()));
                                        } else {
                                            let ce = CallError::from_bytes(payload)
                                                .unwrap_or(CallError::Failed("bad".into()));
                                            *rand_got_c.lock() = Some(Err(ce));
                                        }
                                    }
                                    77 => {
                                        if *status == STATUS_CALL_ERR {
                                            let ce = CallError::from_bytes(payload).expect("decode CallError");
                                            if matches!(ce, CallError::Refused(_)) {
                                                rand_denied_c.fetch_add(1, Ordering::SeqCst);
                                            }
                                        }
                                        let tok = pending_tok_c.swap(0, Ordering::SeqCst);
                                        ow.write_actor_turn_done(1, true);
                                        ow.write_reply(tok, STATUS_OK, &78u64);
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });

    let m = load_with_factory(&rt, &host, &cap, &wasm_v1, factory_v1, load_opts("eng-mod")).expect("load_with_factory");

    let st_wait = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::WaitingForPermission(_)));
    assert!(matches!(st_wait, ModStatus::WaitingForPermission(_)), "got {st_wait:?}");

    host.grants().grant("eng-mod", "core/Now@1", Dir::Service, None, "test");
    host.grants()
        .grant("eng-mod", "core/RandomBytes@1", Dir::Service, None, "test");
    let st_run = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st_run, ModStatus::Running), "got {st_run:?}");
    for _ in 0..20 {
        let _ = rt.run_until_settled(2_000);
        if rand_got.lock().is_some() && zero_rand_ok.load(Ordering::SeqCst) {
            break;
        }
    }
    assert!(zero_rand_ok.load(Ordering::SeqCst));
    let got_bytes = rand_got.lock().take().expect("reply delivered").expect("ok");
    assert_eq!(got_bytes.len(), 16);

    struct CmdCaller;
    impl Plugin for CmdCaller {
        type Face = (To<EngCmd>, Read<EngState>);
        fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((s.import_message::<EngCmd>(()), s.import_state::<EngState>(())))
        }
    }
    let (h_cmd_caller, (to_cmd, rd_state)) = rt.add(CmdCaller, ()).expect("cmd caller");
    assert_eq!(rd_state.get(), Ok(Some(EngState(42))));

    // Aborted turn leaves committed EngState(42) untouched.
    assert_eq!(rt.block_on(to_cmd.ask(EngCmd(999))).expect("ask").expect("reply"), 1000);
    assert_eq!(rd_state.get(), Ok(Some(EngState(42))));

    // Revoking optional core/RandomBytes@1 causes OP_RANDOM_BYTES to return CallError::Refused.
    host.grants().revoke("eng-mod", "core/RandomBytes@1", Dir::Service);
    assert_eq!(rt.block_on(to_cmd.ask(EngCmd(77))).expect("ask").expect("reply"), 78);
    assert_eq!(rand_denied_rc.load(Ordering::SeqCst), 1);
    rt.remove(h_cmd_caller);

    // refuse_open_exports() blocks another grantless module from reading an open export.
    host.refuse_open_exports();
    let check_decl = concat!(
        "{\"module\":\"open-check\"}\n",
        "{\"need\":\"eng-mod/EngState@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":false}\n",
    );
    let check_wasm = build_minimal_v2_wasm_with_decl(check_decl);
    let check_refused = Arc::new(AtomicBool::new(false));
    let check_refused_c = check_refused.clone();
    let check_factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("cap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        ow.write_raw_probe(
                            0,
                            1,
                            &RawProbeReq::OpenSlot {
                                kind: "eng-mod/EngState@1".into(),
                                shape: SHAPE_STATE,
                                ns: Vec::new(),
                                key: Vec::new(),
                                flags: 0,
                                shape_fp: 0,
                            },
                        );
                    }
                    EntryBody::DeliverReplies(rep) => {
                        for r in &rep.replies {
                            if let AsyncReply::Call {
                                call_id: 1,
                                status,
                                payload,
                            } = r
                                && *status == STATUS_CALL_ERR
                            {
                                let ce = CallError::from_bytes(payload).expect("decode CallError");
                                if matches!(ce, CallError::Refused(_)) {
                                    check_refused_c.store(true, Ordering::SeqCst);
                                }
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });
    let m_check = load_with_factory(&rt, &host, &cap, &check_wasm, check_factory, load_opts("open-check"))
        .expect("load open-check");
    let st_p = step_until_eng_status(&rt, &m_check, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st_p, ModStatus::Running), "got {st_p:?}");
    for _ in 0..10 {
        let _ = rt.run_until_settled(2_000);
        if check_refused.load(Ordering::SeqCst) {
            break;
        }
    }
    assert!(check_refused.load(Ordering::SeqCst));

    // Hot-swap via swap_with_factory_async carries exact compile and gap clock kinds.
    let wasm_v2 = build_minimal_v2_wasm_with_decl(decl_exports_only);
    let factory_v2 = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(|st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("cap");
                if matches!(entry.body, EntryBody::Init(_)) {
                    ow.write_open_slot(&OpenSlotOp {
                        handle: 1,
                        kind: "eng-mod/EngState@1",
                        shape: SHAPE_STATE,
                        ns: b"",
                        key: b"",
                        flags: OPEN_FLAG_DECLARE,
                        shape_fp: 0,
                    });
                    ow.write_open_slot(&OpenSlotOp {
                        handle: 2,
                        kind: "eng-mod/EngCmd@1",
                        shape: SHAPE_REQUEST,
                        ns: b"",
                        key: b"",
                        flags: OPEN_FLAG_DECLARE,
                        shape_fp: 0,
                    });
                    let spec = make_req_spawn_spec_v2("serve-cmd", "eng-mod/EngCmd@1", 2, false);
                    ow.write_spawn_actor(1, &spec);
                }
                Ok(())
            }),
        }),
    });
    let swap_out: Arc<parking_lot::Mutex<Option<Result<funga_stroma_host::SwapReport, String>>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let swap_out_c = swap_out.clone();
    let rt_c = rt.clone();
    let host_c = host.clone();
    let m_c = m.clone();
    let cap_c = cap.clone();
    rt.spawn_background("eng-swap", async move {
        let r = swap_with_factory_async(
            &rt_c,
            &host_c,
            &cap_c,
            &m_c,
            &wasm_v2,
            factory_v2,
            SwapCompile::wall(Duration::from_millis(3)),
        )
        .await;
        *swap_out_c.lock() = Some(r);
    });
    for _ in 0..200 {
        if swap_out.lock().is_some() {
            break;
        }
        let _ = rt.run_until_settled(2_000);
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    }
    let sr = swap_out.lock().take().expect("swap completed").expect("swap ok");
    assert_eq!(sr.compile, Duration::from_millis(3));
    assert_eq!(sr.compile_clock, ClockKind::Wall);
    assert_eq!(sr.gap_clock, ClockKind::Virtual);

    let _ = step_unload(&rt, &host, &m_check);
    let _ = step_unload(&rt, &host, &m);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Supervision separates queued call-slot wait from in-call slow execution

#[test]
fn supervision_separates_queued_call_slot_wait_from_slow_calls() {
    let (rt, cap) = Runtime::stepped_with_engine(55);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .with_seeded_random(5)
                .with_supervision(SupervisionConfig {
                    slow_call_threshold: Some(Duration::from_secs(5)),
                    max_failures: 3,
                    poll_interval: Duration::from_millis(200),
                }),
            (),
        )
        .expect("CorePlugins with supervision");
    let host = core.loader.expect("loader").host;
    let sup = core.supervision.expect("supervision");

    let sig_slot_wait = WaitSignal::new();
    let sig_in_call = WaitSignal::new();
    let sig_slow_call = WaitSignal::new();

    let decl = concat!(
        "{\"module\":\"mod-q\"}\n",
        "{\"export\":\"mod-q/EngCmd@1\",\"shape\":\"request\",\"open\":true}\n",
    );
    let bytes = build_minimal_v2_wasm_with_decl(decl);

    struct LockedGuest {
        st: Arc<parking_lot::Mutex<HostState>>,
        cap: Arc<EngineCap>,
        outbox: Vec<u8>,
        s_wait: Arc<WaitSignal>,
        s_in: Arc<WaitSignal>,
        s_slow: Arc<WaitSignal>,
    }
    struct LockedFactory {
        cap: Arc<EngineCap>,
        s_wait: Arc<WaitSignal>,
        s_in: Arc<WaitSignal>,
        s_slow: Arc<WaitSignal>,
    }
    impl GuestFactory for LockedFactory {
        fn instantiate(&self, mut st: HostState) -> Result<Box<dyn Guest>, String> {
            {
                let mut es = EngineState::open(&mut st, &self.cap)?;
                let _ = es.update_guest_memory(65_536);
            }
            Ok(Box::new(LockedGuest {
                st: Arc::new(parking_lot::Mutex::new(st)),
                cap: self.cap.clone(),
                outbox: Vec::new(),
                s_wait: self.s_wait.clone(),
                s_in: self.s_in.clone(),
                s_slow: self.s_slow.clone(),
            }))
        }
        fn engine(&self) -> &'static str {
            "mock-locked"
        }
    }
    impl Guest for LockedGuest {
        fn st(&mut self) -> HostStateGuard<'_> {
            HostStateGuard::Locked(self.st.lock())
        }
        fn enter<'a>(&'a mut self, entry_bytes: &'a [u8]) -> GFut<'a, EnterOutcome> {
            Box::pin(async move {
                let entry =
                    Entry::decode_from(entry_bytes).map_err(|e| GuestErr::Trap(format!("decode entry: {}", e.0)))?;
                let mut ow = OutboxWriter::new();
                ow.reset();
                match &entry.body {
                    EntryBody::Init(_) => {
                        {
                            let mut guard = self.st.lock();
                            let _es = EngineState::open(&mut guard, &self.cap).expect("cap");
                        }
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "mod-q/EngCmd@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let spec = make_req_spawn_spec_v2("cmd", "mod-q/EngCmd@1", 1, false);
                        ow.write_spawn_actor(1, &spec);
                    }
                    EntryBody::RunActor(run) => {
                        let cmd = ModQCmd::from_bytes(&run.payload).unwrap_or(ModQCmd(0));
                        if cmd.0 == 1 {
                            let resume = {
                                let mut guard = self.st.lock();
                                let es = EngineState::open(&mut guard, &self.cap).expect("cap");
                                es.begin_call_slot_wait()
                            };
                            self.s_wait.clone().wait().await;
                            {
                                let mut guard = self.st.lock();
                                let es = EngineState::open(&mut guard, &self.cap).expect("cap");
                                es.end_call_slot_wait(resume);
                            }
                            self.s_in.clone().wait().await;
                            ow.write_actor_turn_done(run.actor_id, true);
                            ow.write_reply(run.token, STATUS_OK, &101u64);
                        } else {
                            self.s_slow.clone().wait().await;
                            ow.write_actor_turn_done(run.actor_id, true);
                            ow.write_reply(run.token, STATUS_OK, &202u64);
                        }
                    }
                    _ => {}
                }
                self.outbox = ow.finish().to_vec();
                Ok(EnterOutcome {
                    rc: self.outbox.len() as i32,
                    panic_msg: None,
                })
            })
        }
        fn st_and_outbox(&mut self) -> (HostStateGuard<'_>, &[u8]) {
            (HostStateGuard::Locked(self.st.lock()), &self.outbox)
        }
        fn memory_bytes(&mut self) -> usize {
            65_536
        }
        fn engine(&self) -> &'static str {
            "mock-locked"
        }
    }

    let m = load_with_factory(
        &rt,
        &host,
        &cap,
        &bytes,
        Arc::new(LockedFactory {
            cap: cap.clone(),
            s_wait: sig_slot_wait.clone(),
            s_in: sig_in_call.clone(),
            s_slow: sig_slow_call.clone(),
        }),
        load_opts("mod-q"),
    )
    .expect("load mod-q");
    let st_run = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st_run, ModStatus::Running), "got {st_run:?}");

    struct CallerPlugin;
    impl Plugin for CallerPlugin {
        type Face = To<ModQCmd>;
        fn build(self, _key: Key, s: &mut Setup) -> Result<To<ModQCmd>, SetupError> {
            Ok(s.import_message::<ModQCmd>(()))
        }
    }
    let (h_caller, to_cmd) = rt.add(CallerPlugin, ()).expect("caller");

    // Phase A: queued waiting for call slot for 10s -> reported only in queued_call_waits.
    let r1: Arc<parking_lot::Mutex<Option<Result<u64, CallError>>>> = Arc::new(parking_lot::Mutex::new(None));
    let r1_c = r1.clone();
    rt.spawn_background("call-1", async move {
        let r = to_cmd.ask(ModQCmd(1)).await;
        *r1_c.lock() = Some(r);
    });
    let _ = rt.run_until_settled(2_000);
    let _ = rt.advance_by(Duration::from_secs(10), 20_000);

    let sup_a: SupervisionState = rt
        .block_on(sup.cmd.ask(SupervisionCmd::Tick))
        .expect("tick a")
        .expect("reply a")
        .expect("ok a");
    let q_ms = sup_a
        .queued_call_waits
        .get("mod-q")
        .copied()
        .expect("queued wait reported");
    assert!(q_ms >= 9_000, "expected >= 9000ms queued wait, got {q_ms}");
    assert!(!sup_a.slow_calls.contains_key("mod-q"));

    // Phase B: admitted to run for 5ms -> clears both maps and records wait metrics.
    sig_slot_wait.release();
    let _ = rt.run_until_settled(2_000);
    let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    sig_in_call.release();
    let _ = rt.run_until_settled(2_000);
    assert_eq!(r1.lock().take().expect("r1 done").expect("r1 ok"), 101);

    let _ = rt.advance_by(Duration::from_millis(250), 2_000);
    let sup_b: SupervisionState = rt
        .block_on(sup.cmd.ask(SupervisionCmd::Tick))
        .expect("tick b")
        .expect("reply b")
        .expect("ok b");
    assert!(sup_b.queued_call_waits.is_empty());
    assert!(sup_b.slow_calls.is_empty());
    assert_eq!(m.health().call_slot_waits, 1);
    assert!(m.health().total_call_slot_wait_ns >= 9_000_000_000);

    // Phase C: slow in-call execution for 6s -> reported only in slow_calls (~6000ms).
    let r2: Arc<parking_lot::Mutex<Option<Result<u64, CallError>>>> = Arc::new(parking_lot::Mutex::new(None));
    let r2_c = r2.clone();
    rt.spawn_background("call-2", async move {
        let r = to_cmd.ask(ModQCmd(2)).await;
        *r2_c.lock() = Some(r);
    });
    let _ = rt.run_until_settled(2_000);
    let _ = rt.advance_by(Duration::from_secs(6), 20_000);

    let sup_c: SupervisionState = rt
        .block_on(sup.cmd.ask(SupervisionCmd::Tick))
        .expect("tick c")
        .expect("reply c")
        .expect("ok c");
    assert!(sup_c.queued_call_waits.is_empty());
    let slow_ms = sup_c
        .slow_calls
        .get("mod-q")
        .copied()
        .expect("6s in-call in slow_calls");
    assert!((5_000..=7_000).contains(&slow_ms), "expected ~6000ms, got {slow_ms}ms");

    sig_slow_call.release();
    let _ = rt.run_until_settled(2_000);
    assert_eq!(r2.lock().take().expect("r2 done").expect("r2 ok"), 202);
    let _ = rt
        .block_on(sup.cmd.ask(SupervisionCmd::GetState))
        .expect("get state")
        .expect("reply")
        .expect("ok");

    let _ = step_unload(&rt, &host, &m);
    rt.remove(h_caller);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Failed custom-engine instantiate and init leave no memory, handles, families, or actors behind

#[test]
fn failed_custom_engine_instantiate_and_init_leave_nothing_behind() {
    let (rt, cap) = Runtime::stepped_with_engine(61);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(16 << 20)
                .with_seeded_random(6)
                .without_supervision(),
            (),
        )
        .expect("CorePlugins");
    let host = core.loader.expect("loader").host;

    let base = (
        rt.live_slot_count(),
        rt.live_scope_count(),
        rt.live_family_count(),
        rt.live_actor_count(),
        host.budget().used(),
    );

    // 1. instantiate_async reserves 2 MiB and returns Err -> zero leaked memory or actors.
    let wasm_e = build_minimal_v2_wasm_with_decl("{\"module\":\"fail-inst\"}\n");
    let f_inst = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: Some(2 << 20),
            on_enter: Box::new(|_, _, _, _| Ok(())),
        }),
    });
    let m_inst = load_with_factory(
        &rt,
        &host,
        &cap,
        &wasm_e,
        f_inst,
        LoadOpts {
            name: Some("fail-inst".into()),
            restart: ModRestart {
                max: 0,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .expect("load fail-inst");
    let st_i = step_until_eng_status(&rt, &m_inst, |s| matches!(s, ModStatus::Failed(_)));
    assert!(matches!(st_i, ModStatus::Failed(_)), "got {st_i:?}");
    assert_eq!(m_inst.account().total(), 0);
    assert_eq!(host.budget().used(), base.4);
    assert_eq!(rt.live_actor_count(), base.3);
    assert!(rt.check_invariants().is_empty());

    // 2. Init allocates private slot, managed family + entries, sleep, and 1 MiB guest memory,
    //    then halts failed before Running -> everything is released immediately.
    let decl_f = concat!(
        "{\"module\":\"fail-rich-init\"}\n",
        "{\"need\":\"core/Now@1\",\"shape\":\"service\",\"dir\":\"service\",\"required\":false}\n",
    );
    let wasm_f = build_minimal_v2_wasm_with_decl(decl_f);
    let rich_init_seeded_ok = Arc::new(AtomicBool::new(false));
    let rich_init_seeded_ok_c = rich_init_seeded_ok.clone();
    let f_init = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let mut es = EngineState::open(st, c).expect("cap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        assert!(es.update_guest_memory(1 << 20));
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "fail-rich-init/PrivInit@1",
                            shape: SHAPE_STATE,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE,
                            shape_fp: 0,
                        });
                        ow.write_open_family(1, "fail-rich-init/RichFam@1", b"\xfdns1", FAM_FLAG_WRITABLE, 0);
                        ow.write_spawn_actor(
                            1,
                            &SpawnSpecV2 {
                                name: "init-writer".into(),
                                is_async: false,
                                mode: 0,
                                triggers: Vec::new(),
                                deps: Vec::new(),
                                outs: vec![
                                    OutSpecV2 {
                                        kind: "fail-rich-init/PrivInit@1".into(),
                                        shape: "state".into(),
                                        handle: 1,
                                        produces: true,
                                    },
                                    OutSpecV2 {
                                        kind: "fail-rich-init/RichFam@1".into(),
                                        shape: "family".into(),
                                        handle: 1,
                                        produces: true,
                                    },
                                ],
                                windows: Vec::new(),
                                patterns: Vec::new(),
                                declared_send_targets: Vec::new(),
                                family_kind: String::new(),
                                family_handle: 0,
                            },
                        );
                        ow.write_publish_raw(1, 1, false, b"secret-bytes");
                        ow.write_family_put_raw(1, 1, b"k1", &vec![0xaa; 4096]);
                        ow.write_family_put_raw(1, 1, b"k2", &vec![0xbb; 4096]);
                        ow.write_raw_probe(0, 1, &RawProbeReq::Batch(Vec::new()));
                    }
                    EntryBody::DeliverReplies(rep) => {
                        for r in &rep.replies {
                            if let AsyncReply::Call { call_id, status, .. } = r
                                && *call_id == 1
                            {
                                assert_eq!(*status, STATUS_OK);
                                assert!(es.host_bytes() >= 8192);
                                rich_init_seeded_ok_c.store(true, Ordering::SeqCst);
                                ow.write_sleep(0, 99, 60_000, 0);
                                ow.write_halt_failed("abort before ready");
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });
    let m_init = load_with_factory(
        &rt,
        &host,
        &cap,
        &wasm_f,
        f_init,
        LoadOpts {
            name: Some("fail-rich-init".into()),
            restart: ModRestart {
                max: 0,
                ..Default::default()
            },
            allow_raw_probe: true,
            ..Default::default()
        },
    )
    .expect("load fail-rich-init");
    let st_f = step_until_eng_status(&rt, &m_init, |s| matches!(s, ModStatus::Failed(_)));
    assert!(matches!(st_f, ModStatus::Failed(_)), "got {st_f:?}");
    assert!(rich_init_seeded_ok.load(Ordering::SeqCst));
    assert_eq!(m_init.account().total(), 0);
    assert_eq!(host.budget().used(), base.4);
    assert_eq!(host.live_handle_count(&m_init), 0);
    assert_eq!(rt.live_family_count(), base.2);
    assert_eq!(rt.live_actor_count(), base.3);
    assert!(
        !rt.slot_facts()
            .iter()
            .any(|s| { s.kind == "fail-rich-init/PrivInit@1" || s.kind == "fail-rich-init/RichFam@1" })
    );
    assert!(rt.check_invariants().is_empty());

    let _ = step_unload(&rt, &host, &m_inst);
    let _ = step_unload(&rt, &host, &m_init);
    assert_eq!(
        (
            rt.live_slot_count(),
            rt.live_scope_count(),
            rt.live_family_count(),
            rt.live_actor_count(),
            host.budget().used(),
        ),
        base
    );
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Browser runtime + Runtime::from_seam_with_engine runs full module lifecycle end to end

#[test]
fn browser_runtime_runs_module_lifecycle_end_to_end() {
    struct MockBrowserDriver {
        now_ns: Arc<AtomicU64>,
    }
    impl BrowserDriver for MockBrowserDriver {
        fn now_ns(&self) -> u64 {
            self.now_ns.load(Ordering::Relaxed)
        }
        fn schedule_pump(&self) {}
        fn schedule_timer(&self, _delay_ms: u32) {}
    }

    let clock = Arc::new(AtomicU64::new(1_000_000));
    let (rt_seam, exec) = browser_rt(MockBrowserDriver { now_ns: clock.clone() });
    let (rt, cap) = Runtime::from_seam_with_engine(rt_seam);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(CorePlugins::default().with_seeded_random(123).without_supervision(), ())
        .expect("CorePlugins on BrowserRt");
    let host = core.loader.expect("loader").host;

    let bytes = build_minimal_v2_wasm_with_decl("{\"module\":\"brt-mod\"}\n");
    let factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(|st, c, _, _| {
                let _es = EngineState::open(st, c).expect("cap");
                Ok(())
            }),
        }),
    });
    let m = load_with_factory(&rt, &host, &cap, &bytes, factory, load_opts("brt-mod")).expect("load");

    let finished = Arc::new(AtomicBool::new(false));
    let finished_c = finished.clone();
    let rt_c = rt.clone();
    let host_c = host.clone();
    let m_c = m.clone();
    rt.spawn_background("browser-lifecycle", async move {
        let st = host_c
            .wait_status_async(&m_c, |s| matches!(s, ModStatus::Running), Duration::from_secs(5))
            .await
            .expect("mod reached Running");
        assert!(matches!(st, ModStatus::Running));
        funga_stroma::sleep(Duration::from_millis(50)).await.expect("sleep ok");
        let ur = host_c
            .unload_graceful_async(&m_c, Duration::from_secs(5))
            .await
            .expect("unload ok");
        assert!(ur.slots_left.is_empty() && ur.actors_left == 0);
        assert_eq!(ur.clock, ClockKind::Wall);
        rt_c.remove_async(h_core).await;
        finished_c.store(true, Ordering::SeqCst);
    });

    for _ in 0..200 {
        let _ = exec.pump(8_000_000, 128);
        if finished.load(Ordering::SeqCst) {
            break;
        }
        if let Some(dl) = exec.next_timer_deadline() {
            clock.store(dl.0, Ordering::Relaxed);
            let _ = exec.fire_timers();
        } else {
            clock.fetch_add(1_000_000, Ordering::Relaxed);
        }
    }
    assert!(finished.load(Ordering::SeqCst));
    assert!(rt.check_invariants().is_empty());
}
