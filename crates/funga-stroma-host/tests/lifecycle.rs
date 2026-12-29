//! Stepped random walk over module lifecycle handoffs and real-Wasmtime swap/quarantine checks.
#![cfg(all(feature = "faults", feature = "custom-engine"))]

use funga_stroma::v2_wire::{
    Entry, EntryBody, OPEN_FLAG_DECLARE, OpenSlotOp, OutSpecV2, OutboxWriter, SHAPE_REQUEST, SHAPE_STATE, SpawnSpecV2,
    TriggerSpecV2,
};
use funga_stroma::{EngineCap, Key, Plugin, Read, Runtime, Setup, SetupError, State};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::SwapCompile;
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionCmd, SupervisionConfig};
use funga_stroma_host::decl::append_custom_section;
use funga_stroma_host::engine::{
    EnterOutcome, GFut, Guest, GuestErr, GuestFactory, HostState, HostStateGuard, load_with_factory,
    swap_with_factory_async,
};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::__lifecycle_hook::{At, clear, is_empty, next};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart, ModStatus, ModuleCaps, ReclaimRestart};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use parking_lot::Mutex;
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

const WORK: &str = "walk/Work@1";
const OUTPUT: &str = "walk/Output@1";
const EXTRA: &str = "walk/Extra@1";
const PERM_KIND: &str = "foo/Bar@1";

#[derive(Clone, PartialEq, Debug, State)]
#[state(name = "walk/Output@1", key = ())]
struct Output(u64);

#[derive(Clone, PartialEq, Debug, State)]
#[state(name = "walk/Extra@1", key = ())]
struct Extra(u64);

struct Readers;
impl Plugin for Readers {
    type Face = (Read<Output>, Read<Extra>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok((s.import_state(()), s.import_state(())))
    }
}

thread_local! {
    static FAIL_SETUP: Cell<bool> = const { Cell::new(false) };
    static FAIL_STOP: Cell<bool> = const { Cell::new(false) };
    static TURN_HOOK: Cell<bool> = const { Cell::new(false) };
    static LAST_HOOK: Cell<bool> = const { Cell::new(false) };
}

fn arm(at: At, f: impl FnOnce() + 'static) {
    if at == At::Turn {
        TURN_HOOK.set(true);
    }
    if at == At::Last {
        LAST_HOOK.set(true);
    }
    assert!(next(at, f), "hook already armed before {at:?}");
}

fn make_wasm(decl: &str) -> Vec<u8> {
    let wat = r#"(module
        (memory (export "memory") 1)
        (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 0))
        (func (export "stroma2_in_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_len") (result i32) (i32.const 0))
        (func (export "stroma2_enter") (param i32 i32) (result i32) (i32.const 0)))"#;
    let base = wat::parse_str(wat).expect("stub module");
    append_custom_section(&base, "stroma-decl", decl.as_bytes())
}

const DECL_BASE: &str = r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}
"#;

const DECL_EXTRA: &str = r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"export":"walk/Extra@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}
"#;

const DECL_NO_PERM: &str = r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
"#;

struct WalkFactory {
    fail_init: bool,
    declare_extra: bool,
}

struct WalkGuest {
    st: HostState,
    outbox: Vec<u8>,
    fail_init: bool,
    declare_extra: bool,
}

impl GuestFactory for WalkFactory {
    fn instantiate(&self, st: HostState) -> Result<Box<dyn Guest>, String> {
        Ok(Box::new(WalkGuest {
            st,
            outbox: Vec::new(),
            fail_init: self.fail_init,
            declare_extra: self.declare_extra,
        }))
    }
    fn engine(&self) -> &'static str {
        "walk"
    }
}

impl Guest for WalkGuest {
    fn st(&mut self) -> HostStateGuard<'_> {
        HostStateGuard::Ref(&mut self.st)
    }

    fn enter<'a>(&'a mut self, input: &'a [u8]) -> GFut<'a, EnterOutcome> {
        let mut out = OutboxWriter::new();
        let res = match Entry::decode_from(input).unwrap().body {
            EntryBody::Init(_) => {
                if self.fail_init || FAIL_SETUP.replace(false) {
                    Err(GuestErr::Trap("setup failed".into()))
                } else {
                    out.write_open_slot(&OpenSlotOp {
                        handle: 1,
                        kind: WORK,
                        shape: SHAPE_REQUEST,
                        ns: &[],
                        key: &[],
                        flags: OPEN_FLAG_DECLARE,
                        shape_fp: 0,
                    });
                    out.write_open_slot(&OpenSlotOp {
                        handle: 2,
                        kind: OUTPUT,
                        shape: SHAPE_STATE,
                        ns: &[],
                        key: &[],
                        flags: OPEN_FLAG_DECLARE,
                        shape_fp: 0,
                    });
                    if self.declare_extra {
                        out.write_open_slot(&OpenSlotOp {
                            handle: 3,
                            kind: EXTRA,
                            shape: SHAPE_STATE,
                            ns: &[],
                            key: &[],
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                    }
                    out.write_spawn_actor(
                        1,
                        &SpawnSpecV2 {
                            name: "answer".into(),
                            is_async: false,
                            mode: 0,
                            triggers: vec![TriggerSpecV2 {
                                kind: WORK.into(),
                                shape: "request".into(),
                                handle: 1,
                                is_batch: false,
                                member_idx: 0,
                                optional: false,
                                key_bytes: vec![],
                                fp: 0,
                            }],
                            deps: vec![],
                            outs: vec![OutSpecV2 {
                                kind: OUTPUT.into(),
                                shape: "state".into(),
                                handle: 2,
                                produces: true,
                            }],
                            windows: vec![],
                            patterns: vec![],
                            declared_send_targets: vec![],
                            family_kind: String::new(),
                            family_handle: 0,
                        },
                    );
                    Ok(())
                }
            }
            EntryBody::RunActor(run) => {
                if TURN_HOOK.replace(false) {
                    // Fire any armed At::Turn hook via a dedicated marker.
                    fire_turn_hook();
                }
                if run.payload == [1] {
                    Err(GuestErr::Trap("crash".into()))
                } else {
                    if run.payload == [2] {
                        out.write_publish(1, 2, false, &7u64);
                    }
                    out.write_reply(run.token, 0, &());
                    out.write_actor_turn_done(1, true);
                    Ok(())
                }
            }
            EntryBody::Stop => {
                if LAST_HOOK.replace(false) {
                    fire_last_hook();
                }
                if FAIL_STOP.replace(false) {
                    Err(GuestErr::Trap("stop failed".into()))
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        };
        match res {
            Ok(()) => {
                self.outbox = out.finish().to_vec();
                let rc = self.outbox.len() as i32;
                Box::pin(async move { Ok(EnterOutcome { rc, panic_msg: None }) })
            }
            Err(e) => Box::pin(async move { Err(e) }),
        }
    }

    fn st_and_outbox(&mut self) -> (HostStateGuard<'_>, &[u8]) {
        (HostStateGuard::Ref(&mut self.st), &self.outbox)
    }

    fn memory_bytes(&mut self) -> usize {
        0
    }

    fn engine(&self) -> &'static str {
        "walk"
    }
}

thread_local! {
    static GUEST_TURN_CB: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static GUEST_LAST_CB: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

fn arm_turn(f: impl FnOnce() + 'static) {
    TURN_HOOK.set(true);
    let prev = GUEST_TURN_CB.with(|c| c.borrow_mut().replace(Box::new(f)));
    assert!(prev.is_none(), "turn callback already armed");
}

fn arm_last(f: impl FnOnce() + 'static) {
    LAST_HOOK.set(true);
    let prev = GUEST_LAST_CB.with(|c| c.borrow_mut().replace(Box::new(f)));
    assert!(prev.is_none(), "last callback already armed");
}

fn fire_turn_hook() {
    if let Some(f) = GUEST_TURN_CB.with(|c| c.borrow_mut().take()) {
        f();
    }
}

fn fire_last_hook() {
    if let Some(f) = GUEST_LAST_CB.with(|c| c.borrow_mut().take()) {
        f();
    }
}

fn clear_all_hooks() {
    clear();
    FAIL_SETUP.set(false);
    FAIL_STOP.set(false);
    TURN_HOOK.set(false);
    LAST_HOOK.set(false);
    GUEST_TURN_CB.with(|c| {
        let _ = c.borrow_mut().take();
    });
    GUEST_LAST_CB.with(|c| {
        let _ = c.borrow_mut().take();
    });
}

fn hooks_empty() -> bool {
    is_empty()
        && GUEST_TURN_CB.with(|c| c.borrow().is_none())
        && GUEST_LAST_CB.with(|c| c.borrow().is_none())
        && !TURN_HOOK.get()
        && !LAST_HOOK.get()
}

type SwapLog = Arc<Mutex<Vec<Result<(), String>>>>;
type ReplySlot = Arc<Mutex<Option<Result<(), String>>>>;

fn spawn_swap(
    rt: &Runtime,
    host: &Host,
    cap: &Arc<EngineCap>,
    m: &funga_stroma_host::engine::EngineMod,
    wasm: Vec<u8>,
    fail_init: bool,
    declare_extra: bool,
) -> SwapLog {
    let log: SwapLog = Arc::new(Mutex::new(Vec::new()));
    let (log2, rt2, host2, cap2, m2) = (log.clone(), rt.clone(), host.clone(), cap.clone(), m.clone());
    let factory = Arc::new(WalkFactory {
        fail_init,
        declare_extra,
    });
    rt.spawn_background("walk-swap", async move {
        let r = swap_with_factory_async(
            &rt2,
            &host2,
            &cap2,
            &m2,
            &wasm,
            factory,
            SwapCompile::wall(Duration::ZERO),
        )
        .await
        .map(|_| ());
        log2.lock().push(r);
    });
    log
}

/// Poll a swap future once immediately so `Control::Swap` is enqueued synchronously before the
/// caller continues (for example, inside `At::Direct` before a second `Host::kill`).
fn enqueue_swap_now(
    rt: &Runtime,
    host: &Host,
    cap: &Arc<EngineCap>,
    m: &funga_stroma_host::engine::EngineMod,
    wasm: Vec<u8>,
    fail_init: bool,
    declare_extra: bool,
) -> SwapLog {
    use std::future::Future;
    let log: SwapLog = Arc::new(Mutex::new(Vec::new()));
    let (log2, rt2, host2, cap2, m2) = (log.clone(), rt.clone(), host.clone(), cap.clone(), m.clone());
    let factory = Arc::new(WalkFactory {
        fail_init,
        declare_extra,
    });
    let mut fut = Box::pin(async move {
        let r = swap_with_factory_async(
            &rt2,
            &host2,
            &cap2,
            &m2,
            &wasm,
            factory,
            SwapCompile::wall(Duration::ZERO),
        )
        .await
        .map(|_| ());
        log2.lock().push(r);
    });
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    if fut.as_mut().poll(&mut cx).is_pending() {
        rt.spawn_background("walk-swap-tail", fut);
    }
    log
}

fn start_graceful_unload_now(rt: &Runtime, host: &Host, m: &funga_stroma_host::engine::EngineMod) {
    use std::future::Future;
    let (h, m2) = (host.clone(), m.clone());
    let mut fut = Box::pin(async move {
        let _ = h.unload_graceful_async(&m2, Duration::from_millis(5)).await;
    });
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    if fut.as_mut().poll(&mut cx).is_pending() {
        rt.spawn_background("walk-unload-tail", fut);
    }
}

#[derive(Clone, Copy, Debug)]
enum Action {
    Kill,
    Restart,
    Swap,
    SwapFail,
    ReclaimWhenNeeded,
    ReclaimAsap,
    ReclaimStayStopped,
    AsapControlPermReturn,
    RestartPermFlicker,
    WhenNeededPermFlicker,
    SwapPermKill,
    RevokePerm,
    GrantPerm,
    Wake,
    Crash,
    Fail,
    FailStop,
    UnheededTurn,
    UnheededStop,
    KillReturning,
    KillTurn,
    KillStop,
    KillClaimed,
    KillMergeDirect,
    ReclaimDuringKill,
    SwapKillDuringDirect,
    RestartKillDuringDirect,
    SwapAfterRefusal,
    ReclaimAfterSetup,
    KillBeforeControl,
    ReclaimInBackoff,
    Unload,
}

fn walk(seed: u64) {
    use Action::*;
    clear_all_hooks();
    let wasm_base = make_wasm(DECL_BASE);
    let wasm_extra = make_wasm(DECL_EXTRA);
    let wasm_no_perm = make_wasm(DECL_NO_PERM);

    let (rt, cap) = Runtime::stepped_with_engine(seed);
    let cap = Arc::new(cap);
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
    let (_, (output, extra)) = rt.add(Readers, ()).unwrap();
    assert_eq!(output.owner(), None);
    assert_eq!(extra.owner(), None);

    // First verify BeforePublish unload on a fresh module never flashes an owner.
    if seed.is_multiple_of(4) {
        let graceful = seed.is_multiple_of(8);
        let owner_sig = rt.host_system().watch_state_owner(output.slot_id()).unwrap();
        let v0 = owner_sig.version();
        let fresh = load_with_factory(
            &rt,
            &host,
            &cap,
            &wasm_base,
            Arc::new(WalkFactory {
                fail_init: false,
                declare_extra: false,
            }),
            LoadOpts {
                name: Some("walk".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let (h, m_c, rt_c) = (host.clone(), fresh.clone(), rt.clone());
        arm(At::BeforePublish, move || {
            if graceful {
                start_graceful_unload_now(&rt_c, &h, &m_c);
            } else {
                h.unload_nowait(&m_c);
            }
        });
        rt.run_until_settled(10_000);
        rt.advance_by(Duration::from_millis(20), 10_000);
        assert!(hooks_empty(), "seed {seed}: BeforePublish hook unused");
        assert_eq!(fresh.status(), ModStatus::Unloaded);
        assert_eq!(output.owner(), None);
        assert_eq!(
            owner_sig.version(),
            v0,
            "seed {seed} (graceful={graceful}): owner flashed on unloading module"
        );
        host.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
    }

    let m = load_with_factory(
        &rt,
        &host,
        &cap,
        &wasm_base,
        Arc::new(WalkFactory {
            fail_init: false,
            declare_extra: false,
        }),
        LoadOpts {
            name: Some("walk".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let owner_changed = rt.host_system().watch_state_owner(output.slot_id()).unwrap();
    let extra_changed = rt.host_system().watch_state_owner(extra.slot_id()).unwrap();
    assert_eq!(output.owner(), None);
    rt.run_until_settled(10_000);
    assert_eq!(m.status(), ModStatus::Running);
    let owner = output.owner().expect("published when ready");
    let version = owner_changed.version();
    let extra_version = extra_changed.version();

    let req = native::req(rt.host_system(), WORK, &[]).unwrap();
    let ask = |op: u8| {
        let done: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
        let (done2, req2, sys2) = (done.clone(), req.clone(), rt.host_system().clone());
        rt.spawn_background("ask", async move {
            let r = native::ask(&req2, &sys2, &[op])
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            *done2.lock() = Some(r);
        });
        done
    };

    let mut random = seed.wrapping_add(1);
    let mut choose = |n: u64| {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (random >> 32) % n
    };

    let running_actions = [
        Kill,
        Restart,
        Swap,
        SwapFail,
        ReclaimWhenNeeded,
        ReclaimAsap,
        ReclaimStayStopped,
        AsapControlPermReturn,
        RestartPermFlicker,
        WhenNeededPermFlicker,
        SwapPermKill,
        RevokePerm,
        Wake,
        Crash,
        Fail,
        FailStop,
        UnheededTurn,
        UnheededStop,
        KillReturning,
        KillTurn,
        KillStop,
        KillClaimed,
        KillMergeDirect,
        ReclaimDuringKill,
        SwapKillDuringDirect,
        RestartKillDuringDirect,
        SwapAfterRefusal,
        ReclaimAfterSetup,
        KillBeforeControl,
        ReclaimInBackoff,
    ];

    let mut expected = ModStatus::Running;
    let mut perm_granted = true;
    let mut reclaim_mode = ReclaimRestart::WhenNeeded;
    let mut spent = 0u64;
    let mut kills = 0u64;
    let mut restarts = 0u64;
    let mut starts = 1u64;
    let mut retry_on_wake = false;

    for n in 0..=42 {
        let action = if n == 42 {
            Unload
        } else if !perm_granted {
            match expected {
                ModStatus::WaitingForPermission(_) => {
                    [GrantPerm, Kill, Restart, ReclaimWhenNeeded, Swap][choose(5) as usize]
                }
                ModStatus::Reclaimed => [GrantPerm, Kill, Restart, Swap][choose(4) as usize],
                _ => GrantPerm,
            }
        } else {
            match expected {
                ModStatus::Running => running_actions[choose(running_actions.len() as u64) as usize],
                ModStatus::Reclaimed => match reclaim_mode {
                    ReclaimRestart::WhenNeeded => [Wake, Kill, Restart, Swap, SwapFail][choose(5) as usize],
                    ReclaimRestart::StayStopped => [Kill, Restart, Swap, SwapFail][choose(4) as usize],
                    ReclaimRestart::AsapWhenRoom => [Kill, Restart, Swap][choose(3) as usize],
                },
                _ => [Restart, Swap, SwapFail, Kill][choose(4) as usize],
            }
        };

        let max = match action {
            ReclaimInBackoff | KillClaimed | KillMergeDirect => 1,
            SwapPermKill => 0,
            _ => choose(4),
        };
        let delay_ms = if matches!(action, RestartKillDuringDirect)
            || (matches!(action, Crash | Kill | KillTurn | KillStop) && choose(2) == 0)
        {
            5
        } else {
            0
        };
        if matches!(action, ReclaimWhenNeeded) {
            reclaim_mode = ReclaimRestart::WhenNeeded;
        } else if matches!(action, ReclaimAsap | AsapControlPermReturn) {
            reclaim_mode = ReclaimRestart::AsapWhenRoom;
        } else if matches!(action, ReclaimStayStopped) {
            reclaim_mode = ReclaimRestart::StayStopped;
        } else if !matches!(expected, ModStatus::Reclaimed) {
            reclaim_mode = ReclaimRestart::WhenNeeded;
        }
        host.__set_restart(
            &m,
            ModRestart {
                max: max as u32,
                base: Duration::from_millis(delay_ms),
                reclaim: reclaim_mode,
                ..Default::default()
            },
        );

        let (h, g, rt_c, cap_c) = (host.clone(), m.clone(), rt.clone(), cap.clone());
        let mut reply: Option<ReplySlot> = None;
        let mut reply_fails = false;
        let mut swaps: Vec<(SwapLog, bool)> = Vec::new(); // (log, expect_ok)
        let mut retry = false;
        let mut failed_setup = false;
        let mut waiting_perm = false;

        match action {
            Kill => {
                host.kill(&m);
                match expected {
                    ModStatus::Running => {
                        kills += 1;
                        spent += 1;
                        if spent > max {
                            expected = ModStatus::Stopped;
                        } else {
                            retry = true;
                        }
                    }
                    ModStatus::Reclaimed => {
                        kills += 1;
                        spent += 1;
                        if spent > max {
                            expected = ModStatus::Stopped;
                        } else {
                            retry_on_wake = true;
                        }
                    }
                    ModStatus::WaitingForPermission(_) => {
                        kills += 1;
                        spent += 1;
                        if spent > max {
                            expected = ModStatus::Stopped;
                        } else {
                            waiting_perm = true;
                            retry_on_wake = true;
                        }
                    }
                    _ => {}
                }
            }
            Restart | Fail | FailStop | KillReturning | KillStop | ReclaimAfterSetup | SwapAfterRefusal
            | KillBeforeControl => {
                host.restart(&m, "asked");
                spent = 0;
                if !perm_granted {
                    waiting_perm = true;
                    retry_on_wake = true;
                } else {
                    expected = ModStatus::Running;
                    match action {
                        SwapAfterRefusal | KillBeforeControl => {
                            let wasm_c = wasm_base.clone();
                            let sw_slot: Arc<Mutex<Option<SwapLog>>> = Arc::new(Mutex::new(None));
                            let sw_slot2 = sw_slot.clone();
                            if matches!(action, SwapAfterRefusal) {
                                reply = Some(ask(0));
                            }
                            arm(At::BeforeStart, move || {
                                h.kill(&g);
                                arm(At::Refused, move || {
                                    if matches!(action, SwapAfterRefusal) {
                                        let log = enqueue_swap_now(&rt_c, &h, &cap_c, &g, wasm_c, false, false);
                                        *sw_slot2.lock() = Some(log);
                                    } else {
                                        h.restart(&g, "again");
                                        arm(At::Control, move || h.kill(&g));
                                    }
                                });
                            });
                            rt.run_until_settled(10_000);
                            if let Some(log) = sw_slot.lock().take() {
                                swaps.push((log, true));
                            }
                            if matches!(action, SwapAfterRefusal) {
                                starts += 1;
                            } else {
                                kills += 1;
                                spent = 1;
                                retry = max > 0;
                                if !retry {
                                    expected = ModStatus::Stopped;
                                }
                            }
                        }
                        KillStop => {
                            arm_last(move || h.kill(&g));
                            kills += 1;
                            spent = 1;
                            retry = max > 0;
                            if !retry {
                                expected = ModStatus::Stopped;
                            }
                        }
                        FailStop => {
                            FAIL_STOP.set(true);
                            retry = true;
                        }
                        ReclaimAfterSetup => {
                            arm(At::Setup, move || {
                                h.kill(&g);
                                arm(At::Empty, move || {
                                    h.kill(&g);
                                    h.reclaim(&g);
                                });
                            });
                            starts += 1;
                            restarts += 1;
                            kills += 1;
                            spent = 1;
                            expected = ModStatus::Reclaimed;
                        }
                        KillReturning => {
                            arm(At::Returned, move || h.kill(&g));
                            starts += 1;
                            restarts += 1;
                            kills += 1;
                            spent += 1;
                            retry = max > 0;
                            if !retry {
                                expected = ModStatus::Stopped;
                            }
                        }
                        Fail => {
                            FAIL_SETUP.set(true);
                            starts += 1;
                            restarts += 1;
                            failed_setup = true;
                        }
                        _ => retry = true,
                    }
                }
            }
            Swap => {
                if !perm_granted && !matches!(expected, ModStatus::WaitingForPermission(_)) {
                    // check_swap_typed refuses Swap up front when missing permissions outside WaitingForPermission.
                    swaps.push((spawn_swap(&rt, &host, &cap, &m, wasm_base.clone(), false, false), false));
                } else {
                    swaps.push((spawn_swap(&rt, &host, &cap, &m, wasm_base.clone(), false, false), true));
                    spent = 0;
                    if perm_granted {
                        starts += 1;
                        expected = ModStatus::Running;
                    } else {
                        waiting_perm = true;
                        retry_on_wake = false;
                    }
                }
            }
            SwapFail => {
                // Swap to a new declaration adding EXTRA whose setup traps -> rolls back cleanly,
                // EXTRA never gains an owner, Output keeps its owner.
                swaps.push((spawn_swap(&rt, &host, &cap, &m, wasm_extra.clone(), true, true), false));
                spent = 0;
                starts += 1;
                failed_setup = true;
            }
            ReclaimWhenNeeded | ReclaimStayStopped => {
                host.reclaim(&m);
                expected = ModStatus::Reclaimed;
                retry_on_wake = false;
            }
            ReclaimAsap => {
                // Revoke permission so AsapWhenRoom holds in Reclaimed, then GrantPerm will resume it.
                host.grants().revoke("walk", PERM_KIND, Dir::Service);
                perm_granted = false;
                host.reclaim(&m);
                expected = ModStatus::Reclaimed;
                retry_on_wake = false;
            }
            AsapControlPermReturn => {
                // Reclaim under AsapWhenRoom with missing permission; right before poll_fn drains
                // CONTROL, enqueue Restart and restore permission so poll_fn consumes CONTROL.
                host.grants().revoke("walk", PERM_KIND, Dir::Service);
                arm(At::AsapPoll, move || {
                    h.restart(&g, "asap-ctrl");
                    h.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
                });
                host.reclaim(&m);
                spent = 0;
                retry = true;
                expected = ModStatus::Running;
            }
            RestartPermFlicker => {
                // Revoke inside At::Control so Control::Restart itself hits the permission check,
                // then restore inside At::BeforePermWait before wait_until_required_permissions_restored checks.
                arm(At::Control, move || {
                    h.grants().revoke("walk", PERM_KIND, Dir::Service);
                    let h2 = h.clone();
                    arm(At::BeforePermWait, move || {
                        h2.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
                    });
                });
                host.restart(&m, "flicker");
                spent = 0;
                retry = true;
                expected = ModStatus::Running;
            }
            WhenNeededPermFlicker => {
                host.grants().revoke("walk", PERM_KIND, Dir::Service);
                host.reclaim(&m);
                rt.run_until_settled(10_000);
                assert_eq!(m.status(), ModStatus::Reclaimed);
                arm(At::BeforePermWait, move || {
                    h.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
                });
                reply = Some(ask(0));
                starts += 1;
                expected = ModStatus::Running;
            }
            SwapPermKill => {
                // In WaitingForPermission with max=0, a Swap whose start is killed must park in
                // Stopped, never overwrite Stopped back to WaitingForPermission.
                host.grants().revoke("walk", PERM_KIND, Dir::Service);
                perm_granted = false;
                rt.run_until_settled(10_000);
                assert!(matches!(m.status(), ModStatus::WaitingForPermission(_)));
                arm(At::BeforeStart, move || h.kill(&g));
                swaps.push((
                    spawn_swap(&rt, &host, &cap, &m, wasm_no_perm.clone(), false, false),
                    false,
                ));
                kills += 1;
                spent = 1;
                expected = ModStatus::Stopped;
            }
            RevokePerm => {
                host.grants().revoke("walk", PERM_KIND, Dir::Service);
                perm_granted = false;
                waiting_perm = true;
                retry_on_wake = false;
            }
            GrantPerm => {
                host.grants().grant("walk", PERM_KIND, Dir::Service, None, "test");
                perm_granted = true;
                match expected {
                    ModStatus::WaitingForPermission(_) => {
                        restarts += u64::from(retry_on_wake);
                        starts += 1;
                        expected = ModStatus::Running;
                    }
                    ModStatus::Reclaimed if reclaim_mode == ReclaimRestart::AsapWhenRoom => {
                        restarts += u64::from(retry_on_wake);
                        starts += 1;
                        expected = ModStatus::Running;
                    }
                    _ => {}
                }
            }
            Wake => {
                if expected == ModStatus::Reclaimed {
                    restarts += u64::from(retry_on_wake);
                    starts += 1;
                    expected = ModStatus::Running;
                }
                reply = Some(ask(0));
            }
            Crash | KillTurn | ReclaimInBackoff => {
                if matches!(action, ReclaimInBackoff) && spent != 0 {
                    continue;
                }
                if matches!(action, KillTurn) {
                    arm_turn(move || h.kill(&g));
                    kills += 1;
                } else if matches!(action, ReclaimInBackoff) {
                    arm(At::Backoff, move || {
                        h.kill(&g);
                        arm(At::Delay, move || h.reclaim(&g));
                    });
                }
                reply_fails = true;
                reply = Some(ask(if matches!(action, KillTurn) { 2 } else { 1 }));
                spent += 1;
                if matches!(action, ReclaimInBackoff) {
                    expected = ModStatus::Reclaimed;
                } else if spent <= max {
                    retry = true;
                } else if matches!(action, KillTurn) {
                    expected = ModStatus::Stopped;
                } else {
                    failed_setup = true;
                }
            }
            UnheededTurn => {
                let also_kill = choose(2) == 0;
                arm_turn(move || {
                    h.restart(&g, "unheeded");
                    h.__trigger_unheeded(&g);
                    if also_kill {
                        h.kill(&g);
                    }
                });
                reply = Some(ask(2));
                reply_fails = true;
                kills += 1;
                if also_kill {
                    spent += 1;
                    if spent > max {
                        expected = ModStatus::Stopped;
                    } else {
                        retry = true;
                    }
                } else {
                    spent = 0;
                    retry = true;
                    expected = ModStatus::Running;
                }
            }
            UnheededStop => {
                arm_last(move || {
                    h.__trigger_unheeded(&g);
                });
                host.reclaim(&m);
                kills += 1;
                expected = ModStatus::Reclaimed;
            }
            KillClaimed => {
                // Kill during BeforePublish (in_call == true) causes start() to return the guest
                // while ctl.kill is set, hitting At::Claimed at the top of Driver::run.
                let variant = choose(2);
                arm(At::BeforePublish, move || {
                    h.kill(&g);
                    arm(At::Claimed, move || {
                        if variant == 0 {
                            h.kill(&g);
                        } else {
                            h.reclaim(&g);
                        }
                    });
                });
                host.restart(&m, "to-claimed");
                starts += 1;
                restarts += 1;
                kills += 1;
                spent = 1;
                if variant == 0 {
                    // Concurrent kill while already claimed merges into the in-flight kill (spent=1 <= max=1).
                    retry = true;
                } else {
                    expected = ModStatus::Reclaimed;
                }
            }
            KillMergeDirect => {
                arm(At::Direct, move || h.kill(&g));
                host.kill(&m);
                kills += 1;
                spent += 1;
                if spent > max {
                    expected = ModStatus::Stopped;
                } else {
                    retry = true;
                }
            }
            ReclaimDuringKill => {
                arm(At::Direct, move || h.reclaim(&g));
                host.kill(&m);
                kills += 1;
                spent += 1;
                expected = ModStatus::Reclaimed;
            }
            SwapKillDuringDirect => {
                // Enqueue Control::Swap synchronously inside At::Direct, then immediately issue a
                // second Host::kill: it must overtake and refuse the queued Swap.
                let wasm_c = wasm_base.clone();
                let sw_slot: Arc<Mutex<Option<SwapLog>>> = Arc::new(Mutex::new(None));
                let sw_slot2 = sw_slot.clone();
                arm(At::Direct, move || {
                    let log = enqueue_swap_now(&rt_c, &h, &cap_c, &g, wasm_c, false, false);
                    *sw_slot2.lock() = Some(log);
                    h.kill(&g);
                });
                let direct_retry = spent < max;
                host.kill(&m);
                if let Some(log) = sw_slot.lock().take() {
                    swaps.push((log, false));
                }
                kills += 1;
                spent += 1;
                if direct_retry {
                    kills += 1;
                    spent += 1;
                    if spent > max {
                        expected = ModStatus::Stopped;
                    } else {
                        retry = true;
                    }
                } else {
                    expected = ModStatus::Stopped;
                }
            }
            RestartKillDuringDirect => {
                let step_during = choose(2) == 0;
                arm(At::Direct, move || {
                    h.restart(&g, "overtaken");
                    h.kill(&g);
                    if step_during {
                        rt_c.run_until_settled(100);
                    }
                });
                let direct_retry = spent < max;
                host.kill(&m);
                kills += 1;
                spent += 1;
                if direct_retry {
                    // Kill #2 targets the pending start left by Kill #1's direct_retry.
                    assert_eq!(m.status(), ModStatus::Restarting);
                    kills += 1;
                    spent += 1;
                    if spent > max {
                        expected = ModStatus::Stopped;
                    } else if step_during && delay_ms > 0 {
                        // Let the driver pick up Kill #2 and enter backoff, then kill #3 during backoff.
                        rt.run_until_settled(100);
                        assert_eq!(m.status(), ModStatus::Restarting);
                        host.kill(&m);
                        kills += 1;
                        spent += 1;
                        if spent > max {
                            expected = ModStatus::Stopped;
                        } else {
                            retry = true;
                        }
                    } else {
                        retry = true;
                    }
                } else {
                    expected = ModStatus::Stopped;
                }
            }
            Unload => {
                let graceful = choose(2) == 0;
                let unload_now = move |h: Host, g: funga_stroma_host::engine::EngineMod, rt_c: Runtime| {
                    if graceful {
                        start_graceful_unload_now(&rt_c, &h, &g);
                    } else {
                        h.unload_nowait(&g);
                    }
                };
                match (expected == ModStatus::Running && perm_granted, choose(5)) {
                    (true, 0) => {
                        arm(At::Setup, move || unload_now(h, g, rt_c));
                        host.restart(&m, "finish");
                        spent = 0;
                        restarts += 1;
                    }
                    (true, 1) => {
                        arm(At::Direct, move || unload_now(h, g, rt_c));
                        host.kill(&m);
                        kills += 1;
                        spent += 1;
                    }
                    (true, 2) => {
                        arm_turn(move || unload_now(h, g, rt_c));
                        reply = Some(ask(2));
                        reply_fails = !graceful;
                    }
                    (true, 3) => {
                        arm_last(move || unload_now(h, g, rt_c));
                        host.reclaim(&m);
                    }
                    _ => unload_now(h, g, rt_c),
                }
                expected = ModStatus::Unloaded;
            }
        }

        if !matches!(expected, ModStatus::Reclaimed | ModStatus::WaitingForPermission(_)) {
            retry_on_wake = false;
        }
        if retry {
            restarts += 1;
            starts += 1;
        }

        rt.run_until_settled(10_000);
        if delay_ms > 0 || matches!(action, Unload | Crash | Kill | KillTurn | KillStop) {
            rt.advance_by(Duration::from_millis(500), 10_000);
            rt.run_until_settled(10_000);
        }

        let done = matches!(action, Unload);
        let what = format!("seed {seed}, step {n}, {action:?}, max={max}, delay={delay_ms}, reclaim={reclaim_mode:?}");
        assert!(hooks_empty(), "unused hook: {what}");
        assert_eq!(output.owner(), (!done).then_some(owner), "owner: {what}");
        assert_eq!(owner_changed.version() != version, done, "owner changed: {what}");
        assert_eq!(
            extra.owner(),
            None,
            "failed swap export must never get an owner: {what}"
        );
        assert_eq!(extra_changed.version(), extra_version, "extra owner changed: {what}");
        if !done {
            assert!(output.get().unwrap().is_none(), "a killed guest published: {what}");
        }
        if failed_setup {
            assert!(matches!(m.status(), ModStatus::Failed(_)), "{what}: {:?}", m.status());
            expected = m.status();
        } else if waiting_perm {
            assert!(
                matches!(m.status(), ModStatus::WaitingForPermission(_)),
                "{what}: {:?}",
                m.status()
            );
            expected = m.status();
        } else {
            assert_eq!(m.status(), expected, "{what}");
        }
        for (sw_log, expect_ok) in swaps {
            let results = sw_log.lock().clone();
            assert_eq!(results.len(), 1, "swap must answer exactly once: {what}: {results:?}");
            assert_eq!(results[0].is_ok(), expect_ok, "swap ok mismatch: {what}: {results:?}");
        }
        if let Some(ans) = reply {
            let res = ans.lock().clone().expect("request must be answered");
            assert_eq!(res.is_err(), reply_fails, "reply: {what}: {res:?}");
        }
        assert_eq!(m.instance_gen(), starts, "starts: {what}");
        let health = host.__health(&m);
        let probe = host.__lifecycle_probe(&m);
        assert_eq!(
            (health.kills, health.restarts, probe.spent),
            (kills, restarts, spent),
            "{what}"
        );
        assert!(
            !probe.is_asked && !probe.has_control && !probe.must_end && !probe.in_call,
            "marks/hold: {what}: {probe:?}"
        );
        assert!(probe.dirty_empty, "dirty: {what}");
        assert_eq!(probe.has_guest, expected == ModStatus::Running, "guest: {what}");
    }
}

#[test]
fn lifecycle_walk() {
    let count = std::env::var("STROMA_SEEDS").map_or(8, |s| s.parse().unwrap());
    for seed in 0..count {
        walk(seed);
    }
}

/// Real Wasmtime check: public `Host::swap` + `SupervisionPlugin` quarantine surviving `SupervisionCmd::Kill`.
#[test]
fn host_swap_and_quarantine_kill_with_wasmtime() {
    let outbox: String = OutboxWriter::new()
        .finish()
        .iter()
        .map(|b| format!("\\{b:02x}"))
        .collect();
    let len = outbox.len() / 3;
    let wat = format!(
        r#"(module
            (memory (export "memory") 2)
            (data (i32.const 64) "{outbox}")
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 1024))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 1024))
            (func (export "stroma2_out_ptr") (result i32) (i32.const 64))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param i32 i32) (result i32) (i32.const {len})))"#
    );
    let decl = r#"{"module":"qmod","format":2,"entry":"stroma2_enter"}"#;
    let wasm = append_custom_section(&wat::parse_str(&wat).unwrap(), "stroma-decl", decl.as_bytes());

    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (_, core) = rt
        .add(
            CorePlugins::default().with_supervision(SupervisionConfig {
                max_failures: 1,
                ..Default::default()
            }),
            (),
        )
        .unwrap();
    let host = core.loader.unwrap().host;
    let sup = core.supervision.unwrap();
    let eng = wt_engine(WtConfig::default()).unwrap();
    let arr = Arrangement::for_runtime(&rt);
    let m = host
        .load(
            &wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("qmod".into()),
                restart: ModRestart {
                    max: 1,
                    base: Duration::ZERO,
                    ..Default::default()
                },
                caps: ModuleCaps::default(),
                ..Default::default()
            },
        )
        .unwrap();
    host.wait_status(&m.m, |s| *s == ModStatus::Running, Duration::from_secs(10))
        .unwrap();

    // Public Host::swap works cleanly.
    let rep = host.swap(&m.m, &wasm, &eng).unwrap();
    assert_eq!(m.m.status(), ModStatus::Running);
    assert_eq!(m.m.instance_gen(), 2);
    let _ = rep.gap;

    // Quarantine via SupervisionPlugin (sets ReclaimRestart::StayStopped + host.reclaim).
    let cmd = sup.cmd;
    rt.block_on(async move {
        cmd.ask(SupervisionCmd::ReportFailure {
            module: "qmod".into(),
            reason: "bad".into(),
        })
        .await
        .unwrap()
        .unwrap();
    })
    .unwrap();
    host.wait_status(&m.m, |s| *s == ModStatus::Reclaimed, Duration::from_secs(10))
        .unwrap();
    assert_eq!(m.m.instance_gen(), 2);

    // Sending SupervisionCmd::Kill to a quarantined module must charge a restart without starting it.
    let cmd = sup.cmd;
    rt.block_on(async move {
        cmd.ask(SupervisionCmd::Kill {
            module: "qmod".into(),
            reason: "manual".into(),
        })
        .await
        .unwrap()
        .unwrap();
    })
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while host.__health(&m.m).kills < 1 || host.__lifecycle_probe(&m.m).is_asked {
        assert!(
            std::time::Instant::now() < deadline,
            "quarantined module did not process kill #1"
        );
        std::thread::yield_now();
    }
    assert_eq!(host.__health(&m.m).kills, 1);
    assert_eq!(m.m.status(), ModStatus::Reclaimed);
    assert_eq!(m.m.instance_gen(), 2, "kill must not break quarantine");

    // A second kill exhausts max=1 and transitions the quarantined module to Stopped without starting.
    let cmd = sup.cmd;
    rt.block_on(async move {
        cmd.ask(SupervisionCmd::Kill {
            module: "qmod".into(),
            reason: "manual-2".into(),
        })
        .await
        .unwrap()
        .unwrap();
    })
    .unwrap();
    host.wait_status(&m.m, |s| *s == ModStatus::Stopped, Duration::from_secs(10))
        .unwrap();
    assert_eq!(host.__health(&m.m).kills, 2);
    assert_eq!(m.m.instance_gen(), 2, "exhausting restarts must not break quarantine");

    host.unload(&m.m, Duration::from_secs(10)).unwrap();
    rt.shutdown();
}
