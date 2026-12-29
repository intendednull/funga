//! Step the host at the handoffs between a guest, its driver and the caller.
use super::__lifecycle_hook::{At, clear, is_empty, next, step};
use super::sandbox_unit_tests::{IdleFactory, host_and_mod_on};
use super::*;
use std::cell::Cell;

fn poll<F: Future>(f: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}
fn ready<F: Future>(f: F) -> F::Output {
    match poll(std::pin::pin!(f)) {
        Poll::Ready(x) => x,
        Poll::Pending => panic!("unexpected wait"),
    }
}
fn rig(max: u32) -> (Host, Arc<ModShared>, Driver) {
    let rt = funga_stroma::Runtime::stepped(77);
    let (host, m) = host_and_mod_on(&rt, 1 << 20, 0, false);
    *m.restart.lock() = ModRestart {
        max,
        base: Duration::ZERO,
        reclaim: ReclaimRestart::WhenNeeded,
        ..Default::default()
    };
    let d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
    (host, m, d)
}
fn next_hook(at: At, f: impl FnOnce() + 'static) {
    assert!(next(at, f), "overwrite pending hook at {at:?}");
}
fn swap(m: &Arc<ModShared>) -> Arc<parking_lot::Mutex<Option<Result<Duration, String>>>> {
    let out = Arc::new(parking_lot::Mutex::new(None));
    let out2 = out.clone();
    let payload = SwapPayload {
        factory: Arc::new(IdleFactory),
        decl: Box::new(m.decl.read().clone()),
        imports: Vec::new(),
        uses_plain_clock: false,
        wasm_sha256: String::new(),
        wasm_bytes_for_inst: Arc::from([]),
    };
    m.control(Control::Swap(
        payload,
        SwapReply::new(move |r| {
            let prev = out2.lock().replace(r);
            assert!(prev.is_none(), "swap answered twice");
        }),
    ));
    out
}

#[test]
fn no_allowance_leaves_no_interrupt_or_restart() {
    clear();
    let (host, m, d) = rig(0);
    m.set_status(ModStatus::Restarting);
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    host.restart(&m, "again");
    host.kill(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Stopped);
    assert_eq!((m.is_asked(), m.health().kills, m.health().restarts), (false, 1, 0));
}

#[test]
fn a_swap_after_a_refused_start_keeps_the_waiting_request() {
    clear();
    let (host, m, mut d) = rig(1);
    let decl = decl::parse(
        r#"{"module":"bud","format":2,"entry":"stroma2_enter"}
{"export":"bud/Work@1","shape":"request"}"#,
    )
    .unwrap();
    #[derive(Clone, funga_stroma::Message)]
    #[message(name = "bud/Work@1", key = (), reply = ())]
    struct Work(u8);
    m.sys.bridge_request::<Work>();
    m.sys
        .declare_request_core::<Work>(
            m.scope,
            Visibility::Exported,
            &[],
            (),
            funga_stroma::Queue { places: 1, bytes: 1 },
            funga_stroma_core::chan::request::Overload::TellSender,
        )
        .unwrap();
    host.create_exports(&m, &decl).unwrap();
    let request = crate::native::req(&m.sys, "bud/Work@1", &[]).unwrap();
    m.set_status(ModStatus::Restarting);
    let send = |bytes: &[u8]| request.send(bytes, 0, true, None, None, m.sys.rt.now(), 0);
    assert!(matches!(send(&[1, 2]), Err(CallError::TooLarge { .. })));
    let mut answer = std::pin::pin!(send(&[1]).unwrap().unwrap());
    assert!(poll(answer.as_mut()).is_pending());
    assert!(matches!(send(&[2]), Err(CallError::Full)));
    host.kill(&m);
    let why = ready(d.start()).unwrap_err();
    let _sw = swap(&m);
    let resumes = ready(d.not_started(why));
    assert!(
        poll(answer.as_mut()).is_pending(),
        "the swap still owes the caller an answer"
    );
    assert!(resumes);
    assert_eq!(m.status(), ModStatus::Restarting);
}

#[test]
fn two_kills_while_setup_returns_belong_to_one_instance() {
    clear();
    let (host, m, mut d) = rig(1);
    let (h, g) = (host.clone(), m.clone());
    next_hook(At::Setup, move || h.kill(&g));
    let why = ready(d.start()).unwrap_err();
    host.kill(&m);
    host.reclaim(&m);
    assert!(ready(d.not_started(why)));
    assert_eq!(m.health().kills, 1);
    assert_eq!(m.live.lock().spent, 1);
}

#[test]
fn a_kill_on_checkin_cannot_publish_running_without_a_guest() {
    clear();
    let (host, m, mut d) = rig(0);
    let g = m.clone();
    next_hook(At::Returned, move || host.kill(&g));
    let _ = ready(d.start());
    assert!(m.live.lock().guest.is_none());
    assert_eq!(m.status(), ModStatus::Stopped);
}

#[test]
fn reclaim_during_direct_teardown_wins() {
    clear();
    let (host, m, mut d) = rig(1);
    ready(d.start()).unwrap();
    let (h, g) = (host.clone(), m.clone());
    next_hook(At::Direct, move || h.reclaim(&g));
    host.kill(&m);
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Reclaimed);
    assert_eq!(m.health().restarts, 0);
}

#[test]
fn the_driver_owns_the_guest_until_it_accepts_the_kill() {
    clear();
    let (host, m, mut d) = rig(1);
    ready(d.start()).unwrap();
    let Checkout::Ready(hold) = d.checkout_guest() else {
        panic!("expected ready guest");
    };
    host.kill(&m);
    assert!(!d.checkin_guest(Some(hold)));
    let g = m.clone();
    next_hook(At::Claimed, move || {
        assert!(g.instance_held());
        host.kill(&g);
    });
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    assert!(m.is_idle());
    assert_eq!(m.health().kills, 1);
}

#[test]
fn reclaim_overtaking_a_kill_during_backoff_costs_no_extra_start() {
    clear();
    let (host, m, mut d) = rig(1);
    m.set_status(ModStatus::Restarting);
    host.kill(&m);
    let g = m.clone();
    next_hook(At::Delay, move || host.reclaim(&g));
    assert!(ready(d.start_again("crashed".into(), false)));
    assert_eq!(m.live.lock().spent, 1);
    assert_eq!(m.health().kills, 0);
}

#[test]
fn kill_on_reclaimed_stay_stopped_waits_or_stops_never_starts() {
    clear();
    // With allowance remaining: stays Reclaimed and does not start.
    let (host, m, mut d) = rig(2);
    *m.restart.lock() = ModRestart {
        max: 2,
        base: Duration::ZERO,
        reclaim: ReclaimRestart::StayStopped,
        ..Default::default()
    };
    ready(d.start()).unwrap();
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    host.reclaim(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Reclaimed);
    assert_eq!(m.instance_gen(), 1);

    host.kill(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Reclaimed);
    assert_eq!(m.instance_gen(), 1);
    assert_eq!((m.health().kills, m.health().restarts, m.live.lock().spent), (1, 0, 1));

    // Exhausting allowance transitions to Stopped, still without starting.
    host.kill(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Reclaimed);
    host.kill(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Stopped);
    assert_eq!(m.instance_gen(), 1);
    assert_eq!((m.health().kills, m.health().restarts), (3, 0));

    // Explicit restart still starts it again.
    host.restart(&m, "unquarantined");
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Running);
    assert_eq!(m.instance_gen(), 2);
}

#[test]
fn kill_during_direct_teardown_refuses_queued_swap_and_overtakes_restart() {
    clear();
    // Case 1: max = 1, Swap then Kill during At::Direct -> Swap refused, second kill stops it.
    let (host, m, mut d) = rig(1);
    ready(d.start()).unwrap();
    let swap_res = Arc::new(parking_lot::Mutex::new(None));
    let swap_res2 = swap_res.clone();
    let (h, g) = (host.clone(), m.clone());
    next_hook(At::Direct, move || {
        let r = swap(&g);
        h.kill(&g);
        *swap_res2.lock() = r.lock().clone();
    });
    host.kill(&m);
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    assert!(matches!(*swap_res.lock(), Some(Err(_))), "swap must be refused");
    assert_eq!(m.status(), ModStatus::Stopped);
    assert_eq!((m.health().kills, m.health().restarts, m.instance_gen()), (2, 0, 1));

    // Case 2: max = 0, Restart then Kill during At::Direct -> stays Stopped, kills == 1.
    let (host2, m2, mut d2) = rig(0);
    ready(d2.start()).unwrap();
    let (h2, g2) = (host2.clone(), m2.clone());
    next_hook(At::Direct, move || {
        h2.restart(&g2, "again");
        h2.kill(&g2);
    });
    host2.kill(&m2);
    let mut run2 = std::pin::pin!(d2.run());
    assert!(poll(run2.as_mut()).is_pending());
    assert_eq!(m2.status(), ModStatus::Stopped);
    assert_eq!((m2.health().kills, m2.health().restarts, m2.instance_gen()), (1, 0, 1));

    // Case 3: concurrent second kill during At::Direct with no order in between merges into one kill.
    let (host3, m3, mut d3) = rig(1);
    ready(d3.start()).unwrap();
    let (h3, g3) = (host3.clone(), m3.clone());
    next_hook(At::Direct, move || h3.kill(&g3));
    host3.kill(&m3);
    let mut run3 = std::pin::pin!(d3.run());
    assert!(poll(run3.as_mut()).is_pending());
    assert_eq!(m3.status(), ModStatus::Running);
    assert_eq!((m3.health().kills, m3.health().restarts, m3.instance_gen()), (1, 1, 2));
}

fn perm_rig(reclaim: ReclaimRestart) -> (funga_stroma::Runtime, Host, Arc<ModShared>, Driver) {
    let rt = funga_stroma::Runtime::stepped(77);
    let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let decl = decl::parse(
        r#"{"module":"perm","format":2,"entry":"stroma2_enter"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}"#,
    )
    .unwrap();
    let m = host.prepare_decl("perm", decl, LoadOpts::default()).unwrap();
    *m.restart.lock() = ModRestart {
        max: 1,
        base: Duration::ZERO,
        reclaim,
        ..Default::default()
    };
    host.grants.grant("perm", "foo/Bar@1", Dir::Service, None, "test");
    let d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
    (rt, host, m, d)
}

#[test]
fn restart_when_permission_returns_before_wait_restarts_and_releases_hold() {
    clear();
    let (_rt, host, m, mut d) = perm_rig(ReclaimRestart::WhenNeeded);
    ready(d.start()).unwrap();
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.instance_gen(), 1);
    assert!(m.is_idle());

    // Revoke permission inside At::Control so Control::Restart itself hits the permission check,
    // then restore permission inside At::BeforePermWait before wait_until_required_permissions_restored checks.
    let h = host.clone();
    next_hook(At::Control, move || {
        h.grants.revoke("perm", "foo/Bar@1", Dir::Service);
        let h2 = h.clone();
        next_hook(At::BeforePermWait, move || {
            h2.grants.grant("perm", "foo/Bar@1", Dir::Service, None, "test");
        });
    });
    host.restart(&m, "r");
    assert!(poll(run.as_mut()).is_pending());
    assert!(is_empty(), "hooks must have fired");
    assert_eq!(m.status(), ModStatus::Running);
    assert_eq!(m.instance_gen(), 2, "must have started the replacement instance");
    assert!(!m.instance_held(), "guest hold must be released");
    assert!(m.is_idle());

    // Reclaimed(WhenNeeded) waking on a request when permission returns before wait must also start.
    let rt2 = funga_stroma::Runtime::stepped(77);
    let (_, core2) = rt2
        .add(crate::CorePlugins::default().without_supervision(), ())
        .unwrap();
    let host2 = core2.loader.unwrap().host;
    let decl2 = decl::parse(
        r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}"#,
    )
    .unwrap();
    let m2 = host2.prepare_decl("walk", decl2, LoadOpts::default()).unwrap();
    *m2.restart.lock() = ModRestart {
        max: 1,
        base: Duration::ZERO,
        reclaim: ReclaimRestart::WhenNeeded,
        ..Default::default()
    };
    host2.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
    let mut d2 = Driver::new_sharded(m2.clone(), Arc::new(IdleFactory), Vec::new(), false);
    ready(d2.start()).unwrap();
    let mut run2 = std::pin::pin!(d2.run());
    assert!(poll(run2.as_mut()).is_pending());
    host2.grants.revoke("walk", "foo/Bar@1", Dir::Service);
    host2.reclaim(&m2);
    assert!(poll(run2.as_mut()).is_pending());
    assert_eq!(m2.status(), ModStatus::Reclaimed);
    let h3 = host2.clone();
    next_hook(At::BeforePermWait, move || {
        h3.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
    });
    let r = crate::native::req(&m2.sys, WORK, &[]).unwrap();
    let _ans = r.send(&[0], 0, true, None, None, m2.sys.rt.now(), 0).unwrap().unwrap();
    assert!(poll(run2.as_mut()).is_pending());
    assert!(is_empty(), "WhenNeeded BeforePermWait hook must have fired");
    assert_eq!(m2.status(), ModStatus::Running);
    assert_eq!(
        m2.instance_gen(),
        2,
        "WhenNeeded wake must start after permission returns"
    );
    assert!(m2.is_idle());
}

#[test]
fn asap_when_room_re_marks_control_when_permission_returns() {
    clear();
    let (_rt, host, m, mut d) = perm_rig(ReclaimRestart::AsapWhenRoom);
    ready(d.start()).unwrap();
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    host.grants.revoke("perm", "foo/Bar@1", Dir::Service);
    host.reclaim(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Reclaimed);

    // Queue a swap while missing permission, drain CONTROL as poll_fn would, and restore permission.
    let sw = swap(&m);
    while m.dirty.pop().is_some() {}
    host.grants.grant("perm", "foo/Bar@1", Dir::Service, None, "test");
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Running);
    assert!(matches!(*sw.lock(), Some(Ok(_))), "queued swap must execute, not hang");
    assert!(!m.has_control());
    assert!(m.dirty.is_empty());
}

#[test]
fn swap_in_waiting_for_permission_handles_kill_stop_and_perm_flicker() {
    clear();
    // 1. Kill during Swap from WaitingForPermission with max=0 must stay Stopped, not revert to WaitingForPermission.
    let (_rt, host, m, mut d) = perm_rig(ReclaimRestart::WhenNeeded);
    *m.restart.lock() = ModRestart {
        max: 0,
        base: Duration::ZERO,
        ..Default::default()
    };
    ready(d.start()).unwrap();
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    host.grants.revoke("perm", "foo/Bar@1", Dir::Service);
    assert!(poll(run.as_mut()).is_pending());
    assert!(matches!(m.status(), ModStatus::WaitingForPermission(_)));

    // Swap to a version without the missing permission, killed during setup with max = 0.
    let sw_res = Arc::new(parking_lot::Mutex::new(None));
    let sw_res2 = sw_res.clone();
    let payload = SwapPayload {
        factory: Arc::new(IdleFactory),
        decl: Box::new(decl::parse(r#"{"module":"perm","format":2,"entry":"stroma2_enter"}"#).unwrap()),
        imports: Vec::new(),
        uses_plain_clock: false,
        wasm_sha256: String::new(),
        wasm_bytes_for_inst: Arc::from([]),
    };
    m.control(Control::Swap(
        payload,
        SwapReply::new(move |r| {
            *sw_res2.lock() = Some(r);
        }),
    ));
    let (h, g) = (host.clone(), m.clone());
    next_hook(At::Setup, move || h.kill(&g));
    assert!(poll(run.as_mut()).is_pending());
    assert!(matches!(*sw_res.lock(), Some(Err(_))));
    assert_eq!(m.status(), ModStatus::Stopped);

    // 2. Swap from Running into WaitingForPermission whose permission returns before wait loop must start.
    let (_rt2, host2, m2, mut d2) = perm_rig(ReclaimRestart::WhenNeeded);
    ready(d2.start()).unwrap();
    let mut run2 = std::pin::pin!(d2.run());
    assert!(poll(run2.as_mut()).is_pending());
    let decl_need2 = decl::parse(
        r#"{"module":"perm","format":2,"entry":"stroma2_enter"}
{"need":"foo/Baz@1","shape":"state","dir":"service","required":true}"#,
    )
    .unwrap();
    let sw2 = Arc::new(parking_lot::Mutex::new(None));
    let sw2_c = sw2.clone();
    m2.control(Control::Swap(
        SwapPayload {
            factory: Arc::new(IdleFactory),
            decl: Box::new(decl_need2),
            imports: Vec::new(),
            uses_plain_clock: false,
            wasm_sha256: String::new(),
            wasm_bytes_for_inst: Arc::from([]),
        },
        SwapReply::new(move |r| {
            *sw2_c.lock() = Some(r);
        }),
    ));
    let h2 = host2.clone();
    next_hook(At::BeforePermWait, move || {
        h2.grants.grant("perm", "foo/Baz@1", Dir::Service, None, "test");
    });
    assert!(poll(run2.as_mut()).is_pending());
    assert!(is_empty());
    assert!(matches!(*sw2.lock(), Some(Ok(_))));
    assert_eq!(m2.status(), ModStatus::Running);
    assert_eq!(m2.instance_gen(), 2);
}

#[test]
fn unload_before_publish_owners_never_flashes_owner() {
    clear();
    for graceful in [false, true] {
        let rt = funga_stroma::Runtime::stepped(77);
        let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
        let host = core.loader.unwrap().host;
        let (_, output) = rt.add(Reader, ()).unwrap();
        let decl = decl::parse(
            r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}"#,
        )
        .unwrap();
        let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
        let owner_changed = m.sys.watch_state_owner(output.slot_id()).unwrap();
        let v0 = owner_changed.version();
        let mut d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
        let (h, g) = (host.clone(), m.clone());
        next_hook(At::BeforePublish, move || {
            if graceful {
                let _ = Host::unload_direct_or_arm(&g, false);
            } else {
                h.unload_nowait(&g);
            }
        });
        assert!(ready(d.start()).is_err());
        assert!(is_empty());
        assert_eq!(m.status(), ModStatus::Unloaded);
        assert_eq!(output.owner(), None);
        assert_eq!(
            owner_changed.version(),
            v0,
            "graceful={graceful}: owner must not flash on unloading module"
        );
    }
}

#[test]
fn unheeded_is_cleared_at_teardown_and_not_double_counted_with_kill() {
    clear();
    // 1. Unheeded during EntryBody::Stop during Reclaim -> must_end is cleared at teardown.
    let rt = funga_stroma::Runtime::stepped(77);
    let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let decl = decl::parse(
        r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}"#,
    )
    .unwrap();
    let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
    m.restart.lock().reclaim = ReclaimRestart::WhenNeeded;
    let mut d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
    ready(d.start()).unwrap();
    let mut run = std::pin::pin!(d.run());
    assert!(poll(run.as_mut()).is_pending());
    let g = m.clone();
    next_hook(At::Last, move || {
        let asked = g.ctl.asked.load(Ordering::SeqCst);
        let inst = g.ctl.instance.load(Ordering::SeqCst);
        g.live.lock().unheeded(&g, asked, inst);
        assert!(g.ctl.must_end());
    });
    host.reclaim(&m);
    assert!(poll(run.as_mut()).is_pending());
    assert!(is_empty(), "At::Last must have fired");
    assert_eq!(m.status(), ModStatus::Reclaimed);
    assert_eq!(m.health().kills, 1);
    assert!(
        !m.ctl.must_end(),
        "unheeded must be cleared once the guest is torn down"
    );

    // 2. Unheeded AND Kill during Setup -> kills counted once, not twice.
    let (host2, m2, mut d2) = rig(1);
    let (h2, g2) = (host2.clone(), m2.clone());
    next_hook(At::Setup, move || {
        h2.restart(&g2, "r");
        let asked = g2.ctl.asked.load(Ordering::SeqCst);
        let inst = g2.ctl.instance.load(Ordering::SeqCst);
        g2.live.lock().unheeded(&g2, asked, inst);
        h2.kill(&g2);
    });
    let err = ready(d2.start()).unwrap_err();
    assert!(!m2.ctl.must_end() || m2.ctl.kill.load(Ordering::SeqCst));
    assert!(ready(d2.not_started(err)));
    assert_eq!(m2.health().kills, 1, "unheeded + kill on same instance must count once");
}

thread_local! {
    static FAIL_SETUP: Cell<bool> = const { Cell::new(false) };
    static FAIL_STOP: Cell<bool> = const { Cell::new(false) };
}

const WORK: &str = "walk/Work@1";
const OUTPUT: &str = "walk/Output@1";

#[derive(Clone, PartialEq, funga_stroma::State)]
#[state(name = "walk/Output@1", key = ())]
struct Output(u64);
struct Reader;
impl funga_stroma::Plugin for Reader {
    type Face = funga_stroma::Read<Output>;
    fn build(self, _: funga_stroma::Key, s: &mut funga_stroma::Setup) -> Result<Self::Face, funga_stroma::SetupError> {
        Ok(s.import_state(()))
    }
}

/// The walking guest answers one request at a time. An interrupted turn writes a
/// successful reply too, so the caller can tell whether it was wrongly committed.
pub(super) fn turn(input: &[u8]) -> Result<Vec<u8>, GuestErr> {
    use funga_stroma::v2_wire::*;
    let mut out = OutboxWriter::new();
    match Entry::decode_from(input).unwrap().body {
        EntryBody::Init(_) => {
            if FAIL_SETUP.replace(false) {
                return Err(GuestErr::Trap("setup failed".into()));
            }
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
        }
        EntryBody::RunActor(run) => {
            step(At::Turn);
            if run.payload == [1] {
                return Err(GuestErr::Trap("crash".into()));
            }
            if run.payload == [2] {
                out.write_publish(1, 2, false, &7u64);
            }
            out.write_reply(run.token, 0, &());
            out.write_actor_turn_done(1, true);
        }
        EntryBody::Stop => {
            step(At::Last);
            if FAIL_STOP.replace(false) {
                return Err(GuestErr::Trap("stop failed".into()));
            }
        }
        _ => {}
    }
    Ok(out.finish().to_vec())
}

/// Exhaustive state × order (+ queued-before) matrix covering every row of `Host::kill`'s table,
/// all three `ReclaimRestart` modes, and direct teardown (`live.killing`).
#[test]
fn host_kill_table_all_states_and_orders() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum State {
        New,
        SettingUp,
        InTurn,
        BetweenTurns,
        DirectTeardown,
        Backoff,
        WaitingPerm,
        Reclaimed(ReclaimRestart),
        Swapped,
        Stopped,
        Failed,
        Unloaded,
    }
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Order {
        Kill,
        Restart,
        Reclaim,
        Swap,
        Unload,
    }
    use Order::*;
    use State::*;

    let states = [
        New,
        SettingUp,
        InTurn,
        BetweenTurns,
        DirectTeardown,
        Backoff,
        WaitingPerm,
        Reclaimed(ReclaimRestart::WhenNeeded),
        Reclaimed(ReclaimRestart::AsapWhenRoom),
        Reclaimed(ReclaimRestart::StayStopped),
        Swapped,
        Stopped,
        Failed,
        Unloaded,
    ];
    let orders = [Kill, Restart, Reclaim, Swap, Unload];

    let apply = |host: &Host, m: &Arc<ModShared>, ord: Order| {
        let mut sw = None;
        match ord {
            Kill => host.kill(m),
            Restart => host.restart(m, "asked"),
            Reclaim => host.reclaim(m),
            Swap => sw = Some(swap(m)),
            Unload => host.unload_nowait(m),
        }
        sw
    };

    for state in states {
        for order in orders {
            for max in [0u32, 1u32] {
                clear();
                FAIL_SETUP.set(false);
                FAIL_STOP.set(false);
                let rt = funga_stroma::Runtime::stepped(77);
                let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
                let host = core.loader.unwrap().host;
                let decl = decl::parse(
                    r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}"#,
                )
                .unwrap();
                let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
                let reclaim_mode = match state {
                    Reclaimed(r) => r,
                    _ => ReclaimRestart::WhenNeeded,
                };
                *m.restart.lock() = ModRestart {
                    max: if state == Backoff { max + 1 } else { max },
                    base: if state == Backoff {
                        Duration::from_millis(50)
                    } else {
                        Duration::ZERO
                    },
                    reclaim: reclaim_mode,
                    ..Default::default()
                };
                if state != WaitingPerm {
                    host.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
                }
                let driver = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
                let mut run = std::pin::pin!(async move {
                    let mut d = driver;
                    if d.wait_until_required_permissions_restored(true, None).await {
                        d.run().await;
                    }
                });
                let r = crate::native::req(&m.sys, WORK, &[]).unwrap();
                let ask = |op: u8| r.send(&[op], 0, true, None, None, m.sys.rt.now(), 0).unwrap().unwrap();
                let mut done = false;
                let sw_reply;
                let mut swap_in_flight = None;

                // Bring the module to `state` and apply `order` (at hook or directly).
                match state {
                    New => {
                        sw_reply = apply(&host, &m, order);
                    }
                    SettingUp => {
                        let (h, g) = (host.clone(), m.clone());
                        let sw_cell = Arc::new(parking_lot::Mutex::new(None));
                        let sw_cell2 = sw_cell.clone();
                        next_hook(At::Setup, move || {
                            *sw_cell2.lock() = apply(&h, &g, order);
                        });
                        done = poll(run.as_mut()).is_ready();
                        sw_reply = sw_cell.lock().take();
                    }
                    InTurn => {
                        assert!(poll(run.as_mut()).is_pending());
                        let (h, g) = (host.clone(), m.clone());
                        let sw_cell = Arc::new(parking_lot::Mutex::new(None));
                        let sw_cell2 = sw_cell.clone();
                        next_hook(At::Turn, move || {
                            *sw_cell2.lock() = apply(&h, &g, order);
                        });
                        let _ans = ask(2);
                        done = poll(run.as_mut()).is_ready();
                        sw_reply = sw_cell.lock().take();
                    }
                    BetweenTurns => {
                        assert!(poll(run.as_mut()).is_pending());
                        sw_reply = apply(&host, &m, order);
                    }
                    DirectTeardown => {
                        assert!(poll(run.as_mut()).is_pending());
                        let (h, g) = (host.clone(), m.clone());
                        let sw_cell = Arc::new(parking_lot::Mutex::new(None));
                        let sw_cell2 = sw_cell.clone();
                        next_hook(At::Direct, move || {
                            *sw_cell2.lock() = apply(&h, &g, order);
                        });
                        host.kill(&m);
                        sw_reply = sw_cell.lock().take();
                    }
                    Backoff => {
                        assert!(poll(run.as_mut()).is_pending());
                        let _ans = ask(1); // crash -> enters 50ms backoff
                        assert!(poll(run.as_mut()).is_pending());
                        assert_eq!(m.status(), ModStatus::Restarting);
                        sw_reply = apply(&host, &m, order);
                    }
                    WaitingPerm => {
                        assert!(poll(run.as_mut()).is_pending());
                        assert!(matches!(m.status(), ModStatus::WaitingForPermission(_)));
                        sw_reply = apply(&host, &m, order);
                    }
                    Reclaimed(kind) => {
                        assert!(poll(run.as_mut()).is_pending());
                        if kind == ReclaimRestart::AsapWhenRoom {
                            // Hold in AsapWhenRoom by revoking permission first.
                            host.grants.revoke("walk", "foo/Bar@1", Dir::Service);
                        }
                        host.reclaim(&m);
                        assert!(poll(run.as_mut()).is_pending());
                        assert_eq!(m.status(), ModStatus::Reclaimed);
                        if kind == ReclaimRestart::AsapWhenRoom && !matches!(order, Kill | Reclaim) {
                            host.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
                        }
                        sw_reply = apply(&host, &m, order);
                    }
                    Swapped => {
                        assert!(poll(run.as_mut()).is_pending());
                        let (h, g) = (host.clone(), m.clone());
                        let sw_cell = Arc::new(parking_lot::Mutex::new(None));
                        let sw_cell2 = sw_cell.clone();
                        next_hook(At::Setup, move || {
                            *sw_cell2.lock() = apply(&h, &g, order);
                        });
                        swap_in_flight = Some(swap(&m));
                        done = poll(run.as_mut()).is_ready();
                        sw_reply = sw_cell.lock().take();
                    }
                    Stopped => {
                        m.restart.lock().max = 0;
                        assert!(poll(run.as_mut()).is_pending());
                        host.kill(&m);
                        assert!(poll(run.as_mut()).is_pending());
                        assert_eq!(m.status(), ModStatus::Stopped);
                        m.restart.lock().max = max;
                        sw_reply = apply(&host, &m, order);
                    }
                    Failed => {
                        FAIL_SETUP.set(true);
                        assert!(poll(run.as_mut()).is_pending());
                        assert!(matches!(m.status(), ModStatus::Failed(_)));
                        sw_reply = apply(&host, &m, order);
                    }
                    Unloaded => {
                        assert!(poll(run.as_mut()).is_pending());
                        host.unload_nowait(&m);
                        assert!(poll(run.as_mut()).is_ready());
                        done = true;
                        assert_eq!(m.status(), ModStatus::Unloaded);
                        sw_reply = apply(&host, &m, order);
                    }
                }

                // Step the driver (and advance virtual clock past backoff if needed).
                if !done {
                    done = poll(run.as_mut()).is_ready();
                }
                if !done {
                    rt.advance_by(Duration::from_millis(200), 1_000);
                    let _ = poll(run.as_mut());
                }
                let what = format!("state={state:?} order={order:?} max={max}");
                assert!(is_empty(), "unused hook: {what}");

                // Every swap must have received exactly one answer.
                if let Some(ref sw) = sw_reply {
                    let ans = sw.lock().clone();
                    assert!(ans.is_some(), "swap unanswered: {what}");
                    let expect_ok = state != Unloaded;
                    assert_eq!(ans.unwrap().is_ok(), expect_ok, "swap result: {what}");
                }
                if let Some(ref sw) = swap_in_flight {
                    let ans = sw.lock().clone();
                    assert!(ans.is_some(), "in-flight swap unanswered: {what}");
                    match order {
                        Kill | Unload => assert!(ans.unwrap().is_err(), "in-flight swap must fail: {what}"),
                        Restart => {
                            // IdleFactory does not abort setup on preempt, so this timing completes
                            // Ok before the queued restart runs; the interrupted-setup timing is
                            // checked separately below.
                            assert!(ans.unwrap().is_ok(), "non-interrupted swap result: {what}");
                        }
                        Reclaim | Swap => assert!(ans.unwrap().is_ok(), "in-flight swap result: {what}"),
                    }
                }

                let got = m.status();
                match (state, order) {
                    (Unloaded, _) | (_, Unload) => assert_eq!(got, ModStatus::Unloaded, "{what}"),
                    (Stopped, Kill) => assert_eq!(got, ModStatus::Stopped, "{what}"),
                    (Failed, Kill) => assert!(matches!(got, ModStatus::Failed(_)), "{what}: {got:?}"),
                    (WaitingPerm, Kill) => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert!(matches!(got, ModStatus::WaitingForPermission(_)), "{what}: {got:?}");
                        }
                    }
                    (WaitingPerm, Restart | Swap) => {
                        assert!(matches!(got, ModStatus::WaitingForPermission(_)), "{what}: {got:?}");
                    }
                    (WaitingPerm, Reclaim) => assert_eq!(got, ModStatus::Reclaimed, "{what}"),
                    (Reclaimed(_), Kill) => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert_eq!(got, ModStatus::Reclaimed, "{what}");
                        }
                    }
                    (_, Reclaim) => assert_eq!(got, ModStatus::Reclaimed, "{what}"),
                    (_, Restart | Swap) => assert_eq!(got, ModStatus::Running, "{what}"),
                    (_, Kill) => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert_eq!(got, ModStatus::Running, "{what}");
                        }
                    }
                }
                assert!(!m.instance_held(), "leaked hold: {what}");
                assert!(!m.is_asked() && !m.has_control() && !m.ctl.must_end(), "marks: {what}");
            }
        }
    }

    // Queued-before pairs: `{Restart, Reclaim, Swap}` overtaken by `Kill` across key states.
    for state in [
        BetweenTurns,
        DirectTeardown,
        WaitingPerm,
        Reclaimed(ReclaimRestart::WhenNeeded),
        Reclaimed(ReclaimRestart::StayStopped),
        Stopped,
        Failed,
    ] {
        for first in [Restart, Reclaim, Swap] {
            for max in [0u32, 1u32] {
                clear();
                FAIL_SETUP.set(false);
                let rt = funga_stroma::Runtime::stepped(77);
                let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
                let host = core.loader.unwrap().host;
                let decl = decl::parse(
                    r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}"#,
                )
                .unwrap();
                let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
                *m.restart.lock() = ModRestart {
                    max,
                    base: Duration::ZERO,
                    reclaim: match state {
                        Reclaimed(r) => r,
                        _ => ReclaimRestart::WhenNeeded,
                    },
                    ..Default::default()
                };
                if state != WaitingPerm {
                    host.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
                }
                let driver = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
                let mut run = std::pin::pin!(async move {
                    let mut d = driver;
                    if d.wait_until_required_permissions_restored(true, None).await {
                        d.run().await;
                    }
                });
                let sw_cell = Arc::new(parking_lot::Mutex::new(None));
                match state {
                    BetweenTurns => {
                        assert!(poll(run.as_mut()).is_pending());
                        *sw_cell.lock() = apply(&host, &m, first);
                        host.kill(&m);
                    }
                    DirectTeardown => {
                        assert!(poll(run.as_mut()).is_pending());
                        let (h, g, sc) = (host.clone(), m.clone(), sw_cell.clone());
                        next_hook(At::Direct, move || {
                            *sc.lock() = apply(&h, &g, first);
                            h.kill(&g);
                        });
                        host.kill(&m);
                    }
                    WaitingPerm => {
                        assert!(poll(run.as_mut()).is_pending());
                        *sw_cell.lock() = apply(&host, &m, first);
                        host.kill(&m);
                    }
                    Reclaimed(_) => {
                        assert!(poll(run.as_mut()).is_pending());
                        host.reclaim(&m);
                        assert!(poll(run.as_mut()).is_pending());
                        *sw_cell.lock() = apply(&host, &m, first);
                        host.kill(&m);
                    }
                    Stopped => {
                        m.restart.lock().max = 0;
                        assert!(poll(run.as_mut()).is_pending());
                        host.kill(&m);
                        assert!(poll(run.as_mut()).is_pending());
                        m.restart.lock().max = max;
                        *sw_cell.lock() = apply(&host, &m, first);
                        host.kill(&m);
                    }
                    Failed => {
                        FAIL_SETUP.set(true);
                        assert!(poll(run.as_mut()).is_pending());
                        *sw_cell.lock() = apply(&host, &m, first);
                        host.kill(&m);
                    }
                    _ => unreachable!(),
                }
                let _ = poll(run.as_mut());
                let what = format!("queued-before state={state:?} first={first:?} max={max}");
                if first == Swap {
                    let ans = sw_cell.lock().as_ref().and_then(|x| x.lock().clone());
                    assert!(matches!(ans, Some(Err(_))), "swap must be refused: {what}");
                }
                let got = m.status();
                match state {
                    Stopped => assert_eq!(got, ModStatus::Stopped, "{what}"),
                    Failed => assert!(matches!(got, ModStatus::Failed(_)), "{what}: {got:?}"),
                    DirectTeardown => {
                        // Kill #1 already took 1 charge; if max==1, Kill #2 takes the 2nd -> Stopped.
                        assert_eq!(got, ModStatus::Stopped, "{what}");
                    }
                    WaitingPerm => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert!(matches!(got, ModStatus::WaitingForPermission(_)), "{what}: {got:?}");
                        }
                    }
                    Reclaimed(_) => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert_eq!(got, ModStatus::Reclaimed, "{what}");
                        }
                    }
                    BetweenTurns => {
                        if max == 0 {
                            assert_eq!(got, ModStatus::Stopped, "{what}");
                        } else {
                            assert_eq!(got, ModStatus::Running, "{what}");
                        }
                    }
                    _ => unreachable!(),
                }
                assert!(!m.instance_held(), "leaked hold: {what}");
                assert!(!m.is_asked() && !m.has_control() && !m.ctl.must_end(), "marks: {what}");
            }
        }
    }

    // Symmetrical queued-before pairs: an uncarried-out `Kill` overtaken by `{Restart, Reclaim, Swap}`.
    for state in [
        New,
        Backoff,
        WaitingPerm,
        Reclaimed(ReclaimRestart::WhenNeeded),
        Reclaimed(ReclaimRestart::StayStopped),
    ] {
        for second in [Restart, Reclaim, Swap] {
            clear();
            FAIL_SETUP.set(false);
            let rt = funga_stroma::Runtime::stepped(77);
            let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
            let host = core.loader.unwrap().host;
            let decl = decl::parse(
                r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}
{"need":"foo/Bar@1","shape":"state","dir":"service","required":true}"#,
            )
            .unwrap();
            let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
            *m.restart.lock() = ModRestart {
                max: if state == Backoff { 2 } else { 0 },
                base: if state == Backoff {
                    Duration::from_millis(50)
                } else {
                    Duration::ZERO
                },
                reclaim: match state {
                    Reclaimed(r) => r,
                    _ => ReclaimRestart::WhenNeeded,
                },
                ..Default::default()
            };
            if state != WaitingPerm {
                host.grants.grant("walk", "foo/Bar@1", Dir::Service, None, "test");
            }
            let driver = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
            let mut run = std::pin::pin!(async move {
                let mut d = driver;
                if d.wait_until_required_permissions_restored(true, None).await {
                    d.run().await;
                }
            });
            let r = crate::native::req(&m.sys, WORK, &[]).unwrap();
            let ask = |op: u8| r.send(&[op], 0, true, None, None, m.sys.rt.now(), 0).unwrap().unwrap();
            match state {
                New => {}
                Backoff => {
                    assert!(poll(run.as_mut()).is_pending());
                    let _ans = ask(1);
                    assert!(poll(run.as_mut()).is_pending());
                    assert_eq!(m.status(), ModStatus::Restarting);
                }
                WaitingPerm => {
                    assert!(poll(run.as_mut()).is_pending());
                    assert!(matches!(m.status(), ModStatus::WaitingForPermission(_)));
                }
                Reclaimed(_) => {
                    assert!(poll(run.as_mut()).is_pending());
                    host.reclaim(&m);
                    assert!(poll(run.as_mut()).is_pending());
                    assert_eq!(m.status(), ModStatus::Reclaimed);
                }
                _ => unreachable!(),
            }
            host.kill(&m);
            let sw = apply(&host, &m, second);
            let _ = poll(run.as_mut());
            let what = format!("kill-then-order state={state:?} second={second:?}");
            assert_eq!(m.health().kills, 0, "overtaken kill must not count: {what}");
            if let Some(sw) = sw {
                assert!(matches!(*sw.lock(), Some(Ok(_))), "swap must succeed: {what}");
            }
            match (state, second) {
                (_, Reclaim) => assert_eq!(m.status(), ModStatus::Reclaimed, "{what}"),
                (WaitingPerm, Restart | Swap) => {
                    assert!(matches!(m.status(), ModStatus::WaitingForPermission(_)), "{what}")
                }
                (_, Restart | Swap) => assert_eq!(m.status(), ModStatus::Running, "{what}"),
                _ => unreachable!(),
            }
            assert!(!m.instance_held(), "leaked hold: {what}");
            assert!(!m.is_asked() && !m.has_control() && !m.ctl.must_end(), "marks: {what}");
        }
    }

    // Interrupted-setup timing for (InSwap, Restart): when the swap's setup aborts on interrupt,
    // the swap is refused and the queued restart still brings the module to Running.
    {
        clear();
        FAIL_SETUP.set(false);
        let rt = funga_stroma::Runtime::stepped(77);
        let (_, core) = rt.add(crate::CorePlugins::default().without_supervision(), ()).unwrap();
        let host = core.loader.unwrap().host;
        let decl = decl::parse(
            r#"{"module":"walk","format":2,"entry":"stroma2_enter"}
{"export":"walk/Work@1","shape":"request"}
{"export":"walk/Output@1","shape":"state"}"#,
        )
        .unwrap();
        let m = host.prepare_decl("walk", decl, LoadOpts::default()).unwrap();
        let mut d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
        ready(d.start()).unwrap();
        let mut run = std::pin::pin!(d.run());
        assert!(poll(run.as_mut()).is_pending());
        let (h, g) = (host.clone(), m.clone());
        next_hook(At::Setup, move || {
            h.restart(&g, "interrupt swap");
            FAIL_SETUP.set(true);
        });
        let sw = swap(&m);
        assert!(poll(run.as_mut()).is_pending());
        assert!(is_empty(), "swap Setup hook must fire");
        assert!(matches!(*sw.lock(), Some(Err(_))), "interrupted swap must be refused");
        assert_eq!(m.status(), ModStatus::Running);
        assert!(!m.instance_held());
        assert!(!m.is_asked() && !m.has_control() && !m.ctl.must_end());
    }
}

/// A second kill during a direct kill's teardown leaves a start to kill; the driver must wait
/// for the direct teardown to finish instead of carrying it out early, and the finish then
/// publishes `Restarting` and hands the kill over so a third kill during backoff stops it.
#[test]
fn a_kill_carried_out_during_a_direct_teardown_is_not_published_as_stopped() {
    clear();
    let rt = funga_stroma::Runtime::stepped(77);
    let (host, m) = host_and_mod_on(&rt, 1 << 20, 0, false);
    *m.restart.lock() = ModRestart {
        max: 2,
        base: Duration::from_millis(50),
        reclaim: ReclaimRestart::WhenNeeded,
        ..Default::default()
    };
    let mut d = Driver::new_sharded(m.clone(), Arc::new(IdleFactory), Vec::new(), false);
    ready(d.start()).unwrap();
    let run = std::rc::Rc::new(std::cell::RefCell::new(Box::pin(d.run())));
    assert!(poll(run.borrow_mut().as_mut()).is_pending());
    let (h, g, r) = (host.clone(), m.clone(), run.clone());
    next_hook(At::Direct, move || {
        // Others restart and kill the module meanwhile, and its driver is polled:
        // it must park without carrying out the kill while `killing` holds teardown.
        h.restart(&g, "again");
        h.kill(&g);
        assert!(poll(r.borrow_mut().as_mut()).is_pending());
        assert_eq!(g.live.lock().spent, 1);
    });
    host.kill(&m);
    assert_eq!(m.status(), ModStatus::Restarting);
    // The finish hands the kill to the driver; polling wakes it and enters backoff.
    assert!(poll(run.borrow_mut().as_mut()).is_pending());
    let after_two = (m.status(), m.live.lock().spent, m.health().kills);
    // A third kill while the driver waits to start takes the last restart.
    host.kill(&m);
    rt.advance_by(Duration::from_millis(500), 1_000);
    let _ = poll(run.borrow_mut().as_mut());
    let after_three = (m.status(), m.live.lock().spent, m.health().kills, m.instance_gen());
    assert_eq!(
        (after_two, after_three),
        ((ModStatus::Restarting, 2, 2), (ModStatus::Stopped, 3, 3, 1))
    );
}

/// A driver that is dropped while it holds the guest, here by a panic in the setup, gives it back.
#[test]
fn a_panic_in_setup_leaves_no_guest_held() {
    clear();
    let (host, m, mut d) = rig(1);
    next_hook(At::Setup, || panic!("setup panics"));
    let mut start = Box::pin(async move { d.start().await });
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| poll(start.as_mut()).is_ready()));
    assert!(panicked.is_err());
    drop(start);
    assert!(!m.instance_held());
    host.unload_nowait(&m);
    assert_eq!(m.status(), ModStatus::Unloaded);
}

/// If a restart arrives while `finish_direct_kill` is publishing `Stopped`, the second pass
/// publishes `Restarting` and wakes the driver so the module comes back up.
#[test]
fn finish_direct_kill_rechecks_after_publishing_stopped() {
    clear();
    let (host, m, mut d) = rig(0);
    ready(d.start()).unwrap();
    let mut run = Box::pin(d.run());
    assert!(poll(run.as_mut()).is_pending());
    let (h, g) = (host.clone(), m.clone());
    next_hook(At::DirectPublish, move || {
        h.restart(&g, "during publish");
    });
    host.kill(&m);
    assert_eq!(m.status(), ModStatus::Restarting);
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Running);
    assert_eq!(m.instance_gen(), 2);
}

/// A permission revocation arriving during a direct kill's teardown must not let the driver
/// publish `WaitingForPermission`, spin, or later start a `Stopped` module when granted again.
#[test]
fn permission_revoked_during_direct_kill_does_not_overwrite_stopped_or_spin() {
    clear();
    let (rt, host, m, mut d) = perm_rig(ReclaimRestart::WhenNeeded);
    *m.restart.lock() = ModRestart {
        max: 0,
        base: Duration::ZERO,
        reclaim: ReclaimRestart::WhenNeeded,
        ..Default::default()
    };
    ready(d.start()).unwrap();
    let run = std::rc::Rc::new(std::cell::RefCell::new(Box::pin(d.run())));
    assert!(poll(run.borrow_mut().as_mut()).is_pending());
    let (h, g, r) = (host.clone(), m.clone(), run.clone());
    next_hook(At::Direct, move || {
        h.grants().revoke("perm", "foo/Bar@1", Dir::Service);
        assert!(poll(r.borrow_mut().as_mut()).is_pending());
        assert!(!matches!(g.status(), ModStatus::WaitingForPermission(_)));
    });
    host.kill(&m);
    assert_eq!(m.status(), ModStatus::Stopped);
    // Granting the permission back must not restart a stopped module.
    host.grants().grant("perm", "foo/Bar@1", Dir::Service, None, "test");
    rt.advance_by(Duration::from_millis(50), 100);
    assert!(poll(run.borrow_mut().as_mut()).is_pending());
    assert_eq!(m.status(), ModStatus::Stopped);
    assert_eq!(m.instance_gen(), 1);
}
