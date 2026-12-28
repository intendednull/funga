//! Window relay leak, scope teardown, key-range-filtered wake, edge cases, and randomised model
//! comparison tests.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_macros,
    clippy::string_slice
)]

use funga_stroma::{
    Config, FamilyRead, FamilySlot, In, Key, Message, OptWindow, OptWindowDep, Plugin, Runtime, Setup, SetupError,
    State, To, Window, WindowDep, WindowSpec,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows/LogHead@1", key = String)]
struct LogHead(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows/WatcherState@1", key = String)]
struct WatcherState {
    last_rows: Vec<(String, u64)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows/OwnerDummy@1", key = ())]
struct OwnerDummy;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows/PutRow@1", key = (), reply = ())]
struct PutRow {
    key: String,
    val: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows/RemoveRow@1", key = (), reply = ())]
struct RemoveRow {
    key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows/BatchOps@1", key = (), reply = ())]
struct BatchOps(Vec<(String, Option<u64>)>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows/MoveCursor@1", key = String, reply = ())]
struct MoveCursor(WindowSpec<String>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows/Ping@1", key = String, reply = ())]
struct Ping;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows/CursorWrap@1", key = String)]
struct CursorWrap {
    label: String,
    spec: WindowSpec<String>,
}

impl AsRef<WindowSpec<String>> for CursorWrap {
    fn as_ref(&self) -> &WindowSpec<String> {
        &self.spec
    }
}

struct FamilyOwner;

#[derive(Clone, funga_stroma::Face)]
struct FamilyOwnerFace {
    heads: FamilyRead<LogHead>,
    put: To<PutRow>,
    remove: To<RemoveRow>,
    batch: To<BatchOps>,
}

fn on_put(m: In<PutRow>, _st: &mut OwnerDummy, fam: FamilySlot<LogHead>) {
    let m = m.into_inner();
    let _ = fam.put(m.key, LogHead(m.val));
}

fn on_remove(m: In<RemoveRow>, _st: &mut OwnerDummy, fam: FamilySlot<LogHead>) {
    let _ = fam.remove(&m.into_inner().key);
}

fn on_batch(m: In<BatchOps>, _st: &mut OwnerDummy, fam: FamilySlot<LogHead>) {
    for (k, v) in m.into_inner().0 {
        match v {
            Some(val) => {
                let _ = fam.put(k, LogHead(val));
            }
            None => {
                let _ = fam.remove(&k);
            }
        }
    }
}

impl Plugin for FamilyOwner {
    type Face = FamilyOwnerFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<FamilyOwnerFace, SetupError> {
        let fam = s.family_slot::<LogHead>(());
        let heads = fam.read_only();
        let st = s.state_with((), OwnerDummy);
        let put = s.message::<PutRow>(());
        let remove = s.message::<RemoveRow>(());
        let batch = s.message::<BatchOps>(());
        s.group(st)
            .on_with(put, on_put, fam)
            .on_with(remove, on_remove, fam)
            .on_with(batch, on_batch, fam);
        Ok(FamilyOwnerFace {
            heads,
            put,
            remove,
            batch,
        })
    }
}

#[derive(Clone)]
struct WinObs {
    runs: Arc<AtomicU64>,
    #[allow(clippy::type_complexity)]
    last_rows: Arc<Mutex<Option<Vec<(String, u64)>>>>,
}

impl WinObs {
    fn new() -> Self {
        Self {
            runs: Arc::new(AtomicU64::new(0)),
            last_rows: Arc::new(Mutex::new(None)),
        }
    }
    fn runs(&self) -> u64 {
        self.runs.load(Ordering::Relaxed)
    }
    fn last(&self) -> Option<Vec<(String, u64)>> {
        self.last_rows.lock().clone()
    }
    fn record(&self, rows: &[(String, LogHead)]) {
        let snap: Vec<(String, u64)> = rows.iter().map(|(k, v)| (k.clone(), v.0)).collect();
        *self.last_rows.lock() = Some(snap);
        self.runs.fetch_add(1, Ordering::Relaxed);
    }
    fn record_none(&self) {
        *self.last_rows.lock() = None;
        self.runs.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
enum WinMode {
    Head(usize),
    Tail(usize),
    Around {
        spec: WindowSpec<String>,
        default_limit: usize,
        wrapped: bool,
    },
}

#[derive(Clone, Copy)]
enum AttachKind {
    Group,
    StandaloneSync,
    StandaloneAsync,
}

struct FlexibleWatcher {
    heads: FamilyRead<LogHead>,
    mode: WinMode,
    attach: AttachKind,
    optional: bool,
    obs: WinObs,
    fail_setup: bool,
}

struct FlexibleFace {
    set_cursor: Option<To<MoveCursor>>,
}

fn on_group_win(w: Window<LogHead>, st: &mut WatcherState, cfg: Config<WinObs>) {
    cfg.record(w.rows());
    st.last_rows = w.rows().iter().map(|(k, v)| (k.clone(), v.0)).collect();
}

fn on_group_opt_win(w: OptWindow<LogHead>, st: &mut WatcherState, cfg: Config<WinObs>) {
    match w.as_ref() {
        Some(win) => {
            cfg.record(win.rows());
            st.last_rows = win.rows().iter().map(|(k, v)| (k.clone(), v.0)).collect();
        }
        None => {
            cfg.record_none();
            st.last_rows.clear();
        }
    }
}

fn on_standalone_sync_win(w: Window<LogHead>, cfg: Config<WinObs>) {
    cfg.record(w.rows());
}

fn on_standalone_sync_opt_win(w: OptWindow<LogHead>, cfg: Config<WinObs>) {
    match w.as_ref() {
        Some(win) => cfg.record(win.rows()),
        None => cfg.record_none(),
    }
}

async fn on_standalone_async_win(w: Window<LogHead>, cfg: Config<WinObs>) {
    cfg.record(w.rows());
}

async fn on_standalone_async_opt_win(w: OptWindow<LogHead>, cfg: Config<WinObs>) {
    match w.as_ref() {
        Some(win) => cfg.record(win.rows()),
        None => cfg.record_none(),
    }
}

fn on_move_cursor(m: In<MoveCursor>, st: &mut WindowSpec<String>) {
    *st = m.into_inner().0;
}

fn on_move_cursor_wrap(m: In<MoveCursor>, st: &mut CursorWrap) {
    st.spec = m.into_inner().0;
}

impl Plugin for FlexibleWatcher {
    type Face = FlexibleFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<FlexibleFace, SetupError> {
        let mut set_cursor = None;
        let win = match self.mode {
            WinMode::Head(n) => s.window_head(self.heads, n),
            WinMode::Tail(n) => s.window_tail(self.heads, n),
            WinMode::Around {
                spec,
                default_limit,
                wrapped,
            } => {
                let msg = s.message::<MoveCursor>(key.to_string());
                set_cursor = Some(msg);
                if wrapped {
                    let cs = s.private_state_with(
                        key.clone(),
                        CursorWrap {
                            label: "wrap".into(),
                            spec,
                        },
                    );
                    s.group(cs).on(msg, on_move_cursor_wrap);
                    s.window_around(self.heads, cs.read_only(), default_limit)
                } else {
                    let cs = s.private_state_with(key.clone(), spec);
                    s.group(cs).on(msg, on_move_cursor);
                    s.window_around(self.heads, cs.read_only(), default_limit)
                }
            }
        };

        match (self.attach, self.optional) {
            (AttachKind::Group, false) => {
                let st = s.state_with(key.to_string(), WatcherState::default());
                s.group(st).on_with(win, on_group_win, self.obs);
            }
            (AttachKind::Group, true) => {
                let st = s.state_with(key.to_string(), WatcherState::default());
                s.group(st).on_with(win, on_group_opt_win, self.obs);
            }
            (AttachKind::StandaloneSync, false) => {
                s.actor(on_standalone_sync_win, (win, self.obs));
            }
            (AttachKind::StandaloneSync, true) => {
                s.actor(on_standalone_sync_opt_win, (win, self.obs));
            }
            (AttachKind::StandaloneAsync, false) => {
                s.actor(on_standalone_async_win, (win, self.obs));
            }
            (AttachKind::StandaloneAsync, true) => {
                s.actor(on_standalone_async_opt_win, (win, self.obs));
            }
        }

        if self.fail_setup {
            return Err(SetupError::new(
                "windows/fail-setup",
                "deliberate setup failure after wiring window",
                "test cleanup path",
            ));
        }
        Ok(FlexibleFace { set_cursor })
    }
}

struct PassiveWatcher {
    heads: FamilyRead<LogHead>,
    obs: WinObs,
}

struct PassiveFace {
    ping: To<Ping>,
}

fn on_ping(_: In<Ping>, dep: WindowDep<LogHead>, opt_dep: OptWindowDep<LogHead>, cfg: Config<WinObs>) {
    let _ = opt_dep;
    cfg.record(dep.rows());
}

impl Plugin for PassiveWatcher {
    type Face = PassiveFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<PassiveFace, SetupError> {
        let win = s.window_head(self.heads, 2);
        let ping = s.message::<Ping>(key.to_string());
        s.actor(on_ping, (ping, win, win, self.obs));
        Ok(PassiveFace { ping })
    }
}

fn wait_real_tasks_settle(rt: &Runtime, baseline: usize, deadline: Duration) -> usize {
    let start = Instant::now();
    loop {
        let n = rt.live_task_count();
        if n <= baseline || start.elapsed() >= deadline {
            return n;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn put(rt: &Runtime, owner: &FamilyOwnerFace, k: &str, v: u64) {
    owner.put.try_send(PutRow { key: k.into(), val: v }).expect("put");
    rt.run_until_idle(10_000);
}

fn remove(rt: &Runtime, owner: &FamilyOwnerFace, k: &str) {
    owner.remove.try_send(RemoveRow { key: k.into() }).expect("remove");
    rt.run_until_idle(10_000);
}

fn model_rows(map: &BTreeMap<String, u64>, default_limit: usize, spec: &WindowSpec<String>) -> Vec<(String, u64)> {
    let eff_limit = if spec.limit > 0 {
        spec.limit as usize
    } else {
        default_limit
    };
    if eff_limit == 0 {
        return Vec::new();
    }
    match spec.mode {
        1 => map.iter().take(eff_limit).map(|(k, v)| (k.clone(), *v)).collect(),
        2 => {
            if let Some(anchor) = spec.anchor.as_ref() {
                let mut before: Vec<(String, u64)> = if spec.before > 0 {
                    let mut r: Vec<(String, u64)> = map
                        .range((std::ops::Bound::Unbounded, std::ops::Bound::Excluded(anchor.clone())))
                        .rev()
                        .take(spec.before as usize)
                        .map(|(k, v)| (k.clone(), *v))
                        .collect();
                    r.reverse();
                    r
                } else {
                    Vec::new()
                };
                let after = map
                    .range((std::ops::Bound::Included(anchor.clone()), std::ops::Bound::Unbounded))
                    .take((spec.after as usize).saturating_add(usize::from(map.contains_key(anchor))))
                    .map(|(k, v)| (k.clone(), *v));
                before.extend(after);
                before.truncate(eff_limit);
                before
            } else {
                let mut r: Vec<(String, u64)> =
                    map.iter().rev().take(eff_limit).map(|(k, v)| (k.clone(), *v)).collect();
                r.reverse();
                r
            }
        }
        _ => {
            let mut r: Vec<(String, u64)> = map.iter().rev().take(eff_limit).map(|(k, v)| (k.clone(), *v)).collect();
            r.reverse();
            r
        }
    }
}

#[test]
fn stepped_window_around_mount_remove_leaks_no_relays() {
    let rt = Runtime::stepped(42);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    rt.run_until_idle(10_000);
    let baseline_tasks = rt.live_task_count();
    let baseline_wins = rt.native_window_count();
    let baseline_subs = rt.live_window_range_sub_count();

    for i in 0..200u32 {
        let (h, _) = rt
            .add(
                FlexibleWatcher {
                    heads: owner.heads,
                    mode: WinMode::Around {
                        spec: WindowSpec::around(format!("k-{i:03}"), 0, 0),
                        default_limit: 1,
                        wrapped: false,
                    },
                    attach: AttachKind::Group,
                    optional: false,
                    obs: WinObs::new(),
                    fail_setup: false,
                },
                format!("w-{i:03}"),
            )
            .expect("add watcher");
        rt.run_until_idle(10_000);
        rt.remove(h);
        rt.run_until_idle(10_000);
    }

    let remaining = rt.live_tasks();
    let relays = remaining.iter().filter(|n| n.contains("window-cursor-relay")).count();
    let after = rt.live_task_count();
    assert_eq!(
        relays, 0,
        "expected 0 leaked window-cursor-relay tasks on stepped runtime, found {relays} (baseline={baseline_tasks}, after={after})"
    );
    assert_eq!(after, baseline_tasks);
    assert_eq!(rt.native_window_count(), baseline_wins);
    assert_eq!(rt.live_window_range_sub_count(), baseline_subs);
}

#[test]
fn real_window_around_mount_remove_leaks_no_relays() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    std::thread::sleep(Duration::from_millis(20));
    let baseline = rt.live_task_count();
    let baseline_wins = rt.native_window_count();
    let baseline_subs = rt.live_window_range_sub_count();

    for i in 0..200u32 {
        let (h, _) = rt
            .add(
                FlexibleWatcher {
                    heads: owner.heads,
                    mode: WinMode::Around {
                        spec: WindowSpec::around(format!("k-{i:03}"), 0, 0),
                        default_limit: 1,
                        wrapped: false,
                    },
                    attach: AttachKind::Group,
                    optional: false,
                    obs: WinObs::new(),
                    fail_setup: false,
                },
                format!("w-{i:03}"),
            )
            .expect("add watcher");
        rt.remove(h);
    }

    let after = wait_real_tasks_settle(&rt, baseline, Duration::from_millis(500));
    assert_eq!(after, baseline);
    assert_eq!(rt.native_window_count(), baseline_wins);
    assert_eq!(rt.live_window_range_sub_count(), baseline_subs);
}

#[test]
fn change_to_key_b_does_not_run_window_holding_only_key_a() {
    let rt = Runtime::stepped(42);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    put(&rt, &owner, "a", 1);
    put(&rt, &owner, "b", 1);

    let cases = [
        ("grp-plain", AttachKind::Group, false, false),
        ("grp-wrap", AttachKind::Group, false, true),
        ("grp-opt", AttachKind::Group, true, false),
        ("sync-plain", AttachKind::StandaloneSync, false, false),
        ("sync-wrap", AttachKind::StandaloneSync, false, true),
        ("sync-opt", AttachKind::StandaloneSync, true, false),
        ("async-plain", AttachKind::StandaloneAsync, false, false),
        ("async-wrap", AttachKind::StandaloneAsync, false, true),
        ("async-opt", AttachKind::StandaloneAsync, true, false),
    ];

    let mut obs_list = Vec::new();
    for (name, attach, optional, wrapped) in cases {
        let obs = WinObs::new();
        let (_h, _) = rt
            .add(
                FlexibleWatcher {
                    heads: owner.heads,
                    mode: WinMode::Around {
                        spec: WindowSpec::around("a".into(), 0, 0),
                        default_limit: 1,
                        wrapped,
                    },
                    attach,
                    optional,
                    obs: obs.clone(),
                    fail_setup: false,
                },
                name,
            )
            .expect("add watcher");
        obs_list.push((name, obs));
    }
    rt.run_until_idle(10_000);

    let before: Vec<u64> = obs_list.iter().map(|(_, o)| o.runs()).collect();
    for (name, o) in &obs_list {
        assert_eq!(o.last(), Some(vec![("a".into(), 1)]), "{name} initial rows");
    }

    for v in 2..=11u64 {
        put(&rt, &owner, "b", v);
    }

    for ((name, o), b) in obs_list.iter().zip(before.iter()) {
        assert_eq!(
            o.runs() - b,
            0,
            "{name} ran {} extra times on changes to key `b`",
            o.runs() - b
        );
    }

    put(&rt, &owner, "a", 2);
    for ((name, o), b) in obs_list.iter().zip(before.iter()) {
        assert_eq!(o.runs() - b, 1, "{name} must wake on change to key `a`");
        assert_eq!(o.last(), Some(vec![("a".into(), 2)]), "{name} updated rows");
    }
}

#[test]
fn all_window_kinds_stop_replace_and_failed_setup_leak_nothing() {
    let rt = Runtime::stepped(99);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    put(&rt, &owner, "a", 1);
    rt.run_until_idle(10_000);

    let base_tasks = rt.live_task_count();
    let base_actors = rt.live_actor_count();
    let base_scopes = rt.live_scope_count();
    let base_wins = rt.native_window_count();
    let base_subs = rt.live_window_range_sub_count();

    let modes = [
        WinMode::Head(2),
        WinMode::Tail(2),
        WinMode::Around {
            spec: WindowSpec::around("a".into(), 0, 0),
            default_limit: 1,
            wrapped: false,
        },
        WinMode::Around {
            spec: WindowSpec::around("a".into(), 1, 1),
            default_limit: 3,
            wrapped: true,
        },
    ];
    let attaches = [
        AttachKind::Group,
        AttachKind::StandaloneSync,
        AttachKind::StandaloneAsync,
    ];

    let mut idx = 0u32;
    for mode in &modes {
        for attach in attaches {
            for optional in [false, true] {
                idx += 1;
                // Failed setup path.
                let err = rt.add(
                    FlexibleWatcher {
                        heads: owner.heads,
                        mode: mode.clone(),
                        attach,
                        optional,
                        obs: WinObs::new(),
                        fail_setup: true,
                    },
                    format!("fail-{idx}"),
                );
                assert!(err.is_err(), "expected deliberate SetupError");
                rt.run_until_idle(10_000);
                assert_eq!(rt.live_task_count(), base_tasks, "task leak on fail-{idx}");
                assert_eq!(rt.native_window_count(), base_wins, "window leak on fail-{idx}");
                assert_eq!(
                    rt.live_window_range_sub_count(),
                    base_subs,
                    "range sub leak on fail-{idx}"
                );

                // Mount, stop/remove, replace.
                let (h1, _) = rt
                    .add(
                        FlexibleWatcher {
                            heads: owner.heads,
                            mode: mode.clone(),
                            attach,
                            optional,
                            obs: WinObs::new(),
                            fail_setup: false,
                        },
                        format!("rep-{idx}"),
                    )
                    .expect("mount");
                rt.run_until_idle(10_000);
                rt.remove(h1);
                rt.run_until_idle(10_000);
                let obs2 = WinObs::new();
                let (h2, _) = rt
                    .add(
                        FlexibleWatcher {
                            heads: owner.heads,
                            mode: mode.clone(),
                            attach,
                            optional,
                            obs: obs2.clone(),
                            fail_setup: false,
                        },
                        format!("rep-{idx}"),
                    )
                    .expect("replace");
                rt.run_until_idle(10_000);
                assert_eq!(obs2.last(), Some(vec![("a".into(), 1)]));
                rt.remove(h2);
                rt.run_until_idle(10_000);
            }
        }
    }

    assert_eq!(rt.live_task_count(), base_tasks);
    assert_eq!(rt.live_actor_count(), base_actors);
    assert_eq!(rt.live_scope_count(), base_scopes);
    assert_eq!(rt.native_window_count(), base_wins);
    assert_eq!(rt.live_window_range_sub_count(), base_subs);
}

#[test]
fn head_tail_around_and_passive_boundary_rules() {
    let rt = Runtime::stepped(123);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    for (k, v) in [("b", 2), ("d", 4), ("f", 6), ("h", 8)] {
        put(&rt, &owner, k, v);
    }

    let head_obs = WinObs::new();
    let (_hh, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Head(2),
                attach: AttachKind::Group,
                optional: false,
                obs: head_obs.clone(),
                fail_setup: false,
            },
            "head",
        )
        .expect("head");

    let tail_obs = WinObs::new();
    let (_ht, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Tail(2),
                attach: AttachKind::Group,
                optional: false,
                obs: tail_obs.clone(),
                fail_setup: false,
            },
            "tail",
        )
        .expect("tail");

    let around_obs = WinObs::new();
    let (_ha, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: WindowSpec::around("d".into(), 1, 1),
                    default_limit: 3,
                    wrapped: false,
                },
                attach: AttachKind::Group,
                optional: false,
                obs: around_obs.clone(),
                fail_setup: false,
            },
            "around",
        )
        .expect("around");

    let dep_obs = WinObs::new();
    let (_hd, dep_face) = rt
        .add(
            PassiveWatcher {
                heads: owner.heads,
                obs: dep_obs.clone(),
            },
            "passive",
        )
        .expect("passive");
    rt.run_until_idle(10_000);

    assert_eq!(head_obs.last(), Some(vec![("b".into(), 2), ("d".into(), 4)]));
    assert_eq!(tail_obs.last(), Some(vec![("f".into(), 6), ("h".into(), 8)]));
    assert_eq!(
        around_obs.last(),
        Some(vec![("b".into(), 2), ("d".into(), 4), ("f".into(), 6)])
    );
    assert_eq!(dep_obs.runs(), 0, "WindowDep/OptWindowDep must not trigger");

    // Change past head end: head must not run; tail sees end update.
    let h0 = head_obs.runs();
    let a0 = around_obs.runs();
    put(&rt, &owner, "z", 99);
    assert_eq!(head_obs.runs(), h0, "head must ignore insert past end");
    assert_eq!(around_obs.runs(), a0, "around must ignore insert past last_post");
    assert_eq!(tail_obs.last(), Some(vec![("h".into(), 8), ("z".into(), 99)]));

    // Insert at start: head sees it; tail ignores it; around ignores key before first_pre.
    let t0 = tail_obs.runs();
    let a1 = around_obs.runs();
    put(&rt, &owner, "a", 1);
    assert_eq!(head_obs.last(), Some(vec![("a".into(), 1), ("b".into(), 2)]));
    assert_eq!(tail_obs.runs(), t0, "tail must ignore insert before start");
    assert_eq!(around_obs.runs(), a1, "around must ignore insert before first_pre");

    // Removal inside head pulls next row in; removal inside tail pulls earlier row in.
    remove(&rt, &owner, "a");
    assert_eq!(head_obs.last(), Some(vec![("b".into(), 2), ("d".into(), 4)]));
    remove(&rt, &owner, "z");
    assert_eq!(tail_obs.last(), Some(vec![("f".into(), 6), ("h".into(), 8)]));

    // Removal of the anchor's own row: one before and one after stay, and none comes in its place.
    remove(&rt, &owner, "d");
    assert_eq!(around_obs.last(), Some(vec![("b".into(), 2), ("f".into(), 6)]));

    assert_eq!(dep_obs.runs(), 0, "passive watcher stayed quiet across mutations");
    dep_face.ping.try_send(Ping).expect("ping");
    rt.run_until_idle(10_000);
    assert_eq!(dep_obs.runs(), 1);
    assert_eq!(dep_obs.last(), Some(vec![("b".into(), 2), ("f".into(), 6)]));
}

#[test]
fn edge_cursor_and_row_change_simultaneously() {
    let rt = Runtime::stepped(201);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("owner");
    put(&rt, &owner, "k1", 10);
    put(&rt, &owner, "k5", 50);

    let obs = WinObs::new();
    let (_h, face) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: WindowSpec::around("k1".into(), 0, 0),
                    default_limit: 1,
                    wrapped: true,
                },
                attach: AttachKind::Group,
                optional: false,
                obs: obs.clone(),
                fail_setup: false,
            },
            "cur-row",
        )
        .expect("watcher");
    rt.run_until_idle(10_000);
    assert_eq!(obs.last(), Some(vec![("k1".into(), 10)]));

    // Change cursor and rows without settling between them.
    face.set_cursor
        .expect("cursor")
        .try_send(MoveCursor(WindowSpec::around("k5".into(), 0, 0)))
        .expect("move");
    owner
        .put
        .try_send(PutRow {
            key: "k1".into(),
            val: 11,
        })
        .expect("put k1");
    owner
        .put
        .try_send(PutRow {
            key: "k5".into(),
            val: 55,
        })
        .expect("put k5");
    rt.run_until_idle(10_000);
    assert_eq!(obs.last(), Some(vec![("k5".into(), 55)]));
}

#[test]
fn edge_burst_coalesces_to_true_rows() {
    let rt = Runtime::stepped(202);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("owner");
    let obs = WinObs::new();
    let (_h, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Tail(5),
                attach: AttachKind::Group,
                optional: false,
                obs: obs.clone(),
                fail_setup: false,
            },
            "burst",
        )
        .expect("watcher");
    rt.run_until_idle(10_000);

    let mut ops = Vec::new();
    let mut model = BTreeMap::new();
    for i in 0..500u64 {
        let k = format!("k-{:03}", i % 40);
        if i % 7 == 0 {
            ops.push((k.clone(), None));
            model.remove(&k);
        } else {
            ops.push((k.clone(), Some(i)));
            model.insert(k, i);
        }
    }
    owner.batch.try_send(BatchOps(ops)).expect("batch");
    rt.run_until_idle(10_000);

    let expected = model_rows(&model, 5, &WindowSpec::tail(5));
    assert_eq!(obs.last(), Some(expected));
}

#[test]
fn edge_empty_range_that_then_fills() {
    let rt = Runtime::stepped(203);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("owner");

    let empty_obs = WinObs::new();
    let (_he, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: WindowSpec::around("m".into(), 0, 0),
                    default_limit: 1,
                    wrapped: false,
                },
                attach: AttachKind::Group,
                optional: false,
                obs: empty_obs.clone(),
                fail_setup: false,
            },
            "empty-around",
        )
        .expect("watcher");
    let zero_lim_obs = WinObs::new();
    let (_hz, zero_face) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: WindowSpec::head(0),
                    default_limit: 0,
                    wrapped: false,
                },
                attach: AttachKind::Group,
                optional: false,
                obs: zero_lim_obs.clone(),
                fail_setup: false,
            },
            "zero-lim",
        )
        .expect("zero-lim");
    rt.run_until_idle(10_000);
    assert_eq!(empty_obs.last(), Some(vec![]));
    assert_eq!(zero_lim_obs.last(), Some(vec![]));

    let r0 = empty_obs.runs();
    put(&rt, &owner, "a", 1);
    put(&rt, &owner, "b", 2);
    assert_eq!(empty_obs.runs(), r0, "keys < 'm' must not wake empty around('m')");

    put(&rt, &owner, "m", 10);
    assert_eq!(empty_obs.last(), Some(vec![("m".into(), 10)]));
    assert_eq!(zero_lim_obs.last(), Some(vec![]));

    zero_face
        .set_cursor
        .expect("cursor")
        .try_send(MoveCursor(WindowSpec::head(2)))
        .expect("expand");
    rt.run_until_idle(10_000);
    assert_eq!(zero_lim_obs.last(), Some(vec![("a".into(), 1), ("b".into(), 2)]));
}

#[test]
fn edge_family_removal_wakes_opt_window() {
    for (label, seed_row) in [("non-empty", true), ("empty", false)] {
        let rt = Runtime::stepped(300);
        let (owner_h, owner) = rt.add(FamilyOwner, ()).expect("owner");
        if seed_row {
            put(&rt, &owner, "a", 1);
        }
        let mut watchers = Vec::new();
        for (name, mode, attach) in [
            ("grp-head", WinMode::Head(2), AttachKind::Group),
            ("grp-tail", WinMode::Tail(2), AttachKind::Group),
            (
                "grp-around",
                WinMode::Around {
                    spec: WindowSpec::around("a".into(), 0, 0),
                    default_limit: 1,
                    wrapped: false,
                },
                AttachKind::Group,
            ),
            (
                "sync-around",
                WinMode::Around {
                    spec: WindowSpec::around("a".into(), 0, 0),
                    default_limit: 1,
                    wrapped: false,
                },
                AttachKind::StandaloneSync,
            ),
            (
                "async-around",
                WinMode::Around {
                    spec: WindowSpec::around("a".into(), 0, 0),
                    default_limit: 1,
                    wrapped: false,
                },
                AttachKind::StandaloneAsync,
            ),
        ] {
            let obs = WinObs::new();
            let (_h, _) = rt
                .add(
                    FlexibleWatcher {
                        heads: owner.heads,
                        mode,
                        attach,
                        optional: true,
                        obs: obs.clone(),
                        fail_setup: false,
                    },
                    format!("{label}-{name}"),
                )
                .expect("opt watcher");
            watchers.push((name, obs));
        }
        rt.run_until_idle(10_000);
        let expected_init = if seed_row { vec![("a".into(), 1)] } else { vec![] };
        for (name, obs) in &watchers {
            assert_eq!(obs.last(), Some(expected_init.clone()), "{label}/{name} init");
        }

        rt.remove(owner_h);
        rt.run_until_idle(10_000);
        for (name, obs) in &watchers {
            assert_eq!(
                obs.last(),
                None,
                "{label}/{name} OptWindow must deliver None after family removal"
            );
        }
    }
}

struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn gen_range(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }
}

#[test]
fn randomised_window_matches_plain_model() {
    let rt = Runtime::stepped(0x51a0);
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("owner");
    let keys: Vec<String> = (0..12).map(|i| format!("k{i:02}")).collect();

    let head_obs = WinObs::new();
    let (_hh, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Head(3),
                attach: AttachKind::Group,
                optional: false,
                obs: head_obs.clone(),
                fail_setup: false,
            },
            "m-head",
        )
        .expect("head");

    let tail_obs = WinObs::new();
    let (_ht, _) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Tail(3),
                attach: AttachKind::StandaloneSync,
                optional: false,
                obs: tail_obs.clone(),
                fail_setup: false,
            },
            "m-tail",
        )
        .expect("tail");

    let mut cur_spec = WindowSpec::around("k05".into(), 1, 1);
    let around_obs = WinObs::new();
    let (_ha, around_face) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: cur_spec.clone(),
                    default_limit: 3,
                    wrapped: false,
                },
                attach: AttachKind::Group,
                optional: false,
                obs: around_obs.clone(),
                fail_setup: false,
            },
            "m-around",
        )
        .expect("around");

    let mut cur_wrap = WindowSpec::around("k03".into(), 0, 0);
    let wrap_obs = WinObs::new();
    let (_hw, wrap_face) = rt
        .add(
            FlexibleWatcher {
                heads: owner.heads,
                mode: WinMode::Around {
                    spec: cur_wrap.clone(),
                    default_limit: 1,
                    wrapped: true,
                },
                attach: AttachKind::StandaloneAsync,
                optional: false,
                obs: wrap_obs.clone(),
                fail_setup: false,
            },
            "m-wrap",
        )
        .expect("wrap");

    rt.run_until_idle(10_000);
    let mut model = BTreeMap::<String, u64>::new();
    let mut rng = XorShift64(0xdead_beef_cafe_babe);

    let random_spec = |rng: &mut XorShift64, keys: &[String]| -> WindowSpec<String> {
        match rng.gen_range(5) {
            0 => WindowSpec::head(rng.gen_range(5) as u32),
            1 => WindowSpec::tail(rng.gen_range(5) as u32),
            2 => WindowSpec::around(keys[rng.gen_range(keys.len())].clone(), 0, 0),
            3 => WindowSpec::around(
                keys[rng.gen_range(keys.len())].clone(),
                rng.gen_range(4) as u32,
                rng.gen_range(4) as u32,
            ),
            _ => {
                let mut spec = WindowSpec::around(keys[rng.gen_range(keys.len())].clone(), 4, 2);
                spec.limit = 2;
                spec
            }
        }
    };

    for step in 0..300u64 {
        let head_before = head_obs.runs();
        let tail_before = tail_obs.runs();
        let head_prev = model_rows(&model, 3, &WindowSpec::head(3));
        let tail_prev = model_rows(&model, 3, &WindowSpec::tail(3));

        match rng.gen_range(6) {
            0..=2 => {
                let k = keys[rng.gen_range(keys.len())].clone();
                let v = (rng.next() % 50) + 1;
                model.insert(k.clone(), v);
                owner.put.try_send(PutRow { key: k, val: v }).expect("put");
            }
            3 => {
                let k = keys[rng.gen_range(keys.len())].clone();
                model.remove(&k);
                owner.remove.try_send(RemoveRow { key: k }).expect("remove");
            }
            4 => {
                if rng.gen_range(2) == 0 {
                    cur_spec = random_spec(&mut rng, &keys);
                    around_face
                        .set_cursor
                        .expect("cursor")
                        .try_send(MoveCursor(cur_spec.clone()))
                        .expect("move");
                } else {
                    cur_wrap = random_spec(&mut rng, &keys);
                    wrap_face
                        .set_cursor
                        .expect("wrap cursor")
                        .try_send(MoveCursor(cur_wrap.clone()))
                        .expect("move wrap");
                }
            }
            _ => {
                // Burst combining cursor move and multiple row changes.
                let mut ops = Vec::new();
                for _ in 0..4 {
                    let k = keys[rng.gen_range(keys.len())].clone();
                    if rng.gen_range(3) == 0 {
                        model.remove(&k);
                        ops.push((k, None));
                    } else {
                        let v = (rng.next() % 50) + 1;
                        model.insert(k.clone(), v);
                        ops.push((k, Some(v)));
                    }
                }
                owner.batch.try_send(BatchOps(ops)).expect("batch");
                cur_spec = random_spec(&mut rng, &keys);
                around_face
                    .set_cursor
                    .expect("cursor")
                    .try_send(MoveCursor(cur_spec.clone()))
                    .expect("move");
            }
        }
        rt.run_until_idle(20_000);

        let head_exp = model_rows(&model, 3, &WindowSpec::head(3));
        let tail_exp = model_rows(&model, 3, &WindowSpec::tail(3));
        let around_exp = model_rows(&model, 3, &cur_spec);
        let wrap_exp = model_rows(&model, 1, &cur_wrap);

        assert_eq!(head_obs.last(), Some(head_exp.clone()), "step {step} head");
        assert_eq!(tail_obs.last(), Some(tail_exp.clone()), "step {step} tail");
        assert_eq!(
            around_obs.last(),
            Some(around_exp),
            "step {step} around spec={cur_spec:?}"
        );
        assert_eq!(wrap_obs.last(), Some(wrap_exp), "step {step} wrap spec={cur_wrap:?}");
        if head_exp == head_prev {
            assert_eq!(head_obs.runs(), head_before, "step {step} spare head run");
        }
        if tail_exp == tail_prev {
            assert_eq!(tail_obs.runs(), tail_before, "step {step} spare tail run");
        }
    }
}

#[cfg(feature = "faults")]
#[test]
fn fault_sweep_a_failed_family_write_does_not_reach_the_window() {
    use funga_stroma::faults::{Fault, Plan, sweep};
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(8, |s| s.parse().unwrap()),
        [Plan::default().once("windows/PutRow@1", Fault::Fail)],
        |rt| {
            let (_, owner) = rt.add(FamilyOwner, ()).unwrap();
            let obs = WinObs::new();
            let (h, _) = rt
                .add(
                    FlexibleWatcher {
                        heads: owner.heads,
                        mode: WinMode::Around {
                            spec: WindowSpec::around("k".to_owned(), 0, 0),
                            default_limit: 1,
                            wrapped: false,
                        },
                        attach: AttachKind::Group,
                        optional: false,
                        obs: obs.clone(),
                        fail_setup: false,
                    },
                    "watcher",
                )
                .unwrap();
            rt.run_until_settled(10_000);
            let runs = obs.runs();
            let put_row = |val| rt.block_on(owner.put.ask(PutRow { key: "k".into(), val })).unwrap();
            assert!(matches!(put_row(1), Err(funga_stroma::CallError::Failed(_))));
            rt.run_until_settled(10_000);
            assert_eq!(obs.runs(), runs);
            put_row(2).unwrap();
            rt.run_until_settled(10_000);
            assert_eq!(obs.last(), Some(vec![("k".into(), 2)]));
            rt.remove(h);
            assert_eq!(rt.native_window_count(), 0);
            Ok(())
        },
    )
    .unwrap();
}
