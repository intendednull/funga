//! Two-state handler group (`s.group((a, b))`) parity in WebAssembly modules:
//! all four borrow modes (sync & async), rollback on `Err`, trap/crash keeping committed states
//! and discarding uncommitted writes, selective waking (both guest-side and host-side watchers),
//! combined watcher waking once with both new values, and `s.group((a, a))` refused at setup.
use funga_stroma::{CallError, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To, Watch};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Alpha@1", key = ())]
struct GuestAlpha(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Beta@1", key = ())]
struct GuestBeta(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/AlphaWakes@1", key = ())]
struct GuestAlphaWakes(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BetaWakes@1", key = ())]
struct GuestBetaWakes(Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BothWakes@1", key = ())]
struct GuestBothWakes(Vec<(u64, u64)>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBoth@1", key = (), reply = (u64, u64))]
struct GuestSetBoth(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetAlpha@1", key = (), reply = (u64, u64))]
struct GuestSetAlpha(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBeta@1", key = (), reply = (u64, u64))]
struct GuestSetBeta(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookBoth@1", key = (), reply = (u64, u64, u32))]
struct GuestLookBoth;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookAsync@1", key = (), reply = (u64, u64))]
struct GuestLookAsync;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBothAsync@1", key = (), reply = (u64, u64))]
struct GuestSetBothAsync(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FailBoth@1", key = (), reply = (u64, u64))]
struct GuestFailBoth(u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/CrashBoth@1", key = (), reply = (u64, u64))]
struct GuestCrashBoth(u64, u64);

struct PairClient {
    host_aw: Arc<Mutex<Vec<u64>>>,
    host_bw: Arc<Mutex<Vec<u64>>>,
}

struct PairClientFace {
    alpha: Read<GuestAlpha>,
    beta: Read<GuestBeta>,
    alpha_wakes: Read<GuestAlphaWakes>,
    beta_wakes: Read<GuestBetaWakes>,
    both_wakes: Read<GuestBothWakes>,
    set_both: To<GuestSetBoth>,
    set_alpha: To<GuestSetAlpha>,
    set_beta: To<GuestSetBeta>,
    look: To<GuestLookBoth>,
    look_async: To<GuestLookAsync>,
    set_both_async: To<GuestSetBothAsync>,
    fail_both: To<GuestFailBoth>,
    crash_both: To<GuestCrashBoth>,
}

impl Plugin for PairClient {
    type Face = PairClientFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<PairClientFace, SetupError> {
        let alpha = s.import_state_from::<GuestAlpha>("group-pair", ());
        let beta = s.import_state_from::<GuestBeta>("group-pair", ());
        let aw = self.host_aw;
        s.actor(
            move |w: Watch<GuestAlpha>| {
                aw.lock().push(w.0);
            },
            alpha,
        );
        let bw = self.host_bw;
        s.actor(
            move |w: Watch<GuestBeta>| {
                bw.lock().push(w.0);
            },
            beta,
        );
        Ok(PairClientFace {
            alpha,
            beta,
            alpha_wakes: s.import_state_from("group-pair", ()),
            beta_wakes: s.import_state_from("group-pair", ()),
            both_wakes: s.import_state_from("group-pair", ()),
            set_both: s.import_message_from("group-pair", ()),
            set_alpha: s.import_message_from("group-pair", ()),
            set_beta: s.import_message_from("group-pair", ()),
            look: s.import_message_from("group-pair", ()),
            look_async: s.import_message_from("group-pair", ()),
            set_both_async: s.import_message_from("group-pair", ()),
            fail_both: s.import_message_from("group-pair", ()),
            crash_both: s.import_message_from("group-pair", ()),
        })
    }
}

macro_rules! ask {
    ($rt:expr, $to:expr, $m:expr) => {{
        let (to, m) = ($to, $m);
        $rt.block_on(async move { to.ask(m).await }).unwrap()
    }};
}

fn wait_until(pred: impl Fn() -> bool) {
    let dl = Instant::now() + Duration::from_secs(10);
    while !pred() {
        assert!(Instant::now() < dl, "timed out waiting");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn guest_two_state_group_matches_native_behavior() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let eng = wt_engine(WtConfig::default()).unwrap();
    let m = host
        .load(
            &module_tests::wasm("test-group-pair"),
            &eng,
            &Arrangement::for_runtime(&rt),
            LoadOpts {
                name: Some("group-pair".into()),
                ..Default::default()
            },
        )
        .unwrap();
    host.wait_status(&m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(20))
        .unwrap();

    let host_aw = Arc::new(Mutex::new(Vec::new()));
    let host_bw = Arc::new(Mutex::new(Vec::new()));
    let (_, f) = rt
        .add(
            PairClient {
                host_aw: host_aw.clone(),
                host_bw: host_bw.clone(),
            },
            (),
        )
        .unwrap();

    wait_until(|| !host_aw.lock().is_empty() && !host_bw.lock().is_empty());
    assert_eq!(ask!(rt, f.look, GuestLookBoth).unwrap(), (1, 10, 0));

    // Read-only handlers (&A, &B) write nothing back.
    let noops0 = rt.noop_publishes();
    assert_eq!(ask!(rt, f.look, GuestLookBoth).unwrap(), (1, 10, 0));
    assert_eq!(ask!(rt, f.look_async, GuestLookAsync).unwrap(), (1, 10));
    assert_eq!(rt.noop_publishes(), noops0);

    // Clear host wake logs after initial snapshot.
    host_aw.lock().clear();
    host_bw.lock().clear();
    let va0 = f.alpha.meta().unwrap().version;
    let vb0 = f.beta.meta().unwrap().version;

    // 1. Mutate only Beta (&A, &mut B): Beta wakes, Alpha does NOT wake.
    assert_eq!(ask!(rt, f.set_beta, GuestSetBeta(20)).unwrap(), (1, 20));
    wait_until(|| host_bw.lock().as_slice() == [20]);
    std::thread::sleep(Duration::from_millis(20));
    assert!(
        host_aw.lock().is_empty(),
        "Alpha watcher must not wake on Beta-only change"
    );
    assert_eq!(f.alpha.meta().unwrap().version, va0);
    assert_eq!(f.beta.meta().unwrap().version, vb0 + 1);
    assert_eq!(f.alpha_wakes.get().unwrap().unwrap().0, vec![1]);
    assert_eq!(f.beta_wakes.get().unwrap().unwrap().0, vec![10, 20]);

    // 2. Mutate only Beta through (&mut A, &mut B) leaving Alpha equal: Alpha still NOT woken.
    assert_eq!(ask!(rt, f.set_both, GuestSetBoth(1, 25)).unwrap(), (1, 25));
    wait_until(|| host_bw.lock().as_slice() == [20, 25]);
    std::thread::sleep(Duration::from_millis(20));
    assert!(host_aw.lock().is_empty());
    assert_eq!(f.alpha.meta().unwrap().version, va0);
    assert_eq!(f.beta.meta().unwrap().version, vb0 + 2);
    assert_eq!(f.alpha_wakes.get().unwrap().unwrap().0, vec![1]);

    // 3. Mutate only Alpha (&mut A, &B): Alpha wakes, Beta does NOT wake.
    assert_eq!(ask!(rt, f.set_alpha, GuestSetAlpha(2)).unwrap(), (2, 25));
    wait_until(|| host_aw.lock().as_slice() == [2]);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(host_bw.lock().as_slice(), [20, 25]);
    assert_eq!(f.alpha.meta().unwrap().version, va0 + 1);
    assert_eq!(f.beta.meta().unwrap().version, vb0 + 2);
    assert_eq!(f.alpha_wakes.get().unwrap().unwrap().0, vec![1, 2]);
    assert_eq!(f.beta_wakes.get().unwrap().unwrap().0, vec![10, 20, 25]);

    // 4. Mutate BOTH in one turn (sync and async): combined watcher sees each pair atomically once.
    let before_both = f.both_wakes.get().unwrap().unwrap().0.len();
    assert_eq!(ask!(rt, f.set_both, GuestSetBoth(3, 30)).unwrap(), (3, 30));
    wait_until(|| f.both_wakes.get().unwrap().unwrap().0.len() >= before_both + 1);
    std::thread::sleep(Duration::from_millis(20));
    let seen = f.both_wakes.get().unwrap().unwrap().0;
    assert_eq!(seen.len(), before_both + 1);
    assert_eq!(seen.last(), Some(&(3, 30)));

    assert_eq!(ask!(rt, f.set_both_async, GuestSetBothAsync(4, 40)).unwrap(), (4, 40));
    assert_eq!(f.alpha.get().unwrap(), Some(GuestAlpha(4)));
    assert_eq!(f.beta.get().unwrap(), Some(GuestBeta(40)));

    // 5. Rollback on Err: neither Alpha nor Beta changes, Local keeps increment.
    let before_fail_seen = ask!(rt, f.look, GuestLookBoth).unwrap().2;
    let va_fail = f.alpha.meta().unwrap().version;
    let vb_fail = f.beta.meta().unwrap().version;
    let err = ask!(rt, f.fail_both, GuestFailBoth(999, 888)).unwrap_err();
    assert!(matches!(err, CallError::Failed(ref s) if s.contains("rolled back both")));
    assert_eq!(f.alpha.get().unwrap(), Some(GuestAlpha(4)));
    assert_eq!(f.beta.get().unwrap(), Some(GuestBeta(40)));
    assert_eq!(f.alpha.meta().unwrap().version, va_fail);
    assert_eq!(f.beta.meta().unwrap().version, vb_fail);
    assert_eq!(ask!(rt, f.look, GuestLookBoth).unwrap(), (4, 40, before_fail_seen + 1));

    // 6. Crash/trap: uncommitted writes (777, 666) are gone, committed (4, 40) remain on the host.
    let crash_res = ask!(rt, f.crash_both, GuestCrashBoth(777, 666));
    assert!(
        matches!(crash_res, Err(CallError::Crashed(_) | CallError::Stopped)),
        "expected crash error, got {crash_res:?}"
    );
    assert_eq!(f.alpha.get().unwrap(), Some(GuestAlpha(4)));
    assert_eq!(f.beta.get().unwrap(), Some(GuestBeta(40)));
    assert_eq!(f.alpha.meta().unwrap().version, va_fail);
    assert_eq!(f.beta.meta().unwrap().version, vb_fail);

    host.unload(&m.m, Duration::from_secs(10)).unwrap();
    rt.shutdown();
}

#[test]
fn guest_same_slot_twice_fails_setup_with_clear_message() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let eng = wt_engine(WtConfig::default()).unwrap();
    let m = host
        .load(
            &module_tests::wasm("test-group-pair-dup"),
            &eng,
            &Arrangement::for_runtime(&rt),
            LoadOpts {
                name: Some("group-pair-dup".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let st = host
        .wait_status(
            &m.m,
            |s| matches!(s, ModStatus::Failed(_) | ModStatus::Running),
            Duration::from_secs(20),
        )
        .unwrap();
    let ModStatus::Failed(why) = st else {
        panic!("expected ModStatus::Failed for s.group((a, a)), got {st:?}");
    };
    assert!(
        why.contains("same state slot twice") && why.contains("s.group(a)"),
        "unexpected guest setup error: {why}"
    );
    host.unload(&m.m, Duration::from_secs(10)).unwrap();
    rt.shutdown();
}
