//! Integration tests for `funga_stroma_host::Host::attach`, `HostBuilder`, `Grants`, `Grant`,
//! `ModuleLoad`, `Loaded`, and `LoadedAt` against real built WebAssembly modules.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use example_clock::Time;
use example_counter::{Bonus, Counter, Step};
use example_make_call::{AuditPing, CheckoutReq, QuoteReq};
use example_read_state::{BonusOffset, DashboardSummary, SensorReading};
use funga_stroma::{CallError, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, State};
use funga_stroma_host::decl;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::{DefaultPolicy, Dir, GrantError, RateLimit};
use funga_stroma_host::wt::{WtConfig, engine};
use funga_stroma_host::{Host, HostError};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use test_runtime_types::{EchoReq, FamCmd, Item, PubIncReq, PubState, SpinReq};

fn wasm_path(file: &str) -> PathBuf {
    module_tests::wasm_dir().join(file)
}

struct BonusSource(u64);
impl Plugin for BonusSource {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), Bonus(self.0));
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "sensor/Reading@1", key = ())]
struct HostSensorReading {
    celsius_milli: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "bonus/Offset@1", key = ())]
struct HostBonusOffset {
    delta_milli: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "pricing/Quote@1", key = (), reply = u64)]
struct HostQuoteReq {
    units: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "audit/Ping@1", key = (), reply = ())]
struct HostAuditPing {
    sku: String,
    total_cents: u64,
}

struct SensorSource(i64);
impl Plugin for SensorSource {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), HostSensorReading { celsius_milli: self.0 });
        Ok(())
    }
}

struct OffsetSource(i64);
impl Plugin for OffsetSource {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), HostBonusOffset { delta_milli: self.0 });
        Ok(())
    }
}

struct PricingPlugin;
impl Plugin for PricingPlugin {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let quote = s.message::<HostQuoteReq>(());
        s.actor(|m: In<HostQuoteReq>| Reply(u64::from(m.value().units) * 250), quote);
        Ok(())
    }
}

struct AuditPlugin(Arc<AtomicUsize>);
impl Plugin for AuditPlugin {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let ping = s.message::<HostAuditPing>(());
        let count = self.0;
        s.actor(
            move |_m: In<HostAuditPing>| {
                count.fetch_add(1, Ordering::SeqCst);
                Reply(())
            },
            ping,
        );
        Ok(())
    }
}

#[test]
fn happy_path_ask_try_send_read_restart_unload_on_real_and_stepped() {
    for stepped in [false, true] {
        let rt = if stepped {
            Runtime::stepped(101)
        } else {
            Runtime::builder().native_workers(2).module_workers(1).build()
        };
        rt.add(BonusSource(10), ()).unwrap();

        let host = Host::attach(&rt).unwrap();
        host.grants().allow_state::<Bonus>("counter", "host").unwrap();
        let counter = host
            .load_file(wasm_path("example_counter.wasm"))
            .name("counter")
            .start(Duration::from_secs(10))
            .unwrap();

        assert_eq!(counter.name(), "counter");
        assert_eq!(counter.status(), ModStatus::Running);

        let total = rt.block_on(counter.ask(Step(5))).unwrap().unwrap();
        assert_eq!(total, 15);

        counter.try_send(Step(3)).unwrap();
        let after = rt.block_on(counter.ask(Step(0))).unwrap().unwrap();
        assert_eq!(after, 38);
        let state = counter.read::<Counter>().unwrap().unwrap();
        assert_eq!(state.value, 38);
        assert!(!state.restarted);

        let prev_gen = counter.mod_shared().instance_gen();
        counter.restart("reload", Duration::from_secs(10)).unwrap();
        assert!(counter.mod_shared().instance_gen() > prev_gen);
        assert_eq!(counter.status(), ModStatus::Running);
        assert_eq!(rt.block_on(counter.ask(Step(2))).unwrap().unwrap(), 50);

        let rep = counter.unload(Duration::from_secs(5)).unwrap();
        assert!(rep.slots_left.is_empty());
        assert_eq!(counter.status(), ModStatus::Unloaded);
        assert!(matches!(
            rt.block_on(counter.ask(Step(1))).unwrap(),
            Err(CallError::Gone(_))
        ));
        assert!(matches!(counter.try_send(Step(1)), Err(CallError::Gone(_))));
        assert!(matches!(counter.read::<Counter>(), Err(CallError::Gone(_))));

        let end = rt.end_watch();
        drop(rt);
        assert!(end.wait(Duration::from_secs(5)));
    }
}

#[test]
fn default_deny_blocks_clock_until_explicitly_granted() {
    let rt = Runtime::stepped(102);
    let host = Host::attach(&rt).unwrap();
    let clock = host
        .load_file(wasm_path("example_clock.wasm"))
        .name("clock")
        .start(Duration::from_secs(5))
        .unwrap();

    assert_eq!(rt.block_on(clock.ask(Time)).unwrap().unwrap(), None);

    host.grants().to("clock").by("host").clock().unwrap();
    rt.run_until_settled(10_000);
    assert!(rt.block_on(clock.ask(Time)).unwrap().unwrap().is_some());

    host.grants().revoke_from("clock").clock().unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.block_on(clock.ask(Time)).unwrap().unwrap(), None);
}

#[test]
fn missing_required_state_grant_fails_fast_with_typed_error_and_allows_retry() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    rt.add(SensorSource(21_000), ()).unwrap();
    rt.add(OffsetSource(500), ()).unwrap();

    let host = Host::attach(&rt).unwrap();

    let t0 = Instant::now();
    let err = host
        .load_file(wasm_path("example_read_state.wasm"))
        .name("reader")
        .start(Duration::from_secs(10))
        .err()
        .unwrap();
    assert!(t0.elapsed() < Duration::from_secs(3), "took {:?}", t0.elapsed());
    let msg = err.to_string();
    assert!(
        matches!(
            err,
            HostError::MissingGrants { ref module, ref missing }
                if module == "reader" && missing.iter().any(|g| g.kind == "sensor/Reading@1" && g.dir == Dir::Read)
        ),
        "expected typed MissingGrants, got {err:?}"
    );
    assert!(
        msg.contains("sensor/Reading@1") && msg.contains("allow_state"),
        "msg={msg}"
    );

    host.grants()
        .to("reader")
        .by("host")
        .from_module("sensor")
        .state::<SensorReading>()
        .unwrap();
    let reader = host
        .load_file(wasm_path("example_read_state.wasm"))
        .name("reader")
        .start(Duration::from_secs(10))
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    let summary = loop {
        if let Some(s) = reader.read::<DashboardSummary>().unwrap()
            && s.updates >= 1
        {
            break s;
        }
        assert!(Instant::now() < deadline, "summary not published");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(summary.effective_milli, 21_000);
    assert!(!summary.bonus_active);

    host.grants()
        .to("reader")
        .by("host")
        .from_module("bonus")
        .state::<BonusOffset>()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(s) = reader.read::<DashboardSummary>().unwrap()
            && s.bonus_active
        {
            assert_eq!(s.effective_milli, 21_500);
            break;
        }
        assert!(Instant::now() < deadline, "bonus update not observed");
        std::thread::sleep(Duration::from_millis(5));
    }

    host.grants()
        .revoke_from("reader")
        .from_module("bonus")
        .state::<BonusOffset>()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(s) = reader.read::<DashboardSummary>().unwrap()
            && !s.bonus_active
        {
            assert_eq!(s.effective_milli, 21_000);
            break;
        }
        assert!(Instant::now() < deadline, "bonus revoke not observed");
        std::thread::sleep(Duration::from_millis(5));
    }

    let end = rt.end_watch();
    drop(rt);
    assert!(end.wait(Duration::from_secs(5)));
}

#[test]
fn missing_required_call_grant_and_grant_builder_controls() {
    let rt = Runtime::stepped(103);
    let audits = Arc::new(AtomicUsize::new(0));
    rt.add(PricingPlugin, ()).unwrap();
    rt.add(AuditPlugin(audits.clone()), ()).unwrap();

    let host = Host::attach(&rt).unwrap();

    let err = host
        .load_file(wasm_path("example_make_call.wasm"))
        .name("checkout")
        .start(Duration::from_secs(5))
        .err()
        .unwrap();
    assert!(
        matches!(
            err,
            HostError::MissingGrants { ref missing, .. }
                if missing.iter().any(|g| g.kind == "pricing/Quote@1" && g.dir == Dir::Call)
        ),
        "got {err:?}"
    );
    assert!(err.to_string().contains("allow_call"));

    host.grants()
        .to("checkout")
        .by("host")
        .from_module("pricing")
        .rate(RateLimit::per_sec(10))
        .call::<QuoteReq>()
        .unwrap();
    let checkout = host
        .load_file(wasm_path("example_make_call.wasm"))
        .name("checkout")
        .start(Duration::from_secs(5))
        .unwrap();

    let r1 = rt
        .block_on(checkout.ask(CheckoutReq {
            sku: "mug".into(),
            units: 3,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r1.total_cents, 750);
    assert_eq!(r1.audit_status, "skipped:no-grant");
    assert_eq!(audits.load(Ordering::SeqCst), 0);

    host.grants()
        .to("checkout")
        .by("host")
        .from_module("audit")
        .call::<AuditPing>()
        .unwrap();
    rt.run_until_settled(10_000);
    let r2 = rt
        .block_on(checkout.ask(CheckoutReq {
            sku: "mug".into(),
            units: 2,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r2.total_cents, 500);
    assert_eq!(r2.audit_status, "logged");
    rt.run_until_settled(10_000);
    assert_eq!(audits.load(Ordering::SeqCst), 1);

    host.grants()
        .revoke_from("checkout")
        .from_module("audit")
        .call::<AuditPing>()
        .unwrap();
    rt.run_until_settled(10_000);
    let r3 = rt
        .block_on(checkout.ask(CheckoutReq {
            sku: "mug".into(),
            units: 1,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(r3.audit_status, "skipped:revoked");

    // Typed GrantError::NeedsExporter when omitting `.from_module(...)` for a relative kind.
    let err = host.grants().allow_call::<QuoteReq>("checkout", "host").unwrap_err();
    assert!(matches!(err, HostError::Grant(GrantError::NeedsExporter { .. })));
    assert!(err.to_string().contains(".from_module(exporter)"));
}

#[test]
fn swap_accepts_file_bytes_and_staged_and_at_reads_keyed_state() {
    for stepped in [false, true] {
        let rt = if stepped {
            Runtime::stepped(104)
        } else {
            Runtime::builder().native_workers(2).module_workers(1).build()
        };
        let host = Host::attach(&rt).unwrap();
        let m = host
            .load_file(wasm_path("test_runtime_v1.wasm"))
            .name("rt-test")
            .start(Duration::from_secs(10))
            .unwrap();

        assert_eq!(rt.block_on(m.ask(EchoReq(5))).unwrap().unwrap(), 6);
        assert_eq!(rt.block_on(m.ask(PubIncReq(7))).unwrap().unwrap(), 7);
        assert_eq!(m.read::<PubState>().unwrap().unwrap().val, 7);

        // Keyed read via `Loaded::at(&key)`.
        rt.block_on(m.ask(FamCmd::Put("a".into(), "alpha".into())))
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            m.at(&String::from("a")).read::<Item>().unwrap(),
            Some(Item("alpha".into()))
        );

        let rep = if stepped {
            let v2_bytes = std::fs::read(wasm_path("test_runtime_v2.wasm")).unwrap();
            m.swap(v2_bytes).unwrap()
        } else {
            m.swap(wasm_path("test_runtime_v2.wasm")).unwrap()
        };
        let _ = rep.gap;

        assert_eq!(rt.block_on(m.ask(EchoReq(5))).unwrap().unwrap(), 105);
        assert_eq!(m.read::<PubState>().unwrap().unwrap().val, 7);
        assert_eq!(
            m.at(&String::from("a")).read::<Item>().unwrap(),
            Some(Item("alpha".into()))
        );
        assert_eq!(rt.block_on(m.ask(PubIncReq(3))).unwrap().unwrap(), 10);

        let end = rt.end_watch();
        drop(rt);
        assert!(end.wait(Duration::from_secs(5)));
    }
}

#[test]
fn typed_binary_version_and_io_errors() {
    let rt = Runtime::stepped(107);
    let host = Host::attach(&rt).unwrap();

    assert!(matches!(
        host.load(b"hello".as_slice()).name("bad").start(Duration::from_secs(1)),
        Err(HostError::NotAModule { .. })
    ));
    let wrong_ver = [
        // Minimal core WASM v1 with required stroma2 exports and format=99 declaration.
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
    ];
    assert!(matches!(
        host.load(wrong_ver.as_slice())
            .name("bare")
            .start(Duration::from_secs(1)),
        Err(HostError::NotAModule { .. })
    ));

    // Take a real module's code and check format=99 via decl::read_v2_module_for_host_typed.
    let v1_bytes = std::fs::read(wasm_path("test_runtime_v1.wasm")).unwrap();
    let bad_decl = decl::append_custom_section(
        &v1_bytes,
        decl::DECL_SECTION_V2,
        br#"{"format":99,"module":"old","entry":"entry","version":"1.0.0"}"#,
    );
    assert!(matches!(
        host.load(bad_decl).name("old").start(Duration::from_secs(1)),
        Err(HostError::NotAModule { .. })
    ));

    assert!(matches!(
        host.load_file("/nonexistent/path/module.wasm")
            .start(Duration::from_secs(1)),
        Err(HostError::Io { .. })
    ));
}

#[test]
fn untrusted_defaults_stop_infinite_spin_and_escape_hatches_work() {
    let rt = Runtime::stepped(105);
    let host = Host::attach(&rt).unwrap();
    let m = host
        .load_file(wasm_path("test_runtime_v1.wasm"))
        .name("rt-test")
        .start(Duration::from_secs(5))
        .unwrap();
    let res = rt.block_on(m.ask(SpinReq)).unwrap();
    assert!(
        res.is_err(),
        "spinning module must fail under default untrusted fuel cap"
    );
    assert!(matches!(m.status(), ModStatus::Failed(_)), "got {:?}", m.status());

    let rt2 = Runtime::stepped(106);
    rt2.add(BonusSource(4), ()).unwrap();
    let custom_eng = engine(WtConfig::for_runtime(&rt2)).unwrap();
    let host2 = Host::builder(&rt2)
        .engine(custom_eng)
        .arrangement(Arrangement::for_runtime(&rt2))
        .policy(Arc::new(DefaultPolicy {
            safe_services: vec!["core/Now@1".into()],
        }))
        .opts(LoadOpts::untrusted(""))
        .attach()
        .unwrap();
    host2.grants().allow_state::<Bonus>("counter", "host").unwrap();
    let bytes = std::fs::read(wasm_path("example_counter.wasm")).unwrap();
    let counter = rt2
        .block_on(host2.load(bytes).name("counter").start_async(Duration::from_secs(5)))
        .unwrap()
        .unwrap();
    assert_eq!(rt2.block_on(counter.ask(Step(6))).unwrap().unwrap(), 10);

    let clock = host2
        .load_file(wasm_path("example_clock.wasm"))
        .name("clock")
        .start(Duration::from_secs(5))
        .unwrap();
    assert!(rt2.block_on(clock.ask(Time)).unwrap().unwrap().is_some());

    rt2.add(SensorSource(12_345), ()).unwrap();
    let reader = host2
        .load_file(wasm_path("example_read_state.wasm"))
        .name("reader")
        .spawn()
        .unwrap();
    rt2.run_until_settled(10_000);
    assert!(matches!(reader.status(), ModStatus::WaitingForPermission(_)));
    host2
        .grants()
        .to("reader")
        .from_module("sensor")
        .state::<SensorReading>()
        .unwrap();
    reader.wait_running(Duration::from_secs(5)).unwrap();
    assert_eq!(reader.status(), ModStatus::Running);
}

#[test]
fn host_and_loaded_do_not_keep_real_runtime_open() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let host = Host::attach(&rt).unwrap();
    let counter = host
        .load_file(wasm_path("example_counter.wasm"))
        .name("counter")
        .start(Duration::from_secs(10))
        .unwrap();
    assert_eq!(rt.block_on(counter.ask(Step(5))).unwrap().unwrap(), 5);
    assert_eq!(rt.outside_handles(), 1);

    let end = rt.end_watch();
    drop(rt);
    assert!(end.wait(Duration::from_secs(5)), "runtime did not shut down: {end:?}");
    assert_eq!(counter.name(), "counter");
    drop(counter);
    drop(host);
}
