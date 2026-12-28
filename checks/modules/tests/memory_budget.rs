//! Per-module memory budgets, strict caps, delta accounting, published memory facts,
//! non-pinning snapshots, hostile allocation bounds, empirical host-memory calibration,
//! writable family-open pruning, and per-source diagnostic log isolation.
use funga_stroma::{CallError, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To};
use funga_stroma_host::core_plugins::{CorePlugins, ModuleFactsReq, SupervisionCmd};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use module_tests::steps::{load_opts, step_until_status, wait_real_status};
use module_tests::wasm;
#[cfg(target_os = "linux")]
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use test_contract::ContractCmd;
use test_data_types::MemCmd;
use test_ops_types::{HostileAttackCmd, HostileSinkMsg, MemBombCmd};
#[cfg(target_os = "linux")]
use test_ops_types::{HostileBigEv, MemBombReport};

const MODULE_START_DEADLINE: Duration = Duration::from_secs(15);

#[cfg(target_os = "linux")]
static RSS_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

#[cfg(target_os = "linux")]
fn run_isolated_rss_test(test_name: &str) -> bool {
    if std::env::var_os("STROMA_ISOLATED_RSS_SUBPROC").is_some() {
        return false;
    }
    let _rss_guard = RSS_TEST_LOCK.lock();
    let exe = std::env::current_exe().expect("current_exe");
    let out = std::process::Command::new(exe)
        .env("STROMA_ISOLATED_RSS_SUBPROC", "1")
        .arg("--exact")
        .arg(test_name)
        .arg("--test-threads=1")
        .arg("--nocapture")
        .output()
        .expect("spawn isolated RSS test subprocess");
    assert!(
        out.status.success(),
        "isolated RSS subprocess `{test_name}` failed ({}):\nstdout:\n{}\nstderr:\n{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    true
}

#[cfg(target_os = "linux")]
fn rss_mib() -> f64 {
    let Ok(s) = std::fs::read_to_string("/proc/self/statm") else {
        return 0.0;
    };
    let pages: f64 = s.split_whitespace().nth(1).and_then(|v| v.parse().ok()).unwrap_or(0.0);
    pages * 4096.0 / 1_048_576.0
}

fn parse_kv_u32(s: &str, key: &str) -> u32 {
    for part in s.split(',') {
        if let Some(rest) = part.strip_prefix(&format!("{key}:")) {
            return rest.parse().unwrap_or(0);
        }
    }
    0
}

#[test]
fn family_put_enforces_strict_memory_cap_delta_accounting_and_unload_release() {
    #[cfg(target_os = "linux")]
    let _rss_guard = RSS_TEST_LOCK.lock();
    let rt = Runtime::stepped(1122);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let hostile_wasm = wasm("test-hostile");

    struct MemCli(String);
    impl Plugin for MemCli {
        type Face = To<MemBombCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<MemBombCmd>(&self.0, ()))
        }
    }

    const CAP: i64 = 8 << 20;
    const CHUNK: u32 = 64 * 1024;

    // Part A: 32 MiB flood (500 * 64 KiB) under a strict 8 MiB per-module cap.
    let budget_before_a = host.budget().used();
    let refusals_before_a = host.budget().refusals();
    let loaded_a = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("hostile-mem-a".into()),
                soft: Some(CAP as u64),
                strict: Some(true),
                ..Default::default()
            },
        )
        .expect("load hostile-mem-a");
    assert_eq!(
        step_until_status(&rt, &loaded_a.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_ca, cmd_a) = rt.add(MemCli("hostile-mem-a".into()), "ca").expect("MemCli a");

    let rep_flood = rt
        .block_on(cmd_a.ask(MemBombCmd::FillInOneTxn {
            start: 0,
            count: 500,
            size: CHUNK,
        }))
        .expect("flood reply")
        .expect("flood call ok")
        .expect("flood report ok");

    assert!(
        rep_flood.oom > 350,
        "32 MiB flood under strict 8 MiB cap should refuse >350 puts with OutOfMemory, got {rep_flood:?}"
    );
    assert!(
        rep_flood.ok > 0 && rep_flood.ok < 130,
        "some puts fit under 8 MiB cap, never >128 x 64 KiB: {rep_flood:?}"
    );
    assert!(
        host.budget().refusals() > refusals_before_a,
        "host.budget().refusals() should increment on family put OOM"
    );
    let total_after_flood = loaded_a.m.account().total();
    assert!(
        total_after_flood <= CAP,
        "module total memory ({total_after_flood}) must stay within {CAP} cap"
    );
    assert!(
        loaded_a.m.account().host() >= i64::from(rep_flood.ok) * i64::from(CHUNK),
        "host-charged bytes ({}) should reflect all {} accepted 64 KiB entries",
        loaded_a.m.account().host(),
        rep_flood.ok
    );

    host.unload_nowait(&loaded_a.m);
    assert_eq!(
        step_until_status(&rt, &loaded_a.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    assert_eq!(loaded_a.m.account().host(), 0, "unload must release all host bytes");
    assert_eq!(loaded_a.m.account().guest(), 0, "unload must release all guest bytes");
    assert_eq!(
        host.budget().used(),
        budget_before_a,
        "global budget.used must return to pre-load baseline after unload"
    );
    rt.remove(h_ca);

    // Part B: exact delta on overwrite/shrink, release on remove, abort, and unload.
    let budget_before_b = host.budget().used();
    let loaded_b = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("hostile-mem-b".into()),
                soft: Some(CAP as u64),
                strict: Some(true),
                ..Default::default()
            },
        )
        .expect("load hostile-mem-b");
    assert_eq!(
        step_until_status(&rt, &loaded_b.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );
    let (h_cb, cmd_b) = rt.add(MemCli("hostile-mem-b".into()), "cb").expect("MemCli b");

    let _ = rt
        .block_on(cmd_b.ask(MemBombCmd::RemoveRange { start: 999, count: 1 }))
        .unwrap()
        .unwrap()
        .unwrap();
    let h0 = loaded_b.m.account().host();

    for k in 0..10u32 {
        let r = rt
            .block_on(cmd_b.ask(MemBombCmd::PutOne { key: k, size: CHUNK }))
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r.ok, 1);
    }
    let h_after_10x64k = loaded_b.m.account().host();
    let delta_64k = h_after_10x64k - h0;
    assert!(
        delta_64k >= 10 * i64::from(CHUNK) && delta_64k < 10 * i64::from(CHUNK) + 32 * 1024,
        "10 * 64 KiB puts should charge ~640 KiB plus slot overhead, got delta={delta_64k}"
    );

    for k in 0..10u32 {
        let r = rt
            .block_on(cmd_b.ask(MemBombCmd::PutOne {
                key: k,
                size: CHUNK * 2,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r.ok, 1);
    }
    let h_after_10x128k = loaded_b.m.account().host();
    assert_eq!(
        h_after_10x128k - h_after_10x64k,
        10 * i64::from(CHUNK),
        "overwrite 64 KiB -> 128 KiB should charge exact delta +640 KiB"
    );

    for k in 0..10u32 {
        let r = rt
            .block_on(cmd_b.ask(MemBombCmd::PutOne { key: k, size: 4096 }))
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r.ok, 1);
    }
    let h_after_10x4k = loaded_b.m.account().host();
    assert_eq!(
        h_after_10x128k - h_after_10x4k,
        10 * (i64::from(CHUNK * 2) - 4096),
        "overwrite shrink 128 KiB -> 4 KiB should release exact byte delta"
    );

    let rem = rt
        .block_on(cmd_b.ask(MemBombCmd::RemoveRange { start: 0, count: 10 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rem.ok, 10);
    assert_eq!(
        loaded_b.m.account().host(),
        h0,
        "removing all 10 keys should release all charged bytes back to baseline {h0}"
    );

    let abort_res = rt
        .block_on(cmd_b.ask(MemBombCmd::AbortAfterFill {
            start: 100,
            count: 50,
            size: CHUNK,
        }))
        .expect("abort reply");
    assert!(abort_res.is_err(), "AbortAfterFill should return Err and roll back");
    assert_eq!(
        loaded_b.m.account().host(),
        h0,
        "aborted transaction should release all staged family bytes back to {h0}"
    );

    for k in 200..220u32 {
        let r = rt
            .block_on(cmd_b.ask(MemBombCmd::PutOne { key: k, size: CHUNK }))
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r.ok, 1);
    }
    assert!(loaded_b.m.account().host() >= h0 + 20 * i64::from(CHUNK));
    host.unload_nowait(&loaded_b.m);
    assert_eq!(
        step_until_status(&rt, &loaded_b.m, |s| matches!(s, ModStatus::Unloaded)),
        ModStatus::Unloaded
    );
    assert_eq!(loaded_b.m.account().host(), 0);
    assert_eq!(loaded_b.m.account().guest(), 0);
    assert_eq!(host.budget().used(), budget_before_b);

    rt.remove(h_cb);
    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn per_module_memory_in_use_is_published_with_module_facts() {
    let rt = Runtime::stepped(5013);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let loader = core.loader.as_ref().expect("loader");
    let sup = core.supervision.as_ref().expect("supervision");
    let host = loader.host.clone();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let data_wasm = wasm("test-data-path");

    let loaded = host
        .load(&data_wasm, &eng, &arr, load_opts("mem-facts"))
        .expect("load mem-facts");
    assert_eq!(
        step_until_status(&rt, &loaded.m, |s| matches!(s, ModStatus::Running)),
        ModStatus::Running
    );

    struct MemCli;
    impl Plugin for MemCli {
        type Face = To<MemCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<MemCmd>, SetupError> {
            Ok(s.import_message_from::<MemCmd>("mem-facts", ()))
        }
    }
    let (h_cli, cli) = rt.add(MemCli, "m-cli").expect("MemCli");

    let f0 = host.module_facts(&loaded.m);
    let h0 = loaded.m.health();
    assert_eq!(
        f0.memory_bytes,
        f0.guest_bytes.saturating_add(f0.host_bytes.max(0) as u64)
    );
    assert_eq!(h0.memory_bytes, f0.memory_bytes);
    assert!(f0.guest_bytes > 0, "live module should report non-zero guest_bytes");

    let held = rt
        .block_on(cli.ask(MemCmd::AllocBytes(2 * 1024 * 1024)))
        .unwrap()
        .unwrap();
    assert!(held >= 2 * 1024 * 1024);

    let f1 = host.module_facts(&loaded.m);
    assert!(
        f1.guest_bytes >= f0.guest_bytes + 2 * 1024 * 1024,
        "guest_bytes should reflect >= 2 MiB growth: before={} after={}",
        f0.guest_bytes,
        f1.guest_bytes
    );
    assert_eq!(
        f1.memory_bytes,
        f1.guest_bytes.saturating_add(f1.host_bytes.max(0) as u64)
    );
    assert_eq!(loaded.m.health().memory_bytes, f1.memory_bytes);

    let req_facts = rt
        .block_on(loader.facts.ask(ModuleFactsReq("mem-facts".into())))
        .unwrap()
        .unwrap()
        .expect("ModuleFactsReq for live module should return Some");
    assert_eq!(req_facts.name, "mem-facts");
    assert_eq!(req_facts.memory_bytes, f1.memory_bytes);

    let _ = rt.block_on(sup.cmd.ask(SupervisionCmd::Tick)).unwrap().unwrap();
    let _ = rt.run_until_settled(2_000);
    let pub_facts = sup.facts.get().unwrap().expect("ModuleFactsState");
    let entry = pub_facts.modules.get("mem-facts").expect("mem-facts in ModuleFacts");
    assert_eq!(entry.memory_bytes, f1.memory_bytes);
    assert_eq!(entry.guest_bytes, f1.guest_bytes);
    assert_eq!(entry.host_bytes, f1.host_bytes);

    host.unload_nowait(&loaded.m);
    let _ = rt.run_until_settled(2_000);
    let req_after = rt
        .block_on(loader.facts.ask(ModuleFactsReq("mem-facts".into())))
        .unwrap()
        .unwrap();
    assert!(req_after.is_none());
    assert_eq!(loaded.m.account().total(), 0);
    rt.remove(h_cli);
    rt.remove(h_core);
    rt.shutdown();
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mem-snap/Big@1", key = ())]
struct BigState {
    generation: u64,
    data: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "mem-snap/Bump@1", key = (), reply = u64)]
struct BigBump(u64);

#[derive(Clone, Copy)]
struct BigStateFace {
    bump: To<BigBump>,
    big: Read<BigState>,
}

struct BigStatePlugin;
impl Plugin for BigStatePlugin {
    type Face = BigStateFace;
    fn build(self, _k: Key, s: &mut Setup) -> Result<BigStateFace, SetupError> {
        let st = s.state_with((), BigState::default());
        let bump = s.message::<BigBump>(());
        s.group(st)
            .on(bump, |m: In<BigBump>, b: &mut BigState| -> Reply<u64> {
                b.generation = m.0;
                b.data = String::from_utf8(vec![b'a' + (m.0 % 26) as u8; 64 * 1024]).unwrap();
                Reply(m.0)
            })
            .finish();
        Ok(BigStateFace {
            bump,
            big: st.read_only(),
        })
    }
}

struct ContractCli;
impl Plugin for ContractCli {
    type Face = To<ContractCmd>;
    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(s.import_message::<ContractCmd>(()))
    }
}

#[test]
fn no_reader_holds_past_versions_open() {
    #[cfg(target_os = "linux")]
    if run_isolated_rss_test("no_reader_holds_past_versions_open") {
        return;
    }
    let rt = Runtime::builder().native_workers(4).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let (h_big, big) = rt.add(BigStatePlugin, ()).expect("BigStatePlugin");
    let bump = |from: u64, n: u64| {
        for i in from..from + n {
            let r = rt.block_on(big.bump.ask(BigBump(i))).unwrap().unwrap();
            assert_eq!(r, i);
        }
    };

    const N: u64 = 2_000;
    bump(0, 300);
    #[cfg(target_os = "linux")]
    let control_mib = {
        let r0 = rss_mib();
        bump(1_000, N);
        rss_mib() - r0
    };
    #[cfg(not(target_os = "linux"))]
    bump(1_000, N);

    // 1. Spinning module under a strict 8 MiB cap does not retain past versions of unrelated state.
    let ctl_wasm = wasm("test-contract");
    let loaded = host
        .load(
            &ctl_wasm,
            &eng,
            &arr,
            LoadOpts {
                strict: Some(true),
                soft: Some(8 << 20),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load spinner");
    assert_eq!(
        wait_real_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let (h_cli, ctl_to) = rt.add(ContractCli, ()).expect("ContractCli");
    ctl_to.try_send(ContractCmd::SpinForever).expect("send spin");
    let dl = Instant::now() + Duration::from_secs(5);
    while loaded.m.health().in_call_since_ns == 0 {
        assert!(Instant::now() < dl, "spinner never entered module call");
        std::thread::sleep(Duration::from_millis(2));
    }

    #[cfg(target_os = "linux")]
    let spinner_mib = {
        let r1 = rss_mib();
        bump(10_000, N);
        rss_mib() - r1
    };
    #[cfg(not(target_os = "linux"))]
    bump(10_000, N);

    let _ = host.unload(&loaded.m, Duration::from_secs(5)).expect("unload spinner");
    rt.remove(h_cli);

    // 2. Open RuntimeSnapshot held across 2,000 updates holds only its captured value.
    assert_eq!(rt.snapshot_held_bytes(), 0);
    let snap = rt.snapshot().state(big.big).capture();
    let captured_gen = snap.get(big.big).expect("captured value").generation;
    assert_eq!(captured_gen, 11_999);
    assert!(
        snap.held_bytes() >= 65_536 && snap.entry_count() == 1,
        "snapshot should account for the single 64 KiB value it holds: bytes={}, count={}",
        snap.held_bytes(),
        snap.entry_count()
    );
    assert_eq!(rt.snapshot_held_bytes(), snap.held_bytes() as u64);

    #[cfg(target_os = "linux")]
    let snap_mib = {
        let r2 = rss_mib();
        bump(20_000, N);
        rss_mib() - r2
    };
    #[cfg(not(target_os = "linux"))]
    bump(20_000, N);

    assert_eq!(snap.get(big.big).expect("still captured").generation, 11_999);
    drop(snap);
    assert_eq!(
        rt.snapshot_held_bytes(),
        0,
        "dropping RuntimeSnapshot must release snapshot_held_bytes back to 0"
    );

    #[cfg(target_os = "linux")]
    {
        assert!(
            spinner_mib < 40.0,
            "spinning module retained past versions: RSS +{spinner_mib:.1} MiB (control {control_mib:.1} MiB)"
        );
        assert!(
            snap_mib < 40.0,
            "open RuntimeSnapshot retained past versions: RSS +{snap_mib:.1} MiB (control {control_mib:.1} MiB)"
        );
    }

    // 3. Two pull reads inside one async handler separated by an ask observe distinct commits.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "mem-snap/TwoPulls@1", key = (), reply = (u64, u64))]
    struct TwoPulls;
    struct TwoPullsPlugin {
        big: Read<BigState>,
        bump: To<BigBump>,
    }
    impl Plugin for TwoPullsPlugin {
        type Face = To<TwoPulls>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<TwoPulls>, SetupError> {
            let cmd = s.message::<TwoPulls>(());
            s.actor(
                |_m: In<TwoPulls>, rd: Read<BigState>, bump: To<BigBump>| async move {
                    let g1 = rd.get()?.map(|b| b.generation).unwrap_or(0);
                    let _ = bump.ask(BigBump(g1 + 77)).await?;
                    let g2 = rd.get()?.map(|b| b.generation).unwrap_or(0);
                    Ok::<_, CallError>(Reply((g1, g2)))
                },
                (cmd, self.big, self.bump),
            );
            Ok(cmd)
        }
    }
    let (h_tp, tp) = rt
        .add(
            TwoPullsPlugin {
                big: big.big,
                bump: big.bump,
            },
            (),
        )
        .expect("TwoPullsPlugin");
    let (g1, g2) = rt.block_on(tp.ask(TwoPulls)).unwrap().unwrap();
    assert_eq!(
        g2,
        g1 + 77,
        "second pull read inside a handler sees the newly committed value"
    );

    rt.remove(h_tp);
    rt.remove(h_big);
    rt.remove(h_core);
    rt.shutdown();
}

#[cfg(target_os = "linux")]
#[test]
fn hostile_lookups_empty_puts_big_names_emits_and_placeholders_stay_bounded() {
    if run_isolated_rss_test("hostile_lookups_empty_puts_big_names_emits_and_placeholders_stay_bounded") {
        return;
    }
    let rt = Runtime::builder().native_workers(4).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let hostile_wasm = wasm("test-hostile");

    struct HostileDualCli(String);
    struct HostileDualFace {
        attack: To<HostileAttackCmd>,
        mem: To<MemBombCmd>,
    }
    impl Plugin for HostileDualCli {
        type Face = HostileDualFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<HostileDualFace, SetupError> {
            Ok(HostileDualFace {
                attack: s.import_message_from::<HostileAttackCmd>(&self.0, ()),
                mem: s.import_message_from::<MemBombCmd>(&self.0, ()),
            })
        }
    }

    const CAP: u64 = 8 << 20;

    // 1. Unknown-kind family_keys and family_open floods allocate zero families and keep RSS flat.
    let m_fk = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("flood-fk".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load flood-fk");
    assert_eq!(
        wait_real_status(&m_fk.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let (h_c1, c1) = rt.add(HostileDualCli("flood-fk".into()), "c1").expect("c1");

    let fam_before = rt.live_family_count();
    let r0 = rss_mib();
    for b in 0..20u32 {
        let rep = rt
            .block_on(c1.attack.ask(HostileAttackCmd::FamilyKeysFlood {
                start: b * 10_000,
                count: 10_000,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(rep.contains("keys:0"), "unexpected keys: {rep}");
    }
    let open_rep = rt
        .block_on(c1.attack.ask(HostileAttackCmd::FamilyOpenFlood {
            start: 0,
            count: 10_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_kv_u32(&open_rep, "ok"),
        0,
        "ungranted family_open must be refused: {open_rep}"
    );
    assert_eq!(parse_kv_u32(&open_rep, "denied"), 10_000);
    let fk_rss = rss_mib() - r0;
    let fam_after = rt.live_family_count();
    assert_eq!(
        fam_after, fam_before,
        "unknown-kind lookups must allocate zero families"
    );
    assert!(fk_rss < 16.0, "RSS grew +{fk_rss:.1} MiB on unknown-kind flood");

    // decode_fail with a bogus handle must be ignored.
    let df0 = rt.total_decode_failures();
    let _ = rt
        .block_on(c1.attack.ask(HostileAttackCmd::BogusDecodeFail {
            raw: 0xDEAD_BEEF,
            count: 1_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        rt.total_decode_failures(),
        df0,
        "bogus decode_fail handle polluted counters"
    );

    let _ = host.unload(&m_fk.m, Duration::from_secs(5));
    rt.remove(h_c1);

    // 2. Empty-value family put burst under a strict 8 MiB cap hits OOM with bounded RSS.
    let m_fp = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("flood-fp".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load flood-fp");
    assert_eq!(
        wait_real_status(&m_fp.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let (h_c2, c2) = rt.add(HostileDualCli("flood-fp".into()), "c2").expect("c2");

    let r0 = rss_mib();
    let mut ok_total = 0u32;
    let mut oom_total = 0u32;
    for b in 0..20u32 {
        let rep: MemBombReport = rt
            .block_on(c2.mem.ask(MemBombCmd::FillInOneTxn {
                start: b * 2_000,
                count: 2_000,
                size: 0,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        ok_total += rep.ok;
        oom_total += rep.oom;
        if rep.oom > 0 {
            break;
        }
    }
    let fp_rss = rss_mib() - r0;
    let fp_acct = m_fp.m.account().total();
    assert!(
        oom_total > 0,
        "empty-value family put burst must hit OOM under 8 MiB cap"
    );
    assert!(ok_total < 4_500, "accepted too many empty entries: {ok_total}");
    assert!(fp_acct <= CAP as i64);
    assert!(fp_rss < 20.0, "RSS grew +{fp_rss:.1} MiB on empty-value family flood");
    let _ = host.unload(&m_fp.m, Duration::from_secs(5));
    assert_eq!(m_fp.m.account().host(), 0);
    rt.remove(h_c2);

    // 3. Spawn actor name bytes are charged against the module budget.
    let m_sp = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("big-spawn".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load big-spawn");
    assert_eq!(
        wait_real_status(&m_sp.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let (h_c3, c3) = rt.add(HostileDualCli("big-spawn".into()), "c3").expect("c3");
    let sp_rep = rt
        .block_on(c3.attack.ask(HostileAttackCmd::SpawnBigNames {
            count: 32,
            name_len: 500_000,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    let sp_ok = parse_kv_u32(&sp_rep, "ok");
    let sp_oom = parse_kv_u32(&sp_rep, "oom");
    assert!(
        sp_oom > 0 && sp_ok < 10,
        "500 KiB actor names should hit OOM under 8 MiB cap: {sp_rep}"
    );
    assert!(m_sp.m.account().total() <= CAP as i64);
    let _ = host.unload(&m_sp.m, Duration::from_secs(5));
    assert_eq!(m_sp.m.account().host(), 0);
    rt.remove(h_c3);

    // 4. Non-transactional emit payloads are charged while buffered and released on drain.
    let m_ev = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("emit-buf".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load emit-buf");
    assert_eq!(
        wait_real_status(&m_ev.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let ev_gate = Arc::new(AtomicBool::new(false));
    let ev_count = Arc::new(AtomicU64::new(0));
    struct SlowEvSub {
        gate: Arc<AtomicBool>,
        cnt: Arc<AtomicU64>,
    }
    impl Plugin for SlowEvSub {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let ev = s.import_event_from::<HostileBigEv>("emit-buf", ());
            let gate = self.gate;
            let cnt = self.cnt;
            s.actor(
                move |_e: In<HostileBigEv>| {
                    while !gate.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    cnt.fetch_add(1, Ordering::Relaxed);
                },
                ev,
            );
            Ok(())
        }
    }
    let (h_evsub, ()) = rt
        .add(
            SlowEvSub {
                gate: ev_gate.clone(),
                cnt: ev_count.clone(),
            },
            (),
        )
        .expect("SlowEvSub");
    let (h_c4, c4) = rt.add(HostileDualCli("emit-buf".into()), "c4").expect("c4");
    let h_ev_before = m_ev.m.account().host();
    let _ = rt
        .block_on(c4.attack.ask(HostileAttackCmd::EmitFloodNonTxn {
            count: 120,
            payload_len: 131_072,
        }))
        .unwrap()
        .unwrap()
        .unwrap();
    let charge_dl = Instant::now() + Duration::from_secs(5);
    while m_ev.m.account().host() <= h_ev_before + (1 << 20) {
        assert!(
            Instant::now() < charge_dl,
            "buffered emit payloads were not charged within 5s: before={h_ev_before}, during={}",
            m_ev.m.account().host()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        m_ev.m.account().total() <= CAP as i64,
        "emit flood should stay <= 8 MiB cap: total={}",
        m_ev.m.account().total()
    );
    ev_gate.store(true, Ordering::Release);
    let drain_dl = Instant::now() + Duration::from_secs(5);
    while m_ev.m.account().host() > h_ev_before {
        assert!(
            Instant::now() < drain_dl,
            "event payload charge did not release after drain: {} (baseline {})",
            m_ev.m.account().host(),
            h_ev_before
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = host.unload(&m_ev.m, Duration::from_secs(5));
    rt.remove(h_c4);
    rt.remove(h_evsub);
    assert_eq!(m_ev.m.account().host(), 0);

    // 5. Placeholder slot charges persist across handle drop and restart, then release on unload.
    host.grants().grant("ph-hold", "ext-ph/S@1", Dir::Read, None, "test");
    let m_ph = host
        .load(
            &hostile_wasm,
            &eng,
            &arr,
            LoadOpts {
                name: Some("ph-hold".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load ph-hold");
    assert_eq!(
        wait_real_status(&m_ph.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let (h_c5, c5) = rt.add(HostileDualCli("ph-hold".into()), "c5").expect("c5");
    let ph_h0 = m_ph.m.account().host();
    let ph_rep = rt
        .block_on(
            c5.attack
                .ask(HostileAttackCmd::PlaceholderOpenAndDrop { start: 0, count: 2_000 }),
        )
        .unwrap()
        .unwrap()
        .unwrap();
    let ph_ok = parse_kv_u32(&ph_rep, "ok");
    let ph_h1 = m_ph.m.account().host();
    assert!(
        ph_ok > 0 && ph_h1 >= ph_h0 + i64::from(ph_ok) * funga_stroma_core::account::cost::SLOT,
        "placeholder slot charge should remain after drop_handle: ok={ph_ok}, host {ph_h0}->{ph_h1}"
    );
    host.restart(&m_ph.m, "restart-check");
    assert_eq!(
        wait_real_status(&m_ph.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
        ModStatus::Running
    );
    let ph_h_after_restart = m_ph.m.account().host();
    assert!(
        ph_h_after_restart >= i64::from(ph_ok) * funga_stroma_core::account::cost::SLOT,
        "persistent slot charges dropped across restart: after_restart={ph_h_after_restart}"
    );
    let _ = host.unload(&m_ph.m, Duration::from_secs(5));
    assert_eq!(
        m_ph.m.account().host(),
        0,
        "unload must release all persistent slot charges"
    );
    rt.remove(h_c5);

    rt.remove(h_core);
    rt.shutdown();
}

#[cfg(target_os = "linux")]
#[test]
fn empirical_host_memory_calibration_matches_charged_bytes() {
    if run_isolated_rss_test("empirical_host_memory_calibration_matches_charged_bytes") {
        return;
    }
    let rt = Runtime::builder().native_workers(2).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let hostile_wasm = wasm("test-hostile");

    struct CalCli(String);
    struct CalFace {
        attack: To<HostileAttackCmd>,
        mem: To<MemBombCmd>,
    }
    impl Plugin for CalCli {
        type Face = CalFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<CalFace, SetupError> {
            Ok(CalFace {
                attack: s.import_message_from::<HostileAttackCmd>(&self.0, ()),
                mem: s.import_message_from::<MemBombCmd>(&self.0, ()),
            })
        }
    }

    let load_cal = |name: &str| {
        let l = host
            .load(
                &hostile_wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some(name.to_string()),
                    strict: Some(true),
                    soft: Some(32 << 20),
                    allow_raw_probe: true,
                    ..Default::default()
                },
            )
            .expect("load cal");
        assert_eq!(
            wait_real_status(&l.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(5)),
            ModStatus::Running
        );
        l
    };

    // 1. Empty-value family puts (4,000 entries)
    {
        let l = load_cal("cal-fam-empty");
        let (hc, c) = rt.add(CalCli("cal-fam-empty".into()), "cal1").expect("cal1");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let rep = rt
            .block_on(c.mem.ask(MemBombCmd::FillInOneTxn {
                start: 0,
                count: 4_000,
                size: 0,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let host_per = (h1 - h0) as f64 / f64::from(rep.ok.max(1));
        let total_per = (t1 - t0) as f64 / f64::from(rep.ok.max(1));
        let real_per = ((r1 - r0).max(0.0) * 1_048_576.0) / f64::from(rep.ok.max(1));
        let ratio = real_per / total_per.max(1.0);
        assert_eq!(rep.ok, 4_000);
        assert!(
            host_per >= 1900.0,
            "empty family put should charge >= 1900 B/entry, got {host_per:.0}"
        );
        assert!(ratio <= 2.5, "empty family put undercharged: real/total = {ratio:.2}x");
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0);
        rt.remove(hc);
    }

    // 2. 64 KiB family puts (120 entries)
    {
        let l = load_cal("cal-fam-64k");
        let (hc, c) = rt.add(CalCli("cal-fam-64k".into()), "cal2").expect("cal2");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let rep = rt
            .block_on(c.mem.ask(MemBombCmd::FillInOneTxn {
                start: 0,
                count: 120,
                size: 65_536,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let host_per = (h1 - h0) as f64 / f64::from(rep.ok.max(1));
        let total_per = (t1 - t0) as f64 / f64::from(rep.ok.max(1));
        let real_per = ((r1 - r0).max(0.0) * 1_048_576.0) / f64::from(rep.ok.max(1));
        let ratio = real_per / total_per.max(1.0);
        assert_eq!(rep.ok, 120);
        assert!(host_per >= 65_536.0);
        assert!(ratio <= 2.5, "64k family put undercharged: real/total = {ratio:.2}x");
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0);
        rt.remove(hc);
    }

    // 3. State publish (4 MiB payload)
    {
        let l = load_cal("cal-pub-4m");
        let (hc, c) = rt.add(CalCli("cal-pub-4m".into()), "cal3").expect("cal3");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let _ = rt
            .block_on(c.attack.ask(HostileAttackCmd::PublishCalState {
                size: 4 << 20,
                fill: 0x33,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let host_ch = (h1 - h0) as f64;
        let total_ch = (t1 - t0) as f64;
        let real = (r1 - r0).max(0.0) * 1_048_576.0;
        let ratio = real / total_ch.max(1.0);
        assert!(host_ch >= (4 << 20) as f64);
        assert!(ratio <= 2.5, "state publish undercharged: real/total = {ratio:.2}x");
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0);
        rt.remove(hc);
    }

    // 4. Handles (15,000 handles)
    {
        let l = load_cal("cal-handles");
        let (hc, c) = rt.add(CalCli("cal-handles".into()), "cal4").expect("cal4");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let res = rt
            .block_on(c.attack.ask(HostileAttackCmd::AllocHandles {
                start: 0,
                count: 15_000,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let n = parse_kv_u32(&res, "ok");
        let host_per = (h1 - h0) as f64 / f64::from(n.max(1));
        let total_per = (t1 - t0) as f64 / f64::from(n.max(1));
        let real_per = ((r1 - r0).max(0.0) * 1_048_576.0) / f64::from(n.max(1));
        let ratio = real_per / total_per.max(1.0);
        assert_eq!(n, 15_000);
        assert!(host_per >= 192.0);
        assert!(ratio <= 2.5, "handles undercharged: real/total = {ratio:.2}x");
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0);
        rt.remove(hc);
    }

    // 5. Timers (4,000 sleeping timers)
    {
        let l = load_cal("cal-timers");
        let (hc, c) = rt.add(CalCli("cal-timers".into()), "cal5").expect("cal5");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let _ = rt
            .block_on(c.attack.ask(HostileAttackCmd::StartTimers {
                count: 4_000,
                ms: 60_000,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let dl = Instant::now() + Duration::from_secs(5);
        while l.m.account().host() < h0 + 4_000 * 256 {
            assert!(
                Instant::now() < dl,
                "timers did not reach expected host charge within 5s: host delta={}",
                l.m.account().host() - h0
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let host_per = (h1 - h0) as f64 / 4_000.0;
        let total_per = (t1 - t0) as f64 / 4_000.0;
        let real_per = ((r1 - r0).max(0.0) * 1_048_576.0) / 4_000.0;
        let ratio = real_per / total_per.max(1.0);
        assert!(
            host_per >= 256.0,
            "timers should charge >= 256 B/timer, got {host_per:.0}"
        );
        assert!(ratio <= 2.5, "timers undercharged: real/total = {ratio:.2}x");
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0);
        rt.remove(hc);
    }

    // 6. Writable family_open empty owned families (4,000 distinct namespaces)
    {
        let f_before = rt.live_family_count();
        let l = load_cal("cal-fam-open");
        let (hc, c) = rt.add(CalCli("cal-fam-open".into()), "cal6").expect("cal6");
        let h0 = l.m.account().host();
        let t0 = l.m.account().total();
        let r0 = rss_mib();
        let res = rt
            .block_on(c.attack.ask(HostileAttackCmd::WritableFamilyOpenFlood {
                start: 0,
                count: 4_000,
                pad_len: 16,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        let r1 = rss_mib();
        let h1 = l.m.account().host();
        let t1 = l.m.account().total();
        let n = parse_kv_u32(&res, "ok");
        let host_per = (h1 - h0) as f64 / f64::from(n.max(1));
        let total_per = (t1 - t0) as f64 / f64::from(n.max(1));
        let real_per = ((r1 - r0).max(0.0) * 1_048_576.0) / f64::from(n.max(1));
        let ratio = real_per / total_per.max(1.0);
        assert_eq!(n, 4_000);
        assert!(
            host_per >= 1000.0,
            "empty writable family_open should charge >= 1000 B/family, got {host_per:.0}"
        );
        assert!(
            ratio <= 1.5,
            "empty writable family_open undercharged: real/total = {ratio:.2}x"
        );
        let _ = host.unload(&l.m, Duration::from_secs(5));
        assert_eq!(l.m.account().host(), 0, "unload must release owned_families charges");
        rt.remove(hc);
        assert_eq!(
            rt.live_family_count(),
            f_before,
            "unload must prune all claimed-but-empty owned families back to {f_before}"
        );
    }

    rt.remove(h_core);
    rt.shutdown();
}

#[test]
fn writable_family_open_budget_prunes_on_unload_and_per_source_log_isolates_modules() {
    #[cfg(target_os = "linux")]
    if run_isolated_rss_test("writable_family_open_budget_prunes_on_unload_and_per_source_log_isolates_modules") {
        return;
    }
    let rt = Runtime::builder().native_workers(4).module_workers(2).build();
    let (h_core, core) = rt
        .add(CorePlugins::default().without_supervision(), ())
        .expect("CorePlugins");
    let host = core.loader.as_ref().expect("loader").host.clone();
    let eng = wt_engine(WtConfig::default()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    let hostile_wasm = wasm("test-hostile");
    let staged = StagedModule::compile(&hostile_wasm, &eng).expect("compile hostile");

    struct AttackCli(String);
    impl Plugin for AttackCli {
        type Face = To<HostileAttackCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message_from::<HostileAttackCmd>(&self.0, ()))
        }
    }

    // Part A: writable family_open flood under strict 8 MiB cap + restart persistence + unload prune.
    const CAP: u64 = 8 << 20;
    let f_before = rt.live_family_count();
    let m_fam = host
        .load_staged(
            &staged,
            &arr,
            LoadOpts {
                name: Some("open-fam-cap".into()),
                strict: Some(true),
                soft: Some(CAP),
                allow_raw_probe: true,
                ..Default::default()
            },
        )
        .expect("load open-fam-cap");
    assert_eq!(
        wait_real_status(&m_fam.m, |s| matches!(s, ModStatus::Running), MODULE_START_DEADLINE),
        ModStatus::Running
    );
    let (h_c1, c1) = rt.add(AttackCli("open-fam-cap".into()), "c1").expect("c1");

    #[cfg(target_os = "linux")]
    let r0 = rss_mib();
    let mut ok_total = 0u32;
    let mut oom_total = 0u32;
    for b in 0..20u32 {
        let rep = rt
            .block_on(c1.ask(HostileAttackCmd::WritableFamilyOpenFlood {
                start: b * 2_000,
                count: 2_000,
                pad_len: 32,
            }))
            .unwrap()
            .unwrap()
            .unwrap();
        ok_total += parse_kv_u32(&rep, "ok");
        let oom = parse_kv_u32(&rep, "oom");
        oom_total += oom;
        if oom > 0 {
            break;
        }
    }
    #[cfg(target_os = "linux")]
    let fam_rss = rss_mib() - r0;
    let acct_total = m_fam.m.account().total();
    let host_before_restart = m_fam.m.account().host();
    assert!(oom_total > 0, "writable family_open flood must hit strict 8 MiB cap");
    assert!(
        ok_total < 10_000,
        "empty writable family_open accepted too many: {ok_total}"
    );
    assert!(acct_total <= CAP as i64);
    #[cfg(target_os = "linux")]
    assert!(
        fam_rss < 16.0,
        "writable family_open RSS grew +{fam_rss:.1} MiB under 8 MiB cap"
    );

    host.restart(&m_fam.m, "restart-check");
    assert_eq!(
        wait_real_status(&m_fam.m, |s| matches!(s, ModStatus::Running), MODULE_START_DEADLINE),
        ModStatus::Running
    );
    assert!(
        m_fam.m.account().host() >= i64::from(ok_total) * funga_stroma_core::account::cost::FAMILY_IDX,
        "owned_families charges lost across restart: host={} (before={host_before_restart})",
        m_fam.m.account().host()
    );

    let _ = host.unload(&m_fam.m, Duration::from_secs(5));
    rt.remove(h_c1);
    assert_eq!(
        m_fam.m.account().host(),
        0,
        "unload must release owned_families charges"
    );
    assert_eq!(
        rt.live_family_count(),
        f_before,
        "claimed-but-empty owned families leaked after unload: before={f_before}, after={}",
        rt.live_family_count()
    );

    // Part B: per-source diagnostic log isolation under 140-actor flood, huge label truncation, and cleanup.
    struct SinkPlugin;
    impl Plugin for SinkPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let sink = s.message::<HostileSinkMsg>(());
            s.actor(|_m: In<HostileSinkMsg>| {}, sink);
            Ok(())
        }
    }
    let (h_sink, ()) = rt.add(SinkPlugin, ()).expect("SinkPlugin");

    host.grants()
        .grant("log-flooder", "hostile-sink/Sink@1", Dir::Call, None, "test");
    host.grants()
        .grant("log-victim", "hostile-sink/Sink@1", Dir::Call, None, "test");
    let m_fl = host
        .load_staged(&staged, &arr, load_opts("log-flooder"))
        .expect("load log-flooder");
    let m_vc = host
        .load_staged(&staged, &arr, load_opts("log-victim"))
        .expect("load log-victim");
    assert_eq!(
        wait_real_status(&m_fl.m, |s| matches!(s, ModStatus::Running), MODULE_START_DEADLINE),
        ModStatus::Running
    );
    assert_eq!(
        wait_real_status(&m_vc.m, |s| matches!(s, ModStatus::Running), MODULE_START_DEADLINE),
        ModStatus::Running
    );
    let (h_fl, fl_to) = rt.add(AttackCli("log-flooder".into()), "fl").expect("fl");
    let (h_vc, vc_to) = rt.add(AttackCli("log-victim".into()), "vc").expect("vc");

    let fl_rep = rt
        .block_on(fl_to.ask(HostileAttackCmd::MountTimerLogFlood { count: 140 }))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_kv_u32(&fl_rep, "fired"),
        140,
        "flooder should trigger all 140 refusals: {fl_rep}"
    );

    let vc_res = rt
        .block_on(vc_to.ask(HostileAttackCmd::OneShotSleepWithStagedTell { ms: 10, tag: 555 }))
        .unwrap();
    assert!(matches!(vc_res, Err(CallError::Failed(_))));

    let logs_before_unload = rt.uncommitted_timer_wait_logs();
    assert!(
        logs_before_unload.iter().any(|l| l.contains("log-victim")),
        "flooder's 140 child actors silenced victim's diagnostic log: total={}",
        logs_before_unload.len()
    );
    assert!(
        logs_before_unload.iter().all(|l| l.len() <= 512),
        "diagnostic log entry exceeded 512 B cap"
    );

    let _ = host.unload(&m_fl.m, Duration::from_secs(5));
    let logs_after_unload = rt.uncommitted_timer_wait_logs();
    assert!(
        !logs_after_unload.iter().any(|l| l.contains("log-flooder")),
        "unloaded flooder's diagnostic buckets were not cleaned up"
    );
    assert!(
        logs_after_unload.iter().any(|l| l.contains("log-victim")),
        "unloading flooder disturbed victim's diagnostic log"
    );

    // Direct huge-label truncation check (64 KiB actor label -> <= 512 B in PerSourceLog).
    {
        let sys_test = funga_stroma_core::System::new(funga_stroma_core::rt_test::test_rt(99).0);
        let huge = "X".repeat(65_536);
        let msg = sys_test.record_uncommitted_timer_wait_for(
            "mod:999",
            &huge,
            funga_stroma_core::TimerClass::OneShot,
            "1 staged send",
        );
        assert!(msg.len() <= 512, "returned message must be <= 512 B, got {}", msg.len());
        let stored = sys_test.uncommitted_timer_wait_logs();
        assert_eq!(stored.len(), 1);
        assert!(
            stored[0].len() <= 512,
            "stored entry must be <= 512 B, got {}",
            stored[0].len()
        );
        sys_test.clear_module_diagnostics(999, "huge-mod");
        assert!(sys_test.uncommitted_timer_wait_logs().is_empty());
    }

    let _ = host.unload(&m_vc.m, Duration::from_secs(5));
    rt.remove(h_vc);
    rt.remove(h_fl);
    rt.remove(h_sink);
    rt.remove(h_core);
    rt.shutdown();
}
