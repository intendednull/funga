//! Proves the `modules` chapter of `funga_stroma::guide` against the real `modules/counter`
//! WebAssembly binary and checks that the guide's code blocks stay identical to the source files.

// guide:host:start
use example_counter::{Bonus, Step};
use funga_stroma::{Key, Plugin, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine};
use std::time::Duration;

struct BonusSource;
impl Plugin for BonusSource {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), Bonus(10));
        Ok(())
    }
}

struct Caller;
impl Plugin for Caller {
    type Face = To<Step>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Step>, SetupError> {
        // `$module/Step@1` resolves to `"counter/Step@1"`.
        Ok(s.import_message_from::<Step>("counter", ()))
    }
}

fn run_counter(wasm: &[u8]) -> Result<u64, Box<dyn std::error::Error>> {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_h_core, core) = rt.add(CorePlugins::default(), ())?;
    let host = core.loader.ok_or("loader missing")?.host;

    let (_h_bonus, ()) = rt.add(BonusSource, ())?;
    host.grants().grant_kind::<Bonus>("counter", Dir::Read, None, "host")?;
    host.grants()
        .grant_kind::<Bonus>("counter", Dir::Subscribe, None, "host")?;

    let eng = engine(WtConfig::for_runtime(&rt))?;
    let loaded = host.load(
        wasm,
        &eng,
        &Arrangement::for_runtime(&rt),
        LoadOpts {
            name: Some("counter".into()),
            ..Default::default()
        },
    )?;
    host.wait_status(&loaded.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10))
        .map_err(|s| format!("module did not start: {s:?}"))?;

    let (_h_call, step) = rt.add(Caller, ())?;
    let total = rt.block_on(step.ask(Step(5)))??;
    println!("{total}");

    host.unload(&loaded.m, Duration::from_secs(5))?;
    let end = rt.end_watch();
    drop(rt);
    end.wait(Duration::from_secs(5));
    Ok(total)
}
// guide:host:end

#[test]
fn guide_host_runs_counter_module_with_bonus_granted() {
    let wasm = module_tests::wasm("counter");
    let total = run_counter(&wasm).expect("run_counter");
    assert_eq!(total, 15);
}

#[test]
fn counter_module_without_grant_and_after_revoke() {
    let wasm = module_tests::wasm("counter");

    // 1. Without the bonus grant, Step(5) adds 5.
    let rig = module_tests::Rig::new(11);
    rig.rt.add(BonusSource, ()).unwrap();
    let loaded = rig
        .host
        .load(
            &wasm,
            &engine(WtConfig::for_runtime(&rig.rt)).unwrap(),
            &Arrangement::for_runtime(&rig.rt),
            LoadOpts {
                name: Some("counter".into()),
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..30 {
        rig.settle();
        if matches!(rig.host.status(&loaded.m), ModStatus::Running) {
            break;
        }
        rig.pass(Duration::from_millis(1));
    }
    assert_eq!(rig.host.status(&loaded.m), ModStatus::Running);
    let (_h_call, step) = rig.rt.add(Caller, ()).unwrap();
    assert_eq!(rig.ask(&step, Step(5)), 5);

    // 2. With the bonus granted, Step(5) adds 15; after revoke, Step(5) adds 5, not 15.
    let rig2 = module_tests::Rig::new(12);
    rig2.rt.add(BonusSource, ()).unwrap();
    rig2.host
        .grants()
        .grant_kind::<Bonus>("counter", Dir::Read, None, "test")
        .unwrap();
    rig2.host
        .grants()
        .grant_kind::<Bonus>("counter", Dir::Subscribe, None, "test")
        .unwrap();
    let loaded2 = rig2
        .host
        .load(
            &wasm,
            &engine(WtConfig::for_runtime(&rig2.rt)).unwrap(),
            &Arrangement::for_runtime(&rig2.rt),
            LoadOpts {
                name: Some("counter".into()),
                ..Default::default()
            },
        )
        .unwrap();
    for _ in 0..30 {
        rig2.settle();
        if matches!(rig2.host.status(&loaded2.m), ModStatus::Running) {
            break;
        }
        rig2.pass(Duration::from_millis(1));
    }
    assert_eq!(rig2.host.status(&loaded2.m), ModStatus::Running);
    let (_h_call2, step2) = rig2.rt.add(Caller, ()).unwrap();
    assert_eq!(rig2.ask(&step2, Step(5)), 15);

    rig2.host.grants().revoke_kind::<Bonus>("counter", Dir::Read).unwrap();
    rig2.host
        .grants()
        .revoke_kind::<Bonus>("counter", Dir::Subscribe)
        .unwrap();
    rig2.settle();
    assert_eq!(rig2.ask(&step2, Step(5)), 20);
}

fn extract_between(text: &str, start: &str, end: &str, strip_doc_prefix: bool) -> String {
    let mut out = Vec::new();
    let mut inside = false;
    for raw in text.lines() {
        let line = if strip_doc_prefix {
            let trimmed = raw.trim_start();
            trimmed
                .strip_prefix("//! ")
                .or_else(|| trimmed.strip_prefix("//!"))
                .unwrap_or(raw)
        } else {
            raw
        };
        if line == start {
            inside = true;
            continue;
        }
        if line == end {
            assert!(inside, "saw `{end}` before `{start}`");
            return out.join("\n");
        }
        if inside {
            out.push(line);
        }
    }
    panic!("missing markers `{start}` .. `{end}`");
}

#[test]
fn guide_blocks_match_source_files() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let guide = std::fs::read_to_string(root.join("crates/funga-stroma/src/guide.rs")).unwrap();
    let module_src = std::fs::read_to_string(root.join("modules/counter/src/lib.rs")).unwrap();
    let host_src = std::fs::read_to_string(root.join("checks/modules/tests/guide.rs")).unwrap();

    let guide_mod = extract_between(&guide, "# // guide:module:start", "# // guide:module:end", true);
    let file_mod = extract_between(&module_src, "// guide:module:start", "// guide:module:end", false);
    assert_eq!(
        guide_mod, file_mod,
        "guide::modules module block drifted from modules/counter/src/lib.rs"
    );

    let guide_host = extract_between(&guide, "# // guide:host:start", "# // guide:host:end", true);
    let file_host = extract_between(&host_src, "// guide:host:start", "// guide:host:end", false);
    assert_eq!(
        guide_host, file_host,
        "guide::modules host block drifted from checks/modules/tests/guide.rs"
    );
}
