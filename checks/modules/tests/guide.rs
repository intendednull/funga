//! Proves the `modules` chapter of `funga_stroma::guide` against the real `modules/counter`
//! WebAssembly binary and checks that the guide's code blocks stay identical to the source files.

// guide:host:start
use example_counter::{Bonus, Step};
use funga_stroma::{Key, Plugin, Runtime, Setup, SetupError};
use funga_stroma_host::Host;
use std::path::Path;
use std::time::Duration;

struct BonusSource;
impl Plugin for BonusSource {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), Bonus(10));
        Ok(())
    }
}

fn run_counter(wasm_path: &Path) -> Result<u64, Box<dyn std::error::Error>> {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_h_bonus, ()) = rt.add(BonusSource, ())?;

    let host = Host::attach(&rt)?;
    host.grants().allow_state::<Bonus>("counter", "host")?;
    let counter = host
        .load_file(wasm_path)
        .name("counter")
        .start(Duration::from_secs(10))?;
    let total = rt.block_on(counter.ask(Step(5)))??;
    println!("{total}");

    counter.unload(Duration::from_secs(5))?;
    let end = rt.end_watch();
    drop(rt);
    end.wait(Duration::from_secs(5));
    Ok(total)
}
// guide:host:end

fn counter_wasm_path() -> std::path::PathBuf {
    module_tests::wasm_dir().join("example_counter.wasm")
}

#[test]
fn guide_host_runs_counter_module_with_bonus_granted() {
    let total = run_counter(&counter_wasm_path()).expect("run_counter");
    assert_eq!(total, 15);
}

#[test]
fn counter_module_without_grant_and_after_revoke() {
    let path = counter_wasm_path();

    // 1. Without the bonus grant, Step(5) adds 5.
    let rt1 = Runtime::stepped(11);
    rt1.add(BonusSource, ()).unwrap();
    let host1 = Host::attach(&rt1).unwrap();
    let counter1 = host1
        .load_file(&path)
        .name("counter")
        .start(Duration::from_secs(10))
        .unwrap();
    assert_eq!(rt1.block_on(counter1.ask(Step(5))).unwrap().unwrap(), 5);

    // 2. With the bonus granted, Step(5) adds 15; after revoke, Step(5) adds 5, not 15.
    let rt2 = Runtime::stepped(12);
    rt2.add(BonusSource, ()).unwrap();
    let host2 = Host::attach(&rt2).unwrap();
    host2.grants().allow_state::<Bonus>("counter", "test").unwrap();
    let counter2 = host2
        .load_file(&path)
        .name("counter")
        .start(Duration::from_secs(10))
        .unwrap();
    assert_eq!(rt2.block_on(counter2.ask(Step(5))).unwrap().unwrap(), 15);

    host2.grants().revoke_from("counter").state::<Bonus>().unwrap();
    rt2.run_until_settled(10_000);
    assert_eq!(rt2.block_on(counter2.ask(Step(5))).unwrap().unwrap(), 20);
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
