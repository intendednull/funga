//! Release benchmark: 200 windows on 200 different logs, 100,000 appends to one of them.
//! Lives under `funga-stroma` so `--release` builds in seconds without compiling `wasmtime`/UI crates.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_macros,
    clippy::string_slice
)]

use funga_stroma::{
    Config, FamilyRead, FamilySlot, In, Key, Message, Plugin, Runtime, Setup, SetupError, State, To, Window, WindowSpec,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows_bench/LogHead@1", key = String)]
struct LogHead(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows_bench/WatcherState@1", key = String)]
struct WatcherState(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows_bench/OwnerDummy@1", key = ())]
struct OwnerDummy;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "windows_bench/PutRow@1", key = (), reply = ())]
struct PutRow {
    key: String,
    val: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "windows_bench/CursorWrap@1", key = String)]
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
}

fn on_put(m: In<PutRow>, _st: &mut OwnerDummy, fam: FamilySlot<LogHead>) {
    let m = m.into_inner();
    let _ = fam.put(m.key, LogHead(m.val));
}

impl Plugin for FamilyOwner {
    type Face = FamilyOwnerFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<FamilyOwnerFace, SetupError> {
        let fam = s.family_slot::<LogHead>(());
        let heads = fam.read_only();
        let st = s.state_with((), OwnerDummy);
        let put = s.message::<PutRow>(());
        s.group(st).on_with(put, on_put, fam);
        Ok(FamilyOwnerFace { heads, put })
    }
}

struct AroundWatcher {
    heads: FamilyRead<LogHead>,
    target_key: String,
    runs: Arc<AtomicU64>,
    wrapped: bool,
}

fn on_win(w: Window<LogHead>, st: &mut WatcherState, runs: Config<Arc<AtomicU64>>) {
    let v = w.rows().first().map_or(0, |(_, h)| h.0);
    runs.fetch_add(1, Ordering::Relaxed);
    st.0 = v;
}

impl Plugin for AroundWatcher {
    type Face = ();

    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state_with(key.to_string(), WatcherState::default());
        let win = if self.wrapped {
            let spec = s.private_state_with(
                key,
                CursorWrap {
                    label: "wrap".into(),
                    spec: WindowSpec::around(self.target_key, 0, 0),
                },
            );
            s.window_around(self.heads, spec.read_only(), 1)
        } else {
            let spec = s.private_state_with(key, WindowSpec::around(self.target_key, 0, 0));
            s.window_around(self.heads, spec.read_only(), 1)
        };
        s.group(st).on_with(win, on_win, self.runs);
        Ok(())
    }
}

fn run_bench(label: &str, wrapped: bool, n_appends: u64) {
    const N_WIN: usize = 200;
    let rt = Runtime::builder().native_workers(4).build();
    let (_owner_h, owner) = rt.add(FamilyOwner, ()).expect("add owner");
    for i in 0..N_WIN {
        rt.block_on(owner.put.ask(PutRow {
            key: format!("log-{i:03}"),
            val: 0,
        }))
        .expect("seed")
        .expect("seed ask");
    }

    let mut handles = Vec::with_capacity(N_WIN);
    let mut counters = Vec::with_capacity(N_WIN);
    for i in 0..N_WIN {
        let c = Arc::new(AtomicU64::new(0));
        let (h, ()) = rt
            .add(
                AroundWatcher {
                    heads: owner.heads,
                    target_key: format!("log-{i:03}"),
                    runs: c.clone(),
                    wrapped,
                },
                format!("w-{i:03}"),
            )
            .expect("add watcher");
        handles.push(h);
        counters.push(c);
    }
    std::thread::sleep(Duration::from_millis(50));
    let before: Vec<u64> = counters.iter().map(|c| c.load(Ordering::Relaxed)).collect();

    let t0 = Instant::now();
    for seq in 1..=n_appends {
        rt.block_on(owner.put.ask(PutRow {
            key: "log-000".into(),
            val: seq,
        }))
        .expect("append")
        .expect("append ask");
    }
    let elapsed = t0.elapsed();
    std::thread::sleep(Duration::from_millis(50));

    let hot_runs = counters[0].load(Ordering::Relaxed) - before[0];
    let other_runs: u64 = counters[1..]
        .iter()
        .zip(before[1..].iter())
        .map(|(c, b)| c.load(Ordering::Relaxed) - b)
        .sum();
    let live_tasks = rt.live_task_count();
    for h in handles {
        rt.remove(h);
    }
    std::thread::sleep(Duration::from_millis(50));
    let after_tasks = rt.live_task_count();
    eprintln!(
        "BENCH {label}: appends={n_appends} elapsed={:.3}s hot_runs={hot_runs} other_runs={other_runs} live_tasks={live_tasks} after_remove={after_tasks}",
        elapsed.as_secs_f64()
    );
}

#[test]
#[ignore = "release benchmark: run with --release -- --ignored --nocapture"]
fn bench_200_windows_100k_appends() {
    run_bench("plain-WindowSpec", false, 100_000);
    run_bench("wrapped-CursorWrap", true, 10_000);
}
