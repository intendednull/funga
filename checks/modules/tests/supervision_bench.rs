//! Throughput of sequential calls into a WASM guest with and without supervision enabled.
//! Run manually in release mode:
//! `cargo test --release -p module-tests --test supervision_bench -- --ignored --nocapture --test-threads=1`
use funga_stroma::{In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Do@1", key = (), reply = u64)]
enum Do {
    Nothing,
    #[allow(dead_code)]
    Crash,
    #[allow(dead_code)]
    Spin,
}

/// Sends `n` sequential requests and returns the elapsed nanoseconds.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bench/Ask@1", key = (), reply = u64)]
struct Ask(u64);

async fn ask(m: In<Ask>, to: To<Do>) -> Reply<u64> {
    let t = Instant::now();
    for _ in 0..m.0 {
        to.ask(Do::Nothing).await.unwrap();
    }
    Reply(t.elapsed().as_nanos() as u64)
}

struct Asker;
impl Plugin for Asker {
    type Face = To<Ask>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Ask>, SetupError> {
        let (m, to) = (s.message::<Ask>(()), s.import_message_from::<Do>("one", ()));
        s.actor(ask, (m, to));
        Ok(m)
    }
}

#[test]
#[ignore = "measures time"]
fn calls_into_a_guest() {
    for supervised in [false, true] {
        let rt = Runtime::builder().native_workers(2).module_workers(2).build();
        let plugins = if supervised {
            CorePlugins::default()
        } else {
            CorePlugins::default().without_supervision()
        };
        let (_, core) = rt.add(plugins, ()).unwrap();
        let host = core.loader.unwrap().host;
        let eng = wt_engine(WtConfig::default()).unwrap();
        let opts = LoadOpts {
            name: Some("one".into()),
            ..Default::default()
        };
        let m = host
            .load(
                &module_tests::wasm("test-do"),
                &eng,
                &Arrangement::for_runtime(&rt),
                opts,
            )
            .unwrap();
        host.wait_status(&m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(20))
            .unwrap();
        let (_, asker) = rt.add(Asker, ()).unwrap();
        let run = |n: u64| {
            let ns = rt
                .block_on(async move { asker.ask_timeout(Ask(n), Duration::from_secs(60)).await })
                .unwrap()
                .unwrap();
            n as f64 / (ns as f64 / 1e9)
        };
        run(2_000);
        let mut per_s: Vec<f64> = (0..9).map(|_| run(20_000)).collect();
        per_s.sort_by(f64::total_cmp);
        eprintln!(
            "{}: {:.0} calls into a guest per second (from {:.0} to {:.0})",
            if supervised {
                "with supervision"
            } else {
                "without supervision"
            },
            per_s[4],
            per_s[0],
            per_s[8]
        );
        rt.shutdown();
    }
}
