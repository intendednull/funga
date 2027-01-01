//! Idle round-trip latency measurement through `funga-xylaria::ptys` running `cat`.
//!
//! Run in release mode:
//!   cargo run --release -p funga-xylaria --example pty_latency
//!
//! Startup and each echo have separate five-second deadlines. The idle gap
//! and timer setup precede the measurement, which ends at the event actor.
//! A failed exchange stops the run and waits for PTY cleanup before returning.

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
#[path = "pty_latency/exchange.rs"]
mod exchange;

#[cfg(unix)]
mod unix_main {
    use super::exchange;
    use funga_xylaria::ptys::PtySpec;
    use std::time::Duration;

    fn percentile(sorted: &[Duration], p: f64) -> Duration {
        let idx = (((sorted.len() as f64) * p).ceil() as usize)
            .saturating_sub(1)
            .min(sorted.len().saturating_sub(1));
        sorted.get(idx).copied().unwrap_or_default()
    }

    fn run_series(
        bench: &exchange::Bench,
        warmup: usize,
        samples: usize,
        idle_gap: Duration,
        label: &str,
    ) -> Result<(), String> {
        let mut latencies = bench.series(warmup, samples, idle_gap)?;
        latencies.sort();
        let min = latencies.first().ok_or("no echo samples")?;
        let p50 = percentile(&latencies, 0.50);
        let p95 = percentile(&latencies, 0.95);
        let p99 = percentile(&latencies, 0.99);
        let max = latencies.last().ok_or("no echo samples")?;
        println!(
            "{label} (n={samples}, warmup={warmup}, gap={idle_gap:?}): \
         min={:.3} ms  median={:.3} ms  p95={:.3} ms  p99={:.3} ms  max={:.3} ms",
            min.as_secs_f64() * 1000.0,
            p50.as_secs_f64() * 1000.0,
            p95.as_secs_f64() * 1000.0,
            p99.as_secs_f64() * 1000.0,
            max.as_secs_f64() * 1000.0,
        );
        Ok(())
    }

    pub(super) fn run() -> Result<(), String> {
        let spec = PtySpec {
            argv: vec![
                "sh".into(),
                "-c".into(),
                "stty raw -echo && printf READY && exec cat".into(),
            ],
            ..PtySpec::default()
        };
        exchange::run(spec, Duration::from_secs(5), |bench| {
            run_series(bench, 50, 1000, Duration::ZERO, "back-to-back")?;
            run_series(bench, 20, 300, Duration::from_millis(2), "idle-spaced-2ms")
        })
    }
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    match unix_main::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("pty_latency: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}
