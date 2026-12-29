//! Idle round-trip latency measurement through `funga-xylaria::ptys` running `cat`.
//!
//! Run in release mode:
//!   cargo run --release -p funga-xylaria --example pty_latency

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
mod unix_main {
    use funga_stroma::{Config, In, Key, Plugin, Runtime, Setup, SetupError};
    use funga_xylaria::ptys::{Kill, PtyEvent, PtyOutput, PtySpec, Ptys, PtysFace, Spawn, Write};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    struct PingState {
        buf: Vec<u8>,
        ready: bool,
        pending_len: usize,
        // outside the runtime: benchmark thread timestamps echo arrival without another runtime hop
        done_tx: Option<async_channel::Sender<Instant>>,
    }

    struct BenchOwner {
        // outside the runtime: benchmark thread timestamps echo arrival without another runtime hop
        state: Arc<Mutex<PingState>>,
    }

    impl Plugin for BenchOwner {
        type Face = PtysFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
            let deliver = s.private_message::<PtyEvent>(());
            let face = s.add(Ptys::new(deliver), "ptys")?;
            s.actor(on_event, (deliver, self.state));
            Ok(face)
        }
    }

    fn on_event(
        m: In<PtyEvent>,
        // outside the runtime: benchmark thread timestamps echo arrival without another runtime hop
        state: Config<Arc<Mutex<PingState>>>,
    ) {
        let ev = m.into_inner();
        if let PtyOutput::Output(bytes) = ev.what {
            let now = Instant::now();
            let mut st = state.lock().unwrap();
            st.buf.extend_from_slice(&bytes);
            if !st.ready {
                if st.buf.windows(5).any(|w| w == b"READY") {
                    st.ready = true;
                    st.buf.clear();
                    if let Some(tx) = st.done_tx.take() {
                        // may be lost: one-shot capacity-1 benchmark channel taken once; fails only if the runner exited
                        let _ = tx.try_send(now);
                    }
                }
            } else if st.pending_len > 0 && st.buf.len() >= st.pending_len {
                st.buf.clear();
                st.pending_len = 0;
                if let Some(tx) = st.done_tx.take() {
                    // may be lost: one-shot capacity-1 benchmark channel taken once; fails only if the runner exited
                    let _ = tx.try_send(now);
                }
            }
        }
    }

    fn percentile(sorted: &[Duration], p: f64) -> Duration {
        let idx = (((sorted.len() as f64) * p).ceil() as usize)
            .saturating_sub(1)
            .min(sorted.len() - 1);
        sorted[idx]
    }

    fn run_series(
        rt: &Runtime,
        face: &PtysFace,
        // outside the runtime: benchmark thread timestamps echo arrival without another runtime hop
        state: &Arc<Mutex<PingState>>,
        warmup: usize,
        samples: usize,
        idle_gap: Duration,
        label: &str,
    ) {
        let mut latencies = Vec::with_capacity(samples);
        let total = warmup + samples;
        let payload = b"X".to_vec();

        for i in 0..total {
            if !idle_gap.is_zero() {
                std::thread::sleep(idle_gap);
            }
            // outside the runtime: one-shot benchmark wakeup channel to the outer timing loop
            let (tx, rx) = async_channel::bounded(1);
            {
                let mut st = state.lock().unwrap();
                st.buf.clear();
                st.pending_len = payload.len();
                st.done_tx = Some(tx);
            }
            let write = face.write;
            let bytes = payload.clone();
            let t0 = Instant::now();
            let t1 = rt
                .block_on(async move {
                    let res = write
                        .ask(Write {
                            name: "cat".into(),
                            bytes,
                        })
                        .await;
                    assert_eq!(res, Ok(Ok(())));
                    rx.recv().await.expect("pong")
                })
                .expect("round trip");
            if i >= warmup {
                latencies.push(t1.saturating_duration_since(t0));
            }
        }

        latencies.sort();
        let min = latencies[0];
        let p50 = percentile(&latencies, 0.50);
        let p95 = percentile(&latencies, 0.95);
        let p99 = percentile(&latencies, 0.99);
        let max = latencies[latencies.len() - 1];
        println!(
            "{label} (n={samples}, warmup={warmup}, gap={idle_gap:?}): \
         min={:.3} ms  median={:.3} ms  p95={:.3} ms  p99={:.3} ms  max={:.3} ms",
            min.as_secs_f64() * 1000.0,
            p50.as_secs_f64() * 1000.0,
            p95.as_secs_f64() * 1000.0,
            p99.as_secs_f64() * 1000.0,
            max.as_secs_f64() * 1000.0,
        );
    }

    pub(super) fn run() {
        let rt = Runtime::builder().native_workers(2).build();
        // outside the runtime: one-shot benchmark startup channel to the outer timing loop
        let (ready_tx, ready_rx) = async_channel::bounded(1);
        // outside the runtime: benchmark thread timestamps echo arrival without another runtime hop
        let state = Arc::new(Mutex::new(PingState {
            buf: Vec::new(),
            ready: false,
            pending_len: 0,
            done_tx: Some(ready_tx),
        }));
        let (_handle, face) = rt.add(BenchOwner { state: state.clone() }, "bench").expect("bench");

        let spec = PtySpec {
            argv: vec![
                "sh".into(),
                "-c".into(),
                "stty raw -echo && printf READY && exec cat".into(),
            ],
            ..PtySpec::default()
        };
        let spawn = face.spawn;
        rt.block_on(async move {
            assert_eq!(
                spawn
                    .ask(Spawn {
                        name: "cat".into(),
                        spec
                    })
                    .await,
                Ok(Ok(()))
            );
            ready_rx.recv().await.expect("READY");
        })
        .expect("spawn cat");

        run_series(&rt, &face, &state, 50, 1000, Duration::ZERO, "back-to-back");
        run_series(&rt, &face, &state, 20, 300, Duration::from_millis(2), "idle-spaced-2ms");

        let kill = face.kill;
        let _ = rt.block_on(async move { kill.ask(Kill { name: "cat".into() }).await });
    }
}

#[cfg(unix)]
fn main() {
    unix_main::run();
}
