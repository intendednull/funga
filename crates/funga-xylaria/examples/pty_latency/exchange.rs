//! A single benchmark session. Only the event actor timestamps incoming bytes.

use async_io::Timer;
use funga_stroma::{Config, In, Key, Plugin, Runtime, Setup, SetupError};
use funga_xylaria::ptys::{KillWait, KillWaitOutcome, PtyEvent, PtyOutput, PtySpec, Ptys, PtysFace, Spawn, Write};
use futures_lite::future::or;
use std::time::{Duration, Instant};

const NAME: &str = "cat";
const CLEANUP: Duration = Duration::from_secs(5);
type Arrival = (Instant, PtyOutput);

// outside the runtime: the benchmark thread needs the timestamp from the
// event actor, before an executor wake can add to the measured latency.
struct BenchOwner(async_channel::Sender<Arrival>);

impl Plugin for BenchOwner {
    type Face = PtysFace;

    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let face = s.add(Ptys::new(deliver), "ptys")?;
        s.actor(on_event, (deliver, self.0));
        Ok(face)
    }
}

fn on_event(
    m: In<PtyEvent>,
    // outside the runtime: timestamped benchmark observations
    events: Config<async_channel::Sender<Arrival>>,
) {
    let now = Instant::now();
    if events.try_send((now, m.into_inner().what)).is_err() {
        // Overflow invalidates the exchange. Never turn lost output into a sample.
        events.close();
    }
}

pub(super) struct Bench {
    rt: Runtime,
    face: PtysFace,
    // outside the runtime: read by the benchmark thread
    events: async_channel::Receiver<Arrival>,
    timeout: Duration,
}

async fn within<T>(timeout: Duration, phase: &str, work: impl Future<Output = Result<T, String>>) -> Result<T, String> {
    // or polls its first argument first. Arm the timer before starting
    // the measured future, including when the write replies immediately.
    or(
        async {
            Timer::after(timeout).await;
            Err(format!("timed out waiting for {phase} after {timeout:?}"))
        },
        work,
    )
    .await
}

fn output(event: PtyOutput, phase: &str) -> Result<Vec<u8>, String> {
    match event {
        PtyOutput::Output(bytes) => Ok(bytes),
        PtyOutput::Exited(exit) => Err(format!("child exited before {phase}: {exit:?}")),
        PtyOutput::SpawnFailed(why) => Err(format!("child could not start: {why}")),
        PtyOutput::Started { .. } => Err(format!("unexpected child start while waiting for {phase}")),
    }
}

impl Bench {
    fn start(&self, spec: PtySpec) -> Result<(), String> {
        let spawn = self.face.spawn;
        let events = self.events.clone();
        let timeout = self.timeout;
        self.rt
            .block_on(async move {
                within(timeout, "READY", async {
                    spawn
                        .ask(Spawn {
                            name: NAME.into(),
                            spec,
                        })
                        .await
                        .map_err(|e| format!("spawn failed: {e}"))?
                        .map_err(|e| format!("spawn refused: {e}"))?;
                    let mut expected = b"READY".as_slice();
                    while !expected.is_empty() {
                        let (_, event) = events.recv().await.map_err(|_| "event stream closed before READY")?;
                        if matches!(event, PtyOutput::Started { .. }) {
                            continue;
                        }
                        let bytes = output(event, "READY")?;
                        expected = expected
                            .strip_prefix(bytes.as_slice())
                            .ok_or("unexpected output before READY")?;
                    }
                    Ok(())
                })
                .await
            })
            .map_err(|e| format!("runtime waiting for READY: {e}"))?
    }

    fn ping(&self) -> Result<Duration, String> {
        let write = self.face.write;
        let events = self.events.clone();
        let timeout = self.timeout;
        let request = Write {
            name: NAME.into(),
            bytes: vec![b'X'],
        };
        self.rt
            .block_on(async move {
                within(timeout, "pong", async {
                    if let Ok((_, event)) = events.try_recv() {
                        output(event, "pong")?;
                        return Err("unsolicited output before ping".into());
                    }
                    let sent = Instant::now();
                    write
                        .ask(request)
                        .await
                        .map_err(|e| format!("write failed: {e}"))?
                        .map_err(|e| format!("write refused: {e}"))?;
                    let (received, event) = events.recv().await.map_err(|_| "event stream closed before pong")?;
                    if output(event, "pong")? != b"X" {
                        return Err("unexpected pong".into());
                    }
                    received
                        .checked_duration_since(sent)
                        .ok_or_else(|| "pong preceded ping".into())
                })
                .await
            })
            .map_err(|e| format!("runtime waiting for pong: {e}"))?
    }

    pub(super) fn series(&self, warmup: usize, samples: usize, idle_gap: Duration) -> Result<Vec<Duration>, String> {
        let mut latencies = Vec::with_capacity(samples);
        for i in 0..warmup + samples {
            if !idle_gap.is_zero() {
                std::thread::sleep(idle_gap);
            }
            let latency = self.ping()?;
            if i >= warmup {
                latencies.push(latency);
            }
        }
        Ok(latencies)
    }

    fn stop(&self) -> Result<(), String> {
        let kill = self.face.kill_wait;
        let result = self
            .rt
            .block_on(kill.ask_timeout_still_do(KillWait { name: NAME.into() }, CLEANUP))
            .map_err(|e| format!("runtime stopping child: {e}"))?
            .map_err(|e| format!("stopping child: {e}"))?;
        match result {
            KillWaitOutcome::Gone | KillWaitOutcome::NotFound => Ok(()),
            KillWaitOutcome::Left(pids) => Err(format!("session survivors: {pids:?}")),
        }
    }
}

pub(super) fn run<T>(
    spec: PtySpec,
    timeout: Duration,
    measure: impl FnOnce(&Bench) -> Result<T, String>,
) -> Result<T, String> {
    let rt = Runtime::builder().native_workers(2).build();
    // outside the runtime: Started, up to five READY chunks, a pong and exit
    let (tx, events) = async_channel::bounded(8);
    let (_handle, face) = rt
        .add(BenchOwner(tx), "bench")
        .map_err(|e| format!("benchmark setup failed: {e}"))?;
    let bench = Bench {
        rt,
        face,
        events,
        timeout,
    };
    let result = bench.start(spec).and_then(|()| measure(&bench));
    let cleanup = bench.stop();
    bench.rt.shutdown();
    match (result, cleanup) {
        (Err(why), Err(stop)) => Err(format!("{why}; {stop}")),
        (_, Err(stop)) => Err(stop),
        (result, Ok(())) => result,
    }
}
