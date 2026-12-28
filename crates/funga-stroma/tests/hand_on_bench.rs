//! Measured: a request handed on beside asking the member and waiting, and beside two plain sends,
//! which it should not cost more than. By hand, in release:
//! `cargo test --release -p funga-stroma --test hand_on_bench -- --ignored --nocapture --test-threads=1`
use funga_stroma::{
    CallError, Config, HandedOn, HandlerErr, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, To, ToFamily,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const MEMBERS: u64 = 200;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_bench/Read@1", key = (), reply = u64)]
struct ReadReq(u64);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on_bench/Member@1", key = u64, reply = u64)]
struct MemberRead;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    HandOn,
    AskAndWait,
    /// The desk sends the member a message and answers nobody: two sends.
    Send,
}

struct Desks {
    how: How,
    slow_ms: u64,
    served: Arc<AtomicU64>,
}
fn hand_on(m: In<ReadReq>, members: ToFamily<MemberRead>) -> Result<HandedOn<u64>, HandlerErr> {
    let (r, asker) = m.into_parts();
    members.hand_on(r.0, MemberRead, asker)
}
async fn ask_and_wait(m: In<ReadReq>, members: ToFamily<MemberRead>) -> Result<Reply<u64>, CallError> {
    members.ask(m.0, MemberRead).await.map(Reply)
}
/// A desk that has the members' handles at hand, which is the cheapest a send can be.
fn send(m: In<ReadReq>, members: Config<Vec<To<MemberRead>>>) -> Result<Reply<u64>, CallError> {
    if let Some(to) = members.get(m.0 as usize) {
        to.send(MemberRead)?;
    }
    Ok(Reply(0))
}
async fn member(
    _: In<MemberRead>,
    id: Config<u64>,
    slow: Config<u64>,
    served: Config<Arc<AtomicU64>>,
) -> Result<Reply<u64>, CallError> {
    if *id == 0 && *slow != 0 {
        funga_stroma::sleep(Duration::from_millis(*slow)).await?;
    }
    served.fetch_add(1, Ordering::Relaxed);
    Ok(Reply(*id))
}
impl Plugin for Desks {
    type Face = To<ReadReq>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<ReadReq>, SetupError> {
        let read = s.message::<ReadReq>(());
        let members = s.to_family::<MemberRead>();
        let mut all = Vec::new();
        for id in 0..MEMBERS {
            let own = s.message::<MemberRead>(id);
            s.actor(member, (own, id, self.slow_ms, self.served.clone()));
            all.push(own);
        }
        match self.how {
            How::HandOn => s.actor(hand_on, (read, members)),
            How::AskAndWait => s.actor(ask_and_wait, (read, members)),
            How::Send => s.actor(send, (read, all)),
        };
        Ok(read)
    }
}

fn runtime(how: How, slow_ms: u64) -> (Runtime, To<ReadReq>, Arc<AtomicU64>) {
    let rt = Runtime::builder().native_workers(4).build();
    let served = Arc::new(AtomicU64::new(0));
    let (_, read) = rt
        .add(
            Desks {
                how,
                slow_ms,
                served: served.clone(),
            },
            (),
        )
        .unwrap();
    (rt, read, served)
}

fn pct(v: &[u64], p: usize) -> f64 {
    v.get((v.len().saturating_sub(1)) * p / 100).copied().unwrap_or(0) as f64 / 1_000.0
}

/// One request at a time, all members quick.
#[test]
#[ignore = "a measurement, by hand in release"]
fn latency_one_at_a_time() {
    for round in 0..3 {
        for how in [How::HandOn, How::AskAndWait] {
            let (rt, read, _) = runtime(how, 0);
            let mut t = rt
                .block_on(async move {
                    let mut t = Vec::new();
                    for n in 0..40_000u64 {
                        let at = Instant::now();
                        read.ask(ReadReq(n % MEMBERS)).await.unwrap();
                        t.push(at.elapsed().as_nanos() as u64);
                    }
                    t
                })
                .unwrap();
            t.sort_unstable();
            println!(
                "one at a time, round {round}: {how:?}: p50 {:.1} us, p99 {:.1} us",
                pct(&t, 50),
                pct(&t, 99)
            );
        }
    }
}

/// The work of one request: many in flight from one task, so that the workers do not go to sleep in between.
#[test]
#[ignore = "a measurement, by hand in release"]
fn cost_beside_two_sends() {
    const N: u64 = 400_000;
    for round in 0..3 {
        // Two sends, the same with the message handed on, and a whole request with its answer.
        for (what, how, asks) in [
            ("two sends", How::Send, false),
            ("one-way, handed on", How::HandOn, false),
            ("asked, handed on", How::HandOn, true),
            ("asked, asked again", How::AskAndWait, true),
        ] {
            let (rt, read, served) = runtime(how, 0);
            let cpu = cpu_ns();
            let at = Instant::now();
            rt.block_on(async move {
                let mut n = 0;
                while n < N {
                    let batch: Vec<_> = (0..32).map(|i| ReadReq((n + i) % MEMBERS)).collect();
                    n += 32;
                    if asks {
                        let asked: Vec<_> = batch.into_iter().map(|r| read.ask(r)).collect();
                        for a in asked {
                            a.await.unwrap();
                        }
                    } else {
                        for r in batch {
                            read.send_async(r).await.unwrap();
                        }
                    }
                }
            })
            .unwrap();
            while served.load(Ordering::Relaxed) < N {
                std::hint::spin_loop();
            }
            println!(
                "round {round}: {what}: {:.0} ns each, {:.0} ns of processor time",
                at.elapsed().as_nanos() as f64 / N as f64,
                (cpu_ns() - cpu) as f64 / N as f64
            );
        }
    }
}
fn cpu_ns() -> u64 {
    // utime and stime of this process, in ticks of 10 ms.
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let after = stat.rsplit(')').next().unwrap();
    let f: Vec<&str> = after.split_whitespace().collect();
    (f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()) * 10_000_000
}

/// 200 members, one of which takes 100 ms for each request. 60 askers go round the quick ones, 4 ask the slow one
/// again and again, each with a limit of 2 s.
#[test]
#[ignore = "a measurement, by hand in release"]
fn one_slow_member_among_200() {
    for round in 0..3 {
        for how in [How::HandOn, How::AskAndWait] {
            let (rt, read, _) = runtime(how, 100);
            let stop = Arc::new(AtomicBool::new(false));
            let quick = Arc::new(Mutex::new(Vec::<u64>::new()));
            let slow = Arc::new(Mutex::new(Vec::<u64>::new()));
            let failed = Arc::new(AtomicU64::new(0));
            for a in 0..64u64 {
                let (stop, quick, slow, failed) = (stop.clone(), quick.clone(), slow.clone(), failed.clone());
                rt.spawn_background("asker", async move {
                    let mut n = a * 3;
                    while !stop.load(Ordering::Relaxed) {
                        let id = if a < 4 { 0 } else { 1 + n % (MEMBERS - 1) };
                        n += 1;
                        let at = Instant::now();
                        let r = read.ask_timeout(ReadReq(id), Duration::from_secs(2)).await;
                        let t = at.elapsed().as_nanos() as u64;
                        match r {
                            Ok(_) if id == 0 => slow.lock().push(t),
                            Ok(_) => quick.lock().push(t),
                            Err(_) => {
                                failed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
            let secs = 3;
            std::thread::sleep(Duration::from_secs(secs));
            stop.store(true, Ordering::Relaxed);
            let mut q = std::mem::take(&mut *quick.lock());
            q.sort_unstable();
            println!(
                "one slow of 200, round {round}: {how:?}: {} a second from the quick ones, p50 {:.1} us, p99 {:.1} us, longest {:.1} ms; slow one {} answers, {} errors",
                q.len() as u64 / secs,
                pct(&q, 50),
                pct(&q, 99),
                pct(&q, 100) / 1_000.0,
                slow.lock().len(),
                failed.load(Ordering::Relaxed)
            );
            rt.shutdown();
        }
    }
}
