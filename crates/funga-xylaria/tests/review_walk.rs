//! Fault-injected stepped registry walk and lifecycle probes for `Processes` and `Ptys`.
//!
//! Run with `--features faults` to include the fault-injection walks and rollback probes.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use funga_stroma::{CallError, Codec, Config, In, Key, Plugin, Queue, Runtime, Setup, SetupError};
use funga_xylaria as p;
use p::ptys as t;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

type Log = Arc<Mutex<Vec<p::ProcessEvent>>>;
type TLog = Arc<Mutex<Vec<t::PtyEvent>>>;

#[derive(Clone)]
struct Harness {
    log: Log,
    terminals: TLog,
    limit: Option<usize>,
    kill_grace: Duration,
    max_write_queue: usize,
    panic_on_output: Arc<AtomicBool>,
    panic_inherits: bool,
}

impl Default for Harness {
    fn default() -> Self {
        Self {
            log: Log::default(),
            terminals: TLog::default(),
            limit: None,
            kill_grace: Duration::from_millis(10),
            max_write_queue: t::DEFAULT_WRITE_QUEUE_BYTES,
            panic_on_output: Arc::new(AtomicBool::new(false)),
            panic_inherits: false,
        }
    }
}

impl Plugin for Harness {
    type Face = (p::ProcessesFace, t::PtysFace);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let q = match self.limit {
            Some(bytes) => Queue { places: 1, bytes },
            None => Queue {
                places: 16,
                bytes: 16 * 4096,
            },
        };
        let output = s.private_message_with::<p::ProcessEvent>((), q);
        let term = s.private_message_with::<t::PtyEvent>((), q);
        let panic_p = self.panic_on_output.clone();
        let panic_t = self.panic_on_output;
        s.actor(
            |ev: In<p::ProcessEvent>, log: Config<Log>, boom: Config<Arc<AtomicBool>>| {
                let ev = ev.into_inner();
                let is_output = matches!(ev.what, p::Output::Stdout(_) | p::Output::Stderr(_));
                log.lock().unwrap().push(ev);
                if is_output && boom.swap(false, Ordering::SeqCst) {
                    panic!("simulated user ProcessEvent handler panic");
                }
            },
            (output, self.log, panic_p),
        );
        s.actor(
            |ev: In<t::PtyEvent>, log: Config<TLog>, boom: Config<Arc<AtomicBool>>| {
                let ev = ev.into_inner();
                let is_output = matches!(ev.what, t::PtyOutput::Output(_));
                log.lock().unwrap().push(ev);
                if is_output && boom.swap(false, Ordering::SeqCst) {
                    panic!("simulated user PtyEvent handler panic");
                }
            },
            (term, self.terminals, panic_t),
        );
        let procs = s.add(
            p::Processes {
                deliver: output,
                companion: None,
                inherits: if self.panic_inherits {
                    |_| panic!("inherits")
                } else {
                    |k| k == "PATH"
                },
            },
            "pipes",
        )?;
        let ptys = s.add(
            t::Ptys::scoped(term)
                .with_kill_grace(self.kill_grace)
                .with_max_write_queue(self.max_write_queue),
            "terminals",
        )?;
        Ok((procs, ptys))
    }
}

fn proc_cmd(name: &str, cmd: &str) -> p::Spawn {
    p::Spawn {
        name: name.into(),
        spec: p::Spec {
            argv: vec!["/bin/sh".into(), "-c".into(), cmd.into()],
            input: true,
            ..Default::default()
        },
    }
}

fn proc(name: &str) -> p::Spawn {
    proc_cmd(name, "exec sleep 3")
}

fn term_cmd(name: &str, cmd: &str) -> t::Spawn {
    t::Spawn {
        name: name.into(),
        spec: t::PtySpec {
            argv: vec!["/bin/sh".into(), "-c".into(), cmd.into()],
            ..Default::default()
        },
    }
}

fn term(name: &str) -> t::Spawn {
    term_cmd(name, "exec sleep 3")
}

fn pty_text(log: &TLog) -> String {
    String::from_utf8_lossy(
        &log.lock()
            .unwrap()
            .iter()
            .flat_map(|e| match &e.what {
                t::PtyOutput::Output(b) => b.as_slice(),
                _ => &[],
            })
            .copied()
            .collect::<Vec<_>>(),
    )
    .into_owned()
}

fn drive(rt: &Runtime, done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < end, "did not settle");
        rt.run_until_settled(2000);
        if !done() {
            let _ = rt.advance_by(Duration::from_millis(2), 2000);
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

#[cfg(feature = "faults")]
fn drive_for(rt: &Runtime, dur: Duration, done: impl Fn() -> bool) -> bool {
    let end = Instant::now() + dur;
    while !done() {
        if Instant::now() >= end {
            return false;
        }
        rt.run_until_settled(2000);
        if !done() {
            let _ = rt.advance_by(Duration::from_millis(2), 2000);
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    true
}

fn answer<F: std::future::Future>(rt: &Runtime, reply: F) -> F::Output {
    let mut reply = std::pin::pin!(reply);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let limit = Instant::now() + Duration::from_secs(5);
    loop {
        if let std::task::Poll::Ready(value) = reply.as_mut().poll(&mut cx) {
            return value;
        }
        assert!(Instant::now() < limit, "reply never arrived");
        if rt.run_ready(1) == 0 {
            let _ = rt.advance_by(Duration::from_millis(1), 64);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

macro_rules! ask {
    ($rt:expr, $to:expr, $msg:expr) => {{
        let reply = $to.ask($msg);
        answer(&$rt, reply)
    }};
}

fn alive_in_sessions(pgids: &BTreeSet<u32>) -> Vec<(u32, u32, u32)> {
    let mut survivors = Vec::new();
    for entry in std::fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some(rparen) = stat.rfind(')') else {
            continue;
        };
        let fields: Vec<&str> = stat[rparen + 2..].split_whitespace().collect();
        if fields.len() > 4 {
            let state = fields[0];
            let pgrp: u32 = fields[2].parse().unwrap_or(0);
            let sid: u32 = fields[3].parse().unwrap_or(0);
            if state != "Z" && (pgids.contains(&pgrp) || pgids.contains(&sid)) {
                survivors.push((pid, pgrp, sid));
            }
        }
    }
    survivors
}

#[cfg(feature = "faults")]
fn check_sweep(
    seed: u64,
    target: &str,
    fault: funga_stroma::faults::Fault,
    result: Result<funga_stroma::faults::Report, String>,
) {
    let report = result.unwrap_or_else(|why| panic!("seed={seed} {target} {fault:?}: {why}"));
    assert!(
        matches!(&report.hits[..], [hit] if hit.target == target && hit.fault == fault),
        "seed={seed} expected one {fault:?} at {target}, got {:?}",
        report.hits
    );
}

/// Stepped random walk across both `Processes` and `Ptys` injecting failures at every user- and
/// OS-facing boundary: all public messages, delivery to the owner (`Fault::Fail` and
/// `Fault::Full`), user handler panics, `ask_timeout` on `KillWait`, natural exits, and OS spawn
/// failures, ending with a "nothing left" check (run, waiter, slot, OS process).
///
/// Uses `STROMA_SEEDS` (default 26; `checks/sweeps.sh` runs many seeds in nightly).
#[cfg(feature = "faults")]
#[test]
fn fault_sweep_walk_the_registries() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    // Last column is the operation that reaches this target if the random walk misses it.
    let scenarios: &[(&str, Fault, u64)] = &[
        ("process/Spawn@4", Fault::Fail, 1),
        ("process/Input@2", Fault::Fail, 9),
        ("process/Kill@1", Fault::Fail, 4),
        ("process/StopAll@1", Fault::Fail, 8),
        ("process/Event@3", Fault::Fail, 1),
        ("process/Event@3", Fault::Full, 1),
        ("pty/Spawn@1", Fault::Fail, 3),
        ("pty/Write@1", Fault::Fail, 10),
        ("pty/Resize@1", Fault::Fail, 7),
        ("pty/Kill@1", Fault::Fail, 5),
        ("pty/KillWait@1", Fault::Fail, 6),
        ("pty/Event@1", Fault::Fail, 3),
        ("pty/Event@1", Fault::Full, 3),
    ];
    let seeds: u64 = std::env::var("STROMA_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or((scenarios.len() * 2) as u64);
    let mut found = std::collections::BTreeMap::new();
    for seed in 1..=seeds {
        let rt = Runtime::stepped(seed);
        let h = Harness::default();
        let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();
        let (target, fault, probe) = scenarios[(seed as usize - 1) % scenarios.len()];
        let label = format!("{target}:{fault:?}");
        let mut rnd = seed;
        let mut trace = vec![];
        let timeout = Duration::from_secs(2);
        let mut plan = Plan::default().once(target, fault);
        let event = matches!(target, "process/Event@3" | "pty/Event@1");
        if event && fault == Fault::Fail {
            plan = plan.expect(Issue::Unanswered, target, 1);
        }
        // Exercise the real owner panic in isolation, on the other registry. Otherwise
        // OS scheduling decides which handler panics, or whether either sees output.
        let target_is_pty = target.starts_with("pty/");
        if seed % 2 == 0 {
            let owner = if target_is_pty {
                "process/Event@3"
            } else {
                "pty/Event@1"
            };
            plan = plan.expect(Issue::Unanswered, owner, 1);
        }
        let result = rt.fault_case(plan, || {
            let echo = |pty: bool| {
                if pty {
                    ask!(rt, t.spawn, term_cmd("echo", "echo ok")).unwrap().unwrap();
                } else {
                    ask!(rt, p.spawn, proc_cmd("echo", "echo ok")).unwrap().unwrap();
                }
                drive(&rt, || {
                    rt.family_keys(p.children).is_empty() && rt.family_keys(t.ptys).is_empty()
                });
                rt.run_until_settled(2000);
            };
            if seed % 2 == 0 {
                h.panic_on_output.store(true, Ordering::SeqCst);
                echo(!target_is_pty);
                assert!(
                    !h.panic_on_output.load(Ordering::SeqCst),
                    "seed={seed} missed owner panic"
                );
            }
            // Guarantee a one-way delivery before a random StopAll can close admission.
            if event {
                echo(target_is_pty);
            }
            for step in 0..=20 {
                if step == 20 && !rt.fault_report().hits.is_empty() {
                    break;
                }
                rnd ^= rnd << 13;
                rnd ^= rnd >> 7;
                rnd ^= rnd << 17;
                let name = if rnd & 16 == 0 { "a" } else { "b" };
                let op = if step == 20 { probe } else { rnd % 16 };
                trace.push((name, op));
                match op {
                    0 => {
                        let _ = answer(&rt, p.spawn.ask_timeout(proc(name), timeout));
                    }
                    1 => {
                        let _ = answer(&rt, p.spawn.ask_timeout(proc_cmd(name, "echo ok"), timeout));
                    }
                    2 => {
                        let _ = answer(&rt, t.spawn.ask_timeout(term(name), timeout));
                    }
                    3 => {
                        let _ = answer(&rt, t.spawn.ask_timeout(term_cmd(name, "echo ok"), timeout));
                    }
                    4 => {
                        let _ = answer(&rt, p.kill.ask_timeout(p::Kill { name: name.into() }, timeout));
                    }
                    5 => {
                        let _ = answer(&rt, t.kill.ask_timeout(t::Kill { name: name.into() }, timeout));
                    }
                    6 => {
                        let _ = answer(&rt, t.kill_wait.ask_timeout(t::KillWait { name: name.into() }, timeout));
                    }
                    7 => {
                        let _ = answer(
                            &rt,
                            t.resize.ask_timeout(
                                t::Resize {
                                    name: name.into(),
                                    size: t::PtySize { rows: 25, cols: 99 },
                                },
                                timeout,
                            ),
                        );
                    }
                    8 => {
                        let _ = answer(&rt, p.stop_all.ask_timeout(p::StopAll { within_ms: 0 }, timeout));
                    }
                    9 => {
                        let _ = answer(
                            &rt,
                            p.input.ask_timeout(
                                p::Input {
                                    name: name.into(),
                                    line: Some("line".into()),
                                },
                                timeout,
                            ),
                        );
                    }
                    10 => {
                        let _ = answer(
                            &rt,
                            t.write.ask_timeout(
                                t::Write {
                                    name: name.into(),
                                    bytes: b"line".to_vec(),
                                },
                                timeout,
                            ),
                        );
                    }
                    11 => {
                        let _ = answer(
                            &rt,
                            t.kill_wait
                                .ask_timeout(t::KillWait { name: name.into() }, Duration::from_millis(5)),
                        );
                    }
                    12 => {
                        // Exercise OS exec failure path on Processes.
                        let _ = answer(
                            &rt,
                            p.spawn.ask_timeout(
                                p::Spawn {
                                    name: name.into(),
                                    spec: p::Spec {
                                        argv: vec!["/nonexistent-xylaria-bin".into()],
                                        ..Default::default()
                                    },
                                },
                                timeout,
                            ),
                        );
                    }
                    13 => {
                        // Exercise OS exec failure path on Ptys.
                        let _ = answer(
                            &rt,
                            t.spawn.ask_timeout(
                                t::Spawn {
                                    name: name.into(),
                                    spec: t::PtySpec {
                                        argv: vec!["/nonexistent-xylaria-bin".into()],
                                        ..Default::default()
                                    },
                                },
                                timeout,
                            ),
                        );
                    }
                    _ => {
                        rt.run_ready(1);
                    }
                }
                let pf = p.facts.get().unwrap().unwrap();
                let tf = t.facts.get().unwrap().unwrap();
                let pk = rt.family_keys(p.children);
                let tk = rt.family_keys(t.ptys);
                assert_eq!(pf.running, pk.len() as u64);
                assert_eq!(tf.running, tk.len() as u64);
                assert_eq!(
                    pf.spawned,
                    pf.running + pf.killed + pf.exited_ok + pf.exited_failed + pf.spawn_failed
                );
                assert_eq!(
                    tf.spawned,
                    tf.running + tf.killed + tf.exited_ok + tf.exited_failed + tf.spawn_failed
                );
                for n in ["a", "b"] {
                    let p_listed = pk.contains(&n.to_string());
                    let t_listed = tk.contains(&n.to_string());
                    let p_res = answer(
                        &rt,
                        p.input.ask_timeout(
                            p::Input {
                                name: n.into(),
                                line: Some("probe".into()),
                            },
                            timeout,
                        ),
                    );
                    let t_res = answer(
                        &rt,
                        t.write.ask_timeout(
                            t::Write {
                                name: n.into(),
                                bytes: vec![],
                            },
                            timeout,
                        ),
                    );
                    if matches!(p_res, Err(CallError::Gone(_))) || matches!(t_res, Err(CallError::Gone(_))) {
                        found.entry(label.clone()).or_insert(format!(
                            "seed={seed} trace={trace:?} name={n} CallError::Gone p={p_res:?} t={t_res:?}"
                        ));
                        return Ok(());
                    }
                    if (!p_listed && matches!(p_res, Ok(Ok(())))) || (!t_listed && matches!(t_res, Ok(Ok(())))) {
                        found.entry(label.clone()).or_insert(format!(
                            "seed={seed} trace={trace:?} name={n} unlisted accepted p={p_res:?} t={t_res:?}"
                        ));
                        return Ok(());
                    }
                }
            }

            // End-of-walk "nothing left": stop all processes, KillWait every PTY name, and verify
            // zero live runs, zero leaked waiters, zero leftover per-run slots, and zero OS processes.
            let _ = answer(&rt, p.stop_all.ask_timeout(p::StopAll { within_ms: 2000 }, timeout));
            for n in ["a", "b"] {
                let _ = answer(&rt, t.kill_wait.ask_timeout(t::KillWait { name: n.into() }, timeout));
            }
            drive(&rt, || {
                p.facts.get().unwrap().unwrap().running == 0
                    && t.facts.get().unwrap().unwrap().running == 0
                    && rt.family_keys(p.children).is_empty()
                    && rt.family_keys(t.ptys).is_empty()
            });
            for n in ["a", "b"] {
                let kw = answer(&rt, t.kill_wait.ask_timeout(t::KillWait { name: n.into() }, timeout));
                if let Ok(outcome) = kw
                    && outcome != t::KillWaitOutcome::NotFound
                {
                    found.entry(label.clone()).or_insert(format!(
                        "seed={seed} end-of-walk KillWait({n}) returned {outcome:?}, expected NotFound"
                    ));
                    return Ok(());
                }
            }
            let per_run_kinds = ["process/Run@1", "pty/Run@1"];
            let settled_slots = drive_for(&rt, Duration::from_secs(2), || {
                !rt.slot_facts()
                    .iter()
                    .any(|sf| per_run_kinds.contains(&sf.kind.as_str()))
            });
            if !settled_slots {
                let leftover: Vec<_> = rt
                    .slot_facts()
                    .into_iter()
                    .filter(|sf| per_run_kinds.contains(&sf.kind.as_str()))
                    .map(|sf| sf.kind)
                    .collect();
                found.entry(label.clone()).or_insert(format!(
                    "seed={seed} end-of-walk left per-run slots/placeholders behind: {leftover:?}"
                ));
                return Ok(());
            }
            Ok(())
        });

        let mut pgids = BTreeSet::new();
        for ev in h.log.lock().unwrap().iter() {
            if let p::Output::Started { pid } = ev.what {
                pgids.insert(pid);
            }
        }
        for ev in h.terminals.lock().unwrap().iter() {
            if let t::PtyOutput::Started { pid } = ev.what {
                pgids.insert(pid);
            }
        }
        rt.remove(handle);
        drop(rt);
        let dead_by = Instant::now() + Duration::from_secs(2);
        while !alive_in_sessions(&pgids).is_empty() && Instant::now() < dead_by {
            std::thread::sleep(Duration::from_millis(10));
        }
        let left = alive_in_sessions(&pgids);
        check_sweep(seed, target, fault, result);
        if !left.is_empty() {
            found
                .entry(label)
                .or_insert(format!("seed={seed} left OS processes behind: {left:?}"));
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn kill_wait_ahead_of_kill_and_replacement() {
    let rt = Runtime::stepped(1);
    let (_, (_, t)) = rt.add(Harness::default(), ()).unwrap();
    ask!(rt, t.spawn, term("a")).unwrap().unwrap();
    let wait = t.kill_wait.ask(t::KillWait { name: "a".into() });
    let kill = t.kill.ask(t::Kill { name: "a".into() });
    let spawn = t.spawn.ask(term("a"));
    let k = rt.block_on(kill).unwrap().unwrap();
    let s = rt.block_on(spawn).unwrap().unwrap();
    let w = answer(&rt, wait).unwrap();
    let live = rt.family_keys(t.ptys);
    let facts = t.facts.get().unwrap();
    if !live.is_empty() {
        let _ = ask!(rt, t.kill, t::Kill { name: "a".into() });
    }
    assert!(
        !s.is_ok() || !live.is_empty(),
        "kill={k}, spawn={s:?}, wait={w:?}, live={live:?}, facts={facts:?}"
    );
}

#[test]
fn a_shorter_preview_would_fit() {
    let rt = Runtime::stepped(1);
    let limit = 48;
    let h = Harness {
        limit: Some(limit),
        ..Default::default()
    };
    let (_, (p, _)) = rt.add(h.clone(), ()).unwrap();
    let report = |n| p::ProcessEvent {
        name: "x".into(),
        seq: 2,
        what: p::Output::LineTooLong {
            stderr: false,
            head: "a".repeat(n),
            limit,
            why: p::LineLimit::ReceiverQueue,
        },
    };
    assert!(report(0).encoded_len().unwrap() <= limit);
    assert!(report(64).encoded_len().unwrap() > limit);
    let mut child = proc("x");
    child.spec.argv[2] = "printf '%0100d\\nnext\\n' 1".into();
    ask!(rt, p.spawn, child).unwrap().unwrap();
    drive(&rt, || p.facts.get().unwrap().unwrap().running == 0);
    let out = h.log.lock().unwrap();
    assert!(
        out.iter()
            .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "next")),
        "empty={} full={} output={out:?}, facts={:?}",
        report(0).encoded_len().unwrap(),
        report(64).encoded_len().unwrap(),
        p.facts.get()
    );
}

#[test]
fn invalid_utf8_long_line_preview_fits_budget() {
    let rt = Runtime::stepped(1);
    let limit = 48;
    let h = Harness {
        limit: Some(limit),
        ..Default::default()
    };
    let (_, (p, _)) = rt.add(h.clone(), ()).unwrap();
    // 80 invalid 0xff bytes expand to 240 UTF-8 bytes under lossy replacement; the preview must
    // still fit within `LINE_HEAD` and the 48-byte receiver budget, and the next line must follow.
    let child = proc_cmd(
        "x",
        "awk 'BEGIN{for(i=0;i<80;i++) printf \"\\377\"; printf \"\\nafter\\n\"}'",
    );
    ask!(rt, p.spawn, child).unwrap().unwrap();
    drive(&rt, || p.facts.get().unwrap().unwrap().running == 0);
    let out = h.log.lock().unwrap();
    assert!(
        out.iter()
            .any(|e| matches!(&e.what, p::Output::LineTooLong { head, .. } if head.len() <= p::LINE_HEAD)),
        "expected LineTooLong, got {out:?}"
    );
    assert!(
        out.iter()
            .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "after")),
        "expected following line after invalid UTF-8 long line, got {out:?}"
    );
}

#[test]
fn a_scoped_receiver_that_can_take_started_and_bytes_cannot_silently_miss_exit() {
    let event = |what| t::PtyEvent {
        name: "x".into(),
        seq: 1,
        what,
    };
    let too_small_limit = event(t::PtyOutput::Output(vec![1])).encoded_len().unwrap();
    assert!(event(t::PtyOutput::Started { pid: 1 }).encoded_len().unwrap() <= too_small_limit);

    let rt = Runtime::stepped(2);
    let h = Harness {
        limit: Some(too_small_limit),
        ..Default::default()
    };
    let err = rt
        .add(h, ())
        .err()
        .expect("receiver budget too small for Exited must be refused at setup");
    assert!(
        err.to_string().contains("control event"),
        "unexpected setup error: {err}"
    );

    let working_limit = 48;
    let rt = Runtime::stepped(2);
    let h = Harness {
        limit: Some(working_limit),
        ..Default::default()
    };
    let (_, (_, t)) = rt.add(h.clone(), ()).unwrap();
    let mut child = term("x");
    child.spec.argv[2] = "printf y".into();
    ask!(rt, t.spawn, child).unwrap().unwrap();
    drive(&rt, || t.facts.get().unwrap().unwrap().running == 0);
    let out = h.terminals.lock().unwrap();
    assert!(
        out.iter().any(|e| matches!(e.what, t::PtyOutput::Exited(_))),
        "limit={working_limit} output={out:?} facts={:?}",
        t.facts.get()
    );
    assert!(
        out.iter()
            .any(|e| matches!(&e.what, t::PtyOutput::Output(b) if b.contains(&b'y'))),
        "limit={working_limit} output={out:?}"
    );
}

#[test]
fn hangup_from_closing_the_controller_is_not_an_unassisted_exit() {
    let rt = Runtime::stepped(3);
    let h = Harness::default();
    let (_, (_, t)) = rt.add(h.clone(), ()).unwrap();
    let mut child = term("x");
    child.spec.argv[2] = r#"sh -c 'trap "" HUP; echo $$; exec sleep 4' & exec sleep 4"#.into();
    ask!(rt, t.spawn, child).unwrap().unwrap();
    let output = || {
        h.terminals
            .lock()
            .unwrap()
            .iter()
            .flat_map(|e| match &e.what {
                t::PtyOutput::Output(b) => b.as_slice(),
                _ => &[],
            })
            .copied()
            .collect::<Vec<_>>()
    };
    drive(&rt, || output().contains(&b'\n'));
    let job = String::from_utf8(output()).unwrap().trim().parse::<u32>().unwrap();
    let leader = h
        .terminals
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e.what {
            t::PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .unwrap();
    let alive = |pid| std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z "));
    assert!(alive(leader) && alive(job));
    let outcome = ask!(rt, t.kill_wait, t::KillWait { name: "x".into() }).unwrap();
    let left = alive(job);
    if left {
        drive(&rt, || !alive(job));
    }
    assert!(
        !left || matches!(outcome, t::KillWaitOutcome::Left(ref ids) if ids.contains(&job)),
        "{outcome:?} left job {job} running, leader {leader} was alive before KillWait"
    );
}

#[cfg(feature = "faults")]
#[test]
fn aborting_a_kill_must_leave_the_live_control_usable() {
    use funga_stroma::faults::{Fault, Plan};
    let mut problems = vec![];
    for target in ["process/Kill@1", "pty/Kill@1", "pty/KillWait@1"] {
        let rt = Runtime::stepped(5);
        let h = Harness::default();
        let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();
        ask!(rt, p.spawn, proc("p")).unwrap().unwrap();
        ask!(rt, t.spawn, term("t")).unwrap().unwrap();
        drive(&rt, || {
            !h.terminals.lock().unwrap().is_empty() && !h.log.lock().unwrap().is_empty()
        });
        rt.fault_case(Plan::default().once(target, Fault::Fail), || {
            let failed = match target {
                "process/Kill@1" => ask!(rt, p.kill, p::Kill { name: "p".into() }).is_err(),
                "pty/Kill@1" => ask!(rt, t.kill, t::Kill { name: "t".into() }).is_err(),
                _ => ask!(rt, t.kill_wait, t::KillWait { name: "t".into() }).is_err(),
            };
            assert!(failed, "{target}");
            assert_eq!(rt.fault_report().hits.len(), 1);
            assert_eq!(rt.family_len(p.children), 1);
            assert_eq!(rt.family_len(t.ptys), 1);
            let pipe = ask!(
                rt,
                p.input,
                p::Input {
                    name: "p".into(),
                    line: Some("hello".into())
                }
            )
            .unwrap();
            let terminal = ask!(
                rt,
                t.write,
                t::Write {
                    name: "t".into(),
                    bytes: b"hello".to_vec()
                }
            )
            .unwrap();
            if pipe.is_err() || terminal.is_err() {
                problems.push(format!("{target}: {pipe:?} {terminal:?}"));
            }
            Ok(())
        })
        .unwrap();
        rt.remove(handle);
    }
    assert!(problems.is_empty(), "{problems:#?}");
}

#[cfg(feature = "faults")]
#[test]
fn failed_resize_keeps_kernel_and_family_in_agreement() {
    for fault in [funga_stroma::faults::Fault::Fail, funga_stroma::faults::Fault::Panic] {
        failed_resize(fault);
    }
}

#[cfg(feature = "faults")]
fn failed_resize(fault: funga_stroma::faults::Fault) {
    use funga_stroma::faults::Plan;
    let rt = Runtime::stepped(6);
    let h = Harness::default();
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    let initial = t::PtySize::default();
    let resized = t::PtySize { rows: 57, cols: 92 };
    ask!(rt, t.spawn, term_cmd("x", "stty -echo; echo ready; read go; stty size"))
        .unwrap()
        .unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("ready"));
    rt.fault_case(Plan::default().once("pty/Resize@1", fault), || {
        let res = ask!(
            rt,
            t.resize,
            t::Resize {
                name: "x".into(),
                size: resized,
            }
        );
        let fam_size = rt.block_on(t.ptys.get("x".to_string())).unwrap().unwrap().size;
        assert!(res.is_err(), "expected Err, got {res:?}");
        assert_eq!(fam_size, initial);
        ask!(
            rt,
            t.write,
            t::Write {
                name: "x".into(),
                bytes: b"go\n".to_vec(),
            }
        )
        .unwrap()
        .unwrap();
        Ok(())
    })
    .unwrap();
    drive(&rt, || t.facts.get().unwrap().unwrap().running == 0);
    let out = pty_text(&h.terminals);
    rt.remove(handle);
    assert!(
        out.contains(&format!("{} {}", initial.rows, initial.cols)),
        "expected {initial:?}, got {out:?}"
    );
}

#[cfg(feature = "faults")]
#[test]
fn failed_write_rolls_back_without_writing_bytes() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(7);
    let h = Harness::default();
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    ask!(rt, t.spawn, term_cmd("x", "stty raw -echo; echo READY; exec cat"))
        .unwrap()
        .unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("READY"));
    rt.fault_case(Plan::default().once("pty/Write@1", Fault::Fail), || {
        let res = ask!(
            rt,
            t.write,
            t::Write {
                name: "x".into(),
                bytes: b"SECRET_SHOULD_ROLL_BACK".to_vec(),
            }
        );
        assert!(res.is_err(), "expected Err, got {res:?}");
        drive_for(&rt, Duration::from_millis(150), || {
            pty_text(&h.terminals).contains("SECRET_SHOULD_ROLL_BACK")
        });
        assert!(
            !pty_text(&h.terminals).contains("SECRET_SHOULD_ROLL_BACK"),
            "child received bytes despite failed Write: {:?}",
            pty_text(&h.terminals)
        );
        Ok(())
    })
    .unwrap();
    rt.remove(handle);
}

/// Ordinary production code (no fault injection): a second `KillWait` expiring via `ask_timeout`
/// must never leak `killing` or the run scope.
#[test]
fn kill_wait_timeout_does_not_leak_run_scope() {
    let rt = Runtime::builder().native_workers(2).build();
    let h = Harness {
        kill_grace: Duration::from_millis(300),
        ..Default::default()
    };
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    let t_spawn = t.spawn;
    rt.block_on(async move {
        t_spawn
            .ask(term_cmd("a", r#"trap "" HUP; echo ready; exec sleep 5"#))
            .await
            .unwrap()
            .unwrap();
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !pty_text(&h.terminals).contains("ready") && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(pty_text(&h.terminals).contains("ready"));

    let t_kw = t.kill_wait;
    let (w1, w2) = rt
        .block_on(async move {
            let f1 = t_kw.ask(t::KillWait { name: "a".into() });
            std::thread::sleep(Duration::from_millis(20));
            let f2 = t_kw.ask_timeout(t::KillWait { name: "a".into() }, Duration::from_millis(20));
            let r2 = f2.await;
            let r1 = f1.await;
            (r1, r2)
        })
        .unwrap();
    assert_eq!(w1, Ok(t::KillWaitOutcome::Gone));
    assert!(matches!(w2, Err(CallError::Deadline)), "expected Deadline, got {w2:?}");

    std::thread::sleep(Duration::from_millis(200));
    let w3 = rt
        .block_on(async move { t_kw.ask(t::KillWait { name: "a".into() }).await })
        .unwrap()
        .unwrap();
    assert_eq!(
        w3,
        t::KillWaitOutcome::NotFound,
        "timed-out KillWait leaked killing state"
    );
    rt.remove(handle);
}

/// Stale finished kill report from an older run must never surface after a replacement run of the
/// same name has spawned and exited.
#[test]
fn stale_finished_report_never_surfaces_after_name_reuse() {
    let rt = Runtime::builder().native_workers(2).build();
    let h = Harness {
        kill_grace: Duration::from_millis(250),
        ..Default::default()
    };
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    rt.block_on(async move {
        t.spawn
            .ask(term_cmd("a", r#"trap "" HUP; echo r1; exec sleep 5"#))
            .await
            .unwrap()
            .unwrap();
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !pty_text(&h.terminals).contains("r1") && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let out = rt
        .block_on(async move {
            assert!(t.kill.ask(t::Kill { name: "a".into() }).await.unwrap());
            t.spawn.ask(term_cmd("a", "true")).await.unwrap().unwrap();
            std::thread::sleep(Duration::from_millis(450));
            t.kill_wait.ask(t::KillWait { name: "a".into() }).await.unwrap()
        })
        .unwrap();
    rt.remove(handle);
    assert_eq!(out, t::KillWaitOutcome::NotFound);
}

/// `Write` and `Resize` racing with natural PTY exit never return `CallError::Gone` from a live
/// `Ptys` plugin and always settle cleanly with `Closed` / `NotFound` / closing.
#[test]
fn write_and_resize_racing_exit_settle_cleanly() {
    for seed in 1..=25u64 {
        let rt = Runtime::stepped(seed);
        let h = Harness::default();
        let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
        ask!(rt, t.spawn, term_cmd("e", "exit 0")).unwrap().unwrap();
        let mut wfuts = Vec::new();
        let mut rfuts = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && t.facts.get().unwrap().unwrap().running > 0 {
            let saw_exited = h
                .terminals
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e.what, t::PtyOutput::Exited(_)));
            if saw_exited {
                wfuts.push(t.write.ask(t::Write {
                    name: "e".into(),
                    bytes: b"a".to_vec(),
                }));
                rfuts.push(t.resize.ask(t::Resize {
                    name: "e".into(),
                    size: t::PtySize { rows: 30, cols: 90 },
                }));
            }
            if rt.run_ready(1) == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        for f in wfuts {
            let res = answer(&rt, f);
            assert!(
                matches!(
                    res,
                    Ok(Err(t::WriteError::Closed { .. } | t::WriteError::NotFound { .. }))
                ),
                "seed={seed}: unexpected Write result while exiting: {res:?}"
            );
        }
        for f in rfuts {
            let res = answer(&rt, f);
            assert!(
                matches!(res, Ok(Err(_))),
                "seed={seed}: unexpected Resize result while exiting: {res:?}"
            );
        }
        rt.remove(handle);
    }
}

/// A panic inside the user's `ProcessEvent` or `PtyEvent` handler must not strand the child or
/// leave it stuck in `children` / `ptys`.
#[test]
fn owner_event_handler_panic_does_not_strand_process_or_pty() {
    let rt = Runtime::stepped(11);
    let h = Harness::default();
    let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();

    h.panic_on_output.store(true, Ordering::SeqCst);
    ask!(rt, p.spawn, proc_cmd("p", "echo boom; echo after"))
        .unwrap()
        .unwrap();
    drive(&rt, || p.facts.get().unwrap().unwrap().running == 0);
    assert!(rt.family_keys(p.children).is_empty());
    assert!(
        h.log
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "after")),
        "process output after handler panic: {:?}",
        h.log.lock().unwrap()
    );

    h.panic_on_output.store(true, Ordering::SeqCst);
    ask!(rt, t.spawn, term_cmd("t", "echo boom; echo after"))
        .unwrap()
        .unwrap();
    drive(&rt, || t.facts.get().unwrap().unwrap().running == 0);
    assert!(rt.family_keys(t.ptys).is_empty());
    assert!(
        pty_text(&h.terminals).contains("after"),
        "pty output after handler panic: {:?}",
        pty_text(&h.terminals)
    );
    rt.remove(handle);
}

#[test]
fn zero_native_workers_is_refused_at_setup() {
    let rt = Runtime::builder().native_workers(0).build();
    let res = rt.add(Harness::default(), ());
    assert!(res.is_err(), "0 native workers must fail setup");
}

/// Repeated `Spawn` + `Input`/`Write` + `Kill` before `for_each_in` mounts leaves zero
/// placeholder or per-run slots behind.
#[test]
fn pre_mount_input_and_kill_leaves_no_placeholder_slots() {
    let rt = Runtime::stepped(19);
    let (handle, (p, t)) = rt.add(Harness::default(), ()).unwrap();
    let s0 = p.spawn.ask(proc("warm"));
    let k0 = p.kill.ask(p::Kill { name: "warm".into() });
    assert_eq!(rt.block_on(s0).unwrap(), Ok(Ok(())));
    assert_eq!(rt.block_on(k0).unwrap(), Ok(true));
    let ts0 = t.spawn.ask(term("warm"));
    let tk0 = t.kill.ask(t::Kill { name: "warm".into() });
    assert_eq!(rt.block_on(ts0).unwrap(), Ok(Ok(())));
    assert_eq!(rt.block_on(tk0).unwrap(), Ok(true));
    let per_run = ["process/Run@1", "pty/Run@1"];
    drive(&rt, || {
        p.facts.get().unwrap().unwrap().running == 0
            && t.facts.get().unwrap().unwrap().running == 0
            && !rt.slot_facts().iter().any(|sf| per_run.contains(&sf.kind.as_str()))
    });
    let per_run_owned = ["process/Run@1", "pty/Run@1", "pty/RunIo@1"];
    rt.run_until_settled(10_000);
    let baseline_active = rt.slot_facts().len();

    for i in 0..40 {
        let s = p.spawn.ask(proc("a"));
        let inp = p.input.ask(p::Input {
            name: "a".into(),
            line: Some(format!("early-{i}").into()),
        });
        let k = p.kill.ask(p::Kill { name: "a".into() });
        assert_eq!(rt.block_on(s).unwrap(), Ok(Ok(())));
        assert_eq!(rt.block_on(k).unwrap(), Ok(true));
        let _ = answer(&rt, inp);
    }
    for _ in 0..10 {
        let s = t.spawn.ask(term("a"));
        let w = t.write.ask(t::Write {
            name: "a".into(),
            bytes: b"early".to_vec(),
        });
        let r = t.resize.ask(t::Resize {
            name: "a".into(),
            size: t::PtySize { rows: 30, cols: 90 },
        });
        let k = t.kill.ask(t::Kill { name: "a".into() });
        assert_eq!(rt.block_on(s).unwrap(), Ok(Ok(())));
        assert_eq!(rt.block_on(k).unwrap(), Ok(true));
        let _ = answer(&rt, w);
        let _ = answer(&rt, r);
    }
    drive(&rt, || {
        p.facts.get().unwrap().unwrap().running == 0
            && t.facts.get().unwrap().unwrap().running == 0
            && !rt
                .slot_facts()
                .iter()
                .any(|sf| per_run_owned.contains(&sf.kind.as_str()))
    });
    rt.run_until_settled(10_000);
    assert_eq!(rt.slot_facts().len(), baseline_active);
    rt.remove(handle);
}

#[test]
fn real_load_one_worker_leaves_no_survivors() {
    let spawned_pgids: Arc<Mutex<BTreeSet<u32>>> = Arc::new(Mutex::new(BTreeSet::new()));
    let rt = Runtime::builder().native_workers(1).build();
    let h = Harness {
        kill_grace: Duration::from_millis(30),
        ..Default::default()
    };
    let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();

    let log_c = h.log.clone();
    let terms_c = h.terminals.clone();
    let pgids_c = spawned_pgids.clone();
    rt.block_on(async move {
        for round in 0..12 {
            let pname = format!("p{}", round % 4);
            let tname = format!("t{}", round % 4);
            let _ = p
                .spawn
                .ask(proc_cmd(&pname, "sh -c 'sleep 20' & echo hi; exec sleep 20"))
                .await;
            let _ = t
                .spawn
                .ask(term_cmd(&tname, "sh -c 'sleep 20' & echo hi; exec sleep 20"))
                .await;
            let _ = p
                .input
                .ask(p::Input {
                    name: pname.clone(),
                    line: Some("hello".into()),
                })
                .await;
            let _ = t
                .write
                .ask(t::Write {
                    name: tname.clone(),
                    bytes: b"hello\n".to_vec(),
                })
                .await;
            let _ = t
                .resize
                .ask(t::Resize {
                    name: tname.clone(),
                    size: t::PtySize { rows: 30, cols: 90 },
                })
                .await;
            if round % 3 == 0 {
                let _ = p.kill.ask(p::Kill { name: pname }).await;
                let _ = t.kill_wait.ask(t::KillWait { name: tname }).await;
            } else if round % 3 == 1 {
                let _ = t.kill.ask(t::Kill { name: tname }).await;
            }
        }
        for ev in log_c.lock().unwrap().iter() {
            if let p::Output::Started { pid } = ev.what {
                pgids_c.lock().unwrap().insert(pid);
            }
        }
        for ev in terms_c.lock().unwrap().iter() {
            if let t::PtyOutput::Started { pid } = ev.what {
                pgids_c.lock().unwrap().insert(pid);
            }
        }
        let left = p.stop_all.ask(p::StopAll { within_ms: 2000 }).await.unwrap();
        assert_eq!(left, 0, "StopAll left {left} trees");
    })
    .unwrap();
    rt.remove(handle);
    drop(rt);
    std::thread::sleep(Duration::from_millis(300));

    let survivors = alive_in_sessions(&spawned_pgids.lock().unwrap());
    assert!(survivors.is_empty(), "left OS processes behind: {survivors:?}");
}

#[test]
fn burst_300_processes_exiting_on_one_worker_all_settle() {
    let rt = Runtime::builder().native_workers(1).build();
    let h = Harness::default();
    let (handle, (p, _)) = rt.add(h, ()).unwrap();
    let n = 300usize;
    let spawn = p.spawn;
    rt.block_on(async move {
        for i in 0..n {
            let name = format!("p{i}");
            loop {
                let r = spawn
                    .ask(p::Spawn {
                        name: name.clone(),
                        spec: p::Spec {
                            argv: vec!["/bin/sh".into(), "-c".into(), "exit 0".into()],
                            input: false,
                            ..Default::default()
                        },
                    })
                    .await;
                if matches!(r, Err(CallError::Full)) {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                break;
            }
        }
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let f = p.facts.get().unwrap().unwrap();
        if f.running == 0 && f.exited_ok == n as u64 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stuck waiting for {n} processes: {f:?}, children={}",
            rt.family_len(p.children)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    rt.remove(handle);
}

#[cfg(feature = "faults")]
#[test]
fn fault_sweep_full_queue_and_tiny_budget() {
    use funga_stroma::faults::{Fault, Plan};
    let seeds: u64 = std::env::var("STROMA_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    let targets = ["process/Spawn@4", "process/Input@2", "pty/Spawn@1", "pty/Write@1"];

    struct TightHarness;
    impl Plugin for TightHarness {
        type Face = (p::ProcessesFace, t::PtysFace);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let q = Queue { places: 1, bytes: 48 };
            let output = s.private_message_with::<p::ProcessEvent>((), q);
            let term = s.private_message_with::<t::PtyEvent>((), q);
            s.actor(|_ev: In<p::ProcessEvent>| {}, output);
            s.actor(|_ev: In<t::PtyEvent>| {}, term);
            let procs = s.add(
                p::Processes {
                    deliver: output,
                    companion: None,
                    inherits: |k| k == "PATH",
                },
                "pipes",
            )?;
            let ptys = s.add(
                t::Ptys::scoped(term)
                    .with_kill_grace(Duration::from_millis(10))
                    .with_max_write_queue(8),
                "terminals",
            )?;
            Ok((procs, ptys))
        }
    }

    for seed in 1..=seeds {
        let rt = Runtime::stepped(seed);
        let (handle, (p, t)) = rt.add(TightHarness, ()).unwrap();
        let target = targets[(seed as usize - 1) % targets.len()];
        let result = rt.fault_case(Plan::default().once(target, Fault::Fail), || {
            let long_name = "x".repeat(40);
            if let Ok(r) = ask!(rt, p.spawn, proc(&long_name)) {
                assert!(r.is_err(), "over-budget process name must be refused");
            }
            if let Ok(r) = ask!(rt, t.spawn, term(&long_name)) {
                assert!(r.is_err(), "over-budget pty name must be refused");
            }

            let _ = ask!(rt, p.spawn, proc("a"));
            let _ = ask!(rt, t.spawn, term("a"));
            if rt.family_keys(p.children).is_empty() {
                let _ = ask!(rt, p.spawn, proc("a"));
            }
            if rt.family_keys(t.ptys).is_empty() {
                let _ = ask!(rt, t.spawn, term("a"));
            }

            let wres = ask!(
                rt,
                t.write,
                t::Write {
                    name: "a".into(),
                    bytes: vec![b'z'; 16],
                }
            );
            if let Ok(inner) = wres {
                assert!(matches!(inner, Err(t::WriteError::Full { .. })), "{inner:?}");
            }

            let chunk = "f".repeat(4096);
            let mut saw_full = false;
            for _ in 0..160 {
                if let Ok(Err(msg)) = ask!(
                    rt,
                    p.input,
                    p::Input {
                        name: "a".into(),
                        line: Some(chunk.clone().into()),
                    }
                ) && msg.contains("has not read")
                {
                    saw_full = true;
                    break;
                }
            }
            assert!(
                saw_full || rt.family_keys(p.children).is_empty(),
                "expected full input queue refusal"
            );

            let pf = p.facts.get().unwrap().unwrap();
            let tf = t.facts.get().unwrap().unwrap();
            assert_eq!(pf.running, rt.family_keys(p.children).len() as u64);
            assert_eq!(tf.running, rt.family_keys(t.ptys).len() as u64);
            Ok(())
        });
        rt.remove(handle);
        check_sweep(seed, target, Fault::Fail, result);
    }
}

/// Proof of B1: injecting `Fault::Panic` into every registry handler of `Processes` and `Ptys`
/// loses no running child, no counter, and no monotonic `run_id`.
#[cfg(feature = "faults")]
#[test]
fn registry_handler_panic_loses_no_run_count_or_id() {
    use funga_stroma::faults::{Fault, Plan};

    let rt = Runtime::stepped(42);
    let h = Harness::default();
    let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();

    // Inject `Fault::Panic` into every public registry handler on both plugins under one plan,
    // back-to-back against the same live `"keep"` process and PTY.
    let targets = [
        "process/Spawn@4",
        "process/Input@2",
        "process/Kill@1",
        "pty/Spawn@1",
        "pty/Write@1",
        "pty/Resize@1",
        "pty/Kill@1",
        "pty/KillWait@1",
    ];
    let mut plan = Plan::default();
    for target in targets {
        plan = match target {
            // The initial `"keep"` spawns already consumed call 1 of `Spawn`.
            "process/Spawn@4" | "pty/Spawn@1" => plan.nth(target, Fault::Panic, 2),
            _ => plan.once(target, Fault::Panic),
        };
    }

    rt.fault_case(plan, || {
        // Start one long-lived process and one long-lived PTY that echo lines back.
        ask!(
            rt,
            p.spawn,
            proc_cmd("keep", "echo P_READY; while IFS= read -r l; do echo P:$l; done")
        )
        .unwrap()
        .unwrap();
        ask!(
            rt,
            t.spawn,
            term_cmd(
                "keep",
                "stty -echo; echo T_READY; while IFS= read -r l; do echo T:$l; done"
            )
        )
        .unwrap()
        .unwrap();
        drive(&rt, || {
            h.log
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "P_READY"))
                && pty_text(&h.terminals).contains("T_READY")
        });

        for target in targets {
            let pf_before = p.facts.get().unwrap().unwrap();
            let tf_before = t.facts.get().unwrap().unwrap();

            let crashed = match target {
                "process/Spawn@4" => ask!(rt, p.spawn, proc("boom")).is_err(),
                "process/Input@2" => ask!(
                    rt,
                    p.input,
                    p::Input {
                        name: "keep".into(),
                        line: Some("never".into()),
                    }
                )
                .is_err(),
                "process/Kill@1" => ask!(rt, p.kill, p::Kill { name: "keep".into() }).is_err(),
                "pty/Spawn@1" => ask!(rt, t.spawn, term("boom")).is_err(),
                "pty/Write@1" => ask!(
                    rt,
                    t.write,
                    t::Write {
                        name: "keep".into(),
                        bytes: b"never\n".to_vec(),
                    }
                )
                .is_err(),
                "pty/Resize@1" => ask!(
                    rt,
                    t.resize,
                    t::Resize {
                        name: "keep".into(),
                        size: t::PtySize { rows: 40, cols: 100 },
                    }
                )
                .is_err(),
                "pty/Kill@1" => ask!(rt, t.kill, t::Kill { name: "keep".into() }).is_err(),
                _ => ask!(rt, t.kill_wait, t::KillWait { name: "keep".into() }).is_err(),
            };
            assert!(crashed, "{target}: expected injected Crash");

            // No count or live member changed across the panic.
            assert_eq!(p.facts.get().unwrap().unwrap(), pf_before, "after {target}");
            assert_eq!(t.facts.get().unwrap().unwrap(), tf_before, "after {target}");
            assert_eq!(rt.family_keys(p.children), vec!["keep".to_string()], "after {target}");
            assert_eq!(rt.family_keys(t.ptys), vec!["keep".to_string()], "after {target}");

            // Duplicate spawn of `"keep"` is still refused (proving `book.active` survived).
            if target.starts_with("process/") {
                assert!(ask!(rt, p.spawn, proc("keep")).unwrap().is_err(), "after {target}");
            } else {
                assert!(ask!(rt, t.spawn, term("keep")).unwrap().is_err(), "after {target}");
            }
        }
        assert_eq!(rt.fault_report().hits.len(), targets.len());

        // Spawn a second process and PTY (`"next"`): `next_run_id` did NOT reset to 1, so `"keep"`
        // and `"next"` both stay alive and receive their own input without colliding.
        ask!(
            rt,
            p.spawn,
            proc_cmd("next", "echo P2_READY; while IFS= read -r l; do echo P2:$l; done")
        )
        .unwrap()
        .unwrap();
        ask!(
            rt,
            t.spawn,
            term_cmd(
                "next",
                "stty -echo; echo T2_READY; while IFS= read -r l; do echo T2:$l; done"
            )
        )
        .unwrap()
        .unwrap();
        drive(&rt, || {
            h.log
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "P2_READY"))
                && pty_text(&h.terminals).contains("T2_READY")
        });

        ask!(
            rt,
            p.input,
            p::Input {
                name: "keep".into(),
                line: Some("still-alive".into()),
            }
        )
        .unwrap()
        .unwrap();
        ask!(
            rt,
            p.input,
            p::Input {
                name: "next".into(),
                line: Some("second-ok".into()),
            }
        )
        .unwrap()
        .unwrap();
        ask!(
            rt,
            t.write,
            t::Write {
                name: "keep".into(),
                bytes: b"still-alive\n".to_vec(),
            }
        )
        .unwrap()
        .unwrap();
        ask!(
            rt,
            t.write,
            t::Write {
                name: "next".into(),
                bytes: b"second-ok\n".to_vec(),
            }
        )
        .unwrap()
        .unwrap();

        drive(&rt, || {
            let log = h.log.lock().unwrap();
            let has_p1 = log
                .iter()
                .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "P:still-alive"));
            let has_p2 = log
                .iter()
                .any(|e| matches!(&e.what, p::Output::Stdout(s) if s == "P2:second-ok"));
            let txt = pty_text(&h.terminals);
            has_p1 && has_p2 && txt.contains("T:still-alive") && txt.contains("T2:second-ok")
        });

        // Cleanly kill both `"keep"` and `"next"` and verify counts and empty families.
        assert!(ask!(rt, p.kill, p::Kill { name: "keep".into() }).unwrap());
        assert!(ask!(rt, p.kill, p::Kill { name: "next".into() }).unwrap());
        assert_eq!(
            ask!(rt, t.kill_wait, t::KillWait { name: "keep".into() }).unwrap(),
            t::KillWaitOutcome::Gone
        );
        assert_eq!(
            ask!(rt, t.kill_wait, t::KillWait { name: "next".into() }).unwrap(),
            t::KillWaitOutcome::Gone
        );
        drive(&rt, || {
            p.facts.get().unwrap().unwrap().running == 0
                && t.facts.get().unwrap().unwrap().running == 0
                && rt.family_keys(p.children).is_empty()
                && rt.family_keys(t.ptys).is_empty()
        });
        let pf = p.facts.get().unwrap().unwrap();
        let tf = t.facts.get().unwrap().unwrap();
        assert_eq!((pf.spawned, pf.running, pf.killed), (2, 0, 2));
        assert_eq!((tf.spawned, tf.running, tf.killed), (2, 0, 2));
        Ok(())
    })
    .unwrap();
    rt.remove(handle);
}

#[cfg(feature = "faults")]
#[test]
fn a_failed_run_write_preserves_credit_for_bytes_already_written() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(47);
    let h = Harness {
        max_write_queue: 4,
        ..Default::default()
    };
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    ask!(rt, t.spawn, term_cmd("x", "stty raw -echo; echo READY; exec cat"))
        .unwrap()
        .unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("READY"));
    let write = |bytes: &[u8]| t::Write {
        name: "x".into(),
        bytes: bytes.to_vec(),
    };
    ask!(rt, t.write, write(b"abcd")).unwrap().unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("abcd"));
    rt.fault_case(Plan::default().once("pty/RunWrite@1", Fault::Panic), || {
        assert!(matches!(ask!(rt, t.write, write(b"FAIL")), Err(CallError::Crashed(_))));
        Ok(())
    })
    .unwrap();
    assert_eq!(ask!(rt, t.write, write(b"efgh")), Ok(Ok(())));
    drive(&rt, || pty_text(&h.terminals).contains("abcdefgh"));
    assert!(!pty_text(&h.terminals).contains("FAIL"));
    rt.remove(handle);
}

#[cfg(feature = "faults")]
#[test]
fn a_failed_run_completion_does_not_leave_an_exited_child_live() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(48);
    let h = Harness::default();
    let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();
    let plan = Plan::default()
        .once("process/Ended@2", Fault::Panic)
        // Closing and Ended both fail once. Their retries are calls 2 and 4.
        .once("pty/RunNotice@1", Fault::Panic)
        .nth("pty/RunNotice@1", Fault::Panic, 3);
    let report = rt
        .fault_case(plan, || {
            ask!(rt, p.spawn, proc_cmd("x", "exit 0")).unwrap().unwrap();
            ask!(rt, t.spawn, term_cmd("y", "exit 0")).unwrap().unwrap();
            drive(&rt, || {
                h.log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e.what, p::Output::Exited(_)))
                    && h.terminals
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|e| matches!(e.what, t::PtyOutput::Exited(_)))
            });
            let done = drive_for(&rt, Duration::from_secs(2), || {
                p.facts.get().unwrap().unwrap().running == 0 && t.facts.get().unwrap().unwrap().running == 0
            });
            assert!(done, "processes: {:?}, ptys: {:?}", p.facts.get(), t.facts.get());
            assert!(rt.family_keys(p.children).is_empty());
            assert!(rt.family_keys(t.ptys).is_empty());
            Ok(())
        })
        .unwrap();
    assert_eq!(report.hits.len(), 3);
    rt.remove(handle);
}

#[cfg(feature = "faults")]
#[test]
fn a_failed_run_stop_keeps_admission_consistent() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(49);
    let h = Harness::default();
    let (handle, (p, _)) = rt.add(h.clone(), ()).unwrap();
    rt.fault_case(Plan::default().once("process/ForgetAll@1", Fault::Panic), || {
        assert!(ask!(rt, p.stop_all, p::StopAll { within_ms: 100 }).is_err());
        assert!(!p.facts.get().unwrap().unwrap().stopped);
        Ok(())
    })
    .unwrap();
    ask!(rt, p.spawn, proc_cmd("live", "exit 0")).unwrap().unwrap();
    drive(&rt, || p.facts.get().unwrap().unwrap().running == 0);
    assert_eq!(p.facts.get().unwrap().unwrap().exited_ok, 1);
    rt.remove(handle);
}

#[test]
fn long_names_fit_the_completion_path() {
    let rt = Runtime::stepped(50);
    let h = Harness {
        limit: Some(48 * 1024),
        ..Default::default()
    };
    let (handle, (p, t)) = rt.add(h.clone(), ()).unwrap();
    let name = "n".repeat(20 * 1024);
    ask!(rt, p.spawn, proc_cmd(&name, "exit 0")).unwrap().unwrap();
    ask!(rt, t.spawn, term_cmd(&name, "exit 0")).unwrap().unwrap();
    drive(&rt, || {
        h.log
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e.what, p::Output::Exited(_)))
            && h.terminals
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e.what, t::PtyOutput::Exited(_)))
    });
    rt.run_until_settled(10_000);
    assert_eq!(
        (
            p.facts.get().unwrap().unwrap().running,
            t.facts.get().unwrap().unwrap().running
        ),
        (0, 0)
    );
    rt.remove(handle);
}

#[test]
fn run_guard_handles_panicking_inheritance() {
    let rt = Runtime::stepped(66);
    let h = Harness {
        panic_inherits: true,
        ..Default::default()
    };
    let (_, (p, _)) = rt.add(h.clone(), ()).unwrap();
    for expected in 1..=2 {
        ask!(rt, p.spawn, proc_cmd("again", "exit 0")).unwrap().unwrap();
        rt.run_until_settled(10000);
        let facts = p.facts.get().unwrap().unwrap();
        assert_eq!(facts.running, 0);
        assert_eq!(facts.spawn_failed, expected);
        assert!(rt.family_keys(p.children).is_empty());
        assert!(matches!(
            h.log.lock().unwrap().last().unwrap().what,
            p::Output::SpawnFailed(_)
        ));
    }
}

#[cfg(feature = "faults")]
#[test]
fn run_guard_kills_even_if_a_row_handler_fails() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(45);
    let h = Harness::default();
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    ask!(rt, t.spawn, term_cmd("a", "echo ready; exec sleep 8"))
        .unwrap()
        .unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("ready"));
    // Hold the drain acknowledgement after the caller has its report. Removing
    // the plugin here must not post a second, abandoned outcome for this run.
    let plan = Plan::default().once("pty/Run@1", Fault::Panic).nth(
        "pty/RunWaitKill@1",
        Fault::Answer(Duration::from_secs(10)),
        2,
    );
    rt.fault_case(plan, || {
        let result = answer(
            &rt,
            t.kill_wait
                .ask_timeout(t::KillWait { name: "a".into() }, Duration::from_secs(1)),
        );
        assert_eq!(result, Ok(t::KillWaitOutcome::Gone));
        rt.run_until_settled(2_000);
        assert!(
            rt.fault_report()
                .hits
                .iter()
                .any(|hit| hit.target == "pty/RunWaitKill@1")
        );
        rt.remove(handle);
        Ok(())
    })
    .unwrap();
}

#[test]
fn run_guard_cancellation_is_not_evidence_of_exit() {
    let rt = Runtime::stepped(46);
    let h = Harness {
        kill_grace: Duration::from_millis(600),
        ..Default::default()
    };
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    ask!(rt, t.spawn, term_cmd("a", r#"trap "" HUP; echo ready; exec sleep 8"#))
        .unwrap()
        .unwrap();
    drive(&rt, || pty_text(&h.terminals).contains("ready"));
    let pid = h
        .terminals
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e.what {
            t::PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .unwrap();
    let wait = t.kill_wait.ask(t::KillWait { name: "a".into() });
    rt.run_until_settled(2000);
    assert!(rt.family_keys(t.ptys).is_empty());
    rt.remove(handle);
    let answer = answer(&rt, wait);
    let alive = !alive_in_sessions(&BTreeSet::from([pid])).is_empty();
    drive(&rt, || alive_in_sessions(&BTreeSet::from([pid])).is_empty());
    assert!(!alive || answer.is_err(), "child still alive after {answer:?}");
}

#[cfg(feature = "faults")]
#[test]
fn run_guard_refuses_resize_before_exit_is_retired() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(47);
    let h = Harness::default();
    let (handle, (_, t)) = rt.add(h.clone(), ()).unwrap();
    rt.fault_case(
        Plan::default().nth("pty/RunNotice@1", Fault::Wait(Duration::from_secs(10)), 2),
        || {
            ask!(rt, t.spawn, term_cmd("e", "exit 0")).unwrap().unwrap();
            drive(&rt, || {
                h.terminals
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| matches!(e.what, t::PtyOutput::Exited(_)))
            });
            assert_eq!(t.facts.get().unwrap().unwrap().running, 1);
            let result = ask!(
                rt,
                t.resize,
                t::Resize {
                    name: "e".into(),
                    size: t::PtySize { rows: 32, cols: 92 }
                }
            );
            assert!(matches!(result, Ok(Err(_))), "{result:?}");
            let _ = rt.advance_by(Duration::from_secs(10), 2000);
            drive(&rt, || t.facts.get().unwrap().unwrap().running == 0);
            Ok(())
        },
    )
    .unwrap();
    rt.remove(handle);
}
