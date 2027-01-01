//! Supervised child processes: ordered lossless output, exit as an event, kill on removal,
//! crash and outside-kill reporting without disturbing siblings, input, companions, and whole-tree
//! cleanup. On the stepped and the real runtime.

#![cfg(unix)]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use funga_stroma::{Config, In, Key, Plugin, Runtime, Setup, SetupError};
use funga_xylaria::{
    Base64File, Coming, Companion, Escort, Exit, INPUT_LINES, Input, Kill, Line, LineLimit, Output, Piece,
    ProcessEvent, Processes, ProcessesFace, Spawn, Spec, StopAll,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Log = Arc<Mutex<Vec<ProcessEvent>>>;

/// The owner: keeps every event it is given.
struct Owner {
    log: Log,
    companion: Option<Arc<dyn Companion>>,
}

impl Plugin for Owner {
    type Face = ProcessesFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ProcessesFace, SetupError> {
        let deliver = s.private_message::<ProcessEvent>(());
        let face = s.add(
            Processes {
                deliver,
                companion: self.companion,
                inherits: |name| !NOT_FOR_CHILDREN.iter().any(|not| name == *not),
            },
            "processes",
        )?;
        s.actor(keep, (deliver, self.log));
        Ok(face)
    }
}

fn keep(m: In<ProcessEvent>, log: Config<Log>) {
    log.lock().unwrap().push(m.into_inner());
}

fn sh(script: &str) -> Spec {
    Spec {
        argv: vec!["sh".into(), "-c".into(), script.into()],
        ..Spec::default()
    }
}

struct Rig {
    rt: Runtime,
    face: ProcessesFace,
    log: Log,
    handle: Option<funga_stroma::PluginHandle>,
}

impl Rig {
    fn new(rt: Runtime) -> Self {
        Self::with(rt, None)
    }

    fn with(rt: Runtime, companion: Option<Arc<dyn Companion>>) -> Self {
        let log = Log::default();
        let (handle, face) = rt
            .add(
                Owner {
                    log: log.clone(),
                    companion,
                },
                "owner",
            )
            .expect("owner");
        Rig {
            rt,
            face,
            log,
            handle: Some(handle),
        }
    }

    /// Let the runtime work (the children run on their own) until `done` or 20 s.
    fn until(&self, what: &str, done: impl Fn() -> bool) {
        let start = Instant::now();
        loop {
            if self.rt.is_stepped() {
                let _ = self.rt.run_until_settled(100_000);
            }
            if done() {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "timed out waiting for {what}; log: {:?}",
                self.events_tail()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn events_tail(&self) -> Vec<ProcessEvent> {
        let log = self.log.lock().unwrap();
        log.iter().rev().take(10).cloned().collect()
    }

    fn ask<T: Send + 'static>(&self, fut: impl Future<Output = T> + Send + 'static) -> T {
        self.rt
            .block_on(fut)
            .expect("the future could not finish on the runtime")
    }

    fn spawn(&self, name: &str, spec: Spec) {
        let spawn = self.face.spawn;
        let name = name.to_owned();
        let r = self.ask(async move { spawn.ask(Spawn { name, spec }).await });
        assert_eq!(r, Ok(Ok(())), "spawn refused");
    }

    fn of(&self, name: &str) -> Vec<Output> {
        let log = self.log.lock().unwrap();
        let mine: Vec<_> = log.iter().filter(|e| e.name == name).collect();
        for (i, e) in mine.iter().enumerate() {
            assert_eq!(e.seq, i as u64 + 1, "{name}: events out of order or missing");
        }
        mine.into_iter().map(|e| e.what.clone()).collect()
    }

    fn exited(&self, name: &str) -> Option<Exit> {
        self.of(name).into_iter().find_map(|o| match o {
            Output::Exited(e) => Some(e),
            _ => None,
        })
    }

    #[cfg(target_os = "linux")]
    fn members(&self) -> Vec<String> {
        let fam = self.face.children;
        self.ask(async move { fam.keys_limited(.., 100).await })
    }

    #[cfg(target_os = "linux")]
    fn facts(&self) -> funga_xylaria::ProcessFacts {
        self.face.facts.get().unwrap().unwrap()
    }

    /// Let things settle and wait until the member list is `want`.
    #[cfg(target_os = "linux")]
    fn members_become(&self, want: &[&str]) {
        let start = Instant::now();
        while self.members() != want {
            if self.rt.is_stepped() {
                let _ = self.rt.run_until_settled(100_000);
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "members {:?}, wanted {want:?}",
                self.members()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

#[cfg(target_os = "linux")]
fn stdout(outs: &[Output]) -> Vec<String> {
    outs.iter()
        .filter_map(|o| {
            if let Output::Stdout(l) = o {
                Some(l.clone())
            } else {
                None
            }
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn stderr(outs: &[Output]) -> Vec<String> {
    outs.iter()
        .filter_map(|o| {
            if let Output::Stderr(l) = o {
                Some(l.clone())
            } else {
                None
            }
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn pid_of(outs: &[Output]) -> u32 {
    outs.iter()
        .find_map(|o| {
            if let Output::Started { pid } = o {
                Some(*pid)
            } else {
                None
            }
        })
        .expect("started")
}

/// Whether `pid` is a live process (not gone, not a zombie).
#[cfg(target_os = "linux")]
fn alive(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => !stat.rsplit(')').next().unwrap_or("").trim_start().starts_with('Z'),
        Err(_) => false,
    }
}

/// Wait until `pid` is gone, stepping the runtime (a removed scope's tasks are dropped by it).
#[cfg(target_os = "linux")]
fn wait_dead(rt: &Runtime, pid: u32) {
    let start = Instant::now();
    while alive(pid) {
        if rt.is_stepped() {
            let _ = rt.run_until_settled(100_000);
        }
        assert!(start.elapsed() < Duration::from_secs(10), "process {pid} still alive");
        std::thread::sleep(Duration::from_millis(5));
    }
}

// Cases

#[cfg(target_os = "linux")]
fn lines_in_order_then_exit(rig: &Rig) {
    rig.spawn(
        "a",
        sh("for i in 1 2 3; do echo out$i; echo err$i >&2; done; printf tail; exit 3"),
    );
    rig.until("a's exit", || rig.exited("a").is_some());
    let outs = rig.of("a");
    assert!(matches!(outs.first(), Some(Output::Started { .. })), "{outs:?}");
    assert_eq!(stdout(&outs), ["out1", "out2", "out3", "tail"]);
    assert_eq!(stderr(&outs), ["err1", "err2", "err3"]);
    assert_eq!(
        outs.last(),
        Some(&Output::Exited(Exit {
            code: Some(3),
            signal: None
        })),
        "exit is the last event"
    );
    rig.members_become(&[]);
    let f = rig.facts();
    assert_eq!((f.spawned, f.running, f.exited_failed, f.exited_ok), (1, 0, 1, 0));
}

/// Which cargo sets for a test, so that there is something to inherit.
const NOT_FOR_CHILDREN: [&str; 2] = ["CARGO_PKG_NAME", "CARGO_PKG_VERSION"];

#[cfg(target_os = "linux")]
fn argv_env_cwd(rig: &Rig) {
    for name in NOT_FOR_CHILDREN {
        assert!(std::env::var_os(name).is_some(), "{name}");
    }
    let dir = std::env::temp_dir();
    let spec = Spec {
        argv: vec![
            "sh".into(),
            "-c".into(),
            "echo \"$1|$FUNGA_XYLARIA_VAR|${HOME-unset}|${CARGO_PKG_NAME-unset}|$CARGO_PKG_VERSION\"; pwd".into(),
            "sh".into(),
            "one arg".into(),
        ],
        cwd: Some(dir.display().to_string()),
        env: vec![
            ("FUNGA_XYLARIA_VAR".into(), "set".into()),
            ("CARGO_PKG_VERSION".into(), "given".into()),
        ],
        env_remove: vec!["HOME".into()],
        ..Spec::default()
    };
    rig.spawn("env", spec);
    rig.until("env's exit", || rig.exited("env").is_some());
    let outs = rig.of("env");
    let want_dir = dir.canonicalize().unwrap().display().to_string();
    assert_eq!(stdout(&outs), ["one arg|set|unset|unset|given".to_owned(), want_dir]);
    assert_eq!(
        rig.exited("env"),
        Some(Exit {
            code: Some(0),
            signal: None
        })
    );
}

#[cfg(target_os = "linux")]
fn refusals_and_spawn_failure(rig: &Rig) {
    let spawn = rig.face.spawn;
    let empty = rig.ask(async move {
        spawn
            .ask(Spawn {
                name: "e".into(),
                spec: Spec::default(),
            })
            .await
    });
    assert!(
        matches!(empty, Ok(Err(ref m)) if m.contains("argv is empty")),
        "{empty:?}"
    );

    rig.spawn(
        "missing",
        Spec {
            argv: vec!["/nonexistent/funga-xylaria-missing".into()],
            ..Spec::default()
        },
    );
    rig.until("the spawn failure", || {
        rig.of("missing").iter().any(|o| matches!(o, Output::SpawnFailed(_)))
    });
    assert_eq!(rig.of("missing").len(), 1, "nothing follows a spawn failure");
    rig.members_become(&[]);

    rig.spawn("twice", sh("sleep 5"));
    let spawn = rig.face.spawn;
    let again = rig.ask(async move {
        spawn
            .ask(Spawn {
                name: "twice".into(),
                spec: sh("true"),
            })
            .await
    });
    assert!(
        matches!(again, Ok(Err(ref m)) if m.contains("already running")),
        "{again:?}"
    );
    let kill = rig.face.kill;
    assert_eq!(
        rig.ask(async move { kill.ask(Kill { name: "twice".into() }).await }),
        Ok(true)
    );
}

/// One child crashes itself mid-output, another is killed from outside mid-output, while a
/// sibling keeps streaming. Each failure is an `Exited` with its signal and its member goes;
/// the sibling's stream is whole and in order; afterwards the sibling is killed by `Kill` and
/// its process is gone.
#[cfg(target_os = "linux")]
fn crash_and_outside_kill_mid_output(rig: &Rig) {
    let before = rig.facts();
    rig.spawn("sibling", sh("i=0; while :; do i=$((i+1)); echo $i; sleep 0.002; done"));
    rig.spawn("crasher", sh("echo before; echo more; kill -SEGV $$; echo never"));
    rig.spawn("victim", sh("i=0; while :; do i=$((i+1)); echo v$i; sleep 0.002; done"));

    rig.until("victim streaming", || stdout(&rig.of("victim")).len() >= 20);
    let victim_pid = pid_of(&rig.of("victim"));
    // `victim` is still held unreaped by its `Tree` and leads its own session (`sid == victim_pid`);
    // pin it with a pidfd and re-check its identity before sending SIGKILL.
    let ident = funga_xylaria::read_process_identity(victim_pid).expect("victim identity");
    assert_eq!(ident.sid, victim_pid);
    let rpid = rustix::process::Pid::from_raw(i32::try_from(victim_pid).unwrap()).unwrap();
    let pidfd = rustix::process::pidfd_open(rpid, rustix::process::PidfdFlags::empty()).unwrap();
    let fresh = funga_xylaria::read_process_identity(victim_pid).expect("victim still alive");
    assert_eq!(fresh, ident);
    rustix::process::pidfd_send_signal(&pidfd, rustix::process::Signal::KILL).unwrap();

    rig.until("both failures", || {
        rig.exited("crasher").is_some() && rig.exited("victim").is_some()
    });
    assert_eq!(
        rig.exited("crasher"),
        Some(Exit {
            code: None,
            signal: Some(11)
        })
    );
    assert_eq!(stdout(&rig.of("crasher")), ["before", "more"]);
    assert_eq!(
        rig.exited("victim"),
        Some(Exit {
            code: None,
            signal: Some(9)
        })
    );
    let v = stdout(&rig.of("victim"));
    assert!(
        v.iter().enumerate().all(|(i, l)| *l == format!("v{}", i + 1)),
        "victim's lines up to the kill are whole"
    );
    rig.members_become(&["sibling"]);

    // The sibling was not disturbed: still streaming, every line in order.
    let seen = stdout(&rig.of("sibling")).len();
    rig.until("the sibling to go on", || stdout(&rig.of("sibling")).len() >= seen + 20);
    let s = stdout(&rig.of("sibling"));
    assert!(
        s.iter().enumerate().all(|(i, l)| *l == (i + 1).to_string()),
        "sibling's lines in order, none lost"
    );
    assert_eq!(rig.exited("sibling"), None);

    let sibling_pid = pid_of(&rig.of("sibling"));
    let kill = rig.face.kill;
    assert_eq!(
        rig.ask(async move { kill.ask(Kill { name: "sibling".into() }).await }),
        Ok(true)
    );
    rig.members_become(&[]);
    wait_dead(&rig.rt, sibling_pid);
    let f = rig.facts();
    assert_eq!(
        (
            f.exited_failed - before.exited_failed,
            f.killed - before.killed,
            f.running
        ),
        (2, 1, 0),
        "{f:?}"
    );
}

/// A burst far larger than any mailbox reaches the owner whole and in order.
#[cfg(target_os = "linux")]
fn a_burst_is_delivered_whole(rig: &Rig) {
    rig.spawn("burst", sh("seq 1 20000"));
    rig.until("burst's exit", || rig.exited("burst").is_some());
    let got = stdout(&rig.of("burst"));
    assert_eq!(got.len(), 20000);
    assert!(got.iter().enumerate().all(|(i, l)| *l == (i + 1).to_string()));
}

/// Removing the plugin kills what it runs.
#[cfg(target_os = "linux")]
fn removal_kills_children(mut rig: Rig) {
    rig.spawn("long", sh("echo up; sleep 30"));
    rig.until("long started", || stdout(&rig.of("long")).len() == 1);
    let pid = pid_of(&rig.of("long"));
    assert!(alive(pid));
    rig.rt.remove(rig.handle.take().unwrap());
    wait_dead(&rig.rt, pid);
}

/// A child that closes stdout and keeps running is still read to its exit (stderr too); a line
/// longer than the bound is reported with its head and skipped, the stream goes on; an over-long
/// last line without a newline is reported the same way.
#[cfg(target_os = "linux")]
fn closed_stdout_and_long_lines(rig: &Rig) {
    rig.spawn("closer", sh("echo first; exec 1>&-; sleep 0.2; echo late >&2; exit 0"));
    rig.until("closer's exit", || rig.exited("closer").is_some());
    let outs = rig.of("closer");
    assert_eq!(
        (stdout(&outs), stderr(&outs)),
        (vec!["first".to_owned()], vec!["late".to_owned()])
    );
    assert_eq!(
        rig.exited("closer"),
        Some(Exit {
            code: Some(0),
            signal: None
        })
    );

    let mut spec = sh("echo short; printf '%0100d\\n' 7; echo after; printf '%0090d' 8");
    spec.max_line = 32;
    rig.spawn("longlines", spec);
    rig.until("longlines exit", || rig.exited("longlines").is_some());
    let outs = rig.of("longlines");
    let too_long: Vec<_> = outs
        .iter()
        .filter_map(|o| {
            if let Output::LineTooLong {
                stderr,
                head,
                limit,
                why,
            } = o
            {
                Some((*stderr, head.clone(), *limit, *why))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(stdout(&outs), ["short", "after"], "{outs:?}");
    assert_eq!(
        too_long,
        vec![
            (false, "0".repeat(64), 32, LineLimit::Spec),
            (false, "0".repeat(64), 32, LineLimit::Spec),
        ],
        "{outs:?}"
    );
}

/// A `Kill` that reaches the registry before the `Spawn` of the same name (a cancel that overtook
/// the start) means the child never runs: the spawn is refused.
#[cfg(target_os = "linux")]
fn kill_before_spawn_means_never_run(rig: &Rig) {
    let kill = rig.face.kill;
    assert_eq!(
        rig.ask(async move { kill.ask(Kill { name: "early".into() }).await }),
        Ok(false),
        "nothing to kill yet"
    );
    let spawn = rig.face.spawn;
    let r = rig.ask(async move {
        spawn
            .ask(Spawn {
                name: "early".into(),
                spec: sh("echo ran"),
            })
            .await
    });
    assert!(
        matches!(r, Ok(Err(ref m)) if m.contains("killed before it started")),
        "{r:?}"
    );
    rig.members_become(&[]);
    assert!(
        rig.of("early").is_empty(),
        "a child killed before its start must not run"
    );
    // The marker is used once: the name can be run again later.
    rig.spawn("early", sh("echo ran"));
    rig.until("early's exit", || rig.exited("early").is_some());
}

/// The pids a script printed, one a line.
#[cfg(target_os = "linux")]
fn pids(rig: &Rig, name: &str, n: usize) -> Vec<u32> {
    rig.until("the pids", || stdout(&rig.of(name)).len() >= n);
    stdout(&rig.of(name))
        .iter()
        .map(|l| l.trim().parse().expect("a pid"))
        .collect()
}

/// A child, a background job of it, a shell it started in a session of its own with a job of that,
/// and one that ignores SIGTERM.
#[cfg(target_os = "linux")]
const FAMILY: &str = "echo $$; sleep 300 & echo $!; \
    setsid sh -c 'echo $$; sleep 301 & echo $!; wait' & \
    (trap '' TERM HUP; exec sh -c 'echo $$; while :; do sleep 0.2; done') & wait";

/// A kill ends everything the child started, also in a session of its own and also what ignores
/// the first signal.
#[cfg(target_os = "linux")]
fn a_kill_ends_what_the_child_started(rig: &Rig) {
    rig.spawn("family", sh(FAMILY));
    let all = pids(rig, "family", 5);
    assert!(all.iter().all(|p| alive(*p)), "{all:?}");
    let kill = rig.face.kill;
    assert_eq!(
        rig.ask(async move { kill.ask(Kill { name: "family".into() }).await }),
        Ok(true)
    );
    for p in all {
        wait_dead(&rig.rt, p);
    }
}

/// What a child leaves running when it ends by itself is not touched.
#[cfg(target_os = "linux")]
fn an_ordinary_exit_leaves_background_jobs(rig: &Rig) {
    rig.spawn("starter", sh("sleep 300 >/dev/null 2>&1 & echo $!"));
    rig.until("starter's exit", || rig.exited("starter").is_some());
    rig.members_become(&[]);
    let starter_pid = pid_of(&rig.of("starter"));
    let job = pids(rig, "starter", 1)[0];
    std::thread::sleep(Duration::from_millis(100));
    assert!(alive(job), "a job left behind on purpose was ended");
    assert_eq!(
        funga_xylaria::read_process_identity(job).map(|i| i.sid),
        Some(starter_pid)
    );
    let rep = funga_xylaria::end_session(starter_pid, None, Duration::from_millis(200));
    assert!(rep.still_alive.is_empty(), "bg cleanup failed: {rep:?}");
    wait_dead(&rig.rt, job);
}

/// A directory of this run's own, and the live processes working in it.
#[cfg(target_os = "linux")]
fn own_dir(what: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("xylaria-{what}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

#[cfg(target_os = "linux")]
fn working_in(dir: &std::path::Path) -> Vec<u32> {
    let pids = std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse().ok());
    pids.filter(|p| alive(*p) && std::fs::read_link(format!("/proc/{p}/cwd")).is_ok_and(|cwd| cwd == dir))
        .collect()
}

/// A child that is just being started counts, so `StopAll` does not say 0 over its head.
#[cfg(target_os = "linux")]
fn stop_all_does_not_miss_a_child_just_starting() {
    let dir = own_dir("starting");
    // One child at a time: a second one would keep `StopAll` waiting and hide that the first was missed.
    for round in 0..40u64 {
        let rig = Rig::new(Runtime::builder().native_workers(2).build());
        let (spawn, stop) = (rig.face.spawn, rig.face.stop_all);
        let spec = Spec {
            cwd: Some(dir.display().to_string()),
            ..sh("trap 'exit' TERM; while :; do sleep 0.05; done")
        };
        let left = rig.ask(async move {
            spawn.ask(Spawn { name: "s".into(), spec }).await.unwrap().unwrap();
            funga_stroma::sleep(Duration::from_micros(round % 8 * 50))
                .await
                .unwrap();
            stop.ask(StopAll { within_ms: 10_000 }).await
        });
        assert_eq!((left, working_in(&dir)), (Ok(0), vec![]), "round {round}");
    }
    let _ = std::fs::remove_dir(&dir);
}

/// A child that is writing when it is killed is not lost to the closed pipe before what it
/// started has been found.
#[cfg(target_os = "linux")]
fn a_noisy_child_takes_its_detached_jobs_along() {
    let dir = own_dir("noisy");
    for round in 0..5 {
        let rig = Rig::new(Runtime::builder().native_workers(2).build());
        let spec = Spec {
            cwd: Some(dir.display().to_string()),
            ..sh("setsid sleep 302 >/dev/null 2>&1 & while :; do echo x; done")
        };
        rig.spawn("noisy", spec);
        rig.until("the detached job", || {
            working_in(&dir).len() >= 2 && stdout(&rig.of("noisy")).len() > 100
        });
        let stop = rig.face.stop_all;
        let left = rig.ask(async move { stop.ask(StopAll { within_ms: 10_000 }).await });
        assert_eq!((left, working_in(&dir)), (Ok(0), vec![]), "round {round}");
    }
    let _ = std::fs::remove_dir(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn stop_all_and_children_just_starting() {
    stop_all_does_not_miss_a_child_just_starting();
}

#[cfg(target_os = "linux")]
#[test]
fn stop_all_and_a_noisy_child() {
    a_noisy_child_takes_its_detached_jobs_along();
}

/// `StopAll` replies when everything is gone, and nothing starts after it.
#[cfg(target_os = "linux")]
fn stop_all_waits_and_refuses_later_ones(rig: Rig) {
    rig.spawn("one", sh(FAMILY));
    rig.spawn("two", sh("echo $$; exec sleep 300"));
    let all = [pids(&rig, "one", 5), pids(&rig, "two", 1)].concat();
    let stop = rig.face.stop_all;
    assert_eq!(
        rig.ask(async move { stop.ask(StopAll { within_ms: 10_000 }).await }),
        Ok(0)
    );
    let left: Vec<_> = all.iter().filter(|p| alive(**p)).collect();
    assert!(left.is_empty(), "still running after StopAll's reply: {left:?}");
    let spawn = rig.face.spawn;
    let r = rig.ask(async move {
        spawn
            .ask(Spawn {
                name: "late".into(),
                spec: sh("echo ran"),
            })
            .await
    });
    assert!(matches!(r, Ok(Err(ref m)) if m.contains("stopping")), "{r:?}");
    assert_eq!(rig.facts().running, 0);
}

#[cfg(target_os = "linux")]
fn all(make: impl Fn() -> Runtime) {
    let rig = Rig::new(make());
    lines_in_order_then_exit(&rig);
    argv_env_cwd(&rig);
    refusals_and_spawn_failure(&rig);
    crash_and_outside_kill_mid_output(&rig);
    a_burst_is_delivered_whole(&rig);
    closed_stdout_and_long_lines(&rig);
    kill_before_spawn_means_never_run(&rig);
    a_kill_ends_what_the_child_started(&rig);
    an_ordinary_exit_leaves_background_jobs(&rig);
    removal_kills_children(rig);
}

#[cfg(target_os = "linux")]
#[test]
fn processes_on_the_stepped_runtime() {
    all(|| Runtime::stepped(12));
}

#[cfg(target_os = "linux")]
#[test]
fn processes_on_the_real_runtime() {
    all(|| Runtime::builder().native_workers(2).build());
}

/// On the real runtime only: a stepped one cannot wait for the outside world inside one ask.
#[cfg(target_os = "linux")]
#[test]
fn stop_all() {
    let real = || Runtime::builder().native_workers(2).build();
    stop_all_waits_and_refuses_later_ones(Rig::new(real()));
    let idle = Rig::new(Runtime::stepped(13));
    let stop = idle.face.stop_all;
    assert_eq!(
        idle.ask(async move { stop.ask(StopAll { within_ms: 1 }).await }),
        Ok(0),
        "nothing to wait for"
    );
}

/// The runtime is dropped with a child running: its guard, dropped on the runtime's last thread when no task runs any more,
/// ends it all the same. It does that off the runtime's threads, so `end_watch` does not wait for the child's grace.
#[cfg(target_os = "linux")]
#[test]
fn a_dropped_runtime_ends_its_children() {
    for stepped in [false, true] {
        let rt = if stepped {
            Runtime::stepped(14)
        } else {
            Runtime::builder().native_workers(2).build()
        };
        let rig = Rig::new(rt);
        rig.spawn("family", sh(FAMILY));
        let all = pids(&rig, "family", 5);
        assert!(all.iter().all(|p| alive(*p)), "{all:?}");
        let Rig { rt, .. } = rig;
        let (end, start) = (rt.end_watch(), Instant::now());
        drop(rt);
        assert!(end.wait(Duration::from_secs(10)), "{end:?}");
        while let Some(p) = all.iter().find(|p| alive(**p)) {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "process {p} still alive (stepped: {stepped})"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// A conversation: each line of the child's is answered on its input, and the end of its input is the last word.
#[test]
fn a_child_with_an_input_hears_what_it_is_told_and_then_the_end() {
    for rt in [Runtime::stepped(31), Runtime::builder().native_workers(2).build()] {
        let rig = Rig::new(rt);
        let (spawn, input) = (rig.face.spawn, rig.face.input);
        let say = move |line: Option<&str>| {
            input.ask(Input {
                name: "a".into(),
                line: line.map(Into::into),
            })
        };
        // Right behind the spawn, as somebody does who does not wait for its start.
        let spec = Spec {
            input: true,
            ..sh("while IFS= read -r l; do echo \"heard $l\"; done; echo over")
        };
        rig.ask(async move {
            spawn.ask(Spawn { name: "a".into(), spec }).await.unwrap().unwrap();
            say(Some("one two")).await.unwrap().unwrap();
            say(Some("ü \\ \"")).await.unwrap().unwrap();
        });
        let lines = || {
            rig.of("a")
                .into_iter()
                .filter_map(|o| if let Output::Stdout(l) = o { Some(l) } else { None })
                .collect::<Vec<_>>()
        };
        rig.until("two answers", || lines().len() == 2);
        rig.ask(async move {
            say(Some("three")).await.unwrap().unwrap();
            say(None).await.unwrap().unwrap();
            // Nothing behind the end.
            assert!(say(Some("four")).await.unwrap().unwrap_err().contains("nobody reads"));
        });
        rig.until("its end", || rig.exited("a").is_some());
        assert_eq!(lines(), ["heard one two", "heard ü \\ \"", "heard three", "over"]);
        assert!(rig.ask(async move { say(None).await }).unwrap().is_err(), "it is gone");
    }
}

/// A file goes into a line where it stands, as it is when it is written; whatever is not as it was expected is another text.
#[test]
fn a_file_is_part_of_a_line() {
    let rig = Rig::new(Runtime::builder().native_workers(2).build());
    let dir = std::env::temp_dir().join(format!("xylaria-piece-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    // Every byte, and far more than a pipe holds.
    let bytes: Vec<u8> = (0..3_000_000u32).map(|n| (n % 251) as u8).collect();
    std::fs::write(dir.join("large"), &bytes).unwrap();
    std::fs::write(dir.join("one"), [0u8]).unwrap();
    let file = |name: &str, begins: &[&[u8]], max_bytes: u64| {
        Piece::File(Base64File {
            path: dir.join(name).display().to_string(),
            before: "<".into(),
            after: ">".into(),
            begins: begins.iter().map(|b| b.to_vec()).collect(),
            max_bytes,
            otherwise: format!("({name})"),
        })
    };
    let all = bytes.len() as u64;
    let line = Line(vec![
        Piece::Text("a ".into()),
        file("one", &[], 1),
        file("large", &[b"no", &[0, 1, 2]], all),
        file("large", &[], all - 1),
        file("large", &[b"no"], all),
        file("not there", &[], 1),
        file(".", &[], all),
        Piece::Text(" z".into()),
    ]);
    let (spawn, input) = (rig.face.spawn, rig.face.input);
    let spec = Spec {
        input: true,
        ..sh("cat")
    };
    rig.ask(async move {
        spawn.ask(Spawn { name: "a".into(), spec }).await.unwrap().unwrap();
        input
            .ask(Input {
                name: "a".into(),
                line: Some(line),
            })
            .await
            .unwrap()
            .unwrap();
        input
            .ask(Input {
                name: "a".into(),
                line: Some("next".into()),
            })
            .await
            .unwrap()
            .unwrap();
        input
            .ask(Input {
                name: "a".into(),
                line: None,
            })
            .await
            .unwrap()
            .unwrap();
    });
    rig.until("its end", || rig.exited("a").is_some());
    let lines: Vec<_> = rig
        .of("a")
        .into_iter()
        .filter_map(|o| if let Output::Stdout(l) = o { Some(l) } else { None })
        .collect();
    let whole = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
    assert_eq!(lines.len(), 2);
    assert!(
        lines[0] == format!("a <AA==><{whole}>(large)(large)(not there)(.) z"),
        "{} bytes",
        lines[0].len()
    );
    assert_eq!(lines[1], "next");
    std::fs::remove_dir_all(dir).unwrap();
}

/// A child is started by another worker as soon as it is seen that there is one. Its input has to be there by then: one that starts without it sees the end of it
/// at once, and what it was told is lost.
#[test]
fn a_child_never_starts_without_its_input() {
    let rig = Rig::new(Runtime::builder().native_workers(4).build());
    let (spawn, input) = (rig.face.spawn, rig.face.input);
    let name = |n: usize| format!("c{n}");
    for round in 0..50 {
        let all = round * 16..(round + 1) * 16;
        for n in all.clone() {
            let spec = Spec {
                input: true,
                ..sh("IFS= read -r l && echo \"heard $l\" || echo nothing")
            };
            rig.ask(async move {
                spawn.ask(Spawn { name: name(n), spec }).await.unwrap().unwrap();
                // It may have ended already, which is what must not be.
                let _ = input
                    .ask(Input {
                        name: name(n),
                        line: Some("it".into()),
                    })
                    .await
                    .unwrap();
            });
        }
        rig.until("all have ended", || all.clone().all(|n| rig.exited(&name(n)).is_some()));
        for n in all {
            assert!(
                rig.of(&name(n)).contains(&Output::Stdout("heard it".into())),
                "child {n}: {:?}",
                rig.of(&name(n))
            );
        }
    }
}

/// What goes with a child is there before it starts, and is gone by the time anybody hears that it has ended, whether by itself, killed, or never begun.
#[test]
fn a_companion_comes_and_goes_with_its_child() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Here(Arc<AtomicUsize>);
    impl Drop for Here {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    struct Friend(Arc<AtomicUsize>);
    impl Companion for Friend {
        fn come(&self, name: String, whom: String) -> Coming {
            let here = self.0.clone();
            Box::pin(async move {
                here.fetch_add(1, Ordering::SeqCst);
                (whom != "nobody").then(|| Escort {
                    arguments: vec![name, whom],
                    env: vec![("WITH".into(), "it".into())],
                    kept: Box::new(Here(here)),
                })
            })
        }
    }
    let here = Arc::<AtomicUsize>::default();
    let rig = Rig::with(
        Runtime::builder().native_workers(2).build(),
        Some(Arc::new(Friend(here.clone()))),
    );
    let of = |whom: &str, spec: Spec| Spec {
        companion: Some(whom.into()),
        ..spec
    };
    let count = || here.load(Ordering::SeqCst);
    let echo = Spec {
        argv: ["sh", "-c", "echo $1 $2 $WITH", "sh"].map(String::from).to_vec(),
        ..Spec::default()
    };
    rig.spawn("a", of("x", echo.clone()));
    rig.until("its end", || rig.exited("a").is_some());
    assert_eq!(
        (rig.of("a").contains(&Output::Stdout("a x it".into())), count()),
        (true, 0)
    );
    rig.spawn("alone", echo);
    rig.until("its end", || rig.exited("alone").is_some());
    assert_eq!(
        (rig.of("alone").contains(&Output::Stdout("".into())), count()),
        (true, 0),
        "it was not asked for"
    );
    rig.spawn("b", of("x", sh("sleep 60")));
    rig.until("it runs", || !rig.of("b").is_empty());
    assert_eq!(count(), 1);
    let kill = rig.face.kill;
    assert!(
        rig.ask(async move { kill.ask(Kill { name: "b".into() }).await })
            .unwrap()
    );
    rig.until("it has gone with the one that was killed", || count() == 0);
    rig.spawn(
        "c",
        of(
            "x",
            Spec {
                argv: vec!["/not/there".into()],
                ..Spec::default()
            },
        ),
    );
    rig.until("it could not start", || {
        rig.of("c").iter().any(|o| matches!(o, Output::SpawnFailed(_)))
    });
    assert_eq!(count(), 0);
}

/// Neither who does not read, nor who has closed its input, nor who never had one holds anybody up or grows without end.
#[test]
fn a_child_that_does_not_read_refuses_the_next_line() {
    let rig = Rig::new(Runtime::builder().native_workers(2).build());
    let input = rig.face.input;
    let say = move |name: &'static str, line: String| {
        input.ask(Input {
            name: name.into(),
            line: Some(line.into()),
        })
    };
    rig.spawn(
        "deaf",
        Spec {
            input: true,
            ..sh("sleep 60")
        },
    );
    rig.spawn(
        "closed",
        Spec {
            input: true,
            ..sh("exec 0<&-; echo closed; sleep 60")
        },
    );
    rig.spawn("none", sh("cat; echo end; sleep 60"));
    rig.until("both", || rig.of("closed").len() == 2 && rig.of("none").len() == 2);
    let accepted = rig.ask(async move {
        let mut n = 0;
        while say("deaf", "x".repeat(100_000)).await.unwrap().is_ok() {
            n += 1;
        }
        n
    });
    // What fits into the pipe and the one that is being written are on top.
    assert!((INPUT_LINES..INPUT_LINES + 4).contains(&accepted), "{accepted}");
    assert!(rig.ask(async move { say("none", "x".into()).await }).unwrap().is_err());
    rig.until("the closed one refuses", || {
        rig.ask(async move { say("closed", "x".into()).await })
            .unwrap()
            .is_err()
    });
    let kill = rig.face.kill;
    for name in ["deaf", "closed", "none"] {
        assert!(
            rig.ask(async move { kill.ask(Kill { name: name.into() }).await })
                .unwrap()
        );
    }
    assert!(rig.ask(async move { say("deaf", "x".into()).await }).unwrap().is_err());
    let stop = rig.face.stop_all;
    assert_eq!(
        rig.ask(async move { stop.ask(StopAll { within_ms: 10_000 }).await }),
        Ok(0)
    );
}

#[cfg(all(feature = "faults", target_os = "linux"))]
#[test]
fn fault_sweep_a_slow_owner_gets_all_output_before_exit() {
    use funga_stroma::faults::{Fault, Plan, sweep};
    let plan = Plan::default().one_in("process/Event@3", Fault::Wait(Duration::from_millis(5)), 1, 3);
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(4, |s| s.parse().unwrap()),
        [plan],
        |rt| {
            let rig = Rig::new(rt.clone());
            rig.spawn("a", sh("printf 'one\\ntwo\\n'"));
            rig.until("delayed output", || {
                rt.advance_by(Duration::from_millis(5), 10000);
                rig.exited("a").is_some()
            });
            assert_eq!(stdout(&rig.of("a")), ["one", "two"]);
            assert!(matches!(rig.of("a").last(), Some(Output::Exited(_))));
            assert_eq!(rt.fault_report().hits.len(), 3);
            rig.members_become(&[]);
            Ok(())
        },
    )
    .unwrap();
}

/// After `StopAll`, `Input` to a previously running child must be refused (both lines and
/// EOF) and must not queue lines nobody will ever read.
#[cfg(target_os = "linux")]
#[test]
fn stop_all_forgets_inputs_and_refuses_later_input() {
    // Deterministic stepped runs across several seeds.
    for seed in 1..=6u64 {
        let rig = Rig::new(Runtime::stepped(seed));
        rig.spawn(
            "a",
            Spec {
                input: true,
                ..sh("echo up; cat")
            },
        );
        rig.until("a up", || stdout(&rig.of("a")) == ["up"]);
        let pid = pid_of(&rig.of("a"));
        let (input, stop) = (rig.face.input, rig.face.stop_all);
        stop.try_send(StopAll { within_ms: 10_000 }).unwrap();
        rig.until("host stopped", || rig.facts().stopped && rig.members().is_empty());
        wait_dead(&rig.rt, pid);
        let (line_res, eof_res) = rig.ask(async move {
            let r1 = input
                .ask(Input {
                    name: "a".into(),
                    line: Some("after stop".into()),
                })
                .await
                .unwrap();
            let r2 = input
                .ask(Input {
                    name: "a".into(),
                    line: None,
                })
                .await
                .unwrap();
            (r1, r2)
        });
        assert!(
            line_res.is_err(),
            "seed {seed}: line after StopAll must be refused: {line_res:?}"
        );
        assert!(
            eof_res.is_err(),
            "seed {seed}: EOF after StopAll must be refused: {eof_res:?}"
        );
        assert_eq!(rig.facts().running, 0);
        assert!(rig.members().is_empty());
    }

    // Real multi-threaded runtime with a genuinely running child reading stdin.
    let rig = Rig::new(Runtime::builder().native_workers(2).build());
    rig.spawn(
        "live",
        Spec {
            input: true,
            ..sh("echo ready; cat")
        },
    );
    rig.until("live ready", || stdout(&rig.of("live")).len() == 1);
    let pid = pid_of(&rig.of("live"));
    let (stop, input) = (rig.face.stop_all, rig.face.input);
    let (left, line_res, eof_res) = rig.ask(async move {
        let left = stop.ask(StopAll { within_ms: 10_000 }).await;
        let r1 = input
            .ask(Input {
                name: "live".into(),
                line: Some("ghost".into()),
            })
            .await
            .unwrap();
        let r2 = input
            .ask(Input {
                name: "live".into(),
                line: None,
            })
            .await
            .unwrap();
        (left, r1, r2)
    });
    assert_eq!(left, Ok(0));
    assert!(!alive(pid), "stopped process {pid} still alive");
    assert!(line_res.is_err(), "line after StopAll must be refused: {line_res:?}");
    assert!(eof_res.is_err(), "EOF after StopAll must be refused: {eof_res:?}");
    assert_eq!(rig.facts().running, 0);
    assert!(rig.members().is_empty());
}

/// Rapid `Kill` + `Spawn` of the same name before the child mounts must tear down the
/// old task, start the new task with its own input channel, ignore any stale `Ended` from the old
/// run, and keep `killed_before_start` free of duplicate tombstones.
#[cfg(target_os = "linux")]
fn rapid_kill_and_respawn_same_name_on(make: impl Fn() -> Runtime) {
    let rig = Rig::new(make());

    // Sub-case A: Kill then immediately Spawn the same name with `input: true`, plus send Input.
    rig.spawn(
        "reuse",
        Spec {
            input: true,
            ..sh("echo GEN1_UP; sleep 8")
        },
    );
    rig.until("gen1 started", || {
        rig.log
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.name == "reuse" && matches!(&e.what, Output::Stdout(s) if s == "GEN1_UP"))
    });
    let pid1 = rig
        .log
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| (e.name == "reuse").then_some(&e.what))
        .and_then(|w| match w {
            Output::Started { pid } => Some(*pid),
            _ => None,
        })
        .expect("gen1 pid");

    let (kill, spawn, input) = (rig.face.kill, rig.face.spawn, rig.face.input);
    // Queue `Kill` and `Spawn` back-to-back with `start_ask` before awaiting either so `on_kill`
    // and `on_spawn` execute consecutively without letting `for_each_in` observe the gap in between.
    rig.ask(async move {
        let k = kill.start_ask(Kill { name: "reuse".into() }).await.unwrap();
        let s = spawn
            .start_ask(Spawn {
                name: "reuse".into(),
                spec: Spec {
                    input: true,
                    ..sh("IFS= read -r l && echo \"GEN2:$l\" || echo GEN2_EOF; exit 0")
                },
            })
            .await
            .unwrap();
        assert_eq!(k.await, Ok(true));
        assert_eq!(s.await, Ok(Ok(())));
        assert_eq!(
            input
                .ask(Input {
                    name: "reuse".into(),
                    line: Some("fresh".into()),
                })
                .await,
            Ok(Ok(()))
        );
    });

    // Wait up to 4 s so a broken build fails promptly instead of hanging 20 s.
    let start = Instant::now();
    let mut gen2_ok = false;
    while start.elapsed() < Duration::from_secs(4) {
        if rig.rt.is_stepped() {
            let _ = rig.rt.run_until_settled(100_000);
        }
        let log = rig.log.lock().unwrap();
        let saw_gen2 = log
            .iter()
            .any(|e| e.name == "reuse" && matches!(&e.what, Output::Stdout(s) if s == "GEN2:fresh"));
        let saw_exit0 = log.iter().any(|e| {
            e.name == "reuse"
                && matches!(
                    e.what,
                    Output::Exited(Exit {
                        code: Some(0),
                        signal: None
                    })
                )
        });
        drop(log);
        if saw_gen2 && saw_exit0 && rig.members().is_empty() {
            gen2_ok = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    if !gen2_ok {
        let members = rig.members();
        let facts = rig.facts();
        let log = rig.events_tail();
        let kill = rig.face.kill;
        let _ = rig.ask(async move { kill.ask(Kill { name: "reuse".into() }).await });
        wait_dead(&rig.rt, pid1);
        panic!(
            "gen2 did not start/complete after rapid Kill+Spawn; log: {log:?}, members: {members:?}, facts: {facts:?}"
        );
    }
    wait_dead(&rig.rt, pid1);
    assert_eq!(rig.facts().running, 0);

    // Sub-case B: gen1 is still alive when `Input` releases it to exit, followed immediately by
    // `Kill` + `Spawn` of long-lived gen2; stale gen1 `Ended` must NOT remove gen2.
    rig.spawn(
        "fast",
        Spec {
            input: true,
            ..sh("echo FAST1; IFS= read -r _; exit 0")
        },
    );
    rig.until("fast1 started", || {
        rig.log
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.name == "fast" && matches!(&e.what, Output::Stdout(s) if s == "FAST1"))
    });
    let is_stepped = rig.rt.is_stepped();
    let (input, kill, spawn) = (rig.face.input, rig.face.kill, rig.face.spawn);
    rig.ask(async move {
        // Deliver `Input` to gen1's per-run feed actor first so gen1 is released to exit, then
        // pipeline `Kill` + `Spawn` of gen2 immediately so stale gen1 `Ended` races gen2.
        assert_eq!(
            input
                .ask(Input {
                    name: "fast".into(),
                    line: Some("go".into()),
                })
                .await,
            Ok(Ok(()))
        );
        let k = kill.start_ask(Kill { name: "fast".into() }).await.unwrap();
        let s = spawn
            .start_ask(Spawn {
                name: "fast".into(),
                spec: sh("echo FAST2_UP; sleep 8"),
            })
            .await
            .unwrap();
        let killed = k.await.unwrap();
        let spawned = s.await.unwrap();
        if is_stepped {
            assert!(killed, "stepped mode must kill gen1 before its Ended arrives");
            assert_eq!(spawned, Ok(()));
        } else if killed {
            assert_eq!(spawned, Ok(()));
        } else {
            // Under load on real workers, gen1 may exit and run `on_ended` between `Input` and
            // `Kill`; `Kill` then marks `killed_before_start` once, refusing the first `Spawn` and
            // allowing the next one.
            assert!(
                matches!(spawned, Err(ref m) if m.contains("killed before it started")),
                "{spawned:?}"
            );
            assert_eq!(
                spawn
                    .ask(Spawn {
                        name: "fast".into(),
                        spec: sh("echo FAST2_UP; sleep 8"),
                    })
                    .await,
                Ok(Ok(()))
            );
        }
    });
    rig.until("fast2 started", || {
        rig.log
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.name == "fast" && matches!(&e.what, Output::Stdout(s) if s == "FAST2_UP"))
    });
    // Let any late gen1 events/Ended drain, then confirm gen2 is still registered.
    std::thread::sleep(Duration::from_millis(50));
    if rig.rt.is_stepped() {
        let _ = rig.rt.run_until_settled(100_000);
    }
    assert_eq!(rig.members(), vec!["fast"]);
    assert_eq!(rig.facts().running, 1);
    let pids_fast: Vec<u32> = rig
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.name == "fast")
        .filter_map(|e| match e.what {
            Output::Started { pid } => Some(pid),
            _ => None,
        })
        .collect();
    let kill = rig.face.kill;
    assert_eq!(
        rig.ask(async move { kill.ask(Kill { name: "fast".into() }).await }),
        Ok(true)
    );
    rig.members_become(&[]);
    for p in pids_fast {
        wait_dead(&rig.rt, p);
    }

    // Sub-case C: duplicate early kills for the same name must not leave a second tombstone.
    let (kill, spawn) = (rig.face.kill, rig.face.spawn);
    rig.ask(async move {
        assert_eq!(
            kill.ask(Kill {
                name: "dup_early".into()
            })
            .await,
            Ok(false)
        );
        assert_eq!(
            kill.ask(Kill {
                name: "dup_early".into()
            })
            .await,
            Ok(false)
        );
        let first = spawn
            .ask(Spawn {
                name: "dup_early".into(),
                spec: sh("echo nope"),
            })
            .await
            .unwrap();
        assert!(first.is_err(), "first spawn after early kill must be refused");
        let second = spawn
            .ask(Spawn {
                name: "dup_early".into(),
                spec: sh("echo ok_after_one_refusal"),
            })
            .await
            .unwrap();
        assert_eq!(second, Ok(()), "second spawn must not be killed by duplicate tombstone");
    });
    rig.until("dup_early second run exit", || rig.exited("dup_early").is_some());
    assert_eq!(stdout(&rig.of("dup_early")), ["ok_after_one_refusal"]);
    rig.members_become(&[]);
}

#[cfg(target_os = "linux")]
#[test]
fn rapid_kill_and_respawn_same_name_stepped() {
    for seed in 1..=6u64 {
        rapid_kill_and_respawn_same_name_on(|| Runtime::stepped(seed));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn rapid_kill_and_respawn_same_name_real() {
    rapid_kill_and_respawn_same_name_on(|| Runtime::builder().native_workers(2).build());
}

/// An output line larger than the receiver's `ProcessEvent` byte budget must not wedge the
/// registry; it is reported as `Output::LineTooLong`, the child keeps running, and when delivery is
/// impossible (impossibly small queue or removed receiver) the child is truly ended before `Ended`
/// frees its name and decrements `running`.
#[cfg(target_os = "linux")]
struct BoundedOwner {
    log: Log,
    queue: funga_stroma::Queue,
}

#[cfg(target_os = "linux")]
impl Plugin for BoundedOwner {
    type Face = ProcessesFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ProcessesFace, SetupError> {
        let deliver = s.private_message_with::<ProcessEvent>((), self.queue);
        let face = s.add(
            Processes {
                deliver,
                companion: None,
                inherits: |_| true,
            },
            "processes",
        )?;
        s.actor(keep, (deliver, self.log));
        Ok(face)
    }
}

#[cfg(target_os = "linux")]
fn undeliverable_line_and_gone_receiver_on(make: impl Fn() -> Runtime) {
    // Part A: 1 KiB per-message receiver budget with default `Spec::max_line` (64 MiB).
    // Child prints one line far over 1024 bytes (2000 B) and one right on the encoded byte
    // boundary (1010 B raw -> >1024 B encoded, guaranteed to trigger `TooLarge` on `deliver.send`),
    // bracketed by normal lines. Both must become `Output::LineTooLong` with `limit == 1024`,
    // `seq` stays contiguous, child finishes normally, and `running` returns to 0.
    {
        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                BoundedOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue {
                        places: 64,
                        bytes: 64 * 1024,
                    },
                },
                "bounded",
            )
            .expect("bounded owner");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn(
            "big",
            sh("echo before; printf '%02000d\\n' 1; printf '%01010d\\n' 2; echo after; exit 0"),
        );
        let start = Instant::now();
        while rig.exited("big").is_none() || !rig.members().is_empty() {
            if rig.rt.is_stepped() {
                let _ = rig.rt.run_until_settled(100_000);
            }
            if start.elapsed() >= Duration::from_secs(4) {
                let members = rig.members();
                let facts = rig.facts();
                let log = rig.events_tail();
                let kill = rig.face.kill;
                let _ = rig.ask(async move { kill.ask(Kill { name: "big".into() }).await });
                panic!("child wedged after over-budget line; log: {log:?}, members: {members:?}, facts: {facts:?}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let outs = rig.of("big");
        assert_eq!(stdout(&outs), ["before", "after"], "{outs:?}");
        let too_long: Vec<_> = outs
            .iter()
            .filter_map(|o| match o {
                Output::LineTooLong {
                    stderr,
                    head,
                    limit,
                    why,
                } => Some((*stderr, head.clone(), *limit, *why)),
                _ => None,
            })
            .collect();
        assert_eq!(
            too_long,
            vec![
                (false, "0".repeat(64), 1024, LineLimit::ReceiverQueue),
                (false, "0".repeat(64), 1024, LineLimit::ReceiverQueue),
            ],
            "{outs:?}"
        );
        assert_eq!(
            rig.exited("big"),
            Some(Exit {
                code: Some(0),
                signal: None
            })
        );
        let f = rig.facts();
        assert_eq!((f.running, f.exited_ok), (0, 1), "{f:?}");
        // Name is free again.
        rig.spawn("big", sh("echo again"));
        rig.until("big reused", || {
            rig.log
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.name == "big" && matches!(&e.what, Output::Stdout(s) if s == "again"))
        });
        rig.members_become(&[]);
    }

    // Part B: receiver queue too small for control events is refused at setup (8 bytes/msg) or at
    // `Spawn` when the child's name pushes control events over the receiver budget; no child runs.
    {
        let rt = make();
        let log = Log::default();
        let err = rt
            .add(
                BoundedOwner {
                    log,
                    queue: funga_stroma::Queue {
                        places: 64,
                        bytes: 64 * 8,
                    },
                },
                "tiny",
            )
            .err()
            .expect("8-byte receiver budget must be refused at setup");
        assert!(
            err.to_string().contains("control events"),
            "unexpected setup error: {err}"
        );

        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                BoundedOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue { places: 1, bytes: 48 },
                },
                "tight-name",
            )
            .expect("48-byte queue fits short names");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        let spawn = rig.face.spawn;
        let refused = rig
            .ask(async move {
                spawn
                    .ask(Spawn {
                        name: "n".repeat(40),
                        spec: sh("echo should_never_run"),
                    })
                    .await
            })
            .expect("ask");
        assert!(
            matches!(refused, Err(ref why) if why.contains("too small")),
            "over-budget child name must be refused at Spawn: {refused:?}"
        );
        assert!(rig.members().is_empty());
        assert_eq!(rig.facts().running, 0);
        assert_eq!(rig.facts().spawned, 0);
    }

    // Part C: receiver plugin removed mid-stream (`deliver` returns `Gone`).
    // Child must be ended and reaped BEFORE the registry removes it, freeing its name.
    {
        struct RecvOnly(Log);
        impl Plugin for RecvOnly {
            type Face = funga_stroma::To<ProcessEvent>;
            fn build(self, _key: Key, s: &mut Setup) -> Result<funga_stroma::To<ProcessEvent>, SetupError> {
                let deliver = s.message::<ProcessEvent>(());
                s.actor(keep, (deliver, self.0));
                Ok(deliver)
            }
        }

        let rt = make();
        let log = Log::default();
        let (recv_handle, deliver) = rt.add(RecvOnly(log.clone()), "recv").expect("recv");
        let (_proc_handle, face) = rt
            .add(
                Processes {
                    deliver,
                    companion: None,
                    inherits: |_| true,
                },
                "procs",
            )
            .expect("procs");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn(
            "gone",
            sh("trap 'exit' TERM; echo up; while :; do echo tick; sleep 0.01; done"),
        );
        rig.until("gone started", || stdout(&rig.of("gone")).iter().any(|s| s == "up"));
        let pid = pid_of(&rig.of("gone"));
        assert!(alive(pid));

        // Remove the receiver so the next `deliver.send` returns `CallError::Gone`.
        rig.rt.remove(recv_handle);

        let start = Instant::now();
        while !rig.members().is_empty() || rig.facts().running != 0 {
            if rig.rt.is_stepped() {
                let _ = rig.rt.run_until_settled(100_000);
            }
            if start.elapsed() >= Duration::from_secs(4) {
                let kill = rig.face.kill;
                let _ = rig.ask(async move { kill.ask(Kill { name: "gone".into() }).await });
                wait_dead(&rig.rt, pid);
                panic!(
                    "child wedged when receiver went Gone; members: {:?}, facts: {:?}",
                    rig.members(),
                    rig.facts()
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !alive(pid),
            "process {pid} was still alive when registry removed its name"
        );
        assert_eq!(rig.facts().running, 0);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn undeliverable_events_stepped() {
    for seed in 1..=4u64 {
        undeliverable_line_and_gone_receiver_on(|| Runtime::stepped(seed));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn undeliverable_events_real() {
    undeliverable_line_and_gone_receiver_on(|| Runtime::builder().native_workers(2).build());
}

#[cfg(target_os = "linux")]
#[test]
fn closing_both_output_pipes_does_not_end_input() {
    let rig = Rig::new(Runtime::stepped(55));
    let mut spec = sh("exec 1>&- 2>&-; IFS= read -r line || exit 42; test \"$line\" = hello");
    spec.input = true;
    rig.spawn("reader", spec);
    rig.until("reader started", || !rig.of("reader").is_empty());
    for _ in 0..20 {
        rig.rt.run_until_settled(1000);
        std::thread::sleep(Duration::from_millis(2));
    }
    let result = rig.ask(rig.face.input.ask(Input {
        name: "reader".into(),
        line: Some("hello".into()),
    }));
    rig.until("reader exited", || rig.exited("reader").is_some());
    assert_eq!(rig.exited("reader").unwrap().code, Some(0), "input: {result:?}");
    assert_eq!(result, Ok(Ok(())));
}

#[cfg(target_os = "linux")]
fn one_place_receiver(rt: Runtime, bytes: usize) -> Rig {
    let log = Log::default();
    let (handle, face) = rt
        .add(
            BoundedOwner {
                log: log.clone(),
                queue: funga_stroma::Queue { places: 1, bytes },
            },
            "bounded",
        )
        .unwrap();
    Rig {
        rt,
        face,
        log,
        handle: Some(handle),
    }
}

#[cfg(target_os = "linux")]
#[test]
fn line_limit_distinguishes_the_same_bytes_by_the_budget_that_failed() {
    use funga_stroma::Codec;
    use funga_xylaria::LINE_HEAD;
    // Each invalid byte becomes three UTF-8 bytes. Derive the exact queue
    // boundary from the encoded output, including this child's name.
    let name = "line-worker";
    let text = "\u{fffd}".repeat(24);
    let output = ProcessEvent {
        name: name.to_owned(),
        seq: 2,
        what: Output::Stderr(text.clone()),
    };
    let exact = output.to_bytes().len();
    assert!(text.len() < exact - 1);
    let minimum = ProcessEvent {
        name: name.to_owned(),
        seq: 2,
        what: Output::LineTooLong {
            stderr: true,
            head: String::new(),
            limit: 0,
            why: LineLimit::ReceiverQueue,
        },
    }
    .to_bytes()
    .len();
    let command = format!("printf '{}\\nnext\\n' >&2", "\\377".repeat(24));
    for (cap, budget, reason) in [
        (16, 512, Some(LineLimit::Spec)),
        (128, minimum + 2, Some(LineLimit::ReceiverQueue)),
        (128, exact - 1, Some(LineLimit::ReceiverQueue)),
        (128, exact, None),
    ] {
        let rig = one_place_receiver(Runtime::stepped(39), budget);
        let mut spec = sh(&command);
        spec.max_line = cap;
        rig.spawn(name, spec);
        rig.until("exit after second line", || rig.exited(name).is_some());
        rig.members_become(&[]);
        let out = rig.of(name);
        assert!(
            matches!(out.as_slice(), [Output::Started { .. }, _, Output::Stderr(next), Output::Exited(exit)] if next == "next" && exit.success()),
            "{out:?}"
        );
        if let Some(why) = reason {
            let limit = if why == LineLimit::Spec { cap } else { budget };
            let notice = |head: String| ProcessEvent {
                name: name.to_owned(),
                seq: 2,
                what: Output::LineTooLong {
                    stderr: true,
                    head,
                    limit,
                    why,
                },
            };
            let longest = (0..=LINE_HEAD / 3)
                .rev()
                .map(|n| notice("\u{fffd}".repeat(n)))
                .find(|event| event.to_bytes().len() <= budget)
                .unwrap();
            assert_eq!(out[1], longest.what);
        } else {
            assert_eq!(out[1], output.what);
        }
        let facts = rig.facts();
        assert_eq!((facts.running, facts.exited_ok, facts.killed), (0, 1, 0));
    }
    let rig = one_place_receiver(Runtime::stepped(39), minimum - 1);
    let refused = rig
        .ask(rig.face.spawn.ask(Spawn {
            name: name.into(),
            spec: sh(&command),
        }))
        .unwrap();
    assert!(matches!(refused, Err(reason) if reason.contains("control events")));
    assert_eq!(rig.facts().spawned, 0);
    assert!(rig.members().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn line_limit_never_invents_a_replacement_character_at_the_preview_boundary() {
    let rig = Rig::new(Runtime::stepped(40));
    let prefix = "a".repeat(funga_xylaria::LINE_HEAD - 3);
    let mut spec = sh(&format!("printf '{prefix}🌱rest\\nnext\\n'"));
    spec.max_line = funga_xylaria::LINE_HEAD;
    rig.spawn("utf8", spec);
    rig.until("UTF-8 exit", || rig.exited("utf8").is_some());
    rig.members_become(&[]);
    let out = rig.of("utf8");
    assert!(
        matches!(&out[1], Output::LineTooLong { why: LineLimit::Spec, head, .. } if head == &prefix),
        "{out:?}"
    );
    assert_eq!(stdout(&out), ["next"]);
}

#[cfg(target_os = "linux")]
#[test]
fn a_nine_mib_line_is_replaced_by_a_notice_and_the_next_line_survives() {
    let rig = Rig::new(Runtime::stepped(56));
    rig.spawn("line", sh("head -c 9437184 /dev/zero | tr '\\000' x; echo; echo after"));
    rig.until("after the long line", || rig.exited("line").is_some());
    rig.members_become(&[]);
    let out = rig.of("line");
    assert!(matches!(out.as_slice(), [Output::Started {..}, Output::LineTooLong {
        why: LineLimit::ReceiverQueue, head, ..}, Output::Stdout(next), Output::Exited(exit)]
        if head == &"x".repeat(64) && next == "after" && exit.success()));
    assert_eq!(rig.facts().exited_ok, 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_panicking_companion_does_not_strand_the_name() {
    struct Broken;
    impl Companion for Broken {
        fn come(&self, _: String, _: String) -> Coming {
            Box::pin(async { panic!("companion failed") })
        }
    }
    let rig = Rig::with(Runtime::stepped(57), Some(Arc::new(Broken)));
    let mut spec = sh("exit 0");
    spec.companion = Some("test".into());
    rig.spawn("again", spec);
    rig.rt.run_until_settled(10_000);
    assert_eq!(rig.facts().running, 0);
    assert_eq!(rig.facts().spawn_failed, 1);
    assert!(matches!(rig.of("again").as_slice(), [Output::SpawnFailed(_)]));
    rig.spawn("again", sh("exit 0"));
    rig.members_become(&[]);
    assert_eq!(rig.facts().exited_ok, 1);
}
