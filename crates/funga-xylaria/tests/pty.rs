//! `funga-xylaria::ptys` integration tests on both the stepped and the real runtime (Linux,
//! inspecting `/proc`).
//!
//! Covers: raw bytes & chunk cap, 50+ MiB burst through a slow owner with bounded memory,
//! exit ordering (including silent and noisy background jobs holding the slave open),
//! resize + SIGWINCH + size refusals, interactive bash with background jobs in separate
//! process groups killed by `Kill`, HUP-ignoring & stopped programs, bounded write queue
//! refusal + sibling isolation + write ordering, argv0/env/cwd/signal-reset, spawn failure,
//! kill-before-spawn + rapid kill/respawn, concurrent `Processes` fd-leak checks over many
//! rounds, plugin removal, standalone `end_session` (including PID reuse refusal), and zero
//! zombies/orphans.

#![cfg(target_os = "linux")]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::string_slice
)]

use funga_stroma::{Config, In, Key, Plugin, Runtime, Setup, SetupError};
use funga_xylaria::ptys::{
    Begun, Kill, KillWait, KillWaitOutcome, MAX_COLS, MAX_OUTPUT_CHUNK, MAX_ROWS, PtyEnv, PtyEvent, PtyFacts,
    PtyOutput, PtySize, PtySpec, Ptys, PtysFace, REGISTER_LIMIT, Register, Resize, Spawn, Write, WriteError,
    end_session, read_process_identity,
};
use funga_xylaria::{
    Exit, Output as ProcOutput, ProcessEvent, Processes, ProcessesFace, Spawn as ProcSpawn, Spec as ProcSpec,
};
use std::collections::BTreeSet;
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// Test rig

type Log = Arc<Mutex<Vec<PtyEvent>>>;

struct Owner {
    log: Log,
    kill_grace: Duration,
    max_write_queue: usize,
    exit_drain_idle: Duration,
    max_post_exit_drain_bytes: usize,
}

impl Plugin for Owner {
    type Face = PtysFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let plugin = Ptys::new(deliver)
            .with_kill_grace(self.kill_grace)
            .with_max_write_queue(self.max_write_queue)
            .with_exit_drain_idle(self.exit_drain_idle)
            .with_max_post_exit_drain_bytes(self.max_post_exit_drain_bytes);
        let face = s.add(plugin, "ptys")?;
        s.actor(keep, (deliver, self.log));
        Ok(face)
    }
}

fn keep(m: In<PtyEvent>, log: Config<Log>) {
    log.lock().unwrap().push(m.into_inner());
}

fn sh_spec(script: &str) -> PtySpec {
    PtySpec {
        argv: vec!["sh".into(), "-c".into(), script.into()],
        ..PtySpec::default()
    }
}

struct Rig {
    rt: Runtime,
    face: PtysFace,
    log: Log,
    handle: Option<funga_stroma::PluginHandle>,
}

impl Rig {
    fn new_with(
        rt: Runtime,
        kill_grace: Duration,
        max_write_queue: usize,
        exit_drain_idle: Duration,
        max_post_exit_drain_bytes: usize,
    ) -> Self {
        let log = Log::default();
        let (handle, face) = rt
            .add(
                Owner {
                    log: log.clone(),
                    kill_grace,
                    max_write_queue,
                    exit_drain_idle,
                    max_post_exit_drain_bytes,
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

    fn new(rt: Runtime) -> Self {
        Self::new_with(
            rt,
            Duration::from_millis(250),
            funga_xylaria::ptys::DEFAULT_WRITE_QUEUE_BYTES,
            Duration::from_millis(60),
            256 * 1024,
        )
    }

    fn until(&self, what: &str, timeout: Duration, done: impl Fn() -> bool) {
        let start = Instant::now();
        loop {
            if self.rt.is_stepped() {
                let _ = self.rt.run_until_settled(100_000);
            }
            if done() {
                return;
            }
            assert!(
                start.elapsed() < timeout,
                "timed out after {timeout:?} waiting for {what}; tail: {:?}",
                self.events_tail()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn events_tail(&self) -> Vec<String> {
        let log = self.log.lock().unwrap();
        log.iter()
            .rev()
            .take(10)
            .map(|e| match &e.what {
                PtyOutput::Output(b) => {
                    format!(
                        "{}#{}:Output({}B {:?})",
                        e.name,
                        e.seq,
                        b.len(),
                        String::from_utf8_lossy(&b[..b.len().min(80)])
                    )
                }
                other => format!("{}#:{other:?}", e.name),
            })
            .collect()
    }

    fn ask<T: Send + 'static>(&self, fut: impl Future<Output = T> + Send + 'static) -> T {
        self.rt.block_on(fut).expect("future did not finish on runtime")
    }

    fn spawn(&self, name: &str, spec: PtySpec) {
        let spawn = self.face.spawn;
        let name = name.to_owned();
        let r = self.ask(async move { spawn.ask(Spawn { name, spec }).await });
        assert_eq!(r, Ok(Ok(())), "spawn refused");
    }

    fn try_spawn(&self, name: &str, spec: PtySpec) -> Result<(), String> {
        let spawn = self.face.spawn;
        let name = name.to_owned();
        self.ask(async move { spawn.ask(Spawn { name, spec }).await })
            .expect("ask spawn")
    }

    fn write(&self, name: &str, bytes: &[u8]) -> Result<(), WriteError> {
        let write = self.face.write;
        let name = name.to_owned();
        let bytes = bytes.to_vec();
        self.ask(async move { write.ask(Write { name, bytes }).await })
            .expect("ask write")
    }

    fn resize(&self, name: &str, size: PtySize) -> Result<(), String> {
        let resize = self.face.resize;
        let name = name.to_owned();
        self.ask(async move { resize.ask(Resize { name, size }).await })
            .expect("ask resize")
    }

    fn kill(&self, name: &str) -> bool {
        let kill = self.face.kill;
        let name = name.to_owned();
        self.ask(async move { kill.ask(Kill { name }).await })
            .expect("ask kill")
    }

    fn of(&self, name: &str) -> Vec<PtyOutput> {
        let log = self.log.lock().unwrap();
        let mine: Vec<_> = log.iter().filter(|e| e.name == name).collect();
        for (i, e) in mine.iter().enumerate() {
            assert_eq!(e.seq, i as u64 + 1, "{name}: events out of order or missing");
        }
        mine.into_iter().map(|e| e.what.clone()).collect()
    }

    fn raw_bytes(&self, name: &str) -> Vec<u8> {
        let mut out = Vec::new();
        for ev in self.of(name) {
            if let PtyOutput::Output(b) = ev {
                assert!(!b.is_empty(), "{name}: empty Output chunk");
                assert!(
                    b.len() <= MAX_OUTPUT_CHUNK,
                    "{name}: chunk exceeded 64 KiB ({})",
                    b.len()
                );
                out.extend_from_slice(&b);
            }
        }
        out
    }

    fn text(&self, name: &str) -> String {
        String::from_utf8_lossy(&self.raw_bytes(name)).into_owned()
    }

    fn exited(&self, name: &str) -> Option<Exit> {
        self.of(name).into_iter().find_map(|o| match o {
            PtyOutput::Exited(e) => Some(e),
            _ => None,
        })
    }

    fn pid_of(&self, name: &str) -> Option<u32> {
        self.of(name).into_iter().find_map(|o| match o {
            PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
    }

    fn members(&self) -> Vec<String> {
        let fam = self.face.ptys;
        self.ask(async move { fam.keys_limited(.., 100).await })
    }

    fn member(&self, name: &str) -> Option<funga_xylaria::ptys::Pty> {
        let fam = self.face.ptys;
        let name = name.to_owned();
        self.ask(async move { fam.get(name).await })
    }

    fn facts(&self) -> PtyFacts {
        self.face.facts.get().unwrap().unwrap()
    }

    fn members_become(&self, want: &[&str]) {
        self.until(&format!("members {want:?}"), Duration::from_secs(15), || {
            self.members() == want
        });
    }
}

/// Whether `pid` exists in `/proc` and is not a zombie.
fn alive(pid: u32) -> bool {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => !stat.rsplit(')').next().unwrap_or("").trim_start().starts_with('Z'),
        Err(_) => false,
    }
}

/// Whether `pid` still has a `/proc/<pid>` entry at all (even as a zombie).
fn exists_in_proc(pid: u32) -> bool {
    fs::metadata(format!("/proc/{pid}/stat")).is_ok()
}

fn proc_pgrp_sid(pid: u32) -> Option<(u32, u32)> {
    let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rparen = raw.rfind(')')?;
    let mut fields = raw[rparen + 1..].split_whitespace();
    let _state = fields.next()?;
    let _ppid = fields.next()?;
    let pgrp = fields.next()?.parse::<u32>().ok()?;
    let sid = fields.next()?.parse::<u32>().ok()?;
    Some((pgrp, sid))
}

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

fn wait_reaped(rt: &Runtime, pid: u32) {
    let start = Instant::now();
    while exists_in_proc(pid) {
        if rt.is_stepped() {
            let _ = rt.run_until_settled(100_000);
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "process {pid} still in /proc (zombie?)"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn own_vm_rss_kib() -> u64 {
    let status = fs::read_to_string("/proc/self/status").expect("/proc/self/status");
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let num = rest.split_whitespace().next().unwrap_or("0");
            return num.parse::<u64>().unwrap_or(0);
        }
    }
    0
}

fn own_fd_count() -> usize {
    fs::read_dir("/proc/self/fd").expect("/proc/self/fd").count()
}

fn own_zombie_children() -> Vec<u32> {
    let me = std::process::id();
    let mut zombies = Vec::new();
    for entry in fs::read_dir("/proc").expect("/proc").flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Ok(pid) = name.parse::<u32>() else { continue };
        let Ok(raw) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some(rparen) = raw.rfind(')') else { continue };
        let mut fields = raw[rparen + 1..].split_whitespace();
        let state = fields.next().and_then(|s| s.chars().next()).unwrap_or(' ');
        let ppid = fields.next().and_then(|s| s.parse::<u32>().ok()).unwrap_or(0);
        if ppid == me && state == 'Z' {
            zombies.push(pid);
        }
    }
    zombies
}

fn parse_marker_u32(text: &str, prefix: &str) -> Option<u32> {
    text.lines().find_map(|line| {
        let cleaned = line.trim().trim_end_matches('\r');
        cleaned
            .split_once(prefix)
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .and_then(|tok| tok.trim_end_matches('\r').parse::<u32>().ok())
    })
}

// Case 1: bytes, argv0, env, cwd, signals

fn bytes_argv0_env_cwd_and_signals(rig: &Rig) {
    // Raw binary bytes (including NUL and invalid UTF-8 bytes) survive untouched.
    rig.spawn(
        "bin",
        sh_spec("stty raw -echo && python3 -c 'import sys; sys.stdout.buffer.write(bytes(range(256))); sys.stdout.buffer.flush()'"),
    );
    rig.until("bin exit", Duration::from_secs(10), || rig.exited("bin").is_some());
    assert_eq!(
        rig.exited("bin"),
        Some(Exit {
            code: Some(0),
            signal: None
        })
    );
    let expected: Vec<u8> = (0u8..=255u8).collect();
    assert_eq!(rig.raw_bytes("bin"), expected, "raw binary bytes must pass unmodified");

    // argv0 override (login shell), cwd, Inherit env set + remove.
    let dir = std::env::temp_dir();
    let want_dir = dir.canonicalize().unwrap().display().to_string();
    let login_spec = PtySpec {
        argv: vec!["sh".into(), "-c".into(), "stty -echo; printf 'A0=%s\\n' \"$0\"".into()],
        argv0: Some("-funga-login-sh".into()),
        cwd: Some(dir.display().to_string()),
        env: PtyEnv::default(),
        size: PtySize { rows: 24, cols: 80 },
    };
    rig.spawn("login", login_spec);
    rig.until("login exit", Duration::from_secs(10), || rig.exited("login").is_some());
    let login_txt = rig.text("login");
    assert!(
        login_txt.contains("A0=-funga-login-sh"),
        "unexpected argv0 output: {login_txt:?}"
    );

    let mut spec = PtySpec {
        argv: vec![
            "sh".into(),
            "-c".into(),
            "stty -echo; printf 'V=%s|H=%s|PWD=%s\\n' \"$FUNGA_PTY_VAR\" \"${HOME-unset}\" \"$(pwd)\"".into(),
        ],
        argv0: None,
        cwd: Some(dir.display().to_string()),
        env: PtyEnv::Inherit {
            set: vec![("FUNGA_PTY_VAR".into(), "hello".into())],
            remove: vec!["HOME".into()],
        },
        size: PtySize { rows: 24, cols: 80 },
    };
    rig.spawn("env_cwd", spec.clone());
    rig.until("env_cwd exit", Duration::from_secs(10), || {
        rig.exited("env_cwd").is_some()
    });
    let txt = rig.text("env_cwd");
    assert!(
        txt.contains(&format!("V=hello|H=unset|PWD={want_dir}")),
        "unexpected env/cwd output: {txt:?}"
    );

    // Cleared environment (`PtyEnv::Exact`): only exact vars visible.
    let env_path = which_path("env");
    spec = PtySpec {
        argv: vec![env_path],
        argv0: None,
        cwd: None,
        env: PtyEnv::Exact(vec![("ONLY_ONE".into(), "42".into()), ("SECOND".into(), "ok".into())]),
        size: PtySize { rows: 24, cols: 80 },
    };
    rig.spawn("exact_env", spec);
    rig.until("exact_env exit", Duration::from_secs(10), || {
        rig.exited("exact_env").is_some()
    });
    let env_lines: BTreeSet<String> = rig
        .text("exact_env")
        .lines()
        .map(|l| l.trim().trim_end_matches('\r').to_owned())
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(
        env_lines,
        BTreeSet::from(["ONLY_ONE=42".to_owned(), "SECOND=ok".to_owned()]),
        "Exact env must contain only the exact variables"
    );

    // Signal mask and dispositions are reset to defaults in the child (Rust ignores SIGPIPE in parent).
    rig.spawn("sigs", sh_spec("grep -E '^(SigBlk|SigIgn):' /proc/self/status"));
    rig.until("sigs exit", Duration::from_secs(10), || rig.exited("sigs").is_some());
    let sig_txt = rig.text("sigs");
    assert!(
        sig_txt.contains("SigBlk:\t0000000000000000"),
        "non-empty SigBlk in child: {sig_txt:?}"
    );
    assert!(
        sig_txt.contains("SigIgn:\t0000000000000000"),
        "non-empty SigIgn in child: {sig_txt:?}"
    );
    rig.members_become(&[]);
}

fn which_path(bin: &str) -> String {
    let out = std::process::Command::new("which").arg(bin).output().expect("which");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

// Case 2: 50 MiB burst through slow owner, bounded memory

struct BurstVerifier {
    next_seq: u64,
    next_word: u64,
    rem: Vec<u8>,
    total_bytes: usize,
    chunks: usize,
    max_chunk: usize,
    exited: Option<Exit>,
    peak_rss_kib: u64,
    mismatch: Option<String>,
}

impl BurstVerifier {
    fn new(start_rss: u64) -> Self {
        Self {
            next_seq: 1,
            next_word: 0,
            rem: Vec::new(),
            total_bytes: 0,
            chunks: 0,
            max_chunk: 0,
            exited: None,
            peak_rss_kib: start_rss,
            mismatch: None,
        }
    }

    fn feed(&mut self, ev: PtyEvent) -> usize {
        if ev.seq != self.next_seq && self.mismatch.is_none() {
            self.mismatch = Some(format!("seq gap: expected {}, got {}", self.next_seq, ev.seq));
        }
        self.next_seq += 1;
        match ev.what {
            PtyOutput::Started { .. } => {}
            PtyOutput::Output(bytes) => {
                if bytes.is_empty() || bytes.len() > MAX_OUTPUT_CHUNK {
                    self.mismatch = Some(format!("bad chunk len {}", bytes.len()));
                }
                self.chunks += 1;
                self.max_chunk = self.max_chunk.max(bytes.len());
                self.total_bytes += bytes.len();
                self.rem.extend_from_slice(&bytes);
                let full_words = self.rem.len() / 8;
                for i in 0..full_words {
                    let word = u64::from_le_bytes(self.rem[i * 8..i * 8 + 8].try_into().unwrap());
                    if word != self.next_word && self.mismatch.is_none() {
                        self.mismatch = Some(format!(
                            "byte order mismatch at word {}: expected {}, got {}",
                            self.next_word, self.next_word, word
                        ));
                    }
                    self.next_word += 1;
                }
                self.rem.drain(..full_words * 8);
                if self.chunks.is_multiple_of(256) {
                    let rss = own_vm_rss_kib();
                    self.peak_rss_kib = self.peak_rss_kib.max(rss);
                }
            }
            PtyOutput::Exited(exit) => {
                self.exited = Some(exit);
            }
            PtyOutput::SpawnFailed(why) => {
                self.mismatch = Some(format!("unexpected SpawnFailed: {why}"));
            }
        }
        self.chunks
    }
}

struct SlowBurstOwner {
    state: Arc<Mutex<BurstVerifier>>,
}

impl Plugin for SlowBurstOwner {
    type Face = PtysFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let face = s.add(Ptys::new(deliver), "ptys")?;
        s.actor(slow_verify, (deliver, self.state));
        Ok(face)
    }
}

async fn slow_verify(m: In<PtyEvent>, state: Config<Arc<Mutex<BurstVerifier>>>) {
    let chunks = state.lock().unwrap().feed(m.into_inner());
    // Deliberately stall the owner long enough (15 ms every 256 chunks, ~0.75 s total across
    // 50 MiB) that the 64-slot Stroma mailbox genuinely fills up on every stall and applies
    // real backpressure through `send` -> kernel PTY buffer -> child writer.
    if chunks > 0 && chunks.is_multiple_of(256) {
        async_io::Timer::after(Duration::from_millis(15)).await;
    }
}

fn burst_50mb_slow_owner_bounded_memory(make: &impl Fn() -> Runtime) {
    const TARGET_WORDS: u64 = 6_553_600; // 6,553,600 * 8 = 52,428,800 bytes = 50 MiB
    const TARGET_BYTES: usize = (TARGET_WORDS as usize) * 8;

    let rt = make();
    let start_rss = own_vm_rss_kib();
    let verifier = Arc::new(Mutex::new(BurstVerifier::new(start_rss)));
    let (_h, face) = rt
        .add(
            SlowBurstOwner {
                state: verifier.clone(),
            },
            "slow-burst",
        )
        .expect("slow burst owner");

    let script = format!(
        "stty raw -echo && exec python3 -c 'import sys, struct; out=sys.stdout.buffer; \
         [out.write(struct.pack(\"<8192Q\", *range(b, b+8192))) for b in range(0, {TARGET_WORDS}, 8192)]; \
         out.flush()'"
    );
    let spawn = face.spawn;
    let r = rt
        .block_on(async move {
            spawn
                .ask(Spawn {
                    name: "burst".into(),
                    spec: sh_spec(&script),
                })
                .await
        })
        .expect("ask");
    assert_eq!(r, Ok(Ok(())));

    let start = Instant::now();
    loop {
        if rt.is_stepped() {
            let _ = rt.run_until_settled(200_000);
        }
        let done = verifier.lock().unwrap().exited.is_some();
        if done {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(45), "50 MiB burst timed out");
        std::thread::sleep(Duration::from_millis(2));
    }

    let v = verifier.lock().unwrap();
    assert_eq!(v.mismatch, None, "burst mismatch: {:?}", v.mismatch);
    assert_eq!(v.total_bytes, TARGET_BYTES, "missing bytes in 50 MiB burst");
    assert_eq!(v.next_word, TARGET_WORDS, "missing u64 words");
    assert!(v.rem.is_empty(), "trailing partial word: {} bytes", v.rem.len());
    assert!(
        v.max_chunk <= MAX_OUTPUT_CHUNK,
        "chunk exceeded 64 KiB: {}",
        v.max_chunk
    );
    assert_eq!(
        v.exited,
        Some(Exit {
            code: Some(0),
            signal: None
        })
    );
    let rss_delta_kib = v.peak_rss_kib.saturating_sub(start_rss);
    // A 50 MiB (51,200 KiB) burst must never buffer unboundedly in memory.
    assert!(
        rss_delta_kib < 32 * 1024,
        "RSS grew by {rss_delta_kib} KiB (>= 32 MiB) during 50 MiB burst; memory not bounded"
    );
}

// Case 3: exit ordering and background job holding slave open

fn exit_ordering_and_background_jobs(rig: &Rig) {
    // 3a. Normal exit: every byte written before exit arrives before Exited.
    rig.spawn(
        "drain_all",
        sh_spec("stty raw -echo && python3 -c 'import sys; sys.stdout.write(\"A\"*131072 + \"END_MARKER\"); sys.stdout.flush()' && exit 7"),
    );
    rig.until("drain_all exit", Duration::from_secs(10), || {
        rig.exited("drain_all").is_some()
    });
    let outs = rig.of("drain_all");
    assert_eq!(
        outs.last(),
        Some(&PtyOutput::Exited(Exit {
            code: Some(7),
            signal: None
        }))
    );
    let raw = rig.raw_bytes("drain_all");
    assert_eq!(raw.len(), 131_072 + "END_MARKER".len());
    assert!(raw.ends_with(b"END_MARKER"), "tail lost before Exited");
    rig.members_become(&[]);

    // 3b. Silent background job keeping the slave open (ignoring SIGHUP from disassociate_ctty)
    // must not hold back the shell's Exited. The shell itself ignores SIGHUP before starting the
    // job so the job inherits it and cannot lose a race with the kernel's SIGHUP on shell exit.
    let t0 = Instant::now();
    rig.spawn(
        "bg_silent",
        sh_spec("trap '' HUP; printf 'BEFORE_BG\\n'; sleep 30 & printf 'BGPID:%s\\n' \"$!\"; exit 11"),
    );
    rig.until("bg_silent exit", Duration::from_secs(10), || {
        rig.exited("bg_silent").is_some()
    });
    let elapsed = t0.elapsed();
    let outs = rig.of("bg_silent");
    assert_eq!(
        outs.last(),
        Some(&PtyOutput::Exited(Exit {
            code: Some(11),
            signal: None
        }))
    );
    let txt = rig.text("bg_silent");
    assert!(txt.contains("BEFORE_BG"), "pre-exit output missing: {txt:?}");
    let bg_pid = parse_marker_u32(&txt, "BGPID:").expect("BGPID marker");
    let leader_pid = rig.pid_of("bg_silent").expect("leader pid");
    assert!(
        elapsed < Duration::from_secs(8),
        "Exited held back by background job: {elapsed:?}"
    );
    assert!(
        alive(bg_pid),
        "background job should still be alive when shell Exited arrived"
    );
    assert_eq!(read_process_identity(bg_pid).map(|i| i.sid), Some(leader_pid));
    // Clean up background job so no orphan remains.
    let rep = end_session(leader_pid, None, Duration::from_millis(100));
    assert!(rep.still_alive.is_empty(), "bg cleanup failed: {rep:?}");
    wait_dead(&rig.rt, bg_pid);
    rig.members_become(&[]);

    // 3c. Noisy background job writing continuously (ignoring SIGHUP) must also not hold back Exited.
    let t1 = Instant::now();
    rig.spawn(
        "bg_noisy",
        sh_spec("trap '' HUP; printf 'NOISY_START\\n'; (while :; do printf '0123456789abcdef0123456789abcdef\\n'; done) & printf 'NOISYPID:%s\\n' \"$!\"; exit 13"),
    );
    rig.until("bg_noisy exit", Duration::from_secs(10), || {
        rig.exited("bg_noisy").is_some()
    });
    assert!(t1.elapsed() < Duration::from_secs(8), "noisy bg job held back Exited");
    assert_eq!(
        rig.exited("bg_noisy"),
        Some(Exit {
            code: Some(13),
            signal: None
        })
    );
    let noisy_txt = rig.text("bg_noisy");
    assert!(noisy_txt.contains("NOISY_START"), "missing header: {noisy_txt:?}");
    let noisy_leader = rig.pid_of("bg_noisy").expect("noisy leader pid");
    if let Some(npid) = parse_marker_u32(&noisy_txt, "NOISYPID:") {
        assert_eq!(read_process_identity(npid).map(|i| i.sid), Some(noisy_leader));
    }
    let rep = end_session(noisy_leader, None, Duration::from_millis(100));
    assert!(rep.still_alive.is_empty(), "noisy bg cleanup failed: {rep:?}");
    if let Some(npid) = parse_marker_u32(&noisy_txt, "NOISYPID:") {
        wait_dead(&rig.rt, npid);
    }
    rig.members_become(&[]);
}

// Case 4: resize, SIGWINCH, and size refusals

fn resize_and_refusals(rig: &Rig) {
    // Spawn refusals on zero / absurd sizes.
    for bad in [
        PtySize { rows: 0, cols: 80 },
        PtySize { rows: 24, cols: 0 },
        PtySize {
            rows: MAX_ROWS + 1,
            cols: 80,
        },
        PtySize {
            rows: 24,
            cols: MAX_COLS + 1,
        },
    ] {
        let mut spec = sh_spec("true");
        spec.size = bad;
        let err = rig.try_spawn("bad_sz", spec).expect_err("must refuse bad initial size");
        assert!(err.contains("invalid"), "expected clear reason, got {err:?}");
    }

    // Resize on absent name refused.
    let missing = rig
        .resize("nope", PtySize { rows: 30, cols: 100 })
        .expect_err("absent resize");
    assert!(missing.contains("not running"), "{missing:?}");

    // Live PTY sees initial size and receives SIGWINCH + updated size on Resize.
    let script = "trap 'printf \"WINCH:%s\\n\" \"$(stty size)\"; exit 0' WINCH; \
                  printf 'INIT:%s\\n' \"$(stty size)\"; \
                  i=0; while [ $i -lt 200 ]; do sleep 0.05; i=$((i+1)); done";
    let mut spec = sh_spec(script);
    spec.size = PtySize { rows: 24, cols: 80 };
    rig.spawn("rs", spec);
    rig.until("initial size printed", Duration::from_secs(10), || {
        rig.text("rs").contains("INIT:24 80")
    });
    assert_eq!(rig.member("rs").expect("member").size, PtySize { rows: 24, cols: 80 });

    // Refused resizes on live PTY leave size unchanged.
    for bad in [
        PtySize { rows: 0, cols: 80 },
        PtySize { rows: 24, cols: 0 },
        PtySize {
            rows: MAX_ROWS + 1,
            cols: 80,
        },
        PtySize {
            rows: 24,
            cols: MAX_COLS + 1,
        },
    ] {
        let err = rig.resize("rs", bad).expect_err("must refuse bad resize");
        assert!(err.contains("invalid"), "{err:?}");
    }
    assert_eq!(rig.member("rs").expect("member").size, PtySize { rows: 24, cols: 80 });

    // Valid resize triggers SIGWINCH and updates `stty size` and member state.
    rig.resize("rs", PtySize { rows: 42, cols: 132 }).expect("valid resize");
    assert_eq!(rig.member("rs").expect("member").size, PtySize { rows: 42, cols: 132 });
    rig.until("WINCH observed", Duration::from_secs(10), || {
        rig.text("rs").contains("WINCH:42 132") && rig.exited("rs").is_some()
    });
    assert_eq!(
        rig.exited("rs"),
        Some(Exit {
            code: Some(0),
            signal: None
        })
    );
    rig.members_become(&[]);
}

// Case 5: interactive bash with background jobs in own groups

fn interactive_bash_bg_jobs_killed(rig: &Rig) {
    let spec = PtySpec {
        argv: vec!["bash".into(), "--norc".into(), "--noprofile".into(), "-i".into()],
        ..PtySpec::default()
    };
    rig.spawn("ibash", spec);
    rig.until("ibash started", Duration::from_secs(10), || {
        rig.pid_of("ibash").is_some()
    });
    let shell_pid = rig.pid_of("ibash").unwrap();

    // Start two background jobs: interactive bash places each in its own process group.
    rig.write(
        "ibash",
        b"set -m; sleep 60 & echo \"G1\"\"_$!\"; sleep 60 & echo \"G2\"\"_$!\"\n",
    )
    .expect("write");

    rig.until("both bg pids printed", Duration::from_secs(10), || {
        let t = rig.text("ibash");
        parse_marker_u32(&t, "G1_").is_some() && parse_marker_u32(&t, "G2_").is_some()
    });
    let txt = rig.text("ibash");
    let g1 = parse_marker_u32(&txt, "G1_").unwrap();
    let g2 = parse_marker_u32(&txt, "G2_").unwrap();

    // Prove both background jobs are in their own process groups (pgrp != shell_pid) yet same session.
    let (g1_pgrp, g1_sid) = proc_pgrp_sid(g1).expect("g1 stat");
    let (g2_pgrp, g2_sid) = proc_pgrp_sid(g2).expect("g2 stat");
    assert_ne!(g1_pgrp, shell_pid, "expected interactive bash to give g1 its own pgrp");
    assert_ne!(g2_pgrp, shell_pid, "expected interactive bash to give g2 its own pgrp");
    assert_eq!(g1_sid, shell_pid, "g1 must share shell's session");
    assert_eq!(g2_sid, shell_pid, "g2 must share shell's session");

    assert!(rig.kill("ibash"));
    rig.members_become(&[]);
    wait_reaped(&rig.rt, shell_pid);
    wait_dead(&rig.rt, g1);
    wait_dead(&rig.rt, g2);
}

// Case 6: HUP-ignoring program and stopped job

fn ignores_sighup_and_stopped_job(rig: &Rig) {
    // Program and its background job both ignore SIGHUP; must survive HUP and die on SIGKILL after grace (250ms).
    rig.spawn(
        "nohup_job",
        sh_spec("trap '' HUP; (trap '' HUP; exec sleep 60) & printf 'NOHUP_BG:%s\\n' \"$!\"; exec sleep 60"),
    );
    rig.until("nohup ready", Duration::from_secs(10), || {
        parse_marker_u32(&rig.text("nohup_job"), "NOHUP_BG:").is_some()
    });
    let shell_pid = rig.pid_of("nohup_job").unwrap();
    let bg_pid = parse_marker_u32(&rig.text("nohup_job"), "NOHUP_BG:").unwrap();
    assert!(alive(shell_pid) && alive(bg_pid));

    let t0 = Instant::now();
    assert!(rig.kill("nohup_job"));
    rig.members_become(&[]);
    // Wait until both die; must happen after SIGKILL escalation.
    wait_reaped(&rig.rt, shell_pid);
    wait_dead(&rig.rt, bg_pid);
    assert!(
        t0.elapsed() >= Duration::from_millis(200),
        "HUP-ignoring program died before grace period elapsed ({:?})",
        t0.elapsed()
    );

    // Stopped job (SIGSTOP) must still be killed cleanly via SIGHUP + SIGCONT.
    rig.spawn(
        "stopped_job",
        sh_spec("printf 'STOPPING\\n'; kill -STOP $$; exec sleep 60"),
    );
    rig.until("stopped_job printed", Duration::from_secs(10), || {
        rig.text("stopped_job").contains("STOPPING")
    });
    let stopped_pid = rig.pid_of("stopped_job").unwrap();
    rig.until("stopped_job entered T state", Duration::from_secs(10), || {
        fs::read_to_string(format!("/proc/{stopped_pid}/stat"))
            .ok()
            .and_then(|s| s.rsplit(')').next().map(|r| r.trim_start().starts_with('T')))
            .unwrap_or(false)
    });
    assert!(rig.kill("stopped_job"));
    rig.members_become(&[]);
    wait_reaped(&rig.rt, stopped_pid);
}

// Case 7: stalled reader bound, refusal, sibling isolation, write order

fn stalled_writer_and_sibling_isolation(make: &impl Fn() -> Runtime) {
    let rig = Rig::new_with(
        make(),
        Duration::from_millis(200),
        16 * 1024, // 16 KiB per-PTY write bound
        Duration::from_millis(60),
        256 * 1024,
    );

    // Stalled PTY: never reads stdin.
    rig.spawn(
        "stalled",
        sh_spec("stty raw -echo && printf 'STALLED_UP' && exec sleep 60"),
    );
    // Healthy sibling PTY: echoes every byte written to it.
    rig.spawn("sibling", sh_spec("stty raw -echo && printf 'SIB_UP' && exec cat"));

    rig.until("both up", Duration::from_secs(10), || {
        rig.text("stalled").contains("STALLED_UP") && rig.text("sibling").contains("SIB_UP")
    });

    // Pump 4 KiB chunks into `stalled` until the bounded queue refuses with `WriteError::Full`.
    let chunk = vec![b'X'; 4096];
    let mut got_full = None;
    for _ in 0..128 {
        let t0 = Instant::now();
        match rig.write("stalled", &chunk) {
            Ok(()) => {
                assert!(t0.elapsed() < Duration::from_secs(5), "Write handler blocked");
            }
            Err(err @ WriteError::Full { .. }) => {
                assert!(t0.elapsed() < Duration::from_secs(5), "Write refusal blocked");
                got_full = Some(err);
                break;
            }
            Err(other) => panic!("unexpected write error: {other:?}"),
        }
        // Let the runtime step so the writer task drains into the kernel buffer until WouldBlock.
        if rig.rt.is_stepped() {
            let _ = rig.rt.run_until_settled(10_000);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let full_err = got_full.expect("stalled PTY must reach WriteError::Full");
    assert!(
        matches!(full_err, WriteError::Full { ref name, limit: 16384, .. } if name == "stalled"),
        "unexpected Full payload: {full_err:?}"
    );
    assert!(rig.facts().writes_refused_full >= 1);

    // While `stalled` is full, `sibling` keeps answering writes in exact FIFO order and resizes.
    let mut expected = String::from("SIB_UP");
    for i in 0..40 {
        let msg = format!("[{i:03}]");
        expected.push_str(&msg);
        rig.write("sibling", msg.as_bytes())
            .expect("sibling write must succeed");
    }
    rig.resize("sibling", PtySize { rows: 35, cols: 110 })
        .expect("sibling resize while stalled");
    rig.until("sibling echoed all 40 in order", Duration::from_secs(10), || {
        rig.text("sibling") == expected
    });

    let p1 = rig.pid_of("stalled").unwrap();
    let p2 = rig.pid_of("sibling").unwrap();
    assert!(rig.kill("stalled"));
    assert!(rig.kill("sibling"));
    rig.members_become(&[]);
    wait_reaped(&rig.rt, p1);
    wait_reaped(&rig.rt, p2);
}

// Case 8: spawn failure, refusals, kill before spawn, rapid kill/respawn

fn refusals_spawn_failure_and_kill_before_spawn(rig: &Rig) {
    // Empty argv refused.
    let err = rig.try_spawn("empty", PtySpec::default()).expect_err("empty argv");
    assert!(err.contains("argv is empty"), "{err:?}");

    // Missing program -> one SpawnFailed event, member removed, facts counted.
    let before = rig.facts();
    rig.spawn(
        "missing",
        PtySpec {
            argv: vec!["/nonexistent/funga-xylaria-missing".into()],
            ..PtySpec::default()
        },
    );
    rig.until("missing SpawnFailed", Duration::from_secs(10), || {
        rig.of("missing").iter().any(|o| matches!(o, PtyOutput::SpawnFailed(_)))
    });
    assert_eq!(rig.of("missing").len(), 1, "nothing follows SpawnFailed");
    rig.members_become(&[]);
    assert_eq!(rig.facts().spawn_failed, before.spawn_failed + 1);

    // Running name refused.
    rig.spawn("dup", sh_spec("sleep 10"));
    let dup_err = rig.try_spawn("dup", sh_spec("true")).expect_err("running name refused");
    assert!(dup_err.contains("already running"), "{dup_err:?}");
    assert!(rig.kill("dup"));
    rig.members_become(&[]);

    // Kill before spawn: returns false, marks name, refuses next Spawn once, then allows later Spawn.
    assert!(!rig.kill("early"));
    let early_err = rig
        .try_spawn("early", sh_spec("echo ran"))
        .expect_err("killed before start");
    assert!(early_err.contains("killed before it started"), "{early_err:?}");
    rig.members_become(&[]);
    assert!(rig.of("early").is_empty(), "killed-before-start must never run");

    // Marker consumed: second Spawn succeeds.
    rig.spawn("early", sh_spec("printf 'NOW_OK\\n'; exit 0"));
    rig.until("early second run", Duration::from_secs(10), || {
        rig.exited("early").is_some()
    });
    assert!(rig.text("early").contains("NOW_OK"));
    rig.members_become(&[]);

    // Rapid Kill + immediate respawn of the same name without waiting for `for_each_in` in between.
    // Note: gen 1 and gen 2 both start `seq` at 1, so inspect raw log entries directly here.
    rig.spawn("reuse", sh_spec("sleep 15"));
    assert!(rig.kill("reuse"));
    rig.spawn("reuse", sh_spec("printf 'GEN2_OK\\n'; exit 0"));
    rig.until("reuse gen2 exit", Duration::from_secs(10), || {
        let log = rig.log.lock().unwrap();
        let seen_gen2 = log.iter().filter(|e| e.name == "reuse").any(|e| match &e.what {
            PtyOutput::Output(b) => String::from_utf8_lossy(b).contains("GEN2_OK"),
            _ => false,
        });
        let exited = log.iter().filter(|e| e.name == "reuse").any(|e| {
            matches!(
                e.what,
                PtyOutput::Exited(Exit {
                    code: Some(0),
                    signal: None
                })
            )
        });
        seen_gen2 && exited
    });
    rig.members_become(&[]);
    let reuse_pids: Vec<u32> = rig
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.name == "reuse")
        .filter_map(|e| match e.what {
            PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .collect();
    for pid in reuse_pids {
        wait_reaped(&rig.rt, pid);
    }
}

// Case 9: no descriptor leaks with concurrent Processes (many rounds)

struct BothOwner {
    pty_log: Log,
    proc_log: Arc<Mutex<Vec<ProcessEvent>>>,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct BothFace {
    pty_spawn: funga_stroma::To<Spawn>,
    pty_kill: funga_stroma::To<Kill>,
    proc_spawn: funga_stroma::To<ProcSpawn>,
}

impl Plugin for BothOwner {
    type Face = BothFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<BothFace, SetupError> {
        let pty_deliver = s.private_message::<PtyEvent>(());
        let proc_deliver = s.private_message::<ProcessEvent>(());
        let pty_face = s.add(
            Ptys::new(pty_deliver).with_kill_grace(Duration::from_millis(100)),
            "ptys",
        )?;
        let proc_face: ProcessesFace = s.add(
            Processes {
                deliver: proc_deliver,
                companion: None,
                inherits: |_| true,
            },
            "procs",
        )?;
        s.actor(keep, (pty_deliver, self.pty_log));
        s.actor(
            |m: In<ProcessEvent>, log: Config<Arc<Mutex<Vec<ProcessEvent>>>>| {
                log.lock().unwrap().push(m.into_inner());
            },
            (proc_deliver, self.proc_log),
        );
        Ok(BothFace {
            pty_spawn: pty_face.spawn,
            pty_kill: pty_face.kill,
            proc_spawn: proc_face.spawn,
        })
    }
}

fn no_fd_leaks_concurrent_processes(make: &impl Fn() -> Runtime) {
    let rt = make();
    let pty_log = Log::default();
    let proc_log = Arc::new(Mutex::new(Vec::<ProcessEvent>::new()));
    let (_h, face) = rt
        .add(
            BothOwner {
                pty_log: pty_log.clone(),
                proc_log: proc_log.clone(),
            },
            "both",
        )
        .expect("both");

    let mut fds_after_warmup = 0usize;

    for round in 0..25u32 {
        let pty_a = format!("p_a_{round}");
        let pty_b = format!("p_b_{round}");
        let proc_a = format!("c_a_{round}");
        let proc_b = format!("c_b_{round}");

        let pty_script = "for f in /proc/self/fd/*; do readlink \"$f\" 2>/dev/null; done; echo DONE";
        let proc_script = "for f in /proc/self/fd/*; do readlink \"$f\" 2>/dev/null; done";

        let s1 = face.pty_spawn;
        let s2 = face.proc_spawn;
        let (pa, pb, ca, cb) = (pty_a.clone(), pty_b.clone(), proc_a.clone(), proc_b.clone());
        rt.block_on(async move {
            assert_eq!(
                s1.ask(Spawn {
                    name: pa,
                    spec: sh_spec(pty_script)
                })
                .await,
                Ok(Ok(()))
            );
            assert_eq!(
                s2.ask(ProcSpawn {
                    name: ca,
                    spec: ProcSpec {
                        argv: vec!["sh".into(), "-c".into(), proc_script.into()],
                        ..ProcSpec::default()
                    },
                })
                .await,
                Ok(Ok(()))
            );
            assert_eq!(
                s1.ask(Spawn {
                    name: pb,
                    spec: sh_spec(pty_script)
                })
                .await,
                Ok(Ok(()))
            );
            assert_eq!(
                s2.ask(ProcSpawn {
                    name: cb,
                    spec: ProcSpec {
                        argv: vec!["sh".into(), "-c".into(), proc_script.into()],
                        ..ProcSpec::default()
                    },
                })
                .await,
                Ok(Ok(()))
            );
        })
        .expect("spawn batch");

        let start = Instant::now();
        loop {
            if rt.is_stepped() {
                let _ = rt.run_until_settled(100_000);
            }
            let pty_done = {
                let l = pty_log.lock().unwrap();
                let a = l
                    .iter()
                    .any(|e| e.name == pty_a && matches!(e.what, PtyOutput::Exited(_)));
                let b = l
                    .iter()
                    .any(|e| e.name == pty_b && matches!(e.what, PtyOutput::Exited(_)));
                a && b
            };
            let proc_done = {
                let l = proc_log.lock().unwrap();
                let a = l
                    .iter()
                    .any(|e| e.name == proc_a && matches!(e.what, ProcOutput::Exited(_)));
                let b = l
                    .iter()
                    .any(|e| e.name == proc_b && matches!(e.what, ProcOutput::Exited(_)));
                a && b
            };
            if pty_done && proc_done {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(15), "round {round} timed out");
            std::thread::sleep(Duration::from_millis(2));
        }

        // Check no PTY or pidfd descriptors leaked into either `Processes` child.
        let proc_lines: Vec<String> = {
            let l = proc_log.lock().unwrap();
            l.iter()
                .filter(|e| e.name == proc_a || e.name == proc_b)
                .filter_map(|e| match &e.what {
                    ProcOutput::Stdout(line) => Some(line.clone()),
                    _ => None,
                })
                .collect()
        };
        assert!(!proc_lines.is_empty(), "round {round}: empty Processes fd listing");
        for target in &proc_lines {
            assert!(
                !target.contains("/dev/ptmx") && !target.contains("/dev/pts/") && !target.contains("pidfd"),
                "round {round}: descriptor leaked into Processes child: {target:?} (all: {proc_lines:?})"
            );
        }

        // Check no controller or pidfd descriptors leaked into either PTY child.
        for pty_name in [&pty_a, &pty_b] {
            let bytes: Vec<u8> = {
                let l = pty_log.lock().unwrap();
                l.iter()
                    .filter(|e| e.name == *pty_name)
                    .filter_map(|e| match &e.what {
                        PtyOutput::Output(b) => Some(b.clone()),
                        _ => None,
                    })
                    .flatten()
                    .collect()
            };
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                !text.contains("/dev/ptmx"),
                "round {round}: /dev/ptmx leaked into PTY child: {text:?}"
            );
            assert!(
                !text.contains("pidfd"),
                "round {round}: pidfd leaked into PTY child: {text:?}"
            );
            // Each PTY child should only see one `/dev/pts/N` (its own slave), never its sibling's.
            let pts_set: BTreeSet<&str> = text
                .lines()
                .map(|l| l.trim().trim_end_matches('\r'))
                .filter(|l| l.starts_with("/dev/pts/"))
                .collect();
            assert_eq!(
                pts_set.len(),
                1,
                "round {round}: PTY child saw wrong pts set: {pts_set:?}"
            );
        }

        // Let scope teardown finish before checking parent fd count.
        if rt.is_stepped() {
            let _ = rt.run_until_settled(100_000);
        }
        std::thread::sleep(Duration::from_millis(5));
        let _ = face.pty_kill;

        if round == 2 {
            fds_after_warmup = own_fd_count();
        }
    }

    // Parent process must not accumulate leaked PTY or pidfd descriptors across 25 rounds.
    let settle_start = Instant::now();
    loop {
        if rt.is_stepped() {
            let _ = rt.run_until_settled(100_000);
        }
        let fds_final = own_fd_count();
        if fds_final <= fds_after_warmup + 2 {
            break;
        }
        assert!(
            settle_start.elapsed() < Duration::from_secs(10),
            "parent fd count grew from {fds_after_warmup} to {fds_final} across 25 rounds"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

// Case 10: plugin removal kills sessions and leaves no zombies

fn plugin_removal_kills_sessions(make: &impl Fn() -> Runtime) {
    let mut rig = Rig::new(make());
    rig.spawn(
        "s1",
        sh_spec("trap '' HUP; (trap '' HUP; exec sleep 60) & printf 'M1:%s\\n' \"$!\"; exec sleep 60"),
    );
    rig.spawn(
        "s2",
        sh_spec("(exec sleep 60) & printf 'M2:%s\\n' \"$!\"; exec sleep 60"),
    );

    rig.until("both sessions ready", Duration::from_secs(10), || {
        parse_marker_u32(&rig.text("s1"), "M1:").is_some() && parse_marker_u32(&rig.text("s2"), "M2:").is_some()
    });
    let p1 = rig.pid_of("s1").unwrap();
    let b1 = parse_marker_u32(&rig.text("s1"), "M1:").unwrap();
    let p2 = rig.pid_of("s2").unwrap();
    let b2 = parse_marker_u32(&rig.text("s2"), "M2:").unwrap();

    rig.rt.remove(rig.handle.take().unwrap());
    wait_reaped(&rig.rt, p1);
    wait_reaped(&rig.rt, p2);
    wait_dead(&rig.rt, b1);
    wait_dead(&rig.rt, b2);
}

// Case 11: standalone `end_session`

/// These tests count this process's open files and memory, so they take turns.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

#[test]
fn standalone_end_session_handles_reuse_hup_and_sigkill() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // 1. Spawn a standalone session leader (via python3 `os.setsid()`) that honors SIGHUP.
    let mut hup_child = std::process::Command::new("python3")
        .args([
            "-c",
            "import os, signal, time; os.setsid(); signal.signal(signal.SIGHUP, signal.SIG_DFL); \
             print('UP', flush=True); time.sleep(15)",
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn hup_child");
    {
        use std::io::BufRead;
        let mut r = std::io::BufReader::new(hup_child.stdout.take().unwrap());
        let mut line = String::new();
        r.read_line(&mut line).expect("read UP");
        assert!(line.contains("UP"));
    }
    let pid = hup_child.id();
    let ident = read_process_identity(pid).expect("identity");
    assert_eq!(ident.sid, pid);
    let real_start = ident.start_time_ticks.expect("linux start_time");

    // Wrong expected_leader_start_time -> refused, process untouched.
    let refused = end_session(pid, Some(real_start.wrapping_add(12345)), Duration::from_millis(200));
    assert!(refused.refused, "mismatched start_time must refuse: {refused:?}");
    assert_eq!((refused.hup_sent, refused.kill_sent), (0, 0));
    assert!(alive(pid), "refused end_session must not signal the process");

    // Correct start_time on HUP-honoring session -> ends on SIGHUP before grace, kill_sent == 0.
    let t0 = Instant::now();
    let clean = end_session(pid, Some(real_start), Duration::from_secs(5));
    assert!(!clean.refused);
    assert_eq!(clean.hup_sent, 1);
    assert_eq!(clean.kill_sent, 0);
    assert!(clean.still_alive.is_empty());
    assert!(
        t0.elapsed() < Duration::from_secs(4),
        "should exit early on HUP, took {:?}",
        t0.elapsed()
    );
    let _ = hup_child.wait();

    // 2. Standalone session ignoring SIGHUP with a background job in its own process group.
    let mut nohup_child = std::process::Command::new("python3")
        .args([
            "-c",
            "import os, signal, subprocess, time; \
             os.setsid(); \
             signal.signal(signal.SIGHUP, signal.SIG_IGN); \
             p = subprocess.Popen(['sleep', '15'], preexec_fn=lambda: os.setpgid(0, 0)); \
             print(f'BG:{p.pid}', flush=True); \
             time.sleep(15)",
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn nohup_child");
    let bg_pid = {
        use std::io::BufRead;
        let mut r = std::io::BufReader::new(nohup_child.stdout.take().unwrap());
        let mut line = String::new();
        r.read_line(&mut line).expect("read BG");
        line.trim().strip_prefix("BG:").unwrap().parse::<u32>().unwrap()
    };
    let sid = nohup_child.id();
    let ident2 = read_process_identity(sid).expect("identity2");
    let (bg_pgrp, bg_sid) = proc_pgrp_sid(bg_pid).expect("bg stat");
    assert_ne!(bg_pgrp, sid, "bg must be in its own process group");
    assert_eq!(bg_sid, sid, "bg must be in leader's session");

    let rep = end_session(sid, ident2.start_time_ticks, Duration::from_millis(150));
    assert!(!rep.refused);
    assert!(rep.hup_sent >= 2, "expected both leader and bg HUP'd: {rep:?}");
    assert!(rep.kill_sent >= 2, "expected both leader and bg KILL'd: {rep:?}");
    assert!(rep.still_alive.is_empty(), "survivors: {rep:?}");
    let _ = nohup_child.wait();
    assert!(!alive(sid) && !alive(bg_pid));
}

// Case 12: scoped Ptys (two side by side) and KillWait

struct ScopedOne {
    log: Log,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct ScopedOneFace {
    spawn: funga_stroma::To<Spawn>,
    kill_wait: funga_stroma::To<KillWait>,
}

impl Plugin for ScopedOne {
    type Face = ScopedOneFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<ScopedOneFace, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let f = s.add(Ptys::scoped(deliver).with_kill_grace(Duration::from_millis(120)), key)?;
        s.actor(keep, (deliver, self.log));
        Ok(ScopedOneFace {
            spawn: f.spawn,
            kill_wait: f.kill_wait,
        })
    }
}

#[test]
fn scoped_ptys_and_kill_wait_on_real_runtime() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let rt = Runtime::builder().native_workers(2).build();
    let log_a = Log::default();
    let log_b = Log::default();
    let (_ha, fa) = rt
        .add(ScopedOne { log: log_a.clone() }, "pty-a")
        .expect("first scoped Pty");
    let (_hb, fb) = rt
        .add(ScopedOne { log: log_b.clone() }, "pty-b")
        .expect("two scoped Ptys in separate scopes must coexist without slot collision");

    let (sa, sb, kwa, kwb) = (fa.spawn, fb.spawn, fa.kill_wait, fb.kill_wait);
    rt.block_on(async move {
        assert_eq!(
            sa.ask(Spawn {
                name: "a".into(),
                spec: sh_spec("trap '' HUP; sleep 30")
            })
            .await,
            Ok(Ok(()))
        );
        assert_eq!(
            sb.ask(Spawn {
                name: "b".into(),
                spec: sh_spec("printf 'B_OK\\n'; sleep 30")
            })
            .await,
            Ok(Ok(()))
        );
    })
    .expect("spawn both");

    let start = Instant::now();
    loop {
        let a_started = log_a
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e.what, PtyOutput::Started { .. }));
        let b_ok = log_b
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(&e.what, PtyOutput::Output(b) if String::from_utf8_lossy(b).contains("B_OK")));
        if a_started && b_ok {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for scoped ptys"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    let pid_a = log_a
        .lock()
        .unwrap()
        .iter()
        .find_map(|e| match e.what {
            PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .expect("pid_a");

    let out_a = rt
        .block_on(async move { kwa.ask(KillWait { name: "a".into() }).await })
        .expect("kwa")
        .expect("ask");
    assert_eq!(out_a, KillWaitOutcome::Gone);
    assert!(!alive(pid_a), "pid_a must be dead after KillWait::Gone");

    let out_b = rt
        .block_on(async move { kwb.ask(KillWait { name: "b".into() }).await })
        .expect("kwb")
        .expect("ask");
    assert_eq!(out_b, KillWaitOutcome::Gone);

    let out_missing = rt
        .block_on(async move { kwb.ask(KillWait { name: "missing".into() }).await })
        .expect("missing")
        .expect("ask");
    assert_eq!(out_missing, KillWaitOutcome::NotFound);
}

// Case 12b: before anybody hears of a child

struct Listed {
    log: Log,
    book: Arc<Book>,
    drain: Duration,
}

impl Plugin for Listed {
    type Face = ScopedOneFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<ScopedOneFace, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let ptys = Ptys::scoped(deliver)
            .with_kill_grace(Duration::from_millis(120))
            .with_exit_drain_idle(self.drain)
            .with_register(self.book);
        let f = s.add(ptys, key)?;
        s.actor(keep, (deliver, self.log));
        Ok(ScopedOneFace {
            spawn: f.spawn,
            kill_wait: f.kill_wait,
        })
    }
}

/// By its name: "bad" cannot be written down, "hangs" never comes to an end, the others are safe in 300 ms.
#[derive(Default)]
struct Book {
    log: Log,
    begun: Mutex<Vec<Begun>>,
    /// Whose end was said, what was left, and whether nobody had heard of the end before.
    ended: Mutex<Vec<(Begun, Vec<u32>, bool)>>,
}

impl Book {
    fn has_heard(&self, name: &str, what: fn(&PtyOutput) -> bool) -> bool {
        self.log.lock().unwrap().iter().any(|e| e.name == name && what(&e.what))
    }
    fn end_of(&self, name: &str) -> Vec<(Begun, Vec<u32>, bool)> {
        self.ended
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.0.name == name)
            .cloned()
            .collect()
    }
}

impl Register for Book {
    fn begun(&self, b: &Begun) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
        assert!(!self.has_heard(&b.name, |_| true), "{} was told of already", b.name);
        self.begun.lock().unwrap().push(b.clone());
        let b = b.clone();
        Box::pin(async move {
            async_io::Timer::after(Duration::from_millis(if b.name.starts_with("hangs") {
                60_000
            } else {
                300
            }))
            .await;
            // Even if it has ended long ago, the number is still its own.
            assert_eq!(start_of(b.pid).map(|(start, _)| start), b.start, "{}", b.name);
            if b.name.starts_with("bad") {
                Err("the disk is full".into())
            } else {
                Ok(())
            }
        })
    }
    fn ended(&self, b: &Begun, left: &[u32]) {
        let first = !self.has_heard(&b.name, |w| {
            matches!(w, PtyOutput::Exited(_) | PtyOutput::SpawnFailed(_))
        });
        self.ended.lock().unwrap().push((b.clone(), left.to_vec(), first));
    }
}

/// Start time, whether it is a zombie.
fn start_of(pid: u32) -> Option<(u64, bool)> {
    let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest: Vec<&str> = raw.rsplit(')').next()?.split_whitespace().collect();
    Some((rest[19].parse().ok()?, rest[0] == "Z"))
}

struct Desk {
    rt: Runtime,
    f: ScopedOneFace,
    book: Arc<Book>,
    plugin: Option<funga_stroma::PluginHandle>,
}

impl Desk {
    fn new(drain: Duration) -> Self {
        let rt = Runtime::builder().native_workers(2).build();
        let log = Log::default();
        let book = Arc::new(Book {
            log: log.clone(),
            ..Book::default()
        });
        let (plugin, f) = rt
            .add(
                Listed {
                    log,
                    book: book.clone(),
                    drain,
                },
                "listed",
            )
            .expect("listed");
        Self {
            rt,
            f,
            book,
            plugin: Some(plugin),
        }
    }
    fn of(&self, name: &str) -> Vec<PtyOutput> {
        self.book
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.name == name)
            .map(|e| e.what.clone())
            .collect()
    }
    fn until(&self, what: &str, limit: u64, done: impl Fn() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(
                start.elapsed() < Duration::from_secs(limit),
                "timed out waiting for {what}: {:?}",
                self.book.log.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    fn spawn(&self, name: &str, script: &str) -> Begun {
        let (f, m) = (
            self.f,
            Spawn {
                name: name.into(),
                spec: sh_spec(script),
            },
        );
        assert_eq!(
            self.rt.block_on(async move { f.spawn.ask(m).await }).unwrap(),
            Ok(Ok(()))
        );
        self.until("its entry", 10, || {
            self.book.begun.lock().unwrap().iter().any(|b| b.name == name)
        });
        self.book
            .begun
            .lock()
            .unwrap()
            .iter()
            .find(|b| b.name == name)
            .unwrap()
            .clone()
    }
    fn kill(&self, name: &str) {
        let (f, name) = (self.f, name.to_owned());
        assert_eq!(
            self.rt
                .block_on(async move { f.kill_wait.ask(KillWait { name }).await })
                .unwrap(),
            Ok(KillWaitOutcome::Gone)
        );
    }
    /// Its end was said once, and nothing was left of it.
    fn ended_once(&self, child: &Begun) {
        assert_eq!(self.book.end_of(&child.name), [(child.clone(), Vec::new(), true)]);
    }
}

impl Drop for Desk {
    fn drop(&mut self) {
        self.plugin.take().into_iter().for_each(|p| self.rt.remove(p));
        self.rt.shutdown();
    }
}

fn number_in(file: &std::path::Path) -> u32 {
    let start = Instant::now();
    loop {
        if let Some(pid) = fs::read_to_string(file)
            .ok()
            .filter(|t| t.ends_with('\n'))
            .and_then(|t| t.trim().parse().ok())
        {
            return pid;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "nothing in {}",
            file.display()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_child_is_told_of_only_when_its_owner_has_written_it_down() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let d = Desk::new(Duration::from_millis(50));
    let start = Instant::now();
    let hangs = d.spawn("hangs", "trap '' HUP; sleep 30");
    let killed = d.spawn("hangs-and-is-killed", "trap '' HUP; sleep 30");

    // One that is over at once: all of it is told, in order.
    let short = d.spawn("ok", "echo hello; exit 3");
    d.until("its end", 10, || {
        matches!(d.of("ok").last(), Some(PtyOutput::Exited(_)))
    });
    let told = d.of("ok");
    assert_eq!(told[0], PtyOutput::Started { pid: short.pid });
    assert!(
        matches!(&told[1], PtyOutput::Output(b) if b == b"hello\r\n"),
        "{told:?}"
    );
    assert!(
        matches!(told[2], PtyOutput::Exited(e) if e.code == Some(3)) && told.len() == 3,
        "{told:?}"
    );
    d.ended_once(&short);

    // One that could not be written down was not started, and nothing is left of it when that is said, also if it has
    // exited by then.
    let file = std::env::temp_dir().join(format!("pty-bad-{}", std::process::id()));
    let bad = d.spawn("bad", "trap '' HUP; sleep 30 & sleep 30");
    let bad_job = d.spawn(
        "bad-and-over",
        &format!("trap '' HUP; sleep 30 & echo $! > {}; exit 0", file.display()),
    );
    let job = number_in(&file);
    for (child, pid) in [(&bad, bad.pid), (&bad_job, job)] {
        d.until("the refusal", 10, || !d.of(&child.name).is_empty());
        assert_eq!(d.of(&child.name), [PtyOutput::SpawnFailed("the disk is full".into())]);
        assert!(!alive(pid), "it was said before its end");
        d.ended_once(child);
    }
    let _ = fs::remove_file(file);

    // Killed while it is asked for: that does not wait for the answer.
    d.kill("hangs-and-is-killed");
    assert!(!alive(killed.pid) && d.of("hangs-and-is-killed").is_empty());
    d.ended_once(&killed);

    // Never answered: given up, and ended.
    assert!(start.elapsed() < REGISTER_LIMIT && alive(hangs.pid));
    d.until("the limit", 15, || !d.of("hangs").is_empty());
    assert!(start.elapsed() >= REGISTER_LIMIT);
    assert_eq!(d.of("hangs"), [PtyOutput::SpawnFailed("no answer within 8 s".into())]);
    assert!(!alive(hangs.pid));
    d.ended_once(&hangs);
}

/// Both ends at once, in each order. By itself is what had exited before the first signal; its job is left alone.
#[test]
fn an_exit_and_a_kill_at_once_are_one_end_and_the_first_counts() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // Long enough that the kill always comes while the last output is waited for.
    let d = Desk::new(Duration::from_secs(3));
    let file = |n: &str| std::env::temp_dir().join(format!("pty-both-{}-{n}", std::process::id()));
    // The shell waits until its job ignores the hangup: the kernel sends one when a session's leader exits, and that is
    // not what is tested here.
    let job = |n: &str| {
        format!(
            "sh -c 'trap \"\" HUP; echo $$ > {0}; exec sleep 8' & while [ ! -s {0} ]; do sleep 0.01; done",
            file(n).display()
        )
    };

    // First the exit: seen by its supervisor, but nobody has heard of it.
    let one = d.spawn("exit-first", &format!("{}; exit 0", job("a")));
    let jobs = number_in(&file("a"));
    d.until("the exit", 10, || start_of(one.pid).is_none());
    assert!(!d.book.has_heard("exit-first", |w| matches!(w, PtyOutput::Exited(_))));
    d.kill("exit-first");
    assert!(alive(jobs), "a shell that had ended by itself takes its job along");
    d.ended_once(&one);

    // First the exit, and not even its supervisor has seen it: it waits for the entry.
    let two = d.spawn("hangs-exit-first", &format!("{}; exit 0", job("b")));
    let jobs_b = number_in(&file("b"));
    d.until("the exit", 10, || start_of(two.pid).is_some_and(|(_, zombie)| zombie));
    d.kill("hangs-exit-first");
    assert!(alive(jobs_b));
    d.ended_once(&two);

    // First the kill: the shell exits because of it, and all goes.
    let three = d.spawn(
        "kill-first",
        &format!("trap 'exit 0' HUP; {}; while :; do sleep 0.02; done", job("c")),
    );
    let jobs_c = number_in(&file("c"));
    d.kill("kill-first");
    assert!(
        !alive(jobs_c) && !alive(three.pid),
        "something of a killed terminal is left"
    );
    d.ended_once(&three);

    // At any moment: one end, and what is said of it is true.
    for n in 0..8u64 {
        let name = format!("any-{n}");
        let child = d.spawn(&name, &format!("{}; sleep 0.{:03}", job(&name), 288 + 3 * n));
        let jobs = number_in(&file(&name));
        std::thread::sleep(Duration::from_millis(300));
        d.kill(&name);
        d.ended_once(&child);
        assert!(!alive(child.pid));
        assert!(alive(jobs) || start_of(jobs).is_none_or(|(_, zombie)| zombie));
        let _ = fs::remove_file(file(&name));
    }
    for n in ["a", "b", "c"] {
        fs::remove_file(file(n)).unwrap();
    }
}

/// Whatever ends the supervisor, the end is owed.
#[test]
fn a_child_whose_plugin_goes_is_ended_and_that_is_said() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let mut d = Desk::new(Duration::from_millis(50));
    let all = [d.spawn("runs", "trap '' HUP; sleep 30"), d.spawn("hangs", "sleep 30")];
    d.until("it runs", 10, || !d.of("runs").is_empty());
    d.rt.remove(d.plugin.take().unwrap());
    d.until("both ends", 10, || d.book.ended.lock().unwrap().len() == 2);
    for child in &all {
        assert!(!alive(child.pid));
        d.ended_once(child);
    }
}

#[derive(Clone, Copy)]
enum OwnerPanicMode {
    /// Panic on the exact first paced chunk (`bytes >= 64 KiB || chunks >= 16`), then accept all
    /// subsequent chunks normally.
    FirstPacedChunk,
    /// Panic on every `PtyOutput::Output` chunk; still record `Started` and `Exited`.
    EveryOutputChunk,
}

struct PanicOwnerState {
    mode: OwnerPanicMode,
    bytes_since_sync: usize,
    chunks_since_sync: usize,
    panics: usize,
    log: Vec<PtyEvent>,
}

struct PanickingScopedOwner {
    state: Arc<Mutex<PanicOwnerState>>,
}

#[derive(Clone, Copy, funga_stroma::Face)]
struct PanickingScopedFace {
    spawn: funga_stroma::To<Spawn>,
    write: funga_stroma::To<Write>,
}

impl Plugin for PanickingScopedOwner {
    type Face = PanickingScopedFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<PanickingScopedFace, SetupError> {
        let deliver = s.private_message::<PtyEvent>(());
        let f = s.add(Ptys::scoped(deliver).with_kill_grace(Duration::from_millis(120)), key)?;
        s.actor(
            |m: In<PtyEvent>, st: Config<Arc<Mutex<PanicOwnerState>>>| {
                let ev = m.into_inner();
                let mut g = st.lock().unwrap_or_else(|e| e.into_inner());
                if let PtyOutput::Output(ref bytes) = ev.what {
                    match g.mode {
                        OwnerPanicMode::FirstPacedChunk => {
                            g.bytes_since_sync = g.bytes_since_sync.saturating_add(bytes.len());
                            g.chunks_since_sync = g.chunks_since_sync.saturating_add(1);
                            if g.bytes_since_sync >= 64 * 1024 || g.chunks_since_sync >= 16 {
                                g.bytes_since_sync = 0;
                                g.chunks_since_sync = 0;
                                if g.panics == 0 {
                                    g.panics += 1;
                                    drop(g);
                                    panic!("planted panic on paced chunk");
                                }
                            }
                        }
                        OwnerPanicMode::EveryOutputChunk => {
                            g.panics += 1;
                            drop(g);
                            panic!("planted panic on every output chunk");
                        }
                    }
                }
                g.log.push(ev);
            },
            (deliver, self.state),
        );
        Ok(PanickingScopedFace {
            spawn: f.spawn,
            write: f.write,
        })
    }
}

#[test]
fn scoped_pty_survives_owner_panic_on_paced_and_every_chunk() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let rt = Runtime::builder().native_workers(2).build();

    // Case 1: owner panics on the exact paced `deliver.ask` chunk. Program must stay alive,
    // later output must still arrive, and `Exited(0)` must be delivered.
    let st1 = Arc::new(Mutex::new(PanicOwnerState {
        mode: OwnerPanicMode::FirstPacedChunk,
        bytes_since_sync: 0,
        chunks_since_sync: 0,
        panics: 0,
        log: Vec::new(),
    }));
    let (_h1, f1) = rt
        .add(PanickingScopedOwner { state: st1.clone() }, "panic-paced")
        .expect("add 1");
    let sp1 = f1.spawn;
    let wr1 = f1.write;
    rt.block_on(async move {
        assert_eq!(
            sp1.ask(Spawn {
                name: "p1".into(),
                spec: sh_spec(
                    "stty -echo; dd if=/dev/zero bs=4096 count=24 2>/dev/null | tr '\\0' 'X'; \
                     printf '\\nREADY_1\\n'; read _go; printf 'AFTER_PACED_PANIC\\n'; exit 0"
                ),
            })
            .await,
            Ok(Ok(()))
        );
    })
    .expect("spawn p1");

    let start = Instant::now();
    loop {
        let (panics, ready) = {
            let g = st1.lock().unwrap_or_else(|e| e.into_inner());
            let ready = g.log.iter().any(|e| match &e.what {
                PtyOutput::Output(b) => String::from_utf8_lossy(b).contains("READY_1"),
                _ => false,
            });
            (g.panics, ready)
        };
        if panics >= 1 && ready {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for paced panic + READY_1 (panics={panics}, ready={ready})"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let pid1 = st1
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .log
        .iter()
        .find_map(|e| match e.what {
            PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .expect("pid1");
    assert!(alive(pid1), "shell must stay alive after owner panics on paced chunk");

    rt.block_on(async move {
        wr1.ask(Write {
            name: "p1".into(),
            bytes: b"go\n".to_vec(),
        })
        .await
        .expect("ask")
        .expect("write");
    })
    .expect("write p1");

    let start = Instant::now();
    loop {
        let done = {
            let g = st1.lock().unwrap_or_else(|e| e.into_inner());
            let has_after = g.log.iter().any(|e| match &e.what {
                PtyOutput::Output(b) => String::from_utf8_lossy(b).contains("AFTER_PACED_PANIC"),
                _ => false,
            });
            let exited = g.log.iter().any(|e| {
                matches!(
                    e.what,
                    PtyOutput::Exited(Exit {
                        code: Some(0),
                        signal: None
                    })
                )
            });
            has_after && exited
        };
        if done {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for AFTER_PACED_PANIC + Exited(0)"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    wait_reaped(&rt, pid1);

    // Case 2: owner panics on every output chunk (including paced chunks). Program must still
    // live, respond to input, and deliver `Exited(7)`.
    let st2 = Arc::new(Mutex::new(PanicOwnerState {
        mode: OwnerPanicMode::EveryOutputChunk,
        bytes_since_sync: 0,
        chunks_since_sync: 0,
        panics: 0,
        log: Vec::new(),
    }));
    let (_h2, f2) = rt
        .add(PanickingScopedOwner { state: st2.clone() }, "panic-every")
        .expect("add 2");
    let sp2 = f2.spawn;
    let wr2 = f2.write;
    rt.block_on(async move {
        assert_eq!(
            sp2.ask(Spawn {
                name: "p2".into(),
                spec: sh_spec(
                    "stty -echo; dd if=/dev/zero bs=4096 count=20 2>/dev/null | tr '\\0' 'Y'; \
                     read _go; exit 7"
                ),
            })
            .await,
            Ok(Ok(()))
        );
    })
    .expect("spawn p2");

    let start = Instant::now();
    loop {
        let (panics, pid_opt) = {
            let g = st2.lock().unwrap_or_else(|e| e.into_inner());
            let pid = g.log.iter().find_map(|e| match e.what {
                PtyOutput::Started { pid } => Some(pid),
                _ => None,
            });
            (g.panics, pid)
        };
        if panics >= 4 && pid_opt.is_some() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for panics on p2 (panics={panics})"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // Give the burst a moment to finish its paced syncs, then confirm the shell is still alive.
    std::thread::sleep(Duration::from_millis(100));
    let pid2 = st2
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .log
        .iter()
        .find_map(|e| match e.what {
            PtyOutput::Started { pid } => Some(pid),
            _ => None,
        })
        .expect("pid2");
    assert!(
        alive(pid2),
        "shell must stay alive even when owner panics on every output chunk"
    );

    rt.block_on(async move {
        wr2.ask(Write {
            name: "p2".into(),
            bytes: b"go\n".to_vec(),
        })
        .await
        .expect("ask")
        .expect("write");
    })
    .expect("write p2");

    let start = Instant::now();
    loop {
        let exited_7 = st2.lock().unwrap_or_else(|e| e.into_inner()).log.iter().any(|e| {
            matches!(
                e.what,
                PtyOutput::Exited(Exit {
                    code: Some(7),
                    signal: None
                })
            )
        });
        if exited_7 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for Exited(7) on p2"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    wait_reaped(&rt, pid2);
}

// Runners (stepped and real)

fn all_on(make: impl Fn() -> Runtime) {
    let rig = Rig::new(make());
    bytes_argv0_env_cwd_and_signals(&rig);
    exit_ordering_and_background_jobs(&rig);
    resize_and_refusals(&rig);
    interactive_bash_bg_jobs_killed(&rig);
    ignores_sighup_and_stopped_job(&rig);
    refusals_spawn_failure_and_kill_before_spawn(&rig);
    drop(rig);

    burst_50mb_slow_owner_bounded_memory(&make);
    stalled_writer_and_sibling_isolation(&make);
    no_fd_leaks_concurrent_processes(&make);
    plugin_removal_kills_sessions(&make);

    // Final invariant: zero zombie children left behind by our tests.
    let start = Instant::now();
    while !own_zombie_children().is_empty() && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        own_zombie_children().is_empty(),
        "zombies left behind: {:?}",
        own_zombie_children()
    );
}

#[test]
fn ptys_on_the_stepped_runtime() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    all_on(|| Runtime::stepped(42));
}

#[test]
fn ptys_on_the_real_runtime() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    all_on(|| Runtime::builder().native_workers(2).build());
}

/// A tight receiver queue must deliver all bytes without silent `TooLarge`
/// drops, and an unrecoverable delivery failure (receiver removed / `Gone`, or impossibly small
/// queue) must end the session before `Ended` frees the PTY name and decrements `running`.
fn pty_undeliverable_events_on(make: impl Fn() -> Runtime) {
    // Part A: tight 1 KiB per-message queue — 8 KiB output arrives whole, contiguous seq, clean exit.
    {
        struct BoundedPtyOwner {
            log: Log,
            queue: funga_stroma::Queue,
        }
        impl Plugin for BoundedPtyOwner {
            type Face = PtysFace;
            fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
                let deliver = s.private_message_with::<PtyEvent>((), self.queue);
                let face = s.add(Ptys::new(deliver).with_kill_grace(Duration::from_millis(100)), "ptys")?;
                s.actor(keep, (deliver, self.log));
                Ok(face)
            }
        }

        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                BoundedPtyOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue {
                        places: 64,
                        bytes: 64 * 1024,
                    },
                },
                "bounded-pty",
            )
            .expect("bounded pty owner");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn("tight", sh_spec("stty -echo; printf '%08192d' 7; exit 0"));
        rig.until("tight exit", Duration::from_secs(6), || rig.exited("tight").is_some());
        let text = rig.text("tight");
        let zeros = text.bytes().filter(|&b| b == b'0').count();
        let sevens = text.bytes().filter(|&b| b == b'7').count();
        assert_eq!(
            (zeros, sevens),
            (8191, 1),
            "tight receiver queue dropped PTY bytes: got len {}",
            text.len()
        );
        rig.members_become(&[]);
        assert_eq!(rig.facts().running, 0);
    }

    // Part B: receiver removed mid-stream (`Gone`) — session must be killed and reaped before
    // the registry clears the name and decrements `running`.
    {
        struct PtyRecvOnly(Log);
        impl Plugin for PtyRecvOnly {
            type Face = funga_stroma::To<PtyEvent>;
            fn build(self, _key: Key, s: &mut Setup) -> Result<funga_stroma::To<PtyEvent>, SetupError> {
                let deliver = s.message::<PtyEvent>(());
                s.actor(keep, (deliver, self.0));
                Ok(deliver)
            }
        }

        let rt = make();
        let log = Log::default();
        let (recv_h, deliver) = rt.add(PtyRecvOnly(log.clone()), "pty-recv").expect("recv");
        let (_ptys_h, face) = rt
            .add(Ptys::new(deliver).with_kill_grace(Duration::from_millis(100)), "ptys")
            .expect("ptys");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn("gone-pty", sh_spec("echo UP; while :; do echo tick; sleep 0.01; done"));
        rig.until("gone-pty UP", Duration::from_secs(6), || {
            rig.text("gone-pty").contains("UP")
        });
        let pid = rig
            .of("gone-pty")
            .into_iter()
            .find_map(|o| match o {
                PtyOutput::Started { pid } => Some(pid),
                _ => None,
            })
            .expect("pid");
        assert!(alive(pid));

        rig.rt.remove(recv_h);

        let start = Instant::now();
        while !rig.members().is_empty() || rig.facts().running != 0 {
            if rig.rt.is_stepped() {
                let _ = rig.rt.run_until_settled(100_000);
            }
            if start.elapsed() >= Duration::from_secs(4) {
                let _ = rig.kill("gone-pty");
                wait_reaped(&rig.rt, pid);
                panic!(
                    "pty wedged when receiver went Gone; members: {:?}, facts: {:?}",
                    rig.members(),
                    rig.facts()
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!alive(pid), "pty pid {pid} still alive after registry cleared its name");
        assert_eq!(rig.facts().running, 0);
    }

    // Part C: receiver queue too small for control events is refused at setup (8 bytes/msg) or at
    // `Spawn` when the PTY's name pushes control events over the budget; no child runs.
    {
        struct TinyPtyOwner {
            log: Log,
            queue: funga_stroma::Queue,
        }
        impl Plugin for TinyPtyOwner {
            type Face = PtysFace;
            fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
                let deliver = s.private_message_with::<PtyEvent>((), self.queue);
                let face = s.add(Ptys::new(deliver).with_kill_grace(Duration::from_millis(100)), "ptys")?;
                s.actor(keep, (deliver, self.log));
                Ok(face)
            }
        }

        let rt = make();
        let err = rt
            .add(
                TinyPtyOwner {
                    log: Log::default(),
                    queue: funga_stroma::Queue {
                        places: 64,
                        bytes: 64 * 8,
                    },
                },
                "tiny-pty",
            )
            .err()
            .expect("8-byte PTY receiver budget must be refused at setup");
        assert!(
            err.to_string().contains("control event"),
            "unexpected setup error: {err}"
        );

        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                TinyPtyOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue { places: 1, bytes: 48 },
                },
                "tight-pty-name",
            )
            .expect("48-byte queue fits short names");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        let err = rig
            .try_spawn(&"p".repeat(40), sh_spec("echo should_never_run"))
            .expect_err("over-budget PTY name must be refused at Spawn");
        assert!(err.contains("control events"), "unexpected spawn error: {err}");
        assert!(rig.members().is_empty());
        assert_eq!(rig.facts().running, 0);
        assert_eq!(rig.facts().spawned, 0);
    }
}

#[test]
fn pty_undeliverable_events_stepped() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for seed in 1..=3u64 {
        pty_undeliverable_events_on(|| Runtime::stepped(seed));
    }
}

#[test]
fn pty_undeliverable_events_real() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    pty_undeliverable_events_on(|| Runtime::builder().native_workers(2).build());
}

/// Fault 5: `Ptys::scoped` with a slow owner that declares only 1 queue place (and with a small
/// byte budget) must deliver every byte in order with contiguous `seq` and zero loss; and if the
/// owner goes away while `Ptys::scoped` is waiting for admission, nothing may hang or stay behind.
fn scoped_pty_one_place_mailbox_on(make: impl Fn() -> Runtime) {
    struct SlowScopedOwner {
        log: Log,
        queue: funga_stroma::Queue,
        delay: Duration,
    }

    impl Plugin for SlowScopedOwner {
        type Face = PtysFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
            let deliver = s.private_message_with::<PtyEvent>((), self.queue);
            let face = s.add(
                Ptys::scoped(deliver).with_kill_grace(Duration::from_millis(100)),
                "ptys",
            )?;
            let delay = self.delay;
            s.actor(
                move |m: In<PtyEvent>, log: Config<Log>| {
                    let ev = m.into_inner();
                    if !delay.is_zero() && matches!(ev.what, PtyOutput::Output(_)) {
                        std::thread::sleep(delay);
                    }
                    log.lock().unwrap().push(ev);
                },
                (deliver, self.log),
            );
            Ok(face)
        }
    }

    // Part A: slow owner with 1 queue place and 8 KiB budget receives > 96 KiB (> 16 chunks,
    // crossing both PACED_SYNC_BYTES and PACED_SYNC_CHUNKS) without losing a single byte.
    {
        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                SlowScopedOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue {
                        places: 1,
                        bytes: 8 * 1024,
                    },
                    delay: Duration::from_millis(2),
                },
                "slow-1place",
            )
            .expect("slow scoped owner");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        // 24 x 4096 = 98,304 bytes of 'A', followed by 'Z'.
        rig.spawn(
            "oneplace",
            sh_spec("stty -echo; dd if=/dev/zero bs=4096 count=24 2>/dev/null | tr '\\0' 'A'; printf Z; exit 0"),
        );
        rig.until("oneplace exit", Duration::from_secs(15), || {
            rig.exited("oneplace").is_some()
        });
        let text = rig.text("oneplace");
        let a_count = text.bytes().filter(|&b| b == b'A').count();
        let z_count = text.bytes().filter(|&b| b == b'Z').count();
        assert_eq!(
            (a_count, z_count),
            (24 * 4096, 1),
            "1-place scoped mailbox lost bytes: got {a_count} A's and {z_count} Z's"
        );
        rig.members_become(&[]);
        assert_eq!(rig.facts().running, 0);
    }

    // Part B: 1 queue place with a small 1 KiB byte budget receives 20 KiB intact in order.
    {
        let rt = make();
        let log = Log::default();
        let (_h, face) = rt
            .add(
                SlowScopedOwner {
                    log: log.clone(),
                    queue: funga_stroma::Queue { places: 1, bytes: 1024 },
                    delay: Duration::from_millis(1),
                },
                "small-1place",
            )
            .expect("small scoped owner");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn(
            "small1",
            sh_spec("stty -echo; dd if=/dev/zero bs=1024 count=20 2>/dev/null | tr '\\0' 'B'; printf E; exit 0"),
        );
        rig.until("small1 exit", Duration::from_secs(15), || {
            rig.exited("small1").is_some()
        });
        let text = rig.text("small1");
        let b_count = text.bytes().filter(|&b| b == b'B').count();
        let e_count = text.bytes().filter(|&b| b == b'E').count();
        assert_eq!(
            (b_count, e_count),
            (20 * 1024, 1),
            "1-place 1 KiB scoped mailbox lost bytes: got {b_count} B's and {e_count} E's"
        );
        rig.members_become(&[]);
        assert_eq!(rig.facts().running, 0);
    }

    // Part C: owner plugin is removed while `Ptys::scoped` is waiting for admission on a 1-place
    // mailbox; nothing may hang or leave processes behind.
    {
        struct BlockingScopedRecv {
            log: Log,
            gate: Arc<async_channel::Receiver<()>>,
        }
        impl Plugin for BlockingScopedRecv {
            type Face = funga_stroma::To<PtyEvent>;
            fn build(self, _key: Key, s: &mut Setup) -> Result<funga_stroma::To<PtyEvent>, SetupError> {
                let deliver = s.message_with::<PtyEvent>(
                    (),
                    funga_stroma::Queue {
                        places: 1,
                        bytes: 2 * 1024,
                    },
                );
                let gate = self.gate;
                s.actor(
                    move |m: In<PtyEvent>, log: Config<Log>| {
                        let gate = gate.clone();
                        let log = log.clone();
                        async move {
                            let ev = m.into_inner();
                            let is_out = matches!(ev.what, PtyOutput::Output(_));
                            log.lock().unwrap().push(ev);
                            if is_out {
                                // Hold this single slot occupied until the test removes us.
                                let _ = gate.recv().await;
                            }
                        }
                    },
                    (deliver, self.log),
                );
                Ok(deliver)
            }
        }

        let rt = make();
        let log = Log::default();
        let (gate_tx, gate_rx) = async_channel::bounded::<()>(1);
        let (recv_h, deliver) = rt
            .add(
                BlockingScopedRecv {
                    log: log.clone(),
                    gate: Arc::new(gate_rx),
                },
                "blocking-recv",
            )
            .expect("blocking recv");
        let (_ptys_h, face) = rt
            .add(
                Ptys::scoped(deliver).with_kill_grace(Duration::from_millis(100)),
                "scoped-ptys",
            )
            .expect("scoped ptys");
        let rig = Rig {
            rt,
            face,
            log,
            handle: None,
        };
        rig.spawn(
            "gone-wait",
            sh_spec("stty -echo; while :; do dd if=/dev/zero bs=2048 count=1 2>/dev/null | tr '\\0' 'X'; done"),
        );
        rig.until("first output held in 1-place recv", Duration::from_secs(6), || {
            rig.log
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.name == "gone-wait" && matches!(e.what, PtyOutput::Output(_)))
        });
        let pid = rig
            .log
            .lock()
            .unwrap()
            .iter()
            .find_map(|e| (e.name == "gone-wait").then_some(&e.what))
            .and_then(|w| match w {
                PtyOutput::Started { pid } => Some(*pid),
                _ => None,
            })
            .expect("pid");
        assert!(alive(pid));

        // Give the pacer a moment to queue behind the single occupied place, then remove the owner.
        std::thread::sleep(Duration::from_millis(20));
        drop(gate_tx);
        rig.rt.remove(recv_h);

        let start = Instant::now();
        while !rig.members().is_empty() || rig.facts().running != 0 {
            if rig.rt.is_stepped() {
                let _ = rig.rt.run_until_settled(100_000);
            }
            if start.elapsed() >= Duration::from_secs(5) {
                let _ = rig.kill("gone-wait");
                wait_reaped(&rig.rt, pid);
                panic!(
                    "scoped pty hung when 1-place owner went Gone; members: {:?}, facts: {:?}",
                    rig.members(),
                    rig.facts()
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!alive(pid), "pty pid {pid} still alive after owner went Gone");
        assert_eq!(rig.facts().running, 0);
    }
}

#[test]
fn scoped_pty_one_place_mailbox_stepped() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for seed in 1..=3u64 {
        scoped_pty_one_place_mailbox_on(|| Runtime::stepped(seed));
    }
}

#[test]
fn scoped_pty_one_place_mailbox_real() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    scoped_pty_one_place_mailbox_on(|| Runtime::builder().native_workers(2).build());
}

/// Rapid `Resize(B)` and `Resize(C)` right behind `Spawn(A)` must always
/// leave both the kernel terminal (`stty size`) and `ptys` family state at `C`.
fn resize_race_during_start_on(make: impl Fn() -> Runtime, rounds: usize) {
    let size_a = PtySize { rows: 24, cols: 80 };
    let size_b = PtySize { rows: 30, cols: 100 };
    let size_c = PtySize { rows: 50, cols: 120 };
    let rig = Rig::new(make());
    for round in 0..rounds {
        let name = format!("rsz-{round}");
        let (spawn, resize, write) = (rig.face.spawn, rig.face.resize, rig.face.write);
        let n1 = name.clone();
        let n2 = name.clone();
        let n3 = name.clone();
        let n4 = name.clone();
        rig.ask(async move {
            let s = spawn
                .start_ask(Spawn {
                    name: n1,
                    spec: PtySpec {
                        size: size_a,
                        ..sh_spec("stty -echo; read _go; stty size; exit 0")
                    },
                })
                .await
                .unwrap();
            let r1 = resize.start_ask(Resize { name: n2, size: size_b }).await.unwrap();
            let r2 = resize.start_ask(Resize { name: n3, size: size_c }).await.unwrap();
            assert_eq!(s.await, Ok(Ok(())));
            assert_eq!(r1.await, Ok(Ok(())));
            assert_eq!(r2.await, Ok(Ok(())));
        });
        // Wait for `Started`, by which time startup attachment has applied `size_c` and published
        // it to `ptys`, then verify state and release the child to print `stty size`.
        rig.until("resize started", Duration::from_secs(6), || rig.pid_of(&name).is_some());
        let pty_state = {
            let fam = rig.face.ptys;
            let n = name.clone();
            rig.ask(async move { fam.get(n).await })
        };
        if let Some(p) = pty_state {
            assert_eq!(p.size, size_c, "round {round}: state size != C");
        }
        rig.ask(async move {
            assert_eq!(
                write
                    .ask(Write {
                        name: n4,
                        bytes: b"go\n".to_vec(),
                    })
                    .await,
                Ok(Ok(()))
            );
        });
        rig.until("resize exit", Duration::from_secs(6), || rig.exited(&name).is_some());
        let text = rig.text(&name);
        assert!(
            text.contains("50 120"),
            "round {round}: expected kernel terminal size '50 120', got {text:?}"
        );
        rig.members_become(&[]);
    }
}

#[test]
fn resize_race_during_start_stepped() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for seed in 1..=3u64 {
        resize_race_during_start_on(|| Runtime::stepped(seed), 3);
    }
}

#[test]
fn resize_race_during_start_real() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    resize_race_during_start_on(|| Runtime::builder().native_workers(2).build(), 15);
}

/// Duplicate early `Kill` or `KillWait` for the same PTY name must only refuse the next
/// `Spawn` once, not stack tombstones in `killed_before_start`.
#[test]
fn duplicate_early_kill_leaves_one_tombstone() {
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for rt in [
        Runtime::stepped(51),
        Runtime::stepped(52),
        Runtime::builder().native_workers(2).build(),
    ] {
        let rig = Rig::new(rt);
        assert!(!rig.kill("dup_k"));
        assert!(!rig.kill("dup_k"));
        assert!(rig.try_spawn("dup_k", sh_spec("echo nope")).is_err());
        rig.spawn("dup_k", sh_spec("printf 'OK_K\\n'; exit 0"));
        rig.until("dup_k exit", Duration::from_secs(6), || rig.exited("dup_k").is_some());
        assert!(rig.text("dup_k").contains("OK_K"));
        rig.members_become(&[]);

        let kw = rig.face.kill_wait;
        assert_eq!(
            rig.ask(async move { kw.ask(KillWait { name: "dup_kw".into() }).await }),
            Ok(KillWaitOutcome::NotFound)
        );
        let kw = rig.face.kill_wait;
        assert_eq!(
            rig.ask(async move { kw.ask(KillWait { name: "dup_kw".into() }).await }),
            Ok(KillWaitOutcome::NotFound)
        );
        assert!(rig.try_spawn("dup_kw", sh_spec("echo nope")).is_err());
        rig.spawn("dup_kw", sh_spec("printf 'OK_KW\\n'; exit 0"));
        rig.until("dup_kw exit", Duration::from_secs(6), || rig.exited("dup_kw").is_some());
        assert!(rig.text("dup_kw").contains("OK_KW"));
        rig.members_become(&[]);
    }
}

#[test]
fn terminal_delivery_cannot_hold_kill_wait_and_a_failed_register_releases_the_run() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Probe {
        fail: bool,
        ended: Arc<AtomicUsize>,
        gate: async_channel::Receiver<()>,
    }
    impl Register for Probe {
        fn begun(&self, _: &Begun) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
            let fail = self.fail;
            Box::pin(async move {
                assert!(!fail, "injected registration panic");
                Ok(())
            })
        }
        fn ended(&self, _: &Begun, _: &[u32]) {
            self.ended.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl Plugin for Probe {
        type Face = PtysFace;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let deliver = s.private_message_with::<PtyEvent>((), funga_stroma::Queue { places: 1, bytes: 4096 });
            let gate = self.gate.clone();
            s.actor(
                move |_: In<PtyEvent>| {
                    let gate = gate.clone();
                    async move {
                        let _ = gate.recv().await;
                    }
                },
                deliver,
            );
            s.add(Ptys::scoped(deliver).with_register(Arc::new(self)), "ptys")
        }
    }

    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    for fail in [true, false] {
        let rt = Runtime::stepped(21);
        let ended = Arc::new(AtomicUsize::new(0));
        let (release, gate) = async_channel::bounded(1);
        let (_, face) = rt
            .add(
                Probe {
                    fail,
                    ended: ended.clone(),
                    gate,
                },
                (),
            )
            .unwrap();
        let child = Spawn {
            name: "x".into(),
            spec: sh_spec("printf x"),
        };
        rt.block_on(face.spawn.ask(child)).unwrap().unwrap().unwrap();
        let start = Instant::now();
        while ended.load(Ordering::SeqCst) == 0 {
            rt.run_until_settled(10000);
            assert!(start.elapsed() < Duration::from_secs(4));
            std::thread::sleep(Duration::from_millis(2));
        }
        rt.run_until_settled(10000);
        if fail {
            assert_eq!(face.facts.get().unwrap().unwrap().spawn_failed, 1);
        } else {
            // Started holds the owner and Output fills the only remaining place.
            let answer = face
                .kill_wait
                .ask_timeout(KillWait { name: "x".into() }, Duration::from_secs(1));
            rt.advance_by(Duration::from_secs(2), 10000);
            assert_eq!(rt.block_on(answer).unwrap(), Ok(KillWaitOutcome::Gone));
        }
        drop(release);
        rt.run_until_settled(10000);
        assert_eq!(ended.load(Ordering::SeqCst), 1);
        assert_eq!(face.facts.get().unwrap().unwrap().running, 0);
        assert!(rt.family_keys(face.ptys).is_empty());
    }
}

/// A selected answer must stay attached to its caller after the retained
/// history fills. The oldest unselected result is then gone, the newest stays.
#[test]
fn selected_kill_wait_outlives_report_eviction() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let rig = Rig::new(Runtime::stepped(77));
    let finish = |name: &str| {
        let spawn = rig.face.spawn.ask(Spawn {
            name: name.into(),
            spec: sh_spec("exec sleep 1"),
        });
        let kill = rig.face.kill.ask(Kill { name: name.into() });
        assert_eq!(rig.ask(spawn), Ok(Ok(())));
        assert_eq!(rig.ask(kill), Ok(true));
        rig.until("run released", Duration::from_secs(4), || {
            !rig.rt.slot_facts().iter().any(|slot| slot.kind == "pty/Run@1")
        });
    };
    let wait = |name: &str| rig.face.kill_wait.ask(KillWait { name: name.into() });
    finish("selected");
    let selected = wait("selected");
    rig.rt.run_until_settled(10_000);
    for n in 0..65 {
        finish(&format!("run-{n}"));
    }
    assert_eq!(rig.ask(wait("run-0")), Ok(KillWaitOutcome::NotFound));
    assert_eq!(rig.ask(wait("run-64")), Ok(KillWaitOutcome::Gone));
    assert_eq!(rig.ask(selected), Ok(KillWaitOutcome::Gone));
    assert_eq!(rig.facts().killed, 66);
}
