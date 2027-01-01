//! Exercise the same exchange as the runnable example with an independent outer deadline.
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "../examples/pty_latency/exchange.rs"]
mod exchange;

use funga_xylaria::ptys::PtySpec;
use std::time::{Duration, Instant};

fn exchange_with(name: &str, script: Option<&str>) -> Result<Vec<Duration>, String> {
    let dir = std::env::temp_dir().join(format!("funga-pty-latency-{}-{name}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let record = dir.join("leader");
    let argv = match script {
        Some(script) => vec![
            "sh".into(),
            "-c".into(),
            format!(r#"echo $$ > "$1"; {script}"#),
            "probe".into(),
            record.to_str().unwrap().into(),
        ],
        None => vec!["./no-such-pty-latency-child".into()],
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let result = exchange::run(
            PtySpec {
                argv,
                ..PtySpec::default()
            },
            Duration::from_secs(2),
            |bench| bench.series(1, 3, Duration::from_millis(2)),
        );
        let _ = tx.send(result);
    });
    let result = rx
        .recv_timeout(Duration::from_secs(11))
        .expect("outer deadline expired");
    thread.join().unwrap();
    if script.is_some() {
        let pid = std::fs::read_to_string(&record).unwrap().trim().parse::<u32>().unwrap();
        assert!(
            funga_xylaria::ptys::read_process_identity(pid).is_none(),
            "leader {pid} survived {name}"
        );
        std::fs::remove_file(&record).unwrap();
    }
    std::fs::remove_dir(dir).unwrap();
    result
}

#[test]
fn missing_program_and_early_exit_report_the_terminal_event() {
    let missing = exchange_with("missing", None).unwrap_err();
    assert!(missing.contains("could not start"), "{missing}");
    let ended = exchange_with("exit", Some("exit 7")).unwrap_err();
    assert!(ended.contains("exited before READY"), "{ended}");
}

#[test]
fn exit_after_reading_the_ping_reports_the_exit() {
    let err = exchange_with(
        "exit-after-ping",
        Some("stty raw -echo && printf READY && dd bs=1 count=1 >/dev/null 2>&1 && exit 9"),
    )
    .unwrap_err();
    assert!(err.contains("exited before pong"), "{err}");
}

#[test]
fn silence_before_and_after_ready_times_out_and_reaps_the_child() {
    for (name, script, phase) in [
        ("silent", "exec sleep 15", "READY"),
        ("no-echo", "stty raw -echo && printf READY && exec sleep 15", "pong"),
    ] {
        let err = exchange_with(name, Some(script)).unwrap_err();
        assert!(err.contains(&format!("timed out waiting for {phase}")), "{err}");
    }
}

#[test]
fn normal_echo_returns_the_requested_samples_after_idle_gaps() {
    let start = Instant::now();
    let samples = exchange_with("echo", Some("stty raw -echo && printf READY && exec cat")).unwrap();
    assert_eq!(samples.len(), 3);
    assert!(start.elapsed() >= Duration::from_millis(8));
}

#[test]
fn wrong_output_cannot_be_measured_as_an_echo() {
    let err = exchange_with(
        "wrong",
        Some("stty raw -echo && printf READY && dd bs=1 count=1 >/dev/null 2>&1 && printf Y && exec sleep 15"),
    )
    .unwrap_err();
    assert!(err.contains("unexpected pong"), "{err}");
}
