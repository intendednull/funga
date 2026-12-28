//! `Trees` used without the plugin: a child whose owner reads its output itself, waits for its end, or goes away.
#![cfg(unix)]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use async_process::{ChildStdout, Stdio};
use funga_xylaria::{Tree, Trees};
use futures_lite::future::{self, block_on};
use futures_lite::io::AsyncReadExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

/// A file that a child may write; gone with the test.
struct Mark(PathBuf);

impl Mark {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        Self(std::env::temp_dir().join(format!(
            "trees-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
}

impl Drop for Mark {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Runs, and has said so: from then on its traps are set.
fn started(trees: &Trees, grace: Duration, script: &str) -> Tree<ChildStdout> {
    let mut tree = trees.open(grace).unwrap();
    let mut command = std::process::Command::new("sh");
    command.args(["-c", script]);
    tree.start(command, Stdio::null()).unwrap();
    let mut out = tree.child().unwrap().stdout.take().unwrap();
    let mut first = [0u8; 1];
    block_on(out.read_exact(&mut first)).unwrap();
    tree.hold(out);
    tree
}

/// It needs half a second to clean up after a SIGTERM.
fn cleaning_up(mark: &Mark) -> String {
    let file = mark.0.display();
    format!("trap 'sleep 0.5; echo clean > {file}; exit 0' TERM; echo; while :; do sleep 0.05; done")
}

#[test]
fn the_grace_is_the_owners_choice_and_the_answer_comes_after_the_end() {
    let (trees, long, none) = (Trees::default(), Mark::new(), Mark::new());
    let tree = started(&trees, Duration::from_secs(20), &cleaning_up(&long));
    assert_eq!(trees.wait(Duration::ZERO), 1);
    let report = block_on(tree.end());
    assert_eq!(
        (report.kill_sent, report.still_alive),
        (0, vec![]),
        "it was not given its time"
    );
    assert_eq!(std::fs::read_to_string(&long.0).unwrap(), "clean\n");
    assert_eq!(trees.wait(Duration::ZERO), 0);

    let report = block_on(started(&trees, Duration::ZERO, &cleaning_up(&none)).end());
    assert!(report.kill_sent > 0 && report.still_alive.is_empty(), "{report:?}");
    assert!(!none.0.exists());
}

#[test]
fn an_owner_that_goes_away_leaves_nobody_running() {
    let trees = Trees::default();
    for way in [
        "dropped",
        "stopped waiting for the end",
        "asked for the end and never waited",
    ] {
        let mut tree = started(&trees, Duration::from_secs(5), "sleep 60 & echo; wait");
        let pid = tree.child().unwrap().id();
        match way {
            "dropped" => drop(tree),
            "stopped waiting for the end" => {
                let mut end = Box::pin(tree.end());
                assert!(block_on(future::poll_once(&mut end)).is_none(), "it ends in no time");
            }
            _ => drop(tree.end()),
        }
        assert_eq!(trees.wait(Duration::from_secs(20)), 0, "{way}");
        // Its session is empty: also what it started is gone.
        let group = rustix::process::Pid::from_raw(pid as i32).unwrap();
        let start = Instant::now();
        while rustix::process::test_kill_process_group(group) != Err(rustix::io::Errno::SRCH) {
            assert!(start.elapsed() < Duration::from_secs(10), "{way}: something is left"); // more than what init has not reaped yet
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[test]
fn what_a_child_that_ended_by_itself_left_running_goes_on() {
    let (trees, mark) = (Trees::default(), Mark::new());
    let script = format!("(sleep 0.5; echo later > {}) >/dev/null 2>&1 & echo", mark.0.display());
    let mut tree = started(&trees, Duration::from_secs(5), &script);
    let status = block_on(tree.child().unwrap().status()).unwrap();
    tree.over();
    assert!(status.success());
    assert_eq!(block_on(tree.end()).hup_sent, 0);
    assert_eq!(trees.wait(Duration::ZERO), 0);
    let start = Instant::now();
    while !mark.0.exists() {
        assert!(start.elapsed() < Duration::from_secs(20), "it was ended");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn nothing_starts_after_a_stop_and_a_place_that_was_not_used_is_given_back() {
    let trees = Trees::default();
    let unused = trees.open::<()>(Duration::ZERO).unwrap();
    let mut wrong = trees.open::<()>(Duration::ZERO).unwrap();
    assert!(
        wrong
            .start(std::process::Command::new("/no/such/program"), Stdio::null())
            .is_err()
    );
    assert_eq!(trees.stop(), 2);
    assert!(trees.open::<()>(Duration::ZERO).is_none());
    drop((unused, wrong));
    assert_eq!(trees.wait(Duration::ZERO), 0);
}
