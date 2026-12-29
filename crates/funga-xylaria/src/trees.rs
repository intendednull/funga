//! Children that end with their owner, together with everything they started. [`crate::Processes`] is built on it; a
//! crate that needs a child's output as bytes, or the end of a run as an answer, uses it itself.
//!
//! A [`Tree`] owns one child, from before it is started until its end is known. Whatever becomes of the owner (dropped, its
//! task cancelled, an early return), nobody is left running: [`session::end_tree`] ends the child and what it started, on
//! a thread of its own. A child that ended by itself is said to be [`Tree::over`], and what it left running is left alone:
//! it may have been asked to.

use crate::ptys;
use crate::session::{self, EndSessionReport, read_process_identity};
use async_process::{Child, Command, Stdio};
use parking_lot::{Condvar, Mutex};
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// The children of one owner that are being started, run or are being ended.
///
/// Kept outside the Stroma runtime because OS process-tree termination takes up to `grace` on
/// blocking threads and can outlive both the supervising task and the runtime itself after drop.
#[derive(Clone, Default)]
pub struct Trees(Arc<(Mutex<Count>, Condvar)>);

#[derive(Default)]
struct Count {
    open: u64,
    /// Nothing is started any more.
    stopped: bool,
}

impl Trees {
    /// A place for a child, taken before it is started, so that nobody who counts can miss one that
    /// is just starting. `None` once stopped. When it has to be ended it gets `grace` between SIGTERM and SIGKILL. `L` is
    /// what its output is read with ([`Tree::hold`]).
    pub fn open<L: Send + 'static>(&self, grace: Duration) -> Option<Tree<L>> {
        let mut n = self.0.0.lock();
        if n.stopped {
            return None;
        }
        n.open += 1;
        Some(Tree {
            trees: self.clone(),
            grace,
            born: None,
            child: None,
            output: None,
            over: false,
            closed: false,
        })
    }

    fn close(&self) {
        let mut n = self.0.0.lock();
        n.open = n.open.saturating_sub(1);
        self.0.1.notify_all();
    }

    /// Nothing starts after this; how many there are. Ends nobody: that is for their owners to do.
    pub fn stop(&self) -> u64 {
        let mut n = self.0.0.lock();
        n.stopped = true;
        n.open
    }

    /// Blocks until none is left, or `within`; returns how many are.
    pub fn wait(&self, within: Duration) -> u64 {
        let mut n = self.0.0.lock();
        self.0.1.wait_while_for(&mut n, |n| n.open > 0, within);
        n.open
    }
}

/// Owns a child until its owner knows its end. Dropped before that, it ends the child and everything the child started,
/// off the caller's thread.
pub struct Tree<L: Send + 'static> {
    trees: Trees,
    grace: Duration,
    born: Option<u64>,
    /// Held to the end: an unreaped child keeps its pid, so its session cannot become somebody else's.
    child: Option<Child>,
    /// Its output, held until everything has its first signal: a child that writes would otherwise die of
    /// the closed pipe first, and what it started in sessions of their own could no longer be found.
    output: Option<L>,
    /// It ended by itself, or never started: what it left running is left alone.
    over: bool,
    /// Its place in `trees` is given back, or somebody else does that now.
    closed: bool,
}

impl<L: Send + 'static> Tree<L> {
    /// Starts it, once: in a session of its own, so that whatever stays in it can be found when it is ended, with the
    /// signals as a program expects to find them, and its output piped. Its pid.
    pub fn start(&mut self, command: std::process::Command, stdin: Stdio) -> io::Result<u32> {
        if self.child.is_some() || self.over {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "it has been started"));
        }
        let mut command = command;
        ptys::configure_child_session(&mut command, false);
        let mut command = Command::from(command);
        // `Tree::drop` ends the whole tree with grace instead of sending SIGKILL immediately.
        let child = command
            .stdin(stdin)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(false)
            .spawn()?;
        let pid = child.id();
        self.born = read_process_identity(pid).and_then(|i| i.start_time_ticks);
        self.child = Some(child);
        Ok(pid)
    }

    /// For its pipes and its status. `None`: it was not started.
    pub fn child(&mut self) -> Option<&mut Child> {
        self.child.as_mut()
    }

    /// Takes in what its output is read with: it must stay open until everything has its first signal.
    pub fn hold(&mut self, output: L) {
        self.output = Some(output);
    }

    pub fn output(&mut self) -> Option<&mut L> {
        self.output.as_mut()
    }

    /// Its status was seen, or it could not be started. It is reaped, its pid is free from here on, and what it left
    /// running is its own business.
    pub fn over(&mut self) {
        self.over = true;
    }

    /// Ends it and everything it started, and says so when that is done. It is done also if nobody waits for it.
    pub async fn end(mut self) -> EndSessionReport {
        let Some(ending) = self.ending() else {
            return EndSessionReport::default();
        };
        let (tx, rx) = async_channel::bounded(1);
        blocking::unblock(move || drop(tx.try_send(ending()))).detach();
        rx.recv().await.unwrap_or_default()
    }

    /// What there is to do, if there is anything; it blocks.
    fn ending(&mut self) -> Option<Box<dyn FnOnce() -> EndSessionReport + Send>> {
        let mut child = self.child.take().filter(|_| !self.over)?;
        let (trees, born, grace, output) = (self.trees.clone(), self.born, self.grace, self.output.take());
        self.closed = true;
        Some(Box::new(move || {
            let report = session::end_tree_then(child.id(), born, grace, move || drop(output));
            let _ = child.try_status(); // reaped here if it is gone, else by the reaper
            drop(child);
            trees.close();
            report
        }))
    }
}

impl<L: Send + 'static> Drop for Tree<L> {
    fn drop(&mut self) {
        match self.ending() {
            Some(ending) => blocking::unblock(move || drop(ending())).detach(),
            None if !self.closed => self.trees.close(),
            None => {}
        }
    }
}
