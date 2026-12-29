//! Supervised pseudo-terminal (PTY) child sessions as a Stroma native plugin.
//!
//! Offers a keyed family of live PTYs beside [`crate::Processes`]:
//!
//! - `ptys`: one member per live PTY, keyed by the name its owner chooses. The member appears
//!   when [`Spawn`] is accepted and goes when the child has exited and delivered [`PtyOutput::Exited`]
//!   (or [`PtyOutput::SpawnFailed`]), or when [`Kill`] removes it. Each spawned run lives in its
//!   own native task inside a per-run child scope, so removing the member or the plugin drops the
//!   task and ends the whole session.
//! - output: raw bytes (never lines) delivered to [`Ptys::deliver`] as [`PtyEvent`]s numbered
//!   from 1, each [`PtyOutput::Output`] chunk at most [`MAX_OUTPUT_CHUNK`] (64 KiB) and sized to
//!   fit the receiver's `PtyEvent` queue byte budget. Delivery waits for mailbox space (and
//!   [`Ptys::scoped`] waits for admission on pacing syncs), so every byte produced by the session
//!   leader arrives in order for a live, non-panicking owner up to the post-exit drain bounds
//!   below. Bytes written by background jobs past `exit_drain_idle` or `max_post_exit_drain_bytes`,
//!   events sent to a removed (`Gone`) owner, or an event whose owner handler panicked (`Crashed`)
//!   are not promised lossless.
//! - receiver budget: a receiver whose per-message byte budget cannot hold control events
//!   (`Started`, `Exited`, empty `SpawnFailed`, and a 1-byte `Output`) is refused at setup or at
//!   [`Spawn`], so no exit is dropped silently.
//! - exit ordering rule: everything the program wrote before exiting arrives before
//!   [`PtyOutput::Exited`]. Once the session leader exits, buffered bytes continue draining until
//!   EOF (`Ok(0)` or Linux `EIO`), or until reads are idle for `exit_drain_idle` (default 50 ms,
//!   not counting time spent awaiting delivery to a slow owner), or until `max_post_exit_drain_bytes`
//!   (default 1 MiB, well above the kernel PTY buffer) have been drained post-exit. Thus a silent
//!   or noisy background job that keeps the slave side open cannot hold back `Exited` forever.
//! - input ([`Write`]): bounded per PTY (`max_write_queue`, default 256 KiB). When the bound
//!   would be crossed, `Write` refuses atomically with [`WriteError::Full`] (never silently drops
//!   bytes, never blocks any handler or sibling PTY). Writes to one PTY keep their exact order.
//! - resize ([`Resize`]): updates the PTY window size (`TIOCSWINSZ`, sending `SIGWINCH`) and
//!   refuses zero or absurd sizes (`> MAX_ROWS` / `> MAX_COLS`) with a clear reason.
//! - kill ([`Kill`]): ends the whole session (`SIGHUP` + `SIGCONT`, grace period defaulting to
//!   1 s, then `SIGKILL` via [`end_session`]) off the reactor, and reaps the child. Removing the
//!   member or plugin does the same.
//! - a list of the children ([`Ptys::with_register`]): for an owner that must be able to find them again after a
//!   crash: each is entered before [`PtyOutput::Started`], and its end is said by whoever ended it.

pub use crate::session::{
    DEFAULT_KILL_GRACE, EndSessionReport, ProcessIdentity, end_session, end_session_async, read_process_identity,
};
pub use crate::{Exit, KILLED_EARLY_KEPT};

use crate::runs::{
    EndKind, FINISHING_RETAIN_CAP, MAX_POST_COMPLETIONS, fit_text_event, receiver_per_message_limit,
    remember_early_kill,
};
use async_channel::{Receiver, Sender};
use async_io::Async;
use funga_stroma::{
    CallError, Codec, Config, Face, FamilyRead, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Post,
    Queue, Read, Reply, Setup, SetupError, State, To, ToFamily, Watch,
};
use futures_lite::future::or;
use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::future::Future;
use std::io::{self, Read as _, Write as _};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Constants

/// Maximum payload size of a single [`PtyOutput::Output`] event (64 KiB).
pub const MAX_OUTPUT_CHUNK: usize = 64 * 1024;

/// Default per-PTY bound on queued input bytes waiting to be written to the controller fd (256 KiB).
pub const DEFAULT_WRITE_QUEUE_BYTES: usize = 256 * 1024;

/// Default idle read timeout after the session leader exits before delivering [`PtyOutput::Exited`]
/// when another process still holds the slave side open.
pub const DEFAULT_EXIT_DRAIN_IDLE: Duration = Duration::from_millis(50);

/// Default upper bound on bytes drained *after* the session leader exits (protects against a
/// noisy background job that never stops writing to the inherited slave fd; far larger than the
/// kernel PTY buffer so the leader's pre-exit output always drains whole).
pub const DEFAULT_MAX_POST_EXIT_DRAIN_BYTES: usize = 1024 * 1024;

/// Minimum allowed terminal rows/columns.
pub const MIN_ROWS: u16 = 1;
pub const MIN_COLS: u16 = 1;

/// Maximum allowed terminal rows/columns (rejects absurd sizes).
pub const MAX_ROWS: u16 = 1000;
pub const MAX_COLS: u16 = 1000;

// Kinds

/// Terminal window dimensions in character cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub struct PtySize {
    pub rows: u16,
    pub cols: u16,
}

impl Default for PtySize {
    fn default() -> Self {
        Self { rows: 24, cols: 80 }
    }
}

impl PtySize {
    /// Validate that `rows` and `cols` are non-zero and within [`MAX_ROWS`] / [`MAX_COLS`].
    pub fn validate(&self, name: &str) -> Result<(), String> {
        if self.rows < MIN_ROWS || self.rows > MAX_ROWS {
            return Err(format!(
                "pty {name}: invalid rows {} (allowed {MIN_ROWS}..={MAX_ROWS}); choose a valid terminal height",
                self.rows
            ));
        }
        if self.cols < MIN_COLS || self.cols > MAX_COLS {
            return Err(format!(
                "pty {name}: invalid cols {} (allowed {MIN_COLS}..={MAX_COLS}); choose a valid terminal width",
                self.cols
            ));
        }
        Ok(())
    }
}

/// Environment configuration for a PTY child.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum PtyEnv {
    /// Inherit the runtime's environment, remove `remove`, then set `set` on top.
    Inherit {
        set: Vec<(String, String)>,
        remove: Vec<String>,
    },
    /// Clear the environment completely and pass only this exact list of `(key, value)` pairs.
    Exact(Vec<(String, String)>),
}

impl Default for PtyEnv {
    fn default() -> Self {
        Self::Inherit {
            set: Vec::new(),
            remove: Vec::new(),
        }
    }
}

/// What to run on a PTY.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct PtySpec {
    /// Program (`argv[0]`) and its arguments (`argv[1..]`).
    pub argv: Vec<String>,
    /// Optional override for `argv[0]` passed to `exec` (e.g. `"-bash"` for a login shell).
    pub argv0: Option<String>,
    /// Working directory; inherits the runtime's working directory when `None`.
    pub cwd: Option<String>,
    /// Environment passed to the child.
    pub env: PtyEnv,
    /// Initial terminal size.
    pub size: PtySize,
}

/// A live PTY: a member of the `ptys` family (key: its name).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "pty/Pty@1", key = String)]
pub struct Pty {
    pub spec: PtySpec,
    pub size: PtySize,
}

/// Run a program on a new PTY under `name`. Refused if `name` is already running, `argv` is
/// empty, `size` is invalid, or `name` was killed before it started. A program that fails to
/// exec is reported as [`PtyOutput::SpawnFailed`], not refused here.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Spawn@1", key = (), reply = Result<(), String>)]
pub struct Spawn {
    pub name: String,
    pub spec: PtySpec,
}

/// Write raw input bytes to PTY `name`. Bounded per PTY; never blocks a handler or another PTY.
/// Writes to one PTY are delivered to the kernel in exact arrival order.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Write@1", key = (), reply = Result<(), WriteError>)]
pub struct Write {
    pub name: String,
    pub bytes: Vec<u8>,
}

/// Why a [`Write`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum WriteError {
    /// No live PTY with `name` exists.
    NotFound { name: String },
    /// The PTY's input buffer would exceed its byte bound; none of `bytes` were queued or
    /// dropped. Retry after the program consumes input.
    Full {
        name: String,
        queued: usize,
        attempted: usize,
        limit: usize,
    },
    /// The PTY is shutting down and no longer accepts input.
    Closed { name: String },
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteError::NotFound { name } => {
                write!(f, "pty {name} is not running; spawn it before writing")
            }
            WriteError::Full {
                name,
                queued,
                attempted,
                limit,
            } => write!(
                f,
                "pty {name} input queue is full ({queued} + {attempted} > {limit} bytes); wait for the program to read input and retry"
            ),
            WriteError::Closed { name } => {
                write!(f, "pty {name} is closing and no longer accepts input")
            }
        }
    }
}

impl std::error::Error for WriteError {}

/// Resize PTY `name` to `size` (`TIOCSWINSZ`, triggering `SIGWINCH`). Zero or absurd sizes are
/// refused with a reason.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Resize@1", key = (), reply = Result<(), String>)]
pub struct Resize {
    pub name: String,
    pub size: PtySize,
}

/// Kill the entire session of PTY `name` and forget it. Replies whether a live PTY was found.
/// If none was running, marks `name` (up to [`KILLED_EARLY_KEPT`]) so a later `Spawn` of it is
/// refused once and never runs.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Kill@1", key = (), reply = bool)]
pub struct Kill {
    pub name: String,
}

/// Kill the session of PTY `name` and wait until cleanup finishes or the post-`SIGKILL`
/// confirmation window elapses, reporting any PIDs that could not be ended.
///
/// The target run is selected in the registry in arrival order alongside [`Kill`] and [`Spawn`].
/// If the session leader had already exited by itself before the first signal went out (or had not
/// started yet), any background jobs it left running in its session are intentionally left alone,
/// matching [`Register::ended`]. If no live or finishing PTY with `name` exists, `name` is marked
/// in [`PtyFacts::killed_before_start`] (up to [`KILLED_EARLY_KEPT`]) so a racing [`Spawn`] of the
/// same name is refused once.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/KillWait@1", key = (), reply = KillWaitOutcome)]
pub struct KillWait {
    pub name: String,
}

/// Outcome of [`KillWait`].
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum KillWaitOutcome {
    /// No live or finishing PTY with this name was found. `name` has been recorded in
    /// [`PtyFacts::killed_before_start`] so a racing [`Spawn`] of it is refused once.
    NotFound,
    /// No session processes remain from a kill we sent — or the session leader had already exited
    /// on its own (or never started), in which case any background jobs it left behind were
    /// intentionally left alone.
    Gone,
    /// These PIDs remained alive after `SIGKILL` (another user's or stuck in the kernel).
    Left(Vec<u32>),
}

/// An event from a PTY child. `seq` counts a PTY's events from 1 so consumers detect gaps.
///
/// Output chunks are sized to fit within both [`MAX_OUTPUT_CHUNK`] and the receiver's `PtyEvent`
/// queue byte limit. A receiver whose byte budget cannot hold control events (`Started`, `Exited`,
/// empty `SpawnFailed`, and a 1-byte `Output`) is refused at setup or at [`Spawn`]. If the
/// receiver goes away mid-run (`Gone` / `Stopped` / `Refused`), the session is ended and removed
/// from the registry once cleanup finishes.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Event@1", key = (), reply = ())]
pub struct PtyEvent {
    pub name: String,
    pub seq: u64,
    pub what: PtyOutput,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum PtyOutput {
    /// The child started as session leader of session `pid`.
    Started { pid: u32 },
    /// Raw bytes read from the PTY controller, always non-empty and at most [`MAX_OUTPUT_CHUNK`].
    Output(Vec<u8>),
    /// The session leader exited, crashed, or was killed from outside.
    Exited(Exit),
    /// The program could not be started; nothing else follows.
    SpawnFailed(String),
}

/// Published counters and diagnostics for [`Ptys`].
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "pty/Facts@1", key = ())]
pub struct PtyFacts {
    pub spawned: u64,
    pub running: u64,
    pub exited_ok: u64,
    pub exited_failed: u64,
    pub spawn_failed: u64,
    pub killed: u64,
    pub writes_refused_full: u64,
    /// Names killed before their `Spawn` arrived, newest last (at most [`KILLED_EARLY_KEPT`]).
    pub killed_before_start: Vec<String>,
}

// Internal per-run types

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct ActivePty {
    run_id: u64,
    spec: PtySpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct KillingEntry {
    name: String,
    observed: bool,
    superseded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct FinishedEntry {
    name: String,
    still_alive: Vec<u32>,
}

/// Private companion state of the `Ptys` registry group (rolled back and preserved alongside
/// [`PtyFacts`]).
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "pty/Book@1", key = ())]
struct PtyBook {
    next_run_id: u64,
    active: BTreeMap<String, ActivePty>,
    killing: BTreeMap<u64, KillingEntry>,
    finished: Vec<FinishedEntry>,
}

impl Default for PtyBook {
    fn default() -> Self {
        Self {
            next_run_id: 1,
            active: BTreeMap::new(),
            killing: BTreeMap::new(),
            finished: Vec::new(),
        }
    }
}

impl PtyBook {
    fn killing_for_name(&self, name: &str) -> Option<u64> {
        self.killing
            .iter()
            .rev()
            .find_map(|(&id, k)| (k.name == name && !k.superseded).then_some(id))
    }

    fn take_finished(&mut self, name: &str) -> Option<Vec<u32>> {
        let pos = self.finished.iter().rposition(|f| f.name == name)?;
        Some(self.finished.remove(pos).still_alive)
    }

    fn finish_killing(&mut self, run_id: u64, still_alive: Vec<u32>) {
        let Some(k) = self.killing.remove(&run_id) else {
            return;
        };
        if !k.observed && !k.superseded {
            self.finished.retain(|f| f.name != k.name);
            let excess = self.finished.len().saturating_add(1).saturating_sub(FINISHING_RETAIN_CAP);
            if excess > 0 {
                self.finished.drain(..excess);
            }
            self.finished.push(FinishedEntry {
                name: k.name,
                still_alive,
            });
        }
    }
}

/// Per-run record driving `for_each_in`. Setting `killing = true` signals the run to terminate
/// while keeping the member present until cleanup finishes (so even a kill before mount settles
/// `KillWait` without racing).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "pty/Run@1", key = u64)]
struct PtyRun {
    name: String,
    spec: PtySpec,
    killing: bool,
}

/// Per-run write-queue state owned by the run's I/O group.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "pty/RunIo@1", key = ())]
struct RunIoState {
    queued_bytes: usize,
}

/// Per-run write message handed on from [`on_write`] to the child scope's I/O group.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/RunWrite@1", key = u64, reply = Result<(), WriteError>)]
struct RunWrite {
    name: String,
    bytes: Vec<u8>,
}

/// Per-run resize message handed on from [`on_resize`] to the child scope's I/O group.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/RunResize@1", key = u64, reply = Result<(), String>)]
struct RunResize {
    name: String,
    size: PtySize,
}

/// Per-run kill-wait message handed on from [`on_kill_wait`] to the child scope's wait actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "pty/RunWaitKill@1", key = u64, reply = KillWaitOutcome, queue = Queue { places: 256, bytes: 4 * 1024 * 1024 })]
struct RunWaitKill;

/// Internal notices from per-run tasks and actors back to the registry group.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/RunNotice@1", key = (), reply = (), queue = Queue { places: 256, bytes: 4 * 1024 * 1024 })]
enum RunNotice {
    /// Natural exit or delivery-failure completion sent from `supervise` via `ask`.
    Ended {
        name: String,
        run_id: u64,
        kind: EndKind,
        still_alive: Vec<u32>,
    },
    /// Clears `book.killing` (and records `book.finished` if unobserved) before waking `KillWait`.
    KillDone {
        run_id: u64,
        still_alive: Vec<u32>,
    },
    /// Removes `run_id` from `runs` after all waiting `KillWait` callers have been flushed.
    RemoveRun { run_id: u64 },
    /// Drop-guard fallback: clears `book.killing` and removes `run_id` in one step.
    KillFinished {
        run_id: u64,
        still_alive: Vec<u32>,
    },
    /// Counted on the rare `WriteError::Full` path before the caller receives `Err(WriteError::Full)`.
    WriteRefusedFull,
}

/// Per-run channel ends shared between the child scope's I/O group and its `supervise` task.
#[derive(Clone)]
struct RunIoCtrl {
    write_tx: Sender<Vec<u8>>,
    done_rx: Receiver<usize>,
    done_tx: Sender<usize>,
    resize_tx: Sender<PtySize>,
    kill_tx: Sender<()>,
}

impl RunIoCtrl {
    fn close_and_kill(&self) {
        self.write_tx.close();
        self.resize_tx.close();
        self.kill_tx.close();
    }
}

/// One-shot kill outcome shared between a single run's `supervise` task and its `on_run_wait_kill` actor.
struct KillDone {
    result: Mutex<Option<Vec<u32>>>,
    done_tx: Sender<()>,
    done_rx: Receiver<()>,
}

impl KillDone {
    fn new() -> Self {
        let (done_tx, done_rx) = async_channel::bounded(1);
        Self {
            result: Mutex::new(None),
            done_tx,
            done_rx,
        }
    }

    fn complete(&self, still_alive: Vec<u32>) {
        if let Ok(mut g) = self.result.lock()
            && g.is_none()
        {
            *g = Some(still_alive);
        }
        self.done_tx.close();
    }

    async fn wait(&self) -> Vec<u32> {
        let _ = self.done_rx.recv().await;
        self.result
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_default()
    }
}

fn outcome_of(still_alive: Vec<u32>) -> KillWaitOutcome {
    if still_alive.is_empty() {
        KillWaitOutcome::Gone
    } else {
        KillWaitOutcome::Left(still_alive)
    }
}

/// Minimum encoded byte budget required for all control `PtyEvent`s (`Started`, `Exited`,
/// empty `SpawnFailed`, and a 1-byte `Output`) for a PTY named `name`.
fn min_pty_control_event_bytes(name: &str) -> usize {
    let candidates = [
        PtyOutput::Started { pid: u32::MAX },
        PtyOutput::Exited(Exit {
            code: Some(i32::MIN),
            signal: Some(i32::MIN),
        }),
        PtyOutput::SpawnFailed(String::new()),
        PtyOutput::Output(vec![0u8]),
    ];
    candidates
        .into_iter()
        .filter_map(|what| {
            PtyEvent {
                name: name.to_owned(),
                seq: u64::MAX,
                what,
            }
            .encoded_len()
        })
        .max()
        .unwrap_or(0)
}

fn fit_pty_spawn_failed(name: &str, seq: u64, why: &str, budget: usize) -> Option<PtyEvent> {
    fit_text_event(budget, why, why.len(), |msg| PtyEvent {
        name: name.to_owned(),
        seq,
        what: PtyOutput::SpawnFailed(msg),
    })
}

/// A child that was started and that nobody has heard of yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Begun {
    pub name: String,
    pub pid: u32,
    /// Its start time (`/proc/<pid>/stat`), where there is one. It was read while the child could not be reaped,
    /// so it is this child's and not a later process's with the same pid.
    pub start: Option<u64>,
}

/// Who keeps a list of the children. See [`Ptys::with_register`].
pub trait Register: Send + Sync {
    /// The child was started, and nobody has heard of it. It is on the list when this returns; the future is done when
    /// that is safe. An error, or no answer within [`REGISTER_LIMIT`]: the child counts as not started.
    fn begun(&self, child: &Begun) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

    /// Its end, said by whoever ended it: exactly once for each `begun`, on every way out, and before anybody else hears
    /// of that end. `left`: what could not be ended. Empty: nothing is left, or the child ended by itself, and then
    /// what it left running in its session is left alone.
    ///
    /// Both can happen at once. By itself is what had exited before the first signal went out, whatever had been
    /// asked by then; from the first signal on it is an end by us, and all of its session goes.
    ///
    /// Called while things are dropped, on any thread: takes a lock at most, never waits, never panics.
    fn ended(&self, child: &Begun, left: &[u32]);
}

/// How long [`Register::begun`] is waited for.
pub const REGISTER_LIMIT: Duration = Duration::from_secs(8);

// Plugin

/// Native plugin running child sessions on pseudo-terminals.
pub struct Ptys {
    pub deliver: To<PtyEvent>,
    /// Grace window between `SIGHUP`+`SIGCONT` and `SIGKILL` when killing a session (default 1 s).
    pub kill_grace: Duration,
    /// Per-PTY byte limit on queued input waiting to be written (default 256 KiB).
    pub max_write_queue: usize,
    /// Post-exit silence window before delivering `Exited` when a background job keeps the slave open.
    pub exit_drain_idle: Duration,
    /// Post-exit byte cap against a continuously writing background job.
    pub max_post_exit_drain_bytes: usize,
    register: Option<Arc<dyn Register>>,
    /// When true, declare internal state/message slots privately so multiple `Ptys` instances
    /// can live side by side in separate `for_each_in` child scopes.
    private_slots: bool,
}

impl Ptys {
    pub fn new(deliver: To<PtyEvent>) -> Self {
        Self {
            deliver,
            kill_grace: DEFAULT_KILL_GRACE,
            max_write_queue: DEFAULT_WRITE_QUEUE_BYTES,
            exit_drain_idle: DEFAULT_EXIT_DRAIN_IDLE,
            max_post_exit_drain_bytes: DEFAULT_MAX_POST_EXIT_DRAIN_BYTES,
            register: None,
            private_slots: false,
        }
    }

    /// Build a `Ptys` instance whose control slots are private to its mounting scope, allowing
    /// one `Ptys` per terminal child scope with isolated per-terminal backpressure.
    ///
    /// Output pacing waits for mailbox admission before awaiting the owner's reply, so every byte
    /// produced by the session leader is delivered in order even on a one-place or small-byte-budget
    /// receiver queue while the owner remains mounted and does not panic (subject to
    /// `exit_drain_idle` / `max_post_exit_drain_bytes` for background jobs after the leader exits).
    pub fn scoped(deliver: To<PtyEvent>) -> Self {
        Self {
            private_slots: true,
            ..Self::new(deliver)
        }
    }

    /// Tells `register` of each child after its spawn, before anything is said of it, and of its end. Its output waits
    /// until the entry is safe; other children do not. If the register refuses, the child counts as not started
    /// ([`PtyOutput::SpawnFailed`], after its session was ended).
    ///
    /// What it does not cover: if *this* process is killed between the spawn and the safe entry, the child is there and
    /// written down nowhere. Only the hangup of its terminal, which the kernel sends when the controller closes,
    /// ends it then.
    pub fn with_register(mut self, register: Arc<dyn Register>) -> Self {
        self.register = Some(register);
        self
    }

    pub fn with_kill_grace(mut self, grace: Duration) -> Self {
        self.kill_grace = grace;
        self
    }

    pub fn with_max_write_queue(mut self, bytes: usize) -> Self {
        self.max_write_queue = bytes;
        self
    }

    pub fn with_exit_drain_idle(mut self, idle: Duration) -> Self {
        self.exit_drain_idle = idle;
        self
    }

    pub fn with_max_post_exit_drain_bytes(mut self, bytes: usize) -> Self {
        self.max_post_exit_drain_bytes = bytes;
        self
    }
}

#[derive(Clone, Copy, Face)]
pub struct PtysFace {
    pub ptys: FamilyRead<Pty>,
    pub spawn: To<Spawn>,
    pub write: To<Write>,
    pub resize: To<Resize>,
    pub kill: To<Kill>,
    pub kill_wait: To<KillWait>,
    pub facts: Read<PtyFacts>,
}

const PACED_SYNC_BYTES: usize = 64 * 1024;
const PACED_SYNC_CHUNKS: usize = 16;

#[derive(Clone, Copy)]
struct OutputPacer {
    enabled: bool,
    bytes: usize,
    chunks: usize,
}

enum PacedResult {
    Delivered,
    AdmitFailed(CallError),
    ReplyFailed(CallError),
}

async fn paced_ask(deliver: To<PtyEvent>, ev: PtyEvent) -> PacedResult {
    let pending = match deliver.start_ask(ev).await {
        Ok(pending) => pending,
        Err(err) => return PacedResult::AdmitFailed(err),
    };
    match pending.await {
        Ok(()) => PacedResult::Delivered,
        Err(err) => PacedResult::ReplyFailed(err),
    }
}

impl OutputPacer {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            bytes: 0,
            chunks: 0,
        }
    }

    async fn deliver(&mut self, deliver: To<PtyEvent>, ev: PtyEvent, chunk_len: usize, name: &str) -> bool {
        let paced_sync = if self.enabled {
            self.bytes = self.bytes.saturating_add(chunk_len);
            self.chunks = self.chunks.saturating_add(1);
            if self.bytes >= PACED_SYNC_BYTES || self.chunks >= PACED_SYNC_CHUNKS {
                self.bytes = 0;
                self.chunks = 0;
                true
            } else {
                false
            }
        } else {
            false
        };

        if !paced_sync {
            return match deliver.send(ev).await {
                Ok(()) => true,
                Err(err) => {
                    funga_stroma::log(&format!("pty {name}: output delivery failed (ending session): {err}"));
                    false
                }
            };
        }

        match paced_ask(deliver, ev).await {
            PacedResult::Delivered => true,
            PacedResult::AdmitFailed(err) => {
                funga_stroma::log(&format!(
                    "pty {name}: paced output admission failed (ending session): {err}"
                ));
                false
            }
            PacedResult::ReplyFailed(err @ (CallError::Gone(_) | CallError::Stopped | CallError::Refused(_))) => {
                funga_stroma::log(&format!(
                    "pty {name}: paced output receiver gone (ending session): {err}"
                ));
                false
            }
            PacedResult::ReplyFailed(err) => {
                // Already admitted and delivered (e.g. `CallError::Crashed` if the owner handler
                // panicked); keep the shell session alive.
                funga_stroma::log(&format!("pty {name}: paced output reply failed (continuing): {err}"));
                true
            }
        }
    }
}

#[derive(Clone)]
struct TaskConfig {
    register: Option<Arc<dyn Register>>,
    kill_grace: Duration,
    exit_drain_idle: Duration,
    max_post_exit_drain_bytes: usize,
    paced_output: bool,
}

impl Plugin for Ptys {
    type Face = PtysFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<PtysFace, SetupError> {
        if self.max_write_queue == 0 {
            return Err(SetupError::new(
                "ptys",
                "max_write_queue is 0",
                "set max_write_queue to a positive byte limit, e.g. DEFAULT_WRITE_QUEUE_BYTES",
            ));
        }

        let deliver_limit = receiver_per_message_limit(self.deliver);
        if let Some(limit) = deliver_limit {
            let min = min_pty_control_event_bytes("");
            if limit < min {
                return Err(SetupError::new(
                    "ptys",
                    format!(
                        "PtyEvent receiver queue byte limit ({limit}) is smaller than control events ({min} bytes)"
                    ),
                    "raise the byte limit of the PtyEvent receiver queue",
                ));
            }
        }

        let (facts, spawn, write, resize, kill, kill_wait) = if self.private_slots {
            (
                s.private_state_with((), PtyFacts::default()),
                s.private_message::<Spawn>(()),
                s.private_message::<Write>(()),
                s.private_message::<Resize>(()),
                s.private_message::<Kill>(()),
                s.private_message::<KillWait>(()),
            )
        } else {
            (
                s.state_with((), PtyFacts::default()),
                s.message::<Spawn>(()),
                s.message::<Write>(()),
                s.message::<Resize>(()),
                s.message::<Kill>(()),
                s.message::<KillWait>(()),
            )
        };
        let book = s.private_state_with((), PtyBook::default());
        let ptys = s.family_slot::<Pty>(key.child("ptys"));
        let runs = s.family_slot::<PtyRun>(key.child("runs"));

        let tag = facts.slot_id();
        let write_scope = Key::from(format!("pty-write-{tag}"));
        let resize_scope = Key::from(format!("pty-resize-{tag}"));
        let wait_kill_scope = Key::from(format!("pty-wait-kill-{tag}"));
        let run_writes = s.to_family_in::<RunWrite>(write_scope.clone());
        let run_resizes = s.to_family_in::<RunResize>(resize_scope.clone());
        let run_wait_kills = s.to_family_in::<RunWaitKill>(wait_kill_scope.clone());

        let run_notice = s.private_message::<RunNotice>(());
        let run_notice_post = s.post(&run_notice, MAX_POST_COMPLETIONS)?;
        let max_write_queue = self.max_write_queue;

        s.group((facts, book))
            .on_with(spawn, on_spawn, (ptys, runs, deliver_limit))
            .on_with(write, on_write, run_writes)
            .on_with(resize, on_resize, (ptys, run_resizes))
            .on_with(kill, on_kill, (ptys, runs))
            .on_with(kill_wait, on_kill_wait, (ptys, runs, run_wait_kills))
            .on_with(run_notice, on_run_notice, (ptys, runs));

        let deliver = self.deliver;
        let cfg = TaskConfig {
            register: self.register,
            kill_grace: self.kill_grace,
            exit_drain_idle: self.exit_drain_idle,
            max_post_exit_drain_bytes: self.max_post_exit_drain_bytes,
            paced_output: self.private_slots,
        };
        s.for_each_in(runs.read_only(), move |run_id, member, sub| {
            let Some(PtyRun { name, spec, killing }) = member.get().ok().flatten() else {
                return Ok(());
            };
            let kill_done = Arc::new(KillDone::new());
            let run_wait_kill = sub.message_in::<RunWaitKill>(&wait_kill_scope, run_id);
            sub.actor(on_run_wait_kill, (run_wait_kill, kill_done.clone()));

            // Constructed before `spawn` so even a task dropped before its first poll still
            // settles any pending `KillWait`.
            let drop_guard = RunDropGuard {
                run_id,
                kill_done: kill_done.clone(),
                run_notice: Some(run_notice_post.clone()),
            };
            if killing {
                let task = format!("pty-killed:{name}:{run_id}");
                let post = run_notice_post.clone();
                return sub
                    .native_tasks()
                    .spawn(&task, async move {
                        let mut run_guard = drop_guard;
                        finish_killed(
                            &mut run_guard,
                            run_id,
                            Vec::new(),
                            &kill_done,
                            run_notice,
                            run_wait_kill,
                            &post,
                        )
                        .await;
                    })
                    .map_err(|e| SetupError::new(&task, format!("{e:?}"), "give the runtime native workers"));
            }

            let (write_tx, write_rx) = async_channel::unbounded::<Vec<u8>>();
            let (done_tx, done_rx) = async_channel::unbounded::<usize>();
            let (resize_tx, resize_rx) = async_channel::unbounded::<PtySize>();
            let (kill_tx, kill_rx) = async_channel::bounded::<()>(1);

            let io_ctrl = RunIoCtrl {
                write_tx,
                done_rx,
                done_tx: done_tx.clone(),
                resize_tx,
                kill_tx,
            };
            let io_state = sub.private_state_with((), RunIoState::default());
            let run_write = sub.message_in::<RunWrite>(&write_scope, run_id);
            let run_resize = sub.message_in::<RunResize>(&resize_scope, run_id);

            sub.group(io_state)
                .on_with(run_write, on_run_write, (io_ctrl.clone(), run_notice, max_write_queue))
                .on_with(run_resize, on_run_resize, io_ctrl.clone())
                .on_with(member, on_run_watch, io_ctrl);

            let task = format!("pty:{name}:{run_id}");
            sub.native_tasks()
                .spawn(
                    &task,
                    supervise(
                        drop_guard,
                        name,
                        run_id,
                        spec,
                        IoChannels {
                            write_rx,
                            done_tx,
                            resize_rx,
                            kill_rx,
                        },
                        deliver,
                        run_notice,
                        run_notice_post.clone(),
                        kill_done,
                        run_wait_kill,
                        cfg.clone(),
                    ),
                )
                .map_err(|e| SetupError::new(&task, format!("{e:?}"), "give the runtime native workers"))
        });

        Ok(PtysFace {
            ptys: ptys.read_only(),
            spawn,
            write,
            resize,
            kill,
            kill_wait,
            facts: facts.read_only(),
        })
    }
}

// Registry handlers

fn on_spawn(
    m: In<Spawn>,
    f: &mut PtyFacts,
    book: &mut PtyBook,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<PtyRun>,
    deliver_limit: Config<Option<usize>>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let Spawn { name, spec } = m.into_inner();
    if spec.argv.is_empty() {
        return Ok(Reply(Err(format!(
            "pty {name}: argv is empty; name the program to run"
        ))));
    }
    if let Err(why) = spec.size.validate(&name) {
        return Ok(Reply(Err(why)));
    }
    if let Some(i) = f.killed_before_start.iter().position(|n| *n == name) {
        f.killed_before_start.remove(i);
        return Ok(Reply(Err(format!(
            "pty {name} was killed before it started; it was not run"
        ))));
    }
    if book.active.contains_key(&name) {
        return Ok(Reply(Err(format!(
            "pty {name} is already running; kill it first or choose another name"
        ))));
    }
    if let Some(limit) = *deliver_limit {
        let min = min_pty_control_event_bytes(&name);
        if limit < min {
            return Ok(Reply(Err(format!(
                "pty {name}: receiver PtyEvent byte limit ({limit}) is too small for control events ({min} bytes); raise the queue byte limit or shorten the name"
            ))));
        }
    }

    let run_id = book.next_run_id;
    let size = spec.size;
    ptys.put(
        name.clone(),
        Pty {
            spec: spec.clone(),
            size,
        },
    )?;
    runs.put(
        run_id,
        PtyRun {
            name: name.clone(),
            spec: spec.clone(),
            killing: false,
        },
    )?;
    f.spawned = f.spawned.saturating_add(1);
    f.running = f.running.saturating_add(1);
    book.next_run_id = run_id.saturating_add(1);
    for k in book.killing.values_mut() {
        if k.name == name {
            k.superseded = true;
        }
    }
    book.finished.retain(|fin| fin.name != name);
    book.active.insert(name, ActivePty { run_id, spec });
    Ok(Reply(Ok(())))
}

fn on_write(
    m: In<Write>,
    _f: &PtyFacts,
    book: &PtyBook,
    run_writes: ToFamily<RunWrite>,
) -> Result<HandedOn<Result<(), WriteError>>, HandlerErr> {
    let (Write { name, bytes }, asker) = m.into_parts();
    let Some(active) = book.active.get(&name) else {
        return Ok(HandedOn::answer(Err(WriteError::NotFound { name })));
    };
    if bytes.is_empty() {
        return Ok(HandedOn::answer(Ok(())));
    }
    let closed = name.clone();
    run_writes.hand_on(
        active.run_id,
        RunWrite { name, bytes },
        asker.if_gone(move || Err(WriteError::Closed { name: closed })),
    )
}

fn on_resize(
    m: In<Resize>,
    _f: &PtyFacts,
    book: &PtyBook,
    ptys: FamilySlot<Pty>,
    run_resizes: ToFamily<RunResize>,
) -> Result<HandedOn<Result<(), String>>, HandlerErr> {
    let (Resize { name, size }, asker) = m.into_parts();
    if let Err(why) = size.validate(&name) {
        return Ok(HandedOn::answer(Err(why)));
    }
    let Some(active) = book.active.get(&name) else {
        return Ok(HandedOn::answer(Err(format!(
            "pty {name} is not running; spawn it before resizing"
        ))));
    };
    ptys.put(
        name.clone(),
        Pty {
            spec: active.spec.clone(),
            size,
        },
    )?;
    let closed = name.clone();
    run_resizes.hand_on(
        active.run_id,
        RunResize { name, size },
        asker.if_gone(move || Err(format!("pty {closed} is closing; cannot resize"))),
    )
}

fn on_kill(
    m: In<Kill>,
    f: &mut PtyFacts,
    book: &mut PtyBook,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<PtyRun>,
) -> Result<Reply<bool>, CallError> {
    let name = m.into_inner().name;
    let Some(active) = book.active.remove(&name) else {
        remember_early_kill(&mut f.killed_before_start, name);
        return Ok(Reply(false));
    };
    ptys.remove(name.clone())?;
    runs.put(
        active.run_id,
        PtyRun {
            name: name.clone(),
            spec: active.spec,
            killing: true,
        },
    )?;
    f.running = f.running.saturating_sub(1);
    f.killed = f.killed.saturating_add(1);
    book.killing.insert(
        active.run_id,
        KillingEntry {
            name,
            observed: false,
            superseded: false,
        },
    );
    Ok(Reply(true))
}

fn on_kill_wait(
    m: In<KillWait>,
    f: &mut PtyFacts,
    book: &mut PtyBook,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<PtyRun>,
    run_wait_kills: ToFamily<RunWaitKill>,
) -> Result<HandedOn<KillWaitOutcome>, HandlerErr> {
    let (KillWait { name }, asker) = m.into_parts();
    if let Some(active) = book.active.remove(&name) {
        ptys.remove(name.clone())?;
        runs.put(
            active.run_id,
            PtyRun {
                name: name.clone(),
                spec: active.spec,
                killing: true,
            },
        )?;
        f.running = f.running.saturating_sub(1);
        f.killed = f.killed.saturating_add(1);
        book.killing.insert(
            active.run_id,
            KillingEntry {
                name,
                observed: true,
                superseded: false,
            },
        );
        return run_wait_kills.hand_on(active.run_id, RunWaitKill, asker.if_gone(|| KillWaitOutcome::Gone));
    }
    if let Some(run_id) = book.killing_for_name(&name) {
        if let Some(k) = book.killing.get_mut(&run_id) {
            k.observed = true;
        }
        return run_wait_kills.hand_on(run_id, RunWaitKill, asker.if_gone(|| KillWaitOutcome::Gone));
    }
    if let Some(still_alive) = book.take_finished(&name) {
        return Ok(HandedOn::answer(outcome_of(still_alive)));
    }
    remember_early_kill(&mut f.killed_before_start, name);
    Ok(HandedOn::answer(KillWaitOutcome::NotFound))
}

fn complete_kill(
    run_id: u64,
    still_alive: Vec<u32>,
    book: &mut PtyBook,
    runs: FamilySlot<PtyRun>,
) -> Result<(), CallError> {
    if !book.killing.contains_key(&run_id) {
        return Ok(());
    }
    runs.remove(run_id)?;
    book.finish_killing(run_id, still_alive);
    Ok(())
}

fn on_run_notice(
    m: In<RunNotice>,
    f: &mut PtyFacts,
    book: &mut PtyBook,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<PtyRun>,
) -> Result<(), CallError> {
    match m.into_inner() {
        RunNotice::Ended {
            name,
            run_id,
            kind,
            still_alive,
        } => {
            if book.active.get(&name).map(|e| e.run_id) == Some(run_id) {
                book.active.remove(&name);
                ptys.remove(name)?;
                runs.remove(run_id)?;
                f.running = f.running.saturating_sub(1);
                let count = match kind {
                    EndKind::SpawnFailed => &mut f.spawn_failed,
                    EndKind::Killed => &mut f.killed,
                    EndKind::Exited(e) if e.success() => &mut f.exited_ok,
                    EndKind::Exited(_) => &mut f.exited_failed,
                };
                *count = count.saturating_add(1);
                return Ok(());
            }
            // Race: `supervise` finished naturally just before `Kill` / `KillWait` marked `killing = true`.
            complete_kill(run_id, still_alive, book, runs)
        }
        RunNotice::KillDone { run_id, still_alive } => {
            if book.killing.contains_key(&run_id) {
                book.finish_killing(run_id, still_alive);
            }
            Ok(())
        }
        RunNotice::RemoveRun { run_id } => {
            let _ = runs.remove(run_id);
            Ok(())
        }
        RunNotice::KillFinished { run_id, still_alive } => complete_kill(run_id, still_alive, book, runs),
        RunNotice::WriteRefusedFull => {
            f.writes_refused_full = f.writes_refused_full.saturating_add(1);
            Ok(())
        }
    }
}

// Per-run child scope handlers

async fn on_run_write(
    m: In<RunWrite>,
    st: &mut RunIoState,
    io: Config<RunIoCtrl>,
    run_notice: To<RunNotice>,
    max_write_queue: Config<usize>,
) -> Result<Reply<Result<(), WriteError>>, CallError> {
    let RunWrite { name, bytes } = m.into_inner();
    while let Ok(n) = io.done_rx.try_recv() {
        st.queued_bytes = st.queued_bytes.saturating_sub(n);
    }
    if io.write_tx.is_closed() {
        return Ok(Reply(Err(WriteError::Closed { name })));
    }
    let attempted = bytes.len();
    let limit = *max_write_queue;
    let next = st.queued_bytes.saturating_add(attempted);
    if next > limit {
        let queued = st.queued_bytes;
        let _ = run_notice.ask(RunNotice::WriteRefusedFull).await;
        return Ok(Reply(Err(WriteError::Full {
            name,
            queued,
            attempted,
            limit,
        })));
    }
    st.queued_bytes = next;
    let tx = io.write_tx.clone();
    let done_tx = io.done_tx.clone();
    funga_stroma::at_commit(move || {
        if tx.try_send(bytes).is_err() {
            let _ = done_tx.try_send(attempted);
        }
    })?;
    Ok(Reply(Ok(())))
}

fn on_run_resize(
    m: In<RunResize>,
    _st: &RunIoState,
    io: Config<RunIoCtrl>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let RunResize { name, size } = m.into_inner();
    if io.resize_tx.is_closed() {
        return Ok(Reply(Err(format!("pty {name} is closing; cannot resize"))));
    }
    let resize_tx = io.resize_tx.clone();
    funga_stroma::at_commit(move || {
        let _ = resize_tx.try_send(size);
    })?;
    Ok(Reply(Ok(())))
}

fn on_run_watch(w: Watch<PtyRun>, _st: &RunIoState, io: Config<RunIoCtrl>) -> Result<(), CallError> {
    if w.killing {
        let io = io.clone();
        funga_stroma::at_commit(move || {
            io.close_and_kill();
        })?;
    }
    Ok(())
}

async fn on_run_wait_kill(_: In<RunWaitKill>, kill_done: Config<Arc<KillDone>>) -> Reply<KillWaitOutcome> {
    Reply(outcome_of(kill_done.wait().await))
}

// Task

/// Drop guard that owns the spawned session leader `Child` and the sole strong reference to the
/// PTY controller fd once `reader`/`io_loop` finish.
///
/// Checking whether the leader exited on its own (`try_wait`) ALWAYS happens synchronously while
/// `controller` is still open, so closing the controller fd (which sends `SIGHUP` to the session
/// leader) can never turn a live leader into a false unassisted exit.
struct PtySessionGuard {
    child: Option<std::process::Child>,
    controller: Option<Arc<Async<File>>>,
    name: String,
    sid: u32,
    leader_start_time: Option<u64>,
    grace: Duration,
    armed: bool,
    /// It counts as not started: its session is ended even if it has exited.
    refused: bool,
    owed: Option<Owed>,
}

/// What a register is still to be told of a child it knows.
struct Owed(Arc<dyn Register>, Begun);

impl Owed {
    fn ended(self, left: &[u32]) {
        self.0.ended(&self.1, left);
    }
}

fn finish_session(
    mut child: Option<std::process::Child>,
    sid: u32,
    leader_start_time: Option<u64>,
    grace: Duration,
    already_exited: bool,
    owed: Option<Owed>,
    name: &str,
) -> EndSessionReport {
    let report = if already_exited {
        EndSessionReport::default()
    } else {
        end_session(sid, leader_start_time, grace)
    };
    if !report.still_alive.is_empty() {
        funga_stroma::log(&format!(
            "pty {name}: session cleanup left pids alive: {:?}",
            report.still_alive
        ));
    }
    if let Some(mut c) = child.take().filter(|_| !already_exited) {
        if report.still_alive.contains(&sid) {
            let _ = c.try_wait();
        } else {
            let _ = c.wait();
        }
    }
    if let Some(owed) = owed {
        owed.ended(&report.still_alive);
    }
    report
}

struct EndParts {
    child: Option<std::process::Child>,
    sid: u32,
    leader_start_time: Option<u64>,
    grace: Duration,
    already_exited: bool,
    owed: Option<Owed>,
    name: String,
}

impl EndParts {
    fn finish(self) -> EndSessionReport {
        finish_session(
            self.child,
            self.sid,
            self.leader_start_time,
            self.grace,
            self.already_exited,
            self.owed,
            &self.name,
        )
    }
}

impl PtySessionGuard {
    fn new(child: std::process::Child, name: String, grace: Duration) -> Self {
        let sid = child.id();
        let leader_start_time = read_process_identity(sid).and_then(|id| id.start_time_ticks);
        Self {
            child: Some(child),
            controller: None,
            name,
            sid,
            leader_start_time,
            grace,
            armed: true,
            refused: false,
            owed: None,
        }
    }

    fn set_controller(&mut self, controller: Arc<Async<File>>) {
        self.controller = Some(controller);
    }

    fn controller_clone(&self) -> Option<Arc<Async<File>>> {
        self.controller.clone()
    }

    fn try_reap(&mut self) -> io::Result<Option<Exit>> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        match child.try_wait()? {
            Some(status) => {
                self.child = None;
                Ok(Some(exit_of(status)))
            }
            None => Ok(None),
        }
    }

    /// It ended by itself. Before anybody hears of it, and from here on nothing of its session is ended.
    fn disarm(&mut self) {
        self.armed = false;
        if let Some(owed) = self.owed.take() {
            owed.ended(&[]);
        }
    }

    /// Extract the owned child/controller parts for cleanup, deciding unassisted exit synchronously
    /// while `self.controller` is still open before closing the controller fd.
    fn take_end_parts(&mut self) -> Option<EndParts> {
        if !self.armed {
            self.controller = None;
            return None;
        }
        self.armed = false;
        let already_exited = !self.refused && self.child.as_mut().is_none_or(|c| matches!(c.try_wait(), Ok(Some(_))));
        self.controller = None;
        Some(EndParts {
            child: self.child.take(),
            sid: self.sid,
            leader_start_time: self.leader_start_time,
            grace: self.grace,
            already_exited,
            owed: self.owed.take(),
            name: self.name.clone(),
        })
    }

    /// End the session on the blocking pool and return its report.
    ///
    /// The blocking task is detached so cancelling `end_now` (for example on plugin or runtime
    /// removal) can never drop the child unreaped or leave its session running.
    async fn end_now(&mut self) -> EndSessionReport {
        let Some(parts) = self.take_end_parts() else {
            if let Some(mut child) = self.child.take() {
                let (tx, rx) = async_channel::bounded(1);
                blocking::unblock(move || {
                    let _ = child.wait();
                    let _ = tx.try_send(());
                })
                .detach();
                let _ = rx.recv().await;
            }
            return EndSessionReport::default();
        };
        let (tx, rx) = async_channel::bounded(1);
        blocking::unblock(move || {
            let _ = tx.try_send(parts.finish());
        })
        .detach();
        rx.recv().await.unwrap_or_default()
    }
}

impl Drop for PtySessionGuard {
    fn drop(&mut self) {
        let Some(parts) = self.take_end_parts() else {
            if let Some(mut child) = self.child.take() {
                blocking::unblock(move || {
                    let _ = child.wait();
                })
                .detach();
            }
            return;
        };
        blocking::unblock(move || {
            let _ = parts.finish();
        })
        .detach();
    }
}

/// Ensures `KillFinished` is posted if `supervise` is dropped before sending its own completion
/// (for instance if cancelled before its first poll).
struct RunDropGuard {
    run_id: u64,
    kill_done: Arc<KillDone>,
    run_notice: Option<Post<RunNotice>>,
}

impl RunDropGuard {
    fn disarm(&mut self) {
        self.run_notice = None;
    }
}

impl Drop for RunDropGuard {
    fn drop(&mut self) {
        if let Some(post) = self.run_notice.take() {
            self.kill_done.complete(Vec::new());
            let _ = post.send(RunNotice::KillFinished {
                run_id: self.run_id,
                still_alive: Vec::new(),
            });
        }
    }
}

struct IoChannels {
    write_rx: Receiver<Vec<u8>>,
    done_tx: Sender<usize>,
    resize_rx: Receiver<PtySize>,
    kill_rx: Receiver<()>,
}

/// Size the controller read buffer to fit inside both [`MAX_OUTPUT_CHUNK`] and the receiver's
/// `PtyEvent` queue byte limit so a tight receiver queue never hits `CallError::TooLarge`.
fn pty_chunk_cap(deliver: To<PtyEvent>, name: &str) -> usize {
    let Some(per_msg) = receiver_per_message_limit(deliver) else {
        return MAX_OUTPUT_CHUNK;
    };
    let overhead = PtyEvent {
        name: name.to_owned(),
        seq: u64::MAX,
        what: PtyOutput::Output(Vec::new()),
    }
    .encoded_len()
    .unwrap_or(64)
    .saturating_add(16);
    per_msg.saturating_sub(overhead).clamp(1, MAX_OUTPUT_CHUNK)
}

async fn deliver_pty_spawn_failed(deliver: To<PtyEvent>, name: &str, seq: u64, why: String) {
    let ev = match receiver_per_message_limit(deliver) {
        Some(budget) => fit_pty_spawn_failed(name, seq, &why, budget).unwrap_or_else(|| PtyEvent {
            name: name.to_owned(),
            seq,
            what: PtyOutput::SpawnFailed(String::new()),
        }),
        None => PtyEvent {
            name: name.to_owned(),
            seq,
            what: PtyOutput::SpawnFailed(why),
        },
    };
    if let Err(err) = deliver.send(ev).await {
        funga_stroma::log(&format!("pty {name}: SpawnFailed delivery failed: {err}"));
    }
}

fn drain_latest_resize(resize_rx: &Receiver<PtySize>) -> Option<PtySize> {
    let mut latest = None;
    while let Ok(sz) = resize_rx.try_recv() {
        latest = Some(sz);
    }
    latest
}

enum RunOutcome {
    NaturalExit(Exit),
    DeliveryFailed,
    Killed,
}

/// Settle a killed run in three strict steps so `KillWait` callers neither lose `Left(pids)` nor
/// observe a stale killing entry on an immediate follow-up call:
///
/// 1. `KillDone` removes `run_id` from `book.killing` in the registry **before** waking any
///    waiter, so a second `KillWait` issued right after the first returns sees `NotFound` rather
///    than being handed on to this dying child scope.
/// 2. `kill_done.complete` + `run_wait_kill.ask` wakes and drains every `KillWait` already queued
///    on this child's wait actor so they receive `Left(pids)` instead of `if_gone`'s `Gone`.
/// 3. `RemoveRun` removes `run_id` from `runs` last, tearing down the child scope only after all
///    queued waiters have been answered.
async fn finish_killed(
    run_guard: &mut RunDropGuard,
    run_id: u64,
    still_alive: Vec<u32>,
    kill_done: &KillDone,
    run_notice: To<RunNotice>,
    run_wait_kill: To<RunWaitKill>,
    run_notice_post: &Post<RunNotice>,
) {
    let _ = run_notice
        .ask(RunNotice::KillDone {
            run_id,
            still_alive: still_alive.clone(),
        })
        .await;
    kill_done.complete(still_alive);
    let _ = run_wait_kill.ask(RunWaitKill).await;
    run_guard.disarm();
    let _ = run_notice_post.send(RunNotice::RemoveRun { run_id });
}

#[allow(clippy::too_many_arguments)]
async fn supervise(
    mut run_guard: RunDropGuard,
    name: String,
    run_id: u64,
    spec: PtySpec,
    io: IoChannels,
    deliver: To<PtyEvent>,
    run_notice: To<RunNotice>,
    run_notice_post: Post<RunNotice>,
    kill_done: Arc<KillDone>,
    run_wait_kill: To<RunWaitKill>,
    cfg: TaskConfig,
) {
    let mut seq = 0u64;
    let close_io = || {
        io.write_rx.close();
        io.resize_rx.close();
    };
    if io.kill_rx.is_closed() {
        close_io();
        finish_killed(
            &mut run_guard,
            run_id,
            Vec::new(),
            &kill_done,
            run_notice,
            run_wait_kill,
            &run_notice_post,
        )
        .await;
        return;
    }

    let initial_size = drain_latest_resize(&io.resize_rx).unwrap_or(spec.size);
    let spawned = match spawn_pty_child(&spec, initial_size) {
        Ok(s) => s,
        Err(e) => {
            close_io();
            let prog = spec.argv.first().map_or("", String::as_str);
            seq = seq.saturating_add(1);
            deliver_pty_spawn_failed(deliver, &name, seq, format!("could not start {prog:?}: {e}")).await;
            run_guard.disarm();
            let _ = run_notice
                .ask(RunNotice::Ended {
                    name,
                    run_id,
                    kind: EndKind::SpawnFailed,
                    still_alive: Vec::new(),
                })
                .await;
            kill_done.complete(Vec::new());
            return;
        }
    };

    // Guard is armed before any `.await` so cancellation at any point kills the whole session
    // and reaps the child.
    let mut session_guard = PtySessionGuard::new(spawned.child, name.clone(), cfg.kill_grace);
    let pid = session_guard.sid;
    let exit_waiter = ChildExitWaiter::new(pid);

    let controller = match Async::new(spawned.controller_file) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            close_io();
            let report = session_guard.end_now().await;
            seq = seq.saturating_add(1);
            deliver_pty_spawn_failed(
                deliver,
                &name,
                seq,
                format!("could not register pty controller fd: {e}"),
            )
            .await;
            let still_alive = report.still_alive;
            run_guard.disarm();
            let _ = run_notice
                .ask(RunNotice::Ended {
                    name,
                    run_id,
                    kind: EndKind::SpawnFailed,
                    still_alive: still_alive.clone(),
                })
                .await;
            kill_done.complete(still_alive);
            return;
        }
    };
    session_guard.set_controller(controller);

    if io.kill_rx.is_closed() {
        close_io();
        let report = session_guard.end_now().await;
        finish_killed(
            &mut run_guard,
            run_id,
            report.still_alive,
            &kill_done,
            run_notice,
            run_wait_kill,
            &run_notice_post,
        )
        .await;
        return;
    }

    if let Some(latest) = drain_latest_resize(&io.resize_rx)
        && let Some(ctrl_ref) = session_guard.controller_clone()
    {
        apply_resize_logged(&ctrl_ref, latest, &name);
    }

    if let Some(register) = &cfg.register {
        let begun = Begun {
            name: name.clone(),
            pid,
            start: session_guard.leader_start_time,
        };
        session_guard.owed = Some(Owed(register.clone(), begun.clone()));
        let limit = async {
            async_io::Timer::after(REGISTER_LIMIT).await;
            Err(format!("no answer within {} s", REGISTER_LIMIT.as_secs()))
        };
        match or(async { Some(or(register.begun(&begun), limit).await) }, async {
            let _ = io.kill_rx.recv().await;
            None
        })
        .await
        {
            Some(Ok(())) => {}
            Some(Err(why)) => {
                close_io();
                session_guard.refused = true;
                let report = session_guard.end_now().await;
                seq = seq.saturating_add(1);
                deliver_pty_spawn_failed(deliver, &name, seq, why).await;
                let still_alive = report.still_alive;
                run_guard.disarm();
                let _ = run_notice
                    .ask(RunNotice::Ended {
                        name,
                        run_id,
                        kind: EndKind::SpawnFailed,
                        still_alive: still_alive.clone(),
                    })
                    .await;
                kill_done.complete(still_alive);
                return;
            }
            None => {
                close_io();
                let report = session_guard.end_now().await;
                finish_killed(
                    &mut run_guard,
                    run_id,
                    report.still_alive,
                    &kill_done,
                    run_notice,
                    run_wait_kill,
                    &run_notice_post,
                )
                .await;
                return;
            }
        }
    }

    seq = seq.saturating_add(1);
    let started_ev = PtyEvent {
        name: name.clone(),
        seq,
        what: PtyOutput::Started { pid },
    };
    match or(async { Some(deliver.send(started_ev).await) }, async {
        let _ = io.kill_rx.recv().await;
        None
    })
    .await
    {
        Some(Ok(())) => {}
        Some(Err(err)) => {
            funga_stroma::log(&format!("pty {name}: Started delivery failed (ending session): {err}"));
            close_io();
            let report = session_guard.end_now().await;
            let still_alive = report.still_alive;
            run_guard.disarm();
            let _ = run_notice
                .ask(RunNotice::Ended {
                    name,
                    run_id,
                    kind: EndKind::Killed,
                    still_alive: still_alive.clone(),
                })
                .await;
            kill_done.complete(still_alive);
            return;
        }
        None => {
            close_io();
            let report = session_guard.end_now().await;
            finish_killed(
                &mut run_guard,
                run_id,
                report.still_alive,
                &kill_done,
                run_notice,
                run_wait_kill,
                &run_notice_post,
            )
            .await;
            return;
        }
    }

    // Scope `reader_controller` and `io_controller` so both clones drop before
    // `session_guard.end_now()`, leaving `session_guard` as the sole strong reference to the fd.
    let outcome = {
        let Some(reader_controller) = session_guard.controller_clone() else {
            return;
        };
        let Some(io_controller) = session_guard.controller_clone() else {
            return;
        };
        let chunk_cap = pty_chunk_cap(deliver, &name);

        let reader_and_exit = async {
            let mut buf = vec![0u8; chunk_cap];
            let mut known_exit: Option<Exit> = None;
            let mut pacer = OutputPacer::new(cfg.paced_output);

            loop {
                let outcome = or(
                    async { ReadOrExit::Read(read_pty_once(&reader_controller, &mut buf).await) },
                    async { ReadOrExit::Exited(wait_child_exit(&mut session_guard, &exit_waiter).await) },
                )
                .await;

                match outcome {
                    ReadOrExit::Read(Ok(0)) => break,
                    ReadOrExit::Read(Ok(n)) => {
                        let chunk = buf.get(..n).map(<[u8]>::to_vec).unwrap_or_default();
                        seq = seq.saturating_add(1);
                        if !pacer
                            .deliver(
                                deliver,
                                PtyEvent {
                                    name: name.clone(),
                                    seq,
                                    what: PtyOutput::Output(chunk),
                                },
                                n,
                                &name,
                            )
                            .await
                        {
                            return RunOutcome::DeliveryFailed;
                        }
                    }
                    ReadOrExit::Read(Err(e)) => {
                        if !is_pty_eof(&e) {
                            funga_stroma::log(&format!("pty {name}: controller read error: {e}"));
                        }
                        break;
                    }
                    ReadOrExit::Exited(exit) => {
                        known_exit = Some(exit);
                        break;
                    }
                }
            }

            let exit = match known_exit {
                None => wait_child_exit(&mut session_guard, &exit_waiter).await,
                Some(exit) => {
                    let mut drained_after_exit = 0usize;
                    while drained_after_exit < cfg.max_post_exit_drain_bytes {
                        let step = or(
                            async { Some(read_pty_once(&reader_controller, &mut buf).await) },
                            async {
                                async_io::Timer::after(cfg.exit_drain_idle).await;
                                None
                            },
                        )
                        .await;
                        match step {
                            Some(Ok(0)) | None => break,
                            Some(Ok(n)) => {
                                let chunk = buf.get(..n).map(<[u8]>::to_vec).unwrap_or_default();
                                drained_after_exit = drained_after_exit.saturating_add(n);
                                seq = seq.saturating_add(1);
                                if !pacer
                                    .deliver(
                                        deliver,
                                        PtyEvent {
                                            name: name.clone(),
                                            seq,
                                            what: PtyOutput::Output(chunk),
                                        },
                                        n,
                                        &name,
                                    )
                                    .await
                                {
                                    return RunOutcome::DeliveryFailed;
                                }
                            }
                            Some(Err(e)) => {
                                if !is_pty_eof(&e) {
                                    funga_stroma::log(&format!("pty {name}: post-exit read error: {e}"));
                                }
                                break;
                            }
                        }
                    }
                    exit
                }
            };

            RunOutcome::NaturalExit(exit)
        };

        let io_task = async {
            io_loop(&io_controller, &io.write_rx, &io.done_tx, &io.resize_rx, &name).await;
            std::future::pending::<RunOutcome>().await
        };

        let wait_kill = async {
            let _ = io.kill_rx.recv().await;
            RunOutcome::Killed
        };

        or(reader_and_exit, or(io_task, wait_kill)).await
    };

    io.write_rx.close();
    io.resize_rx.close();
    match outcome {
        RunOutcome::NaturalExit(exit) => {
            session_guard.disarm();
            seq = seq.saturating_add(1);
            if let Err(err) = deliver
                .send(PtyEvent {
                    name: name.clone(),
                    seq,
                    what: PtyOutput::Exited(exit),
                })
                .await
            {
                funga_stroma::log(&format!("pty {name}: Exited delivery failed: {err}"));
            }
            run_guard.disarm();
            let _ = run_notice
                .ask(RunNotice::Ended {
                    name,
                    run_id,
                    kind: EndKind::Exited(exit),
                    still_alive: Vec::new(),
                })
                .await;
            kill_done.complete(Vec::new());
        }
        RunOutcome::DeliveryFailed => {
            let report = session_guard.end_now().await;
            let still_alive = report.still_alive;
            run_guard.disarm();
            let _ = run_notice
                .ask(RunNotice::Ended {
                    name,
                    run_id,
                    kind: EndKind::Killed,
                    still_alive: still_alive.clone(),
                })
                .await;
            kill_done.complete(still_alive);
        }
        RunOutcome::Killed => {
            let report = session_guard.end_now().await;
            finish_killed(
                &mut run_guard,
                run_id,
                report.still_alive,
                &kill_done,
                run_notice,
                run_wait_kill,
                &run_notice_post,
            )
            .await;
        }
    }
}

enum ReadOrExit {
    Read(io::Result<usize>),
    Exited(Exit),
}

enum IoEvent {
    Resize(Result<PtySize, async_channel::RecvError>),
    Write(Result<Vec<u8>, async_channel::RecvError>),
}

enum WriteOrResize {
    Wrote(io::Result<usize>),
    Resize(Result<PtySize, async_channel::RecvError>),
}

async fn read_pty_once(controller: &Async<File>, buf: &mut [u8]) -> io::Result<usize> {
    controller.read_with(|mut f| f.read(buf)).await
}

fn apply_resize_logged(controller: &Async<File>, size: PtySize, name: &str) {
    if let Err(e) = apply_winsize(controller, size) {
        funga_stroma::log(&format!(
            "pty {name}: failed to apply resize {}x{}: {e}",
            size.rows, size.cols
        ));
    }
}

/// Pumps queued input writes and window resizes on one task.
///
/// Resizes are drained before every write chunk (so a `Resize` followed by a `Write` always runs
/// `TIOCSWINSZ` first) and also raced against blocked writes (so a stalled reader never delays a
/// resize).
async fn io_loop(
    controller: &Async<File>,
    write_rx: &Receiver<Vec<u8>>,
    done_tx: &Sender<usize>,
    resize_rx: &Receiver<PtySize>,
    name: &str,
) {
    let mut write_open = true;
    let mut resize_open = true;
    while write_open || resize_open {
        if let Some(sz) = drain_latest_resize(resize_rx) {
            apply_resize_logged(controller, sz, name);
        }
        let next = match (write_open, resize_open) {
            (true, true) => {
                or(async { IoEvent::Resize(resize_rx.recv().await) }, async {
                    IoEvent::Write(write_rx.recv().await)
                })
                .await
            }
            (true, false) => IoEvent::Write(write_rx.recv().await),
            (false, true) => IoEvent::Resize(resize_rx.recv().await),
            (false, false) => break,
        };
        match next {
            IoEvent::Resize(Ok(sz)) => {
                let latest = drain_latest_resize(resize_rx).unwrap_or(sz);
                apply_resize_logged(controller, latest, name);
            }
            IoEvent::Resize(Err(_)) => resize_open = false,
            IoEvent::Write(Err(_)) => write_open = false,
            IoEvent::Write(Ok(chunk)) => {
                if let Some(sz) = drain_latest_resize(resize_rx) {
                    apply_resize_logged(controller, sz, name);
                }
                let mut offset = 0usize;
                while offset < chunk.len() {
                    let slice = chunk.get(offset..).unwrap_or(&[]);
                    let step = if resize_open {
                        or(async { WriteOrResize::Resize(resize_rx.recv().await) }, async {
                            WriteOrResize::Wrote(controller.write_with(|mut f| f.write(slice)).await)
                        })
                        .await
                    } else {
                        WriteOrResize::Wrote(controller.write_with(|mut f| f.write(slice)).await)
                    };
                    match step {
                        WriteOrResize::Resize(Ok(sz)) => {
                            let latest = drain_latest_resize(resize_rx).unwrap_or(sz);
                            apply_resize_logged(controller, latest, name);
                        }
                        WriteOrResize::Resize(Err(_)) => resize_open = false,
                        WriteOrResize::Wrote(Ok(0)) | WriteOrResize::Wrote(Err(_)) => {
                            let _ = done_tx.try_send(chunk.len().saturating_sub(offset));
                            write_open = false;
                            break;
                        }
                        WriteOrResize::Wrote(Ok(n)) => {
                            offset = offset.saturating_add(n);
                            let _ = done_tx.try_send(n);
                        }
                    }
                }
            }
        }
    }
}

/// On Linux, reading a PTY controller after all slave fds close and buffered data drains returns
/// `EIO` (errno 5); on macOS/BSD it returns `Ok(0)`.
fn is_pty_eof(err: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    {
        err.raw_os_error() == Some(libc::EIO)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = err;
        false
    }
}

// Child exit waiter

struct ChildExitWaiter {
    #[cfg(target_os = "linux")]
    pidfd: Option<Async<rustix::fd::OwnedFd>>,
}

impl ChildExitWaiter {
    fn new(pid: u32) -> Self {
        #[cfg(target_os = "linux")]
        {
            let pidfd = i32::try_from(pid)
                .ok()
                .and_then(rustix::process::Pid::from_raw)
                .and_then(|rpid| rustix::process::pidfd_open(rpid, rustix::process::PidfdFlags::NONBLOCK).ok())
                .and_then(|fd| Async::new_nonblocking(fd).ok());
            Self { pidfd }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            Self {}
        }
    }
}

/// Wait for the session leader to exit without blocking any thread or reactor.
///
/// On Linux 5.3+, awaits `EPOLLIN` on a non-blocking `pidfd` registered in `async-io` and then
/// reaps non-blockingly via `child.try_wait()`. Falls back to a short `async_io::Timer` poll of
/// `child.try_wait()` on non-Linux Unix (or kernels without `pidfd_open`).
async fn wait_child_exit(guard: &mut PtySessionGuard, waiter: &ChildExitWaiter) -> Exit {
    loop {
        match guard.try_reap() {
            Ok(Some(exit)) => return exit,
            Ok(None) => {}
            Err(_) => {
                return Exit {
                    code: None,
                    signal: None,
                };
            }
        }

        #[cfg(target_os = "linux")]
        if let Some(pidfd) = &waiter.pidfd
            && pidfd.readable().await.is_ok()
        {
            match guard.try_reap() {
                Ok(Some(exit)) => return exit,
                Ok(None) => {
                    async_io::Timer::after(Duration::from_millis(5)).await;
                    continue;
                }
                Err(_) => {
                    return Exit {
                        code: None,
                        signal: None,
                    };
                }
            }
        }

        #[cfg(not(target_os = "linux"))]
        let _ = waiter;

        async_io::Timer::after(Duration::from_millis(10)).await;
    }
}

// Unix PTY spawn

struct SpawnedPty {
    child: std::process::Child,
    controller_file: File,
}

fn winsize_of(size: PtySize) -> rustix::termios::Winsize {
    rustix::termios::Winsize {
        ws_row: size.rows,
        ws_col: size.cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

fn apply_winsize(controller: &Async<File>, size: PtySize) -> io::Result<()> {
    use std::os::fd::AsFd;
    rustix::termios::tcsetwinsize(controller.as_fd(), winsize_of(size)).map_err(io::Error::from)
}

fn spawn_pty_child(spec: &PtySpec, initial_size: PtySize) -> io::Result<SpawnedPty> {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    let ws = winsize_of(initial_size);
    let pty = rustix_openpty::openpty(None, Some(&ws)).map_err(io::Error::from)?;

    let stdin_fd = pty.user.try_clone()?;
    let stdout_fd = pty.user.try_clone()?;
    let stderr_fd = pty.user;

    let mut argv = spec.argv.iter();
    let program = argv.next().map_or("", String::as_str);
    let mut cmd = Command::new(program);
    if let Some(arg0) = &spec.argv0 {
        cmd.arg0(arg0);
    }
    cmd.args(argv)
        .stdin(Stdio::from(stdin_fd))
        .stdout(Stdio::from(stdout_fd))
        .stderr(Stdio::from(stderr_fd));

    if let Some(cwd) = &spec.cwd {
        cmd.current_dir(cwd);
    }
    match &spec.env {
        PtyEnv::Inherit { set, remove } => {
            for k in remove {
                cmd.env_remove(k);
            }
            cmd.envs(set.iter().map(|(k, v)| (k, v)));
        }
        PtyEnv::Exact(vars) => {
            cmd.env_clear();
            cmd.envs(vars.iter().map(|(k, v)| (k, v)));
        }
    }

    configure_child_session(&mut cmd, true);

    let child = cmd.spawn()?;
    drop(cmd);

    Ok(SpawnedPty {
        child,
        controller_file: File::from(pty.controller),
    })
}

/// The single `unsafe` function in `funga-xylaria`.
///
/// Installs a `pre_exec` hook that resets the child's signal mask and dispositions to defaults,
/// creates a new session (`setsid`), and with `terminal` makes stdin (the slave PTY) the
/// controlling terminal (`TIOCSCTTY`). [`crate::Processes`] uses it without a terminal.
#[allow(unsafe_code)]
pub(crate) fn configure_child_session(cmd: &mut std::process::Command, terminal: bool) {
    use std::os::unix::process::CommandExt;

    #[cfg(target_os = "linux")]
    const MAX_SIG: libc::c_int = 65;
    #[cfg(not(target_os = "linux"))]
    const MAX_SIG: libc::c_int = 32;

    // SAFETY: `pre_exec` runs in the forked child immediately before `execve`, after `std` has
    // already `dup2`'d the child's fds 0, 1, and 2 (the slave PTY with `terminal`). The closure
    // captures one `bool` by value. Every operation inside the closure is
    // strictly POSIX async-signal-safe (IEEE Std 1003.1 `signal-safety(7)`) with zero heap
    // allocation, zero locks, and no shared parent state mutation:
    // 1. `sigemptyset` + `sigprocmask(SIG_SETMASK, &empty, NULL)` clears any signal mask
    //    inherited from the parent thread.
    // 2. `sigaction(sig, &dfl, NULL)` with `sa_sigaction = SIG_DFL`, empty mask, and flags = 0
    //    resets inherited `SIG_IGN` (and any other) dispositions back to defaults across all
    //    signals `1..MAX_SIG`, skipping uncatchable `SIGKILL`/`SIGSTOP` and ignoring `EINVAL`
    //    returned for libc-reserved signals (e.g. Linux NPTL 32/33). `libc::sigset_t` and
    //    `libc::sigaction` are C POD structs valid when zero-initialized.
    // 3. `rustix::process::setsid()` invokes raw `setsid(2)` to make the child a new session
    //    and process-group leader with no controlling terminal.
    // 4. `rustix::process::ioctl_tiocsctty(io::stdin())` invokes raw `ioctl(0, TIOCSCTTY, 0)`
    //    to attach the slave PTY on fd 0 as the new session's controlling terminal.
    unsafe {
        cmd.pre_exec(move || {
            let mut empty: libc::sigset_t = std::mem::zeroed();
            if libc::sigemptyset(&mut empty) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::sigprocmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
            let mut dfl: libc::sigaction = std::mem::zeroed();
            dfl.sa_sigaction = libc::SIG_DFL;
            dfl.sa_mask = empty;
            dfl.sa_flags = 0;
            let mut sig: libc::c_int = 1;
            while sig < MAX_SIG {
                if sig != libc::SIGKILL && sig != libc::SIGSTOP {
                    let _ = libc::sigaction(sig, &dfl, std::ptr::null_mut());
                }
                sig += 1;
            }
            rustix::process::setsid().map_err(io::Error::from)?;
            if terminal {
                rustix::process::ioctl_tiocsctty(io::stdin()).map_err(io::Error::from)?;
            }
            Ok(())
        });
    }
}

fn exit_of(status: std::process::ExitStatus) -> Exit {
    use std::os::unix::process::ExitStatusExt;
    Exit {
        code: status.code(),
        signal: status.signal(),
    }
}
