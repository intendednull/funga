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
//!   from 1, each [`PtyOutput::Output`] chunk at most [`MAX_OUTPUT_CHUNK`] (64 KiB). Delivery uses
//!   a waiting send (`send_async`), so a slow owner backs up through the kernel PTY buffer to the
//!   program and nothing is lost while memory stays bounded.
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

use async_io::Async;
use funga_stroma::{
    CallError, Codec, Face, FamilyRead, FamilySlot, In, Key, Local, Message, Plugin, Read, Reply, Setup, SetupError,
    State, To,
};
use futures_lite::future::or;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::File;
use std::future::Future;
use std::io::{self, Read as _, Write as _};
use std::pin::Pin;
use std::sync::{Arc, Weak};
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

/// Kill the entire session of PTY `name` and wait until every session member is gone or the
/// post-`SIGKILL` confirmation window elapses, reporting any PIDs that could not be ended.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/KillWait@1", key = (), reply = KillWaitOutcome)]
pub struct KillWait {
    pub name: String,
}

/// Outcome of [`KillWait`].
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum KillWaitOutcome {
    /// No live or finishing PTY with this name was found.
    NotFound,
    /// Every process of the session is gone.
    Gone,
    /// These PIDs remained alive after `SIGKILL` (another user's or stuck in the kernel).
    Left(Vec<u32>),
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/BeginKillWait@1", key = (), reply = Option<u64>)]
struct BeginKillWait {
    name: String,
}

/// An event from a PTY child. `seq` counts a PTY's events from 1 so consumers detect gaps.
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

/// Internal per-spawn run record keyed by monotonic `gen` so rapid `Kill` + `Spawn` of the same
/// name always gets a fresh child scope in `for_each_in`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "pty/Run@1", key = u64)]
struct Run {
    name: String,
}

/// From a PTY task to the registry: the run is over and its final event was delivered.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "pty/Ended@1", key = (), reply = ())]
struct Ended {
    name: String,
    run_id: u64,
    /// `None`: it never started (`SpawnFailed`).
    exit: Option<Exit>,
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

/// Byte and chunk window between pacing syncs for [`Ptys::scoped`]. Keeping at most
/// `PACED_SYNC_BYTES + MAX_OUTPUT_CHUNK` (128 KiB, half of `MAX_READ`) and at most
/// `PACED_SYNC_CHUNKS` (16 << 64 mailbox slots) in flight preserves kernel-to-user pipelining
/// while guaranteeing `deliver.ask` never hits `Full` and sibling handlers in the owner's group
/// (like `ReadOutput`) never starve behind a full 64-slot burst.
const PACED_SYNC_BYTES: usize = 64 * 1024;
const PACED_SYNC_CHUNKS: usize = 16;

#[derive(Clone, Copy)]
struct OutputPacer {
    enabled: bool,
    bytes: usize,
    chunks: usize,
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
        let res = if !self.enabled {
            deliver.send_async(ev).await
        } else {
            self.bytes = self.bytes.saturating_add(chunk_len);
            self.chunks = self.chunks.saturating_add(1);
            if self.bytes >= PACED_SYNC_BYTES || self.chunks >= PACED_SYNC_CHUNKS {
                self.bytes = 0;
                self.chunks = 0;
                deliver.ask(ev).await
            } else {
                deliver.send_async(ev).await
            }
        };
        match res {
            Ok(()) => true,
            Err(CallError::Gone(_) | CallError::Stopped) => false,
            Err(other) => {
                funga_stroma::log(&format!("pty {name}: output delivery failed (continuing): {other}"));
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
    /// When `true` (`Ptys::scoped`), pace output via [`OutputPacer`] so sibling request handlers
    /// in the owner's group never queue behind a full 64-slot output burst.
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
        let ptys = s.family_slot::<Pty>(key.child("ptys"));
        let runs = s.family_slot::<Run>(key.child("runs"));
        let begin_kill_wait = s.private_message::<BeginKillWait>(());
        let ended = s.private_message::<Ended>(());

        let table = Table::new(self.max_write_queue);

        s.group(facts)
            .local(table.clone())
            .on_with(spawn, on_spawn, (ptys, runs))
            .on(write, on_write)
            .on_with(resize, on_resize, ptys)
            .on_with(kill, on_kill, (ptys, runs))
            .on_with(begin_kill_wait, on_begin_kill_wait, (ptys, runs))
            .on_with(ended, on_ended, (ptys, runs));

        s.actor(on_kill_wait, (kill_wait, begin_kill_wait, table.clone()));

        let deliver = self.deliver;
        let cfg = TaskConfig {
            register: self.register,
            kill_grace: self.kill_grace,
            exit_drain_idle: self.exit_drain_idle,
            max_post_exit_drain_bytes: self.max_post_exit_drain_bytes,
            paced_output: self.private_slots,
        };
        let table_for_tasks = table;
        s.for_each_in(runs.read_only(), move |run_id, _member, sub| {
            let Some((ctrl, wake_rx)) = table_for_tasks.take_run_rx(run_id) else {
                // Already killed before the child scope mounted.
                return Ok(());
            };
            let task = format!("pty:{}:{run_id}", ctrl.name);
            // Constructed before `spawn` and moved into `supervise` so even if the unpolled
            // future is dropped immediately by a racing `KillWait`, `RunDropGuard::drop` runs
            // `ctrl.close()` + `ctrl.finish_kill_if_unarmed()` and wakes waiters.
            let drop_guard = RunDropGuard(ctrl);
            sub.native_tasks()
                .spawn(&task, supervise(drop_guard, wake_rx, deliver, ended, cfg.clone()))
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

// Handlers

fn on_spawn(
    m: In<Spawn>,
    f: &mut PtyFacts,
    table: Local<Table>,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<Run>,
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
    if table.contains_name(&name) {
        return Ok(Reply(Err(format!(
            "pty {name} is already running; kill it first or choose another name"
        ))));
    }

    let size = spec.size;
    let run_id = table.next_run_id();
    ptys.put(
        name.clone(),
        Pty {
            spec: spec.clone(),
            size,
        },
    )?;
    if let Err(e) = runs.put(run_id, Run { name: name.clone() }) {
        let _ = ptys.remove(name);
        return Err(e);
    }
    table.insert(run_id, name, spec);
    f.spawned = f.spawned.saturating_add(1);
    f.running = f.running.saturating_add(1);
    Ok(Reply(Ok(())))
}

fn on_write(m: In<Write>, f: &mut PtyFacts, table: Local<Table>) -> Reply<Result<(), WriteError>> {
    let Write { name, bytes } = m.into_inner();
    let Some(ctrl) = table.get_by_name(&name) else {
        return Reply(Err(WriteError::NotFound { name }));
    };
    match ctrl.push_write(bytes) {
        Ok(()) => Reply(Ok(())),
        Err(err @ WriteError::Full { .. }) => {
            f.writes_refused_full = f.writes_refused_full.saturating_add(1);
            Reply(Err(err))
        }
        Err(err) => Reply(Err(err)),
    }
}

fn on_resize(
    m: In<Resize>,
    _f: &PtyFacts,
    table: Local<Table>,
    ptys: FamilySlot<Pty>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let Resize { name, size } = m.into_inner();
    if let Err(why) = size.validate(&name) {
        return Ok(Reply(Err(why)));
    }
    let Some(ctrl) = table.get_by_name(&name) else {
        return Ok(Reply(Err(format!(
            "pty {name} is not running; spawn it before resizing"
        ))));
    };
    if let Err(why) = ctrl.resize(size) {
        return Ok(Reply(Err(why)));
    }
    ptys.put(
        name,
        Pty {
            spec: ctrl.spec.clone(),
            size,
        },
    )?;
    Ok(Reply(Ok(())))
}

fn on_kill(
    m: In<Kill>,
    f: &mut PtyFacts,
    table: Local<Table>,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<Run>,
) -> Result<Reply<bool>, CallError> {
    let name = m.into_inner().name;
    let Some(ctrl) = table.get_by_name(&name) else {
        f.killed_before_start.push(name);
        let excess = f.killed_before_start.len().saturating_sub(KILLED_EARLY_KEPT);
        f.killed_before_start.drain(..excess);
        return Ok(Reply(false));
    };
    ptys.remove(name.clone())?;
    runs.remove(ctrl.run_id)?;
    let was_pending = table.mark_finishing(ctrl.run_id, &name, ctrl.clone());
    ctrl.close();
    if was_pending {
        ctrl.finish_kill_report(EndSessionReport::default());
    }
    f.running = f.running.saturating_sub(1);
    f.killed = f.killed.saturating_add(1);
    Ok(Reply(true))
}

fn on_begin_kill_wait(
    m: In<BeginKillWait>,
    f: &mut PtyFacts,
    table: Local<Table>,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<Run>,
) -> Result<Reply<Option<u64>>, CallError> {
    let name = m.into_inner().name;
    if let Some(ctrl) = table.get_by_name(&name) {
        ptys.remove(name.clone())?;
        runs.remove(ctrl.run_id)?;
        let was_pending = table.mark_finishing(ctrl.run_id, &name, ctrl.clone());
        ctrl.close();
        if was_pending {
            ctrl.finish_kill_report(EndSessionReport::default());
        }
        f.running = f.running.saturating_sub(1);
        f.killed = f.killed.saturating_add(1);
        return Ok(Reply(Some(ctrl.run_id)));
    }
    if let Some(run_id) = table.finishing_run_id(&name) {
        return Ok(Reply(Some(run_id)));
    }
    // Remember early kill-wait so a `Spawn` racing behind it never starts a child process.
    f.killed_before_start.push(name);
    let excess = f.killed_before_start.len().saturating_sub(KILLED_EARLY_KEPT);
    f.killed_before_start.drain(..excess);
    Ok(Reply(None))
}

async fn on_kill_wait(
    m: In<KillWait>,
    begin_kill: To<BeginKillWait>,
    table: funga_stroma::Config<Table>,
) -> Result<Reply<KillWaitOutcome>, CallError> {
    let name = m.into_inner().name;
    let Some(run_id) = begin_kill.ask(BeginKillWait { name }).await? else {
        return Ok(Reply(KillWaitOutcome::NotFound));
    };
    let report = match table.subscribe_kill_report(run_id) {
        None => EndSessionReport::default(),
        Some(Ok(done)) => done,
        Some(Err(rx)) => rx.recv().await.unwrap_or_default(),
    };
    table.prune_finished(run_id);
    if report.still_alive.is_empty() {
        Ok(Reply(KillWaitOutcome::Gone))
    } else {
        Ok(Reply(KillWaitOutcome::Left(report.still_alive)))
    }
}

fn on_ended(
    m: In<Ended>,
    f: &mut PtyFacts,
    table: Local<Table>,
    ptys: FamilySlot<Pty>,
    runs: FamilySlot<Run>,
) -> Result<(), CallError> {
    let Ended { name, run_id, exit } = m.into_inner();
    let Some(ctrl) = table.get_by_name(&name) else {
        return Ok(()); // killed meanwhile
    };
    if ctrl.run_id != run_id {
        return Ok(()); // replaced by a newer spawn of the same name
    }
    ptys.remove(name.clone())?;
    runs.remove(run_id)?;
    table.remove_run(run_id, &name);
    ctrl.close();
    f.running = f.running.saturating_sub(1);
    let count = match exit {
        None => &mut f.spawn_failed,
        Some(e) if e.success() => &mut f.exited_ok,
        Some(_) => &mut f.exited_failed,
    };
    *count = count.saturating_add(1);
    Ok(())
}

// Per-PTY control and table

const FINISHING_RETAIN_CAP: usize = 64;

struct TableInner {
    next_run_id: u64,
    max_write_queue: usize,
    by_name: HashMap<String, Arc<PtyControl>>,
    pending_runs: HashMap<u64, (Arc<PtyControl>, async_channel::Receiver<()>)>,
    finishing: HashMap<u64, Arc<PtyControl>>,
    finishing_by_name: HashMap<String, u64>,
    finishing_order: VecDeque<u64>,
}

#[derive(Clone)]
struct Table(Arc<Mutex<TableInner>>);

impl Table {
    fn new(max_write_queue: usize) -> Self {
        Self(Arc::new(Mutex::new(TableInner {
            next_run_id: 1,
            max_write_queue,
            by_name: HashMap::new(),
            pending_runs: HashMap::new(),
            finishing: HashMap::new(),
            finishing_by_name: HashMap::new(),
            finishing_order: VecDeque::new(),
        })))
    }

    fn next_run_id(&self) -> u64 {
        let mut inner = self.0.lock();
        let id = inner.next_run_id;
        inner.next_run_id = id.saturating_add(1);
        id
    }

    fn contains_name(&self, name: &str) -> bool {
        self.0.lock().by_name.contains_key(name)
    }

    fn get_by_name(&self, name: &str) -> Option<Arc<PtyControl>> {
        self.0.lock().by_name.get(name).cloned()
    }

    fn insert(&self, run_id: u64, name: String, spec: PtySpec) {
        let mut inner = self.0.lock();
        let limit = inner.max_write_queue;
        let (ctrl, wake_rx) = PtyControl::new(run_id, name.clone(), spec, limit);
        inner.by_name.insert(name, ctrl.clone());
        inner.pending_runs.insert(run_id, (ctrl, wake_rx));
    }

    fn take_run_rx(&self, run_id: u64) -> Option<(Arc<PtyControl>, async_channel::Receiver<()>)> {
        self.0.lock().pending_runs.remove(&run_id)
    }

    fn remove_run(&self, run_id: u64, name: &str) {
        let mut inner = self.0.lock();
        inner.pending_runs.remove(&run_id);
        if inner.by_name.get(name).is_some_and(|c| c.run_id == run_id) {
            inner.by_name.remove(name);
        }
    }

    /// Move a killed run into `finishing` so `KillWait` can still observe its `EndSessionReport`.
    /// Returns `true` if the run had not yet been picked up by `for_each_in`.
    fn mark_finishing(&self, run_id: u64, name: &str, ctrl: Arc<PtyControl>) -> bool {
        let mut inner = self.0.lock();
        let was_pending = inner.pending_runs.remove(&run_id).is_some();
        if inner.by_name.get(name).is_some_and(|c| c.run_id == run_id) {
            inner.by_name.remove(name);
        }
        // Keep up to `FINISHING_RETAIN_CAP` recently completed entries so a racing `on_kill_wait`
        // subscribing right after completion still observes `Left` instead of missing the entry.
        while inner.finishing.len() >= FINISHING_RETAIN_CAP {
            let Some(pos) = inner
                .finishing_order
                .iter()
                .position(|id| inner.finishing.get(id).is_none_or(|c| c.is_kill_report_done()))
            else {
                break;
            };
            if let Some(old_id) = inner.finishing_order.remove(pos)
                && let Some(old_ctrl) = inner.finishing.remove(&old_id)
                && inner.finishing_by_name.get(&old_ctrl.name) == Some(&old_id)
            {
                inner.finishing_by_name.remove(&old_ctrl.name);
            }
        }
        inner.finishing.insert(run_id, ctrl);
        inner.finishing_by_name.insert(name.to_owned(), run_id);
        inner.finishing_order.push_back(run_id);
        was_pending
    }

    fn finishing_run_id(&self, name: &str) -> Option<u64> {
        let inner = self.0.lock();
        let run_id = *inner.finishing_by_name.get(name)?;
        inner.finishing.contains_key(&run_id).then_some(run_id)
    }

    fn subscribe_kill_report(
        &self,
        run_id: u64,
    ) -> Option<Result<EndSessionReport, async_channel::Receiver<EndSessionReport>>> {
        let ctrl = self.0.lock().finishing.get(&run_id).cloned()?;
        Some(ctrl.subscribe_kill_report())
    }

    fn prune_finished(&self, run_id: u64) {
        let mut inner = self.0.lock();
        if let Some(ctrl) = inner.finishing.get(&run_id)
            && ctrl.is_kill_report_done()
        {
            let name = ctrl.name.clone();
            inner.finishing.remove(&run_id);
            inner.finishing_order.retain(|id| *id != run_id);
            if inner.finishing_by_name.get(&name) == Some(&run_id) {
                inner.finishing_by_name.remove(&name);
            }
        }
    }
}

struct ControlState {
    desired_size: PtySize,
    controller: Option<Weak<Async<File>>>,
    chunks: VecDeque<Vec<u8>>,
    /// Total unwritten bytes across `chunks` plus any slice currently held by `write_loop`.
    queued_bytes: usize,
    limit_bytes: usize,
    closed: bool,
    session_armed: bool,
    kill_report: Option<EndSessionReport>,
    kill_waiters: Vec<async_channel::Sender<EndSessionReport>>,
}

struct PtyControl {
    run_id: u64,
    name: String,
    spec: PtySpec,
    state: Mutex<ControlState>,
    wake_tx: async_channel::Sender<()>,
}

impl PtyControl {
    fn new(run_id: u64, name: String, spec: PtySpec, limit_bytes: usize) -> (Arc<Self>, async_channel::Receiver<()>) {
        let (wake_tx, wake_rx) = async_channel::bounded(1);
        let desired_size = spec.size;
        let ctrl = Arc::new(Self {
            run_id,
            name,
            spec,
            state: Mutex::new(ControlState {
                desired_size,
                controller: None,
                chunks: VecDeque::new(),
                queued_bytes: 0,
                limit_bytes,
                closed: false,
                session_armed: false,
                kill_report: None,
                kill_waiters: Vec::new(),
            }),
            wake_tx,
        });
        (ctrl, wake_rx)
    }

    fn mark_session_armed(&self) {
        self.state.lock().session_armed = true;
    }

    fn is_kill_report_done(&self) -> bool {
        self.state.lock().kill_report.is_some()
    }

    fn subscribe_kill_report(&self) -> Result<EndSessionReport, async_channel::Receiver<EndSessionReport>> {
        let mut st = self.state.lock();
        if let Some(report) = st.kill_report.clone() {
            return Ok(report);
        }
        let (tx, rx) = async_channel::bounded(1);
        st.kill_waiters.push(tx);
        Err(rx)
    }

    fn finish_kill_report(&self, report: EndSessionReport) {
        let waiters = {
            let mut st = self.state.lock();
            if st.kill_report.is_some() {
                return;
            }
            st.kill_report = Some(report.clone());
            std::mem::take(&mut st.kill_waiters)
        };
        for tx in waiters {
            let _ = tx.try_send(report.clone());
        }
    }

    fn finish_kill_if_unarmed(&self) {
        let waiters = {
            let mut st = self.state.lock();
            if st.session_armed || st.kill_report.is_some() {
                return;
            }
            st.kill_report = Some(EndSessionReport::default());
            std::mem::take(&mut st.kill_waiters)
        };
        for tx in waiters {
            let _ = tx.try_send(EndSessionReport::default());
        }
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    fn desired_size(&self) -> PtySize {
        self.state.lock().desired_size
    }

    /// Attach a weak reference to the opened PTY controller and return the latest desired size
    /// (so any `Resize` that arrived between `openpty` and attach is applied immediately).
    fn attach_controller(&self, weak: Weak<Async<File>>) -> PtySize {
        let mut st = self.state.lock();
        if !st.closed {
            st.controller = Some(weak);
        }
        st.desired_size
    }

    fn close(&self) {
        let mut st = self.state.lock();
        st.closed = true;
        st.controller = None;
        st.chunks.clear();
        st.queued_bytes = 0;
        drop(st);
        self.wake_tx.close();
    }

    fn push_write(&self, bytes: Vec<u8>) -> Result<(), WriteError> {
        let mut st = self.state.lock();
        if st.closed {
            return Err(WriteError::Closed {
                name: self.name.clone(),
            });
        }
        if bytes.is_empty() {
            return Ok(());
        }
        let attempted = bytes.len();
        let new_total = st.queued_bytes.saturating_add(attempted);
        if new_total > st.limit_bytes {
            return Err(WriteError::Full {
                name: self.name.clone(),
                queued: st.queued_bytes,
                attempted,
                limit: st.limit_bytes,
            });
        }
        st.queued_bytes = new_total;
        st.chunks.push_back(bytes);
        drop(st);
        let _ = self.wake_tx.try_send(());
        Ok(())
    }

    /// Pop the next queued chunk without decrementing `queued_bytes` yet (`written_bytes`
    /// decrements only once bytes are actually written to the kernel fd).
    fn pop_chunk(&self) -> Option<Vec<u8>> {
        let mut st = self.state.lock();
        if st.closed { None } else { st.chunks.pop_front() }
    }

    fn record_written(&self, n: usize) {
        let mut st = self.state.lock();
        st.queued_bytes = st.queued_bytes.saturating_sub(n);
    }

    fn resize(&self, size: PtySize) -> Result<(), String> {
        let weak_controller = {
            let mut st = self.state.lock();
            if st.closed {
                return Err(format!("pty {} is closing; cannot resize", self.name));
            }
            st.desired_size = size;
            st.controller.clone()
        };
        if let Some(weak) = weak_controller
            && let Some(controller) = weak.upgrade()
        {
            apply_winsize(&controller, size).map_err(|e| {
                format!(
                    "pty {}: failed to apply resize {}x{}: {e}",
                    self.name, size.rows, size.cols
                )
            })?;
        }
        Ok(())
    }
}

// Task

/// Drop guard that owns the spawned session leader `Child` until it exits naturally and
/// `PtyOutput::Exited` has been delivered. If dropped while armed (via `Kill`, member removal,
/// plugin removal, or consumer disappearance), ends the entire session and reaps the child off
/// the reactor so `Drop` never blocks and leaves neither zombie nor orphan.
struct PtySessionGuard {
    child: Option<std::process::Child>,
    sid: u32,
    leader_start_time: Option<u64>,
    grace: Duration,
    armed: bool,
    /// It counts as not started: its session is ended even if it has exited.
    refused: bool,
    owed: Option<Owed>,
    ctrl: Arc<PtyControl>,
}

/// What a register is still to be told of a child it knows.
struct Owed(Arc<dyn Register>, Begun);

impl Owed {
    fn ended(self, left: &[u32]) {
        self.0.ended(&self.1, left);
    }
}

impl PtySessionGuard {
    fn new(child: std::process::Child, grace: Duration, ctrl: Arc<PtyControl>) -> Self {
        let sid = child.id();
        let leader_start_time = read_process_identity(sid).and_then(|id| id.start_time_ticks);
        ctrl.mark_session_armed();
        Self {
            child: Some(child),
            sid,
            leader_start_time,
            grace,
            armed: true,
            refused: false,
            owed: None,
            ctrl,
        }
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
}

impl Drop for PtySessionGuard {
    fn drop(&mut self) {
        if !self.armed {
            self.ctrl.finish_kill_report(EndSessionReport::default());
            if let Some(mut child) = self.child.take() {
                blocking::unblock(move || {
                    let _ = child.wait();
                })
                .detach();
            }
            return;
        }
        let sid = self.sid;
        let leader_start_time = self.leader_start_time;
        let grace = self.grace;
        let (mut child, refused) = (self.child.take(), self.refused);
        let (ctrl, owed) = (self.ctrl.clone(), self.owed.take());
        blocking::unblock(move || {
            // Its exit was seen already, or is now, before the first signal: it ended by itself (see `Register::ended`).
            let exited = !refused && child.as_mut().is_none_or(|c| matches!(c.try_wait(), Ok(Some(_))));
            let report = if exited {
                EndSessionReport::default()
            } else {
                end_session(sid, leader_start_time, grace)
            };
            if let Some(mut c) = child.filter(|_| !exited) {
                if report.still_alive.contains(&sid) {
                    let _ = c.try_wait();
                } else {
                    let _ = c.wait();
                }
            }
            if let Some(owed) = owed {
                owed.ended(&report.still_alive);
            }
            ctrl.finish_kill_report(report);
        })
        .detach();
    }
}

/// Ensures `ctrl.close()` and `finish_kill_if_unarmed()` run whenever `supervise` exits or is
/// dropped — including if the task is cancelled before its first poll.
struct RunDropGuard(Arc<PtyControl>);
impl Drop for RunDropGuard {
    fn drop(&mut self) {
        self.0.close();
        self.0.finish_kill_if_unarmed();
    }
}

/// Supervise one PTY run: open the PTY, spawn the child in its own session, pump input and
/// output concurrently, enforce the post-exit drain rule, deliver `Exited`, and notify the
/// registry.
async fn supervise(
    run_guard: RunDropGuard,
    wake_rx: async_channel::Receiver<()>,
    deliver: To<PtyEvent>,
    ended: To<Ended>,
    cfg: TaskConfig,
) {
    let ctrl = run_guard.0.clone();
    let _close_guard = run_guard;
    if ctrl.is_closed() {
        return;
    }

    let name = ctrl.name.clone();
    let run_id = ctrl.run_id;
    let mut seq = 0u64;

    let initial_size = ctrl.desired_size();
    let spawned = match spawn_pty_child(&ctrl.spec, initial_size) {
        Ok(s) => s,
        Err(e) => {
            let prog = ctrl.spec.argv.first().map_or("", String::as_str);
            let why = format!("could not start {prog:?}: {e}");
            seq = seq.saturating_add(1);
            if deliver
                .send_async(PtyEvent {
                    name: name.clone(),
                    seq,
                    what: PtyOutput::SpawnFailed(why),
                })
                .await
                .is_ok()
            {
                let _ = ended
                    .send_async(Ended {
                        name,
                        run_id,
                        exit: None,
                    })
                    .await;
            }
            return;
        }
    };

    // Guard is armed before any `.await` so cancellation at any point kills the whole session
    // and reaps the child. Declared before `controller` so `controller` drops first on exit.
    let mut session_guard = PtySessionGuard::new(spawned.child, cfg.kill_grace, ctrl.clone());
    let pid = session_guard.sid;
    let exit_waiter = ChildExitWaiter::new(pid);

    if ctrl.is_closed() {
        return;
    }

    let controller = match Async::new(spawned.controller_file) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            let why = format!("could not register pty controller fd: {e}");
            seq = seq.saturating_add(1);
            let _ = deliver
                .send_async(PtyEvent {
                    name: name.clone(),
                    seq,
                    what: PtyOutput::SpawnFailed(why),
                })
                .await;
            let _ = ended
                .send_async(Ended {
                    name,
                    run_id,
                    exit: None,
                })
                .await;
            return;
        }
    };

    let latest_size = ctrl.attach_controller(Arc::downgrade(&controller));
    if latest_size != initial_size {
        let _ = apply_winsize(&controller, latest_size);
    }

    if let Some(register) = &cfg.register {
        let begun = Begun {
            name: name.clone(),
            pid,
            start: session_guard.leader_start_time,
        };
        // From here on its end is owed, whatever becomes of this task.
        session_guard.owed = Some(Owed(register.clone(), begun.clone()));
        let limit = async {
            async_io::Timer::after(REGISTER_LIMIT).await;
            Err(format!("no answer within {} s", REGISTER_LIMIT.as_secs()))
        };
        if let Err(why) = or(register.begun(&begun), limit).await {
            // First its end and then the news, or whoever waits for nothing to be left would be told too soon.
            // All of its session, also if it has exited: nobody will hear that it was ever there.
            session_guard.refused = true;
            drop(session_guard);
            if let Err(done) = ctrl.subscribe_kill_report() {
                let _ = done.recv().await;
            }
            seq = seq.saturating_add(1);
            let _ = deliver
                .send_async(PtyEvent {
                    name: name.clone(),
                    seq,
                    what: PtyOutput::SpawnFailed(why),
                })
                .await;
            let _ = ended
                .send_async(Ended {
                    name,
                    run_id,
                    exit: None,
                })
                .await;
            return;
        }
    }

    seq = seq.saturating_add(1);
    if deliver
        .send_async(PtyEvent {
            name: name.clone(),
            seq,
            what: PtyOutput::Started { pid },
        })
        .await
        .is_err()
    {
        return;
    }

    let reader_controller = controller.clone();
    let writer_controller = controller.clone();
    let writer_ctrl = ctrl.clone();

    let reader_and_exit = async {
        let mut buf = vec![0u8; MAX_OUTPUT_CHUNK];
        let mut known_exit: Option<Exit> = None;
        let mut pacer = OutputPacer::new(cfg.paced_output);

        // Phase 1: child is running. Read chunks (polled first so buffered bytes always drain
        // before observing exit) while concurrently watching for leader exit.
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
                        return;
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

        // Phase 2: either the controller reached EOF before leader exit, or the leader exited
        // while bytes (or an open slave fd held by a background job) may remain.
        let exit = match known_exit {
            None => wait_child_exit(&mut session_guard, &exit_waiter).await,
            Some(exit) => {
                let mut drained_after_exit = 0usize;
                while drained_after_exit < cfg.max_post_exit_drain_bytes {
                    let step = or(
                        async { Some(read_pty_once(&reader_controller, &mut buf).await) },
                        async {
                            // Real OS timer so post-exit drain also finishes cleanly on the
                            // stepped runtime when real background jobs hold the slave open.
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
                            // Delivery waits outside the idle timer so a slow owner never
                            // truncates pre-exit bytes.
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
                                return;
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

        ctrl.close();
        session_guard.disarm();
        seq = seq.saturating_add(1);
        if deliver
            .send_async(PtyEvent {
                name: name.clone(),
                seq,
                what: PtyOutput::Exited(exit),
            })
            .await
            .is_ok()
        {
            let _ = ended
                .send_async(Ended {
                    name: name.clone(),
                    run_id,
                    exit: Some(exit),
                })
                .await;
        }
    };

    let writer = async {
        write_loop(&writer_controller, &writer_ctrl, &wake_rx).await;
        // Stay pending until `reader_and_exit` completes so a write error never aborts output
        // draining or `Exited` delivery.
        std::future::pending::<()>().await;
    };

    or(reader_and_exit, writer).await;
}

enum ReadOrExit {
    Read(io::Result<usize>),
    Exited(Exit),
}

async fn read_pty_once(controller: &Async<File>, buf: &mut [u8]) -> io::Result<usize> {
    controller.read_with(|mut f| f.read(buf)).await
}

async fn write_loop(controller: &Async<File>, ctrl: &PtyControl, wake_rx: &async_channel::Receiver<()>) {
    loop {
        let Some(chunk) = ctrl.pop_chunk() else {
            if wake_rx.recv().await.is_err() {
                return;
            }
            continue;
        };
        let mut offset = 0usize;
        while offset < chunk.len() {
            let slice = chunk.get(offset..).unwrap_or(&[]);
            match controller.write_with(|mut f| f.write(slice)).await {
                Ok(0) => {
                    ctrl.record_written(chunk.len().saturating_sub(offset));
                    return;
                }
                Ok(n) => {
                    offset = offset.saturating_add(n);
                    ctrl.record_written(n);
                }
                Err(_) => {
                    ctrl.record_written(chunk.len().saturating_sub(offset));
                    return;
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
                    // Guard against spurious readiness without busy-spinning.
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
    // On Linux, `rustix_openpty::openpty` opens both controller and user with atomic O_CLOEXEC
    // (`openpt(O_RDWR | O_NOCTTY | O_CLOEXEC)` + `ioctl_tiocgptpeer`). On macOS, `libc::openpty`
    // lacks an atomic flag so `rustix_openpty` sets `FD_CLOEXEC` immediately after opening.
    let pty = rustix_openpty::openpty(None, Some(&ws)).map_err(io::Error::from)?;

    // `OwnedFd::try_clone()` uses `fcntl(F_DUPFD_CLOEXEC, 0)`, keeping CLOEXEC atomic.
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
    // Explicitly drop `cmd` immediately so all three parent copies of the slave fd close now.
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
