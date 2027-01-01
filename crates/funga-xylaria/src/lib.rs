//! Supervised child processes and pseudo-terminals as Stroma native plugins (Unix only; compiles
//! as an empty crate on non-Unix targets).
//!
//! - [`Processes`]: line-oriented supervised child processes (`stdout`/`stderr`). Ending one ends
//!   everything it started ([`session::end_tree`]).
//! - [`ptys::Ptys`]: byte-oriented supervised child sessions on a pseudo-terminal, with bounded
//!   input, resize (`SIGWINCH`), and session-wide termination ([`session::end_session`]).
//! - [`Companion`]: what a child is given that nobody else may read. A [`Spec`] is a part of a state, so everybody can see it; a secret does not go there. The companion makes it
//!   right before the child starts (a file, an argument that names it), and it is dropped with the child, before anybody hears of its end.
//! - [`Trees`]: what [`Processes`] is built on, for a crate that reads its children's output itself.
//!
//! A child whose supervisor is dropped, also because the runtime ends, is ended on threads of its own, since that takes
//! up to the grace time. `funga_stroma::Runtime::end_watch` does not wait for those threads. A program that must leave no child
//! behind asks first (for processes [`StopAll`], for a pseudo-terminal [`ptys::KillWait`]), then drops the runtime.

#![cfg(unix)]
#![deny(unsafe_code)]

pub mod ptys;
mod runs;
pub mod session;
pub mod trees;

pub use session::{
    DEFAULT_KILL_GRACE, DEFAULT_TREE_GRACE, EndSessionReport, ProcessIdentity, end_session, end_session_async,
    end_tree, read_process_identity,
};
pub use trees::{Tree, Trees};

use crate::runs::{EndKind, confirm, fit_text_event, fit_utf8_prefix, receiver_per_message_limit, remember_early_kill};
use async_channel::{Receiver, Sender};
use async_process::{ChildStdin, Stdio};
use funga_stroma::{
    CallError, Codec, Config, Face, FamilyRead, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Read,
    Reply, Setup, SetupError, State, To, ToFamily,
};
use futures_lite::future::or;
use futures_lite::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use futures_lite::{FutureExt, Stream, StreamExt, stream};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::sync::Arc;
use std::time::Duration;

// Kinds

/// What to run.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct Spec {
    /// The program and its arguments; the program is found on `PATH` if it has no `/`.
    pub argv: Vec<String>,
    /// The working directory; the runtime's own when `None`.
    pub cwd: Option<String>,
    /// Variables set for the child, on top of what it inherits.
    pub env: Vec<(String, String)>,
    /// Inherited variables the child must not see.
    pub env_remove: Vec<String>,
    /// The longest line delivered, in bytes; a longer one is reported as
    /// [`Output::LineTooLong`] and skipped up to its newline.
    pub max_line: usize,
    /// Its standard input stays open for [`Input`]. Else there is nothing to read from the start.
    pub input: bool,
    /// For whom it runs, if the [`Companion`] is to go with it.
    pub companion: Option<String>,
}

/// Goes with a child: what is made for it alone, right before it starts, and is gone when it is. For what must not be in a [`Spec`], which everybody can read:
/// a file with a secret, say.
pub trait Companion: Send + Sync {
    /// For the child `name`, which runs for `whom` ([`Spec::companion`]). `None`: it goes without.
    fn come(&self, name: String, whom: String) -> Coming;
}

pub type Coming = std::pin::Pin<Box<dyn Future<Output = Option<Escort>> + Send>>;

pub struct Escort {
    /// Behind those of the [`Spec`].
    pub arguments: Vec<String>,
    /// On top of those of the [`Spec`].
    pub env: Vec<(String, String)>,
    /// Dropped as soon as the child has ended, or is to end, or could not be started.
    pub kept: Box<dyn Send>,
}

/// Default bound on a child's stdout or stderr line (64 MiB).
pub const MAX_LINE: usize = 64 * 1024 * 1024;
/// How many bytes of an over-long line are reported in [`Output::LineTooLong::head`].
pub const LINE_HEAD: usize = 64;

impl Default for Spec {
    fn default() -> Self {
        Spec {
            argv: Vec::new(),
            cwd: None,
            env: Vec::new(),
            env_remove: Vec::new(),
            max_line: MAX_LINE,
            input: false,
            companion: None,
        }
    }
}

/// A running child: a member of the `children` family (key: its name).
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "process/Child@4", key = String)]
pub struct Child {
    pub spec: Spec,
}

/// Run a child under `name`. Refused if a child of that name is running or `argv` is empty.
/// A program that cannot be started is not refused here: it is reported as
/// [`Output::SpawnFailed`], as everything else that happens to the child is.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Spawn@4", key = (), reply = Result<(), String>)]
pub struct Spawn {
    pub name: String,
    pub spec: Spec,
}

/// Kill the child `name`, with everything it started, and forget it. Replies whether there was
/// one; the processes get [`DEFAULT_TREE_GRACE`] to end by themselves, after the reply. If there
/// was none, the name is marked, and a `Spawn` of it that arrives later is refused: the child
/// never runs. Nothing more is delivered for a killed child, except what was already on its way.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Kill@1", key = (), reply = bool)]
pub struct Kill {
    pub name: String,
}

/// A line for the standard input of the child `name`, which was spawned with [`Spec::input`]; `None`: that was all, and the
/// child sees the end of its input behind the lines before. Lines arrive in the order of their messages, also those sent
/// right behind the `Spawn`. Refused if nobody can read it: no such child, its input is closed, or it has not read the last
/// [`INPUT_LINES`] ones. An accepted line can still be lost, with a child that ends.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Input@2", key = (), reply = Result<(), String>)]
pub struct Input {
    pub name: String,
    pub line: Option<Line>,
}

/// One line, in the pieces it is written in, one behind the other.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct Line(pub Vec<Piece>);

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Piece {
    Text(String),
    File(Base64File),
}

/// A file's bytes in base64 between two texts. It is read when it is written to the child and not before, so a large one is in
/// no message and no state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct Base64File {
    pub path: String,
    pub before: String,
    pub after: String,
    /// It has to begin with one of these, if there are any.
    pub begins: Vec<Vec<u8>>,
    pub max_bytes: u64,
    /// What is written in place of all three where it does not, is larger, or cannot be read.
    pub otherwise: String,
}

impl From<String> for Line {
    fn from(text: String) -> Self {
        Self(vec![Piece::Text(text)])
    }
}

impl From<&str> for Line {
    fn from(text: &str) -> Self {
        text.to_owned().into()
    }
}

impl Base64File {
    fn written(&self) -> String {
        use base64::Engine;
        use std::io::Read;
        let read = || {
            let file = std::fs::File::open(&self.path)
                .ok()
                .filter(|f| f.metadata().is_ok_and(|m| m.is_file() && m.len() <= self.max_bytes))?;
            let mut bytes = Vec::new();
            file.take(self.max_bytes.saturating_add(1))
                .read_to_end(&mut bytes)
                .ok()?;
            let is_it = bytes.len() as u64 <= self.max_bytes
                && (self.begins.is_empty() || self.begins.iter().any(|b| bytes.starts_with(b)));
            is_it.then_some(bytes)
        };
        let Some(bytes) = read() else {
            return self.otherwise.clone();
        };
        let mut out = self.before.clone();
        base64::engine::general_purpose::STANDARD.encode_string(bytes, &mut out);
        out.push_str(&self.after);
        out
    }
}

/// Lines that wait for a child to read them, at most.
pub const INPUT_LINES: usize = 64;

/// Kill every child, refuse any later `Spawn`, and reply once all of them and what they started are
/// gone, or after `within_ms`; the reply is how many children were still being ended. For a host
/// about to exit: a kill nobody waits for ends with the process that was doing it.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/StopAll@1", key = (), reply = u64)]
pub struct StopAll {
    pub within_ms: u64,
}

/// The registry's part of [`StopAll`].
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/ForgetAll@1", key = (), reply = ())]
struct ForgetAll;

/// Something a child did. `seq` counts a child's events from 1, so a consumer can tell a gap.
///
/// If a stdout or stderr line exceeds [`Spec::max_line`] or the receiver's `ProcessEvent` queue
/// byte limit, the child keeps running and [`Output::LineTooLong`] is delivered in its place,
/// with `head` shortened to fit the receiver's encoded byte budget (at most [`LINE_HEAD`] UTF-8
/// bytes). A receiver whose byte budget cannot hold control events (`Started`, `Exited`,
/// `SpawnFailed`, or an empty `LineTooLong`) is refused at setup or at [`Spawn`]. If the receiver
/// goes away mid-run (`Gone` / `Stopped` / `Refused`), the child (and everything it started) is
/// ended and removed from the registry once cleanup finishes.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Event@3", key = (), reply = ())]
pub struct ProcessEvent {
    pub name: String,
    pub seq: u64,
    pub what: Output,
}

/// Which limit a line exceeded when reported as [`Output::LineTooLong`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum LineLimit {
    /// The line exceeded [`Spec::max_line`].
    Spec,
    /// The encoded [`ProcessEvent`] exceeded the receiver's per-message byte budget.
    ReceiverQueue,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Output {
    Started {
        pid: u32,
    },
    /// One line of stdout, without its line ending (bytes that are not UTF-8 are replaced).
    Stdout(String),
    Stderr(String),
    /// A line longer than [`Spec::max_line`] or larger than the receiver's [`ProcessEvent`] queue
    /// byte budget: its first UTF-8 bytes (at most [`LINE_HEAD`], shortened further if needed to
    /// fit the receiver's encoded byte limit), whether it was on stderr, the limit it crossed, and
    /// which limit that was ([`LineLimit`]). The rest of the line was skipped; the child goes on
    /// and the lines after it follow.
    LineTooLong {
        stderr: bool,
        head: String,
        limit: usize,
        why: LineLimit,
    },
    Exited(Exit),
    /// The program could not be started; nothing else follows.
    SpawnFailed(String),
}

/// How a child ended: its exit code, or the signal that killed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub struct Exit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

impl Exit {
    pub fn success(&self) -> bool {
        self.code == Some(0)
    }
}

/// What the plugin has done since it started.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "process/Facts@3", key = ())]
pub struct ProcessFacts {
    pub spawned: u64,
    pub running: u64,
    /// Exited with code 0.
    pub exited_ok: u64,
    /// Exited with another code, or killed by a signal not sent by [`Kill`] (a crash).
    pub exited_failed: u64,
    pub spawn_failed: u64,
    pub killed: u64,
    /// Names killed before their `Spawn` arrived, newest last (at most [`KILLED_EARLY_KEPT`]): a
    /// `Kill` may overtake the `Spawn` it cancels, and such a child must never run.
    pub killed_before_start: Vec<String>,
    /// [`StopAll`] was asked: nothing is started any more.
    pub stopped: bool,
}

/// How many names killed before their start are remembered.
pub const KILLED_EARLY_KEPT: usize = 64;

// Internal per-run types

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
struct ActiveProc {
    run_id: u64,
    takes_input: bool,
}

/// Private companion state of the `Processes` registry group (rolled back and preserved alongside
/// [`ProcessFacts`]).
#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "process/Book@1", key = ())]
struct ProcBook {
    next_run_id: u64,
    active: BTreeMap<String, ActiveProc>,
}

impl Default for ProcBook {
    fn default() -> Self {
        Self {
            next_run_id: 1,
            active: BTreeMap::new(),
        }
    }
}

/// One spawned child run, keyed by monotonic `run_id` so rapid `Kill` + `Spawn` of the same
/// name always gets a fresh child scope in `for_each_serving`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "process/Run@1", key = u64)]
struct ProcRun {
    name: String,
    spec: Spec,
}

/// Per-run stdin message handed on from [`on_input`] to the child scope's feed actor.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Feed@1", key = u64, reply = Result<(), String>)]
struct Feed {
    line: Option<Line>,
}

/// Notification from `supervise` to the registry once a child has ended and delivered its final
/// event. The task waits for the registry to commit the completion.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Ended@2", key = (), reply = ())]
struct Ended {
    name: String,
    run_id: u64,
    kind: EndKind,
}

/// Minimum encoded byte budget required for all control `ProcessEvent`s (`Started`, `Exited`,
/// empty `SpawnFailed`, and empty `LineTooLong`) for a child named `name`.
fn min_control_event_bytes(name: &str, reported_limit: usize) -> usize {
    let candidates = [
        Output::Started { pid: u32::MAX },
        Output::Exited(Exit {
            code: Some(i32::MIN),
            signal: Some(i32::MIN),
        }),
        Output::SpawnFailed(String::new()),
        Output::LineTooLong {
            stderr: true,
            head: String::new(),
            limit: reported_limit,
            why: LineLimit::ReceiverQueue,
        },
    ];
    candidates
        .into_iter()
        .filter_map(|what| {
            ProcessEvent {
                name: name.to_owned(),
                seq: u64::MAX,
                what,
            }
            .encoded_len()
        })
        .max()
        .unwrap_or(0)
}

// Plugin

/// Whether a child gets the variable of this name from our own environment.
pub type Inherits = fn(&OsStr) -> bool;

/// The child processes. `deliver` is where their output goes: the owner declares a
/// [`ProcessEvent`] message slot, serves it, and hands it in here.
pub struct Processes {
    pub deliver: To<ProcessEvent>,
    pub companion: Option<Arc<dyn Companion>>,
    /// Which variables of this process's own environment a child may inherit, by their names, whatever its [`Spec`] says. What it is to know all the same stands in [`Spec::env`].
    pub inherits: Inherits,
}

#[derive(Clone, Copy, Face)]
pub struct ProcessesFace {
    pub children: FamilyRead<Child>,
    pub spawn: To<Spawn>,
    pub input: To<Input>,
    pub kill: To<Kill>,
    pub stop_all: To<StopAll>,
    pub facts: Read<ProcessFacts>,
}

impl Plugin for Processes {
    type Face = ProcessesFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<ProcessesFace, SetupError> {
        let deliver_limit = receiver_per_message_limit(self.deliver);
        if let Some(limit) = deliver_limit {
            let min = min_control_event_bytes("", limit);
            if limit < min {
                return Err(SetupError::new(
                    "processes",
                    format!(
                        "ProcessEvent receiver queue byte limit ({limit}) is smaller than control events ({min} bytes)"
                    ),
                    "raise the byte limit of the ProcessEvent receiver queue",
                ));
            }
        }

        let facts = s.state_with((), ProcessFacts::default());
        let book = s.private_state_with((), ProcBook::default());
        let children = s.family_slot::<Child>(key.child("children"));
        let runs = s.family_slot::<ProcRun>(key.child("runs"));
        let feed_scope = Key::from(format!("proc-feed-{}", facts.slot_id()));
        let feeds = s.to_family_in::<Feed>(feed_scope.clone());
        let spawn = s.message::<Spawn>(());
        let input = s.message::<Input>(());
        let kill = s.message::<Kill>(());
        let stop_all = s.message::<StopAll>(());
        let forget_all = s.private_message::<ForgetAll>(());
        let ended = s.private_message::<Ended>(());

        s.group((facts, book))
            .on_with(spawn, on_spawn, (children, runs, deliver_limit))
            .on_with(input, on_input, feeds)
            .on_with(kill, on_kill, (children, runs))
            .on_with(forget_all, on_forget_all, (children, runs))
            .on_with(ended, on_ended, (children, runs));

        let trees = Trees::default();
        s.actor(on_stop_all, (stop_all, forget_all, trees.clone()));

        let (deliver, companion, inherits) = (self.deliver, self.companion, self.inherits);
        s.for_each_serving(runs.read_only(), &[&feeds], move |run_id, member, sub| {
            let Some(ProcRun { name, spec }) = member.get().ok().flatten() else {
                return Ok(());
            };
            let stdin_rx = if spec.input {
                let (tx, rx) = async_channel::bounded::<Line>(INPUT_LINES);
                let feed = sub.message_in::<Feed>(&feed_scope, run_id);
                sub.actor(on_feed, (feed, name.clone(), tx));
                Some(rx)
            } else {
                None
            };

            let task = format!("process:{name}:{run_id}");
            sub.native_tasks()
                .spawn(
                    &task,
                    supervise(
                        name,
                        run_id,
                        spec,
                        deliver,
                        ended,
                        trees.clone(),
                        stdin_rx,
                        (companion.clone(), inherits),
                    ),
                )
                .map_err(|e| SetupError::new(&task, format!("{e:?}"), "give the runtime native workers"))
        });

        Ok(ProcessesFace {
            children: children.read_only(),
            spawn,
            input,
            kill,
            stop_all,
            facts: facts.read_only(),
        })
    }
}

// Registry handlers

fn on_spawn(
    m: In<Spawn>,
    f: &mut ProcessFacts,
    book: &mut ProcBook,
    children: FamilySlot<Child>,
    runs: FamilySlot<ProcRun>,
    deliver_limit: Config<Option<usize>>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let Spawn { name, spec } = m.into_inner();
    if spec.argv.is_empty() {
        return Ok(Reply(Err(format!(
            "process {name}: argv is empty; name the program to run"
        ))));
    }
    if f.stopped {
        return Ok(Reply(Err(format!(
            "process {name}: this host is stopping; it was not run"
        ))));
    }
    if let Some(i) = f.killed_before_start.iter().position(|n| *n == name) {
        f.killed_before_start.remove(i);
        return Ok(Reply(Err(format!(
            "process {name} was killed before it started; it was not run"
        ))));
    }
    if book.active.contains_key(&name) {
        return Ok(Reply(Err(format!(
            "process {name} is already running; kill it first or choose another name"
        ))));
    }
    if let Some(limit) = *deliver_limit {
        let reported_limit = spec.max_line.min(limit);
        let min = min_control_event_bytes(&name, reported_limit);
        if limit < min {
            return Ok(Reply(Err(format!(
                "process {name}: receiver ProcessEvent byte limit ({limit}) is too small for control events ({min} bytes); raise the queue byte limit or shorten the name"
            ))));
        }
    }

    let run_id = book.next_run_id;
    let Some(next_id) = run_id.checked_add(1) else {
        return Ok(Reply(Err("run IDs exhausted; restart the plugin".into())));
    };
    let takes_input = spec.input;
    children.put(name.clone(), Child { spec: spec.clone() })?;
    runs.put(
        run_id,
        ProcRun {
            name: name.clone(),
            spec,
        },
    )?;
    f.spawned = f.spawned.saturating_add(1);
    f.running = f.running.saturating_add(1);
    book.next_run_id = next_id;
    book.active.insert(name, ActiveProc { run_id, takes_input });
    Ok(Reply(Ok(())))
}

fn on_input(
    m: In<Input>,
    f: &ProcessFacts,
    book: &ProcBook,
    feeds: ToFamily<Feed>,
) -> Result<HandedOn<Result<(), String>>, HandlerErr> {
    let (Input { name, line }, asker) = m.into_parts();
    if f.stopped {
        return Ok(HandedOn::answer(Err(format!(
            "process {name}: this host is stopping; nobody reads its input"
        ))));
    }
    let Some(&ActiveProc {
        run_id,
        takes_input: true,
    }) = book.active.get(&name)
    else {
        return Ok(HandedOn::answer(Err(format!("process {name}: nobody reads its input"))));
    };
    let closed = name.clone();
    feeds.hand_on(
        run_id,
        Feed { line },
        asker.if_gone(move || Err(format!("process {closed}: nobody reads its input"))),
    )
}

/// Only this per-run actor sends lines on its child's channel, so room checked here still holds at commit.
fn on_feed(
    m: In<Feed>,
    name: Config<String>,
    tx: Config<Sender<Line>>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let line = m.into_inner().line;
    if tx.is_closed() {
        return Ok(Reply(Err(format!("process {}: nobody reads its input", *name))));
    }
    let Some(line) = line else {
        let tx = tx.clone();
        funga_stroma::at_commit(move || {
            tx.close();
        })?;
        return Ok(Reply(Ok(())));
    };
    if tx.is_full() {
        return Ok(Reply(Err(format!(
            "process {}: it has not read the last {INPUT_LINES} lines of its input",
            *name
        ))));
    }
    let tx = tx.clone();
    funga_stroma::at_commit(move || {
        // may be lost: only this actor sends, so the child closed stdin after the room check.
        let _ = tx.try_send(line);
    })?;
    Ok(Reply(Ok(())))
}

fn on_kill(
    m: In<Kill>,
    f: &mut ProcessFacts,
    book: &mut ProcBook,
    children: FamilySlot<Child>,
    runs: FamilySlot<ProcRun>,
) -> Result<Reply<bool>, CallError> {
    let name = m.into_inner().name;
    let Some(entry) = book.active.remove(&name) else {
        remember_early_kill(&mut f.killed_before_start, name);
        return Ok(Reply(false));
    };
    children.remove(name)?;
    runs.remove(entry.run_id)?;
    f.running = f.running.saturating_sub(1);
    f.killed = f.killed.saturating_add(1);
    Ok(Reply(true))
}

fn on_forget_all(
    _: In<ForgetAll>,
    f: &mut ProcessFacts,
    book: &mut ProcBook,
    children: FamilySlot<Child>,
    runs: FamilySlot<ProcRun>,
) -> Result<Reply<()>, CallError> {
    f.stopped = true;
    for (name, entry) in std::mem::take(&mut book.active) {
        children.remove(name)?;
        runs.remove(entry.run_id)?;
        f.running = f.running.saturating_sub(1);
        f.killed = f.killed.saturating_add(1);
    }
    Ok(Reply(()))
}

async fn on_stop_all(m: In<StopAll>, forget: To<ForgetAll>, trees: Config<Trees>) -> Result<Reply<u64>, CallError> {
    forget.ask(ForgetAll).await?;
    if trees.stop() == 0 {
        return Ok(Reply(0)); // no thread needed, and a stepped runtime can wait for none
    }
    let (trees, within) = (trees.clone(), Duration::from_millis(m.within_ms));
    Ok(Reply(blocking::unblock(move || trees.wait(within)).await))
}

fn on_ended(
    m: In<Ended>,
    f: &mut ProcessFacts,
    book: &mut ProcBook,
    children: FamilySlot<Child>,
    runs: FamilySlot<ProcRun>,
) -> Result<(), CallError> {
    let Ended { name, run_id, kind } = m.into_inner();
    if book.active.get(&name).map(|e| e.run_id) != Some(run_id) {
        return Ok(()); // killed or replaced meanwhile
    }
    book.active.remove(&name);
    children.remove(name)?;
    runs.remove(run_id)?;
    f.running = f.running.saturating_sub(1);
    let count = match kind {
        EndKind::SpawnFailed => &mut f.spawn_failed,
        EndKind::Killed => &mut f.killed,
        EndKind::Exited(e) if e.success() => &mut f.exited_ok,
        EndKind::Exited(_) => &mut f.exited_failed,
    };
    *count = count.saturating_add(1);
    Ok(())
}

// Task

fn fit_line_too_long(
    name: &str,
    seq: u64,
    stderr: bool,
    head_src: &str,
    reported_limit: usize,
    why: LineLimit,
    budget: usize,
) -> Option<ProcessEvent> {
    fit_text_event(budget, head_src, LINE_HEAD, |head| ProcessEvent {
        name: name.to_owned(),
        seq,
        what: Output::LineTooLong {
            stderr,
            head,
            limit: reported_limit,
            why,
        },
    })
}

fn fit_spawn_failed(name: &str, seq: u64, why: &str, budget: usize) -> Option<ProcessEvent> {
    fit_text_event(budget, why, why.len(), |msg| ProcessEvent {
        name: name.to_owned(),
        seq,
        what: Output::SpawnFailed(msg),
    })
}

/// Deliver one [`ProcessEvent`]. If a stdout/stderr line, `LineTooLong` preview, or `SpawnFailed`
/// message exceeds the receiver's queue byte limit, shorten the preview to the largest UTF-8
/// prefix that fits within `budget` (including `name`) and deliver at the same `seq`.
async fn deliver_output(
    deliver: To<ProcessEvent>,
    name: &str,
    seq: &mut u64,
    what: Output,
    receiver_limit: Option<usize>,
) -> Result<(), CallError> {
    *seq += 1;
    let ev = match what {
        Output::LineTooLong {
            stderr,
            head,
            limit,
            why,
        } => {
            if let Some(budget) = receiver_limit {
                if let Some(ev) = fit_line_too_long(name, *seq, stderr, &head, limit, why, budget) {
                    ev
                } else {
                    return Err(CallError::TooLarge {
                        size: ProcessEvent {
                            name: name.to_owned(),
                            seq: *seq,
                            what: Output::LineTooLong {
                                stderr,
                                head: String::new(),
                                limit,
                                why,
                            },
                        }
                        .encoded_len()
                        .unwrap_or(usize::MAX),
                        limit: budget,
                    });
                }
            } else {
                ProcessEvent {
                    name: name.to_owned(),
                    seq: *seq,
                    what: Output::LineTooLong {
                        stderr,
                        head: fit_utf8_prefix(&head, LINE_HEAD),
                        limit,
                        why,
                    },
                }
            }
        }
        other => {
            let ev = ProcessEvent {
                name: name.to_owned(),
                seq: *seq,
                what: other,
            };
            if let Some(budget) = receiver_limit
                && let Some(size) = ev.encoded_len()
                && size > budget
            {
                match &ev.what {
                    Output::Stdout(s) => {
                        fit_line_too_long(name, *seq, false, s, budget, LineLimit::ReceiverQueue, budget)
                            .ok_or(CallError::TooLarge { size, limit: budget })?
                    }
                    Output::Stderr(s) => {
                        fit_line_too_long(name, *seq, true, s, budget, LineLimit::ReceiverQueue, budget)
                            .ok_or(CallError::TooLarge { size, limit: budget })?
                    }
                    Output::SpawnFailed(why) => {
                        fit_spawn_failed(name, *seq, why, budget).ok_or(CallError::TooLarge { size, limit: budget })?
                    }
                    _ => ev,
                }
            } else {
                ev
            }
        }
    };
    deliver.send(ev).await
}

async fn pump_stdin(mut stdin: ChildStdin, stdin_rx: Receiver<Line>) {
    'open: while let Ok(Line(pieces)) = stdin_rx.recv().await {
        for piece in pieces.into_iter().chain([Piece::Text("\n".to_owned())]) {
            let text = match piece {
                Piece::Text(text) => text,
                Piece::File(file) => blocking::unblock(move || file.written()).await,
            };
            if stdin.write_all(text.as_bytes()).await.is_err() {
                break 'open;
            }
        }
        if stdin.flush().await.is_err() {
            break;
        }
    }
    stdin_rx.close();
}

/// Run one child: start it, deliver its lines in order, then its exit, then tell the registry.
/// If the consumer is gone the child is ended with what it started before telling the registry.
#[allow(clippy::too_many_arguments)]
async fn supervise(
    name: String,
    run_id: u64,
    mut spec: Spec,
    deliver: To<ProcessEvent>,
    ended: To<Ended>,
    trees: Trees,
    stdin_rx: Option<Receiver<Line>>,
    (companion, inherits): (Option<Arc<dyn Companion>>, Inherits),
) {
    let mut seq = 0;
    let receiver_limit = receiver_per_message_limit(deliver);
    let Some(mut tree) = trees.open::<Lines>(DEFAULT_TREE_GRACE) else {
        notify_ended(ended, name, run_id, EndKind::Killed).await;
        return;
    };
    let prepare = async {
        match (companion, spec.companion.take()) {
            (Some(companion), Some(whom)) => companion.come(name.clone(), whom).await,
            _ => None,
        }
    };
    let Ok(escort) = std::panic::AssertUnwindSafe(prepare).catch_unwind().await else {
        tree.over();
        spawn_failed(deliver, ended, name, run_id, "companion failed".into(), receiver_limit).await;
        return;
    };
    if let Some(escort) = &escort {
        spec.argv.extend(escort.arguments.iter().cloned());
        spec.env.extend(escort.env.iter().cloned());
    }
    let Ok(command) = std::panic::catch_unwind(|| command(&spec, inherits)) else {
        tree.over();
        drop(escort);
        spawn_failed(
            deliver,
            ended,
            name,
            run_id,
            "environment selection failed".into(),
            receiver_limit,
        )
        .await;
        return;
    };
    let pid = match tree.start(
        command,
        if stdin_rx.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        },
    ) {
        Ok(pid) => pid,
        Err(e) => {
            tree.over();
            drop(escort);
            let why = format!(
                "could not start {:?}: {e}",
                spec.argv.first().map_or("", String::as_str)
            );
            spawn_failed(deliver, ended, name, run_id, why, receiver_limit).await;
            return;
        }
    };
    let (effective_max_line, line_why) = match receiver_limit {
        Some(lim) if lim < spec.max_line => (lim, LineLimit::ReceiverQueue),
        _ => (spec.max_line, LineLimit::Spec),
    };
    let (stdin, out, err) = tree.child().map_or((None, None, None), |child| {
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    });
    let out = out.map(|o| lines(BufReader::new(o), effective_max_line, line_why, false).boxed());
    let err = err.map(|e| lines(BufReader::new(e), effective_max_line, line_why, true).boxed());
    tree.hold(merge(out, err).boxed());

    let mut exit_status = None;
    let mut failed_delivery = false;
    if let Err(err) = deliver_output(deliver, &name, &mut seq, Output::Started { pid }, receiver_limit).await {
        funga_stroma::log(&format!("process {name}: event delivery failed ({err}); ending child"));
        failed_delivery = true;
    }
    if !failed_delivery {
        let output_loop = async {
            while let Some(both) = tree.output()
                && let Some(line) = both.next().await
            {
                if let Err(err) = deliver_output(deliver, &name, &mut seq, line, receiver_limit).await {
                    funga_stroma::log(&format!("process {name}: event delivery failed ({err}); ending child"));
                    return true;
                }
            }
            // Closing stdout and stderr does not close stdin. Keep its pump
            // alive until the child exits or the owner removes this run.
            if let Some(child) = tree.child() {
                exit_status = child.status().await.ok();
            }
            false
        };
        let stdin_loop = async {
            if let (Some(stdin), Some(rx)) = (stdin, stdin_rx) {
                pump_stdin(stdin, rx).await;
            }
            std::future::pending::<bool>().await
        };
        failed_delivery = or(output_loop, stdin_loop).await;
    }

    let kind = if failed_delivery {
        let report = tree.end().await;
        if !report.still_alive.is_empty() {
            funga_stroma::log(&format!(
                "process {name}: cleanup left surviving pids {:?} after SIGKILL",
                report.still_alive
            ));
        }
        drop(escort);
        EndKind::Killed
    } else {
        tree.over();
        let exit = exit_status.map_or(
            Exit {
                code: None,
                signal: None,
            },
            exit_of,
        );
        drop(escort);
        if let Err(err) = deliver_output(deliver, &name, &mut seq, Output::Exited(exit), receiver_limit).await {
            funga_stroma::log(&format!("process {name}: Exited delivery failed ({err})"));
        }
        EndKind::Exited(exit)
    };
    notify_ended(ended, name, run_id, kind).await;
}

async fn notify_ended(ended: To<Ended>, name: String, run_id: u64, kind: EndKind) {
    if let Err(err) = confirm(ended, Ended { name, run_id, kind }).await {
        funga_stroma::log(&format!("process run {run_id}: completion failed ({err})"));
    }
}

async fn spawn_failed(
    deliver: To<ProcessEvent>,
    ended: To<Ended>,
    name: String,
    run_id: u64,
    why: String,
    limit: Option<usize>,
) {
    let mut seq = 0;
    if let Err(err) = deliver_output(deliver, &name, &mut seq, Output::SpawnFailed(why), limit).await {
        funga_stroma::log(&format!("process {name}: SpawnFailed delivery failed ({err})"));
    }
    notify_ended(ended, name, run_id, EndKind::SpawnFailed).await;
}

fn command(spec: &Spec, inherits: Inherits) -> std::process::Command {
    let mut argv = spec.argv.iter();
    let mut c = std::process::Command::new(argv.next().map_or("", String::as_str));
    c.args(argv);
    if let Some(cwd) = &spec.cwd {
        c.current_dir(cwd);
    }
    for (name, _) in std::env::vars_os().filter(|(name, _)| !inherits(name)) {
        c.env_remove(name);
    }
    for name in &spec.env_remove {
        c.env_remove(name);
    }
    c.envs(spec.env.iter().map(|(k, v)| (k, v)));
    c
}

// A character starting in the preview can occupy up to three more bytes.
// Decode before cutting the UTF-8 result to LINE_HEAD.
const PREVIEW_BYTES: usize = LINE_HEAD + 3;

fn preview(mut bytes: &[u8], newline: bool) -> String {
    // A read can end halfway through a valid character. Don't manufacture
    // a replacement character for a suffix we have not finished reading.
    if !newline
        && let Some(chunk) = bytes.utf8_chunks().last()
        && std::str::from_utf8(chunk.invalid()).is_err_and(|e| e.error_len().is_none())
    {
        bytes = bytes.strip_suffix(chunk.invalid()).unwrap_or(bytes);
    }
    fit_utf8_prefix(&String::from_utf8_lossy(bytes), LINE_HEAD)
}

/// The lines of a pipe, each without its ending (bytes that are not UTF-8 replaced). A line
/// longer than `max` is reported with its head and skipped up to its newline, never held whole.
/// A read error ends the lines, as the end of the pipe does.
fn lines<R: futures_lite::AsyncBufRead + Unpin>(
    r: R,
    max: usize,
    why: LineLimit,
    stderr: bool,
) -> impl Stream<Item = Output> {
    let text = move |line: &[u8]| {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let line = String::from_utf8_lossy(line).into_owned();
        if stderr {
            Output::Stderr(line)
        } else {
            Output::Stdout(line)
        }
    };
    stream::unfold((r, false), move |(mut r, mut skipping)| async move {
        let mut line: Vec<u8> = Vec::new();
        loop {
            let (piece, used, newline, over) = {
                let Ok(buf) = r.fill_buf().await else { return None };
                if buf.is_empty() {
                    return (!line.is_empty()).then(|| (text(&line), (r, false)));
                }
                let (end, newline) = buf
                    .iter()
                    .position(|b| *b == b'\n')
                    .map_or((buf.len(), false), |i| (i, true));
                let over = !skipping && line.len() + end > max;
                let keep = if skipping {
                    0
                } else if over {
                    PREVIEW_BYTES.saturating_sub(line.len()).min(end)
                } else {
                    end
                };
                (
                    buf.get(..keep).map(<[u8]>::to_vec).unwrap_or_default(),
                    end + usize::from(newline),
                    newline,
                    over,
                )
            };
            r.consume(used);
            if skipping {
                skipping = !newline;
                continue;
            }
            line.extend_from_slice(&piece);
            if over {
                line.truncate(PREVIEW_BYTES);
                let head = preview(&line, newline);
                return Some((
                    Output::LineTooLong {
                        stderr,
                        head,
                        limit: max,
                        why,
                    },
                    (r, !newline),
                ));
            }
            if newline {
                return Some((text(&line), (r, false)));
            }
        }
    })
}

type Lines = std::pin::Pin<Box<dyn Stream<Item = Output> + Send>>;

/// Both pipes' lines as they come, each pipe's in order, until both have ended.
fn merge(a: Option<Lines>, b: Option<Lines>) -> impl Stream<Item = Output> {
    let mut pipes = [a, b];
    let mut first = 0;
    stream::poll_fn(move |cx| {
        first = 1 - first; // take turns, so a chatty pipe cannot starve the other
        for i in [first, 1 - first] {
            let Some(slot) = pipes.get_mut(i) else { continue };
            if let Some(p) = slot {
                match p.as_mut().poll_next(cx) {
                    std::task::Poll::Ready(Some(line)) => return std::task::Poll::Ready(Some(line)),
                    std::task::Poll::Ready(None) => *slot = None,
                    std::task::Poll::Pending => {}
                }
            }
        }
        if pipes.iter().all(Option::is_none) {
            std::task::Poll::Ready(None)
        } else {
            std::task::Poll::Pending
        }
    })
}

fn exit_of(status: std::process::ExitStatus) -> Exit {
    use std::os::unix::process::ExitStatusExt;
    Exit {
        code: status.code(),
        signal: status.signal(),
    }
}

#[cfg(test)]
mod line_tests {
    use super::*;

    #[test]
    fn line_limit_preserves_genuinely_invalid_bytes() {
        assert_eq!(preview(b"a\xff", false), "a\u{fffd}");
        assert_eq!(preview(b"a\xf0\x9f", true), "a\u{fffd}");
        assert_eq!(preview(b"a\xffb\xf0\x9f", false), "a\u{fffd}b");
    }

    #[test]
    fn line_limit_splits_a_valid_character_across_pipe_reads() {
        futures_lite::future::block_on(async {
            let prefix = "a".repeat(LINE_HEAD - 3);
            let bytes = format!("{prefix}🌱rest\nnext\n");
            let reader = BufReader::with_capacity(LINE_HEAD, futures_lite::io::Cursor::new(bytes.into_bytes()));
            let stream = lines(reader, 16, LineLimit::Spec, false);
            let mut stream = std::pin::pin!(stream);
            assert_eq!(
                stream.next().await,
                Some(Output::LineTooLong {
                    stderr: false,
                    head: prefix,
                    limit: 16,
                    why: LineLimit::Spec
                })
            );
            assert_eq!(stream.next().await, Some(Output::Stdout("next".into())));
            assert_eq!(stream.next().await, None);
        })
    }
}
