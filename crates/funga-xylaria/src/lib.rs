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
pub mod session;
pub mod trees;

pub use session::{
    DEFAULT_KILL_GRACE, DEFAULT_TREE_GRACE, EndSessionReport, ProcessIdentity, end_session, end_session_async,
    end_tree, read_process_identity,
};
pub use trees::{Tree, Trees};

use async_channel::{Receiver, Sender};
use async_process::{ChildStdin, Stdio};
use funga_stroma::{
    CallError, Codec, Config, Face, FamilyRead, FamilySlot, In, Key, Message, Plugin, Read, Reply, Setup, SetupError,
    State, To,
};
use futures_lite::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use futures_lite::{Stream, StreamExt, stream};
use parking_lot::Mutex;
use std::collections::HashMap;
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
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Event@2", key = (), reply = ())]
pub struct ProcessEvent {
    pub name: String,
    pub seq: u64,
    pub what: Output,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum Output {
    Started {
        pid: u32,
    },
    /// One line of stdout, without its line ending (bytes that are not UTF-8 are replaced).
    Stdout(String),
    Stderr(String),
    /// A line longer than [`Spec::max_line`]: its first bytes (at most [`LINE_HEAD`]), and
    /// whether it was on stderr. The rest of it was skipped; the lines after it follow.
    LineTooLong {
        stderr: bool,
        head: String,
        limit: usize,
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

/// From a child's task to the registry: the child is over and its last event delivered.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "process/Ended@1", key = (), reply = ())]
struct Ended {
    name: String,
    /// `None`: it never started.
    exit: Option<Exit>,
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
        let facts = s.state_with((), ProcessFacts::default());
        let children = s.family_slot::<Child>(key.child("children"));
        let spawn = s.message::<Spawn>(());
        let input = s.message::<Input>(());
        let kill = s.message::<Kill>(());
        let stop_all = s.message::<StopAll>(());
        let forget_all = s.private_message::<ForgetAll>(());
        let ended = s.private_message::<Ended>(());
        let inputs = Inputs::default();
        s.group(facts)
            .on_with(spawn, on_spawn, (children, inputs.clone()))
            .on_with(input, on_input, inputs.clone())
            .on_with(kill, on_kill, (children, inputs.clone()))
            .on_with(forget_all, on_forget_all, children)
            .on_with(ended, on_ended, (children, inputs.clone()));

        // One scope per member, holding the task that owns the process: removing the member
        // drops the task, and dropping the task ends the process and what it started.
        let trees = Trees::default();
        s.actor(on_stop_all, (stop_all, forget_all, trees.clone()));
        let (deliver, companion, inherits) = (self.deliver, self.companion, self.inherits);
        s.for_each_in(children.read_only(), move |name, member, sub| {
            let spec = member.get().ok().flatten().map(|c| c.spec).unwrap_or_default();
            let task = format!("process:{name}");
            sub.native_tasks()
                .spawn(
                    &task,
                    supervise(
                        name.clone(),
                        spec,
                        (deliver, ended),
                        trees.clone(),
                        inputs.reader(&name),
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

async fn on_spawn(
    m: In<Spawn>,
    f: &mut ProcessFacts,
    children: FamilySlot<Child>,
    inputs: Config<Inputs>,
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
    if children.get(name.clone()).await.is_some() {
        return Ok(Reply(Err(format!(
            "process {name} is already running; kill it first or choose another name"
        ))));
    }
    if spec.input {
        // Now, and not at the commit: that comes a moment after another worker can see the child, and one that is started in this moment would have none.
        // If this handler fails nobody hears of the child, and the next one of its name gets a new one.
        inputs.open(name.clone());
    }
    children.put(name, Child { spec })?;
    f.spawned += 1;
    f.running += 1;
    Ok(Reply(Ok(())))
}

/// Only this group hands lines on, so there is still room at the commit if there was before.
fn on_input(
    m: In<Input>,
    _: &mut ProcessFacts,
    inputs: Config<Inputs>,
) -> Result<Reply<Result<(), String>>, CallError> {
    let Input { name, line } = m.into_inner();
    let Some(to) = inputs.writer(&name).filter(|to| !to.is_closed()) else {
        return Ok(Reply(Err(format!("process {name}: nobody reads its input"))));
    };
    let Some(line) = line else {
        funga_stroma::at_commit(move || {
            to.close();
        })?;
        return Ok(Reply(Ok(())));
    };
    if to.is_full() {
        return Ok(Reply(Err(format!(
            "process {name}: it has not read the last {INPUT_LINES} lines of its input"
        ))));
    }
    funga_stroma::at_commit(move || {
        let _ = to.try_send(line);
    })?;
    Ok(Reply(Ok(())))
}

async fn on_kill(
    m: In<Kill>,
    f: &mut ProcessFacts,
    children: FamilySlot<Child>,
    inputs: Config<Inputs>,
) -> Result<Reply<bool>, CallError> {
    let name = m.into_inner().name;
    if children.get(name.clone()).await.is_none() {
        f.killed_before_start.push(name);
        let excess = f.killed_before_start.len().saturating_sub(KILLED_EARLY_KEPT);
        f.killed_before_start.drain(..excess);
        return Ok(Reply(false));
    }
    // The member's scope goes now; its task (and the process) is dropped when the runtime next
    // runs the removal. A process that was just starting is killed as it starts. A line already
    // on its way may still be delivered after this reply.
    let (inputs, gone) = (inputs.clone(), name.clone());
    funga_stroma::at_commit(move || inputs.forget(&gone))?;
    children.remove(name)?;
    f.running = f.running.saturating_sub(1);
    f.killed += 1;
    Ok(Reply(true))
}

async fn on_forget_all(
    _: In<ForgetAll>,
    f: &mut ProcessFacts,
    children: FamilySlot<Child>,
) -> Result<Reply<()>, CallError> {
    f.stopped = true;
    let count = children.try_len().await?;
    for name in children.try_keys_limited(.., count).await? {
        children.remove(name)?;
        f.running = f.running.saturating_sub(1);
        f.killed += 1;
    }
    Ok(Reply(()))
}

async fn on_stop_all(m: In<StopAll>, forget: To<ForgetAll>, trees: Config<Trees>) -> Result<Reply<u64>, CallError> {
    trees.stop();
    forget.ask(ForgetAll).await?;
    if trees.stop() == 0 {
        return Ok(Reply(0)); // no thread needed, and a stepped runtime can wait for none
    }
    let (trees, within) = (trees.clone(), Duration::from_millis(m.within_ms));
    Ok(Reply(blocking::unblock(move || trees.wait(within)).await))
}

async fn on_ended(
    m: In<Ended>,
    f: &mut ProcessFacts,
    children: FamilySlot<Child>,
    inputs: Config<Inputs>,
) -> Result<(), CallError> {
    let Ended { name, exit } = m.into_inner();
    if children.get(name.clone()).await.is_none() {
        return Ok(()); // killed meanwhile, and counted then
    }
    let (inputs, gone) = (inputs.clone(), name.clone());
    funga_stroma::at_commit(move || inputs.forget(&gone))?;
    children.remove(name)?;
    f.running = f.running.saturating_sub(1);
    let count = match exit {
        None => &mut f.spawn_failed,
        Some(e) if e.success() => &mut f.exited_ok,
        Some(_) => &mut f.exited_failed,
    };
    *count += 1;
    Ok(())
}

// Task

/// The way to the inputs of the children that have one, by name.
#[derive(Clone, Default)]
struct Inputs(Arc<Mutex<HashMap<String, Way>>>);

type Way = (Sender<Line>, Receiver<Line>);

impl Inputs {
    fn open(&self, name: String) {
        self.0.lock().insert(name, async_channel::bounded(INPUT_LINES));
    }

    fn writer(&self, name: &str) -> Option<Sender<Line>> {
        self.0.lock().get(name).map(|(to, _)| to.clone())
    }

    fn reader(&self, name: &str) -> Option<Receiver<Line>> {
        self.0.lock().get(name).map(|(_, from)| from.clone())
    }

    fn forget(&self, name: &str) {
        self.0.lock().remove(name);
    }
}

/// Writes what comes to the child, and closes its input behind the last line. Never ends: the child's end is seen elsewhere.
async fn feed(stdin: Option<ChildStdin>, from: Option<Receiver<Line>>) {
    if let (Some(mut stdin), Some(from)) = (stdin, from) {
        'open: while let Ok(Line(pieces)) = from.recv().await {
            for piece in pieces.into_iter().chain([Piece::Text("\n".to_owned())]) {
                let text = match piece {
                    Piece::Text(text) => text,
                    Piece::File(file) => blocking::unblock(move || file.written()).await,
                };
                if stdin.write_all(text.as_bytes()).await.is_err() {
                    break 'open; // it has closed its input, or has ended
                }
            }
            if stdin.flush().await.is_err() {
                break;
            }
        }
        from.close();
    }
    std::future::pending().await
}

/// Run one child: start it, deliver its lines in order, then its exit, then tell the registry.
/// If the consumer is gone the task returns, and the child is ended with what it started. What a
/// child that ends by itself leaves running is left alone: it may have been asked to.
async fn supervise(
    name: String,
    mut spec: Spec,
    (deliver, ended): (To<ProcessEvent>, To<Ended>),
    trees: Trees,
    input: Option<Receiver<Line>>,
    (companion, inherits): (Option<Arc<dyn Companion>>, Inherits),
) {
    let mut seq = 0;
    let mut say = async |what: Output| {
        seq += 1;
        deliver
            .send_async(ProcessEvent {
                name: name.clone(),
                seq,
                what,
            })
            .await
    };
    let Some(mut tree) = trees.open::<Lines>(DEFAULT_TREE_GRACE) else {
        return;
    };
    if spec.input && input.is_none() {
        // It would see the end of its input at once, and do something that nobody has asked for.
        tree.over();
        if say(Output::SpawnFailed("it has lost its input".to_owned()))
            .await
            .is_ok()
        {
            let _ = ended
                .send_async(Ended {
                    name: name.clone(),
                    exit: None,
                })
                .await;
        }
        return;
    }
    let escort = match (companion, spec.companion.take()) {
        (Some(companion), Some(whom)) => companion.come(name.clone(), whom).await,
        _ => None,
    };
    if let Some(escort) = &escort {
        spec.argv.extend(escort.arguments.iter().cloned());
        spec.env.extend(escort.env.iter().cloned());
    }
    let pid = match tree.start(
        command(&spec, inherits),
        if input.is_some() { Stdio::piped() } else { Stdio::null() },
    ) {
        Ok(pid) => pid,
        Err(e) => {
            tree.over();
            // Before anybody hears of it, here too.
            drop(escort);
            let why = format!(
                "could not start {:?}: {e}",
                spec.argv.first().map_or("", String::as_str)
            );
            if say(Output::SpawnFailed(why)).await.is_ok() {
                let _ = ended
                    .send_async(Ended {
                        name: name.clone(),
                        exit: None,
                    })
                    .await;
            }
            return;
        }
    };
    let (stdin, out, err) = tree.child().map_or((None, None, None), |child| {
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    });
    let out = out.map(|o| lines(BufReader::new(o), spec.max_line, false).boxed());
    let err = err.map(|e| lines(BufReader::new(e), spec.max_line, true).boxed());
    tree.hold(merge(out, err).boxed());
    let run = async {
        if say(Output::Started { pid }).await.is_err() {
            return;
        }
        while let Some(both) = tree.output()
            && let Some(line) = both.next().await
        {
            if say(line).await.is_err() {
                return;
            }
        }
        let exit = match tree.child() {
            Some(child) => child.status().await.ok(),
            None => None,
        };
        tree.over();
        let exit = exit.map_or(
            Exit {
                code: None,
                signal: None,
            },
            exit_of,
        );
        // Before anybody hears that it is over.
        drop(escort);
        if say(Output::Exited(exit)).await.is_ok() {
            let _ = ended
                .send_async(Ended {
                    name: name.clone(),
                    exit: Some(exit),
                })
                .await;
        }
    };
    futures_lite::future::or(run, feed(stdin, input)).await;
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

/// The lines of a pipe, each without its ending (bytes that are not UTF-8 replaced). A line
/// longer than `max` is reported with its head and skipped up to its newline, never held whole.
/// A read error ends the lines, as the end of the pipe does.
fn lines<R: futures_lite::AsyncBufRead + Unpin>(r: R, max: usize, stderr: bool) -> impl Stream<Item = Output> {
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
                    // The end of the pipe; a last line without its newline is still a line.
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
                    LINE_HEAD.saturating_sub(line.len()).min(end)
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
                line.truncate(LINE_HEAD);
                let head = String::from_utf8_lossy(&line).into_owned();
                return Some((
                    Output::LineTooLong {
                        stderr,
                        head,
                        limit: max,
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
