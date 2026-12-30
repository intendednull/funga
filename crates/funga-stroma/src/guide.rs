#![doc(test(attr(deny(unused_imports))))]
//! A guide to building programs with Stroma.
//!
//! Start with [`first_plugin`] and read in order, or jump to the topic you need:
//!
//! 1. [`first_plugin`] — a first plugin, the stepped and real runtimes, and where things belong.
//! 2. [`slots`] — states, messages, events, families, and when to pick each.
//! 3. [`handlers`] — handlers, groups, commits, and what failure does not undo.
//! 4. [`sending`] — refused, failed, and late calls; waiting, declining, `forward`, `post`, and handing requests on.
//! 5. [`watching`] — derived state, windows, and bounded family reads.
//! 6. [`plugins`] — plugins, faces, keys, children of a family, and draining per-run mailboxes.
//! 7. [`time`] — monotonic and wall clocks, timers, and staying quiet at rest.
//! 8. [`testing`] — the stepped runtime, seeds, and crash sweeps.
//! 9. [`modules`] — the same plugin as WebAssembly, needs, grants, swap, and limits.
//! 10. [`ending`] — shutting down cleanly and waiting for drops.
//! 11. [`pitfalls`] — where things go wrong first.

/// 1. A first plugin, and where things belong.
pub mod first_plugin {
    //! ```
    //! use funga_stroma::{Face, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To};
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "tally/Total@1", key = ())]
    //! struct Total(i64);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "tally/Add@1", key = (), reply = i64)]
    //! struct Add(i64);
    //!
    //! fn on_add(m: In<Add>, total: &mut Total) -> Reply<i64> {
    //!     total.0 += m.into_inner().0;
    //!     Reply(total.0)
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct TallyFace {
    //!     total: Read<Total>,
    //!     add: To<Add>,
    //! }
    //!
    //! struct Tally;
    //!
    //! impl Plugin for Tally {
    //!     type Face = TallyFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<TallyFace, SetupError> {
    //!         let total = s.state::<Total>(());
    //!         let add = s.message::<Add>(());
    //!         s.group(total).on(add, on_add);
    //!         Ok(TallyFace {
    //!             total: total.read_only(),
    //!             add,
    //!         })
    //!     }
    //! }
    //!
    //! // Keep plugin assembly and driving code in one function shared by both runtimes.
    //! fn run(rt: &Runtime) -> Result<(), Box<dyn std::error::Error>> {
    //!     let (_handle, tally) = rt.add(Tally, ())?;
    //!     assert_eq!(rt.block_on(tally.add.ask(Add(4)))??, 4);
    //!     assert_eq!(rt.block_on(tally.add.ask(Add(6)))??, 10);
    //!     assert_eq!(tally.total.get()?, Some(Total(10)));
    //!     Ok(())
    //! }
    //!
    //! // Stepped runtime: single-threaded, deterministic, virtual clock.
    //! let stepped = Runtime::stepped(1);
    //! run(&stepped)?;
    //!
    //! // Real runtime: worker threads and wall clock.
    //! let real = Runtime::builder().native_workers(2).build();
    //! run(&real)?;
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! A Stroma program is a set of plugins mounted on a [`Runtime`](crate::Runtime):
    //!
    //! - Slots hold data and carry messages. The runtime owns them; handlers never share mutable
    //!   memory directly.
    //! - Types carry wire names and versions (`"tally/Total@1"`). Change a type's layout and
    //!   bump its version so two sides that disagree fail to connect instead of misreading bytes.
    //! - `Plugin::build` declares slots, wires handlers to them, and returns a face: only the
    //!   handles callers need, with read-only handles (`Read<Total>`) for state.
    //! - Handlers are plain functions. Here `on_add` belongs to `s.group(total)`, which gives it
    //!   exclusive `&mut Total` access, one message at a time, in arrival order.
    //! - Notice the double `??` on `rt.block_on(tally.add.ask(..))`: the outer `Result` is whether
    //!   `block_on` reached a live runtime; the inner `Result` is the [`CallError`](crate::CallError)
    //!   of `ask`.
    //!
    //! ### Where does this belong?
    //!
    //! Before reaching for a lock, an atomic, or a channel, check the table:
    //!
    //! | What you have | Put it in | Why not a lock, atomic, or channel |
    //! |---|---|---|
    //! | Data others read or kept on crash | [State] or family | Skips watchers, rollback, and crash recovery. |
    //! | Rebuildable cache or OS handle | Group [Local] | Locks race and break replay; `Local` resets on crash. |
    //! | Way to reach another actor | Handle in a [Face] | Channels bypass bounds, grants, and commit order. |
    //! | Effect outside the runtime | [at_commit] (native) | Fires immediately even if the handler returns `Err`. |
    //!
    //! [State]: crate::State
    //! [Local]: crate::Local
    //! [Face]: crate::Face
    //! [at_commit]: crate::at_commit
    //!
    //! A group's `Local` is not rolled back on `Err` (change it last, after everything that can
    //! fail) and starts empty again if any handler in the group crashes. Never make `Local` the
    //! only copy — or a mirror — of anything that must stay right; keep only what can be rebuilt
    //! from states or asked for again.
    //!
    //! All four together, running unchanged on both the stepped and real runtimes:
    //!
    //! ```
    //! use std::sync::mpsc;
    //! use funga_stroma::{
    //!     Config, Face, HandlerErr, In, Key, Local, Message, Plugin, Read, Reply, Runtime, Setup,
    //!     SetupError, State, To,
    //! };
    //!
    //! // 1. State: visible to readers, rolled back on `Err`, kept across restarts.
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "choice/Count@1", key = ())]
    //! struct Count(i64);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "choice/Bump@1", key = (), reply = (i64, u32))]
    //! struct Bump { delta: i64, reject: bool }
    //!
    //! // 2. Face: callers receive handles, never raw channels or locks.
    //! #[derive(Clone, Face)]
    //! struct MeterFace {
    //!     count: Read<Count>,
    //!     bump: To<Bump>,
    //! }
    //!
    //! // outside the runtime: caller owns the receiving end to read committed lines
    //! #[derive(Clone)]
    //! struct LineSink(mpsc::Sender<String>);
    //!
    //! fn on_bump(
    //!     m: In<Bump>,
    //!     count: &mut Count,
    //!     mut applied: Local<u32>,
    //!     outside: Config<LineSink>,
    //! ) -> Result<Reply<(i64, u32)>, HandlerErr> {
    //!     let req = m.into_inner();
    //!     count.0 += req.delta;
    //!     let next = count.0;
    //!     // 4. Outside effect: runs only if the handler returns `Ok` and commits.
    //!     let sink = outside.clone();
    //!     funga_stroma::at_commit(move || { let _ = sink.0.send(format!("count={next}")); })?;
    //!     if req.reject {
    //!         return Err(HandlerErr::Text("rejected".into()));
    //!     }
    //!     // 3. Group Local: not rolled back on `Err`, so mutate it last, after every `?` or `Err`.
    //!     *applied += 1;
    //!     Ok(Reply((next, *applied)))
    //! }
    //!
    //! struct Meter { outside: LineSink }
    //!
    //! impl Plugin for Meter {
    //!     type Face = MeterFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<MeterFace, SetupError> {
    //!         let count = s.state::<Count>(());
    //!         let bump = s.message::<Bump>(());
    //!         s.group(count).local_default::<u32>().on_with(bump, on_bump, self.outside);
    //!         Ok(MeterFace { count: count.read_only(), bump })
    //!     }
    //! }
    //!
    //! fn exercise(rt: &Runtime) -> Result<(), Box<dyn std::error::Error>> {
    //!     // outside the runtime: caller owns `rx` to read lines written at commit
    //!     let (tx, rx) = mpsc::channel();
    //!     let (_h, meter) = rt.add(Meter { outside: LineSink(tx) }, ())?;
    //!
    //!     assert_eq!(rt.block_on(meter.bump.ask(Bump { delta: 5, reject: false }))??, (5, 1));
    //!     assert_eq!(rx.recv()?, "count=5");
    //!     // Rejected call rolls back `Count`, drops `at_commit`, and never reached `*applied += 1`.
    //!     assert!(rt.block_on(meter.bump.ask(Bump { delta: 99, reject: true }))?.is_err());
    //!     assert_eq!(meter.count.get()?, Some(Count(5)));
    //!     assert!(rx.try_recv().is_err());
    //!     assert_eq!(rt.block_on(meter.bump.ask(Bump { delta: 1, reject: false }))??, (6, 2));
    //!     assert_eq!(rx.recv()?, "count=6");
    //!     Ok(())
    //! }
    //!
    //! let stepped = Runtime::stepped(1);
    //! exercise(&stepped)?;
    //!
    //! let real = Runtime::builder().native_workers(2).build();
    //! exercise(&real)?;
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
}

/// 2. States, messages, events, families, and when to take which.
pub mod slots {
    //! ```
    //! use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    //! use funga_stroma::{
    //!     CallError, Emit, Event, FamilyRead, FamilySlot, HandlerErr, In, Key, LogSlot,
    //!     Message, MovedData, Plugin, Reply, Runtime, Setup, SetupError, State, To,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "jobs/Entry@1", key = String)]
    //! struct JobEntry {
    //!     done: bool,
    //! }
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "jobs/AuditLine@1", key = u64)]
    //! struct AuditLine(String);
    //!
    //! #[derive(Debug, Clone, Event)]
    //! #[event(name = "jobs/Finished@1", key = ())]
    //! struct Finished(String);
    //!
    //! /// Native-only payload carrying a handle that cannot cross WASM.
    //! /// A `#[moved]` field implements `MovedData`.
    //! // outside the runtime: caller owns this counter carried in `#[moved]` and checks it after commit
    //! #[derive(Clone, Default)]
    //! struct DoneFlag(Arc<AtomicUsize>);
    //! impl MovedData for DoneFlag {}
    //!
    //! #[derive(Clone, Message)]
    //! #[message(name = "jobs/Complete@1", key = (), reply = u64)]
    //! struct Complete {
    //!     id: String,
    //!     fail_after_put: bool,
    //!     #[moved]
    //!     flag: DoneFlag,
    //! }
    //!
    //! /// Returning `Err` rolls back `jobs.put`, `audit.append`, `finished.emit`, and `at_commit` together.
    //! fn on_complete(
    //!     m: In<Complete>,
    //!     jobs: FamilySlot<JobEntry>,
    //!     audit: LogSlot<AuditLine>,
    //!     finished: Emit<Finished>,
    //! ) -> Result<Reply<u64>, HandlerErr> {
    //!     let req = m.into_inner();
    //!     jobs.put(req.id.clone(), JobEntry { done: true })?;
    //!     let seq = audit.append(AuditLine(format!("done:{}", req.id)))?;
    //!     finished.emit(Finished(req.id))?;
    //!     let flag = req.flag;
    //!     funga_stroma::at_commit(move || {
    //!         flag.0.fetch_add(1, Ordering::SeqCst);
    //!     })?;
    //!     if req.fail_after_put {
    //!         return Err(HandlerErr::Text("aborted after staging".into()));
    //!     }
    //!     Ok(Reply(seq))
    //! }
    //!
    //! struct Board;
    //!
    //! impl Plugin for Board {
    //!     type Face = (To<Complete>, FamilyRead<JobEntry>);
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
    //!         let jobs = s.family_slot::<JobEntry>("jobs");
    //!         let audit = s.log::<AuditLine>();
    //!         let finished = s.event::<Finished>(());
    //!         let complete = s.message::<Complete>(());
    //!         s.actor(on_complete, (complete, jobs, audit, finished));
    //!         Ok((complete, jobs.read_only()))
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(2);
    //! let (_h, (complete, jobs)) = rt.add(Board, ())?;
    //! let flag = DoneFlag::default();
    //!
    //! // A failure after `jobs.put` rolls back every staged write and skips `at_commit`.
    //! assert!(matches!(
    //!     rt.block_on(complete.ask(Complete {
    //!         id: "j0".into(),
    //!         fail_after_put: true,
    //!         flag: flag.clone(),
    //!     }))?,
    //!     Err(CallError::Failed(_))
    //! ));
    //! assert_eq!(rt.family_get(jobs, "j0"), None);
    //! assert_eq!(flag.0.load(Ordering::SeqCst), 0);
    //!
    //! let seq = rt.block_on(complete.ask(Complete {
    //!     id: "j1".into(),
    //!     fail_after_put: false,
    //!     flag: flag.clone(),
    //! }))??;
    //! assert_eq!(seq, 1);
    //! assert_eq!(flag.0.load(Ordering::SeqCst), 1);
    //! assert_eq!(rt.family_get(jobs, "j1"), Some(JobEntry { done: true }));
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! Pick the slot kind by what the receiver needs:
    //!
    //! | Kind | Derive | Use it when |
    //! |---|---|---|
    //! | State | `#[derive(State)]` | Callers need the latest value, not every step in between. Keep states small; every watcher copies them on change. |
    //! | Message | `#[derive(Message)]` | Every delivery matters, or the caller wants a reply (`reply = R`, default `()`). Queues are bounded and push back on `Full`. |
    //! | Event | `#[derive(Event)]` | Observers may lag and drop the oldest notices without slowing the producer. Never feed a ledger, total, or log from an event. |
    //! | Family | `#[derive(State)]` with `key = K` | Many rows of one kind, ordered by `K: Ord` (`s.family_slot::<S>(scope)`). The host holds the rows; modules keep no copy in RAM. |
    //! | Log | `#[derive(State)]` with `key = u64` | Append-only sequence starting at 1 (`s.log::<S>()`, `append`, `retain_last`, `trim_before`, `watch_from`). |
    //!
    //! Every slot type is plain data. Handles cannot be stored in a `State`. Native-only objects
    //! (such as a shared `Arc`, channel, or file descriptor) can ride in a `Message` field marked
    //! `#[moved]` (implementing [`MovedData`](crate::MovedData)),
    //! never in a `State`:
    //!
    //! ```compile_fail,E0277
    //! use funga_stroma::{Message, State, To};
    //!
    //! #[derive(Clone, Message)]
    //! #[message(name = "bad/Ping@1", key = ())]
    //! struct Ping;
    //!
    //! #[derive(Clone, State)]
    //! #[state(name = "bad/Holder@1", key = ())]
    //! struct Holder {
    //!     target: To<Ping>,
    //! }
    //! ```
    //!
    //! ```compile_fail
    //! use funga_stroma::State;
    //!
    //! #[derive(Clone, State)]
    //! #[state(name = "bad/MovedState@1", key = ())]
    //! struct MovedState {
    //!     #[moved]
    //!     n: u64,
    //! }
    //! ```
    //!
    //! For a composite family key, derive [`Key`](macro@crate::Key) (which also implements order-preserving
    //! byte encoding). For nested payload structs or enums, derive [`Codec`](crate::Codec).
    //!
    //! Note on replies and events: a handler's `Reply` and any `Emit`s it made travel separate paths
    //! with no order between them. If a caller must see both in one order, send them on one path.
}

/// 3. Handlers and groups.
pub mod handlers {
    //! ```
    //! use std::sync::{Arc, Mutex};
    //! use funga_stroma::{
    //!     Batch, Config, Face, HandlerErr, In, Key, Local, Message, Plugin, Read, Reply, Runtime, Setup,
    //!     SetupError, State, To,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "bank/Balance@1", key = ())]
    //! struct Balance(i64);
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "bank/Notes@1", key = ())]
    //! struct Notes(Vec<String>);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "bank/Apply@1", key = (), reply = i64)]
    //! struct Apply {
    //!     delta: i64,
    //!     fail: bool,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "bank/Peek@1", key = (), reply = (i64, u32))]
    //! struct Peek;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "bank/Note@1", key = ())]
    //! struct Note(String);
    //!
    //! // outside the runtime: caller owns this log and reads it to verify `at_commit` ran
    //! #[derive(Clone, Default)]
    //! struct CommitLog(Arc<Mutex<Vec<i64>>>);
    //!
    //! /// A group handler taking `&mut Balance`: writes commit together on `Ok`, or roll back on `Err`.
    //! fn on_apply(
    //!     m: In<Apply>,
    //!     bal: &mut Balance,
    //!     mut attempts: Local<u32>,
    //!     outside: Config<CommitLog>,
    //! ) -> Result<Reply<i64>, HandlerErr> {
    //!     let req = m.into_inner();
    //!     // `Local` is not rolled back on `Err`, so mutating it before a failure stays visible.
    //!     *attempts += 1;
    //!     bal.0 += req.delta;
    //!     let next = bal.0;
    //!     let log = outside.clone();
    //!     funga_stroma::at_commit(move || log.0.lock().unwrap().push(next))?;
    //!     if req.fail {
    //!         return Err(HandlerErr::Text("rejected".into()));
    //!     }
    //!     Ok(Reply(next))
    //! }
    //!
    //! /// Taking `&Balance` borrows the committed value without copying or publishing back.
    //! fn on_peek(_: In<Peek>, bal: &Balance, attempts: Local<u32>) -> Reply<(i64, u32)> {
    //!     Reply((bal.0, *attempts))
    //! }
    //!
    //! /// Notes live in their own `State` so readers see them and failures roll them back.
    //! fn on_notes(batch: Batch<Note>, notes: &mut Notes) {
    //!     for item in batch.into_items_with_sender() {
    //!         notes.0.push(item.into_inner().0);
    //!     }
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct BankFace {
    //!     balance: Read<Balance>,
    //!     notes: Read<Notes>,
    //!     apply: To<Apply>,
    //!     peek: To<Peek>,
    //!     note: To<Note>,
    //! }
    //!
    //! struct Bank {
    //!     committed: CommitLog,
    //! }
    //!
    //! impl Plugin for Bank {
    //!     type Face = BankFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<BankFace, SetupError> {
    //!         let bal = s.state::<Balance>(());
    //!         let notes = s.state::<Notes>(());
    //!         let apply = s.message::<Apply>(());
    //!         let peek = s.message::<Peek>(());
    //!         let note = s.message::<Note>(());
    //!
    //!         // Call `.local_default()` before `.on(...)` / `.on_with(...)`.
    //!         s.group(bal)
    //!             .local_default::<u32>()
    //!             .on_with(apply, on_apply, self.committed)
    //!             .on(peek, on_peek);
    //!         s.group(notes).on(note, on_notes);
    //!
    //!         Ok(BankFace {
    //!             balance: bal.read_only(),
    //!             notes: notes.read_only(),
    //!             apply,
    //!             peek,
    //!             note,
    //!         })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(3);
    //! let committed = CommitLog::default();
    //! let (_h, bank) = rt.add(Bank { committed: committed.clone() }, ())?;
    //!
    //! assert_eq!(rt.block_on(bank.apply.ask(Apply { delta: 5, fail: false }))??, 5);
    //! // Failed call rolls back `Balance` and drops `at_commit`, while `Local` kept `attempts`.
    //! assert!(rt.block_on(bank.apply.ask(Apply { delta: 99, fail: true }))?.is_err());
    //! assert_eq!(rt.block_on(bank.peek.ask(Peek))??, (5, 2));
    //! assert_eq!(*committed.0.lock().unwrap(), vec![5]);
    //!
    //! bank.note.try_send(Note("a".into()))?;
    //! bank.note.try_send(Note("b".into()))?;
    //! rt.run_until_settled(1_000);
    //! assert_eq!(bank.notes.get()?, Some(Notes(vec!["a".into(), "b".into()])));
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### Groups, triggers, and commits
    //!
    //! A group (`s.group(slot)`) owns one state slot and runs all its handlers one at a time,
    //! in arrival order. A group can also react to another state with `.on(read_handle, handler)`
    //! (`Watch<S>`). A single handler takes either `In<M>` (or `Batch<M>`) or `Watch<S>`, never both:
    //!
    //! ```compile_fail,E0277
    //! use funga_stroma::{In, Message, State, Watch};
    //!
    //! #[derive(Clone, Default, State)]
    //! #[state(name = "bad/S@1", key = ())]
    //! struct S(u32);
    //!
    //! #[derive(Clone, Message)]
    //! #[message(name = "bad/M@1", key = ())]
    //! struct M;
    //!
    //! fn mixed(_: In<M>, _: Watch<S>) {}
    //!
    //! fn wire(s: &mut funga_stroma::Setup) {
    //!     let st = s.state::<S>(());
    //!     let msg = s.message::<M>(());
    //!     s.actor(mixed, (msg, st.read_only()));
    //! }
    //! ```
    //!
    //! When a handler returns `Ok`:
    //!
    //! - Its state write (`&mut S` or `Out<S>`), family mutations (`FamilySlot::put`/`remove`),
    //!   one-way sends (`To::try_send`), emitted events (`Emit::emit`), named timers
    //!   ([`after`](crate::after)/[`cancel_timer`](crate::cancel_timer)), and [`Post::send`](crate::Post::send)
    //!   all take effect together.
    //! - Publishing a state equal (`==`) to the previous value is not a change: watchers do not re-run.
    //! - Taking `&S` instead of `&mut S` reads the committed value directly without copying or writing
    //!   back.
    //! - For many inputs, group them in a struct with `#[derive(Inputs)]` (which generates
    //!   `<Struct>Wiring` for `s.actor` / `s.actor_to`).
    //!
    //! ### Handler failure vs application error reply
    //!
    //! Returning `Err` from a handler rolls back its staged writes and replies `CallError::Failed`.
    //! If a message declares `reply = Result<T, AppErr>`, a handler that wants to commit and return
    //! an application error must return `Reply(Err(app_err))` — returning `Result<Reply<T>, AppErr>`
    //! is refused at compile time:
    //!
    //! ```compile_fail,E0277
    //! use funga_stroma::{In, Key, Message, Plugin, Reply, Setup, SetupError, State};
    //!
    //! #[derive(Clone, Default, State)]
    //! #[state(name = "bad/St@1", key = ())]
    //! struct St(u32);
    //!
    //! #[derive(Clone, Message)]
    //! #[message(name = "bad/Op@1", key = (), reply = Result<u32, String>)]
    //! struct Op(u32);
    //!
    //! fn wrong(m: In<Op>, st: &mut St) -> Result<Reply<u32>, String> {
    //!     st.0 += m.0;
    //!     Ok(Reply(st.0))
    //! }
    //!
    //! struct P;
    //! impl Plugin for P {
    //!     type Face = ();
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
    //!         let st = s.state::<St>(());
    //!         let op = s.message::<Op>(());
    //!         s.group(st).on(op, wrong);
    //!         Ok(())
    //!     }
    //! }
    //! ```
    //!
    //! ### What a failure does not undo
    //!
    //! - `Local<T>`: kept across `Err` (so mutate `Local` last, after everything that can fail)
    //!   and cleared on crash, restart, or swap. Keep only rebuildable caches in `Local`.
    //! - An `.await`ed `ask`: the callee ran and committed before your handler resumed. If your
    //!   handler then fails, your own state rolls back, not the callee's. Decide and record sequence
    //!   numbers or claims in one handler, then perform outside effects in a follow-up handler.
    //!   Because an `ask` runs before your commit, it can also overtake a `try_send` made earlier in the
    //!   same handler; if order between two calls matters, `ask` both.
    //! - A target that goes away at commit: if a receiver is removed between your `try_send` and
    //!   commit, your commit still completes and the failed delivery is logged and counted in
    //!   [`Runtime::commit_send_failures`](crate::Runtime::commit_send_failures).
    //! - Outside channels or locks: writing to a plain channel happens immediately, even if the
    //!   handler later fails. Use [`at_commit`](crate::at_commit) (native only) for side effects that
    //!   must wait for commit, and remember `at_commit` runs *after* slot writes are visible to other
    //!   workers (and cannot write slots). Holding a `Mutex` around `to.try_send(..)` does not order
    //!   messages either, because `try_send` leaves at commit after the lock is released.
    //!
    //! ### `Batch<M>` and sender attribution
    //!
    //! `Batch<M>` drains every queued message of one kind at once. In a group, it also pulls messages
    //! of `M` sent after waiting messages of other kinds, so do not use it where cross-kind order
    //! matters. Because items in one batch may come from different callers, use
    //! `batch.into_items_with_sender()` (`item.sender_module_name()`); `ctx.try_sender_module_name()`
    //! refuses mixed-sender batches.
}

/// 4. Sending: `Full`, waiting in a task, declining, `forward`, `post`, and handing a request on.
pub mod sending {
    //! ```
    //! use funga_stroma::{
    //!     Config, Face, HandlerErr, In, Key, Message, Plugin, Post, Read, Runtime, Setup, SetupError,
    //!     State, To,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "send_demo/Log@1", key = ())]
    //! struct Log(Vec<u64>);
    //!
    //! #[derive(Debug, Clone, PartialEq, Eq, Message)]
    //! #[message(name = "send_demo/Raw@1", key = ())]
    //! struct Raw(u64);
    //!
    //! #[derive(Debug, Clone, PartialEq, Eq, Message)]
    //! #[message(name = "send_demo/Item@1", key = ())]
    //! struct Item(u64);
    //!
    //! #[derive(Debug, Clone, PartialEq, Eq, Message)]
    //! #[message(name = "send_demo/Urgent@1", key = ())]
    //! struct Urgent(u64);
    //!
    //! fn on_item(m: In<Item>, log: &mut Log) {
    //!     log.0.push(m.into_inner().0);
    //! }
    //!
    //! fn on_urgent(m: In<Urgent>, post: Config<Post<Item>>) -> Result<(), HandlerErr> {
    //!     post.send(Item(m.into_inner().0))?;
    //!     Ok(())
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct PipeFace {
    //!     log: Read<Log>,
    //!     urgent: To<Urgent>,
    //! }
    //!
    //! struct Pipe;
    //!
    //! impl Plugin for Pipe {
    //!     type Face = PipeFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<PipeFace, SetupError> {
    //!         let log = s.state::<Log>(());
    //!         let item = s.private_message::<Item>(());
    //!         s.group(log).on(item, on_item);
    //!
    //!         // `s.forward` relays in order and declines while `item` is full.
    //!         let raw = s.private_message::<Raw>(());
    //!         s.forward(&raw, &item, |r: Raw| Some(Item(r.0 * 10)));
    //!
    //!         // `s.post` queues with commit for handlers that can neither wait nor decline.
    //!         let post = s.post(&item, 1_024)?;
    //!         let urgent = s.message::<Urgent>(());
    //!         s.actor(on_urgent, (urgent, post));
    //!
    //!         // Outside a handler, a native task's `send` waits when `raw` is full.
    //!         s.native_tasks()
    //!             .spawn("feeder", async move {
    //!                 for n in 1..=3 {
    //!                     if raw.send(Raw(n)).await.is_err() {
    //!                         return;
    //!                     }
    //!                 }
    //!             })
    //!             .map_err(|e| SetupError::new("feeder", format!("{e:?}"), "enable native workers"))?;
    //!
    //!         Ok(PipeFace {
    //!             log: log.read_only(),
    //!             urgent,
    //!         })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(4);
    //! let (_h, pipe) = rt.add(Pipe, ())?;
    //! pipe.urgent.try_send(Urgent(99))?;
    //! rt.run_until_settled(2_000);
    //! let mut got = pipe.log.get()?.unwrap_or_default().0;
    //! got.sort();
    //! assert_eq!(got, vec![10, 20, 30, 99]);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### `Full` and waiting in a task
    //!
    //! A handler uses `to.try_send(m)?` to reserve space now and enqueue at commit.
    //! Handle `Full` or propagate it. One handler may normally reserve a quarter of the
    //! places, and all handlers together half. For large bursts use a batch message.
    //! `TooLarge { size, limit }` means waiting will never help.
    //!
    //! A receiver can set limits with `s.message_with::<Line>((), Queue { places: 128, bytes: 131072 })`.
    //! This allows 128 messages of up to 1,024 encoded bytes each. The kind may supply
    //! defaults in `#[message(queue = ...)]`. Otherwise the default is 64 places of 8 MiB.
    //!
    //! In a native task `to.send(m).await?` waits for a place. To pipeline requests,
    //! save the answer future from `to.start_ask(m).await?` and await it separately.
    //! Both waiting forms fail in a handler. Use `to.ask(m).await?` to ask immediately.
    //! For a family pass the key first. A dynamic guest target may need a round trip
    //! for `try_send_dynamic(m).await`, which still returns `Full` without waiting for room.
    //!
    //! ### Refused, failed, and late
    //!
    //! Sending can go wrong in three distinct ways; never discard the user's draft or assume a
    //! reply belongs to the current edit:
    //!
    //! - **Refused before admission**: `try_send` returns `Err(CallError::Full(..))` (or `TooLarge`,
    //!   `Gone`) before the message enters the queue. Keep the draft and show a retryable error.
    //! - **Failed after admission**: `ask` returns `Err(CallError::Failed(..))` (or `Crashed`)
    //!   after the receiver ran and rolled back. Keep the draft and report the failure.
    //! - **Late answer meeting a newer edit**: carry the revision that was submitted and compare it
    //!   with the current revision when the answer arrives; ignore stale completions instead of
    //!   clearing a newer draft.
    //!
    //! ```
    //! use std::time::Duration;
    //! use funga_stroma::{
    //!     CallError, Face, HandlerErr, In, Key, Message, Plugin, Queue, Read, Reply, Runtime, Setup,
    //!     SetupError, State, To,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "rfl/Draft@1", key = ())]
    //! struct Draft { text: String, rev: u64, error: Option<String> }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "rfl/Edit@1", key = (), reply = u64)]
    //! struct Edit(String);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "rfl/Submit@1", key = (), reply = bool)]
    //! struct Submit;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "rfl/SaveDone@1", key = (), reply = ())]
    //! struct SaveDone { rev: u64, ok: bool }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "rfl/Save@1", key = (), reply = ())]
    //! struct Save { text: String, hold: bool, fail: bool }
    //!
    //! fn on_edit(m: In<Edit>, d: &mut Draft) -> Reply<u64> {
    //!     d.text = m.into_inner().0;
    //!     d.rev += 1;
    //!     d.error = None;
    //!     Reply(d.rev)
    //! }
    //!
    //! fn on_submit(_: In<Submit>, d: &mut Draft, save: To<Save>) -> Reply<bool> {
    //!     // Refused before admission: keep the draft so the user can retry.
    //!     match save.try_send(Save { text: d.text.clone(), hold: false, fail: false }) {
    //!         Ok(()) => { d.error = None; Reply(true) }
    //!         Err(why) => { d.error = Some(format!("busy: {why}")); Reply(false) }
    //!     }
    //! }
    //!
    //! fn on_save_done(m: In<SaveDone>, d: &mut Draft) {
    //!     let done = m.into_inner();
    //!     if done.rev != d.rev {
    //!         return; // Late answer for an older edit: leave the newer draft alone.
    //!     }
    //!     if done.ok { d.text.clear(); d.error = None; }
    //!     else { d.error = Some("save failed".into()); }
    //! }
    //!
    //! async fn on_save(m: In<Save>) -> Result<Reply<()>, HandlerErr> {
    //!     let req = m.into_inner();
    //!     if req.hold { let _ = funga_stroma::sleep(Duration::from_secs(10)).await; }
    //!     if req.fail { return Err(HandlerErr::Text("disk full".into())); }
    //!     Ok(Reply(()))
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct AppFace { draft: Read<Draft>, edit: To<Edit>, submit: To<Submit>, done: To<SaveDone>, save: To<Save> }
    //!
    //! struct App;
    //! impl Plugin for App {
    //!     type Face = AppFace;
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<AppFace, SetupError> {
    //!         let draft = s.state::<Draft>(());
    //!         let edit = s.message::<Edit>(());
    //!         let submit = s.message::<Submit>(());
    //!         let done = s.message::<SaveDone>(());
    //!         let save = s.message_with::<Save>((), Queue { places: 1, bytes: 4_096 });
    //!         s.group(draft).on(edit, on_edit).on_with(submit, on_submit, save).on(done, on_save_done);
    //!         s.actor(on_save, save);
    //!         Ok(AppFace { draft: draft.read_only(), edit, submit, done, save })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(5);
    //! let (_h, app) = rt.add(App, ())?;
    //! let rev1 = rt.block_on(app.edit.ask(Edit("first draft".into())))??;
    //!
    //! // 1. Refused before admission: occupy `on_save` and fill its 1-place queue so `on_submit` sees `Full`.
    //! app.save.try_send(Save { text: "in-flight".into(), hold: true, fail: false })?;
    //! rt.run_until_settled(1_000);
    //! app.save.try_send(Save { text: "queued".into(), hold: false, fail: false })?;
    //! assert_eq!(rt.block_on(app.submit.ask(Submit))??, false);
    //! let st = app.draft.get()?.unwrap();
    //! assert_eq!(st.text, "first draft");
    //! assert!(st.error.is_some());
    //!
    //! // 2. Failed after admission: once the queue drains, `ask` surfaces `CallError::Failed`.
    //! rt.advance_by(Duration::from_secs(10), 1_000);
    //! assert!(matches!(
    //!     rt.block_on(app.save.ask(Save { text: "first draft".into(), hold: false, fail: true }))?,
    //!     Err(CallError::Failed(_))
    //! ));
    //!
    //! // 3. Late answer meeting a newer edit: `rev1` finishes after `rev2` was typed.
    //! let _rev2 = rt.block_on(app.edit.ask(Edit("newer edit".into())))??;
    //! rt.block_on(app.done.ask(SaveDone { rev: rev1, ok: true }))??;
    //! assert_eq!(app.draft.get()?.unwrap().text, "newer edit");
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### Declining (native plugins)
    //!
    //! A group handler that cannot drop a message can decline its input while a target is full:
    //!
    //! ```
    //! use funga_stroma::{HandlerErr, In, Key, Message, Plugin, Runtime, Setup, SetupError, State, To};
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "dec/Relay@1", key = ())]
    //! struct RelayState(u64);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "dec/In@1", key = ())]
    //! struct Inbound(u64);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "dec/Out@1", key = ())]
    //! struct Outbound(u64);
    //!
    //! fn relay(m: In<Inbound>, st: &mut RelayState, out: To<Outbound>) -> Result<(), HandlerErr> {
    //!     out.send_or_decline(Outbound(m.into_inner().0))?;
    //!     st.0 += 1;
    //!     Ok(())
    //! }
    //!
    //! struct Relay { out: To<Outbound> }
    //! impl Plugin for Relay {
    //!     type Face = To<Inbound>;
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<To<Inbound>, SetupError> {
    //!         let st = s.state::<RelayState>(());
    //!         let inp = s.message::<Inbound>(());
    //!         s.group(st)
    //!             .on_with(inp, relay, self.out)
    //!             .declines_on(&self.out);
    //!         Ok(inp)
    //!     }
    //! }
    //!
    //! # let rt = Runtime::stepped(5);
    //! # struct Sink;
    //! # impl Plugin for Sink {
    //! #     type Face = To<Outbound>;
    //! #     fn build(self, _: Key, s: &mut Setup) -> Result<To<Outbound>, SetupError> {
    //! #         let o = s.message::<Outbound>(());
    //! #         s.actor(|_: In<Outbound>| (), o);
    //! #         Ok(o)
    //! #     }
    //! # }
    //! # let (_h1, out) = rt.add(Sink, ())?;
    //! # let (_h2, inp) = rt.add(Relay { out }, ())?;
    //! # inp.try_send(Inbound(1))?;
    //! # rt.run_until_settled(1_000);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! On `Full`, `send_or_decline` returns `Err(HandlerErr::Declined(..))`, rolling the handler
    //! back and leaving the input first in its queue until `out` has room. Decline before any
    //! `.await`ed `ask` (a handler that already ran an `ask` gets `Full` instead so it does not ask
    //! twice). A handler called by `out`'s own consumer cannot decline on `out` (deadlock) and gets
    //! `Full`; route through a private one-way message if needed. A declined input holds its own
    //! kind's queue; give unrelated traffic its own message kind.
    //!
    //! ### `forward`, `post`, and timeouts
    //!
    //! - `s.forward(&from, &to, map)` (native only): relays `from` to `to` in order, declining
    //!   when `to` is full. `map` may run again after a decline, so keep it pure.
    //! - `s.post(&to, max)?` (native only): returns a [`Post`](crate::Post) passed as
    //!   `Config<Post<M>>`. `post.send(m)?` commits with the handler and does not return `Full` while
    //!   under `max` (hitting `max` is a fault). A `Post` keeps its own FIFO order, with no order
    //!   relative to direct sends, tasks, or other posts; combine related notices as variants of one
    //!   message sent one way.
    //! - `ask_timeout` vs `ask_timeout_still_do`: `ask_timeout` drops the request if it has not
    //!   started before the deadline (`Err(CallError::Deadline)` — note the handler may still have
    //!   started right before the deadline). For work that must run even if the caller stops waiting
    //!   (close, flush, save), use `ask_timeout_still_do`.
    //!
    //! ### Handing a request on (native only)
    //!
    //! *This API is provisional and will change.*
    //!
    //! When a front-desk handler routes a request to one member of a family, awaiting `ask` inside
    //! the desk would stall all other callers behind a slow member. Instead, split the request with
    //! `m.into_parts()` and hand the reply duty on with `hand_on`:
    //!
    //! ```
    //! use funga_stroma::{HandedOn, HandlerErr, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, To, ToFamily};
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "desk/Lookup@1", key = (), reply = String)]
    //! struct Lookup { worker: String, arg: u32 }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "desk/WorkerLookup@1", key = String, reply = String)]
    //! struct WorkerLookup(u32);
    //!
    //! fn on_lookup(m: In<Lookup>, workers: ToFamily<WorkerLookup>) -> Result<HandedOn<String>, HandlerErr> {
    //!     let (req, asker) = m.into_parts();
    //!     if req.arg == 0 {
    //!         return Ok(HandedOn::answer("zero".into()));
    //!     }
    //!     workers.hand_on(req.worker, WorkerLookup(req.arg), asker)
    //! }
    //!
    //! fn on_worker(m: In<WorkerLookup>) -> Reply<String> {
    //!     Reply(format!("ok:{}", m.into_inner().0))
    //! }
    //!
    //! struct Desk;
    //! impl Plugin for Desk {
    //!     type Face = To<Lookup>;
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<To<Lookup>, SetupError> {
    //!         let w = s.message_in::<WorkerLookup>("w", "alpha".to_string());
    //!         s.actor(on_worker, w);
    //!         let workers = s.to_family_in::<WorkerLookup>("w");
    //!         let lookup = s.message::<Lookup>(());
    //!         s.actor(on_lookup, (lookup, workers));
    //!         Ok(lookup)
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(6);
    //! let (_h, lookup) = rt.add(Desk, ())?;
    //! assert_eq!(rt.block_on(lookup.ask(Lookup { worker: "alpha".into(), arg: 7 }))??, "ok:7");
    //! assert!(matches!(
    //!     rt.block_on(lookup.ask(Lookup { worker: "missing".into(), arg: 1 }))?,
    //!     Err(funga_stroma::CallError::Gone(_))
    //! ));
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! A family member that is still coming (its row is committed and its `for_each_serving` child is
    //! being mounted or restarts, or this very turn has put its row) behaves like a full mailbox:
    //! `try_send` and handler `ask` answer `Full`, `send_or_decline` (with `.declines_on(&fam)`)
    //! declines and wakes when the member appears, and tasks (`send`, `start_ask`, `ask`) wait
    //! until it appears or turns out not to come (`Gone`). A key that nobody serves or is about to
    //! serve answers `Gone` at once without leaving a slot behind; a family whose plugin or module
    //! has not started yet is `Gone`. Declare the families a child serves before it mounts
    //! with `s.for_each_serving(rows, &[&pings], build)`. A guest uses `try_send_dynamic` or `ask` because
    //! checking membership needs a host round trip. `hand_on` holds the waiting asker while the member is coming
    //! and leaves nothing behind if it never arrives. The member sees the desk as its sender (for
    //! grants); `ctx.try_asker_module_name()` names the original caller for logs or refusals. Long
    //! work can check `m.is_wanted()` and stop if the asker left.
}

/// 5. Watching, windows, and derived state.
pub mod watching {
    //! ```
    //! use funga_stroma::{
    //!     CallError, Dep, Face, FamilyRead, FamilySlot, In, Key, Message, Out, Plugin, RangeWatch,
    //!     Read, Reply, Runtime, Setup, SetupError, State, To, Window, prefix,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "watch_demo/Row@1", key = String)]
    //! struct Row(u32);
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "watch_demo/Bonus@1", key = ())]
    //! struct Bonus(u32);
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "watch_demo/Summary@1", key = ())]
    //! struct Summary {
    //!     keys: Vec<String>,
    //!     total: u32,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "watch_demo/PutRow@1", key = (), reply = Result<(), CallError>)]
    //! struct PutRow(String, u32);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "watch_demo/ReadKey@1", key = (), reply = Option<u32>)]
    //! struct ReadKey(String);
    //!
    //! fn put_row(m: In<PutRow>, rows: FamilySlot<Row>) -> Reply<Result<(), CallError>> {
    //!     let PutRow(k, v) = m.into_inner();
    //!     Reply(rows.put(k, Row(v)))
    //! }
    //!
    //! /// Derived state: re-runs when the `"a/"` tail window changes; reads `Bonus` without reacting to it.
    //! fn summarize(win: Window<Row>, bonus: Dep<Bonus>) -> Out<Summary> {
    //!     let keys = win.rows().iter().map(|(k, _)| k.clone()).collect();
    //!     let total = win.rows().iter().map(|(_, r)| r.0).sum::<u32>() + bonus.value().0;
    //!     Out(Summary { keys, total })
    //! }
    //!
    //! /// Ad-hoc lookup of a key learned from a message must be `async fn`.
    //! async fn read_key(m: In<ReadKey>, rows: FamilyRead<Row>) -> Reply<Option<u32>> {
    //!     let val = rows.get(m.into_inner().0).await.map(|r| r.0);
    //!     Reply(val)
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct ViewFace {
    //!     put: To<PutRow>,
    //!     read_key: To<ReadKey>,
    //!     summary: Read<Summary>,
    //!     rows: FamilyRead<Row>,
    //! }
    //!
    //! struct ViewPlugin;
    //!
    //! impl Plugin for ViewPlugin {
    //!     type Face = ViewFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<ViewFace, SetupError> {
    //!         let rows = s.family_slot::<Row>("rows");
    //!         let ro = rows.read_only();
    //!         let bonus = s.state_with((), Bonus(100));
    //!         let summary = s.state::<Summary>(());
    //!         let put = s.message::<PutRow>(());
    //!         let read = s.message::<ReadKey>(());
    //!
    //!         s.actor(put_row, (put, rows));
    //!         s.actor(read_key, (read, ro));
    //!
    //!         // Only the last 2 keys starting with `"a/"` wake `summarize`.
    //!         let win = s.window_tail_in(ro, prefix("a/"), 2);
    //!         s.actor_to(summarize, (win, bonus.read_only()), summary);
    //!
    //!         Ok(ViewFace {
    //!             put,
    //!             read_key: read,
    //!             summary: summary.read_only(),
    //!             rows: ro,
    //!         })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(7);
    //! let (_h, v) = rt.add(ViewPlugin, ())?;
    //! let mut rw: RangeWatch<Row> = v.rows.watch_range(..)?;
    //!
    //! for (k, val) in [("a/1", 1), ("a/2", 2), ("a/3", 3), ("b/9", 99)] {
    //!     rt.block_on(v.put.ask(PutRow(k.into(), val)))???;
    //! }
    //! rt.run_until_settled(1_000);
    //!
    //! assert_eq!(
    //!     v.summary.get()?,
    //!     Some(Summary {
    //!         keys: vec!["a/2".into(), "a/3".into()],
    //!         total: 105,
    //!     })
    //! );
    //! assert_eq!(rt.block_on(v.read_key.ask(ReadKey("b/9".into())))??, Some(99));
    //! let changes = rw.try_recv();
    //! assert!(!changes.missed() && changes.len() == 4);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### `Watch`, `Dep`, and `Out`
    //!
    //! - `Watch<S>` re-runs the handler whenever `S` changes to a non-equal value.
    //! - On the host, wire a `Read<S>` or `FamilyRead<S>` to `WatchOwner` to follow its owner.
    //!   The handler receives `Some(OwnerId)` after successful setup and `None` while there is no owner.
    //!   If the owner is replaced between runs, the handler sees the new identity.
    //! - `Dep<S>` reads the latest value of `S` without triggering runs.
    //! - `s.actor_to(f, wiring, out_slot)` writes `Out<T>` without reading the previous output back,
    //!   and suppresses downstream wakes when the new value equals the old one.
    //!
    //! ### Bounded windows over families
    //!
    //! Never scan a whole family to show a slice. Wire a reactive [`Window<S>`](crate::Window)
    //! (or [`WindowDep<S>`](crate::WindowDep) in a message handler, which delivers rows without
    //! triggering):
    //!
    //! - `s.window_tail(fam, n)` / `s.window_head(fam, n)` — last or first `n` rows in key order.
    //! - `s.window_tail_in(fam, prefix("a/"), n)` / `s.window_head_in(fam, range, n)` — bounded to
    //!   one sub-range; rows outside it do not wake the handler. Include the delimiter in `prefix`
    //!   (`"job-1/"`, not `"job-1"`, which also matches `"job-10"`). Request `n + 1` rows to learn
    //!   whether more exist.
    //! - `s.window_around(fam, cursor_read, max)` — cursor-driven window backed by a state of
    //!   [`WindowSpec<K>`](crate::WindowSpec) (`tail`, `head`, `around(anchor, before, after)`,
    //!   optionally narrowed with `.within(range)`).
    //! - `WatchFamily<S>` wakes on any change to the family and carries `FamilyRead<S>`.
    //!
    //! ### Async reads and `RangeWatch`
    //!
    //! When a key or bound arrives inside a message, read it asynchronously on `FamilyRead<S>`:
    //! `get`, `try_get`, `try_range_values_limited`, `try_range_values_after`, `range_values_before`.
    //! Always pass a limit; there is no synchronous family read on handlers:
    //!
    //! ```compile_fail,E0308
    //! use funga_stroma::{FamilyRead, State};
    //!
    //! #[derive(Clone, Default, State)]
    //! #[state(name = "bad/Row@1", key = String)]
    //! struct Row(u32);
    //!
    //! fn not_async(fam: FamilyRead<Row>) {
    //!     let _row: Option<Row> = fam.get("k1");
    //! }
    //! ```
    //!
    //! A group that maintains per-key derived data can hold a [`RangeWatch`](crate::RangeWatch)
    //! (`fam.watch_range(..)?`) in its `Local`, drain `try_recv()` at the start of each handler, and
    //! rebuild from `snapshot()` (or the live keys reported by `changes`) whenever `changes.missed()`
    //! is true.
}

/// 6. Plugins, faces, keys, and children of a family.
pub mod plugins {
    //! ```
    //! use funga_stroma::{
    //!     CallError, Face, FamilyRead, FamilySlot, In, Key, Message, Plugin, Read, Reply, Runtime,
    //!     Setup, SetupError, State, To, ToFamily,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "pool/WorkerSpec@1", key = String)]
    //! struct WorkerSpec {
    //!     factor: u32,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "pool/AddWorker@1", key = (), reply = Result<(), CallError>)]
    //! struct AddWorker {
    //!     name: String,
    //!     factor: u32,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "pool/Run@1", key = String, reply = u32)]
    //! struct Run(u32);
    //!
    //! fn on_add_worker(m: In<AddWorker>, specs: FamilySlot<WorkerSpec>) -> Reply<Result<(), CallError>> {
    //!     let req = m.into_inner();
    //!     Reply(specs.put(req.name, WorkerSpec { factor: req.factor }))
    //! }
    //!
    //! fn on_run(m: In<Run>, spec: funga_stroma::Dep<WorkerSpec>) -> Reply<u32> {
    //!     Reply(m.into_inner().0 * spec.value().factor)
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct PoolFace {
    //!     add_worker: To<AddWorker>,
    //!     run: ToFamily<Run>,
    //!     specs: FamilyRead<WorkerSpec>,
    //! }
    //!
    //! struct Pool;
    //!
    //! impl Plugin for Pool {
    //!     type Face = PoolFace;
    //!
    //!     fn build(self, key: Key, s: &mut Setup) -> Result<PoolFace, SetupError> {
    //!         let scope = key.clone();
    //!         let specs = s.family_slot::<WorkerSpec>(scope.clone());
    //!         let add_worker = s.message_in::<AddWorker>(scope.clone(), ());
    //!         s.actor(on_add_worker, (add_worker, specs));
    //!
    //!         // One child scope per live key in `specs`; torn down when the key is removed.
    //!         let child_scope = scope.clone();
    //!         let run = s.to_family_in::<Run>(scope);
    //!         s.for_each_serving(specs.read_only(), &[&run], move |name: String, spec_rd: Read<WorkerSpec>, sub: &mut Setup| {
    //!             // Key every child slot by `name` (never `()`) so siblings do not collide.
    //!             let run = sub.message_in::<Run>(&child_scope, name);
    //!             sub.actor(on_run, (run, spec_rd));
    //!             Ok(())
    //!         });
    //!
    //!         Ok(PoolFace {
    //!             add_worker,
    //!             run,
    //!             specs: specs.read_only(),
    //!         })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(8);
    //! let (_h, pool) = rt.add(Pool, "default")?;
    //! rt.block_on(pool.add_worker.ask(AddWorker {
    //!     name: "w1".into(),
    //!     factor: 3,
    //! }))???;
    //! rt.run_until_settled(1_000);
    //!
    //! assert_eq!(rt.block_on(pool.run.ask("w1", Run(7)))??, 21);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### Plugins and faces
    //!
    //! - Put configuration and handles from other plugins on the plugin struct; do all wiring in
    //!   `Plugin::build`.
    //! - Expose read-only views (`Read<S>`, `FamilyRead<S>`, `LogRead<S>`, `EventRead<E>`) and
    //!   command handles (`To<M>`, `ToFamily<M>`) on a `#[derive(Face)]`. Putting a writable
    //!   collection slot (`FamilySlot` or `LogSlot`) on a `Face` is rejected at compile time:
    //!
    //! ```compile_fail,E0277
    //! use funga_stroma::{Face, FamilySlot, State};
    //!
    //! #[derive(Clone, Default, State)]
    //! #[state(name = "bad/Row@1", key = String)]
    //! struct Row(u32);
    //!
    //! #[derive(Clone, Face)]
    //! struct BadFace {
    //!     rows: FamilySlot<Row>,
    //! }
    //! ```
    //!
    //! ### Keys and scoping
    //!
    //! A slot declared with key `()` has one instance in the entire runtime. Mounting a plugin
    //! twice with `s.message::<M>(())` fails setup on the second mount. Use the `key` passed to
    //! `build` (via `s.state::<S>(key)`, `s.message_in::<M>(&scope, key)`, `s.family_slot::<S>(&scope)`,
    //! `s.to_family_in::<M>(&scope)`, or `s.private_message` / `s.private_state` for internal slots).
    //!
    //! ### `add`, `mount`, `for_each_in`, and wrappers
    //!
    //! - `s.add(child, key)?` ties the child's lifetime to its parent plugin and returns `Child::Face`.
    //! - `s.mount(child, key)?` (and top-level `rt.add(plugin, key)?`) returns `(PluginHandle, Face)`
    //!   so you can remove it early with `handle.remove()` or `rt.remove(handle)`.
    //! - `s.for_each_in(fam_read, |k, item_read, sub| { .. })` builds a child scope when `k` enters
    //!   the family and tears it down when `k` leaves. Teardown happens asynchronously after the
    //!   removal commits, so check permissions or fences where actions run rather than assuming the
    //!   child stopped synchronously.
    //! - Wrap CPU-heavy native plugins with `s.add(LongWork(HeavyPlugin), key)?` so they run on the
    //!   runtime's long-work workers (`Runtime::builder().long_work_workers(n)`).
    //! - Call `s.bind_grants_module("mod-name")` in a native plugin's `build` when that plugin
    //!   (including its native tasks and drops) should send under a module's grants instead of the
    //!   host's unrestricted identity.
    //!
    //! ### A run is not its name
    //!
    //! `for_each_in` watches key presence, not row contents. If a handler removes key `"job"` and
    //! another handler inserts a fresh `"job"` before the watcher samples, the watcher sees `"job"`
    //! still present: the old child scope stays mounted and only sees a state update on `item_read`.
    //!
    //! When a user-facing name can be reused for distinct runs (processes, terminals, sessions),
    //! give each run its own monotonic `u64` id as the watched family's key and map names to the
    //! current id in the registry — or remove the key and wait for teardown before inserting the
    //! name again.
    //!
    //! ### Draining a per-run mailbox (native only)
    //!
    //! When a registry hands callers on to a per-run child via `hand_on`, avoid keeping a manual
    //! counter of in-flight waiters: if a caller hits `ask_timeout` or a handler fails before
    //! decrementing, the count leaks and teardown hangs. Instead, give each run one FIFO mailbox,
    //! reject new `hand_on` calls once the run is closing, and send one `Drain` sentinel behind the
    //! queued work on that same mailbox:
    //!
    //! ```
    //! use funga_stroma::{
    //!     CallError, Face, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Read, Reply,
    //!     Runtime, Setup, SetupError, State, To, ToFamily,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "drain/RunRow@1", key = u64)]
    //! struct RunRow { active: bool }
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "drain/Registry@1", key = ())]
    //! struct Registry { current: Option<u64>, next_id: u64, drained: Vec<u64> }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "drain/Start@1", key = (), reply = u64)]
    //! struct Start;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "drain/Work@1", key = (), reply = String)]
    //! struct Work(String);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "drain/Stop@1", key = (), reply = ())]
    //! struct Stop;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "drain/RunCmd@1", key = u64, reply = String)]
    //! enum RunCmd { Work(String), Drain }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "drain/Drained@1", key = (), reply = ())]
    //! struct Drained(u64);
    //!
    //! fn on_start(_: In<Start>, reg: &mut Registry, runs: FamilySlot<RunRow>) -> Result<Reply<u64>, HandlerErr> {
    //!     reg.next_id += 1;
    //!     let id = reg.next_id;
    //!     runs.put(id, RunRow { active: true })?;
    //!     reg.current = Some(id);
    //!     Ok(Reply(id))
    //! }
    //!
    //! fn on_work(m: In<Work>, reg: &Registry, cmds: ToFamily<RunCmd>) -> Result<HandedOn<String>, HandlerErr> {
    //!     let (req, asker) = m.into_parts();
    //!     let Some(id) = reg.current else {
    //!         return Err(HandlerErr::Text("no active run".into()));
    //!     };
    //!     cmds.hand_on(id, RunCmd::Work(req.0), asker)
    //! }
    //!
    //! fn on_stop(_: In<Stop>, reg: &mut Registry, cmds: ToFamily<RunCmd>) -> Result<Reply<()>, HandlerErr> {
    //!     // Stop admitting new `hand_on` calls first, then place one `Drain` behind queued work.
    //!     if let Some(id) = reg.current.take() {
    //!         cmds.try_send(id, RunCmd::Drain)?;
    //!     }
    //!     Ok(Reply(()))
    //! }
    //!
    //! fn on_drained(m: In<Drained>, reg: &mut Registry, runs: FamilySlot<RunRow>) -> Result<(), HandlerErr> {
    //!     let id = m.into_inner().0;
    //!     runs.remove(id)?;
    //!     reg.drained.push(id);
    //!     Ok(())
    //! }
    //!
    //! fn on_run_cmd(m: In<RunCmd>, run_id: funga_stroma::Config<u64>, drained: To<Drained>) -> Result<Reply<String>, HandlerErr> {
    //!     match m.into_inner() {
    //!         RunCmd::Work(s) => Ok(Reply(format!("run#{}:{s}", *run_id))),
    //!         RunCmd::Drain => {
    //!             // FIFO order guarantees every earlier handed-on `Work` has already completed.
    //!             drained.try_send(Drained(*run_id))?;
    //!             Ok(Reply(String::new()))
    //!         }
    //!     }
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct RunnerFace { reg: Read<Registry>, start: To<Start>, work: To<Work>, stop: To<Stop> }
    //!
    //! struct Runner;
    //! impl Plugin for Runner {
    //!     type Face = RunnerFace;
    //!     fn build(self, key: Key, s: &mut Setup) -> Result<RunnerFace, SetupError> {
    //!         let reg = s.state::<Registry>(());
    //!         let runs = s.family_slot::<RunRow>(key.clone());
    //!         let start = s.message::<Start>(());
    //!         let work = s.message::<Work>(());
    //!         let stop = s.message::<Stop>(());
    //!         let drained = s.private_message::<Drained>(());
    //!         let cmds = s.to_family_in::<RunCmd>(key.clone());
    //!
    //!         s.group(reg)
    //!             .on_with(start, on_start, runs.clone())
    //!             .on_with(work, on_work, cmds.clone())
    //!             .on_with(stop, on_stop, cmds)
    //!             .on_with(drained, on_drained, runs.clone());
    //!
    //!         let scope = key;
    //!         s.for_each_serving(runs.read_only(), &[&cmds], move |id: u64, _row: Read<RunRow>, sub: &mut Setup| {
    //!             let mb = sub.message_in::<RunCmd>(&scope, id);
    //!             sub.actor(on_run_cmd, (mb, id, drained));
    //!             Ok(())
    //!         });
    //!
    //!         Ok(RunnerFace { reg: reg.read_only(), start, work, stop })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(11);
    //! let (_h, app) = rt.add(Runner, "r")?;
    //! let id = rt.block_on(app.start.ask(Start))??;
    //! rt.run_until_settled(1_000);
    //!
    //! assert_eq!(rt.block_on(app.work.ask(Work("hi".into())))??, format!("run#{id}:hi"));
    //! rt.block_on(app.stop.ask(Stop))??;
    //! // Calls after `Stop` are rejected immediately while queued work finishes before `Drain`.
    //! assert!(matches!(rt.block_on(app.work.ask(Work("late".into())))?, Err(CallError::Failed(_))));
    //! rt.run_until_settled(1_000);
    //! assert_eq!(app.reg.get()?.unwrap().drained, vec![id]);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
}

/// 7. Time.
pub mod time {
    //! ```
    //! use std::time::Duration;
    //! use funga_stroma::{Face, In, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To};
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "timer_demo/ClockState@1", key = ())]
    //! struct ClockState {
    //!     ticks: u32,
    //!     flushes: u32,
    //!     deadline_ns: u64,
    //!     last_wall_ms: i64,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "timer_demo/Tick@1", key = ())]
    //! struct Tick;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "timer_demo/Touch@1", key = ())]
    //! struct Touch;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "timer_demo/Flush@1", key = ())]
    //! struct Flush;
    //!
    //! fn on_tick(_: In<Tick>, st: &mut ClockState) {
    //!     st.ticks += 1;
    //!     st.last_wall_ms = funga_stroma::wall_now_ms();
    //! }
    //!
    //! /// Re-arming `"flush"` replaces any pending timer with the same name.
    //! fn on_touch(_: In<Touch>, st: &mut ClockState, flush: To<Flush>) -> Result<(), funga_stroma::CallError> {
    //!     let delay = Duration::from_millis(200);
    //!     st.deadline_ns = funga_stroma::now_ns().saturating_add(delay.as_nanos() as u64);
    //!     funga_stroma::after("flush", delay, flush, Flush)
    //! }
    //!
    //! /// Check the stored deadline in case an older timer fired into the queue before re-arming.
    //! fn on_flush(_: In<Flush>, st: &mut ClockState) {
    //!     if funga_stroma::now_ns() >= st.deadline_ns {
    //!         st.flushes += 1;
    //!     }
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct TimerFace {
    //!     state: Read<ClockState>,
    //!     touch: To<Touch>,
    //! }
    //!
    //! struct TimerDemo;
    //!
    //! impl Plugin for TimerDemo {
    //!     type Face = TimerFace;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<TimerFace, SetupError> {
    //!         let state = s.state::<ClockState>(());
    //!         let tick = s.private_message::<Tick>(());
    //!         let touch = s.message::<Touch>(());
    //!         let flush = s.private_message::<Flush>(());
    //!
    //!         s.group(state)
    //!             .on(tick, on_tick)
    //!             .on_with(touch, on_touch, flush)
    //!             .on(flush, on_flush);
    //!         s.every(Duration::from_millis(100), tick, Tick);
    //!
    //!         Ok(TimerFace {
    //!             state: state.read_only(),
    //!             touch,
    //!         })
    //!     }
    //! }
    //!
    //! let rt = Runtime::stepped(9);
    //! rt.set_wall_now_ms(1_700_000_000_000);
    //! let (_h, demo) = rt.add(TimerDemo, ())?;
    //!
    //! demo.touch.try_send(Touch)?;
    //! rt.run_until_settled(1_000);
    //! assert_eq!(rt.pending_oneshot_timers(), 1);
    //! assert_eq!(rt.pending_periodic_timers(), 1);
    //!
    //! // Touch again at +100 ms: replaces the 200 ms `"flush"` deadline with +300 ms.
    //! rt.advance_by(Duration::from_millis(100), 1_000);
    //! demo.touch.try_send(Touch)?;
    //! rt.advance_by(Duration::from_millis(100), 1_000);
    //! assert_eq!(demo.state.get()?.unwrap().flushes, 0);
    //!
    //! // At +300 ms the replaced timer fires once.
    //! rt.advance_by(Duration::from_millis(100), 1_000);
    //! let st = demo.state.get()?.unwrap();
    //! assert_eq!(st.flushes, 1);
    //! assert_eq!(st.ticks, 3);
    //! assert_eq!(st.last_wall_ms, 1_700_000_000_300);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### Two clocks, frozen per handler
    //!
    //! - Monotonic ([`now_ns`](crate::now_ns) / [`try_now_ns`](crate::try_now_ns)): never goes
    //!   backwards; use it for timeouts, ages, and deadlines.
    //! - Wall ([`wall_now_ns`](crate::wall_now_ns) / [`wall_now_ms`](crate::wall_now_ms) /
    //!   [`try_wall_now_ns`](crate::try_wall_now_ns)): time of day since the Unix epoch; may jump
    //!   forward or backward without affecting timers.
    //! - Inside a handler, clock readings stay fixed at the time the handler began. Measure work
    //!   across handlers or from outside.
    //!
    //! ### Timers and `sleep`
    //!
    //! - `s.every(period, target, msg)`: periodic tick (`TimerClass::Periodic`). Stepped tests
    //!   settle cleanly without firing it forever. Cancels when the plugin is removed.
    //! - `s.after(delay, target, msg)?`: one-shot timer scheduled during `build`.
    //! - `funga_stroma::after(name, delay, target, msg)?` and
    //!   [`cancel_timer`](crate::cancel_timer): named one-shot timer staged with the handler's
    //!   commit. Re-arming the same `name` replaces the pending timer. Pending named timers survive
    //!   in-place module restarts and swaps (and are removed on unload), while an already-fired
    //!   message stays in the queue — always check a deadline in state if you re-arm.
    //! - `sleep(d).await` / `sleep_periodic(d).await`: allowed only in stateless `async fn`
    //!   actors or native tasks that hold no uncommitted state or staged sends. A group handler
    //!   always holds its staged state copy, so awaiting `sleep` inside a group handler fails and
    //!   increments [`Runtime::uncommitted_timer_wait_errors`](crate::Runtime::uncommitted_timer_wait_errors).
    //! - Stay quiet at rest: avoid `s.every` for polling when nothing is happening. Wake work on
    //!   messages or watches, or arm a named `after` only while work is pending.
}

/// 8. Tests: the stepped runtime, its clock, seeds, and crash sweeps.
pub mod testing {
    //! ```
    //! use std::sync::atomic::Ordering;
    //! use funga_stroma::{
    //!     AwaitPoint, CrashRestartMode, Face, In, Key, Message, Plugin, Read, Reply, Runtime, Setup,
    //!     SetupError, State, To, crash_sweep_await_points,
    //! };
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "sweep_demo/Count@1", key = ())]
    //! struct Count(u64);
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "sweep_demo/Bump@1", key = (), reply = u64)]
    //! struct Bump;
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "sweep_demo/DoStep@1", key = (), reply = u64)]
    //! struct DoStep;
    //!
    //! fn on_bump(_: In<Bump>, c: &mut Count) -> Reply<u64> {
    //!     c.0 += 1;
    //!     Reply(c.0)
    //! }
    //!
    //! async fn on_step(_: In<DoStep>, bump: To<Bump>) -> Result<Reply<u64>, funga_stroma::CallError> {
    //!     let n = bump.ask(Bump).await?;
    //!     Ok(Reply(n))
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! struct AppFace {
    //!     count: Read<Count>,
    //!     step: To<DoStep>,
    //! }
    //!
    //! struct App;
    //! impl Plugin for App {
    //!     type Face = AppFace;
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<AppFace, SetupError> {
    //!         let count = s.state::<Count>(());
    //!         let bump = s.private_message::<Bump>(());
    //!         let step = s.message::<DoStep>(());
    //!         s.group(count).on(bump, on_bump);
    //!         s.actor(on_step, (step, bump));
    //!         Ok(AppFace {
    //!             count: count.read_only(),
    //!             step,
    //!         })
    //!     }
    //! }
    //!
    //! // 1. Run across several seeds and check runtime invariants at the end of each run.
    //! for seed in [11, 22, 33] {
    //!     let rt = Runtime::stepped(seed);
    //!     let (_h, app) = rt.add(App, ())?;
    //!     rt.jump_wall_by_ms(5_000);
    //!     assert_eq!(rt.block_on(app.step.ask(DoStep))??, 1);
    //!     let outcome = rt.run_until_settled(1_000);
    //!     assert!(outcome.is_settled());
    //!     assert!(rt.state_faults().is_empty());
    //!     assert!(rt.check_invariants().is_empty());
    //! }
    //!
    //! // 2. Crash-sweep every await point reached by `DoStep`.
    //! let report = crash_sweep_await_points(
    //!     "",
    //!     || -> Result<Vec<AwaitPoint>, String> {
    //!         let rt = Runtime::stepped(44);
    //!         let (_h, app) = rt.add(App, ()).map_err(|e| e.to_string())?;
    //!         rt.clear_await_points();
    //!         let _ = rt.block_on(app.step.ask(DoStep));
    //!         Ok(rt.await_points())
    //!     },
    //!     |_mode: CrashRestartMode, _idx, hook, fired| {
    //!         let rt = Runtime::stepped(44);
    //!         let (_h, app) = rt.add(App, ()).map_err(|e| e.to_string())?;
    //!         rt.set_await_hook(hook);
    //!         let _ = rt.block_on(app.step.ask(DoStep));
    //!         if !fired.load(Ordering::SeqCst) {
    //!             return Err("await hook did not fire".into());
    //!         }
    //!         rt.clear_await_hook();
    //!         assert!(rt.check_invariants().is_empty());
    //!         Ok(())
    //!     },
    //! )?;
    //! assert!(!report.discovered_indices.is_empty() && report.all_crashed());
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### The stepped runtime
    //!
    //! `Runtime::stepped(seed)` runs the exact same plugins on one thread with a deterministic
    //! schedule, RNG, and virtual clock:
    //!
    //! - `rt.run_until_settled(budget)` drives ready work until quiescent and returns a
    //!   [`SettleOutcome`](crate::SettleOutcome) reporting `pending_oneshot_timers` and
    //!   `pending_periodic_timers`.
    //! - `rt.advance_by(dt, budget)` and `rt.advance_to_next_timer(budget)` move virtual monotonic
    //!   time forward and run due timers. `rt.set_wall_now_ms` / `rt.jump_wall_by_ms` move wall time
    //!   independently without disturbing monotonic timers.
    //! - Seeds: one seed tests one interleaving, and even adding a slot changes that schedule.
    //!   Assert properties that hold for every valid order, and run several seeds.
    //!
    //! ### Crash sweeps and invariants
    //!
    //! - [`crash_sweep_await_points`](crate::crash_sweep_await_points) records every await point hit
    //!   by `discover`, then re-runs `run_case` crashing at each await index under both
    //!   `CrashRestartMode::ModRestart` (in-place restart, host state kept) and
    //!   `CrashRestartMode::ColdRestart` (fresh runtime from persistent storage). It only covers
    //!   branches your `discover` workload reaches, so drive error paths too.
    //! - Check `rt.state_faults()` (detects states that do not round-trip identically through their
    //!   codec) and `rt.check_invariants()` at the end of tests.
    //! - Stepped runs execute on one thread and cannot expose real multi-thread races. Test paths
    //!   that touch sockets, processes, or multiple workers on `Runtime::builder().build()` too.
}

/// 9. Modules: the same plugin as WebAssembly.
pub mod modules {
    //! ```
    //! # // guide:module:start
    //! use funga_stroma::{Face, In, Key, Message, Opt, Plugin, Read, Reply, Setup, SetupError, State, To};
    //!
    //! /// `$module/` is replaced by the loaded module instance name, so one `.wasm` binary can load twice.
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "$module/Counter@1", key = ())]
    //! pub struct Counter {
    //!     pub value: u64,
    //!     pub restarted: bool,
    //! }
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "$module/Step@1", key = (), reply = u64)]
    //! pub struct Step(pub u64);
    //!
    //! #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    //! #[state(name = "bonus/Bonus@1", key = ())]
    //! pub struct Bonus(pub u64);
    //!
    //! fn on_step(m: In<Step>, c: &mut Counter, bonus: Opt<Bonus>) -> Reply<u64> {
    //!     let extra = bonus.value().map_or(0, |b| b.0);
    //!     c.value += m.into_inner().0 + extra;
    //!     Reply(c.value)
    //! }
    //!
    //! #[derive(Clone, Face)]
    //! pub struct CounterFace {
    //!     pub counter: Read<Counter>,
    //!     pub step: To<Step>,
    //! }
    //!
    //! pub fn wire(s: &mut Setup) -> CounterFace {
    //!     let counter = s.state_with(
    //!         (),
    //!         Counter {
    //!             value: 0,
    //!             restarted: s.was_restarted(),
    //!         },
    //!     );
    //!     let step = s.message::<Step>(());
    //!     let bonus = s.import_optional_state::<Bonus>(());
    //!     s.group(counter).on_with(step, on_step, bonus);
    //!     CounterFace {
    //!         counter: counter.read_only(),
    //!         step,
    //!     }
    //! }
    //!
    //! // Native plugin entry:
    //! pub struct CounterPlugin;
    //! impl Plugin for CounterPlugin {
    //!     type Face = CounterFace;
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<CounterFace, SetupError> {
    //!         Ok(wire(s))
    //!     }
    //! }
    //!
    //! // WebAssembly module entry (compiles on `wasm32-unknown-unknown` from the same `wire`):
    //! #[funga_stroma::module(
    //!     name = "counter",
    //!     version = "1.0.0",
    //!     description = "Adds incoming steps and an optional bonus.",
    //!     exports = [Counter, Step],
    //!     needs = [opt_read(Bonus)],
    //! )]
    //! fn entry(s: &mut Setup) {
    //!     let _ = wire(s);
    //! }
    //! # // guide:module:end
    //!
    //! // Running the shared wiring natively in a stepped test:
    //! let rt = funga_stroma::Runtime::stepped(10);
    //! let (_h, face) = rt.add(CounterPlugin, ())?;
    //! assert_eq!(rt.block_on(face.step.ask(Step(5)))??, 5);
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! ### Building and loading a module
    //!
    //! Create the module crate, add `funga-stroma`, and build it as both `cdylib` (for WebAssembly)
    //! and `rlib` (so the host and native tests can share `Bonus`, `Counter`, and `Step` directly,
    //! or place those types in a small shared crate of their own):
    //!
    //! ```text
    //! cargo new --lib example-counter
    //! cd example-counter
    //! cargo add funga-stroma
    //! ```
    //!
    //! In `Cargo.toml`:
    //!
    //! ```text
    //! [lib]
    //! crate-type = ["cdylib", "rlib"]
    //! ```
    //!
    //! Build it for WebAssembly:
    //!
    //! ```text
    //! rustup target add wasm32-unknown-unknown
    //! cargo build --release --target wasm32-unknown-unknown
    //! ```
    //!
    //! Load `target/wasm32-unknown-unknown/release/example_counter.wasm` from a host binary
    //! (`cargo add funga-stroma funga-stroma-host`, plus a path dependency on `example-counter` for
    //! the shared types). Both the module above and the host code below are built and tested in
    //! `modules/counter` and `checks/modules/tests/guide.rs`:
    //!
    //! ```ignore
    //! # // guide:host:start
    //! use example_counter::{Bonus, Step};
    //! use funga_stroma::{Key, Plugin, Runtime, Setup, SetupError};
    //! use funga_stroma_host::Host;
    //! use std::path::Path;
    //! use std::time::Duration;
    //!
    //! struct BonusSource;
    //! impl Plugin for BonusSource {
    //!     type Face = ();
    //!     fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
    //!         s.state_with((), Bonus(10));
    //!         Ok(())
    //!     }
    //! }
    //!
    //! fn run_counter(wasm_path: &Path) -> Result<u64, Box<dyn std::error::Error>> {
    //!     let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    //!     let (_h_bonus, ()) = rt.add(BonusSource, ())?;
    //!
    //!     let host = Host::attach(&rt)?;
    //!     host.grants().allow_state::<Bonus>("counter", "host")?;
    //!     let counter = host
    //!         .load_file(wasm_path)
    //!         .name("counter")
    //!         .start(Duration::from_secs(10))?;
    //!     let total = rt.block_on(counter.ask(Step(5)))??;
    //!     println!("{total}");
    //!
    //!     counter.unload(Duration::from_secs(5))?;
    //!     let end = rt.end_watch();
    //!     drop(rt);
    //!     end.wait(Duration::from_secs(5));
    //!     Ok(total)
    //! }
    //! # // guide:host:end
    //!
    //! fn main() -> Result<(), Box<dyn std::error::Error>> {
    //!     run_counter(Path::new("target/wasm32-unknown-unknown/release/example_counter.wasm"))?;
    //!     Ok(())
    //! }
    //! ```
    //!
    //! When the module is loaded with `.name("counter")`, the loader replaces `$module/` in
    //! `"$module/Step@1"` and `"$module/Counter@1"` with `"counter/"`. The loaded handle resolves
    //! `$module/` for you in `counter.ask(Step(5))`, `counter.try_send(...)`, and
    //! `counter.read::<Counter>()` (or `.at(&key)` for keyed slots); a native host plugin wiring
    //! the same module inside `build` calls `s.import_message_from::<Step>("counter", ())` or
    //! `s.import_state_from::<Counter>("counter", ())`. Use `allow_state::<S>` and
    //! `allow_call::<M>` for fixed-prefix host kinds, and `host.grants().to(m)` / `.revoke_from(m)`
    //! with `.from_module(exporter)`, `.key(&k)`, `.rate(r)`, `.clock()`, or `.random()` for
    //! everything else.
    //!
    //! `Host::attach` starts with strict defaults: untrusted engine and resource limits
    //! (per-turn fuel and wall-time caps, strict 16 MiB linear-memory ceiling, bounded logging) and
    //! nothing granted by default — not even clock, random, or `export_open`. To customize the
    //! engine, execution arrangement, permission policy, limits (`LoadOpts::untrusted(...)`), load
    //! from bytes, or start asynchronously inside a runtime, use `Host::builder(&rt)` or drop down
    //! to the lower-level `module::Host`, `wt::WtConfig`, and `manager::Arrangement` APIs in
    //! [`funga-stroma-host`](https://docs.rs/funga-stroma-host).
    //!
    //! ### Declaring exports and needs
    //!
    //! Build the crate for `wasm32-unknown-unknown` and load the `.wasm` file with
    //! `funga-stroma-host`. The `#[funga_stroma::module(...)]` header tells the host what the module
    //! is and what it requires before running a single instruction:
    //!
    //! - `description`: one line read by whoever approves grants.
    //! - `exports` (requires a grant to read/call) vs `export_open` (readable by any module
    //!   without a grant — use only for public facts, never commands or private data) vs
    //!   `export_dynamic` (keyed families).
    //! - Required needs (`read("inst", S)`, `call("inst", M)`, `clock`, `random`): the module
    //!   waits until all required needs are granted, pauses if one is revoked live, and resumes when
    //!   re-granted.
    //! - Optional needs (`opt_read("inst", S)`, `opt_call("inst", M)`, `opt_clock`, `opt_random`):
    //!   never block start. Wire optional reads with `s.import_optional_state_from` into
    //!   [`OptWatch<S>`](crate::OptWatch) (reactive, or `.on_opt_state` on a group) or
    //!   [`Opt<S>`](crate::Opt) (passive read alongside `In<M>`); binding plain `Watch<S>` or
    //!   `Dep<S>` to an optional need fails setup. On revoke they deliver `None` once. `opt_call`
    //!   returns `Err(CallError::Refused(..))`. Under `opt_clock`, call
    //!   [`try_now_ns`](crate::try_now_ns) / [`try_wall_now_ns`](crate::try_wall_now_ns) — calling
    //!   plain `now_ns()` without required `clock` fails setup.
    //! - Grants survive in-place restart and live swap, and end at unload.
    //!
    //! ### Restart, swap, logging, and halting
    //!
    //! - Host-owned state, families, and pending named [`after`](crate::after) timers survive
    //!   in-place restart and live swap; `Local` and module linear memory reset. Check
    //!   [`was_restarted`](crate::was_restarted) (or `s.was_restarted()`) to distinguish a cold load
    //!   from a restart or swap.
    //! - [`halt_failed`](crate::halt_failed) stops a module cleanly as `Failed` without entering a
    //!   crash-restart loop (for example, on corrupt persisted records).
    //! - [`log`](crate::log) requires no grant and is bounded by the host's log budget.
    //!
    //! ### What a module cannot do
    //!
    //! - No direct OS access (files, sockets, threads, or system clock) except through granted slots.
    //! - No [`at_commit`](crate::at_commit) (returns an error; send a message instead).
    //! - No `declines_on` / `send_or_decline` (`declines_on` fails module setup; `send_or_decline`
    //!   returns `Full`). Buffer bounded retry work in state and retry from a named [`after`](crate::after) timer.
    //! - No custom receiver limits or waiting for admission with `send` or `start_ask`.
    //! - No `hand_on`, `s.forward`, `s.post`, or `s.native_tasks()`.
    //! - No `#[moved]` message fields across the WASM boundary.
}

/// 10. Ending a program.
pub mod ending {
    //! ```
    //! use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    //! use std::time::Duration;
    //! use funga_stroma::{In, Key, Local, Message, Plugin, Reply, Runtime, Setup, SetupError, To, local_with};
    //!
    //! #[derive(Debug, Clone, Message)]
    //! #[message(name = "end_demo/PrepareStop@1", key = (), reply = ())]
    //! struct PrepareStop;
    //!
    //! // outside the runtime: host reads this flag after drop(rt) to verify teardown dropped `Guard`
    //! #[derive(Clone, Default)]
    //! struct DropFlag(Arc<AtomicBool>);
    //!
    //! struct Guard(DropFlag);
    //! impl Drop for Guard {
    //!     fn drop(&mut self) {
    //!         self.0.0.store(true, Ordering::SeqCst);
    //!     }
    //! }
    //!
    //! fn on_prepare_stop(_: In<PrepareStop>, _g: Local<Guard>) -> Reply<()> {
    //!     // Tell peers or flush while the runtime is still up.
    //!     Reply(())
    //! }
    //!
    //! struct Worker {
    //!     rt: Runtime,
    //!     dropped: DropFlag,
    //! }
    //!
    //! impl Plugin for Worker {
    //!     type Face = To<PrepareStop>;
    //!
    //!     fn build(self, _key: Key, s: &mut Setup) -> Result<To<PrepareStop>, SetupError> {
    //!         let stop = s.message::<PrepareStop>(());
    //!         let dropped = self.dropped.clone();
    //!         s.actor(on_prepare_stop, (stop, local_with(move || Guard(dropped.clone()))));
    //!
    //!         // Keep `rt.for_inside()` inside tasks or actors so they do not hold the runtime open.
    //!         let inside = self.rt.for_inside();
    //!         s.native_tasks()
    //!             .spawn("idle", async move {
    //!                 let _keep_inside = inside;
    //!                 std::future::pending::<()>().await;
    //!             })
    //!             .map_err(|e| SetupError::new("idle", format!("{e:?}"), "enable native workers"))?;
    //!
    //!         Ok(stop)
    //!     }
    //! }
    //!
    //! let rt = Runtime::builder().native_workers(2).build();
    //! let dropped = DropFlag::default();
    //! let (_h, stop) = rt.add(
    //!     Worker {
    //!         rt: rt.for_inside(),
    //!         dropped: dropped.clone(),
    //!     },
    //!     (),
    //! )?;
    //!
    //! // Notify plugins while the runtime is still running, then drop `rt` and wait for shutdown.
    //! rt.block_on(stop.ask(PrepareStop))??;
    //! let end = rt.end_watch();
    //! drop(rt);
    //! assert!(end.wait(Duration::from_secs(5)));
    //! assert!(end.has_ended());
    //! assert!(dropped.0.load(Ordering::SeqCst));
    //! # Ok::<(), Box<dyn std::error::Error>>(())
    //! ```
    //!
    //! - A [`Runtime`](crate::Runtime) begins shutting down when its last outside handle is
    //!   dropped. Every `rt.clone()` counts as an outside handle; anything stored inside a plugin,
    //!   actor, or native task must come from [`rt.for_inside()`](crate::Runtime::for_inside), or
    //!   shutdown will never start.
    //! - Neither `drop(rt)` nor `rt.shutdown()` waits for worker threads to finish. To wait before
    //!   `main` returns, call `let end = rt.end_watch(); drop(rt); end.wait(limit)`.
    //! - To remove one plugin while the runtime keeps running, call `rt.remove(handle)` (or
    //!   `handle.remove()`).
    //! - When shutdown runs, native tasks are dropped at their `.await` point with no extra turn,
    //!   and in a capture's `Drop` no tasks run and any `ask` returns `Gone` or `Stopped`. If other
    //!   plugins or remote peers must be notified before exit, send a stop request and wait for its
    //!   reply before dropping `rt`.
}

/// 11. Where things go wrong first.
pub mod pitfalls {
    //! Ten common mistakes, why they happen, and how to fix them:
    //!
    //! 1. Second plugin or `for_each_in` child fails setup — a slot declared with key `()` is
    //!    unique in the runtime — key per-instance slots with `key`, `message_in`/`family_slot` with
    //!    a scope, or `private_message`/`private_state`.
    //! 2. Handler sends return `Full` or messages vanish — `try_send` never waits inside a
    //!    handler, and one handler can hold at most 25% of a target's queue — handle `Full`, batch
    //!    items into one message, use `declines_on`/`send_or_decline`, `s.forward`, `s.post`, or
    //!    wait in a native task.
    //! 3. `sleep` inside a group handler fails — group handlers hold an uncommitted staged copy
    //!    of state, and waiting on a timer with uncommitted writes is refused — arm
    //!    [`after`](crate::after) and return, or sleep in a separate stateless `async fn` actor.
    //! 4. `Local<T>` holds stale data after an error or is empty after restart — `Local` is
    //!    outside atomic rollback and cleared on crash/restart/swap — mutate `Local` last, keep only
    //!    caches in it, and rebuild when empty.
    //! 5. Watcher never fires, or `state_faults()` flags a state — publishing an equal value is
    //!    not a change, and non-serializable fields (cells, locks, handles) do not round-trip —
    //!    keep plain data in `State` and move native handles into `Local`, `Config`, or `#[moved]`
    //!    message fields.
    //! 6. `Result<Reply<T>, AppErr>` fails to compile for `reply = Result<T, AppErr>` — returning
    //!    `Err` from a handler means rollback (`CallError::Failed`), not a normal reply — return
    //!    `Reply(Ok(..))` or `Reply(Err(..))` to commit an application error.
    //! 7. `ToFamily::try_send` or handler `ToFamily::ask` answers `Full` or `Gone` — a member that
    //!    is still coming answers `Full` (like a full mailbox), and a key nobody serves or is about
    //!    to serve answers `Gone` without leaving a placeholder slot behind — wait from a task
    //!    (`send`, `start_ask`, `ask`), decline with `.declines_on(&fam)`, route through `hand_on`,
    //!    or watch state / `WatchOwner` for a plugin or module that has not started yet.
    //! 8. Program hangs on exit after `drop(rt)` — a task, actor, or plugin captured an outside
    //!    `Runtime` clone instead of `rt.for_inside()` — pass `rt.for_inside()` everywhere inside
    //!    the runtime, drop outside handles, and wait on `rt.end_watch().wait(limit)`.
    //! 9. Messages arrive out of order across an `ask`, lock, or `Post` — `try_send` leaves at commit
    //!    (after locks drop and after any `ask` in the same handler), and `Post` has no order with
    //!    other paths — `ask` both in sequence, carry variants on one path, or include a sequence
    //!    number.
    //! 10. Stepped timers never fire, or two `now_ns()` calls in one handler are equal — virtual
    //!     time only moves on `advance_by`/`advance_to_next_timer`, and clock readings stay frozen
    //!     for the duration of a handler — advance virtual time in tests and measure durations
    //!     across handlers.
}
