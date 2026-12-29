# Unreleased

- A handler group can now own two state slots at once: `s.group((a, b))`, natively and in WebAssembly modules. Each handler borrows the two states right after its trigger in any of the four `&`/`&mut` combinations. Both states commit together on `Ok`, roll back together on `Err`, and keep their last committed values on a crash. A turn that changes only one state does not wake watchers of the other, and a downstream handler watching both sees both new values in one pass. Passing the same slot twice fails setup.
- `Asker::if_gone` lets a handler handing a request on with `hand_on` supply a fallback reply when the target is gone — whether missing at hand-off or removed before it can answer. A panic in the fallback settles the caller with `CallError::Crashed` without taking down the settling thread.
- Under the `faults` test feature, `Fault::Panic` injects a handler crash just before commit so tests can check that committed states stay intact and uncommitted writes vanish.
- Xylaria keeps its run table in Stroma state rather than `Local`, so a crash or rolled-back handler in the registry loses no live child, count, or run number. Input, writes, resizes, and `KillWait` are handed on to per-run actors and report closed or missing children directly; timed-out `KillWait` calls leave nothing behind.
- Xylaria refuses input after `StopAll`. When you kill a process or terminal and reuse its name, the new run receives its own input and a late exit from the old run leaves the new run alive. Repeated kills before a process or terminal starts cancel only one start.
- A receiver whose per-message byte budget cannot hold control events (`Started`, `Exited`, empty `SpawnFailed`, or empty `LineTooLong` / 1-byte output) is refused at setup or at `Spawn` so no exit goes missing silently.
- `Output::LineTooLong` now carries `why: LineLimit` (`Spec` or `ReceiverQueue`) to distinguish `Spec::max_line` from the receiver's byte limit (`ProcessEvent` is now `process/Event@3`). Over-long line previews are shortened to fit the receiver budget (capped at 64 UTF-8 bytes). Terminals split output into smaller chunks and wait for space even in a one-place queue. If output cannot be delivered, Xylaria ends the child and frees its name.
- A resize during startup no longer undoes a later resize, and resizes apply before later writes. `KillWait` picks its target in arrival order alongside `Kill` and `Spawn`, keeps the result for that run without surfacing an older killed run after name reuse, and checks for an unassisted leader exit before closing the controller descriptor. `Gone` can also mean the leader exited on its own, leaving background jobs running.
- The terminal latency example reports a failed start or early exit. Stroma's first example runs the same code on both the stepped and real runtimes.

# 0.1.2

- A kill racing a module restart, swap or reclaim can no longer leave the module stuck in `Restarting`, count the same kill twice or let a killed turn publish its results.
- A kill of a module that waits for a permission or was reclaimed now counts against its restarts, as documented.
- New: `funga-mycena`, user interfaces for the desktop, and pieces for bringing them into a browser. Every screen is a plugin, and a test can click, type and scroll without a window.
  `funga-mycena-pictures` reads and scales pictures for it.
- Mounting and removing many plugins costs about as much for each as for the first: 5,000 with eight slots each mount in under a second instead of half a minute.
- The stepped runtime takes the same steps for the same seed also when plugins are removed. Recorded traces of such runs may differ from those of 0.1.1.
- Host plugins can use `WatchOwner` to follow a state or family from successful setup until removal. Trametes no longer polls for a returning owner.

# 0.1.1

- `funga-stroma-host` uses Wasmtime 50.0.5 or a later 50. Before, it was tied to 50.0.3, which has several known security holes. If you load modules,
  update.

# 0.1.0

The first release that is meant to be tried out. The parts below say what changed since 0.1.0-alpha.1. New on crates.io are
`funga-trametes` (storage), `funga-armillaria` (WebSocket) and `funga-xylaria` (child processes and pseudo-terminals).

## Sending messages

Choose whether to wait for a place at the call site. For a family, put the member key before the message.

| Intent | Old | New |
|---|---|---|
| Try immediately | `to.send(m)?` or `to.tell(m)?` | `to.try_send(m)?` |
| Send from a handler | `to.send_async(m).await?` | `to.try_send(m)?` |
| Wait for space in a task | `to.send_async(m).await?` or `to.tell_async(m).await?` | `to.send(m).await?` |
| Reach a dynamic target from a module | `to.send_async(m).await?` | `to.try_send_dynamic(m).await?` |
| Request an answer immediately | `to.ask(m).await?` | `to.ask(m).await?` |
| Wait for admission and collect answers later | `if to.has_room() { pending.push(to.ask(m)) }` | `pending.push(to.start_ask(m).await?)` |

A handler cannot wait for capacity. Both waiting forms return an error in a handler even if the queue is empty. A native task can wait for a typed or byte-backed mailbox. Dropping the wait before admission cancels it. A reply future returned by `start_ask` is already in flight. Bound the list of outstanding answers separately.

`try_send` reserves space immediately in a handler and enqueues at commit. The receiver may disappear after reservation. An ask leaves immediately and can overtake a staged send. Use `send_or_decline` only where the handler can safely run again. `forward` and bounded `Post` remain available. A post preserves its own order and may drop messages if the target goes away.

## Receiver limits

```rust
use funga_stroma::{Message, Queue};

#[derive(Message)]
#[message(name = "example/Line@1", key = (), queue = Queue { places: 128, bytes: 131072 })]
struct Line(String);
```

Use `s.message::<Line>(())` for that default or `s.message_with::<Line>((), limits)` to override it. Scoped and private slots have `message_in_with` and `private_message_with`. An unspecified kind allows 64 places of 8 MiB each. The queue allocates no payload buffers up front. One message may use at most `bytes / places` encoded bytes, rounded down. This includes length prefixes. Native `CallError::TooLarge { size, limit }` is permanent. `Full` reports lack of room or a reservation share. One handler can normally reserve a quarter of the places and all handlers together half, with a minimum of one. Inspect `to.queue_limits()?` for both shares.

For a manual codec used in a message, implement `encoded_len` or `encode_bounded`. This also applies to nested values. A send fails if the size is unknown.

The receiver's limits hold, in whatever order receiver and senders come. A slot that was imported first takes them when the receiver declares it: what waits there stays, except messages that are too large, which are answered with `TooLarge` and counted, and a place that is held stays valid. Setup fails only if two receivers declare different limits. Modules cannot declare limits or wait for space: a slot that a module serves has the usual 64 places of 8 MiB, also if a sender with other limits in its type came first. A dynamic send may await the host's admission decision. A synchronous send of a module spends a place that it was given beforehand and learns of nothing later: if the message is too large, its whole handler fails, and nothing that it did becomes real. Modules get `TooLarge` with its numbers.

A field marked `#[moved]` needs only `MovedData`. Such messages stay in typed native slots and cannot be replayed by decline. They are charged for their inline size plus ordinary fields' encoded sizes. Bound any allocations behind moved fields separately.

When a handler fails, crashes or is stopped, what it had staged is dropped before its sender hears of it. The places that it had reserved are free by then.

`LogSlot::append` returns 1 for the first entry.

## Loading a module

`funga_stroma_host::Host::attach` gives a short way to load a WebAssembly module with strict defaults (`WtConfig::untrusted_plugin`, `LoadOpts::untrusted`, `UserOnlyPolicy`, `honour_open = false`, nothing granted). All lower-level types in `module`, `wt`, `manager`, and `perm` remain available.

| Intent | Old | New |
|---|---|---|
| Attach a host to a runtime | `rt.add(CorePlugins::default(), ())?`, `engine(WtConfig::for_runtime(&rt))?`, `Arrangement::for_runtime(&rt)` | `let host = Host::attach(&rt)?;` (or `Host::builder(&rt)`) |
| Grant reading a host state | `grant_kind::<S>(m, Dir::Read, None, by)?` and `Dir::Subscribe` | `host.grants().allow_state::<S>(m, by)?` |
| Grant calling a host request | `grant_kind::<M>(m, Dir::Call, None, by)?` | `host.grants().allow_call::<M>(m, by)?` |
| Grant a module kind, key, rate, clock, or random | `grant_module*` / `grant_kind_key` / `try_grant` | `host.grants().to(m).from_module(exp).key(&k).rate(r).state::<S>()?` / `.call::<M>()?` / `.clock()?` / `.random()?` |
| Revoke a grant | `revoke_kind` (both `Read` and `Subscribe`) / `revoke_module` | `host.grants().revoke_from(m).state::<S>()?` |
| Load and wait for start | `std::fs::read`, `host.load(&bytes, &eng, &arr, opts)?`, `host.wait_status(&loaded.m, ..)` | `let m = host.load_file(path).name(n).start(timeout)?;` (`.start_async` in async code, `.spawn()` without waiting) |
| Call, send, or read from outside | Add a caller plugin with `s.import_message_from` / `s.import_state_from` | `m.ask(msg).await?`, `m.try_send(msg)?`, `m.read::<S>()?` (or `m.at(&k).ask(..)` / `.try_send(..)` / `.read::<S>()`) |
| Restart, swap, or unload | `host.restart(&loaded.m, why)`, `host.swap(&loaded.m, &bytes, &eng)?`, `host.unload(&loaded.m, timeout)?` | `m.restart(why, timeout)?`, `m.swap(path_or_bytes_or_staged)?` (`.swap_async`), `m.unload(timeout)?` |

Holding `Host` or `Loaded` does not keep the `Runtime` open. `start()` returns an error naming missing required grants (and unloads the unstarted module so the name can be retried after granting); pass `.wait_for_grants(true)` to wait instead. `WasmGateLimits::untrusted().max_custom_section_bytes` is raised to 2 MiB so ordinary Rust `cdylib` modules (whose `name` custom section exceeds 128 KiB) load under the untrusted profile, while `stroma-decl` remains capped at 64 KiB.

## Modules

Permissions and limits are looked at in one place, whenever a module does something and again when it takes effect. Programs that load
modules should use this version and not 0.1.0-alpha.1. Most need no change. What they may notice:

- A slot whose name begins with the name of a module (`<module>/..`) belongs to that module, or takes a grant like any other.
- `open` is said of a key: an export for all keys opens those that have no declaration of their own.
- A module that needs a permission it doesn't have waits for it, with a prompt, and starts when it comes.
- When a permission is taken back, what the module has begun with it ends too, and an answer that it waits for comes back as refused.
- What a handler asks for in one step is done whole or not at all.
- A reader of single rows has numbers of its own in `changes_since`; a number from before a restart means starting afresh.
- `LoadOpts::untrusted` takes only an engine that can interrupt a guest (`LoadOpts::must_interrupt`). An engine of your own says so with
  `GuestFactory::can_interrupt`, or by having a `preempt_hook`.
- Limits: `ModuleCaps::max_window_rows` for windows (65,536; untrusted 4,096), 512 bytes for the name of an actor. Texts in a
  declaration are printable, on one line, and each thing is declared once.

### Kill and restart

`Host::kill` means the same whatever the module is doing: from then on nothing that it does becomes real, and it starts again if it
has a restart left, or is `Stopped`. Each kill takes one restart. The table is at `Host::kill`.

- A kill during the setup restarts a module that has a restart left, and a kill too many leaves it `Stopped` instead of `Failed`.
- A swap that is under way when the module is killed is refused, and the version before it goes on.
- Of a kill and a restart or a swap, the later one counts.
- A module that does not heed a restart, a reclaim or an unload within `ModuleCaps::max_unheeded_ms` (one second) is ended as by a
  kill, and what was asked for follows. Its last turn has the same time.
- A swap that is refused changes nothing. The error says what is missing; there are no prompts for it.

## Storage (`funga-trametes`)

- Pages of a log have a largest size. `ReadRange`, `Log::range` and `Log::stamps_after` take `bytes` beside the limit; `u64::MAX` is as before. At least one entry always comes. `Page` says with `more` and `more_stamps` whether there are others, since a page can now end before its limit.
- `LogWatcher` has `page_bytes`, 4 MiB in `LogWatcher::new`, and never offers more than the consumer's queue takes. An entry that is too large by itself is told as `Delivery::Failed`. `WatchState` has `stamp_failure`, the same for a stamp.
- A saved family is restored in as many messages as it needs, so it can be larger than one. The closure given to `PersistFamilyPlugin::new` gets a `Portion` instead of a vector: `members`, and whether it is the `first` and the `last`. The owner adds each portion to those before, and clears members of its own only at the first. If it replaces them, the restore fails and nothing is deleted.
- An owner that comes back is given what is stored also if the restore meets it in the middle of its setup, before it has the message that takes it. It is tried again for ten seconds; before, that was a failure at once.
