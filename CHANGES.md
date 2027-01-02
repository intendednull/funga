# Unreleased

# 0.2.0

Update the Funga crates you use together to `0.2`. Rebuild native and
WebAssembly callers that exchange process events or window input. The
[standalone job runner](apps/job-runner/README.md) intentionally exercises
the earlier published Stroma 0.1.2 guide.

## Stroma

- A group can commit two state slots together on native and WebAssembly.
  Use `s.group((a, b))`. A handler takes the two states after its trigger,
  each as a shared or mutable reference. A failed turn rolls both back.
  A watcher of both sees the pair in one pass. Only changed inputs wake
  watchers. Using the same slot twice is a setup error.
- For a single slot, change `s.group::<S>(slot)` to `s.group(slot)`. For
  backpressure, change `.declines_on::<M>(&to)` to `.declines_on(&to)`.
  Native groups can also declare `.declines_on(&family)`.
- Native handlers can use `asker.if_gone(fallback)` before `hand_on`.
  If the target is gone, the caller gets the fallback after the forwarding
  turn commits. A panic in that callback gives the caller `CallError::Crashed`.
- The `faults` test feature adds `Fault::Panic` to simulate a handler crash
  immediately before commit.

### Migrating family sends

An absent key now returns `Gone` without creating a mailbox. For a child
that will serve a specific family, declare the association in the setup
that mounts the child. For example, replace `s.for_each_in(rows, build)`
with the following when the child serves `pings`.

```rust
s.for_each_serving(rows, &[&pings], build);
```

While a declared member starts, immediate admission reports `Full`.
Native tasks can wait with `send`, `start_ask` or `ask`, or just wait for
readiness with `pings.wait_for_member(key).await?`. Removal ends the wait.
Native handlers can use `send_or_decline` with the declared family.
In WebAssembly, use `try_send_dynamic` or `ask` for a dynamic key. A guest
`target()` is lazy and reports admission errors on the awaited operation.
Upgrade the host alongside these guests. Calls by family key use the new
`OP_CALL_FAMILY` wire operation. Native applications should use
`ToFamily::wait_for_member` for readiness. The engine renamed its own `wait_for_member` to
`wait_for_family_member`, which takes a family, encoded key and mounting row.

## Xylaria

- Processes and PTYs now have a scope per run. A late completion cannot
  remove a replacement with the same name. Registry state and counts
  survive a handler crash together. After `StopAll`, input and EOF are refused.
- PTY output splits to fit a one-place queue. Resize updates the selected
  run and its public size together. `KillWait` reports survivors as `Left`.
  If the leader already exited on its own, `Gone` leaves its background jobs
  alone. Plugin removal can interrupt the call while cleanup continues.

### Migrating process output

`ProcessEvent` now uses `process/Event@3`. Match the new `why` field to
choose which limit to adjust. If you only inspect the preview, use
`Output::LineTooLong { head, .. }`.

```rust
use funga_xylaria::{LineLimit, Output};

fn limiting_setting(output: &Output) -> Option<&'static str> {
    match output {
        Output::LineTooLong { why: LineLimit::Spec, .. } => Some("Spec::max_line"),
        Output::LineTooLong { why: LineLimit::ReceiverQueue, .. } => Some("receiver bytes per place"),
        _ => None,
    }
}
```

Previews fit the receiver budget and can be empty. The next line still
arrives. A receiver too small for a control event is refused during setup
or when the actual child name becomes known. See [process output](crates/funga-xylaria/README.md#process-output-in-02).

## Armillaria and the chat relay

- The transport waits for the outbound mailbox before reporting `Opened`.
  Live connection IDs and counts commit together. A rolled-back end notice
  is retried. A last-look callback panic closes the connection. Use
  `Transport::with_events` for lifecycle notifications.
- `ConnBuffers::drained_to` now returns a boolean. A missing or ended
  connection returns `false`. A failed write no longer looks like a
  successful drain. In a writer loop, replace the unconditional wait
  `buffers.drained_to(conn, 0).await;` with a check before the next write.

```rust
if !buffers.drained_to(conn, 0).await {
    break;
}
```

The chat relay uses Armillaria WebSockets and chooses the next frame by
priority after each live drain. Migrate length-prefixed TCP clients and
remove `--sndbuf` as described in the [chat guide](apps/chat/README.md#relay-transport-in-02).

## Mycena

- `window(...).run(root)` still works. Use `run_with` to set up application
  services on the window runtime and await closing work before shutdown.
  See [window setup and closing work](crates/funga-mycena/README.md#window-setup-and-closing-work).
- The window waits for input room without polling and bounds queued
  clipboard reads, copies, text and shutdown time. A paste waits for
  the host to handle preceding input.
- Callback panics are isolated. Mount changes can replay after a failed
  flush. Fragment bindings retain a pending view on `Full` and schedule
  an immediate retry and a fallback timer. Picture pixels enter the store
  at commit.

### Migrating window input

Pass an `InputInbox` to `run_window_loop` in place of `InputWay`. With a
standalone runtime, construct it using
`let inbox = funga_mycena::InputInbox::on_runtime(face.raw_input, &rt);`.
For a plugin use `InputInbox::connect(face.raw_input, &s.native_tasks())`
and handle the result.

`InputQueue::push` now returns a boolean. For example, replace a callback
returning `()` like `|event| queue.push(event)` with
`|event| { if !queue.push(event) { report_refusal(); } }`, using your
application's refusal handler. Replace `InputQueue::give` with
`drain_offer` and return `Err(event)` to retain a refused input at the front.

Match `MycenaWindowEvent` with a fallback arm. Update both ends to
`mycena/InputEvent@2` and handle `InputEventKind::PasteKey`, which carries
the shortcut and text together. See [window input](crates/funga-mycena/README.md#window-input-in-02)
for key filtering and clipboard ordering.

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
