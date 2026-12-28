# Unreleased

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

An imported slot can change limits when the receiver first declares it only if it has no queued or reserved messages. Conflicting declarations fail setup. Modules retain the existing interface. They cannot declare custom limits or wait for space. A dynamic send may await the host's admission decision. Synchronous guest sends still spend pre-reserved credits, so the host can reject the payload later. The current error format carries an oversize error as `Failed` with the size and limit.

A field marked `#[moved]` needs only `MovedData`. Such messages stay in typed native slots and cannot be replayed by decline. They are charged for their inline size plus ordinary fields' encoded sizes. Bound any allocations behind moved fields separately.

`LogSlot::append` returns 1 for the first entry.

## Storage (`funga-trametes`)

- Pages of a log have a largest size. `ReadRange`, `Log::range` and `Log::stamps_after` take `bytes` beside the limit; `u64::MAX` is as before. At least one entry always comes. `Page` says with `more` and `more_stamps` whether there are others, since a page can now end before its limit.
- `LogWatcher` has `page_bytes`, 4 MiB in `LogWatcher::new`, and never offers more than the consumer's queue takes. An entry that is too large by itself is told as `Delivery::Failed`. `WatchState` has `stamp_failure`, the same for a stamp.
- A saved family is restored in as many messages as it needs, so it can be larger than one. The closure given to `PersistFamilyPlugin::new` gets a `Portion` instead of a vector: `members`, and whether it is the `first` and the `last`. The owner adds each portion to those before, and clears members of its own only at the first. If it replaces them, the restore fails and nothing is deleted.
