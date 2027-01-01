# funga-xylaria

Supervised child processes and pseudo-terminals as [funga-stroma](https://crates.io/crates/funga-stroma) native plugins,
for Unix systems (compiles as an empty crate on non-Unix targets).

- `Processes`: line-oriented child processes with bounded stdin and stdout/stderr delivery, companion setup for secrets
  kept out of state, and whole-tree cleanup on kill or plugin removal.
- `ptys::Ptys`: byte-oriented child sessions on a pseudo-terminal, with bounded writes, resize (`SIGWINCH`), optional
  registration hooks before a child is announced, and whole-session termination.
- `Trees` and `session`: lower-level process-tree ownership and verified session/tree termination (`end_session`,
  `end_tree`).

## Process output in 0.2

Rebuild senders and receivers for `process/Event@3`. When matching
`Output::LineTooLong { stderr, head, limit, why }`, use `why` to decide
which setting to change.

- `LineLimit::Spec` reports the child's `Spec::max_line` in bytes.
- `LineLimit::ReceiverQueue` reports the receiver's per-message budget.
  Allow room for the name, event framing and UTF-8 replacement of invalid bytes.
  A queue with more places needs proportionally more total bytes to keep
  the same per-message budget.

The preview is at most `LINE_HEAD` UTF-8 bytes and can be empty. Xylaria
skips the rest of that line and continues with the next. A 9 MiB line can
fit the default 64 MiB line cap and still exceed the default 8 MiB message
budget. Setup refuses a receiver that cannot fit even the minimum control
events. Spawn checks again with the actual child name.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
