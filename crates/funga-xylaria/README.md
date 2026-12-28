# funga-xylaria

Supervised child processes and pseudo-terminals as [funga-stroma](https://crates.io/crates/funga-stroma) native plugins,
for Unix systems (compiles as an empty crate on non-Unix targets).

- `Processes`: line-oriented child processes with bounded stdin and stdout/stderr delivery, companion setup for secrets
  kept out of state, and whole-tree cleanup on kill or plugin removal.
- `ptys::Ptys`: byte-oriented child sessions on a pseudo-terminal, with bounded writes, resize (`SIGWINCH`), optional
  registration hooks before a child is announced, and whole-session termination.
- `Trees` and `session`: lower-level process-tree ownership and verified session/tree termination (`end_session`,
  `end_tree`).

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
