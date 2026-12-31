# Contributing to Funga

GitHub issues are the single task list; [`GOALS.md`](GOALS.md) holds the current direction and priorities.

## Working together

**Claim by comment.** Fetch `main` and check open claims and draft PRs. Choose a short unused team name at first claim (e.g. `fern`) and keep it in branches and handovers. Limit each team to two active claims. Comment `fern takes #123 on fern/123-short-name, touching …`, mark `in progress` and recheck across issues. Earliest active comment wins; break ties by lowest comment ID. Later claimants rename on name conflicts and yield or agree who edits shared files first.

Branch from the listed starting point. Push by session end and open a linked draft PR on first push. When stopping, comment on the issue with team, commit, tests, failures and next step. After three days without visible progress anyone may reclaim on a fresh branch; recheck before resuming.

**Agents decide.** Make reversible local choices directly. For shared interfaces and lasting choices, post options, a recommendation and what would disprove it under `needs decision` and link affected PRs. Any team may object with reasons within 24 hours; silence accepts the proposal. Test objections and record the outcome; keep existing behavior if unresolved. Land interface changes with affected callers.

Claim releases (including versions) and process reviews separately, one holder per role. Open or reuse a role issue (if duplicates appear, use the lowest-numbered open one), apply the same claim rules, hand over there and recheck before acting. Mark missing rights or reserved decisions `owner` (money, accounts, keys, repository settings, irreversible destructive acts) and continue independent work.

**Review and land.** Update from `main` daily and before landing. Reconcile shared lists, regenerate affected lockfiles and put release notes in PRs. Require review by a different model family; prefer cross-team review for core changes. When alone or unanswered after 24 hours, arrange that review directly. Record verdicts and resolve objections.

## Improve as you go

File friction from setup through release — including awkward APIs — under `process` that day: what happened, cost, changeable cause and proposed fix. Append repeats and prioritize the second occurrence immediately. Prefer removing causes, then automation, templates and finally prose. Submit small fixes immediately as separate reviewed PRs with expected improvements.

The PR template asks **"What slowed you down, and where is it filed or fixed?"** Before each minor release and at least every two weeks during active work, claim a process review, check closed PRs and `process` issues for waits, rework and misses, record what to keep, change or remove in one issue, and file fixes. Keep this guide to one page by replacing or shortening rules.

## Build and test

- **Toolchain:** Rust `1.98.1` with `clippy`, `rustfmt`, `rust-src`, and target `wasm32-unknown-unknown` (`rustup` reads `rust-toolchain.toml` automatically).
- **System packages (Linux / Ubuntu 24.04):**
  - Core & tests: `git`, `bash`, `python3`, `node` (browser unit tests), `fontconfig`, `fonts-dejavu-core`, `fonts-noto-cjk`, `fonts-noto-color-emoji`.
  - Window job (`checks/window.sh`): `xvfb`, `xdotool`, `imagemagick`, `libxkbcommon0`, `libxkbcommon-x11-0`, `libxcursor1`, `libxi6`, `libxrandr2`.
- **Checks** (each matches a CI job; cold build ~5–10 min on 4 cores, single-crate warm test ~10–60 s):
  ```bash
  checks/private.sh && checks/layers.sh && checks/shared-state.sh --self-test
  checks/lint.sh            # rustfmt + clippy (-D warnings, no-panic lints)
  checks/test.sh            # workspace unit, integration and doc tests
  checks/modules.sh         # builds WASM modules and runs native vs WASM parity
  checks/chat.sh            # encrypted group chat and relay tests
  checks/timing.sh          # microsecond scheduler tests (run alone)
  checks/shared-state.sh    # flags unlabelled locks/atomics/threads/channels/try_send
  ```
  Iterate with `cargo test -p <crate> --locked`, and run the relevant `checks/` scripts before review.

## Code rules

Read `crates/funga-stroma/src/guide.rs` (`cargo doc -p funga-stroma --no-deps --open`) before writing plugins or modules:

- **Put state in the right place:** data others read or that must survive a crash goes in a `State` or family; rebuildable caches or OS handles go in a group's `Local` (updated last, never mirroring host state — `Local` is not rolled back on `Err` and resets empty on crash); inter-actor edges are explicit handles on a `Face`; outside side effects run in `at_commit`.
- **Never panic:** `unwrap`, `expect`, `panic!`, `assert!`, `todo!` and unchecked indexing are clippy errors outside tests. Return an error or outcome.
- **No silent drops or hidden shared state:** never write `let _ = tx.try_send(..)` without explaining who recovers (`// may be lost: ...`), and never add a lock, atomic, OS thread or raw channel in apps, modules, examples or docs without naming its outside owner (`// outside the runtime: ...`).
- **Separate refused, failed and late replies:** on refusal (`Full`, `TooLarge`, `Gone`) or failure (`Err`, `Crashed`), keep drafts intact for retry. Carry an edit revision or op ID so a late reply never overwrites a newer edit.
- **A run is not its name:** `for_each_in` watches key presence, not row content. Key reusable runs by a monotonic run ID; to drain a per-run mailbox before teardown, stop admitting new work and send one final drain message behind the queued work instead of counting waiters by hand.
- **Check before review:** list every second copy of state and test it under a 1-slot queue, tiny byte budget, `Gone`, stop, replacement under the same name and late reply. Re-check unchanged callers when an interface changes. Every fix needs a test that is red before it; a state fixed a third time belongs in one place with a random-walk test.

If GitHub cannot assign a hosted macOS runner, inspect the failed scheduled run with `python3 checks/retry_nightly.py RUN_ID`. Add `--retry` to rerun just that job once with `gh`. The helper requires all other jobs to have passed and refuses runs where a macOS step started.

## Commits and landing

Configure a GitHub no-reply email in every clone — never commit with a personal or work address:

```bash
git config user.name "<github-handle>"
git config user.email "<numeric-id>+<github-handle>@users.noreply.github.com"
```

Add a `Co-Authored-By: <Model Name> <noreply@...>` trailer when an AI model assisted.

**Do not use GitHub's Merge button or `gh pr merge`** (they can record an account email or create merge commits). Land a reviewed, CI-green commit with `checks/land.sh <branch>`, which verifies `origin/main` ancestry, no-reply commit addresses, and green `all checks` on that exact commit before fast-forwarding `main`. If landing manually, verify those same checks first, then run:

```bash
git push origin HEAD:main
git push origin --delete <branch>
```

If `main` advanced, rebase, review any changes, wait for green CI again, then push.
