#!/usr/bin/env bash
# All tests, but for those that need modules (modules.sh, chat.sh) or measure time (timing.sh).
# Takes further arguments for cargo, such as --exclude <crate>.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo test --workspace --exclude module-tests --exclude engine-tests --exclude chat-harness --all-features --locked --no-fail-fast "$@" --lib --bins --tests
cargo test --workspace --exclude module-tests --exclude engine-tests --exclude chat-harness --all-features --locked "$@" --doc
# This example exercises the published crate in its own workspace.
cargo test --locked --manifest-path apps/job-runner/Cargo.toml
