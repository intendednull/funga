#!/usr/bin/env bash
# Builds the chat modules and runs the chat harness tests.
# Set CHAT_SWEEP_SEEDS to run crash sweeps with more seeds (default 1).
set -euo pipefail
cd "$(dirname "$0")/.."
built=${CARGO_TARGET_DIR:-$PWD/target}/chat-modules
export CHAT_MODULES="$built/wasm32-unknown-unknown/release"
CARGO_TARGET_DIR="$built" cargo build --locked --release --manifest-path apps/chat/modules/Cargo.toml --target wasm32-unknown-unknown
cargo test --locked -p chat-harness --lib --bins --tests "$@"
