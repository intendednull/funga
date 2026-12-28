#!/usr/bin/env bash
# Builds the modules of modules/, with the settings meant for them and with Cargo's ordinary ones, and tests both.
set -euo pipefail
cd "$(dirname "$0")/.."
for profile in release ordinary; do
    CARGO_TARGET_DIR=target/modules cargo build --locked --profile "$profile" --manifest-path modules/Cargo.toml --target wasm32-unknown-unknown
done
cargo test --locked -p module-tests
cargo test --locked -p engine-tests
STROMA_MODULES="$PWD/target/modules/wasm32-unknown-unknown/ordinary" cargo test --locked -p module-tests --test both_ways
