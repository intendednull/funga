#!/usr/bin/env bash
# Formatting and lints, natively and for wasm32, with warnings as errors.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo fmt --all --check
cargo clippy --workspace --lib --bins --all-features --locked -- -D warnings
# Tests may panic; that is how they fail.
may=(); for l in panic unwrap_used expect_used unreachable indexing_slicing string_slice disallowed_macros; do may+=(-A "clippy::$l"); done
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings "${may[@]}"
wasm=(cargo clippy --target wasm32-unknown-unknown --lib --locked)
"${wasm[@]}" -p funga-stroma -p funga-stroma-wire -p funga-trametes -p chat-proto -p chat-crypto-core -- -D warnings # as a module sees them
"${wasm[@]}" -p funga-stroma-wire --features reader -- -D warnings
"${wasm[@]}" -p funga-stroma-core --features browser-rt -- -D warnings # as a host in a browser sees them
"${wasm[@]}" -p funga-stroma --features host -- -D warnings
"${wasm[@]}" -p funga-trametes --features host -- -D warnings
"${wasm[@]}" -p funga-stroma-host --features custom-engine -- -D warnings
cargo fmt --manifest-path modules/Cargo.toml --all --check
cargo clippy --manifest-path modules/Cargo.toml --workspace --target wasm32-unknown-unknown --lib --locked -- -D warnings
cargo fmt --manifest-path apps/chat/modules/Cargo.toml --all --check
cargo clippy --manifest-path apps/chat/modules/Cargo.toml --workspace --target wasm32-unknown-unknown --lib --locked -- -D warnings
# The documentation as docs.rs builds it: the published crates, with the features they have by themselves. A link that leads nowhere is an error.
source checks/crates.sh
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked "${packages[@]}"
