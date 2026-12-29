#!/usr/bin/env bash
# Runs the tests that can race several times over, and goes on after a failure to say how often there was one. rounds.sh <how often>
set -euo pipefail
cd "$(dirname "$0")/.."
built=${CARGO_TARGET_DIR:-$PWD/target}/modules
export STROMA_MODULES="$built/wasm32-unknown-unknown/release"
rounds="${1:-20}" failed=0
CARGO_TARGET_DIR="$built" cargo build --locked --release --manifest-path modules/Cargo.toml --target wasm32-unknown-unknown
tests=(cargo test --locked -q -p funga-stroma-core -p funga-stroma -p funga-stroma-host -p funga-trametes -p funga-xylaria -p funga-armillaria -p funga-mycena-pictures -p funga-mycena -p module-tests --features funga-mycena/internals --tests)
"${tests[@]}" --no-run
for round in $(seq "$rounds"); do
    "${tests[@]}" -- --skip compile_fail || { failed=$((failed + 1)); echo "round $round failed"; }
done
echo "$failed of $rounds rounds failed"
test "$failed" = 0
