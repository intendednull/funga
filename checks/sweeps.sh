#!/usr/bin/env bash
# Build once before the timed run. checks/modules.sh already supplies the module in CI.
set -euo pipefail
cd "$(dirname "$0")/.."
export STROMA_SEEDS=${STROMA_SEEDS:-8} STROMA_MODULE_SEEDS=${STROMA_MODULE_SEEDS:-1}
built=${CARGO_TARGET_DIR:-$PWD/target}/modules
# Let Cargo check freshness even when another worktree left a binary here.
if [[ -z "${STROMA_MODULES:-}" ]]; then
    export STROMA_MODULES="$built/wasm32-unknown-unknown/release"
    CARGO_TARGET_DIR="$built" cargo build --locked --release --manifest-path modules/Cargo.toml \
        --target wasm32-unknown-unknown -p example-make-call
fi
tests=(cargo test --locked --features faults -p funga-stroma -p module-tests -p funga-armillaria -p funga-xylaria -p chat-relay
       --test faults --test hand_on_limits --test windows --test both_ways --test transport --test process --test review_walk)
"${tests[@]}" --no-run
for ((round=1; round<=${STROMA_ROUNDS:-1}; round++)); do
    timeout "${SWEEP_LIMIT:-115}" "${tests[@]}" --no-fail-fast -- fault_sweep
done
