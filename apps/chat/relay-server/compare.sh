#!/usr/bin/env bash
# Run from a clean Linux checkout with the pre-Armillaria commit available.
set -euo pipefail
cd "$(dirname "$0")/../../.."
before=068934cf8b99fb3d0b023501119aec0359e773e1
after=$(git rev-parse HEAD)
git diff --quiet HEAD -- || { echo 'Commit tracked edits before measuring.' >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
printf 'before %s after %s\n' "$before" "$after"
rustc --version
nproc
for rev in "$before" "$after"; do
    mkdir "$work/$rev"
    git archive "$rev" | tar -xf - -C "$work/$rev"
    (cd "$work/$rev" && cargo build --locked --release -p chat-relay-server --target-dir target)
done
cd "$work/$after"
test_cmd=(cargo test --locked --release -p chat-relay-server --target-dir target --test tcp_load)
"${test_cmd[@]}" --no-run
for rev in "$before" "$after" "$after" "$before" "$before" "$after"; do
    echo "measuring $rev"
    RELAY_BENCH_BIN="$work/$rev/target/release/chat-relay-server" \
        "${test_cmd[@]}" -- cost::connection_cost --exact --ignored --nocapture
done
