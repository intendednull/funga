#!/usr/bin/env bash
# What would go to crates.io: builds every published crate from its package and lists what is in it.
set -euo pipefail
cd "$(dirname "$0")/.."
crates=(funga-stroma-wire funga-stroma-macros funga-stroma-core funga-stroma funga-stroma-host)
args=(); for c in "${crates[@]}"; do args+=(-p "$c"); done
for c in "${crates[@]}"; do echo "== $c"; cargo package --locked --list -p "$c"; done
cargo package --locked "${args[@]}"
