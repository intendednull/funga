#!/usr/bin/env bash
# What would go to crates.io: builds every published crate from its package, and says what is in it.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh
for c in "${crates[@]}"; do echo "== $c"; cargo package --locked --list -p "$c"; done
cargo package --locked "${packages[@]}"
(cd "${CARGO_TARGET_DIR:-target}/package" && sha256sum ./*.crate)
