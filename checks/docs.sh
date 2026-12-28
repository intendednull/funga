#!/usr/bin/env bash
# Builds the documentation of each published crate by itself, with the nightly compiler and `--cfg docsrs`, as docs.rs does.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh
export RUSTUP_TOOLCHAIN=${DOCS_TOOLCHAIN:-nightly} RUSTDOCFLAGS="--cfg docsrs"
failed=0
rustc --version
for c in "${crates[@]}"; do cargo doc --locked --no-deps -p "$c" || { echo "FAILED: $c"; failed=1; }; done
exit "$failed"
