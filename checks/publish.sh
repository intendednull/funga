#!/usr/bin/env bash
# Publishes the crates; the release workflow runs it. Cargo waits until each one can be fetched before it goes on with those that need it.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh
cargo publish --locked "${packages[@]}"
