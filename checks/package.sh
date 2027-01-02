#!/usr/bin/env bash
# What would go to crates.io: builds every published crate from its package, and says what is in it.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh
for c in "${crates[@]}"; do echo "== $c"; cargo package --locked --list -p "$c"; done
cargo package --locked "${packages[@]}"
dir="${CARGO_TARGET_DIR:-target}/package"
version=$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml","rb"))["workspace"]["package"]["version"])')
python3 -B checks/check_packages.py "$dir" "$version" "${crates[@]}"
if [[ ${CHECK_CONSUMER:-0} == 1 ]]; then
    checks/tryout.sh "$version" "$dir"
fi
