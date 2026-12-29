#!/usr/bin/env bash
# Who may depend on whom. The engine and the library stay small, and only libraries see the engine.
set -euo pipefail
cd "$(dirname "$0")/.."
fail=0
for crate in funga-stroma-core funga-stroma-wire funga-stroma funga-trametes funga-xylaria funga-armillaria funga-mycena-pictures funga-mycena; do
    tree="$(cargo tree --locked -p "$crate" -e normal --prefix none --format '{p}')"
    for no in tokio wasmtime wasmtime-environ winit; do
        if grep -q "^$no " <<<"$tree"; then echo "$crate must not depend on $no"; fail=1; fi
    done
done
if grep -rln --include=Cargo.toml 'funga-stroma-core' apps; then echo "an application must not depend on the engine"; fail=1; fi
for file in $(git ls-files 'crates/*/Cargo.toml'); do
    case "$file" in crates/funga-stroma/* | crates/funga-stroma-core/* | crates/funga-stroma-host/*) continue ;; esac
    if grep -q '^funga-stroma-core' "$file"; then echo "$file must not depend on the engine"; fail=1; fi
done
exit "$fail"
