#!/usr/bin/env bash
# Asks the RustSec database whether anything in our lock files has a known security hole. Uses cargo-deny if it is there, and otherwise
# fetches it for Linux on x86-64, in the version and with the checksum named here.
set -euo pipefail
cd "$(dirname "$0")/.."
if ! command -v cargo-deny > /dev/null; then
    version=0.22.3 sum=f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c
    name="cargo-deny-$version-x86_64-unknown-linux-musl" dir="$(mktemp -d)"
    trap 'rm -r "$dir"' EXIT
    curl -sSfL --retry 3 -o "$dir/deny.tar.gz" "https://github.com/EmbarkStudios/cargo-deny/releases/download/$version/$name.tar.gz"
    echo "$sum  $dir/deny.tar.gz" | sha256sum -c --quiet
    tar -xzf "$dir/deny.tar.gz" -C "$dir"
    PATH="$dir/$name:$PATH"
fi
for manifest in Cargo.toml modules/Cargo.toml apps/chat/modules/Cargo.toml; do
    echo "== $manifest"
    cargo-deny --manifest-path "$manifest" --locked --all-features check advisories
done
