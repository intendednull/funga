#!/usr/bin/env bash
# Inspection by default. Only an explicit publish with a key file uploads anything.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh
out=${1:?directory containing manifest.json and packages/}
mode=${2:-plan}
case "$mode" in
    plan|verify) test "$#" -le 2; args=() ;;
    publish) test "$#" -eq 3; args=(--key-file "$3") ;;
    *) echo "expected plan, publish or verify" >&2; exit 2 ;;
esac
exec python3 -IB checks/registry.py "$mode" "$out" "${crates[@]}" "${args[@]}"
