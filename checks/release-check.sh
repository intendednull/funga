#!/usr/bin/env bash
# Run from the checkout root. Keep the output directory outside it.
set -euo pipefail
source checks/crates.sh
command=${1:?prepare, compare or page}
out=${2:?output directory}
shift 2
exec python3 -IB checks/release.py "$command" "$out" "${crates[@]}" "$@"
