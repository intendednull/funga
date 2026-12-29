#!/usr/bin/env bash
# Check apps, modules, examples, and Rust doc code blocks for unlabelled shared mutable state,
# locks, OS threads, non-Stroma channels, or discarded `try_send` results.
# Usage: checks/shared-state.sh [--warn | --self-test]
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 checks/shared-state.py "$@"
