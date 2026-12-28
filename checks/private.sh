#!/usr/bin/env bash
# Nothing personal and nothing of one machine belongs in here: home and store paths, addresses, keys.
set -euo pipefail
cd "$(dirname "$0")/.."
fail=0
refuse() { # <what> <regular expression> [allowed]
    local found
    local status=0
    found="$(git grep -nIP -e "$2" -- . ':!checks/private.sh')" || status=$?
    [ "$status" -le 1 ] || { echo "the search itself failed"; exit 2; } # 1: nothing found
    if [ -n "${3:-}" ]; then found="$(grep -vP "$3" <<<"$found" || true)"; fi
    # Only the place is said: this log is public.
    [ -z "$found" ] || { echo "$1:"; cut -d: -f1,2 <<<"$found" | sed 's/^/  /'; fail=1; }
}
refuse "a path of somebody's machine" '/home/\w|/Users/\w|/nix/store/|/storage/|/root/|C:\\Users'
refuse "an address" '[\w.+-]+@[\w-]+\.[\w.-]*[a-z]{2,}' 'noreply@|@users\.noreply\.github\.com|@example\.(com|org)'
refuse "a key or token" '-----BEGIN [A-Z ]*PRIVATE|gh[pousr]_[A-Za-z0-9]{20}|github_pat_|sk-[A-Za-z0-9_-]{20}|AKIA[0-9A-Z]{16}|\bcio[A-Za-z0-9]{30}'
refuse "a session" '(?i)\b(session|agent)[^\n]{0,20}[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
exit "$fail"
