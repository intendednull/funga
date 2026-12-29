#!/usr/bin/env bash
# Downloads every published crate from crates.io and checks that the bytes match the verified checksums.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh

die() {
    echo "error: $*" >&2
    exit 1
}

version=""
checksums_file=""
api_url="https://crates.io/api/v1"
attempts=12
poll_sleep=5
pause_secs=1

while [ $# -gt 0 ]; do
    case "$1" in
        --version) version=$2; shift 2 ;;
        --checksums) checksums_file=$2; shift 2 ;;
        --api-url) api_url=$2; shift 2 ;;
        --attempts) attempts=$2; shift 2 ;;
        --poll-sleep) poll_sleep=$2; shift 2 ;;
        --sleep) pause_secs=$2; shift 2 ;;
        *) die "unknown option: $1" ;;
    esac
done

[ -n "$version" ] || die "--version is required"
[ -f "$checksums_file" ] || die "--checksums file not found"

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

for c in "${crates[@]}"; do
    want="$(awk -v f="./$c-$version.crate" '$2 == f { print $1 }' "$checksums_file")"
    [[ "$want" =~ ^[0-9a-f]{64}$ ]] || die "missing or malformed checksum for $c $version"

    body="$tmpdir/$c.json"
    found=0
    for ((i = 1; i <= attempts; i++)); do
        code="$(curl -sS -A "funga-release (https://github.com/intendednull/funga)" \
            -o "$body" -w '%{http_code}' "$api_url/crates/$c/$version" || echo "000")"
        if [ "$code" = "200" ]; then
            found=1
            break
        fi
        if [ "$i" -lt "$attempts" ]; then
            sleep "$poll_sleep"
        fi
    done
    [ "$found" -eq 1 ] || die "$c $version did not appear on crates.io after $attempts attempts"

    yanked="$(jq -r '.version.yanked' "$body")"
    api_sum="$(jq -er '.version.checksum' "$body")"
    [ "$yanked" = "false" ] || die "$c $version is yanked on crates.io"
    [ "$api_sum" = "$want" ] || die "$c $version API checksum $api_sum != expected $want"

    crate_file="$tmpdir/$c-$version.crate"
    curl -sSfL --retry 3 --retry-delay 2 \
        -A "funga-release (https://github.com/intendednull/funga)" \
        -o "$crate_file" "$api_url/crates/$c/$version/download"
    got_sum="$(sha256sum "$crate_file" | awk '{ print $1 }')"
    rm -f "$crate_file"
    [ "$got_sum" = "$want" ] || die "$c $version downloaded tarball checksum $got_sum != expected $want"

    echo "$c $version: crates.io download matches checksum ($want)"
    if [ "$pause_secs" != "0" ]; then
        sleep "$pause_secs"
    fi
done
