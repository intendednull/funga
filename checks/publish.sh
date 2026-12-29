#!/usr/bin/env bash
# Publishes the crates in checks/crates.sh order. Anything already on crates.io with the same checksum
# counts as done, so an interrupted release can be resumed safely.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh

die() {
    echo "error: $*" >&2
    exit 1
}

no_verify=0
dry_run=0
checksums_file=""
api_url="https://crates.io/api/v1"
pause_secs=1

while [ $# -gt 0 ]; do
    case "$1" in
        --no-verify) no_verify=1; shift ;;
        --dry-run) dry_run=1; shift ;;
        --checksums) checksums_file=$2; shift 2 ;;
        --api-url) api_url=$2; shift 2 ;;
        --sleep) pause_secs=$2; shift 2 ;;
        *) die "unknown option: $1" ;;
    esac
done

if [ "$no_verify" -eq 1 ] && [ -z "$checksums_file" ]; then
    die "--no-verify requires --checksums <file>"
fi

meta="$(cargo metadata --no-deps --format-version 1)"
version="$(jq -er '.packages[] | select(.name == "funga-stroma") | .version' <<<"$meta")"
for c in "${crates[@]}"; do
    v="$(jq -er --arg c "$c" '.packages[] | select(.name == $c) | .version' <<<"$meta")"
    [ "$v" = "$version" ] || die "crate $c has version $v, expected $version"
done

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

if [ -z "$checksums_file" ]; then
    env -u CARGO_REGISTRY_TOKEN CARGO_TARGET_DIR="$tmpdir/pkg" \
        cargo package --locked --no-verify "${packages[@]}" >/dev/null
    (cd "$tmpdir/pkg/package" && sha256sum ./*.crate) | LC_ALL=C sort > "$tmpdir/expected.sums"
    checksums_file="$tmpdir/expected.sums"
fi

[ -f "$checksums_file" ] || die "checksums file not found: $checksums_file"

declare -A expected=()
for c in "${crates[@]}"; do
    sha="$(awk -v f="./$c-$version.crate" '$2 == f { print $1 }' "$checksums_file")"
    [[ "$sha" =~ ^[0-9a-f]{64}$ ]] || die "missing or malformed checksum for $c $version in $checksums_file"
    expected["$c"]="$sha"
done

query_crates_io() {
    local crate=$1 ver=$2 body_file=$3
    local attempt code
    for attempt in 1 2 3 4; do
        code="$(env -u CARGO_REGISTRY_TOKEN curl -sS \
            -A "funga-release (https://github.com/intendednull/funga)" \
            -o "$body_file" -w '%{http_code}' \
            "$api_url/crates/$crate/$ver" || echo "000")"
        case "$code" in
            200|404)
                printf '%s\n' "$code"
                return 0
                ;;
            429|500|502|503|504|000)
                if [ "$attempt" -lt 4 ]; then
                    sleep "$((attempt * 2))"
                    continue
                fi
                printf '%s\n' "$code"
                return 0
                ;;
            *)
                printf '%s\n' "$code"
                return 0
                ;;
        esac
    done
}

remaining=()
for c in "${crates[@]}"; do
    body="$tmpdir/resp-$c.json"
    code="$(query_crates_io "$c" "$version" "$body")"
    if [ "$code" = "200" ]; then
        yanked="$(jq -r '.version.yanked' "$body")"
        got="$(jq -er '.version.checksum' "$body")"
        [ "$yanked" = "false" ] || die "$c $version is already on crates.io and yanked"
        if [ "$got" != "${expected[$c]}" ]; then
            die "$c $version on crates.io has checksum $got, expected ${expected[$c]}"
        fi
        echo "$c $version: already on crates.io with matching checksum (skipping)"
    elif [ "$code" = "404" ]; then
        echo "$c $version: not yet on crates.io"
        remaining+=("$c")
    else
        die "crates.io returned HTTP $code for $c $version"
    fi
    if [ "$pause_secs" != "0" ]; then
        sleep "$pause_secs"
    fi
done

if [ "${#remaining[@]}" -eq 0 ]; then
    echo "All ${#crates[@]} crates for $version are already on crates.io with matching checksums."
    exit 0
fi

verify_args=()
if [ "$no_verify" -eq 1 ]; then
    verify_args=(--no-verify)
fi

if [ "$dry_run" -eq 1 ]; then
    echo "Dry run — would publish in order:"
    remaining_pkgs=()
    for c in "${remaining[@]}"; do
        echo "  $c $version (${expected[$c]})"
        remaining_pkgs+=(-p "$c")
    done
    env -u CARGO_REGISTRY_TOKEN cargo publish --dry-run --locked "${verify_args[@]}" "${remaining_pkgs[@]}"
    exit 0
fi

for c in "${remaining[@]}"; do
    echo "Publishing $c $version..."
    cargo publish --locked "${verify_args[@]}" -p "$c"
done
