#!/usr/bin/env bash
# Pre-release checks, CI package comparison, checksum decoding, and CHANGES.md extraction for release.yml.
set -euo pipefail
cd "$(dirname "$0")/.."
source checks/crates.sh

die() {
    echo "error: $*" >&2
    exit 1
}

read_version() {
    local meta version c v
    meta="$(cargo metadata --no-deps --format-version 1)"
    version="$(jq -er '.packages[] | select(.name == "funga-stroma") | .version' <<<"$meta")"
    [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] \
        || die "unexpected version in Cargo.toml: $version"
    for c in "${crates[@]}"; do
        v="$(jq -er --arg c "$c" '.packages[] | select(.name == $c) | .version' <<<"$meta")"
        [ "$v" = "$version" ] || die "crate $c has version $v, expected $version"
    done
    printf '%s\n' "$version"
}

extract_notes() {
    local version=$1 out=$2
    awk -v h="# $version" '
        $0 == h { on = 1; next }
        on && /^# / { exit }
        on { lines[++n] = $0 }
        END {
            first = 1
            while (first <= n && lines[first] ~ /^[[:space:]]*$/) first++
            last = n
            while (last >= first && lines[last] ~ /^[[:space:]]*$/) last--
            for (i = first; i <= last; i++) print lines[i]
        }
    ' CHANGES.md > "$out"
    grep -q '[^[:space:]]' "$out" || die "CHANGES.md has no non-empty section for # $version"
}

gh_get() {
    local url=$1
    local -a args=(
        -sSfL --retry 3 --retry-delay 2
        -H "Accept: application/vnd.github+json"
        -H "X-GitHub-Api-Version: 2022-11-28"
    )
    if [ -n "${GITHUB_TOKEN:-}" ]; then
        args+=(-H "Authorization: Bearer $GITHUB_TOKEN")
    fi
    curl "${args[@]}" "$url"
}

gh_download() {
    local url=$1 dest=$2
    local -a args=(
        -sSfL --retry 3 --retry-delay 2
        -H "Accept: application/vnd.github+json"
        -H "X-GitHub-Api-Version: 2022-11-28"
        -o "$dest"
    )
    if [ -n "${GITHUB_TOKEN:-}" ]; then
        args+=(-H "Authorization: Bearer $GITHUB_TOKEN")
    fi
    curl "${args[@]}" "$url"
}

check_full_nightly() {
    local api_url=$1 repo=$2 sha=$3
    local runs_json run_id jobs_json ok
    runs_json="$(gh_get "$api_url/repos/$repo/actions/workflows/nightly.yml/runs?head_sha=$sha&status=completed&per_page=100")"
    while IFS= read -r run_id; do
        [ -n "$run_id" ] || continue
        jobs_json="$(gh_get "$api_url/repos/$repo/actions/runs/$run_id/jobs?per_page=100")"
        ok="$(jq -r '
            (.total_count <= (.jobs | length))
            and ((.jobs | length) > 0)
            and (all(.jobs[]; .conclusion == "success"))
            and (any(.jobs[]; .name | test("^test on macos")))
            and (any(.jobs[]; .name | test("^test on windows")))
            and (any(.jobs[]; .name == "known security holes"))
            and (any(.jobs[]; .name | test("^ten rounds")))
            and (any(.jobs[]; .name | test("^chat crash sweeps")))
            and (any(.jobs[]; .name == "stepped faults"))
        ' <<<"$jobs_json")"
        if [ "$ok" = "true" ]; then
            echo "Nightly green on $sha (run $run_id)"
            return 0
        fi
    done < <(jq -r --arg sha "$sha" '.workflow_runs[] | select(.head_sha == $sha and .conclusion == "success") | .id' <<<"$runs_json")
    die "no completed full Nightly run with all jobs green (including macOS and Windows) on $sha"
}

fetch_ci_checksums() {
    local api_url=$1 repo=$2 sha=$3 version=$4 out=$5
    local runs_json run_id jobs_json jobs_ok arts_json art_url tmpdir
    runs_json="$(gh_get "$api_url/repos/$repo/actions/workflows/ci.yml/runs?head_sha=$sha&status=completed&per_page=100")"
    art_url=""
    while IFS= read -r run_id; do
        [ -n "$run_id" ] || continue
        jobs_json="$(gh_get "$api_url/repos/$repo/actions/runs/$run_id/jobs?per_page=100")"
        jobs_ok="$(jq -r '
            (.total_count <= (.jobs | length))
            and ((.jobs | length) > 0)
            and (all(.jobs[]; .conclusion == "success"))
            and (any(.jobs[]; .name == "all checks"))
            and (any(.jobs[]; .name == "package"))
        ' <<<"$jobs_json")"
        [ "$jobs_ok" = "true" ] || continue
        arts_json="$(gh_get "$api_url/repos/$repo/actions/runs/$run_id/artifacts?per_page=100")"
        art_url="$(jq -r '.artifacts[] | select(.name == "packages" and (.expired | not)) | .archive_download_url' <<<"$arts_json" | head -n 1)"
        if [ -n "$art_url" ]; then
            echo "CI green on $sha (run $run_id)"
            break
        fi
    done < <(jq -r --arg sha "$sha" '.workflow_runs[] | select(.head_sha == $sha and .conclusion == "success") | .id' <<<"$runs_json")

    [ -n "$art_url" ] || die "no green CI run with an unexpired 'packages' artifact on $sha"

    tmpdir="$(mktemp -d)"
    trap 'rm -rf "${tmpdir:-}"' RETURN
    gh_download "$art_url" "$tmpdir/packages.zip"

    local -a expected_names=()
    local c
    for c in "${crates[@]}"; do
        expected_names+=("$c-$version.crate")
    done

    python3 - "$tmpdir/packages.zip" "$tmpdir/unpacked" "${expected_names[@]}" <<'PY'
import os, sys, zipfile

zip_path, out_dir = sys.argv[1], sys.argv[2]
expected = set(sys.argv[3:])
os.makedirs(out_dir, exist_ok=True)

with zipfile.ZipFile(zip_path) as zf:
    infos = [i for i in zf.infolist() if not i.is_dir()]
    seen = set()
    for info in infos:
        name = info.filename
        if "/" in name or "\\" in name or name in ("", ".", ".."):
            sys.exit(f"error: unexpected path in CI packages artifact: {name!r}")
        if name in seen:
            sys.exit(f"error: duplicate entry in CI packages artifact: {name!r}")
        seen.add(name)
        if name not in expected:
            sys.exit(f"error: unexpected file in CI packages artifact: {name!r}")
        with zf.open(info) as src, open(os.path.join(out_dir, name), "wb") as dst:
            dst.write(src.read())

missing = sorted(expected - seen)
if missing:
    sys.exit(f"error: CI packages artifact missing: {', '.join(missing)}")
PY

    (cd "$tmpdir/unpacked" && sha256sum ./*.crate) | LC_ALL=C sort > "$out"
    [ "$(wc -l < "$out")" -eq "${#crates[@]}" ] || die "CI checksums count mismatch"
}

hash_local_packages() {
    local version=$1 out=$2
    local pkg_dir="${CARGO_TARGET_DIR:-target}/package"
    local -a files=()
    local c
    for c in "${crates[@]}"; do
        local f="./$c-$version.crate"
        [ -f "$pkg_dir/$c-$version.crate" ] || die "missing built package: $pkg_dir/$c-$version.crate"
        files+=("$f")
    done
    (cd "$pkg_dir" && sha256sum "${files[@]}") | LC_ALL=C sort > "$out"
}

decode_checksums_env() {
    local version=$1 out=$2
    [ -n "${EXPECTED_SUMS:-}" ] || die "EXPECTED_SUMS is not set"
    local tmp
    tmp="$(mktemp)"
    trap 'rm -f "${tmp:-}"' RETURN

    declare -A sums=()
    local tok name sha c
    for tok in $EXPECTED_SUMS; do
        [[ "$tok" =~ ^([a-z0-9-]+)=([0-9a-f]{64})$ ]] \
            || die "malformed checksum token: $tok"
        name="${BASH_REMATCH[1]}"
        sha="${BASH_REMATCH[2]}"
        [ -z "${sums[$name]+x}" ] || die "duplicate checksum for crate: $name"
        sums["$name"]="$sha"
    done

    [ "${#sums[@]}" -eq "${#crates[@]}" ] \
        || die "expected ${#crates[@]} checksums, got ${#sums[@]}"

    for c in "${crates[@]}"; do
        [ -n "${sums[$c]+x}" ] || die "missing checksum for crate: $c"
        printf '%s  ./%s-%s.crate\n' "${sums[$c]}" "$c" "$version" >> "$tmp"
    done

    LC_ALL=C sort "$tmp" > "$out"
}

cmd_preflight() {
    local mode="" sha="" tag="" repo="${GITHUB_REPOSITORY:-intendednull/funga}"
    local api_url="${GITHUB_API_URL:-https://api.github.com}"
    local out_ci="" out_notes="" out_github=""

    while [ $# -gt 0 ]; do
        case "$1" in
            --mode) mode=$2; shift 2 ;;
            --sha) sha=$2; shift 2 ;;
            --tag) tag=$2; shift 2 ;;
            --repo) repo=$2; shift 2 ;;
            --api-url) api_url=$2; shift 2 ;;
            --out-ci-checksums) out_ci=$2; shift 2 ;;
            --out-notes) out_notes=$2; shift 2 ;;
            --out-github) out_github=$2; shift 2 ;;
            *) die "unknown option for preflight: $1" ;;
        esac
    done

    [ "$mode" = "tag" ] || [ "$mode" = "dry-run" ] || die "--mode must be tag or dry-run"
    [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || die "--sha must be a 40-character commit hash"
    [ -n "$out_ci" ] || die "--out-ci-checksums is required"
    [ -n "$out_notes" ] || die "--out-notes is required"

    local head_sha
    head_sha="$(git rev-parse HEAD)"
    [ "$head_sha" = "$sha" ] || die "HEAD ($head_sha) does not match --sha ($sha)"

    if ! git rev-parse --verify -q refs/remotes/origin/main >/dev/null; then
        git fetch --no-tags origin refs/heads/main:refs/remotes/origin/main
    fi
    git merge-base --is-ancestor "$sha" refs/remotes/origin/main \
        || die "commit $sha is not on origin/main"

    local version
    version="$(read_version)"
    if [ "$mode" = "tag" ]; then
        [ "$tag" = "v$version" ] || die "tag '$tag' does not match Cargo.toml version 'v$version'"
    fi

    extract_notes "$version" "$out_notes"
    check_full_nightly "$api_url" "$repo" "$sha"
    fetch_ci_checksums "$api_url" "$repo" "$sha" "$version" "$out_ci"

    if [ -n "$out_github" ]; then
        printf 'version=%s\nsha=%s\n' "$version" "$sha" >> "$out_github"
    fi
    echo "Preflight passed for $version at $sha ($mode)"
}

cmd_compare() {
    local ci_sums="" version="" out_sums="" out_github=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --ci-checksums) ci_sums=$2; shift 2 ;;
            --version) version=$2; shift 2 ;;
            --out-checksums) out_sums=$2; shift 2 ;;
            --out-github) out_github=$2; shift 2 ;;
            *) die "unknown option for compare: $1" ;;
        esac
    done
    [ -f "$ci_sums" ] || die "--ci-checksums file not found"
    [ -n "$version" ] || version="$(read_version)"

    local local_sums
    local_sums="$(mktemp)"
    trap 'rm -f "${local_sums:-}"' RETURN
    hash_local_packages "$version" "$local_sums"

    if ! diff -u "$ci_sums" "$local_sums"; then
        die "built packages differ from CI's packages"
    fi

    if [ -n "$out_sums" ]; then
        cp "$local_sums" "$out_sums"
    fi

    local -a pairs=()
    local c sha
    for c in "${crates[@]}"; do
        sha="$(awk -v f="./$c-$version.crate" '$2 == f { print $1 }' "$local_sums")"
        [[ "$sha" =~ ^[0-9a-f]{64}$ ]] || die "failed to read checksum for $c"
        pairs+=("$c=$sha")
    done

    if [ -n "$out_github" ]; then
        printf 'checksums=%s\n' "${pairs[*]}" >> "$out_github"
    fi
    echo "All ${#crates[@]} packages match CI checksums"
}

cmd_decode_checksums() {
    local version="" out_sums=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --version) version=$2; shift 2 ;;
            --out-checksums) out_sums=$2; shift 2 ;;
            *) die "unknown option for decode-checksums: $1" ;;
        esac
    done
    [ -n "$version" ] || die "--version is required"
    [ -n "$out_sums" ] || die "--out-checksums is required"
    decode_checksums_env "$version" "$out_sums"
}

cmd_verify_local() {
    local version="" out_sums=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --version) version=$2; shift 2 ;;
            --out-checksums) out_sums=$2; shift 2 ;;
            *) die "unknown option for verify-local: $1" ;;
        esac
    done
    [ -n "$version" ] || die "--version is required"
    [ -n "$out_sums" ] || die "--out-checksums is required"

    local actual_version
    actual_version="$(read_version)"
    [ "$actual_version" = "$version" ] || die "Cargo.toml version $actual_version does not match expected $version"

    decode_checksums_env "$version" "$out_sums"

    local local_sums
    local_sums="$(mktemp)"
    trap 'rm -f "${local_sums:-}"' RETURN
    hash_local_packages "$version" "$local_sums"

    if ! diff -u "$out_sums" "$local_sums"; then
        die "packaged crates do not match verified checksums from prepare"
    fi
    echo "All ${#crates[@]} packaged crates match verified checksums"
}

cmd_extract_notes() {
    local version="" out_notes=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --version) version=$2; shift 2 ;;
            --out-notes) out_notes=$2; shift 2 ;;
            *) die "unknown option for extract-notes: $1" ;;
        esac
    done
    [ -n "$version" ] || version="$(read_version)"
    [ -n "$out_notes" ] || die "--out-notes is required"
    extract_notes "$version" "$out_notes"
}

sub="${1:-}"
[ -n "$sub" ] || die "usage: $0 <preflight|compare|decode-checksums|verify-local|extract-notes> ..."
shift
case "$sub" in
    preflight) cmd_preflight "$@" ;;
    compare) cmd_compare "$@" ;;
    decode-checksums) cmd_decode_checksums "$@" ;;
    verify-local) cmd_verify_local "$@" ;;
    extract-notes) cmd_extract_notes "$@" ;;
    *) die "unknown subcommand: $sub" ;;
esac
