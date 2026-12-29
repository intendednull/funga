#!/usr/bin/env bash
# Fast-forward `main` to a reviewed, CI-green pull request commit without using
# GitHub's merge button or `gh pr merge`.
#
# Usage: checks/land.sh <branch> [owner/repo]
# Requires: git, gh (authenticated), clean working tree, no-reply git user.email.
set -euo pipefail

if [ $# -lt 1 ] || [ $# -gt 2 ]; then
    echo "usage: $0 <branch> [owner/repo]" >&2
    exit 2
fi

branch="$1"
if [ "$branch" = "main" ]; then
    echo "refusing to land main onto itself" >&2
    exit 2
fi

if [ -n "$(git status --porcelain)" ]; then
    echo "working tree is not clean; commit or stash changes first" >&2
    exit 1
fi

repo="${2:-}"
if [ -z "$repo" ]; then
    repo="$(gh repo view --json nameWithOwner --jq .nameWithOwner)"
fi

git fetch -q origin main "$branch"
main_sha="$(git rev-parse origin/main)"
branch_sha="$(git rev-parse "origin/$branch")"

if [ "$(git merge-base "$main_sha" "$branch_sha")" != "$main_sha" ]; then
    echo "$branch is not up to date with origin/main: rebase, push, and wait for CI" >&2
    exit 1
fi

if [ "$main_sha" = "$branch_sha" ]; then
    echo "$branch has no new commits ahead of origin/main" >&2
    exit 1
fi

# Verify every commit being landed uses a GitHub no-reply address.
bad_addrs="$(git log --format='%ae%n%ce' "$main_sha..$branch_sha" \
    | grep -vE '@users\.noreply\.github\.com$|^noreply@github\.com$' || true)"
if [ -n "$bad_addrs" ]; then
    echo "refusing to land: non-noreply email found in commits:" >&2
    echo "$bad_addrs" >&2
    exit 1
fi

# Require the aggregate CI check ("all checks") to be green on this exact commit.
conclusion="$(gh api "repos/$repo/commits/$branch_sha/check-runs" \
    --jq '[.check_runs[] | select(.name == "all checks") | .conclusion] | last // ""')"
if [ "$conclusion" != "success" ]; then
    echo "refusing to land: 'all checks' on $branch_sha is '${conclusion:-missing}', not 'success'" >&2
    exit 1
fi

git switch -q main
git merge -q --ff-only "$branch_sha"
git push origin main
git push -q origin --delete "$branch" || true
git branch -d "$branch" 2>/dev/null || true
echo "landed $branch ($branch_sha) onto main"
