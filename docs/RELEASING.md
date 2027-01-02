# Releasing Funga

Releases are driven by [`.github/workflows/release.yml`](../.github/workflows/release.yml) when an
annotated tag `v<version>` on `main` is pushed.

## One-time GitHub setup

Only the repository owner should make these changes. Inspect the existing
[environment](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments)
and [rulesets](https://docs.github.com/en/rest/repos/rules) first. Preserve any
stricter protections. Restrict creation of new `v*` tags to trusted release
maintainers or require approval on the environment. Protecting existing
tags alone does not limit who can create a tag pointing to a different
workflow. Review the exact commit before creating or approving a tag.

Use a token limited to publishing the intended crates. Store it only in
the `release` environment after verifying the tag-only policy. The commands
below assume a new environment. To rotate the key, replace its value from
a private file outside the checkout, then revoke the old key.

```bash
# 1. Configure the release environment for custom deployment policies only.
gh api -X PUT repos/intendednull/funga/environments/release --input - <<'EOF'
{
  "deployment_branch_policy": {
    "protected_branches": false,
    "custom_branch_policies": true
  }
}
EOF

# 2. Restrict the release environment to tags matching v* (inspect first and remove any other policies).
gh api repos/intendednull/funga/environments/release/deployment-branch-policies
gh api -X POST repos/intendednull/funga/environments/release/deployment-branch-policies \
  -f name='v*' -f type='tag'

# 3. Protect v* tags from update, force-push, and deletion.
gh api -X POST repos/intendednull/funga/rulesets --input - <<'EOF'
{
  "name": "Protect release tags",
  "target": "tag",
  "enforcement": "active",
  "bypass_actors": [],
  "conditions": {
    "ref_name": {
      "include": ["refs/tags/v*"],
      "exclude": []
    }
  },
  "rules": [
    { "type": "deletion" },
    { "type": "update" },
    { "type": "non_fast_forward" }
  ]
}
EOF

# 4. Store the crates.io token in the release environment (never as a repository secret,
#    and never on a command line — pipe it from a file readable only by you).
gh secret set CARGO_REGISTRY_TOKEN -R intendednull/funga --env release < /path/to/token-file
gh secret list -R intendednull/funga --env release
```

## Rehearse first

Claim the release role before changing versions. Update the workspace
version, exact pins, lockfiles and the version section of `CHANGES.md`
together. Follow [the landing rules](../CONTRIBUTING.md) and wait for
CI and the full Nightly on the selected main commit.

Run **Release** manually on `main`. Only preparation runs. It checks the
commit, release notes and every job, downloads that main push's CI archives,
rebuilds with the lockfile and compares the SHA-256 digests. It shows the
upload plan without entering the release environment. A shortened Nightly
or expired CI artifact requires a fresh complete run. If job names change,
update the expected sets in `checks/release.py`. For a fully offline
rehearsal use `python3 -B checks/test_release.py -b`.

## Release and resume

With release approval, push an annotated `v<version>` tag at the reviewed
commit. The workflow repeats preparation and verifies the tag. Only the
tag job with the release environment can publish. It retrieves the original
CI archives in a fresh runner without actions, caches or builds. The
uploader checks all bytes, internal pins and dependency order before using
the [Cargo registry protocol](https://doc.rust-lang.org/cargo/reference/registry-web-api.html#publish).
It sends those same bytes and waits for the index between crates.

After an interruption, check the registry before rerunning. A matching
indexed version is skipped. Wait if the registry has the version but the
index has yet to catch up. Stop on a different checksum or a yanked
version. Never move a tag. A code fix needs a new revision and version.
Separate jobs verify downloads, build a clean consumer and write the
release page. A retry accepts an existing page only if it is published
with the expected tag, title, prerelease status and notes. Resolve any
mismatch before retrying. Only the last job has repository write access.

## Manual fallback

Use a clean checkout of the approved commit, authenticated read access to
GitHub Actions and a fresh directory outside the checkout. In Bash, set
`version` and `key_file` to the approved version and a private file path.
Keep tag automation and manual publication mutually exclusive.

```bash
set -euo pipefail
git fetch origin main
out=$(mktemp -d)
checks/release-check.sh prepare "$out" --sha "$(git rev-parse HEAD)"
checks/advisories.sh
checks/package.sh
checks/release-check.sh compare "$out"
checks/publish.sh "$out" plan
```

Only after confirming the version and plan and receiving release approval,
run the following in the same shell. Verify the tag and release page
separately if automation is unavailable.

```bash
test "$(jq -r .version "$out/manifest.json")" = "$version"
checks/publish.sh "$out" publish "$key_file"
checks/publish.sh "$out" verify
checks/tryout.sh "$version"
```
