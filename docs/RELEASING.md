# Releasing Funga

Releases are driven by [`.github/workflows/release.yml`](../.github/workflows/release.yml) when an
annotated tag `v<version>` on `main` is pushed.

## One-time GitHub setup

The `release` environment holds `CARGO_REGISTRY_TOKEN` and is restricted to tags matching `v*`.
A tag ruleset prevents existing `v*` tags from being moved or deleted.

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

## How a release goes

1. Prepare a release PR that updates `[workspace.package].version` and internal `funga-*` dependency
   versions in `Cargo.toml`, updates the lock files, and adds a `# <version>` section to `CHANGES.md`.
2. Merge the PR into `main`.
3. Wait for **CI** (`ci.yml`) and a **full Nightly** (`nightly.yml`, with `only_others=false`) to
   finish green on that exact commit of `main`. If a single Nightly job failed transiently (for
   example a macOS runner), use **Re-run failed jobs** on that Nightly run so all jobs are green in
   one run.
4. Optional dry run (does not enter `environment: release` or touch the key):
   ```bash
   gh workflow run release.yml -R intendednull/funga --ref main
   ```
5. Tag that commit of `main` and push the tag:
   ```bash
   git checkout main && git pull --ff-only
   git tag -a v<version> -m "<version>"
   git push origin v<version>
   ```
6. `release.yml` runs five jobs:
   - `prepare` (no key): checks that the commit is on `main`, every published crate matches the tag
     version, `CHANGES.md` has `# <version>`, a full Nightly (including macOS and Windows) and CI
     were green on that exact commit, `checks/advisories.sh` passes, and freshly built packages match
     CI's `packages` artifact byte-for-byte.
   - `publish` (`environment: release`, no actions, no cache): checks out the commit with plain `git`,
     packages with `--no-verify`, verifies every checksum against `prepare`, then uploads remaining
     crates in `checks/crates.sh` order with `cargo publish --locked --no-verify`.
   - `verify` (no key): downloads every `.crate` served by crates.io, compares its SHA-256 against the
     verified checksums, and runs `checks/tryout.sh <version>` against crates.io.
   - `release-page` (no key, `contents: write`): creates the GitHub Release for `v<version>` using the
     `# <version>` section of `CHANGES.md`.

## If a release stops halfway

- **Stopped in `prepare`:** fix the missing prerequisite (for example finish CI or full Nightly on
  that commit) and click **Re-run failed jobs** on the `Release` workflow run. Do not move the tag.
  If code on `main` must change, bump the version (`0.2.1`) and tag the new commit instead.
- **Stopped in `publish`:** `checks/publish.sh` queries crates.io before uploading. Any crate already
  on crates.io with the exact verified checksum is skipped; a different checksum or a yanked crate
  aborts immediately. Once the transient error clears, click **Re-run failed jobs** on the workflow
  run to publish the remaining crates and continue to `verify` and `release-page`.
- **Stopped in `verify` or `release-page`:** click **Re-run failed jobs**. `release-page` checks
  whether the GitHub Release already exists before creating it.

## Rotating the crates.io key

1. Create a new crates.io API token scoped to `publish-update` (plus `publish-new` only when adding
   a new crate) for the `funga-*` crates.
2. Write the token to a mode-`0600` file outside any repository and replace the environment secret:
   ```bash
   gh secret set CARGO_REGISTRY_TOKEN -R intendednull/funga --env release < /path/to/token-file
   ```
3. Delete the temporary file (or keep it only where local credentials live) and revoke the old token
   on crates.io.

## Releasing by hand (fallback)

If GitHub Actions is unavailable, publish from a clean checkout of `origin/main` after confirming CI
and full Nightly are green on `HEAD`:

```bash
checks/advisories.sh
checks/package.sh
# Compare target/package/*.crate sha256sum output against CI's packages artifact.
checks/publish.sh
checks/release-verify.sh --version <version> --checksums /path/to/verified-checksums.txt
checks/tryout.sh <version>
```

Then create the annotated tag `v<version>` (temporarily disabling `release.yml` first if you do not
want it to run) and create the GitHub Release with `gh release create v<version> --verify-tag`.

## How the crates.io key is kept out of reach

- **Pull requests and forks:** `CARGO_REGISTRY_TOKEN` lives only in `environment: release`, which
  GitHub restricts server-side to tags matching `v*`. A PR ref (`refs/pull/*`), fork branch, or any
  branch ref cannot enter `environment: release` even if a PR edits `.github/workflows/*.yml`.
  Fork PRs also never receive secrets.
- **Other branches and `workflow_dispatch`:** The environment policy specifies `type: tag`, so a
  branch named `v9.9.9` does not match. Manual `workflow_dispatch` runs `prepare` and `dry-run`
  only; `publish` requires `github.event_name == 'push' && github.ref_type == 'tag'`, so even
  dispatching on an existing `v*` tag skips `publish`.
- **Other workflows (`ci.yml`, `nightly.yml`, `docs.yml`):** None of them uses `environment: release`
  or triggers on `v*` tags, and `release.yml` uses no GitHub Actions cache, so a poisoned build
  cache from another branch or PR cannot reach `prepare` or `publish`.
- **Third-party actions and dependency build scripts:** `publish` uses zero GitHub Actions (`uses:`
  is absent), checks out the commit with plain `git`, rejects any `.cargo` config in the tree, uses
  a fresh `CARGO_HOME`, and passes `--no-verify` to `cargo publish` after `prepare` built and
  verified the identical `.crate` checksums. No `build.rs` or proc-macro runs in the job that holds
  the key. All actions in other jobs are pinned to full 40-character commit SHAs.
- **Log leakage:** `CARGO_REGISTRY_TOKEN` is scoped strictly to the single upload step of `publish`.
  Read-only crates.io API queries unset it (`env -u CARGO_REGISTRY_TOKEN`), tracing (`set -x`) and
  verbose flags are never enabled, and GitHub masks the secret in logs.
- **Moving or deleting tags:** The `Protect release tags` ruleset blocks updating, force-pushing,
  and deleting `refs/tags/v*`.
- **Trust boundary:** Anyone who can push a brand-new `v*` tag on GitHub controls which commit's
  `release.yml` runs on that tag push. Keep write access to the repository (or tag creation, if
  multiple maintainers are added later) limited to trusted maintainers, or add required reviewers to
  the `release` environment.
