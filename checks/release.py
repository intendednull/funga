"""Tie a release to a main push, the full Nightly and the CI package artifact."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib

REPO = "intendednull/funga"
CI = {"private data, layers, shared state", "lint", "test", "modules", "chat",
      "timing", "package", "window", "all checks"}
NIGHTLY = {"test on macos-15", "test on windows-2025", "known security holes",
           "ten rounds (1)", "ten rounds (2)", "chat crash sweeps (crypto)",
           "chat crash sweeps (room)", "chat crash sweeps (rest)", "stepped faults"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{REPO}/actions/{path}"]))


def green_run(workflow, sha):
    events, names = ({"push"}, CI) if workflow == "ci" else ({"schedule", "workflow_dispatch"}, NIGHTLY)
    runs = api(f"workflows/{workflow}.yml/runs?head_sha={sha}&branch=main&per_page=100")
    for run in runs["workflow_runs"]:
        if (run["head_sha"] != sha or run["head_branch"] != "main" or run["event"] not in events
                or run["path"] != f".github/workflows/{workflow}.yml"
                or run["head_repository"]["full_name"] != REPO):
            continue
        # Never fall back to an older success after a later failure or partial rerun.
        require(run["status"] == "completed" and run["conclusion"] == "success",
                f"{workflow} has no current successful result on {sha}")
        number = int(run["id"])
        page = api(f"runs/{number}/jobs?filter=latest&per_page=100")
        jobs = page["jobs"]
        require(len(jobs) == page["total_count"] == len(names)
                and {j["name"] for j in jobs} == names
                and all(j["conclusion"] == "success" and j["head_sha"] == sha for j in jobs),
                f"incomplete or failed {workflow} jobs in run {number}")
        print(f"{workflow} passed on {sha} in run {number}")
        return number
    raise ValueError(f"missing {workflow} run on main at {sha}")


def version_and_notes(sha, tag, crates):
    require(re.fullmatch("[0-9a-f]{40}", sha) and git("rev-parse", "HEAD") == sha, "wrong checkout")
    subprocess.run(["git", "merge-base", "--is-ancestor", sha, "origin/main"], check=True)
    require(not git("status", "--porcelain"), "dirty checkout")
    workspace = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]
    version = workspace["package"]["version"]
    require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", version), "invalid version")
    for name in crates:
        require(workspace["dependencies"][name]["version"] == "=" + version, f"stale pin for {name}")
    if tag is not None:
        require(tag == "v" + version, "tag/version mismatch")
        require(git("cat-file", "-t", f"refs/tags/{tag}") == "tag", "expected an annotated tag")
        require(git("rev-parse", f"refs/tags/{tag}^{{commit}}") == sha, "tag points elsewhere")
    parts = re.split(r"^# ", Path("CHANGES.md").read_text(), flags=re.M)
    notes = [s.partition("\n")[2].strip() for s in parts[1:] if s.partition("\n")[0] == version]
    require(len(notes) == 1 and notes[0], f"expected a release section for {version}")
    return version, notes[0]


def checksums(directory, crates, version):
    files = {name: directory / f"{name}-{version}.crate" for name in crates}
    require(set(directory.iterdir()) == set(files.values()), "incomplete or unexpected CI packages")
    return {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in files.items()}


def prepare(args):
    version, notes = version_and_notes(args.sha, args.tag, args.crates)
    green_run("nightly", args.sha)
    run = green_run("ci", args.sha)
    folder = args.out / "packages"
    folder.mkdir(parents=True)
    subprocess.run(["gh", "run", "download", str(run), "-R", REPO, "--name", "packages",
                    "--dir", str(folder)], check=True)
    sums = checksums(folder, args.crates, version)
    manifest = dict(sha=args.sha, version=version, run=run, sums=sums)
    (args.out / "evidence.json").write_text(json.dumps(manifest) + "\n")
    (args.out / "notes.md").write_text(notes + "\n")


def compare(args):
    manifest = json.loads((args.out / "evidence.json").read_text())
    require(manifest["sha"] == git("rev-parse", "HEAD"), "checkout changed")
    local = Path(os.getenv("CARGO_TARGET_DIR", "target")) / "package"
    for name in args.crates:
        path = local / f'{name}-{manifest["version"]}.crate'
        require(hashlib.sha256(path.read_bytes()).hexdigest() == manifest["sums"][name],
                f"{name} differs from CI")
    encoded = json.dumps(manifest, separators=(",", ":"))
    (args.out / "manifest.json").write_text(encoded + "\n")
    if args.output:
        with args.output.open("a") as output:
            print("manifest=" + encoded, file=output)
    print("All rebuilt packages match CI")


def check_page(page, version, notes):
    require(page["tagName"] == "v" + version and page["name"] == version
            and page["isDraft"] is False and page["publishedAt"]
            and page["isPrerelease"] == ("-" in version)
            and page["body"].replace("\r\n", "\n").strip() == notes,
            "existing release does not match the published version and notes")


def release_page(args):
    require(args.tag, "missing tag")
    version, notes = version_and_notes(args.sha, args.tag, args.crates)
    fields = "tagName,name,body,isDraft,publishedAt,isPrerelease"
    view = ["gh", "release", "view", args.tag, "-R", REPO, "--json", fields]
    page = subprocess.run(view, capture_output=True)
    if page.returncode:
        # Creation never edits an existing page. Confirm its published state afterwards.
        flags = ["--prerelease"] if "-" in version else []
        subprocess.run(["gh", "release", "create", args.tag, "-R", REPO, "--verify-tag",
                        "--title", version, "--notes-file", "-", *flags], input=notes.encode(), check=True)
        page = subprocess.run(view, capture_output=True, check=True)
    check_page(json.loads(page.stdout), version, notes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = {"prepare": prepare, "compare": compare, "page": release_page}
    parser.add_argument("command", choices=commands)
    parser.add_argument("out", type=Path)
    parser.add_argument("crates", nargs="+")
    parser.add_argument("--sha")
    parser.add_argument("--tag")
    parser.add_argument("--output", type=Path)
    opts = parser.parse_args()
    try:
        commands[opts.command](opts)
    except (KeyError, TypeError, ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"Release check failed: {exc}\n")
