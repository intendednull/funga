#!/usr/bin/env python3
"""Inspect a scheduled Funga nightly. Pass --retry to rerun only a missed macOS job."""
import argparse
import json
import subprocess

REPO = "intendednull/funga"
MISSED = "The job was not acquired by Runner of type hosted even after multiple attempts"


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{REPO}/{path}"]))


def recover(run_id, apply):
    path = f"actions/runs/{run_id}"
    run = api(path)
    expected = {
        "path": ".github/workflows/nightly.yml",
        "head_branch": "main",
        "event": "schedule",
        "status": "completed",
        "conclusion": "failure",
        "run_attempt": 1,
    }
    if any(run.get(k) != v for k, v in expected.items()):
        raise ValueError("expected a failed first attempt of the scheduled Nightly on main")

    page = api(f"{path}/jobs?per_page=100")
    jobs = page["jobs"]
    if len(jobs) != page["total_count"] or len(jobs) < 2:
        raise ValueError("incomplete job list")
    missed = [j for j in jobs if j.get("conclusion") != "success"]
    if len(missed) != 1:
        raise ValueError("expected exactly one unsuccessful job")
    job = missed[0]
    if (job.get("name") != "test on macos-15" or job.get("labels") != ["macos-15"]
            or job.get("conclusion") != "cancelled" or job.get("steps") != []
            or job.get("runner_id") != 0 or job.get("runner_name") != ""):
        raise ValueError("expected a cancelled macos-15 job with no runner and no steps")

    job_id = int(job["id"])
    notes = api(f"check-runs/{job_id}/annotations")
    failures = [n.get("message") for n in notes if n.get("annotation_level") == "failure"]
    if failures != [MISSED]:
        raise ValueError("GitHub did not confirm a hosted runner acquisition failure")
    if apply:
        # A maintainer may have already requested a retry during inspection.
        latest = api(path)
        if any(latest.get(k) != v for k, v in expected.items()):
            raise ValueError("the run changed during inspection")
        subprocess.check_output(["gh", "run", "rerun", str(run_id), "--job", str(job_id), "-R", REPO])
    return job_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", type=int)
    parser.add_argument("--retry", action="store_true", help="submit the retry using your gh account")
    args = parser.parse_args()
    try:
        job_id = recover(args.run_id, args.retry)
    except (ValueError, KeyError, TypeError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Nightly {args.run_id}: {error}\n")
    print(f"Nightly {args.run_id}, macOS job {job_id}: " +
          ("retry requested" if args.retry else "eligible for --retry (inspection only)"))
