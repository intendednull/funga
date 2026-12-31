"""Exercise the recovery command without contacting GitHub."""
import json
import unittest
from unittest.mock import patch

import retry_nightly


class Recovery(unittest.TestCase):
    def setUp(self):
        self.run = dict(path=".github/workflows/nightly.yml", head_branch="main",
                        event="schedule", run_attempt=1, status="completed", conclusion="failure")
        self.mac = dict(name="test on macos-15", id=42, conclusion="cancelled",
                        runner_id=0, runner_name="", steps=[], labels=["macos-15"])
        self.jobs = dict(total_count=9, jobs=[self.mac] + [dict(conclusion="success") for _ in range(8)])
        self.annotations = [dict(annotation_level="failure", message=
            "The job was not acquired by Runner of type hosted even after multiple attempts")]
        self.reruns = []
        self.another_attempt = False
        self.responses = {
            "actions/runs/17": self.run,
            "actions/runs/17/jobs?per_page=100": self.jobs,
            "check-runs/42/annotations": self.annotations,
        }

    def gh(self, args, **kwargs):
        if args[:2] == ["gh", "api"]:
            prefix = "repos/intendednull/funga/"
            self.assertTrue(args[2].startswith(prefix))
            path = args[2][len(prefix):]
            if self.another_attempt and path.endswith("/annotations"):
                self.run.update(run_attempt=2, status="queued")
            return json.dumps(self.responses[path])
        self.reruns.append(args)
        return ""

    def check(self, apply=False):
        with patch("subprocess.check_output", self.gh):
            return retry_nightly.recover(17, apply)

    def test_only_an_explicit_retry_submits_the_one_missed_job(self):
        self.assertEqual(self.check(), 42)
        self.assertEqual(self.reruns, [])
        self.assertEqual(self.check(True), 42)
        self.assertEqual(self.reruns, [
            ["gh", "run", "rerun", "17", "--job", "42", "-R", "intendednull/funga"]
        ])

    def test_someone_already_retried_while_we_checked(self):
        self.another_attempt = True
        with self.assertRaises(ValueError):
            self.check(True)
        self.assertEqual(self.reruns, [])

    def test_ineligible_runs_never_submit(self):
        for target, changes in [
            (self.run, dict(path=".github/workflows/ci.yml")),
            (self.run, dict(head_branch="other")),
            (self.run, dict(event="workflow_dispatch")),
            (self.run, dict(run_attempt=2)),
            (self.run, dict(status="in_progress")),
            (self.run, dict(conclusion="cancelled")),
            (self.jobs, dict(total_count=10)),
            (self.jobs["jobs"][1], dict(conclusion="failure")),
            (self.jobs["jobs"][1], dict(conclusion="cancelled")),
            (self.mac, dict(name="test on windows-2025")),
            (self.mac, dict(labels=["self-hosted"])),
            (self.mac, dict(conclusion="failure")),
            (self.mac, dict(steps=[dict(name="Run tests")])),
            (self.mac, dict(runner_id=1)),
            (self.mac, dict(runner_name="assigned")),
            (self.annotations[0], dict(message="Cancelled by a user")),
            (self.annotations[0], dict(annotation_level="notice")),
        ]:
            with self.subTest(changes=changes), patch.dict(target, changes):
                with self.assertRaises(ValueError):
                    self.check(True)
        self.assertEqual(self.reruns, [])


if __name__ == "__main__":
    unittest.main()
