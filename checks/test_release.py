"""Offline release rehearsal. No token, network access or registry write."""
import hashlib
import io
import json
import os
from types import SimpleNamespace
from pathlib import Path
import struct
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import registry
import release

SHA = "1" * 40
OTHER = "2" * 40
VERSION = "1.2.3"
CRATES = ["funga-first", "funga-second", "funga-last"]


def archive(name, dependency, sha=SHA):
    manifest = f'''[package]
name = "{name}"
version = "{VERSION}"
readme = "README.md"
license = "MIT"
description = "Fixture"
'''
    if dependency:
        manifest += f'[dependencies.{dependency}]\nversion = "={VERSION}"\n'
    files = {"Cargo.toml": manifest, "README.md": "A small crate",
             ".cargo_vcs_info.json": json.dumps({"git": {"sha1": sha}, "path_in_vcs": f"crates/{name}"})}
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for file, text in files.items():
            item = tarfile.TarInfo(f"{name}-{VERSION}/{file}")
            item.size = len(text.encode())
            tar.addfile(item, io.BytesIO(text.encode()))
    return buf.getvalue()


class GateTests(unittest.TestCase):
    def test_tag_revision_and_pins(self):
        workspace = '[workspace.package]\nversion="1.2.3"\n[workspace.dependencies]\n'
        workspace += ''.join(f'{name} = {{version="=1.2.3"}}\n' for name in CRATES)

        def check(tag="v1.2.3", head=SHA, tagged=SHA, kind="tag", manifest=workspace, notes="# 1.2.3\nOK"):
            with (patch.object(release, "git", side_effect=[head, "", kind, tagged]),
                  patch.object(release.subprocess, "run") as ancestry,
                  patch.object(Path, "read_text", side_effect=[manifest, notes])):
                result = release.version_and_notes(SHA, tag, CRATES)
                ancestry.assert_called_once_with(["git", "merge-base", "--is-ancestor", SHA, "origin/main"], check=True)
                return result

        self.assertEqual(check(), (VERSION, "OK"))
        for bad in [dict(tag="v1.2.4"), dict(head=OTHER), dict(tagged=OTHER), dict(kind="commit"),
                    dict(manifest=workspace.replace("=1.2.3", "=1.2.2")), dict(notes="# Unreleased\n")]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check(**bad)

    def test_retry_checks_published_page_and_preserves_existing_content(self):
        page = dict(name=VERSION, tagName="v" + VERSION, isDraft=False, publishedAt="2026-01-01",
                    isPrerelease=False, body="First\r\nSecond\r\n")
        args = SimpleNamespace(sha=SHA, tag="v" + VERSION, crates=CRATES)
        for change in [{}, dict(isDraft=True), dict(publishedAt=None), dict(body="other"),
                       dict(name="wrong"), dict(tagName="wrong"), dict(isPrerelease=True)]:
            response = SimpleNamespace(returncode=0, stdout=json.dumps(page | change))
            with (self.subTest(change=change),
                  patch.object(release, "version_and_notes", return_value=(VERSION, "First\nSecond")),
                  patch.object(release.subprocess, "run", return_value=response) as call):
                if change:
                    with self.assertRaisesRegex(ValueError, "existing release"):
                        release.release_page(args)
                else:
                    release.release_page(args)
                call.assert_called_once()
                self.assertEqual(call.call_args.args[0][:3], ["gh", "release", "view"])

    def test_only_complete_runs_at_the_selected_revision(self):
        for workflow, event, names in [("nightly", "schedule", release.NIGHTLY), ("ci", "push", release.CI)]:
            run = dict(id=12, path=f".github/workflows/{workflow}.yml", head_sha=SHA, head_branch="main",
                       head_repository={"full_name": release.REPO}, event=event, status="completed",
                       conclusion="success")
            jobs = [dict(name=n, conclusion="success", head_sha=SHA) for n in sorted(names)]

            def check(changes=None, rows=jobs, total=None):
                replies = [{"workflow_runs": [run | (changes or {})]},
                           {"jobs": rows, "total_count": len(rows) if total is None else total}]
                with patch.object(release, "api", side_effect=replies):
                    return release.green_run(workflow, SHA)

            self.assertEqual(check(), 12)
            for change in [dict(head_sha=OTHER), dict(event="pull_request"), dict(head_branch="work"),
                           dict(conclusion="failure"), dict(status="in_progress")]:
                with self.subTest(workflow=workflow, change=change), self.assertRaises(ValueError):
                    check(change)
            for i in range(len(jobs)):
                with self.subTest(workflow=workflow, missing=jobs[i]), self.assertRaises(ValueError):
                    check(rows=jobs[:i] + jobs[i+1:])
            for bad in [dict(head_sha=OTHER), dict(conclusion="skipped"), dict(name=jobs[1]["name"])]:
                with self.assertRaises(ValueError):
                    check(rows=[jobs[0] | bad] + jobs[1:])
            with self.assertRaises(ValueError):
                check(total=len(jobs) + 1)


class PackageTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.blobs = {}
        for name, dep in zip(CRATES, [None] + CRATES[:-1]):
            self.blobs[name] = archive(name, dep)
            self.path(name).write_bytes(self.blobs[name])
        self.sums = release.checksums(self.folder, CRATES, VERSION)
        self.manifest = dict(sha=SHA, version=VERSION, sums=self.sums)
        self.index = {}
        self.uploads = []
        self.start_patch("get", self.read)
        self.start_patch("upload", self.write)

    def start_patch(self, name, function):
        mock = patch.object(registry, name, side_effect=function)
        mock.start()
        self.addCleanup(mock.stop)

    def path(self, name):
        return self.folder / f"{name}-{VERSION}.crate"

    def read(self, url):
        if url.startswith("https://static.crates.io/crates/"):
            return self.blobs[url.split("/")[-2]]
        return self.index.get(url.split("/")[-1])

    def write(self, payload, _key):
        size, = struct.unpack_from("<I", payload)
        info = json.loads(payload[4:4+size])
        length, = struct.unpack_from("<I", payload, 4+size)
        blob = payload[8+size:]
        name = info["name"]
        self.assertNotIn(name, self.index)
        self.assertEqual(len(blob), length)
        self.assertEqual(blob, self.blobs[name])
        self.assertEqual(info["vers"], VERSION)
        self.assertEqual(info["readme"], "A small crate")
        self.assertTrue(all(d["name"] in self.index for d in info["deps"]))
        self.uploads.append(name)
        self.index[name] = json.dumps(dict(name=name, vers=VERSION, yanked=False,
                                           cksum=hashlib.sha256(blob).hexdigest())).encode()

    def publish(self):
        registry.run("publish", self.folder, self.manifest, CRATES, object())

    def test_plan_resume_and_verify(self):
        registry.run("plan", self.folder, self.manifest, CRATES)
        self.assertFalse(self.uploads)
        with patch.object(registry, "upload", side_effect=[None]):
            with patch.object(registry.time, "sleep"), self.assertRaisesRegex(ValueError, "not yet"):
                self.publish()
        # Simulate interruption after the first successful upload.
        def interrupt(payload, key):
            self.write(payload, key)
            raise InterruptedError

        with patch.object(registry, "upload", side_effect=interrupt), self.assertRaises(InterruptedError):
            self.publish()
        self.assertEqual(self.uploads, CRATES[:1])
        self.publish()
        self.publish()
        self.assertEqual(self.uploads, CRATES)
        registry.run("verify", self.folder, self.manifest, CRATES)
        self.blobs[CRATES[-1]] = b"altered"
        with self.assertRaisesRegex(ValueError, "download differs"):
            registry.run("verify", self.folder, self.manifest, CRATES)

    def test_rehearsal_requires_a_matching_rebuild(self):
        args = SimpleNamespace(out=self.folder / "proof", crates=CRATES, sha=SHA, tag="v1.2.3",
                               output=self.folder / "outputs")

        def download(command, check):
            self.assertTrue(check)
            self.assertEqual(command[:4], ["gh", "run", "download", "12"])
            for name, blob in self.blobs.items():
                (args.out / "packages" / self.path(name).name).write_bytes(blob)

        with (patch.object(release, "version_and_notes", return_value=(VERSION, "notes")),
              patch.object(release, "green_run", side_effect=[11, 12]),
              patch.object(release.subprocess, "run", side_effect=download)):
            release.prepare(args)
        proof = args.out / "manifest.json"
        local = self.folder / "package"
        local.mkdir()
        for name, blob in self.blobs.items():
            (local / self.path(name).name).write_bytes(blob)
        with patch.object(release, "git", return_value=SHA), patch.dict(os.environ, CARGO_TARGET_DIR=str(self.folder)):
            (local / self.path(CRATES[-1]).name).write_bytes(b"wrong")
            with self.assertRaisesRegex(ValueError, "differs from CI"):
                release.compare(args)
            self.assertFalse(proof.exists())
            (local / self.path(CRATES[-1]).name).write_bytes(self.blobs[CRATES[-1]])
            release.compare(args)
        manifest = json.loads(proof.read_text())
        self.assertEqual(manifest, self.manifest | {"run": 12})
        self.assertEqual(manifest, json.loads(args.output.read_text().removeprefix("manifest=")))
        registry.run("plan", args.out / "packages", manifest, CRATES)
        self.assertFalse(self.uploads)

    def test_bad_package_or_order_stops_before_any_upload(self):
        with self.assertRaisesRegex(ValueError, "order"):
            registry.run("plan", self.folder, self.manifest, CRATES[::-1])
        last = CRATES[-1]
        self.path(last).write_bytes(b"altered")
        with self.assertRaisesRegex(ValueError, "differs from CI"):
            self.publish()
        self.path(last).write_bytes(archive(last, CRATES[1], OTHER))
        self.sums[last] = hashlib.sha256(self.path(last).read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError, "revision"):
            self.publish()
        self.assertFalse(self.uploads)

    def test_registry_ahead_of_index_never_repeats_upload(self):
        name = CRATES[0]
        data = dict(version=dict(crate=name, num=VERSION, yanked=False, checksum=self.sums[name]))
        with (patch.object(registry, "get", side_effect=[None, json.dumps(data)]),
              self.assertRaisesRegex(ValueError, "already published")):
            self.publish()
        self.assertFalse(self.uploads)

    def test_conflicting_or_yanked_version_stops_before_any_upload(self):
        last = CRATES[-1]
        for yanked, checksum in [(True, self.sums[last]), (False, "0" * 64)]:
            self.index[last] = json.dumps(dict(name=last, vers=VERSION, yanked=yanked, cksum=checksum)).encode()
            with self.assertRaisesRegex(ValueError, "yanked or has a different checksum"):
                self.publish()
        self.assertFalse(self.uploads)


if __name__ == "__main__":
    unittest.main()
