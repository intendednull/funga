"""Rehearse, publish or verify the exact .crate files selected by release.py."""
import argparse
import hashlib
import http.client
import io
import json
from pathlib import Path
import re
import struct
import tarfile
import time
import tomllib
import urllib.error
import urllib.request

USER_AGENT = "funga-release (https://github.com/intendednull/funga)"


def require(test, reason):
    if not test:
        raise ValueError(reason)


def dependencies(doc, target=None):
    for section, kind in [("dependencies", "normal"), ("dev-dependencies", "dev"),
                          ("build-dependencies", "build")]:
        for alias, dep in doc.get(section, {}).items():
            require(not {"registry", "registry-index", "git", "path"}.intersection(dep),
                    f"unexpected source for {alias}")
            yield dict(name=dep.get("package", alias), version_req=dep["version"],
                       features=dep.get("features", []), optional=dep.get("optional", False),
                       default_features=dep.get("default-features", True), target=target,
                       kind=kind, registry=None, explicit_name_in_toml=alias if "package" in dep else None)


def metadata(blob, name, version, sha):
    # Read Cargo's normalized manifest. Never extract or execute the package.
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r:gz") as archive:
        def read(path):
            member = archive.getmember(f"{name}-{version}/{path}")
            require(member.isfile(), f"expected a regular {path} in {name}")
            return archive.extractfile(member).read().decode()

        vcs = json.loads(read(".cargo_vcs_info.json"))
        require(vcs["git"] == {"sha1": sha} and vcs["path_in_vcs"] == f"crates/{name}",
                f"{name} is from another revision or directory")
        doc = tomllib.loads(read("Cargo.toml"))
        pkg = doc["package"]
        require(pkg["name"] == name and pkg["version"] == version, f"wrong package for {name}")
        require(pkg.get("publish", True) is True, f"restricted publication for {name}")
        deps = list(dependencies(doc))
        for target, section in doc.get("target", {}).items():
            deps.extend(dependencies(section, target))
        info = {key: pkg.get(key) for key in
                ("description", "homepage", "documentation", "license", "license-file", "repository")}
        info["license_file"] = info.pop("license-file")
        for key in ("authors", "keywords", "categories"):
            info[key] = pkg.get(key, [])
        info.update(name=name, vers=version, deps=deps, features=doc.get("features", {}),
                    rust_version=pkg.get("rust-version"), links=pkg.get("links"), badges=doc.get("badges", {}),
                    readme_file=pkg["readme"], readme=read(pkg["readme"]))
        return info


def message(info, blob):
    # https://doc.rust-lang.org/cargo/reference/registry-web-api.html#publish
    data = json.dumps(info).encode()
    return struct.pack("<I", len(data)) + data + struct.pack("<I", len(blob)) + blob


def packages(folder, manifest, crates):
    version, sha, sums = manifest["version"], manifest["sha"], manifest["sums"]
    require(re.fullmatch("[0-9a-f]{40}", sha), "bad revision")
    require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", version), "bad version")
    require(set(crates) == sums.keys() and len(crates) == len(sums), "incomplete package set")
    checked = {}
    for name in crates:
        blob = (folder / f"{name}-{version}.crate").read_bytes()
        require(hashlib.sha256(blob).hexdigest() == sums[name], f"{name} differs from CI")
        info = metadata(blob, name, version, sha)
        for dep in info["deps"]:
            if dep["name"].startswith("funga-"):
                require(dep["name"] in checked and dep["version_req"] == "=" + version,
                        f"wrong order or pin for {dep['name']} in {name}")
        checked[name] = message(info, blob)
    return checked


def get(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    finally:
        time.sleep(1)


def indexed(name, version, digest):
    # All Funga crate names use the same sparse index prefix.
    data = get(f"https://index.crates.io/fu/ng/{name}")
    if data is not None:
        for line in data.splitlines():
            item = json.loads(line)
            if item["vers"] == version:
                require(item["name"] == name and not item["yanked"] and item["cksum"] == digest,
                        f"{name} {version} is yanked or has a different checksum")
                return True
    return False


def already_published(name, version, digest):
    if indexed(name, version, digest):
        return True
    # An interrupted upload can already be accepted while the index still lags.
    data = get(f"https://crates.io/api/v1/crates/{name}/{version}")
    if data is None:
        return False
    row = json.loads(data)["version"]
    require(row["crate"] == name and row["num"] == version and not row["yanked"]
            and row["checksum"] == digest, f"{name} conflicts with the registry")
    raise ValueError(f"{name} already published but not yet indexed, retry later")


def upload(payload, key_path):
    # No redirects, subprocesses, configurable endpoint or logging of response bodies.
    conn = http.client.HTTPSConnection("crates.io", timeout=90)
    try:
        conn.request("PUT", "/api/v1/crates/new", body=payload, headers={
            "Authorization": key_path.read_text().strip(), "Content-Type": "application/octet-stream",
            "Accept": "application/json", "User-Agent": USER_AGENT,
        })
        reply = conn.getresponse()
        require(200 <= reply.status < 300 and not json.loads(reply.read()).get("errors"),
                "registry refused publication")
    except (OSError, ValueError, http.client.HTTPException):
        raise ValueError("upload not confirmed, check the registry before resuming") from None
    finally:
        conn.close()


def run(mode, folder, manifest, crates, key_path=None):
    require(mode in ("plan", "publish", "verify"), "unknown mode")
    require((mode == "publish") == (key_path is not None), "only publish takes a key file")
    version, sums = manifest["version"], manifest["sums"]
    payloads = packages(folder, manifest, crates)
    # Reject a conflicting version anywhere in the set before uploading the first crate.
    present = {name for name in crates if already_published(name, version, sums[name])}
    for name, payload in payloads.items():
        if mode == "verify":
            require(name in present, f"{name} is not in the index")
            blob = get(f"https://static.crates.io/crates/{name}/{name}-{version}.crate")
            require(blob and hashlib.sha256(blob).hexdigest() == sums[name], f"download differs for {name}")
            print(f"{name} {version}: download verified")
        elif name in present:
            print(f"{name} {version}: already published with the same digest")
        elif mode == "plan":
            print(f"{name} {version}: would upload {sums[name]}")
        else:
            if already_published(name, version, sums[name]):
                continue
            print(f"{name} {version}: uploading verified bytes", flush=True)
            upload(payload, key_path)
            for _ in range(30):
                if indexed(name, version, sums[name]):
                    break
                time.sleep(3)
            else:
                raise ValueError(f"{name} not yet in index, stop and check before resuming")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["plan", "verify", "publish"])
    parser.add_argument("directory", type=Path)
    parser.add_argument("crates", nargs="+")
    parser.add_argument("--key-file", type=Path)
    args = parser.parse_args()
    try:
        manifest = json.loads((args.directory / "manifest.json").read_text())
        run(args.mode, args.directory / "packages", manifest, args.crates, args.key_file)
    except (OSError, ValueError, KeyError, TypeError, tarfile.TarError, http.client.HTTPException) as error:
        parser.exit(1, f"Stopped: {error}\n")
