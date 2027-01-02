"""Exercise the upload encoder on real packages in CI without any registry access."""
import hashlib
from pathlib import Path
import sys

import registry
from release import git

folder, version, *names = sys.argv[1:]
root = Path(folder)
sums = {}
for name in names:
    file = root / f"{name}-{version}.crate"
    sums[name] = hashlib.sha256(file.read_bytes()).hexdigest()
    print(f"{sums[name]}  ./{file.name}")
registry.packages(root, dict(version=version, sums=sums, sha=git("rev-parse", "HEAD")), names)
