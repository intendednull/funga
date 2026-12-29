#!/usr/bin/env bash
# Fetches the DejaVu fonts, with which Mycena's tests measure text, and says where they are: MYCENA_TEST_FONT_DIR="$(checks/fonts.sh)".
# For systems that don't have them as a package.
set -euo pipefail
cd "$(dirname "$0")/.."
sum=7576310b219e04159d35ff61dd4a4ec4cdba4f35c00e002a136f00e96a908b0a
to="$PWD/target/fonts"
mkdir -p "$to"
# On Windows, Python and Rust know the path only in this form.
if command -v cygpath > /dev/null; then to="$(cygpath -m "$to")"; fi
# There may be a python3 that only opens a shop.
for python in python3 python; do if "$python" -c '' 2> /dev/null; then break; fi; done
curl -sSfL --retry 3 -o "$to/dejavu.zip" https://github.com/dejavu-fonts/dejavu-fonts/releases/download/version_2_37/dejavu-fonts-ttf-2.37.zip
"$python" - "$to" "$sum" << 'P'
import hashlib, pathlib, sys, zipfile
to, expected = pathlib.Path(sys.argv[1]), sys.argv[2]
packed = to / "dejavu.zip"
if hashlib.sha256(packed.read_bytes()).hexdigest() != expected:
    sys.exit("dejavu.zip is not the file that was expected")
with zipfile.ZipFile(packed) as z:
    for name in z.namelist():
        if name.endswith(".ttf"):
            (to / name.rsplit("/", 1)[1]).write_bytes(z.read(name))
P
echo "$to"
