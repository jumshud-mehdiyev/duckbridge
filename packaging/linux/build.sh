#!/usr/bin/env bash
# Run on a trusted Linux amd64 Python 3.12 build host with build installed.
set -euo pipefail
[[ ${1:-} == --local-use && $# == 2 ]] || {
    echo 'Usage: packaging/linux/build.sh --local-use OUTPUT_DIRECTORY' >&2
    exit 2
}
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"
out=$(mkdir -p "$2" && realpath "$2")
python=${DUCKBRIDGE_PYTHON:-python3.12}
version=$("$python" - <<'PY'
import platform, sys, tomllib
assert sys.version_info[:2] == (3, 12)
assert (platform.system(), platform.machine()) == ("Linux", "x86_64")
with open("pyproject.toml", "rb") as config:
    print(tomllib.load(config)["project"]["version"])
PY
)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
name="duckbridge-$version-linux-amd64"
bundle="$scratch/$name"
mkdir -p "$bundle/wheelhouse" "$bundle/notices"
"$python" -m build --wheel --outdir "$bundle/wheelhouse"
cp packaging/linux/{install.sh,uninstall.sh,common.sh,runtime-lock.txt} "$bundle/"
cp -r packaging/linux/templates "$bundle/"
cp -r examples/synthetic/sql "$bundle/templates/"
cp docs/INSTALL_ARCHIVE.md "$bundle/INSTALL.md"
cp LICENSE "$bundle/notices/DuckBridge-LICENSE"
cp docs/LICENSING.md "$bundle/notices/LICENSING.md"
cp docs/sbom/python-runtime.cdx.json "$bundle/"
"$python" -m pip download --only-binary=:all: --no-deps     --dest "$bundle/wheelhouse" --requirement "$bundle/runtime-lock.txt"
"$python" - "$bundle" "$version" <<'PY'
from email.parser import BytesParser
import json
from pathlib import Path
import sys
from zipfile import ZipFile
bundle=Path(sys.argv[1])
expected={}
for pin in (bundle/"runtime-lock.txt").read_text().splitlines():
    name, version=pin.split("==")
    expected[name.lower().replace("_","-")]=version
sbom=json.loads((bundle/"python-runtime.cdx.json").read_text())
assert expected=={r["name"].lower().replace("_","-"):r["version"] for r in sbom["components"]}
assert sys.argv[2]==sbom["metadata"]["component"]["version"]
expected["duckbridge-etl"]=sys.argv[2]
found={}
for wheel in sorted((bundle/"wheelhouse").glob("*.whl")):
    with ZipFile(wheel) as archive:
        metadata,= [n for n in archive.namelist() if n.endswith(".dist-info/METADATA")]
        info=BytesParser().parsebytes(archive.read(metadata))
        name=info["Name"].lower().replace("_","-")
        assert name not in found
        found[name]=info["Version"]
        notices=bundle/"notices"/name
        notices.mkdir()
        for member in archive.namelist():
            if ".dist-info/" in member and not member.endswith("/"):
                basename=Path(member).name
                if "/licenses/" in member or basename.upper().startswith(("LICENSE","COPYING","NOTICE")):
                    suffix="/".join(member.split(".dist-info/",1)[1].split("/"))
                    destination=notices.joinpath(*Path(suffix).parts)
                    assert destination.resolve().is_relative_to(notices.resolve())
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    destination.write_bytes(archive.read(member))
        (notices/"METADATA").write_bytes(archive.read(metadata))
assert found==expected
PY
printf '%s\n' "$version" > "$bundle/VERSION"
(
    cd "$bundle"
    find . -type f ! -name SHA256SUMS -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > SHA256SUMS
)
tar -C "$scratch" -czf "$out/$name.tar.gz" "$name"
(cd "$out" && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
printf 'Archive: %s/%s.tar.gz\n' "$out" "$name"
