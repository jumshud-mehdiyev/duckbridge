#!/usr/bin/env bash
set -euo pipefail
bundle=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$bundle/common.sh"
confirmation "Install or switch DuckBridge application files at $prefix"
if (( ! rollback )); then
    [[ "$(uname -s):$(uname -m)" == Linux:x86_64 ]] || {
        echo 'This bundle requires Linux amd64' >&2; exit 2;
    }
    "$python" - <<'PY'
import os, sys
assert sys.version_info[:2]==(3,12), "Supply a prepared Python 3.12 with --python"
libc=os.confstr("CS_GNU_LIBC_VERSION")
assert libc and libc.startswith("glibc ") and tuple(map(int,libc.split()[1].split("."))) >= (2,28), "glibc 2.28 or newer required"
PY
    (cd "$bundle" && sha256sum -c --quiet SHA256SUMS)
fi
lock_prefix
safe_link current && safe_link previous || {
    echo 'The prefix contains unmanaged current or previous entries' >&2; exit 2;
}
atomic_link() {
    ln -s -- "$1" "$prefix/.switch.$$"
    mv -Tf -- "$prefix/.switch.$$" "$prefix/$2"
}
if (( rollback )); then
    [[ -L "$prefix/previous" ]] || { echo 'No previous installed runtime' >&2; exit 2; }
    previous=$(readlink "$prefix/previous")
    current=$(readlink "$prefix/current")
    atomic_link "$previous" current
    atomic_link "$current" previous
    printf 'Restored %s/bin/duckbridge\n' "$prefix/current"
    exit 0
fi
version=$(cat "$bundle/VERSION")
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
digest=$(sha256sum "$bundle/SHA256SUMS" | cut -c1-16)
target="releases/$version-$digest"
path="$prefix/$target"
[[ ! -L "$prefix/releases" && ! -L "$path" ]]
mkdir -p -- "$prefix/releases"
[[ -O "$prefix/releases" ]]
permissions=$(stat -c %a -- "$prefix/releases")
(( (8#$permissions & 022) == 0 ))
created=0
cleanup() {
    rm -f -- "$prefix/.switch.$$"
    if (( created )) && [[ ! -f "$path/.duckbridge-install" ]]; then
        rm -rf -- "$path"
    fi
}
trap cleanup EXIT
if [[ ! -f "$path/.duckbridge-install" ]]; then
    if [[ -d "$path" ]]; then
        if [[ -f "$path/.duckbridge-building" && -O "$path" ]]; then
            rm -rf -- "$path"
        else
            rmdir -- "$path" || { echo 'Unmanaged application directory' >&2; exit 3; }
        fi
    fi
    mkdir -- "$path"
    touch "$path/.duckbridge-building"
    created=1
    "$python" -m venv "$path" || {
        echo 'The prepared Python 3.12 must include venv and ensurepip' >&2; exit 3;
    }
    wheels=()
    for wheel in "$bundle"/wheelhouse/*.whl; do
        name=${wheel##*/}
        [[ "$name" =~ ^[A-Za-z0-9._+-]+\.whl$ ]]
        awk -v f="./wheelhouse/$name" '$2==f {found=1} END {exit !found}' "$bundle/SHA256SUMS" || {
            echo 'Wheel is absent from the checksum manifest' >&2; exit 3;
        }
        wheels+=("$wheel")
    done
    "$path/bin/python" -Im pip --isolated install --no-index --no-deps \
        --no-cache-dir --disable-pip-version-check "${wheels[@]}"
    "$path/bin/python" -Im pip --isolated check
    "$path/bin/duckbridge" --help >/dev/null
    mv -- "$path/.duckbridge-building" "$path/.duckbridge-install"
fi
if [[ "$(readlink "$prefix/current" 2>/dev/null || true)" != "$target" ]]; then
    if [[ -L "$prefix/current" ]]; then
        atomic_link "$(readlink "$prefix/current")" previous
    fi
    atomic_link "$target" current
fi
printf 'Installed %s/bin/duckbridge\n' "$prefix/current"
printf 'For setup, add %s/current/bin to PATH. Run setup under the intended service account.\n' "$prefix"
