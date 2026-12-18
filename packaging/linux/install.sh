#!/usr/bin/env bash
set -euo pipefail
bundle=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$bundle/common.sh"
if [[ $mode == system ]]; then
    root_owned_path "$bundle" && root_owned_path "$bundle/common.sh" && root_owned_path "$bundle/install.sh" &&
        [[ -z "$(find "$bundle" -mindepth 1 \( ! -user root -o -perm /022 -o -type l \) -print -quit)" ]] || {
        echo 'Stage the verified archive in a root-owned, non-writable directory before system installation' >&2; exit 2;
    }
fi
if (( provision )) && [[ $mode != system || $rollback == 1 ]]; then
    echo '--create-service-account requires a system installation' >&2; exit 2
fi
confirmation "Install or switch DuckBridge application files at $prefix"
if (( ! rollback )); then
    [[ "$(uname -s):$(uname -m)" == Linux:x86_64 ]] || {
        echo 'This bundle requires Linux amd64' >&2; exit 2;
    }
    command -v "$python" >/dev/null || {
        echo 'Install Python 3.12 with venv/ensurepip through your OS administrator, then supply --python' >&2; exit 2;
    }
    "$python" -I - <<'PY'
import os, sys
try:
    import ensurepip, venv
except ImportError:
    sys.exit("Python 3.12 requires venv and ensurepip. Ask your OS administrator to prepare them.")
assert sys.version_info[:2]==(3,12), "Supply a prepared Python 3.12 with --python"
libc=os.confstr("CS_GNU_LIBC_VERSION")
assert libc and libc.startswith("glibc ") and tuple(map(int,libc.split()[1].split("."))) >= (2,28), "glibc 2.28 or newer required"
PY
    (cd "$bundle" && sha256sum -c --quiet --strict SHA256SUMS)
    if [[ -f "$bundle/UPSTREAM_WHEELS_REQUIRED" ]] && (( ! online )); then
        echo 'This application-only bundle needs --online to download hash-pinned wheels from PyPI' >&2
        exit 2
    fi
    if [[ ! -f "$bundle/UPSTREAM_WHEELS_REQUIRED" ]] && (( online )); then
        echo 'Use the offline archive without --online' >&2
        exit 2
    fi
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
    "$python" -Im venv "$path" || {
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
    if (( online )); then
        "$path/bin/python" -Im pip --isolated install --index-url https://pypi.org/simple \
            --require-hashes --only-binary=:all: --no-deps --no-cache-dir --disable-pip-version-check \
            --requirement "$bundle/runtime-lock.txt"
    fi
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
if (( provision )); then
    service_home=/var/lib/duckbridge
    if ! getent passwd duckbridge >/dev/null; then
        shell=$(command -v nologin)
        useradd --system --no-create-home --home-dir "$service_home" --shell "$shell" duckbridge
    fi
    IFS=: read -r _ _ uid gid _ home shell < <(getent passwd duckbridge)
    [[ $uid != 0 && $home == "$service_home" && ${shell##*/} == nologin ]] || {
        echo 'Existing duckbridge account does not match the dedicated service identity' >&2; exit 2;
    }
    if [[ ! -e "$service_home" && ! -L "$service_home" ]]; then
        install -d -m 0700 -o "$uid" -g "$gid" "$service_home"
    fi
    [[ ! -L "$service_home" && -d "$service_home" && $(stat -c '%u:%a' "$service_home") == "$uid:700" ]] || {
        echo 'Dedicated service home must be private, owned by duckbridge and a real directory' >&2; exit 2;
    }
fi
flock -u 9
exec 9>&-
launcher="$prefix/current/bin/duckbridge"
if (( ! confirmed )) && [[ $setup_mode == ask ]] && { [[ $mode == user ]] || (( provision )); }; then
    options=(--first-run --sslmode "$setup_sslmode")
    if (( advanced_setup )); then options+=(--advanced); fi
    read -r -p 'Launch setup now? [y/N] ' answer
    if [[ $answer == [yY] ]]; then
        if [[ $mode == system ]]; then
            exec runuser -u duckbridge -- env -i HOME="$service_home" PATH="$prefix/current/bin:/usr/bin:/bin" \
                "$launcher" setup "${options[@]}"
        fi
        exec env PATH="$prefix/current/bin:$PATH" "$launcher" setup "${options[@]}" --activate-schedule
    fi
fi
printf 'For setup run %q setup under the intended account.\n' "$launcher"
