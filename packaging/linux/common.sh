#!/usr/bin/env bash
# Shared argument and managed-prefix handling. Source from install or uninstall.
mode=user
confirmed=0
prefix=
python=${DUCKBRIDGE_PYTHON:-python3.12}
rollback=0
online=0
provision=0
setup_mode=ask
advanced_setup=0
setup_sslmode=verify-full
while (($#)); do
    case "$1" in
        --yes) confirmed=1; shift ;;
        --system) mode=system; shift ;;
        --prefix) prefix=${2:?missing directory}; shift 2 ;;
        --python) python=${2:?missing interpreter}; shift 2 ;;
        --help)
            echo 'Options: --yes --system --prefix DIR --python PATH --rollback'
            echo 'Install only: --online --no-setup --advanced-setup --setup-sslmode MODE --create-service-account'
            exit 0 ;;
        --online) online=1; shift ;;
        --setup-sslmode)
            setup_sslmode=${2:?missing setup TLS mode}
            case "$setup_sslmode" in verify-full|require|disable) ;; *) echo 'Invalid setup TLS mode' >&2; exit 2;; esac
            shift 2 ;;
        --advanced-setup) advanced_setup=1; shift ;;
        --no-setup) setup_mode=skip; shift ;;
        --create-service-account) provision=1; shift ;;
        --rollback) rollback=1; shift ;;
        *) echo "Unknown installer option" >&2; exit 2 ;;
    esac
done
if [[ "$mode" == system ]]; then
    [[ "$EUID" == 0 ]] || { echo 'System installation requires root' >&2; exit 2; }
    prefix=${prefix:-/opt/duckbridge}
    umask 022
else
    [[ "$EUID" != 0 ]] || { echo 'Root must explicitly select --system' >&2; exit 2; }
    prefix=${prefix:-${XDG_DATA_HOME:-$HOME/.local/share}/duckbridge}
    umask 077
fi
[[ "$prefix" == /* && "$prefix" != / && ! "$prefix" =~ [[:cntrl:]] ]] || {
    echo 'Select a dedicated absolute installation prefix' >&2
    exit 2
}
prefix=${prefix%/}
[[ ! -L "$prefix" ]] || { echo 'Installation prefix cannot be a symlink' >&2; exit 2; }
prefix=$(realpath -m -- "$prefix")
[[ "$prefix" != / ]]
root_owned_path() {
    local path=$1 permissions
    while [[ "$path" != / ]]; do
        [[ ! -L "$path" && "$(stat -c %u -- "$path")" == 0 ]] || return 1
        permissions=$(stat -c %a -- "$path")
        (( (8#$permissions & 022) == 0 )) || return 1
        path=$(dirname -- "$path")
    done
}
confirmation() {
    if (( ! confirmed )); then
        [[ -t 0 ]] || { echo 'Use --yes for unattended operation' >&2; exit 2; }
        read -r -p "$1 [y/N] " response
        [[ "$response" == y || "$response" == Y ]] || exit 0
    fi
}
lock_prefix() {
    if [[ $mode == system ]]; then
        root_owned_path "$(dirname -- "$prefix")" || {
            echo 'System prefix must have existing root-owned, non-writable ancestors' >&2; exit 2;
        }
    fi
    mkdir -p -- "$prefix"
    [[ ! -L "$prefix/.install-lock" && -O "$prefix" ]] || {
        echo 'Installation prefix must be owned by the installer account' >&2; exit 2;
    }
    local permissions
    permissions=$(stat -c %a -- "$prefix")
    (( (8#$permissions & 022) == 0 )) || {
        echo 'Installation prefix cannot be writable by other accounts' >&2; exit 2;
    }
    if [[ ! -f "$prefix/.duckbridge-prefix" ]] &&
        [[ -n "$(find "$prefix" -mindepth 1 -maxdepth 1 ! -name .install-lock -print -quit)" ]]; then
        echo 'Use a new dedicated installation prefix' >&2
        exit 2
    fi
    exec 9>>"$prefix/.install-lock"
    flock -x 9
    touch "$prefix/.duckbridge-prefix"
}
safe_link() {
    local link=$1 target
    [[ -L "$prefix/$link" ]] || { [[ ! -e "$prefix/$link" ]]; return; }
    target=$(readlink -- "$prefix/$link")
    [[ "$target" =~ ^releases/[0-9]+\.[0-9]+\.[0-9]+-[a-f0-9]+$ ]]         && [[ ! -L "$prefix/releases" && ! -L "$prefix/$target" && -f "$prefix/$target/.duckbridge-install" ]]
}
