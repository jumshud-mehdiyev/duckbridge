#!/usr/bin/env bash
set -euo pipefail
bundle=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$bundle/common.sh"
(( ! rollback && ! online && ! provision && ! advanced_setup )) || exit 2
[[ -d "$prefix" ]] || exit 0
confirmation "Remove active DuckBridge launcher links at $prefix"
lock_prefix
safe_link current && safe_link previous || {
    echo 'The prefix contains unmanaged current or previous entries' >&2; exit 2;
}
rm -f -- "$prefix/current" "$prefix/previous"
printf 'Removed launcher links. Retained application environments and user state.\n'
