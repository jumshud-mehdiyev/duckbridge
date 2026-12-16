#!/usr/bin/env bash
# Use only on fresh standard GitHub-hosted Ubuntu jobs dedicated to this benchmark.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
[[ ${RUNNER_OS:-} == Linux && ${ImageOS:-} == ubuntu24 ]]
for dir in /usr/local/lib/android /usr/share/dotnet /opt/ghc; do
    if [[ -d "$dir" && ! -L "$dir" ]] && ! mountpoint -q "$dir"; then
        before=$(df -B1 --output=avail "$RUNNER_TEMP" | tail -1)
        apparent=$(sudo du -sx -B1 -- "$dir" | cut -f1)
        sudo rm -rf --one-file-system -- "$dir"
        after=$(df -B1 --output=avail "$RUNNER_TEMP" | tail -1)
        printf '{"kind":"reclamation","path":"%s","apparent_bytes":%s,"free_delta_bytes":%s}\n' \
          "$dir" "$apparent" "$((after-before))"
    fi
done
