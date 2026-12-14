#!/usr/bin/env bash
# Build the optional Linux amd64 PostgreSQL 15 adapter outside the wheel.
set -euo pipefail
out=$(realpath -m "${1:?usage: build-serving-fdw.sh EMPTY_ARTIFACT_DIRECTORY}")
mkdir -p "$out"
[[ -z $(ls -A "$out") ]]
[[ $(uname -m) = x86_64 ]]
source_rev=4c444d19f80eace50bc09fa3ec766e8ca2cf667d
artifact=duckdb-shared-libs-linux-amd64.tar.gz
archive_sha=e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e
library_sha=8c21ed8e6016bda56658332f00cc3c36c9fe37950a18ce5fd25d963d848e2b8b
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
git init -q "$scratch/src"
git -C "$scratch/src" fetch -q --depth 1 https://github.com/alitrack/duckdb_fdw.git "$source_rev"
git -C "$scratch/src" -c advice.detachedHead=false checkout -q FETCH_HEAD
test "$(git -C "$scratch/src" rev-parse HEAD)" = "$source_rev"
if [[ -n ${DUCKBRIDGE_FDW_RELEASE_ARCHIVE:-} ]]; then
    cp "$DUCKBRIDGE_FDW_RELEASE_ARCHIVE" "$scratch/$artifact"
else
    curl -fLS --retry 3 "https://github.com/duckdb/duckdb/releases/download/v2.0.1/$artifact" -o "$scratch/$artifact"
fi
printf '%s  %s\n' "$archive_sha" "$scratch/$artifact" | sha256sum -c -
tar -xzf "$scratch/$artifact" -C "$scratch/src"
(cd "$scratch/src" && printf '%s  libduckdb.so\n' "$library_sha" | sha256sum -c -)
docker build -f "$(dirname "$0")/serving-fdw.Dockerfile" --output "type=local,dest=$out" "$scratch/src"
(cd "$out" && printf '%s  libduckdb.so\n' "$library_sha" | sha256sum -c - && sha256sum duckdb_fdw.so libduckdb.so duckdb_fdw.control duckdb_fdw--2.0.2.sql > SHA256SUMS)
