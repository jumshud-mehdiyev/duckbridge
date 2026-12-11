#!/usr/bin/env bash
# Build the pinned local qualification artifact. No system installs or runtime downloads.
set -euo pipefail
destination=$(mkdir -p "${1:?pass an empty build directory}" && cd "$1" && pwd)
python_bin=${PYTHON:-python3.12}
duckdb_commit=8d78114e90a53823803660bf821f6073ac87da8c
postgres_commit=8b9d0bbe8de4c57fb90d9e2530f9ce39f8c4baf3
connector_commit=c305670b5729cc6dbda8d395eeb63b4d1487c064
pq_header_commit=f5c41f6681c910b3f69951bf6fb97c6d74605d25

checkout() {
    local repo=$1 commit=$2 path=$3
    git init -q "$path"
    git -C "$path" fetch -q --depth 1 "https://github.com/$repo.git" "$commit"
    git -C "$path" -c advice.detachedHead=false checkout -q FETCH_HEAD
    test "$(git -C "$path" rev-parse HEAD)" = "$commit"
}

checkout duckdb/duckdb "$duckdb_commit" "$destination/duckdb"
checkout duckdb/duckdb-postgres "$postgres_commit" "$destination/postgres"
checkout duckdb/database-connector "$connector_commit" "$destination/postgres/database-connector"

pq_library=$("$python_bin" - <<'PY'
from pathlib import Path
import duckdb
from psycopg import pq
import psycopg_binary
assert duckdb.__version__ == "2.0.1" and pq.version() == 180007 and pq.__impl__ == "binary"
package = Path(psycopg_binary.__file__).resolve().parent
library, = (package.parent / "psycopg_binary.libs").glob("libpq-*.so*")
print(library)
PY
)
mkdir -p "$destination/pq18"
for header in libpq-fe.h libpq-events.h; do
    curl -fsSL "https://raw.githubusercontent.com/postgres/postgres/$pq_header_commit/src/interfaces/libpq/$header" \
        -o "$destination/pq18/$header"
done
curl -fsSL "https://raw.githubusercontent.com/postgres/postgres/$pq_header_commit/src/include/postgres_ext.h" \
    -o "$destination/pq18/postgres_ext.h"
(
    cd "$destination/pq18"
    sha256sum --check <<'CHECKSUMS'
499d984421f5490be016f7d49a8599e7f8be120f0cf80c200e872265064be7c0  libpq-fe.h
1f68ab7cf5e957bac8e9a4994e6dc6253736b231ddfa1ae4ea61517a583f202a  libpq-events.h
7f2d7945243abf649e0c574457db63abd3b704603db245e15f2268e823154322  postgres_ext.h
CHECKSUMS
)
# Linux x86-64, the platform qualified by the benchmark.
printf '%s\n' '#define PG_INT64_TYPE long int' > "$destination/pq18/pg_config_ext.h"
printf 'duckdb_extension_load(postgres_scanner SOURCE_DIR "%s")\n' "$destination/postgres" \
    > "$destination/extensions.cmake"
cmake -S "$destination/duckdb" -B "$destination/build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_EXTENSIONS_ONLY=ON -DEXTENSION_STATIC_BUILD=OFF -DOVERRIDE_GIT_DESCRIBE=v2.0.1 \
    "-DDUCKDB_EXTENSION_CONFIGS=$destination/extensions.cmake" \
    "-DPostgreSQL_INCLUDE_DIR=$destination/pq18" "-DPostgreSQL_LIBRARY=$pq_library"
cmake --build "$destination/build" --target postgres_scanner_loadable_extension -j "${JOBS:-2}"
sha256sum "$destination/build/extension/postgres_scanner/postgres_scanner.duckdb_extension"
