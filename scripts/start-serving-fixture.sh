#!/usr/bin/env bash
# Source in Bash. The caller owns the disposable container and must remove it.
start_serving_fixture() {
    local artifacts workspace fixture password address file
    artifacts=$(realpath "${1:?path to verified FDW artifacts}") || return
    workspace=$(realpath "${2:?path to workspace mount root}") || return
    fixture=${3:?unique container name}
    (cd "$artifacts" && sha256sum -c SHA256SUMS) || return
    password=$(python -c 'import secrets; print(secrets.token_hex(24))') || return
    POSTGRES_PASSWORD=$password docker run -d --name "$fixture" -p 127.0.0.1::5432 \
        -e POSTGRES_PASSWORD --mount "type=bind,src=$workspace,dst=/workspace_ro,readonly" \
        postgres:15.20-bookworm@sha256:0cb925629e7eb35c77276f3165440d1670c35c2ddbe92b346c579299b75a520f || return
    for file in duckdb_fdw.so libduckdb.so; do
        docker cp "$artifacts/$file" "$fixture:/usr/lib/postgresql/15/lib/$file" || return
    done
    for file in duckdb_fdw.control duckdb_fdw--2.0.2.sql; do
        docker cp "$artifacts/$file" "$fixture:/usr/share/postgresql/15/extension/$file" || return
    done
    docker exec "$fixture" chmod 0755 /usr/lib/postgresql/15/lib/{duckdb_fdw,libduckdb}.so || return
    docker exec "$fixture" chmod 0644 /usr/share/postgresql/15/extension/{duckdb_fdw.control,duckdb_fdw--2.0.2.sql} || return
    docker exec "$fixture" ldd /usr/lib/postgresql/15/lib/duckdb_fdw.so || return
    for _ in {1..60}; do
        if docker exec "$fixture" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
        sleep 0.5
    done
    address=$(docker port "$fixture" 5432/tcp) || return
    export DUCKBRIDGE_TEST_FDW_DSN="postgresql://postgres:${password}@${address}/postgres?sslmode=disable"
    export DUCKBRIDGE_TEST_FDW_MOUNT="$workspace"
    export DUCKBRIDGE_TEST_FDW_CONTAINER="$fixture"
    docker exec "$fixture" pg_isready -h 127.0.0.1 -U postgres
}
