# Source this file from the repository root in Bash.
if [[ -z ${COMPOSE_PROJECT_NAME:-} ]]; then
    export COMPOSE_PROJECT_NAME="duckbridge-demo-${BASHPID}"
fi
if [[ -z ${DUCKBRIDGE_ADMIN_PASSWORD:-} ]]; then
    DUCKBRIDGE_ADMIN_PASSWORD=$(python3.12 -c 'import secrets; print(secrets.token_hex(24))') || return
    export DUCKBRIDGE_ADMIN_PASSWORD
fi
if [[ -z ${DUCKBRIDGE_READER_PASSWORD:-} ]]; then
    DUCKBRIDGE_READER_PASSWORD=$(python3.12 -c 'import secrets; print(secrets.token_hex(24))') || return
    export DUCKBRIDGE_READER_PASSWORD
fi
docker compose up -d --wait --build || return
duckbridge_address=$(docker compose port postgres 5432) || return
export DUCKBRIDGE_SYNTHETIC_DSN="postgresql://duckbridge_reader:${DUCKBRIDGE_READER_PASSWORD}@${duckbridge_address}/duckbridge_synthetic?sslmode=disable"
unset duckbridge_address
