#!/usr/bin/env bash
set -eo pipefail
profile=${1:?baseline, ladder, tuning, or retry}
scratch="$RUNNER_TEMP/zero-work"
output="$RUNNER_TEMP/zero-results"
mkdir -p "$scratch" "$output"
export COMPOSE_PROJECT_NAME=duckbridge-zero
export DUCKBRIDGE_ADMIN_PASSWORD=$(python -c 'import secrets; print(secrets.token_hex(24))')
export DUCKBRIDGE_READER_PASSWORD=$(python -c 'import secrets; print(secrets.token_hex(24))')
echo "::add-mask::$DUCKBRIDGE_ADMIN_PASSWORD"
echo "::add-mask::$DUCKBRIDGE_READER_PASSWORD"
trap 'docker rm -fv duckbridge-zero-gold >/dev/null 2>&1 || true; docker compose down -v' EXIT
source examples/synthetic/local-env.sh
source scripts/start-serving-fixture.sh
start_serving_fixture "$RUNNER_TEMP/zero-fdw" "$scratch" duckbridge-zero-gold

benchmark() {
    python examples/benchmark/large_scale/benchmark.py --full-only --scratch "$scratch" \
        --fdw-mount /workspace_ro --postgres-container "$(docker compose ps -q postgres)" \
        --extension "$RUNNER_TEMP/zero-scanner.duckdb_extension" "$@"
}
run_case() {
    local label=$1
    shift
    benchmark "$@" --assess-only | tee "$output/$label-capacity.jsonl"
    if ! python -c 'import json, sys; a=json.load(sys.stdin); sys.exit(not (a["memory_budget_ok"] and a["disk_planning_max_rows"] >= a["requested_rows"]))' < "$output/$label-capacity.jsonl"; then
        echo '{"kind":"capacity_skip"}' | tee "$output/$label.jsonl"
        return 42
    fi
    benchmark "$@" | tee "$output/$label.jsonl"
}
case "$profile" in
    baseline)
        run_case baseline --millions 10 --threads 2 --memory 4096 --spill 8192 --repetitions 3
        ;;
    tuning)
        for budget in 2048 8192; do
            run_case "tuning-$budget" --millions 10 --threads 4 --memory "$budget" \
                --spill 8192 --engines attach --repetitions 1 --measured-envelope --omit-change-indexes || true
        done
        ;;
    retry)
        options=(--threads 4 --memory 8192 --engines attach
                 --measured-envelope --omit-change-indexes --timeout 2400)
        spill=22528
        if run_case scale-50-retry --millions 50 --repetitions 3 --query-repetitions 1 --spill "$spill" "${options[@]}"; then
            :
        else
            status=$?
            [[ "$status" == 42 ]] || exit "$status"
            spill=20480
            run_case scale-50-retry-20g --millions 50 --repetitions 3 --query-repetitions 1 --spill "$spill" "${options[@]}"
        fi
        # Retain the larger capacity decision, even when the budget declines it.
        for scale in 75 100; do
            benchmark --millions "$scale" --assess-only --spill "$spill" "${options[@]}" \
                | tee "$output/scale-$scale-retry-capacity.jsonl"
        done
        ;;
    ladder)
        options=(--threads 4 --memory 8192 --spill 12288 --engines attach
                 --measured-envelope --omit-change-indexes --timeout 2400)
        largest=0
        for scale in 20 30 50 75 100; do
            if run_case "scale-$scale" --millions "$scale" --repetitions 1 "${options[@]}"; then
                largest=$scale
            else
                break
            fi
            # Discard the fixture's accumulated WAL, including when each table was dropped cleanly.
            docker compose down -v
            source examples/synthetic/local-env.sh
        done
        if ((largest > 0)); then
            run_case "scale-$largest-repeat" --millions "$largest" --repetitions 2 "${options[@]}"
        else
            exit 1
        fi
        ;;
    *) exit 2 ;;
esac
