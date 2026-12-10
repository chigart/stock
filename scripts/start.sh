#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

"$SCRIPT_DIR/check-airflow-config.sh"

wait_for_healthy_services() {
    local -a services=("$@")
    local health_timeout_seconds=300
    local service_status
    local row
    local deadline=$((SECONDS + health_timeout_seconds))
    local all_healthy
    local service

    while (( SECONDS < deadline )); do
        service_status="$(compose ps --all --format '{{.Service}}|{{.State}}|{{.Health}}')"
        all_healthy=true

        for service in "${services[@]}"; do
            row="$(
                awk -F'|' -v service="$service" \
                    '$1 == service { print $2 "|" $3; found = 1; exit } END { if (!found) exit 1 }' \
                    <<<"$service_status"
            )" || row=""

            if [[ "$row" != 'running|healthy' ]]; then
                all_healthy=false
                break
            fi
        done

        if [[ "$all_healthy" == true ]]; then
            return 0
        fi
        sleep 5
    done

    compose ps
    printf 'Services did not become healthy within %s seconds: %s\n' \
        "$health_timeout_seconds" "${services[*]}" >&2
    return 1
}

compose up -d kafka clickhouse postgres
wait_for_healthy_services kafka clickhouse postgres
compose exec -T postgres /docker-entrypoint-initdb.d/01-create-app-user.sh
compose up --build -d api
wait_for_healthy_services api
"$SCRIPT_DIR/spark-standalone.sh" start
"$SCRIPT_DIR/spark-standalone.sh" status
compose up --build -d airflow-init airflow-api-server airflow-scheduler \
    airflow-dag-processor airflow-triggerer airflow-statsd-exporter dashboard-api
wait_for_healthy_services airflow-api-server airflow-scheduler \
    airflow-dag-processor airflow-triggerer dashboard-api

printf 'Default local stack is healthy, including both APIs, Airflow, and Spark Standalone.\n'
compose ps
