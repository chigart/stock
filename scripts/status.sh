#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

services=(
    kafka clickhouse postgres api airflow-api-server airflow-scheduler
    airflow-dag-processor airflow-triggerer
)
service_status="$(compose ps --all --format '{{.Service}}|{{.State}}|{{.Health}}')"
declare -A service_rows=()

while IFS='|' read -r service state health; do
    [[ -n "$service" ]] || continue
    service_rows["$service"]="$state|${health:--}"
done <<<"$service_status"

printf '%-14s %-14s %-12s\n' SERVICE STATE HEALTH
printf '%-14s %-14s %-12s\n' '--------------' '--------------' '------------'

status_ok=true
for service in "${services[@]}"; do
    row="${service_rows[$service]:-}"
    if [[ -z "$row" ]]; then
        printf '%-14s %-14s %-12s\n' "$service" 'not created' '-'
        status_ok=false
        continue
    fi

    IFS='|' read -r state health <<<"$row"
    printf '%-14s %-14s %-12s\n' "$service" "$state" "$health"
    if [[ "$state" != running || "$health" != healthy ]]; then
        status_ok=false
    fi
done

if [[ "$status_ok" != true ]]; then
    printf 'One or more services are stopped or unhealthy.\n' >&2
    exit 1
fi
