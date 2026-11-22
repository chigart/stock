#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

services=(kafka clickhouse postgres)
health_timeout_seconds=180

compose up -d

deadline=$((SECONDS + health_timeout_seconds))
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
        printf 'All infrastructure services are healthy.\n'
        compose ps
        exit 0
    fi

    sleep 5
done

compose ps
printf 'Infrastructure did not become healthy within %s seconds.\n' "$health_timeout_seconds" >&2
exit 1
