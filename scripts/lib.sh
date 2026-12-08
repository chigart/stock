#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPTS_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPTS_DIR/.." && pwd)"
COMPOSE_FILE="$PROJECT_ROOT/infrastructure/docker-compose.yml"
ENV_FILE="$PROJECT_ROOT/.env"

if [[ ! -f "$ENV_FILE" ]]; then
    printf 'Missing %s. Copy .env.example to .env and configure local credentials.\n' "$ENV_FILE" >&2
    exit 1
fi

if [[ ! -f "$COMPOSE_FILE" ]]; then
    printf 'Compose file not found: %s\n' "$COMPOSE_FILE" >&2
    exit 1
fi

compose() {
    if ! command -v docker >/dev/null 2>&1; then
        printf 'Docker is required but was not found in PATH.\n' >&2
        return 127
    fi

    PROJECT_ROOT_HOST="$PROJECT_ROOT" AIRFLOW_UID="$(id -u)" \
        docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}
