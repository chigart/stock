#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

printf 'WARNING: this permanently deletes the Kafka, ClickHouse, and PostgreSQL data volumes.\n' >&2
printf 'The named volumes contain all persisted topics, tables, and records.\n' >&2

if [[ ! -t 0 ]]; then
    printf 'Reset requires an interactive terminal; no data was deleted.\n' >&2
    exit 1
fi

confirmation='DELETE ALL DATA'
if ! read -r -p "Type '$confirmation' to permanently delete the infrastructure volumes: " response; then
    printf 'No confirmation received; reset cancelled and no data was deleted.\n' >&2
    exit 1
fi
if [[ "$response" != "$confirmation" ]]; then
    printf 'Confirmation did not match; reset cancelled and no data was deleted.\n'
    exit 1
fi

compose down --volumes
printf 'Infrastructure containers and named data volumes were removed.\n'
