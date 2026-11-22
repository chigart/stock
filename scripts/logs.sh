#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

usage() {
    printf 'Usage: %s [--follow|-f] [kafka|clickhouse|postgres]\n' "${0##*/}"
}

follow=false
service=""

while (($# > 0)); do
    case "$1" in
        --follow|-f)
            follow=true
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        kafka|clickhouse|postgres)
            if [[ -n "$service" ]]; then
                usage >&2
                exit 2
            fi
            service="$1"
            ;;
        *)
            usage >&2
            printf 'Unknown argument: %s\n' "$1" >&2
            exit 2
            ;;
    esac
    shift
done

arguments=(logs --tail 100)
if [[ "$follow" == true ]]; then
    arguments+=(--follow)
fi
if [[ -n "$service" ]]; then
    arguments+=("$service")
fi

compose "${arguments[@]}"
