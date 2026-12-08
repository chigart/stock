#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

SPARK_PYTHON="${SPARK_PYTHON:-$PROJECT_ROOT/.venv-spark/bin/python}"
compose down
if [[ -x "$SPARK_PYTHON" ]]; then
    "$SCRIPT_DIR/spark-standalone.sh" stop
fi

printf 'Local stack stopped. Named data volumes were preserved.\n'
