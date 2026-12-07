#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PYTHON="${SPARK_PYTHON:-$PROJECT_ROOT/.venv-spark/bin/python}"

if [[ ! -x "$PYTHON" ]]; then
    printf 'Python 3.11 Spark environment not found: %s\nRun make spark-setup.\n' "$PYTHON" >&2
    exit 1
fi

"$PYTHON" - "$PROJECT_ROOT/.env" <<'PY'
import sys
import binascii
from base64 import b64decode
from pathlib import Path

from dotenv import dotenv_values

environment = dotenv_values(Path(sys.argv[1]))
required = (
    "AIRFLOW_DB_NAME",
    "AIRFLOW_DB_USER",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_API_JWT_SECRET",
    "AIRFLOW_ADMIN_USER",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_ADMIN_EMAIL",
)
missing = [
    name
    for name in required
    if not environment.get(name)
    or str(environment[name]).startswith("replace_with_")
]
if missing:
    print(
        "Configure these non-placeholder values in .env before starting Airflow: "
        + ", ".join(missing),
        file=sys.stderr,
    )
    raise SystemExit(1)

fernet_key = str(environment["AIRFLOW_FERNET_KEY"])
try:
    valid_fernet_key = (
        len(b64decode(fernet_key, altchars=b"-_", validate=True)) == 32
    )
except (binascii.Error, ValueError):
    valid_fernet_key = False
if not valid_fernet_key:
    print("AIRFLOW_FERNET_KEY must be a valid generated Fernet key.", file=sys.stderr)
    raise SystemExit(1)
PY
