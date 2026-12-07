#!/bin/sh
set -eu

python - <<'PY'
import os
import sys
from urllib.parse import quote

user = quote(os.environ["AIRFLOW_DB_USER"], safe="")
password = quote(os.environ["AIRFLOW_DB_PASSWORD"], safe="")
database = quote(os.environ["AIRFLOW_DB_NAME"], safe="")
sys.stdout.write(f"postgresql+psycopg://{user}:{password}@postgres:5432/{database}")
PY
