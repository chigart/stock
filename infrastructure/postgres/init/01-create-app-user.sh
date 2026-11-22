#!/bin/bash
set -euo pipefail

if [[ ! "$POSTGRES_APP_DB" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "POSTGRES_APP_DB must be a simple SQL identifier" >&2
    exit 1
fi

if [[ ! "$POSTGRES_APP_USER" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "POSTGRES_APP_USER must be a simple SQL identifier" >&2
    exit 1
fi

if [[ -z "$POSTGRES_APP_PASSWORD" ]]; then
    echo "POSTGRES_APP_PASSWORD must not be empty" >&2
    exit 1
fi

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=ON_ERROR_STOP=1 <<'SQL'
\getenv app_user POSTGRES_APP_USER
\getenv app_password POSTGRES_APP_PASSWORD

\o /dev/null
SELECT format(
    'CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
    :'app_user',
    :'app_password'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app_user');
\gexec

SELECT format(
    'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
    :'app_user',
    :'app_password'
);
\gexec
\o
SQL

database_exists=$(
    psql \
        --username "$POSTGRES_USER" \
        --dbname "$POSTGRES_DB" \
        --tuples-only \
        --no-align \
        --set=app_db="$POSTGRES_APP_DB" \
        <<'SQL'
SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'app_db');
SQL
)

if [[ "$database_exists" != "t" ]]; then
    createdb \
        --username "$POSTGRES_USER" \
        "$POSTGRES_APP_DB"
fi

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=ON_ERROR_STOP=1 <<'SQL'
\getenv app_user POSTGRES_APP_USER
\getenv app_db POSTGRES_APP_DB

SELECT format(
    'GRANT CONNECT ON DATABASE %I TO %I',
    :'app_db',
    :'app_user'
);
\gexec
\o
SQL

psql \
    --username "$POSTGRES_USER" \
    --dbname "$POSTGRES_APP_DB" \
    --set=ON_ERROR_STOP=1 \
    --set=app_user="$POSTGRES_APP_USER" <<'SQL'
SELECT format(
    'GRANT USAGE, CREATE ON SCHEMA public TO %I',
    :'app_user'
);
\gexec
\o
SQL
