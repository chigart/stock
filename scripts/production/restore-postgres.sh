#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  echo "Usage: $0 BACKUP_DIRECTORY NEW_EMPTY_DATABASE" >&2
  exit 2
}

[[ $# -eq 2 ]] || usage
backup_directory=$(realpath "$1")
target_database=$2
[[ $target_database =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
  echo "Invalid PostgreSQL database name: $target_database" >&2
  exit 2
}
[[ -f $backup_directory/postgres.dump && -f $backup_directory/SHA256SUMS ]] || {
  echo "Backup directory is missing PostgreSQL data or SHA256SUMS." >&2
  exit 1
}

deploy_root=${DEPLOY_ROOT:-/opt/stock-simulator}
env_file=${COMPOSE_ENV_FILE:-$deploy_root/secrets/databases.env}
compose_file=${DATABASES_COMPOSE_FILE:-$deploy_root/compose/databases.yml}
docker_bin=${DOCKER_BIN:-docker}
[[ -r $env_file && -f $compose_file ]] || {
  echo "Production Compose environment or database file is unavailable." >&2
  exit 1
}
compose=(
  "$docker_bin" compose
  --env-file "$env_file"
  -f "$compose_file"
)

(
  cd "$backup_directory"
  sha256sum -c SHA256SUMS
)
"${compose[@]}" config --quiet
"${compose[@]}" exec -T postgres pg_restore --list \
  < "$backup_directory/postgres.dump" > /dev/null

existing=$(
  "${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" postgres \
    sh -ec '
      PGPASSWORD="$POSTGRES_PASSWORD" psql \
        --host=127.0.0.1 \
        --username="$POSTGRES_USER" \
        --dbname=postgres \
        --tuples-only \
        --no-align \
        --command="SELECT count(*) FROM pg_database WHERE datname = '\''$RESTORE_DATABASE'\''"
    '
)
[[ $existing == 0 ]] || {
  echo "Refusing to overwrite existing database: $target_database" >&2
  echo "Choose a new, empty database name; this script never drops databases." >&2
  exit 1
}

"${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" postgres \
  sh -ec '
    PGPASSWORD="$POSTGRES_PASSWORD" createdb \
      --host=127.0.0.1 \
      --username="$POSTGRES_USER" \
      --owner="$POSTGRES_APP_USER" \
      "$RESTORE_DATABASE"
  '

"${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" postgres \
  sh -ec '
    PGPASSWORD="$POSTGRES_APP_PASSWORD" pg_restore \
      --host=127.0.0.1 \
      --username="$POSTGRES_APP_USER" \
      --dbname="$RESTORE_DATABASE" \
      --no-owner \
      --no-acl \
      --exit-on-error
  ' < "$backup_directory/postgres.dump"

restored_tables=$(
  "${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" postgres \
    sh -ec '
      PGPASSWORD="$POSTGRES_APP_PASSWORD" psql \
        --host=127.0.0.1 \
        --username="$POSTGRES_APP_USER" \
        --dbname="$RESTORE_DATABASE" \
        --tuples-only \
        --no-align \
        --command="SELECT count(*) FROM information_schema.tables WHERE table_schema = '\''public'\'' AND table_type = '\''BASE TABLE'\''"
    '
)
[[ $restored_tables =~ ^[0-9]+$ && $restored_tables -gt 0 ]] || {
  echo "Restored database has no public base tables: $target_database" >&2
  exit 1
}

printf 'PostgreSQL backup restored to new database %s (%s public tables).\n' \
  "$target_database" "$restored_tables"
printf 'The existing production database was not changed.\n'
