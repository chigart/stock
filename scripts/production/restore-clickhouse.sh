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
  echo "Invalid ClickHouse database name: $target_database" >&2
  exit 2
}
[[ -f $backup_directory/metadata.txt && -f $backup_directory/SHA256SUMS ]] || {
  echo "Backup directory is missing metadata or SHA256SUMS." >&2
  exit 1
}
for file in "$backup_directory"/clickhouse/counts.tsv \
  "$backup_directory"/clickhouse/schema/*.sql \
  "$backup_directory"/clickhouse/data/*.native.gz; do
  [[ -f $file ]] || {
    echo "ClickHouse backup files are incomplete." >&2
    exit 1
  }
done

source_database=$(
  awk -F= '$1 == "clickhouse_database" { print $2 }' \
    "$backup_directory/metadata.txt"
)
[[ $source_database =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
  echo "Invalid source database name in backup metadata." >&2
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
compose=("$docker_bin" compose --env-file "$env_file" -f "$compose_file")
tables=(
  core_dim_date
  core_dim_instrument
  core_fact_daily_bars_yearly
  mart_daily_market_performance_yearly
  mart_daily_trading_volume_yearly
  mart_instrument_performance
)

(
  cd "$backup_directory"
  sha256sum -c SHA256SUMS
)
"${compose[@]}" config --quiet

clickhouse_query() {
  local query=$1
  "${compose[@]}" exec -T clickhouse sh -ec '
    clickhouse-client \
      --user "$CLICKHOUSE_USER" \
      --password "$CLICKHOUSE_PASSWORD" \
      --format TabSeparatedRaw \
      --query "$1"
  ' sh "$query"
}

expected_version=$(
  awk -F= '$1 == "clickhouse_schema_version" { print $2 }' \
    "$backup_directory/metadata.txt"
)
expected_server_version=$(
  awk -F= '$1 == "clickhouse_server_version" { print $2 }' \
    "$backup_directory/metadata.txt"
)
[[ $expected_version =~ ^[0-9]+$ && -n $expected_server_version ]] || {
  echo "Backup metadata is missing the ClickHouse schema or server version." >&2
  exit 1
}

existing_tables=$(
  clickhouse_query \
    "SELECT count() FROM system.tables WHERE database = '$target_database' AND name IN ('core_dim_date', 'core_dim_instrument', 'core_fact_daily_bars_yearly', 'mart_daily_market_performance_yearly', 'mart_daily_trading_volume_yearly', 'mart_instrument_performance')"
)
[[ $existing_tables == "${#tables[@]}" ]] || {
  echo "The target database must be initialized to schema version $expected_version first." >&2
  echo "Expected all six empty Core/Marts tables in: $target_database" >&2
  exit 1
}

actual_server_version=$(clickhouse_query 'SELECT version()')
[[ $actual_server_version == "$expected_server_version" ]] || {
  echo "ClickHouse version mismatch: backup used $expected_server_version; target is $actual_server_version." >&2
  exit 1
}
actual_version=$(clickhouse_query \
  "SELECT max(version) FROM \`$target_database\`.schema_migrations")
[[ $actual_version == "$expected_version" ]] || {
  echo "ClickHouse schema version mismatch: expected $expected_version, got $actual_version." >&2
  exit 1
}

temporary=$(mktemp -d)
trap 'rm -rf -- "$temporary"' EXIT

for table in "${tables[@]}"; do
  schema_file="$backup_directory/clickhouse/schema/$table.sql"
  data_file="$backup_directory/clickhouse/data/$table.native.gz"
  [[ -s $schema_file && -s $data_file ]] || {
    echo "Missing ClickHouse schema or data for $table." >&2
    exit 1
  }

  actual_schema=$(clickhouse_query \
    "SHOW CREATE TABLE \`$target_database\`.\`$table\`")
  printf '%s\n' "$actual_schema" > "$temporary/$table.target.sql"
  sed -E "1s|^CREATE TABLE [^ ]+|CREATE TABLE $target_database.$table|" \
    "$schema_file" > "$temporary/$table.expected.sql"
  if ! cmp -s "$temporary/$table.expected.sql" "$temporary/$table.target.sql"; then
    echo "ClickHouse schema mismatch for $table; refusing to restore." >&2
    exit 1
  fi

  current_rows=$(clickhouse_query \
    "SELECT count() FROM \`$target_database\`.\`$table\`")
  [[ $current_rows == 0 ]] || {
    echo "Refusing to append backup rows to non-empty table $target_database.$table." >&2
    exit 1
  }

  expected=$(
    awk -F '\t' -v table="$table" '$1 == table { print $2 }' \
      "$backup_directory/clickhouse/counts.tsv"
  )
  [[ $expected =~ ^[0-9]+$ ]] || {
    echo "Missing or invalid ClickHouse row count for $table." >&2
    exit 1
  }
  if [[ $expected -gt 0 ]]; then
    gzip -dc "$data_file" \
      | "${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" \
        -e RESTORE_TABLE="$table" clickhouse sh -ec '
          clickhouse-client \
            --user "$CLICKHOUSE_USER" \
            --password "$CLICKHOUSE_PASSWORD" \
            --query="INSERT INTO \`$RESTORE_DATABASE\`.\`$RESTORE_TABLE\` FORMAT Native"
        '
  fi

  actual=$(
    "${compose[@]}" exec -T -e RESTORE_DATABASE="$target_database" \
      -e RESTORE_TABLE="$table" clickhouse sh -ec '
        clickhouse-client \
          --user "$CLICKHOUSE_USER" \
          --password "$CLICKHOUSE_PASSWORD" \
          --format TabSeparatedRaw \
          --query="SELECT count() FROM \`$RESTORE_DATABASE\`.\`$RESTORE_TABLE\`"
      '
  )
  [[ $actual == "$expected" ]] || {
    echo "ClickHouse row-count mismatch for $table: expected $expected, got $actual." >&2
    exit 1
  }
done

actual_version=$(clickhouse_query \
    "SELECT max(version) FROM \`$target_database\`.schema_migrations")
[[ $actual_version == "$expected_version" ]] || {
    echo "Schema migration version mismatch: expected $expected_version, got $actual_version." >&2
    exit 1
}

printf 'ClickHouse Core/Marts restored and row-count validated in %s.\n' \
  "$target_database"
printf 'Source database %s was not changed.\n' "$source_database"
