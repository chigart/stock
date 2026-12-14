#!/usr/bin/env bash
set -Eeuo pipefail

usage() {
  echo "Usage: $0 GOLD_RELEASE BACKUP_ROOT" >&2
  exit 2
}

[[ $# -eq 2 ]] || usage

release=$1
backup_root=$2
[[ $release =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "Invalid Gold release name: $release" >&2
  exit 2
}
[[ $release != "." && $release != ".." ]] || {
  echo "Gold release must be a named immutable release directory." >&2
  exit 2
}

deploy_root=${DEPLOY_ROOT:-/opt/stock-simulator}
data_root=${DATA_ROOT:-/srv/stock-simulator}
gold_root=${GOLD_ROOT:-$data_root/datasets/gold}
env_file=${COMPOSE_ENV_FILE:-$deploy_root/secrets/databases.env}
compose_file=${DATABASES_COMPOSE_FILE:-$deploy_root/compose/databases.yml}
docker_bin=${DOCKER_BIN:-docker}
gold_release="$gold_root/$release"

[[ -r $env_file ]] || {
  echo "Compose environment file is not readable: $env_file" >&2
  exit 1
}
[[ -f $compose_file ]] || {
  echo "Database Compose file is not present: $compose_file" >&2
  exit 1
}
[[ -d $gold_release && -f $gold_release/manifest.json ]] || {
  echo "Gold release or manifest is missing: $gold_release" >&2
  exit 1
}

umask 077
mkdir -p "$backup_root"
chmod 700 "$backup_root"
timestamp=$(date -u +%Y%m%dT%H%M%SZ)
destination="$backup_root/$timestamp-$release"
[[ ! -e $destination ]] || {
  echo "Backup destination already exists: $destination" >&2
  exit 1
}
temporary=$(mktemp -d "$backup_root/.stock-backup.XXXXXX")
trap 'rm -rf -- "$temporary"' EXIT
mkdir -m 700 "$temporary/clickhouse" "$temporary/clickhouse/schema" \
  "$temporary/clickhouse/data"
compose=(
  "$docker_bin" compose
  --env-file "$env_file"
  -f "$compose_file"
)
clickhouse_exec_env=()
if [[ -n ${CLICKHOUSE_DATABASE_OVERRIDE:-} ]]; then
  [[ $CLICKHOUSE_DATABASE_OVERRIDE =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
    echo "Invalid ClickHouse database override." >&2
    exit 2
  }
  clickhouse_exec_env=(-e "CLICKHOUSE_DB=$CLICKHOUSE_DATABASE_OVERRIDE")
fi

"${compose[@]}" config --quiet

"${compose[@]}" exec -T postgres sh -ec '
  PGPASSWORD="$POSTGRES_APP_PASSWORD" pg_dump \
    --host=127.0.0.1 \
    --username="$POSTGRES_APP_USER" \
    --dbname="$POSTGRES_APP_DB" \
    --format=custom \
    --no-owner \
    --no-acl
' > "$temporary/postgres.dump"
"${compose[@]}" exec -T postgres pg_restore --list \
  < "$temporary/postgres.dump" > /dev/null

tar -cf - -C "$gold_root" "$release" | gzip -1 \
  > "$temporary/gold-$release.tar.gz"
gold_manifest_sha256=$(sha256sum "$gold_release/manifest.json" | cut -d ' ' -f 1)

configuration_archive=not-included
if [[ ${SKIP_DEPLOYMENT_CONFIG:-0} != 1 ]]; then
  config_paths=(
    compose/databases.yml
    compose/api.yml
    compose/caddy.yml
    compose/monitoring.yml
    config/Caddyfile
    config/monitoring/prometheus
    config/monitoring/grafana
    deployment/postgres/init
    deployment/clickhouse
    deployment/production/monitoring
  )
  for path in "${config_paths[@]}"; do
    [[ -e $deploy_root/$path ]] || {
      echo "Deployment configuration is missing: $deploy_root/$path" >&2
      echo "Complete Milestone 14 setup or set SKIP_DEPLOYMENT_CONFIG=1 only for local tests." >&2
      exit 1
    }
  done
  tar \
    --exclude='secrets' \
    --exclude='*.env' \
    --exclude='.env*' \
    --exclude='alertmanager.yml' \
    --exclude='*.key' \
    --exclude='*.pem' \
    -cf - -C "$deploy_root" "${config_paths[@]}" \
    | gzip -1 > "$temporary/deployment-config.tar.gz"
  gzip -t "$temporary/deployment-config.tar.gz"
  configuration_archive=included
fi

clickhouse_query() {
  local query=$1
  "${compose[@]}" exec -T "${clickhouse_exec_env[@]}" clickhouse sh -ec '
    clickhouse-client \
      --user "$CLICKHOUSE_USER" \
      --password "$CLICKHOUSE_PASSWORD" \
      --database "$CLICKHOUSE_DB" \
      --format TabSeparatedRaw \
      --query "$1"
  ' sh "$query"
}

clickhouse_export_native() {
  local query=$1
  "${compose[@]}" exec -T "${clickhouse_exec_env[@]}" clickhouse sh -ec '
    clickhouse-client \
      --user "$CLICKHOUSE_USER" \
      --password "$CLICKHOUSE_PASSWORD" \
      --database "$CLICKHOUSE_DB" \
      --query "$1"
  ' sh "$query"
}

clickhouse_database=$(clickhouse_query 'SELECT currentDatabase()')
[[ $clickhouse_database =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
  echo "Unexpected ClickHouse database name: $clickhouse_database" >&2
  exit 1
}
schema_version=$(clickhouse_query \
  "SELECT max(version) FROM \`$clickhouse_database\`.schema_migrations")
[[ $schema_version =~ ^[0-9]+$ ]] || {
  echo "Could not read the ClickHouse schema migration version." >&2
  exit 1
}
clickhouse_version=$(clickhouse_query 'SELECT version()')

tables=(
  core_dim_date
  core_dim_instrument
  core_fact_daily_bars_yearly
  mart_daily_market_performance_yearly
  mart_daily_trading_volume_yearly
  mart_instrument_performance
)

for table in "${tables[@]}"; do
  schema_query="SHOW CREATE TABLE \`$clickhouse_database\`.\`$table\`"
  clickhouse_query "$schema_query" \
    > "$temporary/clickhouse/schema/$table.sql"
  [[ -s $temporary/clickhouse/schema/$table.sql ]] || {
    echo "Missing ClickHouse schema for $table." >&2
    exit 1
  }

  export_query="SELECT * FROM \`$clickhouse_database\`.\`$table\` FORMAT Native"
  clickhouse_export_native "$export_query" \
    | gzip -1 > "$temporary/clickhouse/data/$table.native.gz"
  gzip -t "$temporary/clickhouse/data/$table.native.gz"

  row_count=$(clickhouse_query \
    "SELECT count() FROM \`$clickhouse_database\`.\`$table\`")
  [[ $row_count =~ ^[0-9]+$ ]] || {
    echo "Could not record the ClickHouse row count for $table." >&2
    exit 1
  }
  printf '%s\t%s\n' "$table" "$row_count" \
    >> "$temporary/clickhouse/counts.tsv"
done

{
  printf 'created_at_utc=%s\n' "$(date -u +%FT%TZ)"
  printf 'gold_release=%s\n' "$release"
  printf 'gold_manifest_sha256=%s\n' "$gold_manifest_sha256"
  printf 'deployment_configuration=%s\n' "$configuration_archive"
  printf 'postgres_database=%s\n' "$("${compose[@]}" exec -T postgres \
    sh -ec 'printf "%s" "$POSTGRES_APP_DB"')"
  printf 'clickhouse_database=%s\n' "$clickhouse_database"
  printf 'clickhouse_server_version=%s\n' "$clickhouse_version"
  printf 'clickhouse_schema_version=%s\n' "$schema_version"
  printf 'clickhouse_tables=%s\n' "$(IFS=,; echo "${tables[*]}")"
} > "$temporary/metadata.txt"

(
  cd "$temporary"
  find . -type f ! -name SHA256SUMS -print0 \
    | sort -z \
    | xargs -0 sha256sum > SHA256SUMS
  sha256sum -c SHA256SUMS
)

chmod 700 "$temporary" "$temporary/clickhouse" \
  "$temporary/clickhouse/schema" "$temporary/clickhouse/data"
find "$temporary" -type f -exec chmod 600 {} +
mv "$temporary" "$destination"
trap - EXIT

printf 'Manual backup created and verified: %s\n' "$destination"
printf 'Gold manifest SHA-256: %s\n' "$gold_manifest_sha256"
