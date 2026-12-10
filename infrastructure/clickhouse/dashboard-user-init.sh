#!/bin/bash
set -euo pipefail

for identifier in "$CLICKHOUSE_DASHBOARD_USER" "$CLICKHOUSE_DB"; do
    if [[ ! "$identifier" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
        echo "Dashboard ClickHouse user and database must be simple SQL identifiers" >&2
        exit 1
    fi
done

escaped_password=${CLICKHOUSE_DASHBOARD_PASSWORD//\'/\'\'}

clickhouse-client \
    --host "$CLICKHOUSE_HOST" \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --multiquery \
    --query "
        CREATE USER IF NOT EXISTS \`$CLICKHOUSE_DASHBOARD_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        ALTER USER \`$CLICKHOUSE_DASHBOARD_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        REVOKE ALL ON *.* FROM \`$CLICKHOUSE_DASHBOARD_USER\`;
        GRANT SELECT ON \`$CLICKHOUSE_DB\`.* TO \`$CLICKHOUSE_DASHBOARD_USER\`;
    "
