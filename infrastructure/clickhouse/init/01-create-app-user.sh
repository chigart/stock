#!/bin/bash
set -euo pipefail

if [[ ! "$CLICKHOUSE_APP_USER" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "CLICKHOUSE_APP_USER must be a simple SQL identifier" >&2
    exit 1
fi

if [[ ! "$CLICKHOUSE_DB" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "CLICKHOUSE_DB must be a simple SQL identifier" >&2
    exit 1
fi

escaped_password=${CLICKHOUSE_APP_PASSWORD//\'/\'\'}

clickhouse-client \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --multiquery \
    --query "
        CREATE DATABASE IF NOT EXISTS \`$CLICKHOUSE_DB\`;
        CREATE USER IF NOT EXISTS \`$CLICKHOUSE_APP_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        ALTER USER \`$CLICKHOUSE_APP_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        REVOKE ALL ON *.* FROM \`$CLICKHOUSE_APP_USER\`;
        GRANT SELECT, INSERT, CREATE TABLE, ALTER TABLE
            ON \`$CLICKHOUSE_DB\`.* TO \`$CLICKHOUSE_APP_USER\`;
    "
