#!/bin/bash
set -euo pipefail

if [[ ! "$CLICKHOUSE_API_USER" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "CLICKHOUSE_API_USER must be a simple SQL identifier" >&2
    exit 1
fi

if [[ ! "$CLICKHOUSE_DATABASE" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "CLICKHOUSE_DATABASE must be a simple SQL identifier" >&2
    exit 1
fi

if [[ -z "$CLICKHOUSE_API_PASSWORD" ]]; then
    echo "CLICKHOUSE_API_PASSWORD must not be empty" >&2
    exit 1
fi

escaped_password=${CLICKHOUSE_API_PASSWORD//\'/\'\'}

clickhouse-client \
    --host "$CLICKHOUSE_HOST" \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --multiquery \
    --query "
        CREATE USER IF NOT EXISTS \`$CLICKHOUSE_API_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        ALTER USER \`$CLICKHOUSE_API_USER\`
            IDENTIFIED WITH sha256_password BY '$escaped_password';
        REVOKE ALL ON *.* FROM \`$CLICKHOUSE_API_USER\`;
        GRANT SELECT ON \`$CLICKHOUSE_DATABASE\`.mart_daily_market_performance_yearly
            TO \`$CLICKHOUSE_API_USER\`;
        GRANT SELECT ON \`$CLICKHOUSE_DATABASE\`.mart_instrument_performance
            TO \`$CLICKHOUSE_API_USER\`;
        GRANT SELECT ON \`$CLICKHOUSE_DATABASE\`.mart_daily_trading_volume_yearly
            TO \`$CLICKHOUSE_API_USER\`;
    "
