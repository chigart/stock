# Data Engineering Dashboard

The dashboard is a separate local application; it does not use or change the
Stock Simulator's frontend or API. Its React + TypeScript frontend runs on
`http://localhost:5174`; the dedicated FastAPI backend runs in Compose at
`http://localhost:8001` (`DASHBOARD_API_PORT`). The backend OpenAPI page is at
`/docs`. Both host ports bind to `127.0.0.1`. Do not publish these services
outside the local machine.

## Start and validate

Update `.env` from the current `.env.example`, including the dedicated
ClickHouse dashboard password, then start the normal local stack:

```bash
make validate
make up
make dashboard-install
make dashboard-dev
```

`clickhouse-dashboard-user-init` creates or updates the dashboard ClickHouse
user on every stack startup, including when a ClickHouse data volume already
exists. That account has `SELECT` permission only on the configured analytics
database. The dashboard API also waits for the existing Kafka, ClickHouse, and
Airflow services.

For frontend checks, run `make dashboard-build` and `make dashboard-test`.
The development server uses port `5174` so it does not compete with the Stock
Simulator's port `5173`. To proxy to a different API host port, set
`VITE_DASHBOARD_API_PROXY_TARGET` in
`dashboard/frontend/.env.local`.

## Integrations and data boundaries

- **Prometheus:** target health, host CPU/memory/disk, container health, Kafka
  lag/offset rate, ingestion and Spark metrics. Start the optional monitoring
  profile with `make monitoring-up`; unavailable monitoring is shown explicitly.
- **Airflow:** DAGs, run history, task instances, and the health endpoint use
  Airflow 3's JWT API, obtaining a token with the configured local Airflow
  credentials.
- **ClickHouse:** bounded recent trades, quotes, and bars are queried with
  parameterized `SELECT` statements through the dashboard-only read account.
- **Kafka:** a bounded tail of `market.raw.alpaca` is inspected without
  committing offsets. Only records marked `stream_mode=test` are returned in
  the test-stream view.
- **Alpaca clock:** the market-open status and next open/close are fetched from
  Alpaca when credentials are configured. Missing credentials or an unavailable
  clock are shown as unavailable, not inferred from weekday/time rules.

Processed market events come from ClickHouse. Alpaca FAKEPACA events are
simulated, raw-only events; they are never represented as processed events and
the existing ingestion pipeline does not publish them to canonical topics.
The raw-event view is a bounded sample, not a complete audit history.

## Supported operations

The dashboard can trigger the allowlisted `market_streaming_pipeline` and
`historical_batch_pipeline` DAGs. The market streaming operation starts the
existing combined Airflow pipeline (Alpaca ingestion and Spark processing).
Triggering an allowlisted DAG automatically unpauses it in Airflow so the
requested run is scheduled.
Select either live data or the Alpaca FAKEPACA test stream; both modes can be
started at any time, and the UI independently displays whether Alpaca reports
the stock market open. Test mode forces the `FAKEPACA` symbol and remains
raw-only. Live symbols and channels are validated by the API and again by the
existing Alpaca settings loader in the DAG.

An active market-streaming run is stopped by marking its active task instances
and DAG run failed through Airflow's public API. The dashboard does not run
shell commands, control Docker, or accept arbitrary DAG configuration.
Historical batch runs use their existing DAG defaults; dashboard users cannot
pass file paths or arbitrary task parameters. Check task status and detailed
logs in the Airflow UI.

## Configuration and troubleshooting

The API reads the existing `ALPACA_API_KEY` and `ALPACA_SECRET_KEY` only for
Alpaca market-clock status. Ingestion credentials and default live symbols and
channels are already passed to Airflow by Compose. The API uses
`DASHBOARD_REQUEST_TIMEOUT_SECONDS` for external local integrations and caps
market/raw event samples with `DASHBOARD_MAX_MARKET_EVENTS` and
`DASHBOARD_MAX_RAW_EVENTS`.

If a section is unavailable, check that its service is healthy and its
configuration is present. Prometheus sections require `make monitoring-up`.
The Airflow API requires the local Airflow credentials in `.env`. If
ClickHouse access fails after startup, inspect the
`clickhouse-dashboard-user-init` container logs; the dashboard credentials
must match the dedicated `CLICKHOUSE_DASHBOARD_USER` and
`CLICKHOUSE_DASHBOARD_PASSWORD` values.
