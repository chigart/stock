# Historical simulation API

The local FastAPI service exposes authentication, portfolio, and historical
simulation endpoints. It delegates market-data validation, order execution,
cash accounting, valuation, and metrics to the existing simulator; it does not
implement a second trading engine.

## Local startup

The `api` Compose service starts with `make up`. It connects to the PostgreSQL
application database, applies Alembic migrations before serving requests, and
mounts `data/` read-only and sets `DATA_LAKE_ROOT` to `/app/data/gold`, where
the Gold manifest is written by the historical export. API host port is
configured by `API_PORT` (default `8000`). Interactive OpenAPI documentation is
available at `http://localhost:8000/docs`; the generated schema is at
`http://localhost:8000/openapi.json`.

For host development, install `.[api,dev]`, configure `.env`, apply
`alembic upgrade head`, then run:

```bash
uvicorn stock_market_platform.api.app:app --reload
```

The API uses `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DATABASE`,
`POSTGRES_APP_USER`, and `POSTGRES_APP_PASSWORD`. `DATA_LAKE_ROOT` identifies
the Gold data root; the API also resolves a lake root such as `data/` to
`data/gold/` when that Gold manifest exists. ClickHouse analytics uses `CLICKHOUSE_HOST`,
`CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_API_USER`, and
`CLICKHOUSE_API_PASSWORD`; the API reader account must be read-only on the
three analytics Marts. `CORS_ALLOWED_ORIGINS` is a comma-separated list of
explicit browser origins and defaults to empty. `API_TOKEN_TTL_SECONDS`
defaults to 86400 and is bounded to 5 minutes through 30 days.

## Authentication and ownership

Register with `POST /api/v1/auth/register`, then log in at
`POST /api/v1/auth/login`. Login returns an opaque bearer token; only its
SHA-256 digest is stored in PostgreSQL. Passwords are stored as salted scrypt
hashes. Send the token in `Authorization: Bearer <token>` and revoke it
immediately with `POST /api/v1/auth/logout`. Protected portfolio and simulation
queries are scoped to the authenticated user; an inaccessible resource returns
the same 404 response as an unknown resource. Order quantities are capped at
one billion shares and pages at 100 results. Sessions may include every ticker
with bars in their selected historical range.

Errors use a consistent `{"error": {"code": "...", "message": "..."}}` shape.
Collection endpoints cap page sizes at 100, except market history, which allows
up to 1,000 bars. Order submission requires an `Idempotency-Key` header;
reusing a key with the same request returns the original order, while a
different request returns 409.

## Main endpoint groups

| Group | Endpoints |
|---|---|
| Authentication | `POST /api/v1/auth/register`, `/login`, `/logout`; `GET /api/v1/auth/me` |
| Portfolios | `GET` and `POST /api/v1/portfolios`; `GET`, `PATCH`, and `DELETE /api/v1/portfolios/{id}` |
| Dataset | `GET /api/v1/datasets/inspect` (optional Gold-relative `dataset_path`) |
| Sessions | `GET` and `POST /api/v1/sessions`; `GET /api/v1/sessions/quick-start-options`; `POST /api/v1/sessions/quick-start`; `GET /api/v1/sessions/{id}`; `POST` to `/configure`, `/start`, `/pause`, `/resume`, `/advance`, or `/finish` |
| Market history | `GET /api/v1/sessions/{id}/market-data?instrument_key=...` |
| Orders | `POST /api/v1/sessions/{id}/orders`; `GET` the order collection or `/{order_id}`; cancel with `POST .../orders/{order_id}/cancel` |
| Results | `GET /api/v1/sessions/{id}/executions` and `/snapshots`; `GET /api/v1/portfolios/{id}/performance` |
| Analytics | `GET /api/v1/analytics/market-performance`, `/instrument-performance`, and `/trading-volume` |
| Operations | `GET /health/live`, `/health/ready`, and `/metrics` |

The market-history endpoint returns a paginated series of validated daily bars
for an instrument configured in the session. It reconstructs the session from
its pinned Gold manifest and never returns bars after the session's current
simulation date; before the first advance the result is empty. Up to 30 calendar
days before the configured start date are included for chart context and first-
day price changes, but these bars are not playable sessions. Session responses
include `daily_returns`, keyed by instrument, as fractional changes between the
latest two observed bars on or before the current simulation date; values are
`null` until two bars are available. Optional `start_date` and `end_date`
filters are bounded by the observed clock. Requests for an end date in the
future are rejected with `422`. Market-history pages allow up to 1,000 bars.

Session creation and configuration validate the selected instrument coverage
and requested date range in a versioned Gold `game_daily_bars` export. The
session stores the Gold manifest SHA-256, configuration, current lifecycle
status, and an ordered command log. Orders, executions, open positions, and
daily snapshots are transactionally derived from that log. Recovery rebuilds
the deterministic engine by replaying the commands and rejects a session if
its pinned manifest changes. Session mutations lock the PostgreSQL session row,
preventing conflicting advances or order operations across API workers.

Session and portfolio collection responses use persisted session configuration,
portfolio snapshots, and positions rather than reconstructing each engine.
Availability is determined from the pinned Gold manifest version; detailed
session and performance requests still validate the dataset and reconstruct
the engine. If a saved simulation's pinned manifest no longer matches the
active Gold dataset, session list items set `simulation_available` to `false`
and portfolio balances are `null`. These sessions remain persisted but cannot
be resumed or replayed against a different dataset.

The quick-start options endpoint exposes only built-in eras fully covered by
the current Gold dataset: the dot-com bubble (2000-03-10–2002-10-09), global
financial crisis (2007-10-09–2009-03-09), and COVID-19 crash
(2020-02-19–2020-08-03). A quick-start ranks eligible instruments by total
observed share volume during the selected era and uses the 100 most active
(or fewer when the dataset contains fewer eligible instruments), keeping the
in-memory simulation bounded for large Gold exports. It reuses the user's
earliest portfolio or creates a $100,000 starter portfolio, starts the
simulation, and advances to the first observed market session. Portfolio
selection remains optional.
The Gold export precomputes period coverage, instrument metadata, and the
volume rankings in a checksummed `game_catalog` artifact. Quick-start options
and portfolio/session lists read this compact index instead of scanning or
replaying the full market-data history. Regenerate the Gold `game_daily_bars`
export to create or update its catalog.

The lobby keeps the most recently loaded summaries in browser memory and
renders them immediately on return while refreshing from the API. If the
refresh fails, the cached summaries remain visible alongside an error notice.

Gold inspection and parsed market bars are cached in a bounded process-local
cache keyed by the dataset file's identity and manifest metadata. File
replacement invalidates cached content; session recovery still verifies the
pinned manifest version, and cache misses still perform the full SHA-256 and
Parquet schema/row-count checks. Dataset cache misses are serialized within an
API process to avoid duplicate large scans under concurrent requests.

Orders intentionally remain pending until the next observed market session.
They execute at that session's opening price; the UI explains the scheduled
date before advancing and shows the actual fill price in the trade area on the
execution day. Pending buys reserve estimated cash: market orders use the
latest observed close with configured slippage, and limit orders use their
limit price; transaction fees are included. Before a market close has been
observed, no estimate-based reservation is applied. Since the next opening
price can gap beyond the estimate, the execution-time cash check remains
authoritative and may reject an order. Filled orders leave the game status area
after the next market-day advance but remain in detailed trade history.

Portfolio cash, equity, P&L, and holdings reflect the latest simulation
associated with that portfolio; before the first simulation, they reflect its
configured starting cash and an empty position set. Historical snapshots and
performance queries are scoped to the latest simulation and support date
filters and bounded pagination. Financial values are persisted as exact
PostgreSQL numeric decimals. PostgreSQL owns operational data; ClickHouse
serves read-only market analytics.

The three analytics endpoints query the corresponding ClickHouse Marts:
daily market performance, instrument performance, and daily trading volume.
Daily endpoints require a date range no longer than 366 calendar days; all
endpoints cap pages at 100 rows and offsets at 100,000. Filters are bound
parameters, and queries use `FINAL` to read logical rows from
`ReplacingMergeTree` tables. Access requires a bearer token. The API connects
with a dedicated ClickHouse account that has `SELECT` only on these three
Marts; it does not receive schema/writer credentials or query Core facts.

`/health/ready` checks PostgreSQL only. If ClickHouse is unavailable, the
analytics routes return a structured `503`, while authentication,
PostgreSQL-backed operations, and game simulation remain available. Game
history always comes from the session's immutable, version-pinned Gold
Parquet release; ClickHouse is not a game-engine dependency.

The service emits structured JSON logs, readiness and liveness checks, and
Prometheus request count/latency metrics. The optional monitoring profile
scrapes `api:8000/metrics`.

## Frontend development

The React + TypeScript frontend lives in `frontend/`. It uses Vite for local
development, React Router for application routes, and a typed API client for
the endpoints above. Node.js 20 or newer and npm are required.

```bash
make up
make frontend-install
make frontend-dev
```

The frontend is available at `http://localhost:5173`. Vite proxies `/api` to
`http://localhost:8000` by default; set `VITE_API_PROXY_TARGET` in
`frontend/.env.local` to use another local API address. `VITE_API_BASE_URL`
overrides the browser API base URL where a same-origin or CORS-enabled API is
available. Copy `frontend/.env.example` to `frontend/.env.local` only when
overriding defaults. Opaque bearer tokens are stored in browser
`sessionStorage`, survive refreshes in the current tab, and are cleared when
the tab closes or the user signs out.

Run `make frontend-build` for the TypeScript check and production build, and
`make frontend-test` for unit/component tests. Install the Playwright browser
once with `cd frontend && npx playwright install chromium`, then run
`make frontend-test-e2e` for a deterministic end-to-end UI workflow using API
fixtures. The backend's API and anti-lookahead behavior are covered by the
Python API tests.
