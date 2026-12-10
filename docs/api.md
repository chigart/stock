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
the Gold data root. `API_TOKEN_TTL_SECONDS` defaults to 86400 and is bounded
to 5 minutes through 30 days.

## Authentication and ownership

Register with `POST /api/v1/auth/register`, then log in at
`POST /api/v1/auth/login`. Login returns an opaque bearer token; only its
SHA-256 digest is stored in PostgreSQL. Passwords are stored as salted scrypt
hashes. Send the token in `Authorization: Bearer <token>` and revoke it
immediately with `POST /api/v1/auth/logout`. Protected portfolio and simulation
queries are scoped to the authenticated user; an inaccessible resource returns
the same 404 response as an unknown resource. API requests cap sessions at 20
instruments, order quantities at one billion shares, and pages at 100 results.

Errors use a consistent `{"error": {"code": "...", "message": "..."}}` shape.
Collection endpoints cap page sizes at 100. Order submission requires an
`Idempotency-Key` header; reusing a key with the same request returns the
original order, while a different request returns 409.

## Main endpoint groups

| Group | Endpoints |
|---|---|
| Authentication | `POST /api/v1/auth/register`, `/login`, `/logout`; `GET /api/v1/auth/me` |
| Portfolios | `GET` and `POST /api/v1/portfolios`; `GET`, `PATCH`, and `DELETE /api/v1/portfolios/{id}` |
| Dataset | `GET /api/v1/datasets/inspect` (optional Gold-relative `dataset_path`) |
| Sessions | `GET` and `POST /api/v1/sessions`; `GET /api/v1/sessions/{id}`; `POST` to `/configure`, `/start`, `/pause`, `/resume`, `/advance`, or `/finish` |
| Market history | `GET /api/v1/sessions/{id}/market-data?instrument_key=...` |
| Orders | `POST /api/v1/sessions/{id}/orders`; `GET` the order collection or `/{order_id}`; cancel with `POST .../orders/{order_id}/cancel` |
| Results | `GET /api/v1/sessions/{id}/executions` and `/snapshots`; `GET /api/v1/portfolios/{id}/performance` |
| Operations | `GET /health/live`, `/health/ready`, and `/metrics` |

The market-history endpoint returns a paginated series of validated daily bars
for an instrument configured in the session. It reconstructs the session from
its pinned Gold manifest and never returns bars after the session's current
simulation date; before the first advance the result is empty. Optional
`start_date` and `end_date` filters are bounded by that observed clock. Requests
for an end date in the future are rejected with `422`. Page sizes follow the
API-wide maximum of 100.

Session creation and configuration validate the selected instrument coverage
and requested date range in a versioned Gold `game_daily_bars` export. The
session stores the Gold manifest SHA-256, configuration, current lifecycle
status, and an ordered command log. Orders, executions, open positions, and
daily snapshots are transactionally derived from that log. Recovery rebuilds
the deterministic engine by replaying the commands and rejects a session if
its pinned manifest changes. Session mutations lock the PostgreSQL session row,
preventing conflicting advances or order operations across API workers.

Portfolio cash, equity, P&L, and holdings reflect the latest simulation
associated with that portfolio; before the first simulation, they reflect its
configured starting cash and an empty position set. Historical snapshots and
performance queries are scoped to the latest simulation and support date
filters and bounded pagination. Financial values are persisted as exact
PostgreSQL numeric decimals. PostgreSQL owns operational data; ClickHouse
remains reserved for analytical market data.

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
