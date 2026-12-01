# Local Infrastructure Images

The Compose stack uses explicit image tags rather than floating `latest` tags.
These versions were checked against the official release and image listings on
2026-11-22.

| Service | Image | Pinned version | Official source |
|---|---|---:|---|
| Apache Kafka | `apache/kafka` | `4.4.0` | [Kafka releases](https://kafka.apache.org/community/downloads/), [Kafka Docker guide](https://kafka.apache.org/44/getting-started/docker/) |
| ClickHouse | `clickhouse/clickhouse-server` | `26.10.3.7` | [ClickHouse Docker image](https://hub.docker.com/r/clickhouse/clickhouse-server) |
| PostgreSQL | `postgres` | `18.7` | [PostgreSQL Docker image](https://hub.docker.com/_/postgres) |

The selected tags are recorded in
[`infrastructure/docker-compose.yml`](../infrastructure/docker-compose.yml).
Update them deliberately after checking release support and compatibility.

## Network, ports, and persistent storage

Compose connects the services to a user-defined bridge network named
`infrastructure` (Compose may prefix the runtime resource with the project
name). Services resolve each other by service name on that network. Published
ports allow local host tools and tests to connect:

| Service | Host port(s) | Container port(s) | Purpose |
|---|---:|---:|---|
| Kafka | `KAFKA_HOST_PORT` (default `9092`) | `9094` | External Kafka listener |
| ClickHouse | `CLICKHOUSE_HTTP_PORT` (`8123`), `CLICKHOUSE_NATIVE_PORT` (`9000`) | `8123`, `9000` | HTTP and native clients |
| PostgreSQL | `POSTGRES_PORT` (`5432`) | `5432` | PostgreSQL client connections |

Within Compose, use `kafka:9092` for Kafka's internal listener,
`clickhouse:8123` or `clickhouse:9000` for ClickHouse, and `postgres:5432` for
PostgreSQL. ClickHouse and PostgreSQL host ports bind to `127.0.0.1`; Kafka's
published listener binds to the host port configured above.

The `kafka_data`, `clickhouse_data`, and `postgres_data` named volumes hold
service data under the Compose project. Normal shutdown preserves these
volumes. The reset operation removes them and is destructive.

## Environment and credentials

Copy `.env.example` to `.env` and replace its password placeholders before
starting the services. Compose and the operational scripts read this file;
never commit it or put real credentials in documentation.

| Variable(s) | Purpose |
|---|---|
| `PROJECT_ENV`, `TZ` | Environment label applied to containers and service timezone |
| `KAFKA_HOST_PORT` | Host port for the external Kafka listener |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka host endpoint used by integration tests; keep it aligned with the published port |
| `KAFKA_INTERNAL_LISTENER`, `KAFKA_EXTERNAL_LISTENER` | Kafka advertised addresses for Compose clients and host clients |
| `KAFKA_BROKER_ID`, `KAFKA_CLUSTER_ID`, `KAFKA_CONTROLLER_QUORUM_VOTERS` | Single-node KRaft identity and controller configuration |
| `CLICKHOUSE_HOST`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_NATIVE_PORT` | Host connection settings |
| `CLICKHOUSE_DATABASE` | ClickHouse analytics database (`market_data`) |
| `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | Bootstrap account used during server initialization |
| `CLICKHOUSE_APP_USER`, `CLICKHOUSE_APP_PASSWORD` | Restricted application/test account |
| `POSTGRES_HOST`, `POSTGRES_PORT` | Host connection settings |
| `POSTGRES_DATABASE` | Application database |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Bootstrap superuser used during initialization |
| `POSTGRES_APP_USER`, `POSTGRES_APP_PASSWORD` | Non-superuser application/test account |
| `SPARK_MASTER`, `SPARK_APP_NAME`, `SPARK_CHECKPOINT_DIR` | Local Spark execution, application name, and default checkpoint directory |
| `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`, `SPARK_LOG_LEVEL` | Spark driver heap, SQL parallelism, and logging |
| `STREAMING_WATERMARK_DELAY`, `STREAMING_TRIGGER_INTERVAL` | Structured Streaming event-time and trigger defaults |

Bootstrap credentials are distinct from application credentials. Applications
and tests should use the `*_APP_USER` and `*_APP_PASSWORD` settings, not the
bootstrap accounts. Test connection settings can be overridden with process
environment variables; see [Integration tests](#integration-tests).

## Starting and checking the integrated stack

Start all services and inspect their health:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml up -d
docker compose --env-file .env -f infrastructure/docker-compose.yml ps
```

Host connections use `localhost`; services in the Compose network use service
names:

| Service | Host endpoint | Compose endpoint |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:9092` |
| ClickHouse HTTP | `localhost:8123` | `clickhouse:8123` |
| ClickHouse native | `localhost:9000` | `clickhouse:9000` |
| PostgreSQL | `localhost:5432` | `postgres:5432` |

Stop the containers without deleting their persistent data:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml down
```

Do not add `-v` unless you intend to remove the named data volumes.

Kafka, ClickHouse, and PostgreSQL persist data in the `kafka_data`,
`clickhouse_data`, and `postgres_data` named volumes respectively. A normal
`down` followed by `up -d` recreates containers and the network while retaining
these volumes.

## Operational scripts

The scripts under `scripts/` can be run from any working directory:

```bash
./scripts/start.sh
./scripts/status.sh
./scripts/logs.sh clickhouse
./scripts/logs.sh --follow kafka
./scripts/stop.sh
```

`start.sh` waits for every service to become healthy. `stop.sh` preserves
volumes. `reset.sh` is destructive: it requires an interactive confirmation
before removing the infrastructure's named volumes.

The root `Makefile` provides equivalent shortcuts and a Compose configuration
check:

```bash
make help
make up
make status
make logs-clickhouse
make down
make validate
```

`make reset` delegates to the same explicitly confirmed, destructive reset
script; it does not run as part of startup or shutdown.

## Health checks and resource limits

Compose reports services healthy only after their service-specific health
checks succeed:

- Kafka lists topics through its internal broker listener.
- ClickHouse authenticates as the application user and executes `SELECT 1`.
- PostgreSQL verifies database readiness and executes `SELECT 1` as the
  application role.

Kafka has a 1 GiB memory limit and a fixed 512 MiB JVM heap. ClickHouse has a
1.5 GiB container limit, a 1.2 GB global server allocation limit, and an
800 MB default per-query limit. PostgreSQL has a 512 MiB memory limit. The
combined configured container ceiling is 3 GiB.

## Integration tests

Install the Python application and development dependencies in a virtual
environment, copy `.env.example` to `.env`, configure the local service
credentials, and start the infrastructure:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
cp .env.example .env
make up
pytest tests/infrastructure -v
pytest tests/integration -v
```

Integration test settings are loaded from `.env` and then overridden by
environment variables. The connection settings are `KAFKA_BOOTSTRAP_SERVERS`,
`CLICKHOUSE_HOST`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_DATABASE`,
`CLICKHOUSE_APP_USER`, `CLICKHOUSE_APP_PASSWORD`, `POSTGRES_HOST`,
`POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_APP_USER`, and
`POSTGRES_APP_PASSWORD`. Missing required settings are reported as a test
configuration error. Unreachable services are skipped as unavailable;
connection, authentication, and functional failures are reported separately.
Test topics and temporary tables use unique names and are removed after each
test. The Spark-to-ClickHouse integration also removes its uniquely identified
rows from application tables after checking sink and checkpoint-recovery
behavior.

## Local Spark setup

Spark runs as a local host process; it is not part of Docker Compose. Install
the optional dependency with `python -m pip install -e ".[spark]"` and use
Java 17, 21, or 25. The default `SPARK_MASTER=local[2]` limits local worker
threads, the 4 GiB driver heap is appropriate for the 16 GiB development
machine, and four shuffle partitions avoid Spark's much larger default for
small local workloads. Adjust these settings in `.env` if required.

`SPARK_CHECKPOINT_DIR` defaults to `./data/checkpoints`. Each streaming query
uses a separate subdirectory below `kafka/`; keep these checkpoints for normal
restarts. The watermark, window, and trigger settings are validated positive
Spark durations. Structured logs report per-batch input and processed rates,
invalid and duplicate records, late rows, batch duration, and execution
latency. Startup/shutdown health reports include query statuses, last
successful batches, processing and Kafka errors, and a point-in-time broker
connectivity check. The Kafka connector is resolved as the Spark 4.3.0 / Scala
2.13 Maven package when a Spark session is created, so the first start requires
access to Maven Central.

## ClickHouse

ClickHouse is limited to 1.5 GiB of container memory. Its global server
allocation limit is 1.2 GB and the default per-query limit is 800 MB, leaving
headroom for the server process and other containers on the host.

`CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` are initialization credentials;
do not use them in application connections. The initialization script creates
the application account from `CLICKHOUSE_APP_USER` and
`CLICKHOUSE_APP_PASSWORD`, granting only `SELECT`, `INSERT`, `CREATE TABLE`,
and `ALTER TABLE` on `CLICKHOUSE_DATABASE`. The health check authenticates as
that application account and runs `SELECT 1`.

The image runs initialization scripts only when it initializes an empty data
volume. ClickHouse schema creation is versioned and additive. After the
database exists, initialize its tables with the CLI:

```bash
make clickhouse-init
```

The schema creates `market_data.market_trades`, `market_data.market_quotes`,
`market_data.market_bars`, and `market_data.trade_aggregates_1m` as `MergeTree`
tables. Event-time and window timestamps use `DateTime64(6, 'UTC')`; financial
values use decimal types. Tables are partitioned by event/window month and
ordered by symbol and time for time-series queries. Each initialization applies
only unapplied migrations recorded in `market_data.schema_migrations`; future
schema changes must be new additive migrations, not edits that drop or recreate
existing tables. `MergeTree` is append-oriented and does not itself deduplicate
replayed records. Analytical query examples group by stable event or aggregate
IDs before computing counts and sums. ClickHouse writes use bounded batches and
retry transient connection/operational failures with exponential backoff; the
maximum retry count and initial delay are set with `CLICKHOUSE_MAX_RETRIES`
and `CLICKHOUSE_RETRY_BACKOFF_SECONDS`.

The table-specific time keys are:

| Table | Partition key | Sorting key |
|---|---|---|
| `market_trades` | `toYYYYMM(event_time)` | `(symbol, event_time, event_id)` |
| `market_quotes` | `toYYYYMM(event_time)` | `(symbol, event_time, event_id)` |
| `market_bars` | `toYYYYMM(window_start)` | `(symbol, interval, window_start, event_id)` |
| `trade_aggregates_1m` | `toYYYYMM(window_start)` | `(symbol, window_start)` |

Trades store `trade_id`, price, quantity, exchange, conditions, and optional
currency/tape; quotes store bid/ask prices and sizes, exchanges, and optional
conditions/currency/tape; bars store interval, OHLC, volume, and optional VWAP
and trade count; one-minute aggregates store the aggregation ID, trade count,
total volume, VWAP, and min/max/average prices. Trades, quotes, and bars use
their event UUID as the stable replay key; aggregates use `aggregation_id`.
The three processed-event tables also preserve schema version, source, optional
provider feed and receive time, symbol, and their event or window timestamps.
Aggregate rows preserve their event type and schema version.

The checked-in configuration uses `CLICKHOUSE_DATABASE=market_data`. To
transition an existing local volume configured with a different database,
update only `CLICKHOUSE_DATABASE` in `.env`, then recreate the ClickHouse
container and rerun the bootstrap script. The old database and its data remain
in the named volume:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml up -d clickhouse
docker compose -f infrastructure/docker-compose.yml exec clickhouse \
  /docker-entrypoint-initdb.d/01-create-app-user.sh
```

The script creates the configured database if absent and reapplies the
application-user grants; it does not remove existing databases. Then run the
Python schema initialization above to create the analytics tables.

The HTTP and native ports are bound to the local host only. Connect from the
host through `localhost:8123` or `localhost:9000`, and from other Compose
services through `clickhouse:9000`.

## PostgreSQL

The PostgreSQL image's `POSTGRES_USER` is a bootstrap superuser used only by
the initialization process. Application connections use
`POSTGRES_APP_USER` and `POSTGRES_APP_PASSWORD`; that role is explicitly
non-superuser and cannot create databases or roles. It can connect to
`POSTGRES_DATABASE`, create objects in the `public` schema, and use objects it
owns.

The initialization script creates the application database and role when the
volume is first initialized. As with the image's other initialization scripts,
it does not run automatically for an existing data volume. It is safe to
reapply after changing the app password or grants:

```bash
docker compose -f infrastructure/docker-compose.yml exec postgres \
  /docker-entrypoint-initdb.d/01-create-app-user.sh
```

Port 5432 is bound to the local host. Connect from the host through
`localhost:5432` and from other Compose services through `postgres:5432`.

The PostgreSQL container is limited to 512 MiB. Together with the 1 GiB Kafka
and 1.5 GiB ClickHouse limits, the stack has a 3 GiB combined container memory
ceiling; actual usage is usually lower.

## Kafka memory

The Kafka container is limited to 1 GiB, with its JVM heap fixed at 512 MiB
(`-Xms512m -Xmx512m`). This leaves memory for JVM native/off-heap allocations
and other process overhead; heap size is not the container's total memory use.

Kafka writes its logs to `/var/lib/kafka/data`, backed by the `kafka_data`
named volume. This directory is present in the pinned image and writable by
its non-root `appuser`.
