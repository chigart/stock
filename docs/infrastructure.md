# Local Infrastructure Images

The Compose stack uses explicit image tags rather than floating `latest` tags.
These versions were checked against the official release and image listings on
2026-11-22.

| Service | Image | Pinned version | Official source |
|---|---|---:|---|
| Apache Kafka | `apache/kafka` | `4.4.0` | [Kafka releases](https://kafka.apache.org/community/downloads/), [Kafka Docker guide](https://kafka.apache.org/44/getting-started/docker/) |
| ClickHouse | `clickhouse/clickhouse-server` | `26.10.3.7` | [ClickHouse Docker image](https://hub.docker.com/r/clickhouse/clickhouse-server) |
| PostgreSQL | `postgres` | `18.7` | [PostgreSQL Docker image](https://hub.docker.com/_/postgres) |
| Local Airflow | `apache/airflow` | `3.4.0-python3.11` | [Airflow Docker image](https://hub.docker.com/r/apache/airflow) |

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
| Simulation API | `API_PORT` (`8000`) | `8000` | Local FastAPI/OpenAPI service |
| Dashboard API | `DASHBOARD_API_PORT` (`8001`) | `8000` | Local-only data-engineering dashboard backend |
| Airflow API server | `AIRFLOW_API_PORT` (`8080`) | `8080` | Local Airflow UI and API |

Within Compose, use `kafka:9092` for Kafka's internal listener,
`clickhouse:8123` or `clickhouse:9000` for ClickHouse, and `postgres:5432` for
PostgreSQL. ClickHouse and PostgreSQL host ports bind to `127.0.0.1`; Kafka's
published listener binds to the host port configured above.

The `kafka_data`, `clickhouse_data`, `postgres_data`, and `airflow_logs` named
volumes hold service data under the Compose project.
Normal shutdown preserves these volumes. The reset operation removes
infrastructure volumes and is destructive.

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
| `CLICKHOUSE_DASHBOARD_USER`, `CLICKHOUSE_DASHBOARD_PASSWORD` | Dedicated dashboard account granted `SELECT` only |
| `POSTGRES_HOST`, `POSTGRES_PORT` | Host connection settings |
| `POSTGRES_DATABASE` | Application database |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Bootstrap superuser used during initialization |
| `POSTGRES_APP_USER`, `POSTGRES_APP_PASSWORD` | Non-superuser application/test account |
| `API_PORT`, `API_TOKEN_TTL_SECONDS` | Local simulation API host port and bearer-token lifetime |
| `DASHBOARD_API_PORT`, `DASHBOARD_REQUEST_TIMEOUT_SECONDS`, `DASHBOARD_MAX_MARKET_EVENTS`, `DASHBOARD_MAX_RAW_EVENTS` | Local dashboard API port, integration timeout, and bounded event sample sizes |
| `AIRFLOW_DB_NAME`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` | Dedicated Airflow metadata database and non-superuser role |
| `AIRFLOW_FERNET_KEY`, `AIRFLOW_API_JWT_SECRET` | Airflow metadata encryption and API authentication secret |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_EMAIL` | Local Airflow administrator |
| `AIRFLOW_API_PORT`, `AIRFLOW_SPARK_SUBNET`, `AIRFLOW_SPARK_DRIVER_IP` | Local Airflow API/UI port and Spark driver networking |
| `SPARK_MASTER`, `SPARK_APP_NAME`, `SPARK_CHECKPOINT_DIR`, `SPARK_UI_PORT` | Local Spark execution, application name, checkpoint directory, and fixed Spark UI port (`4040`) |
| `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`, `SPARK_LOG_LEVEL` | Spark driver heap, SQL parallelism, and logging |
| `STREAMING_WATERMARK_DELAY`, `STREAMING_TRIGGER_INTERVAL` | Structured Streaming event-time and trigger defaults |

Bootstrap credentials are distinct from application credentials. Applications
and tests should use the `*_APP_USER` and `*_APP_PASSWORD` settings, not the
bootstrap accounts. Test connection settings can be overridden with process
environment variables; see [Integration tests](#integration-tests).

## Starting and checking the integrated stack

The standard local startup includes Airflow and its host Spark Standalone
worker. After configuring `.env` and running `make spark-setup`, start and
inspect the full stack with:

```bash
make up
make status
```

Host connections use `localhost`; services in the Compose network use service
names:

| Service | Host endpoint | Compose endpoint |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:9092` |
| ClickHouse HTTP | `localhost:8123` | `clickhouse:8123` |
| ClickHouse native | `localhost:9000` | `clickhouse:9000` |
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| Simulation API | `localhost:8000` | `api:8000` |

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
- The simulation API checks PostgreSQL readiness; container startup applies
  Alembic migrations before launching FastAPI.
- Airflow checks the API server, scheduler, DAG processor, and triggerer.

Kafka has a 1 GiB memory limit and a fixed 512 MiB JVM heap. ClickHouse has a
1.5 GiB container limit, a 1.2 GB global server allocation limit, and an
800 MB default per-query limit. PostgreSQL and the simulation API each have a
512 MiB memory limit. The combined configured container ceiling is 3.5 GiB.

## Integration tests

Install the Python application and development dependencies in a virtual
environment, copy `.env.example` to `.env`, configure the local service and
Airflow credentials, and follow the Airflow setup above to install Spark and
start the default stack:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
cp .env.example .env
make spark-setup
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

The standalone Spark streaming CLI runs as a local host process; the
`market_streaming_pipeline` DAG runs Spark in local mode inside the Airflow
scheduler container so its Kafka and ClickHouse clients use the Compose
network. The Airflow image includes Java's CA trust store because Spark resolves
its Kafka connector over TLS through Ivy. The host Spark Standalone worker is
used by the historical batch DAG.
Install the optional Spark dependency with
`python -m pip install -e ".[spark]"` and use Java 17, 21, or 25. The default
`SPARK_MASTER=local[2]` limits local worker threads, the 4 GiB driver heap is
appropriate for the 16 GiB development machine, and four shuffle partitions
avoid Spark's much larger default for small local workloads. Adjust these
settings in `.env` if required.

The Spark application UI uses `SPARK_UI_PORT` (default `4040`) and is published
from the Airflow scheduler at `http://localhost:4040` while a Spark task runs.
Spark does not fall back to another port: if the port is occupied, the
application fails to start. This is enforced with Spark's
`spark.port.maxRetries=0`; other Spark services that cannot bind their
configured ports also fail immediately rather than retrying. Find a process
holding the UI port with `ss -ltnp 'sport = :4040'`. Stop that process first,
or change `SPARK_UI_PORT` in `.env` and restart the stack. The Spark log reports
the bound UI URL; it is available only while the Spark application is running.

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

## Local Airflow and Spark Workflows

Airflow is included in the default local Compose stack, but not in the host
application runtime. Its pinned Airflow 3 image contains the Spark provider,
FAB auth manager, PySpark, ClickHouse client, Parquet, Kafka, and Alpaca
dependencies. Airflow uses `LocalExecutor`, a dedicated PostgreSQL metadata
database, and separate API server, scheduler, DAG processor, and triggerer
services. The Airflow role is separate from the application role and is not a
superuser. Secrets are read from `.env`; the metadata connection is assembled
from the database credentials at container startup.

Before the first startup, create `.env` from `.env.example`, replace every
credential placeholder with a unique local secret, and install the host Spark
environment with Python 3.11:

```bash
cp .env.example .env
make spark-setup
```

Generate an Airflow Fernet key and API JWT secret, and put the results in
`AIRFLOW_FERNET_KEY` and `AIRFLOW_API_JWT_SECRET` in `.env`:

```bash
.venv-spark/bin/python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'
python -c 'import secrets; print(secrets.token_urlsafe(48))'
```

Set distinct non-placeholder values for the Airflow database and administrator
credentials as well. The startup check rejects missing secrets and invalid
Fernet keys before starting containers.

`make up` starts the base services, reapplies the idempotent PostgreSQL
initialization script to ensure the Airflow role/database exist, starts the
host Spark Standalone master/worker, then starts Airflow and waits for health.
`make airflow-up` is an alias. Airflow containers use the current host UID so
they can write to the mounted data lake without broadening directory
permissions. The host worker is limited by default to two cores and 2 GiB; its
Python 3.11 environment and project source must match the Airflow driver and
host checkout. Airflow connects to the host master through
`host.docker.internal:7077`. The scheduler has a fixed address on the
`AIRFLOW_SPARK_SUBNET` bridge network so the host worker can reach the Spark
driver. Choose a subnet that does not overlap another local Docker network.
The project source and `DATA_LAKE_ROOT` data directory are mounted read-only
and read/write respectively where needed; Raw data is not copied into
containers.

The `historical_batch_pipeline` DAG is manually triggered, has no periodic
schedule, disables catchup, permits one active run, retries failed tasks twice,
and applies a six-hour task timeout. Its default sample fraction is `0.05` to
bound local validation. Run configuration can select categories, symbols,
source files, date ranges, and Gold products. The Spark task submits in client
mode and waits for Spark completion; its Airflow task log contains submission
output. The Silver task records invalid and duplicate counts in its report and
continues with valid rows, so deterministic data-quality findings do not
trigger futile task retries. Task retries use the pipeline's replay-safe lake
manifests and ClickHouse checkpoints. For an intentional full run, set the DAG
`sample_fraction` parameter to `1.0`. Individual historical CLI stages remain
available for debugging; the complete workflow is run through Airflow.

The manually triggered `market_streaming_pipeline` DAG initializes Kafka
topics, then runs the existing Alpaca ingestion and Spark streaming components
in parallel. Both tasks are intentionally long-running and the DAG stays
active while they run. Cancel the DAG run in Airflow to send shutdown signals
and stop both tasks. The Spark task runs in local mode inside the scheduler
container to use Kafka and ClickHouse on the Compose network; it reuses the
configured checkpoint directory. Configure Alpaca credentials and feed
settings in `.env` before triggering the DAG. Individual `ingest alpaca` and
`stream start` CLI commands remain available for debugging.

The long-running Airflow services have a combined 5.1 GiB container memory
limit; the one-shot initialization service is separately limited to 768 MiB.
The host Spark worker is separately configured for 2 GiB. On a 16 GiB
development machine, stop Airflow and host Spark while keeping Kafka,
ClickHouse, and PostgreSQL running with:

```bash
make airflow-down
make spark-standalone-status
```

`airflow-down` stops Airflow and host Spark but preserves the data lake,
metadata database, and base services. `make down` stops the full stack and
host Spark while preserving named data volumes. The Airflow API server, which
also hosts the UI, is bound to `127.0.0.1`; use the administrator credentials
in `.env`.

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

## Local monitoring and observability

Monitoring is an independent, opt-in Compose profile. It does not start or
gate the data services, and a monitoring endpoint failure does not stop
ingestion or processing. Its pinned images are:

| Service | Image |
|---|---|
| Prometheus | `prom/prometheus:v3.5.0` |
| Grafana | `grafana/grafana:12.4.0` |
| Pushgateway | `prom/pushgateway:v1.11.2` |
| Host exporter | `prom/node-exporter:v1.13.1` |
| Container exporter | `ghcr.io/google/cadvisor:v0.61.1` |
| Kafka exporter | `danielqsj/kafka-exporter:v1.9.0` |
| PostgreSQL exporter | `prometheuscommunity/postgres-exporter:v0.21.1` |
| Airflow StatsD exporter | `prom/statsd-exporter:v0.28.0` |
| Docker socket proxy | `tecnativa/docker-socket-proxy:0.3.0` |
| Docker health exporter base | `python:3.11.15-slim` |

Set a unique `GRAFANA_ADMIN_PASSWORD` in `.env`, then start and inspect the
monitoring services independently from the data stack:

```bash
make monitoring-up
make monitoring-status
```

Prometheus is available at `http://localhost:9090`, Grafana at
`http://localhost:3000`, and the Pushgateway at `http://localhost:9091`.
Grafana is provisioned with Prometheus as its default data source and the
dashboards under `infrastructure/monitoring/grafana/dashboards/`. Persistent
volumes retain Prometheus history (15 days by default), Grafana state, and
Pushgateway groups. Stop services without deleting data with
`make monitoring-down`; ordinary `down` operations do not remove these volumes.

Prometheus scrapes host CPU, memory, disk, and network metrics from node
exporter; container resource and health metrics from cAdvisor and the Docker
health exporter; Kafka broker/topic/consumer-group metrics; ClickHouse's
native `/metrics` endpoint; PostgreSQL connection/resource metrics; Airflow
StatsD metrics; and the ingestion and Spark Streaming HTTP endpoints. The
Prometheus container resolves the host endpoints using
`host.docker.internal`. Airflow DAG tasks publish Airflow StatsD metrics;
the host ingestion and Spark HTTP endpoints are populated by standalone
component runs. The pipeline overview represents the implemented
Raw → Bronze → Silver → Core → Marts stages; Gold is deliberately not
instrumented.

Set `PROMETHEUS_PUSHGATEWAY_URL=http://localhost:9091` in `.env` for host-run
historical commands. For Airflow containers, set
`AIRFLOW_PROMETHEUS_PUSHGATEWAY_URL=http://pushgateway:9091`. Stage groups use
only the fixed `stage` names and are updated in place on retries; run IDs,
symbols, and file paths are not Prometheus labels. Pushgateway persistence
retains the last stage state across gateway restarts. A Pushgateway error is
logged but does not fail or retry a completed data operation. Metrics are
non-blocking; inspect the corresponding pipeline logs if a metrics push fails.

The Docker health exporter uses a Docker socket proxy with only container
inspection endpoints enabled and POST operations disabled. cAdvisor requires
read-only host filesystem, cgroup, and Docker runtime mounts to measure
container resources. These exporters are available only in the local
monitoring profile; do not copy this host access configuration into a
production environment.

## Monitoring dashboards, metrics, and alerts

| Dashboard | Purpose |
|---|---|
| Infrastructure Health | Host CPU/memory/network, container resources/health, PostgreSQL connections |
| Kafka | Brokers, topic offsets, consumer-group lag |
| Spark Streaming | Per-query input/processed records, invalid/duplicate/late rows, duration, and status |
| Historical Batch | Bronze/Silver stage status, duration, rows, and quality |
| Airflow | Scheduler heartbeat, DAG import errors, executor queue/running tasks, task states |
| ClickHouse | Query and insert rates, merge activity, disk use, failed selects |
| Data Pipeline Overview | Stage status/freshness and record/quality counts for Raw → Bronze → Silver → Core → Marts |

Long-running ingestion and Spark processes expose counters and latest-batch
gauges on ports `9464` and `9465` (configurable with
`PROMETHEUS_INGESTION_METRICS_PORT` and `PROMETHEUS_SPARK_METRICS_PORT`).
Prometheus labels are restricted to bounded message types, query names,
pipeline stages, and known quality-issue categories. Dataset versions remain
in manifests and logs, rather than labels. The historical quality metrics
include missing values, invalid dates/numbers/prices/volume/OHLC, missing
symbols, row-width errors, and duplicates. Historical instrument keys are
derived from source symbols/categories; there is no external instrument
mapping step in the current pipeline, so unresolved-mapping metrics do not
apply.

Prometheus evaluates rules for target and container health, host resource
pressure, Kafka broker availability and consumer lag, PostgreSQL connection
pressure, ClickHouse failures, Airflow heartbeat/import/task failures,
historical stage failures/staleness, Spark query failures/input-volume drops,
and critical OHLCV quality failures. Warning/critical rules and thresholds
are defined in `infrastructure/monitoring/prometheus/alerts.yml`; view current
state under Prometheus **Alerts**. Historical freshness uses a 30-day window
because the local DAG is manually triggered. No external notification
receiver is configured.

Airflow uses `LocalExecutor`, so tasks run in the scheduler container rather
than separate worker containers. Airflow's scheduler and DAG processor
heartbeat/import metrics and Docker health checks are used to observe these
components. The default stack includes the small StatsD exporter; stopping
Airflow preserves its metadata and the monitoring stack.

For troubleshooting, use `make monitoring-status`, inspect Prometheus
**Status → Targets**, then check exporter/data-service logs with
`make logs-kafka`, `make logs-clickhouse`, or
`docker compose --env-file .env -f infrastructure/docker-compose.yml logs
<service>`. A failed target is expected when its optional host process or
data service is stopped. Restarting Prometheus or Pushgateway does not remove
the persistent metrics volumes.

## Kafka memory

The Kafka container is limited to 1 GiB, with its JVM heap fixed at 512 MiB
(`-Xms512m -Xmx512m`). This leaves memory for JVM native/off-heap allocations
and other process overhead; heap size is not the container's total memory use.

Kafka writes its logs to `/var/lib/kafka/data`, backed by the `kafka_data`
named volume. This directory is present in the pinned image and writable by
its non-root `appuser`.
