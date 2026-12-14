# Stock market data platform

https://stock.chigart.workers.dev/

A local financial market data platform and trading simulator. The repository
provides a Docker Compose infrastructure foundation with Kafka, ClickHouse,
and PostgreSQL, plus a Python CLI for synthetic event production, Kafka
consumption, Alpaca market-data ingestion, and Spark streaming and batch
processing. Optional local Airflow orchestration runs the historical batch
pipeline. A local backend API and React frontend serve persisted historical
simulations. See the
[stream-processing guides](docs/stream-processing/architecture.md) for
pipeline behavior, event contracts, data quality, event time, and operations.

## Prerequisites

- Linux or another Docker-compatible local development environment.
- Docker Engine with the Docker Compose v2 plugin.
- GNU Make.
- Python 3.11 or newer and pip.
- Java 17, 21, or 25 when running the optional Spark setup.

The base Compose services have a combined configured memory ceiling of 3.5 GiB.

## Installation and environment setup

From the repository root, create a local environment file:

```bash
cp .env.example .env
```

Edit `.env` and replace all `replace_with_...` password placeholders with
unique local credentials. The file contains bootstrap credentials and
application credentials for ClickHouse and PostgreSQL. Keep `.env` private; it
is ignored by Git. See [the infrastructure guide](docs/infrastructure.md) for
the setting descriptions, service ports, and credential roles.

Validate the Compose configuration before starting services:

```bash
make validate
```

## Starting and checking infrastructure

The default local stack includes Kafka, ClickHouse, PostgreSQL, the simulation
API, Airflow, and the host Spark Standalone worker. Before the first start, create `.env` from
`.env.example`, configure the Airflow secrets, and run `make spark-setup` for
the host Spark environment. See the [infrastructure guide](docs/infrastructure.md)
for setup details.

Start the services and wait for their health checks:

```bash
make up
make status
```

Host connections use `localhost` by default. See
[the architecture overview](docs/architecture.md) and
[infrastructure guide](docs/infrastructure.md) for service roles and
endpoints.

## Local browser UIs

The following local interfaces are available when their services or processes
are running:

| Interface | URL | Availability |
|---|---|---|
| Airflow | [http://localhost:8080](http://localhost:8080) | After `make up`; use the Airflow credentials in `.env`. |
| Simulation API | [http://localhost:8000/docs](http://localhost:8000/docs) | After `make up`; local OpenAPI UI. `API_PORT` sets the host port. |
| Stock simulator | [http://localhost:5173](http://localhost:5173) | After `make frontend-dev`; local React development server. |
| Data-engineering dashboard | [http://localhost:5174](http://localhost:5174) | After `make dashboard-dev`; separate local React application. |
| Dashboard API | [http://localhost:8001/docs](http://localhost:8001/docs) | After `make up`; local-only operations and observability API. `DASHBOARD_API_PORT` sets the host port. |
| Spark application UI | [http://localhost:4040](http://localhost:4040) | While a Spark task is running locally or in Airflow. `SPARK_UI_PORT` sets the fixed port (default `4040`); the task fails to bind if that port is occupied. |
| Spark Standalone master | [http://localhost:8081](http://localhost:8081) | After `make up` or `make spark-standalone-start`. |
| Spark Standalone worker | [http://localhost:8082](http://localhost:8082) | While the local Spark Standalone worker is running. |
| Prometheus | [http://localhost:9090](http://localhost:9090) | After `make monitoring-up`; query metrics and inspect targets and alerts. |
| Grafana | [http://localhost:3000](http://localhost:3000) | After `make monitoring-up`; sign in with `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` from `.env`. |
| Pushgateway | [http://localhost:9091](http://localhost:9091) | After `make monitoring-up`; displays metrics pushed by completed batch stages. |
| ClickHouse Play | [http://localhost:8123/play](http://localhost:8123/play) | With ClickHouse running; use `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` from `.env`. |
| ClickHouse SQL Console | [http://localhost:8123/ui](http://localhost:8123/ui) | With ClickHouse running. |
| ClickHouse Dashboards | [http://localhost:8123/dashboard](http://localhost:8123/dashboard) | With ClickHouse running. |
| ClickStack | [http://localhost:8123/clickstack](http://localhost:8123/clickstack) | With ClickHouse running. |

ClickHouse's host port is configurable with `CLICKHOUSE_HTTP_PORT`; monitoring
ports are configurable in `.env`. Kafka and PostgreSQL do not have browser UIs
configured in this local stack. Their health and metrics are available through
Grafana when monitoring is running.

Host-run ingestion and Spark Streaming also expose plain-text metrics at
`http://localhost:9464/metrics` and `http://localhost:9465/metrics`
respectively, while those processes are running. These are scrape endpoints,
not browser dashboards.

## Logs

Show logs for all services or one service:

```bash
make logs
make logs-kafka
make logs-clickhouse
make logs-postgres
make logs-airflow
make logs-api
```

To follow logs continuously, use the scripts directly:

```bash
./scripts/logs.sh --follow
./scripts/logs.sh --follow kafka
```

## Python application

Create and activate a virtual environment, then install the application and
development dependencies:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e ".[dev]"
```

Install the API dependencies as well when running or testing the backend:

```bash
python -m pip install -e ".[api,dev]"
```

The API is started by the default Compose stack. Its architecture, endpoints,
authentication, database migrations, and local development workflow are
documented in the [simulation API guide](docs/api.md).

## Frontend development

The local frontend requires Node.js 20 or newer and npm. Install dependencies
and start the API and frontend:

```bash
make up
make frontend-install
make frontend-dev
```

Open [http://localhost:5173](http://localhost:5173). Vite proxies `/api` to
`http://localhost:8000` by default, so browser requests remain same-origin.
`make up` starts the API as well as the frontend's infrastructure dependencies.
Confirm it is ready at [http://localhost:8000/health/ready](http://localhost:8000/health/ready);
if it is not, inspect it with `make logs-api` before retrying registration.
Set `VITE_API_PROXY_TARGET` in `frontend/.env.local` when the API uses a
different local host or port. `VITE_API_BASE_URL` can override the browser API
base URL when a deployment provides its own same-origin or CORS-enabled API.
The bearer token is stored in `sessionStorage` and cleared on sign-out or when
the browser tab closes.

Run the frontend validation commands with `make frontend-build` and
`make frontend-test`. Install the Playwright browser once with
`cd frontend && npx playwright install chromium`, then run
`make frontend-test-e2e` for a deterministic browser workflow using API
fixtures. See the [API guide](docs/api.md#frontend-development) for details.

## Production deployment and updates

Milestone 13 production uses a private FastAPI/PostgreSQL/ClickHouse Docker
network, Caddy for the public API, and Cloudflare Workers for the simulator
frontend. The game engine continues to use immutable, version-pinned Gold
Parquet datasets; ClickHouse Marts serve read-only analytics. Production
user-owned setup is sequenced in the
[production setup runbook](docs/user-production-setup.md), with detailed
commands and checks in [Task 3](docs/task3.md), [Task 4](docs/task4.md), and
[Task 5](docs/task5.md).

- **Frontend:** validate with `make frontend-build` and `make frontend-test`,
  then deploy the selected Git branch through Cloudflare Workers Builds.
  Configure `VITE_API_BASE_URL` as the production API origin.
- **Backend:** build and transfer a new versioned API image following
  [Task 3](docs/task3.md); update `API_IMAGE` and recreate only the API
  service. Never deploy a floating `latest` tag.
- **Database/schema:** review and validate migrations before deployment.
  Apply PostgreSQL migrations through the Task 3 deployment process and
  ClickHouse schema migrations with the documented one-off utility. Back up
  before schema changes; do not delete production volumes or overwrite a
  pinned Gold release.
- **Historical data:** publish a new immutable Gold release and transfer the
  matching ClickHouse Core/Mart export using [Task 2](docs/task2.md). Keep
  existing releases available for sessions that pin their manifest.

The separate Data Engineering Dashboard is available at
`http://localhost:5174` after starting the stack with `make up`, installing
its packages with `make dashboard-install`, and running `make dashboard-dev`.
It shows open/closed market status but supports both live and Alpaca FAKEPACA
test-stream ingestion at any time. See the
[dashboard guide](docs/data-engineering-dashboard.md) for integrations,
allowlisted operations, and local-only configuration.

Alpaca credentials and feed settings are optional for unrelated commands.
Follow the [Alpaca ingestion workflow](#alpaca-ingestion-workflow) after
installing the package.

The application reads `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_CLIENT_ID` from the
environment, with `.env` values used when present and environment variables
taking precedence. To check the broker connection and display broker metadata,
start Kafka with `make up`, then run:

```bash
python -m stock_market_platform
```

### Historical dataset discovery and quality

Historical CSV discovery, validation, and a Raw → Bronze → Spark Silver →
ClickHouse Core → Marts → Gold pipeline are available for the local NASDAQ,
NYSE, and delisted historical datasets. Raw source files remain immutable under the
ignored `data/raw/` directory; generated Parquet layers use `DATA_LAKE_ROOT`
(default `data/`).
Review the source and license caveats before use. Start ClickHouse and
initialize its schema with `make up` and `make clickhouse-init`, then use:

```bash
python -m stock_market_platform historical discover
python -m stock_market_platform historical validate
python -m stock_market_platform historical report --output data/reports/quality.json
python -m stock_market_platform historical bronze --batch-size 5000
python -m stock_market_platform historical silver
python -m stock_market_platform historical warehouse
python -m stock_market_platform historical marts
python -m stock_market_platform historical gold --datasets game_daily_bars
python -m stock_market_platform historical status
```

The sample fraction uses deterministic row-level sampling; omit it only when
you intend to process the full selected dataset. Bronze and Silver manifests,
ClickHouse replay checkpoints, and versioned Gold manifests support safe
reruns. Run the complete Raw-to-Gold workflow with the
`historical_batch_pipeline` DAG in Airflow; its default sample fraction is
`0.05`. Gold exports include market performance, instrument performance,
daily trading volume, and game-ready daily bars. Individual CLI stages remain
available for debugging. See the
[historical dataset guide](docs/ingestion/historical-dataset.md) for layer
schemas, warehouse tables, metric rules, recovery behavior, and known data
limitations. The existing `historical ingest` command remains available for
the compatibility ClickHouse import described there.

### Historical trading simulator

The standalone `stock_market_platform.simulator` engine runs against a
validated Gold `game_daily_bars` export and does not require ClickHouse, the
backend, or the frontend after export. Inspect the selected dataset to list
source-qualified instrument keys, then run a simulation:

```bash
python -m stock_market_platform simulator inspect --gold-dir data/gold
python -m stock_market_platform simulator run \
  --gold-dir data/gold \
  --instrument-keys replace-with-instrument-key \
  --start-date 2010-01-01 --end-date 2020-12-31 \
  --starting-cash 100000 \
  --order replace-with-instrument-key,buy,market,10
```

The equivalent standalone entry point is
`python -m stock_market_platform.simulator`. When the Gold manifest contains
multiple game-bar exports, pass the desired Gold-relative Parquet path with
`--dataset-path`. The CLI prints JSON with session valuations, positions,
orders, executions, and performance metrics; simulation state is in-memory
and is not persisted.

Airflow is the standard local orchestrator for complete workflows. `make up`
starts it with the other services; `make airflow-up` is an alias. Trigger
`historical_batch_pipeline` for historical data or
`market_streaming_pipeline` for the continuous Alpaca-to-Spark workflow. Use
`make airflow-down` to stop Airflow and host Spark while leaving the base
services running, or `make down` to stop the full stack.

### Local Spark setup

Spark is an optional dependency and runs locally for streaming and batch work.
Spark 4.3 requires Java 17, 21, or 25; Java 11 is not supported. Install a
supported JDK before creating a Spark session.

On Ubuntu or Debian, run this from the repository root to install OpenJDK 17,
select it as the system Java, and create `.venv-spark` with Python 3.11 and
PySpark:

```bash
make spark-setup
```

This target uses `apt` and requires `sudo`. Verify the selected Java:

```bash
java --version
```

On other Linux distributions, install Java 17, 21, or 25 and Python 3.11 with
the system package manager, then create the dedicated host Spark environment:

```bash
python3.11 -m venv .venv-spark
.venv-spark/bin/python -m pip install -e ".[spark]"
```

Set Spark and streaming defaults in `.env` if needed. The streaming defaults use
`local[2]`, a 4 GiB driver heap, and four shuffle partitions to keep local
resource use bounded. Spark 4.3 supports Java 17, 21, or 25. The first Spark
session start downloads the pinned Spark 4.3 / Scala 2.13 Kafka connector from
Maven Central.

The host worker uses Python 3.11 to match the Airflow Spark driver; its
environment is separate from the application's `.venv`. `make up` starts a
host Spark Standalone master and worker with two cores and 2 GiB worker memory
for Airflow batch runs. The project source and data lake are shared with the
host worker. The streaming DAG runs Spark locally inside its Airflow task so
that its Kafka and ClickHouse clients use the Compose network.

Create a local Spark session to verify the setup:

```bash
python -c 'from stock_market_platform.spark.session import create_spark_session; spark = create_spark_session(); print(spark.version); spark.stop()'
```

See the [stream-processing operations guide](docs/stream-processing/operations.md)
for configuration, resource settings, checkpoint recovery, tests, and
troubleshooting.

The standard streaming workflow is managed by Airflow:

```bash
make up
```

Trigger `market_streaming_pipeline` in Airflow to initialize topics and start
Alpaca ingestion and Spark processing together. The run stays active while
both streaming tasks run; cancel the DAG run in Airflow to stop them gracefully.
The Spark task uses independent checkpoints below
`SPARK_CHECKPOINT_DIR/kafka` and `SPARK_CHECKPOINT_DIR/clickhouse`. Topic
initialization preserves existing topics and reports configuration mismatches.
Structured logs include throughput, invalid, duplicate, and late-record counts,
batch duration, processing latency, and startup/shutdown health reports. See
the [checkpoint operations guidance](docs/stream-processing/operations.md#checkpoints-and-recovery)
before resetting local streaming state.

For individual task debugging, the CLI remains available:
`python -m stock_market_platform stream start` starts the Spark component,
while `python -m stock_market_platform ingest alpaca` starts the Alpaca
component. Initialize the ClickHouse schema with `make clickhouse-init` before
the first streaming run. Component commands can be stopped with SIGINT/SIGTERM
or the existing `stream stop` command.

Check or gracefully stop the locally started streaming process with:

```bash
python -m stock_market_platform stream status
python -m stock_market_platform stream stop
```

Equivalent Make targets are `make stream-status` and `make stream-stop`.
Process status reports whether the CLI process is running; it is not a
replacement for Spark query or Kafka health monitoring.

ClickHouse retries transient connection and operational errors using bounded
exponential backoff (`CLICKHOUSE_MAX_RETRIES=3` and
`CLICKHOUSE_RETRY_BACKOFF_SECONDS=0.25` by default). Permanent data or schema
errors fail the affected Spark query rather than dropping the batch. ClickHouse
inserts are not atomic with Spark checkpoints, so delivery is at-least-once and
replay can leave duplicate rows in the append-only tables. The SQL examples
deduplicate by stable event or aggregation IDs for analytical results; they do
not remove the underlying replayed rows.

### Querying ClickHouse

With the services running (`make up`), use the ClickHouse browser interfaces
listed in [Local browser UIs](#local-browser-uis).

The SQL interfaces use ClickHouse credentials from your local `.env`
(`CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD`). If you changed
`CLICKHOUSE_HTTP_PORT`, use that port instead of `8123`.

Reusable queries for latest trades/quotes/bars, time-range trades, price and
volume statistics, one-minute VWAP, trade counts, highest-volume symbols, and
period price ranges are in [`docs/analytics/queries/`](docs/analytics/queries/).
Time-range examples use `start_time` and `end_time` query parameters as UTC
datetimes. The
[stream-processing operations guide](docs/stream-processing/operations.md#querying-persisted-data)
shows how to run an example with `ClickHouseClient`.

### Alpaca ingestion workflow

1. Copy `.env.example` to `.env` if you have not already, then set
   `ALPACA_API_KEY` and `ALPACA_SECRET_KEY` locally. Set `ALPACA_FEED=iex`,
   `ALPACA_SYMBOLS=AAPL,MSFT,NVDA`, and
   `ALPACA_CHANNELS=trades,quotes,bars` as needed. Do not commit `.env`.
   See the [Alpaca setup guide](docs/ingestion/alpaca.md) for account
   requirements and all settings.
2. Start the local broker and initialize its topics:

   ```bash
   make up
   make kafka-topics-init
   ```

3. Check connectivity with Alpaca's FAKEPACA test stream. The Make target
   publishes tagged raw test messages only; they are never normalized into
   canonical market topics:

   ```bash
   make ingest-alpaca-test
   ```

4. To connect to the configured live feed without Kafka publishing, run the
   dry-run target:

   ```bash
   make ingest-alpaca-dry-run
   ```

5. To run the complete live ingestion and processing workflow, trigger
   `market_streaming_pipeline` in Airflow. Its ingestion task publishes to
   Kafka while its Spark task processes and persists the stream. Cancel the DAG
   run to stop both tasks.
6. Inspect canonical events with `make kafka-consume`. To inspect a bounded
   sample of raw Alpaca records locally, use:

   ```bash
   docker compose --env-file .env -f infrastructure/docker-compose.yml \
     exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic market.raw.alpaca --from-beginning --max-messages 5 \
     --property print.key=true --property key.separator=:
   ```

   Raw records contain provider data; keep this output local and private.
7. Run tests. The ingestion integration target requires the local services
   and integration settings; normal unit tests do not require Alpaca
   credentials:

   ```bash
   make test-unit
   make test-ingestion
   make test-integration
   ```

The `make ingest-alpaca*` targets run until stopped with Ctrl-C. For custom
symbols/channels or a test-stream dry run, invoke
`python -m stock_market_platform ingest alpaca --help` and use the CLI options
directly. Optional external provider smoke tests are documented in the
[Alpaca setup guide](docs/ingestion/alpaca.md).
Inspect topics with `make kafka-topics-list` and
`make kafka-topics-describe`.

Consume validated market events with manual offset commits:

```bash
python -m stock_market_platform consume \
  --topics market.trades market.quotes market.bars \
  --group-id market-data-debug
```

Use `--max-messages N` for a bounded test run. The consumer disables automatic
commits and stores/commits offsets only after successful processing. Invalid
messages stop the process and are not committed. A new consumer group starts
at the earliest available offset; recovery in an existing group resumes from
its last committed offset. Reprocessing is expected with at-least-once
delivery.
The [Kafka offsets and delivery guide](docs/kafka/offsets-and-delivery.md)
covers offset inspection, recovery, independent replay, and a controlled
pre-commit duplicate-delivery demonstration.

Publish synthetic trade, quote, or bar events after initializing the topics:

```bash
make kafka-produce
```

The Make target publishes a small deterministic trade batch. To customize the
event type, count, rate, seed, or symbols, use the Python command directly.
`--rate` is the maximum event generation rate in events per second.
`--symbols` accepts a comma-separated list; symbols not in the built-in
synthetic instrument set use generic artificial price and quantity bounds.
The producer uses `acks=all`, idempotence, and retries. With the local
single-broker topic configuration, acknowledgements do not provide broker
redundancy. Message keys are uppercased symbols, so an instrument's events map
consistently to a partition; ordering is per partition, not global across
partitions.

Synthetic trade, quote, and bar events can be generated without Kafka. The
generator defaults to artificial AAPL, MSFT, and NVDA instruments; configure
instruments and a seed to reproduce event values and IDs:

```python
from datetime import datetime, timezone
from stock_market_platform.synthetic import SyntheticMarketDataGenerator

generator = SyntheticMarketDataGenerator(seed=42)
events = generator.generate_events(
    start_time=datetime.now(timezone.utc),
    count=9,
)
```

Generated values are artificial and must not be presented as real market data.
See [the market event contracts](docs/kafka/event-contracts.md) for the event
schemas.
For runnable partition, consumer-group, and rebalance experiments, see
[the Kafka partitioning guide](docs/kafka/partitioning-and-consumer-groups.md).

## Integration tests

Copy `.env.example` to `.env`, configure local service and Airflow credentials,
run `make spark-setup`, then start the default stack and run the test suites:

```bash
cp .env.example .env
make spark-setup
make up
make test-unit
make test-integration
make test-clickhouse-integration
make lint
```
Their connection settings come from `.env` and can be overridden by
environment variables. The tests create isolated Kafka topics and temporary
database tables, then clean up their test data. See
[the integration test setup](docs/infrastructure.md#integration-tests) for
details.

## Spark streaming tests

Install the optional Spark dependency and use Java 17, 21, or 25 before
running the local Spark tests. The default stack also requires the host Spark
environment from `make spark-setup`:

```bash
python -m pip install -e ".[spark]"
make spark-setup
make test-spark
```

The end-to-end test uses the local Kafka service, creates temporary topics,
and does not require Alpaca credentials:

```bash
make up
make test-spark-integration
```

`make test-integration` also includes the Kafka + Spark test.

For the full set of Kafka topic, producer, consumer-group, and offset commands,
see the [local Kafka workflow](docs/kafka/local-workflow.md). The Kafka
architecture is described in [its architecture guide](docs/kafka/architecture.md).

## Stopping infrastructure

Stop containers without deleting persistent data:

```bash
make down
```

The Kafka, ClickHouse, and PostgreSQL named volumes are preserved. Run
`make up` again to restart the stack.

## Resetting infrastructure

Reset is destructive: it removes the named data volumes, including persisted
Kafka topics and ClickHouse/PostgreSQL records. It is never part of normal
startup or shutdown. To reset, run:

```bash
make reset
```

Read the warning and type `DELETE ALL DATA` when prompted. Without that exact
interactive confirmation, the reset is cancelled and data is left untouched.

## Troubleshooting

- **Missing `.env` or required settings:** copy `.env.example` to `.env`,
  replace the password placeholders, and run `make validate`.
- **Docker daemon unavailable:** start Docker Engine and verify
  `docker info` succeeds, then retry `make up`.
- **Port already in use:** stop the process using the conflicting port, or
  change the corresponding host port in `.env`. Keep
  `KAFKA_BOOTSTRAP_SERVERS` aligned with `KAFKA_HOST_PORT`.
- **A service does not become healthy:** inspect `make status` and the
  service-specific logs (for example `make logs-postgres`) before retrying.
- **Spark cannot start:** verify `java --version` is Java 17, 21, or 25, and
  that `SPARK_DRIVER_MEMORY` is appropriate for available host memory.
- **Spark cannot reach Kafka:** verify Kafka is healthy and
  `KAFKA_BOOTSTRAP_SERVERS` uses the host listener; inspect the streaming
  process logs for query-specific errors.
- **ClickHouse schema or stream sink fails:** verify ClickHouse health and
  application credentials with `make status`, initialize the schema with
  `make clickhouse-init`, and inspect the stream logs for the table or query
  error. After correcting the cause, restart with the existing ClickHouse
  checkpoints; retries are bounded, and replay can create duplicate rows.
- **Authentication fails after changing credentials:** initialization scripts
  run automatically only when a service initializes an empty data volume.
  Follow the safe reinitialization instructions in the
  [infrastructure guide](docs/infrastructure.md#clickhouse) or its
  [PostgreSQL section](docs/infrastructure.md#postgresql). A full `make reset`
  also reinitializes all services, but permanently deletes their persisted
  data.