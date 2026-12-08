# Stream-processing operations

## Prerequisites and setup

The application runs Spark locally; it does not require a separate cluster.
Install Docker Compose v2, Python 3.11 or newer, and Java 17, 21, or 25. Install
the application and its optional Spark dependency in the active environment:

```bash
python -m pip install -e ".[spark]"
cp .env.example .env
```

Set local credentials in `.env` for Compose services as described in the
[infrastructure guide](../infrastructure.md). Do not commit `.env`. Java must
be available on `PATH`; the first Spark session downloads the pinned Kafka
connector from Maven Central.

## Configuration and running

Spark reads `.env` from the repository root, with process environment
variables taking precedence. The defaults are local mode `local[2]`, a 4 GiB
driver heap, four shuffle partitions, a two-minute watermark, fixed one-minute
trade windows, and a ten-second trigger. On a 16 GB development machine these
settings avoid a cluster and keep Spark parallelism bounded; adjust
`SPARK_DRIVER_MEMORY`, `SPARK_MASTER`, and `SPARK_SHUFFLE_PARTITIONS` if the
host has less available memory or other workloads are running.

Relevant settings:

| Setting | Default | Purpose |
|---|---|---|
| `SPARK_MASTER` | `local[2]` | Local Spark execution mode |
| `SPARK_APP_NAME` | `market-stream-processing` | Spark application name |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka host endpoint |
| `SPARK_CHECKPOINT_DIR` | `./data/checkpoints` | Persistent query checkpoint root |
| `SPARK_DRIVER_MEMORY` | `4g` | Spark driver heap |
| `SPARK_SHUFFLE_PARTITIONS` | `4` | SQL shuffle parallelism |
| `SPARK_LOG_LEVEL` | `WARN` | Spark log level |
| `SPARK_KAFKA_STARTING_OFFSETS` | `earliest` | New-query initial Kafka offsets |
| `STREAMING_WATERMARK_DELAY` | `2 minutes` | Event-time state horizon |
| `STREAMING_TRIGGER_INTERVAL` | `10 seconds` | Processing trigger interval |
| `CLICKHOUSE_INSERT_BATCH_SIZE` | `1000` | Maximum rows sent in one ClickHouse insert |
| `CLICKHOUSE_MAX_RETRIES` | `3` | Retries after the first transient ClickHouse operation failure (maximum `10`) |
| `CLICKHOUSE_RETRY_BACKOFF_SECONDS` | `0.25` | Initial exponential retry delay, in seconds; delay is capped at 60 seconds |

Set `CLICKHOUSE_HOST`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_DATABASE`,
`CLICKHOUSE_APP_USER`, and `CLICKHOUSE_APP_PASSWORD` in `.env`; ClickHouse
continues to run in Compose while Spark connects from the host. Initialize the
versioned, additive schema before starting the streaming application:

```bash
make clickhouse-init
```

The standard end-to-end workflow runs through the Airflow
`market_streaming_pipeline` DAG. Start the default stack and initialize the
ClickHouse schema once:

```bash
make up
make clickhouse-init
```

Trigger the DAG in the Airflow UI. It initializes Kafka topics and starts the
existing Alpaca ingestion and Spark processing components in parallel. The DAG
remains active while they run; cancel its run in Airflow to stop both
components gracefully.

For task-level debugging, start the Spark component directly with
`make stream-start` (it initializes Kafka topics first). Use Ctrl-C or SIGTERM
for graceful shutdown, or check/stop the locally started process with
`make stream-status` and `make stream-stop`. Process status is not a Spark
query health check; inspect structured application logs for query failures,
batch metrics, watermarks, and startup/shutdown health reports.

## Checkpoints and recovery

Kafka queries store offsets and state under
`SPARK_CHECKPOINT_DIR/kafka/<query-name>`. ClickHouse sink queries use the
separate root `SPARK_CHECKPOINT_DIR/clickhouse/<query-name>`. Their names are
`clickhouse-trades`, `clickhouse-quotes`, `clickhouse-bars`, and
`clickhouse-trade-aggregates-1m`; the Kafka query names are
`processed-trades`, `processed-quotes`, `processed-bars`,
`trade-1m-aggregation`, and `dead-letter-trades`, `dead-letter-quotes`, and
`dead-letter-bars`. Keep this local directory across restarts and use the same
checkpoint location and query names to resume. When a checkpoint exists,
Spark resumes its recorded offsets; `SPARK_KAFKA_STARTING_OFFSETS` applies only
to a new query without a checkpoint.

Never delete checkpoints as part of routine startup or shutdown. Only after
stopping the application, an intentional development reset of the default
checkpoint root is:

```bash
rm -r -- ./data/checkpoints/kafka
```

For a customized checkpoint root, resolve and verify its `kafka` subdirectory
before removing it. Deletion forgets source offsets and stateful deduplication
and aggregation state. A subsequent start can replay retained Kafka records,
emit duplicate output, or miss records that Kafka has already expired. It
does not delete Kafka topic data. Spark/Kafka delivery is at-least-once, not
exactly-once. ClickHouse transient connection and operational errors receive
up to the configured number of retries with exponential backoff; data/schema
errors fail immediately. After retries are exhausted, the sink error propagates
and fails its query. Restart after resolving the problem with the same
checkpoint so Spark can replay the incomplete batch. ClickHouse inserts are
not atomic with Spark checkpoint commits, so replay can leave duplicate rows.
The append-only tables retain those rows; analytical query examples deduplicate
by stable event or aggregation IDs. See
[architecture](architecture.md#delivery-and-limitations).

## Querying persisted data

The reusable SQL examples are in
[`docs/analytics/queries/`](../analytics/queries/). The time-range examples
accept ClickHouse query parameters named `start_time` and `end_time`, both
timezone-aware UTC datetimes. They use unqualified table names, so the
configured `CLICKHOUSE_DATABASE` is selected by the client. For example:

```python
from datetime import datetime, timezone
from pathlib import Path

from stock_market_platform.clickhouse.client import ClickHouseClient
from stock_market_platform.config import load_clickhouse_settings

client = ClickHouseClient(load_clickhouse_settings())
try:
    query = Path(
        "docs/analytics/queries/trades_in_time_range.sql"
    ).read_text(encoding="utf-8")
    rows = client.query(
        query,
        parameters={
            "start_time": datetime(2026, 1, 2, tzinfo=timezone.utc),
            "end_time": datetime(2026, 1, 3, tzinfo=timezone.utc),
        },
    ).result_set
finally:
    client.close()
```

The examples collapse exact replays by stable IDs before aggregating. The
underlying tables remain append-only, so direct raw-row counts include replayed
inserts.

## Testing

Run Spark unit tests without requiring Kafka, and the Kafka + Spark end-to-end
test against local infrastructure:

```bash
make test-spark
make up
make test-spark-integration
make test-clickhouse-integration
```

The integration test publishes deterministic synthetic trades, checks
processed events, DLQ routing and aggregate calculations, then restarts a
query with its checkpoint and verifies processing resumes. The ClickHouse
integration tests verify schema initialization, stored types, analytical
queries, and duplicate-aware results. The Spark-to-ClickHouse integration test
in `make test-spark-integration` writes all four datasets, restarts a sink from
its checkpoint, and verifies duplicate rows are retained while unique event
IDs are counted once. Unit tests cover ClickHouse event mapping,
precision-preserving conversions, empty batches, bounded inserts, retries, and
permanent failure propagation. The full project suite is `python -m pytest`; it excludes
opt-in external-provider tests by default. `make test-integration` runs tests
that require the configured local services. No Alpaca credentials are needed
for Spark tests.

## Prometheus metrics

When `make monitoring-up` is running, the streaming application exposes its
Prometheus registry on `PROMETHEUS_SPARK_METRICS_PORT` (default `9465`). It
reports bounded per-query input/processed records, invalid/duplicate/late
records, batch duration, processing latency, last progress, and query status
or failures. Kafka exporter metrics provide broker/topic availability and
consumer-group lag; Spark's Structured Streaming source offsets remain in the
durable Spark checkpoints and are not represented as a Kafka consumer group.

The Spark Streaming dashboard and Prometheus rules are provisioned from the
monitoring configuration. If the endpoint is unreachable, first check the
Prometheus target at `host.docker.internal:9465`, then check application
startup logs and the `PROMETHEUS_SPARK_METRICS_PORT` value. A metrics endpoint
bind conflict is logged and does not prevent the Spark application from
starting. See the [monitoring guide](../infrastructure.md#local-monitoring-and-observability)
for the complete setup and alert thresholds.

## Troubleshooting

- **Spark cannot find Java:** install a supported Java 17, 21, or 25 runtime and
  verify `java --version` and `JAVA_HOME`.
- **Kafka connection fails:** verify `make status`, broker health, and that
  `KAFKA_BOOTSTRAP_SERVERS` points to the host listener.
- **Kafka connector download fails:** check Maven Central network access; the
  connector is resolved when Spark creates its session.
- **A query fails:** inspect its structured error and Kafka logs. Other query
  failures are reported independently. Correct the cause and restart with the
  same checkpoint to resume.
- **Output appears delayed:** trade aggregates are emitted only after the
  event-time watermark finalizes the window. Inspect watermark progress and
  the configured delay.
- **Checkpoint cannot be reused:** do not delete it automatically. Stop the
  application and investigate changed query definitions, permissions, or
  checkpoint contents before deciding whether an intentional reset is needed.
