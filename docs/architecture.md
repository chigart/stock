# Architecture overview

## Current system

The repository currently provides a local Docker Compose foundation for three
data services:

```text
Host tools and integration tests
       |             |              |
       v             v              v
 Kafka broker   ClickHouse      PostgreSQL
       \             |              /
        +---- Compose bridge network-+
```

- **Kafka** is the event-streaming broker. It is configured in single-node
  KRaft mode and persists broker data in a named volume.
- **ClickHouse** stores processed market events and one-minute trade
  aggregations for local analytical queries. Its application account is
  restricted to the configured database.
- **PostgreSQL** is the transactional relational database for future
  application and simulator state. Its application role is a non-superuser
  limited to the configured database and its `public` schema.

These services are currently operated and tested directly. The Python package
provides a deterministic, seeded synthetic event generator, versioned Pydantic
contracts and shared JSON serialization for trade, quote, and bar events,
environment-configured Kafka connectivity and topic management, and a
reliable Kafka producer with delivery reporting and a manually committing
Kafka consumer. Its Alpaca adapter uses one authenticated `StockDataStream`,
validates trade, quote, minute-bar, updated-bar, correction, and cancellation
messages, and passes validated raw envelopes to an injected ingestion
callback. Raw Alpaca envelopes have a separate JSON codec that retains the
original provider payload. Canonical schema version 2 represents Alpaca trade,
quote, and minute-bar fields alongside synthetic events. Provider messages are
published raw-first through a provider-agnostic asynchronous ingestion
pipeline. Supported trades, quotes, and minute bars are normalized and sent to
the canonical topics only after raw delivery is confirmed. Updated bars, trade
corrections, cancellations, and unknown market-data messages remain raw-only.
The raw and canonical writes are separate Kafka records, not an atomic
transaction; a failure between them can leave an unmatched raw record.
Alpaca test-stream records include `stream_mode=test` and remain raw-only,
preventing FAKEPACA values from entering canonical market topics.
Producer delivery and consumer processing logs expose topic, partition, key,
and offset; the consumer also logs group assignment changes for local
partitioning demonstrations. The consumer supports a controlled pre-commit
failure for demonstrating at-least-once redelivery. Synthetic events are
artificial test/development data, not real market prices. Application-level
ingestion lifecycle coordinates the Alpaca stream, bounded raw-first Kafka
publishing, signal-driven shutdown, producer flushing, periodic statistics,
and connection-gap reporting. It relies on the pinned Alpaca SDK's single
reconnect loop, which re-authenticates and resends registered subscriptions.
Reconnection does not recover events missed while disconnected. The CLI
supports Alpaca symbols, channel selection, provider-only dry runs, and the
documented FAKEPACA test stream. Local Spark configuration is available, and
Kafka streaming source and sink helpers, per-event Spark validation and
dead-letter routing, watermark-bounded trade deduplication, one-minute trade
aggregation, and the signal-aware streaming application are implemented. The
application runs independent named queries with separate checkpoints for
processed trades, quotes, bars, trade aggregates, and each input's dead letters.
Structured per-batch metrics and startup/shutdown health reports cover query
status, data quality, Kafka reachability, and processing failures. A failed
query is reported without stopping unrelated queries. Airflow is included in
the default local development stack and orchestrates the complete historical
batch and continuous streaming workflows. Its DAGs invoke the existing
ingestion and processing components; standalone CLI stages remain available
for debugging. The local FastAPI backend serves persisted historical
simulations through a React + TypeScript frontend. A paginated read-only
market-history endpoint returns bars only through the persisted simulation
clock, using the session's pinned Gold manifest. See the [API guide](api.md)
for its architecture and operations. Gold exports include a checksummed
precompiled game catalog, and lobby collections read persisted summaries
instead of replaying every saved simulation. Separate authenticated API analytics
routes query ClickHouse Marts using a read-only account; ClickHouse outages do
not block Gold-backed game history or PostgreSQL-backed simulation state.

The separate local Data Engineering Dashboard has its own React + TypeScript
frontend and lightweight FastAPI service. It reads metrics, Airflow execution
state, bounded raw Alpaca test events, and processed ClickHouse events; its
ClickHouse account is read-only. Dashboard operations are allowlisted Airflow
DAG triggers/cancellation, and its API/UI ports bind to localhost. Live and
FAKEPACA test ingestion are both available regardless of market hours; the UI
shows Alpaca's reported market-open status and labels test events as simulated
and raw-only.

The current streaming path is:

```text
Airflow DAG: market_streaming_pipeline
  ├── long-running Alpaca ingestion task
  └── long-running Spark processing task

Alpaca events → Python ingestion ───────────────┐
Synthetic events → CLI producer ────────────────┴→ Kafka canonical topics
                                                       │
                                                       ▼
                                        Spark Structured Streaming
                                         ├── validation, deduplication, event time
                                         ├── Kafka processed-event topics
                                         ├── Kafka dead-letter topic
                                         └── Kafka one-minute trade analytics
                                                       │
                              ┌────────────────────────┴───────────────┐
                              ▼                                        ▼
                 market.processed.trades / quotes / bars   market.analytics.trade_1m
                              │                                        │
                              └───────────────┬────────────────────────┘
                                              ▼
                                       ClickHouse tables
                                              │
                                              ▼
                                 Duplicate-aware analytical SQL
                                  docs/analytics/queries/*.sql
```

Trade analytics are computed from the validated, deduplicated canonical trade
stream, independently of the processed-event output topic. ClickHouse
has an idempotently initialized, versioned schema for processed trades,
quotes, bars, and one-minute trade aggregates. Independent Spark streaming
queries consume the existing processed Kafka topics and persist those four
datasets to ClickHouse in bounded batches. Spark runs locally; ClickHouse
remains containerized. Each ClickHouse query has its own persistent checkpoint.

See the [ingestion architecture](ingestion/architecture.md) for provider
responsibilities and topic flow, and [market-data limitations](ingestion/data-limitations.md)
for feed coverage, delivery gaps, and data-use constraints. See the
[stream-processing architecture](stream-processing/architecture.md),
[schemas](stream-processing/schemas.md), [data-quality rules](stream-processing/data-quality.md),
[event-time behavior](stream-processing/event-time.md), and
[operations guide](stream-processing/operations.md) for Spark behavior and
operating procedures.

The market topics (`market.trades`, `market.quotes`, and `market.bars`) are
created with three partitions, replication factor one, delete cleanup, and
seven-day retention. This is an initial local development configuration, not
production capacity planning. Re-running topic initialization preserves
existing topics and reports configuration mismatches; it never deletes data
or changes existing partition counts.

The Kafka consumer uses manual offset storage and synchronous commits. An
invalid record or failed processing stops consumption instead of advancing the
offset, preserving at-least-once recovery for that record. A commit failure is
logged and the process stops; it does not claim exactly-once delivery.
Consumers that use a new group ID start at the earliest available offset,
while existing groups resume from their committed offsets.

Historical daily data has an independent local medallion path. Immutable Raw
CSV inputs are streamed into Bronze Parquet with source records and lineage,
normalized and quality-checked with Spark into Silver Parquet, loaded into
ClickHouse dimensional Core tables, materialized into ClickHouse Marts, and
exported as versioned Gold Parquet products. The `historical_batch_pipeline`
Airflow DAG orchestrates this complete flow; individual CLI steps and the
compatibility ClickHouse importer remain available for debugging and legacy
use.

The standalone `stock_market_platform.simulator` package consumes verified
Gold `game_daily_bars` Parquet exports. It replays observed sessions without
future-bar access and maintains in-memory order and portfolio state. The local
FastAPI backend reuses this engine, stores operational accounts and simulation
commands/results in PostgreSQL, and reconstructs sessions through deterministic
command replay. It pins the Gold manifest version for recovery; ClickHouse
remains dedicated to analytical market data served by separate read-only API
endpoints. Neither the engine nor simulation history queries read ClickHouse.
Pending buy orders reserve estimated cash from the latest observed close for
market orders or the limit price for limit orders; actual opening fills are
still checked against available cash.
The React frontend uses the versioned API and does not calculate authoritative
financial values.

The simulator frontend provides a one-request quick start with a default
portfolio, up to 100 tickers ranked by observed share volume in the selected
historical era, and an immediately running game. It keeps core play controls
and price context together, while advanced logs remain secondary. The game
chart shows daily OHLC candlesticks for the latest 30 calendar days of
observed bars. Gold
inspection and market-data objects use a bounded process-local cache keyed by
file identity. Market-data scans prune Parquet row groups with key/date
statistics, read remaining rows in bounded batches, and aggregate exact volume
rankings with Arrow rather than materializing each row in Python. Checksum
verification is cached by file identity so unchanged data is not re-hashed on
every quick start; replacements invalidate the cache. The loader keeps a
single per-session bar index and only the latest selection in its cache.
Cache misses are serialized per API process, and pinned manifest checks plus
full checksum/schema/row validation remain in force.

## Historical batch data flow

The local streaming path and its event contracts are implemented. The
ClickHouse streaming `MergeTree` tables are append-only; query examples
deduplicate replayed inserts by stable event or aggregation IDs. Historical
processing is a separate local file-based and ClickHouse workflow:

```text
data/raw (immutable)
  → data/bronze (source records + manifest)
  → Spark Batch → data/silver (canonical OHLCV + quality/lineage)
  → ClickHouse Core dimensions/fact
  → ClickHouse Marts
  → data/gold (versioned analytical and game-ready Parquet + checksums)
```

The lake root defaults to `data/` and is configurable with `DATA_LAKE_ROOT` or
`--lake-root`. Bronze retains each original CSV value as text; Spark performs
quality checks using numeric expressions and Silver preserves the source
numeric text to avoid precision loss. ClickHouse Core stores prices and
adjusted close as `Decimal(76,38)` and volume as `Decimal(38,0)`. Layer
transitions use bounded batches; manifests and ClickHouse-backed replay
checkpoints make reruns traceable and logically idempotent. The loader writes
directly into Core, without maintaining a second staging-bar copy. Historical
warehouse and daily mart tables use annual partitions to bound local insert
part counts. Gold exports daily market performance, instrument performance,
daily trading volume, and game-ready daily bars with deterministic Parquet
schemas, filters, manifest metadata, and SHA-256 checksums.

The default Airflow 3 Compose services use `LocalExecutor`, a dedicated
PostgreSQL metadata database, and separate API server, scheduler, DAG
processor, and triggerer services. Its manual DAG runs Raw-to-Bronze, submits
the Silver job to the host Spark Standalone worker, then loads Core, refreshes
Marts, and exports Gold. The continuous streaming DAG initializes Kafka
topics, then runs the existing Alpaca ingestion and Spark processing
components in parallel. Historical processing defaults to a deterministic 5%
sample and supports date, category, symbol, file, and Gold-product parameters.
Raw files remain available for replay and date-range backfills. Airflow and
its dependencies are excluded from the application runtime.
PostgreSQL and ClickHouse have separate responsibilities: PostgreSQL is
reserved for transactional application state, while ClickHouse is intended
for analytical workloads. They are not interchangeable stores for the same
workload.

The production VPS has a separate, private Prometheus/Grafana monitoring
stack. It scrapes FastAPI, Caddy, PostgreSQL, ClickHouse, host, and container
metrics, and sends configured alerts through Alertmanager. Production backups
are manually invoked: PostgreSQL dumps, ClickHouse Core/Marts exports, and
versioned Gold Parquet releases are checksum-verified and transferred to the
operator's local PC over SSH. No backup schedule or automatic off-site transfer
is configured.

Grafana joins a dedicated bridge network so Docker can bind its UI to VPS
loopback for SSH-only access. Prometheus and other monitoring services remain
on the internal monitoring network, and Grafana has no public host port.

## Local deployment

Docker Compose runs the services on a project bridge network and stores their
persistent data in named Docker volumes. Ports are published to the local
machine for development and integration testing. Credentials are supplied by
the untracked `.env` file, created from `.env.example`. The stack requires no
cloud services or paid hosting.

See the [infrastructure guide](infrastructure.md) for service versions,
configuration, resource limits, and operating procedures.

Local observability is an opt-in Compose profile. Prometheus scrapes host,
container, infrastructure, Airflow, ingestion, and Spark metrics; Grafana
provisions dashboards and Prometheus evaluates local alert rules. Short-lived
historical pipeline stages publish bounded final metrics through a persistent
Pushgateway. Monitoring has no dependency from the data services and does not
make their execution depend on metric delivery. See the [monitoring guide](infrastructure.md#local-monitoring-and-observability)
for exporters, dashboards, labels, alert thresholds, and troubleshooting.