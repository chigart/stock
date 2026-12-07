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
query is reported without stopping unrelated queries. A backend API, a
frontend, and Airflow orchestration are not implemented.

The current streaming path is:

```text
Alpaca / synthetic events
          │
          ▼
 Python ingestion
          │
          ▼
Kafka canonical market topics
          │
          ▼
Spark Structured Streaming
 ├── validation, deduplication, event time
 ├── Kafka processed-event topics
 ├── Kafka dead-letter topic
 └── Kafka one-minute trade analytics
          │
          ├── market.processed.trades / quotes / bars
          └── market.analytics.trade_1m
                    │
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
normalized and quality-checked into Silver Parquet, loaded into ClickHouse
dimensional Core tables, then materialized into ClickHouse Marts. The original
bounded ClickHouse import remains available for compatibility and is separate
from the medallion warehouse.

## Planned data flow

The intended pipeline is to ingest market events, preserve and publish them
through Kafka, process streaming or historical batches, and persist derived
analytical datasets for querying. The local streaming architecture and its
event contracts are documented, and Kafka source/sink, data-quality routing,
one-minute trade aggregation, and ClickHouse persistence are implemented. The
ClickHouse streaming `MergeTree` tables are append-only; query examples
deduplicate replayed inserts by stable event or aggregation IDs. Historical
processing is a separate local file-based and ClickHouse workflow:

```text
data/raw (immutable)
  → data/bronze (source records + manifest)
  → data/silver (canonical OHLCV + quality/lineage)
  → ClickHouse Core dimensions/fact
  → ClickHouse Marts
```

The lake root defaults to `data/` and is configurable with `DATA_LAKE_ROOT` or
`--lake-root`. Layer transitions use bounded batches; manifests and
ClickHouse-backed replay checkpoints make reruns traceable and logically
idempotent. The loader writes directly into Core, without maintaining a second
staging-bar copy. Legacy staging tables created by prior migrations remain
inactive because the restricted application account cannot drop tables; an
administrator can remove them separately. A lake Gold product is optional and
should be added only for a concrete reusable Parquet consumer. Historical
processing is not orchestrated, and Raw files are retained for replay and
backfills. Historical warehouse and daily mart tables use annual partitions
to bound local insert part counts.

PostgreSQL and ClickHouse have separate responsibilities: PostgreSQL is
reserved for transactional application state, while ClickHouse is intended
for analytical workloads. They are not interchangeable stores for the same
workload.

## Local deployment

Docker Compose runs the services on a project bridge network and stores their
persistent data in named Docker volumes. Ports are published to the local
machine for development and integration testing. Credentials are supplied by
the untracked `.env` file, created from `.env.example`. The stack requires no
cloud services or paid hosting.

See the [infrastructure guide](infrastructure.md) for service versions,
configuration, resource limits, and operating procedures.