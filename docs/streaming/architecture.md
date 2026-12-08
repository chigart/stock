# Streaming architecture

## Scope and topic flow

The local Spark Structured Streaming pipeline consumes canonical schema-v2
events from the existing market topics. It validates and processes each event
type independently, then publishes processed events and trade-window
aggregates to Kafka.

```text
market.trades ─┐
market.quotes ─┼─> Spark Structured Streaming ─┬─> market.processed.trades
market.bars ───┘                               ├─> market.processed.quotes
                                               ├─> market.processed.bars
                                               ├─> market.analytics.trade_1m
                                               └─> market.dlq
```

| Topic | Purpose |
|---|---|
| `market.trades` | Canonical trade input; schema v2 |
| `market.quotes` | Canonical quote input; schema v2 |
| `market.bars` | Canonical bar input; schema v2 |
| `market.processed.trades` | Valid, deduplicated trade events |
| `market.processed.quotes` | Valid, deduplicated quote events |
| `market.processed.bars` | Valid, deduplicated bar events |
| `market.analytics.trade_1m` | Finalized one-minute, per-symbol trade aggregates |
| `market.dlq` | Malformed or schema-validity failures with source record details |

The five output topics are initialized by the
`python -m stock_market_platform topics init` command with three partitions,
replication factor one, delete cleanup, and seven-day retention.
Initialization is idempotent: existing topics are verified and configuration
mismatches are reported, not changed.

The existing producer keys market events by normalized symbol. The streaming
pipeline preserves that key for processed and aggregate records, keeping a
symbol's Kafka records partitioned consistently within each topic. Kafka
ordering is per partition, not global.

## Processing stages

1. Read Kafka key, value, topic, partition, offset, and Kafka record timestamp.
2. Parse the value with the explicit schema for that input topic; do not infer
   schemas from records.
3. Validate the canonical event type, schema version, required fields,
   timezone-aware timestamps, finite numeric values, and event-specific
   sign/range rules. No arbitrary upper price or size bounds are imposed;
   crossed quotes are rejected under the schema-v2 contract.
4. Route parse and validation failures to `market.dlq`, retaining the original
   value and Kafka source coordinates.
5. Deduplicate valid events using the event-type-specific keys below.
6. Apply event-time watermarks to bounded streaming state.
7. Publish the unchanged canonical event to its processed topic. Derive
   one-minute trade aggregates from valid, deduplicated trades only.

Processed event values retain the canonical schema-v2 JSON representation.
Processing time and source Kafka coordinates belong in Kafka headers, not
extra JSON properties, so existing canonical event deserializers remain
compatible. Output payload and header definitions are in
[streaming event contracts](event-contracts.md).

## Event time, windows, and late data

Canonical `event_time` is timezone-aware and normalized to UTC. It represents
the provider event time for trades and quotes. For bars it is the end of the
bar interval, equal to `window_end`; it is not the bar's start time. This is
**event time**, the time the market event occurred.

`received_at`, when present, is **ingestion time**: when the application
received the provider message. The Kafka record timestamp is broker/client
metadata and is not substituted for either timestamp. **Processing time** is
when Spark handles a record in a micro-batch; output `processed_at` metadata
uses this time. These timestamps are not interchangeable.

Spark parses event timestamps as UTC and uses `event_time` for watermarking,
deduplication state, and aggregation. Trade aggregates use tumbling one-minute
windows, grouped by symbol. The configured defaults are a two-minute
watermark delay, a one-minute window, and a ten-second processing trigger.
Window boundaries are UTC epoch-aligned; the aggregate's `window_start` is
inclusive and `window_end` is exclusive.

Events arriving out of order within the watermark delay can contribute to
stateful processing. Spark advances the watermark from observed event-time
progress; it is not a wall-clock deadline or a guarantee that every event
within exactly the configured delay will be processed. Once the watermark has
advanced past an event's time, Spark may drop it and expire associated
deduplication or aggregation state. Dropped records are not sent to the
malformed-data DLQ and are not retroactively added to finalized aggregates.

The Spark session registers a query-progress listener that logs input and
processed rates, trigger duration, execution (`addBatch`) latency, watermark,
and rows dropped behind the watermark. Per-query `observe` metrics report
invalid DLQ records and valid/processed records; for processed-event queries,
duplicates are calculated as valid minus emitted minus late records. These are
per-batch counts; retries can report a batch again. Spark does not expose a
deduplication counter directly, so the duplicate count is derived from these
observations and is scoped to the current batch. The source topics retain
records for seven days, allowing an operator to replay data for recovery or
backfill; replaying does not itself correct an already published result. Spark
does not guarantee processing of arbitrarily late events.

The one-minute aggregation consumes valid, deduplicated trades, uses a UTC
event-time tumbling window and watermark, and publishes finalized windows in
append mode. Prices and quantities use decimal precision 18 and scale 10
during calculation; VWAP and average price are rounded half-up to scale 10.
Aggregate records are keyed by normalized symbol and use the schema in the
[streaming event contracts](event-contracts.md). The trade deduplicator retains
its parsed watermark column for this downstream stateful aggregation; this
avoids redefining the watermark within the same query.

## Deduplication

Deduplication is scoped to the source/provider as well as the event identity
to avoid collisions between feeds:

- **Trades:** `source + provider_feed + symbol + trade_id`. For events without
  a provider feed, the absent feed is treated consistently as null. The
  canonical `trade_id` carries the provider trade identifier.
- **Quotes:** a deterministic fingerprint of `source`, `provider_feed`,
  `symbol`, `event_time`, bid/ask prices and sizes, bid/ask exchanges,
  conditions, and tape. Identical quote snapshots collapse; snapshots that
  differ in any of these fields remain distinct. Conditions are compared in
  their serialized array order.
- **Bars:** `source + provider_feed + symbol + interval + window_start`.

For bars, the first valid event observed for a bar identity wins within the
watermark horizon. A later event for the same interval is discarded rather
than emitted as a separate bar; canonical events do not carry a revision
marker, so this pipeline does not reconcile bar revisions. Alpaca updated-bar
messages remain raw-only at ingestion and can be replayed for a separate
revision-aware process.

The keys are retained only within the configured watermark/state horizon.
Duplicates arriving after state expires may be emitted again. Events arriving
later than the watermark may be dropped by Spark. This is bounded streaming
deduplication, not permanent global uniqueness.

## Checkpointing, recovery, and delivery

Each streaming query has a stable, query-specific checkpoint directory under
`SPARK_CHECKPOINT_DIR/kafka/<query-name>`. Checkpoints store source progress and
stateful operator state. Restart a query with its original checkpoint to
resume; for a new query without a checkpoint,
`SPARK_KAFKA_STARTING_OFFSETS` applies (default `earliest`; `latest` and
explicit topic/partition offset JSON are also supported). When a checkpoint
exists, Spark resumes from its recorded offsets rather than reapplying
`startingOffsets`. Do not share a checkpoint between different queries or
remove it as a routine restart step.

Kafka input is replayable from committed/checkpointed offsets. A failed
checkpointed query resumes from its last committed micro-batch and rebuilds
state from the checkpoint. If a checkpoint is lost, starting a new query can
reprocess retained source records and emit duplicates.

Spark's Kafka sink is at-least-once: a retry or recovery can publish an output
record more than once. Checkpointing does not make Kafka output and Spark
progress an atomic transaction. Downstream consumers should use event or
aggregate identity to handle duplicates. This local single-broker setup has
replication factor one and provides no broker redundancy; no end-to-end
exactly-once guarantee is claimed.

Invalid input is retained in the DLQ with its original payload and source
coordinates. Operational or sink failures fail the query rather than being
reported as successful processing; the checkpoint permits restart and
replay. Credentials and sensitive configuration must not be copied into
payloads, headers, or logs.

### Checkpoint operations

With the default `SPARK_CHECKPOINT_DIR=./data/checkpoints`, checkpoints are
stored on the local filesystem in
`./data/checkpoints/kafka/<query-name>`. Each query has its own directory.
Keep this directory on persistent local storage: stopping the process or
running `make down` does not remove it. Start the application with the same
checkpoint directory and query names to resume from saved offsets and state.

Checkpoint deletion is never part of startup, shutdown, or infrastructure
reset. Delete checkpoints only after stopping the streaming application and
when intentionally starting fresh or rebuilding state. For the default
directory, a development reset is:

```bash
rm -r -- ./data/checkpoints/kafka
```

If `SPARK_CHECKPOINT_DIR` is customized, first resolve and verify that
directory, then remove only its `kafka` subdirectory. Deleting checkpoints
forgets source offsets and stateful deduplication/window state; a subsequent
start uses `SPARK_KAFKA_STARTING_OFFSETS` and may replay retained input records,
emit duplicate output, or miss older input that Kafka has already expired.
Checkpoint deletion does not delete Kafka input or output topics or their
records. Reset those separately only when explicitly intended.

## Implementation status

The repository includes explicit Kafka JSON source schemas, canonical topic
readers, per-event Spark validation and valid/invalid stream separation,
original-byte-preserving DLQ serialization to `market.dlq`, configurable
watermark-bounded deduplication for trades, quotes, and bars, per-batch
throughput, invalid, duplicate, late, duration, and latency metrics,
watermark-bounded one-minute trade aggregation, reusable Kafka serialization
and checkpointed sink helpers, and idempotent topic initialization. The
`market_streaming_pipeline` Airflow DAG is the standard way to run Alpaca
ingestion and streaming processing together. The CLI
`python -m stock_market_platform stream start` remains available for
task-level debugging. Processed
trades, quotes, bars, trade aggregations, and each input stream's dead letters
run as independent named queries with separate checkpoints. Startup, query,
batch, termination, checkpoint recovery candidates, and shutdown are logged
with structured fields. Kafka-related query failures are counted separately
from processing errors. Application health is reported at startup and
shutdown, including active query statuses, last successful batches, errors,
and point-in-time Kafka reachability; `SparkStreamingApplication.health_report`
can be called for an on-demand report. Active unrelated queries continue after
a query failure. SIGINT and SIGTERM stop active queries and the Spark session
gracefully. The CLI provides `stream start`, `stream status`, and `stream stop`.
It records the foreground process PID in
`.run/stock-market-platform-stream.pid`; status checks the command line before
reporting a process, and stop sends SIGTERM and waits up to 30 seconds for
graceful shutdown. A stale PID file is removed after confirming it does not
identify the stream process. This process-level status does not report Spark
query health.
