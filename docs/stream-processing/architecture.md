# Stream-processing architecture

## Pipeline

Python ingestion publishes canonical schema-v2 events to Kafka. Spark
Structured Streaming reads each market topic independently, validates events,
routes invalid records to the dead-letter topic, and deduplicates valid
records. It publishes unchanged valid events to processed topics and derives
finalized trade aggregates from valid, deduplicated trades using a fixed
one-minute window.

```text
Alpaca / synthetic generator
           │
           ▼
    Python ingestion
           │
           ▼
 Kafka canonical topics
 trades │ quotes │ bars
           │
           ▼
 Spark Structured Streaming
 ├── Parse explicit event schemas
 ├── Validate and route invalid events
 ├── Deduplicate within watermark state
 ├── Apply event-time processing
 └── Aggregate trades into UTC one-minute windows
           │
           ├── market.processed.trades
           ├── market.processed.quotes
           ├── market.processed.bars
           ├── market.analytics.trade_1m
           └── market.dlq
                     │
                     ├── processed trades, quotes, bars
                     └── one-minute aggregates
                               │
                               ▼
                       ClickHouse batch sinks
```

The analytics aggregation reads canonical trades directly, using the same
validation and deduplication rules; it is not computed from the processed
output topic. Each processed-event query, trade-aggregation query, and
event-type-specific DLQ query runs independently with its own checkpoint.
Failures are reported per query and do not automatically stop unrelated
queries.

Separate ClickHouse queries consume the processed trade, quote, and bar topics
and finalized aggregate topic. Their `foreachBatch` sinks explicitly map event
fields and insert bounded row chunks into `market_trades`, `market_quotes`,
`market_bars`, and `trade_aggregates_1m`. Decimal strings become Python
`Decimal` values and timezone-aware timestamps are normalized to UTC without
passing through floating point. A null `conditions` value is stored as an empty
array to match the ClickHouse `Array(String)` column.

| Topic | Role |
|---|---|
| `market.trades` | Canonical trade input |
| `market.quotes` | Canonical quote input |
| `market.bars` | Canonical bar input |
| `market.processed.trades` | Valid, deduplicated trade events |
| `market.processed.quotes` | Valid, deduplicated quote events |
| `market.processed.bars` | Valid, deduplicated bar events |
| `market.analytics.trade_1m` | Finalized per-symbol one-minute trade windows |
| `market.dlq` | Malformed or invalid source records with diagnostic metadata |

Input/output topic creation and retention are described in the
[Kafka architecture](../kafka/architecture.md). Spark reads and writes Kafka
records using the configured bootstrap server. The local topics use three
partitions, replication factor one, and seven-day retention.

## Delivery and limitations

The Kafka source tracks offsets and state in a persistent, query-specific
checkpoint. The Kafka sink is at-least-once: a retry or recovery can publish an
output more than once because Kafka output and Spark progress are not atomic.
Downstream consumers should handle duplicate outputs. Watermark-bounded
deduplication is not permanent global uniqueness, and records behind an
advanced watermark may be dropped rather than sent to the DLQ.

ClickHouse sinks use independent persistent checkpoints and are not
transactional with Kafka or Spark progress. A batch retry or recovery can
insert duplicate rows because the tables use `MergeTree`; this integration
does not claim exactly-once writes or perform ClickHouse deduplication. Sink
errors propagate to the corresponding Spark query and are reported by the
application. ClickHouse retry policy and duplicate reconciliation are not
implemented in Task 2.

This local single-broker pipeline has no broker redundancy. It does not provide
historical batch processing or revision-aware bar reconciliation.

See [schemas](schemas.md), [data quality](data-quality.md),
[event time](event-time.md), and [operations](operations.md) for details.
