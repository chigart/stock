# Kafka architecture

## Role in the platform

Kafka is the local event broker for market data. The current implementation
publishes synthetic trade, quote, and bar events, ingests Alpaca stock data
through its WebSocket stream, and consumes validated canonical events for
structured logging. It does not yet include downstream storage or processing
services.

The broker runs as a single-node KRaft service in Docker Compose. Its data is
persisted in the `kafka_data` named volume. The host application connects
through `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`); containers on the
Compose network use the internal listener at `kafka:9092`.

## Topics and initial configuration

| Topic | Event type | Partitions | Replication factor |
|---|---|---:|---:|
| `market.trades` | Trade | 3 | 1 |
| `market.quotes` | Quote | 3 | 1 |
| `market.bars` | Bar | 3 | 1 |
| `market.raw.alpaca` | Original Alpaca provider messages | 3 | 1 |

All four topics use delete cleanup and seven-day retention. The topic
initializer creates missing topics and verifies the configured partition
count, replication factor, cleanup policy, and retention. It preserves
existing topics and reports mismatches rather than changing their partition
counts or deleting records. The raw topic retains original Alpaca provider
messages independently from the canonical market topics.

This is an initial local-development configuration, not a production
availability or capacity guarantee. In particular, replication factor one
does not provide broker redundancy.

## Producers and message keys

`KafkaEventProducer` serializes the shared Pydantic event models as UTF-8 JSON
and routes each model to its corresponding market topic. The producer uses
`acks=all`, idempotence, retries, and delivery callbacks; the CLI flushes
pending messages during shutdown and reports delivery failures.

The message key is the event symbol after trimming whitespace and converting
it to uppercase. Kafka's partitioner therefore routes a symbol consistently
while the topic's partition count and partitioning strategy remain unchanged.
Ordering is guaranteed within a partition, not across the topic.

The provider-agnostic ingestion pipeline publishes each raw provider envelope
to its raw topic and waits for delivery confirmation before normalization. It
then uses `KafkaEventProducer` to publish a supported canonical event. Updated
bars, corrections, cancellations, and unknown market-data events remain
raw-only. These writes are not atomic across topics: a canonical delivery
failure can leave its raw record without a canonical counterpart.

## Consumers

`KafkaEventConsumer` subscribes to the requested topics as part of a consumer
group, deserializes and validates each event, then invokes its processor. The
current default processor emits structured processing logs; it does not write
to a database.

Automatic offset commits and offset storage are disabled. After successful
processing, the consumer stores the next offset and synchronously commits it.
Invalid events and processing or commit failures stop consumption without
advancing past the failed event. This supports at-least-once delivery, so
processing may happen again if a failure occurs after processing but before a
successful commit. New groups start at the earliest retained offset; existing
groups resume from their committed offsets.

## Event flow

```text
Synthetic generator
        |
        v
Versioned event model -> JSON serialization -> producer
                                           |
                  +------------------------+------------------------+
                  v                        v                        v
           market.trades             market.quotes             market.bars
                  |                        |                        |
                  +---------- consumer group subscription ---------+
                                           |
                                           v
                              deserialize -> validate -> process
                                           |
                                           v
                               store and commit next offset

Provider callback -> raw envelope -> market.raw.alpaca
                                      |
                             confirmed raw delivery
                                      |
                                      v
                              normalize supported types
                                      |
                                      v
                        publish to canonical market topic
```

The event schemas and routing are documented in
[event contracts](event-contracts.md). See the
[local Kafka workflow](local-workflow.md) for executable commands and the
[partitioning and consumer-group guide](partitioning-and-consumer-groups.md)
and [offsets and delivery guide](offsets-and-delivery.md) for experiments.
