# Alpaca ingestion architecture

## Components and responsibilities

`AlpacaClient` configures one authenticated Alpaca stock WebSocket stream for
the requested symbols and channels. `AlpacaMessageHandlers` validates raw
provider callback payloads and adds an envelope containing the provider,
configured feed, stream mode, message type, normalized symbol, provider event
time, local receipt time, and the unchanged payload. Unknown market-data
messages with the expected event fields are retained as unknown raw messages;
unrecognized control messages are logged.

`KafkaIngestionPipeline` is provider-agnostic. It serializes and publishes the
raw envelope first, waits for Kafka delivery confirmation, then attempts
normalization. A raw delivery failure stops processing before normalization.
Supported events are normalized to the shared version-2 event models. Updated
bars, trade corrections, cancellations, test-stream events, and unknown event
types are preserved as raw-only records.

`AlpacaIngestionApplication` owns the stream/pipeline lifecycle. It reports
validation and producer errors, periodic ingestion statistics, disconnect
gaps, and delivery status during graceful shutdown. `--dry-run` bypasses
Kafka; it does not persist messages.

## Topics, keys, and timestamps

| Topic | Contents | Key |
|---|---|---|
| `market.raw.alpaca` | Raw Alpaca envelopes, including unsupported market messages | Uppercase, trimmed symbol |
| `market.trades` | Canonical trade events | Uppercase, trimmed symbol |
| `market.quotes` | Canonical quote events | Uppercase, trimmed symbol |
| `market.bars` | Canonical minute-bar events | Uppercase, trimmed symbol |

The four topics are configured with three partitions, replication factor one,
delete cleanup, and seven-day retention. This is a local development
configuration, not a production availability guarantee. A raw envelope's
`provider_event_time` comes from Alpaca's `t` field; `received_at` is captured
locally when the callback is handled. Both are timezone-aware UTC timestamps.
For a minute bar, provider `t` is the window start and canonical `event_time`
is the one-minute window end.

Canonical trades, quotes, and bars use the event schemas documented in
[Kafka event contracts](../kafka/event-contracts.md). Field-level provider
conversions are listed in the [Alpaca event mapping](alpaca-event-mapping.md).

## Failures and recovery

Invalid provider messages are reported and not normalized. If raw publishing
fails, no canonical event is attempted. If canonical publishing fails after
raw delivery, the raw record remains and the failure is surfaced; the two
Kafka writes are not an atomic transaction.

The Kafka producer uses a bounded queue and polls for capacity when it is
full. If capacity does not become available before the delivery timeout, the
publish fails rather than silently dropping the record. The ingestion
application stops on callback/provider failures and flushes pending deliveries
during shutdown; pending or failed delivery is reported as an error.

Transient WebSocket reconnects use the pinned Alpaca SDK's reconnect loop.
After reconnect, it re-authenticates and restores registered subscriptions.
Disconnect and reconnect times are logged, but messages missed during the gap
are not recovered. Historical reconciliation, replay from an Alpaca history
endpoint, and exactly-once processing are not implemented.

The FAKEPACA test stream is tagged with `stream_mode=test` and remains
raw-only, even when Kafka publishing is enabled. This prevents test values
from entering canonical market topics.

See [Alpaca setup](alpaca.md), [data limitations](data-limitations.md), and
[Kafka architecture](../kafka/architecture.md) for provider configuration,
data constraints, and broker behavior.
