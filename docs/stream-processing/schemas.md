# Stream-processing schemas

## Inputs

Spark uses explicit JSON schemas for the canonical schema-v2 events on
`market.trades`, `market.quotes`, and `market.bars`. It does not infer a schema
from incoming records. Common fields include `event_id`, `event_type`,
`schema_version`, `source`, `event_time`, and `symbol`; `provider_feed` and
`received_at` are optional. Trade, quote, and bar fields are documented in the
[canonical Kafka event contracts](../kafka/event-contracts.md).

Timestamps must be timezone-aware and are normalized to UTC by the canonical
event contract. Decimal values are JSON strings, preserving their decimal
representation. Extra fields are rejected by streaming validation.

## Processed events

The values on `market.processed.trades`, `market.processed.quotes`, and
`market.processed.bars` are the original valid schema-v2 JSON, unchanged.
Their payload schema is the corresponding canonical trade, quote, or bar
contract. The Kafka key is the normalized symbol.

The sink adds UTF-8 Kafka headers for `processed_at`, `source_topic`,
`source_partition`, and `source_offset`. These processing and lineage fields
are not added to the canonical JSON payload. The Kafka record timestamp is
also not used as `event_time`.

## Trade aggregate

Each `market.analytics.trade_1m` record represents one finalized UTC
one-minute tumbling window for one symbol. Its Kafka key is the normalized
symbol. The payload contains:

| Field | Type | Meaning |
|---|---|---|
| `event_type` | string | `trade_1m` |
| `schema_version` | integer | Aggregate contract version `1` |
| `aggregation_id` | string | Stable symbol/window identity |
| `symbol` | string | Normalized instrument symbol |
| `window_start`, `window_end` | UTC strings | Inclusive start and exclusive end |
| `trade_count` | integer | Number of distinct accepted trades |
| `total_volume` | decimal string | Sum of trade quantities |
| `vwap` | decimal string or null | Volume-weighted average price |
| `min_price`, `max_price`, `avg_price` | decimal strings | Price statistics |

Price and quantity calculations use decimal precision 18 and scale 10.
Additional fractional digits are rounded at the calculation boundary;
VWAP and average price use half-up rounding to scale 10. A zero-volume window
has a null VWAP. Aggregate windows are emitted in append mode after the
watermark finalizes them; they are not update records.

## Dead-letter record

Invalid input is written to `market.dlq`. The `original_payload` field is
base64-encoded from the exact source bytes, so malformed UTF-8 and JSON remain
available for diagnosis. The record also contains `payload_encoding`,
`source_topic`, `source_partition`, `source_offset`, `event_type_detected`,
`validation_errors`, `processed_at`, and `error_category`. The key is the
original source key when present.

Error categories distinguish malformed JSON, unsupported event types,
unsupported schema versions, and validation errors. Validation diagnostics
must not include credentials or other sensitive configuration.
