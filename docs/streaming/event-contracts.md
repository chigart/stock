# Streaming output event contracts

Input trade, quote, and bar records use the canonical schema-v2 contracts in
[Kafka event contracts](../kafka/event-contracts.md). Spark must use explicit
schemas for those inputs and for every output below; schema inference is not
used. JSON timestamps are ISO-8601 UTC strings. Canonical decimal values remain
JSON strings to preserve their exact representation.

## Processed trades, quotes, and bars

The values on `market.processed.trades`, `market.processed.quotes`, and
`market.processed.bars` are the original, validated canonical schema-v2 event
JSON, unchanged. The schema for each topic is therefore the corresponding
`TradeEvent`, `QuoteEvent`, or `BarEvent` contract, including its
`event_type`, `schema_version: 2`, common fields, and event-specific fields.
Optional canonical fields may be absent, matching the existing serializer's
`exclude_none` behavior. The full field definitions and validation rules are
maintained in [Kafka event contracts](../kafka/event-contracts.md).

Processed records retain the input symbol as the Kafka key. Add these Kafka
headers for lineage without adding properties to the canonical JSON:

| Header | Type | Meaning |
|---|---|---|
| `processed_at` | UTF-8 ISO-8601 UTC timestamp | Time the streaming query processed the event |
| `source_topic` | UTF-8 string | Input Kafka topic |
| `source_partition` | UTF-8 integer text | Input Kafka partition |
| `source_offset` | UTF-8 integer text | Input Kafka offset |

The source Kafka record timestamp is not substituted for the event's
`event_time` or `received_at`.

## One-minute trade aggregation

Topic: `market.analytics.trade_1m`. Each record represents one finalized
UTC tumbling window for one symbol. Its Kafka key is the normalized symbol.
`aggregation_id` is deterministic: the normalized symbol, window start, and
window duration joined as a stable string. The event is emitted once the
watermark finalizes the window; it is not an update stream.

| Field | JSON type | Required | Meaning |
|---|---|---:|---|
| `event_type` | string | Yes | Constant `trade_1m` |
| `schema_version` | integer | Yes | Aggregation contract version, `1` |
| `aggregation_id` | string | Yes | Stable identity derived from symbol and window |
| `symbol` | string | Yes | Normalized instrument symbol |
| `window_start` | string | Yes | Inclusive window start, ISO-8601 UTC |
| `window_end` | string | Yes | Exclusive window end, ISO-8601 UTC |
| `trade_count` | integer | Yes | Number of distinct trades in the window |
| `open` | string | Yes | Price of the earliest trade by event time |
| `high` | string | Yes | Highest trade price |
| `low` | string | Yes | Lowest trade price |
| `close` | string | Yes | Price of the latest trade by event time |
| `volume` | string | Yes | Sum of distinct trade quantities |
| `vwap` | string | Yes | Sum(price × quantity) divided by volume |

Price and volume values are decimal strings, consistent with the canonical
event codec. When multiple trades have the same `event_time`, order them by
`event_id` ascending to choose deterministic open and close values. A window
with zero volume cannot produce an aggregate.

Example:

```json
{
  "event_type": "trade_1m",
  "schema_version": 1,
  "aggregation_id": "AAPL|2026-01-02T15:30:00Z|1 minute",
  "symbol": "AAPL",
  "window_start": "2026-01-02T15:30:00Z",
  "window_end": "2026-01-02T15:31:00Z",
  "trade_count": 4,
  "open": "243.85",
  "high": "244.00",
  "low": "243.80",
  "close": "243.95",
  "volume": "15",
  "vwap": "243.9166666667"
}
```

The `vwap` output uses a fixed decimal scale of 10 digits after the decimal
point, rounding half-up; other decimal output fields retain their source or
Spark decimal precision and serialize without exponent notation.

## Dead-letter event

Topic: `market.dlq`. The Kafka key is the source key when available, otherwise
null. The original source value is retained as a base64-encoded string, preserving
the exact bytes even when the Kafka value is not valid UTF-8. Source
coordinates are included when the record came from Kafka.

| Field | JSON type | Required | Meaning |
|---|---|---:|---|
| `event_type` | string | Yes | Constant `dead_letter` |
| `schema_version` | integer | Yes | DLQ contract version, `1` |
| `original_payload` | string | Yes | Base64-encoded original Kafka value, before parsing or normalization |
| `payload_encoding` | string | Yes | Constant `base64` |
| `source_topic` | string | Yes | Topic from which the record was read |
| `source_partition` | integer | Yes | Kafka source partition |
| `source_offset` | integer | Yes | Kafka source offset |
| `event_type_detected` | string or null | Yes | Parsed event type, when detectable |
| `validation_errors` | array of strings | Yes | Safe, actionable parse or validation messages |
| `processed_at` | string | Yes | Processing time as ISO-8601 UTC |
| `error_category` | string | Yes | `malformed_json`, `unsupported_event_type`, `unsupported_schema_version`, `validation_error`, or `processing_error` |

Do not include credentials or other sensitive configuration in validation
messages. Keep the original payload for diagnosis and controlled replay; DLQ
retention and access should follow the source-data retention policy.
