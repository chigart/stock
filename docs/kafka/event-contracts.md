# Market event contracts

Market events are represented by versioned Pydantic models in
`stock_market_platform.events`. Producers and consumers should use the shared
`serialize_event` and `deserialize_event` functions rather than implementing
their own JSON conversion.

## Common fields

| Field | Type | Meaning |
|---|---|---|
| `event_id` | UUID | Unique identifier for this event; generated when omitted |
| `event_type` | string | `trade`, `quote`, or `bar` |
| `schema_version` | integer | Contract version; currently `1` |
| `source` | string | Data origin; currently `synthetic` |
| `event_time` | datetime | Time the market event occurred |
| `symbol` | string | Non-empty instrument symbol |

Timestamps must include a timezone. The models normalize accepted timestamps
to UTC. `event_time` is source event time and is distinct from Kafka's message
timestamp and downstream ingestion time. For bars, it represents the bar's
closing/finalization time.

## Trade

Trade-specific fields are `trade_id` (non-empty string), `price` (positive
Decimal), `quantity` (positive Decimal), `exchange` (string), and `currency`
(uppercase three-letter code).

```json
{
  "event_id": "72939749-9cea-42dc-a888-7e7c907a54d8",
  "event_type": "trade",
  "schema_version": 1,
  "source": "synthetic",
  "event_time": "2026-01-02T15:30:00Z",
  "symbol": "AAPL",
  "trade_id": "trade-001",
  "price": "243.8500",
  "quantity": "10",
  "exchange": "XNAS",
  "currency": "USD"
}
```

## Quote

Quote-specific fields are `bid_price` and `ask_price` (positive Decimals),
`bid_size` and `ask_size` (non-negative Decimals), `exchange` (string), and
`currency` (uppercase three-letter code). The ask price cannot be below the
bid price.

```json
{
  "event_id": "3fc81554-9ca4-46da-8d70-ec5ca9ef4f76",
  "event_type": "quote",
  "schema_version": 1,
  "source": "synthetic",
  "event_time": "2026-01-02T15:30:00Z",
  "symbol": "AAPL",
  "bid_price": "243.84",
  "ask_price": "243.86",
  "bid_size": "200",
  "ask_size": "150",
  "exchange": "XNAS",
  "currency": "USD"
}
```

## Bar

Bar-specific fields are `interval` (non-empty string), timezone-aware
`window_start` and `window_end`, positive Decimal `open`, `high`, `low`, and
`close` values, and non-negative Decimal `volume`. The window end must be
later than its start; high must be at least open and close; low must be no
greater than open and close; and high must not be below low.

```json
{
  "event_id": "a11b2233-e909-40b3-a765-7ef06194dd05",
  "event_type": "bar",
  "schema_version": 1,
  "source": "synthetic",
  "event_time": "2026-01-02T15:31:00Z",
  "symbol": "AAPL",
  "interval": "1m",
  "window_start": "2026-01-02T15:30:00Z",
  "window_end": "2026-01-02T15:31:00Z",
  "open": "243.80",
  "high": "244.10",
  "low": "243.70",
  "close": "243.95",
  "volume": "1250.5"
}
```

## JSON and schema versioning

The shared codec serializes events as UTF-8 JSON bytes. Decimal values are
encoded as JSON strings to preserve their exact decimal representation; UUIDs
and timestamps are strings. Deserialization selects the model using
`event_type`, validates the schema version, then validates the complete model.
Malformed JSON, unknown event types, unsupported schema versions, and model
validation failures are rejected rather than silently coerced.

When a contract changes incompatibly, introduce a new schema version and an
explicit model/decoder for that version. Do not reinterpret version 1 payloads
in place; consumers must be able to reject versions they do not support.

## Kafka routing and keys

The producer routes trades to `market.trades`, quotes to `market.quotes`, and
bars to `market.bars`. It uses the uppercased, whitespace-trimmed symbol as
the Kafka key. Events for the same normalized symbol therefore map
consistently to a partition, where Kafka preserves ordering. There is no
global ordering guarantee across partitions.

The producer requests `acks=all`, enables idempotence, and retries failed
requests. The local topics use replication factor one, so these acknowledgments
do not provide broker-level redundancy.
