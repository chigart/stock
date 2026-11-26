# Market event contracts

Market events are represented by Pydantic models in
`stock_market_platform.events`. Use `serialize_event` and `deserialize_event`
for canonical event JSON. This contract is schema version 2; version 1
payloads are rejected and are not adapted.

## Common fields

| Field | Type | Meaning |
|---|---|---|
| `event_id` | UUID | Unique identifier for this event; generated when omitted |
| `event_type` | string | `trade`, `quote`, or `bar` |
| `schema_version` | integer | Contract version; currently `2` |
| `source` | string | Data origin, currently `synthetic` or `alpaca` |
| `provider_feed` | string, optional | Provider feed, such as `iex`; absent for synthetic data |
| `event_time` | datetime | Provider event time; bar close/finalization time for bars |
| `received_at` | datetime, optional | Application receipt time, distinct from event time |
| `symbol` | string | Non-empty instrument symbol |

Timestamps must include a timezone and are normalized to UTC. The event time,
application receipt time, and Kafka message timestamp have distinct meanings.
Synthetic events omit `received_at` because generation time is not a message
receipt time.

## Trade

Trade-specific fields are `trade_id` (non-empty string), `price` (positive
Decimal), `quantity` (positive Decimal), `exchange` (string), optional
`currency` (uppercase three-letter code), optional `conditions` (string array),
and optional `tape` (string). Provider integer trade IDs are represented as
strings. Alpaca does not supply currency in the stock trade message, so it is
left absent rather than inferred.

```json
{
  "event_id": "72939749-9cea-42dc-a888-7e7c907a54d8",
  "event_type": "trade",
  "schema_version": 2,
  "source": "alpaca",
  "provider_feed": "iex",
  "event_time": "2026-01-02T15:30:00.123456Z",
  "received_at": "2026-01-02T15:30:00.125000Z",
  "symbol": "AAPL",
  "trade_id": "123456",
  "price": "243.8500",
  "quantity": "10",
  "exchange": "D",
  "conditions": ["@"],
  "tape": "C"
}
```

## Quote

Quote-specific fields are positive Decimal `bid_price` and `ask_price`,
non-negative Decimal `bid_size` and `ask_size`, `bid_exchange` and
`ask_exchange`, optional `currency`, optional `conditions`, and optional
`tape`. The exchanges remain separate because a quote's bid and ask may come
from different venues. The ask price cannot be below the bid price.

```json
{
  "event_id": "3fc81554-9ca4-46da-8d70-ec5ca9ef4f76",
  "event_type": "quote",
  "schema_version": 2,
  "source": "alpaca",
  "provider_feed": "iex",
  "event_time": "2026-01-02T15:30:00.123456Z",
  "received_at": "2026-01-02T15:30:00.125000Z",
  "symbol": "AAPL",
  "bid_price": "243.84",
  "ask_price": "243.86",
  "bid_size": "200",
  "ask_size": "150",
  "bid_exchange": "D",
  "ask_exchange": "Q",
  "conditions": ["R"],
  "tape": "C"
}
```

## Bar

Bar-specific fields are `interval` (non-empty string), timezone-aware
`window_start` and `window_end`, positive Decimal `open`, `high`, `low`, and
`close`, non-negative Decimal `volume`, optional positive Decimal `vwap`, and
optional non-negative integer `trade_count`. `event_time` must equal
`window_end`. The window end must be later than its start; high must be at
least open and close; low must be no greater than open and close; and high
must not be below low.

```json
{
  "event_id": "a11b2233-e909-40b3-a765-7ef06194dd05",
  "event_type": "bar",
  "schema_version": 2,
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
encoded as JSON strings to preserve exact decimal representation; UUIDs and
timestamps are strings. Deserialization selects the model using `event_type`,
validates schema version 2, then validates the complete model. Malformed JSON,
unknown event types, unsupported schema versions, and model validation errors
are rejected.

Version 2 replaces the original synthetic-only version 1 contract. Consumers
must be upgraded to version 2; no v1 compatibility decoder is provided.

## Kafka routing and keys

The producer routes trades to `market.trades`, quotes to `market.quotes`, and
bars to `market.bars`. It uses the uppercased, whitespace-trimmed symbol as
the Kafka key. Events for the same normalized symbol therefore map
consistently to a partition, where Kafka preserves ordering. There is no
global ordering guarantee across partitions.

The producer requests `acks=all`, enables idempotence, and retries failed
requests. The local topics use replication factor one, so these acknowledgments
do not provide broker-level redundancy.
