# Stream-processing data quality

## Validation

Spark parses each input topic with its explicit event schema, then verifies
that the payload matches that topic's event type and schema version 2. Records
with malformed JSON, unknown fields, missing or invalid values, or
unsupported event types/versions are routed to `market.dlq` with the original
bytes and source coordinates. No invalid event is silently converted into a
valid event.

The common checks require a UUID `event_id`, a supported `source` (`synthetic`
or `alpaca`), a non-empty symbol, and a valid timezone-aware `event_time`.
`provider_feed` and `received_at` may be absent, but if present must be
non-empty or a valid timezone-aware timestamp respectively. Optional currency
must be an uppercase three-letter code.

Event-specific checks are:

- **Trade:** non-empty `trade_id`, required exchange, and finite positive
  price and quantity.
- **Quote:** required bid and ask exchanges, finite positive prices,
  non-negative finite sizes, and bid price no greater than ask price.
- **Bar:** non-empty interval; valid start/end timestamps with end after start;
  `event_time` equal to `window_end`; positive finite OHLC prices; non-negative
  finite volume; valid optional positive VWAP and non-negative trade count;
  high not below low, and open/close within the high/low range.

There are no arbitrary maximum price or size bounds. A malformed record is
retained in the DLQ as base64 of the original Kafka value. See the
[DLQ schema](schemas.md#dead-letter-record).

## Deduplication

Deduplication keys include source, optional provider feed, and symbol so
different feeds are not conflated:

- **Trades:** `source + provider_feed + symbol + trade_id`.
- **Quotes:** source/feed/symbol plus event time, bid/ask prices and sizes,
  exchanges, conditions, and tape. Identical snapshots collapse; any difference
  in those fields remains distinct.
- **Bars:** source/feed/symbol plus interval and `window_start`.

Spark retains deduplication state only within the configured event-time
watermark horizon. For bars, a repeated identity is discarded; revisions are
not reconciled because the canonical bar schema has no revision marker.

## Observability and failure behavior

Structured logs expose per-batch valid, invalid, duplicate, and late counts,
throughput, duration, and latency. Query progress logs include watermark and
rows dropped behind it. A Kafka or processing failure is reported as a failed
query; it is not reported as a successful batch. Each query has its own
checkpoint, so unrelated active queries can continue while an operator
investigates and restarts the failed query.

Metrics are operational observations, not a durable audit ledger: a retried
micro-batch can be reported again, and Spark does not directly expose a
deduplication counter. The reported duplicate count is derived from per-batch
valid, emitted, and late counts. See [operations](operations.md) for health,
restart, and troubleshooting guidance.
