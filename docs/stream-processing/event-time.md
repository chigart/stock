# Event time, watermarks, and aggregation

## Timestamp semantics

- `event_time` is when the market event occurred. For bars it is the end of
  the interval and equals `window_end`.
- `received_at`, when present, is when the ingestion application received the
  provider event.
- The Kafka record timestamp is broker/client metadata.
- Processing time is when Spark handles a record; `processed_at` is output
  metadata.

These timestamps are distinct. Spark parses canonical event timestamps as
UTC and uses `event_time` for watermarking, deduplication, and aggregation.

## Watermarks and late records

The default `STREAMING_WATERMARK_DELAY` is `2 minutes`. Spark advances the
watermark from event-time progress it observes; it is not a wall-clock timer
or a guarantee that every event within exactly two minutes will be accepted.
Events arriving out of order while the relevant state remains open can be
processed. Once the watermark advances beyond an event time, Spark may drop
that event and expire its deduplication or aggregation state.

Events dropped behind the watermark are not malformed, are not sent to
`market.dlq`, and are not added retroactively to a finalized aggregate.
Watermark-drop metrics are logged. Deduplication keys may be emitted again
after their bounded state expires.

## Trade aggregation

Valid, deduplicated trades feed a fixed one-minute tumbling window grouped by
normalized symbol. Windows are UTC and epoch-aligned; `window_start` is
inclusive and `window_end` is exclusive. Spark publishes the finalized window
to `market.analytics.trade_1m` in append mode once its watermark closes it.
The aggregate fields and decimal rules are listed in [schemas](schemas.md).

The default `STREAMING_TRIGGER_INTERVAL=10 seconds` controls micro-batch
processing cadence; it does not change window boundaries or the watermark
delay.
