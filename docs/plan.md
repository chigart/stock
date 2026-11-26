# Milestone 3 — Live Market Data Ingestion

# 1. Objective

Implement the first real market data ingestion pipeline.

Connect to Alpaca's real-time stock market data stream, receive trade, quote, and bar events, normalize them into the project's existing event contracts, and publish them to Kafka.

By the end of this milestone, the platform must:

1. Connect to Alpaca using API credentials.
2. Subscribe to selected stock symbols.
3. Receive real-time trades, quotes, and minute bars.
4. Parse provider messages.
5. Preserve original provider messages.
6. Normalize supported events into the existing event contracts.
7. Publish raw and normalized data to Kafka.
8. Handle connection failures and graceful shutdown.
9. Track ingestion activity and errors.
10. Test the complete ingestion pipeline.

The implementation must be reusable when additional market data providers are introduced later.

## Scope

Implement one external data provider: Alpaca.

Use the stock market data WebSocket API.

Use the existing Kafka infrastructure, topics, event models, and producer implementation from Milestone 2 wherever possible.

For initial development, configure the IEX feed. It is available on Alpaca's Basic plan.

The provider, feed, symbols, and subscriptions must be configurable.

## Explicitly out of scope

Do not implement:

- Historical market data downloads.
- Historical backfills.
- FRED or macroeconomic data.
- Other external market data providers.
- Spark.
- Airflow.
- ClickHouse integration.
- PostgreSQL integration.
- FastAPI.
- React.
- Trading or order execution.
- Market data aggregation.
- Technical indicators.
- Data lake or object storage.
- Kubernetes.
- Cloud infrastructure.

Historical data ingestion will be handled in a later milestone.

---

# 2. Expected Architecture

The target architecture:

```text
                  Alpaca Market Data
                         |
                         |
                    WebSocket
                         |
                         v
                 Alpaca Provider
                      Adapter
                         |
                         v
                 Incoming Messages
                         |
              +----------+----------+
              |                     |
              v                     v
        Raw Message              Normalization
         Envelope                    |
              |                      |
              v                      v
       Kafka Producer           Event Models
              |                      |
              v                      v
     market.raw.alpaca         Kafka Producer
                                     |
                         +-----------+-----------+
                         |           |           |
                         v           v           v
                    market.      market.     market.
                    trades       quotes      bars
```

There are two data outputs:

**Raw events:** Original provider messages are preserved in Kafka for future reprocessing.

**Normalized events:** Supported provider messages are converted into the project's canonical event models and published to the existing market topics.

The raw data topic is important because provider data can contain fields or event types that the current normalized models do not support.

Do not silently discard provider information.

---

# PHASE 2 — Configure Alpaca

## Task 2.1 — Review Alpaca API documentation

Read the current official documentation for:

- Stock market data WebSocket.
- Authentication.
- Stock trades.
- Stock quotes.
- Minute bars.
- Updated bars.
- Trade corrections.
- Trade cancellations.
- Python SDK.

Use the official Python SDK:

```text
alpaca-py
```

Use `StockDataStream` for real-time stock market data.

Do not use the deprecated `alpaca-trade-api-python` package.

Documentation:

- Alpaca Market Data API.
- Alpaca Real-Time Stock Data.
- Alpaca Python SDK — Real-Time Data.

Acceptance criteria:

- The correct current SDK and API interfaces are identified.
- Authentication requirements are understood.
- Subscription limitations are documented.

## Task 2.2 — Obtain Alpaca API credentials

Obtain an Alpaca account and API credentials - will be done by task owner.

This project only requires market data access.

Do not implement trading functionality or submit orders.

Use the API key and secret exclusively through environment configuration.

Acceptance criteria:

- Credentials are available locally.
- No credentials are stored in source code.
- No credentials are committed to Git.

## Task 2.3 — Add Alpaca configuration

Extend the existing `.env.example`.

Add:

```env
ALPACA_API_KEY=
ALPACA_SECRET_KEY=

ALPACA_FEED=iex

ALPACA_SYMBOLS=AAPL,MSFT,NVDA

ALPACA_STREAM_MODE=live
```

Additional settings may include:

- Maximum configured symbol count.
- Enabled data channels.
- Connection timeout.
- Staleness detection.
- Reconnection parameters, if needed.

Do not introduce unnecessary configuration options.

The feed must be configurable. Default to `iex`.

Do not silently switch to another feed when authentication or subscription fails.

Acceptance criteria:

- Configuration is centralized.
- Environment variables are validated.
- Missing credentials produce a clear error.
- `.env` remains ignored by Git.

## Task 2.4 — Verify Alpaca feed limitations

Document the limitations relevant to the selected subscription.

For the current Basic plan, the relevant stock data limitations include:

- Real-time IEX feed.
- Up to 30 WebSocket symbol subscriptions.
- Limited historical data access.
- A limited number of active stream connections.

Do not hardcode these subscription limits throughout the application.

Use a configurable symbol limit and document that actual access depends on the Alpaca account subscription.

Acceptance criteria:

- Feed limitations are documented.
- Invalid subscription configurations are rejected.
- No paid service is required for the initial implementation.

## Task 2.5 — Add the Alpaca SDK dependency

Add `alpaca-py` to the existing Python project dependencies.

Select a compatible version after inspecting the project's supported Python version.

Pin the dependency.

Do not unnecessarily replace existing dependencies.

Acceptance criteria:

- SDK installs successfully.
- `StockDataStream` can be imported.
- Existing Python dependencies continue to work.

---

# PHASE 3 — Implement the Alpaca provider adapter

Keep provider-specific logic separate from Kafka publishing and canonical event models.

## Task 3.1 — Create provider module structure

Add the following structure, adapting it to existing repository conventions:

```text
src/stock_market_platform/
├── providers/
│   └── alpaca/
│       ├── __init__.py
│       ├── config.py
│       ├── client.py
│       ├── handlers.py
│       ├── mapper.py
│       └── exceptions.py
└── ingestion/
    ├── __init__.py
    └── market_data.py
```

Responsibilities:

| Module | Responsibility |
|---|---|
| config.py | Alpaca configuration |
| client.py | StockDataStream lifecycle |
| handlers.py | Provider message callbacks |
| mapper.py | Provider-to-canonical event mapping |
| exceptions.py | Provider-specific errors |
| market_data.py | Ingestion orchestration |

Do not put Kafka logic inside the provider adapter.

Do not put Alpaca-specific parsing inside the generic event models.

Acceptance criteria:

- Provider code is isolated.
- Kafka implementation remains reusable.
- Existing package structure is preserved where practical.

## Task 3.2 — Implement Alpaca client initialization

Create a wrapper around:

```python
StockDataStream
```

Use:

- API key.
- Secret key.
- Configured data feed.
- `raw_data=True` where supported.
- Appropriate timeout settings.

Using raw provider dictionaries allows the application to retain original provider fields before normalization.

Check the current SDK documentation for constructor arguments and lifecycle behavior.

Acceptance criteria:

- Client can be initialized.
- Credentials are passed securely.
- Feed selection is configurable.
- Initialization errors are handled.

## Task 3.3 — Implement authentication and connection handling

Implement the connection lifecycle.

Handle:

- Successful connection.
- Authentication failure.
- Unsupported feed.
- Connection timeout.
- Connection limit errors.
- Network interruption.
- Unexpected server errors.

Use the SDK's supported connection management.

Do not build a second reconnect mechanism if the SDK already handles the relevant behavior.

Acceptance criteria:

- Connection errors are distinguishable.
- Authentication failures are reported clearly.
- The application does not silently continue without receiving data.

## Task 3.4 — Implement subscription configuration

Subscribe to:

- Trades.
- Quotes.
- Minute bars.
- Updated minute bars.

Use the configured symbol list.

Example:

```text
AAPL
MSFT
NVDA
```

Register handlers for trade corrections and trade cancellations as well.

These messages may arrive automatically when subscribing to trades.

Do not create multiple WebSocket connections for different symbols.

Use one configured stream connection.

Acceptance criteria:

- All configured symbols are subscribed.
- Subscription acknowledgements are checked.
- Unsupported subscriptions produce clear errors.
- Subscription configuration is logged.

## Task 3.5 — Implement provider message handlers

Create asynchronous handlers for:

- Trade messages.
- Quote messages.
- Minute bar messages.
- Updated bar messages.
- Trade corrections.
- Trade cancellations.

Each handler should:

1. Receive a provider message.
2. Record the local receipt timestamp.
3. Identify the provider message type.
4. Validate the minimum required provider fields.
5. Pass the message to the ingestion pipeline.

Do not publish directly to Kafka from the provider-specific mapping code.

Acceptance criteria:

- Handlers are separated by event type.
- Message handling errors are visible.
- Original provider fields remain available.

## Task 3.6 — Handle provider control messages

Handle non-market-data messages separately.

Examples include:

- Connection success.
- Authentication success.
- Subscription acknowledgements.
- Provider errors.

Do not attempt to convert control messages into trade, quote, or bar events.

Acceptance criteria:

- Control messages are handled separately.
- Authentication and subscription results are logged.
- Provider errors are not misclassified as market events.

---

# PHASE 4 — Define raw and normalized data contracts

The existing event contracts were designed before connecting to a real provider. Verify that they can represent actual Alpaca data without losing important information.

## Task 4.1 — Inspect existing event models

Inspect the existing:

- Common event envelope.
- Trade model.
- Quote model.
- Bar model.
- Serialization logic.

Compare them with actual Alpaca message structures.

Identify fields that do not currently fit.

Do not modify models before identifying the compatibility issues.

Acceptance criteria:

- A field-by-field mapping is documented.
- Incompatible or missing fields are identified.

## Task 4.2 — Extend canonical event contracts where necessary

Support the real provider data while maintaining the existing contract structure.

Relevant Alpaca fields include:

**Trade**
- Symbol.
- Trade ID.
- Price.
- Size.
- Exchange.
- Conditions.
- Tape.
- Timestamp.

**Quote**
- Symbol.
- Bid price.
- Ask price.
- Bid size.
- Ask size.
- Bid exchange.
- Ask exchange.
- Conditions.
- Tape.
- Timestamp.

**Bar**
- Symbol.
- Open.
- High.
- Low.
- Close.
- Volume.
- Volume-weighted average price.
- Trade count.
- Timestamp.

Preserve information that cannot be represented in the normalized contract in the raw Kafka topic.

For common event metadata, distinguish:

- Event time.
- Ingestion/receipt time.
- Data source.
- Provider feed.
- Schema version.

If the canonical schema must change:

1. Update the relevant Pydantic models.
2. Update serialization and deserialization.
3. Update validation.
4. Update documentation.
5. Introduce schema version 2 for the Alpaca-capable canonical contract; version 1 payloads are not supported.
6. Update synthetic event generation to emit schema version 2.

Do not silently change the meaning of existing fields.

Acceptance criteria:

- Real Alpaca data can be represented.
- Existing synthetic event generation produces valid schema version 2 events.
- Schema changes are documented.
- Decimal precision is preserved.

## Task 4.3 — Define raw provider message envelope

Create a raw message envelope.

Suggested structure:

```json
{
  "provider": "alpaca",
  "feed": "iex",
  "message_type": "trade",
  "symbol": "AAPL",
  "provider_event_time": "2026-11-25T14:30:00.123456Z",
  "received_at": "2026-11-25T14:30:00.125000Z",
  "payload": {
    "T": "t",
    "S": "AAPL",
    "i": 123456,
    "x": "D",
    "p": 150.25,
    "s": 10,
    "t": "2026-11-25T14:30:00.123456Z"
  }
}
```

The `payload` must preserve the original provider message fields.

Do not normalize or rename fields inside the raw payload.

`received_at` must represent the time the application received the message, not the market event time.

Use timezone-aware UTC timestamps.

Acceptance criteria:

- Raw envelope is implemented.
- Original payload is preserved.
- Provider metadata is available.
- Receipt time and event time are distinct.

## Task 4.4 — Implement raw message serialization

Implement serialization and deserialization for raw provider messages.

Requirements:

- Preserve original field names.
- Preserve numeric values as received where possible.
- Handle optional provider fields.
- Handle unknown additional fields.
- Reject malformed payloads.

Do not use the canonical event serializer for raw messages.

Acceptance criteria:

- Raw messages can be serialized.
- Raw messages can be deserialized.
- Unknown provider fields are retained.

## Task 4.5 — Document event mapping

Create:

```text
docs/ingestion/alpaca-event-mapping.md
```

Include a mapping table for:

- Alpaca trade → canonical trade.
- Alpaca quote → canonical quote.
- Alpaca minute bar → canonical bar.
- Updated bar → raw event.
- Trade correction → raw event.
- Trade cancellation → raw event.

Document:

- Source field.
- Destination field.
- Conversion rules.
- Decimal handling.
- Timestamp handling.
- Unsupported event types.
- Known limitations.

Acceptance criteria:

- Every supported mapping is documented.
- Mapping decisions are explicit.
- No important provider fields are silently discarded.

---

# PHASE 5 — Create the raw Kafka topic

The three canonical market topics already exist from Milestone 2.

This phase creates one additional topic for original provider messages.

## Task 5.1 — Define raw topic configuration

Create a new topic:

```text
market.raw.alpaca
```

Initial configuration:

| Setting | Value |
|---|---|
| Partitions | 3 |
| Replication factor | 1 |
| Retention | 7 days |
| Cleanup policy | delete |

Use the existing Kafka AdminClient and topic configuration conventions.

Do not modify the existing market topics.

Acceptance criteria:

- Raw topic configuration is centralized.
- Configuration is compatible with the single-broker environment.

## Task 5.2 — Create raw topic initialization

Extend the existing topic initialization functionality.

It must:

- Create `market.raw.alpaca` if it does not exist.
- Preserve existing topics.
- Report configuration mismatches.
- Never delete or recreate existing topics automatically.

Acceptance criteria:

- Running topic initialization creates the missing raw topic.
- Running it again is safe.
- All existing topics remain intact.

## Task 5.3 — Verify raw topic configuration

Inspect the newly created topic.

Verify:

- Name.
- Partition count.
- Replication factor.
- Retention.
- Cleanup policy.

Acceptance criteria:

- Topic configuration matches the intended values.

---

# PHASE 6 — Implement provider-to-Kafka ingestion

## Task 6.1 — Create the ingestion pipeline

Create a generic ingestion component that connects:

```text
Provider Handler
       |
       v
Raw Event Envelope
       |
       v
Kafka Raw Topic
       |
       v
Event Normalization
       |
       v
Existing Canonical Event Model
       |
       v
Kafka Market Topic
```

Keep responsibilities separate.

The pipeline must not contain Alpaca-specific field parsing.

Acceptance criteria:

- Provider callbacks can submit messages to the ingestion pipeline.
- Raw publishing and normalization are separate operations.
- Existing Kafka producer functionality is reused.

## Task 6.2 — Implement raw event publishing

Publish each individual provider data message to:

```text
market.raw.alpaca
```

Use the instrument symbol as the Kafka message key.

Each raw record must contain the complete raw message envelope.

Publish one provider event per Kafka record, not an entire batch of unrelated events as one record.

Acceptance criteria:

- Raw events reach Kafka.
- Original provider fields are preserved.
- Symbol keys are assigned.
- Kafka delivery failures are visible.

## Task 6.3 — Implement raw-first delivery behavior

For each supported provider event:

1. Build the raw envelope.
2. Publish it to `market.raw.alpaca`.
3. Wait for raw delivery confirmation.
4. If raw delivery fails, do not publish the normalized event.
5. If raw delivery succeeds, normalize the message.
6. Publish the canonical event to its market topic.
7. Report normalized delivery failures.

This ensures that a canonical event is not published without its raw counterpart being successfully written first.

The two Kafka writes are not one atomic transaction. Document this limitation.

Acceptance criteria:

- Raw delivery is confirmed before normalized publishing.
- Raw delivery failures stop normalized publishing.
- Normalized delivery failures are observable.
- No exactly-once or cross-topic atomicity claims are made.

## Task 6.4 — Implement normalization for trades

Map Alpaca trade messages into the existing canonical trade model.

Relevant source fields:

| Alpaca field | Meaning |
|---|---|
| `S` | Symbol |
| `i` | Trade ID |
| `x` | Exchange |
| `p` | Price |
| `s` | Trade size |
| `t` | Event timestamp |
| `c` | Trade conditions |
| `z` | Tape |

Mapping requirements:

- Convert trade ID into the canonical representation.
- Convert price to Decimal without using binary floating-point arithmetic for the conversion.
- Convert size to Decimal.
- Preserve exchange information.
- Use the provider timestamp as event time.
- Identify source as Alpaca.
- Record the configured feed and ingestion time.

Use a deterministic event ID derived from stable provider event identifiers where possible.

Acceptance criteria:

- Valid Alpaca trades map to canonical trade events.
- Financial precision is preserved.
- Event IDs are reproducible for the same provider event.
- Invalid trades are rejected and logged.

## Task 6.5 — Implement normalization for quotes

Map Alpaca quote messages into the existing canonical quote model.

Relevant source fields:

| Alpaca field | Meaning |
|---|---|
| `S` | Symbol |
| `bp` | Bid price |
| `ap` | Ask price |
| `bs` | Bid size |
| `as` | Ask size |
| `bx` | Bid exchange |
| `ax` | Ask exchange |
| `t` | Event timestamp |
| `c` | Quote conditions |
| `z` | Tape |

Mapping requirements:

- Preserve bid and ask prices.
- Preserve bid and ask sizes.
- Preserve separate bid and ask exchange identifiers.
- Convert financial values to Decimal.
- Use provider timestamp as event time.
- Record source and ingestion time.

If the canonical model does not support separate bid and ask exchanges, extend it through the versioned schema procedure defined earlier.

Acceptance criteria:

- Valid quotes map correctly.
- Bid and ask exchange data is not silently lost.
- Decimal precision is preserved.
- Invalid quotes are rejected.

## Task 6.6 — Implement normalization for minute bars

Map Alpaca minute bar messages into the canonical OHLCV model.

Relevant source fields:

| Alpaca field | Meaning |
|---|---|
| `S` | Symbol |
| `o` | Open |
| `h` | High |
| `l` | Low |
| `c` | Close |
| `v` | Volume |
| `vw` | Volume-weighted average price |
| `n` | Number of trades |
| `t` | Bar timestamp |

Mapping requirements:

- Convert OHLC prices to Decimal.
- Convert volume consistently.
- Set interval to `1Min`.
- Treat Alpaca's bar timestamp as the beginning of the minute window.
- Set `window_start` to the provider timestamp.
- Set `window_end` to one minute after `window_start`.
- Use `window_end` as the canonical bar event time, consistent with the project contract.
- Preserve VWAP and trade count in the raw event and, where supported, normalized metadata.

Acceptance criteria:

- Valid minute bars map correctly.
- Window boundaries are correct.
- OHLC relationships pass validation.
- Decimal precision is preserved.

## Task 6.7 — Handle updated bars

Alpaca can emit updated bars when late trades modify a previously emitted minute bar.

For this milestone:

- Preserve updated bar messages in `market.raw.alpaca`.
- Identify them as updated bars.
- Log their symbol and affected bar timestamp.
- Do not publish them as ordinary new canonical bars.

This avoids treating a revision as a second independent bar.

The actual reconciliation of updated bars will be addressed in later processing milestones.

Acceptance criteria:

- Updated bars are preserved.
- Updated bars are distinguishable from ordinary minute bars.
- No duplicate canonical bars are generated from updates.

## Task 6.8 — Handle trade corrections and cancellations

Alpaca can emit trade correction and trade cancellation messages.

For this milestone:

- Preserve corrections in the raw topic.
- Preserve cancellations/errors in the raw topic.
- Identify their message types.
- Log their original trade identifiers.
- Track their occurrence in ingestion statistics.
- Do not silently discard them.
- Do not attempt to rewrite previously published canonical trade events.

Reconciliation of trade adjustments will be implemented in a future processing milestone.

Acceptance criteria:

- Corrections are preserved.
- Cancellations are preserved.
- Their occurrence is observable.
- No incorrect canonical replacement logic is introduced.

## Task 6.9 — Implement unknown message handling

Provider messages that are not recognized must not be interpreted as valid trades, quotes, or bars.

Requirements:

- Log unknown message types.
- Preserve relevant unknown market-data messages in the raw topic when they contain a market event payload.
- Do not publish them to canonical topics.
- Track their counts.

Protocol control messages should be handled separately.

Acceptance criteria:

- Unknown events do not corrupt canonical topics.
- Relevant raw data is not silently lost.
- Handling is observable.

---

# PHASE 7 — Implement ingestion lifecycle and reliability

## Task 7.1 — Implement ingestion orchestration

Create an application-level runner that coordinates:

- Alpaca client.
- Subscription configuration.
- Provider handlers.
- Raw message publishing.
- Normalization.
- Canonical Kafka publishing.

Do not put the entire implementation into `cli.py`.

Acceptance criteria:

- Ingestion can be started through one application entry point.
- Provider and Kafka components remain independently testable.

## Task 7.2 — Implement graceful shutdown

Handle:

- SIGINT.
- SIGTERM.

During shutdown:

1. Stop accepting new provider events.
2. Stop the WebSocket stream.
3. Allow in-flight message handling to finish.
4. Flush the Kafka producer.
5. Report any messages that could not be delivered.
6. Exit cleanly.

Do not terminate while silently abandoning queued Kafka messages.

Acceptance criteria:

- Ctrl+C stops the application cleanly.
- Producer flush is executed.
- Undelivered messages are reported.

## Task 7.3 — Implement reconnection behavior

Inspect the current SDK's reconnection behavior first.

Use its built-in behavior where appropriate.

If additional logic is necessary, implement bounded exponential backoff.

Requirements:

- Avoid reconnect loops without delays.
- Avoid opening multiple active streams.
- Log disconnect and reconnect events.
- Re-authenticate after reconnect when required.
- Restore configured subscriptions after reconnect.
- Do not silently switch market data feeds.

Acceptance criteria:

- Temporary network interruptions do not immediately terminate the application.
- Reconnection attempts are observable.
- The application restores its subscriptions.
- Authentication errors do not trigger endless reconnect attempts.

## Task 7.4 — Track ingestion gaps

Record:

- Last received event time.
- Last received local timestamp.
- Disconnect time.
- Reconnection time.
- Estimated duration of interruption.

Document that the WebSocket stream does not guarantee recovery of missed messages after disconnection.

Historical reconciliation will be handled in a later milestone.

Do not claim that reconnecting restores missing events.

Acceptance criteria:

- Disconnects are visible.
- Potential data gaps are reported.
- Recovery limitations are documented.

## Task 7.5 — Implement Kafka backpressure handling

Use the existing Kafka producer safely.

Handle:

- Producer queue saturation.
- Delivery failures.
- Buffer errors.
- Flush timeouts.

Do not silently discard provider messages when the Kafka producer is overloaded.

Use bounded buffering and an explicit failure policy.

Avoid unbounded in-memory queues.

Acceptance criteria:

- Producer backpressure is observable.
- Messages are not silently dropped.
- Memory usage remains bounded.

## Task 7.6 — Implement ingestion statistics

Track at least:

| Metric | Description |
|---|---|
| received_trades | Incoming trades |
| received_quotes | Incoming quotes |
| received_bars | Incoming bars |
| received_updates | Updated bars |
| received_corrections | Trade corrections |
| received_cancellations | Trade cancellations |
| raw_published | Successful raw messages |
| normalized_published | Successful canonical messages |
| validation_errors | Invalid normalized events |
| producer_errors | Kafka publishing failures |
| reconnects | Stream reconnection attempts |

Log periodic summaries.

Also calculate ingestion latency:

```text
ingestion_latency =
    received_at - provider_event_time
```

Use UTC timestamps.

Do not add Prometheus or Grafana in this milestone.

Acceptance criteria:

- Statistics are available in logs.
- Errors are counted.
- Ingestion latency can be inspected.

---

# PHASE 8 — Implement ingestion CLI

## Task 8.1 — Add Alpaca ingestion command

Add a command similar to:

```bash
python -m stock_market_platform ingest alpaca
```

The command must:

1. Load configuration.
2. Validate credentials.
3. Initialize Kafka producer.
4. Initialize Alpaca stream.
5. Subscribe to configured symbols and channels.
6. Start receiving messages.
7. Publish raw and normalized events.
8. Handle shutdown.

Acceptance criteria:

- Ingestion starts from the CLI.
- Missing credentials produce a clear error.
- Startup failures are reported.

## Task 8.2 — Add configurable symbols

Support symbols from environment configuration or command-line arguments.

Example:

```bash
python -m stock_market_platform ingest alpaca \
  --symbols AAPL MSFT NVDA
```

Validate:

- No empty symbols.
- No duplicate symbols.
- Configured symbol count does not exceed the configured subscription limit.
- Symbols are normalized consistently.

Acceptance criteria:

- Symbols can be changed without source code modifications.
- Invalid configurations are rejected.

## Task 8.3 — Add channel selection

Allow selecting the supported channels:

- Trades.
- Quotes.
- Minute bars.

Example:

```bash
python -m stock_market_platform ingest alpaca \
  --symbols AAPL MSFT \
  --channels trades quotes bars
```

Acceptance criteria:

- Selected channels are subscribed.
- Disabled channels do not produce canonical events.
- Subscription configuration is visible in logs.

## Task 8.4 — Add dry-run mode

Provide a dry-run option.

Example:

```bash
python -m stock_market_platform ingest alpaca \
  --symbols AAPL \
  --channels trades quotes bars \
  --dry-run
```

Dry-run behavior:

- Connect to Alpaca.
- Receive provider messages.
- Parse and validate messages.
- Display summaries.
- Do not publish to Kafka.

Acceptance criteria:

- Provider connectivity can be tested independently of Kafka publishing.
- No Kafka records are produced in dry-run mode.

## Task 8.5 — Add test-stream mode

Support the documented Alpaca test stream.

Use:

```text
FAKEPACA
```

The test stream is available outside market hours.

Use the current SDK's supported endpoint configuration or another documented approach.

Do not introduce a private or undocumented SDK workaround.

Test-stream messages must not be confused with real market data.

Acceptance criteria:

- Test-stream mode can connect.
- Provider messages can be received outside market hours.
- Test events are clearly marked.
- Test data cannot accidentally be mistaken for real market prices.

---

# PHASE 9 — Automated testing

Do not make ordinary tests depend on a live Alpaca account or an open stock market.

Use fixed provider message fixtures and mocked provider callbacks.

External API tests must be optional.

## Task 9.1 — Create Alpaca test fixtures

Create fixtures for:

- Trade.
- Quote.
- Minute bar.
- Updated bar.
- Trade correction.
- Trade cancellation.
- Subscription acknowledgement.
- Provider error.
- Unknown message type.

Use realistic payload structures from the official API documentation.

Acceptance criteria:

- Fixtures cover all supported message types.
- No external connection is required to load fixtures.

## Task 9.2 — Test trade mapping

Verify:

- Symbol mapping.
- Trade ID mapping.
- Price conversion.
- Quantity conversion.
- Exchange mapping.
- Timestamp conversion.
- Event ID generation.
- Source metadata.

Acceptance criteria:

- All expected fields map correctly.
- Invalid messages are rejected.
- Decimal precision is preserved.

## Task 9.3 — Test quote mapping

Verify:

- Bid price.
- Ask price.
- Bid size.
- Ask size.
- Bid exchange.
- Ask exchange.
- Timestamp.
- Event ID generation.

Acceptance criteria:

- Quote fields map correctly.
- Bid/ask relationships are validated.
- Decimal precision is preserved.

## Task 9.4 — Test bar mapping

Verify:

- OHLC values.
- Volume.
- VWAP.
- Trade count.
- Window start.
- Window end.
- Event time.
- Interval.

Acceptance criteria:

- Window boundaries are correct.
- Invalid bars are rejected.

## Task 9.5 — Test raw message preservation

Verify that:

- Provider field names remain unchanged.
- Original payload values are retained.
- Unknown fields are preserved.
- Receipt time is independent of provider event time.

Acceptance criteria:

- Raw data retains all original message fields.

## Task 9.6 — Test corrections and updated bars

Verify that:

- Updated bars are preserved as raw messages.
- Trade corrections are preserved.
- Trade cancellations are preserved.
- These events do not become ordinary canonical events.

Acceptance criteria:

- Unsupported adjustment events are never silently discarded.

## Task 9.7 — Test Kafka publishing

Use a unique temporary integration-test topic.

Test:

1. Raw event publishing.
2. Raw delivery confirmation.
3. Canonical event publishing.
4. Message keys.
5. Serialization.
6. Delivery failures.

Verify that a failed raw publish prevents canonical publishing.

Acceptance criteria:

- Kafka publishing works against the real broker.
- Raw-first behavior is verified.
- Tests do not modify permanent market topic data.

## Task 9.8 — Test complete ingestion pipeline

Use mocked Alpaca callbacks and the real local Kafka broker.

Simulate a sequence of:

- Trades.
- Quotes.
- Minute bars.
- Updated bars.
- Trade corrections.
- Trade cancellations.

Verify:

- Raw records are produced.
- Supported normalized events are produced.
- Unsupported adjustments remain in raw storage.
- Event metadata is correct.
- Message keys are correct.
- Error handling works.

Acceptance criteria:

- Complete ingestion pipeline passes integration tests.
- No external Alpaca account is required.

## Task 9.9 — Test failure handling

Test:

- Invalid credentials.
- Broker unavailable.
- Producer failure.
- Invalid provider message.
- Unsupported message type.
- Kafka producer buffer saturation.
- Graceful shutdown.

Mock failures where practical.

Acceptance criteria:

- Failures are handled explicitly.
- The application does not silently lose data.
- Error reporting is actionable.

## Task 9.10 — Add optional external smoke tests

Create an opt-in test procedure for an actual Alpaca connection.

Use the test stream first.

Then test the configured IEX feed when the market is open.

Do not include external tests in the default pytest execution.

Acceptance criteria:

- External smoke tests can be run manually.
- Credentials are not required for normal unit tests.
- Results distinguish test-stream data from live market data.

## Task 9.11 — Run the test suite

Run:

```bash
pytest tests/unit -v
```

Then:

```bash
pytest tests/integration -v
```

Run linting:

```bash
ruff check .
ruff format --check .
```

Acceptance criteria:

- Unit tests pass.
- Integration tests pass.
- Linting passes.
- Formatting checks pass.

---

# PHASE 10 — Documentation

## Task 10.1 — Document Alpaca integration

Create:

```text
docs/ingestion/alpaca.md
```

Document:

- Alpaca account requirements.
- API credential setup.
- Basic plan limitations.
- IEX feed.
- WebSocket connection.
- Authentication.
- Supported channels.
- Symbol configuration.
- Startup commands.
- Dry-run mode.
- Test-stream mode.
- Live ingestion mode.
- Troubleshooting.

Do not include credentials.

## Task 10.2 — Document ingestion architecture

Create:

```text
docs/ingestion/architecture.md
```

Include:

- Provider adapter responsibilities.
- Ingestion pipeline.
- Raw versus normalized events.
- Kafka topic structure.
- Message keys.
- Event timestamps.
- Ingestion timestamps.
- Error handling.
- Reconnection behavior.
- Known limitations.

Acceptance criteria:

- Architecture documentation reflects actual implementation.

## Task 10.3 — Document data limitations

Create:

```text
docs/ingestion/data-limitations.md
```

Document:

- IEX versus consolidated SIP coverage.
- Subscription-specific limitations.
- WebSocket connection limitations.
- Potential gaps during disconnections.
- Updated bars.
- Trade corrections.
- Trade cancellations.
- No historical reconciliation yet.
- Data licensing and redistribution restrictions.

The project is local-only. Do not expose or redistribute market data.

Acceptance criteria:

- Data limitations are explicit.
- No inaccurate claims about complete US market coverage.

## Task 10.4 — Update README

Document how to:

1. Install Python dependencies.
2. Configure Alpaca credentials.
3. Configure the feed.
4. Configure symbols.
5. Start Kafka.
6. Initialize topics.
7. Run the test stream.
8. Run dry-run ingestion.
9. Run live ingestion.
10. Inspect Kafka messages.
11. Run automated tests.

Acceptance criteria:

- A developer can reproduce the ingestion workflow using the README.

## Task 10.5 — Add Makefile commands

Add convenient targets where appropriate:

```text
make ingest-alpaca
make ingest-alpaca-test
make ingest-alpaca-dry-run
make test-ingestion
```

Do not duplicate application logic in the Makefile.

Acceptance criteria:

- Commands work.
- Existing Makefile functionality remains intact.

---

# PHASE 11 — Final validation

## Provider integration

- [ ] Alpaca SDK installed.
- [ ] Credentials loaded from environment.
- [ ] IEX feed configured.
- [ ] Provider client connects.
- [ ] Authentication works.
- [ ] Symbols can be configured.
- [ ] Trades subscription works.
- [ ] Quotes subscription works.
- [ ] Minute bars subscription works.
- [ ] Updated bars handler works.
- [ ] Trade correction handler works.
- [ ] Trade cancellation handler works.

## Raw ingestion

- [ ] `market.raw.alpaca` exists.
- [ ] Raw messages are published.
- [ ] Original provider fields are preserved.
- [ ] Symbol keys are assigned.
- [ ] Receipt timestamps are recorded.
- [ ] Raw delivery is confirmed before normalization.

## Normalized ingestion

- [ ] Trades are normalized.
- [ ] Quotes are normalized.
- [ ] Minute bars are normalized.
- [ ] Decimal precision is preserved.
- [ ] Event time is correct.
- [ ] Ingestion time is recorded.
- [ ] Schema compatibility is maintained.
- [ ] Existing synthetic events remain readable.

## Reliability

- [ ] Connection errors are handled.
- [ ] Reconnection behavior works.
- [ ] Subscription restoration works.
- [ ] Producer backpressure is handled.
- [ ] No unbounded queues are used.
- [ ] Graceful shutdown works.
- [ ] Ingestion statistics are available.
- [ ] Potential data gaps are reported.

## Testing and documentation

- [ ] Unit tests pass.
- [ ] Integration tests pass.
- [ ] External smoke test procedure works.
- [ ] Documentation is complete.
- [ ] No secrets are committed.
- [ ] No unrelated infrastructure was modified.

---

# Definition of Done

Milestone 3 is complete when:

1. The application connects to Alpaca.
2. Real-time trades, quotes, and minute bars can be received.
3. Original provider messages are preserved in Kafka.
4. Supported events are normalized into canonical event models.
5. Normalized events reach the existing market topics.
6. Updated bars and trade adjustments are preserved without being misrepresented as ordinary market events.
7. Ingestion handles connection failures and graceful shutdown.
8. Ingestion statistics and errors are observable.
9. Unit and integration tests pass.
10. Documentation describes actual provider limitations and system behavior.

A successful WebSocket connection alone is not sufficient. The milestone must demonstrate reliable ingestion into Kafka.

---

# Execution Instructions for GitHub Copilot

Implement this milestone one task at a time.

For every task:

1. Read `.github/copilot-instructions.md`.
2. Inspect the relevant existing implementation.
3. Follow this milestone plan.
4. Implement only the requested task.
5. Reuse Milestone 2 components.
6. Do not modify unrelated infrastructure.
7. Do not introduce future milestone functionality.
8. Run relevant tests.
9. Review all modified files.
10. Report exactly what changed and what was tested.

Do not implement the entire milestone in one request.

Do not assume APIs, SDK methods, or message schemas. Consult the current official Alpaca documentation when implementing provider-specific behavior.

Do not silently discard provider messages or change canonical event semantics.

Stop after completing the requested task and wait for the next instruction.