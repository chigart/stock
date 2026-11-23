# Milestone 2 — Kafka & Python Event Streaming

**Objective:** Implement the first working event-streaming pipeline in the Stock Market Data Platform.

**Estimated duration:** 3–5 days  
**Prerequisite:** Milestone 1 — Local Infrastructure  
**Main technologies:** Apache Kafka, Python, confluent-kafka, Pydantic, pytest

---

# 1. Goal

By the end of this milestone, the project must have a working Python application that can:

1. Connect to the existing Kafka broker.
2. Create and inspect Kafka topics.
3. Define and validate market event structures.
4. Generate synthetic market events.
5. Publish events to Kafka.
6. Consume events from Kafka.
7. Demonstrate partitioning and message keys.
8. Demonstrate consumer groups.
9. Manage consumer offsets.
10. Demonstrate at-least-once processing.
11. Run automated unit and integration tests.

The result should be a reusable foundation for future market data ingestion services.

## Scope

Only Kafka and Python application development are included.

ClickHouse and PostgreSQL remain part of the infrastructure but will not be used in this milestone.

## Not included

- Live market data APIs.
- Historical market data ingestion.
- Spark.
- Airflow.
- ClickHouse integration.
- PostgreSQL integration.
- FastAPI.
- React.
- Trading engine.
- Schema Registry.
- Avro or Protobuf.
- Object storage.

Use JSON for event serialization.

---

# 2. Expected Architecture

```text
             Synthetic Market Data
                      |
                      v
              Event Generator
                      |
                      v
                Event Models
                      |
                      v
                Kafka Producer
                      |
                      v
                 Kafka Broker
                      |
                      v
                Kafka Consumer
                      |
                      v
              Event Validation
                      |
                      v
              Structured Logging
```

The application will produce three types of market events:

| Event | Kafka topic |
|---|---|
| Trade | `market.trades` |
| Quote | `market.quotes` |
| OHLCV bar | `market.bars` |

All events will use the instrument symbol as their Kafka message key.

The initial events will be synthetic and must be explicitly identified as such.

---

# PHASE 2 — Establish the Python application

## Task 2.1 — Check Python installation

Verify the installed Python version:

```bash
python3 --version
```

Use a Python version compatible with the selected dependencies.

Acceptance criteria:

- Supported Python version is identified.
- Python is available locally.

## Task 2.2 — Create Python project configuration

Create a root-level `pyproject.toml` if one does not already exist.

Configure:

- Project metadata.
- Supported Python version.
- Runtime dependencies.
- Development dependencies.
- pytest configuration.
- Ruff configuration.

Use a virtual environment.

Provide a reproducible installation procedure:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
```

Pin dependency versions appropriately.

Acceptance criteria:

- Python project installs successfully.
- Dependencies are declared centrally.
- Installation works in a fresh virtual environment.

## Task 2.3 — Create the Python package

Create the application package under:

```text
src/stock_market_platform/
```

Start with this structure:

```text
src/
└── stock_market_platform/
    ├── __init__.py
    ├── cli.py
    ├── config.py
    ├── events/
    │   ├── __init__.py
    │   ├── models.py
    │   └── serialization.py
    ├── kafka/
    │   ├── __init__.py
    │   ├── admin.py
    │   ├── producer.py
    │   └── consumer.py
    └── generation/
        ├── __init__.py
        └── market_events.py
```

Add modules only when needed.

Do not create empty modules for future functionality.

Acceptance criteria:

- Package can be imported.
- Project supports execution using `python -m stock_market_platform`.
- Application code is separated from infrastructure configuration.

## Task 2.4 — Add Python dependencies

Add:

- `confluent-kafka` — Kafka client.
- `pydantic` — event validation.
- `pytest` — automated testing.
- `ruff` — linting and formatting.

Do not introduce other dependencies without a clear reason.

Acceptance criteria:

- Dependencies install.
- Application imports work.
- A simple Pydantic model can be instantiated and validated.

## Task 2.5 — Configure Kafka connection settings

Extend the existing `.env.example` with:

```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_CLIENT_ID=stock-market-platform
```

Add other configuration variables only when required.

Use the existing environment-loading conventions.

Do not overwrite existing configuration.

Acceptance criteria:

- Kafka connection settings are not hardcoded.
- `.env` remains excluded from Git.
- The application reads its broker address from environment configuration.

## Task 2.6 — Verify Python-to-Kafka connectivity

Create a minimal connection check using `confluent-kafka`.

It should:

1. Create an AdminClient.
2. Request broker metadata.
3. Display the available broker information.
4. Exit with a meaningful error if Kafka is unavailable.

Acceptance criteria:

- Python successfully connects to Kafka.
- Connection errors are handled.
- No topics are required for this test.

---

# PHASE 3 — Create Kafka topics

This is where the project's first Kafka topics are created.

## Task 3.1 — Define the initial topic configuration

Create a centralized topic configuration.

Create exactly these initial market topics:

```text
market.trades
market.quotes
market.bars
```

Use the following initial configuration:

| Setting | Value |
|---|---|
| Partitions | 3 |
| Replication factor | 1 |
| Cleanup policy | delete |
| Retention | 7 days |

The replication factor is one because the local infrastructure has a single broker.

Three partitions provide enough parallelism to experiment with consumer groups locally.

Document that this is an initial development configuration, not production capacity planning.

Acceptance criteria:

- Topic definitions are centralized.
- Partition count and retention are explicit.
- Replication factor is compatible with the existing single-broker setup.

## Task 3.2 — Implement Kafka AdminClient

Create reusable Kafka administration functionality.

Implement operations for:

- Listing topics.
- Describing topics.
- Creating topics.
- Checking topic existence.
- Retrieving partition information.
- Retrieving topic configuration.

Use the AdminClient from `confluent-kafka`.

Handle asynchronous operation results and broker errors correctly.

Acceptance criteria:

- Application can inspect broker topics.
- Application can retrieve topic configurations.
- Administrative errors are reported clearly.

## Task 3.3 — Implement topic creation

Implement a function that creates a topic from its configuration.

Requirements:

- Accept topic name.
- Accept partition count.
- Accept replication factor.
- Accept topic configuration.
- Handle existing topics without deleting or recreating them.
- Report creation failures.

Do not automatically increase or decrease the partition count of existing topics.

Acceptance criteria:

- New topics can be created through Python.
- Existing topics are preserved.
- Topic creation failures are visible.

## Task 3.4 — Create the three market topics

Use the topic creation functionality to create:

```text
market.trades
market.quotes
market.bars
```

Acceptance criteria:

- All three topics exist.
- Each topic has three partitions.
- Each topic has replication factor one.
- Retention is configured as specified.

## Task 3.5 — Implement topic initialization

Create a reusable initialization command.

Example:

```bash
python -m stock_market_platform topics init
```

Expected behavior:

1. Connect to Kafka.
2. Check whether each required topic exists.
3. Create missing topics.
4. Leave existing topics untouched.
5. Report configuration mismatches.
6. Exit with a non-zero status if initialization fails.

The command must be safe to run repeatedly.

Do not delete topics or data automatically.

Acceptance criteria:

- First execution creates the three topics.
- Subsequent executions do not recreate or delete them.
- Existing configuration mismatches are reported.

## Task 3.6 — Implement topic inspection commands

Provide:

```bash
python -m stock_market_platform topics list
```

```bash
python -m stock_market_platform topics describe market.trades
```

Display:

- Topic name.
- Partition count.
- Replication factor.
- Retention configuration.
- Cleanup policy.

Acceptance criteria:

- Topics can be inspected from the Linux host.
- Output is readable.
- Errors are handled.

## Task 3.7 — Verify topic initialization from a clean state

Verify the complete initialization process.

Use a fresh local Kafka environment only when necessary and with explicit awareness that deleting volumes destroys Kafka data.

For normal validation, verify the existing three topics and rerun initialization.

Acceptance criteria:

- Initialization works from an empty topic state.
- Repeated initialization is safe.
- The three topic configurations are correct.

---

# PHASE 4 — Define market event contracts

All future ingestion services must produce consistent event structures.

## Task 4.1 — Define the common event fields

Every event must contain:

| Field | Type | Description |
|---|---|---|
| event_id | UUID | Unique event identifier |
| event_type | string | Trade, quote or bar |
| schema_version | integer | Event schema version |
| source | string | Data origin |
| event_time | datetime | Time the market event occurred |
| symbol | string | Instrument symbol |

Use timezone-aware UTC timestamps.

For this milestone:

```text
source = synthetic
schema_version = 1
```

Keep source event time separate from Kafka message timestamp and downstream ingestion time.

Acceptance criteria:

- Common fields are implemented.
- Event IDs are unique.
- Timestamps are timezone-aware.
- Schema version is explicit.

## Task 4.2 — Implement the trade event model

Create a Pydantic model for trade events.

Additional fields:

| Field | Type |
|---|---|
| trade_id | string |
| price | Decimal |
| quantity | Decimal |
| exchange | string |
| currency | string |

Validation:

- Symbol cannot be empty.
- Price must be positive.
- Quantity must be positive.
- Currency must use a consistent three-letter representation.
- Trade ID cannot be empty.

Acceptance criteria:

- Valid trade events pass.
- Invalid trade events fail validation.
- Financial values use Decimal, not float.

## Task 4.3 — Implement the quote event model

Additional fields:

| Field | Type |
|---|---|
| bid_price | Decimal |
| ask_price | Decimal |
| bid_size | Decimal |
| ask_size | Decimal |
| exchange | string |
| currency | string |

Validation:

- Prices must be positive.
- Sizes cannot be negative.
- Ask price cannot be below bid price.
- Symbol cannot be empty.

Acceptance criteria:

- Valid quotes pass validation.
- Invalid quotes fail validation.

## Task 4.4 — Implement the OHLCV bar event model

Additional fields:

| Field | Type |
|---|---|
| interval | string |
| window_start | datetime |
| window_end | datetime |
| open | Decimal |
| high | Decimal |
| low | Decimal |
| close | Decimal |
| volume | Decimal |

Validation:

- Prices must be positive.
- Volume cannot be negative.
- High must be greater than or equal to open and close.
- Low must be less than or equal to open and close.
- High must not be below low.
- Window end must be later than window start.

For this project, `event_time` represents the bar's closing/finalization time.

Acceptance criteria:

- Valid OHLCV bars pass validation.
- Invalid bars fail validation.
- All timestamps are timezone-aware.

## Task 4.5 — Implement JSON serialization

Create reusable functions for:

- Serializing an event model to JSON bytes.
- Deserializing JSON bytes.
- Determining the event type.
- Validating the schema version.
- Returning the correct event model.

Represent Decimal values as JSON strings to preserve precision.

Do not implement serialization separately inside producer and consumer modules.

Acceptance criteria:

- All three event types can be serialized.
- All three event types can be deserialized.
- Decimal precision is preserved.
- Invalid JSON and unsupported schema versions are rejected.

## Task 4.6 — Document event contracts

Create:

```text
docs/kafka/event-contracts.md
```

Document:

- Common event fields.
- Trade schema.
- Quote schema.
- Bar schema.
- Validation requirements.
- Timestamp semantics.
- Decimal representation.
- Schema versioning approach.
- JSON examples.

Provide one valid JSON example for each event type.

Acceptance criteria:

- Documentation matches the implementation.
- All examples pass model validation.

---

# PHASE 5 — Implement synthetic market data generation

Do not use external market data APIs in this milestone.

The generator must produce artificial but structurally valid market events.

## Task 5.1 — Implement the trade generator

Create a function that generates trade events.

Inputs:

- Symbol.
- Starting price.
- Price range.
- Quantity range.
- Event timestamp.
- Random generator.

Acceptance criteria:

- Generated trades pass validation.
- Prices and quantities are positive.
- Events contain unique IDs.

## Task 5.2 — Implement the quote generator

Generate valid bid/ask quotes.

Ensure:

- Bid and ask prices are positive.
- Ask is greater than or equal to bid.
- Bid and ask sizes are non-negative.

Acceptance criteria:

- Generated quotes pass validation.
- Prices are within configured bounds.

## Task 5.3 — Implement the bar generator

Generate valid OHLCV bars.

Ensure correct OHLC relationships.

Acceptance criteria:

- Generated bars pass validation.
- Window timestamps are valid.
- Volume is non-negative.

## Task 5.4 — Implement deterministic generation

Support a configurable random seed.

Use a deterministic ID-generation mechanism based on the seed and event sequence.

Given identical inputs, the generator must produce identical events.

Acceptance criteria:

- Same seed produces the same event sequence.
- Different seeds produce different generated values.
- Event IDs are reproducible.

## Task 5.5 — Configure synthetic instruments

Start with:

```text
AAPL
MSFT
NVDA
```

Allow symbols and basic price parameters to be configured.

All events must contain:

```text
source = synthetic
```

Do not present generated prices as real market prices.

Acceptance criteria:

- Symbols can be configured.
- Generated events are clearly marked synthetic.

## Task 5.6 — Implement generator tests

Test:

- Deterministic output.
- Unique event IDs.
- Trade validation.
- Quote validation.
- Bar validation.
- Timestamp generation.
- Configurable symbols.

Acceptance criteria:

- All generator tests pass without Kafka.

---

# PHASE 6 — Implement the Kafka producer

## Task 6.1 — Create producer configuration

Centralize producer configuration.

Include:

- Bootstrap servers.
- Client ID.
- Acknowledgement behavior.
- Producer idempotence.
- Retry behavior.

Use:

```text
acks = all
enable.idempotence = true
```

Verify that the final settings are compatible with the selected Kafka client version.

Remember that replication factor one means there is no broker-level redundancy, even with acknowledgements from all in-sync replicas.

Acceptance criteria:

- Configuration is centralized.
- Reliability settings are explicit.
- No connection details are hardcoded.

## Task 6.2 — Implement the producer wrapper

Create a reusable producer class.

Responsibilities:

- Accept validated event objects.
- Serialize events.
- Determine destination topic.
- Assign message keys.
- Publish messages.
- Handle delivery callbacks.
- Flush pending messages during shutdown.

Keep event generation outside the producer.

Acceptance criteria:

- Producer accepts event models.
- Producer sends serialized messages.
- Delivery errors are exposed.

## Task 6.3 — Implement topic routing

Route events:

| Event type | Topic |
|---|---|
| Trade | `market.trades` |
| Quote | `market.quotes` |
| Bar | `market.bars` |

Reject unsupported event types.

Acceptance criteria:

- Every event type reaches the correct topic.
- Unsupported event types are rejected before publishing.

## Task 6.4 — Implement message keys

Use normalized instrument symbols as Kafka message keys.

Example:

```text
Key: AAPL
Value: Serialized trade event
```

Document the purpose:

- Same symbol maps consistently to the same partition.
- Ordering is guaranteed within a partition.
- Kafka does not guarantee global ordering across partitions.

Acceptance criteria:

- Every market event has a symbol key.
- Events with the same key are routed consistently.

## Task 6.5 — Implement delivery callbacks

Use delivery callbacks to confirm successful or failed publishing.

Capture:

- Event ID.
- Topic.
- Partition.
- Offset.
- Delivery status.

Remember that the producer client requires polling to serve callbacks.

Flush outstanding messages during shutdown.

Check the result of `flush()` and report messages that remain undelivered.

Acceptance criteria:

- Delivery successes are logged.
- Delivery failures are logged.
- Pending messages are handled during shutdown.

## Task 6.6 — Implement producer CLI

Provide:

```bash
python -m stock_market_platform produce \
  --type trade \
  --count 100 \
  --rate 10 \
  --seed 42
```

Support:

- Event type.
- Event count.
- Event rate.
- Random seed.
- Instrument symbols.

The command must:

1. Generate synthetic events.
2. Validate each event.
3. Publish events to Kafka.
4. Wait for delivery reports.
5. Print a final delivery summary.

Acceptance criteria:

- Configurable synthetic events can be published.
- Delivery results are displayed.
- Invalid events are not published.

## Task 6.7 — Run producer smoke tests

Publish test events for all three event types.

Inspect messages using Kafka CLI tools.

Verify:

- Correct topics.
- Correct keys.
- Correct message values.
- Correct partitions.
- Successful delivery acknowledgements.

Acceptance criteria:

- All three topics receive valid messages.

---

# PHASE 7 — Implement the Kafka consumer

## Task 7.1 — Create consumer configuration

Centralize consumer configuration.

Include:

- Bootstrap servers.
- Consumer group ID.
- Auto offset reset.
- Automatic commit setting.
- Automatic offset storage setting.
- Session timeout.
- Maximum poll interval.

Initially configure:

```text
enable.auto.commit = false
enable.auto.offset.store = false
auto.offset.reset = earliest
```

`earliest` applies when a consumer group has no valid committed offset.

Acceptance criteria:

- Configuration is centralized.
- Group ID is configurable.
- Automatic commits and offset storage are disabled.

## Task 7.2 — Implement the consumer wrapper

Create a reusable consumer class.

Responsibilities:

- Subscribe to topics.
- Poll messages.
- Handle Kafka errors.
- Read message keys and values.
- Deserialize events.
- Validate schemas.
- Pass valid events to a processing function.
- Handle shutdown.
- Close the consumer properly.

Keep polling logic separate from event processing.

Acceptance criteria:

- Consumer can subscribe to selected topics.
- Messages are received.
- Kafka metadata is accessible.

## Task 7.3 — Implement event processing

Create a simple processing function.

For now, processing means:

1. Receive a validated event.
2. Extract its metadata.
3. Write a structured log entry.
4. Return successfully.

Do not write to ClickHouse or PostgreSQL.

Include:

- Event ID.
- Event type.
- Symbol.
- Event time.
- Topic.
- Partition.
- Offset.

Acceptance criteria:

- Valid events are processed.
- Event processing is independent of Kafka polling.

## Task 7.4 — Implement manual offset management

Implement at-least-once processing.

Use the following sequence:

1. Poll a message.
2. Deserialize the message.
3. Validate the event.
4. Process the event successfully.
5. Store the processed message offset.
6. Commit the stored offset synchronously.

Use the appropriate `store_offsets()` and `commit()` operations from the selected client API.

Never store or commit the offset before successful processing.

The application must not claim exactly-once delivery.

Acceptance criteria:

- Successful processing advances committed offsets.
- Failed processing does not advance the offset.
- Commit failures are visible.
- Consumer recovery behavior is documented.

## Task 7.5 — Handle invalid messages

Do not silently discard invalid messages.

For this milestone:

- Log the topic, partition, offset, and error.
- Do not store or commit the invalid message offset.
- Stop the consumer process in a controlled manner after an invalid message.

Stopping is intentional: continuing to process later records from the same partition and committing their offsets could skip the invalid record.

A dead-letter topic is deferred to a later milestone.

Acceptance criteria:

- Invalid messages are visible.
- Invalid messages are not committed.
- Consumer stops without silently advancing past the failed record.

## Task 7.6 — Implement consumer CLI

Provide:

```bash
python -m stock_market_platform consume \
  --topics market.trades market.quotes market.bars \
  --group-id market-data-debug
```

Support:

- Topic selection.
- Consumer group ID.
- Optional maximum message count for testing.
- Graceful shutdown.

Acceptance criteria:

- Consumer can read selected topics.
- Group ID is configurable.
- Consumer exits cleanly.

## Task 7.7 — Run end-to-end smoke test

Start a consumer.

Publish synthetic events using the producer.

Verify:

- All event types are received.
- Deserialization works.
- Validation succeeds.
- Event IDs match producer output.
- Kafka keys are correct.
- Offsets advance after successful processing.

Acceptance criteria:

- The full producer-to-consumer pipeline works.

---

# PHASE 8 — Demonstrate Kafka partitions and consumer groups

This phase uses the existing three-partition market topics.

Use `market.trades` for the experiments.

## Task 8.1 — Inspect topic partitions

Describe `market.trades`.

Verify that it has three partitions.

Publish events with multiple instrument symbols.

Inspect which partitions receive the events.

Acceptance criteria:

- Partition assignments are visible.
- Message keys correspond to instrument symbols.

## Task 8.2 — Demonstrate a single consumer

Start one consumer using a new group ID.

Consume messages from `market.trades`.

Log:

- Consumer group ID.
- Topic.
- Assigned partitions.
- Received messages.

Acceptance criteria:

- One consumer receives the assigned partitions.
- Partition ownership is visible.

## Task 8.3 — Demonstrate two consumers in the same group

Start two independent consumer processes using the same group ID.

Observe the partition assignments.

Use Kafka CLI tools to inspect consumer group status.

Acceptance criteria:

- Both processes join the same consumer group.
- Kafka distributes partitions between them.
- A partition is not simultaneously assigned to two active members of the same group.

## Task 8.4 — Run more consumers than partitions

Start four consumers in the same group against `market.trades`.

There are only three partitions.

Observe the result.

Acceptance criteria:

- Three or fewer consumers receive partitions.
- At least one consumer remains without an assignment.
- Behavior is documented.

## Task 8.5 — Demonstrate independent consumer groups

Start two consumers with different group IDs.

Verify that both groups independently receive the topic's events.

Acceptance criteria:

- Consumer groups have independent offsets.
- Consuming messages in one group does not advance another group's offsets.

## Task 8.6 — Observe consumer rebalancing

While two consumers are active in the same group:

1. Stop one consumer.
2. Observe partition reassignment.
3. Restart the consumer.
4. Observe another rebalance.

Acceptance criteria:

- Rebalancing is observed.
- Partition assignment changes are documented.
- Both consumers can recover.

## Task 8.7 — Document partitioning and consumer groups

Create:

```text
docs/kafka/partitioning-and-consumer-groups.md
```

Explain:

- Partition.
- Message key.
- Ordering within partitions.
- Consumer group.
- Partition assignment.
- Consumer parallelism.
- Rebalancing.
- Independent consumer groups.

Include observations from the actual experiments.

---

# PHASE 9 — Demonstrate offsets, replay, and delivery semantics

## Task 9.1 — Inspect consumer offsets

Use Kafka tooling to inspect consumer group offsets.

Record:

- Group ID.
- Topic.
- Partition.
- Current committed offset.
- Log end offset.
- Consumer lag.

Acceptance criteria:

- Offsets can be inspected.
- Consumer lag can be interpreted.

## Task 9.2 — Demonstrate consumer recovery

Publish a fixed number of events.

Start a consumer with a new group ID.

Consume and commit only part of the messages.

Stop it.

Restart it with the same group ID.

Acceptance criteria:

- Consumer resumes from its committed offsets.
- Unconsumed messages remain available.
- Previously committed messages are not replayed under normal operation.

## Task 9.3 — Demonstrate independent replay

Start a new consumer group with no previous committed offsets.

Configure it to start from the earliest available records.

Acceptance criteria:

- New group can read existing messages.
- Existing consumer group offsets remain unchanged.

## Task 9.4 — Demonstrate duplicate processing

Demonstrate the failure window between successful processing and offset commit.

Procedure:

1. Consume a message.
2. Process and log it.
3. Simulate application termination before committing its offset.
4. Restart the consumer with the same group ID.
5. Observe the message being delivered again.

Acceptance criteria:

- Duplicate delivery is demonstrated.
- The reason for the duplicate is understood.
- The need for idempotent downstream processing is documented.

## Task 9.5 — Document delivery semantics

Create:

```text
docs/kafka/offsets-and-delivery.md
```

Document:

- Consumer offsets.
- Committed offsets.
- Automatic offset commits.
- Manual offset management.
- At-most-once processing.
- At-least-once processing.
- Duplicate delivery.
- Consumer recovery.
- Independent replay.
- Why exactly-once processing is not implemented here.

Acceptance criteria:

- Documentation reflects actual experiments.
- No incorrect exactly-once claims.

---

# PHASE 10 — Automated testing

## Task 10.1 — Create unit test structure

Create:

```text
tests/
├── unit/
│   ├── events/
│   └── generation/
└── integration/
    └── kafka/
```

Unit tests must not require Kafka.

Integration tests must use the real local Kafka broker.

Acceptance criteria:

- Unit and integration tests are separated.
- Pytest markers distinguish integration tests.

## Task 10.2 — Test event models

Cover valid and invalid trade, quote, and bar events.

Test all validation requirements.

Acceptance criteria:

- All event validation rules are tested.

## Task 10.3 — Test serialization

Test:

- Model to JSON.
- JSON to model.
- Decimal precision.
- UTC timestamps.
- Unknown event types.
- Unsupported schema versions.
- Malformed JSON.

Acceptance criteria:

- Valid round trips preserve event data.
- Invalid payloads are rejected.

## Task 10.4 — Test synthetic generation

Test:

- Deterministic output.
- Unique IDs.
- Symbol selection.
- Valid price ranges.
- Valid quantities.
- Valid OHLC relationships.

Acceptance criteria:

- Generator tests pass without infrastructure.

## Task 10.5 — Test topic administration

Create integration tests for:

- Topic creation.
- Topic listing.
- Topic description.
- Existing-topic handling.

Use uniquely named temporary test topics.

Never delete permanent market topics.

Acceptance criteria:

- AdminClient operations work against the real broker.

## Task 10.6 — Test producer and consumer integration

Write an integration test that:

1. Creates a temporary topic.
2. Generates a test market event.
3. Publishes the event.
4. Waits for delivery confirmation.
5. Consumes the event using a unique group ID.
6. Deserializes and validates it.
7. Checks the event fields and Kafka metadata.

Clean up only test resources created by that test.

Acceptance criteria:

- Full event round trip passes against the real broker.
- Tests do not depend on permanent topic data.

## Task 10.7 — Test offset behavior

Test:

- Offset commit after successful processing.
- No offset commit after failed processing.
- Consumer restart from committed position.

Use isolated topics and group IDs.

Acceptance criteria:

- Offset management tests pass.
- Tests do not interfere with development consumer groups.

## Task 10.8 — Run the complete test suite

Run:

```bash
pytest tests/unit -v
```

Then:

```bash
pytest tests/integration -v
```

Run:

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

# PHASE 11 — Documentation and developer workflow

## Task 11.1 — Document Kafka architecture

Create:

```text
docs/kafka/architecture.md
```

Include:

- Kafka's role in the platform.
- Topic structure.
- Producer responsibilities.
- Consumer responsibilities.
- Event flow.
- Message key strategy.
- Initial partition configuration.

Acceptance criteria:

- Architecture documentation matches the implemented system.

## Task 11.2 — Document local Kafka workflow

Document the exact commands needed to:

1. Start infrastructure.
2. Initialize topics.
3. Inspect topics.
4. Produce synthetic events.
5. Consume events.
6. Run multiple consumers.
7. Inspect consumer groups.
8. Inspect offsets.
9. Run tests.
10. Stop infrastructure.

Acceptance criteria:

- A developer can reproduce the full workflow using documentation.

## Task 11.3 — Add Makefile commands

Add convenient commands:

```text
make kafka-topics-init
make kafka-topics-list
make kafka-topics-describe
make kafka-produce
make kafka-consume
make test-unit
make test-integration
make lint
```

Do not duplicate application logic in the Makefile.

Acceptance criteria:

- Commands work.
- Existing Makefile functionality is preserved.

## Task 11.4 — Update README

Update the project README with:

- Python setup.
- Dependency installation.
- Kafka connection configuration.
- Topic initialization.
- Synthetic event generation.
- Producing and consuming events.
- Running tests.
- Troubleshooting.

Do not document future functionality as already implemented.

---

# PHASE 12 — Final validation

## Kafka infrastructure

- [ ] Existing Kafka broker works.
- [ ] Python connects to Kafka.
- [ ] All three market topics are created.
- [ ] All topics have three partitions.
- [ ] Replication factor is one.
- [ ] Topic initialization is idempotent.

## Event contracts

- [ ] Common event fields implemented.
- [ ] Trade model implemented.
- [ ] Quote model implemented.
- [ ] Bar model implemented.
- [ ] Decimal precision preserved.
- [ ] UTC timestamps validated.
- [ ] Schema version implemented.
- [ ] JSON serialization works.

## Synthetic generation

- [ ] Trade generation works.
- [ ] Quote generation works.
- [ ] Bar generation works.
- [ ] Deterministic generation works.
- [ ] Generated events pass validation.
- [ ] Events are marked synthetic.

## Producer

- [ ] Producer connects.
- [ ] Correct topic routing works.
- [ ] Symbol keys are assigned.
- [ ] Delivery callbacks work.
- [ ] Delivery failures are handled.
- [ ] Graceful shutdown works.

## Consumer

- [ ] Consumer connects.
- [ ] Messages deserialize.
- [ ] Event validation works.
- [ ] Structured processing logs work.
- [ ] Manual offset management works.
- [ ] Invalid messages are not silently committed.
- [ ] Graceful shutdown works.

## Kafka fundamentals

- [ ] Partition distribution demonstrated.
- [ ] Message key behavior demonstrated.
- [ ] Consumer groups demonstrated.
- [ ] Rebalancing observed.
- [ ] Multiple consumer behavior demonstrated.
- [ ] Consumer offsets inspected.
- [ ] Consumer recovery demonstrated.
- [ ] Independent replay demonstrated.
- [ ] Duplicate delivery demonstrated.

## Testing and documentation

- [ ] Unit tests pass.
- [ ] Integration tests pass.
- [ ] Linting passes.
- [ ] Documentation matches implementation.
- [ ] Developer workflow is reproducible.

---

# Definition of Done

Milestone 2 is complete when:

1. Python connects to the existing Kafka broker.
2. The three market topics are created and configured.
3. Market event contracts are implemented.
4. Synthetic market events can be generated.
5. Python can publish events to Kafka.
6. Python can consume and validate events.
7. Message keys and partitions work as expected.
8. Consumer groups and rebalancing have been demonstrated.
9. Manual offset management works.
10. At-least-once processing and duplicate delivery have been demonstrated.
11. Unit and integration tests pass.
12. Documentation describes the actual implementation.

A producer and consumer that merely exchange messages are not sufficient. The milestone must establish a tested understanding of Kafka's event delivery and processing behavior.

---

# Instructions for GitHub Copilot

Implement one task at a time.

For every task:

1. Read the permanent `.github/copilot-instructions.md`.
2. Inspect the relevant existing implementation.
3. Implement only the requested task.
4. Do not implement future tasks prematurely.
5. Do not modify unrelated infrastructure.
6. Run the relevant tests.
7. Review modified files.
8. Report exactly what changed and what was tested.

Do not implement the entire milestone in one request.

Stop after completing the requested task and wait for the next instruction.

For tasks involving consumer groups, offsets, and replay, perform the actual experiments against the local Kafka broker. Do not substitute theoretical explanations for verification.