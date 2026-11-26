# Milestone 4 — Stream Processing

## Objective

Implement a local Spark Structured Streaming pipeline that consumes canonical market data from Kafka, validates and deduplicates events, handles event-time semantics, performs windowed aggregations, and publishes processed data back to Kafka.

The pipeline must be reproducible, fault-tolerant, testable, and runnable locally.

## Scope

- Apache Spark Structured Streaming
- Kafka source and sink
- Data validation
- Deduplication
- Event-time processing
- Watermarks and late events
- Windowed aggregations
- Checkpointing and recovery
- Dead-letter handling
- Local testing

## Out of Scope

- ClickHouse integration
- Airflow
- Historical batch processing
- Historical data ingestion
- Trading simulation
- Frontend or API
- Kubernetes
- Cloud deployment
- Object storage
- Advanced machine learning

---

# Phase 2 — Spark Setup

### Task 2.1 — Add PySpark Dependencies

Add the necessary Spark dependencies to the existing Python project.

Requirements:

- Use a compatible Spark and Python version.
- Pin dependency versions appropriately.
- Ensure the Kafka connector is compatible with the selected Spark version.
- Document Java requirements.
- Avoid unnecessary dependencies.

Do not modify unrelated dependencies.

### Task 2.2 — Configure Spark

Implement centralized Spark configuration.

Support:

- Local execution mode.
- Application name.
- Kafka bootstrap servers.
- Checkpoint directory.
- Processing configuration.
- Logging level.
- Resource settings appropriate for a 16 GB RAM development machine.

Spark must be runnable locally without Kubernetes or a separate cluster.

### Task 2.3 — Add Environment Configuration

Add relevant settings to the existing configuration system.

Example configuration:

```env
SPARK_MASTER=local[*]
SPARK_APP_NAME=market-stream-processing
SPARK_CHECKPOINT_DIR=./data/checkpoints

STREAMING_WATERMARK_DELAY=2 minutes
STREAMING_WINDOW_DURATION=1 minute
STREAMING_TRIGGER_INTERVAL=10 seconds
```

Requirements:

- Reuse the existing configuration approach.
- Provide defaults where appropriate.
- Validate configuration.
- Update `.env.example`.
- Never commit credentials.

---

# Phase 3 — Streaming Architecture

### Task 3.1 — Define Streaming Pipeline Architecture

Create a concise architecture document describing:

```text
Kafka
  │
  ├── market.trades
  ├── market.quotes
  └── market.bars
          │
          ▼
Spark Structured Streaming
          │
          ├── Parsing
          ├── Schema validation
          ├── Data quality checks
          ├── Deduplication
          ├── Event-time processing
          └── Windowed aggregation
                  │
                  ▼
                Kafka
                  │
                  ├── market.processed.trades
                  ├── market.processed.quotes
                  ├── market.processed.bars
                  ├── market.analytics.trade_1m
                  └── market.dlq
```

Adjust topic names if necessary to remain consistent with the existing project conventions.

Document:

- Input topics
- Output topics
- Processing stages
- Event-time semantics
- Deduplication strategy
- Watermark strategy
- Checkpointing
- Failure recovery
- Delivery guarantees

### Task 3.2 — Define Output Event Schemas

Define schemas for:

1. Processed trades
2. Processed quotes
3. Processed bars
4. One-minute trade aggregations
5. Dead-letter events

Requirements:

- Use explicit schemas.
- Do not rely on schema inference.
- Preserve original event fields where practical.
- Include processing metadata where useful.
- Preserve timestamps and timezone semantics.
- Maintain compatibility with existing canonical event schemas.

Document the schemas.

---

# Phase 4 — Kafka Integration

### Task 4.1 — Create Output Topics

Implement idempotent initialization of the required output topics.

Initial topics:

```text
market.processed.trades
market.processed.quotes
market.processed.bars
market.analytics.trade_1m
market.dlq
```

Requirements:

- Reuse existing Kafka topic-management code.
- Do not recreate existing topics.
- Do not modify existing input topics.
- Use replication factor 1 for the local environment.
- Use an appropriate partition count.
- Configure retention.
- Ensure initialization can safely run multiple times.

### Task 4.2 — Implement Kafka Streaming Sources

Implement Spark Kafka sources for:

```text
market.trades
market.quotes
market.bars
```

Requirements:

- Read from Kafka using Spark Structured Streaming.
- Support configurable starting offsets.
- Support resuming from checkpoints.
- Preserve Kafka metadata where useful.
- Parse message keys and values.
- Handle malformed messages safely.

Use explicit JSON schemas.

### Task 4.3 — Implement Kafka Streaming Sinks

Implement reusable Kafka sink functionality.

Requirements:

- Serialize output events consistently.
- Preserve symbol as the Kafka message key.
- Support writing to different output topics.
- Handle Kafka write failures.
- Integrate checkpointing.
- Avoid duplicated sink implementations.

Document Kafka delivery guarantees and limitations.

---

# Phase 5 — Data Quality

### Task 5.1 — Implement Trade Validation

Validate trade events.

Check:

- Symbol is present.
- Event timestamp is valid.
- Price is positive.
- Trade size is valid.
- Required fields exist.
- Numeric values are within acceptable ranges.
- Event schema is valid.

Separate valid and invalid records.

Do not silently discard invalid records.

### Task 5.2 — Implement Quote Validation

Validate quote events.

Check:

- Symbol is present.
- Timestamp is valid.
- Bid and ask prices are valid.
- Bid and ask sizes are valid.
- Bid price does not exceed ask price, except where explicitly permitted by the event conditions or documented market behavior.
- Required fields exist.

Separate valid and invalid records.

### Task 5.3 — Implement Bar Validation

Validate bar events.

Check:

- Symbol is present.
- Timestamp is valid.
- OHLC values are valid.
- High is greater than or equal to low.
- Open and close are within the high/low range.
- Volume is nonnegative.
- Required fields exist.

Separate valid and invalid records.

### Task 5.4 — Implement Dead-Letter Processing

Publish invalid events to:

```text
market.dlq
```

Include:

- Original payload
- Source topic
- Kafka partition and offset where available
- Event type
- Validation errors
- Processing timestamp
- Error category

Requirements:

- Preserve enough information for debugging and replay.
- Do not allow invalid records to terminate the streaming pipeline.
- Avoid logging sensitive information.

---

# Phase 6 — Deduplication

### Task 6.1 — Implement Trade Deduplication

Deduplicate trade events using stable identifiers.

Preferred key:

```text
symbol + provider_trade_id
```

Requirements:

- Use Spark stateful streaming operations.
- Use event-time watermarks.
- Configure the deduplication retention period.
- Handle events arriving out of order.
- Document the limitations of state expiration.

### Task 6.2 — Implement Quote Deduplication

Determine an appropriate deduplication strategy for quote events.

Use a stable event ID if available.

If the provider does not supply a stable quote ID, implement a deterministic fingerprint based on relevant quote fields.

Requirements:

- Avoid incorrectly treating distinct quotes as duplicates.
- Use event-time watermarks.
- Keep deduplication state bounded.
- Document the strategy.

### Task 6.3 — Implement Bar Deduplication

Deduplicate bars using a deterministic key such as:

```text
symbol + bar_timestamp + timeframe
```

Requirements:

- Handle duplicate bar events.
- Handle updated bars according to documented semantics.
- Do not silently treat updated bars as independent new bars.
- Document limitations.

---

# Phase 7 — Event-Time Processing

### Task 7.1 — Define Event-Time Semantics

Review the event timestamps from Milestone 3.

Document the difference between:

- Event time
- Ingestion time
- Processing time

Ensure Spark uses event time for windowed calculations.

Do not use processing time as a substitute for market event time.

### Task 7.2 — Implement Watermarks

Implement configurable watermarks for stateful operations.

Initial default:

```text
2 minutes
```

Requirements:

- Watermarks must be configurable.
- State must remain bounded.
- Late-event behavior must be documented.
- Different streams may use different watermark settings if necessary.

### Task 7.3 — Handle Late Events

Implement and document behavior for late events.

Requirements:

- Events arriving within the watermark should be processed normally.
- Events arriving beyond the supported lateness window must not silently corrupt aggregations.
- Track late-event counts.
- Document Spark's watermark behavior and state expiration.
- Add tests for out-of-order events and late arrivals.

Do not claim that Spark guarantees processing of arbitrarily late events.

---

# Phase 8 — Windowed Aggregations

### Task 8.1 — Implement One-Minute Trade Aggregations

Consume valid, deduplicated trade events.

Group by:

```text
symbol
1-minute event-time window
```

Calculate:

- Trade count
- Total volume
- VWAP
- Minimum trade price
- Maximum trade price
- Average trade price

VWAP:

```text
sum(price * size) / sum(size)
```

Requirements:

- Use event time.
- Use a watermark.
- Use Spark stateful window aggregation.
- Handle zero-volume windows safely.
- Preserve financial precision where practical.
- Publish results to:

```text
market.analytics.trade_1m
```

### Task 8.2 — Implement Aggregation Output Schema

Define a stable schema for one-minute trade aggregations.

Include:

- Symbol
- Window start
- Window end
- Trade count
- Total volume
- VWAP
- Minimum price
- Maximum price
- Average price

Include any additional metadata required by the architecture.

### Task 8.3 — Test Aggregation Correctness

Test aggregation calculations with deterministic input data.

Verify:

- Trade count
- Total volume
- VWAP
- Minimum price
- Maximum price
- Average price
- Window boundaries
- Events arriving out of order
- Duplicate events
- Late events

Ensure calculations are mathematically correct.

---

# Phase 9 — Streaming Application

### Task 9.1 — Implement the Streaming Application

Create the main Spark Structured Streaming application.

Requirements:

- Initialize Spark.
- Load configuration.
- Initialize Kafka topics when appropriate.
- Start the streaming queries.
- Handle multiple input streams.
- Configure checkpoint locations.
- Provide clear logs.
- Handle failures.
- Stop gracefully.

Reuse existing project architecture where possible.

### Task 9.2 — Implement Independent Streaming Queries

Implement separate streaming queries for:

- Trades
- Quotes
- Bars
- Trade aggregations
- Dead-letter events

Requirements:

- Use separate checkpoint locations for independent queries.
- Ensure failure in one query does not unnecessarily terminate unrelated queries.
- Make query names identifiable.
- Track query status.

### Task 9.3 — Implement Graceful Shutdown

Support:

- SIGINT
- SIGTERM

Requirements:

- Stop streaming queries gracefully.
- Allow Spark to complete available work where practical.
- Close Kafka resources.
- Avoid corrupting checkpoints.
- Ensure the process exits cleanly.

---

# Phase 10 — Observability

### Task 10.1 — Add Streaming Metrics

Track at minimum:

- Input records per second
- Processed records per second
- Invalid records
- Duplicate records
- Late records
- Kafka publishing errors
- Batch duration
- Processing latency
- Streaming query status

Use Spark's available streaming progress information.

### Task 10.2 — Improve Logging

Add structured logs for:

- Application startup
- Query startup
- Batch processing
- Processing failures
- Kafka failures
- Checkpoint recovery
- Shutdown

Avoid logging entire high-volume market data payloads.

### Task 10.3 — Implement Health Reporting

Expose or report the current status of the streaming application.

Include:

- Running queries
- Query status
- Last successful batch
- Processing errors
- Kafka connectivity

Keep this simple.

Prometheus and Grafana integration is out of scope for this milestone.

---

# Phase 11 — Testing

### Task 11.1 — Unit Tests

Implement tests for:

- Event validation
- Deduplication keys
- Data transformations
- Schema parsing
- Aggregation calculations
- Watermark configuration
- Dead-letter formatting

Use deterministic fixtures.

### Task 11.2 — Spark Streaming Tests

Test streaming transformations using local Spark.

Verify:

- Valid event processing
- Invalid event handling
- Deduplication
- Event-time windows
- Out-of-order events
- Watermarks
- Aggregations
- Checkpoint behavior where practical

Keep tests independent of external market data providers.

### Task 11.3 — Kafka Integration Tests

Use the existing local Kafka infrastructure.

Test:

1. Produce input events to Kafka.
2. Start Spark streaming.
3. Verify processed events appear in output topics.
4. Verify invalid events appear in DLQ.
5. Verify aggregations are correct.
6. Verify restart and checkpoint recovery.

Do not require real Alpaca API credentials.

### Task 11.4 — Failure Testing

Test:

- Kafka temporarily unavailable.
- Malformed JSON.
- Invalid events.
- Spark process restart.
- Duplicate input events.
- Late events.
- Kafka sink failures where practical.

Ensure failures are handled without silently losing data.

---

# Phase 12 — CLI and Operations

### Task 12.1 — Add CLI Commands

Add commands consistent with the existing CLI.

Example:

```bash
python -m stock_market_platform stream start
```

Optional commands:

```bash
python -m stock_market_platform stream status
python -m stock_market_platform stream stop
```

Use the existing CLI framework if one exists.

Avoid introducing unnecessary CLI dependencies.

### Task 12.2 — Add Operational Scripts

Provide simple scripts or Makefile targets for:

- Starting infrastructure
- Starting stream processing
- Running tests
- Viewing logs
- Checking Kafka topics
- Stopping infrastructure

Do not duplicate existing scripts.

### Task 12.3 — Document Checkpoint Management

Document:

- Checkpoint location
- Checkpoint persistence
- Restart behavior
- Recovery behavior
- When checkpoints may be safely deleted
- Consequences of deleting checkpoints
- How to reset streaming state for development

Checkpoint deletion must never be performed automatically.

---

# Phase 13 — Documentation

### Task 13.1 — Write Stream Processing Documentation

Create:

```text
docs/stream-processing/
    architecture.md
    schemas.md
    data-quality.md
    event-time.md
    operations.md
```

Document:

- Pipeline architecture
- Input/output topics
- Event schemas
- Validation rules
- Deduplication
- Watermarks
- Late events
- Aggregation logic
- Checkpointing
- Failure recovery
- Delivery guarantees
- Limitations

### Task 13.2 — Update README

Add:

- Stream processing overview
- Prerequisites
- Setup
- Configuration
- Running the application
- Running tests
- Troubleshooting

Keep the README concise.

### Task 13.3 — Update Architecture Documentation

Update the project architecture to include Spark Structured Streaming.

Show:

```text
Alpaca
   │
   ▼
Python Ingestion
   │
   ▼
Kafka — Raw + Canonical Events
   │
   ▼
Spark Structured Streaming
   │
   ├── Validation
   ├── Deduplication
   ├── Event-time processing
   └── Aggregations
   │
   ▼
Kafka — Processed Events
   │
   ▼
Kafka — Analytics Events
```

ClickHouse integration remains a future milestone.

---

# Phase 14 — Final Verification

### Task 14.1 — Run Full Test Suite

Run all project tests.

Fix regressions introduced by Milestone 4.

Do not modify unrelated code.

### Task 14.2 — Perform End-to-End Test

Verify the complete local pipeline:

```text
Kafka input topics
        │
        ▼
Spark Structured Streaming
        │
        ├── Validation
        ├── Deduplication
        ├── Event-time processing
        └── Aggregation
        │
        ▼
Kafka output topics
```

Use synthetic events from the existing event generator.

Verify output data manually or with automated assertions.

### Task 14.3 — Verify Restart Recovery

Perform the following:

1. Start Kafka.
2. Start Spark streaming.
3. Produce test events.
4. Confirm output.
5. Stop Spark.
6. Restart Spark using the same checkpoint directory.
7. Produce more events.
8. Verify processing resumes correctly.

### Task 14.4 — Review Resource Consumption

Evaluate resource consumption on the local machine.

Requirements:

- No unnecessary Spark cluster.
- Avoid excessive memory allocation.
- Ensure Kafka and Spark can run simultaneously.
- Document recommended local settings.

### Task 14.5 — Final Review

Verify:

- All tests pass.
- Streaming application starts successfully.
- Kafka topics are correct.
- Checkpoints persist.
- Restart recovery works.
- Invalid events are handled.
- Aggregations are correct.
- Documentation is complete.
- No credentials are committed.
- No unnecessary dependencies were introduced.
- No future milestone functionality was implemented.

Provide a final summary containing:

- Implemented functionality
- Files changed
- Tests executed
- Test results
- Known limitations
- Manual steps required

---

# Definition of Done

Milestone 4 is complete when:

- [ ] Spark Structured Streaming runs locally.
- [ ] Kafka input streams are consumed successfully.
- [ ] Trades, quotes, and bars are parsed using explicit schemas.
- [ ] Invalid events are routed to a DLQ.
- [ ] Valid events are published to processed topics.
- [ ] Deduplication is implemented.
- [ ] Event-time processing is implemented.
- [ ] Watermarks are configured.
- [ ] Late-event behavior is documented and tested.
- [ ] One-minute trade aggregations are correct.
- [ ] Checkpoints are persistent.
- [ ] Restart recovery works.
- [ ] Graceful shutdown works.
- [ ] Metrics and logs are available.
- [ ] Automated tests pass.
- [ ] End-to-end Kafka + Spark test passes.
- [ ] Documentation is complete.

---

# Instructions for GitHub Copilot Agent

1. Execute only one task at a time.
2. Before implementing a task, inspect the existing implementation and related files.
3. Follow the existing project structure and coding conventions.
4. Do not duplicate existing functionality.
5. Do not implement tasks from future milestones.
6. Do not modify unrelated files.
7. Do not introduce unnecessary dependencies.
8. Keep implementation simple and suitable for a local development environment.
9. Add tests for new functionality.
10. Run relevant tests after each task.
11. Update the milestone plan by marking completed tasks.
12. Report the implementation, changed files, tests, and any issues after each task.
13. Stop after completing the requested task and wait for further instructions.

Start with **Task 1.1 — Review the Existing Project**. Do not implement anything until the review is complete.